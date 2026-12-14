//! Flat 160-bucket Kademlia routing table with BEP 42/51 tracking and deterministic eviction.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::num::{NonZeroU8, NonZeroUsize};
use std::time::{Duration, Instant};

use bt_protocol::bep42::verify_bep42_node_id;
use bt_protocol::id::NodeId;

use crate::addr::{CanonicalAddr, IpFamily};

/// Minimum allowed BEP 51 `sample_infohashes` polling interval (`5 seconds`).
pub const MIN_SAMPLE_INTERVAL: Duration = Duration::from_secs(5);

/// Maximum allowed BEP 51 `sample_infohashes` polling interval (`1 hour`).
pub const MAX_SAMPLE_INTERVAL: Duration = Duration::from_hours(1);

/// Minimum consecutive query failures before a full routing bucket reopens for discovery probing.
///
/// Requiring `2` failures prevents single-packet-loss churn on healthy buckets while reopening
/// degraded buckets before eviction at `3` (`DEFAULT_MAX_CONSECUTIVE_FAILURES`).
pub const BUCKET_REPLACEMENT_FAILURE_THRESHOLD: u8 = 2;

/// Tracks whether a remote node supports BEP 51 (`sample_infohashes`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Bep51Support {
    /// Node has not yet been queried with `sample_infohashes`.
    Unknown,
    /// Node responded to `sample_infohashes` with valid BEP 51 fields.
    Supported,
    /// Node explicitly rejected `sample_infohashes` (e.g. KRPC `204` or missing `samples`).
    Unsupported,
}

/// Outcome of a BEP 51 `sample_infohashes` RPC used to schedule future sampling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bep51Outcome {
    /// Peer does not support BEP 51 (remains healthy in the routing table for `find_node`/`get_peers`).
    Unsupported,
    /// Peer responded with a BEP 51 sample payload.
    Sampled {
        /// Optional `"interval"` hint reported by the remote peer (in seconds).
        remote_interval: Option<u32>,
        /// Number of previously unseen hashes yielded by this sample.
        new_hashes_found: usize,
    },
}

/// Reason [`RoutingTable::upsert_responded`] rejected a candidate node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RejectReason {
    /// Candidate node ID equals this routing table's own `origin`.
    SelfId,
    /// Candidate endpoint belongs to a different [`IpFamily`] than this routing table.
    WrongFamily,
    /// Candidate endpoint is not a routable peer (port 0, unspecified, multicast, or broadcast).
    UnroutableAddr,
    /// Target k-bucket is full of healthy BEP 42-verified nodes and newcomer is unverified.
    BucketFull,
    /// Table `max_nodes` cap reached and the most-populated bucket holds only healthy BEP 42-verified nodes while newcomer is unverified.
    TableFull,
}

/// Admission state of a single Kademlia bucket for lock-free discovery pre-filtering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketAdmission {
    /// Bucket has open slots (`len < k_bucket_size`) or at least one replaceable failing node
    /// (`consecutive_failures >= BUCKET_REPLACEMENT_FAILURE_THRESHOLD`).
    Open,
    /// Bucket is full of nodes below [`BUCKET_REPLACEMENT_FAILURE_THRESHOLD`] failures, but at least
    /// one lacks BEP 42 verification.
    Bep42UpgradeOnly,
    /// Bucket is full of BEP 42-verified nodes below [`BUCKET_REPLACEMENT_FAILURE_THRESHOLD`]
    /// failures.
    ///
    /// Discovery pre-filtering intentionally skips this bucket (even though
    /// [`RoutingTable::upsert_responded`] would evict the oldest verified node) to avoid
    /// churning healthy shallow buckets via random discovery pings.
    FullHealthyVerified,
}

/// Compact point-in-time admission snapshot published by [`RoutingTable`] for lock-free
/// discovery pre-filtering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutingFilterSnapshot {
    family: IpFamily,
    origin: NodeId,
    table_bep42_only: bool,
    buckets: [BucketAdmission; 160],
}

impl RoutingFilterSnapshot {
    /// Synchronously checks whether a newly discovered `(id, addr)` contact is eligible for
    /// outbound discovery probing against this routing-table snapshot.
    ///
    /// Intentionally returns `false` for [`BucketAdmission::FullHealthyVerified`] buckets
    /// (even though [`RoutingTable::upsert_responded`] would evict the oldest verified node)
    /// to avoid churning healthy shallow buckets via random discovery pings.
    #[must_use]
    pub fn would_admit(&self, id: NodeId, addr: CanonicalAddr) -> bool {
        if addr.family() != self.family || !addr.is_routable_peer() || id == self.origin {
            return false;
        }
        let Some(bucket_idx) = self
            .origin
            .xor_distance(&id)
            .bucket_index()
            .map(usize::from)
        else {
            return false;
        };
        match self.buckets[bucket_idx] {
            BucketAdmission::Open => {
                if self.table_bep42_only {
                    verify_bep42_node_id(addr.ip(), &id)
                } else {
                    true
                }
            }
            BucketAdmission::Bep42UpgradeOnly => verify_bep42_node_id(addr.ip(), &id),
            BucketAdmission::FullHealthyVerified => false,
        }
    }
}

/// Result of [`RoutingTable::upsert_responded`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InsertOutcome {
    /// New node inserted without evicting any existing entry.
    Inserted,
    /// Existing node updated in place.
    Updated,
    /// New node inserted after evicting the specified node ID.
    Evicted(NodeId),
    /// Candidate node was rejected; routing table state was not modified.
    Rejected(RejectReason),
}

/// Owned point-in-time snapshot of a routing-table entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeSnapshot {
    /// Remote node's 160-bit Kademlia ID.
    pub id: NodeId,
    /// Remote node's canonical UDP endpoint.
    pub addr: CanonicalAddr,
    /// Whether `id` passed BEP 42 CRC32C verification against `addr.ip()`.
    pub bep42_verified: bool,
    /// Observed BEP 51 `sample_infohashes` capability.
    pub bep51_support: Bep51Support,
    /// Timestamp of the last verified KRPC response from this node.
    pub last_responded_at: Instant,
    /// Earliest timestamp at which this node is eligible for BEP 51 sampling.
    pub next_sample_at: Instant,
    /// Consecutive outbound RPC failures recorded since last response.
    pub consecutive_failures: u8,
}

#[derive(Debug, Clone, Copy)]
struct NodeRecord {
    addr: CanonicalAddr,
    bep42_verified: bool,
    bep51_support: Bep51Support,
    last_responded_at: Instant,
    next_sample_at: Instant,
    last_find_node_attempt_at: Option<Instant>,
    last_ping_attempt_at: Option<Instant>,
    last_sample_attempt_at: Option<Instant>,
    consecutive_failures: u8,
}

impl NodeRecord {
    const fn to_snapshot(self, id: NodeId) -> NodeSnapshot {
        NodeSnapshot {
            id,
            addr: self.addr,
            bep42_verified: self.bep42_verified,
            bep51_support: self.bep51_support,
            last_responded_at: self.last_responded_at,
            next_sample_at: self.next_sample_at,
            consecutive_failures: self.consecutive_failures,
        }
    }
}

/// Single-owner flat 160-bucket Kademlia routing table for one [`IpFamily`].
///
/// Maintains the strict bijection invariant:
/// `nodes.len() == addr_to_id.len() == buckets.iter().map(Vec::len).sum::<usize>()`.
#[derive(Debug)]
pub struct RoutingTable {
    family: IpFamily,
    origin: NodeId,
    k_bucket_size: NonZeroUsize,
    max_nodes: NonZeroUsize,
    buckets: Box<[Vec<NodeId>; 160]>,
    nodes: HashMap<NodeId, NodeRecord>,
    addr_to_id: HashMap<CanonicalAddr, NodeId>,
}

impl RoutingTable {
    /// Creates an empty [`RoutingTable`] rooted at `origin` for `family`.
    #[must_use]
    pub fn new(
        family: IpFamily,
        origin: NodeId,
        k_bucket_size: NonZeroUsize,
        max_nodes: NonZeroUsize,
    ) -> Self {
        let buckets = Box::new(std::array::from_fn(|_| Vec::new()));
        Self {
            family,
            origin,
            k_bucket_size,
            max_nodes,
            buckets,
            nodes: HashMap::new(),
            addr_to_id: HashMap::new(),
        }
    }

    /// Returns the [`IpFamily`] served by this routing table.
    #[must_use]
    pub const fn family(&self) -> IpFamily {
        self.family
    }

    /// Returns the local origin [`NodeId`].
    #[must_use]
    pub const fn origin(&self) -> NodeId {
        self.origin
    }

    /// Returns the per-bucket capacity `k`.
    #[must_use]
    pub const fn k_bucket_size(&self) -> NonZeroUsize {
        self.k_bucket_size
    }

    /// Returns the global maximum node capacity.
    #[must_use]
    pub const fn max_nodes(&self) -> NonZeroUsize {
        self.max_nodes
    }

    /// Returns the number of live nodes in the routing table.
    #[must_use]
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// Returns `true` if the routing table contains no nodes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Returns a snapshot of `id` if present.
    #[must_use]
    pub fn get(&self, id: &NodeId) -> Option<NodeSnapshot> {
        self.nodes.get(id).map(|rec| rec.to_snapshot(*id))
    }

    /// Returns snapshots of all live nodes across all 160 buckets.
    #[must_use]
    pub fn snapshot_all(&self) -> Vec<NodeSnapshot> {
        let mut out = Vec::with_capacity(self.nodes.len());
        for bucket in &self.buckets {
            for id in bucket {
                if let Some(rec) = self.nodes.get(id) {
                    out.push(rec.to_snapshot(*id));
                }
            }
        }
        out
    }

    /// Returns `true` if `id` is present in the routing table.
    #[must_use]
    pub fn contains_id(&self, id: &NodeId) -> bool {
        self.nodes.contains_key(id)
    }

    /// Returns `true` if `addr` is present in the routing table.
    #[must_use]
    pub fn contains_addr(&self, addr: &CanonicalAddr) -> bool {
        self.addr_to_id.contains_key(addr)
    }

    /// Returns the [`NodeId`] currently mapped to `addr`, if any.
    #[must_use]
    pub fn id_for_addr(&self, addr: &CanonicalAddr) -> Option<NodeId> {
        self.addr_to_id.get(addr).copied()
    }

    /// Computes a [`RoutingFilterSnapshot`] summarizing per-bucket and table-wide discovery
    /// admission eligibility.
    ///
    /// Full buckets stay closed on a single transient failure (`consecutive_failures == 1`) and
    /// reopen as [`BucketAdmission::Open`] once a node reaches
    /// [`BUCKET_REPLACEMENT_FAILURE_THRESHOLD`], while `table_bep42_only` stays aligned with
    /// [`RoutingTable::upsert_responded`]'s replacement rule (`consecutive_failures == 0 && bep42_verified`).
    #[must_use]
    pub fn filter_snapshot(&self) -> RoutingFilterSnapshot {
        let k = self.k_bucket_size.get();
        let buckets = std::array::from_fn(|idx| {
            let bucket = &self.buckets[idx];
            if bucket.len() < k
                || bucket.iter().any(|id| {
                    self.nodes[id].consecutive_failures >= BUCKET_REPLACEMENT_FAILURE_THRESHOLD
                })
            {
                BucketAdmission::Open
            } else if bucket.iter().any(|id| !self.nodes[id].bep42_verified) {
                BucketAdmission::Bep42UpgradeOnly
            } else {
                BucketAdmission::FullHealthyVerified
            }
        });

        let table_bep42_only = self.nodes.len() >= self.max_nodes.get()
            && self
                .most_populated_bucket_idx()
                .and_then(|bucket_idx| self.select_victim_in_bucket(bucket_idx, None))
                .is_some_and(|victim| {
                    let rec = &self.nodes[&victim];
                    rec.consecutive_failures == 0 && rec.bep42_verified
                });

        RoutingFilterSnapshot {
            family: self.family,
            origin: self.origin,
            table_bep42_only,
            buckets,
        }
    }

    /// Inserts or refreshes a node that has produced a verified KRPC response.
    ///
    /// Unsolicited inbound queries must **never** call this method.
    pub fn upsert_responded(
        &mut self,
        id: NodeId,
        addr: CanonicalAddr,
        now: Instant,
    ) -> InsertOutcome {
        if id == self.origin {
            return InsertOutcome::Rejected(RejectReason::SelfId);
        }
        if addr.family() != self.family {
            return InsertOutcome::Rejected(RejectReason::WrongFamily);
        }
        if !addr.is_routable_peer() {
            return InsertOutcome::Rejected(RejectReason::UnroutableAddr);
        }

        let bep42_verified = verify_bep42_node_id(addr.ip(), &id);

        if self.nodes.contains_key(&id) {
            return self.update_existing_node(id, addr, bep42_verified, now);
        }

        let Some(bucket_idx) = self.bucket_index_for(&id) else {
            return InsertOutcome::Rejected(RejectReason::SelfId);
        };

        let conflict_at_addr = self.addr_to_id.get(&addr).copied();
        let conflict_bucket =
            conflict_at_addr.and_then(|other_id| self.bucket_index_for(&other_id));

        let effective_bucket_len = if conflict_bucket == Some(bucket_idx) {
            self.buckets[bucket_idx].len().saturating_sub(1)
        } else {
            self.buckets[bucket_idx].len()
        };
        let effective_table_len = if conflict_at_addr.is_some() {
            self.nodes.len().saturating_sub(1)
        } else {
            self.nodes.len()
        };

        let mut capacity_victim = None;
        if effective_bucket_len >= self.k_bucket_size.get() {
            let Some(victim) = self.select_victim_in_bucket(bucket_idx, conflict_at_addr) else {
                return InsertOutcome::Rejected(RejectReason::BucketFull);
            };
            if self.should_reject_newcomer(victim, bep42_verified) {
                return InsertOutcome::Rejected(RejectReason::BucketFull);
            }
            capacity_victim = Some(victim);
        } else if effective_table_len >= self.max_nodes.get() {
            let Some(victim_bucket) = self.most_populated_bucket_idx() else {
                return InsertOutcome::Rejected(RejectReason::TableFull);
            };
            let Some(victim) = self.select_victim_in_bucket(victim_bucket, conflict_at_addr) else {
                return InsertOutcome::Rejected(RejectReason::TableFull);
            };
            if self.should_reject_newcomer(victim, bep42_verified) {
                return InsertOutcome::Rejected(RejectReason::TableFull);
            }
            capacity_victim = Some(victim);
        }

        if let Some(other_id) = conflict_at_addr {
            self.remove_node_unchecked(&other_id);
        }
        if let Some(victim) = capacity_victim {
            self.remove_node_unchecked(&victim);
        }

        let record = NodeRecord {
            addr,
            bep42_verified,
            bep51_support: Bep51Support::Unknown,
            last_responded_at: now,
            next_sample_at: now,
            last_find_node_attempt_at: None,
            last_ping_attempt_at: None,
            last_sample_attempt_at: None,
            consecutive_failures: 0,
        };
        self.nodes.insert(id, record);
        self.addr_to_id.insert(addr, id);
        self.buckets[bucket_idx].push(id);

        if let Some(evicted) = capacity_victim.or(conflict_at_addr) {
            InsertOutcome::Evicted(evicted)
        } else {
            InsertOutcome::Inserted
        }
    }

    /// Removes `id` from the routing table, returning `true` if it was present.
    pub fn drop_node(&mut self, id: &NodeId) -> bool {
        self.remove_node_unchecked(id)
    }

    /// Removes the node associated with `addr`, returning its [`NodeId`] if present.
    pub fn drop_addr(&mut self, addr: &CanonicalAddr) -> Option<NodeId> {
        let id = self.addr_to_id.get(addr).copied()?;
        self.remove_node_unchecked(&id);
        Some(id)
    }

    /// Increments `consecutive_failures` for `id` and evicts it once `>= max_failures`.
    ///
    /// Returns `true` if the node was evicted.
    pub fn record_failure_by_id(&mut self, id: &NodeId, max_failures: NonZeroU8) -> bool {
        let Some(rec) = self.nodes.get_mut(id) else {
            return false;
        };
        rec.consecutive_failures = rec.consecutive_failures.saturating_add(1);
        if rec.consecutive_failures >= max_failures.get() {
            return self.remove_node_unchecked(id);
        }
        false
    }

    /// Increments `consecutive_failures` for the node at `addr` and evicts it once `>= max_failures`.
    ///
    /// Returns `Some(id)` if the node was evicted.
    pub fn record_failure_by_addr(
        &mut self,
        addr: &CanonicalAddr,
        max_failures: NonZeroU8,
    ) -> Option<NodeId> {
        let id = self.addr_to_id.get(addr).copied()?;
        if self.record_failure_by_id(&id, max_failures) {
            Some(id)
        } else {
            None
        }
    }

    /// Updates BEP 51 support and next sample eligibility for `id`.
    ///
    /// [`Bep51Outcome::Unsupported`] marks the node unsupported while preserving it in the table.
    pub fn record_bep51_outcome(
        &mut self,
        id: &NodeId,
        outcome: Bep51Outcome,
        now: Instant,
        clamp: Duration,
        zero_yield_backoff: Duration,
    ) -> bool {
        let Some(rec) = self.nodes.get_mut(id) else {
            return false;
        };
        match outcome {
            Bep51Outcome::Unsupported => {
                rec.bep51_support = Bep51Support::Unsupported;
            }
            Bep51Outcome::Sampled {
                remote_interval,
                new_hashes_found,
            } => {
                rec.bep51_support = Bep51Support::Supported;
                let bounded_clamp = clamp.clamp(MIN_SAMPLE_INTERVAL, MAX_SAMPLE_INTERVAL);
                let bounded_interval = remote_interval.map_or(bounded_clamp, |secs| {
                    Duration::from_secs(u64::from(secs))
                        .clamp(MIN_SAMPLE_INTERVAL, MAX_SAMPLE_INTERVAL)
                });
                let delay = if new_hashes_found > 0 {
                    bounded_interval.min(bounded_clamp)
                } else {
                    bounded_interval.max(zero_yield_backoff)
                };
                rec.next_sample_at = now.checked_add(delay).unwrap_or(now);
            }
        }
        true
    }

    /// Returns up to `limit` nodes ordered by exact Kademlia XOR distance to `target`.
    #[must_use]
    pub fn closest_nodes(&self, target: &NodeId, limit: usize) -> Vec<NodeSnapshot> {
        if limit == 0 || self.nodes.is_empty() {
            return Vec::new();
        }

        if let Some(idx) = self.bucket_index_for(target)
            && self.buckets[idx].len() >= limit
        {
            let mut bucket_entries: Vec<_> = self.buckets[idx]
                .iter()
                .map(|&id| (target.xor_distance(&id), id))
                .collect();
            bucket_entries.sort_unstable_by_key(|&(dist, id)| (dist, id));
            bucket_entries.truncate(limit);
            return bucket_entries
                .into_iter()
                .map(|(_, id)| self.nodes[&id].to_snapshot(id))
                .collect();
        }

        let mut all_entries: Vec<_> = self
            .nodes
            .keys()
            .map(|&id| (target.xor_distance(&id), id))
            .collect();
        if all_entries.len() > limit {
            all_entries.select_nth_unstable_by_key(limit - 1, |&(dist, id)| (dist, id));
            all_entries.truncate(limit);
        }
        all_entries.sort_unstable_by_key(|&(dist, id)| (dist, id));
        all_entries
            .into_iter()
            .map(|(_, id)| self.nodes[&id].to_snapshot(id))
            .collect()
    }

    /// Selects up to `limit` BEP 51 `sample_infohashes` candidates whose sample schedule and
    /// cooldown have elapsed, stamping `last_sample_attempt_at = Some(now)` on chosen entries.
    pub fn sample_candidates(
        &mut self,
        now: Instant,
        cooldown: Duration,
        limit: usize,
    ) -> Vec<NodeSnapshot> {
        if limit == 0 || self.nodes.is_empty() {
            return Vec::new();
        }

        let mut eligible: Vec<_> = self
            .nodes
            .iter()
            .filter_map(|(&id, rec)| {
                if rec.bep51_support == Bep51Support::Unsupported || now < rec.next_sample_at {
                    return None;
                }
                if !cooldown_elapsed(rec.last_sample_attempt_at, now, cooldown) {
                    return None;
                }
                Some((
                    rec.next_sample_at,
                    rec.last_sample_attempt_at,
                    rec.consecutive_failures,
                    id,
                ))
            })
            .collect();

        if eligible.len() > limit {
            eligible.select_nth_unstable(limit - 1);
            eligible.truncate(limit);
        }
        eligible.sort_unstable();

        eligible
            .into_iter()
            .filter_map(|(_, _, _, id)| {
                let rec = self.nodes.get_mut(&id)?;
                rec.last_sample_attempt_at = Some(now);
                Some(rec.to_snapshot(id))
            })
            .collect()
    }

    /// Selects up to `limit` `find_node` exploration candidates whose cooldown has elapsed,
    /// stamping `last_find_node_attempt_at = Some(now)` on chosen entries.
    pub fn find_node_candidates(
        &mut self,
        now: Instant,
        cooldown: Duration,
        limit: usize,
    ) -> Vec<NodeSnapshot> {
        if limit == 0 || self.nodes.is_empty() {
            return Vec::new();
        }

        let mut eligible: Vec<_> = self
            .nodes
            .iter()
            .filter_map(|(&id, rec)| {
                if !cooldown_elapsed(rec.last_find_node_attempt_at, now, cooldown) {
                    return None;
                }
                Some((
                    rec.last_find_node_attempt_at,
                    rec.consecutive_failures,
                    rec.last_responded_at,
                    id,
                ))
            })
            .collect();

        if eligible.len() > limit {
            eligible.select_nth_unstable(limit - 1);
            eligible.truncate(limit);
        }
        eligible.sort_unstable();

        eligible
            .into_iter()
            .filter_map(|(_, _, _, id)| {
                let rec = self.nodes.get_mut(&id)?;
                rec.last_find_node_attempt_at = Some(now);
                Some(rec.to_snapshot(id))
            })
            .collect()
    }

    /// Selects up to `limit` stale nodes for liveness `ping` checks (`last_responded_at` older
    /// than `stale_after` and ping cooldown elapsed), stamping `last_ping_attempt_at = Some(now)`.
    pub fn stale_nodes(
        &mut self,
        now: Instant,
        stale_after: Duration,
        ping_cooldown: Duration,
        limit: usize,
    ) -> Vec<NodeSnapshot> {
        if limit == 0 || self.nodes.is_empty() {
            return Vec::new();
        }

        let mut eligible: Vec<_> = self
            .nodes
            .iter()
            .filter_map(|(&id, rec)| {
                if now.saturating_duration_since(rec.last_responded_at) < stale_after {
                    return None;
                }
                if !cooldown_elapsed(rec.last_ping_attempt_at, now, ping_cooldown) {
                    return None;
                }
                Some((rec.last_responded_at, rec.last_ping_attempt_at, id))
            })
            .collect();

        if eligible.len() > limit {
            eligible.select_nth_unstable(limit - 1);
            eligible.truncate(limit);
        }
        eligible.sort_unstable();

        eligible
            .into_iter()
            .filter_map(|(_, _, id)| {
                let rec = self.nodes.get_mut(&id)?;
                rec.last_ping_attempt_at = Some(now);
                Some(rec.to_snapshot(id))
            })
            .collect()
    }

    /// Re-roots the routing table to `new_origin` (e.g. after BEP 42 external-IP consensus).
    ///
    /// - No-op if `new_origin == self.origin`.
    /// - Removes `new_origin` if it existed in the table as a remote peer.
    /// - Re-buckets all remaining nodes and prunes any bucket exceeding `k_bucket_size` using
    ///   the deterministic eviction comparator.
    pub fn rekey_origin(&mut self, new_origin: NodeId) {
        if new_origin == self.origin {
            return;
        }
        self.origin = new_origin;

        if let Some(rec) = self.nodes.remove(&new_origin) {
            self.addr_to_id.remove(&rec.addr);
        }

        for bucket in &mut self.buckets {
            bucket.clear();
        }

        let mut all_ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        all_ids.sort_unstable();
        for id in all_ids {
            if let Some(idx) = self.bucket_index_for(&id) {
                self.buckets[idx].push(id);
            }
        }

        let k = self.k_bucket_size.get();
        for idx in 0..160 {
            while self.buckets[idx].len() > k {
                let Some(victim) = self.select_victim_in_bucket(idx, None) else {
                    break;
                };
                self.remove_node_unchecked(&victim);
            }
        }
    }

    fn update_existing_node(
        &mut self,
        id: NodeId,
        addr: CanonicalAddr,
        bep42_verified: bool,
        now: Instant,
    ) -> InsertOutcome {
        let old_addr = self.nodes[&id].addr;
        let mut evicted_other = None;
        if old_addr != addr {
            self.addr_to_id.remove(&old_addr);
            if let Some(other_id) = self.addr_to_id.remove(&addr)
                && other_id != id
            {
                self.remove_node_without_addr_map(&other_id);
                evicted_other = Some(other_id);
            }
            self.addr_to_id.insert(addr, id);
        }

        let rec = self.nodes.get_mut(&id).expect("verified id exists");
        rec.addr = addr;
        rec.bep42_verified = bep42_verified;
        rec.last_responded_at = now;
        rec.consecutive_failures = 0;

        if let Some(other_id) = evicted_other {
            InsertOutcome::Evicted(other_id)
        } else {
            InsertOutcome::Updated
        }
    }

    fn bucket_index_for(&self, id: &NodeId) -> Option<usize> {
        self.origin.xor_distance(id).bucket_index().map(usize::from)
    }

    fn most_populated_bucket_idx(&self) -> Option<usize> {
        // Prefer buckets with len > 1 to protect sparse close buckets; fall back to largest
        // non-empty bucket when k_bucket_size == 1 or all populated buckets are singletons.
        let over_one = self
            .buckets
            .iter()
            .enumerate()
            .filter(|(_, bucket)| bucket.len() > 1)
            .max_by_key(|&(idx, bucket)| (bucket.len(), idx))
            .map(|(idx, _)| idx);

        if over_one.is_some() {
            return over_one;
        }

        self.buckets
            .iter()
            .enumerate()
            .filter(|(_, bucket)| !bucket.is_empty())
            .max_by_key(|&(idx, bucket)| (bucket.len(), idx))
            .map(|(idx, _)| idx)
    }

    fn select_victim_in_bucket(
        &self,
        bucket_idx: usize,
        exclude: Option<NodeId>,
    ) -> Option<NodeId> {
        self.buckets[bucket_idx]
            .iter()
            .copied()
            .filter(|id| exclude != Some(*id))
            .max_by_key(|id| {
                let rec = &self.nodes[id];
                (
                    rec.consecutive_failures,
                    !rec.bep42_verified,
                    Reverse(rec.last_responded_at),
                    *id,
                )
            })
    }

    fn should_reject_newcomer(&self, victim: NodeId, newcomer_bep42_verified: bool) -> bool {
        let rec = &self.nodes[&victim];
        rec.consecutive_failures == 0 && rec.bep42_verified && !newcomer_bep42_verified
    }

    fn remove_node_unchecked(&mut self, id: &NodeId) -> bool {
        let Some(rec) = self.nodes.remove(id) else {
            return false;
        };
        self.addr_to_id.remove(&rec.addr);
        self.remove_from_bucket(id);
        true
    }

    fn remove_node_without_addr_map(&mut self, id: &NodeId) {
        if self.nodes.remove(id).is_some() {
            self.remove_from_bucket(id);
        }
    }

    fn remove_from_bucket(&mut self, id: &NodeId) {
        if let Some(idx) = self.bucket_index_for(id)
            && let Some(pos) = self.buckets[idx].iter().position(|entry| entry == id)
        {
            self.buckets[idx].swap_remove(pos);
        }
    }

    #[cfg(test)]
    pub(crate) fn assert_invariants(&self) {
        use std::collections::HashSet;

        assert_eq!(self.nodes.len(), self.addr_to_id.len());
        let bucket_sum: usize = self.buckets.iter().map(Vec::len).sum();
        assert_eq!(self.nodes.len(), bucket_sum);
        assert!(self.nodes.len() <= self.max_nodes.get());
        assert!(!self.nodes.contains_key(&self.origin));

        let mut seen_ids = HashSet::with_capacity(self.nodes.len());
        for (idx, bucket) in self.buckets.iter().enumerate() {
            assert!(
                bucket.len() <= self.k_bucket_size.get(),
                "bucket {idx} exceeded k_bucket_size"
            );
            for &id in bucket {
                assert!(seen_ids.insert(id), "duplicate id {id} across buckets");
                assert_eq!(
                    self.bucket_index_for(&id),
                    Some(idx),
                    "node {id} stored in wrong bucket {idx}"
                );
                let rec = &self.nodes[&id];
                assert_eq!(rec.addr.family(), self.family);
                assert!(rec.addr.is_routable_peer());
                assert_eq!(self.addr_to_id.get(&rec.addr), Some(&id));
            }
        }
    }
}

fn cooldown_elapsed(last_attempt: Option<Instant>, now: Instant, cooldown: Duration) -> bool {
    last_attempt.is_none_or(|prev| now.saturating_duration_since(prev) >= cooldown)
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

    use bt_protocol::bep42::generate_bep42_node_id;
    use rand::rngs::StdRng;
    use rand::{RngCore, SeedableRng};

    use super::*;
    use crate::addr::canonicalize_socket_addr;

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("non-zero")
    }

    fn nz_u8(n: u8) -> NonZeroU8 {
        NonZeroU8::new(n).expect("non-zero")
    }

    fn v4_addr(a: u8, b: u8, c: u8, d: u8, port: u16) -> CanonicalAddr {
        CanonicalAddr::from_v4(SocketAddrV4::new(Ipv4Addr::new(a, b, c, d), port))
    }

    fn v6_addr(last: u16, port: u16) -> CanonicalAddr {
        canonicalize_socket_addr(SocketAddr::V6(SocketAddrV6::new(
            Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, last),
            port,
            0,
            0,
        )))
    }

    fn id_in_bucket(origin: NodeId, bucket_idx: u8, tail: u8) -> NodeId {
        let mut bytes = *origin.as_bytes();
        let bit_from_msb = 159 - usize::from(bucket_idx);
        bytes[bit_from_msb / 8] ^= 1u8 << (7 - (bit_from_msb % 8));
        bytes[19] ^= tail;
        // Keep the toggled bit as the highest differing bit when bucket_idx > 7.
        if bucket_idx <= 7 {
            bytes = *origin.as_bytes();
            bytes[19] ^= 1u8 << bucket_idx;
            if bucket_idx > 0 {
                bytes[19] ^= tail & ((1u8 << bucket_idx) - 1);
            }
        }
        NodeId::new(bytes)
    }

    #[test]
    fn rejects_self_wrong_family_and_unroutable_addrs() {
        let t0 = Instant::now();
        let origin = NodeId::new([0x10; 20]);
        let mut table = RoutingTable::new(IpFamily::V4, origin, nz(8), nz(64));

        assert_eq!(
            table.upsert_responded(origin, v4_addr(1, 2, 3, 4, 6881), t0),
            InsertOutcome::Rejected(RejectReason::SelfId)
        );
        assert_eq!(
            table.upsert_responded(NodeId::new([0x20; 20]), v6_addr(1, 6881), t0),
            InsertOutcome::Rejected(RejectReason::WrongFamily)
        );
        for bad_port_or_ip in [
            v4_addr(1, 2, 3, 4, 0),
            v4_addr(0, 0, 0, 0, 6881),
            v4_addr(224, 0, 0, 1, 6881),
            v4_addr(255, 255, 255, 255, 6881),
        ] {
            assert_eq!(
                table.upsert_responded(NodeId::new([0x20; 20]), bad_port_or_ip, t0),
                InsertOutcome::Rejected(RejectReason::UnroutableAddr)
            );
        }
        assert!(table.is_empty());
        table.assert_invariants();
    }

    #[test]
    fn upsert_updates_addr_pruning_old_addr_and_handles_addr_reassignment() {
        let t0 = Instant::now();
        let origin = NodeId::ZERO;
        let mut table = RoutingTable::new(IpFamily::V4, origin, nz(8), nz(64));

        let id1 = NodeId::new([0x11; 20]);
        let id2 = NodeId::new([0x22; 20]);
        let addr1 = v4_addr(198, 51, 100, 1, 6881);
        let addr2 = v4_addr(198, 51, 100, 2, 6882);

        assert_eq!(
            table.upsert_responded(id1, addr1, t0),
            InsertOutcome::Inserted
        );
        assert!(table.contains_addr(&addr1));

        // Moving id1 from addr1 -> addr2 prunes addr1 from addr_to_id.
        let t1 = t0 + Duration::from_secs(5);
        assert_eq!(
            table.upsert_responded(id1, addr2, t1),
            InsertOutcome::Updated
        );
        assert!(!table.contains_addr(&addr1));
        assert!(table.contains_addr(&addr2));
        assert_eq!(table.id_for_addr(&addr2), Some(id1));
        assert_eq!(table.len(), 1);
        table.assert_invariants();

        // A new node id2 responding from addr2 replaces id1 at that endpoint cleanly.
        let t2 = t1 + Duration::from_secs(5);
        assert_eq!(
            table.upsert_responded(id2, addr2, t2),
            InsertOutcome::Evicted(id1)
        );
        assert!(!table.contains_id(&id1));
        assert_eq!(table.id_for_addr(&addr2), Some(id2));
        assert_eq!(table.len(), 1);
        table.assert_invariants();
    }

    #[test]
    fn drop_and_failure_tracking_evict_single_put_nodes() {
        let t0 = Instant::now();
        let mut table = RoutingTable::new(IpFamily::V4, NodeId::ZERO, nz(8), nz(64));

        let id_a = NodeId::new([0xaa; 20]);
        let addr_a = v4_addr(198, 51, 100, 10, 6881);
        let id_b = NodeId::new([0xbb; 20]);
        let addr_b = v4_addr(198, 51, 100, 11, 6881);
        let id_c = NodeId::new([0xcc; 20]);
        let addr_c = v4_addr(198, 51, 100, 12, 6881);

        table.upsert_responded(id_a, addr_a, t0);
        assert!(table.drop_node(&id_a));
        assert!(!table.drop_node(&id_a));
        assert!(table.is_empty());

        table.upsert_responded(id_a, addr_a, t0);
        assert_eq!(table.drop_addr(&addr_a), Some(id_a));
        assert_eq!(table.drop_addr(&addr_a), None);
        assert!(table.is_empty());

        // Single-put node evicted after 3 failures by id.
        table.upsert_responded(id_b, addr_b, t0);
        assert!(!table.record_failure_by_id(&id_b, nz_u8(3)));
        assert!(!table.record_failure_by_id(&id_b, nz_u8(3)));
        assert!(table.record_failure_by_id(&id_b, nz_u8(3)));
        assert!(!table.contains_id(&id_b));
        assert!(!table.contains_addr(&addr_b));

        // Single-put node evicted after 2 failures by addr; upsert resets consecutive_failures.
        table.upsert_responded(id_c, addr_c, t0);
        assert_eq!(table.record_failure_by_addr(&addr_c, nz_u8(2)), None);
        assert_eq!(table.get(&id_c).expect("present").consecutive_failures, 1);
        table.upsert_responded(id_c, addr_c, t0 + Duration::from_secs(1));
        assert_eq!(table.get(&id_c).expect("present").consecutive_failures, 0);
        assert_eq!(table.record_failure_by_addr(&addr_c, nz_u8(2)), None);
        assert_eq!(table.record_failure_by_addr(&addr_c, nz_u8(2)), Some(id_c));
        assert!(table.is_empty());
        table.assert_invariants();
    }

    #[test]
    fn full_bucket_and_max_nodes_eviction_honor_bep42_and_protect_sparse_buckets() {
        let t0 = Instant::now();
        let origin = NodeId::ZERO;
        let mut table = RoutingTable::new(IpFamily::V4, origin, nz(2), nz(64));

        // Fill bucket 159 with two BEP 42-verified healthy nodes.
        let mut verified_ids = Vec::new();
        for i in 1..=2u8 {
            let ip = Ipv4Addr::new(198, 51, 100, i);
            let mut id = generate_bep42_node_id(IpAddr::V4(ip), i, [i; 17], None);
            // Ensure top bit is set so it lands in bucket 159 relative to ZERO.
            while id.as_bytes()[0] & 0x80 == 0 {
                let rand = id.as_bytes()[19].wrapping_add(1);
                id = generate_bep42_node_id(IpAddr::V4(ip), rand, [i; 17], None);
            }
            let addr = CanonicalAddr::from_v4(SocketAddrV4::new(ip, 6881 + u16::from(i)));
            assert_eq!(
                table.upsert_responded(id, addr, t0 + Duration::from_secs(u64::from(i))),
                InsertOutcome::Inserted
            );
            verified_ids.push((id, addr));
        }

        // An unverified node for bucket 159 must be rejected when all existing are verified & healthy.
        let unverified_159 = id_in_bucket(origin, 159, 0x7f);
        assert_eq!(
            table.upsert_responded(
                unverified_159,
                v4_addr(203, 0, 113, 1, 6881),
                t0 + Duration::from_secs(10)
            ),
            InsertOutcome::Rejected(RejectReason::BucketFull)
        );

        // Once the newer verified node has 1 failure, it becomes the worst and IS evicted.
        assert!(!table.record_failure_by_id(&verified_ids[1].0, nz_u8(3)));
        assert_eq!(
            table.upsert_responded(
                unverified_159,
                v4_addr(203, 0, 113, 1, 6881),
                t0 + Duration::from_secs(11)
            ),
            InsertOutcome::Evicted(verified_ids[1].0)
        );
        table.assert_invariants();

        // max_nodes eviction protects sparse close bucket (len=1) by evicting from dense bucket (len=3).
        let mut dense_table = RoutingTable::new(IpFamily::V4, origin, nz(4), nz(4));
        let sparse_id = id_in_bucket(origin, 10, 1);
        assert_eq!(
            dense_table.upsert_responded(sparse_id, v4_addr(198, 51, 100, 1, 6881), t0),
            InsertOutcome::Inserted
        );
        let mut dense_ids = Vec::new();
        for i in 1..=3u8 {
            let id = id_in_bucket(origin, 158, i);
            assert_eq!(
                dense_table.upsert_responded(
                    id,
                    v4_addr(198, 51, 100, 10 + i, 6881),
                    t0 + Duration::from_secs(u64::from(i)),
                ),
                InsertOutcome::Inserted
            );
            dense_ids.push(id);
        }
        // Inserting 5th node into empty bucket 157 must evict oldest node from dense bucket 158,
        // NOT the singleton in close bucket 10.
        let fifth = id_in_bucket(origin, 157, 1);
        assert_eq!(
            dense_table.upsert_responded(
                fifth,
                v4_addr(198, 51, 100, 50, 6881),
                t0 + Duration::from_secs(5)
            ),
            InsertOutcome::Evicted(dense_ids[0])
        );
        assert!(dense_table.contains_id(&sparse_id));
        dense_table.assert_invariants();
    }

    #[test]
    fn rekey_origin_handles_self_collision_merged_overflow_and_noop() {
        let t0 = Instant::now();
        let origin = NodeId::ZERO;
        let mut table = RoutingTable::new(IpFamily::V4, origin, nz(2), nz(16));

        // No-op when new_origin == origin.
        let id_a = id_in_bucket(origin, 159, 1);
        table.upsert_responded(id_a, v4_addr(198, 51, 100, 1, 6881), t0);
        table.rekey_origin(origin);
        assert_eq!(table.len(), 1);

        // Add nodes in buckets 158, 157, and 156 relative to ZERO; re-rooting to `new_origin`
        // merges all three into bucket 159 (overflowing k=2) and removes `new_origin` itself.
        let new_origin = id_in_bucket(origin, 159, 2);
        table.upsert_responded(new_origin, v4_addr(198, 51, 100, 2, 6881), t0);
        for b in [158u8, 157, 156] {
            let id = id_in_bucket(origin, b, 1);
            table.upsert_responded(
                id,
                v4_addr(198, 51, 100, b, 6881),
                t0 + Duration::from_secs(u64::from(b)),
            );
        }
        assert_eq!(table.len(), 5);

        table.rekey_origin(new_origin);
        assert_eq!(table.origin(), new_origin);
        assert!(!table.contains_id(&new_origin));
        assert!(table.contains_id(&id_a));
        assert_eq!(table.len(), 3);
        table.assert_invariants();
    }

    #[test]
    fn bep51_unsupported_preserves_node_and_clamps_intervals() {
        let t0 = Instant::now();
        let mut table = RoutingTable::new(IpFamily::V4, NodeId::ZERO, nz(8), nz(64));

        let id_unsup = id_in_bucket(NodeId::ZERO, 159, 1);
        let id_sup = id_in_bucket(NodeId::ZERO, 159, 2);
        table.upsert_responded(id_unsup, v4_addr(198, 51, 100, 1, 6881), t0);
        table.upsert_responded(id_sup, v4_addr(198, 51, 100, 2, 6881), t0);

        let clamp = Duration::from_secs(30);
        let backoff = Duration::from_secs(120);

        assert!(table.record_bep51_outcome(
            &id_unsup,
            Bep51Outcome::Unsupported,
            t0,
            clamp,
            backoff
        ));
        assert!(table.contains_id(&id_unsup));
        assert_eq!(
            table.get(&id_unsup).expect("kept").bep51_support,
            Bep51Support::Unsupported
        );

        // remote_interval = Some(0) floors to MIN_SAMPLE_INTERVAL (5s).
        table.record_bep51_outcome(
            &id_sup,
            Bep51Outcome::Sampled {
                remote_interval: Some(0),
                new_hashes_found: 3,
            },
            t0,
            clamp,
            backoff,
        );
        assert_eq!(
            table.get(&id_sup).expect("present").next_sample_at,
            t0 + MIN_SAMPLE_INTERVAL
        );

        // remote_interval = Some(u32::MAX) caps to MAX_SAMPLE_INTERVAL (3600s), clamped by `clamp` on yield.
        table.record_bep51_outcome(
            &id_sup,
            Bep51Outcome::Sampled {
                remote_interval: Some(u32::MAX),
                new_hashes_found: 1,
            },
            t0,
            clamp,
            backoff,
        );
        assert_eq!(
            table.get(&id_sup).expect("present").next_sample_at,
            t0 + clamp
        );

        // Zero-yield uses max(bounded_interval, zero_yield_backoff).
        table.record_bep51_outcome(
            &id_sup,
            Bep51Outcome::Sampled {
                remote_interval: None,
                new_hashes_found: 0,
            },
            t0,
            clamp,
            backoff,
        );
        assert_eq!(
            table.get(&id_sup).expect("present").next_sample_at,
            t0 + backoff
        );

        // Zero-yield with remote_interval > backoff honors remote_interval (up to 3600s).
        table.record_bep51_outcome(
            &id_sup,
            Bep51Outcome::Sampled {
                remote_interval: Some(u32::MAX),
                new_hashes_found: 0,
            },
            t0,
            clamp,
            backoff,
        );
        assert_eq!(
            table.get(&id_sup).expect("present").next_sample_at,
            t0 + MAX_SAMPLE_INTERVAL
        );

        // sample_candidates skips Unsupported node and honors cooldown on Supported node.
        let t_ready = t0 + MAX_SAMPLE_INTERVAL;
        let first = table.sample_candidates(t_ready, Duration::from_secs(10), 8);
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].id, id_sup);

        // Within cooldown: returns empty rather than duplicating in-flight selection.
        assert_eq!(
            table.sample_candidates(t_ready + Duration::from_secs(5), Duration::from_secs(10), 8),
            []
        );
        // After cooldown: eligible again.
        assert_eq!(
            table
                .sample_candidates(
                    t_ready + Duration::from_secs(10),
                    Duration::from_secs(10),
                    8
                )
                .len(),
            1
        );
    }

    #[test]
    fn find_node_and_stale_candidate_selectors_honor_cooldowns() {
        let t0 = Instant::now();
        let mut table = RoutingTable::new(IpFamily::V4, NodeId::ZERO, nz(8), nz(64));
        let id = id_in_bucket(NodeId::ZERO, 159, 1);
        table.upsert_responded(id, v4_addr(198, 51, 100, 1, 6881), t0);

        let fn_cd = Duration::from_secs(15);
        assert_eq!(table.find_node_candidates(t0, fn_cd, 4).len(), 1);
        assert_eq!(
            table.find_node_candidates(t0 + Duration::from_secs(14), fn_cd, 4),
            []
        );
        assert_eq!(table.find_node_candidates(t0 + fn_cd, fn_cd, 4).len(), 1);

        let stale_after = Duration::from_mins(15);
        let ping_cd = Duration::from_secs(30);
        assert_eq!(
            table.stale_nodes(t0 + Duration::from_mins(14), stale_after, ping_cd, 4),
            []
        );
        let t_stale = t0 + stale_after;
        assert_eq!(table.stale_nodes(t_stale, stale_after, ping_cd, 4).len(), 1);
        assert_eq!(
            table.stale_nodes(t_stale + Duration::from_secs(29), stale_after, ping_cd, 4),
            []
        );
        assert_eq!(
            table
                .stale_nodes(t_stale + ping_cd, stale_after, ping_cd, 4)
                .len(),
            1
        );
    }

    #[test]
    fn closest_nodes_differential_against_bruteforce_xor_sort() {
        let mut rng = StdRng::seed_from_u64(0xdead_beef);
        let origin = NodeId::new([0x42; 20]);
        let mut table = RoutingTable::new(IpFamily::V4, origin, nz(8), nz(256));
        let t0 = Instant::now();

        // Populate both sparse close buckets and a dense bucket (> 8 nodes? use k=16 for fast-path exercise!).
        let mut fast_table = RoutingTable::new(IpFamily::V4, origin, nz(16), nz(256));
        for i in 0..120u16 {
            let mut raw = [0u8; 20];
            rng.fill_bytes(&mut raw);
            // Force half into bucket 155 so the single-bucket fast path triggers frequently.
            let id = if i < 20 {
                id_in_bucket(origin, 155, u8::try_from(i + 1).expect("i < 20"))
            } else {
                NodeId::new(raw)
            };
            let addr = v4_addr(198, 51, ((i >> 8) as u8) + 1, (i & 0xff) as u8, 6881 + i);
            table.upsert_responded(id, addr, t0 + Duration::from_secs(u64::from(i)));
            fast_table.upsert_responded(id, addr, t0 + Duration::from_secs(u64::from(i)));
        }

        for tbl in [&table, &fast_table] {
            for trial in 0..50u16 {
                let mut target_bytes = [0u8; 20];
                rng.fill_bytes(&mut target_bytes);
                let target = if trial < 15 {
                    id_in_bucket(origin, 155, u8::try_from(trial + 100).expect("trial < 15"))
                } else {
                    NodeId::new(target_bytes)
                };

                for limit in [0, 1, 4, 8, 16, 200] {
                    let got: Vec<NodeId> = tbl
                        .closest_nodes(&target, limit)
                        .into_iter()
                        .map(|s| s.id)
                        .collect();

                    let mut expected: Vec<NodeId> = tbl.nodes.keys().copied().collect();
                    expected.sort_unstable_by_key(|&id| (target.xor_distance(&id), id));
                    expected.truncate(limit);

                    assert_eq!(got, expected, "mismatch for trial={trial} limit={limit}");
                }
            }
        }
    }

    #[test]
    fn randomized_10000_op_invariant_stress_test() {
        let mut rng = StdRng::seed_from_u64(0x5eed_cafe);
        let t0 = Instant::now();
        let mut now = t0;
        let mut table = RoutingTable::new(IpFamily::V4, NodeId::new([0x55; 20]), nz(4), nz(32));

        let mut pool_ids = Vec::with_capacity(64);
        for i in 0..64u8 {
            let mut bytes = [0u8; 20];
            rng.fill_bytes(&mut bytes);
            bytes[19] = i;
            pool_ids.push(NodeId::new(bytes));
        }
        let mut pool_addrs = Vec::with_capacity(48);
        for i in 1..=48u8 {
            pool_addrs.push(v4_addr(198, 51, 100 + (i / 16), i, 6880 + u16::from(i)));
        }

        let mut saw_insert = false;
        let mut saw_drop = false;
        let mut saw_fail_evict = false;
        let mut saw_rekey = false;

        for step in 0..10_000usize {
            now += Duration::from_millis(10);
            match rng.next_u32() % 6 {
                0..=2 => {
                    let id = pool_ids[(rng.next_u32() as usize) % pool_ids.len()];
                    let addr = pool_addrs[(rng.next_u32() as usize) % pool_addrs.len()];
                    let out = table.upsert_responded(id, addr, now);
                    if matches!(out, InsertOutcome::Inserted | InsertOutcome::Evicted(_)) {
                        saw_insert = true;
                    }
                }
                3 => {
                    let id = pool_ids[(rng.next_u32() as usize) % pool_ids.len()];
                    if table.drop_node(&id) {
                        saw_drop = true;
                    }
                }
                4 => {
                    if step % 2 == 0 {
                        let id = pool_ids[(rng.next_u32() as usize) % pool_ids.len()];
                        if table.record_failure_by_id(&id, nz_u8(2)) {
                            saw_fail_evict = true;
                        }
                    } else {
                        let addr = pool_addrs[(rng.next_u32() as usize) % pool_addrs.len()];
                        if table.record_failure_by_addr(&addr, nz_u8(2)).is_some() {
                            saw_fail_evict = true;
                        }
                    }
                }
                _ => {
                    let new_origin = pool_ids[(rng.next_u32() as usize) % pool_ids.len()];
                    table.rekey_origin(new_origin);
                    saw_rekey = true;
                }
            }
            table.assert_invariants();
        }

        assert!(saw_insert && saw_drop && saw_fail_evict && saw_rekey);
    }

    #[test]
    fn snapshot_all_returns_every_contact_across_buckets() {
        let origin = NodeId::ZERO;
        let mut table = RoutingTable::new(IpFamily::V4, origin, nz(4), nz(32));
        assert_eq!(table.snapshot_all(), Vec::new());

        let now = Instant::now();
        let mut ids = Vec::new();
        // Place contacts into distinct buckets by toggling different leading bits
        for i in 0..5u8 {
            let mut raw = [0u8; 20];
            raw[usize::from(i)] = 0x80 >> i;
            let id = NodeId::new(raw);
            let addr = v4_addr(198, 51, 100, i + 1, 6881 + u16::from(i));
            assert_eq!(
                table.upsert_responded(id, addr, now),
                InsertOutcome::Inserted
            );
            ids.push(id);
        }

        let mut all = table.snapshot_all();
        assert_eq!(all.len(), ids.len());
        all.sort_by_key(|n| n.id);
        ids.sort();
        let snap_ids: Vec<NodeId> = all.iter().map(|n| n.id).collect();
        assert_eq!(snap_ids, ids);
    }

    fn bep42_id_in_bucket(
        origin: NodeId,
        bucket_idx: u8,
        ip: Ipv4Addr,
        seed: u8,
    ) -> (NodeId, CanonicalAddr) {
        let addr = CanonicalAddr::from_v4(SocketAddrV4::new(ip, 6881 + u16::from(seed)));
        for attempt in 0..=u16::from(u8::MAX) {
            let rand_byte = seed.wrapping_add(u8::try_from(attempt).expect("fits"));
            let mut entropy = [seed; 17];
            entropy[0] = rand_byte;
            let mut id = generate_bep42_node_id(IpAddr::V4(ip), rand_byte, entropy, None);
            // Adjust only middle bytes? No, CRC32C covers first 21 bits, so filter by bucket!
            if origin.xor_distance(&id).bucket_index() == Some(bucket_idx) {
                return (id, addr);
            }
            let _ = &mut id;
        }
        // Fallback: vary entropy byte 16 across 256*256 candidates (expected ~2 tries for bucket 159).
        for hi in 0..=u8::MAX {
            for lo in 0..=u8::MAX {
                let mut entropy = [seed; 17];
                entropy[0] = hi;
                entropy[1] = lo;
                let id = generate_bep42_node_id(IpAddr::V4(ip), hi, entropy, None);
                if origin.xor_distance(&id).bucket_index() == Some(bucket_idx) {
                    return (id, addr);
                }
            }
        }
        panic!("failed to find BEP 42 node id for bucket {bucket_idx}");
    }

    #[test]
    fn filter_snapshot_covers_admission_states_table_cap_filters_and_rekey() {
        let t0 = Instant::now();
        let origin = NodeId::ZERO;
        // k = 2, max_nodes = 4 so we can saturate bucket 159 and table capacity cleanly.
        let mut table = RoutingTable::new(IpFamily::V4, origin, nz(2), nz(4));

        // Empty table: bucket 159 is Open and admits both unverified & verified contacts,
        // while rejecting wrong family, unroutable addrs, and self ID.
        let empty_snap = table.filter_snapshot();
        assert_eq!(empty_snap.buckets[159], BucketAdmission::Open);
        assert!(!empty_snap.table_bep42_only);

        let unverified_b159 = id_in_bucket(origin, 159, 1);
        let addr_unverified = v4_addr(198, 51, 100, 1, 6881);
        assert!(empty_snap.would_admit(unverified_b159, addr_unverified));
        assert!(!empty_snap.would_admit(origin, addr_unverified));
        assert!(!empty_snap.would_admit(unverified_b159, v6_addr(1, 6881)));
        assert!(!empty_snap.would_admit(unverified_b159, v4_addr(198, 51, 100, 1, 0)));
        assert!(!empty_snap.would_admit(unverified_b159, v4_addr(0, 0, 0, 0, 6881)));
        assert!(!empty_snap.would_admit(unverified_b159, v4_addr(224, 0, 0, 1, 6881)));

        // Fill bucket 159 with 1 unverified + 1 BEP 42-verified node -> Bep42UpgradeOnly.
        assert_eq!(
            table.upsert_responded(unverified_b159, addr_unverified, t0),
            InsertOutcome::Inserted
        );
        let (ver_1, addr_ver_1) =
            bep42_id_in_bucket(origin, 159, Ipv4Addr::new(198, 51, 100, 10), 1);
        assert_eq!(
            table.upsert_responded(ver_1, addr_ver_1, t0 + Duration::from_secs(1)),
            InsertOutcome::Inserted
        );

        let upgrade_snap = table.filter_snapshot();
        assert_eq!(upgrade_snap.buckets[159], BucketAdmission::Bep42UpgradeOnly);
        let (ver_candidate, addr_ver_candidate) =
            bep42_id_in_bucket(origin, 159, Ipv4Addr::new(198, 51, 100, 11), 2);
        assert!(!upgrade_snap.would_admit(id_in_bucket(origin, 159, 99), addr_unverified));
        assert!(upgrade_snap.would_admit(ver_candidate, addr_ver_candidate));

        // Upgrade bucket 159 to 2 healthy BEP 42-verified nodes -> FullHealthyVerified!
        assert_eq!(
            table.upsert_responded(
                ver_candidate,
                addr_ver_candidate,
                t0 + Duration::from_secs(2)
            ),
            InsertOutcome::Evicted(unverified_b159)
        );
        let full_snap = table.filter_snapshot();
        assert_eq!(full_snap.buckets[159], BucketAdmission::FullHealthyVerified);
        let (ver_third, addr_ver_third) =
            bep42_id_in_bucket(origin, 159, Ipv4Addr::new(198, 51, 100, 12), 3);
        assert!(!full_snap.would_admit(ver_third, addr_ver_third));
        assert!(!full_snap.would_admit(id_in_bucket(origin, 159, 55), addr_unverified));

        // A single non-evicting failure (0 -> 1) keeps a full verified bucket closed; a second
        // non-evicting failure (1 -> 2, reaching BUCKET_REPLACEMENT_FAILURE_THRESHOLD) reopens it.
        assert!(!table.record_failure_by_id(&ver_1, nz_u8(3)));
        let one_fail_snap = table.filter_snapshot();
        assert_eq!(
            one_fail_snap.buckets[159],
            BucketAdmission::FullHealthyVerified
        );
        assert!(!one_fail_snap.would_admit(id_in_bucket(origin, 159, 55), addr_unverified));

        assert!(!table.record_failure_by_id(&ver_1, nz_u8(3)));
        let degraded_snap = table.filter_snapshot();
        assert_eq!(degraded_snap.buckets[159], BucketAdmission::Open);
        assert!(degraded_snap.would_admit(id_in_bucket(origin, 159, 55), addr_unverified));

        // Refresh ver_1 so bucket 159 is FullHealthyVerified again, then fill bucket 158 with
        // 2 verified nodes so total nodes == max_nodes (4) and most-populated bucket is verified.
        assert_eq!(
            table.upsert_responded(ver_1, addr_ver_1, t0 + Duration::from_secs(3)),
            InsertOutcome::Updated
        );
        let (ver_158_a, addr_158_a) =
            bep42_id_in_bucket(origin, 158, Ipv4Addr::new(198, 51, 100, 20), 4);
        let (ver_158_b, addr_158_b) =
            bep42_id_in_bucket(origin, 158, Ipv4Addr::new(198, 51, 100, 21), 5);
        assert_eq!(
            table.upsert_responded(ver_158_a, addr_158_a, t0 + Duration::from_secs(4)),
            InsertOutcome::Inserted
        );
        assert_eq!(
            table.upsert_responded(ver_158_b, addr_158_b, t0 + Duration::from_secs(5)),
            InsertOutcome::Inserted
        );
        assert_eq!(table.len(), 4);

        let table_full_snap = table.filter_snapshot();
        assert!(table_full_snap.table_bep42_only);
        // Bucket 157 is Open (empty), yet table_bep42_only rejects unverified and admits BEP 42!
        assert_eq!(table_full_snap.buckets[157], BucketAdmission::Open);
        assert!(!table_full_snap.would_admit(id_in_bucket(origin, 157, 7), addr_unverified));
        let (ver_157, addr_157) =
            bep42_id_in_bucket(origin, 157, Ipv4Addr::new(198, 51, 100, 30), 6);
        assert!(table_full_snap.would_admit(ver_157, addr_157));

        // Rekeying origin re-buckets entries and updates snapshot origin/buckets immediately.
        let new_origin = ver_1;
        table.rekey_origin(new_origin);
        let rekeyed_snap = table.filter_snapshot();
        assert_eq!(rekeyed_snap.origin, new_origin);
        assert!(!rekeyed_snap.would_admit(new_origin, addr_ver_1));
        assert!(!rekeyed_snap.table_bep42_only);
    }

    fn reference_would_admit(table: &RoutingTable, id: NodeId, addr: CanonicalAddr) -> bool {
        if addr.family() != table.family() || !addr.is_routable_peer() || id == table.origin() {
            return false;
        }
        let Some(bucket_idx) = table
            .origin()
            .xor_distance(&id)
            .bucket_index()
            .map(usize::from)
        else {
            return false;
        };

        let all = table.snapshot_all();
        let mut by_bucket: [Vec<NodeSnapshot>; 160] = std::array::from_fn(|_| Vec::new());
        for snap in &all {
            if let Some(idx) = table
                .origin()
                .xor_distance(&snap.id)
                .bucket_index()
                .map(usize::from)
            {
                by_bucket[idx].push(*snap);
            }
        }

        let target_bucket = &by_bucket[bucket_idx];
        let admission = if target_bucket.len() < table.k_bucket_size().get()
            || target_bucket
                .iter()
                .any(|s| s.consecutive_failures >= BUCKET_REPLACEMENT_FAILURE_THRESHOLD)
        {
            BucketAdmission::Open
        } else if target_bucket.iter().any(|s| !s.bep42_verified) {
            BucketAdmission::Bep42UpgradeOnly
        } else {
            BucketAdmission::FullHealthyVerified
        };

        let table_bep42_only = if all.len() >= table.max_nodes().get() {
            let victim_bucket_idx = by_bucket
                .iter()
                .enumerate()
                .filter(|(_, b)| b.len() > 1)
                .max_by_key(|&(idx, b)| (b.len(), idx))
                .or_else(|| {
                    by_bucket
                        .iter()
                        .enumerate()
                        .filter(|(_, b)| !b.is_empty())
                        .max_by_key(|&(idx, b)| (b.len(), idx))
                })
                .map(|(idx, _)| idx);

            victim_bucket_idx
                .and_then(|idx| {
                    by_bucket[idx]
                        .iter()
                        .max_by_key(|s| {
                            (
                                s.consecutive_failures,
                                !s.bep42_verified,
                                Reverse(s.last_responded_at),
                                s.id,
                            )
                        })
                        .copied()
                })
                .is_some_and(|victim| victim.consecutive_failures == 0 && victim.bep42_verified)
        } else {
            false
        };

        match admission {
            BucketAdmission::Open => {
                if table_bep42_only {
                    verify_bep42_node_id(addr.ip(), &id)
                } else {
                    true
                }
            }
            BucketAdmission::Bep42UpgradeOnly => verify_bep42_node_id(addr.ip(), &id),
            BucketAdmission::FullHealthyVerified => false,
        }
    }

    #[derive(Clone, Copy)]
    #[repr(u8)]
    enum DiffEvent {
        Insert = 0,
        Update = 1,
        Evict = 2,
        Reject = 3,
        DropNode = 4,
        FailNonEvict = 5,
        FailEvict = 6,
        Rekey = 7,
        Open = 8,
        Upgrade = 9,
        Full = 10,
        TableBep42 = 11,
        FullVerifiedWithSingleFailure = 12,
        OpenVerifiedWithTwoFailures = 13,
    }

    #[derive(Default)]
    struct DifferentialCoverage([bool; 14]);

    impl DifferentialCoverage {
        fn mark(&mut self, ev: DiffEvent) {
            self.0[ev as usize] = true;
        }

        fn record_snapshot(&mut self, table: &RoutingTable, snap: &RoutingFilterSnapshot) {
            if snap.table_bep42_only {
                self.mark(DiffEvent::TableBep42);
            }
            for bucket_state in snap.buckets {
                match bucket_state {
                    BucketAdmission::Open => self.mark(DiffEvent::Open),
                    BucketAdmission::Bep42UpgradeOnly => self.mark(DiffEvent::Upgrade),
                    BucketAdmission::FullHealthyVerified => self.mark(DiffEvent::Full),
                }
            }

            let mut by_bucket: [Vec<NodeSnapshot>; 160] = std::array::from_fn(|_| Vec::new());
            for s in table.snapshot_all() {
                if let Some(idx) = table
                    .origin()
                    .xor_distance(&s.id)
                    .bucket_index()
                    .map(usize::from)
                {
                    by_bucket[idx].push(s);
                }
            }
            let k = table.k_bucket_size().get();
            for (idx, entries) in by_bucket.iter().enumerate() {
                if entries.len() == k && entries.iter().all(|s| s.bep42_verified) {
                    if entries.iter().any(|s| s.consecutive_failures == 1)
                        && !entries
                            .iter()
                            .any(|s| s.consecutive_failures >= BUCKET_REPLACEMENT_FAILURE_THRESHOLD)
                        && snap.buckets[idx] == BucketAdmission::FullHealthyVerified
                    {
                        self.mark(DiffEvent::FullVerifiedWithSingleFailure);
                    }
                    if entries
                        .iter()
                        .any(|s| s.consecutive_failures == BUCKET_REPLACEMENT_FAILURE_THRESHOLD)
                        && snap.buckets[idx] == BucketAdmission::Open
                    {
                        self.mark(DiffEvent::OpenVerifiedWithTwoFailures);
                    }
                }
            }
        }

        fn assert_all_seen(&self) {
            assert!(
                self.0.iter().all(|&seen| seen),
                "missing differential coverage events: {:?}",
                self.0
            );
        }
    }

    #[test]
    fn filter_snapshot_differential_10000_op_parity() {
        let mut rng = StdRng::seed_from_u64(0x5EED_F117_E200_0001);
        let mut now = Instant::now();
        let origin = NodeId::ZERO;
        let mut table = RoutingTable::new(IpFamily::V4, origin, nz(2), nz(8));

        let mut pool: Vec<(NodeId, CanonicalAddr)> = Vec::new();
        for i in 1..=16u8 {
            let ip = Ipv4Addr::new(198, 51, 100, i);
            let bucket = if i <= 8 { 159 } else { 158 };
            pool.push(bep42_id_in_bucket(origin, bucket, ip, i));
            pool.push((
                id_in_bucket(origin, bucket, i.wrapping_add(100)),
                v4_addr(198, 51, 100, i.wrapping_add(64), 6900 + u16::from(i)),
            ));
        }

        let mut cov = DifferentialCoverage::default();
        for step in 0..10_000usize {
            now += Duration::from_millis(5);
            match rng.next_u32() % 10 {
                0..=5 => {
                    let (id, addr) = pool[(rng.next_u32() as usize) % pool.len()];
                    match table.upsert_responded(id, addr, now) {
                        InsertOutcome::Inserted => cov.mark(DiffEvent::Insert),
                        InsertOutcome::Updated => cov.mark(DiffEvent::Update),
                        InsertOutcome::Evicted(_) => cov.mark(DiffEvent::Evict),
                        InsertOutcome::Rejected(_) => cov.mark(DiffEvent::Reject),
                    }
                }
                6 => {
                    let (id, _) = pool[(rng.next_u32() as usize) % pool.len()];
                    if table.drop_node(&id) {
                        cov.mark(DiffEvent::DropNode);
                    }
                }
                7..=8 => {
                    let live = table.snapshot_all();
                    let (target_id, target_addr) = if live.is_empty() {
                        pool[(rng.next_u32() as usize) % pool.len()]
                    } else {
                        let picked = live[(rng.next_u32() as usize) % live.len()];
                        (picked.id, picked.addr)
                    };
                    if step % 2 == 0 {
                        if table.contains_id(&target_id) {
                            if table.record_failure_by_id(&target_id, nz_u8(3)) {
                                cov.mark(DiffEvent::FailEvict);
                            } else {
                                cov.mark(DiffEvent::FailNonEvict);
                            }
                        }
                    } else if table.contains_addr(&target_addr) {
                        if table
                            .record_failure_by_addr(&target_addr, nz_u8(3))
                            .is_some()
                        {
                            cov.mark(DiffEvent::FailEvict);
                        } else {
                            cov.mark(DiffEvent::FailNonEvict);
                        }
                    }
                }
                _ => {
                    let (new_origin, _) = pool[(rng.next_u32() as usize) % pool.len()];
                    table.rekey_origin(new_origin);
                    cov.mark(DiffEvent::Rekey);
                }
            }

            let snap = table.filter_snapshot();
            cov.record_snapshot(&table, &snap);

            for probe_idx in 0..3 {
                let (pid, paddr) = pool[((step + probe_idx) * 7) % pool.len()];
                assert_eq!(
                    snap.would_admit(pid, paddr),
                    reference_would_admit(&table, pid, paddr),
                    "parity mismatch at step {step}"
                );
            }
            assert_eq!(
                snap.would_admit(table.origin(), pool[0].1),
                reference_would_admit(&table, table.origin(), pool[0].1)
            );
            assert_eq!(
                snap.would_admit(pool[0].0, v6_addr(1, 6881)),
                reference_would_admit(&table, pool[0].0, v6_addr(1, 6881))
            );
        }

        cov.assert_all_seen();
    }
}
