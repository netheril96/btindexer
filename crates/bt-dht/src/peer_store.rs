//! Bounded TTL peer store for inbound `announce_peer` and outbound `get_peers`/`sample_infohashes` replies.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use bt_protocol::id::DhtHash;
use rand::RngCore;
use rand::seq::SliceRandom;

use crate::addr::CanonicalAddr;

/// Default maximum number of distinct info-hashes stored in [`PeerStore`].
pub const DEFAULT_MAX_HASHES: usize = 4_096;

/// Default maximum number of peer endpoints stored per info-hash in [`PeerStore`].
pub const DEFAULT_MAX_PEERS_PER_HASH: usize = 64;

/// Default time-to-live for stored peer endpoints (`30 minutes`).
pub const DEFAULT_PEER_TTL: Duration = Duration::from_mins(30);

#[derive(Debug, Clone)]
struct HashEntry {
    peers: HashMap<CanonicalAddr, Instant>,
    last_activity: Instant,
}

/// Bounded, TTL-enforced store of announced peers keyed by [`DhtHash`].
#[derive(Debug)]
pub struct PeerStore {
    max_hashes: usize,
    max_peers_per_hash: usize,
    peer_ttl: Duration,
    hashes: HashMap<DhtHash, HashEntry>,
}

impl Default for PeerStore {
    fn default() -> Self {
        Self::new()
    }
}

impl PeerStore {
    /// Creates a [`PeerStore`] using [`DEFAULT_MAX_HASHES`], [`DEFAULT_MAX_PEERS_PER_HASH`],
    /// and [`DEFAULT_PEER_TTL`].
    #[must_use]
    pub fn new() -> Self {
        Self::with_limits(
            const { NonZeroUsize::new(DEFAULT_MAX_HASHES).unwrap() },
            const { NonZeroUsize::new(DEFAULT_MAX_PEERS_PER_HASH).unwrap() },
            DEFAULT_PEER_TTL,
        )
    }

    /// Creates a [`PeerStore`] with explicit capacity and TTL bounds.
    #[must_use]
    pub fn with_limits(
        max_hashes: NonZeroUsize,
        max_peers_per_hash: NonZeroUsize,
        peer_ttl: Duration,
    ) -> Self {
        Self {
            max_hashes: max_hashes.get(),
            max_peers_per_hash: max_peers_per_hash.get(),
            peer_ttl,
            hashes: HashMap::new(),
        }
    }

    /// Returns the configured maximum info-hash count.
    #[must_use]
    pub const fn max_hashes(&self) -> usize {
        self.max_hashes
    }

    /// Returns the configured maximum peer count per info-hash.
    #[must_use]
    pub const fn max_peers_per_hash(&self) -> usize {
        self.max_peers_per_hash
    }

    /// Returns the configured peer TTL.
    #[must_use]
    pub const fn peer_ttl(&self) -> Duration {
        self.peer_ttl
    }

    /// Returns the number of tracked info-hashes (including entries whose peers may have expired).
    #[must_use]
    pub fn hash_count(&self) -> usize {
        self.hashes.len()
    }

    /// Returns the number of stored peer endpoints for `hash` (including expired entries not yet pruned).
    #[must_use]
    pub fn peer_count_for(&self, hash: &DhtHash) -> usize {
        self.hashes.get(hash).map_or(0, |entry| entry.peers.len())
    }

    /// Records or refreshes `peer` for `hash` at `now`.
    ///
    /// Ignores unroutable peer endpoints, refreshes existing `(hash, peer)` timestamps in place,
    /// prunes expired entries before evicting oldest entries when a per-hash or global cap is reached.
    pub fn put_peer(&mut self, hash: DhtHash, peer: CanonicalAddr, now: Instant) {
        if !peer.is_routable_peer() {
            return;
        }

        if let Some(entry) = self.hashes.get_mut(&hash) {
            if let Some(existing_ts) = entry.peers.get_mut(&peer) {
                if now > *existing_ts {
                    *existing_ts = now;
                }
                entry.last_activity = entry.last_activity.max(now);
                return;
            }

            if entry.peers.len() >= self.max_peers_per_hash {
                entry
                    .peers
                    .retain(|_, &mut ts| !is_expired(ts, now, self.peer_ttl));
                if entry.peers.len() >= self.max_peers_per_hash
                    && let Some(&oldest_peer) = entry
                        .peers
                        .iter()
                        .min_by_key(|&(addr, ts)| (*ts, *addr))
                        .map(|(addr, _)| addr)
                {
                    entry.peers.remove(&oldest_peer);
                }
            }

            entry.peers.insert(peer, now);
            entry.last_activity = entry.last_activity.max(now);
            return;
        }

        if self.hashes.len() >= self.max_hashes {
            self.prune_expired(now);
            if self.hashes.len() >= self.max_hashes
                && let Some(&oldest_hash) = self
                    .hashes
                    .iter()
                    .min_by_key(|&(h, entry)| (entry.last_activity, *h))
                    .map(|(h, _)| h)
            {
                self.hashes.remove(&oldest_hash);
            }
        }

        let mut peers = HashMap::new();
        peers.insert(peer, now);
        self.hashes.insert(
            hash,
            HashEntry {
                peers,
                last_activity: now,
            },
        );
    }

    /// Returns up to `limit` non-expired peers for `hash`, ordered freshest first.
    #[must_use]
    pub fn get_peers(&self, hash: &DhtHash, now: Instant, limit: usize) -> Vec<CanonicalAddr> {
        if limit == 0 {
            return Vec::new();
        }
        let Some(entry) = self.hashes.get(hash) else {
            return Vec::new();
        };
        let mut live: Vec<_> = entry
            .peers
            .iter()
            .filter_map(|(&addr, &ts)| {
                if is_expired(ts, now, self.peer_ttl) {
                    None
                } else {
                    Some((Reverse(ts), addr))
                }
            })
            .collect();
        live.sort_unstable();
        live.truncate(limit);
        live.into_iter().map(|(_, addr)| addr).collect()
    }

    /// Samples up to `limit` distinct info-hashes that have at least one non-expired peer at `now`.
    ///
    /// Returns `(sampled_hashes, total_live_hashes)`.
    pub fn sample_hashes(
        &self,
        now: Instant,
        limit: usize,
        rng: &mut impl RngCore,
    ) -> (Vec<DhtHash>, usize) {
        let mut live: Vec<DhtHash> = self
            .hashes
            .iter()
            .filter_map(|(&hash, entry)| {
                if entry
                    .peers
                    .values()
                    .any(|&ts| !is_expired(ts, now, self.peer_ttl))
                {
                    Some(hash)
                } else {
                    None
                }
            })
            .collect();

        let total = live.len();
        if limit == 0 || total == 0 {
            return (Vec::new(), total);
        }

        // Sort before partial_shuffle so output is deterministic under seeded PRNGs.
        live.sort_unstable();
        let count = limit.min(total);
        let (chosen, _) = live.partial_shuffle(rng, count);
        (chosen.to_vec(), total)
    }

    fn prune_expired(&mut self, now: Instant) {
        self.hashes.retain(|_, entry| {
            entry
                .peers
                .retain(|_, &mut ts| !is_expired(ts, now, self.peer_ttl));
            if let Some(&max_ts) = entry.peers.values().max() {
                entry.last_activity = max_ts;
                true
            } else {
                false
            }
        });
    }
}

fn is_expired(last_seen: Instant, now: Instant, ttl: Duration) -> bool {
    now.saturating_duration_since(last_seen) > ttl
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::net::{Ipv4Addr, SocketAddrV4};

    use rand::SeedableRng;
    use rand::rngs::StdRng;

    use super::*;

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("non-zero")
    }

    fn peer(octet: u8, port: u16) -> CanonicalAddr {
        CanonicalAddr::from_v4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, octet), port))
    }

    fn hash(tag: u8) -> DhtHash {
        DhtHash::new([tag; 20])
    }

    #[test]
    fn in_place_refresh_and_ttl_expiry() {
        let t0 = Instant::now();
        let ttl = Duration::from_mins(30);
        let mut store = PeerStore::with_limits(nz(16), nz(8), ttl);

        let h = hash(1);
        let p1 = peer(1, 6881);
        let p2 = peer(2, 6881);

        store.put_peer(h, p1, t0);
        store.put_peer(h, p2, t0);
        // Refresh p1 at t0 + 20m; backward clock jump does not regress p1's timestamp.
        let t_refresh = t0 + Duration::from_mins(20);
        store.put_peer(h, p1, t_refresh);
        store.put_peer(h, p1, t0);
        assert_eq!(store.peer_count_for(&h), 2);

        // At t0 + 30m: both still live (<= ttl).
        assert_eq!(store.get_peers(&h, t0 + ttl, 10).len(), 2);

        // At t0 + 30m + 1s: p2 is expired, p1 (refreshed at +20m) remains live!
        let t_p2_expired = t0 + ttl + Duration::from_secs(1);
        assert_eq!(store.get_peers(&h, t_p2_expired, 10), vec![p1]);

        // At t_refresh + 30m + 1s: p1 also expires.
        let t_all_expired = t_refresh + ttl + Duration::from_secs(1);
        assert_eq!(store.get_peers(&h, t_all_expired, 10), []);
    }

    #[test]
    fn capacity_eviction_prunes_expired_first_then_evicts_oldest() {
        let t0 = Instant::now();
        let ttl = Duration::from_mins(10);
        let mut store = PeerStore::with_limits(nz(3), nz(2), ttl);

        // Per-hash peer cap = 2: expired peer pruned before evicting live peer.
        let h1 = hash(1);
        let p_old = peer(1, 6881);
        let p_fresh = peer(2, 6881);
        let p_third = peer(3, 6881);
        store.put_peer(h1, p_old, t0);
        store.put_peer(h1, p_fresh, t0 + Duration::from_mins(5));
        store.put_peer(h1, p_third, t0 + Duration::from_mins(6));
        // Neither expired yet, so p_old (oldest) is evicted and p_fresh survives.
        let peers_h1 = store.get_peers(&h1, t0 + Duration::from_mins(6), 10);
        assert_eq!(peers_h1.len(), 2);
        assert!(peers_h1.contains(&p_fresh));
        assert!(peers_h1.contains(&p_third));

        // When one entry IS expired, adding a new peer prunes the expired one and keeps the live one.
        let t_expire_fresh = t0 + Duration::from_mins(5) + ttl + Duration::from_secs(1);
        let p_fourth = peer(4, 6881);
        // p_third (at +6m) is still live at t_expire_fresh (+15m01s, expired at +16m); p_fresh (+5m) is expired!
        store.put_peer(h1, p_fourth, t_expire_fresh);
        let peers_after_prune = store.get_peers(&h1, t_expire_fresh, 10);
        assert_eq!(peers_after_prune, vec![p_fourth, p_third]);

        // Global hash cap = 3: expired hash pruned first, else oldest last_activity evicted.
        let h2 = hash(2);
        let h3 = hash(3);
        let h4 = hash(4);
        store.put_peer(h2, peer(10, 6881), t_expire_fresh);
        store.put_peer(h3, peer(11, 6881), t_expire_fresh + Duration::from_secs(10));
        assert_eq!(store.hash_count(), 3);

        // All 3 hashes are live at t_expire_fresh + 20s; inserting h4 evicts h1 (h1 and h2
        // both had activity at t_expire_fresh, tie-broken by DhtHash: h1 < h2).
        let t_insert_h4 = t_expire_fresh + Duration::from_secs(20);
        store.put_peer(h4, peer(12, 6881), t_insert_h4);
        assert_eq!(store.hash_count(), 3);
        assert_eq!(store.get_peers(&h1, t_insert_h4, 10), []);
        assert_eq!(store.get_peers(&h3, t_insert_h4, 10).len(), 1);
        assert_eq!(store.get_peers(&h4, t_insert_h4, 10).len(), 1);

        // When global cap is full but one hash (h2) is expired, inserting h5 prunes h2
        // without evicting still-live h3 or h4.
        let t_expire_h2 = t_expire_fresh + ttl + Duration::from_secs(1);
        let h5 = hash(5);
        store.put_peer(h5, peer(13, 6881), t_expire_h2);
        assert_eq!(store.hash_count(), 3);
        assert_eq!(store.get_peers(&h2, t_expire_h2, 10), []);
        assert_eq!(store.get_peers(&h3, t_expire_h2, 10).len(), 1);
        assert_eq!(store.get_peers(&h4, t_expire_h2, 10).len(), 1);
        assert_eq!(store.get_peers(&h5, t_expire_h2, 10).len(), 1);
    }

    #[test]
    fn sample_hashes_returns_distinct_live_hashes_and_total_count() {
        let mut rng = StdRng::seed_from_u64(2025);
        let t0 = Instant::now();
        let ttl = Duration::from_mins(10);
        let mut store = PeerStore::with_limits(nz(16), nz(4), ttl);

        // Two hashes that will expire before sampling.
        store.put_peer(hash(1), peer(1, 6881), t0);
        store.put_peer(hash(2), peer(2, 6881), t0);

        // Five hashes that remain live at t_sample.
        let t_live = t0 + Duration::from_mins(5);
        for tag in 10..15u8 {
            store.put_peer(hash(tag), peer(tag, 6881), t_live);
        }

        let t_sample = t0 + ttl + Duration::from_secs(1);
        let (sampled, total) = store.sample_hashes(t_sample, 3, &mut rng);
        assert_eq!(total, 5);
        assert_eq!(sampled.len(), 3);
        let unique: HashSet<DhtHash> = sampled.iter().copied().collect();
        assert_eq!(unique.len(), 3);
        for h in &sampled {
            assert!(h.as_bytes()[0] >= 10);
        }

        // Requesting more than total returns all 5 distinct live hashes.
        let (all_live, total_all) = store.sample_hashes(t_sample, 20, &mut rng);
        assert_eq!(total_all, 5);
        assert_eq!(all_live.len(), 5);
        assert_eq!(all_live.iter().copied().collect::<HashSet<_>>().len(), 5);

        // limit == 0 still reports accurate total live hash count.
        let (empty, total_zero) = store.sample_hashes(t_sample, 0, &mut rng);
        assert_eq!(empty, []);
        assert_eq!(total_zero, 5);
    }
}
