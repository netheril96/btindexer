use std::hash::Hash;
use std::num::NonZeroUsize;
use std::time::Duration;

use bt_dht::CanonicalAddr;
use bt_protocol::id::{DhtHash, NodeId};

use crate::traits::CrawlerDht;

use super::{DiscoveredTarget, VnodeSelector};

const DISCOVERED_PROBED_CACHE_CAPACITY: NonZeroUsize = NonZeroUsize::new(131_072).unwrap();
const DISCOVERED_PROBED_TTL: Duration = Duration::from_mins(5);
const PASSIVE_GET_PEERS_DEDUP_CAPACITY: NonZeroUsize = NonZeroUsize::new(16_384).unwrap();
const PASSIVE_GET_PEERS_DEDUP_TTL: Duration = Duration::from_secs(60);

/// Bounded capacity, TTL-evicting deduplication cache keyed by `K`.
pub(super) struct TtlDedupCache<K: Eq + Hash + Clone> {
    seen: quick_cache::sync::Cache<K, std::time::Instant>,
    ttl: Duration,
}

impl<K: Eq + Hash + Clone> TtlDedupCache<K> {
    pub(super) fn new(capacity: NonZeroUsize, ttl: Duration) -> Self {
        Self {
            seen: quick_cache::sync::Cache::new(capacity.get()),
            ttl,
        }
    }

    /// Returns `true` when `key` is unseen or its prior timestamp has aged at least `ttl`.
    /// When `ttl` is zero, deduplication is disabled and every key is admitted.
    pub(super) fn should_admit(&self, key: &K, now: std::time::Instant) -> bool {
        if self.ttl.is_zero() {
            return true;
        }
        self.seen
            .get(key)
            .is_none_or(|seen_at| now.saturating_duration_since(seen_at) >= self.ttl)
    }

    /// Records `key` as seen at `now` (no-op when `ttl` is zero).
    pub(super) fn mark_seen(&self, key: K, now: std::time::Instant) {
        if !self.ttl.is_zero() {
            self.seen.insert(key, now);
        }
    }
}

pub(super) struct DiscoveredNodeFilter {
    probed: TtlDedupCache<CanonicalAddr>,
}

impl DiscoveredNodeFilter {
    pub(super) fn new() -> Self {
        Self::with_params(DISCOVERED_PROBED_CACHE_CAPACITY, DISCOVERED_PROBED_TTL)
    }

    pub(super) fn with_params(capacity: NonZeroUsize, ttl: Duration) -> Self {
        Self {
            probed: TtlDedupCache::new(capacity, ttl),
        }
    }

    pub(super) fn select_target<D: CrawlerDht>(
        &self,
        dht: &D,
        selector: &VnodeSelector,
        id: NodeId,
        addr: CanonicalAddr,
        now: std::time::Instant,
    ) -> Option<DiscoveredTarget> {
        if !addr.is_routable_peer() {
            return None;
        }
        if !self.probed.should_admit(&addr, now) {
            return None;
        }
        let (vnodes, start_idx) = selector.next_vnode_offset(addr.family())?;
        for offset in 0..vnodes.len() {
            let vnode = vnodes[(start_idx + offset) % vnodes.len()];
            if dht.admits_discovered_node(vnode, id, addr) {
                return Some(DiscoveredTarget { vnode, addr });
            }
        }
        None
    }

    pub(super) fn mark_enqueued(&self, addr: CanonicalAddr, now: std::time::Instant) {
        self.probed.mark_seen(addr, now);
    }
}

pub(super) struct PassiveHashDedup(TtlDedupCache<DhtHash>);

impl PassiveHashDedup {
    pub(super) fn new() -> Self {
        Self::with_params(
            PASSIVE_GET_PEERS_DEDUP_CAPACITY,
            PASSIVE_GET_PEERS_DEDUP_TTL,
        )
    }

    pub(super) fn with_params(capacity: NonZeroUsize, ttl: Duration) -> Self {
        Self(TtlDedupCache::new(capacity, ttl))
    }

    pub(super) fn should_forward(&self, hash: DhtHash, now: std::time::Instant) -> bool {
        self.0.should_admit(&hash, now)
    }

    pub(super) fn mark_forwarded(&self, hash: DhtHash, now: std::time::Instant) {
        self.0.mark_seen(hash, now);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ttl_dedup_cache_handles_ttl_expiration_backward_clock_and_zero_ttl() {
        let earlier = std::time::Instant::now();
        let base = earlier + Duration::from_secs(60);
        let cache = TtlDedupCache::new(NonZeroUsize::new(8).unwrap(), Duration::from_secs(30));

        assert!(cache.should_admit(&1u32, base));
        cache.mark_seen(1u32, base);
        assert!(!cache.should_admit(&1u32, base + Duration::from_secs(29)));
        assert!(!cache.should_admit(&1u32, earlier));
        assert!(cache.should_admit(&1u32, base + Duration::from_secs(30)));
        assert!(cache.should_admit(&2u32, base));

        let disabled = TtlDedupCache::new(NonZeroUsize::new(8).unwrap(), Duration::ZERO);
        disabled.mark_seen(1u32, base);
        assert!(disabled.should_admit(&1u32, base));
    }
}
