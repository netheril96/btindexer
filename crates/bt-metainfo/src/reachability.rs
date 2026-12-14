//! Bounded, shard-atomic negative peer-reachability cache for repeated connect timeouts.

use std::net::{SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::{NonZeroU8, NonZeroUsize};
use std::time::{Duration, Instant};

use quick_cache::sync::{Cache, EntryAction, EntryResult};

/// Default capacity of [`PeerReachabilityCache`] (`65_536` peer `(IP, port)` entries).
pub const DEFAULT_PEER_REACHABILITY_CAPACITY: NonZeroUsize = NonZeroUsize::new(65_536).unwrap();

/// Default number of consecutive connect timeouts before a peer endpoint is suppressed (`2`).
pub const DEFAULT_CONSECUTIVE_TIMEOUT_THRESHOLD: NonZeroU8 = NonZeroU8::new(2).unwrap();

/// Default cooldown window during which a suppressed peer endpoint is skipped (`300 seconds`).
pub const DEFAULT_PEER_SUPPRESSION_COOLDOWN: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PeerFailureState {
    consecutive_timeouts: u8,
    suppressed_until: Option<Instant>,
}

/// Bounded, shard-atomic negative reachability cache keyed by canonical `(IP, port)`.
///
/// Suppresses a peer endpoint for a configured cooldown after `threshold` consecutive transport
/// connect timeouts (`TransportError::Timeout`), and clears suppression immediately upon any
/// reachable response or cooldown expiry.
pub struct PeerReachabilityCache {
    entries: Cache<SocketAddr, PeerFailureState>,
    threshold: NonZeroU8,
    cooldown: Duration,
}

impl Default for PeerReachabilityCache {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for PeerReachabilityCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerReachabilityCache")
            .field("threshold", &self.threshold)
            .field("cooldown", &self.cooldown)
            .field("len", &self.entries.len())
            .finish_non_exhaustive()
    }
}

impl PeerReachabilityCache {
    /// Creates a [`PeerReachabilityCache`] with default capacity (`65_536`), threshold (`2`),
    /// and cooldown (`300s`).
    #[must_use]
    pub fn new() -> Self {
        Self::with_params(
            DEFAULT_PEER_REACHABILITY_CAPACITY,
            DEFAULT_CONSECUTIVE_TIMEOUT_THRESHOLD,
            DEFAULT_PEER_SUPPRESSION_COOLDOWN,
        )
    }

    /// Creates a [`PeerReachabilityCache`] with explicit capacity, timeout threshold, and cooldown.
    #[must_use]
    pub fn with_params(capacity: NonZeroUsize, threshold: NonZeroU8, cooldown: Duration) -> Self {
        Self {
            entries: Cache::new(capacity.get()),
            threshold,
            cooldown,
        }
    }

    /// Returns `true` if `addr` is currently within its negative suppression cooldown at `now`.
    ///
    /// Lazily removes expired entries TOCTOU-safely via `remove_if`.
    #[must_use]
    pub fn is_suppressed(&self, addr: SocketAddr, now: Instant) -> bool {
        let addr = canonicalize_peer_socket_addr(addr);
        if self.cooldown.is_zero() {
            return false;
        }
        let Some(state) = self.entries.get(&addr) else {
            return false;
        };
        let Some(until) = state.suppressed_until else {
            return false;
        };
        if now < until {
            return true;
        }
        let _ = self
            .entries
            .remove_if(&addr, |cur| cur.suppressed_until.is_some_and(|u| now >= u));
        false
    }

    /// Records a transport connect timeout for `addr` at `now`, updating consecutive timeout state
    /// shard-atomically.
    pub fn record_connect_timeout(&self, addr: SocketAddr, now: Instant) {
        let addr = canonicalize_peer_socket_addr(addr);
        if self.cooldown.is_zero() {
            return;
        }
        let threshold = self.threshold;
        let cooldown = self.cooldown;
        match self.entries.entry(&addr, None, |_key, state| {
            *state = next_failure_state(Some(*state), now, threshold, cooldown);
            EntryAction::Retain(())
        }) {
            EntryResult::Retained(()) | EntryResult::Removed(..) | EntryResult::Timeout => {}
            EntryResult::Vacant(guard) | EntryResult::Replaced(guard, _) => {
                let _ = guard.insert(next_failure_state(None, now, threshold, cooldown));
            }
        }
    }

    /// Clears any recorded failure/suppression state for `addr` after a reachable response.
    pub fn record_reachable(&self, addr: SocketAddr) {
        let addr = canonicalize_peer_socket_addr(addr);
        let _ = self.entries.remove(&addr);
    }
}

const fn canonicalize_peer_socket_addr(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V4(v4) => SocketAddr::V4(v4),
        SocketAddr::V6(v6) => match v6.ip().to_ipv4_mapped() {
            Some(v4) => SocketAddr::V4(SocketAddrV4::new(v4, v6.port())),
            None => SocketAddr::V6(SocketAddrV6::new(*v6.ip(), v6.port(), 0, v6.scope_id())),
        },
    }
}

fn next_failure_state(
    prev: Option<PeerFailureState>,
    now: Instant,
    threshold: NonZeroU8,
    cooldown: Duration,
) -> PeerFailureState {
    let new_until = now.checked_add(cooldown);
    let prev_expired = prev
        .and_then(|p| p.suppressed_until)
        .is_some_and(|old_until| now >= old_until);
    let consecutive_timeouts = if prev_expired {
        1
    } else {
        prev.map_or(0, |p| p.consecutive_timeouts).saturating_add(1)
    };

    let suppressed_until = if consecutive_timeouts >= threshold.get() {
        let active_prev = prev.and_then(|p| p.suppressed_until).filter(|&u| u > now);
        match (active_prev, new_until) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, b) => b,
        }
    } else {
        None
    };

    PeerFailureState {
        consecutive_timeouts,
        suppressed_until,
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    use std::sync::{Arc, Barrier};

    use super::*;

    fn v4(d: u8, port: u16) -> SocketAddr {
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, d), port))
    }

    #[test]
    fn threshold_boundaries_exact_expiry_and_post_expiry_reset() {
        let t0 = Instant::now();
        let peer = v4(1, 6881);

        // threshold = 1 suppresses on the 1st timeout.
        let c1 = PeerReachabilityCache::with_params(
            NonZeroUsize::new(64).expect("nz"),
            NonZeroU8::new(1).expect("nz"),
            Duration::from_secs(60),
        );
        assert!(!c1.is_suppressed(peer, t0));
        c1.record_connect_timeout(peer, t0);
        assert!(c1.is_suppressed(peer, t0 + Duration::from_secs(59)));
        assert!(!c1.is_suppressed(peer, t0 + Duration::from_secs(60)));

        assert_eq!(DEFAULT_PEER_REACHABILITY_CAPACITY.get(), 65_536);
        assert_eq!(DEFAULT_PEER_SUPPRESSION_COOLDOWN, Duration::from_secs(300));

        // Default constructor uses threshold = 2 and cooldown = 300s.
        let c_default = PeerReachabilityCache::new();
        c_default.record_connect_timeout(peer, t0);
        assert!(!c_default.is_suppressed(peer, t0));
        c_default.record_connect_timeout(peer, t0);
        assert!(c_default.is_suppressed(peer, t0 + Duration::from_secs(299)));
        assert!(!c_default.is_suppressed(peer, t0 + Duration::from_secs(300)));

        // threshold = 2: 1st timeout does not suppress; 2nd timeout suppresses until t1 + 300s.
        let c2 = PeerReachabilityCache::with_params(
            NonZeroUsize::new(64).expect("nz"),
            NonZeroU8::new(2).expect("nz"),
            DEFAULT_PEER_SUPPRESSION_COOLDOWN,
        );
        c2.record_connect_timeout(peer, t0);
        assert!(!c2.is_suppressed(peer, t0));

        let t1 = t0 + Duration::from_secs(5);
        c2.record_connect_timeout(peer, t1);
        assert!(c2.is_suppressed(peer, t1));
        assert!(c2.is_suppressed(peer, t1 + Duration::from_secs(299)));
        // Exact boundary t1 + 300s is NOT suppressed (now >= until).
        assert!(!c2.is_suppressed(peer, t1 + Duration::from_secs(300)));

        // Even if is_suppressed was NOT called after expiry, a post-expiry timeout resets count
        // to 1 rather than re-suppressing immediately!
        let c_unpolled = PeerReachabilityCache::with_params(
            NonZeroUsize::new(64).expect("nz"),
            NonZeroU8::new(2).expect("nz"),
            DEFAULT_PEER_SUPPRESSION_COOLDOWN,
        );
        c_unpolled.record_connect_timeout(peer, t0);
        c_unpolled.record_connect_timeout(peer, t0);
        assert!(c_unpolled.is_suppressed(peer, t0 + Duration::from_secs(1)));
        let after_expiry = t0 + Duration::from_secs(300);
        c_unpolled.record_connect_timeout(peer, after_expiry);
        assert!(!c_unpolled.is_suppressed(peer, after_expiry));
        c_unpolled.record_connect_timeout(peer, after_expiry + Duration::from_secs(1));
        assert!(c_unpolled.is_suppressed(peer, after_expiry + Duration::from_secs(1)));
    }

    #[test]
    fn record_reachable_duration_zero_max_and_backward_clock_jump() {
        let t0 = Instant::now();
        let peer = v4(2, 6881);

        // record_reachable clears suppression and resets timeout streak.
        let cache = PeerReachabilityCache::with_params(
            NonZeroUsize::new(64).expect("nz"),
            NonZeroU8::new(2).expect("nz"),
            DEFAULT_PEER_SUPPRESSION_COOLDOWN,
        );
        cache.record_connect_timeout(peer, t0);
        cache.record_connect_timeout(peer, t0);
        assert!(cache.is_suppressed(peer, t0));
        cache.record_reachable(peer);
        assert!(!cache.is_suppressed(peer, t0));
        cache.record_connect_timeout(peer, t0);
        assert!(!cache.is_suppressed(peer, t0));

        // Backward clock jump preserves old_until.max(new_until).
        let t_later = t0 + Duration::from_secs(50);
        cache.record_connect_timeout(peer, t_later);
        assert!(cache.is_suppressed(peer, t_later));
        // Now a timeout arrives with an earlier timestamp t0 + 10s (backward jump):
        // old_until (t_later + 300s) must be preserved!
        cache.record_connect_timeout(peer, t0 + Duration::from_secs(10));
        assert!(cache.is_suppressed(peer, t_later + Duration::from_secs(299)));
        assert!(!cache.is_suppressed(peer, t_later + Duration::from_secs(300)));

        // Duration::ZERO never suppresses.
        let zero_cache = PeerReachabilityCache::with_params(
            NonZeroUsize::new(64).expect("nz"),
            NonZeroU8::new(1).expect("nz"),
            Duration::ZERO,
        );
        zero_cache.record_connect_timeout(peer, t0);
        assert!(!zero_cache.is_suppressed(peer, t0));

        // Duration::MAX never panics on Instant::checked_add overflow.
        let max_cache = PeerReachabilityCache::with_params(
            NonZeroUsize::new(64).expect("nz"),
            NonZeroU8::new(1).expect("nz"),
            Duration::MAX,
        );
        max_cache.record_connect_timeout(peer, t0);
        let _ = max_cache.is_suppressed(peer, t0);
    }

    #[test]
    fn canonicalization_port_isolation_and_bounded_capacity_eviction() {
        let t0 = Instant::now();
        let cache = PeerReachabilityCache::with_params(
            NonZeroUsize::new(64).expect("nz"),
            NonZeroU8::new(2).expect("nz"),
            Duration::from_secs(120),
        );

        // IPv4-mapped IPv6 shares failure state with native IPv4 on the same port.
        let native_v4 = v4(10, 6881);
        let mapped_v6: SocketAddr = "[::ffff:198.51.100.10]:6881".parse().expect("valid");
        cache.record_connect_timeout(native_v4, t0);
        cache.record_connect_timeout(mapped_v6, t0);
        assert!(cache.is_suppressed(native_v4, t0));
        assert!(cache.is_suppressed(mapped_v6, t0));

        // Different port on same IP is isolated (NAT-safe).
        let other_port = v4(10, 6882);
        assert!(!cache.is_suppressed(other_port, t0));

        // IPv6 flowinfo is zeroed at boundary.
        let v6_ip = Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 1);
        let v6_flow_a = SocketAddr::V6(SocketAddrV6::new(v6_ip, 6881, 0x1111, 0));
        let v6_flow_b = SocketAddr::V6(SocketAddrV6::new(v6_ip, 6881, 0x2222, 0));
        cache.record_connect_timeout(v6_flow_a, t0);
        cache.record_connect_timeout(v6_flow_b, t0);
        assert!(cache.is_suppressed(SocketAddr::new(IpAddr::V6(v6_ip), 6881), t0));
        cache.record_reachable(v6_flow_a);
        assert!(!cache.is_suppressed(v6_flow_b, t0));

        // Bounded capacity eviction via quick_cache: inserting 128 distinct peers into capacity 16
        // must evict older entries rather than growing unboundedly.
        let small = PeerReachabilityCache::with_params(
            NonZeroUsize::new(16).expect("nz"),
            NonZeroU8::new(1).expect("nz"),
            Duration::from_secs(120),
        );
        for port in 1..=128u16 {
            small.record_connect_timeout(v4(50, port), t0);
        }
        assert!(small.entries.len() <= 16);
    }

    #[test]
    fn concurrent_timeouts_suppressions_and_reachable_resets_never_lose_increments() {
        let t0 = Instant::now();
        let peer_atomic = v4(99, 6881);

        // 8 threads each record 1 timeout on the same SocketAddr with threshold = 8:
        // zero lost increments means all 8 increments accumulate and suppress the peer!
        let cache = Arc::new(PeerReachabilityCache::with_params(
            NonZeroUsize::new(256).expect("nz"),
            NonZeroU8::new(8).expect("nz"),
            Duration::from_secs(120),
        ));
        let barrier = Arc::new(Barrier::new(8));
        let mut handles = Vec::new();
        for tid in 0..8u16 {
            let c = Arc::clone(&cache);
            let b = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                c.record_connect_timeout(peer_atomic, t0);
                // Also hammer mixed concurrent reads/removals/expiries on shared peers.
                for step in 0..200u16 {
                    let p = v4(100, 6000 + (step % 16));
                    let now = t0 + Duration::from_secs(u64::from(step * 10));
                    match (tid + step) % 3 {
                        0 => c.record_connect_timeout(p, now),
                        1 => {
                            let _ = c.is_suppressed(p, now);
                        }
                        _ => c.record_reachable(p),
                    }
                }
            }));
        }
        for h in handles {
            h.join().expect("thread join");
        }

        assert!(
            cache.is_suppressed(peer_atomic, t0),
            "8 concurrent timeouts with threshold=8 must not lose increments"
        );
    }
}
