//! O(1)-amortized two-generation per-IP token-bucket rate limiter.

use std::net::IpAddr;
use std::num::NonZeroUsize;
use std::time::Instant;

use bt_config::RateLimit;
pub use bt_config::rate_limit::DEFAULT_MAX_IP_ENTRIES;
use bt_config::rate_limit::KeyedIpLimiter;
use bt_protocol::net::canonicalize_ip;

/// Bounded O(1)-amortized two-generation per-IP token-bucket rate limiter.
///
/// Wraps [`bt_config::rate_limit::KeyedIpLimiter`] with IPv4-mapped IPv6 canonicalization
/// (`::ffff:a.b.c.d` -> `a.b.c.d`), bounding memory to at most
/// `2 * (max_entries / 2).max(1)` entries without O(N) scans.
#[derive(Debug)]
pub struct PerIpLimiter(KeyedIpLimiter<IpAddr>);

impl PerIpLimiter {
    /// Creates a [`PerIpLimiter`] bounded to at most `2 * (max_entries / 2).max(1)` entries.
    #[must_use]
    pub fn new(limit: RateLimit, max_entries: NonZeroUsize) -> Self {
        Self(KeyedIpLimiter::with_max_entries(limit, max_entries))
    }

    /// Returns the per-generation capacity (`(max_entries / 2).max(1)`).
    #[must_use]
    pub const fn generation_cap(&self) -> usize {
        self.0.generation_cap()
    }

    /// Returns the total number of IP buckets currently tracked across both generations.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns `true` if no IP buckets are currently stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Attempts to consume one token for `ip` at `now` (unmapping IPv4-mapped IPv6 first).
    ///
    /// Backward clock jumps (`now < last_refill`) do not advance `last_refill` or drain tokens.
    pub fn check_and_take(&mut self, ip: IpAddr, now: Instant) -> bool {
        self.0.try_acquire(canonicalize_ip(ip), now)
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;
    use std::num::NonZeroU32;
    use std::time::Duration;

    use bt_config::PositiveF64;

    use super::*;

    fn rate_limit(rps: f64, burst: u32) -> RateLimit {
        RateLimit::new(
            PositiveF64::new(rps, "test.rps").expect("valid rps"),
            NonZeroU32::new(burst).expect("non-zero burst"),
        )
    }

    fn default_cap() -> NonZeroUsize {
        NonZeroUsize::new(DEFAULT_MAX_IP_ENTRIES).expect("non-zero default")
    }

    fn nth_ipv4(idx: usize) -> IpAddr {
        let val = u32::try_from(idx + 1).expect("fits u32");
        let [a, b, c, d] = val.to_be_bytes();
        IpAddr::V4(Ipv4Addr::new(0x0a | (a & 0x0f), b, c, d))
    }

    #[test]
    fn ipv4_mapped_ipv6_canonicalizes_to_ipv4_bucket() {
        let t0 = Instant::now();
        let mut limiter = PerIpLimiter::new(rate_limit(1.0, 1), default_cap());

        let v4: IpAddr = "1.2.3.4".parse().expect("valid v4");
        let v4_mapped: IpAddr = "::ffff:1.2.3.4".parse().expect("valid v4-mapped");
        let native_v6: IpAddr = "2001:db8::1".parse().expect("valid v6");

        // First request via IPv4 exhausts the shared burst=1 bucket.
        assert!(limiter.check_and_take(v4, t0));
        assert!(!limiter.check_and_take(v4_mapped, t0));
        assert_eq!(limiter.len(), 1);

        // Native IPv6 gets its own distinct bucket.
        assert!(limiter.check_and_take(native_v6, t0));
        assert_eq!(limiter.len(), 2);

        // Reverse order: mapped first, native IPv4 second.
        let v4_b = IpAddr::V4(Ipv4Addr::new(5, 6, 7, 8));
        let v4_b_mapped = IpAddr::V6(Ipv4Addr::new(5, 6, 7, 8).to_ipv6_mapped());
        assert!(limiter.check_and_take(v4_b_mapped, t0));
        assert!(!limiter.check_and_take(v4_b, t0));
        assert_eq!(limiter.len(), 3);
    }

    #[test]
    fn burst_one_refill_duration_zero_and_backward_clock_jump() {
        let t0 = Instant::now();
        let mut limiter = PerIpLimiter::new(rate_limit(2.0, 1), default_cap());
        let ip: IpAddr = "198.51.100.10".parse().expect("valid");

        // Initial burst = 1 succeeds, immediate Duration::ZERO repeat fails.
        assert!(limiter.check_and_take(ip, t0));
        assert!(!limiter.check_and_take(ip, t0));

        // 250ms at 2.0 rps yields 0.5 tokens -> still denied.
        let t1 = t0 + Duration::from_millis(250);
        assert!(!limiter.check_and_take(ip, t1));

        // Backward clock jump from t1 back to t0 does not lose partial tokens or regress watermark.
        assert!(!limiter.check_and_take(ip, t0));

        // At t0 + 500ms, 1.0 full token has accumulated -> allowed once, then denied.
        let t2 = t0 + Duration::from_millis(500);
        assert!(limiter.check_and_take(ip, t2));
        assert!(!limiter.check_and_take(ip, t2));

        // Long idle clamps at burst = 1 (never accumulates > 1 token).
        let t3 = t2 + Duration::from_secs(600);
        assert!(limiter.check_and_take(ip, t3));
        assert!(!limiter.check_and_take(ip, t3));
    }

    #[test]
    fn huge_elapsed_and_extreme_rps_clamp_without_nan_or_inf() {
        let t0 = Instant::now();
        let mut limiter = PerIpLimiter::new(rate_limit(f64::MAX, 2), default_cap());
        let ip: IpAddr = "203.0.113.9".parse().expect("valid");

        assert!(limiter.check_and_take(ip, t0));
        assert!(limiter.check_and_take(ip, t0));
        assert!(!limiter.check_and_take(ip, t0));

        // Huge elapsed time with f64::MAX overflows product to +inf, must clamp cleanly to burst=2.
        let t1 = t0 + Duration::from_secs(10_000_000);
        assert!(limiter.check_and_take(ip, t1));
        assert!(limiter.check_and_take(ip, t1));
        assert!(!limiter.check_and_take(ip, t1));

        let bucket = limiter.0.get(&ip).expect("bucket present");
        assert!(bucket.tokens().is_finite());
        assert!(bucket.tokens() >= 0.0 && bucket.tokens() <= 2.0);
    }

    #[test]
    fn exact_8192_to_8193_generation_swap_promotion_and_eviction() {
        let t0 = Instant::now();
        let mut limiter = PerIpLimiter::new(rate_limit(1.0, 1), default_cap());
        assert_eq!(limiter.generation_cap(), 8_192);
        assert!(limiter.is_empty());

        // Insert 8_192 distinct IPs -> fills `current` exactly with empty `previous`.
        for i in 0..8_192 {
            assert!(limiter.check_and_take(nth_ipv4(i), t0));
        }
        assert_eq!(limiter.0.current_len(), 8_192);
        assert_eq!(limiter.0.previous_len(), 0);
        assert_eq!(limiter.len(), 8_192);

        // Inserting the 8_193rd IP swaps `current` -> `previous` and places it in new `current`.
        assert!(limiter.check_and_take(nth_ipv4(8_192), t0));
        assert_eq!(limiter.0.previous_len(), 8_192);
        assert_eq!(limiter.0.current_len(), 1);
        assert_eq!(limiter.len(), 8_193);

        // Accessing ip[0] promotes it from `previous` -> `current` while preserving its exhausted state.
        assert!(!limiter.check_and_take(nth_ipv4(0), t0));
        assert_eq!(limiter.0.previous_len(), 8_191);
        assert_eq!(limiter.0.current_len(), 2);
        assert_eq!(limiter.len(), 8_193);

        // Fill the remaining 8_190 slots in `current` (total 8_192 in `current`).
        for i in 8_193..16_383 {
            assert!(limiter.check_and_take(nth_ipv4(i), t0));
        }
        assert_eq!(limiter.0.current_len(), 8_192);
        assert_eq!(limiter.0.previous_len(), 8_191);

        // One more fresh IP rotates `current` -> `previous`, evicting old `previous` (including ip[1]).
        assert!(limiter.check_and_take(nth_ipv4(16_383), t0));
        assert_eq!(limiter.0.current_len(), 1);
        assert_eq!(limiter.0.previous_len(), 8_192);

        // ip[0] was promoted and is still in `previous`, so its exhausted state is preserved.
        assert!(!limiter.check_and_take(nth_ipv4(0), t0));

        // ip[1] was evicted, so at the same instant `t0` it gets a fresh bucket and succeeds.
        assert!(limiter.check_and_take(nth_ipv4(1), t0));
        assert!(limiter.len() <= DEFAULT_MAX_IP_ENTRIES);
    }

    #[test]
    fn small_max_entries_floors_generation_cap_at_one() {
        let t0 = Instant::now();
        for max_entries in [1usize, 3] {
            let mut limiter = PerIpLimiter::new(
                rate_limit(1.0, 1),
                NonZeroUsize::new(max_entries).expect("non-zero"),
            );
            assert_eq!(limiter.generation_cap(), 1);
            for i in 0..10 {
                assert!(limiter.check_and_take(nth_ipv4(i), t0));
                assert!(limiter.len() <= 2);
            }
        }
    }
}
