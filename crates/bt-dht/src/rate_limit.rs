//! Token-bucket rate limiter and O(1)-amortized two-generation per-IP limiter.

use std::net::IpAddr;
use std::num::NonZeroUsize;
use std::time::Instant;

use bt_config::RateLimit;
pub use bt_config::rate_limit::{DEFAULT_MAX_IP_ENTRIES, TokenBucket};

use crate::addr::canonicalize_ip;

/// Bounded O(1)-amortized two-generation per-IP token-bucket rate limiter.
///
/// Wraps [`bt_config::rate_limit::KeyedIpLimiter`] with IPv4-mapped IPv6 canonicalization
/// (`::ffff:a.b.c.d` -> `a.b.c.d`).
#[derive(Debug)]
pub struct KeyedIpLimiter(bt_config::rate_limit::KeyedIpLimiter<IpAddr>);

impl KeyedIpLimiter {
    /// Creates a [`KeyedIpLimiter`] with [`DEFAULT_MAX_IP_ENTRIES`] (`16_384`) total capacity.
    #[must_use]
    pub fn new(limit: RateLimit) -> Self {
        Self(bt_config::rate_limit::KeyedIpLimiter::new(limit))
    }

    /// Creates a [`KeyedIpLimiter`] bounded to at most `2 * (max_entries / 2).max(1)` entries.
    #[must_use]
    pub fn with_max_entries(limit: RateLimit, max_entries: NonZeroUsize) -> Self {
        Self(bt_config::rate_limit::KeyedIpLimiter::with_max_entries(
            limit,
            max_entries,
        ))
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

    /// Attempts to acquire one token for `ip` at `now` (unmapping IPv4-mapped IPv6 first).
    pub fn try_acquire(&mut self, ip: IpAddr, now: Instant) -> bool {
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

    #[test]
    fn token_bucket_burst_refill_clamp_and_backward_clock() {
        let t0 = Instant::now();
        let mut bucket = TokenBucket::new(rate_limit(10.0, 3), t0);
        assert!((bucket.available_tokens(t0) - 3.0).abs() < 1e-9);

        // Initial burst of 3 succeeds, 4th is rejected.
        assert!(bucket.try_acquire(t0));
        assert!((bucket.available_tokens(t0) - 2.0).abs() < 1e-9);
        assert!(bucket.try_acquire(t0));
        assert!(bucket.try_acquire(t0));
        assert!(!bucket.try_acquire(t0));
        assert!(bucket.available_tokens(t0) < 1e-9);

        // 50ms at 10 rps adds 0.5 tokens (still < 1.0).
        let t1 = t0 + Duration::from_millis(50);
        assert!((bucket.available_tokens(t1) - 0.5).abs() < 1e-6);
        assert!(!bucket.try_acquire(t1));

        // Backward clock jump from t1 back to t0 must neither refill nor regress watermark.
        assert!((bucket.available_tokens(t0) - 0.5).abs() < 1e-6);
        assert!(!bucket.try_acquire(t0));

        // Another 50ms from t1 reaches t0 + 100ms (1.0 token total -> succeeds once).
        let t2 = t0 + Duration::from_millis(100);
        assert!((bucket.available_tokens(t2) - 1.0).abs() < 1e-6);
        assert!(bucket.try_acquire(t2));
        assert!(!bucket.try_acquire(t2));

        // Long idle clamps at burst=3 rather than accumulating unbounded tokens.
        let t3 = t2 + Duration::from_secs(60);
        assert!((bucket.available_tokens(t3) - 3.0).abs() < 1e-9);
        assert!(bucket.try_acquire(t3));
        assert!(bucket.try_acquire(t3));
        assert!(bucket.try_acquire(t3));
        assert!(!bucket.try_acquire(t3));
    }

    #[test]
    fn token_bucket_extreme_rps_clamps_without_nan_or_inf() {
        let t0 = Instant::now();
        let mut bucket = TokenBucket::new(rate_limit(f64::MAX, 2), t0);

        assert!(bucket.try_acquire(t0));
        assert!(bucket.try_acquire(t0));
        assert!(!bucket.try_acquire(t0));

        // Even when elapsed * f64::MAX overflows to +inf, tokens clamp cleanly to burst (2.0).
        let t1 = t0 + Duration::from_secs(1);
        let avail = bucket.available_tokens(t1);
        assert!(avail.is_finite());
        assert!((avail - 2.0).abs() < 1e-9);

        assert!(bucket.try_acquire(t1));
        assert!(bucket.try_acquire(t1));
        assert!(!bucket.try_acquire(t1));
        assert!(bucket.available_tokens(t1).is_finite());
    }

    #[test]
    fn token_bucket_huge_elapsed_duration_clamps_without_overflow() {
        let t0 = Instant::now();
        let mut bucket = TokenBucket::new(rate_limit(1e300, 3), t0);

        assert!(bucket.try_acquire(t0));
        assert!(bucket.try_acquire(t0));
        assert!(bucket.try_acquire(t0));
        assert!(!bucket.try_acquire(t0));

        // Huge elapsed duration * 1e300 overflows `f64` to `+inf`; guard must clamp to burst (3.0).
        let t_far = t0 + Duration::from_secs(1_000_000_000);
        let avail = bucket.available_tokens(t_far);
        assert!(avail.is_finite());
        assert!((avail - 3.0).abs() < 1e-9);

        assert!(bucket.try_acquire(t_far));
        assert!(bucket.tokens().is_finite());
        assert!(bucket.tokens() <= 2.0 + 1e-9);
    }

    #[test]
    fn keyed_ip_limiter_generation_swap_promotion_cap_and_v4_mapped() {
        let t0 = Instant::now();
        let mut limiter =
            KeyedIpLimiter::with_max_entries(rate_limit(1.0, 1), NonZeroUsize::new(4).unwrap());
        assert_eq!(limiter.generation_cap(), 2);

        let ip1 = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1));
        let ip2 = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 2));
        let ip3 = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 3));
        let ip4 = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 4));
        let ip5 = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 5));

        // Fill generation 1 (current = {ip1, ip2}).
        assert!(limiter.try_acquire(ip1, t0));
        assert!(!limiter.try_acquire(ip1, t0));
        assert!(limiter.try_acquire(ip2, t0));
        assert_eq!(limiter.len(), 2);

        // Inserting ip3 rotates {ip1, ip2} to previous and starts current = {ip3}.
        assert!(limiter.try_acquire(ip3, t0));
        assert_eq!(limiter.len(), 3);

        // Accessing ip1 promotes it from previous -> current while preserving its exhausted bucket!
        assert!(!limiter.try_acquire(ip1, t0));
        assert_eq!(limiter.len(), 3);

        // Inserting ip4 rotates current ({ip3, ip1}) -> previous, evicting ip2!
        assert!(limiter.try_acquire(ip4, t0));
        assert_eq!(limiter.len(), 3);

        // ip2 was evicted, so at the same instant t0 it gets a fresh bucket.
        assert!(limiter.try_acquire(ip2, t0));
        assert_eq!(limiter.len(), 4);

        // Flood beyond max_entries never exceeds 4 entries.
        for octet in 10..50u8 {
            let ip = IpAddr::V4(Ipv4Addr::new(198, 51, 101, octet));
            assert!(limiter.try_acquire(ip, t0));
            assert!(limiter.len() <= 4);
        }

        // IPv4-mapped IPv6 canonicalizes to the same IPv4 bucket.
        let v4_mapped_ip5 = IpAddr::V6(Ipv4Addr::new(198, 51, 100, 5).to_ipv6_mapped());
        assert!(limiter.try_acquire(ip5, t0));
        assert!(
            !limiter.try_acquire(v4_mapped_ip5, t0),
            "IPv4-mapped IPv6 must share the native IPv4 bucket"
        );
    }

    #[test]
    fn keyed_ip_limiter_small_max_entries_floor_at_one_per_generation() {
        let t0 = Instant::now();
        for max_entries in [1usize, 3] {
            let mut limiter = KeyedIpLimiter::with_max_entries(
                rate_limit(1.0, 1),
                NonZeroUsize::new(max_entries).expect("non-zero"),
            );
            assert_eq!(limiter.generation_cap(), 1);
            for octet in 1..=10u8 {
                let ip = IpAddr::V4(Ipv4Addr::new(198, 51, 102, octet));
                assert!(limiter.try_acquire(ip, t0));
                assert!(limiter.len() <= 2);
            }
        }
    }
}
