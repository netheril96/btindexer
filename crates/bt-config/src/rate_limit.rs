//! Generic token-bucket rate limiter and O(1)-amortized two-generation keyed limiter.

use std::collections::HashMap;
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::time::Instant;

use crate::RateLimit;

/// Default maximum total entries tracked across both generations in [`KeyedIpLimiter`].
pub const DEFAULT_MAX_IP_ENTRIES: usize = 16_384;

/// Token-bucket rate limiter parameterized by [`RateLimit`].
#[derive(Debug, Clone)]
pub struct TokenBucket {
    rps: f64,
    burst: f64,
    tokens: f64,
    last_refill: Instant,
}

impl TokenBucket {
    /// Creates a full [`TokenBucket`] from `limit` initialized at `now`.
    #[must_use]
    pub fn new(limit: RateLimit, now: Instant) -> Self {
        let burst = f64::from(limit.burst().get());
        Self {
            rps: limit.rps().get(),
            burst,
            tokens: burst,
            last_refill: now,
        }
    }

    /// Returns the currently stored token count without refilling.
    #[must_use]
    pub const fn tokens(&self) -> f64 {
        self.tokens
    }

    /// Returns the estimated available tokens at `now` without consuming any.
    #[must_use]
    pub fn available_tokens(&self, now: Instant) -> f64 {
        self.refilled_tokens(now)
    }

    /// Refills up to `burst` based on monotonic elapsed time and consumes one token if available.
    ///
    /// Backward clock jumps (`now < last_refill`) do not advance `last_refill` or lose tokens.
    pub fn try_acquire(&mut self, now: Instant) -> bool {
        if now > self.last_refill {
            self.tokens = self.refilled_tokens(now);
            self.last_refill = now;
        }
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    fn refilled_tokens(&self, now: Instant) -> f64 {
        let elapsed = now.saturating_duration_since(self.last_refill);
        if elapsed.is_zero() {
            return self.tokens;
        }
        let added = elapsed.as_secs_f64() * self.rps;
        let refilled = self.tokens + added;
        if refilled.is_finite() {
            refilled.min(self.burst)
        } else {
            self.burst
        }
    }
}

/// Bounded O(1)-amortized two-generation keyed token-bucket rate limiter.
///
/// Maintains `current` and `previous` maps, each capped at `(max_entries / 2).max(1)` entries
/// (default `8_192` per generation, `16_384` total). Lookups hit `current` directly,
/// promote hits from `previous` into `current`, and rotate `previous = current; current = new`
/// when `current` reaches its cap—avoiding O(N) eviction scans under spoofed-key floods.
#[derive(Debug)]
pub struct KeyedIpLimiter<K> {
    limit: RateLimit,
    generation_cap: usize,
    current: HashMap<K, TokenBucket>,
    previous: HashMap<K, TokenBucket>,
}

impl<K: Eq + Hash> KeyedIpLimiter<K> {
    /// Creates a [`KeyedIpLimiter`] with [`DEFAULT_MAX_IP_ENTRIES`] (`16_384`) total capacity.
    #[must_use]
    pub fn new(limit: RateLimit) -> Self {
        Self::with_max_entries(
            limit,
            const { NonZeroUsize::new(DEFAULT_MAX_IP_ENTRIES).unwrap() },
        )
    }

    /// Creates a [`KeyedIpLimiter`] bounded to at most `2 * (max_entries / 2).max(1)` entries.
    #[must_use]
    pub fn with_max_entries(limit: RateLimit, max_entries: NonZeroUsize) -> Self {
        let generation_cap = (max_entries.get() / 2).max(1);
        Self {
            limit,
            generation_cap,
            current: HashMap::with_capacity(generation_cap.min(1024)),
            previous: HashMap::new(),
        }
    }

    /// Returns the per-generation capacity (`(max_entries / 2).max(1)`).
    #[must_use]
    pub const fn generation_cap(&self) -> usize {
        self.generation_cap
    }

    /// Returns the total number of buckets currently tracked across both generations.
    #[must_use]
    pub fn len(&self) -> usize {
        self.current.len() + self.previous.len()
    }

    /// Returns `true` if no buckets are currently stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.current.is_empty() && self.previous.is_empty()
    }

    /// Returns the number of entries in the active `current` generation map.
    #[must_use]
    pub fn current_len(&self) -> usize {
        self.current.len()
    }

    /// Returns the number of entries in the `previous` generation map.
    #[must_use]
    pub fn previous_len(&self) -> usize {
        self.previous.len()
    }

    /// Returns a reference to the bucket currently tracked for `key`, if present in either
    /// generation.
    #[must_use]
    pub fn get(&self, key: &K) -> Option<&TokenBucket> {
        self.current.get(key).or_else(|| self.previous.get(key))
    }

    /// Attempts to acquire one token for `key` at `now`.
    pub fn try_acquire(&mut self, key: K, now: Instant) -> bool {
        if let Some(bucket) = self.current.get_mut(&key) {
            return bucket.try_acquire(now);
        }
        if let Some(mut bucket) = self.previous.remove(&key) {
            let allowed = bucket.try_acquire(now);
            self.insert_current(key, bucket);
            return allowed;
        }
        let mut bucket = TokenBucket::new(self.limit, now);
        let allowed = bucket.try_acquire(now);
        self.insert_current(key, bucket);
        allowed
    }

    fn insert_current(&mut self, key: K, bucket: TokenBucket) {
        if self.current.len() >= self.generation_cap {
            self.previous = std::mem::take(&mut self.current);
            self.current.reserve(self.generation_cap.min(1024));
        }
        self.current.insert(key, bucket);
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;
    use std::time::Duration;

    use crate::PositiveF64;

    use super::*;

    fn rate_limit(rps: f64, burst: u32) -> RateLimit {
        RateLimit::new(
            PositiveF64::new(rps, "test.rps").expect("valid rps"),
            NonZeroU32::new(burst).expect("non-zero burst"),
        )
    }

    #[test]
    fn token_bucket_refill_backward_clock_and_overflow_guard() {
        let t0 = Instant::now();
        let mut bucket = TokenBucket::new(rate_limit(10.0, 2), t0);
        assert!(bucket.try_acquire(t0));
        assert!(bucket.try_acquire(t0));
        assert!(!bucket.try_acquire(t0));

        // 50ms at 10 rps adds 0.5 tokens (< 1.0).
        let t1 = t0 + Duration::from_millis(50);
        assert!((bucket.available_tokens(t1) - 0.5).abs() < 1e-6);
        assert!(!bucket.try_acquire(t1));

        // Backward clock jump from t1 to t0 neither refills nor loses tokens.
        assert!((bucket.available_tokens(t0) - 0.5).abs() < 1e-6);
        assert!(!bucket.try_acquire(t0));

        // Next 50ms reaches 1.0 token.
        let t2 = t0 + Duration::from_millis(100);
        assert!(bucket.try_acquire(t2));
        assert!(!bucket.try_acquire(t2));

        // Extreme rps * large duration overflows to +inf; guard clamps to burst=2.
        let mut overflow_bucket = TokenBucket::new(rate_limit(1e300, 2), t0);
        assert!(overflow_bucket.try_acquire(t0));
        assert!(overflow_bucket.try_acquire(t0));
        assert!(!overflow_bucket.try_acquire(t0));
        let t_far = t0 + Duration::from_secs(1_000_000_000);
        let avail = overflow_bucket.available_tokens(t_far);
        assert!(avail.is_finite());
        assert!((avail - 2.0).abs() < 1e-9);
        assert!(overflow_bucket.try_acquire(t_far));
        assert!(overflow_bucket.tokens().is_finite());
        assert!(overflow_bucket.tokens() <= 1.0 + 1e-9);
    }

    #[test]
    fn keyed_limiter_two_generation_rotation_eviction_and_key_isolation() {
        let t0 = Instant::now();
        let mut limiter =
            KeyedIpLimiter::with_max_entries(rate_limit(1.0, 1), NonZeroUsize::new(4).unwrap());
        assert_eq!(limiter.generation_cap(), 2);
        assert!(limiter.is_empty());

        // Distinct keys have isolated buckets.
        assert!(limiter.try_acquire("k1", t0));
        assert!(!limiter.try_acquire("k1", t0));
        assert!(limiter.try_acquire("k2", t0));
        assert_eq!(limiter.current_len(), 2);
        assert_eq!(limiter.previous_len(), 0);

        // Inserting k3 swaps {k1, k2} -> previous and places k3 in current.
        assert!(limiter.try_acquire("k3", t0));
        assert_eq!(limiter.current_len(), 1);
        assert_eq!(limiter.previous_len(), 2);

        // Accessing k1 promotes it from previous -> current while preserving exhausted state.
        assert!(!limiter.try_acquire("k1", t0));
        assert_eq!(limiter.current_len(), 2);
        assert_eq!(limiter.previous_len(), 1);

        // Inserting k4 rotates {k3, k1} -> previous, evicting k2!
        assert!(limiter.try_acquire("k4", t0));
        assert_eq!(limiter.current_len(), 1);
        assert_eq!(limiter.previous_len(), 2);
        assert!(limiter.get(&"k2").is_none());

        // Evicted k2 gets a fresh bucket at t0; promoted k1 stays exhausted.
        assert!(!limiter.try_acquire("k1", t0));
        assert!(limiter.try_acquire("k2", t0));
        assert!(limiter.len() <= 4);
    }
}
