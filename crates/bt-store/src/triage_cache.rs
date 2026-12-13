//! S3-FIFO durable triage cache paired with a separate non-evicting `in_flight` set.

use std::collections::HashSet;
use std::fmt;
use std::sync::{Mutex, PoisonError};

use bt_config::TriageCacheConfigResolved;
use bt_protocol::id::DhtHash;
use quick_cache::sync::Cache;

use crate::types::TorrentId;

/// Approximate memory budget per durable triage cache entry (`64` bytes).
pub const TRIAGE_CACHE_BYTES_PER_ENTRY: u64 = 64;

/// Minimum entry capacity for [`TriageCache::from_config`] (`1_024` entries).
pub const MIN_TRIAGE_CACHE_ENTRIES: usize = 1_024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DurableCacheEntry {
    Known(TorrentId),
    CoolingDown { retry_count: u8, next_retry_at: u64 },
    Banned,
}

/// Result of a Tier-1 in-memory triage lookup (`durable` cache + `in_flight` set).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier1Lookup {
    /// Hash is permanently known in `durable` with [`TorrentId`].
    Known(TorrentId),
    /// Hash is permanently banned in `durable`.
    Banned,
    /// Hash is actively cooling down (`now_unix < next_retry_at`).
    CoolingDown {
        /// Prior failure count.
        retry_count: u8,
        /// Unix timestamp (seconds) when retry becomes eligible.
        next_retry_at: u64,
    },
    /// Hash is currently being fetched by another in-flight worker.
    InFlight,
    /// Hash is absent from `in_flight` and not active in `durable` (or `CoolingDown` expired).
    Miss,
}

/// Atomic outcome of attempting to claim a [`DhtHash`] into the non-evicting `in_flight` set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimOutcome {
    /// Successfully inserted into `in_flight`; caller now owns the active fetch slot.
    Claimed,
    /// Already known in `durable` cache.
    Known(TorrentId),
    /// Already banned in `durable` cache.
    Banned,
    /// Already cooling down (`now_unix < next_retry_at`) in `durable` cache.
    CoolingDown {
        /// Prior failure count.
        retry_count: u8,
        /// Unix timestamp (seconds) when retry becomes eligible.
        next_retry_at: u64,
    },
    /// Already claimed by an active worker in `in_flight`.
    AlreadyInFlight,
}

/// Scan-resistant S3-FIFO triage cache (`durable`) with a separate non-evicting `in_flight` set.
///
/// Separating `in_flight` from `durable` guarantees two structural invariants:
/// 1. High-churn DHT scan traffic evicting `durable` entries can never evict active fetches.
/// 2. [`Self::release_in_flight`] removes solely from `in_flight`, so releasing a finished or
///    cancelled fetch can never clobber `Known`, `Banned`, or `CoolingDown` durable state.
///
/// # Lock Ordering
///
/// Methods that acquire multiple locks follow the strict global order
/// `promote_lock -> in_flight -> durable` (internal `quick_cache` shard lock), preventing deadlocks.
pub struct TriageCache {
    durable: Cache<DhtHash, DurableCacheEntry>,
    in_flight: Mutex<HashSet<DhtHash>>,
    promote_lock: Mutex<()>,
}

impl fmt::Debug for TriageCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TriageCache")
            .field("durable_len", &self.durable.len())
            .field("in_flight_len", &self.in_flight_len())
            .finish_non_exhaustive()
    }
}

impl TriageCache {
    /// Constructs a [`TriageCache`] sized from `cfg.memory_size` (`(bytes / 64).max(1_024)`).
    #[must_use]
    pub fn from_config(cfg: &TriageCacheConfigResolved) -> Self {
        let entries = usize::try_from(cfg.memory_size.as_bytes() / TRIAGE_CACHE_BYTES_PER_ENTRY)
            .unwrap_or(usize::MAX)
            .max(MIN_TRIAGE_CACHE_ENTRIES);
        Self::with_capacity(entries)
    }

    /// Constructs a [`TriageCache`] with an explicit `durable` capacity (floored at `1` entry).
    #[must_use]
    pub fn with_capacity(entries: usize) -> Self {
        Self {
            durable: Cache::new(entries.max(1)),
            in_flight: Mutex::new(HashSet::new()),
            promote_lock: Mutex::new(()),
        }
    }

    /// Performs a Tier-1 lookup checking `durable` (S3-FIFO) first, then `in_flight`.
    ///
    /// Expired `CoolingDown` entries (`now_unix >= next_retry_at`) do not short-circuit and fall
    /// through to check `in_flight` (returning [`Tier1Lookup::InFlight`] or [`Tier1Lookup::Miss`]).
    #[must_use]
    pub fn check_tier1(&self, hash: DhtHash, now_unix: u64) -> Tier1Lookup {
        if let Some(entry) = self.check_durable_active(hash, now_unix) {
            return entry;
        }
        let guard = self
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if guard.contains(&hash) {
            Tier1Lookup::InFlight
        } else {
            Tier1Lookup::Miss
        }
    }

    /// Atomically checks `durable` and `in_flight`, claiming `hash` into `in_flight` only when
    /// it is neither active in `durable` nor already `in_flight`.
    ///
    /// Uses a lock-free `durable` fast path; on miss/expired-cooldown, acquires `promote_lock`
    /// before `in_flight` (strict global lock order) and re-checks `durable` so concurrent
    /// `promote_*` calls cannot race with claiming.
    #[must_use]
    pub fn try_claim_in_flight(&self, hash: DhtHash, now_unix: u64) -> ClaimOutcome {
        if let Some(active) = self.check_durable_active(hash, now_unix) {
            return active.into_claim_outcome();
        }
        let _promote_guard = self
            .promote_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut in_flight_guard = self
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(active) = self.check_durable_active(hash, now_unix) {
            return active.into_claim_outcome();
        }
        if in_flight_guard.insert(hash) {
            ClaimOutcome::Claimed
        } else {
            ClaimOutcome::AlreadyInFlight
        }
    }

    /// Removes `hash` solely from the non-evicting `in_flight` set, never touching `durable`.
    ///
    /// Returns `true` if `hash` was present in `in_flight`.
    pub fn release_in_flight(&self, hash: DhtHash) -> bool {
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&hash)
    }

    /// Promotes `hash` to [`Tier1Lookup::Known`] (`Known` always supersedes `Banned` and `CoolingDown`).
    pub fn promote_known(&self, hash: DhtHash, id: TorrentId) {
        let _guard = self
            .promote_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.durable.insert(hash, DurableCacheEntry::Known(id));
    }

    /// Promotes `hash` to [`Tier1Lookup::Banned`], without ever downgrading `Known(id)`.
    pub fn promote_banned(&self, hash: DhtHash) {
        let _guard = self
            .promote_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if matches!(self.durable.get(&hash), Some(DurableCacheEntry::Known(_))) {
            return;
        }
        self.durable.insert(hash, DurableCacheEntry::Banned);
    }

    /// Promotes `hash` to [`Tier1Lookup::CoolingDown`], without ever downgrading `Known` or `Banned`.
    pub fn promote_cooling_down(&self, hash: DhtHash, retry_count: u8, next_retry_at: u64) {
        let _guard = self
            .promote_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if matches!(
            self.durable.get(&hash),
            Some(DurableCacheEntry::Known(_) | DurableCacheEntry::Banned)
        ) {
            return;
        }
        self.durable.insert(
            hash,
            DurableCacheEntry::CoolingDown {
                retry_count,
                next_retry_at,
            },
        );
    }

    /// Returns the number of entries currently held in the `durable` S3-FIFO cache.
    #[must_use]
    pub fn len(&self) -> usize {
        self.durable.len()
    }

    /// Returns `true` if the `durable` cache contains zero entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.durable.len() == 0
    }

    /// Returns the number of hashes currently tracked in the non-evicting `in_flight` set.
    #[must_use]
    pub fn in_flight_len(&self) -> usize {
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Clears all entries from the `durable` S3-FIFO cache (leaving `in_flight` untouched).
    pub fn clear_durable(&self) {
        let _guard = self
            .promote_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.durable.clear();
    }

    fn check_durable_active(&self, hash: DhtHash, now_unix: u64) -> Option<Tier1Lookup> {
        match self.durable.get(&hash)? {
            DurableCacheEntry::Known(id) => Some(Tier1Lookup::Known(id)),
            DurableCacheEntry::Banned => Some(Tier1Lookup::Banned),
            DurableCacheEntry::CoolingDown {
                retry_count,
                next_retry_at,
            } => {
                if now_unix < next_retry_at {
                    Some(Tier1Lookup::CoolingDown {
                        retry_count,
                        next_retry_at,
                    })
                } else {
                    None
                }
            }
        }
    }
}

impl Tier1Lookup {
    const fn into_claim_outcome(self) -> ClaimOutcome {
        match self {
            Self::Known(id) => ClaimOutcome::Known(id),
            Self::Banned => ClaimOutcome::Banned,
            Self::CoolingDown {
                retry_count,
                next_retry_at,
            } => ClaimOutcome::CoolingDown {
                retry_count,
                next_retry_at,
            },
            Self::InFlight => ClaimOutcome::AlreadyInFlight,
            Self::Miss => ClaimOutcome::Claimed,
        }
    }
}

#[cfg(test)]
mod tests {
    use bt_config::MemorySizeMb;

    use super::*;

    fn hash_from_u32(n: u32) -> DhtHash {
        let mut bytes = [0u8; 20];
        bytes[..4].copy_from_slice(&n.to_be_bytes());
        DhtHash::new(bytes)
    }

    fn tid(n: u64) -> TorrentId {
        TorrentId::try_from_u64(n).expect("valid id")
    }

    #[test]
    fn from_config_respects_floor_and_scaling() {
        let small = TriageCache::from_config(&TriageCacheConfigResolved {
            memory_size: MemorySizeMb::new(1, "triage_mb").expect("valid"),
        });
        assert_eq!(small.len(), 0);
        assert!(small.is_empty());
        assert_eq!(small.in_flight_len(), 0);
    }

    #[test]
    fn in_flight_survives_heavy_s3_fifo_scan_churn_and_release_never_clobbers_durable() {
        let cache = TriageCache::with_capacity(16);
        let active_a = hash_from_u32(1);
        let active_b = hash_from_u32(2);

        assert_eq!(
            cache.try_claim_in_flight(active_a, 100),
            ClaimOutcome::Claimed
        );
        assert_eq!(
            cache.try_claim_in_flight(active_b, 100),
            ClaimOutcome::Claimed
        );
        assert_eq!(
            cache.try_claim_in_flight(active_a, 100),
            ClaimOutcome::AlreadyInFlight
        );
        assert_eq!(cache.in_flight_len(), 2);

        // Flood durable S3-FIFO cache with 500x capacity scan churn.
        for i in 10_u32..8_010 {
            let h = hash_from_u32(i);
            cache.promote_known(h, tid(u64::from(i)));
        }
        assert!(cache.len() <= 16);

        // Both active fetches remain protected in `in_flight`.
        assert_eq!(cache.check_tier1(active_a, 100), Tier1Lookup::InFlight);
        assert_eq!(cache.check_tier1(active_b, 100), Tier1Lookup::InFlight);
        assert_eq!(cache.in_flight_len(), 2);

        // Promote active_a to Known, then release in_flight: Known must remain intact.
        cache.promote_known(active_a, tid(42));
        assert!(cache.release_in_flight(active_a));
        assert!(!cache.release_in_flight(active_a));
        assert_eq!(
            cache.check_tier1(active_a, 100),
            Tier1Lookup::Known(tid(42))
        );

        // Promote active_b to Banned, then release: Banned remains intact.
        cache.promote_banned(active_b);
        assert!(cache.release_in_flight(active_b));
        assert_eq!(cache.check_tier1(active_b, 100), Tier1Lookup::Banned);

        // Promote another hash to CoolingDown, then release: CoolingDown remains intact.
        let active_c = hash_from_u32(3);
        assert_eq!(
            cache.try_claim_in_flight(active_c, 100),
            ClaimOutcome::Claimed
        );
        cache.promote_cooling_down(active_c, 1, 500);
        assert!(cache.release_in_flight(active_c));
        assert_eq!(
            cache.check_tier1(active_c, 499),
            Tier1Lookup::CoolingDown {
                retry_count: 1,
                next_retry_at: 500
            }
        );
    }

    #[test]
    fn precedence_known_gt_banned_gt_cooling_down_and_expired_cooldown_reclaims() {
        let cache = TriageCache::with_capacity(64);
        let h_known = hash_from_u32(10);
        let h_banned = hash_from_u32(11);
        let h_cool = hash_from_u32(12);

        // CoolingDown -> Banned -> Known promotions are allowed; reverse downgrades are ignored.
        cache.promote_cooling_down(h_known, 1, 200);
        cache.promote_banned(h_known);
        assert_eq!(cache.check_tier1(h_known, 100), Tier1Lookup::Banned);
        cache.promote_known(h_known, tid(99));
        assert_eq!(cache.check_tier1(h_known, 100), Tier1Lookup::Known(tid(99)));

        // Attempted downgrades from Known -> Banned / CoolingDown are rejected.
        cache.promote_banned(h_known);
        cache.promote_cooling_down(h_known, 2, 300);
        assert_eq!(cache.check_tier1(h_known, 100), Tier1Lookup::Known(tid(99)));

        // Attempted downgrade from Banned -> CoolingDown is rejected.
        cache.promote_banned(h_banned);
        cache.promote_cooling_down(h_banned, 3, 400);
        assert_eq!(cache.check_tier1(h_banned, 100), Tier1Lookup::Banned);

        // Expired CoolingDown transitions cleanly to in_flight on try_claim_in_flight.
        cache.promote_cooling_down(h_cool, 2, 500);
        assert_eq!(
            cache.try_claim_in_flight(h_cool, 499),
            ClaimOutcome::CoolingDown {
                retry_count: 2,
                next_retry_at: 500
            }
        );
        assert_eq!(cache.check_tier1(h_cool, 500), Tier1Lookup::Miss);
        assert_eq!(
            cache.try_claim_in_flight(h_cool, 500),
            ClaimOutcome::Claimed
        );
        assert_eq!(cache.check_tier1(h_cool, 500), Tier1Lookup::InFlight);
        assert_eq!(
            cache.try_claim_in_flight(h_cool, 500),
            ClaimOutcome::AlreadyInFlight
        );
    }

    #[test]
    fn concurrent_try_claim_in_flight_and_promote_known_race_cleanly() {
        use std::sync::{Arc, Barrier};
        use std::thread;

        let cache = Arc::new(TriageCache::with_capacity(128));
        let target = hash_from_u32(777);
        let threads = 8;
        let barrier = Arc::new(Barrier::new(threads));

        let outcomes: Vec<ClaimOutcome> = (0..threads)
            .map(|_| {
                let cache_t = Arc::clone(&cache);
                let barrier_t = Arc::clone(&barrier);
                thread::spawn(move || {
                    barrier_t.wait();
                    cache_t.try_claim_in_flight(target, 100)
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|h| h.join().expect("join"))
            .collect();

        let claimed = outcomes
            .iter()
            .filter(|&&o| o == ClaimOutcome::Claimed)
            .count();
        let already = outcomes
            .iter()
            .filter(|&&o| o == ClaimOutcome::AlreadyInFlight)
            .count();
        assert_eq!(claimed, 1);
        assert_eq!(already, threads - 1);
        assert!(cache.release_in_flight(target));

        // Race promote_known against try_claim_in_flight across 100 iterations.
        for iter in 0_u32..100 {
            let h = hash_from_u32(10_000 + iter);
            let id = tid(u64::from(iter + 1));
            let b = Arc::new(Barrier::new(2));
            let c1 = Arc::clone(&cache);
            let b1 = Arc::clone(&b);
            let t_promote = thread::spawn(move || {
                b1.wait();
                c1.promote_known(h, id);
            });
            let c2 = Arc::clone(&cache);
            let b2 = Arc::clone(&b);
            let t_claim = thread::spawn(move || {
                b2.wait();
                c2.try_claim_in_flight(h, 100)
            });

            t_promote.join().expect("promote join");
            match t_claim.join().expect("claim join") {
                ClaimOutcome::Claimed => {
                    assert!(cache.release_in_flight(h));
                }
                ClaimOutcome::Known(got_id) => {
                    assert_eq!(got_id, id);
                }
                other => panic!("unexpected race outcome: {other:?}"),
            }
            assert_eq!(cache.in_flight_len(), 0);
            assert_eq!(cache.check_tier1(h, 100), Tier1Lookup::Known(id));
        }
    }
}
