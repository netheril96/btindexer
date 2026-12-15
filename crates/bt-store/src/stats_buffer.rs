//! Bounded in-memory passive swarm activity accumulator with serialized flushes.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use crate::derived::DerivedStore;
use crate::error::StoreError;
use crate::types::{SwarmStats, TorrentId, apply_passive_delta, decay_activity};

/// Hard cap on distinct dirty [`TorrentId`] entries buffered in [`SwarmStatsBuffer`].
pub const MAX_DIRTY_STATS_ENTRIES: usize = 100_000;

/// High-water fill percentage (`80%`) at which callers should trigger an early async flush.
///
/// Triggering a flush at `80%` of `max_dirty_entries` gives background flushing headroom to drain
/// pending deltas to Fjall before hitting the `100%` hard cap (`MAX_DIRTY_STATS_ENTRIES`), where
/// [`SwarmStatsBuffer::record_passive_hit`] begins dropping brand-new keys.
pub const STATS_FLUSH_HIGH_WATER_PERCENT: usize = 80;
const _: () = assert!(STATS_FLUSH_HIGH_WATER_PERCENT > 0 && STATS_FLUSH_HIGH_WATER_PERCENT <= 100);

const DROP_WARN_INTERVAL: u64 = 10_000;

/// Narrow persistence seam for [`SwarmStatsBuffer`] flush and live merged reads.
pub trait SwarmStatsBackend {
    /// Fetches existing committed [`SwarmStats`] for `id`, if present.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if reading or decoding persisted stats fails.
    fn get_swarm_stats(&self, id: TorrentId) -> Result<Option<SwarmStats>, StoreError>;

    /// Atomically persists a sorted batch of `(TorrentId, SwarmStats)` entries.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if committing the batch fails.
    fn put_swarm_stats_batch(&self, entries: &[(TorrentId, SwarmStats)]) -> Result<(), StoreError>;
}

impl SwarmStatsBackend for DerivedStore {
    fn get_swarm_stats(&self, id: TorrentId) -> Result<Option<SwarmStats>, StoreError> {
        Self::get_swarm_stats(self, id)
    }

    fn put_swarm_stats_batch(&self, entries: &[(TorrentId, SwarmStats)]) -> Result<(), StoreError> {
        Self::put_swarm_stats_batch(self, entries)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PendingStatsDelta {
    hits: u32,
    last_seen_at: u64,
}

/// Thread-safe dirty accumulator for passive DHT swarm hits, flushed in sorted [`TorrentId`] order.
#[derive(Debug)]
pub struct SwarmStatsBuffer {
    dirty: Mutex<HashMap<TorrentId, PendingStatsDelta>>,
    flush_lock: Mutex<()>,
    dropped_updates: AtomicU64,
    max_dirty_entries: usize,
}

impl Default for SwarmStatsBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl SwarmStatsBuffer {
    /// Creates a [`SwarmStatsBuffer`] with [`MAX_DIRTY_STATS_ENTRIES`] capacity.
    #[must_use]
    pub fn new() -> Self {
        Self::with_max_dirty_entries(MAX_DIRTY_STATS_ENTRIES)
    }

    /// Creates a [`SwarmStatsBuffer`] with an explicit `max_dirty_entries` cap.
    #[must_use]
    pub fn with_max_dirty_entries(max_dirty_entries: usize) -> Self {
        Self {
            dirty: Mutex::new(HashMap::new()),
            flush_lock: Mutex::new(()),
            dropped_updates: AtomicU64::new(0),
            max_dirty_entries,
        }
    }

    /// Records one passive DHT observation for `id` at `now_unix`.
    ///
    /// Existing dirty keys always update in place (advancing `last_seen_at` monotonically via
    /// `.max(now_unix)` and saturating `hits`). When `dirty.len() >= max_dirty_entries`, brand-new
    /// keys are dropped fail-open with a rate-limited `tracing::warn!`.
    ///
    /// Returns `true` when the buffer is at or above capacity so callers can trigger an early flush.
    pub fn record_passive_hit(&self, id: TorrentId, now_unix: u64) -> bool {
        let mut guard = self.dirty.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = guard.get_mut(&id) {
            entry.hits = entry.hits.saturating_add(1);
            entry.last_seen_at = entry.last_seen_at.max(now_unix);
            return guard.len() >= self.max_dirty_entries;
        }
        if guard.len() >= self.max_dirty_entries {
            drop(guard);
            let total_dropped = self.dropped_updates.fetch_add(1, Ordering::Relaxed) + 1;
            if total_dropped == 1
                || total_dropped.is_power_of_two()
                || total_dropped.is_multiple_of(DROP_WARN_INTERVAL)
            {
                tracing::warn!(
                    total_dropped,
                    max_dirty_entries = self.max_dirty_entries,
                    "swarm stats buffer at capacity; dropping passive hit for new torrent_id"
                );
            }
            return true;
        }
        guard.insert(
            id,
            PendingStatsDelta {
                hits: 1,
                last_seen_at: now_unix,
            },
        );
        guard.len() >= self.max_dirty_entries
    }

    /// Flushes all pending dirty deltas to `backend` in ascending [`TorrentId`] order.
    ///
    /// Serialized by `flush_lock` without blocking concurrent [`Self::record_passive_hit`] calls.
    /// Each delta is applied at its own `delta.last_seen_at` (never flush wall-clock). If reading
    /// or writing `backend` fails, the drained deltas are re-merged into `dirty` alongside any
    /// concurrent new hits before returning `Err`.
    ///
    /// Empty buffers return `Ok(0)` without performing any backend reads or writes.
    ///
    /// # Errors
    ///
    /// Returns any [`StoreError`] produced by `backend.get_swarm_stats` or
    /// `backend.put_swarm_stats_batch`.
    pub fn flush(&self, backend: &impl SwarmStatsBackend) -> Result<usize, StoreError> {
        let _flush_guard = self
            .flush_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);

        let drained = {
            let mut guard = self.dirty.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.is_empty() {
                return Ok(0);
            }
            std::mem::take(&mut *guard)
        };

        let mut sorted: Vec<(TorrentId, PendingStatsDelta)> = drained.into_iter().collect();
        sorted.sort_unstable_by_key(|&(id, _)| id);

        let mut merged = Vec::with_capacity(sorted.len());
        for &(id, delta) in &sorted {
            let prev = match backend.get_swarm_stats(id) {
                Ok(prev) => prev,
                Err(err) => {
                    self.remerge_failed_batch(&sorted);
                    return Err(err);
                }
            };
            merged.push((
                id,
                apply_passive_delta(prev, delta.hits, delta.last_seen_at),
            ));
        }

        if let Err(err) = backend.put_swarm_stats_batch(&merged) {
            self.remerge_failed_batch(&sorted);
            return Err(err);
        }

        Ok(merged.len())
    }

    /// Reads committed stats from `backend`, merges any buffered delta at `delta.last_seen_at`,
    /// and applies read-time [`decay_activity`] to `now_unix` without mutating `last_seen_at`.
    ///
    /// Reads `backend` **before** locking `dirty` so any flushed delta visible in `committed` is
    /// guaranteed to have already been drained from `dirty` (preventing double-counting). During
    /// the brief window after `flush()` drains `dirty` and before `put_swarm_stats_batch` commits,
    /// a concurrent read may transiently observe pre-flush committed stats.
    ///
    /// # Errors
    ///
    /// Returns any [`StoreError`] produced by `backend.get_swarm_stats`.
    pub fn read_merged(
        &self,
        id: TorrentId,
        backend: &impl SwarmStatsBackend,
        now_unix: u64,
    ) -> Result<Option<SwarmStats>, StoreError> {
        let committed = backend.get_swarm_stats(id)?;
        let pending = self
            .dirty
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id)
            .copied();

        let merged = match (committed, pending) {
            (None, None) => return Ok(None),
            (Some(base), None) => base,
            (base, Some(delta)) => apply_passive_delta(base, delta.hits, delta.last_seen_at),
        };

        Ok(Some(SwarmStats {
            recent_activity_milli: decay_activity(
                merged.recent_activity_milli,
                merged.last_seen_at,
                now_unix,
            ),
            ..merged
        }))
    }

    /// Returns the high-water dirty entry count at which [`Self::needs_flush`] becomes `true`.
    ///
    /// Returns `0` when `max_dirty_entries == 0`; otherwise computes `80%` of `max_dirty_entries`
    /// without overflow (`>= 1` whenever `max_dirty_entries > 0`).
    #[must_use]
    pub const fn flush_threshold(&self) -> usize {
        if self.max_dirty_entries == 0 {
            return 0;
        }
        let threshold = (self.max_dirty_entries / 100) * STATS_FLUSH_HIGH_WATER_PERCENT
            + ((self.max_dirty_entries % 100) * STATS_FLUSH_HIGH_WATER_PERCENT) / 100;
        if threshold == 0 { 1 } else { threshold }
    }

    /// Returns `true` when the buffer has reached or exceeded its high-water [`Self::flush_threshold`].
    ///
    /// Always returns `false` when `max_dirty_entries == 0`.
    #[must_use]
    pub fn needs_flush(&self) -> bool {
        self.max_dirty_entries > 0 && self.dirty_len() >= self.flush_threshold()
    }

    /// Returns the number of distinct dirty [`TorrentId`] entries currently buffered.
    #[must_use]
    pub fn dirty_len(&self) -> usize {
        self.dirty
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Returns the total number of new-key passive hit updates dropped due to capacity.
    #[must_use]
    pub fn dropped_updates(&self) -> u64 {
        self.dropped_updates.load(Ordering::Relaxed)
    }

    fn remerge_failed_batch(&self, failed: &[(TorrentId, PendingStatsDelta)]) {
        let mut guard = self.dirty.lock().unwrap_or_else(PoisonError::into_inner);
        for &(id, delta) in failed {
            if let Some(existing) = guard.get_mut(&id) {
                existing.hits = existing.hits.saturating_add(delta.hits);
                existing.last_seen_at = existing.last_seen_at.max(delta.last_seen_at);
            } else if guard.len() < self.max_dirty_entries {
                guard.insert(id, delta);
            } else {
                self.dropped_updates
                    .fetch_add(u64::from(delta.hits), Ordering::Relaxed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::Duration;

    use bt_config::{FjallConfigResolved, MemorySizeMb};
    use tempfile::TempDir;

    use super::*;

    fn tid(n: u64) -> TorrentId {
        TorrentId::try_from_u64(n).expect("valid id")
    }

    #[derive(Default)]
    struct FakeStatsBackend {
        rows: Mutex<BTreeMap<TorrentId, SwarmStats>>,
        write_calls: AtomicUsize,
        written_batches: Mutex<Vec<Vec<TorrentId>>>,
        fail_next_put: AtomicBool,
        hold_get_barrier: Mutex<Option<(Arc<Barrier>, Arc<Barrier>)>>,
        hold_put_barrier: Mutex<Option<(Arc<Barrier>, Arc<Barrier>)>>,
    }

    impl FakeStatsBackend {
        fn set_get_gate(&self, entered: Arc<Barrier>, release: Arc<Barrier>) {
            *self
                .hold_get_barrier
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some((entered, release));
        }

        fn set_put_gate(&self, entered: Arc<Barrier>, release: Arc<Barrier>) {
            *self
                .hold_put_barrier
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some((entered, release));
        }
    }

    impl SwarmStatsBackend for FakeStatsBackend {
        fn get_swarm_stats(&self, id: TorrentId) -> Result<Option<SwarmStats>, StoreError> {
            let gate = self
                .hold_get_barrier
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some((entered, release)) = gate {
                entered.wait();
                release.wait();
            }
            Ok(self
                .rows
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&id)
                .copied())
        }

        fn put_swarm_stats_batch(
            &self,
            entries: &[(TorrentId, SwarmStats)],
        ) -> Result<(), StoreError> {
            let gate = self
                .hold_put_barrier
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some((entered, release)) = gate {
                entered.wait();
                release.wait();
            }
            self.write_calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_next_put.swap(false, Ordering::SeqCst) {
                return Err(StoreError::Io(io::Error::other("injected put failure")));
            }
            let ids: Vec<TorrentId> = entries.iter().map(|&(id, _)| id).collect();
            self.written_batches
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(ids);
            let mut rows = self.rows.lock().unwrap_or_else(PoisonError::into_inner);
            for &(id, stats) in entries {
                rows.insert(id, stats);
            }
            Ok(())
        }
    }

    #[test]
    fn empty_flush_is_noop_and_non_empty_flushes_sorted_at_delta_last_seen_at() {
        let buf = SwarmStatsBuffer::new();
        let backend = FakeStatsBackend::default();

        assert_eq!(buf.flush(&backend).expect("empty flush"), 0);
        assert_eq!(backend.write_calls.load(Ordering::SeqCst), 0);

        // Seed existing committed stats for tid(10) at t=1_000.
        backend
            .rows
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                tid(10),
                SwarmStats {
                    last_seen_at: 1_000,
                    discovery_peers: 5,
                    passive_hits_total: 2,
                    recent_activity_milli: 2_000,
                },
            );

        // Record out-of-order IDs with distinct timestamps (not flush wall-clock).
        assert!(!buf.record_passive_hit(tid(30), 2_000));
        assert!(!buf.record_passive_hit(tid(10), 1_000 + 86_400));
        assert!(!buf.record_passive_hit(tid(20), 5_000));
        assert_eq!(buf.dirty_len(), 3);

        assert_eq!(buf.flush(&backend).expect("flush 3"), 3);
        assert_eq!(buf.dirty_len(), 0);
        assert_eq!(
            backend
                .written_batches
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_slice(),
            &[vec![tid(10), tid(20), tid(30)]]
        );

        let s10 = backend
            .get_swarm_stats(tid(10))
            .expect("get")
            .expect("some");
        assert_eq!(s10.last_seen_at, 1_000 + 86_400);
        assert_eq!(s10.discovery_peers, 5);
        assert_eq!(s10.passive_hits_total, 3);
        // 2_000 decayed by 24h half-life -> 1_000, plus 1 hit -> 2_000.
        assert_eq!(s10.recent_activity_milli, 2_000);
    }

    #[test]
    fn failed_flush_remerges_deltas_with_concurrent_hits_and_retries_cleanly() {
        let buf = Arc::new(SwarmStatsBuffer::new());
        let backend = Arc::new(FakeStatsBackend::default());

        buf.record_passive_hit(tid(1), 100);
        buf.record_passive_hit(tid(1), 200);
        buf.record_passive_hit(tid(2), 300);

        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        backend.set_put_gate(Arc::clone(&entered), Arc::clone(&release));
        backend.fail_next_put.store(true, Ordering::SeqCst);

        let buf_t = Arc::clone(&buf);
        let backend_t = Arc::clone(&backend);
        let handle = thread::spawn(move || buf_t.flush(&*backend_t));

        entered.wait();
        // Concurrent hits arriving while flush is in-flight in put_swarm_stats_batch.
        buf.record_passive_hit(tid(1), 250);
        buf.record_passive_hit(tid(3), 400);
        release.wait();

        assert!(handle.join().expect("join").is_err());
        assert_eq!(buf.dirty_len(), 3);

        // Retry flush succeeds and preserves all hits (3 for tid(1), 1 for tid(2), 1 for tid(3)).
        assert_eq!(buf.flush(&*backend).expect("retry flush"), 3);
        let s1 = backend.get_swarm_stats(tid(1)).expect("get").expect("some");
        assert_eq!(s1.passive_hits_total, 3);
        assert_eq!(s1.last_seen_at, 250);
        assert_eq!(s1.recent_activity_milli, 3_000);
        let s3 = backend.get_swarm_stats(tid(3)).expect("get").expect("some");
        assert_eq!(s3.passive_hits_total, 1);
    }

    #[test]
    fn concurrent_flushes_serialize_via_flush_lock() {
        let buf = Arc::new(SwarmStatsBuffer::new());
        let backend = Arc::new(FakeStatsBackend::default());
        buf.record_passive_hit(tid(1), 100);

        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        backend.set_put_gate(Arc::clone(&entered), Arc::clone(&release));

        let buf1 = Arc::clone(&buf);
        let backend1 = Arc::clone(&backend);
        let t1 = thread::spawn(move || buf1.flush(&*backend1));
        entered.wait();

        buf.record_passive_hit(tid(1), 200);
        buf.record_passive_hit(tid(2), 200);
        let buf2 = Arc::clone(&buf);
        let backend2 = Arc::clone(&backend);
        let t2 = thread::spawn(move || buf2.flush(&*backend2));

        // Release first flush; second flush proceeds cleanly afterwards.
        release.wait();
        assert_eq!(t1.join().expect("t1").expect("ok1"), 1);
        assert_eq!(t2.join().expect("t2").expect("ok2"), 2);
        assert_eq!(backend.write_calls.load(Ordering::SeqCst), 2);
        let s1 = backend.get_swarm_stats(tid(1)).expect("get").expect("some");
        assert_eq!(s1.passive_hits_total, 2);
        assert_eq!(s1.last_seen_at, 200);
    }

    #[test]
    fn read_merged_never_double_counts_across_concurrent_flush() {
        let buf = Arc::new(SwarmStatsBuffer::new());
        let backend = Arc::new(FakeStatsBackend::default());

        buf.record_passive_hit(tid(1), 1_000);
        buf.record_passive_hit(tid(1), 1_000);

        let get_entered = Arc::new(Barrier::new(2));
        let get_release = Arc::new(Barrier::new(2));
        backend.set_get_gate(Arc::clone(&get_entered), Arc::clone(&get_release));

        let buf_r = Arc::clone(&buf);
        let backend_r = Arc::clone(&backend);
        let reader_handle = thread::spawn(move || buf_r.read_merged(tid(1), &*backend_r, 1_000));

        // Wait until read_merged is inside backend.get_swarm_stats, then run a full flush().
        get_entered.wait();
        assert_eq!(buf.flush(&*backend).expect("concurrent flush"), 1);
        get_release.wait();

        let merged = reader_handle
            .join()
            .expect("reader join")
            .expect("read_merged ok")
            .expect("stats present");
        assert_eq!(merged.passive_hits_total, 2);
        assert_eq!(merged.recent_activity_milli, 2_000);
    }

    #[test]
    fn capacity_cap_drops_new_keys_while_updating_existing_keys_and_read_merged_decays() {
        let buf = SwarmStatsBuffer::with_max_dirty_entries(2);
        let backend = FakeStatsBackend::default();

        assert!(!buf.record_passive_hit(tid(1), 1_000));
        // Second distinct key reaches cap -> returns true to trigger early flush.
        assert!(buf.record_passive_hit(tid(2), 1_000));
        assert_eq!(buf.dirty_len(), 2);

        // Brand-new key tid(3) is dropped; existing key tid(1) still updates in place.
        assert!(buf.record_passive_hit(tid(3), 1_000));
        assert_eq!(buf.dropped_updates(), 1);
        assert!(buf.record_passive_hit(tid(1), 1_000));
        assert_eq!(buf.dropped_updates(), 1);
        assert_eq!(buf.dirty_len(), 2);

        // read_merged computes live decay to now_unix without mutating last_seen_at.
        let merged = buf
            .read_merged(tid(1), &backend, 1_000 + 86_400)
            .expect("read")
            .expect("present");
        assert_eq!(merged.last_seen_at, 1_000);
        assert_eq!(merged.passive_hits_total, 2);
        assert_eq!(merged.recent_activity_milli, 1_000);

        // Absent key returns None.
        assert_eq!(
            buf.read_merged(tid(99), &backend, 2_000).expect("read"),
            None
        );
    }

    #[test]
    fn real_fjall_derived_store_flush_and_read_merged_integration() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = FjallConfigResolved {
            cache_size: MemorySizeMb::new(16, "cache_mb").expect("valid"),
            write_buffer_size: MemorySizeMb::new(16, "write_buffer_mb").expect("valid"),
            compaction_workers: NonZeroUsize::new(1).expect("1"),
            stats_flush_interval: Duration::from_secs(60),
        };
        let derived = DerivedStore::open(&dir.path().join("derived"), &cfg).expect("open derived");
        let buf = SwarmStatsBuffer::new();

        buf.record_passive_hit(tid(5), 10_000);
        buf.record_passive_hit(tid(5), 10_000);
        assert_eq!(buf.flush(&derived).expect("flush to fjall"), 1);

        buf.record_passive_hit(tid(5), 10_000 + 86_400);
        let live = buf
            .read_merged(tid(5), &derived, 10_000 + 2 * 86_400)
            .expect("read_merged")
            .expect("present");
        assert_eq!(live.last_seen_at, 10_000 + 86_400);
        assert_eq!(live.passive_hits_total, 3);
        // 2_000 decayed 1 day -> 1_000, + 1_000 -> 2_000, then read-decayed 1 more day -> 1_000.
        assert_eq!(live.recent_activity_milli, 1_000);
    }

    #[test]
    fn flush_threshold_exact_boundaries_and_overflow_safety() {
        assert_eq!(
            SwarmStatsBuffer::with_max_dirty_entries(0).flush_threshold(),
            0
        );
        assert_eq!(
            SwarmStatsBuffer::with_max_dirty_entries(1).flush_threshold(),
            1
        );
        assert_eq!(
            SwarmStatsBuffer::with_max_dirty_entries(2).flush_threshold(),
            1
        );
        assert_eq!(
            SwarmStatsBuffer::with_max_dirty_entries(5).flush_threshold(),
            4
        );
        assert_eq!(
            SwarmStatsBuffer::with_max_dirty_entries(10).flush_threshold(),
            8
        );
        assert_eq!(
            SwarmStatsBuffer::with_max_dirty_entries(MAX_DIRTY_STATS_ENTRIES).flush_threshold(),
            80_000
        );
        let max_threshold = SwarmStatsBuffer::with_max_dirty_entries(usize::MAX).flush_threshold();
        let expected_max_threshold = usize::try_from(
            (u128::try_from(usize::MAX).expect("fits")
                * u128::try_from(STATS_FLUSH_HIGH_WATER_PERCENT).expect("fits"))
                / 100,
        )
        .expect("fits");
        assert!(max_threshold > 0);
        assert!(max_threshold < usize::MAX);
        assert_eq!(max_threshold, expected_max_threshold);
    }

    #[test]
    fn needs_flush_tracks_high_water_and_flush_success_or_failure() {
        let backend = FakeStatsBackend::default();

        // Zero capacity disables buffering and never requests flush.
        let zero_buf = SwarmStatsBuffer::with_max_dirty_entries(0);
        assert!(!zero_buf.needs_flush());
        assert!(zero_buf.record_passive_hit(tid(1), 1_000));
        assert_eq!(zero_buf.dirty_len(), 0);
        assert!(!zero_buf.needs_flush());

        // max_dirty_entries = 5 -> flush_threshold = 4.
        let buf = SwarmStatsBuffer::with_max_dirty_entries(5);
        assert_eq!(buf.flush_threshold(), 4);
        assert!(!buf.needs_flush());

        for i in 1_u64..=3 {
            assert!(!buf.record_passive_hit(tid(i), 1_000));
            assert!(!buf.needs_flush());
        }

        // Repeated hits on existing keys do not increase dirty_len or trigger needs_flush.
        assert!(!buf.record_passive_hit(tid(1), 2_000));
        assert!(!buf.record_passive_hit(tid(2), 2_000));
        assert_eq!(buf.dirty_len(), 3);
        assert!(!buf.needs_flush());

        // 4th distinct key reaches flush_threshold (4) while record_passive_hit stays false (< 5).
        assert!(!buf.record_passive_hit(tid(4), 2_000));
        assert_eq!(buf.dirty_len(), 4);
        assert!(buf.needs_flush());

        // 5th distinct key exceeds flush_threshold (limit + 1) and hits hard capacity (5).
        assert!(buf.record_passive_hit(tid(5), 2_000));
        assert_eq!(buf.dirty_len(), 5);
        assert!(buf.needs_flush());

        // 6th distinct key is dropped at hard capacity while keeping needs_flush == true.
        assert!(buf.record_passive_hit(tid(6), 2_000));
        assert_eq!(buf.dropped_updates(), 1);
        assert_eq!(buf.dirty_len(), 5);
        assert!(buf.needs_flush());

        // Failed flush re-merges deltas and preserves needs_flush == true.
        backend.fail_next_put.store(true, Ordering::SeqCst);
        assert!(buf.flush(&backend).is_err());
        assert_eq!(buf.dirty_len(), 5);
        assert!(buf.needs_flush());

        // Successful flush drains buffer and resets needs_flush back to false.
        assert_eq!(buf.flush(&backend).expect("flush"), 5);
        assert_eq!(buf.dirty_len(), 0);
        assert!(!buf.needs_flush());
    }
}
