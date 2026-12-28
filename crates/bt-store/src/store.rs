//! Unified `TorrentStore`, exclusive OS locking, crash/partial-failure sync, triage,
//! non-creating offline helpers, and safe offline `rebuild_derived`.

use std::collections::HashSet;
use std::ffi::OsString;
use std::fs::{self, OpenOptions, TryLockError};
use std::io;
use std::num::NonZeroUsize;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Instant;

use bt_config::path_safety::{
    self, DanglingSymlinkPolicy, DirAdvisoryLock, DirLockError, PathSafetyError,
    is_same_or_descendant,
};
use bt_config::{BackoffPolicy, StorageConfigResolved};
use bt_protocol::id::DhtHash;
use bt_protocol::infohash::{InfoHash, InfoHashV1, InfoHashV2};

use crate::derived::{CommittedTorrentIndex, DerivedStore};
use crate::error::StoreError;
use crate::prewarm::{
    DerivedPrewarmConfig, PrewarmCancellation, PrewarmReport, prewarm_dirs_sequential_with_clock,
};
use crate::sqlite::{
    BackfillCancellation, BackfillOutcome, BackfillSnapshot, MetadataDbStats, PreparedAppend,
    SqliteMetadataReader, SqliteMetadataStore, WalCheckpointStats,
};
use crate::stats_buffer::SwarmStatsBuffer;
use crate::triage_cache::{ClaimOutcome, Tier1Lookup, TriageCache};
use crate::types::{
    NewTorrentRecord, StoredTorrent, SwarmStats, TorrentId, TriageRecord, compress_files,
    compute_next_retry, decay_activity,
};

const TAIL_SYNC_CHUNK_SIZE: NonZeroUsize = NonZeroUsize::new(4096).expect("non-zero");
const REBUILD_CHUNK_SIZE: NonZeroUsize = NonZeroUsize::new(4096).expect("non-zero");
const DEFAULT_READ_POOL_MAX_IDLE: usize = 4;
const SIDECAR_SUFFIXES: [&str; 3] = ["-wal", "-shm", "-journal"];

/// Summary returned by [`TorrentStore::open`] describing initial watermark state and crash replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenReport {
    /// Highest permanent row ID in SQLite `metadata.db` at open time.
    pub sqlite_max_id: u64,
    /// Derived store `last_indexed_id` watermark after any startup tail replay.
    pub derived_last_indexed_id: u64,
    /// Number of permanent SQLite rows replayed into Fjall during startup `sync_tail`.
    pub replayed_rows: u64,
}

/// Summary returned by [`TorrentStore::persist_batch`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PersistBatchOutcome {
    /// Newly committed `(TorrentId, InfoHash)` pairs in insertion order.
    pub inserted: Vec<(TorrentId, InfoHash)>,
    /// Number of input records skipped because they were already known or duplicated in-batch.
    pub skipped_duplicates: usize,
}

/// Decision produced by [`TorrentStore::triage_batch`] for a candidate [`DhtHash`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriageDecision {
    /// Hash was atomically claimed into `in_flight`; caller now owns the fetch slot.
    Fetch,
    /// Hash is already claimed by an active worker (or earlier in the same batch).
    SkipInFlight,
    /// Hash is already persisted with [`TorrentId`] (passive hit recorded).
    SkipKnown(TorrentId),
    /// Hash is permanently banned.
    SkipBanned,
    /// Hash is actively cooling down until `next_retry_at` (`now_unix < next_retry_at`).
    SkipCoolingDown {
        /// Prior failure count.
        retry_count: u8,
        /// Unix timestamp (seconds) when retry becomes eligible.
        next_retry_at: u64,
    },
}

/// Hydrated torrent metadata paired with live/decayed [`SwarmStats`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentWithStats {
    /// Permanent torrent record from SQLite.
    pub torrent: StoredTorrent,
    /// Optional merged and read-time-decayed swarm activity statistics.
    pub stats: Option<SwarmStats>,
}

/// Combined health and capacity counters returned by [`TorrentStore::stats`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreStats {
    /// Permanent SQLite metadata catalog statistics.
    pub metadata: MetadataDbStats,
    /// Derived Fjall `last_indexed_id` watermark.
    pub last_indexed_id: u64,
    /// Number of dirty [`TorrentId`] entries pending in [`SwarmStatsBuffer`].
    pub dirty_stats_entries: usize,
    /// Cumulative number of passive hit updates dropped due to buffer capacity.
    pub dropped_stats_updates: u64,
    /// Number of durable entries currently held in [`TriageCache`].
    pub triage_cache_len: usize,
    /// Number of hashes currently tracked in the non-evicting `in_flight` set.
    pub in_flight_count: usize,
}

/// Summary returned by offline [`rebuild_derived`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebuildStats {
    /// Total permanent torrent rows scanned from `metadata.db`.
    pub scanned_rows: u64,
    /// Total `DhtHash` entries indexed into `dht_hash_to_id` (1 for v1/v2, 2 for hybrid).
    pub indexed_hashes: u64,
    /// Final `last_indexed_id` watermark written to `meta`.
    pub last_indexed_id: u64,
}

#[derive(Debug, Default)]
struct PersistState {
    needs_tail_sync: bool,
}

/// Advisory exclusive OS lock on `<derived_dir>.lock` protecting live store & offline rebuilds.
#[derive(Debug)]
pub struct StoreLock(DirAdvisoryLock);

impl StoreLock {
    /// Acquires an exclusive non-blocking OS lock on `<derived_dir>.lock`, creating parent
    /// directories if needed.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::InvalidPath`] if `derived_dir` lacks a terminal directory name,
    /// [`StoreError::StoreLocked`] if the lock is already held, or [`StoreError::Io`] on I/O error.
    pub fn acquire(derived_dir: &Path) -> Result<Self, StoreError> {
        DirAdvisoryLock::acquire_for_dir(derived_dir)
            .map(Self)
            .map_err(|err| match err {
                DirLockError::InvalidPath(path) => StoreError::InvalidPath(path),
                DirLockError::AlreadyLocked(path) => StoreError::StoreLocked(path),
                DirLockError::Io(io_err) => StoreError::Io(io_err),
            })
    }

    /// Returns the filesystem path of the `.lock` file.
    #[must_use]
    pub fn path(&self) -> &Path {
        self.0.path()
    }
}

#[derive(Debug)]
struct PooledReader {
    reader: SqliteMetadataReader,
    #[cfg(unix)]
    file_id: (u64, u64),
}

fn stat_db_file(path: &Path) -> Result<fs::Metadata, StoreError> {
    match fs::metadata(path) {
        Ok(meta) => {
            if meta.is_dir() {
                return Err(StoreError::InvalidPath(path.to_path_buf()));
            }
            Ok(meta)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            Err(StoreError::NotFound(path.to_path_buf()))
        }
        Err(err) => Err(StoreError::Io(err)),
    }
}

#[derive(Debug)]
struct ReadOnlySqlitePool {
    db_path: PathBuf,
    max_idle: usize,
    idle: Mutex<Vec<PooledReader>>,
    #[cfg(test)]
    open_count: AtomicUsize,
}

impl ReadOnlySqlitePool {
    fn new(db_path: PathBuf) -> Self {
        Self::with_max_idle(db_path, DEFAULT_READ_POOL_MAX_IDLE)
    }

    fn with_max_idle(db_path: PathBuf, max_idle: usize) -> Self {
        Self {
            db_path,
            max_idle,
            idle: Mutex::new(Vec::with_capacity(max_idle)),
            #[cfg(test)]
            open_count: AtomicUsize::new(0),
        }
    }

    fn open_fresh(&self) -> Result<PooledReader, StoreError> {
        #[cfg(unix)]
        let file_id = {
            let meta = stat_db_file(&self.db_path)?;
            (meta.dev(), meta.ino())
        };
        let reader = SqliteMetadataReader::open_readonly(&self.db_path)?;
        #[cfg(test)]
        self.open_count.fetch_add(1, Ordering::Relaxed);
        Ok(PooledReader {
            reader,
            #[cfg(unix)]
            file_id,
        })
    }

    fn with_reader<T>(
        &self,
        f: impl FnOnce(&SqliteMetadataReader) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let pooled_opt = {
            let mut guard = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
            guard.pop()
        };
        let pooled = match pooled_opt {
            Some(existing) => {
                // Fail closed if `metadata.db` was deleted or atomically replaced while idle.
                let meta = stat_db_file(&self.db_path)?;
                #[cfg(unix)]
                let same_file = (meta.dev(), meta.ino()) == existing.file_id;
                #[cfg(not(unix))]
                let same_file = {
                    let _ = meta;
                    true
                };
                if same_file {
                    existing
                } else {
                    drop(existing);
                    self.open_fresh()?
                }
            }
            None => self.open_fresh()?,
        };

        let result = f(&pooled.reader);
        let should_return = !matches!(result, Err(StoreError::Sqlite(_) | StoreError::Cancelled))
            && pooled.reader.is_autocommit();
        if should_return {
            let mut guard = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.len() < self.max_idle {
                guard.push(pooled);
            }
        }
        result
    }
}

/// Unified storage engine coordinating permanent SQLite metadata, disposable Fjall derived state,
/// S3-FIFO triage cache, and passive swarm stats buffering.
#[derive(Debug)]
pub struct TorrentStore {
    metadata_db_path: PathBuf,
    sqlite: Mutex<SqliteMetadataStore>,
    reader_pool: ReadOnlySqlitePool,
    derived: DerivedStore,
    triage_cache: TriageCache,
    stats_buffer: SwarmStatsBuffer,
    persist_lock: Mutex<PersistState>,
    #[cfg(test)]
    fail_next_derived_commit: AtomicBool,
    /// Drop `sqlite`, `reader_pool`, `derived`, and all internal handles before releasing `<derived_dir>.lock`.
    _lock: StoreLock,
}

impl TorrentStore {
    /// Opens the unified [`TorrentStore`], acquiring `<derived_dir>.lock` and replaying any
    /// unindexed SQLite tail rows into Fjall.
    ///
    /// # Errors
    ///
    /// Returns:
    /// - [`StoreError::StoreLocked`] if another live store or `rebuild_derived` holds the lock.
    /// - [`StoreError::DerivedAheadOfMetadata`] if `derived.last_indexed_id > sqlite.max_id`.
    /// - Any underlying SQLite, Fjall, schema, or I/O error.
    pub fn open(cfg: &StorageConfigResolved) -> Result<(Self, OpenReport), StoreError> {
        let lock = StoreLock::acquire(&cfg.derived_dir)?;
        let sqlite = SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite)?;
        let derived = DerivedStore::open(&cfg.derived_dir, &cfg.fjall)?;
        let triage_cache = TriageCache::from_config(&cfg.triage_cache);

        let sqlite_max_id = sqlite.max_id()?;
        let initial_derived_last = derived.last_indexed_id()?;
        if initial_derived_last > sqlite_max_id {
            return Err(StoreError::DerivedAheadOfMetadata {
                derived_id: initial_derived_last,
                sqlite_max_id,
            });
        }

        let (replayed_rows, derived_last_indexed_id) = if initial_derived_last < sqlite_max_id {
            replay_sqlite_range::<()>(&sqlite, &derived, Some(&triage_cache), sqlite_max_id, None)?
        } else {
            (0, initial_derived_last)
        };

        let store = Self {
            metadata_db_path: cfg.metadata_db_path.clone(),
            sqlite: Mutex::new(sqlite),
            reader_pool: ReadOnlySqlitePool::new(cfg.metadata_db_path.clone()),
            derived,
            triage_cache,
            stats_buffer: SwarmStatsBuffer::new(),
            persist_lock: Mutex::new(PersistState::default()),
            #[cfg(test)]
            fail_next_derived_commit: AtomicBool::new(false),
            _lock: lock,
        };
        let report = OpenReport {
            sqlite_max_id,
            derived_last_indexed_id,
            replayed_rows,
        };
        Ok((store, report))
    }

    /// Deduplicates `records` against in-batch duplicates and Fjall `dht_hash_to_id`, compresses
    /// multi-file payloads outside the SQLite transaction, commits permanent rows to SQLite first,
    /// indexes them into Fjall, promotes `Known` into [`TriageCache`], and releases `in_flight`
    /// only on `Ok`.
    ///
    /// If a prior `persist_batch` committed SQLite but failed its Fjall commit, the next call
    /// automatically replays the unindexed SQLite tail before inserting new rows.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on tail-sync, Fjall read/write, compression, or SQLite failure.
    /// On `Err`, `in_flight` hashes are intentionally NOT released (ABA-safe contract with
    /// caller-owned `InFlightTicket` RAII guards).
    pub fn persist_batch(
        &self,
        records: &[NewTorrentRecord],
    ) -> Result<PersistBatchOutcome, StoreError> {
        let mut persist_state = self
            .persist_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);

        self.sync_tail_if_needed(&mut persist_state)?;

        if records.is_empty() {
            return Ok(PersistBatchOutcome::default());
        }

        let deduped = self.dedupe_batch_records(records)?;
        if deduped.unique_new.is_empty() {
            self.promote_and_release(&deduped.known_promotions, &[], &deduped.all_input_hashes);
            return Ok(PersistBatchOutcome {
                inserted: Vec::new(),
                skipped_duplicates: records.len(),
            });
        }

        let compressed: Vec<Option<Vec<u8>>> = deduped
            .unique_new
            .iter()
            .map(|rec| rec.files_to_compress().map(compress_files).transpose())
            .collect::<Result<Vec<_>, _>>()?;

        let mut prepared = Vec::with_capacity(deduped.unique_new.len());
        for (rec, blob) in deduped.unique_new.iter().zip(compressed.iter()) {
            prepared.push(PreparedAppend::new(rec, blob.as_deref())?);
        }

        let ids = {
            let mut sqlite_guard = self.sqlite.lock().unwrap_or_else(PoisonError::into_inner);
            sqlite_guard.append_batch(&prepared)?
        };

        let (entries, inserted) = build_committed_entries(&deduped.unique_new, &ids);
        let Some(&new_last_indexed_id) = ids.last() else {
            return Ok(PersistBatchOutcome::default());
        };
        #[cfg(test)]
        if self.fail_next_derived_commit.swap(false, Ordering::SeqCst) {
            persist_state.needs_tail_sync = true;
            return Err(StoreError::Io(io::Error::other(
                "injected derived commit failure",
            )));
        }

        if let Err(err) = self
            .derived
            .index_committed_torrents(&entries, new_last_indexed_id)
        {
            persist_state.needs_tail_sync = true;
            return Err(err);
        }

        self.promote_and_release(
            &deduped.known_promotions,
            &entries,
            &deduped.all_input_hashes,
        );

        Ok(PersistBatchOutcome {
            skipped_duplicates: records.len() - inserted.len(),
            inserted,
        })
    }

    fn dedupe_batch_records<'a>(
        &self,
        records: &'a [NewTorrentRecord],
    ) -> Result<DedupedBatch<'a>, StoreError> {
        let mut seen_in_batch = HashSet::with_capacity(records.len() * 2);
        let mut all_input_hashes = Vec::with_capacity(records.len() * 2);
        let mut known_promotions = Vec::new();
        let mut unique_new = Vec::with_capacity(records.len());

        for rec in records {
            let mut is_duplicate = false;
            for hash in rec.info_hash().dht_hashes() {
                all_input_hashes.push(hash);
                if seen_in_batch.contains(&hash) {
                    is_duplicate = true;
                } else if let Some(existing_id) = self.derived.get_id_by_dht_hash(hash)? {
                    known_promotions.push((hash, existing_id));
                    is_duplicate = true;
                }
            }
            if !is_duplicate {
                for hash in rec.info_hash().dht_hashes() {
                    seen_in_batch.insert(hash);
                }
                unique_new.push(rec);
            }
        }

        Ok(DedupedBatch {
            unique_new,
            known_promotions,
            all_input_hashes,
        })
    }

    fn promote_and_release(
        &self,
        known_promotions: &[(DhtHash, TorrentId)],
        entries: &[CommittedTorrentIndex],
        all_input_hashes: &[DhtHash],
    ) {
        for &(hash, id) in known_promotions {
            self.triage_cache.promote_known(hash, id);
        }
        for entry in entries {
            for hash in entry.info_hash.dht_hashes() {
                self.triage_cache.promote_known(hash, entry.id);
            }
        }
        for &hash in all_input_hashes {
            self.triage_cache.release_in_flight(hash);
        }
    }

    /// Evaluates candidate [`DhtHash`] keys through Tier-1 ([`TriageCache`]), Tier-2
    /// ([`DerivedStore`]), and atomic `in_flight` claiming.
    ///
    /// Intra-slice duplicates (such as `[H, H]`) are handled atomically (`[Fetch, SkipInFlight]`).
    /// For every `Known(id)` hit (Tier 1 or Tier 2), records a passive observation in
    /// [`SwarmStatsBuffer`].
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if reading or decoding Fjall derived state fails. On error, any
    /// hashes newly claimed earlier within this call are released cleanly from `in_flight`.
    pub fn triage_batch(
        &self,
        hashes: &[DhtHash],
        now_unix: u64,
    ) -> Result<Vec<(DhtHash, TriageDecision)>, StoreError> {
        if hashes.is_empty() {
            return Ok(Vec::new());
        }

        let mut decisions = Vec::with_capacity(hashes.len());
        let mut newly_claimed = Vec::new();

        for &hash in hashes {
            let decision = match self.triage_single(hash, now_unix) {
                Ok(decision) => decision,
                Err(err) => {
                    for claimed in newly_claimed {
                        self.triage_cache.release_in_flight(claimed);
                    }
                    return Err(err);
                }
            };
            if matches!(decision, TriageDecision::Fetch) {
                newly_claimed.push(hash);
            }
            decisions.push((hash, decision));
        }

        Ok(decisions)
    }

    fn triage_single(&self, hash: DhtHash, now_unix: u64) -> Result<TriageDecision, StoreError> {
        match self.triage_cache.check_tier1(hash, now_unix) {
            Tier1Lookup::Known(id) => {
                self.stats_buffer.record_passive_hit(id, now_unix);
                return Ok(TriageDecision::SkipKnown(id));
            }
            Tier1Lookup::Banned => return Ok(TriageDecision::SkipBanned),
            Tier1Lookup::CoolingDown {
                retry_count,
                next_retry_at,
            } => {
                return Ok(TriageDecision::SkipCoolingDown {
                    retry_count,
                    next_retry_at,
                });
            }
            Tier1Lookup::InFlight => return Ok(TriageDecision::SkipInFlight),
            Tier1Lookup::Miss => {}
        }

        if let Some(id) = self.derived.get_id_by_dht_hash(hash)? {
            self.triage_cache.promote_known(hash, id);
            self.stats_buffer.record_passive_hit(id, now_unix);
            return Ok(TriageDecision::SkipKnown(id));
        }

        if let Some(record) = self.derived.get_triage_state(hash)? {
            match record {
                TriageRecord::Banned { .. } => {
                    self.triage_cache.promote_banned(hash);
                    return Ok(TriageDecision::SkipBanned);
                }
                TriageRecord::Failed {
                    retry_count,
                    next_retry_at,
                } => {
                    self.triage_cache
                        .promote_cooling_down(hash, retry_count, next_retry_at);
                    if now_unix < next_retry_at {
                        return Ok(TriageDecision::SkipCoolingDown {
                            retry_count,
                            next_retry_at,
                        });
                    }
                }
            }
        }

        Ok(
            match self.triage_cache.try_claim_in_flight(hash, now_unix) {
                ClaimOutcome::Claimed => TriageDecision::Fetch,
                ClaimOutcome::AlreadyInFlight => TriageDecision::SkipInFlight,
                ClaimOutcome::Known(id) => {
                    self.stats_buffer.record_passive_hit(id, now_unix);
                    TriageDecision::SkipKnown(id)
                }
                ClaimOutcome::Banned => TriageDecision::SkipBanned,
                ClaimOutcome::CoolingDown {
                    retry_count,
                    next_retry_at,
                } => TriageDecision::SkipCoolingDown {
                    retry_count,
                    next_retry_at,
                },
            },
        )
    }

    /// Persists exponential-backoff `Failed` cooldown states for `hashes`, enforcing
    /// `Known > Banned > CoolingDown` precedence and releasing `in_flight` ONLY on `Ok`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if reading or committing Fjall `dht_hash_to_id` / `triage_state` fails.
    pub fn record_fetch_failed_batch(
        &self,
        hashes: &[DhtHash],
        backoff: &BackoffPolicy,
        now_unix: u64,
    ) -> Result<(), StoreError> {
        if hashes.is_empty() {
            return Ok(());
        }

        let mut seen = HashSet::with_capacity(hashes.len());
        let mut updates = Vec::with_capacity(hashes.len());

        for &hash in hashes {
            if !seen.insert(hash) {
                continue;
            }
            match self.triage_cache.check_tier1(hash, now_unix) {
                Tier1Lookup::Known(_) | Tier1Lookup::Banned => continue,
                Tier1Lookup::CoolingDown { .. } | Tier1Lookup::InFlight | Tier1Lookup::Miss => {}
            }
            if let Some(id) = self.derived.get_id_by_dht_hash(hash)? {
                self.triage_cache.promote_known(hash, id);
                continue;
            }
            let prior_retries = match self.derived.get_triage_state(hash)? {
                Some(TriageRecord::Banned { .. }) => {
                    self.triage_cache.promote_banned(hash);
                    continue;
                }
                Some(TriageRecord::Failed { retry_count, .. }) => retry_count,
                None => 0,
            };
            let (next_retries, next_retry_at) =
                compute_next_retry(backoff, prior_retries, now_unix);
            updates.push((
                hash,
                TriageRecord::Failed {
                    retry_count: next_retries,
                    next_retry_at,
                },
            ));
        }

        self.derived.put_triage_batch(&updates)?;

        for (hash, rec) in updates {
            if let TriageRecord::Failed {
                retry_count,
                next_retry_at,
            } = rec
            {
                self.triage_cache
                    .promote_cooling_down(hash, retry_count, next_retry_at);
            }
        }
        for &hash in hashes {
            self.triage_cache.release_in_flight(hash);
        }
        Ok(())
    }

    /// Persists permanent `Banned` triage states for `hashes`, preserving any `Known(id)` entries
    /// and releasing `in_flight` ONLY on `Ok`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if reading or committing Fjall `dht_hash_to_id` / `triage_state` fails.
    pub fn record_banned_batch(&self, hashes: &[DhtHash], now_unix: u64) -> Result<(), StoreError> {
        if hashes.is_empty() {
            return Ok(());
        }

        let mut seen = HashSet::with_capacity(hashes.len());
        let mut updates = Vec::with_capacity(hashes.len());

        for &hash in hashes {
            if !seen.insert(hash) {
                continue;
            }
            if matches!(
                self.triage_cache.check_tier1(hash, now_unix),
                Tier1Lookup::Known(_)
            ) {
                continue;
            }
            if let Some(id) = self.derived.get_id_by_dht_hash(hash)? {
                self.triage_cache.promote_known(hash, id);
                continue;
            }
            updates.push((
                hash,
                TriageRecord::Banned {
                    banned_at: now_unix,
                },
            ));
        }

        self.derived.put_triage_batch(&updates)?;

        for (hash, _) in updates {
            self.triage_cache.promote_banned(hash);
        }
        for &hash in hashes {
            self.triage_cache.release_in_flight(hash);
        }
        Ok(())
    }

    /// Opens an independent non-blocking read-only SQLite WAL [`SqliteMetadataReader`]
    /// without acquiring the writer mutex.
    ///
    /// # Errors
    ///
    /// Returns any error produced by [`SqliteMetadataReader::open_readonly`].
    pub fn open_metadata_reader(&self) -> Result<SqliteMetadataReader, StoreError> {
        SqliteMetadataReader::open_readonly(&self.metadata_db_path)
    }

    /// Performs an `O(1)` SQLite readability check (`SELECT MAX(id) FROM torrents`) on a
    /// pooled read-only WAL reader without acquiring `self.sqlite`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if opening the read-only WAL reader or `health_check` fails.
    pub fn health_check(&self) -> Result<(), StoreError> {
        self.reader_pool
            .with_reader(SqliteMetadataReader::health_check)
    }

    /// Runs the one-time non-blocking `v1 -> v2` `torrent_count` backfill if `metadata_stats`
    /// still holds `NULL`.
    ///
    /// Scans `COUNT(*)` inside a strictly read-only WAL snapshot on an independent
    /// [`SqliteMetadataReader`] (without holding `self.sqlite`) and reconciles concurrent
    /// `pending_delta` mutations in a `<1 ms` `BEGIN IMMEDIATE` write transaction.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite, missing-row corruption, or arithmetic range failures.
    pub fn backfill_torrent_count_if_needed(
        &self,
        cancel: &BackfillCancellation,
    ) -> Result<BackfillOutcome, StoreError> {
        let reader = self.open_metadata_reader()?;
        let (snap_count, snap_delta) = match reader.snapshot_count_for_backfill(cancel)? {
            BackfillSnapshot::AlreadyPopulated => return Ok(BackfillOutcome::AlreadyPopulated),
            BackfillSnapshot::Cancelled => return Ok(BackfillOutcome::Cancelled),
            BackfillSnapshot::Counted {
                snap_count,
                snap_delta,
            } => (snap_count, snap_delta),
        };
        drop(reader);

        if cancel.is_cancelled() {
            return Ok(BackfillOutcome::Cancelled);
        }

        let mut sqlite = self.sqlite.lock().unwrap_or_else(PoisonError::into_inner);
        sqlite.apply_backfilled_torrent_count(snap_count, snap_delta)
    }

    /// Looks up a torrent by its 20-byte v1 info-hash, returning hydrated metadata and live stats.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on Fjall, SQLite, or payload decoding failure.
    pub fn lookup_by_v1(
        &self,
        v1: InfoHashV1,
        now_unix: u64,
    ) -> Result<Option<TorrentWithStats>, StoreError> {
        self.reader_pool.with_reader(|reader| {
            lookup_v1_inner(&self.derived, reader, v1, |id| {
                self.stats_buffer.read_merged(id, &self.derived, now_unix)
            })
        })
    }

    /// Looks up a torrent by its 32-byte v2 info-hash, verifying the full 32-byte `v2_hash`
    /// against permanent SQLite storage to guard against 20-byte DHT truncation collisions.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on Fjall, SQLite, or payload decoding failure.
    pub fn lookup_by_v2(
        &self,
        v2: InfoHashV2,
        now_unix: u64,
    ) -> Result<Option<TorrentWithStats>, StoreError> {
        self.reader_pool.with_reader(|reader| {
            lookup_v2_inner(&self.derived, reader, v2, |id| {
                self.stats_buffer.read_merged(id, &self.derived, now_unix)
            })
        })
    }

    /// Fetches a hydrated torrent and live merged [`SwarmStats`] by permanent [`TorrentId`].
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite, Fjall, or payload decoding failure.
    pub fn get_by_id(
        &self,
        id: TorrentId,
        now_unix: u64,
    ) -> Result<Option<TorrentWithStats>, StoreError> {
        let Some(torrent) = self
            .reader_pool
            .with_reader(|reader| reader.get_by_id(id))?
        else {
            return Ok(None);
        };
        let stats = self.stats_buffer.read_merged(id, &self.derived, now_unix)?;
        Ok(Some(TorrentWithStats { torrent, stats }))
    }

    /// Reads merged and time-decayed [`SwarmStats`] for `id` as of `now_unix`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on Fjall read/decode failure.
    pub fn read_live_stats(
        &self,
        id: TorrentId,
        now_unix: u64,
    ) -> Result<Option<SwarmStats>, StoreError> {
        self.stats_buffer.read_merged(id, &self.derived, now_unix)
    }

    /// Returns combined SQLite, Fjall, stats buffer, and triage cache metrics.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite or Fjall read failure.
    pub fn stats(&self) -> Result<StoreStats, StoreError> {
        let metadata = self.reader_pool.with_reader(SqliteMetadataReader::stats)?;
        let last_indexed_id = self.derived.last_indexed_id()?;
        Ok(StoreStats {
            metadata,
            last_indexed_id,
            dirty_stats_entries: self.stats_buffer.dirty_len(),
            dropped_stats_updates: self.stats_buffer.dropped_updates(),
            triage_cache_len: self.triage_cache.len(),
            in_flight_count: self.triage_cache.in_flight_len(),
        })
    }

    /// Releases `hash` solely from the non-evicting `in_flight` set (used by `InFlightTicket`).
    pub fn release_in_flight(&self, hash: DhtHash) -> bool {
        self.triage_cache.release_in_flight(hash)
    }

    /// Returns `true` when [`SwarmStatsBuffer`] has reached or exceeded its high-water flush
    /// threshold (`80%` of capacity), checked in `O(1)` with zero I/O.
    #[must_use]
    pub fn stats_buffer_needs_flush(&self) -> bool {
        self.stats_buffer.needs_flush()
    }

    /// Flushes dirty passive swarm stats deltas from [`SwarmStatsBuffer`] to Fjall.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on Fjall read or batch write failure.
    pub fn flush_stats(&self) -> Result<usize, StoreError> {
        self.stats_buffer.flush(&self.derived)
    }

    /// Runs `PRAGMA wal_checkpoint(PASSIVE)` on the permanent SQLite store.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite or counter range error.
    pub fn wal_checkpoint_passive(&self) -> Result<WalCheckpointStats, StoreError> {
        let sqlite = self.sqlite.lock().unwrap_or_else(PoisonError::into_inner);
        sqlite.wal_checkpoint_passive()
    }

    /// Replays any pending SQLite tail (`needs_tail_sync`), flushes dirty swarm stats, and
    /// fsyncs the Fjall derived store (`PersistMode::SyncAll`).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if tail replay, flushing stats, or syncing Fjall fails.
    pub fn sync(&self) -> Result<(), StoreError> {
        {
            let mut persist_state = self
                .persist_lock
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            self.sync_tail_if_needed(&mut persist_state)?;
        }
        self.flush_stats()?;
        self.derived.sync()
    }

    /// Sequentially pre-warms the OS page cache for Fjall's priority-ordered derived keyspace
    /// SST directories (`dht_hash_to_id`, `triage_state`, `swarm_stats`) within `cfg` budgets.
    #[must_use]
    pub fn prewarm_derived_page_cache(
        &self,
        cfg: &DerivedPrewarmConfig,
        cancel: &PrewarmCancellation,
    ) -> PrewarmReport {
        let keyspace_dirs = self.derived.prewarm_keyspace_dirs();
        let dirs = [keyspace_dirs[0].1, keyspace_dirs[1].1, keyspace_dirs[2].1];
        prewarm_dirs_sequential_with_clock(&dirs, cfg, cancel, Instant::now)
    }

    fn sync_tail_if_needed(&self, persist_state: &mut PersistState) -> Result<(), StoreError> {
        if persist_state.needs_tail_sync {
            let sqlite_guard = self.sqlite.lock().unwrap_or_else(PoisonError::into_inner);
            #[cfg(test)]
            let fault = Some(&self.fail_next_derived_commit);
            #[cfg(not(test))]
            let fault: Option<&()> = None;
            let sqlite_max = sqlite_guard.max_id()?;
            replay_sqlite_range(
                &sqlite_guard,
                &self.derived,
                Some(&self.triage_cache),
                sqlite_max,
                fault,
            )?;
            persist_state.needs_tail_sync = false;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn inject_next_derived_commit_failure(&self) {
        self.fail_next_derived_commit.store(true, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn flush_derived_memtables_for_test(&self) -> Result<(), StoreError> {
        self.derived.flush_memtables_for_test()
    }
}

/// Read-only lookup, search-stats, and health store for `btindexer serve --search-only`.
///
/// Acquires `<derived_dir>.lock` exclusively and opens existing `metadata.db` (strictly
/// read-only) and Fjall `derived/` without creating missing files, mutating `metadata.db`, or
/// running `sync_tail()`.
#[derive(Debug)]
pub struct ReadOnlyLookupStore {
    derived: DerivedStore,
    metadata_db_path: PathBuf,
    reader_pool: ReadOnlySqlitePool,
    /// Drop `derived` (and its Fjall handles/threads) and `reader_pool` before releasing `<derived_dir>.lock`.
    _lock: StoreLock,
}

enum TailRange {
    UpToDate,
    UnindexedAfter(Option<TorrentId>),
}

impl ReadOnlyLookupStore {
    /// Opens an existing store strictly read-only without creating files or replaying tail rows.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::NotFound`] if `metadata.db` is missing,
    /// [`StoreError::DerivedMissing`] if `derived_dir` is missing or uninitialized,
    /// [`StoreError::StoreLocked`] if another `btindexer` instance holds `<derived_dir>.lock`,
    /// [`StoreError::DerivedAheadOfMetadata`] if `derived.last_indexed_id > sqlite.max_id`, or
    /// any underlying SQLite/Fjall/I/O error.
    pub fn open_existing(cfg: &StorageConfigResolved) -> Result<Self, StoreError> {
        let handles = open_offline_handles(cfg)?;
        let derived_id = handles.derived.last_indexed_id()?;
        let sqlite_max_id = handles.sqlite.max_id()?;
        if derived_id > sqlite_max_id {
            return Err(StoreError::DerivedAheadOfMetadata {
                derived_id,
                sqlite_max_id,
            });
        }
        Ok(Self {
            derived: handles.derived,
            metadata_db_path: cfg.metadata_db_path.clone(),
            reader_pool: ReadOnlySqlitePool::new(cfg.metadata_db_path.clone()),
            _lock: handles.lock,
        })
    }

    /// Opens an independent non-blocking read-only SQLite WAL [`SqliteMetadataReader`].
    ///
    /// # Errors
    ///
    /// Returns any error produced by [`SqliteMetadataReader::open_readonly`].
    pub fn open_metadata_reader(&self) -> Result<SqliteMetadataReader, StoreError> {
        SqliteMetadataReader::open_readonly(&self.metadata_db_path)
    }

    fn tail_range(&self, reader: &SqliteMetadataReader) -> Result<TailRange, StoreError> {
        let last_indexed_id = self.derived.last_indexed_id()?;
        let max_id = reader.max_id()?;
        if max_id <= last_indexed_id {
            return Ok(TailRange::UpToDate);
        }
        let after_id = if last_indexed_id == 0 {
            None
        } else {
            Some(TorrentId::try_from_u64(last_indexed_id)?)
        };
        Ok(TailRange::UnindexedAfter(after_id))
    }

    /// Looks up a torrent by 20-byte v1 info-hash in `O(1)` via Fjall `dht_hash_to_id`, falling
    /// back to an interruptible SQLite tail check (`id > last_indexed_id`) if unindexed rows
    /// exist.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Cancelled`] if `cancel` interrupts or precedes a tail scan, or
    /// [`StoreError`] on Fjall, SQLite, or payload decoding failure.
    pub fn lookup_by_v1(
        &self,
        v1: InfoHashV1,
        now_unix: u64,
        cancel: &BackfillCancellation,
    ) -> Result<Option<TorrentWithStats>, StoreError> {
        self.reader_pool.with_reader(|reader| {
            if let Some(found) = lookup_v1_inner(&self.derived, reader, v1, |id| {
                read_decayed_offline_stats(&self.derived, id, now_unix)
            })? {
                return Ok(Some(found));
            }

            let TailRange::UnindexedAfter(after_id) = self.tail_range(reader)? else {
                return Ok(None);
            };
            let torrent = reader.find_by_v1_after(v1, after_id, cancel)?;
            Ok(torrent.map(|torrent| TorrentWithStats {
                torrent,
                stats: None,
            }))
        })
    }

    /// Looks up a torrent by 32-byte v2 info-hash in `O(1)` via Fjall `dht_hash_to_id` with full
    /// 32-byte SQLite verification, falling back to an interruptible SQLite tail check
    /// (`id > last_indexed_id`) if unindexed rows exist.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Cancelled`] if `cancel` interrupts or precedes a tail scan, or
    /// [`StoreError`] on Fjall, SQLite, or payload decoding failure.
    pub fn lookup_by_v2(
        &self,
        v2: InfoHashV2,
        now_unix: u64,
        cancel: &BackfillCancellation,
    ) -> Result<Option<TorrentWithStats>, StoreError> {
        self.reader_pool.with_reader(|reader| {
            if let Some(found) = lookup_v2_inner(&self.derived, reader, v2, |id| {
                read_decayed_offline_stats(&self.derived, id, now_unix)
            })? {
                return Ok(Some(found));
            }

            let TailRange::UnindexedAfter(after_id) = self.tail_range(reader)? else {
                return Ok(None);
            };
            let torrent = reader.find_by_v2_after(v2, after_id, cancel)?;
            Ok(torrent.map(|torrent| TorrentWithStats {
                torrent,
                stats: None,
            }))
        })
    }

    /// Fetches a hydrated torrent and read-time decayed [`SwarmStats`] by permanent [`TorrentId`]
    /// without acquiring the write path or running a SQLite tail scan.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite, Fjall, or payload decoding failure.
    pub fn get_by_id(
        &self,
        id: TorrentId,
        now_unix: u64,
    ) -> Result<Option<TorrentWithStats>, StoreError> {
        let Some(torrent) = self
            .reader_pool
            .with_reader(|reader| reader.get_by_id(id))?
        else {
            return Ok(None);
        };
        let stats = read_decayed_offline_stats(&self.derived, id, now_unix)?;
        Ok(Some(TorrentWithStats { torrent, stats }))
    }

    /// Reads and time-decays [`SwarmStats`] for `id` at `now_unix` from Fjall.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on Fjall read or decode failure.
    pub fn read_decayed_stats(
        &self,
        id: TorrentId,
        now_unix: u64,
    ) -> Result<Option<SwarmStats>, StoreError> {
        read_decayed_offline_stats(&self.derived, id, now_unix)
    }

    /// Returns permanent SQLite catalog stats paired with the derived `last_indexed_id` watermark
    /// in `O(1)` without re-opening Fjall.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] on SQLite or Fjall metadata read failure.
    pub fn stats(&self) -> Result<(MetadataDbStats, u64), StoreError> {
        let meta = self.reader_pool.with_reader(SqliteMetadataReader::stats)?;
        let last_indexed_id = self.derived.last_indexed_id()?;
        Ok((meta, last_indexed_id))
    }

    /// Performs an `O(1)` SQLite readability check on a pooled read-only WAL reader.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if opening the read-only WAL reader or `health_check` fails.
    pub fn health_check(&self) -> Result<(), StoreError> {
        self.reader_pool
            .with_reader(SqliteMetadataReader::health_check)
    }
}

/// Offline, non-creating lookup by v1 info-hash (for CLI inspection when daemon is stopped).
///
/// Never creates missing `metadata.db`, `derived_dir`, or `<derived_dir>.lock`, and never runs
/// `sync_tail()` or modifies `metadata.db`.
///
/// # Errors
///
/// Returns [`StoreError::NotFound`] if `metadata.db` is missing, [`StoreError::DerivedMissing`]
/// if `derived_dir` is missing or uninitialized, [`StoreError::StoreLocked`] if a live store or
/// rebuild holds the lock, or any underlying SQLite/Fjall error.
pub fn lookup_offline_v1(
    cfg: &StorageConfigResolved,
    v1: InfoHashV1,
    now_unix: u64,
) -> Result<Option<TorrentWithStats>, StoreError> {
    let handles = open_offline_handles(cfg)?;
    lookup_v1_inner(&handles.derived, &handles.sqlite, v1, |id| {
        read_decayed_offline_stats(&handles.derived, id, now_unix)
    })
}

/// Offline, non-creating lookup by 32-byte v2 info-hash (verifying the full 32-byte hash).
///
/// Never creates missing `metadata.db`, `derived_dir`, or `<derived_dir>.lock`, and never runs
/// `sync_tail()` or modifies `metadata.db`.
///
/// # Errors
///
/// Returns [`StoreError::NotFound`] if `metadata.db` is missing, [`StoreError::DerivedMissing`]
/// if `derived_dir` is missing or uninitialized, [`StoreError::StoreLocked`] if a live store or
/// rebuild holds the lock, or any underlying SQLite/Fjall error.
pub fn lookup_offline_v2(
    cfg: &StorageConfigResolved,
    v2: InfoHashV2,
    now_unix: u64,
) -> Result<Option<TorrentWithStats>, StoreError> {
    let handles = open_offline_handles(cfg)?;
    lookup_v2_inner(&handles.derived, &handles.sqlite, v2, |id| {
        read_decayed_offline_stats(&handles.derived, id, now_unix)
    })
}

/// Offline, non-creating inspection of the derived store `last_indexed_id` watermark.
///
/// Never creates missing `metadata.db`, `derived_dir`, or `<derived_dir>.lock`, and never runs
/// `sync_tail()` or modifies `metadata.db`.
///
/// # Errors
///
/// Returns [`StoreError::NotFound`] if `metadata.db` is missing, [`StoreError::DerivedMissing`]
/// if `derived_dir` is missing or uninitialized, [`StoreError::StoreLocked`] if a live store or
/// rebuild holds the lock, or any underlying SQLite/Fjall error.
pub fn inspect_derived_watermark(cfg: &StorageConfigResolved) -> Result<Option<u64>, StoreError> {
    let handles = open_offline_handles(cfg)?;
    Ok(Some(handles.derived.last_indexed_id()?))
}

/// Offline regeneration of the disposable Fjall `derived_dir` from permanent SQLite `metadata.db`.
///
/// Safety guarantees:
/// 1. Validates lexical and canonicalized path disjointness against `metadata_db_path` (and its
///    `-wal`/`-shm`/`-journal` sidecars) as well as `search_index_dir` (and `<search_index_dir>.lock`),
///    rejecting root `/`, regular files, dangling symlinks, and symlinks pointing into protected
///    metadata or search index paths (`StoreError::UnsafeRebuildPath`) before touching disk.
/// 2. Acquires exclusive `<derived_dir>.lock` (`StoreError::StoreLocked` if live store is open).
/// 3. Opens and validates `metadata.db` strictly read-only (`PRAGMA user_version` in `1..=2`)
///    **before** deleting `derived_dir`.
/// 4. Recreates `derived_dir`, streams all permanent rows in 4096-row chunks, rebuilds
///    `dht_hash_to_id` and `last_indexed_id`, and calls `derived.sync()` (`PersistMode::SyncAll`).
///
/// # Errors
///
/// Returns [`StoreError::UnsafeRebuildPath`], [`StoreError::StoreLocked`], [`StoreError::NotFound`],
/// [`StoreError::UnsupportedSchemaVersion`], or any SQLite/Fjall/I/O error.
pub fn rebuild_derived(cfg: &StorageConfigResolved) -> Result<RebuildStats, StoreError> {
    validate_rebuild_paths(
        &cfg.metadata_db_path,
        &cfg.derived_dir,
        &cfg.search_index_dir,
    )?;
    let _lock = StoreLock::acquire(&cfg.derived_dir)?;
    let reader = SqliteMetadataReader::open_readonly(&cfg.metadata_db_path)?;

    match fs::remove_dir_all(&cfg.derived_dir) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(StoreError::Io(err)),
    }
    fs::create_dir_all(&cfg.derived_dir)?;

    let derived = DerivedStore::open(&cfg.derived_dir, &cfg.fjall)?;
    let mut after_id: Option<TorrentId> = None;
    let mut scanned_rows = 0_u64;
    let mut indexed_hashes = 0_u64;
    let mut last_indexed_id = 0_u64;

    loop {
        let chunk = reader.scan_chunk(after_id, REBUILD_CHUNK_SIZE)?;
        let Some(last_row) = chunk.last() else {
            break;
        };
        let chunk_last = last_row.id;
        let mut entries = Vec::with_capacity(chunk.len());
        for row in &chunk {
            indexed_hashes += u64::try_from(row.info_hash.dht_hashes().len()).unwrap_or(0);
            entries.push(CommittedTorrentIndex {
                id: row.id,
                info_hash: row.info_hash,
                initial_stats: None,
            });
        }
        derived.index_committed_torrents(&entries, chunk_last)?;
        scanned_rows += u64::try_from(chunk.len()).unwrap_or(0);
        last_indexed_id = chunk_last.get();
        after_id = Some(chunk_last);
    }

    derived.sync()?;
    Ok(RebuildStats {
        scanned_rows,
        indexed_hashes,
        last_indexed_id,
    })
}

struct DedupedBatch<'a> {
    unique_new: Vec<&'a NewTorrentRecord>,
    known_promotions: Vec<(DhtHash, TorrentId)>,
    all_input_hashes: Vec<DhtHash>,
}

fn build_committed_entries(
    unique_new: &[&NewTorrentRecord],
    ids: &[TorrentId],
) -> (Vec<CommittedTorrentIndex>, Vec<(TorrentId, InfoHash)>) {
    let mut entries = Vec::with_capacity(unique_new.len());
    let mut inserted = Vec::with_capacity(unique_new.len());
    for (&rec, &id) in unique_new.iter().zip(ids.iter()) {
        let info_hash = rec.info_hash();
        entries.push(CommittedTorrentIndex {
            id,
            info_hash,
            initial_stats: Some(SwarmStats {
                last_seen_at: rec.discovered_at(),
                discovery_peers: rec.discovery_peers(),
                passive_hits_total: 0,
                recent_activity_milli: 0,
            }),
        });
        inserted.push((id, info_hash));
    }
    (entries, inserted)
}

pub(crate) fn replay_sqlite_range<T>(
    sqlite: &SqliteMetadataStore,
    derived: &DerivedStore,
    triage_cache: Option<&TriageCache>,
    up_to_id: u64,
    #[allow(unused_variables)] injected_fault: Option<&T>,
) -> Result<(u64, u64), StoreError>
where
    T: TailSyncFault,
{
    let start_last = derived.last_indexed_id()?;
    let sqlite_max = sqlite.max_id()?;
    if start_last > sqlite_max {
        return Err(StoreError::DerivedAheadOfMetadata {
            derived_id: start_last,
            sqlite_max_id: sqlite_max,
        });
    }
    let target_max = up_to_id.min(sqlite_max);
    if start_last >= target_max {
        return Ok((0, start_last));
    }

    if let Some(fault) = injected_fault
        && fault.take_fault()
    {
        return Err(StoreError::Io(io::Error::other(
            "injected tail sync derived commit failure",
        )));
    }

    let reader = sqlite.open_reader()?;
    let mut after_id = if start_last == 0 {
        None
    } else {
        Some(TorrentId::try_from_u64(start_last)?)
    };
    let mut replayed_rows = 0_u64;
    let mut current_last = start_last;

    loop {
        let chunk = reader.scan_chunk(after_id, TAIL_SYNC_CHUNK_SIZE)?;
        let entries: Vec<CommittedTorrentIndex> = chunk
            .iter()
            .take_while(|row| row.id.get() <= target_max)
            .map(|row| CommittedTorrentIndex {
                id: row.id,
                info_hash: row.info_hash,
                initial_stats: None,
            })
            .collect();
        let Some(last_entry) = entries.last() else {
            break;
        };
        let chunk_last = last_entry.id;
        derived.index_committed_torrents(&entries, chunk_last)?;
        if let Some(cache) = triage_cache {
            for entry in &entries {
                for hash in entry.info_hash.dht_hashes() {
                    cache.promote_known(hash, entry.id);
                }
            }
        }
        replayed_rows += u64::try_from(entries.len()).unwrap_or(0);
        current_last = chunk_last.get();
        after_id = Some(chunk_last);
        if current_last >= target_max || entries.len() < chunk.len() {
            break;
        }
    }

    Ok((replayed_rows, current_last))
}

pub(crate) trait TailSyncFault {
    fn take_fault(&self) -> bool;
}

impl TailSyncFault for () {
    fn take_fault(&self) -> bool {
        false
    }
}

#[cfg(test)]
impl TailSyncFault for AtomicBool {
    fn take_fault(&self) -> bool {
        self.swap(false, Ordering::SeqCst)
    }
}

struct OfflineHandles {
    sqlite: SqliteMetadataReader,
    derived: DerivedStore,
    /// Drop `sqlite` and `derived` before releasing `<derived_dir>.lock`.
    lock: StoreLock,
}

fn open_offline_handles(cfg: &StorageConfigResolved) -> Result<OfflineHandles, StoreError> {
    let reader = SqliteMetadataReader::open_readonly(&cfg.metadata_db_path)?;
    check_existing_lock_unlocked(&cfg.derived_dir)?;

    match fs::metadata(&cfg.derived_dir) {
        Ok(meta) => {
            if !meta.is_dir() {
                return Err(StoreError::InvalidPath(cfg.derived_dir.clone()));
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Err(StoreError::DerivedMissing(cfg.derived_dir.clone()));
        }
        Err(err) => return Err(StoreError::Io(err)),
    }
    if fs::read_dir(&cfg.derived_dir)?.next().is_none() {
        return Err(StoreError::DerivedMissing(cfg.derived_dir.clone()));
    }

    let lock = StoreLock::acquire(&cfg.derived_dir)?;
    let derived = DerivedStore::open(&cfg.derived_dir, &cfg.fjall)?;
    Ok(OfflineHandles {
        sqlite: reader,
        derived,
        lock,
    })
}

fn check_existing_lock_unlocked(derived_dir: &Path) -> Result<(), StoreError> {
    let lock_path = lock_path_for_derived_dir(derived_dir)?;
    match OpenOptions::new().read(true).write(true).open(&lock_path) {
        Ok(file) => match file.try_lock() {
            Ok(()) => Ok(()),
            Err(TryLockError::WouldBlock) => Err(StoreError::StoreLocked(lock_path)),
            Err(TryLockError::Error(err)) => Err(StoreError::Io(err)),
        },
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(StoreError::Io(err)),
    }
}

fn lookup_v1_inner(
    derived: &DerivedStore,
    reader: &SqliteMetadataReader,
    v1: InfoHashV1,
    stats_fn: impl FnOnce(TorrentId) -> Result<Option<SwarmStats>, StoreError>,
) -> Result<Option<TorrentWithStats>, StoreError> {
    let Some(id) = derived.get_id_by_dht_hash(v1.to_dht_hash())? else {
        return Ok(None);
    };
    let Some(torrent) = reader.get_by_id(id)? else {
        return Ok(None);
    };
    if torrent.info_hash.v1() != Some(v1) {
        return Ok(None);
    }
    let stats = stats_fn(id)?;
    Ok(Some(TorrentWithStats { torrent, stats }))
}

fn lookup_v2_inner(
    derived: &DerivedStore,
    reader: &SqliteMetadataReader,
    v2: InfoHashV2,
    stats_fn: impl FnOnce(TorrentId) -> Result<Option<SwarmStats>, StoreError>,
) -> Result<Option<TorrentWithStats>, StoreError> {
    let Some(id) = derived.get_id_by_dht_hash(v2.truncated_dht_hash())? else {
        return Ok(None);
    };
    let Some(torrent) = reader.get_by_id(id)? else {
        return Ok(None);
    };
    if torrent.info_hash.v2() != Some(v2) {
        return Ok(None);
    }
    let stats = stats_fn(id)?;
    Ok(Some(TorrentWithStats { torrent, stats }))
}

fn read_decayed_offline_stats(
    derived: &DerivedStore,
    id: TorrentId,
    now_unix: u64,
) -> Result<Option<SwarmStats>, StoreError> {
    let Some(mut stats) = derived.get_swarm_stats(id)? else {
        return Ok(None);
    };
    stats.recent_activity_milli =
        decay_activity(stats.recent_activity_milli, stats.last_seen_at, now_unix);
    Ok(Some(stats))
}

fn lock_path_for_derived_dir(derived_dir: &Path) -> Result<PathBuf, StoreError> {
    DirAdvisoryLock::lock_path_for_dir(derived_dir)
        .ok_or_else(|| StoreError::InvalidPath(derived_dir.to_path_buf()))
}

/// Validates that a temporary spill/spool parent directory does not collide with or reside
/// inside `metadata_db_path` (including `-wal`/`-shm`/`-journal` sidecars), `derived_dir` (or
/// any descendant of `derived_dir`), `<derived_dir>.lock`, `search_index_dir` (or any descendant),
/// or `<search_index_dir>.lock`, while allowing sibling subdirectories under `data_dir` (such as
/// `<data_dir>/.btindexer-import-tmp`).
///
/// # Errors
///
/// Returns [`StoreError::InvalidPath`] if `spool_parent_dir` (or `metadata_db_path` /
/// `derived_dir` / `search_index_dir`) is empty, points to a regular file or dangling symlink,
/// resolves to the filesystem root, or overlaps protected storage paths; returns [`StoreError::Io`]
/// on unexpected filesystem errors.
pub fn validate_spool_parent_dir(
    spool_parent_dir: &Path,
    metadata_db_path: &Path,
    derived_dir: &Path,
    search_index_dir: &Path,
) -> Result<(), StoreError> {
    if spool_parent_dir.as_os_str().is_empty() {
        return Err(StoreError::InvalidPath(spool_parent_dir.to_path_buf()));
    }
    if metadata_db_path.as_os_str().is_empty() || metadata_db_path.file_name().is_none() {
        return Err(StoreError::InvalidPath(metadata_db_path.to_path_buf()));
    }
    if derived_dir.as_os_str().is_empty() {
        return Err(StoreError::InvalidPath(derived_dir.to_path_buf()));
    }
    if search_index_dir.as_os_str().is_empty() {
        return Err(StoreError::InvalidPath(search_index_dir.to_path_buf()));
    }

    match fs::symlink_metadata(spool_parent_dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                match fs::metadata(spool_parent_dir) {
                    Ok(target_meta) if target_meta.is_dir() => {}
                    Ok(_) => return Err(StoreError::InvalidPath(spool_parent_dir.to_path_buf())),
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {
                        return Err(StoreError::InvalidPath(spool_parent_dir.to_path_buf()));
                    }
                    Err(err) => return Err(StoreError::Io(err)),
                }
            } else if !meta.is_dir() {
                return Err(StoreError::InvalidPath(spool_parent_dir.to_path_buf()));
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) if err.kind() == io::ErrorKind::NotADirectory => {
            return Err(StoreError::InvalidPath(spool_parent_dir.to_path_buf()));
        }
        Err(err) => return Err(StoreError::Io(err)),
    }

    let abs_spool = anchor_and_normalize(spool_parent_dir)?;
    if is_filesystem_root(&abs_spool) {
        return Err(StoreError::InvalidPath(spool_parent_dir.to_path_buf()));
    }
    let abs_meta = anchor_and_normalize(metadata_db_path)?;
    let abs_derived = anchor_and_normalize(derived_dir)?;
    let lex_derived_lock = lock_path_for_derived_dir(&abs_derived)?;
    let abs_search = anchor_and_normalize(search_index_dir)?;
    let lex_search_lock = lock_path_for_derived_dir(&abs_search)?;

    let mut protected_lex = build_protected_targets(&abs_meta);
    protected_lex.push(abs_derived.clone());
    protected_lex.push(lex_derived_lock.clone());
    protected_lex.push(abs_search.clone());
    protected_lex.push(lex_search_lock.clone());
    for target in &protected_lex {
        if is_same_or_descendant(&abs_spool, target) {
            return Err(StoreError::InvalidPath(spool_parent_dir.to_path_buf()));
        }
    }

    let canon_spool = canonicalize_spool_ancestor(&abs_spool, spool_parent_dir)?;
    if is_filesystem_root(&canon_spool) {
        return Err(StoreError::InvalidPath(spool_parent_dir.to_path_buf()));
    }
    let canon_meta = canonicalize_with_existing_ancestor(&abs_meta)
        .map_err(|_| StoreError::InvalidPath(metadata_db_path.to_path_buf()))?;
    let canon_derived = canonicalize_with_existing_ancestor(&abs_derived)
        .map_err(|_| StoreError::InvalidPath(derived_dir.to_path_buf()))?;
    let canon_derived_lock = canonicalize_with_existing_ancestor(&lex_derived_lock)
        .map_err(|_| StoreError::InvalidPath(derived_dir.to_path_buf()))?;
    let canon_search = canonicalize_with_existing_ancestor(&abs_search)
        .map_err(|_| StoreError::InvalidPath(search_index_dir.to_path_buf()))?;
    let canon_search_lock = canonicalize_with_existing_ancestor(&lex_search_lock)
        .map_err(|_| StoreError::InvalidPath(search_index_dir.to_path_buf()))?;

    let mut protected_canon = build_protected_targets(&canon_meta);
    protected_canon.push(canon_derived);
    protected_canon.push(canon_derived_lock);
    protected_canon.push(canon_search);
    protected_canon.push(canon_search_lock);
    for target in &protected_canon {
        if is_same_or_descendant(&canon_spool, target) {
            return Err(StoreError::InvalidPath(spool_parent_dir.to_path_buf()));
        }
    }

    Ok(())
}

fn canonicalize_spool_ancestor(abs_norm: &Path, orig: &Path) -> Result<PathBuf, StoreError> {
    let mut suffix: Vec<OsString> = Vec::new();
    let mut cursor = abs_norm.to_path_buf();
    loop {
        if let Ok(canon) = fs::canonicalize(&cursor) {
            if !fs::metadata(&canon)?.is_dir() {
                return Err(StoreError::InvalidPath(orig.to_path_buf()));
            }
            let mut joined = canon;
            for part in suffix.into_iter().rev() {
                joined.push(part);
            }
            return Ok(joined);
        }
        if let Ok(meta) = fs::symlink_metadata(&cursor)
            && meta.file_type().is_symlink()
        {
            return Err(StoreError::InvalidPath(orig.to_path_buf()));
        }
        let Some(name) = cursor.file_name() else {
            return Ok(abs_norm.to_path_buf());
        };
        suffix.push(name.to_os_string());
        if !cursor.pop() {
            return Ok(abs_norm.to_path_buf());
        }
    }
}

fn check_rebuild_disjoint_set(
    derived: &Path,
    derived_lock: &Path,
    meta: &Path,
    search: &Path,
    search_lock: &Path,
    phase: &str,
) -> Result<(), StoreError> {
    let lock_phase = format!("{phase} lock");
    let protected_meta = build_protected_targets(meta);
    check_disjoint_against(derived, &protected_meta, phase, "metadata")?;
    check_disjoint_against(derived_lock, &protected_meta, &lock_phase, "metadata")?;

    let protected_search = [search.to_path_buf(), search_lock.to_path_buf()];
    check_disjoint_against(derived, &protected_search, phase, "search index")?;
    check_disjoint_against(derived_lock, &protected_search, &lock_phase, "search index")?;
    Ok(())
}

fn validate_rebuild_paths(
    metadata_db_path: &Path,
    derived_dir: &Path,
    search_index_dir: &Path,
) -> Result<(), StoreError> {
    if derived_dir.as_os_str().is_empty() {
        return Err(StoreError::UnsafeRebuildPath(
            "derived_dir must not be empty".to_owned(),
        ));
    }
    if metadata_db_path.as_os_str().is_empty() || metadata_db_path.file_name().is_none() {
        return Err(StoreError::UnsafeRebuildPath(format!(
            "metadata_db_path '{}' must name a database file",
            metadata_db_path.display()
        )));
    }
    if search_index_dir.as_os_str().is_empty() {
        return Err(StoreError::UnsafeRebuildPath(
            "search_index_dir must not be empty".to_owned(),
        ));
    }

    let abs_derived = anchor_and_normalize(derived_dir)?;
    if is_filesystem_root(&abs_derived) {
        return Err(StoreError::UnsafeRebuildPath(format!(
            "derived_dir '{}' resolves to filesystem root",
            derived_dir.display()
        )));
    }
    let abs_search = anchor_and_normalize(search_index_dir)?;
    if is_filesystem_root(&abs_search) {
        return Err(StoreError::UnsafeRebuildPath(format!(
            "search_index_dir '{}' resolves to filesystem root",
            search_index_dir.display()
        )));
    }

    let abs_meta = anchor_and_normalize(metadata_db_path)?;
    let lex_lock = lock_path_for_derived_dir(&abs_derived)?;
    let lex_search_lock = lock_path_for_derived_dir(&abs_search)?;
    check_rebuild_disjoint_set(
        &abs_derived,
        &lex_lock,
        &abs_meta,
        &abs_search,
        &lex_search_lock,
        "lexical",
    )?;

    let mut is_symlink = false;
    match fs::symlink_metadata(derived_dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                is_symlink = true;
            } else if !meta.is_dir() {
                return Err(StoreError::UnsafeRebuildPath(format!(
                    "derived_dir '{}' exists and is not a directory",
                    derived_dir.display()
                )));
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(StoreError::Io(err)),
    }

    let canon_derived = canonicalize_with_existing_ancestor(&abs_derived)?;
    if is_filesystem_root(&canon_derived) {
        return Err(StoreError::UnsafeRebuildPath(format!(
            "derived_dir '{}' canonicalizes to filesystem root",
            derived_dir.display()
        )));
    }
    let canon_search = canonicalize_with_existing_ancestor(&abs_search)?;
    if is_filesystem_root(&canon_search) {
        return Err(StoreError::UnsafeRebuildPath(format!(
            "search_index_dir '{}' canonicalizes to filesystem root",
            search_index_dir.display()
        )));
    }

    let canon_meta = canonicalize_with_existing_ancestor(&abs_meta)?;
    let canon_lock = canonicalize_with_existing_ancestor(&lex_lock)?;
    let canon_search_lock = canonicalize_with_existing_ancestor(&lex_search_lock)?;
    check_rebuild_disjoint_set(
        &canon_derived,
        &canon_lock,
        &canon_meta,
        &canon_search,
        &canon_search_lock,
        "canonical",
    )?;

    if is_symlink
        && let Some(canon_meta_parent) = canon_meta.parent()
        && (is_same_or_descendant(&canon_derived, canon_meta_parent)
            || is_same_or_descendant(canon_meta_parent, &canon_derived))
    {
        return Err(StoreError::UnsafeRebuildPath(format!(
            "derived_dir symlink '{}' targets metadata directory '{}'",
            derived_dir.display(),
            canon_meta_parent.display()
        )));
    }

    Ok(())
}

fn build_protected_targets(meta_path: &Path) -> Vec<PathBuf> {
    let mut targets = Vec::with_capacity(1 + SIDECAR_SUFFIXES.len());
    targets.push(meta_path.to_path_buf());
    for suffix in SIDECAR_SUFFIXES {
        let mut sidecar = OsString::from(meta_path.as_os_str());
        sidecar.push(suffix);
        targets.push(PathBuf::from(sidecar));
    }
    targets
}

fn check_disjoint_against(
    derived: &Path,
    protected: &[PathBuf],
    phase: &str,
    kind: &str,
) -> Result<(), StoreError> {
    for target in protected {
        if is_same_or_descendant(derived, target) || is_same_or_descendant(target, derived) {
            return Err(StoreError::UnsafeRebuildPath(format!(
                "{phase} path '{}' overlaps protected {kind} path '{}'",
                derived.display(),
                target.display()
            )));
        }
    }
    Ok(())
}

fn anchor_and_normalize(path: &Path) -> Result<PathBuf, StoreError> {
    Ok(path_safety::anchor_and_normalize(path)?)
}

fn canonicalize_with_existing_ancestor(abs_norm: &Path) -> Result<PathBuf, StoreError> {
    path_safety::canonicalize_with_existing_ancestor(abs_norm, DanglingSymlinkPolicy::Reject)
        .map_err(|err| match err {
            PathSafetyError::DanglingSymlink(cursor) => {
                StoreError::UnsafeRebuildPath(format!("dangling symlink at '{}'", cursor.display()))
            }
            PathSafetyError::SymlinkLoop { .. } | PathSafetyError::InvalidPath(_) => {
                StoreError::UnsafeRebuildPath(err.to_string())
            }
            PathSafetyError::Io(io_err) => StoreError::Io(io_err),
        })
}

fn is_filesystem_root(path: &Path) -> bool {
    path.parent().is_none()
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::num::{NonZeroU32, NonZeroU64};
    use std::time::Duration;

    use bt_config::{
        BackoffMultiplier, FjallConfigResolved, MemorySizeMb, SqliteConfigResolved, SqlitePageSize,
        SqliteSynchronous, TriageCacheConfigResolved,
    };
    use bt_protocol::metainfo::TorrentFile;
    use tempfile::TempDir;

    use super::*;
    use crate::types::StoredFilesLayout;

    fn test_storage_cfg(root: &Path) -> StorageConfigResolved {
        StorageConfigResolved {
            data_dir: root.to_path_buf(),
            metadata_db_path: root.join("metadata.db"),
            derived_dir: root.join("derived"),
            search_index_dir: root.join("search_index"),
            sqlite: SqliteConfigResolved {
                page_size: SqlitePageSize::B4096,
                synchronous: SqliteSynchronous::Full,
                persist_batch_size: NonZeroUsize::new(100).expect("nz"),
                persist_batch_interval: Duration::from_secs(1),
                wal_checkpoint_interval: Duration::from_secs(60),
            },
            fjall: FjallConfigResolved {
                cache_size: MemorySizeMb::new(16, "cache_mb").expect("valid"),
                write_buffer_size: MemorySizeMb::new(16, "wb_mb").expect("valid"),
                compaction_workers: NonZeroUsize::new(1).expect("nz"),
                stats_flush_interval: Duration::from_secs(60),
            },
            triage_cache: TriageCacheConfigResolved {
                memory_size: MemorySizeMb::new(1, "triage_mb").expect("valid"),
            },
        }
    }

    fn test_backoff() -> BackoffPolicy {
        BackoffPolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(3_600),
            BackoffMultiplier::new(2.0, "multiplier").expect("valid"),
            NonZeroU32::new(5).expect("nz"),
        )
        .expect("valid backoff")
    }

    fn v1_hash(seed: u8) -> InfoHashV1 {
        let mut bytes = [0u8; 20];
        bytes[0] = seed;
        bytes[19] = seed.wrapping_mul(3).wrapping_add(1);
        InfoHashV1::new(bytes)
    }

    fn v2_hash(seed: u8) -> InfoHashV2 {
        let mut bytes = [0u8; 32];
        bytes[0] = seed.wrapping_add(100);
        bytes[19] = seed.wrapping_mul(5).wrapping_add(7);
        bytes[31] = seed.wrapping_mul(11).wrapping_add(3);
        InfoHashV2::new(bytes)
    }

    fn dht_from_seed(seed: u64) -> DhtHash {
        let mut bytes = [0u8; 20];
        bytes[..8].copy_from_slice(&seed.to_be_bytes());
        bytes[19] = 0xAA;
        DhtHash::new(bytes)
    }

    fn make_record(info_hash: InfoHash, name: &str, discovered_at: u64) -> NewTorrentRecord {
        NewTorrentRecord::new(
            info_hash,
            name.to_owned(),
            4096,
            StoredFilesLayout::MultiFile {
                total_files: NonZeroU64::new(2).expect("nz"),
                top_files: vec![
                    TorrentFile {
                        path: "a.bin".to_owned(),
                        size: 1024,
                    },
                    TorrentFile {
                        path: "b.bin".to_owned(),
                        size: 3072,
                    },
                ],
            },
            false,
            Some("dht".to_owned()),
            discovered_at,
            3,
        )
        .expect("valid record")
    }

    #[test]
    fn empty_inputs_and_idempotent_repersist() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());

        let (store, report) = TorrentStore::open(&cfg).expect("open fresh store");
        assert_eq!(
            report,
            OpenReport {
                sqlite_max_id: 0,
                derived_last_indexed_id: 0,
                replayed_rows: 0,
            }
        );

        let empty_persist = store.persist_batch(&[]).expect("empty persist");
        assert_eq!(empty_persist.inserted, []);
        assert_eq!(empty_persist.skipped_duplicates, 0);

        let empty_triage = store.triage_batch(&[], 1_000).expect("empty triage");
        assert_eq!(empty_triage, []);

        let rec_v1 = make_record(InfoHash::V1(v1_hash(1)), "v1-torrent", 1_000);
        let rec_v2 = make_record(InfoHash::V2(v2_hash(2)), "v2-torrent", 1_001);
        let rec_hyb = make_record(
            InfoHash::Hybrid {
                v1: v1_hash(3),
                v2: v2_hash(3),
            },
            "hybrid-torrent",
            1_002,
        );

        let batch = vec![rec_v1.clone(), rec_v2.clone(), rec_hyb.clone()];
        let first = store.persist_batch(&batch).expect("first persist");
        assert_eq!(first.inserted.len(), 3);
        assert_eq!(first.skipped_duplicates, 0);

        // Claim hashes before idempotent re-persist to verify `in_flight` is released on `Ok`.
        for rec in &batch {
            for h in rec.info_hash().dht_hashes() {
                assert!(matches!(
                    store.triage_cache.try_claim_in_flight(h, 1_005),
                    ClaimOutcome::Known(_)
                ));
            }
        }
        // Also test intra-batch duplicate `[rec_v1, rec_v1]` against existing store.
        let second = store
            .persist_batch(&[rec_v1, rec_v2, rec_hyb.clone(), rec_hyb])
            .expect("idempotent re-persist");
        assert_eq!(second.inserted, []);
        assert_eq!(second.skipped_duplicates, 4);
        assert_eq!(store.stats().expect("stats").metadata.max_id, 3);
        assert_eq!(store.stats().expect("stats").metadata.torrent_count, 3);

        drop(store);

        // Empty-DB rebuild test on separate fresh dir.
        let empty_tmp = TempDir::new().expect("empty tempdir");
        let empty_cfg = test_storage_cfg(empty_tmp.path());
        let (empty_store, _) = TorrentStore::open(&empty_cfg).expect("open empty");
        drop(empty_store);
        let rebuilt = rebuild_derived(&empty_cfg).expect("rebuild empty db");
        assert_eq!(
            rebuilt,
            RebuildStats {
                scanned_rows: 0,
                indexed_hashes: 0,
                last_indexed_id: 0,
            }
        );
    }

    #[test]
    fn triage_batch_handles_intra_slice_duplicates_atomically() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());
        let backoff = test_backoff();
        let (store, _) = TorrentStore::open(&cfg).expect("open");

        let h_new = dht_from_seed(1);
        let res_new = store
            .triage_batch(&[h_new, h_new], 1_000)
            .expect("triage new dup");
        assert_eq!(
            res_new,
            vec![
                (h_new, TriageDecision::Fetch),
                (h_new, TriageDecision::SkipInFlight),
            ]
        );
        assert_eq!(store.triage_cache.in_flight_len(), 1);
        assert!(store.release_in_flight(h_new));

        // Cooling down duplicate (both cold Tier-2 and warm Tier-1).
        let h_cool = dht_from_seed(2);
        store
            .record_fetch_failed_batch(&[h_cool], &backoff, 1_000)
            .expect("fail");
        store.triage_cache.clear_durable();
        let res_cool = store
            .triage_batch(&[h_cool, h_cool], 1_030)
            .expect("triage cool dup");
        assert_eq!(
            res_cool,
            vec![
                (
                    h_cool,
                    TriageDecision::SkipCoolingDown {
                        retry_count: 1,
                        next_retry_at: 1_060,
                    }
                ),
                (
                    h_cool,
                    TriageDecision::SkipCoolingDown {
                        retry_count: 1,
                        next_retry_at: 1_060,
                    }
                ),
            ]
        );

        // Expired cooldown duplicate -> `[Fetch, SkipInFlight]`.
        let res_exp = store
            .triage_batch(&[h_cool, h_cool], 1_060)
            .expect("triage expired cool dup");
        assert_eq!(
            res_exp,
            vec![
                (h_cool, TriageDecision::Fetch),
                (h_cool, TriageDecision::SkipInFlight),
            ]
        );
        assert!(store.release_in_flight(h_cool));

        // Banned duplicate (cold Tier-2 -> warm Tier-1).
        let h_ban = dht_from_seed(3);
        store.record_banned_batch(&[h_ban], 1_000).expect("ban");
        store.triage_cache.clear_durable();
        let res_ban = store
            .triage_batch(&[h_ban, h_ban], 1_010)
            .expect("triage ban dup");
        assert_eq!(
            res_ban,
            vec![
                (h_ban, TriageDecision::SkipBanned),
                (h_ban, TriageDecision::SkipBanned),
            ]
        );

        // Known duplicate (cold Tier-2 -> warm Tier-1) + records 2 passive hits.
        let v1 = v1_hash(4);
        let h_known = v1.to_dht_hash();
        let out = store
            .persist_batch(&[make_record(InfoHash::V1(v1), "known", 1_000)])
            .expect("persist known");
        let id = out.inserted[0].0;
        store.triage_cache.clear_durable();
        let res_known = store
            .triage_batch(&[h_known, h_known], 1_100)
            .expect("triage known dup");
        assert_eq!(
            res_known,
            vec![
                (h_known, TriageDecision::SkipKnown(id)),
                (h_known, TriageDecision::SkipKnown(id)),
            ]
        );
        let live = store
            .read_live_stats(id, 1_100)
            .expect("stats")
            .expect("some");
        assert_eq!(live.passive_hits_total, 2);
    }

    #[test]
    fn hybrid_dedup_and_sibling_failure_race_preserves_known() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());
        let backoff = test_backoff();
        let (store, _) = TorrentStore::open(&cfg).expect("open");

        let v1 = v1_hash(10);
        let v2 = v2_hash(10);
        let h_v1 = v1.to_dht_hash();
        let h_v2_trunc = v2.truncated_dht_hash();

        let triage = store
            .triage_batch(&[h_v1, h_v2_trunc], 2_000)
            .expect("claim both");
        assert_eq!(
            triage,
            vec![
                (h_v1, TriageDecision::Fetch),
                (h_v2_trunc, TriageDecision::Fetch),
            ]
        );

        // Same-batch hybrid + v2-only duplicate persists exactly 1 SQLite row.
        let r_hyb = make_record(InfoHash::Hybrid { v1, v2 }, "hybrid-item", 2_000);
        let r_v2_dup = make_record(InfoHash::V2(v2), "v2-dup", 2_001);
        let outcome = store
            .persist_batch(&[r_hyb, r_v2_dup])
            .expect("persist hybrid");
        assert_eq!(outcome.inserted.len(), 1);
        assert_eq!(outcome.skipped_duplicates, 1);
        let id = outcome.inserted[0].0;
        assert_eq!(store.stats().expect("stats").metadata.torrent_count, 1);
        assert_eq!(store.triage_cache.in_flight_len(), 0);

        // Even after cache eviction, sibling failure on `h_v2_trunc` cannot poison `Known(id)`.
        store.triage_cache.clear_durable();
        store
            .record_fetch_failed_batch(&[h_v2_trunc], &backoff, 2_010)
            .expect("sibling fail");
        assert_eq!(
            store.derived.get_id_by_dht_hash(h_v2_trunc).unwrap(),
            Some(id)
        );
        assert_eq!(store.derived.get_triage_state(h_v2_trunc).unwrap(), None);
        assert_eq!(
            store.triage_cache.check_tier1(h_v2_trunc, 2_010),
            Tier1Lookup::Known(id)
        );

        // Banning a Known hash also leaves it Known, and failing a Banned hash leaves it Banned.
        store
            .record_banned_batch(&[h_v1], 2_020)
            .expect("ban on known");
        assert_eq!(store.derived.get_triage_state(h_v1).unwrap(), None);
        assert_eq!(
            store.triage_cache.check_tier1(h_v1, 2_020),
            Tier1Lookup::Known(id)
        );

        let h_banned = dht_from_seed(99);
        store.record_banned_batch(&[h_banned], 2_000).expect("ban");
        store.triage_cache.clear_durable();
        store
            .record_fetch_failed_batch(&[h_banned], &backoff, 2_010)
            .expect("fail on banned");
        assert_eq!(
            store.derived.get_triage_state(h_banned).unwrap(),
            Some(TriageRecord::Banned { banned_at: 2_000 })
        );
        assert_eq!(
            store.triage_cache.check_tier1(h_banned, 2_010),
            Tier1Lookup::Banned
        );
    }

    #[test]
    fn in_process_partial_failure_triggers_needs_tail_sync_without_duplicates_or_in_flight_leak() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());
        let (store, _) = TorrentStore::open(&cfg).expect("open");

        let v1_a = v1_hash(21);
        let v1_b = v1_hash(22);
        let h_a = v1_a.to_dht_hash();
        let h_b = v1_b.to_dht_hash();

        assert_eq!(
            store.triage_batch(&[h_a, h_b], 3_000).expect("triage"),
            vec![(h_a, TriageDecision::Fetch), (h_b, TriageDecision::Fetch)]
        );

        // Inject Fjall commit failure after SQLite commits `rec_a`.
        store.inject_next_derived_commit_failure();
        let rec_a = make_record(InfoHash::V1(v1_a), "partial-a", 3_000);
        let err = store
            .persist_batch(&[rec_a])
            .expect_err("injected fjall fail");
        assert!(matches!(err, StoreError::Io(_)));

        // ABA-safe contract: `in_flight` MUST NOT be released on `Err`.
        assert_eq!(store.triage_cache.in_flight_len(), 2);
        assert_eq!(store.stats().expect("stats").metadata.max_id, 1);
        assert_eq!(store.derived.last_indexed_id().expect("last"), 0);

        // If tail sync itself fails, `persist_batch` must fail fast WITHOUT touching SQLite.
        store.inject_next_derived_commit_failure();
        let rec_b = make_record(InfoHash::V1(v1_b), "partial-b", 3_005);
        assert!(store.persist_batch(std::slice::from_ref(&rec_b)).is_err());
        assert_eq!(store.stats().expect("stats").metadata.max_id, 1);

        // Next successful `persist_batch` replays `rec_a` via `sync_tail` and inserts `rec_b` as id=2.
        let ok = store
            .persist_batch(&[rec_b])
            .expect("recover and persist b");
        assert_eq!(ok.inserted.len(), 1);
        assert_eq!(ok.inserted[0].0.get(), 2);
        assert_eq!(store.stats().expect("stats").metadata.max_id, 2);
        assert_eq!(store.stats().expect("stats").metadata.torrent_count, 2);
        assert_eq!(store.derived.last_indexed_id().expect("last"), 2);
        assert_eq!(
            store
                .derived
                .get_id_by_dht_hash(h_a)
                .expect("a indexed")
                .map(|id| id.get()),
            Some(1)
        );
        assert_eq!(
            store
                .derived
                .get_id_by_dht_hash(h_b)
                .expect("b indexed")
                .map(|id| id.get()),
            Some(2)
        );
        // `h_b` released on `Ok`; `h_a` was caller's responsibility via `InFlightTicket` on earlier `Err`.
        assert!(store.release_in_flight(h_a));
        assert_eq!(store.triage_cache.in_flight_len(), 0);
    }

    #[test]
    fn power_loss_crash_recovery_replays_sqlite_tail_and_clears_stale_triage() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());
        let backoff = test_backoff();

        let v1_crash = v1_hash(30);
        let h_crash = v1_crash.to_dht_hash();
        let v2_crash = v2_hash(31);

        {
            let (store, _) = TorrentStore::open(&cfg).expect("open");
            store
                .record_fetch_failed_batch(&[h_crash], &backoff, 4_000)
                .expect("record stale failed");
            store.sync().expect("sync");
        }

        // Simulate power loss: rows committed to SQLite without updating DerivedStore.
        {
            let mut raw_sqlite =
                SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite).expect("raw sqlite");
            let r1 = make_record(InfoHash::V1(v1_crash), "crash-1", 4_010);
            let r2 = make_record(InfoHash::V2(v2_crash), "crash-2", 4_011);
            let b1 = compress_files(r1.files_to_compress().unwrap()).unwrap();
            let b2 = compress_files(r2.files_to_compress().unwrap()).unwrap();
            raw_sqlite
                .append_batch(&[
                    PreparedAppend::new(&r1, Some(&b1)).unwrap(),
                    PreparedAppend::new(&r2, Some(&b2)).unwrap(),
                ])
                .expect("raw append");
        }

        let (reopened, report) = TorrentStore::open(&cfg).expect("reopen recovers tail");
        assert_eq!(
            report,
            OpenReport {
                sqlite_max_id: 2,
                derived_last_indexed_id: 2,
                replayed_rows: 2,
            }
        );
        assert_eq!(reopened.derived.get_triage_state(h_crash).unwrap(), None);
        assert_eq!(
            reopened.triage_batch(&[h_crash], 4_020).unwrap(),
            vec![(
                h_crash,
                TriageDecision::SkipKnown(TorrentId::try_from_u64(1).unwrap())
            )]
        );
    }

    #[test]
    fn lock_exclusion_and_rebuild_restores_all_hashes() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());

        let (store, _) = TorrentStore::open(&cfg).expect("open live");
        assert!(matches!(
            TorrentStore::open(&cfg),
            Err(StoreError::StoreLocked(_))
        ));
        assert!(matches!(
            rebuild_derived(&cfg),
            Err(StoreError::StoreLocked(_))
        ));
        let r1 = make_record(InfoHash::V1(v1_hash(40)), "t1", 5_000);
        let r2 = make_record(InfoHash::V2(v2_hash(41)), "t2", 5_001);
        let r3 = make_record(
            InfoHash::Hybrid {
                v1: v1_hash(42),
                v2: v2_hash(42),
            },
            "t3",
            5_002,
        );
        store.persist_batch(&[r1, r2, r3]).expect("persist 3");
        store.sync().expect("sync");
        drop(store);

        fs::remove_dir_all(&cfg.derived_dir).expect("delete derived");
        let rebuilt = rebuild_derived(&cfg).expect("rebuild");
        assert_eq!(
            rebuilt,
            RebuildStats {
                scanned_rows: 3,
                indexed_hashes: 4, // 1 + 1 + 2
                last_indexed_id: 3,
            }
        );
        let (reopened, report) = TorrentStore::open(&cfg).expect("reopen after rebuild");
        assert_eq!(report.replayed_rows, 0);
        assert!(reopened.lookup_by_v1(v1_hash(40), 5_100).unwrap().is_some());
        assert!(reopened.lookup_by_v2(v2_hash(41), 5_100).unwrap().is_some());
        assert!(reopened.lookup_by_v1(v1_hash(42), 5_100).unwrap().is_some());
        assert!(reopened.lookup_by_v2(v2_hash(42), 5_100).unwrap().is_some());
    }

    #[test]
    fn derived_ahead_of_metadata_fails_fast() {
        let ahead_tmp = TempDir::new().expect("ahead tmp");
        let ahead_cfg = test_storage_cfg(ahead_tmp.path());
        let sqlite =
            SqliteMetadataStore::open(&ahead_cfg.metadata_db_path, &ahead_cfg.sqlite).unwrap();
        drop(sqlite);
        let derived = DerivedStore::open(&ahead_cfg.derived_dir, &ahead_cfg.fjall).unwrap();
        derived
            .index_committed_torrents(
                &[CommittedTorrentIndex {
                    id: TorrentId::try_from_u64(5).unwrap(),
                    info_hash: InfoHash::V1(v1_hash(50)),
                    initial_stats: None,
                }],
                TorrentId::try_from_u64(5).unwrap(),
            )
            .unwrap();
        derived.sync().unwrap();
        drop(derived);
        assert!(matches!(
            TorrentStore::open(&ahead_cfg),
            Err(StoreError::DerivedAheadOfMetadata {
                derived_id: 5,
                sqlite_max_id: 0
            })
        ));
    }

    #[test]
    fn rebuild_derived_rejects_missing_corrupt_and_unsafe_paths() {
        let cfg = test_storage_cfg(Path::new("/tmp"));

        // Missing or corrupt `metadata.db` leaves `derived_dir` untouched.
        let safe_tmp = TempDir::new().expect("safe tmp");
        let mut safe_cfg = test_storage_cfg(safe_tmp.path());
        fs::create_dir_all(&safe_cfg.derived_dir).unwrap();
        let sentinel = safe_cfg.derived_dir.join("sentinel.txt");
        fs::write(&sentinel, b"keep-me").unwrap();

        assert!(matches!(
            rebuild_derived(&safe_cfg),
            Err(StoreError::NotFound(_))
        ));
        assert_eq!(fs::read(&sentinel).unwrap(), b"keep-me");

        fs::write(&safe_cfg.metadata_db_path, b"not-sqlite").unwrap();
        assert!(rebuild_derived(&safe_cfg).is_err());
        assert_eq!(fs::read(&sentinel).unwrap(), b"keep-me");

        let bad_ver_db = safe_tmp.path().join("bad_ver.db");
        {
            let conn = rusqlite::Connection::open(&bad_ver_db).unwrap();
            conn.pragma_update(None, "user_version", 99_i32).unwrap();
        }
        safe_cfg.metadata_db_path = bad_ver_db;
        assert!(matches!(
            rebuild_derived(&safe_cfg),
            Err(StoreError::UnsupportedSchemaVersion {
                found: 99,
                supported: 2
            })
        ));
        assert_eq!(fs::read(&sentinel).unwrap(), b"keep-me");

        // Unsafe `rebuild_derived` paths.
        let unsafe_tmp = TempDir::new().expect("unsafe tmp");
        let meta_dir = unsafe_tmp.path().join("meta");
        fs::create_dir_all(meta_dir.join("sub")).unwrap();
        let meta_db = meta_dir.join("metadata.db");
        let raw_sqlite = SqliteMetadataStore::open(&meta_db, &cfg.sqlite).unwrap();
        drop(raw_sqlite);

        let mut bad_cfg = test_storage_cfg(unsafe_tmp.path());
        bad_cfg.metadata_db_path = meta_db.clone();

        for bad_derived in [
            PathBuf::from("/"),
            meta_db.clone(),
            PathBuf::from(format!("{}-wal", meta_db.display())),
            PathBuf::from(format!("{}-shm", meta_db.display())),
            PathBuf::from(format!("{}-journal", meta_db.display())),
            meta_dir.clone(),
            meta_db.join("nested"),
        ] {
            bad_cfg.derived_dir = bad_derived;
            assert!(
                matches!(
                    rebuild_derived(&bad_cfg),
                    Err(StoreError::UnsafeRebuildPath(_))
                ),
                "expected UnsafeRebuildPath for {:?}",
                bad_cfg.derived_dir
            );
        }

        let reg_file = unsafe_tmp.path().join("regular_file");
        fs::write(&reg_file, b"data").unwrap();
        bad_cfg.derived_dir = reg_file;
        assert!(matches!(
            rebuild_derived(&bad_cfg),
            Err(StoreError::UnsafeRebuildPath(_))
        ));

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            for (idx, target) in [
                meta_dir.as_path(),
                meta_db.as_path(),
                meta_dir.join("sub").as_path(),
            ]
            .into_iter()
            .enumerate()
            {
                let link_path = unsafe_tmp.path().join(format!("link_{idx}"));
                symlink(target, &link_path).unwrap();
                bad_cfg.derived_dir = link_path;
                assert!(
                    matches!(
                        rebuild_derived(&bad_cfg),
                        Err(StoreError::UnsafeRebuildPath(_))
                    ),
                    "expected UnsafeRebuildPath for symlink to {target:?}"
                );
            }
        }

        // `<derived_dir>.lock == metadata_db_path` -> `UnsafeRebuildPath`.
        let lock_clash_db = meta_dir.join("derived.lock");
        let lock_clash_sqlite = SqliteMetadataStore::open(&lock_clash_db, &cfg.sqlite).unwrap();
        drop(lock_clash_sqlite);
        bad_cfg.metadata_db_path = lock_clash_db;
        bad_cfg.derived_dir = meta_dir.join("derived");
        assert!(matches!(
            rebuild_derived(&bad_cfg),
            Err(StoreError::UnsafeRebuildPath(_))
        ));
    }

    #[test]
    fn offline_helpers_do_not_create_files_and_respect_locks() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());

        // Missing metadata.db -> NotFound, creating zero files.
        assert!(matches!(
            inspect_derived_watermark(&cfg),
            Err(StoreError::NotFound(_))
        ));
        assert!(matches!(
            lookup_offline_v1(&cfg, v1_hash(1), 1_000),
            Err(StoreError::NotFound(_))
        ));
        assert!(!cfg.metadata_db_path.exists());
        assert!(!cfg.derived_dir.exists());
        assert!(!tmp.path().join("derived.lock").exists());

        // Metadata exists, derived missing -> DerivedMissing, creating zero dirs or lockfiles.
        {
            let _s = SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite).unwrap();
        }
        assert!(matches!(
            inspect_derived_watermark(&cfg),
            Err(StoreError::DerivedMissing(_))
        ));
        assert!(matches!(
            lookup_offline_v2(&cfg, v2_hash(1), 1_000),
            Err(StoreError::DerivedMissing(_))
        ));
        assert!(!cfg.derived_dir.exists());
        assert!(!tmp.path().join("derived.lock").exists());

        // Empty derived dir -> DerivedMissing without initializing Fjall or creating lockfile.
        fs::create_dir_all(&cfg.derived_dir).unwrap();
        assert!(matches!(
            inspect_derived_watermark(&cfg),
            Err(StoreError::DerivedMissing(_))
        ));
        assert_eq!(fs::read_dir(&cfg.derived_dir).unwrap().count(), 0);
        assert!(!tmp.path().join("derived.lock").exists());
        fs::remove_dir_all(&cfg.derived_dir).unwrap();

        // Live store holds lock -> StoreLocked.
        let (store, _) = TorrentStore::open(&cfg).expect("open");
        let v1 = v1_hash(60);
        let v2 = v2_hash(61);
        store
            .persist_batch(&[
                make_record(InfoHash::V1(v1), "off-1", 1_000),
                make_record(InfoHash::V2(v2), "off-2", 1_000),
            ])
            .unwrap();
        store.sync().unwrap();
        assert!(matches!(
            inspect_derived_watermark(&cfg),
            Err(StoreError::StoreLocked(_))
        ));
        assert!(matches!(
            lookup_offline_v1(&cfg, v1, 1_000),
            Err(StoreError::StoreLocked(_))
        ));
        drop(store);

        // Append directly to SQLite without touching DerivedStore to verify offline helper does NOT run sync_tail.
        {
            let mut raw = SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite).unwrap();
            let extra = make_record(InfoHash::V1(v1_hash(62)), "unindexed", 2_000);
            let blob = compress_files(extra.files_to_compress().unwrap()).unwrap();
            raw.append_batch(&[PreparedAppend::new(&extra, Some(&blob)).unwrap()])
                .unwrap();
        }
        assert_eq!(inspect_derived_watermark(&cfg).unwrap(), Some(2));
        let found_v1 = lookup_offline_v1(&cfg, v1, 1_000).unwrap().expect("v1");
        assert_eq!(found_v1.torrent.name, "off-1");
        let found_v2 = lookup_offline_v2(&cfg, v2, 1_000).unwrap().expect("v2");
        assert_eq!(found_v2.torrent.name, "off-2");
        assert!(
            lookup_offline_v1(&cfg, v1_hash(62), 2_000)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn cooldown_boundary_and_v2_32_byte_collision_defense() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());
        let backoff = test_backoff();
        let (store, _) = TorrentStore::open(&cfg).expect("open");

        let h_cool = dht_from_seed(77);
        store
            .record_fetch_failed_batch(&[h_cool], &backoff, 1_000)
            .expect("fail at 1000");

        // `now == next_retry_at - 1` -> CoolingDown; `now == next_retry_at` -> Fetch.
        assert_eq!(
            store.triage_batch(&[h_cool], 1_059).unwrap(),
            vec![(
                h_cool,
                TriageDecision::SkipCoolingDown {
                    retry_count: 1,
                    next_retry_at: 1_060,
                }
            )]
        );
        assert_eq!(
            store.triage_batch(&[h_cool], 1_060).unwrap(),
            vec![(h_cool, TriageDecision::Fetch)]
        );

        // 20-byte prefix collision defense on `lookup_by_v2` and `lookup_offline_v2`.
        let v2_real = v2_hash(88);
        let mut colliding_bytes = *v2_real.as_bytes();
        colliding_bytes[31] ^= 0xFF;
        let v2_colliding = InfoHashV2::new(colliding_bytes);
        assert_eq!(
            v2_real.truncated_dht_hash(),
            v2_colliding.truncated_dht_hash()
        );
        assert_ne!(v2_real, v2_colliding);

        store
            .persist_batch(&[make_record(InfoHash::V2(v2_real), "real-v2", 1_000)])
            .unwrap();
        assert!(store.lookup_by_v2(v2_real, 1_000).unwrap().is_some());
        assert!(store.lookup_by_v2(v2_colliding, 1_000).unwrap().is_none());
        store.sync().unwrap();
        drop(store);

        assert!(lookup_offline_v2(&cfg, v2_real, 1_000).unwrap().is_some());
        assert!(
            lookup_offline_v2(&cfg, v2_colliding, 1_000)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn open_metadata_reader_is_nonblocking_and_triage_rolls_back_on_error_and_sync_replays_tail() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());
        let (store, _) = TorrentStore::open(&cfg).expect("open");

        let v1_a = v1_hash(91);
        store
            .persist_batch(&[make_record(InfoHash::V1(v1_a), "reader-test", 1_000)])
            .unwrap();

        // 1. `open_metadata_reader` must NOT acquire `self.sqlite` mutex (proven by holding it
        // on the same thread while opening an independent WAL reader).
        {
            let _writer_guard = store.sqlite.lock().unwrap_or_else(PoisonError::into_inner);
            let reader = store.open_metadata_reader().expect("non-blocking reader");
            assert_eq!(reader.max_id().unwrap(), 1);
        }

        // 2. Mid-batch Fjall corruption in `triage_batch` must roll back `h_good` from `in_flight`.
        let h_good = dht_from_seed(901);
        let h_corrupt = dht_from_seed(902);
        store
            .derived
            .corrupt_triage_raw_for_test(h_corrupt, b"bad")
            .unwrap();
        let err = store
            .triage_batch(&[h_good, h_corrupt], 2_000)
            .expect_err("corrupt 2nd hash");
        assert!(matches!(err, StoreError::DerivedCorrupt(_)));
        assert_eq!(store.triage_cache.in_flight_len(), 0);

        // 3. `sync()` replays pending `needs_tail_sync` after an earlier Fjall commit failure.
        let v1_b = v1_hash(92);
        store.inject_next_derived_commit_failure();
        assert!(
            store
                .persist_batch(&[make_record(InfoHash::V1(v1_b), "sync-tail", 3_000)])
                .is_err()
        );
        assert_eq!(store.derived.last_indexed_id().unwrap(), 1);
        store.sync().expect("sync replays pending tail");
        assert_eq!(store.derived.last_indexed_id().unwrap(), 2);
        assert_eq!(
            store
                .derived
                .get_id_by_dht_hash(v1_b.to_dht_hash())
                .unwrap()
                .map(|id| id.get()),
            Some(2)
        );
    }

    struct SplitMix64(u64);

    impl SplitMix64 {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        fn gen_range(&mut self, upper: usize) -> usize {
            usize::try_from(self.next_u64() % (upper as u64)).expect("fits")
        }
    }

    #[derive(Clone)]
    struct ModelTorrent {
        info_hash: InfoHash,
        name: String,
    }

    #[derive(Clone, Copy)]
    enum ModelTriage {
        Failed { retry_count: u8, next_retry_at: u64 },
        Banned,
    }

    #[derive(Default)]
    struct ReferenceModel {
        next_id: u64,
        torrents: BTreeMap<TorrentId, ModelTorrent>,
        hash_to_id: HashMap<DhtHash, TorrentId>,
        triage: HashMap<DhtHash, ModelTriage>,
        stats: BTreeMap<TorrentId, SwarmStats>,
        dirty_stats: BTreeMap<TorrentId, (u32, u64)>,
        in_flight: HashSet<DhtHash>,
    }

    impl ReferenceModel {
        fn record_hit(&mut self, id: TorrentId, now_unix: u64) {
            self.dirty_stats
                .entry(id)
                .and_modify(|(hits, last)| {
                    *hits = hits.saturating_add(1);
                    *last = (*last).max(now_unix);
                })
                .or_insert((1, now_unix));
        }

        fn flush_stats(&mut self) {
            let drained = std::mem::take(&mut self.dirty_stats);
            for (id, (hits, last_seen)) in drained {
                let base = self.stats.get(&id).copied();
                self.stats
                    .insert(id, crate::types::apply_passive_delta(base, hits, last_seen));
            }
        }
    }

    #[derive(Default)]
    struct EventCoverage {
        triage_fetch: usize,
        triage_skip_known: usize,
        triage_skip_cooling: usize,
        triage_skip_banned: usize,
        triage_skip_in_flight: usize,
        persist_inserted: usize,
        persist_duplicate: usize,
        fail_recorded: usize,
        ban_recorded: usize,
        passive_hit_checked: usize,
        reopen: usize,
        rebuild_derived: usize,
    }

    fn run_triage_op(
        store: &TorrentStore,
        model: &mut ReferenceModel,
        cov: &mut EventCoverage,
        rng: &mut SplitMix64,
        all_pool_hashes: &[DhtHash],
        now_unix: u64,
        step: usize,
    ) {
        let count = 1 + rng.gen_range(3);
        let batch: Vec<DhtHash> = (0..count)
            .map(|_| all_pool_hashes[rng.gen_range(all_pool_hashes.len())])
            .collect();
        let actual = store.triage_batch(&batch, now_unix).expect("triage");
        let mut expected = Vec::with_capacity(batch.len());

        for &h in &batch {
            let dec = if let Some(&id) = model.hash_to_id.get(&h) {
                model.record_hit(id, now_unix);
                cov.triage_skip_known += 1;
                cov.passive_hit_checked += 1;
                TriageDecision::SkipKnown(id)
            } else if let Some(&tr) = model.triage.get(&h) {
                match tr {
                    ModelTriage::Banned => {
                        cov.triage_skip_banned += 1;
                        TriageDecision::SkipBanned
                    }
                    ModelTriage::Failed {
                        retry_count,
                        next_retry_at,
                    } if now_unix < next_retry_at => {
                        cov.triage_skip_cooling += 1;
                        TriageDecision::SkipCoolingDown {
                            retry_count,
                            next_retry_at,
                        }
                    }
                    ModelTriage::Failed { .. } => {
                        if model.in_flight.insert(h) {
                            cov.triage_fetch += 1;
                            TriageDecision::Fetch
                        } else {
                            cov.triage_skip_in_flight += 1;
                            TriageDecision::SkipInFlight
                        }
                    }
                }
            } else if model.in_flight.insert(h) {
                cov.triage_fetch += 1;
                TriageDecision::Fetch
            } else {
                cov.triage_skip_in_flight += 1;
                TriageDecision::SkipInFlight
            };
            expected.push((h, dec));
        }
        assert_eq!(actual, expected, "triage mismatch at step {step}");
    }

    fn run_persist_op(
        store: &TorrentStore,
        model: &mut ReferenceModel,
        cov: &mut EventCoverage,
        rng: &mut SplitMix64,
        pool: &[InfoHash],
        now_unix: u64,
        step: usize,
    ) {
        let count = 1 + rng.gen_range(2);
        let recs: Vec<NewTorrentRecord> = (0..count)
            .map(|j| {
                let ih = pool[rng.gen_range(pool.len())];
                make_record(ih, &format!("t-{step}-{j}"), now_unix)
            })
            .collect();

        let actual = store.persist_batch(&recs).expect("persist");
        let mut seen_batch = HashSet::new();
        let mut exp_inserted = Vec::new();
        let mut exp_dups = 0usize;

        for rec in &recs {
            let dup = rec
                .info_hash()
                .dht_hashes()
                .any(|h| seen_batch.contains(&h) || model.hash_to_id.contains_key(&h));
            if dup {
                exp_dups += 1;
                cov.persist_duplicate += 1;
            } else {
                let id = TorrentId::try_from_u64(model.next_id).unwrap();
                model.next_id += 1;
                for h in rec.info_hash().dht_hashes() {
                    seen_batch.insert(h);
                    model.hash_to_id.insert(h, id);
                    model.triage.remove(&h);
                }
                model.torrents.insert(
                    id,
                    ModelTorrent {
                        info_hash: rec.info_hash(),
                        name: rec.name().to_owned(),
                    },
                );
                model.stats.insert(
                    id,
                    SwarmStats {
                        last_seen_at: rec.discovered_at(),
                        discovery_peers: rec.discovery_peers(),
                        passive_hits_total: 0,
                        recent_activity_milli: 0,
                    },
                );
                exp_inserted.push((id, rec.info_hash()));
                cov.persist_inserted += 1;
            }
        }
        for rec in &recs {
            for h in rec.info_hash().dht_hashes() {
                model.in_flight.remove(&h);
            }
        }
        assert_eq!(
            actual.inserted, exp_inserted,
            "inserted mismatch step {step}"
        );
        assert_eq!(
            actual.skipped_duplicates, exp_dups,
            "dup mismatch step {step}"
        );
    }

    fn run_fail_op(
        store: &TorrentStore,
        model: &mut ReferenceModel,
        cov: &mut EventCoverage,
        rng: &mut SplitMix64,
        all_pool_hashes: &[DhtHash],
        backoff: &BackoffPolicy,
        now_unix: u64,
    ) {
        let count = 1 + rng.gen_range(2);
        let hashes: Vec<DhtHash> = (0..count)
            .map(|_| all_pool_hashes[rng.gen_range(all_pool_hashes.len())])
            .collect();
        store
            .record_fetch_failed_batch(&hashes, backoff, now_unix)
            .expect("record fail");

        let mut seen = HashSet::new();
        for &h in &hashes {
            if seen.insert(h) && !model.hash_to_id.contains_key(&h) {
                match model.triage.get(&h).copied() {
                    Some(ModelTriage::Banned) => {}
                    Some(ModelTriage::Failed { retry_count, .. }) => {
                        let (nr, nat) = compute_next_retry(backoff, retry_count, now_unix);
                        model.triage.insert(
                            h,
                            ModelTriage::Failed {
                                retry_count: nr,
                                next_retry_at: nat,
                            },
                        );
                        cov.fail_recorded += 1;
                    }
                    None => {
                        let (nr, nat) = compute_next_retry(backoff, 0, now_unix);
                        model.triage.insert(
                            h,
                            ModelTriage::Failed {
                                retry_count: nr,
                                next_retry_at: nat,
                            },
                        );
                        cov.fail_recorded += 1;
                    }
                }
            }
            model.in_flight.remove(&h);
        }
    }

    #[test]
    fn differential_500_op_seeded_reference_model_parity() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());
        let backoff = test_backoff();
        let mut rng = SplitMix64(0x5EED_CAFE_BABE_1234);

        let mut store_opt = Some(TorrentStore::open(&cfg).expect("open").0);
        let mut model = ReferenceModel {
            next_id: 1,
            ..ReferenceModel::default()
        };
        let mut cov = EventCoverage::default();

        let pool: Vec<InfoHash> = (0..24_u8)
            .map(|i| match i % 3 {
                0 => InfoHash::V1(v1_hash(i)),
                1 => InfoHash::V2(v2_hash(i)),
                _ => InfoHash::Hybrid {
                    v1: v1_hash(i.wrapping_add(64)),
                    v2: v2_hash(i.wrapping_add(64)),
                },
            })
            .collect();
        let all_pool_hashes: Vec<DhtHash> = pool.iter().flat_map(InfoHash::dht_hashes).collect();

        let mut now_unix = 10_000_u64;

        for step in 0..500_usize {
            now_unix += u64::try_from(rng.gen_range(25)).unwrap_or(0);
            let op = rng.gen_range(100);

            if op < 35 {
                run_triage_op(
                    store_opt.as_ref().unwrap(),
                    &mut model,
                    &mut cov,
                    &mut rng,
                    &all_pool_hashes,
                    now_unix,
                    step,
                );
            } else if op < 60 {
                run_persist_op(
                    store_opt.as_ref().unwrap(),
                    &mut model,
                    &mut cov,
                    &mut rng,
                    &pool,
                    now_unix,
                    step,
                );
            } else if op < 78 {
                run_fail_op(
                    store_opt.as_ref().unwrap(),
                    &mut model,
                    &mut cov,
                    &mut rng,
                    &all_pool_hashes,
                    &backoff,
                    now_unix,
                );
            } else if op < 90 {
                let h = all_pool_hashes[rng.gen_range(all_pool_hashes.len())];
                store_opt
                    .as_ref()
                    .unwrap()
                    .record_banned_batch(&[h], now_unix)
                    .expect("ban");
                if !model.hash_to_id.contains_key(&h) {
                    model.triage.insert(h, ModelTriage::Banned);
                    cov.ban_recorded += 1;
                }
                model.in_flight.remove(&h);
            } else if op < 95 {
                let store = store_opt.as_ref().unwrap();
                store.flush_stats().expect("flush");
                model.flush_stats();
                if let Some((&id, mt)) = model.torrents.iter().next() {
                    let live = store.get_by_id(id, now_unix).unwrap().expect("exists");
                    assert_eq!(live.torrent.name, mt.name);
                    let expected_stats = model.stats.get(&id).map(|s| SwarmStats {
                        recent_activity_milli: decay_activity(
                            s.recent_activity_milli,
                            s.last_seen_at,
                            now_unix,
                        ),
                        ..*s
                    });
                    assert_eq!(live.stats, expected_stats, "stats mismatch at step {step}");
                }
            } else {
                run_reopen_or_rebuild_op(&mut store_opt, &cfg, &mut model, &mut cov, op >= 98);
            }
        }

        verify_final_differential_parity(store_opt.as_ref().unwrap(), &model, &cov, now_unix);
    }

    fn run_reopen_or_rebuild_op(
        store_opt: &mut Option<TorrentStore>,
        cfg: &StorageConfigResolved,
        model: &mut ReferenceModel,
        cov: &mut EventCoverage,
        do_rebuild: bool,
    ) {
        let store = store_opt.take().unwrap();
        store.sync().expect("sync before restart");
        model.flush_stats();
        drop(store);
        model.in_flight.clear();

        if do_rebuild {
            model.triage.clear();
            model.stats.clear();
            model.dirty_stats.clear();
            let rebuilt = rebuild_derived(cfg).expect("rebuild");
            assert_eq!(rebuilt.scanned_rows, model.next_id - 1);
            assert_eq!(rebuilt.last_indexed_id, model.next_id - 1);
            cov.rebuild_derived += 1;
        } else {
            cov.reopen += 1;
        }

        let (reopened, report) = TorrentStore::open(cfg).expect("reopen");
        assert_eq!(report.replayed_rows, 0);
        assert_eq!(report.sqlite_max_id, model.next_id - 1);
        *store_opt = Some(reopened);
    }

    fn verify_final_differential_parity(
        store: &TorrentStore,
        model: &ReferenceModel,
        cov: &EventCoverage,
        now_unix: u64,
    ) {
        let final_stats = store.stats().expect("final stats");
        assert_eq!(final_stats.metadata.torrent_count, model.next_id - 1);
        assert_eq!(final_stats.in_flight_count, model.in_flight.len());

        for (&id, mt) in &model.torrents {
            let got = store.get_by_id(id, now_unix).unwrap().expect("row present");
            assert_eq!(got.torrent.info_hash, mt.info_hash);
            assert_eq!(got.torrent.name, mt.name);
            if let Some(v1) = mt.info_hash.v1() {
                assert_eq!(
                    store
                        .lookup_by_v1(v1, now_unix)
                        .unwrap()
                        .unwrap()
                        .torrent
                        .id,
                    id
                );
            }
            if let Some(v2) = mt.info_hash.v2() {
                assert_eq!(
                    store
                        .lookup_by_v2(v2, now_unix)
                        .unwrap()
                        .unwrap()
                        .torrent
                        .id,
                    id
                );
            }
        }

        assert!(cov.triage_fetch > 0, "triage_fetch must occur");
        assert!(cov.triage_skip_known > 0, "triage_skip_known must occur");
        assert!(
            cov.triage_skip_cooling > 0,
            "triage_skip_cooling must occur"
        );
        assert!(cov.triage_skip_banned > 0, "triage_skip_banned must occur");
        assert!(
            cov.triage_skip_in_flight > 0,
            "triage_skip_in_flight must occur"
        );
        assert!(cov.persist_inserted > 0, "persist_inserted must occur");
        assert!(cov.persist_duplicate > 0, "persist_duplicate must occur");
        assert!(cov.fail_recorded > 0, "fail_recorded must occur");
        assert!(cov.ban_recorded > 0, "ban_recorded must occur");
        assert!(
            cov.passive_hit_checked > 0,
            "passive_hit_checked must occur"
        );
        assert!(cov.reopen > 0, "reopen must occur");
        assert!(cov.rebuild_derived > 0, "rebuild_derived must occur");
    }

    #[test]
    fn replay_sqlite_range_respects_upper_bound() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());
        let mut sqlite = SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite).unwrap();
        let derived = DerivedStore::open(&cfg.derived_dir, &cfg.fjall).unwrap();

        let recs: Vec<NewTorrentRecord> = (1_u8..=5)
            .map(|i| make_record(InfoHash::V1(v1_hash(i)), &format!("t-{i}"), 1_000))
            .collect();
        let blobs: Vec<Option<Vec<u8>>> = recs
            .iter()
            .map(|r| r.files_to_compress().map(compress_files).transpose())
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let prep: Vec<PreparedAppend<'_>> = recs
            .iter()
            .zip(blobs.iter())
            .map(|(r, b)| PreparedAppend::new(r, b.as_deref()).unwrap())
            .collect();
        let ids = sqlite.append_batch(&prep).unwrap();
        assert_eq!(ids.len(), 5);

        // Replay only up to id = 3 while sqlite_max_id = 5.
        let (replayed, last) = replay_sqlite_range::<()>(&sqlite, &derived, None, 3, None).unwrap();
        assert_eq!(replayed, 3);
        assert_eq!(last, 3);
        assert_eq!(derived.last_indexed_id().unwrap(), 3);
        assert!(
            derived
                .get_id_by_dht_hash(v1_hash(3).to_dht_hash())
                .unwrap()
                .is_some()
        );
        assert!(
            derived
                .get_id_by_dht_hash(v1_hash(4).to_dht_hash())
                .unwrap()
                .is_none()
        );

        // Now replay remaining 4..=5.
        let (replayed_rest, last_rest) =
            replay_sqlite_range::<()>(&sqlite, &derived, None, 5, None).unwrap();
        assert_eq!(replayed_rest, 2);
        assert_eq!(last_rest, 5);
        assert_eq!(derived.last_indexed_id().unwrap(), 5);
    }

    #[cfg(unix)]
    #[test]
    fn validate_spool_parent_dir_rejects_unsafe_paths_and_allows_siblings() {
        use std::os::unix::fs::symlink;

        let tmp = TempDir::new().expect("tempdir");
        let data_dir = tmp.path().join("data with spaces");
        fs::create_dir_all(&data_dir).unwrap();
        let meta = data_dir.join("metadata.db");
        let derived = data_dir.join("derived");
        let search_index = data_dir.join("search_index");
        fs::write(&meta, b"sqlite").unwrap();
        fs::write(data_dir.join("metadata.db-wal"), b"wal").unwrap();
        fs::create_dir_all(derived.join("nested")).unwrap();

        // Rejected: empty, root, regular file, dangling symlink, metadata & sidecars, derived & descendants & symlinks & lock.
        assert!(matches!(
            validate_spool_parent_dir(Path::new(""), &meta, &derived, &search_index),
            Err(StoreError::InvalidPath(_))
        ));
        assert!(matches!(
            validate_spool_parent_dir(Path::new("/"), &meta, &derived, &search_index),
            Err(StoreError::InvalidPath(_))
        ));
        let reg_file = data_dir.join("regular.txt");
        fs::write(&reg_file, b"hi").unwrap();
        assert!(matches!(
            validate_spool_parent_dir(&reg_file, &meta, &derived, &search_index),
            Err(StoreError::InvalidPath(_))
        ));
        assert!(matches!(
            validate_spool_parent_dir(&reg_file.join("child"), &meta, &derived, &search_index),
            Err(StoreError::InvalidPath(_))
        ));
        let dangling = data_dir.join("dangling_link");
        symlink(data_dir.join("missing_target"), &dangling).unwrap();
        assert!(matches!(
            validate_spool_parent_dir(&dangling, &meta, &derived, &search_index),
            Err(StoreError::InvalidPath(_))
        ));
        assert!(matches!(
            validate_spool_parent_dir(&dangling.join("child"), &meta, &derived, &search_index),
            Err(StoreError::InvalidPath(_))
        ));

        for bad in [
            meta.clone(),
            data_dir.join("metadata.db-wal"),
            data_dir.join("metadata.db-shm"),
            data_dir.join("metadata.db-journal"),
            derived.clone(),
            derived.join("nested"),
            derived.join("future_child"),
            data_dir.join("derived.lock"),
        ] {
            assert!(
                matches!(
                    validate_spool_parent_dir(&bad, &meta, &derived, &search_index),
                    Err(StoreError::InvalidPath(_))
                ),
                "expected InvalidPath for {}",
                bad.display()
            );
        }

        let sym_to_derived = data_dir.join("sym_derived");
        symlink(&derived, &sym_to_derived).unwrap();
        assert!(matches!(
            validate_spool_parent_dir(&sym_to_derived, &meta, &derived, &search_index),
            Err(StoreError::InvalidPath(_))
        ));
        assert!(matches!(
            validate_spool_parent_dir(
                &sym_to_derived.join("nested"),
                &meta,
                &derived,
                &search_index
            ),
            Err(StoreError::InvalidPath(_))
        ));

        // Allowed: sibling subdir under data_dir, data_dir itself, external temp dir with spaces.
        validate_spool_parent_dir(
            &data_dir.join(".btindexer-import-tmp"),
            &meta,
            &derived,
            &search_index,
        )
        .expect("sibling subdir allowed");
        validate_spool_parent_dir(&data_dir, &meta, &derived, &search_index)
            .expect("data_dir allowed");
        validate_spool_parent_dir(
            &tmp.path().join("external tmp"),
            &meta,
            &derived,
            &search_index,
        )
        .expect("external dir allowed");
    }

    #[cfg(unix)]
    #[test]
    fn validate_spool_parent_dir_protects_search_index_dir_and_lock() {
        use std::os::unix::fs::symlink;

        let tmp = TempDir::new().expect("tempdir");
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        let meta = data_dir.join("metadata.db");
        let derived = data_dir.join("derived");
        let search_index = data_dir.join("search_index");
        fs::create_dir_all(search_index.join("nested")).unwrap();

        assert!(matches!(
            validate_spool_parent_dir(
                &data_dir.join(".btindexer-import-tmp"),
                &meta,
                &derived,
                Path::new("")
            ),
            Err(StoreError::InvalidPath(_))
        ));

        for bad in [
            search_index.clone(),
            search_index.join("nested"),
            search_index.join("future_child"),
            data_dir.join("search_index.lock"),
        ] {
            assert!(
                matches!(
                    validate_spool_parent_dir(&bad, &meta, &derived, &search_index),
                    Err(StoreError::InvalidPath(_))
                ),
                "expected InvalidPath for {}",
                bad.display()
            );
        }

        let sym_to_search = data_dir.join("sym_search");
        symlink(&search_index, &sym_to_search).unwrap();
        assert!(matches!(
            validate_spool_parent_dir(&sym_to_search, &meta, &derived, &search_index),
            Err(StoreError::InvalidPath(_))
        ));
        assert!(matches!(
            validate_spool_parent_dir(
                &sym_to_search.join("nested"),
                &meta,
                &derived,
                &search_index
            ),
            Err(StoreError::InvalidPath(_))
        ));
    }

    #[test]
    fn health_check_and_backfill_avoid_sqlite_mutex_and_reconcile_v1_upgrade() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());

        // Seed a v1 DB with gapped IDs (1, 5, 10) -> COUNT(*) = 3, MAX(id) = 10.
        {
            let conn = rusqlite::Connection::open(&cfg.metadata_db_path).expect("open v1");
            conn.execute_batch(
                "PRAGMA user_version = 1;
                 CREATE TABLE torrents (
                     id INTEGER PRIMARY KEY,
                     v1_hash BLOB,
                     v2_hash BLOB,
                     name TEXT NOT NULL,
                     total_size INTEGER NOT NULL,
                     file_count INTEGER NOT NULL,
                     source TEXT,
                     flags INTEGER NOT NULL,
                     discovered_at INTEGER NOT NULL,
                     files_zstd BLOB
                 );",
            )
            .expect("create v1");
            let single = i64::from(crate::TorrentFlags::IS_SINGLE_FILE.bits());
            for (id, seed) in [(1_i64, 1_u8), (5, 2), (10, 3)] {
                conn.execute(
                    "INSERT INTO torrents (id, v1_hash, v2_hash, name, total_size, file_count, source, flags, discovered_at, files_zstd)
                     VALUES (?1, ?2, NULL, ?3, 512, 1, 'dht', ?4, 1700000000, NULL)",
                    rusqlite::params![id, [seed; 20].as_slice(), format!("r_{id}"), single],
                )
                .expect("insert v1");
            }
        }

        let (store, open_report) = TorrentStore::open(&cfg).expect("open v1->v2 TorrentStore");
        assert_eq!(open_report.sqlite_max_id, 10);
        assert_eq!(open_report.replayed_rows, 3);

        // 1. health_check() must NOT acquire `self.sqlite`.
        {
            let _held = store.sqlite.lock().unwrap();
            store
                .health_check()
                .expect("health_check must succeed without locking self.sqlite");
        }

        // 2. Cancelled backfill exits cleanly without locking `self.sqlite` or populating count.
        let early_cancel = BackfillCancellation::new();
        early_cancel.cancel();
        {
            let _held = store.sqlite.lock().unwrap();
            assert_eq!(
                store
                    .backfill_torrent_count_if_needed(&early_cancel)
                    .expect("cancelled backfill"),
                BackfillOutcome::Cancelled
            );
        }
        assert_eq!(
            store
                .stats()
                .expect("pre-backfill stats")
                .metadata
                .torrent_count,
            10
        );

        // 3. Real backfill reconciles exact count = 3.
        let cancel = BackfillCancellation::new();
        assert_eq!(
            store
                .backfill_torrent_count_if_needed(&cancel)
                .expect("backfill"),
            BackfillOutcome::Backfilled { torrent_count: 3 }
        );
        let stats = store.stats().expect("post-backfill stats");
        assert_eq!(stats.metadata.max_id, 10);
        assert_eq!(stats.metadata.torrent_count, 3);

        // 4. AlreadyPopulated fast path does NOT acquire `self.sqlite`.
        {
            let _held = store.sqlite.lock().unwrap();
            assert_eq!(
                store
                    .backfill_torrent_count_if_needed(&cancel)
                    .expect("idempotent backfill"),
                BackfillOutcome::AlreadyPopulated
            );
        }

        // 5. Missing/unreadable metadata.db fails health_check closed.
        drop(store);
        fs::remove_file(&cfg.metadata_db_path).expect("remove db");
        #[cfg(unix)]
        {
            let broken_tmp = TempDir::new().expect("broken");
            let broken_cfg = test_storage_cfg(broken_tmp.path());
            let (broken_store, _) = TorrentStore::open(&broken_cfg).expect("open broken");
            fs::remove_file(&broken_cfg.metadata_db_path).expect("remove broken db");
            assert!(matches!(
                broken_store.health_check(),
                Err(StoreError::NotFound(_))
            ));
        }
    }

    #[test]
    fn read_only_lookup_store_fail_fast_non_creating_and_derived_ahead() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());

        // 1. Missing metadata.db -> NotFound without creating any files.
        assert!(matches!(
            ReadOnlyLookupStore::open_existing(&cfg),
            Err(StoreError::NotFound(_))
        ));
        assert!(!cfg.metadata_db_path.exists());
        assert!(!cfg.derived_dir.exists());
        assert!(!tmp.path().join("derived.lock").exists());

        // 2. Metadata exists, derived missing -> DerivedMissing without creating derived/ or lockfile.
        {
            let _s = SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite).unwrap();
        }
        assert!(matches!(
            ReadOnlyLookupStore::open_existing(&cfg),
            Err(StoreError::DerivedMissing(_))
        ));
        assert!(!cfg.derived_dir.exists());
        assert!(!tmp.path().join("derived.lock").exists());

        // 3. Live TorrentStore holds lock -> StoreLocked.
        let (store, _) = TorrentStore::open(&cfg).expect("open");
        let v1 = v1_hash(11);
        store
            .persist_batch(&[make_record(InfoHash::V1(v1), "ro-test", 1_000)])
            .unwrap();
        store.sync().unwrap();
        assert!(matches!(
            ReadOnlyLookupStore::open_existing(&cfg),
            Err(StoreError::StoreLocked(_))
        ));
        drop(store);

        // 4. DerivedAheadOfMetadata -> fails fast when derived watermark > sqlite MAX(id).
        {
            let conn = rusqlite::Connection::open(&cfg.metadata_db_path).expect("open raw");
            conn.execute("DELETE FROM torrents", [])
                .expect("delete all");
        }
        assert!(matches!(
            ReadOnlyLookupStore::open_existing(&cfg),
            Err(StoreError::DerivedAheadOfMetadata {
                derived_id: 1,
                sqlite_max_id: 0,
            })
        ));
    }

    #[test]
    fn read_only_lookup_store_serves_o1_v1_v2_stats_tail_check_and_cancellation() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());

        let v1_indexed = v1_hash(21);
        let v2_indexed = v2_hash(22);
        let mut v2_colliding_bytes = *v2_indexed.as_bytes();
        v2_colliding_bytes[31] ^= 0xFF;
        let v2_colliding = InfoHashV2::new(v2_colliding_bytes);

        let (store, _) = TorrentStore::open(&cfg).expect("open");
        store
            .persist_batch(&[
                make_record(InfoHash::V1(v1_indexed), "indexed-v1", 1_000),
                make_record(InfoHash::V2(v2_indexed), "indexed-v2", 1_000),
            ])
            .unwrap();
        store.sync().unwrap();
        drop(store);

        // Append unindexed tail rows directly to SQLite without touching DerivedStore.
        let v1_tail = v1_hash(23);
        let v2_tail = v2_hash(24);
        {
            let mut raw = SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite).unwrap();
            let r1 = make_record(InfoHash::V1(v1_tail), "tail-v1", 2_000);
            let r2 = make_record(InfoHash::V2(v2_tail), "tail-v2", 2_000);
            let b1 = compress_files(r1.files_to_compress().unwrap()).unwrap();
            let b2 = compress_files(r2.files_to_compress().unwrap()).unwrap();
            raw.append_batch(&[
                PreparedAppend::new(&r1, Some(&b1)).unwrap(),
                PreparedAppend::new(&r2, Some(&b2)).unwrap(),
            ])
            .unwrap();
        }

        let ro = ReadOnlyLookupStore::open_existing(&cfg).expect("open ReadOnlyLookupStore");
        ro.health_check().expect("health ok");
        let (meta_stats, last_indexed_id) = ro.stats().expect("stats ok");
        assert_eq!(meta_stats.max_id, 4);
        assert_eq!(meta_stats.torrent_count, 4);
        assert_eq!(last_indexed_id, 2);

        let cancel = BackfillCancellation::new();

        // O(1) indexed v1 + decayed stats.
        let found_v1 = ro
            .lookup_by_v1(v1_indexed, 1_000, &cancel)
            .unwrap()
            .expect("indexed v1");
        assert_eq!(found_v1.torrent.name, "indexed-v1");
        assert!(found_v1.stats.is_some());
        assert_eq!(
            ro.read_decayed_stats(found_v1.torrent.id, 1_000).unwrap(),
            found_v1.stats
        );

        // O(1) indexed v2 + 32-byte collision defense.
        let found_v2 = ro
            .lookup_by_v2(v2_indexed, 1_000, &cancel)
            .unwrap()
            .expect("indexed v2");
        assert_eq!(found_v2.torrent.name, "indexed-v2");
        assert!(found_v2.stats.is_some());
        assert!(
            ro.lookup_by_v2(v2_colliding, 1_000, &cancel)
                .unwrap()
                .is_none()
        );

        // Unindexed tail rows found via fallback SQLite check with stats=None.
        let tail1 = ro
            .lookup_by_v1(v1_tail, 2_000, &cancel)
            .unwrap()
            .expect("tail v1");
        assert_eq!(tail1.torrent.name, "tail-v1");
        assert!(tail1.stats.is_none());

        let tail2 = ro
            .lookup_by_v2(v2_tail, 2_000, &cancel)
            .unwrap()
            .expect("tail v2");
        assert_eq!(tail2.torrent.name, "tail-v2");
        assert!(tail2.stats.is_none());

        // Missing hash returns Ok(None).
        assert!(
            ro.lookup_by_v1(v1_hash(99), 2_000, &cancel)
                .unwrap()
                .is_none()
        );

        // Cancelled tail scan returns Err(StoreError::Cancelled), never Ok(None).
        let cancelled = BackfillCancellation::new();
        cancelled.cancel();
        assert!(matches!(
            ro.lookup_by_v1(v1_hash(99), 2_000, &cancelled),
            Err(StoreError::Cancelled)
        ));
    }

    #[test]
    fn stats_buffer_needs_flush_tracks_high_water_threshold_and_resets_on_flush() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());
        let (mut store, _) = TorrentStore::open(&cfg).expect("open fresh store");

        assert!(!store.stats_buffer_needs_flush());

        // Override capacity in-module so we can deterministically exercise the 80% threshold (4/5).
        store.stats_buffer = SwarmStatsBuffer::with_max_dirty_entries(5);
        assert!(!store.stats_buffer_needs_flush());

        let v1s: Vec<InfoHashV1> = (1_u8..=4).map(v1_hash).collect();
        let records: Vec<NewTorrentRecord> = v1s
            .iter()
            .enumerate()
            .map(|(idx, &v1)| make_record(InfoHash::V1(v1), &format!("stats-t-{idx}"), 1_000))
            .collect();
        let outcome = store.persist_batch(&records).expect("persist");
        assert_eq!(outcome.inserted.len(), 4);

        let dht_hashes: Vec<DhtHash> = v1s.iter().map(InfoHashV1::to_dht_hash).collect();

        // 3 distinct known hits -> below threshold (4) -> false.
        let decisions_3 = store
            .triage_batch(&dht_hashes[..3], 2_000)
            .expect("triage 3");
        assert!(
            decisions_3
                .iter()
                .all(|(_, d)| matches!(d, TriageDecision::SkipKnown(_)))
        );
        assert!(!store.stats_buffer_needs_flush());

        // Repeated hits on already-dirty keys stay below threshold -> false.
        store
            .triage_batch(&dht_hashes[..3], 2_001)
            .expect("repeat 3");
        assert!(!store.stats_buffer_needs_flush());

        // 4th distinct known hit reaches flush_threshold (4) -> true.
        let decisions_4 = store
            .triage_batch(&dht_hashes[3..4], 2_002)
            .expect("triage 4");
        assert!(matches!(decisions_4[0].1, TriageDecision::SkipKnown(_)));
        assert!(store.stats_buffer_needs_flush());

        // Flushing drains dirty entries and immediately resets stats_buffer_needs_flush() to false.
        assert_eq!(store.flush_stats().expect("flush_stats"), 4);
        assert!(!store.stats_buffer_needs_flush());
    }

    #[test]
    fn read_only_lookup_store_get_by_id_hydrates_layouts_and_decays_stats() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());

        let v1_single = v1_hash(41);
        let v2_multi = v2_hash(42);
        let hyb_v1 = v1_hash(43);
        let hyb_v2 = v2_hash(43);

        let t0 = 10_000_u64;
        let single_rec = NewTorrentRecord::new(
            InfoHash::V1(v1_single),
            "single-v1".to_owned(),
            2048,
            StoredFilesLayout::SingleFile,
            false,
            Some("dht".to_owned()),
            t0,
            5,
        )
        .expect("valid single-file record");
        let v2_rec = make_record(InfoHash::V2(v2_multi), "multi-v2", t0);
        let hyb_rec = make_record(
            InfoHash::Hybrid {
                v1: hyb_v1,
                v2: hyb_v2,
            },
            "multi-hybrid",
            t0,
        );

        let (store, _) = TorrentStore::open(&cfg).expect("open");
        let outcome = store
            .persist_batch(&[single_rec, v2_rec, hyb_rec])
            .expect("persist indexed");
        let id_single = outcome.inserted[0].0;
        let id_v2 = outcome.inserted[1].0;
        let id_hybrid = outcome.inserted[2].0;
        assert_eq!(id_single, TorrentId::try_from_u64(1).expect("id 1"));

        // Record a passive DHT hit at t0 so recent_activity_milli = 1_000, then flush via sync().
        let triage = store
            .triage_batch(&[v1_single.to_dht_hash()], t0)
            .expect("triage");
        assert_eq!(
            triage,
            vec![(
                v1_single.to_dht_hash(),
                TriageDecision::SkipKnown(id_single)
            )]
        );
        store.sync().expect("sync");
        drop(store);

        let ro = ReadOnlyLookupStore::open_existing(&cfg).expect("open ReadOnlyLookupStore");

        // Boundary ID=1 found (single-file: files empty, file_count == 1) + stats at t0.
        let got_single_t0 = ro
            .get_by_id(id_single, t0)
            .expect("get_by_id t0")
            .expect("id 1 exists");
        assert_eq!(got_single_t0.torrent.id, id_single);
        assert_eq!(got_single_t0.torrent.info_hash, InfoHash::V1(v1_single));
        assert_eq!(got_single_t0.torrent.name, "single-v1");
        assert_eq!(got_single_t0.torrent.total_size, 2048);
        assert_eq!(got_single_t0.torrent.file_count, 1);
        assert_eq!(got_single_t0.torrent.files, [] as [TorrentFile; 0]);
        assert_eq!(
            got_single_t0.stats,
            Some(SwarmStats {
                last_seen_at: t0,
                discovery_peers: 5,
                passive_hits_total: 1,
                recent_activity_milli: 1_000,
            })
        );

        // 24h half-life decay at t1 = t0 + 86_400.
        let got_single_t1 = ro
            .get_by_id(id_single, t0 + 86_400)
            .expect("get_by_id t1")
            .expect("id 1 exists");
        assert_eq!(
            got_single_t1.stats,
            Some(SwarmStats {
                last_seen_at: t0,
                discovery_peers: 5,
                passive_hits_total: 1,
                recent_activity_milli: 500,
            })
        );

        // Backward wall-clock jump (now_unix < last_seen_at) yields zero decay, no underflow.
        let got_single_back = ro
            .get_by_id(id_single, t0 - 500)
            .expect("get_by_id backward")
            .expect("id 1 exists");
        assert_eq!(got_single_back.stats, got_single_t0.stats);

        // Multi-file v2 and hybrid torrents hydrate full InfoHash + files.
        let got_v2 = ro.get_by_id(id_v2, t0).unwrap().expect("v2 exists");
        assert_eq!(got_v2.torrent.info_hash, InfoHash::V2(v2_multi));
        assert_eq!(got_v2.torrent.file_count, 2);
        assert_eq!(got_v2.torrent.files.len(), 2);
        assert_eq!(got_v2.torrent.files[0].path, "a.bin");

        let got_hybrid = ro.get_by_id(id_hybrid, t0).unwrap().expect("hybrid exists");
        assert_eq!(
            got_hybrid.torrent.info_hash,
            InfoHash::Hybrid {
                v1: hyb_v1,
                v2: hyb_v2,
            }
        );
        assert_eq!(got_hybrid.torrent.files.len(), 2);
    }

    #[test]
    fn read_only_lookup_store_get_by_id_handles_unindexed_tail_rebuild_boundaries_and_missing_db() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());

        let t0 = 10_000_u64;
        let (store, _) = TorrentStore::open(&cfg).expect("open");
        let outcome = store
            .persist_batch(&[make_record(InfoHash::V1(v1_hash(51)), "indexed-v1", t0)])
            .expect("persist indexed");
        let id_indexed = outcome.inserted[0].0;
        store.sync().expect("sync");
        drop(store);

        // Append an unindexed multi-file tail row directly to SQLite (id > last_indexed_id).
        let tail_id = {
            let mut raw = SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite).unwrap();
            let tail_rec = make_record(InfoHash::V1(v1_hash(52)), "tail-multi-v1", t0 + 100);
            let compressed = compress_files(tail_rec.files_to_compress().unwrap()).unwrap();
            let ids = raw
                .append_batch(&[PreparedAppend::new(&tail_rec, Some(&compressed)).unwrap()])
                .unwrap();
            ids[0]
        };
        assert_eq!(tail_id.get(), 2);

        let ro = ReadOnlyLookupStore::open_existing(&cfg).expect("open ReadOnlyLookupStore");
        let (_, last_indexed_id) = ro.stats().expect("stats");
        assert_eq!(last_indexed_id, 1);

        // Boundary missing max i64 ID returns Ok(None) without SQLite integer error.
        let max_id = TorrentId::try_from_i64(i64::MAX).expect("valid max TorrentId");
        assert!(ro.get_by_id(max_id, t0).expect("missing max id").is_none());

        // Unindexed tail row (id > last_indexed_id) returns Some(torrent) with files & stats=None.
        let got_tail = ro.get_by_id(tail_id, t0).unwrap().expect("tail exists");
        assert_eq!(got_tail.torrent.id, tail_id);
        assert_eq!(got_tail.torrent.name, "tail-multi-v1");
        assert_eq!(got_tail.torrent.files.len(), 2);
        assert_eq!(got_tail.stats, None);

        // After rebuild_derived, id <= last_indexed_id with no swarm_stats returns stats=None.
        drop(ro);
        let rebuilt = rebuild_derived(&cfg).expect("rebuild_derived");
        assert_eq!(rebuilt.last_indexed_id, 2);
        let ro_rebuilt = ReadOnlyLookupStore::open_existing(&cfg).expect("reopen after rebuild");
        let after_rebuild = ro_rebuilt
            .get_by_id(id_indexed, t0)
            .expect("get_by_id after rebuild")
            .expect("indexed row still exists");
        assert_eq!(after_rebuild.torrent.id, id_indexed);
        assert_eq!(after_rebuild.stats, None);

        // Fail-closed failure path: deleted metadata.db returns Err(StoreError::NotFound(_)).
        #[cfg(unix)]
        {
            fs::remove_file(&cfg.metadata_db_path).expect("remove metadata.db");
            assert!(matches!(
                ro_rebuilt.get_by_id(id_indexed, t0),
                Err(StoreError::NotFound(_))
            ));
        }
    }

    #[cfg(unix)]
    #[test]
    fn rebuild_derived_rejects_direct_and_intermediate_dangling_symlinks() {
        use std::os::unix::fs::symlink;

        let tmp = TempDir::new().expect("tempdir");
        let meta_dir = tmp.path().join("meta");
        fs::create_dir_all(&meta_dir).unwrap();
        let mut cfg = test_storage_cfg(tmp.path());
        cfg.metadata_db_path = meta_dir.join("metadata.db");
        {
            let _sqlite = SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite).unwrap();
        }

        let dangling = tmp.path().join("dangling");
        symlink(tmp.path().join("does-not-exist"), &dangling).unwrap();

        for bad_derived in [
            dangling.clone(),
            dangling.join("derived"),
            dangling.join("nested").join("derived"),
        ] {
            let mut bad_cfg = cfg.clone();
            bad_cfg.derived_dir = bad_derived;
            assert!(
                matches!(
                    rebuild_derived(&bad_cfg),
                    Err(StoreError::UnsafeRebuildPath(ref msg)) if msg.contains("dangling symlink")
                ),
                "expected dangling symlink UnsafeRebuildPath for {:?}",
                bad_cfg.derived_dir
            );
        }

        let mut bad_search_cfg = cfg.clone();
        bad_search_cfg.search_index_dir = dangling.join("search_index");
        assert!(matches!(
            rebuild_derived(&bad_search_cfg),
            Err(StoreError::UnsafeRebuildPath(ref msg)) if msg.contains("dangling symlink")
        ));
        assert!(!tmp.path().join("derived.lock").exists());
    }

    #[test]
    fn rebuild_derived_rejects_overlapping_search_index_dir_and_preserves_files() {
        let tmp = TempDir::new().expect("tempdir");
        let meta_dir = tmp.path().join("meta");
        fs::create_dir_all(&meta_dir).unwrap();

        let search_base = tmp.path().join("search_base");
        let search_dir = search_base.join("search_index");
        let search_sub = search_dir.join("sub");
        fs::create_dir_all(&search_sub).unwrap();
        let sentinel_meta = search_dir.join("meta.json");
        let sentinel_seg = search_sub.join("segment.dat");
        let search_lock = search_base.join("search_index.lock");
        fs::write(&sentinel_meta, b"tantivy-meta").unwrap();
        fs::write(&sentinel_seg, b"tantivy-segment").unwrap();
        fs::write(&search_lock, b"search-lock-sentinel").unwrap();

        let mut cfg = test_storage_cfg(tmp.path());
        cfg.metadata_db_path = meta_dir.join("metadata.db");
        cfg.search_index_dir = search_dir.clone();
        {
            let _sqlite = SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite).unwrap();
        }

        for bad_derived in [
            search_dir.clone(),
            search_dir.join("nested"),
            search_sub.clone(),
            search_base.clone(),
            search_lock.clone(),
        ] {
            let mut bad_cfg = cfg.clone();
            bad_cfg.derived_dir = bad_derived;
            assert!(
                matches!(
                    rebuild_derived(&bad_cfg),
                    Err(StoreError::UnsafeRebuildPath(ref msg))
                        if msg.contains("overlaps protected search index")
                ),
                "expected search index overlap UnsafeRebuildPath for {:?}",
                bad_cfg.derived_dir
            );
        }

        for (bad_search, expected_substr) in [
            (PathBuf::new(), "search_index_dir must not be empty"),
            (PathBuf::from("/"), "resolves to filesystem root"),
            (
                tmp.path().join("derived.lock"),
                "overlaps protected search index",
            ),
        ] {
            let mut bad_cfg = cfg.clone();
            bad_cfg.search_index_dir = bad_search;
            assert!(
                matches!(
                    rebuild_derived(&bad_cfg),
                    Err(StoreError::UnsafeRebuildPath(ref msg)) if msg.contains(expected_substr)
                ),
                "expected UnsafeRebuildPath containing {expected_substr:?} for {:?}",
                bad_cfg.search_index_dir
            );
        }

        assert_eq!(fs::read(&sentinel_meta).unwrap(), b"tantivy-meta");
        assert_eq!(fs::read(&sentinel_seg).unwrap(), b"tantivy-segment");
        assert_eq!(fs::read(&search_lock).unwrap(), b"search-lock-sentinel");

        // Disjoint derived_dir still rebuilds cleanly without touching search_index_dir or its lock.
        let rebuilt = rebuild_derived(&cfg).expect("disjoint rebuild succeeds");
        assert_eq!(rebuilt.scanned_rows, 0);
        assert_eq!(fs::read(&sentinel_meta).unwrap(), b"tantivy-meta");
        assert_eq!(fs::read(&sentinel_seg).unwrap(), b"tantivy-segment");
        assert_eq!(fs::read(&search_lock).unwrap(), b"search-lock-sentinel");
    }

    #[cfg(unix)]
    #[test]
    fn rebuild_derived_rejects_symlinked_search_index_overlap_and_preserves_files() {
        use std::os::unix::fs::symlink;

        let tmp = TempDir::new().expect("tempdir");
        let meta_dir = tmp.path().join("meta");
        fs::create_dir_all(&meta_dir).unwrap();

        let search_base = tmp.path().join("search_base");
        let search_dir = search_base.join("search_index");
        let search_sub = search_dir.join("sub");
        fs::create_dir_all(&search_sub).unwrap();
        let sentinel_meta = search_dir.join("meta.json");
        let sentinel_seg = search_sub.join("segment.dat");
        let search_lock = search_base.join("search_index.lock");
        fs::write(&sentinel_meta, b"tantivy-meta").unwrap();
        fs::write(&sentinel_seg, b"tantivy-segment").unwrap();
        fs::write(&search_lock, b"search-lock-sentinel").unwrap();

        let mut cfg = test_storage_cfg(tmp.path());
        cfg.metadata_db_path = meta_dir.join("metadata.db");
        cfg.search_index_dir = search_dir.clone();
        {
            let _sqlite = SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite).unwrap();
        }

        let link_to_search = tmp.path().join("link_to_search");
        symlink(&search_dir, &link_to_search).unwrap();

        let link_to_sub = tmp.path().join("link_to_sub");
        symlink(&search_sub, &link_to_sub).unwrap();

        let link_to_base = tmp.path().join("link_to_base");
        symlink(&search_base, &link_to_base).unwrap();

        let link_to_search_lock = tmp.path().join("link_to_search_lock");
        symlink(&search_lock, &link_to_search_lock).unwrap();

        for bad_derived in [
            link_to_search.clone(),
            link_to_search.join("nested"),
            link_to_sub,
            link_to_base,
            link_to_search_lock,
        ] {
            let mut bad_cfg = cfg.clone();
            bad_cfg.derived_dir = bad_derived;
            assert!(
                matches!(
                    rebuild_derived(&bad_cfg),
                    Err(StoreError::UnsafeRebuildPath(ref msg))
                        if msg.contains("overlaps protected search index")
                ),
                "expected search index overlap UnsafeRebuildPath for {:?}",
                bad_cfg.derived_dir
            );
        }

        fs::create_dir_all(&cfg.derived_dir).unwrap();
        let link_search_to_derived = tmp.path().join("search_alias");
        symlink(&cfg.derived_dir, &link_search_to_derived).unwrap();
        for bad_search in [
            link_search_to_derived.clone(),
            link_search_to_derived.join("sub"),
        ] {
            let mut bad_cfg = cfg.clone();
            bad_cfg.search_index_dir = bad_search;
            assert!(
                matches!(
                    rebuild_derived(&bad_cfg),
                    Err(StoreError::UnsafeRebuildPath(ref msg))
                        if msg.contains("overlaps protected search index")
                ),
                "expected search index overlap UnsafeRebuildPath for {:?}",
                bad_cfg.search_index_dir
            );
        }

        assert_eq!(fs::read(&sentinel_meta).unwrap(), b"tantivy-meta");
        assert_eq!(fs::read(&sentinel_seg).unwrap(), b"tantivy-segment");
        assert_eq!(fs::read(&search_lock).unwrap(), b"search-lock-sentinel");
    }

    #[test]
    fn torrent_store_and_read_only_lookup_store_drop_releases_lock_immediately() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());

        let (store, _) = TorrentStore::open(&cfg).expect("open TorrentStore");
        store
            .persist_batch(&[make_record(InfoHash::V1(v1_hash(77)), "lock-drop", 1_000)])
            .expect("persist");
        store.sync().expect("sync");
        assert!(matches!(
            StoreLock::acquire(&cfg.derived_dir),
            Err(StoreError::StoreLocked(_))
        ));

        drop(store);
        let probe_lock =
            StoreLock::acquire(&cfg.derived_dir).expect("TorrentStore drop releases lock");
        drop(probe_lock);

        let ro = ReadOnlyLookupStore::open_existing(&cfg).expect("open ReadOnlyLookupStore");
        assert!(matches!(
            StoreLock::acquire(&cfg.derived_dir),
            Err(StoreError::StoreLocked(_))
        ));

        drop(ro);
        let probe_lock =
            StoreLock::acquire(&cfg.derived_dir).expect("ReadOnlyLookupStore drop releases lock");
        drop(probe_lock);

        let (reopened, _) =
            TorrentStore::open(&cfg).expect("TorrentStore::open succeeds after ro drop");
        drop(reopened);
    }

    #[test]
    fn read_only_sqlite_pool_reuses_connections_and_enforces_max_idle() {
        use std::sync::Barrier;

        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());
        let (store, _) = TorrentStore::open(&cfg).expect("open store");
        store
            .persist_batch(&[make_record(InfoHash::V1(v1_hash(201)), "pool-reuse", 1_000)])
            .expect("persist");

        let pool = ReadOnlySqlitePool::with_max_idle(cfg.metadata_db_path.clone(), 2);

        // Sequential calls reuse a single opened connection.
        for _ in 0..8 {
            let max_id = pool
                .with_reader(SqliteMetadataReader::max_id)
                .expect("max_id");
            assert_eq!(max_id, 1);
        }
        assert_eq!(pool.open_count.load(Ordering::Relaxed), 1);
        assert_eq!(
            pool.idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
            1
        );

        // 5 concurrent checkouts exceed max_idle=2 -> opens 4 more (total 5), caps idle at 2.
        let barrier = Barrier::new(5);
        std::thread::scope(|s| {
            for _ in 0..5 {
                s.spawn(|| {
                    pool.with_reader(|reader| {
                        barrier.wait();
                        reader.max_id()
                    })
                    .expect("concurrent read");
                });
            }
        });
        assert_eq!(pool.open_count.load(Ordering::Relaxed), 5);
        assert_eq!(
            pool.idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
            2
        );

        // Subsequent sequential reads reuse the 2 idle readers without opening new ones.
        for _ in 0..4 {
            pool.with_reader(SqliteMetadataReader::health_check)
                .expect("health_check");
        }
        assert_eq!(pool.open_count.load(Ordering::Relaxed), 5);
    }

    #[test]
    fn read_only_sqlite_pool_evicts_errored_cancelled_and_non_autocommit_readers() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());
        let (_store, _) = TorrentStore::open(&cfg).expect("open store");
        let pool = ReadOnlySqlitePool::with_max_idle(cfg.metadata_db_path, 4);

        // Ok(_) returns reader cleanly.
        pool.with_reader(SqliteMetadataReader::health_check)
            .expect("ok");
        assert_eq!(
            pool.idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
            1
        );

        // Err(StoreError::Sqlite(_)) evicts reader.
        let err = pool
            .with_reader::<()>(|_| Err(StoreError::Sqlite(rusqlite::Error::QueryReturnedNoRows)))
            .expect_err("sqlite err");
        assert!(matches!(err, StoreError::Sqlite(_)));
        assert_eq!(
            pool.idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
            0
        );

        // Re-populate idle, then Err(StoreError::Cancelled) evicts reader.
        pool.with_reader(SqliteMetadataReader::health_check)
            .expect("ok");
        assert_eq!(
            pool.idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
            1
        );
        let err = pool
            .with_reader::<()>(|_| Err(StoreError::Cancelled))
            .expect_err("cancelled");
        assert!(matches!(err, StoreError::Cancelled));
        assert_eq!(
            pool.idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
            0
        );

        // Uncommitted transaction (!is_autocommit()) evicts reader even on Ok(()).
        pool.with_reader(SqliteMetadataReader::health_check)
            .expect("ok");
        assert_eq!(
            pool.idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
            1
        );
        pool.with_reader(|reader| {
            reader.begin_uncommitted_tx_for_test()?;
            assert!(!reader.is_autocommit());
            Ok(())
        })
        .expect("ok after BEGIN");
        assert_eq!(
            pool.idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
            0
        );
    }

    #[test]
    fn idle_pooled_readers_do_not_block_wal_checkpoint_and_drop_releases_lock() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());
        let (store, _) = TorrentStore::open(&cfg).expect("open store");

        let v1_a = v1_hash(202);
        let v1_b = v1_hash(203);
        store
            .persist_batch(&[make_record(InfoHash::V1(v1_a), "wal-ckpt-1", 1_000)])
            .expect("persist a");

        // Warm up reader_pool with idle pooled readers on TorrentStore.
        assert!(store.lookup_by_v1(v1_a, 1_000).expect("lookup a").is_some());
        store.health_check().expect("health");
        assert_eq!(store.stats().expect("stats").metadata.max_id, 1);
        assert!(
            !store
                .reader_pool
                .idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
        );

        // Persist another batch into WAL while idle pooled readers sit in reader_pool, then checkpoint.
        store
            .persist_batch(&[make_record(InfoHash::V1(v1_b), "wal-ckpt-2", 2_000)])
            .expect("persist b");
        let ckpt = store
            .wal_checkpoint_passive()
            .expect("wal_checkpoint_passive");
        assert_eq!(
            ckpt.busy, 0,
            "idle pooled readers must not block WAL checkpoint"
        );
        assert_eq!(ckpt.checkpointed_frames, ckpt.log_frames);

        // Drop TorrentStore with warm pooled readers and verify immediate lock release.
        drop(store);
        let lock = StoreLock::acquire(&cfg.derived_dir).expect("TorrentStore drop releases lock");
        drop(lock);

        // Populate ReadOnlyLookupStore's reader_pool, drop it, and reopen TorrentStore cleanly.
        let ro = ReadOnlyLookupStore::open_existing(&cfg).expect("open ReadOnlyLookupStore");
        assert!(
            ro.lookup_by_v1(v1_b, 2_000, &BackfillCancellation::new())
                .expect("ro lookup b")
                .is_some()
        );
        assert_eq!(ro.stats().expect("ro stats").0.max_id, 2);
        assert!(
            !ro.reader_pool
                .idle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
        );
        drop(ro);

        let (reopened, _) =
            TorrentStore::open(&cfg).expect("TorrentStore::open succeeds after ro pool drop");
        assert_eq!(reopened.stats().expect("reopened stats").metadata.max_id, 2);
    }

    #[test]
    fn prewarm_derived_page_cache_reads_flushed_ssts_and_honors_cancel_and_skip() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(tmp.path());
        let (store, _) = TorrentStore::open(&cfg).expect("open store");

        let v1_a = v1_hash(210);
        let v1_b = v1_hash(211);
        let dht_a = DhtHash::new(*v1_a.as_bytes());
        store
            .persist_batch(&[
                make_record(InfoHash::V1(v1_a), "prewarm-1", 1_000),
                make_record(InfoHash::V1(v1_b), "prewarm-2", 1_000),
            ])
            .expect("persist batch");
        assert_eq!(
            store
                .triage_batch(&[dht_a], 1_000)
                .expect("triage")
                .as_slice(),
            [(
                dht_a,
                TriageDecision::SkipKnown(TorrentId::try_from_u64(1).expect("id 1"))
            )]
        );
        let dht_unknown = DhtHash::new([0xee; 20]);
        store
            .record_fetch_failed_batch(&[dht_unknown], &test_backoff(), 1_100)
            .expect("record fetch failed");
        store.flush_stats().expect("flush stats");
        store
            .flush_derived_memtables_for_test()
            .expect("flush derived memtables");
        store.sync().expect("sync store");

        let cancel = PrewarmCancellation::new();
        let report = store.prewarm_derived_page_cache(
            &DerivedPrewarmConfig {
                max_bytes: 64 * 1024 * 1024,
                max_duration: Duration::from_secs(10),
            },
            &cancel,
        );
        assert_eq!(report.outcome, crate::PrewarmOutcome::Completed);
        assert!(report.files_read > 0, "expected SST/table files to be read");
        assert!(report.bytes_read > 0, "expected non-zero bytes read");

        let skipped = store.prewarm_derived_page_cache(
            &DerivedPrewarmConfig {
                max_bytes: 0,
                max_duration: Duration::from_secs(10),
            },
            &cancel,
        );
        assert_eq!(skipped.outcome, crate::PrewarmOutcome::Skipped);
        assert_eq!(skipped.files_read, 0);
        assert_eq!(skipped.bytes_read, 0);

        cancel.cancel();
        let cancelled = store.prewarm_derived_page_cache(
            &DerivedPrewarmConfig {
                max_bytes: 64 * 1024 * 1024,
                max_duration: Duration::from_secs(10),
            },
            &cancel,
        );
        assert_eq!(cancelled.outcome, crate::PrewarmOutcome::Cancelled);
        assert_eq!(cancelled.files_read, 0);
        assert_eq!(cancelled.bytes_read, 0);
    }
}
