//! Background incremental Tantivy indexer (`SearchIndexerTask`) and resumable offline
//! rebuild (`rebuild_search_index`).

use std::fs;
use std::io;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant as StdInstant};

use bt_config::{SearchIndexConfigResolved, StorageConfigResolved};
use bt_store::{BackfillCancellation, RawScannedRow, SqliteMetadataReader, StoreError, TorrentId};
use tokio::sync::watch;

use crate::engine::{MetadataChunkSource, MetadataSourceFactory, SqliteSourceFactory};
use crate::error::SearchError;
use crate::index::{
    SearchIndexLock, SearchIndexReader, SearchIndexWriter, validate_search_rebuild_paths,
};

const DEFAULT_SCAN_CHUNK_SIZE: NonZeroUsize = NonZeroUsize::new(4_096).unwrap();
const MAX_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// Point-in-time snapshot of [`SearchIndexMetrics`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SearchIndexMetricsSnapshot {
    /// Total durable Tantivy index commits completed by the background indexer.
    pub commits_total: u64,
    /// Total torrent documents included in completed commits.
    pub docs_indexed_total: u64,
    /// Wall-clock duration in milliseconds of the most recent completed commit.
    pub last_commit_duration_ms: u64,
    /// `true` while the background indexer is catching up on a large backlog (`> commit_batch_size`).
    pub catching_up: bool,
}

/// Lock-free atomic metrics published by [`SearchIndexerTask`] for `/v1/stats` and `/metrics`.
#[derive(Debug, Default)]
pub struct SearchIndexMetrics {
    /// Total durable Tantivy index commits completed.
    pub commits_total: AtomicU64,
    /// Total documents committed to the Tantivy index.
    pub docs_indexed_total: AtomicU64,
    /// Duration in milliseconds of the most recent completed commit.
    pub last_commit_duration_ms: AtomicU64,
    /// Whether the indexer is currently in bulk catch-up mode.
    pub catching_up: AtomicBool,
}

impl SearchIndexMetrics {
    /// Captures a consistent snapshot of all atomic counters.
    #[must_use]
    pub fn snapshot(&self) -> SearchIndexMetricsSnapshot {
        SearchIndexMetricsSnapshot {
            commits_total: self.commits_total.load(Ordering::Relaxed),
            docs_indexed_total: self.docs_indexed_total.load(Ordering::Relaxed),
            last_commit_duration_ms: self.last_commit_duration_ms.load(Ordering::Relaxed),
            catching_up: self.catching_up.load(Ordering::Relaxed),
        }
    }

    fn record_commit(&self, committed_docs: usize, elapsed: Duration) {
        self.commits_total.fetch_add(1, Ordering::Relaxed);
        self.docs_indexed_total.fetch_add(
            u64::try_from(committed_docs).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.last_commit_duration_ms.store(
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }
}

/// Narrow read-only source trait pairing [`MetadataChunkSource`] with `max_id()`.
pub trait SearchIndexSource: MetadataChunkSource {
    /// Returns the highest permanent [`TorrentId`] committed in metadata storage (`0` if empty).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if querying the maximum ID fails.
    fn max_id(&self) -> Result<u64, StoreError>;
}

impl SearchIndexSource for SqliteMetadataReader {
    fn max_id(&self) -> Result<u64, StoreError> {
        Self::max_id(self)
    }
}

/// Summary returned by a single deterministic [`SearchIndexerTask::step_once`] pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StepOutcome {
    /// Highest permanent row ID observed in metadata storage during this step.
    pub sqlite_max_id: u64,
    /// Durable `last_indexed_id` watermark after this step.
    pub committed_last_id: u64,
    /// Highest `TorrentId` already staged into the Tantivy writer (may exceed `committed_last_id`).
    pub staged_last_id: u64,
    /// Number of staged-but-uncommitted documents remaining in the writer.
    pub pending_docs: usize,
    /// Number of durable commits performed during this step.
    pub commits_executed: usize,
    /// `true` when all available SQLite rows have been staged (`staged_last_id >= sqlite_max_id`)
    /// or the source exhausted without further rows.
    pub caught_up: bool,
}

/// Handle to a spawned [`SearchIndexerTask`] enabling clean, fast Phase 1 shutdown.
#[derive(Debug)]
pub struct SearchIndexerHandle {
    cancel: BackfillCancellation,
    shutdown_tx: watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

impl SearchIndexerHandle {
    /// Requests prompt cancellation, triggers a fast `NoMergePolicy` commit of any staged docs
    /// without waiting on background segment merges, and awaits task exit.
    pub async fn shutdown(self) {
        self.cancel.cancel();
        let _ = self.shutdown_tx.send(true);
        if let Err(err) = self.join.await {
            tracing::warn!(error = %err, "search indexer background task panicked during shutdown");
        }
    }
}

/// Exclusive background indexer tailing SQLite `metadata.db` into [`SearchIndexWriter`].
#[derive(Debug)]
pub struct SearchIndexerTask<F: MetadataSourceFactory> {
    source_factory: F,
    writer: SearchIndexWriter,
    metrics: Arc<SearchIndexMetrics>,
    commit_batch_size: usize,
    commit_interval: Duration,
    rebuild_commit_batch_size: usize,
    staged_last_id: u64,
    pending_docs: usize,
    first_pending_at: Option<tokio::time::Instant>,
    #[cfg(test)]
    step_observer: Option<watch::Sender<u64>>,
}

impl<F> SearchIndexerTask<F>
where
    F: MetadataSourceFactory,
    F::Source: SearchIndexSource,
{
    /// Constructs a new [`SearchIndexerTask`] owning `writer` exclusively.
    #[must_use]
    pub fn new(
        source_factory: F,
        writer: SearchIndexWriter,
        cfg: &SearchIndexConfigResolved,
        metrics: Arc<SearchIndexMetrics>,
    ) -> Self {
        let staged_last_id = writer.committed_last_id();
        Self {
            source_factory,
            writer,
            metrics,
            commit_batch_size: cfg.commit_batch_size.get(),
            commit_interval: cfg.commit_interval,
            rebuild_commit_batch_size: cfg.rebuild_commit_batch_size.get(),
            staged_last_id,
            pending_docs: 0,
            first_pending_at: None,
            #[cfg(test)]
            step_observer: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn set_step_observer(&mut self, tx: watch::Sender<u64>) {
        self.step_observer = Some(tx);
    }

    /// Returns a lock-free [`SearchIndexReader`] clone paired with the owned writer.
    #[must_use]
    pub fn reader(&self) -> SearchIndexReader {
        self.writer.reader()
    }

    /// Returns the last durably committed watermark ID.
    #[must_use]
    pub const fn committed_last_id(&self) -> u64 {
        self.writer.committed_last_id()
    }

    /// Returns the highest staged (possibly uncommitted) row ID.
    #[must_use]
    pub const fn staged_last_id(&self) -> u64 {
        self.staged_last_id
    }

    /// Returns the number of staged-but-uncommitted documents currently buffered.
    #[must_use]
    pub const fn pending_docs(&self) -> usize {
        self.pending_docs
    }

    /// Executes one deterministic indexing poll/flush pass at monotonic timestamp `now`.
    ///
    /// Opens a short-lived metadata source, streams any rows with `id > staged_last_id`, flushes
    /// burst thresholds, drops the source, and checks `commit_interval` outside the scan loop so
    /// small steady-state batches never starve when ingestion goes quiet.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::IndexAheadOfMetadata`] if `committed_last_id > sqlite_max_id`,
    /// [`SearchError::NonMonotonicScan`] if the source returns non-increasing IDs, or any
    /// underlying [`StoreError`] / Tantivy error (automatically rolling back staged docs so
    /// subsequent steps retry without duplicates).
    pub fn step_once(
        &mut self,
        now: tokio::time::Instant,
        cancel: &BackfillCancellation,
    ) -> Result<StepOutcome, SearchError> {
        let mut commits_executed = 0_usize;
        let (sqlite_max_id, catching_up, source_exhausted) =
            self.scan_available_rows(now, cancel, &mut commits_executed)?;

        let interval_elapsed = self
            .first_pending_at
            .is_some_and(|first| now.saturating_duration_since(first) >= self.commit_interval);
        let caught_up_after_catchup =
            catching_up && (self.staged_last_id >= sqlite_max_id || source_exhausted);
        let should_commit = !cancel.is_cancelled()
            && self.pending_docs > 0
            && (caught_up_after_catchup
                || self.pending_docs >= self.commit_batch_size
                || interval_elapsed);

        if should_commit {
            self.commit_and_update_metrics()?;
            commits_executed += 1;
        }

        let committed_last_id = self.writer.committed_last_id();
        let still_catching_up =
            sqlite_max_id.saturating_sub(committed_last_id) > self.commit_batch_size_u64();
        self.metrics
            .catching_up
            .store(still_catching_up, Ordering::Relaxed);

        Ok(StepOutcome {
            sqlite_max_id,
            committed_last_id,
            staged_last_id: self.staged_last_id,
            pending_docs: self.pending_docs,
            commits_executed,
            caught_up: self.staged_last_id >= sqlite_max_id || source_exhausted,
        })
    }

    fn scan_available_rows(
        &mut self,
        now: tokio::time::Instant,
        cancel: &BackfillCancellation,
        commits_executed: &mut usize,
    ) -> Result<(u64, bool, bool), SearchError> {
        let source = self.source_factory.open_source()?;
        let sqlite_max_id = source.max_id()?;
        let committed_last_id = self.writer.committed_last_id();
        if committed_last_id > sqlite_max_id {
            return Err(SearchError::IndexAheadOfMetadata {
                path: self.writer.dir().to_path_buf(),
                index_last_id: committed_last_id,
                sqlite_max_id,
            });
        }
        let catching_up =
            sqlite_max_id.saturating_sub(committed_last_id) > self.commit_batch_size_u64();
        self.metrics
            .catching_up
            .store(catching_up, Ordering::Relaxed);

        let active_threshold = if catching_up {
            self.rebuild_commit_batch_size
        } else {
            self.commit_batch_size
        };

        let mut prev_id = torrent_id_from_watermark(self.staged_last_id)?;
        let mut source_exhausted = false;

        while self.staged_last_id < sqlite_max_id && !cancel.is_cancelled() {
            let chunk_cap = active_threshold
                .saturating_sub(self.pending_docs)
                .clamp(1, DEFAULT_SCAN_CHUNK_SIZE.get());
            let chunk_limit = NonZeroUsize::new(chunk_cap).expect("clamped >= 1");
            let chunk = match source.scan_chunk(prev_id, chunk_limit) {
                Ok(chunk) => chunk,
                Err(err) => {
                    self.reset_staged_with_rollback();
                    return Err(SearchError::Store(err));
                }
            };
            if chunk.is_empty() {
                source_exhausted = true;
                break;
            }
            let added = match stage_scanned_chunk(
                &self.writer,
                &chunk,
                &mut prev_id,
                &mut self.staged_last_id,
            ) {
                Ok(count) => count,
                Err(err) => {
                    self.reset_staged_with_rollback();
                    return Err(err);
                }
            };
            self.pending_docs = self.pending_docs.saturating_add(added);
            self.first_pending_at.get_or_insert(now);

            if self.pending_docs >= active_threshold {
                self.commit_and_update_metrics()?;
                *commits_executed += 1;
            }
        }

        // Explicitly drop the read-only SQLite handle before returning/sleeping.
        drop(source);
        Ok((sqlite_max_id, catching_up, source_exhausted))
    }

    fn commit_and_update_metrics(&mut self) -> Result<(), SearchError> {
        let start = StdInstant::now();
        match self.writer.commit_with_watermark(self.staged_last_id) {
            Ok(_) => {
                self.finish_commit_state(start.elapsed());
                Ok(())
            }
            Err(err) => {
                if self.writer.committed_last_id() >= self.staged_last_id {
                    // The Tantivy commit already durably landed on disk (only `reader.reload()`
                    // failed); record commit metrics and advance without rolling back or rewinding.
                    self.finish_commit_state(start.elapsed());
                } else {
                    self.reset_staged_with_rollback();
                }
                Err(err)
            }
        }
    }

    fn finish_commit_state(&mut self, elapsed: Duration) {
        self.metrics.record_commit(self.pending_docs, elapsed);
        self.pending_docs = 0;
        self.first_pending_at = None;
    }

    fn reset_staged_with_rollback(&mut self) {
        let committed_last_id = self.writer.committed_last_id();
        if self.pending_docs > 0 || self.staged_last_id != committed_last_id {
            if let Err(rb_err) = self.writer.rollback() {
                tracing::warn!(
                    error = %rb_err,
                    committed_last_id,
                    "failed to roll back search index writer after indexer error"
                );
            }
            self.staged_last_id = committed_last_id;
            self.pending_docs = 0;
            self.first_pending_at = None;
        }
    }

    fn finish_on_shutdown(mut self) {
        self.writer.set_no_merge_policy();
        if self.pending_docs > 0 {
            let start = StdInstant::now();
            match self.writer.commit_with_watermark(self.staged_last_id) {
                Ok(_) => {
                    self.finish_commit_state(start.elapsed());
                    tracing::info!(
                        committed_last_id = self.writer.committed_last_id(),
                        "committed pending search index documents on shutdown"
                    );
                }
                Err(err) => {
                    if self.writer.committed_last_id() >= self.staged_last_id {
                        self.finish_commit_state(start.elapsed());
                    }
                    tracing::warn!(
                        error = %err,
                        committed_last_id = self.writer.committed_last_id(),
                        attempted_last_id = self.staged_last_id,
                        "search index shutdown commit failed (fail-open; index will catch up on restart)"
                    );
                }
            }
        }
        self.metrics.catching_up.store(false, Ordering::Relaxed);
        // Drop `self.writer` without `wait_merging_threads()` so Phase 2 permanent SQLite/Fjall
        // durability is never blocked by long-running background merges.
    }

    const fn commit_batch_size_u64(&self) -> u64 {
        self.commit_batch_size as u64
    }

    fn next_sleep_duration(&self, now: tokio::time::Instant) -> Duration {
        let max_poll = self.commit_interval.min(MAX_POLL_INTERVAL);
        match self.first_pending_at {
            Some(first) => self
                .commit_interval
                .saturating_sub(now.saturating_duration_since(first))
                .min(max_poll),
            None => max_poll,
        }
    }

    /// Runs the continuous background indexing loop until cancelled via `cancel` / `shutdown_rx`,
    /// running all blocking SQLite/Tantivy work inside `tokio::task::spawn_blocking`.
    pub async fn run_until_cancelled(
        mut self,
        cancel: BackfillCancellation,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let max_poll = self.commit_interval.min(MAX_POLL_INTERVAL);

        loop {
            if cancel.is_cancelled() || *shutdown_rx.borrow() {
                break;
            }
            let now = tokio::time::Instant::now();
            let cancel_clone = cancel.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let res = self.step_once(now, &cancel_clone);
                (self, res)
            })
            .await;

            let outcome = match joined {
                Ok((returned, outcome)) => {
                    self = returned;
                    outcome
                }
                Err(err) => {
                    tracing::error!(error = %err, "search indexer step task panicked");
                    return;
                }
            };

            if cancel.is_cancelled() || *shutdown_rx.borrow() {
                break;
            }

            #[cfg(test)]
            if let Some(ref tx) = self.step_observer {
                tx.send_modify(|seq| *seq += 1);
            }

            let sleep_dur = match outcome {
                Ok(step) if !step.caught_up => continue,
                Ok(_) => self.next_sleep_duration(tokio::time::Instant::now()),
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "search indexer step failed; retrying after poll interval"
                    );
                    max_poll
                }
            };

            if sleep_dur.is_zero() {
                continue;
            }

            tokio::select! {
                _ = shutdown_rx.wait_for(|&stopped| stopped) => break,
                () = tokio::time::sleep(sleep_dur) => {}
            }
        }

        if let Err(err) = tokio::task::spawn_blocking(move || self.finish_on_shutdown()).await {
            tracing::warn!(error = %err, "search indexer shutdown task failed");
        }
    }

    /// Spawns [`Self::run_until_cancelled`] onto the Tokio runtime and returns a
    /// [`SearchIndexerHandle`] for ordered Phase 1 shutdown.
    #[must_use]
    pub fn spawn(self) -> SearchIndexerHandle {
        let cancel = BackfillCancellation::new();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let join = tokio::spawn(self.run_until_cancelled(cancel.clone(), shutdown_rx));
        SearchIndexerHandle {
            cancel,
            shutdown_tx,
            join,
        }
    }
}

/// Controls whether `rebuild_search_index` recreates from scratch or resumes an existing index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RebuildSearchMode {
    /// Validate path safety, remove any existing `search_index_dir`, and rebuild from ID `0`.
    Fresh,
    /// Open existing validated `search_index_dir` (never wiping) and index `id > last_indexed_id`.
    Resume,
}

/// Summary returned by [`rebuild_search_index`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebuildSearchStats {
    /// Number of permanent SQLite rows scanned and indexed during this invocation.
    pub scanned_rows: u64,
    /// Number of durable batch commits completed during this invocation.
    pub committed_batches: u64,
    /// Final durably committed `last_indexed_id` watermark.
    pub last_indexed_id: u64,
    /// `true` if `cancel` interrupted the rebuild early (`--resume` can continue later).
    pub cancelled: bool,
}

/// Offline full rebuild (or resumable continuation) of the Tantivy search index from `metadata.db`.
///
/// Safety guarantees:
/// 1. Validates path disjointness (`validate_search_rebuild_paths`) before locking or deleting.
/// 2. Opens `metadata.db` read-only (`SqliteSourceFactory`) and reads `sqlite_max_id`.
/// 3. Acquires exclusive `<search_index_dir>.lock` (fails fast `IndexLocked` if `serve` is running).
/// 4. In [`RebuildSearchMode::Fresh`], deletes `search_index_dir` and initializes with watermark `0`.
///    In [`RebuildSearchMode::Resume`], strictly validates existing index (never wipes on mismatch).
/// 5. Commits every `rebuild_commit_batch_size` documents and handles `cancel` between chunks
///    with `NoMergePolicy` for prompt resumable exit, calling `wait_merging_threads()` on normal
///    completion.
///
/// # Errors
///
/// Returns [`SearchError`] on unsafe path, lock contention, incompatible/corrupt resume index,
/// SQLite failure, or Tantivy failure.
pub fn rebuild_search_index(
    storage_cfg: &StorageConfigResolved,
    search_cfg: &SearchIndexConfigResolved,
    mode: RebuildSearchMode,
    cancel: &BackfillCancellation,
) -> Result<RebuildSearchStats, SearchError> {
    let factory = SqliteSourceFactory::new(&storage_cfg.metadata_db_path);
    rebuild_search_index_with_factory(storage_cfg, search_cfg, mode, cancel, &factory)
}

pub(crate) fn rebuild_search_index_with_factory<F>(
    storage_cfg: &StorageConfigResolved,
    search_cfg: &SearchIndexConfigResolved,
    mode: RebuildSearchMode,
    cancel: &BackfillCancellation,
    source_factory: &F,
) -> Result<RebuildSearchStats, SearchError>
where
    F: MetadataSourceFactory,
    F::Source: SearchIndexSource,
{
    validate_search_rebuild_paths(
        &storage_cfg.metadata_db_path,
        &storage_cfg.derived_dir,
        &storage_cfg.search_index_dir,
    )?;
    let source = source_factory.open_source()?;
    let sqlite_max_id = source.max_id()?;
    let lock = SearchIndexLock::acquire(&storage_cfg.search_index_dir)?;
    let mut writer = open_rebuild_writer(storage_cfg, search_cfg, mode, sqlite_max_id, lock)?;

    let batch_limit = search_cfg.rebuild_commit_batch_size.get();
    let mut scanned_rows = 0_u64;
    let mut committed_batches = 0_u64;
    let mut staged_last_id = writer.committed_last_id();
    let mut pending_docs = 0_usize;
    let mut prev_id = torrent_id_from_watermark(staged_last_id)?;

    while !cancel.is_cancelled() {
        let chunk_cap = batch_limit
            .saturating_sub(pending_docs)
            .clamp(1, DEFAULT_SCAN_CHUNK_SIZE.get());
        let chunk_limit = NonZeroUsize::new(chunk_cap).expect("clamped >= 1");
        let chunk = source.scan_chunk(prev_id, chunk_limit)?;
        if chunk.is_empty() {
            break;
        }
        let added = stage_scanned_chunk(&writer, &chunk, &mut prev_id, &mut staged_last_id)?;
        scanned_rows = scanned_rows.saturating_add(u64::try_from(added).unwrap_or(u64::MAX));
        pending_docs = pending_docs.saturating_add(added);

        if pending_docs >= batch_limit {
            writer.commit_with_watermark(staged_last_id)?;
            committed_batches = committed_batches.saturating_add(1);
            pending_docs = 0;
        }
    }

    finalize_rebuild(
        writer,
        cancel.is_cancelled(),
        pending_docs,
        staged_last_id,
        scanned_rows,
        committed_batches,
    )
}

fn open_rebuild_writer(
    storage_cfg: &StorageConfigResolved,
    search_cfg: &SearchIndexConfigResolved,
    mode: RebuildSearchMode,
    sqlite_max_id: u64,
    lock: SearchIndexLock,
) -> Result<SearchIndexWriter, SearchError> {
    match mode {
        RebuildSearchMode::Fresh => {
            match fs::remove_dir_all(&storage_cfg.search_index_dir) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(SearchError::Io(err)),
            }
            SearchIndexWriter::create_fresh_locked(&storage_cfg.search_index_dir, search_cfg, lock)
        }
        RebuildSearchMode::Resume => SearchIndexWriter::open_existing_locked(
            &storage_cfg.search_index_dir,
            search_cfg,
            sqlite_max_id,
            lock,
        ),
    }
}

fn finalize_rebuild(
    mut writer: SearchIndexWriter,
    cancelled: bool,
    pending_docs: usize,
    staged_last_id: u64,
    scanned_rows: u64,
    mut committed_batches: u64,
) -> Result<RebuildSearchStats, SearchError> {
    if cancelled {
        writer.set_no_merge_policy();
        if pending_docs > 0 {
            writer.commit_with_watermark(staged_last_id)?;
            committed_batches = committed_batches.saturating_add(1);
        }
        let final_last_id = writer.committed_last_id();
        drop(writer);
        return Ok(RebuildSearchStats {
            scanned_rows,
            committed_batches,
            last_indexed_id: final_last_id,
            cancelled: true,
        });
    }

    if pending_docs > 0 {
        writer.commit_with_watermark(staged_last_id)?;
        committed_batches = committed_batches.saturating_add(1);
    }
    let final_last_id = writer.committed_last_id();
    writer.wait_merging_threads()?;
    Ok(RebuildSearchStats {
        scanned_rows,
        committed_batches,
        last_indexed_id: final_last_id,
        cancelled: false,
    })
}

fn stage_scanned_chunk(
    writer: &SearchIndexWriter,
    chunk: &[RawScannedRow],
    prev_id: &mut Option<TorrentId>,
    staged_last_id: &mut u64,
) -> Result<usize, SearchError> {
    for row in chunk {
        if let Some(prev) = *prev_id
            && row.id <= prev
        {
            return Err(SearchError::NonMonotonicScan {
                previous: prev,
                current: row.id,
            });
        }
        *prev_id = Some(row.id);
        let files = row.decompress_files()?;
        writer.add_torrent(row.id, &row.name, &files)?;
        *staged_last_id = row.id.get();
    }
    Ok(chunk.len())
}

fn torrent_id_from_watermark(watermark: u64) -> Result<Option<TorrentId>, SearchError> {
    if watermark == 0 {
        Ok(None)
    } else {
        Ok(Some(TorrentId::try_from_u64(watermark)?))
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::path::Path;
    use std::sync::atomic::AtomicUsize;

    use bt_config::{
        FjallConfigResolved, MemorySizeMb, PositiveF64, SqliteConfigResolved, SqlitePageSize,
        SqliteSynchronous, TriageCacheConfigResolved,
    };
    use bt_protocol::infohash::{InfoHash, InfoHashV1};
    use bt_protocol::metainfo::TorrentFile;
    use bt_store::{
        NewTorrentRecord, PreparedAppend, SqliteMetadataStore, StoredFilesLayout, TorrentFlags,
        compress_files,
    };
    use tantivy::collector::TopDocs;
    use tempfile::TempDir;

    use super::*;
    use crate::query::ParsedQuery;
    use crate::query_compiler::compile_query;

    fn test_storage_cfg(root: &Path) -> StorageConfigResolved {
        StorageConfigResolved {
            data_dir: root.to_path_buf(),
            metadata_db_path: root.join("metadata.db"),
            derived_dir: root.join("derived"),
            search_index_dir: root.join("search_index"),
            sqlite: SqliteConfigResolved {
                page_size: SqlitePageSize::B4096,
                synchronous: SqliteSynchronous::Normal,
                persist_batch_size: NonZeroUsize::new(100).unwrap(),
                persist_batch_interval: Duration::from_secs(1),
                wal_checkpoint_interval: Duration::from_secs(60),
            },
            fjall: FjallConfigResolved {
                cache_size: MemorySizeMb::new(8, "storage.fjall.cache_size").unwrap(),
                write_buffer_size: MemorySizeMb::new(8, "storage.fjall.write_buffer_size").unwrap(),
                compaction_workers: NonZeroUsize::new(1).unwrap(),
                stats_flush_interval: Duration::from_secs(60),
            },
            triage_cache: TriageCacheConfigResolved {
                memory_size: MemorySizeMb::new(1, "storage.triage_cache.memory_size").unwrap(),
            },
        }
    }

    fn test_search_cfg(
        commit_batch_size: usize,
        commit_interval_secs: u64,
        rebuild_commit_batch_size: usize,
    ) -> SearchIndexConfigResolved {
        SearchIndexConfigResolved {
            writer_memory_mb: MemorySizeMb::new(16, "search.writer_memory_mb").unwrap(),
            merge_threads: NonZeroUsize::new(1).unwrap(),
            commit_batch_size: NonZeroUsize::new(commit_batch_size).unwrap(),
            commit_interval: Duration::from_secs(commit_interval_secs),
            rebuild_commit_batch_size: NonZeroUsize::new(rebuild_commit_batch_size).unwrap(),
            max_indexed_name_tokens: NonZeroUsize::new(256).unwrap(),
            max_indexed_file_tokens: NonZeroUsize::new(2_048).unwrap(),
            max_token_bytes: NonZeroUsize::new(64).unwrap(),
            name_boost: PositiveF64::new(2.5, "search.name_boost").unwrap(),
            default_ranked_limit: NonZeroUsize::new(100).unwrap(),
            max_ranked_limit: NonZeroUsize::new(10_000).unwrap(),
            hydration_batch_size: NonZeroUsize::new(256).unwrap(),
        }
    }

    fn append_torrents(
        db_path: &Path,
        cfg: &SqliteConfigResolved,
        start_tag: u64,
        count: u64,
    ) -> Vec<TorrentId> {
        let mut store = SqliteMetadataStore::open(db_path, cfg).expect("open sqlite store");
        let mut blobs = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
        let mut recs = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
        for idx in start_tag..(start_tag + count) {
            let mut hash = [0_u8; 20];
            hash[0..8].copy_from_slice(&idx.to_be_bytes());
            let files = if idx.is_multiple_of(2) {
                vec![TorrentFile {
                    path: format!("dir{idx}/distro-{idx}.iso"),
                    size: 4_096,
                }]
            } else {
                Vec::new()
            };
            let blob = (!files.is_empty()).then(|| compress_files(&files).expect("compress"));
            let rec = if files.is_empty() {
                NewTorrentRecord::new(
                    InfoHash::V1(InfoHashV1::new(hash)),
                    format!("Ubuntu Package {idx}"),
                    1_024,
                    StoredFilesLayout::SingleFile,
                    false,
                    None,
                    1_700_000_000 + idx,
                    0,
                )
                .unwrap()
            } else {
                NewTorrentRecord::new(
                    InfoHash::V1(InfoHashV1::new(hash)),
                    format!("Debian Release {idx}"),
                    4_096,
                    StoredFilesLayout::MultiFile {
                        total_files: NonZeroU64::new(1).unwrap(),
                        top_files: files,
                    },
                    false,
                    None,
                    1_700_000_000 + idx,
                    0,
                )
                .unwrap()
            };
            blobs.push(blob);
            recs.push(rec);
        }
        let prepared: Vec<PreparedAppend<'_>> = recs
            .iter()
            .zip(blobs.iter())
            .map(|(rec, blob)| PreparedAppend::new(rec, blob.as_deref()).expect("prepare"))
            .collect();
        store.append_batch(&prepared).expect("append batch")
    }

    fn search_ids(reader: &SearchIndexReader, raw_query: &str) -> Vec<u64> {
        let parsed = ParsedQuery::parse(raw_query).expect("parse");
        let query =
            compile_query(&parsed, &reader.fields(), reader.tokenizer_config(), None).expect("q");
        let searcher = reader.searcher();
        let top = searcher
            .search(&query, &TopDocs::with_limit(200).order_by_score())
            .expect("search");
        let mut ids: Vec<u64> = top
            .into_iter()
            .map(|(_, addr)| {
                searcher
                    .segment_reader(addr.segment_ord)
                    .fast_fields()
                    .u64("torrent_id")
                    .expect("fast")
                    .first(addr.doc_id)
                    .expect("id")
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    #[test]
    fn steady_state_small_batch_commits_on_interval_without_starvation() {
        let tmp = TempDir::new().expect("tempdir");
        let storage_cfg = test_storage_cfg(tmp.path());
        let search_cfg = test_search_cfg(20, 60, 100);

        append_torrents(&storage_cfg.metadata_db_path, &storage_cfg.sqlite, 1, 5);
        let writer =
            SearchIndexWriter::open_or_create(&storage_cfg.search_index_dir, &search_cfg, 5)
                .expect("open writer");
        let metrics = Arc::new(SearchIndexMetrics::default());
        let mut task = SearchIndexerTask::new(
            SqliteSourceFactory::new(&storage_cfg.metadata_db_path),
            writer,
            &search_cfg,
            Arc::clone(&metrics),
        );
        let cancel = BackfillCancellation::new();
        let t0 = tokio::time::Instant::now();

        // Initial poll stages 5 docs (< commit_batch_size = 20) without committing yet.
        let step1 = task.step_once(t0, &cancel).expect("step1");
        assert_eq!(step1.sqlite_max_id, 5);
        assert_eq!(step1.staged_last_id, 5);
        assert_eq!(step1.committed_last_id, 0);
        assert_eq!(step1.pending_docs, 5);
        assert_eq!(step1.commits_executed, 0);
        assert!(step1.caught_up);
        assert_eq!(task.reader().stats_snapshot().unwrap().docs, 0);

        // Before commit_interval with no new torrents -> still buffered.
        let step2 = task
            .step_once(t0 + Duration::from_secs(59), &cancel)
            .expect("step2");
        assert_eq!(step2.commits_executed, 0);
        assert_eq!(step2.pending_docs, 5);
        assert_eq!(step2.committed_last_id, 0);

        // Once commit_interval elapses (with no new torrents!) -> outside-loop commit flushes all 5.
        let step3 = task
            .step_once(t0 + Duration::from_secs(60), &cancel)
            .expect("step3");
        assert_eq!(step3.commits_executed, 1);
        assert_eq!(step3.pending_docs, 0);
        assert_eq!(step3.committed_last_id, 5);
        let snap = task.reader().stats_snapshot().unwrap();
        assert_eq!(snap.last_indexed_id, 5);
        assert_eq!(snap.docs, 5);
        assert_eq!(metrics.snapshot().commits_total, 1);
        assert_eq!(metrics.snapshot().docs_indexed_total, 5);
        assert!(!metrics.snapshot().catching_up);
        assert_eq!(search_ids(&task.reader(), "distro"), vec![2, 4]);
    }

    #[test]
    fn burst_batch_and_catchup_flush_and_transition_metrics_cleanly() {
        let tmp = TempDir::new().expect("tempdir");
        let storage_cfg = test_storage_cfg(tmp.path());
        // commit_batch_size = 5, rebuild_commit_batch_size = 12
        let search_cfg = test_search_cfg(5, 60, 12);

        // Seed 17 rows -> triggers catch-up mode (`17 > 5`): commits 12 mid-scan, then 5 at tail.
        append_torrents(&storage_cfg.metadata_db_path, &storage_cfg.sqlite, 1, 17);
        let writer =
            SearchIndexWriter::open_or_create(&storage_cfg.search_index_dir, &search_cfg, 17)
                .expect("open writer");
        let metrics = Arc::new(SearchIndexMetrics::default());
        let mut task = SearchIndexerTask::new(
            SqliteSourceFactory::new(&storage_cfg.metadata_db_path),
            writer,
            &search_cfg,
            Arc::clone(&metrics),
        );
        let cancel = BackfillCancellation::new();
        let t0 = tokio::time::Instant::now();

        let step1 = task.step_once(t0, &cancel).expect("catchup step");
        assert_eq!(step1.sqlite_max_id, 17);
        assert_eq!(step1.committed_last_id, 17);
        assert_eq!(step1.pending_docs, 0);
        assert_eq!(step1.commits_executed, 2);
        assert!(step1.caught_up);
        assert!(!metrics.snapshot().catching_up);
        assert_eq!(metrics.snapshot().commits_total, 2);
        assert_eq!(metrics.snapshot().docs_indexed_total, 17);
        assert_eq!(task.reader().stats_snapshot().unwrap().docs, 17);

        // Steady-state burst of 5 rows (`== commit_batch_size`) commits immediately without waiting
        // for `commit_interval`.
        append_torrents(&storage_cfg.metadata_db_path, &storage_cfg.sqlite, 18, 5);
        let step2 = task
            .step_once(t0 + Duration::from_secs(1), &cancel)
            .expect("burst step");
        assert_eq!(step2.sqlite_max_id, 22);
        assert_eq!(step2.committed_last_id, 22);
        assert_eq!(step2.pending_docs, 0);
        assert_eq!(step2.commits_executed, 1);
        assert_eq!(task.reader().stats_snapshot().unwrap().docs, 22);
    }

    #[test]
    fn commit_failure_rolls_back_and_retry_indexes_without_duplicates() {
        let tmp = TempDir::new().expect("tempdir");
        let storage_cfg = test_storage_cfg(tmp.path());
        let search_cfg = test_search_cfg(3, 60, 100);

        append_torrents(&storage_cfg.metadata_db_path, &storage_cfg.sqlite, 1, 3);
        let writer =
            SearchIndexWriter::open_or_create(&storage_cfg.search_index_dir, &search_cfg, 3)
                .expect("open writer");
        writer.inject_next_commit_failure();

        let metrics = Arc::new(SearchIndexMetrics::default());
        let mut task = SearchIndexerTask::new(
            SqliteSourceFactory::new(&storage_cfg.metadata_db_path),
            writer,
            &search_cfg,
            Arc::clone(&metrics),
        );
        let cancel = BackfillCancellation::new();
        let t0 = tokio::time::Instant::now();

        let err = task.step_once(t0, &cancel).unwrap_err();
        assert!(matches!(err, SearchError::Io(_)));
        assert_eq!(task.committed_last_id(), 0);
        assert_eq!(task.staged_last_id(), 0);
        assert_eq!(task.pending_docs(), 0);
        assert_eq!(task.reader().stats_snapshot().unwrap().docs, 0);
        assert_eq!(metrics.snapshot().commits_total, 0);

        // Retry commits cleanly with exact doc count (zero duplicates).
        let ok = task
            .step_once(t0 + Duration::from_secs(1), &cancel)
            .expect("retry");
        assert_eq!(ok.committed_last_id, 3);
        assert_eq!(ok.commits_executed, 1);
        assert_eq!(task.reader().stats_snapshot().unwrap().docs, 3);
        assert_eq!(metrics.snapshot().commits_total, 1);
        assert_eq!(metrics.snapshot().docs_indexed_total, 3);
    }

    #[test]
    fn post_commit_reload_failure_does_not_rewind_or_duplicate_documents() {
        let tmp = TempDir::new().expect("tempdir");
        let storage_cfg = test_storage_cfg(tmp.path());
        let search_cfg = test_search_cfg(3, 60, 100);

        append_torrents(&storage_cfg.metadata_db_path, &storage_cfg.sqlite, 1, 3);
        let writer =
            SearchIndexWriter::open_or_create(&storage_cfg.search_index_dir, &search_cfg, 3)
                .expect("open writer");
        writer.inject_next_reload_failure();

        let metrics = Arc::new(SearchIndexMetrics::default());
        let mut task = SearchIndexerTask::new(
            SqliteSourceFactory::new(&storage_cfg.metadata_db_path),
            writer,
            &search_cfg,
            Arc::clone(&metrics),
        );
        let cancel = BackfillCancellation::new();
        let t0 = tokio::time::Instant::now();

        // Commit succeeds on disk, only `reader.reload()` fails -> must NOT rollback or rewind!
        let err = task.step_once(t0, &cancel).unwrap_err();
        assert!(matches!(err, SearchError::Io(_)));
        assert_eq!(task.committed_last_id(), 3);
        assert_eq!(task.staged_last_id(), 3);
        assert_eq!(task.pending_docs(), 0);
        assert_eq!(metrics.snapshot().commits_total, 1);
        assert_eq!(metrics.snapshot().docs_indexed_total, 3);

        // Append 1 more row (ID 4) and advance past commit_interval -> commits only row 4 cleanly.
        append_torrents(&storage_cfg.metadata_db_path, &storage_cfg.sqlite, 4, 1);
        let s1 = task
            .step_once(t0 + Duration::from_secs(1), &cancel)
            .expect("stage row 4");
        assert_eq!(s1.committed_last_id, 3);
        assert_eq!(s1.staged_last_id, 4);
        assert_eq!(s1.pending_docs, 1);

        let s2 = task
            .step_once(t0 + Duration::from_secs(61), &cancel)
            .expect("commit row 4");
        assert_eq!(s2.committed_last_id, 4);
        assert_eq!(s2.commits_executed, 1);
        let snap = task.reader().stats_snapshot().unwrap();
        assert_eq!(snap.last_indexed_id, 4);
        assert_eq!(snap.docs, 4);
        assert_eq!(metrics.snapshot().commits_total, 2);
        assert_eq!(metrics.snapshot().docs_indexed_total, 4);
    }

    #[tokio::test(start_paused = true)]
    async fn async_runner_paused_clock_interval_commit_and_shutdown_commit() {
        let tmp = TempDir::new().expect("tempdir");
        let storage_cfg = test_storage_cfg(tmp.path());
        let search_cfg = test_search_cfg(20, 60, 100);

        append_torrents(&storage_cfg.metadata_db_path, &storage_cfg.sqlite, 1, 3);
        let writer =
            SearchIndexWriter::open_or_create(&storage_cfg.search_index_dir, &search_cfg, 3)
                .expect("open writer");
        let metrics = Arc::new(SearchIndexMetrics::default());
        let (step_tx, mut step_rx) = watch::channel(0_u64);
        let mut task = SearchIndexerTask::new(
            SqliteSourceFactory::new(&storage_cfg.metadata_db_path),
            writer,
            &search_cfg,
            Arc::clone(&metrics),
        );
        task.set_step_observer(step_tx);

        let handle = task.spawn();

        // Wait deterministically for the initial scan step to finish staging IDs 1..=3.
        step_rx.changed().await.expect("initial step");
        assert_eq!(metrics.snapshot().commits_total, 0);

        // Advance mocked Tokio clock across the 60s commit_interval, waiting deterministically on
        // each step's completion signal (zero wall-clock sleep / zero fsync-timing assumptions).
        for _ in 0..35 {
            if metrics.snapshot().commits_total >= 1 {
                break;
            }
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_secs(2)).await;
            step_rx.changed().await.expect("poll step");
        }
        assert!(metrics.snapshot().commits_total >= 1);
        assert_eq!(metrics.snapshot().docs_indexed_total, 3);

        // Append 2 more rows (IDs 4, 5), run one poll cycle deterministically to stage them, then
        // trigger Phase 1 shutdown well before `commit_interval` (60s) elapses -> shutdown
        // commits them with NoMergePolicy.
        append_torrents(&storage_cfg.metadata_db_path, &storage_cfg.sqlite, 4, 2);
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        step_rx.changed().await.expect("post-append step");
        handle.shutdown().await;

        let reader =
            SearchIndexReader::open_existing(&storage_cfg.search_index_dir, &search_cfg, 5)
                .expect("reopen after shutdown");
        let snap = reader.stats_snapshot().unwrap();
        assert_eq!(snap.last_indexed_id, 5);
        assert_eq!(snap.docs, 5);
        assert_eq!(search_ids(&reader, "ubuntu"), vec![1, 3, 5]);
    }

    struct CancellingAfterStepsFactory {
        inner: SqliteSourceFactory,
        cancel_after_chunks: usize,
        max_chunk_limit: usize,
        cancel: BackfillCancellation,
    }

    struct CancellingSource {
        inner: SqliteMetadataReader,
        chunks_seen: AtomicUsize,
        cancel_after_chunks: usize,
        max_chunk_limit: usize,
        cancel: BackfillCancellation,
    }

    impl MetadataChunkSource for CancellingSource {
        fn scan_chunk(
            &self,
            after_id: Option<TorrentId>,
            limit: NonZeroUsize,
        ) -> Result<Vec<RawScannedRow>, StoreError> {
            let chunk_no = self.chunks_seen.fetch_add(1, Ordering::Relaxed) + 1;
            if chunk_no > self.cancel_after_chunks {
                self.cancel.cancel();
                return Ok(Vec::new());
            }
            let capped = NonZeroUsize::new(limit.get().min(self.max_chunk_limit)).unwrap();
            self.inner.scan_chunk(after_id, capped)
        }
    }

    impl SearchIndexSource for CancellingSource {
        fn max_id(&self) -> Result<u64, StoreError> {
            self.inner.max_id()
        }
    }

    impl MetadataSourceFactory for CancellingAfterStepsFactory {
        type Source = CancellingSource;

        fn open_source(&self) -> Result<Self::Source, StoreError> {
            Ok(CancellingSource {
                inner: self.inner.open_source()?,
                chunks_seen: AtomicUsize::new(0),
                cancel_after_chunks: self.cancel_after_chunks,
                max_chunk_limit: self.max_chunk_limit,
                cancel: self.cancel.clone(),
            })
        }
    }

    #[test]
    fn rebuild_search_index_fresh_cancel_and_resume_parity() {
        let tmp = TempDir::new().expect("tempdir");
        let storage_cfg = test_storage_cfg(tmp.path());
        let search_cfg = test_search_cfg(10, 60, 10);
        let cancel = BackfillCancellation::new();

        // 1. Empty SQLite DB -> Fresh rebuild produces valid empty index at watermark 0.
        SqliteMetadataStore::open(&storage_cfg.metadata_db_path, &storage_cfg.sqlite)
            .expect("init empty sqlite");
        let empty_stats =
            rebuild_search_index(&storage_cfg, &search_cfg, RebuildSearchMode::Fresh, &cancel)
                .expect("empty fresh rebuild");
        assert_eq!(
            empty_stats,
            RebuildSearchStats {
                scanned_rows: 0,
                committed_batches: 0,
                last_indexed_id: 0,
                cancelled: false,
            }
        );
        let empty_reader =
            SearchIndexReader::open_existing(&storage_cfg.search_index_dir, &search_cfg, 0)
                .expect("open empty");
        assert_eq!(empty_reader.stats_snapshot().unwrap().docs, 0);
        drop(empty_reader);

        // 2. Populated SQLite DB (25 rows, batch size 10) -> Fresh rebuild indexes all 25 rows.
        append_torrents(&storage_cfg.metadata_db_path, &storage_cfg.sqlite, 1, 25);
        let full_stats =
            rebuild_search_index(&storage_cfg, &search_cfg, RebuildSearchMode::Fresh, &cancel)
                .expect("full fresh rebuild");
        assert_eq!(full_stats.scanned_rows, 25);
        assert_eq!(full_stats.committed_batches, 3);
        assert_eq!(full_stats.last_indexed_id, 25);
        assert!(!full_stats.cancelled);

        // 3. Deterministic mid-rebuild cancellation with `0 < pending_docs < batch_size`:
        // `rebuild_commit_batch_size = 10`, source caps each chunk to 4 rows, cancelling after
        // chunk 2 (`pending_docs == 8` uncommitted before `finalize_rebuild` flushes it under
        // `NoMergePolicy`).
        let resume_cfg = test_search_cfg(10, 60, 10);
        let mid_cancel = BackfillCancellation::new();
        let cancelling_factory = CancellingAfterStepsFactory {
            inner: SqliteSourceFactory::new(&storage_cfg.metadata_db_path),
            cancel_after_chunks: 2,
            max_chunk_limit: 4,
            cancel: mid_cancel.clone(),
        };
        let partial_stats = rebuild_search_index_with_factory(
            &storage_cfg,
            &resume_cfg,
            RebuildSearchMode::Fresh,
            &mid_cancel,
            &cancelling_factory,
        )
        .expect("partial cancelled rebuild");
        assert!(partial_stats.cancelled);
        assert_eq!(partial_stats.scanned_rows, 8);
        assert_eq!(partial_stats.committed_batches, 1);
        assert_eq!(partial_stats.last_indexed_id, 8);

        // Resume against real SQLite picks up from ID 8 -> indexes only remaining 17 rows (10 + 7).
        let uncancelled = BackfillCancellation::new();
        let resumed_stats = rebuild_search_index(
            &storage_cfg,
            &resume_cfg,
            RebuildSearchMode::Resume,
            &uncancelled,
        )
        .expect("resume rebuild");
        assert!(!resumed_stats.cancelled);
        assert_eq!(resumed_stats.scanned_rows, 17);
        assert_eq!(resumed_stats.committed_batches, 2);
        assert_eq!(resumed_stats.last_indexed_id, 25);

        let reader =
            SearchIndexReader::open_existing(&storage_cfg.search_index_dir, &resume_cfg, 25)
                .expect("open resumed");
        let snap = reader.stats_snapshot().unwrap();
        assert_eq!(snap.last_indexed_id, 25);
        assert_eq!(snap.docs, 25);
        assert_eq!(search_ids(&reader, "ubuntu").len(), 13);
        assert_eq!(search_ids(&reader, "debian").len(), 12);

        // Re-running Resume when already caught up is a no-op with 0 duplicates.
        let noop_stats = rebuild_search_index(
            &storage_cfg,
            &resume_cfg,
            RebuildSearchMode::Resume,
            &uncancelled,
        )
        .expect("noop resume");
        assert_eq!(noop_stats.scanned_rows, 0);
        assert_eq!(noop_stats.committed_batches, 0);
        assert_eq!(noop_stats.last_indexed_id, 25);
        assert!(!noop_stats.cancelled);
    }

    #[test]
    fn rebuild_resume_rejects_missing_mismatch_ahead_and_locked_without_wiping() {
        let tmp = TempDir::new().expect("tempdir");
        let storage_cfg = test_storage_cfg(tmp.path());
        let search_cfg = test_search_cfg(10, 60, 100);
        let cancel = BackfillCancellation::new();

        append_torrents(&storage_cfg.metadata_db_path, &storage_cfg.sqlite, 1, 5);

        // Missing dir -> Resume fails fast with IndexMissing.
        let err = rebuild_search_index(
            &storage_cfg,
            &search_cfg,
            RebuildSearchMode::Resume,
            &cancel,
        )
        .unwrap_err();
        assert!(matches!(err, SearchError::IndexMissing(_)));

        // Build valid index for IDs 1..=5.
        rebuild_search_index(&storage_cfg, &search_cfg, RebuildSearchMode::Fresh, &cancel)
            .expect("fresh build");

        // Incompatible config -> Resume fails fast AND preserves existing index!
        let mut drifted_cfg = search_cfg.clone();
        drifted_cfg.max_indexed_name_tokens = NonZeroUsize::new(64).unwrap();
        let err = rebuild_search_index(
            &storage_cfg,
            &drifted_cfg,
            RebuildSearchMode::Resume,
            &cancel,
        )
        .unwrap_err();
        assert!(matches!(err, SearchError::IndexIncompatibleConfig { .. }));
        assert!(storage_cfg.search_index_dir.join("meta.json").is_file());

        // Locked by live writer -> both Fresh and Resume fail fast with IndexLocked.
        let live_writer =
            SearchIndexWriter::open_or_create(&storage_cfg.search_index_dir, &search_cfg, 5)
                .expect("open live writer");
        assert!(matches!(
            rebuild_search_index(&storage_cfg, &search_cfg, RebuildSearchMode::Fresh, &cancel),
            Err(SearchError::IndexLocked(_))
        ));
        assert!(matches!(
            rebuild_search_index(
                &storage_cfg,
                &search_cfg,
                RebuildSearchMode::Resume,
                &cancel
            ),
            Err(SearchError::IndexLocked(_))
        ));
        live_writer.wait_merging_threads().expect("close writer");
    }

    struct BadScanSource {
        max: u64,
        rows: Vec<RawScannedRow>,
    }

    impl MetadataChunkSource for BadScanSource {
        fn scan_chunk(
            &self,
            _after_id: Option<TorrentId>,
            _limit: NonZeroUsize,
        ) -> Result<Vec<RawScannedRow>, StoreError> {
            Ok(self.rows.clone())
        }
    }

    impl SearchIndexSource for BadScanSource {
        fn max_id(&self) -> Result<u64, StoreError> {
            Ok(self.max)
        }
    }

    struct BadScanFactory {
        max: u64,
        rows: Vec<RawScannedRow>,
    }

    impl MetadataSourceFactory for BadScanFactory {
        type Source = BadScanSource;

        fn open_source(&self) -> Result<Self::Source, StoreError> {
            Ok(BadScanSource {
                max: self.max,
                rows: self.rows.clone(),
            })
        }
    }

    #[test]
    fn step_once_rejects_non_monotonic_rows_and_index_ahead_of_metadata() {
        let tmp = TempDir::new().expect("tempdir");
        let storage_cfg = test_storage_cfg(tmp.path());
        let search_cfg = test_search_cfg(10, 60, 100);
        let cancel = BackfillCancellation::new();
        let t0 = tokio::time::Instant::now();

        let dup_row = RawScannedRow {
            id: TorrentId::try_from_u64(2).unwrap(),
            info_hash: InfoHash::V1(InfoHashV1::new([1_u8; 20])),
            name: "dup".to_owned(),
            total_size: 100,
            file_count: 1,
            source: None,
            flags: TorrentFlags::default(),
            discovered_at: 1_700_000_000,
            files_zstd: None,
        };
        let writer =
            SearchIndexWriter::open_or_create(&storage_cfg.search_index_dir, &search_cfg, 0)
                .expect("open writer");
        let metrics = Arc::new(SearchIndexMetrics::default());
        let mut task = SearchIndexerTask::new(
            BadScanFactory {
                max: 5,
                rows: vec![dup_row.clone(), dup_row],
            },
            writer,
            &search_cfg,
            metrics,
        );
        let err = task.step_once(t0, &cancel).unwrap_err();
        assert!(matches!(err, SearchError::NonMonotonicScan { .. }));
        assert_eq!(task.pending_docs(), 0);
        assert_eq!(task.staged_last_id(), 0);
        drop(task);

        // Index ahead of metadata check inside step_once.
        let dir2 = tmp.path().join("ahead_step");
        let mut writer2 = SearchIndexWriter::open_or_create(&dir2, &search_cfg, 0).unwrap();
        writer2.commit_with_watermark(5).unwrap();
        let mut ahead_task = SearchIndexerTask::new(
            BadScanFactory {
                max: 2,
                rows: Vec::new(),
            },
            writer2,
            &search_cfg,
            Arc::new(SearchIndexMetrics::default()),
        );
        let err = ahead_task.step_once(t0, &cancel).unwrap_err();
        assert!(matches!(
            err,
            SearchError::IndexAheadOfMetadata {
                index_last_id: 5,
                sqlite_max_id: 2,
                ..
            }
        ));
    }
}
