//! Narrow source/sink seams, durability-checked `LiveImportSink`, `DryRunSink`,
//! commit-safe `run_import` orchestrator, and structured `ImportReport` formatting.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use bt_protocol::infohash::InfoHashV1;
use bt_store::{
    DeferredBulkStore, NewTorrentRecord, PersistBatchOutcome, StoreError, TorrentStore,
};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::cli::ReportFormat;
use crate::error::ImportError;
use crate::partitioned::AccumulatedBitmagnetBundle;
use crate::transform::{
    RawBitmagnetBundle, SkipReason, TransformOptions, TransformOutcome, transform_accumulated,
    transform_bundle,
};

const PROGRESS_LOG_INTERVAL: Duration = Duration::from_secs(10);

mod info_hash_hex {
    use bt_protocol::infohash::InfoHashV1;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(hash: &InfoHashV1, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(hash)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<InfoHashV1, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        raw.parse::<InfoHashV1>().map_err(serde::de::Error::custom)
    }
}

/// Safe, committed progress cursor emitted by the importer for deterministic resuming.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportCursor {
    /// Next 0-based PostgreSQL heap page to resume a `ctid` scan from.
    CtidPage(u32),
    /// Last committed 20-byte v1 info-hash to resume a `keyset` scan strictly after.
    InfoHash(#[serde(with = "info_hash_hex")] InfoHashV1),
}

impl ImportCursor {
    /// Formats this cursor as the exact CLI resume flag (`--resume-from-page N` or
    /// `--resume-from-hash <40-hex>`).
    #[must_use]
    pub fn resume_flag(&self) -> String {
        self.to_string()
    }
}

impl fmt::Display for ImportCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CtidPage(page) => write!(f, "--resume-from-page {page}"),
            Self::InfoHash(hash) => write!(f, "--resume-from-hash {hash}"),
        }
    }
}

/// Homogeneous payload carried by a [`SourceBatch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceBatchItems {
    /// Hydrated raw bundles from `ctid` or `keyset` scans.
    Raw(Vec<RawBitmagnetBundle>),
    /// Pre-accumulated bundles from `copy-partitioned` bucket merges.
    Accumulated(Vec<AccumulatedBitmagnetBundle>),
}

/// A bounded batch of hydrated or pre-accumulated source rows yielded by a [`BitmagnetSource`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceBatch {
    /// Bitmagnet torrent bundles in this batch (may be empty for `VACUUM`ed page ranges).
    pub items: SourceBatchItems,
    /// Present ONLY when this batch ends at a clean cursor boundary; intermediate sub-batches
    /// leave this as `None` so resuming never skips uncommitted slices.
    pub committed_boundary: Option<ImportCursor>,
}

impl SourceBatch {
    /// Constructs a [`SourceBatch`] from hydrated [`RawBitmagnetBundle`] rows.
    #[must_use]
    pub const fn raw(
        items: Vec<RawBitmagnetBundle>,
        committed_boundary: Option<ImportCursor>,
    ) -> Self {
        Self {
            items: SourceBatchItems::Raw(items),
            committed_boundary,
        }
    }

    /// Constructs a [`SourceBatch`] from pre-accumulated [`AccumulatedBitmagnetBundle`] rows.
    #[must_use]
    pub const fn accumulated(
        items: Vec<AccumulatedBitmagnetBundle>,
        committed_boundary: Option<ImportCursor>,
    ) -> Self {
        Self {
            items: SourceBatchItems::Accumulated(items),
            committed_boundary,
        }
    }
}

/// Narrow async stream abstraction over a bitmagnet source (PostgreSQL or in-memory fake).
pub trait BitmagnetSource: Send {
    /// Fetches the next [`SourceBatch`], returning `Ok(None)` cleanly at end-of-stream.
    fn next_batch(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<SourceBatch>, ImportError>> + Send + '_>>;
}

/// Narrow async sink abstraction over a destination store (`LiveImportSink` or `DryRunSink`).
pub trait ImportSink: Send {
    /// Persists a batch of validated [`NewTorrentRecord`]s atomically.
    fn persist_batch(
        &mut self,
        records: Vec<NewTorrentRecord>,
    ) -> Pin<Box<dyn Future<Output = Result<PersistBatchOutcome, ImportError>> + Send + '_>>;

    /// Flushes buffered state, checkpoints WAL, and syncs durable storage on shutdown/completion.
    fn finalize(&mut self) -> Pin<Box<dyn Future<Output = Result<(), ImportError>> + Send + '_>>;
}

/// Live persistence sink backed by a real [`TorrentStore`] on `tokio::task::spawn_blocking`.
#[derive(Debug, Clone)]
pub struct LiveImportSink {
    store: Arc<TorrentStore>,
}

impl LiveImportSink {
    /// Wraps an opened [`TorrentStore`] for bounded-blocking batch persistence.
    #[must_use]
    pub const fn new(store: Arc<TorrentStore>) -> Self {
        Self { store }
    }
}

impl ImportSink for LiveImportSink {
    fn persist_batch(
        &mut self,
        records: Vec<NewTorrentRecord>,
    ) -> Pin<Box<dyn Future<Output = Result<PersistBatchOutcome, ImportError>> + Send + '_>> {
        Box::pin(async move {
            if records.is_empty() {
                return Ok(PersistBatchOutcome {
                    inserted: Vec::new(),
                    skipped_duplicates: 0,
                });
            }
            let store = Arc::clone(&self.store);
            tokio::task::spawn_blocking(move || store.persist_batch(&records))
                .await?
                .map_err(ImportError::from)
        })
    }

    fn finalize(&mut self) -> Pin<Box<dyn Future<Output = Result<(), ImportError>> + Send + '_>> {
        Box::pin(async move {
            let store = Arc::clone(&self.store);
            tokio::task::spawn_blocking(move || finalize_store(&store)).await?
        })
    }
}

fn finalize_store(store: &TorrentStore) -> Result<(), ImportError> {
    let mut first_err: Option<StoreError> = None;

    if let Err(err) = store.flush_stats() {
        tracing::warn!(error = %err, "flush_stats failed during importer finalize");
        first_err = Some(err);
    }
    if let Err(err) = store.wal_checkpoint_passive() {
        tracing::warn!(error = %err, "wal_checkpoint_passive failed during importer finalize");
        if first_err.is_none() {
            first_err = Some(err);
        }
    }
    if let Err(err) = store.sync() {
        tracing::warn!(error = %err, "sync failed during importer finalize");
        if first_err.is_none() {
            first_err = Some(err);
        }
    }

    match first_err {
        Some(err) => Err(ImportError::Store(err)),
        None => Ok(()),
    }
}

#[derive(Debug)]
enum DeferredSinkState {
    Active(Box<DeferredBulkStore>),
    Finalized,
    Poisoned,
}

/// Single-owner deferred persistence sink backed by [`DeferredBulkStore`] via by-value
/// `tokio::task::spawn_blocking` handoff (zero `Arc`, zero `Mutex`).
#[derive(Debug)]
pub struct DeferredImportSink {
    state: DeferredSinkState,
}

impl DeferredImportSink {
    /// Wraps an opened [`DeferredBulkStore`] for deferred Fjall bulk ingestion.
    #[must_use]
    pub fn new(store: DeferredBulkStore) -> Self {
        Self {
            state: DeferredSinkState::Active(Box::new(store)),
        }
    }
}

impl ImportSink for DeferredImportSink {
    fn persist_batch(
        &mut self,
        records: Vec<NewTorrentRecord>,
    ) -> Pin<Box<dyn Future<Output = Result<PersistBatchOutcome, ImportError>> + Send + '_>> {
        Box::pin(async move {
            let prev = std::mem::replace(&mut self.state, DeferredSinkState::Poisoned);
            match prev {
                DeferredSinkState::Finalized => {
                    self.state = DeferredSinkState::Finalized;
                    Err(ImportError::Usage(
                        "DeferredImportSink::persist_batch called after finalize".to_owned(),
                    ))
                }
                DeferredSinkState::Poisoned => Err(ImportError::Usage(
                    "DeferredImportSink is poisoned after blocking task failure".to_owned(),
                )),
                DeferredSinkState::Active(mut store) => {
                    if records.is_empty() {
                        self.state = DeferredSinkState::Active(store);
                        return Ok(PersistBatchOutcome {
                            inserted: Vec::new(),
                            skipped_duplicates: 0,
                        });
                    }
                    let join_res = tokio::task::spawn_blocking(move || {
                        let res = store.persist_batch(&records);
                        (store, res)
                    })
                    .await;
                    match join_res {
                        Ok((store, res)) => {
                            self.state = DeferredSinkState::Active(store);
                            res.map_err(ImportError::from)
                        }
                        Err(join_err) => {
                            self.state = DeferredSinkState::Poisoned;
                            Err(ImportError::TaskJoin(join_err))
                        }
                    }
                }
            }
        })
    }

    fn finalize(&mut self) -> Pin<Box<dyn Future<Output = Result<(), ImportError>> + Send + '_>> {
        Box::pin(async move {
            let prev = std::mem::replace(&mut self.state, DeferredSinkState::Poisoned);
            match prev {
                DeferredSinkState::Finalized => {
                    self.state = DeferredSinkState::Finalized;
                    Ok(())
                }
                DeferredSinkState::Poisoned => Err(ImportError::Usage(
                    "DeferredImportSink::finalize called in poisoned state".to_owned(),
                )),
                DeferredSinkState::Active(store) => {
                    let report = tokio::task::spawn_blocking(move || store.finalize()).await??;
                    self.state = DeferredSinkState::Finalized;
                    tracing::info!(
                        pre_gap_replayed_rows = report.pre_gap_replayed_rows,
                        spool_replayed_rows = report.spool_replayed_rows,
                        tail_replayed_rows = report.tail_replayed_rows,
                        sqlite_max_id = report.sqlite_max_id,
                        derived_last_indexed_id = report.derived_last_indexed_id,
                        "finalized DeferredBulkStore"
                    );
                    Ok(())
                }
            }
        })
    }
}

/// No-op sink for `--dry-run` imports that avoids opening or touching `TorrentStore`.
#[derive(Debug, Default, Clone, Copy)]
pub struct DryRunSink;

impl ImportSink for DryRunSink {
    fn persist_batch(
        &mut self,
        _records: Vec<NewTorrentRecord>,
    ) -> Pin<Box<dyn Future<Output = Result<PersistBatchOutcome, ImportError>> + Send + '_>> {
        Box::pin(async move {
            Ok(PersistBatchOutcome {
                inserted: Vec::new(),
                skipped_duplicates: 0,
            })
        })
    }

    fn finalize(&mut self) -> Pin<Box<dyn Future<Output = Result<(), ImportError>> + Send + '_>> {
        Box::pin(async move { Ok(()) })
    }
}

/// Structured summary produced by [`run_import`] (and attached to [`ImportRunError`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportReport {
    /// Whether `--dry-run` mode was active (no `TorrentStore` opened or mutated).
    pub dry_run: bool,
    /// Whether the import stopped early due to `SIGINT`/`SIGTERM` interruption.
    pub interrupted: bool,
    /// Total source rows inspected from `torrents` (capped by `--limit`).
    pub scanned_rows: u64,
    /// Total source rows that passed validation and admission filters.
    pub accepted_rows: u64,
    /// Total rows newly inserted into `TorrentStore` (`0` in `--dry-run`).
    pub inserted_rows: u64,
    /// Total accepted rows skipped by `TorrentStore` deduplication (`0` in `--dry-run`).
    pub deduped_rows: u64,
    /// Per-reason skip counts in deterministic order.
    pub skipped: BTreeMap<SkipReason, u64>,
    /// Safe resume cursor pointing strictly past all committed batches (if any boundary committed).
    pub resume_cursor: Option<ImportCursor>,
    /// Total monotonic wall time spent in [`run_import`], in milliseconds.
    pub elapsed_ms: u64,
}

impl ImportReport {
    #[must_use]
    fn new(dry_run: bool) -> Self {
        Self {
            dry_run,
            interrupted: false,
            scanned_rows: 0,
            accepted_rows: 0,
            inserted_rows: 0,
            deduped_rows: 0,
            skipped: BTreeMap::new(),
            resume_cursor: None,
            elapsed_ms: 0,
        }
    }

    fn record_skip(&mut self, reason: SkipReason) {
        let count = self.skipped.entry(reason).or_insert(0);
        *count = count.saturating_add(1);
    }

    /// Total rows skipped across all [`SkipReason`] categories.
    #[must_use]
    pub fn total_skipped(&self) -> u64 {
        self.skipped.values().copied().sum()
    }
}

/// Failure returned by [`run_import`] carrying both the primary error and the safe partial report.
#[derive(Debug)]
pub struct ImportRunError {
    /// Primary source, sink, or finalization error.
    pub error: ImportError,
    /// Partial counts and last **committed** safe `resume_cursor` before the failure.
    pub partial_report: ImportReport,
}

impl fmt::Display for ImportRunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.error)
    }
}

impl std::error::Error for ImportRunError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// Options controlling [`run_import`] batching, limits, dry-run mode, and row transformation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImportRunOptions {
    /// Target persistence batch size passed to [`ImportSink::persist_batch`].
    pub batch_size: NonZeroUsize,
    /// Optional cap on total **scanned source rows**.
    pub limit: Option<NonZeroUsize>,
    /// Whether this run is a `--dry-run` (reflected in [`ImportReport::dry_run`]).
    pub dry_run: bool,
    /// Transformation and admission policy options.
    pub transform: TransformOptions,
}

fn elapsed_ms_u64(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    if shutdown_rx.wait_for(|&stopped| stopped).await.is_err() {
        // Sender dropped while `false`; never synthesize a spurious shutdown signal.
        std::future::pending::<()>().await;
    }
}

async fn flush_pending_records(
    pending: &mut Vec<NewTorrentRecord>,
    batch_size: usize,
    sink: &mut dyn ImportSink,
    report: &mut ImportReport,
) -> Result<(), ImportError> {
    while !pending.is_empty() {
        let take = pending.len().min(batch_size);
        let chunk: Vec<NewTorrentRecord> = pending.drain(..take).collect();
        let outcome = sink.persist_batch(chunk).await?;
        let inserted = u64::try_from(outcome.inserted.len()).unwrap_or(u64::MAX);
        let deduped = u64::try_from(outcome.skipped_duplicates).unwrap_or(u64::MAX);
        report.inserted_rows = report.inserted_rows.saturating_add(inserted);
        report.deduped_rows = report.deduped_rows.saturating_add(deduped);
    }
    Ok(())
}

async fn best_effort_finalize_on_error(sink: &mut dyn ImportSink, primary_err: &ImportError) {
    if let Err(fin_err) = sink.finalize().await {
        tracing::warn!(
            primary_error = %primary_err,
            finalize_error = %fin_err,
            "sink finalize failed after primary import error; preserving primary error"
        );
    }
}

fn limit_reached(report: &ImportReport, limit: Option<NonZeroUsize>) -> bool {
    limit.is_some_and(|lim| {
        let cap = u64::try_from(lim.get()).unwrap_or(u64::MAX);
        report.scanned_rows >= cap
    })
}

struct BatchProcessOutcome {
    truncated_by_limit: bool,
    interrupted_mid_batch: bool,
}

enum SourceBatchIter {
    Raw(std::vec::IntoIter<RawBitmagnetBundle>),
    Accumulated(std::vec::IntoIter<AccumulatedBitmagnetBundle>),
}

impl SourceBatchIter {
    fn from_items(items: SourceBatchItems) -> Self {
        match items {
            SourceBatchItems::Raw(v) => Self::Raw(v.into_iter()),
            SourceBatchItems::Accumulated(v) => Self::Accumulated(v.into_iter()),
        }
    }

    fn next_outcome(&mut self, opts: &TransformOptions) -> Option<TransformOutcome> {
        match self {
            Self::Raw(iter) => iter.next().map(|bundle| transform_bundle(&bundle, opts)),
            Self::Accumulated(iter) => iter.next().map(|bundle| {
                transform_accumulated(
                    &bundle.torrent,
                    bundle.collected_files,
                    bundle.source_acc,
                    opts,
                )
            }),
        }
    }
}

async fn process_batch_items(
    items: SourceBatchItems,
    opts: &ImportRunOptions,
    pending_records: &mut Vec<NewTorrentRecord>,
    sink: &mut dyn ImportSink,
    report: &mut ImportReport,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<BatchProcessOutcome, ImportError> {
    let batch_size = opts.batch_size.get();
    let mut iter = SourceBatchIter::from_items(items);
    while let Some(outcome) = iter.next_outcome(&opts.transform) {
        if *shutdown_rx.borrow() {
            report.interrupted = true;
            return Ok(BatchProcessOutcome {
                truncated_by_limit: false,
                interrupted_mid_batch: true,
            });
        }
        if limit_reached(report, opts.limit) {
            return Ok(BatchProcessOutcome {
                truncated_by_limit: true,
                interrupted_mid_batch: false,
            });
        }

        report.scanned_rows = report.scanned_rows.saturating_add(1);
        match outcome {
            TransformOutcome::Accept(record) => {
                report.accepted_rows = report.accepted_rows.saturating_add(1);
                pending_records.push(record);
            }
            TransformOutcome::Skip(reason) => {
                report.record_skip(reason);
            }
        }

        if pending_records.len() >= batch_size {
            flush_pending_records(pending_records, batch_size, sink, report).await?;
        }
    }

    Ok(BatchProcessOutcome {
        truncated_by_limit: false,
        interrupted_mid_batch: false,
    })
}

fn finish_with_error(
    error: ImportError,
    mut report: ImportReport,
    start: Instant,
) -> ImportRunError {
    report.elapsed_ms = elapsed_ms_u64(start);
    ImportRunError {
        error,
        partial_report: report,
    }
}

async fn flush_or_fail(
    pending: &mut Vec<NewTorrentRecord>,
    batch_size: usize,
    sink: &mut dyn ImportSink,
    report: &mut ImportReport,
) -> Result<(), ImportError> {
    if let Err(sink_err) = flush_pending_records(pending, batch_size, sink, report).await {
        best_effort_finalize_on_error(sink, &sink_err).await;
        return Err(sink_err);
    }
    Ok(())
}

fn maybe_log_progress(last_progress: &mut Instant, report: &ImportReport) {
    if last_progress.elapsed() >= PROGRESS_LOG_INTERVAL {
        tracing::info!(
            scanned_rows = report.scanned_rows,
            accepted_rows = report.accepted_rows,
            inserted_rows = report.inserted_rows,
            deduped_rows = report.deduped_rows,
            skipped_rows = report.total_skipped(),
            resume_cursor = ?report.resume_cursor.map(|c| c.resume_flag()),
            "bitmagnet import progress"
        );
        *last_progress = Instant::now();
    }
}

/// Streams batches from `source`, transforms rows with [`transform_bundle`], persists in bounded
/// batches via `sink`, and maintains commit-safe resume cursors under `--limit`, errors, and
/// `SIGINT`/`SIGTERM` cancellation.
///
/// # Errors
///
/// Returns [`ImportRunError`] containing the primary [`ImportError`] and the [`ImportReport`]
/// carrying the last **committed** safe `resume_cursor` so resuming is always idempotent.
#[allow(clippy::result_large_err)]
pub async fn run_import(
    source: &mut dyn BitmagnetSource,
    sink: &mut dyn ImportSink,
    opts: ImportRunOptions,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<ImportReport, ImportRunError> {
    let start = Instant::now();
    let mut last_progress = start;
    let batch_size = opts.batch_size.get();
    let mut pending_records: Vec<NewTorrentRecord> = Vec::with_capacity(batch_size.min(4096));
    let mut report = ImportReport::new(opts.dry_run);

    loop {
        if limit_reached(&report, opts.limit) {
            break;
        }
        if *shutdown_rx.borrow() {
            report.interrupted = true;
            break;
        }

        let batch_opt = tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown_rx) => {
                report.interrupted = true;
                break;
            }
            res = source.next_batch() => match res {
                Ok(opt) => opt,
                Err(src_err) => {
                    if let Err(flush_err) = flush_pending_records(
                        &mut pending_records,
                        batch_size,
                        sink,
                        &mut report,
                    )
                    .await
                    {
                        tracing::warn!(
                            source_error = %src_err,
                            flush_error = %flush_err,
                            "flushing pending records failed after source error; preserving source error"
                        );
                    }
                    best_effort_finalize_on_error(sink, &src_err).await;
                    return Err(finish_with_error(src_err, report, start));
                }
            }
        };

        let Some(batch) = batch_opt else {
            break;
        };

        let outcome = match process_batch_items(
            batch.items,
            &opts,
            &mut pending_records,
            sink,
            &mut report,
            shutdown_rx,
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(sink_err) => {
                best_effort_finalize_on_error(sink, &sink_err).await;
                return Err(finish_with_error(sink_err, report, start));
            }
        };

        if outcome.truncated_by_limit || outcome.interrupted_mid_batch {
            if let Err(err) =
                flush_or_fail(&mut pending_records, batch_size, sink, &mut report).await
            {
                return Err(finish_with_error(err, report, start));
            }
            break;
        }

        if let Some(next_cursor) = batch.committed_boundary {
            if let Err(err) =
                flush_or_fail(&mut pending_records, batch_size, sink, &mut report).await
            {
                return Err(finish_with_error(err, report, start));
            }
            report.resume_cursor = Some(next_cursor);
        }

        maybe_log_progress(&mut last_progress, &report);
    }

    if let Err(err) = flush_or_fail(&mut pending_records, batch_size, sink, &mut report).await {
        return Err(finish_with_error(err, report, start));
    }

    if let Err(fin_err) = sink.finalize().await {
        return Err(finish_with_error(fin_err, report, start));
    }

    report.elapsed_ms = elapsed_ms_u64(start);
    Ok(report)
}

fn map_write_io_err(err: io::Error) -> ImportError {
    if err.kind() == io::ErrorKind::BrokenPipe {
        ImportError::BrokenPipe
    } else {
        ImportError::Io(err)
    }
}

/// Writes an [`ImportReport`] in `text` or `json` format to an injectable writer, mapping
/// `BrokenPipe` cleanly to [`ImportError::BrokenPipe`].
///
/// # Errors
///
/// Returns [`ImportError::BrokenPipe`] if the downstream reader closed stdout,
/// [`ImportError::SerializeJson`] on JSON serialization failure, or [`ImportError::Io`] on
/// other write errors.
pub fn write_report(
    report: &ImportReport,
    format: ReportFormat,
    out: &mut impl Write,
) -> Result<(), ImportError> {
    match format {
        ReportFormat::Json => {
            let json = serde_json::to_string_pretty(report)?;
            writeln!(out, "{json}").map_err(map_write_io_err)?;
        }
        ReportFormat::Text => {
            let status = match (report.dry_run, report.interrupted) {
                (true, true) => "dry-run interrupted",
                (false, true) => "interrupted",
                (true, false) => "dry-run complete",
                (false, false) => "complete",
            };
            writeln!(out, "Import {status}").map_err(map_write_io_err)?;
            writeln!(out, "  scanned_rows:  {}", report.scanned_rows).map_err(map_write_io_err)?;
            writeln!(out, "  accepted_rows: {}", report.accepted_rows).map_err(map_write_io_err)?;
            writeln!(out, "  inserted_rows: {}", report.inserted_rows).map_err(map_write_io_err)?;
            writeln!(out, "  deduped_rows:  {}", report.deduped_rows).map_err(map_write_io_err)?;
            writeln!(out, "  skipped_rows:  {}", report.total_skipped())
                .map_err(map_write_io_err)?;
            for (reason, count) in &report.skipped {
                writeln!(out, "    {reason:?}: {count}").map_err(map_write_io_err)?;
            }
            if let Some(cursor) = report.resume_cursor {
                writeln!(out, "  resume_cursor: {}", cursor.resume_flag())
                    .map_err(map_write_io_err)?;
            }
            writeln!(out, "  elapsed_ms:    {}", report.elapsed_ms).map_err(map_write_io_err)?;
        }
    }
    out.flush().map_err(map_write_io_err)?;
    Ok(())
}

/// Computes the deterministic process [`ExitCode`] after writing `report`:
/// - interrupted + `Ok(())` or `BrokenPipe` -> `130`
/// - complete + `Ok(())` or `BrokenPipe` -> `0`
/// - any non-`BrokenPipe` write error -> `1` (or `err.exit_code()`).
#[must_use = "returns the mapped process exit code"]
pub fn report_exit_code(report: &ImportReport, write_res: Result<(), ImportError>) -> ExitCode {
    match write_res {
        Ok(()) | Err(ImportError::BrokenPipe) => {
            if report.interrupted {
                ExitCode::from(130)
            } else {
                ExitCode::SUCCESS
            }
        }
        Err(err) => err.exit_code(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use bt_config::{StorageConfigResolved, load_from_str};
    use bt_protocol::infohash::InfoHash;
    use tempfile::TempDir;

    use super::*;
    use crate::transform::{
        BitmagnetFilesStatus, RawBitmagnetFile, RawBitmagnetSource, RawBitmagnetTorrent,
    };

    fn storage_cfg_in(dir: &TempDir) -> StorageConfigResolved {
        let raw = format!("storage {{ data_dir: {:?} }}", dir.path());
        load_from_str(&raw).expect("valid config").config.storage
    }

    fn run_opts(batch_size: usize, limit: Option<usize>, dry_run: bool) -> ImportRunOptions {
        ImportRunOptions {
            batch_size: NonZeroUsize::new(batch_size).expect("non-zero"),
            limit: limit.map(|n| NonZeroUsize::new(n).expect("non-zero")),
            dry_run,
            transform: TransformOptions::default(),
        }
    }

    fn single_bundle(byte: u8, name: &str) -> RawBitmagnetBundle {
        RawBitmagnetBundle {
            torrent: RawBitmagnetTorrent {
                info_hash: vec![byte; 20],
                name: name.to_owned(),
                size: 4096,
                private: false,
                files_status: BitmagnetFilesStatus::Single,
                files_count: None,
                created_at_unix: 1_700_000_000,
            },
            files: Vec::new(),
            sources: vec![RawBitmagnetSource {
                seeders: Some(7),
                leechers: Some(3),
                published_at_unix: Some(1_699_000_000),
                created_at_unix: 1_700_000_000,
            }],
        }
    }

    fn multi_bundle(byte: u8, name: &str) -> RawBitmagnetBundle {
        RawBitmagnetBundle {
            torrent: RawBitmagnetTorrent {
                info_hash: vec![byte; 20],
                name: name.to_owned(),
                size: 0,
                private: false,
                files_status: BitmagnetFilesStatus::Multi,
                files_count: Some(2),
                created_at_unix: 1_700_000_000,
            },
            files: vec![
                RawBitmagnetFile {
                    path: "dir/a.bin".to_owned(),
                    size: 1_000,
                },
                RawBitmagnetFile {
                    path: ".pad/0".to_owned(),
                    size: 200,
                },
            ],
            sources: Vec::new(),
        }
    }

    fn no_info_bundle(byte: u8) -> RawBitmagnetBundle {
        RawBitmagnetBundle {
            torrent: RawBitmagnetTorrent {
                info_hash: vec![byte; 20],
                name: "NoInfoItem".to_owned(),
                size: 0,
                private: false,
                files_status: BitmagnetFilesStatus::NoInfo,
                files_count: None,
                created_at_unix: 1_700_000_000,
            },
            files: Vec::new(),
            sources: Vec::new(),
        }
    }

    enum FakeStep {
        Batch(Result<Option<SourceBatch>, ImportError>),
        PendingForever,
    }

    struct FakeBitmagnetSource {
        steps: VecDeque<FakeStep>,
        on_pending: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl FakeBitmagnetSource {
        fn from_batches(batches: Vec<Result<Option<SourceBatch>, ImportError>>) -> Self {
            Self {
                steps: batches.into_iter().map(FakeStep::Batch).collect(),
                on_pending: None,
            }
        }
    }

    impl BitmagnetSource for FakeBitmagnetSource {
        fn next_batch(
            &mut self,
        ) -> Pin<Box<dyn Future<Output = Result<Option<SourceBatch>, ImportError>> + Send + '_>>
        {
            Box::pin(async move {
                match self.steps.pop_front() {
                    Some(FakeStep::Batch(res)) => res,
                    Some(FakeStep::PendingForever) => {
                        if let Some(tx) = self.on_pending.take() {
                            let _ = tx.send(());
                        }
                        std::future::pending::<Result<Option<SourceBatch>, ImportError>>().await
                    }
                    None => Ok(None),
                }
            })
        }
    }

    struct RecordingSink {
        persisted_batches: Vec<Vec<NewTorrentRecord>>,
        fail_on_persist_call: Option<usize>,
        persist_calls: usize,
        finalize_calls: usize,
        fail_finalize: bool,
    }

    impl RecordingSink {
        fn new() -> Self {
            Self {
                persisted_batches: Vec::new(),
                fail_on_persist_call: None,
                persist_calls: 0,
                finalize_calls: 0,
                fail_finalize: false,
            }
        }
    }

    impl ImportSink for RecordingSink {
        fn persist_batch(
            &mut self,
            records: Vec<NewTorrentRecord>,
        ) -> Pin<Box<dyn Future<Output = Result<PersistBatchOutcome, ImportError>> + Send + '_>>
        {
            Box::pin(async move {
                self.persist_calls += 1;
                if self.fail_on_persist_call == Some(self.persist_calls) {
                    return Err(ImportError::Store(StoreError::InvalidRecord(
                        "injected persist failure",
                    )));
                }
                let inserted = records
                    .iter()
                    .enumerate()
                    .map(|(idx, r)| {
                        (
                            bt_store::TorrentId::try_from_u64((idx + 1) as u64).unwrap(),
                            r.info_hash(),
                        )
                    })
                    .collect();
                self.persisted_batches.push(records);
                Ok(PersistBatchOutcome {
                    inserted,
                    skipped_duplicates: 0,
                })
            })
        }

        fn finalize(
            &mut self,
        ) -> Pin<Box<dyn Future<Output = Result<(), ImportError>> + Send + '_>> {
            Box::pin(async move {
                self.finalize_calls += 1;
                if self.fail_finalize {
                    return Err(ImportError::Store(StoreError::InvalidRecord(
                        "injected finalize failure",
                    )));
                }
                Ok(())
            })
        }
    }

    #[tokio::test]
    async fn full_import_into_real_torrent_store_and_double_run_idempotence() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = storage_cfg_in(&dir);
        let (store, _) = TorrentStore::open(&cfg).expect("open store");
        let store = Arc::new(store);

        let batches = vec![
            Ok(Some(SourceBatch::raw(
                vec![
                    single_bundle(0x11, "Alpha.iso"),
                    no_info_bundle(0x22),
                    multi_bundle(0x33, "Beta.pack"),
                ],
                Some(ImportCursor::CtidPage(512)),
            ))),
            Ok(None),
        ];

        let mut source1 = FakeBitmagnetSource::from_batches(batches);
        let mut sink1 = LiveImportSink::new(Arc::clone(&store));
        let (_tx, mut rx) = watch::channel(false);

        let report1 = run_import(&mut source1, &mut sink1, run_opts(2, None, false), &mut rx)
            .await
            .expect("first run succeeds");
        assert!(!report1.dry_run);
        assert!(!report1.interrupted);
        assert_eq!(report1.scanned_rows, 3);
        assert_eq!(report1.accepted_rows, 2);
        assert_eq!(report1.inserted_rows, 2);
        assert_eq!(report1.deduped_rows, 0);
        assert_eq!(report1.skipped.get(&SkipReason::NoInfo), Some(&1));
        assert_eq!(report1.resume_cursor, Some(ImportCursor::CtidPage(512)));

        // Verify persisted state via real lookup_by_v1.
        let alpha = store
            .lookup_by_v1(InfoHashV1::new([0x11; 20]), 1_700_000_000)
            .expect("lookup alpha")
            .expect("alpha present");
        assert_eq!(
            alpha.torrent.info_hash,
            InfoHash::V1(InfoHashV1::new([0x11; 20]))
        );
        assert_eq!(alpha.torrent.name, "Alpha.iso");
        assert_eq!(alpha.torrent.total_size, 4096);
        assert_eq!(alpha.torrent.source, None);
        assert_eq!(alpha.torrent.discovered_at, 1_699_000_000);
        assert_eq!(
            alpha.stats.expect("swarm stats present").discovery_peers,
            10
        );

        let beta = store
            .lookup_by_v1(InfoHashV1::new([0x33; 20]), 1_700_000_000)
            .expect("lookup beta")
            .expect("beta present");
        assert_eq!(beta.torrent.total_size, 1_000);
        assert_eq!(beta.torrent.file_count, 1);
        assert!(!beta.torrent.flags.is_files_truncated());

        assert_eq!(store.stats().expect("stats after run 1").metadata.max_id, 2);

        // Second run on identical source batches must be 100% idempotent (0 new inserts).
        let batches2 = vec![
            Ok(Some(SourceBatch::raw(
                vec![
                    single_bundle(0x11, "Alpha.iso"),
                    no_info_bundle(0x22),
                    multi_bundle(0x33, "Beta.pack"),
                ],
                Some(ImportCursor::CtidPage(512)),
            ))),
            Ok(None),
        ];
        let mut source2 = FakeBitmagnetSource::from_batches(batches2);
        let mut sink2 = LiveImportSink::new(Arc::clone(&store));
        let report2 = run_import(&mut source2, &mut sink2, run_opts(2, None, false), &mut rx)
            .await
            .expect("second run succeeds");
        assert_eq!(report2.accepted_rows, 2);
        assert_eq!(report2.inserted_rows, 0);
        assert_eq!(report2.deduped_rows, 2);
        assert_eq!(store.stats().expect("stats after run 2").metadata.max_id, 2);
    }

    #[tokio::test]
    async fn dry_run_creates_zero_files_and_succeeds_while_live_open_fails_on_store_locked() {
        // StoreLocked fails live open when another TorrentStore holds .lock.
        let live_dir = TempDir::new().expect("tempdir");
        let live_cfg = storage_cfg_in(&live_dir);
        let (_held_store, _) = TorrentStore::open(&live_cfg).expect("open holder");
        let lock_err = TorrentStore::open(&live_cfg).unwrap_err();
        assert!(matches!(lock_err, StoreError::StoreLocked(_)));

        // DryRunSink creates zero files in a clean directory.
        let dry_dir = TempDir::new().expect("dry tempdir");
        let mut source = FakeBitmagnetSource::from_batches(vec![
            Ok(Some(SourceBatch::raw(
                vec![single_bundle(0x44, "DryRun.bin")],
                Some(ImportCursor::CtidPage(1)),
            ))),
            Ok(None),
        ]);
        let mut sink = DryRunSink;
        let (_tx, mut rx) = watch::channel(false);

        let report = run_import(&mut source, &mut sink, run_opts(10, None, true), &mut rx)
            .await
            .expect("dry run succeeds");
        assert!(report.dry_run);
        assert_eq!(report.accepted_rows, 1);
        assert_eq!(report.inserted_rows, 0);
        assert_eq!(
            std::fs::read_dir(dry_dir.path())
                .expect("read dry dir")
                .count(),
            0,
            "dry run must not create any files"
        );
    }

    #[tokio::test]
    async fn empty_source_batch_mid_stream_does_not_abort_early() {
        let mut source = FakeBitmagnetSource::from_batches(vec![
            Ok(Some(SourceBatch::raw(
                vec![single_bundle(0x10, "First")],
                None,
            ))),
            Ok(Some(SourceBatch::raw(
                Vec::new(), // VACUUMed page range finishing a boundary
                Some(ImportCursor::CtidPage(1024)),
            ))),
            Ok(Some(SourceBatch::raw(
                vec![single_bundle(0x20, "AfterEmpty")],
                Some(ImportCursor::CtidPage(1536)),
            ))),
            Ok(None),
        ]);
        let mut sink = RecordingSink::new();
        let (_tx, mut rx) = watch::channel(false);

        let report = run_import(&mut source, &mut sink, run_opts(50, None, false), &mut rx)
            .await
            .expect("empty mid-stream batch must continue");
        assert_eq!(report.scanned_rows, 2);
        assert_eq!(report.inserted_rows, 2);
        assert_eq!(report.resume_cursor, Some(ImportCursor::CtidPage(1536)));
        assert_eq!(sink.finalize_calls, 1);
    }

    #[tokio::test]
    async fn limit_mid_source_batch_preserves_last_committed_cursor_boundary() {
        // Limit 3 lands mid-way through batch 2 (which has 3 items and cursor 1024).
        let make_batches = || {
            vec![
                Ok(Some(SourceBatch::raw(
                    vec![single_bundle(0x01, "One"), single_bundle(0x02, "Two")],
                    Some(ImportCursor::CtidPage(512)),
                ))),
                Ok(Some(SourceBatch::raw(
                    vec![
                        single_bundle(0x03, "Three"),
                        single_bundle(0x04, "Four"),
                        single_bundle(0x05, "Five"),
                    ],
                    Some(ImportCursor::CtidPage(1024)),
                ))),
                Ok(None),
            ]
        };

        let mut source = FakeBitmagnetSource::from_batches(make_batches());
        let mut sink = RecordingSink::new();
        let (_tx, mut rx) = watch::channel(false);

        let report = run_import(
            &mut source,
            &mut sink,
            run_opts(10, Some(3), false),
            &mut rx,
        )
        .await
        .expect("limited run succeeds");
        assert_eq!(report.scanned_rows, 3);
        assert_eq!(report.inserted_rows, 3);
        // Must stay at 512, NEVER advancing to 1024 past items Four and Five!
        assert_eq!(report.resume_cursor, Some(ImportCursor::CtidPage(512)));

        // Exact boundary limit (limit = 2) completes batch 1 cleanly and DOES advance to 512.
        let mut source_exact = FakeBitmagnetSource::from_batches(make_batches());
        let mut sink_exact = RecordingSink::new();
        let report_exact = run_import(
            &mut source_exact,
            &mut sink_exact,
            run_opts(10, Some(2), false),
            &mut rx,
        )
        .await
        .expect("exact boundary limit succeeds");
        assert_eq!(report_exact.scanned_rows, 2);
        assert_eq!(
            report_exact.resume_cursor,
            Some(ImportCursor::CtidPage(512))
        );
    }

    #[tokio::test]
    async fn source_error_mid_run_flushes_pending_and_calls_finalize_without_masking_error() {
        let mut source = FakeBitmagnetSource::from_batches(vec![
            Ok(Some(SourceBatch::raw(
                vec![single_bundle(0x01, "Committed")],
                Some(ImportCursor::CtidPage(512)),
            ))),
            Ok(Some(SourceBatch::raw(
                vec![single_bundle(0x02, "PendingSlice")],
                None,
            ))),
            Err(ImportError::Io(io::Error::other("pg connection reset"))),
        ]);
        let mut sink = RecordingSink::new();
        sink.fail_finalize = true; // Must NOT mask primary source error!
        let (_tx, mut rx) = watch::channel(false);

        let run_err = run_import(&mut source, &mut sink, run_opts(50, None, false), &mut rx)
            .await
            .unwrap_err();
        assert!(matches!(run_err.error, ImportError::Io(_)));
        assert_eq!(sink.finalize_calls, 1);
        assert_eq!(run_err.partial_report.scanned_rows, 2);
        assert_eq!(run_err.partial_report.inserted_rows, 2);
        assert_eq!(
            run_err.partial_report.resume_cursor,
            Some(ImportCursor::CtidPage(512))
        );
    }

    #[tokio::test]
    async fn sink_persist_error_does_not_advance_cursor_and_is_not_masked_by_finalize_error() {
        let mut source = FakeBitmagnetSource::from_batches(vec![
            Ok(Some(SourceBatch::raw(
                vec![single_bundle(0x01, "Batch1")],
                Some(ImportCursor::CtidPage(512)),
            ))),
            Ok(Some(SourceBatch::raw(
                vec![single_bundle(0x02, "Batch2")],
                Some(ImportCursor::CtidPage(1024)),
            ))),
        ]);
        let mut sink = RecordingSink::new();
        sink.fail_on_persist_call = Some(2);
        sink.fail_finalize = true; // Must NOT mask primary persist_batch error!
        let (_tx, mut rx) = watch::channel(false);

        let run_err = run_import(&mut source, &mut sink, run_opts(50, None, false), &mut rx)
            .await
            .unwrap_err();
        assert!(
            matches!(run_err.error, ImportError::Store(StoreError::InvalidRecord(msg)) if msg == "injected persist failure")
        );
        assert_eq!(sink.finalize_calls, 1);
        assert_eq!(run_err.partial_report.inserted_rows, 1);
        assert_eq!(
            run_err.partial_report.resume_cursor,
            Some(ImportCursor::CtidPage(512))
        );
    }

    #[tokio::test]
    async fn shutdown_rx_cancels_pending_source_immediately_and_commits_partial_batch() {
        let (pending_tx, pending_rx) = tokio::sync::oneshot::channel();
        let mut source = FakeBitmagnetSource {
            steps: VecDeque::from([
                FakeStep::Batch(Ok(Some(SourceBatch::raw(
                    vec![single_bundle(0x01, "Committed")],
                    Some(ImportCursor::CtidPage(512)),
                )))),
                FakeStep::Batch(Ok(Some(SourceBatch::raw(
                    vec![single_bundle(0x02, "PartialSlice")],
                    None,
                )))),
                FakeStep::PendingForever,
            ]),
            on_pending: Some(pending_tx),
        };
        let mut sink = RecordingSink::new();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let trigger = tokio::spawn(async move {
            let _ = pending_rx.await;
            let _ = shutdown_tx.send(true);
        });

        let report = tokio::time::timeout(
            Duration::from_secs(2),
            run_import(
                &mut source,
                &mut sink,
                run_opts(50, None, false),
                &mut shutdown_rx,
            ),
        )
        .await
        .expect("biased select must cancel pending source immediately")
        .expect("interrupted run returns Ok(report)");

        let _ = trigger.await;
        assert!(report.interrupted);
        assert_eq!(report.scanned_rows, 2);
        assert_eq!(report.inserted_rows, 2);
        assert_eq!(report.resume_cursor, Some(ImportCursor::CtidPage(512)));
        assert_eq!(sink.finalize_calls, 1);
    }

    struct FailingWriter(io::ErrorKind);

    impl Write for FailingWriter {
        fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
            Err(io::Error::new(self.0, "injected write error"))
        }

        fn flush(&mut self) -> io::Result<()> {
            Err(io::Error::new(self.0, "injected flush error"))
        }
    }

    #[test]
    fn exit_code_broken_pipe_and_import_report_json_round_trip() {
        let mut skipped = BTreeMap::new();
        skipped.insert(SkipReason::NoInfo, 4);
        skipped.insert(SkipReason::UnsafePath, 2);

        let report_complete = ImportReport {
            dry_run: false,
            interrupted: false,
            scanned_rows: 100,
            accepted_rows: 94,
            inserted_rows: 90,
            deduped_rows: 4,
            skipped: skipped.clone(),
            resume_cursor: Some(ImportCursor::InfoHash(InfoHashV1::new([0xab; 20]))),
            elapsed_ms: 42,
        };

        let mut json_buf = Vec::new();
        write_report(&report_complete, ReportFormat::Json, &mut json_buf).expect("write json");
        let decoded: ImportReport = serde_json::from_slice(&json_buf).expect("round trip json");
        assert_eq!(decoded, report_complete);

        let mut text_buf = Vec::new();
        write_report(&report_complete, ReportFormat::Text, &mut text_buf).expect("write text");
        let text = String::from_utf8(text_buf).expect("utf8 text");
        assert!(text.contains("--resume-from-hash abababababababababababababababababababab"));

        assert_eq!(
            report_exit_code(&report_complete, Ok(())),
            ExitCode::SUCCESS
        );
        let pipe_res = write_report(
            &report_complete,
            ReportFormat::Json,
            &mut FailingWriter(io::ErrorKind::BrokenPipe),
        );
        assert!(matches!(pipe_res, Err(ImportError::BrokenPipe)));
        assert_eq!(
            report_exit_code(&report_complete, pipe_res),
            ExitCode::SUCCESS
        );

        // Interrupted + BrokenPipe MUST preserve exit 130, and dry-run + interrupted header.
        let report_interrupted = ImportReport {
            dry_run: true,
            interrupted: true,
            resume_cursor: Some(ImportCursor::CtidPage(1024)),
            ..report_complete
        };
        let mut dry_interrupted_buf = Vec::new();
        write_report(
            &report_interrupted,
            ReportFormat::Text,
            &mut dry_interrupted_buf,
        )
        .expect("write dry-run interrupted text");
        assert!(
            String::from_utf8(dry_interrupted_buf)
                .expect("utf8")
                .starts_with("Import dry-run interrupted\n")
        );
        let pipe_interrupted = write_report(
            &report_interrupted,
            ReportFormat::Text,
            &mut FailingWriter(io::ErrorKind::BrokenPipe),
        );
        assert_eq!(
            report_exit_code(&report_interrupted, pipe_interrupted),
            ExitCode::from(130)
        );
        assert_eq!(
            report_exit_code(&report_interrupted, Ok(())),
            ExitCode::from(130)
        );

        // Non-BrokenPipe I/O error -> exit 1.
        let other_err = write_report(
            &report_interrupted,
            ReportFormat::Text,
            &mut FailingWriter(io::ErrorKind::PermissionDenied),
        );
        assert_eq!(
            report_exit_code(&report_interrupted, other_err),
            ExitCode::from(1)
        );
    }

    fn accumulated_from_raw(
        bundle: RawBitmagnetBundle,
        opts: &TransformOptions,
    ) -> AccumulatedBitmagnetBundle {
        let collected_files = if matches!(
            bundle.torrent.files_status,
            BitmagnetFilesStatus::Multi | BitmagnetFilesStatus::OverThreshold
        ) {
            let mut acc = crate::transform::MultiFileAccumulator::new(opts);
            for f in &bundle.files {
                acc.push(&f.path, f.size);
            }
            Some(acc.finish())
        } else {
            None
        };
        let mut source_acc =
            crate::transform::SourceAccumulator::new(bundle.torrent.created_at_unix);
        for s in &bundle.sources {
            source_acc.push(s);
        }
        AccumulatedBitmagnetBundle {
            torrent: bundle.torrent,
            collected_files,
            source_acc,
        }
    }

    #[tokio::test]
    async fn accumulated_batches_with_deferred_sink_limit_sigint_and_resume_preserve_swarm_stats() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = storage_cfg_in(&dir);
        let spool_parent = dir.path().join(".btindexer-import-tmp");
        let opts = TransformOptions::default();

        // Run 1: Accumulated batches + DeferredImportSink + mid-batch SIGINT after batch 1 commits.
        let (pending_tx, pending_rx) = tokio::sync::oneshot::channel();
        let b1 = single_bundle(0x10, "FirstAccum");
        let b2 = multi_bundle(0x20, "SecondAccum");
        let b3 = single_bundle(0x30, "ThirdAccum");
        let mut source1 = FakeBitmagnetSource {
            steps: VecDeque::from([
                FakeStep::Batch(Ok(Some(SourceBatch::accumulated(
                    vec![accumulated_from_raw(b1, &opts)],
                    Some(ImportCursor::InfoHash(InfoHashV1::new([0x10; 20]))),
                )))),
                FakeStep::Batch(Ok(Some(SourceBatch::accumulated(
                    vec![accumulated_from_raw(b2.clone(), &opts)],
                    None,
                )))),
                FakeStep::PendingForever,
            ]),
            on_pending: Some(pending_tx),
        };
        let (bulk1, _) = DeferredBulkStore::open(&cfg, &spool_parent, None).expect("open bulk 1");
        let mut sink1 = DeferredImportSink::new(bulk1);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let trigger = tokio::spawn(async move {
            let _ = pending_rx.await;
            let _ = shutdown_tx.send(true);
        });

        let rep1 = run_import(
            &mut source1,
            &mut sink1,
            run_opts(10, None, false),
            &mut rx_from(&mut shutdown_rx),
        )
        .await
        .expect("interrupted run 1 succeeds");
        let _ = trigger.await;
        assert!(rep1.interrupted);
        assert_eq!(rep1.inserted_rows, 2);
        let cursor = rep1.resume_cursor.expect("committed boundary from batch 1");
        assert_eq!(cursor, ImportCursor::InfoHash(InfoHashV1::new([0x10; 20])));

        // Run 2: Resume strictly after cursor (overlapping b2 + new b3) with --limit 2!
        let ImportCursor::InfoHash(bound) = cursor else {
            panic!("expected InfoHash cursor");
        };
        let mut source2 = FakeBitmagnetSource::from_batches(vec![
            Ok(Some(SourceBatch::accumulated(
                vec![
                    accumulated_from_raw(b2, &opts),
                    accumulated_from_raw(b3, &opts),
                ],
                Some(ImportCursor::InfoHash(InfoHashV1::new([0x30; 20]))),
            ))),
            Ok(None),
        ]);
        let (bulk2, open_rep2) =
            DeferredBulkStore::open(&cfg, &spool_parent, Some(bound)).expect("open bulk 2");
        assert_eq!(open_rep2.initial_sqlite_max_id, 2);
        assert_eq!(open_rep2.loaded_known_hashes, 1); // b2 (0x20) loaded; b1 (0x10 <= bound) skipped!
        let mut sink2 = DeferredImportSink::new(bulk2);
        let (_tx2, mut rx2) = watch::channel(false);
        let rep2 = run_import(
            &mut source2,
            &mut sink2,
            run_opts(10, Some(2), false),
            &mut rx2,
        )
        .await
        .expect("resumed run 2 succeeds");
        assert!(!rep2.interrupted);
        assert_eq!(rep2.scanned_rows, 2);
        assert_eq!(rep2.inserted_rows, 1);
        assert_eq!(rep2.deduped_rows, 1);

        let (store, open_store_rep) = TorrentStore::open(&cfg).expect("open final store");
        assert_eq!(open_store_rep.replayed_rows, 0);
        assert_eq!(store.stats().unwrap().metadata.torrent_count, 3);
        let first = store
            .lookup_by_v1(InfoHashV1::new([0x10; 20]), 1_700_000_000)
            .unwrap()
            .expect("first present");
        assert_eq!(first.stats.unwrap().discovery_peers, 10);
    }

    fn rx_from(rx: &mut watch::Receiver<bool>) -> watch::Receiver<bool> {
        rx.clone()
    }

    #[tokio::test]
    async fn deferred_import_sink_double_finalize_post_finalize_and_error_recovery() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = storage_cfg_in(&dir);
        let spool_parent = dir.path().join(".btindexer-import-tmp");
        let bound = InfoHashV1::new([0x50; 20]);

        // 1. Double finalize() is idempotent; persist_batch() after finalize() fails with Usage.
        let (bulk, _) = DeferredBulkStore::open(&cfg, &spool_parent, Some(bound)).unwrap();
        let mut sink = DeferredImportSink::new(bulk);
        sink.finalize().await.expect("first finalize");
        sink.finalize()
            .await
            .expect("second finalize is idempotent");
        let after_err = sink.persist_batch(Vec::new()).await.unwrap_err();
        assert!(matches!(after_err, ImportError::Usage(_)));
        assert_eq!(after_err.exit_code_u8(), 2);

        // 2. best_effort_finalize_on_error runs when persist_batch returns InvalidRecord (bound violation).
        let (bulk2, _) = DeferredBulkStore::open(&cfg, &spool_parent, Some(bound)).unwrap();
        let mut sink2 = DeferredImportSink::new(bulk2);
        let valid_above = single_bundle(0x60, "ValidAbove");
        let bad_below = single_bundle(0x10, "BadBelow");
        let mut source = FakeBitmagnetSource::from_batches(vec![
            Ok(Some(SourceBatch::raw(
                vec![valid_above],
                Some(ImportCursor::InfoHash(InfoHashV1::new([0x60; 20]))),
            ))),
            Ok(Some(SourceBatch::raw(
                vec![bad_below],
                Some(ImportCursor::InfoHash(InfoHashV1::new([0x10; 20]))),
            ))),
            Ok(None),
        ]);
        let (_tx, mut rx) = watch::channel(false);
        let run_err = run_import(&mut source, &mut sink2, run_opts(10, None, false), &mut rx)
            .await
            .unwrap_err();
        assert!(matches!(
            run_err.error,
            ImportError::Store(StoreError::InvalidRecord(_))
        ));
        assert_eq!(run_err.partial_report.inserted_rows, 1);

        // Because best_effort_finalize_on_error finalized sink2, derived/ is caught up & lock is released!
        let (store, open_rep) = TorrentStore::open(&cfg).expect("open after best-effort finalize");
        assert_eq!(open_rep.sqlite_max_id, 1);
        assert_eq!(open_rep.derived_last_indexed_id, 1);
        assert_eq!(open_rep.replayed_rows, 0);
        drop(store);
    }
}
