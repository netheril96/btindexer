//! Streaming [`LinearScanEngine`] with Kleene pre-evaluation, bounded concurrency, and per-row cancellation.

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use bt_protocol::metainfo::TorrentFile;
use bt_store::{RawScannedRow, StoreError, TorrentId};
use tokio::sync::{Semaphore, mpsc};

use crate::engine::{
    MetadataChunkSource, MetadataSourceFactory, SEARCH_CHANNEL_CAPACITY, SearchEngine,
    SearchFuture, SearchHit, SearchMode, SearchRequest, SearchStream, StatsLookup,
    build_search_hit,
};
use crate::error::SearchError;
use crate::eval::{FileListPresence, LinearQuery, Tribool};

/// Streaming linear-scan [`SearchEngine`] implementation.
///
/// Scans permanent metadata in chunks on blocking threads, evaluates Kleene 3-valued
/// name-only filters before touching `files_zstd`, joins optional live [`bt_store::SwarmStats`],
/// and bounds concurrent disk scans via a fail-fast semaphore.
pub struct LinearScanEngine<F, S> {
    source_factory: Arc<F>,
    stats_lookup: Arc<S>,
    scan_chunk_size: NonZeroUsize,
    concurrency_limiter: Arc<Semaphore>,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl<F, S> fmt::Debug for LinearScanEngine<F, S>
where
    F: fmt::Debug,
    S: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinearScanEngine")
            .field("source_factory", &self.source_factory)
            .field("stats_lookup", &self.stats_lookup)
            .field("scan_chunk_size", &self.scan_chunk_size)
            .field(
                "available_permits",
                &self.concurrency_limiter.available_permits(),
            )
            .finish_non_exhaustive()
    }
}

pub(crate) fn default_unix_clock() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub(crate) fn validate_concurrency(
    max_concurrent_searches: NonZeroUsize,
) -> Result<Arc<Semaphore>, SearchError> {
    if max_concurrent_searches.get() > Semaphore::MAX_PERMITS {
        return Err(SearchError::InvalidConcurrency {
            requested: max_concurrent_searches.get(),
            max: Semaphore::MAX_PERMITS,
        });
    }
    Ok(Arc::new(Semaphore::new(max_concurrent_searches.get())))
}

impl<F, S> LinearScanEngine<F, S> {
    /// Creates a [`LinearScanEngine`] using the system Unix wall clock.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::InvalidConcurrency`] if `max_concurrent_searches` exceeds
    /// [`Semaphore::MAX_PERMITS`].
    pub fn new(
        source_factory: Arc<F>,
        stats_lookup: Arc<S>,
        scan_chunk_size: NonZeroUsize,
        max_concurrent_searches: NonZeroUsize,
    ) -> Result<Self, SearchError> {
        Self::with_clock(
            source_factory,
            stats_lookup,
            scan_chunk_size,
            max_concurrent_searches,
            Arc::new(default_unix_clock),
        )
    }

    /// Creates a [`LinearScanEngine`] sharing a caller-owned concurrency `semaphore`.
    #[must_use]
    pub fn with_semaphore(
        source_factory: Arc<F>,
        stats_lookup: Arc<S>,
        scan_chunk_size: NonZeroUsize,
        concurrency_limiter: Arc<Semaphore>,
    ) -> Self {
        Self {
            source_factory,
            stats_lookup,
            scan_chunk_size,
            concurrency_limiter,
            clock: Arc::new(default_unix_clock),
        }
    }

    /// Creates a [`LinearScanEngine`] with an injected `clock` returning Unix epoch seconds.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::InvalidConcurrency`] if `max_concurrent_searches` exceeds
    /// [`Semaphore::MAX_PERMITS`].
    pub fn with_clock(
        source_factory: Arc<F>,
        stats_lookup: Arc<S>,
        scan_chunk_size: NonZeroUsize,
        max_concurrent_searches: NonZeroUsize,
        clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> Result<Self, SearchError> {
        let concurrency_limiter = validate_concurrency(max_concurrent_searches)?;
        Ok(Self {
            source_factory,
            stats_lookup,
            scan_chunk_size,
            concurrency_limiter,
            clock,
        })
    }
}

impl<F, S> SearchEngine for LinearScanEngine<F, S>
where
    F: MetadataSourceFactory,
    S: StatsLookup,
{
    fn search(&self, request: SearchRequest) -> SearchFuture<'_> {
        Box::pin(async move {
            if request.mode != SearchMode::LinearScan {
                return Err(SearchError::SearchIndexDisabled);
            }
            let _ = request.query.prepare_linear()?;
            let permit = self
                .concurrency_limiter
                .clone()
                .try_acquire_owned()
                .map_err(|_| SearchError::TooManyConcurrentSearches)?;

            let now_unix = (self.clock)();
            let factory = Arc::clone(&self.source_factory);
            let source = tokio::task::spawn_blocking(move || factory.open_source())
                .await
                .map_err(|_| SearchError::TaskJoin)??;

            let (tx, rx): (mpsc::Sender<Result<SearchHit, SearchError>>, SearchStream) =
                mpsc::channel(SEARCH_CHANNEL_CAPACITY);
            let stats_lookup = Arc::clone(&self.stats_lookup);
            let chunk_size = self.scan_chunk_size;

            tokio::task::spawn_blocking(move || {
                // Drop `permit` before `source` so source-drop observers see the released permit.
                let source_guard = source;
                let _permit = permit;
                let linear_query = request
                    .query
                    .prepare_linear()
                    .expect("validated before permit acquisition");
                run_linear_scan(
                    &source_guard,
                    stats_lookup.as_ref(),
                    linear_query,
                    request.include_files,
                    request.limit,
                    chunk_size,
                    now_unix,
                    &tx,
                );
            });

            Ok(rx)
        })
    }
}

enum RowEval {
    NoMatch,
    Match(Option<Vec<TorrentFile>>),
}

fn evaluate_row(
    row: &RawScannedRow,
    linear_query: LinearQuery<'_>,
    include_files: bool,
    decompressed_rows: &mut u64,
) -> Result<RowEval, StoreError> {
    let presence = if row.files_zstd.is_some() {
        FileListPresence::Present
    } else {
        FileListPresence::Absent
    };

    match linear_query.eval_name_only(&row.name, presence) {
        Tribool::False => Ok(RowEval::NoMatch),
        Tribool::True => {
            if include_files {
                if row.files_zstd.is_some() {
                    *decompressed_rows += 1;
                }
                let files = row.decompress_files()?;
                Ok(RowEval::Match(Some(files)))
            } else {
                Ok(RowEval::Match(None))
            }
        }
        Tribool::Unknown => {
            if row.files_zstd.is_some() {
                *decompressed_rows += 1;
            }
            let files = row.decompress_files()?;
            if linear_query.eval_with_files(&row.name, &files) {
                let out_files = if include_files { Some(files) } else { None };
                Ok(RowEval::Match(out_files))
            } else {
                Ok(RowEval::NoMatch)
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn process_row<S: StatsLookup>(
    row: RawScannedRow,
    after_id: &mut Option<TorrentId>,
    rows_scanned: &mut u64,
    decompressed_rows: &mut u64,
    linear_query: LinearQuery<'_>,
    include_files: bool,
    stats_lookup: &S,
    now_unix: u64,
) -> Result<Option<SearchHit>, SearchError> {
    if let Some(previous) = *after_id
        && row.id <= previous
    {
        let current = row.id;
        tracing::warn!(
            previous = previous.get(),
            current = current.get(),
            "linear scan encountered non-monotonic TorrentId"
        );
        return Err(SearchError::NonMonotonicScan { previous, current });
    }
    *after_id = Some(row.id);
    *rows_scanned += 1;

    let files_opt = match evaluate_row(&row, linear_query, include_files, decompressed_rows) {
        Ok(RowEval::NoMatch) => return Ok(None),
        Ok(RowEval::Match(files_opt)) => files_opt,
        Err(err) => {
            tracing::warn!(
                error = %err,
                torrent_id = row.id.get(),
                "linear scan file decompression failed"
            );
            return Err(SearchError::Store(err));
        }
    };

    let row_id = row.id;
    build_search_hit(row, files_opt, stats_lookup, now_unix)
        .inspect_err(|err| {
            tracing::warn!(
                error = %err,
                torrent_id = row_id.get(),
                "linear scan live stats lookup failed"
            );
        })
        .map(Some)
}

#[allow(clippy::too_many_arguments)]
fn run_linear_scan<M, S>(
    source: &M,
    stats_lookup: &S,
    linear_query: LinearQuery<'_>,
    include_files: bool,
    limit: Option<NonZeroUsize>,
    chunk_size: NonZeroUsize,
    now_unix: u64,
    tx: &mpsc::Sender<Result<SearchHit, SearchError>>,
) where
    M: MetadataChunkSource,
    S: StatsLookup,
{
    tracing::debug!(
        include_files,
        limit = limit.map(NonZeroUsize::get),
        chunk_size = chunk_size.get(),
        "linear scan started"
    );

    let mut after_id: Option<TorrentId> = None;
    let mut rows_scanned: u64 = 0;
    let mut decompressed_rows: u64 = 0;
    let mut hits_emitted: usize = 0;
    let mut outcome = "completed";

    'scan: loop {
        if tx.is_closed() {
            outcome = "cancelled";
            break 'scan;
        }

        let rows = match source.scan_chunk(after_id, chunk_size) {
            Ok(rows) => rows,
            Err(err) => {
                tracing::warn!(error = %err, rows_scanned, "linear scan chunk read failed");
                let _ = tx.blocking_send(Err(SearchError::Store(err)));
                outcome = "error";
                break 'scan;
            }
        };

        if rows.is_empty() {
            break 'scan;
        }

        for row in rows {
            if tx.is_closed() {
                outcome = "cancelled";
                break 'scan;
            }

            let hit = match process_row(
                row,
                &mut after_id,
                &mut rows_scanned,
                &mut decompressed_rows,
                linear_query,
                include_files,
                stats_lookup,
                now_unix,
            ) {
                Ok(None) => continue,
                Ok(Some(hit)) => hit,
                Err(err) => {
                    let _ = tx.blocking_send(Err(err));
                    outcome = "error";
                    break 'scan;
                }
            };

            if tx.blocking_send(Ok(hit)).is_err() {
                outcome = "cancelled";
                break 'scan;
            }

            hits_emitted += 1;
            if limit.is_some_and(|lim| hits_emitted >= lim.get()) {
                outcome = "limit_reached";
                break 'scan;
            }
        }
    }

    tracing::debug!(
        outcome,
        rows_scanned,
        decompressed_rows,
        hits_emitted,
        "linear scan finished"
    );
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::num::NonZeroU64;
    use std::path::Path;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    use bt_config::{
        FjallConfigResolved, MemorySizeMb, SqliteConfigResolved, SqlitePageSize, SqliteSynchronous,
        StorageConfigResolved, TriageCacheConfigResolved,
    };
    use bt_protocol::infohash::{InfoHash, InfoHashV1, InfoHashV2};
    use bt_store::{
        NewTorrentRecord, StoredFilesLayout, SwarmStats, TorrentFlags, TorrentStore, compress_files,
    };
    use tempfile::TempDir;
    use tokio::sync::{Notify, oneshot};

    use super::*;
    use crate::engine::{LiveStatsLookup, NoStatsLookup, SearchMode, SqliteSourceFactory};
    use crate::query::ParsedQuery;

    fn linear_req(raw_query: &str) -> SearchRequest {
        SearchRequest {
            query: ParsedQuery::parse(raw_query).expect("parse"),
            include_files: false,
            limit: None,
            mode: SearchMode::LinearScan,
        }
    }

    fn nz(v: usize) -> NonZeroUsize {
        NonZeroUsize::new(v).expect("non-zero")
    }

    fn v1_infohash(seed: u8) -> InfoHash {
        let mut bytes = [0u8; 20];
        bytes[0] = seed;
        bytes[19] = seed.wrapping_mul(7).wrapping_add(3);
        InfoHash::V1(InfoHashV1::new(bytes))
    }

    fn v2_infohash(seed: u8) -> InfoHash {
        let mut bytes = [0u8; 32];
        bytes[0] = seed.wrapping_add(50);
        bytes[31] = seed.wrapping_mul(11).wrapping_add(1);
        InfoHash::V2(InfoHashV2::new(bytes))
    }

    fn make_raw_row(
        id: u64,
        name: &str,
        flags: TorrentFlags,
        file_count: u64,
        files_zstd: Option<Vec<u8>>,
    ) -> RawScannedRow {
        RawScannedRow {
            id: TorrentId::try_from_u64(id).expect("valid id"),
            info_hash: v1_infohash(u8::try_from(id).expect("small test id")),
            name: name.to_owned(),
            total_size: 4096,
            file_count,
            source: Some("dht".to_owned()),
            flags,
            discovered_at: 1_700_000_000,
            files_zstd,
        }
    }

    fn compressed_files(paths: &[&str]) -> Vec<u8> {
        let files: Vec<TorrentFile> = paths
            .iter()
            .map(|p| TorrentFile {
                path: (*p).to_owned(),
                size: 1024,
            })
            .collect();
        compress_files(&files).expect("compress files")
    }

    #[derive(Debug)]
    struct FakeChunkSource {
        chunks: Mutex<VecDeque<Result<Vec<RawScannedRow>, StoreError>>>,
        scan_calls: Arc<AtomicUsize>,
        on_drop: Option<Arc<Notify>>,
    }

    impl MetadataChunkSource for FakeChunkSource {
        fn scan_chunk(
            &self,
            _after_id: Option<TorrentId>,
            _limit: NonZeroUsize,
        ) -> Result<Vec<RawScannedRow>, StoreError> {
            self.scan_calls.fetch_add(1, Ordering::SeqCst);
            let mut guard = self.chunks.lock().expect("chunks lock");
            guard.pop_front().unwrap_or_else(|| Ok(Vec::new()))
        }
    }

    impl Drop for FakeChunkSource {
        fn drop(&mut self) {
            if let Some(notify) = &self.on_drop {
                notify.notify_one();
            }
        }
    }

    #[derive(Debug)]
    struct FakeFactory {
        open_result: Mutex<Option<Result<FakeChunkSource, StoreError>>>,
    }

    impl FakeFactory {
        fn with_source(source: FakeChunkSource) -> Self {
            Self {
                open_result: Mutex::new(Some(Ok(source))),
            }
        }

        fn with_error(err: StoreError) -> Self {
            Self {
                open_result: Mutex::new(Some(Err(err))),
            }
        }
    }

    impl MetadataSourceFactory for FakeFactory {
        type Source = FakeChunkSource;

        fn open_source(&self) -> Result<Self::Source, StoreError> {
            self.open_result
                .lock()
                .expect("open_result lock")
                .take()
                .expect("FakeFactory open_source called more than once")
        }
    }

    struct RepeatingFactory {
        rows: Vec<RawScannedRow>,
        chunk_size: usize,
        scan_calls: Arc<AtomicUsize>,
    }

    impl MetadataSourceFactory for RepeatingFactory {
        type Source = FakeChunkSource;

        fn open_source(&self) -> Result<Self::Source, StoreError> {
            let mut chunks = VecDeque::new();
            for slice in self.rows.chunks(self.chunk_size) {
                chunks.push_back(Ok(slice.to_vec()));
            }
            Ok(FakeChunkSource {
                chunks: Mutex::new(chunks),
                scan_calls: Arc::clone(&self.scan_calls),
                on_drop: None,
            })
        }
    }

    async fn collect_stream(mut rx: SearchStream) -> Result<Vec<SearchHit>, SearchError> {
        let mut hits = Vec::new();
        while let Some(item) = rx.recv().await {
            hits.push(item?);
        }
        Ok(hits)
    }

    #[tokio::test]
    async fn fast_path_true_and_unknown_with_include_files_false_skips_corrupt_zstd() {
        let corrupt_bytes = vec![0xDE, 0xAD, 0xBE, 0xEF];
        let valid_files = compressed_files(&["debian-12.iso"]);
        let rows = vec![
            // Tribool::True via "ubuntu OR ..." even with corrupt files_zstd.
            make_raw_row(
                1,
                "Ubuntu 24.04 LTS",
                TorrentFlags::empty(),
                2,
                Some(corrupt_bytes),
            ),
            // Tribool::Unknown by name, matched via valid file path.
            make_raw_row(2, "Linux Pack", TorrentFlags::empty(), 1, Some(valid_files)),
        ];

        let engine: Arc<dyn SearchEngine> = Arc::new(
            LinearScanEngine::new(
                Arc::new(RepeatingFactory {
                    rows,
                    chunk_size: 1,
                    scan_calls: Arc::new(AtomicUsize::new(0)),
                }),
                Arc::new(NoStatsLookup),
                nz(1),
                nz(2),
            )
            .expect("valid engine"),
        );

        let hits = collect_stream(
            engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu OR debian").expect("parse"),
                    include_files: false,
                    limit: None,
                    mode: SearchMode::LinearScan,
                })
                .await
                .expect("search start"),
        )
        .await
        .expect("must succeed without decompressing row 1");
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].id.get(), 1);
        assert_eq!(hits[0].files, None);
        assert_eq!(hits[1].id.get(), 2);
        assert_eq!(hits[1].files, None);
    }

    #[tokio::test]
    async fn fast_path_true_with_include_files_true_fails_closed_and_false_skips_corrupt_zstd() {
        let corrupt_bytes = vec![0xDE, 0xAD, 0xBE, 0xEF];
        let row_true = make_raw_row(
            1,
            "Ubuntu 24.04 LTS",
            TorrentFlags::empty(),
            2,
            Some(corrupt_bytes.clone()),
        );
        let row_false = make_raw_row(
            2,
            "Ubuntu CAM Rip",
            TorrentFlags::empty(),
            2,
            Some(corrupt_bytes),
        );

        // Tribool::True + include_files: true must decompress and fail closed!
        let engine_true = LinearScanEngine::new(
            Arc::new(RepeatingFactory {
                rows: vec![row_true],
                chunk_size: 2,
                scan_calls: Arc::new(AtomicUsize::new(0)),
            }),
            Arc::new(NoStatsLookup),
            nz(2),
            nz(2),
        )
        .expect("valid engine");
        let mut stream_true = engine_true
            .search(SearchRequest {
                query: ParsedQuery::parse("ubuntu").expect("parse"),
                include_files: true,
                limit: None,
                mode: SearchMode::LinearScan,
            })
            .await
            .expect("search start");
        let err = stream_true
            .recv()
            .await
            .expect("error item")
            .expect_err("corrupt files_zstd must fail closed");
        assert!(matches!(
            err,
            SearchError::Store(StoreError::Decompression(_))
        ));
        assert!(stream_true.recv().await.is_none());

        // Tribool::False + include_files: true still skips decompress!
        let engine_false = LinearScanEngine::new(
            Arc::new(RepeatingFactory {
                rows: vec![row_false],
                chunk_size: 2,
                scan_calls: Arc::new(AtomicUsize::new(0)),
            }),
            Arc::new(NoStatsLookup),
            nz(2),
            nz(2),
        )
        .expect("valid engine");
        let hits_false = collect_stream(
            engine_false
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu NOT cam").expect("parse"),
                    include_files: true,
                    limit: None,
                    mode: SearchMode::LinearScan,
                })
                .await
                .expect("search start"),
        )
        .await
        .expect("false skips decompress");
        assert_eq!(hits_false.len(), 0);
    }

    #[tokio::test]
    async fn include_files_contract_across_all_layouts() {
        let multi_zstd = compressed_files(&["dir/a.mkv", "dir/b.srt"]);
        let rows = vec![
            // SingleFile: files_zstd = None
            make_raw_row(1, "Ubuntu Single", TorrentFlags::IS_SINGLE_FILE, 1, None),
            // MultiFile normal: files_zstd = Some(...)
            make_raw_row(
                2,
                "Ubuntu Multi",
                TorrentFlags::empty(),
                2,
                Some(multi_zstd),
            ),
            // MultiFile with max_files == 0: FILES_TRUNCATED, files_zstd = None
            make_raw_row(
                3,
                "Ubuntu ZeroCapped",
                TorrentFlags::FILES_TRUNCATED,
                5,
                None,
            ),
            // FILES_UNKNOWN: files_zstd = None
            make_raw_row(4, "Ubuntu Unknown", TorrentFlags::FILES_UNKNOWN, 0, None),
        ];

        let engine = LinearScanEngine::new(
            Arc::new(RepeatingFactory {
                rows,
                chunk_size: 4,
                scan_calls: Arc::new(AtomicUsize::new(0)),
            }),
            Arc::new(NoStatsLookup),
            nz(4),
            nz(2),
        )
        .expect("valid engine");

        let hits_no_files = collect_stream(
            engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").expect("parse"),
                    include_files: false,
                    limit: None,
                    mode: SearchMode::LinearScan,
                })
                .await
                .expect("search"),
        )
        .await
        .expect("hits");
        assert_eq!(hits_no_files.len(), 4);
        assert!(hits_no_files.iter().all(|h| h.files.is_none()));

        let hits_with_files = collect_stream(
            engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").expect("parse"),
                    include_files: true,
                    limit: None,
                    mode: SearchMode::LinearScan,
                })
                .await
                .expect("search"),
        )
        .await
        .expect("hits");
        assert_eq!(hits_with_files.len(), 4);
        assert_eq!(hits_with_files[0].files, Some(Vec::new()));
        assert_eq!(hits_with_files[1].files.as_ref().map(Vec::len), Some(2));
        assert_eq!(hits_with_files[2].files, Some(Vec::new()));
        assert_eq!(hits_with_files[3].files, Some(Vec::new()));
    }

    struct FailingStatsLookup;

    impl StatsLookup for FailingStatsLookup {
        fn get_live_stats(
            &self,
            _id: TorrentId,
            _now_unix: u64,
        ) -> Result<Option<SwarmStats>, StoreError> {
            Err(StoreError::DerivedCorrupt("boom".to_owned()))
        }
    }

    struct TwoOpenFactory(AtomicUsize);

    impl MetadataSourceFactory for TwoOpenFactory {
        type Source = FakeChunkSource;
        fn open_source(&self) -> Result<Self::Source, StoreError> {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(StoreError::NotFound(Path::new("missing.db").to_path_buf()))
            } else {
                Ok(FakeChunkSource {
                    chunks: Mutex::new(VecDeque::new()),
                    scan_calls: Arc::new(AtomicUsize::new(0)),
                    on_drop: None,
                })
            }
        }
    }

    #[tokio::test]
    async fn rejects_indexed_modes_without_opening_source_or_consuming_permit() {
        struct CountingEmptyFactory(Arc<AtomicUsize>);
        impl MetadataSourceFactory for CountingEmptyFactory {
            type Source = FakeChunkSource;
            fn open_source(&self) -> Result<Self::Source, StoreError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(FakeChunkSource {
                    chunks: Mutex::new(VecDeque::new()),
                    scan_calls: Arc::new(AtomicUsize::new(0)),
                    on_drop: None,
                })
            }
        }

        let open_count = Arc::new(AtomicUsize::new(0));

        let engine = LinearScanEngine::new(
            Arc::new(CountingEmptyFactory(Arc::clone(&open_count))),
            Arc::new(NoStatsLookup),
            nz(4),
            nz(1),
        )
        .expect("engine");

        for mode in [SearchMode::IndexedStream, SearchMode::IndexedRanked] {
            let err = engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").expect("parse"),
                    include_files: false,
                    limit: None,
                    mode,
                })
                .await
                .unwrap_err();
            assert!(matches!(err, SearchError::SearchIndexDisabled));
        }
        assert_eq!(open_count.load(Ordering::SeqCst), 0);

        let ok_hits = collect_stream(
            engine
                .search(linear_req("ubuntu"))
                .await
                .expect("linear ok"),
        )
        .await
        .expect("collect");
        assert_eq!(ok_hits.len(), 0);
        assert_eq!(open_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn open_source_mid_scan_and_stats_errors_fail_closed_and_release_permit() {
        let permit_engine = LinearScanEngine::new(
            Arc::new(TwoOpenFactory(AtomicUsize::new(0))),
            Arc::new(NoStatsLookup),
            nz(4),
            nz(1),
        )
        .expect("engine");
        let first_err = permit_engine
            .search(linear_req("ubuntu"))
            .await
            .expect_err("first open fails");
        assert!(matches!(
            first_err,
            SearchError::Store(StoreError::NotFound(_))
        ));
        let second_hits = collect_stream(
            permit_engine
                .search(linear_req("ubuntu"))
                .await
                .expect("permit released on open failure"),
        )
        .await
        .expect("empty hits");
        assert_eq!(second_hits.len(), 0);

        // Mid-scan scan_chunk error.
        let mut mid_chunks = VecDeque::new();
        mid_chunks.push_back(Ok(vec![make_raw_row(
            1,
            "Ubuntu One",
            TorrentFlags::IS_SINGLE_FILE,
            1,
            None,
        )]));
        mid_chunks.push_back(Err(StoreError::CorruptRow("bad row".to_owned())));
        let mid_engine = LinearScanEngine::new(
            Arc::new(FakeFactory::with_source(FakeChunkSource {
                chunks: Mutex::new(mid_chunks),
                scan_calls: Arc::new(AtomicUsize::new(0)),
                on_drop: None,
            })),
            Arc::new(NoStatsLookup),
            nz(1),
            nz(1),
        )
        .expect("engine");
        let mut mid_stream = mid_engine
            .search(linear_req("ubuntu"))
            .await
            .expect("start");
        assert_eq!(mid_stream.recv().await.unwrap().unwrap().id.get(), 1);
        let mid_err = mid_stream.recv().await.unwrap().unwrap_err();
        assert!(matches!(
            mid_err,
            SearchError::Store(StoreError::CorruptRow(_))
        ));
        assert!(mid_stream.recv().await.is_none());

        // StatsLookup error.
        let stats_fail_engine = LinearScanEngine::new(
            Arc::new(RepeatingFactory {
                rows: vec![make_raw_row(
                    1,
                    "Ubuntu One",
                    TorrentFlags::IS_SINGLE_FILE,
                    1,
                    None,
                )],
                chunk_size: 4,
                scan_calls: Arc::new(AtomicUsize::new(0)),
            }),
            Arc::new(FailingStatsLookup),
            nz(4),
            nz(1),
        )
        .expect("engine");
        let mut stats_stream = stats_fail_engine
            .search(SearchRequest {
                query: ParsedQuery::parse("ubuntu").expect("parse"),
                include_files: false,
                limit: None,
                mode: SearchMode::LinearScan,
            })
            .await
            .expect("start");
        let stats_err = stats_stream.recv().await.unwrap().unwrap_err();
        assert!(matches!(
            stats_err,
            SearchError::Store(StoreError::DerivedCorrupt(_))
        ));
    }

    #[tokio::test]
    async fn non_monotonic_torrent_id_fails_closed_within_and_across_chunks() {
        let mut intra_chunks = VecDeque::new();
        intra_chunks.push_back(Ok(vec![
            make_raw_row(5, "Ubuntu A", TorrentFlags::IS_SINGLE_FILE, 1, None),
            make_raw_row(5, "Ubuntu B", TorrentFlags::IS_SINGLE_FILE, 1, None),
        ]));
        let intra_engine = LinearScanEngine::new(
            Arc::new(FakeFactory::with_source(FakeChunkSource {
                chunks: Mutex::new(intra_chunks),
                scan_calls: Arc::new(AtomicUsize::new(0)),
                on_drop: None,
            })),
            Arc::new(NoStatsLookup),
            nz(2),
            nz(1),
        )
        .expect("engine");
        let mut intra_stream = intra_engine
            .search(SearchRequest {
                query: ParsedQuery::parse("ubuntu").expect("parse"),
                include_files: false,
                limit: None,
                mode: SearchMode::LinearScan,
            })
            .await
            .expect("start");
        assert_eq!(intra_stream.recv().await.unwrap().unwrap().id.get(), 5);
        assert!(matches!(
            intra_stream.recv().await.unwrap().unwrap_err(),
            SearchError::NonMonotonicScan { previous, current }
                if previous.get() == 5 && current.get() == 5
        ));

        let mut cross_chunks = VecDeque::new();
        cross_chunks.push_back(Ok(vec![make_raw_row(
            10,
            "Ubuntu 10",
            TorrentFlags::IS_SINGLE_FILE,
            1,
            None,
        )]));
        cross_chunks.push_back(Ok(vec![make_raw_row(
            9,
            "Ubuntu 9",
            TorrentFlags::IS_SINGLE_FILE,
            1,
            None,
        )]));
        let cross_engine = LinearScanEngine::new(
            Arc::new(FakeFactory::with_source(FakeChunkSource {
                chunks: Mutex::new(cross_chunks),
                scan_calls: Arc::new(AtomicUsize::new(0)),
                on_drop: None,
            })),
            Arc::new(NoStatsLookup),
            nz(1),
            nz(1),
        )
        .expect("engine");
        let mut cross_stream = cross_engine
            .search(SearchRequest {
                query: ParsedQuery::parse("ubuntu").expect("parse"),
                include_files: false,
                limit: None,
                mode: SearchMode::LinearScan,
            })
            .await
            .expect("start");
        assert_eq!(cross_stream.recv().await.unwrap().unwrap().id.get(), 10);
        assert!(matches!(
            cross_stream.recv().await.unwrap().unwrap_err(),
            SearchError::NonMonotonicScan { previous, current }
                if previous.get() == 10 && current.get() == 9
        ));
    }

    #[tokio::test]
    async fn limit_boundaries_zero_match_and_concurrency_validation() {
        // InvalidConcurrency when requested > Semaphore::MAX_PERMITS (when MAX_PERMITS < usize::MAX).
        if Semaphore::MAX_PERMITS < usize::MAX {
            let err = LinearScanEngine::new(
                Arc::new(FakeFactory::with_error(StoreError::DerivedCorrupt(
                    "unused".to_owned(),
                ))),
                Arc::new(NoStatsLookup),
                nz(4),
                nz(Semaphore::MAX_PERMITS + 1),
            )
            .expect_err("must reject excessive permits");
            assert!(matches!(err, SearchError::InvalidConcurrency { .. }));
        }

        // 4 matches across 2 chunks (chunk_size = 3).
        let rows = vec![
            make_raw_row(1, "Ubuntu 1", TorrentFlags::IS_SINGLE_FILE, 1, None),
            make_raw_row(2, "Ubuntu 2", TorrentFlags::IS_SINGLE_FILE, 1, None),
            make_raw_row(3, "Debian 3", TorrentFlags::IS_SINGLE_FILE, 1, None),
            make_raw_row(4, "Ubuntu 4", TorrentFlags::IS_SINGLE_FILE, 1, None),
            make_raw_row(5, "Ubuntu 5", TorrentFlags::IS_SINGLE_FILE, 1, None),
        ];

        for (limit, expected_ids, expected_scans) in [
            (Some(1), vec![1_u64], 1_usize), // stops mid-chunk 1!
            (Some(3), vec![1, 2, 4], 2),
            (Some(4), vec![1, 2, 4, 5], 2),
            (Some(5), vec![1, 2, 4, 5], 3), // extra empty chunk read at end
        ] {
            let scan_calls = Arc::new(AtomicUsize::new(0));
            let engine = LinearScanEngine::new(
                Arc::new(RepeatingFactory {
                    rows: rows.clone(),
                    chunk_size: 3,
                    scan_calls: Arc::clone(&scan_calls),
                }),
                Arc::new(NoStatsLookup),
                nz(3),
                nz(1),
            )
            .expect("engine");
            let hits = collect_stream(
                engine
                    .search(SearchRequest {
                        query: ParsedQuery::parse("ubuntu").expect("parse"),
                        include_files: false,
                        limit: limit.map(nz),
                        mode: SearchMode::LinearScan,
                    })
                    .await
                    .expect("start"),
            )
            .await
            .expect("hits");
            let ids: Vec<u64> = hits.iter().map(|h| h.id.get()).collect();
            assert_eq!(ids, expected_ids);
            assert_eq!(scan_calls.load(Ordering::SeqCst), expected_scans);
        }

        // 0-match multi-chunk scan.
        let zero_scans = Arc::new(AtomicUsize::new(0));
        let zero_engine = LinearScanEngine::new(
            Arc::new(RepeatingFactory {
                rows,
                chunk_size: 2,
                scan_calls: Arc::clone(&zero_scans),
            }),
            Arc::new(NoStatsLookup),
            nz(2),
            nz(1),
        )
        .expect("engine");
        let zero_hits = collect_stream(
            zero_engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("archlinux").expect("parse"),
                    include_files: false,
                    limit: None,
                    mode: SearchMode::LinearScan,
                })
                .await
                .expect("start"),
        )
        .await
        .expect("hits");
        assert_eq!(zero_hits.len(), 0);
        assert_eq!(zero_scans.load(Ordering::SeqCst), 4);
    }

    struct GateStatsLookup {
        calls: Arc<AtomicUsize>,
        row2_entered: Mutex<Option<oneshot::Sender<()>>>,
        row2_proceed: Mutex<Option<oneshot::Receiver<()>>>,
    }

    impl StatsLookup for GateStatsLookup {
        fn get_live_stats(
            &self,
            id: TorrentId,
            _now_unix: u64,
        ) -> Result<Option<SwarmStats>, StoreError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if id.get() == 2 {
                let entered = self.row2_entered.lock().expect("lock").take();
                if let Some(tx) = entered {
                    let _ = tx.send(());
                }
                let proceed = self.row2_proceed.lock().expect("lock").take();
                if let Some(rx) = proceed {
                    let _ = rx.blocking_recv();
                }
            }
            Ok(None)
        }
    }

    struct TwoSearchFactory {
        chunk1: Vec<RawScannedRow>,
        chunk2: Vec<RawScannedRow>,
        scan_calls: Arc<AtomicUsize>,
        first_finished: Arc<Notify>,
        opens: AtomicUsize,
    }

    impl MetadataSourceFactory for TwoSearchFactory {
        type Source = FakeChunkSource;
        fn open_source(&self) -> Result<Self::Source, StoreError> {
            let open_idx = self.opens.fetch_add(1, Ordering::SeqCst);
            let mut chunks = VecDeque::new();
            if open_idx == 0 {
                chunks.push_back(Ok(self.chunk1.clone()));
                chunks.push_back(Ok(self.chunk2.clone()));
            }
            Ok(FakeChunkSource {
                chunks: Mutex::new(chunks),
                scan_calls: Arc::clone(&self.scan_calls),
                on_drop: if open_idx == 0 {
                    Some(Arc::clone(&self.first_finished))
                } else {
                    None
                },
            })
        }
    }

    #[tokio::test]
    async fn barrier_driven_mid_chunk_cancellation_exits_and_releases_permit() {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (proceed_tx, proceed_rx) = oneshot::channel();
        let stats_calls = Arc::new(AtomicUsize::new(0));
        let scan_calls = Arc::new(AtomicUsize::new(0));
        let first_finished = Arc::new(Notify::new());

        let chunk1 = vec![
            make_raw_row(1, "Ubuntu 1", TorrentFlags::IS_SINGLE_FILE, 1, None),
            make_raw_row(2, "Ubuntu 2", TorrentFlags::IS_SINGLE_FILE, 1, None),
            make_raw_row(3, "Ubuntu 3", TorrentFlags::IS_SINGLE_FILE, 1, None),
            make_raw_row(4, "Ubuntu 4", TorrentFlags::IS_SINGLE_FILE, 1, None),
        ];
        let chunk2 = vec![make_raw_row(
            5,
            "Ubuntu 5",
            TorrentFlags::IS_SINGLE_FILE,
            1,
            None,
        )];

        let engine = LinearScanEngine::new(
            Arc::new(TwoSearchFactory {
                chunk1,
                chunk2,
                scan_calls: Arc::clone(&scan_calls),
                first_finished: Arc::clone(&first_finished),
                opens: AtomicUsize::new(0),
            }),
            Arc::new(GateStatsLookup {
                calls: Arc::clone(&stats_calls),
                row2_entered: Mutex::new(Some(entered_tx)),
                row2_proceed: Mutex::new(Some(proceed_rx)),
            }),
            nz(4),
            nz(1),
        )
        .expect("engine");

        let mut rx = engine
            .search(SearchRequest {
                query: ParsedQuery::parse("ubuntu").expect("parse"),
                include_files: false,
                limit: None,
                mode: SearchMode::LinearScan,
            })
            .await
            .expect("first search");

        let hit1 = rx.recv().await.expect("hit 1").expect("ok");
        assert_eq!(hit1.id.get(), 1);
        entered_rx.await.expect("row 2 entered stats");

        let busy = engine
            .search(SearchRequest {
                query: ParsedQuery::parse("ubuntu").expect("parse"),
                include_files: false,
                limit: None,
                mode: SearchMode::LinearScan,
            })
            .await
            .expect_err("saturated");
        assert!(matches!(busy, SearchError::TooManyConcurrentSearches));

        drop(rx);
        proceed_tx.send(()).expect("unblock row 2");
        first_finished.notified().await;

        assert_eq!(scan_calls.load(Ordering::SeqCst), 1);
        assert_eq!(stats_calls.load(Ordering::SeqCst), 2);

        let second_hits = collect_stream(
            engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").expect("parse"),
                    include_files: false,
                    limit: None,
                    mode: SearchMode::LinearScan,
                })
                .await
                .expect("permit released"),
        )
        .await
        .expect("ok");
        assert_eq!(second_hits.len(), 0);
    }

    #[tokio::test]
    async fn injected_clock_propagates_consistent_snapshot_and_decay_across_searches() {
        struct ClockStatsLookup {
            observed_timestamps: Mutex<Vec<u64>>,
        }

        impl StatsLookup for ClockStatsLookup {
            fn get_live_stats(
                &self,
                _id: TorrentId,
                now_unix: u64,
            ) -> Result<Option<SwarmStats>, StoreError> {
                self.observed_timestamps
                    .lock()
                    .expect("lock")
                    .push(now_unix);
                let decayed = 1_000_u32.saturating_sub(
                    u32::try_from(now_unix.saturating_sub(1_000)).unwrap_or(u32::MAX),
                );
                Ok(Some(SwarmStats {
                    last_seen_at: 1_000,
                    discovery_peers: 3,
                    passive_hits_total: 1,
                    recent_activity_milli: decayed,
                }))
            }
        }

        let clock_val = Arc::new(AtomicU64::new(1_000));
        let clock_ref = Arc::clone(&clock_val);
        let stats_lookup = Arc::new(ClockStatsLookup {
            observed_timestamps: Mutex::new(Vec::new()),
        });

        let rows = vec![
            make_raw_row(1, "Ubuntu A", TorrentFlags::IS_SINGLE_FILE, 1, None),
            make_raw_row(2, "Ubuntu B", TorrentFlags::IS_SINGLE_FILE, 1, None),
        ];

        let engine = LinearScanEngine::with_clock(
            Arc::new(RepeatingFactory {
                rows,
                chunk_size: 4,
                scan_calls: Arc::new(AtomicUsize::new(0)),
            }),
            Arc::clone(&stats_lookup),
            nz(4),
            nz(1),
            // Advance clock on every call ONLY if engine sampled per-row (must NOT happen:
            // engine must sample once per search!).
            Arc::new(move || clock_ref.fetch_add(10, Ordering::SeqCst)),
        )
        .expect("engine");

        let hits_t0 = collect_stream(
            engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").expect("parse"),
                    include_files: false,
                    limit: None,
                    mode: SearchMode::LinearScan,
                })
                .await
                .expect("search 1"),
        )
        .await
        .expect("hits 1");
        assert_eq!(hits_t0.len(), 2);
        assert_eq!(hits_t0[0].stats.unwrap().recent_activity_milli, 1_000);
        assert_eq!(hits_t0[1].stats.unwrap().recent_activity_milli, 1_000);

        clock_val.store(1_500, Ordering::SeqCst);
        let hits_t1 = collect_stream(
            engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").expect("parse"),
                    include_files: false,
                    limit: None,
                    mode: SearchMode::LinearScan,
                })
                .await
                .expect("search 2"),
        )
        .await
        .expect("hits 2");
        assert_eq!(hits_t1.len(), 2);
        assert_eq!(hits_t1[0].stats.unwrap().recent_activity_milli, 500);
        assert_eq!(hits_t1[1].stats.unwrap().recent_activity_milli, 500);

        let observed = stats_lookup.observed_timestamps.lock().expect("lock");
        assert_eq!(observed.as_slice(), &[1_000, 1_000, 1_500, 1_500]);
    }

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

    fn seed_wal_store(
        root: &Path,
    ) -> (
        StorageConfigResolved,
        Arc<TorrentStore>,
        TorrentId,
        TorrentId,
        TorrentId,
    ) {
        let cfg = test_storage_cfg(root);
        let (store, _) = TorrentStore::open(&cfg).expect("open TorrentStore");
        let store = Arc::new(store);

        let r1 = NewTorrentRecord::new(
            v1_infohash(1),
            "Ubuntu 24.04 Desktop".to_owned(),
            2_000_000,
            StoredFilesLayout::SingleFile,
            false,
            Some("dht".to_owned()),
            1_700_000_001,
            4,
        )
        .expect("r1");
        let r2 = NewTorrentRecord::new(
            v2_infohash(2),
            "Linux ISO Collection".to_owned(),
            4_000_000,
            StoredFilesLayout::MultiFile {
                total_files: NonZeroU64::new(2).expect("nz"),
                top_files: vec![
                    TorrentFile {
                        path: "distros/ubuntu-24.04-server.iso".to_owned(),
                        size: 3_000_000,
                    },
                    TorrentFile {
                        path: "README.txt".to_owned(),
                        size: 1_000,
                    },
                ],
            },
            false,
            None,
            1_700_000_002,
            2,
        )
        .expect("r2");
        let r3 = NewTorrentRecord::new(
            InfoHash::Hybrid {
                v1: InfoHashV1::new([3u8; 20]),
                v2: InfoHashV2::new([4u8; 32]),
            },
            "Debian 12 Bookworm".to_owned(),
            1_000_000,
            StoredFilesLayout::SingleFile,
            true,
            Some("tracker".to_owned()),
            1_700_000_003,
            1,
        )
        .expect("r3");

        let persisted = store.persist_batch(&[r1, r2, r3]).expect("persist");
        assert_eq!(persisted.inserted.len(), 3);
        let (id1, _) = persisted.inserted[0];
        let (id2, _) = persisted.inserted[1];
        let (id3, _) = persisted.inserted[2];

        let r2_dht = v2_infohash(2).dht_hashes().next().expect("r2 dht hash");
        let triage = store
            .triage_batch(&[r2_dht], 1_700_000_010)
            .expect("triage passive hit");
        assert_eq!(triage.len(), 1);

        (cfg, store, id1, id2, id3)
    }

    #[tokio::test]
    async fn real_seam_wal_live_and_concurrent_offline_search() {
        let tmp = TempDir::new().expect("tempdir");
        let (cfg, store, id1, id2, id3) = seed_wal_store(tmp.path());

        let now_unix = 1_700_000_010_u64;
        let factory = Arc::new(SqliteSourceFactory::new(&cfg.metadata_db_path));

        let live_engine: Arc<dyn SearchEngine> = Arc::new(
            LinearScanEngine::with_clock(
                Arc::clone(&factory),
                Arc::new(LiveStatsLookup::new(Arc::clone(&store))),
                nz(2),
                nz(2),
                Arc::new(move || now_unix),
            )
            .expect("live engine"),
        );

        let offline_engine: Arc<dyn SearchEngine> = Arc::new(
            LinearScanEngine::new(factory, Arc::new(NoStatsLookup), nz(2), nz(2))
                .expect("offline engine"),
        );

        let live_query = ParsedQuery::parse("ubuntu OR debian").expect("parse");
        let offline_query = ParsedQuery::parse("ubuntu").expect("parse");
        let (live_res, offline_res) = tokio::join!(
            live_engine.search(SearchRequest {
                query: live_query,
                include_files: true,
                limit: None,
                mode: SearchMode::LinearScan,
            }),
            offline_engine.search(SearchRequest {
                query: offline_query,
                include_files: false,
                limit: None,
                mode: SearchMode::LinearScan,
            })
        );

        let live_hits = collect_stream(live_res.expect("live start"))
            .await
            .expect("live hits");
        let offline_hits = collect_stream(offline_res.expect("offline start"))
            .await
            .expect("offline hits");

        assert_eq!(live_hits.len(), 3);
        assert_eq!(live_hits[0].id, id1);
        assert_eq!(live_hits[0].files, Some(Vec::new()));
        assert_eq!(live_hits[0].stats.expect("live stats 1").discovery_peers, 4);

        assert_eq!(live_hits[1].id, id2);
        assert_eq!(live_hits[1].files.as_ref().map(Vec::len), Some(2));
        let stats2 = live_hits[1].stats.expect("live stats 2");
        assert_eq!(stats2.discovery_peers, 2);
        assert_eq!(stats2.passive_hits_total, 1);

        assert_eq!(live_hits[2].id, id3);
        assert!(live_hits[2].flags.is_private());
        assert!(live_hits[2].flags.contains(TorrentFlags::IS_HYBRID));
        assert_eq!(live_hits[2].stats.expect("live stats 3").discovery_peers, 1);

        assert_eq!(offline_hits.len(), 2);
        assert_eq!(offline_hits[0].id, id1);
        assert_eq!(offline_hits[0].files, None);
        assert_eq!(offline_hits[0].stats, None);
        assert_eq!(offline_hits[1].id, id2);
        assert_eq!(offline_hits[1].files, None);
        assert_eq!(offline_hits[1].stats, None);
    }

    #[tokio::test]
    async fn linear_rejects_near_before_permit_or_source_factory() {
        #[derive(Debug)]
        struct CountingFactory(Arc<AtomicUsize>);

        impl MetadataSourceFactory for CountingFactory {
            type Source = FakeChunkSource;

            fn open_source(&self) -> Result<Self::Source, StoreError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Err(StoreError::DerivedCorrupt("must not be called".to_owned()))
            }
        }

        let open_calls = Arc::new(AtomicUsize::new(0));
        let factory = Arc::new(CountingFactory(Arc::clone(&open_calls)));
        let sem = Arc::new(Semaphore::new(1));
        // Exhaust the single permit before calling `search`!
        let _held_permit = sem.clone().try_acquire_owned().expect("acquire permit");

        let engine = LinearScanEngine::with_semaphore(
            factory,
            Arc::new(NoStatsLookup),
            nz(4),
            sem,
        );

        let near_err = engine
            .search(linear_req("ubuntu AND NEAR@2(a b)"))
            .await
            .expect_err("NEAR@N must fail before permit acquisition or source open");
        assert!(matches!(
            near_err,
            SearchError::UnsupportedInLinearMode { feature: "NEAR@N" }
        ));
        assert_eq!(
            open_calls.load(Ordering::SeqCst),
            0,
            "MetadataSourceFactory must not be called on unsupported NEAR@N query"
        );
    }
}
