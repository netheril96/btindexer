//! Indexed Tantivy search execution (`IndexedStream` and `IndexedRanked`) and unified
//! [`CompositeSearchEngine`] routing across indexed and linear-scan modes.

use std::collections::HashMap;
use std::fmt;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;

use bt_config::SearchIndexConfigResolved;
use bt_store::{RawScannedRow, TorrentId};
use tantivy::collector::TopDocs;
use tantivy::columnar::Column;
use tantivy::query::{EnableScoring, Query};
use tantivy::{DocId, Searcher, TERMINATED};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

use crate::engine::{
    MetadataBatchFactory, MetadataBatchFetcher, SEARCH_CHANNEL_CAPACITY, SearchEngine,
    SearchFuture, SearchHit, SearchMode, SearchRequest, SearchStream, StatsLookup, hydrate_raw_row,
};
use crate::error::SearchError;
use crate::index::SearchIndexReader;
use crate::linear::{LinearScanEngine, default_unix_clock, validate_concurrency};
use crate::query_compiler::compile_query;

const FIELD_TORRENT_ID: &str = "torrent_id";

/// Indexed [`SearchEngine`] backed by Tantivy + sorted SQLite batch hydration.
///
/// Supports:
/// - [`SearchMode::IndexedStream`]: unranked streaming ordered by segment `min_value` with
///   per-chunk ascending [`TorrentId`] hydration (`O(hydration_batch_size)` memory).
/// - [`SearchMode::IndexedRanked`]: returns BM25 top-`K` matches sorted deterministically by
///   `(score DESC, torrent_id ASC)` with `name` field boosting.
pub struct TantivySearchEngine<F, S> {
    reader: SearchIndexReader,
    batch_factory: Arc<F>,
    stats_lookup: Arc<S>,
    concurrency_limiter: Arc<Semaphore>,
    name_boost: f32,
    default_ranked_limit: NonZeroUsize,
    max_ranked_limit: NonZeroUsize,
    hydration_batch_size: NonZeroUsize,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl<F, S> fmt::Debug for TantivySearchEngine<F, S>
where
    F: fmt::Debug,
    S: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TantivySearchEngine")
            .field("reader", &self.reader)
            .field("batch_factory", &self.batch_factory)
            .field("stats_lookup", &self.stats_lookup)
            .field("name_boost", &self.name_boost)
            .field("default_ranked_limit", &self.default_ranked_limit)
            .field("max_ranked_limit", &self.max_ranked_limit)
            .field("hydration_batch_size", &self.hydration_batch_size)
            .field(
                "available_permits",
                &self.concurrency_limiter.available_permits(),
            )
            .finish_non_exhaustive()
    }
}

impl<F, S> TantivySearchEngine<F, S> {
    /// Creates a [`TantivySearchEngine`] with its own concurrency semaphore.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::InvalidConcurrency`] if `max_concurrent_searches` exceeds
    /// [`Semaphore::MAX_PERMITS`].
    pub fn new(
        reader: SearchIndexReader,
        batch_factory: Arc<F>,
        stats_lookup: Arc<S>,
        cfg: &SearchIndexConfigResolved,
        max_concurrent_searches: NonZeroUsize,
    ) -> Result<Self, SearchError> {
        let concurrency_limiter = validate_concurrency(max_concurrent_searches)?;
        Ok(Self::with_semaphore(
            reader,
            batch_factory,
            stats_lookup,
            cfg,
            concurrency_limiter,
        ))
    }

    /// Creates a [`TantivySearchEngine`] sharing a caller-owned concurrency `semaphore`.
    #[must_use]
    pub fn with_semaphore(
        reader: SearchIndexReader,
        batch_factory: Arc<F>,
        stats_lookup: Arc<S>,
        cfg: &SearchIndexConfigResolved,
        concurrency_limiter: Arc<Semaphore>,
    ) -> Self {
        Self::with_clock_and_semaphore(
            reader,
            batch_factory,
            stats_lookup,
            cfg,
            concurrency_limiter,
            Arc::new(default_unix_clock),
        )
    }

    /// Creates a [`TantivySearchEngine`] with an injected Unix-seconds `clock` and shared `semaphore`.
    #[must_use]
    pub fn with_clock_and_semaphore(
        reader: SearchIndexReader,
        batch_factory: Arc<F>,
        stats_lookup: Arc<S>,
        cfg: &SearchIndexConfigResolved,
        concurrency_limiter: Arc<Semaphore>,
        clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> Self {
        // `SearchIndexConfigResolved.name_boost` is validated in `(0.0, 100.0]`, so `f32`
        // preserves finite positive precision for Tantivy's `BoostQuery`.
        #[allow(clippy::cast_possible_truncation)]
        let name_boost = cfg.name_boost.get() as f32;

        Self {
            reader,
            batch_factory,
            stats_lookup,
            concurrency_limiter,
            name_boost,
            default_ranked_limit: cfg.default_ranked_limit,
            max_ranked_limit: cfg.max_ranked_limit,
            hydration_batch_size: cfg.hydration_batch_size,
            clock,
        }
    }
}

enum PreparedMode {
    Stream,
    Ranked { effective_limit: NonZeroUsize },
}

impl<F, S> SearchEngine for TantivySearchEngine<F, S>
where
    F: MetadataBatchFactory,
    S: StatsLookup,
{
    fn search(&self, request: SearchRequest) -> SearchFuture<'_> {
        Box::pin(async move {
            let (prepared_mode, name_boost_opt) = match request.mode {
                SearchMode::IndexedStream => (PreparedMode::Stream, None),
                SearchMode::IndexedRanked => {
                    let effective_limit = request.limit.unwrap_or(self.default_ranked_limit);
                    if effective_limit > self.max_ranked_limit {
                        return Err(SearchError::RankedLimitExceeded {
                            requested: effective_limit.get(),
                            max: self.max_ranked_limit.get(),
                        });
                    }
                    (
                        PreparedMode::Ranked { effective_limit },
                        Some(self.name_boost),
                    )
                }
                SearchMode::LinearScan => {
                    return Err(SearchError::Tantivy(
                        tantivy::TantivyError::InvalidArgument(
                            "SearchMode::LinearScan is not supported by TantivySearchEngine"
                                .to_owned(),
                        ),
                    ));
                }
            };

            let contains_sloppy_near = request.query.contains_sloppy_near();
            let fields = self.reader.fields();
            let compiled_query = compile_query(
                &request.query,
                &fields,
                self.reader.tokenizer_config(),
                name_boost_opt,
            )?;

            let permit = self
                .concurrency_limiter
                .clone()
                .try_acquire_owned()
                .map_err(|_| SearchError::TooManyConcurrentSearches)?;

            let now_unix = (self.clock)();
            let searcher = self.reader.searcher();
            let index_dir = self.reader.dir().to_path_buf();
            let batch_factory = Arc::clone(&self.batch_factory);
            let fetcher = tokio::task::spawn_blocking(move || batch_factory.open_fetcher())
                .await
                .map_err(|_| SearchError::TaskJoin)??;

            let (tx, rx): (mpsc::Sender<Result<SearchHit, SearchError>>, SearchStream) =
                mpsc::channel(SEARCH_CHANNEL_CAPACITY);
            let stats_lookup = Arc::clone(&self.stats_lookup);
            let hydration_batch_size = self.hydration_batch_size;

            tokio::task::spawn_blocking(move || {
                run_indexed_worker(WorkerArgs {
                    mode: prepared_mode,
                    query: compiled_query.as_ref(),
                    contains_sloppy_near,
                    searcher,
                    index_dir,
                    fetcher,
                    permit,
                    stats_lookup: stats_lookup.as_ref(),
                    include_files: request.include_files,
                    stream_limit: request.limit,
                    hydration_batch_size,
                    now_unix,
                    tx: &tx,
                });
            });

            Ok(rx)
        })
    }
}

struct WorkerArgs<'a, BF, S> {
    mode: PreparedMode,
    query: &'a dyn Query,
    contains_sloppy_near: bool,
    searcher: Searcher,
    index_dir: std::path::PathBuf,
    fetcher: BF,
    permit: OwnedSemaphorePermit,
    stats_lookup: &'a S,
    include_files: bool,
    stream_limit: Option<NonZeroUsize>,
    hydration_batch_size: NonZeroUsize,
    now_unix: u64,
    tx: &'a mpsc::Sender<Result<SearchHit, SearchError>>,
}

fn run_indexed_worker<BF, S>(args: WorkerArgs<'_, BF, S>)
where
    BF: MetadataBatchFetcher,
    S: StatsLookup,
{
    // Keep `fetcher` alive until after `permit` is dropped (matching `LinearScanEngine`).
    let fetcher_guard = args.fetcher;
    let permit_guard = args.permit;
    let res = match args.mode {
        PreparedMode::Stream => run_indexed_stream(
            args.query,
            args.contains_sloppy_near,
            &args.searcher,
            &args.index_dir,
            &fetcher_guard,
            args.stats_lookup,
            args.include_files,
            args.stream_limit,
            args.hydration_batch_size,
            args.now_unix,
            args.tx,
        ),
        PreparedMode::Ranked { effective_limit } => run_indexed_ranked(
            args.query,
            &args.searcher,
            &args.index_dir,
            &fetcher_guard,
            args.stats_lookup,
            args.include_files,
            effective_limit,
            args.hydration_batch_size,
            args.now_unix,
            args.tx,
        ),
    };
    if let Err(err) = res {
        let _ = args.tx.blocking_send(Err(err));
    }
    drop(permit_guard);
}

#[allow(clippy::too_many_arguments)]
fn run_indexed_stream<BF, S>(
    query: &dyn Query,
    contains_sloppy_near: bool,
    searcher: &Searcher,
    index_dir: &Path,
    fetcher: &BF,
    stats_lookup: &S,
    include_files: bool,
    limit: Option<NonZeroUsize>,
    hydration_batch_size: NonZeroUsize,
    now_unix: u64,
    tx: &mpsc::Sender<Result<SearchHit, SearchError>>,
) -> Result<(), SearchError>
where
    BF: MetadataBatchFetcher,
    S: StatsLookup,
{
    // Tantivy 0.27's `PhraseScorer::phrase_exists` carries `left_slops` across `>= 3`-token
    // phrases when `slop > 0` unless scoring is enabled (`EnableScoring::enabled_from_searcher`).
    // Keep `EnableScoring::disabled_from_searcher` for all other queries, and still iterate via
    // `weight.scorer(seg, 1.0)` directly without `TopDocs` or `BoostQuery`.
    let scoring = if contains_sloppy_near {
        EnableScoring::enabled_from_searcher(searcher)
    } else {
        EnableScoring::disabled_from_searcher(searcher)
    };
    let weight = query.weight(scoring)?;
    let mut segments = Vec::with_capacity(searcher.segment_readers().len());
    for seg in searcher.segment_readers() {
        if seg.num_docs() == 0 {
            continue;
        }
        let col = torrent_id_fast_column(seg, index_dir)?;
        segments.push((col.min_value(), seg, col));
    }
    segments.sort_by_key(|(min_val, _, _)| *min_val);

    let mut chunk_ids = Vec::with_capacity(hydration_batch_size.get());
    let mut hits_emitted = 0_usize;

    for (_, seg, col) in segments {
        if tx.is_closed() {
            return Ok(());
        }
        let mut scorer = weight.scorer(seg, 1.0)?;
        let mut doc_id = scorer.doc();
        while doc_id != TERMINATED {
            if tx.is_closed() {
                return Ok(());
            }
            chunk_ids.push(extract_valid_torrent_id(&col, doc_id, index_dir)?);
            doc_id = scorer.advance();

            let batch_cap = limit.map_or(hydration_batch_size.get(), |lim| {
                hydration_batch_size
                    .get()
                    .min(lim.get().saturating_sub(hits_emitted))
                    .max(1)
            });
            if chunk_ids.len() >= batch_cap {
                let done = flush_stream_chunk(
                    &mut chunk_ids,
                    fetcher,
                    stats_lookup,
                    include_files,
                    limit,
                    now_unix,
                    &mut hits_emitted,
                    tx,
                )?;
                if done {
                    return Ok(());
                }
            }
        }
    }

    if !chunk_ids.is_empty() {
        let _ = flush_stream_chunk(
            &mut chunk_ids,
            fetcher,
            stats_lookup,
            include_files,
            limit,
            now_unix,
            &mut hits_emitted,
            tx,
        )?;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn flush_stream_chunk<BF, S>(
    chunk_ids: &mut Vec<TorrentId>,
    fetcher: &BF,
    stats_lookup: &S,
    include_files: bool,
    limit: Option<NonZeroUsize>,
    now_unix: u64,
    hits_emitted: &mut usize,
    tx: &mpsc::Sender<Result<SearchHit, SearchError>>,
) -> Result<bool, SearchError>
where
    BF: MetadataBatchFetcher,
    S: StatsLookup,
{
    chunk_ids.sort_unstable();
    let rows = fetcher.get_raw_by_ids(chunk_ids)?;
    chunk_ids.clear();

    for row in rows {
        if tx.is_closed() {
            return Ok(true);
        }
        let hit = hydrate_raw_row(row, include_files, stats_lookup, now_unix)?;
        if tx.blocking_send(Ok(hit)).is_err() {
            return Ok(true);
        }
        *hits_emitted += 1;
        if limit.is_some_and(|lim| *hits_emitted >= lim.get()) {
            return Ok(true);
        }
    }

    Ok(false)
}

#[allow(clippy::too_many_arguments)]
fn run_indexed_ranked<BF, S>(
    query: &dyn Query,
    searcher: &Searcher,
    index_dir: &Path,
    fetcher: &BF,
    stats_lookup: &S,
    include_files: bool,
    effective_limit: NonZeroUsize,
    hydration_batch_size: NonZeroUsize,
    now_unix: u64,
    tx: &mpsc::Sender<Result<SearchHit, SearchError>>,
) -> Result<(), SearchError>
where
    BF: MetadataBatchFetcher,
    S: StatsLookup,
{
    let top_docs = searcher.search(
        query,
        &TopDocs::with_limit(effective_limit.get()).order_by_score(),
    )?;
    if top_docs.is_empty() {
        return Ok(());
    }

    let mut cached_cols: Vec<Option<Column<u64>>> = vec![None; searcher.segment_readers().len()];
    let mut ranked = Vec::with_capacity(top_docs.len());
    for (score, addr) in top_docs {
        let seg_idx = usize::try_from(addr.segment_ord).unwrap_or(usize::MAX);
        let col = match cached_cols.get_mut(seg_idx) {
            Some(slot @ None) => {
                let loaded =
                    torrent_id_fast_column(searcher.segment_reader(addr.segment_ord), index_dir)?;
                slot.insert(loaded)
            }
            Some(Some(existing)) => existing,
            None => {
                return Err(SearchError::IndexCorrupt {
                    path: index_dir.to_path_buf(),
                    reason: format!("segment ordinal {} out of range", addr.segment_ord),
                });
            }
        };
        let tid = extract_valid_torrent_id(col, addr.doc_id, index_dir)?;
        ranked.push((score, tid));
    }
    ranked.sort_by(|(sa, ia), (sb, ib)| sb.total_cmp(sa).then_with(|| ia.cmp(ib)));

    let mut unique_ids: Vec<TorrentId> = ranked.iter().map(|(_, id)| *id).collect();
    unique_ids.sort_unstable();
    unique_ids.dedup();

    let mut rows_by_id: HashMap<TorrentId, RawScannedRow> =
        HashMap::with_capacity(unique_ids.len());
    for id_chunk in unique_ids.chunks(hydration_batch_size.get()) {
        if tx.is_closed() {
            return Ok(());
        }
        for row in fetcher.get_raw_by_ids(id_chunk)? {
            rows_by_id.insert(row.id, row);
        }
    }

    for (_, tid) in ranked {
        if tx.is_closed() {
            return Ok(());
        }
        if let Some(row) = rows_by_id.remove(&tid) {
            let hit = hydrate_raw_row(row, include_files, stats_lookup, now_unix)?;
            if tx.blocking_send(Ok(hit)).is_err() {
                return Ok(());
            }
        }
    }

    Ok(())
}

fn torrent_id_fast_column(
    seg: &tantivy::SegmentReader,
    index_dir: &Path,
) -> Result<Column<u64>, SearchError> {
    seg.fast_fields()
        .u64(FIELD_TORRENT_ID)
        .map_err(|err| SearchError::IndexCorrupt {
            path: index_dir.to_path_buf(),
            reason: format!("missing or invalid `{FIELD_TORRENT_ID}` fast field: {err}"),
        })
}

fn extract_valid_torrent_id(
    col: &Column<u64>,
    doc_id: DocId,
    index_dir: &Path,
) -> Result<TorrentId, SearchError> {
    let Some(raw) = col.first(doc_id) else {
        return Err(SearchError::IndexCorrupt {
            path: index_dir.to_path_buf(),
            reason: format!("document {doc_id} is missing `{FIELD_TORRENT_ID}` fast field value"),
        });
    };
    TorrentId::try_from_u64(raw).map_err(|_| SearchError::IndexCorrupt {
        path: index_dir.to_path_buf(),
        reason: format!("document {doc_id} has invalid `{FIELD_TORRENT_ID}` value {raw}"),
    })
}

/// Composite [`SearchEngine`] dispatching between [`TantivySearchEngine`] and [`LinearScanEngine`]
/// behind a single shared concurrency semaphore.
pub struct CompositeSearchEngine<F, L, S> {
    indexed: Option<Arc<TantivySearchEngine<F, S>>>,
    linear: Arc<LinearScanEngine<L, S>>,
}

impl<F, L, S> fmt::Debug for CompositeSearchEngine<F, L, S>
where
    F: fmt::Debug,
    L: fmt::Debug,
    S: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompositeSearchEngine")
            .field("indexed_enabled", &self.indexed.is_some())
            .field("indexed", &self.indexed)
            .field("linear", &self.linear)
            .finish()
    }
}

impl<F, L, S> CompositeSearchEngine<F, L, S> {
    /// Creates a [`CompositeSearchEngine`] with a single shared `max_concurrent_searches`
    /// concurrency semaphore across [`SearchMode::IndexedStream`], [`SearchMode::IndexedRanked`],
    /// and [`SearchMode::LinearScan`].
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::InvalidConcurrency`] if `max_concurrent_searches` exceeds
    /// [`Semaphore::MAX_PERMITS`].
    pub fn new(
        indexed_parts: Option<(SearchIndexReader, Arc<F>, &SearchIndexConfigResolved)>,
        linear_factory: Arc<L>,
        stats_lookup: Arc<S>,
        scan_chunk_size: NonZeroUsize,
        max_concurrent_searches: NonZeroUsize,
    ) -> Result<Self, SearchError> {
        let semaphore = validate_concurrency(max_concurrent_searches)?;
        let linear = Arc::new(LinearScanEngine::with_semaphore(
            linear_factory,
            Arc::clone(&stats_lookup),
            scan_chunk_size,
            Arc::clone(&semaphore),
        ));
        let indexed = indexed_parts.map(|(reader, batch_factory, search_cfg)| {
            Arc::new(TantivySearchEngine::with_semaphore(
                reader,
                batch_factory,
                stats_lookup,
                search_cfg,
                semaphore,
            ))
        });
        Ok(Self { indexed, linear })
    }
}

impl<F, L, S> SearchEngine for CompositeSearchEngine<F, L, S>
where
    F: MetadataBatchFactory,
    L: crate::engine::MetadataSourceFactory,
    S: StatsLookup,
{
    fn search(&self, request: SearchRequest) -> SearchFuture<'_> {
        match request.mode {
            SearchMode::LinearScan => self.linear.search(request),
            SearchMode::IndexedStream | SearchMode::IndexedRanked => match self.indexed {
                Some(ref engine) => engine.search(request),
                None => Box::pin(async { Err(SearchError::SearchIndexDisabled) }),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::num::NonZeroU64;
    use std::sync::Mutex;
    use std::time::Duration;

    use bt_config::{
        FjallConfigResolved, MemorySizeMb, PositiveF64, SqliteConfigResolved, SqlitePageSize,
        SqliteSynchronous, StorageConfigResolved, TriageCacheConfigResolved,
    };
    use bt_protocol::infohash::{InfoHash, InfoHashV1};
    use bt_protocol::metainfo::TorrentFile;
    use bt_store::{
        BackfillCancellation, NewTorrentRecord, PreparedAppend, SqliteMetadataStore, StoreError,
        StoredFilesLayout, SwarmStats, compress_files,
    };
    use tantivy::TantivyDocument;
    use tempfile::TempDir;

    use super::*;
    use crate::engine::{
        MetadataChunkSource, MetadataSourceFactory, NoStatsLookup, SqliteSourceFactory,
    };
    use crate::index::{
        CURRENT_SCHEMA_VERSION, IndexCommitPayload, SearchIndexWriter, build_schema,
    };
    use crate::indexer::{RebuildSearchMode, rebuild_search_index};
    use crate::query::{ParsedQuery, QueryExpr, QueryField};
    use crate::tokenizer::{
        CURRENT_TOKENIZER_VERSION, TokenizeMode, TokenizerConfig, tokenize_query_term,
        tokenize_text,
    };

    fn nz(v: usize) -> NonZeroUsize {
        NonZeroUsize::new(v).expect("non-zero")
    }

    fn test_storage_cfg(root: &Path) -> StorageConfigResolved {
        StorageConfigResolved {
            data_dir: root.to_path_buf(),
            metadata_db_path: root.join("metadata.db"),
            derived_dir: root.join("derived"),
            search_index_dir: root.join("search_index"),
            sqlite: SqliteConfigResolved {
                page_size: SqlitePageSize::B4096,
                synchronous: SqliteSynchronous::Normal,
                persist_batch_size: nz(100),
                persist_batch_interval: Duration::from_secs(1),
                wal_checkpoint_interval: Duration::from_secs(60),
            },
            fjall: FjallConfigResolved {
                cache_size: MemorySizeMb::new(8, "storage.fjall.cache_size").unwrap(),
                write_buffer_size: MemorySizeMb::new(8, "storage.fjall.write_buffer_size").unwrap(),
                compaction_workers: nz(1),
                stats_flush_interval: Duration::from_secs(60),
            },
            triage_cache: TriageCacheConfigResolved {
                memory_size: MemorySizeMb::new(1, "storage.triage_cache.memory_size").unwrap(),
            },
        }
    }

    fn test_search_cfg(
        default_ranked_limit: usize,
        max_ranked_limit: usize,
        hydration_batch_size: usize,
    ) -> SearchIndexConfigResolved {
        SearchIndexConfigResolved {
            writer_memory_mb: MemorySizeMb::new(16, "search.writer_memory_mb").unwrap(),
            merge_threads: nz(1),
            commit_batch_size: nz(100),
            commit_interval: Duration::from_secs(60),
            rebuild_commit_batch_size: nz(1_000),
            max_indexed_name_tokens: nz(256),
            max_indexed_file_tokens: nz(2_048),
            max_token_bytes: nz(64),
            name_boost: PositiveF64::new(2.5, "search.name_boost").unwrap(),
            default_ranked_limit: nz(default_ranked_limit),
            max_ranked_limit: nz(max_ranked_limit),
            hydration_batch_size: nz(hydration_batch_size),
        }
    }

    fn make_record(
        idx: u64,
        name: &str,
        file_paths: &[&str],
    ) -> (NewTorrentRecord, Option<Vec<u8>>) {
        let mut hash = [0_u8; 20];
        hash[0..8].copy_from_slice(&idx.to_be_bytes());
        let info_hash = InfoHash::V1(InfoHashV1::new(hash));
        if file_paths.is_empty() {
            let rec = NewTorrentRecord::new(
                info_hash,
                name.to_owned(),
                1_024 + idx,
                StoredFilesLayout::SingleFile,
                false,
                None,
                1_700_000_000 + idx,
                u32::try_from(idx).unwrap_or(1),
            )
            .unwrap();
            (rec, None)
        } else {
            let files: Vec<TorrentFile> = file_paths
                .iter()
                .enumerate()
                .map(|(i, p)| TorrentFile {
                    path: (*p).to_owned(),
                    size: 10_000 - u64::try_from(i).unwrap_or(0) * 10,
                })
                .collect();
            let blob = compress_files(&files).expect("compress files");
            let total_size = files.iter().map(|f| f.size).sum();
            let rec = NewTorrentRecord::new(
                info_hash,
                name.to_owned(),
                total_size,
                StoredFilesLayout::MultiFile {
                    total_files: NonZeroU64::new(u64::try_from(files.len()).unwrap()).unwrap(),
                    top_files: files,
                },
                false,
                None,
                1_700_000_000 + idx,
                u32::try_from(idx).unwrap_or(1),
            )
            .unwrap();
            (rec, Some(blob))
        }
    }

    fn seed_sqlite_and_rebuild(
        tmp: &TempDir,
        search_cfg: &SearchIndexConfigResolved,
        docs: &[(&str, &[&str])],
    ) -> (StorageConfigResolved, SearchIndexReader) {
        let storage_cfg = test_storage_cfg(tmp.path());
        let mut store =
            SqliteMetadataStore::open(&storage_cfg.metadata_db_path, &storage_cfg.sqlite)
                .expect("open sqlite");
        let items: Vec<_> = docs
            .iter()
            .enumerate()
            .map(|(i, (name, files))| make_record(u64::try_from(i + 1).unwrap(), name, files))
            .collect();
        let prepared: Vec<_> = items
            .iter()
            .map(|(rec, blob)| PreparedAppend::new(rec, blob.as_deref()).unwrap())
            .collect();
        store.append_batch(&prepared).expect("append batch");
        drop(store);

        rebuild_search_index(
            &storage_cfg,
            search_cfg,
            RebuildSearchMode::Fresh,
            &BackfillCancellation::new(),
        )
        .expect("rebuild");
        let reader = SearchIndexReader::open_existing(
            &storage_cfg.search_index_dir,
            search_cfg,
            u64::try_from(docs.len()).unwrap(),
        )
        .expect("open reader");
        (storage_cfg, reader)
    }

    async fn collect_hits(mut rx: SearchStream) -> Result<Vec<SearchHit>, SearchError> {
        let mut out = Vec::new();
        while let Some(item) = rx.recv().await {
            out.push(item?);
        }
        Ok(out)
    }

    struct BlockingLinearSource {
        barrier: Arc<std::sync::Barrier>,
    }

    impl MetadataChunkSource for BlockingLinearSource {
        fn scan_chunk(
            &self,
            _after_id: Option<TorrentId>,
            _limit: NonZeroUsize,
        ) -> Result<Vec<RawScannedRow>, StoreError> {
            self.barrier.wait();
            Ok(Vec::new())
        }
    }

    struct BlockingLinearFactory {
        barrier: Arc<std::sync::Barrier>,
    }

    impl MetadataSourceFactory for BlockingLinearFactory {
        type Source = BlockingLinearSource;
        fn open_source(&self) -> Result<Self::Source, StoreError> {
            Ok(BlockingLinearSource {
                barrier: Arc::clone(&self.barrier),
            })
        }
    }

    struct BlockingBatchFetcher {
        inner: bt_store::SqliteMetadataReader,
        barrier: Arc<std::sync::Barrier>,
        block_once: Arc<std::sync::atomic::AtomicBool>,
    }

    impl MetadataBatchFetcher for BlockingBatchFetcher {
        fn get_raw_by_ids(&self, ids: &[TorrentId]) -> Result<Vec<RawScannedRow>, StoreError> {
            if self
                .block_once
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                self.barrier.wait();
            }
            self.inner.get_raw_by_ids(ids)
        }
    }

    struct BlockingBatchFactory {
        inner: Arc<SqliteSourceFactory>,
        barrier: Arc<std::sync::Barrier>,
        block_once: Arc<std::sync::atomic::AtomicBool>,
    }

    impl MetadataBatchFactory for BlockingBatchFactory {
        type Fetcher = BlockingBatchFetcher;
        fn open_fetcher(&self) -> Result<Self::Fetcher, StoreError> {
            Ok(BlockingBatchFetcher {
                inner: self.inner.open_fetcher()?,
                barrier: Arc::clone(&self.barrier),
                block_once: Arc::clone(&self.block_once),
            })
        }
    }

    struct RecordingBatchFactory {
        inner: SqliteSourceFactory,
        batch_sizes: Arc<Mutex<Vec<usize>>>,
        omit_id: Option<u64>,
    }

    struct RecordingFetcher {
        inner: bt_store::SqliteMetadataReader,
        batch_sizes: Arc<Mutex<Vec<usize>>>,
        omit_id: Option<u64>,
    }

    impl MetadataBatchFetcher for RecordingFetcher {
        fn get_raw_by_ids(&self, ids: &[TorrentId]) -> Result<Vec<RawScannedRow>, StoreError> {
            self.batch_sizes.lock().unwrap().push(ids.len());
            let filtered: Vec<TorrentId> = ids
                .iter()
                .copied()
                .filter(|id| Some(id.get()) != self.omit_id)
                .collect();
            self.inner.get_raw_by_ids(&filtered)
        }
    }

    impl MetadataBatchFactory for RecordingBatchFactory {
        type Fetcher = RecordingFetcher;
        fn open_fetcher(&self) -> Result<Self::Fetcher, StoreError> {
            Ok(RecordingFetcher {
                inner: self.inner.open_fetcher()?,
                batch_sizes: Arc::clone(&self.batch_sizes),
                omit_id: self.omit_id,
            })
        }
    }

    struct FixedStatsLookup;

    impl StatsLookup for FixedStatsLookup {
        fn get_live_stats(
            &self,
            id: TorrentId,
            now_unix: u64,
        ) -> Result<Option<SwarmStats>, StoreError> {
            Ok(Some(SwarmStats {
                last_seen_at: now_unix,
                discovery_peers: u32::try_from(id.get()).unwrap_or(0),
                passive_hits_total: 7,
                recent_activity_milli: 500,
            }))
        }
    }

    #[tokio::test]
    async fn pre_stream_validation_errors_fail_fast() {
        let tmp = TempDir::new().expect("tempdir");
        let search_cfg = test_search_cfg(2, 3, 16);
        let (storage_cfg, reader) =
            seed_sqlite_and_rebuild(&tmp, &search_cfg, &[("Ubuntu 24.04", &[]), ("---", &[])]);

        let sqlite_factory = Arc::new(SqliteSourceFactory::new(&storage_cfg.metadata_db_path));
        let engine = CompositeSearchEngine::new(
            Some((reader, Arc::clone(&sqlite_factory), &search_cfg)),
            Arc::clone(&sqlite_factory),
            Arc::new(NoStatsLookup),
            nz(100),
            nz(1),
        )
        .expect("composite engine");

        // 1. Punctuation-only fails BEFORE `Ok(rx)` in indexed modes, succeeds in `LinearScan`.
        for mode in [SearchMode::IndexedStream, SearchMode::IndexedRanked] {
            let err = engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("---").unwrap(),
                    include_files: false,
                    limit: None,
                    mode,
                })
                .await
                .unwrap_err();
            assert!(matches!(err, SearchError::UnindexableQueryTerm { .. }));
        }
        let linear_hits = collect_hits(
            engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("---").unwrap(),
                    include_files: false,
                    limit: None,
                    mode: SearchMode::LinearScan,
                })
                .await
                .expect("linear succeeds"),
        )
        .await
        .unwrap();
        assert_eq!(linear_hits.len(), 1);
        assert_eq!(linear_hits[0].id.get(), 2);

        // 2. Complex CJK query exceeding MAX_COMPILED_CLAUSES fails BEFORE `Ok(rx)`.
        // `1026` Hiragana chars -> `513` Mode-A strided bigrams x 2 fields = `1026 > 1024` clauses.
        let huge_cjk = "あ".repeat(1026);
        let complex_err = engine
            .search(SearchRequest {
                query: ParsedQuery::parse(&huge_cjk).unwrap(),
                include_files: false,
                limit: None,
                mode: SearchMode::IndexedStream,
            })
            .await
            .unwrap_err();
        assert!(matches!(
            complex_err,
            SearchError::QueryTooComplex {
                clauses: 1026,
                max: 1024
            }
        ));

        // 3. Ranked limit > max_ranked_limit fails BEFORE `Ok(rx)`.
        let ranked_err = engine
            .search(SearchRequest {
                query: ParsedQuery::parse("ubuntu").unwrap(),
                include_files: false,
                limit: Some(nz(4)),
                mode: SearchMode::IndexedRanked,
            })
            .await
            .unwrap_err();
        assert!(matches!(
            ranked_err,
            SearchError::RankedLimitExceeded {
                requested: 4,
                max: 3
            }
        ));

        // 4. CompositeSearchEngine with `indexed: None` fails fast with `SearchIndexDisabled`.
        let disabled_engine: CompositeSearchEngine<
            SqliteSourceFactory,
            SqliteSourceFactory,
            NoStatsLookup,
        > = CompositeSearchEngine::new(
            None,
            Arc::clone(&sqlite_factory),
            Arc::new(NoStatsLookup),
            nz(100),
            nz(1),
        )
        .expect("disabled composite");
        for mode in [SearchMode::IndexedStream, SearchMode::IndexedRanked] {
            let err = disabled_engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").unwrap(),
                    include_files: false,
                    limit: None,
                    mode,
                })
                .await
                .unwrap_err();
            assert!(matches!(err, SearchError::SearchIndexDisabled));
        }
    }

    #[tokio::test]
    async fn shared_semaphore_bounds_concurrency_across_all_modes() {
        let tmp = TempDir::new().expect("tempdir");
        let search_cfg = test_search_cfg(2, 3, 16);
        let (storage_cfg, reader) =
            seed_sqlite_and_rebuild(&tmp, &search_cfg, &[("Ubuntu 24.04", &[])]);
        let sqlite_factory = Arc::new(SqliteSourceFactory::new(&storage_cfg.metadata_db_path));

        // Hold sole permit via `LinearScan` -> both indexed modes fail fast.
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let shared_engine = CompositeSearchEngine::new(
            Some((reader, Arc::clone(&sqlite_factory), &search_cfg)),
            Arc::new(BlockingLinearFactory {
                barrier: Arc::clone(&barrier),
            }),
            Arc::new(NoStatsLookup),
            nz(10),
            nz(1),
        )
        .expect("shared engine");

        let held_rx = shared_engine
            .search(SearchRequest {
                query: ParsedQuery::parse("ubuntu").unwrap(),
                include_files: false,
                limit: None,
                mode: SearchMode::LinearScan,
            })
            .await
            .expect("acquires sole permit");
        for mode in [SearchMode::IndexedStream, SearchMode::IndexedRanked] {
            let err = shared_engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").unwrap(),
                    include_files: false,
                    limit: None,
                    mode,
                })
                .await
                .unwrap_err();
            assert!(matches!(err, SearchError::TooManyConcurrentSearches));
        }
        barrier.wait();
        let _ = collect_hits(held_rx).await.unwrap();

        // Hold sole permit via `IndexedStream` -> `LinearScan` and `IndexedRanked` fail fast.
        let batch_barrier = Arc::new(std::sync::Barrier::new(2));
        let shared_engine_2 = CompositeSearchEngine::new(
            Some((
                searcher_reader_from_dir(&storage_cfg.search_index_dir, &search_cfg),
                Arc::new(BlockingBatchFactory {
                    inner: Arc::clone(&sqlite_factory),
                    barrier: Arc::clone(&batch_barrier),
                    block_once: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                }),
                &search_cfg,
            )),
            Arc::clone(&sqlite_factory),
            Arc::new(NoStatsLookup),
            nz(10),
            nz(1),
        )
        .expect("shared engine 2");

        let held_stream = shared_engine_2
            .search(SearchRequest {
                query: ParsedQuery::parse("ubuntu").unwrap(),
                include_files: false,
                limit: None,
                mode: SearchMode::IndexedStream,
            })
            .await
            .expect("acquires sole permit via IndexedStream");
        for mode in [SearchMode::LinearScan, SearchMode::IndexedRanked] {
            let err = shared_engine_2
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").unwrap(),
                    include_files: false,
                    limit: None,
                    mode,
                })
                .await
                .unwrap_err();
            assert!(matches!(err, SearchError::TooManyConcurrentSearches));
        }
        batch_barrier.wait();
        let _ = collect_hits(held_stream).await.unwrap();

        // Permit released -> `IndexedRanked` succeeds.
        let ok_hits = collect_hits(
            shared_engine_2
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").unwrap(),
                    include_files: false,
                    limit: None,
                    mode: SearchMode::IndexedRanked,
                })
                .await
                .expect("permit released"),
        )
        .await
        .unwrap();
        assert_eq!(ok_hits.len(), 1);
    }

    fn searcher_reader_from_dir(dir: &Path, cfg: &SearchIndexConfigResolved) -> SearchIndexReader {
        SearchIndexReader::open_existing(dir, cfg, 100).expect("open reader")
    }

    fn seed_two_segment_index(
        storage_cfg: &StorageConfigResolved,
        search_cfg: &SearchIndexConfigResolved,
    ) -> SearchIndexReader {
        let mut store =
            SqliteMetadataStore::open(&storage_cfg.metadata_db_path, &storage_cfg.sqlite)
                .expect("open sqlite");
        let docs = [
            ("Ubuntu 1", vec!["u1.iso"]),
            ("Ubuntu 2", vec!["u2.iso"]),
            ("Ubuntu 3", vec!["u3.iso"]),
            ("Ubuntu 4", vec!["u4.iso"]),
            ("Ubuntu 5", vec!["u5.iso"]),
            ("Ubuntu 6", vec!["u6.iso"]),
        ];
        let items: Vec<_> = docs
            .iter()
            .enumerate()
            .map(|(i, (n, f))| make_record(u64::try_from(i + 1).unwrap(), n, f))
            .collect();
        let prepared: Vec<_> = items
            .iter()
            .map(|(r, b)| PreparedAppend::new(r, b.as_deref()).unwrap())
            .collect();
        store.append_batch(&prepared).unwrap();
        drop(store);

        let mut writer =
            SearchIndexWriter::open_or_create(&storage_cfg.search_index_dir, search_cfg, 10)
                .unwrap();
        writer.set_no_merge_policy();
        for group in [[4_u64, 5, 6], [1_u64, 2, 3]] {
            for idx in group {
                writer
                    .add_torrent(
                        TorrentId::try_from_u64(idx).unwrap(),
                        docs[usize::try_from(idx - 1).unwrap()].0,
                        &[TorrentFile {
                            path: format!("u{idx}.iso"),
                            size: 1_000,
                        }],
                    )
                    .unwrap();
            }
            writer.commit_with_watermark(6).unwrap();
        }
        writer.wait_merging_threads().unwrap();

        let reader =
            SearchIndexReader::open_existing(&storage_cfg.search_index_dir, search_cfg, 6).unwrap();
        assert_eq!(reader.stats_snapshot().unwrap().segments, 2);
        reader
    }

    #[tokio::test]
    async fn indexed_stream_orders_segments_hydrates_chunks_counts_deleted_limit_and_stats() {
        let tmp = TempDir::new().expect("tempdir");
        let search_cfg = test_search_cfg(10, 100, 2);
        let storage_cfg = test_storage_cfg(tmp.path());
        let reader = seed_two_segment_index(&storage_cfg, &search_cfg);

        let batch_sizes = Arc::new(Mutex::new(Vec::new()));
        let factory = Arc::new(RecordingBatchFactory {
            inner: SqliteSourceFactory::new(&storage_cfg.metadata_db_path),
            batch_sizes: Arc::clone(&batch_sizes),
            omit_id: Some(1),
        });
        let engine = TantivySearchEngine::with_clock_and_semaphore(
            reader,
            factory,
            Arc::new(FixedStatsLookup),
            &search_cfg,
            Arc::new(Semaphore::new(2)),
            Arc::new(|| 1_700_000_999),
        );

        let all_hits = collect_hits(
            engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").unwrap(),
                    include_files: true,
                    limit: None,
                    mode: SearchMode::IndexedStream,
                })
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let ids: Vec<u64> = all_hits.iter().map(|h| h.id.get()).collect();
        assert_eq!(ids, vec![2, 3, 4, 5, 6]);
        assert!(batch_sizes.lock().unwrap().iter().all(|&sz| sz <= 2));
        assert!(all_hits[0].files.as_ref().is_some_and(|f| f.len() == 1));
        assert_eq!(all_hits[0].stats.unwrap().discovery_peers, 2);
        assert_eq!(all_hits[0].stats.unwrap().last_seen_at, 1_700_000_999);

        let limited = collect_hits(
            engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").unwrap(),
                    include_files: false,
                    limit: Some(nz(2)),
                    mode: SearchMode::IndexedStream,
                })
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let limited_ids: Vec<u64> = limited.iter().map(|h| h.id.get()).collect();
        assert_eq!(limited_ids, vec![2, 3]);
        assert!(limited.iter().all(|h| h.files.is_none()));

        let rx_drop = engine
            .search(SearchRequest {
                query: ParsedQuery::parse("ubuntu").unwrap(),
                include_files: false,
                limit: None,
                mode: SearchMode::IndexedStream,
            })
            .await
            .unwrap();
        drop(rx_drop);
    }

    #[tokio::test]
    async fn indexed_ranked_applies_name_boost_deterministic_ties_and_default_limit() {
        let tmp = TempDir::new().expect("tempdir");
        let search_cfg = test_search_cfg(2, 10, 16);
        let docs: &[(&str, &[&str])] = &[
            ("Archive Pack 1", &["ubuntu.iso"]), // ID 1: files-only match
            ("Ubuntu", &[]),                     // ID 2: name match (ranks highest via name_boost)
            ("Ubuntu", &[]), // ID 3: identical doc -> ties with ID 2, must come AFTER ID 2!
        ];
        let (storage_cfg, reader) = seed_sqlite_and_rebuild(&tmp, &search_cfg, docs);
        let factory = Arc::new(SqliteSourceFactory::new(&storage_cfg.metadata_db_path));
        let engine =
            TantivySearchEngine::new(reader, factory, Arc::new(NoStatsLookup), &search_cfg, nz(2))
                .unwrap();

        // Explicit `limit = 3` returns all 3: name matches [2, 3] before files-only [1], with tie
        // [2, 3] strictly ascending by `torrent_id`.
        let hits = collect_hits(
            engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").unwrap(),
                    include_files: false,
                    limit: Some(nz(3)),
                    mode: SearchMode::IndexedRanked,
                })
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let ids: Vec<u64> = hits.iter().map(|h| h.id.get()).collect();
        assert_eq!(ids, vec![2, 3, 1]);

        // `limit: None` defaults to `default_ranked_limit = 2`.
        let default_hits = collect_hits(
            engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").unwrap(),
                    include_files: false,
                    limit: None,
                    mode: SearchMode::IndexedRanked,
                })
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let default_ids: Vec<u64> = default_hits.iter().map(|h| h.id.get()).collect();
        assert_eq!(default_ids, vec![2, 3]);
    }

    #[tokio::test]
    async fn open_fetcher_failure_fails_before_stream_and_releases_permit() {
        struct TwoOpenBatchFactory {
            inner: SqliteSourceFactory,
            calls: std::sync::atomic::AtomicUsize,
        }
        impl MetadataBatchFactory for TwoOpenBatchFactory {
            type Fetcher = bt_store::SqliteMetadataReader;
            fn open_fetcher(&self) -> Result<Self::Fetcher, StoreError> {
                if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    return Err(StoreError::NotFound(
                        self.inner.metadata_db_path().to_path_buf(),
                    ));
                }
                self.inner.open_fetcher()
            }
        }

        let tmp = TempDir::new().expect("tempdir");
        let search_cfg = test_search_cfg(10, 100, 16);
        let (storage_cfg, reader) =
            seed_sqlite_and_rebuild(&tmp, &search_cfg, &[("Ubuntu 24.04", &[])]);

        let engine = TantivySearchEngine::new(
            reader,
            Arc::new(TwoOpenBatchFactory {
                inner: SqliteSourceFactory::new(&storage_cfg.metadata_db_path),
                calls: std::sync::atomic::AtomicUsize::new(0),
            }),
            Arc::new(NoStatsLookup),
            &search_cfg,
            nz(1),
        )
        .unwrap();

        let err = engine
            .search(SearchRequest {
                query: ParsedQuery::parse("ubuntu").unwrap(),
                include_files: false,
                limit: None,
                mode: SearchMode::IndexedStream,
            })
            .await
            .unwrap_err();
        assert!(matches!(err, SearchError::Store(StoreError::NotFound(_))));

        // Sole permit was released -> next search succeeds.
        let hits = collect_hits(
            engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").unwrap(),
                    include_files: false,
                    limit: None,
                    mode: SearchMode::IndexedRanked,
                })
                .await
                .expect("permit released after open_fetcher failure"),
        )
        .await
        .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id.get(), 1);
    }

    #[tokio::test]
    async fn indexed_ranked_reverse_segment_tie_breaker_multi_chunk_and_missing_row_hydration() {
        let tmp = TempDir::new().expect("tempdir");
        let search_cfg = test_search_cfg(10, 100, 2);
        let storage_cfg = test_storage_cfg(tmp.path());

        // Seed 5 torrents in SQLite (IDs 1..=5).
        let mut store =
            SqliteMetadataStore::open(&storage_cfg.metadata_db_path, &storage_cfg.sqlite)
                .expect("open sqlite");
        let docs = [
            ("Ubuntu Tie", vec!["f1.iso"]),
            ("Ubuntu Tie", vec!["f2.iso"]),
            ("Ubuntu Tie", vec!["f3.iso"]),
            ("Ubuntu Tie", vec!["f4.iso"]),
            ("Ubuntu Tie", vec!["f5.iso"]),
        ];
        let items: Vec<_> = docs
            .iter()
            .enumerate()
            .map(|(i, (n, f))| make_record(u64::try_from(i + 1).unwrap(), n, f))
            .collect();
        let prepared: Vec<_> = items
            .iter()
            .map(|(r, b)| PreparedAppend::new(r, b.as_deref()).unwrap())
            .collect();
        store.append_batch(&prepared).unwrap();
        drop(store);

        // Build 2 segments in reverse `torrent_id` order under `NoMergePolicy`:
        // Segment 0 = [5, 3], Segment 1 = [4, 2, 1], so raw `TopDocs` returns reverse order and
        // only the explicit `torrent_id ASC` tie-breaker yields [1, 2, 4, 5] (with 3 omitted).
        let mut writer =
            SearchIndexWriter::open_or_create(&storage_cfg.search_index_dir, &search_cfg, 10)
                .unwrap();
        writer.set_no_merge_policy();
        for group in [vec![5_u64, 3], vec![4_u64, 2, 1]] {
            for idx in group {
                writer
                    .add_torrent(
                        TorrentId::try_from_u64(idx).unwrap(),
                        "Ubuntu Tie",
                        &[TorrentFile {
                            path: format!("f{idx}.iso"),
                            size: 1_000,
                        }],
                    )
                    .unwrap();
            }
            writer.commit_with_watermark(5).unwrap();
        }
        writer.wait_merging_threads().unwrap();

        let reader =
            SearchIndexReader::open_existing(&storage_cfg.search_index_dir, &search_cfg, 5)
                .unwrap();
        let batch_sizes = Arc::new(Mutex::new(Vec::new()));
        let factory = Arc::new(RecordingBatchFactory {
            inner: SqliteSourceFactory::new(&storage_cfg.metadata_db_path),
            batch_sizes: Arc::clone(&batch_sizes),
            omit_id: Some(3),
        });
        let engine = TantivySearchEngine::with_clock_and_semaphore(
            reader,
            factory,
            Arc::new(FixedStatsLookup),
            &search_cfg,
            Arc::new(Semaphore::new(2)),
            Arc::new(|| 1_700_000_888),
        );

        let hits = collect_hits(
            engine
                .search(SearchRequest {
                    query: ParsedQuery::parse("ubuntu").unwrap(),
                    include_files: true,
                    limit: Some(nz(5)),
                    mode: SearchMode::IndexedRanked,
                })
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let ids: Vec<u64> = hits.iter().map(|h| h.id.get()).collect();
        assert_eq!(ids, vec![1, 2, 4, 5]);
        assert!(batch_sizes.lock().unwrap().len() >= 3);
        assert!(batch_sizes.lock().unwrap().iter().all(|&sz| sz <= 2));
        assert!(
            hits.iter()
                .all(|h| h.files.as_ref().is_some_and(|f| f.len() == 1))
        );
        assert_eq!(hits[0].stats.unwrap().discovery_peers, 1);
        assert_eq!(hits[0].stats.unwrap().last_seen_at, 1_700_000_888);
    }

    #[tokio::test]
    async fn indexed_modes_fail_closed_on_invalid_fast_field_torrent_id() {
        let tmp = TempDir::new().expect("tempdir");
        let search_cfg = test_search_cfg(10, 100, 16);

        for (case_idx, invalid_id) in [None, Some(0_u64), Some((i64::MAX as u64) + 1)]
            .into_iter()
            .enumerate()
        {
            let sub = tmp.path().join(format!("corrupt_{case_idx}"));
            let idx_dir = sub.join("search_index");
            fs_create_dir_all(&idx_dir);
            let (schema, fields) = build_schema();
            let index = tantivy::Index::create_in_dir(&idx_dir, schema).unwrap();
            let mut w = index.writer::<TantivyDocument>(20_000_000).unwrap();
            let mut doc = TantivyDocument::new();
            doc.add_pre_tokenized_text(
                fields.name,
                crate::tokenizer::build_pre_tokenized_name(
                    "ubuntu",
                    &TokenizerConfig::from(&search_cfg),
                ),
            );
            doc.add_pre_tokenized_text(
                fields.files,
                crate::tokenizer::build_pre_tokenized_files(
                    &[],
                    &TokenizerConfig::from(&search_cfg),
                ),
            );
            if let Some(raw) = invalid_id {
                doc.add_u64(fields.torrent_id, raw);
            }
            w.add_document(doc).unwrap();
            let payload = IndexCommitPayload {
                schema_version: CURRENT_SCHEMA_VERSION,
                tokenizer_version: CURRENT_TOKENIZER_VERSION,
                max_name_tokens: search_cfg.max_indexed_name_tokens.get(),
                max_file_tokens: search_cfg.max_indexed_file_tokens.get(),
                max_token_bytes: search_cfg.max_token_bytes.get(),
                last_indexed_id: 1,
            };
            let mut prep = w.prepare_commit().unwrap();
            prep.set_payload(&serde_json::to_string(&payload).unwrap());
            prep.commit().unwrap();
            w.wait_merging_threads().unwrap();

            let db_path = sub.join("metadata.db");
            let _store =
                SqliteMetadataStore::open(&db_path, &test_storage_cfg(&sub).sqlite).unwrap();
            let reader = SearchIndexReader::open_existing(&idx_dir, &search_cfg, 10).unwrap();
            let engine = TantivySearchEngine::new(
                reader,
                Arc::new(SqliteSourceFactory::new(&db_path)),
                Arc::new(NoStatsLookup),
                &search_cfg,
                nz(2),
            )
            .unwrap();

            for mode in [SearchMode::IndexedStream, SearchMode::IndexedRanked] {
                let err = collect_hits(
                    engine
                        .search(SearchRequest {
                            query: ParsedQuery::parse("ubuntu").unwrap(),
                            include_files: false,
                            limit: None,
                            mode,
                        })
                        .await
                        .unwrap(),
                )
                .await
                .unwrap_err();
                assert!(
                    matches!(err, SearchError::IndexCorrupt { .. }),
                    "expected IndexCorrupt for id={invalid_id:?} in {mode:?}, got {err:?}"
                );
            }
        }
    }

    fn fs_create_dir_all(p: &Path) {
        std::fs::create_dir_all(p).expect("mkdir");
    }

    // --- Seeded SplitMix64 Differential Test ---

    struct SplitMix64(u64);

    impl SplitMix64 {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        fn gen_range(&mut self, bound: usize) -> usize {
            usize::try_from(self.next_u64() % u64::try_from(bound).unwrap()).unwrap()
        }
    }

    struct RefDoc {
        name_positions: HashMap<String, Vec<usize>>,
        component_positions: Vec<HashMap<String, Vec<usize>>>,
    }

    impl RefDoc {
        fn build_positions(
            tokens: &[crate::tokenizer::EmittedToken],
        ) -> HashMap<String, Vec<usize>> {
            let mut map: HashMap<String, Vec<usize>> = HashMap::new();
            for tok in tokens {
                map.entry(tok.text.clone()).or_default().push(tok.position);
            }
            map
        }

        fn from_torrent(name: &str, files: &[&str], cfg: &TokenizerConfig) -> Self {
            let mut name_tokens =
                tokenize_text(name, TokenizeMode::Index, cfg).expect("index tokenize name");
            name_tokens.truncate(cfg.max_name_tokens.get());
            let name_positions = Self::build_positions(&name_tokens);

            let mut component_positions = Vec::new();
            let mut seen = HashSet::new();
            let mut total_emitted = 0_usize;
            for path in files {
                for comp in path.split('/').filter(|c| !c.is_empty()) {
                    if !seen.insert(comp) {
                        continue;
                    }
                    let budget = cfg.max_file_tokens.get().saturating_sub(total_emitted);
                    if budget == 0 {
                        break;
                    }
                    let mut toks =
                        tokenize_text(comp, TokenizeMode::Index, cfg).expect("index tokenize comp");
                    toks.truncate(budget);
                    total_emitted += toks.len();
                    if !toks.is_empty() {
                        component_positions.push(Self::build_positions(&toks));
                    }
                }
            }

            Self {
                name_positions,
                component_positions,
            }
        }

        fn matches_field_phrase(
            positions_map: &HashMap<String, Vec<usize>>,
            query_tokens: &[crate::tokenizer::EmittedToken],
        ) -> bool {
            let Some(first) = query_tokens.first() else {
                return false;
            };
            let Some(starts) = positions_map.get(&first.text) else {
                return false;
            };
            if query_tokens.len() == 1 {
                return !starts.is_empty();
            }
            let base_q_pos = first.position;
            starts.iter().any(|&start_doc_pos| {
                query_tokens[1..].iter().all(|qt| {
                    let delta = qt.position - base_q_pos;
                    positions_map
                        .get(&qt.text)
                        .is_some_and(|ps| ps.binary_search(&(start_doc_pos + delta)).is_ok())
                })
            })
        }

        fn matches_sloppy_phrase(
            positions_map: &HashMap<String, Vec<usize>>,
            query_tokens: &[(usize, String)],
            slop: u32,
        ) -> bool {
            if query_tokens.is_empty() {
                return false;
            }
            let mut postings: Vec<(isize, &[usize])> = Vec::with_capacity(query_tokens.len());
            for (q_pos, text) in query_tokens {
                let Some(ps) = positions_map.get(text) else {
                    return false;
                };
                postings.push((isize::try_from(*q_pos).expect("fits in isize"), ps.as_slice()));
            }
            let mut used_doc_positions = Vec::with_capacity(postings.len());
            Self::search_sloppy_match(
                &postings,
                0,
                isize::MAX,
                isize::MIN,
                isize::try_from(slop).expect("slop fits"),
                &mut used_doc_positions,
            )
        }

        fn search_sloppy_match(
            postings: &[(isize, &[usize])],
            idx: usize,
            min_offset: isize,
            max_offset: isize,
            slop: isize,
            used_doc_positions: &mut Vec<usize>,
        ) -> bool {
            if idx == postings.len() {
                return max_offset - min_offset <= slop;
            }
            let (q_pos, doc_positions) = postings[idx];
            for &doc_pos in doc_positions {
                if used_doc_positions.contains(&doc_pos) {
                    continue;
                }
                let offset = isize::try_from(doc_pos).expect("fits") - q_pos;
                let next_min = min_offset.min(offset);
                let next_max = max_offset.max(offset);
                if next_max - next_min > slop {
                    continue;
                }
                used_doc_positions.push(doc_pos);
                if Self::search_sloppy_match(
                    postings,
                    idx + 1,
                    next_min,
                    next_max,
                    slop,
                    used_doc_positions,
                ) {
                    return true;
                }
                used_doc_positions.pop();
            }
            false
        }

        fn eval_expr(&self, expr: &QueryExpr, cfg: &TokenizerConfig) -> bool {
            self.eval_expr_scoped(expr, cfg, None)
        }

        fn eval_expr_scoped(
            &self,
            expr: &QueryExpr,
            cfg: &TokenizerConfig,
            active_field: Option<QueryField>,
        ) -> bool {
            match expr {
                QueryExpr::Term(term) => {
                    let qtoks = tokenize_query_term(term.raw(), cfg).expect("query term");
                    match active_field {
                        None => {
                            Self::matches_field_phrase(&self.name_positions, &qtoks)
                                || self
                                    .component_positions
                                    .iter()
                                    .any(|comp| Self::matches_field_phrase(comp, &qtoks))
                        }
                        Some(QueryField::Name) => {
                            Self::matches_field_phrase(&self.name_positions, &qtoks)
                        }
                        Some(QueryField::Files) => self
                            .component_positions
                            .iter()
                            .any(|comp| Self::matches_field_phrase(comp, &qtoks)),
                    }
                }
                QueryExpr::Near { slop, terms } => {
                    let mut combined: Vec<(usize, String)> = Vec::new();
                    let mut base_pos = 0_usize;
                    for term in terms {
                        let toks = tokenize_query_term(term.raw(), cfg).expect("near term");
                        let first = toks[0].position;
                        let last = toks[toks.len() - 1].position;
                        for tok in toks {
                            combined.push((base_pos + (tok.position - first), tok.text));
                        }
                        base_pos = base_pos.saturating_add((last - first) + 1);
                    }
                    match active_field {
                        None => {
                            Self::matches_sloppy_phrase(&self.name_positions, &combined, *slop)
                                || self.component_positions.iter().any(|comp| {
                                    Self::matches_sloppy_phrase(comp, &combined, *slop)
                                })
                        }
                        Some(QueryField::Name) => {
                            Self::matches_sloppy_phrase(&self.name_positions, &combined, *slop)
                        }
                        Some(QueryField::Files) => self
                            .component_positions
                            .iter()
                            .any(|comp| Self::matches_sloppy_phrase(comp, &combined, *slop)),
                    }
                }
                QueryExpr::Field { field, child } => {
                    self.eval_expr_scoped(child, cfg, Some(*field))
                }
                QueryExpr::Boost { child, .. } => self.eval_expr_scoped(child, cfg, active_field),
                QueryExpr::Not(inner) => !self.eval_expr_scoped(inner, cfg, active_field),
                QueryExpr::And(children) => children
                    .iter()
                    .all(|c| self.eval_expr_scoped(c, cfg, active_field)),
                QueryExpr::Or(children) => children
                    .iter()
                    .any(|c| self.eval_expr_scoped(c, cfg, active_field)),
                QueryExpr::Any {
                    min_match,
                    children,
                } => {
                    let matched = children
                        .iter()
                        .filter(|c| self.eval_expr_scoped(c, cfg, active_field))
                        .count();
                    matched >= *min_match
                }
            }
        }
    }

    fn generate_differential_corpus(
        rng: &mut SplitMix64,
        corpus_len: usize,
    ) -> Vec<(String, Vec<String>)> {
        let fragments = [
            "Ubuntu",
            "Pokémon",
            "İstanbul",
            "1080p",
            "x265",
            "2026年",
            "4K版",
            "進撃の巨人",
            "進擊",
            "論壇",
            "论坛",
            "ラーメン",
            "日々",
            "影",
            "影子",
            "한국어를",
            "ภาษาไทย",
        ];
        let dir_fragments = [
            "release/2026",
            "sub/進撃",
            "dir/論壇",
            "audio/한국어",
            "docs/Pokémon",
            "misc/4K版",
        ];
        let mut owned = Vec::with_capacity(corpus_len);
        for _ in 0..corpus_len {
            let n_words = 1 + rng.gen_range(4);
            let mut name_parts = Vec::with_capacity(n_words);
            for _ in 0..n_words {
                name_parts.push(fragments[rng.gen_range(fragments.len())]);
            }
            let n_files = rng.gen_range(4);
            let mut files = Vec::with_capacity(n_files);
            for _ in 0..n_files {
                let d = dir_fragments[rng.gen_range(dir_fragments.len())];
                let f = fragments[rng.gen_range(fragments.len())];
                files.push(format!("{d}/{f}.bin"));
            }
            owned.push((name_parts.join(" "), files));
        }
        owned
    }

    fn generate_differential_queries(rng: &mut SplitMix64) -> Vec<String> {
        let query_terms = [
            "ubuntu",
            "pokemon",
            "istanbul",
            "1080p",
            "x265",
            "2026年",
            "4k版",
            "進撃の巨人",
            "论坛",
            "ラーメン",
            "日々",
            "影",
            "影子",
            "한국어를",
            "ภาษาไทย",
            "\"進撃の巨人 1080p\"",
            "\"pokemon 4k版\"",
            "\"2026 論壇\"",
        ];
        let mut out: Vec<String> = query_terms.iter().map(|s| (*s).to_owned()).collect();
        for _ in 0..124 {
            let t1 = query_terms[rng.gen_range(query_terms.len())];
            let t2 = query_terms[rng.gen_range(query_terms.len())];
            let t3 = query_terms[rng.gen_range(query_terms.len())];
            let t4 = query_terms[rng.gen_range(query_terms.len())];
            let q = match rng.gen_range(19) {
                0 => format!("{t1} AND {t2}"),
                1 => format!("{t1} OR {t2}"),
                2 => format!("NOT {t1}"),
                3 => format!("{t1} AND NOT {t2}"),
                4 => format!("({t1} OR NOT {t2}) AND NOT ({t3} AND NOT NOT {t1})"),
                5 => format!("NOT ({t1} OR {t2})"),
                6 => format!("name:{t1}"),
                7 => format!("files:{t1}"),
                8 => format!("name:({t1} OR {t2}) AND files:{t3}"),
                9 => format!("name:{t1} AND NOT {t2}"),
                10 => format!("ANY@2({t1} {t2} {t3})"),
                11 => format!("name:ANY@2({t1} {t2} {t3})"),
                12 => format!("ANY@2(name:{t1} files:{t2} ({t3} OR {t4}))"),
                13 => format!("{t1}^2.5 OR {t2}^0.5"),
                14 => format!("name:{t1}^3 AND ({t2} NOT {t3})^1.5"),
                15 => format!("ANY@2({t1}^3 {t2}^0.5 {t3})^2"),
                16 => format!("NEAR@2({t1} {t2})"),
                17 => format!("name:NEAR@1({t1} {t2} {t3})"),
                _ => format!("files:NEAR@3({t1} {t2})"),
            };
            out.push(q);
        }
        out
    }

    fn compute_ranked_oracle_ids(
        parsed: &ParsedQuery,
        reader: &SearchIndexReader,
        search_cfg: &SearchIndexConfigResolved,
        limit: usize,
    ) -> Vec<u64> {
        let tok_cfg = TokenizerConfig::from(search_cfg);
        #[allow(clippy::cast_possible_truncation)]
        let compiled = compile_query(
            parsed,
            &reader.fields(),
            &tok_cfg,
            Some(search_cfg.name_boost.get() as f32),
        )
        .unwrap();
        let searcher = reader.searcher();
        let top = searcher
            .search(&compiled, &TopDocs::with_limit(limit).order_by_score())
            .unwrap();
        let mut oracle: Vec<(f32, u64)> = top
            .into_iter()
            .map(|(score, addr)| {
                let tid = searcher
                    .segment_reader(addr.segment_ord)
                    .fast_fields()
                    .u64(FIELD_TORRENT_ID)
                    .unwrap()
                    .first(addr.doc_id)
                    .unwrap();
                (score, tid)
            })
            .collect();
        oracle.sort_by(|(sa, ia), (sb, ib)| sb.total_cmp(sa).then_with(|| ia.cmp(ib)));
        oracle.into_iter().map(|(_, id)| id).collect()
    }

    async fn verify_differential_query(
        raw: &str,
        engine: &TantivySearchEngine<SqliteSourceFactory, NoStatsLookup>,
        reader: &SearchIndexReader,
        search_cfg: &SearchIndexConfigResolved,
        ref_docs: &[RefDoc],
        corpus_len: usize,
    ) {
        let tok_cfg = TokenizerConfig::from(search_cfg);
        let parsed = ParsedQuery::parse(raw).expect("valid generated query");
        let expected_ids: Vec<u64> = ref_docs
            .iter()
            .enumerate()
            .filter(|(_, doc)| doc.eval_expr(parsed.root(), &tok_cfg))
            .map(|(idx, _)| u64::try_from(idx + 1).unwrap())
            .collect();
        let expected_set: HashSet<u64> = expected_ids.iter().copied().collect();

        // 1. IndexedStream exact set parity + strictly ascending order.
        let stream_hits = collect_hits(
            engine
                .search(SearchRequest {
                    query: parsed.clone(),
                    include_files: false,
                    limit: None,
                    mode: SearchMode::IndexedStream,
                })
                .await
                .expect("stream"),
        )
        .await
        .expect("collect stream");
        let stream_ids: Vec<u64> = stream_hits.iter().map(|h| h.id.get()).collect();
        assert!(
            stream_ids.windows(2).all(|w| w[0] < w[1]),
            "stream ids not strictly ascending for `{raw}`: {stream_ids:?}"
        );
        let stream_set: HashSet<u64> = stream_ids.into_iter().collect();
        assert_eq!(
            stream_set, expected_set,
            "IndexedStream mismatch for `{raw}`"
        );

        // 2. IndexedRanked (limit >= corpus_size) exact set parity + `(score DESC, tid ASC)` order.
        let ranked_hits = collect_hits(
            engine
                .search(SearchRequest {
                    query: parsed.clone(),
                    include_files: false,
                    limit: Some(nz(corpus_len + 10)),
                    mode: SearchMode::IndexedRanked,
                })
                .await
                .expect("ranked"),
        )
        .await
        .expect("collect ranked");
        let ranked_ids: Vec<u64> = ranked_hits.iter().map(|h| h.id.get()).collect();
        let ranked_set: HashSet<u64> = ranked_ids.iter().copied().collect();
        assert_eq!(
            ranked_set, expected_set,
            "IndexedRanked mismatch for `{raw}`"
        );

        let oracle_ids = compute_ranked_oracle_ids(&parsed, reader, search_cfg, corpus_len + 10);
        assert_eq!(
            ranked_ids, oracle_ids,
            "IndexedRanked order mismatch for `{raw}`"
        );

        // 3. `limit < corpus_size` returns exact `limit.min(total_matches)` valid top hits.
        let small_cap = 5_usize;
        let top_k_hits = collect_hits(
            engine
                .search(SearchRequest {
                    query: parsed,
                    include_files: false,
                    limit: Some(nz(small_cap)),
                    mode: SearchMode::IndexedRanked,
                })
                .await
                .expect("ranked top-k"),
        )
        .await
        .expect("collect top-k");
        let top_k_ids: Vec<u64> = top_k_hits.iter().map(|h| h.id.get()).collect();
        assert_eq!(top_k_ids.len(), small_cap.min(expected_ids.len()));
        assert_eq!(top_k_ids.as_slice(), &oracle_ids[..top_k_ids.len()]);
        assert!(top_k_ids.iter().all(|id| expected_set.contains(id)));
    }

    #[tokio::test]
    async fn seeded_splitmix64_differential_test_across_multilingual_corpus() {
        let tmp = TempDir::new().expect("tempdir");
        let search_cfg = test_search_cfg(200, 200, 16);
        let tok_cfg = TokenizerConfig::from(&search_cfg);
        let mut rng = SplitMix64(0x5EED_C0DE_2026_0019);
        let corpus_len = 96_usize;
        let owned_docs = generate_differential_corpus(&mut rng, corpus_len);

        let borrowed_docs: Vec<(&str, Vec<&str>)> = owned_docs
            .iter()
            .map(|(n, fs)| (n.as_str(), fs.iter().map(String::as_str).collect()))
            .collect();
        let slice_docs: Vec<(&str, &[&str])> = borrowed_docs
            .iter()
            .map(|(n, fs)| (*n, fs.as_slice()))
            .collect();

        let (storage_cfg, reader) = seed_sqlite_and_rebuild(&tmp, &search_cfg, &slice_docs);
        let ref_docs: Vec<RefDoc> = slice_docs
            .iter()
            .map(|(n, fs)| RefDoc::from_torrent(n, fs, &tok_cfg))
            .collect();

        let factory = Arc::new(SqliteSourceFactory::new(&storage_cfg.metadata_db_path));
        let engine = TantivySearchEngine::new(
            reader.clone(),
            factory,
            Arc::new(NoStatsLookup),
            &search_cfg,
            nz(4),
        )
        .unwrap();

        let raw_queries = generate_differential_queries(&mut rng);
        let mut saw_and = false;
        let mut saw_or = false;
        let mut saw_not = false;
        let mut saw_phrase = false;
        for raw in &raw_queries {
            saw_and |= raw.contains(" AND ");
            saw_or |= raw.contains(" OR ");
            saw_not |= raw.contains("NOT ");
            saw_phrase |= raw.contains('"');
            verify_differential_query(raw, &engine, &reader, &search_cfg, &ref_docs, corpus_len)
                .await;
        }
        assert!(raw_queries.len() >= 75);
        assert!(saw_and && saw_or && saw_not && saw_phrase);
    }

    #[tokio::test]
    async fn near_stream_and_ranked_parity_and_edge_cases() {
        let tmp = TempDir::new().expect("tempdir");
        let search_cfg = test_search_cfg(200, 200, 16);
        let docs: Vec<(&str, &[&str])> = vec![
            // 1: 3-token slop=1 rejects "a x b x c", accepts "a x b c"
            ("a x b x c", &["data.bin"]),
            // 2: matches NEAR@1(a b c)
            ("a x b c", &["data.bin"]),
            // 3: multi-token quoted "24.04" with ubuntu -> gap=2 rejects NEAR@1
            ("24 x 04 x ubuntu", &["data.bin"]),
            // 4: matches NEAR@1("24.04" ubuntu)
            ("24 04 x ubuntu", &["data.bin"]),
            // 5: transposition "b a" -> NEAR@1 rejects, NEAR@2 accepts
            ("b a", &["data.bin"]),
            // 6: CJK Mode-A proximity match
            ("進撃の巨人", &["data.bin"]),
            // 7: CJK far apart -> NEAR@2 rejects
            ("進撃 x1 x2 x3 x4 x5 巨人", &["data.bin"]),
            // 8: cross-file FILE_COMPONENT_POSITION_GAP=100 non-bleed
            ("unrelated", &["dir1/alpha", "dir2/beta"]),
            // 9: same-file match for files:NEAR@20(alpha beta)
            ("unrelated", &["dir1/alpha beta.mkv"]),
            // 10: unboosted vs boosted comparison
            ("foo bar", &["data.bin"]),
            // 11: matched via alternative branch for boost ranking check
            ("other target", &["data.bin"]),
        ];

        let (storage_cfg, reader) = seed_sqlite_and_rebuild(&tmp, &search_cfg, &docs);
        let factory = Arc::new(SqliteSourceFactory::new(&storage_cfg.metadata_db_path));
        let engine = TantivySearchEngine::new(
            reader,
            factory,
            Arc::new(NoStatsLookup),
            &search_cfg,
            nz(4),
        )
        .unwrap();

        let run_both = |raw: &str| {
            let engine = &engine;
            let raw = raw.to_owned();
            async move {
                let parsed = ParsedQuery::parse(&raw).unwrap();
                let stream_hits = collect_hits(
                    engine
                        .search(SearchRequest {
                            query: parsed.clone(),
                            include_files: false,
                            limit: None,
                            mode: SearchMode::IndexedStream,
                        })
                        .await
                        .unwrap(),
                )
                .await
                .unwrap();
                let ranked_hits = collect_hits(
                    engine
                        .search(SearchRequest {
                            query: parsed,
                            include_files: false,
                            limit: Some(nz(50)),
                            mode: SearchMode::IndexedRanked,
                        })
                        .await
                        .unwrap(),
                )
                .await
                .unwrap();

                let stream_ids: Vec<u64> = stream_hits.iter().map(|h| h.id.get()).collect();
                let mut ranked_sorted: Vec<u64> = ranked_hits.iter().map(|h| h.id.get()).collect();
                ranked_sorted.sort_unstable();
                assert_eq!(
                    stream_ids, ranked_sorted,
                    "IndexedStream vs IndexedRanked parity failure for {raw:?}"
                );
                (stream_ids, ranked_hits.into_iter().map(|h| h.id.get()).collect::<Vec<_>>())
            }
        };

        // 1. Tantivy 0.27 PhraseScorer >=3-token slop=1 parity in both Stream & Ranked.
        assert_eq!(run_both("NEAR@1(a b c)").await.0, vec![2]);
        assert_eq!(run_both(r#"NEAR@1("24.04" ubuntu)"#).await.0, vec![4]);

        // 2. Transposition cost 2 ("b a" is doc 5; docs 1 & 2 have "a x b").
        assert_eq!(run_both("NEAR@1(a b)").await.0, vec![1, 2]);
        assert_eq!(run_both("NEAR@2(a b)").await.0, vec![1, 2, 5]);

        // 3. Mode-A CJK proximity.
        assert_eq!(run_both("NEAR@2(進撃 巨人)").await.0, vec![6]);

        // 4. Cross-file FILE_COMPONENT_POSITION_GAP non-bleed.
        assert_eq!(run_both("files:NEAR@20(alpha beta)").await.0, vec![9]);

        // 5. Boosted NEAR@2 respects ordering in Ranked while Stream ignores boost.
        let (s1, r1) = run_both("NEAR@2(foo bar)^10 OR target^0.1").await;
        let (s2, r2) = run_both("NEAR@2(foo bar)^0.1 OR target^10").await;
        assert_eq!(s1, vec![10, 11]);
        assert_eq!(s2, vec![10, 11]);
        assert_eq!(r1, vec![10, 11]);
        assert_eq!(r2, vec![11, 10]);
    }
}
