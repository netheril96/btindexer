//! CLI command dispatch, read/live API service adapters, signal handling, and daemon lifecycle.

use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use bt_config::{
    ApiConfigResolved, DEFAULT_MAX_CONCURRENT_SEARCHES, DEFAULT_SCAN_CHUNK_SIZE, LoadOutcome,
    ResolvedConfig, StorageConfigResolved,
};
use bt_crawler::{
    Crawler, CrawlerMetrics, CrawlerShutdownReport, LiveCrawlerDht, LiveCrawlerFetcher,
    LiveCrawlerStore, SystemClock,
};
use bt_dht::{DhtMetrics, DhtService};
use bt_metainfo::{LiveMetadataFetcher, MetainfoMetrics};
use bt_search::{
    LinearScanEngine, LiveStatsLookup, NoStatsLookup, ParsedQuery, SearchEngine, SearchRequest,
    SqliteSourceFactory,
};
use bt_store::{
    RebuildStats, SqliteMetadataReader, StoreError, TorrentStore, TorrentWithStats,
    inspect_derived_watermark, lookup_offline_v1, lookup_offline_v2, rebuild_derived,
};
use tokio::sync::watch;

use crate::api::{ApiState, HealthService, LookupService, ServiceFuture, StatsService};
use crate::cli::{
    Cli, Command, ConfigCommand, LookupHash, OutputFormat, SearchFormat, parse_lookup_hash,
};
use crate::dto::{
    CrawlerStatsDto, DhtStatsDto, MetainfoStatsDto, ServerMode, StatsDto, StoreStatsDto,
    TorrentDto, format_stats_text, format_torrent_text,
};
use crate::error::{ApiError, AppError, LookupError};
use crate::logging::init_logging;
use crate::server::{ApiServer, ApiServerHandle, BoundApiListeners};

fn current_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn map_write_err(err: io::Error) -> AppError {
    if err.kind() == io::ErrorKind::BrokenPipe {
        AppError::BrokenPipe
    } else {
        AppError::Io(err)
    }
}

fn write_all_checked(out: &mut impl Write, bytes: &[u8]) -> Result<(), AppError> {
    out.write_all(bytes).map_err(map_write_err)
}

fn flush_checked(out: &mut impl Write) -> Result<(), AppError> {
    out.flush().map_err(map_write_err)
}

fn write_and_flush(out: &mut impl Write, bytes: &[u8]) -> Result<(), AppError> {
    write_all_checked(out, bytes)?;
    flush_checked(out)
}

fn load_config(config_path: Option<&Path>) -> Result<LoadOutcome, AppError> {
    match config_path {
        Some(path) => bt_config::load_from_file(path).map_err(AppError::from),
        None => bt_config::load_from_str("").map_err(AppError::from),
    }
}

fn collect_readonly_stats(storage: &StorageConfigResolved) -> Result<StatsDto, StoreError> {
    let reader = SqliteMetadataReader::open_readonly(&storage.metadata_db_path)?;
    let meta = reader.stats()?;

    let (last_indexed_id, derived_locked) = match inspect_derived_watermark(storage) {
        Ok(watermark) => (watermark, false),
        Err(StoreError::StoreLocked(_)) => (None, true),
        Err(StoreError::DerivedMissing(_) | StoreError::NotFound(_)) => (None, false),
        Err(err) => {
            tracing::warn!(error = %err, "failed to inspect derived watermark during stats");
            (None, false)
        }
    };

    Ok(StatsDto {
        mode: ServerMode::SearchOnly,
        store: StoreStatsDto {
            max_id: meta.max_id,
            torrent_count: meta.torrent_count,
            db_size_bytes: meta.db_size_bytes,
            last_indexed_id,
            derived_locked,
            dirty_stats_entries: None,
            dropped_stats_updates: None,
            triage_cache_len: None,
            in_flight_count: None,
        },
        dht: None,
        metainfo: None,
        crawler: None,
    })
}

struct UnavailableLookupService;

impl LookupService for UnavailableLookupService {
    fn lookup(
        &self,
        _hash: LookupHash,
    ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, LookupError>> {
        Box::pin(async { Err(LookupError::Unavailable) })
    }
}

struct LiveLookupService {
    store: Arc<TorrentStore>,
}

impl LookupService for LiveLookupService {
    fn lookup(
        &self,
        hash: LookupHash,
    ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, LookupError>> {
        let store = Arc::clone(&self.store);
        Box::pin(async move {
            let now_unix = current_unix_secs();
            tokio::task::spawn_blocking(move || match hash {
                LookupHash::V1(v1) => store.lookup_by_v1(v1, now_unix),
                LookupHash::V2(v2) => store.lookup_by_v2(v2, now_unix),
            })
            .await
            .map_err(|err| LookupError::Store(StoreError::Io(io::Error::other(err))))?
            .map_err(LookupError::from)
        })
    }
}

struct ReadOnlyStatsService {
    storage: StorageConfigResolved,
}

impl StatsService for ReadOnlyStatsService {
    fn snapshot(&self) -> ServiceFuture<'_, Result<StatsDto, ApiError>> {
        let storage = self.storage.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || collect_readonly_stats(&storage))
                .await
                .map_err(|err| ApiError::Internal(format!("stats task failed: {err}")))?
                .map_err(ApiError::from)
        })
    }
}

/// Holds ONLY lightweight metrics/store handles (never `CrawlerHandle` or `DhtService`).
struct LiveStatsService {
    store: Arc<TorrentStore>,
    dht_metrics: Arc<DhtMetrics>,
    metainfo_metrics: Arc<MetainfoMetrics>,
    crawler_metrics: Arc<CrawlerMetrics>,
}

impl StatsService for LiveStatsService {
    fn snapshot(&self) -> ServiceFuture<'_, Result<StatsDto, ApiError>> {
        let store = Arc::clone(&self.store);
        let dht_metrics = Arc::clone(&self.dht_metrics);
        let metainfo_metrics = Arc::clone(&self.metainfo_metrics);
        let crawler_metrics = Arc::clone(&self.crawler_metrics);
        Box::pin(async move {
            let store_stats = tokio::task::spawn_blocking(move || store.stats())
                .await
                .map_err(|err| ApiError::Internal(format!("stats task failed: {err}")))??;

            Ok(StatsDto {
                mode: ServerMode::Daemon,
                store: StoreStatsDto::from(store_stats),
                dht: Some(DhtStatsDto::from(dht_metrics.snapshot())),
                metainfo: Some(MetainfoStatsDto::from(metainfo_metrics.snapshot())),
                crawler: Some(CrawlerStatsDto::from(crawler_metrics.snapshot())),
            })
        })
    }
}

struct SqliteHealthService {
    metadata_db_path: PathBuf,
}

impl HealthService for SqliteHealthService {
    fn check(&self) -> ServiceFuture<'_, Result<(), ApiError>> {
        let path = self.metadata_db_path.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let reader = SqliteMetadataReader::open_readonly(&path)?;
                let _stats = reader.stats()?;
                Ok::<(), StoreError>(())
            })
            .await
            .map_err(|err| ApiError::Internal(format!("health task failed: {err}")))??;
            Ok(())
        })
    }
}

struct LiveHealthService {
    store: Arc<TorrentStore>,
}

impl HealthService for LiveHealthService {
    fn check(&self) -> ServiceFuture<'_, Result<(), ApiError>> {
        let store = Arc::clone(&self.store);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let reader = store.open_metadata_reader()?;
                let _stats = reader.stats()?;
                Ok::<(), StoreError>(())
            })
            .await
            .map_err(|err| ApiError::Internal(format!("health task failed: {err}")))??;
            Ok(())
        })
    }
}

struct ShutdownSignal {
    #[cfg(unix)]
    sigint: tokio::signal::unix::Signal,
    #[cfg(unix)]
    sigterm: tokio::signal::unix::Signal,
}

impl ShutdownSignal {
    fn register() -> Result<Self, AppError> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let sigint = signal(SignalKind::interrupt())?;
            let sigterm = signal(SignalKind::terminate())?;
            Ok(Self { sigint, sigterm })
        }
        #[cfg(not(unix))]
        {
            Ok(Self {})
        }
    }

    async fn wait_next(&mut self) -> &'static str {
        #[cfg(unix)]
        {
            tokio::select! {
                _ = self.sigint.recv() => "SIGINT",
                _ = self.sigterm.recv() => "SIGTERM",
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
            "SIGINT"
        }
    }
}

/// Evaluates [`CrawlerShutdownReport`] durability outcomes and fails closed if any step erred.
///
/// # Errors
///
/// Returns [`AppError::ShutdownDurability`] (exit code `1`) if any of `final_stats_flush`,
/// `final_wal_checkpoint`, or `final_sync` returned `Err`.
pub fn evaluate_shutdown_report(report: &CrawlerShutdownReport) -> Result<(), AppError> {
    let mut failures = Vec::new();
    if let Err(err) = &report.final_stats_flush {
        tracing::error!(error = %err, "final stats flush failed during shutdown");
        failures.push(format!("final_stats_flush: {err}"));
    }
    if let Err(err) = &report.final_wal_checkpoint {
        tracing::error!(error = %err, "final SQLite WAL checkpoint failed during shutdown");
        failures.push(format!("final_wal_checkpoint: {err}"));
    }
    if let Err(err) = &report.final_sync {
        tracing::error!(error = %err, "final derived store sync failed during shutdown");
        failures.push(format!("final_sync: {err}"));
    }

    if failures.is_empty() {
        Ok(())
    } else {
        Err(AppError::ShutdownDurability(failures.join("; ")))
    }
}

/// Executes a parsed [`Cli`] command, writing any `stdout` payload to `out`.
///
/// # Errors
///
/// Maps `BrokenPipe` to [`AppError::BrokenPipe`] (exit `0`), validation/config/usage errors to
/// exit `2`, and runtime/store/I/O/durability failures to exit `1`.
pub async fn run_cli<W: Write>(cli: Cli, out: &mut W) -> Result<(), AppError> {
    let outcome = load_config(cli.config.as_deref())?;
    init_logging(&outcome.config.logging);
    for warning in &outcome.host.warnings {
        tracing::warn!(%warning, "host resource probe warning");
    }

    let cfg = outcome.config;
    match cli.command {
        Command::Config {
            command: ConfigCommand::Dump,
        } => run_config_dump(&cfg, out),
        Command::Search {
            query,
            include_files,
            limit,
            format,
        } => run_search(&cfg, &query, include_files, limit, format, out).await,
        Command::Lookup { hash, format } => run_lookup(&cfg, &hash, format, out).await,
        Command::Stats { format } => run_stats(&cfg, format, out).await,
        Command::RebuildDerived => run_rebuild_derived(&cfg, out).await,
        Command::Serve { search_only } => run_serve(cfg, search_only).await,
    }
}

fn run_config_dump<W: Write>(cfg: &ResolvedConfig, out: &mut W) -> Result<(), AppError> {
    let mut text = cfg
        .to_textproto()
        .map_err(|err| AppError::SerializeTextproto(err.to_string()))?;
    if !text.ends_with('\n') {
        text.push('\n');
    }
    write_and_flush(out, text.as_bytes())
}

async fn run_search<W: Write>(
    cfg: &ResolvedConfig,
    raw_query: &str,
    include_files: bool,
    limit: Option<NonZeroUsize>,
    format: SearchFormat,
    out: &mut W,
) -> Result<(), AppError> {
    // Validation-before-I/O: parse query before touching SQLite.
    let parsed_query =
        ParsedQuery::parse(raw_query).map_err(|err| AppError::InvalidQuery(err.to_string()))?;

    let (scan_chunk_size, max_concurrent_searches) = match &cfg.api {
        ApiConfigResolved::Enabled {
            scan_chunk_size,
            max_concurrent_searches,
            ..
        } => (*scan_chunk_size, *max_concurrent_searches),
        ApiConfigResolved::Disabled => (DEFAULT_SCAN_CHUNK_SIZE, DEFAULT_MAX_CONCURRENT_SEARCHES),
    };

    let engine = LinearScanEngine::new(
        Arc::new(SqliteSourceFactory::new(&cfg.storage.metadata_db_path)),
        Arc::new(NoStatsLookup),
        scan_chunk_size,
        max_concurrent_searches,
    )?;

    let mut rx = engine
        .search(SearchRequest {
            query: parsed_query,
            include_files,
            limit,
        })
        .await?;

    let mut first_text_record = true;
    while let Some(item) = rx.recv().await {
        let hit = item?;
        let dto = TorrentDto::from(hit);
        match format {
            SearchFormat::Text => {
                if !first_text_record {
                    write_all_checked(out, b"\n")?;
                }
                first_text_record = false;
                let rendered = format_torrent_text(&dto);
                if let Err(err) = write_and_flush(out, rendered.as_bytes()) {
                    drop(rx);
                    return Err(err);
                }
            }
            SearchFormat::Ndjson => {
                let mut line = serde_json::to_vec(&dto)?;
                line.push(b'\n');
                if let Err(err) = write_and_flush(out, &line) {
                    drop(rx);
                    return Err(err);
                }
            }
        }
    }

    Ok(())
}

async fn run_lookup<W: Write>(
    cfg: &ResolvedConfig,
    raw_hash: &str,
    format: OutputFormat,
    out: &mut W,
) -> Result<(), AppError> {
    // Validation-before-I/O: validate 40/64 hex before opening storage.
    let parsed_hash = parse_lookup_hash(raw_hash)?;
    let storage = cfg.storage.clone();
    let now_unix = current_unix_secs();

    let res = tokio::task::spawn_blocking(move || match parsed_hash {
        LookupHash::V1(v1) => lookup_offline_v1(&storage, v1, now_unix),
        LookupHash::V2(v2) => lookup_offline_v2(&storage, v2, now_unix),
    })
    .await
    .map_err(|err| AppError::Io(io::Error::other(err)))?;

    let found = match res {
        Ok(found) => found,
        Err(StoreError::StoreLocked(path)) => {
            tracing::error!(
                lock_path = %path.display(),
                "store lock is held by another running btindexer instance; query GET /v1/torrents/{{hash}} on the HTTP API instead"
            );
            return Err(AppError::Store(StoreError::StoreLocked(path)));
        }
        Err(err) => return Err(AppError::Store(err)),
    };

    let Some(item) = found else {
        return Err(AppError::NotFound("torrent not found".to_owned()));
    };

    let dto = TorrentDto::from(item);
    match format {
        OutputFormat::Text => {
            let rendered = format_torrent_text(&dto);
            write_and_flush(out, rendered.as_bytes())
        }
        OutputFormat::Json => {
            let mut bytes = serde_json::to_vec_pretty(&dto)?;
            bytes.push(b'\n');
            write_and_flush(out, &bytes)
        }
    }
}

async fn run_stats<W: Write>(
    cfg: &ResolvedConfig,
    format: OutputFormat,
    out: &mut W,
) -> Result<(), AppError> {
    let storage = cfg.storage.clone();
    let stats = tokio::task::spawn_blocking(move || collect_readonly_stats(&storage))
        .await
        .map_err(|err| AppError::Io(io::Error::other(err)))??;

    match format {
        OutputFormat::Text => {
            let rendered = format_stats_text(&stats);
            write_and_flush(out, rendered.as_bytes())
        }
        OutputFormat::Json => {
            let mut bytes = serde_json::to_vec_pretty(&stats)?;
            bytes.push(b'\n');
            write_and_flush(out, &bytes)
        }
    }
}

async fn run_rebuild_derived<W: Write>(cfg: &ResolvedConfig, out: &mut W) -> Result<(), AppError> {
    tracing::info!(
        metadata_db = %cfg.storage.metadata_db_path.display(),
        derived_dir = %cfg.storage.derived_dir.display(),
        "starting derived index rebuild"
    );

    let storage = cfg.storage.clone();
    let res = tokio::task::spawn_blocking(move || rebuild_derived(&storage))
        .await
        .map_err(|err| AppError::Io(io::Error::other(err)))?;

    let stats: RebuildStats = match res {
        Ok(stats) => stats,
        Err(StoreError::StoreLocked(path)) => {
            tracing::error!(
                lock_path = %path.display(),
                "store lock is held by another running btindexer instance; stop `btindexer serve` or query its HTTP API instead"
            );
            return Err(AppError::Store(StoreError::StoreLocked(path)));
        }
        Err(err) => return Err(AppError::Store(err)),
    };

    tracing::info!(
        scanned_rows = stats.scanned_rows,
        indexed_hashes = stats.indexed_hashes,
        last_indexed_id = stats.last_indexed_id,
        "finished derived index rebuild"
    );

    let summary = format!(
        "scanned_rows: {}\nindexed_hashes: {}\nlast_indexed_id: {}\n",
        stats.scanned_rows, stats.indexed_hashes, stats.last_indexed_id
    );
    write_and_flush(out, summary.as_bytes())
}

async fn run_serve(cfg: ResolvedConfig, search_only: bool) -> Result<(), AppError> {
    if search_only && matches!(cfg.api, ApiConfigResolved::Disabled) {
        return Err(AppError::Usage(
            "--search-only requires HTTP API to be enabled (api.disable_api is true)".to_owned(),
        ));
    }

    // Register OS signal handlers BEFORE binding any listeners.
    let signals = ShutdownSignal::register()?;

    // Bind API listeners BEFORE starting Crawler / DhtService so bind errors fail fast with zero orphaned tasks.
    let bound_listeners = match &cfg.api {
        ApiConfigResolved::Enabled { listeners, .. } => Some(ApiServer::bind(listeners).await?),
        ApiConfigResolved::Disabled => None,
    };

    if search_only {
        let bound = bound_listeners.ok_or_else(|| {
            AppError::Usage("--search-only requires HTTP API listeners".to_owned())
        })?;
        return run_serve_search_only(cfg, bound, signals).await;
    }

    run_serve_daemon(cfg, bound_listeners, signals).await
}

async fn run_serve_search_only(
    cfg: ResolvedConfig,
    bound: BoundApiListeners,
    mut signals: ShutdownSignal,
) -> Result<(), AppError> {
    let ApiConfigResolved::Enabled {
        scan_chunk_size,
        max_concurrent_searches,
        ..
    } = cfg.api
    else {
        return Err(AppError::Usage(
            "--search-only requires HTTP API to be enabled".to_owned(),
        ));
    };

    // Fail fast if metadata.db does not exist or is unreadable (without creating files).
    let db_path = cfg.storage.metadata_db_path.clone();
    tokio::task::spawn_blocking(move || SqliteMetadataReader::open_readonly(&db_path))
        .await
        .map_err(|err| AppError::Io(io::Error::other(err)))??;

    let search = Arc::new(LinearScanEngine::new(
        Arc::new(SqliteSourceFactory::new(&cfg.storage.metadata_db_path)),
        Arc::new(NoStatsLookup),
        scan_chunk_size,
        max_concurrent_searches,
    )?);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let state = ApiState {
        search,
        lookup: Arc::new(UnavailableLookupService),
        stats: Arc::new(ReadOnlyStatsService {
            storage: cfg.storage.clone(),
        }),
        health: Arc::new(SqliteHealthService {
            metadata_db_path: cfg.storage.metadata_db_path.clone(),
        }),
        shutdown_rx,
    };

    let api_handle = ApiServer::serve(bound, state, shutdown_tx);
    tracing::info!("btindexer serve (--search-only) ready");

    let sig = signals.wait_next().await;
    tracing::info!(signal = sig, "shutdown signal received; draining HTTP API");

    let second_sig_task = spawn_second_signal_logger(signals);
    api_handle.shutdown().await;
    second_sig_task.abort();
    Ok(())
}

async fn run_serve_daemon(
    cfg: ResolvedConfig,
    bound_listeners: Option<BoundApiListeners>,
    mut signals: ShutdownSignal,
) -> Result<(), AppError> {
    let storage_cfg = cfg.storage.clone();
    let (store, open_report) =
        tokio::task::spawn_blocking(move || TorrentStore::open(&storage_cfg))
            .await
            .map_err(|err| AppError::Io(io::Error::other(err)))??;
    let store = Arc::new(store);
    tracing::info!(
        replayed_rows = open_report.replayed_rows,
        sqlite_max_id = open_report.sqlite_max_id,
        derived_last_indexed_id = open_report.derived_last_indexed_id,
        "opened torrent store"
    );

    // Construct fallible search engine before binding DhtService or starting Crawler
    // so invalid concurrency never leaves orphaned live background tasks.
    let daemon_search = match (&bound_listeners, &cfg.api) {
        (
            Some(_),
            ApiConfigResolved::Enabled {
                scan_chunk_size,
                max_concurrent_searches,
                ..
            },
        ) => Some(Arc::new(LinearScanEngine::new(
            Arc::new(SqliteSourceFactory::new(&cfg.storage.metadata_db_path)),
            Arc::new(LiveStatsLookup::new(Arc::clone(&store))),
            *scan_chunk_size,
            *max_concurrent_searches,
        )?)),
        _ => None,
    };

    let (dht, passive_rx) = DhtService::bind(&cfg.dht, cfg.crawler.channel_capacity)?;
    let dht = Arc::new(dht);
    let dht_metrics = dht.metrics_handle();

    let fetcher = match LiveMetadataFetcher::from_config(&cfg) {
        Ok(fetcher) => fetcher,
        Err(err) => {
            dht.shutdown().await;
            return Err(AppError::from(err));
        }
    };
    let metainfo_metrics = fetcher.metrics_handle();

    let crawler_dht = Arc::new(LiveCrawlerDht::new(
        Arc::clone(&dht),
        cfg.dht.bootstrap_nodes.clone(),
        cfg.dht.ip_families,
    ));
    let crawler = match Crawler::start(
        &cfg,
        crawler_dht,
        passive_rx,
        Arc::new(LiveCrawlerFetcher(fetcher)),
        Arc::new(LiveCrawlerStore(Arc::clone(&store))),
        Arc::new(SystemClock),
    ) {
        Ok(handle) => handle,
        Err(err) => {
            dht.shutdown().await;
            return Err(AppError::from(err));
        }
    };
    let crawler_metrics = crawler.metrics_handle();

    let api_handle: Option<ApiServerHandle> = match (bound_listeners, daemon_search) {
        (Some(bound), Some(search)) => {
            let (shutdown_tx, shutdown_rx) = watch::channel(false);
            let state = ApiState {
                search,
                lookup: Arc::new(LiveLookupService {
                    store: Arc::clone(&store),
                }),
                stats: Arc::new(LiveStatsService {
                    store: Arc::clone(&store),
                    dht_metrics,
                    metainfo_metrics,
                    crawler_metrics,
                }),
                health: Arc::new(LiveHealthService {
                    store: Arc::clone(&store),
                }),
                shutdown_rx,
            };
            Some(ApiServer::serve(bound, state, shutdown_tx))
        }
        _ => None,
    };

    tracing::info!("btindexer daemon ready");
    let sig = signals.wait_next().await;
    tracing::info!(
        signal = sig,
        "shutdown signal received; starting ordered graceful shutdown"
    );

    let second_sig_task = spawn_second_signal_logger(signals);

    // 1. Stop HTTP API & cancel in-progress /v1/search streams first (releases SQLite WAL readers).
    if let Some(handle) = api_handle {
        handle.shutdown().await;
    }

    // 2. Bounded 4-phase crawler shutdown + final durability flush/checkpoint/sync.
    let report = crawler.shutdown().await;

    // 3. Idempotent DHT shutdown.
    dht.shutdown().await;

    second_sig_task.abort();
    evaluate_shutdown_report(&report)
}

fn spawn_second_signal_logger(mut signals: ShutdownSignal) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let sig = signals.wait_next().await;
            tracing::warn!(
                signal = sig,
                "received shutdown signal during drain; letting bounded durability drain finish"
            );
        }
    })
}

#[cfg(test)]
mod tests {
    use bt_config::load_from_str;
    use bt_crawler::CrawlerMetricsSnapshot;
    use bt_protocol::infohash::{InfoHash, InfoHashV1};
    use bt_store::{NewTorrentRecord, StoredFilesLayout, WalCheckpointStats};
    use tempfile::TempDir;

    use super::*;

    struct BrokenPipeWriter;

    impl Write for BrokenPipeWriter {
        fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
            Err(io::Error::from(io::ErrorKind::BrokenPipe))
        }

        fn flush(&mut self) -> io::Result<()> {
            Err(io::Error::from(io::ErrorKind::BrokenPipe))
        }
    }

    fn write_test_config(dir: &TempDir, disable_api: bool) -> PathBuf {
        let data_dir = dir.path().join("data");
        let cfg_path = dir.path().join("btindexer.textproto");
        let content = format!(
            "storage {{\n  data_dir: \"{}\"\n}}\napi {{\n  disable_api: {}\n}}\n",
            data_dir.display(),
            disable_api
        );
        std::fs::write(&cfg_path, content).expect("write config");
        cfg_path
    }

    fn populate_single_torrent(cfg_path: &Path) -> InfoHashV1 {
        let outcome = bt_config::load_from_file(cfg_path).expect("load config");
        let (store, _) = TorrentStore::open(&outcome.config.storage).expect("open store");
        let v1: InfoHashV1 = "0123456789abcdef0123456789abcdef01234567"
            .parse()
            .expect("v1");
        let rec = NewTorrentRecord::new(
            InfoHash::V1(v1),
            "Ubuntu 24.04".to_owned(),
            10_000,
            StoredFilesLayout::SingleFile,
            false,
            None,
            1_700_000_000,
            5,
        )
        .expect("record");
        store.persist_batch(&[rec]).expect("persist");
        store.sync().expect("sync");
        v1
    }

    #[test]
    fn evaluate_shutdown_report_checks_all_three_durability_results() {
        let ok_report = CrawlerShutdownReport {
            metrics: CrawlerMetricsSnapshot::default(),
            aborted_tasks: 0,
            final_stats_flush: Ok(0),
            final_wal_checkpoint: Ok(WalCheckpointStats {
                busy: 0,
                log_frames: 0,
                checkpointed_frames: 0,
            }),
            final_sync: Ok(()),
        };
        assert!(evaluate_shutdown_report(&ok_report).is_ok());

        let flush_err = CrawlerShutdownReport {
            final_stats_flush: Err(StoreError::Io(io::Error::other("flush failed"))),
            final_wal_checkpoint: Ok(WalCheckpointStats {
                busy: 0,
                log_frames: 0,
                checkpointed_frames: 0,
            }),
            final_sync: Ok(()),
            ..ok_report
        };
        let err1 = evaluate_shutdown_report(&flush_err).expect_err("flush err");
        assert_eq!(err1.exit_code_u8(), 1);

        let wal_err = CrawlerShutdownReport {
            metrics: CrawlerMetricsSnapshot::default(),
            aborted_tasks: 0,
            final_stats_flush: Ok(0),
            final_wal_checkpoint: Err(StoreError::Io(io::Error::other("wal failed"))),
            final_sync: Ok(()),
        };
        let err2 = evaluate_shutdown_report(&wal_err).expect_err("wal err");
        assert_eq!(err2.exit_code_u8(), 1);

        let sync_err = CrawlerShutdownReport {
            metrics: CrawlerMetricsSnapshot::default(),
            aborted_tasks: 0,
            final_stats_flush: Ok(0),
            final_wal_checkpoint: Ok(WalCheckpointStats {
                busy: 0,
                log_frames: 0,
                checkpointed_frames: 0,
            }),
            final_sync: Err(StoreError::Io(io::Error::other("sync failed"))),
        };
        let err3 = evaluate_shutdown_report(&sync_err).expect_err("sync err");
        assert_eq!(err3.exit_code_u8(), 1);
    }

    #[tokio::test]
    async fn validation_before_io_and_non_creating_offline_reads() {
        let dir = tempfile::Builder::new()
            .prefix("btindexer app test ")
            .tempdir()
            .expect("tempdir");
        let cfg_path = write_test_config(&dir, true);
        let data_dir = dir.path().join("data");

        // 1. Missing --config -> exit 2
        let missing_cfg = Cli {
            config: Some(dir.path().join("does-not-exist.textproto")),
            command: Command::Stats {
                format: OutputFormat::Text,
            },
        };
        let err = run_cli(missing_cfg, &mut Vec::new())
            .await
            .expect_err("missing config");
        assert_eq!(err.exit_code_u8(), 2);

        // 2. serve --search-only with disable_api: true -> exit 2
        let serve_contradiction = Cli {
            config: Some(cfg_path.clone()),
            command: Command::Serve { search_only: true },
        };
        let err = run_cli(serve_contradiction, &mut Vec::new())
            .await
            .expect_err("contradictory search-only");
        assert_eq!(err.exit_code_u8(), 2);

        // 3. Invalid search query against missing DB -> exit 2 (and creates zero files!)
        let bad_search = Cli {
            config: Some(cfg_path.clone()),
            command: Command::Search {
                query: "\"unclosed".to_owned(),
                include_files: false,
                limit: None,
                format: SearchFormat::Ndjson,
            },
        };
        let err = run_cli(bad_search, &mut Vec::new())
            .await
            .expect_err("invalid query");
        assert_eq!(err.exit_code_u8(), 2);
        assert!(!data_dir.exists());

        // 4. Invalid lookup hash against missing DB -> exit 2 (and creates zero files!)
        let bad_lookup = Cli {
            config: Some(cfg_path.clone()),
            command: Command::Lookup {
                hash: "badhash".to_owned(),
                format: OutputFormat::Text,
            },
        };
        let err = run_cli(bad_lookup, &mut Vec::new())
            .await
            .expect_err("invalid hash");
        assert_eq!(err.exit_code_u8(), 2);
        assert!(!data_dir.exists());

        // 5. Valid lookup/stats against missing DB -> exit 1 without creating files
        let missing_db_lookup = Cli {
            config: Some(cfg_path.clone()),
            command: Command::Lookup {
                hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
                format: OutputFormat::Text,
            },
        };
        let err = run_cli(missing_db_lookup, &mut Vec::new())
            .await
            .expect_err("missing db lookup");
        assert_eq!(err.exit_code_u8(), 1);
        assert!(!data_dir.exists());

        let missing_db_stats = Cli {
            config: Some(cfg_path),
            command: Command::Stats {
                format: OutputFormat::Json,
            },
        };
        let err = run_cli(missing_db_stats, &mut Vec::new())
            .await
            .expect_err("missing db stats");
        assert_eq!(err.exit_code_u8(), 1);
        assert!(!data_dir.exists());
    }

    #[tokio::test]
    async fn broken_pipe_maps_to_exit_zero_across_all_stdout_commands() {
        let dir = tempfile::Builder::new()
            .prefix("btindexer pipe ")
            .tempdir()
            .expect("tempdir");
        let cfg_path = write_test_config(&dir, false);
        let v1 = populate_single_torrent(&cfg_path);

        for command in [
            Command::Config {
                command: ConfigCommand::Dump,
            },
            Command::Search {
                query: "ubuntu".to_owned(),
                include_files: false,
                limit: None,
                format: SearchFormat::Ndjson,
            },
            Command::Lookup {
                hash: v1.to_string(),
                format: OutputFormat::Json,
            },
            Command::Stats {
                format: OutputFormat::Text,
            },
            Command::RebuildDerived,
        ] {
            let cli = Cli {
                config: Some(cfg_path.clone()),
                command,
            };
            let err = run_cli(cli, &mut BrokenPipeWriter)
                .await
                .expect_err("broken pipe expected");
            assert!(matches!(err, AppError::BrokenPipe));
            assert_eq!(err.exit_code_u8(), 0);
        }
    }

    #[tokio::test]
    async fn config_dump_emits_valid_reparseable_textproto() {
        let mut out = Vec::new();
        run_cli(
            Cli {
                config: None,
                command: Command::Config {
                    command: ConfigCommand::Dump,
                },
            },
            &mut out,
        )
        .await
        .expect("config dump");

        let dumped = String::from_utf8(out).expect("utf8 textproto");
        let reparsed = load_from_str(&dumped).expect("dumped textproto must reparse");
        assert_eq!(
            reparsed.config.to_textproto().expect("re-serialize"),
            dumped.trim_end_matches('\n')
        );
    }
}
