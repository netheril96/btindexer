//! CLI command dispatch, read/live API service adapters, signal handling, and daemon lifecycle.

use std::ffi::{OsStr, OsString};
use std::future::Future;
use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bt_config::{
    ApiConfigResolved, ApiListeners, ConfigSource, DEFAULT_MAX_CONCURRENT_SEARCHES,
    DEFAULT_SCAN_CHUNK_SIZE, DhtConfigResolved, HostResources, LoadOutcome, NodePersistenceConfig,
    ResolvedConfig, SearchConfigResolved, SearchIndexConfigResolved, StorageConfigResolved,
    SysHostProbe, WebUiDir,
};
use bt_crawler::{
    Crawler, CrawlerMetrics, CrawlerShutdownReport, LiveCrawlerDht, LiveCrawlerFetcher,
    LiveCrawlerStore, PassiveInputs, SystemClock,
};
use bt_dht::{
    CanonicalAddr, DhtMetrics, DhtService, LoadedNodesOutcome, load_persisted_nodes,
    save_persisted_nodes,
};
use bt_metainfo::{LiveMetadataFetcher, MetainfoMetrics};
use bt_search::{
    CompositeSearchEngine, LinearScanEngine, LiveStatsLookup, NoStatsLookup, ParsedQuery,
    RebuildSearchMode, RebuildSearchStats, SearchEngine, SearchError, SearchIndexMetrics,
    SearchIndexReader, SearchIndexWriter, SearchIndexerHandle, SearchIndexerTask, SearchMode,
    SearchRequest, SqliteSourceFactory, StatsLookup, TantivySearchEngine, rebuild_search_index,
};
use bt_store::{
    BackfillCancellation, BackfillOutcome, ReadOnlyLookupStore, RebuildStats, SqliteMetadataReader,
    StoreError, SwarmStats, TorrentId, TorrentStore, TorrentWithStats, inspect_derived_watermark,
    lookup_offline_v1, lookup_offline_v2, rebuild_derived,
};
use tokio::sync::watch;

use crate::api::{ApiState, HealthService, LookupService, ServiceFuture, StatsService};
use crate::cli::{
    Cli, Command, ConfigCommand, LookupHash, OutputFormat, SearchFormat, SearchModeArg,
    parse_lookup_hash,
};
use crate::dto::{
    CrawlerStatsDto, DhtStatsDto, MetainfoStatsDto, SearchIndexStatsDto, ServerMode, StatsDto,
    StoreStatsDto, TorrentDto, format_stats_text, format_torrent_text,
};
use crate::error::{ApiError, AppError, LookupError};
use crate::logging::init_logging;
use crate::server::{ApiServer, ApiServerHandle, BoundApiListeners};
use crate::uds_client::UdsClient;
use crate::web_ui::VerifiedWebUiDir;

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

#[derive(Debug, Clone, Default)]
pub(crate) struct CliEnv {
    pub(crate) btindexer_config: Option<OsString>,
    pub(crate) xdg_config_home: Option<OsString>,
    pub(crate) home: Option<OsString>,
    pub(crate) xdg_runtime_dir: Option<OsString>,
    pub(crate) system_config_path: Option<PathBuf>,
}

impl CliEnv {
    pub(crate) fn from_process() -> Self {
        Self {
            btindexer_config: std::env::var_os(bt_config::CONFIG_ENV_VAR),
            xdg_config_home: std::env::var_os("XDG_CONFIG_HOME"),
            home: std::env::var_os("HOME"),
            xdg_runtime_dir: std::env::var_os("XDG_RUNTIME_DIR"),
            system_config_path: Some(PathBuf::from(bt_config::SYSTEM_CONFIG_PATH)),
        }
    }

    #[cfg(test)]
    pub(crate) fn empty() -> Self {
        Self::default()
    }
}

fn load_config(
    config_path: Option<&Path>,
    env: &CliEnv,
) -> Result<(LoadOutcome, ConfigSource), AppError> {
    let mut candidates =
        bt_config::default_config_candidates(env.xdg_config_home.as_deref(), env.home.as_deref());
    // Replace the compiled-in system path with `env.system_config_path` so isolated unit tests
    // using `CliEnv::empty()` never read host `/etc/btindexer/btindexer.textproto`.
    let popped = candidates.pop();
    debug_assert_eq!(
        popped.as_deref(),
        Some(Path::new(bt_config::SYSTEM_CONFIG_PATH))
    );
    if let Some(sys_path) = &env.system_config_path {
        candidates.push(sys_path.clone());
    }

    bt_config::load_with_default_paths_and_probe(
        config_path,
        env.btindexer_config.as_deref(),
        &candidates,
        &SysHostProbe::new(),
    )
    .map_err(AppError::from)
}

fn log_config_source(source: &ConfigSource, info: bool) {
    match source {
        ConfigSource::Explicit(path) => {
            if info {
                tracing::info!(source = "explicit", path = %path.display(), "resolved configuration");
            } else {
                tracing::debug!(source = "explicit", path = %path.display(), "resolved configuration");
            }
        }
        ConfigSource::EnvVar(path) => {
            if info {
                tracing::info!(
                    source = "env",
                    env_var = bt_config::CONFIG_ENV_VAR,
                    path = %path.display(),
                    "resolved configuration"
                );
            } else {
                tracing::debug!(
                    source = "env",
                    env_var = bt_config::CONFIG_ENV_VAR,
                    path = %path.display(),
                    "resolved configuration"
                );
            }
        }
        ConfigSource::Discovered(path) => {
            if info {
                tracing::info!(source = "discovered", path = %path.display(), "resolved configuration");
            } else {
                tracing::debug!(source = "discovered", path = %path.display(), "resolved configuration");
            }
        }
        ConfigSource::BuiltinDefaults => {
            if info {
                tracing::info!(source = "builtin_defaults", "resolved configuration");
            } else {
                tracing::debug!(source = "builtin_defaults", "resolved configuration");
            }
        }
    }
}

fn collect_readonly_stats(
    storage: &StorageConfigResolved,
    search: &SearchConfigResolved,
) -> Result<StatsDto, StoreError> {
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

    let search_index = match search {
        SearchConfigResolved::Disabled => None,
        SearchConfigResolved::Enabled(search_cfg) => {
            match SearchIndexReader::open_existing(
                &storage.search_index_dir,
                search_cfg,
                meta.max_id,
            )
            .and_then(|idx| idx.stats_snapshot())
            {
                Ok(snap) => Some(SearchIndexStatsDto::from_snapshots(meta.max_id, snap, None)),
                Err(err) => {
                    tracing::warn!(
                        search_index_dir = %storage.search_index_dir.display(),
                        error = %err,
                        "failed to inspect search index during offline stats"
                    );
                    None
                }
            }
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
        search_index,
        dht: None,
        metainfo: None,
        crawler: None,
    })
}

struct ReadOnlyStatsLookup(Arc<ReadOnlyLookupStore>);

impl StatsLookup for ReadOnlyStatsLookup {
    fn get_live_stats(
        &self,
        id: TorrentId,
        now_unix: u64,
    ) -> Result<Option<SwarmStats>, StoreError> {
        self.0.read_decayed_stats(id, now_unix)
    }
}

struct CancelOnDrop(Option<BackfillCancellation>);

impl CancelOnDrop {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(cancel) = self.0.take() {
            cancel.cancel();
        }
    }
}

struct ReadOnlyDerivedLookupService {
    store: Arc<ReadOnlyLookupStore>,
    shutdown_rx: watch::Receiver<bool>,
}

impl LookupService for ReadOnlyDerivedLookupService {
    fn lookup(
        &self,
        hash: LookupHash,
    ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, LookupError>> {
        let store = Arc::clone(&self.store);
        let mut shutdown_rx = self.shutdown_rx.clone();
        Box::pin(async move {
            if *shutdown_rx.borrow() {
                return Err(LookupError::Cancelled);
            }

            let req_cancel = BackfillCancellation::new();
            let mut drop_guard = CancelOnDrop(Some(req_cancel.clone()));
            let blocking_cancel = req_cancel.clone();
            let now_unix = current_unix_secs();
            let mut join = tokio::task::spawn_blocking(move || match hash {
                LookupHash::V1(v1) => store.lookup_by_v1(v1, now_unix, &blocking_cancel),
                LookupHash::V2(v2) => store.lookup_by_v2(v2, now_unix, &blocking_cancel),
            });

            let res = tokio::select! {
                biased;
                () = crate::api::wait_for_shutdown(&mut shutdown_rx) => {
                    req_cancel.cancel();
                    drop_guard.disarm();
                    let _ = join.await;
                    return Err(LookupError::Cancelled);
                }
                res = &mut join => res,
            };

            drop_guard.disarm();
            res.map_err(|err| LookupError::Store(StoreError::Io(io::Error::other(err))))?
                .map_err(LookupError::from)
        })
    }

    fn lookup_by_id(
        &self,
        id: TorrentId,
    ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, LookupError>> {
        let store = Arc::clone(&self.store);
        let mut shutdown_rx = self.shutdown_rx.clone();
        Box::pin(async move {
            if *shutdown_rx.borrow() {
                return Err(LookupError::Cancelled);
            }

            let now_unix = current_unix_secs();
            let mut join = tokio::task::spawn_blocking(move || store.get_by_id(id, now_unix));

            let res = tokio::select! {
                biased;
                () = crate::api::wait_for_shutdown(&mut shutdown_rx) => {
                    let _ = join.await;
                    return Err(LookupError::Cancelled);
                }
                res = &mut join => res,
            };

            res.map_err(|err| LookupError::Store(StoreError::Io(io::Error::other(err))))?
                .map_err(LookupError::from)
        })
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

    fn lookup_by_id(
        &self,
        id: TorrentId,
    ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, LookupError>> {
        let store = Arc::clone(&self.store);
        Box::pin(async move {
            let now_unix = current_unix_secs();
            tokio::task::spawn_blocking(move || store.get_by_id(id, now_unix))
                .await
                .map_err(|err| LookupError::Store(StoreError::Io(io::Error::other(err))))?
                .map_err(LookupError::from)
        })
    }
}

struct ReadOnlyDerivedStatsService {
    store: Arc<ReadOnlyLookupStore>,
    search_reader: Option<SearchIndexReader>,
}

impl StatsService for ReadOnlyDerivedStatsService {
    fn snapshot(&self) -> ServiceFuture<'_, Result<StatsDto, ApiError>> {
        let store = Arc::clone(&self.store);
        let search_reader = self.search_reader.clone();
        Box::pin(async move {
            let (meta, last_indexed_id, search_index) = tokio::task::spawn_blocking(move || {
                let (meta, last_indexed_id) = store.stats()?;
                let search_index = match search_reader {
                    Some(reader) => match reader.stats_snapshot() {
                        Ok(snap) => {
                            Some(SearchIndexStatsDto::from_snapshots(meta.max_id, snap, None))
                        }
                        Err(err) => {
                            tracing::warn!(
                                error = %err,
                                "failed to collect search index stats snapshot"
                            );
                            None
                        }
                    },
                    None => None,
                };
                Ok::<_, ApiError>((meta, last_indexed_id, search_index))
            })
            .await
            .map_err(|err| ApiError::Internal(format!("stats task failed: {err}")))??;

            Ok(StatsDto {
                mode: ServerMode::SearchOnly,
                store: StoreStatsDto {
                    max_id: meta.max_id,
                    torrent_count: meta.torrent_count,
                    db_size_bytes: meta.db_size_bytes,
                    last_indexed_id: Some(last_indexed_id),
                    derived_locked: false,
                    dirty_stats_entries: None,
                    dropped_stats_updates: None,
                    triage_cache_len: None,
                    in_flight_count: None,
                },
                search_index,
                dht: None,
                metainfo: None,
                crawler: None,
            })
        })
    }
}

/// Holds ONLY lightweight metrics/store handles (never `CrawlerHandle` or `DhtService`).
struct LiveStatsService {
    store: Arc<TorrentStore>,
    search_index: Option<(SearchIndexReader, Arc<SearchIndexMetrics>)>,
    dht_metrics: Arc<DhtMetrics>,
    metainfo_metrics: Arc<MetainfoMetrics>,
    crawler_metrics: Arc<CrawlerMetrics>,
}

impl StatsService for LiveStatsService {
    fn snapshot(&self) -> ServiceFuture<'_, Result<StatsDto, ApiError>> {
        let store = Arc::clone(&self.store);
        let search_index = self.search_index.clone();
        let dht_metrics = Arc::clone(&self.dht_metrics);
        let metainfo_metrics = Arc::clone(&self.metainfo_metrics);
        let crawler_metrics = Arc::clone(&self.crawler_metrics);
        Box::pin(async move {
            let (store_stats, search_dto) = tokio::task::spawn_blocking(move || {
                let store_stats = store.stats()?;
                let search_dto = match search_index {
                    Some((reader, metrics)) => match reader.stats_snapshot() {
                        Ok(snap) => Some(SearchIndexStatsDto::from_snapshots(
                            store_stats.metadata.max_id,
                            snap,
                            Some(metrics.snapshot()),
                        )),
                        Err(err) => {
                            tracing::warn!(error = %err, "failed to collect search index stats snapshot");
                            None
                        }
                    },
                    None => None,
                };
                Ok::<_, ApiError>((store_stats, search_dto))
            })
            .await
            .map_err(|err| ApiError::Internal(format!("stats task failed: {err}")))??;

            Ok(StatsDto {
                mode: ServerMode::Daemon,
                store: StoreStatsDto::from(store_stats),
                search_index: search_dto,
                dht: Some(DhtStatsDto::from(dht_metrics.snapshot())),
                metainfo: Some(MetainfoStatsDto::from(metainfo_metrics.snapshot())),
                crawler: Some(CrawlerStatsDto::from(crawler_metrics.snapshot())),
            })
        })
    }
}

struct ReadOnlyHealthService {
    store: Arc<ReadOnlyLookupStore>,
}

impl HealthService for ReadOnlyHealthService {
    fn check(&self) -> ServiceFuture<'_, Result<(), ApiError>> {
        let store = Arc::clone(&self.store);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || store.health_check())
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
            tokio::task::spawn_blocking(move || store.health_check())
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
    let env = CliEnv::from_process();
    run_cli_with_env(cli, &env, out).await
}

pub(crate) async fn run_cli_with_env<W: Write>(
    cli: Cli,
    env: &CliEnv,
    out: &mut W,
) -> Result<(), AppError> {
    let (outcome, config_source) = load_config(cli.config.as_deref(), env)?;
    init_logging(&outcome.config.logging);
    if !matches!(cli.command, Command::Serve { .. }) {
        log_config_source(&config_source, false);
    }
    for warning in &outcome.host.warnings {
        tracing::warn!(%warning, "host resource probe warning");
    }

    let cfg = outcome.config;
    let host = outcome.host;
    match cli.command {
        Command::Config {
            command: ConfigCommand::Dump,
        } => run_config_dump(&cfg, out),
        Command::Search {
            query,
            include_files,
            limit,
            format,
            mode,
            offline,
            socket,
        } => {
            run_search(
                &cfg,
                env,
                &query,
                include_files,
                limit,
                format,
                mode,
                offline,
                socket.as_deref(),
                out,
            )
            .await
        }
        Command::Lookup {
            hash,
            format,
            offline,
            socket,
        } => run_lookup(&cfg, env, &hash, format, offline, socket.as_deref(), out).await,
        Command::Stats {
            format,
            offline,
            socket,
        } => run_stats(&cfg, env, format, offline, socket.as_deref(), out).await,
        Command::RebuildDerived => run_rebuild_derived(&cfg, out).await,
        Command::RebuildSearch { resume } => run_rebuild_search(&cfg, resume, out).await,
        Command::Serve {
            search_only,
            web_ui_dir,
        } => {
            run_serve(
                cfg,
                &host,
                &config_source,
                search_only,
                web_ui_dir.as_deref(),
            )
            .await
        }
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

fn resolve_uds_socket_path(
    explicit_socket: Option<&Path>,
    api: &ApiConfigResolved,
    xdg_runtime_dir: Option<&OsStr>,
) -> Result<PathBuf, AppError> {
    if let Some(path) = explicit_socket {
        let raw = path.as_os_str();
        if raw.is_empty() || raw.as_encoded_bytes().contains(&0) {
            return Err(AppError::Usage(
                "--socket path must be non-empty and must not contain NUL bytes".to_owned(),
            ));
        }
        return Ok(path.to_path_buf());
    }

    if let ApiConfigResolved::Enabled {
        listeners: ApiListeners::UnixOnly(unix) | ApiListeners::Both { unix, .. },
        ..
    } = api
    {
        return Ok(unix.path.as_path().to_path_buf());
    }

    if let Some(dir) = xdg_runtime_dir
        && !dir.is_empty()
    {
        let dir_path = Path::new(dir);
        if dir_path.is_absolute() {
            return Ok(dir_path.join("btindexer").join("api.sock"));
        }
    }

    Err(AppError::Usage(
        "no Unix domain socket configured for online mode; pass `--socket <PATH>`, configure `api.listen_unix`, set an absolute `XDG_RUNTIME_DIR`, or pass `--offline`".to_owned(),
    ))
}

fn write_search_hit<W: Write>(
    dto: &TorrentDto,
    format: SearchFormat,
    first_text_record: &mut bool,
    out: &mut W,
) -> Result<(), AppError> {
    match format {
        SearchFormat::Text => {
            if !*first_text_record {
                write_all_checked(out, b"\n")?;
            }
            *first_text_record = false;
            let rendered = format_torrent_text(dto);
            write_and_flush(out, rendered.as_bytes())
        }
        SearchFormat::Ndjson => {
            let mut line = serde_json::to_vec(dto)?;
            line.push(b'\n');
            write_and_flush(out, &line)
        }
    }
}

fn write_torrent_output<W: Write>(
    dto: &TorrentDto,
    format: OutputFormat,
    out: &mut W,
) -> Result<(), AppError> {
    match format {
        OutputFormat::Text => {
            let rendered = format_torrent_text(dto);
            write_and_flush(out, rendered.as_bytes())
        }
        OutputFormat::Json => {
            let mut bytes = serde_json::to_vec_pretty(dto)?;
            bytes.push(b'\n');
            write_and_flush(out, &bytes)
        }
    }
}

fn write_stats_output<W: Write>(
    stats: &StatsDto,
    format: OutputFormat,
    out: &mut W,
) -> Result<(), AppError> {
    match format {
        OutputFormat::Text => {
            let rendered = format_stats_text(stats);
            write_and_flush(out, rendered.as_bytes())
        }
        OutputFormat::Json => {
            let mut bytes = serde_json::to_vec_pretty(stats)?;
            bytes.push(b'\n');
            write_and_flush(out, &bytes)
        }
    }
}

async fn start_offline_search(
    cfg: &ResolvedConfig,
    parsed_query: ParsedQuery,
    include_files: bool,
    limit: Option<NonZeroUsize>,
    search_mode: SearchMode,
) -> Result<bt_search::SearchStream, AppError> {
    let (scan_chunk_size, max_concurrent_searches) = match &cfg.api {
        ApiConfigResolved::Enabled {
            scan_chunk_size,
            max_concurrent_searches,
            ..
        } => (*scan_chunk_size, *max_concurrent_searches),
        ApiConfigResolved::Disabled => (DEFAULT_SCAN_CHUNK_SIZE, DEFAULT_MAX_CONCURRENT_SEARCHES),
    };

    let req = SearchRequest {
        query: parsed_query,
        include_files,
        limit,
        mode: search_mode,
    };

    match search_mode {
        SearchMode::LinearScan => {
            let engine = LinearScanEngine::new(
                Arc::new(SqliteSourceFactory::new(&cfg.storage.metadata_db_path)),
                Arc::new(NoStatsLookup),
                scan_chunk_size,
                max_concurrent_searches,
            )?;
            Ok(engine.search(req).await?)
        }
        SearchMode::IndexedStream | SearchMode::IndexedRanked => {
            let SearchConfigResolved::Enabled(ref search_cfg) = cfg.search else {
                return Err(AppError::Search(SearchError::SearchIndexDisabled));
            };

            let db_path = cfg.storage.metadata_db_path.clone();
            let index_dir = cfg.storage.search_index_dir.clone();
            let search_cfg_cloned = search_cfg.clone();
            let reader_res =
                tokio::task::spawn_blocking(move || -> Result<SearchIndexReader, AppError> {
                    let sqlite = SqliteMetadataReader::open_readonly(&db_path)?;
                    let sqlite_max_id = sqlite.max_id()?;
                    let reader = SearchIndexReader::open_existing(
                        &index_dir,
                        &search_cfg_cloned,
                        sqlite_max_id,
                    )?;
                    Ok(reader)
                })
                .await
                .map_err(|err| AppError::Io(io::Error::other(err)))?;

            let reader = match reader_res {
                Ok(reader) => reader,
                Err(AppError::Search(SearchError::IndexMissing(path))) => {
                    tracing::error!(
                        search_index_dir = %path.display(),
                        "search index directory is missing or uninitialized; run `btindexer rebuild-search` or pass `--mode linear`"
                    );
                    return Err(AppError::Search(SearchError::IndexMissing(path)));
                }
                Err(err) => return Err(err),
            };

            let engine = TantivySearchEngine::new(
                reader,
                Arc::new(SqliteSourceFactory::new(&cfg.storage.metadata_db_path)),
                Arc::new(NoStatsLookup),
                search_cfg,
                max_concurrent_searches,
            )?;
            Ok(engine.search(req).await?)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_search<W: Write>(
    cfg: &ResolvedConfig,
    env: &CliEnv,
    raw_query: &str,
    include_files: bool,
    limit: Option<NonZeroUsize>,
    format: SearchFormat,
    mode: SearchModeArg,
    offline: bool,
    socket: Option<&Path>,
    out: &mut W,
) -> Result<(), AppError> {
    // Validation-before-I/O: parse query before resolving UDS or touching SQLite.
    let parsed_query =
        ParsedQuery::parse(raw_query).map_err(|err| AppError::InvalidQuery(err.to_string()))?;

    if offline && socket.is_some() {
        return Err(AppError::Usage(
            "--offline and --socket cannot be used together".to_owned(),
        ));
    }

    let search_mode = SearchMode::from(mode);
    if search_mode == SearchMode::LinearScan {
        let _ = parsed_query.prepare_linear()?;
    }
    if !offline {
        let socket_path =
            resolve_uds_socket_path(socket, &cfg.api, env.xdg_runtime_dir.as_deref())?;
        let mut first_text_record = true;
        return UdsClient::new(socket_path)
            .search_stream(raw_query, include_files, limit, search_mode, |dto| {
                write_search_hit(&dto, format, &mut first_text_record, out)
            })
            .await;
    }

    let mut rx = start_offline_search(cfg, parsed_query, include_files, limit, search_mode).await?;

    let mut first_text_record = true;
    while let Some(item) = rx.recv().await {
        let hit = item?;
        let dto = TorrentDto::from(hit);
        if let Err(err) = write_search_hit(&dto, format, &mut first_text_record, out) {
            drop(rx);
            return Err(err);
        }
    }

    Ok(())
}

async fn run_lookup<W: Write>(
    cfg: &ResolvedConfig,
    env: &CliEnv,
    raw_hash: &str,
    format: OutputFormat,
    offline: bool,
    socket: Option<&Path>,
    out: &mut W,
) -> Result<(), AppError> {
    // Validation-before-I/O: validate 40/64 hex before resolving UDS or opening storage.
    let parsed_hash = parse_lookup_hash(raw_hash)?;

    if offline && socket.is_some() {
        return Err(AppError::Usage(
            "--offline and --socket cannot be used together".to_owned(),
        ));
    }

    if !offline {
        let socket_path =
            resolve_uds_socket_path(socket, &cfg.api, env.xdg_runtime_dir.as_deref())?;
        let dto = UdsClient::new(socket_path).lookup(parsed_hash).await?;
        return write_torrent_output(&dto, format, out);
    }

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
                "store lock is held by another running btindexer instance; omit `--offline` to query GET /v1/torrents/{{hash}} over the Unix domain socket instead"
            );
            return Err(AppError::Store(StoreError::StoreLocked(path)));
        }
        Err(err) => return Err(AppError::Store(err)),
    };

    let Some(item) = found else {
        return Err(AppError::NotFound("torrent not found".to_owned()));
    };

    let dto = TorrentDto::from(item);
    write_torrent_output(&dto, format, out)
}

async fn run_stats<W: Write>(
    cfg: &ResolvedConfig,
    env: &CliEnv,
    format: OutputFormat,
    offline: bool,
    socket: Option<&Path>,
    out: &mut W,
) -> Result<(), AppError> {
    if offline && socket.is_some() {
        return Err(AppError::Usage(
            "--offline and --socket cannot be used together".to_owned(),
        ));
    }

    let stats = if offline {
        let storage = cfg.storage.clone();
        let search = cfg.search.clone();
        tokio::task::spawn_blocking(move || collect_readonly_stats(&storage, &search))
            .await
            .map_err(|err| AppError::Io(io::Error::other(err)))??
    } else {
        let socket_path =
            resolve_uds_socket_path(socket, &cfg.api, env.xdg_runtime_dir.as_deref())?;
        UdsClient::new(socket_path).stats().await?
    };

    write_stats_output(&stats, format, out)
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

async fn run_rebuild_search<W: Write>(
    cfg: &ResolvedConfig,
    resume: bool,
    out: &mut W,
) -> Result<(), AppError> {
    let SearchConfigResolved::Enabled(ref search_cfg) = cfg.search else {
        return Err(AppError::Usage(
            "cannot rebuild search index while search.disable_search_index is true".to_owned(),
        ));
    };

    let mut signals = ShutdownSignal::register()?;
    let cancel = BackfillCancellation::new();
    let sig_cancel = cancel.clone();
    let sig_task = tokio::spawn(async move {
        let sig = signals.wait_next().await;
        tracing::warn!(
            signal = sig,
            "shutdown signal received during rebuild-search; committing staged documents cleanly"
        );
        sig_cancel.cancel();
    });

    let res = run_rebuild_search_with_cancel(cfg, search_cfg, resume, cancel, out).await;
    sig_task.abort();
    res
}

async fn run_rebuild_search_with_cancel<W: Write>(
    cfg: &ResolvedConfig,
    search_cfg: &SearchIndexConfigResolved,
    resume: bool,
    cancel: BackfillCancellation,
    out: &mut W,
) -> Result<(), AppError> {
    let mode = if resume {
        RebuildSearchMode::Resume
    } else {
        RebuildSearchMode::Fresh
    };
    tracing::info!(
        metadata_db = %cfg.storage.metadata_db_path.display(),
        search_index_dir = %cfg.storage.search_index_dir.display(),
        ?mode,
        "starting Tantivy search index rebuild"
    );

    let storage = cfg.storage.clone();
    let search_cfg = search_cfg.clone();
    let res = tokio::task::spawn_blocking(move || {
        rebuild_search_index(&storage, &search_cfg, mode, &cancel)
    })
    .await
    .map_err(|err| AppError::Io(io::Error::other(err)))?;

    let stats: RebuildSearchStats = match res {
        Ok(stats) => stats,
        Err(SearchError::IndexLocked(path)) => {
            tracing::error!(
                lock_path = %path.display(),
                "search index lock is held by another running btindexer instance; stop `btindexer serve` or query its HTTP API instead"
            );
            return Err(AppError::Search(SearchError::IndexLocked(path)));
        }
        Err(SearchError::IndexMissing(path)) => {
            tracing::error!(
                search_index_dir = %path.display(),
                "search index directory is missing or uninitialized; run `btindexer rebuild-search` (without `--resume`) to initialize it"
            );
            return Err(AppError::Search(SearchError::IndexMissing(path)));
        }
        Err(err) => return Err(AppError::Search(err)),
    };

    tracing::info!(
        scanned_rows = stats.scanned_rows,
        committed_batches = stats.committed_batches,
        last_indexed_id = stats.last_indexed_id,
        cancelled = stats.cancelled,
        "finished Tantivy search index rebuild"
    );

    let summary = format!(
        "scanned_rows: {}\ncommitted_batches: {}\nlast_indexed_id: {}\ncancelled: {}\n",
        stats.scanned_rows, stats.committed_batches, stats.last_indexed_id, stats.cancelled
    );
    write_and_flush(out, summary.as_bytes())
}

fn resolve_web_ui_dir(
    cli_override: Option<&Path>,
    cfg: &ResolvedConfig,
) -> Result<Option<WebUiDir>, AppError> {
    match cli_override {
        Some(raw) => {
            if matches!(cfg.api, ApiConfigResolved::Disabled) {
                return Err(AppError::Usage(
                    "--web-ui-dir requires HTTP API to be enabled (api.disable_api is true)"
                        .to_owned(),
                ));
            }
            let validated =
                WebUiDir::from_cli_path(raw).map_err(|err| AppError::Usage(err.to_string()))?;
            bt_config::validate_web_ui_dir_no_storage_overlap(
                validated.as_path(),
                &cfg.storage,
                &cfg.dht,
                &cfg.api,
            )
            .map_err(|err| AppError::Usage(err.to_string()))?;
            Ok(Some(validated))
        }
        None => match &cfg.api {
            ApiConfigResolved::Enabled { web_ui_dir, .. } => Ok(web_ui_dir.clone()),
            ApiConfigResolved::Disabled => Ok(None),
        },
    }
}

async fn run_serve(
    cfg: ResolvedConfig,
    host: &HostResources,
    config_source: &ConfigSource,
    search_only: bool,
    cli_web_ui_dir: Option<&Path>,
) -> Result<(), AppError> {
    log_config_source(config_source, true);
    if search_only && matches!(cfg.api, ApiConfigResolved::Disabled) {
        return Err(AppError::Usage(
            "--search-only requires HTTP API to be enabled (api.disable_api is true)".to_owned(),
        ));
    }
    let effective_web_ui_dir = resolve_web_ui_dir(cli_web_ui_dir, &cfg)?;
    let verified_web_ui_dir = if let Some(ref dir) = effective_web_ui_dir {
        let protected_paths =
            bt_config::collect_protected_runtime_paths(&cfg.storage, &cfg.dht, &cfg.api);
        let cwd = std::env::current_dir()?;
        let verified = VerifiedWebUiDir::open_existing(dir.as_path(), &protected_paths, &cwd)?;
        tracing::info!(
            web_ui_dir = %verified.as_path().display(),
            "WebUI static asset serving enabled"
        );
        Some(verified)
    } else {
        None
    };

    // Register OS signal handlers BEFORE binding any listeners.
    let signals = ShutdownSignal::register()?;

    // Bind API listeners BEFORE starting Crawler / DhtService so bind errors fail fast with zero orphaned tasks.
    let bound_listeners = match &cfg.api {
        ApiConfigResolved::Enabled { listeners, .. } => Some(ApiServer::bind(listeners).await?),
        ApiConfigResolved::Disabled => None,
    };

    tracing::info!(
        effective_ram_mb = host.total_ram_bytes / (1024 * 1024),
        effective_cpus = host.cpu_count.get(),
        metadata_storage = ?host.metadata_storage,
        derived_storage = ?host.derived_storage,
        search_index_storage = ?host.search_index_storage,
        "resolved effective host hardware resources"
    );

    if search_only {
        let bound = bound_listeners.ok_or_else(|| {
            AppError::Usage("--search-only requires HTTP API listeners".to_owned())
        })?;
        return run_serve_search_only(cfg, bound, verified_web_ui_dir, signals).await;
    }

    run_serve_daemon(cfg, bound_listeners, verified_web_ui_dir, signals).await
}

const DHT_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(5);

async fn drive_shutdown_signal<F, Fut>(mut signals: ShutdownSignal, run: F) -> Result<(), AppError>
where
    F: FnOnce(tokio::sync::oneshot::Receiver<&'static str>) -> Fut,
    Fut: Future<Output = Result<(), AppError>>,
{
    let (sig_tx, sig_rx) = tokio::sync::oneshot::channel();
    let sig_task = tokio::spawn(async move {
        let sig = signals.wait_next().await;
        let _ = sig_tx.send(sig);
        loop {
            let sig = signals.wait_next().await;
            tracing::warn!(
                signal = sig,
                "received shutdown signal during drain; letting bounded durability drain finish"
            );
        }
    });
    let res = run(sig_rx).await;
    sig_task.abort();
    res
}

async fn run_serve_search_only(
    cfg: ResolvedConfig,
    bound: BoundApiListeners,
    web_ui_dir: Option<VerifiedWebUiDir>,
    signals: ShutdownSignal,
) -> Result<(), AppError> {
    drive_shutdown_signal(signals, |sig_rx| {
        run_serve_search_only_with_shutdown(
            cfg,
            bound,
            web_ui_dir,
            async move { sig_rx.await.unwrap_or("SIGINT") },
        )
    })
    .await
}

async fn run_serve_search_only_with_shutdown<F: Future<Output = &'static str>>(
    cfg: ResolvedConfig,
    bound: BoundApiListeners,
    web_ui_dir: Option<VerifiedWebUiDir>,
    shutdown_signal: F,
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

    // Fail fast if metadata.db or derived/ is missing, locked, or ahead of metadata.
    let storage_cfg = cfg.storage.clone();
    let store_res =
        tokio::task::spawn_blocking(move || ReadOnlyLookupStore::open_existing(&storage_cfg))
            .await
            .map_err(|err| AppError::Io(io::Error::other(err)))?;
    let store = match store_res {
        Ok(store) => Arc::new(store),
        Err(StoreError::StoreLocked(path)) => {
            tracing::error!(
                lock_path = %path.display(),
                "store lock is held by another running btindexer instance; full `btindexer serve` already serves /v1/search and /v1/torrents/{{hash}}"
            );
            return Err(AppError::Store(StoreError::StoreLocked(path)));
        }
        Err(StoreError::DerivedMissing(path)) => {
            tracing::error!(
                derived_dir = %path.display(),
                "derived index directory is missing or uninitialized; run `btindexer rebuild-derived` before starting `btindexer serve --search-only`"
            );
            return Err(AppError::Store(StoreError::DerivedMissing(path)));
        }
        Err(err) => return Err(AppError::Store(err)),
    };

    let (search_reader, indexed_parts) = match &cfg.search {
        SearchConfigResolved::Disabled => (None, None),
        SearchConfigResolved::Enabled(search_cfg) => {
            let store_for_stats = Arc::clone(&store);
            let index_dir = cfg.storage.search_index_dir.clone();
            let search_cfg_cloned = search_cfg.clone();
            let open_res =
                tokio::task::spawn_blocking(move || -> Result<SearchIndexReader, AppError> {
                    let (meta, _) = store_for_stats.stats()?;
                    Ok(SearchIndexReader::open_existing(
                        &index_dir,
                        &search_cfg_cloned,
                        meta.max_id,
                    )?)
                })
                .await
                .map_err(|err| AppError::Io(io::Error::other(err)))?;

            let reader = match open_res {
                Ok(reader) => reader,
                Err(AppError::Search(SearchError::IndexMissing(path))) => {
                    tracing::error!(
                        search_index_dir = %path.display(),
                        "search index directory is missing or uninitialized; run `btindexer rebuild-search` before starting `btindexer serve --search-only`"
                    );
                    return Err(AppError::Search(SearchError::IndexMissing(path)));
                }
                Err(err) => return Err(err),
            };
            let batch_factory = Arc::new(SqliteSourceFactory::new(&cfg.storage.metadata_db_path));
            (
                Some(reader.clone()),
                Some((reader, batch_factory, search_cfg)),
            )
        }
    };

    let search = Arc::new(CompositeSearchEngine::new(
        indexed_parts,
        Arc::new(SqliteSourceFactory::new(&cfg.storage.metadata_db_path)),
        Arc::new(ReadOnlyStatsLookup(Arc::clone(&store))),
        scan_chunk_size,
        max_concurrent_searches,
    )?);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let shutdown_cancel = shutdown_tx.clone();
    let state = ApiState {
        search,
        lookup: Arc::new(ReadOnlyDerivedLookupService {
            store: Arc::clone(&store),
            shutdown_rx: shutdown_rx.clone(),
        }),
        stats: Arc::new(ReadOnlyDerivedStatsService {
            store: Arc::clone(&store),
            search_reader,
        }),
        health: Arc::new(ReadOnlyHealthService { store }),
        shutdown_rx,
        web_ui_dir,
    };

    let api_handle = ApiServer::serve(bound, state, shutdown_tx);
    tracing::info!("btindexer serve (--search-only) ready");

    let sig = shutdown_signal.await;
    tracing::info!(signal = sig, "shutdown signal received; draining HTTP API");

    let _ = shutdown_cancel.send(true);
    api_handle.shutdown().await;
    Ok(())
}

async fn load_persisted_dht_seeds(dht_cfg: &DhtConfigResolved) -> Vec<CanonicalAddr> {
    let NodePersistenceConfig::Enabled {
        path,
        max_nodes_per_family,
    } = &dht_cfg.node_persistence
    else {
        return Vec::new();
    };

    let path_owned = path.clone();
    let families = dht_cfg.ip_families;
    let cap = *max_nodes_per_family;
    match tokio::task::spawn_blocking(move || load_persisted_nodes(&path_owned, &families, cap))
        .await
    {
        Ok(Ok(outcome @ LoadedNodesOutcome::Loaded { .. })) => {
            if let LoadedNodesOutcome::Loaded {
                ref v4,
                ref v6,
                saved_at_unix,
                discarded_unroutable_or_filtered,
            } = outcome
            {
                tracing::info!(
                    path = %path.display(),
                    loaded_v4 = v4.len(),
                    loaded_v6 = v6.len(),
                    saved_at_unix,
                    discarded_unroutable_or_filtered,
                    "loaded persisted DHT routing contacts for warm-start seeding"
                );
            }
            outcome.into_interleaved_seeds()
        }
        Ok(Ok(LoadedNodesOutcome::Missing)) => {
            tracing::debug!(
                path = %path.display(),
                "no persisted DHT nodes file found; starting cold"
            );
            Vec::new()
        }
        Ok(Err(err)) => {
            tracing::warn!(
                path = %path.display(),
                error = %err,
                "failed to load persisted DHT nodes; continuing cold start"
            );
            Vec::new()
        }
        Err(join_err) => {
            tracing::warn!(
                path = %path.display(),
                error = %join_err,
                "persisted DHT nodes load task failed; continuing cold start"
            );
            Vec::new()
        }
    }
}

async fn persist_dht_nodes_on_shutdown(dht: &DhtService, dht_cfg: &DhtConfigResolved) {
    let NodePersistenceConfig::Enabled {
        path,
        max_nodes_per_family,
    } = &dht_cfg.node_persistence
    else {
        return;
    };

    let Ok(snapshot) = tokio::time::timeout(
        DHT_SNAPSHOT_TIMEOUT,
        dht.snapshot_routing_nodes(*max_nodes_per_family, current_unix_secs()),
    )
    .await
    else {
        tracing::warn!(
            path = %path.display(),
            timeout_secs = DHT_SNAPSHOT_TIMEOUT.as_secs(),
            "timed out snapshotting DHT routing tables on shutdown; skipping persistence"
        );
        return;
    };

    let path_owned = path.clone();
    match tokio::task::spawn_blocking(move || save_persisted_nodes(&path_owned, &snapshot)).await {
        Ok(Ok(report)) => {
            tracing::info!(
                path = %path.display(),
                written = report.written,
                skipped_empty = report.skipped_empty,
                "persisted DHT routing contacts on shutdown"
            );
        }
        Ok(Err(err)) => {
            tracing::warn!(
                path = %path.display(),
                error = %err,
                "failed to persist DHT routing contacts on shutdown"
            );
        }
        Err(join_err) => {
            tracing::warn!(
                path = %path.display(),
                error = %join_err,
                "DHT node persistence save task failed on shutdown"
            );
        }
    }
}

async fn run_serve_daemon(
    cfg: ResolvedConfig,
    bound_listeners: Option<BoundApiListeners>,
    web_ui_dir: Option<VerifiedWebUiDir>,
    signals: ShutdownSignal,
) -> Result<(), AppError> {
    drive_shutdown_signal(signals, |sig_rx| {
        run_serve_daemon_with_shutdown(cfg, bound_listeners, web_ui_dir, async move {
            sig_rx.await.unwrap_or("SIGINT")
        })
    })
    .await
}

type DaemonSearchEngine =
    CompositeSearchEngine<SqliteSourceFactory, SqliteSourceFactory, LiveStatsLookup>;

struct DaemonSearchHandles {
    writer: SearchIndexWriter,
    reader: SearchIndexReader,
    metrics: Arc<SearchIndexMetrics>,
    search_cfg: SearchIndexConfigResolved,
}

async fn open_daemon_search_writer(
    storage_cfg: &StorageConfigResolved,
    search_cfg: &SearchConfigResolved,
    sqlite_max_id: u64,
) -> Result<Option<DaemonSearchHandles>, AppError> {
    let SearchConfigResolved::Enabled(search_cfg) = search_cfg else {
        return Ok(None);
    };
    let index_dir = storage_cfg.search_index_dir.clone();
    let cfg_cloned = search_cfg.clone();
    let res = tokio::task::spawn_blocking(move || {
        SearchIndexWriter::open_or_create(&index_dir, &cfg_cloned, sqlite_max_id)
    })
    .await
    .map_err(|err| AppError::Io(io::Error::other(err)))?;

    let writer = match res {
        Ok(writer) => writer,
        Err(SearchError::IndexLocked(path)) => {
            tracing::error!(
                lock_path = %path.display(),
                "search index lock is held by another running btindexer instance"
            );
            return Err(AppError::Search(SearchError::IndexLocked(path)));
        }
        Err(err) => return Err(AppError::Search(err)),
    };
    let reader = writer.reader();
    let metrics = Arc::new(SearchIndexMetrics::default());
    tracing::info!(
        search_index_dir = %storage_cfg.search_index_dir.display(),
        last_indexed_id = writer.committed_last_id(),
        "opened Tantivy search index writer"
    );
    Ok(Some(DaemonSearchHandles {
        writer,
        reader,
        metrics,
        search_cfg: search_cfg.clone(),
    }))
}

#[allow(clippy::too_many_arguments)]
fn start_daemon_api(
    bound_listeners: Option<BoundApiListeners>,
    daemon_search: Option<Arc<DaemonSearchEngine>>,
    store: &Arc<TorrentStore>,
    search_stats: Option<(SearchIndexReader, Arc<SearchIndexMetrics>)>,
    dht_metrics: Arc<DhtMetrics>,
    metainfo_metrics: Arc<MetainfoMetrics>,
    crawler_metrics: Arc<CrawlerMetrics>,
    web_ui_dir: Option<VerifiedWebUiDir>,
) -> Option<ApiServerHandle> {
    let (Some(bound), Some(search)) = (bound_listeners, daemon_search) else {
        return None;
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let state = ApiState {
        search,
        lookup: Arc::new(LiveLookupService {
            store: Arc::clone(store),
        }),
        stats: Arc::new(LiveStatsService {
            store: Arc::clone(store),
            search_index: search_stats,
            dht_metrics,
            metainfo_metrics,
            crawler_metrics,
        }),
        health: Arc::new(LiveHealthService {
            store: Arc::clone(store),
        }),
        shutdown_rx,
        web_ui_dir,
    };
    Some(ApiServer::serve(bound, state, shutdown_tx))
}

fn spawn_torrent_count_backfill(
    store: Arc<TorrentStore>,
    cancel: BackfillCancellation,
) -> tokio::task::JoinHandle<()> {
    tokio::task::spawn_blocking(
        move || match store.backfill_torrent_count_if_needed(&cancel) {
            Ok(BackfillOutcome::Backfilled { torrent_count }) => {
                tracing::info!(torrent_count, "backfilled SQLite v2 torrent_count");
            }
            Ok(BackfillOutcome::AlreadyPopulated) => {
                tracing::debug!("SQLite v2 torrent_count already populated");
            }
            Ok(BackfillOutcome::Cancelled) => {
                tracing::debug!("SQLite v2 torrent_count backfill cancelled during shutdown");
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "SQLite v2 torrent_count backfill failed; stats will fall back to max_id until next restart"
                );
            }
        },
    )
}

fn build_daemon_search_engine(
    cfg: &ResolvedConfig,
    bound_listeners: Option<&BoundApiListeners>,
    store: &Arc<TorrentStore>,
    search_handles: Option<&DaemonSearchHandles>,
) -> Result<Option<Arc<DaemonSearchEngine>>, AppError> {
    let (
        Some(_),
        ApiConfigResolved::Enabled {
            scan_chunk_size,
            max_concurrent_searches,
            ..
        },
    ) = (bound_listeners, &cfg.api)
    else {
        return Ok(None);
    };

    let indexed_parts = search_handles.map(|h| {
        (
            h.reader.clone(),
            Arc::new(SqliteSourceFactory::new(&cfg.storage.metadata_db_path)),
            &h.search_cfg,
        )
    });
    Ok(Some(Arc::new(CompositeSearchEngine::new(
        indexed_parts,
        Arc::new(SqliteSourceFactory::new(&cfg.storage.metadata_db_path)),
        Arc::new(LiveStatsLookup::new(Arc::clone(store))),
        *scan_chunk_size,
        *max_concurrent_searches,
    )?)))
}

struct StartedDaemonPipeline {
    dht: Arc<DhtService>,
    dht_metrics: Arc<DhtMetrics>,
    metainfo_metrics: Arc<MetainfoMetrics>,
    crawler: bt_crawler::CrawlerHandle,
    crawler_metrics: Arc<CrawlerMetrics>,
}

async fn start_daemon_dht_and_crawler(
    cfg: &ResolvedConfig,
    store: &Arc<TorrentStore>,
) -> Result<StartedDaemonPipeline, AppError> {
    // Load persisted DHT contacts (fail-open) BEFORE binding DhtService.
    let initial_seeds = load_persisted_dht_seeds(&cfg.dht).await;

    let (dht, passive_rx) = DhtService::bind(&cfg.dht, cfg.crawler.channel_capacity)?;
    let passive_get_peers_rx = dht.take_passive_get_peers_rx();
    let dht = Arc::new(dht);
    let dht_metrics = dht.metrics_handle();

    let fetcher = match LiveMetadataFetcher::from_config(cfg) {
        Ok(fetcher) => fetcher,
        Err(err) => {
            dht.shutdown().await;
            return Err(AppError::from(err));
        }
    };
    let metainfo_metrics = fetcher.metrics_handle();

    let crawler_dht = Arc::new(
        LiveCrawlerDht::new(
            Arc::clone(&dht),
            cfg.dht.bootstrap_nodes.clone(),
            cfg.dht.ip_families,
        )
        .with_seed_nodes(initial_seeds),
    );
    let crawler = match Crawler::start_with_passive_inputs(
        cfg,
        crawler_dht,
        PassiveInputs {
            announces: passive_rx,
            get_peers: passive_get_peers_rx,
        },
        Arc::new(LiveCrawlerFetcher(fetcher)),
        Arc::new(LiveCrawlerStore(Arc::clone(store))),
        Arc::new(SystemClock),
    ) {
        Ok(handle) => handle,
        Err(err) => {
            dht.shutdown().await;
            return Err(AppError::from(err));
        }
    };
    let crawler_metrics = crawler.metrics_handle();
    Ok(StartedDaemonPipeline {
        dht,
        dht_metrics,
        metainfo_metrics,
        crawler,
        crawler_metrics,
    })
}

async fn run_serve_daemon_with_shutdown<F: Future<Output = &'static str>>(
    cfg: ResolvedConfig,
    bound_listeners: Option<BoundApiListeners>,
    web_ui_dir: Option<VerifiedWebUiDir>,
    shutdown_signal: F,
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

    // Open/validate SearchIndexWriter BEFORE binding DhtService or starting Crawler
    // (even when api.disable_api is true) so corrupt/locked/incompatible index fails fast.
    let search_handles =
        open_daemon_search_writer(&cfg.storage, &cfg.search, open_report.sqlite_max_id).await?;

    // Construct fallible search engine before binding DhtService or starting Crawler
    // so invalid concurrency never leaves orphaned live background tasks.
    let daemon_search = build_daemon_search_engine(
        &cfg,
        bound_listeners.as_ref(),
        &store,
        search_handles.as_ref(),
    )?;

    let pipeline = start_daemon_dht_and_crawler(&cfg, &store).await?;

    let api_search_stats = search_handles
        .as_ref()
        .map(|h| (h.reader.clone(), Arc::clone(&h.metrics)));
    let api_handle = start_daemon_api(
        bound_listeners,
        daemon_search,
        &store,
        api_search_stats,
        pipeline.dht_metrics,
        pipeline.metainfo_metrics,
        pipeline.crawler_metrics,
        web_ui_dir,
    );

    let search_indexer_handle: Option<SearchIndexerHandle> = search_handles.map(|h| {
        SearchIndexerTask::new(
            SqliteSourceFactory::new(&cfg.storage.metadata_db_path),
            h.writer,
            &h.search_cfg,
            h.metrics,
        )
        .spawn()
    });

    let backfill_cancel = BackfillCancellation::new();
    let backfill_handle = spawn_torrent_count_backfill(Arc::clone(&store), backfill_cancel.clone());

    tracing::info!("btindexer daemon ready");
    let sig = shutdown_signal.await;
    tracing::info!(
        signal = sig,
        "shutdown signal received; starting ordered graceful shutdown"
    );

    // 1. Stop HTTP API, flush search indexer (NoMergePolicy, fail-open), and cancel backfill (releases SQLite WAL readers).
    backfill_cancel.cancel();
    if let Some(handle) = api_handle {
        handle.shutdown().await;
    }
    if let Some(handle) = search_indexer_handle {
        handle.shutdown().await;
    }
    if let Err(err) = backfill_handle.await {
        tracing::warn!(error = %err, "SQLite torrent_count backfill task panicked during shutdown");
    }

    // 2. Bounded 4-phase crawler shutdown + final durability flush/checkpoint/sync.
    let report = pipeline.crawler.shutdown().await;

    // 3. Snapshot live DHT routing tables and persist atomically before stopping DHT actors.
    persist_dht_nodes_on_shutdown(&pipeline.dht, &cfg.dht).await;

    // 4. Idempotent DHT shutdown (always runs unconditionally).
    pipeline.dht.shutdown().await;

    evaluate_shutdown_report(&report)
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
                offline: true,
                socket: None,
            },
        };
        let err = run_cli_with_env(missing_cfg, &CliEnv::empty(), &mut Vec::new())
            .await
            .expect_err("missing config");
        assert_eq!(err.exit_code_u8(), 2);

        // 2. serve --search-only with disable_api: true -> exit 2
        let serve_contradiction = Cli {
            config: Some(cfg_path.clone()),
            command: Command::Serve {
                search_only: true,
                web_ui_dir: None,
            },
        };
        let err = run_cli_with_env(serve_contradiction, &CliEnv::empty(), &mut Vec::new())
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
                mode: SearchModeArg::Stream,
                offline: true,
                socket: None,
            },
        };
        let err = run_cli_with_env(bad_search, &CliEnv::empty(), &mut Vec::new())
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
                offline: true,
                socket: None,
            },
        };
        let err = run_cli_with_env(bad_lookup, &CliEnv::empty(), &mut Vec::new())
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
                offline: true,
                socket: None,
            },
        };
        let err = run_cli_with_env(missing_db_lookup, &CliEnv::empty(), &mut Vec::new())
            .await
            .expect_err("missing db lookup");
        assert_eq!(err.exit_code_u8(), 1);
        assert!(!data_dir.exists());

        let missing_db_stats = Cli {
            config: Some(cfg_path),
            command: Command::Stats {
                format: OutputFormat::Json,
                offline: true,
                socket: None,
            },
        };
        let err = run_cli_with_env(missing_db_stats, &CliEnv::empty(), &mut Vec::new())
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
            Command::RebuildSearch { resume: false },
            Command::Search {
                query: "ubuntu".to_owned(),
                include_files: false,
                limit: None,
                format: SearchFormat::Ndjson,
                mode: SearchModeArg::Stream,
                offline: true,
                socket: None,
            },
            Command::Search {
                query: "ubuntu".to_owned(),
                include_files: false,
                limit: None,
                format: SearchFormat::Ndjson,
                mode: SearchModeArg::Linear,
                offline: true,
                socket: None,
            },
            Command::Lookup {
                hash: v1.to_string(),
                format: OutputFormat::Json,
                offline: true,
                socket: None,
            },
            Command::Stats {
                format: OutputFormat::Text,
                offline: true,
                socket: None,
            },
            Command::RebuildDerived,
        ] {
            let cli = Cli {
                config: Some(cfg_path.clone()),
                command,
            };
            let err = run_cli_with_env(cli, &CliEnv::empty(), &mut BrokenPipeWriter)
                .await
                .expect_err("broken pipe expected");
            assert!(matches!(err, AppError::BrokenPipe));
            assert_eq!(err.exit_code_u8(), 0);
        }
    }

    #[tokio::test]
    async fn config_dump_emits_valid_reparseable_textproto() {
        let mut out = Vec::new();
        run_cli_with_env(
            Cli {
                config: None,
                command: Command::Config {
                    command: ConfigCommand::Dump,
                },
            },
            &CliEnv::empty(),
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

    #[derive(Clone, Default)]
    struct LogCaptureWriter(Arc<std::sync::Mutex<Vec<u8>>>);

    impl Write for LogCaptureWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogCaptureWriter {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    fn alloc_free_v4_port() -> u16 {
        std::net::UdpSocket::bind("127.0.0.1:0")
            .expect("bind ephemeral")
            .local_addr()
            .expect("local addr")
            .port()
    }

    fn daemon_cfg_text(
        data_dir: &Path,
        dht_port: u16,
        bootstrap_addr: std::net::SocketAddr,
        disable_persistence: bool,
    ) -> String {
        format!(
            "storage {{\n  data_dir: \"{}\"\n}}\ndht {{\n  disable_ipv6: true\n  listen_ipv4: \"127.0.0.1:{}\"\n  disable_default_bootstrap_nodes: true\n  bootstrap_nodes: [\"{}\"]\n  disable_node_persistence: {}\n}}\napi {{\n  disable_api: true\n}}\n",
            data_dir.display(),
            dht_port,
            bootstrap_addr,
            disable_persistence
        )
    }

    #[tokio::test]
    async fn daemon_warm_start_seeds_from_persisted_nodes_and_saves_on_shutdown() {
        use bt_protocol::dht_nodes_proto::{
            PersistedBep51Support, PersistedNodeEntry, PersistedNodeSnapshot,
            decode_persisted_nodes,
        };
        use bt_protocol::id::NodeId;
        use bt_protocol::krpc::{
            KrpcBodyIn, KrpcBodyOut, KrpcMessageOut, KrpcQueryIn, KrpcQueryOut, KrpcResponse,
            decode_krpc, encode_krpc,
        };

        let dir = TempDir::new().expect("tempdir");
        let data_dir = dir.path().join("data");
        let persisted_path = data_dir.join("dht_nodes.pb");

        // Keep silent bootstrap socket bound so bootstrap_nodes never replies.
        let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
        let boot_addr = silent_boot.local_addr().expect("boot addr");

        // Fake loopback DHT peer that replies to ping and signals once queried from RoutingTable.
        let fake_peer = tokio::net::UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("fake peer");
        let fake_peer_addr = fake_peer.local_addr().expect("peer addr");
        let peer_id = NodeId::new([0x42; 20]);

        save_persisted_nodes(
            &persisted_path,
            &PersistedNodeSnapshot {
                saved_at_unix: 1_700_000_000,
                nodes: vec![PersistedNodeEntry {
                    id: None,
                    addr: fake_peer_addr,
                    bep42_verified: false,
                    bep51_support: PersistedBep51Support::Unknown,
                    last_responded_unix: 1_700_000_000,
                }],
            },
        )
        .expect("seed initial dht_nodes.pb");

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let peer_task = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            let mut entered_tx = Some(entered_tx);
            while let Ok((len, from)) = fake_peer.recv_from(&mut buf).await {
                let Ok(msg) = decode_krpc(&buf[..len]) else {
                    continue;
                };
                if let KrpcBodyIn::Query(q) = msg.body {
                    let is_followup = matches!(
                        q,
                        KrpcQueryIn::Known(
                            KrpcQueryOut::FindNode { .. } | KrpcQueryOut::SampleInfohashes { .. }
                        )
                    );
                    let reply = KrpcMessageOut {
                        tx_id: msg.tx_id,
                        external_ip: None,
                        body: KrpcBodyOut::Response(KrpcResponse {
                            id: peer_id,
                            token: None,
                            nodes: Vec::new(),
                            nodes6: Vec::new(),
                            values: Vec::new(),
                            samples: None,
                            interval: None,
                            num: None,
                        }),
                    };
                    let _ = fake_peer.send_to(&encode_krpc(&reply), from).await;
                    if is_followup && let Some(tx) = entered_tx.take() {
                        let _ = tx.send(());
                    }
                }
            }
        });

        let dht_port = alloc_free_v4_port();
        let cfg = load_from_str(&daemon_cfg_text(&data_dir, dht_port, boot_addr, false))
            .expect("config")
            .config;

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let daemon = tokio::spawn(run_serve_daemon_with_shutdown(cfg, None, None, async move {
            let _ = shutdown_rx.await;
            "SIGTERM"
        }));

        // Deterministic proof: fake_peer responded to persisted-seed ping, entered RoutingTable,
        // and was subsequently queried by find_node_task / sample_infohashes_task.
        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .expect("peer should enter routing table from persisted seed ping")
            .expect("entered_tx");

        let _ = shutdown_tx.send(());
        daemon.await.expect("join").expect("clean shutdown");
        peer_task.abort();
        drop(silent_boot);

        // Graceful shutdown persisted the live RoutingTable contact (with verified NodeId) to disk.
        let saved_bytes = std::fs::read(&persisted_path).expect("read saved dht_nodes.pb");
        let saved = decode_persisted_nodes(&saved_bytes).expect("decode saved dht_nodes.pb");
        assert_eq!(saved.nodes.len(), 1);
        assert_eq!(saved.nodes[0].addr, fake_peer_addr);
        assert_eq!(saved.nodes[0].id, Some(peer_id));
    }

    async fn spawn_loopback_dht_peer_and_seed(
        persisted_path: &Path,
        peer_id: bt_protocol::id::NodeId,
        expected_get_peers_hash: Option<bt_protocol::id::DhtHash>,
    ) -> (
        std::net::SocketAddr,
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Receiver<()>,
        tokio::task::JoinHandle<()>,
    ) {
        use bt_protocol::dht_nodes_proto::{
            PersistedBep51Support, PersistedNodeEntry, PersistedNodeSnapshot,
        };
        use bt_protocol::krpc::{
            KrpcBodyIn, KrpcBodyOut, KrpcMessageOut, KrpcQueryIn, KrpcQueryOut, KrpcResponse,
            decode_krpc, encode_krpc,
        };

        let fake_peer = tokio::net::UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("fake peer");
        let fake_peer_addr = fake_peer.local_addr().expect("peer addr");
        save_persisted_nodes(
            persisted_path,
            &PersistedNodeSnapshot {
                saved_at_unix: 1_700_000_000,
                nodes: vec![PersistedNodeEntry {
                    id: None,
                    addr: fake_peer_addr,
                    bep42_verified: false,
                    bep51_support: PersistedBep51Support::Unknown,
                    last_responded_unix: 1_700_000_000,
                }],
            },
        )
        .expect("seed initial dht_nodes.pb");

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (got_get_peers_tx, got_get_peers_rx) = tokio::sync::oneshot::channel();
        let peer_task = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            let mut entered_tx = Some(entered_tx);
            let mut got_get_peers_tx = Some(got_get_peers_tx);
            while let Ok((len, from)) = fake_peer.recv_from(&mut buf).await {
                let Ok(msg) = decode_krpc(&buf[..len]) else {
                    continue;
                };
                if let KrpcBodyIn::Query(q) = msg.body {
                    let is_followup = matches!(
                        q,
                        KrpcQueryIn::Known(
                            KrpcQueryOut::FindNode { .. } | KrpcQueryOut::SampleInfohashes { .. }
                        )
                    );
                    let matched_get_peers = matches!(
                        q,
                        KrpcQueryIn::Known(KrpcQueryOut::GetPeers { info_hash, .. })
                            if expected_get_peers_hash == Some(info_hash)
                    );
                    let reply = KrpcMessageOut {
                        tx_id: msg.tx_id,
                        external_ip: None,
                        body: KrpcBodyOut::Response(KrpcResponse {
                            id: peer_id,
                            token: None,
                            nodes: Vec::new(),
                            nodes6: Vec::new(),
                            values: Vec::new(),
                            samples: None,
                            interval: None,
                            num: None,
                        }),
                    };
                    let _ = fake_peer.send_to(&encode_krpc(&reply), from).await;
                    if is_followup && let Some(tx) = entered_tx.take() {
                        let _ = tx.send(());
                    }
                    if matched_get_peers && let Some(tx) = got_get_peers_tx.take() {
                        let _ = tx.send(());
                        break;
                    }
                }
            }
        });

        (fake_peer_addr, entered_rx, got_get_peers_rx, peer_task)
    }

    #[tokio::test]
    async fn daemon_harvests_inbound_get_peers_and_queries_routing_table() {
        use bt_protocol::id::{DhtHash, NodeId};
        use bt_protocol::krpc::{KrpcBodyOut, KrpcMessageOut, KrpcQueryOut, TxId, encode_krpc};

        let dir = TempDir::new().expect("tempdir");
        let data_dir = dir.path().join("data");
        let persisted_path = data_dir.join("dht_nodes.pb");

        let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
        let boot_addr = silent_boot.local_addr().expect("boot addr");
        let target_info_hash = DhtHash::new([0xAB; 20]);

        let (_fake_peer_addr, entered_rx, got_get_peers_rx, peer_task) =
            spawn_loopback_dht_peer_and_seed(
                &persisted_path,
                NodeId::new([0x55; 20]),
                Some(target_info_hash),
            )
            .await;

        let dht_port = alloc_free_v4_port();
        let cfg_text = format!(
            "storage {{\n  data_dir: \"{}\"\n}}\ndht {{\n  disable_ipv6: true\n  listen_ipv4: \"127.0.0.1:{}\"\n  disable_default_bootstrap_nodes: true\n  bootstrap_nodes: [\"{}\"]\n  disable_node_persistence: false\n  outbound_per_ip_limit {{ rps: 100.0 burst: 100 }}\n}}\ncrawler {{\n  triage_batch_wait_ms: 10\n}}\napi {{\n  disable_api: true\n}}\n",
            data_dir.display(),
            dht_port,
            boot_addr,
        );
        let cfg = load_from_str(&cfg_text).expect("config").config;

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let daemon = tokio::spawn(run_serve_daemon_with_shutdown(cfg, None, None, async move {
            let _ = shutdown_rx.await;
            "SIGTERM"
        }));

        // Wait until fake_peer is confirmed inside the daemon's RoutingTable.
        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .expect("peer should enter routing table")
            .expect("entered_tx");

        // Send an inbound KRPC get_peers(target_info_hash) from a routable loopback UDP socket.
        let querier = tokio::net::UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("querier socket");
        let daemon_dht_addr: std::net::SocketAddr = format!("127.0.0.1:{dht_port}")
            .parse()
            .expect("valid daemon addr");
        let inbound_gp = KrpcMessageOut {
            tx_id: TxId::new(b"gp").expect("tx"),
            external_ip: None,
            body: KrpcBodyOut::Query(KrpcQueryOut::GetPeers {
                id: NodeId::new([0x77; 20]),
                info_hash: target_info_hash,
                want: None,
            }),
        };
        querier
            .send_to(&encode_krpc(&inbound_gp), daemon_dht_addr)
            .await
            .expect("send inbound get_peers");

        // Daemon must harvest target_info_hash via take_passive_get_peers_rx() -> Crawler ->
        // outbound get_peers(target_info_hash) to fake_peer in its RoutingTable.
        tokio::time::timeout(Duration::from_secs(5), got_get_peers_rx)
            .await
            .expect("daemon should query routing table for passively observed get_peers hash")
            .expect("got_get_peers_tx");

        let _ = shutdown_tx.send(());
        daemon.await.expect("join").expect("clean shutdown");
        peer_task.abort();
        drop(silent_boot);
    }

    #[tokio::test]
    async fn daemon_corrupt_persisted_nodes_fails_open_with_warn_and_shuts_down_cleanly() {
        let dir = TempDir::new().expect("tempdir");
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("mkdir");
        let persisted_path = data_dir.join("dht_nodes.pb");
        std::fs::write(&persisted_path, b"\x08\x80").expect("write corrupt pb");

        let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
        let boot_addr = silent_boot.local_addr().expect("boot addr");
        let cfg = load_from_str(&daemon_cfg_text(
            &data_dir,
            alloc_free_v4_port(),
            boot_addr,
            false,
        ))
        .expect("config")
        .config;

        let capture = LogCaptureWriter::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(capture.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        run_serve_daemon_with_shutdown(cfg, None, None, async { "SIGTERM" })
            .await
            .expect("corrupt dht_nodes.pb must fail open");
        drop(silent_boot);

        let logs = String::from_utf8_lossy(&capture.0.lock().unwrap()).into_owned();
        assert!(logs.contains("WARN"), "expected WARN log, got:\n{logs}");
        assert!(
            logs.contains("failed to load persisted DHT nodes"),
            "expected load warning in logs, got:\n{logs}"
        );
    }

    #[tokio::test]
    async fn daemon_empty_shutdown_preserves_existing_non_empty_persisted_nodes() {
        use bt_protocol::dht_nodes_proto::{
            PersistedBep51Support, PersistedNodeEntry, PersistedNodeSnapshot,
        };

        let dir = TempDir::new().expect("tempdir");
        let data_dir = dir.path().join("data");
        let persisted_path = data_dir.join("dht_nodes.pb");

        save_persisted_nodes(
            &persisted_path,
            &PersistedNodeSnapshot {
                saved_at_unix: 1_700_000_000,
                nodes: vec![PersistedNodeEntry {
                    id: None,
                    addr: "198.51.100.42:6881".parse().unwrap(),
                    bep42_verified: false,
                    bep51_support: PersistedBep51Support::Unknown,
                    last_responded_unix: 1_700_000_000,
                }],
            },
        )
        .expect("write existing cache");
        let before = std::fs::read(&persisted_path).expect("read before");

        let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
        let boot_addr = silent_boot.local_addr().expect("boot addr");
        let cfg = load_from_str(&daemon_cfg_text(
            &data_dir,
            alloc_free_v4_port(),
            boot_addr,
            false,
        ))
        .expect("config")
        .config;

        run_serve_daemon_with_shutdown(cfg, None, None, async { "SIGTERM" })
            .await
            .expect("clean shutdown");
        drop(silent_boot);

        assert_eq!(std::fs::read(&persisted_path).expect("read after"), before);
    }

    #[tokio::test]
    async fn daemon_disable_node_persistence_neither_reads_nor_writes() {
        let dir = TempDir::new().expect("tempdir");
        let data_dir = dir.path().join("data");
        let persisted_path = data_dir.join("dht_nodes.pb");
        let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
        let boot_addr = silent_boot.local_addr().expect("boot addr");

        // 1. No file exists before -> not created on shutdown
        let cfg = load_from_str(&daemon_cfg_text(
            &data_dir,
            alloc_free_v4_port(),
            boot_addr,
            true,
        ))
        .expect("config")
        .config;
        run_serve_daemon_with_shutdown(cfg.clone(), None, None, async { "SIGTERM" })
            .await
            .expect("clean shutdown");
        assert!(!persisted_path.exists());

        // 2. Existing sentinel file is neither loaded nor overwritten
        let sentinel = b"disabled-persistence-sentinel";
        std::fs::write(&persisted_path, sentinel).expect("write sentinel");
        run_serve_daemon_with_shutdown(cfg, None, None, async { "SIGTERM" })
            .await
            .expect("clean shutdown");
        assert_eq!(std::fs::read(&persisted_path).expect("read"), sentinel);
        drop(silent_boot);
    }

    #[tokio::test]
    async fn serve_search_only_leaves_persisted_nodes_untouched() {
        let dir = TempDir::new().expect("tempdir");
        let data_dir = dir.path().join("data");
        let cfg_path = dir.path().join("btindexer.textproto");
        let content = format!(
            "storage {{\n  data_dir: \"{}\"\n}}\napi {{\n  listen_addr: \"127.0.0.1:0\"\n}}\n",
            data_dir.display(),
        );
        std::fs::write(&cfg_path, content).expect("write config");
        let _ = populate_single_torrent(&cfg_path);
        run_cli_with_env(
            Cli {
                config: Some(cfg_path.clone()),
                command: Command::RebuildSearch { resume: false },
            },
            &CliEnv::empty(),
            &mut Vec::new(),
        )
        .await
        .expect("rebuild-search succeeds");

        let persisted_path = data_dir.join("dht_nodes.pb");
        let sentinel = b"search-only-untouched-sentinel";
        std::fs::write(&persisted_path, sentinel).expect("write sentinel");

        let cfg = bt_config::load_from_file(&cfg_path)
            .expect("load config")
            .config;
        let ApiConfigResolved::Enabled { listeners, .. } = &cfg.api else {
            panic!("expected enabled API");
        };
        let bound = ApiServer::bind(listeners).await.expect("bind API");

        run_serve_search_only_with_shutdown(cfg, bound, None, async { "SIGTERM" })
            .await
            .expect("clean search-only shutdown");
        assert_eq!(std::fs::read(&persisted_path).expect("read"), sentinel);
    }

    #[tokio::test]
    async fn serve_logs_effective_host_resources_while_config_dump_stays_silent_on_info() {
        let dir = TempDir::new().expect("tempdir");
        let data_dir = dir.path().join("data");
        let cfg_path = dir.path().join("btindexer.textproto");
        let content = format!(
            "storage {{\n  data_dir: \"{}\"\n}}\napi {{\n  listen_addr: \"127.0.0.1:0\"\n}}\n",
            data_dir.display(),
        );
        std::fs::write(&cfg_path, content).expect("write config");

        let capture = LogCaptureWriter::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .with_writer(capture.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        // 1. config dump must not emit INFO resource logs
        let mut out = Vec::new();
        run_cli_with_env(
            Cli {
                config: Some(cfg_path.clone()),
                command: Command::Config {
                    command: ConfigCommand::Dump,
                },
            },
            &CliEnv::empty(),
            &mut out,
        )
        .await
        .expect("config dump");
        let dump_logs = {
            let mut buf = capture.0.lock().unwrap();
            let s = String::from_utf8_lossy(&buf).into_owned();
            buf.clear();
            s
        };
        assert!(
            !dump_logs.contains("INFO"),
            "config dump must stay silent on INFO, got:\n{dump_logs}"
        );
        assert!(
            !dump_logs.contains("effective_ram_mb"),
            "config dump must not log resource summary, got:\n{dump_logs}"
        );

        // 2. run_serve logs resolved configuration + effective host hardware resources
        let outcome = bt_config::load_from_file(&cfg_path).expect("load config");
        let err = run_serve(
            outcome.config,
            &outcome.host,
            &ConfigSource::Explicit(cfg_path),
            true,
            None,
        )
        .await
        .expect_err("missing metadata.db should fail fast after logging resources");
        assert_eq!(err.exit_code_u8(), 1);

        let serve_logs = String::from_utf8_lossy(&capture.0.lock().unwrap()).into_owned();
        assert!(
            serve_logs.contains("INFO"),
            "expected INFO log from run_serve, got:\n{serve_logs}"
        );
        for field in [
            "resolved configuration",
            "effective_ram_mb=",
            "effective_cpus=",
            "metadata_storage=",
            "derived_storage=",
            "search_index_storage=",
        ] {
            assert!(
                serve_logs.contains(field),
                "expected {field} in serve logs, got:\n{serve_logs}"
            );
        }
    }

    #[tokio::test]
    async fn read_only_search_only_services_and_cancellation() {
        let dir = TempDir::new().expect("tempdir");
        let cfg_path = write_test_config(&dir, false);
        let v1 = populate_single_torrent(&cfg_path);
        let cfg = bt_config::load_from_file(&cfg_path)
            .expect("load config")
            .config;

        let ro_store = Arc::new(
            ReadOnlyLookupStore::open_existing(&cfg.storage).expect("open ReadOnlyLookupStore"),
        );
        let ro_health = ReadOnlyHealthService {
            store: Arc::clone(&ro_store),
        };
        ro_health.check().await.expect("ro health ok");
        let ro_stats = ReadOnlyDerivedStatsService {
            store: Arc::clone(&ro_store),
            search_reader: None,
        };
        let snap = ro_stats.snapshot().await.expect("ro stats ok");
        assert_eq!(snap.mode, ServerMode::SearchOnly);
        assert_eq!(snap.store.last_indexed_id, Some(1));
        assert!(!snap.store.derived_locked);
        assert!(snap.search_index.is_none());
        assert!(
            ReadOnlyStatsLookup(Arc::clone(&ro_store))
                .get_live_stats(TorrentId::try_from_u64(1).expect("id"), 1_700_000_005)
                .expect("stats lookup")
                .is_some()
        );

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let ro_lookup = ReadOnlyDerivedLookupService {
            store: Arc::clone(&ro_store),
            shutdown_rx,
        };
        let found = ro_lookup
            .lookup(LookupHash::V1(v1))
            .await
            .expect("lookup ok")
            .expect("torrent present");
        assert_eq!(found.torrent.name, "Ubuntu 24.04");
        let _ = shutdown_tx.send(true);
        assert!(matches!(
            ro_lookup.lookup(LookupHash::V1(v1)).await,
            Err(LookupError::Cancelled)
        ));
        drop(ro_lookup);
        drop(ro_stats);
        drop(ro_health);
        drop(ro_store);

        // ReadOnlyHealthService fails closed if metadata.db disappears.
        let missing_ro_dir = TempDir::new().expect("missing ro dir");
        let missing_ro_cfg_path = write_test_config(&missing_ro_dir, true);
        let _ = populate_single_torrent(&missing_ro_cfg_path);
        let missing_ro_cfg = bt_config::load_from_file(&missing_ro_cfg_path)
            .expect("load missing ro")
            .config;
        let broken_ro_store = Arc::new(
            ReadOnlyLookupStore::open_existing(&missing_ro_cfg.storage).expect("open broken ro"),
        );
        let broken_ro_health = ReadOnlyHealthService {
            store: broken_ro_store,
        };
        std::fs::remove_file(&missing_ro_cfg.storage.metadata_db_path).expect("remove ro db");
        assert!(broken_ro_health.check().await.is_err());
    }

    #[tokio::test]
    async fn health_services_and_daemon_backfill_lifecycle_and_cancellation() {
        let dir = TempDir::new().expect("tempdir");
        let cfg_path = write_test_config(&dir, false);
        let _ = populate_single_torrent(&cfg_path);
        let cfg = bt_config::load_from_file(&cfg_path)
            .expect("load config")
            .config;
        let db_path = cfg.storage.metadata_db_path.clone();

        // 2. LiveHealthService succeeds on live TorrentStore and fails closed if DB disappears.
        let (store, _) = TorrentStore::open(&cfg.storage).expect("open store");
        let store = Arc::new(store);
        let live_health = LiveHealthService {
            store: Arc::clone(&store),
        };
        live_health.check().await.expect("live health ok");

        // 3. spawn_torrent_count_backfill handles both Cancelled and AlreadyPopulated cleanly.
        let pre_cancelled = BackfillCancellation::new();
        pre_cancelled.cancel();
        spawn_torrent_count_backfill(Arc::clone(&store), pre_cancelled)
            .await
            .expect("cancelled backfill join");

        spawn_torrent_count_backfill(Arc::clone(&store), BackfillCancellation::new())
            .await
            .expect("populated backfill join");

        // Drop store and verify LiveHealthService fails closed when DB file is removed.
        let broken_dir = TempDir::new().expect("broken dir");
        let broken_cfg_path = write_test_config(&broken_dir, true);
        let broken_cfg = bt_config::load_from_file(&broken_cfg_path)
            .expect("load broken")
            .config;
        let (broken_store, _) = TorrentStore::open(&broken_cfg.storage).expect("open broken");
        let broken_live = LiveHealthService {
            store: Arc::new(broken_store),
        };
        std::fs::remove_file(&broken_cfg.storage.metadata_db_path).expect("remove db");
        assert!(broken_live.check().await.is_err());
        drop(broken_live);
        drop(live_health);
        drop(store);

        // 4. Full daemon run with populated v2 store executes backfill and shuts down cleanly.
        let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
        let boot_addr = silent_boot.local_addr().expect("boot addr");
        let daemon_cfg = load_from_str(&daemon_cfg_text(
            &dir.path().join("data"),
            alloc_free_v4_port(),
            boot_addr,
            true,
        ))
        .expect("config")
        .config;

        run_serve_daemon_with_shutdown(daemon_cfg.clone(), None, None, async { "SIGTERM" })
            .await
            .expect("clean daemon shutdown");
        drop(silent_boot);

        let reader = SqliteMetadataReader::open_readonly(&db_path).expect("final reader");
        assert_eq!(reader.schema_version(), 2);
        let final_stats = reader.stats().expect("final stats");
        assert_eq!(final_stats.max_id, 1);
        assert_eq!(final_stats.torrent_count, 1);

        // Daemon initialized search_index/ with valid commit payload and released its lock cleanly.
        let SearchConfigResolved::Enabled(ref search_cfg) = daemon_cfg.search else {
            panic!("expected enabled search config");
        };
        let _idx_reader = SearchIndexReader::open_existing(
            &daemon_cfg.storage.search_index_dir,
            search_cfg,
            final_stats.max_id,
        )
        .expect("daemon initialized valid search index");
        // Re-acquiring writer succeeds immediately (lock was released on shutdown).
        SearchIndexWriter::open_or_create(
            &daemon_cfg.storage.search_index_dir,
            search_cfg,
            final_stats.max_id,
        )
        .expect("search index writer lock released after daemon shutdown");
    }

    fn write_data_dir_cfg(path: &Path, data_dir: &Path) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("mkdir");
        }
        std::fs::write(
            path,
            format!("storage {{ data_dir: \"{}\" }}\n", data_dir.display()),
        )
        .expect("write config");
    }

    async fn dump_data_dir_with_env(
        explicit: Option<PathBuf>,
        env: CliEnv,
    ) -> Result<PathBuf, AppError> {
        let mut out = Vec::new();
        run_cli_with_env(
            Cli {
                config: explicit,
                command: Command::Config {
                    command: ConfigCommand::Dump,
                },
            },
            &env,
            &mut out,
        )
        .await?;
        let text = String::from_utf8(out).expect("utf8");
        Ok(load_from_str(&text)
            .expect("reparse")
            .config
            .storage
            .data_dir)
    }

    #[tokio::test]
    async fn cli_env_config_discovery_precedence() {
        let dir = tempfile::Builder::new()
            .prefix("btindexer cli env ")
            .tempdir()
            .expect("tempdir");

        let explicit_cfg = dir.path().join("explicit.textproto");
        let explicit_data = dir.path().join("explicit_data");
        write_data_dir_cfg(&explicit_cfg, &explicit_data);

        let env_cfg = dir.path().join("env.textproto");
        let env_data = dir.path().join("env_data");
        write_data_dir_cfg(&env_cfg, &env_data);

        let xdg_root = dir.path().join("xdg");
        let xdg_cfg = xdg_root.join("btindexer").join("btindexer.textproto");
        let xdg_data = dir.path().join("xdg_data");
        write_data_dir_cfg(&xdg_cfg, &xdg_data);

        let home_root = dir.path().join("home");
        let home_cfg = home_root
            .join(".config")
            .join("btindexer")
            .join("btindexer.textproto");
        let home_data = dir.path().join("home_data");
        write_data_dir_cfg(&home_cfg, &home_data);

        let sys_cfg = dir.path().join("etc").join("btindexer.textproto");
        let sys_data = dir.path().join("sys_data");
        write_data_dir_cfg(&sys_cfg, &sys_data);

        // 1. Explicit --config wins over BTINDEXER_CONFIG, XDG_CONFIG_HOME, HOME, and system path.
        let full_env = CliEnv {
            btindexer_config: Some(env_cfg.as_os_str().to_os_string()),
            xdg_config_home: Some(xdg_root.as_os_str().to_os_string()),
            home: Some(home_root.as_os_str().to_os_string()),
            xdg_runtime_dir: None,
            system_config_path: Some(sys_cfg.clone()),
        };
        assert_eq!(
            dump_data_dir_with_env(Some(explicit_cfg), full_env.clone())
                .await
                .expect("explicit"),
            explicit_data
        );

        // 2. BTINDEXER_CONFIG wins over XDG_CONFIG_HOME, HOME, and system path.
        assert_eq!(
            dump_data_dir_with_env(None, full_env).await.expect("env"),
            env_data
        );

        // 3. Empty BTINDEXER_CONFIG is ignored -> XDG_CONFIG_HOME wins over HOME and system path.
        assert_eq!(
            dump_data_dir_with_env(
                None,
                CliEnv {
                    btindexer_config: Some(OsString::new()),
                    xdg_config_home: Some(xdg_root.as_os_str().to_os_string()),
                    home: Some(home_root.as_os_str().to_os_string()),
                    xdg_runtime_dir: None,
                    system_config_path: Some(sys_cfg.clone()),
                }
            )
            .await
            .expect("xdg"),
            xdg_data
        );

        // 4. Relative or unset XDG_CONFIG_HOME falls back to HOME.
        assert_eq!(
            dump_data_dir_with_env(
                None,
                CliEnv {
                    btindexer_config: None,
                    xdg_config_home: Some(OsString::from("relative/xdg")),
                    home: Some(home_root.as_os_str().to_os_string()),
                    xdg_runtime_dir: None,
                    system_config_path: Some(sys_cfg.clone()),
                }
            )
            .await
            .expect("home fallback"),
            home_data
        );

        // 5. Absent user config falls back to system_config_path.
        assert_eq!(
            dump_data_dir_with_env(
                None,
                CliEnv {
                    btindexer_config: None,
                    xdg_config_home: Some(dir.path().join("absent_xdg").into_os_string()),
                    home: None,
                    xdg_runtime_dir: None,
                    system_config_path: Some(sys_cfg),
                }
            )
            .await
            .expect("system fallback"),
            sys_data
        );
    }

    #[tokio::test]
    async fn cli_env_builtin_defaults_and_fail_fast_errors() {
        let dir = tempfile::Builder::new()
            .prefix("btindexer cli env err ")
            .tempdir()
            .expect("tempdir");

        let xdg_root = dir.path().join("xdg");
        let xdg_cfg = xdg_root.join("btindexer").join("btindexer.textproto");
        write_data_dir_cfg(&xdg_cfg, &dir.path().join("xdg_data"));

        // 1. Empty env falls back to built-in defaults.
        assert_eq!(
            dump_data_dir_with_env(None, CliEnv::empty())
                .await
                .expect("builtin defaults"),
            PathBuf::from(bt_config::DEFAULT_DATA_DIR)
        );

        // 2. Missing BTINDEXER_CONFIG fails fast (exit 2) even when XDG config exists.
        let err = dump_data_dir_with_env(
            None,
            CliEnv {
                btindexer_config: Some(dir.path().join("missing.textproto").into_os_string()),
                xdg_config_home: Some(xdg_root.as_os_str().to_os_string()),
                home: None,
                xdg_runtime_dir: None,
                system_config_path: None,
            },
        )
        .await
        .expect_err("missing BTINDEXER_CONFIG must fail");
        assert_eq!(err.exit_code_u8(), 2);

        // 3. CliEnv::from_process sets system_config_path to SYSTEM_CONFIG_PATH.
        assert_eq!(
            CliEnv::from_process().system_config_path,
            Some(PathBuf::from(bt_config::SYSTEM_CONFIG_PATH))
        );
    }

    #[test]
    fn resolve_uds_socket_path_priority_matrix_and_validation() {
        use bt_config::{UnixSocketConfig, UnixSocketMode, UnixSocketPath};

        let unix_only = ApiConfigResolved::Enabled {
            listeners: ApiListeners::UnixOnly(UnixSocketConfig {
                path: UnixSocketPath::parse("/run/bt/cfg.sock").expect("uds"),
                mode: UnixSocketMode::DEFAULT,
            }),
            scan_chunk_size: DEFAULT_SCAN_CHUNK_SIZE,
            max_concurrent_searches: DEFAULT_MAX_CONCURRENT_SEARCHES,
            web_ui_dir: None,
        };
        let both = ApiConfigResolved::Enabled {
            listeners: ApiListeners::Both {
                tcp: "127.0.0.1:8080".parse().expect("tcp"),
                unix: UnixSocketConfig {
                    path: UnixSocketPath::parse("/run/bt/both.sock").expect("uds"),
                    mode: UnixSocketMode::DEFAULT,
                },
            },
            scan_chunk_size: DEFAULT_SCAN_CHUNK_SIZE,
            max_concurrent_searches: DEFAULT_MAX_CONCURRENT_SEARCHES,
            web_ui_dir: None,
        };
        let tcp_only = ApiConfigResolved::Enabled {
            listeners: ApiListeners::TcpOnly("127.0.0.1:8080".parse().expect("tcp")),
            scan_chunk_size: DEFAULT_SCAN_CHUNK_SIZE,
            max_concurrent_searches: DEFAULT_MAX_CONCURRENT_SEARCHES,
            web_ui_dir: None,
        };

        // 1. Explicit --socket wins over UnixOnly/Both and XDG_RUNTIME_DIR.
        assert_eq!(
            resolve_uds_socket_path(
                Some(Path::new("/tmp/explicit.sock")),
                &unix_only,
                Some(OsStr::new("/run/user/1000")),
            )
            .expect("explicit"),
            PathBuf::from("/tmp/explicit.sock")
        );

        // 2. Empty or NUL-containing --socket rejected with AppError::Usage (exit 2).
        for bad in [Path::new(""), Path::new("/tmp/bad\0.sock")] {
            let err =
                resolve_uds_socket_path(Some(bad), &unix_only, None).expect_err("invalid --socket");
            assert!(matches!(err, AppError::Usage(_)));
            assert_eq!(err.exit_code_u8(), 2);
        }

        // 3. Config UnixOnly and Both win over XDG_RUNTIME_DIR.
        assert_eq!(
            resolve_uds_socket_path(None, &unix_only, Some(OsStr::new("/run/user/1000")))
                .expect("unix_only"),
            PathBuf::from("/run/bt/cfg.sock")
        );
        assert_eq!(
            resolve_uds_socket_path(None, &both, Some(OsStr::new("/run/user/1000"))).expect("both"),
            PathBuf::from("/run/bt/both.sock")
        );

        // 4. TcpOnly / Disabled fall back to absolute XDG_RUNTIME_DIR/btindexer/api.sock.
        for no_uds_api in [&tcp_only, &ApiConfigResolved::Disabled] {
            assert_eq!(
                resolve_uds_socket_path(None, no_uds_api, Some(OsStr::new("/run/user/1000")))
                    .expect("xdg_runtime_dir"),
                PathBuf::from("/run/user/1000/btindexer/api.sock")
            );
            for bad_xdg in [None, Some(OsStr::new("")), Some(OsStr::new("relative/run"))] {
                let err = resolve_uds_socket_path(None, no_uds_api, bad_xdg)
                    .expect_err("no uds path available");
                assert!(matches!(err, AppError::Usage(_)));
                assert_eq!(err.exit_code_u8(), 2);
            }
        }
    }

    #[tokio::test]
    async fn online_validation_before_io_rejects_bad_query_and_hash_without_socket() {
        let dir = TempDir::new().expect("tempdir");
        let cfg_path = write_test_config(&dir, true);

        let bad_search = Cli {
            config: Some(cfg_path.clone()),
            command: Command::Search {
                query: "\"unclosed".to_owned(),
                include_files: false,
                limit: None,
                format: SearchFormat::Text,
                mode: SearchModeArg::Stream,
                offline: false,
                socket: None,
            },
        };
        let err = run_cli_with_env(bad_search, &CliEnv::empty(), &mut Vec::new())
            .await
            .expect_err("bad query must fail before UDS resolution");
        assert!(matches!(err, AppError::InvalidQuery(_)));
        assert_eq!(err.exit_code_u8(), 2);

        let bad_hash = Cli {
            config: Some(cfg_path),
            command: Command::Lookup {
                hash: "not_hex".to_owned(),
                format: OutputFormat::Json,
                offline: false,
                socket: None,
            },
        };
        let err = run_cli_with_env(bad_hash, &CliEnv::empty(), &mut Vec::new())
            .await
            .expect_err("bad hash must fail before UDS resolution");
        assert!(matches!(err, AppError::ParseHash(_)));
        assert_eq!(err.exit_code_u8(), 2);
    }

    #[cfg(unix)]
    async fn run_with_empty_env(cfg_path: &Path, command: Command) -> Vec<u8> {
        let mut out = Vec::new();
        run_cli_with_env(
            Cli {
                config: Some(cfg_path.to_path_buf()),
                command,
            },
            &CliEnv::empty(),
            &mut out,
        )
        .await
        .expect("run_cli_with_env succeeds");
        out
    }

    #[cfg(unix)]
    fn online_query_commands(hash: &str, text: bool) -> [Command; 3] {
        let search_fmt = if text {
            SearchFormat::Text
        } else {
            SearchFormat::Ndjson
        };
        let out_fmt = if text {
            OutputFormat::Text
        } else {
            OutputFormat::Json
        };
        [
            Command::Search {
                query: "ubuntu".to_owned(),
                include_files: false,
                limit: None,
                format: search_fmt,
                mode: SearchModeArg::Stream,
                offline: false,
                socket: None,
            },
            Command::Stats {
                format: out_fmt,
                offline: false,
                socket: None,
            },
            Command::Lookup {
                hash: hash.to_owned(),
                format: out_fmt,
                offline: false,
                socket: None,
            },
        ]
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn online_search_stats_lookup_and_broken_pipe_against_live_api_server() {
        let dir = TempDir::new().expect("tempdir");
        let uds_dir = tempfile::Builder::new()
            .prefix("btapp_")
            .tempdir_in("/tmp")
            .expect("short /tmp dir");
        let sock_path = uds_dir.path().join("api.sock");
        let cfg_path = dir.path().join("btindexer.textproto");
        std::fs::write(
            &cfg_path,
            format!(
                "storage {{\n  data_dir: \"{}\"\n}}\napi {{\n  listen_unix: \"{}\"\n}}\n",
                dir.path().join("data").display(),
                sock_path.display()
            ),
        )
        .expect("write cfg");
        let v1 = populate_single_torrent(&cfg_path);
        let mut rebuild_out = Vec::new();
        run_cli_with_env(
            Cli {
                config: Some(cfg_path.clone()),
                command: Command::RebuildSearch { resume: false },
            },
            &CliEnv::empty(),
            &mut rebuild_out,
        )
        .await
        .expect("rebuild-search succeeds");
        let rebuild_str = String::from_utf8(rebuild_out).expect("utf8");
        assert!(rebuild_str.contains("scanned_rows: 1"));
        assert!(rebuild_str.contains("last_indexed_id: 1"));

        let cfg = bt_config::load_from_file(&cfg_path)
            .expect("load cfg")
            .config;
        let ApiConfigResolved::Enabled { listeners, .. } = &cfg.api else {
            panic!("expected enabled api");
        };
        let bound = ApiServer::bind(listeners).await.expect("bind");
        let (server_stop_tx, server_stop_rx) = tokio::sync::oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            run_serve_search_only_with_shutdown(cfg, bound, None, async move {
                let _ = server_stop_rx.await;
                "SIGTERM"
            })
            .await
        });

        let [search_cmd, stats_cmd, lookup_cmd] = online_query_commands(&v1.to_string(), false);
        let hit: TorrentDto =
            serde_json::from_slice(&run_with_empty_env(&cfg_path, search_cmd).await)
                .expect("search json");
        assert_eq!(hit.name, "Ubuntu 24.04");

        let stats_dto: StatsDto =
            serde_json::from_slice(&run_with_empty_env(&cfg_path, stats_cmd).await)
                .expect("stats json");
        assert_eq!(stats_dto.store.torrent_count, 1);
        let si = stats_dto
            .search_index
            .expect("search_only should report read-only search_index stats");
        assert_eq!(si.last_indexed_id, 1);
        assert_eq!(si.lag_rows, 0);
        assert_eq!(si.docs, 1);
        assert!(si.commits_total.is_none());

        let looked: TorrentDto =
            serde_json::from_slice(&run_with_empty_env(&cfg_path, lookup_cmd).await)
                .expect("lookup json");
        assert_eq!(looked.name, "Ubuntu 24.04");

        for cmd in online_query_commands(&v1.to_string(), true) {
            let err = run_cli_with_env(
                Cli {
                    config: Some(cfg_path.clone()),
                    command: cmd,
                },
                &CliEnv::empty(),
                &mut BrokenPipeWriter,
            )
            .await
            .expect_err("broken pipe expected");
            assert!(matches!(err, AppError::BrokenPipe));
            assert_eq!(err.exit_code_u8(), 0);
        }

        let _ = server_stop_tx.send(());
        server_task
            .await
            .expect("join")
            .expect("clean server shutdown");
    }

    async fn run_offline_search_text(
        cfg_path: &Path,
        query: &str,
        mode: SearchModeArg,
    ) -> Result<String, AppError> {
        let mut out = Vec::new();
        run_cli_with_env(
            Cli {
                config: Some(cfg_path.to_path_buf()),
                command: Command::Search {
                    query: query.to_owned(),
                    include_files: false,
                    limit: None,
                    format: SearchFormat::Ndjson,
                    mode,
                    offline: true,
                    socket: None,
                },
            },
            &CliEnv::empty(),
            &mut out,
        )
        .await?;
        Ok(String::from_utf8(out).expect("utf8"))
    }

    async fn run_offline_stats_dto(cfg_path: &Path) -> StatsDto {
        let mut out = Vec::new();
        run_cli_with_env(
            Cli {
                config: Some(cfg_path.to_path_buf()),
                command: Command::Stats {
                    format: OutputFormat::Json,
                    offline: true,
                    socket: None,
                },
            },
            &CliEnv::empty(),
            &mut out,
        )
        .await
        .expect("offline stats succeeds");
        serde_json::from_slice(&out).expect("stats json")
    }

    #[tokio::test]
    async fn offline_search_and_rebuild_when_search_index_disabled() {
        let dir = TempDir::new().expect("tempdir");
        let data_dir = dir.path().join("data");
        let disabled_cfg = dir.path().join("disabled.textproto");
        std::fs::write(
            &disabled_cfg,
            format!(
                "storage {{\n  data_dir: \"{}\"\n}}\napi {{\n  disable_api: true\n}}\nsearch {{\n  disable_search_index: true\n}}\n",
                data_dir.display(),
            ),
        )
        .expect("write disabled cfg");
        let _v1 = populate_single_torrent(&disabled_cfg);

        let rebuild_err = run_cli_with_env(
            Cli {
                config: Some(disabled_cfg.clone()),
                command: Command::RebuildSearch { resume: false },
            },
            &CliEnv::empty(),
            &mut Vec::new(),
        )
        .await
        .expect_err("rebuild-search when disabled must return Usage (exit 2)");
        assert!(matches!(rebuild_err, AppError::Usage(_)));
        assert_eq!(rebuild_err.exit_code_u8(), 2);

        for mode in [SearchModeArg::Stream, SearchModeArg::Ranked] {
            let err = run_offline_search_text(&disabled_cfg, "ubuntu", mode)
                .await
                .expect_err("indexed search when disabled must fail fast");
            assert!(matches!(
                err,
                AppError::Search(SearchError::SearchIndexDisabled)
            ));
            assert_eq!(err.exit_code_u8(), 1);
        }

        let linear_out = run_offline_search_text(&disabled_cfg, "ubuntu", SearchModeArg::Linear)
            .await
            .expect("linear search works even with disabled search index");
        assert!(linear_out.contains("Ubuntu 24.04"));
        assert!(
            run_offline_stats_dto(&disabled_cfg)
                .await
                .search_index
                .is_none()
        );
    }

    #[tokio::test]
    async fn offline_search_missing_index_fails_while_stats_fails_open() {
        let dir = TempDir::new().expect("tempdir");
        let enabled_cfg = write_test_config(&dir, true);
        let _v1 = populate_single_torrent(&enabled_cfg);

        let capture = LogCaptureWriter::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(capture.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let missing_err = run_offline_search_text(&enabled_cfg, "ubuntu", SearchModeArg::Stream)
            .await
            .expect_err("missing search_index/ must fail offline stream");
        assert!(matches!(
            missing_err,
            AppError::Search(SearchError::IndexMissing(_))
        ));

        let stats_before = run_offline_stats_dto(&enabled_cfg).await;
        assert!(stats_before.search_index.is_none());

        // Calling collect_readonly_stats directly on this thread confirms WARN log capture.
        let resolved_cfg = bt_config::load_from_file(&enabled_cfg)
            .expect("load cfg")
            .config;
        let direct_stats = collect_readonly_stats(&resolved_cfg.storage, &resolved_cfg.search)
            .expect("collect_readonly_stats fails open");
        assert!(direct_stats.search_index.is_none());
        assert!(
            String::from_utf8_lossy(&capture.0.lock().unwrap())
                .contains("failed to inspect search index during offline stats")
        );
    }

    #[tokio::test]
    async fn offline_search_modes_concurrent_reader_and_rebuild_resume() {
        use bt_protocol::infohash::InfoHashV2;

        let dir = TempDir::new().expect("tempdir");
        let enabled_cfg = write_test_config(&dir, true);
        let _v1 = populate_single_torrent(&enabled_cfg);

        run_cli_with_env(
            Cli {
                config: Some(enabled_cfg.clone()),
                command: Command::RebuildSearch { resume: false },
            },
            &CliEnv::empty(),
            &mut Vec::new(),
        )
        .await
        .expect("rebuild-search succeeds");

        let unindexable_err = run_offline_search_text(&enabled_cfg, "---", SearchModeArg::Stream)
            .await
            .expect_err("unindexable query must return exit 2 offline");
        assert_eq!(unindexable_err.exit_code_u8(), 2);

        let resolved = bt_config::load_from_file(&enabled_cfg)
            .expect("load cfg")
            .config;
        let (store, _) = TorrentStore::open(&resolved.storage).expect("open store");
        let v2: InfoHashV2 = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
            .parse()
            .expect("v2");
        let rec2 = NewTorrentRecord::new(
            InfoHash::V2(v2),
            "Debian Bookworm Live".to_owned(),
            20_000,
            StoredFilesLayout::SingleFile,
            false,
            None,
            1_700_000_010,
            2,
        )
        .expect("record 2");
        store.persist_batch(&[rec2]).expect("persist 2");
        store.sync().expect("sync 2");
        drop(store);

        let SearchConfigResolved::Enabled(ref search_cfg) = resolved.search else {
            panic!("expected enabled search config");
        };
        let held_writer =
            SearchIndexWriter::open_or_create(&resolved.storage.search_index_dir, search_cfg, 2)
                .expect("open writer");

        let concurrent_out = run_offline_search_text(&enabled_cfg, "ubuntu", SearchModeArg::Ranked)
            .await
            .expect("offline ranked search succeeds while writer holds lock");
        assert!(concurrent_out.contains("Ubuntu 24.04"));

        let locked_rebuild = run_cli_with_env(
            Cli {
                config: Some(enabled_cfg.clone()),
                command: Command::RebuildSearch { resume: false },
            },
            &CliEnv::empty(),
            &mut Vec::new(),
        )
        .await
        .expect_err("rebuild-search while locked must fail fast");
        assert!(matches!(
            locked_rebuild,
            AppError::Search(SearchError::IndexLocked(_))
        ));
        drop(held_writer);

        let mut resume_out = Vec::new();
        run_cli_with_env(
            Cli {
                config: Some(enabled_cfg.clone()),
                command: Command::RebuildSearch { resume: true },
            },
            &CliEnv::empty(),
            &mut resume_out,
        )
        .await
        .expect("rebuild-search --resume succeeds");
        let resume_text = String::from_utf8(resume_out).expect("utf8");
        assert!(resume_text.contains("scanned_rows: 1\n"));
        assert!(resume_text.contains("last_indexed_id: 2\n"));

        let si = run_offline_stats_dto(&enabled_cfg)
            .await
            .search_index
            .expect("search_index present");
        assert_eq!(si.last_indexed_id, 2);
        assert_eq!(si.lag_rows, 0);
        assert_eq!(si.docs, 2);
        assert!(si.commits_total.is_none());
    }

    async fn tcp_http_get(addr: std::net::SocketAddr, path: &str) -> io::Result<String> {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let mut stream = tokio::net::TcpStream::connect(addr).await?;
        let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).await?;
        let mut raw = String::new();
        stream.read_to_string(&mut raw).await?;
        Ok(raw)
    }

    #[tokio::test]
    async fn daemon_with_disabled_api_fails_fast_when_search_index_locked_and_indexes_with_api() {
        let dir = TempDir::new().expect("tempdir");
        let data_dir = dir.path().join("data");
        let cfg_path = dir.path().join("btindexer.textproto");

        let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
        let boot_addr = silent_boot.local_addr().expect("boot addr");
        std::fs::write(
            &cfg_path,
            format!(
                "storage {{\n  data_dir: \"{}\"\n}}\ndht {{\n  disable_ipv6: true\n  listen_ipv4: \"127.0.0.1:{}\"\n  disable_default_bootstrap_nodes: true\n  bootstrap_nodes: [\"{}\"]\n  disable_node_persistence: true\n}}\nsearch {{\n  commit_interval_secs: 1\n}}\napi {{\n  listen_addr: \"127.0.0.1:0\"\n}}\n",
                data_dir.display(),
                alloc_free_v4_port(),
                boot_addr,
            ),
        )
        .expect("write cfg");
        let _ = populate_single_torrent(&cfg_path);

        let cfg = bt_config::load_from_file(&cfg_path)
            .expect("load cfg")
            .config;
        let SearchConfigResolved::Enabled(ref search_cfg) = cfg.search else {
            panic!("expected enabled search");
        };

        // 1. Even with api.disable_api == true, daemon open_or_create fails fast on locked search index
        //    BEFORE binding DHT sockets.
        let held_lock =
            SearchIndexWriter::open_or_create(&cfg.storage.search_index_dir, search_cfg, 1)
                .expect("acquire search lock");
        let mut no_api_cfg = cfg.clone();
        no_api_cfg.api = ApiConfigResolved::Disabled;
        let lock_err = run_serve_daemon_with_shutdown(no_api_cfg, None, None, async { "SIGTERM" })
            .await
            .expect_err("daemon must fail fast on locked search index even when API is disabled");
        assert!(matches!(
            lock_err,
            AppError::Search(SearchError::IndexLocked(_))
        ));
        drop(held_lock);

        // 2. Live daemon with API catches up pre-existing SQLite row, serves /v1/stats and WebUI /,
        //    and releases search index writer lock cleanly on shutdown.
        let web_ui_dir = dir.path().join("webui");
        std::fs::create_dir_all(&web_ui_dir).expect("mkdir webui");
        std::fs::write(web_ui_dir.join("index.html"), "<!doctype html><h1>daemon UI</h1>")
            .expect("write index.html");
        let protected = bt_config::collect_protected_runtime_paths(&cfg.storage, &cfg.dht, &cfg.api);
        let verified_ui = VerifiedWebUiDir::open_existing(&web_ui_dir, &protected, dir.path())
            .expect("verify daemon webui");

        let ApiConfigResolved::Enabled { ref listeners, .. } = cfg.api else {
            panic!("expected enabled API");
        };
        let bound = ApiServer::bind(listeners).await.expect("bind TCP");
        let tcp_addr = bound.tcp_addr().expect("tcp addr");
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let daemon_handle = tokio::spawn(run_serve_daemon_with_shutdown(
            cfg.clone(),
            Some(bound),
            Some(verified_ui),
            async move {
                let _ = stop_rx.await;
                "SIGTERM"
            },
        ));

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(raw) = tcp_http_get(tcp_addr, "/v1/stats").await
                && let Some((_, body)) = raw.split_once("\r\n\r\n")
                && let Ok(dto) = serde_json::from_str::<StatsDto>(body)
                && let Some(si) = dto.search_index
                && si.last_indexed_id == 1
                && si.lag_rows == 0
                && si.docs == 1
                && si.commits_total.is_some_and(|c| c >= 1)
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for daemon SearchIndexerTask to index row 1"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Confirm daemon-mode HTTP server also serves the verified static WebUI on GET /.
        let raw = tcp_http_get(tcp_addr, "/").await.expect("GET /");
        assert!(raw.starts_with("HTTP/1.1 200 OK"), "unexpected GET /:\n{raw}");
        assert!(raw.contains("<h1>daemon UI</h1>"), "missing body:\n{raw}");

        let _ = stop_tx.send(());
        daemon_handle
            .await
            .expect("join daemon")
            .expect("clean daemon shutdown");
        drop(silent_boot);
    }

    #[test]
    fn resolve_web_ui_dir_enforces_precedence_api_enabled_validation_and_overlap() {
        let base = load_from_str(
            "storage {\n  data_dir: \"/srv/bt/data\"\n}\napi {\n  listen_unix: \"/run/bt/api.sock\"\n  web_ui_dir: \"/srv/bt/from-cfg\"\n}\n",
        )
        .expect("load base")
        .config;

        // 1. None CLI falls back to config api.web_ui_dir.
        assert_eq!(
            resolve_web_ui_dir(None, &base)
                .expect("config fallback")
                .as_ref()
                .map(WebUiDir::as_path),
            Some(Path::new("/srv/bt/from-cfg"))
        );

        // 2. CLI overrides valid config web_ui_dir.
        assert_eq!(
            resolve_web_ui_dir(Some(Path::new("/srv/bt/from-cli")), &base)
                .expect("cli override")
                .as_ref()
                .map(WebUiDir::as_path),
            Some(Path::new("/srv/bt/from-cli"))
        );

        // 3. CLI overrides broken/missing config web_ui_dir without touching disk.
        let broken_cfg = load_from_str(
            "storage {\n  data_dir: \"/srv/bt/data\"\n}\napi {\n  web_ui_dir: \"/definitely/missing/dir\"\n}\n",
        )
        .expect("load broken")
        .config;
        assert_eq!(
            resolve_web_ui_dir(Some(Path::new("/srv/bt/cli-wins")), &broken_cfg)
                .expect("cli overrides broken config")
                .as_ref()
                .map(WebUiDir::as_path),
            Some(Path::new("/srv/bt/cli-wins"))
        );

        // 4. Empty, whitespace-only, or NUL CLI -> AppError::Usage (exit 2).
        for bad in ["", "   ", "/tmp/bad\0ui"] {
            let err = resolve_web_ui_dir(Some(Path::new(bad)), &base)
                .expect_err("malformed CLI path must fail");
            assert!(matches!(err, AppError::Usage(_)));
            assert_eq!(err.exit_code_u8(), 2);
        }

        // 5. CLI overlapping storage.data_dir or api.listen_unix -> AppError::Usage (exit 2).
        for overlap in ["/srv/bt/data", "/srv/bt/data/ui", "/run/bt/api.sock", "/run/bt"] {
            let err = resolve_web_ui_dir(Some(Path::new(overlap)), &base)
                .expect_err("overlapping CLI path must fail");
            assert!(matches!(err, AppError::Usage(_)), "overlap={overlap}");
            assert_eq!(err.exit_code_u8(), 2, "overlap={overlap}");
        }

        // 6. api.disable_api: true + CLI override -> AppError::Usage (exit 2); None -> Ok(None).
        let disabled_cfg = load_from_str("api {\n  disable_api: true\n}\n")
            .expect("load disabled")
            .config;
        assert_eq!(resolve_web_ui_dir(None, &disabled_cfg).expect("none"), None);
        let err = resolve_web_ui_dir(Some(Path::new("/srv/bt/ui")), &disabled_cfg)
            .expect_err("cli with disabled api must fail");
        assert!(matches!(err, AppError::Usage(_)));
        assert_eq!(err.exit_code_u8(), 2);
    }

    #[tokio::test]
    async fn live_and_read_only_lookup_services_support_lookup_by_id_and_cancellation() {
        use std::num::NonZeroU64;

        use bt_protocol::metainfo::TorrentFile;
        use bt_store::TriageDecision;

        let dir = TempDir::new().expect("tempdir");
        let cfg_path = write_test_config(&dir, false);
        let cfg = bt_config::load_from_file(&cfg_path)
            .expect("load config")
            .config;

        let v1: InfoHashV1 = "11223344556677889900aabbccddeeff00112233"
            .parse()
            .expect("v1");
        let now = current_unix_secs();
        let rec = NewTorrentRecord::new(
            InfoHash::V1(v1),
            "Arch Linux".to_owned(),
            20_000,
            StoredFilesLayout::MultiFile {
                total_files: NonZeroU64::new(2).expect("nz"),
                top_files: vec![
                    TorrentFile {
                        path: "arch.iso".to_owned(),
                        size: 19_000,
                    },
                    TorrentFile {
                        path: "arch.iso.sig".to_owned(),
                        size: 1_000,
                    },
                ],
            },
            false,
            Some("dht".to_owned()),
            now,
            4,
        )
        .expect("record");

        let (store, _) = TorrentStore::open(&cfg.storage).expect("open store");
        let outcome = store.persist_batch(&[rec]).expect("persist");
        let id = outcome.inserted[0].0;
        let missing_id = TorrentId::try_from_u64(999).expect("missing id");

        // Record an un-flushed passive hit into SwarmStatsBuffer so live lookup sees merged stats.
        let decisions = store
            .triage_batch(&[v1.to_dht_hash()], now)
            .expect("triage_batch");
        assert_eq!(decisions, vec![(v1.to_dht_hash(), TriageDecision::SkipKnown(id))]);
        assert_eq!(store.stats().expect("stats").dirty_stats_entries, 1);

        let live_store = Arc::new(store);
        let live_lookup = LiveLookupService {
            store: Arc::clone(&live_store),
        };
        let live_found = live_lookup
            .lookup_by_id(id)
            .await
            .expect("live lookup_by_id ok")
            .expect("live torrent present");
        assert_eq!(live_found.torrent.id, id);
        assert_eq!(live_found.torrent.files.len(), 2);
        let live_stats = live_found.stats.expect("merged live stats");
        assert_eq!(live_stats.passive_hits_total, 1);
        assert!(live_stats.recent_activity_milli > 0);
        assert!(live_lookup.lookup_by_id(missing_id).await.expect("missing").is_none());

        live_store.sync().expect("sync store");
        drop(live_lookup);
        drop(live_store);

        let ro_store = Arc::new(
            ReadOnlyLookupStore::open_existing(&cfg.storage).expect("open ReadOnlyLookupStore"),
        );
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let ro_lookup = ReadOnlyDerivedLookupService {
            store: Arc::clone(&ro_store),
            shutdown_rx,
        };
        let ro_found = ro_lookup
            .lookup_by_id(id)
            .await
            .expect("ro lookup_by_id ok")
            .expect("ro torrent present");
        assert_eq!(ro_found.torrent.id, id);
        assert_eq!(ro_found.torrent.files.len(), 2);
        assert!(ro_found.stats.is_some());
        assert!(ro_lookup.lookup_by_id(missing_id).await.expect("missing").is_none());

        let _ = shutdown_tx.send(true);
        assert!(matches!(
            ro_lookup.lookup_by_id(id).await,
            Err(LookupError::Cancelled)
        ));
    }
}
