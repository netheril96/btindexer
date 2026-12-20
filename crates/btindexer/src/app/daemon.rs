use std::future::Future;
use std::io;
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bt_config::{
    ApiConfigResolved, ConfigSource, DhtConfigResolved, HostResources, NodePersistenceConfig,
    ResolvedConfig, SearchConfigResolved, SearchIndexConfigResolved, StorageConfigResolved,
    StorageKind, current_unix_secs,
};
use bt_crawler::{
    Crawler, CrawlerHandle, CrawlerMetrics, CrawlerShutdownReport, LiveCrawlerDht,
    LiveCrawlerFetcher, LiveCrawlerStore, PassiveInputs, SystemClock,
};
use bt_dht::{
    CanonicalAddr, DhtMetrics, DhtService, LoadedNodesOutcome, load_persisted_nodes,
    save_persisted_nodes,
};
use bt_metainfo::{LiveMetadataFetcher, MetainfoMetrics};
use bt_search::{
    CompositeSearchEngine, LiveStatsLookup, SearchError, SearchIndexMetrics, SearchIndexReader,
    SearchIndexWriter, SearchIndexerHandle, SearchIndexerTask, SqliteSourceFactory,
};
use bt_store::{
    BackfillCancellation, BackfillOutcome, DerivedPrewarmConfig, PrewarmCancellation, PrewarmReport,
    ReadOnlyLookupStore, StoreError, TorrentStore,
};
use tokio::sync::watch;

use crate::api::ApiState;
use crate::error::AppError;
use crate::server::{ApiServer, ApiServerHandle, BoundApiListeners};
use crate::web_ui::VerifiedWebUiDir;

use super::config::{log_config_source, resolve_web_ui_dir};
use super::services::{
    LiveHealthService, LiveLookupService, LiveStatsService, ReadOnlyDerivedLookupService,
    ReadOnlyDerivedStatsService, ReadOnlyHealthService, ReadOnlyStatsLookup,
};

const DHT_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(5);
pub(super) const MAX_DERIVED_PREWARM_DURATION: Duration = Duration::from_secs(60);
const PREWARM_OS_HEADROOM_BYTES: u64 = 1024 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DerivedPrewarmPolicy {
    Skip,
    Sequential {
        max_bytes: NonZeroU64,
        max_duration: Duration,
    },
}

pub(super) fn compute_derived_prewarm_policy(
    host: &HostResources,
    storage: &StorageConfigResolved,
) -> DerivedPrewarmPolicy {
    if host.derived_storage != StorageKind::Hdd {
        return DerivedPrewarmPolicy::Skip;
    }
    let reserved = storage
        .triage_cache
        .memory_size
        .as_bytes()
        .saturating_add(storage.fjall.cache_size.as_bytes())
        .saturating_add(PREWARM_OS_HEADROOM_BYTES);
    let budget = (host.total_ram_bytes / 2).min(host.total_ram_bytes.saturating_sub(reserved));
    NonZeroU64::new(budget).map_or(DerivedPrewarmPolicy::Skip, |max_bytes| {
        DerivedPrewarmPolicy::Sequential {
            max_bytes,
            max_duration: MAX_DERIVED_PREWARM_DURATION,
        }
    })
}

pub(super) struct ShutdownSignal {
    #[cfg(unix)]
    sigint: tokio::signal::unix::Signal,
    #[cfg(unix)]
    sigterm: tokio::signal::unix::Signal,
}

impl ShutdownSignal {
    pub(super) fn register() -> Result<Self, AppError> {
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

    pub(super) async fn wait_next(&mut self) -> &'static str {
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

pub(super) async fn run_serve(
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

    run_serve_daemon(cfg, host, bound_listeners, verified_web_ui_dir, signals).await
}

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

pub(super) async fn run_serve_search_only_with_shutdown<F: Future<Output = &'static str>>(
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
    host: &HostResources,
    bound_listeners: Option<BoundApiListeners>,
    web_ui_dir: Option<VerifiedWebUiDir>,
    signals: ShutdownSignal,
) -> Result<(), AppError> {
    let prewarm_policy = compute_derived_prewarm_policy(host, &cfg.storage);
    drive_shutdown_signal(signals, |sig_rx| {
        run_serve_daemon_with_shutdown(
            cfg,
            prewarm_policy,
            bound_listeners,
            web_ui_dir,
            async move { sig_rx.await.unwrap_or("SIGINT") },
        )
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

struct DaemonApiStartCtx<'a> {
    bound_listeners: Option<BoundApiListeners>,
    daemon_search: Option<Arc<DaemonSearchEngine>>,
    store: &'a Arc<TorrentStore>,
    search_stats: Option<(SearchIndexReader, Arc<SearchIndexMetrics>)>,
    dht_metrics: Arc<DhtMetrics>,
    metainfo_metrics: Arc<MetainfoMetrics>,
    crawler_metrics: Arc<OnceLock<Arc<CrawlerMetrics>>>,
    web_ui_dir: Option<VerifiedWebUiDir>,
}

fn start_daemon_api(ctx: DaemonApiStartCtx<'_>) -> Option<ApiServerHandle> {
    let (Some(bound), Some(search)) = (ctx.bound_listeners, ctx.daemon_search) else {
        return None;
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let state = ApiState {
        search,
        lookup: Arc::new(LiveLookupService {
            store: Arc::clone(ctx.store),
        }),
        stats: Arc::new(LiveStatsService {
            store: Arc::clone(ctx.store),
            search_index: ctx.search_stats,
            dht_metrics: ctx.dht_metrics,
            metainfo_metrics: ctx.metainfo_metrics,
            crawler_metrics: ctx.crawler_metrics,
        }),
        health: Arc::new(LiveHealthService {
            store: Arc::clone(ctx.store),
        }),
        shutdown_rx,
        web_ui_dir: ctx.web_ui_dir,
    };
    Some(ApiServer::serve(bound, state, shutdown_tx))
}

pub(super) fn spawn_torrent_count_backfill(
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

pub(super) struct StartedDhtAndFetcher {
    dht: Arc<DhtService>,
    dht_metrics: Arc<DhtMetrics>,
    fetcher: LiveMetadataFetcher,
    metainfo_metrics: Arc<MetainfoMetrics>,
    initial_seeds: Vec<CanonicalAddr>,
    passive_inputs: PassiveInputs,
}

impl StartedDhtAndFetcher {
    #[cfg(test)]
    pub(super) fn into_dht(self) -> Arc<DhtService> {
        self.dht
    }
}

async fn start_daemon_dht_and_fetcher(
    cfg: &ResolvedConfig,
) -> Result<StartedDhtAndFetcher, AppError> {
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

    Ok(StartedDhtAndFetcher {
        dht,
        dht_metrics,
        fetcher,
        metainfo_metrics,
        initial_seeds,
        passive_inputs: PassiveInputs {
            announces: passive_rx,
            get_peers: passive_get_peers_rx,
        },
    })
}

fn start_daemon_crawler(
    cfg: &ResolvedConfig,
    store: &Arc<TorrentStore>,
    started: StartedDhtAndFetcher,
) -> Result<(Arc<DhtService>, CrawlerHandle), (Arc<DhtService>, AppError)> {
    let crawler_dht = Arc::new(
        LiveCrawlerDht::new(
            Arc::clone(&started.dht),
            cfg.dht.bootstrap_nodes.clone(),
            cfg.dht.ip_families,
        )
        .with_seed_nodes(started.initial_seeds),
    );
    match Crawler::start_with_passive_inputs(
        cfg,
        crawler_dht,
        started.passive_inputs,
        Arc::new(LiveCrawlerFetcher(started.fetcher)),
        Arc::new(LiveCrawlerStore(Arc::clone(store))),
        Arc::new(SystemClock),
    ) {
        Ok(handle) => Ok((started.dht, handle)),
        Err(err) => Err((started.dht, AppError::from(err))),
    }
}

pub(super) async fn run_serve_daemon_with_shutdown<F: Future<Output = &'static str>>(
    cfg: ResolvedConfig,
    prewarm_policy: DerivedPrewarmPolicy,
    bound_listeners: Option<BoundApiListeners>,
    web_ui_dir: Option<VerifiedWebUiDir>,
    shutdown_signal: F,
) -> Result<(), AppError> {
    run_serve_daemon_with_prewarm_and_shutdown(
        cfg,
        prewarm_policy,
        bound_listeners,
        web_ui_dir,
        shutdown_signal,
        |store, prewarm_cfg, cancel| store.prewarm_derived_page_cache(&prewarm_cfg, &cancel),
    )
    .await
}

pub(super) async fn run_serve_daemon_with_prewarm_and_shutdown<F, P>(
    cfg: ResolvedConfig,
    prewarm_policy: DerivedPrewarmPolicy,
    bound_listeners: Option<BoundApiListeners>,
    web_ui_dir: Option<VerifiedWebUiDir>,
    shutdown_signal: F,
    prewarm: P,
) -> Result<(), AppError>
where
    F: Future<Output = &'static str>,
    P: FnOnce(Arc<TorrentStore>, DerivedPrewarmConfig, PrewarmCancellation) -> PrewarmReport
        + Send
        + 'static,
{
    run_serve_daemon_inner(
        cfg,
        prewarm_policy,
        bound_listeners,
        web_ui_dir,
        shutdown_signal,
        prewarm,
        start_daemon_crawler,
    )
    .await
}

#[cfg(test)]
pub(super) async fn run_serve_daemon_with_hooks_for_test<F, P, C>(
    cfg: ResolvedConfig,
    prewarm_policy: DerivedPrewarmPolicy,
    bound_listeners: Option<BoundApiListeners>,
    web_ui_dir: Option<VerifiedWebUiDir>,
    shutdown_signal: F,
    prewarm: P,
    start_crawler: C,
) -> Result<(), AppError>
where
    F: Future<Output = &'static str>,
    P: FnOnce(Arc<TorrentStore>, DerivedPrewarmConfig, PrewarmCancellation) -> PrewarmReport
        + Send
        + 'static,
    C: FnOnce(
        &ResolvedConfig,
        &Arc<TorrentStore>,
        StartedDhtAndFetcher,
    ) -> Result<(Arc<DhtService>, CrawlerHandle), (Arc<DhtService>, AppError)>,
{
    run_serve_daemon_inner(
        cfg,
        prewarm_policy,
        bound_listeners,
        web_ui_dir,
        shutdown_signal,
        prewarm,
        start_crawler,
    )
    .await
}

enum PrewarmStageOutcome {
    Continue,
    ShutdownEarly,
}

async fn run_prewarm_stage<F, P>(
    policy: DerivedPrewarmPolicy,
    store: &Arc<TorrentStore>,
    mut shutdown_signal: std::pin::Pin<&mut F>,
    prewarm: P,
) -> PrewarmStageOutcome
where
    F: Future<Output = &'static str>,
    P: FnOnce(Arc<TorrentStore>, DerivedPrewarmConfig, PrewarmCancellation) -> PrewarmReport
        + Send
        + 'static,
{
    let DerivedPrewarmPolicy::Sequential {
        max_bytes,
        max_duration,
    } = policy
    else {
        return PrewarmStageOutcome::Continue;
    };

    tracing::info!(
        budget_bytes = max_bytes.get(),
        max_duration_secs = max_duration.as_secs(),
        "starting sequential HDD pre-warm of derived store page cache"
    );
    let prewarm_cancel = PrewarmCancellation::new();
    let prewarm_cfg = DerivedPrewarmConfig {
        max_bytes: max_bytes.get(),
        max_duration,
    };
    let store_for_prewarm = Arc::clone(store);
    let cancel_for_prewarm = prewarm_cancel.clone();
    let mut prewarm_handle = tokio::task::spawn_blocking(move || {
        prewarm(store_for_prewarm, prewarm_cfg, cancel_for_prewarm)
    });

    tokio::select! {
        biased;
        sig = &mut shutdown_signal => {
            tracing::info!(
                signal = sig,
                "shutdown signal received during derived page-cache pre-warm; cancelling startup"
            );
            prewarm_cancel.cancel();
            if let Err(err) = prewarm_handle.await {
                tracing::warn!(
                    error = %err,
                    "derived store page cache pre-warm task panicked during shutdown"
                );
            }
            PrewarmStageOutcome::ShutdownEarly
        }
        res = &mut prewarm_handle => {
            match res {
                Ok(report) => {
                    tracing::info!(
                        outcome = ?report.outcome,
                        files_read = report.files_read,
                        bytes_read = report.bytes_read,
                        elapsed_ms = report.elapsed.as_millis(),
                        "finished derived store page cache pre-warm"
                    );
                }
                Err(join_err) => {
                    tracing::warn!(
                        error = %join_err,
                        "derived store page cache pre-warm task panicked; continuing startup"
                    );
                }
            }
            PrewarmStageOutcome::Continue
        }
    }
}

async fn teardown_api_and_dht(api_handle: Option<ApiServerHandle>, dht: Arc<DhtService>) {
    if let Some(handle) = api_handle {
        handle.shutdown().await;
    }
    dht.shutdown().await;
}

async fn run_ready_daemon_until_shutdown<F: Future<Output = &'static str>>(
    cfg: &ResolvedConfig,
    store: &Arc<TorrentStore>,
    search_handles: Option<DaemonSearchHandles>,
    api_handle: Option<ApiServerHandle>,
    dht: Arc<DhtService>,
    crawler: CrawlerHandle,
    shutdown_signal: std::pin::Pin<&mut F>,
) -> Result<(), AppError> {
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
    let backfill_handle = spawn_torrent_count_backfill(Arc::clone(store), backfill_cancel.clone());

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
    let report = crawler.shutdown().await;

    // 3. Snapshot live DHT routing tables and persist atomically before stopping DHT actors.
    persist_dht_nodes_on_shutdown(&dht, &cfg.dht).await;

    // 4. Idempotent DHT shutdown (always runs unconditionally).
    dht.shutdown().await;

    evaluate_shutdown_report(&report)
}

async fn run_serve_daemon_inner<F, P, C>(
    cfg: ResolvedConfig,
    prewarm_policy: DerivedPrewarmPolicy,
    bound_listeners: Option<BoundApiListeners>,
    web_ui_dir: Option<VerifiedWebUiDir>,
    shutdown_signal: F,
    prewarm: P,
    start_crawler: C,
) -> Result<(), AppError>
where
    F: Future<Output = &'static str>,
    P: FnOnce(Arc<TorrentStore>, DerivedPrewarmConfig, PrewarmCancellation) -> PrewarmReport
        + Send
        + 'static,
    C: FnOnce(
        &ResolvedConfig,
        &Arc<TorrentStore>,
        StartedDhtAndFetcher,
    ) -> Result<(Arc<DhtService>, CrawlerHandle), (Arc<DhtService>, AppError)>,
{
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

    // 1. Open/validate SearchIndexWriter and CompositeSearchEngine BEFORE binding DhtService
    //    (even when api.disable_api is true) so corrupt/locked/incompatible index fails fast.
    let search_handles =
        open_daemon_search_writer(&cfg.storage, &cfg.search, open_report.sqlite_max_id).await?;
    let daemon_search = build_daemon_search_engine(
        &cfg,
        bound_listeners.as_ref(),
        &store,
        search_handles.as_ref(),
    )?;

    // 2. Bind DhtService + LiveMetadataFetcher before starting ApiServer so bind errors fail fast.
    let started = start_daemon_dht_and_fetcher(&cfg).await?;

    // 3. Start ApiServer early so /healthz, /v1/stats, /metrics, search, and WebUI are live during pre-warm.
    let crawler_metrics_slot = Arc::new(OnceLock::new());
    let api_search_stats = search_handles
        .as_ref()
        .map(|h| (h.reader.clone(), Arc::clone(&h.metrics)));
    let api_handle = start_daemon_api(DaemonApiStartCtx {
        bound_listeners,
        daemon_search,
        store: &store,
        search_stats: api_search_stats,
        dht_metrics: Arc::clone(&started.dht_metrics),
        metainfo_metrics: Arc::clone(&started.metainfo_metrics),
        crawler_metrics: Arc::clone(&crawler_metrics_slot),
        web_ui_dir,
    });

    // 4. Bounded, cancellable sequential HDD page-cache pre-warm.
    tokio::pin!(shutdown_signal);
    if matches!(
        run_prewarm_stage(prewarm_policy, &store, shutdown_signal.as_mut(), prewarm).await,
        PrewarmStageOutcome::ShutdownEarly
    ) {
        let dht = Arc::clone(&started.dht);
        drop(started);
        teardown_api_and_dht(api_handle, dht).await;
        // Skip persist_dht_nodes_on_shutdown: DhtNode only inserts contacts on outbound responses,
        // so routing tables are guaranteed empty before crawler bootstraps, preserving existing
        // dht_nodes.pb untouched.
        drop(search_handles);
        drop(store);
        return Ok(());
    }

    // 5. Start Crawler; on failure tear down both ApiServer and DhtService cleanly.
    let (dht, crawler) = match start_crawler(&cfg, &store, started) {
        Ok(pair) => pair,
        Err((dht, err)) => {
            teardown_api_and_dht(api_handle, dht).await;
            drop(search_handles);
            drop(store);
            return Err(err);
        }
    };
    let _ = crawler_metrics_slot.set(crawler.metrics_handle());

    run_ready_daemon_until_shutdown(
        &cfg,
        &store,
        search_handles,
        api_handle,
        dht,
        crawler,
        shutdown_signal,
    )
    .await
}
