//! Bounded-channel async DHT crawling pipeline and 4-phase graceful shutdown.

use std::collections::HashSet;
use std::future::Future;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bt_config::{BackoffPolicy, FilterConfigResolved, ResolvedConfig};
use bt_dht::{
    Bep51Outcome, CanonicalAddr, IpFamily, PassiveEvent, PassiveGetPeers, RoutedNode, RpcError,
    VirtualNodeId, canonicalize_socket_addr,
};
use bt_metainfo::FetchOutcome;
use bt_protocol::id::{DhtHash, NodeId};
use bt_protocol::krpc::{KrpcErrorCode, KrpcResponse};
use bt_store::{NewTorrentRecord, StoreError, TriageDecision, WalCheckpointStats};
use rand::RngCore as _;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, MissedTickBehavior};

use crate::batcher::{next_batch, next_batch_until_shutdown};
use crate::error::CrawlerError;
use crate::filter::{FilterOutcome, FilterRejectReason, evaluate_filter};
use crate::metrics::{CrawlerMetrics, CrawlerMetricsSnapshot};
use crate::ticket::InFlightTicket;
use crate::traits::{Clock, CrawlerDht, CrawlerFetcher, CrawlerStore};

/// Hard upper bound on bounded channel capacity (`1_048_576`) preventing OOM/Tokio panics.
pub const MAX_CHANNEL_CAPACITY: usize = 1_048_576;

/// Default bounded drain window for Phase 2 of graceful shutdown (`10s`).
pub const DEFAULT_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

const BOOTSTRAP_INTERVAL: Duration = Duration::from_mins(10);
const BOOTSTRAP_RETRY_ON_ERR: Duration = Duration::from_secs(15);
const PING_MAINTENANCE_INTERVAL: Duration = Duration::from_secs(10);
const EMPTY_CANDIDATE_BACKOFF: Duration = Duration::from_millis(100);
const TRANSIENT_ERROR_BACKOFF: Duration = Duration::from_secs(1);
const SHUTDOWN_OUTER_GRACE: Duration = Duration::from_millis(250);
const GET_PEERS_FANOUT_EXTRA_NODES: usize = 3;
const GET_PEERS_FANOUT_FAST_EXIT_PEERS: usize = 3;
const GET_PEERS_FANOUT_GRACE_WINDOW: Duration = Duration::from_millis(300);
const GET_PEERS_MIN_PEERS_BEFORE_FANOUT: usize = 1;
const DISCOVERED_PROBED_CACHE_CAPACITY: NonZeroUsize = NonZeroUsize::new(131_072).unwrap();
const DISCOVERED_PROBED_TTL: Duration = Duration::from_mins(5);
const PASSIVE_GET_PEERS_DEDUP_CAPACITY: NonZeroUsize = NonZeroUsize::new(16_384).unwrap();
const PASSIVE_GET_PEERS_DEDUP_TTL: Duration = Duration::from_secs(60);

/// Passive DHT event streams consumed by [`Crawler`].
#[derive(Debug)]
pub struct PassiveInputs {
    /// High-priority verified `announce_peer` stream.
    pub announces: mpsc::Receiver<PassiveEvent>,
    /// Optional low-priority inbound `get_peers` info-hash stream.
    pub get_peers: Option<mpsc::Receiver<PassiveGetPeers>>,
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

trait StoreFinalizer: Send + Sync {
    fn flush_stats(&self) -> BoxFuture<'_, Result<usize, StoreError>>;
    fn wal_checkpoint_passive(&self) -> BoxFuture<'_, Result<WalCheckpointStats, StoreError>>;
    fn sync(&self) -> BoxFuture<'_, Result<(), StoreError>>;
}

impl<S: CrawlerStore> StoreFinalizer for S {
    fn flush_stats(&self) -> BoxFuture<'_, Result<usize, StoreError>> {
        Box::pin(CrawlerStore::flush_stats(self))
    }

    fn wal_checkpoint_passive(&self) -> BoxFuture<'_, Result<WalCheckpointStats, StoreError>> {
        Box::pin(CrawlerStore::wal_checkpoint_passive(self))
    }

    fn sync(&self) -> BoxFuture<'_, Result<(), StoreError>> {
        Box::pin(CrawlerStore::sync(self))
    }
}

/// Structured report returned by [`CrawlerHandle::shutdown`].
#[derive(Debug)]
pub struct CrawlerShutdownReport {
    /// Final point-in-time snapshot of all crawler counters after full sink drain and durability steps.
    pub metrics: CrawlerMetricsSnapshot,
    /// Number of stalled Phase-2 tasks or child tasks forcibly aborted after `drain_timeout`.
    pub aborted_tasks: usize,
    /// Result of final `flush_stats` in Phase 4.
    pub final_stats_flush: Result<usize, StoreError>,
    /// Result of final `wal_checkpoint_passive` in Phase 4.
    pub final_wal_checkpoint: Result<WalCheckpointStats, StoreError>,
    /// Result of final `sync` in Phase 4.
    pub final_sync: Result<(), StoreError>,
}

/// Entrypoint for launching the async DHT crawling pipeline.
#[derive(Debug, Clone, Copy)]
pub struct Crawler;

/// Running crawler pipeline handle providing live metrics and consuming 4-phase graceful shutdown.
pub struct CrawlerHandle {
    shutdown_tx: watch::Sender<bool>,
    drain_timeout: Duration,
    metrics: Arc<CrawlerMetrics>,
    phase2_tasks: Vec<JoinHandle<usize>>,
    sink_tasks: Vec<JoinHandle<()>>,
    store_finalizer: Arc<dyn StoreFinalizer>,
}

impl std::fmt::Debug for CrawlerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CrawlerHandle")
            .field("drain_timeout", &self.drain_timeout)
            .field("phase2_tasks", &self.phase2_tasks.len())
            .field("sink_tasks", &self.sink_tasks.len())
            .finish_non_exhaustive()
    }
}

impl CrawlerHandle {
    /// Returns a relaxed point-in-time snapshot of crawler metrics.
    #[must_use]
    pub fn metrics(&self) -> CrawlerMetricsSnapshot {
        self.metrics.snapshot()
    }

    /// Returns a shared handle to the live [`CrawlerMetrics`] counters.
    #[must_use]
    pub fn metrics_handle(&self) -> Arc<CrawlerMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Executes bounded 4-phase graceful shutdown:
    /// 1. Signals all discovery, triage, `get_peers`, `metadata_fetch`, and housekeeping tasks to stop.
    /// 2. Awaits Phase-2 tasks up to `drain_timeout`, aborting stragglers (`aborted_tasks`).
    /// 3. Awaits `persist`, `failed`, and `banned` sink stages to drain completely to EOF.
    /// 4. Runs final `flush_stats`, `wal_checkpoint_passive`, and `sync`, returning [`CrawlerShutdownReport`].
    pub async fn shutdown(self) -> CrawlerShutdownReport {
        let _ = self.shutdown_tx.send(true);
        let outer_deadline = Instant::now() + self.drain_timeout + SHUTDOWN_OUTER_GRACE;

        let mut aborted_tasks: usize = 0;
        let mut phase2 = self.phase2_tasks;
        for handle in &mut phase2 {
            match tokio::time::timeout_at(outer_deadline, &mut *handle).await {
                Ok(Ok(child_aborted)) => {
                    aborted_tasks = aborted_tasks.saturating_add(child_aborted);
                }
                Ok(Err(_join_err)) => {
                    aborted_tasks = aborted_tasks.saturating_add(1);
                }
                Err(_elapsed) => {
                    handle.abort();
                    let _ = handle.await;
                    aborted_tasks = aborted_tasks.saturating_add(1);
                }
            }
        }

        for sink_handle in self.sink_tasks {
            let _ = sink_handle.await;
        }

        let final_stats_flush = self.store_finalizer.flush_stats().await;
        match final_stats_flush {
            Ok(flushed) => self
                .metrics
                .add_stats_flushed(u64::try_from(flushed).unwrap_or(u64::MAX)),
            Err(_) => self.metrics.inc_stats_flush_errors(),
        }

        let final_wal_checkpoint = self.store_finalizer.wal_checkpoint_passive().await;
        if final_wal_checkpoint.is_err() {
            self.metrics.inc_wal_checkpoint_errors();
        }

        let final_sync = self.store_finalizer.sync().await;

        CrawlerShutdownReport {
            metrics: self.metrics.snapshot(),
            aborted_tasks,
            final_stats_flush,
            final_wal_checkpoint,
            final_sync,
        }
    }
}

impl Crawler {
    /// Validates configuration and DHT state, spawns all bounded pipeline stages, and returns a
    /// [`CrawlerHandle`] configured with [`DEFAULT_SHUTDOWN_DRAIN_TIMEOUT`].
    ///
    /// # Errors
    ///
    /// Returns [`CrawlerError::NoVirtualNodes`] when `dht.vnodes()` is empty,
    /// [`CrawlerError::InvalidConcurrency`] if any stage concurrency exceeds
    /// [`Semaphore::MAX_PERMITS`], or [`CrawlerError::InvalidChannelCapacity`] if
    /// `cfg.crawler.channel_capacity` exceeds [`MAX_CHANNEL_CAPACITY`].
    pub fn start<D, F, S, C>(
        cfg: &ResolvedConfig,
        dht: Arc<D>,
        passive_rx: mpsc::Receiver<PassiveEvent>,
        fetcher: Arc<F>,
        store: Arc<S>,
        clock: Arc<C>,
    ) -> Result<CrawlerHandle, CrawlerError>
    where
        D: CrawlerDht,
        F: CrawlerFetcher,
        S: CrawlerStore,
        C: Clock,
    {
        Self::start_with_passive_inputs(
            cfg,
            dht,
            PassiveInputs {
                announces: passive_rx,
                get_peers: None,
            },
            fetcher,
            store,
            clock,
        )
    }

    /// Starts the pipeline with both verified `announce_peer` and optional low-priority
    /// `get_peers` passive inputs, configured with [`DEFAULT_SHUTDOWN_DRAIN_TIMEOUT`].
    ///
    /// # Errors
    ///
    /// Returns the same validation errors as [`Crawler::start`].
    pub fn start_with_passive_inputs<D, F, S, C>(
        cfg: &ResolvedConfig,
        dht: Arc<D>,
        passive: PassiveInputs,
        fetcher: Arc<F>,
        store: Arc<S>,
        clock: Arc<C>,
    ) -> Result<CrawlerHandle, CrawlerError>
    where
        D: CrawlerDht,
        F: CrawlerFetcher,
        S: CrawlerStore,
        C: Clock,
    {
        Self::start_with_drain_timeout_and_passive_inputs(
            cfg,
            dht,
            passive,
            fetcher,
            store,
            clock,
            DEFAULT_SHUTDOWN_DRAIN_TIMEOUT,
        )
    }

    /// Starts the pipeline with an explicit Phase-2 `drain_timeout` (useful for deterministic
    /// shutdown tests).
    ///
    /// # Errors
    ///
    /// Returns the same validation errors as [`Crawler::start`].
    pub fn start_with_drain_timeout<D, F, S, C>(
        cfg: &ResolvedConfig,
        dht: Arc<D>,
        passive_rx: mpsc::Receiver<PassiveEvent>,
        fetcher: Arc<F>,
        store: Arc<S>,
        clock: Arc<C>,
        drain_timeout: Duration,
    ) -> Result<CrawlerHandle, CrawlerError>
    where
        D: CrawlerDht,
        F: CrawlerFetcher,
        S: CrawlerStore,
        C: Clock,
    {
        Self::start_with_drain_timeout_and_passive_inputs(
            cfg,
            dht,
            PassiveInputs {
                announces: passive_rx,
                get_peers: None,
            },
            fetcher,
            store,
            clock,
            drain_timeout,
        )
    }

    /// Starts the pipeline with explicit [`PassiveInputs`] and a Phase-2 `drain_timeout`.
    ///
    /// # Errors
    ///
    /// Returns the same validation errors as [`Crawler::start`].
    pub fn start_with_drain_timeout_and_passive_inputs<D, F, S, C>(
        cfg: &ResolvedConfig,
        dht: Arc<D>,
        passive: PassiveInputs,
        fetcher: Arc<F>,
        store: Arc<S>,
        clock: Arc<C>,
        drain_timeout: Duration,
    ) -> Result<CrawlerHandle, CrawlerError>
    where
        D: CrawlerDht,
        F: CrawlerFetcher,
        S: CrawlerStore,
        C: Clock,
    {
        let vnodes = dht.vnodes();
        if vnodes.is_empty() {
            return Err(CrawlerError::NoVirtualNodes);
        }

        validate_concurrency(
            "find_node_concurrency",
            cfg.crawler.find_node_concurrency.get(),
        )?;
        validate_concurrency("sample_concurrency", cfg.crawler.sample_concurrency.get())?;
        validate_concurrency(
            "get_peers_concurrency",
            cfg.crawler.get_peers_concurrency.get(),
        )?;
        validate_concurrency(
            "metadata_fetch_concurrency",
            cfg.crawler.metadata_fetch_concurrency.get(),
        )?;

        let channel_cap = cfg.crawler.channel_capacity.get();
        if channel_cap > MAX_CHANNEL_CAPACITY {
            return Err(CrawlerError::InvalidChannelCapacity {
                requested: channel_cap,
                max: MAX_CHANNEL_CAPACITY,
            });
        }

        let ctx = PipelineCtx {
            dht,
            fetcher,
            store: Arc::clone(&store),
            clock,
            metrics: Arc::new(CrawlerMetrics::default()),
            drain_timeout,
        };

        Ok(spawn_pipeline(cfg, ctx, &vnodes, passive, store))
    }
}

fn spawn_pipeline<D, F, S, C>(
    cfg: &ResolvedConfig,
    ctx: PipelineCtx<D, F, S, C>,
    vnodes: &[VirtualNodeId],
    passive: PassiveInputs,
    store_finalizer: Arc<S>,
) -> CrawlerHandle
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let channel_cap = cfg.crawler.channel_capacity.get();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (target_tx, target_rx) = watch::channel(random_node_id());

    let (discovered_tx, discovered_rx) = mpsc::channel::<DiscoveredTarget>(channel_cap);
    let (triage_tx, triage_rx) = mpsc::channel::<DiscoveryItem>(channel_cap);
    let (get_peers_tx, get_peers_rx) = mpsc::channel::<GetPeersJob>(channel_cap);
    let (metadata_tx, metadata_rx) = mpsc::channel::<MetadataJob>(channel_cap);
    let (persist_tx, persist_rx) = mpsc::channel::<PersistJob>(channel_cap);
    let (failed_tx, failed_rx) = mpsc::channel::<InFlightTicket>(channel_cap);
    let (banned_tx, banned_rx) = mpsc::channel::<InFlightTicket>(channel_cap);

    let get_peers_sem = Arc::new(Semaphore::new(cfg.crawler.get_peers_concurrency.get()));
    let metadata_sem = Arc::new(Semaphore::new(cfg.crawler.metadata_fetch_concurrency.get()));
    let selector = Arc::new(VnodeSelector::new(vnodes));
    let discovered_filter = Arc::new(DiscoveredNodeFilter::new());
    let stats_flush_notify = Arc::new(Notify::new());

    let mut phase2_tasks = spawn_dht_tasks(
        &ctx,
        cfg,
        Arc::clone(&selector),
        Arc::clone(&discovered_filter),
        target_tx,
        target_rx,
        discovered_tx.clone(),
        discovered_rx,
        triage_tx.clone(),
        &shutdown_rx,
    );
    phase2_tasks.extend([
        tokio::spawn(passive_harvest_task(
            cfg.dht.enable_incoming_announce_harvesting,
            passive,
            triage_tx,
            Arc::clone(&ctx.metrics),
            shutdown_rx.clone(),
        )),
        tokio::spawn(triage_task(
            ctx.clone(),
            cfg.crawler.triage_batch_size,
            cfg.crawler.triage_batch_wait,
            TriageChannels {
                rx: triage_rx,
                get_peers_tx,
                metadata_tx: metadata_tx.clone(),
                stats_flush_notify: Arc::clone(&stats_flush_notify),
            },
            shutdown_rx.clone(),
        )),
        tokio::spawn(get_peers_task(
            ctx.clone(),
            selector,
            discovered_filter,
            cfg.metainfo.max_peers_per_torrent,
            get_peers_sem,
            GetPeersChannels {
                rx: get_peers_rx,
                discovered_tx,
                metadata_tx,
                failed_tx: failed_tx.clone(),
            },
            shutdown_rx.clone(),
        )),
        tokio::spawn(metadata_fetch_task(
            ctx.clone(),
            cfg.crawler.filter.clone(),
            metadata_sem,
            metadata_rx,
            MetadataSinks {
                persist: persist_tx,
                failed: failed_tx,
                banned: banned_tx,
            },
            shutdown_rx.clone(),
        )),
        tokio::spawn(housekeeping_task(
            ctx.clone(),
            cfg.storage.fjall.stats_flush_interval,
            cfg.storage.sqlite.wal_checkpoint_interval,
            stats_flush_notify,
            shutdown_rx.clone(),
        )),
    ]);

    let sink_tasks = spawn_sink_tasks(&ctx, cfg, persist_rx, failed_rx, banned_rx, &shutdown_rx);

    CrawlerHandle {
        shutdown_tx,
        drain_timeout: ctx.drain_timeout,
        metrics: ctx.metrics,
        phase2_tasks,
        sink_tasks,
        store_finalizer,
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_dht_tasks<D, F, S, C>(
    ctx: &PipelineCtx<D, F, S, C>,
    cfg: &ResolvedConfig,
    selector: Arc<VnodeSelector>,
    discovered_filter: Arc<DiscoveredNodeFilter>,
    target_tx: watch::Sender<NodeId>,
    target_rx: watch::Receiver<NodeId>,
    discovered_tx: mpsc::Sender<DiscoveredTarget>,
    discovered_rx: mpsc::Receiver<DiscoveredTarget>,
    triage_tx: mpsc::Sender<DiscoveryItem>,
    shutdown_rx: &watch::Receiver<bool>,
) -> Vec<JoinHandle<usize>>
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let find_node_conc = cfg.crawler.find_node_concurrency.get();
    let sample_conc = cfg.crawler.sample_concurrency.get();

    vec![
        tokio::spawn(target_rotator_task(
            cfg.dht.find_node_target_rotate,
            target_tx,
            shutdown_rx.clone(),
        )),
        tokio::spawn(bootstrap_task(
            ctx.clone(),
            Arc::clone(&selector),
            Arc::new(Semaphore::new(find_node_conc)),
            shutdown_rx.clone(),
        )),
        tokio::spawn(persisted_seed_task(
            ctx.clone(),
            Arc::clone(&selector),
            Arc::new(Semaphore::new(find_node_conc)),
            shutdown_rx.clone(),
        )),
        tokio::spawn(ping_maintenance_task(
            ctx.clone(),
            Arc::new(Semaphore::new(find_node_conc)),
            shutdown_rx.clone(),
        )),
        tokio::spawn(find_node_task(
            ctx.clone(),
            Arc::clone(&selector),
            Arc::clone(&discovered_filter),
            Arc::new(Semaphore::new(find_node_conc)),
            find_node_conc,
            target_rx.clone(),
            discovered_tx.clone(),
            shutdown_rx.clone(),
        )),
        tokio::spawn(ping_discovered_task(
            ctx.clone(),
            Arc::new(Semaphore::new(find_node_conc)),
            discovered_rx,
            shutdown_rx.clone(),
        )),
        tokio::spawn(sample_infohashes_task(
            ctx.clone(),
            selector,
            discovered_filter,
            Arc::new(Semaphore::new(sample_conc)),
            sample_conc,
            target_rx,
            discovered_tx,
            triage_tx,
            shutdown_rx.clone(),
        )),
    ]
}

fn spawn_sink_tasks<D, F, S, C>(
    ctx: &PipelineCtx<D, F, S, C>,
    cfg: &ResolvedConfig,
    persist_rx: mpsc::Receiver<PersistJob>,
    failed_rx: mpsc::Receiver<InFlightTicket>,
    banned_rx: mpsc::Receiver<InFlightTicket>,
    shutdown_rx: &watch::Receiver<bool>,
) -> Vec<JoinHandle<()>>
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    vec![
        tokio::spawn(persist_task(
            ctx.clone(),
            cfg.storage.sqlite.persist_batch_size,
            cfg.storage.sqlite.persist_batch_interval,
            persist_rx,
            shutdown_rx.clone(),
        )),
        tokio::spawn(failed_task(
            ctx.clone(),
            cfg.crawler.triage_batch_size,
            cfg.crawler.triage_batch_wait,
            cfg.crawler.failed_hash_backoff,
            failed_rx,
            shutdown_rx.clone(),
        )),
        tokio::spawn(banned_task(
            ctx.clone(),
            cfg.crawler.triage_batch_size,
            cfg.crawler.triage_batch_wait,
            banned_rx,
            shutdown_rx.clone(),
        )),
    ]
}

fn validate_concurrency(stage: &'static str, requested: usize) -> Result<(), CrawlerError> {
    if requested > Semaphore::MAX_PERMITS {
        return Err(CrawlerError::InvalidConcurrency {
            stage,
            requested,
            max: Semaphore::MAX_PERMITS,
        });
    }
    Ok(())
}

fn random_node_id() -> NodeId {
    let mut bytes = [0u8; 20];
    rand::rng().fill_bytes(&mut bytes);
    NodeId::new(bytes)
}

struct PipelineCtx<D, F, S, C> {
    dht: Arc<D>,
    fetcher: Arc<F>,
    store: Arc<S>,
    clock: Arc<C>,
    metrics: Arc<CrawlerMetrics>,
    drain_timeout: Duration,
}

impl<D, F, S, C> Clone for PipelineCtx<D, F, S, C> {
    fn clone(&self) -> Self {
        Self {
            dht: Arc::clone(&self.dht),
            fetcher: Arc::clone(&self.fetcher),
            store: Arc::clone(&self.store),
            clock: Arc::clone(&self.clock),
            metrics: Arc::clone(&self.metrics),
            drain_timeout: self.drain_timeout,
        }
    }
}

struct VnodeSelector {
    v4: Vec<VirtualNodeId>,
    v6: Vec<VirtualNodeId>,
    rr_v4: AtomicUsize,
    rr_v6: AtomicUsize,
}

impl VnodeSelector {
    fn new(vnodes: &[VirtualNodeId]) -> Self {
        let mut v4 = Vec::new();
        let mut v6 = Vec::new();
        for &vnode in vnodes {
            match vnode.family {
                IpFamily::V4 => v4.push(vnode),
                IpFamily::V6 => v6.push(vnode),
            }
        }
        Self {
            v4,
            v6,
            rr_v4: AtomicUsize::new(0),
            rr_v6: AtomicUsize::new(0),
        }
    }

    fn vnodes_for(&self, family: IpFamily) -> &[VirtualNodeId] {
        match family {
            IpFamily::V4 => &self.v4,
            IpFamily::V6 => &self.v6,
        }
    }

    fn next_vnode_offset(&self, family: IpFamily) -> Option<(&[VirtualNodeId], usize)> {
        match family {
            IpFamily::V4 if !self.v4.is_empty() => {
                let idx = self.rr_v4.fetch_add(1, Ordering::Relaxed) % self.v4.len();
                Some((&self.v4, idx))
            }
            IpFamily::V6 if !self.v6.is_empty() => {
                let idx = self.rr_v6.fetch_add(1, Ordering::Relaxed) % self.v6.len();
                Some((&self.v6, idx))
            }
            IpFamily::V4 | IpFamily::V6 => None,
        }
    }

    fn select_round_robin(&self, family: IpFamily) -> Option<VirtualNodeId> {
        self.next_vnode_offset(family)
            .map(|(vnodes, idx)| vnodes[idx])
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DiscoveredTarget {
    vnode: VirtualNodeId,
    addr: CanonicalAddr,
}

struct DiscoveredNodeFilter {
    probed: quick_cache::sync::Cache<CanonicalAddr, std::time::Instant>,
    ttl: Duration,
}

impl DiscoveredNodeFilter {
    fn new() -> Self {
        Self::with_params(DISCOVERED_PROBED_CACHE_CAPACITY, DISCOVERED_PROBED_TTL)
    }

    fn with_params(capacity: NonZeroUsize, ttl: Duration) -> Self {
        Self {
            probed: quick_cache::sync::Cache::new(capacity.get()),
            ttl,
        }
    }

    fn select_target<D: CrawlerDht>(
        &self,
        dht: &D,
        selector: &VnodeSelector,
        id: NodeId,
        addr: CanonicalAddr,
        now: std::time::Instant,
    ) -> Option<DiscoveredTarget> {
        if !addr.is_routable_peer() {
            return None;
        }
        if let Some(seen_at) = self.probed.get(&addr)
            && now.saturating_duration_since(seen_at) < self.ttl
        {
            return None;
        }
        let (vnodes, start_idx) = selector.next_vnode_offset(addr.family())?;
        for offset in 0..vnodes.len() {
            let vnode = vnodes[(start_idx + offset) % vnodes.len()];
            if dht.admits_discovered_node(vnode, id, addr) {
                return Some(DiscoveredTarget { vnode, addr });
            }
        }
        None
    }

    fn mark_enqueued(&self, addr: CanonicalAddr, now: std::time::Instant) {
        if !self.ttl.is_zero() {
            self.probed.insert(addr, now);
        }
    }
}

struct SampleBatchTracker {
    owner: VirtualNodeId,
    id: NodeId,
    remote_interval: Option<u32>,
    remaining: AtomicUsize,
    new_found: AtomicUsize,
    had_triage_error: AtomicBool,
}

struct PassiveHashDedup {
    seen: quick_cache::sync::Cache<DhtHash, std::time::Instant>,
    ttl: Duration,
}

impl PassiveHashDedup {
    fn new() -> Self {
        Self::with_params(
            PASSIVE_GET_PEERS_DEDUP_CAPACITY,
            PASSIVE_GET_PEERS_DEDUP_TTL,
        )
    }

    fn with_params(capacity: NonZeroUsize, ttl: Duration) -> Self {
        Self {
            seen: quick_cache::sync::Cache::new(capacity.get()),
            ttl,
        }
    }

    fn should_forward(&self, hash: DhtHash, now: std::time::Instant) -> bool {
        if self.ttl.is_zero() {
            return true;
        }
        self.seen
            .get(&hash)
            .is_none_or(|seen_at| now.saturating_duration_since(seen_at) >= self.ttl)
    }

    fn mark_forwarded(&self, hash: DhtHash, now: std::time::Instant) {
        if !self.ttl.is_zero() {
            self.seen.insert(hash, now);
        }
    }
}

enum DiscoveryItem {
    Sampled {
        hash: DhtHash,
        source_vnode: VirtualNodeId,
        source_node_addr: CanonicalAddr,
        tracker: Arc<SampleBatchTracker>,
    },
    DirectPeer {
        hash: DhtHash,
        peer: std::net::SocketAddr,
    },
    PassiveGetPeers {
        hash: DhtHash,
    },
}

impl DiscoveryItem {
    const fn hash(&self) -> DhtHash {
        match self {
            Self::Sampled { hash, .. }
            | Self::DirectPeer { hash, .. }
            | Self::PassiveGetPeers { hash } => *hash,
        }
    }
}

enum GetPeersOrigin {
    SampledNode {
        vnode: VirtualNodeId,
        addr: CanonicalAddr,
    },
    ClosestRoutingOnly,
}

struct GetPeersJob {
    ticket: InFlightTicket,
    origin: GetPeersOrigin,
}

struct MetadataJob {
    ticket: InFlightTicket,
    peers: Vec<std::net::SocketAddr>,
}

struct PersistJob {
    ticket: InFlightTicket,
    record: NewTorrentRecord,
}

enum TriageDispatch {
    GetPeers(GetPeersJob),
    Metadata(MetadataJob),
}

fn push_discovered_nodes<D: CrawlerDht>(
    res: &KrpcResponse,
    dht: &D,
    selector: &VnodeSelector,
    filter: &DiscoveredNodeFilter,
    tx: &mpsc::Sender<DiscoveredTarget>,
    metrics: &CrawlerMetrics,
) {
    let now = Instant::now().into_std();
    let candidates = res
        .nodes
        .iter()
        .map(|node| (node.id(), CanonicalAddr::from_v4(node.addr())))
        .chain(res.nodes6.iter().map(|node| {
            (
                node.id(),
                CanonicalAddr::from_socket_addr(SocketAddr::V6(node.addr())),
            )
        }));

    for (id, addr) in candidates {
        let Some(target) = filter.select_target(dht, selector, id, addr, now) else {
            continue;
        };
        match tx.try_send(target) {
            Ok(()) => filter.mark_enqueued(addr, now),
            Err(mpsc::error::TrySendError::Full(_)) => metrics.inc_discovered_nodes_dropped(),
            Err(mpsc::error::TrySendError::Closed(_)) => break,
        }
    }
}

async fn wait_shutdown(shutdown: &mut watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|&s| s).await;
}

async fn send_with_shutdown<T>(
    tx: &mpsc::Sender<T>,
    item: T,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    if *shutdown.borrow() {
        return false;
    }
    tokio::select! {
        biased;
        () = wait_shutdown(shutdown) => false,
        res = tx.send(item) => res.is_ok(),
    }
}

async fn sleep_or_shutdown(duration: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    if *shutdown.borrow() {
        return false;
    }
    tokio::select! {
        biased;
        () = wait_shutdown(shutdown) => false,
        () = tokio::time::sleep(duration) => true,
    }
}

async fn acquire_permit_or_shutdown(
    sem: &Arc<Semaphore>,
    shutdown: &mut watch::Receiver<bool>,
) -> Option<OwnedSemaphorePermit> {
    if *shutdown.borrow() {
        return None;
    }
    tokio::select! {
        biased;
        () = wait_shutdown(shutdown) => None,
        permit = Arc::clone(sem).acquire_owned() => permit.ok(),
    }
}

async fn recv_or_shutdown<T>(
    rx: &mut mpsc::Receiver<T>,
    shutdown: &mut watch::Receiver<bool>,
) -> Option<T> {
    if *shutdown.borrow() {
        return None;
    }
    tokio::select! {
        biased;
        () = wait_shutdown(shutdown) => None,
        item = rx.recv() => item,
    }
}

fn reap_join_set(join_set: &mut JoinSet<()>) {
    while join_set.try_join_next().is_some() {}
}

async fn drain_join_set_until(join_set: &mut JoinSet<()>, drain_timeout: Duration) -> usize {
    if join_set.is_empty() {
        return 0;
    }
    let deadline = Instant::now() + drain_timeout;
    loop {
        if join_set.is_empty() {
            return 0;
        }
        match tokio::time::timeout_at(deadline, join_set.join_next()).await {
            Ok(Some(_)) => {}
            Ok(None) => return 0,
            Err(_) => {
                let remaining = join_set.len();
                join_set.shutdown().await;
                return remaining;
            }
        }
    }
}

async fn target_rotator_task(
    rotate_period: Duration,
    target_tx: watch::Sender<NodeId>,
    mut shutdown: watch::Receiver<bool>,
) -> usize {
    let mut interval = tokio::time::interval_at(Instant::now() + rotate_period, rotate_period);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            biased;
            () = wait_shutdown(&mut shutdown) => break,
            _ = interval.tick() => {
                let _ = target_tx.send(random_node_id());
            }
        }
    }
    0
}

async fn bootstrap_task<D, F, S, C>(
    ctx: PipelineCtx<D, F, S, C>,
    selector: Arc<VnodeSelector>,
    sem: Arc<Semaphore>,
    mut shutdown: watch::Receiver<bool>,
) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let mut join_set = JoinSet::new();

    'outer: loop {
        if *shutdown.borrow() {
            break;
        }

        ctx.metrics.inc_bootstrap_runs();
        let outcome = tokio::select! {
            biased;
            () = wait_shutdown(&mut shutdown) => break,
            res = ctx.dht.resolve_bootstrap() => res,
        };

        let mut next_delay = BOOTSTRAP_INTERVAL;
        match outcome {
            Err(err) => {
                tracing::warn!(%err, "bootstrap resolution failed; retrying in 15s");
                ctx.metrics.inc_bootstrap_errors();
                next_delay = BOOTSTRAP_RETRY_ON_ERR;
            }
            Ok(resolved) => {
                let mut targets = Vec::new();
                for &addr in &resolved.v4 {
                    for &vnode in selector.vnodes_for(IpFamily::V4) {
                        targets.push((vnode, addr));
                    }
                }
                for &addr in &resolved.v6 {
                    for &vnode in selector.vnodes_for(IpFamily::V6) {
                        targets.push((vnode, addr));
                    }
                }

                let has_targets = !targets.is_empty();
                let any_ok = Arc::new(AtomicBool::new(false));
                for (vnode, addr) in targets {
                    reap_join_set(&mut join_set);
                    let Some(permit) = acquire_permit_or_shutdown(&sem, &mut shutdown).await else {
                        break 'outer;
                    };
                    let dht = Arc::clone(&ctx.dht);
                    let ok_flag = Arc::clone(&any_ok);
                    join_set.spawn(async move {
                        let _permit = permit;
                        if dht.query_ping_on(vnode, addr).await.is_ok() {
                            ok_flag.store(true, Ordering::Release);
                        }
                    });
                }

                // Wait for this bootstrap wave before checking routing table state or sleeping.
                while !join_set.is_empty() {
                    let mut shutdown_triggered = false;
                    tokio::select! {
                        biased;
                        () = wait_shutdown(&mut shutdown) => {
                            shutdown_triggered = true;
                        }
                        _ = join_set.join_next() => {}
                    }
                    if shutdown_triggered {
                        break 'outer;
                    }
                }

                if has_targets && !any_ok.load(Ordering::Acquire) {
                    next_delay = BOOTSTRAP_RETRY_ON_ERR;
                }
            }
        }

        if !sleep_or_shutdown(next_delay, &mut shutdown).await {
            break;
        }
    }

    drain_join_set_until(&mut join_set, ctx.drain_timeout).await
}

async fn persisted_seed_task<D, F, S, C>(
    ctx: PipelineCtx<D, F, S, C>,
    selector: Arc<VnodeSelector>,
    sem: Arc<Semaphore>,
    mut shutdown: watch::Receiver<bool>,
) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let seeds = ctx.dht.initial_seed_nodes();
    if seeds.is_empty() {
        return 0;
    }

    let mut join_set = JoinSet::new();
    let mut pinged = 0usize;
    for addr in seeds {
        if *shutdown.borrow() {
            break;
        }
        reap_join_set(&mut join_set);

        let Some(vnode) = selector.select_round_robin(addr.family()) else {
            continue;
        };
        let Some(permit) = acquire_permit_or_shutdown(&sem, &mut shutdown).await else {
            break;
        };

        pinged += 1;
        let dht = Arc::clone(&ctx.dht);
        join_set.spawn(async move {
            let _permit = permit;
            let _ = dht.query_ping_on(vnode, addr).await;
        });
    }

    if pinged > 0 {
        tracing::debug!(seeds = pinged, "dispatched persisted DHT seed pings");
    }

    while !join_set.is_empty() {
        let mut shutdown_triggered = false;
        tokio::select! {
            biased;
            () = wait_shutdown(&mut shutdown) => {
                shutdown_triggered = true;
            }
            _ = join_set.join_next() => {}
        }
        if shutdown_triggered {
            break;
        }
    }

    drain_join_set_until(&mut join_set, ctx.drain_timeout).await
}

async fn ping_maintenance_task<D, F, S, C>(
    ctx: PipelineCtx<D, F, S, C>,
    sem: Arc<Semaphore>,
    mut shutdown: watch::Receiver<bool>,
) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let mut interval = tokio::time::interval_at(
        Instant::now() + PING_MAINTENANCE_INTERVAL,
        PING_MAINTENANCE_INTERVAL,
    );
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut join_set = JoinSet::new();

    loop {
        reap_join_set(&mut join_set);
        tokio::select! {
            biased;
            () = wait_shutdown(&mut shutdown) => break,
            _ = interval.tick() => {}
        }

        let candidates = tokio::select! {
            biased;
            () = wait_shutdown(&mut shutdown) => break,
            nodes = ctx.dht.stale_nodes(64) => nodes,
        };

        for RoutedNode { owner, node } in candidates {
            reap_join_set(&mut join_set);
            let Some(permit) = acquire_permit_or_shutdown(&sem, &mut shutdown).await else {
                return drain_join_set_until(&mut join_set, ctx.drain_timeout).await;
            };
            let dht = Arc::clone(&ctx.dht);
            join_set.spawn(async move {
                let _permit = permit;
                match dht.query_ping_on(owner, node.addr).await {
                    Err(RpcError::Timeout | RpcError::SendFailed(_)) => {
                        dht.record_failure_by_id(owner, node.id).await;
                    }
                    Ok(_)
                    | Err(
                        RpcError::RateLimited
                        | RpcError::TooManyInFlight
                        | RpcError::Shutdown
                        | RpcError::AddressFamilyMismatch { .. }
                        | RpcError::InvalidVirtualNode(_)
                        | RpcError::Remote(_),
                    ) => {}
                }
            });
        }
    }

    drain_join_set_until(&mut join_set, ctx.drain_timeout).await
}

#[allow(clippy::too_many_arguments)]
async fn find_node_task<D, F, S, C>(
    ctx: PipelineCtx<D, F, S, C>,
    selector: Arc<VnodeSelector>,
    discovered_filter: Arc<DiscoveredNodeFilter>,
    sem: Arc<Semaphore>,
    batch_limit: usize,
    target_rx: watch::Receiver<NodeId>,
    discovered_tx: mpsc::Sender<DiscoveredTarget>,
    mut shutdown: watch::Receiver<bool>,
) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let mut join_set = JoinSet::new();
    let mut pending: Vec<RoutedNode> = Vec::new();
    let batch_limit = batch_limit.max(1);

    loop {
        reap_join_set(&mut join_set);
        let Some(permit) = acquire_permit_or_shutdown(&sem, &mut shutdown).await else {
            break;
        };

        if pending.is_empty() {
            let candidates = tokio::select! {
                biased;
                () = wait_shutdown(&mut shutdown) => {
                    drop(permit);
                    break;
                }
                nodes = ctx.dht.find_node_candidates(batch_limit) => nodes,
            };
            if candidates.is_empty() {
                drop(permit);
                if !sleep_or_shutdown(EMPTY_CANDIDATE_BACKOFF, &mut shutdown).await {
                    break;
                }
                continue;
            }
            pending = candidates;
            pending.reverse();
        }

        let Some(RoutedNode { owner, node }) = pending.pop() else {
            drop(permit);
            continue;
        };
        let sought = *target_rx.borrow();
        let dht = Arc::clone(&ctx.dht);
        let sel = Arc::clone(&selector);
        let disc_filter = Arc::clone(&discovered_filter);
        let tx = discovered_tx.clone();
        let metrics = Arc::clone(&ctx.metrics);

        join_set.spawn(async move {
            let _permit = permit;
            match dht.query_find_node_on(owner, node.addr, sought).await {
                Ok(res) => push_discovered_nodes(&res, &*dht, &sel, &disc_filter, &tx, &metrics),
                Err(RpcError::Timeout | RpcError::SendFailed(_)) => {
                    dht.record_failure_by_id(owner, node.id).await;
                }
                Err(
                    RpcError::RateLimited
                    | RpcError::TooManyInFlight
                    | RpcError::Shutdown
                    | RpcError::AddressFamilyMismatch { .. }
                    | RpcError::InvalidVirtualNode(_)
                    | RpcError::Remote(_),
                ) => {}
            }
        });
    }

    drain_join_set_until(&mut join_set, ctx.drain_timeout).await
}

async fn ping_discovered_task<D, F, S, C>(
    ctx: PipelineCtx<D, F, S, C>,
    sem: Arc<Semaphore>,
    mut discovered_rx: mpsc::Receiver<DiscoveredTarget>,
    mut shutdown: watch::Receiver<bool>,
) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let mut join_set = JoinSet::new();

    loop {
        reap_join_set(&mut join_set);
        let Some(permit) = acquire_permit_or_shutdown(&sem, &mut shutdown).await else {
            break;
        };
        let Some(target) = recv_or_shutdown(&mut discovered_rx, &mut shutdown).await else {
            drop(permit);
            break;
        };

        let dht = Arc::clone(&ctx.dht);
        join_set.spawn(async move {
            let _permit = permit;
            let _ = dht.query_ping_on(target.vnode, target.addr).await;
        });
    }

    drain_join_set_until(&mut join_set, ctx.drain_timeout).await
}

struct SampleRpcSinks<'a> {
    selector: &'a VnodeSelector,
    discovered_filter: &'a DiscoveredNodeFilter,
    disc_tx: &'a mpsc::Sender<DiscoveredTarget>,
    tri_tx: &'a mpsc::Sender<DiscoveryItem>,
    metrics: &'a CrawlerMetrics,
}

#[allow(clippy::too_many_arguments)]
async fn sample_infohashes_task<D, F, S, C>(
    ctx: PipelineCtx<D, F, S, C>,
    selector: Arc<VnodeSelector>,
    discovered_filter: Arc<DiscoveredNodeFilter>,
    sem: Arc<Semaphore>,
    batch_limit: usize,
    target_rx: watch::Receiver<NodeId>,
    discovered_tx: mpsc::Sender<DiscoveredTarget>,
    triage_tx: mpsc::Sender<DiscoveryItem>,
    mut shutdown: watch::Receiver<bool>,
) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let mut join_set = JoinSet::new();
    let mut pending: Vec<RoutedNode> = Vec::new();
    let batch_limit = batch_limit.max(1);

    loop {
        reap_join_set(&mut join_set);
        let Some(permit) = acquire_permit_or_shutdown(&sem, &mut shutdown).await else {
            break;
        };

        if pending.is_empty() {
            let candidates = tokio::select! {
                biased;
                () = wait_shutdown(&mut shutdown) => {
                    drop(permit);
                    break;
                }
                nodes = ctx.dht.sample_candidates(batch_limit) => nodes,
            };
            if candidates.is_empty() {
                drop(permit);
                if !sleep_or_shutdown(EMPTY_CANDIDATE_BACKOFF, &mut shutdown).await {
                    break;
                }
                continue;
            }
            pending = candidates;
            pending.reverse();
        }

        let Some(routed) = pending.pop() else {
            drop(permit);
            continue;
        };
        let sought = *target_rx.borrow();
        let dht = Arc::clone(&ctx.dht);
        let sel = Arc::clone(&selector);
        let disc_filter = Arc::clone(&discovered_filter);
        let disc_tx = discovered_tx.clone();
        let tri_tx = triage_tx.clone();
        let metrics = Arc::clone(&ctx.metrics);
        let mut child_shutdown = shutdown.clone();

        join_set.spawn(async move {
            let _permit = permit;
            let result = dht
                .query_sample_infohashes_on(routed.owner, routed.node.addr, sought)
                .await;
            let sinks = SampleRpcSinks {
                selector: &sel,
                discovered_filter: &disc_filter,
                disc_tx: &disc_tx,
                tri_tx: &tri_tx,
                metrics: &metrics,
            };
            handle_sample_rpc(&*dht, routed, result, &sinks, &mut child_shutdown).await;
        });
    }

    drain_join_set_until(&mut join_set, ctx.drain_timeout).await
}

async fn handle_sample_rpc<D: CrawlerDht>(
    dht: &D,
    routed: RoutedNode,
    result: Result<KrpcResponse, RpcError>,
    sinks: &SampleRpcSinks<'_>,
    shutdown: &mut watch::Receiver<bool>,
) {
    let RoutedNode { owner, node } = routed;
    let SampleRpcSinks {
        selector,
        discovered_filter,
        disc_tx,
        tri_tx,
        metrics,
    } = *sinks;
    match result {
        Ok(res) => {
            push_discovered_nodes(&res, dht, selector, discovered_filter, disc_tx, metrics);
            match res.samples {
                None => {
                    dht.record_bep51_outcome(owner, node.id, Bep51Outcome::Unsupported)
                        .await;
                }
                Some(hashes) if hashes.is_empty() => {
                    dht.record_bep51_outcome(
                        owner,
                        node.id,
                        Bep51Outcome::Sampled {
                            remote_interval: res.interval,
                            new_hashes_found: 0,
                        },
                    )
                    .await;
                }
                Some(hashes) => {
                    metrics.add_samples_received(u64::try_from(hashes.len()).unwrap_or(u64::MAX));
                    let tracker = Arc::new(SampleBatchTracker {
                        owner,
                        id: node.id,
                        remote_interval: res.interval,
                        remaining: AtomicUsize::new(hashes.len()),
                        new_found: AtomicUsize::new(0),
                        had_triage_error: AtomicBool::new(false),
                    });
                    for hash in hashes {
                        let item = DiscoveryItem::Sampled {
                            hash,
                            source_vnode: owner,
                            source_node_addr: node.addr,
                            tracker: Arc::clone(&tracker),
                        };
                        if !send_with_shutdown(tri_tx, item, shutdown).await {
                            break;
                        }
                    }
                }
            }
        }
        Err(RpcError::Remote(krpc_err)) => {
            let outcome = if krpc_err.code == KrpcErrorCode::MethodUnknown {
                Bep51Outcome::Unsupported
            } else {
                Bep51Outcome::Sampled {
                    remote_interval: None,
                    new_hashes_found: 0,
                }
            };
            dht.record_bep51_outcome(owner, node.id, outcome).await;
        }
        Err(RpcError::Timeout | RpcError::SendFailed(_)) => {
            dht.record_failure_by_id(owner, node.id).await;
        }
        Err(
            RpcError::RateLimited
            | RpcError::TooManyInFlight
            | RpcError::Shutdown
            | RpcError::AddressFamilyMismatch { .. }
            | RpcError::InvalidVirtualNode(_),
        ) => {}
    }
}

async fn recv_opt<T>(rx: &mut Option<mpsc::Receiver<T>>) -> Option<T> {
    match rx.as_mut() {
        Some(receiver) => receiver.recv().await,
        None => std::future::pending().await,
    }
}

async fn passive_harvest_task(
    enabled: bool,
    passive: PassiveInputs,
    triage_tx: mpsc::Sender<DiscoveryItem>,
    metrics: Arc<CrawlerMetrics>,
    mut shutdown: watch::Receiver<bool>,
) -> usize {
    let mut passive_rx = Some(passive.announces);
    let mut passive_get_peers_rx = passive.get_peers;
    let dedup = PassiveHashDedup::new();

    while passive_rx.is_some() || passive_get_peers_rx.is_some() {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            biased;
            () = wait_shutdown(&mut shutdown) => break,
            maybe_ann = recv_opt(&mut passive_rx), if passive_rx.is_some() => {
                let Some(event) = maybe_ann else {
                    passive_rx = None;
                    continue;
                };
                match event {
                    PassiveEvent::AnnouncePeer {
                        info_hash,
                        peer,
                        vnode: _,
                    } => {
                        if !enabled {
                            continue;
                        }
                        metrics.inc_passive_announces_received();
                        let item = DiscoveryItem::DirectPeer {
                            hash: info_hash,
                            peer: peer.to_socket_addr(),
                        };
                        if !send_with_shutdown(&triage_tx, item, &mut shutdown).await {
                            break;
                        }
                    }
                }
            }
            maybe_gp = recv_opt(&mut passive_get_peers_rx), if passive_get_peers_rx.is_some() => {
                let Some(event) = maybe_gp else {
                    passive_get_peers_rx = None;
                    continue;
                };
                if !enabled {
                    continue;
                }
                let now = Instant::now().into_std();
                if dedup.should_forward(event.info_hash, now) {
                    match triage_tx.try_send(DiscoveryItem::PassiveGetPeers {
                        hash: event.info_hash,
                    }) {
                        Ok(()) => dedup.mark_forwarded(event.info_hash, now),
                        Err(mpsc::error::TrySendError::Full(_)) => {}
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                    }
                }
            }
        }
    }
    0
}

fn mark_error_trackers(
    items: Vec<DiscoveryItem>,
    completed_with_new: &mut Vec<Arc<SampleBatchTracker>>,
) {
    for item in items {
        if let DiscoveryItem::Sampled { tracker, .. } = item {
            tracker.had_triage_error.store(true, Ordering::Release);
            if tracker.remaining.fetch_sub(1, Ordering::AcqRel) == 1
                && tracker.new_found.load(Ordering::Acquire) > 0
            {
                completed_with_new.push(tracker);
            }
        }
    }
}

async fn report_completed_trackers<D: CrawlerDht>(dht: &D, trackers: Vec<Arc<SampleBatchTracker>>) {
    for tracker in trackers {
        let new_found = tracker.new_found.load(Ordering::Acquire);
        let had_err = tracker.had_triage_error.load(Ordering::Acquire);
        if had_err && new_found == 0 {
            continue;
        }
        dht.record_bep51_outcome(
            tracker.owner,
            tracker.id,
            Bep51Outcome::Sampled {
                remote_interval: tracker.remote_interval,
                new_hashes_found: new_found,
            },
        )
        .await;
    }
}

struct TriageChannels {
    rx: mpsc::Receiver<DiscoveryItem>,
    get_peers_tx: mpsc::Sender<GetPeersJob>,
    metadata_tx: mpsc::Sender<MetadataJob>,
    stats_flush_notify: Arc<Notify>,
}

async fn triage_task<D, F, S, C>(
    ctx: PipelineCtx<D, F, S, C>,
    batch_size: std::num::NonZeroUsize,
    batch_wait: Duration,
    mut channels: TriageChannels,
    mut shutdown: watch::Receiver<bool>,
) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let releaser: Arc<dyn Fn(DhtHash) + Send + Sync> = {
        let store = Arc::clone(&ctx.store);
        Arc::new(move |hash| {
            let _ = store.release_in_flight(hash);
        })
    };

    while let Some(items) =
        next_batch_until_shutdown(&mut channels.rx, batch_size, batch_wait, &mut shutdown).await
    {
        let hashes: Vec<DhtHash> = items.iter().map(DiscoveryItem::hash).collect();
        let triage_result = ctx.store.triage_batch(&hashes, ctx.clock.now_unix()).await;
        if ctx.store.stats_buffer_needs_flush() {
            channels.stats_flush_notify.notify_one();
        }
        match triage_result {
            Err(err) => {
                tracing::warn!(%err, batch_len = items.len(), "triage_batch failed");
                ctx.metrics.inc_triage_errors();
                let mut completed = Vec::new();
                mark_error_trackers(items, &mut completed);
                report_completed_trackers(&*ctx.dht, completed).await;
                if !sleep_or_shutdown(TRANSIENT_ERROR_BACKOFF, &mut shutdown).await {
                    break;
                }
            }
            Ok(decisions) if decisions.len() != items.len() => {
                tracing::error!(
                    expected = items.len(),
                    actual = decisions.len(),
                    "triage_batch returned mismatched decision count"
                );
                ctx.metrics.inc_triage_errors();
                for (hash, decision) in decisions {
                    if matches!(decision, TriageDecision::Fetch) {
                        let _ = ctx.store.release_in_flight(hash);
                    }
                }
                let mut completed = Vec::new();
                mark_error_trackers(items, &mut completed);
                report_completed_trackers(&*ctx.dht, completed).await;
            }
            Ok(decisions) => {
                let (dispatches, completed) =
                    materialize_triage_dispatches(items, decisions, &releaser, &ctx.metrics);
                report_completed_trackers(&*ctx.dht, completed).await;

                for dispatch in dispatches {
                    let sent = match dispatch {
                        TriageDispatch::GetPeers(job)
                            if matches!(job.origin, GetPeersOrigin::ClosestRoutingOnly) =>
                        {
                            if *shutdown.borrow() {
                                drop(job);
                                return 0;
                            }
                            match channels.get_peers_tx.try_send(job) {
                                Ok(()) => true,
                                Err(mpsc::error::TrySendError::Full(dropped_job)) => {
                                    drop(dropped_job);
                                    true
                                }
                                Err(mpsc::error::TrySendError::Closed(dropped_job)) => {
                                    drop(dropped_job);
                                    false
                                }
                            }
                        }
                        TriageDispatch::GetPeers(job) => {
                            send_with_shutdown(&channels.get_peers_tx, job, &mut shutdown).await
                        }
                        TriageDispatch::Metadata(job) => {
                            send_with_shutdown(&channels.metadata_tx, job, &mut shutdown).await
                        }
                    };
                    if !sent {
                        return 0;
                    }
                }
            }
        }
    }
    0
}

fn materialize_triage_dispatches(
    items: Vec<DiscoveryItem>,
    decisions: Vec<(DhtHash, TriageDecision)>,
    releaser: &Arc<dyn Fn(DhtHash) + Send + Sync>,
    metrics: &CrawlerMetrics,
) -> (Vec<TriageDispatch>, Vec<Arc<SampleBatchTracker>>) {
    // Synchronously materialize every InFlightTicket before any .await so
    // cancellation or shutdown can never leak an in-flight hash.
    let mut new_count: u64 = 0;
    let mut known_count: u64 = 0;
    let mut skipped_count: u64 = 0;
    let mut dispatches = Vec::new();
    let mut completed = Vec::new();

    for (item, (_hash, decision)) in items.into_iter().zip(decisions) {
        let hash = item.hash();
        match decision {
            TriageDecision::Fetch => {
                new_count += 1;
                let ticket = InFlightTicket::new(hash, Arc::clone(releaser));
                match item {
                    DiscoveryItem::Sampled {
                        source_vnode,
                        source_node_addr,
                        tracker,
                        ..
                    } => {
                        tracker.new_found.fetch_add(1, Ordering::AcqRel);
                        dispatches.push(TriageDispatch::GetPeers(GetPeersJob {
                            ticket,
                            origin: GetPeersOrigin::SampledNode {
                                vnode: source_vnode,
                                addr: source_node_addr,
                            },
                        }));
                        if tracker.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
                            completed.push(tracker);
                        }
                    }
                    DiscoveryItem::DirectPeer { peer, .. } => {
                        dispatches.push(TriageDispatch::Metadata(MetadataJob {
                            ticket,
                            peers: vec![peer],
                        }));
                    }
                    DiscoveryItem::PassiveGetPeers { .. } => {
                        dispatches.push(TriageDispatch::GetPeers(GetPeersJob {
                            ticket,
                            origin: GetPeersOrigin::ClosestRoutingOnly,
                        }));
                    }
                }
            }
            TriageDecision::SkipKnown(_) => {
                known_count += 1;
                if let DiscoveryItem::Sampled { tracker, .. } = item
                    && tracker.remaining.fetch_sub(1, Ordering::AcqRel) == 1
                {
                    completed.push(tracker);
                }
            }
            TriageDecision::SkipInFlight
            | TriageDecision::SkipBanned
            | TriageDecision::SkipCoolingDown { .. } => {
                skipped_count += 1;
                if let DiscoveryItem::Sampled { tracker, .. } = item
                    && tracker.remaining.fetch_sub(1, Ordering::AcqRel) == 1
                {
                    completed.push(tracker);
                }
            }
        }
    }

    metrics.add_triaged_new(new_count);
    metrics.add_triaged_known(known_count);
    metrics.add_triaged_skipped(skipped_count);

    (dispatches, completed)
}

struct GetPeersChannels {
    rx: mpsc::Receiver<GetPeersJob>,
    discovered_tx: mpsc::Sender<DiscoveredTarget>,
    metadata_tx: mpsc::Sender<MetadataJob>,
    failed_tx: mpsc::Sender<InFlightTicket>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EmptyAttemptOutcome {
    TransientOnly,
    FailedRpc,
    RespondedEmpty,
}

impl EmptyAttemptOutcome {
    const fn merge(self, next: Self) -> Self {
        match (self, next) {
            (Self::RespondedEmpty, _) | (_, Self::RespondedEmpty) => Self::RespondedEmpty,
            (Self::FailedRpc, _) | (_, Self::FailedRpc) => Self::FailedRpc,
            (Self::TransientOnly, Self::TransientOnly) => Self::TransientOnly,
        }
    }
}

fn merge_dialable_peers(
    raw_peers: &[SocketAddr],
    selector: &VnodeSelector,
    max_peers: usize,
    seen: &mut HashSet<SocketAddr>,
    out: &mut Vec<SocketAddr>,
) -> usize {
    if out.len() >= max_peers {
        return 0;
    }
    let mut added = 0usize;
    for &raw in raw_peers {
        let Ok(canonical) = bt_metainfo::canonicalize_and_validate_peer_addr(raw) else {
            continue;
        };
        let family = match canonical {
            SocketAddr::V4(_) => IpFamily::V4,
            SocketAddr::V6(_) => IpFamily::V6,
        };
        if selector.vnodes_for(family).is_empty() {
            continue;
        }
        if seen.insert(canonical) {
            out.push(canonical);
            added += 1;
            if out.len() >= max_peers {
                break;
            }
        }
    }
    added
}

fn select_fanout_candidates(
    hash: DhtHash,
    exclude_source: Option<CanonicalAddr>,
    initial_reply: Option<&KrpcResponse>,
    routing_closest: &[RoutedNode],
    selector: &VnodeSelector,
    limit: usize,
) -> Vec<(VirtualNodeId, CanonicalAddr)> {
    if limit == 0 {
        return Vec::new();
    }

    let target = NodeId::new(*hash.as_bytes());
    let mut pool: Vec<(u8, NodeId, VirtualNodeId, CanonicalAddr)> = Vec::new();

    if let Some(reply) = initial_reply {
        for node in &reply.nodes {
            let addr = CanonicalAddr::from_v4(node.addr());
            if exclude_source != Some(addr)
                && addr.is_routable_peer()
                && let Some(vnode) = selector.select_round_robin(addr.family())
            {
                pool.push((0, node.id(), vnode, addr));
            }
        }
        for node in &reply.nodes6 {
            let addr = canonicalize_socket_addr(SocketAddr::V6(node.addr()));
            if exclude_source != Some(addr)
                && addr.is_routable_peer()
                && let Some(vnode) = selector.select_round_robin(addr.family())
            {
                pool.push((0, node.id(), vnode, addr));
            }
        }
    }

    for rn in routing_closest {
        let addr = rn.node.addr;
        if exclude_source != Some(addr)
            && addr.is_routable_peer()
            && !selector.vnodes_for(addr.family()).is_empty()
        {
            pool.push((1, rn.node.id, rn.owner, addr));
        }
    }

    pool.sort_unstable_by_key(|&(priority, id, _, addr)| {
        (target.xor_distance(&id), priority, addr)
    });

    let mut seen = HashSet::with_capacity(limit.min(pool.len()));
    let mut out = Vec::with_capacity(limit.min(pool.len()));
    for (_, _, vnode, addr) in pool {
        if seen.insert(addr) {
            out.push((vnode, addr));
            if out.len() >= limit {
                break;
            }
        }
    }
    out
}

struct GetPeersWorkerCtx<D> {
    dht: Arc<D>,
    metrics: Arc<CrawlerMetrics>,
    selector: Arc<VnodeSelector>,
    discovered_filter: Arc<DiscoveredNodeFilter>,
    max_peers: usize,
    disc_tx: mpsc::Sender<DiscoveredTarget>,
}

impl<D> Clone for GetPeersWorkerCtx<D> {
    fn clone(&self) -> Self {
        Self {
            dht: Arc::clone(&self.dht),
            metrics: Arc::clone(&self.metrics),
            selector: Arc::clone(&self.selector),
            discovered_filter: Arc::clone(&self.discovered_filter),
            max_peers: self.max_peers,
            disc_tx: self.disc_tx.clone(),
        }
    }
}

struct PeerAccumulator {
    seen: HashSet<SocketAddr>,
    peers: Vec<SocketAddr>,
    max_peers: usize,
}

impl PeerAccumulator {
    fn new(max_peers: usize) -> Self {
        Self {
            seen: HashSet::with_capacity(max_peers),
            peers: Vec::with_capacity(max_peers),
            max_peers,
        }
    }
}

async fn handle_get_peers_rpc_outcome<D: CrawlerDht>(
    worker: &GetPeersWorkerCtx<D>,
    vnode: VirtualNodeId,
    addr: CanonicalAddr,
    res: Result<KrpcResponse, RpcError>,
    acc: &mut PeerAccumulator,
) -> (EmptyAttemptOutcome, Option<KrpcResponse>, usize, bool) {
    match res {
        Ok(reply) => {
            push_discovered_nodes(
                &reply,
                &*worker.dht,
                &worker.selector,
                &worker.discovered_filter,
                &worker.disc_tx,
                &worker.metrics,
            );
            let added = merge_dialable_peers(
                &reply.values,
                &worker.selector,
                acc.max_peers,
                &mut acc.seen,
                &mut acc.peers,
            );
            (
                EmptyAttemptOutcome::RespondedEmpty,
                Some(reply),
                added,
                false,
            )
        }
        Err(RpcError::Timeout | RpcError::SendFailed(_)) => {
            worker.dht.record_failure_by_addr(vnode, addr).await;
            (EmptyAttemptOutcome::FailedRpc, None, 0, false)
        }
        Err(RpcError::Remote(_)) => (EmptyAttemptOutcome::FailedRpc, None, 0, false),
        Err(RpcError::Shutdown) => (EmptyAttemptOutcome::TransientOnly, None, 0, true),
        Err(
            RpcError::RateLimited
            | RpcError::TooManyInFlight
            | RpcError::AddressFamilyMismatch { .. }
            | RpcError::InvalidVirtualNode(_),
        ) => (EmptyAttemptOutcome::TransientOnly, None, 0, false),
    }
}

async fn wait_optional_sleep(sleep: &mut Option<Pin<Box<tokio::time::Sleep>>>) {
    match sleep.as_mut() {
        Some(s) => s.as_mut().await,
        None => std::future::pending().await,
    }
}

async fn run_get_peers_fanout<D: CrawlerDht>(
    worker: &GetPeersWorkerCtx<D>,
    child_shutdown: &mut watch::Receiver<bool>,
    hash: DhtHash,
    exclude_source: Option<CanonicalAddr>,
    initial_reply: Option<&KrpcResponse>,
    outcome: &mut EmptyAttemptOutcome,
    acc: &mut PeerAccumulator,
) -> bool {
    let target_id = NodeId::new(*hash.as_bytes());
    let routing_closest = tokio::select! {
        biased;
        () = wait_shutdown(child_shutdown) => return true,
        nodes = worker.dht.closest_nodes(target_id, GET_PEERS_FANOUT_EXTRA_NODES + 1) => nodes,
    };

    if *child_shutdown.borrow() {
        return true;
    }

    let candidates = select_fanout_candidates(
        hash,
        exclude_source,
        initial_reply,
        &routing_closest,
        &worker.selector,
        GET_PEERS_FANOUT_EXTRA_NODES,
    );
    if candidates.is_empty() {
        return false;
    }

    let mut fanout_set = JoinSet::new();
    for (vnode, addr) in candidates {
        worker.metrics.inc_get_peers_fanout_queries();
        let dht_ref = Arc::clone(&worker.dht);
        fanout_set.spawn(async move {
            let res = dht_ref.query_get_peers_on(vnode, addr, hash).await;
            (vnode, addr, res)
        });
    }

    let fast_exit_target = worker.max_peers.min(GET_PEERS_FANOUT_FAST_EXIT_PEERS);
    let mut grace_sleep: Option<Pin<Box<tokio::time::Sleep>>> = None;
    let mut cancelled_by_shutdown = false;
    loop {
        if *child_shutdown.borrow() {
            cancelled_by_shutdown = true;
            break;
        }
        tokio::select! {
            biased;
            () = wait_shutdown(child_shutdown) => {
                cancelled_by_shutdown = true;
                break;
            }
            () = wait_optional_sleep(&mut grace_sleep) => {
                break;
            }
            joined = fanout_set.join_next() => {
                let Some(res_join) = joined else {
                    break;
                };
                let Ok((vnode, addr, rpc_res)) = res_join else {
                    continue;
                };
                let (next_outcome, _reply, added, hit_shutdown) =
                    handle_get_peers_rpc_outcome(worker, vnode, addr, rpc_res, acc).await;
                *outcome = outcome.merge(next_outcome);
                if added > 0 {
                    worker.metrics.add_get_peers_fanout_peers_found(
                        u64::try_from(added).unwrap_or(u64::MAX),
                    );
                }
                if hit_shutdown {
                    cancelled_by_shutdown = true;
                    break;
                }
                if acc.peers.len() >= fast_exit_target || fanout_set.is_empty() {
                    break;
                }
                if !acc.peers.is_empty() && grace_sleep.is_none() {
                    grace_sleep = Some(Box::pin(tokio::time::sleep(GET_PEERS_FANOUT_GRACE_WINDOW)));
                }
            }
        }
    }
    drop(fanout_set);
    cancelled_by_shutdown
}

async fn process_get_peers_job<D: CrawlerDht>(
    worker: GetPeersWorkerCtx<D>,
    meta_tx: mpsc::Sender<MetadataJob>,
    fail_tx: mpsc::Sender<InFlightTicket>,
    mut child_shutdown: watch::Receiver<bool>,
    job: GetPeersJob,
) {
    let hash = job.ticket.hash();
    let mut acc = PeerAccumulator::new(worker.max_peers);

    let (mut outcome, initial_reply, exclude_source, mut cancelled_by_shutdown) = match job.origin {
        GetPeersOrigin::SampledNode { vnode, addr } => {
            let init_res = worker.dht.query_get_peers_on(vnode, addr, hash).await;
            let (outcome, initial_reply, _added, initial_shutdown) =
                handle_get_peers_rpc_outcome(&worker, vnode, addr, init_res, &mut acc).await;
            (
                outcome,
                initial_reply,
                Some(addr),
                initial_shutdown || *child_shutdown.borrow(),
            )
        }
        GetPeersOrigin::ClosestRoutingOnly => (
            EmptyAttemptOutcome::TransientOnly,
            None,
            None,
            *child_shutdown.borrow(),
        ),
    };

    let min_peers_target = worker.max_peers.min(GET_PEERS_MIN_PEERS_BEFORE_FANOUT);

    if acc.peers.len() < min_peers_target && !cancelled_by_shutdown {
        cancelled_by_shutdown = run_get_peers_fanout(
            &worker,
            &mut child_shutdown,
            hash,
            exclude_source,
            initial_reply.as_ref(),
            &mut outcome,
            &mut acc,
        )
        .await;
    }

    if cancelled_by_shutdown {
        drop(job.ticket);
    } else if !acc.peers.is_empty() {
        worker.metrics.inc_get_peers_ok();
        let _ = send_with_shutdown(
            &meta_tx,
            MetadataJob {
                ticket: job.ticket,
                peers: acc.peers,
            },
            &mut child_shutdown,
        )
        .await;
    } else {
        match outcome {
            EmptyAttemptOutcome::RespondedEmpty => {
                worker.metrics.inc_get_peers_empty();
                let _ = fail_tx.send(job.ticket).await;
            }
            EmptyAttemptOutcome::FailedRpc => {
                let _ = fail_tx.send(job.ticket).await;
            }
            EmptyAttemptOutcome::TransientOnly => {
                drop(job.ticket);
            }
        }
    }
}

async fn get_peers_task<D, F, S, C>(
    ctx: PipelineCtx<D, F, S, C>,
    selector: Arc<VnodeSelector>,
    discovered_filter: Arc<DiscoveredNodeFilter>,
    max_peers_per_torrent: NonZeroUsize,
    sem: Arc<Semaphore>,
    mut channels: GetPeersChannels,
    mut shutdown: watch::Receiver<bool>,
) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let mut join_set = JoinSet::new();
    let worker_base = GetPeersWorkerCtx {
        dht: Arc::clone(&ctx.dht),
        metrics: Arc::clone(&ctx.metrics),
        selector,
        discovered_filter,
        max_peers: max_peers_per_torrent.get(),
        disc_tx: channels.discovered_tx,
    };

    loop {
        reap_join_set(&mut join_set);
        let Some(permit) = acquire_permit_or_shutdown(&sem, &mut shutdown).await else {
            break;
        };
        let Some(job) = recv_or_shutdown(&mut channels.rx, &mut shutdown).await else {
            drop(permit);
            break;
        };

        let worker = worker_base.clone();
        let meta_tx = channels.metadata_tx.clone();
        let fail_tx = channels.failed_tx.clone();
        let child_shutdown = shutdown.clone();

        join_set.spawn(async move {
            let _permit = permit;
            process_get_peers_job(worker, meta_tx, fail_tx, child_shutdown, job).await;
        });
    }

    drain_join_set_until(&mut join_set, ctx.drain_timeout).await
}

struct MetadataSinks {
    persist: mpsc::Sender<PersistJob>,
    failed: mpsc::Sender<InFlightTicket>,
    banned: mpsc::Sender<InFlightTicket>,
}

async fn metadata_fetch_task<D, F, S, C>(
    ctx: PipelineCtx<D, F, S, C>,
    filter_cfg: FilterConfigResolved,
    sem: Arc<Semaphore>,
    mut metadata_rx: mpsc::Receiver<MetadataJob>,
    sinks: MetadataSinks,
    mut shutdown: watch::Receiver<bool>,
) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let mut join_set = JoinSet::new();

    loop {
        reap_join_set(&mut join_set);
        let Some(permit) = acquire_permit_or_shutdown(&sem, &mut shutdown).await else {
            break;
        };
        let Some(job) = recv_or_shutdown(&mut metadata_rx, &mut shutdown).await else {
            drop(permit);
            break;
        };

        let fetcher = Arc::clone(&ctx.fetcher);
        let clock = Arc::clone(&ctx.clock);
        let metrics = Arc::clone(&ctx.metrics);
        let filter_cfg = filter_cfg.clone();
        let pers_tx = sinks.persist.clone();
        let fail_tx = sinks.failed.clone();
        let ban_tx = sinks.banned.clone();

        join_set.spawn(async move {
            let _permit = permit;
            let hash = job.ticket.hash();
            match fetcher.fetch(hash, &job.peers).await {
                FetchOutcome::Success { torrent, .. } => {
                    metrics.inc_metadata_fetched();
                    match evaluate_filter(&torrent, &filter_cfg) {
                        FilterOutcome::Accept => {
                            let peer_count = u32::try_from(job.peers.len()).unwrap_or(u32::MAX);
                            match NewTorrentRecord::from_parsed_torrent(
                                &torrent,
                                clock.now_unix(),
                                peer_count,
                            ) {
                                Ok(record) => {
                                    let _ = pers_tx
                                        .send(PersistJob {
                                            ticket: job.ticket,
                                            record,
                                        })
                                        .await;
                                }
                                Err(err) => {
                                    tracing::warn!(%hash, %err, "NewTorrentRecord validation failed");
                                    metrics.inc_invalid_record_errors();
                                    let _ = ban_tx.send(job.ticket).await;
                                }
                            }
                        }
                        FilterOutcome::Reject(reason) => {
                            match reason {
                                FilterRejectReason::Private => metrics.inc_filter_rejected_private(),
                                FilterRejectReason::NameTooShort => {
                                    metrics.inc_filter_rejected_name_short();
                                }
                                FilterRejectReason::TotalSizeTooSmall => {
                                    metrics.inc_filter_rejected_size_small();
                                }
                            }
                            let _ = ban_tx.send(job.ticket).await;
                        }
                    }
                }
                FetchOutcome::InvalidMetainfo { .. } => {
                    metrics.inc_metadata_failed();
                    let _ = ban_tx.send(job.ticket).await;
                }
                FetchOutcome::RateLimited { .. } => {
                    metrics.inc_metadata_rate_limited();
                    drop(job.ticket);
                }
                FetchOutcome::NoUsablePeers | FetchOutcome::Failed { .. } => {
                    metrics.inc_metadata_failed();
                    let _ = fail_tx.send(job.ticket).await;
                }
            }
        });
    }

    drain_join_set_until(&mut join_set, ctx.drain_timeout).await
}

async fn persist_task<D, F, S, C>(
    ctx: PipelineCtx<D, F, S, C>,
    batch_size: std::num::NonZeroUsize,
    batch_wait: Duration,
    mut persist_rx: mpsc::Receiver<PersistJob>,
    mut shutdown: watch::Receiver<bool>,
) where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    while let Some(batch) = next_batch(&mut persist_rx, batch_size, batch_wait).await {
        let (tickets, records): (Vec<_>, Vec<_>) =
            batch.into_iter().map(|j| (j.ticket, j.record)).unzip();
        match ctx.store.persist_batch(&records).await {
            Ok(outcome) => {
                for ticket in tickets {
                    let _ = ticket.disarm();
                }
                ctx.metrics.add_torrents_persisted(
                    u64::try_from(outcome.inserted.len()).unwrap_or(u64::MAX),
                );
            }
            Err(err) => {
                tracing::warn!(%err, batch_len = records.len(), "persist_batch failed");
                ctx.metrics.inc_persist_errors();
                drop(tickets);
                if !*shutdown.borrow() {
                    let _ = sleep_or_shutdown(TRANSIENT_ERROR_BACKOFF, &mut shutdown).await;
                }
            }
        }
    }
}

async fn failed_task<D, F, S, C>(
    ctx: PipelineCtx<D, F, S, C>,
    batch_size: std::num::NonZeroUsize,
    batch_wait: Duration,
    backoff: BackoffPolicy,
    mut failed_rx: mpsc::Receiver<InFlightTicket>,
    mut shutdown: watch::Receiver<bool>,
) where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    while let Some(tickets) = next_batch(&mut failed_rx, batch_size, batch_wait).await {
        let hashes: Vec<DhtHash> = tickets.iter().map(InFlightTicket::hash).collect();
        match ctx
            .store
            .record_fetch_failed_batch(&hashes, &backoff, ctx.clock.now_unix())
            .await
        {
            Ok(()) => {
                for ticket in tickets {
                    let _ = ticket.disarm();
                }
            }
            Err(err) => {
                tracing::warn!(%err, batch_len = hashes.len(), "record_fetch_failed_batch failed");
                ctx.metrics.inc_failed_batch_errors();
                drop(tickets);
                if !*shutdown.borrow() {
                    let _ = sleep_or_shutdown(TRANSIENT_ERROR_BACKOFF, &mut shutdown).await;
                }
            }
        }
    }
}

async fn banned_task<D, F, S, C>(
    ctx: PipelineCtx<D, F, S, C>,
    batch_size: std::num::NonZeroUsize,
    batch_wait: Duration,
    mut banned_rx: mpsc::Receiver<InFlightTicket>,
    mut shutdown: watch::Receiver<bool>,
) where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    while let Some(tickets) = next_batch(&mut banned_rx, batch_size, batch_wait).await {
        let hashes: Vec<DhtHash> = tickets.iter().map(InFlightTicket::hash).collect();
        match ctx
            .store
            .record_banned_batch(&hashes, ctx.clock.now_unix())
            .await
        {
            Ok(()) => {
                for ticket in tickets {
                    let _ = ticket.disarm();
                }
            }
            Err(err) => {
                tracing::warn!(%err, batch_len = hashes.len(), "record_banned_batch failed");
                ctx.metrics.inc_banned_batch_errors();
                drop(tickets);
                if !*shutdown.borrow() {
                    let _ = sleep_or_shutdown(TRANSIENT_ERROR_BACKOFF, &mut shutdown).await;
                }
            }
        }
    }
}

async fn run_housekeeping_stats_flush<D, F, S, C>(ctx: &PipelineCtx<D, F, S, C>) -> bool
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    match ctx.store.flush_stats().await {
        Ok(flushed) => {
            ctx.metrics
                .add_stats_flushed(u64::try_from(flushed).unwrap_or(u64::MAX));
            true
        }
        Err(err) => {
            tracing::warn!(%err, "housekeeping flush_stats failed");
            ctx.metrics.inc_stats_flush_errors();
            false
        }
    }
}

async fn housekeeping_task<D, F, S, C>(
    ctx: PipelineCtx<D, F, S, C>,
    stats_flush_interval: Duration,
    wal_checkpoint_interval: Duration,
    stats_flush_notify: Arc<Notify>,
    mut shutdown: watch::Receiver<bool>,
) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let mut stats_interval =
        tokio::time::interval_at(Instant::now() + stats_flush_interval, stats_flush_interval);
    stats_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let mut ckpt_interval = tokio::time::interval_at(
        Instant::now() + wal_checkpoint_interval,
        wal_checkpoint_interval,
    );
    ckpt_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            biased;
            () = wait_shutdown(&mut shutdown) => break,
            _ = ckpt_interval.tick() => {
                if let Err(err) = ctx.store.wal_checkpoint_passive().await {
                    tracing::warn!(%err, "housekeeping wal_checkpoint_passive failed");
                    ctx.metrics.inc_wal_checkpoint_errors();
                }
            }
            () = stats_flush_notify.notified() => {
                if !ctx.store.stats_buffer_needs_flush() {
                    continue;
                }
                if run_housekeeping_stats_flush(&ctx).await {
                    stats_interval.reset();
                } else if !sleep_or_shutdown(TRANSIENT_ERROR_BACKOFF, &mut shutdown).await {
                    break;
                }
            }
            _ = stats_interval.tick() => {
                let _ = run_housekeeping_stats_flush(&ctx).await;
            }
        }
    }
    0
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet, VecDeque};
    use std::io;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
    use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
    use std::path::PathBuf;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicU64;

    use bt_config::{
        ApiConfigResolved, BackoffMultiplier, CrawlerConfigResolved, DhtConfigResolved,
        FjallConfigResolved, IpFamilies, Ipv4DhtEndpoint, Ipv6DhtEndpoint, LogLevel,
        LoggingConfigResolved, MemorySizeMb, MetadataSizeLimit, MetainfoConfigResolved,
        PeerTransports, PositiveF64, RateLimit, SqliteConfigResolved, SqlitePageSize,
        SqliteSynchronous, StorageConfigResolved, TcpTransportConfig, TriageCacheConfigResolved,
    };
    use bt_dht::{Bep51Support, BootstrapOutcome, DhtError, NodeSnapshot};
    use bt_metainfo::TransportKind;
    use bt_protocol::infohash::{InfoHash, InfoHashV1, InfoHashV2};
    use bt_protocol::krpc::{CompactNodeV4, CompactNodeV6, KrpcError};
    use bt_protocol::metainfo::{MetainfoError, ParsedTorrent, TorrentFilesLayout};
    use bt_store::{PersistBatchOutcome, TorrentId};

    use super::*;

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("non-zero")
    }

    fn test_rate_limit() -> RateLimit {
        RateLimit::new(
            PositiveF64::new(100.0, "rps").unwrap(),
            NonZeroU32::new(100).unwrap(),
        )
    }

    fn test_config() -> ResolvedConfig {
        let root = PathBuf::from("/tmp/bt-crawler-test");
        ResolvedConfig {
            storage: StorageConfigResolved {
                data_dir: root.clone(),
                metadata_db_path: root.join("metadata.db"),
                derived_dir: root.join("derived"),
                search_index_dir: root.join("search_index"),
                sqlite: SqliteConfigResolved {
                    page_size: SqlitePageSize::B4096,
                    synchronous: SqliteSynchronous::Full,
                    persist_batch_size: nz(4),
                    persist_batch_interval: Duration::from_millis(50),
                    wal_checkpoint_interval: Duration::from_secs(300),
                },
                fjall: FjallConfigResolved {
                    cache_size: MemorySizeMb::new(16, "cache_mb").unwrap(),
                    write_buffer_size: MemorySizeMb::new(16, "wb_mb").unwrap(),
                    compaction_workers: nz(1),
                    stats_flush_interval: Duration::from_secs(300),
                },
                triage_cache: TriageCacheConfigResolved {
                    memory_size: MemorySizeMb::new(1, "triage_mb").unwrap(),
                },
            },
            dht: DhtConfigResolved {
                ip_families: IpFamilies::DualStack {
                    v4: Ipv4DhtEndpoint::default(),
                    v6: Ipv6DhtEndpoint::default(),
                },
                virtual_nodes_per_family: NonZeroU16::new(1).unwrap(),
                enable_bep42: true,
                bootstrap_nodes: Vec::new(),
                k_bucket_size: nz(8),
                max_nodes_per_family: nz(100),
                query_timeout: Duration::from_secs(2),
                outbound_per_ip_limit: test_rate_limit(),
                inbound_global_limit: test_rate_limit(),
                inbound_per_ip_limit: test_rate_limit(),
                bep51_interval_clamp: Duration::from_secs(60),
                bep51_zero_yield_backoff: Duration::from_secs(60),
                find_node_target_rotate: Duration::from_secs(10),
                enable_incoming_announce_harvesting: true,
                node_persistence: bt_config::NodePersistenceConfig::Disabled,
            },
            metainfo: MetainfoConfigResolved {
                transports: PeerTransports::TcpOnly(TcpTransportConfig {
                    connect_timeout: Duration::from_secs(2),
                }),
                fetch_timeout: Duration::from_secs(2),
                max_metadata_size: MetadataSizeLimit::new(1024 * 1024).unwrap(),
                hedged_peers_in_flight: nz(2),
                max_peers_per_torrent: nz(8),
                per_ip_limit: test_rate_limit(),
            },
            crawler: CrawlerConfigResolved {
                find_node_concurrency: nz(4),
                sample_concurrency: nz(4),
                get_peers_concurrency: nz(4),
                metadata_fetch_concurrency: nz(4),
                channel_capacity: nz(64),
                triage_batch_size: nz(4),
                triage_batch_wait: Duration::from_millis(20),
                failed_hash_backoff: BackoffPolicy::new(
                    Duration::from_secs(60),
                    Duration::from_secs(3600),
                    BackoffMultiplier::new(2.0, "mult").unwrap(),
                    NonZeroU32::new(5).unwrap(),
                )
                .unwrap(),
                filter: FilterConfigResolved {
                    max_files_per_torrent: 50,
                    min_name_length: 2,
                    min_total_size_bytes: 100,
                    reject_invalid_utf8: false,
                    enable_bep47_padding_filter: true,
                    allow_private: false,
                },
            },
            api: ApiConfigResolved::Disabled,
            logging: LoggingConfigResolved {
                level: LogLevel::Info,
                json_format: false,
            },
            search: bt_config::SearchConfigResolved::Disabled,
        }
    }

    fn empty_krpc_response(id: NodeId) -> KrpcResponse {
        KrpcResponse {
            id,
            token: None,
            nodes: Vec::new(),
            nodes6: Vec::new(),
            values: Vec::new(),
            samples: None,
            interval: None,
            num: None,
        }
    }

    fn make_routed_node(vnode: VirtualNodeId, id_byte: u8, addr: CanonicalAddr) -> RoutedNode {
        let now = std::time::Instant::now();
        RoutedNode {
            owner: vnode,
            node: NodeSnapshot {
                id: NodeId::new([id_byte; 20]),
                addr,
                bep42_verified: true,
                bep51_support: Bep51Support::Unknown,
                last_responded_at: now,
                next_sample_at: now,
                consecutive_failures: 0,
            },
        }
    }

    type AdmitFilterFn = Arc<dyn Fn(VirtualNodeId, NodeId, CanonicalAddr) -> bool + Send + Sync>;

    #[derive(Default)]
    struct FakeDhtState {
        vnodes: Vec<VirtualNodeId>,
        sample_candidates: VecDeque<RoutedNode>,
        find_node_candidates: VecDeque<RoutedNode>,
        stale_nodes: VecDeque<RoutedNode>,
        sample_responses: HashMap<(VirtualNodeId, CanonicalAddr), Result<KrpcResponse, RpcError>>,
        find_node_responses:
            HashMap<(VirtualNodeId, CanonicalAddr), Result<KrpcResponse, RpcError>>,
        get_peers_responses:
            HashMap<(VirtualNodeId, CanonicalAddr, DhtHash), Result<KrpcResponse, RpcError>>,
        ping_responses: HashMap<(VirtualNodeId, CanonicalAddr), Result<KrpcResponse, RpcError>>,
        pings_called: Vec<(VirtualNodeId, CanonicalAddr)>,
        get_peers_called: Vec<(VirtualNodeId, CanonicalAddr, DhtHash)>,
        bep51_outcomes: Vec<(VirtualNodeId, NodeId, Bep51Outcome)>,
        failures_by_id: Vec<(VirtualNodeId, NodeId)>,
        failures_by_addr: Vec<(VirtualNodeId, CanonicalAddr)>,
        ping_delay: Option<Duration>,
        seed_nodes: Vec<CanonicalAddr>,
        bootstrap_outcome: BootstrapOutcome,
        ping_delays: HashMap<CanonicalAddr, Duration>,
        ping_started_tx: HashMap<CanonicalAddr, tokio::sync::oneshot::Sender<()>>,
        closest_nodes: Vec<RoutedNode>,
        get_peers_delays: HashMap<(VirtualNodeId, CanonicalAddr, DhtHash), Duration>,
        get_peers_started_tx:
            HashMap<(VirtualNodeId, CanonicalAddr, DhtHash), tokio::sync::oneshot::Sender<()>>,
        admit_filter: Option<AdmitFilterFn>,
        admits_called: Vec<(VirtualNodeId, NodeId, CanonicalAddr)>,
    }

    #[derive(Default)]
    struct FakeCrawlerDht {
        state: Mutex<FakeDhtState>,
    }

    impl FakeCrawlerDht {
        fn with_vnodes(vnodes: Vec<VirtualNodeId>) -> Self {
            let dht = Self::default();
            dht.state.lock().unwrap().vnodes = vnodes;
            dht
        }
    }

    impl CrawlerDht for FakeCrawlerDht {
        fn vnodes(&self) -> Vec<VirtualNodeId> {
            self.state.lock().unwrap().vnodes.clone()
        }

        fn initial_seed_nodes(&self) -> Vec<CanonicalAddr> {
            self.state.lock().unwrap().seed_nodes.clone()
        }

        fn resolve_bootstrap(&self) -> impl Future<Output = Result<BootstrapOutcome, DhtError>> {
            let outcome = self.state.lock().unwrap().bootstrap_outcome.clone();
            std::future::ready(Ok(outcome))
        }

        async fn query_ping_on(
            &self,
            vnode: VirtualNodeId,
            target: CanonicalAddr,
        ) -> Result<KrpcResponse, RpcError> {
            let (resp, delay, started_tx) = {
                let mut g = self.state.lock().unwrap();
                g.pings_called.push((vnode, target));
                let r = g
                    .ping_responses
                    .remove(&(vnode, target))
                    .unwrap_or_else(|| Ok(empty_krpc_response(NodeId::new([1; 20]))));
                let d = g.ping_delays.get(&target).copied().or(g.ping_delay);
                let tx = g.ping_started_tx.remove(&target);
                (r, d, tx)
            };
            if let Some(tx) = started_tx {
                let _ = tx.send(());
            }
            if let Some(d) = delay {
                tokio::time::sleep(d).await;
            }
            resp
        }

        fn query_find_node_on(
            &self,
            vnode: VirtualNodeId,
            target: CanonicalAddr,
            _sought: NodeId,
        ) -> impl Future<Output = Result<KrpcResponse, RpcError>> {
            let mut g = self.state.lock().unwrap();
            std::future::ready(
                g.find_node_responses
                    .remove(&(vnode, target))
                    .unwrap_or_else(|| Ok(empty_krpc_response(NodeId::new([2; 20])))),
            )
        }

        async fn query_get_peers_on(
            &self,
            vnode: VirtualNodeId,
            target: CanonicalAddr,
            info_hash: DhtHash,
        ) -> Result<KrpcResponse, RpcError> {
            let (resp, delay, started_tx) = {
                let mut g = self.state.lock().unwrap();
                g.get_peers_called.push((vnode, target, info_hash));
                let r = g
                    .get_peers_responses
                    .remove(&(vnode, target, info_hash))
                    .unwrap_or_else(|| Ok(empty_krpc_response(NodeId::new([3; 20]))));
                let d = g.get_peers_delays.get(&(vnode, target, info_hash)).copied();
                let tx = g.get_peers_started_tx.remove(&(vnode, target, info_hash));
                (r, d, tx)
            };
            if let Some(tx) = started_tx {
                let _ = tx.send(());
            }
            if let Some(d) = delay {
                tokio::time::sleep(d).await;
            }
            resp
        }

        fn query_sample_infohashes_on(
            &self,
            vnode: VirtualNodeId,
            target: CanonicalAddr,
            _sought: NodeId,
        ) -> impl Future<Output = Result<KrpcResponse, RpcError>> {
            let mut g = self.state.lock().unwrap();
            std::future::ready(
                g.sample_responses
                    .remove(&(vnode, target))
                    .unwrap_or_else(|| Ok(empty_krpc_response(NodeId::new([4; 20])))),
            )
        }

        fn sample_candidates(&self, limit: usize) -> impl Future<Output = Vec<RoutedNode>> {
            let mut g = self.state.lock().unwrap();
            let mut out = Vec::new();
            while out.len() < limit {
                let Some(n) = g.sample_candidates.pop_front() else {
                    break;
                };
                out.push(n);
            }
            std::future::ready(out)
        }

        fn find_node_candidates(&self, limit: usize) -> impl Future<Output = Vec<RoutedNode>> {
            let mut g = self.state.lock().unwrap();
            let mut out = Vec::new();
            while out.len() < limit {
                let Some(n) = g.find_node_candidates.pop_front() else {
                    break;
                };
                out.push(n);
            }
            std::future::ready(out)
        }

        fn stale_nodes(&self, limit: usize) -> impl Future<Output = Vec<RoutedNode>> {
            let mut g = self.state.lock().unwrap();
            let mut out = Vec::new();
            while out.len() < limit {
                let Some(n) = g.stale_nodes.pop_front() else {
                    break;
                };
                out.push(n);
            }
            std::future::ready(out)
        }

        fn closest_nodes(
            &self,
            target: NodeId,
            limit: usize,
        ) -> impl Future<Output = Vec<RoutedNode>> {
            let mut nodes = self.state.lock().unwrap().closest_nodes.clone();
            nodes.sort_unstable_by_key(|rn| {
                (target.xor_distance(&rn.node.id), rn.node.addr, rn.owner)
            });
            nodes.truncate(limit);
            std::future::ready(nodes)
        }

        fn record_bep51_outcome(
            &self,
            vnode: VirtualNodeId,
            id: NodeId,
            outcome: Bep51Outcome,
        ) -> impl Future<Output = ()> {
            self.state
                .lock()
                .unwrap()
                .bep51_outcomes
                .push((vnode, id, outcome));
            std::future::ready(())
        }

        fn record_failure_by_id(
            &self,
            vnode: VirtualNodeId,
            id: NodeId,
        ) -> impl Future<Output = ()> {
            self.state.lock().unwrap().failures_by_id.push((vnode, id));
            std::future::ready(())
        }

        fn record_failure_by_addr(
            &self,
            vnode: VirtualNodeId,
            addr: CanonicalAddr,
        ) -> impl Future<Output = ()> {
            self.state
                .lock()
                .unwrap()
                .failures_by_addr
                .push((vnode, addr));
            std::future::ready(())
        }

        fn admits_discovered_node(
            &self,
            vnode: VirtualNodeId,
            id: NodeId,
            addr: CanonicalAddr,
        ) -> bool {
            let mut g = self.state.lock().unwrap();
            g.admits_called.push((vnode, id, addr));
            g.admit_filter.as_ref().is_none_or(|f| f(vnode, id, addr))
        }
    }

    enum FakeFetchBehavior {
        Outcome(FetchOutcome),
        HangForever,
    }

    #[derive(Default)]
    struct FakeFetcherState {
        behaviors: HashMap<DhtHash, FakeFetchBehavior>,
        calls: Vec<(DhtHash, Vec<SocketAddr>)>,
        started_tx: HashMap<DhtHash, tokio::sync::oneshot::Sender<()>>,
        done_tx: HashMap<DhtHash, tokio::sync::oneshot::Sender<()>>,
    }

    #[derive(Default)]
    struct FakeCrawlerFetcher {
        state: Mutex<FakeFetcherState>,
    }

    impl CrawlerFetcher for FakeCrawlerFetcher {
        async fn fetch(&self, expected_dht_hash: DhtHash, peers: &[SocketAddr]) -> FetchOutcome {
            let (behavior, started, done) = {
                let mut g = self.state.lock().unwrap();
                g.calls.push((expected_dht_hash, peers.to_vec()));
                let started = g.started_tx.remove(&expected_dht_hash);
                let done = g.done_tx.remove(&expected_dht_hash);
                let behavior = g
                    .behaviors
                    .remove(&expected_dht_hash)
                    .unwrap_or(FakeFetchBehavior::Outcome(FetchOutcome::NoUsablePeers));
                (behavior, started, done)
            };
            if let Some(tx) = started {
                let _ = tx.send(());
            }
            match behavior {
                FakeFetchBehavior::Outcome(outcome) => {
                    if let Some(tx) = done {
                        let _ = tx.send(());
                    }
                    outcome
                }
                FakeFetchBehavior::HangForever => {
                    std::future::pending::<()>().await;
                    unreachable!()
                }
            }
        }
    }

    #[derive(Default)]
    struct FakeStoreState {
        in_flight: HashSet<DhtHash>,
        known: HashMap<DhtHash, TorrentId>,
        banned: Vec<DhtHash>,
        failed: Vec<DhtHash>,
        persisted: Vec<NewTorrentRecord>,
        triage_errors_remaining: usize,
        persist_errors_remaining: usize,
        next_id: u64,
        flush_calls: usize,
        wal_checkpoint_calls: usize,
        sync_calls: usize,
        fail_sync: bool,
        stats_needs_flush: bool,
        triage_sets_needs_flush: bool,
        flush_errors_remaining: usize,
        flush_gate: Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    }

    #[derive(Default)]
    struct FakeCrawlerStore {
        state: Mutex<FakeStoreState>,
    }

    impl FakeCrawlerStore {
        fn snapshot_in_flight(&self) -> HashSet<DhtHash> {
            self.state.lock().unwrap().in_flight.clone()
        }
    }

    impl CrawlerStore for FakeCrawlerStore {
        fn triage_batch(
            &self,
            hashes: &[DhtHash],
            _now_unix: u64,
        ) -> impl Future<Output = Result<Vec<(DhtHash, TriageDecision)>, StoreError>> {
            let mut g = self.state.lock().unwrap();
            if g.triage_sets_needs_flush {
                g.stats_needs_flush = true;
            }
            if g.triage_errors_remaining > 0 {
                g.triage_errors_remaining -= 1;
                return std::future::ready(Err(StoreError::Io(io::Error::other(
                    "injected triage error",
                ))));
            }
            let mut out = Vec::with_capacity(hashes.len());
            for &h in hashes {
                let decision = if let Some(&id) = g.known.get(&h) {
                    TriageDecision::SkipKnown(id)
                } else if g.banned.contains(&h) {
                    TriageDecision::SkipBanned
                } else if g.failed.contains(&h) {
                    TriageDecision::SkipCoolingDown {
                        retry_count: 1,
                        next_retry_at: u64::MAX,
                    }
                } else if g.in_flight.insert(h) {
                    TriageDecision::Fetch
                } else {
                    TriageDecision::SkipInFlight
                };
                out.push((h, decision));
            }
            std::future::ready(Ok(out))
        }

        fn persist_batch(
            &self,
            records: &[NewTorrentRecord],
        ) -> impl Future<Output = Result<PersistBatchOutcome, StoreError>> {
            let mut g = self.state.lock().unwrap();
            if g.persist_errors_remaining > 0 {
                g.persist_errors_remaining -= 1;
                return std::future::ready(Err(StoreError::Io(io::Error::other(
                    "injected persist error",
                ))));
            }
            let mut inserted = Vec::with_capacity(records.len());
            for rec in records {
                g.next_id += 1;
                let id = TorrentId::try_from_u64(g.next_id).unwrap();
                let info_hash = rec.info_hash();
                for h in info_hash.dht_hashes() {
                    g.known.insert(h, id);
                    g.in_flight.remove(&h);
                }
                g.persisted.push(rec.clone());
                inserted.push((id, info_hash));
            }
            std::future::ready(Ok(PersistBatchOutcome {
                inserted,
                skipped_duplicates: 0,
            }))
        }

        fn record_fetch_failed_batch(
            &self,
            hashes: &[DhtHash],
            _backoff: &BackoffPolicy,
            _now_unix: u64,
        ) -> impl Future<Output = Result<(), StoreError>> {
            let mut g = self.state.lock().unwrap();
            for &h in hashes {
                g.failed.push(h);
                g.in_flight.remove(&h);
            }
            std::future::ready(Ok(()))
        }

        fn record_banned_batch(
            &self,
            hashes: &[DhtHash],
            _now_unix: u64,
        ) -> impl Future<Output = Result<(), StoreError>> {
            let mut g = self.state.lock().unwrap();
            for &h in hashes {
                g.banned.push(h);
                g.in_flight.remove(&h);
            }
            std::future::ready(Ok(()))
        }

        fn release_in_flight(&self, hash: DhtHash) -> bool {
            self.state.lock().unwrap().in_flight.remove(&hash)
        }

        fn stats_buffer_needs_flush(&self) -> bool {
            self.state.lock().unwrap().stats_needs_flush
        }

        async fn flush_stats(&self) -> Result<usize, StoreError> {
            let (err_injected, gate) = {
                let mut g = self.state.lock().unwrap();
                g.flush_calls += 1;
                if g.flush_errors_remaining > 0 {
                    g.flush_errors_remaining -= 1;
                    (true, None)
                } else {
                    g.stats_needs_flush = false;
                    (false, g.flush_gate.take())
                }
            };
            if err_injected {
                return Err(StoreError::Io(io::Error::other(
                    "injected flush_stats error",
                )));
            }
            if let Some((entered_tx, release_rx)) = gate {
                let _ = entered_tx.send(());
                let _ = release_rx.await;
            }
            Ok(1)
        }

        fn wal_checkpoint_passive(
            &self,
        ) -> impl Future<Output = Result<WalCheckpointStats, StoreError>> {
            let mut g = self.state.lock().unwrap();
            g.wal_checkpoint_calls += 1;
            std::future::ready(Ok(WalCheckpointStats {
                busy: 0,
                log_frames: 0,
                checkpointed_frames: 0,
            }))
        }

        fn sync(&self) -> impl Future<Output = Result<(), StoreError>> {
            let mut g = self.state.lock().unwrap();
            g.sync_calls += 1;
            if g.fail_sync {
                return std::future::ready(Err(StoreError::Io(io::Error::other(
                    "injected sync error",
                ))));
            }
            std::future::ready(Ok(()))
        }
    }

    struct FakeClock(AtomicU64);

    impl FakeClock {
        fn new(now: u64) -> Self {
            Self(AtomicU64::new(now))
        }
    }

    impl Clock for FakeClock {
        fn now_unix(&self) -> u64 {
            self.0.load(Ordering::Relaxed)
        }
    }

    fn v4_vnode(index: u16) -> VirtualNodeId {
        VirtualNodeId::new(IpFamily::V4, index)
    }

    fn v6_vnode(index: u16) -> VirtualNodeId {
        VirtualNodeId::new(IpFamily::V6, index)
    }

    fn v4_addr(last_octet: u8, port: u16) -> CanonicalAddr {
        CanonicalAddr::from_v4(SocketAddrV4::new(
            Ipv4Addr::new(198, 51, 100, last_octet),
            port,
        ))
    }

    fn v6_addr(last: u16, port: u16) -> CanonicalAddr {
        CanonicalAddr::from_socket_addr(SocketAddr::V6(SocketAddrV6::new(
            Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, last),
            port,
            0,
            0,
        )))
    }

    fn sample_parsed_torrent(
        info_hash: InfoHash,
        name: &str,
        total_size: u64,
        private: bool,
    ) -> ParsedTorrent {
        ParsedTorrent {
            info_hash,
            name: name.to_owned(),
            total_size,
            layout: TorrentFilesLayout::SingleFile,
            private,
            source: None,
        }
    }

    async fn pump_until<F: FnMut() -> bool>(mut cond: F) {
        for _ in 0..200 {
            if cond() {
                return;
            }
            tokio::time::advance(Duration::from_millis(10)).await;
            tokio::task::yield_now().await;
        }
        panic!("timed out waiting for fake pipeline condition");
    }

    #[tokio::test]
    async fn start_fails_fast_on_empty_vnodes_invalid_concurrency_and_invalid_channel_capacity() {
        let cfg = test_config();
        let (_ptx, prx) = mpsc::channel(8);
        let err = Crawler::start(
            &cfg,
            Arc::new(FakeCrawlerDht::with_vnodes(Vec::new())),
            prx,
            Arc::new(FakeCrawlerFetcher::default()),
            Arc::new(FakeCrawlerStore::default()),
            Arc::new(FakeClock::new(1_700_000_000)),
        )
        .unwrap_err();
        assert_eq!(err, CrawlerError::NoVirtualNodes);

        let mut bad_conc = test_config();
        bad_conc.crawler.get_peers_concurrency = nz(Semaphore::MAX_PERMITS + 1);
        let (_ptx, prx) = mpsc::channel(8);
        let err = Crawler::start(
            &bad_conc,
            Arc::new(FakeCrawlerDht::with_vnodes(vec![v4_vnode(0)])),
            prx,
            Arc::new(FakeCrawlerFetcher::default()),
            Arc::new(FakeCrawlerStore::default()),
            Arc::new(FakeClock::new(1_700_000_000)),
        )
        .unwrap_err();
        assert_eq!(
            err,
            CrawlerError::InvalidConcurrency {
                stage: "get_peers_concurrency",
                requested: Semaphore::MAX_PERMITS + 1,
                max: Semaphore::MAX_PERMITS,
            }
        );

        let mut bad_cap = test_config();
        bad_cap.crawler.channel_capacity = nz(MAX_CHANNEL_CAPACITY + 1);
        let (_ptx, prx) = mpsc::channel(8);
        let err = Crawler::start(
            &bad_cap,
            Arc::new(FakeCrawlerDht::with_vnodes(vec![v4_vnode(0)])),
            prx,
            Arc::new(FakeCrawlerFetcher::default()),
            Arc::new(FakeCrawlerStore::default()),
            Arc::new(FakeClock::new(1_700_000_000)),
        )
        .unwrap_err();
        assert_eq!(
            err,
            CrawlerError::InvalidChannelCapacity {
                requested: MAX_CHANNEL_CAPACITY + 1,
                max: MAX_CHANNEL_CAPACITY,
            }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn bep51_to_get_peers_to_metadata_to_persist_happy_path_and_bep51_outcome() {
        let cfg = test_config();
        let owner = v4_vnode(0);
        let node_addr = v4_addr(10, 6881);
        let node_id = NodeId::new([0xAA; 20]);
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let fetcher = Arc::new(FakeCrawlerFetcher::default());
        let store = Arc::new(FakeCrawlerStore::default());
        let clock = Arc::new(FakeClock::new(1_700_000_000));

        let ih_v1 = InfoHashV1::new([0x11; 20]);
        let ih_v2 = InfoHashV2::new([0x22; 32]);
        let ih_hyb_v1 = InfoHashV1::new([0x33; 20]);
        let ih_hyb_v2 = InfoHashV2::new([0x34; 32]);

        let h1 = ih_v1.to_dht_hash();
        let h2 = ih_v2.truncated_dht_hash();
        let h3 = ih_hyb_v1.to_dht_hash();
        let peer_sock = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 99), 51413));

        {
            let mut g = dht.state.lock().unwrap();
            g.sample_candidates
                .push_back(make_routed_node(owner, 0xAA, node_addr));
            let mut s_resp = empty_krpc_response(node_id);
            s_resp.samples = Some(vec![h1, h2, h3]);
            s_resp.interval = Some(120);
            g.sample_responses.insert((owner, node_addr), Ok(s_resp));

            for h in [h1, h2, h3] {
                let mut gp_resp = empty_krpc_response(node_id);
                gp_resp.values = vec![peer_sock];
                g.get_peers_responses
                    .insert((owner, node_addr, h), Ok(gp_resp));
            }
        }
        {
            let mut g = fetcher.state.lock().unwrap();
            g.behaviors.insert(
                h1,
                FakeFetchBehavior::Outcome(FetchOutcome::Success {
                    torrent: sample_parsed_torrent(InfoHash::V1(ih_v1), "v1-release", 1024, false),
                    peer_addr: peer_sock,
                    transport: TransportKind::Tcp,
                }),
            );
            g.behaviors.insert(
                h2,
                FakeFetchBehavior::Outcome(FetchOutcome::Success {
                    torrent: sample_parsed_torrent(InfoHash::V2(ih_v2), "v2-release", 2048, false),
                    peer_addr: peer_sock,
                    transport: TransportKind::Tcp,
                }),
            );
            g.behaviors.insert(
                h3,
                FakeFetchBehavior::Outcome(FetchOutcome::Success {
                    torrent: sample_parsed_torrent(
                        InfoHash::Hybrid {
                            v1: ih_hyb_v1,
                            v2: ih_hyb_v2,
                        },
                        "hybrid-release",
                        4096,
                        false,
                    ),
                    peer_addr: peer_sock,
                    transport: TransportKind::Utp,
                }),
            );
        }

        let (_ptx, prx) = mpsc::channel(16);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::clone(&fetcher),
            Arc::clone(&store),
            clock,
            Duration::from_millis(50),
        )
        .unwrap();

        pump_until(|| handle.metrics().torrents_persisted == 3).await;
        let report = handle.shutdown().await;

        assert_eq!(report.metrics.samples_received, 3);
        assert_eq!(report.metrics.triaged_new, 3);
        assert_eq!(report.metrics.get_peers_ok, 3);
        assert_eq!(report.metrics.metadata_fetched, 3);
        assert_eq!(report.metrics.torrents_persisted, 3);
        assert!(store.snapshot_in_flight().is_empty());

        let dht_g = dht.state.lock().unwrap();
        assert_eq!(
            dht_g.bep51_outcomes,
            vec![(
                owner,
                node_id,
                Bep51Outcome::Sampled {
                    remote_interval: Some(120),
                    new_hashes_found: 3,
                }
            )]
        );
    }

    fn success_behavior(
        ih: InfoHashV1,
        name: &str,
        total_size: u64,
        private: bool,
        peer_addr: SocketAddr,
    ) -> FakeFetchBehavior {
        FakeFetchBehavior::Outcome(FetchOutcome::Success {
            torrent: sample_parsed_torrent(InfoHash::V1(ih), name, total_size, private),
            peer_addr,
            transport: TransportKind::Tcp,
        })
    }

    #[tokio::test(start_paused = true)]
    async fn bep51_empty_samples_duplicate_samples_204_and_missing_samples() {
        let cfg = test_config();
        let owner = v4_vnode(0);
        let addr_empty = v4_addr(11, 6881);
        let addr_dup = v4_addr(12, 6881);
        let addr_204 = v4_addr(13, 6881);
        let addr_none = v4_addr(14, 6881);
        let ih_dup = InfoHashV1::new([0x55; 20]);
        let dup_hash = ih_dup.to_dht_hash();
        let peer_sock = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 50), 51413));

        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let fetcher = Arc::new(FakeCrawlerFetcher::default());
        let store = Arc::new(FakeCrawlerStore::default());

        {
            let mut g = dht.state.lock().unwrap();
            for (idx, addr) in [
                (1, addr_empty),
                (2, addr_dup),
                (3, addr_204),
                (4, addr_none),
            ] {
                g.sample_candidates
                    .push_back(make_routed_node(owner, idx, addr));
            }
            let mut resp_empty = empty_krpc_response(NodeId::new([1; 20]));
            resp_empty.samples = Some(Vec::new());
            resp_empty.interval = Some(60);
            g.sample_responses
                .insert((owner, addr_empty), Ok(resp_empty));

            let mut resp_dup = empty_krpc_response(NodeId::new([2; 20]));
            resp_dup.samples = Some(vec![dup_hash, dup_hash]);
            resp_dup.interval = Some(90);
            g.sample_responses.insert((owner, addr_dup), Ok(resp_dup));

            g.sample_responses.insert(
                (owner, addr_204),
                Err(RpcError::Remote(KrpcError {
                    code: KrpcErrorCode::MethodUnknown,
                    message: "unknown".to_owned(),
                })),
            );
            g.sample_responses.insert(
                (owner, addr_none),
                Ok(empty_krpc_response(NodeId::new([4; 20]))),
            );

            let mut gp = empty_krpc_response(NodeId::new([2; 20]));
            gp.values = vec![peer_sock];
            g.get_peers_responses
                .insert((owner, addr_dup, dup_hash), Ok(gp));
        }
        fetcher.state.lock().unwrap().behaviors.insert(
            dup_hash,
            success_behavior(ih_dup, "dup-torrent", 500, false, peer_sock),
        );

        let (_ptx, prx) = mpsc::channel(16);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            fetcher,
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        pump_until(|| {
            dht.state.lock().unwrap().bep51_outcomes.len() == 4
                && handle.metrics().torrents_persisted == 1
        })
        .await;
        let report = handle.shutdown().await;

        assert_eq!(report.metrics.triaged_new, 1);
        assert_eq!(report.metrics.triaged_skipped, 1);
        assert!(store.snapshot_in_flight().is_empty());

        let dht_g = dht.state.lock().unwrap();
        assert_eq!(dht_g.failures_by_id.len(), 0);
        assert!(dht_g.bep51_outcomes.contains(&(
            owner,
            NodeId::new([1; 20]),
            Bep51Outcome::Sampled {
                remote_interval: Some(60),
                new_hashes_found: 0,
            }
        )));
        assert!(dht_g.bep51_outcomes.contains(&(
            owner,
            NodeId::new([2; 20]),
            Bep51Outcome::Sampled {
                remote_interval: Some(90),
                new_hashes_found: 1,
            }
        )));
        assert!(dht_g.bep51_outcomes.contains(&(
            owner,
            NodeId::new([3; 20]),
            Bep51Outcome::Unsupported
        )));
        assert!(dht_g.bep51_outcomes.contains(&(
            owner,
            NodeId::new([4; 20]),
            Bep51Outcome::Unsupported
        )));
    }

    #[tokio::test(start_paused = true)]
    async fn dual_stack_cross_family_discovery_pings_on_matching_vnode() {
        let cfg = test_config();
        let v4 = v4_vnode(0);
        let v6 = v6_vnode(0);
        let src_v4 = v4_addr(20, 6881);
        let disc_v6 = v6_addr(0x42, 6882);

        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![v4, v6]));
        {
            let mut g = dht.state.lock().unwrap();
            g.find_node_candidates
                .push_back(make_routed_node(v4, 9, src_v4));
            let mut resp = empty_krpc_response(NodeId::new([9; 20]));
            resp.nodes6 = vec![
                CompactNodeV6::new(NodeId::new([0x42; 20]), disc_v6.as_v6().unwrap()).unwrap(),
            ];
            g.find_node_responses.insert((v4, src_v4), Ok(resp));
        }

        let (_ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::new(FakeCrawlerFetcher::default()),
            Arc::new(FakeCrawlerStore::default()),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        pump_until(|| !dht.state.lock().unwrap().pings_called.is_empty()).await;
        let _report = handle.shutdown().await;

        let pings = dht.state.lock().unwrap().pings_called.clone();
        assert_eq!(pings, vec![(v6, disc_v6)]);
    }

    #[tokio::test(start_paused = true)]
    async fn passive_announce_harvest_bypasses_get_peers_and_persists() {
        let cfg = test_config();
        let owner = v4_vnode(0);
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let fetcher = Arc::new(FakeCrawlerFetcher::default());
        let store = Arc::new(FakeCrawlerStore::default());

        let ih = InfoHashV1::new([0x77; 20]);
        let hash = ih.to_dht_hash();
        let peer_canon = v4_addr(77, 51413);
        let peer_sock = peer_canon.to_socket_addr();

        fetcher.state.lock().unwrap().behaviors.insert(
            hash,
            FakeFetchBehavior::Outcome(FetchOutcome::Success {
                torrent: sample_parsed_torrent(InfoHash::V1(ih), "passive-iso", 2048, false),
                peer_addr: peer_sock,
                transport: TransportKind::Tcp,
            }),
        );

        let (ptx, prx) = mpsc::channel(8);
        ptx.send(PassiveEvent::AnnouncePeer {
            info_hash: hash,
            peer: peer_canon,
            vnode: owner,
        })
        .await
        .unwrap();

        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::clone(&fetcher),
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        pump_until(|| handle.metrics().torrents_persisted == 1).await;
        let report = handle.shutdown().await;

        assert_eq!(report.metrics.passive_announces_received, 1);
        assert_eq!(report.metrics.torrents_persisted, 1);
        assert_eq!(dht.state.lock().unwrap().get_peers_called.len(), 0);
        assert_eq!(
            fetcher.state.lock().unwrap().calls,
            vec![(hash, vec![peer_sock])]
        );
        assert!(store.snapshot_in_flight().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn exhaustive_rpc_error_handling_for_get_peers_and_ping_maintenance() {
        let cfg = test_config();
        let owner = v4_vnode(0);
        let a_empty = v4_addr(1, 6881);
        let a_timeout = v4_addr(2, 6881);
        let a_remote = v4_addr(3, 6881);
        let a_ratelimited = v4_addr(4, 6881);
        let stale_timeout = v4_addr(5, 6881);
        let stale_ratelimited = v4_addr(6, 6881);

        let h_empty = DhtHash::new([1; 20]);
        let h_timeout = DhtHash::new([2; 20]);
        let h_remote = DhtHash::new([3; 20]);
        let h_ratelimited = DhtHash::new([4; 20]);

        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let store = Arc::new(FakeCrawlerStore::default());

        {
            let mut g = dht.state.lock().unwrap();
            for (id_b, addr, hash) in [
                (1, a_empty, h_empty),
                (2, a_timeout, h_timeout),
                (3, a_remote, h_remote),
                (4, a_ratelimited, h_ratelimited),
            ] {
                g.sample_candidates
                    .push_back(make_routed_node(owner, id_b, addr));
                let mut s_resp = empty_krpc_response(NodeId::new([id_b; 20]));
                s_resp.samples = Some(vec![hash]);
                g.sample_responses.insert((owner, addr), Ok(s_resp));
            }

            g.get_peers_responses.insert(
                (owner, a_empty, h_empty),
                Ok(empty_krpc_response(NodeId::new([1; 20]))),
            );
            g.get_peers_responses
                .insert((owner, a_timeout, h_timeout), Err(RpcError::Timeout));
            g.get_peers_responses.insert(
                (owner, a_remote, h_remote),
                Err(RpcError::Remote(KrpcError {
                    code: KrpcErrorCode::Server,
                    message: "err".to_owned(),
                })),
            );
            g.get_peers_responses.insert(
                (owner, a_ratelimited, h_ratelimited),
                Err(RpcError::RateLimited),
            );

            g.stale_nodes
                .push_back(make_routed_node(owner, 50, stale_timeout));
            g.stale_nodes
                .push_back(make_routed_node(owner, 51, stale_ratelimited));
            g.ping_responses
                .insert((owner, stale_timeout), Err(RpcError::Timeout));
            g.ping_responses
                .insert((owner, stale_ratelimited), Err(RpcError::RateLimited));
        }

        let (_ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::new(FakeCrawlerFetcher::default()),
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        // Let ping_maintenance_task register its initial 10s interval before advancing.
        tokio::task::yield_now().await;
        // Advance past PING_MAINTENANCE_INTERVAL (10s) and allow all 4 get_peers + 2 stale pings.
        tokio::time::advance(Duration::from_secs(11)).await;
        pump_until(|| {
            store.state.lock().unwrap().failed.len() == 3
                && dht.state.lock().unwrap().failures_by_id.len() == 1
                && dht.state.lock().unwrap().failures_by_addr.len() == 1
                && store.snapshot_in_flight().is_empty()
        })
        .await;
        let report = handle.shutdown().await;

        assert_eq!(report.metrics.get_peers_empty, 1);
        let sg = store.state.lock().unwrap();
        assert_eq!(sg.failed.len(), 3);
        assert!(sg.failed.contains(&h_empty));
        assert!(sg.failed.contains(&h_timeout));
        assert!(sg.failed.contains(&h_remote));
        assert!(!sg.failed.contains(&h_ratelimited));
        assert!(sg.in_flight.is_empty());

        let dg = dht.state.lock().unwrap();
        assert_eq!(dg.failures_by_addr, vec![(owner, a_timeout)]);
        assert_eq!(dg.failures_by_id, vec![(owner, NodeId::new([50; 20]))]);
    }

    #[tokio::test(start_paused = true)]
    async fn filter_rejections_invalid_metainfo_record_error_and_rate_limit() {
        let cfg = test_config();
        let owner = v4_vnode(0);
        let peer_canon = v4_addr(88, 51413);
        let peer_sock = peer_canon.to_socket_addr();

        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let fetcher = Arc::new(FakeCrawlerFetcher::default());
        let store = Arc::new(FakeCrawlerStore::default());

        let ih_priv = InfoHashV1::new([1; 20]);
        let ih_short = InfoHashV1::new([2; 20]);
        let ih_small = InfoHashV1::new([3; 20]);
        let ih_bad_meta = InfoHashV1::new([4; 20]);
        let ih_bad_rec = InfoHashV1::new([5; 20]);
        let ih_rate_lim = InfoHashV1::new([6; 20]);

        {
            let mut g = fetcher.state.lock().unwrap();
            g.behaviors.insert(
                ih_priv.to_dht_hash(),
                success_behavior(ih_priv, "private-ok", 500, true, peer_sock),
            );
            g.behaviors.insert(
                ih_short.to_dht_hash(),
                success_behavior(ih_short, "a", 500, false, peer_sock),
            );
            g.behaviors.insert(
                ih_small.to_dht_hash(),
                success_behavior(ih_small, "small-ok", 99, false, peer_sock),
            );
            g.behaviors.insert(
                ih_bad_meta.to_dht_hash(),
                FakeFetchBehavior::Outcome(FetchOutcome::InvalidMetainfo {
                    error: MetainfoError::RootNotDict,
                    peer_addr: peer_sock,
                }),
            );
            g.behaviors.insert(
                ih_bad_rec.to_dht_hash(),
                success_behavior(ih_bad_rec, "overflow-size", u64::MAX, false, peer_sock),
            );
            g.behaviors.insert(
                ih_rate_lim.to_dht_hash(),
                FakeFetchBehavior::Outcome(FetchOutcome::RateLimited { skipped_peers: 1 }),
            );
        }

        let (ptx, prx) = mpsc::channel(16);
        for ih in [
            ih_priv,
            ih_short,
            ih_small,
            ih_bad_meta,
            ih_bad_rec,
            ih_rate_lim,
        ] {
            ptx.send(PassiveEvent::AnnouncePeer {
                info_hash: ih.to_dht_hash(),
                peer: peer_canon,
                vnode: owner,
            })
            .await
            .unwrap();
        }

        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            dht,
            prx,
            fetcher,
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        pump_until(|| {
            store.state.lock().unwrap().banned.len() == 5
                && handle.metrics().metadata_rate_limited == 1
                && store.snapshot_in_flight().is_empty()
        })
        .await;
        let report = handle.shutdown().await;

        assert_eq!(report.metrics.filter_rejected_private, 1);
        assert_eq!(report.metrics.filter_rejected_name_short, 1);
        assert_eq!(report.metrics.filter_rejected_size_small, 1);
        assert_eq!(report.metrics.invalid_record_errors, 1);
        assert_eq!(report.metrics.metadata_failed, 1);
        assert_eq!(report.metrics.metadata_rate_limited, 1);

        let sg = store.state.lock().unwrap();
        assert_eq!(sg.banned.len(), 5);
        assert_eq!(sg.failed.len(), 0);
        assert!(sg.in_flight.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn transient_triage_and_persist_errors_release_in_flight_and_suppress_zero_yield() {
        let cfg = test_config();
        let owner = v4_vnode(0);
        let addr = v4_addr(30, 6881);
        let node_id = NodeId::new([0x30; 20]);
        let ih = InfoHashV1::new([0x30; 20]);
        let h_sample = ih.to_dht_hash();
        let h_passive = InfoHashV1::new([0x31; 20]).to_dht_hash();
        let peer_canon = v4_addr(31, 51413);
        let peer_sock = peer_canon.to_socket_addr();

        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let fetcher = Arc::new(FakeCrawlerFetcher::default());
        let store = Arc::new(FakeCrawlerStore::default());

        {
            let mut g = dht.state.lock().unwrap();
            g.sample_candidates
                .push_back(make_routed_node(owner, 0x30, addr));
            let mut s_resp = empty_krpc_response(node_id);
            s_resp.samples = Some(vec![h_sample]);
            s_resp.interval = Some(60);
            g.sample_responses.insert((owner, addr), Ok(s_resp));
        }
        {
            let mut g = store.state.lock().unwrap();
            g.triage_errors_remaining = 1;
            g.persist_errors_remaining = 1;
        }
        {
            let mut g = fetcher.state.lock().unwrap();
            g.behaviors.insert(
                h_passive,
                FakeFetchBehavior::Outcome(FetchOutcome::Success {
                    torrent: sample_parsed_torrent(
                        InfoHash::V1(InfoHashV1::new([0x31; 20])),
                        "persist-err-torrent",
                        500,
                        false,
                    ),
                    peer_addr: peer_sock,
                    transport: TransportKind::Tcp,
                }),
            );
        }

        let (ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::clone(&fetcher),
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        // Wait for the sampled hash to hit the injected triage error first.
        pump_until(|| handle.metrics().triage_errors == 1).await;
        // Suppresses false zero-yield penalty when had_triage_error && new_found == 0.
        assert_eq!(dht.state.lock().unwrap().bep51_outcomes.len(), 0);

        // Now send a passive event whose persist_batch fails once, releasing its ticket cleanly.
        ptx.send(PassiveEvent::AnnouncePeer {
            info_hash: h_passive,
            peer: peer_canon,
            vnode: owner,
        })
        .await
        .unwrap();

        pump_until(|| handle.metrics().persist_errors == 1).await;
        let report = handle.shutdown().await;

        assert_eq!(report.metrics.triage_errors, 1);
        assert_eq!(report.metrics.persist_errors, 1);
        assert!(store.snapshot_in_flight().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn backpressure_tiny_channel_drops_excess_discovered_nodes_without_deadlock() {
        let mut cfg = test_config();
        cfg.crawler.channel_capacity = nz(2);
        cfg.crawler.find_node_concurrency = nz(1);

        let owner = v4_vnode(0);
        let src_addr = v4_addr(40, 6881);
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        {
            let mut g = dht.state.lock().unwrap();
            // Slow ping_discovered so discovered_tx (cap = 2) saturates immediately.
            g.ping_delay = Some(Duration::from_secs(5));
            g.find_node_candidates
                .push_back(make_routed_node(owner, 0x40, src_addr));
            let mut resp = empty_krpc_response(NodeId::new([0x40; 20]));
            resp.nodes = (1u8..=20)
                .map(|i| {
                    CompactNodeV4::new(
                        NodeId::new([i; 20]),
                        SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, i), 6881),
                    )
                    .unwrap()
                })
                .collect();
            g.find_node_responses.insert((owner, src_addr), Ok(resp));
        }

        let (_ptx, prx) = mpsc::channel(4);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            dht,
            prx,
            Arc::new(FakeCrawlerFetcher::default()),
            Arc::new(FakeCrawlerStore::default()),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        pump_until(|| handle.metrics().discovered_nodes_dropped > 0).await;
        let report = handle.shutdown().await;
        assert!(report.metrics.discovered_nodes_dropped > 0);
    }

    #[tokio::test(start_paused = true)]
    async fn bounded_four_phase_shutdown_aborts_stalled_worker_and_drains_buffered_sinks() {
        let mut cfg = test_config();
        // Long sink flush interval so h_ready sits buffered until shutdown closes persist_rx.
        cfg.storage.sqlite.persist_batch_size = nz(10);
        cfg.storage.sqlite.persist_batch_interval = Duration::from_secs(60);

        let owner = v4_vnode(0);
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let fetcher = Arc::new(FakeCrawlerFetcher::default());
        let store = Arc::new(FakeCrawlerStore::default());
        let peer_canon = v4_addr(60, 51413);
        let peer_sock = peer_canon.to_socket_addr();

        let ih_ready = InfoHashV1::new([0x61; 20]);
        let h_ready = ih_ready.to_dht_hash();
        let h_stall = InfoHashV1::new([0x62; 20]).to_dht_hash();

        let (stall_started_tx, stall_started_rx) = tokio::sync::oneshot::channel();
        let (ready_done_tx, ready_done_rx) = tokio::sync::oneshot::channel();

        {
            let mut g = fetcher.state.lock().unwrap();
            g.behaviors.insert(
                h_ready,
                FakeFetchBehavior::Outcome(FetchOutcome::Success {
                    torrent: sample_parsed_torrent(
                        InfoHash::V1(ih_ready),
                        "buffered-ready",
                        512,
                        false,
                    ),
                    peer_addr: peer_sock,
                    transport: TransportKind::Tcp,
                }),
            );
            g.done_tx.insert(h_ready, ready_done_tx);

            g.behaviors.insert(h_stall, FakeFetchBehavior::HangForever);
            g.started_tx.insert(h_stall, stall_started_tx);
        }

        let (ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            dht,
            prx,
            fetcher,
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(200),
        )
        .unwrap();

        ptx.send(PassiveEvent::AnnouncePeer {
            info_hash: h_ready,
            peer: peer_canon,
            vnode: owner,
        })
        .await
        .unwrap();
        ptx.send(PassiveEvent::AnnouncePeer {
            info_hash: h_stall,
            peer: peer_canon,
            vnode: owner,
        })
        .await
        .unwrap();

        // Advance triage batch wait (20ms) and wait until both fetches have run / stalled.
        tokio::time::advance(Duration::from_millis(25)).await;
        ready_done_rx.await.unwrap();
        stall_started_rx.await.unwrap();
        // Yield once so h_ready's PersistJob is queued into persist_tx.
        tokio::task::yield_now().await;

        let report = handle.shutdown().await;

        assert_eq!(report.aborted_tasks, 1);
        assert_eq!(report.metrics.torrents_persisted, 1);
        assert!(report.final_stats_flush.is_ok());
        assert!(report.final_wal_checkpoint.is_ok());
        assert!(report.final_sync.is_ok());

        let sg = store.state.lock().unwrap();
        assert!(sg.in_flight.is_empty());
        assert_eq!(sg.persisted.len(), 1);
        assert_eq!(sg.persisted[0].info_hash(), InfoHash::V1(ih_ready));
        assert!(sg.flush_calls >= 1);
        assert!(sg.wal_checkpoint_calls >= 1);
        assert_eq!(sg.sync_calls, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn persisted_seed_task_pings_once_round_robin_skips_disabled_and_never_starves_bootstrap()
    {
        let mut cfg = test_config();
        cfg.crawler.find_node_concurrency = nz(1);

        let v0 = v4_vnode(0);
        let v1 = v4_vnode(1);
        let disabled_v6 = v6_addr(1, 6881);
        let seed_a = v4_addr(10, 6881);
        let seed_b = v4_addr(11, 6881);
        let seed_c = v4_addr(12, 6881);
        let boot_node = v4_addr(99, 6881);

        let (slow_seed_started_tx, slow_seed_started_rx) = tokio::sync::oneshot::channel();
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![v0, v1]));
        {
            let mut g = dht.state.lock().unwrap();
            g.seed_nodes = vec![disabled_v6, seed_a, seed_b, seed_c];
            g.bootstrap_outcome = BootstrapOutcome {
                v4: vec![boot_node],
                ..BootstrapOutcome::default()
            };
            // Slow first seed occupies persisted_seed_task's single permit for 5s;
            // bootstrap_task has its own semaphore and must still ping boot_node immediately.
            g.ping_delays.insert(seed_a, Duration::from_secs(5));
            g.ping_started_tx.insert(seed_a, slow_seed_started_tx);
        }

        let (_ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::new(FakeCrawlerFetcher::default()),
            Arc::new(FakeCrawlerStore::default()),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        // Wait until seed_a has acquired persisted_seed_task's permit and is sleeping, AND
        // verify bootstrap_task still pinged boot_node on both vnodes without waiting 5s.
        slow_seed_started_rx.await.unwrap();
        pump_until(|| {
            let g = dht.state.lock().unwrap();
            g.pings_called.contains(&(v0, boot_node)) && g.pings_called.contains(&(v1, boot_node))
        })
        .await;
        // seed_b must NOT have started yet because persisted_seed_task's concurrency=1 permit is held by seed_a.
        assert!(
            !dht.state
                .lock()
                .unwrap()
                .pings_called
                .iter()
                .any(|&(_, a)| a == seed_b)
        );

        // Advance past seed_a's 5s delay so seed_b and seed_c complete.
        tokio::time::advance(Duration::from_secs(6)).await;
        pump_until(|| {
            let g = dht.state.lock().unwrap();
            g.pings_called.iter().any(|&(_, a)| a == seed_c)
        })
        .await;

        // Advance past BOOTSTRAP_INTERVAL (10m) so bootstrap_task runs a second wave;
        // persisted seeds must NOT be re-pinged.
        tokio::time::advance(BOOTSTRAP_INTERVAL + Duration::from_secs(1)).await;
        pump_until(|| handle.metrics().bootstrap_runs >= 2).await;

        let _report = handle.shutdown().await;

        let pings = dht.state.lock().unwrap().pings_called.clone();
        // Disabled IPv6 family was skipped without acquiring a permit or calling ping.
        assert!(!pings.iter().any(|&(_, a)| a == disabled_v6));
        // Persisted IPv4 seeds were pinged exactly once each, round-robin across v0 and v1.
        let seed_pings: Vec<(VirtualNodeId, CanonicalAddr)> = pings
            .iter()
            .copied()
            .filter(|&(_, a)| a == seed_a || a == seed_b || a == seed_c)
            .collect();
        assert_eq!(seed_pings, vec![(v0, seed_a), (v1, seed_b), (v0, seed_c)]);
        // Bootstrap node was pinged at least twice per vnode across the two waves.
        assert!(
            pings
                .iter()
                .filter(|&&(vn, a)| vn == v0 && a == boot_node)
                .count()
                >= 2
        );
    }

    #[tokio::test(start_paused = true)]
    async fn persisted_seed_task_drains_cleanly_with_bounded_shutdown_on_stalled_seeds() {
        let mut cfg = test_config();
        cfg.crawler.find_node_concurrency = nz(1);

        let v0 = v4_vnode(0);
        let seed_stall = v4_addr(10, 6881);
        let seed_queued = v4_addr(11, 6881);

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![v0]));
        {
            let mut g = dht.state.lock().unwrap();
            g.seed_nodes = vec![seed_stall, seed_queued];
            g.ping_delays.insert(seed_stall, Duration::from_secs(600));
            g.ping_started_tx.insert(seed_stall, started_tx);
        }

        let (_ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::new(FakeCrawlerFetcher::default()),
            Arc::new(FakeCrawlerStore::default()),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        started_rx.await.unwrap();
        let report = handle.shutdown().await;
        assert!(report.aborted_tasks >= 1);
    }

    #[test]
    fn merge_dialable_peers_canonicalizes_dedups_filters_and_caps() {
        let v4_only = VnodeSelector::new(&[v4_vnode(0)]);
        let mut seen = HashSet::new();
        let mut out = Vec::new();

        let p1: SocketAddr = "198.51.100.1:6881".parse().unwrap();
        let p1_mapped: SocketAddr = "[::ffff:198.51.100.1]:6881".parse().unwrap();
        let p_v6: SocketAddr = "[2001:db8::1]:6881".parse().unwrap();
        let p_zero_port: SocketAddr = "198.51.100.2:0".parse().unwrap();
        let p_mcast: SocketAddr = "224.0.0.1:6881".parse().unwrap();
        let p2: SocketAddr = "198.51.100.2:6881".parse().unwrap();
        let p3: SocketAddr = "198.51.100.3:6881".parse().unwrap();

        let added = merge_dialable_peers(
            &[p_zero_port, p_mcast, p_v6, p1, p1_mapped, p2, p3],
            &v4_only,
            2,
            &mut seen,
            &mut out,
        );
        assert_eq!(added, 2);
        assert_eq!(out, vec![p1, p2]);
        assert_eq!(
            merge_dialable_peers(&[p3], &v4_only, 2, &mut seen, &mut out),
            0
        );

        // Dual-stack permits IPv6 and zeroes flowinfo.
        let dual = VnodeSelector::new(&[v4_vnode(0), v6_vnode(0)]);
        let mut seen_dual = HashSet::new();
        let mut out_dual = Vec::new();
        let v6_flow = SocketAddr::V6(SocketAddrV6::new(
            "2001:db8::9".parse().unwrap(),
            51413,
            0x1234,
            0,
        ));
        let added_dual = merge_dialable_peers(&[v6_flow], &dual, 4, &mut seen_dual, &mut out_dual);
        assert_eq!(added_dual, 1);
        assert_eq!(
            out_dual,
            vec!["[2001:db8::9]:51413".parse::<SocketAddr>().unwrap()]
        );
    }

    #[test]
    fn select_fanout_candidates_sorts_merged_xor_prefers_referral_ties_filters_and_caps() {
        let hash = DhtHash::new([0x00; 20]);
        let v4_0 = v4_vnode(0);
        let v6_0 = v6_vnode(0);
        let selector = VnodeSelector::new(&[v4_0, v6_0]);
        let source_addr = v4_addr(1, 6881);

        let unroutable = CompactNodeV4::new(
            NodeId::new([0x00; 20]),
            SocketAddrV4::new(Ipv4Addr::new(224, 0, 0, 1), 6881),
        )
        .unwrap();
        let src_dup = CompactNodeV4::new(
            NodeId::new([0x00; 20]),
            SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 1), 6881),
        )
        .unwrap();
        let ref_far = CompactNodeV4::new(
            NodeId::new([0x80; 20]),
            SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 20), 6881),
        )
        .unwrap();
        let ref_tie_v6 = CompactNodeV6::new(
            NodeId::new([0x20; 20]),
            SocketAddrV6::new("2001:db8::2".parse().unwrap(), 6881, 0, 0),
        )
        .unwrap();
        let mut reply = empty_krpc_response(NodeId::new([0xaa; 20]));
        reply.nodes = vec![unroutable, src_dup, ref_far];
        reply.nodes6 = vec![ref_tie_v6];

        let close_routing = make_routed_node(v4_0, 0x10, v4_addr(10, 6881));
        let tie_routing_dup = make_routed_node(v6_0, 0x20, v6_addr(2, 6881));
        let mid_routing = make_routed_node(v4_0, 0x30, v4_addr(30, 6881));
        let routing_closest = vec![
            make_routed_node(v4_0, 0x00, source_addr),
            close_routing,
            tie_routing_dup,
            mid_routing,
        ];

        // Merged XOR distances: 0x10 (routing) < 0x20 (tie: referral wins) < 0x30 (routing) < 0x80 (truncated at 3).
        let selected = select_fanout_candidates(
            hash,
            Some(source_addr),
            Some(&reply),
            &routing_closest,
            &selector,
            3,
        );
        assert_eq!(
            selected,
            vec![
                (v4_0, v4_addr(10, 6881)),
                (v6_0, v6_addr(2, 6881)),
                (v4_0, v4_addr(30, 6881)),
            ]
        );
        // With exclude_source = None (ClosestRoutingOnly), source_addr (0x00) is NOT excluded!
        let selected_all =
            select_fanout_candidates(hash, None, Some(&reply), &routing_closest, &selector, 3);
        assert_eq!(
            selected_all,
            vec![
                (v4_0, source_addr),
                (v4_0, v4_addr(10, 6881)),
                (v6_0, v6_addr(2, 6881)),
            ]
        );
        assert_eq!(
            select_fanout_candidates(
                hash,
                Some(source_addr),
                Some(&reply),
                &routing_closest,
                &selector,
                0
            ),
            Vec::new()
        );
    }

    #[test]
    fn empty_attempt_outcome_merge_is_monotonic() {
        use EmptyAttemptOutcome::{FailedRpc, RespondedEmpty, TransientOnly};
        assert_eq!(TransientOnly.merge(TransientOnly), TransientOnly);
        assert_eq!(TransientOnly.merge(FailedRpc), FailedRpc);
        assert_eq!(FailedRpc.merge(TransientOnly), FailedRpc);
        assert_eq!(FailedRpc.merge(RespondedEmpty), RespondedEmpty);
        assert_eq!(RespondedEmpty.merge(FailedRpc), RespondedEmpty);
        assert_eq!(TransientOnly.merge(RespondedEmpty), RespondedEmpty);
    }

    fn setup_fanout_sample(
        dht: &FakeCrawlerDht,
        owner: VirtualNodeId,
        src_addr: CanonicalAddr,
        hash: DhtHash,
        resp: Result<KrpcResponse, RpcError>,
    ) {
        let mut g = dht.state.lock().unwrap();
        g.sample_candidates
            .push_back(make_routed_node(owner, 1, src_addr));
        let mut s_resp = empty_krpc_response(NodeId::new([1; 20]));
        s_resp.samples = Some(vec![hash]);
        g.sample_responses.insert((owner, src_addr), Ok(s_resp));
        g.get_peers_responses.insert((owner, src_addr, hash), resp);
    }

    #[tokio::test(start_paused = true)]
    async fn get_peers_fast_path_skips_fanout_while_unusable_peers_trigger_fanout() {
        let mut cfg = test_config();
        cfg.dht.ip_families = IpFamilies::V4Only(Ipv4DhtEndpoint::default());
        let owner = v4_vnode(0);
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let fetcher = Arc::new(FakeCrawlerFetcher::default());
        let store = Arc::new(FakeCrawlerStore::default());

        let h_fast = InfoHashV1::new([0xA1; 20]).to_dht_hash();
        let src_fast = v4_addr(10, 6881);
        let fast_fanout_node = v4_addr(21, 6881);
        let mut fast_resp = empty_krpc_response(NodeId::new([10; 20]));
        // Even 1 usable peer takes the fast path without triggering Kademlia fan-out,
        // even when a routable referral node with extra peers is present in `fast_resp.nodes`.
        fast_resp.values = vec!["198.51.100.1:6881".parse().unwrap()];
        fast_resp.nodes = vec![
            CompactNodeV4::new(
                NodeId::new([0x21; 20]),
                SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 21), 6881),
            )
            .unwrap(),
        ];
        setup_fanout_sample(&dht, owner, src_fast, h_fast, Ok(fast_resp));
        let mut fast_fanout_resp = empty_krpc_response(NodeId::new([0x21; 20]));
        fast_fanout_resp.values = vec!["198.51.100.99:6881".parse().unwrap()];
        dht.state
            .lock()
            .unwrap()
            .get_peers_responses
            .insert((owner, fast_fanout_node, h_fast), Ok(fast_fanout_resp));

        let h_unusable = InfoHashV1::new([0xA2; 20]).to_dht_hash();
        let src_unusable = v4_addr(11, 6881);
        let peer_fanout: SocketAddr = "198.51.100.9:6881".parse().unwrap();
        let fanout_node = v4_addr(20, 6881);
        let mut unusable_resp = empty_krpc_response(NodeId::new([11; 20]));
        // 0 usable peers (only port-0 and disabled-family V6) -> triggers fan-out!
        unusable_resp.values = vec![
            "198.51.100.5:0".parse().unwrap(),
            "[2001:db8::1]:6881".parse().unwrap(),
        ];
        unusable_resp.nodes = vec![
            CompactNodeV4::new(
                NodeId::new([0x20; 20]),
                SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 20), 6881),
            )
            .unwrap(),
        ];
        setup_fanout_sample(&dht, owner, src_unusable, h_unusable, Ok(unusable_resp));
        let mut fanout_resp = empty_krpc_response(NodeId::new([0x20; 20]));
        fanout_resp.values = vec![peer_fanout];
        dht.state
            .lock()
            .unwrap()
            .get_peers_responses
            .insert((owner, fanout_node, h_unusable), Ok(fanout_resp));

        let (_ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::clone(&fetcher),
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        pump_until(|| fetcher.state.lock().unwrap().calls.len() == 2).await;
        let report = handle.shutdown().await;

        assert_eq!(report.metrics.get_peers_ok, 2);
        assert_eq!(report.metrics.get_peers_fanout_queries, 1);
        assert_eq!(report.metrics.get_peers_fanout_peers_found, 1);
        let calls = fetcher.state.lock().unwrap().calls.clone();
        let (_, fast_peers) = calls.iter().find(|(h, _)| *h == h_fast).unwrap();
        assert_eq!(fast_peers, &vec!["198.51.100.1:6881".parse().unwrap()]);
        let (_, unusable_peers) = calls.iter().find(|(h, _)| *h == h_unusable).unwrap();
        assert_eq!(unusable_peers, &vec![peer_fanout]);
    }

    fn insert_get_peers_values(
        dht: &FakeCrawlerDht,
        owner: VirtualNodeId,
        node: CanonicalAddr,
        hash: DhtHash,
        peers: Vec<SocketAddr>,
    ) {
        let mut resp = empty_krpc_response(NodeId::new([0x40; 20]));
        resp.values = peers;
        dht.state
            .lock()
            .unwrap()
            .get_peers_responses
            .insert((owner, node, hash), Ok(resp));
    }

    #[tokio::test(start_paused = true)]
    async fn get_peers_fanout_recovers_empty_compact_timeout_and_caps_augmented_peers() {
        let mut cfg = test_config();
        cfg.metainfo.max_peers_per_torrent = nz(4);
        let owner = v4_vnode(0);
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let fetcher = Arc::new(FakeCrawlerFetcher::default());
        let store = Arc::new(FakeCrawlerStore::default());

        let h_empty_rec = InfoHashV1::new([0xB1; 20]).to_dht_hash();
        let ref_1 = v4_addr(30, 6881);
        let mut init_empty = empty_krpc_response(NodeId::new([10; 20]));
        init_empty.nodes = vec![
            CompactNodeV4::new(
                NodeId::new([0xB1; 20]),
                SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 30), 6881),
            )
            .unwrap(),
        ];
        setup_fanout_sample(&dht, owner, v4_addr(10, 6881), h_empty_rec, Ok(init_empty));
        insert_get_peers_values(
            &dht,
            owner,
            ref_1,
            h_empty_rec,
            vec!["198.51.100.10:6881".parse().unwrap()],
        );

        let h_timeout_rec = InfoHashV1::new([0xB2; 20]).to_dht_hash();
        let src_2 = v4_addr(11, 6881);
        setup_fanout_sample(&dht, owner, src_2, h_timeout_rec, Err(RpcError::Timeout));

        let h_aug = InfoHashV1::new([0xB3; 20]).to_dht_hash();
        let aug_init = empty_krpc_response(NodeId::new([12; 20]));
        setup_fanout_sample(&dht, owner, v4_addr(12, 6881), h_aug, Ok(aug_init));

        let (c_a, c_b, c_c) = (v4_addr(40, 6881), v4_addr(41, 6881), v4_addr(42, 6881));
        dht.state.lock().unwrap().closest_nodes = vec![
            make_routed_node(owner, 0xB2, c_a),
            make_routed_node(owner, 0xB3, c_b),
            make_routed_node(owner, 0xB4, c_c),
        ];
        insert_get_peers_values(
            &dht,
            owner,
            c_a,
            h_timeout_rec,
            vec!["198.51.100.30:6881".parse().unwrap()],
        );
        insert_get_peers_values(
            &dht,
            owner,
            c_b,
            h_aug,
            [20, 21, 22, 23, 24]
                .into_iter()
                .map(|o| SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, o), 6881)))
                .collect(),
        );

        {
            let mut fg = fetcher.state.lock().unwrap();
            let ok_peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 10), 6881));
            for (seed, h) in [(0xB1_u8, h_empty_rec), (0xB2, h_timeout_rec), (0xB3, h_aug)] {
                let ih = InfoHashV1::new([seed; 20]);
                fg.behaviors.insert(
                    h,
                    success_behavior(ih, &format!("f_{seed}"), 1024, false, ok_peer),
                );
            }
        }

        let (_ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::clone(&fetcher),
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        pump_until(|| {
            fetcher.state.lock().unwrap().calls.len() == 3 && store.snapshot_in_flight().is_empty()
        })
        .await;
        let report = handle.shutdown().await;

        assert_eq!(report.metrics.get_peers_ok, 3);
        assert_eq!(report.metrics.get_peers_empty, 0);
        assert_eq!(store.state.lock().unwrap().failed, Vec::new());
        assert_eq!(
            dht.state.lock().unwrap().failures_by_addr,
            vec![(owner, src_2)]
        );
        let calls = fetcher.state.lock().unwrap().calls.clone();
        let (_, aug_peers) = calls.iter().find(|(h, _)| *h == h_aug).unwrap();
        assert_eq!(
            aug_peers.len(),
            4,
            "must cap merged peers at max_peers_per_torrent"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn get_peers_transient_errors_during_fanout_drop_ticket_without_cooldown() {
        let cfg = test_config();
        let owner = v4_vnode(0);
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let store = Arc::new(FakeCrawlerStore::default());

        let h_transient = InfoHashV1::new([0xB4; 20]).to_dht_hash();
        let src = v4_addr(13, 6881);
        let c_a = v4_addr(40, 6881);
        setup_fanout_sample(&dht, owner, src, h_transient, Err(RpcError::RateLimited));
        {
            let mut g = dht.state.lock().unwrap();
            g.closest_nodes = vec![make_routed_node(owner, 0xB4, c_a)];
            g.get_peers_responses
                .insert((owner, c_a, h_transient), Err(RpcError::RateLimited));
        }

        let (_ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::new(FakeCrawlerFetcher::default()),
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        pump_until(|| {
            dht.state.lock().unwrap().get_peers_called.len() == 2
                && store.snapshot_in_flight().is_empty()
        })
        .await;
        let report = handle.shutdown().await;

        assert_eq!(report.metrics.get_peers_fanout_queries, 1);
        assert_eq!(report.metrics.get_peers_empty, 0);
        assert_eq!(store.state.lock().unwrap().failed, Vec::new());
    }

    #[tokio::test(start_paused = true)]
    async fn get_peers_mid_fanout_shutdown_drops_ticket_without_cooldown() {
        let cfg = test_config();
        let owner = v4_vnode(0);
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let store = Arc::new(FakeCrawlerStore::default());

        let hash = InfoHashV1::new([0xC1; 20]).to_dht_hash();
        let src = v4_addr(10, 6881);
        let fanout_node = v4_addr(20, 6881);
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();

        setup_fanout_sample(
            &dht,
            owner,
            src,
            hash,
            Ok(empty_krpc_response(NodeId::new([10; 20]))),
        );
        {
            let mut g = dht.state.lock().unwrap();
            g.closest_nodes = vec![make_routed_node(owner, 0xC1, fanout_node)];
            g.get_peers_delays
                .insert((owner, fanout_node, hash), Duration::from_secs(600));
            g.get_peers_started_tx
                .insert((owner, fanout_node, hash), started_tx);
        }

        let (_ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::new(FakeCrawlerFetcher::default()),
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        started_rx.await.unwrap();
        let report = handle.shutdown().await;

        assert_eq!(report.metrics.get_peers_fanout_queries, 1);
        assert_eq!(report.metrics.get_peers_empty, 0);
        let sg = store.state.lock().unwrap();
        assert!(
            sg.failed.is_empty(),
            "shutdown must not record failure cooldown"
        );
        assert!(sg.in_flight.is_empty());
    }

    #[test]
    fn discovered_node_filter_unroutable_ttl_dedup_and_vnode_routing() {
        let v4_0 = v4_vnode(0);
        let v4_1 = v4_vnode(1);
        let selector = VnodeSelector::new(&[v4_0, v4_1]);
        let dht = FakeCrawlerDht::with_vnodes(vec![v4_0, v4_1]);
        let filter = DiscoveredNodeFilter::with_params(nz(64), Duration::from_secs(300));
        let t0 = std::time::Instant::now();
        let id = NodeId::new([0x12; 20]);

        // 1) Unroutable addresses are rejected BEFORE touching probed cache or admits_discovered_node.
        for bad_addr in [
            canonicalize_socket_addr("0.0.0.0:6881".parse().unwrap()),
            canonicalize_socket_addr("198.51.100.1:0".parse().unwrap()),
            canonicalize_socket_addr("224.0.0.1:6881".parse().unwrap()),
            canonicalize_socket_addr("255.255.255.255:6881".parse().unwrap()),
        ] {
            assert!(
                filter
                    .select_target(&dht, &selector, id, bad_addr, t0)
                    .is_none()
            );
        }
        assert_eq!(dht.state.lock().unwrap().admits_called, Vec::new());

        // 2) Dedup skips duplicate addr within TTL without calling admits_discovered_node or
        //    advancing round-robin; backward clock jump is safe; exact t0 + ttl re-admits!
        let addr_a = v4_addr(10, 6881);
        assert_eq!(
            filter.select_target(&dht, &selector, id, addr_a, t0),
            Some(DiscoveredTarget {
                vnode: v4_0,
                addr: addr_a
            })
        );
        filter.mark_enqueued(addr_a, t0);
        assert_eq!(dht.state.lock().unwrap().admits_called.len(), 1);

        assert!(
            filter
                .select_target(&dht, &selector, id, addr_a, t0 + Duration::from_millis(1))
                .is_none()
        );
        if let Some(earlier) = t0.checked_sub(Duration::from_secs(1)) {
            assert!(
                filter
                    .select_target(&dht, &selector, id, addr_a, earlier)
                    .is_none()
            );
        }
        assert!(
            filter
                .select_target(&dht, &selector, id, addr_a, t0 + Duration::from_secs(299))
                .is_none()
        );
        assert_eq!(dht.state.lock().unwrap().admits_called.len(), 1);

        let addr_b = v4_addr(11, 6881);
        assert_eq!(
            filter.select_target(&dht, &selector, id, addr_b, t0 + Duration::from_secs(1)),
            Some(DiscoveredTarget {
                vnode: v4_1,
                addr: addr_b
            })
        );
        assert_eq!(
            filter
                .select_target(&dht, &selector, id, addr_a, t0 + Duration::from_secs(300))
                .map(|t| t.addr),
            Some(addr_a)
        );

        // 3) Multi-vnode fallback: test two consecutive fresh addrs (covering start_idx 1 and 0)
        //    so v4_0 rejecting explicitly falls back to v4_1.
        dht.state.lock().unwrap().admits_called.clear();
        dht.state.lock().unwrap().admit_filter = Some(Arc::new(move |vnode, _, _| vnode == v4_1));
        let addr_c1 = v4_addr(12, 6881);
        let addr_c2 = v4_addr(13, 6881);
        assert_eq!(
            filter.select_target(&dht, &selector, id, addr_c1, t0),
            Some(DiscoveredTarget {
                vnode: v4_1,
                addr: addr_c1
            })
        );
        assert_eq!(
            filter.select_target(&dht, &selector, id, addr_c2, t0),
            Some(DiscoveredTarget {
                vnode: v4_1,
                addr: addr_c2
            })
        );
        let calls = dht.state.lock().unwrap().admits_called.clone();
        assert!(calls.contains(&(v4_0, id, addr_c2)));
        assert!(calls.contains(&(v4_1, id, addr_c2)));

        // Both vnodes reject -> None.
        dht.state.lock().unwrap().admit_filter = Some(Arc::new(|_, _, _| false));
        assert!(
            filter
                .select_target(&dht, &selector, id, v4_addr(14, 6881), t0)
                .is_none()
        );
    }

    #[test]
    fn discovered_node_filter_channel_full_does_not_suppress_retry() {
        let v4_0 = v4_vnode(0);
        let selector = VnodeSelector::new(&[v4_0]);
        let dht = FakeCrawlerDht::with_vnodes(vec![v4_0]);
        let filter = DiscoveredNodeFilter::with_params(nz(64), Duration::from_secs(300));
        let addr_full = v4_addr(14, 6881);
        let (tx, mut rx) = mpsc::channel::<DiscoveredTarget>(1);
        let metrics = CrawlerMetrics::default();

        let mut resp = empty_krpc_response(NodeId::new([0x22; 20]));
        resp.nodes = vec![
            CompactNodeV4::new(
                NodeId::new([0x31; 20]),
                SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 15), 6881),
            )
            .unwrap(),
            CompactNodeV4::new(
                NodeId::new([0x32; 20]),
                SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 14), 6881),
            )
            .unwrap(),
        ];
        push_discovered_nodes(&resp, &dht, &selector, &filter, &tx, &metrics);
        assert_eq!(metrics.snapshot().discovered_nodes_dropped, 1);

        assert_eq!(rx.try_recv().unwrap().addr, v4_addr(15, 6881));
        assert!(rx.try_recv().is_err());

        resp.nodes = vec![
            CompactNodeV4::new(
                NodeId::new([0x32; 20]),
                SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 14), 6881),
            )
            .unwrap(),
        ];
        push_discovered_nodes(&resp, &dht, &selector, &filter, &tx, &metrics);
        assert_eq!(
            rx.try_recv()
                .expect("retry after channel drain must succeed")
                .addr,
            addr_full
        );
    }

    #[tokio::test(start_paused = true)]
    async fn pipeline_discovered_prefilter_dedups_routes_to_admitting_vnode_and_skips_drops_metric()
    {
        let cfg = test_config();
        let v0 = v4_vnode(0);
        let v1 = v4_vnode(1);
        let src_addr = v4_addr(40, 6881);
        let admitted_unique = v4_addr(51, 6881);
        let rejected_addr = v4_addr(52, 6881);
        let admitted_id = NodeId::new([0x51; 20]);
        let rejected_id = NodeId::new([0x52; 20]);

        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![v0, v1]));
        {
            let mut g = dht.state.lock().unwrap();
            // Only v1 admits `admitted_id`; neither vnode admits `rejected_id`.
            g.admit_filter = Some(Arc::new(move |vnode, id, _| {
                vnode == v1 && id == admitted_id
            }));
            g.find_node_candidates
                .push_back(make_routed_node(v0, 0x40, src_addr));
            let mut resp = empty_krpc_response(NodeId::new([0x40; 20]));
            resp.nodes = vec![
                // Unroutable (must not be pinged or counted as dropped)
                CompactNodeV4::new(
                    admitted_id,
                    SocketAddrV4::new(Ipv4Addr::new(224, 0, 0, 1), 6881),
                )
                .unwrap(),
                // Rejected by admission filter (must not be pinged or counted as dropped)
                CompactNodeV4::new(
                    rejected_id,
                    SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 52), 6881),
                )
                .unwrap(),
                // Admitted only on v1
                CompactNodeV4::new(
                    admitted_id,
                    SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 51), 6881),
                )
                .unwrap(),
                // Duplicate of admitted_unique in same reply (must be deduped!)
                CompactNodeV4::new(
                    admitted_id,
                    SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 51), 6881),
                )
                .unwrap(),
            ];
            g.find_node_responses.insert((v0, src_addr), Ok(resp));
        }

        let (_ptx, prx) = mpsc::channel(4);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::new(FakeCrawlerFetcher::default()),
            Arc::new(FakeCrawlerStore::default()),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        pump_until(|| !dht.state.lock().unwrap().pings_called.is_empty()).await;
        tokio::time::advance(Duration::from_millis(20)).await;
        tokio::task::yield_now().await;
        let report = handle.shutdown().await;

        let pings = dht.state.lock().unwrap().pings_called.clone();
        assert_eq!(pings, vec![(v1, admitted_unique)]);
        assert!(!pings.iter().any(|&(_, a)| a == rejected_addr));
        assert_eq!(report.metrics.discovered_nodes_dropped, 0);
    }

    fn setup_grace_fanout_harness(
        seed: u8,
        fanout_nodes: &[(CanonicalAddr, Duration, Vec<SocketAddr>)],
    ) -> (
        DhtHash,
        Arc<FakeCrawlerDht>,
        Arc<FakeCrawlerFetcher>,
        Arc<FakeCrawlerStore>,
        tokio::sync::oneshot::Receiver<()>,
    ) {
        let ih = InfoHashV1::new([seed; 20]);
        let hash = ih.to_dht_hash();
        let owner = v4_vnode(0);
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let fetcher = Arc::new(FakeCrawlerFetcher::default());
        let store = Arc::new(FakeCrawlerStore::default());

        let src = v4_addr(10, 6881);
        setup_fanout_sample(
            &dht,
            owner,
            src,
            hash,
            Ok(empty_krpc_response(NodeId::new([10; 20]))),
        );

        {
            let mut g = dht.state.lock().unwrap();
            for (idx, (addr, delay, peers)) in fanout_nodes.iter().enumerate() {
                let id_byte = u8::try_from(0x20 + idx).expect("small test index");
                g.closest_nodes
                    .push(make_routed_node(owner, id_byte, *addr));
                let mut resp = empty_krpc_response(NodeId::new([id_byte; 20]));
                resp.values = peers.clone();
                g.get_peers_responses.insert((owner, *addr, hash), Ok(resp));
                if !delay.is_zero() {
                    g.get_peers_delays.insert((owner, *addr, hash), *delay);
                }
            }
        }

        let (fetch_started_tx, fetch_started_rx) = tokio::sync::oneshot::channel();
        {
            let mut fg = fetcher.state.lock().unwrap();
            fg.started_tx.insert(hash, fetch_started_tx);
            let dummy_peer: SocketAddr = "198.51.100.1:6881".parse().unwrap();
            fg.behaviors.insert(
                hash,
                success_behavior(ih, &format!("grace_{seed}"), 1024, false, dummy_peer),
            );
        }

        (hash, dht, fetcher, store, fetch_started_rx)
    }

    #[tokio::test(start_paused = true)]
    async fn get_peers_fanout_grace_window_early_exit_with_stalled_peer() {
        let mut cfg = test_config();
        cfg.crawler.triage_batch_size = nz(1);

        let peer_1: SocketAddr = "198.51.100.101:6881".parse().unwrap();
        let (hash, dht, fetcher, store, fetch_started_rx) = setup_grace_fanout_harness(
            0xD1,
            &[
                (v4_addr(20, 6881), Duration::ZERO, vec![peer_1]),
                (v4_addr(21, 6881), Duration::from_secs(60), Vec::new()),
            ],
        );

        let started = tokio::time::Instant::now();
        let (_ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::clone(&fetcher),
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        tokio::select! {
            res = fetch_started_rx => res.expect("fetcher started"),
            () = tokio::time::sleep(Duration::from_millis(350)) => {
                panic!("fan-out grace window did not exit within 350ms");
            }
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed >= GET_PEERS_FANOUT_GRACE_WINDOW && elapsed <= Duration::from_millis(350),
            "expected grace-window exit in [300ms, 350ms], got {elapsed:?}"
        );

        pump_until(|| store.snapshot_in_flight().is_empty()).await;
        let report = handle.shutdown().await;
        assert_eq!(report.metrics.get_peers_ok, 1);
        let calls = fetcher.state.lock().unwrap().calls.clone();
        assert_eq!(calls, vec![(hash, vec![peer_1])]);
    }

    #[tokio::test(start_paused = true)]
    async fn get_peers_fanout_grace_window_accumulates_second_peer_before_300ms() {
        let mut cfg = test_config();
        cfg.crawler.triage_batch_size = nz(1);

        let peer_1: SocketAddr = "198.51.100.101:6881".parse().unwrap();
        let peer_2: SocketAddr = "198.51.100.102:6881".parse().unwrap();
        let (hash, dht, fetcher, store, fetch_started_rx) = setup_grace_fanout_harness(
            0xD2,
            &[
                (v4_addr(20, 6881), Duration::ZERO, vec![peer_1]),
                (v4_addr(21, 6881), Duration::from_millis(100), vec![peer_2]),
                (v4_addr(22, 6881), Duration::from_secs(60), Vec::new()),
            ],
        );

        let started = tokio::time::Instant::now();
        let (_ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::clone(&fetcher),
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        tokio::select! {
            res = fetch_started_rx => res.expect("fetcher started"),
            () = tokio::time::sleep(Duration::from_secs(1)) => {
                panic!("fan-out grace window did not complete within 1s");
            }
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed >= GET_PEERS_FANOUT_GRACE_WINDOW && elapsed < Duration::from_secs(1),
            "expected grace-window accumulation around 300ms (< 1s), got {elapsed:?}"
        );

        pump_until(|| store.snapshot_in_flight().is_empty()).await;
        let report = handle.shutdown().await;
        assert_eq!(report.metrics.get_peers_ok, 1);
        let calls = fetcher.state.lock().unwrap().calls.clone();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, hash);
        assert_eq!(calls[0].1, vec![peer_1, peer_2]);
    }

    #[tokio::test(start_paused = true)]
    async fn get_peers_fanout_fast_exits_immediately_at_three_peers() {
        let mut cfg = test_config();
        cfg.crawler.triage_batch_size = nz(1);

        let peer_1: SocketAddr = "198.51.100.101:6881".parse().unwrap();
        let peer_2: SocketAddr = "198.51.100.102:6881".parse().unwrap();
        let peer_3: SocketAddr = "198.51.100.103:6881".parse().unwrap();
        let (hash, dht, fetcher, store, fetch_started_rx) = setup_grace_fanout_harness(
            0xD3,
            &[
                (
                    v4_addr(20, 6881),
                    Duration::ZERO,
                    vec![peer_1, peer_2, peer_3],
                ),
                (v4_addr(21, 6881), Duration::from_secs(60), Vec::new()),
            ],
        );

        let started = tokio::time::Instant::now();
        let (_ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::clone(&fetcher),
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        tokio::select! {
            res = fetch_started_rx => res.expect("fetcher started"),
            () = tokio::time::sleep(Duration::from_millis(50)) => {
                panic!("fan-out did not fast-exit within 50ms when 3 peers arrived");
            }
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(50),
            "expected immediate fast-exit (< 50ms), got {elapsed:?}"
        );

        pump_until(|| store.snapshot_in_flight().is_empty()).await;
        let report = handle.shutdown().await;
        assert_eq!(report.metrics.get_peers_ok, 1);
        let calls = fetcher.state.lock().unwrap().calls.clone();
        assert_eq!(calls, vec![(hash, vec![peer_1, peer_2, peer_3])]);
    }

    #[tokio::test(start_paused = true)]
    async fn get_peers_fanout_shutdown_during_grace_window_cancels_without_get_peers_ok() {
        let mut cfg = test_config();
        cfg.crawler.triage_batch_size = nz(1);

        let owner = v4_vnode(0);
        let peer_1: SocketAddr = "198.51.100.101:6881".parse().unwrap();
        let stalled_node = v4_addr(21, 6881);
        let (hash, dht, fetcher, store, _fetch_started_rx) = setup_grace_fanout_harness(
            0xD4,
            &[
                (v4_addr(20, 6881), Duration::ZERO, vec![peer_1]),
                (stalled_node, Duration::from_secs(60), Vec::new()),
            ],
        );
        let (stalled_started_tx, stalled_started_rx) = tokio::sync::oneshot::channel();
        dht.state
            .lock()
            .unwrap()
            .get_peers_started_tx
            .insert((owner, stalled_node, hash), stalled_started_tx);

        let started = tokio::time::Instant::now();
        let (_ptx, prx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            Arc::clone(&dht),
            prx,
            Arc::clone(&fetcher),
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        stalled_started_rx.await.expect("stalled fanout started");
        // Advance 100ms into the 300ms grace window (< 300ms) while node #2 is still stalled.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            fetcher.state.lock().unwrap().calls.is_empty(),
            "fetcher must not be invoked before grace window expires"
        );

        let report = handle.shutdown().await;
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(250),
            "shutdown during grace window must cancel immediately, got {elapsed:?}"
        );
        assert_eq!(report.metrics.get_peers_ok, 0);
        assert_eq!(fetcher.state.lock().unwrap().calls, Vec::new());
        let sg = store.state.lock().unwrap();
        assert_eq!(sg.failed, Vec::new());
        assert!(sg.in_flight.is_empty());
    }

    #[test]
    fn passive_hash_dedup_ttl_boundary_zero_backward_clock_and_unmarked_retry() {
        let earlier = std::time::Instant::now();
        let base = earlier + Duration::from_secs(100);
        let h1 = DhtHash::new([0x11; 20]);
        let h2 = DhtHash::new([0x22; 20]);

        let dedup = PassiveHashDedup::new();
        assert!(dedup.should_forward(h1, base));
        dedup.mark_forwarded(h1, base);
        assert!(!dedup.should_forward(h1, base + Duration::from_secs(59)));
        assert!(dedup.should_forward(h1, base + Duration::from_secs(60)));

        // Backward clock jump (now < seen_at) stays suppressed without panicking.
        assert!(!dedup.should_forward(h1, earlier));

        // Unmarked hash (simulating failed try_send) remains eligible for retry.
        assert!(dedup.should_forward(h2, base));
        assert!(dedup.should_forward(h2, base));

        // Duration::ZERO disables suppression completely.
        let zero_dedup = PassiveHashDedup::with_params(nz(16), Duration::ZERO);
        zero_dedup.mark_forwarded(h1, base);
        assert!(zero_dedup.should_forward(h1, base));
    }

    fn spawn_harvest_test_task(
        cap: usize,
        triage_tx: mpsc::Sender<DiscoveryItem>,
    ) -> (
        mpsc::Sender<PassiveEvent>,
        mpsc::Sender<PassiveGetPeers>,
        watch::Sender<bool>,
        JoinHandle<usize>,
    ) {
        let (ann_tx, ann_rx) = mpsc::channel(cap);
        let (gp_tx, gp_rx) = mpsc::channel(cap);
        let (sd_tx, sd_rx) = watch::channel(false);
        let task = tokio::spawn(passive_harvest_task(
            true,
            PassiveInputs {
                announces: ann_rx,
                get_peers: Some(gp_rx),
            },
            triage_tx,
            Arc::new(CrawlerMetrics::default()),
            sd_rx,
        ));
        (ann_tx, gp_tx, sd_tx, task)
    }

    #[tokio::test(start_paused = true)]
    async fn passive_harvest_task_partial_and_full_channel_closure() {
        // (a) passive_rx closes while passive_get_peers_rx continues delivering events.
        {
            let (triage_tx, mut triage_rx) = mpsc::channel(4);
            let (ann_tx, gp_tx, _sd_tx, task) = spawn_harvest_test_task(4, triage_tx);
            drop(ann_tx);
            tokio::task::yield_now().await;
            assert!(
                !task.is_finished(),
                "must stay alive while get_peers is open"
            );

            let h_gp = DhtHash::new([0xA1; 20]);
            gp_tx
                .send(PassiveGetPeers {
                    info_hash: h_gp,
                    sender: v4_addr(10, 6881),
                    vnode: v4_vnode(0),
                })
                .await
                .unwrap();
            let item = tokio::time::timeout(Duration::from_millis(100), triage_rx.recv())
                .await
                .expect("item received without busy-spin or starvation")
                .expect("item");
            assert!(matches!(item, DiscoveryItem::PassiveGetPeers { hash } if hash == h_gp));

            drop(gp_tx);
            tokio::time::timeout(Duration::from_millis(100), task)
                .await
                .expect("task exits cleanly when both channels close")
                .unwrap();
        }

        // (b) passive_get_peers_rx closes while passive_rx continues delivering AnnouncePeer.
        {
            let (triage_tx, mut triage_rx) = mpsc::channel(4);
            let (ann_tx, gp_tx, _sd_tx, task) = spawn_harvest_test_task(4, triage_tx);
            drop(gp_tx);
            tokio::task::yield_now().await;
            assert!(
                !task.is_finished(),
                "must stay alive while announces is open"
            );

            let h_ann = DhtHash::new([0xA2; 20]);
            let peer = v4_addr(20, 6881);
            ann_tx
                .send(PassiveEvent::AnnouncePeer {
                    info_hash: h_ann,
                    peer,
                    vnode: v4_vnode(0),
                })
                .await
                .unwrap();
            let item = tokio::time::timeout(Duration::from_millis(100), triage_rx.recv())
                .await
                .expect("announce received")
                .expect("item");
            assert!(matches!(
                item,
                DiscoveryItem::DirectPeer { hash, peer: p }
                    if hash == h_ann && p == peer.to_socket_addr()
            ));

            drop(ann_tx);
            tokio::time::timeout(Duration::from_millis(100), task)
                .await
                .expect("task exits cleanly when both channels close")
                .unwrap();
        }

        // (c) Both already closed exits immediately without shutdown signal.
        {
            let (ann_tx, ann_rx) = mpsc::channel(1);
            let (triage_tx, _triage_rx) = mpsc::channel(1);
            let (_sd_tx, sd_rx) = watch::channel(false);
            drop(ann_tx);
            let task = tokio::spawn(passive_harvest_task(
                true,
                PassiveInputs {
                    announces: ann_rx,
                    get_peers: None,
                },
                triage_tx,
                Arc::new(CrawlerMetrics::default()),
                sd_rx,
            ));
            tokio::time::timeout(Duration::from_millis(100), task)
                .await
                .expect("task exits cleanly without shutdown")
                .unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn passive_get_peers_bypasses_initial_query_fans_out_and_dedups_with_60s_paused_clock() {
        let mut cfg = test_config();
        cfg.crawler.triage_batch_size = nz(1);

        let owner = v4_vnode(0);
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let fetcher = Arc::new(FakeCrawlerFetcher::default());
        let store = Arc::new(FakeCrawlerStore::default());

        let ih = InfoHashV1::new([0xE1; 20]);
        let hash = ih.to_dht_hash();
        let src_node = v4_addr(10, 6881);
        let closest_node = v4_addr(20, 6881);
        let peer_1: SocketAddr = "198.51.100.201:6881".parse().unwrap();

        {
            let mut g = dht.state.lock().unwrap();
            g.closest_nodes = vec![make_routed_node(owner, 0x20, closest_node)];
        }
        insert_get_peers_values(&dht, owner, closest_node, hash, vec![peer_1]);
        fetcher.state.lock().unwrap().behaviors.insert(
            hash,
            success_behavior(ih, "passive_gp", 1024, false, peer_1),
        );

        let (_ann_tx, ann_rx) = mpsc::channel(8);
        let (gp_tx, gp_rx) = mpsc::channel(8);
        let handle = Crawler::start_with_drain_timeout_and_passive_inputs(
            &cfg,
            Arc::clone(&dht),
            PassiveInputs {
                announces: ann_rx,
                get_peers: Some(gp_rx),
            },
            Arc::clone(&fetcher),
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        gp_tx
            .send(PassiveGetPeers {
                info_hash: hash,
                sender: src_node,
                vnode: owner,
            })
            .await
            .unwrap();
        pump_until(|| {
            store.state.lock().unwrap().persisted.len() == 1
                && store.snapshot_in_flight().is_empty()
        })
        .await;

        assert_eq!(
            dht.state.lock().unwrap().get_peers_called,
            vec![(owner, closest_node, hash)],
            "PassiveGetPeers must fan out directly to closest_nodes without querying sender"
        );
        assert_eq!(
            fetcher.state.lock().unwrap().calls,
            vec![(hash, vec![peer_1])]
        );

        // Duplicate within 60s (< 60s) is deduplicated in passive_harvest_task without hitting triage.
        tokio::time::advance(Duration::from_secs(59)).await;
        gp_tx
            .send(PassiveGetPeers {
                info_hash: hash,
                sender: src_node,
                vnode: owner,
            })
            .await
            .unwrap();
        tokio::time::advance(Duration::from_millis(50)).await;
        tokio::task::yield_now().await;

        // Advance past 60s boundary -> same hash is re-forwarded to triage (counted as triaged_known).
        tokio::time::advance(Duration::from_secs(2)).await;
        gp_tx
            .send(PassiveGetPeers {
                info_hash: hash,
                sender: src_node,
                vnode: owner,
            })
            .await
            .unwrap();
        tokio::time::advance(Duration::from_millis(50)).await;
        tokio::task::yield_now().await;

        let report = handle.shutdown().await;
        assert_eq!(report.metrics.get_peers_ok, 1);
        assert_eq!(report.metrics.get_peers_fanout_queries, 1);
        assert_eq!(report.metrics.triaged_new, 1);
        assert_eq!(
            report.metrics.triaged_known, 1,
            "59s duplicate must be suppressed while 61s resend reaches triage"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn passive_get_peers_disabled_harvesting_and_empty_routing_table_drop_cleanly() {
        let owner = v4_vnode(0);

        // 1) enable_incoming_announce_harvesting == false ignores PassiveGetPeers.
        {
            let mut cfg = test_config();
            cfg.dht.enable_incoming_announce_harvesting = false;
            cfg.crawler.triage_batch_size = nz(1);

            let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
            let fetcher = Arc::new(FakeCrawlerFetcher::default());
            let store = Arc::new(FakeCrawlerStore::default());
            let (_ann_tx, ann_rx) = mpsc::channel(4);
            let (gp_tx, gp_rx) = mpsc::channel(4);
            let handle = Crawler::start_with_drain_timeout_and_passive_inputs(
                &cfg,
                Arc::clone(&dht),
                PassiveInputs {
                    announces: ann_rx,
                    get_peers: Some(gp_rx),
                },
                Arc::clone(&fetcher),
                Arc::clone(&store),
                Arc::new(FakeClock::new(1_700_000_000)),
                Duration::from_millis(50),
            )
            .unwrap();

            gp_tx
                .send(PassiveGetPeers {
                    info_hash: DhtHash::new([0xE2; 20]),
                    sender: v4_addr(10, 6881),
                    vnode: owner,
                })
                .await
                .unwrap();
            tokio::time::advance(Duration::from_millis(50)).await;
            tokio::task::yield_now().await;

            let report = handle.shutdown().await;
            assert_eq!(report.metrics.triaged_new, 0);
            assert_eq!(dht.state.lock().unwrap().get_peers_called, Vec::new());
            assert_eq!(fetcher.state.lock().unwrap().calls, Vec::new());
        }

        // 2) Cold start with empty closest_nodes drops InFlightTicket as TransientOnly (no cooldown).
        {
            let mut cfg = test_config();
            cfg.crawler.triage_batch_size = nz(1);

            let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
            let fetcher = Arc::new(FakeCrawlerFetcher::default());
            let store = Arc::new(FakeCrawlerStore::default());
            let (_ann_tx, ann_rx) = mpsc::channel(4);
            let (gp_tx, gp_rx) = mpsc::channel(4);
            let handle = Crawler::start_with_drain_timeout_and_passive_inputs(
                &cfg,
                Arc::clone(&dht),
                PassiveInputs {
                    announces: ann_rx,
                    get_peers: Some(gp_rx),
                },
                Arc::clone(&fetcher),
                Arc::clone(&store),
                Arc::new(FakeClock::new(1_700_000_000)),
                Duration::from_millis(50),
            )
            .unwrap();

            let h_cold = DhtHash::new([0xE3; 20]);
            gp_tx
                .send(PassiveGetPeers {
                    info_hash: h_cold,
                    sender: v4_addr(11, 6881),
                    vnode: owner,
                })
                .await
                .unwrap();
            pump_until(|| store.snapshot_in_flight().is_empty()).await;
            tokio::time::advance(Duration::from_millis(30)).await;

            let report = handle.shutdown().await;
            assert_eq!(report.metrics.triaged_new, 1);
            assert_eq!(report.metrics.get_peers_empty, 0);
            assert_eq!(report.metrics.get_peers_ok, 0);
            let sg = store.state.lock().unwrap();
            assert_eq!(sg.failed, Vec::new());
            assert!(sg.in_flight.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn passive_harvest_task_full_triage_drops_get_peers_without_stalling_announces() {
        let (triage_tx, mut triage_rx) = mpsc::channel(1);
        let h_pre = DhtHash::new([0xF1; 20]);
        let h_gp_drop = DhtHash::new([0xF2; 20]);
        let h_ann = DhtHash::new([0xF3; 20]);
        triage_tx
            .try_send(DiscoveryItem::DirectPeer {
                hash: h_pre,
                peer: "198.51.100.1:6881".parse().unwrap(),
            })
            .unwrap();

        let (ann_tx, gp_tx, _sd_tx, task) = spawn_harvest_test_task(4, triage_tx);

        // While triage_tx is full, PassiveGetPeers drops immediately and does NOT mark dedup.
        gp_tx
            .send(PassiveGetPeers {
                info_hash: h_gp_drop,
                sender: v4_addr(10, 6881),
                vnode: v4_vnode(0),
            })
            .await
            .unwrap();
        tokio::task::yield_now().await;

        ann_tx
            .send(PassiveEvent::AnnouncePeer {
                info_hash: h_ann,
                peer: v4_addr(11, 6881),
                vnode: v4_vnode(0),
            })
            .await
            .unwrap();

        assert_eq!(triage_rx.recv().await.unwrap().hash(), h_pre);
        assert_eq!(triage_rx.recv().await.unwrap().hash(), h_ann);

        // Re-sending h_gp_drop succeeds now because failed try_send did not mark dedup!
        gp_tx
            .send(PassiveGetPeers {
                info_hash: h_gp_drop,
                sender: v4_addr(10, 6881),
                vnode: v4_vnode(0),
            })
            .await
            .unwrap();
        assert_eq!(triage_rx.recv().await.unwrap().hash(), h_gp_drop);

        drop(ann_tx);
        drop(gp_tx);
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn passive_get_peers_full_get_peers_channel_drops_ticket_without_stalling_announces() {
        let mut cfg = test_config();
        cfg.crawler.channel_capacity = nz(1);
        cfg.crawler.get_peers_concurrency = nz(1);
        cfg.crawler.triage_batch_size = nz(1);

        let owner = v4_vnode(0);
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let fetcher = Arc::new(FakeCrawlerFetcher::default());
        let store = Arc::new(FakeCrawlerStore::default());

        let h_stall = DhtHash::new([0xF4; 20]);
        let h_fill = DhtHash::new([0xF5; 20]);
        let h_drop = DhtHash::new([0xF6; 20]);
        let ih_ann = InfoHashV1::new([0xF7; 20]);
        let h_ann = ih_ann.to_dht_hash();

        let c_node = v4_addr(30, 6881);
        let (stalled_tx, stalled_rx) = tokio::sync::oneshot::channel();
        {
            let mut g = dht.state.lock().unwrap();
            g.closest_nodes = vec![make_routed_node(owner, 0x30, c_node)];
            g.get_peers_delays
                .insert((owner, c_node, h_stall), Duration::from_secs(60));
            g.get_peers_delays
                .insert((owner, c_node, h_fill), Duration::from_secs(60));
            g.get_peers_started_tx
                .insert((owner, c_node, h_stall), stalled_tx);
        }
        let peer_ann = v4_addr(40, 6881);
        fetcher.state.lock().unwrap().behaviors.insert(
            h_ann,
            success_behavior(ih_ann, "ann_ok", 1024, false, peer_ann.to_socket_addr()),
        );

        let (ann_tx, ann_rx) = mpsc::channel(4);
        let (gp_tx, gp_rx) = mpsc::channel(4);
        let handle = Crawler::start_with_drain_timeout_and_passive_inputs(
            &cfg,
            Arc::clone(&dht),
            PassiveInputs {
                announces: ann_rx,
                get_peers: Some(gp_rx),
            },
            Arc::clone(&fetcher),
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        gp_tx
            .send(PassiveGetPeers {
                info_hash: h_stall,
                sender: v4_addr(10, 6881),
                vnode: owner,
            })
            .await
            .unwrap();
        stalled_rx.await.expect("h_stall entered get_peers");

        gp_tx
            .send(PassiveGetPeers {
                info_hash: h_fill,
                sender: v4_addr(10, 6881),
                vnode: owner,
            })
            .await
            .unwrap();
        pump_until(|| store.snapshot_in_flight().contains(&h_fill)).await;

        gp_tx
            .send(PassiveGetPeers {
                info_hash: h_drop,
                sender: v4_addr(10, 6881),
                vnode: owner,
            })
            .await
            .unwrap();
        pump_until(|| handle.metrics().triaged_new == 3).await;
        assert!(
            !store.snapshot_in_flight().contains(&h_drop),
            "dropped ClosestRoutingOnly job must release its InFlightTicket immediately"
        );

        ann_tx
            .send(PassiveEvent::AnnouncePeer {
                info_hash: h_ann,
                peer: peer_ann,
                vnode: owner,
            })
            .await
            .unwrap();

        pump_until(|| store.state.lock().unwrap().persisted.len() == 1).await;

        let report = handle.shutdown().await;
        assert_eq!(report.metrics.triaged_new, 4);
        assert!(store.snapshot_in_flight().is_empty());
    }

    fn spawn_housekeeping_test_task(
        store: Arc<FakeCrawlerStore>,
        stats_flush_interval: Duration,
    ) -> (
        Arc<CrawlerMetrics>,
        Arc<Notify>,
        watch::Sender<bool>,
        JoinHandle<usize>,
    ) {
        spawn_housekeeping_test_task_with_intervals(
            store,
            stats_flush_interval,
            Duration::from_secs(300),
        )
    }

    fn spawn_housekeeping_test_task_with_intervals(
        store: Arc<FakeCrawlerStore>,
        stats_flush_interval: Duration,
        wal_checkpoint_interval: Duration,
    ) -> (
        Arc<CrawlerMetrics>,
        Arc<Notify>,
        watch::Sender<bool>,
        JoinHandle<usize>,
    ) {
        let metrics = Arc::new(CrawlerMetrics::default());
        let ctx = PipelineCtx {
            dht: Arc::new(FakeCrawlerDht::with_vnodes(vec![v4_vnode(0)])),
            fetcher: Arc::new(FakeCrawlerFetcher::default()),
            store,
            clock: Arc::new(FakeClock::new(1_700_000_000)),
            metrics: Arc::clone(&metrics),
            drain_timeout: Duration::from_millis(50),
        };
        let notify = Arc::new(Notify::new());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(housekeeping_task(
            ctx,
            stats_flush_interval,
            wal_checkpoint_interval,
            Arc::clone(&notify),
            shutdown_rx,
        ));
        (metrics, notify, shutdown_tx, task)
    }

    #[tokio::test(start_paused = true)]
    async fn early_stats_flush_triggers_immediately_on_triage_and_resets_periodic_interval() {
        let mut cfg = test_config();
        cfg.storage.fjall.stats_flush_interval = Duration::from_secs(300);
        cfg.storage.sqlite.wal_checkpoint_interval = Duration::from_secs(600);
        cfg.crawler.triage_batch_size = nz(1);

        let owner = v4_vnode(0);
        let dht = Arc::new(FakeCrawlerDht::with_vnodes(vec![owner]));
        let fetcher = Arc::new(FakeCrawlerFetcher::default());
        let store = Arc::new(FakeCrawlerStore::default());
        let (ptx, prx) = mpsc::channel(4);

        let handle = Crawler::start_with_drain_timeout(
            &cfg,
            dht,
            prx,
            fetcher,
            Arc::clone(&store),
            Arc::new(FakeClock::new(1_700_000_000)),
            Duration::from_millis(50),
        )
        .unwrap();

        // Advance 100s (well short of 300s) so a non-reset periodic timer would fire at t=300s.
        tokio::time::advance(Duration::from_secs(100)).await;
        tokio::task::yield_now().await;
        assert_eq!(store.state.lock().unwrap().flush_calls, 0);
        assert_eq!(handle.metrics().stats_flushed, 0);

        // Simulate high-water crossing during triage_batch -> early flush runs immediately (< 1s).
        store.state.lock().unwrap().triage_sets_needs_flush = true;
        let started = Instant::now();
        ptx.send(PassiveEvent::AnnouncePeer {
            info_hash: DhtHash::new([0xA1; 20]),
            peer: v4_addr(50, 6881),
            vnode: owner,
        })
        .await
        .unwrap();

        pump_until(|| store.state.lock().unwrap().flush_calls == 1).await;
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(handle.metrics().stats_flushed, 1);
        assert!(!store.state.lock().unwrap().stats_needs_flush);

        store.state.lock().unwrap().triage_sets_needs_flush = false;

        // Advancing 250s after the early flush (t=350s, past original t=300s deadline) must NOT
        // fire a premature periodic flush because stats_interval was reset.
        tokio::time::advance(Duration::from_secs(250)).await;
        tokio::task::yield_now().await;
        assert_eq!(store.state.lock().unwrap().flush_calls, 1);
        assert_eq!(handle.metrics().stats_flushed, 1);

        // Advancing past 300s after the early flush (t=405s) triggers the periodic flush.
        tokio::time::advance(Duration::from_secs(55)).await;
        pump_until(|| store.state.lock().unwrap().flush_calls == 2).await;
        assert_eq!(handle.metrics().stats_flushed, 2);

        // Even when triage_batch returns Err, an earlier passive hit in the batch that hit
        // high-water must still trigger an immediate early flush.
        {
            let mut g = store.state.lock().unwrap();
            g.triage_sets_needs_flush = true;
            g.triage_errors_remaining = 1;
        }
        let err_started = Instant::now();
        ptx.send(PassiveEvent::AnnouncePeer {
            info_hash: DhtHash::new([0xA2; 20]),
            peer: v4_addr(51, 6881),
            vnode: owner,
        })
        .await
        .unwrap();

        pump_until(|| store.state.lock().unwrap().flush_calls == 3).await;
        assert!(err_started.elapsed() < Duration::from_secs(1));
        assert_eq!(handle.metrics().triage_errors, 1);
        assert_eq!(handle.metrics().stats_flushed, 3);

        let report = handle.shutdown().await;
        assert!(report.final_stats_flush.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn housekeeping_skips_spurious_stats_flush_notification_when_below_threshold() {
        let store = Arc::new(FakeCrawlerStore::default());
        let (metrics, notify, shutdown_tx, task) =
            spawn_housekeeping_test_task(Arc::clone(&store), Duration::from_secs(300));

        assert!(!store.stats_buffer_needs_flush());
        notify.notify_one();
        tokio::time::advance(Duration::from_millis(50)).await;
        tokio::task::yield_now().await;

        assert_eq!(store.state.lock().unwrap().flush_calls, 0);
        assert_eq!(metrics.snapshot().stats_flushed, 0);

        // Setting needs_flush without re-notifying must not trigger a flush, proving the
        // spurious notification permit was actively consumed and discarded.
        store.state.lock().unwrap().stats_needs_flush = true;
        tokio::time::advance(Duration::from_millis(50)).await;
        tokio::task::yield_now().await;
        assert_eq!(store.state.lock().unwrap().flush_calls, 0);
        assert_eq!(metrics.snapshot().stats_flushed, 0);

        let _ = shutdown_tx.send(true);
        assert_eq!(task.await.unwrap(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn housekeeping_coalesces_back_to_back_stats_flush_while_in_flight() {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();

        let store = Arc::new(FakeCrawlerStore::default());
        {
            let mut g = store.state.lock().unwrap();
            g.stats_needs_flush = true;
            g.flush_gate = Some((entered_tx, release_rx));
        }

        let (metrics, notify, shutdown_tx, task) =
            spawn_housekeeping_test_task(Arc::clone(&store), Duration::from_secs(300));

        notify.notify_one();
        entered_rx.await.expect("flush #1 entered");
        assert_eq!(store.state.lock().unwrap().flush_calls, 1);
        assert!(!store.state.lock().unwrap().stats_needs_flush);

        // While flush #1 is blocked in-flight, buffer refills to high-water and notifies 3 times.
        store.state.lock().unwrap().stats_needs_flush = true;
        notify.notify_one();
        notify.notify_one();
        notify.notify_one();

        let started = Instant::now();
        release_tx.send(()).expect("release flush #1");

        pump_until(|| store.state.lock().unwrap().flush_calls == 2).await;
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(metrics.snapshot().stats_flushed, 2);
        assert!(!store.state.lock().unwrap().stats_needs_flush);

        // Multiple in-flight notifications coalesced into a single follow-up flush.
        tokio::time::advance(Duration::from_millis(50)).await;
        tokio::task::yield_now().await;
        assert_eq!(store.state.lock().unwrap().flush_calls, 2);
        assert_eq!(metrics.snapshot().stats_flushed, 2);

        let _ = shutdown_tx.send(true);
        assert_eq!(task.await.unwrap(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn housekeeping_stats_flush_error_backoff_prevents_spin_and_shutdown_interrupts_immediately()
     {
        let store = Arc::new(FakeCrawlerStore::default());
        {
            let mut g = store.state.lock().unwrap();
            g.stats_needs_flush = true;
            g.flush_errors_remaining = 5;
        }

        let (metrics, notify, shutdown_tx, task) =
            spawn_housekeeping_test_task(Arc::clone(&store), Duration::from_secs(300));

        notify.notify_one();
        pump_until(|| metrics.snapshot().stats_flush_errors == 1).await;
        assert_eq!(store.state.lock().unwrap().flush_calls, 1);

        // Repeatedly notifying while in TRANSIENT_ERROR_BACKOFF (1s) must not spin for 500ms.
        for _ in 0..10 {
            notify.notify_one();
            tokio::time::advance(Duration::from_millis(50)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(metrics.snapshot().stats_flush_errors, 1);
        assert_eq!(store.state.lock().unwrap().flush_calls, 1);

        // After TRANSIENT_ERROR_BACKOFF (1s) elapses, stored notification triggers retry #2.
        tokio::time::advance(Duration::from_millis(550)).await;
        pump_until(|| metrics.snapshot().stats_flush_errors == 2).await;
        assert_eq!(store.state.lock().unwrap().flush_calls, 2);

        // Signalling shutdown mid-backoff exits housekeeping_task immediately (< 100ms).
        let shutdown_started = Instant::now();
        let _ = shutdown_tx.send(true);
        assert_eq!(task.await.unwrap(), 0);
        assert!(shutdown_started.elapsed() < Duration::from_millis(100));
    }

    #[tokio::test(start_paused = true)]
    async fn housekeeping_wal_checkpoint_not_starved_by_continuous_stats_flush_errors() {
        let store = Arc::new(FakeCrawlerStore::default());
        {
            let mut g = store.state.lock().unwrap();
            g.stats_needs_flush = true;
            g.flush_errors_remaining = 100;
        }

        let (metrics, notify, shutdown_tx, task) = spawn_housekeeping_test_task_with_intervals(
            Arc::clone(&store),
            Duration::from_secs(300),
            Duration::from_secs(3),
        );

        // Continuously fail and re-notify in 500ms steps so notify_one() runs mid-backoff;
        // at t=3.0s/3.5s and t=6.0s/6.5s, ckpt_interval and a stored stats_flush_notify
        // permit are simultaneously ready, and ckpt_interval must take priority.
        for _ in 0..14 {
            notify.notify_one();
            tokio::time::advance(Duration::from_millis(500)).await;
            tokio::task::yield_now().await;
        }

        assert!(metrics.snapshot().stats_flush_errors >= 6);
        assert_eq!(store.state.lock().unwrap().wal_checkpoint_calls, 2);

        let _ = shutdown_tx.send(true);
        assert_eq!(task.await.unwrap(), 0);
    }
}
