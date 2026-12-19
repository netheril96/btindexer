//! Bounded-channel async DHT crawling pipeline and 4-phase graceful shutdown.

mod dedup;
mod discovery;
mod fetch;
mod persist;
mod shutdown;

#[cfg(test)]
mod tests;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bt_config::ResolvedConfig;
use bt_dht::{CanonicalAddr, IpFamily, PassiveEvent, PassiveGetPeers, VirtualNodeId};
use bt_protocol::id::{DhtHash, NodeId};
use rand::RngCore as _;
use tokio::sync::{Notify, Semaphore, mpsc, watch};

use crate::error::CrawlerError;
use crate::metrics::CrawlerMetrics;
use crate::ticket::InFlightTicket;
use crate::traits::{Clock, CrawlerDht, CrawlerFetcher, CrawlerStore};

use dedup::DiscoveredNodeFilter;
use discovery::{
    DhtTaskSpawnCtx, GetPeersChannels, GetPeersTaskCtx, get_peers_task, passive_harvest_task,
    spawn_dht_tasks,
};
use fetch::{FetchTaskCtx, MetadataSinks, metadata_fetch_task};
use persist::{
    SinkSpawnCtx, TriageChannels, TriageTaskCtx, housekeeping_task, spawn_sink_tasks, triage_task,
};
pub use shutdown::{CrawlerHandle, CrawlerShutdownReport};

/// Hard upper bound on bounded channel capacity (`1_048_576`) preventing OOM/Tokio panics.
pub const MAX_CHANNEL_CAPACITY: usize = 1_048_576;

/// Default bounded drain window for Phase 2 of graceful shutdown (`10s`).
pub const DEFAULT_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// Passive DHT event streams consumed by [`Crawler`].
#[derive(Debug)]
pub struct PassiveInputs {
    /// High-priority verified `announce_peer` stream.
    pub announces: mpsc::Receiver<PassiveEvent>,
    /// Optional low-priority inbound `get_peers` info-hash stream.
    pub get_peers: Option<mpsc::Receiver<PassiveGetPeers>>,
}

/// Entrypoint for launching the async DHT crawling pipeline.
#[derive(Debug, Clone, Copy)]
pub struct Crawler;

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

    let mut phase2_tasks = spawn_dht_tasks(DhtTaskSpawnCtx {
        ctx: &ctx,
        cfg,
        selector: Arc::clone(&selector),
        discovered_filter: Arc::clone(&discovered_filter),
        target_tx,
        target_rx,
        discovered_tx: discovered_tx.clone(),
        discovered_rx,
        triage_tx: triage_tx.clone(),
        shutdown_rx: &shutdown_rx,
    });
    phase2_tasks.extend([
        tokio::spawn(passive_harvest_task(
            cfg.dht.enable_incoming_announce_harvesting,
            passive,
            triage_tx,
            Arc::clone(&ctx.metrics),
            shutdown_rx.clone(),
        )),
        tokio::spawn(triage_task(TriageTaskCtx {
            ctx: ctx.clone(),
            batch_size: cfg.crawler.triage_batch_size,
            batch_wait: cfg.crawler.triage_batch_wait,
            channels: TriageChannels {
                rx: triage_rx,
                get_peers_tx,
                metadata_tx: metadata_tx.clone(),
                stats_flush_notify: Arc::clone(&stats_flush_notify),
            },
            shutdown: shutdown_rx.clone(),
        })),
        tokio::spawn(get_peers_task(GetPeersTaskCtx {
            ctx: ctx.clone(),
            selector,
            discovered_filter,
            max_peers_per_torrent: cfg.metainfo.max_peers_per_torrent,
            sem: get_peers_sem,
            channels: GetPeersChannels {
                rx: get_peers_rx,
                discovered_tx,
                metadata_tx,
                failed_tx: failed_tx.clone(),
            },
            shutdown: shutdown_rx.clone(),
        })),
        tokio::spawn(metadata_fetch_task(FetchTaskCtx {
            ctx: ctx.clone(),
            filter_cfg: cfg.crawler.filter.clone(),
            sem: metadata_sem,
            metadata_rx,
            sinks: MetadataSinks {
                persist: persist_tx,
                failed: failed_tx,
                banned: banned_tx,
            },
            shutdown: shutdown_rx.clone(),
        })),
        tokio::spawn(housekeeping_task(
            ctx.clone(),
            cfg.storage.fjall.stats_flush_interval,
            cfg.storage.sqlite.wal_checkpoint_interval,
            stats_flush_notify,
            shutdown_rx.clone(),
        )),
    ]);

    let sink_tasks = spawn_sink_tasks(SinkSpawnCtx {
        ctx: &ctx,
        cfg,
        persist_rx,
        failed_rx,
        banned_rx,
        shutdown_rx: &shutdown_rx,
    });

    CrawlerHandle {
        shutdown_tx,
        drain_timeout: ctx.drain_timeout,
        metrics: ctx.metrics,
        phase2_tasks,
        sink_tasks,
        store_finalizer,
    }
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

struct SampleBatchTracker {
    owner: VirtualNodeId,
    id: NodeId,
    remote_interval: Option<u32>,
    remaining: AtomicUsize,
    new_found: AtomicUsize,
    had_triage_error: AtomicBool,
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
        peer: SocketAddr,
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
    peers: Vec<SocketAddr>,
}

struct PersistJob {
    ticket: InFlightTicket,
    record: bt_store::NewTorrentRecord,
}

enum TriageDispatch {
    GetPeers(GetPeersJob),
    Metadata(MetadataJob),
}
