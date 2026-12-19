use std::collections::HashSet;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bt_config::ResolvedConfig;
use bt_dht::{
    Bep51Outcome, CanonicalAddr, IpFamily, PassiveEvent, RoutedNode, RpcError, VirtualNodeId,
    canonicalize_socket_addr,
};
use bt_protocol::id::{DhtHash, NodeId};
use bt_protocol::krpc::{KrpcErrorCode, KrpcResponse};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, MissedTickBehavior};

use crate::metrics::CrawlerMetrics;
use crate::ticket::InFlightTicket;
use crate::traits::{Clock, CrawlerDht, CrawlerFetcher, CrawlerStore};

use super::dedup::{DiscoveredNodeFilter, PassiveHashDedup};
use super::shutdown::{
    acquire_permit_or_shutdown, drain_join_set_until, reap_join_set, recv_or_shutdown,
    send_with_shutdown, sleep_or_shutdown, wait_shutdown,
};
use super::{
    DiscoveredTarget, DiscoveryItem, GetPeersJob, GetPeersOrigin, MetadataJob, PassiveInputs,
    PipelineCtx, SampleBatchTracker, VnodeSelector, random_node_id,
};

pub(super) const BOOTSTRAP_INTERVAL: Duration = Duration::from_mins(10);
const BOOTSTRAP_RETRY_ON_ERR: Duration = Duration::from_secs(15);
const PING_MAINTENANCE_INTERVAL: Duration = Duration::from_secs(10);
const EMPTY_CANDIDATE_BACKOFF: Duration = Duration::from_millis(100);
const GET_PEERS_FANOUT_EXTRA_NODES: usize = 3;
const GET_PEERS_FANOUT_FAST_EXIT_PEERS: usize = 3;
pub(super) const GET_PEERS_FANOUT_GRACE_WINDOW: Duration = Duration::from_millis(300);
const GET_PEERS_MIN_PEERS_BEFORE_FANOUT: usize = 1;

pub(super) struct DhtTaskSpawnCtx<'a, D, F, S, C> {
    pub ctx: &'a PipelineCtx<D, F, S, C>,
    pub cfg: &'a ResolvedConfig,
    pub selector: Arc<VnodeSelector>,
    pub discovered_filter: Arc<DiscoveredNodeFilter>,
    pub target_tx: watch::Sender<NodeId>,
    pub target_rx: watch::Receiver<NodeId>,
    pub discovered_tx: mpsc::Sender<DiscoveredTarget>,
    pub discovered_rx: mpsc::Receiver<DiscoveredTarget>,
    pub triage_tx: mpsc::Sender<DiscoveryItem>,
    pub shutdown_rx: &'a watch::Receiver<bool>,
}

pub(super) fn spawn_dht_tasks<D, F, S, C>(
    spawn: DhtTaskSpawnCtx<'_, D, F, S, C>,
) -> Vec<JoinHandle<usize>>
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let find_node_conc = spawn.cfg.crawler.find_node_concurrency.get();
    let sample_conc = spawn.cfg.crawler.sample_concurrency.get();

    vec![
        tokio::spawn(target_rotator_task(
            spawn.cfg.dht.find_node_target_rotate,
            spawn.target_tx,
            spawn.shutdown_rx.clone(),
        )),
        tokio::spawn(bootstrap_task(
            spawn.ctx.clone(),
            Arc::clone(&spawn.selector),
            Arc::new(Semaphore::new(find_node_conc)),
            spawn.shutdown_rx.clone(),
        )),
        tokio::spawn(persisted_seed_task(
            spawn.ctx.clone(),
            Arc::clone(&spawn.selector),
            Arc::new(Semaphore::new(find_node_conc)),
            spawn.shutdown_rx.clone(),
        )),
        tokio::spawn(ping_maintenance_task(
            spawn.ctx.clone(),
            Arc::new(Semaphore::new(find_node_conc)),
            spawn.shutdown_rx.clone(),
        )),
        tokio::spawn(find_node_task(FindNodeTaskCtx {
            ctx: spawn.ctx.clone(),
            selector: Arc::clone(&spawn.selector),
            discovered_filter: Arc::clone(&spawn.discovered_filter),
            sem: Arc::new(Semaphore::new(find_node_conc)),
            batch_limit: find_node_conc,
            target_rx: spawn.target_rx.clone(),
            discovered_tx: spawn.discovered_tx.clone(),
            shutdown: spawn.shutdown_rx.clone(),
        })),
        tokio::spawn(ping_discovered_task(
            spawn.ctx.clone(),
            Arc::new(Semaphore::new(find_node_conc)),
            spawn.discovered_rx,
            spawn.shutdown_rx.clone(),
        )),
        tokio::spawn(sample_infohashes_task(SampleTaskCtx {
            ctx: spawn.ctx.clone(),
            selector: spawn.selector,
            discovered_filter: spawn.discovered_filter,
            sem: Arc::new(Semaphore::new(sample_conc)),
            batch_limit: sample_conc,
            target_rx: spawn.target_rx,
            discovered_tx: spawn.discovered_tx,
            triage_tx: spawn.triage_tx,
            shutdown: spawn.shutdown_rx.clone(),
        })),
    ]
}

pub(super) fn push_discovered_nodes<D: CrawlerDht>(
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

struct FindNodeTaskCtx<D, F, S, C> {
    ctx: PipelineCtx<D, F, S, C>,
    selector: Arc<VnodeSelector>,
    discovered_filter: Arc<DiscoveredNodeFilter>,
    sem: Arc<Semaphore>,
    batch_limit: usize,
    target_rx: watch::Receiver<NodeId>,
    discovered_tx: mpsc::Sender<DiscoveredTarget>,
    shutdown: watch::Receiver<bool>,
}

async fn find_node_task<D, F, S, C>(task: FindNodeTaskCtx<D, F, S, C>) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let FindNodeTaskCtx {
        ctx,
        selector,
        discovered_filter,
        sem,
        batch_limit,
        target_rx,
        discovered_tx,
        mut shutdown,
    } = task;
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

struct SampleTaskCtx<D, F, S, C> {
    ctx: PipelineCtx<D, F, S, C>,
    selector: Arc<VnodeSelector>,
    discovered_filter: Arc<DiscoveredNodeFilter>,
    sem: Arc<Semaphore>,
    batch_limit: usize,
    target_rx: watch::Receiver<NodeId>,
    discovered_tx: mpsc::Sender<DiscoveredTarget>,
    triage_tx: mpsc::Sender<DiscoveryItem>,
    shutdown: watch::Receiver<bool>,
}

async fn sample_infohashes_task<D, F, S, C>(task: SampleTaskCtx<D, F, S, C>) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let SampleTaskCtx {
        ctx,
        selector,
        discovered_filter,
        sem,
        batch_limit,
        target_rx,
        discovered_tx,
        triage_tx,
        mut shutdown,
    } = task;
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

pub(super) async fn passive_harvest_task(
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

pub(super) struct GetPeersChannels {
    pub rx: mpsc::Receiver<GetPeersJob>,
    pub discovered_tx: mpsc::Sender<DiscoveredTarget>,
    pub metadata_tx: mpsc::Sender<MetadataJob>,
    pub failed_tx: mpsc::Sender<InFlightTicket>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EmptyAttemptOutcome {
    TransientOnly,
    FailedRpc,
    RespondedEmpty,
}

impl EmptyAttemptOutcome {
    pub(super) const fn merge(self, next: Self) -> Self {
        match (self, next) {
            (Self::RespondedEmpty, _) | (_, Self::RespondedEmpty) => Self::RespondedEmpty,
            (Self::FailedRpc, _) | (_, Self::FailedRpc) => Self::FailedRpc,
            (Self::TransientOnly, Self::TransientOnly) => Self::TransientOnly,
        }
    }
}

pub(super) fn merge_dialable_peers(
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

pub(super) fn select_fanout_candidates(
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

struct FanoutRequest<'a> {
    hash: DhtHash,
    exclude_source: Option<CanonicalAddr>,
    initial_reply: Option<&'a KrpcResponse>,
}

async fn run_get_peers_fanout<D: CrawlerDht>(
    worker: &GetPeersWorkerCtx<D>,
    child_shutdown: &mut watch::Receiver<bool>,
    req: FanoutRequest<'_>,
    outcome: &mut EmptyAttemptOutcome,
    acc: &mut PeerAccumulator,
) -> bool {
    let target_id = NodeId::new(*req.hash.as_bytes());
    let routing_closest = tokio::select! {
        biased;
        () = wait_shutdown(child_shutdown) => return true,
        nodes = worker.dht.closest_nodes(target_id, GET_PEERS_FANOUT_EXTRA_NODES + 1) => nodes,
    };

    if *child_shutdown.borrow() {
        return true;
    }

    let candidates = select_fanout_candidates(
        req.hash,
        req.exclude_source,
        req.initial_reply,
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
        let hash = req.hash;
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
            FanoutRequest {
                hash,
                exclude_source,
                initial_reply: initial_reply.as_ref(),
            },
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

pub(super) struct GetPeersTaskCtx<D, F, S, C> {
    pub ctx: PipelineCtx<D, F, S, C>,
    pub selector: Arc<VnodeSelector>,
    pub discovered_filter: Arc<DiscoveredNodeFilter>,
    pub max_peers_per_torrent: NonZeroUsize,
    pub sem: Arc<Semaphore>,
    pub channels: GetPeersChannels,
    pub shutdown: watch::Receiver<bool>,
}

pub(super) async fn get_peers_task<D, F, S, C>(task: GetPeersTaskCtx<D, F, S, C>) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let GetPeersTaskCtx {
        ctx,
        selector,
        discovered_filter,
        max_peers_per_torrent,
        sem,
        mut channels,
        mut shutdown,
    } = task;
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
