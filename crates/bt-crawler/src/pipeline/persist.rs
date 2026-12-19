use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bt_config::{BackoffPolicy, ResolvedConfig};
use bt_dht::Bep51Outcome;
use bt_protocol::id::DhtHash;
use bt_store::TriageDecision;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior};

use crate::batcher::{next_batch, next_batch_until_shutdown};
use crate::metrics::CrawlerMetrics;
use crate::ticket::InFlightTicket;
use crate::traits::{Clock, CrawlerDht, CrawlerFetcher, CrawlerStore};

use super::shutdown::{send_with_shutdown, sleep_or_shutdown, wait_shutdown};
use super::{
    DiscoveryItem, GetPeersJob, GetPeersOrigin, MetadataJob, PersistJob, PipelineCtx,
    SampleBatchTracker, TriageDispatch,
};

pub(super) const TRANSIENT_ERROR_BACKOFF: Duration = Duration::from_secs(1);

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

pub(super) struct TriageChannels {
    pub rx: mpsc::Receiver<DiscoveryItem>,
    pub get_peers_tx: mpsc::Sender<GetPeersJob>,
    pub metadata_tx: mpsc::Sender<MetadataJob>,
    pub stats_flush_notify: Arc<Notify>,
}

pub(super) struct TriageTaskCtx<D, F, S, C> {
    pub ctx: PipelineCtx<D, F, S, C>,
    pub batch_size: NonZeroUsize,
    pub batch_wait: Duration,
    pub channels: TriageChannels,
    pub shutdown: watch::Receiver<bool>,
}

pub(super) async fn triage_task<D, F, S, C>(task: TriageTaskCtx<D, F, S, C>) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let TriageTaskCtx {
        ctx,
        batch_size,
        batch_wait,
        mut channels,
        mut shutdown,
    } = task;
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

pub(super) struct SinkSpawnCtx<'a, D, F, S, C> {
    pub ctx: &'a PipelineCtx<D, F, S, C>,
    pub cfg: &'a ResolvedConfig,
    pub persist_rx: mpsc::Receiver<PersistJob>,
    pub failed_rx: mpsc::Receiver<InFlightTicket>,
    pub banned_rx: mpsc::Receiver<InFlightTicket>,
    pub shutdown_rx: &'a watch::Receiver<bool>,
}

pub(super) fn spawn_sink_tasks<D, F, S, C>(
    spawn: SinkSpawnCtx<'_, D, F, S, C>,
) -> Vec<JoinHandle<()>>
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    vec![
        tokio::spawn(persist_task(PersistTaskCtx {
            ctx: spawn.ctx.clone(),
            batch_size: spawn.cfg.storage.sqlite.persist_batch_size,
            batch_wait: spawn.cfg.storage.sqlite.persist_batch_interval,
            persist_rx: spawn.persist_rx,
            shutdown: spawn.shutdown_rx.clone(),
        })),
        tokio::spawn(failed_task(FailedTaskCtx {
            ctx: spawn.ctx.clone(),
            batch_size: spawn.cfg.crawler.triage_batch_size,
            batch_wait: spawn.cfg.crawler.triage_batch_wait,
            backoff: spawn.cfg.crawler.failed_hash_backoff,
            failed_rx: spawn.failed_rx,
            shutdown: spawn.shutdown_rx.clone(),
        })),
        tokio::spawn(banned_task(BannedTaskCtx {
            ctx: spawn.ctx.clone(),
            batch_size: spawn.cfg.crawler.triage_batch_size,
            batch_wait: spawn.cfg.crawler.triage_batch_wait,
            banned_rx: spawn.banned_rx,
            shutdown: spawn.shutdown_rx.clone(),
        })),
    ]
}

struct PersistTaskCtx<D, F, S, C> {
    ctx: PipelineCtx<D, F, S, C>,
    batch_size: NonZeroUsize,
    batch_wait: Duration,
    persist_rx: mpsc::Receiver<PersistJob>,
    shutdown: watch::Receiver<bool>,
}

async fn persist_task<D, F, S, C>(task: PersistTaskCtx<D, F, S, C>)
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let PersistTaskCtx {
        ctx,
        batch_size,
        batch_wait,
        mut persist_rx,
        mut shutdown,
    } = task;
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

struct FailedTaskCtx<D, F, S, C> {
    ctx: PipelineCtx<D, F, S, C>,
    batch_size: NonZeroUsize,
    batch_wait: Duration,
    backoff: BackoffPolicy,
    failed_rx: mpsc::Receiver<InFlightTicket>,
    shutdown: watch::Receiver<bool>,
}

async fn failed_task<D, F, S, C>(task: FailedTaskCtx<D, F, S, C>)
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let FailedTaskCtx {
        ctx,
        batch_size,
        batch_wait,
        backoff,
        mut failed_rx,
        mut shutdown,
    } = task;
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

struct BannedTaskCtx<D, F, S, C> {
    ctx: PipelineCtx<D, F, S, C>,
    batch_size: NonZeroUsize,
    batch_wait: Duration,
    banned_rx: mpsc::Receiver<InFlightTicket>,
    shutdown: watch::Receiver<bool>,
}

async fn banned_task<D, F, S, C>(task: BannedTaskCtx<D, F, S, C>)
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let BannedTaskCtx {
        ctx,
        batch_size,
        batch_wait,
        mut banned_rx,
        mut shutdown,
    } = task;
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

pub(super) async fn housekeeping_task<D, F, S, C>(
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
