use std::sync::Arc;

use bt_config::FilterConfigResolved;
use bt_metainfo::FetchOutcome;
use bt_store::NewTorrentRecord;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinSet;

use crate::filter::{FilterOutcome, FilterRejectReason, evaluate_filter};
use crate::ticket::InFlightTicket;
use crate::traits::{Clock, CrawlerDht, CrawlerFetcher, CrawlerStore};

use super::shutdown::{
    acquire_permit_or_shutdown, drain_join_set_until, reap_join_set, recv_or_shutdown,
};
use super::{MetadataJob, PersistJob, PipelineCtx};

pub(super) struct MetadataSinks {
    pub persist: mpsc::Sender<PersistJob>,
    pub failed: mpsc::Sender<InFlightTicket>,
    pub banned: mpsc::Sender<InFlightTicket>,
}

pub(super) struct FetchTaskCtx<D, F, S, C> {
    pub ctx: PipelineCtx<D, F, S, C>,
    pub filter_cfg: FilterConfigResolved,
    pub sem: Arc<Semaphore>,
    pub metadata_rx: mpsc::Receiver<MetadataJob>,
    pub sinks: MetadataSinks,
    pub shutdown: watch::Receiver<bool>,
}

pub(super) async fn metadata_fetch_task<D, F, S, C>(task: FetchTaskCtx<D, F, S, C>) -> usize
where
    D: CrawlerDht,
    F: CrawlerFetcher,
    S: CrawlerStore,
    C: Clock,
{
    let FetchTaskCtx {
        ctx,
        filter_cfg,
        sem,
        mut metadata_rx,
        sinks,
        mut shutdown,
    } = task;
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
