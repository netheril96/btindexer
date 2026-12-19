use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bt_store::{StoreError, WalCheckpointStats};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;

use crate::metrics::{CrawlerMetrics, CrawlerMetricsSnapshot};
use crate::traits::CrawlerStore;

const SHUTDOWN_OUTER_GRACE: Duration = Duration::from_millis(250);

pub(super) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub(super) trait StoreFinalizer: Send + Sync {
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

/// Running crawler pipeline handle providing live metrics and consuming 4-phase graceful shutdown.
pub struct CrawlerHandle {
    pub(super) shutdown_tx: watch::Sender<bool>,
    pub(super) drain_timeout: Duration,
    pub(super) metrics: Arc<CrawlerMetrics>,
    pub(super) phase2_tasks: Vec<JoinHandle<usize>>,
    pub(super) sink_tasks: Vec<JoinHandle<()>>,
    pub(super) store_finalizer: Arc<dyn StoreFinalizer>,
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

pub(super) async fn wait_shutdown(shutdown: &mut watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|&s| s).await;
}

pub(super) async fn send_with_shutdown<T>(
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

pub(super) async fn sleep_or_shutdown(
    duration: Duration,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    if *shutdown.borrow() {
        return false;
    }
    tokio::select! {
        biased;
        () = wait_shutdown(shutdown) => false,
        () = tokio::time::sleep(duration) => true,
    }
}

pub(super) async fn acquire_permit_or_shutdown(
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

pub(super) async fn recv_or_shutdown<T>(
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

pub(super) fn reap_join_set(join_set: &mut JoinSet<()>) {
    while join_set.try_join_next().is_some() {}
}

pub(super) async fn drain_join_set_until(
    join_set: &mut JoinSet<()>,
    drain_timeout: Duration,
) -> usize {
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
