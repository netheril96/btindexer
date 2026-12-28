use std::io;
use std::sync::{Arc, OnceLock};

use bt_config::{SearchConfigResolved, StorageConfigResolved, current_unix_secs};
use bt_crawler::{CrawlerMetrics, CrawlerMetricsSnapshot};
use bt_dht::DhtMetrics;
use bt_metainfo::MetainfoMetrics;
use bt_search::{SearchIndexMetrics, SearchIndexReader, StatsLookup};
use bt_store::{
    BackfillCancellation, ReadOnlyLookupStore, SqliteMetadataReader, StoreError, SwarmStats,
    TorrentId, TorrentStore, TorrentWithStats, inspect_derived_watermark,
};
use tokio::sync::watch;

use crate::api::{HealthService, LookupService, ServiceFuture, StatsService};
use crate::cli::LookupHash;
use crate::dto::{
    CrawlerStatsDto, DhtStatsDto, MetainfoStatsDto, SearchIndexStatsDto, ServerMode, StatsDto,
    StoreStatsDto,
};
use crate::error::{ApiError, LookupError};

pub(super) fn collect_readonly_stats(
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

pub(super) struct ReadOnlyStatsLookup(pub(super) Arc<ReadOnlyLookupStore>);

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

pub(super) struct ReadOnlyDerivedLookupService {
    pub(super) store: Arc<ReadOnlyLookupStore>,
    pub(super) shutdown_rx: watch::Receiver<bool>,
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

pub(super) struct LiveLookupService {
    pub(super) store: Arc<TorrentStore>,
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

pub(super) struct ReadOnlyDerivedStatsService {
    pub(super) store: Arc<ReadOnlyLookupStore>,
    pub(super) search_reader: Option<SearchIndexReader>,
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
pub(super) struct LiveStatsService {
    pub(super) store: Arc<TorrentStore>,
    pub(super) search_index: Option<(SearchIndexReader, Arc<SearchIndexMetrics>)>,
    pub(super) dht_metrics: Arc<DhtMetrics>,
    pub(super) metainfo_metrics: Arc<MetainfoMetrics>,
    pub(super) crawler_metrics: Arc<OnceLock<Arc<CrawlerMetrics>>>,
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

            let crawler_snap = crawler_metrics
                .get()
                .map_or_else(CrawlerMetricsSnapshot::default, |metrics| {
                    metrics.snapshot()
                });

            Ok(StatsDto {
                mode: ServerMode::Daemon,
                store: StoreStatsDto::from(store_stats),
                search_index: search_dto,
                dht: Some(DhtStatsDto::from(dht_metrics.snapshot())),
                metainfo: Some(MetainfoStatsDto::from(metainfo_metrics.snapshot())),
                crawler: Some(CrawlerStatsDto::from(crawler_snap)),
            })
        })
    }
}

pub(super) struct ReadOnlyHealthService {
    pub(super) store: Arc<ReadOnlyLookupStore>,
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

pub(super) struct LiveHealthService {
    pub(super) store: Arc<TorrentStore>,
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
