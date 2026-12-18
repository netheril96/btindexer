//! Narrow dependency-inversion seams and live production adapters for `bt-crawler`.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use bt_config::{BackoffPolicy, BootstrapNode, IpFamilies};
use bt_dht::{
    Bep51Outcome, BootstrapOutcome, CanonicalAddr, DhtError, DhtService, RoutedNode, RpcError,
    TokioHostResolver, VirtualNodeId,
};
use bt_metainfo::{FetchOutcome, LiveMetadataFetcher};
use bt_protocol::id::{DhtHash, NodeId};
use bt_protocol::krpc::KrpcResponse;
use bt_store::{
    NewTorrentRecord, PersistBatchOutcome, StoreError, TorrentStore, TriageDecision,
    WalCheckpointStats,
};

/// Narrow DHT engine seam used by the crawler pipeline.
pub trait CrawlerDht: Send + Sync + 'static {
    /// Returns all active virtual node IDs managed by this DHT instance.
    fn vnodes(&self) -> Vec<VirtualNodeId>;

    /// Returns warm-start seed addresses loaded from persisted DHT contacts.
    fn initial_seed_nodes(&self) -> Vec<CanonicalAddr> {
        Vec::new()
    }

    /// Resolves configured bootstrap endpoints across enabled IP families.
    fn resolve_bootstrap(&self) -> impl Future<Output = Result<BootstrapOutcome, DhtError>> + Send;

    /// Sends a KRPC `ping` query from `vnode` to `target`.
    fn query_ping_on(
        &self,
        vnode: VirtualNodeId,
        target: CanonicalAddr,
    ) -> impl Future<Output = Result<KrpcResponse, RpcError>> + Send;

    /// Sends a KRPC `find_node` query from `vnode` to `target` seeking `sought`.
    fn query_find_node_on(
        &self,
        vnode: VirtualNodeId,
        target: CanonicalAddr,
        sought: NodeId,
    ) -> impl Future<Output = Result<KrpcResponse, RpcError>> + Send;

    /// Sends a KRPC `get_peers` query from `vnode` to `target` for `info_hash`.
    fn query_get_peers_on(
        &self,
        vnode: VirtualNodeId,
        target: CanonicalAddr,
        info_hash: DhtHash,
    ) -> impl Future<Output = Result<KrpcResponse, RpcError>> + Send;

    /// Sends a BEP 51 `sample_infohashes` query from `vnode` to `target` seeking `sought`.
    fn query_sample_infohashes_on(
        &self,
        vnode: VirtualNodeId,
        target: CanonicalAddr,
        sought: NodeId,
    ) -> impl Future<Output = Result<KrpcResponse, RpcError>> + Send;

    /// Selects up to `limit` BEP 51 sampling candidates.
    fn sample_candidates(&self, limit: usize) -> impl Future<Output = Vec<RoutedNode>> + Send;

    /// Selects up to `limit` `find_node` exploration candidates.
    fn find_node_candidates(&self, limit: usize) -> impl Future<Output = Vec<RoutedNode>> + Send;

    /// Selects up to `limit` stale routing-table contacts for liveness checks.
    fn stale_nodes(&self, limit: usize) -> impl Future<Output = Vec<RoutedNode>> + Send;

    /// Returns up to `limit` globally XOR-closest routing-table contacts to `target`.
    fn closest_nodes(
        &self,
        _target: NodeId,
        _limit: usize,
    ) -> impl Future<Output = Vec<RoutedNode>> + Send {
        std::future::ready(Vec::new())
    }

    /// Records a BEP 51 `sample_infohashes` outcome for `id` on `vnode`.
    fn record_bep51_outcome(
        &self,
        vnode: VirtualNodeId,
        id: NodeId,
        outcome: Bep51Outcome,
    ) -> impl Future<Output = ()> + Send;

    /// Records an RPC failure for node `id` on `vnode`.
    fn record_failure_by_id(
        &self,
        vnode: VirtualNodeId,
        id: NodeId,
    ) -> impl Future<Output = ()> + Send;

    /// Records an RPC failure for node address `addr` on `vnode`.
    fn record_failure_by_addr(
        &self,
        vnode: VirtualNodeId,
        addr: CanonicalAddr,
    ) -> impl Future<Output = ()> + Send;

    /// Synchronously checks whether `vnode`'s routing table would admit a newly discovered
    /// `(id, addr)` contact (defaults to `true` for test doubles).
    fn admits_discovered_node(
        &self,
        _vnode: VirtualNodeId,
        _id: NodeId,
        _addr: CanonicalAddr,
    ) -> bool {
        true
    }
}

/// Production [`CrawlerDht`] adapter backed by [`DhtService`] and [`TokioHostResolver`].
#[derive(Debug, Clone)]
pub struct LiveCrawlerDht {
    /// Active dual-stack DHT service.
    pub service: Arc<DhtService>,
    /// Configured bootstrap node addresses/hostnames.
    pub bootstrap_nodes: Vec<BootstrapNode>,
    /// Enabled IP address families.
    pub families: IpFamilies,
    seed_nodes: Vec<CanonicalAddr>,
}

impl LiveCrawlerDht {
    /// Creates a new live DHT adapter from an active [`DhtService`], bootstrap nodes, and IP families.
    #[must_use]
    pub const fn new(
        service: Arc<DhtService>,
        bootstrap_nodes: Vec<BootstrapNode>,
        families: IpFamilies,
    ) -> Self {
        Self {
            service,
            bootstrap_nodes,
            families,
            seed_nodes: Vec::new(),
        }
    }

    /// Attaches warm-start seed contacts to ping once on crawler startup.
    #[must_use]
    pub fn with_seed_nodes(mut self, seeds: Vec<CanonicalAddr>) -> Self {
        self.seed_nodes = seeds;
        self
    }
}

impl CrawlerDht for LiveCrawlerDht {
    fn vnodes(&self) -> Vec<VirtualNodeId> {
        self.service.vnodes().to_vec()
    }

    fn initial_seed_nodes(&self) -> Vec<CanonicalAddr> {
        self.seed_nodes.clone()
    }

    async fn resolve_bootstrap(&self) -> Result<BootstrapOutcome, DhtError> {
        bt_dht::resolve_bootstrap_nodes(&self.bootstrap_nodes, &self.families, &TokioHostResolver)
            .await
    }

    async fn query_ping_on(
        &self,
        vnode: VirtualNodeId,
        target: CanonicalAddr,
    ) -> Result<KrpcResponse, RpcError> {
        self.service.query_ping_on(vnode, target).await
    }

    async fn query_find_node_on(
        &self,
        vnode: VirtualNodeId,
        target: CanonicalAddr,
        sought: NodeId,
    ) -> Result<KrpcResponse, RpcError> {
        self.service.query_find_node_on(vnode, target, sought).await
    }

    async fn query_get_peers_on(
        &self,
        vnode: VirtualNodeId,
        target: CanonicalAddr,
        info_hash: DhtHash,
    ) -> Result<KrpcResponse, RpcError> {
        self.service
            .query_get_peers_on(vnode, target, info_hash)
            .await
    }

    async fn query_sample_infohashes_on(
        &self,
        vnode: VirtualNodeId,
        target: CanonicalAddr,
        sought: NodeId,
    ) -> Result<KrpcResponse, RpcError> {
        self.service
            .query_sample_infohashes_on(vnode, target, sought)
            .await
    }

    async fn sample_candidates(&self, limit: usize) -> Vec<RoutedNode> {
        self.service.sample_candidates(limit).await
    }

    async fn find_node_candidates(&self, limit: usize) -> Vec<RoutedNode> {
        self.service.find_node_candidates(limit).await
    }

    async fn stale_nodes(&self, limit: usize) -> Vec<RoutedNode> {
        self.service.stale_nodes(limit).await
    }

    async fn closest_nodes(&self, target: NodeId, limit: usize) -> Vec<RoutedNode> {
        self.service.closest_nodes(target, limit).await
    }

    async fn record_bep51_outcome(&self, vnode: VirtualNodeId, id: NodeId, outcome: Bep51Outcome) {
        match self.service.record_bep51_outcome(vnode, id, outcome).await {
            Ok(_) => {}
            Err(RpcError::Shutdown) => {
                tracing::debug!(%vnode, %id, "ignoring BEP 51 outcome feedback during DHT shutdown");
            }
            Err(err) => {
                tracing::warn!(%vnode, %id, %err, "failed to record BEP 51 outcome");
            }
        }
    }

    async fn record_failure_by_id(&self, vnode: VirtualNodeId, id: NodeId) {
        match self.service.record_failure_by_id(vnode, id).await {
            Ok(_) => {}
            Err(RpcError::Shutdown) => {
                tracing::debug!(%vnode, %id, "ignoring failure-by-id feedback during DHT shutdown");
            }
            Err(err) => {
                tracing::warn!(%vnode, %id, %err, "failed to record node failure by id");
            }
        }
    }

    async fn record_failure_by_addr(&self, vnode: VirtualNodeId, addr: CanonicalAddr) {
        match self.service.record_failure_by_addr(vnode, addr).await {
            Ok(_) => {}
            Err(RpcError::Shutdown) => {
                tracing::debug!(%vnode, %addr, "ignoring failure-by-addr feedback during DHT shutdown");
            }
            Err(err) => {
                tracing::warn!(%vnode, %addr, %err, "failed to record node failure by addr");
            }
        }
    }

    fn admits_discovered_node(
        &self,
        vnode: VirtualNodeId,
        id: NodeId,
        addr: CanonicalAddr,
    ) -> bool {
        self.service.would_admit_discovered(vnode, id, addr)
    }
}

/// Narrow metadata fetcher seam used by the crawler pipeline.
pub trait CrawlerFetcher: Send + Sync + 'static {
    /// Fetches and verifies metainfo for `expected_dht_hash` from candidate `peers`.
    fn fetch(
        &self,
        expected_dht_hash: DhtHash,
        peers: &[SocketAddr],
    ) -> impl Future<Output = FetchOutcome> + Send;
}

/// Production [`CrawlerFetcher`] adapter wrapping [`LiveMetadataFetcher`].
#[derive(Debug, Clone)]
pub struct LiveCrawlerFetcher(pub LiveMetadataFetcher);

impl CrawlerFetcher for LiveCrawlerFetcher {
    async fn fetch(&self, expected_dht_hash: DhtHash, peers: &[SocketAddr]) -> FetchOutcome {
        self.0.fetch(expected_dht_hash, peers).await
    }
}

/// Narrow storage seam used by the crawler pipeline.
pub trait CrawlerStore: Send + Sync + 'static {
    /// Evaluates candidate info-hashes against triage cache and derived storage.
    fn triage_batch(
        &self,
        hashes: &[DhtHash],
        now_unix: u64,
    ) -> impl Future<Output = Result<Vec<(DhtHash, TriageDecision)>, StoreError>> + Send;

    /// Persists a batch of verified torrent records to permanent SQLite and derived Fjall stores.
    fn persist_batch(
        &self,
        records: &[NewTorrentRecord],
    ) -> impl Future<Output = Result<PersistBatchOutcome, StoreError>> + Send;

    /// Records failed metadata fetches with exponential-backoff cooldowns.
    fn record_fetch_failed_batch(
        &self,
        hashes: &[DhtHash],
        backoff: &BackoffPolicy,
        now_unix: u64,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Records permanently banned hashes (content policy rejections or invalid metainfo).
    fn record_banned_batch(
        &self,
        hashes: &[DhtHash],
        now_unix: u64,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Synchronously releases `hash` from the non-evicting in-flight set.
    fn release_in_flight(&self, hash: DhtHash) -> bool;

    /// Returns `true` when the in-memory swarm stats buffer has reached its high-water
    /// flush threshold and should be flushed promptly by housekeeping.
    fn stats_buffer_needs_flush(&self) -> bool {
        false
    }

    /// Flushes dirty passive swarm-stats deltas to derived storage.
    fn flush_stats(&self) -> impl Future<Output = Result<usize, StoreError>> + Send;

    /// Runs `PRAGMA wal_checkpoint(PASSIVE)` on the permanent SQLite database.
    fn wal_checkpoint_passive(
        &self,
    ) -> impl Future<Output = Result<WalCheckpointStats, StoreError>> + Send;

    /// Replays any pending SQLite tail, flushes stats, and fsyncs derived storage.
    fn sync(&self) -> impl Future<Output = Result<(), StoreError>> + Send;
}

/// Production [`CrawlerStore`] adapter running blocking [`TorrentStore`] calls via
/// [`tokio::task::spawn_blocking`].
#[derive(Debug, Clone)]
pub struct LiveCrawlerStore(pub Arc<TorrentStore>);

async fn run_blocking<T, F>(op_name: &'static str, f: F) -> Result<T, StoreError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, StoreError> + Send + 'static,
{
    match tokio::task::spawn_blocking(f).await {
        Ok(res) => res,
        Err(join_err) => Err(StoreError::Io(io::Error::other(format!(
            "blocking store task `{op_name}` failed: {join_err}"
        )))),
    }
}

impl CrawlerStore for LiveCrawlerStore {
    async fn triage_batch(
        &self,
        hashes: &[DhtHash],
        now_unix: u64,
    ) -> Result<Vec<(DhtHash, TriageDecision)>, StoreError> {
        let store = Arc::clone(&self.0);
        let hashes = hashes.to_vec();
        run_blocking("triage_batch", move || {
            store.triage_batch(&hashes, now_unix)
        })
        .await
    }

    async fn persist_batch(
        &self,
        records: &[NewTorrentRecord],
    ) -> Result<PersistBatchOutcome, StoreError> {
        let store = Arc::clone(&self.0);
        let records = records.to_vec();
        run_blocking("persist_batch", move || store.persist_batch(&records)).await
    }

    async fn record_fetch_failed_batch(
        &self,
        hashes: &[DhtHash],
        backoff: &BackoffPolicy,
        now_unix: u64,
    ) -> Result<(), StoreError> {
        let store = Arc::clone(&self.0);
        let hashes = hashes.to_vec();
        let backoff = *backoff;
        run_blocking("record_fetch_failed_batch", move || {
            store.record_fetch_failed_batch(&hashes, &backoff, now_unix)
        })
        .await
    }

    async fn record_banned_batch(
        &self,
        hashes: &[DhtHash],
        now_unix: u64,
    ) -> Result<(), StoreError> {
        let store = Arc::clone(&self.0);
        let hashes = hashes.to_vec();
        run_blocking("record_banned_batch", move || {
            store.record_banned_batch(&hashes, now_unix)
        })
        .await
    }

    fn release_in_flight(&self, hash: DhtHash) -> bool {
        self.0.release_in_flight(hash)
    }

    fn stats_buffer_needs_flush(&self) -> bool {
        self.0.stats_buffer_needs_flush()
    }

    async fn flush_stats(&self) -> Result<usize, StoreError> {
        let store = Arc::clone(&self.0);
        run_blocking("flush_stats", move || store.flush_stats()).await
    }

    async fn wal_checkpoint_passive(&self) -> Result<WalCheckpointStats, StoreError> {
        let store = Arc::clone(&self.0);
        run_blocking("wal_checkpoint_passive", move || {
            store.wal_checkpoint_passive()
        })
        .await
    }

    async fn sync(&self) -> Result<(), StoreError> {
        let store = Arc::clone(&self.0);
        run_blocking("sync", move || store.sync()).await
    }
}

/// Narrow wall-clock seam for deterministic timestamp injection.
pub trait Clock: Send + Sync + 'static {
    /// Returns the current Unix timestamp in seconds.
    fn now_unix(&self) -> u64;
}

/// Production [`Clock`] backed by [`SystemTime::now`].
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_unix(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU32, NonZeroUsize};
    use std::path::Path;
    use std::time::Duration;

    use bt_config::{
        BackoffMultiplier, FjallConfigResolved, MemorySizeMb, SqliteConfigResolved, SqlitePageSize,
        SqliteSynchronous, StorageConfigResolved, TriageCacheConfigResolved,
    };
    use bt_protocol::infohash::{InfoHash, InfoHashV1};
    use bt_protocol::metainfo::{ParsedTorrent, TorrentFilesLayout};
    use tempfile::TempDir;

    use super::*;

    fn test_storage_cfg(root: &Path) -> StorageConfigResolved {
        StorageConfigResolved {
            data_dir: root.to_path_buf(),
            metadata_db_path: root.join("metadata.db"),
            derived_dir: root.join("derived"),
            search_index_dir: root.join("search_index"),
            sqlite: SqliteConfigResolved {
                page_size: SqlitePageSize::B4096,
                synchronous: SqliteSynchronous::Full,
                persist_batch_size: NonZeroUsize::new(100).expect("nz"),
                persist_batch_interval: Duration::from_secs(1),
                wal_checkpoint_interval: Duration::from_secs(60),
            },
            fjall: FjallConfigResolved {
                cache_size: MemorySizeMb::new(16, "cache_mb").expect("valid"),
                write_buffer_size: MemorySizeMb::new(16, "wb_mb").expect("valid"),
                compaction_workers: NonZeroUsize::new(1).expect("nz"),
                stats_flush_interval: Duration::from_secs(60),
            },
            triage_cache: TriageCacheConfigResolved {
                memory_size: MemorySizeMb::new(1, "triage_mb").expect("valid"),
            },
        }
    }

    fn test_backoff() -> BackoffPolicy {
        BackoffPolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(3_600),
            BackoffMultiplier::new(2.0, "multiplier").expect("valid"),
            NonZeroU32::new(5).expect("nz"),
        )
        .expect("valid backoff")
    }

    #[test]
    fn system_clock_returns_positive_unix_timestamp() {
        let now = SystemClock.now_unix();
        assert!(now > 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_crawler_store_spawn_blocking_round_trip() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = test_storage_cfg(dir.path());
        let (store, _report) = TorrentStore::open(&cfg).expect("open store");
        let adapter = LiveCrawlerStore(Arc::new(store));

        let v1 = InfoHashV1::new([0x11; 20]);
        let h1 = v1.to_dht_hash();
        let h2 = DhtHash::new([0x22; 20]);
        let h3 = DhtHash::new([0x33; 20]);
        let h_unclaimed = DhtHash::new([0x44; 20]);
        let now = 1_700_000_000;

        // 1. triage_batch claims all three hashes as Fetch.
        let decisions = adapter
            .triage_batch(&[h1, h2, h3], now)
            .await
            .expect("triage_batch");
        assert_eq!(
            decisions,
            vec![
                (h1, TriageDecision::Fetch),
                (h2, TriageDecision::Fetch),
                (h3, TriageDecision::Fetch),
            ]
        );

        // 2. release_in_flight releases an active claim and returns false when not in-flight.
        assert!(adapter.release_in_flight(h3));
        assert!(!adapter.release_in_flight(h3));
        assert!(!adapter.release_in_flight(h_unclaimed));

        // 3. persist_batch commits h1 and promotes it to Known.
        let parsed = ParsedTorrent {
            info_hash: InfoHash::V1(v1),
            name: "ubuntu.iso".to_owned(),
            total_size: 4096,
            layout: TorrentFilesLayout::SingleFile,
            private: false,
            source: None,
        };
        let rec = NewTorrentRecord::from_parsed_torrent(&parsed, now, 3).expect("valid record");
        let persist = adapter.persist_batch(&[rec]).await.expect("persist_batch");
        assert_eq!(persist.inserted.len(), 1);
        assert_eq!(persist.skipped_duplicates, 0);
        let id1 = persist.inserted[0].0;

        // Re-triaging h1 yields SkipKnown and records a passive swarm-stats hit.
        let re_triage = adapter
            .triage_batch(&[h1], now + 1)
            .await
            .expect("triage known");
        assert_eq!(re_triage, vec![(h1, TriageDecision::SkipKnown(id1))]);

        // 4. record_fetch_failed_batch records cooldown for h2.
        let backoff = test_backoff();
        adapter
            .record_fetch_failed_batch(&[h2], &backoff, now)
            .await
            .expect("record_fetch_failed_batch");
        let h2_triage = adapter
            .triage_batch(&[h2], now + 1)
            .await
            .expect("triage failed");
        assert_eq!(
            h2_triage,
            vec![(
                h2,
                TriageDecision::SkipCoolingDown {
                    retry_count: 1,
                    next_retry_at: now + 60,
                }
            )]
        );

        // 5. record_banned_batch permanently bans h3.
        adapter
            .record_banned_batch(&[h3], now)
            .await
            .expect("record_banned_batch");
        let h3_triage = adapter
            .triage_batch(&[h3], now + 1)
            .await
            .expect("triage banned");
        assert_eq!(h3_triage, vec![(h3, TriageDecision::SkipBanned)]);

        // 6. flush_stats, wal_checkpoint_passive, and sync all succeed via spawn_blocking.
        assert!(!adapter.stats_buffer_needs_flush());
        let flushed = adapter.flush_stats().await.expect("flush_stats");
        assert!(flushed >= 1);
        assert!(!adapter.stats_buffer_needs_flush());
        let _ckpt = adapter
            .wal_checkpoint_passive()
            .await
            .expect("wal_checkpoint_passive");
        adapter.sync().await.expect("sync");
    }
}
