use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bt_config::{
    ApiConfigResolved, BackoffMultiplier, BackoffPolicy, CrawlerConfigResolved, DhtConfigResolved,
    FilterConfigResolved, FjallConfigResolved, IpFamilies, Ipv4DhtEndpoint, Ipv6DhtEndpoint,
    LogLevel, LoggingConfigResolved, MemorySizeMb, MetadataSizeLimit, MetainfoConfigResolved,
    PeerTransports, PositiveF64, RateLimit, ResolvedConfig, SqliteConfigResolved, SqlitePageSize,
    SqliteSynchronous, StorageConfigResolved, TcpTransportConfig, TriageCacheConfigResolved,
};
use bt_dht::{
    Bep51Outcome, Bep51Support, BootstrapOutcome, CanonicalAddr, DhtError, IpFamily, NodeSnapshot,
    PassiveEvent, PassiveGetPeers, RoutedNode, RpcError, VirtualNodeId, canonicalize_socket_addr,
};
use bt_metainfo::{FetchOutcome, TransportKind};
use bt_protocol::id::{DhtHash, NodeId};
use bt_protocol::infohash::{InfoHash, InfoHashV1, InfoHashV2};
use bt_protocol::krpc::{CompactNodeV4, CompactNodeV6, KrpcError, KrpcErrorCode, KrpcResponse};
use bt_protocol::metainfo::{MetainfoError, ParsedTorrent, TorrentFilesLayout};
use bt_store::{NewTorrentRecord, PersistBatchOutcome, StoreError, TorrentId, TriageDecision, WalCheckpointStats};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::metrics::CrawlerMetrics;
use crate::traits::{Clock, CrawlerDht, CrawlerFetcher, CrawlerStore};

use super::dedup::{DiscoveredNodeFilter, PassiveHashDedup};
use super::discovery::{
    BOOTSTRAP_INTERVAL, EmptyAttemptOutcome, GET_PEERS_FANOUT_GRACE_WINDOW, merge_dialable_peers,
    passive_harvest_task, push_discovered_nodes, select_fanout_candidates,
};
use super::persist::housekeeping_task;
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
