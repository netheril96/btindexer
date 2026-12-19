//! Dual-stack, multi-virtual-node [`DhtService`] coordinator and crawler API.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::net::{SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bt_config::{DhtConfigResolved, IpFamilies};
use bt_protocol::dht_nodes_proto::{
    PersistedBep51Support, PersistedNodeEntry, PersistedNodeSnapshot,
};
use bt_protocol::id::{DhtHash, NodeId};
use bt_protocol::krpc::{AnnouncePort, CompactNodeV4, CompactNodeV6, KrpcResponse, Want};
use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};

use crate::addr::{CanonicalAddr, IpFamily, VirtualNodeId};
use crate::error::{DhtError, RpcError};
use crate::node::{
    DEFAULT_MAX_CONSECUTIVE_FAILURES, DhtMetrics, DhtMetricsSnapshot, DhtNode, DhtNodeConfig,
    DhtNodeHandle, LocalCompactTx, PassiveEvent, PassiveGetPeers, PassiveSenders, SiblingSnapshots,
};
use crate::routing::{Bep51Outcome, Bep51Support, NodeSnapshot};
use crate::transport::{TokioUdpTransport, UdpTransport};

const DEFAULT_FIND_NODE_COOLDOWN: Duration = Duration::from_secs(15);
const DEFAULT_STALE_AFTER: Duration = Duration::from_mins(15);
const DEFAULT_PING_COOLDOWN: Duration = Duration::from_secs(30);

/// Candidate routing-table entry tagged with the owning [`VirtualNodeId`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoutedNode {
    /// Virtual node that owns this routing-table contact and should issue queries to it.
    pub owner: VirtualNodeId,
    /// Point-in-time snapshot of the remote node.
    pub node: NodeSnapshot,
}

/// Dual-stack, multi-virtual-node `BitTorrent` DHT engine.
#[derive(Debug)]
pub struct DhtService {
    dual_stack: bool,
    bep51_interval_clamp: Duration,
    vnodes: Vec<VirtualNodeId>,
    v4_handles: Vec<DhtNodeHandle>,
    v6_handles: Vec<DhtNodeHandle>,
    by_vnode: HashMap<VirtualNodeId, DhtNodeHandle>,
    rr_v4: AtomicUsize,
    rr_v6: AtomicUsize,
    interleave_turn: AtomicUsize,
    metrics: Arc<DhtMetrics>,
    shutdown_tx: watch::Sender<bool>,
    passive_get_peers_rx: std::sync::Mutex<Option<mpsc::Receiver<PassiveGetPeers>>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl DhtService {
    /// Validates port ranges, binds all IPv4/IPv6 UDP sockets before spawning any tasks,
    /// and starts the dual-stack DHT service.
    ///
    /// On any socket bind failure, all previously bound sockets are dropped cleanly via RAII
    /// before returning [`DhtError::Bind`].
    ///
    /// # Errors
    ///
    /// Returns [`DhtError::PortRangeOverflow`] if `base_port + virtual_nodes_per_family - 1 > 65535`,
    /// [`DhtError::Bind`] if any configured socket fails to bind, or [`DhtError::InvalidTransportSet`]
    /// on internal transport mismatch.
    pub fn bind(
        cfg: &DhtConfigResolved,
        passive_channel_cap: NonZeroUsize,
    ) -> Result<(Self, mpsc::Receiver<PassiveEvent>), DhtError> {
        let (v4_ep, v6_ep) = match cfg.ip_families {
            IpFamilies::V4Only(v4) => (Some(v4.addr()), None),
            IpFamilies::V6Only(v6) => (None, Some(v6.addr())),
            IpFamilies::DualStack { v4, v6 } => (Some(v4.addr()), Some(v6.addr())),
        };

        let count = cfg.virtual_nodes_per_family.get();
        if let Some(v4) = v4_ep
            && v4.port().checked_add(count - 1).is_none()
        {
            return Err(DhtError::PortRangeOverflow {
                base_port: v4.port(),
                virtual_nodes: count,
            });
        }
        if let Some(v6) = v6_ep
            && v6.port().checked_add(count - 1).is_none()
        {
            return Err(DhtError::PortRangeOverflow {
                base_port: v6.port(),
                virtual_nodes: count,
            });
        }

        let family_count = usize::from(v4_ep.is_some()) + usize::from(v6_ep.is_some());
        let mut transports = Vec::with_capacity(usize::from(count) * family_count);

        for idx in 0..count {
            if let Some(v4) = v4_ep {
                let addr = SocketAddrV4::new(*v4.ip(), v4.port() + idx);
                let transport =
                    TokioUdpTransport::bind_v4(addr).map_err(|source| DhtError::Bind {
                        addr: SocketAddr::V4(addr),
                        source,
                    })?;
                transports.push(transport);
            }
            if let Some(v6) = v6_ep {
                let addr = SocketAddrV6::new(*v6.ip(), v6.port() + idx, 0, v6.scope_id());
                let transport =
                    TokioUdpTransport::bind_v6(addr).map_err(|source| DhtError::Bind {
                        addr: SocketAddr::V6(addr),
                        source,
                    })?;
                transports.push(transport);
            }
        }

        Self::start_with_transports(cfg, transports, passive_channel_cap)
    }

    /// Starts a [`DhtService`] over pre-bound or fake [`UdpTransport`] instances.
    ///
    /// # Errors
    ///
    /// Returns [`DhtError::InvalidTransportSet`] if `transports` is empty or its per-family
    /// counts do not match `cfg.ip_families` and `cfg.virtual_nodes_per_family`.
    pub fn start_with_transports<T: UdpTransport>(
        cfg: &DhtConfigResolved,
        transports: Vec<T>,
        passive_channel_cap: NonZeroUsize,
    ) -> Result<(Self, mpsc::Receiver<PassiveEvent>), DhtError> {
        if transports.is_empty() {
            return Err(DhtError::InvalidTransportSet(
                "transport set must not be empty".to_owned(),
            ));
        }

        let per_family = usize::from(cfg.virtual_nodes_per_family.get());
        let (expected_v4, expected_v6, dual_stack) = match cfg.ip_families {
            IpFamilies::V4Only(_) => (per_family, 0, false),
            IpFamilies::V6Only(_) => (0, per_family, false),
            IpFamilies::DualStack { .. } => (per_family, per_family, true),
        };

        let mut v4_transports = Vec::with_capacity(expected_v4);
        let mut v6_transports = Vec::with_capacity(expected_v6);
        for transport in transports {
            match transport.family() {
                IpFamily::V4 => v4_transports.push(transport),
                IpFamily::V6 => v6_transports.push(transport),
            }
        }

        if v4_transports.len() != expected_v4 || v6_transports.len() != expected_v6 {
            return Err(DhtError::InvalidTransportSet(format!(
                "expected {expected_v4} IPv4 and {expected_v6} IPv6 transports, got {} IPv4 and {} IPv6",
                v4_transports.len(),
                v6_transports.len()
            )));
        }

        let (passive_tx, passive_rx) = mpsc::channel(passive_channel_cap.get());
        let (passive_get_peers_tx, passive_get_peers_rx) = mpsc::channel(passive_channel_cap.get());
        let passive_senders = PassiveSenders {
            announces: passive_tx,
            get_peers: Some(passive_get_peers_tx),
        };
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let metrics = Arc::new(DhtMetrics::default());

        let mut rng = StdRng::from_os_rng();
        let base_rand = u8::try_from(rng.next_u32() & 0xff).unwrap_or(0);

        let v4_channels: Vec<CompactChannelPair<CompactNodeV4>> = (0..v4_transports.len())
            .map(|_| watch::channel(Arc::new(Vec::new())))
            .collect();
        let v6_channels: Vec<CompactChannelPair<CompactNodeV6>> = (0..v6_transports.len())
            .map(|_| watch::channel(Arc::new(Vec::new())))
            .collect();

        let total_nodes = v4_transports.len() + v6_transports.len();
        let mut registry = FamilyNodeRegistry {
            vnodes: Vec::with_capacity(total_nodes),
            by_vnode: HashMap::with_capacity(total_nodes),
            tasks: Vec::with_capacity(total_nodes),
        };

        let v4_handles = spawn_family_nodes(
            v4_transports,
            &FamilySpawnCtx {
                family: IpFamily::V4,
                local_channels: &v4_channels,
                sibling_channels: &v6_channels,
                cfg,
                base_rand,
                passive: &passive_senders,
                shutdown_rx: &shutdown_rx,
                metrics: &metrics,
            },
            &mut registry,
        )?;
        let v6_handles = spawn_family_nodes(
            v6_transports,
            &FamilySpawnCtx {
                family: IpFamily::V6,
                local_channels: &v6_channels,
                sibling_channels: &v4_channels,
                cfg,
                base_rand,
                passive: &passive_senders,
                shutdown_rx: &shutdown_rx,
                metrics: &metrics,
            },
            &mut registry,
        )?;

        Ok((
            Self {
                dual_stack,
                bep51_interval_clamp: cfg.bep51_interval_clamp,
                vnodes: registry.vnodes,
                v4_handles,
                v6_handles,
                by_vnode: registry.by_vnode,
                rr_v4: AtomicUsize::new(0),
                rr_v6: AtomicUsize::new(0),
                interleave_turn: AtomicUsize::new(0),
                metrics,
                shutdown_tx,
                passive_get_peers_rx: std::sync::Mutex::new(Some(passive_get_peers_rx)),
                tasks: Mutex::new(registry.tasks),
            },
            passive_rx,
        ))
    }

    /// Returns `true` when both IPv4 and IPv6 virtual nodes are active.
    #[must_use]
    pub const fn is_dual_stack(&self) -> bool {
        self.dual_stack
    }

    /// Takes the bounded receiver for low-priority inbound `get_peers` info-hash observations.
    ///
    /// Returns `Some` at most once and `None` on subsequent calls.
    #[must_use]
    pub fn take_passive_get_peers_rx(&self) -> Option<mpsc::Receiver<PassiveGetPeers>> {
        self.passive_get_peers_rx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// Returns the ordered list of all active [`VirtualNodeId`]s.
    #[must_use]
    pub fn vnodes(&self) -> &[VirtualNodeId] {
        &self.vnodes
    }

    /// Returns `(vnode, local_addr)` for every active virtual node.
    #[must_use]
    pub fn local_addrs(&self) -> Vec<(VirtualNodeId, CanonicalAddr)> {
        self.vnodes
            .iter()
            .filter_map(|&vnode| {
                self.by_vnode
                    .get(&vnode)
                    .map(|handle| (vnode, handle.local_addr()))
            })
            .collect()
    }

    /// Returns a point-in-time snapshot of the shared [`DhtMetrics`] across all virtual nodes.
    #[must_use]
    pub fn metrics(&self) -> DhtMetricsSnapshot {
        self.metrics.snapshot()
    }

    /// Returns the shared [`DhtMetrics`] handle.
    #[must_use]
    pub fn metrics_handle(&self) -> Arc<DhtMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Sends a KRPC `ping` query from `vnode` to `target`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::InvalidVirtualNode`], [`RpcError::AddressFamilyMismatch`],
    /// [`RpcError::Shutdown`], or transport/timeout/remote errors.
    pub async fn query_ping_on(
        &self,
        vnode: VirtualNodeId,
        target: CanonicalAddr,
    ) -> Result<KrpcResponse, RpcError> {
        let handle = self.handle_for(vnode)?;
        handle.ping(target).await
    }

    /// Sends a KRPC `find_node` query from `vnode` to `target` (attaching `Want::Both` when dual-stack).
    ///
    /// # Errors
    ///
    /// Returns [`RpcError`] on unknown virtual node, family mismatch, shutdown, or RPC failure.
    pub async fn query_find_node_on(
        &self,
        vnode: VirtualNodeId,
        target: CanonicalAddr,
        sought: NodeId,
    ) -> Result<KrpcResponse, RpcError> {
        let handle = self.handle_for(vnode)?;
        handle.find_node(target, sought, self.outbound_want()).await
    }

    /// Sends a KRPC `get_peers` query from `vnode` to `target` (attaching `Want::Both` when dual-stack).
    ///
    /// # Errors
    ///
    /// Returns [`RpcError`] on unknown virtual node, family mismatch, shutdown, or RPC failure.
    pub async fn query_get_peers_on(
        &self,
        vnode: VirtualNodeId,
        target: CanonicalAddr,
        info_hash: DhtHash,
    ) -> Result<KrpcResponse, RpcError> {
        let handle = self.handle_for(vnode)?;
        handle
            .get_peers(target, info_hash, self.outbound_want())
            .await
    }

    /// Sends a BEP 51 `sample_infohashes` query from `vnode` to `target` (attaching `Want::Both`
    /// when dual-stack).
    ///
    /// # Errors
    ///
    /// Returns [`RpcError`] on unknown virtual node, family mismatch, shutdown, or RPC failure.
    pub async fn query_sample_infohashes_on(
        &self,
        vnode: VirtualNodeId,
        target: CanonicalAddr,
        sought: NodeId,
    ) -> Result<KrpcResponse, RpcError> {
        let handle = self.handle_for(vnode)?;
        handle
            .sample_infohashes(target, sought, self.outbound_want())
            .await
    }

    /// Sends a KRPC `announce_peer` query from `vnode` to `target`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError`] on unknown virtual node, family mismatch, shutdown, or RPC failure.
    pub async fn query_announce_peer_on(
        &self,
        vnode: VirtualNodeId,
        target: CanonicalAddr,
        info_hash: DhtHash,
        port: AnnouncePort,
        token: Vec<u8>,
    ) -> Result<KrpcResponse, RpcError> {
        let handle = self.handle_for(vnode)?;
        handle.announce_peer(target, info_hash, port, token).await
    }

    /// Sends a KRPC `ping` query to `target` using a round-robin virtual node for `target.family()`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::AddressFamilyMismatch`] if `target.family()` is disabled, or any
    /// underlying [`RpcError`].
    pub async fn query_ping(&self, target: CanonicalAddr) -> Result<KrpcResponse, RpcError> {
        let vnode = self.select_vnode_for_family(target.family())?;
        self.query_ping_on(vnode, target).await
    }

    /// Sends a KRPC `find_node` query to `target` using a round-robin virtual node for `target.family()`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::AddressFamilyMismatch`] if `target.family()` is disabled, or any
    /// underlying [`RpcError`].
    pub async fn query_find_node(
        &self,
        target: CanonicalAddr,
        sought: NodeId,
    ) -> Result<KrpcResponse, RpcError> {
        let vnode = self.select_vnode_for_family(target.family())?;
        self.query_find_node_on(vnode, target, sought).await
    }

    /// Sends a KRPC `get_peers` query to `target` using a round-robin virtual node for `target.family()`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::AddressFamilyMismatch`] if `target.family()` is disabled, or any
    /// underlying [`RpcError`].
    pub async fn query_get_peers(
        &self,
        target: CanonicalAddr,
        info_hash: DhtHash,
    ) -> Result<KrpcResponse, RpcError> {
        let vnode = self.select_vnode_for_family(target.family())?;
        self.query_get_peers_on(vnode, target, info_hash).await
    }

    /// Sends a BEP 51 `sample_infohashes` query to `target` using a round-robin virtual node for
    /// `target.family()`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::AddressFamilyMismatch`] if `target.family()` is disabled, or any
    /// underlying [`RpcError`].
    pub async fn query_sample_infohashes(
        &self,
        target: CanonicalAddr,
        sought: NodeId,
    ) -> Result<KrpcResponse, RpcError> {
        let vnode = self.select_vnode_for_family(target.family())?;
        self.query_sample_infohashes_on(vnode, target, sought).await
    }

    /// Selects up to `limit` BEP 51 sampling candidates fairly interleaved across IPv4 and IPv6
    /// virtual nodes.
    pub async fn sample_candidates(&self, limit: usize) -> Vec<RoutedNode> {
        let cooldown = self.bep51_interval_clamp.min(Duration::from_secs(10));
        self.collect_interleaved(limit, |handle, per_limit| async move {
            handle
                .sample_candidates(cooldown, per_limit)
                .await
                .unwrap_or_default()
        })
        .await
    }

    /// Selects up to `limit` `find_node` exploration candidates fairly interleaved across IPv4
    /// and IPv6 virtual nodes.
    pub async fn find_node_candidates(&self, limit: usize) -> Vec<RoutedNode> {
        self.collect_interleaved(limit, |handle, per_limit| async move {
            handle
                .find_node_candidates(DEFAULT_FIND_NODE_COOLDOWN, per_limit)
                .await
                .unwrap_or_default()
        })
        .await
    }

    /// Selects up to `limit` stale routing-table nodes for liveness checks, fairly interleaved
    /// across IPv4 and IPv6 virtual nodes.
    pub async fn stale_nodes(&self, limit: usize) -> Vec<RoutedNode> {
        self.collect_interleaved(limit, |handle, per_limit| async move {
            handle
                .stale_nodes(DEFAULT_STALE_AFTER, DEFAULT_PING_COOLDOWN, per_limit)
                .await
                .unwrap_or_default()
        })
        .await
    }

    /// Records a BEP 51 `sample_infohashes` outcome on `vnode`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::InvalidVirtualNode`] or [`RpcError::Shutdown`].
    pub async fn record_bep51_outcome(
        &self,
        vnode: VirtualNodeId,
        id: NodeId,
        outcome: Bep51Outcome,
    ) -> Result<bool, RpcError> {
        let handle = self.handle_for(vnode)?;
        handle.record_bep51_outcome(id, outcome).await
    }

    /// Records an RPC failure for `id` on `vnode`, evicting after the default failure threshold.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::InvalidVirtualNode`] or [`RpcError::Shutdown`].
    pub async fn record_failure_by_id(
        &self,
        vnode: VirtualNodeId,
        id: NodeId,
    ) -> Result<bool, RpcError> {
        let handle = self.handle_for(vnode)?;
        handle
            .record_failure_by_id(id, DEFAULT_MAX_CONSECUTIVE_FAILURES)
            .await
    }

    /// Records an RPC failure for `addr` on `vnode`, evicting after the default failure threshold.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::InvalidVirtualNode`] or [`RpcError::Shutdown`].
    pub async fn record_failure_by_addr(
        &self,
        vnode: VirtualNodeId,
        addr: CanonicalAddr,
    ) -> Result<Option<NodeId>, RpcError> {
        let handle = self.handle_for(vnode)?;
        handle
            .record_failure_by_addr(addr, DEFAULT_MAX_CONSECUTIVE_FAILURES)
            .await
    }

    /// Returns the current origin [`NodeId`] of `vnode`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::InvalidVirtualNode`] or [`RpcError::Shutdown`].
    pub async fn origin_id(&self, vnode: VirtualNodeId) -> Result<NodeId, RpcError> {
        let handle = self.handle_for(vnode)?;
        handle.origin_id().await
    }

    /// Returns the number of routing-table entries currently stored by `vnode`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::InvalidVirtualNode`] or [`RpcError::Shutdown`].
    pub async fn routing_table_len(&self, vnode: VirtualNodeId) -> Result<usize, RpcError> {
        let handle = self.handle_for(vnode)?;
        handle.routing_table_len().await
    }

    /// Signals all virtual-node actors to stop and awaits their completion.
    ///
    /// Idempotent and callable through `&self` (including `Arc<DhtService>`).
    pub async fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
        let handles = {
            let mut guard = self.tasks.lock().await;
            std::mem::take(&mut *guard)
        };
        for task in handles {
            let _ = task.await;
        }
    }

    /// Returns up to `limit` globally XOR-closest routing-table contacts to `target` across all
    /// active virtual nodes, deduplicated by [`CanonicalAddr`].
    pub async fn closest_nodes(&self, target: NodeId, limit: usize) -> Vec<RoutedNode> {
        if limit == 0 || *self.shutdown_tx.borrow() {
            return Vec::new();
        }

        let mut join_set = JoinSet::new();
        for handle in self.v4_handles.iter().chain(self.v6_handles.iter()) {
            let handle = handle.clone();
            let owner = handle.vnode();
            join_set.spawn(async move { (owner, handle.closest_nodes(target, limit).await) });
        }

        let mut all = Vec::new();
        while let Some(joined) = join_set.join_next().await {
            if let Ok((owner, Ok(nodes))) = joined {
                all.extend(nodes.into_iter().map(|node| RoutedNode { owner, node }));
            }
        }

        all.sort_unstable_by_key(|rn| (target.xor_distance(&rn.node.id), rn.node.addr, rn.owner));

        let mut seen = HashSet::with_capacity(all.len().min(limit));
        let mut out = Vec::with_capacity(limit.min(all.len()));
        for rn in all {
            if seen.insert(rn.node.addr) {
                out.push(rn);
                if out.len() >= limit {
                    break;
                }
            }
        }
        out
    }

    /// Concurrently snapshots all virtual nodes' live routing tables, deduplicates across
    /// virtual nodes, ranks contacts best-first per IP family, and truncates each family to
    /// `max_per_family`.
    pub async fn snapshot_routing_nodes(
        &self,
        max_per_family: NonZeroUsize,
        now_unix: u64,
    ) -> PersistedNodeSnapshot {
        let mut join_set = JoinSet::new();
        for handle in self.v4_handles.iter().chain(self.v6_handles.iter()) {
            let handle = handle.clone();
            join_set.spawn(async move { handle.snapshot_nodes().await });
        }

        let mut all_snapshots = Vec::new();
        while let Some(joined) = join_set.join_next().await {
            if let Ok(Ok(nodes)) = joined {
                all_snapshots.extend(nodes);
            }
        }

        build_persisted_snapshot(
            &all_snapshots,
            max_per_family,
            tokio::time::Instant::now().into_std(),
            now_unix,
        )
    }

    const fn outbound_want(&self) -> Option<Want> {
        if self.dual_stack {
            Some(Want::Both)
        } else {
            None
        }
    }

    fn handle_for(&self, vnode: VirtualNodeId) -> Result<&DhtNodeHandle, RpcError> {
        if *self.shutdown_tx.borrow() {
            return Err(RpcError::Shutdown);
        }
        self.by_vnode
            .get(&vnode)
            .ok_or(RpcError::InvalidVirtualNode(vnode))
    }

    /// Synchronously checks whether `vnode`'s latest routing-table snapshot would admit a newly
    /// discovered `(id, addr)` contact for discovery probing.
    ///
    /// Fails closed (`false`) if `vnode` is unknown or after [`DhtService::shutdown`].
    #[must_use]
    pub fn would_admit_discovered(
        &self,
        vnode: VirtualNodeId,
        id: NodeId,
        addr: CanonicalAddr,
    ) -> bool {
        self.handle_for(vnode)
            .is_ok_and(|handle| handle.would_admit_discovered(id, addr))
    }

    fn select_vnode_for_family(&self, family: IpFamily) -> Result<VirtualNodeId, RpcError> {
        if *self.shutdown_tx.borrow() {
            return Err(RpcError::Shutdown);
        }
        match family {
            IpFamily::V4 if !self.v4_handles.is_empty() => {
                let idx = self.rr_v4.fetch_add(1, Ordering::Relaxed) % self.v4_handles.len();
                Ok(self.v4_handles[idx].vnode())
            }
            IpFamily::V6 if !self.v6_handles.is_empty() => {
                let idx = self.rr_v6.fetch_add(1, Ordering::Relaxed) % self.v6_handles.len();
                Ok(self.v6_handles[idx].vnode())
            }
            IpFamily::V4 | IpFamily::V6 => Err(RpcError::AddressFamilyMismatch {
                expected: None,
                actual: family,
            }),
        }
    }

    async fn collect_interleaved<F, Fut>(&self, limit: usize, mut fetch: F) -> Vec<RoutedNode>
    where
        F: FnMut(DhtNodeHandle, usize) -> Fut,
        Fut: std::future::Future<Output = Vec<NodeSnapshot>>,
    {
        if limit == 0 || *self.shutdown_tx.borrow() {
            return Vec::new();
        }

        let has_v4 = !self.v4_handles.is_empty();
        let has_v6 = !self.v6_handles.is_empty();
        if !has_v4 && !has_v6 {
            return Vec::new();
        }

        let v4_first = self
            .interleave_turn
            .fetch_add(1, Ordering::Relaxed)
            .is_multiple_of(2);

        let (v4_budget, v6_budget) = match (has_v4, has_v6) {
            (true, true) => {
                let first = limit.div_ceil(2);
                let second = limit - first;
                if v4_first {
                    (first, second)
                } else {
                    (second, first)
                }
            }
            (true, false) => (limit, 0),
            (false, true) => (0, limit),
            (false, false) => (0, 0),
        };

        let mut v4_nodes =
            collect_family_candidates(&self.v4_handles, &self.rr_v4, v4_budget, &mut fetch).await;
        let mut v6_nodes =
            collect_family_candidates(&self.v6_handles, &self.rr_v6, v6_budget, &mut fetch).await;

        // If dual-stack and one family yielded fewer candidates than budgeted, top up from the other.
        let collected = v4_nodes.len() + v6_nodes.len();
        if has_v4 && has_v6 && collected < limit {
            let remaining = limit - collected;
            if v4_nodes.len() < v4_budget {
                let extra =
                    collect_family_candidates(&self.v6_handles, &self.rr_v6, remaining, &mut fetch)
                        .await;
                v6_nodes.extend(extra);
            } else if v6_nodes.len() < v6_budget {
                let extra =
                    collect_family_candidates(&self.v4_handles, &self.rr_v4, remaining, &mut fetch)
                        .await;
                v4_nodes.extend(extra);
            }
        }

        let mut out = Vec::with_capacity(limit.min(v4_nodes.len() + v6_nodes.len()));
        let mut iter_v4 = v4_nodes.into_iter();
        let mut iter_v6 = v6_nodes.into_iter();
        let mut take_v4 = v4_first;
        while out.len() < limit {
            let next = if take_v4 {
                iter_v4.next().or_else(|| iter_v6.next())
            } else {
                iter_v6.next().or_else(|| iter_v4.next())
            };
            let Some(item) = next else {
                break;
            };
            out.push(item);
            take_v4 = !take_v4;
        }
        out
    }
}

const fn bep51_rank(support: Bep51Support) -> u8 {
    match support {
        Bep51Support::Supported => 0,
        Bep51Support::Unknown => 1,
        Bep51Support::Unsupported => 2,
    }
}

fn snapshot_rank_key(
    node: &NodeSnapshot,
) -> (u8, u8, bool, Reverse<Instant>, CanonicalAddr, NodeId) {
    (
        node.consecutive_failures,
        bep51_rank(node.bep51_support),
        !node.bep42_verified,
        Reverse(node.last_responded_at),
        node.addr,
        node.id,
    )
}

/// Deduplicates, filters, ranks best-first per IP family, and truncates routing-table snapshots
/// into a deterministic [`PersistedNodeSnapshot`] (IPv4 best-first followed by IPv6 best-first).
#[must_use]
pub fn build_persisted_snapshot(
    snapshots: &[NodeSnapshot],
    max_per_family: NonZeroUsize,
    now_instant: Instant,
    now_unix: u64,
) -> PersistedNodeSnapshot {
    let mut by_addr: HashMap<CanonicalAddr, NodeSnapshot> = HashMap::with_capacity(snapshots.len());
    for &node in snapshots {
        if !node.addr.is_routable_peer() {
            continue;
        }
        by_addr
            .entry(node.addr)
            .and_modify(|existing| {
                if snapshot_rank_key(&node) < snapshot_rank_key(existing) {
                    *existing = node;
                }
            })
            .or_insert(node);
    }

    let mut v4 = Vec::new();
    let mut v6 = Vec::new();
    for node in by_addr.into_values() {
        match node.addr.family() {
            IpFamily::V4 => v4.push(node),
            IpFamily::V6 => v6.push(node),
        }
    }

    v4.sort_unstable_by_key(snapshot_rank_key);
    v6.sort_unstable_by_key(snapshot_rank_key);
    v4.truncate(max_per_family.get());
    v6.truncate(max_per_family.get());

    let mut nodes = Vec::with_capacity(v4.len() + v6.len());
    for node in v4.into_iter().chain(v6) {
        let elapsed_secs = now_instant
            .saturating_duration_since(node.last_responded_at)
            .as_secs();
        let bep51_support = match node.bep51_support {
            Bep51Support::Unknown => PersistedBep51Support::Unknown,
            Bep51Support::Supported => PersistedBep51Support::Supported,
            Bep51Support::Unsupported => PersistedBep51Support::Unsupported,
        };
        nodes.push(PersistedNodeEntry {
            id: Some(node.id),
            addr: node.addr.to_socket_addr(),
            bep42_verified: node.bep42_verified,
            bep51_support,
            last_responded_unix: now_unix.saturating_sub(elapsed_secs),
        });
    }

    PersistedNodeSnapshot {
        saved_at_unix: now_unix,
        nodes,
    }
}

type CompactChannelPair<N> = (watch::Sender<Arc<Vec<N>>>, watch::Receiver<Arc<Vec<N>>>);

struct FamilySpawnCtx<'a, L, S> {
    family: IpFamily,
    local_channels: &'a [CompactChannelPair<L>],
    sibling_channels: &'a [CompactChannelPair<S>],
    cfg: &'a DhtConfigResolved,
    base_rand: u8,
    passive: &'a PassiveSenders,
    shutdown_rx: &'a watch::Receiver<bool>,
    metrics: &'a Arc<DhtMetrics>,
}

struct FamilyNodeRegistry {
    vnodes: Vec<VirtualNodeId>,
    by_vnode: HashMap<VirtualNodeId, DhtNodeHandle>,
    tasks: Vec<JoinHandle<()>>,
}

fn spawn_family_nodes<T: UdpTransport, L, S>(
    transports: Vec<T>,
    ctx: &FamilySpawnCtx<'_, L, S>,
    registry: &mut FamilyNodeRegistry,
) -> Result<Vec<DhtNodeHandle>, DhtError>
where
    LocalCompactTx: From<watch::Sender<Arc<Vec<L>>>>,
    SiblingSnapshots: From<Option<watch::Receiver<Arc<Vec<S>>>>>,
{
    let mut handles = Vec::with_capacity(transports.len());
    for (idx, transport) in transports.into_iter().enumerate() {
        let vnode_idx = u16::try_from(idx).map_err(|_| {
            DhtError::InvalidTransportSet("virtual node index overflows u16".to_owned())
        })?;
        let vnode = VirtualNodeId::new(ctx.family, vnode_idx);
        let rand_byte = ctx
            .base_rand
            .wrapping_add(u8::try_from(idx & 0xff).unwrap_or(0));
        let node_cfg = DhtNodeConfig::from_resolved(vnode, rand_byte, ctx.cfg);
        let local_tx = LocalCompactTx::from(ctx.local_channels[idx].0.clone());
        let siblings =
            SiblingSnapshots::from(ctx.sibling_channels.get(idx).map(|(_, rx)| rx.clone()));
        let (handle, task) = DhtNode::spawn_with_passive_senders(
            transport,
            node_cfg,
            ctx.passive.clone(),
            ctx.shutdown_rx.clone(),
            Arc::clone(ctx.metrics),
            local_tx,
            siblings,
        );
        registry.vnodes.push(vnode);
        registry.by_vnode.insert(vnode, handle.clone());
        handles.push(handle);
        registry.tasks.push(task);
    }
    Ok(handles)
}

impl From<watch::Sender<Arc<Vec<CompactNodeV4>>>> for LocalCompactTx {
    fn from(tx: watch::Sender<Arc<Vec<CompactNodeV4>>>) -> Self {
        Self::V4(tx)
    }
}

impl From<watch::Sender<Arc<Vec<CompactNodeV6>>>> for LocalCompactTx {
    fn from(tx: watch::Sender<Arc<Vec<CompactNodeV6>>>) -> Self {
        Self::V6(tx)
    }
}

impl From<Option<watch::Receiver<Arc<Vec<CompactNodeV4>>>>> for SiblingSnapshots {
    fn from(v4: Option<watch::Receiver<Arc<Vec<CompactNodeV4>>>>) -> Self {
        Self { v4, v6: None }
    }
}

impl From<Option<watch::Receiver<Arc<Vec<CompactNodeV6>>>>> for SiblingSnapshots {
    fn from(v6: Option<watch::Receiver<Arc<Vec<CompactNodeV6>>>>) -> Self {
        Self { v4: None, v6 }
    }
}

async fn collect_family_candidates<F, Fut>(
    handles: &[DhtNodeHandle],
    rr: &AtomicUsize,
    budget: usize,
    fetch: &mut F,
) -> Vec<RoutedNode>
where
    F: FnMut(DhtNodeHandle, usize) -> Fut,
    Fut: std::future::Future<Output = Vec<NodeSnapshot>>,
{
    if budget == 0 || handles.is_empty() {
        return Vec::new();
    }

    let n = handles.len();
    let start = rr.fetch_add(1, Ordering::Relaxed) % n;
    let base = budget / n;
    let rem = budget % n;

    let mut per_node = Vec::with_capacity(n);
    for offset in 0..n {
        let handle = &handles[(start + offset) % n];
        let want = base + usize::from(offset < rem);
        if want == 0 {
            continue;
        }
        let batch = fetch(handle.clone(), want).await;
        if !batch.is_empty() {
            per_node.push(
                batch
                    .into_iter()
                    .map(|node| RoutedNode {
                        owner: handle.vnode(),
                        node,
                    })
                    .collect::<Vec<_>>()
                    .into_iter(),
            );
        }
    }

    let mut out = Vec::with_capacity(budget);
    while out.len() < budget {
        let mut progressed = false;
        for iter in &mut per_node {
            if out.len() >= budget {
                break;
            }
            if let Some(item) = iter.next() {
                out.push(item);
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::io;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::num::{NonZeroU16, NonZeroU32};

    use bt_config::{Ipv4DhtEndpoint, Ipv6DhtEndpoint, PositiveF64, RateLimit};
    use bt_protocol::krpc::{KrpcBodyIn, KrpcMessageIn, KrpcQueryIn, KrpcQueryOut, decode_krpc};

    use super::*;
    use crate::addr::canonicalize_socket_addr;

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("non-zero")
    }

    fn nz_u16(n: u16) -> NonZeroU16 {
        NonZeroU16::new(n).expect("non-zero")
    }

    fn rate_limit(rps: f64, burst: u32) -> RateLimit {
        RateLimit::new(
            PositiveF64::new(rps, "test.rps").expect("valid"),
            NonZeroU32::new(burst).expect("non-zero"),
        )
    }

    fn test_dht_config(ip_families: IpFamilies, virtual_nodes: u16) -> DhtConfigResolved {
        DhtConfigResolved {
            ip_families,
            virtual_nodes_per_family: nz_u16(virtual_nodes),
            enable_bep42: false,
            bootstrap_nodes: Vec::new(),
            k_bucket_size: nz(8),
            max_nodes_per_family: nz(64),
            query_timeout: Duration::from_secs(2),
            outbound_per_ip_limit: rate_limit(100.0, 50),
            inbound_global_limit: rate_limit(100.0, 50),
            inbound_per_ip_limit: rate_limit(50.0, 20),
            bep51_interval_clamp: Duration::from_secs(30),
            bep51_zero_yield_backoff: Duration::from_secs(120),
            find_node_target_rotate: Duration::from_mins(5),
            enable_incoming_announce_harvesting: true,
            node_persistence: bt_config::NodePersistenceConfig::Disabled,
        }
    }

    fn loopback_v4_config(port: u16, virtual_nodes: u16) -> DhtConfigResolved {
        let ep = Ipv4DhtEndpoint::from_addr(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port))
            .expect("valid v4");
        test_dht_config(IpFamilies::V4Only(ep), virtual_nodes)
    }

    fn loopback_dual_config(v4_port: u16, v6_port: u16, virtual_nodes: u16) -> DhtConfigResolved {
        let v4 = Ipv4DhtEndpoint::from_addr(SocketAddrV4::new(Ipv4Addr::LOCALHOST, v4_port))
            .expect("valid v4");
        let v6 = Ipv6DhtEndpoint::from_addr(SocketAddrV6::new(Ipv6Addr::LOCALHOST, v6_port, 0, 0))
            .expect("valid v6");
        test_dht_config(IpFamilies::DualStack { v4, v6 }, virtual_nodes)
    }

    fn find_free_consecutive_v4_ports(count: u16) -> u16 {
        for _ in 0..32 {
            let probe = std::net::UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))
                .expect("probe ephemeral port");
            let base = probe.local_addr().expect("local addr").port();
            drop(probe);
            let Some(last) = base.checked_add(count - 1) else {
                continue;
            };
            if last == u16::MAX {
                continue;
            }
            let mut held = Vec::with_capacity(usize::from(count));
            let mut ok = true;
            for offset in 0..count {
                if let Ok(sock) =
                    std::net::UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, base + offset))
                {
                    held.push(sock);
                } else {
                    ok = false;
                    break;
                }
            }
            if ok {
                drop(held);
                return base;
            }
        }
        panic!("could not find {count} consecutive free IPv4 loopback ports");
    }

    struct StubTransport {
        family: IpFamily,
        local_addr: CanonicalAddr,
    }

    impl UdpTransport for StubTransport {
        fn family(&self) -> IpFamily {
            self.family
        }

        fn local_addr(&self) -> CanonicalAddr {
            self.local_addr
        }

        fn send_to(
            &self,
            buf: &[u8],
            _target: SocketAddr,
        ) -> impl Future<Output = io::Result<usize>> + Send {
            std::future::ready(Ok(buf.len()))
        }

        fn recv_from(
            &self,
            _buf: &mut [u8],
        ) -> impl Future<Output = io::Result<(usize, SocketAddr)>> + Send {
            std::future::pending()
        }
    }

    #[tokio::test]
    async fn port_range_overflow_and_partial_bind_raii_cleanup() {
        // 1. Port range overflow fails fast for both V4 and V6.
        let overflow_v4 = loopback_v4_config(u16::MAX, 2);
        let err = DhtService::bind(&overflow_v4, nz(16)).expect_err("port 65535 + 2 overflows");
        assert!(matches!(
            err,
            DhtError::PortRangeOverflow {
                base_port: 65535,
                virtual_nodes: 2
            }
        ));

        let v6_ep =
            Ipv6DhtEndpoint::from_addr(SocketAddrV6::new(Ipv6Addr::LOCALHOST, u16::MAX - 1, 0, 0))
                .expect("valid v6");
        let overflow_v6 = test_dht_config(IpFamilies::V6Only(v6_ep), 3);
        assert!(matches!(
            DhtService::bind(&overflow_v6, nz(16)).expect_err("v6 overflow"),
            DhtError::PortRangeOverflow {
                base_port: 65534,
                virtual_nodes: 3
            }
        ));

        // 2. Partial bind failure RAII cleanup: occupy P + 1, attempt bind at P with N = 2.
        // Port P binds first, P + 1 fails -> RAII drops socket P so P is immediately re-bindable.
        let base_port = find_free_consecutive_v4_ports(2);
        let blocker =
            TokioUdpTransport::bind_v4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, base_port + 1))
                .expect("occupy port P + 1");

        let cfg = loopback_v4_config(base_port, 2);
        let bind_err = DhtService::bind(&cfg, nz(16)).expect_err("second port occupied");
        assert!(matches!(
            bind_err,
            DhtError::Bind { addr, .. } if addr == SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, base_port + 1))
        ));

        // Port `base_port` MUST have been released cleanly by RAII!
        let rebind = TokioUdpTransport::bind_v4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, base_port))
            .expect("first port must be immediately re-bindable after partial bind failure");
        drop(rebind);
        drop(blocker);
    }

    #[tokio::test]
    async fn invalid_transport_set_rejects_empty_wrong_family_and_wrong_count() {
        let cfg_v4 = loopback_v4_config(6881, 2);
        assert!(matches!(
            DhtService::start_with_transports(&cfg_v4, Vec::<StubTransport>::new(), nz(8))
                .expect_err("empty"),
            DhtError::InvalidTransportSet(_)
        ));

        let one_v4 = vec![StubTransport {
            family: IpFamily::V4,
            local_addr: canonicalize_socket_addr("127.0.0.1:6881".parse().expect("valid")),
        }];
        assert!(matches!(
            DhtService::start_with_transports(&cfg_v4, one_v4, nz(8)).expect_err("wrong count"),
            DhtError::InvalidTransportSet(_)
        ));

        let wrong_family = vec![
            StubTransport {
                family: IpFamily::V4,
                local_addr: canonicalize_socket_addr("127.0.0.1:6881".parse().expect("valid")),
            },
            StubTransport {
                family: IpFamily::V6,
                local_addr: canonicalize_socket_addr("[::1]:6881".parse().expect("valid")),
            },
        ];
        assert!(matches!(
            DhtService::start_with_transports(&cfg_v4, wrong_family, nz(8))
                .expect_err("wrong family"),
            DhtError::InvalidTransportSet(_)
        ));
    }

    #[tokio::test]
    async fn virtual_node_affinity_and_unknown_vnode_error() {
        let cfg = loopback_v4_config(6881, 2);
        let transports = vec![
            TokioUdpTransport::bind_v4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).expect("v4-0"),
            TokioUdpTransport::bind_v4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).expect("v4-1"),
        ];
        let (service, _passive) =
            DhtService::start_with_transports(&cfg, transports, nz(16)).expect("start");

        assert_eq!(
            service.vnodes(),
            &[
                VirtualNodeId::new(IpFamily::V4, 0),
                VirtualNodeId::new(IpFamily::V4, 1)
            ]
        );
        let addrs = service.local_addrs();
        assert_eq!(addrs.len(), 2);
        assert_ne!(addrs[0].1, addrs[1].1);

        // Unknown virtual node fails fast with InvalidVirtualNode.
        let unknown = VirtualNodeId::new(IpFamily::V4, 9);
        assert!(matches!(
            service.query_ping_on(unknown, addrs[0].1).await,
            Err(RpcError::InvalidVirtualNode(v)) if v == unknown
        ));

        // Disabled IPv6 family fails fast with AddressFamilyMismatch.
        let v6_target = canonicalize_socket_addr("[::1]:6881".parse().expect("valid"));
        assert!(matches!(
            service.query_ping(v6_target).await,
            Err(RpcError::AddressFamilyMismatch {
                expected: None,
                actual: IpFamily::V6
            })
        ));

        // Querying node 1 from node 0 populates ONLY node 0's routing table (and vice versa
        // when node 1 queries an independent target), proving VirtualNodeId affinity.
        let remote =
            TokioUdpTransport::bind_v4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).expect("remote");
        let remote_addr = remote.local_addr();
        let remote_cfg = loopback_v4_config(6881, 1);
        let (remote_svc, _) =
            DhtService::start_with_transports(&remote_cfg, vec![remote], nz(8)).expect("remote");

        let v0 = VirtualNodeId::new(IpFamily::V4, 0);
        let v1 = VirtualNodeId::new(IpFamily::V4, 1);
        service
            .query_ping_on(v0, remote_addr)
            .await
            .expect("ping from v0");

        assert_eq!(service.routing_table_len(v0).await.expect("len"), 1);
        assert_eq!(service.routing_table_len(v1).await.expect("len"), 0);

        // Candidate returned by v0 carries owner == v0.
        let cands = service.find_node_candidates(4).await;
        assert_eq!(cands.len(), 1);
        assert_eq!(cands[0].owner, v0);

        remote_svc.shutdown().await;
        service.shutdown().await;
    }

    fn spawn_ephemeral_dual_stack(
        cfg: &DhtConfigResolved,
    ) -> (
        DhtService,
        mpsc::Receiver<PassiveEvent>,
        CanonicalAddr,
        CanonicalAddr,
    ) {
        let v4 = TokioUdpTransport::bind_v4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).expect("v4");
        let v6 = TokioUdpTransport::bind_v6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0))
            .expect("v6");
        let v4_addr = v4.local_addr();
        let v6_addr = v6.local_addr();
        let (svc, passive) =
            DhtService::start_with_transports(cfg, vec![v4, v6], nz(16)).expect("start dual");
        (svc, passive, v4_addr, v6_addr)
    }

    #[tokio::test]
    async fn dual_stack_want_both_cross_family_watch_snapshot_and_fair_interleaving() {
        let cfg_a = loopback_dual_config(6881, 6881, 1);
        let (svc_a, _passive_a, a_v4_addr, a_v6_addr) = spawn_ephemeral_dual_stack(&cfg_a);
        assert!(svc_a.is_dual_stack());
        assert_eq!(a_v6_addr.family(), IpFamily::V6);

        let cfg_b = loopback_dual_config(6882, 6882, 1);
        let (svc_b, _passive_b, b_v4_addr, b_v6_addr) = spawn_ephemeral_dual_stack(&cfg_b);

        let a_v4_id = VirtualNodeId::new(IpFamily::V4, 0);
        let a_v6_id = VirtualNodeId::new(IpFamily::V6, 0);
        svc_a
            .query_ping_on(a_v4_id, b_v4_addr)
            .await
            .expect("v4 ping");
        svc_a
            .query_ping_on(a_v6_id, b_v6_addr)
            .await
            .expect("v6 ping");

        // Verify fair v4/v6 interleaving in find_node_candidates and sample_candidates.
        let fn_cands = svc_a.find_node_candidates(2).await;
        assert_eq!(fn_cands.len(), 2);
        assert_ne!(fn_cands[0].owner.family, fn_cands[1].owner.family);

        let sample_cands = svc_a.sample_candidates(2).await;
        assert_eq!(sample_cands.len(), 2);
        assert_ne!(sample_cands[0].owner.family, sample_cands[1].owner.family);

        // Verify cross-family BEP 32 watch snapshot: raw IPv4 peer queries svc_a's IPv4 socket
        // with `want: ["n6"]` and receives `b_v6` in `nodes6`.
        let probe =
            TokioUdpTransport::bind_v4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).expect("probe");
        let probe_query = bt_protocol::krpc::KrpcMessageOut {
            tx_id: bt_protocol::krpc::TxId::new(b"x6").expect("tx"),
            external_ip: None,
            body: bt_protocol::krpc::KrpcBodyOut::Query(KrpcQueryOut::FindNode {
                id: NodeId::new([0x12; 20]),
                target: NodeId::ZERO,
                want: Some(Want::N6),
            }),
        };
        probe
            .send_to(
                &bt_protocol::krpc::encode_krpc(&probe_query),
                a_v4_addr.to_socket_addr(),
            )
            .await
            .expect("send want=n6");

        let mut buf = [0u8; 4096];
        let (len, _) = tokio::time::timeout(Duration::from_secs(2), probe.recv_from(&mut buf))
            .await
            .expect("reply timeout")
            .expect("recv");
        let KrpcMessageIn {
            body: KrpcBodyIn::Response(resp),
            ..
        } = decode_krpc(&buf[..len]).expect("decode reply")
        else {
            panic!("expected KRPC response");
        };
        assert_eq!(resp.nodes, []);
        assert_eq!(resp.nodes6.len(), 1);
        assert_eq!(
            canonicalize_socket_addr(SocketAddr::V6(resp.nodes6[0].addr())),
            b_v6_addr
        );

        let svc_a_arc = Arc::new(svc_a);
        svc_a_arc.shutdown().await;
        svc_a_arc.shutdown().await;
        svc_b.shutdown().await;
    }

    #[tokio::test]
    async fn dual_stack_outbound_queries_attach_want_both() {
        let cfg = loopback_dual_config(6881, 6881, 1);
        let (svc, _passive, a_v4_addr, _a_v6_addr) = spawn_ephemeral_dual_stack(&cfg);

        let raw_v4 =
            TokioUdpTransport::bind_v4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).expect("raw_v4");
        let raw_v4_addr = raw_v4.local_addr();
        let svc_arc = Arc::new(svc);
        let svc_clone = Arc::clone(&svc_arc);
        let fn_fut = tokio::spawn(async move {
            svc_clone
                .query_find_node(raw_v4_addr, NodeId::new([0x99; 20]))
                .await
        });

        let mut buf = [0u8; 4096];
        let (q_len, from_a) =
            tokio::time::timeout(Duration::from_secs(2), raw_v4.recv_from(&mut buf))
                .await
                .expect("recv query")
                .expect("recv");
        let decoded_q = decode_krpc(&buf[..q_len]).expect("decode query");
        assert_eq!(canonicalize_socket_addr(from_a), a_v4_addr);
        assert!(matches!(
            decoded_q.body,
            KrpcBodyIn::Query(KrpcQueryIn::Known(KrpcQueryOut::FindNode {
                want: Some(Want::Both),
                ..
            }))
        ));
        let reply = bt_protocol::krpc::KrpcMessageOut {
            tx_id: decoded_q.tx_id,
            external_ip: None,
            body: bt_protocol::krpc::KrpcBodyOut::Response(KrpcResponse {
                id: NodeId::new([0x77; 20]),
                token: None,
                nodes: Vec::new(),
                nodes6: Vec::new(),
                values: Vec::new(),
                samples: None,
                interval: None,
                num: None,
            }),
        };
        raw_v4
            .send_to(&bt_protocol::krpc::encode_krpc(&reply), from_a)
            .await
            .expect("send reply");
        assert!(fn_fut.await.expect("join").is_ok());

        // Idempotent shutdown through Arc<DhtService>.
        svc_arc.shutdown().await;
        svc_arc.shutdown().await;
    }

    #[tokio::test]
    async fn real_dual_stack_loopback_ping_find_node_announce_and_sample_infohashes() {
        let cfg = loopback_dual_config(6881, 6881, 1);
        let (svc_a, mut passive_a, a_v4_addr, a_v6_addr) = spawn_ephemeral_dual_stack(&cfg);
        let (svc_b, _passive_b, b_v4_addr, b_v6_addr) = spawn_ephemeral_dual_stack(&cfg);
        let metrics_handle = svc_a.metrics_handle();

        // IPv4 ping -> get_peers -> announce_peer -> passive event + sample_infohashes.
        let ping_v4 = svc_b.query_ping(a_v4_addr).await.expect("v4 ping");
        assert_eq!(
            ping_v4.id,
            svc_a
                .origin_id(VirtualNodeId::new(IpFamily::V4, 0))
                .await
                .expect("id")
        );

        let hash_v4 = DhtHash::new([0x11; 20]);
        let gp_v4 = svc_b
            .query_get_peers(a_v4_addr, hash_v4)
            .await
            .expect("v4 get_peers");
        svc_b
            .query_announce_peer_on(
                VirtualNodeId::new(IpFamily::V4, 0),
                a_v4_addr,
                hash_v4,
                AnnouncePort::Implied,
                gp_v4.token.expect("v4 token"),
            )
            .await
            .expect("v4 announce_peer");

        let ev_v4 = tokio::time::timeout(Duration::from_secs(2), passive_a.recv())
            .await
            .expect("passive v4 timeout")
            .expect("passive v4 event");
        assert_eq!(
            ev_v4,
            PassiveEvent::AnnouncePeer {
                info_hash: hash_v4,
                peer: b_v4_addr,
                vnode: VirtualNodeId::new(IpFamily::V4, 0),
            }
        );
        let si_v4 = svc_b
            .query_sample_infohashes(a_v4_addr, NodeId::ZERO)
            .await
            .expect("v4 sample_infohashes");
        assert_eq!(si_v4.samples, Some(vec![hash_v4]));
        assert_eq!(si_v4.num, Some(1));

        // IPv6 ping -> find_node -> get_peers -> announce_peer -> passive event + sample_infohashes.
        let ping_v6 = svc_b.query_ping(a_v6_addr).await.expect("v6 ping");
        let fn_v6 = svc_b
            .query_find_node(a_v6_addr, NodeId::ZERO)
            .await
            .expect("v6 find_node");
        assert_eq!(fn_v6.id, ping_v6.id);

        let hash_v6 = DhtHash::new([0x22; 20]);
        let gp_v6 = svc_b
            .query_get_peers(a_v6_addr, hash_v6)
            .await
            .expect("v6 get_peers");
        let explicit_port = nz_u16(51413);
        svc_b
            .query_announce_peer_on(
                VirtualNodeId::new(IpFamily::V6, 0),
                a_v6_addr,
                hash_v6,
                AnnouncePort::Explicit(explicit_port),
                gp_v6.token.expect("v6 token"),
            )
            .await
            .expect("v6 announce_peer");

        let ev_v6 = tokio::time::timeout(Duration::from_secs(2), passive_a.recv())
            .await
            .expect("passive v6 timeout")
            .expect("passive v6 event");
        let expected_v6_peer = canonicalize_socket_addr(SocketAddr::V6(SocketAddrV6::new(
            b_v6_addr.as_v6().expect("v6").ip().to_owned(),
            explicit_port.get(),
            0,
            b_v6_addr.as_v6().expect("v6").scope_id(),
        )));
        assert_eq!(
            ev_v6,
            PassiveEvent::AnnouncePeer {
                info_hash: hash_v6,
                peer: expected_v6_peer,
                vnode: VirtualNodeId::new(IpFamily::V6, 0),
            }
        );
        let si_v6 = svc_b
            .query_sample_infohashes(a_v6_addr, NodeId::ZERO)
            .await
            .expect("v6 sample_infohashes");
        assert_eq!(si_v6.samples, Some(vec![hash_v6]));
        assert_eq!(si_v6.num, Some(1));

        let snap = svc_a.metrics();
        assert_eq!(snap, metrics_handle.snapshot());
        assert_eq!(snap.passive_announces_emitted, 2);
        assert!(snap.packets_sent > 0 && snap.packets_received > 0);

        svc_a.shutdown().await;
        svc_b.shutdown().await;
    }

    fn make_node_snapshot(
        id_byte: u8,
        addr_str: &str,
        consecutive_failures: u8,
        bep51_support: Bep51Support,
        bep42_verified: bool,
        last_responded_at: Instant,
    ) -> NodeSnapshot {
        NodeSnapshot {
            id: NodeId::new([id_byte; 20]),
            addr: canonicalize_socket_addr(addr_str.parse().expect("valid addr")),
            bep42_verified,
            bep51_support,
            last_responded_at,
            next_sample_at: last_responded_at,
            consecutive_failures,
        }
    }

    #[test]
    fn build_persisted_snapshot_ranks_deduplicates_and_caps() {
        use Bep51Support::{Supported as Sup, Unknown as Unk, Unsupported as Unsup};

        let base = Instant::now();
        let older = base;
        let newer = base + Duration::from_secs(110);
        let now_instant = base + Duration::from_secs(120);
        let now_unix = 1_700_000_500;

        let specs = [
            // Non-routable endpoints must be dropped
            (0x01, "0.0.0.0:6881", 0, Sup, true, newer),
            (0x02, "[::]:6881", 0, Sup, true, newer),
            // Cross-vnode duplicate: worse entry vs better entry at same addr
            (0x10, "198.51.100.1:6881", 2, Unsup, false, older),
            (0x11, "198.51.100.1:6881", 0, Sup, true, newer),
            // Ranking tier checks within IPv4
            (0x12, "198.51.100.2:6881", 0, Unk, true, newer),
            (0x13, "198.51.100.3:6881", 0, Unk, false, newer),
            (0x14, "198.51.100.4:6881", 0, Unsup, true, older),
            (0x15, "198.51.100.5:6881", 0, Unsup, true, newer),
            // Tier 5: failures=1 (capped out when max_per_family=5)
            (0x16, "198.51.100.6:6881", 1, Sup, true, newer),
            // IPv6 entries: deterministic tie-breaking by addr
            (0x22, "[2001:db8::2]:6881", 0, Sup, true, newer),
            (0x21, "[2001:db8::1]:6881", 0, Sup, true, newer),
        ];
        let snapshots: Vec<NodeSnapshot> = specs
            .into_iter()
            .map(|(id, addr, fail, bep51, bep42, ts)| {
                make_node_snapshot(id, addr, fail, bep51, bep42, ts)
            })
            .collect();

        let snap = build_persisted_snapshot(&snapshots, nz(5), now_instant, now_unix);
        assert_eq!(snap.saved_at_unix, now_unix);

        let addrs: Vec<String> = snap.nodes.iter().map(|n| n.addr.to_string()).collect();
        assert_eq!(
            addrs,
            vec![
                "198.51.100.1:6881",
                "198.51.100.2:6881",
                "198.51.100.3:6881",
                "198.51.100.5:6881",
                "198.51.100.4:6881",
                "[2001:db8::1]:6881",
                "[2001:db8::2]:6881",
            ]
        );
        // Deduplication kept the better entry (id 0x11, not 0x10)
        assert_eq!(snap.nodes[0].id, Some(NodeId::new([0x11; 20])));
        assert_eq!(snap.nodes[0].last_responded_unix, now_unix - 10);
        assert_eq!(snap.nodes[4].last_responded_unix, now_unix - 120);
    }

    #[test]
    fn build_persisted_snapshot_saturates_monotonic_clock_skew() {
        let base = Instant::now();
        let older = base;
        let now_instant = base + Duration::from_secs(120);
        let future_skew = now_instant + Duration::from_secs(30);
        let now_unix = 1_700_000_500;

        let future_snap = build_persisted_snapshot(
            &[make_node_snapshot(
                0x21,
                "[2001:db8::1]:6881",
                0,
                Bep51Support::Supported,
                true,
                future_skew,
            )],
            nz(4),
            now_instant,
            now_unix,
        );
        assert_eq!(future_snap.nodes[0].last_responded_unix, now_unix);

        let underflow_snap = build_persisted_snapshot(
            &[make_node_snapshot(
                0x30,
                "198.51.100.9:6881",
                0,
                Bep51Support::Unknown,
                false,
                older,
            )],
            nz(4),
            now_instant,
            5,
        );
        assert_eq!(underflow_snap.nodes[0].last_responded_unix, 0);
    }

    #[tokio::test]
    async fn snapshot_routing_nodes_queries_live_loopback_vnodes_concurrently() {
        let cfg_a = loopback_dual_config(6881, 6881, 1);
        let (svc_a, _passive_a, _a_v4, _a_v6) = spawn_ephemeral_dual_stack(&cfg_a);

        let cfg_b = loopback_dual_config(6882, 6882, 1);
        let (svc_b, _passive_b, b_v4, b_v6) = spawn_ephemeral_dual_stack(&cfg_b);

        svc_a
            .query_ping_on(VirtualNodeId::new(IpFamily::V4, 0), b_v4)
            .await
            .expect("v4 ping");
        svc_a
            .query_ping_on(VirtualNodeId::new(IpFamily::V6, 0), b_v6)
            .await
            .expect("v6 ping");

        let snap = svc_a.snapshot_routing_nodes(nz(10), 1_700_001_234).await;
        assert_eq!(snap.saved_at_unix, 1_700_001_234);
        assert_eq!(snap.nodes.len(), 2);
        assert_eq!(snap.nodes[0].addr, b_v4.to_socket_addr());
        assert_eq!(snap.nodes[1].addr, b_v6.to_socket_addr());

        svc_a.shutdown().await;
        svc_b.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn snapshot_routing_nodes_uses_tokio_instant_under_paused_time() {
        let cfg_a = loopback_dual_config(6881, 6881, 1);
        let (svc_a, _passive_a, _a_v4, _a_v6) = spawn_ephemeral_dual_stack(&cfg_a);

        let cfg_b = loopback_dual_config(6882, 6882, 1);
        let (svc_b, _passive_b, b_v4, _b_v6) = spawn_ephemeral_dual_stack(&cfg_b);

        svc_a
            .query_ping_on(VirtualNodeId::new(IpFamily::V4, 0), b_v4)
            .await
            .expect("v4 ping");

        tokio::time::advance(Duration::from_secs(60)).await;

        let now_unix = 1_700_001_234;
        let snap = svc_a.snapshot_routing_nodes(nz(10), now_unix).await;
        assert_eq!(snap.nodes.len(), 1);
        assert_eq!(snap.nodes[0].addr, b_v4.to_socket_addr());
        assert_eq!(snap.nodes[0].last_responded_unix, now_unix - 60);

        svc_a.shutdown().await;
        svc_b.shutdown().await;
    }

    #[tokio::test]
    async fn multi_vnode_gauges_and_closest_nodes_global_sort_dedup() {
        // 2 IPv4 vnodes + 2 IPv6 vnodes on svc_a; 3 remote peer nodes.
        let cfg_a = loopback_dual_config(6881, 6881, 2);
        let (svc_a, _passive_a) = DhtService::bind(&cfg_a, nz(64)).expect("bind svc_a");

        let cfg_p1 = loopback_dual_config(6881, 6881, 1);
        let (svc_p1, _rx1, p1_v4, p1_v6) = spawn_ephemeral_dual_stack(&cfg_p1);
        let cfg_p2 = loopback_dual_config(6882, 6882, 1);
        let (svc_p2, _rx2, p2_v4, p2_v6) = spawn_ephemeral_dual_stack(&cfg_p2);

        let v4_0 = VirtualNodeId::new(IpFamily::V4, 0);
        let v4_1 = VirtualNodeId::new(IpFamily::V4, 1);
        let v6_0 = VirtualNodeId::new(IpFamily::V6, 0);
        let v6_1 = VirtualNodeId::new(IpFamily::V6, 1);

        // Ping p1_v4 from BOTH v4_0 and v4_1 (overlap across vnodes!), plus p2_v4 from v4_1.
        let r_p1_v4_0 = svc_a.query_ping_on(v4_0, p1_v4).await.expect("v4_0 -> p1");
        let _ = svc_a.query_ping_on(v4_1, p1_v4).await.expect("v4_1 -> p1");
        let r_p2_v4_1 = svc_a.query_ping_on(v4_1, p2_v4).await.expect("v4_1 -> p2");

        // Ping p1_v6 from v6_0 and p2_v6 from v6_1.
        let r_p1_v6_0 = svc_a.query_ping_on(v6_0, p1_v6).await.expect("v6_0 -> p1");
        let r_p2_v6_1 = svc_a.query_ping_on(v6_1, p2_v6).await.expect("v6_1 -> p2");

        // Multi-vnode gauge aggregation: v4_0 has 1, v4_1 has 2 -> routing_nodes_v4 == 3;
        // v6_0 has 1, v6_1 has 1 -> routing_nodes_v6 == 2.
        let metrics = svc_a.metrics();
        assert_eq!(metrics.routing_nodes_v4, 3);
        assert_eq!(metrics.routing_nodes_v6, 2);

        // limit == 0 returns empty vec immediately.
        assert_eq!(svc_a.closest_nodes(NodeId::ZERO, 0).await, Vec::new());

        // Target exactly equal to p2_v6's NodeId -> p2_v6 must rank first, and p1_v4 is deduplicated!
        let target = r_p2_v6_1.id;
        let all_closest = svc_a.closest_nodes(target, 10).await;
        assert_eq!(
            all_closest.len(),
            4,
            "duplicate p1_v4 across v4_0/v4_1 must dedup to 1"
        );
        assert_eq!(all_closest[0].node.addr, p2_v6);

        // Verify global XOR order matches exact sorted distances across all 4 unique addrs.
        let mut expected_addrs = vec![
            (target.xor_distance(&r_p1_v4_0.id), p1_v4),
            (target.xor_distance(&r_p2_v4_1.id), p2_v4),
            (target.xor_distance(&r_p1_v6_0.id), p1_v6),
            (target.xor_distance(&r_p2_v6_1.id), p2_v6),
        ];
        expected_addrs.sort_unstable();
        let got_addrs: Vec<CanonicalAddr> = all_closest.iter().map(|rn| rn.node.addr).collect();
        let want_addrs: Vec<CanonicalAddr> = expected_addrs.into_iter().map(|(_, a)| a).collect();
        assert_eq!(got_addrs, want_addrs);

        // Truncation to limit == 2 returns the 2 globally closest unique contacts.
        let top2 = svc_a.closest_nodes(target, 2).await;
        assert_eq!(top2.len(), 2);
        assert_eq!(top2[0].node.addr, want_addrs[0]);
        assert_eq!(top2[1].node.addr, want_addrs[1]);

        // Tie-breaker keeps lower owner VirtualNodeId for duplicate p1_v4 across v4_0 and v4_1.
        let p1_entry = all_closest
            .iter()
            .find(|rn| rn.node.addr == p1_v4)
            .expect("p1_v4 present");
        assert_eq!(p1_entry.owner, v4_0);

        let v4_0 = VirtualNodeId::new(IpFamily::V4, 0);
        let unknown_v4 = VirtualNodeId::new(IpFamily::V4, 99);
        let probe_id = NodeId::new([0x88; 20]);
        let probe_addr = canonicalize_socket_addr("198.51.100.88:6881".parse().expect("v4"));
        assert!(svc_a.would_admit_discovered(v4_0, probe_id, probe_addr));
        assert!(!svc_a.would_admit_discovered(unknown_v4, probe_id, probe_addr));

        let metrics_handle = svc_a.metrics_handle();
        svc_a.shutdown().await;
        svc_p1.shutdown().await;
        svc_p2.shutdown().await;

        assert!(!svc_a.would_admit_discovered(v4_0, probe_id, probe_addr));

        let after_shutdown = metrics_handle.snapshot();
        assert_eq!(after_shutdown.routing_nodes_v4, 0);
        assert_eq!(after_shutdown.routing_nodes_v6, 0);
    }

    #[tokio::test]
    async fn take_passive_get_peers_rx_once_receives_live_events_and_closes_on_shutdown() {
        let cfg_a = loopback_dual_config(6881, 6881, 1);
        let cfg_b = loopback_dual_config(6881, 6881, 1);
        let (svc_a, _passive_a, a_v4_addr, a_v6_addr) = spawn_ephemeral_dual_stack(&cfg_a);
        let (svc_b, _passive_b, b_v4_addr, b_v6_addr) = spawn_ephemeral_dual_stack(&cfg_b);

        let mut gp_rx = svc_a
            .take_passive_get_peers_rx()
            .expect("first take_passive_get_peers_rx returns Some");
        assert!(
            svc_a.take_passive_get_peers_rx().is_none(),
            "second take_passive_get_peers_rx must return None"
        );

        let hash_v4 = DhtHash::new([0x91; 20]);
        let _ = svc_b
            .query_get_peers(a_v4_addr, hash_v4)
            .await
            .expect("v4 get_peers");
        let ev_v4 = tokio::time::timeout(Duration::from_secs(2), gp_rx.recv())
            .await
            .expect("v4 passive get_peers timeout")
            .expect("v4 passive get_peers event");
        assert_eq!(
            ev_v4,
            PassiveGetPeers {
                info_hash: hash_v4,
                sender: b_v4_addr,
                vnode: VirtualNodeId::new(IpFamily::V4, 0),
            }
        );

        let hash_v6 = DhtHash::new([0x92; 20]);
        let _ = svc_b
            .query_get_peers(a_v6_addr, hash_v6)
            .await
            .expect("v6 get_peers");
        let ev_v6 = tokio::time::timeout(Duration::from_secs(2), gp_rx.recv())
            .await
            .expect("v6 passive get_peers timeout")
            .expect("v6 passive get_peers event");
        assert_eq!(
            ev_v6,
            PassiveGetPeers {
                info_hash: hash_v6,
                sender: b_v6_addr,
                vnode: VirtualNodeId::new(IpFamily::V6, 0),
            }
        );

        svc_a.shutdown().await;
        svc_b.shutdown().await;
        assert!(
            gp_rx.recv().await.is_none(),
            "passive_get_peers_rx must close cleanly once DhtService shuts down"
        );
    }
}
