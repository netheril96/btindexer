//! Single-owner async `DhtNode` actor, handle, metrics, and passive announce events.

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::{NonZeroU8, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bt_config::{DhtConfigResolved, RateLimit};
use bt_protocol::bep42::{DEFAULT_CLIENT_SUFFIX, generate_bep42_node_id};
use bt_protocol::id::{DhtHash, NodeId};
use bt_protocol::krpc::{
    AnnouncePort, CompactNodeV4, CompactNodeV6, KrpcBodyIn, KrpcBodyOut, KrpcError, KrpcErrorCode,
    KrpcMessageOut, KrpcQueryIn, KrpcQueryOut, KrpcResponse, TxId, Want, decode_krpc, encode_krpc,
};
use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tracing::{debug, warn};

use crate::addr::{CanonicalAddr, IpFamily, VirtualNodeId, canonicalize_socket_addr};
use crate::bep42_voter::{ExternalIpVoter, VoteOutcome};
use crate::error::RpcError;
use crate::peer_store::PeerStore;
use crate::rate_limit::{KeyedIpLimiter, TokenBucket};
use crate::routing::{
    BUCKET_REPLACEMENT_FAILURE_THRESHOLD, Bep51Outcome, InsertOutcome, NodeSnapshot,
    RoutingFilterSnapshot, RoutingTable,
};
use crate::token::TokenManager;
use crate::transport::UdpTransport;

/// Maximum number of concurrent in-flight outbound queries per virtual node.
pub const MAX_PENDING_QUERIES: usize = 4_096;

/// Interval at which `DhtNode` sweeps timed-out queries, dropped receivers, and routing snapshots.
pub const SWEEP_INTERVAL: Duration = Duration::from_millis(250);

const MAX_UDP_PACKET_BYTES: usize = 65_535;
const COMMAND_CHANNEL_CAPACITY: usize = 1_024;
const MAX_BEP32_SNAPSHOT_NODES: usize = 64;
const MAX_BEP32_REPLY_NODES: usize = 8;
const MAX_SAMPLE_REPLY_HASHES: usize = 20;
const MAX_GET_PEERS_REPLY_VALUES: usize = 64;
const IO_ERR_LOG_COOLDOWN: Duration = Duration::from_secs(5);
pub(crate) const DEFAULT_MAX_CONSECUTIVE_FAILURES: NonZeroU8 = NonZeroU8::new(3).unwrap();
const _: () =
    assert!(BUCKET_REPLACEMENT_FAILURE_THRESHOLD < DEFAULT_MAX_CONSECUTIVE_FAILURES.get());

/// Shared atomic counters exposed by [`DhtNode`] and aggregated across a DHT service.
#[derive(Debug, Default)]
pub struct DhtMetrics {
    /// Total UDP packets successfully transmitted.
    pub packets_sent: AtomicU64,
    /// Total UDP datagrams received from the transport.
    pub packets_received: AtomicU64,
    /// Inbound packets silently dropped due to malformed bencode/KRPC encoding.
    pub malformed_dropped: AtomicU64,
    /// Inbound queries silently dropped due to global or per-IP rate limiting.
    pub rate_limited_dropped: AtomicU64,
    /// Valid passive `announce_peer` events emitted to the downstream consumer.
    pub passive_announces_emitted: AtomicU64,
    /// Valid passive `announce_peer` events dropped because the consumer channel was full/closed.
    pub passive_announces_dropped: AtomicU64,
    /// Outbound KRPC queries that expired without a matching response.
    pub outbound_timeouts: AtomicU64,
    /// Number of BEP 42 origin `NodeId` rekey operations performed on external-IP consensus.
    pub bep42_rekeys: AtomicU64,
    /// Live count of IPv4 routing-table contacts across active virtual nodes.
    pub routing_nodes_v4: AtomicU64,
    /// Live count of IPv6 routing-table contacts across active virtual nodes.
    pub routing_nodes_v6: AtomicU64,
}

impl DhtMetrics {
    /// Captures a point-in-time [`DhtMetricsSnapshot`] of all counters.
    #[must_use]
    pub fn snapshot(&self) -> DhtMetricsSnapshot {
        DhtMetricsSnapshot {
            packets_sent: self.packets_sent.load(Ordering::Relaxed),
            packets_received: self.packets_received.load(Ordering::Relaxed),
            malformed_dropped: self.malformed_dropped.load(Ordering::Relaxed),
            rate_limited_dropped: self.rate_limited_dropped.load(Ordering::Relaxed),
            passive_announces_emitted: self.passive_announces_emitted.load(Ordering::Relaxed),
            passive_announces_dropped: self.passive_announces_dropped.load(Ordering::Relaxed),
            outbound_timeouts: self.outbound_timeouts.load(Ordering::Relaxed),
            bep42_rekeys: self.bep42_rekeys.load(Ordering::Relaxed),
            routing_nodes_v4: self.routing_nodes_v4.load(Ordering::Relaxed),
            routing_nodes_v6: self.routing_nodes_v6.load(Ordering::Relaxed),
        }
    }
}

/// Immutable point-in-time copy of [`DhtMetrics`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DhtMetricsSnapshot {
    /// Total UDP packets successfully transmitted.
    pub packets_sent: u64,
    /// Total UDP datagrams received from the transport.
    pub packets_received: u64,
    /// Inbound packets silently dropped due to malformed bencode/KRPC encoding.
    pub malformed_dropped: u64,
    /// Inbound queries silently dropped due to global or per-IP rate limiting.
    pub rate_limited_dropped: u64,
    /// Valid passive `announce_peer` events emitted to the downstream consumer.
    pub passive_announces_emitted: u64,
    /// Valid passive `announce_peer` events dropped because the consumer channel was full/closed.
    pub passive_announces_dropped: u64,
    /// Outbound KRPC queries that expired without a matching response.
    pub outbound_timeouts: u64,
    /// Number of BEP 42 origin `NodeId` rekey operations performed on external-IP consensus.
    pub bep42_rekeys: u64,
    /// Live count of IPv4 routing-table contacts across active virtual nodes.
    pub routing_nodes_v4: u64,
    /// Live count of IPv6 routing-table contacts across active virtual nodes.
    pub routing_nodes_v6: u64,
}

/// Passive DHT discovery event emitted to downstream crawlers without blocking UDP I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PassiveEvent {
    /// A remote peer completed an `announce_peer` with a valid write token.
    AnnouncePeer {
        /// 20-byte DHT lookup key announced by the peer.
        info_hash: DhtHash,
        /// Canonicalized peer endpoint (packet source port when `implied_port` is set).
        peer: CanonicalAddr,
        /// Virtual node that received the announcement.
        vnode: VirtualNodeId,
    },
}

/// Low-priority passive `info_hash` observed from a rate-limited inbound `get_peers` query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PassiveGetPeers {
    /// 20-byte DHT lookup key queried by the remote node.
    pub info_hash: DhtHash,
    /// Canonicalized sender endpoint.
    pub sender: CanonicalAddr,
    /// Virtual node that received the query.
    pub vnode: VirtualNodeId,
}

/// Bounded passive event senders attached to a spawned [`DhtNode`].
#[derive(Debug, Clone)]
pub struct PassiveSenders {
    /// High-priority channel for verified inbound `announce_peer` events.
    pub announces: mpsc::Sender<PassiveEvent>,
    /// Optional low-priority channel for inbound `get_peers` info-hash observations.
    pub get_peers: Option<mpsc::Sender<PassiveGetPeers>>,
}

/// Lock-free cross-family compact node snapshot feeds used for strict BEP 32 `want` replies.
#[derive(Debug, Clone, Default)]
pub struct SiblingSnapshots {
    /// Latest IPv4 compact nodes published by a sibling IPv4 virtual node.
    pub v4: Option<watch::Receiver<Arc<Vec<CompactNodeV4>>>>,
    /// Latest IPv6 compact nodes published by a sibling IPv6 virtual node.
    pub v6: Option<watch::Receiver<Arc<Vec<CompactNodeV6>>>>,
}

/// Publisher channel for a node's own compact node snapshot matching its [`IpFamily`].
#[derive(Debug, Clone)]
pub enum LocalCompactTx {
    /// Publisher for an IPv4 node.
    V4(watch::Sender<Arc<Vec<CompactNodeV4>>>),
    /// Publisher for an IPv6 node.
    V6(watch::Sender<Arc<Vec<CompactNodeV6>>>),
}

impl LocalCompactTx {
    /// Creates a matching `LocalCompactTx` and watch receiver for `family`.
    #[must_use]
    pub fn channel_for(family: IpFamily) -> (Self, SiblingSnapshots) {
        match family {
            IpFamily::V4 => {
                let (tx, rx) = watch::channel(Arc::new(Vec::new()));
                (
                    Self::V4(tx),
                    SiblingSnapshots {
                        v4: Some(rx),
                        v6: None,
                    },
                )
            }
            IpFamily::V6 => {
                let (tx, rx) = watch::channel(Arc::new(Vec::new()));
                (
                    Self::V6(tx),
                    SiblingSnapshots {
                        v4: None,
                        v6: Some(rx),
                    },
                )
            }
        }
    }
}

/// Configuration for spawning a single virtual [`DhtNode`].
#[derive(Debug, Clone, Copy)]
pub struct DhtNodeConfig {
    /// Virtual node identity (`family` and zero-based `index`).
    pub vnode: VirtualNodeId,
    /// Whether BEP 42 external-IP consensus rekeying is enabled.
    pub bep42_enabled: bool,
    /// Byte-19 BEP 42 `rand` seed for this virtual node.
    pub bep42_rand: u8,
    /// Whether passive harvesting is enabled for verified inbound `announce_peer` queries and
    /// rate-limited inbound `get_peers` queries.
    pub incoming_announce_harvesting: bool,
    /// Kademlia k-bucket size.
    pub k_bucket_size: NonZeroUsize,
    /// Maximum routing table entries for this virtual node.
    pub max_nodes: NonZeroUsize,
    /// Timeout before an outbound KRPC query expires.
    pub query_timeout: Duration,
    /// Outbound per-IP token-bucket rate limit.
    pub outbound_per_ip_limit: RateLimit,
    /// Inbound global token-bucket rate limit.
    pub inbound_global_limit: RateLimit,
    /// Inbound per-IP token-bucket rate limit.
    pub inbound_per_ip_limit: RateLimit,
    /// Clamp applied to productive BEP 51 sampling intervals.
    pub bep51_interval_clamp: Duration,
    /// Minimum backoff applied when BEP 51 sampling yields zero new hashes.
    pub bep51_zero_yield_backoff: Duration,
    /// Maximum concurrent in-flight outbound queries (defaults to [`MAX_PENDING_QUERIES`]).
    pub max_pending_queries: NonZeroUsize,
}

impl DhtNodeConfig {
    /// Builds a [`DhtNodeConfig`] from resolved configuration for `vnode` and `bep42_rand`.
    #[must_use]
    pub fn from_resolved(vnode: VirtualNodeId, bep42_rand: u8, cfg: &DhtConfigResolved) -> Self {
        Self {
            vnode,
            bep42_enabled: cfg.enable_bep42,
            bep42_rand,
            incoming_announce_harvesting: cfg.enable_incoming_announce_harvesting,
            k_bucket_size: cfg.k_bucket_size,
            max_nodes: cfg.max_nodes_per_family,
            query_timeout: cfg.query_timeout,
            outbound_per_ip_limit: cfg.outbound_per_ip_limit,
            inbound_global_limit: cfg.inbound_global_limit,
            inbound_per_ip_limit: cfg.inbound_per_ip_limit,
            bep51_interval_clamp: cfg.bep51_interval_clamp,
            bep51_zero_yield_backoff: cfg.bep51_zero_yield_backoff,
            max_pending_queries: const { NonZeroUsize::new(MAX_PENDING_QUERIES).unwrap() },
        }
    }
}

enum NodeCommand {
    Query {
        target: CanonicalAddr,
        query: OutboundQueryKind,
        tx: oneshot::Sender<Result<KrpcResponse, RpcError>>,
    },
    SampleCandidates {
        cooldown: Duration,
        limit: usize,
        tx: oneshot::Sender<Vec<NodeSnapshot>>,
    },
    FindNodeCandidates {
        cooldown: Duration,
        limit: usize,
        tx: oneshot::Sender<Vec<NodeSnapshot>>,
    },
    StaleNodes {
        stale_after: Duration,
        ping_cooldown: Duration,
        limit: usize,
        tx: oneshot::Sender<Vec<NodeSnapshot>>,
    },
    RecordBep51Outcome {
        id: NodeId,
        outcome: Bep51Outcome,
        tx: oneshot::Sender<bool>,
    },
    RecordFailureById {
        id: NodeId,
        max_failures: NonZeroU8,
        tx: oneshot::Sender<bool>,
    },
    RecordFailureByAddr {
        addr: CanonicalAddr,
        max_failures: NonZeroU8,
        tx: oneshot::Sender<Option<NodeId>>,
    },
    OriginId {
        tx: oneshot::Sender<NodeId>,
    },
    RoutingTableLen {
        tx: oneshot::Sender<usize>,
    },
    RoutingSnapshot {
        id: NodeId,
        tx: oneshot::Sender<Option<NodeSnapshot>>,
    },
    SnapshotNodes {
        tx: oneshot::Sender<Vec<NodeSnapshot>>,
    },
    ClosestNodes {
        target: NodeId,
        limit: usize,
        tx: oneshot::Sender<Vec<NodeSnapshot>>,
    },
}

enum OutboundQueryKind {
    Ping,
    FindNode {
        target: NodeId,
        want: Option<Want>,
    },
    GetPeers {
        info_hash: DhtHash,
        want: Option<Want>,
    },
    SampleInfohashes {
        target: NodeId,
        want: Option<Want>,
    },
    AnnouncePeer {
        info_hash: DhtHash,
        port: AnnouncePort,
        token: Vec<u8>,
    },
}

impl OutboundQueryKind {
    fn into_krpc(self, local_id: NodeId) -> (KrpcQueryOut, bool) {
        match self {
            Self::Ping => (KrpcQueryOut::Ping { id: local_id }, false),
            Self::FindNode { target, want } => (
                KrpcQueryOut::FindNode {
                    id: local_id,
                    target,
                    want,
                },
                false,
            ),
            Self::GetPeers { info_hash, want } => (
                KrpcQueryOut::GetPeers {
                    id: local_id,
                    info_hash,
                    want,
                },
                false,
            ),
            Self::SampleInfohashes { target, want } => (
                KrpcQueryOut::SampleInfohashes {
                    id: local_id,
                    target,
                    want,
                },
                true,
            ),
            Self::AnnouncePeer {
                info_hash,
                port,
                token,
            } => (
                KrpcQueryOut::AnnouncePeer {
                    id: local_id,
                    info_hash,
                    port,
                    token,
                },
                false,
            ),
        }
    }
}

struct PendingEntry {
    tx: oneshot::Sender<Result<KrpcResponse, RpcError>>,
    deadline: Instant,
    is_sample_infohashes: bool,
}

/// Async handle for issuing RPCs and routing feedback to a single [`DhtNode`] actor.
#[derive(Debug, Clone)]
pub struct DhtNodeHandle {
    vnode: VirtualNodeId,
    local_addr: CanonicalAddr,
    cmd_tx: mpsc::Sender<NodeCommand>,
    metrics: Arc<DhtMetrics>,
    filter_rx: watch::Receiver<Arc<RoutingFilterSnapshot>>,
}

impl DhtNodeHandle {
    /// Returns the [`VirtualNodeId`] owned by this node.
    #[must_use]
    pub const fn vnode(&self) -> VirtualNodeId {
        self.vnode
    }

    /// Returns the [`IpFamily`] served by this node.
    #[must_use]
    pub const fn family(&self) -> IpFamily {
        self.vnode.family
    }

    /// Returns the canonicalized local UDP endpoint bound by this node.
    #[must_use]
    pub const fn local_addr(&self) -> CanonicalAddr {
        self.local_addr
    }

    /// Returns a point-in-time [`DhtMetricsSnapshot`] for this node's metrics handle.
    #[must_use]
    pub fn metrics(&self) -> DhtMetricsSnapshot {
        self.metrics.snapshot()
    }

    /// Returns the shared atomic [`DhtMetrics`] handle.
    #[must_use]
    pub fn metrics_handle(&self) -> Arc<DhtMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Synchronously checks whether this node's latest routing-table snapshot would admit a
    /// newly discovered `(id, addr)` contact for discovery probing.
    #[must_use]
    pub fn would_admit_discovered(&self, id: NodeId, addr: CanonicalAddr) -> bool {
        self.filter_rx.borrow().would_admit(id, addr)
    }

    /// Sends a KRPC `ping` query to `target`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError`] on family mismatch, rate limiting, capacity, send failure, timeout,
    /// remote KRPC error, or node shutdown.
    pub async fn ping(&self, target: CanonicalAddr) -> Result<KrpcResponse, RpcError> {
        self.send_query(target, OutboundQueryKind::Ping).await
    }

    /// Sends a KRPC `find_node` query for `sought` to `target` with optional BEP 32 `want`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError`] on family mismatch, rate limiting, capacity, send failure, timeout,
    /// remote KRPC error, or node shutdown.
    pub async fn find_node(
        &self,
        target: CanonicalAddr,
        sought: NodeId,
        want: Option<Want>,
    ) -> Result<KrpcResponse, RpcError> {
        self.send_query(
            target,
            OutboundQueryKind::FindNode {
                target: sought,
                want,
            },
        )
        .await
    }

    /// Sends a KRPC `get_peers` query for `info_hash` to `target` with optional BEP 32 `want`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError`] on family mismatch, rate limiting, capacity, send failure, timeout,
    /// remote KRPC error, or node shutdown.
    pub async fn get_peers(
        &self,
        target: CanonicalAddr,
        info_hash: DhtHash,
        want: Option<Want>,
    ) -> Result<KrpcResponse, RpcError> {
        self.send_query(target, OutboundQueryKind::GetPeers { info_hash, want })
            .await
    }

    /// Sends a BEP 51 `sample_infohashes` query for `sought` to `target`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError`] on family mismatch, rate limiting, capacity, send failure, timeout,
    /// remote KRPC error, or node shutdown.
    pub async fn sample_infohashes(
        &self,
        target: CanonicalAddr,
        sought: NodeId,
        want: Option<Want>,
    ) -> Result<KrpcResponse, RpcError> {
        self.send_query(
            target,
            OutboundQueryKind::SampleInfohashes {
                target: sought,
                want,
            },
        )
        .await
    }

    /// Sends a KRPC `announce_peer` query to `target`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError`] on family mismatch, rate limiting, capacity, send failure, timeout,
    /// remote KRPC error, or node shutdown.
    pub async fn announce_peer(
        &self,
        target: CanonicalAddr,
        info_hash: DhtHash,
        port: AnnouncePort,
        token: Vec<u8>,
    ) -> Result<KrpcResponse, RpcError> {
        self.send_query(
            target,
            OutboundQueryKind::AnnouncePeer {
                info_hash,
                port,
                token,
            },
        )
        .await
    }

    /// Selects up to `limit` BEP 51 sampling candidates from this node's routing table.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::Shutdown`] if the node actor has exited.
    pub async fn sample_candidates(
        &self,
        cooldown: Duration,
        limit: usize,
    ) -> Result<Vec<NodeSnapshot>, RpcError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(NodeCommand::SampleCandidates {
                cooldown,
                limit,
                tx,
            })
            .await
            .map_err(|_| RpcError::Shutdown)?;
        rx.await.map_err(|_| RpcError::Shutdown)
    }

    /// Selects up to `limit` `find_node` exploration candidates from this node's routing table.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::Shutdown`] if the node actor has exited.
    pub async fn find_node_candidates(
        &self,
        cooldown: Duration,
        limit: usize,
    ) -> Result<Vec<NodeSnapshot>, RpcError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(NodeCommand::FindNodeCandidates {
                cooldown,
                limit,
                tx,
            })
            .await
            .map_err(|_| RpcError::Shutdown)?;
        rx.await.map_err(|_| RpcError::Shutdown)
    }

    /// Selects up to `limit` stale routing-table nodes eligible for a liveness `ping`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::Shutdown`] if the node actor has exited.
    pub async fn stale_nodes(
        &self,
        stale_after: Duration,
        ping_cooldown: Duration,
        limit: usize,
    ) -> Result<Vec<NodeSnapshot>, RpcError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(NodeCommand::StaleNodes {
                stale_after,
                ping_cooldown,
                limit,
                tx,
            })
            .await
            .map_err(|_| RpcError::Shutdown)?;
        rx.await.map_err(|_| RpcError::Shutdown)
    }

    /// Records a BEP 51 `sample_infohashes` outcome for `id` in this node's routing table.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::Shutdown`] if the node actor has exited.
    pub async fn record_bep51_outcome(
        &self,
        id: NodeId,
        outcome: Bep51Outcome,
    ) -> Result<bool, RpcError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(NodeCommand::RecordBep51Outcome { id, outcome, tx })
            .await
            .map_err(|_| RpcError::Shutdown)?;
        rx.await.map_err(|_| RpcError::Shutdown)
    }

    /// Records a failure for `id`, evicting it once `consecutive_failures >= max_failures`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::Shutdown`] if the node actor has exited.
    pub async fn record_failure_by_id(
        &self,
        id: NodeId,
        max_failures: NonZeroU8,
    ) -> Result<bool, RpcError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(NodeCommand::RecordFailureById {
                id,
                max_failures,
                tx,
            })
            .await
            .map_err(|_| RpcError::Shutdown)?;
        rx.await.map_err(|_| RpcError::Shutdown)
    }

    /// Records a failure for `addr`, evicting its node once `consecutive_failures >= max_failures`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::Shutdown`] if the node actor has exited.
    pub async fn record_failure_by_addr(
        &self,
        addr: CanonicalAddr,
        max_failures: NonZeroU8,
    ) -> Result<Option<NodeId>, RpcError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(NodeCommand::RecordFailureByAddr {
                addr,
                max_failures,
                tx,
            })
            .await
            .map_err(|_| RpcError::Shutdown)?;
        rx.await.map_err(|_| RpcError::Shutdown)
    }

    /// Returns this node's current origin [`NodeId`].
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::Shutdown`] if the node actor has exited.
    pub async fn origin_id(&self) -> Result<NodeId, RpcError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(NodeCommand::OriginId { tx })
            .await
            .map_err(|_| RpcError::Shutdown)?;
        rx.await.map_err(|_| RpcError::Shutdown)
    }

    /// Returns the number of nodes currently held in this node's routing table.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::Shutdown`] if the node actor has exited.
    pub async fn routing_table_len(&self) -> Result<usize, RpcError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(NodeCommand::RoutingTableLen { tx })
            .await
            .map_err(|_| RpcError::Shutdown)?;
        rx.await.map_err(|_| RpcError::Shutdown)
    }

    /// Returns a point-in-time routing snapshot for `id`, if present.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::Shutdown`] if the node actor has exited.
    pub async fn routing_snapshot(&self, id: NodeId) -> Result<Option<NodeSnapshot>, RpcError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(NodeCommand::RoutingSnapshot { id, tx })
            .await
            .map_err(|_| RpcError::Shutdown)?;
        rx.await.map_err(|_| RpcError::Shutdown)
    }

    /// Returns snapshots of all contacts currently held in this node's routing table.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::Shutdown`] if the node actor has exited.
    pub async fn snapshot_nodes(&self) -> Result<Vec<NodeSnapshot>, RpcError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(NodeCommand::SnapshotNodes { tx })
            .await
            .map_err(|_| RpcError::Shutdown)?;
        rx.await.map_err(|_| RpcError::Shutdown)
    }

    /// Returns up to `limit` contacts from this node's routing table closest by XOR distance to
    /// `target`.
    ///
    /// # Errors
    ///
    /// Returns [`RpcError::Shutdown`] if the node actor has exited.
    pub async fn closest_nodes(
        &self,
        target: NodeId,
        limit: usize,
    ) -> Result<Vec<NodeSnapshot>, RpcError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(NodeCommand::ClosestNodes { target, limit, tx })
            .await
            .map_err(|_| RpcError::Shutdown)?;
        rx.await.map_err(|_| RpcError::Shutdown)
    }

    async fn send_query(
        &self,
        target: CanonicalAddr,
        query: OutboundQueryKind,
    ) -> Result<KrpcResponse, RpcError> {
        if target.family() != self.vnode.family {
            return Err(RpcError::AddressFamilyMismatch {
                expected: Some(self.vnode.family),
                actual: target.family(),
            });
        }
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(NodeCommand::Query { target, query, tx })
            .await
            .map_err(|_| RpcError::Shutdown)?;
        rx.await.map_err(|_| RpcError::Shutdown)?
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SnapshotPublishState {
    Uninitialized,
    Clean,
    Dirty,
}

#[derive(Clone, Copy)]
enum GeneralInboundQuery {
    Ping,
    FindNode {
        target: NodeId,
        want: Option<Want>,
    },
    GetPeers {
        info_hash: DhtHash,
        want: Option<Want>,
    },
    SampleInfohashes {
        target: NodeId,
        want: Option<Want>,
    },
    Unknown,
}

/// Single-owner async DHT actor owning a UDP transport, routing table, peer store,
/// rotating token manager, BEP 42 voter, and rate limiters.
pub struct DhtNode<T: UdpTransport> {
    vnode: VirtualNodeId,
    transport: T,
    cmd_rx: mpsc::Receiver<NodeCommand>,
    shutdown: watch::Receiver<bool>,
    passive_tx: mpsc::Sender<PassiveEvent>,
    passive_get_peers_tx: Option<mpsc::Sender<PassiveGetPeers>>,
    metrics: Arc<DhtMetrics>,
    routing: RoutingTable,
    last_reported_routing_len: usize,
    peer_store: PeerStore,
    token_manager: TokenManager,
    voter: ExternalIpVoter,
    outbound_ip_limiter: KeyedIpLimiter,
    inbound_global_limiter: TokenBucket,
    inbound_announce_global_limiter: TokenBucket,
    inbound_per_ip_limiter: KeyedIpLimiter,
    pending: HashMap<(TxId, CanonicalAddr), PendingEntry>,
    local_compact_tx: LocalCompactTx,
    sibling_snapshots: SiblingSnapshots,
    snapshot_state: SnapshotPublishState,
    filter_tx: watch::Sender<Arc<RoutingFilterSnapshot>>,
    routing_filter_dirty: bool,
    bep42_enabled: bool,
    bep42_rand: u8,
    incoming_announce_harvesting: bool,
    query_timeout: Duration,
    bep51_interval_clamp: Duration,
    bep51_zero_yield_backoff: Duration,
    max_pending_queries: usize,
    last_io_err_log: Option<Instant>,
    rng: StdRng,
}

impl<T: UdpTransport> Drop for DhtNode<T> {
    fn drop(&mut self) {
        if self.last_reported_routing_len > 0 {
            let delta = u64::try_from(self.last_reported_routing_len).unwrap_or(u64::MAX);
            self.family_routing_gauge()
                .fetch_sub(delta, Ordering::Relaxed);
            self.last_reported_routing_len = 0;
        }
    }
}

impl<T: UdpTransport> DhtNode<T> {
    /// Spawns a [`DhtNode`] actor on the current Tokio runtime, returning its [`DhtNodeHandle`]
    /// and task [`JoinHandle`].
    #[must_use]
    pub fn spawn(
        transport: T,
        cfg: DhtNodeConfig,
        passive_tx: mpsc::Sender<PassiveEvent>,
        shutdown: watch::Receiver<bool>,
        metrics: Arc<DhtMetrics>,
        local_compact_tx: LocalCompactTx,
        sibling_snapshots: SiblingSnapshots,
    ) -> (DhtNodeHandle, JoinHandle<()>) {
        Self::spawn_with_passive_senders(
            transport,
            cfg,
            PassiveSenders {
                announces: passive_tx,
                get_peers: None,
            },
            shutdown,
            metrics,
            local_compact_tx,
            sibling_snapshots,
        )
    }

    /// Spawns a [`DhtNode`] actor with explicit [`PassiveSenders`] for both high-priority
    /// verified `announce_peer` events and optional low-priority inbound `get_peers` observations.
    #[must_use]
    pub fn spawn_with_passive_senders(
        transport: T,
        cfg: DhtNodeConfig,
        passive: PassiveSenders,
        shutdown: watch::Receiver<bool>,
        metrics: Arc<DhtMetrics>,
        local_compact_tx: LocalCompactTx,
        sibling_snapshots: SiblingSnapshots,
    ) -> (DhtNodeHandle, JoinHandle<()>) {
        let mut rng = StdRng::from_os_rng();
        let mut origin_bytes = [0u8; 20];
        rng.fill_bytes(&mut origin_bytes);
        let origin = NodeId::new(origin_bytes);

        let now = now_std();
        let local_addr = transport.local_addr();
        let (cmd_tx, cmd_rx) = mpsc::channel(COMMAND_CHANNEL_CAPACITY);
        let routing = RoutingTable::new(cfg.vnode.family, origin, cfg.k_bucket_size, cfg.max_nodes);
        let (filter_tx, filter_rx) = watch::channel(Arc::new(routing.filter_snapshot()));

        let actor = Self {
            vnode: cfg.vnode,
            transport,
            cmd_rx,
            shutdown,
            passive_tx: passive.announces,
            passive_get_peers_tx: passive.get_peers,
            metrics: Arc::clone(&metrics),
            routing,
            last_reported_routing_len: 0,
            peer_store: PeerStore::new(),
            token_manager: TokenManager::new(now, &mut rng),
            voter: ExternalIpVoter::new(cfg.vnode.family),
            outbound_ip_limiter: KeyedIpLimiter::new(cfg.outbound_per_ip_limit),
            inbound_global_limiter: TokenBucket::new(cfg.inbound_global_limit, now),
            inbound_announce_global_limiter: TokenBucket::new(cfg.inbound_global_limit, now),
            inbound_per_ip_limiter: KeyedIpLimiter::new(cfg.inbound_per_ip_limit),
            pending: HashMap::new(),
            local_compact_tx,
            sibling_snapshots,
            snapshot_state: SnapshotPublishState::Uninitialized,
            filter_tx,
            routing_filter_dirty: false,
            bep42_enabled: cfg.bep42_enabled,
            bep42_rand: cfg.bep42_rand,
            incoming_announce_harvesting: cfg.incoming_announce_harvesting,
            query_timeout: cfg.query_timeout,
            bep51_interval_clamp: cfg.bep51_interval_clamp,
            bep51_zero_yield_backoff: cfg.bep51_zero_yield_backoff,
            max_pending_queries: cfg.max_pending_queries.get(),
            last_io_err_log: None,
            rng,
        };

        let handle = DhtNodeHandle {
            vnode: cfg.vnode,
            local_addr,
            cmd_tx,
            metrics,
            filter_rx,
        };
        let task = tokio::spawn(actor.run());
        (handle, task)
    }

    async fn run(mut self) {
        let mut recv_buf = vec![0u8; MAX_UDP_PACKET_BYTES];
        let mut sweep_interval = tokio::time::interval(SWEEP_INTERVAL);
        sweep_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            if *self.shutdown.borrow() {
                break;
            }

            tokio::select! {
                changed = self.shutdown.changed() => {
                    if changed.is_err() || *self.shutdown.borrow() {
                        break;
                    }
                }
                recv_res = self.transport.recv_from(&mut recv_buf) => {
                    self.handle_recv_result(recv_res, &recv_buf).await;
                }
                maybe_cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else {
                        break;
                    };
                    self.handle_command(cmd).await;
                }
                _ = sweep_interval.tick() => {
                    self.handle_sweep();
                }
            }
        }

        self.pending.clear();
    }

    async fn handle_recv_result(
        &mut self,
        recv_res: io::Result<(usize, SocketAddr)>,
        recv_buf: &[u8],
    ) {
        let now = now_std();
        let (len, raw_sender) = match recv_res {
            Ok(pair) => pair,
            Err(err) => {
                self.log_udp_error("recv_from", None, &err, now);
                return;
            }
        };

        self.metrics
            .packets_received
            .fetch_add(1, Ordering::Relaxed);
        let sender = canonicalize_socket_addr(raw_sender);
        if sender.family() != self.vnode.family || !sender.is_routable_peer() {
            self.metrics
                .malformed_dropped
                .fetch_add(1, Ordering::Relaxed);
            return;
        }

        let Ok(msg) = decode_krpc(&recv_buf[..len]) else {
            self.metrics
                .malformed_dropped
                .fetch_add(1, Ordering::Relaxed);
            return;
        };

        match msg.body {
            KrpcBodyIn::Query(query) => {
                self.handle_inbound_query(sender, msg.tx_id, query, now)
                    .await;
            }
            KrpcBodyIn::Response(resp) => {
                self.handle_inbound_response(sender, msg.tx_id, msg.external_ip, resp, now);
            }
            KrpcBodyIn::Error(err) => {
                self.handle_inbound_error(sender, msg.tx_id, err, now);
            }
        }
    }

    fn try_acquire_inbound_bucket(
        limiter: &mut TokenBucket,
        metrics: &DhtMetrics,
        now: Instant,
    ) -> bool {
        if limiter.try_acquire(now) {
            true
        } else {
            metrics.rate_limited_dropped.fetch_add(1, Ordering::Relaxed);
            false
        }
    }

    fn dispatch_general_inbound_query(
        &mut self,
        origin: NodeId,
        sender: CanonicalAddr,
        query: GeneralInboundQuery,
        now: Instant,
    ) -> KrpcBodyOut {
        match query {
            GeneralInboundQuery::Ping => KrpcBodyOut::Response(empty_response(origin)),
            GeneralInboundQuery::FindNode { target, want } => {
                let (nodes, nodes6) = self.build_nodes_for_want(&target, want);
                let mut resp = empty_response(origin);
                resp.nodes = nodes;
                resp.nodes6 = nodes6;
                KrpcBodyOut::Response(resp)
            }
            GeneralInboundQuery::GetPeers { info_hash, want } => {
                self.handle_inbound_get_peers(origin, sender, info_hash, want, now)
            }
            GeneralInboundQuery::SampleInfohashes { target, want } => {
                self.handle_inbound_sample_infohashes(origin, target, want, now)
            }
            GeneralInboundQuery::Unknown => KrpcBodyOut::Error(KrpcError {
                code: KrpcErrorCode::MethodUnknown,
                message: "method unknown".to_owned(),
            }),
        }
    }

    async fn handle_inbound_query(
        &mut self,
        sender: CanonicalAddr,
        tx_id: TxId,
        query: KrpcQueryIn,
        now: Instant,
    ) {
        if !self.inbound_per_ip_limiter.try_acquire(sender.ip(), now) {
            self.metrics
                .rate_limited_dropped
                .fetch_add(1, Ordering::Relaxed);
            return;
        }

        let origin = self.routing.origin();
        let general = match query {
            KrpcQueryIn::Known(KrpcQueryOut::AnnouncePeer {
                info_hash,
                port,
                token,
                ..
            }) => {
                let body =
                    if self
                        .token_manager
                        .verify(now, &mut self.rng, sender, &info_hash, &token)
                    {
                        if !Self::try_acquire_inbound_bucket(
                            &mut self.inbound_announce_global_limiter,
                            &self.metrics,
                            now,
                        ) {
                            return;
                        }
                        self.record_verified_announce_peer(origin, sender, info_hash, port, now)
                    } else {
                        if !Self::try_acquire_inbound_bucket(
                            &mut self.inbound_global_limiter,
                            &self.metrics,
                            now,
                        ) {
                            return;
                        }
                        KrpcBodyOut::Error(KrpcError {
                            code: KrpcErrorCode::Protocol,
                            message: "invalid announce token".to_owned(),
                        })
                    };
                self.send_inbound_reply(sender, tx_id, body, now).await;
                return;
            }
            KrpcQueryIn::Known(KrpcQueryOut::Ping { .. }) => GeneralInboundQuery::Ping,
            KrpcQueryIn::Known(KrpcQueryOut::FindNode { target, want, .. }) => {
                GeneralInboundQuery::FindNode { target, want }
            }
            KrpcQueryIn::Known(KrpcQueryOut::GetPeers {
                info_hash, want, ..
            }) => GeneralInboundQuery::GetPeers { info_hash, want },
            KrpcQueryIn::Known(KrpcQueryOut::SampleInfohashes { target, want, .. }) => {
                GeneralInboundQuery::SampleInfohashes { target, want }
            }
            KrpcQueryIn::Unknown { .. } => GeneralInboundQuery::Unknown,
        };

        if !Self::try_acquire_inbound_bucket(&mut self.inbound_global_limiter, &self.metrics, now) {
            return;
        }
        let body = self.dispatch_general_inbound_query(origin, sender, general, now);
        self.send_inbound_reply(sender, tx_id, body, now).await;
    }

    async fn send_inbound_reply(
        &mut self,
        sender: CanonicalAddr,
        tx_id: TxId,
        body: KrpcBodyOut,
        now: Instant,
    ) {
        let target_addr = sender.to_socket_addr();
        let reply = KrpcMessageOut {
            tx_id,
            external_ip: Some(target_addr),
            body,
        };
        let encoded = encode_krpc(&reply);
        match self.transport.send_to(&encoded, target_addr).await {
            Ok(_) => {
                self.metrics.packets_sent.fetch_add(1, Ordering::Relaxed);
            }
            Err(err) => {
                self.log_udp_error("send_to(reply)", Some(target_addr), &err, now);
            }
        }
    }

    fn handle_inbound_get_peers(
        &mut self,
        origin: NodeId,
        sender: CanonicalAddr,
        info_hash: DhtHash,
        want: Option<Want>,
        now: Instant,
    ) -> KrpcBodyOut {
        if self.incoming_announce_harvesting
            && sender.is_routable_peer()
            && let Some(tx) = &self.passive_get_peers_tx
        {
            let _ = tx.try_send(PassiveGetPeers {
                info_hash,
                sender,
                vnode: self.vnode,
            });
        }
        let token = self
            .token_manager
            .issue(now, &mut self.rng, sender, &info_hash)
            .to_vec();
        let own_family_wanted = match want {
            None | Some(Want::Both) => true,
            Some(Want::N4) => self.vnode.family == IpFamily::V4,
            Some(Want::N6) => self.vnode.family == IpFamily::V6,
        };
        let values: Vec<SocketAddr> = if own_family_wanted {
            self.peer_store
                .get_peers(&info_hash, now, MAX_GET_PEERS_REPLY_VALUES)
                .into_iter()
                .map(CanonicalAddr::to_socket_addr)
                .collect()
        } else {
            Vec::new()
        };
        let (mut nodes, mut nodes6) =
            self.build_nodes_for_want(&NodeId::new(*info_hash.as_bytes()), want);
        if !values.is_empty() {
            match self.vnode.family {
                IpFamily::V4 => nodes.clear(),
                IpFamily::V6 => nodes6.clear(),
            }
        }
        let mut resp = empty_response(origin);
        resp.token = Some(token);
        resp.values = values;
        resp.nodes = nodes;
        resp.nodes6 = nodes6;
        KrpcBodyOut::Response(resp)
    }

    fn handle_inbound_sample_infohashes(
        &mut self,
        origin: NodeId,
        target: NodeId,
        want: Option<Want>,
        now: Instant,
    ) -> KrpcBodyOut {
        let (samples, total_live) =
            self.peer_store
                .sample_hashes(now, MAX_SAMPLE_REPLY_HASHES, &mut self.rng);
        let (nodes, nodes6) = self.build_nodes_for_want(&target, want);
        let mut resp = empty_response(origin);
        resp.samples = Some(samples);
        resp.interval =
            Some(u32::try_from(self.bep51_interval_clamp.as_secs()).unwrap_or(u32::MAX));
        resp.num = Some(total_live as u64);
        resp.nodes = nodes;
        resp.nodes6 = nodes6;
        KrpcBodyOut::Response(resp)
    }

    fn record_verified_announce_peer(
        &mut self,
        origin: NodeId,
        sender: CanonicalAddr,
        info_hash: DhtHash,
        port: AnnouncePort,
        now: Instant,
    ) -> KrpcBodyOut {
        let announced_peer = resolve_announced_peer(sender, port);
        if announced_peer.is_routable_peer() {
            self.peer_store.put_peer(info_hash, announced_peer, now);
            if self.incoming_announce_harvesting {
                let event = PassiveEvent::AnnouncePeer {
                    info_hash,
                    peer: announced_peer,
                    vnode: self.vnode,
                };
                if self.passive_tx.try_send(event).is_ok() {
                    self.metrics
                        .passive_announces_emitted
                        .fetch_add(1, Ordering::Relaxed);
                } else {
                    self.metrics
                        .passive_announces_dropped
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        KrpcBodyOut::Response(empty_response(origin))
    }

    fn handle_inbound_response(
        &mut self,
        sender: CanonicalAddr,
        tx_id: TxId,
        external_ip: Option<SocketAddr>,
        resp: KrpcResponse,
        now: Instant,
    ) {
        let Some(entry) = self.pending.remove(&(tx_id, sender)) else {
            return;
        };

        let outcome = self.routing.upsert_responded(resp.id, sender, now);
        if !matches!(outcome, InsertOutcome::Rejected(_)) {
            self.routing_filter_dirty = true;
            self.on_routing_mutated();
        }

        if entry.is_sample_infohashes && resp.samples.is_none() {
            self.routing.record_bep51_outcome(
                &resp.id,
                Bep51Outcome::Unsupported,
                now,
                self.bep51_interval_clamp,
                self.bep51_zero_yield_backoff,
            );
            self.on_routing_mutated();
        }

        if self.bep42_enabled
            && let Some(raw_ext) = external_ip
        {
            let canon_ext = canonicalize_socket_addr(raw_ext);
            if let VoteOutcome::Recorded {
                new_ip: Some(new_ip),
            } = self.voter.record_vote(sender.ip(), canon_ext.ip(), now)
            {
                let mut entropy = [0u8; 17];
                self.rng.fill_bytes(&mut entropy);
                let new_id = generate_bep42_node_id(
                    new_ip,
                    self.bep42_rand,
                    entropy,
                    Some(DEFAULT_CLIENT_SUFFIX),
                );
                self.routing.rekey_origin(new_id);
                self.metrics.bep42_rekeys.fetch_add(1, Ordering::Relaxed);
                self.on_routing_mutated();
                self.publish_routing_filter_snapshot();
            }
        }

        let _ = entry.tx.send(Ok(resp));
    }

    fn handle_inbound_error(
        &mut self,
        sender: CanonicalAddr,
        tx_id: TxId,
        err: KrpcError,
        now: Instant,
    ) {
        let Some(entry) = self.pending.remove(&(tx_id, sender)) else {
            return;
        };

        if entry.is_sample_infohashes
            && err.code == KrpcErrorCode::MethodUnknown
            && let Some(id) = self.routing.id_for_addr(&sender)
        {
            self.routing.record_bep51_outcome(
                &id,
                Bep51Outcome::Unsupported,
                now,
                self.bep51_interval_clamp,
                self.bep51_zero_yield_backoff,
            );
            self.on_routing_mutated();
        }

        let _ = entry.tx.send(Err(RpcError::Remote(err)));
    }

    async fn handle_command(&mut self, cmd: NodeCommand) {
        let now = now_std();
        match cmd {
            NodeCommand::Query { target, query, tx } => {
                self.handle_outbound_query(target, query, tx, now).await;
            }
            NodeCommand::SampleCandidates {
                cooldown,
                limit,
                tx,
            } => {
                let out = self.routing.sample_candidates(now, cooldown, limit);
                let _ = tx.send(out);
            }
            NodeCommand::FindNodeCandidates {
                cooldown,
                limit,
                tx,
            } => {
                let out = self.routing.find_node_candidates(now, cooldown, limit);
                let _ = tx.send(out);
            }
            NodeCommand::StaleNodes {
                stale_after,
                ping_cooldown,
                limit,
                tx,
            } => {
                let out = self
                    .routing
                    .stale_nodes(now, stale_after, ping_cooldown, limit);
                let _ = tx.send(out);
            }
            NodeCommand::RecordBep51Outcome { id, outcome, tx } => {
                let updated = self.routing.record_bep51_outcome(
                    &id,
                    outcome,
                    now,
                    self.bep51_interval_clamp,
                    self.bep51_zero_yield_backoff,
                );
                if updated {
                    self.on_routing_mutated();
                }
                let _ = tx.send(updated);
            }
            NodeCommand::RecordFailureById {
                id,
                max_failures,
                tx,
            } => {
                let existed = self.routing.contains_id(&id);
                let evicted = self.routing.record_failure_by_id(&id, max_failures);
                if existed {
                    self.routing_filter_dirty = true;
                }
                if evicted {
                    self.on_routing_mutated();
                }
                let _ = tx.send(evicted);
            }
            NodeCommand::RecordFailureByAddr {
                addr,
                max_failures,
                tx,
            } => {
                let existed = self.routing.contains_addr(&addr);
                let evicted = self.routing.record_failure_by_addr(&addr, max_failures);
                if existed {
                    self.routing_filter_dirty = true;
                }
                if evicted.is_some() {
                    self.on_routing_mutated();
                }
                let _ = tx.send(evicted);
            }
            NodeCommand::OriginId { tx } => {
                let _ = tx.send(self.routing.origin());
            }
            NodeCommand::RoutingTableLen { tx } => {
                let _ = tx.send(self.routing.len());
            }
            NodeCommand::RoutingSnapshot { id, tx } => {
                let _ = tx.send(self.routing.get(&id));
            }
            NodeCommand::SnapshotNodes { tx } => {
                let _ = tx.send(self.routing.snapshot_all());
            }
            NodeCommand::ClosestNodes { target, limit, tx } => {
                let _ = tx.send(self.routing.closest_nodes(&target, limit));
            }
        }
    }

    async fn handle_outbound_query(
        &mut self,
        target: CanonicalAddr,
        query: OutboundQueryKind,
        tx: oneshot::Sender<Result<KrpcResponse, RpcError>>,
        now: Instant,
    ) {
        if target.family() != self.vnode.family {
            let _ = tx.send(Err(RpcError::AddressFamilyMismatch {
                expected: Some(self.vnode.family),
                actual: target.family(),
            }));
            return;
        }
        if tx.is_closed() {
            return;
        }
        if self.pending.len() >= self.max_pending_queries {
            let _ = tx.send(Err(RpcError::TooManyInFlight));
            return;
        }
        if !self.outbound_ip_limiter.try_acquire(target.ip(), now) {
            let _ = tx.send(Err(RpcError::RateLimited));
            return;
        }

        let tx_id = self.next_unique_tx_id(target);
        let (krpc_query, is_sample_infohashes) = query.into_krpc(self.routing.origin());
        let msg = KrpcMessageOut {
            tx_id,
            external_ip: None,
            body: KrpcBodyOut::Query(krpc_query),
        };
        let encoded = encode_krpc(&msg);
        let deadline = now.checked_add(self.query_timeout).unwrap_or(now);

        self.pending.insert(
            (tx_id, target),
            PendingEntry {
                tx,
                deadline,
                is_sample_infohashes,
            },
        );

        let target_addr = target.to_socket_addr();
        match self.transport.send_to(&encoded, target_addr).await {
            Ok(_) => {
                self.metrics.packets_sent.fetch_add(1, Ordering::Relaxed);
            }
            Err(err) => {
                self.log_udp_error("send_to(query)", Some(target_addr), &err, now);
                if let Some(entry) = self.pending.remove(&(tx_id, target)) {
                    let _ = entry.tx.send(Err(RpcError::SendFailed(err)));
                }
            }
        }
    }

    fn handle_sweep(&mut self) {
        let now = now_std();
        let mut timed_out_addrs = Vec::new();
        let mut closed_keys = Vec::new();

        for (&key, entry) in &self.pending {
            if entry.tx.is_closed() {
                closed_keys.push(key);
            } else if now >= entry.deadline {
                timed_out_addrs.push(key);
            }
        }

        for key in closed_keys {
            self.pending.remove(&key);
        }

        let mut routing_changed = false;
        for key in timed_out_addrs {
            if let Some(entry) = self.pending.remove(&key) {
                self.metrics
                    .outbound_timeouts
                    .fetch_add(1, Ordering::Relaxed);
                let existed = self.routing.contains_addr(&key.1);
                if self
                    .routing
                    .record_failure_by_addr(&key.1, DEFAULT_MAX_CONSECUTIVE_FAILURES)
                    .is_some()
                {
                    routing_changed = true;
                }
                if existed {
                    self.routing_filter_dirty = true;
                }
                let _ = entry.tx.send(Err(RpcError::Timeout));
            }
        }

        if routing_changed {
            self.sync_routing_len_gauge();
            if self.snapshot_state != SnapshotPublishState::Uninitialized {
                self.snapshot_state = SnapshotPublishState::Dirty;
            }
        }
        if self.snapshot_state == SnapshotPublishState::Dirty {
            self.publish_compact_snapshot();
        }
        if self.routing_filter_dirty {
            self.publish_routing_filter_snapshot();
        }
    }

    fn publish_routing_filter_snapshot(&mut self) {
        let _ = self
            .filter_tx
            .send(Arc::new(self.routing.filter_snapshot()));
        self.routing_filter_dirty = false;
    }

    fn family_routing_gauge(&self) -> &AtomicU64 {
        match self.vnode.family {
            IpFamily::V4 => &self.metrics.routing_nodes_v4,
            IpFamily::V6 => &self.metrics.routing_nodes_v6,
        }
    }

    fn sync_routing_len_gauge(&mut self) {
        let current = self.routing.len();
        if current == self.last_reported_routing_len {
            return;
        }
        let gauge = self.family_routing_gauge();
        if current > self.last_reported_routing_len {
            let delta = u64::try_from(current - self.last_reported_routing_len).unwrap_or(u64::MAX);
            gauge.fetch_add(delta, Ordering::Relaxed);
        } else {
            let delta = u64::try_from(self.last_reported_routing_len - current).unwrap_or(u64::MAX);
            gauge.fetch_sub(delta, Ordering::Relaxed);
        }
        self.last_reported_routing_len = current;
    }

    fn on_routing_mutated(&mut self) {
        self.sync_routing_len_gauge();
        if self.snapshot_state == SnapshotPublishState::Uninitialized && !self.routing.is_empty() {
            self.publish_compact_snapshot();
        } else if self.snapshot_state != SnapshotPublishState::Uninitialized {
            self.snapshot_state = SnapshotPublishState::Dirty;
        }
    }

    fn publish_compact_snapshot(&mut self) {
        let snapshots = self
            .routing
            .closest_nodes(&self.routing.origin(), MAX_BEP32_SNAPSHOT_NODES);
        match &self.local_compact_tx {
            LocalCompactTx::V4(tx) => {
                let nodes: Vec<CompactNodeV4> = snapshots
                    .into_iter()
                    .filter_map(|s| CompactNodeV4::new(s.id, s.addr.as_v4()?).ok())
                    .collect();
                let _ = tx.send(Arc::new(nodes));
            }
            LocalCompactTx::V6(tx) => {
                let nodes: Vec<CompactNodeV6> = snapshots
                    .into_iter()
                    .filter_map(|s| CompactNodeV6::new(s.id, s.addr.as_v6()?).ok())
                    .collect();
                let _ = tx.send(Arc::new(nodes));
            }
        }
        self.snapshot_state = if self.routing.is_empty() {
            SnapshotPublishState::Uninitialized
        } else {
            SnapshotPublishState::Clean
        };
    }

    fn build_nodes_for_want(
        &self,
        target: &NodeId,
        want: Option<Want>,
    ) -> (Vec<CompactNodeV4>, Vec<CompactNodeV6>) {
        let (need_v4, need_v6) = match want {
            None => (
                self.vnode.family == IpFamily::V4,
                self.vnode.family == IpFamily::V6,
            ),
            Some(Want::N4) => (true, false),
            Some(Want::N6) => (false, true),
            Some(Want::Both) => (true, true),
        };

        let nodes = if need_v4 {
            if self.vnode.family == IpFamily::V4 {
                self.routing
                    .closest_nodes(target, MAX_BEP32_REPLY_NODES)
                    .into_iter()
                    .filter_map(|s| CompactNodeV4::new(s.id, s.addr.as_v4()?).ok())
                    .collect()
            } else if let Some(rx) = &self.sibling_snapshots.v4 {
                let snap = Arc::clone(&*rx.borrow());
                let mut sorted: Vec<_> = snap
                    .iter()
                    .map(|&n| (target.xor_distance(&n.id()), n))
                    .collect();
                sorted.sort_unstable_by_key(|(dist, n)| (*dist, n.id()));
                sorted.truncate(MAX_BEP32_REPLY_NODES);
                sorted.into_iter().map(|(_, n)| n).collect()
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };

        let nodes6 = if need_v6 {
            if self.vnode.family == IpFamily::V6 {
                self.routing
                    .closest_nodes(target, MAX_BEP32_REPLY_NODES)
                    .into_iter()
                    .filter_map(|s| CompactNodeV6::new(s.id, s.addr.as_v6()?).ok())
                    .collect()
            } else if let Some(rx) = &self.sibling_snapshots.v6 {
                let snap = Arc::clone(&*rx.borrow());
                let mut sorted: Vec<_> = snap
                    .iter()
                    .map(|&n| (target.xor_distance(&n.id()), n))
                    .collect();
                sorted.sort_unstable_by_key(|(dist, n)| (*dist, n.id()));
                sorted.truncate(MAX_BEP32_REPLY_NODES);
                sorted.into_iter().map(|(_, n)| n).collect()
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };

        (nodes, nodes6)
    }

    fn next_unique_tx_id(&mut self, target: CanonicalAddr) -> TxId {
        loop {
            let mut bytes = [0u8; 4];
            self.rng.fill_bytes(&mut bytes);
            let tx_id = TxId::new(&bytes).expect("4 bytes is within 1..=64");
            if !self.pending.contains_key(&(tx_id, target)) {
                return tx_id;
            }
        }
    }

    fn log_udp_error(
        &mut self,
        op: &'static str,
        target: Option<SocketAddr>,
        err: &io::Error,
        now: Instant,
    ) {
        let should_log = self
            .last_io_err_log
            .is_none_or(|prev| now.saturating_duration_since(prev) >= IO_ERR_LOG_COOLDOWN);
        if should_log {
            self.last_io_err_log = Some(now);
            if is_transient_udp_error(err.kind()) {
                debug!(vnode = %self.vnode, op, ?target, %err, "transient UDP I/O error");
            } else {
                warn!(vnode = %self.vnode, op, ?target, %err, "unexpected UDP I/O error");
            }
        }
    }
}

fn now_std() -> Instant {
    tokio::time::Instant::now().into_std()
}

const fn empty_response(id: NodeId) -> KrpcResponse {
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

fn resolve_announced_peer(sender: CanonicalAddr, port: AnnouncePort) -> CanonicalAddr {
    match port {
        AnnouncePort::Implied => sender,
        AnnouncePort::Explicit(explicit_port) => match sender.ip() {
            IpAddr::V4(v4) => CanonicalAddr::from_v4(SocketAddrV4::new(v4, explicit_port.get())),
            IpAddr::V6(v6) => canonicalize_socket_addr(SocketAddr::V6(SocketAddrV6::new(
                v6,
                explicit_port.get(),
                0,
                sender.as_v6().map_or(0, |s| s.scope_id()),
            ))),
        },
    }
}

const fn is_transient_udp_error(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::Interrupted
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
    )
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::num::NonZeroU16;
    use std::sync::atomic::AtomicBool;

    use bt_config::PositiveF64;
    use bt_protocol::bep42::verify_bep42_node_id;
    use bt_protocol::krpc::KrpcMessageIn;

    use super::*;
    use crate::routing::Bep51Support;

    type InboundPacket = io::Result<(Vec<u8>, SocketAddr)>;

    struct FakeUdpTransport {
        family: IpFamily,
        local_addr: CanonicalAddr,
        inbound_rx: tokio::sync::Mutex<mpsc::Receiver<InboundPacket>>,
        outbound_tx: mpsc::Sender<(Vec<u8>, SocketAddr)>,
        fail_next_send: Arc<AtomicBool>,
    }

    struct FakeWire {
        inbound_tx: mpsc::Sender<InboundPacket>,
        outbound_rx: mpsc::Receiver<(Vec<u8>, SocketAddr)>,
        fail_next_send: Arc<AtomicBool>,
    }

    impl FakeWire {
        fn inject_packet(&self, bytes: Vec<u8>, from: CanonicalAddr) {
            self.inbound_rx_push(Ok((bytes, from.to_socket_addr())));
        }

        fn inject_krpc(&self, msg: &KrpcMessageOut, from: CanonicalAddr) {
            self.inject_packet(encode_krpc(msg), from);
        }

        fn inject_recv_error(&self, kind: io::ErrorKind) {
            self.inbound_rx_push(Err(io::Error::new(kind, "simulated recv error")));
        }

        fn inbound_rx_push(&self, item: io::Result<(Vec<u8>, SocketAddr)>) {
            self.inbound_tx
                .try_send(item)
                .expect("fake inbound channel has capacity");
        }

        async fn next_sent(&mut self) -> (KrpcMessageIn, CanonicalAddr) {
            let (bytes, target) =
                tokio::time::timeout(Duration::from_secs(2), self.outbound_rx.recv())
                    .await
                    .expect("timed out waiting for sent packet")
                    .expect("outbound channel open");
            let decoded = decode_krpc(&bytes).expect("node always emits valid KRPC");
            (decoded, canonicalize_socket_addr(target))
        }

        fn try_recv_sent(&mut self) -> Option<(Vec<u8>, SocketAddr)> {
            self.outbound_rx.try_recv().ok()
        }
    }

    fn make_fake_transport(
        family: IpFamily,
        local_addr: CanonicalAddr,
    ) -> (FakeUdpTransport, FakeWire) {
        let (inbound_tx, inbound_rx) = mpsc::channel(256);
        let (outbound_tx, outbound_rx) = mpsc::channel(256);
        let fail_next_send = Arc::new(AtomicBool::new(false));
        let transport = FakeUdpTransport {
            family,
            local_addr,
            inbound_rx: tokio::sync::Mutex::new(inbound_rx),
            outbound_tx,
            fail_next_send: Arc::clone(&fail_next_send),
        };
        let wire = FakeWire {
            inbound_tx,
            outbound_rx,
            fail_next_send,
        };
        (transport, wire)
    }

    impl UdpTransport for FakeUdpTransport {
        fn family(&self) -> IpFamily {
            self.family
        }

        fn local_addr(&self) -> CanonicalAddr {
            self.local_addr
        }

        fn send_to(
            &self,
            buf: &[u8],
            target: SocketAddr,
        ) -> impl Future<Output = io::Result<usize>> + Send {
            let res = if self.fail_next_send.swap(false, Ordering::SeqCst) {
                Err(io::Error::new(
                    io::ErrorKind::HostUnreachable,
                    "simulated send_to error",
                ))
            } else {
                let _ = self.outbound_tx.try_send((buf.to_vec(), target));
                Ok(buf.len())
            };
            std::future::ready(res)
        }

        async fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
            let mut rx = self.inbound_rx.lock().await;
            let Some(item) = rx.recv().await else {
                return std::future::pending().await;
            };
            match item {
                Ok((data, addr)) => {
                    let n = data.len().min(buf.len());
                    buf[..n].copy_from_slice(&data[..n]);
                    Ok((n, addr))
                }
                Err(err) => Err(err),
            }
        }
    }

    fn rate_limit(rps: f64, burst: u32) -> RateLimit {
        RateLimit::new(
            PositiveF64::new(rps, "test.rps").expect("valid"),
            std::num::NonZeroU32::new(burst).expect("non-zero"),
        )
    }

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("non-zero")
    }

    fn v4(octet: u8, port: u16) -> CanonicalAddr {
        CanonicalAddr::from_v4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, octet), port))
    }

    fn v6(last: u16, port: u16) -> CanonicalAddr {
        canonicalize_socket_addr(SocketAddr::V6(SocketAddrV6::new(
            Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, last),
            port,
            0,
            0,
        )))
    }

    fn test_config(vnode: VirtualNodeId) -> DhtNodeConfig {
        DhtNodeConfig {
            vnode,
            bep42_enabled: true,
            bep42_rand: 0,
            incoming_announce_harvesting: true,
            k_bucket_size: nz(8),
            max_nodes: nz(64),
            query_timeout: Duration::from_secs(2),
            outbound_per_ip_limit: rate_limit(100.0, 50),
            inbound_global_limit: rate_limit(100.0, 50),
            inbound_per_ip_limit: rate_limit(50.0, 20),
            bep51_interval_clamp: Duration::from_secs(30),
            bep51_zero_yield_backoff: Duration::from_secs(120),
            max_pending_queries: nz(MAX_PENDING_QUERIES),
        }
    }

    struct TestNode {
        handle: DhtNodeHandle,
        wire: FakeWire,
        passive_rx: mpsc::Receiver<PassiveEvent>,
        shutdown_tx: watch::Sender<bool>,
        task: JoinHandle<()>,
    }

    impl TestNode {
        async fn shutdown(self) {
            let _ = self.shutdown_tx.send(true);
            let _ = self.task.await;
        }
    }

    fn spawn_test_node_with_get_peers(
        cfg: DhtNodeConfig,
        local_addr: CanonicalAddr,
        passive_cap: usize,
        get_peers_cap: usize,
        siblings: SiblingSnapshots,
    ) -> (TestNode, mpsc::Receiver<PassiveGetPeers>, SiblingSnapshots) {
        let (transport, wire) = make_fake_transport(cfg.vnode.family, local_addr);
        let (passive_tx, passive_rx) = mpsc::channel(passive_cap);
        let (get_peers_tx, get_peers_rx) = mpsc::channel(get_peers_cap);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let metrics = Arc::new(DhtMetrics::default());
        let (local_tx, own_rx) = LocalCompactTx::channel_for(cfg.vnode.family);
        let (handle, task) = DhtNode::spawn_with_passive_senders(
            transport,
            cfg,
            PassiveSenders {
                announces: passive_tx,
                get_peers: Some(get_peers_tx),
            },
            shutdown_rx,
            metrics,
            local_tx,
            siblings,
        );
        (
            TestNode {
                handle,
                wire,
                passive_rx,
                shutdown_tx,
                task,
            },
            get_peers_rx,
            own_rx,
        )
    }

    fn spawn_test_node(
        cfg: DhtNodeConfig,
        local_addr: CanonicalAddr,
        passive_cap: usize,
        siblings: SiblingSnapshots,
    ) -> (TestNode, SiblingSnapshots) {
        let (transport, wire) = make_fake_transport(cfg.vnode.family, local_addr);
        let (passive_tx, passive_rx) = mpsc::channel(passive_cap);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let metrics = Arc::new(DhtMetrics::default());
        let (local_tx, own_rx) = LocalCompactTx::channel_for(cfg.vnode.family);
        let (handle, task) = DhtNode::spawn(
            transport,
            cfg,
            passive_tx,
            shutdown_rx,
            metrics,
            local_tx,
            siblings,
        );
        (
            TestNode {
                handle,
                wire,
                passive_rx,
                shutdown_tx,
                task,
            },
            own_rx,
        )
    }

    async fn fetch_announce_token(
        node: &mut TestNode,
        peer: CanonicalAddr,
        peer_id: NodeId,
        info_hash: DhtHash,
        tx_tag: &[u8],
    ) -> Vec<u8> {
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(tx_tag).expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::GetPeers {
                    id: peer_id,
                    info_hash,
                    want: None,
                }),
            },
            peer,
        );
        let (gp_reply, _) = node.wire.next_sent().await;
        match gp_reply.body {
            KrpcBodyIn::Response(r) => r.token.expect("token present"),
            other => panic!("expected get_peers response, got {other:?}"),
        }
    }

    async fn seed_peer(node: &mut TestNode, peer: CanonicalAddr, peer_id: NodeId) {
        let handle = node.handle.clone();
        let ping_task = tokio::spawn(async move { handle.ping(peer).await });
        let (ping_req, _) = node.wire.next_sent().await;
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: ping_req.tx_id,
                external_ip: None,
                body: KrpcBodyOut::Response(empty_response(peer_id)),
            },
            peer,
        );
        ping_task.await.expect("join").expect("ping ok");
    }

    #[tokio::test(start_paused = true)]
    async fn ping_spoof_rejection_and_duplicate_ignore() {
        let (mut node, _) = spawn_test_node(
            test_config(VirtualNodeId::new(IpFamily::V4, 0)),
            v4(1, 6881),
            16,
            SiblingSnapshots::default(),
        );

        let peer = v4(10, 6881);
        let spoof = v4(11, 6881);
        let peer_id = NodeId::new([0xaa; 20]);

        let handle = node.handle.clone();
        let rpc_fut = tokio::spawn(async move { handle.ping(peer).await });
        let (sent_msg, target) = node.wire.next_sent().await;
        assert_eq!(target, peer);
        assert!(matches!(
            sent_msg.body,
            KrpcBodyIn::Query(KrpcQueryIn::Known(KrpcQueryOut::Ping { .. }))
        ));

        // Spoofed source IP with matching tx_id MUST be silently dropped.
        let spoof_resp = KrpcMessageOut {
            tx_id: sent_msg.tx_id,
            external_ip: None,
            body: KrpcBodyOut::Response(empty_response(NodeId::new([0xff; 20]))),
        };
        node.wire.inject_krpc(&spoof_resp, spoof);
        tokio::task::yield_now().await;
        assert!(!rpc_fut.is_finished());
        assert_eq!(node.handle.routing_table_len().await.expect("len"), 0);

        // Real response succeeds and inserts `peer_id`.
        let real_resp = KrpcMessageOut {
            tx_id: sent_msg.tx_id,
            external_ip: None,
            body: KrpcBodyOut::Response(empty_response(peer_id)),
        };
        node.wire.inject_krpc(&real_resp, peer);
        let got = rpc_fut.await.expect("join").expect("ping ok");
        assert_eq!(got.id, peer_id);
        assert_eq!(node.handle.routing_table_len().await.expect("len"), 1);

        // Duplicate response with same (tx_id, peer) is ignored cleanly without error or leak.
        node.wire.inject_krpc(&real_resp, peer);
        tokio::task::yield_now().await;
        assert_eq!(node.handle.routing_table_len().await.expect("len"), 1);

        node.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn find_node_get_peers_and_sample_infohashes_round_trips() {
        let (mut node, _) = spawn_test_node(
            test_config(VirtualNodeId::new(IpFamily::V4, 0)),
            v4(1, 6881),
            16,
            SiblingSnapshots::default(),
        );
        let peer = v4(10, 6881);
        let peer_id = NodeId::new([0xaa; 20]);
        let sought = NodeId::new([0x22; 20]);
        let info_hash = DhtHash::new([0x44; 20]);

        let h_fn = node.handle.clone();
        let fn_task =
            tokio::spawn(async move { h_fn.find_node(peer, sought, Some(Want::N4)).await });
        let (fn_req, _) = node.wire.next_sent().await;
        let mut fn_resp = empty_response(peer_id);
        fn_resp.nodes = vec![
            CompactNodeV4::new(
                NodeId::new([0x33; 20]),
                SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 33), 6881),
            )
            .expect("valid"),
        ];
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: fn_req.tx_id,
                external_ip: None,
                body: KrpcBodyOut::Response(fn_resp.clone()),
            },
            peer,
        );
        assert_eq!(fn_task.await.expect("join").expect("find_node ok"), fn_resp);

        let h_gp = node.handle.clone();
        let gp_task =
            tokio::spawn(async move { h_gp.get_peers(peer, info_hash, Some(Want::Both)).await });
        let (gp_req, _) = node.wire.next_sent().await;
        let mut gp_resp = empty_response(peer_id);
        gp_resp.token = Some(b"tok12345".to_vec());
        gp_resp.values = vec![SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::new(198, 51, 100, 44),
            51413,
        ))];
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: gp_req.tx_id,
                external_ip: None,
                body: KrpcBodyOut::Response(gp_resp.clone()),
            },
            peer,
        );
        assert_eq!(gp_task.await.expect("join").expect("get_peers ok"), gp_resp);

        let h_si = node.handle.clone();
        let si_task = tokio::spawn(async move { h_si.sample_infohashes(peer, sought, None).await });
        let (si_req, _) = node.wire.next_sent().await;
        let mut si_resp = empty_response(peer_id);
        si_resp.samples = Some(vec![info_hash]);
        si_resp.interval = Some(60);
        si_resp.num = Some(1);
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: si_req.tx_id,
                external_ip: None,
                body: KrpcBodyOut::Response(si_resp.clone()),
            },
            peer,
        );
        assert_eq!(
            si_task.await.expect("join").expect("sample_infohashes ok"),
            si_resp
        );

        node.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn send_failure_rollback_dropped_rx_cleanup_in_flight_cap_and_recv_error_recovery() {
        let mut cfg = test_config(VirtualNodeId::new(IpFamily::V4, 0));
        cfg.max_pending_queries = nz(2);
        let (mut node, _) = spawn_test_node(cfg, v4(1, 6881), 8, SiblingSnapshots::default());

        // 1. send_to error rolls back pending slot immediately.
        node.wire.fail_next_send.store(true, Ordering::SeqCst);
        let err = node
            .handle
            .ping(v4(20, 6881))
            .await
            .expect_err("send failure must surface");
        assert!(matches!(err, RpcError::SendFailed(_)));
        assert_eq!(node.handle.metrics().packets_sent, 0);

        // 2. TooManyInFlight cap at 2, and dropped receiver cleaned up during 250ms sweep.
        let h1 = node.handle.clone();
        let f1 = tokio::spawn(async move { h1.ping(v4(21, 6881)).await });
        let _ = node.wire.next_sent().await;

        let h2 = node.handle.clone();
        let f2 = tokio::spawn(async move { h2.ping(v4(22, 6881)).await });
        let _ = node.wire.next_sent().await;

        // 3rd concurrent query exceeds cap=2.
        let err_cap = node
            .handle
            .ping(v4(23, 6881))
            .await
            .expect_err("cap exceeded");
        assert!(matches!(err_cap, RpcError::TooManyInFlight));

        // Abort f1 so its oneshot receiver is dropped, then advance 250ms to trigger sweep.
        f1.abort();
        let _ = f1.await;
        tokio::time::advance(SWEEP_INTERVAL).await;
        tokio::task::yield_now().await;

        // Slot freed by dropped-receiver sweep (without incrementing outbound_timeouts).
        assert_eq!(node.handle.metrics().outbound_timeouts, 0);
        let h3 = node.handle.clone();
        let f3 = tokio::spawn(async move { h3.ping(v4(24, 6881)).await });
        let (msg3, _) = node.wire.next_sent().await;

        // 3. Transient recv_from error is recovered without crashing the actor, and f3 still completes.
        node.wire.inject_recv_error(io::ErrorKind::ConnectionReset);
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: msg3.tx_id,
                external_ip: None,
                body: KrpcBodyOut::Response(empty_response(NodeId::new([0x77; 20]))),
            },
            v4(24, 6881),
        );
        assert!(f3.await.expect("join").is_ok());

        // Let f2 expire after query_timeout (2s) driven purely by tokio::time::advance().
        tokio::time::advance(Duration::from_secs(2) + SWEEP_INTERVAL).await;
        assert!(matches!(f2.await.expect("join"), Err(RpcError::Timeout)));
        assert_eq!(node.handle.metrics().outbound_timeouts, 1);

        node.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn krpc_204_marks_bep51_unsupported_without_dropping_node() {
        let (mut node, _) = spawn_test_node(
            test_config(VirtualNodeId::new(IpFamily::V4, 0)),
            v4(1, 6881),
            8,
            SiblingSnapshots::default(),
        );
        let peer = v4(30, 6881);
        let peer_id = NodeId::new([0x51; 20]);

        // Populate routing table via ping first.
        let h = node.handle.clone();
        let ping_task = tokio::spawn(async move { h.ping(peer).await });
        let (ping_req, _) = node.wire.next_sent().await;
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: ping_req.tx_id,
                external_ip: None,
                body: KrpcBodyOut::Response(empty_response(peer_id)),
            },
            peer,
        );
        ping_task.await.expect("join").expect("ping ok");

        // Now send sample_infohashes and receive KRPC 204 Method Unknown.
        let h = node.handle.clone();
        let si_task =
            tokio::spawn(async move { h.sample_infohashes(peer, NodeId::ZERO, None).await });
        let (si_req, _) = node.wire.next_sent().await;
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: si_req.tx_id,
                external_ip: None,
                body: KrpcBodyOut::Error(KrpcError {
                    code: KrpcErrorCode::MethodUnknown,
                    message: "sample_infohashes not supported".to_owned(),
                }),
            },
            peer,
        );
        let err = si_task
            .await
            .expect("join")
            .expect_err("204 is Remote error");
        assert!(matches!(
            err,
            RpcError::Remote(KrpcError {
                code: KrpcErrorCode::MethodUnknown,
                ..
            })
        ));

        let snap = node
            .handle
            .routing_snapshot(peer_id)
            .await
            .expect("query")
            .expect("node MUST remain in routing table");
        assert_eq!(snap.bep51_support, Bep51Support::Unsupported);

        node.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn anti_poisoning_and_strict_bep32_want() {
        let (v6_tx, v6_rx) = watch::channel(Arc::new(vec![
            CompactNodeV6::new(
                NodeId::new([0x66; 20]),
                SocketAddrV6::new(
                    "2001:db8::66".parse::<Ipv6Addr>().expect("valid"),
                    6882,
                    0,
                    0,
                ),
            )
            .expect("valid v6 node"),
        ]));
        let _keep_v6_tx = v6_tx;

        let (mut node, _) = spawn_test_node(
            test_config(VirtualNodeId::new(IpFamily::V4, 0)),
            v4(1, 6881),
            16,
            SiblingSnapshots {
                v4: None,
                v6: Some(v6_rx),
            },
        );

        seed_peer(&mut node, v4(40, 6881), NodeId::new([0x40; 20])).await;
        assert_eq!(node.handle.routing_table_len().await.expect("len"), 1);

        // Inbound unsolicited ping & find_node MUST NEVER insert into RoutingTable.
        let attacker = v4(99, 6881);
        let attacker_id = NodeId::new([0x99; 20]);
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"p1").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::Ping { id: attacker_id }),
            },
            attacker,
        );
        let (ping_reply, to_attacker) = node.wire.next_sent().await;
        assert_eq!(to_attacker, attacker);
        assert_eq!(ping_reply.external_ip, Some(attacker.to_socket_addr()));
        assert_eq!(node.handle.routing_table_len().await.expect("len"), 1);

        for (idx, (want, exp_v4, exp_v6)) in [
            (None, 1usize, 0usize),
            (Some(Want::N4), 1, 0),
            (Some(Want::N6), 0, 1),
            (Some(Want::Both), 1, 1),
        ]
        .into_iter()
        .enumerate()
        {
            let tag = u8::try_from(idx).expect("idx < 4");
            node.wire.inject_krpc(
                &KrpcMessageOut {
                    tx_id: TxId::new(&[b'w', tag]).expect("tx"),
                    external_ip: None,
                    body: KrpcBodyOut::Query(KrpcQueryOut::FindNode {
                        id: attacker_id,
                        target: NodeId::ZERO,
                        want,
                    }),
                },
                attacker,
            );
            let (reply, _) = node.wire.next_sent().await;
            let KrpcBodyIn::Response(resp) = reply.body else {
                panic!("expected response");
            };
            assert_eq!(resp.nodes.len(), exp_v4, "want={want:?}");
            assert_eq!(resp.nodes6.len(), exp_v6, "want={want:?}");
        }
        assert_eq!(node.handle.routing_table_len().await.expect("len"), 1);
        node.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn announce_peer_token_validation_ports_and_rotation_expiry() {
        let (mut node, _) = spawn_test_node(
            test_config(VirtualNodeId::new(IpFamily::V4, 0)),
            v4(1, 6881),
            16,
            SiblingSnapshots::default(),
        );
        let peer = v4(99, 6881);
        let peer_id = NodeId::new([0x99; 20]);
        let info_hash = DhtHash::new([0x88; 20]);

        // Invalid token returns KRPC 203 and emits zero passive events.
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"a0").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                    id: peer_id,
                    info_hash,
                    port: AnnouncePort::Implied,
                    token: b"badtoken".to_vec(),
                }),
            },
            peer,
        );
        let (bad_reply, _) = node.wire.next_sent().await;
        assert!(matches!(
            bad_reply.body,
            KrpcBodyIn::Error(KrpcError {
                code: KrpcErrorCode::Protocol,
                ..
            })
        ));
        assert!(node.passive_rx.try_recv().is_err());

        // Obtain valid token via get_peers, then announce with Implied and Explicit ports.
        let token = fetch_announce_token(&mut node, peer, peer_id, info_hash, b"gp").await;

        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"a1").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                    id: peer_id,
                    info_hash,
                    port: AnnouncePort::Implied,
                    token: token.clone(),
                }),
            },
            peer,
        );
        let _ = node.wire.next_sent().await;
        assert_eq!(
            node.passive_rx.try_recv().expect("passive event"),
            PassiveEvent::AnnouncePeer {
                info_hash,
                peer,
                vnode: VirtualNodeId::new(IpFamily::V4, 0),
            }
        );

        let explicit_port = NonZeroU16::new(51413).expect("non-zero");
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"a2").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                    id: peer_id,
                    info_hash,
                    port: AnnouncePort::Explicit(explicit_port),
                    token: token.clone(),
                }),
            },
            peer,
        );
        let _ = node.wire.next_sent().await;
        assert_eq!(
            node.passive_rx.try_recv().expect("explicit passive event"),
            PassiveEvent::AnnouncePeer {
                info_hash,
                peer: v4(99, 51413),
                vnode: VirtualNodeId::new(IpFamily::V4, 0),
            }
        );

        // Advance Tokio paused clock by 10 minutes (>= 2 * 5m rotation interval): token expires.
        tokio::time::advance(Duration::from_mins(10)).await;
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"a3").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                    id: peer_id,
                    info_hash,
                    port: AnnouncePort::Implied,
                    token,
                }),
            },
            peer,
        );
        let (expired_reply, _) = node.wire.next_sent().await;
        assert!(matches!(
            expired_reply.body,
            KrpcBodyIn::Error(KrpcError {
                code: KrpcErrorCode::Protocol,
                ..
            })
        ));

        node.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn disable_bep42_and_disable_incoming_announce_harvesting_toggles() {
        let mut cfg_no_bep42 = test_config(VirtualNodeId::new(IpFamily::V4, 0));
        cfg_no_bep42.bep42_enabled = false;
        cfg_no_bep42.incoming_announce_harvesting = false;
        let (mut node, _) =
            spawn_test_node(cfg_no_bep42, v4(1, 6881), 8, SiblingSnapshots::default());

        let initial_origin = node.handle.origin_id().await.expect("origin");
        let claimed_ext: SocketAddr = "203.0.113.50:6881".parse().expect("valid");
        for pfx in 1..=3u8 {
            let voter =
                CanonicalAddr::from_v4(SocketAddrV4::new(Ipv4Addr::new(pfx, 1, 1, 1), 6881));
            let h = node.handle.clone();
            let t = tokio::spawn(async move { h.ping(voter).await });
            let (req, _) = node.wire.next_sent().await;
            node.wire.inject_krpc(
                &KrpcMessageOut {
                    tx_id: req.tx_id,
                    external_ip: Some(claimed_ext),
                    body: KrpcBodyOut::Response(empty_response(NodeId::new([pfx; 20]))),
                },
                voter,
            );
            t.await.expect("join").expect("ping ok");
        }
        assert_eq!(
            node.handle.origin_id().await.expect("origin"),
            initial_origin
        );
        assert_eq!(node.handle.metrics().bep42_rekeys, 0);

        let peer = v4(55, 6881);
        let peer_id = NodeId::new([0x55; 20]);
        let info_hash = DhtHash::new([0x77; 20]);
        let token = fetch_announce_token(&mut node, peer, peer_id, info_hash, b"g1").await;
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"an").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                    id: peer_id,
                    info_hash,
                    port: AnnouncePort::Implied,
                    token,
                }),
            },
            peer,
        );
        let (an_reply, _) = node.wire.next_sent().await;
        assert!(matches!(an_reply.body, KrpcBodyIn::Response(_)));
        assert!(node.passive_rx.try_recv().is_err());
        assert_eq!(node.handle.metrics().passive_announces_emitted, 0);

        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"g2").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::GetPeers {
                    id: peer_id,
                    info_hash,
                    want: None,
                }),
            },
            peer,
        );
        let (second_gp_reply, _) = node.wire.next_sent().await;
        let KrpcBodyIn::Response(r2) = second_gp_reply.body else {
            panic!("expected response");
        };
        assert_eq!(r2.values, vec![peer.to_socket_addr()]);
        node.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn enabled_bep42_rekeys_origin_on_three_prefix_consensus() {
        let mut cfg_bep42 = test_config(VirtualNodeId::new(IpFamily::V4, 2));
        cfg_bep42.bep42_rand = 5;
        let (mut node_bep42, _) =
            spawn_test_node(cfg_bep42, v4(2, 6882), 8, SiblingSnapshots::default());
        let claimed_ext: SocketAddr = "203.0.113.50:6881".parse().expect("valid");
        for pfx in 1..=3u8 {
            let voter =
                CanonicalAddr::from_v4(SocketAddrV4::new(Ipv4Addr::new(pfx, 2, 2, 2), 6881));
            let h = node_bep42.handle.clone();
            let t = tokio::spawn(async move { h.ping(voter).await });
            let (req, _) = node_bep42.wire.next_sent().await;
            node_bep42.wire.inject_krpc(
                &KrpcMessageOut {
                    tx_id: req.tx_id,
                    external_ip: Some(claimed_ext),
                    body: KrpcBodyOut::Response(empty_response(NodeId::new([pfx; 20]))),
                },
                voter,
            );
            t.await.expect("join").expect("ping ok");
        }
        let rekeyed = node_bep42.handle.origin_id().await.expect("origin");
        assert!(verify_bep42_node_id(claimed_ext.ip(), &rekeyed));
        assert_eq!(rekeyed.as_bytes()[19], 5);
        assert_eq!(node_bep42.handle.metrics().bep42_rekeys, 1);
        node_bep42.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn silent_drop_on_rate_limit_flood_refill_and_full_passive_channel_backpressure() {
        let mut cfg = test_config(VirtualNodeId::new(IpFamily::V4, 0));
        cfg.inbound_global_limit = rate_limit(2.0, 2);
        cfg.inbound_per_ip_limit = rate_limit(100.0, 100);
        // Passive channel capacity = 1 so the 2nd valid announce_peer exercises full-channel drop.
        let (mut node, _) = spawn_test_node(cfg, v4(1, 6881), 1, SiblingSnapshots::default());

        let peer = v4(60, 6881);
        let peer_id = NodeId::new([0x60; 20]);
        let info_hash = DhtHash::new([0x61; 20]);

        // Send 5 rapid pings: global burst=2 answers 2, silently drops 3 (0 amplification packets).
        for i in 0..5u8 {
            node.wire.inject_krpc(
                &KrpcMessageOut {
                    tx_id: TxId::new(&[b'r', i]).expect("tx"),
                    external_ip: None,
                    body: KrpcBodyOut::Query(KrpcQueryOut::Ping { id: peer_id }),
                },
                peer,
            );
        }
        let _ = node.wire.next_sent().await;
        let _ = node.wire.next_sent().await;
        tokio::task::yield_now().await;
        assert!(
            node.wire.try_recv_sent().is_none(),
            "rate-limited pings must emit 0 packets"
        );
        assert_eq!(node.handle.metrics().rate_limited_dropped, 3);

        // Advance clock by 1s to refill 2 tokens, get_peers token, and send 2 valid announces
        // against passive_cap = 1: both reply OK without stalling UDP loop; 2nd increments dropped counter.
        tokio::time::advance(Duration::from_secs(1)).await;
        let token = fetch_announce_token(&mut node, peer, peer_id, info_hash, b"tk").await;

        tokio::time::advance(Duration::from_secs(1)).await;
        for i in 0..2u8 {
            node.wire.inject_krpc(
                &KrpcMessageOut {
                    tx_id: TxId::new(&[b'a', i]).expect("tx"),
                    external_ip: None,
                    body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                        id: peer_id,
                        info_hash,
                        port: AnnouncePort::Explicit(
                            NonZeroU16::new(6000 + u16::from(i)).expect("nz"),
                        ),
                        token: token.clone(),
                    }),
                },
                peer,
            );
        }
        let _ = node.wire.next_sent().await;
        let _ = node.wire.next_sent().await;
        let snap = node.handle.metrics();
        assert_eq!(snap.passive_announces_emitted, 1);
        assert_eq!(snap.passive_announces_dropped, 1);

        // Also test malformed packet drops increment malformed_dropped silently.
        node.wire.inject_packet(b"not-valid-bencode".to_vec(), peer);
        tokio::task::yield_now().await;
        assert!(node.wire.try_recv_sent().is_none());
        assert_eq!(node.handle.metrics().malformed_dropped, 1);

        // Also test wrong-family outbound query fails fast.
        let mismatch = node
            .handle
            .ping(v6(1, 6881))
            .await
            .expect_err("v6 target on v4 node must fail");
        assert!(matches!(
            mismatch,
            RpcError::AddressFamilyMismatch {
                expected: Some(IpFamily::V4),
                actual: IpFamily::V6,
            }
        ));

        node.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn flooding_single_ip_does_not_starve_honest_peers_global_bucket() {
        let mut cfg = test_config(VirtualNodeId::new(IpFamily::V4, 0));
        cfg.inbound_per_ip_limit = rate_limit(1.0, 1);
        cfg.inbound_global_limit = rate_limit(1.0, 2);
        let (mut node, _) = spawn_test_node(cfg, v4(1, 6881), 8, SiblingSnapshots::default());

        let flooder = v4(70, 6881);
        let honest = v4(71, 6881);
        let peer_id = NodeId::new([0x70; 20]);

        // Flooder sends 10 queries: per-IP cap (1) rejects 9 BEFORE touching global bucket (2),
        // leaving 1 global token intact for honest peers.
        for i in 0..10u8 {
            node.wire.inject_krpc(
                &KrpcMessageOut {
                    tx_id: TxId::new(&[b'f', i]).expect("tx"),
                    external_ip: None,
                    body: KrpcBodyOut::Query(KrpcQueryOut::Ping { id: peer_id }),
                },
                flooder,
            );
        }
        let (_, flood_target) = node.wire.next_sent().await;
        assert_eq!(flood_target, flooder);

        // Honest peer sends a ping right away and MUST still be answered.
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"ok").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::Ping { id: peer_id }),
            },
            honest,
        );
        let (honest_reply, honest_target) = node.wire.next_sent().await;
        assert_eq!(honest_target, honest);
        assert_eq!(honest_reply.tx_id, TxId::new(b"ok").expect("tx"));
        assert_eq!(node.handle.metrics().rate_limited_dropped, 9);

        node.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn inbound_get_peers_strict_bep32_want_with_stored_peers() {
        let (v6_tx, v6_rx) = watch::channel(Arc::new(vec![
            CompactNodeV6::new(
                NodeId::new([0x66; 20]),
                SocketAddrV6::new(
                    "2001:db8::66".parse::<Ipv6Addr>().expect("valid"),
                    6882,
                    0,
                    0,
                ),
            )
            .expect("valid v6"),
        ]));
        let _keep_v6_tx = v6_tx;

        let (mut node, _) = spawn_test_node(
            test_config(VirtualNodeId::new(IpFamily::V4, 0)),
            v4(1, 6881),
            8,
            SiblingSnapshots {
                v4: None,
                v6: Some(v6_rx),
            },
        );

        let peer = v4(80, 6881);
        let peer_id = NodeId::new([0x80; 20]);
        let info_hash = DhtHash::new([0x81; 20]);
        seed_peer(&mut node, peer, peer_id).await;

        let token = fetch_announce_token(&mut node, peer, peer_id, info_hash, b"tk").await;
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"an").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                    id: peer_id,
                    info_hash,
                    port: AnnouncePort::Implied,
                    token,
                }),
            },
            peer,
        );
        let _ = node.wire.next_sent().await;

        // Want::N6 on IPv4 node with stored IPv4 peers: omit `values` and `nodes`, return `nodes6`.
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"n6").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::GetPeers {
                    id: peer_id,
                    info_hash,
                    want: Some(Want::N6),
                }),
            },
            peer,
        );
        let (n6_reply, _) = node.wire.next_sent().await;
        let KrpcBodyIn::Response(n6_resp) = n6_reply.body else {
            panic!("expected response");
        };
        assert_eq!(n6_resp.values, []);
        assert_eq!(n6_resp.nodes, []);
        assert_eq!(n6_resp.nodes6.len(), 1);

        // Want::Both with stored IPv4 peers: return `values` AND sibling `nodes6` (omit `nodes`).
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"bo").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::GetPeers {
                    id: peer_id,
                    info_hash,
                    want: Some(Want::Both),
                }),
            },
            peer,
        );
        let (both_reply, _) = node.wire.next_sent().await;
        let KrpcBodyIn::Response(both_resp) = both_reply.body else {
            panic!("expected response");
        };
        assert_eq!(both_resp.values, vec![peer.to_socket_addr()]);
        assert_eq!(both_resp.nodes, []);
        assert_eq!(both_resp.nodes6.len(), 1);

        node.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn inbound_sample_infohashes_unknown_method_and_shutdown_behavior() {
        let (mut node, _) = spawn_test_node(
            test_config(VirtualNodeId::new(IpFamily::V4, 0)),
            v4(1, 6881),
            8,
            SiblingSnapshots::default(),
        );
        let peer = v4(90, 6881);
        let peer_id = NodeId::new([0x90; 20]);
        let info_hash = DhtHash::new([0x91; 20]);
        seed_peer(&mut node, peer, peer_id).await;

        let token = fetch_announce_token(&mut node, peer, peer_id, info_hash, b"tk").await;
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"an").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                    id: peer_id,
                    info_hash,
                    port: AnnouncePort::Implied,
                    token,
                }),
            },
            peer,
        );
        let _ = node.wire.next_sent().await;

        // Inbound sample_infohashes returns samples, num, interval, and BEP 32 nodes.
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"si").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::SampleInfohashes {
                    id: peer_id,
                    target: NodeId::ZERO,
                    want: Some(Want::N4),
                }),
            },
            peer,
        );
        let (si_reply, _) = node.wire.next_sent().await;
        let KrpcBodyIn::Response(si_resp) = si_reply.body else {
            panic!("expected response");
        };
        assert_eq!(si_resp.samples, Some(vec![info_hash]));
        assert_eq!(si_resp.num, Some(1));
        assert_eq!(si_resp.interval, Some(30));
        assert_eq!(si_resp.nodes.len(), 1);
        assert_eq!(si_resp.nodes6, []);

        // Unknown KRPC query returns 204 MethodUnknown with advisory external_ip.
        node.wire.inject_packet(
            b"d1:ad2:id20:12345678901234567890e1:q10:custom_rpc1:t2:uk1:y1:qe".to_vec(),
            peer,
        );
        let (unk_reply, _) = node.wire.next_sent().await;
        assert_eq!(unk_reply.external_ip, Some(peer.to_socket_addr()));
        assert!(matches!(
            unk_reply.body,
            KrpcBodyIn::Error(KrpcError {
                code: KrpcErrorCode::MethodUnknown,
                ..
            })
        ));

        // In-flight RPC resolves to Err(RpcError::Shutdown) on shutdown, and post-shutdown calls too.
        let handle = node.handle.clone();
        let in_flight = tokio::spawn(async move { handle.ping(v4(95, 6881)).await });
        let _ = node.wire.next_sent().await;
        let handle_after = node.handle.clone();
        node.shutdown().await;
        assert!(matches!(
            in_flight.await.expect("join"),
            Err(RpcError::Shutdown)
        ));
        assert!(matches!(
            handle_after.ping(v4(96, 6881)).await,
            Err(RpcError::Shutdown)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn outbound_cap_preserves_ip_tokens_and_samples_none_marks_unsupported() {
        let mut cfg = test_config(VirtualNodeId::new(IpFamily::V4, 0));
        cfg.max_pending_queries = nz(1);
        cfg.outbound_per_ip_limit = rate_limit(1.0, 1);
        let (mut node, _) = spawn_test_node(cfg, v4(1, 6881), 8, SiblingSnapshots::default());

        // Fill max_pending_queries=1 with a query to peer A.
        let h1 = node.handle.clone();
        let f1 = tokio::spawn(async move { h1.ping(v4(101, 6881)).await });
        let (req1, _) = node.wire.next_sent().await;

        // Attempt query to peer B while queue is full -> TooManyInFlight must NOT consume B's token!
        let peer_b = v4(102, 6881);
        assert!(matches!(
            node.handle.ping(peer_b).await,
            Err(RpcError::TooManyInFlight)
        ));

        // Complete peer A's query to free the slot, then query peer B: succeeds immediately.
        let first_id = NodeId::new([0xa1; 20]);
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: req1.tx_id,
                external_ip: None,
                body: KrpcBodyOut::Response(empty_response(first_id)),
            },
            v4(101, 6881),
        );
        f1.await.expect("join").expect("ping A ok");

        let h2 = node.handle.clone();
        let f2 =
            tokio::spawn(async move { h2.sample_infohashes(peer_b, NodeId::ZERO, None).await });
        let (req2, _) = node.wire.next_sent().await;
        let second_id = NodeId::new([0xb2; 20]);
        // Respond to sample_infohashes with `samples: None` -> marks Bep51Support::Unsupported.
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: req2.tx_id,
                external_ip: None,
                body: KrpcBodyOut::Response(empty_response(second_id)),
            },
            peer_b,
        );
        f2.await.expect("join").expect("response ok");
        let snap = node
            .handle
            .routing_snapshot(second_id)
            .await
            .expect("query")
            .expect("node stored");
        assert_eq!(snap.bep51_support, Bep51Support::Unsupported);

        node.shutdown().await;
    }

    async fn ping_and_respond(
        node: &mut TestNode,
        peer: CanonicalAddr,
        responder_id: NodeId,
        external_ip: Option<SocketAddr>,
    ) {
        let h = node.handle.clone();
        let fut = tokio::spawn(async move { h.ping(peer).await });
        let (req, _) = node.wire.next_sent().await;
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: req.tx_id,
                external_ip,
                body: KrpcBodyOut::Response(empty_response(responder_id)),
            },
            peer,
        );
        fut.await.expect("join").expect("ping ok");
    }

    #[tokio::test(start_paused = true)]
    async fn routing_nodes_gauge_tracks_mutations_sweep_rekey_closest_nodes_and_shutdown() {
        let mut cfg = test_config(VirtualNodeId::new(IpFamily::V4, 0));
        cfg.bep42_enabled = true;
        let (mut node, _) = spawn_test_node(cfg, v4(1, 6881), 8, SiblingSnapshots::default());

        assert_eq!(node.handle.metrics().routing_nodes_v4, 0);
        assert_eq!(node.handle.metrics().routing_nodes_v6, 0);

        let peer1 = v4(11, 6881);
        let peer2 = v4(12, 6881);
        let peer3 = v4(13, 6881);
        let peer4 = v4(14, 6881);
        let id1 = NodeId::new([0x10; 20]);
        let id2 = NodeId::new([0xF0; 20]);
        let id3 = NodeId::new([0x55; 20]);
        let id4 = NodeId::new([0x77; 20]);
        let ext = Some(SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::new(198, 51, 100, 10),
            6881,
        )));

        // Insert + duplicate update + BEP 42 rekey on 3rd distinct voter.
        ping_and_respond(&mut node, peer1, id1, ext).await;
        ping_and_respond(&mut node, peer1, id1, ext).await;
        ping_and_respond(&mut node, peer2, id2, ext).await;
        assert_eq!(node.handle.metrics().routing_nodes_v4, 2);

        // closest_nodes orders by XOR distance and honors limit.
        let target = NodeId::new([0x11; 20]);
        let closest1 = node
            .handle
            .closest_nodes(target, 1)
            .await
            .expect("closest 1");
        assert_eq!(closest1.len(), 1);
        assert_eq!(closest1[0].id, id1);
        assert_eq!(
            node.handle
                .closest_nodes(target, 0)
                .await
                .expect("closest 0"),
            Vec::new()
        );

        ping_and_respond(&mut node, peer3, id3, ext).await;
        ping_and_respond(&mut node, peer4, id4, ext).await;
        assert_eq!(node.handle.metrics().routing_nodes_v4, 4);

        // record_failure_by_id & record_failure_by_addr evictions decrement gauge.
        assert!(
            node.handle
                .record_failure_by_id(id2, NonZeroU8::new(1).expect("1"))
                .await
                .expect("fail by id")
        );
        assert_eq!(node.handle.metrics().routing_nodes_v4, 3);
        assert_eq!(
            node.handle
                .record_failure_by_addr(peer4, NonZeroU8::new(1).expect("1"))
                .await
                .expect("fail by addr"),
            Some(id4)
        );
        assert_eq!(node.handle.metrics().routing_nodes_v4, 2);

        // handle_sweep timeout eviction (3 consecutive timeouts on peer1) decrements gauge to 1.
        for _ in 0..3 {
            let h = node.handle.clone();
            let fut = tokio::spawn(async move { h.ping(peer1).await });
            let _ = node.wire.next_sent().await;
            tokio::time::advance(cfg.query_timeout + SWEEP_INTERVAL).await;
            assert!(matches!(fut.await.expect("join"), Err(RpcError::Timeout)));
        }
        assert_eq!(node.handle.metrics().routing_nodes_v4, 1);

        // Graceful shutdown (Drop) resets remaining gauge count (id3) to 0 without underflow.
        let metrics = node.handle.metrics_handle();
        node.shutdown().await;
        assert_eq!(metrics.snapshot().routing_nodes_v4, 0);
        assert_eq!(metrics.snapshot().routing_nodes_v6, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn routing_nodes_v6_gauge_resets_on_task_abort() {
        let cfg_v6 = test_config(VirtualNodeId::new(IpFamily::V6, 0));
        let (mut node_v6, _) = spawn_test_node(cfg_v6, v6(1, 6881), 8, SiblingSnapshots::default());
        ping_and_respond(&mut node_v6, v6(20, 6881), NodeId::new([0x22; 20]), None).await;
        assert_eq!(node_v6.handle.metrics().routing_nodes_v6, 1);
        assert_eq!(node_v6.handle.metrics().routing_nodes_v4, 0);

        let metrics_v6 = node_v6.handle.metrics_handle();
        node_v6.task.abort();
        let _ = node_v6.task.await;
        assert_eq!(metrics_v6.snapshot().routing_nodes_v6, 0);
        assert_eq!(metrics_v6.snapshot().routing_nodes_v4, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn valid_announce_peer_isolated_from_general_inbound_flood() {
        let mut cfg = test_config(VirtualNodeId::new(IpFamily::V4, 0));
        cfg.inbound_global_limit = rate_limit(1.0, 2);
        cfg.inbound_per_ip_limit = rate_limit(10.0, 10);
        let (mut node, _) = spawn_test_node(cfg, v4(1, 6881), 8, SiblingSnapshots::default());

        let honest_peer = v4(10, 6881);
        let honest_id = NodeId::new([0x10; 20]);
        let info_hash = DhtHash::new([0xaa; 20]);
        let token = fetch_announce_token(&mut node, honest_peer, honest_id, info_hash, b"tk").await;

        // Refill inbound_global_limiter back to full burst=2.
        tokio::time::advance(Duration::from_secs(2)).await;

        // Exhaust inbound_global_limiter with FindNode / GetPeers / Ping floods from diverse IPs.
        let flood_queries = [
            KrpcQueryOut::FindNode {
                id: NodeId::new([0x21; 20]),
                target: NodeId::ZERO,
                want: None,
            },
            KrpcQueryOut::GetPeers {
                id: NodeId::new([0x22; 20]),
                info_hash,
                want: None,
            },
            KrpcQueryOut::Ping {
                id: NodeId::new([0x23; 20]),
            },
            KrpcQueryOut::FindNode {
                id: NodeId::new([0x24; 20]),
                target: NodeId::ZERO,
                want: None,
            },
            KrpcQueryOut::GetPeers {
                id: NodeId::new([0x25; 20]),
                info_hash,
                want: None,
            },
            KrpcQueryOut::Ping {
                id: NodeId::new([0x26; 20]),
            },
        ];
        for (idx, query) in flood_queries.into_iter().enumerate() {
            let oct = u8::try_from(20 + idx).expect("fits");
            node.wire.inject_krpc(
                &KrpcMessageOut {
                    tx_id: TxId::new(&[b'f', oct]).expect("tx"),
                    external_ip: None,
                    body: KrpcBodyOut::Query(query),
                },
                v4(oct, 6881),
            );
        }
        // Only the first 2 flood queries are answered; the remaining 4 are dropped silently.
        let _ = node.wire.next_sent().await;
        let _ = node.wire.next_sent().await;
        tokio::task::yield_now().await;
        assert!(node.wire.try_recv_sent().is_none());
        assert_eq!(node.handle.metrics().rate_limited_dropped, 4);

        // Without advancing time, a valid-token AnnouncePeer still succeeds via the dedicated bucket!
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"an").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                    id: honest_id,
                    info_hash,
                    port: AnnouncePort::Explicit(NonZeroU16::new(6882).expect("nz")),
                    token,
                }),
            },
            honest_peer,
        );
        let (reply, target) = node.wire.next_sent().await;
        assert_eq!(target, honest_peer);
        assert_eq!(reply.tx_id, TxId::new(b"an").expect("tx"));
        assert!(matches!(reply.body, KrpcBodyIn::Response(_)));
        assert_eq!(node.handle.metrics().rate_limited_dropped, 4);

        // PassiveEvent::AnnouncePeer is emitted and peer is stored in peer_store.
        let ev = node.passive_rx.try_recv().expect("passive announce");
        let expected_announced = v4(10, 6882);
        assert_eq!(
            ev,
            PassiveEvent::AnnouncePeer {
                info_hash,
                peer: expected_announced,
                vnode: VirtualNodeId::new(IpFamily::V4, 0),
            }
        );

        tokio::time::advance(Duration::from_secs(1)).await;
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"gp").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::GetPeers {
                    id: honest_id,
                    info_hash,
                    want: Some(Want::N4),
                }),
            },
            honest_peer,
        );
        let (gp_reply, _) = node.wire.next_sent().await;
        let KrpcBodyIn::Response(gp_resp) = gp_reply.body else {
            panic!("expected get_peers response");
        };
        assert_eq!(gp_resp.values, vec![expected_announced.to_socket_addr()]);

        node.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn invalid_announce_peer_uses_general_bucket_and_cannot_starve_valid_announces() {
        let mut cfg = test_config(VirtualNodeId::new(IpFamily::V4, 0));
        cfg.inbound_global_limit = rate_limit(1.0, 2);
        cfg.inbound_per_ip_limit = rate_limit(10.0, 10);
        let (mut node, _) = spawn_test_node(cfg, v4(1, 6881), 8, SiblingSnapshots::default());

        let honest_peer = v4(11, 6881);
        let honest_id = NodeId::new([0x11; 20]);
        let info_hash = DhtHash::new([0xbb; 20]);
        let token = fetch_announce_token(&mut node, honest_peer, honest_id, info_hash, b"tk").await;
        tokio::time::advance(Duration::from_secs(2)).await;

        // 1) When general bucket has tokens, invalid-token AnnouncePeer returns Protocol error.
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"bad1").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                    id: NodeId::new([0x31; 20]),
                    info_hash,
                    port: AnnouncePort::Implied,
                    token: b"bogus".to_vec(),
                }),
            },
            v4(31, 6881),
        );
        let (err_reply, err_target) = node.wire.next_sent().await;
        assert_eq!(err_target, v4(31, 6881));
        assert!(matches!(
            err_reply.body,
            KrpcBodyIn::Error(KrpcError {
                code: KrpcErrorCode::Protocol,
                ref message,
            }) if message == "invalid announce token"
        ));

        // 2) Exhaust the remaining general token with a FindNode.
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"fn").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::FindNode {
                    id: NodeId::new([0x32; 20]),
                    target: NodeId::ZERO,
                    want: None,
                }),
            },
            v4(32, 6881),
        );
        let _ = node.wire.next_sent().await;

        // 3) Spoofed invalid-token AnnouncePeer flood while general bucket is empty must drop
        //    silently (0 amplification) and NEVER drain inbound_announce_global_limiter.
        for oct in 40..45u8 {
            node.wire.inject_krpc(
                &KrpcMessageOut {
                    tx_id: TxId::new(&[b's', oct]).expect("tx"),
                    external_ip: None,
                    body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                        id: NodeId::new([oct; 20]),
                        info_hash,
                        port: AnnouncePort::Implied,
                        token: b"spoofed".to_vec(),
                    }),
                },
                v4(oct, 6881),
            );
        }
        tokio::task::yield_now().await;
        assert!(node.wire.try_recv_sent().is_none());
        assert_eq!(node.handle.metrics().rate_limited_dropped, 5);
        assert_eq!(node.handle.metrics().passive_announces_emitted, 0);

        // 4) Immediately send 2 valid-token AnnouncePeers (burst=2) without advancing clock:
        //    both still succeed because invalid-token floods never touched the announce bucket!
        for idx in 0..2u8 {
            node.wire.inject_krpc(
                &KrpcMessageOut {
                    tx_id: TxId::new(&[b'v', idx]).expect("tx"),
                    external_ip: None,
                    body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                        id: honest_id,
                        info_hash,
                        port: AnnouncePort::Explicit(
                            NonZeroU16::new(7000 + u16::from(idx)).expect("nz"),
                        ),
                        token: token.clone(),
                    }),
                },
                honest_peer,
            );
        }
        let (r1, _) = node.wire.next_sent().await;
        let (r2, _) = node.wire.next_sent().await;
        assert!(matches!(r1.body, KrpcBodyIn::Response(_)));
        assert!(matches!(r2.body, KrpcBodyIn::Response(_)));
        assert_eq!(node.handle.metrics().passive_announces_emitted, 2);

        node.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn announce_global_and_per_ip_limits_still_drop_excess_valid_announces() {
        let mut cfg = test_config(VirtualNodeId::new(IpFamily::V4, 0));
        cfg.inbound_global_limit = rate_limit(1.0, 2);
        cfg.inbound_per_ip_limit = rate_limit(1.0, 1);
        let (mut node, _) = spawn_test_node(cfg, v4(1, 6881), 8, SiblingSnapshots::default());

        let info_hash = DhtHash::new([0xcc; 20]);
        let peer_a = v4(50, 6881);
        let peer_b = v4(51, 6881);
        let peer_c = v4(52, 6881);
        let peer_d = v4(53, 6881);

        // Fetch tokens across distinct IPs, advancing 1s so per-IP (1) & global (2) stay ready.
        let tok_a =
            fetch_announce_token(&mut node, peer_a, NodeId::new([0x50; 20]), info_hash, b"ta")
                .await;
        let tok_b =
            fetch_announce_token(&mut node, peer_b, NodeId::new([0x51; 20]), info_hash, b"tb")
                .await;
        tokio::time::advance(Duration::from_secs(2)).await;
        let tok_c =
            fetch_announce_token(&mut node, peer_c, NodeId::new([0x52; 20]), info_hash, b"tc")
                .await;
        let tok_d =
            fetch_announce_token(&mut node, peer_d, NodeId::new([0x53; 20]), info_hash, b"td")
                .await;
        tokio::time::advance(Duration::from_secs(2)).await;

        // 1) Single-IP burst of 3 valid AnnouncePeers against per_ip burst = 1:
        //    1 succeeds, 2 drop silently with rate_limited_dropped.
        for idx in 0..3u8 {
            node.wire.inject_krpc(
                &KrpcMessageOut {
                    tx_id: TxId::new(&[b'p', idx]).expect("tx"),
                    external_ip: None,
                    body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                        id: NodeId::new([0x50; 20]),
                        info_hash,
                        port: AnnouncePort::Explicit(
                            NonZeroU16::new(8000 + u16::from(idx)).expect("nz"),
                        ),
                        token: tok_a.clone(),
                    }),
                },
                peer_a,
            );
        }
        let (ok_a, target_a) = node.wire.next_sent().await;
        assert_eq!(target_a, peer_a);
        assert!(matches!(ok_a.body, KrpcBodyIn::Response(_)));
        tokio::task::yield_now().await;
        assert!(node.wire.try_recv_sent().is_none());
        assert_eq!(node.handle.metrics().rate_limited_dropped, 2);

        // Refill both buckets completely before testing the announce global cap across IPs.
        tokio::time::advance(Duration::from_secs(2)).await;

        // 2) Valid AnnouncePeer burst from 3 distinct IPs (b, c, d) against announce global burst = 2:
        //    2 succeed, 3rd drops silently with rate_limited_dropped.
        for (peer, id_byte, tok, tag) in [
            (peer_b, 0x51u8, tok_b, b"ab"),
            (peer_c, 0x52u8, tok_c, b"ac"),
            (peer_d, 0x53u8, tok_d, b"ad"),
        ] {
            node.wire.inject_krpc(
                &KrpcMessageOut {
                    tx_id: TxId::new(tag).expect("tx"),
                    external_ip: None,
                    body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                        id: NodeId::new([id_byte; 20]),
                        info_hash,
                        port: AnnouncePort::Implied,
                        token: tok,
                    }),
                },
                peer,
            );
        }
        let (r_b, _) = node.wire.next_sent().await;
        let (r_c, _) = node.wire.next_sent().await;
        assert!(matches!(r_b.body, KrpcBodyIn::Response(_)));
        assert!(matches!(r_c.body, KrpcBodyIn::Response(_)));
        tokio::task::yield_now().await;
        assert!(node.wire.try_recv_sent().is_none());
        assert_eq!(node.handle.metrics().rate_limited_dropped, 3);
        assert_eq!(node.handle.metrics().passive_announces_emitted, 3);

        node.shutdown().await;
    }

    fn bep42_id_for_bucket(
        origin: NodeId,
        bucket_idx: u8,
        ip: Ipv4Addr,
        seed: u8,
    ) -> (NodeId, CanonicalAddr) {
        let addr = CanonicalAddr::from_v4(SocketAddrV4::new(ip, 6881 + u16::from(seed)));
        for hi in 0..=u8::MAX {
            for lo in 0..=u8::MAX {
                let mut entropy = [seed; 17];
                entropy[0] = hi;
                entropy[1] = lo;
                let id = generate_bep42_node_id(IpAddr::V4(ip), hi, entropy, None);
                if origin.xor_distance(&id).bucket_index() == Some(bucket_idx) {
                    return (id, addr);
                }
            }
        }
        panic!("failed to find BEP 42 node id for bucket {bucket_idx}");
    }

    #[tokio::test(start_paused = true)]
    async fn routing_filter_snapshot_updates_on_insert_non_evicting_failure_sweep_and_rekey() {
        let mut cfg = test_config(VirtualNodeId::new(IpFamily::V4, 0));
        cfg.k_bucket_size = nz(2);
        cfg.bep42_enabled = true;
        let (mut node, _) = spawn_test_node(cfg, v4(1, 6881), 8, SiblingSnapshots::default());

        let initial_origin = node.handle.origin_id().await.expect("origin");
        // Choose bucket 159 (50% of random IDs) so finding BEP 42 IDs is instant.
        let (id1, addr1) =
            bep42_id_for_bucket(initial_origin, 159, Ipv4Addr::new(198, 51, 100, 1), 1);
        let (id2, addr2) =
            bep42_id_for_bucket(initial_origin, 159, Ipv4Addr::new(198, 51, 101, 2), 2);
        let (cand_id, cand_addr) =
            bep42_id_for_bucket(initial_origin, 159, Ipv4Addr::new(198, 51, 102, 3), 3);

        assert!(node.handle.would_admit_discovered(cand_id, cand_addr));

        // 1) Insert 2 BEP 42-verified peers into bucket 159 -> sweep flushes FullHealthyVerified.
        let ext_v1 = Some(SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::new(203, 0, 113, 10),
            6881,
        )));
        ping_and_respond(&mut node, addr1, id1, ext_v1).await;
        ping_and_respond(&mut node, addr2, id2, ext_v1).await;
        tokio::time::advance(SWEEP_INTERVAL).await;
        tokio::task::yield_now().await;
        assert!(
            !node.handle.would_admit_discovered(cand_id, cand_addr),
            "full healthy BEP 42 bucket must reject discovery candidate"
        );

        // 2) Single non-evicting failure (0->1) keeps bucket closed; 2nd non-evicting failure (1->2)
        //    via record_failure_by_id reopens bucket before eviction at 3.
        assert!(
            !node
                .handle
                .record_failure_by_id(id1, NonZeroU8::new(3).expect("3"))
                .await
                .expect("record failure 1")
        );
        tokio::time::advance(SWEEP_INTERVAL).await;
        tokio::task::yield_now().await;
        assert!(
            !node.handle.would_admit_discovered(cand_id, cand_addr),
            "single non-evicting failure 0->1 must keep full verified bucket closed"
        );

        assert!(
            !node
                .handle
                .record_failure_by_id(id1, NonZeroU8::new(3).expect("3"))
                .await
                .expect("record failure 2")
        );
        tokio::time::advance(SWEEP_INTERVAL).await;
        tokio::task::yield_now().await;
        assert!(
            node.handle.would_admit_discovered(cand_id, cand_addr),
            "2nd non-evicting failure 1->2 must reopen bucket for discovery"
        );

        // 3) Re-heal id1 -> bucket becomes FullHealthyVerified again.
        ping_and_respond(&mut node, addr1, id1, ext_v1).await;
        tokio::time::advance(SWEEP_INTERVAL).await;
        tokio::task::yield_now().await;
        assert!(!node.handle.would_admit_discovered(cand_id, cand_addr));

        // 4) handle_sweep outbound query timeout: 1st timeout (0->1) keeps bucket closed, 2nd
        //    timeout (1->2) publishes Open bucket on the same sweep tick before eviction at 3!
        for attempt in 1..=2u8 {
            let h = node.handle.clone();
            let timeout_fut = tokio::spawn(async move { h.ping(addr1).await });
            let _ = node.wire.next_sent().await;
            tokio::time::advance(cfg.query_timeout + SWEEP_INTERVAL).await;
            assert!(matches!(
                timeout_fut.await.expect("join"),
                Err(RpcError::Timeout)
            ));
            if attempt == 1 {
                assert!(
                    !node.handle.would_admit_discovered(cand_id, cand_addr),
                    "first sweep timeout 0->1 must keep full verified bucket closed"
                );
            } else {
                assert!(
                    node.handle.would_admit_discovered(cand_id, cand_addr),
                    "second sweep timeout 1->2 must publish Open bucket on same tick"
                );
            }
        }

        // 5) Re-heal id1 to FullHealthyVerified, then trigger BEP 42 rekey_origin (3rd distinct
        //    prefix vote) and verify snapshot publishes immediately without waiting for sweep.
        ping_and_respond(&mut node, addr1, id1, ext_v1).await;
        tokio::time::advance(SWEEP_INTERVAL).await;
        tokio::task::yield_now().await;
        assert!(!node.handle.would_admit_discovered(cand_id, cand_addr));

        let voter3 =
            CanonicalAddr::from_v4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 103, 1), 6881));
        ping_and_respond(&mut node, voter3, NodeId::new([0x44; 20]), ext_v1).await;

        let new_origin = node.handle.origin_id().await.expect("new origin");
        assert_ne!(new_origin, initial_origin);
        assert!(
            !node.handle.would_admit_discovered(new_origin, addr1),
            "rekey_origin must immediately publish snapshot with new origin"
        );

        node.shutdown().await;
    }

    fn inject_get_peers_query(
        wire: &FakeWire,
        tx_tag: &[u8],
        peer_id: NodeId,
        info_hash: DhtHash,
        sender: CanonicalAddr,
    ) {
        wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(tx_tag).expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::GetPeers {
                    id: peer_id,
                    info_hash,
                    want: None,
                }),
            },
            sender,
        );
    }

    #[tokio::test(start_paused = true)]
    async fn passive_get_peers_emits_after_rate_limits_and_skips_disabled_and_unroutable() {
        let vnode = VirtualNodeId::new(IpFamily::V4, 0);
        let mut cfg = test_config(vnode);
        cfg.inbound_per_ip_limit = rate_limit(1.0, 1);
        let (mut node, mut gp_rx, _) =
            spawn_test_node_with_get_peers(cfg, v4(1, 6881), 8, 8, SiblingSnapshots::default());

        let routable_peer = v4(55, 6881);
        let peer_id = NodeId::new([0x55; 20]);
        let h_ok = DhtHash::new([0x11; 20]);
        inject_get_peers_query(&node.wire, b"g1", peer_id, h_ok, routable_peer);
        let (reply1, _) = node.wire.next_sent().await;
        assert!(matches!(reply1.body, KrpcBodyIn::Response(_)));
        assert_eq!(
            gp_rx.try_recv().expect("emits PassiveGetPeers"),
            PassiveGetPeers {
                info_hash: h_ok,
                sender: routable_peer,
                vnode,
            }
        );
        assert!(node.passive_rx.try_recv().is_err());
        assert_eq!(node.handle.metrics().passive_announces_emitted, 0);

        // Second query from same IP at same instant is dropped by inbound_per_ip_limiter -> no emit.
        let h_per_ip_drop = DhtHash::new([0x22; 20]);
        inject_get_peers_query(&node.wire, b"g2", peer_id, h_per_ip_drop, routable_peer);
        tokio::task::yield_now().await;
        assert!(gp_rx.try_recv().is_err());
        assert_eq!(node.handle.metrics().rate_limited_dropped, 1);

        // Non-routable senders (port 0, 0.0.0.0/8, broadcast) -> dropped up front with
        // malformed_dropped incremented, 0 UDP replies, and 0 PassiveGetPeers emitted.
        let unroutable_senders = [
            v4(56, 0),
            canonicalize_socket_addr("0.1.2.3:6881".parse().expect("valid")),
            canonicalize_socket_addr("255.255.255.255:6881".parse().expect("valid")),
        ];
        for (idx, unroutable) in unroutable_senders.into_iter().enumerate() {
            let h_unroutable = DhtHash::new([0x33 + u8::try_from(idx).expect("small"); 20]);
            inject_get_peers_query(&node.wire, b"g3", peer_id, h_unroutable, unroutable);
            tokio::task::yield_now().await;
            assert!(
                node.wire.try_recv_sent().is_none(),
                "unroutable sender {unroutable} must not receive a UDP reply"
            );
            assert!(gp_rx.try_recv().is_err());
            assert_eq!(
                node.handle.metrics().malformed_dropped,
                u64::try_from(idx + 1).expect("small")
            );
        }
        node.shutdown().await;

        // Global inbound rate limit drop -> no emit.
        let mut cfg_global = test_config(vnode);
        cfg_global.inbound_global_limit = rate_limit(1.0, 1);
        let (mut node_g, mut gp_rx_g, _) = spawn_test_node_with_get_peers(
            cfg_global,
            v4(2, 6881),
            8,
            8,
            SiblingSnapshots::default(),
        );
        let peer_a = v4(60, 6881);
        let peer_b = v4(61, 6881);
        inject_get_peers_query(
            &node_g.wire,
            b"ga",
            peer_id,
            DhtHash::new([0x41; 20]),
            peer_a,
        );
        let _ = node_g.wire.next_sent().await;
        assert!(gp_rx_g.try_recv().is_ok());

        inject_get_peers_query(
            &node_g.wire,
            b"gb",
            peer_id,
            DhtHash::new([0x42; 20]),
            peer_b,
        );
        tokio::task::yield_now().await;
        assert!(gp_rx_g.try_recv().is_err());
        assert_eq!(node_g.handle.metrics().rate_limited_dropped, 1);
        node_g.shutdown().await;

        // incoming_announce_harvesting == false -> suppresses PassiveGetPeers as well.
        let mut cfg_disabled = test_config(vnode);
        cfg_disabled.incoming_announce_harvesting = false;
        let (mut node_d, mut gp_rx_d, _) = spawn_test_node_with_get_peers(
            cfg_disabled,
            v4(3, 6881),
            8,
            8,
            SiblingSnapshots::default(),
        );
        inject_get_peers_query(
            &node_d.wire,
            b"gd",
            peer_id,
            DhtHash::new([0x43; 20]),
            routable_peer,
        );
        let (reply_d, _) = node_d.wire.next_sent().await;
        assert!(matches!(reply_d.body, KrpcBodyIn::Response(_)));
        assert!(gp_rx_d.try_recv().is_err());
        node_d.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn full_passive_get_peers_channel_drops_without_blocking_udp_or_announces() {
        let vnode = VirtualNodeId::new(IpFamily::V4, 0);
        let cfg = test_config(vnode);
        let (mut node, mut gp_rx, _) =
            spawn_test_node_with_get_peers(cfg, v4(1, 6881), 4, 1, SiblingSnapshots::default());

        let peer = v4(70, 6881);
        let peer_id = NodeId::new([0x70; 20]);
        let h1 = DhtHash::new([0x81; 20]);
        let h2 = DhtHash::new([0x82; 20]);
        let h3 = DhtHash::new([0x83; 20]);

        let mut token_for_h1 = Vec::new();
        for (idx, (tag, hash)) in [(b"q1", h1), (b"q2", h2), (b"q3", h3)]
            .into_iter()
            .enumerate()
        {
            inject_get_peers_query(&node.wire, tag, peer_id, hash, peer);
            let (reply, _) = node.wire.next_sent().await;
            let KrpcBodyIn::Response(resp) = reply.body else {
                panic!("expected get_peers response");
            };
            if idx == 0 {
                token_for_h1 = resp.token.expect("token");
            }
        }

        // Only h1 fit in capacity-1 get_peers channel; h2 & h3 dropped silently without touching
        // passive_announces_dropped.
        assert_eq!(node.handle.metrics().passive_announces_dropped, 0);
        assert_eq!(node.handle.metrics().passive_announces_emitted, 0);

        // Even while get_peers_rx is STILL full, verified announce_peer delivers on passive_rx!
        node.wire.inject_krpc(
            &KrpcMessageOut {
                tx_id: TxId::new(b"an").expect("tx"),
                external_ip: None,
                body: KrpcBodyOut::Query(KrpcQueryOut::AnnouncePeer {
                    id: peer_id,
                    info_hash: h1,
                    port: AnnouncePort::Implied,
                    token: token_for_h1,
                }),
            },
            peer,
        );
        let (an_reply, _) = node.wire.next_sent().await;
        assert!(matches!(an_reply.body, KrpcBodyIn::Response(_)));
        assert_eq!(
            node.passive_rx.try_recv().expect("announce delivered"),
            PassiveEvent::AnnouncePeer {
                info_hash: h1,
                peer,
                vnode,
            }
        );
        assert_eq!(node.handle.metrics().passive_announces_emitted, 1);
        assert_eq!(node.handle.metrics().passive_announces_dropped, 0);

        assert_eq!(
            gp_rx
                .try_recv()
                .expect("first get_peers retained")
                .info_hash,
            h1
        );
        assert!(gp_rx.try_recv().is_err());

        node.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn inbound_queries_from_unroutable_senders_are_dropped_before_reply_or_rate_limit() {
        let peer_id = NodeId::new([0xaa; 20]);
        let info_hash = DhtHash::new([0xbb; 20]);

        // IPv4 virtual node: port 0, 0.0.0.0/8, multicast, broadcast, plus cross-family v6.
        let vnode_v4 = VirtualNodeId::new(IpFamily::V4, 0);
        let mut cfg_v4 = test_config(vnode_v4);
        cfg_v4.inbound_global_limit = rate_limit(1.0, 1);
        cfg_v4.inbound_per_ip_limit = rate_limit(1.0, 1);
        let (mut node_v4, mut gp_rx_v4, _) =
            spawn_test_node_with_get_peers(cfg_v4, v4(1, 6881), 8, 8, SiblingSnapshots::default());

        let unroutable_v4 = [
            v4(50, 0),
            canonicalize_socket_addr("0.1.2.3:6881".parse().expect("valid")),
            canonicalize_socket_addr("224.0.0.1:6881".parse().expect("valid")),
            canonicalize_socket_addr("255.255.255.255:6881".parse().expect("valid")),
            canonicalize_socket_addr("[::]:6881".parse().expect("valid")),
            canonicalize_socket_addr("[ff02::1]:6881".parse().expect("valid")),
        ];
        for (idx, sender) in unroutable_v4.iter().enumerate() {
            let tag = [b'u', u8::try_from(idx).expect("small")];
            inject_get_peers_query(&node_v4.wire, &tag, peer_id, info_hash, *sender);
        }
        tokio::task::yield_now().await;

        assert!(node_v4.wire.try_recv_sent().is_none());
        assert!(gp_rx_v4.try_recv().is_err());
        assert!(node_v4.passive_rx.try_recv().is_err());
        let snap_v4 = node_v4.handle.metrics();
        assert_eq!(
            snap_v4.malformed_dropped,
            u64::try_from(unroutable_v4.len()).expect("small")
        );
        assert_eq!(snap_v4.rate_limited_dropped, 0);

        // Verify the single global rate-limit token was NOT consumed by the dropped packets.
        let valid_v4 = v4(51, 6881);
        inject_get_peers_query(&node_v4.wire, b"ok", peer_id, info_hash, valid_v4);
        let (reply_v4, _) = node_v4.wire.next_sent().await;
        assert!(matches!(reply_v4.body, KrpcBodyIn::Response(_)));
        assert_eq!(
            gp_rx_v4.try_recv().expect("valid query emits").sender,
            valid_v4
        );
        assert_eq!(node_v4.handle.metrics().rate_limited_dropped, 0);
        node_v4.shutdown().await;

        // IPv6 virtual node: port 0, [::]:6881, [ff02::1]:6881 rejected by is_routable_peer().
        let vnode_v6 = VirtualNodeId::new(IpFamily::V6, 0);
        let mut cfg_v6 = test_config(vnode_v6);
        cfg_v6.inbound_global_limit = rate_limit(1.0, 1);
        cfg_v6.inbound_per_ip_limit = rate_limit(1.0, 1);
        let (mut node_v6, mut gp_rx_v6, _) =
            spawn_test_node_with_get_peers(cfg_v6, v6(1, 6881), 8, 8, SiblingSnapshots::default());

        let unroutable_v6 = [
            v6(50, 0),
            canonicalize_socket_addr("[::]:6881".parse().expect("valid")),
            canonicalize_socket_addr("[ff02::1]:6881".parse().expect("valid")),
        ];
        for (idx, sender) in unroutable_v6.iter().enumerate() {
            let tag = [b'v', u8::try_from(idx).expect("small")];
            inject_get_peers_query(&node_v6.wire, &tag, peer_id, info_hash, *sender);
        }
        tokio::task::yield_now().await;

        assert!(node_v6.wire.try_recv_sent().is_none());
        assert!(gp_rx_v6.try_recv().is_err());
        assert!(node_v6.passive_rx.try_recv().is_err());
        let snap_v6 = node_v6.handle.metrics();
        assert_eq!(
            snap_v6.malformed_dropped,
            u64::try_from(unroutable_v6.len()).expect("small")
        );
        assert_eq!(snap_v6.rate_limited_dropped, 0);

        // Verify the single global rate-limit token was NOT consumed on the IPv6 node either.
        let valid_v6 = v6(51, 6881);
        inject_get_peers_query(&node_v6.wire, b"ok", peer_id, info_hash, valid_v6);
        let (reply_v6, _) = node_v6.wire.next_sent().await;
        assert!(matches!(reply_v6.body, KrpcBodyIn::Response(_)));
        assert_eq!(
            gp_rx_v6.try_recv().expect("valid query emits").sender,
            valid_v6
        );
        assert_eq!(node_v6.handle.metrics().rate_limited_dropped, 0);
        node_v6.shutdown().await;
    }
}
