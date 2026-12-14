#![forbid(unsafe_code)]
//! Dual-stack IPv4/IPv6 `BitTorrent` DHT engine primitives and services.

pub mod addr;
pub mod bep42_voter;
pub mod bootstrap;
pub mod error;
pub mod node;
pub mod peer_store;
pub mod persistence;
pub mod rate_limit;
pub mod routing;
pub mod service;
pub mod token;
pub mod transport;

pub use addr::{
    CanonicalAddr, IpFamily, NetPrefix, VirtualNodeId, canonicalize_ip, canonicalize_socket_addr,
};
pub use bep42_voter::{
    DEFAULT_REKEY_COOLDOWN, DEFAULT_VOTE_TTL, ExternalIpVoter, MAX_VOTER_PREFIXES,
    MIN_CONSENSUS_PREFIXES, VoteOutcome, VoteRejectReason,
};
pub use bootstrap::{
    BootstrapFailure, BootstrapOutcome, HostResolver, TokioHostResolver, resolve_bootstrap_nodes,
};
pub use error::{DhtError, RpcError};
pub use node::{
    DhtMetrics, DhtMetricsSnapshot, DhtNode, DhtNodeConfig, DhtNodeHandle, LocalCompactTx,
    MAX_PENDING_QUERIES, PassiveEvent, PassiveGetPeers, PassiveSenders, SWEEP_INTERVAL,
    SiblingSnapshots,
};
pub use peer_store::{DEFAULT_MAX_HASHES, DEFAULT_MAX_PEERS_PER_HASH, DEFAULT_PEER_TTL, PeerStore};
pub use persistence::{
    LoadedNodesOutcome, NodePersistenceError, SaveNodesReport, load_persisted_nodes,
    normalize_parent_dir, save_persisted_nodes, validate_persistence_file_path,
};
pub use rate_limit::{DEFAULT_MAX_IP_ENTRIES, KeyedIpLimiter, TokenBucket};
pub use routing::{
    BUCKET_REPLACEMENT_FAILURE_THRESHOLD, Bep51Outcome, Bep51Support, BucketAdmission,
    InsertOutcome, MAX_SAMPLE_INTERVAL, MIN_SAMPLE_INTERVAL, NodeSnapshot, RejectReason,
    RoutingFilterSnapshot, RoutingTable,
};
pub use service::{DhtService, RoutedNode, build_persisted_snapshot};
pub use token::{ANNOUNCE_TOKEN_LEN, DEFAULT_ROTATION_INTERVAL, TokenManager};
pub use transport::{TokioUdpTransport, UdpTransport};
