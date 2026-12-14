#![forbid(unsafe_code)]
//! BEP 9 / BEP 10 metadata assembly, wire session exchange, transports, per-IP rate limiting,
//! and hedged concurrent peer fetching.

pub mod assembler;
pub mod error;
pub mod fetcher;
pub mod limiter;
pub mod reachability;
pub mod session;
pub mod transport;

pub use assembler::{AssembleOutcome, HARD_MAX_METADATA_SIZE, MetadataAssembler};
pub use error::{AssemblerError, FetchError, TransportError};
pub use fetcher::{
    ConfiguredTransports, FetchOutcome, LiveMetadataFetcher, MetadataFetcher,
    MetadataFetcherConfig, MetainfoMetrics, MetainfoMetricsSnapshot, random_peer_id,
};
pub use limiter::{DEFAULT_MAX_IP_ENTRIES, PerIpLimiter};
pub use reachability::{
    DEFAULT_CONSECUTIVE_TIMEOUT_THRESHOLD, DEFAULT_PEER_REACHABILITY_CAPACITY,
    DEFAULT_PEER_SUPPRESSION_COOLDOWN, PeerReachabilityCache,
};
pub use session::{
    DEFAULT_HANDSHAKE_TIMEOUT, LOCAL_UT_METADATA_ID, MAX_EXT_MESSAGE_BYTES,
    MAX_IGNORED_FRAME_BYTES, MAX_NON_METADATA_MESSAGES, MAX_PIPELINED_REQUESTS,
    fetch_metadata_over_stream,
};
pub use transport::{
    DEFAULT_UTP_MAX_LIVE_VSOCKS, EnabledFamilies, MAX_UTP_CONNECTING_PER_ADDR, NoStream,
    NoTransport, PeerTransport, TcpPeerTransport, TransportKind, UtpPeerTransport,
    canonicalize_and_validate_peer_addr,
};
