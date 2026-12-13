#![forbid(unsafe_code)]
//! Dual-stack IPv4/IPv6 `BitTorrent` DHT engine primitives and services.

pub mod addr;
pub mod bep42_voter;
pub mod error;
pub mod rate_limit;
pub mod token;

pub use addr::{
    CanonicalAddr, IpFamily, NetPrefix, VirtualNodeId, canonicalize_ip, canonicalize_socket_addr,
};
pub use bep42_voter::{
    DEFAULT_REKEY_COOLDOWN, DEFAULT_VOTE_TTL, ExternalIpVoter, MAX_VOTER_PREFIXES,
    MIN_CONSENSUS_PREFIXES, VoteOutcome, VoteRejectReason,
};
pub use error::{DhtError, RpcError};
pub use rate_limit::{DEFAULT_MAX_IP_ENTRIES, KeyedIpLimiter, TokenBucket};
pub use token::{ANNOUNCE_TOKEN_LEN, DEFAULT_ROTATION_INTERVAL, TokenManager};
