//! Error types for DHT lifecycle, bootstrap, and outbound RPC operations.

use std::io;
use std::net::SocketAddr;

use bt_protocol::krpc::KrpcError;
use thiserror::Error;

use crate::addr::{IpFamily, VirtualNodeId};
use crate::bootstrap::BootstrapFailure;

/// Errors returned during DHT service initialization, socket binding, and bootstrap resolution.
#[derive(Debug, Error)]
pub enum DhtError {
    /// Configured virtual-node port range overflows `u16::MAX` (`65535`).
    #[error(
        "DHT port range overflow: base port {base_port} with {virtual_nodes} virtual nodes exceeds 65535"
    )]
    PortRangeOverflow {
        /// Configured base UDP port.
        base_port: u16,
        /// Configured virtual node count for the address family.
        virtual_nodes: u16,
    },

    /// Binding a configured IPv4 or IPv6 UDP socket failed.
    #[error("failed to bind DHT UDP socket on {addr}: {source}")]
    Bind {
        /// Socket address that failed to bind.
        addr: SocketAddr,
        /// Underlying OS I/O error.
        #[source]
        source: io::Error,
    },

    /// Custom transport set supplied to service startup was empty or did not match configuration.
    #[error("invalid DHT transport set: {0}")]
    InvalidTransportSet(String),

    /// Bootstrap DNS resolution produced zero usable addresses across all enabled IP families.
    #[error(
        "bootstrap resolution yielded zero usable addresses: {}",
        format_bootstrap_failures(failures)
    )]
    NoBootstrapAddresses {
        /// Diagnostic failure descriptions for each failed bootstrap entry.
        failures: Vec<BootstrapFailure>,
    },
}

/// Errors returned by individual outbound KRPC queries or crawler feedback operations.
#[derive(Debug, Error)]
pub enum RpcError {
    /// Target address family does not match the queried virtual node's family or is disabled.
    #[error("address family mismatch: target is {actual}, expected {}", expected.map_or("enabled family", |f| match f { IpFamily::V4 => "ipv4", IpFamily::V6 => "ipv6" }))]
    AddressFamilyMismatch {
        /// Expected family for the targeted virtual node, or `None` when the target's family is disabled.
        expected: Option<IpFamily>,
        /// Address family of the supplied target endpoint.
        actual: IpFamily,
    },

    /// Caller targeted an unknown [`VirtualNodeId`].
    #[error("unknown virtual node {0}")]
    InvalidVirtualNode(VirtualNodeId),

    /// DHT service has shut down and can no longer accept outbound operations.
    #[error("DHT service is shut down")]
    Shutdown,

    /// Outbound per-IP rate limit was exceeded.
    #[error("outbound per-IP rate limit exceeded")]
    RateLimited,

    /// Per-virtual-node in-flight query table is at capacity.
    #[error("too many in-flight DHT queries")]
    TooManyInFlight,

    /// Underlying UDP `send_to` call failed.
    #[error("failed to send DHT UDP packet: {0}")]
    SendFailed(#[source] io::Error),

    /// Outbound query timed out before receiving a matching response.
    #[error("DHT RPC timed out")]
    Timeout,

    /// Remote peer responded with a KRPC error packet (`y = "e"`).
    #[error("remote KRPC error {}: {}", .0.code.to_i64(), .0.message)]
    Remote(KrpcError),
}

fn format_bootstrap_failures(failures: &[BootstrapFailure]) -> String {
    if failures.is_empty() {
        return "no usable bootstrap endpoints configured".to_owned();
    }
    failures
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ")
}
