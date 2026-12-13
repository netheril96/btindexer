//! Error types for the `btindexer-e2e` harness.

use thiserror::Error;

/// Errors produced by topology validation, fixture generation, config rendering, and E2E orchestration.
#[derive(Debug, Error)]
pub enum E2eError {
    /// Cluster topology violated IP, subnet, isolation, or BEP 42 voter diversity invariants.
    #[error("invalid cluster topology: {0}")]
    InvalidTopology(String),

    /// Deterministic torrent or payload fixture generation failed.
    #[error("fixture error: {0}")]
    Fixture(String),

    /// Filesystem I/O failed.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Podman CLI is missing, non-Netavark, or otherwise unusable.
    #[error("podman unavailable: {0}")]
    PodmanUnavailable(String),

    /// Container inside `--internal` network still has a default IPv4 or IPv6 route.
    #[error("network isolation check failed: {0}")]
    NetworkNotIsolated(String),

    /// Host Unix domain socket path exceeds Linux's 107-byte `sun_path` limit.
    #[error("unix socket path '{path}' length ({len} bytes) exceeds {max}-byte limit")]
    UnixSocketPathTooLong {
        path: String,
        len: usize,
        max: usize,
    },

    /// Host-binary override mode (`BTINDEXER_E2E_HOST_BINS=1`) is misconfigured or incompatible.
    #[error("host binary incompatible: {0}")]
    HostBinaryIncompatible(String),

    /// Peer container configuration or listening sockets violated test invariants.
    #[error("peer misconfigured: {0}")]
    PeerMisconfigured(String),

    /// External command (`podman`, `curl`, etc.) exited with non-zero status or failed to spawn.
    #[error("command '{cmd}' failed (status={status:?}): {stderr}")]
    CommandFailed {
        cmd: String,
        status: Option<i32>,
        stderr: String,
    },

    /// HTTP-over-UDS client request, response status, header, or body decoding failed.
    #[error("HTTP error: {0}")]
    Http(String),

    /// Bounded readiness or convergence poll timed out.
    #[error("timed out waiting for {0}")]
    Timeout(String),

    /// Test run was interrupted by `Ctrl-C` (`SIGINT`).
    #[error("interrupted by signal")]
    Interrupted,
}
