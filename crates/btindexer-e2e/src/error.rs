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
}
