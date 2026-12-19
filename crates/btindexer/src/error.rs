//! Structured CLI and parsing error types with deterministic exit-code mapping.

use std::io;
use std::path::PathBuf;
use std::process::ExitCode;

use bt_config::ConfigError;
use bt_crawler::CrawlerError;
use bt_dht::DhtError;
use bt_metainfo::TransportError;
use bt_protocol::id::HexParseError;
use bt_search::SearchError;
use bt_store::StoreError;

/// Error returned when parsing a CLI or HTTP info-hash argument fails.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParseHashError {
    /// Input length was neither 40 (v1) nor 64 (v2) ASCII hex characters.
    #[error("invalid info-hash length: expected 40 (v1) or 64 (v2) hex characters, got {actual}")]
    InvalidLength {
        /// Actual byte length of the input string.
        actual: usize,
    },
    /// Input contained a non-hexadecimal byte.
    #[error(transparent)]
    InvalidHex(#[from] HexParseError),
}

/// Top-level application error returned by CLI commands.
#[derive(Debug, thiserror::Error)]
pub enum AppError {
    /// Downstream stdout consumer closed the pipe early (maps to clean exit `0`).
    #[error("broken pipe")]
    BrokenPipe,

    /// Configuration loading or validation failed (maps to exit `2`).
    #[error(transparent)]
    Config(#[from] ConfigError),

    /// Info-hash argument was not a valid 40-hex v1 or 64-hex v2 hash (maps to exit `2`).
    #[error(transparent)]
    ParseHash(#[from] ParseHashError),

    /// Search query syntax validation failed (maps to exit `2`).
    #[error("invalid search query: {0}")]
    InvalidQuery(String),

    /// Contradictory or invalid CLI flag/configuration combination (maps to exit `2`).
    #[error("invalid CLI usage: {0}")]
    Usage(String),

    /// Requested torrent was not found (maps to exit `1`).
    #[error("{0}")]
    NotFound(String),

    /// JSON serialization failed (maps to exit `1`).
    #[error("failed to serialize JSON output: {0}")]
    SerializeJson(#[from] serde_json::Error),

    /// Textproto serialization failed (maps to exit `1`).
    #[error("failed to serialize config output: {0}")]
    SerializeTextproto(String),

    /// General I/O error (maps to exit `1`, or `0` if `BrokenPipe`).
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    /// Storage error (maps to exit `1`).
    #[error(transparent)]
    Store(#[from] StoreError),

    /// Search execution error (maps to exit `1`).
    #[error(transparent)]
    Search(#[from] SearchError),

    /// DHT service error (maps to exit `1`).
    #[error(transparent)]
    Dht(#[from] DhtError),

    /// Metadata fetcher transport error (maps to exit `1`).
    #[error(transparent)]
    Transport(#[from] TransportError),

    /// Crawler pipeline startup/validation error (maps to exit `1`).
    #[error(transparent)]
    Crawler(#[from] CrawlerError),

    /// HTTP/UDS API server error (maps to exit `1`).
    #[error(transparent)]
    Api(#[from] ApiError),

    /// Unix domain socket HTTP client error (maps to exit `1`).
    #[error("{0}")]
    UdsClient(String),

    /// One or more durability operations failed during graceful daemon shutdown (maps to exit `1`).
    #[error("shutdown durability failed: {0}")]
    ShutdownDurability(String),
}

impl AppError {
    /// Returns the numeric process exit code for this error:
    /// `0` for `BrokenPipe`, `2` for usage/config/validation/query/hash errors,
    /// and `1` for runtime/I/O/store errors.
    #[must_use]
    pub fn exit_code_u8(&self) -> u8 {
        match self {
            Self::BrokenPipe => 0,
            Self::Io(err) if err.kind() == io::ErrorKind::BrokenPipe => 0,
            Self::Config(_)
            | Self::ParseHash(_)
            | Self::InvalidQuery(_)
            | Self::Usage(_)
            | Self::Search(
                SearchError::UnindexableQueryTerm { .. }
                | SearchError::QueryTooComplex { .. }
                | SearchError::RankedLimitExceeded { .. }
                | SearchError::UnsupportedInLinearMode { .. },
            ) => 2,
            Self::NotFound(_)
            | Self::SerializeJson(_)
            | Self::SerializeTextproto(_)
            | Self::Io(_)
            | Self::Store(_)
            | Self::Search(
                SearchError::TooManyConcurrentSearches
                | SearchError::InvalidConcurrency { .. }
                | SearchError::NonMonotonicScan { .. }
                | SearchError::TaskJoin
                | SearchError::SearchIndexDisabled
                | SearchError::IndexMissing(_)
                | SearchError::IndexCorrupt { .. }
                | SearchError::IndexIncompatibleVersion { .. }
                | SearchError::IndexIncompatibleConfig { .. }
                | SearchError::IndexAheadOfMetadata { .. }
                | SearchError::NonMonotonicWatermark { .. }
                | SearchError::IndexLocked(_)
                | SearchError::InvalidIndexPath { .. }
                | SearchError::Tantivy(_)
                | SearchError::Io(_)
                | SearchError::Store(_),
            )
            | Self::Dht(_)
            | Self::Transport(_)
            | Self::Crawler(_)
            | Self::Api(_)
            | Self::UdsClient(_)
            | Self::ShutdownDurability(_) => 1,
        }
    }

    /// Maps this error to a [`std::process::ExitCode`].
    #[must_use = "returns the mapped process exit code"]
    pub fn exit_code(&self) -> ExitCode {
        ExitCode::from(self.exit_code_u8())
    }
}

/// Error returned by HTTP point-lookup service implementations.
#[derive(Debug, thiserror::Error)]
pub enum LookupError {
    /// Point lookup is unavailable on this server instance.
    #[error("point lookup is unavailable on this server instance")]
    Unavailable,

    /// Point lookup was cancelled due to server shutdown or client disconnect.
    #[error("lookup cancelled")]
    Cancelled,

    /// Underlying storage error during point lookup.
    #[error("lookup store error: {0}")]
    Store(StoreError),
}

impl From<StoreError> for LookupError {
    fn from(err: StoreError) -> Self {
        match err {
            StoreError::Cancelled => Self::Cancelled,
            other => Self::Store(other),
        }
    }
}

/// Error returned when binding API listeners or servicing API metadata/health checks.
#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    /// Unix domain sockets are not supported on this platform.
    #[error("unix domain sockets are not supported on this platform")]
    UnixSocketUnsupported,

    /// Sibling temporary Unix socket path exceeds the 107-byte `sockaddr_un` limit.
    #[error(
        "unix socket temporary path '{}' exceeds {max_bytes}-byte sockaddr_un limit ({actual_bytes} bytes)",
        path.display()
    )]
    UnixSocketPathTooLong {
        /// Temporary sibling socket path that exceeded the limit.
        path: PathBuf,
        /// Actual byte length of `path`.
        actual_bytes: usize,
        /// Maximum supported Linux `sun_path` byte length (`107`).
        max_bytes: usize,
    },

    /// Target Unix socket path already exists and is not a socket (file, symlink, or directory).
    #[error("unix socket path '{}' already exists and is not a socket", path.display())]
    UnixPathNotASocket {
        /// Existing non-socket path.
        path: PathBuf,
    },

    /// Target Unix socket path is already actively accepting connections.
    #[error("unix socket '{}' is already in use by a live listener", path.display())]
    UnixSocketInUse {
        /// Existing live socket path.
        path: PathBuf,
    },

    /// Failed to bind a TCP or Unix API listener.
    #[error("failed to bind API listener at '{address}': {source}")]
    Bind {
        /// Target socket address or filesystem path string.
        address: String,
        /// Underlying OS bind/connect error.
        #[source]
        source: io::Error,
    },

    /// Invalid, unreadable, or conflicting static web UI directory.
    #[error("invalid web UI directory '{}': {reason}", path.display())]
    WebUiDir {
        /// Target web UI directory path.
        path: PathBuf,
        /// Validation or filesystem error description.
        reason: String,
    },

    /// Underlying storage error during an API service check or snapshot.
    #[error("API storage error: {0}")]
    Store(#[from] StoreError),

    /// Underlying filesystem or stream I/O error.
    #[error("API I/O error: {0}")]
    Io(#[from] io::Error),

    /// Internal service failure surfaced at an API boundary.
    #[error("internal API service error: {0}")]
    Internal(String),
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    #[test]
    fn exit_code_maps_broken_pipe_to_zero() {
        assert_eq!(AppError::BrokenPipe.exit_code_u8(), 0);
        let io_pipe = AppError::Io(io::Error::from(io::ErrorKind::BrokenPipe));
        assert_eq!(io_pipe.exit_code_u8(), 0);
        assert_eq!(
            format!("{:?}", AppError::BrokenPipe.exit_code()),
            format!("{:?}", ExitCode::SUCCESS)
        );
    }

    #[test]
    fn exit_code_maps_validation_and_config_errors_to_two() {
        let cfg_err = AppError::Config(ConfigError::IsDirectory {
            path: PathBuf::from("/tmp"),
        });
        assert_eq!(cfg_err.exit_code_u8(), 2);

        let hash_err = AppError::ParseHash(ParseHashError::InvalidLength { actual: 10 });
        assert_eq!(hash_err.exit_code_u8(), 2);

        let query_err = AppError::InvalidQuery("unterminated quote".to_owned());
        assert_eq!(query_err.exit_code_u8(), 2);

        let usage_err = AppError::Usage("--search-only requires API enabled".to_owned());
        assert_eq!(usage_err.exit_code_u8(), 2);
        assert_eq!(
            format!("{:?}", usage_err.exit_code()),
            format!("{:?}", ExitCode::from(2))
        );

        let unindexable = AppError::Search(SearchError::UnindexableQueryTerm {
            term: "---".to_owned(),
            reason: "no tokens",
        });
        assert_eq!(unindexable.exit_code_u8(), 2);

        let too_complex = AppError::Search(SearchError::QueryTooComplex {
            clauses: 1026,
            max: 1024,
        });
        assert_eq!(too_complex.exit_code_u8(), 2);

        let ranked_limit = AppError::Search(SearchError::RankedLimitExceeded {
            requested: 20_000,
            max: 10_000,
        });
        assert_eq!(ranked_limit.exit_code_u8(), 2);

        let unsupported_linear =
            AppError::Search(SearchError::UnsupportedInLinearMode { feature: "NEAR@N" });
        assert_eq!(unsupported_linear.exit_code_u8(), 2);
    }

    #[test]
    fn exit_code_maps_runtime_not_found_and_io_errors_to_one() {
        let not_found = AppError::NotFound("torrent not found".to_owned());
        assert_eq!(not_found.exit_code_u8(), 1);

        let json_err = AppError::SerializeJson(
            serde_json::from_str::<serde_json::Value>("{").expect_err("invalid json"),
        );
        assert_eq!(json_err.exit_code_u8(), 1);

        let textproto_err = AppError::SerializeTextproto("encoding failed".to_owned());
        assert_eq!(textproto_err.exit_code_u8(), 1);

        let io_err = AppError::Io(io::Error::from(io::ErrorKind::NotFound));
        assert_eq!(io_err.exit_code_u8(), 1);
        assert_eq!(
            format!("{:?}", io_err.exit_code()),
            format!("{:?}", ExitCode::FAILURE)
        );

        let uds_err = AppError::UdsClient("connection refused".to_owned());
        assert_eq!(uds_err.exit_code_u8(), 1);

        let disabled_search = AppError::Search(SearchError::SearchIndexDisabled);
        assert_eq!(disabled_search.exit_code_u8(), 1);

        let busy_search = AppError::Search(SearchError::TooManyConcurrentSearches);
        assert_eq!(busy_search.exit_code_u8(), 1);

        let web_ui_err = AppError::Api(ApiError::WebUiDir {
            path: PathBuf::from("/srv/webui"),
            reason: "missing index.html".to_owned(),
        });
        assert_eq!(web_ui_err.exit_code_u8(), 1);

        assert!(matches!(
            LookupError::from(StoreError::Cancelled),
            LookupError::Cancelled
        ));
    }
}
