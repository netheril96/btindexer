//! Structured error types and process exit-code mappings for `btindexer-import-bitmagnet`.

use std::io;
use std::process::ExitCode;

use bt_config::ConfigError;
use bt_protocol::id::HexParseError;
use bt_store::StoreError;

/// Top-level error returned by configuration, CLI validation, and import execution.
#[derive(Debug, thiserror::Error)]
pub enum ImportError {
    /// Invalid or contradictory CLI flag or parameter bounds (maps to exit `2`).
    #[error("invalid CLI usage: {0}")]
    Usage(String),

    /// Configuration file loading or validation failed (maps to exit `2`).
    #[error(transparent)]
    Config(#[from] ConfigError),

    /// `--resume-from-hash` was not a valid 40-character hexadecimal v1 info-hash (maps to exit `2`).
    #[error("invalid --resume-from-hash (expected 40 ASCII hex characters): {0}")]
    InvalidResumeHash(#[from] HexParseError),

    /// PostgreSQL port value was zero, non-numeric, or out of `1..=65535` (maps to exit `2`).
    #[error("invalid PostgreSQL port: {0}")]
    InvalidPgPort(String),

    /// Unsupported or unrecognized PostgreSQL `sslmode` (maps to exit `2`).
    #[error(
        "unsupported PostgreSQL sslmode `{0}` (supported: disable, prefer, require, verify-full)"
    )]
    UnsupportedSslMode(String),

    /// Client-certificate mTLS parameters (`sslcert`/`sslkey`) were supplied (maps to exit `2`).
    #[error("PostgreSQL mTLS client certificates are not supported: {0}")]
    UnsupportedClientCert(String),

    /// Supplied PostgreSQL DSN was malformed or empty (maps to exit `2`).
    #[error("invalid PostgreSQL DSN: {0}")]
    InvalidDsn(String),

    /// Supplied temporary spill/spool directory collided with storage paths or was invalid (maps to exit `2`).
    #[error("invalid temporary directory: {0}")]
    InvalidTempDir(String),

    /// Target `bt-store` operation failed (maps to exit `1`).
    #[error(transparent)]
    Store(#[from] StoreError),

    /// General filesystem or stream I/O error (maps to exit `1`).
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    /// Blocking storage task panicked or was cancelled (maps to exit `1`).
    #[error("blocking storage task failed: {0}")]
    TaskJoin(#[from] tokio::task::JoinError),

    /// Failed to serialize JSON report output (maps to exit `1`).
    #[error("failed to serialize JSON report: {0}")]
    SerializeJson(#[from] serde_json::Error),

    /// Downstream stdout consumer closed the pipe early (maps to exit `0`, or `130` if interrupted).
    #[error("broken pipe")]
    BrokenPipe,

    /// Underlying PostgreSQL client/query error (maps to exit `1`).
    #[error("PostgreSQL error: {0}")]
    Postgres(#[from] tokio_postgres::Error),

    /// TLS configuration, root certificate loading, or handshake error (maps to exit `1`).
    #[error("PostgreSQL TLS error: {0}")]
    Tls(String),

    /// `ctid` scan strategy or `--resume-from-page` was requested against PostgreSQL < 14 (maps to exit `1`).
    #[error(
        "ctid scan strategy requires PostgreSQL >= 14 (found server_version_num={version_num}); omit --resume-from-page or pass --strategy keyset"
    )]
    CtidRequiresPg14 {
        /// Numeric PostgreSQL server version from `SHOW server_version_num`.
        version_num: u32,
    },

    /// Required bitmagnet table was not found in PostgreSQL `search_path` (maps to exit `1`).
    #[error("required bitmagnet table `{table}` was not found in PostgreSQL search_path")]
    MissingBitmagnetTable {
        /// Name of the missing table.
        table: &'static str,
    },

    /// Encountered an unrecognized `torrents.files_status` enum label in PostgreSQL (maps to exit `1`).
    #[error("unknown bitmagnet files_status enum label `{0}`")]
    UnknownFilesStatus(String),

    /// PostgreSQL returned an unexpected or unparseable server metadata response (maps to exit `1`).
    #[error("invalid PostgreSQL server response: {0}")]
    InvalidServerResponse(String),

    /// Temporary partitioned spill file failed magic, kind, or record framing validation (maps to exit `1`).
    #[error("corrupt partitioned spill file: {0}")]
    SpillCorrupt(String),
}

impl ImportError {
    /// Returns the numeric process exit code for this error:
    /// `0` for stdout [`Self::BrokenPipe`], `2` for CLI/config/`sslmode`/client-cert/DSN/port
    /// usage errors, and `1` for runtime/store/I/O errors (including non-stdout `Io(BrokenPipe)`).
    #[must_use]
    pub const fn exit_code_u8(&self) -> u8 {
        match self {
            Self::BrokenPipe => 0,
            Self::Usage(_)
            | Self::Config(_)
            | Self::InvalidResumeHash(_)
            | Self::InvalidPgPort(_)
            | Self::UnsupportedSslMode(_)
            | Self::UnsupportedClientCert(_)
            | Self::InvalidDsn(_)
            | Self::InvalidTempDir(_) => 2,
            Self::Store(_)
            | Self::Io(_)
            | Self::TaskJoin(_)
            | Self::SerializeJson(_)
            | Self::Postgres(_)
            | Self::Tls(_)
            | Self::CtidRequiresPg14 { .. }
            | Self::MissingBitmagnetTable { .. }
            | Self::UnknownFilesStatus(_)
            | Self::InvalidServerResponse(_)
            | Self::SpillCorrupt(_) => 1,
        }
    }

    /// Maps this error to a [`std::process::ExitCode`].
    #[must_use = "returns the mapped process exit code"]
    pub fn exit_code(&self) -> ExitCode {
        ExitCode::from(self.exit_code_u8())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_code_mapping_distinguishes_usage_from_runtime_errors() {
        let usage_errors = [
            ImportError::Usage("bad flags".to_owned()),
            ImportError::InvalidPgPort("0".to_owned()),
            ImportError::UnsupportedSslMode("allow".to_owned()),
            ImportError::UnsupportedClientCert("PGSSLCERT".to_owned()),
            ImportError::InvalidDsn("empty".to_owned()),
            ImportError::InvalidTempDir("/data/derived".to_owned()),
            ImportError::InvalidResumeHash(HexParseError::InvalidLength {
                expected: 40,
                actual: 4,
            }),
            ImportError::Config(ConfigError::InvalidIntegerField {
                field: "test",
                reason: "bad".to_owned(),
            }),
        ];
        for err in usage_errors {
            assert_eq!(err.exit_code_u8(), 2, "expected exit code 2 for {err}");
            assert_eq!(err.exit_code(), ExitCode::from(2));
        }

        let runtime_errors = [
            ImportError::Store(StoreError::InvalidRecord("bad")),
            ImportError::Io(io::Error::other("disk error")),
            ImportError::SerializeJson(serde_json::from_str::<u32>("bad").unwrap_err()),
            ImportError::Tls("bad cert".to_owned()),
            ImportError::CtidRequiresPg14 {
                version_num: 139_999,
            },
            ImportError::MissingBitmagnetTable { table: "torrents" },
            ImportError::UnknownFilesStatus("bogus".to_owned()),
            ImportError::InvalidServerResponse("bad server_version_num".to_owned()),
            ImportError::SpillCorrupt("bad magic".to_owned()),
        ];
        for err in runtime_errors {
            assert_eq!(err.exit_code_u8(), 1, "expected exit code 1 for {err}");
            assert_eq!(err.exit_code(), ExitCode::from(1));
        }

        assert_eq!(ImportError::BrokenPipe.exit_code_u8(), 0);
        assert_eq!(
            ImportError::Io(io::Error::new(io::ErrorKind::BrokenPipe, "pipe closed"))
                .exit_code_u8(),
            1
        );
    }
}
