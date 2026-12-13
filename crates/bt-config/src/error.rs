use thiserror::Error;

/// Structured error returned when loading, parsing, or validating configuration fails.
#[derive(Debug, Error)]
pub enum ConfigError {
    /// Invalid storage path (empty, whitespace-only, or containing interior NUL).
    #[error("invalid storage path for `{field}`: {reason}")]
    InvalidStoragePath { field: &'static str, reason: String },

    /// Conflicting storage paths (equal, nested, or overlapping after lexical normalization).
    #[error("storage paths conflict: {reason}")]
    StoragePathConflict { reason: String },

    /// Invalid integer field value (zero, out of range, or non-power-of-two).
    #[error("invalid integer field `{field}`: {reason}")]
    InvalidIntegerField { field: &'static str, reason: String },

    /// Invalid floating-point field value (non-finite or out of domain).
    #[error("invalid float field `{field}`: {reason}")]
    InvalidFloatField { field: &'static str, reason: String },

    /// Unrecognized numeric enum value.
    #[error("invalid enum value {value} for `{field}`")]
    InvalidEnumValue { field: &'static str, value: i32 },

    /// Invalid socket address string.
    #[error("invalid network address for `{field}`: {reason}")]
    InvalidAddress { field: &'static str, reason: String },

    /// Malformed DHT bootstrap node entry.
    #[error("invalid bootstrap node `{value}`: {reason}")]
    InvalidBootstrapNode { value: String, reason: String },

    /// Invalid Unix domain socket path.
    #[error("invalid unix socket path `{field}`: {reason}")]
    InvalidUnixSocketPath { field: &'static str, reason: String },

    /// Cross-field or structural configuration constraint violation.
    #[error("invalid configuration constraint: {0}")]
    InvalidConstraint(String),
}
