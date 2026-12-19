use std::path::PathBuf;

use thiserror::Error;

/// Structured error returned when loading, parsing, or validating configuration fails.
#[derive(Debug, Error)]
pub enum ConfigError {
    /// Underlying filesystem I/O error while reading a configuration file.
    #[error("failed to read config file '{}': {source}", path.display())]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    /// Config path points to a directory rather than a regular file.
    #[error("config path '{}' is a directory", path.display())]
    IsDirectory { path: PathBuf },

    /// Config file exceeds the bounded read limit.
    #[error(
        "config file '{}' exceeds maximum allowed size of {max_bytes} bytes",
        path.display()
    )]
    FileTooLarge { path: PathBuf, max_bytes: usize },

    /// Config file bytes are not valid UTF-8.
    #[error("config file '{}' is not valid UTF-8: {source}", path.display())]
    InvalidUtf8 {
        path: PathBuf,
        #[source]
        source: std::str::Utf8Error,
    },

    /// Config input begins with a UTF-8 byte order mark (`\u{FEFF}`).
    #[error("config input starts with a UTF-8 BOM (\\u{{FEFF}}), which is not permitted")]
    Utf8Bom,

    /// Textproto syntax, type, or field-name parsing error.
    #[error("failed to parse textproto config: {0}")]
    TextFormatParse(#[from] prost_reflect::text_format::ParseError),

    /// Unknown protobuf field encountered after decoding.
    #[error("unknown field #{field_number} in protobuf message '{message}'")]
    UnknownField { message: String, field_number: u32 },

    /// Embedded protobuf descriptor pool error.
    #[error("protobuf descriptor error: {0}")]
    Descriptor(String),

    /// Dynamic-to-typed protobuf transcoding failure.
    #[error("failed to transcode config message: {0}")]
    Transcode(#[from] prost::DecodeError),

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

    /// Invalid static web UI directory path.
    #[error("invalid web UI directory: {reason}")]
    InvalidWebUiDir { reason: String },

    /// Cross-field or structural configuration constraint violation.
    #[error("invalid configuration constraint: {0}")]
    InvalidConstraint(String),
}
