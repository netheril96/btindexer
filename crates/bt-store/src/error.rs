//! Error types for `bt-store` domain validation, codecs, and storage operations.

use std::io;
use std::path::PathBuf;

use bt_protocol::metadata_proto::MetadataProtoError;

/// Structured error returned by `bt-store` domain types, codecs, and storage operations.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// Input record failed domain validation before persistence.
    #[error("invalid torrent record: {0}")]
    InvalidRecord(&'static str),

    /// Integer value is outside the allowed signed SQLite `i64` storage range.
    #[error("integer out of storage range for `{field}`: {value}")]
    IntegerRange {
        /// Name of the out-of-range field or value.
        field: &'static str,
        /// Stringified out-of-range value.
        value: String,
    },

    /// Persisted permanent metadata row failed structural or flag consistency invariants.
    #[error("corrupt permanent metadata row: {0}")]
    CorruptRow(String),

    /// Disposable derived state failed structural, schema, or fixed-width codec invariants.
    #[error("corrupt derived store state: {0}")]
    DerivedCorrupt(String),

    /// Compressing `TorrentFiles` with zstd failed.
    #[error("zstd compression failed: {0}")]
    Compression(#[source] io::Error),

    /// Decompressing `files_zstd` failed (corrupt frame, oversized window, or trailing bytes).
    #[error("zstd decompression failed: {0}")]
    Decompression(String),

    /// Decompressed `files_zstd` payload exceeded [`crate::MAX_DECOMPRESSED_FILES_BYTES`].
    #[error("decompressed files payload exceeded maximum of {max_bytes} bytes")]
    DecompressedTooLarge {
        /// Configured hard byte limit.
        max_bytes: usize,
    },

    /// Protobuf encoding/decoding of `TorrentFiles` failed.
    #[error("metadata protobuf error: {0}")]
    MetadataProto(#[from] MetadataProtoError),

    /// Underlying SQLite database error.
    #[error("SQLite storage error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    /// Underlying Fjall derived-index storage error.
    #[error("Fjall derived storage error: {0}")]
    Fjall(#[from] fjall::Error),

    /// Persisted SQLite schema version (`PRAGMA user_version`) is incompatible.
    #[error("unsupported metadata schema version {found} (supported: {supported})")]
    UnsupportedSchemaVersion {
        /// Found schema version in `PRAGMA user_version`.
        found: i32,
        /// Supported schema version.
        supported: i32,
    },

    /// Required permanent database or target file does not exist.
    #[error("storage file not found: '{}'", .0.display())]
    NotFound(PathBuf),

    /// Disposable derived directory does not exist or is uninitialized (non-creating offline path).
    #[error("derived store directory missing or uninitialized: '{}'", .0.display())]
    DerivedMissing(PathBuf),

    /// Store lock file is already held by another active `TorrentStore` or `rebuild_derived`.
    #[error("store lock already held at '{}'", .0.display())]
    StoreLocked(PathBuf),

    /// Derived store `last_indexed_id` exceeds permanent SQLite `MAX(id)`.
    #[error(
        "derived store is ahead of permanent metadata (derived_id={derived_id} > sqlite_max_id={sqlite_max_id})"
    )]
    DerivedAheadOfMetadata {
        /// Highest indexed torrent ID recorded in Fjall `meta["last_indexed_id"]`.
        derived_id: u64,
        /// Highest torrent ID present in permanent SQLite `metadata.db`.
        sqlite_max_id: u64,
    },

    /// `rebuild_derived` rejected an unsafe or overlapping target directory before touching disk.
    #[error("unsafe rebuild_derived target path: {0}")]
    UnsafeRebuildPath(String),

    /// Configured storage path is empty, a directory where a file was expected, or otherwise invalid.
    #[error("invalid storage path: '{}'", .0.display())]
    InvalidPath(PathBuf),

    /// Underlying filesystem or stream I/O error.
    #[error("storage I/O error: {0}")]
    Io(#[from] io::Error),

    /// Operation was cancelled via an active cancellation token.
    #[error("operation cancelled")]
    Cancelled,
}
