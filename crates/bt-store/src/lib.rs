#![forbid(unsafe_code)]
//! Crash-safe SQLite permanent metadata store, Fjall derived LSM, and S3-FIFO triage cache.

pub mod derived;
pub mod error;
pub mod sqlite;
pub mod types;

pub use derived::{
    CommittedTorrentIndex, DERIVED_SCHEMA_VERSION, DerivedStore, KEYSPACE_DHT_HASH_TO_ID,
    KEYSPACE_META, KEYSPACE_SWARM_STATS, KEYSPACE_TRIAGE_STATE, META_KEY_LAST_INDEXED_ID,
    META_KEY_SCHEMA_VERSION,
};
pub use error::StoreError;
pub use sqlite::{
    CURRENT_SCHEMA_VERSION, MetadataDbStats, PreparedAppend, SqliteMetadataReader,
    SqliteMetadataStore, WalCheckpointStats,
};
pub use types::{
    MAX_DECOMPRESSED_FILES_BYTES, NewTorrentRecord, RawScannedRow, SWARM_STATS_ENCODED_LEN,
    StoredFilesLayout, StoredTorrent, SwarmStats, TRIAGE_RECORD_ENCODED_LEN, TorrentFlags,
    TorrentId, TriageRecord, ZSTD_WINDOW_LOG_MAX, apply_passive_delta, compress_files,
    compute_next_retry, decay_activity, decompress_files,
};
