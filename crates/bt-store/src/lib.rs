#![forbid(unsafe_code)]
//! Crash-safe SQLite permanent metadata store, Fjall derived LSM, and S3-FIFO triage cache.

pub mod bulk;
pub mod derived;
pub mod error;
pub mod prewarm;
pub mod sqlite;
pub mod stats_buffer;
pub mod store;
pub mod triage_cache;
pub mod types;

pub use bulk::{BulkFinalizeReport, BulkOpenReport, DeferredBulkStore};
pub use derived::{
    CommittedTorrentIndex, DERIVED_SCHEMA_VERSION, DerivedStore, KEYSPACE_DHT_HASH_TO_ID,
    KEYSPACE_META, KEYSPACE_SWARM_STATS, KEYSPACE_TRIAGE_STATE, META_KEY_LAST_INDEXED_ID,
    META_KEY_SCHEMA_VERSION,
};
pub use error::StoreError;
pub use prewarm::{
    DerivedPrewarmConfig, PrewarmCancellation, PrewarmOutcome, PrewarmReport,
};
pub use sqlite::{
    BackfillCancellation, BackfillOutcome, CURRENT_SCHEMA_VERSION, MetadataDbStats, PreparedAppend,
    SqliteMetadataReader, SqliteMetadataStore, WalCheckpointStats,
};
pub use stats_buffer::{
    MAX_DIRTY_STATS_ENTRIES, STATS_FLUSH_HIGH_WATER_PERCENT, SwarmStatsBackend, SwarmStatsBuffer,
};
pub use store::{
    OpenReport, PersistBatchOutcome, ReadOnlyLookupStore, RebuildStats, StoreLock, StoreStats,
    TorrentStore, TorrentWithStats, TriageDecision, inspect_derived_watermark, lookup_offline_v1,
    lookup_offline_v2, rebuild_derived, validate_spool_parent_dir,
};
pub use triage_cache::{
    ClaimOutcome, MIN_TRIAGE_CACHE_ENTRIES, TRIAGE_CACHE_BYTES_PER_ENTRY, Tier1Lookup, TriageCache,
};
pub use types::{
    MAX_DECOMPRESSED_FILES_BYTES, NewTorrentRecord, RawScannedRow, SWARM_STATS_ENCODED_LEN,
    StoredFilesLayout, StoredTorrent, SwarmStats, TRIAGE_RECORD_ENCODED_LEN, TorrentFlags,
    TorrentId, TriageRecord, ZSTD_WINDOW_LOG_MAX, apply_passive_delta, compress_files,
    compute_next_retry, decay_activity, decompress_files,
};
