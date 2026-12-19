mod network;
mod paths;
mod proto;
mod search_api;
mod storage;
mod types;

#[cfg(test)]
mod tests;

use std::path::PathBuf;

use crate::error::ConfigError;
use crate::hardware::{AutoDefaults, HostResources};
use crate::proto as pb;

pub use network::{
    BootstrapNode, BootstrapNodeKind, CrawlerConfigResolved, DEFAULT_BOOTSTRAP_NODES,
    DEFAULT_DHT_PORT, DEFAULT_MAX_PERSISTED_NODES_CAP, DEFAULT_PERSISTED_NODES_FILENAME,
    DEFAULT_TCP_CONNECT_TIMEOUT_MS, DEFAULT_UTP_CONNECT_TIMEOUT_MS, DhtConfigResolved,
    FilterConfigResolved, IpFamilies, Ipv4DhtEndpoint, Ipv6DhtEndpoint, MAX_FILES_PER_TORRENT_CAP,
    MAX_PERSISTED_NODES_PER_FAMILY, MAX_VIRTUAL_NODES_PER_FAMILY, MetainfoConfigResolved,
    NodePersistenceConfig, PeerTransports, TcpTransportConfig, UtpTransportConfig,
};
pub use paths::{
    DEFAULT_DATA_DIR, DEFAULT_SEARCH_INDEX_DIRNAME, collect_protected_runtime_paths,
    is_same_or_descendant, validate_web_ui_dir_no_storage_overlap,
};
pub use search_api::{
    ApiConfigResolved, ApiListeners, DEFAULT_MAX_CONCURRENT_SEARCHES, DEFAULT_SCAN_CHUNK_SIZE,
    DEFAULT_SEARCH_COMMIT_BATCH_SIZE, DEFAULT_SEARCH_COMMIT_INTERVAL_SECS,
    DEFAULT_SEARCH_HYDRATION_BATCH_SIZE, DEFAULT_SEARCH_MAX_INDEXED_FILE_TOKENS,
    DEFAULT_SEARCH_MAX_INDEXED_NAME_TOKENS, DEFAULT_SEARCH_MAX_RANKED_LIMIT,
    DEFAULT_SEARCH_MAX_TOKEN_BYTES, DEFAULT_SEARCH_NAME_BOOST, DEFAULT_SEARCH_RANKED_LIMIT,
    DEFAULT_SEARCH_REBUILD_COMMIT_BATCH_SIZE, DEFAULT_UNIX_SOCKET_MODE, LoggingConfigResolved,
    MAX_SEARCH_COMMIT_BATCH_SIZE, MAX_SEARCH_COMMIT_INTERVAL_SECS,
    MAX_SEARCH_HYDRATION_BATCH_SIZE, MAX_SEARCH_INDEXED_TOKENS, MAX_SEARCH_MERGE_THREADS,
    MAX_SEARCH_NAME_BOOST, MAX_SEARCH_RANKED_LIMIT_CAP, MAX_SEARCH_REBUILD_COMMIT_BATCH_SIZE,
    MAX_SEARCH_TOKEN_BYTES, MAX_SEARCH_WRITER_MEMORY_MB, MAX_UNIX_SOCKET_PATH_BYTES,
    MIN_SEARCH_COMMIT_BATCH_SIZE, MIN_SEARCH_COMMIT_INTERVAL_SECS,
    MIN_SEARCH_HYDRATION_BATCH_SIZE, MIN_SEARCH_INDEXED_TOKENS, MIN_SEARCH_MERGE_THREADS,
    MIN_SEARCH_RANKED_LIMIT, MIN_SEARCH_REBUILD_COMMIT_BATCH_SIZE, MIN_SEARCH_TOKEN_BYTES,
    MIN_SEARCH_WRITER_MEMORY_MB, SearchConfigResolved, SearchIndexConfigResolved, UnixSocketConfig,
    UnixSocketMode, UnixSocketPath, WebUiDir,
};
pub use storage::{
    FjallConfigResolved, SqliteConfigResolved, SqlitePageSize, SqliteSynchronous,
    StorageConfigResolved, TriageCacheConfigResolved,
};
pub use types::{
    AdmissionDecision, AdmissionRejection, BackoffMultiplier, BackoffPolicy,
    DEFAULT_METADATA_SIZE_BYTES, LogLevel, MAX_MEMORY_MB, MAX_METADATA_SIZE_BYTES,
    MIN_METADATA_SIZE_BYTES, MemorySizeMb, MetadataSizeLimit, PositiveF64, RateLimit,
};

/// Complete validated and auto-tuned configuration with compile-time invariants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedConfig {
    pub storage: StorageConfigResolved,
    pub dht: DhtConfigResolved,
    pub metainfo: MetainfoConfigResolved,
    pub crawler: CrawlerConfigResolved,
    pub api: ApiConfigResolved,
    pub logging: LoggingConfigResolved,
    pub search: SearchConfigResolved,
}

/// Resolves and validates `(metadata_db_path, derived_dir, search_index_dir)` from raw protobuf
/// storage fields without requiring host probing, so the caller can probe the actual target
/// filesystems first.
///
/// # Errors
///
/// Returns [`ConfigError::InvalidStoragePath`] or [`ConfigError::StoragePathConflict`] if any
/// storage path is empty, contains interior NUL, or conflicts after lexical normalization.
pub fn resolve_storage_paths(
    raw: &pb::Config,
) -> Result<(PathBuf, PathBuf, PathBuf), ConfigError> {
    let (_data_dir, metadata_db_path, derived_dir, search_index_dir) =
        paths::validate_and_resolve_storage_paths(raw.storage.as_ref())?;
    Ok((metadata_db_path, derived_dir, search_index_dir))
}

/// Resolves and validates a raw [`pb::Config`] against probed [`HostResources`].
///
/// # Errors
///
/// Returns [`ConfigError`] on any invalid field, unknown enum, missing constraint, or conflict.
pub fn resolve_with_resources(
    raw: &pb::Config,
    host: &HostResources,
) -> Result<ResolvedConfig, ConfigError> {
    let auto = AutoDefaults::compute(host);
    let storage = storage::resolve_storage(raw.storage.as_ref(), &auto)?;
    let dht = network::resolve_dht(raw.dht.as_ref(), &storage.data_dir)?;
    let metainfo = network::resolve_metainfo(raw.metainfo.as_ref())?;
    let crawler = network::resolve_crawler(raw.crawler.as_ref())?;
    let api = search_api::resolve_api(raw.api.as_ref())?;
    let logging = search_api::resolve_logging(raw.logging.as_ref())?;
    let search = search_api::resolve_search(raw.search.as_ref(), &auto)?;

    paths::validate_cross_subsystem_paths(&storage, &dht, &api)?;
    if let ApiConfigResolved::Enabled {
        web_ui_dir: Some(ref web_ui_dir),
        ..
    } = api
    {
        validate_web_ui_dir_no_storage_overlap(web_ui_dir.as_path(), &storage, &dht, &api)?;
    }

    Ok(ResolvedConfig {
        storage,
        dht,
        metainfo,
        crawler,
        api,
        logging,
        search,
    })
}
