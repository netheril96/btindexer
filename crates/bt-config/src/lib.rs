#![forbid(unsafe_code)]

use std::sync::LazyLock;

use prost_reflect::{DescriptorError, DescriptorPool, MessageDescriptor};

pub mod error;
pub mod hardware;
pub mod loader;
pub mod path_safety;
pub mod rate_limit;
pub mod resolved;

pub use error::ConfigError;
pub use hardware::{
    AutoDefaults, DEFAULT_CPU_COUNT, DEFAULT_RAM_BYTES, HostProbe, HostResources, ProbeWarning,
    StorageKind, StorageRole, SysHostProbe, linux_dev_major_minor, parse_cgroup_v1_cpu_quota,
    parse_cgroup_v1_memory_limit, parse_cgroup_v2_cpu_max, parse_cgroup_v2_memory_limit,
    parse_proc_meminfo, parse_rotational,
};
pub use loader::{
    CONFIG_ENV_VAR, ConfigSource, DEFAULT_CONFIG_FILENAME, LoadOutcome, MAX_CONFIG_BYTES,
    SYSTEM_CONFIG_PATH, default_config_candidates, default_config_candidates_with_system,
    load_from_file, load_from_file_with_probe, load_from_str, load_from_str_with_probe,
    load_with_default_paths, load_with_default_paths_and_probe,
};
pub use resolved::{
    AdmissionDecision, AdmissionRejection, ApiConfigResolved, ApiListeners, BackoffMultiplier,
    BackoffPolicy, BootstrapNode,
    BootstrapNodeKind, CrawlerConfigResolved, DEFAULT_BOOTSTRAP_NODES, DEFAULT_DATA_DIR,
    DEFAULT_DHT_PORT, DEFAULT_MAX_CONCURRENT_SEARCHES, DEFAULT_MAX_PERSISTED_NODES_CAP,
    DEFAULT_METADATA_SIZE_BYTES, DEFAULT_PERSISTED_NODES_FILENAME, DEFAULT_SCAN_CHUNK_SIZE,
    DEFAULT_SEARCH_COMMIT_BATCH_SIZE, DEFAULT_SEARCH_COMMIT_INTERVAL_SECS,
    DEFAULT_SEARCH_HYDRATION_BATCH_SIZE, DEFAULT_SEARCH_INDEX_DIRNAME,
    DEFAULT_SEARCH_MAX_INDEXED_FILE_TOKENS, DEFAULT_SEARCH_MAX_INDEXED_NAME_TOKENS,
    DEFAULT_SEARCH_MAX_RANKED_LIMIT, DEFAULT_SEARCH_MAX_TOKEN_BYTES, DEFAULT_SEARCH_NAME_BOOST,
    DEFAULT_SEARCH_RANKED_LIMIT, DEFAULT_SEARCH_REBUILD_COMMIT_BATCH_SIZE,
    DEFAULT_UNIX_SOCKET_MODE, DhtConfigResolved, FilterConfigResolved, FjallConfigResolved,
    IpFamilies, Ipv4DhtEndpoint, Ipv6DhtEndpoint, LogLevel, LoggingConfigResolved,
    MAX_FILES_PER_TORRENT_CAP, MAX_MEMORY_MB, MAX_METADATA_SIZE_BYTES,
    MAX_PERSISTED_NODES_PER_FAMILY, MAX_SEARCH_COMMIT_BATCH_SIZE, MAX_SEARCH_COMMIT_INTERVAL_SECS,
    MAX_SEARCH_HYDRATION_BATCH_SIZE, MAX_SEARCH_INDEXED_TOKENS, MAX_SEARCH_MERGE_THREADS,
    MAX_SEARCH_NAME_BOOST, MAX_SEARCH_RANKED_LIMIT_CAP, MAX_SEARCH_REBUILD_COMMIT_BATCH_SIZE,
    MAX_SEARCH_TOKEN_BYTES, MAX_SEARCH_WRITER_MEMORY_MB, MAX_UNIX_SOCKET_PATH_BYTES,
    MAX_VIRTUAL_NODES_PER_FAMILY, MIN_METADATA_SIZE_BYTES, MIN_SEARCH_COMMIT_BATCH_SIZE,
    MIN_SEARCH_COMMIT_INTERVAL_SECS, MIN_SEARCH_HYDRATION_BATCH_SIZE, MIN_SEARCH_INDEXED_TOKENS,
    MIN_SEARCH_MERGE_THREADS, MIN_SEARCH_RANKED_LIMIT, MIN_SEARCH_REBUILD_COMMIT_BATCH_SIZE,
    MIN_SEARCH_TOKEN_BYTES, MIN_SEARCH_WRITER_MEMORY_MB, MemorySizeMb, MetadataSizeLimit,
    MetainfoConfigResolved, NodePersistenceConfig, PeerTransports, PositiveF64, RateLimit,
    ResolvedConfig, SearchConfigResolved, SearchIndexConfigResolved, SqliteConfigResolved,
    SqlitePageSize, SqliteSynchronous, StorageConfigResolved, TcpTransportConfig,
    TriageCacheConfigResolved, UnixSocketConfig, UnixSocketMode, UnixSocketPath,
    UtpTransportConfig, WebUiDir, collect_protected_runtime_paths, is_same_or_descendant,
    resolve_storage_paths, resolve_with_resources, validate_web_ui_dir_no_storage_overlap,
};

/// Generated protobuf types for `btindexer.config.v1`.
#[allow(clippy::all, clippy::pedantic)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/btindexer.config.v1.rs"));
}

const FILE_DESCRIPTOR_SET: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/file_descriptor_set.bin"));

static DESCRIPTOR_POOL: LazyLock<Result<DescriptorPool, DescriptorError>> =
    LazyLock::new(|| DescriptorPool::decode(FILE_DESCRIPTOR_SET));

/// Returns the cached protobuf [`DescriptorPool`] compiled at build time.
///
/// # Errors
///
/// Returns a [`DescriptorError`] if the embedded `FileDescriptorSet` fails to decode.
pub fn descriptor_pool() -> Result<&'static DescriptorPool, &'static DescriptorError> {
    DESCRIPTOR_POOL.as_ref()
}

/// Returns the [`MessageDescriptor`] for `btindexer.config.v1.Config`, if available.
#[must_use]
pub fn config_descriptor() -> Option<MessageDescriptor> {
    descriptor_pool()
        .ok()
        .and_then(|pool| pool.get_message_by_name("btindexer.config.v1.Config"))
}

/// Returns the current Unix timestamp in seconds, clamping pre-epoch system clocks to `0`.
#[must_use]
pub fn current_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn descriptor_pool_decodes_cleanly() {
        let pool = descriptor_pool().expect("embedded FileDescriptorSet should decode cleanly");
        assert!(
            pool.get_file_by_name("config.proto").is_some(),
            "config.proto should be present in descriptor pool"
        );
    }

    #[test]
    fn config_and_all_nested_descriptors_exist() {
        let pool = descriptor_pool().expect("embedded FileDescriptorSet should decode cleanly");

        let root = config_descriptor().expect("btindexer.config.v1.Config descriptor should exist");
        assert_eq!(root.full_name(), "btindexer.config.v1.Config");

        let expected_messages = [
            "btindexer.config.v1.Config",
            "btindexer.config.v1.StorageConfig",
            "btindexer.config.v1.SqliteConfig",
            "btindexer.config.v1.FjallConfig",
            "btindexer.config.v1.TriageCacheConfig",
            "btindexer.config.v1.RateLimitConfig",
            "btindexer.config.v1.DhtConfig",
            "btindexer.config.v1.MetainfoConfig",
            "btindexer.config.v1.BackoffConfig",
            "btindexer.config.v1.FilterConfig",
            "btindexer.config.v1.CrawlerConfig",
            "btindexer.config.v1.ApiConfig",
            "btindexer.config.v1.LoggingConfig",
            "btindexer.config.v1.SearchConfig",
        ];
        for name in expected_messages {
            assert!(
                pool.get_message_by_name(name).is_some(),
                "missing expected message descriptor: {name}"
            );
        }

        let expected_enums = [
            (
                "btindexer.config.v1.SqliteConfig.Synchronous",
                &["SYNCHRONOUS_UNSPECIFIED", "NORMAL", "FULL"][..],
            ),
            (
                "btindexer.config.v1.LoggingConfig.Level",
                &[
                    "LEVEL_UNSPECIFIED",
                    "ERROR",
                    "WARN",
                    "INFO",
                    "DEBUG",
                    "TRACE",
                ][..],
            ),
        ];
        for (enum_name, expected_values) in expected_enums {
            let enum_desc = pool
                .get_enum_by_name(enum_name)
                .unwrap_or_else(|| panic!("missing expected enum descriptor: {enum_name}"));
            for value_name in expected_values {
                assert!(
                    enum_desc.get_value_by_name(value_name).is_some(),
                    "missing enum value {value_name} in {enum_name}"
                );
            }
        }
    }

    #[test]
    fn config_schema_fields_and_optional_presence_match_contract() {
        let pool = descriptor_pool().expect("descriptor pool should decode");

        let sqlite = pool
            .get_message_by_name("btindexer.config.v1.SqliteConfig")
            .expect("SqliteConfig exists");
        let page_size = sqlite
            .get_field_by_name("page_size")
            .expect("SqliteConfig.page_size exists");
        assert!(
            page_size.supports_presence(),
            "SqliteConfig.page_size must track field presence via proto3 optional"
        );
        let synchronous = sqlite
            .get_field_by_name("synchronous")
            .expect("SqliteConfig.synchronous exists");
        assert!(synchronous.kind().as_enum().is_some());

        let filter = pool
            .get_message_by_name("btindexer.config.v1.FilterConfig")
            .expect("FilterConfig exists");
        for opt_field in [
            "max_files_per_torrent",
            "min_name_length",
            "min_total_size_bytes",
        ] {
            let f = filter
                .get_field_by_name(opt_field)
                .unwrap_or_else(|| panic!("FilterConfig.{opt_field} exists"));
            assert!(
                f.supports_presence(),
                "FilterConfig.{opt_field} must be proto3 optional to distinguish omitted vs 0"
            );
        }

        let rate_limit = pool
            .get_message_by_name("btindexer.config.v1.RateLimitConfig")
            .expect("RateLimitConfig exists");
        for opt_field in ["rps", "burst"] {
            let f = rate_limit
                .get_field_by_name(opt_field)
                .unwrap_or_else(|| panic!("RateLimitConfig.{opt_field} exists"));
            assert!(
                f.supports_presence(),
                "RateLimitConfig.{opt_field} must be proto3 optional for partial overrides"
            );
        }

        let dht = pool
            .get_message_by_name("btindexer.config.v1.DhtConfig")
            .expect("DhtConfig exists");
        for opt_field in ["persisted_nodes_path", "max_persisted_nodes_per_family"] {
            let f = dht
                .get_field_by_name(opt_field)
                .unwrap_or_else(|| panic!("DhtConfig.{opt_field} exists"));
            assert!(
                f.supports_presence(),
                "DhtConfig.{opt_field} must be proto3 optional to distinguish omitted vs default/zero"
            );
        }

        let disable_booleans = [
            ("btindexer.config.v1.DhtConfig", "disable_ipv4"),
            ("btindexer.config.v1.DhtConfig", "disable_ipv6"),
            ("btindexer.config.v1.DhtConfig", "disable_bep42"),
            (
                "btindexer.config.v1.DhtConfig",
                "disable_default_bootstrap_nodes",
            ),
            (
                "btindexer.config.v1.DhtConfig",
                "disable_incoming_announce_harvesting",
            ),
            ("btindexer.config.v1.DhtConfig", "disable_node_persistence"),
            ("btindexer.config.v1.MetainfoConfig", "disable_tcp"),
            ("btindexer.config.v1.MetainfoConfig", "disable_utp"),
            (
                "btindexer.config.v1.FilterConfig",
                "disable_bep47_padding_filter",
            ),
            ("btindexer.config.v1.ApiConfig", "disable_api"),
            ("btindexer.config.v1.SearchConfig", "disable_search_index"),
        ];
        for (msg_name, field_name) in disable_booleans {
            let msg = pool
                .get_message_by_name(msg_name)
                .unwrap_or_else(|| panic!("missing message {msg_name}"));
            let field = msg
                .get_field_by_name(field_name)
                .unwrap_or_else(|| panic!("missing {msg_name}.{field_name}"));
            assert_eq!(
                field.kind(),
                prost_reflect::Kind::Bool,
                "{msg_name}.{field_name} must be bool"
            );
        }

        let config = proto::Config::default();
        assert_eq!(prost::Message::encoded_len(&config), 0);
    }

    #[test]
    fn api_config_web_ui_dir_tracks_optional_presence() {
        let pool = descriptor_pool().expect("descriptor pool should decode");
        let api = pool
            .get_message_by_name("btindexer.config.v1.ApiConfig")
            .expect("ApiConfig exists");
        let web_ui_dir = api
            .get_field_by_name("web_ui_dir")
            .expect("ApiConfig.web_ui_dir exists");
        assert!(
            web_ui_dir.supports_presence(),
            "ApiConfig.web_ui_dir must track field presence via proto3 optional"
        );
        assert_eq!(web_ui_dir.kind(), prost_reflect::Kind::String);
    }

    #[test]
    fn search_config_schema_fields_track_optional_presence() {
        let pool = descriptor_pool().expect("descriptor pool should decode");
        let storage_msg = pool
            .get_message_by_name("btindexer.config.v1.StorageConfig")
            .expect("StorageConfig exists");
        assert!(
            storage_msg
                .get_field_by_name("search_index_dir")
                .expect("StorageConfig.search_index_dir exists")
                .supports_presence()
        );

        let search_msg = pool
            .get_message_by_name("btindexer.config.v1.SearchConfig")
            .expect("SearchConfig exists");
        for opt_field in [
            "writer_memory_mb",
            "merge_threads",
            "commit_batch_size",
            "commit_interval_secs",
            "rebuild_commit_batch_size",
            "max_indexed_name_tokens",
            "max_indexed_file_tokens",
            "max_token_bytes",
            "name_boost",
            "default_ranked_limit",
            "max_ranked_limit",
            "hydration_batch_size",
        ] {
            let f = search_msg
                .get_field_by_name(opt_field)
                .unwrap_or_else(|| panic!("SearchConfig.{opt_field} exists"));
            assert!(
                f.supports_presence(),
                "SearchConfig.{opt_field} must be proto3 optional"
            );
        }
    }

    #[test]
    fn static_proto_files_are_valid_utf8_without_bom() {
        let proto_files = [
            (
                "proto/config.proto",
                include_bytes!("../../../proto/config.proto").as_slice(),
            ),
            (
                "proto/dht_nodes.proto",
                include_bytes!("../../../proto/dht_nodes.proto").as_slice(),
            ),
            (
                "proto/metadata.proto",
                include_bytes!("../../../proto/metadata.proto").as_slice(),
            ),
        ];

        for (name, bytes) in proto_files {
            assert!(
                !bytes.starts_with(&[0xEF, 0xBB, 0xBF]),
                "{name} must not start with a UTF-8 BOM"
            );
            let text = std::str::from_utf8(bytes)
                .unwrap_or_else(|err| panic!("{name} must be valid UTF-8: {err}"));
            assert!(
                !text.contains('\r'),
                "{name} should use LF line endings, not CRLF"
            );
        }
    }
}
