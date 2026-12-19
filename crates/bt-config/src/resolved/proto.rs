use std::time::Duration;

use crate::proto;

use super::ResolvedConfig;
use super::network::{
    CrawlerConfigResolved, DhtConfigResolved, IpFamilies, MetainfoConfigResolved,
    NodePersistenceConfig, PeerTransports,
};
use super::search_api::{
    ApiConfigResolved, ApiListeners, LoggingConfigResolved, SearchConfigResolved,
};
use super::storage::{SqliteSynchronous, StorageConfigResolved};
use super::types::{BackoffPolicy, LogLevel, RateLimit};

impl SqliteSynchronous {
    const fn to_proto_i32(self) -> i32 {
        match self {
            Self::Normal => proto::sqlite_config::Synchronous::Normal as i32,
            Self::Full => proto::sqlite_config::Synchronous::Full as i32,
        }
    }
}

impl LogLevel {
    const fn to_proto_i32(self) -> i32 {
        match self {
            Self::Error => proto::logging_config::Level::Error as i32,
            Self::Warn => proto::logging_config::Level::Warn as i32,
            Self::Info => proto::logging_config::Level::Info as i32,
            Self::Debug => proto::logging_config::Level::Debug as i32,
            Self::Trace => proto::logging_config::Level::Trace as i32,
        }
    }
}

impl RateLimit {
    fn to_proto(self) -> proto::RateLimitConfig {
        proto::RateLimitConfig {
            rps: Some(self.rps().get()),
            burst: Some(self.burst().get()),
        }
    }
}

impl BackoffPolicy {
    fn to_proto(self) -> proto::BackoffConfig {
        proto::BackoffConfig {
            initial_delay_secs: Some(duration_secs_u32(self.initial_delay())),
            max_delay_secs: Some(duration_secs_u32(self.max_delay())),
            multiplier: Some(self.multiplier().get()),
            max_retries: Some(self.max_retries().get()),
        }
    }
}

impl ResolvedConfig {
    /// Converts this resolved configuration back into a fully populated [`proto::Config`] where
    /// every resolved and auto-tuned value is emitted explicitly.
    #[must_use]
    pub fn to_proto(&self) -> proto::Config {
        proto::Config {
            storage: Some(self.storage.to_proto()),
            dht: Some(self.dht.to_proto()),
            metainfo: Some(self.metainfo.to_proto()),
            crawler: Some(self.crawler.to_proto()),
            api: Some(self.api.to_proto()),
            logging: Some(self.logging.to_proto()),
            search: Some(self.search.to_proto()),
        }
    }
}

impl StorageConfigResolved {
    fn to_proto(&self) -> proto::StorageConfig {
        proto::StorageConfig {
            data_dir: Some(self.data_dir.to_string_lossy().into_owned()),
            metadata_db_path: Some(self.metadata_db_path.to_string_lossy().into_owned()),
            derived_dir: Some(self.derived_dir.to_string_lossy().into_owned()),
            search_index_dir: Some(self.search_index_dir.to_string_lossy().into_owned()),
            sqlite: Some(proto::SqliteConfig {
                page_size: Some(self.sqlite.page_size.as_u32()),
                synchronous: self.sqlite.synchronous.to_proto_i32(),
                persist_batch_size: Some(usize_to_u32(self.sqlite.persist_batch_size.get())),
                persist_batch_interval_secs: Some(duration_secs_u32(
                    self.sqlite.persist_batch_interval,
                )),
                wal_checkpoint_interval_secs: Some(duration_secs_u32(
                    self.sqlite.wal_checkpoint_interval,
                )),
            }),
            fjall: Some(proto::FjallConfig {
                cache_mb: Some(self.fjall.cache_size.as_mb()),
                write_buffer_mb: Some(self.fjall.write_buffer_size.as_mb()),
                compaction_workers: Some(usize_to_u32(self.fjall.compaction_workers.get())),
                stats_flush_interval_secs: Some(duration_secs_u32(self.fjall.stats_flush_interval)),
            }),
            triage_cache: Some(proto::TriageCacheConfig {
                memory_mb: Some(self.triage_cache.memory_size.as_mb()),
            }),
        }
    }
}

impl SearchConfigResolved {
    fn to_proto(&self) -> proto::SearchConfig {
        match self {
            Self::Disabled => proto::SearchConfig {
                disable_search_index: true,
                writer_memory_mb: None,
                merge_threads: None,
                commit_batch_size: None,
                commit_interval_secs: None,
                rebuild_commit_batch_size: None,
                max_indexed_name_tokens: None,
                max_indexed_file_tokens: None,
                max_token_bytes: None,
                name_boost: None,
                default_ranked_limit: None,
                max_ranked_limit: None,
                hydration_batch_size: None,
            },
            Self::Enabled(cfg) => proto::SearchConfig {
                disable_search_index: false,
                writer_memory_mb: Some(cfg.writer_memory_mb.as_mb()),
                merge_threads: Some(usize_to_u32(cfg.merge_threads.get())),
                commit_batch_size: Some(usize_to_u32(cfg.commit_batch_size.get())),
                commit_interval_secs: Some(duration_secs_u32(cfg.commit_interval)),
                rebuild_commit_batch_size: Some(usize_to_u32(cfg.rebuild_commit_batch_size.get())),
                max_indexed_name_tokens: Some(usize_to_u32(cfg.max_indexed_name_tokens.get())),
                max_indexed_file_tokens: Some(usize_to_u32(cfg.max_indexed_file_tokens.get())),
                max_token_bytes: Some(usize_to_u32(cfg.max_token_bytes.get())),
                name_boost: Some(cfg.name_boost.get()),
                default_ranked_limit: Some(usize_to_u32(cfg.default_ranked_limit.get())),
                max_ranked_limit: Some(usize_to_u32(cfg.max_ranked_limit.get())),
                hydration_batch_size: Some(usize_to_u32(cfg.hydration_batch_size.get())),
            },
        }
    }
}

impl DhtConfigResolved {
    fn to_proto(&self) -> proto::DhtConfig {
        let (disable_ipv4, disable_ipv6, listen_ipv4, listen_ipv6) = match self.ip_families {
            IpFamilies::V4Only(v4) => (false, true, Some(v4.addr().to_string()), None),
            IpFamilies::V6Only(v6) => (true, false, None, Some(v6.addr().to_string())),
            IpFamilies::DualStack { v4, v6 } => (
                false,
                false,
                Some(v4.addr().to_string()),
                Some(v6.addr().to_string()),
            ),
        };

        let (disable_node_persistence, persisted_nodes_path, max_persisted_nodes_per_family) =
            match &self.node_persistence {
                NodePersistenceConfig::Disabled => (true, None, None),
                NodePersistenceConfig::Enabled {
                    path,
                    max_nodes_per_family,
                } => (
                    false,
                    Some(path.to_string_lossy().into_owned()),
                    Some(usize_to_u32(max_nodes_per_family.get())),
                ),
            };

        proto::DhtConfig {
            disable_ipv4,
            disable_ipv6,
            listen_ipv4,
            listen_ipv6,
            virtual_nodes_per_family: Some(u32::from(self.virtual_nodes_per_family.get())),
            disable_bep42: !self.enable_bep42,
            bootstrap_nodes: self
                .bootstrap_nodes
                .iter()
                .map(ToString::to_string)
                .collect(),
            disable_default_bootstrap_nodes: false,
            k_bucket_size: Some(usize_to_u32(self.k_bucket_size.get())),
            max_nodes_per_family: Some(usize_to_u32(self.max_nodes_per_family.get())),
            query_timeout_ms: Some(duration_millis_u32(self.query_timeout)),
            outbound_per_ip_limit: Some(self.outbound_per_ip_limit.to_proto()),
            inbound_global_limit: Some(self.inbound_global_limit.to_proto()),
            inbound_per_ip_limit: Some(self.inbound_per_ip_limit.to_proto()),
            bep51_interval_clamp_secs: Some(duration_secs_u32(self.bep51_interval_clamp)),
            bep51_zero_yield_backoff_secs: Some(duration_secs_u32(self.bep51_zero_yield_backoff)),
            find_node_target_rotate_secs: Some(duration_secs_u32(self.find_node_target_rotate)),
            disable_incoming_announce_harvesting: !self.enable_incoming_announce_harvesting,
            disable_node_persistence,
            persisted_nodes_path,
            max_persisted_nodes_per_family,
        }
    }
}

impl MetainfoConfigResolved {
    fn to_proto(&self) -> proto::MetainfoConfig {
        let (disable_tcp, disable_utp, tcp_connect_timeout_ms, utp_connect_timeout_ms) =
            match self.transports {
                PeerTransports::TcpOnly(tcp) => (
                    false,
                    true,
                    Some(duration_millis_u32(tcp.connect_timeout)),
                    None,
                ),
                PeerTransports::UtpOnly(utp) => (
                    true,
                    false,
                    None,
                    Some(duration_millis_u32(utp.connect_timeout)),
                ),
                PeerTransports::Both { tcp, utp } => (
                    false,
                    false,
                    Some(duration_millis_u32(tcp.connect_timeout)),
                    Some(duration_millis_u32(utp.connect_timeout)),
                ),
            };

        proto::MetainfoConfig {
            disable_tcp,
            disable_utp,
            tcp_connect_timeout_ms,
            utp_connect_timeout_ms,
            fetch_timeout_ms: Some(duration_millis_u32(self.fetch_timeout)),
            max_metadata_size_bytes: Some(self.max_metadata_size.as_u32()),
            hedged_peers_in_flight: Some(usize_to_u32(self.hedged_peers_in_flight.get())),
            max_peers_per_torrent: Some(usize_to_u32(self.max_peers_per_torrent.get())),
            per_ip_limit: Some(self.per_ip_limit.to_proto()),
        }
    }
}

impl CrawlerConfigResolved {
    fn to_proto(&self) -> proto::CrawlerConfig {
        proto::CrawlerConfig {
            find_node_concurrency: Some(usize_to_u32(self.find_node_concurrency.get())),
            sample_concurrency: Some(usize_to_u32(self.sample_concurrency.get())),
            get_peers_concurrency: Some(usize_to_u32(self.get_peers_concurrency.get())),
            metadata_fetch_concurrency: Some(usize_to_u32(self.metadata_fetch_concurrency.get())),
            channel_capacity: Some(usize_to_u32(self.channel_capacity.get())),
            triage_batch_size: Some(usize_to_u32(self.triage_batch_size.get())),
            triage_batch_wait_ms: Some(duration_millis_u32(self.triage_batch_wait)),
            failed_hash_backoff: Some(self.failed_hash_backoff.to_proto()),
            filter: Some(proto::FilterConfig {
                max_files_per_torrent: Some(usize_to_u32(self.filter.max_files_per_torrent)),
                min_name_length: Some(usize_to_u32(self.filter.min_name_length)),
                min_total_size_bytes: Some(self.filter.min_total_size_bytes),
                reject_invalid_utf8: self.filter.reject_invalid_utf8,
                disable_bep47_padding_filter: !self.filter.enable_bep47_padding_filter,
                allow_private: self.filter.allow_private,
            }),
        }
    }
}

impl ApiConfigResolved {
    fn to_proto(&self) -> proto::ApiConfig {
        match self {
            Self::Disabled => proto::ApiConfig {
                disable_api: true,
                listen_addr: None,
                listen_unix: None,
                unix_socket_mode: None,
                scan_chunk_size: None,
                max_concurrent_searches: None,
                web_ui_dir: None,
            },
            Self::Enabled {
                listeners,
                scan_chunk_size,
                max_concurrent_searches,
                web_ui_dir,
            } => {
                let (listen_addr, listen_unix, unix_socket_mode) = match listeners {
                    ApiListeners::TcpOnly(addr) => (Some(addr.to_string()), None, None),
                    ApiListeners::UnixOnly(unix) => (
                        None,
                        Some(unix.path.as_str().to_owned()),
                        Some(unix.mode.get()),
                    ),
                    ApiListeners::Both { tcp, unix } => (
                        Some(tcp.to_string()),
                        Some(unix.path.as_str().to_owned()),
                        Some(unix.mode.get()),
                    ),
                };
                proto::ApiConfig {
                    disable_api: false,
                    listen_addr,
                    listen_unix,
                    unix_socket_mode,
                    scan_chunk_size: Some(usize_to_u32(scan_chunk_size.get())),
                    max_concurrent_searches: Some(usize_to_u32(max_concurrent_searches.get())),
                    web_ui_dir: web_ui_dir
                        .as_ref()
                        .map(|dir| dir.as_path().to_string_lossy().into_owned()),
                }
            }
        }
    }
}

impl LoggingConfigResolved {
    const fn to_proto(self) -> proto::LoggingConfig {
        proto::LoggingConfig {
            level: self.level.to_proto_i32(),
            json_format: self.json_format,
        }
    }
}

fn usize_to_u32(value: usize) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

fn duration_secs_u32(duration: Duration) -> u32 {
    u32::try_from(duration.as_secs()).unwrap_or(u32::MAX)
}

fn duration_millis_u32(duration: Duration) -> u32 {
    u32::try_from(duration.as_millis()).unwrap_or(u32::MAX)
}
