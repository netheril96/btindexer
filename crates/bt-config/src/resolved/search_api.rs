use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::error::ConfigError;
use crate::hardware::AutoDefaults;
use crate::proto;

use super::types::{
    BoundedUsizeSpec, LogLevel, MemorySizeMb, PositiveF64, bounded_opt_nonzero_usize,
    bounded_u32_range, nonzero_usize_from_u32,
};

/// Minimum allowed `search.writer_memory_mb` (16 MiB, required by Tantivy per-thread budget).
pub const MIN_SEARCH_WRITER_MEMORY_MB: u32 = 16;

/// Maximum allowed `search.writer_memory_mb` (4096 MiB).
pub const MAX_SEARCH_WRITER_MEMORY_MB: u32 = 4_096;

/// Minimum allowed `search.merge_threads`.
pub const MIN_SEARCH_MERGE_THREADS: usize = 1;

/// Maximum allowed `search.merge_threads`.
pub const MAX_SEARCH_MERGE_THREADS: usize = 16;

/// Default steady-state `search.commit_batch_size`.
pub const DEFAULT_SEARCH_COMMIT_BATCH_SIZE: u32 = 2_000;

/// Minimum allowed `search.commit_batch_size`.
pub const MIN_SEARCH_COMMIT_BATCH_SIZE: usize = 1;

/// Maximum allowed `search.commit_batch_size`.
pub const MAX_SEARCH_COMMIT_BATCH_SIZE: usize = 1_000_000;

/// Default `search.commit_interval_secs`.
pub const DEFAULT_SEARCH_COMMIT_INTERVAL_SECS: u32 = 60;

/// Minimum allowed `search.commit_interval_secs`.
pub const MIN_SEARCH_COMMIT_INTERVAL_SECS: u32 = 1;

/// Maximum allowed `search.commit_interval_secs`.
pub const MAX_SEARCH_COMMIT_INTERVAL_SECS: u32 = 86_400;

/// Default `search.rebuild_commit_batch_size`.
pub const DEFAULT_SEARCH_REBUILD_COMMIT_BATCH_SIZE: u32 = 250_000;

/// Minimum allowed `search.rebuild_commit_batch_size`.
pub const MIN_SEARCH_REBUILD_COMMIT_BATCH_SIZE: usize = 1_000;

/// Maximum allowed `search.rebuild_commit_batch_size`.
pub const MAX_SEARCH_REBUILD_COMMIT_BATCH_SIZE: usize = 5_000_000;

/// Default `search.max_indexed_name_tokens`.
pub const DEFAULT_SEARCH_MAX_INDEXED_NAME_TOKENS: u32 = 256;

/// Default `search.max_indexed_file_tokens`.
pub const DEFAULT_SEARCH_MAX_INDEXED_FILE_TOKENS: u32 = 2_048;

/// Minimum allowed `search.max_indexed_name_tokens` and `search.max_indexed_file_tokens`.
pub const MIN_SEARCH_INDEXED_TOKENS: usize = 1;

/// Maximum allowed `search.max_indexed_name_tokens` and `search.max_indexed_file_tokens`.
pub const MAX_SEARCH_INDEXED_TOKENS: usize = 65_536;

/// Default `search.max_token_bytes`.
pub const DEFAULT_SEARCH_MAX_TOKEN_BYTES: u32 = 64;

/// Minimum allowed `search.max_token_bytes`.
pub const MIN_SEARCH_TOKEN_BYTES: usize = 8;

/// Maximum allowed `search.max_token_bytes`.
pub const MAX_SEARCH_TOKEN_BYTES: usize = 1_024;

/// Default `search.name_boost`.
pub const DEFAULT_SEARCH_NAME_BOOST: f64 = 2.5;

/// Maximum allowed `search.name_boost`.
pub const MAX_SEARCH_NAME_BOOST: f64 = 100.0;

/// Default `search.default_ranked_limit`.
pub const DEFAULT_SEARCH_RANKED_LIMIT: u32 = 100;

/// Default `search.max_ranked_limit`.
pub const DEFAULT_SEARCH_MAX_RANKED_LIMIT: u32 = 10_000;

/// Minimum allowed `search.default_ranked_limit` and `search.max_ranked_limit`.
pub const MIN_SEARCH_RANKED_LIMIT: usize = 1;

/// Maximum allowed `search.default_ranked_limit` and `search.max_ranked_limit`.
pub const MAX_SEARCH_RANKED_LIMIT_CAP: usize = 100_000;

/// Default `search.hydration_batch_size`.
pub const DEFAULT_SEARCH_HYDRATION_BATCH_SIZE: u32 = 256;

/// Minimum allowed `search.hydration_batch_size`.
pub const MIN_SEARCH_HYDRATION_BATCH_SIZE: usize = 1;

/// Maximum allowed `search.hydration_batch_size`.
pub const MAX_SEARCH_HYDRATION_BATCH_SIZE: usize = 10_000;

/// Maximum UTF-8 byte length for a Linux `sockaddr_un.sun_path` (108 bytes minus trailing NUL).
pub const MAX_UNIX_SOCKET_PATH_BYTES: usize = 107;

/// Default Unix domain socket permissions (`0o600`, owner read/write only).
pub const DEFAULT_UNIX_SOCKET_MODE: u32 = 0o600;

/// Default API scan chunk size (`4096`).
pub const DEFAULT_SCAN_CHUNK_SIZE: NonZeroUsize = NonZeroUsize::new(4096).unwrap();

/// Default API maximum concurrent searches (`8`).
pub const DEFAULT_MAX_CONCURRENT_SEARCHES: NonZeroUsize = NonZeroUsize::new(8).unwrap();

const DEFAULT_API_PORT: u16 = 33336;

/// Validated Unix domain socket filesystem path (non-empty, no `\0`, no trailing `/`, `<= 107` bytes).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UnixSocketPath(String);

impl UnixSocketPath {
    /// Parses and validates a Unix domain socket path string.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidUnixSocketPath`] if empty, containing `\0`, ending with `/`,
    /// or exceeding `107` UTF-8 bytes.
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        if raw.trim().is_empty() {
            return Err(ConfigError::InvalidUnixSocketPath {
                field: "api.listen_unix",
                reason: "path must not be empty".to_owned(),
            });
        }
        if raw.contains('\0') {
            return Err(ConfigError::InvalidUnixSocketPath {
                field: "api.listen_unix",
                reason: "path must not contain interior NUL bytes".to_owned(),
            });
        }
        if raw.ends_with('/') {
            return Err(ConfigError::InvalidUnixSocketPath {
                field: "api.listen_unix",
                reason: "path must not end with '/'".to_owned(),
            });
        }
        if raw.len() > MAX_UNIX_SOCKET_PATH_BYTES {
            return Err(ConfigError::InvalidUnixSocketPath {
                field: "api.listen_unix",
                reason: format!(
                    "path length {} exceeds Linux sockaddr_un limit of {MAX_UNIX_SOCKET_PATH_BYTES} UTF-8 bytes",
                    raw.len()
                ),
            });
        }
        Ok(Self(raw.to_owned()))
    }

    /// Returns the socket path as `&str`.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the socket path as `&Path`.
    #[must_use]
    pub fn as_path(&self) -> &Path {
        Path::new(&self.0)
    }
}

/// Validated Unix socket file permission mode (`0o001..=0o777`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct UnixSocketMode(u32);

impl UnixSocketMode {
    /// Default restrictive mode (`0o600`).
    pub const DEFAULT: Self = Self(DEFAULT_UNIX_SOCKET_MODE);

    /// Validates a Unix socket permission mode in `0o001..=0o777`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidIntegerField`] if `mode == 0` or `mode > 0o777`.
    pub fn new(mode: u32) -> Result<Self, ConfigError> {
        if !(0o001..=0o777).contains(&mode) {
            return Err(ConfigError::InvalidIntegerField {
                field: "api.unix_socket_mode",
                reason: format!("mode {mode:#o} must be in 0o001..=0o777"),
            });
        }
        Ok(Self(mode))
    }

    /// Returns the permission bits.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

/// Validated static web UI directory path (non-empty, non-whitespace-only, no interior NUL).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WebUiDir(PathBuf);

impl WebUiDir {
    /// Parses and validates a static web UI directory path from configuration text.
    ///
    /// Preserves the input string verbatim as a [`PathBuf`].
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidWebUiDir`] if `raw` is empty, whitespace-only, or contains
    /// interior NUL bytes.
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        if raw.trim().is_empty() {
            return Err(ConfigError::InvalidWebUiDir {
                reason: "path must not be empty or whitespace-only".to_owned(),
            });
        }
        if raw.contains('\0') {
            return Err(ConfigError::InvalidWebUiDir {
                reason: "path must not contain interior NUL bytes".to_owned(),
            });
        }
        Ok(Self(PathBuf::from(raw)))
    }

    /// Validates a static web UI directory path supplied via CLI flags.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidWebUiDir`] if `path` is empty, whitespace-only (when valid
    /// UTF-8), or contains interior NUL bytes.
    pub fn from_cli_path(path: &Path) -> Result<Self, ConfigError> {
        let os = path.as_os_str();
        if os.is_empty() {
            return Err(ConfigError::InvalidWebUiDir {
                reason: "path must not be empty or whitespace-only".to_owned(),
            });
        }
        if os.as_encoded_bytes().contains(&0) {
            return Err(ConfigError::InvalidWebUiDir {
                reason: "path must not contain interior NUL bytes".to_owned(),
            });
        }
        if let Some(s) = path.to_str()
            && s.trim().is_empty()
        {
            return Err(ConfigError::InvalidWebUiDir {
                reason: "path must not be empty or whitespace-only".to_owned(),
            });
        }
        Ok(Self(path.to_path_buf()))
    }

    /// Returns the validated directory path as `&Path`.
    #[must_use]
    pub fn as_path(&self) -> &Path {
        &self.0
    }

    /// Consumes this wrapper and returns the inner [`PathBuf`].
    #[must_use]
    pub fn into_path_buf(self) -> PathBuf {
        self.0
    }
}

/// Validated Unix domain socket configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnixSocketConfig {
    pub path: UnixSocketPath,
    pub mode: UnixSocketMode,
}

/// Resolved TCP/Unix API listeners when API is enabled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApiListeners {
    TcpOnly(SocketAddr),
    UnixOnly(UnixSocketConfig),
    Both {
        tcp: SocketAddr,
        unix: UnixSocketConfig,
    },
}

/// Resolved HTTP/IPC query API configuration (`Disabled` or `Enabled`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApiConfigResolved {
    Disabled,
    Enabled {
        listeners: ApiListeners,
        scan_chunk_size: NonZeroUsize,
        max_concurrent_searches: NonZeroUsize,
        web_ui_dir: Option<WebUiDir>,
    },
}

/// Resolved Tantivy search index configuration when search indexing is enabled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchIndexConfigResolved {
    pub writer_memory_mb: MemorySizeMb,
    pub merge_threads: NonZeroUsize,
    pub commit_batch_size: NonZeroUsize,
    pub commit_interval: Duration,
    pub rebuild_commit_batch_size: NonZeroUsize,
    pub max_indexed_name_tokens: NonZeroUsize,
    pub max_indexed_file_tokens: NonZeroUsize,
    pub max_token_bytes: NonZeroUsize,
    pub name_boost: PositiveF64,
    pub default_ranked_limit: NonZeroUsize,
    pub max_ranked_limit: NonZeroUsize,
    pub hydration_batch_size: NonZeroUsize,
}

/// Resolved Tantivy search index configuration (`Disabled` or `Enabled`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SearchConfigResolved {
    Disabled,
    Enabled(SearchIndexConfigResolved),
}

/// Resolved logging configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoggingConfigResolved {
    pub level: LogLevel,
    pub json_format: bool,
}

pub(super) fn resolve_api(
    raw: Option<&proto::ApiConfig>,
) -> Result<ApiConfigResolved, ConfigError> {
    if let Some(api) = raw
        && api.disable_api
    {
        if api.listen_addr.is_some()
            || api.listen_unix.is_some()
            || api.unix_socket_mode.is_some()
            || api.scan_chunk_size.is_some()
            || api.max_concurrent_searches.is_some()
            || api.web_ui_dir.is_some()
        {
            return Err(ConfigError::InvalidConstraint(
                "api.disable_api is true, so api listener/tuning/web_ui_dir fields must not be set"
                    .to_owned(),
            ));
        }
        return Ok(ApiConfigResolved::Disabled);
    }

    let tcp_addr = match raw.and_then(|a| a.listen_addr.as_deref()) {
        Some(s) => {
            if s.trim().is_empty() {
                return Err(ConfigError::InvalidAddress {
                    field: "api.listen_addr",
                    reason: "address must not be empty".to_owned(),
                });
            }
            let addr: SocketAddr = s.parse().map_err(|err| ConfigError::InvalidAddress {
                field: "api.listen_addr",
                reason: format!("invalid socket address '{s}': {err}"),
            })?;
            Some(addr)
        }
        None => None,
    };

    let unix_path = raw
        .and_then(|a| a.listen_unix.as_deref())
        .map(UnixSocketPath::parse)
        .transpose()?;

    let raw_mode = raw.and_then(|a| a.unix_socket_mode);
    let unix_cfg = match (unix_path, raw_mode) {
        (None, Some(_)) => {
            return Err(ConfigError::InvalidConstraint(
                "api.unix_socket_mode cannot be set when api.listen_unix is omitted".to_owned(),
            ));
        }
        (None, None) => None,
        (Some(path), mode_opt) => {
            let mode = match mode_opt {
                Some(m) => UnixSocketMode::new(m)?,
                None => UnixSocketMode::DEFAULT,
            };
            Some(UnixSocketConfig { path, mode })
        }
    };

    let listeners = match (tcp_addr, unix_cfg) {
        (None, None) => ApiListeners::TcpOnly(SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::LOCALHOST,
            DEFAULT_API_PORT,
        ))),
        (None, Some(unix)) => ApiListeners::UnixOnly(unix),
        (Some(tcp), None) => ApiListeners::TcpOnly(tcp),
        (Some(tcp), Some(unix)) => ApiListeners::Both { tcp, unix },
    };

    let scan_chunk_size = match raw.and_then(|a| a.scan_chunk_size) {
        Some(v) => nonzero_usize_from_u32(v, "api.scan_chunk_size")?,
        None => DEFAULT_SCAN_CHUNK_SIZE,
    };
    let max_concurrent_searches = match raw.and_then(|a| a.max_concurrent_searches) {
        Some(v) => nonzero_usize_from_u32(v, "api.max_concurrent_searches")?,
        None => DEFAULT_MAX_CONCURRENT_SEARCHES,
    };
    let web_ui_dir = raw
        .and_then(|a| a.web_ui_dir.as_deref())
        .map(WebUiDir::parse)
        .transpose()?;

    Ok(ApiConfigResolved::Enabled {
        listeners,
        scan_chunk_size,
        max_concurrent_searches,
        web_ui_dir,
    })
}

pub(super) fn resolve_logging(
    raw: Option<&proto::LoggingConfig>,
) -> Result<LoggingConfigResolved, ConfigError> {
    let level = LogLevel::from_proto_i32(raw.map_or(0, |l| l.level))?;
    let json_format = raw.is_some_and(|l| l.json_format);
    Ok(LoggingConfigResolved { level, json_format })
}

fn ensure_search_disabled_has_no_tuning_fields(
    search: &proto::SearchConfig,
) -> Result<(), ConfigError> {
    let has_tuning = search.writer_memory_mb.is_some()
        || search.merge_threads.is_some()
        || search.commit_batch_size.is_some()
        || search.commit_interval_secs.is_some()
        || search.rebuild_commit_batch_size.is_some()
        || search.max_indexed_name_tokens.is_some()
        || search.max_indexed_file_tokens.is_some()
        || search.max_token_bytes.is_some()
        || search.name_boost.is_some()
        || search.default_ranked_limit.is_some()
        || search.max_ranked_limit.is_some()
        || search.hydration_batch_size.is_some();
    if has_tuning {
        return Err(ConfigError::InvalidConstraint(
            "search.disable_search_index is true, so search tuning fields must not be set"
                .to_owned(),
        ));
    }
    Ok(())
}

pub(super) fn resolve_search(
    raw: Option<&proto::SearchConfig>,
    auto: &AutoDefaults,
) -> Result<SearchConfigResolved, ConfigError> {
    if let Some(search) = raw
        && search.disable_search_index
    {
        ensure_search_disabled_has_no_tuning_fields(search)?;
        return Ok(SearchConfigResolved::Disabled);
    }

    let writer_memory_raw = bounded_u32_range(
        raw.and_then(|s| s.writer_memory_mb)
            .unwrap_or(auto.search_writer_memory_mb),
        MIN_SEARCH_WRITER_MEMORY_MB,
        MAX_SEARCH_WRITER_MEMORY_MB,
        "search.writer_memory_mb",
    )?;
    let writer_memory_mb = MemorySizeMb::new(writer_memory_raw, "search.writer_memory_mb")?;

    let merge_threads = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.merge_threads),
        BoundedUsizeSpec {
            default: auto.search_merge_threads,
            min: MIN_SEARCH_MERGE_THREADS,
            max: MAX_SEARCH_MERGE_THREADS,
            field: "search.merge_threads",
        },
    )?;
    let commit_batch_size = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.commit_batch_size),
        BoundedUsizeSpec {
            default: DEFAULT_SEARCH_COMMIT_BATCH_SIZE,
            min: MIN_SEARCH_COMMIT_BATCH_SIZE,
            max: MAX_SEARCH_COMMIT_BATCH_SIZE,
            field: "search.commit_batch_size",
        },
    )?;
    let commit_interval = Duration::from_secs(u64::from(bounded_u32_range(
        raw.and_then(|s| s.commit_interval_secs)
            .unwrap_or(DEFAULT_SEARCH_COMMIT_INTERVAL_SECS),
        MIN_SEARCH_COMMIT_INTERVAL_SECS,
        MAX_SEARCH_COMMIT_INTERVAL_SECS,
        "search.commit_interval_secs",
    )?));
    let rebuild_commit_batch_size = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.rebuild_commit_batch_size),
        BoundedUsizeSpec {
            default: DEFAULT_SEARCH_REBUILD_COMMIT_BATCH_SIZE,
            min: MIN_SEARCH_REBUILD_COMMIT_BATCH_SIZE,
            max: MAX_SEARCH_REBUILD_COMMIT_BATCH_SIZE,
            field: "search.rebuild_commit_batch_size",
        },
    )?;
    let max_indexed_name_tokens = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.max_indexed_name_tokens),
        BoundedUsizeSpec {
            default: DEFAULT_SEARCH_MAX_INDEXED_NAME_TOKENS,
            min: MIN_SEARCH_INDEXED_TOKENS,
            max: MAX_SEARCH_INDEXED_TOKENS,
            field: "search.max_indexed_name_tokens",
        },
    )?;
    let max_indexed_file_tokens = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.max_indexed_file_tokens),
        BoundedUsizeSpec {
            default: DEFAULT_SEARCH_MAX_INDEXED_FILE_TOKENS,
            min: MIN_SEARCH_INDEXED_TOKENS,
            max: MAX_SEARCH_INDEXED_TOKENS,
            field: "search.max_indexed_file_tokens",
        },
    )?;
    let max_token_bytes = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.max_token_bytes),
        BoundedUsizeSpec {
            default: DEFAULT_SEARCH_MAX_TOKEN_BYTES,
            min: MIN_SEARCH_TOKEN_BYTES,
            max: MAX_SEARCH_TOKEN_BYTES,
            field: "search.max_token_bytes",
        },
    )?;
    let name_boost = resolve_search_name_boost(raw.and_then(|s| s.name_boost))?;
    let (default_ranked_limit, max_ranked_limit) = resolve_search_ranked_limits(raw)?;
    let hydration_batch_size = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.hydration_batch_size),
        BoundedUsizeSpec {
            default: DEFAULT_SEARCH_HYDRATION_BATCH_SIZE,
            min: MIN_SEARCH_HYDRATION_BATCH_SIZE,
            max: MAX_SEARCH_HYDRATION_BATCH_SIZE,
            field: "search.hydration_batch_size",
        },
    )?;

    Ok(SearchConfigResolved::Enabled(SearchIndexConfigResolved {
        writer_memory_mb,
        merge_threads,
        commit_batch_size,
        commit_interval,
        rebuild_commit_batch_size,
        max_indexed_name_tokens,
        max_indexed_file_tokens,
        max_token_bytes,
        name_boost,
        default_ranked_limit,
        max_ranked_limit,
        hydration_batch_size,
    }))
}

fn resolve_search_ranked_limits(
    raw: Option<&proto::SearchConfig>,
) -> Result<(NonZeroUsize, NonZeroUsize), ConfigError> {
    let default_ranked_limit = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.default_ranked_limit),
        BoundedUsizeSpec {
            default: DEFAULT_SEARCH_RANKED_LIMIT,
            min: MIN_SEARCH_RANKED_LIMIT,
            max: MAX_SEARCH_RANKED_LIMIT_CAP,
            field: "search.default_ranked_limit",
        },
    )?;
    let max_ranked_limit = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.max_ranked_limit),
        BoundedUsizeSpec {
            default: DEFAULT_SEARCH_MAX_RANKED_LIMIT,
            min: MIN_SEARCH_RANKED_LIMIT,
            max: MAX_SEARCH_RANKED_LIMIT_CAP,
            field: "search.max_ranked_limit",
        },
    )?;
    if max_ranked_limit < default_ranked_limit {
        return Err(ConfigError::InvalidConstraint(format!(
            "search.max_ranked_limit ({max_ranked_limit}) must be >= search.default_ranked_limit ({default_ranked_limit})"
        )));
    }
    Ok((default_ranked_limit, max_ranked_limit))
}

fn resolve_search_name_boost(raw: Option<f64>) -> Result<PositiveF64, ConfigError> {
    let boost = PositiveF64::new(
        raw.unwrap_or(DEFAULT_SEARCH_NAME_BOOST),
        "search.name_boost",
    )?;
    if boost.get() > MAX_SEARCH_NAME_BOOST {
        return Err(ConfigError::InvalidFloatField {
            field: "search.name_boost",
            reason: format!(
                "{} must be finite in (0.0, {MAX_SEARCH_NAME_BOOST}]",
                boost.get()
            ),
        });
    }
    Ok(boost)
}
