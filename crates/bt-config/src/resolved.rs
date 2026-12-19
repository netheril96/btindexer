use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use crate::error::ConfigError;
use crate::hardware::{AutoDefaults, HostResources};
use crate::path_safety::{is_same_or_descendant_normalized, lexical_normalize};
pub use crate::path_safety::is_same_or_descendant;
use crate::proto;

/// Default root data directory when `storage.data_dir` is omitted.
pub const DEFAULT_DATA_DIR: &str = "./data";

/// Maximum allowed memory allocation per MiB-configured subsystem (1 TiB = 1,048,576 MiB).
pub const MAX_MEMORY_MB: u32 = 1024 * 1024;

/// Minimum allowed torrent metadata payload size limit (16 KiB = 1 piece).
pub const MIN_METADATA_SIZE_BYTES: usize = 16_384;

/// Maximum allowed torrent metadata payload size limit (64 MiB).
pub const MAX_METADATA_SIZE_BYTES: usize = 67_108_864;

/// Default torrent metadata payload size limit (4 MiB).
pub const DEFAULT_METADATA_SIZE_BYTES: usize = 4_194_304;

/// Maximum allowed `filter.max_files_per_torrent` to guard against pathological allocations.
pub const MAX_FILES_PER_TORRENT_CAP: usize = 10_000;

/// Maximum allowed `dht.virtual_nodes_per_family` (BEP 42 uses `rand: u8`, at most 256 prefixes).
pub const MAX_VIRTUAL_NODES_PER_FAMILY: u16 = 256;

/// Default filename inside `storage.data_dir` for persisted DHT routing-table contacts.
pub const DEFAULT_PERSISTED_NODES_FILENAME: &str = "dht_nodes.pb";

/// Default directory name inside `storage.data_dir` for the Tantivy search index.
pub const DEFAULT_SEARCH_INDEX_DIRNAME: &str = "search_index";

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

/// Default per-IP-family cap for persisted DHT contacts when `dht.max_persisted_nodes_per_family` is omitted.
pub const DEFAULT_MAX_PERSISTED_NODES_CAP: usize = 2_000;

/// Maximum allowed `dht.max_persisted_nodes_per_family` (`65_536`).
pub const MAX_PERSISTED_NODES_PER_FAMILY: usize = 65_536;

/// Maximum UTF-8 byte length for a Linux `sockaddr_un.sun_path` (108 bytes minus trailing NUL).
pub const MAX_UNIX_SOCKET_PATH_BYTES: usize = 107;

/// Default Unix domain socket permissions (`0o600`, owner read/write only).
pub const DEFAULT_UNIX_SOCKET_MODE: u32 = 0o600;

/// Default API scan chunk size (`4096`).
pub const DEFAULT_SCAN_CHUNK_SIZE: NonZeroUsize = NonZeroUsize::new(4096).unwrap();

/// Default API maximum concurrent searches (`8`).
pub const DEFAULT_MAX_CONCURRENT_SEARCHES: NonZeroUsize = NonZeroUsize::new(8).unwrap();

/// Default TCP peer connect timeout in milliseconds (`3000 ms`).
pub const DEFAULT_TCP_CONNECT_TIMEOUT_MS: u64 = 3000;

/// Default uTP peer connect timeout in milliseconds (`1500 ms`).
pub const DEFAULT_UTP_CONNECT_TIMEOUT_MS: u64 = 1500;

/// Default dual-stack `BitTorrent` DHT bootstrap routers used when `dht.bootstrap_nodes` is empty
/// and `dht.disable_default_bootstrap_nodes` is `false`.
pub const DEFAULT_BOOTSTRAP_NODES: &[&str] = &[
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "router.utorrent.com:6881",
    "dht.libtorrent.org:25401",
];

const MIB_BYTES: u64 = 1024 * 1024;
/// Default UDP/TCP DHT listen port (`33337`) used when `dht.listen_ipv4` / `dht.listen_ipv6` are omitted.
pub const DEFAULT_DHT_PORT: u16 = 33337;
const DEFAULT_API_PORT: u16 = 8080;

/// Validated SQLite page size (power of two in `[512, 65536]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqlitePageSize {
    B512,
    B1024,
    B2048,
    B4096,
    B8192,
    B16384,
    B32768,
    B65536,
}

impl SqlitePageSize {
    /// Returns the page size in bytes.
    #[must_use]
    pub const fn as_u32(self) -> u32 {
        match self {
            Self::B512 => 512,
            Self::B1024 => 1024,
            Self::B2048 => 2048,
            Self::B4096 => 4096,
            Self::B8192 => 8192,
            Self::B16384 => 16_384,
            Self::B32768 => 32_768,
            Self::B65536 => 65_536,
        }
    }

    /// Converts a raw `u32` into [`SqlitePageSize`], rejecting non-powers-of-two or out-of-range values.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidIntegerField`] if `value` is not a power of two in `[512, 65536]`.
    pub fn from_u32(value: u32) -> Result<Self, ConfigError> {
        match value {
            512 => Ok(Self::B512),
            1024 => Ok(Self::B1024),
            2048 => Ok(Self::B2048),
            4096 => Ok(Self::B4096),
            8192 => Ok(Self::B8192),
            16_384 => Ok(Self::B16384),
            32_768 => Ok(Self::B32768),
            65_536 => Ok(Self::B65536),
            _ => Err(ConfigError::InvalidIntegerField {
                field: "storage.sqlite.page_size",
                reason: format!("{value} must be a power of two in [512, 65536]"),
            }),
        }
    }
}

/// Validated SQLite `PRAGMA synchronous` setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqliteSynchronous {
    Normal,
    Full,
}

impl SqliteSynchronous {
    fn from_proto_i32(raw: i32) -> Result<Self, ConfigError> {
        match proto::sqlite_config::Synchronous::try_from(raw) {
            Ok(
                proto::sqlite_config::Synchronous::Unspecified
                | proto::sqlite_config::Synchronous::Full,
            ) => Ok(Self::Full),
            Ok(proto::sqlite_config::Synchronous::Normal) => Ok(Self::Normal),
            Err(_) => Err(ConfigError::InvalidEnumValue {
                field: "storage.sqlite.synchronous",
                value: raw,
            }),
        }
    }

    const fn to_proto_i32(self) -> i32 {
        match self {
            Self::Normal => proto::sqlite_config::Synchronous::Normal as i32,
            Self::Full => proto::sqlite_config::Synchronous::Full as i32,
        }
    }
}

/// Validated logging verbosity level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LogLevel {
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl LogLevel {
    fn from_proto_i32(raw: i32) -> Result<Self, ConfigError> {
        match proto::logging_config::Level::try_from(raw) {
            Ok(proto::logging_config::Level::Error) => Ok(Self::Error),
            Ok(proto::logging_config::Level::Warn) => Ok(Self::Warn),
            Ok(proto::logging_config::Level::Unspecified | proto::logging_config::Level::Info) => {
                Ok(Self::Info)
            }
            Ok(proto::logging_config::Level::Debug) => Ok(Self::Debug),
            Ok(proto::logging_config::Level::Trace) => Ok(Self::Trace),
            Err(_) => Err(ConfigError::InvalidEnumValue {
                field: "logging.level",
                value: raw,
            }),
        }
    }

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

/// Validated non-zero memory budget in MiB (`1..=1_048_576`, i.e., `<= 1 TiB`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemorySizeMb(u32);

impl MemorySizeMb {
    /// Constructs a validated memory size in MiB (`1..=MAX_MEMORY_MB`).
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidIntegerField`] if `mb == 0` or `mb > MAX_MEMORY_MB`.
    pub fn new(mb: u32, field: &'static str) -> Result<Self, ConfigError> {
        if mb == 0 || mb > MAX_MEMORY_MB {
            return Err(ConfigError::InvalidIntegerField {
                field,
                reason: format!("{mb} MiB must be in [1, {MAX_MEMORY_MB}]"),
            });
        }
        let _bytes = u64::from(mb).checked_mul(MIB_BYTES).ok_or_else(|| {
            ConfigError::InvalidIntegerField {
                field,
                reason: format!("{mb} MiB overflows u64 byte count"),
            }
        })?;
        Ok(Self(mb))
    }

    /// Returns the size in MiB.
    #[must_use]
    pub const fn as_mb(self) -> u32 {
        self.0
    }

    /// Returns the exact size in bytes (`u64::from(mb) * 1024 * 1024`).
    #[must_use]
    pub fn as_bytes(self) -> u64 {
        u64::from(self.0) * MIB_BYTES
    }
}

/// Validated torrent metadata payload limit in `[16_384, 67_108_864]` bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MetadataSizeLimit(NonZeroUsize);

impl MetadataSizeLimit {
    /// Constructs a validated metadata size limit.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidIntegerField`] if `bytes` is outside `[16_384, 67_108_864]`.
    pub fn new(bytes: usize) -> Result<Self, ConfigError> {
        if !(MIN_METADATA_SIZE_BYTES..=MAX_METADATA_SIZE_BYTES).contains(&bytes) {
            return Err(ConfigError::InvalidIntegerField {
                field: "metainfo.max_metadata_size_bytes",
                reason: format!(
                    "{bytes} must be in [{MIN_METADATA_SIZE_BYTES}, {MAX_METADATA_SIZE_BYTES}]"
                ),
            });
        }
        let nz = NonZeroUsize::new(bytes).ok_or_else(|| ConfigError::InvalidIntegerField {
            field: "metainfo.max_metadata_size_bytes",
            reason: format!(
                "{bytes} must be in [{MIN_METADATA_SIZE_BYTES}, {MAX_METADATA_SIZE_BYTES}]"
            ),
        })?;
        Ok(Self(nz))
    }

    /// Returns the limit in bytes.
    #[must_use]
    pub const fn get(self) -> usize {
        self.0.get()
    }

    /// Returns the validated non-zero limit in bytes.
    #[must_use]
    pub const fn get_nonzero(self) -> NonZeroUsize {
        self.0
    }

    fn as_u32(self) -> u32 {
        // Guaranteed <= 67_108_864, which fits comfortably in u32.
        u32::try_from(self.0.get()).unwrap_or(u32::MAX)
    }
}

/// Strictly positive finite `f64` (`v.is_finite() && v > 0.0`).
#[derive(Debug, Clone, Copy)]
pub struct PositiveF64(f64);

impl PositiveF64 {
    /// Constructs a [`PositiveF64`], rejecting non-finite, zero, or negative values.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidFloatField`] if `value` is not finite or `<= 0.0`.
    pub fn new(value: f64, field: &'static str) -> Result<Self, ConfigError> {
        if !value.is_finite() || value <= 0.0 {
            return Err(ConfigError::InvalidFloatField {
                field,
                reason: format!("{value} must be finite and > 0.0"),
            });
        }
        Ok(Self(value))
    }

    /// Returns the inner finite positive `f64`.
    #[must_use]
    pub const fn get(self) -> f64 {
        self.0
    }
}

impl PartialEq for PositiveF64 {
    fn eq(&self, other: &Self) -> bool {
        // NaN and -0.0/+0.0 are excluded by construction.
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for PositiveF64 {}

/// Finite backoff multiplier `>= 1.0`.
#[derive(Debug, Clone, Copy)]
pub struct BackoffMultiplier(f64);

impl BackoffMultiplier {
    /// Constructs a [`BackoffMultiplier`], rejecting non-finite values or values `< 1.0`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidFloatField`] if `value` is not finite or `< 1.0`.
    pub fn new(value: f64, field: &'static str) -> Result<Self, ConfigError> {
        if !value.is_finite() || value < 1.0 {
            return Err(ConfigError::InvalidFloatField {
                field,
                reason: format!("{value} must be finite and >= 1.0"),
            });
        }
        Ok(Self(value))
    }

    /// Returns the inner finite `f64 >= 1.0`.
    #[must_use]
    pub const fn get(self) -> f64 {
        self.0
    }
}

impl PartialEq for BackoffMultiplier {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for BackoffMultiplier {}

/// Validated token-bucket rate limiter parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimit {
    rps: PositiveF64,
    burst: NonZeroU32,
}

impl RateLimit {
    /// Constructs a [`RateLimit`] from validated `rps` and `burst`.
    #[must_use]
    pub const fn new(rps: PositiveF64, burst: NonZeroU32) -> Self {
        Self { rps, burst }
    }

    /// Returns requests per second.
    #[must_use]
    pub const fn rps(&self) -> PositiveF64 {
        self.rps
    }

    /// Returns token bucket burst capacity.
    #[must_use]
    pub const fn burst(&self) -> NonZeroU32 {
        self.burst
    }

    fn to_proto(self) -> proto::RateLimitConfig {
        proto::RateLimitConfig {
            rps: Some(self.rps.get()),
            burst: Some(self.burst.get()),
        }
    }
}

/// Validated exponential backoff policy (`0 < initial_delay <= max_delay`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffPolicy {
    initial_delay: Duration,
    max_delay: Duration,
    multiplier: BackoffMultiplier,
    max_retries: NonZeroU32,
}

impl BackoffPolicy {
    /// Constructs a [`BackoffPolicy`], enforcing `initial_delay > 0` and `initial_delay <= max_delay`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidConstraint`] if `initial_delay` is zero or exceeds `max_delay`.
    pub fn new(
        initial_delay: Duration,
        max_delay: Duration,
        multiplier: BackoffMultiplier,
        max_retries: NonZeroU32,
    ) -> Result<Self, ConfigError> {
        if initial_delay.is_zero() {
            return Err(ConfigError::InvalidConstraint(
                "crawler.failed_hash_backoff.initial_delay_secs must be > 0".to_owned(),
            ));
        }
        if max_delay < initial_delay {
            return Err(ConfigError::InvalidConstraint(format!(
                "crawler.failed_hash_backoff.max_delay_secs ({}s) must be >= initial_delay_secs ({}s)",
                max_delay.as_secs(),
                initial_delay.as_secs()
            )));
        }
        Ok(Self {
            initial_delay,
            max_delay,
            multiplier,
            max_retries,
        })
    }

    /// Returns the initial retry delay.
    #[must_use]
    pub const fn initial_delay(&self) -> Duration {
        self.initial_delay
    }

    /// Returns the capped maximum retry delay.
    #[must_use]
    pub const fn max_delay(&self) -> Duration {
        self.max_delay
    }

    /// Returns the exponential multiplier (`>= 1.0`).
    #[must_use]
    pub const fn multiplier(&self) -> BackoffMultiplier {
        self.multiplier
    }

    /// Returns the maximum retry count.
    #[must_use]
    pub const fn max_retries(&self) -> NonZeroU32 {
        self.max_retries
    }

    fn to_proto(self) -> proto::BackoffConfig {
        proto::BackoffConfig {
            initial_delay_secs: Some(duration_secs_u32(self.initial_delay)),
            max_delay_secs: Some(duration_secs_u32(self.max_delay)),
            multiplier: Some(self.multiplier.get()),
            max_retries: Some(self.max_retries.get()),
        }
    }
}

/// Validated IPv4 DHT listening endpoint (non-zero port).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Ipv4DhtEndpoint(SocketAddrV4);

impl Ipv4DhtEndpoint {
    /// Parses a `SocketAddrV4` string (`ip:port`), rejecting empty strings and port `0`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidAddress`] on syntax failure or port `0`.
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        if raw.trim().is_empty() {
            return Err(ConfigError::InvalidAddress {
                field: "dht.listen_ipv4",
                reason: "address must not be empty".to_owned(),
            });
        }
        let addr: SocketAddrV4 = raw.parse().map_err(|err| ConfigError::InvalidAddress {
            field: "dht.listen_ipv4",
            reason: format!("invalid IPv4 socket address '{raw}': {err}"),
        })?;
        Self::from_addr(addr)
    }

    /// Validates an existing [`SocketAddrV4`] (non-zero port).
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidAddress`] if port is `0`.
    pub fn from_addr(addr: SocketAddrV4) -> Result<Self, ConfigError> {
        if addr.port() == 0 {
            return Err(ConfigError::InvalidAddress {
                field: "dht.listen_ipv4",
                reason: format!("port 0 is not allowed in '{addr}'"),
            });
        }
        Ok(Self(addr))
    }

    /// Returns the validated [`SocketAddrV4`].
    #[must_use]
    pub const fn addr(&self) -> SocketAddrV4 {
        self.0
    }
}

impl Default for Ipv4DhtEndpoint {
    fn default() -> Self {
        Self(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, DEFAULT_DHT_PORT))
    }
}

/// Validated IPv6 DHT listening endpoint (non-zero port, non-IPv4-mapped).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Ipv6DhtEndpoint(SocketAddrV6);

impl Ipv6DhtEndpoint {
    /// Parses a `SocketAddrV6` string (`[ip]:port`), rejecting empty strings, port `0`,
    /// and IPv4-mapped IPv6 addresses (`::ffff:x.x.x.x`).
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidAddress`] on syntax failure, port `0`, or IPv4-mapped IPv6.
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        if raw.trim().is_empty() {
            return Err(ConfigError::InvalidAddress {
                field: "dht.listen_ipv6",
                reason: "address must not be empty".to_owned(),
            });
        }
        let addr: SocketAddrV6 = raw.parse().map_err(|err| ConfigError::InvalidAddress {
            field: "dht.listen_ipv6",
            reason: format!("invalid IPv6 socket address '{raw}': {err}"),
        })?;
        Self::from_addr(addr)
    }

    /// Validates an existing [`SocketAddrV6`] (non-zero port, non-IPv4-mapped).
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidAddress`] if port is `0` or IP is IPv4-mapped.
    pub fn from_addr(addr: SocketAddrV6) -> Result<Self, ConfigError> {
        if addr.port() == 0 {
            return Err(ConfigError::InvalidAddress {
                field: "dht.listen_ipv6",
                reason: format!("port 0 is not allowed in '{addr}'"),
            });
        }
        if addr.ip().to_ipv4_mapped().is_some() {
            return Err(ConfigError::InvalidAddress {
                field: "dht.listen_ipv6",
                reason: format!("IPv4-mapped IPv6 address '{addr}' is not allowed"),
            });
        }
        Ok(Self(addr))
    }

    /// Returns the validated [`SocketAddrV6`].
    #[must_use]
    pub const fn addr(&self) -> SocketAddrV6 {
        self.0
    }
}

impl Default for Ipv6DhtEndpoint {
    fn default() -> Self {
        Self(SocketAddrV6::new(
            Ipv6Addr::UNSPECIFIED,
            DEFAULT_DHT_PORT,
            0,
            0,
        ))
    }
}

/// Enabled DHT IP address families (never both disabled).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IpFamilies {
    V4Only(Ipv4DhtEndpoint),
    V6Only(Ipv6DhtEndpoint),
    DualStack {
        v4: Ipv4DhtEndpoint,
        v6: Ipv6DhtEndpoint,
    },
}

/// Borrowed view of a validated [`BootstrapNode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootstrapNodeKind<'a> {
    SocketAddr(SocketAddr),
    Domain { host: &'a str, port: NonZeroU16 },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum BootstrapNodeInner {
    SocketAddr(SocketAddr),
    Domain { host: String, port: NonZeroU16 },
}

/// Validated `BitTorrent` DHT bootstrap router (`ip:port`, `[ipv6]:port`, or `domain:port`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BootstrapNode(BootstrapNodeInner);

impl BootstrapNode {
    /// Parses a bootstrap router entry, enforcing host, port (`1..=65535`), bracketed IPv6,
    /// and absence of whitespace or control characters.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidBootstrapNode`] if malformed.
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        if raw.is_empty() {
            return Err(ConfigError::InvalidBootstrapNode {
                value: raw.to_owned(),
                reason: "bootstrap node must not be empty".to_owned(),
            });
        }
        if raw.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return Err(ConfigError::InvalidBootstrapNode {
                value: raw.to_owned(),
                reason: "bootstrap node must not contain whitespace or control characters"
                    .to_owned(),
            });
        }

        if let Ok(addr) = raw.parse::<SocketAddr>() {
            if addr.port() == 0 {
                return Err(ConfigError::InvalidBootstrapNode {
                    value: raw.to_owned(),
                    reason: "port must be in 1..=65535".to_owned(),
                });
            }
            return Ok(Self(BootstrapNodeInner::SocketAddr(addr)));
        }

        // Anything starting with '[' must be a valid bracketed IPv6 SocketAddr (handled above).
        if raw.starts_with('[') {
            return Err(ConfigError::InvalidBootstrapNode {
                value: raw.to_owned(),
                reason: "malformed bracketed IPv6 socket address".to_owned(),
            });
        }

        let Some((host, port_str)) = raw.rsplit_once(':') else {
            return Err(ConfigError::InvalidBootstrapNode {
                value: raw.to_owned(),
                reason: "missing ':port' suffix".to_owned(),
            });
        };

        if host.is_empty() {
            return Err(ConfigError::InvalidBootstrapNode {
                value: raw.to_owned(),
                reason: "missing host before ':port'".to_owned(),
            });
        }
        if host.contains(':') || host.contains('[') || host.contains(']') {
            return Err(ConfigError::InvalidBootstrapNode {
                value: raw.to_owned(),
                reason: "IPv6 addresses must use '[addr]:port' bracket syntax".to_owned(),
            });
        }
        if !is_valid_domain_host(host) {
            return Err(ConfigError::InvalidBootstrapNode {
                value: raw.to_owned(),
                reason: format!("invalid domain hostname '{host}'"),
            });
        }

        if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
            return Err(ConfigError::InvalidBootstrapNode {
                value: raw.to_owned(),
                reason: format!("invalid port '{port_str}'"),
            });
        }
        let port: u16 = port_str
            .parse()
            .map_err(|_| ConfigError::InvalidBootstrapNode {
                value: raw.to_owned(),
                reason: format!("port '{port_str}' out of range 1..=65535"),
            })?;
        let port = NonZeroU16::new(port).ok_or_else(|| ConfigError::InvalidBootstrapNode {
            value: raw.to_owned(),
            reason: "port must be in 1..=65535".to_owned(),
        })?;

        Ok(Self(BootstrapNodeInner::Domain {
            host: host.to_owned(),
            port,
        }))
    }

    /// Returns a borrowed view of the parsed bootstrap node.
    #[must_use]
    pub fn kind(&self) -> BootstrapNodeKind<'_> {
        match &self.0 {
            BootstrapNodeInner::SocketAddr(addr) => BootstrapNodeKind::SocketAddr(*addr),
            BootstrapNodeInner::Domain { host, port } => BootstrapNodeKind::Domain {
                host: host.as_str(),
                port: *port,
            },
        }
    }
}

impl fmt::Display for BootstrapNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            BootstrapNodeInner::SocketAddr(addr) => write!(f, "{addr}"),
            BootstrapNodeInner::Domain { host, port } => write!(f, "{host}:{port}"),
        }
    }
}

fn is_valid_domain_host(host: &str) -> bool {
    if host.is_empty() || host.len() > 253 {
        return false;
    }
    let mut last_label = "";
    for label in host.split('.') {
        if label.is_empty() || label.len() > 63 {
            return false;
        }
        if label.starts_with('-') || label.ends_with('-') {
            return false;
        }
        if !label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return false;
        }
        last_label = label;
    }
    // Reject all-numeric TLDs / malformed dotted-quads (valid IPv4 was already accepted above).
    !last_label.bytes().all(|b| b.is_ascii_digit())
}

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

/// TCP metadata peer transport configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TcpTransportConfig {
    pub connect_timeout: Duration,
}

/// uTP metadata peer transport configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UtpTransportConfig {
    pub connect_timeout: Duration,
}

/// Enabled peer metadata transport protocols (never both disabled).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerTransports {
    TcpOnly(TcpTransportConfig),
    UtpOnly(UtpTransportConfig),
    Both {
        tcp: TcpTransportConfig,
        utp: UtpTransportConfig,
    },
}

/// Resolved SQLite metadata catalog configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqliteConfigResolved {
    pub page_size: SqlitePageSize,
    pub synchronous: SqliteSynchronous,
    pub persist_batch_size: NonZeroUsize,
    pub persist_batch_interval: Duration,
    pub wal_checkpoint_interval: Duration,
}

/// Resolved Fjall derived-index configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FjallConfigResolved {
    pub cache_size: MemorySizeMb,
    pub write_buffer_size: MemorySizeMb,
    pub compaction_workers: NonZeroUsize,
    pub stats_flush_interval: Duration,
}

/// Resolved S3-FIFO triage cache configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriageCacheConfigResolved {
    pub memory_size: MemorySizeMb,
}

/// Resolved storage paths and subsystem settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageConfigResolved {
    pub data_dir: PathBuf,
    pub metadata_db_path: PathBuf,
    pub derived_dir: PathBuf,
    pub search_index_dir: PathBuf,
    pub sqlite: SqliteConfigResolved,
    pub fjall: FjallConfigResolved,
    pub triage_cache: TriageCacheConfigResolved,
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

/// Resolved DHT routing-table node persistence configuration (`Disabled` or `Enabled`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodePersistenceConfig {
    Disabled,
    Enabled {
        path: PathBuf,
        max_nodes_per_family: NonZeroUsize,
    },
}

/// Resolved `BitTorrent` DHT crawler configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DhtConfigResolved {
    pub ip_families: IpFamilies,
    pub virtual_nodes_per_family: NonZeroU16,
    pub enable_bep42: bool,
    pub bootstrap_nodes: Vec<BootstrapNode>,
    pub k_bucket_size: NonZeroUsize,
    pub max_nodes_per_family: NonZeroUsize,
    pub query_timeout: Duration,
    pub outbound_per_ip_limit: RateLimit,
    pub inbound_global_limit: RateLimit,
    pub inbound_per_ip_limit: RateLimit,
    pub bep51_interval_clamp: Duration,
    pub bep51_zero_yield_backoff: Duration,
    pub find_node_target_rotate: Duration,
    pub enable_incoming_announce_harvesting: bool,
    pub node_persistence: NodePersistenceConfig,
}

/// Resolved BEP 9 / BEP 10 metainfo fetch configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetainfoConfigResolved {
    pub transports: PeerTransports,
    pub fetch_timeout: Duration,
    pub max_metadata_size: MetadataSizeLimit,
    pub hedged_peers_in_flight: NonZeroUsize,
    pub max_peers_per_torrent: NonZeroUsize,
    pub per_ip_limit: RateLimit,
}

/// Resolved torrent triage filter configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilterConfigResolved {
    pub max_files_per_torrent: usize,
    pub min_name_length: usize,
    pub min_total_size_bytes: u64,
    pub reject_invalid_utf8: bool,
    pub enable_bep47_padding_filter: bool,
    pub allow_private: bool,
}

/// Reason a torrent failed admission-policy evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionRejection {
    /// Torrent sets BEP 27 `private = 1` while `allow_private` is `false`.
    Private,
    /// Trimmed display name has fewer Unicode scalar values than `min_name_length`.
    NameTooShort,
    /// Total byte size is strictly below `min_total_size_bytes`.
    TotalSizeTooSmall,
}

/// Deterministic admission-policy evaluation result for a torrent candidate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionDecision {
    /// Torrent satisfies all configured admission rules.
    Admit,
    /// Torrent violated an admission rule.
    Reject(AdmissionRejection),
}

impl FilterConfigResolved {
    /// Evaluates torrent admission policy rules against `(private, name, total_size_bytes)`
    /// in deterministic precedence order:
    /// 1. Private flag (`!self.allow_private && private`)
    /// 2. Trimmed Unicode scalar length (`name.trim().chars().count() < self.min_name_length`)
    /// 3. Total size (`total_size_bytes < self.min_total_size_bytes`)
    #[must_use]
    pub fn evaluate_admission(
        &self,
        private: bool,
        name: &str,
        total_size_bytes: u64,
    ) -> AdmissionDecision {
        if !self.allow_private && private {
            return AdmissionDecision::Reject(AdmissionRejection::Private);
        }
        if name.trim().chars().count() < self.min_name_length {
            return AdmissionDecision::Reject(AdmissionRejection::NameTooShort);
        }
        if total_size_bytes < self.min_total_size_bytes {
            return AdmissionDecision::Reject(AdmissionRejection::TotalSizeTooSmall);
        }
        AdmissionDecision::Admit
    }
}

/// Resolved crawler pipeline concurrency, backoff, and filter configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CrawlerConfigResolved {
    pub find_node_concurrency: NonZeroUsize,
    pub sample_concurrency: NonZeroUsize,
    pub get_peers_concurrency: NonZeroUsize,
    pub metadata_fetch_concurrency: NonZeroUsize,
    pub channel_capacity: NonZeroUsize,
    pub triage_batch_size: NonZeroUsize,
    pub triage_batch_wait: Duration,
    pub failed_hash_backoff: BackoffPolicy,
    pub filter: FilterConfigResolved,
}

/// Resolved logging configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoggingConfigResolved {
    pub level: LogLevel,
    pub json_format: bool,
}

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
    raw: &proto::Config,
) -> Result<(PathBuf, PathBuf, PathBuf), ConfigError> {
    let (_data_dir, metadata_db_path, derived_dir, search_index_dir) =
        validate_and_resolve_storage_paths(raw.storage.as_ref())?;
    Ok((metadata_db_path, derived_dir, search_index_dir))
}

/// Resolves and validates a raw [`proto::Config`] against probed [`HostResources`].
///
/// # Errors
///
/// Returns [`ConfigError`] on any invalid field, unknown enum, missing constraint, or conflict.
pub fn resolve_with_resources(
    raw: &proto::Config,
    host: &HostResources,
) -> Result<ResolvedConfig, ConfigError> {
    let auto = AutoDefaults::compute(host);
    let storage = resolve_storage(raw.storage.as_ref(), &auto)?;
    let dht = resolve_dht(raw.dht.as_ref(), &storage.data_dir)?;
    let metainfo = resolve_metainfo(raw.metainfo.as_ref())?;
    let crawler = resolve_crawler(raw.crawler.as_ref())?;
    let api = resolve_api(raw.api.as_ref())?;
    let logging = resolve_logging(raw.logging.as_ref())?;
    let search = resolve_search(raw.search.as_ref(), &auto)?;

    validate_cross_subsystem_paths(&storage, &dht, &api)?;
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

fn validate_and_resolve_storage_paths(
    raw: Option<&proto::StorageConfig>,
) -> Result<(PathBuf, PathBuf, PathBuf, PathBuf), ConfigError> {
    let data_dir_str = match raw.and_then(|s| s.data_dir.as_deref()) {
        Some(v) => {
            validate_storage_path_str(v, "storage.data_dir")?;
            v
        }
        None => DEFAULT_DATA_DIR,
    };
    let data_dir = PathBuf::from(data_dir_str);

    let metadata_db_path = match raw.and_then(|s| s.metadata_db_path.as_deref()) {
        Some(v) => {
            validate_storage_path_str(v, "storage.metadata_db_path")?;
            PathBuf::from(v)
        }
        None => data_dir.join("metadata.db"),
    };

    let derived_dir = match raw.and_then(|s| s.derived_dir.as_deref()) {
        Some(v) => {
            validate_storage_path_str(v, "storage.derived_dir")?;
            PathBuf::from(v)
        }
        None => data_dir.join("derived"),
    };

    let search_index_dir = match raw.and_then(|s| s.search_index_dir.as_deref()) {
        Some(v) => {
            validate_storage_path_str(v, "storage.search_index_dir")?;
            PathBuf::from(v)
        }
        None => data_dir.join(DEFAULT_SEARCH_INDEX_DIRNAME),
    };

    let norm_data = lexical_normalize(&data_dir);
    let entries = collect_labeled_runtime_paths(
        &metadata_db_path,
        &derived_dir,
        &search_index_dir,
        None,
        None,
    );
    validate_runtime_path_matrix(&norm_data, &data_dir, &entries)?;

    Ok((data_dir, metadata_db_path, derived_dir, search_index_dir))
}

fn validate_storage_path_str(raw: &str, field: &'static str) -> Result<(), ConfigError> {
    if raw.trim().is_empty() {
        return Err(ConfigError::InvalidStoragePath {
            field,
            reason: "path must not be empty or whitespace-only".to_owned(),
        });
    }
    if raw.contains('\0') {
        return Err(ConfigError::InvalidStoragePath {
            field,
            reason: "path must not contain interior NUL bytes".to_owned(),
        });
    }
    Ok(())
}

fn validate_persisted_nodes_path_str(raw: &str) -> Result<(), ConfigError> {
    const FIELD: &str = "dht.persisted_nodes_path";
    if raw.trim().is_empty() {
        return Err(ConfigError::InvalidStoragePath {
            field: FIELD,
            reason: "path must not be empty or whitespace-only".to_owned(),
        });
    }
    if raw.contains('\0') {
        return Err(ConfigError::InvalidStoragePath {
            field: FIELD,
            reason: "path must not contain interior NUL bytes".to_owned(),
        });
    }
    if raw.ends_with('/') || raw.ends_with('\\') {
        return Err(ConfigError::InvalidStoragePath {
            field: FIELD,
            reason: "path must not end with '/' or '\\'".to_owned(),
        });
    }
    if raw == "." || raw.ends_with("/.") || raw.ends_with("\\.") {
        return Err(ConfigError::InvalidStoragePath {
            field: FIELD,
            reason: "path must refer to a file, not a directory".to_owned(),
        });
    }
    let path = Path::new(raw);
    if !matches!(path.components().next_back(), Some(Component::Normal(_)))
        || lexical_normalize(path).file_name().is_none()
    {
        return Err(ConfigError::InvalidStoragePath {
            field: FIELD,
            reason: "path must end with a file name".to_owned(),
        });
    }
    Ok(())
}

fn append_path_suffix(base: &Path, suffix: &str) -> PathBuf {
    let mut os = base.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn lock_sidecar_if_named(norm_dir: &Path) -> Option<PathBuf> {
    norm_dir
        .file_name()
        .map(|_| append_path_suffix(norm_dir, ".lock"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuntimePathGroup {
    Metadata,
    Derived,
    SearchIndex,
    ApiUnixSocket,
    DhtPersistedNodes,
}

struct LabeledRuntimePath {
    group: RuntimePathGroup,
    norm: PathBuf,
    label: &'static str,
    raw: PathBuf,
}

fn append_sqlite_path_and_sidecars(out: &mut Vec<LabeledRuntimePath>, raw_meta: &Path) {
    let norm_meta = lexical_normalize(raw_meta);
    let has_name = norm_meta.file_name().is_some();
    out.push(LabeledRuntimePath {
        group: RuntimePathGroup::Metadata,
        norm: norm_meta.clone(),
        label: "storage.metadata_db_path",
        raw: raw_meta.to_path_buf(),
    });
    if has_name {
        for suffix in ["-wal", "-shm", "-journal"] {
            let sidecar = append_path_suffix(&norm_meta, suffix);
            out.push(LabeledRuntimePath {
                group: RuntimePathGroup::Metadata,
                norm: sidecar.clone(),
                label: "SQLite sidecar path",
                raw: sidecar,
            });
        }
    }
}

fn append_dir_and_lock(
    out: &mut Vec<LabeledRuntimePath>,
    group: RuntimePathGroup,
    dir_label: &'static str,
    lock_label: &'static str,
    raw_dir: &Path,
) {
    let norm_dir = lexical_normalize(raw_dir);
    let lock = lock_sidecar_if_named(&norm_dir);
    out.push(LabeledRuntimePath {
        group,
        norm: norm_dir,
        label: dir_label,
        raw: raw_dir.to_path_buf(),
    });
    if let Some(lock) = lock {
        out.push(LabeledRuntimePath {
            group,
            norm: lock.clone(),
            label: lock_label,
            raw: lock,
        });
    }
}

fn collect_labeled_runtime_paths(
    metadata_db_path: &Path,
    derived_dir: &Path,
    search_index_dir: &Path,
    unix_socket_path: Option<&Path>,
    persisted_nodes_path: Option<&Path>,
) -> Vec<LabeledRuntimePath> {
    let mut out = Vec::with_capacity(10);
    append_sqlite_path_and_sidecars(&mut out, metadata_db_path);
    append_dir_and_lock(
        &mut out,
        RuntimePathGroup::Derived,
        "storage.derived_dir",
        "derived_dir lock path",
        derived_dir,
    );
    append_dir_and_lock(
        &mut out,
        RuntimePathGroup::SearchIndex,
        "storage.search_index_dir",
        "search_index_dir lock path",
        search_index_dir,
    );
    if let Some(unix_path) = unix_socket_path {
        out.push(LabeledRuntimePath {
            group: RuntimePathGroup::ApiUnixSocket,
            norm: lexical_normalize(unix_path),
            label: "api.listen_unix",
            raw: unix_path.to_path_buf(),
        });
    }
    if let Some(persisted_path) = persisted_nodes_path {
        out.push(LabeledRuntimePath {
            group: RuntimePathGroup::DhtPersistedNodes,
            norm: lexical_normalize(persisted_path),
            label: "dht.persisted_nodes_path",
            raw: persisted_path.to_path_buf(),
        });
    }
    out
}

fn validate_runtime_path_matrix(
    norm_data_dir: &Path,
    raw_data_dir: &Path,
    entries: &[LabeledRuntimePath],
) -> Result<(), ConfigError> {
    // Directional rule against `storage.data_dir`: runtime paths may live as strict
    // descendants inside `data_dir`, but must never equal or contain `data_dir`.
    for entry in entries {
        if entry.norm == norm_data_dir
            || is_same_or_descendant_normalized(norm_data_dir, &entry.norm)
        {
            return Err(ConfigError::StoragePathConflict {
                reason: format!(
                    "{} ('{}') conflicts with storage.data_dir ('{}')",
                    entry.label,
                    entry.raw.display(),
                    raw_data_dir.display()
                ),
            });
        }
    }

    // Bidirectional disjointness across all distinct subsystem groups.
    for (idx, a) in entries.iter().enumerate() {
        for b in &entries[idx + 1..] {
            if a.group != b.group {
                check_bidirectional_path_conflict(
                    &a.norm, a.label, &a.raw, &b.norm, b.label, &b.raw,
                )?;
            }
        }
    }

    Ok(())
}

fn check_bidirectional_path_conflict(
    a: &Path,
    a_label: &str,
    a_raw: &Path,
    b: &Path,
    b_label: &str,
    b_raw: &Path,
) -> Result<(), ConfigError> {
    if is_same_or_descendant_normalized(a, b) || is_same_or_descendant_normalized(b, a) {
        return Err(ConfigError::StoragePathConflict {
            reason: format!(
                "{a_label} ('{}') conflicts with {b_label} ('{}')",
                a_raw.display(),
                b_raw.display()
            ),
        });
    }
    Ok(())
}

fn api_unix_socket_path(api: &ApiConfigResolved) -> Option<&Path> {
    match api {
        ApiConfigResolved::Enabled {
            listeners: ApiListeners::UnixOnly(unix) | ApiListeners::Both { unix, .. },
            ..
        } => Some(unix.path.as_path()),
        ApiConfigResolved::Disabled
        | ApiConfigResolved::Enabled {
            listeners: ApiListeners::TcpOnly(_),
            ..
        } => None,
    }
}

fn dht_persisted_nodes_path(dht: &DhtConfigResolved) -> Option<&Path> {
    match &dht.node_persistence {
        NodePersistenceConfig::Enabled { path, .. } => Some(path.as_path()),
        NodePersistenceConfig::Disabled => None,
    }
}

/// Collects all protected runtime paths (`data_dir`, SQLite DB + sidecars, `derived_dir` + `.lock`,
/// `search_index_dir` + `.lock`, enabled DHT persisted nodes path, and enabled API Unix socket)
/// that must never overlap static web assets.
#[must_use]
pub fn collect_protected_runtime_paths(
    storage: &StorageConfigResolved,
    dht: &DhtConfigResolved,
    api: &ApiConfigResolved,
) -> Vec<(&'static str, PathBuf)> {
    let entries = collect_labeled_runtime_paths(
        &storage.metadata_db_path,
        &storage.derived_dir,
        &storage.search_index_dir,
        api_unix_socket_path(api),
        dht_persisted_nodes_path(dht),
    );
    let mut paths = Vec::with_capacity(entries.len() + 1);
    paths.push(("storage.data_dir", storage.data_dir.clone()));
    for entry in entries {
        paths.push((entry.label, entry.raw));
    }
    paths
}

/// Validates that `web_ui_dir` does not lexically equal, sit inside, or contain any protected
/// runtime storage, persistence, lock, sidecar, or Unix socket path.
///
/// # Errors
///
/// Returns [`ConfigError::StoragePathConflict`] if `web_ui_dir` overlaps any protected path after
/// lexical normalization.
pub fn validate_web_ui_dir_no_storage_overlap(
    web_ui_dir: &Path,
    storage: &StorageConfigResolved,
    dht: &DhtConfigResolved,
    api: &ApiConfigResolved,
) -> Result<(), ConfigError> {
    let norm_web_ui = lexical_normalize(web_ui_dir);
    for (label, protected_path) in collect_protected_runtime_paths(storage, dht, api) {
        let norm_protected = lexical_normalize(&protected_path);
        check_bidirectional_path_conflict(
            &norm_web_ui,
            "api.web_ui_dir",
            web_ui_dir,
            &norm_protected,
            label,
            &protected_path,
        )?;
    }
    Ok(())
}

fn validate_cross_subsystem_paths(
    storage: &StorageConfigResolved,
    dht: &DhtConfigResolved,
    api: &ApiConfigResolved,
) -> Result<(), ConfigError> {
    let norm_data = lexical_normalize(&storage.data_dir);
    let entries = collect_labeled_runtime_paths(
        &storage.metadata_db_path,
        &storage.derived_dir,
        &storage.search_index_dir,
        api_unix_socket_path(api),
        dht_persisted_nodes_path(dht),
    );
    validate_runtime_path_matrix(&norm_data, &storage.data_dir, &entries)
}

fn resolve_storage(
    raw: Option<&proto::StorageConfig>,
    auto: &AutoDefaults,
) -> Result<StorageConfigResolved, ConfigError> {
    let (data_dir, metadata_db_path, derived_dir, search_index_dir) =
        validate_and_resolve_storage_paths(raw)?;

    let raw_sqlite = raw.and_then(|s| s.sqlite.as_ref());
    let sqlite = SqliteConfigResolved {
        page_size: SqlitePageSize::from_u32(
            raw_sqlite
                .and_then(|s| s.page_size)
                .unwrap_or(auto.sqlite_page_size),
        )?,
        synchronous: SqliteSynchronous::from_proto_i32(raw_sqlite.map_or(0, |s| s.synchronous))?,
        persist_batch_size: nonzero_usize_from_u32(
            raw_sqlite
                .and_then(|s| s.persist_batch_size)
                .unwrap_or(auto.sqlite_persist_batch_size),
            "storage.sqlite.persist_batch_size",
        )?,
        persist_batch_interval: duration_from_nonzero_secs(
            raw_sqlite
                .and_then(|s| s.persist_batch_interval_secs)
                .unwrap_or(auto.sqlite_persist_batch_interval_secs),
            "storage.sqlite.persist_batch_interval_secs",
        )?,
        wal_checkpoint_interval: duration_from_nonzero_secs(
            raw_sqlite
                .and_then(|s| s.wal_checkpoint_interval_secs)
                .unwrap_or(300),
            "storage.sqlite.wal_checkpoint_interval_secs",
        )?,
    };

    let raw_fjall = raw.and_then(|s| s.fjall.as_ref());
    let fjall = FjallConfigResolved {
        cache_size: MemorySizeMb::new(
            raw_fjall
                .and_then(|f| f.cache_mb)
                .unwrap_or(auto.fjall_cache_mb),
            "storage.fjall.cache_mb",
        )?,
        write_buffer_size: MemorySizeMb::new(
            raw_fjall
                .and_then(|f| f.write_buffer_mb)
                .unwrap_or(auto.fjall_write_buffer_mb),
            "storage.fjall.write_buffer_mb",
        )?,
        compaction_workers: nonzero_usize_from_u32(
            raw_fjall
                .and_then(|f| f.compaction_workers)
                .unwrap_or(auto.fjall_compaction_workers),
            "storage.fjall.compaction_workers",
        )?,
        stats_flush_interval: duration_from_nonzero_secs(
            raw_fjall
                .and_then(|f| f.stats_flush_interval_secs)
                .unwrap_or(60),
            "storage.fjall.stats_flush_interval_secs",
        )?,
    };

    let raw_triage = raw.and_then(|s| s.triage_cache.as_ref());
    let triage_cache = TriageCacheConfigResolved {
        memory_size: MemorySizeMb::new(
            raw_triage
                .and_then(|t| t.memory_mb)
                .unwrap_or(auto.triage_cache_memory_mb),
            "storage.triage_cache.memory_mb",
        )?,
    };

    Ok(StorageConfigResolved {
        data_dir,
        metadata_db_path,
        derived_dir,
        search_index_dir,
        sqlite,
        fjall,
        triage_cache,
    })
}

fn resolve_dht_ip_families(raw: Option<&proto::DhtConfig>) -> Result<IpFamilies, ConfigError> {
    let disable_ipv4 = raw.is_some_and(|d| d.disable_ipv4);
    let disable_ipv6 = raw.is_some_and(|d| d.disable_ipv6);
    if disable_ipv4 && disable_ipv6 {
        return Err(ConfigError::InvalidConstraint(
            "dht.disable_ipv4 and dht.disable_ipv6 cannot both be true".to_owned(),
        ));
    }
    if disable_ipv4 && raw.is_some_and(|d| d.listen_ipv4.is_some()) {
        return Err(ConfigError::InvalidConstraint(
            "dht.disable_ipv4 is true, so dht.listen_ipv4 must not be set".to_owned(),
        ));
    }
    if disable_ipv6 && raw.is_some_and(|d| d.listen_ipv6.is_some()) {
        return Err(ConfigError::InvalidConstraint(
            "dht.disable_ipv6 is true, so dht.listen_ipv6 must not be set".to_owned(),
        ));
    }

    let parsed_v4 = raw
        .and_then(|d| d.listen_ipv4.as_deref())
        .map(Ipv4DhtEndpoint::parse)
        .transpose()?;
    let parsed_v6 = raw
        .and_then(|d| d.listen_ipv6.as_deref())
        .map(Ipv6DhtEndpoint::parse)
        .transpose()?;

    match (disable_ipv4, disable_ipv6) {
        (false, true) => Ok(IpFamilies::V4Only(parsed_v4.unwrap_or_default())),
        (true, false) => Ok(IpFamilies::V6Only(parsed_v6.unwrap_or_default())),
        (false, false) => Ok(IpFamilies::DualStack {
            v4: parsed_v4.unwrap_or_default(),
            v6: parsed_v6.unwrap_or_default(),
        }),
        (true, true) => unreachable!("guarded above"),
    }
}

fn resolve_dht_bootstrap_nodes(
    raw: Option<&proto::DhtConfig>,
) -> Result<Vec<BootstrapNode>, ConfigError> {
    let disable_default_bootstrap = raw.is_some_and(|d| d.disable_default_bootstrap_nodes);
    let raw_nodes = raw.map_or(&[][..], |d| d.bootstrap_nodes.as_slice());
    if raw_nodes.is_empty() {
        if disable_default_bootstrap {
            return Err(ConfigError::InvalidConstraint(
                "dht.disable_default_bootstrap_nodes is true but dht.bootstrap_nodes is empty"
                    .to_owned(),
            ));
        }
        DEFAULT_BOOTSTRAP_NODES
            .iter()
            .map(|s| BootstrapNode::parse(s))
            .collect()
    } else {
        raw_nodes.iter().map(|s| BootstrapNode::parse(s)).collect()
    }
}

fn resolve_dht_node_persistence(
    raw: Option<&proto::DhtConfig>,
    data_dir: &Path,
    max_nodes_per_family: NonZeroUsize,
) -> Result<NodePersistenceConfig, ConfigError> {
    if let Some(dht) = raw
        && dht.disable_node_persistence
    {
        if dht.persisted_nodes_path.is_some() || dht.max_persisted_nodes_per_family.is_some() {
            return Err(ConfigError::InvalidConstraint(
                "dht.disable_node_persistence is true, so dht.persisted_nodes_path and dht.max_persisted_nodes_per_family must not be set".to_owned(),
            ));
        }
        return Ok(NodePersistenceConfig::Disabled);
    }

    let path = match raw.and_then(|d| d.persisted_nodes_path.as_deref()) {
        Some(raw_path) => {
            validate_persisted_nodes_path_str(raw_path)?;
            PathBuf::from(raw_path)
        }
        None => data_dir.join(DEFAULT_PERSISTED_NODES_FILENAME),
    };
    let persisted_cap = match raw.and_then(|d| d.max_persisted_nodes_per_family) {
        Some(v) => {
            let nz = nonzero_usize_from_u32(v, "dht.max_persisted_nodes_per_family")?;
            if nz.get() > MAX_PERSISTED_NODES_PER_FAMILY {
                return Err(ConfigError::InvalidIntegerField {
                    field: "dht.max_persisted_nodes_per_family",
                    reason: format!(
                        "{} must be in [1, {MAX_PERSISTED_NODES_PER_FAMILY}]",
                        nz.get()
                    ),
                });
            }
            nz
        }
        None => NonZeroUsize::new(
            max_nodes_per_family
                .get()
                .min(DEFAULT_MAX_PERSISTED_NODES_CAP),
        )
        .expect(">= 1"),
    };

    Ok(NodePersistenceConfig::Enabled {
        path,
        max_nodes_per_family: persisted_cap,
    })
}

fn resolve_dht(
    raw: Option<&proto::DhtConfig>,
    data_dir: &Path,
) -> Result<DhtConfigResolved, ConfigError> {
    let ip_families = resolve_dht_ip_families(raw)?;

    let vnodes_raw = raw.and_then(|d| d.virtual_nodes_per_family).unwrap_or(1);
    let vnodes_u16 = u16::try_from(vnodes_raw).map_err(|_| ConfigError::InvalidIntegerField {
        field: "dht.virtual_nodes_per_family",
        reason: format!("{vnodes_raw} must be in [1, {MAX_VIRTUAL_NODES_PER_FAMILY}]"),
    })?;
    let virtual_nodes_per_family = NonZeroU16::new(vnodes_u16)
        .filter(|n| n.get() <= MAX_VIRTUAL_NODES_PER_FAMILY)
        .ok_or_else(|| ConfigError::InvalidIntegerField {
            field: "dht.virtual_nodes_per_family",
            reason: format!("{vnodes_raw} must be in [1, {MAX_VIRTUAL_NODES_PER_FAMILY}]"),
        })?;

    let bootstrap_nodes = resolve_dht_bootstrap_nodes(raw)?;

    let k_bucket_size = nonzero_usize_from_u32(
        raw.and_then(|d| d.k_bucket_size).unwrap_or(64),
        "dht.k_bucket_size",
    )?;
    let max_nodes_per_family = nonzero_usize_from_u32(
        raw.and_then(|d| d.max_nodes_per_family).unwrap_or(4000),
        "dht.max_nodes_per_family",
    )?;
    if k_bucket_size > max_nodes_per_family {
        return Err(ConfigError::InvalidConstraint(format!(
            "dht.k_bucket_size ({k_bucket_size}) must be <= dht.max_nodes_per_family ({max_nodes_per_family})"
        )));
    }

    let query_timeout = duration_from_nonzero_millis(
        raw.and_then(|d| d.query_timeout_ms).unwrap_or(4000),
        "dht.query_timeout_ms",
    )?;

    let outbound_per_ip_limit = resolve_rate_limit(
        raw.and_then(|d| d.outbound_per_ip_limit.as_ref()),
        1.0,
        4,
        "dht.outbound_per_ip_limit.rps",
        "dht.outbound_per_ip_limit.burst",
    )?;
    let inbound_global_limit = resolve_rate_limit(
        raw.and_then(|d| d.inbound_global_limit.as_ref()),
        50.0,
        20,
        "dht.inbound_global_limit.rps",
        "dht.inbound_global_limit.burst",
    )?;
    let inbound_per_ip_limit = resolve_rate_limit(
        raw.and_then(|d| d.inbound_per_ip_limit.as_ref()),
        1.0,
        10,
        "dht.inbound_per_ip_limit.rps",
        "dht.inbound_per_ip_limit.burst",
    )?;

    let bep51_interval_clamp = duration_from_nonzero_secs(
        raw.and_then(|d| d.bep51_interval_clamp_secs).unwrap_or(60),
        "dht.bep51_interval_clamp_secs",
    )?;
    let bep51_zero_yield_backoff = duration_from_nonzero_secs(
        raw.and_then(|d| d.bep51_zero_yield_backoff_secs)
            .unwrap_or(300),
        "dht.bep51_zero_yield_backoff_secs",
    )?;
    let find_node_target_rotate = duration_from_nonzero_secs(
        raw.and_then(|d| d.find_node_target_rotate_secs)
            .unwrap_or(10),
        "dht.find_node_target_rotate_secs",
    )?;

    let node_persistence = resolve_dht_node_persistence(raw, data_dir, max_nodes_per_family)?;

    Ok(DhtConfigResolved {
        ip_families,
        virtual_nodes_per_family,
        enable_bep42: !raw.is_some_and(|d| d.disable_bep42),
        bootstrap_nodes,
        k_bucket_size,
        max_nodes_per_family,
        query_timeout,
        outbound_per_ip_limit,
        inbound_global_limit,
        inbound_per_ip_limit,
        bep51_interval_clamp,
        bep51_zero_yield_backoff,
        find_node_target_rotate,
        enable_incoming_announce_harvesting: !raw
            .is_some_and(|d| d.disable_incoming_announce_harvesting),
        node_persistence,
    })
}

fn resolve_metainfo(
    raw: Option<&proto::MetainfoConfig>,
) -> Result<MetainfoConfigResolved, ConfigError> {
    let disable_tcp = raw.is_some_and(|m| m.disable_tcp);
    let disable_utp = raw.is_some_and(|m| m.disable_utp);
    if disable_tcp && disable_utp {
        return Err(ConfigError::InvalidConstraint(
            "metainfo.disable_tcp and metainfo.disable_utp cannot both be true".to_owned(),
        ));
    }
    if disable_tcp && raw.is_some_and(|m| m.tcp_connect_timeout_ms.is_some()) {
        return Err(ConfigError::InvalidConstraint(
            "metainfo.disable_tcp is true, so metainfo.tcp_connect_timeout_ms must not be set"
                .to_owned(),
        ));
    }
    if disable_utp && raw.is_some_and(|m| m.utp_connect_timeout_ms.is_some()) {
        return Err(ConfigError::InvalidConstraint(
            "metainfo.disable_utp is true, so metainfo.utp_connect_timeout_ms must not be set"
                .to_owned(),
        ));
    }

    let parsed_tcp_timeout = raw
        .and_then(|m| m.tcp_connect_timeout_ms)
        .map(|ms| duration_from_nonzero_millis(ms, "metainfo.tcp_connect_timeout_ms"))
        .transpose()?;
    let parsed_utp_timeout = raw
        .and_then(|m| m.utp_connect_timeout_ms)
        .map(|ms| duration_from_nonzero_millis(ms, "metainfo.utp_connect_timeout_ms"))
        .transpose()?;

    let default_tcp_connect = Duration::from_millis(DEFAULT_TCP_CONNECT_TIMEOUT_MS);
    let default_utp_connect = Duration::from_millis(DEFAULT_UTP_CONNECT_TIMEOUT_MS);
    let transports = match (disable_tcp, disable_utp) {
        (false, true) => PeerTransports::TcpOnly(TcpTransportConfig {
            connect_timeout: parsed_tcp_timeout.unwrap_or(default_tcp_connect),
        }),
        (true, false) => PeerTransports::UtpOnly(UtpTransportConfig {
            connect_timeout: parsed_utp_timeout.unwrap_or(default_utp_connect),
        }),
        (false, false) => PeerTransports::Both {
            tcp: TcpTransportConfig {
                connect_timeout: parsed_tcp_timeout.unwrap_or(default_tcp_connect),
            },
            utp: UtpTransportConfig {
                connect_timeout: parsed_utp_timeout.unwrap_or(default_utp_connect),
            },
        },
        (true, true) => unreachable!("guarded above"),
    };

    let fetch_timeout = duration_from_nonzero_millis(
        raw.and_then(|m| m.fetch_timeout_ms).unwrap_or(6000),
        "metainfo.fetch_timeout_ms",
    )?;

    let max_metadata_bytes_raw = raw.and_then(|m| m.max_metadata_size_bytes).map_or(
        Ok(DEFAULT_METADATA_SIZE_BYTES),
        |v| {
            usize::try_from(v).map_err(|_| ConfigError::InvalidIntegerField {
                field: "metainfo.max_metadata_size_bytes",
                reason: format!("{v} does not fit in usize"),
            })
        },
    )?;
    let max_metadata_size = MetadataSizeLimit::new(max_metadata_bytes_raw)?;

    let hedged_peers_in_flight = nonzero_usize_from_u32(
        raw.and_then(|m| m.hedged_peers_in_flight).unwrap_or(2),
        "metainfo.hedged_peers_in_flight",
    )?;
    let max_peers_per_torrent = nonzero_usize_from_u32(
        raw.and_then(|m| m.max_peers_per_torrent).unwrap_or(6),
        "metainfo.max_peers_per_torrent",
    )?;
    if hedged_peers_in_flight > max_peers_per_torrent {
        return Err(ConfigError::InvalidConstraint(format!(
            "metainfo.hedged_peers_in_flight ({hedged_peers_in_flight}) must be <= metainfo.max_peers_per_torrent ({max_peers_per_torrent})"
        )));
    }

    let per_ip_limit = resolve_rate_limit(
        raw.and_then(|m| m.per_ip_limit.as_ref()),
        1.0,
        2,
        "metainfo.per_ip_limit.rps",
        "metainfo.per_ip_limit.burst",
    )?;

    Ok(MetainfoConfigResolved {
        transports,
        fetch_timeout,
        max_metadata_size,
        hedged_peers_in_flight,
        max_peers_per_torrent,
        per_ip_limit,
    })
}

fn resolve_crawler(
    raw: Option<&proto::CrawlerConfig>,
) -> Result<CrawlerConfigResolved, ConfigError> {
    let find_node_concurrency = nonzero_usize_from_u32(
        raw.and_then(|c| c.find_node_concurrency).unwrap_or(64),
        "crawler.find_node_concurrency",
    )?;
    let sample_concurrency = nonzero_usize_from_u32(
        raw.and_then(|c| c.sample_concurrency).unwrap_or(64),
        "crawler.sample_concurrency",
    )?;
    let get_peers_concurrency = nonzero_usize_from_u32(
        raw.and_then(|c| c.get_peers_concurrency).unwrap_or(128),
        "crawler.get_peers_concurrency",
    )?;
    let metadata_fetch_concurrency = nonzero_usize_from_u32(
        raw.and_then(|c| c.metadata_fetch_concurrency)
            .unwrap_or(256),
        "crawler.metadata_fetch_concurrency",
    )?;
    let channel_capacity = nonzero_usize_from_u32(
        raw.and_then(|c| c.channel_capacity).unwrap_or(1024),
        "crawler.channel_capacity",
    )?;
    let triage_batch_size = nonzero_usize_from_u32(
        raw.and_then(|c| c.triage_batch_size).unwrap_or(500),
        "crawler.triage_batch_size",
    )?;
    let triage_batch_wait = duration_from_nonzero_millis(
        raw.and_then(|c| c.triage_batch_wait_ms).unwrap_or(3000),
        "crawler.triage_batch_wait_ms",
    )?;

    let raw_backoff = raw.and_then(|c| c.failed_hash_backoff.as_ref());
    let initial_delay = duration_from_nonzero_secs(
        raw_backoff
            .and_then(|b| b.initial_delay_secs)
            .unwrap_or(3600),
        "crawler.failed_hash_backoff.initial_delay_secs",
    )?;
    let max_delay = duration_from_nonzero_secs(
        raw_backoff
            .and_then(|b| b.max_delay_secs)
            .unwrap_or(2_592_000),
        "crawler.failed_hash_backoff.max_delay_secs",
    )?;
    let multiplier = BackoffMultiplier::new(
        raw_backoff.and_then(|b| b.multiplier).unwrap_or(4.0),
        "crawler.failed_hash_backoff.multiplier",
    )?;
    let max_retries = nonzero_u32(
        raw_backoff.and_then(|b| b.max_retries).unwrap_or(8),
        "crawler.failed_hash_backoff.max_retries",
    )?;
    let failed_hash_backoff =
        BackoffPolicy::new(initial_delay, max_delay, multiplier, max_retries)?;

    let raw_filter = raw.and_then(|c| c.filter.as_ref());
    let max_files_raw = raw_filter
        .and_then(|f| f.max_files_per_torrent)
        .unwrap_or(50);
    let max_files_per_torrent =
        usize::try_from(max_files_raw).map_err(|_| ConfigError::InvalidIntegerField {
            field: "crawler.filter.max_files_per_torrent",
            reason: format!("{max_files_raw} does not fit in usize"),
        })?;
    if max_files_per_torrent > MAX_FILES_PER_TORRENT_CAP {
        return Err(ConfigError::InvalidIntegerField {
            field: "crawler.filter.max_files_per_torrent",
            reason: format!("{max_files_per_torrent} exceeds maximum {MAX_FILES_PER_TORRENT_CAP}"),
        });
    }

    let min_name_raw = raw_filter.and_then(|f| f.min_name_length).unwrap_or(1);
    let min_name_length =
        usize::try_from(min_name_raw).map_err(|_| ConfigError::InvalidIntegerField {
            field: "crawler.filter.min_name_length",
            reason: format!("{min_name_raw} does not fit in usize"),
        })?;

    let min_total_size_bytes = raw_filter.and_then(|f| f.min_total_size_bytes).unwrap_or(0);

    let filter = FilterConfigResolved {
        max_files_per_torrent,
        min_name_length,
        min_total_size_bytes,
        reject_invalid_utf8: raw_filter.is_some_and(|f| f.reject_invalid_utf8),
        enable_bep47_padding_filter: !raw_filter.is_some_and(|f| f.disable_bep47_padding_filter),
        allow_private: raw_filter.is_some_and(|f| f.allow_private),
    };

    Ok(CrawlerConfigResolved {
        find_node_concurrency,
        sample_concurrency,
        get_peers_concurrency,
        metadata_fetch_concurrency,
        channel_capacity,
        triage_batch_size,
        triage_batch_wait,
        failed_hash_backoff,
        filter,
    })
}

fn resolve_api(raw: Option<&proto::ApiConfig>) -> Result<ApiConfigResolved, ConfigError> {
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

fn resolve_logging(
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

fn resolve_search(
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
        auto.search_merge_threads,
        MIN_SEARCH_MERGE_THREADS,
        MAX_SEARCH_MERGE_THREADS,
        "search.merge_threads",
    )?;
    let commit_batch_size = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.commit_batch_size),
        DEFAULT_SEARCH_COMMIT_BATCH_SIZE,
        MIN_SEARCH_COMMIT_BATCH_SIZE,
        MAX_SEARCH_COMMIT_BATCH_SIZE,
        "search.commit_batch_size",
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
        DEFAULT_SEARCH_REBUILD_COMMIT_BATCH_SIZE,
        MIN_SEARCH_REBUILD_COMMIT_BATCH_SIZE,
        MAX_SEARCH_REBUILD_COMMIT_BATCH_SIZE,
        "search.rebuild_commit_batch_size",
    )?;
    let max_indexed_name_tokens = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.max_indexed_name_tokens),
        DEFAULT_SEARCH_MAX_INDEXED_NAME_TOKENS,
        MIN_SEARCH_INDEXED_TOKENS,
        MAX_SEARCH_INDEXED_TOKENS,
        "search.max_indexed_name_tokens",
    )?;
    let max_indexed_file_tokens = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.max_indexed_file_tokens),
        DEFAULT_SEARCH_MAX_INDEXED_FILE_TOKENS,
        MIN_SEARCH_INDEXED_TOKENS,
        MAX_SEARCH_INDEXED_TOKENS,
        "search.max_indexed_file_tokens",
    )?;
    let max_token_bytes = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.max_token_bytes),
        DEFAULT_SEARCH_MAX_TOKEN_BYTES,
        MIN_SEARCH_TOKEN_BYTES,
        MAX_SEARCH_TOKEN_BYTES,
        "search.max_token_bytes",
    )?;
    let name_boost = resolve_search_name_boost(raw.and_then(|s| s.name_boost))?;
    let (default_ranked_limit, max_ranked_limit) = resolve_search_ranked_limits(raw)?;
    let hydration_batch_size = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.hydration_batch_size),
        DEFAULT_SEARCH_HYDRATION_BATCH_SIZE,
        MIN_SEARCH_HYDRATION_BATCH_SIZE,
        MAX_SEARCH_HYDRATION_BATCH_SIZE,
        "search.hydration_batch_size",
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
        DEFAULT_SEARCH_RANKED_LIMIT,
        MIN_SEARCH_RANKED_LIMIT,
        MAX_SEARCH_RANKED_LIMIT_CAP,
        "search.default_ranked_limit",
    )?;
    let max_ranked_limit = bounded_opt_nonzero_usize(
        raw.and_then(|s| s.max_ranked_limit),
        DEFAULT_SEARCH_MAX_RANKED_LIMIT,
        MIN_SEARCH_RANKED_LIMIT,
        MAX_SEARCH_RANKED_LIMIT_CAP,
        "search.max_ranked_limit",
    )?;
    if max_ranked_limit < default_ranked_limit {
        return Err(ConfigError::InvalidConstraint(format!(
            "search.max_ranked_limit ({max_ranked_limit}) must be >= search.default_ranked_limit ({default_ranked_limit})"
        )));
    }
    Ok((default_ranked_limit, max_ranked_limit))
}

fn bounded_opt_nonzero_usize(
    raw: Option<u32>,
    default: u32,
    min: usize,
    max: usize,
    field: &'static str,
) -> Result<NonZeroUsize, ConfigError> {
    bounded_nonzero_usize(raw.unwrap_or(default), min, max, field)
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

fn bounded_u32_range(
    value: u32,
    min: u32,
    max: u32,
    field: &'static str,
) -> Result<u32, ConfigError> {
    if !(min..=max).contains(&value) {
        return Err(ConfigError::InvalidIntegerField {
            field,
            reason: format!("{value} must be in [{min}, {max}]"),
        });
    }
    Ok(value)
}

fn bounded_nonzero_usize(
    raw: u32,
    min: usize,
    max: usize,
    field: &'static str,
) -> Result<NonZeroUsize, ConfigError> {
    let nz = nonzero_usize_from_u32(raw, field)?;
    if !(min..=max).contains(&nz.get()) {
        return Err(ConfigError::InvalidIntegerField {
            field,
            reason: format!("{} must be in [{min}, {max}]", nz.get()),
        });
    }
    Ok(nz)
}

fn resolve_rate_limit(
    raw: Option<&proto::RateLimitConfig>,
    default_rps: f64,
    default_burst: u32,
    rps_field: &'static str,
    burst_field: &'static str,
) -> Result<RateLimit, ConfigError> {
    let rps = PositiveF64::new(raw.and_then(|r| r.rps).unwrap_or(default_rps), rps_field)?;
    let burst = nonzero_u32(
        raw.and_then(|r| r.burst).unwrap_or(default_burst),
        burst_field,
    )?;
    Ok(RateLimit::new(rps, burst))
}

fn nonzero_u32(value: u32, field: &'static str) -> Result<NonZeroU32, ConfigError> {
    NonZeroU32::new(value).ok_or_else(|| ConfigError::InvalidIntegerField {
        field,
        reason: "must be > 0".to_owned(),
    })
}

fn nonzero_usize_from_u32(value: u32, field: &'static str) -> Result<NonZeroUsize, ConfigError> {
    let as_usize = usize::try_from(value).map_err(|_| ConfigError::InvalidIntegerField {
        field,
        reason: format!("{value} does not fit in usize"),
    })?;
    NonZeroUsize::new(as_usize).ok_or_else(|| ConfigError::InvalidIntegerField {
        field,
        reason: "must be > 0".to_owned(),
    })
}

fn duration_from_nonzero_secs(secs: u32, field: &'static str) -> Result<Duration, ConfigError> {
    let nz = nonzero_u32(secs, field)?;
    Ok(Duration::from_secs(u64::from(nz.get())))
}

fn duration_from_nonzero_millis(millis: u32, field: &'static str) -> Result<Duration, ConfigError> {
    let nz = nonzero_u32(millis, field)?;
    Ok(Duration::from_millis(u64::from(nz.get())))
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hardware::StorageKind;

    fn hdd_host() -> HostResources {
        HostResources {
            total_ram_bytes: 2 * 1024 * MIB_BYTES,
            cpu_count: NonZeroUsize::new(4).unwrap(),
            metadata_storage: StorageKind::Hdd,
            derived_storage: StorageKind::Hdd,
            search_index_storage: StorageKind::Hdd,
            warnings: Vec::new(),
        }
    }

    fn ssd_host() -> HostResources {
        HostResources {
            total_ram_bytes: 16 * 1024 * MIB_BYTES,
            cpu_count: NonZeroUsize::new(16).unwrap(),
            metadata_storage: StorageKind::Ssd,
            derived_storage: StorageKind::Ssd,
            search_index_storage: StorageKind::Ssd,
            warnings: Vec::new(),
        }
    }

    #[test]
    fn empty_config_resolves_defaults_and_disable_false_convention() {
        let host = hdd_host();
        let resolved = resolve_with_resources(&proto::Config::default(), &host)
            .expect("empty config must resolve cleanly");

        // All default-enabled features are ON by default
        assert!(resolved.dht.enable_bep42);
        assert!(resolved.dht.enable_incoming_announce_harvesting);
        assert!(resolved.crawler.filter.enable_bep47_padding_filter);
        assert!(!resolved.crawler.filter.reject_invalid_utf8);
        assert!(!resolved.crawler.filter.allow_private);
        assert!(!resolved.logging.json_format);

        assert_eq!(resolved.storage.data_dir, Path::new("./data"));
        assert_eq!(
            resolved.storage.metadata_db_path,
            Path::new("./data/metadata.db")
        );
        assert_eq!(resolved.storage.derived_dir, Path::new("./data/derived"));
        assert_eq!(
            resolved.storage.search_index_dir,
            Path::new("./data/search_index")
        );
        assert_eq!(resolved.storage.sqlite.page_size, SqlitePageSize::B32768);
        assert_eq!(resolved.storage.sqlite.synchronous, SqliteSynchronous::Full);
        assert_eq!(resolved.storage.sqlite.persist_batch_size.get(), 1000);
        assert_eq!(
            resolved.storage.sqlite.persist_batch_interval,
            Duration::from_secs(30)
        );
        assert_eq!(
            resolved.storage.sqlite.wal_checkpoint_interval,
            Duration::from_secs(300)
        );
        assert_eq!(resolved.storage.fjall.cache_size.as_mb(), 128);
        assert_eq!(resolved.storage.fjall.write_buffer_size.as_mb(), 64);
        assert_eq!(resolved.storage.fjall.compaction_workers.get(), 1);
        assert_eq!(resolved.storage.triage_cache.memory_size.as_mb(), 128);

        assert_eq!(DEFAULT_DHT_PORT, 33337);
        assert_eq!(
            Ipv4DhtEndpoint::default().addr(),
            "0.0.0.0:33337".parse().unwrap()
        );
        assert_eq!(
            Ipv6DhtEndpoint::default().addr(),
            "[::]:33337".parse().unwrap()
        );
        assert_eq!(
            resolved.dht.ip_families,
            IpFamilies::DualStack {
                v4: Ipv4DhtEndpoint::default(),
                v6: Ipv6DhtEndpoint::default(),
            }
        );
        assert_eq!(
            resolved
                .dht
                .bootstrap_nodes
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            DEFAULT_BOOTSTRAP_NODES
        );
        assert_eq!(
            DEFAULT_BOOTSTRAP_NODES,
            [
                "router.bittorrent.com:6881",
                "dht.transmissionbt.com:6881",
                "router.utorrent.com:6881",
                "dht.libtorrent.org:25401",
            ]
        );
        assert_eq!(
            resolved.metainfo.transports,
            PeerTransports::Both {
                tcp: TcpTransportConfig {
                    connect_timeout: Duration::from_millis(3000)
                },
                utp: UtpTransportConfig {
                    connect_timeout: Duration::from_millis(1500)
                },
            }
        );
        assert!(
            (resolved.metainfo.per_ip_limit.rps().get() - 1.0).abs() < f64::EPSILON,
            "expected default metainfo.per_ip_limit.rps == 1.0, got {}",
            resolved.metainfo.per_ip_limit.rps().get()
        );
        assert_eq!(resolved.metainfo.per_ip_limit.burst().get(), 2);
        assert_eq!(
            resolved.api,
            ApiConfigResolved::Enabled {
                listeners: ApiListeners::TcpOnly("127.0.0.1:8080".parse().unwrap()),
                scan_chunk_size: DEFAULT_SCAN_CHUNK_SIZE,
                max_concurrent_searches: DEFAULT_MAX_CONCURRENT_SEARCHES,
                web_ui_dir: None,
            }
        );
        assert_eq!(resolved.logging.level, LogLevel::Info);

        // Idempotence and to_proto() round-trip across differing host resources
        let reparsed = resolve_with_resources(&resolved.to_proto(), &ssd_host())
            .expect("to_proto round-trip must succeed");
        assert_eq!(reparsed, resolved);
    }

    #[test]
    fn search_config_defaults_and_auto_tuning_across_tiers_round_trip() {
        let resolved = resolve_with_resources(&proto::Config::default(), &hdd_host()).unwrap();
        assert_eq!(
            resolved.search,
            SearchConfigResolved::Enabled(SearchIndexConfigResolved {
                writer_memory_mb: MemorySizeMb::new(64, "search.writer_memory_mb").unwrap(),
                merge_threads: NonZeroUsize::new(1).unwrap(),
                commit_batch_size: NonZeroUsize::new(2_000).unwrap(),
                commit_interval: Duration::from_secs(60),
                rebuild_commit_batch_size: NonZeroUsize::new(250_000).unwrap(),
                max_indexed_name_tokens: NonZeroUsize::new(256).unwrap(),
                max_indexed_file_tokens: NonZeroUsize::new(2_048).unwrap(),
                max_token_bytes: NonZeroUsize::new(64).unwrap(),
                name_boost: PositiveF64::new(2.5, "search.name_boost").unwrap(),
                default_ranked_limit: NonZeroUsize::new(100).unwrap(),
                max_ranked_limit: NonZeroUsize::new(10_000).unwrap(),
                hydration_batch_size: NonZeroUsize::new(256).unwrap(),
            })
        );

        let ssd_resolved = resolve_with_resources(&proto::Config::default(), &ssd_host()).unwrap();
        match &ssd_resolved.search {
            SearchConfigResolved::Enabled(cfg) => {
                assert_eq!(cfg.writer_memory_mb.as_mb(), 256);
                assert_eq!(cfg.merge_threads.get(), 4);
            }
            SearchConfigResolved::Disabled => panic!("expected enabled search config"),
        }
        assert_eq!(
            resolve_with_resources(&ssd_resolved.to_proto(), &hdd_host()).unwrap(),
            ssd_resolved
        );
    }

    #[test]
    fn explicit_overrides_take_precedence_over_auto_tuning_and_partial_submessages_preserve_sibling_defaults()
     {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                sqlite: Some(proto::SqliteConfig {
                    page_size: Some(16_384),
                    ..Default::default()
                }),
                fjall: Some(proto::FjallConfig {
                    cache_mb: Some(256),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            crawler: Some(proto::CrawlerConfig {
                failed_hash_backoff: Some(proto::BackoffConfig {
                    max_retries: Some(5),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            dht: Some(proto::DhtConfig {
                outbound_per_ip_limit: Some(proto::RateLimitConfig {
                    rps: Some(3.5),
                    burst: None,
                }),
                ..Default::default()
            }),
            ..Default::default()
        };

        let resolved = resolve_with_resources(&raw, &hdd_host()).unwrap();
        // Explicit overrides applied
        assert_eq!(resolved.storage.sqlite.page_size, SqlitePageSize::B16384);
        assert_eq!(resolved.storage.fjall.cache_size.as_mb(), 256);
        assert_eq!(resolved.crawler.failed_hash_backoff.max_retries().get(), 5);
        assert_eq!(resolved.dht.outbound_per_ip_limit.rps().get(), 3.5);
        // Sibling defaults preserved
        assert_eq!(resolved.storage.sqlite.persist_batch_size.get(), 1000);
        assert_eq!(resolved.storage.fjall.compaction_workers.get(), 1);
        assert_eq!(
            resolved.crawler.failed_hash_backoff.initial_delay(),
            Duration::from_secs(3600)
        );
        assert_eq!(resolved.crawler.failed_hash_backoff.multiplier().get(), 4.0);
        assert_eq!(resolved.dht.outbound_per_ip_limit.burst().get(), 4);
    }

    #[test]
    fn valid_some_zero_semantics_are_preserved_distinct_from_defaults() {
        let raw = proto::Config {
            crawler: Some(proto::CrawlerConfig {
                filter: Some(proto::FilterConfig {
                    max_files_per_torrent: Some(0),
                    min_name_length: Some(0),
                    min_total_size_bytes: Some(0),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };

        let resolved = resolve_with_resources(&raw, &hdd_host()).unwrap();
        assert_eq!(resolved.crawler.filter.max_files_per_torrent, 0);
        assert_eq!(resolved.crawler.filter.min_name_length, 0);
        assert_eq!(resolved.crawler.filter.min_total_size_bytes, 0);

        let rt = resolve_with_resources(&resolved.to_proto(), &hdd_host()).unwrap();
        assert_eq!(rt.crawler.filter.max_files_per_torrent, 0);
        assert_eq!(rt.crawler.filter.min_name_length, 0);
    }

    #[test]
    fn storage_paths_and_conflict_detection_handle_normalization_and_boundaries() {
        for bad in ["", "   ", "/tmp/bad\0dir"] {
            for (field, storage) in [
                (
                    "storage.data_dir",
                    proto::StorageConfig {
                        data_dir: Some(bad.to_owned()),
                        ..Default::default()
                    },
                ),
                (
                    "storage.metadata_db_path",
                    proto::StorageConfig {
                        metadata_db_path: Some(bad.to_owned()),
                        ..Default::default()
                    },
                ),
                (
                    "storage.derived_dir",
                    proto::StorageConfig {
                        derived_dir: Some(bad.to_owned()),
                        ..Default::default()
                    },
                ),
                (
                    "storage.search_index_dir",
                    proto::StorageConfig {
                        search_index_dir: Some(bad.to_owned()),
                        ..Default::default()
                    },
                ),
            ] {
                let raw = proto::Config {
                    storage: Some(storage),
                    ..Default::default()
                };
                assert!(
                    matches!(
                        resolve_storage_paths(&raw),
                        Err(ConfigError::InvalidStoragePath { field: f, .. }) if f == field
                    ),
                    "expected InvalidStoragePath for {field}={bad:?}"
                );
            }
        }

        // Exact equality, nesting both ways, data_dir equality, traversal via .., "." derived_dir
        let conflicts = [
            ("./data", Some("./data/dir"), Some("./data/dir")),
            ("./data", Some("./data/sub/../dir"), Some("./data/dir")),
            ("./data", Some("./data"), Some("./data/derived")),
            (
                "./data",
                Some("./data/derived/meta.db"),
                Some("./data/derived"),
            ),
            ("./data", Some("./data/meta.db"), Some("./data/meta.db/sub")),
            ("./data", Some("./data/meta.db"), Some("./data/derived/..")),
            (".", Some("metadata.db"), Some(".")),
        ];
        for (data, meta, derived) in conflicts {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    data_dir: Some(data.to_owned()),
                    metadata_db_path: meta.map(str::to_owned),
                    derived_dir: derived.map(str::to_owned),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_storage_paths(&raw),
                    Err(ConfigError::StoragePathConflict { .. })
                ),
                "expected conflict for data={data}, meta={meta:?}, derived={derived:?}"
            );
        }

        // Disjoint sibling paths succeed
        let ok_raw = proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some("./data".to_owned()),
                metadata_db_path: Some("/mnt/hdd/bt/metadata.db".to_owned()),
                derived_dir: Some("/mnt/ssd/bt/derived".to_owned()),
                search_index_dir: Some("/mnt/ssd/bt/search_index".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let (meta_p, derived_p, search_p) = resolve_storage_paths(&ok_raw).unwrap();
        assert_eq!(meta_p, Path::new("/mnt/hdd/bt/metadata.db"));
        assert_eq!(derived_p, Path::new("/mnt/ssd/bt/derived"));
        assert_eq!(search_p, Path::new("/mnt/ssd/bt/search_index"));
    }

    #[test]
    fn storage_page_size_and_enum_validation_fail_fast() {
        let host = hdd_host();

        for (ps, valid) in [
            (256, false),
            (512, true),
            (1000, false),
            (65_536, true),
            (131_072, false),
        ] {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    sqlite: Some(proto::SqliteConfig {
                        page_size: Some(ps),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert_eq!(
                resolve_with_resources(&raw, &host).is_ok(),
                valid,
                "page_size={ps}"
            );
        }

        let bad_sync = proto::Config {
            storage: Some(proto::StorageConfig {
                sqlite: Some(proto::SqliteConfig {
                    synchronous: 99,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(matches!(
            resolve_with_resources(&bad_sync, &host),
            Err(ConfigError::InvalidEnumValue {
                field: "storage.sqlite.synchronous",
                value: 99
            })
        ));

        let bad_lvl = proto::Config {
            logging: Some(proto::LoggingConfig {
                level: 99,
                json_format: false,
            }),
            ..Default::default()
        };
        assert!(matches!(
            resolve_with_resources(&bad_lvl, &host),
            Err(ConfigError::InvalidEnumValue {
                field: "logging.level",
                value: 99
            })
        ));
    }

    #[test]
    fn storage_memory_bounds_and_zero_intervals_fail_fast() {
        let host = hdd_host();

        for (mb, valid) in [
            (0, false),
            (1, true),
            (MAX_MEMORY_MB, true),
            (MAX_MEMORY_MB + 1, false),
        ] {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    fjall: Some(proto::FjallConfig {
                        cache_mb: Some(mb),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert_eq!(
                resolve_with_resources(&raw, &host).is_ok(),
                valid,
                "cache_mb={mb}"
            );
        }
        let max_mem = MemorySizeMb::new(MAX_MEMORY_MB, "test").unwrap();
        assert_eq!(max_mem.as_bytes(), 1024 * 1024 * 1024 * 1024);

        for cfg in [
            proto::Config {
                storage: Some(proto::StorageConfig {
                    sqlite: Some(proto::SqliteConfig {
                        persist_batch_size: Some(0),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
            proto::Config {
                storage: Some(proto::StorageConfig {
                    sqlite: Some(proto::SqliteConfig {
                        persist_batch_interval_secs: Some(0),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
            proto::Config {
                storage: Some(proto::StorageConfig {
                    sqlite: Some(proto::SqliteConfig {
                        wal_checkpoint_interval_secs: Some(0),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
            proto::Config {
                storage: Some(proto::StorageConfig {
                    fjall: Some(proto::FjallConfig {
                        write_buffer_mb: Some(0),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
            proto::Config {
                storage: Some(proto::StorageConfig {
                    fjall: Some(proto::FjallConfig {
                        compaction_workers: Some(0),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
            proto::Config {
                storage: Some(proto::StorageConfig {
                    fjall: Some(proto::FjallConfig {
                        stats_flush_interval_secs: Some(0),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
            proto::Config {
                storage: Some(proto::StorageConfig {
                    triage_cache: Some(proto::TriageCacheConfig { memory_mb: Some(0) }),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ] {
            assert!(resolve_with_resources(&cfg, &host).is_err());
        }
    }

    #[test]
    fn dht_ip_families_and_listen_endpoints_validate() {
        let host = hdd_host();

        let both_disabled = proto::Config {
            dht: Some(proto::DhtConfig {
                disable_ipv4: true,
                disable_ipv6: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(resolve_with_resources(&both_disabled, &host).is_err());

        let v4_only = resolve_with_resources(
            &proto::Config {
                dht: Some(proto::DhtConfig {
                    disable_ipv6: true,
                    listen_ipv4: Some("192.0.2.1:6882".to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();
        assert!(matches!(v4_only.dht.ip_families, IpFamilies::V4Only(_)));
        assert_eq!(
            resolve_with_resources(&v4_only.to_proto(), &host).unwrap(),
            v4_only
        );

        let v6_only = resolve_with_resources(
            &proto::Config {
                dht: Some(proto::DhtConfig {
                    disable_ipv4: true,
                    listen_ipv6: Some("[2001:db8::1]:6883".to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();
        assert!(matches!(v6_only.dht.ip_families, IpFamilies::V6Only(_)));
        assert_eq!(
            resolve_with_resources(&v6_only.to_proto(), &host).unwrap(),
            v6_only
        );

        for bad_v4 in ["", "0.0.0.0:0", "not-an-ip:6881", "[::]:6881"] {
            let raw = proto::Config {
                dht: Some(proto::DhtConfig {
                    listen_ipv4: Some(bad_v4.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                resolve_with_resources(&raw, &host).is_err(),
                "bad_v4={bad_v4}"
            );
        }
        for bad_v6 in [
            "",
            "[::]:0",
            "[::ffff:1.2.3.4]:6881",
            "127.0.0.1:6881",
            ":::6881",
        ] {
            let raw = proto::Config {
                dht: Some(proto::DhtConfig {
                    listen_ipv6: Some(bad_v6.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                resolve_with_resources(&raw, &host).is_err(),
                "bad_v6={bad_v6}"
            );
        }
    }

    #[test]
    fn dht_limits_and_rate_limits_validate() {
        let host = hdd_host();

        for (vn, ok) in [(0, false), (1, true), (256, true), (257, false)] {
            let raw = proto::Config {
                dht: Some(proto::DhtConfig {
                    virtual_nodes_per_family: Some(vn),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert_eq!(resolve_with_resources(&raw, &host).is_ok(), ok);
        }

        assert!(
            resolve_with_resources(
                &proto::Config {
                    dht: Some(proto::DhtConfig {
                        k_bucket_size: Some(64),
                        max_nodes_per_family: Some(64),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &host
            )
            .is_ok()
        );
        assert!(
            resolve_with_resources(
                &proto::Config {
                    dht: Some(proto::DhtConfig {
                        k_bucket_size: Some(65),
                        max_nodes_per_family: Some(64),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &host
            )
            .is_err()
        );

        for bad_rps in [0.0, -0.0, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let raw = proto::Config {
                dht: Some(proto::DhtConfig {
                    inbound_global_limit: Some(proto::RateLimitConfig {
                        rps: Some(bad_rps),
                        burst: Some(10),
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(resolve_with_resources(&raw, &host).is_err());
        }
        assert!(
            resolve_with_resources(
                &proto::Config {
                    dht: Some(proto::DhtConfig {
                        inbound_per_ip_limit: Some(proto::RateLimitConfig {
                            rps: Some(1.0),
                            burst: Some(0),
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &host
            )
            .is_err()
        );
    }

    #[test]
    fn bootstrap_node_parsing_and_default_disable_validate() {
        let host = hdd_host();

        assert!(
            resolve_with_resources(
                &proto::Config {
                    dht: Some(proto::DhtConfig {
                        disable_default_bootstrap_nodes: true,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &host
            )
            .is_err()
        );

        assert!(matches!(
            BootstrapNode::parse("1.2.3.4:6881").unwrap().kind(),
            BootstrapNodeKind::SocketAddr(_)
        ));
        assert!(matches!(
            BootstrapNode::parse("[2001:db8::1]:6881").unwrap().kind(),
            BootstrapNodeKind::SocketAddr(_)
        ));
        assert!(matches!(
            BootstrapNode::parse("router.bittorrent.com:6881")
                .unwrap()
                .kind(),
            BootstrapNodeKind::Domain {
                host: "router.bittorrent.com",
                ..
            }
        ));
        for bad_boot in [
            "",
            ":6881",
            "router.bittorrent.com",
            "router.bittorrent.com:0",
            "router.bittorrent.com:65536",
            "router.bittorrent.com:+6881",
            "1.2.3.4:0",
            "999.999.999.999:6881",
            "[2001:db8::1:6881",
            "2001:db8::1:6881",
            "[router.bittorrent.com]:6881",
            "router.bittorrent.com:6881 ",
            "bad\nhost:6881",
        ] {
            assert!(
                BootstrapNode::parse(bad_boot).is_err(),
                "expected invalid bootstrap node: {bad_boot:?}"
            );
        }
    }

    #[test]
    fn metainfo_transports_size_and_hedging_validate() {
        let host = hdd_host();

        assert!(
            resolve_with_resources(
                &proto::Config {
                    metainfo: Some(proto::MetainfoConfig {
                        disable_tcp: true,
                        disable_utp: true,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &host
            )
            .is_err()
        );

        for (sz, ok) in [
            (0, false),
            (16_383, false),
            (16_384, true),
            (DEFAULT_METADATA_SIZE_BYTES, true),
            (67_108_864, true),
            (67_108_865, false),
        ] {
            if ok {
                let limit = MetadataSizeLimit::new(sz).expect("valid MetadataSizeLimit");
                assert_eq!(limit.get(), sz);
                assert_eq!(limit.get_nonzero().get(), sz);
            } else {
                assert!(MetadataSizeLimit::new(sz).is_err());
            }
            if let Ok(sz_u32) = u32::try_from(sz) {
                let raw = proto::Config {
                    metainfo: Some(proto::MetainfoConfig {
                        max_metadata_size_bytes: Some(sz_u32),
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                assert_eq!(resolve_with_resources(&raw, &host).is_ok(), ok);
            }
        }

        assert!(
            resolve_with_resources(
                &proto::Config {
                    metainfo: Some(proto::MetainfoConfig {
                        hedged_peers_in_flight: Some(6),
                        max_peers_per_torrent: Some(6),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &host
            )
            .is_ok()
        );
        assert!(
            resolve_with_resources(
                &proto::Config {
                    metainfo: Some(proto::MetainfoConfig {
                        hedged_peers_in_flight: Some(7),
                        max_peers_per_torrent: Some(6),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &host
            )
            .is_err()
        );
    }

    #[test]
    fn crawler_backoff_and_filter_bounds_validate() {
        let host = hdd_host();

        for bad_backoff in [
            proto::BackoffConfig {
                initial_delay_secs: Some(0),
                ..Default::default()
            },
            proto::BackoffConfig {
                initial_delay_secs: Some(100),
                max_delay_secs: Some(99),
                ..Default::default()
            },
            proto::BackoffConfig {
                multiplier: Some(0.99),
                ..Default::default()
            },
            proto::BackoffConfig {
                multiplier: Some(f64::NAN),
                ..Default::default()
            },
            proto::BackoffConfig {
                multiplier: Some(f64::INFINITY),
                ..Default::default()
            },
            proto::BackoffConfig {
                multiplier: Some(f64::NEG_INFINITY),
                ..Default::default()
            },
            proto::BackoffConfig {
                max_retries: Some(0),
                ..Default::default()
            },
        ] {
            let raw = proto::Config {
                crawler: Some(proto::CrawlerConfig {
                    failed_hash_backoff: Some(bad_backoff),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(resolve_with_resources(&raw, &host).is_err());
        }

        assert!(
            resolve_with_resources(
                &proto::Config {
                    crawler: Some(proto::CrawlerConfig {
                        filter: Some(proto::FilterConfig {
                            max_files_per_torrent: Some(10_000),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &host
            )
            .is_ok()
        );
        assert!(
            resolve_with_resources(
                &proto::Config {
                    crawler: Some(proto::CrawlerConfig {
                        filter: Some(proto::FilterConfig {
                            max_files_per_torrent: Some(10_001),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &host
            )
            .is_err()
        );
    }

    #[test]
    fn api_listener_truth_table_covers_all_combinations() {
        let host = hdd_host();

        let default_api = resolve_with_resources(&proto::Config::default(), &host).unwrap();
        assert!(matches!(
            default_api.api,
            ApiConfigResolved::Enabled {
                listeners: ApiListeners::TcpOnly(addr),
                ..
            } if addr == "127.0.0.1:8080".parse::<SocketAddr>().unwrap()
        ));

        let unix_only = resolve_with_resources(
            &proto::Config {
                api: Some(proto::ApiConfig {
                    listen_unix: Some("/run/btindexer/api.sock".to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();
        assert!(matches!(
            unix_only.api,
            ApiConfigResolved::Enabled {
                listeners: ApiListeners::UnixOnly(ref u),
                ..
            } if u.path.as_str() == "/run/btindexer/api.sock" && u.mode.get() == 0o600
        ));
        assert_eq!(
            resolve_with_resources(&unix_only.to_proto(), &host).unwrap(),
            unix_only
        );

        let tcp_only = resolve_with_resources(
            &proto::Config {
                api: Some(proto::ApiConfig {
                    listen_addr: Some("127.0.0.1:9090".to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();
        assert!(matches!(
            tcp_only.api,
            ApiConfigResolved::Enabled {
                listeners: ApiListeners::TcpOnly(addr),
                ..
            } if addr == "127.0.0.1:9090".parse::<SocketAddr>().unwrap()
        ));

        let both = resolve_with_resources(
            &proto::Config {
                api: Some(proto::ApiConfig {
                    listen_addr: Some("127.0.0.1:9090".to_owned()),
                    listen_unix: Some("/run/btindexer/api.sock".to_owned()),
                    unix_socket_mode: Some(0o660),
                    scan_chunk_size: Some(8192),
                    max_concurrent_searches: Some(16),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();
        assert!(matches!(
            both.api,
            ApiConfigResolved::Enabled {
                listeners: ApiListeners::Both { .. },
                ..
            }
        ));
        assert_eq!(
            resolve_with_resources(&both.to_proto(), &host).unwrap(),
            both
        );
    }

    #[test]
    fn api_disable_contradictions_and_uds_boundaries_fail_fast() {
        let host = hdd_host();

        let disabled_ok = resolve_with_resources(
            &proto::Config {
                api: Some(proto::ApiConfig {
                    disable_api: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();
        assert_eq!(disabled_ok.api, ApiConfigResolved::Disabled);
        assert_eq!(
            resolve_with_resources(&disabled_ok.to_proto(), &host).unwrap(),
            disabled_ok
        );

        for bad_disabled in [
            proto::ApiConfig {
                disable_api: true,
                listen_addr: Some("127.0.0.1:8080".to_owned()),
                ..Default::default()
            },
            proto::ApiConfig {
                disable_api: true,
                listen_unix: Some("/tmp/api.sock".to_owned()),
                ..Default::default()
            },
            proto::ApiConfig {
                disable_api: true,
                unix_socket_mode: Some(0o600),
                ..Default::default()
            },
            proto::ApiConfig {
                disable_api: true,
                scan_chunk_size: Some(4096),
                ..Default::default()
            },
            proto::ApiConfig {
                disable_api: true,
                max_concurrent_searches: Some(8),
                ..Default::default()
            },
            proto::ApiConfig {
                disable_api: true,
                web_ui_dir: Some("/var/www/btindexer".to_owned()),
                ..Default::default()
            },
        ] {
            assert!(matches!(
                resolve_with_resources(
                    &proto::Config {
                        api: Some(bad_disabled),
                        ..Default::default()
                    },
                    &host
                ),
                Err(ConfigError::InvalidConstraint(_))
            ));
        }

        let len_107 = format!("/{}", "a".repeat(106));
        let len_108 = format!("/{}", "a".repeat(107));
        assert!(UnixSocketPath::parse(&len_107).is_ok());
        assert!(UnixSocketPath::parse(&len_108).is_err());
        assert!(UnixSocketPath::parse("/tmp/dir/").is_err());
        assert!(UnixSocketPath::parse("\0abstract").is_err());
        assert!(UnixSocketPath::parse("/tmp/a\0b").is_err());
        assert!(UnixSocketPath::parse("").is_err());

        assert!(UnixSocketMode::new(0).is_err());
        assert!(UnixSocketMode::new(0o001).is_ok());
        assert!(UnixSocketMode::new(0o600).is_ok());
        assert!(UnixSocketMode::new(0o777).is_ok());
        assert!(UnixSocketMode::new(0o1000).is_err());

        assert!(
            resolve_with_resources(
                &proto::Config {
                    api: Some(proto::ApiConfig {
                        unix_socket_mode: Some(0o600),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &host
            )
            .is_err()
        );
    }

    #[test]
    fn peer_transports_single_protocol_variants_and_round_trip() {
        let host = hdd_host();

        let tcp_only = resolve_with_resources(
            &proto::Config {
                metainfo: Some(proto::MetainfoConfig {
                    disable_utp: true,
                    tcp_connect_timeout_ms: Some(4500),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();
        assert_eq!(
            tcp_only.metainfo.transports,
            PeerTransports::TcpOnly(TcpTransportConfig {
                connect_timeout: Duration::from_millis(4500),
            })
        );
        assert_eq!(
            resolve_with_resources(&tcp_only.to_proto(), &host).unwrap(),
            tcp_only
        );

        let utp_only = resolve_with_resources(
            &proto::Config {
                metainfo: Some(proto::MetainfoConfig {
                    disable_tcp: true,
                    utp_connect_timeout_ms: Some(5500),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();
        assert_eq!(
            utp_only.metainfo.transports,
            PeerTransports::UtpOnly(UtpTransportConfig {
                connect_timeout: Duration::from_millis(5500),
            })
        );
        assert_eq!(
            resolve_with_resources(&utp_only.to_proto(), &host).unwrap(),
            utp_only
        );
    }

    #[test]
    fn api_listen_addr_and_tuning_zero_values_fail_fast() {
        let host = hdd_host();

        let cases = [
            (
                "empty listen_addr",
                proto::ApiConfig {
                    listen_addr: Some(String::new()),
                    ..Default::default()
                },
            ),
            (
                "whitespace listen_addr",
                proto::ApiConfig {
                    listen_addr: Some("   ".to_owned()),
                    ..Default::default()
                },
            ),
            (
                "malformed listen_addr",
                proto::ApiConfig {
                    listen_addr: Some("not-an-ip:8080".to_owned()),
                    ..Default::default()
                },
            ),
            (
                "scan_chunk_size == 0",
                proto::ApiConfig {
                    scan_chunk_size: Some(0),
                    ..Default::default()
                },
            ),
            (
                "max_concurrent_searches == 0",
                proto::ApiConfig {
                    max_concurrent_searches: Some(0),
                    ..Default::default()
                },
            ),
        ];

        for (label, api) in cases {
            let raw = proto::Config {
                api: Some(api),
                ..Default::default()
            };
            assert!(
                resolve_with_resources(&raw, &host).is_err(),
                "expected error for {label}"
            );
        }
    }

    #[test]
    fn dht_zero_numeric_fields_fail_fast() {
        let host = hdd_host();

        let cases = [
            (
                "dht.k_bucket_size",
                proto::DhtConfig {
                    k_bucket_size: Some(0),
                    ..Default::default()
                },
            ),
            (
                "dht.max_nodes_per_family",
                proto::DhtConfig {
                    max_nodes_per_family: Some(0),
                    ..Default::default()
                },
            ),
            (
                "dht.query_timeout_ms",
                proto::DhtConfig {
                    query_timeout_ms: Some(0),
                    ..Default::default()
                },
            ),
            (
                "dht.bep51_interval_clamp_secs",
                proto::DhtConfig {
                    bep51_interval_clamp_secs: Some(0),
                    ..Default::default()
                },
            ),
            (
                "dht.bep51_zero_yield_backoff_secs",
                proto::DhtConfig {
                    bep51_zero_yield_backoff_secs: Some(0),
                    ..Default::default()
                },
            ),
            (
                "dht.find_node_target_rotate_secs",
                proto::DhtConfig {
                    find_node_target_rotate_secs: Some(0),
                    ..Default::default()
                },
            ),
        ];

        for (field, dht) in cases {
            let raw = proto::Config {
                dht: Some(dht),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, &host),
                    Err(ConfigError::InvalidIntegerField { field: f, .. }) if f == field
                ),
                "expected InvalidIntegerField for {field}"
            );
        }
    }

    #[test]
    fn metainfo_zero_numeric_fields_fail_fast() {
        let host = hdd_host();

        let metainfo_cases = [
            (
                "metainfo.tcp_connect_timeout_ms",
                proto::MetainfoConfig {
                    tcp_connect_timeout_ms: Some(0),
                    ..Default::default()
                },
            ),
            (
                "metainfo.utp_connect_timeout_ms",
                proto::MetainfoConfig {
                    utp_connect_timeout_ms: Some(0),
                    ..Default::default()
                },
            ),
            (
                "metainfo.fetch_timeout_ms",
                proto::MetainfoConfig {
                    fetch_timeout_ms: Some(0),
                    ..Default::default()
                },
            ),
            (
                "metainfo.hedged_peers_in_flight",
                proto::MetainfoConfig {
                    hedged_peers_in_flight: Some(0),
                    ..Default::default()
                },
            ),
            (
                "metainfo.max_peers_per_torrent",
                proto::MetainfoConfig {
                    max_peers_per_torrent: Some(0),
                    ..Default::default()
                },
            ),
        ];
        for (field, metainfo) in metainfo_cases {
            let raw = proto::Config {
                metainfo: Some(metainfo),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, &host),
                    Err(ConfigError::InvalidIntegerField { field: f, .. }) if f == field
                ),
                "expected InvalidIntegerField for {field}"
            );
        }
    }

    #[test]
    fn crawler_zero_numeric_fields_fail_fast() {
        let host = hdd_host();

        let crawler_cases = [
            (
                "crawler.find_node_concurrency",
                proto::CrawlerConfig {
                    find_node_concurrency: Some(0),
                    ..Default::default()
                },
            ),
            (
                "crawler.sample_concurrency",
                proto::CrawlerConfig {
                    sample_concurrency: Some(0),
                    ..Default::default()
                },
            ),
            (
                "crawler.get_peers_concurrency",
                proto::CrawlerConfig {
                    get_peers_concurrency: Some(0),
                    ..Default::default()
                },
            ),
            (
                "crawler.metadata_fetch_concurrency",
                proto::CrawlerConfig {
                    metadata_fetch_concurrency: Some(0),
                    ..Default::default()
                },
            ),
            (
                "crawler.channel_capacity",
                proto::CrawlerConfig {
                    channel_capacity: Some(0),
                    ..Default::default()
                },
            ),
            (
                "crawler.triage_batch_size",
                proto::CrawlerConfig {
                    triage_batch_size: Some(0),
                    ..Default::default()
                },
            ),
            (
                "crawler.triage_batch_wait_ms",
                proto::CrawlerConfig {
                    triage_batch_wait_ms: Some(0),
                    ..Default::default()
                },
            ),
        ];
        for (field, crawler) in crawler_cases {
            let raw = proto::Config {
                crawler: Some(crawler),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, &host),
                    Err(ConfigError::InvalidIntegerField { field: f, .. }) if f == field
                ),
                "expected InvalidIntegerField for {field}"
            );
        }
    }

    #[test]
    fn dht_node_persistence_defaults_and_disable_validate() {
        let host = hdd_host();

        // Default config enables persistence inside data_dir with cap min(4000, 2000) = 2000
        let default_resolved = resolve_with_resources(&proto::Config::default(), &host).unwrap();
        assert_eq!(
            default_resolved.dht.node_persistence,
            NodePersistenceConfig::Enabled {
                path: PathBuf::from("./data/dht_nodes.pb"),
                max_nodes_per_family: NonZeroUsize::new(DEFAULT_MAX_PERSISTED_NODES_CAP).unwrap(),
            }
        );

        // Custom data_dir and smaller max_nodes_per_family cap default persistence cap
        let capped = resolve_with_resources(
            &proto::Config {
                storage: Some(proto::StorageConfig {
                    data_dir: Some("/var/lib/bt".to_owned()),
                    ..Default::default()
                }),
                dht: Some(proto::DhtConfig {
                    max_nodes_per_family: Some(500),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();
        assert_eq!(
            capped.dht.node_persistence,
            NodePersistenceConfig::Enabled {
                path: PathBuf::from("/var/lib/bt/dht_nodes.pb"),
                max_nodes_per_family: NonZeroUsize::new(500).unwrap(),
            }
        );
        assert_eq!(
            resolve_with_resources(&capped.to_proto(), &host).unwrap(),
            capped
        );

        // Larger max_nodes_per_family still defaults persistence cap to 2000
        let uncapped = resolve_with_resources(
            &proto::Config {
                dht: Some(proto::DhtConfig {
                    max_nodes_per_family: Some(5000),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();
        assert_eq!(
            uncapped.dht.node_persistence,
            NodePersistenceConfig::Enabled {
                path: PathBuf::from("./data/dht_nodes.pb"),
                max_nodes_per_family: NonZeroUsize::new(DEFAULT_MAX_PERSISTED_NODES_CAP).unwrap(),
            }
        );

        // disable_node_persistence: true resolves to Disabled and round-trips
        let disabled = resolve_with_resources(
            &proto::Config {
                dht: Some(proto::DhtConfig {
                    disable_node_persistence: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();
        assert_eq!(
            disabled.dht.node_persistence,
            NodePersistenceConfig::Disabled
        );
        assert_eq!(
            resolve_with_resources(&disabled.to_proto(), &host).unwrap(),
            disabled
        );
    }

    #[test]
    fn dht_node_persistence_disable_contradictions_and_cap_bounds_validate() {
        let host = hdd_host();

        // disable_node_persistence: true with explicit path or cap -> InvalidConstraint
        for bad_disabled in [
            proto::DhtConfig {
                disable_node_persistence: true,
                persisted_nodes_path: Some("/tmp/dht_nodes.pb".to_owned()),
                ..Default::default()
            },
            proto::DhtConfig {
                disable_node_persistence: true,
                max_persisted_nodes_per_family: Some(100),
                ..Default::default()
            },
            proto::DhtConfig {
                disable_node_persistence: true,
                persisted_nodes_path: Some("/tmp/dht_nodes.pb".to_owned()),
                max_persisted_nodes_per_family: Some(100),
                ..Default::default()
            },
        ] {
            let raw = proto::Config {
                dht: Some(bad_disabled),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, &host),
                    Err(ConfigError::InvalidConstraint(_))
                ),
                "expected InvalidConstraint for disabled persistence with explicit overrides"
            );
        }

        // max_persisted_nodes_per_family bounds [1, 65_536]
        for (cap, valid) in [
            (0, false),
            (1, true),
            (u32::try_from(MAX_PERSISTED_NODES_PER_FAMILY).unwrap(), true),
            (
                u32::try_from(MAX_PERSISTED_NODES_PER_FAMILY + 1).unwrap(),
                false,
            ),
        ] {
            let raw = proto::Config {
                dht: Some(proto::DhtConfig {
                    max_persisted_nodes_per_family: Some(cap),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let res = resolve_with_resources(&raw, &host);
            if valid {
                let cfg = res.unwrap_or_else(|e| panic!("expected ok for cap={cap}: {e}"));
                assert_eq!(
                    cfg.dht.node_persistence,
                    NodePersistenceConfig::Enabled {
                        path: PathBuf::from("./data/dht_nodes.pb"),
                        max_nodes_per_family: NonZeroUsize::new(usize::try_from(cap).unwrap())
                            .unwrap(),
                    }
                );
                assert_eq!(resolve_with_resources(&cfg.to_proto(), &host).unwrap(), cfg);
            } else {
                assert!(
                    matches!(
                        res,
                        Err(ConfigError::InvalidIntegerField {
                            field: "dht.max_persisted_nodes_per_family",
                            ..
                        })
                    ),
                    "expected InvalidIntegerField for cap={cap}"
                );
            }
        }
    }

    #[test]
    fn dht_persisted_nodes_path_syntax_rejects_invalid_and_directory_paths() {
        let host = hdd_host();

        for bad in [
            "",
            "   ",
            "/tmp/bad\0nodes.pb",
            "/tmp/dir/",
            "foo\\",
            ".",
            "..",
            "foo/.",
            "foo\\.",
            "foo/..",
            "a/b/../..",
            "/",
            "\\",
        ] {
            let raw = proto::Config {
                dht: Some(proto::DhtConfig {
                    persisted_nodes_path: Some(bad.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, &host),
                    Err(ConfigError::InvalidStoragePath {
                        field: "dht.persisted_nodes_path",
                        ..
                    })
                ),
                "expected InvalidStoragePath for persisted_nodes_path={bad:?}"
            );
        }

        for good in [
            "dht_nodes.pb",
            ".hidden.pb",
            "foo/file.",
            "./data/custom nodes 日本語.pb",
            "a/../b.pb",
        ] {
            let raw = proto::Config {
                dht: Some(proto::DhtConfig {
                    persisted_nodes_path: Some(good.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let cfg = resolve_with_resources(&raw, &host)
                .unwrap_or_else(|e| panic!("expected ok for persisted_nodes_path={good:?}: {e}"));
            assert_eq!(resolve_with_resources(&cfg.to_proto(), &host).unwrap(), cfg);
        }
    }

    fn assert_storage_path_conflicts(
        cases: &[(&str, Option<&str>, Option<&str>, &str)],
        host: &HostResources,
    ) {
        for &(data_dir, meta, derived, persisted) in cases {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    data_dir: Some(data_dir.to_owned()),
                    metadata_db_path: meta.map(str::to_owned),
                    derived_dir: derived.map(str::to_owned),
                    ..Default::default()
                }),
                dht: Some(proto::DhtConfig {
                    persisted_nodes_path: Some(persisted.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, host),
                    Err(ConfigError::StoragePathConflict { .. })
                ),
                "expected StoragePathConflict for data={data_dir}, meta={meta:?}, derived={derived:?}, persisted={persisted}"
            );
        }
    }

    #[test]
    fn dht_persisted_nodes_path_data_dir_and_metadata_conflicts_fail_fast() {
        let host = hdd_host();

        // Valid baseline: persisted_nodes_path inside data_dir (including "." data_dir)
        for (data_dir, persisted) in [
            ("./data", Some("./data/dht_nodes.pb")),
            ("./data", Some("./data/sub/dht_nodes.pb")),
            (".", Some("dht_nodes.pb")),
        ] {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    data_dir: Some(data_dir.to_owned()),
                    ..Default::default()
                }),
                dht: Some(proto::DhtConfig {
                    persisted_nodes_path: persisted.map(str::to_owned),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                resolve_with_resources(&raw, &host).is_ok(),
                "expected ok for data_dir={data_dir}, persisted={persisted:?}"
            );
        }

        assert_storage_path_conflicts(
            &[
                ("./data", None, None, "./data"),
                ("./data/sub", None, None, "./data"),
                (
                    "./data",
                    Some("./data/metadata.db"),
                    None,
                    "./data/metadata.db",
                ),
                (
                    "./data",
                    Some("./data/metadata.db"),
                    None,
                    "./data/metadata.db/nodes.pb",
                ),
                ("./data", Some("./data/sub/metadata.db"), None, "./data/sub"),
                (
                    "./data",
                    Some("./data/metadata.db"),
                    None,
                    "./data/metadata.db-wal",
                ),
                (
                    "./data",
                    Some("./data/metadata.db"),
                    None,
                    "./data/metadata.db-shm",
                ),
                (
                    "./data",
                    Some("./data/metadata.db"),
                    None,
                    "./data/metadata.db-journal",
                ),
                (
                    "./data",
                    Some("./data/metadata.db"),
                    None,
                    "./data/metadata.db-wal/nodes.pb",
                ),
            ],
            &host,
        );
    }

    #[test]
    fn dht_persisted_nodes_path_derived_and_relative_conflicts_fail_fast() {
        let host = hdd_host();

        assert_storage_path_conflicts(
            &[
                ("./data", None, Some("./data/derived"), "./data/derived"),
                (
                    "./data",
                    None,
                    Some("./data/derived"),
                    "./data/derived/dht_nodes.pb",
                ),
                ("./data", None, Some("./data/derived/sub"), "./data/derived"),
                (
                    "./data",
                    None,
                    Some("./data/derived"),
                    "./data/derived.lock",
                ),
                (
                    "./data",
                    None,
                    Some("./data/derived"),
                    "./data/derived.lock/nodes.pb",
                ),
                (".", Some("meta.db"), Some("derived"), "derived/nodes.pb"),
                (".", Some("meta.db"), Some("derived"), "derived.lock"),
                (".", Some("meta.db"), Some("derived"), "meta.db-wal"),
            ],
            &host,
        );
    }

    #[test]
    fn dht_persisted_nodes_path_api_unix_conflicts_fail_fast() {
        let host = hdd_host();

        // Conflicts with api.listen_unix for both default and explicit paths, UnixOnly & Both
        let api_conflicts = [
            // Default <data_dir>/dht_nodes.pb vs api.listen_unix (UnixOnly)
            ("./data", None, None, "./data/dht_nodes.pb"),
            (".", None, None, "dht_nodes.pb"),
            // Default <data_dir>/dht_nodes.pb vs api.listen_unix (Both)
            (
                "./data",
                None,
                Some("127.0.0.1:8080"),
                "./data/dht_nodes.pb/api.sock",
            ),
            // Explicit persisted_nodes_path vs api.listen_unix (bidirectional)
            ("./data", Some("/run/bt/nodes.pb"), None, "/run/bt/nodes.pb"),
            ("./data", Some("/run/bt/dir/nodes.pb"), None, "/run/bt/dir"),
            (
                "./data",
                Some("/run/bt/dir"),
                Some("127.0.0.1:8080"),
                "/run/bt/dir/api.sock",
            ),
        ];
        for (data_dir, persisted, listen_addr, listen_unix) in api_conflicts {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    data_dir: Some(data_dir.to_owned()),
                    ..Default::default()
                }),
                dht: Some(proto::DhtConfig {
                    persisted_nodes_path: persisted.map(str::to_owned),
                    ..Default::default()
                }),
                api: Some(proto::ApiConfig {
                    listen_addr: listen_addr.map(str::to_owned),
                    listen_unix: Some(listen_unix.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, &host),
                    Err(ConfigError::StoragePathConflict { .. })
                ),
                "expected StoragePathConflict for data={data_dir}, persisted={persisted:?}, listen_addr={listen_addr:?}, listen_unix={listen_unix}"
            );
        }

        // Disabled node persistence does not conflict with default path
        let disabled_no_conflict = proto::Config {
            dht: Some(proto::DhtConfig {
                disable_node_persistence: true,
                ..Default::default()
            }),
            api: Some(proto::ApiConfig {
                listen_unix: Some("./data/dht_nodes.pb".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(resolve_with_resources(&disabled_no_conflict, &host).is_ok());
    }

    struct SearchIntBoundaryCase {
        label: &'static str,
        values: &'static [(u32, bool)],
        make_cfg: fn(u32) -> proto::SearchConfig,
    }

    #[test]
    fn search_config_disable_contradictions_fail_fast() {
        let host = hdd_host();

        let disabled = resolve_with_resources(
            &proto::Config {
                search: Some(proto::SearchConfig {
                    disable_search_index: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();
        assert_eq!(disabled.search, SearchConfigResolved::Disabled);
        assert_eq!(
            resolve_with_resources(&disabled.to_proto(), &ssd_host()).unwrap(),
            disabled
        );

        let disabled_contradictions = [
            proto::SearchConfig {
                disable_search_index: true,
                writer_memory_mb: Some(64),
                ..Default::default()
            },
            proto::SearchConfig {
                disable_search_index: true,
                merge_threads: Some(1),
                ..Default::default()
            },
            proto::SearchConfig {
                disable_search_index: true,
                commit_batch_size: Some(2_000),
                ..Default::default()
            },
            proto::SearchConfig {
                disable_search_index: true,
                commit_interval_secs: Some(60),
                ..Default::default()
            },
            proto::SearchConfig {
                disable_search_index: true,
                rebuild_commit_batch_size: Some(250_000),
                ..Default::default()
            },
            proto::SearchConfig {
                disable_search_index: true,
                max_indexed_name_tokens: Some(256),
                ..Default::default()
            },
            proto::SearchConfig {
                disable_search_index: true,
                max_indexed_file_tokens: Some(2_048),
                ..Default::default()
            },
            proto::SearchConfig {
                disable_search_index: true,
                max_token_bytes: Some(64),
                ..Default::default()
            },
            proto::SearchConfig {
                disable_search_index: true,
                name_boost: Some(2.5),
                ..Default::default()
            },
            proto::SearchConfig {
                disable_search_index: true,
                default_ranked_limit: Some(100),
                ..Default::default()
            },
            proto::SearchConfig {
                disable_search_index: true,
                max_ranked_limit: Some(10_000),
                ..Default::default()
            },
            proto::SearchConfig {
                disable_search_index: true,
                hydration_batch_size: Some(256),
                ..Default::default()
            },
        ];
        for bad_disabled in disabled_contradictions {
            assert!(
                matches!(
                    resolve_with_resources(
                        &proto::Config {
                            search: Some(bad_disabled),
                            ..Default::default()
                        },
                        &host
                    ),
                    Err(ConfigError::InvalidConstraint(_))
                ),
                "expected InvalidConstraint when tuning field set with disable_search_index: true"
            );
        }
    }

    fn assert_search_int_boundaries(cases: &[SearchIntBoundaryCase], host: &HostResources) {
        for case in cases {
            for &(v, ok) in case.values {
                let res = resolve_with_resources(
                    &proto::Config {
                        search: Some((case.make_cfg)(v)),
                        ..Default::default()
                    },
                    host,
                );
                assert_eq!(res.is_ok(), ok, "{}={v} -> {res:?}", case.label);
            }
        }
    }

    #[test]
    fn search_config_indexing_integer_boundaries_validate() {
        let host = hdd_host();
        let cases = [
            SearchIntBoundaryCase {
                label: "search.writer_memory_mb",
                values: &[(15, false), (16, true), (4_096, true), (4_097, false)],
                make_cfg: |v| proto::SearchConfig {
                    writer_memory_mb: Some(v),
                    ..Default::default()
                },
            },
            SearchIntBoundaryCase {
                label: "search.merge_threads",
                values: &[(0, false), (1, true), (16, true), (17, false)],
                make_cfg: |v| proto::SearchConfig {
                    merge_threads: Some(v),
                    ..Default::default()
                },
            },
            SearchIntBoundaryCase {
                label: "search.commit_batch_size",
                values: &[(0, false), (1, true), (1_000_000, true), (1_000_001, false)],
                make_cfg: |v| proto::SearchConfig {
                    commit_batch_size: Some(v),
                    ..Default::default()
                },
            },
            SearchIntBoundaryCase {
                label: "search.commit_interval_secs",
                values: &[(0, false), (1, true), (86_400, true), (86_401, false)],
                make_cfg: |v| proto::SearchConfig {
                    commit_interval_secs: Some(v),
                    ..Default::default()
                },
            },
            SearchIntBoundaryCase {
                label: "search.rebuild_commit_batch_size",
                values: &[
                    (999, false),
                    (1_000, true),
                    (5_000_000, true),
                    (5_000_001, false),
                ],
                make_cfg: |v| proto::SearchConfig {
                    rebuild_commit_batch_size: Some(v),
                    ..Default::default()
                },
            },
        ];
        assert_search_int_boundaries(&cases, &host);
    }

    #[test]
    fn search_config_token_and_limit_integer_boundaries_validate() {
        let host = hdd_host();
        let cases = [
            SearchIntBoundaryCase {
                label: "search.max_indexed_name_tokens",
                values: &[(0, false), (1, true), (65_536, true), (65_537, false)],
                make_cfg: |v| proto::SearchConfig {
                    max_indexed_name_tokens: Some(v),
                    ..Default::default()
                },
            },
            SearchIntBoundaryCase {
                label: "search.max_indexed_file_tokens",
                values: &[(0, false), (1, true), (65_536, true), (65_537, false)],
                make_cfg: |v| proto::SearchConfig {
                    max_indexed_file_tokens: Some(v),
                    ..Default::default()
                },
            },
            SearchIntBoundaryCase {
                label: "search.max_token_bytes",
                values: &[(7, false), (8, true), (1_024, true), (1_025, false)],
                make_cfg: |v| proto::SearchConfig {
                    max_token_bytes: Some(v),
                    ..Default::default()
                },
            },
            SearchIntBoundaryCase {
                label: "search.default_ranked_limit",
                values: &[(0, false), (1, true), (10_000, true), (10_001, false)],
                make_cfg: |v| proto::SearchConfig {
                    default_ranked_limit: Some(v),
                    max_ranked_limit: Some(10_000),
                    ..Default::default()
                },
            },
            SearchIntBoundaryCase {
                label: "search.max_ranked_limit",
                values: &[(0, false), (100, true), (100_000, true), (100_001, false)],
                make_cfg: |v| proto::SearchConfig {
                    default_ranked_limit: Some(1),
                    max_ranked_limit: Some(v),
                    ..Default::default()
                },
            },
            SearchIntBoundaryCase {
                label: "search.hydration_batch_size",
                values: &[(0, false), (1, true), (10_000, true), (10_001, false)],
                make_cfg: |v| proto::SearchConfig {
                    hydration_batch_size: Some(v),
                    ..Default::default()
                },
            },
        ];
        assert_search_int_boundaries(&cases, &host);
    }

    #[test]
    fn search_config_ranked_limit_ordering_and_name_boost_validate() {
        let host = hdd_host();

        assert!(
            resolve_with_resources(
                &proto::Config {
                    search: Some(proto::SearchConfig {
                        default_ranked_limit: Some(100_000),
                        max_ranked_limit: Some(100_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &host,
            )
            .is_ok()
        );

        assert!(matches!(
            resolve_with_resources(
                &proto::Config {
                    search: Some(proto::SearchConfig {
                        default_ranked_limit: Some(101),
                        max_ranked_limit: Some(100),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &host,
            ),
            Err(ConfigError::InvalidConstraint(_))
        ));

        for (boost, ok) in [
            (0.0, false),
            (-0.0, false),
            (-1.0, false),
            (f64::NAN, false),
            (f64::INFINITY, false),
            (f64::NEG_INFINITY, false),
            (0.001, true),
            (100.0, true),
            (100.01, false),
        ] {
            let res = resolve_with_resources(
                &proto::Config {
                    search: Some(proto::SearchConfig {
                        name_boost: Some(boost),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &host,
            );
            assert_eq!(res.is_ok(), ok, "name_boost={boost} -> {res:?}");
        }
    }

    fn assert_search_storage_conflicts(
        cases: &[(&str, Option<&str>, Option<&str>, &str)],
        host: &HostResources,
    ) {
        for &(data_dir, meta, derived, search) in cases {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    data_dir: Some(data_dir.to_owned()),
                    metadata_db_path: meta.map(str::to_owned),
                    derived_dir: derived.map(str::to_owned),
                    search_index_dir: Some(search.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_storage_paths(&raw),
                    Err(ConfigError::StoragePathConflict { .. })
                ),
                "expected StoragePathConflict for data={data_dir}, meta={meta:?}, derived={derived:?}, search={search}"
            );
            assert!(matches!(
                resolve_with_resources(&raw, host),
                Err(ConfigError::StoragePathConflict { .. })
            ));
        }
    }

    #[test]
    fn search_index_dir_and_lock_data_and_meta_conflicts_fail_fast() {
        let host = hdd_host();
        assert_search_storage_conflicts(
            &[
                ("./data", None, None, "./data"),
                ("./data/sub", None, None, "./data"),
                ("./data", None, None, "."),
                ("./data.lock", None, None, "./data"),
                ("./data.lock/sub", None, None, "./data"),
                (
                    "./data",
                    Some("./data/metadata.db"),
                    None,
                    "./data/metadata.db",
                ),
                (
                    "./data",
                    Some("./data/metadata.db"),
                    None,
                    "./data/metadata.db/sub",
                ),
                (
                    "./data",
                    Some("./data/search/meta.db"),
                    None,
                    "./data/search",
                ),
                ("./data", Some("./data/search"), None, "./data/search-wal"),
                (
                    "./data",
                    Some("./data/metadata.db"),
                    None,
                    "./data/metadata.db-wal",
                ),
                (
                    "./data",
                    Some("./data/metadata.db"),
                    None,
                    "./data/metadata.db-shm",
                ),
                (
                    "./data",
                    Some("./data/metadata.db"),
                    None,
                    "./data/metadata.db-journal",
                ),
                ("./data", Some("./data/search.lock"), None, "./data/search"),
                (
                    "./data",
                    Some("./data/search.lock/meta.db"),
                    None,
                    "./data/search",
                ),
                (
                    "./data",
                    Some("./data/metadata.db"),
                    None,
                    "./data/metadata.db-wal/search",
                ),
            ],
            &host,
        );
    }

    #[test]
    fn search_index_dir_and_lock_derived_conflicts_fail_fast() {
        let host = hdd_host();
        assert_search_storage_conflicts(
            &[
                ("./data", None, Some("./data/derived"), "./data/derived"),
                ("./data", None, Some("./data/derived"), "./data/derived/sub"),
                (
                    "./data",
                    None,
                    Some("./data/search/derived"),
                    "./data/search",
                ),
                (
                    "./data",
                    None,
                    Some("./data/derived"),
                    "./data/derived.lock",
                ),
                (
                    "./data",
                    None,
                    Some("./data/derived"),
                    "./data/derived.lock/sub",
                ),
                ("./data", None, Some("./data/search.lock"), "./data/search"),
                (
                    "./data",
                    None,
                    Some("./data/search.lock/derived"),
                    "./data/search",
                ),
                (
                    "./data",
                    None,
                    Some("./data/search.lock"),
                    "./data/search.lock",
                ),
            ],
            &host,
        );
    }

    #[test]
    fn search_index_dir_and_lock_cross_subsystem_conflicts_fail_fast() {
        let host = hdd_host();

        for (search, persisted) in [
            ("./data/search_index", "./data/search_index"),
            ("./data/search_index", "./data/search_index/nodes.pb"),
            ("./data/search_index/sub", "./data/search_index"),
            ("./data/search_index", "./data/search_index.lock"),
            ("./data/search_index", "./data/search_index.lock/nodes.pb"),
            ("./data/search_index.lock/sub", "./data/search_index.lock"),
        ] {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    data_dir: Some("./data".to_owned()),
                    search_index_dir: Some(search.to_owned()),
                    ..Default::default()
                }),
                dht: Some(proto::DhtConfig {
                    persisted_nodes_path: Some(persisted.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, &host),
                    Err(ConfigError::StoragePathConflict { .. })
                ),
                "expected StoragePathConflict for search={search}, persisted={persisted}"
            );
        }

        for (disable_persist, search, listen_unix) in [
            (false, "./data/search_index", "./data/search_index"),
            (true, "./data/search_index", "./data/search_index"),
            (true, "./data/search_index", "./data/search_index/api.sock"),
            (true, "./data/search_index/sub", "./data/search_index"),
            (true, "./data/search_index", "./data/search_index.lock"),
            (
                true,
                "./data/search_index",
                "./data/search_index.lock/api.sock",
            ),
        ] {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    data_dir: Some("./data".to_owned()),
                    search_index_dir: Some(search.to_owned()),
                    ..Default::default()
                }),
                dht: Some(proto::DhtConfig {
                    disable_node_persistence: disable_persist,
                    ..Default::default()
                }),
                api: Some(proto::ApiConfig {
                    listen_unix: Some(listen_unix.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, &host),
                    Err(ConfigError::StoragePathConflict { .. })
                ),
                "expected StoragePathConflict for disable_persist={disable_persist}, search={search}, listen_unix={listen_unix}"
            );
        }
    }

    #[test]
    fn web_ui_dir_parse_and_from_cli_path_validate_boundaries_and_preserve_verbatim() {
        let host = hdd_host();

        for bad in ["", " ", "   ", "\t\n", "/tmp/bad\0ui", "\0", " \0 "] {
            assert!(
                matches!(
                    WebUiDir::parse(bad),
                    Err(ConfigError::InvalidWebUiDir { .. })
                ),
                "WebUiDir::parse({bad:?}) must fail"
            );
            assert!(
                matches!(
                    WebUiDir::from_cli_path(Path::new(bad)),
                    Err(ConfigError::InvalidWebUiDir { .. })
                ),
                "WebUiDir::from_cli_path({bad:?}) must fail"
            );

            let raw = proto::Config {
                api: Some(proto::ApiConfig {
                    web_ui_dir: Some(bad.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, &host),
                    Err(ConfigError::InvalidWebUiDir { .. })
                ),
                "resolve_with_resources must propagate InvalidWebUiDir for {bad:?}"
            );
        }

        for good in [
            "webui",
            "./webui",
            "/var/www/btindexer",
            "/srv/web ui/dist",
            "/srv/webui-日本語",
            "../relative/dist",
            " /srv/ui ",
        ] {
            let parsed = WebUiDir::parse(good).expect("valid config path");
            assert_eq!(parsed.as_path(), Path::new(good));

            let from_cli = WebUiDir::from_cli_path(Path::new(good)).expect("valid CLI path");
            assert_eq!(from_cli, parsed);
            assert_eq!(from_cli.into_path_buf(), PathBuf::from(good));
        }

        #[cfg(unix)]
        {
            use std::ffi::OsStr;
            use std::os::unix::ffi::OsStrExt;

            let non_utf8 = Path::new(OsStr::from_bytes(b"/srv/ui-\xff"));
            let ok = WebUiDir::from_cli_path(non_utf8).expect("non-UTF-8 CLI path allowed");
            assert_eq!(ok.as_path(), non_utf8);

            let non_utf8_nul = Path::new(OsStr::from_bytes(b"/srv/ui-\xff\0"));
            assert!(matches!(
                WebUiDir::from_cli_path(non_utf8_nul),
                Err(ConfigError::InvalidWebUiDir { .. })
            ));
        }
    }

    #[test]
    fn is_same_or_descendant_handles_normalization_roots_parents_and_boundaries() {
        let cases = [
            // Equality & descendants
            ("/a/b", "/a/b", true),
            ("data", "data", true),
            (".", ".", true),
            ("/", "/", true),
            ("..", "..", true),
            ("/a/b/c", "/a/b", true),
            ("data/sub", "data", true),
            // Sibling prefix non-collisions
            ("/mnt/data2", "/mnt/data", false),
            ("/mnt/hdd/metadata.db-wal", "/mnt/hdd/metadata.db", false),
            ("../webui2", "../webui", false),
            // Unnormalized . / ..
            ("./data/webui", "data", true),
            ("/a/b/../c", "/a/b", false),
            ("/a/b/../c", "/a", true),
            ("./../outside", ".", false),
            // Relative . / .. / ../.. ancestors
            ("data", ".", true),
            ("../other", ".", false),
            ("data", "..", true),
            ("../other", "..", true),
            ("../../other", "..", false),
            ("data", "../..", true),
            ("../other", "../..", true),
            ("../../other", "../..", true),
            ("../../../other", "../..", false),
            // Relative ancestor with normal component does not match unrelated relative paths
            ("./data", "../webui", false),
            ("../webui/dist", "../webui", true),
            // POSIX root / contains both relative and absolute non-prefix paths
            ("/foo", "/", true),
            ("data", "/", true),
            (".", "/", true),
            ("..", "/", true),
            // Empty paths & absolute-vs-relative non-root
            ("", "/", false),
            ("/", "", false),
            ("", "", false),
            ("/var/data", "var", false),
            ("data", "/data", false),
        ];

        for (candidate, ancestor, expected) in cases {
            assert_eq!(
                is_same_or_descendant(Path::new(candidate), Path::new(ancestor)),
                expected,
                "is_same_or_descendant({candidate:?}, {ancestor:?}) expected {expected}"
            );
        }
    }

    #[test]
    fn collect_protected_runtime_paths_tracks_all_enabled_subsystems_and_omits_disabled() {
        let host = hdd_host();
        let all_enabled = resolve_with_resources(
            &proto::Config {
                storage: Some(proto::StorageConfig {
                    data_dir: Some("/srv/data".to_owned()),
                    metadata_db_path: Some("/mnt/hdd/metadata.db".to_owned()),
                    derived_dir: Some("/mnt/ssd/derived".to_owned()),
                    search_index_dir: Some("/mnt/ssd/search_index".to_owned()),
                    ..Default::default()
                }),
                dht: Some(proto::DhtConfig {
                    persisted_nodes_path: Some("/var/lib/bt/nodes.pb".to_owned()),
                    ..Default::default()
                }),
                api: Some(proto::ApiConfig {
                    listen_addr: Some("127.0.0.1:8080".to_owned()),
                    listen_unix: Some("/run/bt/api.sock".to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();

        let collected = collect_protected_runtime_paths(
            &all_enabled.storage,
            &all_enabled.dht,
            &all_enabled.api,
        );
        let expected = vec![
            ("storage.data_dir", PathBuf::from("/srv/data")),
            ("storage.metadata_db_path", PathBuf::from("/mnt/hdd/metadata.db")),
            ("SQLite sidecar path", PathBuf::from("/mnt/hdd/metadata.db-wal")),
            ("SQLite sidecar path", PathBuf::from("/mnt/hdd/metadata.db-shm")),
            ("SQLite sidecar path", PathBuf::from("/mnt/hdd/metadata.db-journal")),
            ("storage.derived_dir", PathBuf::from("/mnt/ssd/derived")),
            ("derived_dir lock path", PathBuf::from("/mnt/ssd/derived.lock")),
            ("storage.search_index_dir", PathBuf::from("/mnt/ssd/search_index")),
            ("search_index_dir lock path", PathBuf::from("/mnt/ssd/search_index.lock")),
            ("api.listen_unix", PathBuf::from("/run/bt/api.sock")),
            ("dht.persisted_nodes_path", PathBuf::from("/var/lib/bt/nodes.pb")),
        ];
        assert_eq!(collected, expected);
        assert!(
            !collected.iter().any(|(_, p)| p == Path::new("/mnt/hdd")),
            "metadata_db_path.parent() must not be included"
        );

        // NodePersistenceConfig::Disabled omits dht.persisted_nodes_path;
        // ApiConfigResolved::Disabled and TcpOnly omit api.listen_unix.
        let mut disabled_opts = all_enabled.clone();
        disabled_opts.dht.node_persistence = NodePersistenceConfig::Disabled;
        disabled_opts.api = ApiConfigResolved::Disabled;
        let disabled_paths = collect_protected_runtime_paths(
            &disabled_opts.storage,
            &disabled_opts.dht,
            &disabled_opts.api,
        );
        assert!(!disabled_paths.iter().any(|(l, _)| *l == "dht.persisted_nodes_path"));
        assert!(!disabled_paths.iter().any(|(l, _)| *l == "api.listen_unix"));

        let tcp_only = resolve_with_resources(&proto::Config::default(), &host).unwrap();
        let tcp_paths = collect_protected_runtime_paths(&tcp_only.storage, &tcp_only.dht, &tcp_only.api);
        assert!(!tcp_paths.iter().any(|(l, _)| *l == "api.listen_unix"));
        assert!(tcp_paths.iter().any(|(l, _)| *l == "dht.persisted_nodes_path"));

        let unix_only = resolve_with_resources(
            &proto::Config {
                api: Some(proto::ApiConfig {
                    listen_unix: Some("/run/bt/only.sock".to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .unwrap();
        let unix_paths =
            collect_protected_runtime_paths(&unix_only.storage, &unix_only.dht, &unix_only.api);
        assert!(
            unix_paths.contains(&("api.listen_unix", PathBuf::from("/run/bt/only.sock")))
        );
    }

    struct WebUiOverlapCase<'a> {
        data_dir: &'a str,
        meta: Option<&'a str>,
        derived: Option<&'a str>,
        search: Option<&'a str>,
        persisted: Option<&'a str>,
        listen_unix: Option<&'a str>,
        web_ui_dir: &'a str,
    }

    impl<'a> WebUiOverlapCase<'a> {
        const fn new(
            data_dir: &'a str,
            meta: Option<&'a str>,
            derived: Option<&'a str>,
            search: Option<&'a str>,
            persisted: Option<&'a str>,
            listen_unix: Option<&'a str>,
            web_ui_dir: &'a str,
        ) -> Self {
            Self {
                data_dir,
                meta,
                derived,
                search,
                persisted,
                listen_unix,
                web_ui_dir,
            }
        }
    }

    fn assert_web_ui_overlap_cases(cases: &[WebUiOverlapCase<'_>], host: &HostResources) {
        for c in cases {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    data_dir: Some(c.data_dir.to_owned()),
                    metadata_db_path: c.meta.map(str::to_owned),
                    derived_dir: c.derived.map(str::to_owned),
                    search_index_dir: c.search.map(str::to_owned),
                    ..Default::default()
                }),
                dht: Some(proto::DhtConfig {
                    persisted_nodes_path: c.persisted.map(str::to_owned),
                    ..Default::default()
                }),
                api: Some(proto::ApiConfig {
                    listen_unix: c.listen_unix.map(str::to_owned),
                    web_ui_dir: Some(c.web_ui_dir.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, host),
                    Err(ConfigError::StoragePathConflict { .. })
                ),
                "expected StoragePathConflict for web_ui_dir={} (data={}, meta={:?}, derived={:?}, search={:?}, persisted={:?}, unix={:?})",
                c.web_ui_dir,
                c.data_dir,
                c.meta,
                c.derived,
                c.search,
                c.persisted,
                c.listen_unix,
            );
        }
    }

    #[test]
    fn web_ui_dir_rejects_storage_and_sidecar_overlaps() {
        let host = hdd_host();
        let m = Some("/mnt/hdd/metadata.db");
        let d = Some("/mnt/ssd/derived");
        let s = Some("/mnt/ssd/search_index");
        let c = WebUiOverlapCase::new;

        assert_web_ui_overlap_cases(
            &[
                c("./data", None, None, None, None, None, "./data"),
                c("./data", None, None, None, None, None, "./data/webui"),
                c("./data", None, None, None, None, None, "."),
                c("./data", None, None, None, None, None, ".."),
                c("./data", None, None, None, None, None, "../.."),
                c("./data", None, None, None, None, None, "./sub/../.."),
                c("./data", None, None, None, None, None, "/"),
                c("./data", None, None, None, None, None, "./other/../data/webui"),
                c("./data", m, None, None, None, None, "/mnt/hdd/metadata.db"),
                c("./data", m, None, None, None, None, "/mnt/hdd/metadata.db/sub"),
                c("./data", m, None, None, None, None, "/mnt/hdd"),
                c("./data", m, None, None, None, None, "/mnt/hdd/metadata.db-wal"),
                c("./data", m, None, None, None, None, "/mnt/hdd/metadata.db-wal/assets"),
                c("./data", m, None, None, None, None, "/mnt/hdd/metadata.db-shm"),
                c("./data", m, None, None, None, None, "/mnt/hdd/metadata.db-journal"),
                c("./data", None, d, None, None, None, "/mnt/ssd/derived"),
                c("./data", None, d, None, None, None, "/mnt/ssd/derived/sub"),
                c("./data", None, d, None, None, None, "/mnt/ssd"),
                c("./data", None, d, None, None, None, "/mnt/ssd/derived.lock"),
                c("./data", None, d, None, None, None, "/mnt/ssd/derived.lock/sub"),
                c("./data", None, None, s, None, None, "/mnt/ssd/search_index"),
                c("./data", None, None, s, None, None, "/mnt/ssd/search_index/sub"),
                c("./data", None, None, s, None, None, "/mnt/ssd"),
                c("./data", None, None, s, None, None, "/mnt/ssd/search_index.lock"),
                c("./data", None, None, s, None, None, "/mnt/ssd/search_index.lock/sub"),
            ],
            &host,
        );

        for allowed in ["./data2", "../relative/dist"] {
            let raw = proto::Config {
                api: Some(proto::ApiConfig {
                    web_ui_dir: Some(allowed.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                resolve_with_resources(&raw, &host).is_ok(),
                "expected {allowed} to be allowed beside default ./data"
            );
        }
    }

    #[test]
    fn web_ui_dir_rejects_cross_subsystem_overlaps_and_allows_sibling_db() {
        let host = hdd_host();
        let p = Some("/var/lib/bt/nodes.pb");
        let u = Some("/run/bt/api.sock");
        let c = WebUiOverlapCase::new;

        assert_web_ui_overlap_cases(
            &[
                c("./data", None, None, None, p, None, "/var/lib/bt/nodes.pb"),
                c("./data", None, None, None, p, None, "/var/lib/bt/nodes.pb/sub"),
                c("./data", None, None, None, p, None, "/var/lib/bt"),
                c("./data", None, None, None, None, u, "/run/bt/api.sock"),
                c("./data", None, None, None, None, u, "/run/bt/api.sock/sub"),
                c("./data", None, None, None, None, u, "/run/bt"),
            ],
            &host,
        );

        // ApiListeners::Both overlap rejection
        let both_overlap = proto::Config {
            api: Some(proto::ApiConfig {
                listen_addr: Some("127.0.0.1:8080".to_owned()),
                listen_unix: Some("/run/bt/api.sock".to_owned()),
                web_ui_dir: Some("/run/bt".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(matches!(
            resolve_with_resources(&both_overlap, &host),
            Err(ConfigError::StoragePathConflict { .. })
        ));

        // Sibling of metadata_db_path (do NOT include metadata_db_path.parent()) is allowed.
        let sibling_ok = proto::Config {
            storage: Some(proto::StorageConfig {
                metadata_db_path: Some("/mnt/hdd/metadata.db".to_owned()),
                ..Default::default()
            }),
            api: Some(proto::ApiConfig {
                web_ui_dir: Some("/mnt/hdd/webui".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let resolved = resolve_with_resources(&sibling_ok, &host)
            .expect("sibling web_ui_dir beside metadata_db_path must be allowed");
        assert!(matches!(
            resolved.api,
            ApiConfigResolved::Enabled {
                web_ui_dir: Some(ref dir),
                ..
            } if dir.as_path() == Path::new("/mnt/hdd/webui")
        ));
        assert_eq!(
            resolve_with_resources(&resolved.to_proto(), &ssd_host()).unwrap(),
            resolved
        );

        // Enabled vs Disabled node persistence: Enabled blocks custom path; Disabled omits it.
        let persisted_enabled = proto::Config {
            dht: Some(proto::DhtConfig {
                persisted_nodes_path: Some("/var/lib/bt/custom_nodes.pb".to_owned()),
                ..Default::default()
            }),
            api: Some(proto::ApiConfig {
                web_ui_dir: Some("/var/lib/bt/custom_nodes.pb".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(matches!(
            resolve_with_resources(&persisted_enabled, &host),
            Err(ConfigError::StoragePathConflict { .. })
        ));

        let persisted_disabled = resolve_with_resources(
            &proto::Config {
                dht: Some(proto::DhtConfig {
                    disable_node_persistence: true,
                    ..Default::default()
                }),
                api: Some(proto::ApiConfig {
                    web_ui_dir: Some("/var/lib/bt/custom_nodes.pb".to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .expect("disabled node persistence allows custom path");
        assert!(!collect_protected_runtime_paths(
            &persisted_disabled.storage,
            &persisted_disabled.dht,
            &persisted_disabled.api,
        )
        .iter()
        .any(|(label, _)| *label == "dht.persisted_nodes_path"));
    }

    #[test]
    fn pairwise_conflict_matrix_accepts_unix_socket_in_data_dir_and_rejects_data_and_lock_overlaps() {
        let host = hdd_host();

        // 1. Strict descendant `api.listen_unix` inside default `./data` is accepted.
        for listen_addr in [None, Some("127.0.0.1:8080")] {
            let ok_raw = proto::Config {
                api: Some(proto::ApiConfig {
                    listen_addr: listen_addr.map(str::to_owned),
                    listen_unix: Some("./data/api.sock".to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                resolve_with_resources(&ok_raw, &host).is_ok(),
                "expected ./data/api.sock under ./data to be accepted (listen_addr={listen_addr:?})"
            );
        }

        // 2. `api.listen_unix == data_dir` and `data_dir` inside `api.listen_unix` are rejected.
        for (data_dir, listen_unix) in [("./data", "./data"), ("./data/sub", "./data")] {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    data_dir: Some(data_dir.to_owned()),
                    ..Default::default()
                }),
                api: Some(proto::ApiConfig {
                    listen_unix: Some(listen_unix.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, &host),
                    Err(ConfigError::StoragePathConflict { .. })
                ),
                "expected StoragePathConflict for data_dir={data_dir}, listen_unix={listen_unix}"
            );
        }

        // 3. `derived_dir == data_dir` (and inverted nesting) fail even when meta & search are elsewhere.
        for (data_dir, derived_dir) in [("./data", "./data"), ("./data/sub", "./data")] {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    data_dir: Some(data_dir.to_owned()),
                    metadata_db_path: Some("/mnt/hdd/metadata.db".to_owned()),
                    derived_dir: Some(derived_dir.to_owned()),
                    search_index_dir: Some("/mnt/idx/search".to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(matches!(
                resolve_storage_paths(&raw),
                Err(ConfigError::StoragePathConflict { .. })
            ));
            assert!(matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::StoragePathConflict { .. })
            ));
        }

        // 4. `metadata_db_path` (and `-wal` sidecar) colliding with `derived_dir` or `<derived_dir>.lock`.
        for (meta, derived) in [
            ("./data/derived.lock", "./data/derived"),
            ("./data/derived.lock/metadata.db", "./data/derived"),
            ("./data/foo", "./data/foo-wal"),
            ("./data/foo", "./data/foo-wal/derived"),
            ("./data/foo-wal.lock", "./data/foo-wal"),
        ] {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    metadata_db_path: Some(meta.to_owned()),
                    derived_dir: Some(derived.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_storage_paths(&raw),
                    Err(ConfigError::StoragePathConflict { .. })
                ),
                "expected conflict in resolve_storage_paths for meta={meta}, derived={derived}"
            );
            assert!(matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::StoragePathConflict { .. })
            ));
        }
    }

    #[test]
    fn pairwise_conflict_matrix_rejects_all_api_unix_socket_cross_subsystem_overlaps() {
        let host = hdd_host();

        let cases = [
            // `derived_dir` equal, descendant, ancestor
            ("/mnt/ssd/derived", "/mnt/ssd/derived/api.sock", true),
            ("/mnt/ssd/derived", "/mnt/ssd/derived", true),
            ("/mnt/ssd/wrap/derived", "/mnt/ssd/wrap", true),
            // `derived_dir.lock` equal, descendant, ancestor
            ("/mnt/ssd/derived", "/mnt/ssd/derived.lock", true),
            ("/mnt/ssd/derived", "/mnt/ssd/derived.lock/api.sock", true),
            ("/mnt/ssd/lockwrap/derived", "/mnt/ssd/lockwrap", true),
            // `metadata_db_path` equal, descendant, ancestor
            ("/mnt/ssd/derived", "/mnt/hdd/sub/metadata.db", true),
            ("/mnt/ssd/derived", "/mnt/hdd/sub/metadata.db/api.sock", true),
            ("/mnt/ssd/derived", "/mnt/hdd/sub", true),
            // SQLite sidecars `-wal`, `-shm`, `-journal` equal, descendant
            ("/mnt/ssd/derived", "/mnt/hdd/sub/metadata.db-wal", true),
            ("/mnt/ssd/derived", "/mnt/hdd/sub/metadata.db-wal/api.sock", true),
            ("/mnt/ssd/derived", "/mnt/hdd/sub/metadata.db-shm", true),
            ("/mnt/ssd/derived", "/mnt/hdd/sub/metadata.db-journal", true),
            // `search_index_dir` & `.lock` equal, descendant, ancestor
            ("/mnt/ssd/derived", "/mnt/idx/sub/search", true),
            ("/mnt/ssd/derived", "/mnt/idx/sub/search/api.sock", true),
            ("/mnt/ssd/derived", "/mnt/idx/sub", true),
            ("/mnt/ssd/derived", "/mnt/idx/sub/search.lock", true),
            ("/mnt/ssd/derived", "/mnt/idx/sub/search.lock/api.sock", true),
            // `dht.persisted_nodes_path` equal, descendant, ancestor
            ("/mnt/ssd/derived", "/var/lib/bt/nodes.pb", false),
            ("/mnt/ssd/derived", "/var/lib/bt/nodes.pb/api.sock", false),
            ("/mnt/ssd/derived", "/var/lib/bt", false),
        ];

        for (derived_dir, listen_unix, disable_persist) in cases {
            let raw = proto::Config {
                storage: Some(proto::StorageConfig {
                    data_dir: Some("./data".to_owned()),
                    metadata_db_path: Some("/mnt/hdd/sub/metadata.db".to_owned()),
                    derived_dir: Some(derived_dir.to_owned()),
                    search_index_dir: Some("/mnt/idx/sub/search".to_owned()),
                    ..Default::default()
                }),
                dht: Some(proto::DhtConfig {
                    disable_node_persistence: disable_persist,
                    persisted_nodes_path: if disable_persist {
                        None
                    } else {
                        Some("/var/lib/bt/nodes.pb".to_owned())
                    },
                    ..Default::default()
                }),
                api: Some(proto::ApiConfig {
                    listen_unix: Some(listen_unix.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, &host),
                    Err(ConfigError::StoragePathConflict { .. })
                ),
                "expected StoragePathConflict for derived={derived_dir}, listen_unix={listen_unix}, disable_persist={disable_persist}"
            );
        }
    }

    #[test]
    fn disabled_dht_ip_families_reject_listen_overrides_and_round_trip() {
        let host = hdd_host();

        for bad_v4 in ["0.0.0.0:6881", "", "   ", "not-an-endpoint"] {
            let raw = proto::Config {
                dht: Some(proto::DhtConfig {
                    disable_ipv4: true,
                    listen_ipv4: Some(bad_v4.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, &host),
                    Err(ConfigError::InvalidConstraint(_))
                ),
                "expected InvalidConstraint for disable_ipv4=true with listen_ipv4={bad_v4:?}"
            );
        }

        for bad_v6 in ["[::]:6881", "", "   ", "not-an-endpoint"] {
            let raw = proto::Config {
                dht: Some(proto::DhtConfig {
                    disable_ipv6: true,
                    listen_ipv6: Some(bad_v6.to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw, &host),
                    Err(ConfigError::InvalidConstraint(_))
                ),
                "expected InvalidConstraint for disable_ipv6=true with listen_ipv6={bad_v6:?}"
            );
        }

        for dht in [
            proto::DhtConfig {
                disable_ipv4: true,
                ..Default::default()
            },
            proto::DhtConfig {
                disable_ipv6: true,
                ..Default::default()
            },
        ] {
            let raw = proto::Config {
                dht: Some(dht),
                ..Default::default()
            };
            let resolved = resolve_with_resources(&raw, &host).expect("valid single-family config");
            assert_eq!(
                resolve_with_resources(&resolved.to_proto(), &host).expect("round-trip"),
                resolved
            );
        }
    }

    #[test]
    fn disabled_metainfo_transports_reject_timeout_overrides_and_round_trip() {
        let host = hdd_host();

        for bad_ms in [5_000_u32, 0] {
            let raw_tcp = proto::Config {
                metainfo: Some(proto::MetainfoConfig {
                    disable_tcp: true,
                    tcp_connect_timeout_ms: Some(bad_ms),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw_tcp, &host),
                    Err(ConfigError::InvalidConstraint(_))
                ),
                "expected InvalidConstraint for disable_tcp=true with tcp_connect_timeout_ms={bad_ms}"
            );

            let raw_utp = proto::Config {
                metainfo: Some(proto::MetainfoConfig {
                    disable_utp: true,
                    utp_connect_timeout_ms: Some(bad_ms),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_with_resources(&raw_utp, &host),
                    Err(ConfigError::InvalidConstraint(_))
                ),
                "expected InvalidConstraint for disable_utp=true with utp_connect_timeout_ms={bad_ms}"
            );
        }

        for metainfo in [
            proto::MetainfoConfig {
                disable_tcp: true,
                ..Default::default()
            },
            proto::MetainfoConfig {
                disable_utp: true,
                ..Default::default()
            },
        ] {
            let raw = proto::Config {
                metainfo: Some(metainfo),
                ..Default::default()
            };
            let resolved =
                resolve_with_resources(&raw, &host).expect("valid single-transport config");
            assert_eq!(
                resolve_with_resources(&resolved.to_proto(), &host).expect("round-trip"),
                resolved
            );
        }
    }

    #[test]
    fn filter_config_evaluate_admission_boundaries_unicode_and_precedence() {
        let mut cfg = FilterConfigResolved {
            max_files_per_torrent: 50,
            min_name_length: 2,
            min_total_size_bytes: 1024,
            reject_invalid_utf8: false,
            enable_bep47_padding_filter: true,
            allow_private: false,
        };

        // Precedence: Private beats NameTooShort and TotalSizeTooSmall.
        assert_eq!(
            cfg.evaluate_admission(true, "", 0),
            AdmissionDecision::Reject(AdmissionRejection::Private)
        );
        // Precedence: NameTooShort beats TotalSizeTooSmall.
        assert_eq!(
            cfg.evaluate_admission(false, "a", 0),
            AdmissionDecision::Reject(AdmissionRejection::NameTooShort)
        );
        // Exact min_total_size_bytes boundary.
        assert_eq!(
            cfg.evaluate_admission(false, "ab", 1023),
            AdmissionDecision::Reject(AdmissionRejection::TotalSizeTooSmall)
        );
        assert_eq!(
            cfg.evaluate_admission(false, "ab", 1024),
            AdmissionDecision::Admit
        );

        // Multi-byte Unicode scalar counting + trimming ("  电影  " is 6 bytes, 2 chars).
        assert_eq!(
            cfg.evaluate_admission(false, "  电影  ", 1024),
            AdmissionDecision::Admit
        );
        assert_eq!(
            cfg.evaluate_admission(false, "  电  ", 1024),
            AdmissionDecision::Reject(AdmissionRejection::NameTooShort)
        );

        // allow_private = true admits private torrents.
        cfg.allow_private = true;
        assert_eq!(
            cfg.evaluate_admission(true, "ok", 1024),
            AdmissionDecision::Admit
        );

        // Zero thresholds disable name and size checks.
        cfg.min_name_length = 0;
        cfg.min_total_size_bytes = 0;
        assert_eq!(
            cfg.evaluate_admission(false, "   ", 0),
            AdmissionDecision::Admit
        );
    }
}
