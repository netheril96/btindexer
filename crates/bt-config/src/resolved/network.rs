use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::{NonZeroU16, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::error::ConfigError;
use crate::proto;

use super::paths::validate_persisted_nodes_path_str;
use super::types::{
    AdmissionDecision, AdmissionRejection, BackoffMultiplier, BackoffPolicy, MetadataSizeLimit,
    RateLimit, RateLimitDefaults, duration_from_nonzero_millis, duration_from_nonzero_secs,
    nonzero_u32, nonzero_usize_from_u32, resolve_rate_limit,
};

/// Maximum allowed `filter.max_files_per_torrent` to guard against pathological allocations.
pub const MAX_FILES_PER_TORRENT_CAP: usize = 10_000;

/// Maximum allowed `dht.virtual_nodes_per_family` (BEP 42 uses `rand: u8`, at most 256 prefixes).
pub const MAX_VIRTUAL_NODES_PER_FAMILY: u16 = 256;

/// Default filename inside `storage.data_dir` for persisted DHT routing-table contacts.
pub const DEFAULT_PERSISTED_NODES_FILENAME: &str = "dht_nodes.pb";

/// Default per-IP-family cap for persisted DHT contacts when `dht.max_persisted_nodes_per_family` is omitted.
pub const DEFAULT_MAX_PERSISTED_NODES_CAP: usize = 2_000;

/// Maximum allowed `dht.max_persisted_nodes_per_family` (`65_536`).
pub const MAX_PERSISTED_NODES_PER_FAMILY: usize = 65_536;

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

/// Default UDP/TCP DHT listen port (`33337`) used when `dht.listen_ipv4` / `dht.listen_ipv6` are omitted.
pub const DEFAULT_DHT_PORT: u16 = 33337;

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

pub(super) fn resolve_dht(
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
        RateLimitDefaults {
            rps: 1.0,
            burst: 4,
            rps_field: "dht.outbound_per_ip_limit.rps",
            burst_field: "dht.outbound_per_ip_limit.burst",
        },
    )?;
    let inbound_global_limit = resolve_rate_limit(
        raw.and_then(|d| d.inbound_global_limit.as_ref()),
        RateLimitDefaults {
            rps: 50.0,
            burst: 20,
            rps_field: "dht.inbound_global_limit.rps",
            burst_field: "dht.inbound_global_limit.burst",
        },
    )?;
    let inbound_per_ip_limit = resolve_rate_limit(
        raw.and_then(|d| d.inbound_per_ip_limit.as_ref()),
        RateLimitDefaults {
            rps: 1.0,
            burst: 10,
            rps_field: "dht.inbound_per_ip_limit.rps",
            burst_field: "dht.inbound_per_ip_limit.burst",
        },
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

pub(super) fn resolve_metainfo(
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
        Ok(super::types::DEFAULT_METADATA_SIZE_BYTES),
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
        RateLimitDefaults {
            rps: 1.0,
            burst: 2,
            rps_field: "metainfo.per_ip_limit.rps",
            burst_field: "metainfo.per_ip_limit.burst",
        },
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

pub(super) fn resolve_crawler(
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
