//! Parse-don't-validate isolated dual-stack fake-public network topology and peer definitions.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::str::FromStr;

use bt_protocol::bep42::is_bep42_exempt;

use crate::error::E2eError;

/// Default DHT UDP/TCP port used across all containers in the isolated test network.
pub const DEFAULT_DHT_PORT: u16 = 6881;

/// Minimum distinct IPv4 `/24` and IPv6 `/48` prefixes required among guaranteed BEP 42 voters.
pub const MIN_BEP42_VOTER_PREFIXES: usize = 3;

/// Exhaustive set of container roles in the isolated E2E topology.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PeerRole {
    /// Dual-stack `bt-dht` bootstrap router and BEP 42 / BEP 51 peer.
    DhtRouter,
    /// Dual-stack qBittorrent 5.1 (`TCP + uTP`, IPv4 + IPv6).
    QbtDual,
    /// Dual-stack Transmission 4.x (`transmission-daemon`).
    TransmissionV1,
    /// Dual-stack uTP-only qBittorrent 5.1 (`Session\BTProtocol=uTP`).
    QbtUtp,
    /// IPv6-only qBittorrent 5.1 (`Session\InterfaceAddress=2001:db9:5::10`).
    QbtV6,
    /// System under test (`btindexer serve`).
    Btindexer,
}

impl PeerRole {
    /// All six roles in canonical topology order.
    pub const ALL: [Self; 6] = [
        Self::DhtRouter,
        Self::QbtDual,
        Self::TransmissionV1,
        Self::QbtUtp,
        Self::QbtV6,
        Self::Btindexer,
    ];

    /// Deterministic lowercase slug used in container names and diagnostics.
    #[must_use]
    pub const fn slug(self) -> &'static str {
        match self {
            Self::DhtRouter => "dht-router",
            Self::QbtDual => "qbt-dual",
            Self::TransmissionV1 => "transmission-v1",
            Self::QbtUtp => "qbt-utp",
            Self::QbtV6 => "qbt-v6",
            Self::Btindexer => "btindexer",
        }
    }

    /// Deterministic container name for a given validated [`RunId`].
    #[must_use]
    pub fn container_name(self, run_id: &RunId) -> String {
        format!("{}-{run_id}", self.slug())
    }

    /// Whether this peer is guaranteed to echo `ip` in IPv4 KRPC responses for BEP 42 consensus.
    #[must_use]
    pub const fn is_guaranteed_bep42_v4_voter(self) -> bool {
        matches!(self, Self::DhtRouter | Self::QbtDual | Self::QbtUtp)
    }

    /// Whether this peer is guaranteed to echo `ip` in IPv6 KRPC responses for BEP 42 consensus.
    #[must_use]
    pub const fn is_guaranteed_bep42_v6_voter(self) -> bool {
        matches!(
            self,
            Self::DhtRouter | Self::QbtDual | Self::QbtUtp | Self::QbtV6
        )
    }
}

impl fmt::Display for PeerRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.slug())
    }
}

/// Validated 8-character lowercase ASCII hexadecimal run identifier (`[0-9a-f]{8}`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RunId(String);

impl RunId {
    /// Parses and validates a run ID (strictly 8 lowercase ASCII hex characters).
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::InvalidTopology`] if length is not `8` or any byte is not in `0-9` / `a-f`.
    pub fn parse(raw: &str) -> Result<Self, E2eError> {
        let bytes = raw.as_bytes();
        if bytes.len() != 8 {
            return Err(E2eError::InvalidTopology(format!(
                "run_id '{raw}' must be 8 characters, got {}",
                bytes.len()
            )));
        }
        if !bytes.iter().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            return Err(E2eError::InvalidTopology(format!(
                "run_id '{raw}' must contain only lowercase ASCII hex characters [0-9a-f]"
            )));
        }
        Ok(Self(raw.to_owned()))
    }

    /// Returns the validated 8-character lowercase hex string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for RunId {
    type Err = E2eError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for RunId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Returns `true` iff `ip` is a non-BEP42-exempt synthetic global unicast address suitable for
/// exercising BEP 42 and `libtorrent` non-local routing checks inside an isolated `--internal` network.
///
/// Explicitly rejects all BEP 42-exempt ranges (RFC 1918, loopback, link-local, ULA, unspecified,
/// multicast) as well as RFC 3849 (`2001:db8::/32`), RFC 5737 (`192.0.2.0/24`, `198.51.100.0/24`,
/// `203.0.113.0/24`), RFC 2544 (`198.18.0.0/15`), CGNAT (`100.64.0.0/10`), broadcast
/// (`255.255.255.255`), reserved `240.0.0.0/4`, and IPv4-mapped IPv6 (`::ffff:0:0/96`).
#[must_use]
pub fn is_synthetic_global_unicast(ip: IpAddr) -> bool {
    if is_bep42_exempt(ip) {
        return false;
    }
    match ip {
        IpAddr::V4(v4) => is_synthetic_global_unicast_v4(v4),
        IpAddr::V6(v6) => is_synthetic_global_unicast_v6(v6),
    }
}

const fn is_synthetic_global_unicast_v4(v4: Ipv4Addr) -> bool {
    let o = v4.octets();
    let is_cgnat = o[0] == 100 && (o[1] & 0xc0) == 64; // 100.64.0.0/10
    let is_ietf_protocol = o[0] == 192 && o[1] == 0 && o[2] == 0; // 192.0.0.0/24
    let is_benchmark = o[0] == 198 && (o[1] & 0xfe) == 18; // 198.18.0.0/15 (RFC 2544)
    let is_reserved_high = o[0] >= 240; // 240.0.0.0/4 + 255.255.255.255 broadcast

    !v4.is_unspecified()
        && o[0] != 0
        && !v4.is_loopback()
        && !v4.is_private()
        && !v4.is_link_local()
        && !v4.is_multicast()
        && !v4.is_broadcast()
        && !v4.is_documentation() // RFC 5737: 192.0.2/24, 198.51.100/24, 203.0.113/24
        && !is_cgnat
        && !is_ietf_protocol
        && !is_benchmark
        && !is_reserved_high
}

const fn is_synthetic_global_unicast_v6(v6: Ipv6Addr) -> bool {
    // Reject IPv4-mapped IPv6 (::ffff:0:0/96) and any non-global-unicast prefix outside 2000::/3.
    if v6.to_ipv4_mapped().is_some() {
        return false;
    }
    let segs = v6.segments();
    let is_global_unicast_2000_3 = (segs[0] & 0xe000) == 0x2000;
    let is_rfc3849_doc = segs[0] == 0x2001 && segs[1] == 0x0db8; // 2001:db8::/32
    let is_benchmark = segs[0] == 0x2001 && segs[1] == 0x0002 && segs[2] == 0x0000; // 2001:2::/48

    is_global_unicast_2000_3
        && !is_rfc3849_doc
        && !is_benchmark
        && !v6.is_unspecified()
        && !v6.is_loopback()
        && !v6.is_multicast()
        && !v6.is_unicast_link_local()
        && !v6.is_unique_local()
}

/// Validated IPv4 CIDR prefix (`network` has zero host bits).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ipv4Cidr {
    network: Ipv4Addr,
    prefix_len: u8,
}

impl Ipv4Cidr {
    /// Parses an IPv4 CIDR block, verifying `prefix_len <= 32` and zero host bits.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::InvalidTopology`] if `prefix_len > 32` or host bits are non-zero.
    pub fn new(network: Ipv4Addr, prefix_len: u8) -> Result<Self, E2eError> {
        if prefix_len > 32 {
            return Err(E2eError::InvalidTopology(format!(
                "invalid IPv4 prefix length /{prefix_len}"
            )));
        }
        let mask = ipv4_mask(prefix_len);
        let raw = u32::from(network);
        if (raw & !mask) != 0 {
            return Err(E2eError::InvalidTopology(format!(
                "IPv4 CIDR {network}/{prefix_len} has non-zero host bits"
            )));
        }
        Ok(Self {
            network,
            prefix_len,
        })
    }

    /// Network base address.
    #[must_use]
    pub const fn network(self) -> Ipv4Addr {
        self.network
    }

    /// Prefix length (`0..=32`).
    #[must_use]
    pub const fn prefix_len(self) -> u8 {
        self.prefix_len
    }

    /// Returns `true` if `addr` belongs to this CIDR range.
    #[must_use]
    pub const fn contains(self, addr: Ipv4Addr) -> bool {
        let mask = ipv4_mask(self.prefix_len);
        (u32::from_be_bytes(addr.octets()) & mask)
            == (u32::from_be_bytes(self.network.octets()) & mask)
    }

    /// Returns `true` if `other` is wholly contained inside `self`.
    #[must_use]
    pub const fn contains_cidr(self, other: Self) -> bool {
        other.prefix_len >= self.prefix_len && self.contains(other.network)
    }
}

impl fmt::Display for Ipv4Cidr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.network, self.prefix_len)
    }
}

const fn ipv4_mask(prefix_len: u8) -> u32 {
    if prefix_len == 0 {
        0
    } else {
        !0u32 << (32 - prefix_len)
    }
}

/// Validated IPv6 CIDR prefix (`network` has zero host bits).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ipv6Cidr {
    network: Ipv6Addr,
    prefix_len: u8,
}

impl Ipv6Cidr {
    /// Parses an IPv6 CIDR block, verifying `prefix_len <= 128` and zero host bits.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::InvalidTopology`] if `prefix_len > 128` or host bits are non-zero.
    pub fn new(network: Ipv6Addr, prefix_len: u8) -> Result<Self, E2eError> {
        if prefix_len > 128 {
            return Err(E2eError::InvalidTopology(format!(
                "invalid IPv6 prefix length /{prefix_len}"
            )));
        }
        let mask = ipv6_mask(prefix_len);
        let raw = u128::from(network);
        if (raw & !mask) != 0 {
            return Err(E2eError::InvalidTopology(format!(
                "IPv6 CIDR {network}/{prefix_len} has non-zero host bits"
            )));
        }
        Ok(Self {
            network,
            prefix_len,
        })
    }

    /// Network base address.
    #[must_use]
    pub const fn network(self) -> Ipv6Addr {
        self.network
    }

    /// Prefix length (`0..=128`).
    #[must_use]
    pub const fn prefix_len(self) -> u8 {
        self.prefix_len
    }

    /// Returns `true` if `addr` belongs to this CIDR range.
    #[must_use]
    pub const fn contains(self, addr: Ipv6Addr) -> bool {
        let mask = ipv6_mask(self.prefix_len);
        (u128::from_be_bytes(addr.octets()) & mask)
            == (u128::from_be_bytes(self.network.octets()) & mask)
    }
}

impl fmt::Display for Ipv6Cidr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.network, self.prefix_len)
    }
}

const fn ipv6_mask(prefix_len: u8) -> u128 {
    if prefix_len == 0 {
        0
    } else {
        !0u128 << (128 - prefix_len)
    }
}

/// Static dual-stack IP assignment input for a single [`PeerRole`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerAssignment {
    pub role: PeerRole,
    pub ipv4: Ipv4Addr,
    pub ipv6: Ipv6Addr,
}

/// Validated dual-stack address endpoints for a peer in [`ClusterTopology`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerEndpoints {
    role: PeerRole,
    ipv4: Ipv4Addr,
    ipv6: Ipv6Addr,
    dht_port: u16,
}

impl PeerEndpoints {
    /// Peer role.
    #[must_use]
    pub const fn role(self) -> PeerRole {
        self.role
    }

    /// Assigned static IPv4 address.
    #[must_use]
    pub const fn ipv4(self) -> Ipv4Addr {
        self.ipv4
    }

    /// Assigned static IPv6 address.
    #[must_use]
    pub const fn ipv6(self) -> Ipv6Addr {
        self.ipv6
    }

    /// DHT/BitTorrent listening port.
    #[must_use]
    pub const fn dht_port(self) -> u16 {
        self.dht_port
    }

    /// IPv4 `SocketAddr` for DHT / `BitTorrent` traffic.
    #[must_use]
    pub const fn dht_v4(self) -> SocketAddrV4 {
        SocketAddrV4::new(self.ipv4, self.dht_port)
    }

    /// IPv6 `SocketAddr` for DHT / `BitTorrent` traffic.
    #[must_use]
    pub const fn dht_v6(self) -> SocketAddrV6 {
        SocketAddrV6::new(self.ipv6, self.dht_port, 0, 0)
    }

    /// Generic IPv4 [`SocketAddr`].
    #[must_use]
    pub const fn dht_socket_v4(self) -> SocketAddr {
        SocketAddr::V4(self.dht_v4())
    }

    /// Generic IPv6 [`SocketAddr`].
    #[must_use]
    pub const fn dht_socket_v6(self) -> SocketAddr {
        SocketAddr::V6(self.dht_v6())
    }
}

/// Validated isolated fake-public dual-stack cluster topology.
///
/// All fields are private so instances can only be obtained after full invariant validation via
/// [`ClusterTopology::new`] or [`ClusterTopology::default_topology`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterTopology {
    v4_subnet: Ipv4Cidr,
    v4_gateway: Ipv4Addr,
    v4_ip_range: Ipv4Cidr,
    v6_subnet: Ipv6Cidr,
    v6_gateway: Ipv6Addr,
    peers: BTreeMap<PeerRole, PeerEndpoints>,
}

impl ClusterTopology {
    /// Constructs the canonical Plan 10 fake-public isolated dual-stack topology.
    ///
    /// # Panics
    ///
    /// Never panics; verified by unit tests against [`ClusterTopology::new`].
    #[must_use]
    pub fn default_topology() -> Self {
        let v4_subnet =
            Ipv4Cidr::new(Ipv4Addr::new(203, 114, 0, 0), 16).expect("valid default v4 subnet");
        let v4_gateway = Ipv4Addr::new(203, 114, 0, 1);
        let v4_ip_range =
            Ipv4Cidr::new(Ipv4Addr::new(203, 114, 200, 0), 24).expect("valid default v4 ip-range");
        let v6_subnet = Ipv6Cidr::new(Ipv6Addr::new(0x2001, 0x0db9, 0, 0, 0, 0, 0, 0), 40)
            .expect("valid default v6 subnet");
        let v6_gateway = Ipv6Addr::new(0x2001, 0x0db9, 0, 0, 0, 0, 0, 1);

        let peers = [
            PeerAssignment {
                role: PeerRole::DhtRouter,
                ipv4: Ipv4Addr::new(203, 114, 1, 10),
                ipv6: Ipv6Addr::new(0x2001, 0x0db9, 1, 0, 0, 0, 0, 0x10),
            },
            PeerAssignment {
                role: PeerRole::QbtDual,
                ipv4: Ipv4Addr::new(203, 114, 2, 10),
                ipv6: Ipv6Addr::new(0x2001, 0x0db9, 2, 0, 0, 0, 0, 0x10),
            },
            PeerAssignment {
                role: PeerRole::TransmissionV1,
                ipv4: Ipv4Addr::new(203, 114, 3, 10),
                ipv6: Ipv6Addr::new(0x2001, 0x0db9, 3, 0, 0, 0, 0, 0x10),
            },
            PeerAssignment {
                role: PeerRole::QbtUtp,
                ipv4: Ipv4Addr::new(203, 114, 4, 10),
                ipv6: Ipv6Addr::new(0x2001, 0x0db9, 4, 0, 0, 0, 0, 0x10),
            },
            PeerAssignment {
                role: PeerRole::QbtV6,
                ipv4: Ipv4Addr::new(203, 114, 199, 5),
                ipv6: Ipv6Addr::new(0x2001, 0x0db9, 5, 0, 0, 0, 0, 0x10),
            },
            PeerAssignment {
                role: PeerRole::Btindexer,
                ipv4: Ipv4Addr::new(203, 114, 10, 10),
                ipv6: Ipv6Addr::new(0x2001, 0x0db9, 0x10, 0, 0, 0, 0, 0x10),
            },
        ];

        Self::new(
            v4_subnet,
            v4_gateway,
            v4_ip_range,
            v6_subnet,
            v6_gateway,
            &peers,
        )
        .expect("default Plan 10 topology must always satisfy all invariants")
    }

    /// Validates and constructs a [`ClusterTopology`].
    ///
    /// Enforces:
    /// - `v4_ip_range` is contained within `v4_subnet`, and both gateways lie inside their subnets
    ///   (and `v4_gateway` is outside `v4_ip_range`).
    /// - Exactly one assignment exists for every [`PeerRole`].
    /// - Every peer IPv4 and IPv6 satisfies `!is_bep42_exempt(ip)` and `is_synthetic_global_unicast(ip)`.
    /// - Every peer IP is inside its subnet, does not equal the gateway, and no static IPv4 overlaps `v4_ip_range`.
    /// - No duplicate IPv4 or IPv6 addresses across peers.
    /// - Guaranteed BEP 42 voters have `>= 3` distinct `/24` IPv4 prefixes and `>= 3` distinct `/48` IPv6 prefixes.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::InvalidTopology`] on any invariant violation.
    pub fn new(
        v4_subnet: Ipv4Cidr,
        v4_gateway: Ipv4Addr,
        v4_ip_range: Ipv4Cidr,
        v6_subnet: Ipv6Cidr,
        v6_gateway: Ipv6Addr,
        assignments: &[PeerAssignment],
    ) -> Result<Self, E2eError> {
        validate_subnets_and_gateways(v4_subnet, v4_gateway, v4_ip_range, v6_subnet, v6_gateway)?;

        let mut peers = BTreeMap::new();
        let mut seen_v4 = HashSet::with_capacity(PeerRole::ALL.len());
        let mut seen_v6 = HashSet::with_capacity(PeerRole::ALL.len());
        let mut v4_voter_prefixes = HashSet::new();
        let mut v6_voter_prefixes = HashSet::new();

        for &entry in assignments {
            if peers.contains_key(&entry.role) {
                return Err(E2eError::InvalidTopology(format!(
                    "duplicate peer assignment for role '{}'",
                    entry.role
                )));
            }

            validate_peer_ip_v4(entry, v4_subnet, v4_gateway, v4_ip_range, &mut seen_v4)?;
            validate_peer_ip_v6(entry, v6_subnet, v6_gateway, &mut seen_v6)?;

            if entry.role.is_guaranteed_bep42_v4_voter() {
                let o = entry.ipv4.octets();
                v4_voter_prefixes.insert([o[0], o[1], o[2]]);
            }
            if entry.role.is_guaranteed_bep42_v6_voter() {
                let s = entry.ipv6.segments();
                v6_voter_prefixes.insert([s[0], s[1], s[2]]);
            }

            peers.insert(
                entry.role,
                PeerEndpoints {
                    role: entry.role,
                    ipv4: entry.ipv4,
                    ipv6: entry.ipv6,
                    dht_port: DEFAULT_DHT_PORT,
                },
            );
        }

        for role in PeerRole::ALL {
            if !peers.contains_key(&role) {
                return Err(E2eError::InvalidTopology(format!(
                    "missing peer assignment for required role '{role}'"
                )));
            }
        }

        if v4_voter_prefixes.len() < MIN_BEP42_VOTER_PREFIXES {
            return Err(E2eError::InvalidTopology(format!(
                "BEP 42 IPv4 voters span only {} distinct /24 prefixes (minimum {MIN_BEP42_VOTER_PREFIXES})",
                v4_voter_prefixes.len()
            )));
        }
        if v6_voter_prefixes.len() < MIN_BEP42_VOTER_PREFIXES {
            return Err(E2eError::InvalidTopology(format!(
                "BEP 42 IPv6 voters span only {} distinct /48 prefixes (minimum {MIN_BEP42_VOTER_PREFIXES})",
                v6_voter_prefixes.len()
            )));
        }

        Ok(Self {
            v4_subnet,
            v4_gateway,
            v4_ip_range,
            v6_subnet,
            v6_gateway,
            peers,
        })
    }

    /// IPv4 network CIDR (`203.114.0.0/16` by default).
    #[must_use]
    pub const fn v4_subnet(&self) -> Ipv4Cidr {
        self.v4_subnet
    }

    /// IPv4 network gateway (`203.114.0.1` by default).
    #[must_use]
    pub const fn v4_gateway(&self) -> Ipv4Addr {
        self.v4_gateway
    }

    /// Netavark dynamic IPAM `--ip-range` (`203.114.200.0/24` by default).
    #[must_use]
    pub const fn v4_ip_range(&self) -> Ipv4Cidr {
        self.v4_ip_range
    }

    /// IPv6 network CIDR (`2001:db9::/40` by default).
    #[must_use]
    pub const fn v6_subnet(&self) -> Ipv6Cidr {
        self.v6_subnet
    }

    /// IPv6 network gateway (`2001:db9::1` by default).
    #[must_use]
    pub const fn v6_gateway(&self) -> Ipv6Addr {
        self.v6_gateway
    }

    /// Returns the validated endpoints for `role`.
    ///
    /// # Panics
    ///
    /// Never panics; [`ClusterTopology::new`] guarantees all [`PeerRole`] variants are present.
    #[must_use]
    pub fn peer(&self, role: PeerRole) -> PeerEndpoints {
        *self
            .peers
            .get(&role)
            .expect("ClusterTopology guarantees all PeerRole variants exist")
    }

    /// Iterates over all six peer endpoints in canonical role order.
    pub fn peers(&self) -> impl Iterator<Item = PeerEndpoints> + '_ {
        self.peers.values().copied()
    }
}

fn validate_subnets_and_gateways(
    v4_subnet: Ipv4Cidr,
    v4_gateway: Ipv4Addr,
    v4_ip_range: Ipv4Cidr,
    v6_subnet: Ipv6Cidr,
    v6_gateway: Ipv6Addr,
) -> Result<(), E2eError> {
    if !v4_subnet.contains_cidr(v4_ip_range) {
        return Err(E2eError::InvalidTopology(format!(
            "IPv4 --ip-range {v4_ip_range} is not inside subnet {v4_subnet}"
        )));
    }
    if !v4_subnet.contains(v4_gateway) {
        return Err(E2eError::InvalidTopology(format!(
            "IPv4 gateway {v4_gateway} is not inside subnet {v4_subnet}"
        )));
    }
    if v4_ip_range.contains(v4_gateway) {
        return Err(E2eError::InvalidTopology(format!(
            "IPv4 gateway {v4_gateway} overlaps dynamic --ip-range {v4_ip_range}"
        )));
    }
    if !v6_subnet.contains(v6_gateway) {
        return Err(E2eError::InvalidTopology(format!(
            "IPv6 gateway {v6_gateway} is not inside subnet {v6_subnet}"
        )));
    }
    Ok(())
}

fn validate_peer_ip_v4(
    entry: PeerAssignment,
    v4_subnet: Ipv4Cidr,
    v4_gateway: Ipv4Addr,
    v4_ip_range: Ipv4Cidr,
    seen_v4: &mut HashSet<Ipv4Addr>,
) -> Result<(), E2eError> {
    let ip = IpAddr::V4(entry.ipv4);
    if is_bep42_exempt(ip) || !is_synthetic_global_unicast(ip) {
        return Err(E2eError::InvalidTopology(format!(
            "peer '{}' IPv4 {} is not a non-exempt synthetic global unicast address",
            entry.role, entry.ipv4
        )));
    }
    if !v4_subnet.contains(entry.ipv4) {
        return Err(E2eError::InvalidTopology(format!(
            "peer '{}' IPv4 {} is outside subnet {v4_subnet}",
            entry.role, entry.ipv4
        )));
    }
    if entry.ipv4 == v4_gateway {
        return Err(E2eError::InvalidTopology(format!(
            "peer '{}' IPv4 {} collides with gateway {v4_gateway}",
            entry.role, entry.ipv4
        )));
    }
    if v4_ip_range.contains(entry.ipv4) {
        return Err(E2eError::InvalidTopology(format!(
            "peer '{}' static IPv4 {} overlaps Netavark dynamic --ip-range {v4_ip_range}",
            entry.role, entry.ipv4
        )));
    }
    if !seen_v4.insert(entry.ipv4) {
        return Err(E2eError::InvalidTopology(format!(
            "duplicate IPv4 address {} on peer '{}'",
            entry.ipv4, entry.role
        )));
    }
    Ok(())
}

fn validate_peer_ip_v6(
    entry: PeerAssignment,
    v6_subnet: Ipv6Cidr,
    v6_gateway: Ipv6Addr,
    seen_v6: &mut HashSet<Ipv6Addr>,
) -> Result<(), E2eError> {
    let ip = IpAddr::V6(entry.ipv6);
    if is_bep42_exempt(ip) || !is_synthetic_global_unicast(ip) {
        return Err(E2eError::InvalidTopology(format!(
            "peer '{}' IPv6 {} is not a non-exempt synthetic global unicast address",
            entry.role, entry.ipv6
        )));
    }
    if !v6_subnet.contains(entry.ipv6) {
        return Err(E2eError::InvalidTopology(format!(
            "peer '{}' IPv6 {} is outside subnet {v6_subnet}",
            entry.role, entry.ipv6
        )));
    }
    if entry.ipv6 == v6_gateway {
        return Err(E2eError::InvalidTopology(format!(
            "peer '{}' IPv6 {} collides with gateway {v6_gateway}",
            entry.role, entry.ipv6
        )));
    }
    if !seen_v6.insert(entry.ipv6) {
        return Err(E2eError::InvalidTopology(format!(
            "duplicate IPv6 address {} on peer '{}'",
            entry.ipv6, entry.role
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_assignments() -> Vec<PeerAssignment> {
        let topo = ClusterTopology::default_topology();
        PeerRole::ALL
            .iter()
            .map(|&role| {
                let p = topo.peer(role);
                PeerAssignment {
                    role,
                    ipv4: p.ipv4(),
                    ipv6: p.ipv6(),
                }
            })
            .collect()
    }

    #[test]
    fn default_topology_is_valid_and_has_expected_endpoints() {
        let topo = ClusterTopology::default_topology();
        assert_eq!(topo.v4_subnet().to_string(), "203.114.0.0/16");
        assert_eq!(topo.v4_gateway(), Ipv4Addr::new(203, 114, 0, 1));
        assert_eq!(topo.v4_ip_range().to_string(), "203.114.200.0/24");
        assert_eq!(topo.v6_subnet().to_string(), "2001:db9::/40");
        assert_eq!(
            topo.v6_gateway(),
            Ipv6Addr::new(0x2001, 0x0db9, 0, 0, 0, 0, 0, 1)
        );
        assert_eq!(topo.peers().count(), 6);
        assert_eq!(
            topo.peer(PeerRole::DhtRouter).dht_v4(),
            "203.114.1.10:6881".parse().unwrap()
        );
        assert_eq!(
            topo.peer(PeerRole::QbtV6).ipv4(),
            Ipv4Addr::new(203, 114, 199, 5)
        );
        assert_eq!(
            topo.peer(PeerRole::Btindexer).dht_v6(),
            "[2001:db9:10::10]:6881".parse().unwrap()
        );
    }

    #[test]
    fn run_id_validation_and_container_naming() {
        let valid = RunId::parse("0123abcd").expect("valid 8-hex run_id");
        assert_eq!(valid.as_str(), "0123abcd");
        assert_eq!(
            PeerRole::DhtRouter.container_name(&valid),
            "dht-router-0123abcd"
        );
        assert_eq!(
            PeerRole::QbtDual.container_name(&valid),
            "qbt-dual-0123abcd"
        );
        assert_eq!(
            PeerRole::TransmissionV1.container_name(&valid),
            "transmission-v1-0123abcd"
        );
        assert_eq!(PeerRole::QbtUtp.container_name(&valid), "qbt-utp-0123abcd");
        assert_eq!(PeerRole::QbtV6.container_name(&valid), "qbt-v6-0123abcd");
        assert_eq!(
            PeerRole::Btindexer.container_name(&valid),
            "btindexer-0123abcd"
        );

        for invalid in [
            "",
            "1234567",
            "123456789",
            "0123ABCD",
            "0123abcg",
            "0123-abc",
            "0123 abc",
        ] {
            assert!(
                matches!(RunId::parse(invalid), Err(E2eError::InvalidTopology(_))),
                "expected invalid RunId for '{invalid}'"
            );
        }
    }

    #[test]
    fn synthetic_global_unicast_rejects_reserved_and_bep42_exempt_ranges() {
        let rejected = [
            // RFC 1918
            "10.0.0.1",
            "172.16.0.1",
            "192.168.1.1",
            // ULA
            "fc00::1",
            "fd12:3456:789a::1",
            // RFC 3849 IPv6 documentation
            "2001:db8::1",
            "2001:db8:ffff::10",
            // RFC 5737 IPv4 documentation
            "192.0.2.10",
            "198.51.100.10",
            "203.0.113.10",
            // RFC 2544 benchmarking
            "198.18.1.10",
            "198.19.255.10",
            // CGNAT (RFC 6598)
            "100.64.1.10",
            "100.127.255.254",
            // Broadcast, unspecified, loopback, link-local, multicast, high reserved
            "255.255.255.255",
            "0.0.0.0",
            "0.1.2.3",
            "::",
            "127.0.0.1",
            "::1",
            "169.254.1.1",
            "fe80::1",
            "224.0.0.1",
            "ff02::1",
            "240.0.0.1",
            // IPv4-mapped IPv6
            "::ffff:8.8.8.8",
            "::ffff:192.168.1.1",
            "::ffff:203.114.1.10",
        ];

        for ip_str in rejected {
            let ip: IpAddr = ip_str.parse().expect("valid IP syntax");
            assert!(
                !is_synthetic_global_unicast(ip),
                "expected {ip_str} to be rejected by is_synthetic_global_unicast"
            );
        }

        let accepted = [
            "203.114.1.10",
            "203.114.199.5",
            "198.17.255.254",
            "198.20.0.1",
            "100.63.255.254",
            "100.128.0.1",
            "2001:db9:1::10",
            "2001:db9:10::10",
            "2606:4700:4700::1111",
        ];

        for ip_str in accepted {
            let ip: IpAddr = ip_str.parse().expect("valid IP syntax");
            assert!(
                is_synthetic_global_unicast(ip),
                "expected {ip_str} to be accepted by is_synthetic_global_unicast"
            );
        }
    }

    #[test]
    fn topology_rejects_reserved_and_exempt_peer_ips() {
        let base = ClusterTopology::default_topology();

        for bad_v4 in [
            Ipv4Addr::new(10, 0, 1, 10),
            Ipv4Addr::new(192, 0, 2, 10),
            Ipv4Addr::new(198, 51, 100, 10),
            Ipv4Addr::new(203, 0, 113, 10),
            Ipv4Addr::new(198, 18, 1, 10),
            Ipv4Addr::new(100, 64, 1, 10),
        ] {
            let first = bad_v4.octets()[0];
            let v4_net = Ipv4Cidr::new(Ipv4Addr::new(first, 0, 0, 0), 8).unwrap();
            let v4_gw = Ipv4Addr::new(first, 250, 0, 1);
            let v4_range = Ipv4Cidr::new(Ipv4Addr::new(first, 200, 0, 0), 16).unwrap();
            let mut peers = default_assignments();
            for (idx, p) in peers.iter_mut().enumerate() {
                p.ipv4 = Ipv4Addr::new(first, 10, u8::try_from(idx + 1).unwrap(), 10);
            }
            peers[0].ipv4 = bad_v4;
            assert!(
                matches!(
                    ClusterTopology::new(
                        v4_net,
                        v4_gw,
                        v4_range,
                        base.v6_subnet(),
                        base.v6_gateway(),
                        &peers
                    ),
                    Err(E2eError::InvalidTopology(_))
                ),
                "expected ClusterTopology::new to reject {bad_v4}"
            );
        }

        for bad_v6_prefix in [0x0db8_u16, 0xfd00_u16] {
            let net_seg0 = if bad_v6_prefix == 0xfd00 {
                0xfd00
            } else {
                0x2001
            };
            let net_seg1 = if bad_v6_prefix == 0xfd00 {
                0x0001
            } else {
                0x0db8
            };
            let v6_net =
                Ipv6Cidr::new(Ipv6Addr::new(net_seg0, net_seg1, 0, 0, 0, 0, 0, 0), 40).unwrap();
            let v6_gw = Ipv6Addr::new(net_seg0, net_seg1, 0, 0, 0, 0, 0, 1);
            let mut peers = default_assignments();
            for (idx, p) in peers.iter_mut().enumerate() {
                p.ipv6 = Ipv6Addr::new(
                    net_seg0,
                    net_seg1,
                    u16::try_from(idx + 1).unwrap(),
                    0,
                    0,
                    0,
                    0,
                    0x10,
                );
            }
            assert!(matches!(
                ClusterTopology::new(
                    base.v4_subnet(),
                    base.v4_gateway(),
                    base.v4_ip_range(),
                    v6_net,
                    v6_gw,
                    &peers
                ),
                Err(E2eError::InvalidTopology(_))
            ));
        }
    }

    #[test]
    fn topology_rejects_duplicates_ip_range_overlap_and_low_voter_diversity() {
        let base = ClusterTopology::default_topology();

        // Duplicate IPv4
        let mut dup_v4 = default_assignments();
        dup_v4[1].ipv4 = dup_v4[0].ipv4;
        assert!(matches!(
            ClusterTopology::new(
                base.v4_subnet(),
                base.v4_gateway(),
                base.v4_ip_range(),
                base.v6_subnet(),
                base.v6_gateway(),
                &dup_v4
            ),
            Err(E2eError::InvalidTopology(_))
        ));

        // Duplicate IPv6
        let mut dup_v6 = default_assignments();
        dup_v6[1].ipv6 = dup_v6[0].ipv6;
        assert!(matches!(
            ClusterTopology::new(
                base.v4_subnet(),
                base.v4_gateway(),
                base.v4_ip_range(),
                base.v6_subnet(),
                base.v6_gateway(),
                &dup_v6
            ),
            Err(E2eError::InvalidTopology(_))
        ));

        // Static IP overlapping --ip-range 203.114.200.0/24
        let mut overlap_range = default_assignments();
        overlap_range[4].ipv4 = Ipv4Addr::new(203, 114, 200, 5);
        assert!(matches!(
            ClusterTopology::new(
                base.v4_subnet(),
                base.v4_gateway(),
                base.v4_ip_range(),
                base.v6_subnet(),
                base.v6_gateway(),
                &overlap_range
            ),
            Err(E2eError::InvalidTopology(_))
        ));

        // Less than 3 distinct /24 prefixes among IPv4 BEP 42 voters (DhtRouter & QbtDual share /24)
        let mut low_v4_diversity = default_assignments();
        low_v4_diversity[1].ipv4 = Ipv4Addr::new(203, 114, 1, 11);
        assert!(matches!(
            ClusterTopology::new(
                base.v4_subnet(),
                base.v4_gateway(),
                base.v4_ip_range(),
                base.v6_subnet(),
                base.v6_gateway(),
                &low_v4_diversity
            ),
            Err(E2eError::InvalidTopology(_))
        ));

        // Less than 3 distinct /48 prefixes among IPv6 BEP 42 voters (4 voters collapsed to 2 /48s)
        let mut low_v6_diversity = default_assignments();
        low_v6_diversity[1].ipv6 = Ipv6Addr::new(0x2001, 0x0db9, 1, 0, 0, 0, 0, 0x11);
        low_v6_diversity[3].ipv6 = Ipv6Addr::new(0x2001, 0x0db9, 4, 0, 0, 0, 0, 0x10);
        low_v6_diversity[4].ipv6 = Ipv6Addr::new(0x2001, 0x0db9, 4, 0, 0, 0, 0, 0x11);
        assert!(matches!(
            ClusterTopology::new(
                base.v4_subnet(),
                base.v4_gateway(),
                base.v4_ip_range(),
                base.v6_subnet(),
                base.v6_gateway(),
                &low_v6_diversity
            ),
            Err(E2eError::InvalidTopology(_))
        ));
    }
}
