//! Address family, canonical socket endpoint, network prefix, and virtual-node identifiers.

use std::fmt;
use std::net::{IpAddr, SocketAddr, SocketAddrV4, SocketAddrV6};

/// Supported IP address families for dual-stack DHT operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IpFamily {
    /// IPv4 address family.
    V4,
    /// IPv6 address family.
    V6,
}

impl IpFamily {
    /// Returns the canonical [`IpFamily`] of `ip` (unmapping IPv4-mapped IPv6 to [`Self::V4`]).
    #[must_use]
    pub const fn of_ip(ip: IpAddr) -> Self {
        match canonicalize_ip(ip) {
            IpAddr::V4(_) => Self::V4,
            IpAddr::V6(_) => Self::V6,
        }
    }

    /// Returns `true` if this family is IPv4.
    #[must_use]
    pub const fn is_v4(self) -> bool {
        matches!(self, Self::V4)
    }

    /// Returns `true` if this family is IPv6.
    #[must_use]
    pub const fn is_v6(self) -> bool {
        matches!(self, Self::V6)
    }

    /// Returns the domain-separation byte tag (`4` for IPv4, `6` for IPv6).
    #[must_use]
    pub const fn tag(self) -> u8 {
        match self {
            Self::V4 => 4,
            Self::V6 => 6,
        }
    }
}

impl fmt::Display for IpFamily {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::V4 => f.write_str("ipv4"),
            Self::V6 => f.write_str("ipv6"),
        }
    }
}

/// Canonicalizes an [`IpAddr`] by unmapping IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`)
/// into [`IpAddr::V4`].
#[must_use]
pub const fn canonicalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(v4) => IpAddr::V4(v4),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum CanonicalAddrInner {
    V4(SocketAddrV4),
    V6(SocketAddrV6),
}

/// Sealed canonicalized socket endpoint guaranteed to separate IPv4 (including unmapped
/// `::ffff:a.b.c.d`) from native IPv6 and to normalize IPv6 `flowinfo` to `0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CanonicalAddr(CanonicalAddrInner);

impl CanonicalAddr {
    /// Canonicalizes an arbitrary [`SocketAddr`].
    #[must_use]
    pub const fn from_socket_addr(addr: SocketAddr) -> Self {
        match addr {
            SocketAddr::V4(v4) => Self(CanonicalAddrInner::V4(v4)),
            SocketAddr::V6(v6) => match v6.ip().to_ipv4_mapped() {
                Some(v4) => Self(CanonicalAddrInner::V4(SocketAddrV4::new(v4, v6.port()))),
                None => Self(CanonicalAddrInner::V6(SocketAddrV6::new(
                    *v6.ip(),
                    v6.port(),
                    0,
                    v6.scope_id(),
                ))),
            },
        }
    }

    /// Constructs a canonical IPv4 endpoint directly from a [`SocketAddrV4`].
    #[must_use]
    pub const fn from_v4(addr: SocketAddrV4) -> Self {
        Self(CanonicalAddrInner::V4(addr))
    }

    /// Returns the [`IpFamily`] of this canonical address.
    #[must_use]
    pub const fn family(self) -> IpFamily {
        match self.0 {
            CanonicalAddrInner::V4(_) => IpFamily::V4,
            CanonicalAddrInner::V6(_) => IpFamily::V6,
        }
    }

    /// Returns the underlying canonical [`IpAddr`].
    #[must_use]
    pub const fn ip(self) -> IpAddr {
        match self.0 {
            CanonicalAddrInner::V4(v4) => IpAddr::V4(*v4.ip()),
            CanonicalAddrInner::V6(v6) => IpAddr::V6(*v6.ip()),
        }
    }

    /// Returns the UDP port number.
    #[must_use]
    pub const fn port(self) -> u16 {
        match self.0 {
            CanonicalAddrInner::V4(v4) => v4.port(),
            CanonicalAddrInner::V6(v6) => v6.port(),
        }
    }

    /// Returns the inner [`SocketAddrV4`] if this endpoint is IPv4.
    #[must_use]
    pub const fn as_v4(self) -> Option<SocketAddrV4> {
        match self.0 {
            CanonicalAddrInner::V4(v4) => Some(v4),
            CanonicalAddrInner::V6(_) => None,
        }
    }

    /// Returns the inner [`SocketAddrV6`] if this endpoint is IPv6.
    #[must_use]
    pub const fn as_v6(self) -> Option<SocketAddrV6> {
        match self.0 {
            CanonicalAddrInner::V4(_) => None,
            CanonicalAddrInner::V6(v6) => Some(v6),
        }
    }

    /// Converts back into a standard [`SocketAddr`].
    #[must_use]
    pub const fn to_socket_addr(self) -> SocketAddr {
        match self.0 {
            CanonicalAddrInner::V4(v4) => SocketAddr::V4(v4),
            CanonicalAddrInner::V6(v6) => SocketAddr::V6(v6),
        }
    }

    /// Returns the aggregation [`NetPrefix`] (`/24` for IPv4, `/48` for IPv6).
    #[must_use]
    pub const fn prefix(self) -> NetPrefix {
        NetPrefix::from_ip(self.ip())
    }

    /// Returns `true` if this address is eligible as a routable DHT peer endpoint.
    ///
    /// Rejects port `0`, the IPv4 `0.0.0.0/8` "this network" range (including `0.0.0.0`),
    /// IPv6 unspecified (`::`), multicast addresses, and IPv4 broadcast (`255.255.255.255`).
    #[must_use]
    pub const fn is_routable_peer(&self) -> bool {
        match self.0 {
            CanonicalAddrInner::V4(v4) => {
                v4.port() != 0
                    && v4.ip().octets()[0] != 0
                    && !v4.ip().is_multicast()
                    && !v4.ip().is_broadcast()
            }
            CanonicalAddrInner::V6(v6) => {
                v6.port() != 0 && !v6.ip().is_unspecified() && !v6.ip().is_multicast()
            }
        }
    }
}

impl fmt::Display for CanonicalAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            CanonicalAddrInner::V4(v4) => fmt::Display::fmt(&v4, f),
            CanonicalAddrInner::V6(v6) => fmt::Display::fmt(&v6, f),
        }
    }
}

impl From<SocketAddr> for CanonicalAddr {
    fn from(addr: SocketAddr) -> Self {
        Self::from_socket_addr(addr)
    }
}

impl From<SocketAddrV4> for CanonicalAddr {
    fn from(addr: SocketAddrV4) -> Self {
        Self::from_v4(addr)
    }
}

impl From<CanonicalAddr> for SocketAddr {
    fn from(addr: CanonicalAddr) -> Self {
        addr.to_socket_addr()
    }
}

/// Canonicalizes an arbitrary [`SocketAddr`] at the UDP/DNS boundary.
///
/// - Converts IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) to IPv4.
/// - Zeroes `SocketAddrV6::flowinfo` so OS-received addresses hash and compare equal to
///   [`bt_protocol::krpc::CompactNodeV6`] endpoints.
#[must_use]
pub const fn canonicalize_socket_addr(addr: SocketAddr) -> CanonicalAddr {
    CanonicalAddr::from_socket_addr(addr)
}

/// Coarse network prefix used for Sybil-resistant IP aggregation (`/24` for IPv4, `/48` for IPv6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum NetPrefix {
    /// IPv4 `/24` prefix (first 3 octets).
    V4([u8; 3]),
    /// IPv6 `/48` prefix (first 6 octets).
    V6([u8; 6]),
}

impl NetPrefix {
    /// Extracts the [`NetPrefix`] from `ip`, unmapping IPv4-mapped IPv6 addresses first.
    #[must_use]
    pub const fn from_ip(ip: IpAddr) -> Self {
        match canonicalize_ip(ip) {
            IpAddr::V4(v4) => {
                let octets = v4.octets();
                Self::V4([octets[0], octets[1], octets[2]])
            }
            IpAddr::V6(v6) => {
                let octets = v6.octets();
                Self::V6([
                    octets[0], octets[1], octets[2], octets[3], octets[4], octets[5],
                ])
            }
        }
    }

    /// Returns the [`IpFamily`] of this prefix.
    #[must_use]
    pub const fn family(self) -> IpFamily {
        match self {
            Self::V4(_) => IpFamily::V4,
            Self::V6(_) => IpFamily::V6,
        }
    }
}

/// Identifies a specific virtual DHT node inside a dual-stack service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VirtualNodeId {
    /// Address family served by this virtual node.
    pub family: IpFamily,
    /// Zero-based virtual node index within `family`.
    pub index: u16,
}

impl VirtualNodeId {
    /// Creates a [`VirtualNodeId`] for `family` and zero-based `index`.
    #[must_use]
    pub const fn new(family: IpFamily, index: u16) -> Self {
        Self { family, index }
    }
}

impl fmt::Display for VirtualNodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.family, self.index)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::net::{Ipv4Addr, Ipv6Addr};

    use super::*;

    #[test]
    fn canonicalize_unmaps_v4_mapped_v6_and_zeroes_flowinfo() {
        let mapped_raw = SocketAddr::V6(SocketAddrV6::new(
            Ipv4Addr::new(203, 0, 113, 42).to_ipv6_mapped(),
            6881,
            0x1234,
            7,
        ));
        let native_v4_socket = SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 42), 6881);
        let native_v4 = SocketAddr::V4(native_v4_socket);

        let canon_mapped = canonicalize_socket_addr(mapped_raw);
        let canon_v4 = CanonicalAddr::from_v4(native_v4_socket);
        assert_eq!(canon_mapped, canon_v4);
        assert_eq!(canon_mapped, CanonicalAddr::from(native_v4));
        assert_eq!(canon_mapped.family(), IpFamily::V4);
        assert_eq!(canon_mapped.as_v4(), Some(native_v4_socket));
        assert_eq!(canon_mapped.as_v6(), None);
        assert_eq!(canon_mapped.port(), 6881);
        assert_eq!(canon_mapped.to_socket_addr(), native_v4);

        let v6_with_flow = SocketAddr::V6(SocketAddrV6::new(
            "2001:db8::1".parse::<Ipv6Addr>().expect("valid v6"),
            6882,
            0x000a_bcde,
            3,
        ));
        let v6_zero_flow = SocketAddr::V6(SocketAddrV6::new(
            "2001:db8::1".parse::<Ipv6Addr>().expect("valid v6"),
            6882,
            0,
            3,
        ));
        let canon_flow = canonicalize_socket_addr(v6_with_flow);
        let canon_zero = canonicalize_socket_addr(v6_zero_flow);
        assert_eq!(canon_flow, canon_zero);
        assert_eq!(canon_flow.family(), IpFamily::V6);
        assert_eq!(canon_flow.as_v4(), None);

        let mut set = HashSet::new();
        set.insert(canon_flow);
        assert!(set.contains(&canon_zero));

        let v6 = canon_flow.as_v6().expect("expected V6 endpoint");
        assert_eq!(v6.flowinfo(), 0);
        assert_eq!(v6.scope_id(), 3);
    }

    #[test]
    fn canonicalize_ip_and_family_of_ip() {
        let v4: IpAddr = "198.51.100.5".parse().expect("valid");
        let mapped: IpAddr = "::ffff:198.51.100.5".parse().expect("valid");
        let v6: IpAddr = "2001:db8::5".parse().expect("valid");

        assert_eq!(canonicalize_ip(v4), v4);
        assert_eq!(canonicalize_ip(mapped), v4);
        assert_eq!(canonicalize_ip(v6), v6);

        assert_eq!(IpFamily::of_ip(v4), IpFamily::V4);
        assert_eq!(IpFamily::of_ip(mapped), IpFamily::V4);
        assert_eq!(IpFamily::of_ip(v6), IpFamily::V6);
    }

    #[test]
    fn is_routable_peer_boundaries() {
        let valid_v4 = canonicalize_socket_addr("198.51.100.1:6881".parse().expect("valid"));
        let lowest_valid_v4 = canonicalize_socket_addr("1.0.0.1:6881".parse().expect("valid"));
        let loopback_v4 = canonicalize_socket_addr("127.0.0.1:6881".parse().expect("valid"));
        let valid_v6 = canonicalize_socket_addr("[2001:db8::1]:6881".parse().expect("valid"));
        let loopback_v6 = canonicalize_socket_addr("[::1]:6881".parse().expect("valid"));
        assert!(valid_v4.is_routable_peer());
        assert!(lowest_valid_v4.is_routable_peer());
        assert!(loopback_v4.is_routable_peer());
        assert!(valid_v6.is_routable_peer());
        assert!(loopback_v6.is_routable_peer());

        let rejected = [
            // Port 0
            canonicalize_socket_addr("198.51.100.1:0".parse().expect("valid")),
            canonicalize_socket_addr("[2001:db8::1]:0".parse().expect("valid")),
            // IPv4 0.0.0.0/8 ("this network") and IPv6 unspecified
            canonicalize_socket_addr("0.0.0.0:6881".parse().expect("valid")),
            canonicalize_socket_addr("0.1.2.3:6881".parse().expect("valid")),
            canonicalize_socket_addr("0.255.255.255:6881".parse().expect("valid")),
            canonicalize_socket_addr("[::]:6881".parse().expect("valid")),
            canonicalize_socket_addr("[::ffff:0.0.0.0]:6881".parse().expect("valid")),
            canonicalize_socket_addr("[::ffff:0.1.2.3]:6881".parse().expect("valid")),
            // Multicast
            canonicalize_socket_addr("224.0.0.1:6881".parse().expect("valid")),
            canonicalize_socket_addr("239.255.255.250:6881".parse().expect("valid")),
            canonicalize_socket_addr("[ff02::1]:6881".parse().expect("valid")),
            // IPv4 broadcast
            canonicalize_socket_addr("255.255.255.255:6881".parse().expect("valid")),
            canonicalize_socket_addr("[::ffff:255.255.255.255]:6881".parse().expect("valid")),
        ];

        for addr in rejected {
            assert!(!addr.is_routable_peer(), "expected {addr} to be rejected");
        }
    }

    #[test]
    fn net_prefix_masks_v4_slash24_and_v6_slash48() {
        let a = NetPrefix::from_ip("198.51.100.1".parse().expect("valid"));
        let b = NetPrefix::from_ip("198.51.100.254".parse().expect("valid"));
        let c = NetPrefix::from_ip("198.51.101.1".parse().expect("valid"));
        let mapped = NetPrefix::from_ip("::ffff:198.51.100.77".parse().expect("valid"));

        assert_eq!(a, NetPrefix::V4([198, 51, 100]));
        assert_eq!(a, b);
        assert_eq!(a, mapped);
        assert_ne!(a, c);
        assert_eq!(a.family(), IpFamily::V4);

        let v6_a = NetPrefix::from_ip("2001:0db8:1234:5678::1".parse().expect("valid"));
        let v6_b = NetPrefix::from_ip("2001:0db8:1234:ffff::9".parse().expect("valid"));
        let v6_c = NetPrefix::from_ip("2001:0db8:1235::1".parse().expect("valid"));

        assert_eq!(v6_a, NetPrefix::V6([0x20, 0x01, 0x0d, 0xb8, 0x12, 0x34]));
        assert_eq!(v6_a, v6_b);
        assert_ne!(v6_a, v6_c);
        assert_eq!(v6_a.family(), IpFamily::V6);
    }
}
