//! Canonical IP and socket address normalization helpers.

use std::net::{IpAddr, SocketAddr, SocketAddrV4, SocketAddrV6};

/// Canonicalizes an [`IpAddr`] by unmapping IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`)
/// into [`IpAddr::V4`], while leaving native IPv4, IPv4-compatible IPv6 (`::a.b.c.d`),
/// and native IPv6 addresses unchanged.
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

/// Canonicalizes a [`SocketAddr`] by unmapping IPv4-mapped IPv6 (`::ffff:a.b.c.d`) to
/// [`SocketAddr::V4`] (preserving port) and zeroing `SocketAddrV6::flowinfo` (preserving
/// port and `scope_id`).
#[must_use]
pub const fn canonicalize_socket_addr(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V4(v4) => SocketAddr::V4(v4),
        SocketAddr::V6(v6) => match v6.ip().to_ipv4_mapped() {
            Some(v4) => SocketAddr::V4(SocketAddrV4::new(v4, v6.port())),
            None => SocketAddr::V6(SocketAddrV6::new(*v6.ip(), v6.port(), 0, v6.scope_id())),
        },
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr};

    use super::*;

    #[test]
    fn canonicalize_ip_unmaps_v4_mapped_and_preserves_native_and_v4_compatible() {
        let v4: IpAddr = "1.2.3.4".parse().expect("valid v4");
        let v4_mapped: IpAddr = "::ffff:1.2.3.4".parse().expect("valid v4-mapped");
        let v4_compat: IpAddr = "::1.2.3.4".parse().expect("valid v4-compatible");
        let native_v6: IpAddr = "2001:db8::1".parse().expect("valid native v6");
        let loopback_v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let loopback_v6 = IpAddr::V6(Ipv6Addr::LOCALHOST);

        assert_eq!(canonicalize_ip(v4), v4);
        assert_eq!(canonicalize_ip(v4_mapped), v4);
        assert_eq!(canonicalize_ip(v4_compat), v4_compat);
        assert!(canonicalize_ip(v4_compat).is_ipv6());
        assert_eq!(canonicalize_ip(native_v6), native_v6);
        assert_eq!(canonicalize_ip(loopback_v4), loopback_v4);
        assert_eq!(canonicalize_ip(loopback_v6), loopback_v6);
    }

    #[test]
    fn canonicalize_socket_addr_preserves_ports_zeroes_flowinfo_and_preserves_scope_id() {
        let v4_addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(1, 2, 3, 4), 51413));
        let v4_mapped = SocketAddr::V6(SocketAddrV6::new(
            Ipv4Addr::new(1, 2, 3, 4).to_ipv6_mapped(),
            51413,
            0x1234,
            7,
        ));
        assert_eq!(canonicalize_socket_addr(v4_addr), v4_addr);
        assert_eq!(canonicalize_socket_addr(v4_mapped), v4_addr);

        let v4_compat_ip: Ipv6Addr = "::1.2.3.4".parse().expect("v4-compatible");
        let v4_compat_addr = SocketAddr::V6(SocketAddrV6::new(v4_compat_ip, 6881, 0x99, 3));
        assert_eq!(
            canonicalize_socket_addr(v4_compat_addr),
            SocketAddr::V6(SocketAddrV6::new(v4_compat_ip, 6881, 0, 3))
        );

        let native_v6_ip: Ipv6Addr = "2001:db8::1".parse().expect("native v6");
        let native_with_flow = SocketAddr::V6(SocketAddrV6::new(native_v6_ip, 8080, 0xabcd, 5));
        assert_eq!(
            canonicalize_socket_addr(native_with_flow),
            SocketAddr::V6(SocketAddrV6::new(native_v6_ip, 8080, 0, 5))
        );

        let loopback_v4 = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6881));
        let loopback_v6 = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0x1, 0));
        assert_eq!(canonicalize_socket_addr(loopback_v4), loopback_v4);
        assert_eq!(
            canonicalize_socket_addr(loopback_v6),
            SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0))
        );
    }
}
