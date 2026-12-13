//! Async UDP transport seam and `socket2`-backed Tokio implementation.

use std::future::Future;
use std::io;
use std::net::{SocketAddr, SocketAddrV4, SocketAddrV6};

use socket2::{Domain, Protocol, SockAddr, SockRef, Socket, Type};
use tokio::net::UdpSocket;

use crate::addr::{CanonicalAddr, IpFamily, canonicalize_socket_addr};

/// Narrow async UDP datagram transport abstraction for DHT actors and deterministic fakes.
pub trait UdpTransport: Send + Sync + 'static {
    /// Returns the IP address family bound by this transport.
    fn family(&self) -> IpFamily;

    /// Returns the canonicalized local endpoint bound by this transport.
    fn local_addr(&self) -> CanonicalAddr;

    /// Sends `buf` as a UDP datagram to `target`.
    fn send_to(
        &self,
        buf: &[u8],
        target: SocketAddr,
    ) -> impl Future<Output = io::Result<usize>> + Send;

    /// Receives a UDP datagram into `buf`, returning `(bytes_read, peer_addr)`.
    ///
    /// Implementations **MUST** be cancel-safe when polled inside `tokio::select!`.
    fn recv_from(
        &self,
        buf: &mut [u8],
    ) -> impl Future<Output = io::Result<(usize, SocketAddr)>> + Send;
}

/// Real Tokio UDP transport backed by `socket2` with explicit `IPV6_V6ONLY = true` for IPv6.
#[derive(Debug)]
pub struct TokioUdpTransport {
    family: IpFamily,
    local_addr: CanonicalAddr,
    socket: UdpSocket,
}

impl TokioUdpTransport {
    /// Binds an IPv4 UDP socket on `addr`.
    ///
    /// Must be called from within an active Tokio runtime context.
    ///
    /// # Errors
    ///
    /// Returns any underlying socket creation, non-blocking configuration, or bind error.
    pub fn bind_v4(addr: SocketAddrV4) -> io::Result<Self> {
        let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        sock.set_nonblocking(true)?;
        sock.bind(&SockAddr::from(addr))?;
        let std_sock: std::net::UdpSocket = sock.into();
        let socket = UdpSocket::from_std(std_sock)?;
        let local_addr = canonicalize_socket_addr(socket.local_addr()?);
        Ok(Self {
            family: IpFamily::V4,
            local_addr,
            socket,
        })
    }

    /// Binds a strictly IPv6-only (`IPV6_V6ONLY = true`) UDP socket on `addr`.
    ///
    /// Rejects IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) fail-closed and sets
    /// `IPV6_V6ONLY = true` prior to `bind()` to prevent dual-stack port conflicts with IPv4.
    /// Must be called from within an active Tokio runtime context.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] for IPv4-mapped IPv6 addresses, or any
    /// underlying socket creation, option, or bind error.
    pub fn bind_v6(addr: SocketAddrV6) -> io::Result<Self> {
        if addr.ip().to_ipv4_mapped().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("IPv4-mapped IPv6 address {addr} cannot bind an IPv6-only transport"),
            ));
        }

        let sock = Socket::new(Domain::IPV6, Type::DGRAM, Some(Protocol::UDP))?;
        sock.set_only_v6(true)?;
        sock.set_nonblocking(true)?;
        sock.bind(&SockAddr::from(addr))?;
        let std_sock: std::net::UdpSocket = sock.into();
        let socket = UdpSocket::from_std(std_sock)?;
        let local_addr = canonicalize_socket_addr(socket.local_addr()?);
        Ok(Self {
            family: IpFamily::V6,
            local_addr,
            socket,
        })
    }

    /// Queries the kernel `IPV6_V6ONLY` socket option on this socket.
    ///
    /// # Errors
    ///
    /// Returns an `io::Error` if the underlying `getsockopt` call fails (e.g. on an IPv4 socket).
    pub fn only_v6(&self) -> io::Result<bool> {
        SockRef::from(&self.socket).only_v6()
    }
}

impl UdpTransport for TokioUdpTransport {
    fn family(&self) -> IpFamily {
        self.family
    }

    fn local_addr(&self) -> CanonicalAddr {
        self.local_addr
    }

    async fn send_to(&self, buf: &[u8], target: SocketAddr) -> io::Result<usize> {
        self.socket.send_to(buf, target).await
    }

    async fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        self.socket.recv_from(buf).await
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr};

    use super::*;

    #[tokio::test]
    async fn ipv6_only_allows_same_port_bind_and_loopback_round_trip() {
        let v4_a = TokioUdpTransport::bind_v4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))
            .expect("bind IPv4 loopback");
        let port = v4_a.local_addr().port();
        assert_eq!(v4_a.family(), IpFamily::V4);

        // Bind IPv6 loopback on the exact same port as IPv4.
        let v6_a = TokioUdpTransport::bind_v6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, port, 0, 0))
            .expect("bind IPv6 loopback on same port");
        assert_eq!(v6_a.family(), IpFamily::V6);
        assert_eq!(v6_a.local_addr().port(), port);
        assert!(v6_a.only_v6().expect("only_v6 option readable"));

        // Also verify wildcard 0.0.0.0:P + [::]:P simultaneous bind (which fails with EADDRINUSE
        // on Linux unless IPV6_V6ONLY = true).
        let v4_any = TokioUdpTransport::bind_v4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
            .expect("bind 0.0.0.0:0");
        let any_port = v4_any.local_addr().port();
        let v6_any =
            TokioUdpTransport::bind_v6(SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, any_port, 0, 0))
                .expect("bind [::]:same_port with IPV6_V6ONLY=true");
        assert!(v6_any.only_v6().expect("only_v6 option readable"));
        drop(v4_any);
        drop(v6_any);

        // IPv4 UDP send/recv round-trip.
        let v4_b = TokioUdpTransport::bind_v4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))
            .expect("bind second IPv4 loopback");
        let payload_v4 = b"ping-v4";
        let sent_v4 = v4_a
            .send_to(payload_v4, v4_b.local_addr().to_socket_addr())
            .await
            .expect("send_to IPv4");
        assert_eq!(sent_v4, payload_v4.len());
        let mut buf = [0u8; 64];
        let (len, from) = v4_b.recv_from(&mut buf).await.expect("recv_from IPv4");
        assert_eq!(&buf[..len], payload_v4);
        assert_eq!(canonicalize_socket_addr(from), v4_a.local_addr());

        // IPv6 UDP send/recv round-trip.
        let v6_b = TokioUdpTransport::bind_v6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0))
            .expect("bind second IPv6 loopback");
        let payload_v6 = b"ping-v6";
        let sent_v6 = v6_a
            .send_to(payload_v6, v6_b.local_addr().to_socket_addr())
            .await
            .expect("send_to IPv6");
        assert_eq!(sent_v6, payload_v6.len());
        let (len6, from6) = v6_b.recv_from(&mut buf).await.expect("recv_from IPv6");
        assert_eq!(&buf[..len6], payload_v6);
        assert_eq!(canonicalize_socket_addr(from6), v6_a.local_addr());
    }

    #[tokio::test]
    async fn bind_v6_rejects_v4_mapped_address() {
        let mapped = SocketAddrV6::new(Ipv4Addr::LOCALHOST.to_ipv6_mapped(), 0, 0, 0);
        let err = TokioUdpTransport::bind_v6(mapped).expect_err("v4-mapped v6 must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }
}
