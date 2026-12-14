//! Dual-transport (`TCP` and `uTP`) dialing seam with address validation and RAII cleanup.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use bt_config::IpFamilies;
use librqbit_dualstack_sockets::{BindOpts, UdpSocket as DualstackUdpSocket};
use librqbit_utp::{SocketOpts, UtpSocketUdp, UtpStream};
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpSocket, TcpStream};
use tokio_util::sync::CancellationToken;

use crate::error::TransportError;

/// Default upper bound on concurrent live virtual uTP sockets per [`UtpPeerTransport`].
pub const DEFAULT_UTP_MAX_LIVE_VSOCKS: usize = 2048;

/// Maximum concurrent in-flight uTP connect handshakes permitted per canonical `SocketAddr`.
///
/// Mirrors `librqbit-utp`'s internal `MAX_CONNECTING_PER_ADDR = 4` so excess concurrent dials
/// fail fast before entering `librqbit-utp`.
pub const MAX_UTP_CONNECTING_PER_ADDR: usize = 4;

const DEFAULT_UTP_MAX_LIVE_VSOCKS_NZ: NonZeroUsize =
    NonZeroUsize::new(DEFAULT_UTP_MAX_LIVE_VSOCKS).expect("2048 is non-zero");
const UTP_SO_RCVBUF_BYTES: usize = 2 * 1024 * 1024;

/// Underlying peer wire transport protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransportKind {
    /// TCP peer wire transport.
    Tcp,
    /// uTP (BEP 29 over UDP) peer wire transport.
    Utp,
}

/// Narrow async peer dialing seam decoupling [`crate::MetadataFetcher`] from OS sockets.
pub trait PeerTransport: Send + Sync + 'static {
    /// Connected stream type produced by [`Self::connect`].
    type Stream: AsyncRead + AsyncWrite + Unpin + Send + 'static;

    /// Returns the transport kind (`Tcp` or `Utp`).
    fn kind(&self) -> TransportKind;

    /// Connects to `addr` within `timeout`, validating address dialability and enabled families.
    fn connect(
        &self,
        addr: SocketAddr,
        timeout: Duration,
    ) -> impl Future<Output = Result<Self::Stream, TransportError>> + Send;
}

/// Uninhabited stream type associated with [`NoTransport`].
pub enum NoStream {}

impl AsyncRead for NoStream {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match *self {}
    }
}

impl AsyncWrite for NoStream {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match *self {}
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match *self {}
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match *self {}
    }
}

/// Uninhabited zero-sized transport for single-transport configurations.
pub enum NoTransport {}

impl PeerTransport for NoTransport {
    type Stream = NoStream;

    fn kind(&self) -> TransportKind {
        match *self {}
    }

    async fn connect(
        &self,
        _addr: SocketAddr,
        _timeout: Duration,
    ) -> Result<Self::Stream, TransportError> {
        match *self {}
    }
}

/// Enabled IP address families (making "neither enabled" unrepresentable).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EnabledFamilies {
    /// IPv4 only.
    V4Only,
    /// IPv6 only.
    V6Only,
    /// Both IPv4 and IPv6 enabled.
    DualStack,
}

impl EnabledFamilies {
    /// Converts a validated [`bt_config::IpFamilies`] into [`EnabledFamilies`].
    #[must_use]
    pub const fn from_ip_families(families: &IpFamilies) -> Self {
        match families {
            IpFamilies::V4Only(_) => Self::V4Only,
            IpFamilies::V6Only(_) => Self::V6Only,
            IpFamilies::DualStack { .. } => Self::DualStack,
        }
    }

    /// Returns `true` if IPv4 addresses are permitted.
    #[must_use]
    pub const fn allows_v4(self) -> bool {
        matches!(self, Self::V4Only | Self::DualStack)
    }

    /// Returns `true` if IPv6 addresses are permitted.
    #[must_use]
    pub const fn allows_v6(self) -> bool {
        matches!(self, Self::V6Only | Self::DualStack)
    }

    /// Returns `true` if the canonicalized address's IP family is enabled.
    #[must_use]
    pub const fn allows(self, canonical_addr: SocketAddr) -> bool {
        match canonical_addr {
            SocketAddr::V4(_) => self.allows_v4(),
            SocketAddr::V6(_) => self.allows_v6(),
        }
    }
}

impl From<&IpFamilies> for EnabledFamilies {
    fn from(families: &IpFamilies) -> Self {
        Self::from_ip_families(families)
    }
}

/// Canonicalizes `addr` (unmapping IPv4-mapped IPv6 `::ffff:a.b.c.d` to `SocketAddr::V4` and
/// zeroing IPv6 `flowinfo`) and rejects non-dialable endpoints.
///
/// Rejects port `0`, unspecified (`0.0.0.0`, `::`), `0.0.0.0/8` ("this network"), multicast,
/// and IPv4 broadcast (`255.255.255.255`).
///
/// # Errors
///
/// Returns [`TransportError::InvalidPeerAddr`] if `addr` is not dialable.
pub const fn canonicalize_and_validate_peer_addr(
    addr: SocketAddr,
) -> Result<SocketAddr, TransportError> {
    let canonical = match addr {
        SocketAddr::V4(v4) => SocketAddr::V4(v4),
        SocketAddr::V6(v6) => match v6.ip().to_ipv4_mapped() {
            Some(v4) => SocketAddr::V4(SocketAddrV4::new(v4, v6.port())),
            None => SocketAddr::V6(SocketAddrV6::new(*v6.ip(), v6.port(), 0, v6.scope_id())),
        },
    };

    if canonical.port() == 0 {
        return Err(TransportError::InvalidPeerAddr(canonical));
    }

    let valid = match canonical {
        SocketAddr::V4(v4) => {
            let ip = v4.ip();
            !ip.is_unspecified() && ip.octets()[0] != 0 && !ip.is_multicast() && !ip.is_broadcast()
        }
        SocketAddr::V6(v6) => {
            let ip = v6.ip();
            !ip.is_unspecified() && !ip.is_multicast()
        }
    };

    if !valid {
        return Err(TransportError::InvalidPeerAddr(canonical));
    }

    Ok(canonical)
}

fn validate_for_families(
    addr: SocketAddr,
    families: EnabledFamilies,
) -> Result<SocketAddr, TransportError> {
    let canonical = canonicalize_and_validate_peer_addr(addr)?;
    if !families.allows(canonical) {
        return Err(TransportError::AddressFamilyDisabled(canonical));
    }
    Ok(canonical)
}

/// Outbound TCP peer transport configured for `SO_LINGER = 0`, `TCP_NODELAY = true`, and
/// `SO_KEEPALIVE = false`.
#[derive(Debug, Clone, Copy)]
pub struct TcpPeerTransport {
    families: EnabledFamilies,
}

impl TcpPeerTransport {
    /// Creates a new [`TcpPeerTransport`] permitting the given [`EnabledFamilies`].
    #[must_use]
    pub const fn new(families: EnabledFamilies) -> Self {
        Self { families }
    }

    /// Returns the enabled IP address families.
    #[must_use]
    pub const fn families(&self) -> EnabledFamilies {
        self.families
    }
}

impl PeerTransport for TcpPeerTransport {
    type Stream = TcpStream;

    fn kind(&self) -> TransportKind {
        TransportKind::Tcp
    }

    async fn connect(
        &self,
        addr: SocketAddr,
        timeout: Duration,
    ) -> Result<Self::Stream, TransportError> {
        let canonical = validate_for_families(addr, self.families)?;
        let socket = match canonical {
            SocketAddr::V4(_) => TcpSocket::new_v4(),
            SocketAddr::V6(_) => TcpSocket::new_v6(),
        }
        .map_err(TransportError::Connect)?;

        socket
            .set_keepalive(false)
            .map_err(TransportError::Connect)?;

        let stream = tokio::time::timeout(timeout, socket.connect(canonical))
            .await
            .map_err(|_| TransportError::Timeout)?
            .map_err(TransportError::Connect)?;

        stream.set_zero_linger().map_err(TransportError::Connect)?;
        stream.set_nodelay(true).map_err(TransportError::Connect)?;

        Ok(stream)
    }
}

enum UtpSockets {
    V4Only(Arc<UtpSocketUdp>),
    V6Only(Arc<UtpSocketUdp>),
    DualStack {
        v4: Arc<UtpSocketUdp>,
        v6: Arc<UtpSocketUdp>,
    },
}

impl UtpSockets {
    const fn families(&self) -> EnabledFamilies {
        match self {
            Self::V4Only(_) => EnabledFamilies::V4Only,
            Self::V6Only(_) => EnabledFamilies::V6Only,
            Self::DualStack { .. } => EnabledFamilies::DualStack,
        }
    }

    fn v4(&self) -> Option<&Arc<UtpSocketUdp>> {
        match self {
            Self::V4Only(s) | Self::DualStack { v4: s, .. } => Some(s),
            Self::V6Only(_) => None,
        }
    }

    fn v6(&self) -> Option<&Arc<UtpSocketUdp>> {
        match self {
            Self::V6Only(s) | Self::DualStack { v6: s, .. } => Some(s),
            Self::V4Only(_) => None,
        }
    }
}

/// Outbound uTP (BEP 29) peer transport backed by `librqbit-utp` over dedicated IPv4/IPv6
/// (`IPV6_V6ONLY = true`) UDP sockets with deterministic RAII cancellation on [`Drop`].
pub struct UtpPeerTransport {
    sockets: UtpSockets,
    shutdown_token: CancellationToken,
    connecting_per_addr: Arc<Mutex<HashMap<SocketAddr, usize>>>,
}

struct UtpConnectSlotGuard {
    map: Arc<Mutex<HashMap<SocketAddr, usize>>>,
    addr: SocketAddr,
}

impl UtpConnectSlotGuard {
    fn try_acquire(
        map: &Arc<Mutex<HashMap<SocketAddr, usize>>>,
        addr: SocketAddr,
        limit: usize,
    ) -> Option<Self> {
        let mut guard = map.lock().unwrap_or_else(PoisonError::into_inner);
        let count = guard.entry(addr).or_insert(0);
        if *count >= limit {
            return None;
        }
        *count += 1;
        Some(Self {
            map: Arc::clone(map),
            addr,
        })
    }
}

impl Drop for UtpConnectSlotGuard {
    fn drop(&mut self) {
        let mut guard = self.map.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(count) = guard.get_mut(&self.addr) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                guard.remove(&self.addr);
            }
        }
    }
}

impl std::fmt::Debug for UtpPeerTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UtpPeerTransport")
            .field("families", &self.sockets.families())
            .field("local_v4", &self.local_v4_addr())
            .field("local_v6", &self.local_v6_addr())
            .finish_non_exhaustive()
    }
}

impl UtpPeerTransport {
    /// Binds dedicated outbound uTP UDP sockets for `families` on ephemeral ports (`0.0.0.0:0`
    /// and/or `[::]:0` with `IPV6_V6ONLY = true`) using [`DEFAULT_UTP_MAX_LIVE_VSOCKS`].
    ///
    /// Must be called from within an active Tokio runtime context because `librqbit-utp` spawns
    /// a background UDP dispatcher task per socket, cancelled automatically when this transport
    /// is dropped (or if binding the second dual-stack socket fails).
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::Bind`] if binding any enabled UDP socket fails, or
    /// [`TransportError::Utp`] if initializing the uTP socket dispatcher fails.
    pub fn bind(families: EnabledFamilies) -> Result<Self, TransportError> {
        Self::bind_with_max_vsocks(families, DEFAULT_UTP_MAX_LIVE_VSOCKS_NZ)
    }

    /// Binds dedicated outbound uTP UDP sockets for `families` with an explicit
    /// `max_live_vsocks` limit per underlying uTP socket.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::Bind`] if binding any enabled UDP socket fails, or
    /// [`TransportError::Utp`] if initializing the uTP socket dispatcher fails.
    pub fn bind_with_max_vsocks(
        families: EnabledFamilies,
        max_live_vsocks: NonZeroUsize,
    ) -> Result<Self, TransportError> {
        let shutdown_token = CancellationToken::new();
        let cancel_on_err = shutdown_token.clone().drop_guard();

        let sockets = match families {
            EnabledFamilies::V4Only => {
                let (v4, _) = bind_utp_socket(
                    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
                    &shutdown_token,
                    max_live_vsocks,
                )?;
                UtpSockets::V4Only(v4)
            }
            EnabledFamilies::V6Only => {
                let (v6, _) = bind_utp_socket(
                    SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, 0, 0, 0)),
                    &shutdown_token,
                    max_live_vsocks,
                )?;
                UtpSockets::V6Only(v6)
            }
            EnabledFamilies::DualStack => {
                let (v4, _) = bind_utp_socket(
                    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
                    &shutdown_token,
                    max_live_vsocks,
                )?;
                let (v6, _) = bind_utp_socket(
                    SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, 0, 0, 0)),
                    &shutdown_token,
                    max_live_vsocks,
                )?;
                UtpSockets::DualStack { v4, v6 }
            }
        };

        cancel_on_err.disarm();
        Ok(Self {
            sockets,
            shutdown_token,
            connecting_per_addr: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Returns the enabled IP address families.
    #[must_use]
    pub const fn families(&self) -> EnabledFamilies {
        self.sockets.families()
    }

    /// Returns the bound local IPv4 UDP address, if IPv4 is enabled.
    #[must_use]
    pub fn local_v4_addr(&self) -> Option<SocketAddr> {
        self.sockets.v4().map(|s| s.bind_addr())
    }

    /// Returns the bound local IPv6 UDP address, if IPv6 is enabled.
    #[must_use]
    pub fn local_v6_addr(&self) -> Option<SocketAddr> {
        self.sockets.v6().map(|s| s.bind_addr())
    }
}

impl Drop for UtpPeerTransport {
    fn drop(&mut self) {
        self.shutdown_token.cancel();
    }
}

impl PeerTransport for UtpPeerTransport {
    type Stream = UtpStream;

    fn kind(&self) -> TransportKind {
        TransportKind::Utp
    }

    async fn connect(
        &self,
        addr: SocketAddr,
        timeout: Duration,
    ) -> Result<Self::Stream, TransportError> {
        let canonical = validate_for_families(addr, self.sockets.families())?;
        let socket = match canonical {
            SocketAddr::V4(_) => self.sockets.v4(),
            SocketAddr::V6(_) => self.sockets.v6(),
        }
        .ok_or(TransportError::AddressFamilyDisabled(canonical))?;

        let _connect_slot = UtpConnectSlotGuard::try_acquire(
            &self.connecting_per_addr,
            canonical,
            MAX_UTP_CONNECTING_PER_ADDR,
        )
        .ok_or_else(|| {
            TransportError::Utp("per-address concurrent uTP connect limit reached".to_owned())
        })?;

        let stream = tokio::time::timeout(timeout, socket.connect(canonical))
            .await
            .map_err(|_| TransportError::Timeout)?
            .map_err(|err| TransportError::Utp(err.to_string()))?;

        Ok(stream)
    }
}

fn bind_utp_socket(
    bind_addr: SocketAddr,
    shutdown_token: &CancellationToken,
    max_live_vsocks: NonZeroUsize,
) -> Result<(Arc<UtpSocketUdp>, Option<bool>), TransportError> {
    // Request dualstack = false so `[::]:0` sets `IPV6_V6ONLY = true` prior to `bind()`.
    let udp_sock = DualstackUdpSocket::bind_udp(
        bind_addr,
        BindOpts {
            request_dualstack: false,
            reuseport: false,
            device: None,
        },
    )
    .map_err(map_dualstack_bind_err)?;

    let only_v6 = if bind_addr.is_ipv6() {
        let v6_only = SockRef::from(udp_sock.socket())
            .only_v6()
            .map_err(TransportError::Bind)?;
        if !v6_only {
            return Err(TransportError::Bind(io::Error::other(
                "IPv6 uTP socket failed to enforce IPV6_V6ONLY = true",
            )));
        }
        Some(v6_only)
    } else {
        None
    };

    if let Err(err) = SockRef::from(udp_sock.socket()).set_recv_buffer_size(UTP_SO_RCVBUF_BYTES) {
        tracing::debug!(
            ?bind_addr,
            requested = UTP_SO_RCVBUF_BYTES,
            "could not increase uTP UDP SO_RCVBUF: {err}"
        );
    }

    // Never call `accept()` on outbound crawler sockets: librqbit-utp bounds cached SYNs to 32
    // (`ACCEPT_QUEUE_MAX_SYNS`) and replies with `ST_RESET` beyond that, while `max_live_vsocks`
    // caps total active virtual streams.
    let opts = SocketOpts {
        cancellation_token: shutdown_token.clone(),
        dont_wait_for_lastack: true,
        max_live_vsocks: Some(max_live_vsocks),
        ..SocketOpts::default()
    };

    // `DefaultUtpEnvironment` is private in `librqbit-utp`, so `Default::default()` is required.
    #[allow(clippy::default_trait_access)]
    let utp = UtpSocketUdp::new_with_opts(udp_sock, Default::default(), opts)
        .map_err(|err| TransportError::Utp(err.to_string()))?;
    Ok((utp, only_v6))
}

fn map_dualstack_bind_err(err: librqbit_dualstack_sockets::Error) -> TransportError {
    match err {
        librqbit_dualstack_sockets::Error::Bind(io)
        | librqbit_dualstack_sockets::Error::SocketNew(io)
        | librqbit_dualstack_sockets::Error::OnlyV6 { source: io, .. }
        | librqbit_dualstack_sockets::Error::ReuseAddress(io)
        | librqbit_dualstack_sockets::Error::LocalAddr(io)
        | librqbit_dualstack_sockets::Error::SetNonblocking(io)
        | librqbit_dualstack_sockets::Error::TokioFromStd(io) => TransportError::Bind(io),
        other => TransportError::Bind(io::Error::other(other)),
    }
}

#[cfg(test)]
mod tests {
    use bt_config::{Ipv4DhtEndpoint, Ipv6DhtEndpoint};
    use librqbit_utp::raw::{Type as UtpType, UtpHeader};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, UdpSocket};

    use crate::FetchError;

    use super::*;

    #[test]
    fn enabled_families_and_addr_validation_boundaries() {
        let v4_ep = Ipv4DhtEndpoint::from_addr(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6881))
            .expect("valid v4");
        let v6_ep = Ipv6DhtEndpoint::from_addr(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0))
            .expect("valid v6");

        assert_eq!(
            EnabledFamilies::from(&IpFamilies::V4Only(v4_ep)),
            EnabledFamilies::V4Only
        );
        assert_eq!(
            EnabledFamilies::from(&IpFamilies::V6Only(v6_ep)),
            EnabledFamilies::V6Only
        );
        assert_eq!(
            EnabledFamilies::from(&IpFamilies::DualStack {
                v4: v4_ep,
                v6: v6_ep
            }),
            EnabledFamilies::DualStack
        );

        // Unmaps IPv4-mapped IPv6 and zeroes IPv6 flowinfo.
        let mapped: SocketAddr = "[::ffff:127.0.0.1]:6881".parse().expect("valid");
        assert_eq!(
            canonicalize_and_validate_peer_addr(mapped).expect("valid"),
            "127.0.0.1:6881".parse::<SocketAddr>().expect("valid")
        );
        let v6_flow = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0x1234, 0));
        assert_eq!(
            canonicalize_and_validate_peer_addr(v6_flow).expect("valid"),
            "[::1]:6881".parse::<SocketAddr>().expect("valid")
        );

        // Rejects non-dialable endpoints.
        for bad in [
            "127.0.0.1:0",
            "[::1]:0",
            "0.0.0.0:6881",
            "0.1.2.3:6881",
            "[::ffff:0.1.2.3]:6881",
            "[::]:6881",
            "224.0.0.1:6881",
            "[ff02::1]:6881",
            "255.255.255.255:6881",
        ] {
            let addr: SocketAddr = bad.parse().expect("parseable");
            assert!(
                matches!(
                    canonicalize_and_validate_peer_addr(addr),
                    Err(TransportError::InvalidPeerAddr(_))
                ),
                "expected InvalidPeerAddr for {bad}"
            );
        }
    }

    #[tokio::test]
    async fn tcp_loopback_v4_v6_socket_options_and_family_checks() {
        // 1) IPv4 loopback + socket option assertions (SO_LINGER == 0, TCP_NODELAY, !SO_KEEPALIVE)
        let listener_v4 = TcpListener::bind("127.0.0.1:0").await.expect("bind v4");
        let addr_v4 = listener_v4.local_addr().expect("addr");
        let server_v4 = tokio::spawn(async move {
            let (mut s, _) = listener_v4.accept().await.expect("accept");
            let mut buf = [0u8; 4];
            s.read_exact(&mut buf).await.expect("read");
            assert_eq!(&buf, b"ping");
            s.write_all(b"pong").await.expect("write");
        });

        let tcp_dual = TcpPeerTransport::new(EnabledFamilies::DualStack);
        assert_eq!(tcp_dual.kind(), TransportKind::Tcp);
        assert_eq!(tcp_dual.families(), EnabledFamilies::DualStack);

        let mut stream_v4 = tcp_dual
            .connect(addr_v4, Duration::from_secs(2))
            .await
            .expect("tcp v4 connect");
        let sock_ref = SockRef::from(&stream_v4);
        assert_eq!(sock_ref.linger().expect("linger"), Some(Duration::ZERO));
        assert!(sock_ref.tcp_nodelay().expect("nodelay"));
        assert!(!sock_ref.keepalive().expect("keepalive"));

        stream_v4.write_all(b"ping").await.expect("write");
        let mut reply = [0u8; 4];
        stream_v4.read_exact(&mut reply).await.expect("read");
        assert_eq!(&reply, b"pong");
        server_v4.await.expect("server v4");

        // 2) IPv4-mapped IPv6 unmaps and succeeds on V4Only, but fails with AddressFamilyDisabled on V6Only.
        let mapped_v4 = SocketAddr::V6(SocketAddrV6::new(
            Ipv4Addr::LOCALHOST.to_ipv6_mapped(),
            addr_v4.port(),
            0,
            0,
        ));
        let tcp_v6_only = TcpPeerTransport::new(EnabledFamilies::V6Only);
        assert!(matches!(
            tcp_v6_only
                .connect(mapped_v4, Duration::from_secs(1))
                .await
                .unwrap_err(),
            TransportError::AddressFamilyDisabled(canon) if canon == addr_v4
        ));

        let listener_v4_mapped = TcpListener::bind("127.0.0.1:0").await.expect("bind v4");
        let addr_v4_mapped = listener_v4_mapped.local_addr().expect("addr");
        let server_mapped = tokio::spawn(async move {
            let (mut s, _) = listener_v4_mapped.accept().await.expect("accept");
            s.write_all(b"ok").await.expect("write");
        });
        let tcp_v4_only = TcpPeerTransport::new(EnabledFamilies::V4Only);
        let mut s_mapped = tcp_v4_only
            .connect(
                SocketAddr::V6(SocketAddrV6::new(
                    Ipv4Addr::LOCALHOST.to_ipv6_mapped(),
                    addr_v4_mapped.port(),
                    0,
                    0,
                )),
                Duration::from_secs(2),
            )
            .await
            .expect("mapped v4 succeeds on V4Only");
        let mut buf2 = [0u8; 2];
        s_mapped.read_exact(&mut buf2).await.expect("read");
        assert_eq!(&buf2, b"ok");
        server_mapped.await.expect("server mapped");

        // 3) IPv6 loopback exchange + socket options
        let listener_v6 = TcpListener::bind("[::1]:0").await.expect("bind v6");
        let addr_v6 = listener_v6.local_addr().expect("addr");
        let server_v6 = tokio::spawn(async move {
            let (mut s, _) = listener_v6.accept().await.expect("accept");
            s.write_all(b"v6ok").await.expect("write");
        });
        let mut stream_v6 = tcp_v6_only
            .connect(addr_v6, Duration::from_secs(2))
            .await
            .expect("tcp v6 connect");
        let sock_ref_v6 = SockRef::from(&stream_v6);
        assert_eq!(sock_ref_v6.linger().expect("linger"), Some(Duration::ZERO));
        assert!(sock_ref_v6.tcp_nodelay().expect("nodelay"));
        assert!(!sock_ref_v6.keepalive().expect("keepalive"));
        let mut buf4 = [0u8; 4];
        stream_v6.read_exact(&mut buf4).await.expect("read");
        assert_eq!(&buf4, b"v6ok");
        server_v6.await.expect("server v6");

        // 4) Immediate ECONNREFUSED on closed loopback port
        let closed_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let closed_addr = closed_listener.local_addr().expect("addr");
        drop(closed_listener);
        let err = tcp_dual
            .connect(closed_addr, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(matches!(err, TransportError::Connect(_)));
        assert!(FetchError::from(err).allows_utp_fallback());
    }

    #[tokio::test]
    async fn utp_rejects_disabled_address_family_and_unmaps_v4_mapped() {
        let utp_v4_only = UtpPeerTransport::bind(EnabledFamilies::V4Only).expect("bind v4 only");
        let Err(err_v6) = utp_v4_only
            .connect("[::1]:6881".parse().expect("v6"), Duration::from_secs(1))
            .await
        else {
            panic!("V4Only uTP must reject [::1]:6881");
        };
        assert!(matches!(err_v6, TransportError::AddressFamilyDisabled(_)));

        let utp_v6_only = UtpPeerTransport::bind(EnabledFamilies::V6Only).expect("bind v6 only");
        let Err(err_mapped) = utp_v6_only
            .connect(
                "[::ffff:127.0.0.1]:6881".parse().expect("v4-mapped"),
                Duration::from_secs(1),
            )
            .await
        else {
            panic!("V6Only uTP must reject [::ffff:127.0.0.1]:6881 after unmapping");
        };
        assert!(matches!(
            err_mapped,
            TransportError::AddressFamilyDisabled(canon)
                if canon == "127.0.0.1:6881".parse::<SocketAddr>().expect("v4")
        ));
    }

    #[tokio::test]
    async fn utp_loopback_v4_v6_ipv6_only_and_drop_teardown() {
        // Bind uTP server sockets on IPv4 and IPv6 loopback.
        let srv_token = CancellationToken::new();
        let _srv_guard = srv_token.clone().drop_guard();
        let (srv_v4, _) = bind_utp_socket(
            "127.0.0.1:0".parse().expect("v4"),
            &srv_token,
            DEFAULT_UTP_MAX_LIVE_VSOCKS_NZ,
        )
        .expect("srv v4");
        let (srv_v6, srv_only_v6) = bind_utp_socket(
            "[::1]:0".parse().expect("v6"),
            &srv_token,
            DEFAULT_UTP_MAX_LIVE_VSOCKS_NZ,
        )
        .expect("srv v6");
        assert_eq!(srv_only_v6, Some(true));

        let srv_v4_addr = srv_v4.bind_addr();
        let srv_v6_addr = srv_v6.bind_addr();

        let srv_v4_task = tokio::spawn(async move {
            let mut s = srv_v4.accept().await.expect("accept v4");
            let mut buf = [0u8; 4];
            s.read_exact(&mut buf).await.expect("read");
            assert_eq!(&buf, b"utp4");
            s.write_all(b"ack4").await.expect("write");
            s.shutdown().await.expect("shutdown");
        });
        let srv_v6_task = tokio::spawn(async move {
            let mut s = srv_v6.accept().await.expect("accept v6");
            let mut buf = [0u8; 4];
            s.read_exact(&mut buf).await.expect("read");
            assert_eq!(&buf, b"utp6");
            s.write_all(b"ack6").await.expect("write");
            s.shutdown().await.expect("shutdown");
        });

        let client = UtpPeerTransport::bind(EnabledFamilies::DualStack).expect("bind dual");
        assert_eq!(client.kind(), TransportKind::Utp);
        assert_eq!(client.families(), EnabledFamilies::DualStack);
        assert!(client.local_v4_addr().is_some());
        assert!(client.local_v6_addr().is_some());

        // Verify IPV6_V6ONLY = true at OS bind level: can bind `0.0.0.0:P` and `[::]:P` simultaneously.
        let tok_port = CancellationToken::new();
        let _tok_port_guard = tok_port.clone().drop_guard();
        let (any_v4, _) = bind_utp_socket(
            "0.0.0.0:0".parse().expect("v4"),
            &tok_port,
            DEFAULT_UTP_MAX_LIVE_VSOCKS_NZ,
        )
        .expect("bind 0.0.0.0:0");
        let same_port = any_v4.bind_addr().port();
        let (_, any_only_v6) = bind_utp_socket(
            SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, same_port, 0, 0)),
            &tok_port,
            DEFAULT_UTP_MAX_LIVE_VSOCKS_NZ,
        )
        .expect("bind [::]:same_port must succeed with IPV6_V6ONLY = true");
        assert_eq!(any_only_v6, Some(true));

        // IPv4 uTP round-trip
        let mut s4 = client
            .connect(srv_v4_addr, Duration::from_secs(2))
            .await
            .expect("connect v4");
        s4.write_all(b"utp4").await.expect("write");
        let mut r4 = [0u8; 4];
        s4.read_exact(&mut r4).await.expect("read");
        assert_eq!(&r4, b"ack4");
        srv_v4_task.await.expect("srv v4 done");

        // IPv6 uTP round-trip
        let mut s6 = client
            .connect(srv_v6_addr, Duration::from_secs(2))
            .await
            .expect("connect v6");
        s6.write_all(b"utp6").await.expect("write");
        let mut r6 = [0u8; 4];
        s6.read_exact(&mut r6).await.expect("read");
        assert_eq!(&r6, b"ack6");
        srv_v6_task.await.expect("srv v6 done");

        // Drop cancels shutdown_token and tears down dispatcher deterministically.
        let v4_socket_handle = Arc::clone(client.sockets.v4().expect("v4"));
        let shutdown_clone = client.shutdown_token.clone();
        drop(client);
        assert!(shutdown_clone.is_cancelled());
        // Calling connect on the cancelled socket returns Err immediately rather than hanging.
        let res = tokio::time::timeout(
            Duration::from_millis(200),
            v4_socket_handle.connect(srv_v4_addr),
        )
        .await
        .expect("cancelled dispatcher must fail promptly without waiting for timeout");
        assert!(res.is_err());
    }

    #[tokio::test]
    async fn utp_inbound_st_syn_flood_resilience_and_200_timeout_churn() {
        let client = Arc::new(
            UtpPeerTransport::bind_with_max_vsocks(
                EnabledFamilies::V4Only,
                NonZeroUsize::new(128).expect("non-zero"),
            )
            .expect("bind v4"),
        );

        // 1) Bind a raw UDP socket on localhost to send unsolicited ST_SYN flood.
        let flooder = UdpSocket::bind("127.0.0.1:0").await.expect("bind flooder");
        let client_udp_addr = SocketAddr::new(
            std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
            client.local_v4_addr().expect("v4 addr").port(),
        );

        let mut syn_pkt = [0u8; 20];
        for i in 0..100u16 {
            let hdr = UtpHeader {
                htype: UtpType::ST_SYN,
                connection_id: (1000 + i).into(),
                seq_nr: 1.into(),
                ..Default::default()
            };
            let len = hdr.serialize(&mut syn_pkt).expect("serialize SYN");
            flooder
                .send_to(&syn_pkt[..len], client_udp_addr)
                .await
                .expect("send unsolicited SYN");
        }

        // Expect at least one ST_RESET back once ACCEPT_QUEUE_MAX_SYNS (32) is exceeded.
        let mut recv_buf = [0u8; 64];
        let got_reset = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let (n, _) = flooder.recv_from(&mut recv_buf).await.expect("recv");
                if let Some((hdr, _)) = UtpHeader::deserialize(&recv_buf[..n])
                    && hdr.get_type() == UtpType::ST_RESET
                {
                    return true;
                }
            }
        })
        .await
        .unwrap_or(false);
        assert!(got_reset, "expected ST_RESET after exceeding SYN cache");

        // 2) Genuinely concurrent 200-connection timeout churn (100 concurrent via JoinSet x 2 rounds).
        let mut blackholes = Vec::with_capacity(100);
        for _ in 0..100 {
            blackholes.push(
                UdpSocket::bind("127.0.0.1:0")
                    .await
                    .expect("bind blackhole"),
            );
        }
        let blackhole_addrs: Vec<SocketAddr> = blackholes
            .iter()
            .map(|s| s.local_addr().expect("blackhole addr"))
            .collect();

        for _round in 0..2 {
            let mut set = tokio::task::JoinSet::new();
            for &addr in &blackhole_addrs {
                let transport = Arc::clone(&client);
                set.spawn(async move { transport.connect(addr, Duration::from_millis(50)).await });
            }
            let mut timed_out = 0usize;
            while let Some(joined) = set.join_next().await {
                let Err(err) = joined.expect("task should not panic") else {
                    panic!("expected timeout error on blackhole uTP connect");
                };
                assert!(matches!(err, TransportError::Timeout));
                timed_out += 1;
            }
            assert_eq!(timed_out, 100);
        }
        drop(blackholes);

        // 3) Subsequent valid uTP loopback connection still succeeds cleanly!
        let srv_token = CancellationToken::new();
        let _srv_guard = srv_token.clone().drop_guard();
        let (srv, _) = bind_utp_socket(
            "127.0.0.1:0".parse().expect("v4"),
            &srv_token,
            DEFAULT_UTP_MAX_LIVE_VSOCKS_NZ,
        )
        .expect("srv");
        let srv_addr = srv.bind_addr();
        let srv_task = tokio::spawn(async move {
            let mut s = srv.accept().await.expect("accept after churn");
            let mut req = [0u8; 4];
            s.read_exact(&mut req).await.expect("read");
            assert_eq!(&req, b"ping");
            s.write_all(b"healthy").await.expect("write");
            s.shutdown().await.expect("shutdown");
        });

        let mut s = client
            .connect(srv_addr, Duration::from_secs(2))
            .await
            .expect("valid uTP connection must succeed after SYN flood and 200 timeouts");
        s.write_all(b"ping").await.expect("write");
        let mut buf = [0u8; 7];
        s.read_exact(&mut buf).await.expect("read");
        assert_eq!(&buf, b"healthy");
        srv_task.await.expect("srv done");
    }

    #[test]
    fn utp_connect_slot_guard_enforces_exact_cap_and_cleans_up_on_drop() {
        let map: Arc<Mutex<HashMap<SocketAddr, usize>>> = Arc::new(Mutex::new(HashMap::new()));
        let addr1: SocketAddr = "127.0.0.1:6881".parse().expect("addr1");
        let addr2: SocketAddr = "127.0.0.1:6882".parse().expect("addr2");

        let mut slots1 = Vec::new();
        for i in 0..MAX_UTP_CONNECTING_PER_ADDR {
            let guard = UtpConnectSlotGuard::try_acquire(&map, addr1, MAX_UTP_CONNECTING_PER_ADDR)
                .unwrap_or_else(|| panic!("slot {i} should succeed"));
            slots1.push(guard);
        }
        assert_eq!(map.lock().unwrap().get(&addr1), Some(&4));

        // 5th concurrent attempt on the same canonical address is rejected.
        assert!(
            UtpConnectSlotGuard::try_acquire(&map, addr1, MAX_UTP_CONNECTING_PER_ADDR).is_none()
        );

        // Distinct address remains independent.
        let slot2 = UtpConnectSlotGuard::try_acquire(&map, addr2, MAX_UTP_CONNECTING_PER_ADDR)
            .expect("distinct address slot");
        assert_eq!(map.lock().unwrap().get(&addr2), Some(&1));

        // Dropping one slot on addr1 frees capacity for another acquisition.
        slots1.pop();
        assert_eq!(map.lock().unwrap().get(&addr1), Some(&3));
        let reacquired = UtpConnectSlotGuard::try_acquire(&map, addr1, MAX_UTP_CONNECTING_PER_ADDR)
            .expect("reacquire after drop");
        assert_eq!(map.lock().unwrap().get(&addr1), Some(&4));

        // Dropping all slots removes entries completely so map never leaks.
        drop(reacquired);
        drop(slots1);
        assert!(!map.lock().unwrap().contains_key(&addr1));
        drop(slot2);
        assert!(map.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn utp_transport_rejects_fifth_concurrent_connect_without_dialing_and_cleans_up() {
        let client = Arc::new(UtpPeerTransport::bind(EnabledFamilies::V4Only).expect("bind v4"));
        let blackhole = UdpSocket::bind("127.0.0.1:0").await.expect("bind");
        let addr = blackhole.local_addr().expect("addr");
        let mapped_addr = SocketAddr::V6(SocketAddrV6::new(
            Ipv4Addr::LOCALHOST.to_ipv6_mapped(),
            addr.port(),
            0,
            0,
        ));

        // Hold 4 in-flight connects against the canonical address.
        let mut in_flight = Vec::new();
        for _ in 0..MAX_UTP_CONNECTING_PER_ADDR {
            let c = Arc::clone(&client);
            in_flight.push(tokio::spawn(async move {
                c.connect(addr, Duration::from_secs(5)).await
            }));
        }

        // Wait deterministically until all 4 tasks have entered connecting_per_addr.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while client
            .connecting_per_addr
            .lock()
            .unwrap()
            .get(&addr)
            .copied()
            != Some(MAX_UTP_CONNECTING_PER_ADDR)
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for 4 in-flight uTP connect slots"
            );
            tokio::task::yield_now().await;
        }

        // 5th concurrent connect (even via IPv4-mapped IPv6) fails fast without waiting 5s.
        let started = tokio::time::Instant::now();
        let Err(err) = client.connect(mapped_addr, Duration::from_secs(5)).await else {
            panic!("5th concurrent connect must fail fast");
        };
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "5th connect should fail immediately, took {:?}",
            started.elapsed()
        );
        assert!(matches!(
            err,
            TransportError::Utp(ref msg) if msg == "per-address concurrent uTP connect limit reached"
        ));

        // Aborting all 4 futures releases every RAII slot and empties the map.
        for handle in in_flight {
            handle.abort();
            let _ = handle.await;
        }
        assert!(client.connecting_per_addr.lock().unwrap().is_empty());

        // Subsequent connect against the same address succeeds in acquiring a slot.
        let res = client.connect(addr, Duration::from_millis(40)).await;
        assert!(matches!(res, Err(TransportError::Timeout)));
        assert!(client.connecting_per_addr.lock().unwrap().is_empty());
    }
}
