//! Capped, rate-limited, and hedged concurrent BEP 9 / BEP 10 metadata fetcher.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bt_config::{PeerTransports, RateLimit, ResolvedConfig};
use bt_protocol::bep42::DEFAULT_CLIENT_SUFFIX;
use bt_protocol::id::{DhtHash, NodeId};
use bt_protocol::metainfo::{MetainfoError, ParseOptions, ParsedTorrent};
use bt_protocol::wire::WireError;
use futures_util::stream::{FuturesUnordered, StreamExt as _};
use rand::RngCore as _;

use crate::error::{AssemblerError, FetchError, TransportError};
use crate::limiter::{DEFAULT_MAX_IP_ENTRIES, PerIpLimiter};
use crate::reachability::PeerReachabilityCache;
use crate::session::fetch_metadata_over_stream;
use crate::transport::{
    EnabledFamilies, NoTransport, PeerTransport, TcpPeerTransport, TransportKind, UtpPeerTransport,
    canonicalize_and_validate_peer_addr,
};

const DEFAULT_MAX_IP_ENTRIES_NZ: NonZeroUsize =
    NonZeroUsize::new(DEFAULT_MAX_IP_ENTRIES).expect("16_384 is non-zero");

/// Generates a random 20-byte `BitTorrent` peer ID with the `-BI0001-` client prefix.
#[must_use]
pub fn random_peer_id() -> NodeId {
    let mut bytes = [0u8; 20];
    bytes[..8].copy_from_slice(&DEFAULT_CLIENT_SUFFIX);
    rand::rng().fill_bytes(&mut bytes[8..]);
    NodeId::new(bytes)
}

/// Configured transport protocol(s) and per-transport connect timeouts for [`MetadataFetcher`].
#[derive(Debug, Clone)]
pub enum ConfiguredTransports<TcpT, UtpT> {
    /// Dial peers over TCP only.
    TcpOnly {
        /// TCP transport implementation.
        tcp: TcpT,
        /// TCP connect timeout.
        tcp_timeout: Duration,
    },
    /// Dial peers over uTP only.
    UtpOnly {
        /// uTP transport implementation.
        utp: UtpT,
        /// uTP connect timeout.
        utp_timeout: Duration,
    },
    /// Dial peers over TCP first, falling back to uTP selectively when TCP is actively refused
    /// or reset (`ConnectionRefused` / `ConnectionReset`), never on silent TCP connect timeouts.
    Both {
        /// TCP transport implementation.
        tcp: TcpT,
        /// TCP connect timeout.
        tcp_timeout: Duration,
        /// uTP transport implementation.
        utp: UtpT,
        /// uTP connect timeout.
        utp_timeout: Duration,
    },
}

impl<TcpT> ConfiguredTransports<TcpT, NoTransport> {
    /// Constructs a TCP-only [`ConfiguredTransports`] paired with uninhabited [`NoTransport`].
    #[must_use]
    pub const fn tcp_only(tcp: TcpT, tcp_timeout: Duration) -> Self {
        Self::TcpOnly { tcp, tcp_timeout }
    }
}

impl<UtpT> ConfiguredTransports<NoTransport, UtpT> {
    /// Constructs a uTP-only [`ConfiguredTransports`] paired with uninhabited [`NoTransport`].
    #[must_use]
    pub const fn utp_only(utp: UtpT, utp_timeout: Duration) -> Self {
        Self::UtpOnly { utp, utp_timeout }
    }
}

impl<TcpT, UtpT> ConfiguredTransports<TcpT, UtpT> {
    /// Constructs a dual-transport (`TCP` primary, `uTP` fallback) [`ConfiguredTransports`].
    #[must_use]
    pub const fn both(tcp: TcpT, tcp_timeout: Duration, utp: UtpT, utp_timeout: Duration) -> Self {
        Self::Both {
            tcp,
            tcp_timeout,
            utp,
            utp_timeout,
        }
    }
}

/// Configuration for constructing a [`MetadataFetcher`].
#[derive(Clone)]
pub struct MetadataFetcherConfig<TcpT, UtpT> {
    /// Configured peer transport(s) and connect timeouts.
    pub transports: ConfiguredTransports<TcpT, UtpT>,
    /// Enabled IP address families.
    pub enabled_families: EnabledFamilies,
    /// Per-IP token-bucket rate limit.
    pub rate_limit: RateLimit,
    /// Maximum allowed metadata size in bytes.
    pub max_metadata_size: NonZeroUsize,
    /// End-to-end metadata exchange timeout per stream attempt.
    pub fetch_timeout: Duration,
    /// Maximum number of concurrent peer fetch attempts per info-hash.
    pub hedged_peers_in_flight: NonZeroUsize,
    /// Maximum number of deduplicated dialable peers considered per info-hash.
    pub max_peers_per_torrent: NonZeroUsize,
    /// Metainfo parsing and sanitization options.
    pub parse_opts: ParseOptions,
    /// Generator for 20-byte outbound `BitTorrent` peer IDs.
    pub peer_id_gen: Arc<dyn Fn() -> NodeId + Send + Sync>,
}

/// Atomic observability counters for metadata fetching.
#[derive(Debug, Default)]
pub struct MetainfoMetrics {
    /// Total TCP dial attempts initiated.
    pub tcp_attempts: AtomicU64,
    /// Total uTP dial attempts initiated.
    pub utp_attempts: AtomicU64,
    /// Total metadata fetches succeeded over TCP.
    pub tcp_success: AtomicU64,
    /// Total metadata fetches succeeded over uTP.
    pub utp_success: AtomicU64,
    /// Total dial attempts initiated against IPv4 peers.
    pub v4_attempts: AtomicU64,
    /// Total metadata fetches succeeded from IPv4 peers.
    pub v4_success: AtomicU64,
    /// Total dial attempts initiated against IPv6 peers.
    pub v6_attempts: AtomicU64,
    /// Total metadata fetches succeeded from IPv6 peers.
    pub v6_success: AtomicU64,
    /// Total candidate peer attempts skipped due to per-IP rate limiting.
    pub rate_limited: AtomicU64,
    /// Total transport connect or session exchange timeouts observed.
    pub timeouts: AtomicU64,
    /// Total transport connect/bind/uTP setup errors observed.
    pub connect_errors: AtomicU64,
    /// Total pre-handshake I/O, handshake mismatch, or extension-bit errors observed.
    pub handshake_errors: AtomicU64,
    /// Total peers lacking `ut_metadata` support or valid `metadata_size`.
    pub missing_metadata: AtomicU64,
    /// Total post-handshake I/O, framing, bencode, or piece-assembly protocol errors observed.
    pub protocol_errors: AtomicU64,
    /// Total `ut_metadata` `Reject` responses observed.
    pub peer_rejects: AtomicU64,
    /// Total cryptographic hash verification mismatches observed.
    pub hash_mismatches: AtomicU64,
    /// Total hash-verified structurally invalid metainfo rejections observed.
    pub invalid_metainfo: AtomicU64,
}

impl MetainfoMetrics {
    /// Takes a relaxed point-in-time snapshot of all counters.
    #[must_use]
    pub fn snapshot(&self) -> MetainfoMetricsSnapshot {
        MetainfoMetricsSnapshot {
            tcp_attempts: self.tcp_attempts.load(Ordering::Relaxed),
            utp_attempts: self.utp_attempts.load(Ordering::Relaxed),
            tcp_success: self.tcp_success.load(Ordering::Relaxed),
            utp_success: self.utp_success.load(Ordering::Relaxed),
            v4_attempts: self.v4_attempts.load(Ordering::Relaxed),
            v4_success: self.v4_success.load(Ordering::Relaxed),
            v6_attempts: self.v6_attempts.load(Ordering::Relaxed),
            v6_success: self.v6_success.load(Ordering::Relaxed),
            rate_limited: self.rate_limited.load(Ordering::Relaxed),
            timeouts: self.timeouts.load(Ordering::Relaxed),
            connect_errors: self.connect_errors.load(Ordering::Relaxed),
            handshake_errors: self.handshake_errors.load(Ordering::Relaxed),
            missing_metadata: self.missing_metadata.load(Ordering::Relaxed),
            protocol_errors: self.protocol_errors.load(Ordering::Relaxed),
            peer_rejects: self.peer_rejects.load(Ordering::Relaxed),
            hash_mismatches: self.hash_mismatches.load(Ordering::Relaxed),
            invalid_metainfo: self.invalid_metainfo.load(Ordering::Relaxed),
        }
    }
}

/// Point-in-time snapshot of [`MetainfoMetrics`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MetainfoMetricsSnapshot {
    /// Total TCP dial attempts initiated.
    pub tcp_attempts: u64,
    /// Total uTP dial attempts initiated.
    pub utp_attempts: u64,
    /// Total metadata fetches succeeded over TCP.
    pub tcp_success: u64,
    /// Total metadata fetches succeeded over uTP.
    pub utp_success: u64,
    /// Total dial attempts initiated against IPv4 peers.
    pub v4_attempts: u64,
    /// Total metadata fetches succeeded from IPv4 peers.
    pub v4_success: u64,
    /// Total dial attempts initiated against IPv6 peers.
    pub v6_attempts: u64,
    /// Total metadata fetches succeeded from IPv6 peers.
    pub v6_success: u64,
    /// Total candidate peer attempts skipped due to per-IP rate limiting.
    pub rate_limited: u64,
    /// Total transport connect or session exchange timeouts observed.
    pub timeouts: u64,
    /// Total transport connect/bind/uTP setup errors observed.
    pub connect_errors: u64,
    /// Total pre-handshake I/O, handshake mismatch, or extension-bit errors observed.
    pub handshake_errors: u64,
    /// Total peers lacking `ut_metadata` support or valid `metadata_size`.
    pub missing_metadata: u64,
    /// Total post-handshake I/O, framing, bencode, or piece-assembly protocol errors observed.
    pub protocol_errors: u64,
    /// Total `ut_metadata` `Reject` responses observed.
    pub peer_rejects: u64,
    /// Total cryptographic hash verification mismatches observed.
    pub hash_mismatches: u64,
    /// Total hash-verified structurally invalid metainfo rejections observed.
    pub invalid_metainfo: u64,
}

/// Terminal outcome of [`MetadataFetcher::fetch`] for an info-hash.
#[derive(Debug)]
pub enum FetchOutcome {
    /// Valid, hash-verified metainfo was fetched and parsed from `peer_addr` over `transport`.
    Success {
        /// Parsed and verified torrent metadata.
        torrent: ParsedTorrent,
        /// Canonical peer socket address that supplied the metadata.
        peer_addr: SocketAddr,
        /// Transport over which the metadata was fetched.
        transport: TransportKind,
    },
    /// A peer supplied cryptographically hash-verified bytes that failed metainfo validation.
    InvalidMetainfo {
        /// Structural or policy validation error.
        error: MetainfoError,
        /// Peer socket address that supplied the invalid metainfo.
        peer_addr: SocketAddr,
    },
    /// Candidate list contained zero dialable peers for the configured IP families (or all
    /// usable candidates were currently suppressed by the negative peer-reachability cache).
    NoUsablePeers,
    /// All usable candidate peers were skipped by the per-IP rate limiter (`attempts == 0`).
    RateLimited {
        /// Number of usable peers skipped due to rate limiting.
        skipped_peers: usize,
    },
    /// All attempted peers failed without producing valid or hash-verified invalid metainfo.
    Failed {
        /// Number of candidate peers actually dialed/attempted.
        attempts: usize,
        /// Number of candidate peers skipped due to rate limiting.
        rate_limited: usize,
        /// Last error observed from an attempted peer.
        last_error: FetchError,
    },
}

struct FetcherInner<TcpT, UtpT> {
    transports: ConfiguredTransports<TcpT, UtpT>,
    enabled_families: EnabledFamilies,
    limiter: Mutex<PerIpLimiter>,
    reachability: PeerReachabilityCache,
    peer_id_gen: Arc<dyn Fn() -> NodeId + Send + Sync>,
    max_metadata_size: NonZeroUsize,
    fetch_timeout: Duration,
    hedged_peers_in_flight: NonZeroUsize,
    max_peers_per_torrent: NonZeroUsize,
    parse_opts: ParseOptions,
    metrics: Arc<MetainfoMetrics>,
}

/// Cheaply cloneable, capped & hedged BEP 9 / BEP 10 metadata fetcher.
pub struct MetadataFetcher<TcpT, UtpT> {
    inner: Arc<FetcherInner<TcpT, UtpT>>,
}

impl<TcpT, UtpT> Clone for MetadataFetcher<TcpT, UtpT> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<TcpT, UtpT> std::fmt::Debug for MetadataFetcher<TcpT, UtpT> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetadataFetcher")
            .field("enabled_families", &self.inner.enabled_families)
            .field("max_metadata_size", &self.inner.max_metadata_size)
            .field("fetch_timeout", &self.inner.fetch_timeout)
            .field("hedged_peers_in_flight", &self.inner.hedged_peers_in_flight)
            .field("max_peers_per_torrent", &self.inner.max_peers_per_torrent)
            .finish_non_exhaustive()
    }
}

/// Production [`MetadataFetcher`] backed by [`TcpPeerTransport`] and [`UtpPeerTransport`].
pub type LiveMetadataFetcher = MetadataFetcher<TcpPeerTransport, UtpPeerTransport>;

impl LiveMetadataFetcher {
    /// Builds a live [`MetadataFetcher`] from validated [`bt_config::ResolvedConfig`], binding
    /// outbound uTP UDP sockets if uTP is enabled.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] if binding outbound uTP UDP sockets fails.
    pub fn from_config(cfg: &ResolvedConfig) -> Result<Self, TransportError> {
        let enabled_families = EnabledFamilies::from(&cfg.dht.ip_families);
        let transports = match cfg.metainfo.transports {
            PeerTransports::TcpOnly(tcp_cfg) => ConfiguredTransports::TcpOnly {
                tcp: TcpPeerTransport::new(enabled_families),
                tcp_timeout: tcp_cfg.connect_timeout,
            },
            PeerTransports::UtpOnly(utp_cfg) => ConfiguredTransports::UtpOnly {
                utp: UtpPeerTransport::bind(enabled_families)?,
                utp_timeout: utp_cfg.connect_timeout,
            },
            PeerTransports::Both { tcp, utp } => ConfiguredTransports::Both {
                tcp: TcpPeerTransport::new(enabled_families),
                tcp_timeout: tcp.connect_timeout,
                utp: UtpPeerTransport::bind(enabled_families)?,
                utp_timeout: utp.connect_timeout,
            },
        };

        let max_metadata_size = cfg.metainfo.max_metadata_size.get_nonzero();

        let parse_opts = ParseOptions {
            max_files: cfg.crawler.filter.max_files_per_torrent,
            reject_invalid_utf8: cfg.crawler.filter.reject_invalid_utf8,
            disable_bep47_padding_filter: !cfg.crawler.filter.enable_bep47_padding_filter,
        };

        Ok(Self::new(MetadataFetcherConfig {
            transports,
            enabled_families,
            rate_limit: cfg.metainfo.per_ip_limit,
            max_metadata_size,
            fetch_timeout: cfg.metainfo.fetch_timeout,
            hedged_peers_in_flight: cfg.metainfo.hedged_peers_in_flight,
            max_peers_per_torrent: cfg.metainfo.max_peers_per_torrent,
            parse_opts,
            peer_id_gen: Arc::new(random_peer_id),
        }))
    }
}

impl<TcpT, UtpT> MetadataFetcher<TcpT, UtpT> {
    /// Creates a new [`MetadataFetcher`] from [`MetadataFetcherConfig`].
    #[must_use]
    pub fn new(cfg: MetadataFetcherConfig<TcpT, UtpT>) -> Self {
        Self {
            inner: Arc::new(FetcherInner {
                transports: cfg.transports,
                enabled_families: cfg.enabled_families,
                limiter: Mutex::new(PerIpLimiter::new(cfg.rate_limit, DEFAULT_MAX_IP_ENTRIES_NZ)),
                reachability: PeerReachabilityCache::new(),
                peer_id_gen: cfg.peer_id_gen,
                max_metadata_size: cfg.max_metadata_size,
                fetch_timeout: cfg.fetch_timeout,
                hedged_peers_in_flight: cfg.hedged_peers_in_flight,
                max_peers_per_torrent: cfg.max_peers_per_torrent,
                parse_opts: cfg.parse_opts,
                metrics: Arc::new(MetainfoMetrics::default()),
            }),
        }
    }

    /// Returns a point-in-time snapshot of fetcher metrics.
    #[must_use]
    pub fn metrics(&self) -> MetainfoMetricsSnapshot {
        self.inner.metrics.snapshot()
    }

    /// Returns a shared handle to the underlying atomic metrics counters.
    #[must_use]
    pub fn metrics_handle(&self) -> Arc<MetainfoMetrics> {
        Arc::clone(&self.inner.metrics)
    }

    fn prepare_candidates(&self, peers: &[SocketAddr], now: std::time::Instant) -> Vec<SocketAddr> {
        let cap = self.inner.max_peers_per_torrent.get();
        let mut candidates = Vec::with_capacity(peers.len().min(cap));
        let mut seen = HashSet::with_capacity(peers.len().min(cap));

        for &raw in peers {
            let Ok(canonical) = canonicalize_and_validate_peer_addr(raw) else {
                continue;
            };
            if !self.inner.enabled_families.allows(canonical) {
                continue;
            }
            if seen.insert(canonical) && !self.inner.reachability.is_suppressed(canonical, now) {
                candidates.push(canonical);
                if candidates.len() >= cap {
                    break;
                }
            }
        }
        candidates
    }

    fn take_rate_limit_token(&self, peer_addr: SocketAddr) -> bool {
        let now = tokio::time::Instant::now().into_std();
        let mut limiter = self
            .inner
            .limiter
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        limiter.check_and_take(peer_addr.ip(), now)
    }

    fn record_attempt(&self, kind: TransportKind, canonical_addr: SocketAddr) {
        match kind {
            TransportKind::Tcp => {
                self.inner
                    .metrics
                    .tcp_attempts
                    .fetch_add(1, Ordering::Relaxed);
            }
            TransportKind::Utp => {
                self.inner
                    .metrics
                    .utp_attempts
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        match canonical_addr {
            SocketAddr::V4(_) => {
                self.inner
                    .metrics
                    .v4_attempts
                    .fetch_add(1, Ordering::Relaxed);
            }
            SocketAddr::V6(_) => {
                self.inner
                    .metrics
                    .v6_attempts
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn record_success(&self, kind: TransportKind, canonical_addr: SocketAddr) {
        match kind {
            TransportKind::Tcp => {
                self.inner
                    .metrics
                    .tcp_success
                    .fetch_add(1, Ordering::Relaxed);
            }
            TransportKind::Utp => {
                self.inner
                    .metrics
                    .utp_success
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        match canonical_addr {
            SocketAddr::V4(_) => {
                self.inner
                    .metrics
                    .v4_success
                    .fetch_add(1, Ordering::Relaxed);
            }
            SocketAddr::V6(_) => {
                self.inner
                    .metrics
                    .v6_success
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn record_error(&self, err: &FetchError) {
        match err {
            FetchError::Transport(TransportError::Timeout) | FetchError::Timeout => {
                self.inner.metrics.timeouts.fetch_add(1, Ordering::Relaxed);
            }
            FetchError::Transport(
                TransportError::Connect(_) | TransportError::Utp(_) | TransportError::Bind(_),
            ) => {
                self.inner
                    .metrics
                    .connect_errors
                    .fetch_add(1, Ordering::Relaxed);
            }
            FetchError::Transport(
                TransportError::InvalidPeerAddr(_) | TransportError::AddressFamilyDisabled(_),
            ) => {}
            FetchError::PreHandshakeIo(_)
            | FetchError::HandshakeMismatch
            | FetchError::UnsupportedExtension
            | FetchError::Wire(WireError::InvalidHandshakeHeader) => {
                self.inner
                    .metrics
                    .handshake_errors
                    .fetch_add(1, Ordering::Relaxed);
            }
            FetchError::Wire(
                WireError::UnsupportedUtMetadata
                | WireError::InvalidUtMetadataId
                | WireError::MissingMetadataSize
                | WireError::InvalidMetadataSize
                | WireError::MetadataTooLarge { .. },
            )
            | FetchError::Assembler(AssemblerError::ExceedsMaxSize { .. }) => {
                self.inner
                    .metrics
                    .missing_metadata
                    .fetch_add(1, Ordering::Relaxed);
            }
            FetchError::PeerRejected => {
                self.inner
                    .metrics
                    .peer_rejects
                    .fetch_add(1, Ordering::Relaxed);
            }
            FetchError::HashMismatch => {
                self.inner
                    .metrics
                    .hash_mismatches
                    .fetch_add(1, Ordering::Relaxed);
            }
            FetchError::InvalidMetainfo(_) => {
                self.inner
                    .metrics
                    .invalid_metainfo
                    .fetch_add(1, Ordering::Relaxed);
            }
            FetchError::PostHandshakeIo(_)
            | FetchError::MalformedFrame
            | FetchError::FrameTooLarge
            | FetchError::TooManyIgnoredFrames
            | FetchError::DuplicateExtHandshake
            | FetchError::UnexpectedMetadataBeforeHandshake
            | FetchError::Wire(
                WireError::Bencode(_)
                | WireError::FrameTooLarge
                | WireError::PayloadNotDict
                | WireError::InvalidMessageType
                | WireError::InvalidPiece
                | WireError::PieceOutOfRange { .. }
                | WireError::UnexpectedTrailingBytes { .. }
                | WireError::MissingTotalSize
                | WireError::InvalidTotalSize
                | WireError::TotalSizeMismatch { .. }
                | WireError::PieceLengthMismatch { .. },
            )
            | FetchError::Assembler(
                AssemblerError::AlreadyComplete | AssemblerError::InvalidPiece(_),
            ) => {
                self.inner
                    .metrics
                    .protocol_errors
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl<TcpT, UtpT> MetadataFetcher<TcpT, UtpT>
where
    TcpT: PeerTransport,
    UtpT: PeerTransport,
{
    /// Attempts to fetch `expected_dht_hash` from up to `max_peers_per_torrent` usable candidates
    /// with at most `hedged_peers_in_flight` concurrent attempts.
    pub async fn fetch(&self, expected_dht_hash: DhtHash, peers: &[SocketAddr]) -> FetchOutcome {
        let now = tokio::time::Instant::now().into_std();
        let candidates = self.prepare_candidates(peers, now);
        if candidates.is_empty() {
            return FetchOutcome::NoUsablePeers;
        }

        let concurrency = self.inner.hedged_peers_in_flight.get();
        let mut iter = candidates.into_iter();
        let mut in_flight = FuturesUnordered::new();
        let mut attempts: usize = 0;
        let mut rate_limited: usize = 0;
        let mut last_error: Option<FetchError> = None;

        while in_flight.len() < concurrency {
            let Some(peer_addr) = self.next_eligible_peer(&mut iter, &mut rate_limited) else {
                break;
            };
            in_flight.push(self.attempt_peer(expected_dht_hash, peer_addr));
        }

        while let Some((peer_addr, result)) = in_flight.next().await {
            attempts += 1;
            match result {
                Ok((torrent, transport)) => {
                    drop(in_flight);
                    return FetchOutcome::Success {
                        torrent,
                        peer_addr,
                        transport,
                    };
                }
                Err(FetchError::InvalidMetainfo(error)) => {
                    drop(in_flight);
                    return FetchOutcome::InvalidMetainfo { error, peer_addr };
                }
                Err(err) => {
                    last_error = Some(err);
                    while in_flight.len() < concurrency {
                        let Some(next_peer) = self.next_eligible_peer(&mut iter, &mut rate_limited)
                        else {
                            break;
                        };
                        in_flight.push(self.attempt_peer(expected_dht_hash, next_peer));
                    }
                }
            }
        }

        if attempts == 0 && rate_limited > 0 {
            return FetchOutcome::RateLimited {
                skipped_peers: rate_limited,
            };
        }

        match last_error {
            Some(last_error) => FetchOutcome::Failed {
                attempts,
                rate_limited,
                last_error,
            },
            None => FetchOutcome::RateLimited {
                skipped_peers: rate_limited,
            },
        }
    }

    fn next_eligible_peer(
        &self,
        iter: &mut std::vec::IntoIter<SocketAddr>,
        rate_limited: &mut usize,
    ) -> Option<SocketAddr> {
        for peer_addr in iter.by_ref() {
            if self.take_rate_limit_token(peer_addr) {
                return Some(peer_addr);
            }
            *rate_limited += 1;
            self.inner
                .metrics
                .rate_limited
                .fetch_add(1, Ordering::Relaxed);
        }
        None
    }

    async fn attempt_peer(
        &self,
        expected_dht_hash: DhtHash,
        peer_addr: SocketAddr,
    ) -> (
        SocketAddr,
        Result<(ParsedTorrent, TransportKind), FetchError>,
    ) {
        let res = match &self.inner.transports {
            ConfiguredTransports::TcpOnly { tcp, tcp_timeout } => {
                self.dial_and_fetch(tcp, *tcp_timeout, expected_dht_hash, peer_addr)
                    .await
            }
            ConfiguredTransports::UtpOnly { utp, utp_timeout } => {
                self.dial_and_fetch(utp, *utp_timeout, expected_dht_hash, peer_addr)
                    .await
            }
            ConfiguredTransports::Both {
                tcp,
                tcp_timeout,
                utp,
                utp_timeout,
            } => {
                match self
                    .dial_and_fetch(tcp, *tcp_timeout, expected_dht_hash, peer_addr)
                    .await
                {
                    Ok(ok) => Ok(ok),
                    Err(err) if err.allows_utp_fallback() => {
                        self.dial_and_fetch(utp, *utp_timeout, expected_dht_hash, peer_addr)
                            .await
                    }
                    Err(err) => Err(err),
                }
            }
        };
        self.record_peer_reachability(peer_addr, &res);
        (peer_addr, res)
    }

    fn record_peer_reachability(
        &self,
        peer_addr: SocketAddr,
        res: &Result<(ParsedTorrent, TransportKind), FetchError>,
    ) {
        match res {
            Err(FetchError::Transport(TransportError::Timeout)) => {
                let now = tokio::time::Instant::now().into_std();
                self.inner
                    .reachability
                    .record_connect_timeout(peer_addr, now);
            }
            Ok(_)
            | Err(
                FetchError::HandshakeMismatch
                | FetchError::UnsupportedExtension
                | FetchError::MalformedFrame
                | FetchError::FrameTooLarge
                | FetchError::TooManyIgnoredFrames
                | FetchError::DuplicateExtHandshake
                | FetchError::UnexpectedMetadataBeforeHandshake
                | FetchError::PeerRejected
                | FetchError::Wire(_)
                | FetchError::Assembler(_)
                | FetchError::HashMismatch
                | FetchError::InvalidMetainfo(_)
                | FetchError::PostHandshakeIo(_),
            ) => self.inner.reachability.record_reachable(peer_addr),
            Err(
                FetchError::Transport(
                    TransportError::Connect(_)
                    | TransportError::Utp(_)
                    | TransportError::Bind(_)
                    | TransportError::InvalidPeerAddr(_)
                    | TransportError::AddressFamilyDisabled(_),
                )
                | FetchError::PreHandshakeIo(_)
                | FetchError::Timeout,
            ) => {}
        }
    }

    async fn dial_and_fetch<T: PeerTransport>(
        &self,
        transport: &T,
        connect_timeout: Duration,
        expected_dht_hash: DhtHash,
        peer_addr: SocketAddr,
    ) -> Result<(ParsedTorrent, TransportKind), FetchError> {
        let kind = transport.kind();
        self.record_attempt(kind, peer_addr);

        let stream = match transport.connect(peer_addr, connect_timeout).await {
            Ok(stream) => stream,
            Err(err) => {
                let fetch_err = FetchError::Transport(err);
                self.record_error(&fetch_err);
                return Err(fetch_err);
            }
        };

        let peer_id = (self.inner.peer_id_gen)();
        match fetch_metadata_over_stream(
            stream,
            expected_dht_hash,
            peer_id,
            self.inner.max_metadata_size,
            &self.inner.parse_opts,
            self.inner.fetch_timeout,
        )
        .await
        {
            Ok(torrent) => {
                self.record_success(kind, peer_addr);
                Ok((torrent, kind))
            }
            Err(err) => {
                self.record_error(&err);
                Err(err)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Write as _};
    use std::num::NonZeroU32;

    use bt_config::{PositiveF64, load_from_str};
    use bt_protocol::wire::{
        BT_EXTENDED_MSG_ID, HANDSHAKE_LEN, ReservedBits, decode_handshake,
        decode_ut_metadata_payload, encode_bep10_frame, encode_handshake,
        encode_ut_metadata_data_payload, encode_ut_metadata_reject_payload,
    };
    use librqbit_utp::{SocketOpts, UtpSocketUdp, UtpSocketUdpOpts};
    use sha1::{Digest as _, Sha1};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio_util::sync::CancellationToken;

    use super::*;

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("non-zero")
    }

    fn rate_limit(rps: f64, burst: u32) -> RateLimit {
        RateLimit::new(
            PositiveF64::new(rps, "test.rps").expect("valid rps"),
            NonZeroU32::new(burst).expect("non-zero burst"),
        )
    }

    fn sha1_dht(raw: &[u8]) -> DhtHash {
        let digest: [u8; 20] = Sha1::digest(raw).into();
        DhtHash::new(digest)
    }

    fn v1_single_info(name: &[u8], len: u64) -> Vec<u8> {
        let mut out = Vec::new();
        let _ = write!(out, "d6:lengthi{len}e4:name{}:", name.len());
        out.extend_from_slice(name);
        out.extend_from_slice(b"12:piece lengthi16384e6:pieces20:");
        out.resize(out.len() + 20, 0xab);
        out.push(b'e');
        out
    }

    #[derive(Clone)]
    enum FakeBehavior {
        ServeValid {
            expected_hash: DhtHash,
            raw_info: Vec<u8>,
        },
        StallStreamAndWatchEof {
            expected_hash: DhtHash,
            eof_tx: Arc<Mutex<Option<oneshot::Sender<bool>>>>,
        },
        ConnectTimeout,
        ConnectRefused,
        ConnectReset,
        PreHandshakeEof,
        PreHandshakeReset,
        UnsupportedExtension(DhtHash),
        ExtHandshakePayload {
            expected_hash: DhtHash,
            payload: Vec<u8>,
        },
        PeerReject(DhtHash),
        SendPayload {
            expected_hash: DhtHash,
            payload: Vec<u8>,
        },
        StallAfterHandshake(DhtHash),
    }

    struct FakePeerTransport {
        kind: TransportKind,
        dialed: Arc<Mutex<Vec<SocketAddr>>>,
        handler: Arc<dyn Fn(SocketAddr) -> FakeBehavior + Send + Sync>,
    }

    impl FakePeerTransport {
        fn new(
            kind: TransportKind,
            handler: impl Fn(SocketAddr) -> FakeBehavior + Send + Sync + 'static,
        ) -> Self {
            Self {
                kind,
                dialed: Arc::new(Mutex::new(Vec::new())),
                handler: Arc::new(handler),
            }
        }

        fn dialed(&self) -> Vec<SocketAddr> {
            self.dialed.lock().expect("lock").clone()
        }
    }

    enum FakeStream {
        Duplex(DuplexStream),
        ResetOnRead,
    }

    impl tokio::io::AsyncRead for FakeStream {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            match &mut *self {
                Self::Duplex(stream) => std::pin::Pin::new(stream).poll_read(cx, buf),
                Self::ResetOnRead => {
                    std::task::Poll::Ready(Err(io::Error::from(io::ErrorKind::ConnectionReset)))
                }
            }
        }
    }

    impl tokio::io::AsyncWrite for FakeStream {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            match &mut *self {
                Self::Duplex(stream) => std::pin::Pin::new(stream).poll_write(cx, buf),
                Self::ResetOnRead => std::task::Poll::Ready(Ok(buf.len())),
            }
        }

        fn poll_flush(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            match &mut *self {
                Self::Duplex(stream) => std::pin::Pin::new(stream).poll_flush(cx),
                Self::ResetOnRead => std::task::Poll::Ready(Ok(())),
            }
        }

        fn poll_shutdown(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            match &mut *self {
                Self::Duplex(stream) => std::pin::Pin::new(stream).poll_shutdown(cx),
                Self::ResetOnRead => std::task::Poll::Ready(Ok(())),
            }
        }
    }

    impl PeerTransport for FakePeerTransport {
        type Stream = FakeStream;

        fn kind(&self) -> TransportKind {
            self.kind
        }

        async fn connect(
            &self,
            addr: SocketAddr,
            timeout: Duration,
        ) -> Result<Self::Stream, TransportError> {
            self.dialed.lock().expect("lock").push(addr);
            match (self.handler)(addr) {
                FakeBehavior::ConnectTimeout => {
                    tokio::time::sleep(timeout).await;
                    Err(TransportError::Timeout)
                }
                FakeBehavior::ConnectRefused => Err(TransportError::Connect(io::Error::from(
                    io::ErrorKind::ConnectionRefused,
                ))),
                FakeBehavior::ConnectReset => Err(TransportError::Connect(io::Error::from(
                    io::ErrorKind::ConnectionReset,
                ))),
                FakeBehavior::PreHandshakeEof => {
                    let (client, peer) = tokio::io::duplex(8 * 1024);
                    drop(peer);
                    Ok(FakeStream::Duplex(client))
                }
                FakeBehavior::PreHandshakeReset => Ok(FakeStream::ResetOnRead),
                behavior => {
                    let (client, mut peer) = tokio::io::duplex(64 * 1024);
                    tokio::spawn(async move {
                        run_fake_peer(&mut peer, behavior).await;
                    });
                    Ok(FakeStream::Duplex(client))
                }
            }
        }
    }

    async fn read_hs(peer: &mut DuplexStream) -> bt_protocol::wire::Handshake {
        let mut buf = [0u8; HANDSHAKE_LEN];
        peer.read_exact(&mut buf).await.expect("client hs");
        decode_handshake(&buf).expect("valid hs")
    }

    async fn read_frame(peer: &mut DuplexStream) -> Option<(u8, u8, Vec<u8>)> {
        let mut len_buf = [0u8; 4];
        peer.read_exact(&mut len_buf).await.ok()?;
        let len = usize::try_from(u32::from_be_bytes(len_buf)).ok()?;
        let mut hdr = [0u8; 2];
        peer.read_exact(&mut hdr).await.ok()?;
        let mut payload = vec![0u8; len.saturating_sub(2)];
        peer.read_exact(&mut payload).await.ok()?;
        Some((hdr[0], hdr[1], payload))
    }

    async fn fake_hs(peer: &mut DuplexStream, reserved: ReservedBits, hash: DhtHash, id_byte: u8) {
        let _ = read_hs(peer).await;
        let _ = peer
            .write_all(&encode_handshake(
                reserved,
                hash,
                NodeId::new([id_byte; 20]),
            ))
            .await;
    }

    async fn serve_fake_payload(
        peer: &mut DuplexStream,
        expected_hash: DhtHash,
        id_byte: u8,
        payload: &[u8],
        validate_req: bool,
    ) {
        fake_hs(peer, ReservedBits::LTEP, expected_hash, id_byte).await;
        let _ = read_frame(peer).await;
        let ext_hs = format!(
            "d1:md11:ut_metadatai1ee13:metadata_sizei{}ee",
            payload.len()
        );
        let _ = peer
            .write_all(&encode_bep10_frame(0, ext_hs.as_bytes()).expect("frame"))
            .await;
        let Some((BT_EXTENDED_MSG_ID, 1, req)) = read_frame(peer).await else {
            return;
        };
        if !validate_req || decode_ut_metadata_payload(&req, nz(payload.len())).is_ok() {
            let data = encode_ut_metadata_data_payload(0, nz(payload.len()), payload);
            let _ = peer
                .write_all(&encode_bep10_frame(1, &data).expect("frame"))
                .await;
        }
    }

    async fn run_fake_peer(peer: &mut DuplexStream, behavior: FakeBehavior) {
        match behavior {
            FakeBehavior::ServeValid {
                expected_hash,
                raw_info,
            } => serve_fake_payload(peer, expected_hash, 0x31, &raw_info, true).await,
            FakeBehavior::StallStreamAndWatchEof {
                expected_hash,
                eof_tx,
            } => {
                fake_hs(peer, ReservedBits::LTEP, expected_hash, 0x32).await;
                let _ = read_frame(peer).await;
                let mut tmp = [0u8; 16];
                let got_eof = matches!(peer.read(&mut tmp).await, Ok(0));
                let got_broken_pipe = peer.write_all(&[0u8]).await.is_err();
                if let Some(tx) = eof_tx.lock().expect("lock").take() {
                    let _ = tx.send(got_eof && got_broken_pipe);
                }
            }
            FakeBehavior::UnsupportedExtension(expected_hash) => {
                fake_hs(peer, ReservedBits::DHT, expected_hash, 0x33).await;
            }
            FakeBehavior::ExtHandshakePayload {
                expected_hash,
                payload,
            } => {
                fake_hs(peer, ReservedBits::LTEP, expected_hash, 0x34).await;
                let _ = read_frame(peer).await;
                let _ = peer
                    .write_all(&encode_bep10_frame(0, &payload).expect("frame"))
                    .await;
                let mut buf = [0u8; 8];
                let _ = peer.read(&mut buf).await;
            }
            FakeBehavior::PeerReject(expected_hash) => {
                fake_hs(peer, ReservedBits::LTEP, expected_hash, 0x35).await;
                let _ = read_frame(peer).await;
                let _ = peer
                    .write_all(
                        &encode_bep10_frame(0, b"d1:md11:ut_metadatai1ee13:metadata_sizei100ee")
                            .expect("frame"),
                    )
                    .await;
                let _ = read_frame(peer).await;
                let _ = peer
                    .write_all(
                        &encode_bep10_frame(1, &encode_ut_metadata_reject_payload(0))
                            .expect("frame"),
                    )
                    .await;
            }
            FakeBehavior::SendPayload {
                expected_hash,
                payload,
            } => serve_fake_payload(peer, expected_hash, 0x36, &payload, false).await,
            FakeBehavior::StallAfterHandshake(expected_hash) => {
                fake_hs(peer, ReservedBits::LTEP, expected_hash, 0x37).await;
                let _ = read_frame(peer).await;
                std::future::pending::<()>().await;
            }
            FakeBehavior::ConnectTimeout
            | FakeBehavior::ConnectRefused
            | FakeBehavior::ConnectReset
            | FakeBehavior::PreHandshakeEof
            | FakeBehavior::PreHandshakeReset => {}
        }
    }

    fn make_fake_fetcher<TcpT: PeerTransport, UtpT: PeerTransport>(
        transports: ConfiguredTransports<TcpT, UtpT>,
        families: EnabledFamilies,
        rate_limit_cfg: RateLimit,
        hedged_in_flight: usize,
        max_peers: usize,
    ) -> MetadataFetcher<TcpT, UtpT> {
        MetadataFetcher::new(MetadataFetcherConfig {
            transports,
            enabled_families: families,
            rate_limit: rate_limit_cfg,
            max_metadata_size: nz(1024 * 1024),
            fetch_timeout: Duration::from_secs(6),
            hedged_peers_in_flight: nz(hedged_in_flight),
            max_peers_per_torrent: nz(max_peers),
            parse_opts: ParseOptions::default(),
            peer_id_gen: Arc::new(|| NodeId::new([0x11; 20])),
        })
    }

    #[tokio::test(start_paused = true)]
    async fn filters_unroutable_dedups_v4_mapped_and_caps_max_peers() {
        let info = v1_single_info(b"cap.bin", 100);
        let hash = sha1_dht(&info);

        // 1) Empty / unroutable / disabled family -> NoUsablePeers without dialing.
        let tcp = Arc::new(FakePeerTransport::new(TransportKind::Tcp, |_| {
            FakeBehavior::ConnectRefused
        }));
        let fetcher = make_fake_fetcher(
            ConfiguredTransports::tcp_only(
                FakeTransportRef(Arc::clone(&tcp)),
                Duration::from_secs(3),
            ),
            EnabledFamilies::V4Only,
            rate_limit(10.0, 10),
            2,
            6,
        );
        assert!(matches!(
            fetcher.fetch(hash, &[]).await,
            FetchOutcome::NoUsablePeers
        ));
        let unroutable = [
            "0.0.0.0:6881".parse().expect("valid"),
            "0.1.2.3:6881".parse().expect("valid"),
            "127.0.0.1:0".parse().expect("valid"),
            "224.0.0.1:6881".parse().expect("valid"),
            "[::1]:6881".parse().expect("valid"),
        ];
        assert!(matches!(
            fetcher.fetch(hash, &unroutable).await,
            FetchOutcome::NoUsablePeers
        ));
        assert_eq!(tcp.dialed(), Vec::<SocketAddr>::new());

        // 2) Deduplicates 1.2.3.4:6881 + [::ffff:1.2.3.4]:6881, filters 0.1.2.3:6881, caps at 6.
        let peers: Vec<SocketAddr> = vec![
            "0.1.2.3:6881".parse().expect("valid"),
            "1.2.3.4:6881".parse().expect("valid"),
            "[::ffff:1.2.3.4]:6881".parse().expect("valid"),
            "1.2.3.5:6881".parse().expect("valid"),
            "1.2.3.6:6881".parse().expect("valid"),
            "1.2.3.7:6881".parse().expect("valid"),
            "1.2.3.8:6881".parse().expect("valid"),
            "1.2.3.9:6881".parse().expect("valid"),
            "1.2.3.10:6881".parse().expect("valid"),
        ];
        let outcome = fetcher.fetch(hash, &peers).await;
        assert!(matches!(
            outcome,
            FetchOutcome::Failed {
                attempts: 6,
                rate_limited: 0,
                ..
            }
        ));
        assert_eq!(
            tcp.dialed(),
            vec![
                "1.2.3.4:6881".parse::<SocketAddr>().expect("valid"),
                "1.2.3.5:6881".parse::<SocketAddr>().expect("valid"),
                "1.2.3.6:6881".parse::<SocketAddr>().expect("valid"),
                "1.2.3.7:6881".parse::<SocketAddr>().expect("valid"),
                "1.2.3.8:6881".parse::<SocketAddr>().expect("valid"),
                "1.2.3.9:6881".parse::<SocketAddr>().expect("valid"),
            ]
        );
    }

    #[derive(Clone)]
    struct FakeTransportRef(Arc<FakePeerTransport>);

    impl PeerTransport for FakeTransportRef {
        type Stream = FakeStream;

        fn kind(&self) -> TransportKind {
            self.0.kind()
        }

        fn connect(
            &self,
            addr: SocketAddr,
            timeout: Duration,
        ) -> impl std::future::Future<Output = Result<Self::Stream, TransportError>> + Send
        {
            self.0.connect(addr, timeout)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn hedged_in_flight_1_vs_2_and_synchronous_loser_stream_drop() {
        let info = v1_single_info(b"hedged.bin", 256);
        let hash = sha1_dht(&info);
        let p1: SocketAddr = "10.0.0.1:6881".parse().expect("valid");
        let p2: SocketAddr = "10.0.0.2:6881".parse().expect("valid");

        // 1) hedged_peers_in_flight = 1: p1 times out at connect before p2 is dialed.
        let tcp_seq = Arc::new(FakePeerTransport::new(TransportKind::Tcp, {
            let info = info.clone();
            move |addr| {
                if addr == p1 {
                    FakeBehavior::ConnectTimeout
                } else {
                    FakeBehavior::ServeValid {
                        expected_hash: hash,
                        raw_info: info.clone(),
                    }
                }
            }
        }));
        let fetcher_seq = make_fake_fetcher(
            ConfiguredTransports::tcp_only(
                FakeTransportRef(Arc::clone(&tcp_seq)),
                Duration::from_secs(3),
            ),
            EnabledFamilies::V4Only,
            rate_limit(10.0, 10),
            1,
            6,
        );
        let seq_peers = [p1, p2];
        let seq_fut = fetcher_seq.fetch(hash, &seq_peers);
        tokio::pin!(seq_fut);
        tokio::select! {
            _ = &mut seq_fut => panic!("must wait for p1 connect timeout"),
            () = tokio::time::advance(Duration::from_secs(1)) => {}
        }
        assert_eq!(tcp_seq.dialed(), vec![p1], "p2 must wait when hedging == 1");
        tokio::time::advance(Duration::from_secs(2)).await;
        let out_seq = seq_fut.await;
        assert!(matches!(
            out_seq,
            FetchOutcome::Success { peer_addr, transport: TransportKind::Tcp, .. } if peer_addr == p2
        ));
        assert_eq!(fetcher_seq.metrics().timeouts, 1);

        // 2) hedged_peers_in_flight = 2: p1 stalls after handshake while p2 wins immediately;
        //    p1's mock stream must immediately observe synchronous EOF + BrokenPipe!
        let (eof_tx, eof_rx) = oneshot::channel();
        let eof_slot = Arc::new(Mutex::new(Some(eof_tx)));
        let tcp_hedged = Arc::new(FakePeerTransport::new(TransportKind::Tcp, {
            let info = info.clone();
            move |addr| {
                if addr == p1 {
                    FakeBehavior::StallStreamAndWatchEof {
                        expected_hash: hash,
                        eof_tx: Arc::clone(&eof_slot),
                    }
                } else {
                    FakeBehavior::ServeValid {
                        expected_hash: hash,
                        raw_info: info.clone(),
                    }
                }
            }
        }));
        let fetcher_hedged = make_fake_fetcher(
            ConfiguredTransports::tcp_only(
                FakeTransportRef(Arc::clone(&tcp_hedged)),
                Duration::from_secs(3),
            ),
            EnabledFamilies::V4Only,
            rate_limit(10.0, 10),
            2,
            6,
        );
        let out_hedged = fetcher_hedged.fetch(hash, &[p1, p2]).await;
        assert!(matches!(
            out_hedged,
            FetchOutcome::Success { peer_addr, transport: TransportKind::Tcp, .. } if peer_addr == p2
        ));
        assert!(
            eof_rx.await.expect("eof notification"),
            "losing peer 1 stream must be synchronously dropped on winner completion"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn both_mode_tcp_to_utp_fallback_with_burst_one_and_skip_on_non_refusal_errors() {
        let info = v1_single_info(b"fallback.bin", 512);
        let hash = sha1_dht(&info);
        let peer: SocketAddr = "10.0.1.1:6881".parse().expect("valid");

        // 1) TCP ConnectionRefused / ConnectionReset and PreHandshakeIo(ConnectionReset) fall back
        //    to uTP even with burst = 1!
        for tcp_mode in [
            FakeBehavior::ConnectRefused,
            FakeBehavior::ConnectReset,
            FakeBehavior::PreHandshakeReset,
        ] {
            let tcp = Arc::new(FakePeerTransport::new(TransportKind::Tcp, move |_| {
                tcp_mode.clone()
            }));
            let utp = Arc::new(FakePeerTransport::new(TransportKind::Utp, {
                let info = info.clone();
                move |_| FakeBehavior::ServeValid {
                    expected_hash: hash,
                    raw_info: info.clone(),
                }
            }));
            let fetcher = make_fake_fetcher(
                ConfiguredTransports::both(
                    FakeTransportRef(Arc::clone(&tcp)),
                    Duration::from_secs(3),
                    FakeTransportRef(Arc::clone(&utp)),
                    Duration::from_secs(3),
                ),
                EnabledFamilies::V4Only,
                rate_limit(0.1, 1), // burst = 1: single token covers TCP + uTP fallback
                2,
                6,
            );
            let out = fetcher.fetch(hash, &[peer]).await;
            assert!(matches!(
                out,
                FetchOutcome::Success { peer_addr, transport: TransportKind::Utp, .. } if peer_addr == peer
            ));
            assert_eq!(tcp.dialed().len(), 1);
            assert_eq!(utp.dialed().len(), 1);
            let snap = fetcher.metrics();
            assert_eq!(snap.tcp_attempts, 1);
            assert_eq!(snap.utp_attempts, 1);
            assert_eq!(snap.utp_success, 1);
            assert_eq!(snap.rate_limited, 0);
        }

        // 2) Silent TCP connect timeout, PreHandshakeEof, and post-handshake errors must NEVER
        //    trigger uTP fallback (utp_attempts == 0).
        let no_fallback_cases = [
            FakeBehavior::ConnectTimeout,
            FakeBehavior::PreHandshakeEof,
            FakeBehavior::PeerReject(hash),
            FakeBehavior::UnsupportedExtension(hash),
            FakeBehavior::ExtHandshakePayload {
                expected_hash: hash,
                payload: b"d1:md1:pi1ee13:metadata_sizei100ee".to_vec(), // UnsupportedUtMetadata
            },
            FakeBehavior::ExtHandshakePayload {
                expected_hash: hash,
                payload: b"d1:md11:ut_metadatai1eee".to_vec(), // MissingMetadataSize
            },
            FakeBehavior::ExtHandshakePayload {
                expected_hash: hash,
                payload: b"d1:md11:ut_metadatai1ee13:metadata_sizei99999999ee".to_vec(), // MetadataTooLarge
            },
            FakeBehavior::SendPayload {
                expected_hash: hash,
                payload: b"not-matching-hash".to_vec(), // HashMismatch
            },
            FakeBehavior::StallAfterHandshake(hash), // Post-connect session Timeout
        ];

        for behavior in no_fallback_cases {
            let tcp = Arc::new(FakePeerTransport::new(TransportKind::Tcp, move |_| {
                behavior.clone()
            }));
            let utp = Arc::new(FakePeerTransport::new(TransportKind::Utp, {
                let info = info.clone();
                move |_| FakeBehavior::ServeValid {
                    expected_hash: hash,
                    raw_info: info.clone(),
                }
            }));
            let fetcher = make_fake_fetcher(
                ConfiguredTransports::both(
                    FakeTransportRef(Arc::clone(&tcp)),
                    Duration::from_secs(3),
                    FakeTransportRef(Arc::clone(&utp)),
                    Duration::from_secs(3),
                ),
                EnabledFamilies::V4Only,
                rate_limit(10.0, 10),
                1,
                6,
            );
            let out = fetcher.fetch(hash, &[peer]).await;
            assert!(
                matches!(out, FetchOutcome::Failed { attempts: 1, .. }),
                "non-refusal error must not fall back to uTP, got {out:?}"
            );
            assert!(
                utp.dialed().is_empty(),
                "uTP must NOT be dialed after non-refusal error"
            );
            assert_eq!(fetcher.metrics().utp_attempts, 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn malicious_hash_mismatch_continues_while_verified_invalid_metainfo_short_circuits() {
        let honest_info = v1_single_info(b"honest.bin", 777);
        let honest_hash = sha1_dht(&honest_info);
        let p1: SocketAddr = "10.0.2.1:6881".parse().expect("valid");
        let p2: SocketAddr = "10.0.2.2:6881".parse().expect("valid");

        // 1) Peer 1 sends unverified garbage (HashMismatch) -> peer 2 succeeds!
        let tcp1 = Arc::new(FakePeerTransport::new(TransportKind::Tcp, {
            let honest_info = honest_info.clone();
            move |addr| {
                if addr == p1 {
                    FakeBehavior::SendPayload {
                        expected_hash: honest_hash,
                        payload: b"d12:meta versioni99e4:name2:..e".to_vec(),
                    }
                } else {
                    FakeBehavior::ServeValid {
                        expected_hash: honest_hash,
                        raw_info: honest_info.clone(),
                    }
                }
            }
        }));
        let fetcher1 = make_fake_fetcher(
            ConfiguredTransports::tcp_only(
                FakeTransportRef(Arc::clone(&tcp1)),
                Duration::from_secs(3),
            ),
            EnabledFamilies::V4Only,
            rate_limit(10.0, 10),
            1,
            6,
        );
        let out1 = fetcher1.fetch(honest_hash, &[p1, p2]).await;
        assert!(matches!(
            out1,
            FetchOutcome::Success { peer_addr, .. } if peer_addr == p2
        ));
        assert_eq!(fetcher1.metrics().hash_mismatches, 1);
        assert_eq!(fetcher1.metrics().tcp_success, 1);

        // 2) Peer 1 sends cryptographically hash-verified invalid metainfo -> short-circuits immediately!
        let bad_dict = b"d12:meta versioni99e4:name2:..e".to_vec();
        let bad_hash = sha1_dht(&bad_dict);
        let tcp2 = Arc::new(FakePeerTransport::new(TransportKind::Tcp, move |_| {
            FakeBehavior::SendPayload {
                expected_hash: bad_hash,
                payload: bad_dict.clone(),
            }
        }));
        let fetcher2 = make_fake_fetcher(
            ConfiguredTransports::tcp_only(
                FakeTransportRef(Arc::clone(&tcp2)),
                Duration::from_secs(3),
            ),
            EnabledFamilies::V4Only,
            rate_limit(10.0, 10),
            1,
            6,
        );
        let out2 = fetcher2.fetch(bad_hash, &[p1, p2]).await;
        assert!(matches!(
            out2,
            FetchOutcome::InvalidMetainfo {
                error: MetainfoError::UnsupportedMetaVersion { version: 99 },
                peer_addr,
            } if peer_addr == p1
        ));
        assert_eq!(
            tcp2.dialed(),
            vec![p1],
            "p2 must NOT be dialed after InvalidMetainfo"
        );
        assert_eq!(fetcher2.metrics().invalid_metainfo, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limited_outcome_single_transport_no_transport_and_metrics_handle() {
        let info = v1_single_info(b"rl.bin", 64);
        let hash = sha1_dht(&info);
        let p1: SocketAddr = "10.0.3.1:6881".parse().expect("valid");
        let p1_alt: SocketAddr = "10.0.3.1:6882".parse().expect("valid");
        let p1_mapped: SocketAddr = "[::ffff:10.0.3.1]:6883".parse().expect("valid");

        let utp = Arc::new(FakePeerTransport::new(TransportKind::Utp, |_| {
            FakeBehavior::ConnectRefused
        }));
        let fetcher = make_fake_fetcher(
            ConfiguredTransports::utp_only(
                FakeTransportRef(Arc::clone(&utp)),
                Duration::from_secs(3),
            ),
            EnabledFamilies::DualStack,
            rate_limit(0.01, 1), // burst = 1 per IP
            2,
            6,
        );
        let metrics_handle = fetcher.metrics_handle();

        // First fetch consumes the burst=1 token for 10.0.3.1 on p1 and skips p1_alt & p1_mapped.
        let out1 = fetcher.fetch(hash, &[p1, p1_alt, p1_mapped]).await;
        assert!(matches!(
            out1,
            FetchOutcome::Failed {
                attempts: 1,
                rate_limited: 2,
                ..
            }
        ));

        // Second fetch immediately on the same IP has 0 attempts and all rate-limited -> RateLimited!
        let out2 = fetcher.fetch(hash, &[p1, p1_alt]).await;
        assert!(matches!(
            out2,
            FetchOutcome::RateLimited { skipped_peers: 2 }
        ));
        assert_eq!(metrics_handle.snapshot(), fetcher.metrics());
        assert_eq!(fetcher.metrics().utp_attempts, 1);
        assert_eq!(fetcher.metrics().rate_limited, 4);
    }

    #[tokio::test]
    async fn live_from_config_smoke_and_end_to_end_tcp_utp_loopback_fetch() {
        // 1) LiveMetadataFetcher::from_config smoke checks across TcpOnly, UtpOnly, Both.
        for cfg_text in [
            "metainfo { disable_utp: true }",
            "metainfo { disable_tcp: true }",
            "",
        ] {
            let loaded = load_from_str(cfg_text).expect("valid config");
            let fetcher = LiveMetadataFetcher::from_config(&loaded.config).expect("bind live");
            let pid = (fetcher.inner.peer_id_gen)();
            assert_eq!(&pid.as_bytes()[..8], b"-BI0001-");
        }

        // 2) End-to-end loopback fetch: peer 1 serves over real TCP; peer 2 is closed TCP + real uTP!
        let raw_info = v1_single_info(b"loopback.bin", 2048);
        let expected_hash = sha1_dht(&raw_info);

        // Serve over real TCP loopback.
        let tcp_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tcp");
        let tcp_addr = tcp_listener.local_addr().expect("tcp addr");
        let info_tcp = raw_info.clone();
        let tcp_srv = tokio::spawn(async move {
            let (mut s, _) = tcp_listener.accept().await.expect("accept tcp");
            serve_real_peer(&mut s, expected_hash, &info_tcp).await;
        });

        let live_tcp = LiveMetadataFetcher::new(MetadataFetcherConfig {
            transports: ConfiguredTransports::both(
                TcpPeerTransport::new(EnabledFamilies::V4Only),
                // Windows loopback TCP retries SYNs to a closed port for ~2.05s before returning
                // WSAECONNREFUSED; give TCP headroom so the fallback path exercises real refusal.
                Duration::from_secs(5),
                UtpPeerTransport::bind(EnabledFamilies::V4Only).expect("bind utp"),
                Duration::from_secs(2),
            ),
            enabled_families: EnabledFamilies::V4Only,
            rate_limit: rate_limit(50.0, 10),
            max_metadata_size: nz(1024 * 1024),
            fetch_timeout: Duration::from_secs(10),
            hedged_peers_in_flight: nz(1),
            max_peers_per_torrent: nz(6),
            parse_opts: ParseOptions::default(),
            peer_id_gen: Arc::new(random_peer_id),
        });
        let out_tcp = live_tcp.fetch(expected_hash, &[tcp_addr]).await;
        assert!(
            matches!(
                out_tcp,
                FetchOutcome::Success {
                    transport: TransportKind::Tcp,
                    ..
                }
            ),
            "expected TCP loopback success, got {out_tcp:?}"
        );
        tcp_srv.await.expect("tcp srv");

        // Serve over real uTP loopback (with TCP port closed -> ECONNREFUSED fallback to uTP).
        let srv_token = CancellationToken::new();
        let _srv_guard = srv_token.clone().drop_guard();
        let utp_srv_sock = UtpSocketUdp::new_udp_with_opts(
            "127.0.0.1:0".parse().expect("v4"),
            SocketOpts {
                cancellation_token: srv_token.clone(),
                dont_wait_for_lastack: true,
                ..SocketOpts::default()
            },
            UtpSocketUdpOpts::default(),
        )
        .await
        .expect("bind utp srv");
        let utp_addr = utp_srv_sock.bind_addr();
        let info_utp = raw_info.clone();
        let utp_srv = tokio::spawn(async move {
            let mut s = utp_srv_sock.accept().await.expect("accept utp");
            serve_real_peer(&mut s, expected_hash, &info_utp).await;
        });

        let out_utp = live_tcp.fetch(expected_hash, &[utp_addr]).await;
        assert!(
            matches!(
                out_utp,
                FetchOutcome::Success {
                    transport: TransportKind::Utp,
                    ..
                }
            ),
            "expected uTP loopback fallback success, got {out_utp:?}"
        );
        let snap = live_tcp.metrics();
        assert_eq!(snap.tcp_success, 1);
        assert_eq!(snap.utp_success, 1);
        utp_srv.await.expect("utp srv");
    }

    async fn serve_real_peer<S>(stream: &mut S, expected_hash: DhtHash, raw_info: &[u8])
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let mut hs_buf = [0u8; HANDSHAKE_LEN];
        stream.read_exact(&mut hs_buf).await.expect("hs");
        let hs = decode_handshake(&hs_buf).expect("valid hs");
        assert_eq!(hs.info_hash, expected_hash);

        stream
            .write_all(&encode_handshake(
                ReservedBits::LTEP | ReservedBits::V2,
                expected_hash,
                NodeId::new([0x77; 20]),
            ))
            .await
            .expect("write hs");

        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await.expect("ext hs len");
        let len = usize::try_from(u32::from_be_bytes(len_buf)).expect("fits");
        let mut ext_hs_buf = vec![0u8; len];
        stream.read_exact(&mut ext_hs_buf).await.expect("ext hs");

        let ext_payload = format!(
            "d1:md11:ut_metadatai1ee13:metadata_sizei{}ee",
            raw_info.len()
        );
        stream
            .write_all(&encode_bep10_frame(0, ext_payload.as_bytes()).expect("frame"))
            .await
            .expect("write ext hs");

        stream.read_exact(&mut len_buf).await.expect("req len");
        let req_len = usize::try_from(u32::from_be_bytes(len_buf)).expect("fits");
        let mut req_buf = vec![0u8; req_len];
        stream.read_exact(&mut req_buf).await.expect("req");

        let data = encode_ut_metadata_data_payload(0, nz(raw_info.len()), raw_info);
        stream
            .write_all(&encode_bep10_frame(1, &data).expect("frame"))
            .await
            .expect("write data");
        let _ = stream.flush().await;
        // Keep stream open briefly until client closes or reads.
        let mut sink = [0u8; 8];
        let _ = stream.read(&mut sink).await;
    }

    #[tokio::test]
    async fn metrics_record_v4_v6_attempts_success_and_exhaustive_error_categories() {
        use bt_protocol::bencode::BencodeError;

        let raw_info = v1_single_info(b"metrics_v4_v6.bin", 512);
        let expected_hash = sha1_dht(&raw_info);

        let p_v4_fail: SocketAddr = "10.1.0.1:6881".parse().expect("v4 fail");
        let p_v4_mapped_ok: SocketAddr = "[::ffff:10.1.0.2]:6881".parse().expect("v4 mapped");
        let p_v6_ok: SocketAddr = "[2001:db8::1]:6881".parse().expect("v6 ok");

        let info_for_handler = raw_info.clone();
        let tcp = Arc::new(FakePeerTransport::new(TransportKind::Tcp, move |addr| {
            if addr == p_v4_fail {
                FakeBehavior::ConnectRefused
            } else {
                FakeBehavior::ServeValid {
                    expected_hash,
                    raw_info: info_for_handler.clone(),
                }
            }
        }));
        let fetcher = make_fake_fetcher(
            ConfiguredTransports::tcp_only(
                FakeTransportRef(Arc::clone(&tcp)),
                Duration::from_secs(2),
            ),
            EnabledFamilies::DualStack,
            rate_limit(50.0, 20),
            1,
            6,
        );

        assert!(matches!(
            fetcher
                .fetch(expected_hash, &[p_v4_fail, p_v4_mapped_ok])
                .await,
            FetchOutcome::Success { .. }
        ));
        assert!(matches!(
            fetcher.fetch(expected_hash, &[p_v6_ok]).await,
            FetchOutcome::Success { .. }
        ));

        let snap = fetcher.metrics();
        assert_eq!(snap.v4_attempts, 2);
        assert_eq!(snap.v4_success, 1);
        assert_eq!(snap.v6_attempts, 1);
        assert_eq!(snap.v6_success, 1);
        assert_eq!(snap.connect_errors, 1);

        // Verify exhaustive error classification across every category.
        let io_err = || io::Error::new(io::ErrorKind::ConnectionReset, "reset");
        let dummy_addr: SocketAddr = "10.0.0.1:6881".parse().expect("addr");

        // No-op pre-dial filters
        fetcher.record_error(&FetchError::Transport(TransportError::InvalidPeerAddr(
            dummy_addr,
        )));
        fetcher.record_error(&FetchError::Transport(
            TransportError::AddressFamilyDisabled(dummy_addr),
        ));

        // Timeouts (+2 -> total 2)
        fetcher.record_error(&FetchError::Transport(TransportError::Timeout));
        fetcher.record_error(&FetchError::Timeout);

        // Connect errors (+3 -> total 4 with the 1 from fetch above)
        fetcher.record_error(&FetchError::Transport(TransportError::Connect(io_err())));
        fetcher.record_error(&FetchError::Transport(TransportError::Utp(
            "utp".to_owned(),
        )));
        fetcher.record_error(&FetchError::Transport(TransportError::Bind(io_err())));

        // Handshake errors (+4)
        fetcher.record_error(&FetchError::PreHandshakeIo(io_err()));
        fetcher.record_error(&FetchError::HandshakeMismatch);
        fetcher.record_error(&FetchError::UnsupportedExtension);
        fetcher.record_error(&FetchError::Wire(WireError::InvalidHandshakeHeader));

        // Missing metadata (+6)
        fetcher.record_error(&FetchError::Wire(WireError::UnsupportedUtMetadata));
        fetcher.record_error(&FetchError::Wire(WireError::InvalidUtMetadataId));
        fetcher.record_error(&FetchError::Wire(WireError::MissingMetadataSize));
        fetcher.record_error(&FetchError::Wire(WireError::InvalidMetadataSize));
        fetcher.record_error(&FetchError::Wire(WireError::MetadataTooLarge {
            size: 100,
            max: 50,
        }));
        fetcher.record_error(&FetchError::Assembler(AssemblerError::ExceedsMaxSize {
            requested: 100,
            max: 50,
        }));

        // Peer reject, hash mismatch, invalid metainfo (+1 each)
        fetcher.record_error(&FetchError::PeerRejected);
        fetcher.record_error(&FetchError::HashMismatch);
        fetcher.record_error(&FetchError::InvalidMetainfo(
            MetainfoError::UnsupportedMetaVersion { version: 99 },
        ));

        // Protocol errors (+8 representative variants covering Io, Frame, Wire, Assembler)
        fetcher.record_error(&FetchError::PostHandshakeIo(io_err()));
        fetcher.record_error(&FetchError::MalformedFrame);
        fetcher.record_error(&FetchError::FrameTooLarge);
        fetcher.record_error(&FetchError::TooManyIgnoredFrames);
        fetcher.record_error(&FetchError::DuplicateExtHandshake);
        fetcher.record_error(&FetchError::UnexpectedMetadataBeforeHandshake);
        fetcher.record_error(&FetchError::Wire(WireError::Bencode(
            BencodeError::TrailingBytes { remaining: 1 },
        )));
        fetcher.record_error(&FetchError::Assembler(AssemblerError::AlreadyComplete));

        let final_snap = fetcher.metrics();
        assert_eq!(final_snap.timeouts, 2);
        assert_eq!(final_snap.connect_errors, 4);
        assert_eq!(final_snap.handshake_errors, 4);
        assert_eq!(final_snap.missing_metadata, 6);
        assert_eq!(final_snap.peer_rejects, 1);
        assert_eq!(final_snap.hash_mismatches, 1);
        assert_eq!(final_snap.invalid_metainfo, 1);
        assert_eq!(final_snap.protocol_errors, 8);
    }

    #[tokio::test(start_paused = true)]
    async fn reachability_cache_suppresses_after_two_timeouts_backfills_and_expires_after_300s() {
        let info = v1_single_info(b"reachability.bin", 512);
        let hash = sha1_dht(&info);
        let dead_peer: SocketAddr = "10.9.0.1:6881".parse().expect("valid");
        let fresh_peer: SocketAddr = "10.9.0.2:6881".parse().expect("valid");

        let tcp = Arc::new(FakePeerTransport::new(TransportKind::Tcp, {
            let info = info.clone();
            move |addr| {
                if addr == dead_peer {
                    FakeBehavior::ConnectTimeout
                } else {
                    FakeBehavior::ServeValid {
                        expected_hash: hash,
                        raw_info: info.clone(),
                    }
                }
            }
        }));
        let fetcher = make_fake_fetcher(
            ConfiguredTransports::tcp_only(
                FakeTransportRef(Arc::clone(&tcp)),
                Duration::from_secs(3),
            ),
            EnabledFamilies::V4Only,
            rate_limit(50.0, 50),
            1,
            1, // max_peers_per_torrent = 1 so backfill is directly observable!
        );

        // Two consecutive connect timeouts on dead_peer suppress it.
        for _ in 0..2 {
            let out = fetcher.fetch(hash, &[dead_peer]).await;
            assert!(matches!(
                out,
                FetchOutcome::Failed {
                    attempts: 1,
                    last_error: FetchError::Transport(TransportError::Timeout),
                    ..
                }
            ));
        }
        assert_eq!(fetcher.metrics().tcp_attempts, 2);

        // All-suppressed list returns NoUsablePeers without dialing!
        assert!(matches!(
            fetcher.fetch(hash, &[dead_peer]).await,
            FetchOutcome::NoUsablePeers
        ));
        assert_eq!(fetcher.metrics().tcp_attempts, 2);

        // With dead_peer suppressed, fresh_peer (at index 1) backfills max_peers_per_torrent = 1!
        let out_backfill = fetcher.fetch(hash, &[dead_peer, fresh_peer]).await;
        assert!(matches!(
            out_backfill,
            FetchOutcome::Success { peer_addr, .. } if peer_addr == fresh_peer
        ));
        assert_eq!(fetcher.metrics().tcp_attempts, 3);

        // Advancing 299s keeps dead_peer suppressed; advancing past 300s re-enables it!
        tokio::time::advance(Duration::from_secs(299)).await;
        assert!(matches!(
            fetcher.fetch(hash, &[dead_peer]).await,
            FetchOutcome::NoUsablePeers
        ));
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(matches!(
            fetcher.fetch(hash, &[dead_peer]).await,
            FetchOutcome::Failed {
                attempts: 1,
                last_error: FetchError::Transport(TransportError::Timeout),
                ..
            }
        ));
        assert_eq!(fetcher.metrics().tcp_attempts, 4);
    }

    #[tokio::test(start_paused = true)]
    async fn reachability_cache_resets_on_reachable_error_and_ignores_connection_refused() {
        let hash = DhtHash::new([0x42; 20]);
        let peer_a: SocketAddr = "10.9.1.1:6881".parse().expect("valid");
        let peer_b: SocketAddr = "10.9.1.2:6881".parse().expect("valid");

        // 1) 1st timeout -> PeerRejected (reachable) resets streak -> next timeout does NOT suppress,
        //    and only a 2nd consecutive timeout suppresses.
        let tcp_mode_a = Arc::new(Mutex::new(FakeBehavior::ConnectTimeout));
        let tcp_a = Arc::new(FakePeerTransport::new(TransportKind::Tcp, {
            let mode = Arc::clone(&tcp_mode_a);
            move |_| mode.lock().expect("lock").clone()
        }));
        let fetcher_a = make_fake_fetcher(
            ConfiguredTransports::tcp_only(
                FakeTransportRef(Arc::clone(&tcp_a)),
                Duration::from_secs(3),
            ),
            EnabledFamilies::V4Only,
            rate_limit(50.0, 50),
            1,
            6,
        );
        assert!(matches!(
            fetcher_a.fetch(hash, &[peer_a]).await,
            FetchOutcome::Failed { attempts: 1, .. }
        ));
        *tcp_mode_a.lock().expect("lock") = FakeBehavior::PeerReject(hash);
        assert!(matches!(
            fetcher_a.fetch(hash, &[peer_a]).await,
            FetchOutcome::Failed {
                attempts: 1,
                last_error: FetchError::PeerRejected,
                ..
            }
        ));
        *tcp_mode_a.lock().expect("lock") = FakeBehavior::ConnectTimeout;
        assert!(matches!(
            fetcher_a.fetch(hash, &[peer_a]).await,
            FetchOutcome::Failed { attempts: 1, .. }
        ));
        assert!(matches!(
            fetcher_a.fetch(hash, &[peer_a]).await,
            FetchOutcome::Failed { attempts: 1, .. }
        ));
        assert!(matches!(
            fetcher_a.fetch(hash, &[peer_a]).await,
            FetchOutcome::NoUsablePeers
        ));

        // 2) ConnectionRefused alone never suppresses even after repeated failures.
        let tcp_b = Arc::new(FakePeerTransport::new(TransportKind::Tcp, |_| {
            FakeBehavior::ConnectRefused
        }));
        let fetcher_b = make_fake_fetcher(
            ConfiguredTransports::tcp_only(
                FakeTransportRef(Arc::clone(&tcp_b)),
                Duration::from_secs(3),
            ),
            EnabledFamilies::V4Only,
            rate_limit(50.0, 50),
            1,
            6,
        );
        for _ in 0..4 {
            assert!(matches!(
                fetcher_b.fetch(hash, &[peer_b]).await,
                FetchOutcome::Failed { attempts: 1, .. }
            ));
        }
        assert_eq!(fetcher_b.metrics().tcp_attempts, 4);
    }

    #[tokio::test(start_paused = true)]
    async fn reachability_cache_both_mode_utp_fallback_timeout_suppresses() {
        let hash = DhtHash::new([0x43; 20]);
        let peer_c: SocketAddr = "10.9.1.3:6881".parse().expect("valid");

        let tcp_c = Arc::new(FakePeerTransport::new(TransportKind::Tcp, |_| {
            FakeBehavior::ConnectRefused
        }));
        let utp_c = Arc::new(FakePeerTransport::new(TransportKind::Utp, |_| {
            FakeBehavior::ConnectTimeout
        }));
        let fetcher_c = make_fake_fetcher(
            ConfiguredTransports::both(
                FakeTransportRef(Arc::clone(&tcp_c)),
                Duration::from_secs(3),
                FakeTransportRef(Arc::clone(&utp_c)),
                Duration::from_secs(3),
            ),
            EnabledFamilies::V4Only,
            rate_limit(50.0, 50),
            1,
            6,
        );
        for _ in 0..2 {
            assert!(matches!(
                fetcher_c.fetch(hash, &[peer_c]).await,
                FetchOutcome::Failed {
                    attempts: 1,
                    last_error: FetchError::Transport(TransportError::Timeout),
                    ..
                }
            ));
        }
        assert_eq!(fetcher_c.metrics().tcp_attempts, 2);
        assert_eq!(fetcher_c.metrics().utp_attempts, 2);
        assert!(matches!(
            fetcher_c.fetch(hash, &[peer_c]).await,
            FetchOutcome::NoUsablePeers
        ));
        assert_eq!(fetcher_c.metrics().tcp_attempts, 2);
        assert_eq!(fetcher_c.metrics().utp_attempts, 2);
    }
}
