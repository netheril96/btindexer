//! Error types for BEP 9 / BEP 10 metadata assembly, transport dialing, and fetching.

use std::net::SocketAddr;

use bt_protocol::metainfo::MetainfoError;
use bt_protocol::wire::WireError;

/// Errors returned by [`crate::MetadataAssembler`] during construction or piece insertion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AssemblerError {
    /// Advertised `metadata_size` exceeded the configured ceiling or
    /// [`crate::HARD_MAX_METADATA_SIZE`].
    #[error("metadata_size {requested} exceeds maximum allowed {max}")]
    ExceedsMaxSize {
        /// Requested metadata size in bytes.
        requested: usize,
        /// Effective maximum metadata size in bytes.
        max: usize,
    },
    /// Attempted to insert a piece after assembly had already completed.
    #[error("metadata assembly is already complete")]
    AlreadyComplete,
    /// Piece index or byte length violated BEP 9 piece bounds.
    #[error("invalid metadata piece: {0}")]
    InvalidPiece(#[from] WireError),
}

/// Errors returned when validating peer endpoints or establishing TCP/uTP connections.
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    /// Peer address is non-dialable (port 0, unspecified, `0.0.0.0/8`, multicast, or broadcast).
    #[error("invalid or non-dialable peer address {0}")]
    InvalidPeerAddr(SocketAddr),
    /// Peer IP family is disabled by the transport configuration.
    #[error("address family disabled for peer {0}")]
    AddressFamilyDisabled(SocketAddr),
    /// Connection attempt exceeded the configured connect timeout.
    #[error("transport connect timed out")]
    Timeout,
    /// Underlying TCP/socket connect or option configuration failed.
    #[error("transport connect error: {0}")]
    Connect(#[source] std::io::Error),
    /// Binding an outbound uTP UDP socket failed.
    #[error("transport bind error: {0}")]
    Bind(#[source] std::io::Error),
    /// uTP transport or handshake failed.
    #[error("uTP transport error: {0}")]
    Utp(String),
}

/// Errors returned by [`crate::fetch_metadata_over_stream`] and transport-backed peer fetches.
#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    /// Transport connection or validation failed before the `BitTorrent` session started.
    #[error("transport error: {0}")]
    Transport(#[from] TransportError),
    /// Stream I/O error before completing the 68-byte `BitTorrent` handshake.
    #[error("pre-handshake I/O error: {0}")]
    PreHandshakeIo(#[source] std::io::Error),
    /// Stream I/O error after the 68-byte `BitTorrent` handshake succeeded.
    #[error("post-handshake I/O error: {0}")]
    PostHandshakeIo(#[source] std::io::Error),
    /// Pre-handshake exchange exceeded `min(fetch_timeout,` [`crate::DEFAULT_HANDSHAKE_TIMEOUT`]`)`
    /// or the overall metadata exchange exceeded `fetch_timeout`.
    #[error("metadata fetch timed out")]
    Timeout,
    /// Remote handshake `info_hash` did not match the expected DHT hash.
    #[error("remote handshake info_hash mismatch")]
    HandshakeMismatch,
    /// Remote peer did not advertise the BEP 10 LTEP extension bit.
    #[error("remote peer does not support BEP 10 LTEP extension")]
    UnsupportedExtension,
    /// BEP 10 frame had invalid framing (e.g., `len == 1` with `msg_id == 20`).
    #[error("malformed BEP 10 extended frame")]
    MalformedFrame,
    /// Peer frame exceeded [`crate::MAX_EXT_MESSAGE_BYTES`] or [`crate::MAX_IGNORED_FRAME_BYTES`].
    #[error("peer frame exceeded maximum allowed size")]
    FrameTooLarge,
    /// Peer sent more than [`crate::MAX_NON_METADATA_MESSAGES`] non-progress frames.
    #[error("peer exceeded maximum non-progress frame limit")]
    TooManyIgnoredFrames,
    /// Peer sent a second BEP 10 extended handshake (`ext_id == 0`).
    #[error("duplicate BEP 10 extended handshake")]
    DuplicateExtHandshake,
    /// Peer sent a `ut_metadata` message before completing the BEP 10 extended handshake.
    #[error("received ut_metadata message before extended handshake")]
    UnexpectedMetadataBeforeHandshake,
    /// Peer explicitly rejected a `ut_metadata` piece request (`msg_type == 2`).
    #[error("peer rejected metadata request")]
    PeerRejected,
    /// Wire protocol decoding or BEP 9/10 validation failed.
    #[error("wire protocol error: {0}")]
    Wire(#[from] WireError),
    /// Piece assembly bounds or invariant check failed.
    #[error("metadata assembler error: {0}")]
    Assembler(#[from] AssemblerError),
    /// Assembled `info` bytes did not match `expected_dht_hash` (SHA-1 or truncated SHA-256).
    #[error("assembled metadata failed cryptographic hash verification")]
    HashMismatch,
    /// Cryptographically hash-verified `info` dictionary failed structural or policy validation.
    #[error("hash-verified metainfo is structurally invalid: {0}")]
    InvalidMetainfo(#[source] MetainfoError),
}

impl FetchError {
    /// Returns `true` only when TCP was actively refused or reset (`Transport(Connect)` with
    /// `ConnectionRefused` / `ConnectionReset`, or `PreHandshakeIo` with `ConnectionReset`),
    /// indicating a live peer eligible for uTP fallback without paying an extra timeout on
    /// silent TCP connect timeouts.
    #[must_use]
    pub fn allows_utp_fallback(&self) -> bool {
        match self {
            Self::Transport(TransportError::Connect(err)) => matches!(
                err.kind(),
                std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::ConnectionReset
            ),
            Self::PreHandshakeIo(err) => {
                matches!(err.kind(), std::io::ErrorKind::ConnectionReset)
            }
            Self::Transport(
                TransportError::Timeout
                | TransportError::InvalidPeerAddr(_)
                | TransportError::AddressFamilyDisabled(_)
                | TransportError::Bind(_)
                | TransportError::Utp(_),
            )
            | Self::PostHandshakeIo(_)
            | Self::Timeout
            | Self::HandshakeMismatch
            | Self::UnsupportedExtension
            | Self::MalformedFrame
            | Self::FrameTooLarge
            | Self::TooManyIgnoredFrames
            | Self::DuplicateExtHandshake
            | Self::UnexpectedMetadataBeforeHandshake
            | Self::PeerRejected
            | Self::Wire(_)
            | Self::Assembler(_)
            | Self::HashMismatch
            | Self::InvalidMetainfo(_) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::*;

    #[test]
    fn allows_utp_fallback_distinguishes_dial_io_vs_permanent_and_post_handshake_errors() {
        let addr: SocketAddr = "127.0.0.1:6881".parse().expect("valid addr");
        let io_err = |kind: io::ErrorKind| io::Error::new(kind, "test io error");

        // Selective uTP fallback triggers ONLY on active TCP refusal / reset.
        assert!(
            FetchError::Transport(TransportError::Connect(io_err(
                io::ErrorKind::ConnectionRefused
            )))
            .allows_utp_fallback()
        );
        assert!(
            FetchError::Transport(TransportError::Connect(io_err(
                io::ErrorKind::ConnectionReset
            )))
            .allows_utp_fallback()
        );
        assert!(
            FetchError::PreHandshakeIo(io_err(io::ErrorKind::ConnectionReset))
                .allows_utp_fallback()
        );

        // Silent connect timeouts, unreachable errors, EOF/BrokenPipe, and all non-refusal errors
        // must NOT trigger uTP fallback.
        assert!(!FetchError::Transport(TransportError::Timeout).allows_utp_fallback());
        assert!(
            !FetchError::Transport(TransportError::Connect(io_err(io::ErrorKind::TimedOut)))
                .allows_utp_fallback()
        );
        assert!(
            !FetchError::Transport(TransportError::Connect(io_err(
                io::ErrorKind::HostUnreachable
            )))
            .allows_utp_fallback()
        );
        assert!(
            !FetchError::Transport(TransportError::Connect(io_err(
                io::ErrorKind::NetworkUnreachable
            )))
            .allows_utp_fallback()
        );
        assert!(
            !FetchError::PreHandshakeIo(io_err(io::ErrorKind::UnexpectedEof)).allows_utp_fallback()
        );
        assert!(
            !FetchError::PreHandshakeIo(io_err(io::ErrorKind::BrokenPipe)).allows_utp_fallback()
        );
        assert!(
            !FetchError::PreHandshakeIo(io_err(io::ErrorKind::ConnectionRefused))
                .allows_utp_fallback()
        );

        assert!(
            !FetchError::Transport(TransportError::InvalidPeerAddr(addr)).allows_utp_fallback()
        );
        assert!(
            !FetchError::Transport(TransportError::AddressFamilyDisabled(addr))
                .allows_utp_fallback()
        );
        assert!(
            !FetchError::Transport(TransportError::Bind(io_err(io::ErrorKind::AddrInUse)))
                .allows_utp_fallback()
        );
        assert!(
            !FetchError::Transport(TransportError::Utp("utp error".to_owned()))
                .allows_utp_fallback()
        );
        assert!(
            !FetchError::PostHandshakeIo(io_err(io::ErrorKind::ConnectionReset))
                .allows_utp_fallback()
        );
        assert!(!FetchError::Timeout.allows_utp_fallback());
        assert!(!FetchError::HandshakeMismatch.allows_utp_fallback());
        assert!(!FetchError::UnsupportedExtension.allows_utp_fallback());
        assert!(!FetchError::MalformedFrame.allows_utp_fallback());
        assert!(!FetchError::FrameTooLarge.allows_utp_fallback());
        assert!(!FetchError::TooManyIgnoredFrames.allows_utp_fallback());
        assert!(!FetchError::DuplicateExtHandshake.allows_utp_fallback());
        assert!(!FetchError::UnexpectedMetadataBeforeHandshake.allows_utp_fallback());
        assert!(!FetchError::PeerRejected.allows_utp_fallback());
        assert!(!FetchError::Wire(WireError::InvalidHandshakeHeader).allows_utp_fallback());
        assert!(!FetchError::Assembler(AssemblerError::AlreadyComplete).allows_utp_fallback());
        assert!(!FetchError::HashMismatch.allows_utp_fallback());
        assert!(
            !FetchError::InvalidMetainfo(MetainfoError::UnsupportedMetaVersion { version: 99 })
                .allows_utp_fallback()
        );
    }
}
