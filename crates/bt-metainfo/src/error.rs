//! Error types for BEP 9 / BEP 10 metadata assembly and fetching.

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

/// Errors returned by [`crate::fetch_metadata_over_stream`] during a peer metadata session.
#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    /// Stream I/O error before completing the 68-byte `BitTorrent` handshake.
    #[error("pre-handshake I/O error: {0}")]
    PreHandshakeIo(#[source] std::io::Error),
    /// Stream I/O error after the 68-byte `BitTorrent` handshake succeeded.
    #[error("post-handshake I/O error: {0}")]
    PostHandshakeIo(#[source] std::io::Error),
    /// Entire metadata exchange exceeded `fetch_timeout`.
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
    /// Returns `true` only when the peer failed prior to completing the `BitTorrent` handshake,
    /// indicating a transport/reachability issue eligible for uTP fallback.
    #[must_use]
    pub const fn allows_utp_fallback(&self) -> bool {
        match self {
            Self::PreHandshakeIo(_) => true,
            Self::PostHandshakeIo(_)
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
