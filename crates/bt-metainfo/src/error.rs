//! Error types for BEP 9 / BEP 10 metadata assembly and fetching.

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
