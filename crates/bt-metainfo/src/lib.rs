#![forbid(unsafe_code)]
//! BEP 9 / BEP 10 metadata assembly, wire session exchange, and per-IP rate limiting.

pub mod assembler;
pub mod error;
pub mod limiter;
pub mod session;

pub use assembler::{AssembleOutcome, HARD_MAX_METADATA_SIZE, MetadataAssembler};
pub use error::{AssemblerError, FetchError};
pub use limiter::{DEFAULT_MAX_IP_ENTRIES, PerIpLimiter};
pub use session::{
    LOCAL_UT_METADATA_ID, MAX_EXT_MESSAGE_BYTES, MAX_IGNORED_FRAME_BYTES,
    MAX_NON_METADATA_MESSAGES, MAX_PIPELINED_REQUESTS, fetch_metadata_over_stream,
};
