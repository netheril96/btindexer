#![forbid(unsafe_code)]
//! BEP 9 / BEP 10 metadata assembly and per-IP rate limiting primitives.

pub mod assembler;
pub mod error;
pub mod limiter;

pub use assembler::{AssembleOutcome, HARD_MAX_METADATA_SIZE, MetadataAssembler};
pub use error::AssemblerError;
pub use limiter::{DEFAULT_MAX_IP_ENTRIES, PerIpLimiter};
