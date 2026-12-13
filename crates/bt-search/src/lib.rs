#![forbid(unsafe_code)]
//! Boolean substring query parsing and Kleene 3-valued pre-evaluation for `btindexer`.

pub mod error;
pub mod eval;
pub mod query;

pub use error::QueryError;
pub use eval::{FileListPresence, Tribool};
pub use query::{MAX_QUERY_BYTES, MAX_QUERY_DEPTH, MAX_QUERY_TERMS, ParsedQuery};
