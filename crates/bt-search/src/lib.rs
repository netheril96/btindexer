#![forbid(unsafe_code)]
//! Boolean substring query parsing, Kleene 3-valued pre-evaluation, and streaming search for `btindexer`.

pub mod engine;
pub mod error;
pub mod eval;
pub mod linear;
pub mod query;

pub use engine::{
    LiveStatsLookup, MetadataChunkSource, MetadataSourceFactory, NoStatsLookup,
    SEARCH_CHANNEL_CAPACITY, SearchEngine, SearchFuture, SearchHit, SearchRequest, SearchStream,
    SqliteSourceFactory, StatsLookup,
};
pub use error::{QueryError, SearchError};
pub use eval::{FileListPresence, Tribool};
pub use linear::LinearScanEngine;
pub use query::{MAX_QUERY_BYTES, MAX_QUERY_DEPTH, MAX_QUERY_TERMS, ParsedQuery};
