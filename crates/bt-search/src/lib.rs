#![forbid(unsafe_code)]
//! Boolean substring query parsing, Kleene 3-valued pre-evaluation, and streaming search for `btindexer`.

pub mod engine;
pub mod error;
pub mod eval;
pub mod index;
pub mod indexer;
pub mod linear;
pub mod query;
pub mod query_compiler;
pub mod tantivy_engine;
pub mod tokenizer;

pub use engine::{
    LiveStatsLookup, MetadataBatchFactory, MetadataBatchFetcher, MetadataChunkSource,
    MetadataSourceFactory, NoStatsLookup, SEARCH_CHANNEL_CAPACITY, SearchEngine, SearchFuture,
    SearchHit, SearchMode, SearchRequest, SearchStream, SqliteSourceFactory, StatsLookup,
};
pub use error::{QueryError, SearchError};
pub use eval::{FileListPresence, LinearQuery, Tribool};
pub use index::{
    CURRENT_SCHEMA_VERSION, IndexCommitPayload, SearchIndexLock, SearchIndexReader,
    SearchIndexStatsSnapshot, SearchIndexWriter, build_schema, validate_search_rebuild_paths,
};
pub use indexer::{
    RebuildSearchMode, RebuildSearchStats, SearchIndexMetrics, SearchIndexMetricsSnapshot,
    SearchIndexSource, SearchIndexerHandle, SearchIndexerTask, StepOutcome, rebuild_search_index,
};
pub use linear::LinearScanEngine;
pub use query::{
    BoostWeight, MAX_EFFECTIVE_BOOST, MAX_NEAR_SLOP, MAX_QUERY_BOOST, MAX_QUERY_BYTES,
    MAX_QUERY_DEPTH, MAX_QUERY_TERMS, NearTermAst, ParsedQuery, QueryAstNode, QueryField,
};
pub use query_compiler::{MAX_COMPILED_CLAUSES, SearchFields, compile_query};
pub use tantivy_engine::{CompositeSearchEngine, TantivySearchEngine};
pub use tokenizer::{
    CURRENT_TOKENIZER_VERSION, EmittedToken, FILE_COMPONENT_POSITION_GAP, TokenizeMode,
    TokenizerConfig, build_pre_tokenized_files, build_pre_tokenized_name, normalize_text,
    tokenize_query_term, tokenize_text,
};
