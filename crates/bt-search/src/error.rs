//! Error types for `bt-search` query parsing and search execution.

use std::path::PathBuf;

use bt_store::{StoreError, TorrentId};

/// Structured error returned when parsing a boolean substring search query fails.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueryError {
    /// Query byte length exceeded [`crate::MAX_QUERY_BYTES`].
    #[error("query exceeds maximum length of {max} bytes (got {len} bytes)")]
    QueryTooLong {
        /// Actual byte length of the raw query.
        len: usize,
        /// Configured hard maximum byte length.
        max: usize,
    },

    /// Query was empty or contained only whitespace.
    #[error("query must not be empty")]
    EmptyQuery,

    /// Query contained NUL or a disallowed ASCII control character.
    #[error("invalid control character {ch:?} at byte offset {offset}")]
    InvalidCharacter {
        /// Disallowed character encountered.
        ch: char,
        /// Byte offset of the character in the input query.
        offset: usize,
    },

    /// Double quote `"` appeared in a disallowed position or was followed by an invalid character.
    #[error("unexpected double quote at byte offset {offset}")]
    UnexpectedQuote {
        /// Byte offset of the unexpected quote or invalid adjacent character.
        offset: usize,
    },

    /// Quoted phrase was missing its closing `"`.
    #[error("unclosed double quote starting at byte offset {offset}")]
    UnclosedQuote {
        /// Byte offset of the opening `"`.
        offset: usize,
    },

    /// Quoted phrase `""` was empty.
    #[error("empty quoted term at byte offset {offset}")]
    EmptyQuotedTerm {
        /// Byte offset of the opening `"` of `""`.
        offset: usize,
    },

    /// Quoted phrase contained an unsupported backslash escape or trailing `\`.
    #[error("invalid escape sequence at byte offset {offset}")]
    InvalidEscape {
        /// Character following `\` if present, or `None` for a trailing `\`.
        escape: Option<char>,
        /// Byte offset of the backslash `\`.
        offset: usize,
    },

    /// Parenthesis, `NOT`, field-scope, `ANY@N(...)`, or `NEAR@N(...)` nesting exceeded [`crate::MAX_QUERY_DEPTH`].
    #[error("query nesting exceeds maximum depth of {max}")]
    NestingTooDeep {
        /// Configured maximum nesting depth.
        max: usize,
    },

    /// Total number of leaf terms exceeded [`crate::MAX_QUERY_TERMS`].
    #[error("query exceeds maximum of {max} terms")]
    TooManyTerms {
        /// Configured maximum number of leaf terms.
        max: usize,
    },

    /// Grammar encountered a token in an invalid position.
    #[error("unexpected token `{found}` at byte offset {offset}")]
    UnexpectedToken {
        /// Human-readable description of the unexpected token.
        found: String,
        /// Byte offset of the token in the input query.
        offset: usize,
    },

    /// Query ended where an operand or closing `)` was required.
    #[error("unexpected end of query")]
    UnexpectedEof,

    /// Empty parenthesis pair `()` appeared in the query.
    #[error("empty parentheses at byte offset {offset}")]
    EmptyParens {
        /// Byte offset of the opening `(`.
        offset: usize,
    },

    /// Advanced query syntax (such as field scopes) cannot be negated or contain `NOT`.
    #[error("advanced query syntax cannot be negated or contain `NOT` at byte offset {offset}")]
    NegatedAdvancedSyntax {
        /// Byte offset of the offending `NOT` or advanced syntax token.
        offset: usize,
    },

    /// Field prefix (`name:` / `files:`) lacked an immediately attached operand.
    #[error("missing operand immediately after field prefix at byte offset {offset}")]
    MissingFieldOperand {
        /// Byte offset of the field prefix token.
        offset: usize,
    },

    /// Field prefix (`name:` / `files:`) was nested inside another field scope.
    #[error("nested field scopes are not allowed at byte offset {offset}")]
    NestedFieldScope {
        /// Byte offset of the nested field prefix token.
        offset: usize,
    },

    /// `ANY@N(...)` operator syntax was invalid or had fewer than 2 clauses.
    #[error(
        "invalid `ANY@N(...)` syntax at byte offset {offset}: requires a canonical positive integer (1..=64) immediately followed by `(` and at least 2 clauses"
    )]
    InvalidAny {
        /// Byte offset of the `ANY@` operator.
        offset: usize,
    },

    /// `ANY@N(...)` required more matching clauses than the number of clauses provided.
    #[error(
        "`ANY@{min_match}` at byte offset {offset} requires at least {min_match} matches, but only {clause_count} clauses were provided"
    )]
    AnyMinExceedsClauses {
        /// Minimum match threshold `N` specified in `ANY@N(...)`.
        min_match: usize,
        /// Actual number of clauses inside `ANY@N(...)`.
        clause_count: usize,
        /// Byte offset of the `ANY@` operator.
        offset: usize,
    },

    /// Per-clause boost (`^weight`) syntax or attachment target was invalid.
    #[error(
        "invalid boost `^weight` at byte offset {offset}: expected finite decimal weight in (0, 100] attached to a positive term or group"
    )]
    InvalidBoost {
        /// Byte offset of the `^` operator.
        offset: usize,
    },

    /// `NEAR@N(...)` proximity operator syntax was invalid or had fewer than 2 terms.
    #[error(
        "invalid `NEAR@N(...)` syntax at byte offset {offset}: requires a canonical non-negative integer (0..=20) immediately followed by `(` and at least 2 terms"
    )]
    InvalidNear {
        /// Byte offset of the `NEAR@` operator or invalid inner token.
        offset: usize,
    },
}

/// Structured error returned while starting or streaming a search over stored torrents.
#[derive(Debug, thiserror::Error)]
pub enum SearchError {
    /// Concurrent search limit (`max_concurrent_searches`) was reached.
    #[error("too many concurrent searches")]
    TooManyConcurrentSearches,

    /// Configured `max_concurrent_searches` exceeds `tokio::sync::Semaphore::MAX_PERMITS`.
    #[error("invalid max_concurrent_searches {requested} (maximum supported: {max})")]
    InvalidConcurrency {
        /// Requested maximum concurrent searches.
        requested: usize,
        /// Maximum supported permits on this target.
        max: usize,
    },

    /// Underlying chunk source returned non-increasing [`TorrentId`] values.
    #[error("non-monotonic scan order: previous id {previous}, current id {current}")]
    NonMonotonicScan {
        /// Previous row's [`TorrentId`].
        previous: TorrentId,
        /// Current row's [`TorrentId`] (`current <= previous`).
        current: TorrentId,
    },

    /// Blocking worker task panicked or failed to join.
    #[error("search worker task failed to join")]
    TaskJoin,

    /// Query term tokenized to zero tokens or exceeded `max_token_bytes` in an indexed mode.
    #[error(
        "query term `{term}` cannot be evaluated by the search index ({reason}); try --mode linear"
    )]
    UnindexableQueryTerm {
        /// Raw query term text from the user query.
        term: String,
        /// Human-readable reason the term could not be indexed.
        reason: &'static str,
    },

    /// Compiled Tantivy query expanded to more posting-list clauses than permitted.
    #[error("compiled query requires {clauses} posting-list clauses (maximum permitted: {max})")]
    QueryTooComplex {
        /// Total posting-list terms generated across indexed fields.
        clauses: usize,
        /// Configured hard maximum (`MAX_COMPILED_CLAUSES`).
        max: usize,
    },

    /// Requested ranked result limit exceeded the configured `search.max_ranked_limit`.
    #[error("ranked search limit {requested} exceeds maximum permitted {max}")]
    RankedLimitExceeded {
        /// Requested result limit (`limit` query param or `default_ranked_limit`).
        requested: usize,
        /// Configured hard maximum (`search.max_ranked_limit`).
        max: usize,
    },

    /// Query uses a feature (such as `NEAR@N`) that linear scan cannot evaluate.
    #[error("{feature} is not supported in linear mode; use stream or ranked mode")]
    UnsupportedInLinearMode {
        /// Human-readable name of the unsupported feature.
        feature: &'static str,
    },

    /// Indexed search mode (`stream` or `ranked`) was requested while search indexing is disabled.
    #[error("search index is disabled; only linear scan (--mode linear) is available")]
    SearchIndexDisabled,

    /// Search index directory does not exist, is empty, or is uninitialized.
    #[error("search index missing or uninitialized at `{}`", .0.display())]
    IndexMissing(PathBuf),

    /// Search index metadata, schema, or commit payload is missing or corrupted.
    #[error("corrupt search index at `{}`: {reason}", path.display())]
    IndexCorrupt {
        /// Path to the search index directory.
        path: PathBuf,
        /// Human-readable corruption reason.
        reason: String,
    },

    /// Search index was built with an incompatible schema or tokenizer version.
    #[error(
        "search index at `{}` has incompatible version \
         (schema {found_schema} vs expected {expected_schema}, \
          tokenizer {found_tokenizer} vs expected {expected_tokenizer}); run `btindexer rebuild-search`",
        path.display()
    )]
    IndexIncompatibleVersion {
        /// Path to the search index directory.
        path: PathBuf,
        /// Schema version found in the index commit payload.
        found_schema: u32,
        /// Schema version expected by this binary.
        expected_schema: u32,
        /// Tokenizer version found in the index commit payload.
        found_tokenizer: u32,
        /// Tokenizer version expected by this binary.
        expected_tokenizer: u32,
    },

    /// Search index was built with incompatible tokenizer cap settings.
    #[error(
        "search index at `{}` has incompatible tokenizer config ({reason}); \
         run `btindexer rebuild-search`",
        path.display()
    )]
    IndexIncompatibleConfig {
        /// Path to the search index directory.
        path: PathBuf,
        /// Description of the configuration mismatch.
        reason: String,
    },

    /// Search index watermark is ahead of permanent SQLite `metadata.db` `max_id`.
    #[error(
        "search index at `{}` watermark ({index_last_id}) is ahead of SQLite max_id ({sqlite_max_id}); \
         run `btindexer rebuild-search`",
        path.display()
    )]
    IndexAheadOfMetadata {
        /// Path to the search index directory.
        path: PathBuf,
        /// `last_indexed_id` recorded in the search index commit payload.
        index_last_id: u64,
        /// Highest permanent row ID in SQLite `metadata.db`.
        sqlite_max_id: u64,
    },

    /// Attempted to commit a regressed search index `last_indexed_id` watermark.
    #[error(
        "non-monotonic search index watermark commit: previous {previous}, attempted {attempted}"
    )]
    NonMonotonicWatermark {
        /// Previously committed `last_indexed_id`.
        previous: u64,
        /// Attempted regressed `last_indexed_id` (`attempted < previous`).
        attempted: u64,
    },

    /// Exclusive advisory lock on `<search_index_dir>.lock` or Tantivy writer lock is held.
    #[error("search index locked at `{}`", .0.display())]
    IndexLocked(PathBuf),

    /// Configured search index path is unsafe or invalid for index/rebuild operations.
    #[error("invalid search index path `{}`: {reason}", path.display())]
    InvalidIndexPath {
        /// Invalid or unsafe path.
        path: PathBuf,
        /// Human-readable rejection reason.
        reason: String,
    },

    /// Underlying Tantivy engine returned an error.
    #[error("tantivy error: {0}")]
    Tantivy(#[from] tantivy::TantivyError),

    /// Filesystem I/O error during search index operations.
    #[error("search index I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Underlying metadata or stats storage returned an error.
    #[error("store error during search: {0}")]
    Store(#[from] StoreError),
}
