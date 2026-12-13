//! Error types for `bt-search` query parsing and validation.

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

    /// Parenthesis or `NOT` nesting exceeded [`crate::MAX_QUERY_DEPTH`].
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
}
