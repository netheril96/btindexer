//! Query lexer, recursive-descent parser, AST, and substring matcher.

use std::iter::Peekable;
use std::vec::IntoIter;

use serde::{Deserialize, Serialize};

use crate::error::QueryError;

/// Maximum permitted raw query byte length (`4 KiB`).
pub const MAX_QUERY_BYTES: usize = 4_096;

/// Maximum permitted nesting depth across `(`, `NOT`, field-scope, `ANY@N(...)`, and `NEAR@N(...)` operators.
pub const MAX_QUERY_DEPTH: usize = 32;

/// Maximum permitted number of leaf search terms in a single parsed query.
pub const MAX_QUERY_TERMS: usize = 64;

/// Maximum permitted per-clause boost weight (`100.0`).
pub const MAX_QUERY_BOOST: f32 = 100.0;

/// Hard ceiling on effective compounded boost weights in Tantivy queries (`10_000.0`).
pub const MAX_EFFECTIVE_BOOST: f32 = 10_000.0;

/// Maximum permitted proximity slop for `NEAR@N(...)` (`20`, strictly less than `FILE_COMPONENT_POSITION_GAP`).
pub const MAX_NEAR_SLOP: u32 = 20;

const _: () = assert!((MAX_NEAR_SLOP as usize) < crate::tokenizer::FILE_COMPONENT_POSITION_GAP);

/// Validated positive, finite per-clause boost weight in `(0.0, MAX_QUERY_BOOST]`.
#[derive(Debug, Clone, Copy)]
pub struct BoostWeight(f32);

impl BoostWeight {
    /// Constructs a [`BoostWeight`] if `value` is finite, strictly positive, and `<= MAX_QUERY_BOOST`.
    #[must_use]
    pub fn new(value: f32) -> Option<Self> {
        if value.is_finite() && value > 0.0 && value <= MAX_QUERY_BOOST {
            Some(Self(value))
        } else {
            None
        }
    }

    /// Returns the underlying validated `f32` weight.
    #[must_use]
    pub const fn get(self) -> f32 {
        self.0
    }
}

impl PartialEq for BoostWeight {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for BoostWeight {}

impl std::hash::Hash for BoostWeight {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.to_bits().hash(state);
    }
}

impl Serialize for BoostWeight {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_f32(self.0)
    }
}

impl<'de> Deserialize<'de> for BoostWeight {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = f32::deserialize(deserializer)?;
        Self::new(value).ok_or_else(|| {
            serde::de::Error::custom(format!(
                "boost weight must be finite, > 0.0, and <= {MAX_QUERY_BOOST}"
            ))
        })
    }
}

/// Parsed, validated boolean substring query ready for evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedQuery {
    pub(crate) root: QueryExpr,
}

impl ParsedQuery {
    /// Parses a boolean substring search query into a validated [`ParsedQuery`].
    ///
    /// # Errors
    ///
    /// Returns a [`QueryError`] if the query exceeds [`MAX_QUERY_BYTES`],
    /// [`MAX_QUERY_DEPTH`], or [`MAX_QUERY_TERMS`], is empty/whitespace-only,
    /// contains disallowed control characters, violates quote/escape rules,
    /// or is syntactically invalid.
    pub fn parse(input: &str) -> Result<Self, QueryError> {
        if input.len() > MAX_QUERY_BYTES {
            return Err(QueryError::QueryTooLong {
                len: input.len(),
                max: MAX_QUERY_BYTES,
            });
        }

        let tokens = lex(input)?;
        if tokens.is_empty() {
            return Err(QueryError::EmptyQuery);
        }

        let mut parser = Parser::new(tokens);
        let root = parser.parse_or_expr(ParserContext::root())?;
        if let Some(trailing) = parser.peek() {
            return Err(QueryError::UnexpectedToken {
                found: trailing.kind.describe().to_owned(),
                offset: trailing.offset,
            });
        }

        Ok(Self { root })
    }

    /// Returns the parsed AST root expression.
    #[must_use]
    pub(crate) const fn root(&self) -> &QueryExpr {
        &self.root
    }

    /// Converts this validated query into a public, serializable [`QueryAstNode`] tree.
    #[must_use]
    pub fn to_ast(&self) -> QueryAstNode {
        self.root.to_ast()
    }

    /// Returns `true` if this query contains any `NEAR@N(...)` proximity operator.
    #[must_use]
    pub fn contains_near(&self) -> bool {
        self.root.contains_near()
    }

    /// Returns `true` if this query contains any `NEAR@N(...)` operator with `slop > 0`.
    #[must_use]
    pub fn contains_sloppy_near(&self) -> bool {
        self.root.contains_sloppy_near()
    }
}

/// Field scope selector for field-qualified queries (`name:` / `files:`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryField {
    /// Restrict matching to the torrent `name`.
    Name,
    /// Restrict matching to the torrent `files` list.
    Files,
}

/// Term inside a [`QueryAstNode::Near`] proximity expression.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NearTermAst {
    /// Raw unescaped term text.
    pub value: String,
    /// Whether the term was written inside double quotes `"..."`.
    pub quoted: bool,
}

/// Public, serializable AST representation of a parsed [`ParsedQuery`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum QueryAstNode {
    /// A leaf search term or quoted phrase.
    Term {
        /// Raw unescaped term text.
        value: String,
        /// Whether the term was written inside double quotes `"..."`.
        quoted: bool,
    },
    /// Field-scoped subexpression (`name:<expr>` / `files:<expr>`).
    Field {
        /// Target field scope.
        field: QueryField,
        /// Scoped child expression.
        child: Box<Self>,
    },
    /// Logical negation (`NOT <expr>`).
    Not {
        /// Negated child expression.
        child: Box<Self>,
    },
    /// Logical conjunction (`a b` / `a AND b`).
    And {
        /// Conjunct child expressions.
        children: Vec<Self>,
    },
    /// Logical disjunction (`a OR b`).
    Or {
        /// Disjunct child expressions.
        children: Vec<Self>,
    },
    /// K-of-N threshold disjunction (`ANY@N(c1 c2 ...)`).
    Any {
        /// Minimum number of clauses that must match (`1 <= min_match <= children.len()`).
        min_match: usize,
        /// Candidate clauses.
        children: Vec<Self>,
    },
    /// Ranked-only per-clause boost (`<expr>^weight`).
    Boost {
        /// Validated positive boost weight.
        weight: BoostWeight,
        /// Boosted child expression.
        child: Box<Self>,
    },
    /// Ordered-preference proximity phrase (`NEAR@N(t1 t2 ...)`).
    Near {
        /// Maximum allowed token slop (`0..=MAX_NEAR_SLOP`).
        slop: u32,
        /// Terms in the proximity group (at least 2).
        terms: Vec<NearTermAst>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum QueryExpr {
    Term(CompiledTerm),
    Field {
        field: QueryField,
        child: Box<QueryExpr>,
    },
    Not(Box<QueryExpr>),
    And(Vec<QueryExpr>),
    Or(Vec<QueryExpr>),
    Any {
        min_match: usize,
        children: Vec<QueryExpr>,
    },
    Boost {
        weight: BoostWeight,
        child: Box<QueryExpr>,
    },
    Near {
        slop: u32,
        terms: Vec<CompiledTerm>,
    },
}

impl QueryExpr {
    fn to_ast(&self) -> QueryAstNode {
        match self {
            Self::Term(term) => QueryAstNode::Term {
                value: term.raw().to_owned(),
                quoted: term.is_quoted(),
            },
            Self::Field { field, child } => QueryAstNode::Field {
                field: *field,
                child: Box::new(child.to_ast()),
            },
            Self::Not(child) => QueryAstNode::Not {
                child: Box::new(child.to_ast()),
            },
            Self::And(children) => QueryAstNode::And {
                children: children.iter().map(Self::to_ast).collect(),
            },
            Self::Or(children) => QueryAstNode::Or {
                children: children.iter().map(Self::to_ast).collect(),
            },
            Self::Any {
                min_match,
                children,
            } => QueryAstNode::Any {
                min_match: *min_match,
                children: children.iter().map(Self::to_ast).collect(),
            },
            Self::Boost { weight, child } => QueryAstNode::Boost {
                weight: *weight,
                child: Box::new(child.to_ast()),
            },
            Self::Near { slop, terms } => QueryAstNode::Near {
                slop: *slop,
                terms: terms
                    .iter()
                    .map(|term| NearTermAst {
                        value: term.raw().to_owned(),
                        quoted: term.is_quoted(),
                    })
                    .collect(),
            },
        }
    }

    fn contains_near(&self) -> bool {
        match self {
            Self::Near { .. } => true,
            Self::Term(_) => false,
            Self::Not(child) | Self::Field { child, .. } | Self::Boost { child, .. } => {
                child.contains_near()
            }
            Self::And(children) | Self::Or(children) | Self::Any { children, .. } => {
                children.iter().any(Self::contains_near)
            }
        }
    }

    fn contains_sloppy_near(&self) -> bool {
        match self {
            Self::Near { slop, .. } => *slop > 0,
            Self::Term(_) => false,
            Self::Not(child) | Self::Field { child, .. } | Self::Boost { child, .. } => {
                child.contains_sloppy_near()
            }
            Self::And(children) | Self::Or(children) | Self::Any { children, .. } => {
                children.iter().any(Self::contains_sloppy_near)
            }
        }
    }
}

/// Pre-lowercased, non-empty search term compiled for fast matching.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CompiledTerm {
    raw: String,
    needle_lower: String,
    is_ascii: bool,
    quoted: bool,
}

impl CompiledTerm {
    fn new(raw: &str, quoted: bool) -> Self {
        let needle_lower = raw.to_lowercase();
        debug_assert_ne!(needle_lower, "");
        let is_ascii = needle_lower.is_ascii();
        Self {
            raw: raw.to_owned(),
            needle_lower,
            is_ascii,
            quoted,
        }
    }

    /// Returns the original un-lowercased term text (used by AST conversion and the Tantivy query compiler).
    #[must_use]
    pub(crate) fn raw(&self) -> &str {
        &self.raw
    }

    /// Returns `true` if the term was written inside double quotes `"..."`.
    #[must_use]
    pub(crate) const fn is_quoted(&self) -> bool {
        self.quoted
    }

    /// Returns `true` if `haystack` contains this term under `str::to_lowercase()` semantics.
    #[must_use]
    pub(crate) fn matches(&self, haystack: &Haystack<'_>) -> bool {
        match (self.is_ascii, haystack) {
            (true, Haystack::Ascii(h)) => {
                let needle = self.needle_lower.as_bytes();
                if needle.is_empty() {
                    return true;
                }
                h.windows(needle.len())
                    .any(|window| window.eq_ignore_ascii_case(needle))
            }
            (false, Haystack::Ascii(_)) => false,
            (_, Haystack::Lowered(h)) => h.contains(&self.needle_lower),
        }
    }
}

/// Borrowed-or-lowercased target string avoiding allocations on ASCII haystacks
/// and avoiding repeated lowercasing across terms on non-ASCII haystacks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Haystack<'a> {
    Ascii(&'a [u8]),
    Lowered(String),
}

impl<'a> Haystack<'a> {
    #[must_use]
    pub(crate) fn new(raw: &'a str) -> Self {
        if raw.is_ascii() {
            Self::Ascii(raw.as_bytes())
        } else {
            Self::Lowered(raw.to_lowercase())
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    Term {
        text: String,
        quoted: bool,
    },
    FieldPrefix {
        field: QueryField,
        adjacent_operand: bool,
    },
    AnyStart {
        min_match: usize,
    },
    NearStart {
        slop: u32,
    },
    Boost(BoostWeight),
    And,
    Or,
    Not,
    LParen,
    RParen,
}

impl Token {
    const fn describe(&self) -> &'static str {
        match self {
            Self::Term { .. } => "term",
            Self::FieldPrefix {
                field: QueryField::Name,
                ..
            } => "name:",
            Self::FieldPrefix {
                field: QueryField::Files,
                ..
            } => "files:",
            Self::AnyStart { .. } => "ANY@N(",
            Self::NearStart { .. } => "NEAR@N(",
            Self::Boost(_) => "^boost",
            Self::And => "AND",
            Self::Or => "OR",
            Self::Not => "NOT",
            Self::LParen => "(",
            Self::RParen => ")",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SpannedToken {
    kind: Token,
    offset: usize,
}

fn lex(input: &str) -> Result<Vec<SpannedToken>, QueryError> {
    let mut tokens = Vec::new();
    let mut chars = input.char_indices().peekable();
    let mut can_start_quote = true;
    let mut can_attach_boost = false;

    while let Some(&(offset, ch)) = chars.peek() {
        if ch.is_whitespace() {
            chars.next();
            can_start_quote = true;
            can_attach_boost = false;
            continue;
        }
        if ch.is_ascii_control() {
            return Err(QueryError::InvalidCharacter { ch, offset });
        }

        match ch {
            '(' => {
                chars.next();
                tokens.push(SpannedToken {
                    kind: Token::LParen,
                    offset,
                });
                can_start_quote = true;
                can_attach_boost = false;
            }
            ')' => {
                chars.next();
                tokens.push(SpannedToken {
                    kind: Token::RParen,
                    offset,
                });
                can_start_quote = false;
                can_attach_boost = true;
            }
            '"' => {
                if !can_start_quote {
                    return Err(QueryError::UnexpectedQuote { offset });
                }
                let phrase = lex_quoted(&mut chars, offset)?;
                tokens.push(SpannedToken {
                    kind: Token::Term {
                        text: phrase,
                        quoted: true,
                    },
                    offset,
                });
                can_start_quote = false;
                can_attach_boost = true;
            }
            '^' => {
                if !can_attach_boost {
                    return Err(QueryError::InvalidBoost { offset });
                }
                let weight = lex_boost(&mut chars, offset)?;
                tokens.push(SpannedToken {
                    kind: Token::Boost(weight),
                    offset,
                });
                can_start_quote = false;
                can_attach_boost = false;
            }
            _ => {
                let token = lex_unquoted(&mut chars, offset)?;
                can_start_quote = matches!(
                    token,
                    Token::FieldPrefix { .. } | Token::AnyStart { .. } | Token::NearStart { .. }
                );
                can_attach_boost = matches!(token, Token::Term { .. });
                tokens.push(SpannedToken {
                    kind: token,
                    offset,
                });
            }
        }
    }

    Ok(tokens)
}

fn lex_quoted(
    chars: &mut Peekable<std::str::CharIndices<'_>>,
    open_offset: usize,
) -> Result<String, QueryError> {
    // Consume opening quote.
    let _ = chars.next();
    let mut buf = String::new();

    loop {
        let Some((offset, ch)) = chars.next() else {
            return Err(QueryError::UnclosedQuote {
                offset: open_offset,
            });
        };

        match ch {
            '"' => {
                if buf.is_empty() {
                    return Err(QueryError::EmptyQuotedTerm {
                        offset: open_offset,
                    });
                }
                if let Some(&(next_offset, next_ch)) = chars.peek()
                    && !next_ch.is_whitespace()
                    && next_ch != ')'
                    && next_ch != '^'
                {
                    if next_ch.is_ascii_control() {
                        return Err(QueryError::InvalidCharacter {
                            ch: next_ch,
                            offset: next_offset,
                        });
                    }
                    return Err(QueryError::UnexpectedQuote {
                        offset: next_offset,
                    });
                }
                return Ok(buf);
            }
            '\\' => match chars.next() {
                None => {
                    return Err(QueryError::InvalidEscape {
                        escape: None,
                        offset,
                    });
                }
                Some((_, '"')) => buf.push('"'),
                Some((_, '\\')) => buf.push('\\'),
                Some((next_offset, next_ch)) if next_ch.is_ascii_control() => {
                    return Err(QueryError::InvalidCharacter {
                        ch: next_ch,
                        offset: next_offset,
                    });
                }
                Some((_, next_ch)) => {
                    return Err(QueryError::InvalidEscape {
                        escape: Some(next_ch),
                        offset,
                    });
                }
            },
            c if c.is_ascii_control() => {
                return Err(QueryError::InvalidCharacter { ch: c, offset });
            }
            c => buf.push(c),
        }
    }
}

fn lex_unquoted(
    chars: &mut Peekable<std::str::CharIndices<'_>>,
    start_offset: usize,
) -> Result<Token, QueryError> {
    let mut word = String::new();

    while let Some(&(offset, ch)) = chars.peek() {
        if ch.is_whitespace() || ch == '(' || ch == ')' || ch == '^' {
            break;
        }
        if ch == '"' {
            return Err(QueryError::UnexpectedQuote { offset });
        }
        if ch.is_ascii_control() {
            return Err(QueryError::InvalidCharacter { ch, offset });
        }
        chars.next();
        if ch == ':' {
            let field = match word.as_str() {
                "name" => Some(QueryField::Name),
                "files" => Some(QueryField::Files),
                _ => None,
            };
            if let Some(field) = field {
                if let Some(&(next_offset, next_ch)) = chars.peek()
                    && !next_ch.is_whitespace()
                    && next_ch.is_ascii_control()
                {
                    return Err(QueryError::InvalidCharacter {
                        ch: next_ch,
                        offset: next_offset,
                    });
                }
                let adjacent_operand = chars.peek().is_some_and(|&(_, next_ch)| {
                    !next_ch.is_whitespace() && next_ch != ')' && next_ch != '^'
                });
                return Ok(Token::FieldPrefix {
                    field,
                    adjacent_operand,
                });
            }
        }
        word.push(ch);
        if ch == '@' && word == "ANY@" {
            return lex_at_operator(
                chars,
                start_offset,
                false,
                MAX_QUERY_TERMS,
                |offset| QueryError::InvalidAny { offset },
                |min_match| Token::AnyStart { min_match },
            );
        }
        if ch == '@' && word == "NEAR@" {
            return lex_at_operator(
                chars,
                start_offset,
                true,
                MAX_NEAR_SLOP as usize,
                |offset| QueryError::InvalidNear { offset },
                |slop| Token::NearStart {
                    slop: u32::try_from(slop).expect("bounded by MAX_NEAR_SLOP"),
                },
            );
        }
    }

    Ok(match word.as_str() {
        "AND" => Token::And,
        "OR" => Token::Or,
        "NOT" => Token::Not,
        _ => Token::Term {
            text: word,
            quoted: false,
        },
    })
}

fn lex_at_operator<F>(
    chars: &mut Peekable<std::str::CharIndices<'_>>,
    start_offset: usize,
    allow_zero: bool,
    max_value: usize,
    make_err: fn(usize) -> QueryError,
    make_tok: F,
) -> Result<Token, QueryError>
where
    F: FnOnce(usize) -> Token,
{
    let mut digits = String::new();

    while let Some(&(offset, ch)) = chars.peek() {
        if !ch.is_whitespace() && ch.is_ascii_control() {
            return Err(QueryError::InvalidCharacter { ch, offset });
        }
        if ch == '(' {
            chars.next();
            let canonical_digits = !digits.is_empty()
                && digits.bytes().all(|b| b.is_ascii_digit())
                && ((allow_zero && digits == "0") || !digits.starts_with('0'));
            let value = canonical_digits
                .then(|| digits.parse::<usize>().ok())
                .flatten();
            let min_value = usize::from(!allow_zero);
            if let Some(v) = value
                && v >= min_value
                && v <= max_value
            {
                return Ok(make_tok(v));
            }
            return Err(make_err(start_offset));
        }
        if ch.is_whitespace() || ch == ')' || ch == '"' || ch == '^' {
            return Err(make_err(start_offset));
        }
        chars.next();
        digits.push(ch);
    }

    Err(make_err(start_offset))
}

fn lex_boost(
    chars: &mut Peekable<std::str::CharIndices<'_>>,
    caret_offset: usize,
) -> Result<BoostWeight, QueryError> {
    // Consume '^'.
    let _ = chars.next();
    let mut raw = String::new();

    while let Some(&(offset, ch)) = chars.peek() {
        if ch.is_whitespace() || ch == '(' || ch == ')' || ch == '"' || ch == '^' {
            break;
        }
        if ch.is_ascii_control() {
            return Err(QueryError::InvalidCharacter { ch, offset });
        }
        chars.next();
        raw.push(ch);
    }

    if !is_valid_boost_decimal(&raw) {
        return Err(QueryError::InvalidBoost {
            offset: caret_offset,
        });
    }
    let Ok(weight) = raw.parse::<f32>() else {
        return Err(QueryError::InvalidBoost {
            offset: caret_offset,
        });
    };
    BoostWeight::new(weight).ok_or(QueryError::InvalidBoost {
        offset: caret_offset,
    })
}

fn is_valid_boost_decimal(raw: &str) -> bool {
    let (int_part, frac_part) = match raw.split_once('.') {
        Some((int_part, frac_part)) => (int_part, Some(frac_part)),
        None => (raw, None),
    };
    !int_part.is_empty()
        && int_part.bytes().all(|b| b.is_ascii_digit())
        && frac_part.is_none_or(|frac| !frac.is_empty() && frac.bytes().all(|b| b.is_ascii_digit()))
}

#[derive(Clone, Copy)]
struct ParserContext {
    in_not: bool,
    forbid_not: bool,
    active_field: Option<QueryField>,
}

impl ParserContext {
    const fn root() -> Self {
        Self {
            in_not: false,
            forbid_not: false,
            active_field: None,
        }
    }
}

struct Parser {
    tokens: Peekable<IntoIter<SpannedToken>>,
    depth: usize,
    term_count: usize,
}

impl Parser {
    fn new(tokens: Vec<SpannedToken>) -> Self {
        Self {
            tokens: tokens.into_iter().peekable(),
            depth: 0,
            term_count: 0,
        }
    }

    fn peek(&mut self) -> Option<&SpannedToken> {
        self.tokens.peek()
    }

    fn enter_depth(&mut self) -> Result<(), QueryError> {
        self.depth += 1;
        if self.depth > MAX_QUERY_DEPTH {
            return Err(QueryError::NestingTooDeep {
                max: MAX_QUERY_DEPTH,
            });
        }
        Ok(())
    }

    fn exit_depth(&mut self) {
        debug_assert!(self.depth > 0);
        self.depth -= 1;
    }

    fn record_term(&mut self) -> Result<(), QueryError> {
        self.term_count += 1;
        if self.term_count > MAX_QUERY_TERMS {
            return Err(QueryError::TooManyTerms {
                max: MAX_QUERY_TERMS,
            });
        }
        Ok(())
    }

    fn parse_or_expr(&mut self, ctx: ParserContext) -> Result<QueryExpr, QueryError> {
        let first = self.parse_and_expr(ctx)?;
        if !matches!(self.peek().map(|t| &t.kind), Some(Token::Or)) {
            return Ok(first);
        }

        let mut items = vec![first];
        while matches!(self.peek().map(|t| &t.kind), Some(Token::Or)) {
            let _ = self.tokens.next();
            items.push(self.parse_and_expr(ctx)?);
        }
        Ok(QueryExpr::Or(items))
    }

    fn parse_and_expr(&mut self, ctx: ParserContext) -> Result<QueryExpr, QueryError> {
        let first = self.parse_not_expr(ctx)?;
        if !self.peek_continues_and() {
            return Ok(first);
        }

        let mut items = vec![first];
        loop {
            match self.peek().map(|t| &t.kind) {
                Some(Token::And) => {
                    let _ = self.tokens.next();
                    items.push(self.parse_not_expr(ctx)?);
                }
                Some(
                    Token::Not
                    | Token::Term { .. }
                    | Token::FieldPrefix { .. }
                    | Token::AnyStart { .. }
                    | Token::NearStart { .. }
                    | Token::LParen,
                ) => {
                    items.push(self.parse_not_expr(ctx)?);
                }
                _ => break,
            }
        }
        Ok(QueryExpr::And(items))
    }

    fn peek_continues_and(&mut self) -> bool {
        matches!(
            self.peek().map(|t| &t.kind),
            Some(
                Token::And
                    | Token::Not
                    | Token::Term { .. }
                    | Token::FieldPrefix { .. }
                    | Token::AnyStart { .. }
                    | Token::NearStart { .. }
                    | Token::LParen
            )
        )
    }

    fn parse_not_expr(&mut self, ctx: ParserContext) -> Result<QueryExpr, QueryError> {
        if matches!(self.peek().map(|t| &t.kind), Some(Token::Not)) {
            let not_token = self.tokens.next().expect("peeked NOT");
            if ctx.forbid_not {
                return Err(QueryError::NegatedAdvancedSyntax {
                    offset: not_token.offset,
                });
            }
            self.enter_depth()?;
            let inner_ctx = ParserContext {
                in_not: true,
                ..ctx
            };
            let inner = self.parse_not_expr(inner_ctx)?;
            self.exit_depth();
            return Ok(QueryExpr::Not(Box::new(inner)));
        }
        self.parse_boosted_primary(ctx)
    }

    fn parse_boosted_primary(&mut self, ctx: ParserContext) -> Result<QueryExpr, QueryError> {
        let expr = self.parse_primary(ctx)?;
        if matches!(self.peek().map(|t| &t.kind), Some(Token::Boost(_))) {
            let Some(SpannedToken {
                kind: Token::Boost(weight),
                offset,
            }) = self.tokens.next()
            else {
                unreachable!("peeked Token::Boost");
            };
            if ctx.in_not {
                return Err(QueryError::NegatedAdvancedSyntax { offset });
            }
            if matches!(expr, QueryExpr::Not(_)) || expr_emits_all_query(&expr) {
                return Err(QueryError::InvalidBoost { offset });
            }
            return Ok(QueryExpr::Boost {
                weight,
                child: Box::new(expr),
            });
        }
        Ok(expr)
    }

    fn parse_field_operand(&mut self, ctx: ParserContext) -> Result<QueryExpr, QueryError> {
        if let Some(token) = self.peek()
            && matches!(token.kind, Token::Not)
        {
            return Err(QueryError::NegatedAdvancedSyntax {
                offset: token.offset,
            });
        }
        self.parse_primary(ctx)
    }

    fn parse_primary(&mut self, ctx: ParserContext) -> Result<QueryExpr, QueryError> {
        let Some(token) = self.tokens.next() else {
            return Err(QueryError::UnexpectedEof);
        };

        match token.kind {
            Token::Term { text, quoted } => {
                self.record_term()?;
                Ok(QueryExpr::Term(CompiledTerm::new(&text, quoted)))
            }
            Token::FieldPrefix {
                field,
                adjacent_operand,
            } => {
                if ctx.in_not {
                    return Err(QueryError::NegatedAdvancedSyntax {
                        offset: token.offset,
                    });
                }
                if ctx.active_field.is_some() {
                    return Err(QueryError::NestedFieldScope {
                        offset: token.offset,
                    });
                }
                if !adjacent_operand {
                    return Err(QueryError::MissingFieldOperand {
                        offset: token.offset,
                    });
                }
                self.enter_depth()?;
                let field_ctx = ParserContext {
                    in_not: ctx.in_not,
                    forbid_not: true,
                    active_field: Some(field),
                };
                let child = self.parse_field_operand(field_ctx)?;
                self.exit_depth();
                Ok(QueryExpr::Field {
                    field,
                    child: Box::new(child),
                })
            }
            Token::AnyStart { min_match } => self.parse_any_expr(min_match, token.offset, ctx),
            Token::NearStart { slop } => self.parse_near_expr(slop, token.offset, ctx),
            Token::LParen => {
                self.enter_depth()?;
                if matches!(self.peek().map(|t| &t.kind), Some(Token::RParen)) {
                    return Err(QueryError::EmptyParens {
                        offset: token.offset,
                    });
                }
                let inner = self.parse_or_expr(ctx)?;
                match self.tokens.next() {
                    Some(SpannedToken {
                        kind: Token::RParen,
                        ..
                    }) => {
                        self.exit_depth();
                        Ok(inner)
                    }
                    Some(other) => Err(QueryError::UnexpectedToken {
                        found: other.kind.describe().to_owned(),
                        offset: other.offset,
                    }),
                    None => Err(QueryError::UnexpectedEof),
                }
            }
            other @ (Token::And | Token::Or | Token::RParen | Token::Boost(_)) => {
                Err(QueryError::UnexpectedToken {
                    found: other.describe().to_owned(),
                    offset: token.offset,
                })
            }
            Token::Not => unreachable!("NOT is handled in parse_not_expr"),
        }
    }

    fn parse_any_expr(
        &mut self,
        min_match: usize,
        offset: usize,
        ctx: ParserContext,
    ) -> Result<QueryExpr, QueryError> {
        if ctx.in_not {
            return Err(QueryError::NegatedAdvancedSyntax { offset });
        }
        self.enter_depth()?;
        let child_ctx = ParserContext {
            in_not: ctx.in_not,
            forbid_not: true,
            active_field: ctx.active_field,
        };

        let mut children = Vec::new();
        loop {
            let Some(next) = self.peek() else {
                return Err(QueryError::UnexpectedEof);
            };
            match next.kind {
                Token::RParen => {
                    let _ = self.tokens.next();
                    break;
                }
                Token::And | Token::Or => {
                    let bad = self.tokens.next().expect("peeked AND/OR");
                    return Err(QueryError::UnexpectedToken {
                        found: bad.kind.describe().to_owned(),
                        offset: bad.offset,
                    });
                }
                Token::Not => {
                    let bad = self.tokens.next().expect("peeked NOT");
                    return Err(QueryError::NegatedAdvancedSyntax { offset: bad.offset });
                }
                _ => {
                    children.push(self.parse_boosted_primary(child_ctx)?);
                }
            }
        }

        self.exit_depth();

        if children.len() < 2 {
            return Err(QueryError::InvalidAny { offset });
        }
        if min_match > children.len() {
            return Err(QueryError::AnyMinExceedsClauses {
                min_match,
                clause_count: children.len(),
                offset,
            });
        }

        Ok(QueryExpr::Any {
            min_match,
            children,
        })
    }

    fn parse_near_expr(
        &mut self,
        slop: u32,
        offset: usize,
        ctx: ParserContext,
    ) -> Result<QueryExpr, QueryError> {
        if ctx.in_not {
            return Err(QueryError::NegatedAdvancedSyntax { offset });
        }
        self.enter_depth()?;

        let mut terms = Vec::new();
        loop {
            let Some(next) = self.tokens.next() else {
                return Err(QueryError::UnexpectedEof);
            };
            match next.kind {
                Token::RParen => break,
                Token::Term { text, quoted } => {
                    self.record_term()?;
                    terms.push(CompiledTerm::new(&text, quoted));
                }
                _ => {
                    return Err(QueryError::InvalidNear {
                        offset: next.offset,
                    });
                }
            }
        }

        self.exit_depth();

        if terms.len() < 2 {
            return Err(QueryError::InvalidNear { offset });
        }

        Ok(QueryExpr::Near { slop, terms })
    }
}

fn expr_emits_all_query(expr: &QueryExpr) -> bool {
    match expr {
        QueryExpr::Term(_) | QueryExpr::Near { .. } => false,
        QueryExpr::Not(_) => true,
        QueryExpr::And(children) => {
            children.iter().all(|c| matches!(c, QueryExpr::Not(_)))
                || children.iter().any(|c| match c {
                    QueryExpr::Not(inner) => expr_emits_all_query(inner),
                    other => expr_emits_all_query(other),
                })
        }
        QueryExpr::Or(children) | QueryExpr::Any { children, .. } => {
            children.iter().any(expr_emits_all_query)
        }
        QueryExpr::Field { child, .. } | QueryExpr::Boost { child, .. } => {
            expr_emits_all_query(child)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn term(s: &str) -> QueryExpr {
        QueryExpr::Term(CompiledTerm::new(s, false))
    }

    fn quoted_term(s: &str) -> QueryExpr {
        QueryExpr::Term(CompiledTerm::new(s, true))
    }

    #[test]
    fn parse_happy_paths() {
        assert_eq!(ParsedQuery::parse("ubuntu").unwrap().root, term("ubuntu"));

        assert_eq!(
            ParsedQuery::parse("ubuntu 24.04").unwrap().root,
            QueryExpr::And(vec![term("ubuntu"), term("24.04")])
        );

        assert_eq!(
            ParsedQuery::parse("a OR b AND c").unwrap().root,
            QueryExpr::Or(vec![term("a"), QueryExpr::And(vec![term("b"), term("c")]),])
        );

        assert_eq!(
            ParsedQuery::parse("NOT a AND b").unwrap().root,
            QueryExpr::And(vec![QueryExpr::Not(Box::new(term("a"))), term("b"),])
        );

        assert_eq!(
            ParsedQuery::parse("((a OR b) AND (c OR d))").unwrap().root,
            QueryExpr::And(vec![
                QueryExpr::Or(vec![term("a"), term("b")]),
                QueryExpr::Or(vec![term("c"), term("d")]),
            ])
        );

        assert_eq!(
            ParsedQuery::parse("NOT NOT a").unwrap().root,
            QueryExpr::Not(Box::new(QueryExpr::Not(Box::new(term("a")))))
        );

        // Adjacent parens without whitespace.
        assert_eq!(
            ParsedQuery::parse("(a)(b)").unwrap().root,
            QueryExpr::And(vec![term("a"), term("b")])
        );
        assert_eq!(
            ParsedQuery::parse("NOT(a)").unwrap().root,
            QueryExpr::Not(Box::new(term("a")))
        );
        assert_eq!(
            ParsedQuery::parse("foo(bar)").unwrap().root,
            QueryExpr::And(vec![term("foo"), term("bar")])
        );
        assert_eq!(
            ParsedQuery::parse("(\"a\")(\"b\")").unwrap().root,
            QueryExpr::And(vec![quoted_term("a"), quoted_term("b")])
        );

        // Quoted phrases & escapes.
        assert_eq!(
            ParsedQuery::parse("\"foo bar\"").unwrap().root,
            quoted_term("foo bar")
        );
        assert_eq!(
            ParsedQuery::parse("\" 4k \"").unwrap().root,
            quoted_term(" 4k ")
        );
        assert_eq!(
            ParsedQuery::parse("\"   \"").unwrap().root,
            quoted_term("   ")
        );
        assert_eq!(
            ParsedQuery::parse("\"a \\\"quoted\\\" \\\\ slash\"")
                .unwrap()
                .root,
            quoted_term("a \"quoted\" \\ slash")
        );

        // Quoted operators and parentheses are literals.
        assert_eq!(
            ParsedQuery::parse("\"AND\" \"OR\" \"NOT\" \"(a)\"")
                .unwrap()
                .root,
            QueryExpr::And(vec![
                quoted_term("AND"),
                quoted_term("OR"),
                quoted_term("NOT"),
                quoted_term("(a)"),
            ])
        );

        // Lowercase keywords are literals.
        assert_eq!(
            ParsedQuery::parse("dungeons and dragons or not")
                .unwrap()
                .root,
            QueryExpr::And(vec![
                term("dungeons"),
                term("and"),
                term("dragons"),
                term("or"),
                term("not"),
            ])
        );

        // CJK + ideographic space U+3000.
        assert_eq!(
            ParsedQuery::parse("\u{3000}東京\u{3000}AND\u{3000}映画\u{3000}")
                .unwrap()
                .root,
            QueryExpr::And(vec![term("東京"), term("映画")])
        );
    }

    #[test]
    fn parse_length_and_empty_boundaries() {
        assert_eq!(ParsedQuery::parse(""), Err(QueryError::EmptyQuery));
        assert_eq!(
            ParsedQuery::parse("   \t\r\n\u{3000} "),
            Err(QueryError::EmptyQuery)
        );

        // O(1) pre-lex cap: 5000 spaces must return QueryTooLong, not EmptyQuery.
        assert_eq!(
            ParsedQuery::parse(&" ".repeat(5_000)),
            Err(QueryError::QueryTooLong {
                len: 5_000,
                max: MAX_QUERY_BYTES,
            })
        );

        // Exact ASCII boundary: 4096 ok, 4097 err.
        let exact_ascii = "a".repeat(MAX_QUERY_BYTES);
        assert!(ParsedQuery::parse(&exact_ascii).is_ok());
        let over_ascii = "a".repeat(MAX_QUERY_BYTES + 1);
        assert_eq!(
            ParsedQuery::parse(&over_ascii),
            Err(QueryError::QueryTooLong {
                len: MAX_QUERY_BYTES + 1,
                max: MAX_QUERY_BYTES,
            })
        );

        // Multi-byte UTF-8 boundary: 'あ' is 3 bytes (1365 * 3 = 4095).
        let exact_utf8 = format!("{}a", "あ".repeat(1_365));
        assert_eq!(exact_utf8.len(), MAX_QUERY_BYTES);
        assert!(ParsedQuery::parse(&exact_utf8).is_ok());

        let over_utf8 = format!("{}ab", "あ".repeat(1_365));
        assert_eq!(over_utf8.len(), MAX_QUERY_BYTES + 1);
        assert_eq!(
            ParsedQuery::parse(&over_utf8),
            Err(QueryError::QueryTooLong {
                len: MAX_QUERY_BYTES + 1,
                max: MAX_QUERY_BYTES,
            })
        );
    }

    #[test]
    fn parse_depth_and_term_boundaries() {
        // 32 nested parens ok, 33 err.
        let parens_32 = format!("{}a{}", "(".repeat(32), ")".repeat(32));
        assert!(ParsedQuery::parse(&parens_32).is_ok());
        let parens_33 = format!("{}a{}", "(".repeat(33), ")".repeat(33));
        assert_eq!(
            ParsedQuery::parse(&parens_33),
            Err(QueryError::NestingTooDeep {
                max: MAX_QUERY_DEPTH,
            })
        );

        // 32 chained NOTs ok, 33 err.
        let not_32 = format!("{}a", "NOT ".repeat(32));
        assert!(ParsedQuery::parse(&not_32).is_ok());
        let not_33 = format!("{}a", "NOT ".repeat(33));
        assert_eq!(
            ParsedQuery::parse(&not_33),
            Err(QueryError::NestingTooDeep {
                max: MAX_QUERY_DEPTH,
            })
        );

        // Mixed NOT (NOT (...)) depth 32 ok vs 33 err.
        let mixed_32 = format!("{}a{}", "NOT (".repeat(16), ")".repeat(16));
        assert!(ParsedQuery::parse(&mixed_32).is_ok());
        let mixed_33 = format!("{}NOT a{}", "NOT (".repeat(16), ")".repeat(16));
        assert_eq!(
            ParsedQuery::parse(&mixed_33),
            Err(QueryError::NestingTooDeep {
                max: MAX_QUERY_DEPTH,
            })
        );

        // 64 sibling (a) groups stay at max depth 1 and 64 terms -> ok.
        let sibling_64 = vec!["(a)"; 64].join(" ");
        assert!(ParsedQuery::parse(&sibling_64).is_ok());
        let sibling_65 = vec!["(a)"; 65].join(" ");
        assert_eq!(
            ParsedQuery::parse(&sibling_65),
            Err(QueryError::TooManyTerms {
                max: MAX_QUERY_TERMS,
            })
        );

        // Flat 64 terms ok, 65 err.
        let terms_64 = vec!["t"; 64].join(" ");
        assert!(ParsedQuery::parse(&terms_64).is_ok());
        let terms_65 = vec!["t"; 65].join(" ");
        assert_eq!(
            ParsedQuery::parse(&terms_65),
            Err(QueryError::TooManyTerms {
                max: MAX_QUERY_TERMS,
            })
        );
    }

    #[test]
    fn parse_quotes_escapes_and_control_chars() {
        for bad_quote in [
            r#"foo"bar""#,
            r#""foo"bar"#,
            r#""foo""bar""#,
            r#"NOT"foo""#,
            r#"("a")"b""#,
            r#""foo"(bar)"#,
        ] {
            assert!(
                matches!(
                    ParsedQuery::parse(bad_quote),
                    Err(QueryError::UnexpectedQuote { .. })
                ),
                "expected UnexpectedQuote for {bad_quote}"
            );
        }

        assert!(matches!(
            ParsedQuery::parse(r#""unclosed"#),
            Err(QueryError::UnclosedQuote { .. })
        ));
        assert!(matches!(
            ParsedQuery::parse(r#""""#),
            Err(QueryError::EmptyQuotedTerm { .. })
        ));
        assert!(matches!(
            ParsedQuery::parse(r#""bad\xescape""#),
            Err(QueryError::InvalidEscape {
                escape: Some('x'),
                ..
            })
        ));
        assert!(matches!(
            ParsedQuery::parse(r#""trailing\"#),
            Err(QueryError::InvalidEscape { escape: None, .. })
        ));

        // Control chars outside quotes (non-whitespace).
        for bad_ctrl in ["foo\0bar", "foo\x07bar", "foo\x1fbar", "foo\x7fbar"] {
            assert!(
                matches!(
                    ParsedQuery::parse(bad_ctrl),
                    Err(QueryError::InvalidCharacter { .. })
                ),
                "expected InvalidCharacter for {bad_ctrl:?}"
            );
        }

        // Any ASCII control char inside quotes (including \n, \r, \t, \0, \x7f).
        for bad_quoted_ctrl in [
            "\"foo\nbar\"",
            "\"foo\rbar\"",
            "\"foo\tbar\"",
            "\"foo\0bar\"",
            "\"foo\x1fbar\"",
            "\"foo\x7fbar\"",
        ] {
            assert!(
                matches!(
                    ParsedQuery::parse(bad_quoted_ctrl),
                    Err(QueryError::InvalidCharacter { .. })
                ),
                "expected InvalidCharacter for {bad_quoted_ctrl:?}"
            );
        }
    }

    #[test]
    fn parse_syntax_errors() {
        assert!(matches!(
            ParsedQuery::parse("()"),
            Err(QueryError::EmptyParens { .. })
        ));
        assert!(matches!(
            ParsedQuery::parse("(a"),
            Err(QueryError::UnexpectedEof)
        ));
        assert!(matches!(
            ParsedQuery::parse("a)"),
            Err(QueryError::UnexpectedToken { .. })
        ));
        assert!(matches!(
            ParsedQuery::parse("AND a"),
            Err(QueryError::UnexpectedToken { .. })
        ));
        assert!(matches!(
            ParsedQuery::parse("OR a"),
            Err(QueryError::UnexpectedToken { .. })
        ));
        assert!(matches!(
            ParsedQuery::parse("a OR"),
            Err(QueryError::UnexpectedEof)
        ));
        assert!(matches!(
            ParsedQuery::parse("a AND"),
            Err(QueryError::UnexpectedEof)
        ));
        assert!(matches!(
            ParsedQuery::parse("a AND OR b"),
            Err(QueryError::UnexpectedToken { .. })
        ));
        assert!(matches!(
            ParsedQuery::parse("NOT"),
            Err(QueryError::UnexpectedEof)
        ));
        assert!(matches!(
            ParsedQuery::parse("NOT )"),
            Err(QueryError::UnexpectedToken { .. })
        ));
    }

    #[test]
    fn matcher_unicode_edge_cases() {
        let cases = [
            ("\u{212A}", "Kelvin"),    // U+212A Kelvin sign -> 'k'
            ("k", "\u{212A}elvin"),    // ASCII 'k' matches U+212A in non-ASCII haystack
            ("\u{1E9E}", "straße"),    // U+1E9E ẞ -> 'ß'
            ("ß", "STRASSE"),          // 'ß' does not fold to 'ss' under to_lowercase()
            ("\u{0130}", "İstanbul"),  // Turkish İ -> "i\u{307}"
            ("\u{0130}", "istanbul"),  // "i\u{307}" does not match plain ASCII "i"
            ("映画", "2026 東京映画"), // CJK
            ("4K", "Ubuntu.24.04.4k"), // ASCII fast path
        ];

        for (needle, haystack) in cases {
            let term = CompiledTerm::new(needle, false);
            let compiled_haystack = Haystack::new(haystack);
            let expected = haystack.to_lowercase().contains(&needle.to_lowercase());
            assert_eq!(
                term.matches(&compiled_haystack),
                expected,
                "mismatch for needle={needle:?} haystack={haystack:?}"
            );
        }
    }

    struct SplitMix64(u64);

    impl SplitMix64 {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        fn gen_range(&mut self, upper: usize) -> usize {
            usize::try_from(self.next_u64() % (upper as u64)).expect("fits in usize")
        }
    }

    #[test]
    fn matcher_seeded_unicode_differential_parity() {
        const ALPHABET: &[&str] = &[
            "a", "A", "b", "Z", "k", "K", " ", "-", ".", "0", "9",
            "\u{212A}", // Kelvin sign K
            "\u{1E9E}", // Capital sharp S ẞ
            "ß", "\u{0130}", // Turkish İ
            "i", "I", "\u{0307}", // Combining dot above
            "é", "É", "東", "京", "語",
        ];

        let mut rng = SplitMix64(0x5EED_CAFE_1234_5678);
        let mut ascii_hits = 0usize;
        let mut unicode_hits = 0usize;

        for _ in 0..2_000 {
            let needle_len = 1 + rng.gen_range(5);
            let haystack_len = rng.gen_range(24);
            let mut needle = String::new();
            for _ in 0..needle_len {
                needle.push_str(ALPHABET[rng.gen_range(ALPHABET.len())]);
            }
            let mut haystack = String::new();
            for _ in 0..haystack_len {
                haystack.push_str(ALPHABET[rng.gen_range(ALPHABET.len())]);
            }

            let compiled = CompiledTerm::new(&needle, false);
            let compiled_haystack = Haystack::new(&haystack);
            let actual = compiled.matches(&compiled_haystack);
            let expected = haystack.to_lowercase().contains(&needle.to_lowercase());
            assert_eq!(
                actual, expected,
                "parity failure for needle={needle:?} haystack={haystack:?}"
            );

            if actual {
                if haystack.is_ascii() {
                    ascii_hits += 1;
                } else {
                    unicode_hits += 1;
                }
            }
        }

        assert!(ascii_hits > 0 || unicode_hits > 0);
        assert!(unicode_hits > 0);
    }

    fn ast_term(value: &str, quoted: bool) -> QueryAstNode {
        QueryAstNode::Term {
            value: value.to_owned(),
            quoted,
        }
    }

    fn assert_ast_round_trip(raw: &str, expected_ast: &QueryAstNode, expected_json: &str) {
        let parsed = ParsedQuery::parse(raw).expect("valid query");
        let ast = parsed.to_ast();
        assert_eq!(&ast, expected_ast, "AST mismatch for query {raw:?}");

        let json = serde_json::to_string(&ast).expect("serialize AST");
        assert_eq!(json, expected_json, "JSON mismatch for query {raw:?}");

        let decoded: QueryAstNode = serde_json::from_str(&json).expect("deserialize AST");
        assert_eq!(decoded, ast, "round-trip mismatch for query {raw:?}");
    }

    #[test]
    fn to_ast_terms_and_negation_round_trip() {
        // Single unquoted term.
        assert_ast_round_trip(
            "ubuntu",
            &ast_term("ubuntu", false),
            r#"{"type":"term","value":"ubuntu","quoted":false}"#,
        );

        // Quoted phrase with escaped quotes.
        assert_ast_round_trip(
            r#""a \"sample\"""#,
            &ast_term(r#"a "sample""#, true),
            r#"{"type":"term","value":"a \"sample\"","quoted":true}"#,
        );

        // Single NOT and double NOT NOT.
        assert_ast_round_trip(
            "NOT cam",
            &QueryAstNode::Not {
                child: Box::new(ast_term("cam", false)),
            },
            r#"{"type":"not","child":{"type":"term","value":"cam","quoted":false}}"#,
        );
        assert_ast_round_trip(
            "NOT NOT a",
            &QueryAstNode::Not {
                child: Box::new(QueryAstNode::Not {
                    child: Box::new(ast_term("a", false)),
                }),
            },
            r#"{"type":"not","child":{"type":"not","child":{"type":"term","value":"a","quoted":false}}}"#,
        );
    }

    #[test]
    fn to_ast_casing_unicode_escapes_and_quoting_round_trip() {
        // Original casing preservation (would fail if emitted from needle_lower).
        assert_ast_round_trip(
            "Ubuntu",
            &ast_term("Ubuntu", false),
            r#"{"type":"term","value":"Ubuntu","quoted":false}"#,
        );
        assert_ast_round_trip(
            "4K",
            &ast_term("4K", false),
            r#"{"type":"term","value":"4K","quoted":false}"#,
        );
        assert_ast_round_trip(
            r#""AND""#,
            &ast_term("AND", true),
            r#"{"type":"term","value":"AND","quoted":true}"#,
        );

        // Escaped backslash and Unicode/CJK terms.
        assert_ast_round_trip(
            r#""東京 \\ Café""#,
            &ast_term(r"東京 \ Café", true),
            r#"{"type":"term","value":"東京 \\ Café","quoted":true}"#,
        );
        assert_ast_round_trip(
            "東京",
            &ast_term("東京", false),
            r#"{"type":"term","value":"東京","quoted":false}"#,
        );

        // Identical term text contrasting quoted: false vs quoted: true.
        let unquoted = ParsedQuery::parse("ubuntu").expect("valid query").to_ast();
        let quoted = ParsedQuery::parse(r#""ubuntu""#)
            .expect("valid query")
            .to_ast();
        assert_ne!(unquoted, quoted);
        assert_ne!(
            serde_json::to_string(&unquoted).expect("serialize unquoted"),
            serde_json::to_string(&quoted).expect("serialize quoted")
        );
        assert_ast_round_trip(
            r#""ubuntu""#,
            &ast_term("ubuntu", true),
            r#"{"type":"term","value":"ubuntu","quoted":true}"#,
        );

        // Bare parenthesized single-term transparency.
        assert_ast_round_trip(
            "(Ubuntu)",
            &ast_term("Ubuntu", false),
            r#"{"type":"term","value":"Ubuntu","quoted":false}"#,
        );
    }

    #[test]
    fn to_ast_and_or_precedence_round_trip() {
        // Implicit AND and explicit AND produce identical ASTs.
        let expected_and = QueryAstNode::And {
            children: vec![ast_term("ubuntu", false), ast_term("24.04", false)],
        };
        let expected_and_json = r#"{"type":"and","children":[{"type":"term","value":"ubuntu","quoted":false},{"type":"term","value":"24.04","quoted":false}]}"#;
        assert_ast_round_trip("ubuntu 24.04", &expected_and, expected_and_json);
        assert_ast_round_trip("ubuntu AND 24.04", &expected_and, expected_and_json);

        // 3+-child OR flattening.
        assert_ast_round_trip(
            "a OR b OR c",
            &QueryAstNode::Or {
                children: vec![
                    ast_term("a", false),
                    ast_term("b", false),
                    ast_term("c", false),
                ],
            },
            r#"{"type":"or","children":[{"type":"term","value":"a","quoted":false},{"type":"term","value":"b","quoted":false},{"type":"term","value":"c","quoted":false}]}"#,
        );

        // OR and nested precedence: a OR b c NOT (d OR "e f").
        assert_ast_round_trip(
            r#"a OR b c NOT (d OR "e f")"#,
            &QueryAstNode::Or {
                children: vec![
                    ast_term("a", false),
                    QueryAstNode::And {
                        children: vec![
                            ast_term("b", false),
                            ast_term("c", false),
                            QueryAstNode::Not {
                                child: Box::new(QueryAstNode::Or {
                                    children: vec![ast_term("d", false), ast_term("e f", true)],
                                }),
                            },
                        ],
                    },
                ],
            },
            r#"{"type":"or","children":[{"type":"term","value":"a","quoted":false},{"type":"and","children":[{"type":"term","value":"b","quoted":false},{"type":"term","value":"c","quoted":false},{"type":"not","child":{"type":"or","children":[{"type":"term","value":"d","quoted":false},{"type":"term","value":"e f","quoted":true}]}}]}]}"#,
        );
    }

    #[test]
    fn query_ast_node_deserialization_malformed_and_forward_compat() {
        let invalid_cases = [
            // Unknown or missing tag.
            r#"{"type":"unknown","value":"a"}"#,
            r#"{"value":"a","quoted":false}"#,
            // Missing or null required fields across all four variants.
            r#"{"type":"term","value":"a"}"#,
            r#"{"type":"term","quoted":false}"#,
            r#"{"type":"term","value":null,"quoted":false}"#,
            r#"{"type":"term","value":"a","quoted":null}"#,
            r#"{"type":"not"}"#,
            r#"{"type":"not","child":null}"#,
            r#"{"type":"and"}"#,
            r#"{"type":"and","children":null}"#,
            r#"{"type":"or"}"#,
            r#"{"type":"or","children":null}"#,
            r#"{"type":"field"}"#,
            r#"{"type":"field","field":"name"}"#,
            r#"{"type":"field","child":{"type":"term","value":"a","quoted":false}}"#,
            r#"{"type":"field","field":"unknown","child":{"type":"term","value":"a","quoted":false}}"#,
            r#"{"type":"field","field":null,"child":{"type":"term","value":"a","quoted":false}}"#,
            r#"{"type":"field","field":"name","child":null}"#,
        ];

        for raw in invalid_cases {
            assert!(
                serde_json::from_str::<QueryAstNode>(raw).is_err(),
                "expected deserialization error for {raw}"
            );
        }

        // Extra unknown fields are ignored for forward compatibility.
        let forward_compat: QueryAstNode = serde_json::from_str(
            r#"{"type":"term","value":"a","quoted":false,"future_field":123}"#,
        )
        .expect("unknown fields should be ignored");
        assert_eq!(forward_compat, ast_term("a", false));

        let forward_field: QueryAstNode = serde_json::from_str(
            r#"{"type":"field","field":"files","child":{"type":"term","value":"a","quoted":false},"future":true}"#,
        )
        .expect("unknown fields on field variant should be ignored");
        assert_eq!(
            forward_field,
            QueryAstNode::Field {
                field: QueryField::Files,
                child: Box::new(ast_term("a", false)),
            }
        );
    }

    #[test]
    fn field_scope_valid_parsing_and_ast_round_trip() {
        assert_ast_round_trip(
            "name:ubuntu",
            &QueryAstNode::Field {
                field: QueryField::Name,
                child: Box::new(ast_term("ubuntu", false)),
            },
            r#"{"type":"field","field":"name","child":{"type":"term","value":"ubuntu","quoted":false}}"#,
        );
        assert_ast_round_trip(
            "files:mkv",
            &QueryAstNode::Field {
                field: QueryField::Files,
                child: Box::new(ast_term("mkv", false)),
            },
            r#"{"type":"field","field":"files","child":{"type":"term","value":"mkv","quoted":false}}"#,
        );
        assert_ast_round_trip(
            r#"name:"foo bar""#,
            &QueryAstNode::Field {
                field: QueryField::Name,
                child: Box::new(ast_term("foo bar", true)),
            },
            r#"{"type":"field","field":"name","child":{"type":"term","value":"foo bar","quoted":true}}"#,
        );
        assert_ast_round_trip(
            "name:(ubuntu OR debian)",
            &QueryAstNode::Field {
                field: QueryField::Name,
                child: Box::new(QueryAstNode::Or {
                    children: vec![ast_term("ubuntu", false), ast_term("debian", false)],
                }),
            },
            r#"{"type":"field","field":"name","child":{"type":"or","children":[{"type":"term","value":"ubuntu","quoted":false},{"type":"term","value":"debian","quoted":false}]}}"#,
        );
        assert_ast_round_trip(
            "name:(ubuntu debian)",
            &QueryAstNode::Field {
                field: QueryField::Name,
                child: Box::new(QueryAstNode::And {
                    children: vec![ast_term("ubuntu", false), ast_term("debian", false)],
                }),
            },
            r#"{"type":"field","field":"name","child":{"type":"and","children":[{"type":"term","value":"ubuntu","quoted":false},{"type":"term","value":"debian","quoted":false}]}}"#,
        );
        assert_ast_round_trip(
            "ubuntu name:lts",
            &QueryAstNode::And {
                children: vec![
                    ast_term("ubuntu", false),
                    QueryAstNode::Field {
                        field: QueryField::Name,
                        child: Box::new(ast_term("lts", false)),
                    },
                ],
            },
            r#"{"type":"and","children":[{"type":"term","value":"ubuntu","quoted":false},{"type":"field","field":"name","child":{"type":"term","value":"lts","quoted":false}}]}"#,
        );
        assert_ast_round_trip(
            "name:ubuntu files:iso",
            &QueryAstNode::And {
                children: vec![
                    QueryAstNode::Field {
                        field: QueryField::Name,
                        child: Box::new(ast_term("ubuntu", false)),
                    },
                    QueryAstNode::Field {
                        field: QueryField::Files,
                        child: Box::new(ast_term("iso", false)),
                    },
                ],
            },
            r#"{"type":"and","children":[{"type":"field","field":"name","child":{"type":"term","value":"ubuntu","quoted":false}},{"type":"field","field":"files","child":{"type":"term","value":"iso","quoted":false}}]}"#,
        );
        assert_ast_round_trip(
            "name:re:zero",
            &QueryAstNode::Field {
                field: QueryField::Name,
                child: Box::new(ast_term("re:zero", false)),
            },
            r#"{"type":"field","field":"name","child":{"type":"term","value":"re:zero","quoted":false}}"#,
        );
    }

    #[test]
    fn colon_literals_and_field_depth_boundaries() {
        for (raw, value, quoted) in [
            ("re:zero", "re:zero", false),
            ("http://example.com", "http://example.com", false),
            ("NAME:foo", "NAME:foo", false),
            ("FILES:foo", "FILES:foo", false),
            (r#""name:foo""#, "name:foo", true),
        ] {
            assert_eq!(
                ParsedQuery::parse(raw).expect("valid literal").to_ast(),
                ast_term(value, quoted),
                "expected literal term for {raw}"
            );
        }

        assert_eq!(
            ParsedQuery::parse("name:()"),
            Err(QueryError::EmptyParens { offset: 5 })
        );
        assert_eq!(
            ParsedQuery::parse(r#"name:"""#),
            Err(QueryError::EmptyQuotedTerm { offset: 5 })
        );

        // Field scope counts toward MAX_QUERY_DEPTH (1 for `name:` + 31 parens = 32 ok, 32 parens = 33 err).
        let depth_32 = format!("name:{}a{}", "(".repeat(31), ")".repeat(31));
        assert!(ParsedQuery::parse(&depth_32).is_ok());
        let depth_33 = format!("name:{}a{}", "(".repeat(32), ")".repeat(32));
        assert_eq!(
            ParsedQuery::parse(&depth_33),
            Err(QueryError::NestingTooDeep {
                max: MAX_QUERY_DEPTH,
            })
        );
    }

    #[test]
    fn field_scope_context_unwinding() {
        // Exiting `name:(...)` leaves subsequent sibling terms unscoped and allows `NOT`.
        assert_eq!(
            ParsedQuery::parse("name:(a) b").unwrap().to_ast(),
            QueryAstNode::And {
                children: vec![
                    QueryAstNode::Field {
                        field: QueryField::Name,
                        child: Box::new(ast_term("a", false)),
                    },
                    ast_term("b", false),
                ],
            }
        );
        assert_eq!(
            ParsedQuery::parse("name:(a) NOT b").unwrap().to_ast(),
            QueryAstNode::And {
                children: vec![
                    QueryAstNode::Field {
                        field: QueryField::Name,
                        child: Box::new(ast_term("a", false)),
                    },
                    QueryAstNode::Not {
                        child: Box::new(ast_term("b", false)),
                    },
                ],
            }
        );

        // Exiting `NOT` allows subsequent field-scoped siblings.
        assert_eq!(
            ParsedQuery::parse("NOT a name:b").unwrap().to_ast(),
            QueryAstNode::And {
                children: vec![
                    QueryAstNode::Not {
                        child: Box::new(ast_term("a", false)),
                    },
                    QueryAstNode::Field {
                        field: QueryField::Name,
                        child: Box::new(ast_term("b", false)),
                    },
                ],
            }
        );
        assert_eq!(
            ParsedQuery::parse("NOT a OR files:b").unwrap().to_ast(),
            QueryAstNode::Or {
                children: vec![
                    QueryAstNode::Not {
                        child: Box::new(ast_term("a", false)),
                    },
                    QueryAstNode::Field {
                        field: QueryField::Files,
                        child: Box::new(ast_term("b", false)),
                    },
                ],
            }
        );
    }

    #[test]
    fn field_scope_fail_fast_errors() {
        for (missing, offset) in [
            ("name:", 0),
            ("files:", 0),
            ("name: ubuntu", 0),
            ("name:\tubuntu", 0),
            ("name:\n", 0),
            ("name:\r", 0),
            ("name:\u{3000}a", 0),
            ("(name:)", 1),
            // "東京" is 6 UTF-8 bytes + 1 space = byte offset 7.
            ("東京 name:", 7),
        ] {
            assert_eq!(
                ParsedQuery::parse(missing),
                Err(QueryError::MissingFieldOperand { offset }),
                "expected MissingFieldOperand at {offset} for {missing:?}"
            );
        }

        for (bad_ctrl, ch, offset) in [
            ("name:\0", '\0', 5),
            ("name:\x07", '\x07', 5),
            ("東京 name:\x1f", '\x1f', 12),
        ] {
            assert_eq!(
                ParsedQuery::parse(bad_ctrl),
                Err(QueryError::InvalidCharacter { ch, offset }),
                "expected InvalidCharacter for {bad_ctrl:?}"
            );
        }

        for (bad_tok, found, offset) in [("name:AND", "AND", 5), ("name:OR", "OR", 5)] {
            assert_eq!(
                ParsedQuery::parse(bad_tok),
                Err(QueryError::UnexpectedToken {
                    found: found.to_owned(),
                    offset,
                })
            );
        }

        for (negated, offset) in [
            ("name:NOT a", 5),
            ("NOT name:ubuntu", 4),
            ("NOT name:", 4),
            ("NOT (a files:b)", 7),
            ("name:(NOT a)", 6),
            ("name:(a OR (NOT b))", 12),
        ] {
            assert_eq!(
                ParsedQuery::parse(negated),
                Err(QueryError::NegatedAdvancedSyntax { offset }),
                "expected NegatedAdvancedSyntax at {offset} for {negated:?}"
            );
        }

        for (nested, offset) in [
            ("name:files:mkv", 5),
            ("name:files:", 5),
            ("name:(files:)", 6),
            ("name:(files:mkv)", 6),
            ("name:(a name:b)", 8),
        ] {
            assert_eq!(
                ParsedQuery::parse(nested),
                Err(QueryError::NestedFieldScope { offset }),
                "expected NestedFieldScope at {offset} for {nested:?}"
            );
        }

        assert_eq!(
            ParsedQuery::parse(r#"name:foo"bar""#),
            Err(QueryError::UnexpectedQuote { offset: 8 })
        );
    }

    #[test]
    fn any_ast_deserialization_malformed_and_forward_compat() {
        for raw in [
            r#"{"type":"any"}"#,
            r#"{"type":"any","min_match":2}"#,
            r#"{"type":"any","children":[]}"#,
            r#"{"type":"any","min_match":null,"children":[]}"#,
            r#"{"type":"any","min_match":2,"children":null}"#,
        ] {
            assert!(
                serde_json::from_str::<QueryAstNode>(raw).is_err(),
                "expected deserialization error for {raw}"
            );
        }

        let forward: QueryAstNode = serde_json::from_str(
            r#"{"type":"any","min_match":1,"children":[{"type":"term","value":"a","quoted":false},{"type":"term","value":"b","quoted":false}],"future":"ok"}"#,
        )
        .expect("unknown fields on any variant should be ignored");
        assert_eq!(
            forward,
            QueryAstNode::Any {
                min_match: 1,
                children: vec![ast_term("a", false), ast_term("b", false)],
            }
        );
    }

    #[test]
    fn any_valid_parsing_and_ast_round_trip() {
        assert_ast_round_trip(
            "ANY@1(ubuntu debian)",
            &QueryAstNode::Any {
                min_match: 1,
                children: vec![ast_term("ubuntu", false), ast_term("debian", false)],
            },
            r#"{"type":"any","min_match":1,"children":[{"type":"term","value":"ubuntu","quoted":false},{"type":"term","value":"debian","quoted":false}]}"#,
        );

        assert_ast_round_trip(
            r#"ANY@2("foo bar" (b OR c) name:lts)"#,
            &QueryAstNode::Any {
                min_match: 2,
                children: vec![
                    ast_term("foo bar", true),
                    QueryAstNode::Or {
                        children: vec![ast_term("b", false), ast_term("c", false)],
                    },
                    QueryAstNode::Field {
                        field: QueryField::Name,
                        child: Box::new(ast_term("lts", false)),
                    },
                ],
            },
            r#"{"type":"any","min_match":2,"children":[{"type":"term","value":"foo bar","quoted":true},{"type":"or","children":[{"type":"term","value":"b","quoted":false},{"type":"term","value":"c","quoted":false}]},{"type":"field","field":"name","child":{"type":"term","value":"lts","quoted":false}}]}"#,
        );

        assert_ast_round_trip(
            "name:ANY@2(a b)",
            &QueryAstNode::Field {
                field: QueryField::Name,
                child: Box::new(QueryAstNode::Any {
                    min_match: 2,
                    children: vec![ast_term("a", false), ast_term("b", false)],
                }),
            },
            r#"{"type":"field","field":"name","child":{"type":"any","min_match":2,"children":[{"type":"term","value":"a","quoted":false},{"type":"term","value":"b","quoted":false}]}}"#,
        );
    }

    #[test]
    fn any_combinations_literals_depth_and_unwinding() {
        // Nested ANY, implicit AND with ANY, and mixed field clauses inside ANY.
        for raw in [
            "ANY@2(a ANY@2(b c))",
            "ANY@2(name:a files:b c)",
            "ubuntu ANY@2(a b)",
            "ANY@2(a b) lts",
            "ANY@2(a b) ANY@2(c d)",
            "files:ANY@2(mkv mp4)",
            "ANY@2(a b) NOT c",
            "NOT a ANY@2(b c)",
        ] {
            assert!(
                ParsedQuery::parse(raw).is_ok(),
                "expected valid query for {raw}"
            );
        }

        // Case-sensitive / quoted literals remain plain Term nodes.
        for (raw, value, quoted) in [
            ("any@2", "any@2", false),
            ("Any@2", "Any@2", false),
            (r#""ANY@2""#, "ANY@2", true),
            ("fooANY@2", "fooANY@2", false),
        ] {
            assert_eq!(
                ParsedQuery::parse(raw).expect("valid literal").to_ast(),
                ast_term(value, quoted)
            );
        }

        // Depth boundary: 32 nested ANY@1(...) ok, 33 fails with NestingTooDeep.
        let depth_32 = format!("{}b c{}", "ANY@1(a ".repeat(31), ")".repeat(31));
        let depth_32 = format!("ANY@1(a {depth_32})");
        assert!(ParsedQuery::parse(&depth_32).is_ok());

        let depth_33 = format!("{}b c{}", "ANY@1(a ".repeat(32), ")".repeat(32));
        let depth_33 = format!("ANY@1(a {depth_33})");
        assert_eq!(
            ParsedQuery::parse(&depth_33),
            Err(QueryError::NestingTooDeep {
                max: MAX_QUERY_DEPTH,
            })
        );
    }

    #[test]
    fn any_fail_fast_errors() {
        for (bad, offset) in [
            ("ANY@", 0),
            ("ANY@0(a b)", 0),
            ("ANY@02(a b)", 0),
            ("ANY@abc(a b)", 0),
            ("ANY@65(a b)", 0),
            ("ANY@2 (a b)", 0),
            ("ANY@2\t(a b)", 0),
            ("ANY@2", 0),
            ("ANY@2)", 0),
            (r#"ANY@2"x""#, 0),
            ("ANY@1()", 0),
            ("ANY@1(a)", 0),
            // "東京" = 6 UTF-8 bytes + 1 space = byte offset 7.
            ("東京 ANY@1(a)", 7),
        ] {
            assert_eq!(
                ParsedQuery::parse(bad),
                Err(QueryError::InvalidAny { offset }),
                "expected InvalidAny at {offset} for {bad:?}"
            );
        }

        assert_eq!(
            ParsedQuery::parse("ANY@3(a b)"),
            Err(QueryError::AnyMinExceedsClauses {
                min_match: 3,
                clause_count: 2,
                offset: 0,
            })
        );
        assert_eq!(
            ParsedQuery::parse("ANY@2(a b"),
            Err(QueryError::UnexpectedEof)
        );
        assert_eq!(
            ParsedQuery::parse("ANY@2(\0)"),
            Err(QueryError::InvalidCharacter {
                ch: '\0',
                offset: 6
            })
        );
        assert_eq!(
            ParsedQuery::parse("ANY@2\0"),
            Err(QueryError::InvalidCharacter {
                ch: '\0',
                offset: 5
            })
        );

        for (bad_tok, found, offset) in [("ANY@2(a OR b)", "OR", 8), ("ANY@2(a AND b)", "AND", 8)] {
            assert_eq!(
                ParsedQuery::parse(bad_tok),
                Err(QueryError::UnexpectedToken {
                    found: found.to_owned(),
                    offset,
                })
            );
        }

        for (negated, offset) in [
            ("ANY@2(a NOT b)", 8),
            ("ANY@2(a (b NOT c))", 11),
            ("NOT ANY@2(a)", 4),
            ("NOT ANY@2(a b)", 4),
            ("NOT (a ANY@2(b c))", 7),
        ] {
            assert_eq!(
                ParsedQuery::parse(negated),
                Err(QueryError::NegatedAdvancedSyntax { offset }),
                "expected NegatedAdvancedSyntax at {offset} for {negated:?}"
            );
        }

        assert_eq!(
            ParsedQuery::parse("name:ANY@2(files:a b)"),
            Err(QueryError::NestedFieldScope { offset: 11 })
        );
    }

    #[test]
    fn boost_weight_validation_and_serde() {
        for v in [0.001_f32, 0.5, 1.2, 2.5, 100.0] {
            let w = BoostWeight::new(v).expect("valid weight");
            assert_eq!(w.get().to_bits(), v.to_bits());
        }
        for bad in [
            0.0_f32,
            -0.0,
            -1.0,
            100.01,
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
        ] {
            assert!(BoostWeight::new(bad).is_none(), "expected None for {bad}");
        }

        // Fractional JSON serialization snapshots and round-trips.
        for (v, expected_json) in [
            (0.5_f32, "0.5"),
            (1.2_f32, "1.2"),
            (2.5_f32, "2.5"),
            (100.0_f32, "100.0"),
        ] {
            let w = BoostWeight::new(v).unwrap();
            let json = serde_json::to_string(&w).unwrap();
            assert_eq!(json, expected_json);
            let decoded: BoostWeight = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, w);
        }

        for bad_json in ["0.0", "-1.0", "100.01", r#""2""#, "null"] {
            assert!(
                serde_json::from_str::<BoostWeight>(bad_json).is_err(),
                "expected BoostWeight::deserialize error for {bad_json}"
            );
        }

        for bad_ast in [
            r#"{"type":"boost"}"#,
            r#"{"type":"boost","weight":2.0}"#,
            r#"{"type":"boost","weight":0.0,"child":{"type":"term","value":"a","quoted":false}}"#,
            r#"{"type":"boost","weight":null,"child":{"type":"term","value":"a","quoted":false}}"#,
            r#"{"type":"boost","weight":2.0,"child":null}"#,
        ] {
            assert!(
                serde_json::from_str::<QueryAstNode>(bad_ast).is_err(),
                "expected QueryAstNode::Boost error for {bad_ast}"
            );
        }

        let forward: QueryAstNode = serde_json::from_str(
            r#"{"type":"boost","weight":2.5,"child":{"type":"term","value":"a","quoted":false},"future":1}"#,
        )
        .expect("unknown fields on boost variant should be ignored");
        assert_eq!(
            forward,
            QueryAstNode::Boost {
                weight: BoostWeight::new(2.5).unwrap(),
                child: Box::new(ast_term("a", false)),
            }
        );
    }

    #[test]
    fn boost_valid_parsing_and_ast_round_trip() {
        let bw = |v: f32| BoostWeight::new(v).unwrap();

        assert_ast_round_trip(
            "ubuntu^2",
            &QueryAstNode::Boost {
                weight: bw(2.0),
                child: Box::new(ast_term("ubuntu", false)),
            },
            r#"{"type":"boost","weight":2.0,"child":{"type":"term","value":"ubuntu","quoted":false}}"#,
        );
        assert_ast_round_trip(
            r#""ubuntu lts"^2.5"#,
            &QueryAstNode::Boost {
                weight: bw(2.5),
                child: Box::new(ast_term("ubuntu lts", true)),
            },
            r#"{"type":"boost","weight":2.5,"child":{"type":"term","value":"ubuntu lts","quoted":true}}"#,
        );
        assert_ast_round_trip(
            "name:ubuntu^3",
            &QueryAstNode::Boost {
                weight: bw(3.0),
                child: Box::new(QueryAstNode::Field {
                    field: QueryField::Name,
                    child: Box::new(ast_term("ubuntu", false)),
                }),
            },
            r#"{"type":"boost","weight":3.0,"child":{"type":"field","field":"name","child":{"type":"term","value":"ubuntu","quoted":false}}}"#,
        );
        assert_ast_round_trip(
            "name:(ubuntu^3)",
            &QueryAstNode::Field {
                field: QueryField::Name,
                child: Box::new(QueryAstNode::Boost {
                    weight: bw(3.0),
                    child: Box::new(ast_term("ubuntu", false)),
                }),
            },
            r#"{"type":"field","field":"name","child":{"type":"boost","weight":3.0,"child":{"type":"term","value":"ubuntu","quoted":false}}}"#,
        );
        assert_eq!(
            ParsedQuery::parse("name:(ubuntu)^3").unwrap().to_ast(),
            ParsedQuery::parse("name:ubuntu^3").unwrap().to_ast()
        );

        for raw in [
            "(ubuntu OR debian)^0.5",
            "ANY@2(a^3 b^2 c)^4",
            "(a NOT b)^2",
            "(a AND (b NOT c))^2",
            "ubuntu^2 lts",
            "ubuntu^2 OR debian^0.5",
        ] {
            assert!(
                ParsedQuery::parse(raw).is_ok(),
                "expected valid boosted query for {raw}"
            );
        }

        assert_eq!(
            ParsedQuery::parse(r#""a^b""#).unwrap().to_ast(),
            ast_term("a^b", true)
        );
    }

    #[test]
    fn boost_fail_fast_errors() {
        for (bad, offset) in [
            ("^2", 0),
            ("ubuntu ^2", 7),
            ("東京 ^2", 7),
            ("AND^2", 3),
            ("OR^2", 2),
            ("NOT^2", 3),
            ("name:^2", 5),
            ("(^2)", 1),
            ("ANY@2(^2 a)", 6),
            ("ubuntu^", 6),
            ("東京 ubuntu^", 13),
            ("ubuntu^0", 6),
            ("ubuntu^0.0", 6),
            ("ubuntu^-1", 6),
            ("ubuntu^+2", 6),
            ("ubuntu^1e2", 6),
            ("ubuntu^2.", 6),
            ("ubuntu^.5", 6),
            ("ubuntu^100.01", 6),
            ("ubuntu^2^3", 8),
            ("ubuntu^abc", 6),
            ("ubuntu^2foo", 6),
            ("(NOT a)^2", 7),
            ("((NOT a))^2", 9),
            ("(NOT NOT a)^2", 11),
            ("(NOT a AND NOT b)^2", 17),
            ("(NOT a OR b)^2", 12),
            ("(a AND (b OR NOT c))^2", 20),
            ("(a AND (NOT b AND NOT c))^2", 25),
            ("(a NOT (NOT b))^2", 15),
        ] {
            assert_eq!(
                ParsedQuery::parse(bad),
                Err(QueryError::InvalidBoost { offset }),
                "expected InvalidBoost at {offset} for {bad:?}"
            );
        }

        assert_eq!(
            ParsedQuery::parse("ANY@2^3"),
            Err(QueryError::InvalidAny { offset: 0 })
        );
        assert_eq!(
            ParsedQuery::parse("ubuntu^\0"),
            Err(QueryError::InvalidCharacter {
                ch: '\0',
                offset: 7
            })
        );

        for (negated, offset) in [("NOT ubuntu^2", 10), ("NOT (a^2)", 6), ("NOT (a)^2", 7)] {
            assert_eq!(
                ParsedQuery::parse(negated),
                Err(QueryError::NegatedAdvancedSyntax { offset }),
                "expected NegatedAdvancedSyntax at {offset} for {negated:?}"
            );
        }
    }

    #[test]
    fn near_ast_deserialization_malformed_and_forward_compat() {
        for raw in [
            r#"{"type":"near"}"#,
            r#"{"type":"near","slop":2}"#,
            r#"{"type":"near","terms":[]}"#,
            r#"{"type":"near","slop":null,"terms":[]}"#,
            r#"{"type":"near","slop":2,"terms":null}"#,
            r#"{"type":"near","slop":-1,"terms":[]}"#,
            r#"{"type":"near","slop":2,"terms":[{"value":"a"}]}"#,
        ] {
            assert!(
                serde_json::from_str::<QueryAstNode>(raw).is_err(),
                "expected deserialization error for {raw}"
            );
        }

        let forward: QueryAstNode = serde_json::from_str(
            r#"{"type":"near","slop":2,"terms":[{"value":"a","quoted":false},{"value":"b","quoted":true}],"future":true}"#,
        )
        .expect("unknown fields on near variant should be ignored");
        assert_eq!(
            forward,
            QueryAstNode::Near {
                slop: 2,
                terms: vec![
                    NearTermAst {
                        value: "a".to_owned(),
                        quoted: false,
                    },
                    NearTermAst {
                        value: "b".to_owned(),
                        quoted: true,
                    },
                ],
            }
        );
    }

    #[test]
    fn near_valid_parsing_ast_and_flags() {
        assert_ast_round_trip(
            r#"NEAR@2(ubuntu "24.04")"#,
            &QueryAstNode::Near {
                slop: 2,
                terms: vec![
                    NearTermAst {
                        value: "ubuntu".to_owned(),
                        quoted: false,
                    },
                    NearTermAst {
                        value: "24.04".to_owned(),
                        quoted: true,
                    },
                ],
            },
            r#"{"type":"near","slop":2,"terms":[{"value":"ubuntu","quoted":false},{"value":"24.04","quoted":true}]}"#,
        );

        let exact = ParsedQuery::parse("NEAR@0(a b)").unwrap();
        assert!(exact.contains_near());
        assert!(!exact.contains_sloppy_near());

        let sloppy = ParsedQuery::parse("name:NEAR@20(a b)^3").unwrap();
        assert!(sloppy.contains_near());
        assert!(sloppy.contains_sloppy_near());
        assert!(matches!(
            sloppy.to_ast(),
            QueryAstNode::Boost {
                child,
                ..
            } if matches!(*child, QueryAstNode::Field { field: QueryField::Name, .. })
        ));

        for raw in [
            "files:NEAR@2(a b)",
            "NEAR@2(a b)^3",
            "ANY@2(NEAR@2(a b) c)",
            "ubuntu NEAR@2(a b)",
            "NEAR@2(a b) lts",
            "NEAR@2(a b) NEAR@1(c d)",
            "(NEAR@2(a b) NOT c)^2",
        ] {
            let parsed = ParsedQuery::parse(raw).unwrap();
            assert!(parsed.contains_near(), "expected contains_near for {raw}");
            assert!(
                parsed.contains_sloppy_near(),
                "expected contains_sloppy_near for {raw}"
            );
        }

        // Case-sensitive / quoted literals remain plain Term nodes.
        for (raw, value, quoted) in [
            ("near@2", "near@2", false),
            ("Near@2", "Near@2", false),
            ("fooNEAR@2", "fooNEAR@2", false),
            (r#""NEAR@2""#, "NEAR@2", true),
        ] {
            let parsed = ParsedQuery::parse(raw).unwrap();
            assert!(!parsed.contains_near());
            assert!(!parsed.contains_sloppy_near());
            assert_eq!(parsed.to_ast(), ast_term(value, quoted));
        }
    }

    #[test]
    fn near_depth_term_caps_and_fail_fast_errors() {
        // Depth 32 ok, 33 err.
        let ok_depth = format!("{}NEAR@2(a b){}", "(".repeat(31), ")".repeat(31));
        assert!(ParsedQuery::parse(&ok_depth).is_ok());
        let err_depth = format!("{}NEAR@2(a b){}", "(".repeat(32), ")".repeat(32));
        assert_eq!(
            ParsedQuery::parse(&err_depth),
            Err(QueryError::NestingTooDeep {
                max: MAX_QUERY_DEPTH,
            })
        );

        // Term cap: 64 inside NEAR@2 ok, 65 err.
        let terms_64 = vec!["t"; 64].join(" ");
        assert!(ParsedQuery::parse(&format!("NEAR@2({terms_64})")).is_ok());
        let terms_65 = vec!["t"; 65].join(" ");
        assert_eq!(
            ParsedQuery::parse(&format!("NEAR@2({terms_65})")),
            Err(QueryError::TooManyTerms {
                max: MAX_QUERY_TERMS,
            })
        );

        for (bad, offset) in [
            ("NEAR@", 0),
            ("NEAR@01(a b)", 0),
            ("NEAR@-1(a b)", 0),
            ("NEAR@+1(a b)", 0),
            ("NEAR@abc(a b)", 0),
            ("NEAR@21(a b)", 0),
            ("NEAR@2 (a b)", 0),
            ("NEAR@2", 0),
            ("NEAR@2^3", 0),
            ("NEAR@2()", 0),
            ("NEAR@2(ubuntu)", 0),
            ("NEAR@2(a AND b)", 9),
            ("NEAR@2(a OR b)", 9),
            ("NEAR@2(a NOT b)", 9),
            ("NEAR@2((a) b)", 7),
            ("NEAR@2(name:a b)", 7),
            ("NEAR@2(NEAR@1(a b) c)", 7),
            ("NEAR@2(ANY@2(a b) c)", 7),
            ("NEAR@2(a^2 b)", 8),
            // "東京" = 6 UTF-8 bytes + 1 space = byte offset 7.
            ("東京 NEAR@21(a b)", 7),
        ] {
            assert_eq!(
                ParsedQuery::parse(bad),
                Err(QueryError::InvalidNear { offset }),
                "expected InvalidNear at {offset} for {bad:?}"
            );
        }

        assert_eq!(
            ParsedQuery::parse("NEAR@2(a b"),
            Err(QueryError::UnexpectedEof)
        );
        assert_eq!(
            ParsedQuery::parse("NEAR@2(\0)"),
            Err(QueryError::InvalidCharacter {
                ch: '\0',
                offset: 7
            })
        );
        for (negated, offset) in [("NOT NEAR@2(a b)", 4), ("NOT (a NEAR@2(b c))", 7)] {
            assert_eq!(
                ParsedQuery::parse(negated),
                Err(QueryError::NegatedAdvancedSyntax { offset }),
                "expected NegatedAdvancedSyntax at {offset} for {negated:?}"
            );
        }
    }
}
