//! Deterministic multilingual text normalization, UAX #24 script-aware segmentation,
//! Mode-A CJK/unspaced bigram emission, and Tantivy `PreTokenizedString` builders.

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::OnceLock;

use bt_config::SearchIndexConfigResolved;
use bt_protocol::metainfo::TorrentFile;
use icu_casemap::CaseMapperBorrowed;
use icu_normalizer::{ComposingNormalizerBorrowed, DecomposingNormalizerBorrowed};
use icu_properties::CodePointMapData;
use icu_properties::CodePointSetData;
use icu_properties::props::{DefaultIgnorableCodePoint, GeneralCategory, Script};
use icu_properties::script::ScriptWithExtensions;
use tantivy::tokenizer::{PreTokenizedString, Token};

use crate::error::SearchError;

/// Version tag persisted in Tantivy `meta.json` commit payloads.
///
/// Bump whenever normalization, segmentation, or emission rules change incompatibly.
pub const CURRENT_TOKENIZER_VERSION: u32 = 1;

/// Explicit position gap inserted between distinct non-empty `files` path components so
/// multi-word phrases never match across directory or sibling-file boundaries.
pub const FILE_COMPONENT_POSITION_GAP: usize = 100;

/// Tokenization limits controlling per-field token caps and maximum token byte length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TokenizerConfig {
    /// Maximum tokens indexed from a torrent's `name` field.
    pub max_name_tokens: NonZeroUsize,
    /// Maximum tokens indexed across deduplicated `files` path components.
    pub max_file_tokens: NonZeroUsize,
    /// Maximum UTF-8 byte length of any emitted token.
    pub max_token_bytes: NonZeroUsize,
}

impl From<&SearchIndexConfigResolved> for TokenizerConfig {
    fn from(cfg: &SearchIndexConfigResolved) -> Self {
        Self {
            max_name_tokens: cfg.max_indexed_name_tokens,
            max_file_tokens: cfg.max_indexed_file_tokens,
            max_token_bytes: cfg.max_token_bytes,
        }
    }
}

/// Controls whether unspaced scripts emit overlapping bigrams (`Index`) or strided bigrams (`Query`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenizeMode {
    /// Emit all overlapping `(L - 1)` bigrams for unspaced runs of length `L >= 2`, skipping
    /// oversized tokens while preserving position increments.
    Index,
    /// Emit Mode-A strided bigrams for unspaced runs of length `L >= 2`, failing fast if any
    /// token exceeds `max_token_bytes`.
    Query,
}

/// A single normalized, position-tagged token emitted by the tokenizer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmittedToken {
    /// Zero-based token position in the field stream.
    pub position: usize,
    /// Normalized UTF-8 token text.
    pub text: String,
}

static T2S_HAN_MAP: OnceLock<HashMap<char, char>> = OnceLock::new();

fn t2s_map() -> &'static HashMap<char, char> {
    T2S_HAN_MAP.get_or_init(build_t2s_han_map)
}

fn nfkc_casefold(input: &str) -> String {
    let nfkc = ComposingNormalizerBorrowed::new_nfkc();
    let casemap = CaseMapperBorrowed::new();
    let ignorables = CodePointSetData::new::<DefaultIgnorableCodePoint>();

    let pass1 = nfkc.normalize(input);
    let folded = casemap.fold_string(&pass1);

    let mut filtered = String::with_capacity(folded.len());
    let mut had_ignorable = false;
    for ch in folded.chars() {
        if ignorables.contains(ch) {
            had_ignorable = true;
        } else {
            filtered.push(ch);
        }
    }

    if !had_ignorable && nfkc.is_normalized(&filtered) {
        filtered
    } else {
        nfkc.normalize(&filtered).into_owned()
    }
}

fn build_t2s_han_map() -> HashMap<char, char> {
    let nfkc = ComposingNormalizerBorrowed::new_nfkc();
    let script_map = CodePointMapData::<Script>::new();
    let mut raw_map = HashMap::new();
    let mut utf8_buf = [0_u8; 4];

    for range in script_map.iter_ranges_for_value(Script::Han) {
        for cp in range {
            let Some(ch) = char::from_u32(cp) else {
                continue;
            };
            let s = ch.encode_utf8(&mut utf8_buf);
            let converted = fast2s::convert(s);
            let normalized = nfkc.normalize(&converted);
            let mut chars = normalized.chars();
            if let (Some(target), None) = (chars.next(), chars.next())
                && target != ch
            {
                raw_map.insert(ch, target);
            }
        }
    }

    // Resolve any multi-hop mappings to a stable fixed point so `normalize_text` is idempotent.
    let mut resolved = HashMap::with_capacity(raw_map.len());
    for (&src, &initial_target) in &raw_map {
        let mut cur = initial_target;
        for _ in 0..8 {
            let Some(&next) = raw_map.get(&cur) else {
                break;
            };
            if next == cur || next == src {
                break;
            }
            cur = next;
        }
        if cur != src {
            let cur_str: &str = cur.encode_utf8(&mut utf8_buf);
            if nfkc_casefold(cur_str) == cur_str {
                resolved.insert(src, cur);
            }
        }
    }

    resolved
}

/// Applies the deterministic multilingual normalization pipeline:
///
/// 1. `NFKC_Casefold` (`NFKC` -> Unicode full case folding -> drop `Default_Ignorable_Code_Point` -> `NFKC`).
/// 2. 1-to-1 Traditional -> Simplified Chinese Han mapping across all `Script::Han` blocks.
/// 3. Latin-only diacritic stripping tracking `in_latin_base` (preserving Japanese dakuten,
///    Cyrillic `ё`/`й`, Greek, Thai, and other non-Latin combining marks).
#[must_use]
pub fn normalize_text(input: &str) -> String {
    let step1 = nfkc_casefold(input);
    let t2s = t2s_map();
    let swe = ScriptWithExtensions::new();
    let gc_map = CodePointMapData::<GeneralCategory>::new();
    let nfd = DecomposingNormalizerBorrowed::new_nfd();

    let mut out = String::with_capacity(step1.len());
    let mut in_latin_base = false;
    let mut utf8_buf = [0_u8; 4];

    for raw_ch in step1.chars() {
        let ch = t2s.get(&raw_ch).copied().unwrap_or(raw_ch);
        if swe.get_script_val(ch) == Script::Latin {
            in_latin_base = true;
            if ch.is_ascii() {
                out.push(ch);
            } else {
                let decomposed = nfd.normalize(ch.encode_utf8(&mut utf8_buf));
                for d in decomposed.chars() {
                    if gc_map.get(d) != GeneralCategory::NonspacingMark {
                        out.push(d);
                    }
                }
            }
        } else if gc_map.get(ch) == GeneralCategory::NonspacingMark {
            if !in_latin_base {
                out.push(ch);
            }
        } else {
            in_latin_base = false;
            out.push(ch);
        }
    }

    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnspacedGroup {
    Cjk,
    Hangul,
    Other(Script),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CharClass {
    CombiningMark,
    Digit,
    Unspaced(UnspacedGroup),
    Spaced(Script),
    Separator,
}

fn classify_char(
    ch: char,
    gc_map: icu_properties::CodePointMapDataBorrowed<'_, GeneralCategory>,
    swe: icu_properties::script::ScriptWithExtensionsBorrowed<'_>,
) -> CharClass {
    let gc = gc_map.get(ch);
    if matches!(
        gc,
        GeneralCategory::NonspacingMark | GeneralCategory::SpacingMark
    ) {
        return CharClass::CombiningMark;
    }
    if gc == GeneralCategory::DecimalNumber {
        return CharClass::Digit;
    }

    let is_letter = matches!(
        gc,
        GeneralCategory::UppercaseLetter
            | GeneralCategory::LowercaseLetter
            | GeneralCategory::TitlecaseLetter
            | GeneralCategory::ModifierLetter
            | GeneralCategory::OtherLetter
    ) || ch == '\u{3007}';
    if !is_letter {
        return CharClass::Separator;
    }

    let script = swe.get_script_val(ch);
    if matches!(script, Script::Han | Script::Hiragana | Script::Katakana) {
        return CharClass::Unspaced(UnspacedGroup::Cjk);
    }
    if script == Script::Common {
        let scx = swe.get_script_extensions_val(ch);
        if scx.contains(&Script::Han)
            || scx.contains(&Script::Hiragana)
            || scx.contains(&Script::Katakana)
        {
            return CharClass::Unspaced(UnspacedGroup::Cjk);
        }
    }
    if script == Script::Hangul {
        return CharClass::Unspaced(UnspacedGroup::Hangul);
    }
    if matches!(
        script,
        Script::Thai | Script::Lao | Script::Khmer | Script::Myanmar | Script::Tibetan
    ) {
        return CharClass::Unspaced(UnspacedGroup::Other(script));
    }

    CharClass::Spaced(script)
}

#[derive(Debug, Clone)]
struct BoundedBuf {
    buf: String,
    overflowed: bool,
}

impl BoundedBuf {
    fn from_char(ch: char, max_bytes: usize) -> Self {
        let mut out = Self {
            buf: String::new(),
            overflowed: false,
        };
        out.push_char(ch, max_bytes);
        out
    }

    fn push_char(&mut self, ch: char, max_bytes: usize) {
        if self.overflowed {
            return;
        }
        if self.buf.len().saturating_add(ch.len_utf8()) > max_bytes {
            self.overflowed = true;
            self.buf.clear();
        } else {
            self.buf.push(ch);
        }
    }
}

#[derive(Debug)]
enum ActiveRun {
    Empty,
    Digits(BoundedBuf),
    Spaced {
        script: Script,
        buf: BoundedBuf,
    },
    Unspaced {
        group: UnspacedGroup,
        clusters: Vec<BoundedBuf>,
        emittable_bigrams: usize,
    },
}

struct EmitContext<'a> {
    raw_input: &'a str,
    mode: TokenizeMode,
    max_token_bytes: usize,
    pos: usize,
    remaining_budget: usize,
    out: &'a mut Vec<EmittedToken>,
}

impl EmitContext<'_> {
    fn flush(&mut self, run: ActiveRun) -> Result<(), SearchError> {
        match run {
            ActiveRun::Empty => Ok(()),
            ActiveRun::Digits(buf) | ActiveRun::Spaced { buf, .. } => self.flush_linear(&buf),
            ActiveRun::Unspaced { clusters, .. } => self.flush_unspaced(&clusters),
        }
    }

    fn flush_linear(&mut self, buf: &BoundedBuf) -> Result<(), SearchError> {
        if buf.overflowed || buf.buf.len() > self.max_token_bytes {
            if self.mode == TokenizeMode::Query {
                return Err(SearchError::UnindexableQueryTerm {
                    term: self.raw_input.to_owned(),
                    reason: "token exceeds max_token_bytes",
                });
            }
            self.pos = self.pos.saturating_add(1);
            return Ok(());
        }
        if !buf.buf.is_empty() {
            if self.remaining_budget > 0 {
                self.out.push(EmittedToken {
                    position: self.pos,
                    text: buf.buf.clone(),
                });
                self.remaining_budget -= 1;
            }
            self.pos = self.pos.saturating_add(1);
        }
        Ok(())
    }

    fn flush_unspaced(&mut self, clusters: &[BoundedBuf]) -> Result<(), SearchError> {
        let len = clusters.len();
        if len == 0 {
            return Ok(());
        }
        if len == 1 {
            return self.flush_linear(&clusters[0]);
        }

        match self.mode {
            TokenizeMode::Index => {
                for (i, pair) in clusters.windows(2).enumerate() {
                    if self.remaining_budget == 0 {
                        break;
                    }
                    let (a, b) = (&pair[0], &pair[1]);
                    let total_len = a.buf.len().saturating_add(b.buf.len());
                    if !a.overflowed && !b.overflowed && total_len <= self.max_token_bytes {
                        let mut bigram = String::with_capacity(total_len);
                        bigram.push_str(&a.buf);
                        bigram.push_str(&b.buf);
                        self.out.push(EmittedToken {
                            position: self.pos.saturating_add(i),
                            text: bigram,
                        });
                        self.remaining_budget -= 1;
                    }
                }
            }
            TokenizeMode::Query => {
                for i in (0..(len - 1)).step_by(2) {
                    self.emit_query_bigram(&clusters[i], &clusters[i + 1], i)?;
                }
                if len % 2 == 1 {
                    let tail_idx = len - 2;
                    self.emit_query_bigram(&clusters[tail_idx], &clusters[tail_idx + 1], tail_idx)?;
                }
            }
        }

        self.pos = self.pos.saturating_add(len - 1);
        Ok(())
    }

    fn emit_query_bigram(
        &mut self,
        a: &BoundedBuf,
        b: &BoundedBuf,
        offset: usize,
    ) -> Result<(), SearchError> {
        let total_len = a.buf.len().saturating_add(b.buf.len());
        if a.overflowed || b.overflowed || total_len > self.max_token_bytes {
            return Err(SearchError::UnindexableQueryTerm {
                term: self.raw_input.to_owned(),
                reason: "token exceeds max_token_bytes",
            });
        }
        let mut bigram = String::with_capacity(total_len);
        bigram.push_str(&a.buf);
        bigram.push_str(&b.buf);
        self.out.push(EmittedToken {
            position: self.pos.saturating_add(offset),
            text: bigram,
        });
        Ok(())
    }
}

fn can_emit_bigram(a: &BoundedBuf, b: &BoundedBuf, max_token_bytes: usize) -> bool {
    !a.overflowed && !b.overflowed && a.buf.len().saturating_add(b.buf.len()) <= max_token_bytes
}

fn tokenize_with_budget(
    raw_input: &str,
    mode: TokenizeMode,
    start_pos: usize,
    budget: usize,
    max_token_bytes: usize,
) -> Result<(Vec<EmittedToken>, usize), SearchError> {
    if mode == TokenizeMode::Index && budget == 0 {
        return Ok((Vec::new(), start_pos));
    }

    let normalized = normalize_text(raw_input);
    let swe = ScriptWithExtensions::new();
    let gc_map = CodePointMapData::<GeneralCategory>::new();

    let mut emitted = Vec::new();
    let mut ctx = EmitContext {
        raw_input,
        mode,
        max_token_bytes,
        pos: start_pos,
        remaining_budget: budget,
        out: &mut emitted,
    };
    let mut active = ActiveRun::Empty;

    for ch in normalized.chars() {
        if mode == TokenizeMode::Index && ctx.remaining_budget == 0 {
            break;
        }
        match classify_char(ch, gc_map, swe) {
            CharClass::CombiningMark => match &mut active {
                ActiveRun::Empty => {}
                ActiveRun::Digits(buf) | ActiveRun::Spaced { buf, .. } => {
                    buf.push_char(ch, max_token_bytes);
                }
                ActiveRun::Unspaced { clusters, .. } => {
                    if let Some(last) = clusters.last_mut() {
                        last.push_char(ch, max_token_bytes);
                    }
                }
            },
            CharClass::Digit => match &mut active {
                ActiveRun::Empty => {
                    active = ActiveRun::Digits(BoundedBuf::from_char(ch, max_token_bytes));
                }
                ActiveRun::Digits(buf) | ActiveRun::Spaced { buf, .. } => {
                    buf.push_char(ch, max_token_bytes);
                }
                ActiveRun::Unspaced { .. } => {
                    let prev = std::mem::replace(&mut active, ActiveRun::Empty);
                    ctx.flush(prev)?;
                    if mode == TokenizeMode::Index && ctx.remaining_budget == 0 {
                        break;
                    }
                    active = ActiveRun::Digits(BoundedBuf::from_char(ch, max_token_bytes));
                }
            },
            CharClass::Spaced(script) => {
                active = advance_spaced_run(active, script, ch, &mut ctx)?;
            }
            CharClass::Unspaced(group) => {
                let (next_active, stop) = advance_unspaced_run(active, group, ch, &mut ctx)?;
                active = next_active;
                if stop {
                    break;
                }
            }
            CharClass::Separator => {
                let prev = std::mem::replace(&mut active, ActiveRun::Empty);
                ctx.flush(prev)?;
            }
        }
    }

    ctx.flush(active)?;
    let next_pos = ctx.pos;
    Ok((emitted, next_pos))
}

fn advance_spaced_run(
    active: ActiveRun,
    script: Script,
    ch: char,
    ctx: &mut EmitContext<'_>,
) -> Result<ActiveRun, SearchError> {
    let max_bytes = ctx.max_token_bytes;
    match active {
        ActiveRun::Empty => Ok(ActiveRun::Spaced {
            script,
            buf: BoundedBuf::from_char(ch, max_bytes),
        }),
        ActiveRun::Digits(mut buf) => {
            buf.push_char(ch, max_bytes);
            Ok(ActiveRun::Spaced { script, buf })
        }
        ActiveRun::Spaced {
            script: cur_script,
            mut buf,
        } if cur_script == script => {
            buf.push_char(ch, max_bytes);
            Ok(ActiveRun::Spaced { script, buf })
        }
        other => {
            ctx.flush(other)?;
            if ctx.mode == TokenizeMode::Index && ctx.remaining_budget == 0 {
                return Ok(ActiveRun::Empty);
            }
            Ok(ActiveRun::Spaced {
                script,
                buf: BoundedBuf::from_char(ch, max_bytes),
            })
        }
    }
}

fn advance_unspaced_run(
    active: ActiveRun,
    group: UnspacedGroup,
    ch: char,
    ctx: &mut EmitContext<'_>,
) -> Result<(ActiveRun, bool), SearchError> {
    let max_bytes = ctx.max_token_bytes;
    match active {
        ActiveRun::Unspaced {
            group: cur_group,
            mut clusters,
            mut emittable_bigrams,
        } if cur_group == group => {
            if let [.., prev, last] = clusters.as_slice()
                && can_emit_bigram(prev, last, max_bytes)
            {
                emittable_bigrams += 1;
            }
            if ctx.mode == TokenizeMode::Index && emittable_bigrams >= ctx.remaining_budget {
                return Ok((
                    ActiveRun::Unspaced {
                        group: cur_group,
                        clusters,
                        emittable_bigrams,
                    },
                    true,
                ));
            }
            clusters.push(BoundedBuf::from_char(ch, max_bytes));
            Ok((
                ActiveRun::Unspaced {
                    group: cur_group,
                    clusters,
                    emittable_bigrams,
                },
                false,
            ))
        }
        other => {
            ctx.flush(other)?;
            if ctx.mode == TokenizeMode::Index && ctx.remaining_budget == 0 {
                return Ok((ActiveRun::Empty, true));
            }
            Ok((
                ActiveRun::Unspaced {
                    group,
                    clusters: vec![BoundedBuf::from_char(ch, max_bytes)],
                    emittable_bigrams: 0,
                },
                false,
            ))
        }
    }
}

/// Tokenizes arbitrary text in `Index` or `Query` mode using `cfg.max_token_bytes`.
///
/// In `Index` mode, tokens exceeding `cfg.max_token_bytes` are skipped while advancing position.
/// In `Query` mode, any token exceeding `cfg.max_token_bytes` fails fast with
/// [`SearchError::UnindexableQueryTerm`].
///
/// # Errors
///
/// Returns [`SearchError::UnindexableQueryTerm`] in [`TokenizeMode::Query`] when any token
/// exceeds `cfg.max_token_bytes`.
pub fn tokenize_text(
    input: &str,
    mode: TokenizeMode,
    cfg: &TokenizerConfig,
) -> Result<Vec<EmittedToken>, SearchError> {
    let (tokens, _) = tokenize_with_budget(input, mode, 0, usize::MAX, cfg.max_token_bytes.get())?;
    Ok(tokens)
}

/// Tokenizes a single leaf query term in [`TokenizeMode::Query`], failing fast if the term
/// produces zero indexable tokens or contains an oversized token.
///
/// # Errors
///
/// Returns [`SearchError::UnindexableQueryTerm`] if `raw` yields zero tokens or any token exceeds
/// `cfg.max_token_bytes`.
pub fn tokenize_query_term(
    raw: &str,
    cfg: &TokenizerConfig,
) -> Result<Vec<EmittedToken>, SearchError> {
    let (tokens, _) = tokenize_with_budget(
        raw,
        TokenizeMode::Query,
        0,
        usize::MAX,
        cfg.max_token_bytes.get(),
    )?;
    if tokens.is_empty() {
        return Err(SearchError::UnindexableQueryTerm {
            term: raw.to_owned(),
            reason: "term produces no indexable tokens",
        });
    }
    Ok(tokens)
}

fn to_tantivy_token(tok: EmittedToken) -> Token {
    Token {
        offset_from: 0,
        offset_to: 0,
        position: tok.position,
        text: tok.text,
        position_length: 1,
    }
}

/// Builds a Tantivy [`PreTokenizedString`] for a torrent `name` capped at `cfg.max_name_tokens`.
#[must_use]
pub fn build_pre_tokenized_name(name: &str, cfg: &TokenizerConfig) -> PreTokenizedString {
    let (tokens, _) = tokenize_with_budget(
        name,
        TokenizeMode::Index,
        0,
        cfg.max_name_tokens.get(),
        cfg.max_token_bytes.get(),
    )
    .unwrap_or_default();

    PreTokenizedString {
        text: String::new(),
        tokens: tokens.into_iter().map(to_tantivy_token).collect(),
    }
}

/// Builds a Tantivy [`PreTokenizedString`] for a torrent's `files` list in stored order
/// (size-descending), deduplicating path components separated by `/` and inserting
/// [`FILE_COMPONENT_POSITION_GAP`] between non-empty tokenized components, capped at
/// `cfg.max_file_tokens`.
#[must_use]
pub fn build_pre_tokenized_files(
    files: &[TorrentFile],
    cfg: &TokenizerConfig,
) -> PreTokenizedString {
    let max_tokens = cfg.max_file_tokens.get();
    let max_bytes = cfg.max_token_bytes.get();
    let mut seen: HashSet<&str> = HashSet::new();
    let mut base_pos: usize = 0;
    let mut tokens = Vec::new();

    for file in files {
        if tokens.len() >= max_tokens {
            break;
        }
        for component in file.path.split('/') {
            if component.is_empty() || !seen.insert(component) {
                continue;
            }
            let remaining = max_tokens - tokens.len();
            if remaining == 0 {
                break;
            }
            let (comp_tokens, next_pos) = tokenize_with_budget(
                component,
                TokenizeMode::Index,
                base_pos,
                remaining,
                max_bytes,
            )
            .unwrap_or_default();
            let produced_or_advanced = !comp_tokens.is_empty() || next_pos > base_pos;
            tokens.extend(comp_tokens.into_iter().map(to_tantivy_token));
            if tokens.len() >= max_tokens {
                break;
            }
            if produced_or_advanced {
                base_pos = next_pos.saturating_add(FILE_COMPONENT_POSITION_GAP);
            }
        }
    }

    PreTokenizedString {
        text: String::new(),
        tokens,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_cfg(max_name: usize, max_file: usize, max_bytes: usize) -> TokenizerConfig {
        TokenizerConfig {
            max_name_tokens: NonZeroUsize::new(max_name).expect("non-zero"),
            max_file_tokens: NonZeroUsize::new(max_file).expect("non-zero"),
            max_token_bytes: NonZeroUsize::new(max_bytes).expect("non-zero"),
        }
    }

    fn default_cfg() -> TokenizerConfig {
        test_cfg(256, 2_048, 64)
    }

    fn idx_texts(input: &str, cfg: &TokenizerConfig) -> Vec<(usize, String)> {
        tokenize_text(input, TokenizeMode::Index, cfg)
            .expect("index tokenization never fails")
            .into_iter()
            .map(|t| (t.position, t.text))
            .collect()
    }

    fn qry_texts(input: &str, cfg: &TokenizerConfig) -> Result<Vec<(usize, String)>, SearchError> {
        tokenize_query_term(input, cfg)
            .map(|v| v.into_iter().map(|t| (t.position, t.text)).collect())
    }

    #[test]
    fn normalize_text_handles_nfkc_casefold_ignorables_and_latin_only_diacritics() {
        // Ignorable between base kana and combining dakuten composes to が in second NFKC pass.
        assert_eq!(normalize_text("か\u{200B}\u{3099}"), "が");
        assert_eq!(normalize_text("ﾊﾟ"), "パ");
        assert_eq!(
            normalize_text("Ｆｕｌｌｗｉｄｔｈ　１０８０Ｐ"),
            "fullwidth 1080p"
        );
        assert_eq!(normalize_text("Straße"), "strasse");

        // Latin diacritics stripped via in_latin_base, including Turkish İ and non-precomposed + Zalgo.
        assert_eq!(normalize_text("Pokémon"), "pokemon");
        assert_eq!(normalize_text("İstanbul"), "istanbul");
        assert_eq!(normalize_text("q\u{0301}"), "q");
        assert_eq!(normalize_text("a\u{0301}\u{0302}\u{0303}\u{0304}"), "a");

        // Non-Latin combining marks remain intact (Japanese dakuten, Cyrillic ё/й, Greek, Thai).
        assert_eq!(
            normalize_text("がぎぐげご ぱぴぷぺぽ"),
            "がぎぐげご ぱぴぷぺぽ"
        );
        assert_eq!(normalize_text("Ёжик и Йошкар-Ола"), "ёжик и йошкар-ола");
        assert_eq!(
            normalize_text("и\u{0306} a\u{0301} ф\u{0301}"),
            "й a ф\u{0301}"
        );
        assert_eq!(normalize_text("Ελλάδα"), "ελλάδα");
        assert_eq!(normalize_text("ที่"), "ที่");
    }

    #[test]
    fn normalize_text_trad_to_simp_and_idempotency_over_all_han_mappings() {
        assert_eq!(
            normalize_text("論壇 社區 進撃の巨人"),
            "论坛 社区 进击の巨人"
        );

        // Every Traditional -> Simplified mapping preserves 1-char invariant and idempotency.
        for (&src, &dst) in t2s_map() {
            assert_ne!(src, dst);
            let mut src_buf = [0_u8; 4];
            let mut dst_buf = [0_u8; 4];
            let once = normalize_text(src.encode_utf8(&mut src_buf));
            let twice = normalize_text(&once);
            assert_eq!(once, twice, "non-idempotent mapping for {src:?} -> {dst:?}");
            assert_eq!(
                once.chars().count(),
                1,
                "expected 1-char output for {src:?}, got {once:?}"
            );
            assert_eq!(normalize_text(dst.encode_utf8(&mut dst_buf)), once);
        }

        for sample in [
            "か\u{200B}\u{3099}",
            "İstanbul Pokémon q\u{0301} a\u{0301}\u{0302}",
            "論壇社區 ラーメン 日々 〆 〇 ที่ 한국어를",
            "Ёжик Ελληνικά 2026年 4K版 abcабв",
        ] {
            let once = normalize_text(sample);
            let twice = normalize_text(&once);
            assert_eq!(once, twice, "non-idempotent for {sample:?}");
        }
    }

    #[test]
    fn script_aware_segmentation_handles_punctuation_digits_mixed_scripts_and_cjk_extensions() {
        let cfg = default_cfg();

        // Script-specific punctuation & CJK radicals/strokes split tokens cleanly.
        assert_eq!(
            idx_texts("བོད།སྐད ខ្មែរ។ភាសា မြန်မာ။စာ ไทย฿บาท 一⺁二㇀三", &cfg),
            vec![
                (0, "བ\u{f7c}ད".to_owned()),
                (1, "ས\u{f90}ད".to_owned()),
                (2, "ខ\u{17d2}មែ".to_owned()),
                (3, "មែរ".to_owned()),
                (4, "ភាសា".to_owned()),
                (5, "မြန\u{103a}".to_owned()),
                (6, "န\u{103a}မာ".to_owned()),
                (7, "စာ".to_owned()),
                (8, "ไท".to_owned()),
                (9, "ทย".to_owned()),
                (10, "บา".to_owned()),
                (11, "าท".to_owned()),
                (12, "一".to_owned()),
                (13, "二".to_owned()),
                (14, "三".to_owned()),
            ]
        );

        // Digits merge with adjacent spaced letters, stay separate from unspaced scripts.
        assert_eq!(
            idx_texts("1080p x265 s01e02 4k 2026年 4K版 abcабв", &cfg),
            vec![
                (0, "1080p".to_owned()),
                (1, "x265".to_owned()),
                (2, "s01e02".to_owned()),
                (3, "4k".to_owned()),
                (4, "2026".to_owned()),
                (5, "年".to_owned()),
                (6, "4k".to_owned()),
                (7, "版".to_owned()),
                (8, "abc".to_owned()),
                (9, "абв".to_owned()),
            ]
        );

        // Unified CJK Script_Extensions Common letters (ー, 々, 〆, 〇) stay inside CJK runs.
        assert_eq!(
            idx_texts("ラーメン 日々 〆 〇五", &cfg),
            vec![
                (0, "ラー".to_owned()),
                (1, "ーメ".to_owned()),
                (2, "メン".to_owned()),
                (3, "日々".to_owned()),
                (4, "〆".to_owned()),
                (5, "〇五".to_owned()),
            ]
        );

        // Thai combining clusters and Hangul bigrams.
        assert_eq!(
            idx_texts("ที่นี่ 한국어를", &cfg),
            vec![
                (0, "ที่นี่".to_owned()),
                (1, "한국".to_owned()),
                (2, "국어".to_owned()),
                (3, "어를".to_owned()),
            ]
        );
    }

    #[test]
    fn mode_a_unspaced_emission_lengths_1_to_6_and_phrase_boundaries() {
        let cfg = default_cfg();

        // L = 1..=6 parity between overlapping Index bigrams and strided Query bigrams.
        let samples = [
            ("影", vec![(0, "影")], vec![(0, "影")]),
            ("影子", vec![(0, "影子")], vec![(0, "影子")]),
            (
                "日本語",
                vec![(0, "日本"), (1, "本语")],
                vec![(0, "日本"), (1, "本语")],
            ),
            (
                "进撃巨人",
                vec![(0, "进击"), (1, "击巨"), (2, "巨人")],
                vec![(0, "进击"), (2, "巨人")],
            ),
            (
                "甲乙丙丁戊",
                vec![(0, "甲乙"), (1, "乙丙"), (2, "丙丁"), (3, "丁戊")],
                vec![(0, "甲乙"), (2, "丙丁"), (3, "丁戊")],
            ),
            (
                "甲乙丙丁戊己",
                vec![
                    (0, "甲乙"),
                    (1, "乙丙"),
                    (2, "丙丁"),
                    (3, "丁戊"),
                    (4, "戊己"),
                ],
                vec![(0, "甲乙"), (2, "丙丁"), (4, "戊己")],
            ),
        ];

        for (text, exp_idx, exp_qry) in samples {
            assert_eq!(
                idx_texts(text, &cfg),
                exp_idx
                    .into_iter()
                    .map(|(p, s)| (p, s.to_owned()))
                    .collect::<Vec<_>>(),
                "index mismatch for {text}"
            );
            assert_eq!(
                qry_texts(text, &cfg).expect("query"),
                exp_qry
                    .into_iter()
                    .map(|(p, s)| (p, s.to_owned()))
                    .collect::<Vec<_>>(),
                "query mismatch for {text}"
            );
        }

        // Single-char title precision: "影" does not match "影子" (["影子"]).
        assert_eq!(qry_texts("影", &cfg).unwrap(), vec![(0, "影".to_owned())]);
        assert_eq!(idx_texts("影.2018", &cfg)[0], (0, "影".to_owned()));
        assert_eq!(idx_texts("影子", &cfg), vec![(0, "影子".to_owned())]);

        // Position spacing prevents "AB CD" from matching "ABCD" and "ABC DE" from matching "ABCDE".
        let ab_cd_idx = idx_texts("甲乙 丙丁", &cfg);
        assert_eq!(
            ab_cd_idx,
            vec![(0, "甲乙".to_owned()), (1, "丙丁".to_owned())]
        );
        let abcd_qry = qry_texts("甲乙丙丁", &cfg).unwrap();
        assert_eq!(
            abcd_qry,
            vec![(0, "甲乙".to_owned()), (2, "丙丁".to_owned())]
        );
        assert_ne!(
            ab_cd_idx[1].0 - ab_cd_idx[0].0,
            abcd_qry[1].0 - abcd_qry[0].0
        );

        let abc_de_idx = idx_texts("甲乙丙 丁戊", &cfg);
        assert_eq!(
            abc_de_idx,
            vec![
                (0, "甲乙".to_owned()),
                (1, "乙丙".to_owned()),
                (2, "丁戊".to_owned()),
            ]
        );
        let five_char_qry = qry_texts("甲乙丙丁戊", &cfg).unwrap();
        assert_eq!(
            five_char_qry,
            vec![
                (0, "甲乙".to_owned()),
                (2, "丙丁".to_owned()),
                (3, "丁戊".to_owned()),
            ]
        );
    }

    #[test]
    fn max_token_bytes_and_field_token_caps_enforce_exact_boundaries() {
        // Index mode skips oversized tokens while advancing pos; Query mode fails fast.
        let byte_cfg = test_cfg(256, 2_048, 8);
        assert_eq!(
            idx_texts("alpha 123456789 beta", &byte_cfg),
            vec![(0, "alpha".to_owned()), (2, "beta".to_owned())]
        );
        assert_eq!(
            idx_texts("exactly8", &byte_cfg),
            vec![(0, "exactly8".to_owned())]
        );
        assert!(matches!(
            qry_texts("123456789", &byte_cfg),
            Err(SearchError::UnindexableQueryTerm { .. })
        ));
        assert!(matches!(
            qry_texts("alpha 123456789", &byte_cfg),
            Err(SearchError::UnindexableQueryTerm { .. })
        ));
        // Unspaced query bigram exceeding max_token_bytes (3+3 = 6 > 5) fails fast.
        let cjk_byte_cfg = test_cfg(256, 2_048, 5);
        assert!(matches!(
            qry_texts("日本", &cjk_byte_cfg),
            Err(SearchError::UnindexableQueryTerm { .. })
        ));
        // Single CJK char (3 bytes <= 5) succeeds.
        assert_eq!(
            qry_texts("日", &cjk_byte_cfg).unwrap(),
            vec![(0, "日".to_owned())]
        );

        // Exact name token cap boundaries: cap - 1, cap, cap + 1 (spaced & unspaced).
        let cap_cfg = test_cfg(4, 5, 64);
        assert_eq!(
            build_pre_tokenized_name("t1 t2 t3", &cap_cfg).tokens.len(),
            3
        );
        assert_eq!(
            build_pre_tokenized_name("t1 t2 t3 t4", &cap_cfg)
                .tokens
                .len(),
            4
        );
        let capped_name = build_pre_tokenized_name("t1 t2 t3 t4 t5", &cap_cfg);
        assert_eq!(capped_name.tokens.len(), 4);
        assert_eq!(capped_name.tokens[3].text, "t4");

        // Unspaced name cap with Thai combining clusters.
        let unspaced_capped = build_pre_tokenized_name("ที่นี่ค่ะครับผม", &cap_cfg);
        assert_eq!(unspaced_capped.tokens.len(), 4);
    }

    #[test]
    fn build_pre_tokenized_files_deduplicates_gaps_skips_empty_and_enforces_cap() {
        let cfg = test_cfg(256, 5, 64);
        let files = vec![
            TorrentFile {
                path: "/season1/---/ep01.mkv".to_owned(),
                size: 5_000,
            },
            TorrentFile {
                path: "season1/ep02.mkv".to_owned(),
                size: 4_000,
            },
            TorrentFile {
                path: "season1/ep03.mkv".to_owned(),
                size: 3_000,
            },
        ];

        let pre = build_pre_tokenized_files(&files, &cfg);
        assert_eq!(pre.text, "");
        assert_eq!(pre.tokens.len(), 5);

        // "season1" (pos 0) -> "---" (0 tokens, no gap wasted) -> "ep01.mkv" (101, 102) ->
        // "season1" skipped (deduped) -> "ep02.mkv" (203, 204) -> stopped at cap 5 before ep03.
        let summary: Vec<(usize, &str)> = pre
            .tokens
            .iter()
            .map(|t| (t.position, t.text.as_str()))
            .collect();
        assert_eq!(
            summary,
            vec![
                (0, "season1"),
                (1 + FILE_COMPONENT_POSITION_GAP, "ep01"),
                (2 + FILE_COMPONENT_POSITION_GAP, "mkv"),
                (3 + 2 * FILE_COMPONENT_POSITION_GAP, "ep02"),
                (4 + 2 * FILE_COMPONENT_POSITION_GAP, "mkv"),
            ]
        );
        for tok in &pre.tokens {
            assert_eq!(tok.offset_from, 0);
            assert_eq!(tok.offset_to, 0);
            assert_eq!(tok.position_length, 1);
        }

        // Component with oversized token (skipped while advancing pos) STILL triggers gap.
        let gap_cfg = test_cfg(256, 10, 4);
        let oversized_files = vec![TorrentFile {
            path: "toolongtoken/ok".to_owned(),
            size: 100,
        }];
        let gap_pre = build_pre_tokenized_files(&oversized_files, &gap_cfg);
        assert_eq!(gap_pre.tokens.len(), 1);
        assert_eq!(gap_pre.tokens[0].text, "ok");
        assert_eq!(gap_pre.tokens[0].position, 1 + FILE_COMPONENT_POSITION_GAP);
    }

    #[test]
    fn adversarial_bom_control_zalgo_and_empty_inputs_fail_or_bound_cleanly() {
        let cfg = default_cfg();

        for empty_or_punct in [
            "",
            "   ",
            "---",
            ".",
            "\u{FEFF}",
            "\u{200B}\u{200D}",
            "\x07\x1b",
        ] {
            assert_eq!(idx_texts(empty_or_punct, &cfg), Vec::new());
            assert!(matches!(
                qry_texts(empty_or_punct, &cfg),
                Err(SearchError::UnindexableQueryTerm { .. })
            ));
        }

        // Massive 100 KB combining-mark flood on Latin and Thai must finish fast and stay bounded.
        let latin_zalgo = format!("a{}z", "\u{0301}".repeat(50_000));
        assert_eq!(idx_texts(&latin_zalgo, &cfg), vec![(0, "az".to_owned())]);

        let thai_zalgo = format!("ท{}น", "\u{0E48}".repeat(50_000));
        assert_eq!(idx_texts(&thai_zalgo, &cfg), Vec::new());

        // Massive 100 KB CJK spam hits max_name_tokens without OOM.
        let huge_cjk = "影".repeat(50_000);
        let pre = build_pre_tokenized_name(&huge_cjk, &cfg);
        assert_eq!(pre.tokens.len(), 256);
    }
}
