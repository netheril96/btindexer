# Search Query Syntax & Modes

`btindexer` supports boolean search queries across both the CLI (`btindexer search`) and the HTTP API (`GET /v1/search?q=...`). For an in-binary summary, run `btindexer search --help`.

## Search Modes

Choose an execution mode with `--mode <stream|ranked|linear>` on the CLI or `mode=<stream|ranked|linear>` on `GET /v1/search`:

- **`stream` *(default)*:** Evaluates the query against the Tantivy inverted index (`search_index/`) and streams matching rows incrementally in batches (`search.hydration_batch_size`, default `256`), hydrating full records from `metadata.db` and live swarm stats from `derived/` in `O(batch)` memory. Supports unlimited streaming or `--limit <N>`.
- **`ranked`:** Evaluates the query against the Tantivy inverted index with BM25 relevance scoring, boosting matches in torrent `name` (`search.name_boost`, default `2.5`) over `files`, and breaking ties deterministically by `(score DESC, torrent_id ASC)`. When `limit` is omitted, defaults to `search.default_ranked_limit` (`100`) and caps at `search.max_ranked_limit` (`10000`).
- **`linear`:** Explicit fallback that scans `metadata.db` sequentially using case-insensitive literal substring matching (`str::to_lowercase()` semantics with an ASCII fast path) and Kleene 3-valued `name` pre-evaluation before decompressing `files_zstd`. Use `--mode linear` for pure punctuation queries (such as `"---"`), partial substrings strictly inside a word (such as matching `"bun"` inside `"ubuntu"`), or when `search.disable_search_index: true`.

## Matching Semantics

### Indexed Modes (`stream` and `ranked`)

Indexed queries match across two tokenized fields—`name` and `files` (top-N stored `TorrentFile.path` entries capped by `crawler.filter.max_files_per_torrent`, default `50`)—using Unicode-aware multilingual normalization and script segmentation:

- **Unicode normalization (`NFKC_Casefold`):** Applies NFKC, full Unicode case folding, `Default_Ignorable_Code_Point` removal, and a canonical NFKC composition pass (fullwidth ASCII folds to ASCII, `ß` folds to `ss`, zero-width joiners/format chars are removed cleanly).
- **1-to-1 Traditional → Simplified Chinese folding:** Maps Traditional Han characters across all Unicode Han blocks cleanly to Simplified equivalents so Traditional and Simplified queries match both forms (`論壇` ↔ `论坛`, `社區` ↔ `社区`).
- **Latin-only diacritic stripping:** Removes combining nonspacing marks (`Mn`) on Latin characters (`Pokémon` → `pokemon`, `Café` → `cafe`, `İstanbul` → `istanbul`) while preserving marks in non-Latin scripts such as Japanese dakuten/handakuten (`が`, `ぱ`), Cyrillic (`ё`, `й`), Greek, and Thai/Lao/Khmer/Myanmar/Tibetan clusters.
- **Punctuation & whitespace splitting:** Whitespace, script transitions, and punctuation split text into tokens. A single query term containing internal punctuation (for example `24.04` or `re:zero`) splits into adjacent sub-tokens compiled as an ordered `PhraseQuery` (`"24 04"`, `"re zero"`).
- **Spaced scripts vs. digits:** Digits merge with adjacent spaced letters (`1080p`, `x265`, `s01e02`, `4k`), while splitting cleanly from unspaced scripts (`2026年` → `2026`, `年`; `4K版` → `4k`, `版`).
- **Mode-A unspaced script tokenization:** Unspaced scripts—CJK (`Han`, `Hiragana`, `Katakana`, plus `ー`, `々`, `〆`, `〼`, `〇`), `Hangul`, and Southeast Asian (`Thai`, `Lao`, `Khmer`, `Myanmar`, `Tibetan` cluster units)—are indexed using Mode-A overlapping tokenization:
  - A 1-character unspaced run emits a unigram (`影` matches `影.2018`, not `影子` or `影の伝説`).
  - Runs of length `>= 2` emit overlapping bigrams at index time and strided bigrams (`step_by(2)` plus trailing overlap for odd lengths) as ordered phrase queries at query time.
- **`files` path-component deduplication:** Stored file paths (`dir/subdir/file.ext`) are split on `/` and deduplicated per torrent (preserving size-descending priority) with a `100`-position gap between distinct components so queries can match across directory names and filenames without false phrase matches across `/` separators.
- **Indexing caps & unindexable terms:** Each torrent indexes up to `search.max_indexed_name_tokens` (`256`) tokens in `name`, `search.max_indexed_file_tokens` (`2048`) tokens in `files`, and skips individual tokens exceeding `search.max_token_bytes` (`64` UTF-8 bytes). In `stream` and `ranked` modes, query terms that tokenize to zero tokens (e.g., `"---"`, `"."`, `"   "`) or exceed `max_token_bytes` fail fast with HTTP `400` (`code: "unindexable_query"`) / CLI exit code `2`—use `--mode linear` (`mode=linear`) to evaluate them literally. Queries exceeding the compiled posting-list clause budget (`1024` clauses) fail fast with HTTP `400` (`code: "query_too_complex"`) / exit code `2`.

### Linear Scan Mode (`linear`)

- **Case-insensitive literal substring matching:** Matches substrings verbatim across torrent `name` and stored `TorrentFile.path` entries without tokenization or normalization. Punctuation such as `-`, `*`, `:`, `.`, and `/` is literal.
- **No regex or wildcards:** There is no regular-expression engine or globbing.
- **Kleene 3-valued pre-evaluation:** Evaluates `name` first and decompresses `files_zstd` only when `name` leaves the query outcome `Unknown`.

## Query Syntax Rules

Query parsing syntax is shared identically across all three modes:

### Terms & Implicit `AND`

- Any Unicode whitespace (`char::is_whitespace`, including spaces, tabs, newlines, and ideographic space `\u{3000}`) separates tokens with implicit `AND`.
- Empty or whitespace-only queries are rejected.

### Boolean Operators & Grouping

- **Uppercase-only keywords:** `AND`, `OR`, and `NOT` are boolean operators. Lowercase `and`, `or`, and `not` (or mixed case) are matched as literal terms.
- **Parentheses:** `(...)` groups sub-expressions. Adjacent parenthesized expressions (for example `(a)(b)` or `foo(bar)`) also combine with implicit `AND`.
- **Precedence (highest to lowest):** `(...)` > `NOT` > `AND` / implicit whitespace > `OR`. (`NOT` chains right-associatively, e.g., `NOT NOT a`.)
- **Syntax errors:** Empty parentheses `()`, trailing/leading binary operators (`AND a`, `a OR`, `a AND`), or bare `NOT` without an operand are rejected.

### Double-Quoted Phrases

Use `"..."` to match adjacent word/bigram phrases (indexed modes) or literal space/operator substrings (linear mode), including spaces, parentheses, or uppercase operator keywords (`"AND"`, `"OR"`, `"NOT"`, `"(a)"`).

- **Asymmetric token-boundary rule:**
  - An opening `"` is allowed only at the start of the query, immediately after whitespace, or immediately after `(`.
  - A closing `"` is allowed only at the end of the query, immediately before whitespace, or immediately before `)`.
  - Forms like `foo"bar"`, `"foo"bar`, `NOT"foo"`, `("a")"b"`, and `"foo"(bar)` are rejected.
- **Escapes:** Inside `"..."`, only `\"` (literal `"`) and `\\` (literal `\`) are allowed. Any other `\x` escape or trailing `\` is rejected. Outside quotes, `\` is a literal character.
- **Empty quotes:** `""` is rejected (`" 4k "` is syntactically valid, though punctuation/whitespace-only quotes fail unindexable-term validation in indexed modes unless `--mode linear` is passed).

### Control Characters & Hard Limits

- **ASCII control characters (`0x00..=0x1F`, `0x7F`):** Rejected everywhere, except whitespace control characters (`\t`, `\n`, `\r`, etc.) outside quotes where they act as term separators. Inside `"..."`, all ASCII control characters are rejected.
- **Max query length:** `4096` bytes (`4 KiB`) raw UTF-8 length.
- **Max nesting depth:** `32` levels across `(` and `NOT` operators.
- **Max leaf terms:** `64` terms per query.

## Examples

### CLI (`btindexer search`)

Wrap the query in POSIX single quotes so double quotes and `\"` escapes pass through to `btindexer` unchanged:

```sh
# Default `--mode stream` (Tantivy inverted index, Traditional/Simplified + diacritic folding)
btindexer search 'ubuntu 24.04 NOT beta'
btindexer search '進撃の巨人 论坛'

# Ranked BM25 mode (`name` boosted over `files`, bounded by default_ranked_limit / max_ranked_limit)
btindexer search --mode ranked 'ubuntu 24.04' --limit 20

# Literal substring fallback (`--mode linear`) for exact punctuation or intra-word substrings
btindexer search --mode linear '"Ubuntu 24.04" (iso OR sha256sums)'
btindexer search --mode linear -- '---'

# Lowercase 'and' as a literal term + escaped quotes + NDJSON + stored file paths
btindexer search 'dungeons and dragons NOT "a \"sample\""' --include-files --format ndjson --limit 20
```

### HTTP API (`GET /v1/search`)

See [HTTP API & CLI Reference](api-and-cli.md) for listener, header, error code, and NDJSON details:

```sh
# Default indexed stream (`mode=stream`)
curl -fsS -G \
  --data-urlencode 'q="Ubuntu 24.04" (iso OR sha256sums) NOT beta' \
  --data-urlencode 'include_files=true' \
  --data-urlencode 'limit=20' \
  http://127.0.0.1:8080/v1/search

# BM25 ranked search (`mode=ranked`) and literal fallback (`mode=linear`)
curl -fsS -G --data-urlencode 'q=ubuntu 24.04' --data-urlencode 'mode=ranked' --data-urlencode 'limit=20' \
  http://127.0.0.1:8080/v1/search
curl -fsS -G --data-urlencode 'q=---' --data-urlencode 'mode=linear' \
  http://127.0.0.1:8080/v1/search
```

## Related

- [README](../README.md)
- [Configuration Reference](configuration.md)
- [HTTP API & CLI Reference](api-and-cli.md)
- [Operations & Migration Guide](operations.md)
