# Search Query Syntax

`btindexer` supports boolean substring queries in both the CLI (`btindexer search`) and the HTTP API (`GET /v1/search?q=...`). For an in-binary summary, run `btindexer search --help`.

## Matching Semantics

- **Case-insensitive literal substring matching:** Queries match substrings across the torrent `name` and stored top-N file paths (`TorrentFile.path`, capped by `crawler.filter.max_files_per_torrent`, default `50`).
- **No regex or wildcards:** There is no regular-expression engine, globbing, stemming, or word-boundary tokenization. Punctuation such as `-`, `*`, `:`, `.`, and `/` is matched literally.
- **Unicode case folding:** Matching uses Rust `str::to_lowercase()` semantics (with a zero-allocation ASCII fast path when both term and target are ASCII).
- **Kleene 3-valued pre-evaluation:** Before decompressing `files_zstd`, the engine evaluates the query against the torrent `name` alone (`True`, `False`, or `Unknown`). Compressed file lists are decompressed only when `name` alone leaves the result `Unknown`.

## Query Syntax Rules

### Terms & Implicit `AND`

- Any Unicode whitespace (`char::is_whitespace`, including spaces, tabs, newlines, and ideographic space `\u{3000}`) separates tokens with implicit `AND`.
- Empty or whitespace-only queries are rejected.

### Boolean Operators & Grouping

- **Uppercase-only keywords:** `AND`, `OR`, and `NOT` are boolean operators. Lowercase `and`, `or`, and `not` (or mixed case) are matched as literal terms.
- **Parentheses:** `(...)` groups sub-expressions. Adjacent parenthesized expressions (for example `(a)(b)` or `foo(bar)`) also combine with implicit `AND`.
- **Precedence (highest to lowest):** `(...)` > `NOT` > `AND` / implicit whitespace > `OR`. (`NOT` chains right-associatively, e.g., `NOT NOT a`.)
- **Syntax errors:** Empty parentheses `()`, trailing/leading binary operators (`AND a`, `a OR`, `a AND`), or bare `NOT` without an operand are rejected.

### Double-Quoted Phrases

Use `"..."` to match literal spaces, parentheses, or uppercase operator keywords (`"AND"`, `"OR"`, `"NOT"`, `"(a)"`).

- **Asymmetric token-boundary rule:**
  - An opening `"` is allowed only at the start of the query, immediately after whitespace, or immediately after `(`.
  - A closing `"` is allowed only at the end of the query, immediately before whitespace, or immediately before `)`.
  - Forms like `foo"bar"`, `"foo"bar`, `NOT"foo"`, `("a")"b"`, and `"foo"(bar)` are rejected.
- **Escapes:** Inside `"..."`, only `\"` (literal `"`) and `\\` (literal `\`) are allowed. Any other `\x` escape or trailing `\` is rejected. Outside quotes, `\` is a literal character.
- **Empty quotes:** `""` is rejected (whitespace-only phrases such as `" 4k "` or `"   "` are valid).

### Control Characters & Hard Limits

- **ASCII control characters (`0x00..=0x1F`, `0x7F`):** Rejected everywhere, except whitespace control characters (`\t`, `\n`, `\r`, etc.) outside quotes where they act as term separators. Inside `"..."`, all ASCII control characters are rejected.
- **Max query length:** `4096` bytes (`4 KiB`) raw UTF-8 length.
- **Max nesting depth:** `32` levels across `(` and `NOT` operators.
- **Max leaf terms:** `64` terms per query.

## Examples

### CLI (`btindexer search`)

Wrap the query in POSIX single quotes so double quotes and `\"` escapes pass through to `btindexer` unchanged:

```sh
# Implicit AND + NOT + literal dot
btindexer search 'ubuntu 24.04 NOT beta'

# Quoted phrase + grouping + OR (matches torrent name or stored file paths)
btindexer search '"Ubuntu 24.04" (iso OR sha256sums)'

# Lowercase 'and' as a literal term + escaped quotes + limit
btindexer search 'dungeons and dragons NOT "a \"sample\""' --limit 20

# Stream NDJSON with stored file paths included
btindexer search 'archlinux 2026' --include-files --format ndjson
```

### HTTP API (`GET /v1/search`)

See [HTTP API & CLI Reference](api-and-cli.md) for listener, header, and NDJSON error details:

```sh
curl -fsS -G \
  --data-urlencode 'q="Ubuntu 24.04" (iso OR sha256sums) NOT beta' \
  --data-urlencode 'include_files=true' \
  --data-urlencode 'limit=20' \
  http://127.0.0.1:8080/v1/search
```

## Related

- [README](../README.md)
- [HTTP API & CLI Reference](api-and-cli.md)
