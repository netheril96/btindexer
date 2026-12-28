# HTTP API & CLI Reference

## HTTP API

`btindexer serve` (and `btindexer serve --search-only`) exposes an `axum` HTTP API on TCP (`api.listen_addr`, default `127.0.0.1:33336`), Unix domain socket (`api.listen_unix`, default mode `0o600`), or both simultaneously.

When `api.web_ui_dir` is configured or `--web-ui-dir <PATH>` is passed to `btindexer serve`, static WebUI assets are served on `/` alongside the API (`/v1`, `/v1/`, and unknown `/v1/{*rest}` paths always return JSON `404` `ApiErrorDto`, and static files never shadow `/v1/*` routes).

Every HTTP response includes these security headers:

- `X-Content-Type-Options: nosniff`
- `Referrer-Policy: no-referrer`
- `Content-Security-Policy` on `text/html` and `image/svg+xml` responses (including `304 Not Modified`):
  `default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; form-action 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'`
- `Cache-Control: public, max-age=31536000, immutable` on successful or `304 Not Modified` non-HTML responses under `/assets/*`; `Cache-Control: no-store` everywhere else (including HTML, API endpoints, `/metrics`, `/healthz`, and error responses).

### Error Payload (`ApiErrorDto`)

All non-stream error responses (including unmatched routes `404`) return JSON:

```json
{
  "error": "human-readable message",
  "code": "stable_error_code"
}
```

### Endpoints

#### `GET /healthz`

Performs a lock-free `O(1)` read-readiness check (`SELECT MAX(id) FROM torrents`) against `metadata.db` on an independent read-only SQLite WAL reader without scanning `COUNT(*)`.

- `200 OK`: `{"status":"ok"}` (`HealthDto`)
- `503 Service Unavailable`: `{"error":"service unavailable","code":"service_unavailable"}`

#### `GET /v1/stats`

Returns a `StatsDto` JSON snapshot in `O(1)` (on SQLite schema `v2`, `torrent_count` is maintained atomically by `metadata_stats` triggers, with automatic non-blocking background WAL-snapshot backfill on `v1 -> v2` upgrade and `O(1)` `max_id` fallback until backfill finishes or on un-upgraded `v1` read-only databases):

- `mode`: `"daemon"` or `"search_only"`
- `store` (`StoreStatsDto`): `max_id`, `torrent_count`, `db_size_bytes`, `last_indexed_id` (`u64 | null`), `derived_locked` (`bool`), and daemon-only fields (`dirty_stats_entries`, `dropped_stats_updates`, `triage_cache_len`, `in_flight_count` — `null` in `search_only` mode).
- `search_index` (`SearchIndexStatsDto`, omitted when `search.disable_search_index: true` or offline index is missing/unreadable): `last_indexed_id`, `lag_rows` (`max_id.saturating_sub(last_indexed_id)`), `docs`, `segments`, `disk_bytes`, plus daemon-only fields (`commits_total`, `docs_indexed_total`, `last_commit_duration_ms`, `catching_up` — omitted when `None`).
- `dht` (`DhtStatsDto`, omitted when `mode == "search_only"`): `packets_sent`, `packets_received`, `malformed_dropped`, `rate_limited_dropped`, `passive_announces_emitted`, `passive_announces_dropped`, `outbound_timeouts`, `bep42_rekeys`, `routing_nodes_v4`, `routing_nodes_v6`.
- `metainfo` (`MetainfoStatsDto`, omitted when `mode == "search_only"`): `tcp_attempts`, `utp_attempts`, `tcp_success`, `utp_success`, `v4_attempts`, `v4_success`, `v6_attempts`, `v6_success`, `rate_limited`, `timeouts`, `connect_errors`, `handshake_errors`, `missing_metadata`, `protocol_errors`, `peer_rejects`, `hash_mismatches`, `invalid_metainfo`.
- `crawler` (`CrawlerStatsDto`, omitted when `mode == "search_only"`): `bootstrap_runs`, `bootstrap_errors`, `discovered_nodes_dropped`, `samples_received`, `passive_announces_received`, `triaged_new`, `triaged_known`, `triaged_skipped`, `triage_errors`, `get_peers_ok`, `get_peers_empty`, `get_peers_fanout_queries`, `get_peers_fanout_peers_found`, `metadata_fetched`, `metadata_failed`, `metadata_rate_limited`, `filter_rejected_private`, `filter_rejected_name_short`, `filter_rejected_size_small`, `invalid_record_errors`, `torrents_persisted`, `persist_errors`, `failed_batch_errors`, `banned_batch_errors`, `stats_flushed`, `stats_flush_errors`, `wal_checkpoint_errors`.

#### `GET /metrics`

Exposes all `StatsDto` gauges and counters in standard Prometheus `0.0.4` text exposition format (`Content-Type: text/plain; version=0.0.4; charset=utf-8`), with `X-Content-Type-Options: nosniff` and `Cache-Control: no-store`.

- `200 OK` (`GET` / `HEAD`): returns Prometheus text exposition on `GET`, or matching headers with an empty body on `HEAD`.
- `405 Method Not Allowed`: returned for unsupported HTTP methods (such as `POST`), including security headers.
- `500 Internal Server Error`: returned as sanitized `ApiErrorDto` JSON (`code: "internal_error"`) if taking the stats snapshot fails, never partial Prometheus output.
- **Daemon mode (`btindexer_mode_info{mode="daemon"} 1`):** emits **46 metric families** (**73 time series** when `search_index` is enabled; **37 families** / **64 series** when `search.disable_search_index: true`) across:
  - `mode`: `btindexer_mode_info`
  - `store`: `btindexer_store_torrents`, `btindexer_store_max_id`, `btindexer_store_db_size_bytes`, `btindexer_store_last_indexed_id`, `btindexer_store_derived_locked`, `btindexer_store_dirty_stats_entries`, `btindexer_store_dropped_stats_updates_total`, `btindexer_store_triage_cache_entries`, `btindexer_store_in_flight_hashes`
  - `search_index` (when enabled): gauges `btindexer_search_index_last_indexed_id`, `btindexer_search_index_lag_rows`, `btindexer_search_index_docs`, `btindexer_search_index_segments`, `btindexer_search_index_disk_bytes`, `btindexer_search_index_last_commit_duration_ms`, `btindexer_search_index_catching_up`; counters `btindexer_search_index_commits_total`, `btindexer_search_index_docs_indexed_total`
  - `dht`: `btindexer_dht_packets_total`, `btindexer_dht_packets_dropped_total`, `btindexer_dht_passive_announces_total`, `btindexer_dht_outbound_timeouts_total`, `btindexer_dht_bep42_rekeys_total`, `btindexer_dht_routing_nodes`
  - `metainfo`: `btindexer_metainfo_attempts_by_transport_total`, `btindexer_metainfo_successes_by_transport_total`, `btindexer_metainfo_attempts_by_family_total`, `btindexer_metainfo_successes_by_family_total`, `btindexer_metainfo_errors_total` (transport-sliced and IP-family-sliced totals live in separate metric families so `sum(...)` never double-counts)
  - `crawler`: `btindexer_crawler_bootstrap_runs_total`, `btindexer_crawler_bootstrap_errors_total`, `btindexer_crawler_discovered_nodes_dropped_total`, `btindexer_crawler_samples_received_total`, `btindexer_crawler_passive_announces_received_total`, `btindexer_crawler_triaged_total`, `btindexer_crawler_triage_errors_total`, `btindexer_crawler_get_peers_total`, `btindexer_crawler_get_peers_fanout_queries_total`, `btindexer_crawler_get_peers_fanout_peers_found_total`, `btindexer_crawler_metadata_fetches_total`, `btindexer_crawler_filter_rejected_total`, `btindexer_crawler_invalid_record_errors_total`, `btindexer_crawler_torrents_persisted_total`, `btindexer_crawler_store_errors_total`, `btindexer_crawler_stats_flushed_total`
- **`--search-only` mode (`btindexer_mode_info{mode="search_only"} 1`):** omits `None` optional `store` metrics (`btindexer_store_dirty_stats_entries`, `btindexer_store_dropped_stats_updates_total`, `btindexer_store_triage_cache_entries`, `btindexer_store_in_flight_hashes`, and `btindexer_store_last_indexed_id` if unavailable), daemon-only `search_index` series (`btindexer_search_index_commits_total`, `btindexer_search_index_docs_indexed_total`, `btindexer_search_index_last_commit_duration_ms`, `btindexer_search_index_catching_up`, or all `btindexer_search_index_*` if disabled), and daemon-only `btindexer_dht_*`, `btindexer_metainfo_*`, and `btindexer_crawler_*` families completely rather than fabricating `0` series.

#### `GET /v1/torrents/{hash}`

Point lookup by case-insensitive 40-hex v1 or 64-hex v2 info-hash.

- `200 OK` (also `HEAD`): `TorrentDto` JSON (with `files` populated and `stats` populated when available).
- `400 Bad Request` (`code: "invalid_infohash"`): `{hash}` is not 40 or 64 valid hex characters.
- `404 Not Found` (`code: "not_found"`): torrent not present in index.
- `405 Method Not Allowed`: non-`GET`/`HEAD` HTTP method.
- `503 Service Unavailable` (`code: "service_unavailable"`): lookup cancelled due to server shutdown or client disconnect.
- `501 Not Implemented` (`code: "lookup_unavailable"`): point lookup is unavailable on the configured `LookupService`.
- `500 Internal Server Error` (`code: "internal_error"`): sanitized storage failure.

#### `GET /v1/torrents/by-id/{id}`

`O(1)` SQLite primary-key point lookup by permanent canonical positive decimal `TorrentId` (`1..=9223372036854775807`), returning hydrated metadata and live or read-time-decayed `SwarmStats`.

- `200 OK` (also `HEAD`): `TorrentDto` JSON (with `files` populated and `stats` populated when available).
- `400 Bad Request` (`code: "invalid_torrent_id"`): `{id}` contains non-ASCII digits (or invalid UTF-8 percent-encoding), is `0` or has leading zeros (e.g. `01`), or is outside `1..=9223372036854775807`.
- `404 Not Found` (`code: "not_found"`): torrent ID not found, or missing/extra path segments (such as `/v1/torrents/by-id` or `/v1/torrents/by-id/`).
- `405 Method Not Allowed`: non-`GET`/`HEAD` HTTP method.
- `503 Service Unavailable` (`code: "service_unavailable"`): lookup cancelled due to server shutdown or client disconnect.
- `501 Not Implemented` (`code: "lookup_unavailable"`): point lookup is unavailable on the configured `LookupService`.
- `500 Internal Server Error` (`code: "internal_error"`): sanitized storage failure.

`TorrentDto` fields: `id`, `v1_hash` (`string | null`), `v2_hash` (`string | null`), `magnet`, `name`, `total_size`, `file_count`, `source` (`string | null`), `private`, `files_truncated`, `files_unknown`, `discovered_at`, plus optional `files` (`[{ "path": string, "size": u64 }]`) and optional `stats` (`{ "last_seen_at": u64, "discovery_peers": u32, "passive_hits_total": u64, "recent_activity_milli": u32 }`).

#### `GET /v1/search/parse?q=<QUERY>`

Stateless query parser endpoint that validates `q` with `bt_search::ParsedQuery::parse` and returns its structured AST without acquiring search permits, reading `metadata.db`, or touching `search_index/` (works identically even when `search.disable_search_index: true`).

- `q` (required): raw boolean search query string.
- `200 OK` (also `HEAD`): JSON `ParseQueryDto` (`{ "ast": <QueryAstNode> }`) with standard security headers (`Cache-Control: no-store`).
  - `QueryAstNode` is tagged by `"type"`: `"term"` (`value`, `quoted`), `"field"` (`field`: `"name" | "files"`, `child`), `"near"` (`slop`, `terms`: `[{ "value", "quoted" }]`), `"any"` (`min_match`, `children`), `"boost"` (`weight`, `child`), `"not"` (`child`), `"and"` (`children`), `"or"` (`children`).
- `400 Bad Request` (`code: "invalid_query_params"`): missing `q` parameter.
- `400 Bad Request` (`code: "invalid_query"`): `q` failed `ParsedQuery::parse` (identical `error` and `code` to `GET /v1/search`).
- `404 Not Found` (`code: "not_found"`): trailing slash or extra path segments (e.g., `/v1/search/parse/`).
- `405 Method Not Allowed`: non-`GET`/`HEAD` HTTP method (with security headers).

#### `GET /v1/search?q=<QUERY>&include_files=<BOOL>&limit=<USIZE>&mode=<MODE>`

Streams matching `TorrentDto` records as `Content-Type: application/x-ndjson` (one JSON object per line). See [Search Query Syntax & Modes](search.md) for `q` and mode rules.

- `q` (required): boolean search query.
- `mode` (optional, default `stream`): execution strategy — `stream` (Tantivy unranked streaming), `ranked` (Tantivy BM25 relevance ranking with `name` boosted over `files`), or `linear` (case-insensitive literal substring scan directly over `metadata.db`).
- `include_files` (optional, default `false`): include stored `files` array on each emitted `TorrentDto`.
- `limit` (optional, `>= 1`): stop after emitting `limit` matches (`0` fails with `400`). In `mode=ranked`, defaults to `search.default_ranked_limit` (`100`) and rejects `limit > search.max_ranked_limit` (`10000`) with `400`.
- `stats` is populated with decayed swarm statistics in both `daemon` and `search_only` modes (when present in `derived/`).
- Pre-stream errors:
  - `400 Bad Request` (`code: "invalid_query_params"`): missing/malformed query parameters (e.g. `limit=0`, invalid `mode`, or `mode=ranked` `limit > search.max_ranked_limit`).
  - `400 Bad Request` (`code: "invalid_query"`): `q` failed `ParsedQuery::parse`.
  - `400 Bad Request` (`code: "unindexable_query"`): in `stream`/`ranked`, a query term tokenized to zero tokens (e.g., `"---"`) or exceeded `search.max_token_bytes`; retry with `mode=linear`.
  - `400 Bad Request` (`code: "query_too_complex"`): in `stream`/`ranked`, the compiled Tantivy query exceeded the `1024` posting-list clause limit.
  - `400 Bad Request` (`code: "unsupported_in_linear_mode"`): `mode=linear` was requested for a query containing `NEAR@N(...)`; retry with `mode=stream` or `mode=ranked`.
  - `503 Service Unavailable` (`code: "search_index_disabled"`): `mode=stream` or `mode=ranked` was requested while `search.disable_search_index: true` (pass `mode=linear` instead).
  - `503 Service Unavailable` (`code: "service_unavailable"`): `api.max_concurrent_searches` limit reached.
- Mid-stream error: if a storage or serialization error occurs after `200 OK` headers are sent, the stream emits a final NDJSON error line and closes:

```json
{"error":"search stream failed","code":"stream_error"}
```

### TCP & Unix Domain Socket (`curl`) Examples

```sh
# TCP endpoints
curl -fsS http://127.0.0.1:33336/healthz
curl -fsS http://127.0.0.1:33336/v1/stats
curl -fsS http://127.0.0.1:33336/v1/torrents/0123456789abcdef0123456789abcdef01234567
curl -fsS http://127.0.0.1:33336/v1/torrents/by-id/1
curl -fsS -G --data-urlencode 'q=ubuntu NOT beta' --data-urlencode 'limit=5' \
  http://127.0.0.1:33336/v1/search
curl -fsS -G --data-urlencode 'q=name:NEAR@2(ubuntu "24.04")^3' \
  http://127.0.0.1:33336/v1/search/parse

# Unix domain socket (default mode 0o600; host can be any dummy hostname like localhost)
curl -fsS --unix-socket ./data/api.sock http://localhost/v1/stats
curl -fsS --unix-socket "/run/user/$(id -u)/btindexer/api.sock" http://localhost/metrics
curl -fsS --unix-socket ./data/api.sock \
  'http://localhost/v1/search?q=ubuntu&include_files=true&limit=10'
```

## CLI Subcommands (`btindexer`)

All subcommands accept the global `--config <PATH>` flag before or after the subcommand name. When `--config` is omitted, `btindexer` resolves configuration via `BTINDEXER_CONFIG`, `$XDG_CONFIG_HOME` / `$HOME`, `/etc/btindexer/btindexer.textproto`, or built-in defaults (see [Configuration Reference](configuration.md#configuration-discovery)).

`search`, `lookup`, and `stats` default to **online mode** over the running daemon's Unix domain socket (never silently falling back to disk if the socket is unreachable; pass `--offline` for direct disk access):

1. `--socket <PATH>` (explicit CLI override; conflicts with `--offline`; non-empty and NUL-free)
2. `api.listen_unix` from the resolved configuration
3. `$XDG_RUNTIME_DIR/btindexer/api.sock` (when `XDG_RUNTIME_DIR` is non-empty and absolute)
4. Otherwise exits `2` with a usage hint.

Invalid `search` queries and invalid `lookup` hashes always fail fast with exit `2` before resolving or connecting to a socket or opening storage files.

| Command | Mode / Locking | Description |
| --- | --- | --- |
| `btindexer serve [--web-ui-dir <PATH>]` | Holds `<derived_dir>.lock` and (if enabled) `<search_index_dir>.lock` | Runs DHT crawler, `TorrentStore`, background `SearchIndexerTask`, and HTTP/UDS API (plus optional static WebUI on `/` when `api.web_ui_dir` or `--web-ui-dir` is set; `--web-ui-dir` overrides `api.web_ui_dir`). |
| `btindexer serve --search-only [--web-ui-dir <PATH>]` | Read-only SQLite WAL + lock-free `search_index/` + holds `<derived_dir>.lock` | Serves `O(1)` `/v1/torrents/{hash}`, `/v1/torrents/by-id/{id}`, `/v1/search`, `/v1/search/parse`, `/v1/stats`, `/metrics`, `/healthz`, and optional static WebUI on `/` from existing `metadata.db`, `derived/`, and `search_index/` (when enabled) without binding DHT/uTP sockets or acquiring `<search_index_dir>.lock`. Aborts fast (exit `1`) if `web_ui_dir` is invalid/missing/unreadable/overlapping or if `metadata.db`, `derived/`, or enabled `search_index/` is missing/incompatible or `<derived_dir>.lock` is held; fails with exit `2` if `api.disable_api` is `true` or `--web-ui-dir` is malformed/overlapping. |
| `btindexer search <QUERY>` | Online UDS (default) or `--offline` concurrent SQLite WAL + lock-free `search_index/` | Searches indexed torrents (`--mode stream\|ranked\|linear`, default `stream`, `--include-files`, `--limit <N>`, `--format text\|ndjson`, `--socket <PATH>`, `--offline`). Concurrent `--offline --mode stream\|ranked` reads work without acquiring `<search_index_dir>.lock` even while `btindexer serve` is running. |
| `btindexer lookup <HASH>` | Online UDS (default) or `--offline` (`<derived_dir>.lock`) | Looks up 40-hex v1 or 64-hex v2 hash (`--format text\|json`, `--socket <PATH>`, `--offline`). In `--offline` mode, fails with exit `1` if `serve` holds `<derived_dir>.lock`. |
| `btindexer stats` | Online UDS (default) or `--offline` SQLite + lock/index check | Prints server, store, search index, and (online daemon) DHT/metainfo/crawler stats (`--format text\|json`, `--socket <PATH>`, `--offline`). |
| `btindexer rebuild-derived` | Offline; acquires `<derived_dir>.lock` | Rebuilds Fjall `derived/` from permanent `metadata.db` without touching `search_index/`. Stop `serve` before running. |
| `btindexer rebuild-search [--resume]` | Offline; acquires `<search_index_dir>.lock` | Rebuilds Tantivy `search_index/` from permanent `metadata.db` (`--resume` continues from the committed `last_indexed_id` watermark instead of wiping). Interruptible via `SIGINT`/`SIGTERM`, failing fast with exit `2` if `search.disable_search_index: true` or exit `1` if `serve` holds `<search_index_dir>.lock`. |
| `btindexer config dump` | Pure config resolution | Prints effective hardware-tuned configuration as `.textproto`. |

## Exit Codes

### `btindexer`

- **`0`**: Success, downstream stdout `BrokenPipe` (e.g., `btindexer search ... | head -n 1`), or clean `SIGINT`/`SIGTERM` shutdown of `serve` / `rebuild-search`.
- **`1`**: Runtime/I/O/storage/search/DHT/API/UDS-client/shutdown-durability errors, unreachable UDS in online mode, `SearchIndexDisabled`, invalid/missing/unreadable/symlink-overlapping `web_ui_dir` (missing directory, missing/non-regular `index.html`, or canonical overlap with runtime storage/socket paths—fails fast before binding listeners or opening storage), lock contention or missing `derived/` / `search_index/` on `serve --search-only` / `lookup --offline` / `rebuild-derived` / `rebuild-search`, or `lookup` torrent not found.
- **`2`**: Invalid or conflicting CLI flags (`clap` errors, `--offline --socket`, empty/NUL `--socket`, missing UDS config in online mode, empty/whitespace/NUL or lexically overlapping `--web-ui-dir`, `--web-ui-dir` or `serve --search-only` with `api.disable_api: true`, or `rebuild-search` with `search.disable_search_index: true`), config discovery/load/validation errors, invalid `search` query syntax, unsupported `--mode linear` query features (such as `NEAR@N`), unindexable/over-complex indexed queries, `ranked` limit exceeding `search.max_ranked_limit` (matching both offline and online HTTP `400`), or invalid `lookup` hash length/hex.

### `btindexer-import-bitmagnet`

- **`0`**: Import completed (or stdout `BrokenPipe` when not interrupted).
- **`1`**: Runtime, PostgreSQL, TLS, store, I/O, or partitioned spill errors.
- **`2`**: Invalid/contradictory CLI flags or bounds, config errors, invalid `--resume-from-hash`, port, `sslmode`, unsupported client-cert mTLS args, invalid DSN, or invalid `--temp-dir`.
- **`130`**: Cleanly interrupted via `SIGINT`/`SIGTERM` (commits completed batches and prints the safe `--resume-from-page` or `--resume-from-hash` cursor to stderr).

## Related

- [Search Query Syntax](search.md)
- [Configuration Reference](configuration.md)
- [Operations & Migration Guide](operations.md)
- [README](../README.md)
