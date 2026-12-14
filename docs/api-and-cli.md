# HTTP API & CLI Reference

## HTTP API

`btindexer serve` (and `btindexer serve --search-only`) exposes an `axum` HTTP API on TCP (`api.listen_addr`, default `127.0.0.1:8080`), Unix domain socket (`api.listen_unix`, default mode `0o600`), or both simultaneously.

Every HTTP response includes these security headers:

- `X-Content-Type-Options: nosniff`
- `Cache-Control: no-store`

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
- `dht` (`DhtStatsDto`, omitted when `mode == "search_only"`): `packets_sent`, `packets_received`, `malformed_dropped`, `rate_limited_dropped`, `passive_announces_emitted`, `passive_announces_dropped`, `outbound_timeouts`, `bep42_rekeys`, `routing_nodes_v4`, `routing_nodes_v6`.
- `metainfo` (`MetainfoStatsDto`, omitted when `mode == "search_only"`): `tcp_attempts`, `utp_attempts`, `tcp_success`, `utp_success`, `v4_attempts`, `v4_success`, `v6_attempts`, `v6_success`, `rate_limited`, `timeouts`, `connect_errors`, `handshake_errors`, `missing_metadata`, `protocol_errors`, `peer_rejects`, `hash_mismatches`, `invalid_metainfo`.
- `crawler` (`CrawlerStatsDto`, omitted when `mode == "search_only"`): `bootstrap_runs`, `bootstrap_errors`, `discovered_nodes_dropped`, `samples_received`, `passive_announces_received`, `triaged_new`, `triaged_known`, `triaged_skipped`, `triage_errors`, `get_peers_ok`, `get_peers_empty`, `get_peers_fanout_queries`, `get_peers_fanout_peers_found`, `metadata_fetched`, `metadata_failed`, `metadata_rate_limited`, `filter_rejected_private`, `filter_rejected_name_short`, `filter_rejected_size_small`, `invalid_record_errors`, `torrents_persisted`, `persist_errors`, `failed_batch_errors`, `banned_batch_errors`, `stats_flushed`, `stats_flush_errors`, `wal_checkpoint_errors`.

#### `GET /v1/torrents/{hash}`

Point lookup by case-insensitive 40-hex v1 or 64-hex v2 info-hash.

- `200 OK`: `TorrentDto` JSON (with `files` populated and `stats` populated when available).
- `400 Bad Request` (`code: "invalid_infohash"`): `{hash}` is not 40 or 64 valid hex characters.
- `404 Not Found` (`code: "not_found"`): torrent not present in index.
- `501 Not Implemented` (`code: "lookup_unavailable"`): `btindexer` is running in `serve --search-only` mode.
- `500 Internal Server Error` (`code: "internal_error"`): sanitized storage failure.

`TorrentDto` fields: `id`, `v1_hash` (`string | null`), `v2_hash` (`string | null`), `magnet`, `name`, `total_size`, `file_count`, `source` (`string | null`), `private`, `files_truncated`, `files_unknown`, `discovered_at`, plus optional `files` (`[{ "path": string, "size": u64 }]`) and optional `stats` (`{ "last_seen_at": u64, "discovery_peers": u32, "passive_hits_total": u64, "recent_activity_milli": u32 }`).

#### `GET /v1/search?q=<QUERY>&include_files=<BOOL>&limit=<USIZE>`

Streams matching `TorrentDto` records as `Content-Type: application/x-ndjson` (one JSON object per line). See [Search Query Syntax](search.md) for `q` rules.

- `q` (required): boolean substring query.
- `include_files` (optional, default `false`): include stored `files` array on each emitted `TorrentDto`.
- `limit` (optional, `>= 1`): stop after emitting `limit` matches (`0` fails with `400`).
- Note: `stats` is populated in full `daemon` mode and omitted in `search_only` mode.
- Pre-stream errors:
  - `400 Bad Request` (`code: "invalid_query_params"`): missing/malformed query parameters (e.g. `limit=0`).
  - `400 Bad Request` (`code: "invalid_query"`): `q` failed `ParsedQuery::parse`.
  - `503 Service Unavailable` (`code: "service_unavailable"`): `api.max_concurrent_searches` limit reached.
- Mid-stream error: if a storage or serialization error occurs after `200 OK` headers are sent, the stream emits a final NDJSON error line and closes:

```json
{"error":"search stream failed","code":"stream_error"}
```

### TCP & Unix Domain Socket (`curl`) Examples

```sh
# TCP endpoints
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/v1/stats
curl -fsS http://127.0.0.1:8080/v1/torrents/0123456789abcdef0123456789abcdef01234567
curl -fsS -G --data-urlencode 'q=ubuntu NOT beta' --data-urlencode 'limit=5' \
  http://127.0.0.1:8080/v1/search

# Unix domain socket (default mode 0o600; host can be any dummy hostname like localhost)
curl -fsS --unix-socket ./data/api.sock http://localhost/v1/stats
curl -fsS --unix-socket ./data/api.sock \
  'http://localhost/v1/search?q=ubuntu&include_files=true&limit=10'
```

## CLI Subcommands (`btindexer`)

All subcommands accept the global `--config <PATH>` flag before or after the subcommand name.

| Command | Mode / Locking | Description |
| --- | --- | --- |
| `btindexer serve` | Holds `<derived_dir>.lock` | Runs DHT crawler, `TorrentStore`, and HTTP/UDS API. |
| `btindexer serve --search-only` | Read-only SQLite WAL (safe alongside `serve`) | Serves `/v1/search`, `/v1/stats`, `/healthz` from `metadata.db` without opening `derived/` or binding DHT/uTP sockets; `/v1/torrents/{hash}` returns `501`. Fails with exit `2` if `api.disable_api` is `true`. |
| `btindexer search <QUERY>` | Read-only SQLite WAL (safe alongside `serve`) | Streams matches (`--include-files`, `--limit <N>`, `--format text\|ndjson`). |
| `btindexer lookup <HASH>` | Offline; acquires `<derived_dir>.lock` | Looks up 40-hex v1 or 64-hex v2 hash (`--format text\|json`). Fails with exit `1` if `serve` holds `<derived_dir>.lock` (query `GET /v1/torrents/{hash}` instead). |
| `btindexer stats` | Read-only SQLite + lock check | Prints store stats (`--format text\|json`) with `derived_locked: true` if `<derived_dir>.lock` is held. |
| `btindexer rebuild-derived` | Offline; acquires `<derived_dir>.lock` | Rebuilds Fjall `derived/` from permanent `metadata.db`. Stop `serve` before running. |
| `btindexer config dump` | Pure config resolution | Prints effective hardware-tuned configuration as `.textproto`. |

## Exit Codes

### `btindexer`

- **`0`**: Success, downstream stdout `BrokenPipe` (e.g., `btindexer search ... | head -n 1`), or clean `SIGINT`/`SIGTERM` shutdown of `serve`.
- **`1`**: Runtime/I/O/storage/search/DHT/API/shutdown-durability errors, lock contention on `lookup`/`rebuild-derived`, or `lookup` torrent not found.
- **`2`**: Invalid CLI flags or usage (`clap` errors or `AppError::Usage` such as `serve --search-only` with `api.disable_api: true`), config load/validation errors, invalid `search` query syntax, or invalid `lookup` hash length/hex.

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
