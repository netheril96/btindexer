# Operations & Migration Guide

## Storage Layout, Backup & Recovery

Inside `storage.data_dir` (default `./data`):

- **`metadata.db` (plus `-wal` / `-shm`) — Permanent source of truth:** Holds every indexed torrent row, metadata fields, and zstd-compressed top-N file lists. Back up `metadata.db` (either with `btindexer` stopped or using SQLite's online backup API).
- **`derived/` and `<derived_dir>.lock` — Disposable derived state:** Fjall LSM keyspaces (`dht_hash_to_id`, `swarm_stats`, `triage_state`, `meta`).
  - On normal daemon startup, `TorrentStore::open` checks `derived`'s `last_indexed_id` against SQLite `max_id` and replays any missing tail rows automatically.
  - If `derived/` is lost, deleted, or corrupted, stop `btindexer serve` and run `btindexer rebuild-derived` (which scans `metadata.db` and rebuilds `derived/` cleanly under `<derived_dir>.lock`).
- **`dht_nodes.pb` — Warm-start DHT contact cache:** Path configurable via `dht.persisted_nodes_path` (disable via `dht.disable_node_persistence: true`).
  - **Atomic writes:** Written via a sibling `NamedTempFile`, `sync_all`, atomic rename, and parent-directory `fsync` (`<= 8 MiB` file cap; rejects symlinks, directories, and FIFOs).
  - **Fail-open loading:** Missing or corrupt `dht_nodes.pb` logs a `WARN` and falls back cleanly to cold bootstrap.
  - **Non-clobbering empty guard:** If `serve` shuts down before populating routing tables (empty snapshot), it preserves any existing non-empty `dht_nodes.pb`.
  - **Anti-poisoning startup ping wave:** Loaded contacts are not trusted directly into routing buckets; on startup, the crawler dispatches a bounded one-shot `ping` wave (`persisted_seed_task`), and only nodes that answer with valid KRPC replies (and pass BEP 42 verification when enabled) enter the routing table.

## Monitoring & Metric-to-Knob Tuning

When `btindexer serve` is running, poll **`GET /v1/stats`** over HTTP or UDS rather than invoking `btindexer stats` in a shell loop. `GET /v1/stats` avoids spawning processes and includes live `dht`, `metainfo`, and `crawler` snapshots plus in-memory `store` counters (`dirty_stats_entries`, `triage_cache_len`, `in_flight_count`).

### Metric-to-Knob Tuning Guide

| Symptom in `GET /v1/stats` | Config Knobs ([configuration.md](configuration.md)) |
| --- | --- |
| High `dht.outbound_timeouts` or `dht.rate_limited_dropped` | Tune `dht.query_timeout_ms`, `dht.outbound_per_ip_limit`, `dht.inbound_global_limit`, `dht.inbound_per_ip_limit`. |
| Rising `crawler.discovered_nodes_dropped` or `dht.passive_announces_dropped` | Increase `crawler.channel_capacity`, `dht.max_nodes_per_family`, or `crawler.find_node_concurrency`. |
| Low `crawler.samples_received` | Adjust `crawler.sample_concurrency`, `dht.bep51_interval_clamp_secs`, `dht.bep51_zero_yield_backoff_secs`. |
| High `metainfo.timeouts` or `metainfo.rate_limited` | Tune `metainfo.tcp_connect_timeout_ms`, `metainfo.utp_connect_timeout_ms`, `metainfo.fetch_timeout_ms`, `metainfo.hedged_peers_in_flight`, `metainfo.max_peers_per_torrent`, `metainfo.per_ip_limit`, `crawler.metadata_fetch_concurrency`. |
| Disk write pressure or slow tail flush | Tune `storage.sqlite.persist_batch_size`, `persist_batch_interval_secs`, `wal_checkpoint_interval_secs`, `storage.fjall.write_buffer_mb`, `stats_flush_interval_secs`, and `compaction_workers`. |

### HDD vs. SSD Notes

- **HDD:** Keep `storage.sqlite.page_size: 32768`, larger commit batches (`persist_batch_size: 1000`, `persist_batch_interval_secs: 30`), `storage.fjall.compaction_workers: 1`, and `write_buffer_mb <= 64` to minimize random seek amplification.
- **SSD:** `storage.sqlite.page_size: 16384`, `persist_batch_size: 500` (`15s`), `storage.fjall.compaction_workers: 2..=4`, and `write_buffer_mb` up to `128` sustain higher concurrent throughput.
- **Split storage:** Place `storage.metadata_db_path` on a high-capacity HDD and `storage.derived_dir` on an SSD; `btindexer` probes each path independently.

## Migrating from `bitmagnet` (`btindexer-import-bitmagnet`)

`btindexer-import-bitmagnet` is a separate binary so `btindexer` itself remains free of PostgreSQL dependencies. Build it with:

```sh
cargo build --release -p btindexer-import-bitmagnet
```

### Connection & Strategies

Connect via `--dsn "postgres://..."` or discrete flags (`--pg-host`, `--pg-port`, `--pg-name`, `--pg-user`, `--pg-ssl-mode`, `--pg-ssl-root-cert`, falling back to `POSTGRES_*` / `PG*` environment variables; client-cert mTLS `sslcert`/`sslkey` is not supported).

- **`auto` (default):** Selects `ctid` on PostgreSQL `>= 14`, or `keyset` on older servers (and automatically uses `keyset` when `--resume-from-hash` is given).
- **`ctid`:** Sequential physical heap-page range scan (`--page-chunk-size`, `--resume-from-page <PAGE>`).
- **`keyset`:** Deterministic `info_hash` pagination (`--keyset-page-size`, `--resume-from-hash <40-HEX>`).
- **`copy-partitioned` (recommended for large/HDD imports):** Streams `COPY (FORMAT binary)` sequentially into hash-prefix spill buckets on disk (`--copy-buckets`, power of two in `1..=256`, default `32`; `--temp-dir` defaults to `<data_dir>/.btindexer-import-tmp`). Combine with `--defer-derived` to spool derived writes sequentially to disk and build Fjall in bulk at finalization:

```sh
# Fast HDD-friendly bulk import
./target/release/btindexer-import-bitmagnet \
  --config /etc/btindexer/btindexer.textproto \
  --dsn "postgres://postgres:postgres@localhost:5432/bitmagnet" \
  --strategy copy-partitioned \
  --copy-buckets 64 \
  --defer-derived
```

### Common Flags & Resuming

- `--no-filter`: bypass `crawler.filter` admission checks (`allow_private`, `min_name_length`, `min_total_size_bytes`).
- `--include-no-info`: import `files_status = 'no_info'` rows with `files_unknown: true` instead of skipping them.
- `--skip-sources`: skip hydrating `torrents_torrent_sources` (uses `torrents.created_at` and `0` discovery peers).
- `--dry-run`, `--limit <COUNT>`, `--format json`: validate/count without opening `TorrentStore`, cap source rows, or emit JSON summary.
- `--resume-from-hash <40-HEX>` / `--resume-from-page <PAGE>`: resume deterministically after an interruption (`SIGINT` or `SIGTERM` commits completed batches, prints the safe resume flag to stderr, and exits `130`).

### Bounding Memory with `systemd-run`

For very large imports (`--strategy copy-partitioned --defer-derived`), cap cgroup memory cleanly without modifying config:

```sh
systemd-run --user --scope -p MemoryHigh=3G -p MemoryMax=4G \
  ./target/release/btindexer-import-bitmagnet \
  --config /etc/btindexer/btindexer.textproto \
  --dsn "postgres://postgres:postgres@localhost:5432/bitmagnet" \
  --strategy copy-partitioned --copy-buckets 64 --defer-derived
```

## Related

- [Configuration Reference](configuration.md)
- [HTTP API & CLI Reference](api-and-cli.md)
- [README](../README.md)
