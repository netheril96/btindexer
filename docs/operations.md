# Operations & Migration Guide

## Storage Layout, Backup & Recovery

Inside `storage.data_dir` (default `./data`):

- **`metadata.db` (plus `-wal` / `-shm`) — Permanent source of truth:** Holds every indexed torrent row, metadata fields, zstd-compressed top-N file lists, and (from schema `v2`) the trigger-maintained `metadata_stats` counter table. Upgrading an existing `v1` database to `v2` completes in `<1 ms` on startup, followed by a non-blocking, interruptible background WAL-snapshot backfill of `torrent_count`, keeping `GET /healthz` and `GET /v1/stats` `O(1)`. Back up `metadata.db` (either with `btindexer` stopped or using SQLite's online backup API).
- **`derived/` and `<derived_dir>.lock` — Disposable derived state:** Fjall LSM keyspaces (`dht_hash_to_id`, `swarm_stats`, `triage_state`, `meta`).
  - On normal daemon startup, `TorrentStore::open` checks `derived`'s `last_indexed_id` against SQLite `max_id` and replays any missing tail rows automatically.
  - If `derived/` is lost, deleted, or corrupted, stop `btindexer serve` and run `btindexer rebuild-derived` (which scans `metadata.db` and rebuilds `derived/` cleanly under `<derived_dir>.lock`). Decoupled from `search_index/`: rebuilding `derived/` preserves your Tantivy search index intact.
- **`search_index/` and `<search_index_dir>.lock` — Disposable Tantivy inverted search index:** Stores tokenized `name` and `files` posting lists plus a `torrent_id` fast field, decoupled from Fjall `derived/` so rebuilding search never wipes swarm stats.
  - **Automatic startup & catch-up:** When `search.disable_search_index` is `false` (default), `btindexer serve` opens/initializes `search_index/` under `<search_index_dir>.lock` before binding DHT sockets (failing fast on corruption, schema/tokenizer/cap mismatch, lock contention, or watermark ahead of SQLite) and spawns `SearchIndexerTask` to catch up from SQLite in `search.rebuild_commit_batch_size` chunks before polling steady-state batches (`search.commit_batch_size` / `search.commit_interval_secs`). On shutdown, `SearchIndexerTask` flushes pending documents quickly with `NoMergePolicy` without blocking permanent SQLite/Fjall durability.
  - **Rebuilding & `--resume`:** If `search_index/` is deleted, corrupted, ahead of `metadata.db`, or you change `tokenizer_version`/token caps (`max_indexed_name_tokens`, `max_indexed_file_tokens`, `max_token_bytes`), stop `btindexer serve` and run `btindexer rebuild-search`. On large catalogs, `rebuild-search` commits periodically every `rebuild_commit_batch_size` rows and handles `SIGINT`/`SIGTERM` cleanly between chunks, saving a resumable watermark so `btindexer rebuild-search --resume` continues from `last_indexed_id` instead of wiping progress.
  - **`.tantivy-meta.lock` permissions note:** Concurrent read-only readers (`btindexer search --offline`, `btindexer serve --search-only`) never mutate Tantivy segments or `meta.json` and never acquire `<search_index_dir>.lock`, so they work safely alongside a live `btindexer serve` writer. However, Tantivy coordinates segment garbage-collection safety via `.tantivy-meta.lock` inside `search_index_dir`, so the reader process still requires write permission on existing `search_index_dir` (mounting `search_index_dir` strictly read-only `ro` will fail with `EROFS`).
- **`dht_nodes.pb` — Warm-start DHT contact cache:** Path configurable via `dht.persisted_nodes_path` (disable via `dht.disable_node_persistence: true`).
  - **Atomic writes:** Written via a sibling `NamedTempFile`, `sync_all`, atomic rename, and parent-directory `fsync` (`<= 8 MiB` file cap; rejects symlinks, directories, and FIFOs).
  - **Fail-open loading:** Missing or corrupt `dht_nodes.pb` logs a `WARN` and falls back cleanly to cold bootstrap.
  - **Non-clobbering empty guard:** If `serve` shuts down before populating routing tables (empty snapshot), it preserves any existing non-empty `dht_nodes.pb`.
  - **Anti-poisoning startup ping wave:** Loaded contacts are not trusted directly into routing buckets; on startup, the crawler dispatches a bounded one-shot `ping` wave (`persisted_seed_task`), and only nodes that answer with valid KRPC replies (and pass BEP 42 verification when enabled) enter the routing table.

## Monitoring & Metric-to-Knob Tuning

When `btindexer serve` is running, `btindexer stats`, `btindexer search`, and `btindexer lookup` connect to the daemon over its Unix domain socket by default (and for shell loops/scripts, polling **`GET /v1/stats`** directly via HTTP/UDS avoids spawning processes). `GET /v1/stats` and `GET /healthz` execute in `O(1)` without table scans and expose live `dht` (`routing_nodes_v4`/`routing_nodes_v6`), `metainfo` (`v4_*`/`v6_*`, `connect_errors`, `handshake_errors`, `missing_metadata`, `protocol_errors`), and `crawler` (`get_peers_fanout_queries`, `get_peers_fanout_peers_found`) diagnostics plus in-memory `store` counters (`dirty_stats_entries`, `triage_cache_len`, `in_flight_count`).

### Metric-to-Knob Tuning Guide

| Symptom in `GET /v1/stats` | Config Knobs ([configuration.md](configuration.md)) |
| --- | --- |
| Low `dht.routing_nodes_v4` or `dht.routing_nodes_v6` | Check host IPv4/IPv6 UDP reachability, `dht.disable_ipv4` / `dht.disable_ipv6`, `dht.bootstrap_nodes`, and `dht.max_nodes_per_family`. |
| High `dht.outbound_timeouts` or `dht.rate_limited_dropped` | Tune `dht.query_timeout_ms`, `dht.outbound_per_ip_limit`, `dht.inbound_global_limit`, `dht.inbound_per_ip_limit`. |
| Rising `crawler.discovered_nodes_dropped` or `dht.passive_announces_dropped` | Increase `crawler.channel_capacity`, `dht.max_nodes_per_family`, or `crawler.find_node_concurrency`. |
| Low `crawler.samples_received` | Adjust `crawler.sample_concurrency`, `dht.bep51_interval_clamp_secs`, `dht.bep51_zero_yield_backoff_secs`. |
| High `crawler.get_peers_empty` relative to `crawler.get_peers_fanout_queries` / `crawler.get_peers_fanout_peers_found` | Check `dht.routing_nodes_v4`/`v6` health and `crawler.get_peers_concurrency` (fan-out queries up to 3 closest peers per sparse torrent inside each `get_peers` permit). |
| High `metainfo.timeouts`, `metainfo.connect_errors`, `metainfo.rate_limited`, or low `metainfo.v4_success`/`metainfo.v6_success` | Tune `metainfo.tcp_connect_timeout_ms` (default `3000`), `metainfo.utp_connect_timeout_ms` (default `1500`), `metainfo.fetch_timeout_ms`, `metainfo.hedged_peers_in_flight`, `metainfo.max_peers_per_torrent`, `metainfo.per_ip_limit` (default `rps: 1.0, burst: 2`, keeping uTP dials beneath the per-address cap of `4`), and `crawler.metadata_fetch_concurrency`. |
| High `metainfo.handshake_errors`, `metainfo.missing_metadata`, or `metainfo.protocol_errors` | Distinguishes peer handshake/LTEP failures from peers lacking `ut_metadata` or malformed wire frames (typically remote peer churn rather than local socket limits; verify `metainfo.max_metadata_size_bytes` if `missing_metadata` spikes on huge torrents). |
| Disk write pressure or slow tail flush | Tune `storage.sqlite.persist_batch_size`, `persist_batch_interval_secs`, `wal_checkpoint_interval_secs`, `storage.fjall.write_buffer_mb`, `stats_flush_interval_secs`, and `compaction_workers`. |
| Rising `search_index.lag_rows` or slow search commits | Tune `search.writer_memory_mb`, `search.commit_batch_size`, `search.commit_interval_secs`, `search.rebuild_commit_batch_size`, and `search.merge_threads` (keep `1` on HDD). |

### HDD vs. SSD Notes

- **HDD:** Keep `storage.sqlite.page_size: 32768`, larger commit batches (`persist_batch_size: 1000`, `persist_batch_interval_secs: 30`), `storage.fjall.compaction_workers: 1`, `write_buffer_mb <= 64`, and `search.merge_threads: 1` (plus large `search.commit_batch_size` / `rebuild_commit_batch_size`) to minimize random seek amplification.
- **SSD:** `storage.sqlite.page_size: 16384`, `persist_batch_size: 500` (`15s`), `storage.fjall.compaction_workers: 2..=4`, `write_buffer_mb` up to `128`, and `search.merge_threads: (cpu_count / 2).clamp(1, 4)` sustain higher concurrent throughput.
- **Split storage:** Place `storage.metadata_db_path` on a high-capacity HDD and `storage.derived_dir` + `storage.search_index_dir` on an SSD; `btindexer` probes each path independently.

#### Automatic HDD Sequential Pre-Warm on Startup

When `btindexer serve` starts with `derived_dir` probed as HDD (`StorageKind::Hdd`, including anonymous/virtual devices such as btrfs, ZFS, or overlayfs where Linux cannot prove a non-rotational SSD), the daemon automatically runs a bounded sequential pre-warm before launching the DHT crawler:

- **Scope & priority order:** Only Fjall `derived/` SST files are pre-read into the OS page cache (never `metadata.db` or `search_index/`), in triage priority order (`dht_hash_to_id` -> `triage_state` -> `swarm_stats`).
- **Why it helps:** Eliminates ~20+ minutes of cold-HDD random-seek thrashing after host reboots or container rebuilds (~15–20s for ~2.8 GB cold; `<0.5s` when already warm in page cache).
- **Where it is skipped:** Skipped completely when `derived_dir` is detected as SSD (`StorageKind::Ssd`), in `btindexer serve --search-only`, and across all CLI/offline subcommands (`lookup`, `search`, `rebuild-*`, `btindexer-import-bitmagnet`).
- **Budgets:** Capped at a conservative RAM budget of `min(total_ram / 2, total_ram - (triage_cache + fjall.cache + 1 GiB))` and a `60s` wall-clock deadline (`BudgetReached` or `TimeLimitReached` continues startup cleanly with whatever prefix was warmed).
- **Early API availability & cancellation:** The HTTP/UDS API (`/healthz`, `/v1/stats`, `/metrics`, `/v1/search`, `/v1/torrents/*`, and WebUI) starts **before** pre-warm so healthchecks and the UI remain immediately responsive (reporting zeroed crawler counters until the crawler starts). Sending `SIGTERM` or `SIGINT` during pre-warm cancels it within a single `1 MiB` read chunk, tears down listeners/locks cleanly, and exits without starting the crawler or overwriting `dht_nodes.pb`.
- **Startup logs:** Watch `INFO` logs for `starting sequential HDD pre-warm of derived store page cache` and `finished derived store page cache pre-warm` (`outcome`, `files_read`, `bytes_read`, `elapsed_ms`).

## Running with Podman & Quadlet

The repository ships a dual-target [Containerfile](../Containerfile), minimal build context [.containerignore](../.containerignore), rootless Quadlet unit [deploy/btindexer.container](../deploy/btindexer.container), and hardened starter config [deploy/btindexer.textproto](../deploy/btindexer.textproto).

### Building or Pulling the Image

Tagged releases publish prebuilt multi-arch (`linux/amd64` and `linux/arm64`) images to GitHub Container Registry (`ghcr.io/netheril96/btindexer:latest`, or pinned semver tags such as `:v1.0.0`):

```sh
podman pull ghcr.io/netheril96/btindexer:latest
```

To build locally instead (and set `Image=localhost/btindexer:latest` in `btindexer.container`), choose between a reproducible in-container source build (`runtime`, default) and fast host-binary packaging (`host-runtime`):

```sh
# 1. Multi-stage source build (Debian Trixie + Rust 1.100, default target;
#    cap build RAM and CPU on HDD hosts so rustc/LLVM does not starve the live daemon
#    or evict its derived/ page cache)
podman build --memory=4g --cpu-period=100000 --cpu-quota=300000 -t localhost/btindexer:latest .

# 2. Fast host-compiled binary packaging (skips the Rust builder stage)
cargo build --release -p btindexer --bin btindexer
podman build --target host-runtime -t localhost/btindexer:latest .
```

- **Memory- and CPU-capped container builds (`--memory=4g --cpu-period=100000 --cpu-quota=300000`):** On HDD hosts running a live daemon alongside image rebuilds, capping memory (`--memory=4g`) keeps in-container `rustc`/LLVM release compilation from blowing out host RAM and evicting the live daemon's `derived/` OS page cache, and capping CPU (`300%` via `--cpu-period=100000 --cpu-quota=300000`; `podman build` does not accept `--cpus`) keeps background builds from starving live traffic.
- **Persistent Cargo build caches (`RUN --mount=type=cache`):** The `builder` stage in [Containerfile](../Containerfile) mounts persistent Podman cache directories at `/usr/local/cargo/registry`, `/usr/local/cargo/git`, and `/src/target` (`sharing=locked`). Rebuilds reuse downloaded crates and compiled dependencies (and remain resumable if interrupted) without baking `target/` into the final image; reclaim cache storage anytime with `podman builder prune`.
- **`host-runtime` ABI requirement:** The `runtime-base` stage uses `docker.io/library/debian:trixie-slim` (glibc `2.41`). Building with `--target host-runtime` requires a host binary dynamically linked against a compatible glibc (`<= 2.41`) and matching target architecture; `RUN /usr/local/bin/btindexer --version` verifies compatibility at image build time.
- **Bundled Search WebUI assets:** Both `runtime` and `host-runtime` inherit the `webui-builder` stage output at `/usr/share/btindexer/webui` (readable by UID/GID `10001`, verified at build time via `test -r /usr/share/btindexer/webui/index.html`).

### Installing the Rootless Quadlet Service

1. Install the starter config and Quadlet unit:

```sh
mkdir -p ~/.config/btindexer ~/.config/containers/systemd
cp deploy/btindexer.textproto ~/.config/btindexer/btindexer.textproto
cp deploy/btindexer.container ~/.config/containers/systemd/btindexer.container
```

2. Validate, reload systemd, and start the user service:

```sh
# Optional: dry-run Quadlet generation before reloading
QUADLET_UNIT_DIRS="$HOME/.config/containers/systemd" /usr/libexec/podman/quadlet --user --dryrun

systemctl --user daemon-reload
systemctl --user start btindexer.service
journalctl --user -u btindexer -f
```

- Quadlet's systemd generator automatically applies `[Install] WantedBy=default.target` during `systemctl --user daemon-reload` (do not run `systemctl --user enable`—systemd rejects `enable` on generated units). On Podman 5.4+, Quadlet also automatically wires `podman-user-wait-network-online.service` in `--user` mode alongside `After=network-online.target`. For headless servers where the service should keep running after logout, enable user lingering (`loginctl enable-linger "$USER"`).

### `Network=host` & UDS-Only API

[deploy/btindexer.container](../deploy/btindexer.container) uses `Network=host` so IPv4 and IPv6 DHT/uTP sockets listen natively on port `33337` with zero userspace NAT overhead and intact peer source IPs (required for BEP 42). To prevent exposing an HTTP server on host/router interfaces, [deploy/btindexer.textproto](../deploy/btindexer.textproto) omits `api.listen_addr` and enables only the Unix domain socket at `/run/btindexer/api.sock` (`0o600`), bind-mounted to `"$XDG_RUNTIME_DIR/btindexer/api.sock"`:

```sh
# Zero-flag UDS-first CLI inside the running container (auto-discovers
# /etc/btindexer/btindexer.textproto -> /run/btindexer/api.sock)
podman exec btindexer btindexer stats
podman exec btindexer btindexer search 'ubuntu' --limit 3
podman exec btindexer btindexer lookup 0123456789abcdef0123456789abcdef01234567

# Inspect auto-tuned effective config inside the running container
podman exec btindexer btindexer config dump

# Direct disk access without UDS (`--offline`), or query the host-mounted UDS directly
podman exec btindexer btindexer search --offline 'ubuntu' --limit 3
curl -fsS --unix-socket "$XDG_RUNTIME_DIR/btindexer/api.sock" http://localhost/v1/stats
curl -fsS --unix-socket "$XDG_RUNTIME_DIR/btindexer/api.sock" \
  'http://localhost/v1/search?q=ubuntu+24.04'
```

- Because [deploy/btindexer.textproto](../deploy/btindexer.textproto) uses the container path `storage.data_dir: "/var/lib/btindexer"`, host-side `btindexer` commands without `--socket` or `--offline` resolve `/run/btindexer/api.sock` from `~/.config/btindexer/btindexer.textproto` unless overridden; pass `--socket "$XDG_RUNTIME_DIR/btindexer/api.sock"` for host-side online queries against the container, or pass a host config pointing `storage.data_dir` to `~/.local/state/btindexer` for host-side `--offline` reads (state files in `~/.local/state/btindexer` keep your host UID/GID thanks to `UserNS=keep-id`).

### Optional Local Search WebUI (`webui/`)

The starter Quadlet config ([deploy/btindexer.textproto](../deploy/btindexer.textproto)) leaves `api.web_ui_dir` unset and binds only the Unix domain socket (`api.listen_unix: "/run/btindexer/api.sock"` with no `api.listen_addr`) to avoid exposing an unauthenticated HTTP server on host/LAN interfaces. To enable the bundled browser UI in your container config (`~/.config/btindexer/btindexer.textproto`), add `web_ui_dir: "/usr/share/btindexer/webui"` inside `api { ... }` **and** either add `listen_addr: "127.0.0.1:33336"` or point a local reverse proxy at `$XDG_RUNTIME_DIR/btindexer/api.sock` (`/run/btindexer/api.sock`).

To type-check, test, or build `webui/` locally in an isolated Node 22 container without installing Node on the host:

```sh
podman run --rm -v "$PWD/webui:/webui:z" -w /webui docker.io/library/node:22-slim \
  sh -lc 'npm ci && npm run typecheck && npm test && npm run build'
```

### Cgroup Limits & SELinux Labels

- **Cgroup auto-tuning visibility:** Quadlet runs rootless containers with `CgroupsMode=split` and a private cgroup namespace by default. Setting `# PodmanArgs=--memory=4g --cpus=4` in `btindexer.container` places limits directly on the container's `/sys/fs/cgroup` root so `SysHostProbe` clamps `AutoDefaults` accurately. (If you prefer systemd `[Service]` `MemoryHigh=`/`MemoryMax=` instead, add `PodmanArgs=--cgroupns=host` so the ancestor walk can see the service slice limits.)
- **Rootless cgroup v2 delegation:** Rootless Podman needs `memory` and `cpu` controllers delegated to `user@.service` (e.g., `Delegate=cpu cpuset io memory pids` in a drop-in under `/etc/systemd/system/user@.service.d/delegate.conf`).
- **SELinux volume labels (`:z`):** Both `btindexer.container` and `btindexer-vm.container` use shared `:z` / `:ro,z` labels (ignored as a no-op on hosts with SELinux disabled, such as default Debian) so both containers can access `%h/.local/state/btindexer/metrics`, `%h/.config/btindexer`, and `%t/btindexer` without SELinux relabel conflicts. When upgrading an existing SELinux deployment from `:Z`, update `btindexer.container`, run `systemctl --user daemon-reload`, and restart `btindexer.service` before starting `btindexer-vm.service`.

### VictoriaMetrics Monitoring (UDS Scrape & `vmui`)

The repository also ships a rootless single-node VictoriaMetrics Quadlet unit ([deploy/btindexer-vm.container](../deploy/btindexer-vm.container)) and scrape configuration ([deploy/vm-scrape.yml](../deploy/vm-scrape.yml)). It scrapes `btindexer`'s `GET /metrics` endpoint directly over `/run/btindexer/api.sock` via `__unix_socket__: '/run/btindexer/api.sock'` (requires VictoriaMetrics `>= v1.148.0`; pinned to `v1.158.0`) without opening any TCP listener on `btindexer` and without `Network=host`.

1. Install the scrape config and Quadlet unit, reload systemd, and start the scraper:

```sh
cp deploy/vm-scrape.yml ~/.config/btindexer/vm-scrape.yml
cp deploy/btindexer-vm.container ~/.config/containers/systemd/btindexer-vm.container
systemctl --user daemon-reload
systemctl --user start btindexer-vm.service
curl -fsS --unix-socket "$XDG_RUNTIME_DIR/btindexer/metrics.sock" http://localhost/health
```

- As with `btindexer.service`, do not run `systemctl --user enable` on `btindexer-vm.service` (Quadlet applies `[Install] WantedBy=default.target` automatically during `daemon-reload`).
- **Storage & resource bounds:** TSDB data persists under `~/.local/state/btindexer/metrics` (`-retentionPeriod=90d`), while `UserNS=keep-id:uid=10001,gid=10001` + `User=10001` + `Group=10001` preserves owner-only `0600` access to `api.sock` (and keeps `metrics.sock` + TSDB owned by your host user inside mode-`0700` `$XDG_RUNTIME_DIR`). `-memory.allowedBytes=256MB` caps VictoriaMetrics's internal caches; uncomment `# PodmanArgs=--memory=512m` in `btindexer-vm.container` to enforce a hard cgroup memory limit.
- **UDS-only UI & SSH-tunneled `vmui` access:** VictoriaMetrics listens solely over Unix domain socket (`-httpListenAddr=unix:/run/btindexer/metrics.sock`, exposed on the host as `$XDG_RUNTIME_DIR/btindexer/metrics.sock`) with zero published TCP ports, so `vmui` and `/api/v1/write` are never reachable on LAN/WAN. Forward your local port over SSH stream-local forwarding (replace `<uid>` with the remote `id -u`, e.g. `1001`) and open `http://127.0.0.1:38428/vmui`:

```sh
ssh -L 38428:/run/user/<uid>/btindexer/metrics.sock <host>
```

#### Useful PromQL / MetricsQL Queries

- **Persistence rate (torrents/min):** `rate(btindexer_crawler_torrents_persisted_total[5m]) * 60`
- **TCP / uTP fetch yield:** `rate(btindexer_metainfo_successes_by_transport_total[5m]) / rate(btindexer_metainfo_attempts_by_transport_total[5m])`
- **IPv4 / IPv6 fetch yield:** `rate(btindexer_metainfo_successes_by_family_total[5m]) / rate(btindexer_metainfo_attempts_by_family_total[5m])`
- **`get_peers` hit rate:** `sum(rate(btindexer_crawler_get_peers_total{outcome="ok"}[5m])) / sum(rate(btindexer_crawler_get_peers_total[5m]))`
- **DHT inbound drop %:** `rate(btindexer_dht_packets_dropped_total{reason="rate_limited"}[5m]) / ignoring(reason, direction) rate(btindexer_dht_packets_total{direction="received"}[5m]) * 100`
- **Pipeline saturation & stats drops:** `btindexer_store_in_flight_hashes`, `btindexer_store_dirty_stats_entries`, `increase(btindexer_store_dropped_stats_updates_total[1h])`
- **Search index lag & commit throughput:** `btindexer_search_index_lag_rows`, `btindexer_search_index_catching_up`, `rate(btindexer_search_index_docs_indexed_total[5m])`, `btindexer_search_index_last_commit_duration_ms`

## Migrating from `bitmagnet` (`btindexer-import-bitmagnet`)

`btindexer-import-bitmagnet` is a separate binary so `btindexer` itself remains free of PostgreSQL dependencies. It uses the exact same configuration discovery cascade as `btindexer` (`--config` -> `BTINDEXER_CONFIG` -> `$XDG_CONFIG_HOME`/`$HOME` -> `/etc/btindexer/btindexer.textproto` -> hardware auto-tuned defaults), so omitting `--config` picks up `BTINDEXER_CONFIG`, user XDG config, or `/etc/btindexer/btindexer.textproto` automatically when present. Build it with:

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
