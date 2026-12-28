# Configuration Reference

`btindexer` (and `btindexer-import-bitmagnet`) reads an optional `.textproto` configuration file, resolving paths automatically when `--config` is omitted before falling back to hardware auto-tuned defaults.

## Configuration Discovery

When `--config` is omitted, `btindexer` and `btindexer-import-bitmagnet` check the following sources in strict precedence order:

1. `--config <PATH>`: explicit CLI flag (fails fast with exit `2` on any missing/unreadable/invalid file).
2. `BTINDEXER_CONFIG`: environment variable override when set and non-empty (fails fast with exit `2` if missing/invalid; ignored if empty `""`).
3. User config directory: `$XDG_CONFIG_HOME/btindexer/btindexer.textproto` when `XDG_CONFIG_HOME` is set, non-empty, and absolute; otherwise `$HOME/.config/btindexer/btindexer.textproto` when `HOME` is set, non-empty, and absolute.
4. System config: `/etc/btindexer/btindexer.textproto` (also mounted inside the container/Quadlet setup so `podman exec btindexer btindexer ...` discovers configuration automatically with zero flags).
5. Built-in hardware auto-tuned defaults when no candidate exists (`NotFound`).

If a discovered candidate (#3 or #4) exists—including a dangling symlink—or fails to read, parse, or validate (e.g., permission denied, directory path, UTF-8 BOM, unknown field, or invalid constraint), `btindexer` and `btindexer-import-bitmagnet` fail fast with exit `2` rather than silently skipping to lower-priority candidates or defaults.

## Loading & Auto-Tuning

- **Canonical schema:** [../proto/config.proto](../proto/config.proto) (`btindexer.config.v1.Config`).
- **Strict parsing:** Parsed with `prost-reflect` against the compiled protobuf descriptor. Unknown fields, UTF-8 BOM (`\u{FEFF}`), invalid UTF-8, directory paths, and files exceeding `4 MiB` (`4_194_304` bytes) are rejected at startup.
- **Hardware auto-tuning:** On load, `SysHostProbe` inspects Linux `/proc/meminfo`, CPU parallelism, and `/sys/dev/block/<major>:<minor>/queue/rotational` independently for `metadata_db_path`, `derived_dir`, and `search_index_dir`, and clamps host RAM and CPU counts against effective Linux cgroup v2 (`memory.max`, `memory.high`, `cpu.max`) and cgroup v1 (`memory.limit_in_bytes`, `cpu.cfs_quota_us` / `cpu.cfs_period_us`) limits across `/proc/self/cgroup` ancestors. If probing fails (e.g. non-Linux or virtual filesystems), it logs a warning and falls back conservatively to `2 GiB` RAM, `2` CPUs, and HDD-safe defaults.
- **Pinning defaults:** Run `btindexer config dump` to print every resolved and auto-tuned parameter as canonical `.textproto` so you can capture and pin an explicit configuration.
- **`disable_*` boolean convention:** Every feature toggle defaults to `false` (enabled) so an empty configuration enables dual-stack DHT, BEP 42, default bootstrap nodes, passive announce harvesting, DHT node persistence, TCP/uTP metainfo transports, the HTTP API, BEP 47 padding filtering, and the Tantivy search index (`search.disable_search_index: false`).

## Annotated `.textproto` Example

The example below includes all seven top-level sections (`storage`, `dht`, `metainfo`, `crawler`, `api`, `logging`, `search`):

```textproto
storage {
  data_dir: "./data"
  # Optional explicit overrides (default to <data_dir>/metadata.db,
  # <data_dir>/derived, and <data_dir>/search_index):
  # metadata_db_path: "/mnt/hdd/btindexer/metadata.db"
  # derived_dir: "/mnt/ssd/btindexer/derived"
  # search_index_dir: "/mnt/ssd/btindexer/search_index"

  sqlite {
    page_size: 32768               # Power of two in [512, 65536]
    synchronous: FULL              # NORMAL or FULL (default: FULL)
    persist_batch_size: 1000
    persist_batch_interval_secs: 30
    wal_checkpoint_interval_secs: 300
  }

  fjall {
    cache_mb: 256
    write_buffer_mb: 64
    compaction_workers: 1
    stats_flush_interval_secs: 60
  }

  triage_cache {
    memory_mb: 256
  }
}

dht {
  disable_ipv4: false
  disable_ipv6: false
  listen_ipv4: "0.0.0.0:33337"
  listen_ipv6: "[::]:33337"
  virtual_nodes_per_family: 1      # [1, 256]
  disable_bep42: false
  # bootstrap_nodes: "router.bittorrent.com:6881"
  disable_default_bootstrap_nodes: false
  k_bucket_size: 64
  max_nodes_per_family: 4000       # Must be >= k_bucket_size
  query_timeout_ms: 4000
  outbound_per_ip_limit { rps: 1.0 burst: 4 }
  inbound_global_limit { rps: 50.0 burst: 20 }
  inbound_per_ip_limit { rps: 1.0 burst: 10 }
  bep51_interval_clamp_secs: 60
  bep51_zero_yield_backoff_secs: 300
  find_node_target_rotate_secs: 10
  disable_incoming_announce_harvesting: false

  # Warm-start node cache (set disable_node_persistence: true without path/cap to disable)
  disable_node_persistence: false
  persisted_nodes_path: "./data/dht_nodes.pb"
  max_persisted_nodes_per_family: 2000
}

metainfo {
  disable_tcp: false
  disable_utp: false
  tcp_connect_timeout_ms: 3000
  utp_connect_timeout_ms: 1500
  fetch_timeout_ms: 6000
  max_metadata_size_bytes: 4194304 # [16384, 67108864]
  hedged_peers_in_flight: 2        # Must be <= max_peers_per_torrent
  max_peers_per_torrent: 6
  per_ip_limit { rps: 1.0 burst: 2 }
}

crawler {
  find_node_concurrency: 64
  sample_concurrency: 64
  get_peers_concurrency: 128
  metadata_fetch_concurrency: 256
  channel_capacity: 1024
  triage_batch_size: 500
  triage_batch_wait_ms: 3000

  failed_hash_backoff {
    initial_delay_secs: 3600
    max_delay_secs: 2592000        # Must be >= initial_delay_secs
    multiplier: 4.0                # Must be finite and >= 1.0
    max_retries: 8
  }

  filter {
    max_files_per_torrent: 50      # [0, 10000]
    min_name_length: 1
    min_total_size_bytes: 0
    reject_invalid_utf8: false
    disable_bep47_padding_filter: false
    allow_private: false
  }
}

api {
  # Set disable_api: true (and omit all other api.* fields) to disable HTTP/UDS listeners
  disable_api: false
  listen_addr: "127.0.0.1:33336"
  listen_unix: "./data/api.sock"   # <= 107 UTF-8 bytes
  unix_socket_mode: 384            # 0o600 in decimal (allowed: 0o001..=0o777)
  scan_chunk_size: 4096
  max_concurrent_searches: 8
  # Optional static WebUI directory (unset by default):
  # web_ui_dir: "/usr/share/btindexer/webui"
}

logging {
  level: INFO                      # ERROR, WARN, INFO, DEBUG, TRACE
  json_format: false
}

search {
  # Set disable_search_index: true (and omit all other search.* fields) to disable Tantivy indexing
  disable_search_index: false
  writer_memory_mb: 64             # Auto-tuned [16, 4096]
  merge_threads: 1                 # Auto-tuned [1, 16] (1 on HDD, (cpus/2).clamp(1, 4) on SSD)
  commit_batch_size: 2000          # [1, 1000000]
  commit_interval_secs: 60         # [1, 86400]
  rebuild_commit_batch_size: 250000 # [1000, 5000000]
  max_indexed_name_tokens: 256     # [1, 65536]
  max_indexed_file_tokens: 2048    # [1, 65536]
  max_token_bytes: 64              # [8, 1024]
  name_boost: 2.5                  # Finite float in (0.0, 100.0]
  default_ranked_limit: 100        # [1, 100000]
  max_ranked_limit: 10000          # [default_ranked_limit, 100000]
  hydration_batch_size: 256        # [1, 10000]
}
```

## Key Auto-Tuned & Static Defaults

- **Auto-tuned storage & search defaults (`storage.*`, `search.*`):**
  - `sqlite.page_size`: `32768` on HDD, `16384` on SSD.
  - `sqlite.persist_batch_size` / `persist_batch_interval_secs`: `1000` / `30s` on HDD; `500` / `15s` on SSD.
  - `fjall.cache_mb`: `(ram_mb / 16).clamp(64, 1024)`.
  - `fjall.write_buffer_mb`: `(ram_mb / 32).clamp(16, 128)` capped at `64` on HDD or `128` on SSD.
  - `fjall.compaction_workers`: `1` on HDD, `(cpu_count / 4).clamp(2, 4)` on SSD.
  - `triage_cache.memory_mb`: `(ram_mb / 16).clamp(64, 2048)`.
  - `search.writer_memory_mb`: RAM `< 4 GiB` → `64`, `< 12 GiB` → `128`, `< 24 GiB` → `256`, `>= 24 GiB` → `512` (validated `[16, 4096]`).
  - `search.merge_threads`: `1` on HDD (`search_index_dir`), `(cpu_count / 2).clamp(1, 4)` on SSD (validated `[1, 16]`).
- **Other key defaults:**
  - `storage.data_dir`: `./data` (`metadata.db`, `derived/`, `search_index/`, and `dht_nodes.pb` inside it; `storage.search_index_dir` defaults to `<data_dir>/search_index` with sibling advisory lock `<search_index_dir>.lock`).
  - `storage.sqlite.synchronous`: `FULL`; `wal_checkpoint_interval_secs`: `300`; `fjall.stats_flush_interval_secs`: `60`.
  - `search` defaults: `commit_batch_size = 2000`, `commit_interval_secs = 60`, `rebuild_commit_batch_size = 250000`, `max_indexed_name_tokens = 256`, `max_indexed_file_tokens = 2048`, `max_token_bytes = 64`, `name_boost = 2.5`, `default_ranked_limit = 100`, `max_ranked_limit = 10000`, `hydration_batch_size = 256`.
  - `dht.listen_ipv4` / `dht.listen_ipv6`: `0.0.0.0:33337` / `[::]:33337`.
  - `dht.bootstrap_nodes` (when omitted): `router.bittorrent.com:6881`, `dht.transmissionbt.com:6881`, `router.utorrent.com:6881`, `dht.libtorrent.org:25401`.
  - `dht.max_persisted_nodes_per_family`: `min(max_nodes_per_family, 2000)` (hard cap `65536`).
  - `api.listen_addr`: `127.0.0.1:33336` when both `listen_addr` and `listen_unix` are omitted; `api.unix_socket_mode`: `0o600` (`384`); `api.web_ui_dir`: unset by default (static WebUI disabled).

## Fail-Fast Validation Rules

- **Contradictory `disable_*` flags:**
  - `dht.disable_ipv4` and `dht.disable_ipv6` cannot both be `true`.
  - `dht.disable_ipv4: true` rejects setting `dht.listen_ipv4`, and `dht.disable_ipv6: true` rejects setting `dht.listen_ipv6`.
  - `metainfo.disable_tcp` and `metainfo.disable_utp` cannot both be `true`.
  - `metainfo.disable_tcp: true` rejects setting `metainfo.tcp_connect_timeout_ms`, and `metainfo.disable_utp: true` rejects setting `metainfo.utp_connect_timeout_ms`.
  - `dht.disable_default_bootstrap_nodes: true` fails if `dht.bootstrap_nodes` is empty.
  - `dht.disable_node_persistence: true` rejects setting `dht.persisted_nodes_path` or `dht.max_persisted_nodes_per_family`.
  - `api.disable_api: true` rejects setting any other `api.*` field (`listen_addr`, `listen_unix`, `unix_socket_mode`, `scan_chunk_size`, `max_concurrent_searches`, `web_ui_dir`).
  - `search.disable_search_index: true` rejects setting any other `search.*` tuning field.
- **Bounds & endpoints:**
  - `dht.listen_ipv4` / `listen_ipv6` reject port `0`, and `listen_ipv6` rejects IPv4-mapped IPv6 (`::ffff:x.x.x.x`).
  - `api.listen_unix` must be non-empty, contain no NUL bytes, not end with `/`, and fit within the `107`-byte Linux `sockaddr_un.sun_path` limit; `api.unix_socket_mode` requires `api.listen_unix` and must be in `0o001..=0o777`.
  - `api.web_ui_dir` (when set) must be non-empty, non-whitespace-only, and free of interior NUL bytes. At `serve` startup (before binding listeners or opening storage), `btindexer` additionally verifies the directory exists, is readable, contains a readable regular `index.html`, and does not overlap any protected runtime path after symlink canonicalization.
  - Cross-field bounds: `dht.k_bucket_size <= dht.max_nodes_per_family`, `metainfo.hedged_peers_in_flight <= metainfo.max_peers_per_torrent`, `failed_hash_backoff.initial_delay_secs <= max_delay_secs` (`multiplier >= 1.0`), `search.default_ranked_limit <= search.max_ranked_limit` (`name_boost` finite in `(0.0, 100.0]`).
- **Lexical path conflict checks:** Enforces a directional `data_dir` rule alongside full bidirectional disjointness across runtime paths: `metadata_db_path` (and its `-wal`/`-shm`/`-journal` sidecars), `derived_dir` (and `<derived_dir>.lock`), `search_index_dir` (and `<search_index_dir>.lock`), enabled `dht.persisted_nodes_path`, and enabled `api.listen_unix` may live as strict descendants inside `storage.data_dir` (for example `./data/api.sock` under `./data`), while equality with or containment of `data_dir` (such as `derived_dir == data_dir` or `api.listen_unix == data_dir`) and all cross-subsystem overlaps among those runtime paths are rejected. When `api.web_ui_dir` is set, it is likewise rejected if it equals, contains, or sits inside `data_dir` or any of those protected runtime paths (while allowing siblings beside `metadata_db_path`, such as `/mnt/hdd/webui` alongside `/mnt/hdd/metadata.db`).

## Related

- [Canonical Config Schema](../proto/config.proto)
- [Operations & Migration Guide](operations.md)
- [README](../README.md)
