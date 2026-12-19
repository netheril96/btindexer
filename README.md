# btindexer

`btindexer` is a native dual-stack (IPv4/IPv6) BitTorrent DHT metadata crawler, storage engine, and search CLI/API server written in Rust (edition 2024, MSRV `1.100`, `#![forbid(unsafe_code)]`) with BEP 52 (BitTorrent v2 and hybrid) support.

## Architecture Principles

- **Permanent catalog vs. disposable derived state:** Torrent metadata is stored permanently in a single SQLite database (`metadata.db`, WAL mode, zstd-compressed top-N file lists via [proto/metadata.proto](proto/metadata.proto)). Everything in `derived/` (Fjall LSM hash-to-ID index, swarm activity stats, retry/ban triage state) and `search_index/` (Tantivy multilingual full-text inverted index) is disposable and rebuildable independently from `metadata.db` via `btindexer rebuild-derived` and `btindexer rebuild-search [--resume]`.
- **Warm-start DHT node cache:** Live routing-table contacts are persisted atomically to `dht_nodes.pb` ([proto/dht_nodes.proto](proto/dht_nodes.proto)) on shutdown and re-verified with a bounded ping wave on startup.
- **Focused metadata indexing:** No TMDB scraping, media categorization, or tracker bloat—only verified torrent metadata, file paths/sizes, and passive DHT swarm activity.
- **HDD and SSD auto-tuning:** Probes host RAM, CPU count, and `queue/rotational` flags independently for SQLite, Fjall, and Tantivy to choose safe page sizes, batching intervals, write buffers, and merge/compaction concurrency automatically.

## Workspace Crates

| Crate | Summary |
| --- | --- |
| [`bt-protocol`](crates/bt-protocol) | Pure, zero-I/O BitTorrent, DHT/KRPC, BEP 42, BEP 52, and protobuf wire primitives. |
| [`bt-config`](crates/bt-config) | Strict `.textproto` configuration loader ([proto/config.proto](proto/config.proto)), validator, and Linux hardware auto-tuner. |
| [`bt-store`](crates/bt-store) | Crash-safe SQLite permanent metadata catalog (`metadata.db`), Fjall derived LSM (`derived/`), S3-FIFO triage cache, and bulk deferral. |
| [`bt-dht`](crates/bt-dht) | Dual-stack IPv4/IPv6 DHT UDP engine, routing tables, BEP 42 origin voting, BEP 51 sampling, and atomic `dht_nodes.pb` persistence. |
| [`bt-metainfo`](crates/bt-metainfo) | BEP 9 / BEP 10 metadata assembly and hedged TCP/uTP peer fetching with per-IP rate limiting. |
| [`bt-crawler`](crates/bt-crawler) | Async bounded-channel crawling pipeline (`find_node`, BEP 51 `sample_infohashes`, triage batching, `get_peers`, fetch, persist). |
| [`bt-search`](crates/bt-search) | Boolean query parser, multilingual `NFKC_Casefold`/Mode-A tokenizer, Tantivy index/indexer (`IndexedStream`/`IndexedRanked`), and `LinearScanEngine` fallback. |
| [`btindexer`](crates/btindexer) | Main daemon and UDS/offline CLI binary, JSON/NDJSON/text DTOs, TCP/UDS `axum` HTTP API server, and optional static WebUI serving. |
| [`webui`](webui) | Optional React + TypeScript + Vite local Search WebUI bundled at `/usr/share/btindexer/webui` in container images. |
| [`btindexer-import-bitmagnet`](crates/btindexer-import-bitmagnet) | Isolated PostgreSQL-to-`btindexer` importer binary keeping `btindexer` free of PostgreSQL dependencies. |
| [`btindexer-e2e`](crates/btindexer-e2e) | Isolated Podman fake-public peer network end-to-end test suite and container definitions. |

## Quickstart

Requires Rust `1.100` or newer (edition `2024`).

```sh
# Build the release binary
cargo build --release -p btindexer

# Inspect hardware auto-tuned defaults as canonical .textproto
./target/release/btindexer config dump

# Start the DHT crawler and HTTP/UDS API (defaults: ./data and 127.0.0.1:8080, or discovered config)
./target/release/btindexer serve

# Optionally serve the built Search WebUI on http://127.0.0.1:8080/ (after building webui/)
./target/release/btindexer serve --web-ui-dir ./webui/dist

# Query the running daemon over its Unix domain socket (default online mode)
./target/release/btindexer stats
./target/release/btindexer search 'ubuntu 24.04 NOT beta'
./target/release/btindexer search --mode ranked 'ubuntu 24.04' --limit 20
./target/release/btindexer search --mode linear -- '---'
./target/release/btindexer lookup 0123456789abcdef0123456789abcdef01234567

# Or read SQLite / search_index/ / derived/ directly from disk with `--offline`
./target/release/btindexer search --offline 'ubuntu 24.04 NOT beta'
./target/release/btindexer lookup --offline 0123456789abcdef0123456789abcdef01234567
./target/release/btindexer rebuild-search --resume

# Zero-flag queries against a running container (auto-discovers /etc/btindexer/btindexer.textproto)
podman exec btindexer btindexer stats
podman exec btindexer btindexer search 'ubuntu' --limit 3
podman exec btindexer btindexer lookup 0123456789abcdef0123456789abcdef01234567
```

## Testing

```sh
# Workspace unit and integration tests (offline)
cargo test --workspace

# Optional Search WebUI frontend checks and build via Podman (Node 22)
podman run --rm -v "$PWD/webui:/webui:z" -w /webui docker.io/library/node:22-slim \
  sh -lc 'npm ci && npm run typecheck && npm test && npm run build'

# Opt-in Podman fake-public network end-to-end test (requires Podman + Netavark)
cargo test -p btindexer-e2e --test podman_network -- --ignored --nocapture

# Opt-in live bitmagnet PostgreSQL importer test
BTINDEXER_TEST_PG_DSN="postgres://postgres:postgres@localhost:5432/bitmagnet" \
  cargo test -p btindexer-import-bitmagnet -- --ignored --nocapture
```

## Documentation

- [Search Query Syntax & Modes](docs/search.md) — indexed vs. linear modes, Unicode/CJK tokenization, boolean operators, quoting/escapes, limits, and examples.
- [Configuration Reference](docs/configuration.md) — default config path discovery (`--config` / `BTINDEXER_CONFIG` / XDG / `/etc`), strict `.textproto` loading, auto-tuning, annotated example, and validation rules.
- [HTTP API & CLI Reference](docs/api-and-cli.md) — REST/NDJSON endpoints, DTOs, UDS-first CLI (`--socket` / `--offline`), `serve --search-only`, and exit codes.
- [Operations & Migration Guide](docs/operations.md) — storage layout, recovery, monitoring/tuning, [Podman & Quadlet deployment](docs/operations.md#running-with-podman--quadlet) ([Containerfile](Containerfile), [deploy/btindexer.container](deploy/btindexer.container)), and `bitmagnet` migration.
- [Protobuf Schemas](proto/) — canonical `.proto` definitions for config, metadata files, and persisted DHT nodes.
