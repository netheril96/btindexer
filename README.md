# btindexer

`btindexer` is a native dual-stack (IPv4/IPv6) BitTorrent DHT metadata crawler, storage engine, and search CLI/API server written in Rust (edition 2024, MSRV `1.100`, `#![forbid(unsafe_code)]`) with BEP 52 (BitTorrent v2 and hybrid) support.

## Architecture Principles

- **Permanent catalog vs. disposable derived state:** Torrent metadata is stored permanently in a single SQLite database (`metadata.db`, WAL mode, zstd-compressed top-N file lists via [proto/metadata.proto](proto/metadata.proto)). Everything in `derived/` (Fjall LSM hash-to-ID index, swarm activity stats, retry/ban triage state) is disposable and rebuildable from `metadata.db` via `btindexer rebuild-derived`.
- **Warm-start DHT node cache:** Live routing-table contacts are persisted atomically to `dht_nodes.pb` ([proto/dht_nodes.proto](proto/dht_nodes.proto)) on shutdown and re-verified with a bounded ping wave on startup.
- **Focused metadata indexing:** No TMDB scraping, media categorization, or tracker bloat—only verified torrent metadata, file paths/sizes, and passive DHT swarm activity.
- **HDD and SSD auto-tuning:** Probes host RAM, CPU count, and `queue/rotational` flags on Linux to choose safe SQLite page sizes, batching intervals, Fjall write buffers, and compaction concurrency automatically.

## Workspace Crates

| Crate | Summary |
| --- | --- |
| [`bt-protocol`](crates/bt-protocol) | Pure, zero-I/O BitTorrent, DHT/KRPC, BEP 42, BEP 52, and protobuf wire primitives. |
| [`bt-config`](crates/bt-config) | Strict `.textproto` configuration loader ([proto/config.proto](proto/config.proto)), validator, and Linux hardware auto-tuner. |
| [`bt-store`](crates/bt-store) | Crash-safe SQLite permanent metadata catalog (`metadata.db`), Fjall derived LSM (`derived/`), S3-FIFO triage cache, and bulk deferral. |
| [`bt-dht`](crates/bt-dht) | Dual-stack IPv4/IPv6 DHT UDP engine, routing tables, BEP 42 origin voting, BEP 51 sampling, and atomic `dht_nodes.pb` persistence. |
| [`bt-metainfo`](crates/bt-metainfo) | BEP 9 / BEP 10 metadata assembly and hedged TCP/uTP peer fetching with per-IP rate limiting. |
| [`bt-crawler`](crates/bt-crawler) | Async bounded-channel crawling pipeline (`find_node`, BEP 51 `sample_infohashes`, triage batching, `get_peers`, fetch, persist). |
| [`bt-search`](crates/bt-search) | Boolean substring query parser, Kleene 3-valued name pre-evaluator, and streaming linear-scan engine. |
| [`btindexer`](crates/btindexer) | Main daemon and offline CLI binary, JSON/NDJSON/text DTOs, and TCP/UDS `axum` HTTP API server. |
| [`btindexer-import-bitmagnet`](crates/btindexer-import-bitmagnet) | Isolated PostgreSQL-to-`btindexer` importer binary keeping `btindexer` free of PostgreSQL dependencies. |
| [`btindexer-e2e`](crates/btindexer-e2e) | Isolated Podman fake-public peer network end-to-end test suite and container definitions. |

## Quickstart

Requires Rust `1.100` or newer (edition `2024`).

```sh
# Build the release binary
cargo build --release -p btindexer

# Inspect hardware auto-tuned defaults as canonical .textproto
./target/release/btindexer config dump

# Start the DHT crawler and HTTP API (defaults: ./data and 127.0.0.1:8080)
./target/release/btindexer serve

# Stream boolean substring search results (safe concurrently with `serve`)
./target/release/btindexer search 'ubuntu 24.04 NOT beta'

# Look up a single torrent by 40-hex v1 or 64-hex v2 info-hash (offline while `serve` is stopped)
./target/release/btindexer lookup 0123456789abcdef0123456789abcdef01234567
```

## Testing

```sh
# Workspace unit and integration tests (offline)
cargo test --workspace

# Opt-in Podman fake-public network end-to-end test (requires Podman + Netavark)
cargo test -p btindexer-e2e --test podman_network -- --ignored --nocapture

# Opt-in live bitmagnet PostgreSQL importer test
BTINDEXER_TEST_PG_DSN="postgres://postgres:postgres@localhost:5432/bitmagnet" \
  cargo test -p btindexer-import-bitmagnet -- --ignored --nocapture
```

## Documentation

- [Search Query Syntax](docs/search.md) — matching semantics, boolean operators, quoting/escapes, limits, and examples.
- [Configuration Reference](docs/configuration.md) — strict `.textproto` loading, auto-tuning, annotated example, and validation rules.
- [HTTP API & CLI Reference](docs/api-and-cli.md) — REST/NDJSON endpoints, DTOs, UDS usage, CLI subcommands, concurrency, and exit codes.
- [Operations & Migration Guide](docs/operations.md) — storage layout, recovery, monitoring/tuning, [Podman & Quadlet deployment](docs/operations.md#running-with-podman--quadlet) ([Containerfile](Containerfile), [deploy/btindexer.container](deploy/btindexer.container)), and `bitmagnet` migration.
- [Protobuf Schemas](proto/) — canonical `.proto` definitions for config, metadata files, and persisted DHT nodes.
