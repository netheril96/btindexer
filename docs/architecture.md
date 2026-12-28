# Architecture & Development

`btindexer` is written in Rust (edition 2024, MSRV `1.100`, `#![forbid(unsafe_code)]`) with native dual-stack (IPv4/IPv6) BitTorrent DHT and BEP 52 (BitTorrent v2 and hybrid) support.

## Architecture Principles

- **Permanent catalog vs. disposable derived state:** Torrent metadata is stored permanently in a single SQLite database (`metadata.db`, WAL mode, zstd-compressed top-N file lists via [proto/metadata.proto](../proto/metadata.proto)). Everything in `derived/` (Fjall LSM hash-to-ID index, swarm activity stats, retry/ban triage state) and `search_index/` (Tantivy multilingual full-text inverted index) is disposable and rebuildable independently from `metadata.db` via `btindexer rebuild-derived` and `btindexer rebuild-search [--resume]`.
- **Warm-start DHT node cache:** Live routing-table contacts are persisted atomically to `dht_nodes.pb` ([proto/dht_nodes.proto](../proto/dht_nodes.proto)) on shutdown and re-verified with a bounded ping wave on startup.
- **Focused metadata indexing:** No TMDB scraping, media categorization, or tracker bloat—only verified torrent metadata, file paths/sizes, and passive DHT swarm activity.
- **HDD and SSD auto-tuning:** Probes host RAM, CPU count, and `queue/rotational` flags independently for SQLite, Fjall, and Tantivy to choose safe page sizes, batching intervals, write buffers, and merge/compaction concurrency automatically.

## Workspace Crates

| Crate | Summary |
| --- | --- |
| [`bt-protocol`](../crates/bt-protocol) | Pure, zero-I/O BitTorrent, DHT/KRPC, BEP 42, BEP 52, and protobuf wire primitives. |
| [`bt-config`](../crates/bt-config) | Strict `.textproto` configuration loader ([proto/config.proto](../proto/config.proto)), validator, and Linux hardware auto-tuner. |
| [`bt-store`](../crates/bt-store) | Crash-safe SQLite permanent metadata catalog (`metadata.db`), Fjall derived LSM (`derived/`), S3-FIFO triage cache, HDD page-cache pre-warm, and bulk deferral. |
| [`bt-dht`](../crates/bt-dht) | Dual-stack IPv4/IPv6 DHT UDP engine, routing tables, BEP 42 origin voting, BEP 51 sampling, and atomic `dht_nodes.pb` persistence. |
| [`bt-metainfo`](../crates/bt-metainfo) | BEP 9 / BEP 10 metadata assembly and hedged TCP/uTP peer fetching with per-IP rate limiting. |
| [`bt-crawler`](../crates/bt-crawler) | Async bounded-channel crawling pipeline (`find_node`, BEP 51 `sample_infohashes`, triage batching, `get_peers`, fetch, persist). |
| [`bt-search`](../crates/bt-search) | Boolean/field/proximity query parser, multilingual `NFKC_Casefold`/Mode-A tokenizer, Tantivy index/indexer (`IndexedStream`/`IndexedRanked`), and `LinearScanEngine` fallback. |
| [`btindexer`](../crates/btindexer) | Main daemon and UDS/offline CLI binary, JSON/NDJSON/text DTOs, TCP/UDS `axum` HTTP API server, and optional static WebUI serving. |
| [`webui`](../webui) | Optional React + TypeScript + Vite local Search WebUI bundled at `/usr/share/btindexer/webui` in container images. |
| [`btindexer-import-bitmagnet`](../crates/btindexer-import-bitmagnet) | Isolated PostgreSQL-to-`btindexer` importer binary keeping `btindexer` free of PostgreSQL dependencies. |
| [`btindexer-e2e`](../crates/btindexer-e2e) | Isolated Podman fake-public peer network end-to-end test suite and container definitions. |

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

## See Also

- [README](../README.md)
- [Protobuf Schemas](../proto/) — canonical `.proto` definitions for config, metadata files, and persisted DHT nodes.
