# btindexer

`btindexer` is a self-contained BitTorrent DHT crawler and search engine. Run it on your own machine to continuously index public torrent metadata—names, file lists, sizes, and swarm activity—and search it via the CLI, HTTP API, or built-in WebUI.

## Why `btindexer`?

- **No external database or search cluster:** Everything runs in a single binary (or single container) and stores its data in one directory.
- **Zero-config startup:** Automatically tunes itself to your machine's RAM, CPU count, and SSD or HDD storage.
- **Fast, flexible search:** Instant full-text search across torrent names and file paths (including CJK and multilingual text) with boolean, field (`name:`/`files:`), and proximity queries.
- **Focused and lightweight:** Indexes torrent metadata, file lists, and passive DHT swarm activity only—no media scraping or tracker bloat.
- **Modern BitTorrent & migration support:** Crawls IPv4 and IPv6 over TCP and µTP, supports BitTorrent v1/v2/hybrid torrents, and ships a separate importer if you are migrating from `bitmagnet` (see [`btindexer` vs. `bitmagnet`](docs/vs-bitmagnet.md)).

## Before You Run It

- **Metadata only:** `btindexer` only indexes publicly announced DHT metadata and peer counts. It never downloads or seeds torrent payloads.
- **Network:** DHT crawling uses UDP port `33337` by default. Outbound UDP works out of the box; making that UDP port reachable (host networking or port forwarding) improves discovery rate.
- **Disk usage:** Index data lives in a single data directory (`./data` by default) and grows over time as torrents are discovered (plan for tens of GB if indexing tens of millions of torrents).

## Quickstart

### Option 1: Podman (Recommended — Includes WebUI)

Build the container image (includes the bundled Search WebUI):

```sh
podman build --memory=4g --cpu-period=100000 --cpu-quota=300000 -t localhost/btindexer:latest .
```

Then follow the rootless Quadlet systemd service setup in [docs/operations.md](docs/operations.md#running-with-podman--quadlet). Once running, query the container directly with no extra flags:

```sh
podman exec btindexer btindexer stats
podman exec btindexer btindexer search 'ubuntu' --limit 5
podman exec btindexer btindexer lookup 0123456789abcdef0123456789abcdef01234567
```

### Option 2: Build and Run from Source

Requires Rust `1.100` or newer:

```sh
# Build the binary
cargo build --release -p btindexer

# Start indexing right away (stores data in ./data, listens on 127.0.0.1:8080)
./target/release/btindexer serve
```

Run `./target/release/btindexer config dump` to inspect or customize the auto-tuned defaults, or pass `--web-ui-dir ./webui/dist` to serve the WebUI outside a container.

## Searching Your Index

Query a running instance from the CLI:

```sh
btindexer stats
btindexer search 'ubuntu 24.04 NOT beta'
btindexer search --mode ranked 'name:ubuntu files:iso' --limit 20
btindexer lookup 0123456789abcdef0123456789abcdef01234567
```

When enabled, the bundled Search WebUI is served at `/` on the API listener for browsing results, file lists, swarm stats, and magnet links in a browser.

## Documentation

- [`btindexer` vs. `bitmagnet`](docs/vs-bitmagnet.md) — shared principles, feature tradeoffs, protocol support, performance notes, and migration.
- [Search Query Syntax & Modes](docs/search.md) — query operators, field filters, proximity/boost syntax, search modes, and examples.
- [Configuration Reference](docs/configuration.md) — config discovery, auto-tuning, and full annotated `.textproto` reference.
- [HTTP API & CLI Reference](docs/api-and-cli.md) — REST/NDJSON endpoints, CLI flags (`--socket` / `--offline`), and search-only mode.
- [Operations & Migration Guide](docs/operations.md) — Podman/Quadlet deployment, storage layout, backup/recovery, monitoring, and migrating from `bitmagnet`.
- [Architecture & Development](docs/architecture.md) — storage internals, workspace crates, and developer test suites.
