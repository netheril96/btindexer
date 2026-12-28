# btindexer

Build your own local BitTorrent search engine.

The BitTorrent DHT is the global peer-to-peer network used to announce and discover torrents without relying on any website or tracker. `btindexer` joins that network from your own machine, collects public torrent metadata—names, file lists, sizes, magnet links, and peer activity—and lets you search it privately from a web browser, the command line, or an HTTP API.

## What You Get

- **Private, local search:** Search millions of public torrents by title or by individual files inside a torrent, with full Unicode support and flexible query syntax.
- **Simple setup:** Runs as a single self-contained program or container storing everything in one folder, and automatically adjusts itself to your machine's memory, CPU, and SSD or HDD.
- **Built-in WebUI, CLI, and API:** Browse results, inspect file lists, and copy magnet links in a browser, or script searches from the terminal.
- **Metadata only:** Records public torrent information and peer counts—never downloads or seeds actual torrent payloads.
- **Modern network support:** Works over both IPv4 and IPv6, and indexes both classic BitTorrent (v1) and newer BitTorrent v2 magnets.

## Good to Know Before Starting

- **Your index starts empty:** Once started, `btindexer` joins the public DHT and begins discovering torrents within a few minutes. Leave it running and your local catalog will steadily grow over hours and days.
- **Network:** Crawling uses UDP port `33337` by default. It works out of the box behind most home routers; forwarding UDP `33337` (or using host networking) helps discover torrents faster.
- **Disk space:** All data lives in one directory (`./data` by default) and grows over time—expect tens of GB if you leave it running continuously for months.

## Quickstart

### Option 1: Podman (Recommended — Includes WebUI)

Build the container image (includes the bundled Search WebUI):

```sh
podman build --memory=4g --cpu-period=100000 --cpu-quota=300000 -t localhost/btindexer:latest .
```

Then follow the rootless Quadlet systemd service setup in [docs/operations.md](docs/operations.md#running-with-podman--quadlet). Once running, you can check progress and search directly:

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

# Start indexing right away (stores data in ./data, listens on 127.0.0.1:33336)
./target/release/btindexer serve
```

Run `./target/release/btindexer config dump` to view or customize settings.

## Setting Up the WebUI

The Search WebUI is **disabled by default** so `btindexer` does not expose an unauthenticated web interface unless you opt in.

### With Podman

The container image already bundles the built WebUI at `/usr/share/btindexer/webui`. In your config file (`~/.config/btindexer/btindexer.textproto`), add `listen_addr` and `web_ui_dir` inside `api { ... }`:

```textproto
api {
  listen_addr: "127.0.0.1:33336"
  web_ui_dir: "/usr/share/btindexer/webui"
  listen_unix: "/run/btindexer/api.sock"
  unix_socket_mode: 384
}
```

Restart the service (`systemctl --user restart btindexer.service`), then open `http://127.0.0.1:33336/` in your browser. If you prefer not to open a TCP port, keep `listen_addr` omitted and point a local reverse proxy at `$XDG_RUNTIME_DIR/btindexer/api.sock` instead.

### From Source (or Release Binaries)

1. Build the static frontend once (requires Node.js 22+, or extract `btindexer-webui.tar.gz` from a GitHub Release):

   ```sh
   cd webui && npm ci && npm run build && cd ..
   ```

2. Pass `--web-ui-dir` when starting `btindexer` (listens on `127.0.0.1:33336` by default):

   ```sh
   ./target/release/btindexer serve --web-ui-dir ./webui/dist
   ```

3. Open `http://127.0.0.1:33336/` in your browser.

## Searching from the CLI

Query a running instance from the command line:

```sh
btindexer stats
btindexer search 'ubuntu 24.04 NOT beta'
btindexer search --mode ranked 'name:ubuntu files:iso' --limit 20
btindexer lookup 0123456789abcdef0123456789abcdef01234567
```

## Documentation

- [Search Query Syntax & Modes](docs/search.md) — query operators, field filters, proximity/boost syntax, search modes, and examples.
- [Configuration Reference](docs/configuration.md) — configuration file discovery, auto-tuning, and full `.textproto` reference.
- [HTTP API & CLI Reference](docs/api-and-cli.md) — REST/NDJSON endpoints, CLI flags (`--socket` / `--offline`), and search-only mode.
- [Operations & Migration Guide](docs/operations.md) — Podman/Quadlet deployment, storage layout, backups, monitoring, and importing from `bitmagnet`.
- [`btindexer` vs. `bitmagnet`](docs/vs-bitmagnet.md) — coming from `bitmagnet`? Compare tradeoffs, protocol support, performance, and migration.
- [Architecture & Development](docs/architecture.md) — storage internals, workspace crates, and developer test suites.
