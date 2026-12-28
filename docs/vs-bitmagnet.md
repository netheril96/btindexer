# `btindexer` vs. `bitmagnet`

`btindexer` is directly inspired by [`bitmagnet`](https://bitmagnet.io/) and shares its core philosophy: participating in the BitTorrent DHT as a real, well-behaved routing node instead of scraping trackers or abusing the network.

Where the two projects diverge is scope and optimization priorities: **`btindexer` intentionally trades away higher-level media and cataloging features in favor of standards compliance, minimal operational footprint, native Unicode search, and crawling/indexing speed—especially on HDDs.**

## At a Glance

| Area | `btindexer` | `bitmagnet` |
| --- | --- | --- |
| **Core focus** | Fast, self-contained DHT metadata indexer and search engine | Full self-hosted torrent discovery & media-catalog platform |
| **Crawl-time filters** | None for content/rules (only basic structural limits like size bounds and rejecting private torrents) | Rich crawl-time classifier and custom filtering rules |
| **Categorization & TMDB** | None — stores raw torrent names, file lists, sizes, and swarm stats only | Built-in content categorization, TMDB/IMDb enrichment, Torznab / `*arr` integration |
| **Search & Unicode** | Native Unicode full-text search (case/diacritic folding, non-spaced script segmentation, boolean, `name:`/`files:`, `NEAR@N`, `ANY@N`, `^boost`, plus literal linear fallback) | PostgreSQL full-text search with Latin transliteration (supports Unicode, but slower) & GraphQL/UI filtering |
| **BitTorrent protocols** | Dual-stack **IPv4 + IPv6**, **BitTorrent v2 & hybrid infohashes** (BEP 52), **µTP** alongside TCP, BEP 42, BEP 51 | IPv4 / TCP / BitTorrent v1 focus |
| **Storage & deployment** | Single binary or single container with embedded storage (no external database) | Service + external PostgreSQL database |
| **Crawling speed (HDD)** | Roughly **~5× faster on HDD** in single-machine testing at ~15M+ catalog scale | Bottlenecked much earlier by random database I/O on spinning disks |
| **Crawling speed (SSD)** | Likely faster as well, though we do not have controlled SSD benchmarks | Fast on NVMe/SSD |
| **Migration** | Dedicated `btindexer-import-bitmagnet` tool imports an existing `bitmagnet` PostgreSQL database | N/A |

## What `btindexer` Gives Up

If you rely on `bitmagnet`'s media-server ecosystem, `btindexer` does **not** try to replace it:

- **No crawl-time content filters or rule engine:** `btindexer` indexes every valid public torrent it discovers (subject only to basic safety/structural caps such as minimum size, name length, and skipping private torrents).
- **No automatic categorization:** Torrents are not classified into movies, TV, music, software, or books.
- **No TMDB or external metadata enrichment:** Zero third-party API lookups, poster/title matching, or Torznab/`*arr` feeds.

## Where `btindexer` Shines

- **Much faster on spinning HDDs:** Designed from the ground up to avoid random-I/O stalls on rotational disks (hardware auto-tuning, sequential HDD page-cache pre-warm on startup, and embedded storage tuned separately for catalog writes vs. DHT triage). In single-machine testing against the same network at ~15M+ indexed torrents, `btindexer` crawled roughly **5× faster on HDD** than `bitmagnet`. It is likely faster on SSDs too, though we have not yet run controlled SSD benchmarks.
- **Standards-compliant modern BitTorrent:** Speaks dual-stack **IPv4 and IPv6**, indexes **BitTorrent v2 and hybrid infohashes** (BEP 52) alongside v1, and fetches metadata over both **µTP** and TCP.
- **Fast native Unicode search:** Rather than transliterating non-Latin text into Latin, `btindexer` indexes Unicode natively with `NFKC_Casefold` normalization, Latin diacritic stripping, and script-aware tokenization (including non-spaced scripts and Traditional ↔ Simplified folding) across both torrent names and file paths—see [Search Query Syntax & Modes](search.md).
- **Zero external services:** One binary (or one container) with no PostgreSQL server to size, tune, or vacuum.

## When to Choose Which

- **Choose `btindexer`** if you want a fast, low-maintenance local DHT archive and search engine (especially on an HDD box, or if you want IPv6/v2/µTP coverage and full Unicode search) and don't need media categorization or `*arr` integrations.
- **Choose `bitmagnet`** if you want automated movie/TV classification, TMDB enrichment, crawl-time content filtering, and Torznab/`*arr` ecosystem integration.

## Migrating from `bitmagnet`

Already have a `bitmagnet` PostgreSQL database? You don't have to start from scratch—`btindexer` includes a standalone importer (`btindexer-import-bitmagnet`) that copies your existing catalog without pulling PostgreSQL dependencies into the main `btindexer` binary. See [Migrating from `bitmagnet`](operations.md#migrating-from-bitmagnet-btindexer-import-bitmagnet) for full instructions.

## See Also

- [README](../README.md)
- [Search Query Syntax & Modes](search.md)
- [Operations & Migration Guide](operations.md)
