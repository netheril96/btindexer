//! Self-contained JSON-serializable DTOs and pure human-readable text formatters.

use std::borrow::Cow;
use std::fmt::Write as _;

use bt_crawler::CrawlerMetricsSnapshot;
use bt_dht::DhtMetricsSnapshot;
use bt_metainfo::MetainfoMetricsSnapshot;
use bt_protocol::infohash::InfoHash;
use bt_protocol::metainfo::TorrentFile;
use bt_search::{
    QueryAstNode, SearchHit, SearchIndexMetricsSnapshot, SearchIndexStatsSnapshot, SearchMode,
};
use bt_store::{StoreStats, SwarmStats, TorrentFlags, TorrentId, TorrentWithStats};
use serde::{Deserialize, Serialize};

/// Individual file entry inside a torrent payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileDto {
    /// Relative path inside the torrent (components joined by `/`).
    pub path: String,
    /// File byte length.
    pub size: u64,
}

/// Swarm discovery and passive DHT activity metrics for a torrent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SwarmStatsDto {
    /// Unix timestamp (seconds) of the most recent observation.
    pub last_seen_at: u64,
    /// Number of unique peers observed at initial discovery.
    pub discovery_peers: u32,
    /// Cumulative passive DHT hit count.
    pub passive_hits_total: u64,
    /// Time-decayed recent activity score in milli-hits (`1` passive hit = `1000`).
    pub recent_activity_milli: u32,
}

/// JSON/NDJSON representation of an indexed torrent record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentDto {
    /// Permanent SQLite row identifier.
    pub id: u64,
    /// Lowercase 40-hex `BitTorrent` v1 info-hash, if present.
    pub v1_hash: Option<String>,
    /// Lowercase 64-hex `BitTorrent` v2 info-hash, if present.
    pub v2_hash: Option<String>,
    /// BEP 9 / BEP 52 magnet URI.
    pub magnet: String,
    /// Torrent display name.
    pub name: String,
    /// Total torrent payload size in bytes.
    pub total_size: u64,
    /// Total number of files in the torrent.
    pub file_count: u64,
    /// Optional discovery/import source tag.
    pub source: Option<String>,
    /// Whether BEP 27 `private = 1` was set.
    pub private: bool,
    /// Whether the stored file list was truncated to top-N largest files.
    pub files_truncated: bool,
    /// Whether the file list is unknown (e.g. `no_info` import).
    pub files_unknown: bool,
    /// Unix timestamp (seconds) when the torrent was discovered.
    pub discovered_at: u64,
    /// Optional file listing (omitted from JSON when `None`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<FileDto>>,
    /// Optional swarm statistics (omitted from JSON when `None`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stats: Option<SwarmStatsDto>,
}

/// Structured JSON error payload returned by all HTTP error handlers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiErrorDto {
    /// Sanitized human-readable error message.
    pub error: String,
    /// Stable machine-readable error code.
    pub code: Cow<'static, str>,
}

/// Parsed boolean search query AST returned by `GET /v1/search/parse`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParseQueryDto {
    /// Root AST node of the validated query.
    pub ast: QueryAstNode,
}

/// Operating mode of the `btindexer` HTTP server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServerMode {
    /// Full crawler + storage + HTTP API daemon.
    Daemon,
    /// Read-only search/stats/health mode against `metadata.db`.
    SearchOnly,
}

impl ServerMode {
    /// Returns the stable `snake_case` identifier for this server mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Daemon => "daemon",
            Self::SearchOnly => "search_only",
        }
    }
}

/// Search execution strategy query parameter for `GET /v1/search`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApiSearchMode {
    /// Unranked streaming lookup using the Tantivy inverted index (default).
    #[default]
    Stream,
    /// BM25-ranked top-K lookup using the Tantivy inverted index.
    Ranked,
    /// Case-insensitive literal substring scan directly over `metadata.db`.
    Linear,
}

impl ApiSearchMode {
    /// Returns the stable `snake_case` wire string for this search mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stream => "stream",
            Self::Ranked => "ranked",
            Self::Linear => "linear",
        }
    }
}

impl From<ApiSearchMode> for SearchMode {
    fn from(mode: ApiSearchMode) -> Self {
        match mode {
            ApiSearchMode::Stream => Self::IndexedStream,
            ApiSearchMode::Ranked => Self::IndexedRanked,
            ApiSearchMode::Linear => Self::LinearScan,
        }
    }
}

impl From<SearchMode> for ApiSearchMode {
    fn from(mode: SearchMode) -> Self {
        match mode {
            SearchMode::IndexedStream => Self::Stream,
            SearchMode::IndexedRanked => Self::Ranked,
            SearchMode::LinearScan => Self::Linear,
        }
    }
}

/// Permanent SQLite and derived Fjall storage metrics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreStatsDto {
    /// Highest persisted torrent ID (`0` when empty).
    pub max_id: u64,
    /// Total rows in `metadata.db`.
    pub torrent_count: u64,
    /// Main SQLite database file size on disk in bytes.
    pub db_size_bytes: u64,
    /// Derived Fjall `last_indexed_id` watermark, if available.
    pub last_indexed_id: Option<u64>,
    /// Whether `<derived_dir>.lock` is held by another live process.
    pub derived_locked: bool,
    /// Number of dirty swarm-stats entries pending in memory (daemon mode only).
    pub dirty_stats_entries: Option<usize>,
    /// Cumulative swarm-stats updates dropped due to buffer capacity (daemon mode only).
    pub dropped_stats_updates: Option<u64>,
    /// Number of entries held in the triage cache (daemon mode only).
    pub triage_cache_len: Option<usize>,
    /// Number of hashes currently tracked as in-flight (daemon mode only).
    pub in_flight_count: Option<usize>,
}

/// Point-in-time snapshot of DHT transport and KRPC metrics (mirrors `bt_dht::DhtMetricsSnapshot`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct DhtStatsDto {
    /// Total UDP packets successfully transmitted.
    pub packets_sent: u64,
    /// Total UDP datagrams received from the transport.
    pub packets_received: u64,
    /// Inbound packets silently dropped due to malformed bencode/KRPC encoding.
    pub malformed_dropped: u64,
    /// Inbound queries silently dropped due to global or per-IP rate limiting.
    pub rate_limited_dropped: u64,
    /// Valid passive `announce_peer` events emitted to the downstream consumer.
    pub passive_announces_emitted: u64,
    /// Valid passive `announce_peer` events dropped because the consumer channel was full/closed.
    pub passive_announces_dropped: u64,
    /// Outbound KRPC queries that expired without a matching response.
    pub outbound_timeouts: u64,
    /// Number of BEP 42 origin `NodeId` rekey operations performed on external-IP consensus.
    pub bep42_rekeys: u64,
    /// Live count of IPv4 routing-table contacts across active virtual nodes.
    pub routing_nodes_v4: u64,
    /// Live count of IPv6 routing-table contacts across active virtual nodes.
    pub routing_nodes_v6: u64,
}

/// Point-in-time snapshot of metadata fetcher metrics (mirrors `bt_metainfo::MetainfoMetricsSnapshot`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct MetainfoStatsDto {
    /// Total TCP dial attempts initiated.
    pub tcp_attempts: u64,
    /// Total uTP dial attempts initiated.
    pub utp_attempts: u64,
    /// Total metadata fetches succeeded over TCP.
    pub tcp_success: u64,
    /// Total metadata fetches succeeded over uTP.
    pub utp_success: u64,
    /// Total dial attempts initiated against IPv4 peers.
    pub v4_attempts: u64,
    /// Total metadata fetches succeeded from IPv4 peers.
    pub v4_success: u64,
    /// Total dial attempts initiated against IPv6 peers.
    pub v6_attempts: u64,
    /// Total metadata fetches succeeded from IPv6 peers.
    pub v6_success: u64,
    /// Total candidate peer attempts skipped due to per-IP rate limiting.
    pub rate_limited: u64,
    /// Total transport connect or session exchange timeouts observed.
    pub timeouts: u64,
    /// Total transport connect/bind/uTP setup errors observed.
    pub connect_errors: u64,
    /// Total pre-handshake I/O, handshake mismatch, or extension-bit errors observed.
    pub handshake_errors: u64,
    /// Total peers lacking `ut_metadata` support or valid `metadata_size`.
    pub missing_metadata: u64,
    /// Total post-handshake I/O, framing, bencode, or piece-assembly protocol errors observed.
    pub protocol_errors: u64,
    /// Total `ut_metadata` `Reject` responses observed.
    pub peer_rejects: u64,
    /// Total cryptographic hash verification mismatches observed.
    pub hash_mismatches: u64,
    /// Total hash-verified structurally invalid metainfo rejections observed.
    pub invalid_metainfo: u64,
}

/// Point-in-time snapshot of crawler pipeline metrics (mirrors `bt_crawler::CrawlerMetricsSnapshot`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CrawlerStatsDto {
    /// Total bootstrap resolution runs initiated.
    pub bootstrap_runs: u64,
    /// Total bootstrap resolution runs that returned an error.
    pub bootstrap_errors: u64,
    /// Total discovered node addresses dropped due to bounded queue saturation.
    pub discovered_nodes_dropped: u64,
    /// Total sampled info-hashes received from BEP 51 responses.
    pub samples_received: u64,
    /// Total passive `announce_peer` info-hashes received from DHT nodes.
    pub passive_announces_received: u64,
    /// Total hashes claimed for fetching (`TriageDecision::Fetch`).
    pub triaged_new: u64,
    /// Total hashes skipped as already known (`TriageDecision::SkipKnown`).
    pub triaged_known: u64,
    /// Total hashes skipped due to in-flight, banned, or cooldown state.
    pub triaged_skipped: u64,
    /// Total `triage_batch` store errors.
    pub triage_errors: u64,
    /// Total single-hop `get_peers` responses yielding at least one peer address.
    pub get_peers_ok: u64,
    /// Total single-hop `get_peers` responses yielding zero peers.
    pub get_peers_empty: u64,
    /// Total extra fan-out `get_peers` RPC queries dispatched when initial peers are insufficient.
    pub get_peers_fanout_queries: u64,
    /// Total dialable peer addresses discovered by `get_peers` fan-out queries.
    pub get_peers_fanout_peers_found: u64,
    /// Total metadata fetches succeeding with verified metainfo.
    pub metadata_fetched: u64,
    /// Total metadata fetches failing due to invalid metainfo, no usable peers, or peer errors.
    pub metadata_failed: u64,
    /// Total metadata fetches skipped due to per-IP rate limiting.
    pub metadata_rate_limited: u64,
    /// Total fetched torrents rejected by policy filter due to `private = 1`.
    pub filter_rejected_private: u64,
    /// Total fetched torrents rejected by policy filter due to short trimmed name.
    pub filter_rejected_name_short: u64,
    /// Total fetched torrents rejected by policy filter due to small total size.
    pub filter_rejected_size_small: u64,
    /// Total fetched torrents failing `NewTorrentRecord` domain validation.
    pub invalid_record_errors: u64,
    /// Total newly persisted torrents committed to permanent storage.
    pub torrents_persisted: u64,
    /// Total `persist_batch` store errors.
    pub persist_errors: u64,
    /// Total `record_fetch_failed_batch` store errors.
    pub failed_batch_errors: u64,
    /// Total `record_banned_batch` store errors.
    pub banned_batch_errors: u64,
    /// Total dirty swarm-stats entries flushed to derived storage.
    pub stats_flushed: u64,
    /// Total `flush_stats` store errors.
    pub stats_flush_errors: u64,
    /// Total `wal_checkpoint_passive` store errors.
    pub wal_checkpoint_errors: u64,
}

/// Point-in-time Tantivy search index metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SearchIndexStatsDto {
    /// Highest torrent ID durably committed in the search index (`0` when empty).
    pub last_indexed_id: u64,
    /// Number of SQLite rows not yet committed to the search index (`max_id - last_indexed_id`).
    pub lag_rows: u64,
    /// Number of documents visible in the current search index reader generation.
    pub docs: u64,
    /// Number of active Tantivy segments in the current reader generation.
    pub segments: u64,
    /// Total on-disk size of files in `search_index_dir` in bytes.
    pub disk_bytes: u64,
    /// Cumulative search index commits executed since daemon startup (daemon mode only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub commits_total: Option<u64>,
    /// Cumulative documents staged and committed since daemon startup (daemon mode only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub docs_indexed_total: Option<u64>,
    /// Duration of the most recent search index commit in milliseconds (daemon mode only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_commit_duration_ms: Option<u64>,
    /// Whether the background search indexer is currently catching up to SQLite (daemon mode only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catching_up: Option<bool>,
}

impl SearchIndexStatsDto {
    /// Builds a [`SearchIndexStatsDto`] from disk/reader snapshot and optional daemon metrics.
    #[must_use]
    pub fn from_snapshots(
        sqlite_max_id: u64,
        index: SearchIndexStatsSnapshot,
        metrics: Option<SearchIndexMetricsSnapshot>,
    ) -> Self {
        Self {
            last_indexed_id: index.last_indexed_id,
            lag_rows: sqlite_max_id.saturating_sub(index.last_indexed_id),
            docs: index.docs,
            segments: index.segments,
            disk_bytes: index.disk_bytes,
            commits_total: metrics.map(|m| m.commits_total),
            docs_indexed_total: metrics.map(|m| m.docs_indexed_total),
            last_commit_duration_ms: metrics.map(|m| m.last_commit_duration_ms),
            catching_up: metrics.map(|m| m.catching_up),
        }
    }
}

/// Combined store, search index, DHT, metainfo, and crawler statistics response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatsDto {
    /// Active server or inspection mode.
    pub mode: ServerMode,
    /// Permanent SQLite and derived Fjall store metrics.
    pub store: StoreStatsDto,
    /// Tantivy search index metrics (omitted when disabled or unavailable).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub search_index: Option<SearchIndexStatsDto>,
    /// Live DHT metrics (daemon mode only; omitted when `None`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dht: Option<DhtStatsDto>,
    /// Live metadata fetcher metrics (daemon mode only; omitted when `None`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metainfo: Option<MetainfoStatsDto>,
    /// Live crawler pipeline metrics (daemon mode only; omitted when `None`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub crawler: Option<CrawlerStatsDto>,
}

/// Response body returned by `GET /healthz`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthDto {
    /// Readiness status string (e.g. `"ok"`).
    pub status: Cow<'static, str>,
}

impl HealthDto {
    /// Returns a healthy `"ok"` readiness payload.
    #[must_use]
    pub const fn ok() -> Self {
        Self {
            status: Cow::Borrowed("ok"),
        }
    }
}

impl From<TorrentFile> for FileDto {
    fn from(file: TorrentFile) -> Self {
        Self {
            path: file.path,
            size: file.size,
        }
    }
}

impl From<SwarmStats> for SwarmStatsDto {
    fn from(stats: SwarmStats) -> Self {
        Self {
            last_seen_at: stats.last_seen_at,
            discovery_peers: stats.discovery_peers,
            passive_hits_total: stats.passive_hits_total,
            recent_activity_milli: stats.recent_activity_milli,
        }
    }
}

struct TorrentDtoParts {
    id: TorrentId,
    info_hash: InfoHash,
    name: String,
    total_size: u64,
    file_count: u64,
    source: Option<String>,
    flags: TorrentFlags,
    discovered_at: u64,
    files: Option<Vec<TorrentFile>>,
    stats: Option<SwarmStats>,
}

impl From<TorrentDtoParts> for TorrentDto {
    fn from(parts: TorrentDtoParts) -> Self {
        let magnet = parts.info_hash.to_magnet_uri(Some(&parts.name));
        Self {
            id: parts.id.get(),
            v1_hash: parts.info_hash.v1().map(|h| h.to_string()),
            v2_hash: parts.info_hash.v2().map(|h| h.to_string()),
            magnet,
            name: parts.name,
            total_size: parts.total_size,
            file_count: parts.file_count,
            source: parts.source,
            private: parts.flags.is_private(),
            files_truncated: parts.flags.is_files_truncated(),
            files_unknown: parts.flags.is_files_unknown(),
            discovered_at: parts.discovered_at,
            files: parts
                .files
                .map(|files| files.into_iter().map(FileDto::from).collect()),
            stats: parts.stats.map(SwarmStatsDto::from),
        }
    }
}

impl From<SearchHit> for TorrentDto {
    fn from(hit: SearchHit) -> Self {
        TorrentDtoParts {
            id: hit.id,
            info_hash: hit.info_hash,
            name: hit.name,
            total_size: hit.total_size,
            file_count: hit.file_count,
            source: hit.source,
            flags: hit.flags,
            discovered_at: hit.discovered_at,
            files: hit.files,
            stats: hit.stats,
        }
        .into()
    }
}

impl From<TorrentWithStats> for TorrentDto {
    fn from(item: TorrentWithStats) -> Self {
        TorrentDtoParts {
            id: item.torrent.id,
            info_hash: item.torrent.info_hash,
            name: item.torrent.name,
            total_size: item.torrent.total_size,
            file_count: item.torrent.file_count,
            source: item.torrent.source,
            flags: item.torrent.flags,
            discovered_at: item.torrent.discovered_at,
            files: Some(item.torrent.files),
            stats: item.stats,
        }
        .into()
    }
}

impl From<StoreStats> for StoreStatsDto {
    fn from(stats: StoreStats) -> Self {
        Self {
            max_id: stats.metadata.max_id,
            torrent_count: stats.metadata.torrent_count,
            db_size_bytes: stats.metadata.db_size_bytes,
            last_indexed_id: Some(stats.last_indexed_id),
            derived_locked: false,
            dirty_stats_entries: Some(stats.dirty_stats_entries),
            dropped_stats_updates: Some(stats.dropped_stats_updates),
            triage_cache_len: Some(stats.triage_cache_len),
            in_flight_count: Some(stats.in_flight_count),
        }
    }
}

impl From<DhtMetricsSnapshot> for DhtStatsDto {
    fn from(m: DhtMetricsSnapshot) -> Self {
        Self {
            packets_sent: m.packets_sent,
            packets_received: m.packets_received,
            malformed_dropped: m.malformed_dropped,
            rate_limited_dropped: m.rate_limited_dropped,
            passive_announces_emitted: m.passive_announces_emitted,
            passive_announces_dropped: m.passive_announces_dropped,
            outbound_timeouts: m.outbound_timeouts,
            bep42_rekeys: m.bep42_rekeys,
            routing_nodes_v4: m.routing_nodes_v4,
            routing_nodes_v6: m.routing_nodes_v6,
        }
    }
}

impl From<MetainfoMetricsSnapshot> for MetainfoStatsDto {
    fn from(m: MetainfoMetricsSnapshot) -> Self {
        Self {
            tcp_attempts: m.tcp_attempts,
            utp_attempts: m.utp_attempts,
            tcp_success: m.tcp_success,
            utp_success: m.utp_success,
            v4_attempts: m.v4_attempts,
            v4_success: m.v4_success,
            v6_attempts: m.v6_attempts,
            v6_success: m.v6_success,
            rate_limited: m.rate_limited,
            timeouts: m.timeouts,
            connect_errors: m.connect_errors,
            handshake_errors: m.handshake_errors,
            missing_metadata: m.missing_metadata,
            protocol_errors: m.protocol_errors,
            peer_rejects: m.peer_rejects,
            hash_mismatches: m.hash_mismatches,
            invalid_metainfo: m.invalid_metainfo,
        }
    }
}

impl From<CrawlerMetricsSnapshot> for CrawlerStatsDto {
    fn from(m: CrawlerMetricsSnapshot) -> Self {
        Self {
            bootstrap_runs: m.bootstrap_runs,
            bootstrap_errors: m.bootstrap_errors,
            discovered_nodes_dropped: m.discovered_nodes_dropped,
            samples_received: m.samples_received,
            passive_announces_received: m.passive_announces_received,
            triaged_new: m.triaged_new,
            triaged_known: m.triaged_known,
            triaged_skipped: m.triaged_skipped,
            triage_errors: m.triage_errors,
            get_peers_ok: m.get_peers_ok,
            get_peers_empty: m.get_peers_empty,
            get_peers_fanout_queries: m.get_peers_fanout_queries,
            get_peers_fanout_peers_found: m.get_peers_fanout_peers_found,
            metadata_fetched: m.metadata_fetched,
            metadata_failed: m.metadata_failed,
            metadata_rate_limited: m.metadata_rate_limited,
            filter_rejected_private: m.filter_rejected_private,
            filter_rejected_name_short: m.filter_rejected_name_short,
            filter_rejected_size_small: m.filter_rejected_size_small,
            invalid_record_errors: m.invalid_record_errors,
            torrents_persisted: m.torrents_persisted,
            persist_errors: m.persist_errors,
            failed_batch_errors: m.failed_batch_errors,
            banned_batch_errors: m.banned_batch_errors,
            stats_flushed: m.stats_flushed,
            stats_flush_errors: m.stats_flush_errors,
            wal_checkpoint_errors: m.wal_checkpoint_errors,
        }
    }
}

/// Maximum Unix timestamp representable as 4-digit RFC 3339 UTC (`9999-12-31T23:59:59Z`).
const MAX_RFC3339_YEAR_9999_SECS: u64 = 253_402_300_799;

/// Formats a Unix timestamp (seconds since epoch) as RFC 3339 UTC (`YYYY-MM-DDTHH:MM:SSZ`),
/// falling back to raw decimal seconds if beyond `9999-12-31T23:59:59Z`.
fn format_utc_timestamp(unix_secs: u64) -> String {
    if unix_secs > MAX_RFC3339_YEAR_9999_SECS {
        return unix_secs.to_string();
    }
    let Ok(days) = i64::try_from(unix_secs / 86_400) else {
        return unix_secs.to_string();
    };
    let secs_of_day = unix_secs % 86_400;
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;

    // Howard Hinnant's Gregorian `civil_from_days` (days since 1970-01-01).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);

    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}Z")
}

/// Formats a [`TorrentDto`] into a deterministic human-readable text block.
#[must_use]
pub fn format_torrent_text(torrent: &TorrentDto) -> String {
    let mut out = String::with_capacity(256);
    let _ = writeln!(out, "Name: {}", torrent.name);
    let _ = writeln!(out, "ID: {}", torrent.id);
    if let Some(v1) = &torrent.v1_hash {
        let _ = writeln!(out, "V1 Hash: {v1}");
    }
    if let Some(v2) = &torrent.v2_hash {
        let _ = writeln!(out, "V2 Hash: {v2}");
    }
    let _ = writeln!(out, "Size: {} bytes", torrent.total_size);
    let _ = writeln!(out, "Files Count: {}", torrent.file_count);
    let _ = writeln!(
        out,
        "Discovered At: {}",
        format_utc_timestamp(torrent.discovered_at)
    );
    if let Some(source) = &torrent.source {
        let _ = writeln!(out, "Source: {source}");
    }
    if torrent.private || torrent.files_truncated || torrent.files_unknown {
        let _ = writeln!(
            out,
            "Flags: private={} files_truncated={} files_unknown={}",
            torrent.private, torrent.files_truncated, torrent.files_unknown
        );
    }
    let _ = writeln!(out, "Magnet: {}", torrent.magnet);

    if let Some(stats) = &torrent.stats {
        let _ = writeln!(
            out,
            "Stats: last_seen_at={} discovery_peers={} passive_hits_total={} recent_activity_milli={}",
            format_utc_timestamp(stats.last_seen_at),
            stats.discovery_peers,
            stats.passive_hits_total,
            stats.recent_activity_milli
        );
    }

    if let Some(files) = &torrent.files {
        let _ = writeln!(out, "Files ({}):", files.len());
        for file in files {
            let _ = writeln!(out, "  {} ({} bytes)", file.path, file.size);
        }
        if torrent.files_truncated {
            let _ = writeln!(
                out,
                "  ... (truncated; total file count: {})",
                torrent.file_count
            );
        }
    }

    out
}

fn write_opt_metric<T: std::fmt::Display>(out: &mut String, label: &str, value: Option<T>) {
    if let Some(val) = value {
        let _ = writeln!(out, "  {label}: {val}");
    }
}

fn write_store_stats(out: &mut String, store: &StoreStatsDto) {
    let StoreStatsDto {
        max_id,
        torrent_count,
        db_size_bytes,
        last_indexed_id,
        derived_locked,
        dirty_stats_entries,
        dropped_stats_updates,
        triage_cache_len,
        in_flight_count,
    } = store;

    let _ = writeln!(out, "Store:");
    let _ = writeln!(out, "  max_id: {max_id}");
    let _ = writeln!(out, "  torrent_count: {torrent_count}");
    let _ = writeln!(out, "  db_size_bytes: {db_size_bytes}");
    match last_indexed_id {
        Some(id) => {
            let _ = writeln!(out, "  last_indexed_id: {id}");
        }
        None => {
            let _ = writeln!(out, "  last_indexed_id: unavailable");
        }
    }
    let _ = writeln!(out, "  derived_locked: {derived_locked}");
    write_opt_metric(out, "dirty_stats_entries", *dirty_stats_entries);
    write_opt_metric(out, "dropped_stats_updates", *dropped_stats_updates);
    write_opt_metric(out, "triage_cache_len", *triage_cache_len);
    write_opt_metric(out, "in_flight_count", *in_flight_count);
}

fn write_dht_stats(out: &mut String, dht: DhtStatsDto) {
    let DhtStatsDto {
        packets_sent,
        packets_received,
        malformed_dropped,
        rate_limited_dropped,
        passive_announces_emitted,
        passive_announces_dropped,
        outbound_timeouts,
        bep42_rekeys,
        routing_nodes_v4,
        routing_nodes_v6,
    } = dht;

    let _ = writeln!(out, "DHT:");
    let _ = writeln!(out, "  packets_sent: {packets_sent}");
    let _ = writeln!(out, "  packets_received: {packets_received}");
    let _ = writeln!(out, "  malformed_dropped: {malformed_dropped}");
    let _ = writeln!(out, "  rate_limited_dropped: {rate_limited_dropped}");
    let _ = writeln!(
        out,
        "  passive_announces_emitted: {passive_announces_emitted}"
    );
    let _ = writeln!(
        out,
        "  passive_announces_dropped: {passive_announces_dropped}"
    );
    let _ = writeln!(out, "  outbound_timeouts: {outbound_timeouts}");
    let _ = writeln!(out, "  bep42_rekeys: {bep42_rekeys}");
    let _ = writeln!(out, "  routing_nodes_v4: {routing_nodes_v4}");
    let _ = writeln!(out, "  routing_nodes_v6: {routing_nodes_v6}");
}

fn write_metainfo_stats(out: &mut String, metainfo: MetainfoStatsDto) {
    let MetainfoStatsDto {
        tcp_attempts,
        utp_attempts,
        tcp_success,
        utp_success,
        v4_attempts,
        v4_success,
        v6_attempts,
        v6_success,
        rate_limited,
        timeouts,
        connect_errors,
        handshake_errors,
        missing_metadata,
        protocol_errors,
        peer_rejects,
        hash_mismatches,
        invalid_metainfo,
    } = metainfo;

    let _ = writeln!(out, "Metainfo:");
    let _ = writeln!(out, "  tcp_attempts: {tcp_attempts}");
    let _ = writeln!(out, "  utp_attempts: {utp_attempts}");
    let _ = writeln!(out, "  tcp_success: {tcp_success}");
    let _ = writeln!(out, "  utp_success: {utp_success}");
    let _ = writeln!(out, "  v4_attempts: {v4_attempts}");
    let _ = writeln!(out, "  v4_success: {v4_success}");
    let _ = writeln!(out, "  v6_attempts: {v6_attempts}");
    let _ = writeln!(out, "  v6_success: {v6_success}");
    let _ = writeln!(out, "  rate_limited: {rate_limited}");
    let _ = writeln!(out, "  timeouts: {timeouts}");
    let _ = writeln!(out, "  connect_errors: {connect_errors}");
    let _ = writeln!(out, "  handshake_errors: {handshake_errors}");
    let _ = writeln!(out, "  missing_metadata: {missing_metadata}");
    let _ = writeln!(out, "  protocol_errors: {protocol_errors}");
    let _ = writeln!(out, "  peer_rejects: {peer_rejects}");
    let _ = writeln!(out, "  hash_mismatches: {hash_mismatches}");
    let _ = writeln!(out, "  invalid_metainfo: {invalid_metainfo}");
}

fn write_crawler_stats(out: &mut String, crawler: CrawlerStatsDto) {
    let CrawlerStatsDto {
        bootstrap_runs,
        bootstrap_errors,
        discovered_nodes_dropped,
        samples_received,
        passive_announces_received,
        triaged_new,
        triaged_known,
        triaged_skipped,
        triage_errors,
        get_peers_ok,
        get_peers_empty,
        get_peers_fanout_queries,
        get_peers_fanout_peers_found,
        metadata_fetched,
        metadata_failed,
        metadata_rate_limited,
        filter_rejected_private,
        filter_rejected_name_short,
        filter_rejected_size_small,
        invalid_record_errors,
        torrents_persisted,
        persist_errors,
        failed_batch_errors,
        banned_batch_errors,
        stats_flushed,
        stats_flush_errors,
        wal_checkpoint_errors,
    } = crawler;

    let _ = writeln!(out, "Crawler:");
    let _ = writeln!(out, "  bootstrap_runs: {bootstrap_runs}");
    let _ = writeln!(out, "  bootstrap_errors: {bootstrap_errors}");
    let _ = writeln!(
        out,
        "  discovered_nodes_dropped: {discovered_nodes_dropped}"
    );
    let _ = writeln!(out, "  samples_received: {samples_received}");
    let _ = writeln!(
        out,
        "  passive_announces_received: {passive_announces_received}"
    );
    let _ = writeln!(out, "  triaged_new: {triaged_new}");
    let _ = writeln!(out, "  triaged_known: {triaged_known}");
    let _ = writeln!(out, "  triaged_skipped: {triaged_skipped}");
    let _ = writeln!(out, "  triage_errors: {triage_errors}");
    let _ = writeln!(out, "  get_peers_ok: {get_peers_ok}");
    let _ = writeln!(out, "  get_peers_empty: {get_peers_empty}");
    let _ = writeln!(
        out,
        "  get_peers_fanout_queries: {get_peers_fanout_queries}"
    );
    let _ = writeln!(
        out,
        "  get_peers_fanout_peers_found: {get_peers_fanout_peers_found}"
    );
    let _ = writeln!(out, "  metadata_fetched: {metadata_fetched}");
    let _ = writeln!(out, "  metadata_failed: {metadata_failed}");
    let _ = writeln!(out, "  metadata_rate_limited: {metadata_rate_limited}");
    let _ = writeln!(out, "  filter_rejected_private: {filter_rejected_private}");
    let _ = writeln!(
        out,
        "  filter_rejected_name_short: {filter_rejected_name_short}"
    );
    let _ = writeln!(
        out,
        "  filter_rejected_size_small: {filter_rejected_size_small}"
    );
    let _ = writeln!(out, "  invalid_record_errors: {invalid_record_errors}");
    let _ = writeln!(out, "  torrents_persisted: {torrents_persisted}");
    let _ = writeln!(out, "  persist_errors: {persist_errors}");
    let _ = writeln!(out, "  failed_batch_errors: {failed_batch_errors}");
    let _ = writeln!(out, "  banned_batch_errors: {banned_batch_errors}");
    let _ = writeln!(out, "  stats_flushed: {stats_flushed}");
    let _ = writeln!(out, "  stats_flush_errors: {stats_flush_errors}");
    let _ = writeln!(out, "  wal_checkpoint_errors: {wal_checkpoint_errors}");
}

fn write_search_index_stats(out: &mut String, search_index: SearchIndexStatsDto) {
    let SearchIndexStatsDto {
        last_indexed_id,
        lag_rows,
        docs,
        segments,
        disk_bytes,
        commits_total,
        docs_indexed_total,
        last_commit_duration_ms,
        catching_up,
    } = search_index;

    let _ = writeln!(out, "Search Index:");
    let _ = writeln!(out, "  last_indexed_id: {last_indexed_id}");
    let _ = writeln!(out, "  lag_rows: {lag_rows}");
    let _ = writeln!(out, "  docs: {docs}");
    let _ = writeln!(out, "  segments: {segments}");
    let _ = writeln!(out, "  disk_bytes: {disk_bytes}");
    write_opt_metric(out, "commits_total", commits_total);
    write_opt_metric(out, "docs_indexed_total", docs_indexed_total);
    write_opt_metric(out, "last_commit_duration_ms", last_commit_duration_ms);
    write_opt_metric(out, "catching_up", catching_up);
}

/// Formats a [`StatsDto`] into a deterministic human-readable text report.
#[must_use]
pub fn format_stats_text(stats: &StatsDto) -> String {
    let StatsDto {
        mode,
        store,
        search_index,
        dht,
        metainfo,
        crawler,
    } = stats;

    let mut out = String::with_capacity(512);
    let _ = writeln!(out, "Mode: {}", mode.as_str());
    write_store_stats(&mut out, store);

    if let Some(search_index) = *search_index {
        write_search_index_stats(&mut out, search_index);
    }
    if let Some(dht) = *dht {
        write_dht_stats(&mut out, dht);
    }
    if let Some(metainfo) = *metainfo {
        write_metainfo_stats(&mut out, metainfo);
    }
    if let Some(crawler) = *crawler {
        write_crawler_stats(&mut out, crawler);
    }

    out
}

#[cfg(test)]
mod tests {
    use bt_protocol::infohash::{InfoHash, InfoHashV1, InfoHashV2};

    use super::*;

    fn sample_hybrid_torrent(include_files: bool, include_stats: bool) -> TorrentDto {
        let v1 = "0123456789abcdef0123456789abcdef01234567"
            .parse::<InfoHashV1>()
            .expect("valid v1");
        let v2 = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
            .parse::<InfoHashV2>()
            .expect("valid v2");
        let info_hash = InfoHash::Hybrid { v1, v2 };
        let name = "Ubuntu 24.04 LTS".to_owned();

        TorrentDto {
            id: 42,
            v1_hash: Some(v1.to_string()),
            v2_hash: Some(v2.to_string()),
            magnet: info_hash.to_magnet_uri(Some(&name)),
            name,
            total_size: 4_800_000_000,
            file_count: 2,
            source: Some("dht".to_owned()),
            private: false,
            files_truncated: false,
            files_unknown: false,
            discovered_at: 1_700_000_000,
            files: include_files.then(|| {
                vec![
                    FileDto {
                        path: "ubuntu-24.04.iso".to_owned(),
                        size: 4_799_999_000,
                    },
                    FileDto {
                        path: "SHA256SUMS".to_owned(),
                        size: 1_000,
                    },
                ]
            }),
            stats: include_stats.then_some(SwarmStatsDto {
                last_seen_at: 1_700_001_000,
                discovery_peers: 12,
                passive_hits_total: 88,
                recent_activity_milli: 4_500,
            }),
        }
    }

    #[test]
    fn torrent_dto_omits_optional_files_and_stats_when_none() {
        let dto = sample_hybrid_torrent(false, false);
        let value = serde_json::to_value(&dto).expect("serialize torrent");
        let obj = value.as_object().expect("json object");

        assert!(!obj.contains_key("files"));
        assert!(!obj.contains_key("stats"));
        assert_eq!(obj["id"], 42);
        assert_eq!(obj["v1_hash"], "0123456789abcdef0123456789abcdef01234567");
        assert_eq!(
            obj["v2_hash"],
            "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
        );
        let magnet = obj["magnet"].as_str().expect("magnet string");
        assert!(magnet.contains("xt=urn:btih:0123456789abcdef0123456789abcdef01234567"));
        assert!(magnet.contains(
            "xt=urn:btmh:1220abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
        ));
        assert!(magnet.contains("dn=Ubuntu%2024.04%20LTS"));
    }

    #[test]
    fn torrent_dto_includes_files_and_stats_when_some() {
        let dto = sample_hybrid_torrent(true, true);
        let value = serde_json::to_value(&dto).expect("serialize torrent");
        let obj = value.as_object().expect("json object");

        assert_eq!(obj["files"].as_array().expect("files array").len(), 2);
        assert_eq!(obj["files"][0]["path"], "ubuntu-24.04.iso");
        assert_eq!(obj["stats"]["discovery_peers"], 12);
        assert_eq!(obj["stats"]["passive_hits_total"], 88);
    }

    #[test]
    fn stats_dto_serializes_mode_snake_case_and_omits_absent_sections() {
        let search_only = StatsDto {
            mode: ServerMode::SearchOnly,
            store: StoreStatsDto {
                max_id: 100,
                torrent_count: 95,
                db_size_bytes: 65_536,
                last_indexed_id: None,
                derived_locked: true,
                dirty_stats_entries: None,
                dropped_stats_updates: None,
                triage_cache_len: None,
                in_flight_count: None,
            },
            dht: None,
            search_index: None,
            metainfo: None,
            crawler: None,
        };
        let value = serde_json::to_value(&search_only).expect("serialize stats");
        let obj = value.as_object().expect("json object");
        assert_eq!(obj["mode"], "search_only");
        assert_eq!(obj["store"]["derived_locked"], true);
        assert!(obj["store"]["last_indexed_id"].is_null());
        assert!(!obj.contains_key("search_index"));
        assert!(!obj.contains_key("dht"));
        assert!(!obj.contains_key("metainfo"));
        assert!(!obj.contains_key("crawler"));

        let daemon = StatsDto {
            mode: ServerMode::Daemon,
            store: StoreStatsDto {
                max_id: 100,
                torrent_count: 95,
                db_size_bytes: 65_536,
                last_indexed_id: Some(100),
                derived_locked: false,
                dirty_stats_entries: Some(3),
                dropped_stats_updates: Some(1),
                triage_cache_len: Some(50),
                in_flight_count: Some(4),
            },
            search_index: Some(SearchIndexStatsDto {
                last_indexed_id: 98,
                lag_rows: 2,
                docs: 94,
                segments: 3,
                disk_bytes: 12_345,
                commits_total: Some(4),
                docs_indexed_total: Some(94),
                last_commit_duration_ms: Some(17),
                catching_up: Some(false),
            }),
            dht: Some(DhtStatsDto {
                packets_sent: 10,
                ..DhtStatsDto::default()
            }),
            metainfo: Some(MetainfoStatsDto {
                tcp_success: 7,
                ..MetainfoStatsDto::default()
            }),
            crawler: Some(CrawlerStatsDto {
                torrents_persisted: 95,
                ..CrawlerStatsDto::default()
            }),
        };
        let daemon_value = serde_json::to_value(&daemon).expect("serialize daemon stats");
        assert_eq!(daemon_value["mode"], "daemon");
        assert_eq!(daemon_value["search_index"]["last_indexed_id"], 98);
        assert_eq!(daemon_value["search_index"]["lag_rows"], 2);
        assert_eq!(daemon_value["search_index"]["commits_total"], 4);
        assert_eq!(daemon_value["dht"]["packets_sent"], 10);
        assert_eq!(daemon_value["metainfo"]["tcp_success"], 7);
        assert_eq!(daemon_value["crawler"]["torrents_persisted"], 95);
    }

    #[test]
    fn api_error_and_health_dtos_serialize_expected_fields() {
        let err = ApiErrorDto {
            error: "invalid hash".to_owned(),
            code: Cow::Borrowed("invalid_infohash"),
        };
        let err_val = serde_json::to_value(&err).expect("serialize error");
        assert_eq!(
            err_val,
            serde_json::json!({
                "error": "invalid hash",
                "code": "invalid_infohash"
            })
        );

        let health = HealthDto::ok();
        let health_val = serde_json::to_value(&health).expect("serialize health");
        assert_eq!(health_val, serde_json::json!({ "status": "ok" }));
    }

    #[test]
    fn health_dto_serde_round_trip() {
        let health = HealthDto::ok();
        let json = serde_json::to_string(&health).expect("serialize health");
        assert_eq!(json, r#"{"status":"ok"}"#);
        let decoded: HealthDto = serde_json::from_str(&json).expect("deserialize health");
        assert_eq!(decoded, health);
        assert_eq!(decoded.status, "ok");
    }

    #[test]
    fn api_search_mode_wire_strings_and_round_trip() {
        for (api_mode, search_mode, wire) in [
            (ApiSearchMode::Stream, SearchMode::IndexedStream, "stream"),
            (ApiSearchMode::Ranked, SearchMode::IndexedRanked, "ranked"),
            (ApiSearchMode::Linear, SearchMode::LinearScan, "linear"),
        ] {
            assert_eq!(api_mode.as_str(), wire);
            assert_eq!(SearchMode::from(api_mode), search_mode);
            assert_eq!(ApiSearchMode::from(search_mode), api_mode);
            assert_eq!(ApiSearchMode::from(SearchMode::from(api_mode)), api_mode);
            assert_eq!(
                SearchMode::from(ApiSearchMode::from(search_mode)),
                search_mode
            );
            assert_eq!(
                serde_json::to_value(api_mode).expect("serialize ApiSearchMode"),
                serde_json::json!(wire)
            );
            assert_eq!(
                serde_json::from_str::<ApiSearchMode>(&format!("\"{wire}\""))
                    .expect("deserialize ApiSearchMode"),
                api_mode
            );
        }
    }

    #[test]
    fn dto_serde_round_trips_preserve_optional_and_populated_fields() {
        for (include_files, include_stats) in [(false, false), (true, true)] {
            let dto = sample_hybrid_torrent(include_files, include_stats);
            let json = serde_json::to_string(&dto).expect("serialize torrent");
            let decoded: TorrentDto = serde_json::from_str(&json).expect("deserialize torrent");
            assert_eq!(decoded, dto);
        }

        let search_only_stats = StatsDto {
            mode: ServerMode::SearchOnly,
            store: StoreStatsDto {
                max_id: 10,
                torrent_count: 9,
                db_size_bytes: 4096,
                last_indexed_id: None,
                derived_locked: true,
                dirty_stats_entries: None,
                dropped_stats_updates: None,
                triage_cache_len: None,
                in_flight_count: None,
            },
            search_index: Some(SearchIndexStatsDto::from_snapshots(
                10,
                SearchIndexStatsSnapshot {
                    last_indexed_id: 9,
                    docs: 8,
                    segments: 2,
                    disk_bytes: 2048,
                },
                None,
            )),
            dht: None,
            metainfo: None,
            crawler: None,
        };
        let so_json = serde_json::to_string(&search_only_stats).expect("serialize search-only");
        assert!(!so_json.contains("commits_total"));
        assert_eq!(
            serde_json::from_str::<StatsDto>(&so_json).expect("deserialize search-only"),
            search_only_stats
        );

        let daemon_stats = StatsDto {
            mode: ServerMode::Daemon,
            store: StoreStatsDto {
                max_id: 100,
                torrent_count: 95,
                db_size_bytes: 65_536,
                last_indexed_id: Some(100),
                derived_locked: false,
                dirty_stats_entries: Some(3),
                dropped_stats_updates: Some(1),
                triage_cache_len: Some(50),
                in_flight_count: Some(4),
            },
            search_index: Some(SearchIndexStatsDto::from_snapshots(
                100,
                SearchIndexStatsSnapshot {
                    last_indexed_id: 100,
                    docs: 95,
                    segments: 4,
                    disk_bytes: 8192,
                },
                Some(SearchIndexMetricsSnapshot {
                    commits_total: 2,
                    docs_indexed_total: 95,
                    last_commit_duration_ms: 12,
                    catching_up: false,
                }),
            )),
            dht: Some(DhtStatsDto {
                packets_sent: 10,
                ..DhtStatsDto::default()
            }),
            metainfo: Some(MetainfoStatsDto {
                tcp_success: 7,
                ..MetainfoStatsDto::default()
            }),
            crawler: Some(CrawlerStatsDto {
                torrents_persisted: 95,
                ..CrawlerStatsDto::default()
            }),
        };
        let d_json = serde_json::to_string(&daemon_stats).expect("serialize daemon");
        assert_eq!(
            serde_json::from_str::<StatsDto>(&d_json).expect("deserialize daemon"),
            daemon_stats
        );

        let api_err = ApiErrorDto {
            error: "not found".to_owned(),
            code: Cow::Borrowed("not_found"),
        };
        let err_json = serde_json::to_string(&api_err).expect("serialize api error");
        let decoded_err: ApiErrorDto =
            serde_json::from_str(&err_json).expect("deserialize api error");
        assert_eq!(decoded_err, api_err);
    }

    #[test]
    fn format_torrent_text_renders_core_fields_stats_and_files() {
        let mut dto = sample_hybrid_torrent(true, true);
        dto.files_truncated = true;
        dto.file_count = 50;

        let text = format_torrent_text(&dto);
        assert!(text.contains("Name: Ubuntu 24.04 LTS"));
        assert!(text.contains("ID: 42"));
        assert!(text.contains("V1 Hash: 0123456789abcdef0123456789abcdef01234567"));
        assert!(
            text.contains(
                "V2 Hash: abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
            )
        );
        assert!(text.contains("Size: 4800000000 bytes"));
        assert!(text.contains("Files Count: 50"));
        assert!(text.contains("Discovered At: 2023-11-14T22:13:20Z"));
        assert!(text.contains("Source: dht"));
        assert!(text.contains("Flags: private=false files_truncated=true files_unknown=false"));
        assert!(text.contains("Magnet: magnet:?xt=urn:btih:"));
        assert!(text.contains("Stats: last_seen_at=2023-11-14T22:30:00Z discovery_peers=12 passive_hits_total=88 recent_activity_milli=4500"));
        assert!(text.contains("ubuntu-24.04.iso (4799999000 bytes)"));
        assert!(text.contains("truncated; total file count: 50"));
    }

    #[test]
    fn format_utc_timestamp_handles_boundaries_and_leap_years() {
        assert_eq!(format_utc_timestamp(0), "1970-01-01T00:00:00Z");
        assert_eq!(format_utc_timestamp(1_700_000_000), "2023-11-14T22:13:20Z");
        assert_eq!(format_utc_timestamp(1_709_251_199), "2024-02-29T23:59:59Z");
        assert_eq!(format_utc_timestamp(1_709_251_200), "2024-03-01T00:00:00Z");
        assert_eq!(format_utc_timestamp(4_107_542_399), "2100-02-28T23:59:59Z");
        assert_eq!(format_utc_timestamp(4_107_542_400), "2100-03-01T00:00:00Z");
        assert_eq!(
            format_utc_timestamp(MAX_RFC3339_YEAR_9999_SECS),
            "9999-12-31T23:59:59Z"
        );
        assert_eq!(
            format_utc_timestamp(MAX_RFC3339_YEAR_9999_SECS + 1),
            "253402300800"
        );
        assert_eq!(format_utc_timestamp(u64::MAX), u64::MAX.to_string());
    }

    #[test]
    fn format_torrent_text_omits_optional_sections_when_absent() {
        let mut dto = sample_hybrid_torrent(false, false);
        dto.source = None;

        let text = format_torrent_text(&dto);
        assert!(text.contains("Name: Ubuntu 24.04 LTS"));
        assert!(text.contains("ID: 42"));
        assert!(text.contains("Magnet: magnet:?xt=urn:btih:"));
        assert!(!text.contains("Source:"));
        assert!(!text.contains("Flags:"));
        assert!(!text.contains("Stats:"));
        assert!(!text.contains("Files ("));
    }

    #[test]
    fn format_stats_text_renders_search_only_and_daemon_sections() {
        let search_only = StatsDto {
            mode: ServerMode::SearchOnly,
            store: StoreStatsDto {
                max_id: 10,
                torrent_count: 10,
                db_size_bytes: 4096,
                last_indexed_id: None,
                derived_locked: false,
                dirty_stats_entries: None,
                dropped_stats_updates: None,
                triage_cache_len: None,
                in_flight_count: None,
            },
            search_index: None,
            dht: None,
            metainfo: None,
            crawler: None,
        };
        let search_only_text = format_stats_text(&search_only);
        assert!(search_only_text.contains("Mode: search_only"));
        assert!(search_only_text.contains("last_indexed_id: unavailable"));
        assert!(!search_only_text.contains("Search Index:"));
        assert!(!search_only_text.contains("DHT:"));

        let daemon = StatsDto {
            mode: ServerMode::Daemon,
            store: StoreStatsDto {
                max_id: 10,
                torrent_count: 10,
                db_size_bytes: 4096,
                last_indexed_id: Some(10),
                derived_locked: true,
                dirty_stats_entries: Some(2),
                dropped_stats_updates: Some(0),
                triage_cache_len: Some(20),
                in_flight_count: Some(1),
            },
            search_index: Some(SearchIndexStatsDto {
                last_indexed_id: 9,
                lag_rows: 1,
                docs: 9,
                segments: 2,
                disk_bytes: 4096,
                commits_total: Some(1),
                docs_indexed_total: Some(9),
                last_commit_duration_ms: Some(15),
                catching_up: Some(false),
            }),
            dht: Some(DhtStatsDto::default()),
            metainfo: Some(MetainfoStatsDto::default()),
            crawler: Some(CrawlerStatsDto::default()),
        };
        let daemon_text = format_stats_text(&daemon);
        assert!(daemon_text.contains("Mode: daemon"));
        assert!(daemon_text.contains("last_indexed_id: 10"));
        assert!(daemon_text.contains("dirty_stats_entries: 2"));
        assert!(daemon_text.contains("Search Index:"));
        assert!(daemon_text.contains("lag_rows: 1"));
        assert!(daemon_text.contains("commits_total: 1"));
        assert!(daemon_text.contains("catching_up: false"));
        assert!(daemon_text.contains("DHT:"));
        assert!(daemon_text.contains("routing_nodes_v4: 0"));
        assert!(daemon_text.contains("routing_nodes_v6: 0"));
        assert!(daemon_text.contains("Metainfo:"));
        assert!(daemon_text.contains("v4_attempts: 0"));
        assert!(daemon_text.contains("connect_errors: 0"));
        assert!(daemon_text.contains("protocol_errors: 0"));
        assert!(daemon_text.contains("Crawler:"));
        assert!(daemon_text.contains("get_peers_fanout_queries: 0"));
        assert!(daemon_text.contains("get_peers_fanout_peers_found: 0"));
    }

    #[test]
    fn dto_from_conversions_preserve_flags_hashes_files_and_stats() {
        use bt_store::{MetadataDbStats, StoredTorrent};

        let v1 = "0123456789abcdef0123456789abcdef01234567"
            .parse::<InfoHashV1>()
            .expect("v1");
        let v2 = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
            .parse::<InfoHashV2>()
            .expect("v2");
        let hit = SearchHit {
            id: TorrentId::try_from_u64(5).expect("id"),
            info_hash: InfoHash::V2(v2),
            name: "Pure V2".to_owned(),
            total_size: 8_192,
            file_count: 3,
            source: Some("import".to_owned()),
            flags: TorrentFlags::FILES_TRUNCATED | TorrentFlags::PRIVATE,
            discovered_at: 1_700_000_500,
            files: None,
            stats: None,
        };
        let hit_dto = TorrentDto::from(hit);
        assert_eq!(hit_dto.id, 5);
        assert_eq!(hit_dto.v1_hash, None);
        assert_eq!(hit_dto.v2_hash, Some(v2.to_string()));
        assert!(hit_dto.private);
        assert!(hit_dto.files_truncated);
        assert!(!hit_dto.files_unknown);
        assert_eq!(hit_dto.files, None);
        assert_eq!(hit_dto.stats, None);

        let tws = TorrentWithStats {
            torrent: StoredTorrent {
                id: TorrentId::try_from_u64(6).expect("id"),
                info_hash: InfoHash::V1(v1),
                name: "V1 Lookup".to_owned(),
                total_size: 1_024,
                file_count: 1,
                source: None,
                flags: TorrentFlags::IS_SINGLE_FILE,
                discovered_at: 1_700_000_600,
                files: vec![TorrentFile {
                    path: "a.bin".to_owned(),
                    size: 1_024,
                }],
            },
            stats: Some(SwarmStats {
                last_seen_at: 1_700_000_700,
                discovery_peers: 4,
                passive_hits_total: 15,
                recent_activity_milli: 3_000,
            }),
        };
        let tws_dto = TorrentDto::from(tws);
        assert_eq!(tws_dto.id, 6);
        assert_eq!(tws_dto.v1_hash, Some(v1.to_string()));
        assert_eq!(tws_dto.files.as_ref().expect("files").len(), 1);
        assert_eq!(tws_dto.stats.as_ref().expect("stats").discovery_peers, 4);

        let store_dto = StoreStatsDto::from(StoreStats {
            metadata: MetadataDbStats {
                max_id: 20,
                torrent_count: 18,
                db_size_bytes: 8_192,
            },
            last_indexed_id: 20,
            dirty_stats_entries: 3,
            dropped_stats_updates: 1,
            triage_cache_len: 100,
            in_flight_count: 2,
        });
        assert_eq!(store_dto.max_id, 20);
        assert_eq!(store_dto.last_indexed_id, Some(20));
        assert!(!store_dto.derived_locked);
        assert_eq!(store_dto.dirty_stats_entries, Some(3));
        assert_eq!(store_dto.in_flight_count, Some(2));
    }

    #[test]
    fn dto_from_live_metric_snapshots_copies_every_field() {
        let dht = DhtStatsDto::from(DhtMetricsSnapshot {
            packets_sent: 1,
            packets_received: 2,
            malformed_dropped: 3,
            rate_limited_dropped: 4,
            passive_announces_emitted: 5,
            passive_announces_dropped: 6,
            outbound_timeouts: 7,
            bep42_rekeys: 8,
            routing_nodes_v4: 9,
            routing_nodes_v6: 10,
        });
        assert_eq!(dht.packets_sent, 1);
        assert_eq!(dht.bep42_rekeys, 8);
        assert_eq!(dht.routing_nodes_v4, 9);
        assert_eq!(dht.routing_nodes_v6, 10);

        let metainfo = MetainfoStatsDto::from(MetainfoMetricsSnapshot {
            tcp_attempts: 10,
            utp_attempts: 11,
            tcp_success: 12,
            utp_success: 13,
            v4_attempts: 19,
            v4_success: 20,
            v6_attempts: 21,
            v6_success: 22,
            rate_limited: 14,
            timeouts: 15,
            connect_errors: 23,
            handshake_errors: 24,
            missing_metadata: 25,
            protocol_errors: 26,
            peer_rejects: 16,
            hash_mismatches: 17,
            invalid_metainfo: 18,
        });
        assert_eq!(metainfo.tcp_attempts, 10);
        assert_eq!(metainfo.v4_attempts, 19);
        assert_eq!(metainfo.v6_success, 22);
        assert_eq!(metainfo.connect_errors, 23);
        assert_eq!(metainfo.handshake_errors, 24);
        assert_eq!(metainfo.missing_metadata, 25);
        assert_eq!(metainfo.protocol_errors, 26);
        assert_eq!(metainfo.invalid_metainfo, 18);

        let crawler = CrawlerStatsDto::from(CrawlerMetricsSnapshot {
            bootstrap_runs: 1,
            bootstrap_errors: 2,
            discovered_nodes_dropped: 3,
            samples_received: 4,
            passive_announces_received: 5,
            triaged_new: 6,
            triaged_known: 7,
            triaged_skipped: 8,
            triage_errors: 9,
            get_peers_ok: 10,
            get_peers_empty: 11,
            get_peers_fanout_queries: 26,
            get_peers_fanout_peers_found: 27,
            metadata_fetched: 12,
            metadata_failed: 13,
            metadata_rate_limited: 14,
            filter_rejected_private: 15,
            filter_rejected_name_short: 16,
            filter_rejected_size_small: 17,
            invalid_record_errors: 18,
            torrents_persisted: 19,
            persist_errors: 20,
            failed_batch_errors: 21,
            banned_batch_errors: 22,
            stats_flushed: 23,
            stats_flush_errors: 24,
            wal_checkpoint_errors: 25,
        });
        assert_eq!(crawler.bootstrap_runs, 1);
        assert_eq!(crawler.get_peers_fanout_queries, 26);
        assert_eq!(crawler.get_peers_fanout_peers_found, 27);
        assert_eq!(crawler.torrents_persisted, 19);
        assert_eq!(crawler.wal_checkpoint_errors, 25);
    }
}
