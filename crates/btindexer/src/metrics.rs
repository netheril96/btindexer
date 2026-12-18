#![forbid(unsafe_code)]
//! Pure Prometheus 0.0.4 text exposition renderer for [`StatsDto`].

use std::fmt::Write as _;

use crate::dto::{
    CrawlerStatsDto, DhtStatsDto, MetainfoStatsDto, SearchIndexStatsDto, StatsDto, StoreStatsDto,
};

/// Standard Prometheus 0.0.4 text exposition media type.
pub const CONTENT_TYPE_PROMETHEUS: &str = "text/plain; version=0.0.4; charset=utf-8";

#[derive(Clone, Copy)]
enum MetricType {
    Gauge,
    Counter,
}

impl MetricType {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Gauge => "gauge",
            Self::Counter => "counter",
        }
    }
}

fn write_family_header(out: &mut String, name: &str, help: &str, kind: MetricType) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {}", kind.as_str());
}

fn write_scalar_family(
    out: &mut String,
    name: &str,
    help: &str,
    kind: MetricType,
    value: impl std::fmt::Display,
) {
    write_family_header(out, name, help, kind);
    let _ = writeln!(out, "{name} {value}");
}

fn write_optional_scalar_family(
    out: &mut String,
    name: &str,
    help: &str,
    kind: MetricType,
    value: Option<impl std::fmt::Display>,
) {
    if let Some(val) = value {
        write_scalar_family(out, name, help, kind, val);
    }
}

fn write_labeled_family(
    out: &mut String,
    name: &str,
    help: &str,
    kind: MetricType,
    label_key: &str,
    samples: &[(&str, u64)],
) {
    write_family_header(out, name, help, kind);
    for (label_val, value) in samples {
        let _ = writeln!(out, "{name}{{{label_key}=\"{label_val}\"}} {value}");
    }
}

fn render_store_metrics(out: &mut String, store: &StoreStatsDto) {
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

    write_scalar_family(
        out,
        "btindexer_store_torrents",
        "Total rows currently stored in metadata.db.",
        MetricType::Gauge,
        *torrent_count,
    );
    write_scalar_family(
        out,
        "btindexer_store_max_id",
        "Highest persisted torrent ID in metadata.db (0 when empty).",
        MetricType::Gauge,
        *max_id,
    );
    write_scalar_family(
        out,
        "btindexer_store_db_size_bytes",
        "Main SQLite metadata.db file size on disk in bytes.",
        MetricType::Gauge,
        *db_size_bytes,
    );
    write_optional_scalar_family(
        out,
        "btindexer_store_last_indexed_id",
        "Derived Fjall last_indexed_id watermark.",
        MetricType::Gauge,
        *last_indexed_id,
    );
    write_scalar_family(
        out,
        "btindexer_store_derived_locked",
        "Whether the derived store lock is held by another process (1 = locked, 0 = unlocked).",
        MetricType::Gauge,
        u8::from(*derived_locked),
    );
    write_optional_scalar_family(
        out,
        "btindexer_store_dirty_stats_entries",
        "Dirty swarm-stats entries pending flush in memory.",
        MetricType::Gauge,
        *dirty_stats_entries,
    );
    write_optional_scalar_family(
        out,
        "btindexer_store_dropped_stats_updates_total",
        "Cumulative swarm-stats updates dropped due to buffer capacity.",
        MetricType::Counter,
        *dropped_stats_updates,
    );
    write_optional_scalar_family(
        out,
        "btindexer_store_triage_cache_entries",
        "Current number of entries held in the triage cache.",
        MetricType::Gauge,
        *triage_cache_len,
    );
    write_optional_scalar_family(
        out,
        "btindexer_store_in_flight_hashes",
        "Number of info-hashes currently tracked as in-flight.",
        MetricType::Gauge,
        *in_flight_count,
    );
}

fn render_dht_metrics(out: &mut String, dht: DhtStatsDto) {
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

    write_labeled_family(
        out,
        "btindexer_dht_packets_total",
        "Total DHT UDP packets sent or received.",
        MetricType::Counter,
        "direction",
        &[("sent", packets_sent), ("received", packets_received)],
    );
    write_labeled_family(
        out,
        "btindexer_dht_packets_dropped_total",
        "Inbound DHT packets silently dropped by reason.",
        MetricType::Counter,
        "reason",
        &[
            ("malformed", malformed_dropped),
            ("rate_limited", rate_limited_dropped),
        ],
    );
    write_labeled_family(
        out,
        "btindexer_dht_passive_announces_total",
        "Valid passive announce_peer events by delivery outcome.",
        MetricType::Counter,
        "outcome",
        &[
            ("emitted", passive_announces_emitted),
            ("dropped", passive_announces_dropped),
        ],
    );
    write_scalar_family(
        out,
        "btindexer_dht_outbound_timeouts_total",
        "Outbound KRPC queries that expired without a matching response.",
        MetricType::Counter,
        outbound_timeouts,
    );
    write_scalar_family(
        out,
        "btindexer_dht_bep42_rekeys_total",
        "BEP 42 origin NodeId rekey operations performed on external-IP consensus.",
        MetricType::Counter,
        bep42_rekeys,
    );
    write_labeled_family(
        out,
        "btindexer_dht_routing_nodes",
        "Live count of routing-table contacts across active virtual nodes by IP family.",
        MetricType::Gauge,
        "family",
        &[("v4", routing_nodes_v4), ("v6", routing_nodes_v6)],
    );
}

fn render_metainfo_metrics(out: &mut String, metainfo: MetainfoStatsDto) {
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

    write_labeled_family(
        out,
        "btindexer_metainfo_attempts_by_transport_total",
        "Total metadata dial attempts initiated by transport protocol.",
        MetricType::Counter,
        "transport",
        &[("tcp", tcp_attempts), ("utp", utp_attempts)],
    );
    write_labeled_family(
        out,
        "btindexer_metainfo_successes_by_transport_total",
        "Total metadata fetches succeeded by transport protocol.",
        MetricType::Counter,
        "transport",
        &[("tcp", tcp_success), ("utp", utp_success)],
    );
    write_labeled_family(
        out,
        "btindexer_metainfo_attempts_by_family_total",
        "Total metadata dial attempts initiated by IP address family.",
        MetricType::Counter,
        "family",
        &[("v4", v4_attempts), ("v6", v6_attempts)],
    );
    write_labeled_family(
        out,
        "btindexer_metainfo_successes_by_family_total",
        "Total metadata fetches succeeded by IP address family.",
        MetricType::Counter,
        "family",
        &[("v4", v4_success), ("v6", v6_success)],
    );
    write_labeled_family(
        out,
        "btindexer_metainfo_errors_total",
        "Total metadata fetch failures and rejections by error kind.",
        MetricType::Counter,
        "kind",
        &[
            ("rate_limited", rate_limited),
            ("timeout", timeouts),
            ("connect", connect_errors),
            ("handshake", handshake_errors),
            ("missing_metadata", missing_metadata),
            ("protocol", protocol_errors),
            ("peer_reject", peer_rejects),
            ("hash_mismatch", hash_mismatches),
            ("invalid_metainfo", invalid_metainfo),
        ],
    );
}

fn render_crawler_discovery_metrics(out: &mut String, crawler: CrawlerStatsDto) {
    write_scalar_family(
        out,
        "btindexer_crawler_bootstrap_runs_total",
        "Total crawler bootstrap resolution runs initiated.",
        MetricType::Counter,
        crawler.bootstrap_runs,
    );
    write_scalar_family(
        out,
        "btindexer_crawler_bootstrap_errors_total",
        "Total crawler bootstrap resolution runs that returned an error.",
        MetricType::Counter,
        crawler.bootstrap_errors,
    );
    write_scalar_family(
        out,
        "btindexer_crawler_discovered_nodes_dropped_total",
        "Total discovered node addresses dropped due to bounded queue saturation.",
        MetricType::Counter,
        crawler.discovered_nodes_dropped,
    );
    write_scalar_family(
        out,
        "btindexer_crawler_samples_received_total",
        "Total sampled info-hashes received from BEP 51 responses.",
        MetricType::Counter,
        crawler.samples_received,
    );
    write_scalar_family(
        out,
        "btindexer_crawler_passive_announces_received_total",
        "Total passive announce_peer info-hashes received from DHT nodes.",
        MetricType::Counter,
        crawler.passive_announces_received,
    );
    write_labeled_family(
        out,
        "btindexer_crawler_triaged_total",
        "Total discovered info-hashes processed by triage decision.",
        MetricType::Counter,
        "outcome",
        &[
            ("new", crawler.triaged_new),
            ("known", crawler.triaged_known),
            ("skipped", crawler.triaged_skipped),
        ],
    );
    write_scalar_family(
        out,
        "btindexer_crawler_triage_errors_total",
        "Total triage_batch store errors.",
        MetricType::Counter,
        crawler.triage_errors,
    );
    write_labeled_family(
        out,
        "btindexer_crawler_get_peers_total",
        "Total single-hop get_peers responses by peer discovery outcome.",
        MetricType::Counter,
        "outcome",
        &[
            ("ok", crawler.get_peers_ok),
            ("empty", crawler.get_peers_empty),
        ],
    );
    write_scalar_family(
        out,
        "btindexer_crawler_get_peers_fanout_queries_total",
        "Total extra fan-out get_peers RPC queries dispatched.",
        MetricType::Counter,
        crawler.get_peers_fanout_queries,
    );
    write_scalar_family(
        out,
        "btindexer_crawler_get_peers_fanout_peers_found_total",
        "Total dialable peer addresses discovered by get_peers fan-out queries.",
        MetricType::Counter,
        crawler.get_peers_fanout_peers_found,
    );
}

fn render_crawler_fetch_and_persist_metrics(out: &mut String, crawler: CrawlerStatsDto) {
    write_labeled_family(
        out,
        "btindexer_crawler_metadata_fetches_total",
        "Total crawler metadata fetch jobs by outcome.",
        MetricType::Counter,
        "outcome",
        &[
            ("fetched", crawler.metadata_fetched),
            ("failed", crawler.metadata_failed),
            ("rate_limited", crawler.metadata_rate_limited),
        ],
    );
    write_labeled_family(
        out,
        "btindexer_crawler_filter_rejected_total",
        "Total fetched torrents rejected by policy filter by reason.",
        MetricType::Counter,
        "reason",
        &[
            ("private", crawler.filter_rejected_private),
            ("name_short", crawler.filter_rejected_name_short),
            ("size_small", crawler.filter_rejected_size_small),
        ],
    );
    write_scalar_family(
        out,
        "btindexer_crawler_invalid_record_errors_total",
        "Total fetched torrents failing domain validation.",
        MetricType::Counter,
        crawler.invalid_record_errors,
    );
    write_scalar_family(
        out,
        "btindexer_crawler_torrents_persisted_total",
        "Total newly persisted torrents committed to permanent storage.",
        MetricType::Counter,
        crawler.torrents_persisted,
    );
    write_labeled_family(
        out,
        "btindexer_crawler_store_errors_total",
        "Total crawler persistence and maintenance store errors by operation.",
        MetricType::Counter,
        "op",
        &[
            ("persist", crawler.persist_errors),
            ("failed_batch", crawler.failed_batch_errors),
            ("banned_batch", crawler.banned_batch_errors),
            ("stats_flush", crawler.stats_flush_errors),
            ("wal_checkpoint", crawler.wal_checkpoint_errors),
        ],
    );
    write_scalar_family(
        out,
        "btindexer_crawler_stats_flushed_total",
        "Total dirty swarm-stats entries flushed to derived storage.",
        MetricType::Counter,
        crawler.stats_flushed,
    );
}

fn render_crawler_metrics(out: &mut String, crawler: CrawlerStatsDto) {
    // Exhaustive destructure enforces compile-time updates if CrawlerStatsDto gains fields.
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

    let validated = CrawlerStatsDto {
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
    };
    render_crawler_discovery_metrics(out, validated);
    render_crawler_fetch_and_persist_metrics(out, validated);
}

fn render_search_index_metrics(out: &mut String, search_index: &SearchIndexStatsDto) {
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

    write_scalar_family(
        out,
        "btindexer_search_index_last_indexed_id",
        "Highest torrent ID durably committed in the Tantivy search index.",
        MetricType::Gauge,
        *last_indexed_id,
    );
    write_scalar_family(
        out,
        "btindexer_search_index_lag_rows",
        "Number of SQLite torrent rows not yet committed to the search index.",
        MetricType::Gauge,
        *lag_rows,
    );
    write_scalar_family(
        out,
        "btindexer_search_index_docs",
        "Number of documents visible in the active search index reader generation.",
        MetricType::Gauge,
        *docs,
    );
    write_scalar_family(
        out,
        "btindexer_search_index_segments",
        "Number of active Tantivy segments in the search index.",
        MetricType::Gauge,
        *segments,
    );
    write_scalar_family(
        out,
        "btindexer_search_index_disk_bytes",
        "Total on-disk size in bytes of files inside search_index_dir.",
        MetricType::Gauge,
        *disk_bytes,
    );
    write_optional_scalar_family(
        out,
        "btindexer_search_index_commits_total",
        "Cumulative search index commits executed since daemon startup.",
        MetricType::Counter,
        *commits_total,
    );
    write_optional_scalar_family(
        out,
        "btindexer_search_index_docs_indexed_total",
        "Cumulative torrent documents staged and committed since daemon startup.",
        MetricType::Counter,
        *docs_indexed_total,
    );
    write_optional_scalar_family(
        out,
        "btindexer_search_index_last_commit_duration_ms",
        "Duration of the most recent search index commit in milliseconds.",
        MetricType::Gauge,
        *last_commit_duration_ms,
    );
    write_optional_scalar_family(
        out,
        "btindexer_search_index_catching_up",
        "Whether the background search indexer is currently catching up to SQLite (1 = catching up, 0 = steady state).",
        MetricType::Gauge,
        catching_up.map(u8::from),
    );
}

/// Renders a [`StatsDto`] snapshot into standard Prometheus 0.0.4 text exposition format.
#[must_use]
pub fn render_prometheus_metrics(stats: &StatsDto) -> String {
    let StatsDto {
        mode,
        store,
        search_index,
        dht,
        metainfo,
        crawler,
    } = stats;

    let mut out = String::with_capacity(4096);
    write_labeled_family(
        &mut out,
        "btindexer_mode_info",
        "Active btindexer HTTP server operating mode (value is always 1).",
        MetricType::Gauge,
        "mode",
        &[(mode.as_str(), 1)],
    );
    render_store_metrics(&mut out, store);

    if let Some(search_stats) = search_index {
        render_search_index_metrics(&mut out, search_stats);
    }
    if let Some(dht_stats) = dht {
        render_dht_metrics(&mut out, *dht_stats);
    }
    if let Some(metainfo_stats) = metainfo {
        render_metainfo_metrics(&mut out, *metainfo_stats);
    }
    if let Some(crawler_stats) = crawler {
        render_crawler_metrics(&mut out, *crawler_stats);
    }

    out
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use crate::dto::ServerMode;

    use super::*;

    type LabelPairs = Vec<(String, String)>;
    type SeriesKey = (String, LabelPairs);

    struct ParsedPrometheus {
        family_types: BTreeMap<String, String>,
        series: BTreeMap<SeriesKey, String>,
    }

    fn is_valid_metric_name(name: &str) -> bool {
        let mut chars = name.chars();
        let Some(first) = chars.next() else {
            return false;
        };
        (first.is_ascii_alphabetic() || first == '_' || first == ':')
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':')
    }

    fn is_valid_label_name(name: &str) -> bool {
        let mut chars = name.chars();
        let Some(first) = chars.next() else {
            return false;
        };
        !name.starts_with("__")
            && (first.is_ascii_alphabetic() || first == '_')
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    }

    fn parse_labels(raw: &str) -> LabelPairs {
        let mut labels = Vec::new();
        for pair in raw.split(',') {
            let (key, quoted_val) = pair
                .split_once('=')
                .unwrap_or_else(|| panic!("invalid label pair {pair:?} in {raw:?}"));
            assert!(
                is_valid_label_name(key),
                "invalid Prometheus label name {key:?}"
            );
            let val = quoted_val
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .unwrap_or_else(|| panic!("label value must be double-quoted: {quoted_val:?}"));
            assert!(
                !val.is_empty() && !val.contains(['"', '\\', '\n', '\r']),
                "invalid unescaped characters in label value {val:?}"
            );
            labels.push((key.to_owned(), val.to_owned()));
        }
        labels
    }

    struct ParserState {
        helps: BTreeMap<String, String>,
        family_types: BTreeMap<String, String>,
        series: BTreeMap<SeriesKey, String>,
        current_family: Option<String>,
        awaiting_type_for: Option<String>,
    }

    fn parse_help_line(state: &mut ParserState, line: &str, line_no: usize) {
        let rest = line.strip_prefix("# HELP ").expect("help prefix");
        assert!(
            state.awaiting_type_for.is_none(),
            "line {line_no}: # HELP appeared before # TYPE for previous family"
        );
        let (name, help_text) = rest
            .split_once(' ')
            .unwrap_or_else(|| panic!("invalid # HELP line: {line:?}"));
        assert!(
            is_valid_metric_name(name),
            "invalid metric name {name:?} in # HELP"
        );
        assert!(
            !help_text.trim().is_empty(),
            "empty help text for metric {name}"
        );
        assert!(
            state
                .helps
                .insert(name.to_owned(), help_text.to_owned())
                .is_none(),
            "duplicate # HELP for family {name}"
        );
        state.awaiting_type_for = Some(name.to_owned());
        state.current_family = Some(name.to_owned());
    }

    fn parse_type_line(state: &mut ParserState, line: &str) {
        let rest = line.strip_prefix("# TYPE ").expect("type prefix");
        let (name, kind) = rest
            .split_once(' ')
            .unwrap_or_else(|| panic!("invalid # TYPE line: {line:?}"));
        assert_eq!(
            state.awaiting_type_for.as_deref(),
            Some(name),
            "# TYPE for {name} must immediately follow matching # HELP"
        );
        state.awaiting_type_for = None;
        assert!(
            matches!(kind, "gauge" | "counter"),
            "unexpected Prometheus metric type {kind:?} for {name}"
        );
        let expected_kind = if name.ends_with("_total") {
            "counter"
        } else {
            "gauge"
        };
        assert_eq!(
            kind, expected_kind,
            "metric {name} must have TYPE {expected_kind}"
        );
        assert!(
            state
                .family_types
                .insert(name.to_owned(), kind.to_owned())
                .is_none(),
            "duplicate # TYPE for family {name}"
        );
    }

    fn parse_sample_line(state: &mut ParserState, line: &str) {
        assert!(
            !line.starts_with('#'),
            "unexpected comment line in Prometheus output: {line:?}"
        );
        if let Some(missing_type_for) = &state.awaiting_type_for {
            panic!("sample line appeared before # TYPE for {missing_type_for}");
        }

        let (metric_and_labels, raw_value) = line
            .split_once(' ')
            .unwrap_or_else(|| panic!("invalid sample line (missing space): {line:?}"));
        let (name, labels) = if let Some((n, rest)) = metric_and_labels.split_once('{') {
            let inner = rest
                .strip_suffix('}')
                .unwrap_or_else(|| panic!("unclosed label brace in {line:?}"));
            (n, parse_labels(inner))
        } else {
            (metric_and_labels, Vec::new())
        };

        assert!(
            is_valid_metric_name(name),
            "invalid sample metric name {name:?}"
        );
        assert_eq!(
            state.current_family.as_deref(),
            Some(name),
            "sample {name} is not grouped under its active family header"
        );

        let parsed_f64: f64 = raw_value
            .parse()
            .unwrap_or_else(|e| panic!("invalid numeric value {raw_value:?} for {name}: {e}"));
        assert!(
            parsed_f64.is_finite(),
            "non-finite value {raw_value:?} for {name}"
        );

        let key = (name.to_owned(), labels);
        assert!(
            state
                .series
                .insert(key.clone(), raw_value.to_owned())
                .is_none(),
            "duplicate time series {key:?}"
        );
    }

    fn parse_and_validate_prometheus(text: &str) -> ParsedPrometheus {
        assert!(!text.is_empty(), "Prometheus exposition must not be empty");
        assert!(
            text.ends_with('\n'),
            "Prometheus exposition must end with a trailing newline"
        );
        assert!(
            !text.contains('\r'),
            "Prometheus exposition must use LF line endings"
        );

        let mut state = ParserState {
            helps: BTreeMap::new(),
            family_types: BTreeMap::new(),
            series: BTreeMap::new(),
            current_family: None,
            awaiting_type_for: None,
        };

        for (line_idx, line) in text.lines().enumerate() {
            assert!(
                !line.is_empty(),
                "unexpected empty line at line {}",
                line_idx + 1
            );
            if line.starts_with("# HELP ") {
                parse_help_line(&mut state, line, line_idx + 1);
            } else if line.starts_with("# TYPE ") {
                parse_type_line(&mut state, line);
            } else {
                parse_sample_line(&mut state, line);
            }
        }

        assert!(
            state.awaiting_type_for.is_none(),
            "trailing # HELP without matching # TYPE"
        );
        let help_keys: BTreeSet<&String> = state.helps.keys().collect();
        let type_keys: BTreeSet<&String> = state.family_types.keys().collect();
        assert_eq!(
            help_keys, type_keys,
            "every # HELP must have a matching # TYPE"
        );

        let families_with_samples: BTreeSet<&String> =
            state.series.keys().map(|(name, _)| name).collect();
        assert_eq!(
            families_with_samples, type_keys,
            "every declared family must have at least one emitted sample"
        );

        ParsedPrometheus {
            family_types: state.family_types,
            series: state.series,
        }
    }

    fn distinct_daemon_stats(derived_locked: bool, last_indexed_id: Option<u64>) -> StatsDto {
        StatsDto {
            mode: ServerMode::Daemon,
            store: StoreStatsDto {
                max_id: 2,
                torrent_count: 3,
                db_size_bytes: 4,
                last_indexed_id,
                derived_locked,
                dirty_stats_entries: Some(6),
                dropped_stats_updates: Some(7),
                triage_cache_len: Some(8),
                in_flight_count: Some(9),
            },
            search_index: Some(SearchIndexStatsDto {
                last_indexed_id: 64,
                lag_rows: 65,
                docs: 66,
                segments: 67,
                disk_bytes: 68,
                commits_total: Some(69),
                docs_indexed_total: Some(70),
                last_commit_duration_ms: Some(71),
                catching_up: Some(true),
            }),
            dht: Some(DhtStatsDto {
                packets_sent: 10,
                packets_received: 11,
                malformed_dropped: 12,
                rate_limited_dropped: 13,
                passive_announces_emitted: 14,
                passive_announces_dropped: 15,
                outbound_timeouts: 16,
                bep42_rekeys: 17,
                routing_nodes_v4: 18,
                routing_nodes_v6: 19,
            }),
            metainfo: Some(MetainfoStatsDto {
                tcp_attempts: 20,
                utp_attempts: 21,
                tcp_success: 22,
                utp_success: 23,
                v4_attempts: 24,
                v4_success: 25,
                v6_attempts: 26,
                v6_success: 27,
                rate_limited: 28,
                timeouts: 29,
                connect_errors: 30,
                handshake_errors: 31,
                missing_metadata: 32,
                protocol_errors: 33,
                peer_rejects: 34,
                hash_mismatches: 35,
                invalid_metainfo: 36,
            }),
            crawler: Some(CrawlerStatsDto {
                bootstrap_runs: 37,
                bootstrap_errors: 38,
                discovered_nodes_dropped: 39,
                samples_received: 40,
                passive_announces_received: 41,
                triaged_new: 42,
                triaged_known: 43,
                triaged_skipped: 44,
                triage_errors: 45,
                get_peers_ok: 46,
                get_peers_empty: 47,
                get_peers_fanout_queries: 48,
                get_peers_fanout_peers_found: 49,
                metadata_fetched: 50,
                metadata_failed: 51,
                metadata_rate_limited: 52,
                filter_rejected_private: 53,
                filter_rejected_name_short: 54,
                filter_rejected_size_small: 55,
                invalid_record_errors: 56,
                torrents_persisted: 57,
                persist_errors: 58,
                failed_batch_errors: 59,
                banned_batch_errors: 60,
                stats_flushed: 61,
                stats_flush_errors: 62,
                wal_checkpoint_errors: 63,
            }),
        }
    }

    fn series_val<'a>(
        parsed: &'a ParsedPrometheus,
        name: &str,
        labels: &[(&str, &str)],
    ) -> &'a str {
        let key = (
            name.to_owned(),
            labels
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        );
        parsed
            .series
            .get(&key)
            .unwrap_or_else(|| panic!("missing series {key:?}"))
    }

    type ExpectedSeries = (
        &'static str,
        &'static [(&'static str, &'static str)],
        &'static str,
    );

    const EXPECTED_STORE_DHT_METAINFO_SERIES: &[ExpectedSeries] = &[
        ("btindexer_mode_info", &[("mode", "daemon")], "1"),
        ("btindexer_store_torrents", &[], "3"),
        ("btindexer_store_max_id", &[], "2"),
        ("btindexer_store_db_size_bytes", &[], "4"),
        ("btindexer_store_last_indexed_id", &[], "5"),
        ("btindexer_store_derived_locked", &[], "1"),
        ("btindexer_store_dirty_stats_entries", &[], "6"),
        ("btindexer_store_dropped_stats_updates_total", &[], "7"),
        ("btindexer_store_triage_cache_entries", &[], "8"),
        ("btindexer_store_in_flight_hashes", &[], "9"),
        (
            "btindexer_dht_packets_total",
            &[("direction", "sent")],
            "10",
        ),
        (
            "btindexer_dht_packets_total",
            &[("direction", "received")],
            "11",
        ),
        (
            "btindexer_dht_packets_dropped_total",
            &[("reason", "malformed")],
            "12",
        ),
        (
            "btindexer_dht_packets_dropped_total",
            &[("reason", "rate_limited")],
            "13",
        ),
        (
            "btindexer_dht_passive_announces_total",
            &[("outcome", "emitted")],
            "14",
        ),
        (
            "btindexer_dht_passive_announces_total",
            &[("outcome", "dropped")],
            "15",
        ),
        ("btindexer_dht_outbound_timeouts_total", &[], "16"),
        ("btindexer_dht_bep42_rekeys_total", &[], "17"),
        ("btindexer_dht_routing_nodes", &[("family", "v4")], "18"),
        ("btindexer_dht_routing_nodes", &[("family", "v6")], "19"),
        (
            "btindexer_metainfo_attempts_by_transport_total",
            &[("transport", "tcp")],
            "20",
        ),
        (
            "btindexer_metainfo_attempts_by_transport_total",
            &[("transport", "utp")],
            "21",
        ),
        (
            "btindexer_metainfo_successes_by_transport_total",
            &[("transport", "tcp")],
            "22",
        ),
        (
            "btindexer_metainfo_successes_by_transport_total",
            &[("transport", "utp")],
            "23",
        ),
        (
            "btindexer_metainfo_attempts_by_family_total",
            &[("family", "v4")],
            "24",
        ),
        (
            "btindexer_metainfo_attempts_by_family_total",
            &[("family", "v6")],
            "26",
        ),
        (
            "btindexer_metainfo_successes_by_family_total",
            &[("family", "v4")],
            "25",
        ),
        (
            "btindexer_metainfo_successes_by_family_total",
            &[("family", "v6")],
            "27",
        ),
        (
            "btindexer_metainfo_errors_total",
            &[("kind", "rate_limited")],
            "28",
        ),
        (
            "btindexer_metainfo_errors_total",
            &[("kind", "timeout")],
            "29",
        ),
        (
            "btindexer_metainfo_errors_total",
            &[("kind", "connect")],
            "30",
        ),
        (
            "btindexer_metainfo_errors_total",
            &[("kind", "handshake")],
            "31",
        ),
        (
            "btindexer_metainfo_errors_total",
            &[("kind", "missing_metadata")],
            "32",
        ),
        (
            "btindexer_metainfo_errors_total",
            &[("kind", "protocol")],
            "33",
        ),
        (
            "btindexer_metainfo_errors_total",
            &[("kind", "peer_reject")],
            "34",
        ),
        (
            "btindexer_metainfo_errors_total",
            &[("kind", "hash_mismatch")],
            "35",
        ),
        (
            "btindexer_metainfo_errors_total",
            &[("kind", "invalid_metainfo")],
            "36",
        ),
    ];

    const EXPECTED_CRAWLER_SERIES: &[ExpectedSeries] = &[
        ("btindexer_crawler_bootstrap_runs_total", &[], "37"),
        ("btindexer_crawler_bootstrap_errors_total", &[], "38"),
        (
            "btindexer_crawler_discovered_nodes_dropped_total",
            &[],
            "39",
        ),
        ("btindexer_crawler_samples_received_total", &[], "40"),
        (
            "btindexer_crawler_passive_announces_received_total",
            &[],
            "41",
        ),
        (
            "btindexer_crawler_triaged_total",
            &[("outcome", "new")],
            "42",
        ),
        (
            "btindexer_crawler_triaged_total",
            &[("outcome", "known")],
            "43",
        ),
        (
            "btindexer_crawler_triaged_total",
            &[("outcome", "skipped")],
            "44",
        ),
        ("btindexer_crawler_triage_errors_total", &[], "45"),
        (
            "btindexer_crawler_get_peers_total",
            &[("outcome", "ok")],
            "46",
        ),
        (
            "btindexer_crawler_get_peers_total",
            &[("outcome", "empty")],
            "47",
        ),
        (
            "btindexer_crawler_get_peers_fanout_queries_total",
            &[],
            "48",
        ),
        (
            "btindexer_crawler_get_peers_fanout_peers_found_total",
            &[],
            "49",
        ),
        (
            "btindexer_crawler_metadata_fetches_total",
            &[("outcome", "fetched")],
            "50",
        ),
        (
            "btindexer_crawler_metadata_fetches_total",
            &[("outcome", "failed")],
            "51",
        ),
        (
            "btindexer_crawler_metadata_fetches_total",
            &[("outcome", "rate_limited")],
            "52",
        ),
        (
            "btindexer_crawler_filter_rejected_total",
            &[("reason", "private")],
            "53",
        ),
        (
            "btindexer_crawler_filter_rejected_total",
            &[("reason", "name_short")],
            "54",
        ),
        (
            "btindexer_crawler_filter_rejected_total",
            &[("reason", "size_small")],
            "55",
        ),
        ("btindexer_crawler_invalid_record_errors_total", &[], "56"),
        ("btindexer_crawler_torrents_persisted_total", &[], "57"),
        (
            "btindexer_crawler_store_errors_total",
            &[("op", "persist")],
            "58",
        ),
        (
            "btindexer_crawler_store_errors_total",
            &[("op", "failed_batch")],
            "59",
        ),
        (
            "btindexer_crawler_store_errors_total",
            &[("op", "banned_batch")],
            "60",
        ),
        (
            "btindexer_crawler_store_errors_total",
            &[("op", "stats_flush")],
            "62",
        ),
        (
            "btindexer_crawler_store_errors_total",
            &[("op", "wal_checkpoint")],
            "63",
        ),
        ("btindexer_crawler_stats_flushed_total", &[], "61"),
    ];

    const EXPECTED_SEARCH_INDEX_SERIES: &[ExpectedSeries] = &[
        ("btindexer_search_index_last_indexed_id", &[], "64"),
        ("btindexer_search_index_lag_rows", &[], "65"),
        ("btindexer_search_index_docs", &[], "66"),
        ("btindexer_search_index_segments", &[], "67"),
        ("btindexer_search_index_disk_bytes", &[], "68"),
        ("btindexer_search_index_commits_total", &[], "69"),
        ("btindexer_search_index_docs_indexed_total", &[], "70"),
        ("btindexer_search_index_last_commit_duration_ms", &[], "71"),
        ("btindexer_search_index_catching_up", &[], "1"),
    ];

    #[test]
    fn daemon_mode_emits_all_73_series_across_46_families_without_transposition() {
        let stats = distinct_daemon_stats(true, Some(5));
        let rendered = render_prometheus_metrics(&stats);
        let parsed = parse_and_validate_prometheus(&rendered);

        // 1 mode + 9 store + 9 search_index + 6 dht + 5 metainfo + 16 crawler = 46 families; 73 total series.
        assert_eq!(parsed.family_types.len(), 46);
        assert_eq!(parsed.series.len(), 73);

        let expected: Vec<ExpectedSeries> = EXPECTED_STORE_DHT_METAINFO_SERIES
            .iter()
            .chain(EXPECTED_CRAWLER_SERIES.iter())
            .chain(EXPECTED_SEARCH_INDEX_SERIES.iter())
            .copied()
            .collect();
        assert_eq!(expected.len(), 73);

        let distinct_numeric: BTreeSet<&str> = expected
            .iter()
            .filter(|(name, _, _)| {
                *name != "btindexer_mode_info"
                    && *name != "btindexer_store_derived_locked"
                    && *name != "btindexer_search_index_catching_up"
            })
            .map(|(_, _, val)| *val)
            .collect();
        assert_eq!(
            distinct_numeric.len(),
            70,
            "all 70 non-boolean numeric fields must use distinct test values to catch transpositions"
        );

        for (name, labels, expected_val) in expected {
            assert_eq!(
                series_val(&parsed, name, labels),
                expected_val,
                "mismatch for {name} {labels:?}"
            );
        }
    }

    #[test]
    fn derived_locked_and_optional_last_indexed_id_render_accurately() {
        let unlocked_without_watermark = distinct_daemon_stats(false, None);
        let rendered = render_prometheus_metrics(&unlocked_without_watermark);
        let parsed = parse_and_validate_prometheus(&rendered);

        assert_eq!(parsed.family_types.len(), 45);
        assert_eq!(parsed.series.len(), 72);
        assert_eq!(
            series_val(&parsed, "btindexer_store_derived_locked", &[]),
            "0"
        );
        assert!(!rendered.contains("btindexer_store_last_indexed_id"));
    }

    #[test]
    fn zero_values_are_emitted_as_exact_zeros() {
        let all_zeros = StatsDto {
            mode: ServerMode::Daemon,
            store: StoreStatsDto {
                max_id: 0,
                torrent_count: 0,
                db_size_bytes: 0,
                last_indexed_id: Some(0),
                derived_locked: false,
                dirty_stats_entries: Some(0),
                dropped_stats_updates: Some(0),
                triage_cache_len: Some(0),
                in_flight_count: Some(0),
            },
            search_index: Some(SearchIndexStatsDto {
                last_indexed_id: 0,
                lag_rows: 0,
                docs: 0,
                segments: 0,
                disk_bytes: 0,
                commits_total: Some(0),
                docs_indexed_total: Some(0),
                last_commit_duration_ms: Some(0),
                catching_up: Some(false),
            }),
            dht: Some(DhtStatsDto::default()),
            metainfo: Some(MetainfoStatsDto::default()),
            crawler: Some(CrawlerStatsDto::default()),
        };
        let zero_rendered = render_prometheus_metrics(&all_zeros);
        let zero_parsed = parse_and_validate_prometheus(&zero_rendered);
        assert_eq!(zero_parsed.family_types.len(), 46);
        assert_eq!(zero_parsed.series.len(), 73);
        for ((name, _), val) in &zero_parsed.series {
            let expected = if name == "btindexer_mode_info" {
                "1"
            } else {
                "0"
            };
            assert_eq!(val, expected, "expected {expected} for zeroed {name}");
        }
    }

    #[test]
    fn max_integers_format_as_exact_decimal() {
        let max_stats = StatsDto {
            mode: ServerMode::Daemon,
            store: StoreStatsDto {
                max_id: u64::MAX,
                torrent_count: u64::MAX,
                db_size_bytes: u64::MAX,
                last_indexed_id: Some(u64::MAX),
                derived_locked: true,
                dirty_stats_entries: Some(usize::MAX),
                dropped_stats_updates: Some(u64::MAX),
                triage_cache_len: Some(usize::MAX),
                in_flight_count: Some(usize::MAX),
            },
            search_index: Some(SearchIndexStatsDto {
                last_indexed_id: u64::MAX,
                lag_rows: u64::MAX,
                docs: u64::MAX,
                segments: u64::MAX,
                disk_bytes: u64::MAX,
                commits_total: Some(u64::MAX),
                docs_indexed_total: Some(u64::MAX),
                last_commit_duration_ms: Some(u64::MAX),
                catching_up: Some(false),
            }),
            dht: Some(DhtStatsDto {
                packets_sent: u64::MAX,
                bep42_rekeys: u64::MAX,
                routing_nodes_v6: u64::MAX,
                ..DhtStatsDto::default()
            }),
            metainfo: Some(MetainfoStatsDto {
                invalid_metainfo: u64::MAX,
                ..MetainfoStatsDto::default()
            }),
            crawler: Some(CrawlerStatsDto {
                torrents_persisted: u64::MAX,
                wal_checkpoint_errors: u64::MAX,
                ..CrawlerStatsDto::default()
            }),
        };
        let max_rendered = render_prometheus_metrics(&max_stats);
        let max_parsed = parse_and_validate_prometheus(&max_rendered);
        let u64_max_str = u64::MAX.to_string();
        let usize_max_str = usize::MAX.to_string();
        assert_eq!(
            series_val(&max_parsed, "btindexer_store_max_id", &[]),
            u64_max_str
        );
        assert_eq!(
            series_val(&max_parsed, "btindexer_store_dirty_stats_entries", &[]),
            usize_max_str
        );
        assert_eq!(
            series_val(&max_parsed, "btindexer_store_triage_cache_entries", &[]),
            usize_max_str
        );
        assert_eq!(
            series_val(&max_parsed, "btindexer_store_in_flight_hashes", &[]),
            usize_max_str
        );
        assert_eq!(
            series_val(&max_parsed, "btindexer_dht_bep42_rekeys_total", &[]),
            u64_max_str
        );
        assert_eq!(
            series_val(
                &max_parsed,
                "btindexer_metainfo_errors_total",
                &[("kind", "invalid_metainfo")],
            ),
            u64_max_str
        );
        assert_eq!(
            series_val(
                &max_parsed,
                "btindexer_crawler_store_errors_total",
                &[("op", "wal_checkpoint")],
            ),
            u64_max_str
        );
    }

    #[test]
    fn search_only_mode_omits_all_none_fields_and_sections() {
        let stats = StatsDto {
            mode: ServerMode::SearchOnly,
            store: StoreStatsDto {
                max_id: 42,
                torrent_count: 40,
                db_size_bytes: 16_384,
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
        let rendered = render_prometheus_metrics(&stats);
        let parsed = parse_and_validate_prometheus(&rendered);

        assert_eq!(parsed.family_types.len(), 5);
        assert_eq!(parsed.series.len(), 5);
        assert_eq!(
            series_val(&parsed, "btindexer_mode_info", &[("mode", "search_only")]),
            "1"
        );
        assert_eq!(series_val(&parsed, "btindexer_store_torrents", &[]), "40");
        assert_eq!(series_val(&parsed, "btindexer_store_max_id", &[]), "42");
        assert_eq!(
            series_val(&parsed, "btindexer_store_db_size_bytes", &[]),
            "16384"
        );
        assert_eq!(
            series_val(&parsed, "btindexer_store_derived_locked", &[]),
            "0"
        );

        for forbidden_prefix in [
            "btindexer_store_last_indexed_id",
            "btindexer_store_dirty_stats_entries",
            "btindexer_store_dropped_stats_updates_total",
            "btindexer_store_triage_cache_entries",
            "btindexer_store_in_flight_hashes",
            "btindexer_search_index_",
            "btindexer_dht_",
            "btindexer_metainfo_",
            "btindexer_crawler_",
        ] {
            assert!(
                !rendered.contains(forbidden_prefix),
                "search_only output must omit {forbidden_prefix}"
            );
        }

        // search_only with an active read-only search_index omits daemon-only search_index fields.
        let search_only_with_index = StatsDto {
            search_index: Some(SearchIndexStatsDto {
                last_indexed_id: 42,
                lag_rows: 0,
                docs: 40,
                segments: 2,
                disk_bytes: 8_192,
                commits_total: None,
                docs_indexed_total: None,
                last_commit_duration_ms: None,
                catching_up: None,
            }),
            ..stats
        };
        let rendered_with_idx = render_prometheus_metrics(&search_only_with_index);
        let parsed_with_idx = parse_and_validate_prometheus(&rendered_with_idx);
        assert_eq!(parsed_with_idx.family_types.len(), 10);
        assert_eq!(parsed_with_idx.series.len(), 10);
        assert_eq!(
            series_val(&parsed_with_idx, "btindexer_search_index_docs", &[]),
            "40"
        );
        assert_eq!(
            series_val(&parsed_with_idx, "btindexer_search_index_disk_bytes", &[]),
            "8192"
        );
        for forbidden_daemon in [
            "btindexer_search_index_commits_total",
            "btindexer_search_index_docs_indexed_total",
            "btindexer_search_index_last_commit_duration_ms",
            "btindexer_search_index_catching_up",
        ] {
            assert!(
                !rendered_with_idx.contains(forbidden_daemon),
                "search_only output must omit daemon-only metric {forbidden_daemon}"
            );
        }
    }

    #[test]
    fn render_prometheus_metrics_is_deterministic() {
        let stats = distinct_daemon_stats(true, Some(100));
        let first = render_prometheus_metrics(&stats);
        let second = render_prometheus_metrics(&stats);
        assert_eq!(first, second);
    }
}
