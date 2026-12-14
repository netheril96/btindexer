//! Atomic pipeline observability counters and point-in-time snapshots.

use std::sync::atomic::{AtomicU64, Ordering};

/// Atomic counters tracking `bt-crawler` discovery, triage, fetch, and persistence stages.
#[derive(Debug, Default)]
pub struct CrawlerMetrics {
    /// Total bootstrap resolution runs initiated.
    pub bootstrap_runs: AtomicU64,
    /// Total bootstrap resolution runs that returned an error.
    pub bootstrap_errors: AtomicU64,
    /// Total discovered node addresses dropped due to bounded queue saturation.
    pub discovered_nodes_dropped: AtomicU64,
    /// Total sampled info-hashes received from BEP 51 responses.
    pub samples_received: AtomicU64,
    /// Total passive `announce_peer` info-hashes received from DHT nodes.
    pub passive_announces_received: AtomicU64,
    /// Total hashes claimed for fetching (`TriageDecision::Fetch`).
    pub triaged_new: AtomicU64,
    /// Total hashes skipped as already known (`TriageDecision::SkipKnown`).
    pub triaged_known: AtomicU64,
    /// Total hashes skipped due to in-flight, banned, or cooldown state.
    pub triaged_skipped: AtomicU64,
    /// Total `triage_batch` store errors.
    pub triage_errors: AtomicU64,
    /// Total single-hop `get_peers` responses yielding at least one peer address.
    pub get_peers_ok: AtomicU64,
    /// Total single-hop `get_peers` responses yielding zero peers.
    pub get_peers_empty: AtomicU64,
    /// Total extra fan-out `get_peers` RPC queries dispatched when initial peers are insufficient.
    pub get_peers_fanout_queries: AtomicU64,
    /// Total dialable peer addresses discovered by `get_peers` fan-out queries.
    pub get_peers_fanout_peers_found: AtomicU64,
    /// Total metadata fetches succeeding with verified metainfo.
    pub metadata_fetched: AtomicU64,
    /// Total metadata fetches failing due to invalid metainfo, no usable peers, or peer errors.
    pub metadata_failed: AtomicU64,
    /// Total metadata fetches skipped due to per-IP rate limiting.
    pub metadata_rate_limited: AtomicU64,
    /// Total fetched torrents rejected by policy filter due to `private = 1`.
    pub filter_rejected_private: AtomicU64,
    /// Total fetched torrents rejected by policy filter due to short trimmed name.
    pub filter_rejected_name_short: AtomicU64,
    /// Total fetched torrents rejected by policy filter due to small total size.
    pub filter_rejected_size_small: AtomicU64,
    /// Total fetched torrents failing `NewTorrentRecord` domain validation.
    pub invalid_record_errors: AtomicU64,
    /// Total newly persisted torrents committed to permanent storage.
    pub torrents_persisted: AtomicU64,
    /// Total `persist_batch` store errors.
    pub persist_errors: AtomicU64,
    /// Total `record_fetch_failed_batch` store errors.
    pub failed_batch_errors: AtomicU64,
    /// Total `record_banned_batch` store errors.
    pub banned_batch_errors: AtomicU64,
    /// Total dirty swarm-stats entries flushed to derived storage.
    pub stats_flushed: AtomicU64,
    /// Total `flush_stats` store errors.
    pub stats_flush_errors: AtomicU64,
    /// Total `wal_checkpoint_passive` store errors.
    pub wal_checkpoint_errors: AtomicU64,
}

impl CrawlerMetrics {
    /// Returns a relaxed point-in-time snapshot of all crawler counters.
    #[must_use]
    pub fn snapshot(&self) -> CrawlerMetricsSnapshot {
        CrawlerMetricsSnapshot {
            bootstrap_runs: self.bootstrap_runs.load(Ordering::Relaxed),
            bootstrap_errors: self.bootstrap_errors.load(Ordering::Relaxed),
            discovered_nodes_dropped: self.discovered_nodes_dropped.load(Ordering::Relaxed),
            samples_received: self.samples_received.load(Ordering::Relaxed),
            passive_announces_received: self.passive_announces_received.load(Ordering::Relaxed),
            triaged_new: self.triaged_new.load(Ordering::Relaxed),
            triaged_known: self.triaged_known.load(Ordering::Relaxed),
            triaged_skipped: self.triaged_skipped.load(Ordering::Relaxed),
            triage_errors: self.triage_errors.load(Ordering::Relaxed),
            get_peers_ok: self.get_peers_ok.load(Ordering::Relaxed),
            get_peers_empty: self.get_peers_empty.load(Ordering::Relaxed),
            get_peers_fanout_queries: self.get_peers_fanout_queries.load(Ordering::Relaxed),
            get_peers_fanout_peers_found: self.get_peers_fanout_peers_found.load(Ordering::Relaxed),
            metadata_fetched: self.metadata_fetched.load(Ordering::Relaxed),
            metadata_failed: self.metadata_failed.load(Ordering::Relaxed),
            metadata_rate_limited: self.metadata_rate_limited.load(Ordering::Relaxed),
            filter_rejected_private: self.filter_rejected_private.load(Ordering::Relaxed),
            filter_rejected_name_short: self.filter_rejected_name_short.load(Ordering::Relaxed),
            filter_rejected_size_small: self.filter_rejected_size_small.load(Ordering::Relaxed),
            invalid_record_errors: self.invalid_record_errors.load(Ordering::Relaxed),
            torrents_persisted: self.torrents_persisted.load(Ordering::Relaxed),
            persist_errors: self.persist_errors.load(Ordering::Relaxed),
            failed_batch_errors: self.failed_batch_errors.load(Ordering::Relaxed),
            banned_batch_errors: self.banned_batch_errors.load(Ordering::Relaxed),
            stats_flushed: self.stats_flushed.load(Ordering::Relaxed),
            stats_flush_errors: self.stats_flush_errors.load(Ordering::Relaxed),
            wal_checkpoint_errors: self.wal_checkpoint_errors.load(Ordering::Relaxed),
        }
    }

    /// Increments `bootstrap_runs` by 1.
    pub fn inc_bootstrap_runs(&self) {
        self.bootstrap_runs.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `bootstrap_errors` by 1.
    pub fn inc_bootstrap_errors(&self) {
        self.bootstrap_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `discovered_nodes_dropped` by 1.
    pub fn inc_discovered_nodes_dropped(&self) {
        self.discovered_nodes_dropped
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Adds `count` to `samples_received`.
    pub fn add_samples_received(&self, count: u64) {
        self.samples_received.fetch_add(count, Ordering::Relaxed);
    }

    /// Increments `passive_announces_received` by 1.
    pub fn inc_passive_announces_received(&self) {
        self.passive_announces_received
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Adds `count` to `triaged_new`.
    pub fn add_triaged_new(&self, count: u64) {
        self.triaged_new.fetch_add(count, Ordering::Relaxed);
    }

    /// Adds `count` to `triaged_known`.
    pub fn add_triaged_known(&self, count: u64) {
        self.triaged_known.fetch_add(count, Ordering::Relaxed);
    }

    /// Adds `count` to `triaged_skipped`.
    pub fn add_triaged_skipped(&self, count: u64) {
        self.triaged_skipped.fetch_add(count, Ordering::Relaxed);
    }

    /// Increments `triage_errors` by 1.
    pub fn inc_triage_errors(&self) {
        self.triage_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `get_peers_ok` by 1.
    pub fn inc_get_peers_ok(&self) {
        self.get_peers_ok.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `get_peers_empty` by 1.
    pub fn inc_get_peers_empty(&self) {
        self.get_peers_empty.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `get_peers_fanout_queries` by 1.
    pub fn inc_get_peers_fanout_queries(&self) {
        self.get_peers_fanout_queries
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Adds `count` to `get_peers_fanout_peers_found`.
    pub fn add_get_peers_fanout_peers_found(&self, count: u64) {
        self.get_peers_fanout_peers_found
            .fetch_add(count, Ordering::Relaxed);
    }

    /// Increments `metadata_fetched` by 1.
    pub fn inc_metadata_fetched(&self) {
        self.metadata_fetched.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `metadata_failed` by 1.
    pub fn inc_metadata_failed(&self) {
        self.metadata_failed.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `metadata_rate_limited` by 1.
    pub fn inc_metadata_rate_limited(&self) {
        self.metadata_rate_limited.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `filter_rejected_private` by 1.
    pub fn inc_filter_rejected_private(&self) {
        self.filter_rejected_private.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `filter_rejected_name_short` by 1.
    pub fn inc_filter_rejected_name_short(&self) {
        self.filter_rejected_name_short
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `filter_rejected_size_small` by 1.
    pub fn inc_filter_rejected_size_small(&self) {
        self.filter_rejected_size_small
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `invalid_record_errors` by 1.
    pub fn inc_invalid_record_errors(&self) {
        self.invalid_record_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// Adds `count` to `torrents_persisted`.
    pub fn add_torrents_persisted(&self, count: u64) {
        self.torrents_persisted.fetch_add(count, Ordering::Relaxed);
    }

    /// Increments `persist_errors` by 1.
    pub fn inc_persist_errors(&self) {
        self.persist_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `failed_batch_errors` by 1.
    pub fn inc_failed_batch_errors(&self) {
        self.failed_batch_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `banned_batch_errors` by 1.
    pub fn inc_banned_batch_errors(&self) {
        self.banned_batch_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// Adds `count` to `stats_flushed`.
    pub fn add_stats_flushed(&self, count: u64) {
        self.stats_flushed.fetch_add(count, Ordering::Relaxed);
    }

    /// Increments `stats_flush_errors` by 1.
    pub fn inc_stats_flush_errors(&self) {
        self.stats_flush_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments `wal_checkpoint_errors` by 1.
    pub fn inc_wal_checkpoint_errors(&self) {
        self.wal_checkpoint_errors.fetch_add(1, Ordering::Relaxed);
    }
}

/// Point-in-time snapshot of [`CrawlerMetrics`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CrawlerMetricsSnapshot {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_reflects_all_25_counters_accurately() {
        let m = CrawlerMetrics::default();
        assert_eq!(m.snapshot(), CrawlerMetricsSnapshot::default());

        m.inc_bootstrap_runs();
        m.inc_bootstrap_errors();
        m.inc_bootstrap_errors();
        m.inc_discovered_nodes_dropped();
        m.add_samples_received(4);
        m.inc_passive_announces_received();
        m.add_triaged_new(6);
        m.add_triaged_known(7);
        m.add_triaged_skipped(8);
        m.inc_triage_errors();
        m.inc_get_peers_ok();
        m.inc_get_peers_empty();
        m.inc_get_peers_fanout_queries();
        m.add_get_peers_fanout_peers_found(27);
        m.inc_metadata_fetched();
        m.inc_metadata_failed();
        m.inc_metadata_rate_limited();
        m.inc_filter_rejected_private();
        m.inc_filter_rejected_name_short();
        m.inc_filter_rejected_size_small();
        m.inc_invalid_record_errors();
        m.add_torrents_persisted(19);
        m.inc_persist_errors();
        m.inc_failed_batch_errors();
        m.inc_banned_batch_errors();
        m.add_stats_flushed(23);
        m.inc_stats_flush_errors();
        m.inc_wal_checkpoint_errors();

        // Distinguish counters with unique values via direct atomic adds as well.
        m.discovered_nodes_dropped.fetch_add(2, Ordering::Relaxed); // 1 + 2 = 3
        m.passive_announces_received.fetch_add(4, Ordering::Relaxed); // 1 + 4 = 5
        m.triage_errors.fetch_add(8, Ordering::Relaxed); // 1 + 8 = 9
        m.get_peers_ok.fetch_add(9, Ordering::Relaxed); // 1 + 9 = 10
        m.get_peers_empty.fetch_add(10, Ordering::Relaxed); // 1 + 10 = 11
        m.metadata_fetched.fetch_add(11, Ordering::Relaxed); // 1 + 11 = 12
        m.metadata_failed.fetch_add(12, Ordering::Relaxed); // 1 + 12 = 13
        m.metadata_rate_limited.fetch_add(13, Ordering::Relaxed); // 1 + 13 = 14
        m.filter_rejected_private.fetch_add(14, Ordering::Relaxed); // 1 + 14 = 15
        m.filter_rejected_name_short
            .fetch_add(15, Ordering::Relaxed); // 1 + 15 = 16
        m.filter_rejected_size_small
            .fetch_add(16, Ordering::Relaxed); // 1 + 16 = 17
        m.invalid_record_errors.fetch_add(17, Ordering::Relaxed); // 1 + 17 = 18
        m.persist_errors.fetch_add(19, Ordering::Relaxed); // 1 + 19 = 20
        m.failed_batch_errors.fetch_add(20, Ordering::Relaxed); // 1 + 20 = 21
        m.banned_batch_errors.fetch_add(21, Ordering::Relaxed); // 1 + 21 = 22
        m.stats_flush_errors.fetch_add(23, Ordering::Relaxed); // 1 + 23 = 24
        m.wal_checkpoint_errors.fetch_add(24, Ordering::Relaxed); // 1 + 24 = 25
        m.get_peers_fanout_queries.fetch_add(25, Ordering::Relaxed); // 1 + 25 = 26

        assert_eq!(
            m.snapshot(),
            CrawlerMetricsSnapshot {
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
            }
        );
    }
}
