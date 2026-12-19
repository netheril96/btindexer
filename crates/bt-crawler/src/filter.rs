//! Pure content policy filter evaluated before persisting fetched torrents.

use bt_config::{AdmissionDecision, AdmissionRejection, FilterConfigResolved};
use bt_protocol::metainfo::ParsedTorrent;

/// Reason a parsed torrent was rejected by [`evaluate_filter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterRejectReason {
    /// Torrent sets BEP 27 `private = 1` while `allow_private` is `false`.
    Private,
    /// Trimmed display name has fewer Unicode scalar values than `min_name_length`.
    NameTooShort,
    /// Total byte size is strictly below `min_total_size_bytes`.
    TotalSizeTooSmall,
}

/// Deterministic content policy decision for a fetched torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterOutcome {
    /// Torrent passed all configured policy checks and may be persisted.
    Accept,
    /// Torrent violated a policy rule and should be recorded as banned.
    Reject(FilterRejectReason),
}

/// Evaluates content policy rules against `torrent` in deterministic precedence order:
/// 1. Private flag (`!cfg.allow_private && torrent.private`)
/// 2. Trimmed Unicode character length (`torrent.name.trim().chars().count() < cfg.min_name_length`)
/// 3. Total size (`torrent.total_size < cfg.min_total_size_bytes`)
#[must_use]
pub fn evaluate_filter(torrent: &ParsedTorrent, cfg: &FilterConfigResolved) -> FilterOutcome {
    match cfg.evaluate_admission(torrent.private, &torrent.name, torrent.total_size) {
        AdmissionDecision::Admit => FilterOutcome::Accept,
        AdmissionDecision::Reject(AdmissionRejection::Private) => {
            FilterOutcome::Reject(FilterRejectReason::Private)
        }
        AdmissionDecision::Reject(AdmissionRejection::NameTooShort) => {
            FilterOutcome::Reject(FilterRejectReason::NameTooShort)
        }
        AdmissionDecision::Reject(AdmissionRejection::TotalSizeTooSmall) => {
            FilterOutcome::Reject(FilterRejectReason::TotalSizeTooSmall)
        }
    }
}

#[cfg(test)]
mod tests {
    use bt_protocol::infohash::{InfoHash, InfoHashV1};
    use bt_protocol::metainfo::TorrentFilesLayout;

    use super::*;

    fn sample_cfg() -> FilterConfigResolved {
        FilterConfigResolved {
            max_files_per_torrent: 50,
            min_name_length: 2,
            min_total_size_bytes: 1024,
            reject_invalid_utf8: false,
            enable_bep47_padding_filter: true,
            allow_private: false,
        }
    }

    fn sample_torrent(name: &str, total_size: u64, private: bool) -> ParsedTorrent {
        ParsedTorrent {
            info_hash: InfoHash::V1(InfoHashV1::new([0x11; 20])),
            name: name.to_owned(),
            total_size,
            layout: TorrentFilesLayout::SingleFile,
            private,
            source: None,
        }
    }

    #[test]
    fn name_length_exact_boundary_and_unicode_trimming() {
        let cfg = sample_cfg();

        // min_name_length - 1 -> reject
        assert_eq!(
            evaluate_filter(&sample_torrent("a", 1024, false), &cfg),
            FilterOutcome::Reject(FilterRejectReason::NameTooShort)
        );

        // min_name_length -> accept
        assert_eq!(
            evaluate_filter(&sample_torrent("ab", 1024, false), &cfg),
            FilterOutcome::Accept
        );

        // Multibyte UTF-8 CJK: "电影" is 6 bytes, 2 Unicode scalar chars
        assert_eq!(
            evaluate_filter(&sample_torrent("电影", 1024, false), &cfg),
            FilterOutcome::Accept
        );
        let mut cfg_three = cfg.clone();
        cfg_three.min_name_length = 3;
        assert_eq!(
            evaluate_filter(&sample_torrent("电影", 1024, false), &cfg_three),
            FilterOutcome::Reject(FilterRejectReason::NameTooShort)
        );

        // Whitespace trimming: "   a   " trims to 1 char (< 2)
        assert_eq!(
            evaluate_filter(&sample_torrent("   a   ", 1024, false), &cfg),
            FilterOutcome::Reject(FilterRejectReason::NameTooShort)
        );
        let mut cfg_one = cfg;
        cfg_one.min_name_length = 1;
        assert_eq!(
            evaluate_filter(&sample_torrent("   a   ", 1024, false), &cfg_one),
            FilterOutcome::Accept
        );
        assert_eq!(
            evaluate_filter(&sample_torrent("   ", 1024, false), &cfg_one),
            FilterOutcome::Reject(FilterRejectReason::NameTooShort)
        );
    }

    #[test]
    fn total_size_exact_boundary() {
        let cfg = sample_cfg();

        assert_eq!(
            evaluate_filter(&sample_torrent("ok", 1023, false), &cfg),
            FilterOutcome::Reject(FilterRejectReason::TotalSizeTooSmall)
        );
        assert_eq!(
            evaluate_filter(&sample_torrent("ok", 1024, false), &cfg),
            FilterOutcome::Accept
        );
    }

    #[test]
    fn zero_thresholds_disable_name_and_size_checks() {
        let mut cfg = sample_cfg();
        cfg.min_name_length = 0;
        cfg.min_total_size_bytes = 0;

        assert_eq!(
            evaluate_filter(&sample_torrent("   ", 0, false), &cfg),
            FilterOutcome::Accept
        );
    }

    #[test]
    fn private_flag_honors_allow_private() {
        let mut cfg = sample_cfg();
        assert_eq!(
            evaluate_filter(&sample_torrent("ok", 1024, true), &cfg),
            FilterOutcome::Reject(FilterRejectReason::Private)
        );

        cfg.allow_private = true;
        assert_eq!(
            evaluate_filter(&sample_torrent("ok", 1024, true), &cfg),
            FilterOutcome::Accept
        );
    }

    #[test]
    fn rejection_precedence_is_deterministic() {
        let cfg = sample_cfg();

        // Private beats NameTooShort and TotalSizeTooSmall
        assert_eq!(
            evaluate_filter(&sample_torrent("", 0, true), &cfg),
            FilterOutcome::Reject(FilterRejectReason::Private)
        );

        // NameTooShort beats TotalSizeTooSmall
        assert_eq!(
            evaluate_filter(&sample_torrent("a", 0, false), &cfg),
            FilterOutcome::Reject(FilterRejectReason::NameTooShort)
        );

        // Only TotalSizeTooSmall fails
        assert_eq!(
            evaluate_filter(&sample_torrent("ab", 1023, false), &cfg),
            FilterOutcome::Reject(FilterRejectReason::TotalSizeTooSmall)
        );
    }
}
