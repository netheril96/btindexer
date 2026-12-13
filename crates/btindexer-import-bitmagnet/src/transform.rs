//! Pure, zero-I/O transformation from bitmagnet PostgreSQL rows to `bt-store` records.
//!
//! Handles all 12 verified bitmagnet database anomalies and reuses `bt-protocol`'s canonical
//! `sanitize_torrent_name`, `sanitize_file_path`, and `is_bep47_padding_path` helpers.

use std::num::NonZeroU64;

use bt_config::FilterConfigResolved;
use bt_protocol::infohash::{InfoHash, InfoHashV1};
use bt_protocol::metainfo::{
    TorrentFile, is_bep47_padding_path, sanitize_file_path, sanitize_torrent_name,
};
use bt_store::{NewTorrentRecord, StoredFilesLayout};
use serde::{Deserialize, Serialize};

/// Cutoff (`2000-01-01T00:00:00Z`) at or below which `torrents_torrent_sources.published_at`
/// sentinel timestamps (such as `'0001-01-01'` or Unix epoch `0`) are ignored.
pub const MIN_VALID_PUBLISHED_AT: i64 = 946_684_800;

/// Bitmagnet `torrents.files_status` PostgreSQL enum values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BitmagnetFilesStatus {
    /// Torrent info dictionary was not fetched (`'no_info'`).
    NoInfo,
    /// Single-file torrent (`'single'`).
    Single,
    /// Multi-file torrent within bitmagnet's inline file threshold (`'multi'`).
    Multi,
    /// Multi-file torrent exceeding bitmagnet's inline file threshold (`'over_threshold'`).
    OverThreshold,
}

impl BitmagnetFilesStatus {
    /// Parses a PostgreSQL `files_status::text` enum label.
    #[must_use]
    pub fn parse_pg_label(label: &str) -> Option<Self> {
        match label {
            "no_info" => Some(Self::NoInfo),
            "single" => Some(Self::Single),
            "multi" => Some(Self::Multi),
            "over_threshold" => Some(Self::OverThreshold),
            _ => None,
        }
    }
}

/// Raw row from bitmagnet's `torrents` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBitmagnetTorrent {
    /// Raw `bytea` info-hash (expected 20 bytes for SHA-1 v1).
    pub info_hash: Vec<u8>,
    /// Torrent display name.
    pub name: String,
    /// Stored byte size (`>= 0`; may be `0` due to bitmagnet `ON CONFLICT` bug).
    pub size: i64,
    /// Whether the torrent has BEP 27 `private = 1`.
    pub private: bool,
    /// Decoded `files_status::text` enum value.
    pub files_status: BitmagnetFilesStatus,
    /// Optional `files_count` column (often `NULL` for `'single'`/`'multi'` or legacy rows).
    pub files_count: Option<i32>,
    /// `FLOOR(EXTRACT(EPOCH FROM created_at))::bigint`.
    pub created_at_unix: i64,
}

/// Raw row from bitmagnet's `torrent_files` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBitmagnetFile {
    /// Raw path string stored by bitmagnet.
    pub path: String,
    /// File length in bytes.
    pub size: i64,
}

/// Raw row from bitmagnet's `torrents_torrent_sources` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBitmagnetSource {
    /// Optional seeder count.
    pub seeders: Option<i32>,
    /// Optional leecher count.
    pub leechers: Option<i32>,
    /// Optional `FLOOR(EXTRACT(EPOCH FROM published_at))::bigint`.
    pub published_at_unix: Option<i64>,
    /// `FLOOR(EXTRACT(EPOCH FROM created_at))::bigint`.
    pub created_at_unix: i64,
}

/// Hydrated bitmagnet torrent row paired with its associated file and source rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBitmagnetBundle {
    /// Parent row from `torrents`.
    pub torrent: RawBitmagnetTorrent,
    /// Child rows from `torrent_files` (empty for `no_info`/`single`).
    pub files: Vec<RawBitmagnetFile>,
    /// Child rows from `torrents_torrent_sources` (empty when `--skip-sources` is set).
    pub sources: Vec<RawBitmagnetSource>,
}

/// Policy and sanitization options governing [`transform_row`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct TransformOptions {
    /// Include `'no_info'` rows as [`StoredFilesLayout::Unknown`] instead of skipping.
    pub include_no_info: bool,
    /// Bypass admission policy filters (`allow_private`, `min_name_length`, `min_total_size_bytes`).
    pub no_filter: bool,
    /// Maximum top largest files retained per multi-file torrent.
    pub max_files: usize,
    /// Minimum trimmed Unicode character count for torrent `name`.
    pub min_name_length: usize,
    /// Minimum total payload size in bytes.
    pub min_total_size_bytes: u64,
    /// Allow BEP 27 `private` torrents.
    pub allow_private: bool,
    /// Preserve BEP 47 / `BitComet` padding files when `true`.
    pub disable_bep47_padding_filter: bool,
}

impl Default for TransformOptions {
    fn default() -> Self {
        Self {
            include_no_info: false,
            no_filter: false,
            max_files: 50,
            min_name_length: 1,
            min_total_size_bytes: 0,
            allow_private: false,
            disable_bep47_padding_filter: false,
        }
    }
}

impl TransformOptions {
    /// Builds [`TransformOptions`] from resolved `bt-config` filter settings and CLI overrides.
    #[must_use]
    pub const fn from_filter_config(
        filter: &FilterConfigResolved,
        include_no_info: bool,
        no_filter: bool,
    ) -> Self {
        Self {
            include_no_info,
            no_filter,
            max_files: filter.max_files_per_torrent,
            min_name_length: filter.min_name_length,
            min_total_size_bytes: filter.min_total_size_bytes,
            allow_private: filter.allow_private,
            disable_bep47_padding_filter: !filter.enable_bep47_padding_filter,
        }
    }
}

/// Deterministic reason a source row was skipped during transformation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SkipReason {
    /// `info_hash` was not exactly 20 bytes.
    InvalidHashLen,
    /// `files_status = 'no_info'` and `--include-no-info` was not enabled.
    NoInfo,
    /// Torrent or file `size` was negative.
    InvalidSize,
    /// `files_count` was negative.
    InvalidFilesCount,
    /// Torrent `name` or file `path` failed sanitization (`..`, separators in name, or empty).
    UnsafePath,
    /// Arithmetic overflow or SQLite `i64` range violation.
    IntegerRange,
    /// Multi-file torrent had zero surviving files after BEP 47 padding filtering.
    EmptyFilesAfterFilter,
    /// Rejected by admission policy: `private == true` while `allow_private == false`.
    Private,
    /// Rejected by admission policy: trimmed Unicode character count `< min_name_length`.
    NameTooShort,
    /// Rejected by admission policy: `total_size < min_total_size_bytes`.
    BelowMinTotalSize,
}

/// Result of transforming a single bitmagnet torrent bundle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransformOutcome {
    /// Row passed validation and policy filters and is ready for `TorrentStore`.
    Accept(NewTorrentRecord),
    /// Row was skipped cleanly for the given reason.
    Skip(SkipReason),
}

/// Transforms a hydrated [`RawBitmagnetBundle`] into a [`TransformOutcome`].
#[must_use]
pub fn transform_bundle(bundle: &RawBitmagnetBundle, opts: &TransformOptions) -> TransformOutcome {
    transform_row(&bundle.torrent, &bundle.files, &bundle.sources, opts)
}

struct CollectedFiles {
    top_files: Vec<TorrentFile>,
    surviving_count: u64,
    padding_stripped: u64,
    non_padding_sum: i64,
}

fn collect_multi_files(
    files: &[RawBitmagnetFile],
    opts: &TransformOptions,
) -> Result<CollectedFiles, SkipReason> {
    let mut surviving = Vec::with_capacity(files.len());
    let mut padding_stripped: u64 = 0;
    let mut non_padding_sum: i64 = 0;

    for file in files {
        if file.size < 0 {
            return Err(SkipReason::InvalidSize);
        }
        let Ok(clean_path) = sanitize_file_path([file.path.as_bytes()], false) else {
            return Err(SkipReason::UnsafePath);
        };
        if !opts.disable_bep47_padding_filter && is_bep47_padding_path(&clean_path) {
            padding_stripped = padding_stripped.saturating_add(1);
            continue;
        }
        non_padding_sum = non_padding_sum
            .checked_add(file.size)
            .ok_or(SkipReason::IntegerRange)?;
        let file_size = u64::try_from(file.size).unwrap_or(0);
        surviving.push(TorrentFile {
            path: clean_path,
            size: file_size,
        });
    }

    // Capture surviving count BEFORE truncating to opts.max_files so max_files == 0 works.
    let surviving_count = u64::try_from(surviving.len()).unwrap_or(u64::MAX);
    surviving.sort_unstable_by(|a, b| b.size.cmp(&a.size).then_with(|| a.path.cmp(&b.path)));
    surviving.truncate(opts.max_files);

    Ok(CollectedFiles {
        top_files: surviving,
        surviving_count,
        padding_stripped,
        non_padding_sum,
    })
}

fn resolve_total_size(raw: &RawBitmagnetTorrent, non_padding_sum: i64) -> u64 {
    if raw.size == 0
        && non_padding_sum > 0
        && matches!(
            raw.files_status,
            BitmagnetFilesStatus::Multi | BitmagnetFilesStatus::OverThreshold
        )
    {
        u64::try_from(non_padding_sum).unwrap_or(0)
    } else {
        u64::try_from(raw.size).unwrap_or(0)
    }
}

fn resolve_layout(
    raw: &RawBitmagnetTorrent,
    collected: CollectedFiles,
) -> Result<StoredFilesLayout, SkipReason> {
    match raw.files_status {
        BitmagnetFilesStatus::NoInfo => Ok(StoredFilesLayout::Unknown),
        BitmagnetFilesStatus::Single => Ok(StoredFilesLayout::SingleFile),
        BitmagnetFilesStatus::Multi => {
            let total_files = NonZeroU64::new(collected.surviving_count)
                .ok_or(SkipReason::EmptyFilesAfterFilter)?;
            Ok(StoredFilesLayout::MultiFile {
                total_files,
                top_files: collected.top_files,
            })
        }
        BitmagnetFilesStatus::OverThreshold => {
            let db_files_count = raw
                .files_count
                .and_then(|c| u64::try_from(c).ok())
                .unwrap_or(0);
            let est_db = db_files_count.saturating_sub(collected.padding_stripped);
            let total = est_db.max(collected.surviving_count);
            Ok(match NonZeroU64::new(total) {
                None => StoredFilesLayout::Unknown,
                Some(total_files) => StoredFilesLayout::MultiFile {
                    total_files,
                    top_files: collected.top_files,
                },
            })
        }
    }
}

fn check_admission_policy(
    private: bool,
    name: &str,
    total_size: u64,
    opts: &TransformOptions,
) -> Result<(), SkipReason> {
    if opts.no_filter {
        return Ok(());
    }
    if !opts.allow_private && private {
        return Err(SkipReason::Private);
    }
    if name.trim().chars().count() < opts.min_name_length {
        return Err(SkipReason::NameTooShort);
    }
    if total_size < opts.min_total_size_bytes {
        return Err(SkipReason::BelowMinTotalSize);
    }
    Ok(())
}

fn aggregate_sources(created_at_unix: i64, sources: &[RawBitmagnetSource]) -> (u64, u32) {
    let mut min_ts = created_at_unix;
    let mut max_peers: u32 = 0;
    for src in sources {
        min_ts = min_ts.min(src.created_at_unix);
        if let Some(published_at) = src.published_at_unix
            && published_at > MIN_VALID_PUBLISHED_AT
        {
            min_ts = min_ts.min(published_at);
        }
        let seeders = src
            .seeders
            .and_then(|s| u32::try_from(s.max(0)).ok())
            .unwrap_or(0);
        let leechers = src
            .leechers
            .and_then(|l| u32::try_from(l.max(0)).ok())
            .unwrap_or(0);
        max_peers = max_peers.max(seeders.saturating_add(leechers));
    }
    let discovered_at = u64::try_from(min_ts.max(0)).unwrap_or(0);
    (discovered_at, max_peers)
}

/// Pure 10-step transformation of a bitmagnet `torrents` row + files + sources into a
/// validated [`NewTorrentRecord`] or deterministic [`SkipReason`].
#[must_use]
pub fn transform_row(
    raw: &RawBitmagnetTorrent,
    files: &[RawBitmagnetFile],
    sources: &[RawBitmagnetSource],
    opts: &TransformOptions,
) -> TransformOutcome {
    // 1. Validate 20-byte v1 info_hash.
    let Ok(v1_hash) = InfoHashV1::try_from(raw.info_hash.as_slice()) else {
        return TransformOutcome::Skip(SkipReason::InvalidHashLen);
    };
    let info_hash = InfoHash::V1(v1_hash);

    // 2. Skip 'no_info' unless --include-no-info.
    if raw.files_status == BitmagnetFilesStatus::NoInfo && !opts.include_no_info {
        return TransformOutcome::Skip(SkipReason::NoInfo);
    }

    // 3. Validate non-negative torrent size and files_count.
    if raw.size < 0 {
        return TransformOutcome::Skip(SkipReason::InvalidSize);
    }
    if matches!(raw.files_count, Some(n) if n < 0) {
        return TransformOutcome::Skip(SkipReason::InvalidFilesCount);
    }

    // 4. Sanitize torrent root name via bt-protocol's single source of truth.
    let Ok(name) = sanitize_torrent_name(raw.name.as_bytes(), false) else {
        return TransformOutcome::Skip(SkipReason::UnsafePath);
    };

    // 5. Process child files for Multi / OverThreshold.
    let collected = if matches!(
        raw.files_status,
        BitmagnetFilesStatus::Multi | BitmagnetFilesStatus::OverThreshold
    ) {
        match collect_multi_files(files, opts) {
            Ok(c) => c,
            Err(reason) => return TransformOutcome::Skip(reason),
        }
    } else {
        CollectedFiles {
            top_files: Vec::new(),
            surviving_count: 0,
            padding_stripped: 0,
            non_padding_sum: 0,
        }
    };

    // 6. Resolve total_size (fixing bitmagnet's stale-zero ON CONFLICT bug without assuming equality).
    let total_size = resolve_total_size(raw, collected.non_padding_sum);

    // 7. Resolve StoredFilesLayout.
    let layout = match resolve_layout(raw, collected) {
        Ok(l) => l,
        Err(reason) => return TransformOutcome::Skip(reason),
    };

    // 8. Apply torrent-level admission policy filters unless --no-filter is set.
    if let Err(reason) = check_admission_policy(raw.private, &name, total_size, opts) {
        return TransformOutcome::Skip(reason);
    }

    // 9. Aggregate discovery timestamp and peer count across sources.
    let (discovered_at, max_peers) = aggregate_sources(raw.created_at_unix, sources);

    // 10. Construct NewTorrentRecord (always source: None — never conflate bitmagnet source with BEP 27).
    match NewTorrentRecord::new(
        info_hash,
        name,
        total_size,
        layout,
        raw.private,
        None,
        discovered_at,
        max_peers,
    ) {
        Ok(record) => TransformOutcome::Accept(record),
        Err(_) => TransformOutcome::Skip(SkipReason::IntegerRange),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_torrent(status: BitmagnetFilesStatus) -> RawBitmagnetTorrent {
        RawBitmagnetTorrent {
            info_hash: vec![0xab; 20],
            name: "Ubuntu 24.04 LTS".to_owned(),
            size: 1_024,
            private: false,
            files_status: status,
            files_count: None,
            created_at_unix: 1_700_000_000,
        }
    }

    #[test]
    fn parse_pg_label_recognizes_known_variants_and_rejects_unknown() {
        assert_eq!(
            BitmagnetFilesStatus::parse_pg_label("no_info"),
            Some(BitmagnetFilesStatus::NoInfo)
        );
        assert_eq!(
            BitmagnetFilesStatus::parse_pg_label("single"),
            Some(BitmagnetFilesStatus::Single)
        );
        assert_eq!(
            BitmagnetFilesStatus::parse_pg_label("multi"),
            Some(BitmagnetFilesStatus::Multi)
        );
        assert_eq!(
            BitmagnetFilesStatus::parse_pg_label("over_threshold"),
            Some(BitmagnetFilesStatus::OverThreshold)
        );
        assert_eq!(BitmagnetFilesStatus::parse_pg_label("unknown"), None);
    }

    #[test]
    fn invalid_info_hash_lengths_are_skipped() {
        for len in [0, 19, 21, 32] {
            let mut row = base_torrent(BitmagnetFilesStatus::Single);
            row.info_hash = vec![0x11; len];
            assert_eq!(
                transform_row(&row, &[], &[], &TransformOptions::default()),
                TransformOutcome::Skip(SkipReason::InvalidHashLen)
            );
        }
    }

    #[test]
    fn no_info_skipped_by_default_and_accepted_when_included() {
        let row = base_torrent(BitmagnetFilesStatus::NoInfo);
        assert_eq!(
            transform_row(&row, &[], &[], &TransformOptions::default()),
            TransformOutcome::Skip(SkipReason::NoInfo)
        );

        let opts = TransformOptions {
            include_no_info: true,
            ..TransformOptions::default()
        };
        let TransformOutcome::Accept(rec) = transform_row(&row, &[], &[], &opts) else {
            panic!("expected accept");
        };
        assert!(rec.flags().is_files_unknown());
        assert_eq!(rec.file_count(), 0);
        assert_eq!(rec.files_to_compress(), None);
    }

    #[test]
    fn single_file_with_null_files_count_produces_single_file_record() {
        let row = base_torrent(BitmagnetFilesStatus::Single);
        let TransformOutcome::Accept(rec) =
            transform_row(&row, &[], &[], &TransformOptions::default())
        else {
            panic!("expected accept");
        };
        assert!(rec.flags().is_single_file());
        assert!(!rec.flags().is_files_truncated());
        assert_eq!(rec.file_count(), 1);
        assert_eq!(rec.files_to_compress(), None);
        assert_eq!(rec.total_size(), 1_024);
    }

    #[test]
    fn multi_strips_bep47_padding_without_falsely_setting_truncated() {
        let mut row = base_torrent(BitmagnetFilesStatus::Multi);
        row.size = 300;
        row.files_count = Some(4); // bitmagnet counted padding files too

        let files = vec![
            RawBitmagnetFile {
                path: "a/small.txt".to_owned(),
                size: 100,
            },
            RawBitmagnetFile {
                path: ".pad/00001".to_owned(),
                size: 50,
            },
            RawBitmagnetFile {
                path: "sub/_____padding_file_0_test".to_owned(),
                size: 50,
            },
            RawBitmagnetFile {
                path: "b/large.bin".to_owned(),
                size: 200,
            },
        ];

        let TransformOutcome::Accept(rec) =
            transform_row(&row, &files, &[], &TransformOptions::default())
        else {
            panic!("expected accept");
        };
        assert!(!rec.flags().is_files_truncated());
        assert_eq!(rec.file_count(), 2);
        let stored = rec.files_to_compress().expect("top files retained");
        assert_eq!(
            stored,
            &[
                TorrentFile {
                    path: "b/large.bin".to_owned(),
                    size: 200,
                },
                TorrentFile {
                    path: "a/small.txt".to_owned(),
                    size: 100,
                },
            ]
        );

        // With padding filter disabled, all 4 files survive.
        let opts_keep_pad = TransformOptions {
            disable_bep47_padding_filter: true,
            ..TransformOptions::default()
        };
        let TransformOutcome::Accept(rec_pad) = transform_row(&row, &files, &[], &opts_keep_pad)
        else {
            panic!("expected accept");
        };
        assert_eq!(rec_pad.file_count(), 4);
        assert!(!rec_pad.flags().is_files_truncated());
    }

    #[test]
    fn multi_with_max_files_zero_accepts_with_empty_top_files() {
        let row = base_torrent(BitmagnetFilesStatus::Multi);
        let files = vec![
            RawBitmagnetFile {
                path: "one.bin".to_owned(),
                size: 512,
            },
            RawBitmagnetFile {
                path: "two.bin".to_owned(),
                size: 512,
            },
        ];
        let opts = TransformOptions {
            max_files: 0,
            ..TransformOptions::default()
        };
        let TransformOutcome::Accept(rec) = transform_row(&row, &files, &[], &opts) else {
            panic!("expected accept when max_files == 0");
        };
        assert_eq!(rec.file_count(), 2);
        assert!(rec.flags().is_files_truncated());
        assert_eq!(rec.files_to_compress(), None);
    }

    #[test]
    fn multi_with_only_padding_files_skips_as_empty_files_after_filter() {
        let row = base_torrent(BitmagnetFilesStatus::Multi);
        let files = vec![RawBitmagnetFile {
            path: ".pad/0".to_owned(),
            size: 1_024,
        }];
        assert_eq!(
            transform_row(&row, &files, &[], &TransformOptions::default()),
            TransformOutcome::Skip(SkipReason::EmptyFilesAfterFilter)
        );
    }

    #[test]
    fn over_threshold_legacy_empty_count_and_truncation_cases() {
        // 1) Legacy pre-PR #176: over_threshold + 0 files + NULL count -> Unknown.
        let mut legacy = base_torrent(BitmagnetFilesStatus::OverThreshold);
        legacy.files_count = None;
        let TransformOutcome::Accept(rec_unknown) =
            transform_row(&legacy, &[], &[], &TransformOptions::default())
        else {
            panic!("expected accept");
        };
        assert!(rec_unknown.flags().is_files_unknown());
        assert_eq!(rec_unknown.file_count(), 0);
        assert_eq!(rec_unknown.files_to_compress(), None);

        // 2) files_count = 500 + 0 files -> MultiFile { 500, [] }.
        let mut missing_rows = base_torrent(BitmagnetFilesStatus::OverThreshold);
        missing_rows.files_count = Some(500);
        let TransformOutcome::Accept(rec_500) =
            transform_row(&missing_rows, &[], &[], &TransformOptions::default())
        else {
            panic!("expected accept");
        };
        assert!(!rec_500.flags().is_files_unknown());
        assert!(rec_500.flags().is_files_truncated());
        assert_eq!(rec_500.file_count(), 500);
        assert_eq!(rec_500.files_to_compress(), None);

        // 3) 100 files capped to top-50 largest, tie-broken by path ASC.
        let mut capped = base_torrent(BitmagnetFilesStatus::OverThreshold);
        capped.files_count = Some(100);
        let files: Vec<RawBitmagnetFile> = (0..100)
            .map(|i| RawBitmagnetFile {
                path: format!("dir/file_{i:03}.dat"),
                size: i64::from(i) * 10,
            })
            .collect();
        let TransformOutcome::Accept(rec_capped) =
            transform_row(&capped, &files, &[], &TransformOptions::default())
        else {
            panic!("expected accept");
        };
        assert!(rec_capped.flags().is_files_truncated());
        assert_eq!(rec_capped.file_count(), 100);
        let top = rec_capped.files_to_compress().expect("50 top files");
        assert_eq!(top.len(), 50);
        assert_eq!(top[0].path, "dir/file_099.dat");
        assert_eq!(top[0].size, 990);
        assert_eq!(top[49].path, "dir/file_050.dat");
        assert_eq!(top[49].size, 500);
    }

    #[test]
    fn negative_sizes_and_negative_files_count_are_rejected_and_zero_byte_file_accepted() {
        let mut neg_count = base_torrent(BitmagnetFilesStatus::OverThreshold);
        neg_count.files_count = Some(-1);
        assert_eq!(
            transform_row(&neg_count, &[], &[], &TransformOptions::default()),
            TransformOutcome::Skip(SkipReason::InvalidFilesCount)
        );

        let mut neg_torrent_size = base_torrent(BitmagnetFilesStatus::Single);
        neg_torrent_size.size = -5;
        assert_eq!(
            transform_row(&neg_torrent_size, &[], &[], &TransformOptions::default()),
            TransformOutcome::Skip(SkipReason::InvalidSize)
        );

        let multi = base_torrent(BitmagnetFilesStatus::Multi);
        let neg_file = vec![RawBitmagnetFile {
            path: "good.txt".to_owned(),
            size: -1,
        }];
        assert_eq!(
            transform_row(&multi, &neg_file, &[], &TransformOptions::default()),
            TransformOutcome::Skip(SkipReason::InvalidSize)
        );

        let mut zero_torrent = base_torrent(BitmagnetFilesStatus::Multi);
        zero_torrent.size = 0;
        let zero_file = vec![RawBitmagnetFile {
            path: "empty.marker".to_owned(),
            size: 0,
        }];
        let TransformOutcome::Accept(rec) =
            transform_row(&zero_torrent, &zero_file, &[], &TransformOptions::default())
        else {
            panic!("0-byte file should be accepted");
        };
        assert_eq!(rec.total_size(), 0);
        assert_eq!(rec.file_count(), 1);
    }

    #[test]
    fn size_zero_falls_back_to_sum_and_hybrid_anomaly_keeps_raw_size_and_checks_overflow() {
        let mut stale_zero = base_torrent(BitmagnetFilesStatus::Multi);
        stale_zero.size = 0;
        let files = vec![
            RawBitmagnetFile {
                path: "a.bin".to_owned(),
                size: 400,
            },
            RawBitmagnetFile {
                path: ".pad/0".to_owned(),
                size: 999,
            },
            RawBitmagnetFile {
                path: "b.bin".to_owned(),
                size: 600,
            },
        ];
        let TransformOutcome::Accept(rec) =
            transform_row(&stale_zero, &files, &[], &TransformOptions::default())
        else {
            panic!("expected accept");
        };
        assert_eq!(rec.total_size(), 1_000);

        // Hybrid / extra-padding anomaly: SUM(files.size) > raw.size -> keep raw.size.
        let mut hybrid = base_torrent(BitmagnetFilesStatus::Multi);
        hybrid.size = 750;
        let TransformOutcome::Accept(rec_hybrid) =
            transform_row(&hybrid, &files, &[], &TransformOptions::default())
        else {
            panic!("expected accept");
        };
        assert_eq!(rec_hybrid.total_size(), 750);

        // non_padding_sum > i64::MAX -> Skip(IntegerRange).
        let overflow_files = vec![
            RawBitmagnetFile {
                path: "huge1.bin".to_owned(),
                size: i64::MAX,
            },
            RawBitmagnetFile {
                path: "huge2.bin".to_owned(),
                size: 1,
            },
        ];
        assert_eq!(
            transform_row(
                &stale_zero,
                &overflow_files,
                &[],
                &TransformOptions::default()
            ),
            TransformOutcome::Skip(SkipReason::IntegerRange)
        );
    }

    #[test]
    fn path_and_name_sanitization_matches_bt_protocol() {
        let multi = base_torrent(BitmagnetFilesStatus::Multi);
        for bad_path in ["../escape", "dir/../../etc/passwd", "a/.\0./b", "\\", ""] {
            let files = vec![RawBitmagnetFile {
                path: bad_path.to_owned(),
                size: 100,
            }];
            assert_eq!(
                transform_row(&multi, &files, &[], &TransformOptions::default()),
                TransformOutcome::Skip(SkipReason::UnsafePath),
                "expected UnsafePath for {bad_path:?}"
            );
        }

        for bad_name in ["", "   ", "bad/name", "bad\\name", ".", "..", ".\0."] {
            let mut row = base_torrent(BitmagnetFilesStatus::Single);
            row.name = bad_name.to_owned();
            assert_eq!(
                transform_row(&row, &[], &[], &TransformOptions::default()),
                TransformOutcome::Skip(SkipReason::UnsafePath),
                "expected UnsafePath for name {bad_name:?}"
            );
        }

        let mut tricky = base_torrent(BitmagnetFilesStatus::Single);
        tricky.name = "Wait... What?!".to_owned();
        let TransformOutcome::Accept(rec) =
            transform_row(&tricky, &[], &[], &TransformOptions::default())
        else {
            panic!("expected Wait... What?! to be accepted");
        };
        assert_eq!(rec.name(), "Wait... What?!");
    }

    #[test]
    fn admission_filters_unicode_length_and_no_filter_scope() {
        let mut row = base_torrent(BitmagnetFilesStatus::Multi);
        row.name = "  日本語  ".to_owned(); // 3 Unicode chars after trim (9 UTF-8 bytes)
        row.private = true;
        row.size = 500;
        let files = vec![RawBitmagnetFile {
            path: "a.bin".to_owned(),
            size: 500,
        }];

        // Private rejected by default.
        assert_eq!(
            transform_row(&row, &files, &[], &TransformOptions::default()),
            TransformOutcome::Skip(SkipReason::Private)
        );

        // Allow private, require min_name_length = 3 -> accepted!
        let opts_len3 = TransformOptions {
            allow_private: true,
            min_name_length: 3,
            min_total_size_bytes: 500,
            ..TransformOptions::default()
        };
        assert!(matches!(
            transform_row(&row, &files, &[], &opts_len3),
            TransformOutcome::Accept(_)
        ));

        // min_name_length = 4 -> rejected as NameTooShort (checks chars, not bytes!).
        let opts_len4 = TransformOptions {
            min_name_length: 4,
            ..opts_len3
        };
        assert_eq!(
            transform_row(&row, &files, &[], &opts_len4),
            TransformOutcome::Skip(SkipReason::NameTooShort)
        );

        // min_total_size_bytes = 501 -> rejected as BelowMinTotalSize.
        let opts_size = TransformOptions {
            min_total_size_bytes: 501,
            ..opts_len3
        };
        assert_eq!(
            transform_row(&row, &files, &[], &opts_size),
            TransformOutcome::Skip(SkipReason::BelowMinTotalSize)
        );

        // --no-filter bypasses admission policy filters...
        let opts_no_filter = TransformOptions {
            no_filter: true,
            allow_private: false,
            min_name_length: 100,
            min_total_size_bytes: 1_000_000,
            max_files: 0,
            ..TransformOptions::default()
        };
        let TransformOutcome::Accept(rec) = transform_row(&row, &files, &[], &opts_no_filter)
        else {
            panic!("no_filter must bypass private/name_len/size");
        };
        // ...while STILL applying max_files & safety invariants!
        assert_eq!(rec.files_to_compress(), None);

        let bad_files = vec![RawBitmagnetFile {
            path: "../evil".to_owned(),
            size: 500,
        }];
        assert_eq!(
            transform_row(&row, &bad_files, &[], &opts_no_filter),
            TransformOutcome::Skip(SkipReason::UnsafePath)
        );
    }

    #[test]
    fn sources_aggregation_published_at_cutoff_negative_clamping_peer_saturation_and_no_bep27_source()
     {
        let mut row = base_torrent(BitmagnetFilesStatus::Single);
        row.created_at_unix = 1_700_000_500;

        // 0 sources.
        let TransformOutcome::Accept(rec_0) =
            transform_row(&row, &[], &[], &TransformOptions::default())
        else {
            panic!("expected accept");
        };
        assert_eq!(rec_0.discovered_at(), 1_700_000_500);
        assert_eq!(rec_0.discovery_peers(), 0);
        assert_eq!(rec_0.source(), None);

        // Cutoff boundary: 946_684_800 ignored; 946_684_801 accepted.
        let sources_ignored = vec![RawBitmagnetSource {
            seeders: Some(10),
            leechers: Some(5),
            published_at_unix: Some(MIN_VALID_PUBLISHED_AT),
            created_at_unix: 1_700_000_200,
        }];
        let TransformOutcome::Accept(rec_cutoff) =
            transform_row(&row, &[], &sources_ignored, &TransformOptions::default())
        else {
            panic!("expected accept");
        };
        assert_eq!(rec_cutoff.discovered_at(), 1_700_000_200);
        assert_eq!(rec_cutoff.discovery_peers(), 15);
        assert_eq!(rec_cutoff.source(), None);

        let sources_accepted = vec![
            RawBitmagnetSource {
                seeders: Some(i32::MAX),
                leechers: Some(i32::MAX),
                published_at_unix: Some(MIN_VALID_PUBLISHED_AT + 1),
                created_at_unix: 1_700_000_300,
            },
            RawBitmagnetSource {
                seeders: Some(-5),
                leechers: Some(20),
                published_at_unix: Some(-62_135_596_800), // '0001-01-01'
                created_at_unix: 1_700_000_100,
            },
        ];
        let TransformOutcome::Accept(rec_n) =
            transform_row(&row, &[], &sources_accepted, &TransformOptions::default())
        else {
            panic!("expected accept");
        };
        assert_eq!(
            rec_n.discovered_at(),
            u64::try_from(MIN_VALID_PUBLISHED_AT + 1).unwrap()
        );
        assert_eq!(
            rec_n.discovery_peers(),
            u32::try_from(i32::MAX).unwrap() * 2
        );
        assert_eq!(rec_n.source(), None);

        // Negative created_at_unix clamps to 0.
        let mut pre_epoch = base_torrent(BitmagnetFilesStatus::Single);
        pre_epoch.created_at_unix = -62_135_596_800;
        let TransformOutcome::Accept(rec_neg) =
            transform_row(&pre_epoch, &[], &[], &TransformOptions::default())
        else {
            panic!("expected accept");
        };
        assert_eq!(rec_neg.discovered_at(), 0);
    }
}
