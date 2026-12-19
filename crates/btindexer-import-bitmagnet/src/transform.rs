//! Pure, zero-I/O transformation from bitmagnet PostgreSQL rows to `bt-store` records.
//!
//! Handles all 12 verified bitmagnet database anomalies and reuses `bt-protocol`'s canonical
//! `sanitize_torrent_name`, `sanitize_file_path`, and `is_bep47_padding_path` helpers.

use std::collections::BinaryHeap;
use std::num::NonZeroU64;

use bt_config::{AdmissionDecision, AdmissionRejection, FilterConfigResolved};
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
        let FilterConfigResolved {
            max_files_per_torrent,
            min_name_length,
            min_total_size_bytes,
            // PostgreSQL TEXT/VARCHAR columns decoded as Rust `String`/`&str` are already
            // guaranteed valid UTF-8 at decode time.
            reject_invalid_utf8: _,
            enable_bep47_padding_filter,
            allow_private,
        } = filter;

        Self {
            include_no_info,
            no_filter,
            max_files: *max_files_per_torrent,
            min_name_length: *min_name_length,
            min_total_size_bytes: *min_total_size_bytes,
            allow_private: *allow_private,
            disable_bep47_padding_filter: !*enable_bep47_padding_filter,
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

/// Bounded summary of child `torrent_files` rows accumulated for a multi-file torrent.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CollectedFiles {
    top_files: Vec<TorrentFile>,
    surviving_count: u64,
    padding_stripped: u64,
    non_padding_sum: i64,
}

impl CollectedFiles {
    /// Returns the retained top files sorted by size descending, then path ascending.
    #[must_use]
    pub fn top_files(&self) -> &[TorrentFile] {
        &self.top_files
    }

    /// Returns the total count of surviving non-padding files observed.
    #[must_use]
    pub const fn surviving_count(&self) -> u64 {
        self.surviving_count
    }

    /// Returns the count of BEP 47 padding files stripped during accumulation.
    #[must_use]
    pub const fn padding_stripped(&self) -> u64 {
        self.padding_stripped
    }

    /// Returns the checked sum of non-padding file sizes in bytes.
    #[must_use]
    pub const fn non_padding_sum(&self) -> i64 {
        self.non_padding_sum
    }
}

/// Wrapper ordering [`TorrentFile`] so the *worst* file (smallest size, or lexicographically
/// largest path on ties) sits at the root of a max-[`BinaryHeap`] for O(log K) eviction.
#[derive(Debug, Clone, PartialEq, Eq)]
struct WorstFirstFile(TorrentFile);

impl Ord for WorstFirstFile {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other
            .0
            .size
            .cmp(&self.0.size)
            .then_with(|| self.0.path.cmp(&other.0.path))
    }
}

impl PartialOrd for WorstFirstFile {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Streaming bounded accumulator for `torrent_files` rows belonging to a multi-file torrent.
///
/// Allocates its internal heap lazily (`BinaryHeap::new()`) only when non-padding files arrive
/// and `max_files > 0`.
#[derive(Debug, Clone)]
pub struct MultiFileAccumulator {
    max_files: usize,
    disable_bep47_padding_filter: bool,
    heap: BinaryHeap<WorstFirstFile>,
    surviving_count: u64,
    padding_stripped: u64,
    non_padding_sum: i64,
    first_error: Option<SkipReason>,
}

impl MultiFileAccumulator {
    /// Creates a new [`MultiFileAccumulator`] with zero upfront heap allocation.
    #[must_use]
    pub const fn new(opts: &TransformOptions) -> Self {
        Self {
            max_files: opts.max_files,
            disable_bep47_padding_filter: opts.disable_bep47_padding_filter,
            heap: BinaryHeap::new(),
            surviving_count: 0,
            padding_stripped: 0,
            non_padding_sum: 0,
            first_error: None,
        }
    }

    /// Processes a single child `torrent_files` row, latching the first validation error.
    pub fn push(&mut self, path: &str, size: i64) {
        if self.first_error.is_some() {
            return;
        }
        if size < 0 {
            self.first_error = Some(SkipReason::InvalidSize);
            return;
        }
        let Ok(clean_path) = sanitize_file_path([path.as_bytes()], false) else {
            self.first_error = Some(SkipReason::UnsafePath);
            return;
        };
        if !self.disable_bep47_padding_filter && is_bep47_padding_path(&clean_path) {
            self.padding_stripped = self.padding_stripped.saturating_add(1);
            return;
        }
        let Some(new_sum) = self.non_padding_sum.checked_add(size) else {
            self.first_error = Some(SkipReason::IntegerRange);
            return;
        };
        self.non_padding_sum = new_sum;
        self.surviving_count = self.surviving_count.saturating_add(1);

        if self.max_files == 0 {
            return;
        }

        let file_size = u64::try_from(size).unwrap_or(0);
        let item = WorstFirstFile(TorrentFile {
            path: clean_path,
            size: file_size,
        });
        if self.heap.len() < self.max_files {
            self.heap.push(item);
        } else if let Some(mut worst) = self.heap.peek_mut()
            && item < *worst
        {
            *worst = item;
        }
    }

    /// Finalizes accumulation, returning either the latched [`SkipReason`] or [`CollectedFiles`].
    ///
    /// # Errors
    ///
    /// Returns the first [`SkipReason`] latched during [`MultiFileAccumulator::push`]
    /// (`InvalidSize`, `UnsafePath`, or `IntegerRange`).
    pub fn finish(self) -> Result<CollectedFiles, SkipReason> {
        if let Some(err) = self.first_error {
            return Err(err);
        }
        let mut top_files: Vec<TorrentFile> = self.heap.into_iter().map(|w| w.0).collect();
        top_files.sort_unstable_by(|a, b| b.size.cmp(&a.size).then_with(|| a.path.cmp(&b.path)));
        Ok(CollectedFiles {
            top_files,
            surviving_count: self.surviving_count,
            padding_stripped: self.padding_stripped,
            non_padding_sum: self.non_padding_sum,
        })
    }
}

/// Streaming aggregator for `torrents_torrent_sources` rows associated with a single torrent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceAccumulator {
    min_ts: i64,
    max_peers: u32,
}

impl SourceAccumulator {
    /// Creates a new [`SourceAccumulator`] seeded with the parent torrent's `created_at_unix`.
    #[must_use]
    pub const fn new(created_at_unix: i64) -> Self {
        Self {
            min_ts: created_at_unix,
            max_peers: 0,
        }
    }

    /// Incorporates one `torrents_torrent_sources` row into the discovery aggregate.
    pub fn push(&mut self, src: &RawBitmagnetSource) {
        self.min_ts = self.min_ts.min(src.created_at_unix);
        if let Some(published_at) = src.published_at_unix
            && published_at > MIN_VALID_PUBLISHED_AT
        {
            self.min_ts = self.min_ts.min(published_at);
        }
        let seeders = src
            .seeders
            .and_then(|s| u32::try_from(s.max(0)).ok())
            .unwrap_or(0);
        let leechers = src
            .leechers
            .and_then(|l| u32::try_from(l.max(0)).ok())
            .unwrap_or(0);
        self.max_peers = self.max_peers.max(seeders.saturating_add(leechers));
    }

    /// Finalizes the aggregate and returns `(discovered_at, discovery_peers)`.
    #[must_use]
    pub fn finish(self) -> (u64, u32) {
        let discovered_at = u64::try_from(self.min_ts.max(0)).unwrap_or(0);
        (discovered_at, self.max_peers)
    }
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
    let policy = FilterConfigResolved {
        max_files_per_torrent: opts.max_files,
        min_name_length: opts.min_name_length,
        min_total_size_bytes: opts.min_total_size_bytes,
        reject_invalid_utf8: false,
        enable_bep47_padding_filter: !opts.disable_bep47_padding_filter,
        allow_private: opts.allow_private,
    };
    match policy.evaluate_admission(private, name, total_size) {
        AdmissionDecision::Admit => Ok(()),
        AdmissionDecision::Reject(AdmissionRejection::Private) => Err(SkipReason::Private),
        AdmissionDecision::Reject(AdmissionRejection::NameTooShort) => {
            Err(SkipReason::NameTooShort)
        }
        AdmissionDecision::Reject(AdmissionRejection::TotalSizeTooSmall) => {
            Err(SkipReason::BelowMinTotalSize)
        }
    }
}

/// Pure 10-step transformation of a bitmagnet `torrents` row plus pre-accumulated files and
/// sources into a validated [`NewTorrentRecord`] or deterministic [`SkipReason`].
///
/// Executes torrent-level steps 1–4 before inspecting `collected_files` so torrent-level errors
/// take precedence over child-file errors, and ignores `collected_files` for `Single` / `NoInfo`.
#[must_use]
pub fn transform_accumulated(
    raw: &RawBitmagnetTorrent,
    collected_files: Option<Result<CollectedFiles, SkipReason>>,
    source_acc: SourceAccumulator,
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

    // 5. Process child files for Multi / OverThreshold (ignore collected_files for Single / NoInfo).
    let collected = if matches!(
        raw.files_status,
        BitmagnetFilesStatus::Multi | BitmagnetFilesStatus::OverThreshold
    ) {
        match collected_files {
            Some(Ok(c)) => c,
            Some(Err(reason)) => return TransformOutcome::Skip(reason),
            None => CollectedFiles::default(),
        }
    } else {
        CollectedFiles::default()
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
    let (discovered_at, max_peers) = source_acc.finish();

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

/// Pure 10-step transformation of a bitmagnet `torrents` row + files + sources into a
/// validated [`NewTorrentRecord`] or deterministic [`SkipReason`].
#[must_use]
pub fn transform_row(
    raw: &RawBitmagnetTorrent,
    files: &[RawBitmagnetFile],
    sources: &[RawBitmagnetSource],
    opts: &TransformOptions,
) -> TransformOutcome {
    let collected_files = if matches!(
        raw.files_status,
        BitmagnetFilesStatus::Multi | BitmagnetFilesStatus::OverThreshold
    ) {
        let mut file_acc = MultiFileAccumulator::new(opts);
        for file in files {
            file_acc.push(&file.path, file.size);
        }
        Some(file_acc.finish())
    } else {
        None
    };

    let mut source_acc = SourceAccumulator::new(raw.created_at_unix);
    for src in sources {
        source_acc.push(src);
    }

    transform_accumulated(raw, collected_files, source_acc, opts)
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

    #[test]
    fn multi_file_accumulator_lazy_heap_and_max_files_zero() {
        let opts_nonzero = TransformOptions {
            max_files: 10,
            ..TransformOptions::default()
        };
        let mut acc_lazy = MultiFileAccumulator::new(&opts_nonzero);
        assert_eq!(acc_lazy.heap.capacity(), 0);
        // Padding-only pushes must NOT allocate the heap.
        acc_lazy.push(".pad/00001", 1_024);
        acc_lazy.push("sub/_____padding_file_0_test", 2_048);
        assert_eq!(acc_lazy.heap.capacity(), 0);
        let collected_pad = acc_lazy.finish().expect("padding-only finishes ok");
        assert_eq!(collected_pad.surviving_count(), 0);
        assert_eq!(collected_pad.padding_stripped(), 2);
        assert_eq!(collected_pad.non_padding_sum(), 0);
        assert_eq!(collected_pad.top_files(), []);

        // max_files == 0 must skip heap allocation while preserving counts, sums, and errors.
        let opts_zero = TransformOptions {
            max_files: 0,
            ..TransformOptions::default()
        };
        let mut acc = MultiFileAccumulator::new(&opts_zero);
        acc.push("dir/a.bin", 120);
        acc.push(".pad/0", 999);
        acc.push("dir/b.bin", 380);
        assert_eq!(acc.heap.capacity(), 0);

        let collected = acc.finish().expect("max_files == 0 valid files");
        assert_eq!(collected.top_files(), []);
        assert_eq!(collected.surviving_count(), 2);
        assert_eq!(collected.padding_stripped(), 1);
        assert_eq!(collected.non_padding_sum(), 500);

        // Error latching still fires when max_files == 0.
        let mut err_size = MultiFileAccumulator::new(&opts_zero);
        err_size.push("ok.bin", 10);
        err_size.push("neg.bin", -1);
        assert_eq!(err_size.heap.capacity(), 0);
        assert_eq!(err_size.finish(), Err(SkipReason::InvalidSize));

        let mut err_path = MultiFileAccumulator::new(&opts_zero);
        err_path.push("../bad", 10);
        assert_eq!(err_path.finish(), Err(SkipReason::UnsafePath));

        let mut err_overflow = MultiFileAccumulator::new(&opts_zero);
        err_overflow.push("huge1.bin", i64::MAX);
        err_overflow.push("huge2.bin", 1);
        assert_eq!(err_overflow.heap.capacity(), 0);
        assert_eq!(err_overflow.finish(), Err(SkipReason::IntegerRange));
    }

    #[test]
    fn multi_file_accumulator_first_error_latching_precedence() {
        let opts = TransformOptions {
            max_files: 5,
            ..TransformOptions::default()
        };

        // InvalidSize before UnsafePath and IntegerRange.
        let mut a = MultiFileAccumulator::new(&opts);
        a.push("valid.bin", 100);
        a.push("neg.bin", -5);
        a.push("../bad", 10);
        a.push("huge.bin", i64::MAX);
        a.push("after_err.bin", 200);
        assert_eq!(a.surviving_count, 1);
        assert_eq!(a.non_padding_sum, 100);
        assert_eq!(a.finish(), Err(SkipReason::InvalidSize));

        // UnsafePath before InvalidSize and IntegerRange.
        let mut b = MultiFileAccumulator::new(&opts);
        b.push("../bad", 10);
        b.push("neg.bin", -5);
        b.push("huge.bin", i64::MAX);
        assert_eq!(b.finish(), Err(SkipReason::UnsafePath));

        // IntegerRange before InvalidSize and UnsafePath.
        let mut c = MultiFileAccumulator::new(&opts);
        c.push("huge1.bin", i64::MAX);
        c.push("huge2.bin", 1);
        c.push("neg.bin", -5);
        c.push("../bad", 10);
        assert_eq!(c.finish(), Err(SkipReason::IntegerRange));
    }

    #[test]
    fn transform_accumulated_torrent_errors_override_child_errors() {
        let opts = TransformOptions::default();
        let child_err = Some(Err(SkipReason::IntegerRange));

        // 1. InvalidHashLen overrides child error.
        let mut bad_hash = base_torrent(BitmagnetFilesStatus::Multi);
        bad_hash.info_hash = vec![0xaa; 19];
        assert_eq!(
            transform_accumulated(
                &bad_hash,
                child_err.clone(),
                SourceAccumulator::new(0),
                &opts
            ),
            TransformOutcome::Skip(SkipReason::InvalidHashLen)
        );

        // 2. NoInfo overrides child error (and ignores collected_files).
        let no_info = base_torrent(BitmagnetFilesStatus::NoInfo);
        assert_eq!(
            transform_accumulated(
                &no_info,
                child_err.clone(),
                SourceAccumulator::new(0),
                &opts
            ),
            TransformOutcome::Skip(SkipReason::NoInfo)
        );

        // 3a. Negative raw.size overrides child error.
        let mut neg_size = base_torrent(BitmagnetFilesStatus::Multi);
        neg_size.size = -1;
        assert_eq!(
            transform_accumulated(
                &neg_size,
                child_err.clone(),
                SourceAccumulator::new(0),
                &opts
            ),
            TransformOutcome::Skip(SkipReason::InvalidSize)
        );

        // 3b. Negative raw.files_count overrides child error.
        let mut neg_count = base_torrent(BitmagnetFilesStatus::OverThreshold);
        neg_count.files_count = Some(-2);
        assert_eq!(
            transform_accumulated(
                &neg_count,
                child_err.clone(),
                SourceAccumulator::new(0),
                &opts
            ),
            TransformOutcome::Skip(SkipReason::InvalidFilesCount)
        );

        // 4. Unsafe torrent name overrides child error.
        let mut bad_name = base_torrent(BitmagnetFilesStatus::Multi);
        bad_name.name = "bad/name".to_owned();
        assert_eq!(
            transform_accumulated(&bad_name, child_err, SourceAccumulator::new(0), &opts),
            TransformOutcome::Skip(SkipReason::UnsafePath)
        );
    }

    #[test]
    fn transform_accumulated_ignores_collected_files_for_single_and_no_info() {
        let opts = TransformOptions::default();
        let child_err = Some(Err(SkipReason::IntegerRange));
        let mut file_acc = MultiFileAccumulator::new(&opts);
        file_acc.push("stray.bin", 999);
        let non_empty_collected = Some(file_acc.finish());

        let single = base_torrent(BitmagnetFilesStatus::Single);
        let expected_single = transform_row(&single, &[], &[], &opts);
        assert_eq!(
            transform_accumulated(
                &single,
                child_err.clone(),
                SourceAccumulator::new(single.created_at_unix),
                &opts
            ),
            expected_single
        );
        assert_eq!(
            transform_accumulated(
                &single,
                non_empty_collected.clone(),
                SourceAccumulator::new(single.created_at_unix),
                &opts
            ),
            expected_single
        );

        let no_info = base_torrent(BitmagnetFilesStatus::NoInfo);
        let opts_inc = TransformOptions {
            include_no_info: true,
            ..opts
        };
        let expected_no_info = transform_row(&no_info, &[], &[], &opts_inc);
        assert_eq!(
            transform_accumulated(
                &no_info,
                child_err,
                SourceAccumulator::new(no_info.created_at_unix),
                &opts_inc
            ),
            expected_no_info
        );
        assert_eq!(
            transform_accumulated(
                &no_info,
                non_empty_collected,
                SourceAccumulator::new(no_info.created_at_unix),
                &opts_inc
            ),
            expected_no_info
        );
    }

    struct SplitMix64(u64);

    impl SplitMix64 {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn gen_range(&mut self, upper: usize) -> usize {
            usize::try_from(self.next_u64() % u64::try_from(upper).unwrap()).unwrap()
        }

        fn gen_bool(&mut self, numerator: u64, denominator: u64) -> bool {
            (self.next_u64() % denominator) < numerator
        }
    }

    fn naive_collect_multi_files(
        files: &[RawBitmagnetFile],
        opts: &TransformOptions,
    ) -> Result<CollectedFiles, SkipReason> {
        let mut surviving = Vec::new();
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
            surviving.push(TorrentFile {
                path: clean_path,
                size: u64::try_from(file.size).unwrap_or(0),
            });
        }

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

    fn gen_random_opts(rng: &mut SplitMix64) -> TransformOptions {
        const MAX_FILES_CHOICES: [usize; 5] = [0, 1, 2, 5, 50];
        const MIN_NAME_CHOICES: [usize; 4] = [0, 1, 3, 25];
        const MIN_SIZE_CHOICES: [u64; 4] = [0, 100, 1_000, 10_000];

        TransformOptions {
            include_no_info: rng.gen_bool(1, 2),
            no_filter: rng.gen_bool(1, 5),
            max_files: MAX_FILES_CHOICES[rng.gen_range(MAX_FILES_CHOICES.len())],
            min_name_length: MIN_NAME_CHOICES[rng.gen_range(MIN_NAME_CHOICES.len())],
            min_total_size_bytes: MIN_SIZE_CHOICES[rng.gen_range(MIN_SIZE_CHOICES.len())],
            allow_private: rng.gen_bool(1, 2),
            disable_bep47_padding_filter: rng.gen_bool(1, 3),
        }
    }

    fn gen_random_files(rng: &mut SplitMix64) -> Vec<RawBitmagnetFile> {
        let num_files = rng.gen_range(16);
        let mut files = Vec::with_capacity(num_files);
        for f_idx in 0..num_files {
            let path = match rng.gen_range(16) {
                0 => "../escape".to_owned(),
                1 => "\\bad".to_owned(),
                2 => String::new(),
                3 => format!(".pad/{f_idx:05}"),
                4 => format!("sub/_____padding_file_{f_idx}_x"),
                5..=7 => format!("tie_{}.bin", ["delta", "alpha", "gamma", "beta"][f_idx % 4]),
                _ => format!("dir_{}/file_{f_idx:02}.dat", f_idx % 3),
            };
            let f_size = match rng.gen_range(24) {
                0 => -1,
                1 => i64::MAX,
                2 => 0,
                3..=6 => 420, // force equal-size tie-breaking!
                _ => i64::try_from(rng.next_u64() % 10_000).unwrap(),
            };
            files.push(RawBitmagnetFile { path, size: f_size });
        }
        files
    }

    fn gen_random_sources(rng: &mut SplitMix64) -> Vec<RawBitmagnetSource> {
        let num_sources = rng.gen_range(5);
        let mut sources = Vec::with_capacity(num_sources);
        for _ in 0..num_sources {
            let published_at_unix = match rng.gen_range(5) {
                0 => None,
                1 => Some(MIN_VALID_PUBLISHED_AT),
                2 => Some(-100),
                _ => Some(
                    MIN_VALID_PUBLISHED_AT + 1 + i64::try_from(rng.next_u64() % 1_000_000).unwrap(),
                ),
            };
            let seeders = match rng.gen_range(6) {
                0 => None,
                1 => Some(-3),
                2 => Some(i32::MAX),
                _ => Some(i32::try_from(rng.next_u64() % 500).unwrap()),
            };
            let leechers = match rng.gen_range(6) {
                0 => None,
                1 => Some(-1),
                2 => Some(i32::MAX),
                _ => Some(i32::try_from(rng.next_u64() % 500).unwrap()),
            };
            sources.push(RawBitmagnetSource {
                seeders,
                leechers,
                published_at_unix,
                created_at_unix: 1_700_000_000 + i64::try_from(rng.next_u64() % 50_000).unwrap(),
            });
        }
        sources
    }

    fn gen_random_bundle(rng: &mut SplitMix64, idx: usize) -> RawBitmagnetBundle {
        let status = match rng.gen_range(4) {
            0 => BitmagnetFilesStatus::NoInfo,
            1 => BitmagnetFilesStatus::Single,
            2 => BitmagnetFilesStatus::Multi,
            _ => BitmagnetFilesStatus::OverThreshold,
        };

        let hash_len = match rng.gen_range(12) {
            0 => 0,
            1 => 19,
            2 => 21,
            _ => 20,
        };
        let mut info_hash = vec![0u8; hash_len];
        for (i, byte) in info_hash.iter_mut().enumerate() {
            *byte =
                u8::try_from((rng.next_u64() + u64::try_from(i + idx).unwrap()) & 0xff).unwrap();
        }

        let name = match rng.gen_range(12) {
            0 => String::new(),
            1 => "   ".to_owned(),
            2 => "bad/name".to_owned(),
            3 => "a".to_owned(),
            4 => "ab".to_owned(),
            5 => "  日本語  ".to_owned(),
            _ => format!("Release_{idx}"),
        };

        let size = match rng.gen_range(10) {
            0 => -10,
            1..=2 => 0,
            3 => 50,
            _ => i64::try_from((rng.next_u64() % 50_000) + 500).unwrap(),
        };

        let files_count = match rng.gen_range(8) {
            0 => None,
            1 => Some(-1),
            2 => Some(0),
            3 => Some(3),
            _ => Some(i32::try_from((rng.next_u64() % 200) + 1).unwrap()),
        };

        let created_at_unix = if rng.gen_bool(1, 10) {
            -5_000
        } else {
            1_700_000_000 + i64::try_from(rng.next_u64() % 100_000).unwrap()
        };

        let files = gen_random_files(rng);
        let sources = gen_random_sources(rng);

        RawBitmagnetBundle {
            torrent: RawBitmagnetTorrent {
                info_hash,
                name,
                size,
                private: rng.gen_bool(1, 3),
                files_status: status,
                files_count,
                created_at_unix,
            },
            files,
            sources,
        }
    }

    #[derive(Default)]
    struct CoverageCounters {
        skip_invalid_hash_len: usize,
        skip_no_info: usize,
        skip_invalid_size: usize,
        skip_invalid_files_count: usize,
        skip_unsafe_path: usize,
        skip_integer_range: usize,
        skip_empty_files_after_filter: usize,
        skip_private: usize,
        skip_name_too_short: usize,
        skip_below_min_total_size: usize,
        layout_single_file: usize,
        layout_unknown: usize,
        layout_multi_full: usize,
        layout_multi_truncated: usize,
        status_no_info: usize,
        status_single: usize,
        status_multi: usize,
        status_over_threshold: usize,
    }

    impl CoverageCounters {
        fn record(&mut self, status: BitmagnetFilesStatus, outcome: &TransformOutcome) {
            match status {
                BitmagnetFilesStatus::NoInfo => self.status_no_info += 1,
                BitmagnetFilesStatus::Single => self.status_single += 1,
                BitmagnetFilesStatus::Multi => self.status_multi += 1,
                BitmagnetFilesStatus::OverThreshold => self.status_over_threshold += 1,
            }
            match outcome {
                TransformOutcome::Skip(reason) => match reason {
                    SkipReason::InvalidHashLen => self.skip_invalid_hash_len += 1,
                    SkipReason::NoInfo => self.skip_no_info += 1,
                    SkipReason::InvalidSize => self.skip_invalid_size += 1,
                    SkipReason::InvalidFilesCount => self.skip_invalid_files_count += 1,
                    SkipReason::UnsafePath => self.skip_unsafe_path += 1,
                    SkipReason::IntegerRange => self.skip_integer_range += 1,
                    SkipReason::EmptyFilesAfterFilter => self.skip_empty_files_after_filter += 1,
                    SkipReason::Private => self.skip_private += 1,
                    SkipReason::NameTooShort => self.skip_name_too_short += 1,
                    SkipReason::BelowMinTotalSize => self.skip_below_min_total_size += 1,
                },
                TransformOutcome::Accept(rec) => {
                    let flags = rec.flags();
                    if flags.is_single_file() {
                        self.layout_single_file += 1;
                    } else if flags.is_files_unknown() {
                        self.layout_unknown += 1;
                    } else if flags.is_files_truncated() {
                        self.layout_multi_truncated += 1;
                    } else {
                        self.layout_multi_full += 1;
                    }
                }
            }
        }

        fn assert_all_nonzero(&self) {
            assert!(self.skip_invalid_hash_len > 0, "missing InvalidHashLen");
            assert!(self.skip_no_info > 0, "missing NoInfo");
            assert!(self.skip_invalid_size > 0, "missing InvalidSize");
            assert!(
                self.skip_invalid_files_count > 0,
                "missing InvalidFilesCount"
            );
            assert!(self.skip_unsafe_path > 0, "missing UnsafePath");
            assert!(self.skip_integer_range > 0, "missing IntegerRange");
            assert!(
                self.skip_empty_files_after_filter > 0,
                "missing EmptyFilesAfterFilter"
            );
            assert!(self.skip_private > 0, "missing Private");
            assert!(self.skip_name_too_short > 0, "missing NameTooShort");
            assert!(
                self.skip_below_min_total_size > 0,
                "missing BelowMinTotalSize"
            );
            assert!(self.layout_single_file > 0, "missing SingleFile layout");
            assert!(self.layout_unknown > 0, "missing Unknown layout");
            assert!(self.layout_multi_full > 0, "missing MultiFile full layout");
            assert!(
                self.layout_multi_truncated > 0,
                "missing MultiFile truncated layout"
            );
            assert!(self.status_no_info > 0, "missing NoInfo status");
            assert!(self.status_single > 0, "missing Single status");
            assert!(self.status_multi > 0, "missing Multi status");
            assert!(
                self.status_over_threshold > 0,
                "missing OverThreshold status"
            );
        }
    }

    #[test]
    fn differential_transform_accumulated_matches_transform_row_and_oracle() {
        let mut rng = SplitMix64(0x5eed_c0de_2026_0011);
        let mut counters = CoverageCounters::default();

        for idx in 0..3_000 {
            let bundle = gen_random_bundle(&mut rng, idx);
            let opts = gen_random_opts(&mut rng);

            let row_outcome = transform_row(&bundle.torrent, &bundle.files, &bundle.sources, &opts);

            // Independently verify MultiFileAccumulator against the naive full-sort oracle.
            let mut file_acc = MultiFileAccumulator::new(&opts);
            for f in &bundle.files {
                file_acc.push(&f.path, f.size);
            }
            let acc_files_res = file_acc.finish();
            let oracle_files_res = naive_collect_multi_files(&bundle.files, &opts);
            assert_eq!(
                acc_files_res, oracle_files_res,
                "MultiFileAccumulator diverged from naive oracle at idx={idx}"
            );

            let mut source_acc = SourceAccumulator::new(bundle.torrent.created_at_unix);
            for src in &bundle.sources {
                source_acc.push(src);
            }

            let is_multi = matches!(
                bundle.torrent.files_status,
                BitmagnetFilesStatus::Multi | BitmagnetFilesStatus::OverThreshold
            );
            let collected_opt = if is_multi {
                Some(acc_files_res.clone())
            } else {
                None
            };

            let acc_outcome =
                transform_accumulated(&bundle.torrent, collected_opt, source_acc.clone(), &opts);
            assert_eq!(
                acc_outcome, row_outcome,
                "transform_accumulated diverged from transform_row at idx={idx}"
            );

            // For Single/NoInfo, even passing Some(acc_files_res) must still match transform_row.
            if !is_multi {
                let acc_with_stray =
                    transform_accumulated(&bundle.torrent, Some(acc_files_res), source_acc, &opts);
                assert_eq!(
                    acc_with_stray, row_outcome,
                    "Single/NoInfo did not ignore collected_files at idx={idx}"
                );
            }

            counters.record(bundle.torrent.files_status, &row_outcome);
        }

        counters.assert_all_nonzero();
    }
}
