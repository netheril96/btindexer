//! Hardened `BitTorrent` v1, v2 (BEP 52), and hybrid `info` dictionary parser.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::num::NonZeroU64;

use sha1::{Digest as _, Sha1};
use sha2::Sha256;

use crate::bencode::{BValue, BencodeError, METAINFO_BENCODE_LIMITS, decode_exact};
use crate::id::DhtHash;
use crate::infohash::{InfoHash, InfoHashV1, InfoHashV2};

/// Maximum permitted directory/file depth inside a BEP 52 `file tree`.
pub const MAX_FILE_TREE_DEPTH: usize = 64;

/// Maximum total number of file entries scanned in a single torrent before failing fast.
pub const MAX_TOTAL_FILES_SCANNED: usize = 500_000;

const MIN_V2_PIECE_LENGTH: u64 = 16_384;

/// Options controlling metainfo parsing, UTF-8 strictness, padding filtering, and file-list capping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseOptions {
    /// Maximum number of top largest files retained in [`TorrentFilesLayout::MultiFile::top_files`].
    pub max_files: usize,
    /// When `true`, reject non-UTF-8 torrent names, paths, and `source` strings instead of lossy replacement.
    pub reject_invalid_utf8: bool,
    /// When `true`, preserve BEP 47 / `BitComet` padding files instead of stripping them.
    pub disable_bep47_padding_filter: bool,
}

impl Default for ParseOptions {
    fn default() -> Self {
        Self {
            max_files: 50,
            reject_invalid_utf8: false,
            disable_bep47_padding_filter: false,
        }
    }
}

/// A single sanitized file entry within a multi-file torrent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentFile {
    /// Relative forward-slash-delimited file path (sanitized, NUL-free, no `..` traversal).
    pub path: String,
    /// File length in bytes.
    pub size: u64,
}

/// Canonical torrent file layout preventing illegal single-file / multi-file states.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TorrentFilesLayout {
    /// Single-file torrent whose size is stored in [`ParsedTorrent::total_size`].
    SingleFile,
    /// Multi-file torrent (or v2 single file nested inside a subdirectory).
    MultiFile {
        /// Total non-padding file count before `max_files` truncation.
        total_files: NonZeroU64,
        /// Top `N` largest files sorted by `size` descending, then `path` ascending.
        top_files: Vec<TorrentFile>,
    },
}

impl TorrentFilesLayout {
    /// Returns `true` when `top_files` was capped below `total_files`.
    #[must_use]
    pub const fn is_truncated(&self) -> bool {
        match self {
            Self::SingleFile => false,
            Self::MultiFile {
                total_files,
                top_files,
            } => (top_files.len() as u64) < total_files.get(),
        }
    }

    /// Returns the total number of non-padding files in this torrent.
    #[must_use]
    pub const fn file_count(&self) -> u64 {
        match self {
            Self::SingleFile => 1,
            Self::MultiFile { total_files, .. } => total_files.get(),
        }
    }
}

/// Verified, sanitized metadata extracted from a `BitTorrent` `info` dictionary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedTorrent {
    /// Verified v1, v2, or hybrid info-hash.
    pub info_hash: InfoHash,
    /// Sanitized display name (preferring `name.utf-8` over `name`).
    pub name: String,
    /// Total byte size across all non-padding files (checked against `u64` overflow).
    pub total_size: u64,
    /// Single-file or capped multi-file layout.
    pub layout: TorrentFilesLayout,
    /// `true` when BEP 27 `private == 1`.
    pub private: bool,
    /// Optional BEP 27 `source` string.
    pub source: Option<String>,
}

/// Errors returned when verifying, decoding, or sanitizing a `BitTorrent` `info` dictionary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MetainfoError {
    /// Neither SHA-1 nor truncated SHA-256 of `raw_info_bytes` matched `expected_dht_hash`.
    #[error("info dictionary hash does not match expected DHT hash")]
    HashMismatch,
    /// Underlying bencode decoding failed.
    #[error("bencode decode error: {0}")]
    Bencode(#[from] BencodeError),
    /// Decoded root `info` payload was not a bencode dictionary.
    #[error("info payload must be a bencode dictionary")]
    RootNotDict,
    /// `meta version` was an integer other than `1` or `2`.
    #[error("unsupported meta version: {version}")]
    UnsupportedMetaVersion {
        /// Unsupported integer value from `meta version`.
        version: i64,
    },
    /// Required `info` dictionary field was missing.
    #[error("missing required metainfo field `{0}`")]
    MissingField(&'static str),
    /// Metainfo field had an unexpected type or invalid value.
    #[error("invalid metainfo field `{0}`")]
    InvalidField(&'static str),
    /// `piece length` was missing, non-positive, or not a power of 2 `>= 16384` for v2/hybrid.
    #[error("invalid piece length")]
    InvalidPieceLength,
    /// v1/hybrid `pieces` was missing, non-bytes, empty, or not a multiple of 20 bytes.
    #[error("invalid v1 pieces field")]
    InvalidPieces,
    /// Strict UTF-8 validation failed on a name, path, or source string.
    #[error("invalid UTF-8 in metainfo string")]
    InvalidUtf8,
    /// Name or path failed sanitization (`..` traversal, path separators in `name`, or empty).
    #[error("unsafe or empty torrent name/path")]
    UnsafePath,
    /// BEP 52 `file tree` violated structural invariants.
    #[error("invalid BEP 52 file tree structure")]
    InvalidFileTree,
    /// BEP 52 `file tree` exceeded [`MAX_FILE_TREE_DEPTH`].
    #[error("file tree depth exceeded maximum of {max_depth}")]
    FileTreeDepthExceeded {
        /// Configured maximum depth.
        max_depth: usize,
    },
    /// Total scanned files exceeded [`MAX_TOTAL_FILES_SCANNED`].
    #[error("torrent exceeded maximum scanned file count of {max_files}")]
    TooManyFiles {
        /// Configured maximum file scan limit.
        max_files: usize,
    },
    /// Total byte size across files overflowed `u64`.
    #[error("torrent total size overflowed u64")]
    SizeOverflow,
    /// Torrent contained zero non-padding files after BEP 47 padding filtering.
    #[error("torrent contains no non-padding files")]
    NoFiles,
}

fn decode_text(raw: &[u8], reject_invalid_utf8: bool) -> Result<Cow<'_, str>, MetainfoError> {
    if reject_invalid_utf8 {
        std::str::from_utf8(raw)
            .map(Cow::Borrowed)
            .map_err(|_| MetainfoError::InvalidUtf8)
    } else {
        Ok(String::from_utf8_lossy(raw))
    }
}

fn strip_nul(text: &str) -> Cow<'_, str> {
    if text.contains('\0') {
        Cow::Owned(text.replace('\0', ""))
    } else {
        Cow::Borrowed(text)
    }
}

/// Sanitizes a torrent root `name` (decoding UTF-8, stripping NUL bytes first, and rejecting
/// empty/whitespace-only names, `/` or `\` separators, `.`, and `..`).
///
/// Substrings such as `"..."` or `"Movie..2024.mkv"` remain valid.
///
/// # Errors
///
/// Returns [`MetainfoError::InvalidUtf8`] when `reject_invalid_utf8` is `true` on invalid UTF-8,
/// or [`MetainfoError::UnsafePath`] if the NUL-stripped name is unsafe or empty.
pub fn sanitize_torrent_name(
    raw: &[u8],
    reject_invalid_utf8: bool,
) -> Result<String, MetainfoError> {
    let decoded = decode_text(raw, reject_invalid_utf8)?;
    let cleaned = strip_nul(&decoded);
    if cleaned.trim().is_empty()
        || cleaned.contains(['/', '\\'])
        || cleaned == "."
        || cleaned == ".."
    {
        return Err(MetainfoError::UnsafePath);
    }
    Ok(cleaned.into_owned())
}

/// Sanitizes multi-segment or slash-delimited file path components into a canonical `/`-joined
/// relative path.
///
/// Each raw segment is decoded (strict or lossy UTF-8), stripped of `\0` bytes **before**
/// splitting on both `/` and `\`, rejected if any split component equals `".."`, and joined after
/// dropping empty and `"."` components.
///
/// # Errors
///
/// Returns [`MetainfoError::InvalidUtf8`] on invalid UTF-8 in strict mode, or
/// [`MetainfoError::UnsafePath`] if `".."` traversal is detected or the resulting path is empty.
pub fn sanitize_file_path<'a, I>(
    segments: I,
    reject_invalid_utf8: bool,
) -> Result<String, MetainfoError>
where
    I: IntoIterator<Item = &'a [u8]>,
{
    let mut out = String::new();
    for raw_segment in segments {
        let decoded = decode_text(raw_segment, reject_invalid_utf8)?;
        let cleaned = strip_nul(&decoded);
        for part in cleaned.split(['/', '\\']) {
            if part == ".." {
                return Err(MetainfoError::UnsafePath);
            }
            if part.is_empty() || part == "." {
                continue;
            }
            if !out.is_empty() {
                out.push('/');
            }
            out.push_str(part);
        }
    }
    if out.is_empty() {
        return Err(MetainfoError::UnsafePath);
    }
    Ok(out)
}

/// Returns `true` if a sanitized forward-slash-delimited path identifies a BEP 47 or `BitComet`
/// padding file (`.pad` directory segment or `_____padding_file_` filename prefix).
#[must_use]
pub fn is_bep47_padding_path(sanitized_path: &str) -> bool {
    let filename = sanitized_path.rsplit('/').next().unwrap_or(sanitized_path);
    filename.starts_with("_____padding_file_") || sanitized_path.split('/').any(|seg| seg == ".pad")
}

/// Verifies `raw_info_bytes` cryptographically against `expected_dht_hash`, decodes the `info`
/// dictionary under [`crate::bencode::METAINFO_BENCODE_LIMITS`], and extracts sanitized v1 / v2 /
/// hybrid metadata.
///
/// # Errors
///
/// Returns [`MetainfoError::HashMismatch`] before decoding bencode if neither SHA-1 nor truncated
/// SHA-256 matches `expected_dht_hash`, or another [`MetainfoError`] variant if structure,
/// limits, piece parameters, or paths are invalid.
pub fn parse_and_verify_info(
    expected_dht_hash: DhtHash,
    raw_info_bytes: &[u8],
    opts: &ParseOptions,
) -> Result<ParsedTorrent, MetainfoError> {
    // Security invariant: hash raw untrusted bytes BEFORE bencode decoding.
    let sha1_digest: [u8; 20] = Sha1::digest(raw_info_bytes).into();
    let sha256_digest: [u8; 32] = Sha256::digest(raw_info_bytes).into();
    let v1_hash = InfoHashV1::new(sha1_digest);
    let v2_hash = InfoHashV2::new(sha256_digest);
    let matches_v1 = v1_hash.to_dht_hash() == expected_dht_hash;
    let matches_v2 = v2_hash.truncated_dht_hash() == expected_dht_hash;
    if !matches_v1 && !matches_v2 {
        return Err(MetainfoError::HashMismatch);
    }

    let info = decode_exact(raw_info_bytes, METAINFO_BENCODE_LIMITS)?;
    if info.as_dict().is_none() {
        return Err(MetainfoError::RootNotDict);
    }

    let mode = detect_torrent_mode(&info, matches_v1, matches_v2)?;
    validate_piece_length(&info, mode)?;

    let raw_name = match info.dict_get(b"name.utf-8") {
        Some(v) => v
            .as_bytes()
            .ok_or(MetainfoError::InvalidField("name.utf-8"))?,
        None => info
            .dict_get(b"name")
            .ok_or(MetainfoError::MissingField("name"))?
            .as_bytes()
            .ok_or(MetainfoError::InvalidField("name"))?,
    };
    let name = sanitize_torrent_name(raw_name, opts.reject_invalid_utf8)?;

    let private = info.dict_get(b"private").and_then(BValue::as_int) == Some(1);
    let source = match info.dict_get(b"source") {
        Some(v) => {
            let bytes = v.as_bytes().ok_or(MetainfoError::InvalidField("source"))?;
            let decoded = decode_text(bytes, opts.reject_invalid_utf8)?;
            let cleaned = strip_nul(&decoded);
            if cleaned.is_empty() {
                None
            } else {
                Some(cleaned.into_owned())
            }
        }
        None => None,
    };

    let (info_hash, total_size, layout) = match mode {
        TorrentMode::V1 => {
            validate_v1_pieces(&info)?;
            let (total_size, layout) = extract_v1_files(&info, opts)?;
            (InfoHash::V1(v1_hash), total_size, layout)
        }
        TorrentMode::V2Only => {
            let (total_size, layout) = extract_v2_file_tree(&info, opts)?;
            (InfoHash::V2(v2_hash), total_size, layout)
        }
        TorrentMode::Hybrid => {
            validate_v1_pieces(&info)?;
            validate_v1_layout_for_hybrid(&info, opts.reject_invalid_utf8)?;
            let (total_size, layout) = extract_v2_file_tree(&info, opts)?;
            (
                InfoHash::Hybrid {
                    v1: v1_hash,
                    v2: v2_hash,
                },
                total_size,
                layout,
            )
        }
    };

    Ok(ParsedTorrent {
        info_hash,
        name,
        total_size,
        layout,
        private,
        source,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TorrentMode {
    V1,
    V2Only,
    Hybrid,
}

fn detect_torrent_mode(
    info: &BValue<'_>,
    matches_v1: bool,
    matches_v2: bool,
) -> Result<TorrentMode, MetainfoError> {
    let meta_version = match info.dict_get(b"meta version") {
        Some(v) => v
            .as_int()
            .ok_or(MetainfoError::InvalidField("meta version"))?,
        None => 1,
    };

    match meta_version {
        1 => {
            if !matches_v1 {
                return Err(MetainfoError::HashMismatch);
            }
            Ok(TorrentMode::V1)
        }
        2 => {
            if info.dict_get(b"pieces").is_some() {
                // Hybrid accepts lookup by either v1 hash or truncated v2 hash.
                Ok(TorrentMode::Hybrid)
            } else {
                if !matches_v2 {
                    return Err(MetainfoError::HashMismatch);
                }
                Ok(TorrentMode::V2Only)
            }
        }
        version => Err(MetainfoError::UnsupportedMetaVersion { version }),
    }
}

fn validate_piece_length(info: &BValue<'_>, mode: TorrentMode) -> Result<(), MetainfoError> {
    let raw = info
        .dict_get(b"piece length")
        .and_then(BValue::as_int)
        .ok_or(MetainfoError::InvalidPieceLength)?;
    if raw <= 0 {
        return Err(MetainfoError::InvalidPieceLength);
    }
    let piece_len = u64::try_from(raw).map_err(|_| MetainfoError::InvalidPieceLength)?;
    if matches!(mode, TorrentMode::V2Only | TorrentMode::Hybrid)
        && (piece_len < MIN_V2_PIECE_LENGTH || !piece_len.is_power_of_two())
    {
        return Err(MetainfoError::InvalidPieceLength);
    }
    Ok(())
}

fn validate_v1_pieces(info: &BValue<'_>) -> Result<(), MetainfoError> {
    let pieces = info
        .dict_get(b"pieces")
        .and_then(BValue::as_bytes)
        .ok_or(MetainfoError::InvalidPieces)?;
    if pieces.is_empty() || pieces.len() % 20 != 0 {
        return Err(MetainfoError::InvalidPieces);
    }
    Ok(())
}

fn non_negative_u64(val: &BValue<'_>, field: &'static str) -> Result<u64, MetainfoError> {
    let n = val.as_int().ok_or(MetainfoError::InvalidField(field))?;
    u64::try_from(n).map_err(|_| MetainfoError::InvalidField(field))
}

/// Bounded min-priority heap keeping only the top `max_files` entries ordered by
/// `(size DESC, path ASC)`. The heap top is the *worst* retained entry for O(log K) eviction.
#[derive(Debug, Clone, Eq, PartialEq)]
struct WorstFirstFile(TorrentFile);

impl Ord for WorstFirstFile {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reversed size (smallest size pops first), then descending path (lex-largest path pops first).
        other
            .0
            .size
            .cmp(&self.0.size)
            .then_with(|| self.0.path.cmp(&other.0.path))
    }
}

impl PartialOrd for WorstFirstFile {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

struct FileCollector {
    max_files: usize,
    scanned: usize,
    kept: u64,
    total_size: u64,
    first_depth: Option<usize>,
    heap: BinaryHeap<WorstFirstFile>,
}

impl FileCollector {
    fn new(max_files: usize) -> Self {
        Self {
            max_files,
            scanned: 0,
            kept: 0,
            total_size: 0,
            first_depth: None,
            heap: BinaryHeap::with_capacity(max_files.min(1024)),
        }
    }

    fn count_scanned(&mut self) -> Result<(), MetainfoError> {
        self.scanned = self.scanned.saturating_add(1);
        if self.scanned > MAX_TOTAL_FILES_SCANNED {
            return Err(MetainfoError::TooManyFiles {
                max_files: MAX_TOTAL_FILES_SCANNED,
            });
        }
        Ok(())
    }

    fn push_kept(&mut self, path: String, size: u64, depth: usize) -> Result<(), MetainfoError> {
        self.total_size = self
            .total_size
            .checked_add(size)
            .ok_or(MetainfoError::SizeOverflow)?;
        if self.first_depth.is_none() {
            self.first_depth = Some(depth);
        }
        self.kept += 1;

        if self.max_files == 0 {
            return Ok(());
        }

        let candidate = WorstFirstFile(TorrentFile { path, size });
        if self.heap.len() < self.max_files {
            self.heap.push(candidate);
        } else if let Some(mut worst) = self.heap.peek_mut()
            && candidate < *worst
        {
            *worst = candidate;
        }
        Ok(())
    }

    fn into_sorted_vec(self) -> Vec<TorrentFile> {
        let mut files: Vec<TorrentFile> = self.heap.into_iter().map(|w| w.0).collect();
        files.sort_unstable_by(|a, b| b.size.cmp(&a.size).then_with(|| a.path.cmp(&b.path)));
        files
    }
}

fn has_bep47_pad_attr(dict: &BValue<'_>) -> bool {
    dict.dict_get(b"attr")
        .and_then(BValue::as_bytes)
        .is_some_and(|attr| attr.contains(&b'p'))
}

fn extract_v1_files_entries<'a>(
    files_val: &'a BValue<'a>,
    opts: &ParseOptions,
    collector: &mut FileCollector,
) -> Result<(), MetainfoError> {
    let list = files_val
        .as_list()
        .ok_or(MetainfoError::InvalidField("files"))?;
    if list.is_empty() {
        return Err(MetainfoError::NoFiles);
    }

    for entry in list {
        if entry.as_dict().is_none() {
            return Err(MetainfoError::InvalidField("files"));
        }
        collector.count_scanned()?;

        let size_val = entry
            .dict_get(b"length")
            .ok_or(MetainfoError::MissingField("files.length"))?;
        let size = non_negative_u64(size_val, "files.length")?;

        let raw_segments = match entry.dict_get(b"path.utf-8") {
            Some(v) => v
                .as_list()
                .ok_or(MetainfoError::InvalidField("files.path.utf-8"))?,
            None => entry
                .dict_get(b"path")
                .ok_or(MetainfoError::MissingField("files.path"))?
                .as_list()
                .ok_or(MetainfoError::InvalidField("files.path"))?,
        };
        if raw_segments.is_empty() {
            return Err(MetainfoError::UnsafePath);
        }
        let mut seg_bytes = Vec::with_capacity(raw_segments.len());
        for seg in raw_segments {
            seg_bytes.push(
                seg.as_bytes()
                    .ok_or(MetainfoError::InvalidField("files.path"))?,
            );
        }
        let path = sanitize_file_path(seg_bytes, opts.reject_invalid_utf8)?;

        if !opts.disable_bep47_padding_filter
            && (has_bep47_pad_attr(entry) || is_bep47_padding_path(&path))
        {
            continue;
        }
        collector.push_kept(path, size, 1)?;
    }

    Ok(())
}

fn extract_v1_files(
    info: &BValue<'_>,
    opts: &ParseOptions,
) -> Result<(u64, TorrentFilesLayout), MetainfoError> {
    match (info.dict_get(b"length"), info.dict_get(b"files")) {
        (Some(len_val), None) => {
            let size = non_negative_u64(len_val, "length")?;
            Ok((size, TorrentFilesLayout::SingleFile))
        }
        (None, Some(files_val)) => {
            let mut collector = FileCollector::new(opts.max_files);
            extract_v1_files_entries(files_val, opts, &mut collector)?;
            let total_files = NonZeroU64::new(collector.kept).ok_or(MetainfoError::NoFiles)?;
            let total_size = collector.total_size;
            let top_files = collector.into_sorted_vec();
            Ok((
                total_size,
                TorrentFilesLayout::MultiFile {
                    total_files,
                    top_files,
                },
            ))
        }
        _ => Err(MetainfoError::InvalidField("length/files")),
    }
}

fn validate_v1_layout_for_hybrid(
    info: &BValue<'_>,
    reject_invalid_utf8: bool,
) -> Result<(), MetainfoError> {
    let opts = ParseOptions {
        max_files: 0,
        reject_invalid_utf8,
        disable_bep47_padding_filter: true,
    };
    let _ = extract_v1_files(info, &opts)?;
    Ok(())
}

fn extract_v2_file_tree(
    info: &BValue<'_>,
    opts: &ParseOptions,
) -> Result<(u64, TorrentFilesLayout), MetainfoError> {
    let tree_val = info
        .dict_get(b"file tree")
        .ok_or(MetainfoError::MissingField("file tree"))?;
    let root_entries = tree_val.as_dict().ok_or(MetainfoError::InvalidFileTree)?;
    if root_entries.is_empty() || root_entries.iter().any(|(k, _)| k.is_empty()) {
        return Err(MetainfoError::InvalidFileTree);
    }

    let mut collector = FileCollector::new(opts.max_files);
    let mut path_segments: Vec<&[u8]> = Vec::new();
    for (name, child) in root_entries {
        path_segments.push(name);
        walk_v2_node(child, 1, &mut path_segments, opts, &mut collector)?;
        path_segments.pop();
    }

    let total_files = NonZeroU64::new(collector.kept).ok_or(MetainfoError::NoFiles)?;
    let total_size = collector.total_size;
    if total_files.get() == 1 && collector.first_depth == Some(1) {
        return Ok((total_size, TorrentFilesLayout::SingleFile));
    }
    let top_files = collector.into_sorted_vec();
    Ok((
        total_size,
        TorrentFilesLayout::MultiFile {
            total_files,
            top_files,
        },
    ))
}

fn walk_v2_node<'a>(
    node: &BValue<'a>,
    depth: usize,
    path_segments: &mut Vec<&'a [u8]>,
    opts: &ParseOptions,
    collector: &mut FileCollector,
) -> Result<(), MetainfoError> {
    if depth > MAX_FILE_TREE_DEPTH {
        return Err(MetainfoError::FileTreeDepthExceeded {
            max_depth: MAX_FILE_TREE_DEPTH,
        });
    }

    let entries = node.as_dict().ok_or(MetainfoError::InvalidFileTree)?;
    if entries.is_empty() {
        return Err(MetainfoError::InvalidFileTree);
    }

    if let Some((_, leaf_val)) = entries.iter().find(|(k, _)| k.is_empty()) {
        if entries.len() != 1 {
            return Err(MetainfoError::InvalidFileTree);
        }
        if leaf_val.as_dict().is_none() {
            return Err(MetainfoError::InvalidFileTree);
        }
        collector.count_scanned()?;

        let size_val = leaf_val
            .dict_get(b"length")
            .ok_or(MetainfoError::InvalidFileTree)?;
        let size = non_negative_u64(size_val, "file tree length")?;

        if let Some(pr_val) = leaf_val.dict_get(b"pieces root") {
            let pr_bytes = pr_val.as_bytes().ok_or(MetainfoError::InvalidFileTree)?;
            if pr_bytes.len() != 32 {
                return Err(MetainfoError::InvalidFileTree);
            }
        }

        let path = sanitize_file_path(path_segments.iter().copied(), opts.reject_invalid_utf8)?;
        if !opts.disable_bep47_padding_filter
            && (has_bep47_pad_attr(leaf_val) || is_bep47_padding_path(&path))
        {
            return Ok(());
        }
        collector.push_kept(path, size, depth)?;
        return Ok(());
    }

    for (name, child) in entries {
        path_segments.push(name);
        walk_v2_node(child, depth + 1, path_segments, opts, collector)?;
        path_segments.pop();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bencode::encode;

    fn sha1_dht(raw: &[u8]) -> DhtHash {
        DhtHash::new(Sha1::digest(raw).into())
    }

    fn sha256_dht(raw: &[u8]) -> (InfoHashV2, DhtHash) {
        let v2 = InfoHashV2::new(Sha256::digest(raw).into());
        let dht = v2.truncated_dht_hash();
        (v2, dht)
    }

    fn encode_bval(v: &BValue<'_>) -> Vec<u8> {
        let mut out = Vec::new();
        encode(v, &mut out).expect("valid bencode");
        out
    }

    fn v2_leaf(len: i64, with_pieces_root: bool, pad_attr: bool) -> BValue<'static> {
        let mut inner = vec![(b"length".as_slice(), BValue::Int(len))];
        if pad_attr {
            inner.push((b"attr", BValue::Bytes(b"p")));
        }
        if with_pieces_root {
            inner.push((b"pieces root", BValue::Bytes(&[0xaa; 32])));
        }
        BValue::Dict(vec![(b"", BValue::Dict(inner))])
    }

    #[test]
    fn hash_mismatch_fails_closed_before_bencode_decode() {
        // Completely malformed non-bencode bytes must fail with HashMismatch, not Bencode error.
        let garbage = b"\xff\x00not-bencode-at-all!!!";
        let wrong_hash = DhtHash::new([0x99; 20]);
        assert_eq!(
            parse_and_verify_info(wrong_hash, garbage, &ParseOptions::default()),
            Err(MetainfoError::HashMismatch)
        );

        // Valid v1 info verified against truncated SHA-256 must fail with HashMismatch.
        let v1_raw =
            b"d6:lengthi10e4:name8:test.bin12:piece lengthi16384e6:pieces20:01234567890123456789e";
        let (_, v2_dht) = sha256_dht(v1_raw);
        assert_eq!(
            parse_and_verify_info(v2_dht, v1_raw, &ParseOptions::default()),
            Err(MetainfoError::HashMismatch)
        );

        // Valid v2-only info verified against SHA-1 must fail with HashMismatch.
        let v2_info = encode_bval(&BValue::Dict(vec![
            (
                b"file tree",
                BValue::Dict(vec![(b"a.bin", v2_leaf(10, true, false))]),
            ),
            (b"meta version", BValue::Int(2)),
            (b"name", BValue::Bytes(b"a.bin")),
            (b"piece length", BValue::Int(16_384)),
        ]));
        let v1_dht = sha1_dht(&v2_info);
        assert_eq!(
            parse_and_verify_info(v1_dht, &v2_info, &ParseOptions::default()),
            Err(MetainfoError::HashMismatch)
        );
    }

    #[test]
    fn v1_single_and_multi_file_plus_bep47_padding_and_utf8_precedence() {
        let single_raw = encode_bval(&BValue::Dict(vec![
            (b"length", BValue::Int(4096)),
            (b"name", BValue::Bytes(b"fallback.bin")),
            (b"name.utf-8", BValue::Bytes(b"Wait... What?!.bin")),
            (b"piece length", BValue::Int(16_384)),
            (b"pieces", BValue::Bytes(&[0x11; 20])),
            (b"private", BValue::Int(1)),
            (b"source", BValue::Bytes(b"trackerA")),
        ]));
        let parsed =
            parse_and_verify_info(sha1_dht(&single_raw), &single_raw, &ParseOptions::default())
                .expect("valid v1 single");
        assert_eq!(
            parsed.info_hash,
            InfoHash::V1(InfoHashV1::new(*sha1_dht(&single_raw).as_bytes()))
        );
        assert_eq!(parsed.name, "Wait... What?!.bin");
        assert_eq!(parsed.total_size, 4096);
        assert_eq!(parsed.layout, TorrentFilesLayout::SingleFile);
        assert!(!parsed.layout.is_truncated());
        assert_eq!(parsed.layout.file_count(), 1);
        assert!(parsed.private);
        assert_eq!(parsed.source.as_deref(), Some("trackerA"));

        // Multi-file v1 with BEP 47 padding (attr: "p", .pad/, _____padding_file_) and path.utf-8 precedence.
        let multi_raw = encode_bval(&BValue::Dict(vec![
            (
                b"files",
                BValue::List(vec![
                    BValue::Dict(vec![
                        (b"attr", BValue::Bytes(b"p")),
                        (b"length", BValue::Int(500)),
                        (b"path", BValue::List(vec![BValue::Bytes(b"pad_attr.bin")])),
                    ]),
                    BValue::Dict(vec![
                        (b"length", BValue::Int(300)),
                        (
                            b"path",
                            BValue::List(vec![BValue::Bytes(b".pad"), BValue::Bytes(b"0")]),
                        ),
                    ]),
                    BValue::Dict(vec![
                        (b"length", BValue::Int(200)),
                        (
                            b"path",
                            BValue::List(vec![BValue::Bytes(b"_____padding_file_0_junk")]),
                        ),
                    ]),
                    BValue::Dict(vec![
                        (b"length", BValue::Int(1000)),
                        (b"path", BValue::List(vec![BValue::Bytes(b"legacy.txt")])),
                        (
                            b"path.utf-8",
                            BValue::List(vec![BValue::Bytes(b"dir"), BValue::Bytes(b"real.txt")]),
                        ),
                    ]),
                ]),
            ),
            (b"name", BValue::Bytes(b"Movie..2024")),
            (b"piece length", BValue::Int(16_384)),
            (b"pieces", BValue::Bytes(&[0x22; 40])),
        ]));
        let parsed =
            parse_and_verify_info(sha1_dht(&multi_raw), &multi_raw, &ParseOptions::default())
                .expect("valid v1 multi");
        assert_eq!(parsed.total_size, 1000);
        assert_eq!(
            parsed.layout,
            TorrentFilesLayout::MultiFile {
                total_files: NonZeroU64::new(1).unwrap(),
                top_files: vec![TorrentFile {
                    path: "dir/real.txt".to_owned(),
                    size: 1000,
                }],
            }
        );

        // When padding filter is disabled, all 4 files remain.
        let opts_no_filter = ParseOptions {
            disable_bep47_padding_filter: true,
            ..ParseOptions::default()
        };
        let unfiltered = parse_and_verify_info(sha1_dht(&multi_raw), &multi_raw, &opts_no_filter)
            .expect("unfiltered ok");
        assert_eq!(unfiltered.total_size, 2000);
        assert_eq!(unfiltered.layout.file_count(), 4);
    }

    #[test]
    fn v2_single_file_vs_subdir_and_nested_tree_and_bep47_padding() {
        // Depth-1 single file (+ BEP 47 padding) -> SingleFile
        let v2_single_raw = encode_bval(&BValue::Dict(vec![
            (
                b"file tree",
                BValue::Dict(vec![
                    (
                        b".pad",
                        BValue::Dict(vec![(b"0", v2_leaf(128, false, false))]),
                    ),
                    (b"movie.mkv", v2_leaf(50_000, true, false)),
                    (b"pad2.bin", v2_leaf(64, false, true)),
                ]),
            ),
            (b"meta version", BValue::Int(2)),
            (b"name", BValue::Bytes(b"movie.mkv")),
            (b"piece length", BValue::Int(16_384)),
        ]));
        let (v2_id, v2_dht) = sha256_dht(&v2_single_raw);
        let parsed = parse_and_verify_info(v2_dht, &v2_single_raw, &ParseOptions::default())
            .expect("v2 depth-1 single file");
        assert_eq!(parsed.info_hash, InfoHash::V2(v2_id));
        assert_eq!(parsed.total_size, 50_000);
        assert_eq!(parsed.layout, TorrentFilesLayout::SingleFile);

        // Single file nested inside a subdirectory -> MultiFile { total_files: 1, [dir/only.txt] }
        let v2_subdir_raw = encode_bval(&BValue::Dict(vec![
            (
                b"file tree",
                BValue::Dict(vec![(
                    b"dir",
                    BValue::Dict(vec![
                        (b"empty.txt", v2_leaf(0, false, false)), // 0-byte without pieces root is valid
                    ]),
                )]),
            ),
            (b"meta version", BValue::Int(2)),
            (b"name", BValue::Bytes(b"dir")),
            (b"piece length", BValue::Int(32_768)),
        ]));
        let (_, subdir_dht) = sha256_dht(&v2_subdir_raw);
        let parsed_sub =
            parse_and_verify_info(subdir_dht, &v2_subdir_raw, &ParseOptions::default())
                .expect("v2 subdir single file");
        assert_eq!(parsed_sub.total_size, 0);
        assert_eq!(
            parsed_sub.layout,
            TorrentFilesLayout::MultiFile {
                total_files: NonZeroU64::new(1).unwrap(),
                top_files: vec![TorrentFile {
                    path: "dir/empty.txt".to_owned(),
                    size: 0,
                }],
            }
        );
    }

    #[test]
    fn hybrid_torrent_verifies_via_either_v1_or_v2_dht_hash() {
        let hybrid_raw = encode_bval(&BValue::Dict(vec![
            (
                b"file tree",
                BValue::Dict(vec![(
                    b"sub",
                    BValue::Dict(vec![
                        (b"a.bin", v2_leaf(100, true, false)),
                        (b"b.bin", v2_leaf(200, true, false)),
                    ]),
                )]),
            ),
            (
                b"files",
                BValue::List(vec![
                    BValue::Dict(vec![
                        (b"length", BValue::Int(100)),
                        (
                            b"path",
                            BValue::List(vec![BValue::Bytes(b"sub"), BValue::Bytes(b"a.bin")]),
                        ),
                    ]),
                    BValue::Dict(vec![
                        (b"length", BValue::Int(200)),
                        (
                            b"path",
                            BValue::List(vec![BValue::Bytes(b"sub"), BValue::Bytes(b"b.bin")]),
                        ),
                    ]),
                ]),
            ),
            (b"meta version", BValue::Int(2)),
            (b"name", BValue::Bytes(b"sub")),
            (b"piece length", BValue::Int(16_384)),
            (b"pieces", BValue::Bytes(&[0x33; 20])),
        ]));

        let via_v1 =
            parse_and_verify_info(sha1_dht(&hybrid_raw), &hybrid_raw, &ParseOptions::default())
                .expect("hybrid via v1");
        let via_v2 = parse_and_verify_info(
            sha256_dht(&hybrid_raw).1,
            &hybrid_raw,
            &ParseOptions::default(),
        )
        .expect("hybrid via v2");
        assert_eq!(via_v1, via_v2);
        assert!(matches!(via_v1.info_hash, InfoHash::Hybrid { .. }));
        assert_eq!(via_v1.total_size, 300);

        // Hybrid with bogus pieces (not multiple of 20) fails closed.
        let bad_hybrid = encode_bval(&BValue::Dict(vec![
            (
                b"file tree",
                BValue::Dict(vec![(b"a.bin", v2_leaf(10, true, false))]),
            ),
            (b"length", BValue::Int(10)),
            (b"meta version", BValue::Int(2)),
            (b"name", BValue::Bytes(b"a.bin")),
            (b"piece length", BValue::Int(16_384)),
            (b"pieces", BValue::Bytes(b"short")),
        ]));
        assert_eq!(
            parse_and_verify_info(sha1_dht(&bad_hybrid), &bad_hybrid, &ParseOptions::default()),
            Err(MetainfoError::InvalidPieces)
        );
    }

    #[test]
    fn invalid_v2_file_tree_structures_fail_closed() {
        let invalid_cases: Vec<(BValue<'_>, MetainfoError)> = vec![
            // Empty file tree {}
            (
                BValue::Dict(vec![
                    (b"file tree", BValue::Dict(vec![])),
                    (b"meta version", BValue::Int(2)),
                    (b"name", BValue::Bytes(b"x")),
                    (b"piece length", BValue::Int(16_384)),
                ]),
                MetainfoError::InvalidFileTree,
            ),
            // Root "" key
            (
                BValue::Dict(vec![
                    (b"file tree", v2_leaf(10, true, false)),
                    (b"meta version", BValue::Int(2)),
                    (b"name", BValue::Bytes(b"x")),
                    (b"piece length", BValue::Int(16_384)),
                ]),
                MetainfoError::InvalidFileTree,
            ),
            // Mixed "" leaf and sibling directory key
            (
                BValue::Dict(vec![
                    (
                        b"file tree",
                        BValue::Dict(vec![(
                            b"mixed",
                            BValue::Dict(vec![
                                (b"", BValue::Dict(vec![(b"length", BValue::Int(10))])),
                                (b"child", v2_leaf(5, true, false)),
                            ]),
                        )]),
                    ),
                    (b"meta version", BValue::Int(2)),
                    (b"name", BValue::Bytes(b"x")),
                    (b"piece length", BValue::Int(16_384)),
                ]),
                MetainfoError::InvalidFileTree,
            ),
            // Empty subdirectory {}
            (
                BValue::Dict(vec![
                    (
                        b"file tree",
                        BValue::Dict(vec![(b"empty_dir", BValue::Dict(vec![]))]),
                    ),
                    (b"meta version", BValue::Int(2)),
                    (b"name", BValue::Bytes(b"x")),
                    (b"piece length", BValue::Int(16_384)),
                ]),
                MetainfoError::InvalidFileTree,
            ),
            // Invalid pieces root (not 32 bytes)
            (
                BValue::Dict(vec![
                    (
                        b"file tree",
                        BValue::Dict(vec![(
                            b"bad.bin",
                            BValue::Dict(vec![(
                                b"",
                                BValue::Dict(vec![
                                    (b"length", BValue::Int(10)),
                                    (b"pieces root", BValue::Bytes(b"short")),
                                ]),
                            )]),
                        )]),
                    ),
                    (b"meta version", BValue::Int(2)),
                    (b"name", BValue::Bytes(b"x")),
                    (b"piece length", BValue::Int(16_384)),
                ]),
                MetainfoError::InvalidFileTree,
            ),
            // Padding-only file tree yields NoFiles after filtering
            (
                BValue::Dict(vec![
                    (
                        b"file tree",
                        BValue::Dict(vec![(
                            b".pad",
                            BValue::Dict(vec![(b"0", v2_leaf(128, false, false))]),
                        )]),
                    ),
                    (b"meta version", BValue::Int(2)),
                    (b"name", BValue::Bytes(b"x")),
                    (b"piece length", BValue::Int(16_384)),
                ]),
                MetainfoError::NoFiles,
            ),
        ];

        for (bval, expected_err) in invalid_cases {
            let raw = encode_bval(&bval);
            let (_, dht) = sha256_dht(&raw);
            assert_eq!(
                parse_and_verify_info(dht, &raw, &ParseOptions::default()),
                Err(expected_err)
            );
        }
    }

    #[test]
    fn invalid_meta_version_piece_length_and_hybrid_v1_layout_fail_closed() {
        let invalid_cases: Vec<(BValue<'_>, MetainfoError)> = vec![
            // Unsupported meta version 3
            (
                BValue::Dict(vec![
                    (b"meta version", BValue::Int(3)),
                    (b"name", BValue::Bytes(b"x")),
                    (b"piece length", BValue::Int(16_384)),
                ]),
                MetainfoError::UnsupportedMetaVersion { version: 3 },
            ),
            // Non-power-of-two v2 piece length
            (
                BValue::Dict(vec![
                    (
                        b"file tree",
                        BValue::Dict(vec![(b"a", v2_leaf(10, true, false))]),
                    ),
                    (b"meta version", BValue::Int(2)),
                    (b"name", BValue::Bytes(b"x")),
                    (b"piece length", BValue::Int(24_576)),
                ]),
                MetainfoError::InvalidPieceLength,
            ),
            // v2 piece length < 16384
            (
                BValue::Dict(vec![
                    (
                        b"file tree",
                        BValue::Dict(vec![(b"a", v2_leaf(10, true, false))]),
                    ),
                    (b"meta version", BValue::Int(2)),
                    (b"name", BValue::Bytes(b"x")),
                    (b"piece length", BValue::Int(8192)),
                ]),
                MetainfoError::InvalidPieceLength,
            ),
            // Hybrid with valid pieces/file tree but missing v1 length/files
            (
                BValue::Dict(vec![
                    (
                        b"file tree",
                        BValue::Dict(vec![(b"a", v2_leaf(10, true, false))]),
                    ),
                    (b"meta version", BValue::Int(2)),
                    (b"name", BValue::Bytes(b"x")),
                    (b"piece length", BValue::Int(16_384)),
                    (b"pieces", BValue::Bytes(&[0x33; 20])),
                ]),
                MetainfoError::InvalidField("length/files"),
            ),
        ];

        for (bval, expected_err) in invalid_cases {
            let raw = encode_bval(&bval);
            let (_, dht) = sha256_dht(&raw);
            assert_eq!(
                parse_and_verify_info(dht, &raw, &ParseOptions::default()),
                Err(expected_err)
            );
        }
    }

    #[test]
    fn path_and_name_sanitization_utf8_and_duplicate_keys() {
        // Name sanitization
        assert_eq!(
            sanitize_torrent_name(b"Wait... What?!", true).as_deref(),
            Ok("Wait... What?!")
        );
        assert_eq!(
            sanitize_torrent_name(b"Movie..2024.mkv", true).as_deref(),
            Ok("Movie..2024.mkv")
        );
        for bad in [
            b"".as_slice(),
            b"   ",
            b"\0\0",
            b".",
            b"..",
            b".\0.",
            b"a/b",
            b"a\\b",
        ] {
            assert_eq!(
                sanitize_torrent_name(bad, false),
                Err(MetainfoError::UnsafePath)
            );
        }

        // File path NUL-before-traversal and separator splitting
        for bad_seg in [
            vec![b".\0.".as_slice()],
            vec![b"foo\\..\\bar".as_slice()],
            vec![b"foo/../bar".as_slice()],
            vec![b".".as_slice(), b"".as_slice()],
        ] {
            assert_eq!(
                sanitize_file_path(bad_seg, false),
                Err(MetainfoError::UnsafePath)
            );
        }
        assert_eq!(
            sanitize_file_path([b"a/\0./b\\c".as_slice(), b"file.txt"], true).as_deref(),
            Ok("a/b/c/file.txt")
        );

        // Strict vs lossy UTF-8
        assert_eq!(
            sanitize_torrent_name(b"bad\xffname", true),
            Err(MetainfoError::InvalidUtf8)
        );
        assert_eq!(
            sanitize_torrent_name(b"bad\xffname", false).as_deref(),
            Ok("bad\u{FFFD}name")
        );

        // Duplicate keys inside nested info/file tree rejected even if hash matches!
        let dup_raw = b"d9:file treed1:ad0:d6:lengthi1eee1:ad0:d6:lengthi2eeee12:meta versioni2e4:name1:x12:piece lengthi16384ee";
        let (_, dup_dht) = sha256_dht(dup_raw);
        assert_eq!(
            parse_and_verify_info(dup_dht, dup_raw, &ParseOptions::default()),
            Err(MetainfoError::Bencode(BencodeError::DuplicateKey))
        );
    }

    #[test]
    fn total_size_overflow_rejected() {
        let overflow_raw = encode_bval(&BValue::Dict(vec![
            (
                b"files",
                BValue::List(vec![
                    BValue::Dict(vec![
                        (b"length", BValue::Int(i64::MAX)),
                        (b"path", BValue::List(vec![BValue::Bytes(b"a")])),
                    ]),
                    BValue::Dict(vec![
                        (b"length", BValue::Int(i64::MAX)),
                        (b"path", BValue::List(vec![BValue::Bytes(b"b")])),
                    ]),
                    BValue::Dict(vec![
                        (b"length", BValue::Int(2)),
                        (b"path", BValue::List(vec![BValue::Bytes(b"c")])),
                    ]),
                ]),
            ),
            (b"name", BValue::Bytes(b"overflow")),
            (b"piece length", BValue::Int(16_384)),
            (b"pieces", BValue::Bytes(&[0x11; 20])),
        ]));
        assert_eq!(
            parse_and_verify_info(
                sha1_dht(&overflow_raw),
                &overflow_raw,
                &ParseOptions::default()
            ),
            Err(MetainfoError::SizeOverflow)
        );
    }

    #[test]
    fn max_files_boundaries_and_tie_break() {
        // max_files boundaries (0, N-1, N, N+1) and size DESC, path ASC tie-break
        let files_raw = encode_bval(&BValue::Dict(vec![
            (
                b"files",
                BValue::List(vec![
                    BValue::Dict(vec![
                        (b"length", BValue::Int(10)),
                        (b"path", BValue::List(vec![BValue::Bytes(b"z.txt")])),
                    ]),
                    BValue::Dict(vec![
                        (b"length", BValue::Int(20)),
                        (b"path", BValue::List(vec![BValue::Bytes(b"b.txt")])),
                    ]),
                    BValue::Dict(vec![
                        (b"length", BValue::Int(20)),
                        (b"path", BValue::List(vec![BValue::Bytes(b"a.txt")])),
                    ]),
                ]),
            ),
            (b"name", BValue::Bytes(b"cap")),
            (b"piece length", BValue::Int(16_384)),
            (b"pieces", BValue::Bytes(&[0x11; 20])),
        ]));
        let dht = sha1_dht(&files_raw);
        let p0 = parse_and_verify_info(
            dht,
            &files_raw,
            &ParseOptions {
                max_files: 0,
                ..ParseOptions::default()
            },
        )
        .expect("max_files=0 ok");
        assert!(p0.layout.is_truncated());
        assert_eq!(p0.layout.file_count(), 3);
        assert_eq!(
            p0.layout,
            TorrentFilesLayout::MultiFile {
                total_files: NonZeroU64::new(3).unwrap(),
                top_files: vec![],
            }
        );

        let p2 = parse_and_verify_info(
            dht,
            &files_raw,
            &ParseOptions {
                max_files: 2,
                ..ParseOptions::default()
            },
        )
        .expect("max_files=2 ok");
        assert!(p2.layout.is_truncated());
        assert_eq!(
            p2.layout,
            TorrentFilesLayout::MultiFile {
                total_files: NonZeroU64::new(3).unwrap(),
                top_files: vec![
                    TorrentFile {
                        path: "a.txt".to_owned(),
                        size: 20
                    },
                    TorrentFile {
                        path: "b.txt".to_owned(),
                        size: 20
                    },
                ],
            }
        );

        for max_files in [3usize, 4] {
            let pn = parse_and_verify_info(
                dht,
                &files_raw,
                &ParseOptions {
                    max_files,
                    ..ParseOptions::default()
                },
            )
            .expect("max_files >= N ok");
            assert!(!pn.layout.is_truncated());
            assert_eq!(pn.layout.file_count(), 3);
        }
    }

    #[test]
    fn file_tree_depth_64_reachable_and_65_rejected() {
        // Verify MAX_FILE_TREE_DEPTH (64) is reachable under METAINFO_BENCODE_LIMITS, and 65 fails cleanly.
        let build_deep_v2 = |depth: usize| -> Vec<u8> {
            let mut node = v2_leaf(10, true, false);
            for _ in 1..depth {
                node = BValue::Dict(vec![(b"d", node)]);
            }
            encode_bval(&BValue::Dict(vec![
                (b"file tree", BValue::Dict(vec![(b"root", node)])),
                (b"meta version", BValue::Int(2)),
                (b"name", BValue::Bytes(b"deep")),
                (b"piece length", BValue::Int(16_384)),
            ]))
        };

        let raw_64 = build_deep_v2(MAX_FILE_TREE_DEPTH);
        assert!(
            parse_and_verify_info(sha256_dht(&raw_64).1, &raw_64, &ParseOptions::default()).is_ok()
        );

        let raw_65 = build_deep_v2(MAX_FILE_TREE_DEPTH + 1);
        assert_eq!(
            parse_and_verify_info(sha256_dht(&raw_65).1, &raw_65, &ParseOptions::default()),
            Err(MetainfoError::FileTreeDepthExceeded {
                max_depth: MAX_FILE_TREE_DEPTH,
            })
        );
    }
}
