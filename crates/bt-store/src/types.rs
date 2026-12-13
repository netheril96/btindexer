//! Core domain types, validated record builders, fixed-width codecs, backoff math,
//! and bounded zstd compression for `bt-store`.

use std::fmt;
use std::io::{self, Read as _};
use std::num::NonZeroU64;
use std::ops::{BitOr, BitOrAssign};

use bt_config::BackoffPolicy;
use bt_protocol::infohash::InfoHash;
use bt_protocol::metadata_proto::{decode_torrent_files, encode_torrent_files};
use bt_protocol::metainfo::{ParsedTorrent, TorrentFile, TorrentFilesLayout};

use crate::error::StoreError;

/// Hard upper bound on decompressed `TorrentFiles` protobuf payload size (`16 MiB`).
pub const MAX_DECOMPRESSED_FILES_BYTES: usize = 16 * 1024 * 1024;

/// Maximum zstd window-log exponent permitted during `files_zstd` decompression (`2^24 = 16 MiB`).
pub const ZSTD_WINDOW_LOG_MAX: u32 = 24;

/// Fixed big-endian encoded byte length of [`SwarmStats`].
pub const SWARM_STATS_ENCODED_LEN: usize = 24;

/// Fixed big-endian encoded byte length of [`TriageRecord`].
pub const TRIAGE_RECORD_ENCODED_LEN: usize = 10;

const ZSTD_COMPRESSION_LEVEL: i32 = 3;
const SECS_PER_DAY: u64 = 86_400;
const MAX_SQLITE_INT: u64 = i64::MAX as u64;

/// Validated 64-bit permanent torrent row identifier (`1..=i64::MAX`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TorrentId(NonZeroU64);

impl TorrentId {
    /// Validates and wraps a `u64` identifier within `1..=i64::MAX`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::IntegerRange`] if `id == 0` or `id > i64::MAX as u64`.
    pub fn try_from_u64(id: u64) -> Result<Self, StoreError> {
        let Some(nz) = NonZeroU64::new(id) else {
            return Err(StoreError::IntegerRange {
                field: "torrent_id",
                value: id.to_string(),
            });
        };
        if id > MAX_SQLITE_INT {
            return Err(StoreError::IntegerRange {
                field: "torrent_id",
                value: id.to_string(),
            });
        }
        Ok(Self(nz))
    }

    /// Validates and wraps a signed SQLite `i64` identifier within `1..=i64::MAX`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::IntegerRange`] if `id <= 0`.
    pub fn try_from_i64(id: i64) -> Result<Self, StoreError> {
        if id <= 0 {
            return Err(StoreError::IntegerRange {
                field: "torrent_id",
                value: id.to_string(),
            });
        }
        let u = u64::try_from(id).map_err(|_| StoreError::IntegerRange {
            field: "torrent_id",
            value: id.to_string(),
        })?;
        Self::try_from_u64(u)
    }

    /// Returns the inner identifier as `u64` (`>= 1`).
    #[must_use]
    pub const fn get(&self) -> u64 {
        self.0.get()
    }

    /// Returns the inner identifier as a positive SQLite `i64`.
    #[must_use]
    pub const fn as_i64(&self) -> i64 {
        // Invariant: `try_from_u64` / `try_from_i64` guarantees `1..=i64::MAX`.
        #[allow(clippy::cast_possible_wrap)]
        {
            self.0.get() as i64
        }
    }

    /// Encodes this identifier as 8 big-endian bytes for Fjall storage.
    #[must_use]
    pub const fn to_be_bytes(&self) -> [u8; 8] {
        self.0.get().to_be_bytes()
    }

    /// Decodes an 8-byte big-endian [`TorrentId`], rejecting `0` or values `> i64::MAX`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::IntegerRange`] if the decoded value is outside `1..=i64::MAX`.
    pub fn from_be_bytes(bytes: [u8; 8]) -> Result<Self, StoreError> {
        Self::try_from_u64(u64::from_be_bytes(bytes))
    }
}

impl fmt::Display for TorrentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl TryFrom<u64> for TorrentId {
    type Error = StoreError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        Self::try_from_u64(value)
    }
}

impl TryFrom<i64> for TorrentId {
    type Error = StoreError;

    fn try_from(value: i64) -> Result<Self, Self::Error> {
        Self::try_from_i64(value)
    }
}

impl From<TorrentId> for u64 {
    fn from(id: TorrentId) -> Self {
        id.get()
    }
}

impl From<TorrentId> for i64 {
    fn from(id: TorrentId) -> Self {
        id.as_i64()
    }
}

/// Bitflag metadata describing a stored torrent's attributes and file layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TorrentFlags(u32);

impl TorrentFlags {
    /// Torrent carries BEP 27 `private = 1`.
    pub const PRIVATE: Self = Self(1 << 0);
    /// Stored `files_zstd` retains only a top-N subset (`top_files.len() < file_count`).
    pub const FILES_TRUNCATED: Self = Self(1 << 1);
    /// Torrent carries both v1 and v2 info-hashes.
    pub const IS_HYBRID: Self = Self(1 << 2);
    /// Torrent is a single-file torrent (`file_count == 1`, `files_zstd == None`).
    pub const IS_SINGLE_FILE: Self = Self(1 << 3);
    /// File list is unknown (e.g. `no_info` import; `file_count == 0`, `files_zstd == None`).
    pub const FILES_UNKNOWN: Self = Self(1 << 4);
    /// Bitmask of all defined flag bits (`0x1F`).
    pub const KNOWN_MASK: u32 = Self::PRIVATE.0
        | Self::FILES_TRUNCATED.0
        | Self::IS_HYBRID.0
        | Self::IS_SINGLE_FILE.0
        | Self::FILES_UNKNOWN.0;

    /// Returns an empty flag set (`0`).
    #[must_use]
    pub const fn empty() -> Self {
        Self(0)
    }

    /// Validates raw persisted flag bits, failing closed on any unknown bit outside [`Self::KNOWN_MASK`].
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::CorruptRow`] if any bit outside [`Self::KNOWN_MASK`] is set.
    pub fn from_bits(bits: u32) -> Result<Self, StoreError> {
        if bits & !Self::KNOWN_MASK != 0 {
            return Err(StoreError::CorruptRow(format!(
                "unknown torrent flag bits: {bits:#010x}"
            )));
        }
        Ok(Self(bits))
    }

    /// Returns the raw `u32` bitmask.
    #[must_use]
    pub const fn bits(self) -> u32 {
        self.0
    }

    /// Returns `true` if all bits in `other` are set in `self`.
    #[must_use]
    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    /// Returns the bitwise union of `self` and `other`.
    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// Returns `true` if [`Self::PRIVATE`] is set.
    #[must_use]
    pub const fn is_private(self) -> bool {
        self.contains(Self::PRIVATE)
    }

    /// Returns `true` if [`Self::FILES_TRUNCATED`] is set.
    #[must_use]
    pub const fn is_files_truncated(self) -> bool {
        self.contains(Self::FILES_TRUNCATED)
    }

    /// Returns `true` if [`Self::IS_HYBRID`] is set.
    #[must_use]
    pub const fn is_hybrid(self) -> bool {
        self.contains(Self::IS_HYBRID)
    }

    /// Returns `true` if [`Self::IS_SINGLE_FILE`] is set.
    #[must_use]
    pub const fn is_single_file(self) -> bool {
        self.contains(Self::IS_SINGLE_FILE)
    }

    /// Returns `true` if [`Self::FILES_UNKNOWN`] is set.
    #[must_use]
    pub const fn is_files_unknown(self) -> bool {
        self.contains(Self::FILES_UNKNOWN)
    }
}

impl BitOr for TorrentFlags {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self::Output {
        self.union(rhs)
    }
}

impl BitOrAssign for TorrentFlags {
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

/// File layout variants accepted when constructing a [`NewTorrentRecord`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredFilesLayout {
    /// Single-file torrent whose size is stored in `total_size` (`file_count = 1`, `files_zstd = None`).
    SingleFile,
    /// Multi-file torrent with total file count and capped `top_files`.
    ///
    /// When `top_files` is empty (for instance when `max_files == 0`), [`TorrentFlags::FILES_TRUNCATED`]
    /// is set and `files_zstd` remains `None`.
    MultiFile {
        /// Total non-padding file count before capping.
        total_files: NonZeroU64,
        /// Top largest files retained for indexing and inspection.
        top_files: Vec<TorrentFile>,
    },
    /// File list unknown (for example, external `no_info` import; `file_count = 0`, `files_zstd = None`).
    Unknown,
}

impl From<TorrentFilesLayout> for StoredFilesLayout {
    fn from(layout: TorrentFilesLayout) -> Self {
        match layout {
            TorrentFilesLayout::SingleFile => Self::SingleFile,
            TorrentFilesLayout::MultiFile {
                total_files,
                top_files,
            } => Self::MultiFile {
                total_files,
                top_files,
            },
        }
    }
}

/// Validated input record ready for persistence into SQLite and Fjall.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewTorrentRecord {
    info_hash: InfoHash,
    name: String,
    total_size: u64,
    file_count: u64,
    source: Option<String>,
    flags: TorrentFlags,
    discovered_at: u64,
    discovery_peers: u32,
    top_files: Option<Vec<TorrentFile>>,
}

impl NewTorrentRecord {
    /// Constructs and validates a [`NewTorrentRecord`] ("parse, don't validate").
    ///
    /// # Errors
    ///
    /// Returns:
    /// - [`StoreError::InvalidRecord`] if `name` is empty/whitespace-only or contains NUL bytes,
    ///   if `source` contains NUL bytes, or if `MultiFile::top_files.len() > total_files`.
    /// - [`StoreError::IntegerRange`] if `total_size`, `file_count`, or `discovered_at` exceeds
    ///   `i64::MAX`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        info_hash: InfoHash,
        name: String,
        total_size: u64,
        layout: StoredFilesLayout,
        private: bool,
        source: Option<String>,
        discovered_at: u64,
        discovery_peers: u32,
    ) -> Result<Self, StoreError> {
        if name.contains('\0') {
            return Err(StoreError::InvalidRecord(
                "torrent name must not contain NUL bytes",
            ));
        }
        if name.trim().is_empty() {
            return Err(StoreError::InvalidRecord(
                "torrent name must not be empty or whitespace-only",
            ));
        }
        if let Some(ref src) = source
            && src.contains('\0')
        {
            return Err(StoreError::InvalidRecord(
                "torrent source must not contain NUL bytes",
            ));
        }

        validate_sqlite_u64("total_size", total_size)?;
        validate_sqlite_u64("discovered_at", discovered_at)?;

        let mut flags = TorrentFlags::empty();
        if private {
            flags |= TorrentFlags::PRIVATE;
        }
        if matches!(info_hash, InfoHash::Hybrid { .. }) {
            flags |= TorrentFlags::IS_HYBRID;
        }

        let (file_count, top_files) = match layout {
            StoredFilesLayout::SingleFile => {
                flags |= TorrentFlags::IS_SINGLE_FILE;
                (1_u64, None)
            }
            StoredFilesLayout::MultiFile {
                total_files,
                top_files,
            } => {
                let count = total_files.get();
                validate_sqlite_u64("file_count", count)?;
                if (top_files.len() as u64) > count {
                    return Err(StoreError::InvalidRecord(
                        "multi-file top_files length exceeds total_files",
                    ));
                }
                if (top_files.len() as u64) < count {
                    flags |= TorrentFlags::FILES_TRUNCATED;
                }
                let retained = if top_files.is_empty() {
                    None
                } else {
                    Some(top_files)
                };
                (count, retained)
            }
            StoredFilesLayout::Unknown => {
                flags |= TorrentFlags::FILES_UNKNOWN;
                (0_u64, None)
            }
        };

        Ok(Self {
            info_hash,
            name,
            total_size,
            file_count,
            source,
            flags,
            discovered_at,
            discovery_peers,
            top_files,
        })
    }

    /// Converts a verified [`ParsedTorrent`] from `bt-protocol` into a validated [`NewTorrentRecord`].
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::InvalidRecord`] or [`StoreError::IntegerRange`] if any field fails
    /// storage validation bounds.
    pub fn from_parsed_torrent(
        parsed: &ParsedTorrent,
        discovered_at: u64,
        discovery_peers: u32,
    ) -> Result<Self, StoreError> {
        let layout = match &parsed.layout {
            TorrentFilesLayout::SingleFile => StoredFilesLayout::SingleFile,
            TorrentFilesLayout::MultiFile {
                total_files,
                top_files,
            } => StoredFilesLayout::MultiFile {
                total_files: *total_files,
                top_files: top_files.clone(),
            },
        };
        Self::new(
            parsed.info_hash,
            parsed.name.clone(),
            parsed.total_size,
            layout,
            parsed.private,
            parsed.source.clone(),
            discovered_at,
            discovery_peers,
        )
    }

    /// Returns the torrent's canonical v1, v2, or hybrid info-hash.
    #[must_use]
    pub const fn info_hash(&self) -> InfoHash {
        self.info_hash
    }

    /// Returns the validated non-empty torrent name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns total payload size in bytes (`<= i64::MAX`).
    #[must_use]
    pub const fn total_size(&self) -> u64 {
        self.total_size
    }

    /// Returns total file count (`0` for `Unknown`, `1` for `SingleFile`, `>= 1` for `MultiFile`).
    #[must_use]
    pub const fn file_count(&self) -> u64 {
        self.file_count
    }

    /// Returns the optional BEP 27 `source` string.
    #[must_use]
    pub fn source(&self) -> Option<&str> {
        self.source.as_deref()
    }

    /// Returns the derived [`TorrentFlags`].
    #[must_use]
    pub const fn flags(&self) -> TorrentFlags {
        self.flags
    }

    /// Returns the discovery timestamp (Unix seconds, `<= i64::MAX`).
    #[must_use]
    pub const fn discovered_at(&self) -> u64 {
        self.discovered_at
    }

    /// Returns the initial discovery peer count.
    #[must_use]
    pub const fn discovery_peers(&self) -> u32 {
        self.discovery_peers
    }

    /// Returns the slice of files to encode and compress into `files_zstd`, or `None` when
    /// `files_zstd` should be stored as SQL `NULL` (`SingleFile`, `Unknown`, or empty `top_files`).
    #[must_use]
    pub fn files_to_compress(&self) -> Option<&[TorrentFile]> {
        self.top_files.as_deref()
    }
}

fn validate_sqlite_u64(field: &'static str, value: u64) -> Result<(), StoreError> {
    if value > MAX_SQLITE_INT {
        return Err(StoreError::IntegerRange {
            field,
            value: value.to_string(),
        });
    }
    Ok(())
}

/// Raw row streamed from SQLite during linear scans without eagerly decompressing `files_zstd`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawScannedRow {
    /// Permanent SQLite row ID.
    pub id: TorrentId,
    /// Verified v1, v2, or hybrid info-hash.
    pub info_hash: InfoHash,
    /// Torrent display name.
    pub name: String,
    /// Total byte size across non-padding files.
    pub total_size: u64,
    /// Total non-padding file count (`0` when [`TorrentFlags::FILES_UNKNOWN`] is set).
    pub file_count: u64,
    /// Optional BEP 27 `source` string.
    pub source: Option<String>,
    /// Validated row flags.
    pub flags: TorrentFlags,
    /// Discovery Unix timestamp (seconds).
    pub discovered_at: u64,
    /// Raw zstd-compressed `TorrentFiles` protobuf payload, if present.
    pub files_zstd: Option<Vec<u8>>,
}

impl RawScannedRow {
    /// Decompresses and decodes `files_zstd` if present, returning an empty vector when `None`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Decompression`], [`StoreError::DecompressedTooLarge`], or
    /// [`StoreError::MetadataProto`] if `files_zstd` is corrupt or exceeds safety bounds.
    pub fn decompress_files(&self) -> Result<Vec<TorrentFile>, StoreError> {
        match self.files_zstd.as_deref() {
            Some(bytes) => decompress_files(bytes),
            None => Ok(Vec::new()),
        }
    }
}

/// Full hydrated torrent metadata returned by point lookups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredTorrent {
    /// Permanent SQLite row ID.
    pub id: TorrentId,
    /// Verified v1, v2, or hybrid info-hash.
    pub info_hash: InfoHash,
    /// Torrent display name.
    pub name: String,
    /// Total byte size across non-padding files.
    pub total_size: u64,
    /// Total non-padding file count (`0` when [`TorrentFlags::FILES_UNKNOWN`] is set).
    pub file_count: u64,
    /// Optional BEP 27 `source` string.
    pub source: Option<String>,
    /// Validated row flags.
    pub flags: TorrentFlags,
    /// Discovery Unix timestamp (seconds).
    pub discovered_at: u64,
    /// Decompressed file entries (empty for single-file, unknown-files, or `max_files == 0`).
    pub files: Vec<TorrentFile>,
}

/// Encodes `files` as `TorrentFiles` protobuf and compresses with zstd level 3.
///
/// # Errors
///
/// Returns [`StoreError::Compression`] if zstd compression fails.
pub fn compress_files(files: &[TorrentFile]) -> Result<Vec<u8>, StoreError> {
    let proto = encode_torrent_files(files);
    zstd::bulk::compress(&proto, ZSTD_COMPRESSION_LEVEL).map_err(StoreError::Compression)
}

/// Decompresses `files_zstd` with bounded memory and window size, then decodes `TorrentFiles` protobuf.
///
/// Enforces:
/// - non-empty input,
/// - `window_log_max(ZSTD_WINDOW_LOG_MAX)` (`16 MiB` maximum back-reference window),
/// - hard output ceiling of [`MAX_DECOMPRESSED_FILES_BYTES`] (`16 MiB`),
/// - single zstd frame with zero unconsumed trailing bytes.
///
/// # Errors
///
/// Returns [`StoreError::Decompression`] on empty input, corrupt frames, oversized window-log
/// headers, or trailing garbage/extra frames; [`StoreError::DecompressedTooLarge`] if output
/// exceeds [`MAX_DECOMPRESSED_FILES_BYTES`]; or [`StoreError::MetadataProto`] on invalid protobuf.
pub fn decompress_files(files_zstd: &[u8]) -> Result<Vec<TorrentFile>, StoreError> {
    if files_zstd.is_empty() {
        return Err(StoreError::Decompression(
            "empty files_zstd payload".to_owned(),
        ));
    }

    let cursor = io::Cursor::new(files_zstd);
    let mut decoder = zstd::stream::read::Decoder::with_buffer(cursor)
        .map_err(|err| StoreError::Decompression(err.to_string()))?
        .single_frame();
    decoder
        .window_log_max(ZSTD_WINDOW_LOG_MAX)
        .map_err(|err| StoreError::Decompression(err.to_string()))?;

    let mut decompressed = Vec::new();
    let limit = (MAX_DECOMPRESSED_FILES_BYTES + 1) as u64;
    (&mut decoder)
        .take(limit)
        .read_to_end(&mut decompressed)
        .map_err(|err| StoreError::Decompression(err.to_string()))?;

    if decompressed.len() > MAX_DECOMPRESSED_FILES_BYTES {
        return Err(StoreError::DecompressedTooLarge {
            max_bytes: MAX_DECOMPRESSED_FILES_BYTES,
        });
    }

    let consumed = decoder.finish().position();
    if consumed != files_zstd.len() as u64 {
        return Err(StoreError::Decompression(format!(
            "trailing unconsumed bytes after zstd frame: consumed {consumed} of {} bytes",
            files_zstd.len()
        )));
    }

    Ok(decode_torrent_files(&decompressed)?)
}

/// Fixed-width (24-byte big-endian) swarm discovery and passive activity statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SwarmStats {
    /// Unix timestamp (seconds) of the most recent observation.
    pub last_seen_at: u64,
    /// Number of unique peers observed at initial discovery.
    pub discovery_peers: u32,
    /// Cumulative passive DHT hit count.
    pub passive_hits_total: u64,
    /// Time-decayed recent activity score in milli-hits (`1` passive hit = `1000`).
    pub recent_activity_milli: u32,
}

impl SwarmStats {
    /// Encodes this [`SwarmStats`] into 24 big-endian bytes.
    #[must_use]
    pub const fn encode(&self) -> [u8; SWARM_STATS_ENCODED_LEN] {
        let mut out = [0u8; SWARM_STATS_ENCODED_LEN];
        let last_seen = self.last_seen_at.to_be_bytes();
        let peers = self.discovery_peers.to_be_bytes();
        let hits = self.passive_hits_total.to_be_bytes();
        let activity = self.recent_activity_milli.to_be_bytes();

        out[0] = last_seen[0];
        out[1] = last_seen[1];
        out[2] = last_seen[2];
        out[3] = last_seen[3];
        out[4] = last_seen[4];
        out[5] = last_seen[5];
        out[6] = last_seen[6];
        out[7] = last_seen[7];

        out[8] = peers[0];
        out[9] = peers[1];
        out[10] = peers[2];
        out[11] = peers[3];

        out[12] = hits[0];
        out[13] = hits[1];
        out[14] = hits[2];
        out[15] = hits[3];
        out[16] = hits[4];
        out[17] = hits[5];
        out[18] = hits[6];
        out[19] = hits[7];

        out[20] = activity[0];
        out[21] = activity[1];
        out[22] = activity[2];
        out[23] = activity[3];
        out
    }

    /// Decodes a 24-byte big-endian [`SwarmStats`] record.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::DerivedCorrupt`] if `bytes.len() != 24`.
    pub fn decode(bytes: &[u8]) -> Result<Self, StoreError> {
        let Ok(buf) = <[u8; SWARM_STATS_ENCODED_LEN]>::try_from(bytes) else {
            return Err(StoreError::DerivedCorrupt(format!(
                "invalid swarm_stats length: expected {SWARM_STATS_ENCODED_LEN}, got {}",
                bytes.len()
            )));
        };
        let last_seen_at = u64::from_be_bytes([
            buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
        ]);
        let discovery_peers = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
        let passive_hits_total = u64::from_be_bytes([
            buf[12], buf[13], buf[14], buf[15], buf[16], buf[17], buf[18], buf[19],
        ]);
        let recent_activity_milli = u32::from_be_bytes([buf[20], buf[21], buf[22], buf[23]]);

        Ok(Self {
            last_seen_at,
            discovery_peers,
            passive_hits_total,
            recent_activity_milli,
        })
    }
}

/// Applies a 24-hour half-life integer decay to `recent_activity_milli` from `last_seen_at` to `now_unix`.
///
/// Backward wall-clock jumps (`now_unix < last_seen_at`) yield `elapsed = 0` (no decay).
/// Elapsed intervals of 32 days or more return `0` cleanly without shift overflow.
#[must_use]
pub const fn decay_activity(recent_activity_milli: u32, last_seen_at: u64, now_unix: u64) -> u32 {
    let elapsed = now_unix.saturating_sub(last_seen_at);
    let whole_days = elapsed / SECS_PER_DAY;
    if whole_days >= 32 {
        return 0;
    }
    let rem = elapsed % SECS_PER_DAY;
    // Guarded by `whole_days < 32`, so shift count is in `0..32`.
    #[allow(clippy::cast_possible_truncation)]
    let halved = recent_activity_milli >> (whole_days as u32);
    // `rem < SECS_PER_DAY`, so `(halved as u64) * rem / (2 * SECS_PER_DAY) < halved <= u32::MAX`.
    #[allow(clippy::cast_possible_truncation, clippy::cast_lossless)]
    let linear_drop = ((halved as u64) * rem / (2 * SECS_PER_DAY)) as u32;
    halved.saturating_sub(linear_drop)
}

/// Merges a passive hit delta into optional committed [`SwarmStats`] at `delta_last_seen_at`.
///
/// Decays prior `recent_activity_milli` to `delta_last_seen_at`, saturating-adds
/// `hits.saturating_mul(1000)`, saturating-adds `passive_hits_total`, and advances `last_seen_at`
/// monotonically via `.max(delta_last_seen_at)`.
#[must_use]
pub fn apply_passive_delta(
    prev: Option<SwarmStats>,
    hits: u32,
    delta_last_seen_at: u64,
) -> SwarmStats {
    let base = prev.unwrap_or_default();
    let decayed = decay_activity(
        base.recent_activity_milli,
        base.last_seen_at,
        delta_last_seen_at,
    );
    let added_milli = hits.saturating_mul(1_000);
    SwarmStats {
        last_seen_at: base.last_seen_at.max(delta_last_seen_at),
        discovery_peers: base.discovery_peers,
        passive_hits_total: base.passive_hits_total.saturating_add(u64::from(hits)),
        recent_activity_milli: decayed.saturating_add(added_milli),
    }
}

/// Fixed-width (10-byte big-endian) durable triage state stored in Fjall `triage_state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriageRecord {
    /// Failed metadata fetch cooling down until `next_retry_at`.
    Failed {
        /// Number of failed fetch attempts so far (`0..=255`).
        retry_count: u8,
        /// Unix timestamp (seconds) after which a retry is eligible.
        next_retry_at: u64,
    },
    /// Permanently banned hash (e.g., rejected by configured content filters).
    Banned {
        /// Unix timestamp (seconds) when the hash was banned.
        banned_at: u64,
    },
}

impl TriageRecord {
    const STATUS_FAILED: u8 = 0;
    const STATUS_BANNED: u8 = 1;

    /// Encodes this [`TriageRecord`] into 10 big-endian bytes.
    #[must_use]
    pub const fn encode(&self) -> [u8; TRIAGE_RECORD_ENCODED_LEN] {
        let (status, retry_count, ts) = match *self {
            Self::Failed {
                retry_count,
                next_retry_at,
            } => (Self::STATUS_FAILED, retry_count, next_retry_at),
            Self::Banned { banned_at } => (Self::STATUS_BANNED, 0, banned_at),
        };
        let ts_bytes = ts.to_be_bytes();
        [
            status,
            retry_count,
            ts_bytes[0],
            ts_bytes[1],
            ts_bytes[2],
            ts_bytes[3],
            ts_bytes[4],
            ts_bytes[5],
            ts_bytes[6],
            ts_bytes[7],
        ]
    }

    /// Decodes a 10-byte big-endian [`TriageRecord`], rejecting invalid lengths, unknown status
    /// bytes, or `Banned` records with non-zero `retry_count`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::DerivedCorrupt`] if `bytes` violates the 10-byte format invariants.
    pub fn decode(bytes: &[u8]) -> Result<Self, StoreError> {
        let Ok([status, retry_count, b0, b1, b2, b3, b4, b5, b6, b7]) =
            <[u8; TRIAGE_RECORD_ENCODED_LEN]>::try_from(bytes)
        else {
            return Err(StoreError::DerivedCorrupt(format!(
                "invalid triage_state length: expected {TRIAGE_RECORD_ENCODED_LEN}, got {}",
                bytes.len()
            )));
        };
        let ts = u64::from_be_bytes([b0, b1, b2, b3, b4, b5, b6, b7]);
        match status {
            Self::STATUS_FAILED => Ok(Self::Failed {
                retry_count,
                next_retry_at: ts,
            }),
            Self::STATUS_BANNED => {
                if retry_count != 0 {
                    return Err(StoreError::DerivedCorrupt(format!(
                        "corrupt banned triage record: expected retry_count == 0, got {retry_count}"
                    )));
                }
                Ok(Self::Banned { banned_at: ts })
            }
            other => Err(StoreError::DerivedCorrupt(format!(
                "unknown triage_state status byte: {other}"
            ))),
        }
    }
}

/// Computes `(next_retries, next_retry_at)` from a validated [`BackoffPolicy`].
///
/// Caps `next_retries` at `min(policy.max_retries(), u8::MAX)`. Uses `max_delay` once
/// `next_retries >= policy.max_retries()`, or clamps non-finite / overflowing exponential delays
/// cleanly to `max_delay`.
#[must_use]
pub fn compute_next_retry(policy: &BackoffPolicy, prior_retries: u8, now_unix: u64) -> (u8, u64) {
    let max_retries_u32 = policy.max_retries().get();
    let max_retries_u8 = u8::try_from(max_retries_u32).unwrap_or(u8::MAX);
    let next_retries = prior_retries.saturating_add(1).min(max_retries_u8);

    let max_delay_secs = policy.max_delay().as_secs();
    let delay_secs = if u32::from(next_retries) >= max_retries_u32 {
        max_delay_secs
    } else {
        let initial_secs = policy.initial_delay().as_secs();
        let exponent = i32::from(next_retries.saturating_sub(1));
        #[allow(
            clippy::cast_precision_loss,
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss
        )]
        {
            let scaled = (initial_secs as f64) * policy.multiplier().get().powi(exponent);
            if !scaled.is_finite() || scaled < 0.0 || scaled >= max_delay_secs as f64 {
                max_delay_secs
            } else {
                (scaled as u64).min(max_delay_secs)
            }
        }
    };

    (next_retries, now_unix.saturating_add(delay_secs))
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::num::NonZeroU32;
    use std::time::Duration;

    use bt_config::BackoffMultiplier;
    use bt_protocol::infohash::{InfoHashV1, InfoHashV2};

    use super::*;

    fn sample_v1() -> InfoHash {
        InfoHash::V1(InfoHashV1::new([0x11; 20]))
    }

    fn sample_hybrid() -> InfoHash {
        InfoHash::Hybrid {
            v1: InfoHashV1::new([0x11; 20]),
            v2: InfoHashV2::new([0x22; 32]),
        }
    }

    fn sample_backoff(
        initial_secs: u64,
        max_secs: u64,
        multiplier: f64,
        max_retries: u32,
    ) -> BackoffPolicy {
        BackoffPolicy::new(
            Duration::from_secs(initial_secs),
            Duration::from_secs(max_secs),
            BackoffMultiplier::new(multiplier, "multiplier").expect("valid multiplier"),
            NonZeroU32::new(max_retries).expect("non-zero max_retries"),
        )
        .expect("valid backoff policy")
    }

    #[test]
    fn torrent_id_enforces_positive_i64_bounds_and_be_codec() {
        assert!(matches!(
            TorrentId::try_from_u64(0),
            Err(StoreError::IntegerRange {
                field: "torrent_id",
                ..
            })
        ));
        assert!(matches!(
            TorrentId::try_from_u64((i64::MAX as u64) + 1),
            Err(StoreError::IntegerRange {
                field: "torrent_id",
                ..
            })
        ));
        assert!(matches!(
            TorrentId::try_from_u64(u64::MAX),
            Err(StoreError::IntegerRange {
                field: "torrent_id",
                ..
            })
        ));
        assert!(matches!(
            TorrentId::try_from_i64(0),
            Err(StoreError::IntegerRange {
                field: "torrent_id",
                ..
            })
        ));
        assert!(matches!(
            TorrentId::try_from_i64(-1),
            Err(StoreError::IntegerRange {
                field: "torrent_id",
                ..
            })
        ));
        assert!(matches!(
            TorrentId::try_from_i64(i64::MIN),
            Err(StoreError::IntegerRange {
                field: "torrent_id",
                ..
            })
        ));
        assert!(matches!(
            TorrentId::from_be_bytes(0_u64.to_be_bytes()),
            Err(StoreError::IntegerRange {
                field: "torrent_id",
                ..
            })
        ));
        assert!(matches!(
            TorrentId::from_be_bytes(((i64::MAX as u64) + 1).to_be_bytes()),
            Err(StoreError::IntegerRange {
                field: "torrent_id",
                ..
            })
        ));

        for raw in [1_i64, 42, i64::MAX] {
            let from_i = TorrentId::try_from_i64(raw).expect("valid i64");
            let from_u = TorrentId::try_from_u64(raw.cast_unsigned()).expect("valid u64");
            assert_eq!(from_i, from_u);
            assert_eq!(from_i.get(), raw.cast_unsigned());
            assert_eq!(from_i.as_i64(), raw);
            assert_eq!(
                TorrentId::from_be_bytes(from_i.to_be_bytes()).expect("roundtrip be"),
                from_i
            );
        }
    }

    #[test]
    fn torrent_flags_bitmask_and_unknown_bit_rejection() {
        assert_eq!(TorrentFlags::KNOWN_MASK, 0x1F);
        let all = TorrentFlags::from_bits(TorrentFlags::KNOWN_MASK).expect("known bits");
        assert!(all.is_private());
        assert!(all.is_files_truncated());
        assert!(all.is_hybrid());
        assert!(all.is_single_file());
        assert!(all.is_files_unknown());

        for bad_bit in [1_u32 << 5, 1_u32 << 31, u32::MAX] {
            assert!(
                matches!(
                    TorrentFlags::from_bits(bad_bit),
                    Err(StoreError::CorruptRow(_))
                ),
                "expected CorruptRow for bits {bad_bit:#x}"
            );
        }
    }

    #[test]
    fn new_torrent_record_rejects_invalid_strings() {
        // Empty, whitespace-only, and NUL names fail fast.
        for bad_name in ["", "   ", "\t\n ", "abc\0def"] {
            assert!(
                matches!(
                    NewTorrentRecord::new(
                        sample_v1(),
                        bad_name.to_owned(),
                        1024,
                        StoredFilesLayout::SingleFile,
                        false,
                        None,
                        100,
                        1,
                    ),
                    Err(StoreError::InvalidRecord(_))
                ),
                "expected InvalidRecord for name {bad_name:?}"
            );
        }

        // NUL in source fails fast.
        assert!(matches!(
            NewTorrentRecord::new(
                sample_v1(),
                "ok.bin".to_owned(),
                1024,
                StoredFilesLayout::SingleFile,
                false,
                Some("bad\0src".to_owned()),
                100,
                1,
            ),
            Err(StoreError::InvalidRecord(_))
        ));
    }

    #[test]
    fn new_torrent_record_rejects_out_of_range_integers_and_top_files() {
        let over_i64 = (i64::MAX as u64) + 1;
        assert!(matches!(
            NewTorrentRecord::new(
                sample_v1(),
                "ok.bin".to_owned(),
                over_i64,
                StoredFilesLayout::SingleFile,
                false,
                None,
                100,
                1,
            ),
            Err(StoreError::IntegerRange {
                field: "total_size",
                ..
            })
        ));
        assert!(matches!(
            NewTorrentRecord::new(
                sample_v1(),
                "ok.bin".to_owned(),
                100,
                StoredFilesLayout::SingleFile,
                false,
                None,
                over_i64,
                1,
            ),
            Err(StoreError::IntegerRange {
                field: "discovered_at",
                ..
            })
        ));
        assert!(matches!(
            NewTorrentRecord::new(
                sample_v1(),
                "ok.bin".to_owned(),
                100,
                StoredFilesLayout::MultiFile {
                    total_files: NonZeroU64::new(over_i64).expect("non-zero"),
                    top_files: Vec::new(),
                },
                false,
                None,
                100,
                1,
            ),
            Err(StoreError::IntegerRange {
                field: "file_count",
                ..
            })
        ));

        // top_files exceeding total_files fails fast.
        assert!(matches!(
            NewTorrentRecord::new(
                sample_v1(),
                "ok".to_owned(),
                100,
                StoredFilesLayout::MultiFile {
                    total_files: NonZeroU64::new(1).expect("non-zero"),
                    top_files: vec![
                        TorrentFile {
                            path: "a".to_owned(),
                            size: 50,
                        },
                        TorrentFile {
                            path: "b".to_owned(),
                            size: 50,
                        },
                    ],
                },
                false,
                None,
                100,
                1,
            ),
            Err(StoreError::InvalidRecord(_))
        ));
    }

    #[test]
    fn new_torrent_record_derives_flags_and_files_to_compress() {
        // MultiFile with max_files == 0 (empty top_files) sets FILES_TRUNCATED and files_to_compress == None.
        let zero_capped = NewTorrentRecord::new(
            sample_hybrid(),
            "Archive".to_owned(),
            4096,
            StoredFilesLayout::MultiFile {
                total_files: NonZeroU64::new(3).expect("non-zero"),
                top_files: Vec::new(),
            },
            true,
            Some("tracker".to_owned()),
            1_700_000_000,
            7,
        )
        .expect("valid zero-capped multifile");
        assert_eq!(zero_capped.file_count(), 3);
        assert!(zero_capped.flags().is_private());
        assert!(zero_capped.flags().is_hybrid());
        assert!(zero_capped.flags().is_files_truncated());
        assert!(!zero_capped.flags().is_single_file());
        assert!(!zero_capped.flags().is_files_unknown());
        assert!(zero_capped.files_to_compress().is_none());

        // SingleFile and Unknown leave files_to_compress == None.
        let single = NewTorrentRecord::new(
            sample_v1(),
            "single.iso".to_owned(),
            i64::MAX as u64,
            StoredFilesLayout::SingleFile,
            false,
            None,
            i64::MAX as u64,
            0,
        )
        .expect("valid single");
        assert_eq!(single.file_count(), 1);
        assert!(single.flags().is_single_file());
        assert!(single.files_to_compress().is_none());

        let unknown = NewTorrentRecord::new(
            sample_v1(),
            "no_info".to_owned(),
            0,
            StoredFilesLayout::Unknown,
            false,
            None,
            0,
            0,
        )
        .expect("valid unknown");
        assert_eq!(unknown.file_count(), 0);
        assert!(unknown.flags().is_files_unknown());
        assert!(unknown.files_to_compress().is_none());

        // from_parsed_torrent preserves MultiFile top_files when non-empty.
        let parsed = ParsedTorrent {
            info_hash: sample_v1(),
            name: "Show".to_owned(),
            total_size: 300,
            layout: TorrentFilesLayout::MultiFile {
                total_files: NonZeroU64::new(2).expect("non-zero"),
                top_files: vec![
                    TorrentFile {
                        path: "ep1.mkv".to_owned(),
                        size: 200,
                    },
                    TorrentFile {
                        path: "ep2.mkv".to_owned(),
                        size: 100,
                    },
                ],
            },
            private: false,
            source: None,
        };
        let from_parsed = NewTorrentRecord::from_parsed_torrent(&parsed, 123, 4).expect("valid");
        assert_eq!(from_parsed.file_count(), 2);
        assert!(!from_parsed.flags().is_files_truncated());
        assert_eq!(
            from_parsed.files_to_compress().map(<[TorrentFile]>::len),
            Some(2)
        );
        assert_eq!(from_parsed.discovery_peers(), 4);
    }

    #[test]
    fn swarm_stats_codec_decay_and_passive_delta() {
        let stats = SwarmStats {
            last_seen_at: 1_700_000_123,
            discovery_peers: 42,
            passive_hits_total: 9_876_543_210,
            recent_activity_milli: 123_456,
        };
        let encoded = stats.encode();
        assert_eq!(encoded.len(), 24);
        assert_eq!(SwarmStats::decode(&encoded).expect("valid"), stats);

        for bad_len in [0_usize, 23, 25] {
            let bytes = vec![0_u8; bad_len];
            assert!(matches!(
                SwarmStats::decode(&bytes),
                Err(StoreError::DerivedCorrupt(_))
            ));
        }

        // 24h half-life and mid-day linear interpolation.
        assert_eq!(decay_activity(1_000, 1_000, 1_000), 1_000);
        assert_eq!(decay_activity(1_000, 1_000, 1_000 + 43_200), 750);
        assert_eq!(decay_activity(1_000, 1_000, 1_000 + 86_400), 500);
        assert_eq!(decay_activity(1_000, 1_000, 1_000 + 2 * 86_400), 250);
        assert_eq!(decay_activity(u32::MAX, 1_000, 1_000 + 31 * 86_400), 1);

        // whole_days == 32 and u64::MAX shift-overflow guard.
        assert_eq!(decay_activity(u32::MAX, 0, 32 * 86_400), 0);
        assert_eq!(decay_activity(u32::MAX, 0, u64::MAX), 0);

        // Backward wall-clock jump: no decay and monotonic last_seen_at.
        assert_eq!(decay_activity(1_000, 5_000, 4_000), 1_000);
        let backward = apply_passive_delta(Some(stats), 2, 1_700_000_000);
        assert_eq!(backward.last_seen_at, 1_700_000_123);
        assert_eq!(backward.discovery_peers, 42);
        assert_eq!(backward.passive_hits_total, 9_876_543_212);
        assert_eq!(backward.recent_activity_milli, 125_456);

        // hits == u32::MAX saturates without overflowing.
        let saturated = apply_passive_delta(Some(stats), u32::MAX, 1_700_000_123);
        assert_eq!(saturated.recent_activity_milli, u32::MAX);
        assert_eq!(
            saturated.passive_hits_total,
            9_876_543_210 + u64::from(u32::MAX)
        );
    }

    #[test]
    fn triage_record_10b_codec_and_validation() {
        let failed = TriageRecord::Failed {
            retry_count: 5,
            next_retry_at: 1_700_000_999,
        };
        assert_eq!(
            TriageRecord::decode(&failed.encode()).expect("valid"),
            failed
        );

        let banned = TriageRecord::Banned {
            banned_at: 1_700_001_234,
        };
        assert_eq!(
            TriageRecord::decode(&banned.encode()).expect("valid"),
            banned
        );

        // status == 1 (Banned) with retry_count != 0 is rejected.
        let mut corrupt_banned = banned.encode();
        corrupt_banned[1] = 1;
        assert!(matches!(
            TriageRecord::decode(&corrupt_banned),
            Err(StoreError::DerivedCorrupt(_))
        ));

        // Unknown status byte rejected.
        let mut unknown_status = failed.encode();
        unknown_status[0] = 2;
        assert!(matches!(
            TriageRecord::decode(&unknown_status),
            Err(StoreError::DerivedCorrupt(_))
        ));

        // Wrong lengths rejected.
        for bad_len in [0_usize, 9, 11] {
            let bytes = vec![0_u8; bad_len];
            assert!(matches!(
                TriageRecord::decode(&bytes),
                Err(StoreError::DerivedCorrupt(_))
            ));
        }
    }

    #[test]
    fn compute_next_retry_exponential_caps_and_f64_infinity_clamp() {
        let policy = sample_backoff(60, 3_600, 2.0, 5);
        assert_eq!(compute_next_retry(&policy, 0, 1_000), (1, 1_060));
        assert_eq!(compute_next_retry(&policy, 1, 1_000), (2, 1_120));
        assert_eq!(compute_next_retry(&policy, 2, 1_000), (3, 1_240));
        assert_eq!(compute_next_retry(&policy, 3, 1_000), (4, 1_480));
        assert_eq!(compute_next_retry(&policy, 4, 1_000), (5, 4_600));
        assert_eq!(compute_next_retry(&policy, 5, 1_000), (5, 4_600));

        // max_retries > 255 caps retry_count at u8::MAX and clamps f64::INFINITY to max_delay.
        let huge = sample_backoff(10, 7_200, 100.0, 1_000);
        assert_eq!(compute_next_retry(&huge, 254, 500), (255, 7_700));
        assert_eq!(compute_next_retry(&huge, 255, 500), (255, 7_700));
    }

    #[test]
    fn compress_and_decompress_files_round_trip_and_adversarial_frames() {
        let files = vec![
            TorrentFile {
                path: "Season 01/合集_01.mkv".to_owned(),
                size: 1_500_000_000,
            },
            TorrentFile {
                path: "Season 01/subs.srt".to_owned(),
                size: 42_000,
            },
        ];
        let compressed = compress_files(&files).expect("compress succeeds");
        assert_eq!(decompress_files(&compressed).expect("roundtrip"), files);

        // Empty and corrupt zstd payloads fail closed.
        assert!(matches!(
            decompress_files(&[]),
            Err(StoreError::Decompression(_))
        ));
        assert!(matches!(
            decompress_files(b"not-valid-zstd-frame"),
            Err(StoreError::Decompression(_))
        ));

        // Trailing garbage bytes after a valid zstd frame are strictly rejected.
        let mut with_garbage = compressed.clone();
        with_garbage.extend_from_slice(b"trailing-garbage");
        assert!(matches!(
            decompress_files(&with_garbage),
            Err(StoreError::Decompression(_))
        ));

        // Concatenated second valid zstd frame is also rejected as trailing bytes.
        let mut two_frames = compressed.clone();
        two_frames.extend_from_slice(&compressed);
        assert!(matches!(
            decompress_files(&two_frames),
            Err(StoreError::Decompression(_))
        ));

        // 16 MiB + 1 zstd bomb is rejected with DecompressedTooLarge.
        let bomb_payload = vec![0_u8; MAX_DECOMPRESSED_FILES_BYTES + 1];
        let bomb_zstd = zstd::bulk::compress(&bomb_payload, 1).expect("compress bomb");
        assert!(matches!(
            decompress_files(&bomb_zstd),
            Err(StoreError::DecompressedTooLarge {
                max_bytes: MAX_DECOMPRESSED_FILES_BYTES
            })
        ));

        // Oversized window_log > 24 frame is rejected with Decompression.
        let mut oversized_window_zstd = Vec::new();
        {
            let mut enc = zstd::stream::write::Encoder::new(&mut oversized_window_zstd, 1)
                .expect("encoder init");
            enc.window_log(25).expect("window_log 25");
            let proto = encode_torrent_files(&files);
            enc.write_all(&proto).expect("write proto");
            enc.finish().expect("finish frame");
        }
        assert!(matches!(
            decompress_files(&oversized_window_zstd),
            Err(StoreError::Decompression(_))
        ));

        // Valid zstd frame containing malformed protobuf returns MetadataProto error.
        let bad_proto_zstd = zstd::bulk::compress(b"\x08\x80", 1).expect("compress bad proto");
        assert!(matches!(
            decompress_files(&bad_proto_zstd),
            Err(StoreError::MetadataProto(_))
        ));

        // RawScannedRow::decompress_files handles both None and Some.
        let empty_row = RawScannedRow {
            id: TorrentId::try_from_u64(1).expect("id 1"),
            info_hash: sample_v1(),
            name: "single".to_owned(),
            total_size: 100,
            file_count: 1,
            source: None,
            flags: TorrentFlags::IS_SINGLE_FILE,
            discovered_at: 100,
            files_zstd: None,
        };
        assert_eq!(empty_row.decompress_files().expect("none"), Vec::new());
        let with_files_row = RawScannedRow {
            files_zstd: Some(compressed),
            ..empty_row
        };
        assert_eq!(with_files_row.decompress_files().expect("some"), files);
    }
}
