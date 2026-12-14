//! Permanent append-only SQLite WAL metadata store and non-blocking read-only WAL reader.

use std::collections::HashSet;
use std::fs;
use std::io;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bt_config::{SqliteConfigResolved, SqliteSynchronous};
use bt_protocol::id::DhtHash;
use bt_protocol::infohash::{InfoHash, InfoHashV1, InfoHashV2};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags, OptionalExtension, Row, TransactionBehavior, params};

use crate::error::StoreError;
use crate::types::{NewTorrentRecord, RawScannedRow, StoredTorrent, TorrentFlags, TorrentId};

/// Current `PRAGMA user_version` for the permanent `metadata.db` SQLite schema.
pub const CURRENT_SCHEMA_VERSION: i32 = 1;

const BUSY_TIMEOUT: Duration = Duration::from_millis(5_000);

const CREATE_TORRENTS_TABLE_SQL: &str = "
CREATE TABLE IF NOT EXISTS torrents (
    id            INTEGER PRIMARY KEY,
    v1_hash       BLOB,
    v2_hash       BLOB,
    name          TEXT NOT NULL,
    total_size    INTEGER NOT NULL CHECK (total_size >= 0),
    file_count    INTEGER NOT NULL CHECK (file_count >= 0),
    source        TEXT,
    flags         INTEGER NOT NULL,
    discovered_at INTEGER NOT NULL CHECK (discovered_at >= 0),
    files_zstd    BLOB,
    CHECK (
        (v1_hash IS NOT NULL OR v2_hash IS NOT NULL)
        AND (v1_hash IS NULL OR length(v1_hash) = 20)
        AND (v2_hash IS NULL OR length(v2_hash) = 32)
        AND length(name) > 0
    )
);
";

const INSERT_TORRENT_SQL: &str = "
INSERT INTO torrents (
    v1_hash, v2_hash, name, total_size, file_count, source, flags, discovered_at, files_zstd
) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
";

const SELECT_BY_ID_SQL: &str = "
SELECT id, v1_hash, v2_hash, name, total_size, file_count, source, flags, discovered_at, files_zstd
FROM torrents
WHERE id = ?1
";

const SCAN_CHUNK_SQL: &str = "
SELECT id, v1_hash, v2_hash, name, total_size, file_count, source, flags, discovered_at, files_zstd
FROM torrents
WHERE id > ?1
ORDER BY id ASC
LIMIT ?2
";

/// Summary statistics for the permanent SQLite metadata catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetadataDbStats {
    /// Highest persisted [`TorrentId`] (`0` when the table is empty).
    pub max_id: u64,
    /// Total number of rows in `torrents`.
    pub torrent_count: u64,
    /// Main SQLite database file size on disk in bytes.
    pub db_size_bytes: u64,
}

/// Checkpoint counters returned by `PRAGMA wal_checkpoint(PASSIVE)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalCheckpointStats {
    /// Non-zero if another connection blocked checkpointing all WAL frames.
    pub busy: u64,
    /// Total number of frames currently in the WAL file.
    pub log_frames: u64,
    /// Total number of frames successfully checkpointed into the main DB.
    pub checkpointed_frames: u64,
}

/// Pre-validated and pre-compressed torrent record ready for atomic SQLite insertion.
///
/// Enforces that `files_zstd.is_some()` matches `record.files_to_compress().is_some()` so
/// compression is always performed outside SQLite write transactions without risking layout drift.
#[derive(Debug, Clone, Copy)]
pub struct PreparedAppend<'a> {
    record: &'a NewTorrentRecord,
    files_zstd: Option<&'a [u8]>,
}

impl<'a> PreparedAppend<'a> {
    /// Pairs a validated [`NewTorrentRecord`] with its optional pre-compressed `files_zstd` blob.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::InvalidRecord`] if `files_zstd.is_some()` does not match
    /// `record.files_to_compress().is_some()`.
    pub fn new(
        record: &'a NewTorrentRecord,
        files_zstd: Option<&'a [u8]>,
    ) -> Result<Self, StoreError> {
        if matches!(files_zstd, Some([])) {
            return Err(StoreError::InvalidRecord(
                "PreparedAppend files_zstd must not be empty when Some",
            ));
        }
        let expects_blob = record.files_to_compress().is_some();
        if expects_blob != files_zstd.is_some() {
            return Err(StoreError::InvalidRecord(
                "PreparedAppend files_zstd presence must match record layout",
            ));
        }
        Ok(Self { record, files_zstd })
    }

    /// Returns the underlying validated record.
    #[must_use]
    pub const fn record(&self) -> &'a NewTorrentRecord {
        self.record
    }

    /// Returns the optional pre-compressed `files_zstd` slice.
    #[must_use]
    pub const fn files_zstd(&self) -> Option<&'a [u8]> {
        self.files_zstd
    }
}

/// Read-write permanent SQLite WAL metadata store (`metadata.db`).
#[derive(Debug)]
pub struct SqliteMetadataStore {
    conn: Connection,
    path: PathBuf,
}

impl SqliteMetadataStore {
    /// Opens or atomically initializes the permanent SQLite WAL metadata store at `path`.
    ///
    /// Configures `PRAGMA page_size` before `PRAGMA journal_mode = WAL` so fresh databases adopt
    /// `cfg.page_size`. Exhaustively matches `PRAGMA user_version`, initializing `0 -> 1` in a
    /// single `BEGIN IMMEDIATE` transaction and failing fast on any version other than `0` or `1`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::InvalidPath`] if `path` is empty, lacks a file name, or is a directory;
    /// [`StoreError::UnsupportedSchemaVersion`] if `user_version` is not `0` or `1`; or
    /// [`StoreError::Sqlite`] / [`StoreError::Io`] on underlying storage errors.
    pub fn open(path: &Path, cfg: &SqliteConfigResolved) -> Result<Self, StoreError> {
        validate_rw_db_path(path)?;
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }

        let mut conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(BUSY_TIMEOUT)?;

        // Check `user_version` BEFORE issuing any write PRAGMAs so incompatible DBs stay untouched.
        let version: i32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
        match version {
            0 => {
                // `page_size` MUST be applied before `journal_mode = WAL` on fresh databases.
                configure_wal_pragmas(&conn, cfg, true)?;
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let tx_version: i32 =
                    tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
                match tx_version {
                    0 => {
                        tx.execute_batch(CREATE_TORRENTS_TABLE_SQL)?;
                        tx.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION)?;
                        tx.commit()?;
                    }
                    CURRENT_SCHEMA_VERSION => {
                        tx.commit()?;
                    }
                    other => {
                        return Err(StoreError::UnsupportedSchemaVersion {
                            found: other,
                            supported: CURRENT_SCHEMA_VERSION,
                        });
                    }
                }
            }
            CURRENT_SCHEMA_VERSION => {
                configure_wal_pragmas(&conn, cfg, false)?;
            }
            other => {
                return Err(StoreError::UnsupportedSchemaVersion {
                    found: other,
                    supported: CURRENT_SCHEMA_VERSION,
                });
            }
        }

        Ok(Self {
            conn,
            path: path.to_path_buf(),
        })
    }

    /// Atomically appends `prepared` rows in a single `BEGIN IMMEDIATE` transaction and returns
    /// their assigned [`TorrentId`]s in order.
    ///
    /// Empty slices return `Ok(Vec::new())` immediately without opening a transaction.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::IntegerRange`] if any integer field exceeds `i64::MAX` or an assigned
    /// `rowid` is invalid, or [`StoreError::Sqlite`] on constraint/storage failure.
    pub fn append_batch(
        &mut self,
        prepared: &[PreparedAppend<'_>],
    ) -> Result<Vec<TorrentId>, StoreError> {
        if prepared.is_empty() {
            return Ok(Vec::new());
        }

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut ids = Vec::with_capacity(prepared.len());
        {
            let mut stmt = tx.prepare_cached(INSERT_TORRENT_SQL)?;
            for item in prepared {
                let rec = item.record();
                let v1_bytes = rec
                    .info_hash()
                    .v1()
                    .map(bt_protocol::infohash::InfoHashV1::into_bytes);
                let v2_bytes = rec
                    .info_hash()
                    .v2()
                    .map(bt_protocol::infohash::InfoHashV2::into_bytes);
                let total_size = to_sqlite_nonneg_i64("total_size", rec.total_size())?;
                let file_count = to_sqlite_nonneg_i64("file_count", rec.file_count())?;
                let flags = i64::from(rec.flags().bits());
                let discovered_at = to_sqlite_nonneg_i64("discovered_at", rec.discovered_at())?;

                stmt.execute(params![
                    v1_bytes.as_ref().map(<[u8; 20]>::as_slice),
                    v2_bytes.as_ref().map(<[u8; 32]>::as_slice),
                    rec.name(),
                    total_size,
                    file_count,
                    rec.source(),
                    flags,
                    discovered_at,
                    item.files_zstd(),
                ])?;
                let rowid = tx.last_insert_rowid();
                ids.push(TorrentId::try_from_i64(rowid)?);
            }
        }
        tx.commit()?;
        Ok(ids)
    }

    /// Returns the highest persisted [`TorrentId`] value, or `0` when the table is empty.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::IntegerRange`] if `MAX(id)` is non-positive, or [`StoreError::Sqlite`]
    /// on query failure.
    pub fn max_id(&self) -> Result<u64, StoreError> {
        query_max_id(&self.conn)
    }

    /// Opens an independent read-only WAL [`SqliteMetadataReader`] against this database path.
    ///
    /// # Errors
    ///
    /// Returns any error produced by [`SqliteMetadataReader::open_readonly`].
    pub fn open_reader(&self) -> Result<SqliteMetadataReader, StoreError> {
        SqliteMetadataReader::open_readonly(&self.path)
    }

    /// Runs `PRAGMA wal_checkpoint(PASSIVE)` to fold committed WAL frames back into the main DB.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Sqlite`] or [`StoreError::IntegerRange`] if the checkpoint fails or
    /// returns negative counters.
    pub fn wal_checkpoint_passive(&self) -> Result<WalCheckpointStats, StoreError> {
        let (busy_raw, log_raw, checkpointed_raw): (i64, i64, i64) =
            self.conn
                .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?;
        Ok(WalCheckpointStats {
            busy: from_sqlite_nonneg_i64("wal_checkpoint.busy", busy_raw)?,
            log_frames: from_sqlite_nonneg_i64("wal_checkpoint.log", log_raw)?,
            checkpointed_frames: from_sqlite_nonneg_i64(
                "wal_checkpoint.checkpointed",
                checkpointed_raw,
            )?,
        })
    }

    /// Returns the filesystem path of the SQLite database file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Sequentially scans `id, v1_hash, v2_hash` from `torrents` and returns the set of active
    /// [`DhtHash`] keys needed for duplicate suppression.
    ///
    /// When `min_v1_exclusive` is `Some(bound)`, v1-only rows with `v1_hash <= bound` are skipped
    /// (allowing zero-RAM resumes when prior rows precede the cursor), while all `v1_hash >
    /// bound`, all `v2_hash`, and both `DhtHash` entries of every hybrid row are retained.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::CorruptRow`] if any row has invalid `v1_hash`/`v2_hash` length,
    /// non-blob hash columns, or both hashes `NULL`; [`StoreError::IntegerRange`] if `id` is
    /// invalid; or [`StoreError::Sqlite`] on query failure.
    pub fn scan_dht_hashes_after(
        &self,
        min_v1_exclusive: Option<InfoHashV1>,
    ) -> Result<HashSet<DhtHash>, StoreError> {
        let mut stmt = self
            .conn
            .prepare_cached("SELECT id, v1_hash, v2_hash FROM torrents")?;
        let mut rows = stmt.query([])?;
        let mut hashes = HashSet::new();

        while let Some(row) = rows.next()? {
            let id = TorrentId::try_from_i64(row.get(0)?)?;
            let v1_raw = value_ref_optional_blob(id, "v1_hash", row.get_ref(1)?)?;
            let v2_raw = value_ref_optional_blob(id, "v2_hash", row.get_ref(2)?)?;
            match parse_optional_v1_v2(id, v1_raw, v2_raw)? {
                (Some(v1), None) => {
                    if let Some(bound) = min_v1_exclusive
                        && v1.as_bytes() <= bound.as_bytes()
                    {
                        continue;
                    }
                    hashes.insert(v1.to_dht_hash());
                }
                (None, Some(v2)) => {
                    hashes.insert(v2.truncated_dht_hash());
                }
                (Some(v1), Some(v2)) => {
                    hashes.insert(v1.to_dht_hash());
                    hashes.insert(v2.truncated_dht_hash());
                }
                (None, None) => {
                    return Err(StoreError::CorruptRow(format!(
                        "row {id} has neither v1_hash nor v2_hash"
                    )));
                }
            }
        }

        Ok(hashes)
    }
}

/// Independent, non-blocking read-only SQLite WAL reader (`SQLITE_OPEN_READ_ONLY`).
#[derive(Debug)]
pub struct SqliteMetadataReader {
    conn: Connection,
    path: PathBuf,
}

impl SqliteMetadataReader {
    /// Opens an existing `metadata.db` strictly read-only without creating any files.
    ///
    /// Requires `PRAGMA user_version == 1`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::InvalidPath`] if `path` is empty, lacks a file name, or is a directory;
    /// [`StoreError::NotFound`] if `path` does not exist; [`StoreError::UnsupportedSchemaVersion`]
    /// if `user_version != 1`; or [`StoreError::Sqlite`] / [`StoreError::Io`] on underlying errors.
    pub fn open_readonly(path: &Path) -> Result<Self, StoreError> {
        if path.as_os_str().is_empty() || path.file_name().is_none() {
            return Err(StoreError::InvalidPath(path.to_path_buf()));
        }
        match fs::metadata(path) {
            Ok(meta) => {
                if meta.is_dir() {
                    return Err(StoreError::InvalidPath(path.to_path_buf()));
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return Err(StoreError::NotFound(path.to_path_buf()));
            }
            Err(err) => return Err(StoreError::Io(err)),
        }

        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        conn.pragma_update(None, "query_only", "ON")?;

        let version: i32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version != CURRENT_SCHEMA_VERSION {
            return Err(StoreError::UnsupportedSchemaVersion {
                found: version,
                supported: CURRENT_SCHEMA_VERSION,
            });
        }

        Ok(Self {
            conn,
            path: path.to_path_buf(),
        })
    }

    /// Fetches and hydrates a single torrent by [`TorrentId`], decompressing `files_zstd` if present.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::CorruptRow`], [`StoreError::IntegerRange`], [`StoreError::Decompression`],
    /// [`StoreError::DecompressedTooLarge`], [`StoreError::MetadataProto`], or [`StoreError::Sqlite`].
    pub fn get_by_id(&self, id: TorrentId) -> Result<Option<StoredTorrent>, StoreError> {
        let mut stmt = self.conn.prepare_cached(SELECT_BY_ID_SQL)?;
        let row_opt = stmt
            .query_row([id.as_i64()], |row| Ok(extract_raw_columns(row)))
            .optional()?;
        match row_opt {
            None => Ok(None),
            Some(raw_res) => {
                let raw = validate_raw_columns(raw_res?)?;
                let files = raw.decompress_files()?;
                Ok(Some(StoredTorrent {
                    id: raw.id,
                    info_hash: raw.info_hash,
                    name: raw.name,
                    total_size: raw.total_size,
                    file_count: raw.file_count,
                    source: raw.source,
                    flags: raw.flags,
                    discovered_at: raw.discovered_at,
                    files,
                }))
            }
        }
    }

    /// Streams up to `limit` rows with `id > after_id` in ascending `id` order without
    /// decompressing `files_zstd`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::IntegerRange`] if `limit > i64::MAX` or numeric columns are negative,
    /// [`StoreError::CorruptRow`] if any scanned row violates flag or hash invariants, or
    /// [`StoreError::Sqlite`] on query failure.
    pub fn scan_chunk(
        &self,
        after_id: Option<TorrentId>,
        limit: NonZeroUsize,
    ) -> Result<Vec<RawScannedRow>, StoreError> {
        let limit_i64 = i64::try_from(limit.get()).map_err(|_| StoreError::IntegerRange {
            field: "limit",
            value: limit.get().to_string(),
        })?;
        let after_i64 = after_id.map_or(0_i64, |id| id.as_i64());

        let mut stmt = self.conn.prepare_cached(SCAN_CHUNK_SQL)?;
        let mut rows = stmt.query(params![after_i64, limit_i64])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let cols = extract_raw_columns(row)?;
            out.push(validate_raw_columns(cols)?);
        }
        Ok(out)
    }

    /// Returns the highest persisted [`TorrentId`] value, or `0` when empty.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::IntegerRange`] or [`StoreError::Sqlite`] on invalid/failed reads.
    pub fn max_id(&self) -> Result<u64, StoreError> {
        query_max_id(&self.conn)
    }

    /// Returns summary statistics (`max_id`, `torrent_count`, `db_size_bytes`) for `metadata.db`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Sqlite`], [`StoreError::IntegerRange`], or [`StoreError::Io`] on failure.
    pub fn stats(&self) -> Result<MetadataDbStats, StoreError> {
        let (max_opt, count_raw): (Option<i64>, i64) =
            self.conn
                .query_row("SELECT MAX(id), COUNT(*) FROM torrents", [], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })?;
        let max_id = match max_opt {
            None => 0,
            Some(v) => TorrentId::try_from_i64(v)?.get(),
        };
        let torrent_count = from_sqlite_nonneg_i64("torrent_count", count_raw)?;
        let db_size_bytes = fs::metadata(&self.path)?.len();
        Ok(MetadataDbStats {
            max_id,
            torrent_count,
            db_size_bytes,
        })
    }

    /// Returns the filesystem path of the SQLite database file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Sequentially scans `id, v1_hash, v2_hash` from `torrents` and returns the set of active
    /// [`DhtHash`] keys needed for duplicate suppression.
    ///
    /// When `min_v1_exclusive` is `Some(bound)`, v1-only rows with `v1_hash <= bound` are skipped
    /// (allowing zero-RAM resumes when prior rows precede the cursor), while all `v1_hash >
    /// bound`, all `v2_hash`, and both `DhtHash` entries of every hybrid row are retained.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::CorruptRow`] if any row has invalid `v1_hash`/`v2_hash` length,
    /// non-blob hash columns, or both hashes `NULL`; [`StoreError::IntegerRange`] if `id` is
    /// invalid; or [`StoreError::Sqlite`] on query failure.
    pub fn scan_dht_hashes_after(
        &self,
        min_v1_exclusive: Option<InfoHashV1>,
    ) -> Result<HashSet<DhtHash>, StoreError> {
        let mut stmt = self
            .conn
            .prepare_cached("SELECT id, v1_hash, v2_hash FROM torrents")?;
        let mut rows = stmt.query([])?;
        let mut hashes = HashSet::new();

        while let Some(row) = rows.next()? {
            let id = TorrentId::try_from_i64(row.get(0)?)?;
            let v1_raw = value_ref_optional_blob(id, "v1_hash", row.get_ref(1)?)?;
            let v2_raw = value_ref_optional_blob(id, "v2_hash", row.get_ref(2)?)?;
            match parse_optional_v1_v2(id, v1_raw, v2_raw)? {
                (Some(v1), None) => {
                    if let Some(bound) = min_v1_exclusive
                        && v1.as_bytes() <= bound.as_bytes()
                    {
                        continue;
                    }
                    hashes.insert(v1.to_dht_hash());
                }
                (None, Some(v2)) => {
                    hashes.insert(v2.truncated_dht_hash());
                }
                (Some(v1), Some(v2)) => {
                    hashes.insert(v1.to_dht_hash());
                    hashes.insert(v2.truncated_dht_hash());
                }
                (None, None) => {
                    return Err(StoreError::CorruptRow(format!(
                        "row {id} has neither v1_hash nor v2_hash"
                    )));
                }
            }
        }

        Ok(hashes)
    }
}

struct RawRowColumns {
    id: i64,
    v1_hash: Option<Vec<u8>>,
    v2_hash: Option<Vec<u8>>,
    name: String,
    total_size: i64,
    file_count: i64,
    source: Option<String>,
    flags: i64,
    discovered_at: i64,
    files_zstd: Option<Vec<u8>>,
}

fn extract_raw_columns(row: &Row<'_>) -> rusqlite::Result<RawRowColumns> {
    Ok(RawRowColumns {
        id: row.get(0)?,
        v1_hash: row.get(1)?,
        v2_hash: row.get(2)?,
        name: row.get(3)?,
        total_size: row.get(4)?,
        file_count: row.get(5)?,
        source: row.get(6)?,
        flags: row.get(7)?,
        discovered_at: row.get(8)?,
        files_zstd: row.get(9)?,
    })
}

fn validate_raw_columns(cols: RawRowColumns) -> Result<RawScannedRow, StoreError> {
    let id = TorrentId::try_from_i64(cols.id)?;
    let total_size = from_sqlite_nonneg_i64("total_size", cols.total_size)?;
    let file_count = from_sqlite_nonneg_i64("file_count", cols.file_count)?;
    let discovered_at = from_sqlite_nonneg_i64("discovered_at", cols.discovered_at)?;

    if cols.name.contains('\0') || cols.name.trim().is_empty() {
        return Err(StoreError::CorruptRow(format!(
            "row {id} has empty, whitespace-only, or NUL-containing name"
        )));
    }
    if let Some(ref src) = cols.source
        && src.contains('\0')
    {
        return Err(StoreError::CorruptRow(format!(
            "row {id} has NUL byte in source"
        )));
    }

    let flags_u32 = u32::try_from(cols.flags).map_err(|_| {
        StoreError::CorruptRow(format!("row {id} flags out of u32 range: {}", cols.flags))
    })?;
    let flags = TorrentFlags::from_bits(flags_u32)?;

    let info_hash =
        validate_row_info_hash(id, flags, cols.v1_hash.as_deref(), cols.v2_hash.as_deref())?;
    validate_row_layout_flags(id, flags, file_count, cols.files_zstd.is_some())?;

    Ok(RawScannedRow {
        id,
        info_hash,
        name: cols.name,
        total_size,
        file_count,
        source: cols.source,
        flags,
        discovered_at,
        files_zstd: cols.files_zstd,
    })
}

fn value_ref_optional_blob<'a>(
    id: TorrentId,
    col: &str,
    val: ValueRef<'a>,
) -> Result<Option<&'a [u8]>, StoreError> {
    match val {
        ValueRef::Null => Ok(None),
        ValueRef::Blob(bytes) => Ok(Some(bytes)),
        other => Err(StoreError::CorruptRow(format!(
            "row {id} has non-blob {col} type: {:?}",
            other.data_type()
        ))),
    }
}

fn parse_optional_v1_v2(
    id: TorrentId,
    v1_raw: Option<&[u8]>,
    v2_raw: Option<&[u8]>,
) -> Result<(Option<InfoHashV1>, Option<InfoHashV2>), StoreError> {
    let v1_opt = match v1_raw {
        Some(bytes) => Some(InfoHashV1::try_from(bytes).map_err(|_| {
            StoreError::CorruptRow(format!(
                "row {id} has invalid v1_hash length: {}",
                bytes.len()
            ))
        })?),
        None => None,
    };
    let v2_opt = match v2_raw {
        Some(bytes) => Some(InfoHashV2::try_from(bytes).map_err(|_| {
            StoreError::CorruptRow(format!(
                "row {id} has invalid v2_hash length: {}",
                bytes.len()
            ))
        })?),
        None => None,
    };
    Ok((v1_opt, v2_opt))
}

fn validate_row_info_hash(
    id: TorrentId,
    flags: TorrentFlags,
    v1_raw: Option<&[u8]>,
    v2_raw: Option<&[u8]>,
) -> Result<InfoHash, StoreError> {
    let (v1_opt, v2_opt) = parse_optional_v1_v2(id, v1_raw, v2_raw)?;

    match (v1_opt, v2_opt) {
        (Some(v1), Some(v2)) => {
            if !flags.is_hybrid() {
                return Err(StoreError::CorruptRow(format!(
                    "row {id} has both v1_hash and v2_hash without IS_HYBRID flag"
                )));
            }
            Ok(InfoHash::Hybrid { v1, v2 })
        }
        (Some(v1), None) => {
            if flags.is_hybrid() {
                return Err(StoreError::CorruptRow(format!(
                    "row {id} sets IS_HYBRID without v2_hash"
                )));
            }
            Ok(InfoHash::V1(v1))
        }
        (None, Some(v2)) => {
            if flags.is_hybrid() {
                return Err(StoreError::CorruptRow(format!(
                    "row {id} sets IS_HYBRID without v1_hash"
                )));
            }
            Ok(InfoHash::V2(v2))
        }
        (None, None) => Err(StoreError::CorruptRow(format!(
            "row {id} has neither v1_hash nor v2_hash"
        ))),
    }
}

fn validate_row_layout_flags(
    id: TorrentId,
    flags: TorrentFlags,
    file_count: u64,
    has_files_zstd: bool,
) -> Result<(), StoreError> {
    if flags.is_single_file() && flags.is_files_unknown() {
        return Err(StoreError::CorruptRow(format!(
            "row {id} cannot set both IS_SINGLE_FILE and FILES_UNKNOWN"
        )));
    }
    if flags.is_single_file() && flags.is_files_truncated() {
        return Err(StoreError::CorruptRow(format!(
            "row {id} cannot set both IS_SINGLE_FILE and FILES_TRUNCATED"
        )));
    }
    if flags.is_files_unknown() && flags.is_files_truncated() {
        return Err(StoreError::CorruptRow(format!(
            "row {id} cannot set both FILES_UNKNOWN and FILES_TRUNCATED"
        )));
    }

    if flags.is_single_file() {
        if file_count != 1 {
            return Err(StoreError::CorruptRow(format!(
                "row {id} sets IS_SINGLE_FILE with file_count={file_count}"
            )));
        }
        if has_files_zstd {
            return Err(StoreError::CorruptRow(format!(
                "row {id} sets IS_SINGLE_FILE with non-null files_zstd"
            )));
        }
    } else if flags.is_files_unknown() {
        if file_count != 0 {
            return Err(StoreError::CorruptRow(format!(
                "row {id} sets FILES_UNKNOWN with file_count={file_count}"
            )));
        }
        if has_files_zstd {
            return Err(StoreError::CorruptRow(format!(
                "row {id} sets FILES_UNKNOWN with non-null files_zstd"
            )));
        }
    } else {
        if file_count == 0 {
            return Err(StoreError::CorruptRow(format!(
                "row {id} has file_count == 0 without FILES_UNKNOWN"
            )));
        }
        if !flags.is_files_truncated() && !has_files_zstd {
            return Err(StoreError::CorruptRow(format!(
                "row {id} is non-truncated multi-file without files_zstd"
            )));
        }
    }
    Ok(())
}

fn configure_wal_pragmas(
    conn: &Connection,
    cfg: &SqliteConfigResolved,
    apply_page_size: bool,
) -> Result<(), StoreError> {
    if apply_page_size {
        conn.pragma_update(None, "page_size", cfg.page_size.as_u32())?;
    }
    let mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Err(StoreError::Io(io::Error::other(format!(
            "failed to enable SQLite WAL journal_mode: got '{mode}'"
        ))));
    }
    let sync_mode = match cfg.synchronous {
        SqliteSynchronous::Normal => "NORMAL",
        SqliteSynchronous::Full => "FULL",
    };
    conn.pragma_update(None, "synchronous", sync_mode)?;
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    Ok(())
}

fn validate_rw_db_path(path: &Path) -> Result<(), StoreError> {
    if path.as_os_str().is_empty() || path.file_name().is_none() || path.is_dir() {
        return Err(StoreError::InvalidPath(path.to_path_buf()));
    }
    Ok(())
}

fn query_max_id(conn: &Connection) -> Result<u64, StoreError> {
    let max_opt: Option<i64> =
        conn.query_row("SELECT MAX(id) FROM torrents", [], |row| row.get(0))?;
    match max_opt {
        None => Ok(0),
        Some(v) => Ok(TorrentId::try_from_i64(v)?.get()),
    }
}

fn to_sqlite_nonneg_i64(field: &'static str, value: u64) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::IntegerRange {
        field,
        value: value.to_string(),
    })
}

fn from_sqlite_nonneg_i64(field: &'static str, value: i64) -> Result<u64, StoreError> {
    u64::try_from(value).map_err(|_| StoreError::IntegerRange {
        field,
        value: value.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use bt_config::SqlitePageSize;
    use bt_protocol::metainfo::TorrentFile;
    use tempfile::TempDir;

    use super::*;
    use crate::types::{StoredFilesLayout, compress_files};

    fn test_sqlite_cfg(page_size: SqlitePageSize) -> SqliteConfigResolved {
        SqliteConfigResolved {
            page_size,
            synchronous: SqliteSynchronous::Full,
            persist_batch_size: NonZeroUsize::new(1_000).expect("non-zero"),
            persist_batch_interval: Duration::from_secs(30),
            wal_checkpoint_interval: Duration::from_secs(300),
        }
    }

    fn v1_record(seed: u8, name: &str, layout: StoredFilesLayout) -> NewTorrentRecord {
        NewTorrentRecord::new(
            InfoHash::V1(InfoHashV1::new([seed; 20])),
            name.to_owned(),
            4_096,
            layout,
            false,
            Some("dht".to_owned()),
            1_700_000_000 + u64::from(seed),
            3,
        )
        .expect("valid record")
    }

    #[test]
    fn open_initializes_page_size_wal_schema_and_empty_max_id() {
        let dir = TempDir::new().expect("tempdir");
        let db_path = dir.path().join("dir with spaces").join("metadata.db");
        let cfg = test_sqlite_cfg(SqlitePageSize::B32768);

        let store = SqliteMetadataStore::open(&db_path, &cfg).expect("open fresh db");
        assert_eq!(store.path(), db_path.as_path());
        assert_eq!(store.max_id().expect("empty max_id"), 0);

        let actual_page_size: u32 = store
            .conn
            .pragma_query_value(None, "page_size", |row| row.get(0))
            .expect("read page_size");
        assert_eq!(actual_page_size, 32_768);

        let user_version: i32 = store
            .conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .expect("read user_version");
        assert_eq!(user_version, CURRENT_SCHEMA_VERSION);

        let journal_mode: String = store
            .conn
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .expect("read journal_mode");
        assert_eq!(journal_mode.to_ascii_lowercase(), "wal");

        // Reopening existing DB succeeds cleanly.
        drop(store);
        let reopened = SqliteMetadataStore::open(&db_path, &cfg).expect("reopen");
        assert_eq!(reopened.max_id().expect("max_id"), 0);
    }

    #[test]
    fn open_and_reader_reject_unsupported_schema_versions_missing_and_dirs() {
        let dir = TempDir::new().expect("tempdir");
        let missing = dir.path().join("does_not_exist.db");
        assert!(matches!(
            SqliteMetadataReader::open_readonly(&missing),
            Err(StoreError::NotFound(_))
        ));
        assert!(!missing.exists(), "open_readonly must never create files");

        assert!(matches!(
            SqliteMetadataReader::open_readonly(dir.path()),
            Err(StoreError::InvalidPath(_))
        ));
        assert!(matches!(
            SqliteMetadataStore::open(dir.path(), &test_sqlite_cfg(SqlitePageSize::B4096)),
            Err(StoreError::InvalidPath(_))
        ));

        // Uninitialized DB (user_version == 0) rejected by read-only reader.
        let uninit_path = dir.path().join("uninit.db");
        {
            let _raw = Connection::open(&uninit_path).expect("create empty sqlite file");
        }
        assert!(matches!(
            SqliteMetadataReader::open_readonly(&uninit_path),
            Err(StoreError::UnsupportedSchemaVersion {
                found: 0,
                supported: 1
            })
        ));

        // Negative and future user_version values rejected by both store and reader without mutating DB.
        for bad_ver in [-1_i32, 2] {
            let bad_path = dir.path().join(format!("ver_{bad_ver}.db"));
            let initial_mode: String = {
                let raw = Connection::open(&bad_path).expect("open raw");
                raw.pragma_update(None, "user_version", bad_ver)
                    .expect("set bad user_version");
                raw.pragma_query_value(None, "journal_mode", |row| row.get(0))
                    .expect("read initial journal_mode")
            };
            assert_ne!(initial_mode.to_ascii_lowercase(), "wal");
            assert!(matches!(
                SqliteMetadataStore::open(&bad_path, &test_sqlite_cfg(SqlitePageSize::B4096)),
                Err(StoreError::UnsupportedSchemaVersion {
                    found,
                    supported: 1
                }) if found == bad_ver
            ));
            let after_mode: String = {
                let raw = Connection::open(&bad_path).expect("reopen raw");
                raw.pragma_query_value(None, "journal_mode", |row| row.get(0))
                    .expect("read after journal_mode")
            };
            assert_eq!(
                after_mode.to_ascii_lowercase(),
                initial_mode.to_ascii_lowercase(),
                "incompatible DB journal_mode must remain untouched"
            );
            assert!(matches!(
                SqliteMetadataReader::open_readonly(&bad_path),
                Err(StoreError::UnsupportedSchemaVersion {
                    found,
                    supported: 1
                }) if found == bad_ver
            ));
        }
    }

    #[test]
    fn append_batch_empty_single_multifile_zero_capped_and_get_by_id() {
        let dir = TempDir::new().expect("tempdir");
        let db_path = dir.path().join("meta.db");
        let mut store =
            SqliteMetadataStore::open(&db_path, &test_sqlite_cfg(SqlitePageSize::B8192))
                .expect("open store");

        // Empty batch returns empty vec cleanly.
        assert_eq!(store.append_batch(&[]).expect("empty batch"), Vec::new());

        let r_single = v1_record(1, "single.iso", StoredFilesLayout::SingleFile);
        let r_zero_capped = v1_record(
            2,
            "zero_cap",
            StoredFilesLayout::MultiFile {
                total_files: NonZeroU64::new(4).expect("non-zero"),
                top_files: Vec::new(),
            },
        );
        let top_files = vec![
            TorrentFile {
                path: "dir/a.mkv".to_owned(),
                size: 3_000,
            },
            TorrentFile {
                path: "dir/b.srt".to_owned(),
                size: 1_096,
            },
        ];
        let r_multi = NewTorrentRecord::new(
            InfoHash::Hybrid {
                v1: InfoHashV1::new([3; 20]),
                v2: InfoHashV2::new([4; 32]),
            },
            "hybrid_show".to_owned(),
            4_096,
            StoredFilesLayout::MultiFile {
                total_files: NonZeroU64::new(5).expect("non-zero"),
                top_files: top_files.clone(),
            },
            true,
            None,
            1_700_000_123,
            9,
        )
        .expect("valid hybrid");
        let compressed = compress_files(&top_files).expect("compress");

        // PreparedAppend rejects mismatched or empty Some(&[]) files_zstd payloads.
        assert!(matches!(
            PreparedAppend::new(&r_single, Some(&compressed)),
            Err(StoreError::InvalidRecord(_))
        ));
        assert!(matches!(
            PreparedAppend::new(&r_multi, None),
            Err(StoreError::InvalidRecord(_))
        ));
        assert!(matches!(
            PreparedAppend::new(&r_multi, Some(&[])),
            Err(StoreError::InvalidRecord(_))
        ));

        let batch = [
            PreparedAppend::new(&r_single, None).expect("single"),
            PreparedAppend::new(&r_zero_capped, None).expect("zero_capped"),
            PreparedAppend::new(&r_multi, Some(&compressed)).expect("multi"),
        ];
        let ids = store.append_batch(&batch).expect("append batch");
        assert_eq!(ids.len(), 3);
        assert_eq!(ids[0].get(), 1);
        assert_eq!(ids[1].get(), 2);
        assert_eq!(ids[2].get(), 3);
        assert_eq!(store.max_id().expect("max_id"), 3);

        let reader = store.open_reader().expect("open reader");
        let zero_row = reader
            .scan_chunk(Some(ids[0]), NonZeroUsize::new(1).expect("1"))
            .expect("scan zero_capped");
        assert_eq!(zero_row.len(), 1);
        assert!(zero_row[0].flags.is_files_truncated());
        assert!(zero_row[0].files_zstd.is_none());

        let hydrated = reader
            .get_by_id(ids[2])
            .expect("get_by_id")
            .expect("present");
        assert_eq!(hydrated.id, ids[2]);
        assert!(hydrated.flags.is_hybrid());
        assert!(hydrated.flags.is_private());
        assert!(hydrated.flags.is_files_truncated());
        assert_eq!(hydrated.files, top_files);

        assert!(
            reader
                .get_by_id(TorrentId::try_from_u64(999).expect("999"))
                .expect("missing")
                .is_none()
        );
    }

    #[test]
    fn sql_check_constraints_reject_invalid_raw_inserts() {
        let dir = TempDir::new().expect("tempdir");
        let db_path = dir.path().join("checks.db");
        let store = SqliteMetadataStore::open(&db_path, &test_sqlite_cfg(SqlitePageSize::B4096))
            .expect("open");

        let valid_v1 = [0xAA_u8; 20];
        let valid_v2 = [0xBB_u8; 32];

        // Neither hash present.
        assert!(
            store
                .conn
                .execute(
                    INSERT_TORRENT_SQL,
                    params![
                        None::<&[u8]>,
                        None::<&[u8]>,
                        "n",
                        0_i64,
                        1_i64,
                        None::<&str>,
                        8_i64,
                        0_i64,
                        None::<&[u8]>
                    ],
                )
                .is_err()
        );
        // Wrong v1_hash length (19) and wrong v2_hash length (31).
        assert!(
            store
                .conn
                .execute(
                    INSERT_TORRENT_SQL,
                    params![
                        Some(&valid_v1[..19]),
                        None::<&[u8]>,
                        "n",
                        0_i64,
                        1_i64,
                        None::<&str>,
                        8_i64,
                        0_i64,
                        None::<&[u8]>
                    ],
                )
                .is_err()
        );
        assert!(
            store
                .conn
                .execute(
                    INSERT_TORRENT_SQL,
                    params![
                        None::<&[u8]>,
                        Some(&valid_v2[..31]),
                        "n",
                        0_i64,
                        1_i64,
                        None::<&str>,
                        0_i64,
                        0_i64,
                        None::<&[u8]>
                    ],
                )
                .is_err()
        );
        // Empty name, negative total_size, negative file_count, negative discovered_at.
        for (name, size, files, ts) in [
            ("", 0_i64, 1_i64, 0_i64),
            ("ok", -1, 1, 0),
            ("ok", 0, -1, 0),
            ("ok", 0, 1, -1),
        ] {
            assert!(
                store
                    .conn
                    .execute(
                        INSERT_TORRENT_SQL,
                        params![
                            Some(valid_v1.as_slice()),
                            None::<&[u8]>,
                            name,
                            size,
                            files,
                            None::<&str>,
                            8_i64,
                            ts,
                            None::<&[u8]>
                        ],
                    )
                    .is_err(),
                "expected CHECK constraint error for ({name:?}, {size}, {files}, {ts})"
            );
        }
    }

    struct CorruptCase<'a> {
        v1: &'a [u8],
        v2: Option<&'a [u8]>,
        file_count: i64,
        flags: i64,
        zstd: Option<&'a [u8]>,
    }

    impl<'a> CorruptCase<'a> {
        const fn new(
            v1: &'a [u8],
            v2: Option<&'a [u8]>,
            file_count: i64,
            flags: i64,
            zstd: Option<&'a [u8]>,
        ) -> Self {
            Self {
                v1,
                v2,
                file_count,
                flags,
                zstd,
            }
        }
    }

    #[test]
    fn reader_rejects_corrupt_flag_and_column_combinations() {
        let dir = TempDir::new().expect("tempdir");
        let db_path = dir.path().join("corrupt.db");
        let store = SqliteMetadataStore::open(&db_path, &test_sqlite_cfg(SqlitePageSize::B4096))
            .expect("open");
        let reader = store.open_reader().expect("reader");
        let v1 = [0x11_u8; 20];
        let v2 = [0x22_u8; 32];
        let blob = [0x99_u8; 4];

        let single = i64::from(TorrentFlags::IS_SINGLE_FILE.bits());
        let unknown = i64::from(TorrentFlags::FILES_UNKNOWN.bits());
        let hybrid = i64::from(TorrentFlags::IS_HYBRID.bits());
        let truncated = i64::from(TorrentFlags::FILES_TRUNCATED.bits());

        let bad_cases = [
            CorruptCase::new(&v1, None, 1, 1 << 5, None),
            CorruptCase::new(&v1, None, 1, single | unknown, None),
            CorruptCase::new(&v1, None, 1, single | truncated, None),
            CorruptCase::new(&v1, None, 2, single, None),
            CorruptCase::new(&v1, None, 1, single, Some(&blob)),
            CorruptCase::new(&v1, None, 0, unknown, Some(&blob)),
            CorruptCase::new(&v1, None, 0, 0, None),
            CorruptCase::new(&v1, Some(&v2), 1, single, None),
            CorruptCase::new(&v1, None, 1, single | hybrid, None),
        ];

        for case in bad_cases {
            store
                .conn
                .execute(
                    INSERT_TORRENT_SQL,
                    params![
                        Some(case.v1),
                        case.v2,
                        "bad_row",
                        10_i64,
                        case.file_count,
                        None::<&str>,
                        case.flags,
                        100_i64,
                        case.zstd
                    ],
                )
                .expect("raw insert bypassing domain types");
            let id = TorrentId::try_from_u64(store.max_id().expect("max_id")).expect("id");
            assert!(
                matches!(reader.get_by_id(id), Err(StoreError::CorruptRow(_))),
                "expected CorruptRow for flags={:#x} file_count={}",
                case.flags,
                case.file_count
            );
        }
    }

    #[test]
    fn scan_chunk_boundaries_concurrent_wal_reader_stats_and_checkpoint() {
        let dir = TempDir::new().expect("tempdir");
        let db_path = dir.path().join("scan.db");
        let mut store =
            SqliteMetadataStore::open(&db_path, &test_sqlite_cfg(SqlitePageSize::B4096))
                .expect("open");
        let reader = store.open_reader().expect("open concurrent WAL reader");

        // Read-only connection rejects write attempts.
        assert!(
            reader
                .conn
                .execute(
                    INSERT_TORRENT_SQL,
                    params![
                        Some([0x55_u8; 20].as_slice()),
                        None::<&[u8]>,
                        "ro_fail",
                        10_i64,
                        1_i64,
                        None::<&str>,
                        8_i64,
                        100_i64,
                        None::<&[u8]>
                    ],
                )
                .is_err()
        );

        // Empty table scan -> empty vec.
        let limit3 = NonZeroUsize::new(3).expect("3");
        assert_eq!(
            reader.scan_chunk(None, limit3).expect("empty scan"),
            Vec::new()
        );

        let records: Vec<NewTorrentRecord> = (1_u8..=4)
            .map(|i| v1_record(i, &format!("t_{i}.iso"), StoredFilesLayout::SingleFile))
            .collect();
        let prepared: Vec<PreparedAppend<'_>> = records
            .iter()
            .map(|r| PreparedAppend::new(r, None).expect("prepared"))
            .collect();
        let ids = store.append_batch(&prepared).expect("append 4 rows");

        // Concurrent WAL reader sees committed rows immediately without checkpointing.
        assert_eq!(reader.max_id().expect("reader max_id"), 4);

        // limit - 1 (2 rows), exact limit (3 rows), limit + 1 (4 rows), after_id tail (1 row).
        let c_two = reader
            .scan_chunk(None, NonZeroUsize::new(2).expect("2"))
            .expect("limit 2");
        assert_eq!(
            c_two.iter().map(|r| r.id).collect::<Vec<_>>(),
            vec![ids[0], ids[1]]
        );

        let c_three = reader.scan_chunk(None, limit3).expect("limit 3");
        assert_eq!(
            c_three.iter().map(|r| r.id).collect::<Vec<_>>(),
            vec![ids[0], ids[1], ids[2]]
        );

        let c_tail = reader.scan_chunk(Some(ids[2]), limit3).expect("tail");
        assert_eq!(
            c_tail.iter().map(|r| r.id).collect::<Vec<_>>(),
            vec![ids[3]]
        );
        assert_eq!(
            reader.scan_chunk(Some(ids[3]), limit3).expect("past end"),
            Vec::new()
        );

        let c_five = reader
            .scan_chunk(None, NonZeroUsize::new(5).expect("5"))
            .expect("limit 5");
        assert_eq!(c_five.len(), 4);

        let stats = reader.stats().expect("stats");
        assert_eq!(stats.max_id, 4);
        assert_eq!(stats.torrent_count, 4);
        assert!(stats.db_size_bytes > 0);

        let cp = store.wal_checkpoint_passive().expect("checkpoint");
        assert_eq!(cp.busy, 0);
        assert!(cp.checkpointed_frames <= cp.log_frames);
    }

    #[test]
    fn scan_dht_hashes_after_filters_v1_only_and_retains_v2_hybrid() {
        let dir = TempDir::new().expect("tempdir");
        let db_path = dir.path().join("metadata.db");
        let cfg = test_sqlite_cfg(SqlitePageSize::B4096);
        let mut store = SqliteMetadataStore::open(&db_path, &cfg).expect("open db");

        // Empty table returns zero-capacity empty set.
        let empty = store.scan_dht_hashes_after(None).expect("empty scan");
        assert!(empty.is_empty());
        assert_eq!(empty.capacity(), 0);

        let v1_low = InfoHashV1::new([0x10; 20]);
        let v1_bound = InfoHashV1::new([0x50; 20]);
        let v1_high = InfoHashV1::new([0x90; 20]);
        let v2_only = InfoHashV2::new([0x22; 32]);
        let hyb_v1_low = InfoHashV1::new([0x20; 20]); // <= bound, but hybrid -> keep BOTH!
        let hyb_v2 = InfoHashV2::new([0x77; 32]);

        let recs = [
            NewTorrentRecord::new(
                InfoHash::V1(v1_low),
                "v1-low".to_owned(),
                100,
                StoredFilesLayout::SingleFile,
                false,
                None,
                1_700_000_001,
                1,
            )
            .unwrap(),
            NewTorrentRecord::new(
                InfoHash::V1(v1_bound),
                "v1-bound".to_owned(),
                100,
                StoredFilesLayout::SingleFile,
                false,
                None,
                1_700_000_002,
                1,
            )
            .unwrap(),
            NewTorrentRecord::new(
                InfoHash::V1(v1_high),
                "v1-high".to_owned(),
                100,
                StoredFilesLayout::SingleFile,
                false,
                None,
                1_700_000_003,
                1,
            )
            .unwrap(),
            NewTorrentRecord::new(
                InfoHash::V2(v2_only),
                "v2-only".to_owned(),
                100,
                StoredFilesLayout::SingleFile,
                false,
                None,
                1_700_000_004,
                1,
            )
            .unwrap(),
            NewTorrentRecord::new(
                InfoHash::Hybrid {
                    v1: hyb_v1_low,
                    v2: hyb_v2,
                },
                "hybrid-low".to_owned(),
                100,
                StoredFilesLayout::SingleFile,
                false,
                None,
                1_700_000_005,
                1,
            )
            .unwrap(),
        ];
        let prepared: Vec<PreparedAppend<'_>> = recs
            .iter()
            .map(|r| PreparedAppend::new(r, None).unwrap())
            .collect();
        store.append_batch(&prepared).expect("append batch");

        // None retains all 6 DhtHash entries.
        let all = store.scan_dht_hashes_after(None).expect("scan all");
        assert_eq!(all.len(), 6);

        // Some(v1_bound) skips v1_low and v1_bound, retains v1_high, v2_only, and BOTH hybrid hashes.
        let filtered = store
            .scan_dht_hashes_after(Some(v1_bound))
            .expect("scan after bound");
        assert_eq!(filtered.len(), 4);
        assert!(!filtered.contains(&v1_low.to_dht_hash()));
        assert!(!filtered.contains(&v1_bound.to_dht_hash()));
        assert!(filtered.contains(&v1_high.to_dht_hash()));
        assert!(filtered.contains(&v2_only.truncated_dht_hash()));
        assert!(filtered.contains(&hyb_v1_low.to_dht_hash()));
        assert!(filtered.contains(&hyb_v2.truncated_dht_hash()));

        // Clean cursor past all v1-only rows on a v1-only DB allocates 0 RAM.
        let db_v1_path = dir.path().join("v1_only.db");
        let mut v1_store = SqliteMetadataStore::open(&db_v1_path, &cfg).expect("open v1 db");
        let p_v1 = [PreparedAppend::new(&recs[0], None).unwrap()];
        v1_store.append_batch(&p_v1).expect("append v1");
        let zero_ram = v1_store
            .scan_dht_hashes_after(Some(v1_bound))
            .expect("scan past v1");
        assert!(zero_ram.is_empty());
        assert_eq!(zero_ram.capacity(), 0);
    }

    #[test]
    fn scan_dht_hashes_after_rejects_corrupt_rows() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = test_sqlite_cfg(SqlitePageSize::B4096);
        let corrupt_db = dir.path().join("corrupt.db");
        let raw_conn = Connection::open(&corrupt_db).expect("open corrupt");
        raw_conn
            .execute_batch(
                "PRAGMA user_version = 1;
                 CREATE TABLE torrents (
                     id INTEGER PRIMARY KEY,
                     v1_hash BLOB,
                     v2_hash BLOB,
                     name TEXT NOT NULL,
                     total_size INTEGER NOT NULL,
                     file_count INTEGER NOT NULL,
                     source TEXT,
                     flags INTEGER NOT NULL,
                     discovered_at INTEGER NOT NULL,
                     files_zstd BLOB
                 );
                 INSERT INTO torrents VALUES (1, X'AABB', NULL, 'bad_v1', 0, 1, NULL, 1, 0, NULL);",
            )
            .expect("create corrupt v1");
        drop(raw_conn);
        let cs = SqliteMetadataStore::open(&corrupt_db, &cfg).expect("open corrupt store");
        assert!(matches!(
            cs.scan_dht_hashes_after(None),
            Err(StoreError::CorruptRow(_))
        ));

        cs.conn
            .execute(
                "UPDATE torrents SET v1_hash = NULL, v2_hash = X'AABB' WHERE id = 1",
                [],
            )
            .expect("corrupt v2");
        assert!(matches!(
            cs.scan_dht_hashes_after(None),
            Err(StoreError::CorruptRow(_))
        ));

        cs.conn
            .execute(
                "UPDATE torrents SET v1_hash = NULL, v2_hash = NULL WHERE id = 1",
                [],
            )
            .expect("corrupt both null");
        assert!(matches!(
            cs.scan_dht_hashes_after(None),
            Err(StoreError::CorruptRow(_))
        ));
    }
}
