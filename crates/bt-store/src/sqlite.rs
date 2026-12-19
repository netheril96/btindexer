//! Permanent append-only SQLite WAL metadata store and non-blocking read-only WAL reader.

use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::io;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bt_config::{SqliteConfigResolved, SqliteSynchronous};
use bt_protocol::id::DhtHash;
use bt_protocol::infohash::{InfoHash, InfoHashV1, InfoHashV2};
use rusqlite::types::ValueRef;
use rusqlite::{
    Connection, InterruptHandle, OpenFlags, OptionalExtension, Row, Rows, Transaction,
    TransactionBehavior, params, params_from_iter,
};

use crate::error::StoreError;
use crate::types::{NewTorrentRecord, RawScannedRow, StoredTorrent, TorrentFlags, TorrentId};

/// Current `PRAGMA user_version` for the permanent `metadata.db` SQLite schema.
pub const CURRENT_SCHEMA_VERSION: i32 = 2;

const BUSY_TIMEOUT: Duration = Duration::from_millis(5_000);
const GET_RAW_BY_IDS_CHUNK_SIZE: usize = 500;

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

const CREATE_METADATA_STATS_SQL: &str = "
CREATE TABLE IF NOT EXISTS metadata_stats (
    id            INTEGER PRIMARY KEY CHECK (id = 1),
    torrent_count INTEGER CHECK (torrent_count IS NULL OR torrent_count >= 0),
    pending_delta INTEGER NOT NULL DEFAULT 0
);
";

const CREATE_TORRENTS_TRIGGERS_SQL: &str = "
CREATE TRIGGER IF NOT EXISTS torrents_ai AFTER INSERT ON torrents BEGIN
    UPDATE metadata_stats
    SET torrent_count = CASE WHEN torrent_count IS NOT NULL THEN torrent_count + 1 ELSE NULL END,
        pending_delta = CASE WHEN torrent_count IS NULL THEN pending_delta + 1 ELSE 0 END
    WHERE id = 1;
END;

CREATE TRIGGER IF NOT EXISTS torrents_ad AFTER DELETE ON torrents BEGIN
    UPDATE metadata_stats
    SET torrent_count = CASE WHEN torrent_count IS NOT NULL THEN MAX(0, torrent_count - 1) ELSE NULL END,
        pending_delta = CASE WHEN torrent_count IS NULL THEN pending_delta - 1 ELSE 0 END
    WHERE id = 1;
END;
";

const INSERT_TORRENT_SQL: &str = "
INSERT INTO torrents (
    v1_hash, v2_hash, name, total_size, file_count, source, flags, discovered_at, files_zstd
) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
";

const SELECT_RAW_COLUMNS_FROM_TORRENTS: &str = "
SELECT id, v1_hash, v2_hash, name, total_size, file_count, source, flags, discovered_at, files_zstd
FROM torrents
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

const FIND_BY_V1_AFTER_SQL: &str = "
SELECT id, v1_hash, v2_hash, name, total_size, file_count, source, flags, discovered_at, files_zstd
FROM torrents
WHERE id > ?1 AND v1_hash = ?2
LIMIT 1
";

const FIND_BY_V2_AFTER_SQL: &str = "
SELECT id, v1_hash, v2_hash, name, total_size, file_count, source, flags, discovered_at, files_zstd
FROM torrents
WHERE id > ?1 AND v2_hash = ?2
LIMIT 1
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

/// Outcome of a one-time `v1 -> v2` background `torrent_count` backfill attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackfillOutcome {
    /// `metadata_stats.torrent_count` was already populated (`NOT NULL`).
    AlreadyPopulated,
    /// Successfully computed and persisted the exact `torrent_count`.
    Backfilled {
        /// Reconciled exact row count persisted in `metadata_stats.torrent_count`.
        torrent_count: u64,
    },
    /// Backfill scan was interrupted via [`BackfillCancellation`].
    Cancelled,
}

/// Snapshot returned by [`SqliteMetadataReader::snapshot_count_for_backfill`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackfillSnapshot {
    /// `metadata_stats.torrent_count` was already populated (`NOT NULL`).
    AlreadyPopulated,
    /// WAL-consistent `(COUNT(*), pending_delta)` snapshot from a `BEGIN DEFERRED` transaction.
    Counted {
        /// Exact `COUNT(*) FROM torrents` inside the pinned WAL snapshot.
        snap_count: i64,
        /// `metadata_stats.pending_delta` inside the same WAL snapshot.
        snap_delta: i64,
    },
    /// Backfill snapshot scan was interrupted via [`BackfillCancellation`].
    Cancelled,
}

#[derive(Default)]
struct BackfillCancelState {
    cancelled: bool,
    next_id: u64,
    handles: Vec<(u64, InterruptHandle)>,
}

impl fmt::Debug for BackfillCancelState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BackfillCancelState")
            .field("cancelled", &self.cancelled)
            .field("next_id", &self.next_id)
            .field("handle_count", &self.handles.len())
            .finish()
    }
}

/// Race-free multi-handle cancellation token for interrupting in-flight SQLite queries.
#[derive(Debug, Clone, Default)]
pub struct BackfillCancellation {
    inner: Arc<Mutex<BackfillCancelState>>,
}

impl BackfillCancellation {
    /// Creates a new uncancelled [`BackfillCancellation`] token.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Marks the token cancelled and interrupts every currently registered SQLite query.
    pub fn cancel(&self) {
        let mut state = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        state.cancelled = true;
        for (_, handle) in &state.handles {
            handle.interrupt();
        }
    }

    /// Returns `true` if [`BackfillCancellation::cancel`] has been called.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .cancelled
    }

    fn register_interrupt(&self, conn: &Connection) -> Option<InterruptRegistrationGuard<'_>> {
        let mut state = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if state.cancelled {
            return None;
        }
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1);
        state.handles.push((id, conn.get_interrupt_handle()));
        Some(InterruptRegistrationGuard { cancel: self, id })
    }
}

struct InterruptRegistrationGuard<'a> {
    cancel: &'a BackfillCancellation,
    id: u64,
}

impl Drop for InterruptRegistrationGuard<'_> {
    fn drop(&mut self) {
        let mut state = self
            .cancel
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.handles.retain(|(id, _)| *id != self.id);
    }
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
    /// `cfg.page_size`. Exhaustively matches `PRAGMA user_version`, initializing `0 -> 2` or
    /// performing an `<1 ms` `1 -> 2` metadata-counter upgrade in a single `BEGIN IMMEDIATE`
    /// transaction and failing fast on any version outside `{0, 1, 2}` before mutating WAL state.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::InvalidPath`] if `path` is empty, lacks a file name, or is a directory;
    /// [`StoreError::UnsupportedSchemaVersion`] if `user_version` is not in `0..=2`; or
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
                ensure_v2_schema_in_tx(&mut conn)?;
            }
            1 => {
                configure_wal_pragmas(&conn, cfg, false)?;
                ensure_v2_schema_in_tx(&mut conn)?;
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

    /// Reconciles a WAL-snapshot `COUNT(*)` with `pending_delta` in a `<1 ms` `BEGIN IMMEDIATE`
    /// transaction and persists `metadata_stats.torrent_count`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::CorruptRow`] if the singleton `metadata_stats` row is missing,
    /// unexpected row count is updated, or the reconciled count falls outside `0..=i64::MAX`;
    /// [`StoreError::IntegerRange`] if an existing `torrent_count` is negative; or
    /// [`StoreError::Sqlite`] on database failure.
    pub fn apply_backfilled_torrent_count(
        &mut self,
        snap_count: i64,
        snap_delta: i64,
    ) -> Result<BackfillOutcome, StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let stats_opt: Option<(Option<i64>, i64)> = tx
            .query_row(
                "SELECT torrent_count, pending_delta FROM metadata_stats WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((torrent_count_opt, cur_delta)) = stats_opt else {
            return Err(StoreError::CorruptRow(
                "missing metadata_stats singleton row".to_owned(),
            ));
        };
        if let Some(raw) = torrent_count_opt {
            let _ = from_sqlite_nonneg_i64("torrent_count", raw)?;
            tx.commit()?;
            return Ok(BackfillOutcome::AlreadyPopulated);
        }

        let exact_i128 = i128::from(snap_count) + (i128::from(cur_delta) - i128::from(snap_delta));
        let exact_i64 = i64::try_from(exact_i128)
            .ok()
            .filter(|&v| v >= 0)
            .ok_or_else(|| {
                StoreError::CorruptRow(format!(
                    "reconciled torrent_count out of range: {exact_i128} (snap_count={snap_count}, snap_delta={snap_delta}, cur_delta={cur_delta})"
                ))
            })?;
        let torrent_count = from_sqlite_nonneg_i64("torrent_count", exact_i64)?;

        let updated = tx.execute(
            "UPDATE metadata_stats SET torrent_count = ?1, pending_delta = 0 WHERE id = 1 AND torrent_count IS NULL",
            [exact_i64],
        )?;
        if updated != 1 {
            return Err(StoreError::CorruptRow(format!(
                "expected 1 updated metadata_stats row, got {updated}"
            )));
        }
        tx.commit()?;
        Ok(BackfillOutcome::Backfilled { torrent_count })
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
        scan_dht_hashes_after_on(&self.conn, min_v1_exclusive)
    }
}

/// Independent, non-blocking read-only SQLite WAL reader (`SQLITE_OPEN_READ_ONLY`).
#[derive(Debug)]
pub struct SqliteMetadataReader {
    conn: Connection,
    path: PathBuf,
    schema_version: i32,
}

impl SqliteMetadataReader {
    /// Opens an existing `metadata.db` strictly read-only without creating any files.
    ///
    /// Requires `PRAGMA user_version` in `1..=CURRENT_SCHEMA_VERSION`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::InvalidPath`] if `path` is empty, lacks a file name, or is a directory;
    /// [`StoreError::NotFound`] if `path` does not exist; [`StoreError::UnsupportedSchemaVersion`]
    /// if `user_version` is outside `1..=2`; or [`StoreError::Sqlite`] / [`StoreError::Io`] on
    /// underlying errors.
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
        if !(1..=CURRENT_SCHEMA_VERSION).contains(&version) {
            return Err(StoreError::UnsupportedSchemaVersion {
                found: version,
                supported: CURRENT_SCHEMA_VERSION,
            });
        }

        Ok(Self {
            conn,
            path: path.to_path_buf(),
            schema_version: version,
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
        hydrate_optional_raw(row_opt)
    }

    /// Searches rows with `id > after_id` for a matching 20-byte `v1_hash`, honoring `cancel`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Cancelled`] if `cancel` is already triggered or interrupts the query
    /// in flight, or [`StoreError`] on SQLite/corrupt-row/decompression failure.
    pub fn find_by_v1_after(
        &self,
        v1: InfoHashV1,
        after_id: Option<TorrentId>,
        cancel: &BackfillCancellation,
    ) -> Result<Option<StoredTorrent>, StoreError> {
        self.find_by_hash_after(FIND_BY_V1_AFTER_SQL, v1.as_bytes(), after_id, cancel)
    }

    /// Searches rows with `id > after_id` for a matching 32-byte `v2_hash`, honoring `cancel`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Cancelled`] if `cancel` is already triggered or interrupts the query
    /// in flight, or [`StoreError`] on SQLite/corrupt-row/decompression failure.
    pub fn find_by_v2_after(
        &self,
        v2: InfoHashV2,
        after_id: Option<TorrentId>,
        cancel: &BackfillCancellation,
    ) -> Result<Option<StoredTorrent>, StoreError> {
        self.find_by_hash_after(FIND_BY_V2_AFTER_SQL, v2.as_bytes(), after_id, cancel)
    }

    fn find_by_hash_after(
        &self,
        sql: &str,
        hash_bytes: &[u8],
        after_id: Option<TorrentId>,
        cancel: &BackfillCancellation,
    ) -> Result<Option<StoredTorrent>, StoreError> {
        let Some(_interrupt_guard) = cancel.register_interrupt(&self.conn) else {
            return Err(StoreError::Cancelled);
        };
        let after_i64 = after_id.map_or(0_i64, |id| id.as_i64());
        let map_sqlite_err = |err: rusqlite::Error| -> StoreError {
            if is_operation_interrupted(&err) && cancel.is_cancelled() {
                StoreError::Cancelled
            } else {
                StoreError::Sqlite(err)
            }
        };
        let mut stmt = self.conn.prepare_cached(sql).map_err(map_sqlite_err)?;
        let row_opt = stmt
            .query_row(params![after_i64, hash_bytes], |row| {
                Ok(extract_raw_columns(row))
            })
            .optional()
            .map_err(map_sqlite_err)?;
        if row_opt.is_none() && cancel.is_cancelled() {
            return Err(StoreError::Cancelled);
        }
        hydrate_optional_raw(row_opt)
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
        let rows = stmt.query(params![after_i64, limit_i64])?;
        let mut out = Vec::new();
        collect_validated_raw_rows(rows, &mut out)?;
        Ok(out)
    }

    /// Fetches and validates raw rows for the requested `ids` in strictly ascending [`TorrentId`]
    /// order without decompressing `files_zstd`.
    ///
    /// Duplicate input IDs are deduplicated and missing IDs are omitted. Queries are chunked in
    /// batches of at most 500 SQLite bind parameters.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::IntegerRange`] if any numeric column is out of range,
    /// [`StoreError::CorruptRow`] if any fetched row violates flag or hash invariants, or
    /// [`StoreError::Sqlite`] on query failure.
    pub fn get_raw_by_ids(&self, ids: &[TorrentId]) -> Result<Vec<RawScannedRow>, StoreError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut sorted_ids: Vec<i64> = ids.iter().map(TorrentId::as_i64).collect();
        sorted_ids.sort_unstable();
        sorted_ids.dedup();

        let mut out = Vec::with_capacity(sorted_ids.len());
        for chunk in sorted_ids.chunks(GET_RAW_BY_IDS_CHUNK_SIZE) {
            let sql = build_get_raw_by_ids_sql(chunk.len());
            let mut stmt = self.conn.prepare_cached(&sql)?;
            let rows = stmt.query(params_from_iter(chunk.iter().copied()))?;
            collect_validated_raw_rows(rows, &mut out)?;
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

    /// Performs an `O(1)` readability check against `torrents` (`SELECT MAX(id) FROM torrents`).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::IntegerRange`] if `MAX(id)` is non-positive, or [`StoreError::Sqlite`]
    /// on query failure.
    pub fn health_check(&self) -> Result<(), StoreError> {
        query_max_id(&self.conn)?;
        Ok(())
    }

    /// Captures a WAL-consistent `(COUNT(*), pending_delta)` snapshot in a `BEGIN DEFERRED` read
    /// transaction for `v1 -> v2` backfill, returning early if `torrent_count` is already
    /// populated or if cancelled via [`BackfillCancellation`].
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::UnsupportedSchemaVersion`] if the reader opened a `v1` database,
    /// [`StoreError::CorruptRow`] if the singleton `metadata_stats` row is missing,
    /// [`StoreError::IntegerRange`] if `torrent_count` is negative, or [`StoreError::Sqlite`] on
    /// SQLite query failure (other than cancellation interrupt).
    pub fn snapshot_count_for_backfill(
        &self,
        cancel: &BackfillCancellation,
    ) -> Result<BackfillSnapshot, StoreError> {
        if self.schema_version < CURRENT_SCHEMA_VERSION {
            return Err(StoreError::UnsupportedSchemaVersion {
                found: self.schema_version,
                supported: CURRENT_SCHEMA_VERSION,
            });
        }

        let Some(_interrupt_guard) = cancel.register_interrupt(&self.conn) else {
            return Ok(BackfillSnapshot::Cancelled);
        };

        let tx = self.conn.unchecked_transaction()?;
        let stats_opt: Option<(Option<i64>, i64)> = match tx
            .query_row(
                "SELECT torrent_count, pending_delta FROM metadata_stats WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
        {
            Ok(row) => row,
            Err(err) if is_operation_interrupted(&err) && cancel.is_cancelled() => {
                drop(tx);
                return Ok(BackfillSnapshot::Cancelled);
            }
            Err(err) => return Err(StoreError::Sqlite(err)),
        };

        let Some((torrent_count_opt, snap_delta)) = stats_opt else {
            return Err(StoreError::CorruptRow(
                "missing metadata_stats singleton row".to_owned(),
            ));
        };
        if let Some(raw) = torrent_count_opt {
            let _ = from_sqlite_nonneg_i64("torrent_count", raw)?;
            drop(tx);
            return Ok(BackfillSnapshot::AlreadyPopulated);
        }

        if cancel.is_cancelled() {
            drop(tx);
            return Ok(BackfillSnapshot::Cancelled);
        }

        match tx.query_row("SELECT COUNT(*) FROM torrents", [], |row| {
            row.get::<_, i64>(0)
        }) {
            Ok(snap_count) => {
                drop(tx);
                Ok(BackfillSnapshot::Counted {
                    snap_count,
                    snap_delta,
                })
            }
            Err(err) if is_operation_interrupted(&err) && cancel.is_cancelled() => {
                drop(tx);
                Ok(BackfillSnapshot::Cancelled)
            }
            Err(err) => Err(StoreError::Sqlite(err)),
        }
    }

    /// Returns `O(1)` summary statistics (`max_id`, `torrent_count`, `db_size_bytes`) for
    /// `metadata.db`.
    ///
    /// On `v2` databases, reads `MAX(id)` and `metadata_stats.torrent_count` in a single
    /// WAL-consistent query (falling back to `max_id` while `v1 -> v2` backfill is still pending).
    /// On un-upgraded `v1` databases, returns `max_id` for `torrent_count` in `O(1)`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::CorruptRow`] if a `v2` database is missing the singleton
    /// `metadata_stats` row, [`StoreError::Sqlite`] on SQLite query failure,
    /// [`StoreError::IntegerRange`] on invalid integer columns, or [`StoreError::Io`] on stat
    /// failure.
    pub fn stats(&self) -> Result<MetadataDbStats, StoreError> {
        let (max_id, torrent_count) = if self.schema_version >= CURRENT_SCHEMA_VERSION {
            let (max_opt, count_opt): (Option<i64>, Option<i64>) = match self.conn.query_row(
                "SELECT (SELECT MAX(id) FROM torrents), torrent_count FROM metadata_stats WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            ) {
                Ok(pair) => pair,
                Err(rusqlite::Error::QueryReturnedNoRows) => {
                    return Err(StoreError::CorruptRow(
                        "missing metadata_stats singleton row".to_owned(),
                    ));
                }
                Err(err) => return Err(StoreError::Sqlite(err)),
            };
            let max_id = match max_opt {
                None => 0,
                Some(v) => TorrentId::try_from_i64(v)?.get(),
            };
            let torrent_count = match count_opt {
                Some(raw) => from_sqlite_nonneg_i64("torrent_count", raw)?,
                None => max_id,
            };
            (max_id, torrent_count)
        } else {
            let max_id = query_max_id(&self.conn)?;
            (max_id, max_id)
        };
        let db_size_bytes = fs::metadata(&self.path)?.len();
        Ok(MetadataDbStats {
            max_id,
            torrent_count,
            db_size_bytes,
        })
    }

    /// Returns the observed `PRAGMA user_version` of the opened database.
    #[must_use]
    pub const fn schema_version(&self) -> i32 {
        self.schema_version
    }

    /// Returns the filesystem path of the SQLite database file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns `true` when the underlying SQLite connection is in autocommit mode (no open
    /// transaction).
    #[must_use]
    pub(crate) fn is_autocommit(&self) -> bool {
        self.conn.is_autocommit()
    }

    #[cfg(test)]
    pub(crate) fn begin_uncommitted_tx_for_test(&self) -> Result<(), StoreError> {
        self.conn.execute_batch("BEGIN")?;
        Ok(())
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
        scan_dht_hashes_after_on(&self.conn, min_v1_exclusive)
    }
}

fn scan_dht_hashes_after_on(
    conn: &Connection,
    min_v1_exclusive: Option<InfoHashV1>,
) -> Result<HashSet<DhtHash>, StoreError> {
    let mut stmt = conn.prepare_cached("SELECT id, v1_hash, v2_hash FROM torrents")?;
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

fn build_get_raw_by_ids_sql(count: usize) -> String {
    debug_assert!(count > 0 && count <= GET_RAW_BY_IDS_CHUNK_SIZE);
    let prefix = SELECT_RAW_COLUMNS_FROM_TORRENTS.trim();
    let where_prefix = " WHERE id IN (";
    let suffix = ") ORDER BY id ASC";
    let mut sql = String::with_capacity(
        prefix.len() + where_prefix.len() + count.saturating_mul(3) + suffix.len(),
    );
    sql.push_str(prefix);
    sql.push_str(where_prefix);
    for idx in 0..count {
        if idx > 0 {
            sql.push_str(", ");
        }
        sql.push('?');
    }
    sql.push_str(suffix);
    sql
}

fn collect_validated_raw_rows(
    mut rows: Rows<'_>,
    out: &mut Vec<RawScannedRow>,
) -> Result<(), StoreError> {
    while let Some(row) = rows.next()? {
        let cols = extract_raw_columns(row)?;
        out.push(validate_raw_columns(cols)?);
    }
    Ok(())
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

fn hydrate_optional_raw(
    row_opt: Option<rusqlite::Result<RawRowColumns>>,
) -> Result<Option<StoredTorrent>, StoreError> {
    let Some(raw_res) = row_opt else {
        return Ok(None);
    };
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

fn ensure_v2_schema_in_tx(conn: &mut Connection) -> Result<(), StoreError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let tx_version: i32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    match tx_version {
        0 => init_v2_fresh(&tx)?,
        1 => migrate_v1_to_v2(&tx)?,
        CURRENT_SCHEMA_VERSION => {}
        other => {
            return Err(StoreError::UnsupportedSchemaVersion {
                found: other,
                supported: CURRENT_SCHEMA_VERSION,
            });
        }
    }
    tx.commit()?;
    Ok(())
}

fn init_v2_fresh(tx: &Transaction<'_>) -> Result<(), StoreError> {
    tx.execute_batch(CREATE_TORRENTS_TABLE_SQL)?;
    tx.execute_batch(CREATE_METADATA_STATS_SQL)?;
    tx.execute(
        "INSERT OR IGNORE INTO metadata_stats (id, torrent_count, pending_delta) VALUES (1, 0, 0)",
        [],
    )?;
    tx.execute_batch(CREATE_TORRENTS_TRIGGERS_SQL)?;
    tx.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION)?;
    Ok(())
}

fn migrate_v1_to_v2(tx: &Transaction<'_>) -> Result<(), StoreError> {
    tx.execute_batch(CREATE_METADATA_STATS_SQL)?;
    let max_opt: Option<i64> =
        tx.query_row("SELECT MAX(id) FROM torrents", [], |row| row.get(0))?;
    let initial_count: Option<i64> = if max_opt.is_none() { Some(0) } else { None };
    tx.execute(
        "INSERT OR IGNORE INTO metadata_stats (id, torrent_count, pending_delta) VALUES (1, ?1, 0)",
        [initial_count],
    )?;
    tx.execute_batch(CREATE_TORRENTS_TRIGGERS_SQL)?;
    tx.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION)?;
    Ok(())
}

fn is_operation_interrupted(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(ffi_err, _)
            if ffi_err.code == rusqlite::ErrorCode::OperationInterrupted
    )
}

fn configure_wal_pragmas(
    conn: &Connection,
    cfg: &SqliteConfigResolved,
    apply_page_size: bool,
) -> Result<(), StoreError> {
    if apply_page_size {
        conn.pragma_update(None, "page_size", cfg.page_size.as_u32())?;
    }
    let current_mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    if !current_mode.eq_ignore_ascii_case("wal") {
        let mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(StoreError::Io(io::Error::other(format!(
                "failed to enable SQLite WAL journal_mode: got '{mode}'"
            ))));
        }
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
                supported: 2
            })
        ));

        // Negative and future user_version values rejected by both store and reader without mutating DB.
        for bad_ver in [-1_i32, 3] {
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
                    supported: 2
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
                    supported: 2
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
    fn scan_dht_hashes_after_store_and_reader_parity() {
        let dir = TempDir::new().expect("tempdir");
        let db_path = dir.path().join("meta.db");
        let cfg = test_sqlite_cfg(SqlitePageSize::B4096);
        let mut store = SqliteMetadataStore::open(&db_path, &cfg).expect("open db");

        let v1_low = InfoHashV1::new([0x10; 20]);
        let v1_high = InfoHashV1::new([0x30; 20]);
        let v2_only = InfoHashV2::new([0xaa; 32]);
        let hyb_v1_low = InfoHashV1::new([0x05; 20]);
        let hyb_v2 = InfoHashV2::new([0xbb; 32]);
        let v1_bound = InfoHashV1::new([0x20; 20]);

        let recs = [
            NewTorrentRecord::new(
                InfoHash::V1(v1_low),
                "v1_low".to_owned(),
                100,
                StoredFilesLayout::SingleFile,
                false,
                None,
                1_700_000_000,
                1,
            )
            .unwrap(),
            NewTorrentRecord::new(
                InfoHash::V1(v1_high),
                "v1_high".to_owned(),
                100,
                StoredFilesLayout::SingleFile,
                false,
                None,
                1_700_000_000,
                1,
            )
            .unwrap(),
            NewTorrentRecord::new(
                InfoHash::V2(v2_only),
                "v2_only".to_owned(),
                100,
                StoredFilesLayout::SingleFile,
                false,
                None,
                1_700_000_000,
                1,
            )
            .unwrap(),
            NewTorrentRecord::new(
                InfoHash::Hybrid {
                    v1: hyb_v1_low,
                    v2: hyb_v2,
                },
                "hybrid".to_owned(),
                100,
                StoredFilesLayout::SingleFile,
                false,
                None,
                1_700_000_000,
                1,
            )
            .unwrap(),
        ];
        let prepared: Vec<PreparedAppend<'_>> = recs
            .iter()
            .map(|r| PreparedAppend::new(r, None).unwrap())
            .collect();
        store.append_batch(&prepared).expect("append batch");

        let reader = store.open_reader().expect("open reader");
        assert_eq!(
            reader.scan_dht_hashes_after(None).expect("reader all"),
            store.scan_dht_hashes_after(None).expect("store all")
        );
        assert_eq!(
            reader
                .scan_dht_hashes_after(Some(v1_bound))
                .expect("reader bounded"),
            store
                .scan_dht_hashes_after(Some(v1_bound))
                .expect("store bounded")
        );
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

    fn create_v1_db_with_ids(path: &Path, rows: &[(i64, u8)]) {
        let conn = Connection::open(path).expect("open v1 db");
        conn.execute_batch(
            "PRAGMA user_version = 1;
             CREATE TABLE torrents (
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
             );",
        )
        .expect("create v1 schema");
        let single_flag = i64::from(TorrentFlags::IS_SINGLE_FILE.bits());
        for &(id, seed) in rows {
            let v1 = [seed; 20];
            conn.execute(
                "INSERT INTO torrents (id, v1_hash, v2_hash, name, total_size, file_count, source, flags, discovered_at, files_zstd)
                 VALUES (?1, ?2, NULL, ?3, 1024, 1, 'dht', ?4, 1700000000, NULL)",
                params![id, v1.as_slice(), format!("v1_row_{id}"), single_flag],
            )
            .expect("insert v1 row");
        }
    }

    fn exact_sql_count(conn: &Connection) -> u64 {
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM torrents", [], |row| row.get(0))
            .expect("count(*)");
        u64::try_from(count).expect("non-negative count")
    }

    fn metadata_stats_row(conn: &Connection) -> Option<(Option<i64>, i64)> {
        conn.query_row(
            "SELECT torrent_count, pending_delta FROM metadata_stats WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .expect("query metadata_stats")
    }

    #[test]
    fn v1_to_v2_instant_migration_empty_and_populated_gapped_ids_and_concurrent_open() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = test_sqlite_cfg(SqlitePageSize::B4096);

        // 1. Empty v1 DB -> v2 initializes (1, 0, 0) immediately without backfill needed.
        let empty_v1 = dir.path().join("empty_v1.db");
        create_v1_db_with_ids(&empty_v1, &[]);
        let store_empty = SqliteMetadataStore::open(&empty_v1, &cfg).expect("upgrade empty v1");
        assert_eq!(metadata_stats_row(&store_empty.conn), Some((Some(0), 0)));
        let reader_empty = store_empty.open_reader().expect("reader");
        assert_eq!(reader_empty.schema_version(), 2);
        assert_eq!(reader_empty.stats().expect("stats").torrent_count, 0);
        assert_eq!(
            reader_empty
                .snapshot_count_for_backfill(&BackfillCancellation::new())
                .expect("snapshot"),
            BackfillSnapshot::AlreadyPopulated
        );

        // 2. Populated v1 WAL DB with gapped IDs -> v2 sets (1, NULL, 0) in <1 ms, stats() falls back to max_id.
        let pop_v1 = dir.path().join("pop_v1.db");
        create_v1_db_with_ids(&pop_v1, &[(1, 1), (2, 2), (7, 3), (15, 4)]);
        {
            let conn = Connection::open(&pop_v1).expect("open pop_v1 for wal");
            let _: String = conn
                .query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))
                .expect("enable wal on v1");
        }

        // Concurrent opens race cleanly on v1 -> v2 upgrade.
        let p1 = pop_v1.clone();
        let p2 = pop_v1.clone();
        let cfg1 = cfg.clone();
        let cfg2 = cfg.clone();
        let t1 = std::thread::spawn(move || SqliteMetadataStore::open(&p1, &cfg1));
        let t2 = std::thread::spawn(move || SqliteMetadataStore::open(&p2, &cfg2));
        let store_pop = t1.join().expect("t1").expect("open 1");
        let store_pop2 = t2.join().expect("t2").expect("open 2");
        drop(store_pop2);

        let user_ver: i32 = store_pop
            .conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .expect("user_version");
        assert_eq!(user_ver, CURRENT_SCHEMA_VERSION);
        assert_eq!(metadata_stats_row(&store_pop.conn), Some((None, 0)));

        let reader_pop = store_pop.open_reader().expect("reader pop");
        let pre_stats = reader_pop.stats().expect("pre-backfill stats");
        assert_eq!(pre_stats.max_id, 15);
        assert_eq!(pre_stats.torrent_count, 15);
        reader_pop.health_check().expect("health check");
    }

    #[test]
    fn open_readonly_supports_v1_and_v2_and_health_check_fails_closed() {
        let dir = TempDir::new().expect("tempdir");
        let v1_path = dir.path().join("unupgraded_v1.db");
        create_v1_db_with_ids(&v1_path, &[(1, 10), (10, 20)]);

        let reader_v1 = SqliteMetadataReader::open_readonly(&v1_path).expect("open v1 readonly");
        assert_eq!(reader_v1.schema_version(), 1);
        reader_v1.health_check().expect("v1 health_check");
        let stats_v1 = reader_v1.stats().expect("v1 O(1) stats");
        assert_eq!(stats_v1.max_id, 10);
        assert_eq!(stats_v1.torrent_count, 10);
        assert!(matches!(
            reader_v1.snapshot_count_for_backfill(&BackfillCancellation::new()),
            Err(StoreError::UnsupportedSchemaVersion {
                found: 1,
                supported: 2
            })
        ));

        // Broken v2 DB missing `torrents` table fails health_check closed.
        let broken_path = dir.path().join("broken_v2.db");
        {
            let conn = Connection::open(&broken_path).expect("open broken");
            conn.pragma_update(None, "user_version", 2_i32)
                .expect("set v2");
        }
        let broken_reader =
            SqliteMetadataReader::open_readonly(&broken_path).expect("open broken reader");
        assert!(matches!(
            broken_reader.health_check(),
            Err(StoreError::Sqlite(_))
        ));
    }

    #[test]
    fn backfill_reconciles_concurrent_mutations_and_is_idempotent() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = test_sqlite_cfg(SqlitePageSize::B4096);
        let db_path = dir.path().join("backfill.db");
        create_v1_db_with_ids(&db_path, &[(1, 1), (3, 2), (5, 3), (8, 4), (10, 5)]);

        let mut store = SqliteMetadataStore::open(&db_path, &cfg).expect("open upgraded");
        let reader = store.open_reader().expect("reader");
        let cancel = BackfillCancellation::new();

        // Snapshot WAL state (5 rows, pending_delta = 0).
        let snap = reader
            .snapshot_count_for_backfill(&cancel)
            .expect("snapshot");
        let BackfillSnapshot::Counted {
            snap_count,
            snap_delta,
        } = snap
        else {
            panic!("expected Counted, got {snap:?}");
        };
        assert_eq!(snap_count, 5);
        assert_eq!(snap_delta, 0);

        // Concurrent mutations after WAL snapshot: insert 3, delete 2 -> exact = 6, pending_delta = +1.
        let recs: Vec<NewTorrentRecord> = (20_u8..23)
            .map(|i| v1_record(i, &format!("new_{i}"), StoredFilesLayout::SingleFile))
            .collect();
        let prep: Vec<PreparedAppend<'_>> = recs
            .iter()
            .map(|r| PreparedAppend::new(r, None).expect("prep"))
            .collect();
        store.append_batch(&prep).expect("insert 3");
        store
            .conn
            .execute("DELETE FROM torrents WHERE id IN (1, 5)", [])
            .expect("delete 2");
        assert_eq!(metadata_stats_row(&store.conn), Some((None, 1)));

        let outcome = store
            .apply_backfilled_torrent_count(snap_count, snap_delta)
            .expect("apply backfill");
        assert_eq!(outcome, BackfillOutcome::Backfilled { torrent_count: 6 });
        assert_eq!(metadata_stats_row(&store.conn), Some((Some(6), 0)));
        assert_eq!(reader.stats().expect("stats").torrent_count, 6);
        assert_eq!(exact_sql_count(&store.conn), 6);

        // Idempotent second run must not clobber exact count.
        assert_eq!(
            store
                .apply_backfilled_torrent_count(999, 0)
                .expect("second apply"),
            BackfillOutcome::AlreadyPopulated
        );
        assert_eq!(
            reader.snapshot_count_for_backfill(&cancel).expect("snap 2"),
            BackfillSnapshot::AlreadyPopulated
        );
        assert_eq!(reader.stats().expect("stats 2").torrent_count, 6);

        // Negative net delta during backfill reconciles cleanly too.
        let neg_db = dir.path().join("neg_delta.db");
        create_v1_db_with_ids(&neg_db, &[(1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
        let mut neg_store = SqliteMetadataStore::open(&neg_db, &cfg).expect("open neg");
        let neg_reader = neg_store.open_reader().expect("neg reader");
        let BackfillSnapshot::Counted {
            snap_count: n_count,
            snap_delta: n_delta,
        } = neg_reader
            .snapshot_count_for_backfill(&cancel)
            .expect("neg snap")
        else {
            panic!("expected Counted");
        };
        neg_store
            .conn
            .execute("DELETE FROM torrents WHERE id IN (1, 2, 3)", [])
            .expect("delete 3");
        let r_extra = v1_record(99, "extra", StoredFilesLayout::SingleFile);
        neg_store
            .append_batch(&[PreparedAppend::new(&r_extra, None).unwrap()])
            .expect("insert 1");
        assert_eq!(metadata_stats_row(&neg_store.conn), Some((None, -2)));
        assert_eq!(
            neg_store
                .apply_backfilled_torrent_count(n_count, n_delta)
                .expect("apply neg"),
            BackfillOutcome::Backfilled { torrent_count: 3 }
        );
        assert_eq!(neg_reader.stats().expect("neg stats").torrent_count, 3);
    }

    #[test]
    fn backfill_cancellation_and_corrupt_metadata_stats_fail_closed() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = test_sqlite_cfg(SqlitePageSize::B4096);
        let db_path = dir.path().join("cancel.db");
        create_v1_db_with_ids(&db_path, &[(1, 1), (4, 2)]);

        let mut store = SqliteMetadataStore::open(&db_path, &cfg).expect("open");
        let reader = store.open_reader().expect("reader");

        // 1. Pre-cancelled token returns Cancelled before running COUNT(*).
        let early_cancel = BackfillCancellation::new();
        early_cancel.cancel();
        assert!(early_cancel.is_cancelled());
        assert_eq!(
            reader
                .snapshot_count_for_backfill(&early_cancel)
                .expect("early cancel"),
            BackfillSnapshot::Cancelled
        );
        assert_eq!(metadata_stats_row(&store.conn), Some((None, 0)));

        // 2. InterruptHandle interrupts an active SQLite statement (`nVdbeActive > 0`) when cancel() runs.
        let inflight_cancel = BackfillCancellation::new();
        {
            let _guard = inflight_cancel
                .register_interrupt(&reader.conn)
                .expect("register interrupt");
            let mut stmt = reader
                .conn
                .prepare("WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM c WHERE x < 10000000) SELECT x FROM c")
                .expect("prepare recursive query");
            let mut rows = stmt.query([]).expect("start query");
            assert_eq!(
                rows.next()
                    .expect("first row")
                    .expect("row present")
                    .get::<_, i64>(0)
                    .expect("value"),
                1
            );
            inflight_cancel.cancel();
            let err = rows
                .next()
                .expect_err("registered InterruptHandle must interrupt active SQLite query");
            assert!(is_operation_interrupted(&err), "unexpected error: {err}");
        }

        // 3. Out-of-range reconciled count fails closed with CorruptRow.
        assert!(matches!(
            store.apply_backfilled_torrent_count(0, 5),
            Err(StoreError::CorruptRow(_))
        ));
        assert!(matches!(
            store.apply_backfilled_torrent_count(i64::MAX, -1),
            Err(StoreError::CorruptRow(_))
        ));

        // 4. Missing metadata_stats row fails closed across stats(), snapshot, and apply.
        store
            .conn
            .execute("DELETE FROM metadata_stats", [])
            .expect("delete metadata_stats");
        assert!(matches!(reader.stats(), Err(StoreError::CorruptRow(_))));
        assert!(matches!(
            reader.snapshot_count_for_backfill(&BackfillCancellation::new()),
            Err(StoreError::CorruptRow(_))
        ));
        assert!(matches!(
            store.apply_backfilled_torrent_count(2, 0),
            Err(StoreError::CorruptRow(_))
        ));
    }

    struct TraceStepStats {
        inserted: bool,
        deleted: bool,
    }

    fn run_trace_step(
        store: &mut SqliteMetadataStore,
        next_seed: &mut u64,
        rand_val: u64,
        insert_threshold: u64,
        prefix: &str,
        delete_max: bool,
    ) -> TraceStepStats {
        if rand_val % 10 < insert_threshold {
            let batch_len = usize::try_from((rand_val % 3) + 1).unwrap();
            let recs: Vec<NewTorrentRecord> = (0..batch_len)
                .map(|_| {
                    *next_seed += 1;
                    let s = u8::try_from(*next_seed % 250 + 1).unwrap();
                    v1_record(
                        s,
                        &format!("{prefix}_{next_seed}"),
                        StoredFilesLayout::SingleFile,
                    )
                })
                .collect();
            let prep: Vec<PreparedAppend<'_>> = recs
                .iter()
                .map(|r| PreparedAppend::new(r, None).unwrap())
                .collect();
            store.append_batch(&prep).expect("trace insert");
            TraceStepStats {
                inserted: true,
                deleted: false,
            }
        } else {
            let query = if delete_max {
                "SELECT MAX(id) FROM torrents"
            } else {
                "SELECT MIN(id) FROM torrents"
            };
            let target_id: Option<i64> = store
                .conn
                .query_row(query, [], |row| row.get(0))
                .expect("select target id");
            if let Some(id) = target_id {
                store
                    .conn
                    .execute("DELETE FROM torrents WHERE id = ?1", [id])
                    .expect("trace delete");
                return TraceStepStats {
                    inserted: false,
                    deleted: true,
                };
            }
            TraceStepStats {
                inserted: false,
                deleted: false,
            }
        }
    }

    #[test]
    fn differential_parity_trace_interleaved_inserts_deletes_and_wal_backfill() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = test_sqlite_cfg(SqlitePageSize::B4096);
        let db_path = dir.path().join("trace.db");

        // Seed a populated v1 DB with gapped IDs.
        create_v1_db_with_ids(&db_path, &[(1, 1), (3, 2), (9, 3)]);
        let mut store = SqliteMetadataStore::open(&db_path, &cfg).expect("open v1->v2");
        let reader = store.open_reader().expect("reader");
        let cancel = BackfillCancellation::new();

        let mut rng: u64 = 0x5EED_CAFE_1234_5678;
        let mut next_rand = || -> u64 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        let mut next_seed: u64 = 10;
        let mut seen = [false; 5]; // pre_ins, pre_del, post_ins, post_del, drained

        // Capture WAL snapshot early, then mutate before applying backfill.
        let BackfillSnapshot::Counted {
            snap_count,
            snap_delta,
        } = reader
            .snapshot_count_for_backfill(&cancel)
            .expect("snapshot")
        else {
            panic!("expected Counted");
        };

        for _ in 0..25 {
            let res = run_trace_step(&mut store, &mut next_seed, next_rand(), 5, "t", false);
            seen[0] |= res.inserted;
            seen[1] |= res.deleted;
            assert_eq!(
                reader.stats().expect("pre stats").torrent_count,
                reader.max_id().expect("max_id")
            );
        }

        let outcome = store
            .apply_backfilled_torrent_count(snap_count, snap_delta)
            .expect("apply backfill");
        let expected_after_backfill = exact_sql_count(&store.conn);
        assert_eq!(
            outcome,
            BackfillOutcome::Backfilled {
                torrent_count: expected_after_backfill
            }
        );
        assert_eq!(
            reader
                .stats()
                .expect("stats right after backfill")
                .torrent_count,
            expected_after_backfill
        );

        for step in 0..60 {
            if step == 40 {
                store
                    .conn
                    .execute("DELETE FROM torrents", [])
                    .expect("drain all");
                seen[4] = true;
            } else {
                let res = run_trace_step(&mut store, &mut next_seed, next_rand(), 6, "p", true);
                seen[2] |= res.inserted;
                seen[3] |= res.deleted;
            }

            let stats = reader.stats().expect("post stats");
            let sql_count = exact_sql_count(&store.conn);
            assert_eq!(stats.max_id, store.max_id().expect("sql max_id"));
            assert_eq!(
                stats.torrent_count, sql_count,
                "step {step} parity mismatch"
            );
        }

        assert!(
            seen.into_iter().all(|flag| flag),
            "all trace events must occur"
        );
    }

    #[test]
    fn multi_handle_cancellation_retains_surviving_handles_after_sibling_drop() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = test_sqlite_cfg(SqlitePageSize::B4096);
        let db_path = dir.path().join("multi_cancel.db");
        create_v1_db_with_ids(&db_path, &[(1, 1), (2, 2)]);

        let store = SqliteMetadataStore::open(&db_path, &cfg).expect("open");
        let reader1 = store.open_reader().expect("reader1");
        let reader2 = store.open_reader().expect("reader2");
        let cancel = BackfillCancellation::new();

        let guard1 = cancel.register_interrupt(&reader1.conn).expect("guard1");
        let _guard2 = cancel.register_interrupt(&reader2.conn).expect("guard2");

        // Dropping guard1 must remove ONLY guard1's handle, leaving guard2 active.
        drop(guard1);

        let mut stmt = reader2
            .conn
            .prepare("WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM c WHERE x < 10000000) SELECT x FROM c")
            .expect("prepare");
        let mut rows = stmt.query([]).expect("query");
        assert_eq!(
            rows.next()
                .expect("row 1")
                .expect("some")
                .get::<_, i64>(0)
                .expect("i64"),
            1
        );

        cancel.cancel();
        let err = rows
            .next()
            .expect_err("surviving guard2 handle must still interrupt active query");
        assert!(is_operation_interrupted(&err), "unexpected error: {err}");
    }

    #[test]
    fn find_by_v1_and_v2_after_respect_after_id_and_return_cancelled_on_interrupt() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = test_sqlite_cfg(SqlitePageSize::B4096);
        let db_path = dir.path().join("tail_find.db");

        let v1_first = InfoHashV1::new([0x11; 20]);
        let v1_second = InfoHashV1::new([0x22; 20]);
        let v2_third = InfoHashV2::new([0x33; 32]);
        let v1_missing = InfoHashV1::new([0x99; 20]);

        let mut store = SqliteMetadataStore::open(&db_path, &cfg).expect("open");
        let r1 = NewTorrentRecord::new(
            InfoHash::V1(v1_first),
            "first".to_owned(),
            1000,
            StoredFilesLayout::SingleFile,
            false,
            None,
            1_700_000_001,
            1,
        )
        .unwrap();
        let r2 = NewTorrentRecord::new(
            InfoHash::V1(v1_second),
            "second".to_owned(),
            2000,
            StoredFilesLayout::MultiFile {
                total_files: NonZeroU64::new(1).unwrap(),
                top_files: vec![TorrentFile {
                    path: "file.bin".to_owned(),
                    size: 2000,
                }],
            },
            false,
            Some("dht".to_owned()),
            1_700_000_002,
            2,
        )
        .unwrap();
        let r3 = NewTorrentRecord::new(
            InfoHash::V2(v2_third),
            "third".to_owned(),
            3000,
            StoredFilesLayout::SingleFile,
            false,
            None,
            1_700_000_003,
            3,
        )
        .unwrap();

        let b2 = compress_files(r2.files_to_compress().unwrap()).unwrap();
        let ids = store
            .append_batch(&[
                PreparedAppend::new(&r1, None).unwrap(),
                PreparedAppend::new(&r2, Some(&b2)).unwrap(),
                PreparedAppend::new(&r3, None).unwrap(),
            ])
            .expect("append");
        assert_eq!(ids.len(), 3);

        let reader = store.open_reader().expect("reader");
        let cancel = BackfillCancellation::new();

        // Rows at or before after_id are skipped; rows strictly after after_id are hydrated.
        assert!(
            reader
                .find_by_v1_after(v1_first, Some(ids[0]), &cancel)
                .expect("after id[0]")
                .is_none()
        );
        let found_v1 = reader
            .find_by_v1_after(v1_second, Some(ids[0]), &cancel)
            .expect("find v1")
            .expect("v1 present");
        assert_eq!(found_v1.id, ids[1]);
        assert_eq!(found_v1.name, "second");
        assert_eq!(found_v1.files.len(), 1);

        let found_v2 = reader
            .find_by_v2_after(v2_third, Some(ids[1]), &cancel)
            .expect("find v2")
            .expect("v2 present");
        assert_eq!(found_v2.id, ids[2]);
        assert_eq!(found_v2.name, "third");

        assert!(
            reader
                .find_by_v1_after(v1_missing, None, &cancel)
                .expect("missing")
                .is_none()
        );

        // Pre-cancelled token strictly returns Err(StoreError::Cancelled), never Ok(None).
        let cancelled = BackfillCancellation::new();
        cancelled.cancel();
        assert!(matches!(
            reader.find_by_v1_after(v1_missing, None, &cancelled),
            Err(StoreError::Cancelled)
        ));
        assert!(matches!(
            reader.find_by_v2_after(v2_third, None, &cancelled),
            Err(StoreError::Cancelled)
        ));
    }

    #[test]
    fn get_raw_by_ids_empty_single_and_missing() {
        let dir = TempDir::new().expect("tempdir");
        let db_path = dir.path().join("batch_single.db");
        let mut store =
            SqliteMetadataStore::open(&db_path, &test_sqlite_cfg(SqlitePageSize::B4096))
                .expect("open store");
        let reader = store.open_reader().expect("open reader");

        assert_eq!(reader.get_raw_by_ids(&[]).expect("empty input"), Vec::new());

        let r_single = v1_record(1, "alpha.iso", StoredFilesLayout::SingleFile);
        let ids = store
            .append_batch(&[PreparedAppend::new(&r_single, None).expect("p1")])
            .expect("append");
        let missing = TorrentId::try_from_u64(999).expect("999");

        let one = reader.get_raw_by_ids(&[ids[0]]).expect("single existing");
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].id, ids[0]);
        assert_eq!(one[0].info_hash, r_single.info_hash());
        assert_eq!(one[0].name, "alpha.iso");
        assert_eq!(one[0].total_size, 4_096);
        assert_eq!(one[0].file_count, 1);
        assert_eq!(one[0].source.as_deref(), Some("dht"));
        assert_eq!(one[0].flags, r_single.flags());
        assert_eq!(one[0].discovered_at, r_single.discovered_at());
        assert_eq!(one[0].files_zstd, None);

        assert_eq!(
            reader.get_raw_by_ids(&[missing]).expect("single missing"),
            Vec::new()
        );
    }

    #[test]
    fn get_raw_by_ids_unsorted_duplicates_and_raw_files_zstd() {
        let dir = TempDir::new().expect("tempdir");
        let db_path = dir.path().join("batch_mixed.db");
        let mut store =
            SqliteMetadataStore::open(&db_path, &test_sqlite_cfg(SqlitePageSize::B4096))
                .expect("open store");

        let r_single = v1_record(1, "alpha.iso", StoredFilesLayout::SingleFile);
        let top_files = vec![
            TorrentFile {
                path: "dir/video.mkv".to_owned(),
                size: 3_000,
            },
            TorrentFile {
                path: "dir/subs.srt".to_owned(),
                size: 1_096,
            },
        ];
        let r_hybrid = NewTorrentRecord::new(
            InfoHash::Hybrid {
                v1: InfoHashV1::new([2; 20]),
                v2: InfoHashV2::new([3; 32]),
            },
            "hybrid_pack".to_owned(),
            4_096,
            StoredFilesLayout::MultiFile {
                total_files: NonZeroU64::new(5).expect("non-zero"),
                top_files: top_files.clone(),
            },
            true,
            Some("tracker".to_owned()),
            1_700_000_200,
            11,
        )
        .expect("valid hybrid");
        let compressed = compress_files(&top_files).expect("compress");
        let r_zero_capped = v1_record(
            4,
            "zero_cap_multi",
            StoredFilesLayout::MultiFile {
                total_files: NonZeroU64::new(3).expect("non-zero"),
                top_files: Vec::new(),
            },
        );
        // Fourth row stores arbitrary non-zstd bytes in files_zstd to prove get_raw_by_ids
        // does not decompress files_zstd eagerly.
        let r_uncompressed_probe = v1_record(5, "raw_probe", StoredFilesLayout::SingleFile);

        let ids = store
            .append_batch(&[
                PreparedAppend::new(&r_single, None).expect("p1"),
                PreparedAppend::new(&r_hybrid, Some(&compressed)).expect("p2"),
                PreparedAppend::new(&r_zero_capped, None).expect("p3"),
                PreparedAppend::new(&r_uncompressed_probe, None).expect("p4"),
            ])
            .expect("append");
        let invalid_zstd_payload = b"not-valid-zstd-frame".to_vec();
        store
            .conn
            .execute(
                "UPDATE torrents SET file_count = 2, flags = 0, files_zstd = ?1 WHERE id = ?2",
                params![invalid_zstd_payload.as_slice(), ids[3].as_i64()],
            )
            .expect("set raw non-zstd bytes");

        let reader = store.open_reader().expect("open reader");
        let missing_low = TorrentId::try_from_u64(998).expect("998");
        let missing_high = TorrentId::try_from_u64(999).expect("999");

        let mixed = reader
            .get_raw_by_ids(&[
                ids[3],
                missing_high,
                ids[1],
                ids[0],
                ids[3],
                missing_low,
                ids[2],
                ids[1],
            ])
            .expect("mixed batch");
        assert_eq!(
            mixed.iter().map(|r| r.id).collect::<Vec<_>>(),
            vec![ids[0], ids[1], ids[2], ids[3]]
        );
        assert_eq!(mixed[0].info_hash, r_single.info_hash());
        assert_eq!(mixed[0].files_zstd, None);
        assert_eq!(mixed[1].info_hash, r_hybrid.info_hash());
        assert_eq!(mixed[1].name, "hybrid_pack");
        assert_eq!(mixed[1].file_count, 5);
        assert_eq!(mixed[1].source.as_deref(), Some("tracker"));
        assert_eq!(mixed[1].flags, r_hybrid.flags());
        assert_eq!(mixed[1].discovered_at, r_hybrid.discovered_at());
        assert_eq!(mixed[1].files_zstd.as_deref(), Some(compressed.as_slice()));
        assert_eq!(mixed[1].decompress_files().expect("decompress"), top_files);
        assert_eq!(mixed[2].flags, r_zero_capped.flags());
        assert_eq!(mixed[2].files_zstd, None);
        assert_eq!(
            mixed[3].files_zstd.as_deref(),
            Some(invalid_zstd_payload.as_slice())
        );
    }

    #[test]
    fn get_raw_by_ids_chunk_boundaries_and_cross_chunk_ordering() {
        let dir = TempDir::new().expect("tempdir");
        let db_path = dir.path().join("chunked_batch.db");
        let mut store =
            SqliteMetadataStore::open(&db_path, &test_sqlite_cfg(SqlitePageSize::B4096))
                .expect("open store");

        let total_rows = 1_060_usize;
        let records: Vec<NewTorrentRecord> = (0..total_rows)
            .map(|i| {
                let mut hash = [0_u8; 20];
                let idx_bytes = u64::try_from(i + 1).expect("u64").to_be_bytes();
                hash[..8].copy_from_slice(&idx_bytes);
                NewTorrentRecord::new(
                    InfoHash::V1(InfoHashV1::new(hash)),
                    format!("torrent_{i:04}"),
                    1_024 + u64::try_from(i).expect("u64"),
                    StoredFilesLayout::SingleFile,
                    false,
                    None,
                    1_700_000_000 + u64::try_from(i).expect("u64"),
                    1,
                )
                .expect("valid record")
            })
            .collect();
        let prepared: Vec<PreparedAppend<'_>> = records
            .iter()
            .map(|r| PreparedAppend::new(r, None).expect("prepared"))
            .collect();
        let ids = store.append_batch(&prepared).expect("append 1060 rows");
        let reader = store.open_reader().expect("open reader");

        // Exercise exact chunk boundaries around 500 and > 1000 rows in unsorted order with dupes.
        for count in [499_usize, 500, 501, 1_050] {
            let mut query_ids: Vec<TorrentId> = ids[..count].iter().copied().rev().collect();
            query_ids.push(ids[0]);
            query_ids.push(ids[count / 2]);
            query_ids.push(TorrentId::try_from_u64(9_999_999).expect("missing"));

            let rows = reader.get_raw_by_ids(&query_ids).expect("chunked query");
            assert_eq!(rows.len(), count, "expected exact count for {count}");
            assert!(
                rows.windows(2).all(|w| w[0].id < w[1].id),
                "rows must be strictly ascending for {count}"
            );
            for (idx, row) in rows.iter().enumerate() {
                assert_eq!(row.id, ids[idx]);
                assert_eq!(row.name, format!("torrent_{idx:04}"));
            }
        }
    }

    #[test]
    fn get_raw_by_ids_rejects_corrupt_requested_row() {
        let dir = TempDir::new().expect("tempdir");
        let db_path = dir.path().join("corrupt_batch.db");
        let mut store =
            SqliteMetadataStore::open(&db_path, &test_sqlite_cfg(SqlitePageSize::B4096))
                .expect("open store");

        let valid = v1_record(7, "good_row", StoredFilesLayout::SingleFile);
        let valid_ids = store
            .append_batch(&[PreparedAppend::new(&valid, None).expect("prepared")])
            .expect("append valid");

        // Insert a corrupt row bypassing domain validation (IS_HYBRID without v2_hash).
        let corrupt_flags =
            i64::from((TorrentFlags::IS_SINGLE_FILE | TorrentFlags::IS_HYBRID).bits());
        store
            .conn
            .execute(
                INSERT_TORRENT_SQL,
                params![
                    Some([0x88_u8; 20].as_slice()),
                    None::<&[u8]>,
                    "corrupt_row",
                    10_i64,
                    1_i64,
                    None::<&str>,
                    corrupt_flags,
                    100_i64,
                    None::<&[u8]>
                ],
            )
            .expect("raw insert corrupt row");
        let corrupt_id = TorrentId::try_from_u64(store.max_id().expect("max_id")).expect("id");

        let reader = store.open_reader().expect("open reader");

        // Querying only the valid row succeeds even when a corrupt row exists elsewhere.
        let ok_rows = reader.get_raw_by_ids(&valid_ids).expect("valid-only batch");
        assert_eq!(ok_rows.len(), 1);
        assert_eq!(ok_rows[0].id, valid_ids[0]);

        // Including the corrupt row in a batch returns StoreError::CorruptRow.
        assert!(matches!(
            reader.get_raw_by_ids(&[valid_ids[0], corrupt_id]),
            Err(StoreError::CorruptRow(_))
        ));
    }
}
