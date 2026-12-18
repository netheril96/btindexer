//! Deferred Fjall bulk store for fast sequential HDD ingestion without competing LSM I/O.

use std::collections::HashSet;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use bt_config::{FjallConfigResolved, StorageConfigResolved};
use bt_protocol::id::DhtHash;
use bt_protocol::infohash::{InfoHash, InfoHashV1, InfoHashV2};
use tempfile::TempDir;

use crate::derived::{CommittedTorrentIndex, DerivedStore};
use crate::error::StoreError;
use crate::sqlite::{PreparedAppend, SqliteMetadataStore};
use crate::store::{
    PersistBatchOutcome, StoreLock, replay_sqlite_range, validate_spool_parent_dir,
};
use crate::types::{NewTorrentRecord, SwarmStats, TorrentId, compress_files};

const SPOOL_MAGIC: &[u8; 8] = b"BTISPOOL";
const SPOOL_VERSION: u8 = 1;
const SPOOL_HEADER_LEN: usize = 9;
const SPOOL_TAG_V1: u8 = 1;
const SPOOL_TAG_V2: u8 = 2;
const SPOOL_TAG_HYBRID: u8 = 3;
const SPOOL_IO_BUFFER_BYTES: usize = 256 * 1024;
const SPOOL_REPLAY_BATCH_SIZE: usize = 16_384;

/// Summary returned by [`DeferredBulkStore::open`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BulkOpenReport {
    /// Highest permanent row ID in SQLite `metadata.db` at open time.
    pub initial_sqlite_max_id: u64,
    /// Derived store `last_indexed_id` watermark at open time (`0` when absent/empty).
    pub initial_derived_last_indexed_id: u64,
    /// Number of existing `DhtHash` entries loaded into memory for duplicate suppression.
    pub loaded_known_hashes: usize,
}

/// Summary returned by [`DeferredBulkStore::finalize`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BulkFinalizeReport {
    /// Pre-existing gap rows `(initial_derived_last, initial_sqlite_max_id]` replayed from SQLite.
    pub pre_gap_replayed_rows: u64,
    /// Newly bulk-inserted rows replayed into Fjall from `derived_spool.bin`.
    pub spool_replayed_rows: u64,
    /// Unspooled tail rows replayed from SQLite (e.g. after spool I/O failure).
    pub tail_replayed_rows: u64,
    /// Final SQLite `MAX(id)` after passive WAL checkpoint.
    pub sqlite_max_id: u64,
    /// Final Fjall `meta["last_indexed_id"]` watermark after `sync()`.
    pub derived_last_indexed_id: u64,
}

/// Bulk ingestion store that appends directly to SQLite while spooling derived index entries
/// sequentially to disk and keeping Fjall closed until [`DeferredBulkStore::finalize`].
pub struct DeferredBulkStore {
    sqlite: SqliteMetadataStore,
    spool_writer: BufWriter<File>,
    spool_path: PathBuf,
    spool_temp_dir: TempDir,
    lock: StoreLock,
    derived_dir: PathBuf,
    fjall_cfg: FjallConfigResolved,
    min_v1_exclusive: Option<InfoHashV1>,
    initial_sqlite_max_id: u64,
    known_hashes: HashSet<DhtHash>,
    spooled_bytes: u64,
    spool_poisoned: bool,
    #[cfg(test)]
    fail_next_spool_write: bool,
}

impl fmt::Debug for DeferredBulkStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeferredBulkStore")
            .field("derived_dir", &self.derived_dir)
            .field("spool_path", &self.spool_path)
            .field("initial_sqlite_max_id", &self.initial_sqlite_max_id)
            .field("known_hashes_len", &self.known_hashes.len())
            .field("spooled_bytes", &self.spooled_bytes)
            .field("spool_poisoned", &self.spool_poisoned)
            .finish_non_exhaustive()
    }
}

impl DeferredBulkStore {
    /// Opens a [`DeferredBulkStore`] for bulk ingestion, validating paths and `derived_dir` up
    /// front and immediately closing Fjall until [`DeferredBulkStore::finalize`].
    ///
    /// # Errors
    ///
    /// Returns:
    /// - [`StoreError::InvalidPath`] if `spool_parent_dir` or `cfg.derived_dir` fails path validation.
    /// - [`StoreError::StoreLocked`] if another store or rebuild holds `<derived_dir>.lock`.
    /// - [`StoreError::DerivedCorrupt`] if an existing non-empty `derived_dir` fails validation.
    /// - [`StoreError::DerivedAheadOfMetadata`] if `derived.last_indexed_id() > sqlite.max_id()`.
    /// - [`StoreError::Sqlite`], [`StoreError::CorruptRow`], [`StoreError::Fjall`], or [`StoreError::Io`].
    pub fn open(
        cfg: &StorageConfigResolved,
        spool_parent_dir: &Path,
        min_v1_exclusive: Option<InfoHashV1>,
    ) -> Result<(Self, BulkOpenReport), StoreError> {
        validate_spool_parent_dir(
            spool_parent_dir,
            &cfg.metadata_db_path,
            &cfg.derived_dir,
            &cfg.search_index_dir,
        )?;

        let lock = StoreLock::acquire(&cfg.derived_dir)?;

        if cfg.derived_dir.as_os_str().is_empty() {
            return Err(StoreError::InvalidPath(cfg.derived_dir.clone()));
        }
        let derived_exists_and_non_empty = match fs::metadata(&cfg.derived_dir) {
            Ok(meta) => {
                if !meta.is_dir() {
                    return Err(StoreError::InvalidPath(cfg.derived_dir.clone()));
                }
                fs::read_dir(&cfg.derived_dir)?.next().is_some()
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => false,
            Err(err) => return Err(StoreError::Io(err)),
        };

        let sqlite = SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite)?;
        let initial_sqlite_max_id = sqlite.max_id()?;

        let initial_derived_last_indexed_id = if derived_exists_and_non_empty {
            let derived = DerivedStore::open(&cfg.derived_dir, &cfg.fjall)?;
            let derived_last = derived.last_indexed_id()?;
            if derived_last > initial_sqlite_max_id {
                return Err(StoreError::DerivedAheadOfMetadata {
                    derived_id: derived_last,
                    sqlite_max_id: initial_sqlite_max_id,
                });
            }
            drop(derived);
            derived_last
        } else {
            0
        };

        let known_hashes = sqlite.scan_dht_hashes_after(min_v1_exclusive)?;
        let loaded_known_hashes = known_hashes.len();

        fs::create_dir_all(spool_parent_dir)?;
        let spool_temp_dir = tempfile::Builder::new()
            .prefix("btindexer-import-")
            .tempdir_in(spool_parent_dir)?;
        let spool_path = spool_temp_dir.path().join("derived_spool.bin");
        let spool_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&spool_path)?;
        let mut spool_writer = BufWriter::with_capacity(SPOOL_IO_BUFFER_BYTES, spool_file);
        let mut header = [0u8; SPOOL_HEADER_LEN];
        header[..8].copy_from_slice(SPOOL_MAGIC);
        header[8] = SPOOL_VERSION;
        spool_writer.write_all(&header)?;
        spool_writer.flush()?;

        let store = Self {
            sqlite,
            spool_writer,
            spool_path,
            spool_temp_dir,
            lock,
            derived_dir: cfg.derived_dir.clone(),
            fjall_cfg: cfg.fjall.clone(),
            min_v1_exclusive,
            initial_sqlite_max_id,
            known_hashes,
            spooled_bytes: SPOOL_HEADER_LEN as u64,
            spool_poisoned: false,
            #[cfg(test)]
            fail_next_spool_write: false,
        };
        let report = BulkOpenReport {
            initial_sqlite_max_id,
            initial_derived_last_indexed_id,
            loaded_known_hashes,
        };
        Ok((store, report))
    }

    /// Deduplicates `records`, persists new permanent rows into SQLite, and appends compact
    /// tag-discriminated index records to `derived_spool.bin`.
    ///
    /// # Errors
    ///
    /// Returns:
    /// - [`StoreError::Io`] immediately if a prior spool write failed (`spool_poisoned`), or if
    ///   writing/flushing the current batch to the spool fails.
    /// - [`StoreError::InvalidRecord`] if `min_v1_exclusive` is set and any record has a
    ///   `DhtHash <= bound`.
    /// - [`StoreError::Compression`] / [`StoreError::Sqlite`] / [`StoreError::IntegerRange`].
    pub fn persist_batch(
        &mut self,
        records: &[NewTorrentRecord],
    ) -> Result<PersistBatchOutcome, StoreError> {
        if self.spool_poisoned {
            return Err(StoreError::Io(io::Error::other(
                "derived spool is poisoned after prior write error",
            )));
        }

        if let Some(bound) = self.min_v1_exclusive {
            for rec in records {
                if rec
                    .info_hash()
                    .dht_hashes()
                    .any(|h| h.as_bytes() <= bound.as_bytes())
                {
                    return Err(StoreError::InvalidRecord(
                        "record dht_hash violates min_v1_exclusive resume bound",
                    ));
                }
            }
        }

        if records.is_empty() {
            return Ok(PersistBatchOutcome::default());
        }

        let mut seen_in_batch = HashSet::with_capacity(records.len() * 2);
        let mut unique_new = Vec::with_capacity(records.len());
        for rec in records {
            let is_duplicate = rec
                .info_hash()
                .dht_hashes()
                .any(|h| seen_in_batch.contains(&h) || self.known_hashes.contains(&h));
            if !is_duplicate {
                for h in rec.info_hash().dht_hashes() {
                    seen_in_batch.insert(h);
                }
                unique_new.push(rec);
            }
        }

        if unique_new.is_empty() {
            return Ok(PersistBatchOutcome {
                inserted: Vec::new(),
                skipped_duplicates: records.len(),
            });
        }

        let compressed: Vec<Option<Vec<u8>>> = unique_new
            .iter()
            .map(|rec| rec.files_to_compress().map(compress_files).transpose())
            .collect::<Result<Vec<_>, _>>()?;
        let mut prepared = Vec::with_capacity(unique_new.len());
        for (rec, blob) in unique_new.iter().zip(compressed.iter()) {
            prepared.push(PreparedAppend::new(rec, blob.as_deref())?);
        }

        let ids = self.sqlite.append_batch(&prepared)?;

        let mut inserted = Vec::with_capacity(unique_new.len());
        let mut batch_buf = Vec::with_capacity(unique_new.len() * 41);
        for (&rec, &id) in unique_new.iter().zip(ids.iter()) {
            let info_hash = rec.info_hash();
            for h in info_hash.dht_hashes() {
                self.known_hashes.insert(h);
            }
            inserted.push((id, info_hash));
            encode_spool_record(
                &mut batch_buf,
                id,
                info_hash,
                rec.discovered_at(),
                rec.discovery_peers(),
            );
        }

        if let Err(err) = self.write_spool_batch(&batch_buf) {
            self.spool_poisoned = true;
            return Err(StoreError::Io(err));
        }
        self.spooled_bytes = self
            .spooled_bytes
            .saturating_add(u64::try_from(batch_buf.len()).unwrap_or(0));

        Ok(PersistBatchOutcome {
            skipped_duplicates: records.len() - inserted.len(),
            inserted,
        })
    }

    fn write_spool_batch(&mut self, batch_buf: &[u8]) -> io::Result<()> {
        #[cfg(test)]
        if self.fail_next_spool_write {
            self.fail_next_spool_write = false;
            return Err(io::Error::other("injected derived spool write failure"));
        }
        self.spool_writer.write_all(batch_buf)?;
        self.spool_writer.flush()?;
        Ok(())
    }

    /// Flushes the spool, checkpoints SQLite WAL, opens `DerivedStore`, replays any pre-existing
    /// SQLite gap, replays `derived_spool.bin` in 16,384-row batches (preserving `SwarmStats`),
    /// replays any unspooled tail if needed, syncs Fjall, and releases all handles before the lock.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::DerivedAheadOfMetadata`] if `derived.last_indexed_id() >
    /// initial_sqlite_max_id`, [`StoreError::DerivedCorrupt`] if `derived/` or `derived_spool.bin`
    /// is corrupt or truncated, or [`StoreError::Sqlite`] / [`StoreError::Fjall`] / [`StoreError::Io`].
    pub fn finalize(self) -> Result<BulkFinalizeReport, StoreError> {
        let mut spool_file = if self.spool_poisoned {
            drop(self.spool_writer);
            File::open(&self.spool_path)?
        } else {
            self.spool_writer
                .into_inner()
                .map_err(|err| StoreError::Io(err.into_error()))?
        };

        self.sqlite.wal_checkpoint_passive()?;

        let derived = DerivedStore::open(&self.derived_dir, &self.fjall_cfg)?;
        let derived_last = derived.last_indexed_id()?;
        if derived_last > self.initial_sqlite_max_id {
            return Err(StoreError::DerivedAheadOfMetadata {
                derived_id: derived_last,
                sqlite_max_id: self.initial_sqlite_max_id,
            });
        }

        let (pre_gap_replayed_rows, _) = if derived_last < self.initial_sqlite_max_id {
            replay_sqlite_range(
                &self.sqlite,
                &derived,
                None,
                self.initial_sqlite_max_id,
                None::<&()>,
            )?
        } else {
            (0, derived_last)
        };

        spool_file.seek(SeekFrom::Start(0))?;
        let mut reader =
            BufReader::with_capacity(SPOOL_IO_BUFFER_BYTES, spool_file.take(self.spooled_bytes));
        let spool_replayed_rows = replay_spool_file(&mut reader, self.spooled_bytes, &derived)?;

        let sqlite_max_id = self.sqlite.max_id()?;
        let after_spool_derived = derived.last_indexed_id()?;
        let tail_replayed_rows = if self.spool_poisoned || after_spool_derived < sqlite_max_id {
            let (rows, _) =
                replay_sqlite_range(&self.sqlite, &derived, None, sqlite_max_id, None::<&()>)?;
            rows
        } else {
            0
        };

        derived.sync()?;
        let derived_last_indexed_id = derived.last_indexed_id()?;

        // Explicitly close storage engines before releasing `<derived_dir>.lock`, and close the
        // open spool file handle before deleting the RAII temporary directory.
        drop(derived);
        drop(self.sqlite);
        drop(self.lock);
        drop(reader);
        drop(self.spool_temp_dir);

        Ok(BulkFinalizeReport {
            pre_gap_replayed_rows,
            spool_replayed_rows,
            tail_replayed_rows,
            sqlite_max_id,
            derived_last_indexed_id,
        })
    }

    #[cfg(test)]
    pub(crate) fn spool_path(&self) -> &Path {
        &self.spool_path
    }

    #[cfg(test)]
    pub(crate) fn inject_next_spool_write_failure(&mut self) {
        self.fail_next_spool_write = true;
    }
}

fn encode_spool_record(
    buf: &mut Vec<u8>,
    id: TorrentId,
    info_hash: InfoHash,
    last_seen_at: u64,
    discovery_peers: u32,
) {
    buf.extend_from_slice(&id.to_be_bytes());
    match info_hash {
        InfoHash::V1(v1) => {
            buf.push(SPOOL_TAG_V1);
            buf.extend_from_slice(v1.as_bytes());
        }
        InfoHash::V2(v2) => {
            buf.push(SPOOL_TAG_V2);
            buf.extend_from_slice(v2.as_bytes());
        }
        InfoHash::Hybrid { v1, v2 } => {
            buf.push(SPOOL_TAG_HYBRID);
            buf.extend_from_slice(v1.as_bytes());
            buf.extend_from_slice(v2.as_bytes());
        }
    }
    buf.extend_from_slice(&last_seen_at.to_be_bytes());
    buf.extend_from_slice(&discovery_peers.to_be_bytes());
}

fn replay_spool_file<R: Read>(
    reader: &mut R,
    spooled_bytes: u64,
    derived: &DerivedStore,
) -> Result<u64, StoreError> {
    let mut header = [0u8; SPOOL_HEADER_LEN];
    read_spool_exact(reader, &mut header, "spool header")?;
    if &header[..8] != SPOOL_MAGIC || header[8] != SPOOL_VERSION {
        return Err(StoreError::DerivedCorrupt(format!(
            "invalid derived spool header: {header:02x?}"
        )));
    }

    let mut remaining = spooled_bytes
        .checked_sub(SPOOL_HEADER_LEN as u64)
        .ok_or_else(|| {
            StoreError::DerivedCorrupt("spooled_bytes smaller than spool header".to_owned())
        })?;

    let mut chunk = Vec::with_capacity(SPOOL_REPLAY_BATCH_SIZE);
    let mut replayed_rows = 0_u64;

    while remaining > 0 {
        let mut prefix = [0u8; 9];
        read_spool_exact(reader, &mut prefix, "spool record prefix")?;
        let id_arr: [u8; 8] = prefix[0..8].try_into().expect("8 bytes");
        let id = TorrentId::from_be_bytes(id_arr).map_err(|err| {
            StoreError::DerivedCorrupt(format!("corrupt spool torrent_id: {err}"))
        })?;
        let tag = prefix[8];

        let (info_hash, last_seen_at, discovery_peers, record_bytes) = match tag {
            SPOOL_TAG_V1 => {
                let mut rest = [0u8; 20 + 8 + 4];
                read_spool_exact(reader, &mut rest, "spool v1 record")?;
                let v1 = InfoHashV1::new(rest[0..20].try_into().expect("20 bytes"));
                let last_seen_at = u64::from_be_bytes(rest[20..28].try_into().expect("8 bytes"));
                let discovery_peers = u32::from_be_bytes(rest[28..32].try_into().expect("4 bytes"));
                (InfoHash::V1(v1), last_seen_at, discovery_peers, 41_u64)
            }
            SPOOL_TAG_V2 => {
                let mut rest = [0u8; 32 + 8 + 4];
                read_spool_exact(reader, &mut rest, "spool v2 record")?;
                let v2 = InfoHashV2::new(rest[0..32].try_into().expect("32 bytes"));
                let last_seen_at = u64::from_be_bytes(rest[32..40].try_into().expect("8 bytes"));
                let discovery_peers = u32::from_be_bytes(rest[40..44].try_into().expect("4 bytes"));
                (InfoHash::V2(v2), last_seen_at, discovery_peers, 53_u64)
            }
            SPOOL_TAG_HYBRID => {
                let mut rest = [0u8; 20 + 32 + 8 + 4];
                read_spool_exact(reader, &mut rest, "spool hybrid record")?;
                let v1 = InfoHashV1::new(rest[0..20].try_into().expect("20 bytes"));
                let v2 = InfoHashV2::new(rest[20..52].try_into().expect("32 bytes"));
                let last_seen_at = u64::from_be_bytes(rest[52..60].try_into().expect("8 bytes"));
                let discovery_peers = u32::from_be_bytes(rest[60..64].try_into().expect("4 bytes"));
                (
                    InfoHash::Hybrid { v1, v2 },
                    last_seen_at,
                    discovery_peers,
                    73_u64,
                )
            }
            other => {
                return Err(StoreError::DerivedCorrupt(format!(
                    "unknown derived spool record tag: {other}"
                )));
            }
        };

        remaining = remaining.checked_sub(record_bytes).ok_or_else(|| {
            StoreError::DerivedCorrupt(
                "derived spool record crosses spooled_bytes bound".to_owned(),
            )
        })?;

        chunk.push(CommittedTorrentIndex {
            id,
            info_hash,
            initial_stats: Some(SwarmStats {
                last_seen_at,
                discovery_peers,
                passive_hits_total: 0,
                recent_activity_milli: 0,
            }),
        });

        if chunk.len() == SPOOL_REPLAY_BATCH_SIZE {
            let chunk_last = chunk.last().expect("non-empty chunk").id;
            derived.index_committed_torrents(&chunk, chunk_last)?;
            replayed_rows += u64::try_from(chunk.len()).unwrap_or(0);
            chunk.clear();
        }
    }

    if !chunk.is_empty() {
        let chunk_last = chunk.last().expect("non-empty chunk").id;
        derived.index_committed_torrents(&chunk, chunk_last)?;
        replayed_rows += u64::try_from(chunk.len()).unwrap_or(0);
    }

    Ok(replayed_rows)
}

fn read_spool_exact<R: Read>(
    reader: &mut R,
    buf: &mut [u8],
    label: &str,
) -> Result<(), StoreError> {
    match reader.read_exact(buf) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => Err(StoreError::DerivedCorrupt(
            format!("unexpected EOF while reading {label}"),
        )),
        Err(err) => Err(StoreError::Io(err)),
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU64, NonZeroUsize};
    use std::time::Duration;

    use bt_config::{MemorySizeMb, SqliteConfigResolved, SqlitePageSize, SqliteSynchronous};
    use bt_protocol::metainfo::TorrentFile;

    use super::*;
    use crate::sqlite::SqliteMetadataReader;
    use crate::store::TorrentStore;
    use crate::types::StoredFilesLayout;

    fn test_cfg(root: &Path) -> StorageConfigResolved {
        StorageConfigResolved {
            data_dir: root.to_path_buf(),
            metadata_db_path: root.join("metadata.db"),
            derived_dir: root.join("derived"),
            search_index_dir: root.join("search_index"),
            sqlite: SqliteConfigResolved {
                page_size: SqlitePageSize::B4096,
                synchronous: SqliteSynchronous::Full,
                persist_batch_size: NonZeroUsize::new(100).expect("nz"),
                persist_batch_interval: Duration::from_secs(1),
                wal_checkpoint_interval: Duration::from_secs(60),
            },
            fjall: FjallConfigResolved {
                cache_size: MemorySizeMb::new(16, "cache_mb").expect("valid"),
                write_buffer_size: MemorySizeMb::new(16, "wb_mb").expect("valid"),
                compaction_workers: NonZeroUsize::new(1).expect("nz"),
                stats_flush_interval: Duration::from_secs(60),
            },
            triage_cache: bt_config::TriageCacheConfigResolved {
                memory_size: MemorySizeMb::new(1, "triage_mb").expect("valid"),
            },
        }
    }

    fn v1_hash(seed: u8) -> InfoHashV1 {
        let mut bytes = [0u8; 20];
        bytes[0] = seed;
        bytes[19] = seed.wrapping_mul(3).wrapping_add(1);
        InfoHashV1::new(bytes)
    }

    fn v2_hash(seed: u8) -> InfoHashV2 {
        let mut bytes = [0u8; 32];
        bytes[0] = seed.wrapping_add(100);
        bytes[19] = seed.wrapping_mul(5).wrapping_add(7);
        bytes[31] = seed.wrapping_mul(11).wrapping_add(3);
        InfoHashV2::new(bytes)
    }

    fn make_record(
        info_hash: InfoHash,
        name: &str,
        discovered_at: u64,
        discovery_peers: u32,
    ) -> NewTorrentRecord {
        NewTorrentRecord::new(
            info_hash,
            name.to_owned(),
            2_048,
            StoredFilesLayout::MultiFile {
                total_files: NonZeroU64::new(1).expect("nz"),
                top_files: vec![TorrentFile {
                    path: "file.bin".to_owned(),
                    size: 2_048,
                }],
            },
            false,
            None,
            discovered_at,
            discovery_peers,
        )
        .expect("valid record")
    }

    #[test]
    fn open_fails_fast_on_derived_ahead_or_corrupt_without_mutating_metadata_db() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_cfg(tmp.path());
        let spool_dir = tmp.path().join("spool");

        // Case 1: DerivedAheadOfMetadata (derived_id = 3 > sqlite_max_id = 1).
        {
            let (store, _) = TorrentStore::open(&cfg).expect("open");
            let recs = vec![
                make_record(InfoHash::V1(v1_hash(1)), "r1", 1_000, 5),
                make_record(InfoHash::V1(v1_hash(2)), "r2", 1_001, 6),
                make_record(InfoHash::V1(v1_hash(3)), "r3", 1_002, 7),
            ];
            store.persist_batch(&recs).expect("persist 3");
            store.sync().expect("sync");
        }
        // Replace metadata.db with 1-row DB while derived still has last_indexed_id = 3.
        fs::remove_file(&cfg.metadata_db_path).expect("remove db");
        let _ = fs::remove_file(cfg.data_dir.join("metadata.db-wal"));
        let _ = fs::remove_file(cfg.data_dir.join("metadata.db-shm"));
        {
            let mut sqlite = SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite).unwrap();
            let rec = make_record(InfoHash::V1(v1_hash(10)), "keep-only-1", 2_000, 1);
            let blob = rec
                .files_to_compress()
                .map(compress_files)
                .transpose()
                .unwrap();
            let prep = [PreparedAppend::new(&rec, blob.as_deref()).unwrap()];
            sqlite.append_batch(&prep).unwrap();
        }
        let reader_before = SqliteMetadataReader::open_readonly(&cfg.metadata_db_path).unwrap();
        let stats_before = reader_before.stats().unwrap();
        drop(reader_before);

        let err = DeferredBulkStore::open(&cfg, &spool_dir, None)
            .expect_err("must fail fast on DerivedAheadOfMetadata");
        assert!(matches!(
            err,
            StoreError::DerivedAheadOfMetadata {
                derived_id: 3,
                sqlite_max_id: 1
            }
        ));
        let reader_after = SqliteMetadataReader::open_readonly(&cfg.metadata_db_path).unwrap();
        assert_eq!(reader_after.stats().unwrap().max_id, stats_before.max_id);
        assert_eq!(
            reader_after.stats().unwrap().torrent_count,
            stats_before.torrent_count
        );
        assert_eq!(
            reader_after
                .get_by_id(TorrentId::try_from_u64(1).unwrap())
                .unwrap()
                .unwrap()
                .name,
            "keep-only-1"
        );
        drop(reader_after);

        // Case 2: DerivedCorrupt (corrupt schema_version) -> fails fast without mutating metadata.db.
        fs::remove_dir_all(&cfg.derived_dir).unwrap();
        {
            let db = fjall::Database::builder(&cfg.derived_dir).open().unwrap();
            let ks = db
                .keyspace("meta", fjall::KeyspaceCreateOptions::default)
                .unwrap();
            ks.insert("schema_version", b"bad").unwrap();
            db.persist(fjall::PersistMode::SyncAll).unwrap();
        }
        let err_corrupt = DeferredBulkStore::open(&cfg, &spool_dir, None)
            .expect_err("must fail fast on DerivedCorrupt");
        assert!(matches!(err_corrupt, StoreError::DerivedCorrupt(_)));
        let reader_after_corrupt =
            SqliteMetadataReader::open_readonly(&cfg.metadata_db_path).unwrap();
        assert_eq!(reader_after_corrupt.stats().unwrap().torrent_count, 1);
    }

    #[test]
    fn fresh_bulk_load_v1_v2_hybrid_and_empty_run_and_space_path_preserve_swarm_stats() {
        let tmp = TempDir::new().expect("tempdir");
        let root = tmp.path().join("store with spaces");
        let cfg = test_cfg(&root);
        let spool_dir = root.join("tmp spool");

        // Empty run (0 rows) initializes cleanly and cleans up temp dir.
        {
            let (mut bulk_empty, open_rep) =
                DeferredBulkStore::open(&cfg, &spool_dir, None).expect("open empty bulk");
            assert_eq!(open_rep.initial_sqlite_max_id, 0);
            assert_eq!(open_rep.initial_derived_last_indexed_id, 0);
            assert_eq!(open_rep.loaded_known_hashes, 0);
            // Derived dir was NOT created while ingesting!
            assert!(!cfg.derived_dir.exists());
            assert_eq!(
                bulk_empty.persist_batch(&[]).expect("empty batch"),
                PersistBatchOutcome::default()
            );
            let fin = bulk_empty.finalize().expect("finalize empty");
            assert_eq!(
                fin,
                BulkFinalizeReport {
                    pre_gap_replayed_rows: 0,
                    spool_replayed_rows: 0,
                    tail_replayed_rows: 0,
                    sqlite_max_id: 0,
                    derived_last_indexed_id: 0,
                }
            );
            assert_eq!(fs::read_dir(&spool_dir).unwrap().count(), 0);
        }

        // Fresh bulk load with V1, V2, and Hybrid records (plus in-batch & cross-batch dupes).
        let r_v1 = make_record(InfoHash::V1(v1_hash(1)), "v1-rel", 1_700_000_010, 42);
        let r_v2 = make_record(InfoHash::V2(v2_hash(2)), "v2-rel", 1_700_000_020, 99);
        let r_hyb = make_record(
            InfoHash::Hybrid {
                v1: v1_hash(3),
                v2: v2_hash(3),
            },
            "hyb-rel",
            1_700_000_030,
            7,
        );

        let (mut bulk, _) = DeferredBulkStore::open(&cfg, &spool_dir, None).expect("open bulk");
        let out1 = bulk
            .persist_batch(&[r_v1.clone(), r_v1.clone(), r_v2.clone()])
            .expect("batch 1");
        assert_eq!(out1.inserted.len(), 2);
        assert_eq!(out1.skipped_duplicates, 1);

        let out2 = bulk
            .persist_batch(&[r_v2.clone(), r_hyb.clone()])
            .expect("batch 2");
        assert_eq!(out2.inserted.len(), 1);
        assert_eq!(out2.skipped_duplicates, 1);

        let fin = bulk.finalize().expect("finalize bulk");
        assert_eq!(
            fin,
            BulkFinalizeReport {
                pre_gap_replayed_rows: 0,
                spool_replayed_rows: 3,
                tail_replayed_rows: 0,
                sqlite_max_id: 3,
                derived_last_indexed_id: 3,
            }
        );
        assert_eq!(fs::read_dir(&spool_dir).unwrap().count(), 0);

        // Verify full TorrentStore parity (dht_hash_to_id, SwarmStats, and 0 replayed rows on reopen).
        let (store, open_rep) = TorrentStore::open(&cfg).expect("open TorrentStore");
        assert_eq!(open_rep.sqlite_max_id, 3);
        assert_eq!(open_rep.derived_last_indexed_id, 3);
        assert_eq!(open_rep.replayed_rows, 0);

        let got_v1 = store
            .lookup_by_v1(v1_hash(1), 1_700_000_010)
            .unwrap()
            .expect("v1 found");
        assert_eq!(got_v1.torrent.name, "v1-rel");
        assert_eq!(
            got_v1.stats,
            Some(SwarmStats {
                last_seen_at: 1_700_000_010,
                discovery_peers: 42,
                passive_hits_total: 0,
                recent_activity_milli: 0,
            })
        );

        let got_v2 = store
            .lookup_by_v2(v2_hash(2), 1_700_000_020)
            .unwrap()
            .expect("v2 found");
        assert_eq!(got_v2.torrent.name, "v2-rel");
        assert_eq!(got_v2.stats.unwrap().discovery_peers, 99);

        let got_hyb_v1 = store
            .lookup_by_v1(v1_hash(3), 1_700_000_030)
            .unwrap()
            .expect("hyb v1 found");
        let got_hyb_v2 = store
            .lookup_by_v2(v2_hash(3), 1_700_000_030)
            .unwrap()
            .expect("hyb v2 found");
        assert_eq!(got_hyb_v1.torrent.id, got_hyb_v2.torrent.id);
        assert_eq!(got_hyb_v1.stats.unwrap().discovery_peers, 7);
    }

    #[test]
    fn min_v1_exclusive_enforces_bound_and_deduplicates_overlapping_v1_v2_hybrid() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_cfg(tmp.path());
        let spool_dir = tmp.path().join("spool");
        let bound = InfoHashV1::new([0x50; 20]);

        // Pre-populate SQLite + Derived with:
        // - v1 below bound (0x10)
        // - v1 above bound (0x60)
        // - v2 only (0x70..)
        // - hybrid with v1 below bound (0x20) + v2 (0x80..)
        let pre_v1_low = make_record(
            InfoHash::V1(InfoHashV1::new([0x10; 20])),
            "pre-low",
            1_000,
            1,
        );
        let pre_v1_high = make_record(
            InfoHash::V1(InfoHashV1::new([0x60; 20])),
            "pre-high",
            1_001,
            2,
        );
        let pre_v2 = make_record(
            InfoHash::V2(InfoHashV2::new([0x70; 32])),
            "pre-v2",
            1_002,
            3,
        );
        let pre_hyb = make_record(
            InfoHash::Hybrid {
                v1: InfoHashV1::new([0x20; 20]),
                v2: InfoHashV2::new([0x80; 32]),
            },
            "pre-hyb",
            1_003,
            4,
        );
        {
            let (store, _) = TorrentStore::open(&cfg).unwrap();
            store
                .persist_batch(&[pre_v1_low, pre_v1_high.clone(), pre_v2.clone(), pre_hyb])
                .unwrap();
            store.sync().unwrap();
        }

        let (mut bulk, open_rep) =
            DeferredBulkStore::open(&cfg, &spool_dir, Some(bound)).expect("open with bound");
        assert_eq!(open_rep.initial_sqlite_max_id, 4);
        assert_eq!(open_rep.initial_derived_last_indexed_id, 4);
        // v1_low skipped; v1_high (1) + pre_v2 (1) + pre_hyb (2) = 4 hashes loaded.
        assert_eq!(open_rep.loaded_known_hashes, 4);

        // Reject V1 <= bound, V2 with truncated_dht_hash <= bound, and Hybrid with v1 <= bound or v2_trunc <= bound.
        let bad_v1 = make_record(InfoHash::V1(bound), "bad-v1-eq", 2_000, 1);
        let bad_v2 = make_record(
            InfoHash::V2(InfoHashV2::new([0x40; 32])),
            "bad-v2",
            2_000,
            1,
        );
        let bad_hyb_v1 = make_record(
            InfoHash::Hybrid {
                v1: InfoHashV1::new([0x49; 20]),
                v2: InfoHashV2::new([0x99; 32]),
            },
            "bad-hyb-v1",
            2_000,
            1,
        );
        let bad_hyb_v2 = make_record(
            InfoHash::Hybrid {
                v1: InfoHashV1::new([0x99; 20]),
                v2: InfoHashV2::new([0x49; 32]),
            },
            "bad-hyb-v2",
            2_000,
            1,
        );
        for bad in [bad_v1, bad_v2, bad_hyb_v1, bad_hyb_v2] {
            assert!(matches!(
                bulk.persist_batch(&[bad]),
                Err(StoreError::InvalidRecord(_))
            ));
        }

        // Overlapping V1 > bound, V2 > bound, and Hybrid overlapping pre_hyb's v2 hash must all dedupe!
        let overlap_hyb_via_v2 = make_record(
            InfoHash::Hybrid {
                v1: InfoHashV1::new([0x90; 20]),
                v2: InfoHashV2::new([0x80; 32]), // collides with pre_hyb v2 even though pre_hyb.v1 <= bound!
            },
            "overlap-hyb",
            2_001,
            5,
        );
        let fresh_v1 = make_record(
            InfoHash::V1(InfoHashV1::new([0x91; 20])),
            "fresh-v1",
            2_002,
            12,
        );
        let out = bulk
            .persist_batch(&[pre_v1_high, pre_v2, overlap_hyb_via_v2, fresh_v1])
            .expect("overlapping batch");
        assert_eq!(out.inserted.len(), 1);
        assert_eq!(out.skipped_duplicates, 3);

        let fin = bulk.finalize().expect("finalize");
        assert_eq!(fin.spool_replayed_rows, 1);
        assert_eq!(fin.sqlite_max_id, 5);
        assert_eq!(fin.derived_last_indexed_id, 5);
    }

    #[test]
    fn pre_existing_crash_gap_replays_bounded_before_spool_with_swarm_stats() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_cfg(tmp.path());
        let spool_dir = tmp.path().join("spool");

        // Rows 1..=2 persisted to both SQLite and Derived.
        {
            let (store, _) = TorrentStore::open(&cfg).unwrap();
            let r1 = make_record(InfoHash::V1(v1_hash(1)), "r1", 1_000, 10);
            let r2 = make_record(InfoHash::V1(v1_hash(2)), "r2", 1_001, 20);
            store.persist_batch(&[r1, r2]).unwrap();
            store.sync().unwrap();
        }
        // Simulate crash gap: rows 3..=4 committed only to SQLite (`derived.last_indexed_id == 2`).
        {
            let mut sqlite = SqliteMetadataStore::open(&cfg.metadata_db_path, &cfg.sqlite).unwrap();
            let r3 = make_record(InfoHash::V1(v1_hash(3)), "r3", 1_002, 30);
            let r4 = make_record(InfoHash::V1(v1_hash(4)), "r4", 1_003, 40);
            let b3 = r3
                .files_to_compress()
                .map(compress_files)
                .transpose()
                .unwrap();
            let b4 = r4
                .files_to_compress()
                .map(compress_files)
                .transpose()
                .unwrap();
            let prep = [
                PreparedAppend::new(&r3, b3.as_deref()).unwrap(),
                PreparedAppend::new(&r4, b4.as_deref()).unwrap(),
            ];
            sqlite.append_batch(&prep).unwrap();
        }

        let (mut bulk, open_rep) = DeferredBulkStore::open(&cfg, &spool_dir, None).unwrap();
        assert_eq!(open_rep.initial_sqlite_max_id, 4);
        assert_eq!(open_rep.initial_derived_last_indexed_id, 2);

        // Bulk run inserts rows 5..=6 (and tries to duplicate row 4 from crash gap -> skipped!).
        let r4_dup = make_record(InfoHash::V1(v1_hash(4)), "r4-dup", 9_999, 999);
        let r5 = make_record(InfoHash::V1(v1_hash(5)), "r5", 2_005, 55);
        let r6 = make_record(InfoHash::V2(v2_hash(6)), "r6", 2_006, 66);
        let out = bulk.persist_batch(&[r4_dup, r5, r6]).unwrap();
        assert_eq!(out.inserted.len(), 2);
        assert_eq!(out.skipped_duplicates, 1);

        let fin = bulk.finalize().unwrap();
        assert_eq!(fin.pre_gap_replayed_rows, 2);
        assert_eq!(fin.spool_replayed_rows, 2);
        assert_eq!(fin.tail_replayed_rows, 0);
        assert_eq!(fin.sqlite_max_id, 6);
        assert_eq!(fin.derived_last_indexed_id, 6);

        let (store, _) = TorrentStore::open(&cfg).unwrap();
        // Row 3..=4 indexed from SQLite; row 5..=6 indexed from spool WITH SwarmStats!
        assert!(store.lookup_by_v1(v1_hash(3), 3_000).unwrap().is_some());
        let got_5 = store.lookup_by_v1(v1_hash(5), 2_005).unwrap().unwrap();
        assert_eq!(got_5.stats.unwrap().discovery_peers, 55);
        let got_6 = store.lookup_by_v2(v2_hash(6), 2_006).unwrap().unwrap();
        assert_eq!(got_6.stats.unwrap().discovery_peers, 66);
    }

    #[test]
    fn spool_replay_handles_multi_chunk_16k_boundary_and_corrupt_spool_and_poisoned_recovery() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_cfg(tmp.path());
        let spool_dir = tmp.path().join("spool");

        // 1. Multi-chunk (> 16,384 rows) spool replay.
        {
            let (mut bulk, _) = DeferredBulkStore::open(&cfg, &spool_dir, None).unwrap();
            let count = SPOOL_REPLAY_BATCH_SIZE + 5;
            let mut recs = Vec::with_capacity(count);
            for i in 0..count {
                let mut bytes = [0u8; 20];
                bytes[0..8].copy_from_slice(&(i as u64 + 1).to_be_bytes());
                recs.push(
                    NewTorrentRecord::new(
                        InfoHash::V1(InfoHashV1::new(bytes)),
                        format!("bulk-{i}"),
                        1_024,
                        StoredFilesLayout::SingleFile,
                        false,
                        None,
                        1_700_000_000,
                        u32::try_from(i % 100).unwrap(),
                    )
                    .unwrap(),
                );
            }
            let out = bulk.persist_batch(&recs).unwrap();
            assert_eq!(out.inserted.len(), count);
            let fin = bulk.finalize().unwrap();
            assert_eq!(fin.spool_replayed_rows, count as u64);
            assert_eq!(fin.derived_last_indexed_id, count as u64);
        }

        // 2. Corrupt spool within spooled_bytes -> DerivedCorrupt on finalize.
        {
            let tmp_c = TempDir::new().expect("tempdir corrupt");
            let cfg_c = test_cfg(tmp_c.path());
            let spool_c = tmp_c.path().join("spool");
            let (mut bulk, _) = DeferredBulkStore::open(&cfg_c, &spool_c, None).unwrap();
            let rec = make_record(InfoHash::V1(v1_hash(1)), "c1", 1_000, 1);
            bulk.persist_batch(&[rec]).unwrap();
            // Truncate spool file on disk below spooled_bytes.
            fs::OpenOptions::new()
                .write(true)
                .open(bulk.spool_path())
                .unwrap()
                .set_len(12)
                .unwrap();
            let err = bulk.finalize().expect_err("corrupt spool must fail");
            assert!(matches!(err, StoreError::DerivedCorrupt(_)));
            // TempDir cleaned up even on error.
            assert_eq!(fs::read_dir(&spool_c).unwrap().count(), 0);
        }

        // 3. spool_poisoned tail recovery: batch 1 spooled, batch 2 commits to SQLite then spool fails.
        {
            let tmp_p = TempDir::new().expect("tempdir poison");
            let cfg_p = test_cfg(tmp_p.path());
            let spool_p = tmp_p.path().join("spool");
            let (mut bulk, _) = DeferredBulkStore::open(&cfg_p, &spool_p, None).unwrap();
            let r1 = make_record(InfoHash::V1(v1_hash(1)), "p1", 1_000, 11);
            bulk.persist_batch(&[r1]).unwrap();

            bulk.inject_next_spool_write_failure();
            let r2 = make_record(InfoHash::V1(v1_hash(2)), "p2", 1_001, 22);
            let err2 = bulk
                .persist_batch(std::slice::from_ref(&r2))
                .expect_err("injected spool error");
            assert!(matches!(err2, StoreError::Io(_)));
            // Subsequent persist_batch fails fast while poisoned.
            let r3 = make_record(InfoHash::V1(v1_hash(3)), "p3", 1_002, 33);
            assert!(matches!(bulk.persist_batch(&[r3]), Err(StoreError::Io(_))));

            // finalize() recovers row 1 from spool (with SwarmStats) and row 2 from SQLite tail!
            let fin = bulk
                .finalize()
                .expect("poisoned finalize must recover tail");
            assert_eq!(fin.spool_replayed_rows, 1);
            assert_eq!(fin.tail_replayed_rows, 1);
            assert_eq!(fin.sqlite_max_id, 2);
            assert_eq!(fin.derived_last_indexed_id, 2);

            let (store, _) = TorrentStore::open(&cfg_p).unwrap();
            assert_eq!(
                store
                    .lookup_by_v1(v1_hash(1), 1_000)
                    .unwrap()
                    .unwrap()
                    .stats
                    .unwrap()
                    .discovery_peers,
                11
            );
            assert!(store.lookup_by_v1(v1_hash(2), 1_001).unwrap().is_some());
        }
    }

    #[test]
    fn open_enforces_store_locked_and_rejects_unsafe_spool_dirs() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_cfg(tmp.path());
        let spool_dir = tmp.path().join("spool");

        let (live, _) = TorrentStore::open(&cfg).unwrap();
        let locked_err = DeferredBulkStore::open(&cfg, &spool_dir, None)
            .expect_err("must fail fast with StoreLocked");
        assert!(matches!(locked_err, StoreError::StoreLocked(_)));
        drop(live);

        // Reject derived_dir and metadata.db as spool_parent_dir.
        assert!(matches!(
            DeferredBulkStore::open(&cfg, &cfg.derived_dir, None),
            Err(StoreError::InvalidPath(_))
        ));
        assert!(matches!(
            DeferredBulkStore::open(&cfg, &cfg.metadata_db_path, None),
            Err(StoreError::InvalidPath(_))
        ));
    }

    #[test]
    fn deferred_bulk_store_maintains_v2_exact_torrent_count_parity() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_cfg(tmp.path());
        let spool_dir = tmp.path().join("spool");

        let (mut bulk, _) = DeferredBulkStore::open(&cfg, &spool_dir, None).expect("open bulk");
        let r1 = make_record(InfoHash::V1(v1_hash(10)), "bulk_1", 1_000, 1);
        let r2 = make_record(InfoHash::V1(v1_hash(11)), "bulk_2", 1_001, 2);
        let r_dup = make_record(InfoHash::V1(v1_hash(10)), "bulk_dup", 1_002, 3);
        let r3 = make_record(InfoHash::V2(v2_hash(12)), "bulk_3", 1_003, 4);

        let out = bulk.persist_batch(&[r1, r2, r_dup, r3]).expect("persist");
        assert_eq!(out.inserted.len(), 3);
        assert_eq!(out.skipped_duplicates, 1);
        bulk.finalize().expect("finalize");

        let reader = SqliteMetadataReader::open_readonly(&cfg.metadata_db_path).expect("reader");
        assert_eq!(reader.schema_version(), 2);
        let stats = reader.stats().expect("stats");
        assert_eq!(stats.max_id, 3);
        assert_eq!(stats.torrent_count, 3);

        let (store, _) = TorrentStore::open(&cfg).expect("open store");
        assert_eq!(
            store
                .backfill_torrent_count_if_needed(&crate::BackfillCancellation::new())
                .expect("already populated"),
            crate::BackfillOutcome::AlreadyPopulated
        );
    }
}
