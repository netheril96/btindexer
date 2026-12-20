//! Disposable Fjall v3 LSM derived store (`dht_hash_to_id`, `triage_state`, `swarm_stats`, `meta`).

use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use bt_config::FjallConfigResolved;
use bt_protocol::id::DhtHash;
use bt_protocol::infohash::InfoHash;
use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode};

use crate::error::StoreError;
use crate::types::{SwarmStats, TorrentId, TriageRecord};

/// Current derived store schema version stored in `meta["schema_version"]`.
pub const DERIVED_SCHEMA_VERSION: u32 = 1;

/// Fjall keyspace mapping 20-byte `DhtHash` -> 8-byte big-endian `TorrentId`.
pub const KEYSPACE_DHT_HASH_TO_ID: &str = "dht_hash_to_id";

/// Fjall keyspace mapping 20-byte `DhtHash` -> 10-byte big-endian `TriageRecord`.
pub const KEYSPACE_TRIAGE_STATE: &str = "triage_state";

/// Fjall keyspace mapping 8-byte big-endian `TorrentId` -> 24-byte big-endian `SwarmStats`.
pub const KEYSPACE_SWARM_STATS: &str = "swarm_stats";

/// Fjall metadata keyspace storing `schema_version` and `last_indexed_id`.
pub const KEYSPACE_META: &str = "meta";

/// Key in `meta` holding big-endian `u32` [`DERIVED_SCHEMA_VERSION`].
pub const META_KEY_SCHEMA_VERSION: &[u8] = b"schema_version";

/// Key in `meta` holding big-endian `u64` highest indexed [`TorrentId`].
pub const META_KEY_LAST_INDEXED_ID: &[u8] = b"last_indexed_id";

const DATA_KEYSPACE_MIN_MEMTABLE_BYTES: u64 = 4 * 1024 * 1024;
const META_KEYSPACE_MEMTABLE_BYTES: u64 = 1024 * 1024;
const MAX_SQLITE_INT: u64 = i64::MAX as u64;

/// Entry indexed into Fjall after its permanent SQLite row has been committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommittedTorrentIndex {
    /// Assigned permanent SQLite [`TorrentId`].
    pub id: TorrentId,
    /// Canonical v1, v2, or hybrid info-hash whose [`DhtHash`] keys will be indexed.
    pub info_hash: InfoHash,
    /// Optional initial [`SwarmStats`] written into `swarm_stats` (for example on fresh capture).
    pub initial_stats: Option<SwarmStats>,
}

/// Disposable Fjall v3 LSM derived index store.
#[derive(Clone)]
pub struct DerivedStore {
    db: Database,
    dht_hash_to_id: Keyspace,
    triage_state: Keyspace,
    swarm_stats: Keyspace,
    meta: Keyspace,
    dir: PathBuf,
}

impl fmt::Debug for DerivedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DerivedStore")
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

impl DerivedStore {
    /// Opens or initializes the Fjall v3 derived store at `dir`.
    ///
    /// Configures block cache (`cache_size`) and worker threads (`worker_threads`) on
    /// `Database::builder(dir)`. In `fjall v3.1`, `Builder::max_write_buffer_size` is
    /// `#[deprecated]` and unused internally, so `cfg.write_buffer_size` is enforced per-keyspace
    /// via `KeyspaceCreateOptions::default().max_memtable_size(...)`:
    /// - `(cfg.write_buffer_size.as_bytes() / 3).max(4 MiB)` for each of the 3 active data
    ///   keyspaces (`dht_hash_to_id`, `triage_state`, `swarm_stats`),
    /// - `1 MiB` for `meta` (which stores only 2 keys).
    ///
    /// Validates `meta["schema_version"]` strictly:
    /// - Matching `1u32.to_be_bytes()` -> ok.
    /// - Absent AND all 4 keyspaces are empty -> writes `schema_version = 1` and persists with
    ///   [`PersistMode::SyncAll`].
    /// - Missing on a non-empty store, wrong byte length, or incompatible version -> fails fast
    ///   with [`StoreError::DerivedCorrupt`].
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::InvalidPath`] if `dir` is empty or points to a non-directory file,
    /// [`StoreError::DerivedCorrupt`] if schema validation fails, or [`StoreError::Fjall`] /
    /// [`StoreError::Io`] on underlying storage errors.
    pub fn open(dir: &Path, cfg: &FjallConfigResolved) -> Result<Self, StoreError> {
        validate_derived_dir(dir)?;

        let db = Database::builder(dir)
            .cache_size(cfg.cache_size.as_bytes())
            .worker_threads(cfg.compaction_workers.get())
            .open()?;

        let data_memtable_bytes =
            (cfg.write_buffer_size.as_bytes() / 3).max(DATA_KEYSPACE_MIN_MEMTABLE_BYTES);

        let dht_hash_to_id = db.keyspace(KEYSPACE_DHT_HASH_TO_ID, || {
            KeyspaceCreateOptions::default().max_memtable_size(data_memtable_bytes)
        })?;
        let triage_state = db.keyspace(KEYSPACE_TRIAGE_STATE, || {
            KeyspaceCreateOptions::default().max_memtable_size(data_memtable_bytes)
        })?;
        let swarm_stats = db.keyspace(KEYSPACE_SWARM_STATS, || {
            KeyspaceCreateOptions::default().max_memtable_size(data_memtable_bytes)
        })?;
        let meta = db.keyspace(KEYSPACE_META, || {
            KeyspaceCreateOptions::default().max_memtable_size(META_KEYSPACE_MEMTABLE_BYTES)
        })?;

        if let Some(bytes) = meta.get(META_KEY_SCHEMA_VERSION)? {
            if bytes.as_ref() != DERIVED_SCHEMA_VERSION.to_be_bytes() {
                return Err(StoreError::DerivedCorrupt(format!(
                    "unsupported or corrupt derived schema_version bytes: {:02x?}",
                    bytes.as_ref()
                )));
            }
        } else {
            let all_empty = dht_hash_to_id.is_empty()?
                && triage_state.is_empty()?
                && swarm_stats.is_empty()?
                && meta.is_empty()?;
            if !all_empty {
                return Err(StoreError::DerivedCorrupt(
                    "non-empty derived store is missing meta[schema_version]".to_owned(),
                ));
            }
            meta.insert(
                META_KEY_SCHEMA_VERSION,
                DERIVED_SCHEMA_VERSION.to_be_bytes(),
            )?;
            db.persist(PersistMode::SyncAll)?;
        }

        Ok(Self {
            db,
            dht_hash_to_id,
            triage_state,
            swarm_stats,
            meta,
            dir: dir.to_path_buf(),
        })
    }

    /// Reads `meta["last_indexed_id"]`, returning `0` when absent and validating `<= i64::MAX`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::DerivedCorrupt`] if the stored value is not 8 bytes or exceeds
    /// `i64::MAX`, or [`StoreError::Fjall`] on read error.
    pub fn last_indexed_id(&self) -> Result<u64, StoreError> {
        let Some(bytes) = self.meta.get(META_KEY_LAST_INDEXED_ID)? else {
            return Ok(0);
        };
        let Ok(arr) = <[u8; 8]>::try_from(bytes.as_ref()) else {
            return Err(StoreError::DerivedCorrupt(format!(
                "invalid meta[last_indexed_id] length: expected 8, got {}",
                bytes.len()
            )));
        };
        let id = u64::from_be_bytes(arr);
        if id > MAX_SQLITE_INT {
            return Err(StoreError::DerivedCorrupt(format!(
                "meta[last_indexed_id] out of i64 range: {id}"
            )));
        }
        Ok(id)
    }

    /// Looks up the permanent [`TorrentId`] for a 20-byte `DhtHash`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::DerivedCorrupt`] if the stored value is not 8 bytes or represents an
    /// invalid [`TorrentId`] (`0` or `> i64::MAX`), or [`StoreError::Fjall`] on read error.
    pub fn get_id_by_dht_hash(&self, hash: DhtHash) -> Result<Option<TorrentId>, StoreError> {
        let Some(bytes) = self.dht_hash_to_id.get(hash.as_bytes())? else {
            return Ok(None);
        };
        let Ok(arr) = <[u8; 8]>::try_from(bytes.as_ref()) else {
            return Err(StoreError::DerivedCorrupt(format!(
                "invalid dht_hash_to_id length: expected 8, got {}",
                bytes.len()
            )));
        };
        let id = TorrentId::from_be_bytes(arr)
            .map_err(|err| StoreError::DerivedCorrupt(format!("corrupt torrent_id: {err}")))?;
        Ok(Some(id))
    }

    /// Looks up the durable 10-byte [`TriageRecord`] for `hash`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::DerivedCorrupt`] if the stored payload violates the 10-byte codec,
    /// or [`StoreError::Fjall`] on read error.
    pub fn get_triage_state(&self, hash: DhtHash) -> Result<Option<TriageRecord>, StoreError> {
        let Some(bytes) = self.triage_state.get(hash.as_bytes())? else {
            return Ok(None);
        };
        Ok(Some(TriageRecord::decode(bytes.as_ref())?))
    }

    /// Looks up the durable 24-byte [`SwarmStats`] for `id`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::DerivedCorrupt`] if the stored payload violates the 24-byte codec,
    /// or [`StoreError::Fjall`] on read error.
    pub fn get_swarm_stats(&self, id: TorrentId) -> Result<Option<SwarmStats>, StoreError> {
        let Some(bytes) = self.swarm_stats.get(id.to_be_bytes())? else {
            return Ok(None);
        };
        Ok(Some(SwarmStats::decode(bytes.as_ref())?))
    }

    /// Atomically indexes committed SQLite torrents into Fjall in a single `WriteBatch`.
    ///
    /// For each entry, maps every [`DhtHash`] yielded by `entry.info_hash.dht_hashes()` to
    /// `entry.id`, removes any stale `triage_state` entry for those hashes, inserts optional
    /// `initial_stats` into `swarm_stats`, and monotonically advances `meta["last_indexed_id"]`
    /// to `max(current, new_last_indexed_id)`.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::InvalidRecord`] if `entries` is empty while `new_last_indexed_id`
    /// exceeds `last_indexed_id`, or if any entry has `entry.id > new_last_indexed_id`;
    /// [`StoreError::DerivedCorrupt`] if existing `last_indexed_id` is corrupt; or
    /// [`StoreError::Fjall`] on batch commit failure.
    pub fn index_committed_torrents(
        &self,
        entries: &[CommittedTorrentIndex],
        new_last_indexed_id: TorrentId,
    ) -> Result<(), StoreError> {
        let current_last = self.last_indexed_id()?;
        if entries.is_empty() {
            if new_last_indexed_id.get() <= current_last {
                return Ok(());
            }
            return Err(StoreError::InvalidRecord(
                "cannot advance last_indexed_id with empty entries",
            ));
        }
        if entries.iter().any(|e| e.id > new_last_indexed_id) {
            return Err(StoreError::InvalidRecord(
                "committed entry id exceeds new_last_indexed_id",
            ));
        }
        let target_last = current_last.max(new_last_indexed_id.get());

        let mut batch = self.db.batch();
        for entry in entries {
            let id_bytes = entry.id.to_be_bytes();
            for dht_hash in entry.info_hash.dht_hashes() {
                batch.insert(&self.dht_hash_to_id, dht_hash.as_bytes(), id_bytes);
                batch.remove(&self.triage_state, dht_hash.as_bytes());
            }
            if let Some(stats) = entry.initial_stats {
                batch.insert(&self.swarm_stats, id_bytes, stats.encode());
            }
        }
        batch.insert(
            &self.meta,
            META_KEY_LAST_INDEXED_ID,
            target_last.to_be_bytes(),
        );
        batch.commit()?;
        Ok(())
    }

    /// Atomically writes a batch of `(DhtHash, TriageRecord)` updates to `triage_state`.
    ///
    /// Empty slices return `Ok(())` without issuing a Fjall batch.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Fjall`] if the batch commit fails.
    pub fn put_triage_batch(&self, entries: &[(DhtHash, TriageRecord)]) -> Result<(), StoreError> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut batch = self.db.batch();
        for &(hash, record) in entries {
            batch.insert(&self.triage_state, hash.as_bytes(), record.encode());
        }
        batch.commit()?;
        Ok(())
    }

    /// Atomically writes a batch of `(TorrentId, SwarmStats)` updates to `swarm_stats`.
    ///
    /// Empty slices return `Ok(())` without issuing a Fjall batch.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Fjall`] if the batch commit fails.
    pub fn put_swarm_stats_batch(
        &self,
        entries: &[(TorrentId, SwarmStats)],
    ) -> Result<(), StoreError> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut batch = self.db.batch();
        for &(id, stats) in entries {
            batch.insert(&self.swarm_stats, id.to_be_bytes(), stats.encode());
        }
        batch.commit()?;
        Ok(())
    }

    /// Flushes and fsyncs the Fjall journal to durable storage (`PersistMode::SyncAll`).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Fjall`] if persistence fails.
    pub fn sync(&self) -> Result<(), StoreError> {
        self.db.persist(PersistMode::SyncAll)?;
        Ok(())
    }

    /// Returns the filesystem directory backing this derived store.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Returns the priority-ordered keyspace directories for startup sequential page-cache
    /// pre-warming (`dht_hash_to_id`, `triage_state`, `swarm_stats`).
    #[must_use]
    pub(crate) fn prewarm_keyspace_dirs(&self) -> [(&'static str, &Path); 3] {
        [
            (KEYSPACE_DHT_HASH_TO_ID, self.dht_hash_to_id.path()),
            (KEYSPACE_TRIAGE_STATE, self.triage_state.path()),
            (KEYSPACE_SWARM_STATS, self.swarm_stats.path()),
        ]
    }

    #[cfg(test)]
    pub(crate) fn corrupt_triage_raw_for_test(
        &self,
        hash: DhtHash,
        bytes: &[u8],
    ) -> Result<(), StoreError> {
        self.triage_state.insert(hash.as_bytes(), bytes)?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn flush_memtables_for_test(&self) -> Result<(), StoreError> {
        self.dht_hash_to_id.rotate_memtable_and_wait()?;
        self.triage_state.rotate_memtable_and_wait()?;
        self.swarm_stats.rotate_memtable_and_wait()?;
        Ok(())
    }
}

fn validate_derived_dir(dir: &Path) -> Result<(), StoreError> {
    if dir.as_os_str().is_empty() {
        return Err(StoreError::InvalidPath(dir.to_path_buf()));
    }
    match fs::metadata(dir) {
        Ok(meta) => {
            if !meta.is_dir() {
                return Err(StoreError::InvalidPath(dir.to_path_buf()));
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(StoreError::Io(err)),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::time::Duration;

    use bt_config::MemorySizeMb;
    use bt_protocol::infohash::{InfoHashV1, InfoHashV2};
    use tempfile::TempDir;

    use super::*;

    fn test_fjall_cfg() -> FjallConfigResolved {
        FjallConfigResolved {
            cache_size: MemorySizeMb::new(16, "cache_mb").expect("valid"),
            write_buffer_size: MemorySizeMb::new(16, "write_buffer_mb").expect("valid"),
            compaction_workers: NonZeroUsize::new(1).expect("1"),
            stats_flush_interval: Duration::from_secs(60),
        }
    }

    fn tid(n: u64) -> TorrentId {
        TorrentId::try_from_u64(n).expect("valid id")
    }

    #[test]
    fn open_initializes_four_keyspaces_and_schema_version_and_persists_across_reopen() {
        let dir = TempDir::new().expect("tempdir");
        let fjall_dir = dir.path().join("derived");
        let cfg = test_fjall_cfg();

        let store = DerivedStore::open(&fjall_dir, &cfg).expect("open fresh derived");
        assert_eq!(store.dir(), fjall_dir.as_path());
        assert_eq!(store.last_indexed_id().expect("empty last_indexed_id"), 0);
        assert_eq!(
            store
                .meta
                .get(META_KEY_SCHEMA_VERSION)
                .expect("read schema_version")
                .expect("present")
                .as_ref(),
            DERIVED_SCHEMA_VERSION.to_be_bytes()
        );
        store.sync().expect("sync empty store");
        drop(store);

        let reopened = DerivedStore::open(&fjall_dir, &cfg).expect("reopen initialized derived");
        assert_eq!(reopened.last_indexed_id().expect("last_indexed_id"), 0);
    }

    #[test]
    fn open_rejects_missing_schema_version_on_non_empty_dir_and_bad_versions() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = test_fjall_cfg();

        // Missing schema_version on non-empty directory -> DerivedCorrupt.
        let non_empty_dir = dir.path().join("missing_ver_non_empty");
        {
            let db = Database::builder(&non_empty_dir).open().expect("raw open");
            let ks = db
                .keyspace(KEYSPACE_DHT_HASH_TO_ID, KeyspaceCreateOptions::default)
                .expect("ks");
            ks.insert([0x11_u8; 20], tid(1).to_be_bytes())
                .expect("insert");
            db.persist(PersistMode::SyncAll).expect("persist");
        }
        assert!(matches!(
            DerivedStore::open(&non_empty_dir, &cfg),
            Err(StoreError::DerivedCorrupt(_))
        ));

        // Wrong schema_version (99) and wrong length ([0, 1]) -> DerivedCorrupt.
        let bad_ver_dir = dir.path().join("bad_ver_99");
        {
            let store = DerivedStore::open(&bad_ver_dir, &cfg).expect("init");
            store
                .meta
                .insert(META_KEY_SCHEMA_VERSION, 99_u32.to_be_bytes())
                .expect("overwrite version");
            store.sync().expect("sync");
        }
        assert!(matches!(
            DerivedStore::open(&bad_ver_dir, &cfg),
            Err(StoreError::DerivedCorrupt(_))
        ));

        let bad_len_ver_dir = dir.path().join("bad_len_ver");
        {
            let store = DerivedStore::open(&bad_len_ver_dir, &cfg).expect("init");
            store
                .meta
                .insert(META_KEY_SCHEMA_VERSION, [0_u8, 1_u8])
                .expect("overwrite short version");
            store.sync().expect("sync");
        }
        assert!(matches!(
            DerivedStore::open(&bad_len_ver_dir, &cfg),
            Err(StoreError::DerivedCorrupt(_))
        ));

        // Missing schema_version with only meta[last_indexed_id] present -> DerivedCorrupt.
        let meta_only_dir = dir.path().join("meta_only_no_ver");
        {
            let db = Database::builder(&meta_only_dir).open().expect("raw open");
            let meta = db
                .keyspace(KEYSPACE_META, KeyspaceCreateOptions::default)
                .expect("meta");
            meta.insert(META_KEY_LAST_INDEXED_ID, 1_u64.to_be_bytes())
                .expect("insert watermark");
            db.persist(PersistMode::SyncAll).expect("persist");
        }
        assert!(matches!(
            DerivedStore::open(&meta_only_dir, &cfg),
            Err(StoreError::DerivedCorrupt(_))
        ));

        // Regular file path rejected with InvalidPath.
        let file_path = dir.path().join("not_a_dir");
        fs::write(&file_path, b"x").expect("write file");
        assert!(matches!(
            DerivedStore::open(&file_path, &cfg),
            Err(StoreError::InvalidPath(_))
        ));
    }

    #[test]
    fn atomic_index_committed_torrents_clears_triage_and_advances_watermark() {
        let dir = TempDir::new().expect("tempdir");
        let fjall_dir = dir.path().join("derived");
        let cfg = test_fjall_cfg();
        let store = DerivedStore::open(&fjall_dir, &cfg).expect("open");

        let v1 = InfoHashV1::new([0x11; 20]);
        let v2_only = InfoHashV2::new([0x22; 32]);
        let hybrid_v1 = InfoHashV1::new([0x33; 20]);
        let hybrid_v2 = InfoHashV2::new([0x44; 32]);

        // Pre-populate stale triage_state entries for v1 and hybrid_v2[..20].
        store
            .put_triage_batch(&[
                (
                    v1.to_dht_hash(),
                    TriageRecord::Failed {
                        retry_count: 2,
                        next_retry_at: 2_000,
                    },
                ),
                (
                    hybrid_v2.truncated_dht_hash(),
                    TriageRecord::Banned { banned_at: 1_500 },
                ),
            ])
            .expect("seed stale triage");
        // Empty put batches are clean no-ops.
        store.put_triage_batch(&[]).expect("empty triage batch");
        store.put_swarm_stats_batch(&[]).expect("empty stats batch");

        let s1 = SwarmStats {
            last_seen_at: 1_700_000_001,
            discovery_peers: 5,
            passive_hits_total: 0,
            recent_activity_milli: 0,
        };
        let entries = [
            CommittedTorrentIndex {
                id: tid(1),
                info_hash: InfoHash::V1(v1),
                initial_stats: Some(s1),
            },
            CommittedTorrentIndex {
                id: tid(2),
                info_hash: InfoHash::V2(v2_only),
                initial_stats: None,
            },
            CommittedTorrentIndex {
                id: tid(3),
                info_hash: InfoHash::Hybrid {
                    v1: hybrid_v1,
                    v2: hybrid_v2,
                },
                initial_stats: None,
            },
        ];
        store
            .index_committed_torrents(&entries, tid(3))
            .expect("index committed");

        assert_eq!(store.last_indexed_id().expect("last_indexed_id"), 3);
        assert_eq!(
            store.get_id_by_dht_hash(v1.to_dht_hash()).expect("v1"),
            Some(tid(1))
        );
        assert_eq!(
            store
                .get_id_by_dht_hash(v2_only.truncated_dht_hash())
                .expect("v2"),
            Some(tid(2))
        );
        assert_eq!(
            store
                .get_id_by_dht_hash(hybrid_v1.to_dht_hash())
                .expect("hybrid v1"),
            Some(tid(3))
        );
        assert_eq!(
            store
                .get_id_by_dht_hash(hybrid_v2.truncated_dht_hash())
                .expect("hybrid v2"),
            Some(tid(3))
        );

        // Stale triage entries cleared atomically.
        assert_eq!(
            store.get_triage_state(v1.to_dht_hash()).expect("triage"),
            None
        );
        assert_eq!(
            store
                .get_triage_state(hybrid_v2.truncated_dht_hash())
                .expect("triage"),
            None
        );
        assert_eq!(store.get_swarm_stats(tid(1)).expect("stats"), Some(s1));
        assert_eq!(store.get_swarm_stats(tid(2)).expect("stats"), None);

        // Empty index call with lower id does not regress last_indexed_id.
        store
            .index_committed_torrents(&[], tid(2))
            .expect("empty non-regressing index");
        assert_eq!(store.last_indexed_id().expect("last_indexed_id"), 3);
    }

    #[test]
    fn index_committed_torrents_rejects_watermark_invariant_violations() {
        let dir = TempDir::new().expect("tempdir");
        let store =
            DerivedStore::open(&dir.path().join("derived"), &test_fjall_cfg()).expect("open");

        // Advancing watermark with empty entries fails fast without mutating last_indexed_id.
        assert!(matches!(
            store.index_committed_torrents(&[], tid(1)),
            Err(StoreError::InvalidRecord(_))
        ));
        assert_eq!(store.last_indexed_id().expect("last_indexed_id"), 0);

        let h1 = InfoHashV1::new([0x11; 20]);
        store
            .index_committed_torrents(
                &[CommittedTorrentIndex {
                    id: tid(1),
                    info_hash: InfoHash::V1(h1),
                    initial_stats: None,
                }],
                tid(1),
            )
            .expect("seed id 1");
        assert_eq!(store.last_indexed_id().expect("last_indexed_id"), 1);

        assert!(matches!(
            store.index_committed_torrents(&[], tid(2)),
            Err(StoreError::InvalidRecord(_))
        ));
        assert_eq!(store.last_indexed_id().expect("unchanged watermark"), 1);

        // Entry with id > new_last_indexed_id fails fast without writing dht_hash_to_id or meta.
        let h_bad = InfoHashV1::new([0x22; 20]);
        assert!(matches!(
            store.index_committed_torrents(
                &[CommittedTorrentIndex {
                    id: tid(5),
                    info_hash: InfoHash::V1(h_bad),
                    initial_stats: None,
                }],
                tid(4),
            ),
            Err(StoreError::InvalidRecord(_))
        ));
        assert_eq!(store.last_indexed_id().expect("unchanged watermark"), 1);
        assert_eq!(
            store.get_id_by_dht_hash(h_bad.to_dht_hash()).expect("read"),
            None
        );
    }

    #[test]
    fn put_triage_and_swarm_stats_persist_across_sync_reopen() {
        let dir = TempDir::new().expect("tempdir");
        let fjall_dir = dir.path().join("derived");
        let cfg = test_fjall_cfg();
        let store = DerivedStore::open(&fjall_dir, &cfg).expect("open");

        let s3 = SwarmStats {
            last_seen_at: 1_700_000_999,
            discovery_peers: 12,
            passive_hits_total: 4,
            recent_activity_milli: 4_000,
        };
        store
            .put_swarm_stats_batch(&[(tid(3), s3)])
            .expect("put stats");
        let rec_keep = TriageRecord::Failed {
            retry_count: 1,
            next_retry_at: 9_999,
        };
        let other_hash = DhtHash::new([0x99; 20]);
        store
            .put_triage_batch(&[(other_hash, rec_keep)])
            .expect("put triage");
        store.sync().expect("sync all");
        drop(store);

        let reopened = DerivedStore::open(&fjall_dir, &cfg).expect("reopen");
        assert_eq!(
            reopened.get_swarm_stats(tid(3)).expect("persisted stats"),
            Some(s3)
        );
        assert_eq!(
            reopened
                .get_triage_state(other_hash)
                .expect("persisted triage"),
            Some(rec_keep)
        );
    }

    #[test]
    fn corrupt_fixed_width_values_and_invalid_ids_fail_with_derived_corrupt() {
        let dir = TempDir::new().expect("tempdir");
        let store =
            DerivedStore::open(&dir.path().join("derived"), &test_fjall_cfg()).expect("open");

        let h_short = DhtHash::new([0x01; 20]);
        let h_zero = DhtHash::new([0x02; 20]);
        let h_over = DhtHash::new([0x03; 20]);
        store
            .dht_hash_to_id
            .insert(h_short.as_bytes(), [1_u8; 7])
            .expect("insert short");
        store
            .dht_hash_to_id
            .insert(h_zero.as_bytes(), 0_u64.to_be_bytes())
            .expect("insert zero");
        store
            .dht_hash_to_id
            .insert(h_over.as_bytes(), ((i64::MAX as u64) + 1).to_be_bytes())
            .expect("insert over i64");

        for h in [h_short, h_zero, h_over] {
            assert!(matches!(
                store.get_id_by_dht_hash(h),
                Err(StoreError::DerivedCorrupt(_))
            ));
        }

        // Corrupt triage_state: wrong length and Banned with retry_count != 0.
        let t_bad_len = DhtHash::new([0x04; 20]);
        let t_bad_ban = DhtHash::new([0x05; 20]);
        store
            .triage_state
            .insert(t_bad_len.as_bytes(), [0_u8; 9])
            .expect("insert bad len");
        let mut bad_ban_bytes = TriageRecord::Banned { banned_at: 100 }.encode();
        bad_ban_bytes[1] = 2;
        store
            .triage_state
            .insert(t_bad_ban.as_bytes(), bad_ban_bytes)
            .expect("insert bad ban");
        assert!(matches!(
            store.get_triage_state(t_bad_len),
            Err(StoreError::DerivedCorrupt(_))
        ));
        assert!(matches!(
            store.get_triage_state(t_bad_ban),
            Err(StoreError::DerivedCorrupt(_))
        ));

        // Corrupt swarm_stats length.
        store
            .swarm_stats
            .insert(tid(7).to_be_bytes(), [0_u8; 23])
            .expect("insert bad stats");
        assert!(matches!(
            store.get_swarm_stats(tid(7)),
            Err(StoreError::DerivedCorrupt(_))
        ));

        // Corrupt meta[last_indexed_id] length and > i64::MAX.
        store
            .meta
            .insert(META_KEY_LAST_INDEXED_ID, [0_u8; 4])
            .expect("insert short watermark");
        assert!(matches!(
            store.last_indexed_id(),
            Err(StoreError::DerivedCorrupt(_))
        ));
        store
            .meta
            .insert(
                META_KEY_LAST_INDEXED_ID,
                ((i64::MAX as u64) + 1).to_be_bytes(),
            )
            .expect("insert over watermark");
        assert!(matches!(
            store.last_indexed_id(),
            Err(StoreError::DerivedCorrupt(_))
        ));
    }

    #[test]
    fn prewarm_keyspace_dirs_returns_priority_order_and_real_ssts_after_flush() {
        let dir = TempDir::new().expect("tempdir");
        let fjall_dir = dir.path().join("derived");
        let store = DerivedStore::open(&fjall_dir, &test_fjall_cfg()).expect("open derived");

        let dirs = store.prewarm_keyspace_dirs();
        assert_eq!(dirs[0].0, KEYSPACE_DHT_HASH_TO_ID);
        assert_eq!(dirs[1].0, KEYSPACE_TRIAGE_STATE);
        assert_eq!(dirs[2].0, KEYSPACE_SWARM_STATS);
        assert_ne!(dirs[0].1, dirs[1].1);
        assert_ne!(dirs[1].1, dirs[2].1);
        assert_ne!(dirs[0].1, dirs[2].1);

        let v1 = InfoHash::V1(InfoHashV1::new([0x2a; 20]));
        let dht_triage = DhtHash::new([0x2b; 20]);
        store
            .index_committed_torrents(
                &[CommittedTorrentIndex {
                    id: tid(1),
                    info_hash: v1,
                    initial_stats: Some(SwarmStats {
                        last_seen_at: 1_000,
                        discovery_peers: 5,
                        passive_hits_total: 10,
                        recent_activity_milli: 1_000,
                    }),
                }],
                tid(1),
            )
            .expect("index committed torrents");
        store
            .put_triage_batch(&[(dht_triage, TriageRecord::Banned { banned_at: 1_000 })])
            .expect("put triage");
        store.flush_memtables_for_test().expect("flush memtables");
        store.sync().expect("sync derived");

        for (name, ks_dir) in dirs {
            assert!(ks_dir.is_dir(), "keyspace {name} dir must exist");
            let mut has_non_empty_file = false;
            let mut stack = vec![ks_dir.to_path_buf()];
            while let Some(cur) = stack.pop() {
                for entry in fs::read_dir(&cur).expect("read keyspace dir") {
                    let entry = entry.expect("entry");
                    let ft = entry.file_type().expect("file_type");
                    if ft.is_dir() {
                        stack.push(entry.path());
                    } else if ft.is_file() && entry.metadata().expect("meta").len() > 0 {
                        has_non_empty_file = true;
                    }
                }
            }
            assert!(
                has_non_empty_file,
                "keyspace {name} should have flushed non-empty SST/table files under {}",
                ks_dir.display()
            );
        }
    }
}
