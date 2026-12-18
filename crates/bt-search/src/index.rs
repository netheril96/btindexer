//! Tantivy index schema, atomic `meta.json` commit watermark, advisory writer locking,
//! path-safety validation, and concurrent reader/writer lifecycle handles.

use std::ffi::OsString;
use std::fmt;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::path::{Component, Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};

use bt_config::SearchIndexConfigResolved;
use bt_protocol::metainfo::TorrentFile;
use bt_store::TorrentId;
use serde::{Deserialize, Serialize};
use tantivy::indexer::{IndexWriterOptions, LogMergePolicy, NoMergePolicy};
use tantivy::schema::{FAST, FieldType, IndexRecordOption, Schema, TextFieldIndexing, TextOptions};
use tantivy::{
    Index, IndexMeta, IndexReader, IndexWriter, ReloadPolicy, Searcher, TantivyDocument,
};

use crate::error::SearchError;
use crate::query_compiler::SearchFields;
use crate::tokenizer::{
    CURRENT_TOKENIZER_VERSION, TokenizerConfig, build_pre_tokenized_files, build_pre_tokenized_name,
};

/// Schema version tag persisted inside Tantivy's `meta.json` commit payload.
pub const CURRENT_SCHEMA_VERSION: u32 = 1;

const FIELD_NAME: &str = "name";
const FIELD_FILES: &str = "files";
const FIELD_TORRENT_ID: &str = "torrent_id";
const META_JSON_FILE: &str = "meta.json";
const SIDECAR_SUFFIXES: [&str; 3] = ["-wal", "-shm", "-journal"];
const TANTIVY_MIN_WORKER_MEM_BYTES: usize = 16 * 1024 * 1024;
const TANTIVY_MAX_WORKER_MEM_BYTES: usize = (u32::MAX as usize) - 2 * 1024 * 1024;

/// JSON payload atomically stored in Tantivy's `meta.json` via `PreparedCommit::set_payload`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexCommitPayload {
    /// Index schema version (`CURRENT_SCHEMA_VERSION`).
    pub schema_version: u32,
    /// Tokenizer rules version (`CURRENT_TOKENIZER_VERSION`).
    pub tokenizer_version: u32,
    /// Configured `max_indexed_name_tokens` cap when the index was built.
    pub max_name_tokens: usize,
    /// Configured `max_indexed_file_tokens` cap when the index was built.
    pub max_file_tokens: usize,
    /// Configured `max_token_bytes` cap when the index was built.
    pub max_token_bytes: usize,
    /// Highest permanent `TorrentId` (`0` when empty) durably committed into this index.
    pub last_indexed_id: u64,
}

impl IndexCommitPayload {
    /// Builds a payload matching the current schema/tokenizer versions and `cfg`.
    #[must_use]
    pub fn for_config(cfg: &TokenizerConfig, last_indexed_id: u64) -> Self {
        Self {
            schema_version: CURRENT_SCHEMA_VERSION,
            tokenizer_version: CURRENT_TOKENIZER_VERSION,
            max_name_tokens: cfg.max_name_tokens.get(),
            max_file_tokens: cfg.max_file_tokens.get(),
            max_token_bytes: cfg.max_token_bytes.get(),
            last_indexed_id,
        }
    }
}

/// Read-only point-in-time health and size metrics for the Tantivy search index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchIndexStatsSnapshot {
    /// Highest permanent `TorrentId` durably committed in `meta.json`.
    pub last_indexed_id: u64,
    /// Total indexed documents across all active segments.
    pub docs: u64,
    /// Number of active Tantivy segments visible to the current reader snapshot.
    pub segments: u64,
    /// Cumulative regular-file size in bytes inside `search_index_dir`.
    pub disk_bytes: u64,
}

/// Builds the canonical Tantivy schema (`name`, `files`, `torrent_id`) and its field handles.
#[must_use]
pub fn build_schema() -> (Schema, SearchFields) {
    let mut builder = Schema::builder();
    let text_opts = TextOptions::default().set_indexing_options(
        TextFieldIndexing::default().set_index_option(IndexRecordOption::WithFreqsAndPositions),
    );
    let name = builder.add_text_field(FIELD_NAME, text_opts.clone());
    let files = builder.add_text_field(FIELD_FILES, text_opts);
    let torrent_id = builder.add_u64_field(FIELD_TORRENT_ID, FAST);
    (
        builder.build(),
        SearchFields {
            name,
            files,
            torrent_id,
        },
    )
}

/// Exclusive non-blocking OS advisory lock on `<search_index_dir>.lock`.
///
/// Held for the lifetime of [`SearchIndexWriter`] and offline rebuilds to prevent TOCTOU races
/// around `.tantivy-writer.lock` and directory resets.
#[derive(Debug)]
pub struct SearchIndexLock {
    _file: File,
    path: PathBuf,
}

impl SearchIndexLock {
    /// Acquires an exclusive non-blocking OS lock on `<search_index_dir>.lock`, creating parent
    /// directories if needed.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::InvalidIndexPath`] if `search_index_dir` is empty or lacks a
    /// terminal directory component (such as `/`), [`SearchError::IndexLocked`] if another
    /// writer or rebuild holds the lock, or [`SearchError::Io`] on filesystem error.
    pub fn acquire(search_index_dir: &Path) -> Result<Self, SearchError> {
        let lock_path = lock_path_for_dir(search_index_dir)?;
        if let Some(parent) = lock_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        match file.try_lock() {
            Ok(()) => Ok(Self {
                _file: file,
                path: lock_path,
            }),
            Err(TryLockError::WouldBlock) => Err(SearchError::IndexLocked(lock_path)),
            Err(TryLockError::Error(err)) => Err(SearchError::Io(err)),
        }
    }

    /// Returns the path of the sibling `.lock` file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Validates that `search_index_dir` (and `<search_index_dir>.lock`) is safe to wipe and rebuild
/// without endangering `metadata_db_path` (including `-wal`/`-shm`/`-journal` sidecars) or
/// `derived_dir` (including `<derived_dir>.lock`).
///
/// Rejects empty paths, filesystem root `/`, regular files, dangling symlinks, and any lexical or
/// canonical overlap (including symlinks targeting `metadata_db_path`'s directory) before
/// acquiring locks or modifying the filesystem.
///
/// # Errors
///
/// Returns [`SearchError::InvalidIndexPath`] on unsafe or invalid paths, or [`SearchError::Io`]
/// on unexpected filesystem metadata errors.
pub fn validate_search_rebuild_paths(
    metadata_db_path: &Path,
    derived_dir: &Path,
    search_index_dir: &Path,
) -> Result<(), SearchError> {
    if search_index_dir.as_os_str().is_empty() {
        return Err(SearchError::InvalidIndexPath {
            path: search_index_dir.to_path_buf(),
            reason: "search_index_dir must not be empty".to_owned(),
        });
    }
    if metadata_db_path.as_os_str().is_empty() || metadata_db_path.file_name().is_none() {
        return Err(SearchError::InvalidIndexPath {
            path: metadata_db_path.to_path_buf(),
            reason: "metadata_db_path must name a database file".to_owned(),
        });
    }
    if derived_dir.as_os_str().is_empty() || lexical_normalize(derived_dir).file_name().is_none() {
        return Err(SearchError::InvalidIndexPath {
            path: derived_dir.to_path_buf(),
            reason: "derived_dir must name a directory".to_owned(),
        });
    }

    let abs_search = anchor_and_normalize(search_index_dir)?;
    if is_filesystem_root(&abs_search) {
        return Err(SearchError::InvalidIndexPath {
            path: search_index_dir.to_path_buf(),
            reason: "search_index_dir resolves to filesystem root".to_owned(),
        });
    }
    let lex_search_lock = lock_path_for_dir(&abs_search)?;

    let abs_meta = anchor_and_normalize(metadata_db_path)?;
    let abs_derived = anchor_and_normalize(derived_dir)?;
    let lex_derived_lock = lock_path_for_dir(&abs_derived)?;
    let protected_lex = build_protected_targets(&abs_meta, &abs_derived, &lex_derived_lock);
    check_disjoint_against(&abs_search, &protected_lex, "lexical")?;
    check_disjoint_against(&lex_search_lock, &protected_lex, "lexical lock")?;

    let is_symlink = inspect_target_dir_entry(search_index_dir)?;

    let canon_search = canonicalize_with_existing_ancestor(&abs_search)?;
    if is_filesystem_root(&canon_search) {
        return Err(SearchError::InvalidIndexPath {
            path: search_index_dir.to_path_buf(),
            reason: "search_index_dir canonicalizes to filesystem root".to_owned(),
        });
    }
    let canon_search_lock = canonicalize_with_existing_ancestor(&lex_search_lock)?;
    let canon_meta = canonicalize_with_existing_ancestor(&abs_meta)?;
    let canon_derived = canonicalize_with_existing_ancestor(&abs_derived)?;
    let canon_derived_lock = canonicalize_with_existing_ancestor(&lex_derived_lock)?;
    let protected_canon = build_protected_targets(&canon_meta, &canon_derived, &canon_derived_lock);
    check_disjoint_against(&canon_search, &protected_canon, "canonical")?;
    check_disjoint_against(&canon_search_lock, &protected_canon, "canonical lock")?;

    if is_symlink
        && let Some(canon_meta_parent) = canon_meta.parent()
        && (is_same_or_descendant(&canon_search, canon_meta_parent)
            || is_same_or_descendant(canon_meta_parent, &canon_search))
    {
        return Err(SearchError::InvalidIndexPath {
            path: search_index_dir.to_path_buf(),
            reason: format!(
                "search_index_dir symlink targets metadata directory `{}`",
                canon_meta_parent.display()
            ),
        });
    }

    Ok(())
}

/// Concurrent, lock-free Tantivy [`IndexReader`] handle for search queries and health stats.
#[derive(Clone)]
pub struct SearchIndexReader {
    dir: PathBuf,
    index: Index,
    reader: IndexReader,
    fields: SearchFields,
    tokenizer_cfg: TokenizerConfig,
}

impl fmt::Debug for SearchIndexReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SearchIndexReader")
            .field("dir", &self.dir)
            .field("fields", &self.fields)
            .field("tokenizer_cfg", &self.tokenizer_cfg)
            .finish_non_exhaustive()
    }
}

impl SearchIndexReader {
    /// Opens an existing Tantivy search index in read-only mode without creating files or
    /// acquiring `<search_index_dir>.lock`.
    ///
    /// # Errors
    ///
    /// Returns:
    /// - [`SearchError::IndexMissing`] if `dir` does not exist, is empty, or lacks `meta.json`.
    /// - [`SearchError::InvalidIndexPath`] if `dir` exists and is not a directory.
    /// - [`SearchError::IndexCorrupt`] if `meta.json`, schema, or commit payload is corrupt.
    /// - [`SearchError::IndexIncompatibleVersion`] if schema/tokenizer versions differ.
    /// - [`SearchError::IndexIncompatibleConfig`] if tokenizer caps differ.
    /// - [`SearchError::IndexAheadOfMetadata`] if `last_indexed_id > sqlite_max_id`.
    pub fn open_existing(
        dir: &Path,
        cfg: &SearchIndexConfigResolved,
        sqlite_max_id: u64,
    ) -> Result<Self, SearchError> {
        ensure_existing_index_dir(dir)?;
        let tokenizer_cfg = TokenizerConfig::from(cfg);
        let (index, fields, _payload) = open_validated_index(dir, &tokenizer_cfg, sqlite_max_id)?;
        let reader = build_manual_reader(&index)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            index,
            reader,
            fields,
            tokenizer_cfg,
        })
    }

    /// Returns the filesystem directory path of this index reader.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Returns a point-in-time [`Searcher`] over the currently loaded index generation.
    #[must_use]
    pub fn searcher(&self) -> Searcher {
        self.reader.searcher()
    }

    /// Reloads the reader to observe newly committed Tantivy segments.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::Tantivy`] if Tantivy fails to reload segment readers.
    pub fn reload(&self) -> Result<(), SearchError> {
        self.reader.reload()?;
        Ok(())
    }

    /// Returns the validated [`SearchFields`] handles for this index.
    #[must_use]
    pub const fn fields(&self) -> SearchFields {
        self.fields
    }

    /// Returns the [`TokenizerConfig`] associated with this index.
    #[must_use]
    pub const fn tokenizer_config(&self) -> &TokenizerConfig {
        &self.tokenizer_cfg
    }

    /// Computes a point-in-time [`SearchIndexStatsSnapshot`] (`last_indexed_id`, `docs`,
    /// `segments`, and GC-safe `disk_bytes`).
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::IndexCorrupt`], [`SearchError::IndexIncompatibleVersion`],
    /// [`SearchError::IndexIncompatibleConfig`], [`SearchError::Tantivy`], or [`SearchError::Io`].
    pub fn stats_snapshot(&self) -> Result<SearchIndexStatsSnapshot, SearchError> {
        let metas = self
            .index
            .load_metas()
            .map_err(|err| map_open_error(&self.dir, err))?;
        let payload = parse_and_validate_payload(&self.dir, &metas, &self.tokenizer_cfg)?;
        let searcher = self.reader.searcher();
        let docs = searcher.num_docs();
        let segments = u64::try_from(searcher.segment_readers().len()).unwrap_or(u64::MAX);
        let disk_bytes = measure_dir_bytes(&self.dir)?;
        Ok(SearchIndexStatsSnapshot {
            last_indexed_id: payload.last_indexed_id,
            docs,
            segments,
            disk_bytes,
        })
    }
}

/// Exclusive Tantivy index writer owning `<search_index_dir>.lock`, atomic `meta.json` commits,
/// and a paired [`SearchIndexReader`].
pub struct SearchIndexWriter {
    dir: PathBuf,
    writer: IndexWriter,
    reader: SearchIndexReader,
    committed_last_id: u64,
    // Drop `writer` (releasing `.tantivy-writer.lock`) before releasing `<search_index_dir>.lock`.
    lock: SearchIndexLock,
    #[cfg(test)]
    fail_next_commit: AtomicBool,
    #[cfg(test)]
    fail_next_reload: AtomicBool,
}

impl fmt::Debug for SearchIndexWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SearchIndexWriter")
            .field("dir", &self.dir)
            .field("committed_last_id", &self.committed_last_id)
            .field("reader", &self.reader)
            .field("lock_path", &self.lock.path())
            .finish_non_exhaustive()
    }
}

impl SearchIndexWriter {
    /// Opens an existing search index or creates and atomically initializes a fresh one in `dir`.
    ///
    /// When `dir` does not exist or is an empty directory, initializes the index and performs an
    /// immediate atomic commit with `last_indexed_id = 0` so `meta.json` always carries a valid
    /// [`IndexCommitPayload`] before returning.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::IndexLocked`], [`SearchError::InvalidIndexPath`],
    /// [`SearchError::IndexCorrupt`], [`SearchError::IndexIncompatibleVersion`],
    /// [`SearchError::IndexIncompatibleConfig`], [`SearchError::IndexAheadOfMetadata`],
    /// [`SearchError::Tantivy`], or [`SearchError::Io`].
    pub fn open_or_create(
        dir: &Path,
        cfg: &SearchIndexConfigResolved,
        sqlite_max_id: u64,
    ) -> Result<Self, SearchError> {
        let _ = check_dir_exists(dir)?;
        let lock = SearchIndexLock::acquire(dir)?;

        if !check_dir_exists(dir)? {
            fs::create_dir_all(dir)?;
            return Self::init_fresh_with_lock(dir, cfg, lock);
        }
        if fs::read_dir(dir)?.next().is_none() {
            return Self::init_fresh_with_lock(dir, cfg, lock);
        }
        if !dir.join(META_JSON_FILE).is_file() {
            return Err(SearchError::IndexCorrupt {
                path: dir.to_path_buf(),
                reason: "non-empty search index directory is missing meta.json".to_owned(),
            });
        }
        Self::open_existing_locked(dir, cfg, sqlite_max_id, lock)
    }

    /// Opens an already-initialized search index using an already-held [`SearchIndexLock`]
    /// (used by `open_or_create` and `rebuild_search_index --resume`).
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::IndexMissing`] if `dir` does not exist, is empty, or lacks `meta.json`,
    /// or [`SearchError::InvalidIndexPath`], [`SearchError::IndexCorrupt`],
    /// [`SearchError::IndexIncompatibleVersion`], [`SearchError::IndexIncompatibleConfig`],
    /// [`SearchError::IndexAheadOfMetadata`], [`SearchError::IndexLocked`], [`SearchError::Tantivy`],
    /// or [`SearchError::Io`].
    pub(crate) fn open_existing_locked(
        dir: &Path,
        cfg: &SearchIndexConfigResolved,
        sqlite_max_id: u64,
        lock: SearchIndexLock,
    ) -> Result<Self, SearchError> {
        ensure_existing_index_dir(dir)?;
        let tokenizer_cfg = TokenizerConfig::from(cfg);
        let (index, fields, payload) = open_validated_index(dir, &tokenizer_cfg, sqlite_max_id)?;
        let writer = open_tantivy_writer(dir, &index, cfg)?;
        let reader = build_manual_reader(&index)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            writer,
            reader: SearchIndexReader {
                dir: dir.to_path_buf(),
                index,
                reader,
                fields,
                tokenizer_cfg,
            },
            committed_last_id: payload.last_indexed_id,
            lock,
            #[cfg(test)]
            fail_next_commit: AtomicBool::new(false),
            #[cfg(test)]
            fail_next_reload: AtomicBool::new(false),
        })
    }

    /// Creates and initializes a brand-new search index in an empty or newly created `dir`
    /// using an already-held [`SearchIndexLock`] (used by `rebuild_search_index`).
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::InvalidIndexPath`], [`SearchError::IndexLocked`],
    /// [`SearchError::Tantivy`], or [`SearchError::Io`].
    pub fn create_fresh_locked(
        dir: &Path,
        cfg: &SearchIndexConfigResolved,
        lock: SearchIndexLock,
    ) -> Result<Self, SearchError> {
        fs::create_dir_all(dir)?;
        Self::init_fresh_with_lock(dir, cfg, lock)
    }

    fn init_fresh_with_lock(
        dir: &Path,
        cfg: &SearchIndexConfigResolved,
        lock: SearchIndexLock,
    ) -> Result<Self, SearchError> {
        let tokenizer_cfg = TokenizerConfig::from(cfg);
        let (schema, fields) = build_schema();
        let index = Index::create_in_dir(dir, schema)?;
        let writer = open_tantivy_writer(dir, &index, cfg)?;
        let reader = build_manual_reader(&index)?;
        let mut handle = Self {
            dir: dir.to_path_buf(),
            writer,
            reader: SearchIndexReader {
                dir: dir.to_path_buf(),
                index,
                reader,
                fields,
                tokenizer_cfg,
            },
            committed_last_id: 0,
            lock,
            #[cfg(test)]
            fail_next_commit: AtomicBool::new(false),
            #[cfg(test)]
            fail_next_reload: AtomicBool::new(false),
        };
        handle.commit_with_watermark(0)?;
        Ok(handle)
    }

    /// Pre-tokenizes `name` and `files` and stages a torrent document into the Tantivy writer.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::Tantivy`] if Tantivy rejects the staged document.
    pub fn add_torrent(
        &self,
        id: TorrentId,
        name: &str,
        files: &[TorrentFile],
    ) -> Result<(), SearchError> {
        let fields = self.reader.fields;
        let cfg = &self.reader.tokenizer_cfg;
        let mut doc = TantivyDocument::new();
        doc.add_pre_tokenized_text(fields.name, build_pre_tokenized_name(name, cfg));
        doc.add_pre_tokenized_text(fields.files, build_pre_tokenized_files(files, cfg));
        doc.add_u64(fields.torrent_id, id.get());
        self.writer.add_document(doc)?;
        Ok(())
    }

    /// Atomically commits staged documents together with `last_indexed_id` in `meta.json` and
    /// reloads the paired [`SearchIndexReader`].
    ///
    /// Commits with `last_indexed_id == self.committed_last_id` are allowed (e.g., initial `0`
    /// watermark or flushing without advancing IDs), whereas regressed watermarks
    /// (`last_indexed_id < self.committed_last_id`) fail fast before preparing the commit.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::NonMonotonicWatermark`] if `last_indexed_id < self.committed_last_id`,
    /// [`SearchError::IndexCorrupt`] if payload serialization fails, or [`SearchError::Tantivy`]
    /// if prepare/commit/reload fails.
    pub fn commit_with_watermark(
        &mut self,
        last_indexed_id: u64,
    ) -> Result<IndexCommitPayload, SearchError> {
        if last_indexed_id < self.committed_last_id {
            return Err(SearchError::NonMonotonicWatermark {
                previous: self.committed_last_id,
                attempted: last_indexed_id,
            });
        }
        #[cfg(test)]
        if self.fail_next_commit.swap(false, Ordering::SeqCst) {
            return Err(SearchError::Io(io::Error::other(
                "injected search index commit failure",
            )));
        }
        let payload = IndexCommitPayload::for_config(&self.reader.tokenizer_cfg, last_indexed_id);
        let payload_json =
            serde_json::to_string(&payload).map_err(|err| SearchError::IndexCorrupt {
                path: self.dir.clone(),
                reason: format!("failed to serialize commit payload: {err}"),
            })?;
        let mut prepared = self.writer.prepare_commit()?;
        prepared.set_payload(&payload_json);
        prepared.commit()?;
        self.committed_last_id = last_indexed_id;
        #[cfg(test)]
        if self.fail_next_reload.swap(false, Ordering::SeqCst) {
            return Err(SearchError::Io(io::Error::other(
                "injected search index reader reload failure",
            )));
        }
        self.reader.reload()?;
        Ok(payload)
    }

    /// Rolls back uncommitted staged documents back to the last durable commit.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::Tantivy`] if Tantivy rollback fails.
    pub fn rollback(&mut self) -> Result<(), SearchError> {
        self.writer.rollback()?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn inject_next_commit_failure(&self) {
        self.fail_next_commit.store(true, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn inject_next_reload_failure(&self) {
        self.fail_next_reload.store(true, Ordering::SeqCst);
    }

    /// Switches the writer to [`NoMergePolicy`] so a graceful shutdown commit does not spawn new
    /// background segment merges.
    pub fn set_no_merge_policy(&self) {
        self.writer.set_merge_policy(Box::new(NoMergePolicy));
    }

    /// Consumes the writer, waits for active merge threads to finish, and then releases the
    /// advisory writer lock (intended for offline `rebuild_search_index` completion).
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::Tantivy`] if joining Tantivy merge/worker threads reports an error.
    pub fn wait_merging_threads(self) -> Result<(), SearchError> {
        let Self { writer, lock, .. } = self;
        writer.wait_merging_threads()?;
        drop(lock);
        Ok(())
    }

    /// Returns the filesystem directory path of this index writer.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Returns a clone of the paired [`SearchIndexReader`].
    #[must_use]
    pub fn reader(&self) -> SearchIndexReader {
        self.reader.clone()
    }

    /// Returns the last durably committed `last_indexed_id` watermark.
    #[must_use]
    pub const fn committed_last_id(&self) -> u64 {
        self.committed_last_id
    }

    /// Returns the validated [`SearchFields`] handles for this index.
    #[must_use]
    pub const fn fields(&self) -> SearchFields {
        self.reader.fields
    }
}

fn ensure_existing_index_dir(dir: &Path) -> Result<(), SearchError> {
    if !check_dir_exists(dir)? || fs::read_dir(dir)?.next().is_none() {
        return Err(SearchError::IndexMissing(dir.to_path_buf()));
    }
    match fs::metadata(dir.join(META_JSON_FILE)) {
        Ok(meta) if meta.is_file() => Ok(()),
        Ok(_) => Err(SearchError::IndexMissing(dir.to_path_buf())),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            Err(SearchError::IndexMissing(dir.to_path_buf()))
        }
        Err(err) => Err(SearchError::Io(err)),
    }
}

fn check_dir_exists(dir: &Path) -> Result<bool, SearchError> {
    match fs::metadata(dir) {
        Ok(meta) if meta.is_dir() => Ok(true),
        Ok(_) => Err(SearchError::InvalidIndexPath {
            path: dir.to_path_buf(),
            reason: "search index path exists and is not a directory".to_owned(),
        }),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) if err.kind() == io::ErrorKind::NotADirectory => {
            Err(SearchError::InvalidIndexPath {
                path: dir.to_path_buf(),
                reason: "parent path component is not a directory".to_owned(),
            })
        }
        Err(err) => Err(SearchError::Io(err)),
    }
}

fn build_writer_options(cfg: &SearchIndexConfigResolved) -> IndexWriterOptions {
    let writer_memory_bytes =
        usize::try_from(cfg.writer_memory_mb.as_bytes()).unwrap_or(usize::MAX);
    let merge_threads = cfg.merge_threads.get();
    let max_workers = merge_threads.min(4);
    let num_worker_threads =
        (writer_memory_bytes / TANTIVY_MIN_WORKER_MEM_BYTES).clamp(1, max_workers);
    let memory_budget_per_thread = (writer_memory_bytes / num_worker_threads)
        .clamp(TANTIVY_MIN_WORKER_MEM_BYTES, TANTIVY_MAX_WORKER_MEM_BYTES);

    IndexWriterOptions::builder()
        .num_worker_threads(num_worker_threads)
        .memory_budget_per_thread(memory_budget_per_thread)
        .num_merge_threads(merge_threads)
        .build()
}

fn open_tantivy_writer(
    dir: &Path,
    index: &Index,
    cfg: &SearchIndexConfigResolved,
) -> Result<IndexWriter, SearchError> {
    let options = build_writer_options(cfg);
    let writer = index
        .writer_with_options::<TantivyDocument>(options)
        .map_err(|err| match err {
            tantivy::TantivyError::LockFailure(_, _) => SearchError::IndexLocked(dir.to_path_buf()),
            other => SearchError::Tantivy(other),
        })?;
    writer.set_merge_policy(Box::new(LogMergePolicy::default()));
    Ok(writer)
}

fn build_manual_reader(index: &Index) -> Result<IndexReader, SearchError> {
    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()?;
    Ok(reader)
}

fn open_validated_index(
    dir: &Path,
    tokenizer_cfg: &TokenizerConfig,
    sqlite_max_id: u64,
) -> Result<(Index, SearchFields, IndexCommitPayload), SearchError> {
    let index = Index::open_in_dir(dir).map_err(|err| map_open_error(dir, err))?;
    let fields = validate_schema(&index.schema(), dir)?;
    let metas = index.load_metas().map_err(|err| map_open_error(dir, err))?;
    let payload = parse_and_validate_payload(dir, &metas, tokenizer_cfg)?;
    if payload.last_indexed_id > sqlite_max_id {
        return Err(SearchError::IndexAheadOfMetadata {
            path: dir.to_path_buf(),
            index_last_id: payload.last_indexed_id,
            sqlite_max_id,
        });
    }
    Ok((index, fields, payload))
}

fn map_open_error(dir: &Path, err: tantivy::TantivyError) -> SearchError {
    match err {
        tantivy::TantivyError::DataCorruption(dc) => SearchError::IndexCorrupt {
            path: dir.to_path_buf(),
            reason: format!("{dc:?}"),
        },
        tantivy::TantivyError::IncompatibleIndex(incompat) => SearchError::IndexCorrupt {
            path: dir.to_path_buf(),
            reason: format!("incompatible Tantivy format: {incompat:?}"),
        },
        tantivy::TantivyError::OpenReadError(open_err) => SearchError::IndexCorrupt {
            path: dir.to_path_buf(),
            reason: format!("failed to read index metadata: {open_err:?}"),
        },
        other => SearchError::Tantivy(other),
    }
}

fn validate_schema(schema: &Schema, dir: &Path) -> Result<SearchFields, SearchError> {
    let name = validate_text_field(schema, FIELD_NAME, dir)?;
    let files = validate_text_field(schema, FIELD_FILES, dir)?;

    let torrent_id = schema
        .get_field(FIELD_TORRENT_ID)
        .map_err(|_| SearchError::IndexCorrupt {
            path: dir.to_path_buf(),
            reason: format!("missing schema field `{FIELD_TORRENT_ID}`"),
        })?;
    let id_entry = schema.get_field_entry(torrent_id);
    if !matches!(id_entry.field_type(), FieldType::U64(_))
        || !id_entry.is_fast()
        || id_entry.is_stored()
        || id_entry.is_indexed()
    {
        return Err(SearchError::IndexCorrupt {
            path: dir.to_path_buf(),
            reason: format!("unexpected field configuration for `{FIELD_TORRENT_ID}`"),
        });
    }

    Ok(SearchFields {
        name,
        files,
        torrent_id,
    })
}

fn validate_text_field(
    schema: &Schema,
    field_name: &str,
    dir: &Path,
) -> Result<tantivy::schema::Field, SearchError> {
    let field = schema
        .get_field(field_name)
        .map_err(|_| SearchError::IndexCorrupt {
            path: dir.to_path_buf(),
            reason: format!("missing schema field `{field_name}`"),
        })?;
    let entry = schema.get_field_entry(field);
    if !matches!(entry.field_type(), FieldType::Str(_))
        || entry.field_type().get_index_record_option()
            != Some(IndexRecordOption::WithFreqsAndPositions)
        || entry.is_stored()
        || entry.is_fast()
    {
        return Err(SearchError::IndexCorrupt {
            path: dir.to_path_buf(),
            reason: format!("unexpected field configuration for `{field_name}`"),
        });
    }
    Ok(field)
}

fn parse_and_validate_payload(
    dir: &Path,
    metas: &IndexMeta,
    tokenizer_cfg: &TokenizerConfig,
) -> Result<IndexCommitPayload, SearchError> {
    let Some(payload_raw) = metas.payload.as_deref() else {
        return Err(SearchError::IndexCorrupt {
            path: dir.to_path_buf(),
            reason: "missing index commit payload in meta.json".to_owned(),
        });
    };
    let payload: IndexCommitPayload =
        serde_json::from_str(payload_raw).map_err(|err| SearchError::IndexCorrupt {
            path: dir.to_path_buf(),
            reason: format!("invalid commit payload JSON: {err}"),
        })?;

    if payload.schema_version != CURRENT_SCHEMA_VERSION
        || payload.tokenizer_version != CURRENT_TOKENIZER_VERSION
    {
        return Err(SearchError::IndexIncompatibleVersion {
            path: dir.to_path_buf(),
            found_schema: payload.schema_version,
            expected_schema: CURRENT_SCHEMA_VERSION,
            found_tokenizer: payload.tokenizer_version,
            expected_tokenizer: CURRENT_TOKENIZER_VERSION,
        });
    }

    let expected_name = tokenizer_cfg.max_name_tokens.get();
    let expected_file = tokenizer_cfg.max_file_tokens.get();
    let expected_bytes = tokenizer_cfg.max_token_bytes.get();
    if payload.max_name_tokens != expected_name
        || payload.max_file_tokens != expected_file
        || payload.max_token_bytes != expected_bytes
    {
        return Err(SearchError::IndexIncompatibleConfig {
            path: dir.to_path_buf(),
            reason: format!(
                "index built with (max_name_tokens={}, max_file_tokens={}, max_token_bytes={}), \
                 configured with ({expected_name}, {expected_file}, {expected_bytes})",
                payload.max_name_tokens, payload.max_file_tokens, payload.max_token_bytes
            ),
        });
    }

    Ok(payload)
}

fn measure_dir_bytes(dir: &Path) -> Result<u64, SearchError> {
    let mut total = 0_u64;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        let entries = match fs::read_dir(&current) {
            Ok(entries) => entries,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(SearchError::Io(err)),
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(err) => return Err(SearchError::Io(err)),
            };
            let file_type = match entry.file_type() {
                Ok(ft) => ft,
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(err) => return Err(SearchError::Io(err)),
            };
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_dir() {
                stack.push(entry.path());
            } else if file_type.is_file() {
                match entry.metadata() {
                    Ok(meta) => {
                        total = total.saturating_add(meta.len());
                    }
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                    Err(err) => return Err(SearchError::Io(err)),
                }
            }
        }
    }
    Ok(total)
}

fn lock_path_for_dir(dir: &Path) -> Result<PathBuf, SearchError> {
    if dir.as_os_str().is_empty() {
        return Err(SearchError::InvalidIndexPath {
            path: dir.to_path_buf(),
            reason: "search_index_dir must not be empty".to_owned(),
        });
    }
    let norm = lexical_normalize(dir);
    let Some(name) = norm.file_name() else {
        return Err(SearchError::InvalidIndexPath {
            path: dir.to_path_buf(),
            reason: "search_index_dir must have a terminal directory name".to_owned(),
        });
    };
    let mut lock_name = OsString::from(name);
    lock_name.push(".lock");
    Ok(norm.with_file_name(lock_name))
}

fn inspect_target_dir_entry(search_index_dir: &Path) -> Result<bool, SearchError> {
    match fs::symlink_metadata(search_index_dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                match fs::metadata(search_index_dir) {
                    Ok(target) if target.is_dir() => Ok(true),
                    Ok(_) => Err(SearchError::InvalidIndexPath {
                        path: search_index_dir.to_path_buf(),
                        reason: "symlink target is not a directory".to_owned(),
                    }),
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {
                        Err(SearchError::InvalidIndexPath {
                            path: search_index_dir.to_path_buf(),
                            reason: "dangling symlink".to_owned(),
                        })
                    }
                    Err(err) => Err(SearchError::Io(err)),
                }
            } else if meta.is_dir() {
                Ok(false)
            } else {
                Err(SearchError::InvalidIndexPath {
                    path: search_index_dir.to_path_buf(),
                    reason: "exists and is not a directory".to_owned(),
                })
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) if err.kind() == io::ErrorKind::NotADirectory => {
            Err(SearchError::InvalidIndexPath {
                path: search_index_dir.to_path_buf(),
                reason: "parent path component is not a directory".to_owned(),
            })
        }
        Err(err) => Err(SearchError::Io(err)),
    }
}

fn build_protected_targets(
    meta_path: &Path,
    derived_dir: &Path,
    derived_lock: &Path,
) -> Vec<PathBuf> {
    let mut targets = Vec::with_capacity(3 + SIDECAR_SUFFIXES.len());
    targets.push(meta_path.to_path_buf());
    for suffix in SIDECAR_SUFFIXES {
        let mut sidecar = OsString::from(meta_path.as_os_str());
        sidecar.push(suffix);
        targets.push(PathBuf::from(sidecar));
    }
    targets.push(derived_dir.to_path_buf());
    targets.push(derived_lock.to_path_buf());
    targets
}

fn check_disjoint_against(
    candidate: &Path,
    protected: &[PathBuf],
    phase: &str,
) -> Result<(), SearchError> {
    for target in protected {
        if is_same_or_descendant(candidate, target) || is_same_or_descendant(target, candidate) {
            return Err(SearchError::InvalidIndexPath {
                path: candidate.to_path_buf(),
                reason: format!(
                    "{phase} path `{}` overlaps protected path `{}`",
                    candidate.display(),
                    target.display()
                ),
            });
        }
    }
    Ok(())
}

fn anchor_and_normalize(path: &Path) -> Result<PathBuf, SearchError> {
    let anchored = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    Ok(lexical_normalize(&anchored))
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    let mut normal_depth = 0_usize;
    let mut is_abs = false;

    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => {
                is_abs = true;
                out.push(Component::RootDir.as_os_str());
            }
            Component::CurDir => {}
            Component::ParentDir => {
                if normal_depth > 0 {
                    out.pop();
                    normal_depth -= 1;
                } else if !is_abs {
                    out.push(Component::ParentDir.as_os_str());
                }
            }
            Component::Normal(seg) => {
                out.push(seg);
                normal_depth += 1;
            }
        }
    }
    if out.as_os_str().is_empty() {
        out.push(".");
    }
    out
}

fn canonicalize_with_existing_ancestor(abs_norm: &Path) -> Result<PathBuf, SearchError> {
    if let Ok(canon) = fs::canonicalize(abs_norm) {
        return Ok(canon);
    }
    let mut suffix: Vec<OsString> = Vec::new();
    let mut cursor = abs_norm.to_path_buf();
    loop {
        if let Ok(canon) = fs::canonicalize(&cursor) {
            let mut joined = canon;
            for part in suffix.into_iter().rev() {
                joined.push(part);
            }
            return Ok(joined);
        }
        if let Ok(meta) = fs::symlink_metadata(&cursor)
            && meta.file_type().is_symlink()
        {
            return Err(SearchError::InvalidIndexPath {
                path: abs_norm.to_path_buf(),
                reason: format!("dangling symlink at `{}`", cursor.display()),
            });
        }
        let Some(name) = cursor.file_name() else {
            return Ok(abs_norm.to_path_buf());
        };
        suffix.push(name.to_os_string());
        if !cursor.pop() {
            return Ok(abs_norm.to_path_buf());
        }
    }
}

fn is_filesystem_root(path: &Path) -> bool {
    path.parent().is_none()
}

fn is_same_or_descendant(candidate: &Path, ancestor: &Path) -> bool {
    candidate == ancestor || candidate.starts_with(ancestor)
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::time::Duration;

    use bt_config::{MemorySizeMb, PositiveF64, SearchIndexConfigResolved};
    use tantivy::collector::TopDocs;
    use tempfile::TempDir;

    use super::*;
    use crate::query::ParsedQuery;
    use crate::query_compiler::compile_query;

    fn test_search_cfg() -> SearchIndexConfigResolved {
        SearchIndexConfigResolved {
            writer_memory_mb: MemorySizeMb::new(16, "search.writer_memory_mb").unwrap(),
            merge_threads: NonZeroUsize::new(1).unwrap(),
            commit_batch_size: NonZeroUsize::new(100).unwrap(),
            commit_interval: Duration::from_secs(60),
            rebuild_commit_batch_size: NonZeroUsize::new(1_000).unwrap(),
            max_indexed_name_tokens: NonZeroUsize::new(256).unwrap(),
            max_indexed_file_tokens: NonZeroUsize::new(2_048).unwrap(),
            max_token_bytes: NonZeroUsize::new(64).unwrap(),
            name_boost: PositiveF64::new(2.5, "search.name_boost").unwrap(),
            default_ranked_limit: NonZeroUsize::new(100).unwrap(),
            max_ranked_limit: NonZeroUsize::new(10_000).unwrap(),
            hydration_batch_size: NonZeroUsize::new(256).unwrap(),
        }
    }

    fn tid(raw: u64) -> TorrentId {
        TorrentId::try_from_u64(raw).expect("valid torrent id")
    }

    fn search_doc_ids(reader: &SearchIndexReader, raw_query: &str) -> Vec<u64> {
        let parsed = ParsedQuery::parse(raw_query).expect("parse query");
        let query = compile_query(&parsed, &reader.fields(), reader.tokenizer_config(), None)
            .expect("compile query");
        let searcher = reader.searcher();
        let top = searcher
            .search(&query, &TopDocs::with_limit(50).order_by_score())
            .expect("search");
        let mut ids: Vec<u64> = top
            .into_iter()
            .map(|(_, addr)| {
                searcher
                    .segment_reader(addr.segment_ord)
                    .fast_fields()
                    .u64(FIELD_TORRENT_ID)
                    .expect("u64 fast field")
                    .first(addr.doc_id)
                    .expect("torrent_id value")
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    fn rewrite_meta_payload(dir: &Path, payload: Option<serde_json::Value>) {
        let meta_path = dir.join(META_JSON_FILE);
        let raw = fs::read_to_string(&meta_path).expect("read meta.json");
        let mut json: serde_json::Value = serde_json::from_str(&raw).expect("parse meta.json");
        let obj = json.as_object_mut().expect("meta.json object");
        match payload {
            Some(value) => {
                obj.insert("payload".to_owned(), value);
            }
            None => {
                obj.remove("payload");
            }
        }
        fs::write(&meta_path, serde_json::to_vec(&json).expect("serialize"))
            .expect("write meta.json");
    }

    #[test]
    fn open_or_create_initializes_missing_and_empty_dirs_with_zero_watermark() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_search_cfg();

        // 1. Non-existent directory.
        let non_existent = tmp.path().join("fresh_missing");
        let writer = SearchIndexWriter::open_or_create(&non_existent, &cfg, 0)
            .expect("create in non-existent dir");
        assert_eq!(writer.committed_last_id(), 0);
        assert!(non_existent.join(META_JSON_FILE).is_file());
        assert!(tmp.path().join("fresh_missing.lock").is_file());
        let snap = writer.reader().stats_snapshot().expect("snapshot");
        assert_eq!(snap.last_indexed_id, 0);
        assert_eq!(snap.docs, 0);
        assert!(snap.disk_bytes > 0);
        writer.wait_merging_threads().expect("wait merge");

        // Re-opening both as writer and read-only reader succeeds cleanly.
        let reader =
            SearchIndexReader::open_existing(&non_existent, &cfg, 0).expect("open_existing");
        assert_eq!(reader.stats_snapshot().expect("snap").last_indexed_id, 0);
        drop(reader);
        let writer2 =
            SearchIndexWriter::open_or_create(&non_existent, &cfg, 0).expect("reopen writer");
        assert_eq!(writer2.committed_last_id(), 0);
        writer2.wait_merging_threads().expect("wait merge 2");

        // 2. Pre-existing empty directory (e.g., container mount point).
        let empty_dir = tmp.path().join("empty_mount");
        fs::create_dir_all(&empty_dir).expect("mkdir");
        let writer3 =
            SearchIndexWriter::open_or_create(&empty_dir, &cfg, 0).expect("create in empty dir");
        assert_eq!(writer3.committed_last_id(), 0);
        assert!(empty_dir.join(META_JSON_FILE).is_file());
        writer3.wait_merging_threads().expect("wait merge 3");
        let reader2 =
            SearchIndexReader::open_existing(&empty_dir, &cfg, 0).expect("open_existing empty");
        assert_eq!(reader2.stats_snapshot().expect("snap").last_indexed_id, 0);
    }

    #[test]
    fn writer_memory_boundaries_16mb_and_4096mb_commit_cleanly() {
        let tmp = TempDir::new().expect("tempdir");

        // Minimum allowed writer_memory_mb = 16 (exercises 16 MiB > 15 MB floor).
        let min_cfg = test_search_cfg();
        let min_dir = tmp.path().join("min_mem");
        let mut writer =
            SearchIndexWriter::open_or_create(&min_dir, &min_cfg, 10).expect("open min mem");
        writer
            .add_torrent(
                tid(1),
                "Ubuntu 24.04 LTS",
                &[TorrentFile {
                    path: "ubuntu.iso".to_owned(),
                    size: 1_000,
                }],
            )
            .expect("add");
        let payload = writer.commit_with_watermark(1).expect("commit");
        assert_eq!(payload.last_indexed_id, 1);
        assert_eq!(search_doc_ids(&writer.reader(), "ubuntu"), vec![1]);
        writer.wait_merging_threads().expect("wait");

        // Maximum allowed writer_memory_mb = 4096 with 1 merge thread must clamp cleanly
        // below Tantivy's u32::MAX - MARGIN_IN_BYTES ceiling.
        let mut max_cfg = test_search_cfg();
        max_cfg.writer_memory_mb = MemorySizeMb::new(4096, "search.writer_memory_mb").unwrap();
        let max_dir = tmp.path().join("max_mem");
        let max_writer =
            SearchIndexWriter::open_or_create(&max_dir, &max_cfg, 0).expect("open max mem");
        max_writer.wait_merging_threads().expect("wait max");
    }

    #[test]
    fn open_existing_missing_or_empty_returns_index_missing_without_touching_disk() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_search_cfg();

        let missing_dir = tmp.path().join("never_created");
        let err = SearchIndexReader::open_existing(&missing_dir, &cfg, 0).unwrap_err();
        assert!(matches!(err, SearchError::IndexMissing(ref p) if p == &missing_dir));
        assert!(!missing_dir.exists());
        assert!(!tmp.path().join("never_created.lock").exists());

        let empty_dir = tmp.path().join("empty_dir");
        fs::create_dir_all(&empty_dir).expect("mkdir");
        let err = SearchIndexReader::open_existing(&empty_dir, &cfg, 0).unwrap_err();
        assert!(matches!(err, SearchError::IndexMissing(ref p) if p == &empty_dir));
        assert!(fs::read_dir(&empty_dir).expect("read_dir").next().is_none());
        assert!(!tmp.path().join("empty_dir.lock").exists());

        // Non-empty directory without meta.json: reader returns IndexMissing without writing,
        // while writer returns IndexCorrupt without overwriting existing files.
        let no_meta = tmp.path().join("non_empty_no_meta");
        fs::create_dir_all(&no_meta).expect("mkdir");
        fs::write(no_meta.join("keep.txt"), b"important").expect("write");
        let reader_err = SearchIndexReader::open_existing(&no_meta, &cfg, 0).unwrap_err();
        assert!(matches!(reader_err, SearchError::IndexMissing(_)));
        assert!(!no_meta.join(META_JSON_FILE).exists());
        assert_eq!(fs::read(no_meta.join("keep.txt")).unwrap(), b"important");

        let writer_err = SearchIndexWriter::open_or_create(&no_meta, &cfg, 0).unwrap_err();
        assert!(matches!(writer_err, SearchError::IndexCorrupt { .. }));
        assert!(!no_meta.join(META_JSON_FILE).exists());
        assert_eq!(fs::read(no_meta.join("keep.txt")).unwrap(), b"important");
    }

    #[test]
    fn corrupt_meta_and_invalid_payloads_return_index_corrupt() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_search_cfg();

        // Missing payload field in meta.json.
        let dir1 = tmp.path().join("missing_payload");
        SearchIndexWriter::open_or_create(&dir1, &cfg, 0)
            .unwrap()
            .wait_merging_threads()
            .unwrap();
        rewrite_meta_payload(&dir1, None);
        assert!(matches!(
            SearchIndexReader::open_existing(&dir1, &cfg, 0),
            Err(SearchError::IndexCorrupt { .. })
        ));
        assert!(matches!(
            SearchIndexWriter::open_or_create(&dir1, &cfg, 0),
            Err(SearchError::IndexCorrupt { .. })
        ));

        // Malformed JSON inside payload string.
        let dir2 = tmp.path().join("bad_json_payload");
        SearchIndexWriter::open_or_create(&dir2, &cfg, 0)
            .unwrap()
            .wait_merging_threads()
            .unwrap();
        rewrite_meta_payload(
            &dir2,
            Some(serde_json::Value::String("{not json".to_owned())),
        );
        assert!(matches!(
            SearchIndexReader::open_existing(&dir2, &cfg, 0),
            Err(SearchError::IndexCorrupt { .. })
        ));

        // Truncated/corrupt meta.json itself.
        let dir3 = tmp.path().join("corrupt_meta_file");
        SearchIndexWriter::open_or_create(&dir3, &cfg, 0)
            .unwrap()
            .wait_merging_threads()
            .unwrap();
        fs::write(dir3.join(META_JSON_FILE), b"{corrupt_meta").expect("write corrupt meta");
        assert!(matches!(
            SearchIndexReader::open_existing(&dir3, &cfg, 0),
            Err(SearchError::IndexCorrupt { .. })
        ));
        assert!(matches!(
            SearchIndexWriter::open_or_create(&dir3, &cfg, 0),
            Err(SearchError::IndexCorrupt { .. })
        ));

        // Wrong schema fields in an otherwise valid Tantivy index.
        let dir4 = tmp.path().join("wrong_schema");
        fs::create_dir_all(&dir4).expect("mkdir");
        let mut wrong_builder = Schema::builder();
        wrong_builder.add_text_field("other", TextOptions::default());
        let idx = Index::create_in_dir(&dir4, wrong_builder.build()).expect("create");
        let mut w = idx.writer::<TantivyDocument>(20_000_000).expect("writer");
        let payload = serde_json::to_string(&IndexCommitPayload::for_config(
            &TokenizerConfig::from(&cfg),
            0,
        ))
        .unwrap();
        let mut prep = w.prepare_commit().unwrap();
        prep.set_payload(&payload);
        prep.commit().unwrap();
        w.wait_merging_threads().unwrap();
        assert!(matches!(
            SearchIndexReader::open_existing(&dir4, &cfg, 0),
            Err(SearchError::IndexCorrupt { .. })
        ));
    }

    #[test]
    fn incompatible_version_config_and_ahead_of_metadata_fail_fast() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_search_cfg();
        let dir = tmp.path().join("version_checks");

        let mut writer = SearchIndexWriter::open_or_create(&dir, &cfg, 10).expect("init");
        writer.add_torrent(tid(5), "Debian Bookworm", &[]).unwrap();
        writer.commit_with_watermark(5).unwrap();
        writer.wait_merging_threads().unwrap();

        // Ahead of SQLite max_id (`5 > 4`).
        assert!(matches!(
            SearchIndexReader::open_existing(&dir, &cfg, 4),
            Err(SearchError::IndexAheadOfMetadata {
                index_last_id: 5,
                sqlite_max_id: 4,
                ..
            })
        ));
        assert!(matches!(
            SearchIndexWriter::open_or_create(&dir, &cfg, 4),
            Err(SearchError::IndexAheadOfMetadata {
                index_last_id: 5,
                sqlite_max_id: 4,
                ..
            })
        ));

        // Incompatible max_indexed_name_tokens / max_indexed_file_tokens / max_token_bytes.
        let mut bad_name_cfg = cfg.clone();
        bad_name_cfg.max_indexed_name_tokens = NonZeroUsize::new(128).unwrap();
        assert!(matches!(
            SearchIndexReader::open_existing(&dir, &bad_name_cfg, 10),
            Err(SearchError::IndexIncompatibleConfig { .. })
        ));

        let mut bad_file_cfg = cfg.clone();
        bad_file_cfg.max_indexed_file_tokens = NonZeroUsize::new(512).unwrap();
        assert!(matches!(
            SearchIndexReader::open_existing(&dir, &bad_file_cfg, 10),
            Err(SearchError::IndexIncompatibleConfig { .. })
        ));

        let mut bad_bytes_cfg = cfg.clone();
        bad_bytes_cfg.max_token_bytes = NonZeroUsize::new(32).unwrap();
        assert!(matches!(
            SearchIndexReader::open_existing(&dir, &bad_bytes_cfg, 10),
            Err(SearchError::IndexIncompatibleConfig { .. })
        ));

        // Mismatched schema_version.
        let mut bad_schema_payload =
            IndexCommitPayload::for_config(&TokenizerConfig::from(&cfg), 5);
        bad_schema_payload.schema_version = CURRENT_SCHEMA_VERSION + 1;
        rewrite_meta_payload(
            &dir,
            Some(serde_json::Value::String(
                serde_json::to_string(&bad_schema_payload).unwrap(),
            )),
        );
        assert!(matches!(
            SearchIndexReader::open_existing(&dir, &cfg, 10),
            Err(SearchError::IndexIncompatibleVersion {
                found_schema: 2,
                expected_schema: CURRENT_SCHEMA_VERSION,
                found_tokenizer: CURRENT_TOKENIZER_VERSION,
                expected_tokenizer: CURRENT_TOKENIZER_VERSION,
                ..
            })
        ));

        // Mismatched tokenizer_version.
        let mut bad_tok_payload = IndexCommitPayload::for_config(&TokenizerConfig::from(&cfg), 5);
        bad_tok_payload.tokenizer_version = CURRENT_TOKENIZER_VERSION + 7;
        rewrite_meta_payload(
            &dir,
            Some(serde_json::Value::String(
                serde_json::to_string(&bad_tok_payload).unwrap(),
            )),
        );
        assert!(matches!(
            SearchIndexWriter::open_or_create(&dir, &cfg, 10),
            Err(SearchError::IndexIncompatibleVersion {
                found_schema: CURRENT_SCHEMA_VERSION,
                expected_schema: CURRENT_SCHEMA_VERSION,
                found_tokenizer: 8,
                expected_tokenizer: CURRENT_TOKENIZER_VERSION,
                ..
            })
        ));
    }

    #[test]
    fn writer_lock_contention_blocks_second_writer_while_allowing_concurrent_reader() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_search_cfg();
        let dir = tmp.path().join("live_index");

        let mut writer = SearchIndexWriter::open_or_create(&dir, &cfg, 0).expect("open writer");

        // Competing writer fails fast with IndexLocked.
        let second = SearchIndexWriter::open_or_create(&dir, &cfg, 0);
        assert!(matches!(second, Err(SearchError::IndexLocked(_))));

        // Independent read-only reader opens concurrently without acquiring the writer lock.
        let offline_reader =
            SearchIndexReader::open_existing(&dir, &cfg, 100).expect("concurrent reader open");
        assert_eq!(search_doc_ids(&offline_reader, "debian"), Vec::<u64>::new());

        // Stage without commit -> reader reload still sees 0 docs.
        writer
            .add_torrent(
                tid(42),
                "Debian Netinst ISO",
                &[TorrentFile {
                    path: "debian/netinst.iso".to_owned(),
                    size: 400_000_000,
                }],
            )
            .expect("add torrent");
        offline_reader.reload().expect("reload before commit");
        assert_eq!(offline_reader.stats_snapshot().unwrap().docs, 0);

        // Commit watermark -> both paired and independent readers observe new docs & stats.
        writer.commit_with_watermark(42).expect("commit");
        assert_eq!(writer.committed_last_id(), 42);
        assert_eq!(search_doc_ids(&writer.reader(), "debian"), vec![42]);

        offline_reader.reload().expect("reload after commit");
        assert_eq!(search_doc_ids(&offline_reader, "netinst"), vec![42]);
        let snap = offline_reader.stats_snapshot().expect("stats_snapshot");
        assert_eq!(snap.last_indexed_id, 42);
        assert_eq!(snap.docs, 1);
        assert!(snap.segments >= 1);
        assert!(snap.disk_bytes > 0);

        writer.wait_merging_threads().expect("close writer");

        // Lock released -> new writer opens cleanly.
        let writer_after =
            SearchIndexWriter::open_or_create(&dir, &cfg, 42).expect("reopen after close");
        assert_eq!(writer_after.committed_last_id(), 42);
        writer_after.wait_merging_threads().expect("close");
    }

    #[test]
    fn rollback_discards_staged_documents_and_no_merge_policy_commits_cleanly() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_search_cfg();
        let dir = tmp.path().join("rollback_index");

        let mut writer = SearchIndexWriter::open_or_create(&dir, &cfg, 0).expect("open");
        writer
            .add_torrent(tid(1), "Keep Alpine Linux", &[])
            .unwrap();
        writer.commit_with_watermark(1).unwrap();

        writer
            .add_torrent(tid(2), "Ghost Rolled Back", &[])
            .unwrap();
        writer.rollback().expect("rollback");

        writer.set_no_merge_policy();
        writer.add_torrent(tid(3), "Keep Arch Linux", &[]).unwrap();
        writer.commit_with_watermark(3).unwrap();

        assert_eq!(search_doc_ids(&writer.reader(), "alpine"), vec![1]);
        assert_eq!(search_doc_ids(&writer.reader(), "arch"), vec![3]);
        assert_eq!(search_doc_ids(&writer.reader(), "ghost"), Vec::<u64>::new());
        assert_eq!(writer.reader().stats_snapshot().unwrap().docs, 2);
        drop(writer);

        let reopened = SearchIndexReader::open_existing(&dir, &cfg, 3).expect("reopen");
        assert_eq!(reopened.stats_snapshot().unwrap().last_indexed_id, 3);
        assert_eq!(search_doc_ids(&reopened, "ghost"), Vec::<u64>::new());
    }

    #[test]
    fn commit_with_watermark_rejects_regression_and_open_or_create_checks_file_before_lock() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg = test_search_cfg();

        // Regular file passed as search_index_dir fails fast BEFORE creating `<file>.lock`.
        let reg_file = tmp.path().join("not_a_dir");
        fs::write(&reg_file, b"regular file").expect("write reg file");
        let err = SearchIndexWriter::open_or_create(&reg_file, &cfg, 0).unwrap_err();
        assert!(matches!(err, SearchError::InvalidIndexPath { .. }));
        assert!(!tmp.path().join("not_a_dir.lock").exists());

        // Monotonic watermark enforcement.
        let dir = tmp.path().join("monotonic_index");
        let mut writer = SearchIndexWriter::open_or_create(&dir, &cfg, 10).expect("open");
        writer
            .add_torrent(tid(5), "Fedora Workstation", &[])
            .unwrap();
        writer.commit_with_watermark(5).expect("commit 5");
        assert_eq!(writer.committed_last_id(), 5);

        // Regressing watermark (`4 < 5`) fails fast without mutating committed state or meta.json.
        writer.add_torrent(tid(6), "Staged Doc", &[]).unwrap();
        let meta_before = fs::read_to_string(dir.join(META_JSON_FILE)).expect("read meta");
        let regressed = writer.commit_with_watermark(4).unwrap_err();
        assert!(matches!(
            regressed,
            SearchError::NonMonotonicWatermark {
                previous: 5,
                attempted: 4
            }
        ));
        assert_eq!(writer.committed_last_id(), 5);
        assert_eq!(writer.reader().stats_snapshot().unwrap().last_indexed_id, 5);
        assert_eq!(
            fs::read_to_string(dir.join(META_JSON_FILE)).expect("read meta after"),
            meta_before
        );

        // Idempotent equal watermark (`5 == 5`) is allowed.
        let same_payload = writer.commit_with_watermark(5).expect("idempotent commit");
        assert_eq!(same_payload.last_indexed_id, 5);
        assert_eq!(writer.committed_last_id(), 5);
        writer.wait_merging_threads().expect("close");
    }

    #[test]
    fn validate_search_rebuild_paths_rejects_unsafe_paths_and_symlinks() {
        let tmp = TempDir::new().expect("tempdir");
        let data_dir = tmp.path().join("data");
        let meta_sub = data_dir.join("sub");
        fs::create_dir_all(&meta_sub).expect("mkdir");
        let meta_db = data_dir.join("metadata.db");
        fs::write(&meta_db, b"sqlite").expect("write meta");
        let derived_dir = data_dir.join("derived");
        fs::create_dir_all(&derived_dir).expect("mkdir derived");

        // Valid sibling under data_dir passes cleanly.
        let good_search = data_dir.join("search_index");
        validate_search_rebuild_paths(&meta_db, &derived_dir, &good_search)
            .expect("sibling search_index allowed");

        // Empty, root /, metadata.db + sidecars, data_dir, derived_dir, derived.lock rejected.
        for bad in [
            PathBuf::new(),
            PathBuf::from("/"),
            meta_db.clone(),
            PathBuf::from(format!("{}-wal", meta_db.display())),
            PathBuf::from(format!("{}-shm", meta_db.display())),
            PathBuf::from(format!("{}-journal", meta_db.display())),
            data_dir.clone(),
            meta_db.join("nested"),
            derived_dir.clone(),
            derived_dir.join("nested"),
            data_dir.join("derived.lock"),
            data_dir.join("derived.lock").join("nested"),
        ] {
            let err = validate_search_rebuild_paths(&meta_db, &derived_dir, &bad).unwrap_err();
            assert!(
                matches!(err, SearchError::InvalidIndexPath { .. }),
                "expected InvalidIndexPath for {bad:?}, got {err:?}"
            );
        }

        // `<search_index_dir>.lock == metadata.db` or `derived_dir` rejected.
        let lock_as_meta = data_dir.join("foo.lock");
        fs::write(&lock_as_meta, b"db").unwrap();
        assert!(matches!(
            validate_search_rebuild_paths(&lock_as_meta, &derived_dir, &data_dir.join("foo")),
            Err(SearchError::InvalidIndexPath { .. })
        ));
        assert!(matches!(
            validate_search_rebuild_paths(
                &meta_db,
                &data_dir.join("bar.lock"),
                &data_dir.join("bar")
            ),
            Err(SearchError::InvalidIndexPath { .. })
        ));

        // Regular file at search_index_dir rejected.
        let reg_file = tmp.path().join("regular_file");
        fs::write(&reg_file, b"not a dir").expect("write");
        assert!(matches!(
            validate_search_rebuild_paths(&meta_db, &derived_dir, &reg_file),
            Err(SearchError::InvalidIndexPath { .. })
        ));

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;

            // Dangling symlink rejected.
            let dangling = tmp.path().join("dangling_link");
            symlink(tmp.path().join("does_not_exist"), &dangling).expect("symlink");
            assert!(matches!(
                validate_search_rebuild_paths(&meta_db, &derived_dir, &dangling),
                Err(SearchError::InvalidIndexPath { .. })
            ));

            // Symlink pointing at data_dir, metadata.db, meta sub, or derived_dir rejected.
            for (idx, target) in [
                data_dir.as_path(),
                meta_db.as_path(),
                meta_sub.as_path(),
                derived_dir.as_path(),
            ]
            .into_iter()
            .enumerate()
            {
                let link_path = tmp.path().join(format!("bad_symlink_{idx}"));
                symlink(target, &link_path).expect("symlink");
                let err =
                    validate_search_rebuild_paths(&meta_db, &derived_dir, &link_path).unwrap_err();
                assert!(
                    matches!(err, SearchError::InvalidIndexPath { .. }),
                    "expected InvalidIndexPath for symlink to {target:?}, got {err:?}"
                );
            }
        }
    }
}
