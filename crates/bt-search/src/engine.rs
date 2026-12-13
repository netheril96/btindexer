//! Object-safe async [`SearchEngine`] trait, request/hit DTOs, and narrow storage/stats seams.

use std::future::Future;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use bt_protocol::infohash::InfoHash;
use bt_protocol::metainfo::TorrentFile;
use bt_store::{
    RawScannedRow, SqliteMetadataReader, StoreError, SwarmStats, TorrentFlags, TorrentId,
    TorrentStore,
};
use tokio::sync::mpsc;

use crate::error::SearchError;
use crate::query::ParsedQuery;

/// Bounded stream channel capacity applying backpressure to background scan tasks.
pub const SEARCH_CHANNEL_CAPACITY: usize = 64;

/// Streaming receiver yielding matching torrents or terminal [`SearchError`] values.
pub type SearchStream = mpsc::Receiver<Result<SearchHit, SearchError>>;

/// Boxed future returned by [`SearchEngine::search`] for object safety (`Arc<dyn SearchEngine>`).
pub type SearchFuture<'a> =
    Pin<Box<dyn Future<Output = Result<SearchStream, SearchError>> + Send + 'a>>;

/// Parameters controlling a streaming search execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchRequest {
    /// Parsed and validated boolean substring query.
    pub query: ParsedQuery,
    /// When `true`, matches include decompressed `files` (`Some(Vec::new())` if none stored).
    pub include_files: bool,
    /// Optional hard cap on emitted matching hits.
    pub limit: Option<NonZeroUsize>,
}

/// Single matching torrent emitted on [`SearchStream`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchHit {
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
    /// Decompressed file entries (`None` when `include_files == false`, `Some(...)` when `true`).
    pub files: Option<Vec<TorrentFile>>,
    /// Live decayed swarm stats when available (`None` in offline CLI mode or if absent).
    pub stats: Option<SwarmStats>,
}

/// Object-safe asynchronous search engine contract.
pub trait SearchEngine: Send + Sync + 'static {
    /// Starts a search and returns a bounded stream of matching [`SearchHit`]s.
    fn search(&self, request: SearchRequest) -> SearchFuture<'_>;
}

/// Sequential chunk reader over permanent torrent metadata rows.
pub trait MetadataChunkSource: Send + 'static {
    /// Reads up to `limit` rows with `id > after_id` in strictly ascending [`TorrentId`] order.
    ///
    /// # Errors
    ///
    /// Returns a [`StoreError`] if the underlying storage read or row validation fails.
    fn scan_chunk(
        &self,
        after_id: Option<TorrentId>,
        limit: NonZeroUsize,
    ) -> Result<Vec<RawScannedRow>, StoreError>;
}

impl MetadataChunkSource for SqliteMetadataReader {
    fn scan_chunk(
        &self,
        after_id: Option<TorrentId>,
        limit: NonZeroUsize,
    ) -> Result<Vec<RawScannedRow>, StoreError> {
        Self::scan_chunk(self, after_id, limit)
    }
}

/// Factory opening a fresh [`MetadataChunkSource`] per search scan.
pub trait MetadataSourceFactory: Send + Sync + 'static {
    /// Concrete chunk source opened for a single scan.
    type Source: MetadataChunkSource;

    /// Opens a read-only metadata chunk source.
    ///
    /// # Errors
    ///
    /// Returns a [`StoreError`] if opening the metadata source fails.
    fn open_source(&self) -> Result<Self::Source, StoreError>;
}

/// Narrow seam for joining live or decayed [`SwarmStats`] onto matched rows.
pub trait StatsLookup: Send + Sync + 'static {
    /// Looks up live [`SwarmStats`] for `id` evaluated at `now_unix`.
    ///
    /// # Errors
    ///
    /// Returns a [`StoreError`] if reading or decoding live stats fails.
    fn get_live_stats(
        &self,
        id: TorrentId,
        now_unix: u64,
    ) -> Result<Option<SwarmStats>, StoreError>;
}

/// [`MetadataSourceFactory`] opening independent read-only SQLite WAL readers from disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqliteSourceFactory {
    metadata_db_path: PathBuf,
}

impl SqliteSourceFactory {
    /// Creates a factory targeting `metadata.db` at `metadata_db_path`.
    #[must_use]
    pub fn new(metadata_db_path: impl Into<PathBuf>) -> Self {
        Self {
            metadata_db_path: metadata_db_path.into(),
        }
    }

    /// Returns the configured `metadata.db` path.
    #[must_use]
    pub fn metadata_db_path(&self) -> &Path {
        &self.metadata_db_path
    }
}

impl MetadataSourceFactory for SqliteSourceFactory {
    type Source = SqliteMetadataReader;

    fn open_source(&self) -> Result<Self::Source, StoreError> {
        SqliteMetadataReader::open_readonly(&self.metadata_db_path)
    }
}

/// [`StatsLookup`] backed by a live [`TorrentStore`] (merging Fjall and dirty stats buffers).
#[derive(Debug, Clone)]
pub struct LiveStatsLookup {
    store: Arc<TorrentStore>,
}

impl LiveStatsLookup {
    /// Creates a live stats lookup adapter wrapping `store`.
    #[must_use]
    pub const fn new(store: Arc<TorrentStore>) -> Self {
        Self { store }
    }
}

impl StatsLookup for LiveStatsLookup {
    fn get_live_stats(
        &self,
        id: TorrentId,
        now_unix: u64,
    ) -> Result<Option<SwarmStats>, StoreError> {
        self.store.read_live_stats(id, now_unix)
    }
}

/// [`StatsLookup`] for offline CLI scans that unconditionally returns `Ok(None)`.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoStatsLookup;

impl StatsLookup for NoStatsLookup {
    fn get_live_stats(
        &self,
        _id: TorrentId,
        _now_unix: u64,
    ) -> Result<Option<SwarmStats>, StoreError> {
        Ok(None)
    }
}
