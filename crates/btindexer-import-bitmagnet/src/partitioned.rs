//! Hash-partitioned spill/merge engine for bounded-RAM sequential bulk imports.

use std::collections::{HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use bt_protocol::infohash::InfoHashV1;
use tempfile::TempDir;

use crate::error::ImportError;
use crate::transform::{
    BitmagnetFilesStatus, CollectedFiles, MultiFileAccumulator, RawBitmagnetSource,
    RawBitmagnetTorrent, SkipReason, SourceAccumulator, TransformOptions,
};

/// Default number of hash-prefix spill buckets for `--strategy copy-partitioned`.
pub const DEFAULT_COPY_BUCKETS: u16 = 32;

/// Maximum supported number of hash-prefix spill buckets (`2^8`).
pub const MAX_COPY_BUCKETS: u16 = 256;

const SPILL_MAGIC: &[u8; 8] = b"BTISPL01";
const SPILL_HEADER_LEN: usize = 9;
const SPILL_IO_BUFFER_BYTES: usize = 256 * 1024;
const MAX_SPILL_FIELD_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum SpillKind {
    Torrents = 1,
    Sources = 2,
    Files = 3,
}

impl SpillKind {
    const fn as_u8(self) -> u8 {
        self as u8
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Torrents => "torrents",
            Self::Sources => "sources",
            Self::Files => "files",
        }
    }
}

impl TryFrom<u8> for SpillKind {
    type Error = u8;

    fn try_from(raw: u8) -> Result<Self, Self::Error> {
        match raw {
            1 => Ok(Self::Torrents),
            2 => Ok(Self::Sources),
            3 => Ok(Self::Files),
            other => Err(other),
        }
    }
}

/// Validated power-of-two bucket count in `1..=256` partitioning `info_hash[0]` prefixes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopyBuckets(u16);

impl Default for CopyBuckets {
    fn default() -> Self {
        Self(DEFAULT_COPY_BUCKETS)
    }
}

impl CopyBuckets {
    /// Validates that `raw` is a power of two in `1..=256`.
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Usage`] if `raw == 0`, `raw > 256`, or `!raw.is_power_of_two()`.
    pub fn new(raw: u16) -> Result<Self, ImportError> {
        if (1..=MAX_COPY_BUCKETS).contains(&raw) && raw.is_power_of_two() {
            Ok(Self(raw))
        } else {
            Err(ImportError::Usage(format!(
                "--copy-buckets must be a power of two in 1..={MAX_COPY_BUCKETS} (got {raw})"
            )))
        }
    }

    /// Returns the numeric bucket count as `u16`.
    #[must_use]
    pub const fn get(self) -> u16 {
        self.0
    }

    /// Returns the numeric bucket count as `usize`.
    #[must_use]
    pub const fn as_usize(self) -> usize {
        self.0 as usize
    }

    /// Maps a 20-byte v1 `info_hash` to its strictly ordered bucket index `0..self.get()`.
    #[must_use]
    pub fn bucket_for_v1(self, hash: &[u8; 20]) -> usize {
        usize::from(hash[0]) >> (8 - self.0.trailing_zeros())
    }
}

/// Bitmagnet torrent row paired with pre-accumulated child files and source metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccumulatedBitmagnetBundle {
    /// Parent row from `torrents`.
    pub torrent: RawBitmagnetTorrent,
    /// Bounded file summary (or latched skip error) for `Multi` / `OverThreshold`.
    pub collected_files: Option<Result<CollectedFiles, SkipReason>>,
    /// Aggregated `torrents_torrent_sources` state.
    pub source_acc: SourceAccumulator,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpillPhase {
    Init,
    TorrentsOpen,
    TorrentsDone,
    SourcesOpen,
    SourcesDone,
    FilesOpen,
    FilesDone,
}

/// Single-pass-at-a-time writer spilling `torrents`, `sources`, and `files` into `K`
/// `info_hash`-prefix buckets inside a unique RAII `TempDir`.
#[derive(Debug)]
pub struct PartitionSpillWriter {
    active_writers: Vec<BufWriter<File>>,
    temp_dir: TempDir,
    buckets: CopyBuckets,
    skip_sources: bool,
    resume_after: Option<InfoHashV1>,
    phase: SpillPhase,
}

impl PartitionSpillWriter {
    /// Creates a new [`PartitionSpillWriter`] owning a fresh `btindexer-import-*` directory
    /// under `temp_parent_dir`.
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Io`] if directory creation fails.
    pub fn new(
        temp_parent_dir: &Path,
        buckets: CopyBuckets,
        skip_sources: bool,
        resume_after: Option<InfoHashV1>,
    ) -> Result<Self, ImportError> {
        fs::create_dir_all(temp_parent_dir)?;
        let temp_dir = tempfile::Builder::new()
            .prefix("btindexer-import-")
            .tempdir_in(temp_parent_dir)?;
        Ok(Self {
            temp_dir,
            buckets,
            skip_sources,
            resume_after,
            phase: SpillPhase::Init,
            active_writers: Vec::new(),
        })
    }

    /// Returns the path of the RAII temporary spill directory.
    #[must_use]
    pub fn temp_dir_path(&self) -> &Path {
        self.temp_dir.path()
    }

    /// Opens `K` buffered writers for Pass 1 (`torrents`).
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Usage`] if called out of order, or [`ImportError::Io`] on file errors.
    pub fn start_torrents_pass(&mut self) -> Result<(), ImportError> {
        if self.phase != SpillPhase::Init {
            return Err(ImportError::Usage(
                "start_torrents_pass called in invalid spill phase".to_owned(),
            ));
        }
        self.open_pass_writers(SpillKind::Torrents)?;
        self.phase = SpillPhase::TorrentsOpen;
        Ok(())
    }

    /// Routes and writes one `torrents` row into its prefix bucket (or bucket 0 if `len != 20`),
    /// skipping valid 20-byte hashes `<= resume_after`.
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Usage`] if torrents pass is not open, or [`ImportError::Io`] on
    /// write failure.
    pub fn write_torrent(&mut self, torrent: &RawBitmagnetTorrent) -> Result<(), ImportError> {
        if self.phase != SpillPhase::TorrentsOpen {
            return Err(ImportError::Usage(
                "write_torrent called outside torrents pass".to_owned(),
            ));
        }
        let bucket = match InfoHashV1::try_from(torrent.info_hash.as_slice()) {
            Ok(v1) => {
                if let Some(bound) = self.resume_after
                    && v1.as_bytes() <= bound.as_bytes()
                {
                    return Ok(());
                }
                self.buckets.bucket_for_v1(v1.as_bytes())
            }
            Err(_) => 0,
        };
        encode_torrent_spill(&mut self.active_writers[bucket], torrent)?;
        Ok(())
    }

    /// Explicitly flushes and closes all `K` Pass 1 (`torrents`) writers.
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Usage`] if torrents pass is not open, or [`ImportError::Io`] on
    /// flush/close error.
    pub fn finish_torrents_pass(&mut self) -> Result<(), ImportError> {
        if self.phase != SpillPhase::TorrentsOpen {
            return Err(ImportError::Usage(
                "finish_torrents_pass called outside torrents pass".to_owned(),
            ));
        }
        self.finish_active_writers()?;
        self.phase = SpillPhase::TorrentsDone;
        Ok(())
    }

    /// Opens `K` buffered writers for Pass 2 (`sources`), or acts as a no-op when
    /// `skip_sources == true` (never creating `sources_*.bin` files).
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Usage`] if called out of order, or [`ImportError::Io`] on file errors.
    pub fn start_sources_pass(&mut self) -> Result<(), ImportError> {
        if self.phase != SpillPhase::TorrentsDone {
            return Err(ImportError::Usage(
                "start_sources_pass called in invalid spill phase".to_owned(),
            ));
        }
        if !self.skip_sources {
            self.open_pass_writers(SpillKind::Sources)?;
        }
        self.phase = SpillPhase::SourcesOpen;
        Ok(())
    }

    /// Writes one `torrents_torrent_sources` row if `info_hash` is 20 bytes and `> resume_after`
    /// (and `!skip_sources`).
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Usage`] if sources pass is not open, or [`ImportError::Io`] on
    /// write failure.
    pub fn write_source(
        &mut self,
        info_hash: &[u8],
        src: &RawBitmagnetSource,
    ) -> Result<(), ImportError> {
        if self.phase != SpillPhase::SourcesOpen {
            return Err(ImportError::Usage(
                "write_source called outside sources pass".to_owned(),
            ));
        }
        if self.skip_sources {
            return Ok(());
        }
        let Ok(v1) = InfoHashV1::try_from(info_hash) else {
            return Ok(());
        };
        if let Some(bound) = self.resume_after
            && v1.as_bytes() <= bound.as_bytes()
        {
            return Ok(());
        }
        let bucket = self.buckets.bucket_for_v1(v1.as_bytes());
        encode_source_spill(&mut self.active_writers[bucket], v1.as_bytes(), src)?;
        Ok(())
    }

    /// Explicitly flushes and closes all `K` Pass 2 (`sources`) writers (no-op when `skip_sources`).
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Usage`] if sources pass is not open, or [`ImportError::Io`] on
    /// flush/close error.
    pub fn finish_sources_pass(&mut self) -> Result<(), ImportError> {
        if self.phase != SpillPhase::SourcesOpen {
            return Err(ImportError::Usage(
                "finish_sources_pass called outside sources pass".to_owned(),
            ));
        }
        if !self.skip_sources {
            self.finish_active_writers()?;
        }
        self.phase = SpillPhase::SourcesDone;
        Ok(())
    }

    /// Opens `K` buffered writers for Pass 3 (`files`).
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Usage`] if called out of order, or [`ImportError::Io`] on file errors.
    pub fn start_files_pass(&mut self) -> Result<(), ImportError> {
        let valid_prev = self.phase == SpillPhase::SourcesDone
            || (self.skip_sources && self.phase == SpillPhase::TorrentsDone);
        if !valid_prev {
            return Err(ImportError::Usage(
                "start_files_pass called in invalid spill phase".to_owned(),
            ));
        }
        self.open_pass_writers(SpillKind::Files)?;
        self.phase = SpillPhase::FilesOpen;
        Ok(())
    }

    /// Writes one `torrent_files` row if `info_hash` is 20 bytes and `> resume_after` (including
    /// BEP 47 padding rows so `OverThreshold` math matches `transform_row`).
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Usage`] if files pass is not open, or [`ImportError::Io`] on write
    /// failure.
    pub fn write_file(
        &mut self,
        info_hash: &[u8],
        path: &str,
        size: i64,
    ) -> Result<(), ImportError> {
        if self.phase != SpillPhase::FilesOpen {
            return Err(ImportError::Usage(
                "write_file called outside files pass".to_owned(),
            ));
        }
        let Ok(v1) = InfoHashV1::try_from(info_hash) else {
            return Ok(());
        };
        if let Some(bound) = self.resume_after
            && v1.as_bytes() <= bound.as_bytes()
        {
            return Ok(());
        }
        let bucket = self.buckets.bucket_for_v1(v1.as_bytes());
        encode_file_spill(&mut self.active_writers[bucket], v1.as_bytes(), path, size)?;
        Ok(())
    }

    /// Explicitly flushes and closes all `K` Pass 3 (`files`) writers.
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Usage`] if files pass is not open, or [`ImportError::Io`] on
    /// flush/close error.
    pub fn finish_files_pass(&mut self) -> Result<(), ImportError> {
        if self.phase != SpillPhase::FilesOpen {
            return Err(ImportError::Usage(
                "finish_files_pass called outside files pass".to_owned(),
            ));
        }
        self.finish_active_writers()?;
        self.phase = SpillPhase::FilesDone;
        Ok(())
    }

    /// Consumes the finished writer and hands ownership of the RAII spill directory to a
    /// [`PartitionSpill`] ready for [`PartitionBucketMerger`].
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Usage`] if `finish_files_pass` has not completed.
    pub fn into_spill(self) -> Result<PartitionSpill, ImportError> {
        if self.phase != SpillPhase::FilesDone {
            return Err(ImportError::Usage(
                "into_spill called before finish_files_pass completed".to_owned(),
            ));
        }
        Ok(PartitionSpill {
            temp_dir: self.temp_dir,
            buckets: self.buckets,
            skip_sources: self.skip_sources,
        })
    }

    fn open_pass_writers(&mut self, kind: SpillKind) -> Result<(), ImportError> {
        let k = self.buckets.as_usize();
        let mut writers = Vec::with_capacity(k);
        let mut header = [0u8; SPILL_HEADER_LEN];
        header[..8].copy_from_slice(SPILL_MAGIC);
        header[8] = kind.as_u8();

        for b in 0..k {
            let path = spill_file_path(self.temp_dir.path(), kind, b);
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)?;
            let mut writer = BufWriter::with_capacity(SPILL_IO_BUFFER_BYTES, file);
            writer.write_all(&header)?;
            writers.push(writer);
        }
        self.active_writers = writers;
        Ok(())
    }

    fn finish_active_writers(&mut self) -> Result<(), ImportError> {
        let writers = std::mem::take(&mut self.active_writers);
        for mut writer in writers {
            writer.flush()?;
            let _file = writer
                .into_inner()
                .map_err(|err| ImportError::Io(err.into_error()))?;
        }
        Ok(())
    }
}

/// Completed set of hash-partitioned spill files owned by an RAII `TempDir`.
#[derive(Debug)]
pub struct PartitionSpill {
    temp_dir: TempDir,
    buckets: CopyBuckets,
    skip_sources: bool,
}

impl PartitionSpill {
    /// Returns the filesystem path of the temporary spill directory.
    #[must_use]
    pub fn temp_dir_path(&self) -> &Path {
        self.temp_dir.path()
    }
}

#[derive(Debug)]
struct BucketEntry {
    torrent: RawBitmagnetTorrent,
    source_acc: SourceAccumulator,
    file_acc: Option<MultiFileAccumulator>,
}

/// Batch of merged bitmagnet bundles paired with its committed cursor boundary (`None` when
/// the chunk contains only invalid-length info-hash rows).
pub type MergedBucketChunk = (Vec<AccumulatedBitmagnetBundle>, Option<InfoHashV1>);

/// Streaming bucket-by-bucket merger that joins `torrents`, `sources`, and `files` in
/// strictly ascending `info_hash` order with bounded RAM and progressive spill deletion.
#[derive(Debug)]
pub struct PartitionBucketMerger {
    spill: PartitionSpill,
    emit_batch_size: NonZeroUsize,
    transform_opts: TransformOptions,
    next_bucket: usize,
    pending_invalid: VecDeque<RawBitmagnetTorrent>,
    pending_entries: VecDeque<BucketEntry>,
}

impl PartitionBucketMerger {
    /// Creates a new [`PartitionBucketMerger`] over `spill`.
    #[must_use]
    pub const fn new(
        spill: PartitionSpill,
        emit_batch_size: NonZeroUsize,
        transform_opts: TransformOptions,
    ) -> Self {
        Self {
            spill,
            emit_batch_size,
            transform_opts,
            next_bucket: 0,
            pending_invalid: VecDeque::new(),
            pending_entries: VecDeque::new(),
        }
    }

    /// Returns the path of the underlying RAII spill directory.
    #[must_use]
    pub fn spill_dir(&self) -> &Path {
        self.spill.temp_dir.path()
    }

    /// Yields the next batch of up to `emit_batch_size` [`AccumulatedBitmagnetBundle`]s together
    /// with the batch's committed cursor boundary (`Some(last_valid_20b_hash)`, or `None` if the
    /// chunk contains only invalid-length hashes).
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::SpillCorrupt`] if any spill file fails header or framing
    /// validation, or [`ImportError::Io`] on filesystem read/delete failure.
    pub fn next_chunk(&mut self) -> Result<Option<MergedBucketChunk>, ImportError> {
        while self.pending_invalid.is_empty() && self.pending_entries.is_empty() {
            if self.next_bucket >= self.spill.buckets.as_usize() {
                return Ok(None);
            }
            let b = self.next_bucket;
            self.next_bucket += 1;
            self.load_bucket(b)?;
        }

        let target = self
            .emit_batch_size
            .get()
            .min(self.pending_invalid.len() + self.pending_entries.len());
        let mut chunk = Vec::with_capacity(target);
        let mut last_valid_hash: Option<InfoHashV1> = None;

        while chunk.len() < self.emit_batch_size.get() {
            if let Some(torrent) = self.pending_invalid.pop_front() {
                let source_acc = SourceAccumulator::new(torrent.created_at_unix);
                chunk.push(AccumulatedBitmagnetBundle {
                    torrent,
                    collected_files: None,
                    source_acc,
                });
            } else if let Some(entry) = self.pending_entries.pop_front() {
                if let Ok(v1) = InfoHashV1::try_from(entry.torrent.info_hash.as_slice()) {
                    last_valid_hash = Some(v1);
                }
                let collected_files = entry.file_acc.map(MultiFileAccumulator::finish);
                chunk.push(AccumulatedBitmagnetBundle {
                    torrent: entry.torrent,
                    collected_files,
                    source_acc: entry.source_acc,
                });
            } else {
                break;
            }
        }

        Ok(Some((chunk, last_valid_hash)))
    }

    fn load_bucket(&mut self, b: usize) -> Result<(), ImportError> {
        let dir = self.spill.temp_dir.path();
        let torrents_path = spill_file_path(dir, SpillKind::Torrents, b);
        let mut entries: Vec<BucketEntry> = Vec::new();
        let mut index: HashMap<[u8; 20], usize> = HashMap::new();
        let mut invalid_hash_rows: Vec<RawBitmagnetTorrent> = Vec::new();

        {
            let mut reader = open_spill_reader(&torrents_path, SpillKind::Torrents)?;
            while let Some(torrent) = read_torrent_spill(&mut reader)? {
                if let Ok(v1) = InfoHashV1::try_from(torrent.info_hash.as_slice()) {
                    let idx = entries.len();
                    index.insert(v1.into_bytes(), idx);
                    let file_acc = if matches!(
                        torrent.files_status,
                        BitmagnetFilesStatus::Multi | BitmagnetFilesStatus::OverThreshold
                    ) {
                        Some(MultiFileAccumulator::new(&self.transform_opts))
                    } else {
                        None
                    };
                    let source_acc = SourceAccumulator::new(torrent.created_at_unix);
                    entries.push(BucketEntry {
                        torrent,
                        source_acc,
                        file_acc,
                    });
                } else {
                    invalid_hash_rows.push(torrent);
                }
            }
        }

        if entries.is_empty() && invalid_hash_rows.is_empty() {
            self.delete_bucket_files(b)?;
            return Ok(());
        }

        if !entries.is_empty() {
            if !self.spill.skip_sources {
                let sources_path = spill_file_path(dir, SpillKind::Sources, b);
                let mut reader = open_spill_reader(&sources_path, SpillKind::Sources)?;
                while let Some((hash, src)) = read_source_spill(&mut reader)? {
                    if let Some(&idx) = index.get(&hash) {
                        entries[idx].source_acc.push(&src);
                    }
                }
            }

            let files_path = spill_file_path(dir, SpillKind::Files, b);
            let mut reader = open_spill_reader(&files_path, SpillKind::Files)?;
            let mut path_buf = Vec::new();
            while let Some(file_row) = read_file_spill(&mut reader, &mut path_buf)? {
                if let Some(&idx) = index.get(&file_row.info_hash)
                    && let Some(ref mut file_acc) = entries[idx].file_acc
                {
                    file_acc.push(file_row.path, file_row.size);
                }
            }
        }

        drop(index);
        self.delete_bucket_files(b)?;

        entries.sort_unstable_by(|a, b| a.torrent.info_hash.cmp(&b.torrent.info_hash));
        self.pending_invalid = invalid_hash_rows.into();
        self.pending_entries = entries.into();
        Ok(())
    }

    fn delete_bucket_files(&self, b: usize) -> Result<(), ImportError> {
        let dir = self.spill.temp_dir.path();
        fs::remove_file(spill_file_path(dir, SpillKind::Torrents, b))?;
        if !self.spill.skip_sources {
            fs::remove_file(spill_file_path(dir, SpillKind::Sources, b))?;
        }
        fs::remove_file(spill_file_path(dir, SpillKind::Files, b))?;
        Ok(())
    }
}

fn spill_file_path(dir: &Path, kind: SpillKind, bucket: usize) -> PathBuf {
    dir.join(format!("{}_{bucket:03}.bin", kind.as_str()))
}

fn encode_len_prefixed_bytes<W: Write>(writer: &mut W, bytes: &[u8]) -> io::Result<()> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "spill field exceeds u32::MAX"))?;
    writer.write_all(&len.to_be_bytes())?;
    writer.write_all(bytes)?;
    Ok(())
}

fn encode_torrent_spill<W: Write>(writer: &mut W, torrent: &RawBitmagnetTorrent) -> io::Result<()> {
    encode_len_prefixed_bytes(writer, &torrent.info_hash)?;
    encode_len_prefixed_bytes(writer, torrent.name.as_bytes())?;
    writer.write_all(&torrent.size.to_be_bytes())?;
    writer.write_all(&[u8::from(torrent.private)])?;
    let status_tag = match torrent.files_status {
        BitmagnetFilesStatus::NoInfo => 0_u8,
        BitmagnetFilesStatus::Single => 1_u8,
        BitmagnetFilesStatus::Multi => 2_u8,
        BitmagnetFilesStatus::OverThreshold => 3_u8,
    };
    writer.write_all(&[status_tag])?;
    match torrent.files_count {
        None => writer.write_all(&[0_u8])?,
        Some(count) => {
            writer.write_all(&[1_u8])?;
            writer.write_all(&count.to_be_bytes())?;
        }
    }
    writer.write_all(&torrent.created_at_unix.to_be_bytes())?;
    Ok(())
}

fn encode_source_spill<W: Write>(
    writer: &mut W,
    hash: &[u8; 20],
    src: &RawBitmagnetSource,
) -> io::Result<()> {
    writer.write_all(hash)?;
    let mask = u8::from(src.seeders.is_some())
        | (u8::from(src.leechers.is_some()) << 1)
        | (u8::from(src.published_at_unix.is_some()) << 2);
    writer.write_all(&[mask])?;
    if let Some(s) = src.seeders {
        writer.write_all(&s.to_be_bytes())?;
    }
    if let Some(l) = src.leechers {
        writer.write_all(&l.to_be_bytes())?;
    }
    if let Some(p) = src.published_at_unix {
        writer.write_all(&p.to_be_bytes())?;
    }
    writer.write_all(&src.created_at_unix.to_be_bytes())?;
    Ok(())
}

fn encode_file_spill<W: Write>(
    writer: &mut W,
    hash: &[u8; 20],
    path: &str,
    size: i64,
) -> io::Result<()> {
    writer.write_all(hash)?;
    encode_len_prefixed_bytes(writer, path.as_bytes())?;
    writer.write_all(&size.to_be_bytes())?;
    Ok(())
}

fn open_spill_reader(
    path: &Path,
    expected_kind: SpillKind,
) -> Result<BufReader<File>, ImportError> {
    let file = File::open(path)?;
    let mut reader = BufReader::with_capacity(SPILL_IO_BUFFER_BYTES, file);
    let mut header = [0u8; SPILL_HEADER_LEN];
    read_exact_spill(&mut reader, &mut header, "spill header")?;
    if &header[..8] != SPILL_MAGIC || SpillKind::try_from(header[8]) != Ok(expected_kind) {
        return Err(ImportError::SpillCorrupt(format!(
            "invalid spill header in '{}': {header:02x?}",
            path.display()
        )));
    }
    Ok(reader)
}

fn read_record_start<R: Read, const N: usize>(
    reader: &mut R,
    label: &str,
) -> Result<Option<[u8; N]>, ImportError> {
    let mut buf = [0u8; N];
    loop {
        match reader.read(&mut buf[..1]) {
            Ok(0) => return Ok(None),
            Ok(_) => break,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(ImportError::Io(err)),
        }
    }
    if N > 1 {
        read_exact_spill(reader, &mut buf[1..], label)?;
    }
    Ok(Some(buf))
}

fn read_exact_spill<R: Read>(
    reader: &mut R,
    buf: &mut [u8],
    label: &str,
) -> Result<(), ImportError> {
    match reader.read_exact(buf) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => Err(ImportError::SpillCorrupt(
            format!("unexpected EOF while reading {label}"),
        )),
        Err(err) => Err(ImportError::Io(err)),
    }
}

fn read_bounded_bytes_into<R: Read>(
    reader: &mut R,
    len_bytes: [u8; 4],
    out: &mut Vec<u8>,
    label: &str,
) -> Result<(), ImportError> {
    let len = usize::try_from(u32::from_be_bytes(len_bytes))
        .map_err(|_| ImportError::SpillCorrupt(format!("spill {label} length overflow")))?;
    if len > MAX_SPILL_FIELD_BYTES {
        return Err(ImportError::SpillCorrupt(format!(
            "oversized spill {label} length: {len}"
        )));
    }
    out.resize(len, 0);
    read_exact_spill(reader, out, label)
}

fn read_torrent_spill<R: Read>(reader: &mut R) -> Result<Option<RawBitmagnetTorrent>, ImportError> {
    let Some(hash_len_bytes) = read_record_start::<_, 4>(reader, "torrent info_hash_len")? else {
        return Ok(None);
    };
    let mut info_hash = Vec::new();
    read_bounded_bytes_into(reader, hash_len_bytes, &mut info_hash, "torrent info_hash")?;

    let mut name_len_bytes = [0u8; 4];
    read_exact_spill(reader, &mut name_len_bytes, "torrent name_len")?;
    let mut name_bytes = Vec::new();
    read_bounded_bytes_into(reader, name_len_bytes, &mut name_bytes, "torrent name")?;
    let name = String::from_utf8(name_bytes).map_err(|err| {
        ImportError::SpillCorrupt(format!("invalid UTF-8 in torrent spill name: {err}"))
    })?;

    let mut fixed = [0u8; 8 + 1 + 1 + 1];
    read_exact_spill(reader, &mut fixed, "torrent fixed fields")?;
    let size = i64::from_be_bytes(fixed[0..8].try_into().expect("8 bytes"));
    let private = match fixed[8] {
        0 => false,
        1 => true,
        other => {
            return Err(ImportError::SpillCorrupt(format!(
                "invalid torrent spill private flag: {other}"
            )));
        }
    };
    let files_status = match fixed[9] {
        0 => BitmagnetFilesStatus::NoInfo,
        1 => BitmagnetFilesStatus::Single,
        2 => BitmagnetFilesStatus::Multi,
        3 => BitmagnetFilesStatus::OverThreshold,
        other => {
            return Err(ImportError::SpillCorrupt(format!(
                "invalid torrent spill files_status tag: {other}"
            )));
        }
    };
    let files_count = match fixed[10] {
        0 => None,
        1 => {
            let mut raw_count = [0u8; 4];
            read_exact_spill(reader, &mut raw_count, "torrent files_count")?;
            Some(i32::from_be_bytes(raw_count))
        }
        other => {
            return Err(ImportError::SpillCorrupt(format!(
                "invalid torrent spill files_count tag: {other}"
            )));
        }
    };
    let mut ts_bytes = [0u8; 8];
    read_exact_spill(reader, &mut ts_bytes, "torrent created_at_unix")?;
    let created_at_unix = i64::from_be_bytes(ts_bytes);

    Ok(Some(RawBitmagnetTorrent {
        info_hash,
        name,
        size,
        private,
        files_status,
        files_count,
        created_at_unix,
    }))
}

fn read_source_spill<R: Read>(
    reader: &mut R,
) -> Result<Option<([u8; 20], RawBitmagnetSource)>, ImportError> {
    let Some(hash) = read_record_start::<_, 20>(reader, "source info_hash")? else {
        return Ok(None);
    };
    let mut mask_buf = [0u8; 1];
    read_exact_spill(reader, &mut mask_buf, "source mask")?;
    let mask = mask_buf[0];
    if mask & !0x07 != 0 {
        return Err(ImportError::SpillCorrupt(format!(
            "invalid source spill mask: 0x{mask:02x}"
        )));
    }
    let seeders = if mask & 0x01 != 0 {
        let mut buf = [0u8; 4];
        read_exact_spill(reader, &mut buf, "source seeders")?;
        Some(i32::from_be_bytes(buf))
    } else {
        None
    };
    let leechers = if mask & 0x02 != 0 {
        let mut buf = [0u8; 4];
        read_exact_spill(reader, &mut buf, "source leechers")?;
        Some(i32::from_be_bytes(buf))
    } else {
        None
    };
    let published_at_unix = if mask & 0x04 != 0 {
        let mut buf = [0u8; 8];
        read_exact_spill(reader, &mut buf, "source published_at_unix")?;
        Some(i64::from_be_bytes(buf))
    } else {
        None
    };
    let mut ts_buf = [0u8; 8];
    read_exact_spill(reader, &mut ts_buf, "source created_at_unix")?;
    let created_at_unix = i64::from_be_bytes(ts_buf);

    Ok(Some((
        hash,
        RawBitmagnetSource {
            seeders,
            leechers,
            published_at_unix,
            created_at_unix,
        },
    )))
}

struct SpillFileRow<'a> {
    info_hash: [u8; 20],
    path: &'a str,
    size: i64,
}

fn read_file_spill<'a, R: Read>(
    reader: &mut R,
    path_buf: &'a mut Vec<u8>,
) -> Result<Option<SpillFileRow<'a>>, ImportError> {
    let Some(info_hash) = read_record_start::<_, 20>(reader, "file info_hash")? else {
        return Ok(None);
    };
    let mut path_len_bytes = [0u8; 4];
    read_exact_spill(reader, &mut path_len_bytes, "file path_len")?;
    read_bounded_bytes_into(reader, path_len_bytes, path_buf, "file path")?;
    let path = std::str::from_utf8(path_buf).map_err(|err| {
        ImportError::SpillCorrupt(format!("invalid UTF-8 in file spill path: {err}"))
    })?;
    let mut size_bytes = [0u8; 8];
    read_exact_spill(reader, &mut size_bytes, "file size")?;
    let size = i64::from_be_bytes(size_bytes);
    Ok(Some(SpillFileRow {
        info_hash,
        path,
        size,
    }))
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;
    use crate::transform::{
        MIN_VALID_PUBLISHED_AT, RawBitmagnetBundle, RawBitmagnetFile, transform_accumulated,
        transform_row,
    };

    fn hash_with_prefix(first_byte: u8, tag: u8) -> Vec<u8> {
        let mut h = vec![0u8; 20];
        h[0] = first_byte;
        h[19] = tag;
        h
    }

    #[test]
    fn copy_buckets_validation_and_prefix_routing() {
        assert_eq!(CopyBuckets::default().get(), 32);

        let b1 = CopyBuckets::new(1).expect("K=1 valid");
        assert_eq!(b1.bucket_for_v1(&[0x00; 20]), 0);
        assert_eq!(b1.bucket_for_v1(&[0xff; 20]), 0);

        let b256 = CopyBuckets::new(256).expect("K=256 valid");
        for byte in 0_u8..=255 {
            let mut h = [0u8; 20];
            h[0] = byte;
            assert_eq!(b256.bucket_for_v1(&h), usize::from(byte));
        }

        let b32 = CopyBuckets::new(32).expect("K=32 valid");
        assert_eq!(b32.bucket_for_v1(&[0x00; 20]), 0);
        assert_eq!(b32.bucket_for_v1(&[0x08; 20]), 1);
        assert_eq!(b32.bucket_for_v1(&[0xff; 20]), 31);

        for bad in [0_u16, 3, 5, 17, 255, 512] {
            let err = CopyBuckets::new(bad).expect_err("non-power-of-two or out of range");
            assert_eq!(err.exit_code_u8(), 2);
        }
    }

    fn make_bundle(
        info_hash: Vec<u8>,
        name: &str,
        size: i64,
        files_status: BitmagnetFilesStatus,
        files_count: Option<i32>,
        files: Vec<RawBitmagnetFile>,
        sources: Vec<RawBitmagnetSource>,
    ) -> RawBitmagnetBundle {
        RawBitmagnetBundle {
            torrent: RawBitmagnetTorrent {
                info_hash,
                name: name.to_owned(),
                size,
                private: false,
                files_status,
                files_count,
                created_at_unix: 1_700_000_500,
            },
            files,
            sources,
        }
    }

    fn sample_differential_bundles(resume_bound: InfoHashV1) -> Vec<RawBitmagnetBundle> {
        vec![
            make_bundle(
                hash_with_prefix(0x10, 1),
                "BelowBound",
                500,
                BitmagnetFilesStatus::Single,
                None,
                vec![],
                vec![],
            ),
            make_bundle(
                resume_bound.as_bytes().to_vec(),
                "ExactBound",
                500,
                BitmagnetFilesStatus::Single,
                None,
                vec![],
                vec![],
            ),
            make_bundle(
                vec![0xff; 19],
                "BadLen",
                500,
                BitmagnetFilesStatus::Single,
                None,
                vec![],
                vec![],
            ),
            make_bundle(
                hash_with_prefix(0xf0, 2),
                "SingleWithStray",
                2_000,
                BitmagnetFilesStatus::Single,
                None,
                vec![RawBitmagnetFile {
                    path: "stray.bin".to_owned(),
                    size: 123,
                }],
                vec![RawBitmagnetSource {
                    seeders: Some(12),
                    leechers: Some(8),
                    published_at_unix: Some(MIN_VALID_PUBLISHED_AT + 100),
                    created_at_unix: 1_700_000_400,
                }],
            ),
            make_bundle(
                hash_with_prefix(0x45, 9),
                "OverThresh",
                0,
                BitmagnetFilesStatus::OverThreshold,
                Some(10),
                vec![
                    RawBitmagnetFile {
                        path: ".pad/00001".to_owned(),
                        size: 50,
                    },
                    RawBitmagnetFile {
                        path: "main.iso".to_owned(),
                        size: 4_000,
                    },
                ],
                vec![],
            ),
            make_bundle(
                hash_with_prefix(0x42, 3),
                "MultiEarlier",
                900,
                BitmagnetFilesStatus::Multi,
                Some(2),
                vec![
                    RawBitmagnetFile {
                        path: "a.bin".to_owned(),
                        size: 400,
                    },
                    RawBitmagnetFile {
                        path: "b.bin".to_owned(),
                        size: 500,
                    },
                ],
                vec![],
            ),
        ]
    }

    fn run_differential_spill_case(skip_sources: bool) {
        let tmp = TempDir::new().expect("tempdir");
        let temp_parent = tmp.path().join("spill with spaces");
        let buckets = CopyBuckets::new(8).expect("K=8");
        let resume_bound = InfoHashV1::new([0x30; 20]);
        let bundles = sample_differential_bundles(resume_bound);

        let mut writer =
            PartitionSpillWriter::new(&temp_parent, buckets, skip_sources, Some(resume_bound))
                .expect("writer");
        writer.start_torrents_pass().unwrap();
        for b in &bundles {
            writer.write_torrent(&b.torrent).unwrap();
        }
        writer.finish_torrents_pass().unwrap();

        writer.start_sources_pass().unwrap();
        for b in &bundles {
            for s in &b.sources {
                writer.write_source(&b.torrent.info_hash, s).unwrap();
            }
        }
        writer
            .write_source(
                &hash_with_prefix(0x88, 77),
                &RawBitmagnetSource {
                    seeders: Some(1),
                    leechers: Some(1),
                    published_at_unix: None,
                    created_at_unix: 1_700_000_000,
                },
            )
            .unwrap();
        writer.finish_sources_pass().unwrap();

        if skip_sources {
            for b_idx in 0..buckets.as_usize() {
                assert!(
                    !spill_file_path(writer.temp_dir_path(), SpillKind::Sources, b_idx).exists()
                );
            }
        }

        writer.start_files_pass().unwrap();
        for b in &bundles {
            for f in &b.files {
                writer
                    .write_file(&b.torrent.info_hash, &f.path, f.size)
                    .unwrap();
            }
        }
        writer
            .write_file(&hash_with_prefix(0x88, 77), "orphan.bin", 99)
            .unwrap();
        writer.finish_files_pass().unwrap();

        let spill = writer.into_spill().unwrap();
        let spill_dir = spill.temp_dir_path().to_path_buf();
        let opts = TransformOptions::default();
        let mut merger = PartitionBucketMerger::new(spill, NonZeroUsize::new(2).unwrap(), opts);

        let mut actual_outcomes = Vec::new();
        let mut emitted_valid_hashes = Vec::new();
        let mut saw_none_boundary = false;

        while let Some((chunk, boundary)) = merger.next_chunk().unwrap() {
            if boundary.is_none() {
                saw_none_boundary = true;
            }
            for item in chunk {
                if let Ok(v1) = InfoHashV1::try_from(item.torrent.info_hash.as_slice()) {
                    emitted_valid_hashes.push(v1);
                }
                actual_outcomes.push(transform_accumulated(
                    &item.torrent,
                    item.collected_files,
                    item.source_acc,
                    &opts,
                ));
            }
        }
        assert!(
            saw_none_boundary,
            "isolated invalid hash chunk should yield None boundary"
        );
        assert_eq!(fs::read_dir(&spill_dir).unwrap().count(), 0);
        drop(merger);
        assert!(!spill_dir.exists(), "RAII TempDir must be removed on drop");

        let mut expected_valid: Vec<&RawBitmagnetBundle> = bundles
            .iter()
            .filter(|b| {
                InfoHashV1::try_from(b.torrent.info_hash.as_slice())
                    .is_ok_and(|v1| v1.as_bytes() > resume_bound.as_bytes())
            })
            .collect();
        expected_valid.sort_by(|a, b| a.torrent.info_hash.cmp(&b.torrent.info_hash));

        let mut expected_outcomes = Vec::new();
        expected_outcomes.push(transform_row(&bundles[2].torrent, &[], &[], &opts));
        for b in &expected_valid {
            let srcs = if skip_sources {
                &[][..]
            } else {
                &b.sources[..]
            };
            expected_outcomes.push(transform_row(&b.torrent, &b.files, srcs, &opts));
        }

        assert_eq!(actual_outcomes, expected_outcomes);
        assert!(emitted_valid_hashes.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn differential_spill_merge_matches_keyset_and_transform_row() {
        run_differential_spill_case(false);
        run_differential_spill_case(true);
    }

    #[test]
    fn bucket_0_only_invalid_hashes_and_empty_dataset_and_progressive_delete_and_raii_drop() {
        let tmp = TempDir::new().expect("tempdir");
        let buckets = CopyBuckets::new(4).expect("K=4");

        // 1. Empty dataset -> next_chunk returns Ok(None).
        let mut w_empty = PartitionSpillWriter::new(tmp.path(), buckets, false, None).unwrap();
        w_empty.start_torrents_pass().unwrap();
        w_empty.finish_torrents_pass().unwrap();
        w_empty.start_sources_pass().unwrap();
        w_empty.finish_sources_pass().unwrap();
        w_empty.start_files_pass().unwrap();
        w_empty.finish_files_pass().unwrap();
        let spill_empty = w_empty.into_spill().unwrap();
        let empty_dir = spill_empty.temp_dir_path().to_path_buf();
        let mut merger_empty = PartitionBucketMerger::new(
            spill_empty,
            NonZeroUsize::new(10).unwrap(),
            TransformOptions::default(),
        );
        assert!(merger_empty.next_chunk().unwrap().is_none());
        drop(merger_empty);
        assert!(!empty_dir.exists());

        // 2. Bucket 0 ONLY invalid-length hashes + Bucket 2 valid hash -> check progressive deletion!
        let mut w = PartitionSpillWriter::new(tmp.path(), buckets, false, None).unwrap();
        w.start_torrents_pass().unwrap();
        w.write_torrent(&RawBitmagnetTorrent {
            info_hash: vec![0xaa; 19],
            name: "InvalidLen".to_owned(),
            size: 100,
            private: false,
            files_status: BitmagnetFilesStatus::Single,
            files_count: None,
            created_at_unix: 1_700_000_000,
        })
        .unwrap();
        w.write_torrent(&RawBitmagnetTorrent {
            info_hash: hash_with_prefix(0x80, 1), // bucket 2 for K=4 (0x80 >> 6 = 2)
            name: "Bucket2".to_owned(),
            size: 100,
            private: false,
            files_status: BitmagnetFilesStatus::Single,
            files_count: None,
            created_at_unix: 1_700_000_000,
        })
        .unwrap();
        w.finish_torrents_pass().unwrap();
        w.start_sources_pass().unwrap();
        w.finish_sources_pass().unwrap();
        w.start_files_pass().unwrap();
        w.finish_files_pass().unwrap();

        let spill = w.into_spill().unwrap();
        let dir = spill.temp_dir_path().to_path_buf();
        let mut merger = PartitionBucketMerger::new(
            spill,
            NonZeroUsize::new(10).unwrap(),
            TransformOptions::default(),
        );

        let (chunk0, boundary0) = merger.next_chunk().unwrap().expect("bucket 0 chunk");
        assert_eq!(chunk0.len(), 1);
        assert_eq!(boundary0, None);
        // Bucket 0 deleted, bucket 2 still present!
        assert!(!spill_file_path(&dir, SpillKind::Torrents, 0).exists());
        assert!(spill_file_path(&dir, SpillKind::Torrents, 2).exists());

        // Drop merger early before reading bucket 2 -> RAII cleans up TempDir completely!
        drop(merger);
        assert!(!dir.exists());
    }

    #[test]
    fn corrupt_spill_files_are_rejected_with_spill_corrupt() {
        let tmp = TempDir::new().expect("tempdir");
        let buckets = CopyBuckets::new(2).expect("K=2");

        let make_valid_spill = || {
            let mut w = PartitionSpillWriter::new(tmp.path(), buckets, false, None).unwrap();
            w.start_torrents_pass().unwrap();
            w.write_torrent(&RawBitmagnetTorrent {
                info_hash: hash_with_prefix(0x01, 1),
                name: "Valid".to_owned(),
                size: 100,
                private: false,
                files_status: BitmagnetFilesStatus::Multi,
                files_count: Some(1),
                created_at_unix: 1_700_000_000,
            })
            .unwrap();
            w.finish_torrents_pass().unwrap();
            w.start_sources_pass().unwrap();
            w.write_source(
                &hash_with_prefix(0x01, 1),
                &RawBitmagnetSource {
                    seeders: Some(1),
                    leechers: Some(2),
                    published_at_unix: None,
                    created_at_unix: 1_700_000_000,
                },
            )
            .unwrap();
            w.finish_sources_pass().unwrap();
            w.start_files_pass().unwrap();
            w.write_file(&hash_with_prefix(0x01, 1), "a.bin", 100)
                .unwrap();
            w.finish_files_pass().unwrap();
            w.into_spill().unwrap()
        };

        // 1. Bad magic header in torrents_000.bin.
        let spill1 = make_valid_spill();
        fs::write(
            spill_file_path(spill1.temp_dir_path(), SpillKind::Torrents, 0),
            b"BADMAGIC\x01",
        )
        .unwrap();
        let mut m1 = PartitionBucketMerger::new(
            spill1,
            NonZeroUsize::new(10).unwrap(),
            TransformOptions::default(),
        );
        assert!(matches!(m1.next_chunk(), Err(ImportError::SpillCorrupt(_))));

        // 2. Wrong kind tag in sources_000.bin.
        let spill2 = make_valid_spill();
        let mut hdr = [0u8; 9];
        hdr[..8].copy_from_slice(SPILL_MAGIC);
        hdr[8] = SpillKind::Files.as_u8();
        fs::write(
            spill_file_path(spill2.temp_dir_path(), SpillKind::Sources, 0),
            hdr,
        )
        .unwrap();
        let mut m2 = PartitionBucketMerger::new(
            spill2,
            NonZeroUsize::new(10).unwrap(),
            TransformOptions::default(),
        );
        assert!(matches!(m2.next_chunk(), Err(ImportError::SpillCorrupt(_))));

        // 3. Truncated record in files_000.bin.
        let spill3 = make_valid_spill();
        let fpath = spill_file_path(spill3.temp_dir_path(), SpillKind::Files, 0);
        let len = fs::metadata(&fpath).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&fpath)
            .unwrap()
            .set_len(len - 3)
            .unwrap();
        let mut m3 = PartitionBucketMerger::new(
            spill3,
            NonZeroUsize::new(10).unwrap(),
            TransformOptions::default(),
        );
        assert!(matches!(m3.next_chunk(), Err(ImportError::SpillCorrupt(_))));
    }

    #[test]
    fn spill_kind_try_from_round_trips_valid_and_rejects_invalid() {
        for (raw, expected, prefix) in [
            (1_u8, SpillKind::Torrents, "torrents"),
            (2_u8, SpillKind::Sources, "sources"),
            (3_u8, SpillKind::Files, "files"),
        ] {
            let parsed = SpillKind::try_from(raw).expect("valid SpillKind");
            assert_eq!(parsed, expected);
            assert_eq!(parsed.as_u8(), raw);
            assert_eq!(parsed.as_str(), prefix);
        }

        for invalid in [0_u8, 4_u8, 255_u8] {
            assert_eq!(SpillKind::try_from(invalid), Err(invalid));
        }
    }
}
