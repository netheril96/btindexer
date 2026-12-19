use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Duration;

use crate::error::ConfigError;
use crate::hardware::AutoDefaults;
use crate::proto;

use super::paths::validate_and_resolve_storage_paths;
use super::types::{MemorySizeMb, duration_from_nonzero_secs, nonzero_usize_from_u32};

/// Validated SQLite page size (power of two in `[512, 65536]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqlitePageSize {
    B512,
    B1024,
    B2048,
    B4096,
    B8192,
    B16384,
    B32768,
    B65536,
}

impl SqlitePageSize {
    /// Returns the page size in bytes.
    #[must_use]
    pub const fn as_u32(self) -> u32 {
        match self {
            Self::B512 => 512,
            Self::B1024 => 1024,
            Self::B2048 => 2048,
            Self::B4096 => 4096,
            Self::B8192 => 8192,
            Self::B16384 => 16_384,
            Self::B32768 => 32_768,
            Self::B65536 => 65_536,
        }
    }

    /// Converts a raw `u32` into [`SqlitePageSize`], rejecting non-powers-of-two or out-of-range values.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidIntegerField`] if `value` is not a power of two in `[512, 65536]`.
    pub fn from_u32(value: u32) -> Result<Self, ConfigError> {
        match value {
            512 => Ok(Self::B512),
            1024 => Ok(Self::B1024),
            2048 => Ok(Self::B2048),
            4096 => Ok(Self::B4096),
            8192 => Ok(Self::B8192),
            16_384 => Ok(Self::B16384),
            32_768 => Ok(Self::B32768),
            65_536 => Ok(Self::B65536),
            _ => Err(ConfigError::InvalidIntegerField {
                field: "storage.sqlite.page_size",
                reason: format!("{value} must be a power of two in [512, 65536]"),
            }),
        }
    }
}

/// Validated SQLite `PRAGMA synchronous` setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqliteSynchronous {
    Normal,
    Full,
}

impl SqliteSynchronous {
    pub(super) fn from_proto_i32(raw: i32) -> Result<Self, ConfigError> {
        match proto::sqlite_config::Synchronous::try_from(raw) {
            Ok(
                proto::sqlite_config::Synchronous::Unspecified
                | proto::sqlite_config::Synchronous::Full,
            ) => Ok(Self::Full),
            Ok(proto::sqlite_config::Synchronous::Normal) => Ok(Self::Normal),
            Err(_) => Err(ConfigError::InvalidEnumValue {
                field: "storage.sqlite.synchronous",
                value: raw,
            }),
        }
    }
}

/// Resolved SQLite metadata catalog configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqliteConfigResolved {
    pub page_size: SqlitePageSize,
    pub synchronous: SqliteSynchronous,
    pub persist_batch_size: NonZeroUsize,
    pub persist_batch_interval: Duration,
    pub wal_checkpoint_interval: Duration,
}

/// Resolved Fjall derived-index configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FjallConfigResolved {
    pub cache_size: MemorySizeMb,
    pub write_buffer_size: MemorySizeMb,
    pub compaction_workers: NonZeroUsize,
    pub stats_flush_interval: Duration,
}

/// Resolved S3-FIFO triage cache configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriageCacheConfigResolved {
    pub memory_size: MemorySizeMb,
}

/// Resolved storage paths and subsystem settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageConfigResolved {
    pub data_dir: PathBuf,
    pub metadata_db_path: PathBuf,
    pub derived_dir: PathBuf,
    pub search_index_dir: PathBuf,
    pub sqlite: SqliteConfigResolved,
    pub fjall: FjallConfigResolved,
    pub triage_cache: TriageCacheConfigResolved,
}

pub(super) fn resolve_storage(
    raw: Option<&proto::StorageConfig>,
    auto: &AutoDefaults,
) -> Result<StorageConfigResolved, ConfigError> {
    let (data_dir, metadata_db_path, derived_dir, search_index_dir) =
        validate_and_resolve_storage_paths(raw)?;

    let raw_sqlite = raw.and_then(|s| s.sqlite.as_ref());
    let sqlite = SqliteConfigResolved {
        page_size: SqlitePageSize::from_u32(
            raw_sqlite
                .and_then(|s| s.page_size)
                .unwrap_or(auto.sqlite_page_size),
        )?,
        synchronous: SqliteSynchronous::from_proto_i32(raw_sqlite.map_or(0, |s| s.synchronous))?,
        persist_batch_size: nonzero_usize_from_u32(
            raw_sqlite
                .and_then(|s| s.persist_batch_size)
                .unwrap_or(auto.sqlite_persist_batch_size),
            "storage.sqlite.persist_batch_size",
        )?,
        persist_batch_interval: duration_from_nonzero_secs(
            raw_sqlite
                .and_then(|s| s.persist_batch_interval_secs)
                .unwrap_or(auto.sqlite_persist_batch_interval_secs),
            "storage.sqlite.persist_batch_interval_secs",
        )?,
        wal_checkpoint_interval: duration_from_nonzero_secs(
            raw_sqlite
                .and_then(|s| s.wal_checkpoint_interval_secs)
                .unwrap_or(300),
            "storage.sqlite.wal_checkpoint_interval_secs",
        )?,
    };

    let raw_fjall = raw.and_then(|s| s.fjall.as_ref());
    let fjall = FjallConfigResolved {
        cache_size: MemorySizeMb::new(
            raw_fjall
                .and_then(|f| f.cache_mb)
                .unwrap_or(auto.fjall_cache_mb),
            "storage.fjall.cache_mb",
        )?,
        write_buffer_size: MemorySizeMb::new(
            raw_fjall
                .and_then(|f| f.write_buffer_mb)
                .unwrap_or(auto.fjall_write_buffer_mb),
            "storage.fjall.write_buffer_mb",
        )?,
        compaction_workers: nonzero_usize_from_u32(
            raw_fjall
                .and_then(|f| f.compaction_workers)
                .unwrap_or(auto.fjall_compaction_workers),
            "storage.fjall.compaction_workers",
        )?,
        stats_flush_interval: duration_from_nonzero_secs(
            raw_fjall
                .and_then(|f| f.stats_flush_interval_secs)
                .unwrap_or(60),
            "storage.fjall.stats_flush_interval_secs",
        )?,
    };

    let raw_triage = raw.and_then(|s| s.triage_cache.as_ref());
    let triage_cache = TriageCacheConfigResolved {
        memory_size: MemorySizeMb::new(
            raw_triage
                .and_then(|t| t.memory_mb)
                .unwrap_or(auto.triage_cache_memory_mb),
            "storage.triage_cache.memory_mb",
        )?,
    };

    Ok(StorageConfigResolved {
        data_dir,
        metadata_db_path,
        derived_dir,
        search_index_dir,
        sqlite,
        fjall,
        triage_cache,
    })
}
