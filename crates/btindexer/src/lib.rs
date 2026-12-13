#![forbid(unsafe_code)]
//! `btindexer` library: CLI definitions, response DTOs, and structured error mapping.

pub mod cli;
pub mod dto;
pub mod error;

pub use cli::{
    Cli, Command, ConfigCommand, LookupHash, OutputFormat, SearchFormat, parse_lookup_hash,
};
pub use dto::{
    ApiErrorDto, CrawlerStatsDto, DhtStatsDto, FileDto, HealthDto, MetainfoStatsDto, ServerMode,
    StatsDto, StoreStatsDto, SwarmStatsDto, TorrentDto, format_stats_text, format_torrent_text,
};
pub use error::{AppError, ParseHashError};
