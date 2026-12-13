#![forbid(unsafe_code)]
//! `btindexer` library: CLI definitions, response DTOs, HTTP API, UDS binding, and error mapping.

pub mod api;
pub mod cli;
pub mod dto;
pub mod error;
pub mod server;
#[cfg(unix)]
pub mod uds;

pub use api::{
    ApiState, HealthService, LookupService, SearchQueryParams, ServiceFuture, StatsService,
    build_router,
};
pub use cli::{
    Cli, Command, ConfigCommand, LookupHash, OutputFormat, SearchFormat, parse_lookup_hash,
};
pub use dto::{
    ApiErrorDto, CrawlerStatsDto, DhtStatsDto, FileDto, HealthDto, MetainfoStatsDto, ServerMode,
    StatsDto, StoreStatsDto, SwarmStatsDto, TorrentDto, format_stats_text, format_torrent_text,
};
pub use error::{ApiError, AppError, LookupError, ParseHashError};
pub use server::{ApiServer, ApiServerHandle, BoundApiListeners};
#[cfg(unix)]
pub use uds::{UnixSocketGuard, bind_unix_listener};
