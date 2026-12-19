#![forbid(unsafe_code)]
//! `btindexer` library: CLI definitions, response DTOs, HTTP API, UDS binding, logging, and CLI/daemon runner.

pub mod api;
pub mod app;
pub mod cli;
pub mod dto;
pub mod error;
pub mod logging;
pub mod metrics;
pub mod server;
#[cfg(unix)]
pub mod uds;
pub mod uds_client;
pub mod web_ui;

pub use api::{
    ApiSearchMode, ApiState, HealthService, LookupService, SearchQueryParams, ServiceFuture,
    StatsService, build_router,
};
pub use app::{evaluate_shutdown_report, run_cli};
pub use cli::{
    Cli, Command, ConfigCommand, LookupHash, OutputFormat, SearchFormat, SearchModeArg,
    parse_lookup_hash,
};
pub use dto::{
    ApiErrorDto, CrawlerStatsDto, DhtStatsDto, FileDto, HealthDto, MetainfoStatsDto,
    SearchIndexStatsDto, ServerMode, StatsDto, StoreStatsDto, SwarmStatsDto, TorrentDto,
    format_stats_text, format_torrent_text,
};
pub use error::{ApiError, AppError, LookupError, ParseHashError};
pub use logging::init_logging;
pub use metrics::{CONTENT_TYPE_PROMETHEUS, render_prometheus_metrics};
pub use server::{ApiServer, ApiServerHandle, BoundApiListeners};
#[cfg(unix)]
pub use uds::{UnixSocketGuard, bind_unix_listener};
pub use uds_client::UdsClient;
pub use web_ui::VerifiedWebUiDir;
