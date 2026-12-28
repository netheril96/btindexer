//! CLI command dispatch, read/live API service adapters, signal handling, and daemon lifecycle.

mod commands;
mod config;
mod daemon;
mod services;

#[cfg(test)]
mod tests;

use std::io::Write;

use crate::cli::{Cli, Command, ConfigCommand};
use crate::error::AppError;
use crate::logging::init_logging;

use commands::{
    SearchCommandArgs, run_config_dump, run_lookup, run_rebuild_derived, run_rebuild_search,
    run_search, run_stats,
};
use config::{CliEnv, load_config, log_config_source};
pub use daemon::evaluate_shutdown_report;
use daemon::run_serve;

/// Executes a parsed [`Cli`] command, writing any `stdout` payload to `out`.
///
/// # Errors
///
/// Maps `BrokenPipe` to [`AppError::BrokenPipe`] (exit `0`), validation/config/usage errors to
/// exit `2`, and runtime/store/I/O/durability failures to exit `1`.
pub async fn run_cli<W: Write>(cli: Cli, out: &mut W) -> Result<(), AppError> {
    let env = CliEnv::from_process();
    run_cli_with_env(cli, &env, out).await
}

pub(crate) async fn run_cli_with_env<W: Write>(
    cli: Cli,
    env: &CliEnv,
    out: &mut W,
) -> Result<(), AppError> {
    let (outcome, config_source) = load_config(cli.config.as_deref(), env)?;
    init_logging(&outcome.config.logging);
    if !matches!(cli.command, Command::Serve { .. }) {
        log_config_source(&config_source, false);
    }
    for warning in &outcome.host.warnings {
        tracing::warn!(%warning, "host resource probe warning");
    }

    let cfg = outcome.config;
    let host = outcome.host;
    match cli.command {
        Command::Config {
            command: ConfigCommand::Dump,
        } => run_config_dump(&cfg, out),
        Command::Search {
            query,
            include_files,
            limit,
            format,
            mode,
            offline,
            socket,
        } => {
            run_search(
                &cfg,
                env,
                SearchCommandArgs {
                    raw_query: &query,
                    include_files,
                    limit,
                    format,
                    mode,
                    offline,
                    socket: socket.as_deref(),
                },
                out,
            )
            .await
        }
        Command::Lookup {
            hash,
            format,
            offline,
            socket,
        } => run_lookup(&cfg, env, &hash, format, offline, socket.as_deref(), out).await,
        Command::Stats {
            format,
            offline,
            socket,
        } => run_stats(&cfg, env, format, offline, socket.as_deref(), out).await,
        Command::RebuildDerived => run_rebuild_derived(&cfg, out).await,
        Command::RebuildSearch { resume } => run_rebuild_search(&cfg, resume, out).await,
        Command::Serve {
            search_only,
            web_ui_dir,
        } => {
            run_serve(
                cfg,
                &host,
                &config_source,
                search_only,
                web_ui_dir.as_deref(),
            )
            .await
        }
    }
}
