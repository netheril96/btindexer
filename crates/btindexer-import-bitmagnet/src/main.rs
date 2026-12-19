#![forbid(unsafe_code)]
//! CLI entrypoint for `btindexer-import-bitmagnet`.

use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use bt_config::{ConfigSource, LogLevel, LoggingConfigResolved, StorageConfigResolved};
use bt_protocol::infohash::InfoHashV1;
use bt_store::{DeferredBulkStore, TorrentStore, validate_spool_parent_dir};
use btindexer_import_bitmagnet::{
    BitmagnetSource, Cli, CliEnv, CopyPartitionedSource, DeferredImportSink, DryRunSink,
    ExecutionPlan, ImportError, ImportRunOptions, ImportSink, LiveImportSink, PgConnConfig,
    PgConnTarget, PostgresBitmagnetSource, RequestedStrategy, TransformOptions,
    connect_verified_client, load_config_with_env, redact_dsn, report_exit_code,
    resolve_execution_plan, resolve_pg_config, run_import, write_report,
};
use clap::Parser as _;
use tokio::sync::watch;
use tracing::Level;

const fn to_tracing_level(level: LogLevel) -> Level {
    match level {
        LogLevel::Error => Level::ERROR,
        LogLevel::Warn => Level::WARN,
        LogLevel::Info => Level::INFO,
        LogLevel::Debug => Level::DEBUG,
        LogLevel::Trace => Level::TRACE,
    }
}

fn init_logging(cfg: LoggingConfigResolved) {
    let builder = tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_max_level(to_tracing_level(cfg.level));

    if cfg.json_format {
        let _ = builder.json().try_init();
    } else {
        let _ = builder.try_init();
    }
}

fn log_config_source(source: &ConfigSource) {
    match source {
        ConfigSource::Explicit(path) => {
            tracing::info!(source = "explicit", path = %path.display(), "resolved configuration");
        }
        ConfigSource::EnvVar(path) => {
            tracing::info!(
                source = "env",
                env_var = bt_config::CONFIG_ENV_VAR,
                path = %path.display(),
                "resolved configuration"
            );
        }
        ConfigSource::Discovered(path) => {
            tracing::info!(source = "discovered", path = %path.display(), "resolved configuration");
        }
        ConfigSource::BuiltinDefaults => {
            tracing::info!(source = "builtin_defaults", "resolved configuration");
        }
    }
}

struct ShutdownSignal {
    #[cfg(unix)]
    sigint: tokio::signal::unix::Signal,
    #[cfg(unix)]
    sigterm: tokio::signal::unix::Signal,
}

impl ShutdownSignal {
    fn register() -> Result<Self, ImportError> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let sigint = signal(SignalKind::interrupt())?;
            let sigterm = signal(SignalKind::terminate())?;
            Ok(Self { sigint, sigterm })
        }
        #[cfg(not(unix))]
        {
            Ok(Self {})
        }
    }

    async fn wait_next(&mut self) -> &'static str {
        #[cfg(unix)]
        {
            tokio::select! {
                _ = self.sigint.recv() => "SIGINT",
                _ = self.sigterm.recv() => "SIGTERM",
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
            "SIGINT"
        }
    }
}

fn log_pg_target(pg_cfg: &PgConnConfig) {
    match pg_cfg.target() {
        PgConnTarget::Dsn(dsn) => {
            tracing::info!(
                dsn = %redact_dsn(dsn.expose_secret()),
                ssl_mode = pg_cfg.ssl_mode().as_str(),
                "connecting to PostgreSQL bitmagnet source"
            );
        }
        PgConnTarget::Params {
            host,
            port,
            dbname,
            user,
            ..
        } => {
            tracing::info!(
                host = %host,
                port = port.get(),
                dbname = %dbname,
                user = %user,
                ssl_mode = pg_cfg.ssl_mode().as_str(),
                "connecting to PostgreSQL bitmagnet source"
            );
        }
    }
}

async fn open_sink(
    dry_run: bool,
    defer_derived: bool,
    spool_parent_dir: Option<PathBuf>,
    min_v1_exclusive: Option<InfoHashV1>,
    storage_cfg: StorageConfigResolved,
) -> Result<Box<dyn ImportSink>, ImportError> {
    if dry_run {
        return Ok(Box::new(DryRunSink));
    }
    if defer_derived {
        let spool_parent = spool_parent_dir.ok_or_else(|| {
            ImportError::Usage(
                "--defer-derived requires a validated temporary directory".to_owned(),
            )
        })?;
        let (bulk_store, open_report) = tokio::task::spawn_blocking(move || {
            DeferredBulkStore::open(&storage_cfg, &spool_parent, min_v1_exclusive)
        })
        .await??;
        tracing::info!(
            initial_sqlite_max_id = open_report.initial_sqlite_max_id,
            initial_derived_last_indexed_id = open_report.initial_derived_last_indexed_id,
            loaded_known_hashes = open_report.loaded_known_hashes,
            "opened target DeferredBulkStore"
        );
        return Ok(Box::new(DeferredImportSink::new(bulk_store)));
    }
    let (store, open_report) =
        tokio::task::spawn_blocking(move || TorrentStore::open(&storage_cfg)).await??;
    tracing::info!(
        replayed_rows = open_report.replayed_rows,
        sqlite_max_id = open_report.sqlite_max_id,
        derived_last_indexed_id = open_report.derived_last_indexed_id,
        "opened target TorrentStore"
    );
    Ok(Box::new(LiveImportSink::new(Arc::new(store))))
}

fn resolve_validated_temp_dir(
    validated: &btindexer_import_bitmagnet::ValidatedCli,
    storage_cfg: &StorageConfigResolved,
) -> Result<Option<PathBuf>, ImportError> {
    let cli_ref = validated.cli();
    let needs_temp_dir = matches!(
        validated.requested_strategy(),
        RequestedStrategy::CopyPartitioned { .. }
    ) || cli_ref.defer_derived;
    if !needs_temp_dir {
        return Ok(None);
    }
    let dir = cli_ref
        .temp_dir
        .clone()
        .unwrap_or_else(|| storage_cfg.data_dir.join(".btindexer-import-tmp"));
    validate_spool_parent_dir(
        &dir,
        &storage_cfg.metadata_db_path,
        &storage_cfg.derived_dir,
        &storage_cfg.search_index_dir,
    )
    .map_err(|err| ImportError::InvalidTempDir(err.to_string()))?;
    Ok(Some(dir))
}

async fn open_source(
    verified: btindexer_import_bitmagnet::VerifiedPgClient,
    plan: ExecutionPlan,
    resolved_temp_dir: Option<&Path>,
    skip_sources: bool,
    batch_size: std::num::NonZeroUsize,
    transform_opts: TransformOptions,
) -> Result<Box<dyn BitmagnetSource>, ImportError> {
    match plan {
        ExecutionPlan::CopyPartitioned {
            resume_after,
            buckets,
        } => {
            let spill_dir = resolved_temp_dir
                .ok_or_else(|| {
                    ImportError::Usage(
                        "copy-partitioned requires a validated temporary directory".to_owned(),
                    )
                })?
                .to_path_buf();
            Ok(Box::new(CopyPartitionedSource::from_connected(
                verified,
                spill_dir,
                buckets,
                resume_after,
                skip_sources,
                batch_size,
                transform_opts,
            )))
        }
        ExecutionPlan::Ctid { .. } | ExecutionPlan::Keyset { .. } => Ok(Box::new(
            PostgresBitmagnetSource::from_connected(verified, plan, skip_sources).await?,
        )),
    }
}

fn init_and_load_config(config_path: Option<&Path>) -> Result<bt_config::ResolvedConfig, ImportError> {
    let (load_outcome, config_source) =
        load_config_with_env(config_path, &CliEnv::from_process())?;
    let cfg = load_outcome.config;

    init_logging(cfg.logging);
    log_config_source(&config_source);
    for warning in &load_outcome.host.warnings {
        tracing::warn!(warning = %warning, "host probe warning while loading config");
    }
    Ok(cfg)
}

async fn run_inner() -> Result<ExitCode, ImportError> {
    let validated = Cli::parse().validate()?;
    let cfg = init_and_load_config(validated.cli().config.as_deref())?;

    let resolved_temp_dir = resolve_validated_temp_dir(&validated, &cfg.storage)?;
    let cli_ref = validated.cli();
    let pg_cfg = resolve_pg_config(cli_ref, &|key| std::env::var(key).ok())?;
    log_pg_target(&pg_cfg);

    let verified = connect_verified_client(&pg_cfg).await?;
    let server_version_num = verified.server_version_num();
    let plan = resolve_execution_plan(
        validated.requested_strategy(),
        server_version_num,
        cli_ref.page_chunk_size,
        cli_ref.files_sub_batch_size,
        cli_ref.keyset_page_size,
    )?;
    tracing::info!(server_version_num, plan = ?plan, "resolved PostgreSQL import plan");

    let batch_size = cli_ref
        .batch_size
        .unwrap_or(cfg.storage.sqlite.persist_batch_size);
    let run_opts = ImportRunOptions {
        batch_size,
        limit: cli_ref.limit,
        dry_run: cli_ref.dry_run,
        transform: TransformOptions::from_filter_config(
            &cfg.crawler.filter,
            cli_ref.include_no_info,
            cli_ref.no_filter,
        ),
    };

    let mut source = open_source(
        verified,
        plan,
        resolved_temp_dir.as_deref(),
        cli_ref.skip_sources,
        batch_size,
        run_opts.transform,
    )
    .await?;

    let min_v1_exclusive = match plan {
        ExecutionPlan::Keyset { resume_after, .. }
        | ExecutionPlan::CopyPartitioned { resume_after, .. } => resume_after,
        ExecutionPlan::Ctid { .. } => None,
    };

    let mut sink = open_sink(
        cli_ref.dry_run,
        cli_ref.defer_derived,
        resolved_temp_dir,
        min_v1_exclusive,
        cfg.storage.clone(),
    )
    .await?;
    let mut signals = ShutdownSignal::register()?;

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let signal_task = tokio::spawn(async move {
        let sig = signals.wait_next().await;
        tracing::warn!(
            signal = sig,
            "shutdown signal received; stopping import cleanly"
        );
        let _ = shutdown_tx.send(true);
        loop {
            let next_sig = signals.wait_next().await;
            tracing::warn!(
                signal = next_sig,
                "received additional signal during import finalization"
            );
        }
    });

    let run_res = run_import(source.as_mut(), sink.as_mut(), run_opts, &mut shutdown_rx).await;
    signal_task.abort();

    match run_res {
        Ok(report) => {
            if report.interrupted
                && let Some(cursor) = report.resume_cursor
            {
                let _ = writeln!(io::stderr(), "interrupted; resume with: {cursor}");
            }
            let write_res = write_report(&report, cli_ref.format, &mut io::stdout());
            if let Err(ref err) = write_res
                && !matches!(err, ImportError::BrokenPipe)
            {
                let _ = writeln!(io::stderr(), "error: {err}");
            }
            Ok(report_exit_code(&report, write_res))
        }
        Err(run_err) => {
            let _ = writeln!(io::stderr(), "error: {}", run_err.error);
            if let Some(cursor) = run_err.partial_report.resume_cursor {
                let _ = writeln!(io::stderr(), "safe resume cursor: {cursor}");
            }
            Ok(run_err.error.exit_code())
        }
    }
}

async fn run() -> ExitCode {
    match run_inner().await {
        Ok(code) => code,
        Err(err) => {
            let _ = writeln!(io::stderr(), "error: {err}");
            err.exit_code()
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    run().await
}
