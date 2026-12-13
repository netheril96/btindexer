#![forbid(unsafe_code)]
//! Isolated `bitmagnet` PostgreSQL importer core for `btindexer`.

pub mod cli;
pub mod error;
pub mod importer;
pub mod pg_config;
pub mod source;
pub mod transform;

pub use cli::{
    Cli, DEFAULT_FILES_SUB_BATCH_SIZE, DEFAULT_KEYSET_PAGE_SIZE, DEFAULT_PAGE_CHUNK_SIZE,
    ExecutionPlan, MAX_FILES_SUB_BATCH_SIZE, MAX_KEYSET_PAGE_SIZE, MAX_PAGE_CHUNK_SIZE,
    ReportFormat, RequestedStrategy, StrategyArg, ValidatedCli,
};
pub use error::ImportError;
pub use importer::{
    BitmagnetSource, DryRunSink, ImportCursor, ImportReport, ImportRunError, ImportRunOptions,
    ImportSink, LiveImportSink, SourceBatch, report_exit_code, run_import, write_report,
};
pub use pg_config::{
    PgConnConfig, PgConnTarget, PgSslMode, SecretString, redact_dsn, resolve_pg_config,
};
pub use source::{
    CtidPageRange, MIN_CTID_PG_VERSION_NUM, PostgresBitmagnetSource, build_rustls_config,
    plan_ctid_ranges, resolve_execution_plan, rewrite_dsn_sslmode_for_tokio_postgres,
};
pub use transform::{
    BitmagnetFilesStatus, CollectedFiles, MIN_VALID_PUBLISHED_AT, MultiFileAccumulator,
    RawBitmagnetBundle, RawBitmagnetFile, RawBitmagnetSource, RawBitmagnetTorrent, SkipReason,
    SourceAccumulator, TransformOptions, TransformOutcome, transform_accumulated, transform_bundle,
    transform_row,
};
