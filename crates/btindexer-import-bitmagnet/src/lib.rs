#![forbid(unsafe_code)]
//! Isolated `bitmagnet` PostgreSQL importer core for `btindexer`.

pub mod cli;
pub mod error;
pub mod importer;
pub mod partitioned;
pub mod pg_config;
pub mod pg_copy;
pub mod source;
pub mod transform;

pub use cli::{
    Cli, CliEnv, DEFAULT_FILES_SUB_BATCH_SIZE, DEFAULT_KEYSET_PAGE_SIZE, DEFAULT_PAGE_CHUNK_SIZE,
    ExecutionPlan, MAX_FILES_SUB_BATCH_SIZE, MAX_KEYSET_PAGE_SIZE, MAX_PAGE_CHUNK_SIZE,
    ReportFormat, RequestedStrategy, StrategyArg, ValidatedCli, load_config_with_env,
};
pub use error::ImportError;
pub use importer::{
    BitmagnetSource, DeferredImportSink, DryRunSink, ImportCursor, ImportReport, ImportRunError,
    ImportRunOptions, ImportSink, LiveImportSink, SourceBatch, SourceBatchItems, report_exit_code,
    run_import, write_report,
};
pub use partitioned::{
    AccumulatedBitmagnetBundle, CopyBuckets, DEFAULT_COPY_BUCKETS, MAX_COPY_BUCKETS,
    MergedBucketChunk, PartitionBucketMerger, PartitionSpill, PartitionSpillWriter,
};
pub use pg_config::{
    PgConnConfig, PgConnTarget, PgSslMode, SecretString, redact_dsn, resolve_pg_config,
};
pub use pg_copy::{
    BinaryTuple, MAX_COPY_FIELD_BYTES, PGCOPY_SIGNATURE, PgCopyBinaryDecoder, decode_bool,
    decode_bytea, decode_file_tuple, decode_i32, decode_i64, decode_nullable_bool,
    decode_nullable_bytea, decode_nullable_i32, decode_nullable_i64, decode_nullable_text,
    decode_source_tuple, decode_text, decode_torrent_tuple,
};
pub use source::{
    CopyPartitionedSource, CtidPageRange, MIN_CTID_PG_VERSION_NUM, PostgresBitmagnetSource,
    VerifiedPgClient, build_copy_session_settings, build_rustls_config, connect_verified_client,
    plan_ctid_ranges, resolve_execution_plan, rewrite_dsn_sslmode_for_tokio_postgres,
    sql_copy_files, sql_copy_sources, sql_copy_torrents,
};
pub use transform::{
    BitmagnetFilesStatus, CollectedFiles, MIN_VALID_PUBLISHED_AT, MultiFileAccumulator,
    RawBitmagnetBundle, RawBitmagnetFile, RawBitmagnetSource, RawBitmagnetTorrent, SkipReason,
    SourceAccumulator, TransformOptions, TransformOutcome, transform_accumulated, transform_bundle,
    transform_row,
};
