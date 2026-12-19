use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;

use bt_config::{
    ApiConfigResolved, DEFAULT_MAX_CONCURRENT_SEARCHES, DEFAULT_SCAN_CHUNK_SIZE, ResolvedConfig,
    SearchConfigResolved, SearchIndexConfigResolved, current_unix_secs,
};
use bt_search::{
    LinearScanEngine, NoStatsLookup, ParsedQuery, RebuildSearchMode, RebuildSearchStats,
    SearchEngine, SearchError, SearchIndexReader, SearchMode, SearchRequest, SqliteSourceFactory,
    TantivySearchEngine, rebuild_search_index,
};
use bt_store::{
    BackfillCancellation, RebuildStats, SqliteMetadataReader, StoreError, lookup_offline_v1,
    lookup_offline_v2, rebuild_derived,
};

use crate::cli::{LookupHash, OutputFormat, SearchFormat, SearchModeArg, parse_lookup_hash};
use crate::dto::{StatsDto, TorrentDto, format_stats_text, format_torrent_text};
use crate::error::AppError;
use crate::uds_client::UdsClient;

use super::config::{CliEnv, resolve_uds_socket_path};
use super::daemon::ShutdownSignal;
use super::services::collect_readonly_stats;

fn map_write_err(err: io::Error) -> AppError {
    if err.kind() == io::ErrorKind::BrokenPipe {
        AppError::BrokenPipe
    } else {
        AppError::Io(err)
    }
}

fn write_all_checked(out: &mut impl Write, bytes: &[u8]) -> Result<(), AppError> {
    out.write_all(bytes).map_err(map_write_err)
}

fn flush_checked(out: &mut impl Write) -> Result<(), AppError> {
    out.flush().map_err(map_write_err)
}

fn write_and_flush(out: &mut impl Write, bytes: &[u8]) -> Result<(), AppError> {
    write_all_checked(out, bytes)?;
    flush_checked(out)
}

pub(super) fn run_config_dump<W: Write>(
    cfg: &ResolvedConfig,
    out: &mut W,
) -> Result<(), AppError> {
    let mut text = cfg
        .to_textproto()
        .map_err(|err| AppError::SerializeTextproto(err.to_string()))?;
    if !text.ends_with('\n') {
        text.push('\n');
    }
    write_and_flush(out, text.as_bytes())
}

fn write_search_hit<W: Write>(
    dto: &TorrentDto,
    format: SearchFormat,
    first_text_record: &mut bool,
    out: &mut W,
) -> Result<(), AppError> {
    match format {
        SearchFormat::Text => {
            if !*first_text_record {
                write_all_checked(out, b"\n")?;
            }
            *first_text_record = false;
            let rendered = format_torrent_text(dto);
            write_and_flush(out, rendered.as_bytes())
        }
        SearchFormat::Ndjson => {
            let mut line = serde_json::to_vec(dto)?;
            line.push(b'\n');
            write_and_flush(out, &line)
        }
    }
}

fn write_torrent_output<W: Write>(
    dto: &TorrentDto,
    format: OutputFormat,
    out: &mut W,
) -> Result<(), AppError> {
    match format {
        OutputFormat::Text => {
            let rendered = format_torrent_text(dto);
            write_and_flush(out, rendered.as_bytes())
        }
        OutputFormat::Json => {
            let mut bytes = serde_json::to_vec_pretty(dto)?;
            bytes.push(b'\n');
            write_and_flush(out, &bytes)
        }
    }
}

fn write_stats_output<W: Write>(
    stats: &StatsDto,
    format: OutputFormat,
    out: &mut W,
) -> Result<(), AppError> {
    match format {
        OutputFormat::Text => {
            let rendered = format_stats_text(stats);
            write_and_flush(out, rendered.as_bytes())
        }
        OutputFormat::Json => {
            let mut bytes = serde_json::to_vec_pretty(stats)?;
            bytes.push(b'\n');
            write_and_flush(out, &bytes)
        }
    }
}

async fn start_offline_search(
    cfg: &ResolvedConfig,
    parsed_query: ParsedQuery,
    include_files: bool,
    limit: Option<NonZeroUsize>,
    search_mode: SearchMode,
) -> Result<bt_search::SearchStream, AppError> {
    let (scan_chunk_size, max_concurrent_searches) = match &cfg.api {
        ApiConfigResolved::Enabled {
            scan_chunk_size,
            max_concurrent_searches,
            ..
        } => (*scan_chunk_size, *max_concurrent_searches),
        ApiConfigResolved::Disabled => (DEFAULT_SCAN_CHUNK_SIZE, DEFAULT_MAX_CONCURRENT_SEARCHES),
    };

    let req = SearchRequest {
        query: parsed_query,
        include_files,
        limit,
        mode: search_mode,
    };

    match search_mode {
        SearchMode::LinearScan => {
            let engine = LinearScanEngine::new(
                Arc::new(SqliteSourceFactory::new(&cfg.storage.metadata_db_path)),
                Arc::new(NoStatsLookup),
                scan_chunk_size,
                max_concurrent_searches,
            )?;
            Ok(engine.search(req).await?)
        }
        SearchMode::IndexedStream | SearchMode::IndexedRanked => {
            let SearchConfigResolved::Enabled(ref search_cfg) = cfg.search else {
                return Err(AppError::Search(SearchError::SearchIndexDisabled));
            };

            let db_path = cfg.storage.metadata_db_path.clone();
            let index_dir = cfg.storage.search_index_dir.clone();
            let search_cfg_cloned = search_cfg.clone();
            let reader_res =
                tokio::task::spawn_blocking(move || -> Result<SearchIndexReader, AppError> {
                    let sqlite = SqliteMetadataReader::open_readonly(&db_path)?;
                    let sqlite_max_id = sqlite.max_id()?;
                    let reader = SearchIndexReader::open_existing(
                        &index_dir,
                        &search_cfg_cloned,
                        sqlite_max_id,
                    )?;
                    Ok(reader)
                })
                .await
                .map_err(|err| AppError::Io(io::Error::other(err)))?;

            let reader = match reader_res {
                Ok(reader) => reader,
                Err(AppError::Search(SearchError::IndexMissing(path))) => {
                    tracing::error!(
                        search_index_dir = %path.display(),
                        "search index directory is missing or uninitialized; run `btindexer rebuild-search` or pass `--mode linear`"
                    );
                    return Err(AppError::Search(SearchError::IndexMissing(path)));
                }
                Err(err) => return Err(err),
            };

            let engine = TantivySearchEngine::new(
                reader,
                Arc::new(SqliteSourceFactory::new(&cfg.storage.metadata_db_path)),
                Arc::new(NoStatsLookup),
                search_cfg,
                max_concurrent_searches,
            )?;
            Ok(engine.search(req).await?)
        }
    }
}

pub(super) struct SearchCommandArgs<'a> {
    pub(super) raw_query: &'a str,
    pub(super) include_files: bool,
    pub(super) limit: Option<NonZeroUsize>,
    pub(super) format: SearchFormat,
    pub(super) mode: SearchModeArg,
    pub(super) offline: bool,
    pub(super) socket: Option<&'a Path>,
}

pub(super) async fn run_search<W: Write>(
    cfg: &ResolvedConfig,
    env: &CliEnv,
    args: SearchCommandArgs<'_>,
    out: &mut W,
) -> Result<(), AppError> {
    // Validation-before-I/O: parse query before resolving UDS or touching SQLite.
    let parsed_query = ParsedQuery::parse(args.raw_query)
        .map_err(|err| AppError::InvalidQuery(err.to_string()))?;

    if args.offline && args.socket.is_some() {
        return Err(AppError::Usage(
            "--offline and --socket cannot be used together".to_owned(),
        ));
    }

    let search_mode = SearchMode::from(args.mode);
    if search_mode == SearchMode::LinearScan {
        let _ = parsed_query.prepare_linear()?;
    }
    if !args.offline {
        let socket_path =
            resolve_uds_socket_path(args.socket, &cfg.api, env.xdg_runtime_dir.as_deref())?;
        let mut first_text_record = true;
        return UdsClient::new(socket_path)
            .search_stream(
                args.raw_query,
                args.include_files,
                args.limit,
                search_mode,
                |dto| write_search_hit(&dto, args.format, &mut first_text_record, out),
            )
            .await;
    }

    let mut rx = start_offline_search(
        cfg,
        parsed_query,
        args.include_files,
        args.limit,
        search_mode,
    )
    .await?;

    let mut first_text_record = true;
    while let Some(item) = rx.recv().await {
        let hit = item?;
        let dto = TorrentDto::from(hit);
        if let Err(err) = write_search_hit(&dto, args.format, &mut first_text_record, out) {
            drop(rx);
            return Err(err);
        }
    }

    Ok(())
}

pub(super) async fn run_lookup<W: Write>(
    cfg: &ResolvedConfig,
    env: &CliEnv,
    raw_hash: &str,
    format: OutputFormat,
    offline: bool,
    socket: Option<&Path>,
    out: &mut W,
) -> Result<(), AppError> {
    // Validation-before-I/O: validate 40/64 hex before resolving UDS or opening storage.
    let parsed_hash = parse_lookup_hash(raw_hash)?;

    if offline && socket.is_some() {
        return Err(AppError::Usage(
            "--offline and --socket cannot be used together".to_owned(),
        ));
    }

    if !offline {
        let socket_path =
            resolve_uds_socket_path(socket, &cfg.api, env.xdg_runtime_dir.as_deref())?;
        let dto = UdsClient::new(socket_path).lookup(parsed_hash).await?;
        return write_torrent_output(&dto, format, out);
    }

    let storage = cfg.storage.clone();
    let now_unix = current_unix_secs();

    let res = tokio::task::spawn_blocking(move || match parsed_hash {
        LookupHash::V1(v1) => lookup_offline_v1(&storage, v1, now_unix),
        LookupHash::V2(v2) => lookup_offline_v2(&storage, v2, now_unix),
    })
    .await
    .map_err(|err| AppError::Io(io::Error::other(err)))?;

    let found = match res {
        Ok(found) => found,
        Err(StoreError::StoreLocked(path)) => {
            tracing::error!(
                lock_path = %path.display(),
                "store lock is held by another running btindexer instance; omit `--offline` to query GET /v1/torrents/{{hash}} over the Unix domain socket instead"
            );
            return Err(AppError::Store(StoreError::StoreLocked(path)));
        }
        Err(err) => return Err(AppError::Store(err)),
    };

    let Some(item) = found else {
        return Err(AppError::NotFound("torrent not found".to_owned()));
    };

    let dto = TorrentDto::from(item);
    write_torrent_output(&dto, format, out)
}

pub(super) async fn run_stats<W: Write>(
    cfg: &ResolvedConfig,
    env: &CliEnv,
    format: OutputFormat,
    offline: bool,
    socket: Option<&Path>,
    out: &mut W,
) -> Result<(), AppError> {
    if offline && socket.is_some() {
        return Err(AppError::Usage(
            "--offline and --socket cannot be used together".to_owned(),
        ));
    }

    let stats = if offline {
        let storage = cfg.storage.clone();
        let search = cfg.search.clone();
        tokio::task::spawn_blocking(move || collect_readonly_stats(&storage, &search))
            .await
            .map_err(|err| AppError::Io(io::Error::other(err)))??
    } else {
        let socket_path =
            resolve_uds_socket_path(socket, &cfg.api, env.xdg_runtime_dir.as_deref())?;
        UdsClient::new(socket_path).stats().await?
    };

    write_stats_output(&stats, format, out)
}

pub(super) async fn run_rebuild_derived<W: Write>(
    cfg: &ResolvedConfig,
    out: &mut W,
) -> Result<(), AppError> {
    tracing::info!(
        metadata_db = %cfg.storage.metadata_db_path.display(),
        derived_dir = %cfg.storage.derived_dir.display(),
        "starting derived index rebuild"
    );

    let storage = cfg.storage.clone();
    let res = tokio::task::spawn_blocking(move || rebuild_derived(&storage))
        .await
        .map_err(|err| AppError::Io(io::Error::other(err)))?;

    let stats: RebuildStats = match res {
        Ok(stats) => stats,
        Err(StoreError::StoreLocked(path)) => {
            tracing::error!(
                lock_path = %path.display(),
                "store lock is held by another running btindexer instance; stop `btindexer serve` or query its HTTP API instead"
            );
            return Err(AppError::Store(StoreError::StoreLocked(path)));
        }
        Err(err) => return Err(AppError::Store(err)),
    };

    tracing::info!(
        scanned_rows = stats.scanned_rows,
        indexed_hashes = stats.indexed_hashes,
        last_indexed_id = stats.last_indexed_id,
        "finished derived index rebuild"
    );

    let summary = format!(
        "scanned_rows: {}\nindexed_hashes: {}\nlast_indexed_id: {}\n",
        stats.scanned_rows, stats.indexed_hashes, stats.last_indexed_id
    );
    write_and_flush(out, summary.as_bytes())
}

pub(super) async fn run_rebuild_search<W: Write>(
    cfg: &ResolvedConfig,
    resume: bool,
    out: &mut W,
) -> Result<(), AppError> {
    let SearchConfigResolved::Enabled(ref search_cfg) = cfg.search else {
        return Err(AppError::Usage(
            "cannot rebuild search index while search.disable_search_index is true".to_owned(),
        ));
    };

    let mut signals = ShutdownSignal::register()?;
    let cancel = BackfillCancellation::new();
    let sig_cancel = cancel.clone();
    let sig_task = tokio::spawn(async move {
        let sig = signals.wait_next().await;
        tracing::warn!(
            signal = sig,
            "shutdown signal received during rebuild-search; committing staged documents cleanly"
        );
        sig_cancel.cancel();
    });

    let res = run_rebuild_search_with_cancel(cfg, search_cfg, resume, cancel, out).await;
    sig_task.abort();
    res
}

async fn run_rebuild_search_with_cancel<W: Write>(
    cfg: &ResolvedConfig,
    search_cfg: &SearchIndexConfigResolved,
    resume: bool,
    cancel: BackfillCancellation,
    out: &mut W,
) -> Result<(), AppError> {
    let mode = if resume {
        RebuildSearchMode::Resume
    } else {
        RebuildSearchMode::Fresh
    };
    tracing::info!(
        metadata_db = %cfg.storage.metadata_db_path.display(),
        search_index_dir = %cfg.storage.search_index_dir.display(),
        ?mode,
        "starting Tantivy search index rebuild"
    );

    let storage = cfg.storage.clone();
    let search_cfg = search_cfg.clone();
    let res = tokio::task::spawn_blocking(move || {
        rebuild_search_index(&storage, &search_cfg, mode, &cancel)
    })
    .await
    .map_err(|err| AppError::Io(io::Error::other(err)))?;

    let stats: RebuildSearchStats = match res {
        Ok(stats) => stats,
        Err(SearchError::IndexLocked(path)) => {
            tracing::error!(
                lock_path = %path.display(),
                "search index lock is held by another running btindexer instance; stop `btindexer serve` or query its HTTP API instead"
            );
            return Err(AppError::Search(SearchError::IndexLocked(path)));
        }
        Err(SearchError::IndexMissing(path)) => {
            tracing::error!(
                search_index_dir = %path.display(),
                "search index directory is missing or uninitialized; run `btindexer rebuild-search` (without `--resume`) to initialize it"
            );
            return Err(AppError::Search(SearchError::IndexMissing(path)));
        }
        Err(err) => return Err(AppError::Search(err)),
    };

    tracing::info!(
        scanned_rows = stats.scanned_rows,
        committed_batches = stats.committed_batches,
        last_indexed_id = stats.last_indexed_id,
        cancelled = stats.cancelled,
        "finished Tantivy search index rebuild"
    );

    let summary = format!(
        "scanned_rows: {}\ncommitted_batches: {}\nlast_indexed_id: {}\ncancelled: {}\n",
        stats.scanned_rows, stats.committed_batches, stats.last_indexed_id, stats.cancelled
    );
    write_and_flush(out, summary.as_bytes())
}
