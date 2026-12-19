//! PostgreSQL `bitmagnet` source implementation, `ctid`/`keyset` planners, and fail-closed TLS.

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::future::Future;
use std::io::BufReader;
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::str::FromStr as _;
use std::sync::Arc;

use bt_protocol::infohash::InfoHashV1;
use futures_util::TryStreamExt as _;
use tokio::task::JoinHandle;
use tokio_postgres::{Client, NoTls, Row};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::cli::{ExecutionPlan, RequestedStrategy, ValidatedCli};
use crate::error::ImportError;
use crate::importer::{BitmagnetSource, ImportCursor, SourceBatch};
use crate::partitioned::{CopyBuckets, PartitionBucketMerger, PartitionSpillWriter};
use crate::pg_config::{
    PgConnConfig, PgConnTarget, PgSslMode, is_uri_dsn_pub, percent_decode_uri_value, redact_dsn,
    scan_kv_tokens,
};
use crate::pg_copy::{
    PgCopyBinaryDecoder, decode_file_tuple, decode_source_tuple, decode_torrent_tuple,
};
use crate::transform::{
    BitmagnetFilesStatus, RawBitmagnetBundle, RawBitmagnetFile, RawBitmagnetSource,
    RawBitmagnetTorrent, TransformOptions,
};

/// Minimum PostgreSQL `server_version_num` (`14.0`) required for B-tree/TID `ctid` range scans.
pub const MIN_CTID_PG_VERSION_NUM: u32 = 140_000;

const SQL_CTID_BOUNDED: &str = "\
SELECT info_hash, name, size, private, files_status::text, files_count, \
FLOOR(EXTRACT(EPOCH FROM created_at))::bigint \
FROM torrents \
WHERE ctid >= ('(' || $1::bigint || ',1)')::tid \
  AND ctid < ('(' || $2::bigint || ',1)')::tid";

const SQL_CTID_OPEN_END: &str = "\
SELECT info_hash, name, size, private, files_status::text, files_count, \
FLOOR(EXTRACT(EPOCH FROM created_at))::bigint \
FROM torrents \
WHERE ctid >= ('(' || $1::bigint || ',1)')::tid";

const SQL_KEYSET_INITIAL: &str = "\
SELECT info_hash, name, size, private, files_status::text, files_count, \
FLOOR(EXTRACT(EPOCH FROM created_at))::bigint \
FROM torrents \
ORDER BY info_hash \
LIMIT $1::bigint";

const SQL_KEYSET_AFTER: &str = "\
SELECT info_hash, name, size, private, files_status::text, files_count, \
FLOOR(EXTRACT(EPOCH FROM created_at))::bigint \
FROM torrents \
WHERE info_hash > $1::bytea \
ORDER BY info_hash \
LIMIT $2::bigint";

const SQL_FILES_BY_HASH: &str = "\
SELECT info_hash, path, size \
FROM torrent_files \
WHERE info_hash = ANY($1::bytea[])";

const SQL_SOURCES_BY_HASH: &str = "\
SELECT info_hash, seeders, leechers, \
FLOOR(EXTRACT(EPOCH FROM published_at))::bigint, \
FLOOR(EXTRACT(EPOCH FROM created_at))::bigint \
FROM torrents_torrent_sources \
WHERE info_hash = ANY($1::bytea[])";

/// Contiguous physical heap page range `[start, end_exclusive)` for PostgreSQL `ctid` scanning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CtidPageRange {
    /// Inclusive starting 0-based PostgreSQL `BlockNumber`.
    pub start: u32,
    /// Exclusive ending 0-based `BlockNumber`, or `None` for an open-ended final chunk.
    pub end_exclusive: Option<u32>,
}

/// Plans sequential physical heap page chunks from `start_page` across `total_pages`.
///
/// - If `start_page >= total_pages` (including `total_pages == 0`), emits a single open-ended
///   chunk `[start_page, +inf)` so newly appended or un-analyzed rows are still checked once.
/// - Never emits `end_exclusive >= total_pages` or `end_exclusive == Some(u32::MAX)` (always
///   uses an open upper bound on the final chunk).
#[must_use]
pub fn plan_ctid_ranges(
    start_page: u32,
    total_pages: u32,
    chunk_size: NonZeroU32,
) -> Vec<CtidPageRange> {
    if start_page >= total_pages {
        return vec![CtidPageRange {
            start: start_page,
            end_exclusive: None,
        }];
    }

    let step = chunk_size.get();
    let mut ranges = Vec::new();
    let mut page = start_page;

    while page < total_pages {
        match page.checked_add(step) {
            Some(next) if next < total_pages && next < u32::MAX => {
                ranges.push(CtidPageRange {
                    start: page,
                    end_exclusive: Some(next),
                });
                page = next;
            }
            _ => {
                ranges.push(CtidPageRange {
                    start: page,
                    end_exclusive: None,
                });
                break;
            }
        }
    }

    ranges
}

/// Resolves [`RequestedStrategy`] into a concrete [`ExecutionPlan`] given `server_version_num`.
///
/// # Errors
///
/// Returns [`ImportError::CtidRequiresPg14`] if `server_version_num < 140_000` and either
/// `--strategy ctid` or `--strategy auto` with `--resume-from-page` was requested.
pub fn resolve_execution_plan(
    requested: RequestedStrategy,
    server_version_num: u32,
    page_chunk_size: NonZeroU32,
    files_sub_batch_size: NonZeroUsize,
    keyset_page_size: NonZeroUsize,
) -> Result<ExecutionPlan, ImportError> {
    match requested {
        RequestedStrategy::Ctid { start_page } => {
            if server_version_num < MIN_CTID_PG_VERSION_NUM {
                return Err(ImportError::CtidRequiresPg14 {
                    version_num: server_version_num,
                });
            }
            Ok(ExecutionPlan::Ctid {
                start_page,
                page_chunk_size,
                files_sub_batch_size,
            })
        }
        RequestedStrategy::Keyset { resume_after } => Ok(ExecutionPlan::Keyset {
            resume_after,
            page_size: keyset_page_size,
            files_sub_batch_size,
        }),
        RequestedStrategy::CopyPartitioned {
            resume_after,
            buckets,
        } => Ok(ExecutionPlan::CopyPartitioned {
            resume_after,
            buckets,
        }),
        RequestedStrategy::Auto {
            resume_page,
            resume_hash,
        } => {
            if let Some(hash) = resume_hash {
                return Ok(ExecutionPlan::Keyset {
                    resume_after: Some(hash),
                    page_size: keyset_page_size,
                    files_sub_batch_size,
                });
            }
            if server_version_num < MIN_CTID_PG_VERSION_NUM {
                if resume_page.is_some() {
                    return Err(ImportError::CtidRequiresPg14 {
                        version_num: server_version_num,
                    });
                }
                tracing::warn!(
                    server_version_num,
                    "PostgreSQL < 14 detected; falling back from ctid to keyset pagination (may incur random I/O on HDD)"
                );
                return Ok(ExecutionPlan::Keyset {
                    resume_after: None,
                    page_size: keyset_page_size,
                    files_sub_batch_size,
                });
            }
            Ok(ExecutionPlan::Ctid {
                start_page: resume_page.unwrap_or(0),
                page_chunk_size,
                files_sub_batch_size,
            })
        }
    }
}

/// Rewrites `sslmode=verify-full` → `sslmode=require` and strips `sslrootcert=...` (which
/// `tokio-postgres 0.7` rejects as an unknown option) before handing a DSN to
/// `tokio_postgres::Config::from_str`.
#[must_use]
pub fn rewrite_dsn_sslmode_for_tokio_postgres(dsn: &str) -> String {
    if let Some(after_scheme) = is_uri_dsn_pub(dsn) {
        rewrite_uri_dsn(dsn, after_scheme)
    } else {
        rewrite_kv_dsn(dsn)
    }
}

fn rewrite_uri_dsn(dsn: &str, after_scheme: usize) -> String {
    let rest = &dsn[after_scheme..];
    let authority_end_rel = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority_end = after_scheme + authority_end_rel;
    let tail = &dsn[authority_end..];
    let frag_start = tail.find('#').unwrap_or(tail.len());
    let (before_frag, frag) = tail.split_at(frag_start);

    let Some(q_idx) = before_frag.find('?') else {
        return dsn.to_owned();
    };

    let mut out = String::with_capacity(dsn.len());
    out.push_str(&dsn[..authority_end]);
    out.push_str(&before_frag[..q_idx]);

    let query = &before_frag[q_idx + 1..];
    let mut kept = Vec::new();
    for param in query.split('&') {
        if param.is_empty() {
            continue;
        }
        if let Some((key, val)) = param.split_once('=') {
            if key.eq_ignore_ascii_case("sslrootcert") {
                continue;
            }
            let decoded_val = percent_decode_uri_value(val);
            if key.eq_ignore_ascii_case("sslmode")
                && decoded_val.trim().eq_ignore_ascii_case("verify-full")
            {
                kept.push(format!("{key}=require"));
                continue;
            }
        }
        kept.push(param.to_owned());
    }

    if !kept.is_empty() {
        out.push('?');
        out.push_str(&kept.join("&"));
    }
    out.push_str(frag);
    out
}

fn rewrite_kv_dsn(dsn: &str) -> String {
    let tokens = scan_kv_tokens(dsn);
    let mut out = String::with_capacity(dsn.len());
    let mut cursor = 0;

    for token in tokens {
        let (val_start, val_end) = token.value_span;
        if token.key.eq_ignore_ascii_case("sslrootcert") {
            out.push_str(dsn[cursor..token.key_start].trim_end());
            cursor = val_end;
        } else if token.key.eq_ignore_ascii_case("sslmode")
            && token
                .unescaped_value
                .trim()
                .eq_ignore_ascii_case("verify-full")
        {
            out.push_str(&dsn[cursor..val_start]);
            out.push_str("require");
            cursor = val_end;
        }
    }

    if !out.is_empty() && !dsn[cursor..].is_empty() && !out.ends_with(char::is_whitespace) {
        let rem = dsn[cursor..].trim_start();
        if !rem.is_empty() {
            out.push(' ');
        }
        out.push_str(rem);
    } else {
        out.push_str(&dsn[cursor..]);
    }
    out.trim().to_owned()
}

/// Builds a fail-closed `rustls 0.23` client config backed explicitly by the `ring` crypto
/// provider, validating against either `root_cert_path` PEM certificates or native OS roots.
///
/// # Errors
///
/// Returns [`ImportError::Tls`] if `root_cert_path` cannot be opened/parsed or contains zero valid
/// certificates, or if native root loading yields zero certificates.
pub fn build_rustls_config(
    root_cert_path: Option<&Path>,
) -> Result<rustls::ClientConfig, ImportError> {
    // `ring` is retained intentionally over `aws-lc-rs` so minimal Containerfile builds
    // remain free of C/CMake/Clang/bindgen toolchains.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut root_store = rustls::RootCertStore::empty();

    if let Some(path) = root_cert_path {
        let file = File::open(path).map_err(|err| {
            ImportError::Tls(format!(
                "failed to open PostgreSQL root CA certificate '{}': {err}",
                path.display()
            ))
        })?;
        let mut reader = BufReader::new(file);
        let certs = rustls_pemfile::certs(&mut reader)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| {
                ImportError::Tls(format!(
                    "failed to parse PEM certificates from '{}': {err}",
                    path.display()
                ))
            })?;
        if certs.is_empty() {
            return Err(ImportError::Tls(format!(
                "no PEM certificates found in '{}'",
                path.display()
            )));
        }
        let (added, _) = root_store.add_parsable_certificates(certs);
        if added == 0 {
            return Err(ImportError::Tls(format!(
                "failed to load any valid X.509 certificate from '{}'",
                path.display()
            )));
        }
    } else {
        let native = rustls_native_certs::load_native_certs();
        let (added, _) = root_store.add_parsable_certificates(native.certs);
        if added == 0 {
            let detail = native.errors.first().map_or_else(
                || "no native root certificates found".to_owned(),
                ToString::to_string,
            );
            return Err(ImportError::Tls(format!(
                "failed to load native TLS root certificates: {detail}"
            )));
        }
    }

    rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|err| ImportError::Tls(err.to_string()))?
        .with_root_certificates(root_store)
        .with_no_client_auth()
        .pipe_ok()
}

trait PipeOk: Sized {
    fn pipe_ok<E>(self) -> Result<Self, E> {
        Ok(self)
    }
}

impl<T> PipeOk for T {}

fn decode_files_status(raw: &str) -> Result<BitmagnetFilesStatus, ImportError> {
    BitmagnetFilesStatus::parse_pg_label(raw)
        .ok_or_else(|| ImportError::UnknownFilesStatus(raw.to_owned()))
}

fn decode_torrent_row(row: &Row) -> Result<RawBitmagnetTorrent, ImportError> {
    let status_label: String = row.try_get(4)?;
    let files_status = decode_files_status(&status_label)?;
    Ok(RawBitmagnetTorrent {
        info_hash: row.try_get(0)?,
        name: row.try_get(1)?,
        size: row.try_get(2)?,
        private: row.try_get(3)?,
        files_status,
        files_count: row.try_get(5)?,
        created_at_unix: row.try_get(6)?,
    })
}

fn build_tokio_postgres_config(
    pg_cfg: &PgConnConfig,
) -> Result<tokio_postgres::Config, ImportError> {
    let mut cfg = match pg_cfg.target() {
        PgConnTarget::Dsn(raw_dsn) => {
            let sanitized = rewrite_dsn_sslmode_for_tokio_postgres(raw_dsn.expose_secret());
            tokio_postgres::Config::from_str(&sanitized).map_err(|_| {
                ImportError::InvalidDsn(format!(
                    "failed to parse PostgreSQL DSN ({})",
                    redact_dsn(raw_dsn.expose_secret())
                ))
            })?
        }
        PgConnTarget::Params {
            host,
            port,
            dbname,
            user,
            password,
        } => {
            let mut c = tokio_postgres::Config::new();
            c.host(host).port(port.get()).dbname(dbname).user(user);
            if let Some(pw) = password {
                c.password(pw.expose_secret());
            }
            c
        }
    };

    cfg.ssl_mode(match pg_cfg.ssl_mode() {
        PgSslMode::Disable => tokio_postgres::config::SslMode::Disable,
        PgSslMode::Prefer => tokio_postgres::config::SslMode::Prefer,
        PgSslMode::Require | PgSslMode::VerifyFull => tokio_postgres::config::SslMode::Require,
    });

    Ok(cfg)
}

struct ConnTaskGuard(JoinHandle<()>);

impl Drop for ConnTaskGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Verified, read-only PostgreSQL client handle paired with its `server_version_num`.
pub struct VerifiedPgClient {
    client: Client,
    conn_guard: ConnTaskGuard,
    server_version_num: u32,
}

impl VerifiedPgClient {
    /// Returns the numeric PostgreSQL server version (`SHOW server_version_num`).
    #[must_use]
    pub const fn server_version_num(&self) -> u32 {
        self.server_version_num
    }
}

/// Connects to PostgreSQL with fail-closed TLS/read-only enforcement, parses `server_version_num`,
/// and verifies that the required `bitmagnet` tables exist in `search_path`.
///
/// # Errors
///
/// Returns [`ImportError`] on DSN, TLS, connection, server version parsing, or missing table errors.
pub async fn connect_verified_client(
    pg_cfg: &PgConnConfig,
) -> Result<VerifiedPgClient, ImportError> {
    let pg_config = build_tokio_postgres_config(pg_cfg)?;

    let (client, conn_guard) = match pg_cfg.ssl_mode() {
        PgSslMode::Disable => {
            let (client, connection) = pg_config.connect(NoTls).await?;
            let guard = ConnTaskGuard(tokio::spawn(async move {
                if let Err(err) = connection.await {
                    tracing::warn!(error = %err, "PostgreSQL connection terminated with error");
                }
            }));
            (client, guard)
        }
        PgSslMode::Prefer | PgSslMode::Require | PgSslMode::VerifyFull => {
            let tls_config = build_rustls_config(pg_cfg.ssl_root_cert())?;
            let tls = MakeRustlsConnect::new(tls_config);
            let (client, connection) = pg_config.connect(tls).await?;
            let guard = ConnTaskGuard(tokio::spawn(async move {
                if let Err(err) = connection.await {
                    tracing::warn!(error = %err, "PostgreSQL TLS connection terminated with error");
                }
            }));
            (client, guard)
        }
    };

    client
        .batch_execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
        .await?;

    let version_row = client.query_one("SHOW server_version_num", &[]).await?;
    let version_str: String = version_row.try_get(0)?;
    let server_version_num: u32 = version_str.trim().parse().map_err(|_| {
        ImportError::InvalidServerResponse(format!(
            "unexpected server_version_num format from PostgreSQL: {version_str:?}"
        ))
    })?;

    verify_bitmagnet_tables(&client).await?;

    Ok(VerifiedPgClient {
        client,
        conn_guard,
        server_version_num,
    })
}

struct CtidScanState {
    ranges: VecDeque<CtidPageRange>,
    files_sub_batch_size: usize,
    buffered_torrents: VecDeque<RawBitmagnetTorrent>,
    buffered_end_exclusive: Option<u32>,
}

struct KeysetScanState {
    last_raw_hash: Option<Vec<u8>>,
    page_size: usize,
    files_sub_batch_size: usize,
    buffered_torrents: VecDeque<RawBitmagnetTorrent>,
    buffered_boundary_hash: Option<InfoHashV1>,
    exhausted: bool,
}

enum ScanState {
    Ctid(CtidScanState),
    Keyset(KeysetScanState),
}

/// Live read-only PostgreSQL [`BitmagnetSource`] streaming `torrents`, `torrent_files`, and
/// `torrents_torrent_sources` in constant bounded memory.
pub struct PostgresBitmagnetSource {
    client: Client,
    _conn_guard: ConnTaskGuard,
    skip_sources: bool,
    state: ScanState,
}

impl PostgresBitmagnetSource {
    /// Connects to PostgreSQL with fail-closed TLS/read-only enforcement, validates server version
    /// and bitmagnet schema tables, and plans the scan strategy **before** opening `TorrentStore`.
    ///
    /// # Errors
    ///
    /// Returns [`ImportError`] on connection/TLS failure, missing required bitmagnet tables,
    /// `ctid` requested on PostgreSQL `< 14`, or SQL query failure.
    pub async fn connect(
        pg_cfg: &PgConnConfig,
        validated: &ValidatedCli,
    ) -> Result<(Self, ExecutionPlan, u32), ImportError> {
        let verified = connect_verified_client(pg_cfg).await?;
        let cli = validated.cli();
        let server_version_num = verified.server_version_num();
        let plan = resolve_execution_plan(
            validated.requested_strategy(),
            server_version_num,
            cli.page_chunk_size,
            cli.files_sub_batch_size,
            cli.keyset_page_size,
        )?;
        let source = Self::from_connected(verified, plan, cli.skip_sources).await?;
        Ok((source, plan, server_version_num))
    }

    /// Initializes a [`PostgresBitmagnetSource`] from an already-verified PostgreSQL client and
    /// resolved `Ctid` / `Keyset` [`ExecutionPlan`].
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Usage`] if `plan` is [`ExecutionPlan::CopyPartitioned`], or
    /// [`ImportError::Postgres`] if querying `pg_relation_size('torrents')` fails.
    pub async fn from_connected(
        verified: VerifiedPgClient,
        plan: ExecutionPlan,
        skip_sources: bool,
    ) -> Result<Self, ImportError> {
        let client = verified.client;
        let conn_guard = verified.conn_guard;

        let state = match plan {
            ExecutionPlan::Ctid {
                start_page,
                page_chunk_size,
                files_sub_batch_size,
            } => {
                let pages_row = client
                    .query_one(
                        "SELECT (pg_relation_size('torrents') / current_setting('block_size')::bigint)::bigint",
                        &[],
                    )
                    .await?;
                let raw_pages: i64 = pages_row.try_get(0)?;
                let total_pages = u32::try_from(raw_pages.max(0)).unwrap_or(u32::MAX);
                let ranges = plan_ctid_ranges(start_page, total_pages, page_chunk_size);
                ScanState::Ctid(CtidScanState {
                    ranges: VecDeque::from(ranges),
                    files_sub_batch_size: files_sub_batch_size.get(),
                    buffered_torrents: VecDeque::new(),
                    buffered_end_exclusive: None,
                })
            }
            ExecutionPlan::Keyset {
                resume_after,
                page_size,
                files_sub_batch_size,
            } => ScanState::Keyset(KeysetScanState {
                last_raw_hash: resume_after.map(|h| h.as_bytes().to_vec()),
                page_size: page_size.get(),
                files_sub_batch_size: files_sub_batch_size.get(),
                buffered_torrents: VecDeque::new(),
                buffered_boundary_hash: None,
                exhausted: false,
            }),
            ExecutionPlan::CopyPartitioned { .. } => {
                return Err(ImportError::Usage(
                    "CopyPartitioned plan must use CopyPartitionedSource".to_owned(),
                ));
            }
        };

        Ok(Self {
            client,
            _conn_guard: conn_guard,
            skip_sources,
            state,
        })
    }
}

async fn verify_bitmagnet_tables(client: &Client) -> Result<(), ImportError> {
    let row = client
        .query_one(
            "SELECT to_regclass('torrents')::text, \
                    to_regclass('torrent_files')::text, \
                    to_regclass('torrents_torrent_sources')::text",
            &[],
        )
        .await?;

    for (idx, table) in [
        (0, "torrents"),
        (1, "torrent_files"),
        (2, "torrents_torrent_sources"),
    ] {
        let reg: Option<String> = row.try_get(idx)?;
        if reg.is_none() {
            return Err(ImportError::MissingBitmagnetTable { table });
        }
    }
    Ok(())
}

async fn hydrate_sub_batch(
    client: &Client,
    torrents: Vec<RawBitmagnetTorrent>,
    skip_sources: bool,
) -> Result<Vec<RawBitmagnetBundle>, ImportError> {
    let file_hashes: Vec<&[u8]> = torrents
        .iter()
        .filter(|t| {
            t.info_hash.len() == 20
                && matches!(
                    t.files_status,
                    BitmagnetFilesStatus::Multi | BitmagnetFilesStatus::OverThreshold
                )
        })
        .map(|t| t.info_hash.as_slice())
        .collect();

    let source_hashes: Vec<&[u8]> = if skip_sources {
        Vec::new()
    } else {
        torrents
            .iter()
            .filter(|t| t.info_hash.len() == 20)
            .map(|t| t.info_hash.as_slice())
            .collect()
    };

    let mut files_by_hash: HashMap<Vec<u8>, Vec<RawBitmagnetFile>> = HashMap::new();
    if !file_hashes.is_empty() {
        let rows = client.query(SQL_FILES_BY_HASH, &[&file_hashes]).await?;
        for row in rows {
            let hash: Vec<u8> = row.try_get(0)?;
            let file = RawBitmagnetFile {
                path: row.try_get(1)?,
                size: row.try_get(2)?,
            };
            files_by_hash.entry(hash).or_default().push(file);
        }
    }

    let mut sources_by_hash: HashMap<Vec<u8>, Vec<RawBitmagnetSource>> = HashMap::new();
    if !source_hashes.is_empty() {
        let rows = client.query(SQL_SOURCES_BY_HASH, &[&source_hashes]).await?;
        for row in rows {
            let hash: Vec<u8> = row.try_get(0)?;
            let src = RawBitmagnetSource {
                seeders: row.try_get(1)?,
                leechers: row.try_get(2)?,
                published_at_unix: row.try_get(3)?,
                created_at_unix: row.try_get(4)?,
            };
            sources_by_hash.entry(hash).or_default().push(src);
        }
    }

    let bundles = torrents
        .into_iter()
        .map(|torrent| {
            let files = files_by_hash
                .get(&torrent.info_hash)
                .cloned()
                .unwrap_or_default();
            let sources = sources_by_hash
                .get(&torrent.info_hash)
                .cloned()
                .unwrap_or_default();
            RawBitmagnetBundle {
                torrent,
                files,
                sources,
            }
        })
        .collect();

    Ok(bundles)
}

fn pop_sub_batch(
    buf: &mut VecDeque<RawBitmagnetTorrent>,
    sub_batch_size: usize,
) -> Vec<RawBitmagnetTorrent> {
    let take = buf.len().min(sub_batch_size);
    buf.drain(..take).collect()
}

async fn next_ctid_batch(
    client: &Client,
    skip_sources: bool,
    ctid: &mut CtidScanState,
) -> Result<Option<SourceBatch>, ImportError> {
    loop {
        if !ctid.buffered_torrents.is_empty() {
            let slice = pop_sub_batch(&mut ctid.buffered_torrents, ctid.files_sub_batch_size);
            let is_final = ctid.buffered_torrents.is_empty();
            let committed_boundary = if is_final {
                ctid.buffered_end_exclusive
                    .take()
                    .map(ImportCursor::CtidPage)
            } else {
                None
            };
            let items = hydrate_sub_batch(client, slice, skip_sources).await?;
            return Ok(Some(SourceBatch::raw(items, committed_boundary)));
        }

        let Some(range) = ctid.ranges.pop_front() else {
            return Ok(None);
        };

        let start_i64 = i64::from(range.start);
        let rows = if let Some(end) = range.end_exclusive {
            let end_i64 = i64::from(end);
            client
                .query(SQL_CTID_BOUNDED, &[&start_i64, &end_i64])
                .await?
        } else {
            client.query(SQL_CTID_OPEN_END, &[&start_i64]).await?
        };

        if rows.is_empty() {
            return Ok(Some(SourceBatch::raw(
                Vec::new(),
                range.end_exclusive.map(ImportCursor::CtidPage),
            )));
        }

        ctid.buffered_torrents.reserve(rows.len());
        for row in &rows {
            ctid.buffered_torrents.push_back(decode_torrent_row(row)?);
        }
        ctid.buffered_end_exclusive = range.end_exclusive;
    }
}

async fn next_keyset_batch(
    client: &Client,
    skip_sources: bool,
    keyset: &mut KeysetScanState,
) -> Result<Option<SourceBatch>, ImportError> {
    loop {
        if !keyset.buffered_torrents.is_empty() {
            let slice = pop_sub_batch(&mut keyset.buffered_torrents, keyset.files_sub_batch_size);
            let is_final = keyset.buffered_torrents.is_empty();
            let committed_boundary = if is_final {
                keyset
                    .buffered_boundary_hash
                    .take()
                    .map(ImportCursor::InfoHash)
            } else {
                None
            };
            let items = hydrate_sub_batch(client, slice, skip_sources).await?;
            return Ok(Some(SourceBatch::raw(items, committed_boundary)));
        }

        if keyset.exhausted {
            return Ok(None);
        }

        let limit_i64 = i64::try_from(keyset.page_size).unwrap_or(i64::MAX);
        let rows = if let Some(prev) = keyset.last_raw_hash.as_deref() {
            client.query(SQL_KEYSET_AFTER, &[&prev, &limit_i64]).await?
        } else {
            client.query(SQL_KEYSET_INITIAL, &[&limit_i64]).await?
        };

        if rows.is_empty() {
            keyset.exhausted = true;
            return Ok(None);
        }

        if rows.len() < keyset.page_size {
            keyset.exhausted = true;
        }

        keyset.buffered_torrents.reserve(rows.len());
        for row in &rows {
            keyset.buffered_torrents.push_back(decode_torrent_row(row)?);
        }
        if let Some(last) = keyset.buffered_torrents.back() {
            keyset.last_raw_hash = Some(last.info_hash.clone());
            keyset.buffered_boundary_hash = InfoHashV1::try_from(last.info_hash.as_slice()).ok();
        }
    }
}

impl BitmagnetSource for PostgresBitmagnetSource {
    fn next_batch(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<SourceBatch>, ImportError>> + Send + '_>> {
        Box::pin(async move {
            match &mut self.state {
                ScanState::Ctid(ctid) => {
                    next_ctid_batch(&self.client, self.skip_sources, ctid).await
                }
                ScanState::Keyset(keyset) => {
                    next_keyset_batch(&self.client, self.skip_sources, keyset).await
                }
            }
        })
    }
}

/// Builds session-local `SET LOCAL` statements disabling random-I/O scan plans for `COPY`,
/// gating `SET LOCAL jit = off` on PostgreSQL `>= 11` (`server_version_num >= 110_000`).
#[must_use]
pub fn build_copy_session_settings(server_version_num: u32) -> Vec<&'static str> {
    let mut stmts = vec![
        "SET LOCAL enable_indexscan = off",
        "SET LOCAL enable_indexonlyscan = off",
        "SET LOCAL enable_bitmapscan = off",
    ];
    if server_version_num >= 110_000 {
        stmts.push("SET LOCAL jit = off");
    }
    stmts
}

/// Builds the `COPY (...) TO STDOUT (FORMAT binary)` SQL statement for `torrents`, formatting
/// any optional `WHERE info_hash > decode('<40-hex>', 'hex')` strictly from validated [`InfoHashV1`].
#[must_use]
pub fn sql_copy_torrents(resume_after: Option<InfoHashV1>) -> String {
    match resume_after {
        None => "COPY (SELECT info_hash, name, size, private, files_status::text, files_count, FLOOR(EXTRACT(EPOCH FROM created_at))::bigint FROM torrents) TO STDOUT (FORMAT binary)".to_owned(),
        Some(bound) => format!(
            "COPY (SELECT info_hash, name, size, private, files_status::text, files_count, FLOOR(EXTRACT(EPOCH FROM created_at))::bigint FROM torrents WHERE info_hash > decode('{bound}', 'hex')) TO STDOUT (FORMAT binary)"
        ),
    }
}

/// Builds the `COPY (...) TO STDOUT (FORMAT binary)` SQL statement for `torrents_torrent_sources`.
#[must_use]
pub fn sql_copy_sources(resume_after: Option<InfoHashV1>) -> String {
    match resume_after {
        None => "COPY (SELECT info_hash, seeders, leechers, FLOOR(EXTRACT(EPOCH FROM published_at))::bigint, FLOOR(EXTRACT(EPOCH FROM created_at))::bigint FROM torrents_torrent_sources) TO STDOUT (FORMAT binary)".to_owned(),
        Some(bound) => format!(
            "COPY (SELECT info_hash, seeders, leechers, FLOOR(EXTRACT(EPOCH FROM published_at))::bigint, FLOOR(EXTRACT(EPOCH FROM created_at))::bigint FROM torrents_torrent_sources WHERE info_hash > decode('{bound}', 'hex')) TO STDOUT (FORMAT binary)"
        ),
    }
}

/// Builds the `COPY (...) TO STDOUT (FORMAT binary)` SQL statement for `torrent_files`.
#[must_use]
pub fn sql_copy_files(resume_after: Option<InfoHashV1>) -> String {
    match resume_after {
        None => "COPY (SELECT info_hash, path, size FROM torrent_files) TO STDOUT (FORMAT binary)"
            .to_owned(),
        Some(bound) => format!(
            "COPY (SELECT info_hash, path, size FROM torrent_files WHERE info_hash > decode('{bound}', 'hex')) TO STDOUT (FORMAT binary)"
        ),
    }
}

struct CopySpillConfig {
    client: Client,
    conn_guard: ConnTaskGuard,
    server_version_num: u32,
    temp_dir: PathBuf,
    buckets: CopyBuckets,
    resume_after: Option<InfoHashV1>,
    skip_sources: bool,
    emit_batch_size: NonZeroUsize,
    transform_opts: TransformOptions,
}

enum CopyPartitionedState {
    Spilling(CopySpillConfig),
    Merging(PartitionBucketMerger),
    Transitioning,
    Done,
}

/// Cancel-safe RAII [`BitmagnetSource`] executing 3 sequential `COPY (FORMAT binary)` passes
/// into `K` disk spill buckets inside one `REPEATABLE READ READ ONLY` snapshot, then merging one
/// bucket at a time via `spawn_blocking` in strictly ascending `info_hash` order.
pub struct CopyPartitionedSource {
    state: CopyPartitionedState,
}

impl CopyPartitionedSource {
    /// Constructs a [`CopyPartitionedSource`] from an already-verified PostgreSQL client.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn from_connected(
        verified: VerifiedPgClient,
        temp_dir: PathBuf,
        buckets: CopyBuckets,
        resume_after: Option<InfoHashV1>,
        skip_sources: bool,
        emit_batch_size: NonZeroUsize,
        transform_opts: TransformOptions,
    ) -> Self {
        Self {
            state: CopyPartitionedState::Spilling(CopySpillConfig {
                client: verified.client,
                conn_guard: verified.conn_guard,
                server_version_num: verified.server_version_num,
                temp_dir,
                buckets,
                resume_after,
                skip_sources,
                emit_batch_size,
                transform_opts,
            }),
        }
    }

    /// Connects to PostgreSQL and initializes a [`CopyPartitionedSource`].
    ///
    /// # Errors
    ///
    /// Returns [`ImportError`] on connection, TLS, or schema verification failure.
    #[allow(clippy::too_many_arguments)]
    pub async fn connect(
        pg_cfg: &PgConnConfig,
        temp_dir: PathBuf,
        buckets: CopyBuckets,
        resume_after: Option<InfoHashV1>,
        skip_sources: bool,
        emit_batch_size: NonZeroUsize,
        transform_opts: TransformOptions,
    ) -> Result<Self, ImportError> {
        let verified = connect_verified_client(pg_cfg).await?;
        Ok(Self::from_connected(
            verified,
            temp_dir,
            buckets,
            resume_after,
            skip_sources,
            emit_batch_size,
            transform_opts,
        ))
    }
}

async fn run_writer_op<F>(
    writer: PartitionSpillWriter,
    op: F,
) -> Result<PartitionSpillWriter, ImportError>
where
    F: FnOnce(&mut PartitionSpillWriter) -> Result<(), ImportError> + Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        let mut w = writer;
        op(&mut w)?;
        Ok::<_, ImportError>(w)
    })
    .await?
}

async fn execute_copy_spill(cfg: CopySpillConfig) -> Result<PartitionBucketMerger, ImportError> {
    let CopySpillConfig {
        client,
        conn_guard,
        server_version_num,
        temp_dir,
        buckets,
        resume_after,
        skip_sources,
        emit_batch_size,
        transform_opts,
    } = cfg;

    client
        .batch_execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    for stmt in build_copy_session_settings(server_version_num) {
        client.batch_execute(stmt).await?;
    }

    let mut writer = tokio::task::spawn_blocking(move || {
        PartitionSpillWriter::new(&temp_dir, buckets, skip_sources, resume_after)
    })
    .await??;

    // Pass 1: torrents
    writer = run_writer_op(writer, PartitionSpillWriter::start_torrents_pass).await?;
    writer = stream_copy_pass(
        &client,
        &sql_copy_torrents(resume_after),
        7,
        writer,
        |w, dec, chunk| {
            dec.feed(chunk, |tup| {
                let row = decode_torrent_tuple(tup)?;
                w.write_torrent(&row)
            })
        },
    )
    .await?;
    writer = run_writer_op(writer, PartitionSpillWriter::finish_torrents_pass).await?;

    // Pass 2: sources (omitted completely when --skip-sources is active)
    if !skip_sources {
        writer = run_writer_op(writer, PartitionSpillWriter::start_sources_pass).await?;
        writer = stream_copy_pass(
            &client,
            &sql_copy_sources(resume_after),
            5,
            writer,
            |w, dec, chunk| {
                dec.feed(chunk, |tup| {
                    let (hash, src) = decode_source_tuple(tup)?;
                    w.write_source(hash, &src)
                })
            },
        )
        .await?;
        writer = run_writer_op(writer, PartitionSpillWriter::finish_sources_pass).await?;
    }

    // Pass 3: files
    writer = run_writer_op(writer, PartitionSpillWriter::start_files_pass).await?;
    writer = stream_copy_pass(
        &client,
        &sql_copy_files(resume_after),
        3,
        writer,
        |w, dec, chunk| {
            dec.feed(chunk, |tup| {
                let (hash, path, size) = decode_file_tuple(tup)?;
                w.write_file(hash, path, size)
            })
        },
    )
    .await?;

    let spill = tokio::task::spawn_blocking(move || {
        writer.finish_files_pass()?;
        writer.into_spill()
    })
    .await??;

    client.batch_execute("COMMIT").await?;
    drop(client);
    drop(conn_guard);

    Ok(PartitionBucketMerger::new(
        spill,
        emit_batch_size,
        transform_opts,
    ))
}

async fn stream_copy_pass<F>(
    client: &Client,
    sql: &str,
    expected_fields: usize,
    mut writer: PartitionSpillWriter,
    mut handle_chunk: F,
) -> Result<PartitionSpillWriter, ImportError>
where
    F: FnMut(&mut PartitionSpillWriter, &mut PgCopyBinaryDecoder, &[u8]) -> Result<(), ImportError>
        + Send
        + 'static,
{
    const CHUNK_COALESCE_BYTES: usize = 512 * 1024;

    let stream = client.copy_out(sql).await?;
    futures_util::pin_mut!(stream);
    let mut decoder = PgCopyBinaryDecoder::with_expected_fields(expected_fields);
    let mut pending_chunks = Vec::new();
    let mut pending_bytes = 0_usize;

    while let Some(chunk) = stream.try_next().await? {
        pending_bytes += chunk.len();
        pending_chunks.push(chunk);
        if pending_bytes >= CHUNK_COALESCE_BYTES {
            let batch = std::mem::take(&mut pending_chunks);
            pending_bytes = 0;
            let (w, d, f, res) = tokio::task::spawn_blocking(move || {
                let mut w = writer;
                let mut d = decoder;
                let mut f = handle_chunk;
                let mut res = Ok(());
                for bytes in &batch {
                    if let Err(err) = f(&mut w, &mut d, bytes) {
                        res = Err(err);
                        break;
                    }
                }
                (w, d, f, res)
            })
            .await?;
            writer = w;
            decoder = d;
            handle_chunk = f;
            res?;
        }
    }

    if !pending_chunks.is_empty() {
        let (w, d, _f, res) = tokio::task::spawn_blocking(move || {
            let mut w = writer;
            let mut d = decoder;
            let mut f = handle_chunk;
            let mut res = Ok(());
            for bytes in &pending_chunks {
                if let Err(err) = f(&mut w, &mut d, bytes) {
                    res = Err(err);
                    break;
                }
            }
            (w, d, f, res)
        })
        .await?;
        writer = w;
        decoder = d;
        res?;
    }

    decoder.finish()?;
    Ok(writer)
}

impl BitmagnetSource for CopyPartitionedSource {
    fn next_batch(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<SourceBatch>, ImportError>> + Send + '_>> {
        Box::pin(async move {
            loop {
                let prev = std::mem::replace(&mut self.state, CopyPartitionedState::Transitioning);
                match prev {
                    CopyPartitionedState::Done | CopyPartitionedState::Transitioning => {
                        self.state = CopyPartitionedState::Done;
                        return Ok(None);
                    }
                    CopyPartitionedState::Spilling(cfg) => {
                        let merger = execute_copy_spill(cfg).await?;
                        self.state = CopyPartitionedState::Merging(merger);
                    }
                    CopyPartitionedState::Merging(mut merger) => {
                        let (merger, chunk_res) = tokio::task::spawn_blocking(move || {
                            let res = merger.next_chunk();
                            (merger, res)
                        })
                        .await?;
                        match chunk_res? {
                            None => {
                                self.state = CopyPartitionedState::Done;
                                return Ok(None);
                            }
                            Some((bundles, boundary)) => {
                                self.state = CopyPartitionedState::Merging(merger);
                                return Ok(Some(SourceBatch::accumulated(
                                    bundles,
                                    boundary.map(ImportCursor::InfoHash),
                                )));
                            }
                        }
                    }
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::sync::Arc;

    use bt_config::load_from_str;
    use bt_store::TorrentStore;
    use tempfile::{NamedTempFile, TempDir};
    use tokio::sync::watch;

    use super::*;
    use crate::cli::Cli;
    use crate::importer::{ImportRunOptions, LiveImportSink, run_import};
    use crate::pg_config::resolve_pg_config;
    use crate::transform::TransformOptions;
    use clap::Parser as _;

    #[test]
    fn ctid_planner_boundaries() {
        let chunk = NonZeroU32::new(512).unwrap();

        // total_pages = 0 -> single open-ended chunk [0, None)
        assert_eq!(
            plan_ctid_ranges(0, 0, chunk),
            vec![CtidPageRange {
                start: 0,
                end_exclusive: None,
            }]
        );

        // total_pages = 1 -> single open-ended chunk
        assert_eq!(
            plan_ctid_ranges(0, 1, chunk),
            vec![CtidPageRange {
                start: 0,
                end_exclusive: None,
            }]
        );

        // chunk - 1 (511) and exact chunk (512) -> single open-ended chunk
        assert_eq!(
            plan_ctid_ranges(0, 511, chunk),
            vec![CtidPageRange {
                start: 0,
                end_exclusive: None,
            }]
        );
        assert_eq!(
            plan_ctid_ranges(0, 512, chunk),
            vec![CtidPageRange {
                start: 0,
                end_exclusive: None,
            }]
        );

        // chunk + 1 (513) -> [0, 512) then [512, None)
        assert_eq!(
            plan_ctid_ranges(0, 513, chunk),
            vec![
                CtidPageRange {
                    start: 0,
                    end_exclusive: Some(512),
                },
                CtidPageRange {
                    start: 512,
                    end_exclusive: None,
                },
            ]
        );

        // resume_from_page >= total_pages (100 & 150 on 100 pages) -> 1 open-ended chunk
        assert_eq!(
            plan_ctid_ranges(100, 100, chunk),
            vec![CtidPageRange {
                start: 100,
                end_exclusive: None,
            }]
        );
        assert_eq!(
            plan_ctid_ranges(150, 100, chunk),
            vec![CtidPageRange {
                start: 150,
                end_exclusive: None,
            }]
        );

        // Near u32::MAX -> open upper bound, NEVER emits u32::MAX or overflows 2^32
        let near_max = u32::MAX - 10;
        assert_eq!(
            plan_ctid_ranges(near_max, u32::MAX, chunk),
            vec![CtidPageRange {
                start: near_max,
                end_exclusive: None,
            }]
        );
        assert_eq!(
            plan_ctid_ranges(near_max, u32::MAX, NonZeroU32::new(10).unwrap()),
            vec![CtidPageRange {
                start: near_max,
                end_exclusive: None,
            }]
        );

        // SQL queries use parenthesized tid literals.
        assert!(SQL_CTID_BOUNDED.contains("('(' || $1::bigint || ',1)')::tid"));
        assert!(SQL_CTID_BOUNDED.contains("('(' || $2::bigint || ',1)')::tid"));
        assert!(SQL_CTID_OPEN_END.contains("('(' || $1::bigint || ',1)')::tid"));
    }

    #[test]
    fn resolve_execution_plan_enforces_pg14_and_strategy_precedence() {
        let chunk = NonZeroU32::new(512).unwrap();
        let sub = NonZeroUsize::new(2_000).unwrap();
        let keyset = NonZeroUsize::new(2_000).unwrap();
        let hash = InfoHashV1::new([0xaa; 20]);

        // PG 139999 + --strategy ctid -> CtidRequiresPg14
        let err_ctid = resolve_execution_plan(
            RequestedStrategy::Ctid { start_page: 0 },
            139_999,
            chunk,
            sub,
            keyset,
        )
        .unwrap_err();
        assert!(matches!(
            err_ctid,
            ImportError::CtidRequiresPg14 {
                version_num: 139_999
            }
        ));

        // PG 139999 + --strategy auto + --resume-from-page 10 -> CtidRequiresPg14 (never silent ignore!)
        let err_auto_page = resolve_execution_plan(
            RequestedStrategy::Auto {
                resume_page: Some(10),
                resume_hash: None,
            },
            139_999,
            chunk,
            sub,
            keyset,
        )
        .unwrap_err();
        assert!(matches!(
            err_auto_page,
            ImportError::CtidRequiresPg14 {
                version_num: 139_999
            }
        ));

        // PG 139999 + --strategy auto (no page resume) -> Keyset
        let plan_pg13 = resolve_execution_plan(
            RequestedStrategy::Auto {
                resume_page: None,
                resume_hash: None,
            },
            139_999,
            chunk,
            sub,
            keyset,
        )
        .expect("PG 13 auto falls back to keyset");
        assert_eq!(
            plan_pg13,
            ExecutionPlan::Keyset {
                resume_after: None,
                page_size: keyset,
                files_sub_batch_size: sub,
            }
        );

        // PG 160000 + --strategy auto + --resume-from-hash -> Keyset
        let plan_pg16_hash = resolve_execution_plan(
            RequestedStrategy::Auto {
                resume_page: None,
                resume_hash: Some(hash),
            },
            160_000,
            chunk,
            sub,
            keyset,
        )
        .expect("PG 16 with resume hash selects keyset");
        assert_eq!(
            plan_pg16_hash,
            ExecutionPlan::Keyset {
                resume_after: Some(hash),
                page_size: keyset,
                files_sub_batch_size: sub,
            }
        );

        // PG 160000 + --strategy auto + --resume-from-page 42 -> Ctid
        let plan_pg16_page = resolve_execution_plan(
            RequestedStrategy::Auto {
                resume_page: Some(42),
                resume_hash: None,
            },
            160_000,
            chunk,
            sub,
            keyset,
        )
        .expect("PG 16 selects ctid");
        assert_eq!(
            plan_pg16_page,
            ExecutionPlan::Ctid {
                start_page: 42,
                page_chunk_size: chunk,
                files_sub_batch_size: sub,
            }
        );
    }

    #[test]
    fn resolve_execution_plan_allows_copy_partitioned_on_pg13() {
        let chunk = NonZeroU32::new(512).unwrap();
        let sub = NonZeroUsize::new(2_000).unwrap();
        let keyset = NonZeroUsize::new(2_000).unwrap();
        let hash = InfoHashV1::new([0xaa; 20]);
        let buckets = CopyBuckets::new(64).unwrap();

        let plan_copy_pg13 = resolve_execution_plan(
            RequestedStrategy::CopyPartitioned {
                resume_after: Some(hash),
                buckets,
            },
            130_000,
            chunk,
            sub,
            keyset,
        )
        .expect("CopyPartitioned allowed on PG < 14");
        assert_eq!(
            plan_copy_pg13,
            ExecutionPlan::CopyPartitioned {
                resume_after: Some(hash),
                buckets,
            }
        );
    }

    #[test]
    fn copy_session_settings_and_sql_builders_gate_jit_and_format_validated_hash() {
        let pg10 = build_copy_session_settings(100_999);
        assert_eq!(
            pg10,
            vec![
                "SET LOCAL enable_indexscan = off",
                "SET LOCAL enable_indexonlyscan = off",
                "SET LOCAL enable_bitmapscan = off",
            ]
        );
        let pg11 = build_copy_session_settings(110_000);
        assert_eq!(
            pg11,
            vec![
                "SET LOCAL enable_indexscan = off",
                "SET LOCAL enable_indexonlyscan = off",
                "SET LOCAL enable_bitmapscan = off",
                "SET LOCAL jit = off",
            ]
        );

        let bound: InfoHashV1 = "146711cda9ebf557f6663ed1d17896c37af994e7".parse().unwrap();
        assert!(!sql_copy_torrents(None).contains("WHERE"));
        assert!(!sql_copy_sources(None).contains("WHERE"));
        assert!(!sql_copy_files(None).contains("WHERE"));

        let expected_pred =
            "WHERE info_hash > decode('146711cda9ebf557f6663ed1d17896c37af994e7', 'hex')";
        assert!(sql_copy_torrents(Some(bound)).contains(expected_pred));
        assert!(sql_copy_sources(Some(bound)).contains(expected_pred));
        assert!(sql_copy_files(Some(bound)).contains(expected_pred));
    }

    #[test]
    fn decode_files_status_rejects_unknown_labels() {
        assert_eq!(
            decode_files_status("multi").unwrap(),
            BitmagnetFilesStatus::Multi
        );
        let err = decode_files_status("weird_future_variant").unwrap_err();
        assert_eq!(err.exit_code_u8(), 1);
        assert!(matches!(err, ImportError::UnknownFilesStatus(_)));
    }

    #[test]
    fn tls_builder_fails_closed_on_missing_or_corrupt_cert_and_dsn_rewrites_cleanly() {
        let missing = Path::new("/nonexistent/btindexer-test-ca-missing.pem");
        let err_missing = build_rustls_config(Some(missing)).unwrap_err();
        assert_eq!(err_missing.exit_code_u8(), 1);
        assert!(matches!(err_missing, ImportError::Tls(_)));

        let mut corrupt = NamedTempFile::new().expect("temp file");
        writeln!(corrupt, "not a pem certificate").expect("write");
        let err_corrupt = build_rustls_config(Some(corrupt.path())).unwrap_err();
        assert_eq!(err_corrupt.exit_code_u8(), 1);
        assert!(matches!(err_corrupt, ImportError::Tls(_)));

        // Rewriting URI & libpq key-value DSNs with verify-full (including %2D) + sslrootcert must parse in tokio_postgres.
        let uri = "postgres://alice:secret@db.local:5432/bitmagnet?sslmode=verify%2Dfull&sslrootcert=%2Ftmp%2Fca.pem";
        let rewritten_uri = rewrite_dsn_sslmode_for_tokio_postgres(uri);
        assert_eq!(
            rewritten_uri,
            "postgres://alice:secret@db.local:5432/bitmagnet?sslmode=require"
        );
        assert!(tokio_postgres::Config::from_str(&rewritten_uri).is_ok());

        let kv = "host=db.local port=5432 dbname=bitmagnet user=alice sslrootcert=/tmp/ca.pem sslmode=verify-full";
        let rewritten_kv = rewrite_dsn_sslmode_for_tokio_postgres(kv);
        assert_eq!(
            rewritten_kv,
            "host=db.local port=5432 dbname=bitmagnet user=alice sslmode=require"
        );
        assert!(tokio_postgres::Config::from_str(&rewritten_kv).is_ok());
    }

    #[test]
    fn malformed_dsn_maps_to_invalid_dsn_exit_2_without_leaking_secret() {
        let secret = "super_secret_pw_xyz";
        let bad_dsn = format!("postgres://alice:{secret}@db.local:badport/bitmagnet");
        let cli = Cli::try_parse_from(["btindexer-import-bitmagnet", "--dsn", &bad_dsn])
            .expect("cli parse");
        let pg_cfg = resolve_pg_config(&cli, &|_| None).expect("pg_config resolves");
        let err = build_tokio_postgres_config(&pg_cfg).unwrap_err();
        assert_eq!(err.exit_code_u8(), 2);
        assert!(matches!(err, ImportError::InvalidDsn(_)));
        let rendered = err.to_string();
        assert!(
            !rendered.contains(secret),
            "error leaked secret: {rendered}"
        );
        assert!(rendered.contains("[REDACTED]"));
    }

    #[tokio::test]
    #[ignore = "requires live bitmagnet PostgreSQL instance via BTINDEXER_TEST_PG_DSN"]
    async fn live_postgres_import_into_temp_store() {
        let dsn =
            std::env::var("BTINDEXER_TEST_PG_DSN").expect("BTINDEXER_TEST_PG_DSN must be set");
        let cli = Cli::try_parse_from([
            "btindexer-import-bitmagnet",
            "--dsn",
            &dsn,
            "--limit",
            "100",
        ])
        .expect("cli parse")
        .validate()
        .expect("cli validate");
        let pg_cfg = resolve_pg_config(cli.cli(), &|k| std::env::var(k).ok()).expect("pg cfg");

        let (mut source, _plan, _ver) = PostgresBitmagnetSource::connect(&pg_cfg, &cli)
            .await
            .expect("connect live PG");

        let dir = TempDir::new().expect("tempdir");
        let storage_cfg = load_from_str(&format!("storage {{ data_dir: {:?} }}", dir.path()))
            .expect("cfg")
            .config
            .storage;
        let (store, _) = TorrentStore::open(&storage_cfg).expect("open store");
        let mut sink = LiveImportSink::new(Arc::new(store));

        let (_tx, mut rx) = watch::channel(false);
        let opts = ImportRunOptions {
            batch_size: NonZeroUsize::new(100).unwrap(),
            limit: cli.cli().limit,
            dry_run: false,
            transform: TransformOptions::default(),
        };
        let report = run_import(&mut source, &mut sink, opts, &mut rx)
            .await
            .expect("live import succeeds");
        assert!(report.scanned_rows <= 100);
    }
}
