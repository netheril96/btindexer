//! Async HTTP/1.1-over-Unix-domain-socket client for `btindexer` API verification.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use http::header::{CACHE_CONTROL, CONNECTION, CONTENT_TYPE, HOST, X_CONTENT_TYPE_OPTIONS};
use http::{HeaderMap, HeaderName, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt as _, Empty, Limited};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::net::UnixStream;
use tokio::task::JoinHandle;

use crate::error::E2eError;

const EXPECTED_CONTENT_TYPE_NDJSON: &str = "application/x-ndjson";
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
const MAX_NDJSON_LINE_BYTES: usize = 4 * 1024 * 1024;

/// Deserialized file entry returned by `/v1/torrents/{hash}` and `/v1/search?include_files=true`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct FileDto {
    pub path: String,
    pub size: u64,
}

/// Deserialized swarm discovery and passive DHT activity metrics.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SwarmStatsDto {
    pub last_seen_at: u64,
    pub discovery_peers: u32,
    pub passive_hits_total: u64,
    pub recent_activity_milli: u32,
}

/// Deserialized torrent record returned by `/v1/torrents/{hash}` and `/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct TorrentDto {
    pub id: u64,
    pub v1_hash: Option<String>,
    pub v2_hash: Option<String>,
    pub magnet: String,
    pub name: String,
    pub total_size: u64,
    pub file_count: u64,
    pub source: Option<String>,
    pub private: bool,
    pub files_truncated: bool,
    pub files_unknown: bool,
    pub discovered_at: u64,
    pub files: Option<Vec<FileDto>>,
    pub stats: Option<SwarmStatsDto>,
}

/// Deserialized JSON error body returned by `btindexer` API handlers.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ApiErrorDto {
    pub error: String,
    pub code: String,
}

/// Deserialized permanent SQLite and derived Fjall store metrics.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct StoreStatsDto {
    pub max_id: u64,
    pub torrent_count: u64,
    pub db_size_bytes: u64,
    pub last_indexed_id: Option<u64>,
    pub derived_locked: bool,
    pub dirty_stats_entries: Option<usize>,
    pub dropped_stats_updates: Option<u64>,
    pub triage_cache_len: Option<usize>,
    pub in_flight_count: Option<usize>,
}

/// Deserialized DHT metrics snapshot (mirrors Plan 03 / Plan 08 `DhtStatsDto`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct DhtStatsDto {
    pub packets_sent: u64,
    pub packets_received: u64,
    pub malformed_dropped: u64,
    pub rate_limited_dropped: u64,
    pub passive_announces_emitted: u64,
    pub passive_announces_dropped: u64,
    pub outbound_timeouts: u64,
    pub bep42_rekeys: u64,
}

/// Deserialized metainfo fetcher metrics snapshot (mirrors Plan 04 / Plan 08 `MetainfoStatsDto`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct MetainfoStatsDto {
    pub tcp_attempts: u64,
    pub utp_attempts: u64,
    pub tcp_success: u64,
    pub utp_success: u64,
    pub rate_limited: u64,
    pub timeouts: u64,
    pub peer_rejects: u64,
    pub hash_mismatches: u64,
    pub invalid_metainfo: u64,
}

/// Deserialized crawler pipeline metrics snapshot (mirrors Plan 07 / Plan 08 `CrawlerStatsDto`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct CrawlerStatsDto {
    pub bootstrap_runs: u64,
    pub bootstrap_errors: u64,
    pub discovered_nodes_dropped: u64,
    pub samples_received: u64,
    pub passive_announces_received: u64,
    pub triaged_new: u64,
    pub triaged_known: u64,
    pub triaged_skipped: u64,
    pub triage_errors: u64,
    pub get_peers_ok: u64,
    pub get_peers_empty: u64,
    pub metadata_fetched: u64,
    pub metadata_failed: u64,
    pub metadata_rate_limited: u64,
    pub filter_rejected_private: u64,
    pub filter_rejected_name_short: u64,
    pub filter_rejected_size_small: u64,
    pub invalid_record_errors: u64,
    pub torrents_persisted: u64,
    pub persist_errors: u64,
    pub failed_batch_errors: u64,
    pub banned_batch_errors: u64,
    pub stats_flushed: u64,
    pub stats_flush_errors: u64,
    pub wal_checkpoint_errors: u64,
}

/// Deserialized Tantivy search index metrics (mirrors Plan 19 `SearchIndexStatsDto`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct SearchIndexStatsDto {
    pub last_indexed_id: u64,
    pub lag_rows: u64,
    pub docs: u64,
    pub segments: u64,
    pub disk_bytes: u64,
    pub commits_total: Option<u64>,
    pub docs_indexed_total: Option<u64>,
    pub last_commit_duration_ms: Option<u64>,
    pub catching_up: Option<bool>,
}

/// Deserialized `GET /v1/stats` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct StatsDto {
    pub mode: String,
    pub store: StoreStatsDto,
    pub search_index: Option<SearchIndexStatsDto>,
    pub dht: Option<DhtStatsDto>,
    pub metainfo: Option<MetainfoStatsDto>,
    pub crawler: Option<CrawlerStatsDto>,
}

/// Deserialized `GET /healthz` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct HealthDto {
    pub status: String,
}

/// Async HTTP/1.1 client speaking to `btindexer` over a host-mounted Unix domain socket.
#[derive(Debug, Clone)]
pub struct UdsApiClient {
    socket_path: PathBuf,
}

impl UdsApiClient {
    /// Creates a client targeting the Unix domain socket at `socket_path`.
    #[must_use]
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
        }
    }

    /// Returns the configured Unix socket path.
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Queries `GET /healthz`, verifying `200 OK` and mandatory security headers.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::Io`] on socket connect failure or [`E2eError::Http`] on non-200 status,
    /// missing security headers, or invalid JSON.
    pub async fn healthz(&self) -> Result<HealthDto, E2eError> {
        let (status, headers, body) = self.get_raw("/healthz").await?;
        verify_security_headers(&headers)?;
        if status != StatusCode::OK {
            return Err(E2eError::Http(format!(
                "GET /healthz returned unexpected status {status}: {}",
                String::from_utf8_lossy(&body)
            )));
        }
        serde_json::from_slice(&body)
            .map_err(|err| E2eError::Http(format!("invalid /healthz JSON: {err}")))
    }

    /// Queries `GET /v1/stats`, verifying `200 OK` and mandatory security headers.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::Io`] on socket connect failure or [`E2eError::Http`] on non-200 status,
    /// missing security headers, or invalid JSON.
    pub async fn stats(&self) -> Result<StatsDto, E2eError> {
        let (status, headers, body) = self.get_raw("/v1/stats").await?;
        verify_security_headers(&headers)?;
        if status != StatusCode::OK {
            return Err(E2eError::Http(format!(
                "GET /v1/stats returned unexpected status {status}: {}",
                String::from_utf8_lossy(&body)
            )));
        }
        serde_json::from_slice(&body)
            .map_err(|err| E2eError::Http(format!("invalid /v1/stats JSON: {err}")))
    }

    /// Queries `GET /v1/torrents/{hash}`, returning `Ok(Some(...))` on `200`, `Ok(None)` on `404`,
    /// and `Err` on any other status, missing security headers, or invalid JSON.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::Io`] on socket connect failure or [`E2eError::Http`] on protocol/status errors.
    pub async fn lookup_torrent(&self, hash: &str) -> Result<Option<TorrentDto>, E2eError> {
        let mut path = String::with_capacity(80);
        path.push_str("/v1/torrents/");
        percent_encode_query_value(hash, &mut path);
        let (status, headers, body) = self.get_raw(&path).await?;
        verify_security_headers(&headers)?;
        match status {
            StatusCode::OK => serde_json::from_slice(&body)
                .map(Some)
                .map_err(|err| E2eError::Http(format!("invalid torrent JSON from {path}: {err}"))),
            StatusCode::NOT_FOUND => {
                let _: ApiErrorDto = serde_json::from_slice(&body).map_err(|err| {
                    E2eError::Http(format!("invalid 404 error JSON from {path}: {err}"))
                })?;
                Ok(None)
            }
            other => Err(E2eError::Http(format!(
                "GET {path} returned unexpected status {other}: {}",
                String::from_utf8_lossy(&body)
            ))),
        }
    }

    /// Queries `GET /v1/search`, streaming and parsing chunked NDJSON lines incrementally.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::Io`] on socket connect failure or [`E2eError::Http`] on non-200 status,
    /// wrong content type, missing security headers, mid-stream error lines, or malformed NDJSON.
    pub async fn search_ndjson(
        &self,
        query: &str,
        include_files: bool,
        limit: Option<usize>,
    ) -> Result<Vec<TorrentDto>, E2eError> {
        let mut path = String::with_capacity(64);
        path.push_str("/v1/search?q=");
        percent_encode_query_value(query, &mut path);
        let _ = write!(path, "&include_files={include_files}");
        if let Some(limit) = limit {
            let _ = write!(path, "&limit={limit}");
        }

        let (resp, _conn_guard) = self.send_get(&path).await?;
        let status = resp.status();
        verify_security_headers(resp.headers())?;

        if status != StatusCode::OK {
            let err_body = read_bounded_body(resp.into_body()).await?;
            return Err(E2eError::Http(format!(
                "GET {path} returned unexpected status {status}: {}",
                String::from_utf8_lossy(&err_body)
            )));
        }

        let content_type = resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| {
                E2eError::Http("missing Content-Type header on /v1/search".to_owned())
            })?;
        let media_type = content_type.split(';').next().unwrap_or("").trim();
        if !media_type.eq_ignore_ascii_case(EXPECTED_CONTENT_TYPE_NDJSON) {
            return Err(E2eError::Http(format!(
                "expected Content-Type '{EXPECTED_CONTENT_TYPE_NDJSON}', got '{content_type}'"
            )));
        }

        let mut body = resp.into_body();
        let mut line_buf = Vec::new();
        let mut hits = Vec::new();

        while let Some(frame_res) = body.frame().await {
            let frame = frame_res.map_err(|err| {
                E2eError::Http(format!("failed reading /v1/search stream frame: {err}"))
            })?;
            let Ok(data) = frame.into_data() else {
                // Ignore HTTP trailer frames.
                continue;
            };
            consume_ndjson_chunk(data.as_ref(), &mut line_buf, &mut hits)?;
        }

        let trailing = line_buf.trim_ascii();
        if !trailing.is_empty() {
            hits.push(parse_ndjson_line(trailing)?);
        }

        Ok(hits)
    }

    /// Sends a `GET` request over the UDS socket, returning raw status, headers, and body bytes.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::Io`] if connecting to the Unix socket fails, or [`E2eError::Http`] on
    /// request validation, HTTP framing, or body read errors.
    pub async fn get_raw(
        &self,
        path_and_query: &str,
    ) -> Result<(StatusCode, HeaderMap, Vec<u8>), E2eError> {
        let (resp, _conn_guard) = self.send_get(path_and_query).await?;
        let (parts, body) = resp.into_parts();
        let bytes = read_bounded_body(body).await?;
        Ok((parts.status, parts.headers, bytes))
    }

    async fn send_get(
        &self,
        path_and_query: &str,
    ) -> Result<(Response<Incoming>, ConnDriverGuard), E2eError> {
        validate_request_target(path_and_query)?;
        let stream = UnixStream::connect(&self.socket_path).await?;
        let io = TokioIo::new(stream);
        let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
            .await
            .map_err(|err| E2eError::Http(format!("HTTP/1.1 handshake failed: {err}")))?;

        let conn_guard = ConnDriverGuard(Some(tokio::spawn(async move {
            if let Err(err) = conn.await {
                tracing::debug!(error = %err, "UDS HTTP/1.1 connection driver ended");
            }
        })));

        let req = Request::builder()
            .method(Method::GET)
            .uri(path_and_query)
            .header(HOST, "localhost")
            .header(CONNECTION, "close")
            .body(Empty::<&'static [u8]>::new())
            .map_err(|err| E2eError::Http(format!("failed to build HTTP request: {err}")))?;

        let resp = sender
            .send_request(req)
            .await
            .map_err(|err| E2eError::Http(format!("HTTP/1.1 request failed: {err}")))?;
        Ok((resp, conn_guard))
    }
}

struct ConnDriverGuard(Option<JoinHandle<()>>);

impl Drop for ConnDriverGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

async fn read_bounded_body(body: Incoming) -> Result<Vec<u8>, E2eError> {
    let limited = Limited::new(body, MAX_BODY_BYTES);
    let collected = limited
        .collect()
        .await
        .map_err(|err| E2eError::Http(format!("failed reading HTTP response body: {err}")))?;
    Ok(collected.to_bytes().to_vec())
}

fn consume_ndjson_chunk(
    chunk: &[u8],
    line_buf: &mut Vec<u8>,
    hits: &mut Vec<TorrentDto>,
) -> Result<(), E2eError> {
    let mut rest = chunk;
    while let Some(nl_pos) = rest.iter().position(|&b| b == b'\n') {
        let segment = &rest[..nl_pos];
        if line_buf.len().saturating_add(segment.len()) > MAX_NDJSON_LINE_BYTES {
            return Err(E2eError::Http(format!(
                "NDJSON line exceeded maximum {MAX_NDJSON_LINE_BYTES} bytes"
            )));
        }
        if line_buf.is_empty() {
            let trimmed = segment.trim_ascii();
            if !trimmed.is_empty() {
                hits.push(parse_ndjson_line(trimmed)?);
            }
        } else {
            line_buf.extend_from_slice(segment);
            let res = {
                let trimmed = line_buf.trim_ascii();
                if trimmed.is_empty() {
                    Ok(None)
                } else {
                    parse_ndjson_line(trimmed).map(Some)
                }
            };
            line_buf.clear();
            if let Some(dto) = res? {
                hits.push(dto);
            }
        }
        rest = &rest[nl_pos + 1..];
    }

    if !rest.is_empty() {
        if line_buf.len().saturating_add(rest.len()) > MAX_NDJSON_LINE_BYTES {
            return Err(E2eError::Http(format!(
                "NDJSON line exceeded maximum {MAX_NDJSON_LINE_BYTES} bytes"
            )));
        }
        line_buf.extend_from_slice(rest);
    }

    Ok(())
}

/// Verifies that `X-Content-Type-Options: nosniff` and `Cache-Control: no-store` are present
/// and unambiguous (rejecting missing, wrong, or conflicting duplicate headers).
///
/// # Errors
///
/// Returns [`E2eError::Http`] if either security header is missing or has an unexpected value.
pub fn verify_security_headers(headers: &HeaderMap) -> Result<(), E2eError> {
    verify_single_expected_header(
        headers,
        &X_CONTENT_TYPE_OPTIONS,
        "X-Content-Type-Options",
        "nosniff",
    )?;
    verify_single_expected_header(headers, &CACHE_CONTROL, "Cache-Control", "no-store")?;
    Ok(())
}

fn verify_single_expected_header(
    headers: &HeaderMap,
    name: &HeaderName,
    display_name: &str,
    expected: &str,
) -> Result<(), E2eError> {
    let mut seen = false;
    for raw in headers.get_all(name) {
        let val = raw
            .to_str()
            .map_err(|err| E2eError::Http(format!("non-UTF-8 {display_name} header: {err}")))?;
        if val != expected {
            return Err(E2eError::Http(format!(
                "expected {display_name}: {expected}, got '{val}'"
            )));
        }
        seen = true;
    }
    if !seen {
        return Err(E2eError::Http(format!(
            "missing required {display_name}: {expected} header"
        )));
    }
    Ok(())
}

fn validate_request_target(target: &str) -> Result<(), E2eError> {
    if !target.starts_with('/') {
        return Err(E2eError::Http(format!(
            "HTTP request target '{target}' must start with '/'"
        )));
    }
    if target
        .bytes()
        .any(|b| matches!(b, b'\r' | b'\n' | b'\0' | b' ' | b'\t'))
    {
        return Err(E2eError::Http(format!(
            "HTTP request target '{target}' contains forbidden control or whitespace characters"
        )));
    }
    Ok(())
}

fn parse_ndjson_line(line: &[u8]) -> Result<TorrentDto, E2eError> {
    match serde_json::from_slice::<TorrentDto>(line) {
        Ok(dto) => Ok(dto),
        Err(err) => {
            if let Ok(api_err) = serde_json::from_slice::<ApiErrorDto>(line) {
                return Err(E2eError::Http(format!(
                    "NDJSON stream emitted error '{}': {}",
                    api_err.code, api_err.error
                )));
            }
            Err(E2eError::Http(format!(
                "invalid NDJSON torrent line ({err}): {}",
                String::from_utf8_lossy(line)
            )))
        }
    }
}

fn percent_encode_query_value(input: &str, out: &mut String) {
    const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";
    for &byte in input.as_bytes() {
        if matches!(
            byte,
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~'
        ) {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(char::from(HEX_UPPER[usize::from(byte >> 4)]));
            out.push(char::from(HEX_UPPER[usize::from(byte & 0x0f)]));
        }
    }
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
    use tokio::net::UnixListener;

    use super::*;

    async fn read_http_request_target(stream: &mut UnixStream) -> String {
        let mut reader = BufReader::new(stream);
        let mut request_line = String::new();
        reader.read_line(&mut request_line).await.unwrap();
        let mut line = String::new();
        loop {
            line.clear();
            reader.read_line(&mut line).await.unwrap();
            if line == "\r\n" || line.is_empty() {
                break;
            }
        }
        request_line
            .split_whitespace()
            .nth(1)
            .unwrap_or_default()
            .to_owned()
    }

    fn sample_torrent_json(id: u64, name: &str, include_files: bool) -> String {
        let files_field = if include_files {
            r#","files":[{"path":"文档/测试-alpha.txt","size":8192}]"#
        } else {
            ""
        };
        format!(
            r#"{{"id":{id},"v1_hash":"0123456789abcdef0123456789abcdef01234567","v2_hash":null,"magnet":"magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567","name":"{name}","total_size":8192,"file_count":1,"source":null,"private":false,"files_truncated":false,"files_unknown":false,"discovered_at":1700000000{files_field}}}"#
        )
    }

    #[tokio::test]
    async fn client_handles_healthz_stats_and_lookup() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("api.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();

        let server = tokio::spawn(async move {
            // 1. /healthz
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let target = read_http_request_target(&mut s).await;
                assert_eq!(target, "/healthz");
                let body = r#"{"status":"ok"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                s.write_all(resp.as_bytes()).await.unwrap();
            }

            // 2. /v1/stats
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let target = read_http_request_target(&mut s).await;
                assert_eq!(target, "/v1/stats");
                let body = r#"{
                    "mode":"daemon",
                    "store":{"max_id":7,"torrent_count":7,"db_size_bytes":65536,"last_indexed_id":7,"derived_locked":false,"dirty_stats_entries":0,"dropped_stats_updates":0,"triage_cache_len":7,"in_flight_count":0},
                    "search_index":{"last_indexed_id":7,"lag_rows":0,"docs":7,"segments":1,"disk_bytes":4096,"commits_total":1,"docs_indexed_total":7,"last_commit_duration_ms":5,"catching_up":false},
                    "dht":{"packets_sent":100,"packets_received":90,"malformed_dropped":0,"rate_limited_dropped":0,"passive_announces_emitted":2,"passive_announces_dropped":0,"outbound_timeouts":1,"bep42_rekeys":2},
                    "metainfo":{"tcp_attempts":6,"utp_attempts":2,"tcp_success":6,"utp_success":1,"rate_limited":0,"timeouts":0,"peer_rejects":0,"hash_mismatches":0,"invalid_metainfo":0}
                }"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                s.write_all(resp.as_bytes()).await.unwrap();
            }

            // 3. /v1/torrents/{v1} -> 200
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let target = read_http_request_target(&mut s).await;
                assert_eq!(
                    target,
                    "/v1/torrents/0123456789abcdef0123456789abcdef01234567"
                );
                let body = sample_torrent_json(1, "alpha-v1-multi", true);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                s.write_all(resp.as_bytes()).await.unwrap();
            }

            // 4. /v1/torrents/{missing} -> 404
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let target = read_http_request_target(&mut s).await;
                assert_eq!(
                    target,
                    "/v1/torrents/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                );
                let body = r#"{"error":"torrent not found","code":"not_found"}"#;
                let resp = format!(
                    "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                s.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let client = UdsApiClient::new(&sock_path);

        let health = client.healthz().await.unwrap();
        assert_eq!(health.status, "ok");

        let stats = client.stats().await.unwrap();
        assert_eq!(stats.mode, "daemon");
        assert_eq!(stats.store.torrent_count, 7);
        let search_index = stats.search_index.expect("search_index stats");
        assert_eq!(search_index.last_indexed_id, 7);
        assert_eq!(search_index.lag_rows, 0);
        assert_eq!(search_index.docs, 7);
        let dht = stats.dht.expect("dht stats");
        assert_eq!(dht.bep42_rekeys, 2);
        assert_eq!(dht.passive_announces_emitted, 2);
        let metainfo = stats.metainfo.expect("metainfo stats");
        assert_eq!(metainfo.tcp_success, 6);
        assert_eq!(metainfo.utp_success, 1);

        let found = client
            .lookup_torrent("0123456789abcdef0123456789abcdef01234567")
            .await
            .unwrap()
            .expect("found torrent");
        assert_eq!(found.name, "alpha-v1-multi");
        assert_eq!(found.files.as_ref().unwrap()[0].path, "文档/测试-alpha.txt");

        let missing = client
            .lookup_torrent("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            .await
            .unwrap();
        assert!(missing.is_none());

        server.await.unwrap();
    }

    #[tokio::test]
    async fn client_streams_chunked_ndjson_split_across_lines() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("api.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();

        let server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let target = read_http_request_target(&mut s).await;
            assert_eq!(
                target,
                "/v1/search?q=%E6%B5%8B%E8%AF%95%20AND%20NOT%20missing&include_files=true&limit=10"
            );
            let header = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nTransfer-Encoding: chunked\r\n\r\n";
            s.write_all(header.as_bytes()).await.unwrap();

            let ndjson = format!(
                "{}\n{}\n",
                sample_torrent_json(1, "alpha-v1-multi", true),
                sample_torrent_json(2, "bravo-v2-only", true),
            );
            let split1 = 37;
            let split2 = ndjson.len() / 2 + 11;
            for (idx, part) in [
                &ndjson.as_bytes()[..split1],
                &ndjson.as_bytes()[split1..split2],
                &ndjson.as_bytes()[split2..],
            ]
            .into_iter()
            .enumerate()
            {
                let ext = if idx == 0 { ";ext=1" } else { "" };
                let chunk = format!("{:x}{ext}\r\n", part.len());
                s.write_all(chunk.as_bytes()).await.unwrap();
                s.write_all(part).await.unwrap();
                s.write_all(b"\r\n").await.unwrap();
                s.flush().await.unwrap();
            }
            s.write_all(b"0\r\nX-Trailer: done\r\n\r\n").await.unwrap();
        });

        let client = UdsApiClient::new(&sock_path);
        let hits = client
            .search_ndjson("测试 AND NOT missing", true, Some(10))
            .await
            .unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].name, "alpha-v1-multi");
        assert_eq!(hits[1].name, "bravo-v2-only");

        server.await.unwrap();
    }

    #[tokio::test]
    async fn client_rejects_security_header_and_crlf_violations() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("api.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let client = UdsApiClient::new(&sock_path);

        // CRLF / whitespace injection rejected before connecting.
        for bad_target in [
            "/healthz\r\nInjected: 1",
            "/healthz\n",
            "/healthz HTTP/1.1",
            "relative/path",
        ] {
            let err = client.get_raw(bad_target).await.unwrap_err();
            assert!(
                matches!(err, E2eError::Http(_)),
                "expected Http error for bad target '{bad_target}'"
            );
        }

        let server = tokio::spawn(async move {
            // 1. Missing security headers
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let body = r#"{"status":"ok"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                s.write_all(resp.as_bytes()).await.unwrap();
            }

            // 2. Wrong Cache-Control value
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let body = r#"{"status":"ok"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-Content-Type-Options: nosniff\r\nCache-Control: public\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                s.write_all(resp.as_bytes()).await.unwrap();
            }

            // 3. Conflicting duplicate Cache-Control header
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let body = r#"{"status":"ok"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nCache-Control: public\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                s.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        assert!(matches!(client.healthz().await, Err(E2eError::Http(_))));
        assert!(matches!(client.healthz().await, Err(E2eError::Http(_))));
        assert!(matches!(client.healthz().await, Err(E2eError::Http(_))));

        server.await.unwrap();
    }

    #[tokio::test]
    async fn client_rejects_malformed_framing_and_stream_error() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("api.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let client = UdsApiClient::new(&sock_path);

        let server = tokio::spawn(async move {
            // 1. Malformed chunked framing (invalid hex chunk size)
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nTransfer-Encoding: chunked\r\n\r\nZZZ\r\nhello\r\n0\r\n\r\n";
                s.write_all(resp.as_bytes()).await.unwrap();
            }

            // 2. Conflicting Content-Length headers
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let resp = "HTTP/1.1 200 OK\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nContent-Length: 2\r\nContent-Length: 5\r\n\r\nok";
                s.write_all(resp.as_bytes()).await.unwrap();
            }

            // 3. Invalid HTTP status line
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let resp = "NOT_HTTP/1.1 200 OK\r\n\r\n";
                s.write_all(resp.as_bytes()).await.unwrap();
            }

            // 4. Truncated chunked body (EOF before terminating 0-length chunk)
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let resp = "HTTP/1.1 200 OK\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n";
                s.write_all(resp.as_bytes()).await.unwrap();
            }

            // 5. Truncated Content-Length EOF
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let resp = "HTTP/1.1 200 OK\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nContent-Length: 100\r\n\r\nshort";
                s.write_all(resp.as_bytes()).await.unwrap();
            }

            // 6. Mid-stream NDJSON stream_error line
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let first = sample_torrent_json(1, "alpha-v1-multi", false);
                let err_line = r#"{"error":"search stream failed","code":"stream_error"}"#;
                let payload = format!("{first}\n{err_line}\n");
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{payload}\r\n0\r\n\r\n",
                    payload.len()
                );
                s.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        assert!(matches!(
            client.search_ndjson("alpha", false, None).await,
            Err(E2eError::Http(_))
        ));
        assert!(matches!(
            client.get_raw("/healthz").await,
            Err(E2eError::Http(_))
        ));
        assert!(matches!(
            client.get_raw("/healthz").await,
            Err(E2eError::Http(_))
        ));
        assert!(matches!(
            client.get_raw("/healthz").await,
            Err(E2eError::Http(_))
        ));
        assert!(matches!(
            client.get_raw("/healthz").await,
            Err(E2eError::Http(_))
        ));
        let stream_err = client
            .search_ndjson("alpha", false, None)
            .await
            .unwrap_err();
        assert!(
            matches!(stream_err, E2eError::Http(ref msg) if msg.contains("stream_error")),
            "expected stream_error Http error, got {stream_err:?}"
        );

        server.await.unwrap();
    }

    #[tokio::test]
    async fn client_enforces_max_body_bytes_and_max_ndjson_line_bytes() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("api.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let client = UdsApiClient::new(&sock_path);

        let over_body = MAX_BODY_BYTES + 1;
        let big_name = "a".repeat(2_200_000);
        let h1 = sample_torrent_json(1, &big_name, false);
        let h2 = sample_torrent_json(2, &big_name, false);
        assert!(h1.len() < MAX_NDJSON_LINE_BYTES);
        let multi_payload = format!("{h1}\n{h2}\n");
        assert!(multi_payload.len() > MAX_NDJSON_LINE_BYTES);
        let over_line = MAX_NDJSON_LINE_BYTES + 1;

        let server = tokio::spawn(async move {
            // 1. get_raw rejects > MAX_BODY_BYTES (16 MiB) via Limited.
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {over_body}\r\n\r\n");
                let _ = s.write_all(head.as_bytes()).await;
                let block = vec![b' '; 65_536];
                let mut sent = 0;
                while sent < over_body {
                    let n = (over_body - sent).min(block.len());
                    if s.write_all(&block[..n]).await.is_err() {
                        break;
                    }
                    sent += n;
                }
            }

            // 2. search_ndjson accepts multi-line > 4 MiB payload when each line <= 4 MiB.
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nContent-Length: {}\r\n\r\n",
                    multi_payload.len()
                );
                s.write_all(head.as_bytes()).await.unwrap();
                s.write_all(multi_payload.as_bytes()).await.unwrap();
            }

            // 3. search_ndjson rejects single line > MAX_NDJSON_LINE_BYTES (4 MiB).
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nContent-Length: {over_line}\r\n\r\n"
                );
                let _ = s.write_all(head.as_bytes()).await;
                let block = vec![b'x'; 65_536];
                let mut sent = 0;
                while sent < over_line {
                    let n = (over_line - sent).min(block.len());
                    if s.write_all(&block[..n]).await.is_err() {
                        break;
                    }
                    sent += n;
                }
            }
        });

        assert!(matches!(
            client.get_raw("/healthz").await,
            Err(E2eError::Http(_))
        ));
        let hits = client.search_ndjson("a", false, None).await.unwrap();
        assert_eq!(hits.len(), 2);
        assert!(matches!(
            client.search_ndjson("x", false, None).await,
            Err(E2eError::Http(_))
        ));

        server.await.unwrap();
    }
}
