//! Async HTTP/1.1-over-Unix-domain-socket client for `btindexer` API verification.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use http::header::{
    CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, TRANSFER_ENCODING, X_CONTENT_TYPE_OPTIONS,
};
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use serde::Deserialize;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::UnixStream;

use crate::error::E2eError;

const EXPECTED_CONTENT_TYPE_NDJSON: &str = "application/x-ndjson";
const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_HEADERS: usize = 64;
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
const MAX_CHUNK_LINE_BYTES: usize = 1024;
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

/// Deserialized `GET /v1/stats` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct StatsDto {
    pub mode: String,
    pub store: StoreStatsDto,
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

        let (status, headers, mut reader) = self.send_get_head(&path).await?;
        verify_security_headers(&headers)?;
        let framing = determine_body_framing(&headers)?;

        if status != StatusCode::OK {
            let err_body = reader.read_body_bytes(framing, MAX_BODY_BYTES).await?;
            return Err(E2eError::Http(format!(
                "GET {path} returned unexpected status {status}: {}",
                String::from_utf8_lossy(&err_body)
            )));
        }

        let content_type = headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| {
                E2eError::Http("missing Content-Type header on /v1/search".to_owned())
            })?;
        if !content_type.starts_with(EXPECTED_CONTENT_TYPE_NDJSON) {
            return Err(E2eError::Http(format!(
                "expected Content-Type '{EXPECTED_CONTENT_TYPE_NDJSON}', got '{content_type}'"
            )));
        }

        let mut line_buf = Vec::new();
        let mut hits = Vec::new();
        reader
            .stream_body(framing, MAX_BODY_BYTES, |chunk| {
                line_buf.extend_from_slice(chunk);
                if line_buf.len() > MAX_NDJSON_LINE_BYTES {
                    return Err(E2eError::Http(format!(
                        "NDJSON line exceeded maximum {MAX_NDJSON_LINE_BYTES} bytes"
                    )));
                }
                while let Some(newline_pos) = line_buf.iter().position(|&b| b == b'\n') {
                    let raw_line: Vec<u8> = line_buf.drain(..=newline_pos).collect();
                    let trimmed = raw_line[..raw_line.len() - 1].trim_ascii();
                    if !trimmed.is_empty() {
                        hits.push(parse_ndjson_line(trimmed)?);
                    }
                }
                Ok(())
            })
            .await?;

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
        let (status, headers, mut reader) = self.send_get_head(path_and_query).await?;
        let framing = determine_body_framing(&headers)?;
        let body = reader.read_body_bytes(framing, MAX_BODY_BYTES).await?;
        Ok((status, headers, body))
    }

    async fn send_get_head(
        &self,
        path_and_query: &str,
    ) -> Result<(StatusCode, HeaderMap, BufferedUdsReader), E2eError> {
        validate_request_target(path_and_query)?;
        let mut stream = UnixStream::connect(&self.socket_path).await?;
        let req = format!(
            "GET {path_and_query} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).await?;
        stream.flush().await?;

        let mut reader = BufferedUdsReader::new(stream);
        let (status, headers) = reader.read_response_head().await?;
        Ok((status, headers, reader))
    }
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyFraming {
    Chunked,
    ContentLength(usize),
    CloseDelimited,
}

fn determine_body_framing(headers: &HeaderMap) -> Result<BodyFraming, E2eError> {
    let has_te = headers.contains_key(TRANSFER_ENCODING);
    let has_cl = headers.contains_key(CONTENT_LENGTH);
    if has_te && has_cl {
        return Err(E2eError::Http(
            "conflicting Transfer-Encoding and Content-Length headers".to_owned(),
        ));
    }

    if has_te {
        let mut codings = Vec::new();
        for val in headers.get_all(TRANSFER_ENCODING) {
            let s = val.to_str().map_err(|err| {
                E2eError::Http(format!("non-UTF-8 Transfer-Encoding header: {err}"))
            })?;
            for raw in s.split(',') {
                let coding = raw.trim();
                if !coding.is_empty() {
                    codings.push(coding);
                }
            }
        }
        if codings.len() != 1 || !codings[0].eq_ignore_ascii_case("chunked") {
            return Err(E2eError::Http(format!(
                "unsupported or duplicate Transfer-Encoding codings: {codings:?}"
            )));
        }
        return Ok(BodyFraming::Chunked);
    }

    let mut content_length: Option<usize> = None;
    for val in headers.get_all(CONTENT_LENGTH) {
        let s = val
            .to_str()
            .map_err(|err| E2eError::Http(format!("non-UTF-8 Content-Length header: {err}")))?
            .trim();
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(E2eError::Http(format!(
                "invalid Content-Length header '{s}'"
            )));
        }
        let parsed = s.parse::<usize>().map_err(|err| {
            E2eError::Http(format!("Content-Length '{s}' overflowed usize: {err}"))
        })?;
        if let Some(prev) = content_length
            && prev != parsed
        {
            return Err(E2eError::Http(format!(
                "conflicting Content-Length headers ({prev} vs {parsed})"
            )));
        }
        content_length = Some(parsed);
    }

    if let Some(len) = content_length {
        if len > MAX_BODY_BYTES {
            return Err(E2eError::Http(format!(
                "Content-Length {len} exceeds maximum {MAX_BODY_BYTES} bytes"
            )));
        }
        return Ok(BodyFraming::ContentLength(len));
    }

    Ok(BodyFraming::CloseDelimited)
}

struct BufferedUdsReader {
    stream: UnixStream,
    buf: Vec<u8>,
    pos: usize,
}

impl BufferedUdsReader {
    fn new(stream: UnixStream) -> Self {
        Self {
            stream,
            buf: Vec::with_capacity(4096),
            pos: 0,
        }
    }

    fn buffered(&self) -> &[u8] {
        &self.buf[self.pos..]
    }

    fn compact_if_needed(&mut self) {
        if self.pos > 0 {
            if self.pos == self.buf.len() {
                self.buf.clear();
            } else {
                self.buf.copy_within(self.pos.., 0);
                self.buf.truncate(self.buf.len() - self.pos);
            }
            self.pos = 0;
        }
    }

    async fn fill_buf(&mut self) -> Result<usize, E2eError> {
        self.compact_if_needed();
        let mut tmp = [0u8; 4096];
        let n = self.stream.read(&mut tmp).await?;
        self.buf.extend_from_slice(&tmp[..n]);
        Ok(n)
    }

    async fn read_response_head(&mut self) -> Result<(StatusCode, HeaderMap), E2eError> {
        loop {
            if let Some(end) = find_header_terminator(&self.buf) {
                let mut parsed_headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
                let mut resp = httparse::Response::new(&mut parsed_headers);
                let header_end = match resp.parse(&self.buf[..end]) {
                    Ok(httparse::Status::Complete(n)) => n,
                    Ok(httparse::Status::Partial) => {
                        return Err(E2eError::Http(
                            "incomplete HTTP response headers before CRLFCRLF".to_owned(),
                        ));
                    }
                    Err(err) => {
                        return Err(E2eError::Http(format!(
                            "malformed HTTP response head: {err}"
                        )));
                    }
                };
                let code = resp.code.ok_or_else(|| {
                    E2eError::Http("missing HTTP response status code".to_owned())
                })?;
                let status = StatusCode::from_u16(code).map_err(|err| {
                    E2eError::Http(format!("invalid HTTP status code {code}: {err}"))
                })?;

                let mut header_map = HeaderMap::new();
                for hdr in resp.headers {
                    let name = HeaderName::from_bytes(hdr.name.as_bytes()).map_err(|err| {
                        E2eError::Http(format!("invalid HTTP header name '{}': {err}", hdr.name))
                    })?;
                    let value = HeaderValue::from_bytes(hdr.value).map_err(|err| {
                        E2eError::Http(format!("invalid HTTP header value for {name}: {err}"))
                    })?;
                    header_map.append(name, value);
                }

                self.pos = header_end;
                return Ok((status, header_map));
            }

            if self.buf.len() >= MAX_HEADER_BYTES {
                return Err(E2eError::Http(format!(
                    "HTTP response headers exceeded maximum {MAX_HEADER_BYTES} bytes"
                )));
            }
            if self.fill_buf().await? == 0 {
                return Err(E2eError::Http(
                    "unexpected EOF while reading HTTP response headers".to_owned(),
                ));
            }
        }
    }

    async fn read_body_bytes(
        &mut self,
        framing: BodyFraming,
        max_bytes: usize,
    ) -> Result<Vec<u8>, E2eError> {
        let mut out = Vec::new();
        self.stream_body(framing, max_bytes, |chunk| {
            out.extend_from_slice(chunk);
            Ok(())
        })
        .await?;
        Ok(out)
    }

    async fn stream_body<F>(
        &mut self,
        framing: BodyFraming,
        max_bytes: usize,
        mut on_chunk: F,
    ) -> Result<(), E2eError>
    where
        F: FnMut(&[u8]) -> Result<(), E2eError>,
    {
        match framing {
            BodyFraming::ContentLength(expected) => {
                if expected > max_bytes {
                    return Err(E2eError::Http(format!(
                        "Content-Length {expected} exceeds maximum {max_bytes} bytes"
                    )));
                }
                let mut remaining = expected;
                while remaining > 0 {
                    if self.buffered().is_empty() && self.fill_buf().await? == 0 {
                        return Err(E2eError::Http(format!(
                            "unexpected EOF reading Content-Length body ({remaining} bytes remaining)"
                        )));
                    }
                    let avail = self.buffered().len().min(remaining);
                    on_chunk(&self.buf[self.pos..self.pos + avail])?;
                    self.pos += avail;
                    remaining -= avail;
                }
                Ok(())
            }
            BodyFraming::CloseDelimited => {
                let mut total = 0_usize;
                loop {
                    if !self.buffered().is_empty() {
                        let len = self.buffered().len();
                        total = total
                            .checked_add(len)
                            .filter(|&t| t <= max_bytes)
                            .ok_or_else(|| {
                                E2eError::Http(format!(
                                    "HTTP response body exceeded maximum {max_bytes} bytes"
                                ))
                            })?;
                        on_chunk(&self.buf[self.pos..])?;
                        self.pos = self.buf.len();
                    }
                    if self.fill_buf().await? == 0 {
                        break;
                    }
                }
                Ok(())
            }
            BodyFraming::Chunked => {
                let mut total = 0_usize;
                loop {
                    let line = self.read_crlf_line(MAX_CHUNK_LINE_BYTES).await?;
                    let chunk_size = parse_chunk_size_line(&line)?;
                    if chunk_size == 0 {
                        // Consume optional trailer lines up to the terminating empty CRLF line.
                        let mut trailer_bytes = 0_usize;
                        loop {
                            let trailer = self.read_crlf_line(MAX_CHUNK_LINE_BYTES).await?;
                            if trailer.is_empty() {
                                break;
                            }
                            trailer_bytes = trailer_bytes
                                .checked_add(trailer.len() + 2)
                                .filter(|&b| b <= MAX_HEADER_BYTES)
                                .ok_or_else(|| {
                                    E2eError::Http("chunked trailer headers too large".to_owned())
                                })?;
                        }
                        break;
                    }

                    total = total
                        .checked_add(chunk_size)
                        .filter(|&t| t <= max_bytes)
                        .ok_or_else(|| {
                            E2eError::Http(format!(
                                "chunked HTTP response body exceeded maximum {max_bytes} bytes"
                            ))
                        })?;

                    let mut remaining = chunk_size;
                    while remaining > 0 {
                        if self.buffered().is_empty() && self.fill_buf().await? == 0 {
                            return Err(E2eError::Http(
                                "unexpected EOF inside chunked payload".to_owned(),
                            ));
                        }
                        let take = self.buffered().len().min(remaining);
                        on_chunk(&self.buf[self.pos..self.pos + take])?;
                        self.pos += take;
                        remaining -= take;
                    }

                    let mut crlf = [0u8; 2];
                    self.read_exact(&mut crlf).await?;
                    if crlf != *b"\r\n" {
                        return Err(E2eError::Http(
                            "missing CRLF terminator after chunk payload".to_owned(),
                        ));
                    }
                }
                Ok(())
            }
        }
    }

    async fn read_crlf_line(&mut self, max_len: usize) -> Result<Vec<u8>, E2eError> {
        loop {
            if let Some(rel_pos) = self.buffered().windows(2).position(|w| w == b"\r\n") {
                if rel_pos > max_len {
                    return Err(E2eError::Http(format!(
                        "chunk header/trailer line exceeded {max_len} bytes"
                    )));
                }
                let line = self.buf[self.pos..self.pos + rel_pos].to_vec();
                self.pos += rel_pos + 2;
                return Ok(line);
            }
            if self.buffered().len() > max_len + 2 {
                return Err(E2eError::Http(format!(
                    "chunk header/trailer line exceeded {max_len} bytes without CRLF"
                )));
            }
            if self.fill_buf().await? == 0 {
                return Err(E2eError::Http(
                    "unexpected EOF reading chunked framing line".to_owned(),
                ));
            }
        }
    }

    async fn read_exact(&mut self, mut dst: &mut [u8]) -> Result<(), E2eError> {
        while !dst.is_empty() {
            if self.buffered().is_empty() && self.fill_buf().await? == 0 {
                return Err(E2eError::Http(
                    "unexpected EOF reading chunk terminator".to_owned(),
                ));
            }
            let take = self.buffered().len().min(dst.len());
            dst[..take].copy_from_slice(&self.buf[self.pos..self.pos + take]);
            self.pos += take;
            dst = &mut dst[take..];
        }
        Ok(())
    }
}

fn find_header_terminator(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|idx| idx + 4)
}

fn parse_chunk_size_line(line: &[u8]) -> Result<usize, E2eError> {
    let text = std::str::from_utf8(line)
        .map_err(|err| E2eError::Http(format!("non-UTF-8 chunk size line: {err}")))?;
    let hex_part = text.split(';').next().unwrap_or("").trim();
    if hex_part.is_empty() || !hex_part.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(E2eError::Http(format!("invalid chunk size '{hex_part}'")));
    }
    usize::from_str_radix(hex_part, 16)
        .map_err(|err| E2eError::Http(format!("chunk size '{hex_part}' overflow: {err}")))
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
    use tokio::io::{AsyncBufReadExt as _, BufReader};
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

            // 3. Unsupported Transfer-Encoding (gzip)
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let resp = "HTTP/1.1 200 OK\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nTransfer-Encoding: gzip\r\n\r\nabc";
                s.write_all(resp.as_bytes()).await.unwrap();
            }

            // 4. Transfer-Encoding + Content-Length conflict
            {
                let (mut s, _) = listener.accept().await.unwrap();
                let _ = read_http_request_target(&mut s).await;
                let resp = "HTTP/1.1 200 OK\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nTransfer-Encoding: chunked\r\nContent-Length: 2\r\n\r\n2\r\nok\r\n0\r\n\r\n";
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
}
