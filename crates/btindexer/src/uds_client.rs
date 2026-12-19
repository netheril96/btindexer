//! Streaming `hyper` 1.x HTTP/1.1-over-Unix-domain-socket client for live `btindexer` queries.

use std::path::{Path, PathBuf};
use std::time::Duration;

/// Default timeout for establishing a Unix domain socket connection.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Default timeout for HTTP/1.1 handshake and response head across all endpoints.
pub const RESPONSE_HEAD_TIMEOUT: Duration = Duration::from_secs(15);

/// Default timeout for bounded non-streaming response bodies (`stats`, `lookup`, and error bodies).
pub const BODY_READ_TIMEOUT: Duration = Duration::from_secs(15);

/// Maximum buffered body size (`16 MiB`) for non-streaming endpoints and error payloads.
pub const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

/// Maximum single-line NDJSON byte length (`4 MiB`) accepted from `/v1/search`.
pub const MAX_NDJSON_LINE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
#[cfg_attr(not(unix), allow(dead_code))]
struct ClientTimeouts {
    connect: Duration,
    response_head: Duration,
    body_read: Duration,
}

impl Default for ClientTimeouts {
    fn default() -> Self {
        Self {
            connect: CONNECT_TIMEOUT,
            response_head: RESPONSE_HEAD_TIMEOUT,
            body_read: BODY_READ_TIMEOUT,
        }
    }
}

/// Asynchronous HTTP/1.1-over-UDS client communicating with a running `btindexer serve` instance.
#[derive(Debug, Clone)]
pub struct UdsClient {
    socket_path: PathBuf,
    #[cfg_attr(not(unix), allow(dead_code))]
    timeouts: ClientTimeouts,
}

impl UdsClient {
    /// Creates a [`UdsClient`] targeting `socket_path` with standard production timeouts.
    #[must_use]
    pub fn new(socket_path: PathBuf) -> Self {
        Self {
            socket_path,
            timeouts: ClientTimeouts::default(),
        }
    }

    #[cfg(all(test, unix))]
    fn with_timeouts(
        socket_path: PathBuf,
        connect: Duration,
        response_head: Duration,
        body_read: Duration,
    ) -> Self {
        Self {
            socket_path,
            timeouts: ClientTimeouts {
                connect,
                response_head,
                body_read,
            },
        }
    }

    /// Returns the target Unix domain socket path.
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }
}

/// Percent-encodes a query parameter value per RFC 3986, preserving only unreserved bytes
/// (`ALPHA / DIGIT / "-" / "." / "_" / "~"`) and encoding all other bytes as uppercase `%XX`.
#[must_use]
pub fn percent_encode_query_value(input: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0F)]));
        }
    }
    out
}

#[cfg(unix)]
mod unix_impl {
    use std::io;

    use bt_search::SearchMode;
    use http::header::{CONNECTION, CONTENT_TYPE, HOST};
    use http::{HeaderMap, Method, Request, Response, StatusCode};
    use http_body_util::{BodyExt as _, Empty, Limited};
    use hyper::body::Incoming;
    use hyper_util::rt::TokioIo;
    use tokio::net::UnixStream;
    use tokio::task::JoinHandle;

    use super::{MAX_BODY_BYTES, MAX_NDJSON_LINE_BYTES, UdsClient, percent_encode_query_value};
    use crate::cli::LookupHash;
    use crate::dto::{ApiErrorDto, StatsDto, TorrentDto};
    use crate::error::AppError;
    use std::fmt::Write as _;
    use std::num::NonZeroUsize;
    use std::time::Duration;

    /// Aborts the background HTTP/1.1 connection driver on drop so early exits (e.g. `BrokenPipe`)
    /// immediately tear down the UDS socket and cancel server-side work.
    struct ConnDriverGuard(Option<JoinHandle<()>>);

    impl Drop for ConnDriverGuard {
        fn drop(&mut self) {
            if let Some(handle) = self.0.take() {
                handle.abort();
            }
        }
    }

    impl UdsClient {
        /// Queries `GET /v1/stats` over UDS and returns the decoded [`StatsDto`].
        ///
        /// # Errors
        ///
        /// Returns [`AppError::Usage`] on `400 Bad Request`, or [`AppError::UdsClient`] on UDS
        /// connect, timeout, HTTP framing, body size limit, or JSON decoding failures.
        pub async fn stats(&self) -> Result<StatsDto, AppError> {
            let (resp, _conn_guard) = self.send_get("/v1/stats").await?;
            let status = resp.status();
            let body = read_bounded_body(resp.into_body(), self.timeouts.body_read).await?;
            if status != StatusCode::OK {
                return Err(map_http_error(status, &body, false));
            }
            serde_json::from_slice::<StatsDto>(&body).map_err(|err| {
                AppError::UdsClient(format!("failed to decode /v1/stats JSON: {err}"))
            })
        }

        /// Queries `GET /v1/torrents/{hash}` over UDS for a validated [`LookupHash`].
        ///
        /// # Errors
        ///
        /// Returns [`AppError::NotFound`] on `404`, [`AppError::Usage`] on `400`, or
        /// [`AppError::UdsClient`] on connect, timeout, HTTP framing, `5xx`, or JSON failures.
        pub async fn lookup(&self, hash: LookupHash) -> Result<TorrentDto, AppError> {
            let hex = match hash {
                LookupHash::V1(v1) => v1.to_string(),
                LookupHash::V2(v2) => v2.to_string(),
            };
            let uri = format!("/v1/torrents/{hex}");
            let (resp, _conn_guard) = self.send_get(&uri).await?;
            let status = resp.status();
            let body = read_bounded_body(resp.into_body(), self.timeouts.body_read).await?;
            if status != StatusCode::OK {
                return Err(map_http_error(status, &body, true));
            }
            serde_json::from_slice::<TorrentDto>(&body).map_err(|err| {
                AppError::UdsClient(format!("failed to decode /v1/torrents JSON: {err}"))
            })
        }

        /// Streams matching hits from `GET /v1/search` over UDS, invoking `on_hit` per decoded
        /// [`TorrentDto`] line without buffering the full response.
        ///
        /// # Errors
        ///
        /// Propagates `Err(AppError::BrokenPipe)` verbatim from `on_hit` (immediately closing the
        /// UDS connection), returns [`AppError::Usage`] on `400`, or [`AppError::UdsClient`] on
        /// connect, head timeout, `Content-Type` mismatch, oversized NDJSON line (`> 4 MiB`),
        /// mid-stream `stream_error`, HTTP framing, or JSON failures.
        pub async fn search_stream<F>(
            &self,
            raw_query: &str,
            include_files: bool,
            limit: Option<NonZeroUsize>,
            mode: SearchMode,
            mut on_hit: F,
        ) -> Result<(), AppError>
        where
            F: FnMut(TorrentDto) -> Result<(), AppError>,
        {
            let mode_str = match mode {
                SearchMode::IndexedStream => "stream",
                SearchMode::IndexedRanked => "ranked",
                SearchMode::LinearScan => "linear",
            };
            let mut uri = format!(
                "/v1/search?q={}&include_files={include_files}&mode={mode_str}",
                percent_encode_query_value(raw_query)
            );
            if let Some(limit_val) = limit {
                let _ = write!(uri, "&limit={limit_val}");
            }

            let (resp, _conn_guard) = self.send_get(&uri).await?;
            let status = resp.status();
            if status != StatusCode::OK {
                let body = read_bounded_body(resp.into_body(), self.timeouts.body_read).await?;
                return Err(map_http_error(status, &body, false));
            }
            validate_ndjson_content_type(resp.headers())?;

            let mut body = resp.into_body();
            let mut line_buf = Vec::new();

            while let Some(frame_res) = body.frame().await {
                let frame = frame_res.map_err(|err| {
                    AppError::UdsClient(format!("failed reading /v1/search stream frame: {err}"))
                })?;
                let Ok(data) = frame.into_data() else {
                    // Ignore HTTP trailer frames per plan contract.
                    continue;
                };
                consume_ndjson_chunk(data.as_ref(), &mut line_buf, &mut on_hit)?;
            }

            if !line_buf.is_empty() {
                process_ndjson_line(&line_buf, &mut on_hit)?;
            }

            Ok(())
        }

        async fn send_get(
            &self,
            uri: &str,
        ) -> Result<(Response<Incoming>, ConnDriverGuard), AppError> {
            let stream = match tokio::time::timeout(
                self.timeouts.connect,
                UnixStream::connect(&self.socket_path),
            )
            .await
            {
                Ok(Ok(stream)) => stream,
                Ok(Err(err)) => return Err(self.format_connect_error(&err)),
                Err(_) => {
                    return Err(AppError::UdsClient(format!(
                        "timed out connecting to btindexer Unix socket '{}' after {:?}",
                        self.socket_path.display(),
                        self.timeouts.connect
                    )));
                }
            };

            let req = Request::builder()
                .method(Method::GET)
                .uri(uri)
                .header(HOST, "localhost")
                .header(CONNECTION, "close")
                .body(Empty::<&'static [u8]>::new())
                .map_err(|err| {
                    AppError::UdsClient(format!("failed to build HTTP request '{uri}': {err}"))
                })?;

            let timeout = self.timeouts.response_head;
            tokio::time::timeout(timeout, async move {
                let io = TokioIo::new(stream);
                let (mut sender, conn) =
                    hyper::client::conn::http1::handshake(io)
                        .await
                        .map_err(|err| {
                            AppError::UdsClient(format!("HTTP/1.1 handshake failed: {err}"))
                        })?;

                let conn_guard = ConnDriverGuard(Some(tokio::spawn(async move {
                    if let Err(err) = conn.await {
                        tracing::debug!(error = %err, "UDS HTTP/1.1 connection driver ended");
                    }
                })));

                let resp = sender.send_request(req).await.map_err(|err| {
                    AppError::UdsClient(format!("HTTP/1.1 request '{uri}' failed: {err}"))
                })?;
                Ok((resp, conn_guard))
            })
            .await
            .map_err(|_| {
                AppError::UdsClient(format!(
                    "timed out waiting for HTTP response head from '{}' after {timeout:?}",
                    self.socket_path.display()
                ))
            })?
        }

        fn format_connect_error(&self, err: &io::Error) -> AppError {
            match err.kind() {
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused => {
                    AppError::UdsClient(format!(
                        "failed to connect to btindexer Unix socket '{}': {err}; start `btindexer serve`, pass `--socket <PATH>`, or pass `--offline`",
                        self.socket_path.display()
                    ))
                }
                _ => AppError::UdsClient(format!(
                    "failed to connect to btindexer Unix socket '{}': {err}",
                    self.socket_path.display()
                )),
            }
        }
    }

    async fn read_bounded_body(body: Incoming, timeout: Duration) -> Result<Vec<u8>, AppError> {
        let limited = Limited::new(body, MAX_BODY_BYTES);
        let collected = tokio::time::timeout(timeout, limited.collect())
            .await
            .map_err(|_| {
                AppError::UdsClient(format!(
                    "timed out reading HTTP response body after {timeout:?}"
                ))
            })?
            .map_err(|err| {
                AppError::UdsClient(format!("failed reading HTTP response body: {err}"))
            })?;
        Ok(collected.to_bytes().to_vec())
    }

    fn map_http_error(status: StatusCode, body: &[u8], map_404_as_not_found: bool) -> AppError {
        let detail = serde_json::from_slice::<ApiErrorDto>(body).map_or_else(
            |_| {
                let text = String::from_utf8_lossy(body);
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    status.to_string()
                } else {
                    trimmed.to_owned()
                }
            },
            |dto| dto.error,
        );

        if status == StatusCode::NOT_FOUND && map_404_as_not_found {
            return AppError::NotFound(detail);
        }
        if status == StatusCode::BAD_REQUEST {
            return AppError::Usage(detail);
        }
        AppError::UdsClient(format!("server returned HTTP {status}: {detail}"))
    }

    fn validate_ndjson_content_type(headers: &HeaderMap) -> Result<(), AppError> {
        let raw = headers
            .get(CONTENT_TYPE)
            .ok_or_else(|| {
                AppError::UdsClient("missing Content-Type header on /v1/search response".to_owned())
            })?
            .to_str()
            .map_err(|_| {
                AppError::UdsClient(
                    "invalid non-ASCII Content-Type header on /v1/search response".to_owned(),
                )
            })?;

        let media_type = raw.split(';').next().unwrap_or("").trim();
        if !media_type.eq_ignore_ascii_case("application/x-ndjson") {
            return Err(AppError::UdsClient(format!(
                "unexpected Content-Type '{raw}' on /v1/search response (expected application/x-ndjson)"
            )));
        }
        Ok(())
    }

    fn consume_ndjson_chunk<F>(
        chunk: &[u8],
        line_buf: &mut Vec<u8>,
        on_hit: &mut F,
    ) -> Result<(), AppError>
    where
        F: FnMut(TorrentDto) -> Result<(), AppError>,
    {
        let mut rest = chunk;
        while let Some(nl_pos) = rest.iter().position(|&b| b == b'\n') {
            let segment = &rest[..nl_pos];
            let line_len = line_buf.len().saturating_add(segment.len());
            if line_len > MAX_NDJSON_LINE_BYTES {
                return Err(AppError::UdsClient(format!(
                    "NDJSON line exceeds maximum allowed size of {MAX_NDJSON_LINE_BYTES} bytes"
                )));
            }
            if line_buf.is_empty() {
                process_ndjson_line(segment, on_hit)?;
            } else {
                line_buf.extend_from_slice(segment);
                let res = process_ndjson_line(line_buf, on_hit);
                line_buf.clear();
                res?;
            }
            rest = &rest[nl_pos + 1..];
        }

        if !rest.is_empty() {
            let line_len = line_buf.len().saturating_add(rest.len());
            if line_len > MAX_NDJSON_LINE_BYTES {
                return Err(AppError::UdsClient(format!(
                    "NDJSON line exceeds maximum allowed size of {MAX_NDJSON_LINE_BYTES} bytes"
                )));
            }
            line_buf.extend_from_slice(rest);
        }

        Ok(())
    }

    fn process_ndjson_line<F>(raw_line: &[u8], on_hit: &mut F) -> Result<(), AppError>
    where
        F: FnMut(TorrentDto) -> Result<(), AppError>,
    {
        let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
        if line.is_empty() {
            return Ok(());
        }
        if let Ok(dto) = serde_json::from_slice::<TorrentDto>(line) {
            return on_hit(dto);
        }
        if let Ok(err_dto) = serde_json::from_slice::<ApiErrorDto>(line)
            && err_dto.code == "stream_error"
        {
            return Err(AppError::UdsClient(format!(
                "search stream aborted by server: {}",
                err_dto.error
            )));
        }
        Err(AppError::UdsClient(
            "received malformed NDJSON record from /v1/search".to_owned(),
        ))
    }
}

#[cfg(not(unix))]
mod non_unix_impl {
    use std::num::NonZeroUsize;

    use super::UdsClient;
    use crate::cli::LookupHash;
    use crate::dto::{StatsDto, TorrentDto};
    use crate::error::AppError;

    fn unsupported_error() -> AppError {
        AppError::Usage(
            "Unix domain sockets are not supported on this platform; pass `--offline` to read local storage directly".to_owned(),
        )
    }

    impl UdsClient {
        /// Returns [`AppError::Usage`] on non-Unix platforms.
        ///
        /// # Errors
        ///
        /// Always returns [`AppError::Usage`].
        pub async fn stats(&self) -> Result<StatsDto, AppError> {
            Err(unsupported_error())
        }

        /// Returns [`AppError::Usage`] on non-Unix platforms.
        ///
        /// # Errors
        ///
        /// Always returns [`AppError::Usage`].
        pub async fn lookup(&self, _hash: LookupHash) -> Result<TorrentDto, AppError> {
            Err(unsupported_error())
        }

        /// Returns [`AppError::Usage`] on non-Unix platforms.
        ///
        /// # Errors
        ///
        /// Always returns [`AppError::Usage`].
        pub async fn search_stream<F>(
            &self,
            _raw_query: &str,
            _include_files: bool,
            _limit: Option<NonZeroUsize>,
            _mode: bt_search::SearchMode,
            _on_hit: F,
        ) -> Result<(), AppError>
        where
            F: FnMut(TorrentDto) -> Result<(), AppError>,
        {
            Err(unsupported_error())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percent_encode_query_value_encodes_per_rfc3986() {
        assert_eq!(percent_encode_query_value("abcXYZ019-._~"), "abcXYZ019-._~");
        assert_eq!(
            percent_encode_query_value("ubuntu 24.04 + \"iso\" & a=b%c/d"),
            "ubuntu%2024.04%20%2B%20%22iso%22%20%26%20a%3Db%25c%2Fd"
        );
        assert_eq!(
            percent_encode_query_value("café 日"),
            "caf%C3%A9%20%E6%97%A5"
        );
    }

    #[cfg(unix)]
    mod unix_tests {
        use std::collections::HashMap;
        use std::num::NonZeroUsize;
        use std::sync::{Arc, Mutex};

        use bt_config::{ApiListeners, UnixSocketConfig, UnixSocketMode, UnixSocketPath};
        use bt_protocol::infohash::{InfoHash, InfoHashV1, InfoHashV2};
        use bt_protocol::metainfo::TorrentFile;
        use bt_search::{
            SEARCH_CHANNEL_CAPACITY, SearchEngine, SearchFuture, SearchHit, SearchMode,
            SearchRequest,
        };
        use bt_store::{StoredTorrent, SwarmStats, TorrentFlags, TorrentId, TorrentWithStats};
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        use tokio::net::UnixListener;
        use tokio::sync::{Notify, mpsc, watch};

        use super::*;
        use crate::api::{ApiState, HealthService, LookupService, ServiceFuture, StatsService};
        use crate::cli::LookupHash;
        use crate::dto::{FileDto, ServerMode, StatsDto, StoreStatsDto, SwarmStatsDto, TorrentDto};
        use crate::error::AppError;
        use crate::server::ApiServer;

        fn short_uds_dir() -> (tempfile::TempDir, PathBuf) {
            let dir = tempfile::Builder::new()
                .prefix("btuc_")
                .tempdir_in("/tmp")
                .expect("short /tmp dir");
            let sock = dir.path().join("api.sock");
            assert!(sock.as_os_str().len() < 100);
            (dir, sock)
        }

        fn sample_v1() -> InfoHashV1 {
            "0123456789abcdef0123456789abcdef01234567"
                .parse()
                .expect("v1")
        }

        fn sample_v2() -> InfoHashV2 {
            "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
                .parse()
                .expect("v2")
        }

        fn sample_torrent_dto(id: u64, name: &str) -> TorrentDto {
            let v1 = sample_v1();
            TorrentDto {
                id,
                v1_hash: Some(v1.to_string()),
                v2_hash: None,
                magnet: InfoHash::V1(v1).to_magnet_uri(Some(name)),
                name: name.to_owned(),
                total_size: 4096,
                file_count: 1,
                source: Some("dht".to_owned()),
                private: false,
                files_truncated: false,
                files_unknown: false,
                discovered_at: 1_700_000_000,
                files: Some(vec![FileDto {
                    path: "file.iso".to_owned(),
                    size: 4096,
                }]),
                stats: Some(SwarmStatsDto {
                    last_seen_at: 1_700_000_100,
                    discovery_peers: 5,
                    passive_hits_total: 10,
                    recent_activity_milli: 2_000,
                }),
            }
        }

        struct MockSearch {
            queries: Mutex<Vec<SearchRequest>>,
        }

        impl SearchEngine for MockSearch {
            fn search(&self, request: SearchRequest) -> SearchFuture<'_> {
                self.queries.lock().expect("lock").push(request.clone());
                Box::pin(async move {
                    let (tx, rx) = mpsc::channel(SEARCH_CHANNEL_CAPACITY);
                    let hit = SearchHit {
                        id: TorrentId::try_from_u64(1).expect("id"),
                        info_hash: InfoHash::V1(sample_v1()),
                        name: "Ubuntu LTS".to_owned(),
                        total_size: 2048,
                        file_count: 1,
                        source: Some("dht".to_owned()),
                        flags: TorrentFlags::IS_SINGLE_FILE,
                        discovered_at: 1_700_000_000,
                        files: request.include_files.then(|| {
                            vec![TorrentFile {
                                path: "ubuntu.iso".to_owned(),
                                size: 2048,
                            }]
                        }),
                        stats: Some(SwarmStats {
                            last_seen_at: 1_700_000_050,
                            discovery_peers: 4,
                            passive_hits_total: 7,
                            recent_activity_milli: 1_000,
                        }),
                    };
                    let _ = tx.send(Ok(hit)).await;
                    Ok(rx)
                })
            }
        }

        struct MockLookup {
            items: HashMap<LookupHash, TorrentWithStats>,
        }

        impl LookupService for MockLookup {
            fn lookup(
                &self,
                hash: LookupHash,
            ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, crate::error::LookupError>>
            {
                let item = self.items.get(&hash).cloned();
                Box::pin(async move { Ok(item) })
            }

            fn lookup_by_id(
                &self,
                id: TorrentId,
            ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, crate::error::LookupError>>
            {
                let item = self
                    .items
                    .values()
                    .find(|entry| entry.torrent.id == id)
                    .cloned();
                Box::pin(async move { Ok(item) })
            }
        }

        struct MockStats;
        impl StatsService for MockStats {
            fn snapshot(&self) -> ServiceFuture<'_, Result<StatsDto, crate::error::ApiError>> {
                Box::pin(async {
                    Ok(StatsDto {
                        mode: ServerMode::SearchOnly,
                        store: StoreStatsDto {
                            max_id: 2,
                            torrent_count: 2,
                            db_size_bytes: 4096,
                            last_indexed_id: Some(2),
                            derived_locked: false,
                            dirty_stats_entries: None,
                            dropped_stats_updates: None,
                            triage_cache_len: None,
                            in_flight_count: None,
                        },
                        search_index: None,
                        dht: None,
                        metainfo: None,
                        crawler: None,
                    })
                })
            }
        }

        struct MockHealth;
        impl HealthService for MockHealth {
            fn check(&self) -> ServiceFuture<'_, Result<(), crate::error::ApiError>> {
                Box::pin(async { Ok(()) })
            }
        }

        fn spawn_raw_uds_server(
            sock_path: &Path,
            handler: impl FnOnce(
                tokio::net::UnixStream,
            )
                -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            + Send
            + 'static,
        ) -> tokio::task::JoinHandle<()> {
            let listener = UnixListener::bind(sock_path).expect("bind raw UDS");
            tokio::spawn(async move {
                if let Ok((stream, _)) = listener.accept().await {
                    handler(stream).await;
                }
            })
        }

        async fn drain_http_request_head(stream: &mut tokio::net::UnixStream) {
            let mut buf = [0u8; 4096];
            let mut total = Vec::new();
            while let Ok(n) = stream.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                total.extend_from_slice(&buf[..n]);
                if total.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
        }

        #[tokio::test]
        async fn uds_client_stats_lookup_and_search_against_live_api_server() {
            let (_dir, sock_path) = short_uds_dir();
            let v1 = sample_v1();
            let v2 = sample_v2();
            let mut items = HashMap::new();
            items.insert(
                LookupHash::V1(v1),
                TorrentWithStats {
                    torrent: StoredTorrent {
                        id: TorrentId::try_from_u64(1).expect("id"),
                        info_hash: InfoHash::V1(v1),
                        name: "V1 Hit".to_owned(),
                        total_size: 1024,
                        file_count: 1,
                        source: Some("dht".to_owned()),
                        flags: TorrentFlags::IS_SINGLE_FILE,
                        discovered_at: 1_700_000_001,
                        files: Vec::new(),
                    },
                    stats: None,
                },
            );
            items.insert(
                LookupHash::V2(v2),
                TorrentWithStats {
                    torrent: StoredTorrent {
                        id: TorrentId::try_from_u64(2).expect("id"),
                        info_hash: InfoHash::V2(v2),
                        name: "V2 Hit".to_owned(),
                        total_size: 2048,
                        file_count: 1,
                        source: None,
                        flags: TorrentFlags::IS_SINGLE_FILE,
                        discovered_at: 1_700_000_002,
                        files: Vec::new(),
                    },
                    stats: None,
                },
            );

            let search = Arc::new(MockSearch { queries: Mutex::new(Vec::new()) });
            let (shutdown_tx, shutdown_rx) = watch::channel(false);
            let api_state = ApiState {
                search: search.clone(),
                lookup: Arc::new(MockLookup { items }),
                stats: Arc::new(MockStats),
                health: Arc::new(MockHealth),
                shutdown_rx,
                web_ui_dir: None,
            };
            let unix_cfg = UnixSocketConfig {
                path: UnixSocketPath::parse(sock_path.to_str().expect("utf8")).expect("uds"),
                mode: UnixSocketMode::DEFAULT,
            };
            let bound = ApiServer::bind(&ApiListeners::UnixOnly(unix_cfg))
                .await
                .expect("bind");
            let server = ApiServer::serve(bound, api_state, shutdown_tx);

            let client = UdsClient::new(sock_path.clone());
            assert_eq!(client.socket_path(), sock_path.as_path());

            let stats = client.stats().await.expect("stats");
            assert_eq!(stats.mode, ServerMode::SearchOnly);
            assert_eq!(stats.store.max_id, 2);

            let got_v1 = client.lookup(LookupHash::V1(v1)).await.expect("lookup v1");
            assert_eq!(got_v1.name, "V1 Hit");
            let got_v2 = client.lookup(LookupHash::V2(v2)).await.expect("lookup v2");
            assert_eq!(got_v2.name, "V2 Hit");

            let missing_v1: InfoHashV1 = "ffffffffffffffffffffffffffffffffffffffff"
                .parse()
                .expect("missing");
            let err = client
                .lookup(LookupHash::V1(missing_v1))
                .await
                .expect_err("404");
            assert!(matches!(err, AppError::NotFound(_)));
            assert_eq!(err.exit_code_u8(), 1);

            let mut hits = Vec::new();
            client
                .search_stream(
                    "ubuntu \"lts\" +1",
                    true,
                    NonZeroUsize::new(2),
                    SearchMode::IndexedRanked,
                    |dto| {
                        hits.push(dto);
                        Ok(())
                    },
                )
                .await
                .expect("search stream");
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].name, "Ubuntu LTS");
            assert_eq!(hits[0].files.as_ref().expect("files").len(), 1);

            {
                let recorded = search.queries.lock().expect("lock");
                assert_eq!(recorded.len(), 1);
                assert!(recorded[0].include_files);
                assert_eq!(recorded[0].limit, NonZeroUsize::new(2));
                assert_eq!(recorded[0].mode, SearchMode::IndexedRanked);
            }

            server.shutdown().await;
        }

        #[tokio::test]
        async fn uds_client_maps_400_503_501_and_missing_socket_errors() {
            let (dir, missing_sock) = short_uds_dir();
            let err = UdsClient::new(missing_sock)
                .stats()
                .await
                .expect_err("missing sock");
            let msg = err.to_string();
            assert!(matches!(err, AppError::UdsClient(_)));
            assert!(msg.contains("btindexer serve"), "got: {msg}");
            assert!(msg.contains("--socket"), "got: {msg}");
            assert!(msg.contains("--offline"), "got: {msg}");
            drop(dir);

            for (status_line, body, expected_usage) in [
                (
                    "400 Bad Request",
                    r#"{"error":"invalid query syntax","code":"invalid_query"}"#,
                    true,
                ),
                (
                    "503 Service Unavailable",
                    r#"{"error":"lookup cancelled","code":"service_unavailable"}"#,
                    false,
                ),
                (
                    "501 Not Implemented",
                    r#"{"error":"point lookup disabled","code":"lookup_unavailable"}"#,
                    false,
                ),
            ] {
                let (_d, sock_path) = short_uds_dir();
                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                let srv = spawn_raw_uds_server(&sock_path, move |mut s| {
                    Box::pin(async move {
                        drain_http_request_head(&mut s).await;
                        let _ = s.write_all(resp.as_bytes()).await;
                    })
                });
                let res = UdsClient::new(sock_path)
                    .lookup(LookupHash::V1(sample_v1()))
                    .await;
                let err = res.expect_err("error expected");
                if expected_usage {
                    assert!(matches!(err, AppError::Usage(ref m) if m == "invalid query syntax"));
                    assert_eq!(err.exit_code_u8(), 2);
                } else {
                    assert!(matches!(err, AppError::UdsClient(_)));
                    assert_eq!(err.exit_code_u8(), 1);
                }
                srv.await.expect("srv");
            }

            // `search_stream` maps HTTP 400 `unsupported_in_linear_mode` to `AppError::Usage` (exit 2),
            // preserving the server-provided detail message consistently with other 400 search errors.
            let (_d, sock_path) = short_uds_dir();
            let body = r#"{"error":"NEAR@N is not supported in linear mode; use stream or ranked mode","code":"unsupported_in_linear_mode"}"#;
            let resp = format!(
                "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            let srv = spawn_raw_uds_server(&sock_path, move |mut s| {
                Box::pin(async move {
                    drain_http_request_head(&mut s).await;
                    let _ = s.write_all(resp.as_bytes()).await;
                })
            });
            let err = UdsClient::new(sock_path)
                .search_stream("NEAR@2(a b)", false, None, SearchMode::LinearScan, |_| Ok(()))
                .await
                .expect_err("400 unsupported_in_linear_mode");
            assert!(
                matches!(err, AppError::Usage(ref m) if m == "NEAR@N is not supported in linear mode; use stream or ranked mode"),
                "unexpected error: {err:?}"
            );
            assert_eq!(err.exit_code_u8(), 2);
            srv.await.expect("srv");
        }

        #[tokio::test]
        async fn uds_client_rejects_rfc_invalid_http_framing_via_hyper() {
            for raw_resp in [
                b"NOT_HTTP/1.1 200 OK\r\n\r\n".as_slice(),
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nZZZ\r\n".as_slice(),
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n".as_slice(),
            ] {
                let (_d, sock_path) = short_uds_dir();
                let payload = raw_resp.to_vec();
                let srv = spawn_raw_uds_server(&sock_path, move |mut s| {
                    Box::pin(async move {
                        drain_http_request_head(&mut s).await;
                        let _ = s.write_all(&payload).await;
                        let _ = s.shutdown().await;
                    })
                });
                let err = UdsClient::new(sock_path)
                    .stats()
                    .await
                    .expect_err("malformed HTTP framing must fail");
                assert!(matches!(err, AppError::UdsClient(_)), "got: {err:?}");
                srv.await.expect("srv");
            }
        }

        #[tokio::test]
        async fn uds_client_search_stream_handles_chunk_splits_crlf_trailers_and_partial_eof() {
            let (_d, sock_path) = short_uds_dir();
            let hit1 = sample_torrent_dto(1, "Ubuntu 🚀");
            let hit2 = sample_torrent_dto(2, "Debian");
            let mut body_bytes = serde_json::to_vec(&hit1).expect("hit1");
            body_bytes.extend_from_slice(b"\r\n\r\n");
            // Second record intentionally omits trailing newline (partial line at EOF).
            body_bytes.extend_from_slice(&serde_json::to_vec(&hit2).expect("hit2"));

            let srv = spawn_raw_uds_server(&sock_path, move |mut s| {
                Box::pin(async move {
                    drain_http_request_head(&mut s).await;
                    let head = b"HTTP/1.1 200 OK\r\nContent-Type: Application/X-NDJSON; charset=utf-8\r\nTransfer-Encoding: chunked\r\nTrailer: X-Trailer\r\n\r\n";
                    let _ = s.write_all(head).await;
                    // Split into tiny 5-byte chunks (cutting across UTF-8 multibyte chars and JSON tokens).
                    for piece in body_bytes.chunks(5) {
                        let chunk_hdr = format!("{:x}\r\n", piece.len());
                        let _ = s.write_all(chunk_hdr.as_bytes()).await;
                        let _ = s.write_all(piece).await;
                        let _ = s.write_all(b"\r\n").await;
                    }
                    let _ = s.write_all(b"0\r\nX-Trailer: ignored\r\n\r\n").await;
                    let _ = s.shutdown().await;
                })
            });

            let mut collected = Vec::new();
            UdsClient::new(sock_path)
                .search_stream("ubuntu", true, None, SearchMode::IndexedStream, |dto| {
                    collected.push(dto);
                    Ok(())
                })
                .await
                .expect("stream succeeds");
            assert_eq!(collected, vec![hit1, hit2]);
            srv.await.expect("srv");
        }

        #[tokio::test]
        async fn uds_client_search_stream_enforces_4mib_line_cap_and_allows_multiline_over_4mib() {
            // 1. Multi-line payload > 4 MiB where each line < 4 MiB succeeds.
            let big_name = "a".repeat(1_500_000);
            let h1 = sample_torrent_dto(1, &big_name);
            let h2 = sample_torrent_dto(2, &big_name);
            let line1_len = serde_json::to_vec(&h1).expect("h1 len").len();
            assert!(line1_len < MAX_NDJSON_LINE_BYTES);
            let mut multi_payload = serde_json::to_vec(&h1).expect("h1");
            multi_payload.push(b'\n');
            multi_payload.extend_from_slice(&serde_json::to_vec(&h2).expect("h2"));
            multi_payload.push(b'\n');
            assert!(multi_payload.len() > MAX_NDJSON_LINE_BYTES);

            let (_d1, sock1) = short_uds_dir();
            let payload1 = multi_payload.clone();
            let srv1 = spawn_raw_uds_server(&sock1, move |mut s| {
                Box::pin(async move {
                    drain_http_request_head(&mut s).await;
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nContent-Length: {}\r\n\r\n",
                        payload1.len()
                    );
                    let _ = s.write_all(head.as_bytes()).await;
                    let _ = s.write_all(&payload1).await;
                })
            });
            let mut count = 0usize;
            UdsClient::new(sock1)
                .search_stream("a", true, None, SearchMode::IndexedStream, |_| {
                    count += 1;
                    Ok(())
                })
                .await
                .expect("multi-line > 4MiB chunk must succeed");
            assert_eq!(count, 2);
            srv1.await.expect("srv1");

            // 2. Single line > 4 MiB fails cleanly.
            let (_d2, sock2) = short_uds_dir();
            let oversize_len = MAX_NDJSON_LINE_BYTES + 1;
            let srv2 = spawn_raw_uds_server(&sock2, move |mut s| {
                Box::pin(async move {
                    drain_http_request_head(&mut s).await;
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nContent-Length: {oversize_len}\r\n\r\n"
                    );
                    let _ = s.write_all(head.as_bytes()).await;
                    let block = vec![b'x'; 65_536];
                    let mut sent = 0usize;
                    while sent < oversize_len {
                        let n = (oversize_len - sent).min(block.len());
                        if s.write_all(&block[..n]).await.is_err() {
                            break;
                        }
                        sent += n;
                    }
                })
            });
            let err = UdsClient::new(sock2)
                .search_stream("x", false, None, SearchMode::IndexedStream, |_| Ok(()))
                .await
                .expect_err("oversized single NDJSON line must fail");
            assert!(
                matches!(err, AppError::UdsClient(ref m) if m.contains("exceeds maximum")),
                "got: {err:?}"
            );
            srv2.await.expect("srv2");
        }

        #[tokio::test]
        async fn uds_client_search_stream_content_type_stream_error_and_broken_pipe_teardown() {
            // 1. Wrong Content-Type rejected.
            let (_d1, sock1) = short_uds_dir();
            let srv1 = spawn_raw_uds_server(&sock1, move |mut s| {
                Box::pin(async move {
                    drain_http_request_head(&mut s).await;
                    let _ = s
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}")
                        .await;
                })
            });
            let err1 = UdsClient::new(sock1)
                .search_stream("q", false, None, SearchMode::IndexedStream, |_| Ok(()))
                .await
                .expect_err("wrong content-type");
            assert!(matches!(err1, AppError::UdsClient(ref m) if m.contains("Content-Type")));
            srv1.await.expect("srv1");

            // 2. Mid-stream `stream_error` sentinel returns UdsClient after delivering hit 1.
            let (_d2, sock2) = short_uds_dir();
            let hit1 = sample_torrent_dto(1, "Hit One");
            let mut body2 = serde_json::to_vec(&hit1).expect("hit1");
            body2.extend_from_slice(
                br#"
{"error":"search stream failed","code":"stream_error"}
"#,
            );
            let srv2 = spawn_raw_uds_server(&sock2, move |mut s| {
                Box::pin(async move {
                    drain_http_request_head(&mut s).await;
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nContent-Length: {}\r\n\r\n",
                        body2.len()
                    );
                    let _ = s.write_all(head.as_bytes()).await;
                    let _ = s.write_all(&body2).await;
                })
            });
            let mut seen = 0usize;
            let err2 = UdsClient::new(sock2)
                .search_stream("q", false, None, SearchMode::IndexedStream, |_| {
                    seen += 1;
                    Ok(())
                })
                .await
                .expect_err("stream_error");
            assert_eq!(seen, 1);
            assert!(
                matches!(err2, AppError::UdsClient(ref m) if m.contains("search stream failed")),
                "got: {err2:?}"
            );
            srv2.await.expect("srv2");

            // 3. BrokenPipe propagates verbatim and immediately tears down UDS connection.
            let (_d3, sock3) = short_uds_dir();
            let peer_closed = Arc::new(Notify::new());
            let peer_closed_srv = Arc::clone(&peer_closed);
            let hit1_line = format!("{}\n", serde_json::to_string(&hit1).expect("json"));
            let srv3 = spawn_raw_uds_server(&sock3, move |mut s| {
                Box::pin(async move {
                    drain_http_request_head(&mut s).await;
                    let _ = s
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n")
                        .await;
                    let chunk = format!("{:x}\r\n{hit1_line}\r\n", hit1_line.len());
                    let _ = s.write_all(chunk.as_bytes()).await;
                    let mut buf = [0u8; 64];
                    loop {
                        match s.read(&mut buf).await {
                            Ok(0) | Err(_) => {
                                peer_closed_srv.notify_one();
                                break;
                            }
                            Ok(_) => {}
                        }
                    }
                })
            });
            let err3 = UdsClient::new(sock3)
                .search_stream("q", false, None, SearchMode::IndexedStream, |_| {
                    Err(AppError::BrokenPipe)
                })
                .await
                .expect_err("broken pipe");
            assert!(matches!(err3, AppError::BrokenPipe));
            assert_eq!(err3.exit_code_u8(), 0);
            tokio::time::timeout(Duration::from_secs(2), peer_closed.notified())
                .await
                .expect("server must observe UDS close immediately on BrokenPipe");
            srv3.await.expect("srv3");
        }

        #[tokio::test]
        async fn uds_client_enforces_timeouts_and_16mib_body_limit() {
            // 1. RESPONSE_HEAD_TIMEOUT fires when server accepts and stalls headers.
            let (_d1, sock1) = short_uds_dir();
            let release1 = Arc::new(Notify::new());
            let release1_srv = Arc::clone(&release1);
            let srv1 = spawn_raw_uds_server(&sock1, move |s| {
                Box::pin(async move {
                    let _keep_open = s;
                    release1_srv.notified().await;
                })
            });
            let err1 = UdsClient::with_timeouts(
                sock1,
                Duration::from_secs(2),
                Duration::from_millis(40),
                Duration::from_secs(2),
            )
            .stats()
            .await
            .expect_err("head timeout");
            assert!(matches!(err1, AppError::UdsClient(ref m) if m.contains("response head")));
            release1.notify_one();
            srv1.await.expect("srv1");

            // 2. BODY_READ_TIMEOUT fires when headers arrive but body stalls.
            let (_d2, sock2) = short_uds_dir();
            let release2 = Arc::new(Notify::new());
            let release2_srv = Arc::clone(&release2);
            let srv2 = spawn_raw_uds_server(&sock2, move |mut s| {
                Box::pin(async move {
                    drain_http_request_head(&mut s).await;
                    let _ = s
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{")
                        .await;
                    release2_srv.notified().await;
                })
            });
            let err2 = UdsClient::with_timeouts(
                sock2,
                Duration::from_secs(2),
                Duration::from_secs(2),
                Duration::from_millis(40),
            )
            .stats()
            .await
            .expect_err("body timeout");
            assert!(matches!(err2, AppError::UdsClient(ref m) if m.contains("response body")));
            release2.notify_one();
            srv2.await.expect("srv2");

            // 3. 16 MiB Limited body cap rejects > 16 MiB body on stats().
            let (_d3, sock3) = short_uds_dir();
            let over_16mib = MAX_BODY_BYTES + 1;
            let srv3 = spawn_raw_uds_server(&sock3, move |mut s| {
                Box::pin(async move {
                    drain_http_request_head(&mut s).await;
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {over_16mib}\r\n\r\n"
                    );
                    let _ = s.write_all(head.as_bytes()).await;
                    let block = vec![b' '; 65_536];
                    let mut sent = 0usize;
                    while sent < over_16mib {
                        let n = (over_16mib - sent).min(block.len());
                        if s.write_all(&block[..n]).await.is_err() {
                            break;
                        }
                        sent += n;
                    }
                })
            });
            let err3 = UdsClient::new(sock3)
                .stats()
                .await
                .expect_err("16 MiB limit");
            assert!(matches!(err3, AppError::UdsClient(_)));
            srv3.await.expect("srv3");
        }
    }
}
