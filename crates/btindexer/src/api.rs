//! Streaming `axum` 0.8 HTTP API router, extractors, security headers, and service traits.

use std::borrow::Cow;
use std::convert::Infallible;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::rejection::QueryRejection;
use axum::extract::{FromRequestParts, Path, Query, Request, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE, X_CONTENT_TYPE_OPTIONS};
use axum::http::request::Parts;
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::get;
use bt_search::{ParsedQuery, SearchEngine, SearchError, SearchMode, SearchRequest, SearchStream};
use bt_store::TorrentWithStats;
use futures_util::stream;
use serde::Deserialize;
use tokio::sync::watch;

use crate::cli::{LookupHash, parse_lookup_hash};
use crate::dto::{ApiErrorDto, HealthDto, StatsDto, TorrentDto};
use crate::error::{ApiError, LookupError};
use crate::metrics::{CONTENT_TYPE_PROMETHEUS, render_prometheus_metrics};

const CONTENT_TYPE_NDJSON: &str = "application/x-ndjson";
const STREAM_ERROR_NDJSON: &[u8] = br#"{"error":"search stream failed","code":"stream_error"}
"#;

/// Object-safe boxed future type alias for API service traits.
pub type ServiceFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Narrow asynchronous point-lookup boundary for `GET /v1/torrents/{hash}`.
pub trait LookupService: Send + Sync + 'static {
    /// Looks up a single torrent by v1 or v2 info-hash.
    fn lookup(
        &self,
        hash: LookupHash,
    ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, LookupError>>;
}

/// Narrow asynchronous metrics-snapshot boundary for `GET /v1/stats` and `GET /metrics`.
pub trait StatsService: Send + Sync + 'static {
    /// Collects a point-in-time [`StatsDto`] snapshot.
    fn snapshot(&self) -> ServiceFuture<'_, Result<StatsDto, ApiError>>;
}

/// Narrow asynchronous readiness boundary for `GET /healthz`.
pub trait HealthService: Send + Sync + 'static {
    /// Verifies storage/service readiness.
    fn check(&self) -> ServiceFuture<'_, Result<(), ApiError>>;
}

/// Shared application state injected into the `axum` router.
#[derive(Clone)]
pub struct ApiState {
    /// Streaming boolean search engine (`CompositeSearchEngine` in production).
    pub search: Arc<dyn SearchEngine>,
    /// Point-lookup service (`O(1)` derived-index lookup in both daemon and `--search-only` modes).
    pub lookup: Arc<dyn LookupService>,
    /// Live or read-only stats snapshot service.
    pub stats: Arc<dyn StatsService>,
    /// Readiness probe service.
    pub health: Arc<dyn HealthService>,
    /// Server shutdown signal observed by streaming handlers to cancel active scans promptly.
    pub shutdown_rx: watch::Receiver<bool>,
}

/// Search execution strategy query parameter for `GET /v1/search`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApiSearchMode {
    /// Unranked streaming lookup using the Tantivy inverted index (default).
    #[default]
    Stream,
    /// BM25-ranked top-K lookup using the Tantivy inverted index.
    Ranked,
    /// Case-insensitive literal substring scan directly over `metadata.db`.
    Linear,
}

impl From<ApiSearchMode> for SearchMode {
    fn from(mode: ApiSearchMode) -> Self {
        match mode {
            ApiSearchMode::Stream => Self::IndexedStream,
            ApiSearchMode::Ranked => Self::IndexedRanked,
            ApiSearchMode::Linear => Self::LinearScan,
        }
    }
}

/// Query parameters for `GET /v1/search`.
#[derive(Debug, Deserialize)]
pub struct SearchQueryParams {
    /// Raw boolean search query string.
    pub q: String,
    /// Whether to include decompressed file listings in emitted torrent records.
    #[serde(default)]
    pub include_files: bool,
    /// Optional non-zero result limit.
    pub limit: Option<NonZeroUsize>,
    /// Search execution mode (`stream` default, `ranked`, or `linear`).
    #[serde(default)]
    pub mode: ApiSearchMode,
}

/// Custom `Query` extractor that returns `400 Bad Request` JSON (`ApiErrorDto`) instead of `text/plain`.
pub struct JsonQuery<T>(pub T);

impl<S, T> FromRequestParts<S> for JsonQuery<T>
where
    S: Send + Sync,
    T: serde::de::DeserializeOwned + Send,
{
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Query::<T>::from_request_parts(parts, state).await {
            Ok(Query(value)) => Ok(Self(value)),
            Err(rejection) => Err(query_rejection_response(&rejection)),
        }
    }
}

fn query_rejection_response(rejection: &QueryRejection) -> Response {
    api_error_response(
        StatusCode::BAD_REQUEST,
        rejection.body_text(),
        "invalid_query_params",
    )
}

fn api_error_response(
    status: StatusCode,
    error: impl Into<String>,
    code: &'static str,
) -> Response {
    (
        status,
        Json(ApiErrorDto {
            error: error.into(),
            code: Cow::Borrowed(code),
        }),
    )
        .into_response()
}

fn internal_error_response() -> Response {
    api_error_response(
        StatusCode::INTERNAL_SERVER_ERROR,
        "internal server error",
        "internal_error",
    )
}

async fn security_headers_middleware(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn not_found_handler() -> Response {
    api_error_response(StatusCode::NOT_FOUND, "route not found", "not_found")
}

/// Waits until `rx` observes `true`. Keeps waiting if the sender is dropped before sending `true`
/// so stateless router tests that discard a dummy sender do not falsely abort streams.
pub(crate) async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
    std::future::pending::<()>().await;
}

fn ndjson_search_stream(
    rx: SearchStream,
    shutdown_rx: watch::Receiver<bool>,
) -> impl futures_util::Stream<Item = Result<Bytes, Infallible>> + Send {
    stream::unfold(Some((rx, shutdown_rx)), |maybe_state| async move {
        let (mut rx, mut shutdown_rx) = maybe_state?;
        if *shutdown_rx.borrow() {
            drop(rx);
            return None;
        }

        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => {
                drop(rx);
                None
            }
            item = rx.recv() => match item {
                Some(Ok(hit)) => {
                    let dto = TorrentDto::from(hit);
                    match serde_json::to_vec(&dto) {
                        Ok(mut line) => {
                            line.push(b'\n');
                            Some((
                                Ok(Bytes::from(line)),
                                Some((rx, shutdown_rx)),
                            ))
                        }
                        Err(err) => {
                            tracing::error!(error = %err, "failed to serialize search hit to JSON");
                            Some((Ok(Bytes::from_static(STREAM_ERROR_NDJSON)), None))
                        }
                    }
                }
                Some(Err(err)) => {
                    tracing::warn!(error = %err, "search stream failed mid-stream");
                    Some((Ok(Bytes::from_static(STREAM_ERROR_NDJSON)), None))
                }
                None => None,
            }
        }
    })
}

async fn search_handler(
    State(state): State<ApiState>,
    JsonQuery(params): JsonQuery<SearchQueryParams>,
) -> Response {
    let query = match ParsedQuery::parse(&params.q) {
        Ok(parsed) => parsed,
        Err(err) => {
            return api_error_response(StatusCode::BAD_REQUEST, err.to_string(), "invalid_query");
        }
    };

    let req = SearchRequest {
        query,
        include_files: params.include_files,
        limit: params.limit,
        mode: params.mode.into(),
    };

    let rx = match state.search.search(req).await {
        Ok(rx) => rx,
        Err(err @ SearchError::UnindexableQueryTerm { .. }) => {
            return api_error_response(
                StatusCode::BAD_REQUEST,
                err.to_string(),
                "unindexable_query",
            );
        }
        Err(err @ SearchError::QueryTooComplex { .. }) => {
            return api_error_response(
                StatusCode::BAD_REQUEST,
                err.to_string(),
                "query_too_complex",
            );
        }
        Err(err @ SearchError::RankedLimitExceeded { .. }) => {
            return api_error_response(
                StatusCode::BAD_REQUEST,
                err.to_string(),
                "invalid_query_params",
            );
        }
        Err(err @ SearchError::SearchIndexDisabled) => {
            return api_error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                err.to_string(),
                "search_index_disabled",
            );
        }
        Err(SearchError::TooManyConcurrentSearches) => {
            return api_error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "too many concurrent searches",
                "service_unavailable",
            );
        }
        Err(err) => {
            tracing::error!(error = %err, "search request failed");
            return internal_error_response();
        }
    };

    let body = Body::from_stream(ndjson_search_stream(rx, state.shutdown_rx.clone()));
    (
        StatusCode::OK,
        [(CONTENT_TYPE, HeaderValue::from_static(CONTENT_TYPE_NDJSON))],
        body,
    )
        .into_response()
}

async fn lookup_torrent_handler(
    State(state): State<ApiState>,
    Path(raw_hash): Path<String>,
) -> Response {
    let hash = match parse_lookup_hash(&raw_hash) {
        Ok(parsed) => parsed,
        Err(err) => {
            return api_error_response(
                StatusCode::BAD_REQUEST,
                err.to_string(),
                "invalid_infohash",
            );
        }
    };

    match state.lookup.lookup(hash).await {
        Ok(Some(torrent)) => (StatusCode::OK, Json(TorrentDto::from(torrent))).into_response(),
        Ok(None) => api_error_response(StatusCode::NOT_FOUND, "torrent not found", "not_found"),
        Err(LookupError::Unavailable) => api_error_response(
            StatusCode::NOT_IMPLEMENTED,
            "point lookup is unavailable in search-only mode",
            "lookup_unavailable",
        ),
        Err(LookupError::Cancelled) => api_error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "lookup cancelled",
            "service_unavailable",
        ),
        Err(LookupError::Store(err)) => {
            tracing::error!(error = %err, "point lookup failed");
            internal_error_response()
        }
    }
}

async fn stats_handler(State(state): State<ApiState>) -> Response {
    match state.stats.snapshot().await {
        Ok(snapshot) => (StatusCode::OK, Json(snapshot)).into_response(),
        Err(err) => {
            tracing::error!(error = %err, "stats snapshot failed");
            internal_error_response()
        }
    }
}

async fn metrics_handler(State(state): State<ApiState>) -> Response {
    match state.stats.snapshot().await {
        Ok(snapshot) => (
            StatusCode::OK,
            [(
                CONTENT_TYPE,
                HeaderValue::from_static(CONTENT_TYPE_PROMETHEUS),
            )],
            render_prometheus_metrics(&snapshot),
        )
            .into_response(),
        Err(err) => {
            tracing::error!(error = %err, "metrics snapshot failed");
            internal_error_response()
        }
    }
}

async fn healthz_handler(State(state): State<ApiState>) -> Response {
    match state.health.check().await {
        Ok(()) => (StatusCode::OK, Json(HealthDto { status: "ok" })).into_response(),
        Err(err) => {
            tracing::warn!(error = %err, "health check failed");
            api_error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "service unavailable",
                "service_unavailable",
            )
        }
    }
}

/// Constructs the `axum` 0.8 HTTP API [`Router`] with security headers and JSON error fallbacks.
pub fn build_router(state: ApiState) -> Router {
    Router::new()
        .route("/v1/search", get(search_handler))
        .route("/v1/torrents/{hash}", get(lookup_torrent_handler))
        .route("/v1/stats", get(stats_handler))
        .route("/metrics", get(metrics_handler))
        .route("/healthz", get(healthz_handler))
        .fallback(not_found_handler)
        .layer(middleware::from_fn(security_headers_middleware))
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Mutex;

    use axum::http::Request;
    use bt_protocol::infohash::{InfoHash, InfoHashV1, InfoHashV2};
    use bt_protocol::metainfo::TorrentFile;
    use bt_search::{SEARCH_CHANNEL_CAPACITY, SearchFuture, SearchHit};
    use bt_store::{StoreError, StoredTorrent, SwarmStats, TorrentFlags, TorrentId};
    use http_body_util::BodyExt as _;
    use tokio::sync::mpsc;
    use tower::ServiceExt as _;

    use super::*;
    use crate::dto::{ServerMode, StoreStatsDto};

    type FakeSearchOutcome = Result<Vec<Result<SearchHit, SearchError>>, SearchError>;

    struct FakeSearch {
        recorded_requests: Mutex<Vec<SearchRequest>>,
        outcome: Mutex<Option<FakeSearchOutcome>>,
    }

    impl FakeSearch {
        fn with_hits(hits: Vec<Result<SearchHit, SearchError>>) -> Self {
            Self {
                recorded_requests: Mutex::new(Vec::new()),
                outcome: Mutex::new(Some(Ok(hits))),
            }
        }

        fn with_err(err: SearchError) -> Self {
            Self {
                recorded_requests: Mutex::new(Vec::new()),
                outcome: Mutex::new(Some(Err(err))),
            }
        }
    }

    impl SearchEngine for FakeSearch {
        fn search(&self, request: SearchRequest) -> SearchFuture<'_> {
            self.recorded_requests.lock().expect("lock").push(request);
            let outcome = self
                .outcome
                .lock()
                .expect("lock")
                .take()
                .expect("single call");
            Box::pin(async move {
                match outcome {
                    Ok(items) => {
                        let (tx, rx) = mpsc::channel(SEARCH_CHANNEL_CAPACITY);
                        tokio::spawn(async move {
                            for item in items {
                                if tx.send(item).await.is_err() {
                                    break;
                                }
                            }
                        });
                        Ok(rx)
                    }
                    Err(err) => Err(err),
                }
            })
        }
    }

    struct FakeLookup {
        result: Mutex<Option<Result<Option<TorrentWithStats>, LookupError>>>,
    }

    impl FakeLookup {
        fn new(res: Result<Option<TorrentWithStats>, LookupError>) -> Self {
            Self {
                result: Mutex::new(Some(res)),
            }
        }
    }

    impl LookupService for FakeLookup {
        fn lookup(
            &self,
            _hash: LookupHash,
        ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, LookupError>> {
            let res = self
                .result
                .lock()
                .expect("lock")
                .take()
                .expect("single call");
            Box::pin(async move { res })
        }
    }

    struct FakeStats {
        result: Mutex<Option<Result<StatsDto, ApiError>>>,
    }

    impl FakeStats {
        fn new(res: Result<StatsDto, ApiError>) -> Self {
            Self {
                result: Mutex::new(Some(res)),
            }
        }
    }

    impl StatsService for FakeStats {
        fn snapshot(&self) -> ServiceFuture<'_, Result<StatsDto, ApiError>> {
            let res = self
                .result
                .lock()
                .expect("lock")
                .take()
                .expect("single call");
            Box::pin(async move { res })
        }
    }

    struct FakeHealth {
        healthy: bool,
    }

    impl HealthService for FakeHealth {
        fn check(&self) -> ServiceFuture<'_, Result<(), ApiError>> {
            let healthy = self.healthy;
            Box::pin(async move {
                if healthy {
                    Ok(())
                } else {
                    Err(ApiError::Store(StoreError::NotFound(PathBuf::from(
                        "/secret/internal/metadata.db",
                    ))))
                }
            })
        }
    }

    fn sample_v1() -> InfoHashV1 {
        "0123456789abcdef0123456789abcdef01234567"
            .parse()
            .expect("valid v1")
    }

    fn sample_v2() -> InfoHashV2 {
        "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
            .parse()
            .expect("valid v2")
    }

    fn sample_hit(id: u64, include_files: bool) -> SearchHit {
        SearchHit {
            id: TorrentId::try_from_u64(id).expect("valid id"),
            info_hash: InfoHash::V1(sample_v1()),
            name: format!("Ubuntu {id}"),
            total_size: 1_024 * id,
            file_count: 1,
            source: Some("dht".to_owned()),
            flags: TorrentFlags::IS_SINGLE_FILE,
            discovered_at: 1_700_000_000 + id,
            files: include_files.then(|| {
                vec![TorrentFile {
                    path: "ubuntu.iso".to_owned(),
                    size: 1_024 * id,
                }]
            }),
            stats: Some(SwarmStats {
                last_seen_at: 1_700_000_100,
                discovery_peers: 5,
                passive_hits_total: 10,
                recent_activity_milli: 2_000,
            }),
        }
    }

    fn sample_stats_dto() -> StatsDto {
        StatsDto {
            mode: ServerMode::SearchOnly,
            store: StoreStatsDto {
                max_id: 10,
                torrent_count: 10,
                db_size_bytes: 4096,
                last_indexed_id: None,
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
        }
    }

    fn test_state(
        search: Arc<dyn SearchEngine>,
        lookup: Arc<dyn LookupService>,
        stats: Arc<dyn StatsService>,
        health: Arc<dyn HealthService>,
    ) -> (ApiState, watch::Sender<bool>) {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        (
            ApiState {
                search,
                lookup,
                stats,
                health,
                shutdown_rx,
            },
            shutdown_tx,
        )
    }

    fn assert_security_headers(response: &Response) {
        assert_eq!(
            response
                .headers()
                .get(X_CONTENT_TYPE_OPTIONS)
                .and_then(|v| v.to_str().ok()),
            Some("nosniff")
        );
        assert_eq!(
            response
                .headers()
                .get(CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
    }

    async fn response_text(response: Response) -> String {
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("collect body")
            .to_bytes();
        String::from_utf8(bytes.to_vec()).expect("utf8 body")
    }

    async fn send_method(router: Router, method: axum::http::Method, uri: &str) -> Response {
        router
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("router response")
    }

    async fn send_get(router: Router, uri: &str) -> Response {
        send_method(router, axum::http::Method::GET, uri).await
    }

    #[tokio::test]
    async fn search_streams_ndjson_with_include_files_limit_and_empty_match() {
        let search = Arc::new(FakeSearch::with_hits(vec![
            Ok(sample_hit(1, true)),
            Ok(sample_hit(2, true)),
        ]));
        let (state, _tx) = test_state(
            search.clone(),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let resp = send_get(
            build_router(state),
            "/v1/search?q=ubuntu&include_files=true&limit=2&mode=ranked",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some(CONTENT_TYPE_NDJSON)
        );
        assert_security_headers(&resp);

        let body = response_text(resp).await;
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(lines.len(), 2);
        let first: serde_json::Value = serde_json::from_str(lines[0]).expect("json line 1");
        assert_eq!(first["id"], 1);
        assert_eq!(first["files"][0]["path"], "ubuntu.iso");

        {
            let recorded = search.recorded_requests.lock().expect("lock");
            assert_eq!(recorded.len(), 1);
            assert!(recorded[0].include_files);
            assert_eq!(recorded[0].limit, Some(NonZeroUsize::new(2).expect("nz")));
            assert_eq!(recorded[0].mode, SearchMode::IndexedRanked);
        }

        // Default `mode` maps to IndexedStream, and `mode=linear` maps to LinearScan.
        let linear_search = Arc::new(FakeSearch::with_hits(Vec::new()));
        let (state_linear, _tx_lin) = test_state(
            linear_search.clone(),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let linear_resp = send_get(
            build_router(state_linear),
            "/v1/search?q=ubuntu&mode=linear",
        )
        .await;
        assert_eq!(linear_resp.status(), StatusCode::OK);
        assert_eq!(
            linear_search.recorded_requests.lock().expect("lock")[0].mode,
            SearchMode::LinearScan
        );

        // Zero matches + default mode returns empty 200 NDJSON body.
        let empty_search = Arc::new(FakeSearch::with_hits(Vec::new()));
        let (state2, _tx2) = test_state(
            empty_search.clone(),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let empty_resp = send_get(build_router(state2), "/v1/search?q=missing").await;
        assert_eq!(empty_resp.status(), StatusCode::OK);
        assert_eq!(
            empty_search.recorded_requests.lock().expect("lock")[0].mode,
            SearchMode::IndexedStream
        );
        assert_eq!(
            empty_resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some(CONTENT_TYPE_NDJSON)
        );
        assert_security_headers(&empty_resp);
        assert_eq!(response_text(empty_resp).await, "");
    }

    #[tokio::test]
    async fn search_bad_query_params_and_syntax_return_400_json_with_security_headers() {
        for uri in [
            "/v1/search",
            "/v1/search?q=",
            "/v1/search?q=ubuntu&include_files=maybe",
            "/v1/search?q=ubuntu&limit=abc",
            "/v1/search?q=ubuntu&limit=0",
            "/v1/search?q=ubuntu&mode=bogus",
            "/v1/search?q=%22unclosed",
        ] {
            let (state, _tx) = test_state(
                Arc::new(FakeSearch::with_hits(Vec::new())),
                Arc::new(FakeLookup::new(Ok(None))),
                Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
                Arc::new(FakeHealth { healthy: true }),
            );
            let resp = send_get(build_router(state), uri).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "uri={uri}");
            assert_eq!(
                resp.headers()
                    .get(CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok()),
                Some("application/json"),
                "uri={uri}"
            );
            assert_security_headers(&resp);
            let json: serde_json::Value =
                serde_json::from_str(&response_text(resp).await).expect("json error");
            assert!(json["error"].is_string());
            assert!(json["code"].is_string());
        }
    }

    #[tokio::test]
    async fn search_503_sanitized_500_and_mid_stream_error() {
        // 503 TooManyConcurrentSearches
        let (state_503, _tx1) = test_state(
            Arc::new(FakeSearch::with_err(SearchError::TooManyConcurrentSearches)),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let resp_503 = send_get(build_router(state_503), "/v1/search?q=ubuntu").await;
        assert_eq!(resp_503.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_security_headers(&resp_503);
        let json_503: serde_json::Value =
            serde_json::from_str(&response_text(resp_503).await).expect("json 503");
        assert_eq!(json_503["code"], "service_unavailable");

        // Pre-stream 400 and 503 SearchError mappings for indexed modes
        for (err, expected_status, expected_code) in [
            (
                SearchError::UnindexableQueryTerm {
                    term: "---".to_owned(),
                    reason: "tokenized to 0 tokens",
                },
                StatusCode::BAD_REQUEST,
                "unindexable_query",
            ),
            (
                SearchError::QueryTooComplex {
                    clauses: 1026,
                    max: 1024,
                },
                StatusCode::BAD_REQUEST,
                "query_too_complex",
            ),
            (
                SearchError::RankedLimitExceeded {
                    requested: 20_000,
                    max: 10_000,
                },
                StatusCode::BAD_REQUEST,
                "invalid_query_params",
            ),
            (
                SearchError::SearchIndexDisabled,
                StatusCode::SERVICE_UNAVAILABLE,
                "search_index_disabled",
            ),
        ] {
            let (state_mode_err, _tx_m) = test_state(
                Arc::new(FakeSearch::with_err(err)),
                Arc::new(FakeLookup::new(Ok(None))),
                Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
                Arc::new(FakeHealth { healthy: true }),
            );
            let resp = send_get(build_router(state_mode_err), "/v1/search?q=ubuntu").await;
            assert_eq!(resp.status(), expected_status);
            assert_security_headers(&resp);
            let json: serde_json::Value =
                serde_json::from_str(&response_text(resp).await).expect("json error");
            assert_eq!(json["code"], expected_code);
        }

        // Sanitized 500 on start error (internal path MUST NOT leak)
        let (state_500, _tx2) = test_state(
            Arc::new(FakeSearch::with_err(SearchError::Store(
                StoreError::NotFound(PathBuf::from("/secret/sqlite/metadata.db")),
            ))),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let resp_500 = send_get(build_router(state_500), "/v1/search?q=ubuntu").await;
        assert_eq!(resp_500.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_security_headers(&resp_500);
        let body_500 = response_text(resp_500).await;
        assert!(!body_500.contains("/secret/sqlite"));
        let json_500: serde_json::Value = serde_json::from_str(&body_500).expect("json 500");
        assert_eq!(json_500["code"], "internal_error");

        // Mid-stream error emits hit 1 then sanitized stream_error NDJSON line
        let (state_mid, _tx3) = test_state(
            Arc::new(FakeSearch::with_hits(vec![
                Ok(sample_hit(1, false)),
                Err(SearchError::Store(StoreError::NotFound(PathBuf::from(
                    "/secret/internal/db.sqlite",
                )))),
            ])),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let resp_mid = send_get(build_router(state_mid), "/v1/search?q=ubuntu").await;
        assert_eq!(resp_mid.status(), StatusCode::OK);
        assert_security_headers(&resp_mid);
        let body_mid = response_text(resp_mid).await;
        assert!(!body_mid.contains("/secret/internal"));
        let lines: Vec<&str> = body_mid.lines().collect();
        assert_eq!(lines.len(), 2);
        let err_line: serde_json::Value =
            serde_json::from_str(lines[1]).expect("stream_error json");
        assert_eq!(err_line["code"], "stream_error");
        assert_eq!(err_line["error"], "search stream failed");
    }

    #[tokio::test]
    async fn lookup_route_covers_200_404_400_501_and_sanitized_500() {
        let v1 = sample_v1();
        let v2 = sample_v2();
        let stored = TorrentWithStats {
            torrent: StoredTorrent {
                id: TorrentId::try_from_u64(7).expect("id"),
                info_hash: InfoHash::Hybrid { v1, v2 },
                name: "Debian Live".to_owned(),
                total_size: 2_000_000,
                file_count: 1,
                source: None,
                flags: TorrentFlags::IS_SINGLE_FILE | TorrentFlags::IS_HYBRID,
                discovered_at: 1_700_000_000,
                files: Vec::new(),
            },
            stats: None,
        };

        let (state_200, _tx1) = test_state(
            Arc::new(FakeSearch::with_hits(Vec::new())),
            Arc::new(FakeLookup::new(Ok(Some(stored)))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let resp_200 = send_get(build_router(state_200), &format!("/v1/torrents/{v1}")).await;
        assert_eq!(resp_200.status(), StatusCode::OK);
        assert_security_headers(&resp_200);
        let json_200: serde_json::Value =
            serde_json::from_str(&response_text(resp_200).await).expect("json 200");
        assert_eq!(json_200["id"], 7);
        assert_eq!(json_200["v1_hash"], v1.to_string());
        assert_eq!(json_200["v2_hash"], v2.to_string());

        // 404 Not Found
        let (state_404, _tx2) = test_state(
            Arc::new(FakeSearch::with_hits(Vec::new())),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let resp_404 = send_get(build_router(state_404), &format!("/v1/torrents/{v2}")).await;
        assert_eq!(resp_404.status(), StatusCode::NOT_FOUND);
        assert_security_headers(&resp_404);
        let json_404: serde_json::Value =
            serde_json::from_str(&response_text(resp_404).await).expect("json 404");
        assert_eq!(json_404["code"], "not_found");

        // 400 Invalid Hash
        let (state_400, _tx3) = test_state(
            Arc::new(FakeSearch::with_hits(Vec::new())),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let resp_400 = send_get(build_router(state_400), "/v1/torrents/not-a-hash").await;
        assert_eq!(resp_400.status(), StatusCode::BAD_REQUEST);
        assert_security_headers(&resp_400);
        let json_400: serde_json::Value =
            serde_json::from_str(&response_text(resp_400).await).expect("json 400");
        assert_eq!(json_400["code"], "invalid_infohash");

        // 501 Unavailable (--search-only)
        let (state_501, _tx4) = test_state(
            Arc::new(FakeSearch::with_hits(Vec::new())),
            Arc::new(FakeLookup::new(Err(LookupError::Unavailable))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let resp_501 = send_get(build_router(state_501), &format!("/v1/torrents/{v1}")).await;
        assert_eq!(resp_501.status(), StatusCode::NOT_IMPLEMENTED);
        assert_security_headers(&resp_501);
        let json_501: serde_json::Value =
            serde_json::from_str(&response_text(resp_501).await).expect("json 501");
        assert_eq!(json_501["code"], "lookup_unavailable");

        // 503 Cancelled
        let (state_503, _tx5) = test_state(
            Arc::new(FakeSearch::with_hits(Vec::new())),
            Arc::new(FakeLookup::new(Err(LookupError::Cancelled))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let resp_503 = send_get(build_router(state_503), &format!("/v1/torrents/{v1}")).await;
        assert_eq!(resp_503.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_security_headers(&resp_503);
        let json_503: serde_json::Value =
            serde_json::from_str(&response_text(resp_503).await).expect("json 503");
        assert_eq!(json_503["code"], "service_unavailable");
        assert_eq!(json_503["error"], "lookup cancelled");

        // Sanitized 500
        let (state_500, _tx6) = test_state(
            Arc::new(FakeSearch::with_hits(Vec::new())),
            Arc::new(FakeLookup::new(Err(LookupError::Store(
                StoreError::DerivedMissing(PathBuf::from("/secret/derived/dir")),
            )))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let resp_500 = send_get(build_router(state_500), &format!("/v1/torrents/{v1}")).await;
        assert_eq!(resp_500.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_security_headers(&resp_500);
        let body_500 = response_text(resp_500).await;
        assert!(!body_500.contains("/secret/derived"));
    }

    #[tokio::test]
    async fn stats_healthz_and_unknown_fallback_enforce_json_and_security_headers() {
        // Stats 200 & 500
        let (state_ok, _tx1) = test_state(
            Arc::new(FakeSearch::with_hits(Vec::new())),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let stats_resp = send_get(build_router(state_ok.clone()), "/v1/stats").await;
        assert_eq!(stats_resp.status(), StatusCode::OK);
        assert_security_headers(&stats_resp);
        let stats_json: serde_json::Value =
            serde_json::from_str(&response_text(stats_resp).await).expect("stats json");
        assert_eq!(stats_json["mode"], "search_only");

        // Healthz 200
        let health_ok = send_get(build_router(state_ok.clone()), "/healthz").await;
        assert_eq!(health_ok.status(), StatusCode::OK);
        assert_security_headers(&health_ok);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&response_text(health_ok).await)
                .expect("healthz json"),
            serde_json::json!({ "status": "ok" })
        );

        // Unknown route 404 JSON
        let fallback_resp = send_get(build_router(state_ok), "/v1/unknown/path").await;
        assert_eq!(fallback_resp.status(), StatusCode::NOT_FOUND);
        assert_security_headers(&fallback_resp);
        let fallback_json: serde_json::Value =
            serde_json::from_str(&response_text(fallback_resp).await).expect("fallback json");
        assert_eq!(fallback_json["code"], "not_found");

        // Healthz 503 + Stats 500 sanitized
        let (state_err, _tx2) = test_state(
            Arc::new(FakeSearch::with_hits(Vec::new())),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Err(ApiError::Internal(
                "secret-db-path".to_owned(),
            )))),
            Arc::new(FakeHealth { healthy: false }),
        );
        let health_503 = send_get(build_router(state_err.clone()), "/healthz").await;
        assert_eq!(health_503.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_security_headers(&health_503);
        let health_body = response_text(health_503).await;
        assert!(!health_body.contains("/secret/internal"));
        let health_json: serde_json::Value =
            serde_json::from_str(&health_body).expect("health 503 json");
        assert_eq!(health_json["code"], "service_unavailable");

        let stats_500 = send_get(build_router(state_err), "/v1/stats").await;
        assert_eq!(stats_500.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_security_headers(&stats_500);
        let stats_body = response_text(stats_500).await;
        assert!(!stats_body.contains("secret-db-path"));
    }

    #[tokio::test]
    async fn metrics_route_serves_prometheus_text_head_method_not_allowed_and_sanitized_500() {
        let state_for_get = || {
            test_state(
                Arc::new(FakeSearch::with_hits(Vec::new())),
                Arc::new(FakeLookup::new(Ok(None))),
                Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
                Arc::new(FakeHealth { healthy: true }),
            )
            .0
        };

        // GET /metrics -> 200 with Prometheus 0.0.4 media type and security headers
        let get_resp = send_get(build_router(state_for_get()), "/metrics").await;
        assert_eq!(get_resp.status(), StatusCode::OK);
        assert_eq!(
            get_resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some(CONTENT_TYPE_PROMETHEUS)
        );
        assert_security_headers(&get_resp);
        let body = response_text(get_resp).await;
        assert!(body.ends_with('\n'));
        assert!(body.contains("# HELP btindexer_mode_info "));
        assert!(body.contains("# TYPE btindexer_mode_info gauge"));
        assert!(body.contains("btindexer_mode_info{mode=\"search_only\"} 1"));
        assert!(body.contains("btindexer_store_torrents 10"));

        // HEAD /metrics -> 200 with matching headers and empty body
        let head_resp = send_method(
            build_router(state_for_get()),
            axum::http::Method::HEAD,
            "/metrics",
        )
        .await;
        assert_eq!(head_resp.status(), StatusCode::OK);
        assert_eq!(
            head_resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some(CONTENT_TYPE_PROMETHEUS)
        );
        assert_security_headers(&head_resp);
        assert_eq!(response_text(head_resp).await, "");

        // POST /metrics -> 405 Method Not Allowed with security headers
        let post_resp = send_method(
            build_router(state_for_get()),
            axum::http::Method::POST,
            "/metrics",
        )
        .await;
        assert_eq!(post_resp.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_security_headers(&post_resp);

        // GET /metrics on snapshot error -> sanitized 500 JSON (no internal path or Prometheus headers)
        let (state_err, _tx_err) = test_state(
            Arc::new(FakeSearch::with_hits(Vec::new())),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Err(ApiError::Internal(
                "secret-db-path".to_owned(),
            )))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let err_resp = send_get(build_router(state_err), "/metrics").await;
        assert_eq!(err_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            err_resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        assert_security_headers(&err_resp);
        let err_body = response_text(err_resp).await;
        assert!(!err_body.contains("secret-db-path"));
        assert!(!err_body.contains("# HELP"));
        assert!(!err_body.contains("# TYPE"));
        let err_json: ApiErrorDto = serde_json::from_str(&err_body).expect("ApiErrorDto json");
        assert_eq!(err_json.code, "internal_error");
    }

    #[tokio::test]
    async fn search_client_disconnect_drops_receiver_promptly() {
        use std::time::Duration;
        use tokio::sync::Notify;

        struct DisconnectAwareSearch {
            stream_dropped: Arc<Notify>,
        }

        impl SearchEngine for DisconnectAwareSearch {
            fn search(&self, _request: SearchRequest) -> SearchFuture<'_> {
                let stream_dropped = Arc::clone(&self.stream_dropped);
                Box::pin(async move {
                    let (tx, rx) = mpsc::channel(SEARCH_CHANNEL_CAPACITY);
                    tokio::spawn(async move {
                        if tx.send(Ok(sample_hit(1, false))).await.is_ok() {
                            tx.closed().await;
                            stream_dropped.notify_one();
                        }
                    });
                    Ok(rx)
                })
            }
        }

        let stream_dropped = Arc::new(Notify::new());
        let (state, _tx) = test_state(
            Arc::new(DisconnectAwareSearch {
                stream_dropped: Arc::clone(&stream_dropped),
            }),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );

        let resp = send_get(build_router(state), "/v1/search?q=ubuntu").await;
        assert_eq!(resp.status(), StatusCode::OK);
        let mut body = resp.into_body();
        let first_frame = body
            .frame()
            .await
            .expect("first frame")
            .expect("valid frame")
            .into_data()
            .expect("data bytes");
        assert!(
            std::str::from_utf8(&first_frame)
                .expect("utf8")
                .contains("Ubuntu 1")
        );

        // Dropping the response body simulates client disconnect mid-stream.
        drop(body);

        tokio::time::timeout(Duration::from_secs(2), stream_dropped.notified())
            .await
            .expect("search sender closed promptly after client disconnect");
    }
}
