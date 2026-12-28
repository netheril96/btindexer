//! Streaming `axum` 0.8 HTTP API router, extractors, security headers, and service traits.

use std::borrow::Cow;
use std::convert::Infallible;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{FromRequestParts, Path, Query, Request, State};
use axum::handler::HandlerWithoutStateExt as _;
use axum::http::header::{
    CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, REFERRER_POLICY, X_CONTENT_TYPE_OPTIONS,
};
use axum::http::request::Parts;
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{any, get};
use bt_search::{ParsedQuery, SearchEngine, SearchError, SearchRequest, SearchStream};
use bt_store::{TorrentId, TorrentWithStats};
use futures_util::stream;
use serde::Deserialize;
use tokio::sync::watch;
use tower_http::services::ServeDir;

use crate::cli::{LookupHash, parse_lookup_hash};
pub use crate::dto::ApiSearchMode;
use crate::dto::{ApiErrorDto, HealthDto, ParseQueryDto, StatsDto, TorrentDto};
use crate::error::{ApiError, LookupError};
use crate::metrics::{CONTENT_TYPE_PROMETHEUS, render_prometheus_metrics};
use crate::web_ui::VerifiedWebUiDir;

const CONTENT_TYPE_NDJSON: &str = "application/x-ndjson";
const WEB_UI_CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; form-action 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'";
const STREAM_ERROR_NDJSON: &[u8] = br#"{"error":"search stream failed","code":"stream_error"}
"#;

/// Object-safe boxed future type alias for API service traits.
pub type ServiceFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Narrow asynchronous point-lookup boundary for `GET /v1/torrents/{hash}` and `GET /v1/torrents/by-id/{id}`.
pub trait LookupService: Send + Sync + 'static {
    /// Looks up a single torrent by v1 or v2 info-hash.
    fn lookup(
        &self,
        hash: LookupHash,
    ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, LookupError>>;

    /// Looks up a single torrent by permanent SQLite [`TorrentId`].
    fn lookup_by_id(
        &self,
        id: TorrentId,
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
    /// Verified static web UI directory, if enabled.
    pub web_ui_dir: Option<VerifiedWebUiDir>,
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

/// Query parameters for `GET /v1/search/parse`.
#[derive(Debug, Deserialize)]
struct ParseQueryParams {
    /// Raw boolean search query string.
    q: String,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ParseTorrentIdError {
    #[error("torrent ID must not be empty")]
    Empty,
    #[error("torrent ID must contain only ASCII digits")]
    NonAsciiDigits,
    #[error("torrent ID must be a positive canonical integer without leading zeros")]
    LeadingZeroOrZero,
    #[error("torrent ID out of range (1..=9223372036854775807)")]
    OutOfRange,
}

pub(crate) fn parse_torrent_id_param(raw: &str) -> Result<TorrentId, ParseTorrentIdError> {
    if raw.is_empty() {
        return Err(ParseTorrentIdError::Empty);
    }
    if !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ParseTorrentIdError::NonAsciiDigits);
    }
    if raw.starts_with('0') {
        return Err(ParseTorrentIdError::LeadingZeroOrZero);
    }
    let parsed = raw
        .parse::<u64>()
        .map_err(|_| ParseTorrentIdError::OutOfRange)?;
    TorrentId::try_from_u64(parsed).map_err(|_| ParseTorrentIdError::OutOfRange)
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

fn classify_request_path(path: &str) -> (bool, bool, bool) {
    let is_assets_path = path.starts_with("/assets/");
    if path.ends_with('/') {
        return (is_assets_path, true, false);
    }
    let last_segment = path.rsplit('/').next().unwrap_or("");
    let ext = last_segment.rsplit_once('.').map(|(_, ext)| ext);
    let implies_html =
        ext.is_some_and(|e| e.eq_ignore_ascii_case("html") || e.eq_ignore_ascii_case("htm"));
    let implies_svg = ext.is_some_and(|e| e.eq_ignore_ascii_case("svg"));
    (is_assets_path, implies_html, implies_svg)
}

async fn security_headers_middleware(request: Request, next: Next) -> Response {
    let (is_assets_path, path_implies_html, path_implies_svg) =
        classify_request_path(request.uri().path());
    let mut response = next.run(request).await;
    let status = response.status();
    let (is_html, is_svg) = match response.headers().get(CONTENT_TYPE) {
        Some(val) => val.to_str().ok().map_or((false, false), |ct| {
            let media_type = ct.split(';').next().unwrap_or("").trim();
            (
                media_type.eq_ignore_ascii_case("text/html"),
                media_type.eq_ignore_ascii_case("image/svg+xml"),
            )
        }),
        None if status == StatusCode::NOT_MODIFIED => (path_implies_html, path_implies_svg),
        None => (false, false),
    };

    let headers = response.headers_mut();
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    if is_html || is_svg {
        headers.insert(
            CONTENT_SECURITY_POLICY,
            HeaderValue::from_static(WEB_UI_CSP),
        );
    }
    let cache_control = if is_assets_path
        && !is_html
        && (status.is_success() || status == StatusCode::NOT_MODIFIED)
    {
        HeaderValue::from_static("public, max-age=31536000, immutable")
    } else {
        HeaderValue::from_static("no-store")
    };
    headers.insert(CACHE_CONTROL, cache_control);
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
        Err(err @ SearchError::UnsupportedInLinearMode { .. }) => {
            return api_error_response(
                StatusCode::BAD_REQUEST,
                err.to_string(),
                "unsupported_in_linear_mode",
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
        Err(
            err @ (SearchError::InvalidConcurrency { .. }
            | SearchError::NonMonotonicScan { .. }
            | SearchError::TaskJoin
            | SearchError::IndexMissing(_)
            | SearchError::IndexCorrupt { .. }
            | SearchError::IndexIncompatibleVersion { .. }
            | SearchError::IndexIncompatibleConfig { .. }
            | SearchError::IndexAheadOfMetadata { .. }
            | SearchError::NonMonotonicWatermark { .. }
            | SearchError::IndexLocked(_)
            | SearchError::InvalidIndexPath { .. }
            | SearchError::Tantivy(_)
            | SearchError::Io(_)
            | SearchError::Store(_)),
        ) => {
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

async fn parse_query_handler(JsonQuery(params): JsonQuery<ParseQueryParams>) -> Response {
    match ParsedQuery::parse(&params.q) {
        Ok(parsed) => (
            StatusCode::OK,
            Json(ParseQueryDto {
                ast: parsed.to_ast(),
            }),
        )
            .into_response(),
        Err(err) => api_error_response(StatusCode::BAD_REQUEST, err.to_string(), "invalid_query"),
    }
}

fn render_lookup_result(result: Result<Option<TorrentWithStats>, LookupError>) -> Response {
    match result {
        Ok(Some(torrent)) => (StatusCode::OK, Json(TorrentDto::from(torrent))).into_response(),
        Ok(None) => api_error_response(StatusCode::NOT_FOUND, "torrent not found", "not_found"),
        Err(LookupError::Unavailable) => api_error_response(
            StatusCode::NOT_IMPLEMENTED,
            "point lookup is unavailable",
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

async fn lookup_torrent_by_id_handler(
    State(state): State<ApiState>,
    raw_id: Result<Path<String>, PathRejection>,
) -> Response {
    let Ok(Path(raw_id)) = raw_id else {
        return api_error_response(
            StatusCode::BAD_REQUEST,
            ParseTorrentIdError::NonAsciiDigits.to_string(),
            "invalid_torrent_id",
        );
    };
    let id = match parse_torrent_id_param(&raw_id) {
        Ok(parsed) => parsed,
        Err(err) => {
            return api_error_response(
                StatusCode::BAD_REQUEST,
                err.to_string(),
                "invalid_torrent_id",
            );
        }
    };

    render_lookup_result(state.lookup.lookup_by_id(id).await)
}

async fn lookup_torrent_handler(
    State(state): State<ApiState>,
    raw_hash: Result<Path<String>, PathRejection>,
) -> Response {
    let Ok(Path(raw_hash)) = raw_hash else {
        return api_error_response(
            StatusCode::BAD_REQUEST,
            "invalid infohash path encoding",
            "invalid_infohash",
        );
    };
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

    render_lookup_result(state.lookup.lookup(hash).await)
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
        Ok(()) => (StatusCode::OK, Json(HealthDto::ok())).into_response(),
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

/// Constructs the `axum` 0.8 HTTP API [`Router`] with security headers, optional static web UI
/// serving on `/`, and JSON error fallbacks.
pub fn build_router(state: ApiState) -> Router {
    let base = Router::new()
        .route("/v1/search", get(search_handler))
        .route("/v1/search/parse", get(parse_query_handler))
        .route("/v1/torrents/by-id/{id}", get(lookup_torrent_by_id_handler))
        .route("/v1/torrents/by-id", any(not_found_handler))
        .route("/v1/torrents/by-id/", any(not_found_handler))
        .route("/v1/torrents/{hash}", get(lookup_torrent_handler))
        .route("/v1/stats", get(stats_handler))
        .route("/v1", any(not_found_handler))
        .route("/v1/", any(not_found_handler))
        .route("/v1/{*rest}", any(not_found_handler))
        .route("/metrics", get(metrics_handler))
        .route("/healthz", get(healthz_handler));

    let router = match state.web_ui_dir {
        Some(ref verified) => {
            let serve_dir = ServeDir::new(verified.as_path())
                .append_index_html_on_directories(true)
                .not_found_service(not_found_handler.into_service());
            base.fallback_service(serve_dir)
        }
        None => base.fallback(not_found_handler),
    };

    router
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
    use bt_search::{SEARCH_CHANNEL_CAPACITY, SearchFuture, SearchHit, SearchMode};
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
        recorded_hashes: Mutex<Vec<LookupHash>>,
        recorded_ids: Mutex<Vec<TorrentId>>,
        result: Mutex<Option<Result<Option<TorrentWithStats>, LookupError>>>,
    }

    impl FakeLookup {
        fn new(res: Result<Option<TorrentWithStats>, LookupError>) -> Self {
            Self {
                recorded_hashes: Mutex::new(Vec::new()),
                recorded_ids: Mutex::new(Vec::new()),
                result: Mutex::new(Some(res)),
            }
        }

        fn recorded_hashes(&self) -> Vec<LookupHash> {
            self.recorded_hashes.lock().expect("lock").clone()
        }

        fn recorded_ids(&self) -> Vec<TorrentId> {
            self.recorded_ids.lock().expect("lock").clone()
        }
    }

    impl LookupService for FakeLookup {
        fn lookup(
            &self,
            hash: LookupHash,
        ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, LookupError>> {
            self.recorded_hashes.lock().expect("lock").push(hash);
            let res = self
                .result
                .lock()
                .expect("lock")
                .take()
                .expect("single call");
            Box::pin(async move { res })
        }

        fn lookup_by_id(
            &self,
            id: TorrentId,
        ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, LookupError>> {
            self.recorded_ids.lock().expect("lock").push(id);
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
                web_ui_dir: None,
            },
            shutdown_tx,
        )
    }

    fn test_state_with_web_ui(web_ui_dir: Option<VerifiedWebUiDir>) -> ApiState {
        let (mut state, _tx) = test_state(
            Arc::new(FakeSearch::with_hits(Vec::new())),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        state.web_ui_dir = web_ui_dir;
        state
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
                .get(REFERRER_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some("no-referrer")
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
        assert_eq!(json_501["error"], "point lookup is unavailable");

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

    #[tokio::test]
    async fn web_ui_serves_html_svg_and_immutable_assets_with_csp_and_cache_headers() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let web_ui = tmp.path().join("webui");
        std::fs::create_dir_all(web_ui.join("assets")).expect("create assets");
        std::fs::write(
            web_ui.join("index.html"),
            "<!doctype html><title>UI</title>",
        )
        .expect("index.html");
        std::fs::write(
            web_ui.join("favicon.svg"),
            "<svg xmlns=\"http://www.w3.org/2000/svg\"/>",
        )
        .expect("favicon.svg");
        std::fs::write(web_ui.join("assets/app-abc123.js"), "console.log('ok');").expect("app.js");
        std::fs::write(web_ui.join("assets/sneaky.html"), "<h1>sneaky</h1>").expect("sneaky.html");

        let verified =
            VerifiedWebUiDir::open_existing(&web_ui, &[], tmp.path()).expect("verified webui");
        let router = || build_router(test_state_with_web_ui(Some(verified.clone())));

        // GET / -> 200 index.html + CSP + Referrer-Policy + no-store + nosniff
        let root_get = send_get(router(), "/").await;
        assert_eq!(root_get.status(), StatusCode::OK);
        assert_security_headers(&root_get);
        assert_eq!(
            root_get
                .headers()
                .get(CONTENT_SECURITY_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some(WEB_UI_CSP)
        );
        assert!(response_text(root_get).await.contains("<title>UI</title>"));

        // HEAD / -> 200 + CSP + Referrer-Policy + empty body
        let root_head = send_method(router(), axum::http::Method::HEAD, "/").await;
        assert_eq!(root_head.status(), StatusCode::OK);
        assert_security_headers(&root_head);
        assert_eq!(
            root_head
                .headers()
                .get(CONTENT_SECURITY_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some(WEB_UI_CSP)
        );
        assert_eq!(response_text(root_head).await, "");

        // GET /favicon.svg -> 200 image/svg+xml + CSP + Referrer-Policy + no-store
        let svg_get = send_get(router(), "/favicon.svg").await;
        assert_eq!(svg_get.status(), StatusCode::OK);
        assert_security_headers(&svg_get);
        assert!(
            svg_get
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.to_ascii_lowercase().starts_with("image/svg+xml"))
        );
        assert_eq!(
            svg_get
                .headers()
                .get(CONTENT_SECURITY_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some(WEB_UI_CSP)
        );

        // GET /assets/app-abc123.js -> 200 + immutable Cache-Control + nosniff + Referrer-Policy
        let js_get = send_get(router(), "/assets/app-abc123.js").await;
        assert_eq!(js_get.status(), StatusCode::OK);
        assert_eq!(
            js_get
                .headers()
                .get(X_CONTENT_TYPE_OPTIONS)
                .and_then(|v| v.to_str().ok()),
            Some("nosniff")
        );
        assert_eq!(
            js_get
                .headers()
                .get(REFERRER_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some("no-referrer")
        );
        assert_eq!(
            js_get
                .headers()
                .get(CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("public, max-age=31536000, immutable")
        );
        assert!(js_get.headers().get(CONTENT_SECURITY_POLICY).is_none());

        // GET /assets/sneaky.html -> 200 + no-store + CSP (!is_html guard)
        let sneaky_get = send_get(router(), "/assets/sneaky.html").await;
        assert_eq!(sneaky_get.status(), StatusCode::OK);
        assert_security_headers(&sneaky_get);
        assert_eq!(
            sneaky_get
                .headers()
                .get(CONTENT_SECURITY_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some(WEB_UI_CSP)
        );
    }

    #[tokio::test]
    async fn web_ui_error_fallbacks_methods_traversal_and_disabled_mode() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        std::fs::write(tmp.path().join("secret.txt"), "top-secret").expect("secret.txt");
        let web_ui = tmp.path().join("webui");
        std::fs::create_dir_all(&web_ui).expect("create webui");
        std::fs::write(web_ui.join("index.html"), "<!doctype html><h1>ok</h1>")
            .expect("index.html");

        let verified =
            VerifiedWebUiDir::open_existing(&web_ui, &[], tmp.path()).expect("verified webui");
        let router = || build_router(test_state_with_web_ui(Some(verified.clone())));

        // Missing asset and /v1* catch-alls return JSON 404 ApiErrorDto with no-store.
        for (method, uri) in [
            (axum::http::Method::GET, "/assets/missing.js"),
            (axum::http::Method::GET, "/v1"),
            (axum::http::Method::GET, "/v1/"),
            (axum::http::Method::POST, "/v1/"),
            (axum::http::Method::GET, "/v1/unknown"),
            (axum::http::Method::POST, "/v1/unknown"),
        ] {
            let resp = send_method(router(), method.clone(), uri).await;
            assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{method} {uri}");
            assert_security_headers(&resp);
            let dto: ApiErrorDto =
                serde_json::from_str(&response_text(resp).await).expect("ApiErrorDto json");
            assert_eq!(dto.code, "not_found", "{method} {uri}");
        }

        // POST /v1/search and POST / -> 405 Method Not Allowed with security headers
        for uri in ["/v1/search", "/"] {
            let resp = send_method(router(), axum::http::Method::POST, uri).await;
            assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED, "POST {uri}");
            assert_security_headers(&resp);
        }

        // Path traversal never serves outside secret.txt (returns 400 or JSON 404)
        for uri in ["/../secret.txt", "/%2e%2e/secret.txt"] {
            let resp = send_get(router(), uri).await;
            assert!(
                matches!(
                    resp.status(),
                    StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND
                ),
                "unexpected status for traversal {uri}: {}",
                resp.status()
            );
            assert_security_headers(&resp);
            let body = response_text(resp).await;
            assert!(
                !body.contains("top-secret"),
                "traversal leaked secret on {uri}"
            );
        }

        // web_ui_dir: None -> GET / returns JSON 404 ApiErrorDto
        let no_ui_resp = send_get(build_router(test_state_with_web_ui(None)), "/").await;
        assert_eq!(no_ui_resp.status(), StatusCode::NOT_FOUND);
        assert_security_headers(&no_ui_resp);
        let dto: ApiErrorDto =
            serde_json::from_str(&response_text(no_ui_resp).await).expect("ApiErrorDto json");
        assert_eq!(dto.code, "not_found");
    }

    #[tokio::test]
    async fn web_ui_304_not_modified_preserves_csp_and_cache_policy() {
        use axum::http::header::{IF_MODIFIED_SINCE, LAST_MODIFIED};

        let tmp = tempfile::TempDir::new().expect("tempdir");
        let web_ui = tmp.path().join("webui");
        std::fs::create_dir_all(web_ui.join("assets")).expect("create assets");
        std::fs::write(web_ui.join("index.html"), "<!doctype html><h1>root</h1>")
            .expect("index.html");
        std::fs::write(web_ui.join("assets/app-abc123.js"), "console.log('ok');").expect("app.js");
        std::fs::write(web_ui.join("assets/sneaky.html"), "<h1>sneaky</h1>").expect("sneaky.html");
        std::fs::write(
            web_ui.join("assets/icon.svg"),
            "<svg xmlns=\"http://www.w3.org/2000/svg\"/>",
        )
        .expect("icon.svg");

        let verified =
            VerifiedWebUiDir::open_existing(&web_ui, &[], tmp.path()).expect("verified webui");
        let router = || build_router(test_state_with_web_ui(Some(verified.clone())));

        let send_304 = |uri: &str| {
            let r1 = router();
            let r2 = router();
            let uri_owned = uri.to_owned();
            async move {
                let first = send_get(r1, &uri_owned).await;
                assert_eq!(first.status(), StatusCode::OK);
                let lm = first
                    .headers()
                    .get(LAST_MODIFIED)
                    .expect("Last-Modified")
                    .to_str()
                    .expect("utf8")
                    .to_owned();
                let req = Request::builder()
                    .method(axum::http::Method::GET)
                    .uri(&uri_owned)
                    .header(IF_MODIFIED_SINCE, lm)
                    .body(Body::empty())
                    .expect("request");
                (first, r2.oneshot(req).await.expect("response"))
            }
        };

        // 1. /assets/app-abc123.js -> 304 + immutable, no CSP
        let (_, js_304) = send_304("/assets/app-abc123.js").await;
        assert_eq!(js_304.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(
            js_304
                .headers()
                .get(CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("public, max-age=31536000, immutable")
        );
        assert!(js_304.headers().get(CONTENT_SECURITY_POLICY).is_none());

        // 2. /assets/sneaky.html -> 304 + no-store + CSP
        let (_, html_304) = send_304("/assets/sneaky.html").await;
        assert_eq!(html_304.status(), StatusCode::NOT_MODIFIED);
        assert_security_headers(&html_304);
        assert_eq!(
            html_304
                .headers()
                .get(CONTENT_SECURITY_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some(WEB_UI_CSP)
        );

        // 3. /assets/icon.svg -> 200 & 304 + CSP + immutable
        let (svg_200, svg_304) = send_304("/assets/icon.svg").await;
        for resp in [&svg_200, &svg_304] {
            assert_eq!(
                resp.headers()
                    .get(CACHE_CONTROL)
                    .and_then(|v| v.to_str().ok()),
                Some("public, max-age=31536000, immutable")
            );
            assert_eq!(
                resp.headers()
                    .get(CONTENT_SECURITY_POLICY)
                    .and_then(|v| v.to_str().ok()),
                Some(WEB_UI_CSP)
            );
        }
        assert_eq!(svg_304.status(), StatusCode::NOT_MODIFIED);
    }

    #[tokio::test]
    async fn web_ui_directory_handling_and_v1_shadow_precedence() {
        use axum::http::header::LOCATION;

        let tmp = tempfile::TempDir::new().expect("tempdir");
        let web_ui = tmp.path().join("webui");
        std::fs::create_dir_all(web_ui.join("assets")).expect("create assets");
        std::fs::create_dir_all(web_ui.join("sub")).expect("create sub");
        std::fs::create_dir_all(web_ui.join("v1")).expect("create v1");
        std::fs::write(web_ui.join("index.html"), "<!doctype html><h1>root</h1>")
            .expect("index.html");
        std::fs::write(web_ui.join("sub/index.html"), "<!doctype html><h1>sub</h1>")
            .expect("sub/index.html");
        std::fs::write(web_ui.join("v1/shadow.txt"), "should never be served")
            .expect("v1/shadow.txt");

        let verified =
            VerifiedWebUiDir::open_existing(&web_ui, &[], tmp.path()).expect("verified webui");
        let router = || build_router(test_state_with_web_ui(Some(verified.clone())));

        // 1. /assets/ without index.html -> JSON 404 + no-store
        let assets_dir = send_get(router(), "/assets/").await;
        assert_eq!(assets_dir.status(), StatusCode::NOT_FOUND);
        assert_security_headers(&assets_dir);
        let assets_dto: ApiErrorDto =
            serde_json::from_str(&response_text(assets_dir).await).expect("ApiErrorDto");
        assert_eq!(assets_dto.code, "not_found");

        // 2. /sub/ with sub/index.html -> 200 + CSP + no-store
        let sub_slash = send_get(router(), "/sub/").await;
        assert_eq!(sub_slash.status(), StatusCode::OK);
        assert_security_headers(&sub_slash);
        assert_eq!(
            sub_slash
                .headers()
                .get(CONTENT_SECURITY_POLICY)
                .and_then(|v| v.to_str().ok()),
            Some(WEB_UI_CSP)
        );

        // 3. /sub -> 307 redirect to /sub/ + no-store
        let sub_no_slash = send_get(router(), "/sub").await;
        assert_eq!(sub_no_slash.status(), StatusCode::TEMPORARY_REDIRECT);
        assert_security_headers(&sub_no_slash);
        assert_eq!(
            sub_no_slash
                .headers()
                .get(LOCATION)
                .and_then(|v| v.to_str().ok()),
            Some("/sub/")
        );

        // 4. /v1/* route precedence beats colliding v1/shadow.txt in web_ui_dir
        let v1_shadow = send_get(router(), "/v1/shadow.txt").await;
        assert_eq!(v1_shadow.status(), StatusCode::NOT_FOUND);
        assert_security_headers(&v1_shadow);
        let shadow_dto: ApiErrorDto =
            serde_json::from_str(&response_text(v1_shadow).await).expect("ApiErrorDto");
        assert_eq!(shadow_dto.code, "not_found");
    }

    #[test]
    fn parse_torrent_id_param_validates_canonical_bounds_and_rejects_malformed_inputs() {
        assert_eq!(
            parse_torrent_id_param("1"),
            Ok(TorrentId::try_from_u64(1).expect("id 1"))
        );
        assert_eq!(
            parse_torrent_id_param("9223372036854775807"),
            Ok(TorrentId::try_from_i64(i64::MAX).expect("max id"))
        );

        assert_eq!(parse_torrent_id_param(""), Err(ParseTorrentIdError::Empty));
        for non_ascii in ["-1", "+1", " 1", "1 ", "1_000", "0abc", "abc", "١", "१"] {
            assert_eq!(
                parse_torrent_id_param(non_ascii),
                Err(ParseTorrentIdError::NonAsciiDigits),
                "input={non_ascii:?}"
            );
        }
        for leading_zero in ["0", "00", "01"] {
            assert_eq!(
                parse_torrent_id_param(leading_zero),
                Err(ParseTorrentIdError::LeadingZeroOrZero),
                "input={leading_zero:?}"
            );
        }
        let too_long = "9".repeat(100);
        for out_of_range in ["9223372036854775808", "18446744073709551615", &too_long] {
            assert_eq!(
                parse_torrent_id_param(out_of_range),
                Err(ParseTorrentIdError::OutOfRange),
                "input={out_of_range:?}"
            );
        }
    }

    fn sample_by_id_stored_torrent() -> TorrentWithStats {
        TorrentWithStats {
            torrent: StoredTorrent {
                id: TorrentId::try_from_u64(42).expect("id"),
                info_hash: InfoHash::Hybrid {
                    v1: sample_v1(),
                    v2: sample_v2(),
                },
                name: "Fedora Workstation".to_owned(),
                total_size: 2_500_000,
                file_count: 1,
                source: Some("dht".to_owned()),
                flags: TorrentFlags::IS_HYBRID,
                discovered_at: 1_700_000_000,
                files: vec![TorrentFile {
                    path: "fedora.iso".to_owned(),
                    size: 2_500_000,
                }],
            },
            stats: Some(SwarmStats {
                last_seen_at: 1_700_000_100,
                discovery_peers: 8,
                passive_hits_total: 4,
                recent_activity_milli: 2_500,
            }),
        }
    }

    #[tokio::test]
    async fn lookup_by_id_route_covers_200_head_404_405_501_503_and_sanitized_500() {
        let state_for = |lookup: Arc<FakeLookup>| {
            test_state(
                Arc::new(FakeSearch::with_hits(Vec::new())),
                lookup,
                Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
                Arc::new(FakeHealth { healthy: true }),
            )
            .0
        };

        // 200 OK with files + stats + recorded TorrentId
        let lookup_200 = Arc::new(FakeLookup::new(Ok(Some(sample_by_id_stored_torrent()))));
        let resp_200 = send_get(
            build_router(state_for(Arc::clone(&lookup_200))),
            "/v1/torrents/by-id/42",
        )
        .await;
        assert_eq!(resp_200.status(), StatusCode::OK);
        assert_security_headers(&resp_200);
        assert_eq!(
            lookup_200.recorded_ids(),
            vec![TorrentId::try_from_u64(42).expect("id 42")]
        );
        let json_200: serde_json::Value =
            serde_json::from_str(&response_text(resp_200).await).expect("json 200");
        assert_eq!(json_200["id"], 42);
        assert_eq!(json_200["files"][0]["path"], "fedora.iso");
        assert_eq!(json_200["stats"]["discovery_peers"], 8);

        // HEAD /v1/torrents/by-id/1 -> 200 empty body
        let lookup_head = Arc::new(FakeLookup::new(Ok(Some(sample_by_id_stored_torrent()))));
        let resp_head = send_method(
            build_router(state_for(Arc::clone(&lookup_head))),
            axum::http::Method::HEAD,
            "/v1/torrents/by-id/1",
        )
        .await;
        assert_eq!(resp_head.status(), StatusCode::OK);
        assert_security_headers(&resp_head);
        assert_eq!(response_text(resp_head).await, "");
        assert_eq!(
            lookup_head.recorded_ids(),
            vec![TorrentId::try_from_u64(1).expect("id 1")]
        );

        // 404 not_found (records TorrentId)
        let lookup_404 = Arc::new(FakeLookup::new(Ok(None)));
        let resp_404 = send_get(
            build_router(state_for(Arc::clone(&lookup_404))),
            "/v1/torrents/by-id/99",
        )
        .await;
        assert_eq!(resp_404.status(), StatusCode::NOT_FOUND);
        assert_security_headers(&resp_404);
        assert_eq!(
            lookup_404.recorded_ids(),
            vec![TorrentId::try_from_u64(99).expect("id 99")]
        );
        let json_404: ApiErrorDto =
            serde_json::from_str(&response_text(resp_404).await).expect("json 404");
        assert_eq!(json_404.code, "not_found");

        // 405 Method Not Allowed
        let lookup_405 = Arc::new(FakeLookup::new(Ok(None)));
        let resp_405 = send_method(
            build_router(state_for(Arc::clone(&lookup_405))),
            axum::http::Method::POST,
            "/v1/torrents/by-id/1",
        )
        .await;
        assert_eq!(resp_405.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_security_headers(&resp_405);
        assert_eq!(lookup_405.recorded_ids(), [] as [TorrentId; 0]);

        // 501, 503, and sanitized 500
        for (err, expected_status, expected_code) in [
            (
                LookupError::Unavailable,
                StatusCode::NOT_IMPLEMENTED,
                "lookup_unavailable",
            ),
            (
                LookupError::Cancelled,
                StatusCode::SERVICE_UNAVAILABLE,
                "service_unavailable",
            ),
            (
                LookupError::Store(StoreError::DerivedMissing(PathBuf::from(
                    "/secret/derived/dir",
                ))),
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
            ),
        ] {
            let lookup_err = Arc::new(FakeLookup::new(Err(err)));
            let resp = send_get(build_router(state_for(lookup_err)), "/v1/torrents/by-id/1").await;
            assert_eq!(resp.status(), expected_status);
            assert_security_headers(&resp);
            let body = response_text(resp).await;
            assert!(!body.contains("/secret/derived"));
            let dto: ApiErrorDto = serde_json::from_str(&body).expect("err dto");
            assert_eq!(dto.code, expected_code);
        }
    }

    #[tokio::test]
    async fn lookup_by_id_rejects_invalid_ids_and_non_matching_subpaths_and_preserves_hash_route() {
        for raw_bad in [
            "0",
            "01",
            "-1",
            "abc",
            "9223372036854775808",
            "%FF",
            "%201",
            "%2B1",
        ] {
            let lookup = Arc::new(FakeLookup::new(Ok(None)));
            let (state, _tx) = test_state(
                Arc::new(FakeSearch::with_hits(Vec::new())),
                Arc::clone(&lookup) as Arc<dyn LookupService>,
                Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
                Arc::new(FakeHealth { healthy: true }),
            );
            let resp = send_get(
                build_router(state),
                &format!("/v1/torrents/by-id/{raw_bad}"),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "bad={raw_bad}");
            assert_eq!(
                resp.headers()
                    .get(CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok()),
                Some("application/json")
            );
            assert_security_headers(&resp);
            assert_eq!(lookup.recorded_ids(), [] as [TorrentId; 0], "bad={raw_bad}");
            let dto: ApiErrorDto =
                serde_json::from_str(&response_text(resp).await).expect("bad dto");
            assert_eq!(dto.code, "invalid_torrent_id", "bad={raw_bad}");
        }

        let tmp = tempfile::TempDir::new().expect("tempdir");
        let web_ui = tmp.path().join("webui");
        std::fs::create_dir_all(&web_ui).expect("create webui");
        std::fs::write(web_ui.join("index.html"), "<!doctype html><h1>ui</h1>")
            .expect("index.html");
        let verified =
            VerifiedWebUiDir::open_existing(&web_ui, &[], tmp.path()).expect("verified webui");

        for web_ui_opt in [None, Some(verified)] {
            for (method, uri) in [
                (axum::http::Method::GET, "/v1/torrents/by-id"),
                (axum::http::Method::POST, "/v1/torrents/by-id"),
                (axum::http::Method::GET, "/v1/torrents/by-id/"),
                (axum::http::Method::POST, "/v1/torrents/by-id/"),
                (axum::http::Method::GET, "/v1/torrents/by-id/1/"),
                (axum::http::Method::POST, "/v1/torrents/by-id/1/"),
                (axum::http::Method::GET, "/v1/torrents/by-id/1/extra"),
                (axum::http::Method::POST, "/v1/torrents/by-id/1/extra"),
            ] {
                let lookup = Arc::new(FakeLookup::new(Ok(None)));
                let (mut state, _tx) = test_state(
                    Arc::new(FakeSearch::with_hits(Vec::new())),
                    Arc::clone(&lookup) as Arc<dyn LookupService>,
                    Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
                    Arc::new(FakeHealth { healthy: true }),
                );
                state.web_ui_dir = web_ui_opt.clone();
                let resp = send_method(build_router(state), method.clone(), uri).await;
                assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{method} {uri}");
                assert_security_headers(&resp);
                assert_eq!(
                    lookup.recorded_ids(),
                    [] as [TorrentId; 0],
                    "{method} {uri}"
                );
                let dto: ApiErrorDto =
                    serde_json::from_str(&response_text(resp).await).expect("404 dto");
                assert_eq!(dto.code, "not_found", "{method} {uri}");
            }
        }

        // Existing /v1/torrents/{hash} route stays intact for valid hash and numeric invalid_infohash.
        let (state_bad_hash, _tx) = test_state(
            Arc::new(FakeSearch::with_hits(Vec::new())),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let resp_bad_hash = send_get(build_router(state_bad_hash), "/v1/torrents/123").await;
        assert_eq!(resp_bad_hash.status(), StatusCode::BAD_REQUEST);
        let bad_hash_dto: ApiErrorDto =
            serde_json::from_str(&response_text(resp_bad_hash).await).expect("bad hash dto");
        assert_eq!(bad_hash_dto.code, "invalid_infohash");

        let (state_ok_hash, _tx) = test_state(
            Arc::new(FakeSearch::with_hits(Vec::new())),
            Arc::new(FakeLookup::new(Ok(Some(sample_by_id_stored_torrent())))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let resp_ok_hash = send_get(
            build_router(state_ok_hash),
            &format!("/v1/torrents/{}", sample_v1()),
        )
        .await;
        assert_eq!(resp_ok_hash.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn parse_query_endpoint_ast_methods_and_search_parity() {
        // 1. 200 OK covering all 8 QueryAstNode variants + security headers + zero SearchEngine calls.
        let search_disabled = Arc::new(FakeSearch::with_err(SearchError::SearchIndexDisabled));
        let (state, _tx) = test_state(
            Arc::clone(&search_disabled) as Arc<dyn SearchEngine>,
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let q = r#"NOT "alpha beta" OR (name:NEAR@2(ubuntu "24.04")^3 AND ANY@2(mkv mp4 flac))"#;
        let encoded_q = "NOT%20%22alpha%20beta%22%20OR%20(name%3ANEAR%402(ubuntu%20%2224.04%22)%5E3%20AND%20ANY%402(mkv%20mp4%20flac))";
        let resp = send_get(
            build_router(state),
            &format!("/v1/search/parse?q={encoded_q}"),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_security_headers(&resp);
        let dto: ParseQueryDto = serde_json::from_str(&response_text(resp).await).expect("dto");
        assert_eq!(dto.ast, ParsedQuery::parse(q).unwrap().to_ast());
        assert!(
            search_disabled
                .recorded_requests
                .lock()
                .expect("lock")
                .is_empty(),
            "/v1/search/parse must not invoke SearchEngine::search"
        );

        // 2. HEAD /v1/search/parse -> 200 OK with empty body + security headers.
        let (state_head, _tx) = test_state(
            Arc::new(FakeSearch::with_hits(Vec::new())),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let head_resp = send_method(
            build_router(state_head),
            axum::http::Method::HEAD,
            "/v1/search/parse?q=ubuntu",
        )
        .await;
        assert_eq!(head_resp.status(), StatusCode::OK);
        assert_security_headers(&head_resp);
        assert_eq!(response_text(head_resp).await, "");

        // 3. Invalid queries match /v1/search `error` and `code` identically.
        for encoded_bad in ["NOT%20name%3Aubuntu", "%22unclosed"] {
            let (s1, _tx1) = test_state(
                Arc::new(FakeSearch::with_hits(Vec::new())),
                Arc::new(FakeLookup::new(Ok(None))),
                Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
                Arc::new(FakeHealth { healthy: true }),
            );
            let (s2, _tx2) = test_state(
                Arc::new(FakeSearch::with_hits(Vec::new())),
                Arc::new(FakeLookup::new(Ok(None))),
                Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
                Arc::new(FakeHealth { healthy: true }),
            );
            let parse_err = send_get(
                build_router(s1),
                &format!("/v1/search/parse?q={encoded_bad}"),
            )
            .await;
            let search_err =
                send_get(build_router(s2), &format!("/v1/search?q={encoded_bad}")).await;
            assert_eq!(parse_err.status(), StatusCode::BAD_REQUEST);
            assert_eq!(search_err.status(), StatusCode::BAD_REQUEST);
            assert_security_headers(&parse_err);
            let parse_dto: ApiErrorDto =
                serde_json::from_str(&response_text(parse_err).await).expect("parse error");
            let search_dto: ApiErrorDto =
                serde_json::from_str(&response_text(search_err).await).expect("search error");
            assert_eq!(parse_dto.code, "invalid_query");
            assert_eq!(parse_dto, search_dto);
        }
    }

    #[tokio::test]
    async fn parse_query_endpoint_routing_web_ui_and_linear_unsupported_error() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let web_ui = tmp.path().join("webui");
        std::fs::create_dir_all(web_ui.join("v1/search")).expect("create v1/search");
        std::fs::write(web_ui.join("index.html"), "<!doctype html><h1>ui</h1>")
            .expect("index.html");
        std::fs::write(web_ui.join("v1/search/parse"), "shadowed static file")
            .expect("static v1/search/parse");

        let verified =
            VerifiedWebUiDir::open_existing(&web_ui, &[], tmp.path()).expect("verified webui");
        let router = || build_router(test_state_with_web_ui(Some(verified.clone())));

        // Static file in `web_ui_dir` must never shadow `GET /v1/search/parse`.
        let ok = send_get(router(), "/v1/search/parse?q=ubuntu").await;
        assert_eq!(ok.status(), StatusCode::OK);
        let dto: ParseQueryDto = serde_json::from_str(&response_text(ok).await).expect("dto");
        assert_eq!(dto.ast, ParsedQuery::parse("ubuntu").unwrap().to_ast());

        // Missing `q` -> 400 `invalid_query_params`.
        let missing_q = send_get(router(), "/v1/search/parse").await;
        assert_eq!(missing_q.status(), StatusCode::BAD_REQUEST);
        assert_security_headers(&missing_q);
        let missing_dto: ApiErrorDto =
            serde_json::from_str(&response_text(missing_q).await).expect("missing q dto");
        assert_eq!(missing_dto.code, "invalid_query_params");

        // POST /v1/search/parse -> 405 Method Not Allowed with security headers.
        let post_resp = send_method(
            router(),
            axum::http::Method::POST,
            "/v1/search/parse?q=ubuntu",
        )
        .await;
        assert_eq!(post_resp.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_security_headers(&post_resp);

        // Trailing slash `/v1/search/parse/` -> 404 `not_found`.
        let slash_resp = send_get(router(), "/v1/search/parse/?q=ubuntu").await;
        assert_eq!(slash_resp.status(), StatusCode::NOT_FOUND);
        assert_security_headers(&slash_resp);
        let slash_dto: ApiErrorDto =
            serde_json::from_str(&response_text(slash_resp).await).expect("404 dto");
        assert_eq!(slash_dto.code, "not_found");

        // `GET /v1/search?q=NEAR@2(a+b)&mode=linear` -> 400 `unsupported_in_linear_mode`.
        let (state_lin, _tx) = test_state(
            Arc::new(FakeSearch::with_err(SearchError::UnsupportedInLinearMode {
                feature: "NEAR@N",
            })),
            Arc::new(FakeLookup::new(Ok(None))),
            Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
            Arc::new(FakeHealth { healthy: true }),
        );
        let lin_resp = send_get(
            build_router(state_lin),
            "/v1/search?q=NEAR%402(a+b)&mode=linear",
        )
        .await;
        assert_eq!(lin_resp.status(), StatusCode::BAD_REQUEST);
        assert_security_headers(&lin_resp);
        let lin_dto: ApiErrorDto =
            serde_json::from_str(&response_text(lin_resp).await).expect("linear err dto");
        assert_eq!(lin_dto.code, "unsupported_in_linear_mode");
    }

    #[tokio::test]
    async fn lookup_torrent_rejects_non_utf8_path_with_json_invalid_infohash() {
        for raw_bad in ["%FF", "abc%FEdef"] {
            let lookup = Arc::new(FakeLookup::new(Ok(None)));
            let (state, _tx) = test_state(
                Arc::new(FakeSearch::with_hits(Vec::new())),
                Arc::clone(&lookup) as Arc<dyn LookupService>,
                Arc::new(FakeStats::new(Ok(sample_stats_dto()))),
                Arc::new(FakeHealth { healthy: true }),
            );

            let resp = send_get(build_router(state), &format!("/v1/torrents/{raw_bad}")).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "bad={raw_bad}");
            assert_eq!(
                resp.headers()
                    .get(CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok()),
                Some("application/json"),
                "bad={raw_bad}"
            );
            assert_security_headers(&resp);
            assert!(
                lookup.recorded_hashes().is_empty(),
                "LookupService must not be invoked for invalid path {raw_bad}"
            );

            let dto: ApiErrorDto =
                serde_json::from_str(&response_text(resp).await).expect("json error dto");
            assert_eq!(dto.code, "invalid_infohash", "bad={raw_bad}");
            assert!(!dto.error.trim().is_empty(), "bad={raw_bad}");
        }
    }
}
