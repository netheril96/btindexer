//! Two-phase HTTP API server (`bind` before `serve`) supporting TCP, UDS, or both simultaneously.

use std::net::SocketAddr;
#[cfg(unix)]
use std::path::{Path, PathBuf};
use std::time::Duration;

use bt_config::ApiListeners;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::api::{ApiState, build_router, wait_for_shutdown};
use crate::error::ApiError;
#[cfg(unix)]
use crate::uds::{UnixSocketGuard, bind_unix_listener};

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Bound TCP and/or Unix domain socket listeners ready to be served.
#[derive(Debug)]
pub struct BoundApiListeners {
    tcp: Option<(TcpListener, SocketAddr)>,
    #[cfg(unix)]
    unix: Option<(tokio::net::UnixListener, UnixSocketGuard, PathBuf)>,
}

impl BoundApiListeners {
    /// Returns the bound local TCP address, if TCP is enabled.
    #[must_use]
    pub const fn tcp_addr(&self) -> Option<SocketAddr> {
        match &self.tcp {
            Some((_, addr)) => Some(*addr),
            None => None,
        }
    }

    /// Returns the bound Unix domain socket path, if UDS is enabled.
    #[cfg(unix)]
    #[must_use]
    pub fn unix_path(&self) -> Option<&Path> {
        self.unix.as_ref().map(|(_, _, path)| path.as_path())
    }
}

/// Handle to running `axum::serve` listener tasks and UDS socket guards.
pub struct ApiServerHandle {
    shutdown_tx: watch::Sender<bool>,
    tasks: JoinSet<()>,
    #[cfg(unix)]
    _unix_guards: Vec<UnixSocketGuard>,
}

impl ApiServerHandle {
    /// Signals HTTP shutdown (cancelling active `/v1/search` streams immediately), awaits up to
    /// 5 seconds for listener tasks to drain, and drops UDS socket guards afterward.
    pub async fn shutdown(self) {
        self.shutdown_with_timeout(SHUTDOWN_DRAIN_TIMEOUT).await;
    }

    pub(crate) async fn shutdown_with_timeout(self, drain_timeout: Duration) {
        let _ = self.shutdown_tx.send(true);
        let mut tasks = self.tasks;
        let drain_fut = async { while tasks.join_next().await.is_some() {} };

        if tokio::time::timeout(drain_timeout, drain_fut)
            .await
            .is_err()
        {
            tracing::warn!(
                timeout_ms = drain_timeout.as_millis(),
                "HTTP API server shutdown drain timed out; aborting remaining tasks"
            );
            tasks.shutdown().await;
        }
    }
}

/// Two-phase HTTP API server builder (`bind` before `serve`).
pub struct ApiServer;

impl ApiServer {
    /// Phase 1: binds configured TCP and/or UDS listeners before any background tasks spawn.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError`] if binding TCP or UDS fails, or [`ApiError::UnixSocketUnsupported`]
    /// on non-Unix platforms when UDS is configured.
    pub async fn bind(listeners: &ApiListeners) -> Result<BoundApiListeners, ApiError> {
        match listeners {
            ApiListeners::TcpOnly(addr) => {
                let tcp = bind_tcp_listener(*addr).await?;
                Ok(BoundApiListeners {
                    tcp: Some(tcp),
                    #[cfg(unix)]
                    unix: None,
                })
            }
            ApiListeners::UnixOnly(unix_cfg) => {
                #[cfg(unix)]
                {
                    let path = unix_cfg.path.as_path().to_path_buf();
                    let (listener, guard) = bind_unix_listener(&path, unix_cfg.mode)?;
                    Ok(BoundApiListeners {
                        tcp: None,
                        unix: Some((listener, guard, path)),
                    })
                }
                #[cfg(not(unix))]
                {
                    let _ = unix_cfg;
                    Err(ApiError::UnixSocketUnsupported)
                }
            }
            ApiListeners::Both { tcp, unix } => {
                let bound_tcp = bind_tcp_listener(*tcp).await?;
                #[cfg(unix)]
                {
                    let path = unix.path.as_path().to_path_buf();
                    // If UDS bind fails, `bound_tcp` drops cleanly on return.
                    let (listener, guard) = bind_unix_listener(&path, unix.mode)?;
                    Ok(BoundApiListeners {
                        tcp: Some(bound_tcp),
                        unix: Some((listener, guard, path)),
                    })
                }
                #[cfg(not(unix))]
                {
                    drop(bound_tcp);
                    let _ = unix;
                    Err(ApiError::UnixSocketUnsupported)
                }
            }
        }
    }

    /// Phase 2: spawns `axum::serve` tasks for all bound listeners using `state` and `shutdown_tx`.
    ///
    /// Caller invariant: `state.shutdown_rx` must be subscribed to `shutdown_tx` so
    /// [`ApiServerHandle::shutdown`] cancels both listener accept loops and active `/v1/search` streams.
    #[must_use]
    pub fn serve(
        bound: BoundApiListeners,
        state: ApiState,
        shutdown_tx: watch::Sender<bool>,
    ) -> ApiServerHandle {
        let router = build_router(state);
        let mut tasks = JoinSet::new();
        #[cfg(unix)]
        let mut unix_guards = Vec::new();

        if let Some((tcp_listener, addr)) = bound.tcp {
            let app = router.clone();
            let mut rx = shutdown_tx.subscribe();
            tasks.spawn(async move {
                tracing::info!(%addr, "HTTP API TCP listener started");
                if let Err(err) = axum::serve(tcp_listener, app)
                    .with_graceful_shutdown(async move { wait_for_shutdown(&mut rx).await })
                    .await
                {
                    tracing::error!(error = %err, %addr, "HTTP API TCP listener exited with error");
                }
            });
        }

        #[cfg(unix)]
        if let Some((unix_listener, guard, path)) = bound.unix {
            unix_guards.push(guard);
            let app = router;
            let mut rx = shutdown_tx.subscribe();
            tasks.spawn(async move {
                tracing::info!(path = %path.display(), "HTTP API UDS listener started");
                if let Err(err) = axum::serve(unix_listener, app)
                    .with_graceful_shutdown(async move { wait_for_shutdown(&mut rx).await })
                    .await
                {
                    tracing::error!(error = %err, path = %path.display(), "HTTP API UDS listener exited with error");
                }
            });
        }

        ApiServerHandle {
            shutdown_tx,
            tasks,
            #[cfg(unix)]
            _unix_guards: unix_guards,
        }
    }
}

async fn bind_tcp_listener(addr: SocketAddr) -> Result<(TcpListener, SocketAddr), ApiError> {
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|source| ApiError::Bind {
            address: addr.to_string(),
            source,
        })?;
    let local_addr = listener.local_addr().map_err(|source| ApiError::Bind {
        address: addr.to_string(),
        source,
    })?;
    Ok((listener, local_addr))
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::fs;
    use std::net::{Ipv4Addr, SocketAddrV4};
    use std::sync::Arc;
    use std::time::Duration;

    #[cfg(unix)]
    use bt_config::{UnixSocketConfig, UnixSocketMode, UnixSocketPath};
    use bt_protocol::infohash::{InfoHash, InfoHashV1};
    use bt_search::{
        SEARCH_CHANNEL_CAPACITY, SearchEngine, SearchFuture, SearchHit, SearchRequest,
    };
    use bt_store::{StoredTorrent, TorrentFlags, TorrentId, TorrentWithStats};
    use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
    use tokio::net::TcpStream;
    #[cfg(unix)]
    use tokio::net::UnixStream;
    use tokio::sync::{Notify, mpsc};

    use super::*;
    use crate::api::{HealthService, LookupService, ServiceFuture, StatsService};
    use crate::cli::LookupHash;
    use crate::dto::{ServerMode, StatsDto, StoreStatsDto};
    use crate::error::LookupError;

    struct HangingStreamSearch {
        first_hit_sent: Arc<Notify>,
        stream_dropped: Arc<Notify>,
    }

    impl SearchEngine for HangingStreamSearch {
        fn search(&self, _request: SearchRequest) -> SearchFuture<'_> {
            let first_hit_sent = Arc::clone(&self.first_hit_sent);
            let stream_dropped = Arc::clone(&self.stream_dropped);
            Box::pin(async move {
                let (tx, rx) = mpsc::channel(SEARCH_CHANNEL_CAPACITY);
                let hit = SearchHit {
                    id: TorrentId::try_from_u64(1).expect("id"),
                    info_hash: InfoHash::V1(
                        "0123456789abcdef0123456789abcdef01234567"
                            .parse()
                            .expect("v1"),
                    ),
                    name: "Streaming Item".to_owned(),
                    total_size: 2048,
                    file_count: 1,
                    source: None,
                    flags: TorrentFlags::IS_SINGLE_FILE,
                    discovered_at: 1_700_000_000,
                    files: None,
                    stats: None,
                };
                tokio::spawn(async move {
                    if tx.send(Ok(hit)).await.is_ok() {
                        first_hit_sent.notify_one();
                        tx.closed().await;
                        stream_dropped.notify_one();
                    }
                });
                Ok(rx)
            })
        }
    }

    struct ReadyHealth;
    impl HealthService for ReadyHealth {
        fn check(&self) -> ServiceFuture<'_, Result<(), ApiError>> {
            Box::pin(async { Ok(()) })
        }
    }

    struct StubStats;
    impl StatsService for StubStats {
        fn snapshot(&self) -> ServiceFuture<'_, Result<StatsDto, ApiError>> {
            Box::pin(async {
                Ok(StatsDto {
                    mode: ServerMode::SearchOnly,
                    store: StoreStatsDto {
                        max_id: 1,
                        torrent_count: 1,
                        db_size_bytes: 1024,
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
                })
            })
        }
    }

    struct StubLookup;
    impl LookupService for StubLookup {
        fn lookup(
            &self,
            hash: LookupHash,
        ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, LookupError>> {
            Box::pin(async move {
                let LookupHash::V1(v1) = hash else {
                    return Ok(None);
                };
                Ok(Some(TorrentWithStats {
                    torrent: StoredTorrent {
                        id: TorrentId::try_from_u64(9).expect("id"),
                        info_hash: InfoHash::V1(v1),
                        name: "Found Torrent".to_owned(),
                        total_size: 4096,
                        file_count: 1,
                        source: None,
                        flags: TorrentFlags::IS_SINGLE_FILE,
                        discovered_at: 1_700_000_000,
                        files: Vec::new(),
                    },
                    stats: None,
                }))
            })
        }

        fn lookup_by_id(
            &self,
            _id: TorrentId,
        ) -> ServiceFuture<'_, Result<Option<TorrentWithStats>, LookupError>> {
            Box::pin(async { Ok(None) })
        }
    }

    fn loopback_zero() -> SocketAddr {
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))
    }

    #[tokio::test]
    async fn server_shutdown_promptly_cancels_in_progress_search_stream() {
        let first_hit_sent = Arc::new(Notify::new());
        let stream_dropped = Arc::new(Notify::new());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let state = ApiState {
            search: Arc::new(HangingStreamSearch {
                first_hit_sent: Arc::clone(&first_hit_sent),
                stream_dropped: Arc::clone(&stream_dropped),
            }),
            lookup: Arc::new(StubLookup),
            stats: Arc::new(StubStats),
            health: Arc::new(ReadyHealth),
            shutdown_rx,
            web_ui_dir: None,
        };

        let bound = ApiServer::bind(&ApiListeners::TcpOnly(loopback_zero()))
            .await
            .expect("bind tcp");
        let addr = bound.tcp_addr().expect("tcp addr");
        let handle = ApiServer::serve(bound, state, shutdown_tx);

        let mut stream = TcpStream::connect(addr).await.expect("connect tcp");
        stream
            .write_all(b"GET /v1/search?q=stream HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .expect("write request");

        let mut reader = BufReader::new(stream);
        // Read response headers + first NDJSON line before triggering shutdown.
        let mut seen_first_hit = false;
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                line.clear();
                let n = reader.read_line(&mut line).await.expect("read line");
                assert!(n > 0, "unexpected EOF before first hit");
                if line.contains("Streaming Item") {
                    seen_first_hit = true;
                    break;
                }
            }
        })
        .await
        .expect("received first streaming hit");
        assert!(seen_first_hit);
        first_hit_sent.notified().await;

        tokio::time::timeout(Duration::from_secs(2), handle.shutdown())
            .await
            .expect("server shutdown completes promptly");
        tokio::time::timeout(Duration::from_secs(2), stream_dropped.notified())
            .await
            .expect("search receiver dropped on shutdown");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn server_serves_raw_http_over_uds_and_dual_tcp_uds_simultaneously() {
        let dir = tempfile::Builder::new()
            .prefix("btindexer srv ")
            .tempdir()
            .expect("tempdir");
        let sock_path = dir.path().join("api.sock");
        let unix_cfg = UnixSocketConfig {
            path: UnixSocketPath::parse(sock_path.to_str().expect("utf8")).expect("uds path"),
            mode: UnixSocketMode::DEFAULT,
        };

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let state = ApiState {
            search: Arc::new(HangingStreamSearch {
                first_hit_sent: Arc::new(Notify::new()),
                stream_dropped: Arc::new(Notify::new()),
            }),
            lookup: Arc::new(StubLookup),
            stats: Arc::new(StubStats),
            health: Arc::new(ReadyHealth),
            shutdown_rx,
            web_ui_dir: None,
        };

        let bound = ApiServer::bind(&ApiListeners::Both {
            tcp: loopback_zero(),
            unix: unix_cfg,
        })
        .await
        .expect("bind both");
        let tcp_addr = bound.tcp_addr().expect("tcp addr");
        assert_eq!(bound.unix_path(), Some(sock_path.as_path()));
        let handle = ApiServer::serve(bound, state, shutdown_tx);

        // 1. Raw HTTP/1.1 request over UDS
        let mut uds = UnixStream::connect(&sock_path).await.expect("connect uds");
        uds.write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write uds request");
        let mut uds_resp = String::new();
        uds.read_to_string(&mut uds_resp)
            .await
            .expect("read uds response");
        assert!(uds_resp.starts_with("HTTP/1.1 200 OK"));
        assert!(
            uds_resp
                .to_ascii_lowercase()
                .contains("x-content-type-options: nosniff")
        );
        assert!(
            uds_resp
                .to_ascii_lowercase()
                .contains("cache-control: no-store")
        );
        assert!(uds_resp.contains(r#"{"status":"ok"}"#));

        // 2. Simultaneous TCP request
        let v1: InfoHashV1 = "0123456789abcdef0123456789abcdef01234567"
            .parse()
            .expect("v1");
        let mut tcp = TcpStream::connect(tcp_addr).await.expect("connect tcp");
        let req = format!(
            "GET /v1/torrents/{v1} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        );
        tcp.write_all(req.as_bytes()).await.expect("write tcp");
        let mut tcp_resp = String::new();
        tcp.read_to_string(&mut tcp_resp)
            .await
            .expect("read tcp response");
        assert!(tcp_resp.starts_with("HTTP/1.1 200 OK"));
        assert!(tcp_resp.contains("Found Torrent"));

        handle.shutdown().await;
        assert!(
            !sock_path.exists(),
            "UDS socket should be removed on shutdown"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn server_bind_cleans_up_tcp_when_uds_bind_fails() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let non_socket = dir.path().join("not_a_socket");
        fs::write(&non_socket, b"regular").expect("write file");

        let unix_cfg = UnixSocketConfig {
            path: UnixSocketPath::parse(non_socket.to_str().expect("utf8")).expect("uds path"),
            mode: UnixSocketMode::DEFAULT,
        };
        let err = ApiServer::bind(&ApiListeners::Both {
            tcp: loopback_zero(),
            unix: unix_cfg,
        })
        .await
        .expect_err("bind must fail when UDS target is regular file");
        assert!(matches!(err, ApiError::UnixPathNotASocket { .. }));
        assert_eq!(fs::read(&non_socket).expect("file intact"), b"regular");
    }

    #[tokio::test]
    async fn server_shutdown_partial_completion_timeout_aborts_remaining_without_panic() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct AbortFlag(Arc<AtomicBool>);
        impl Drop for AbortFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let first_done = Arc::new(AtomicBool::new(false));
        let second_dropped = Arc::new(AtomicBool::new(false));

        let mut tasks = JoinSet::new();
        let first_done_clone = Arc::clone(&first_done);
        tasks.spawn(async move {
            first_done_clone.store(true, Ordering::SeqCst);
        });
        let second_flag = AbortFlag(Arc::clone(&second_dropped));
        tasks.spawn(async move {
            let _flag = second_flag;
            std::future::pending::<()>().await;
        });

        let handle = ApiServerHandle {
            shutdown_tx,
            tasks,
            #[cfg(unix)]
            _unix_guards: Vec::new(),
        };

        tokio::time::timeout(
            Duration::from_secs(2),
            handle.shutdown_with_timeout(Duration::from_millis(50)),
        )
        .await
        .expect("partial-completion shutdown completes promptly without panic");

        assert!(first_done.load(Ordering::SeqCst));
        assert!(second_dropped.load(Ordering::SeqCst));
    }
}
