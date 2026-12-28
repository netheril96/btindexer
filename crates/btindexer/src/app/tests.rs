use std::ffi::{OsStr, OsString};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use bt_config::{
    ApiConfigResolved, ApiListeners, ConfigSource, DEFAULT_MAX_CONCURRENT_SEARCHES,
    DEFAULT_SCAN_CHUNK_SIZE, HostResources, MemorySizeMb, SearchConfigResolved, StorageKind,
    WebUiDir, current_unix_secs, load_from_str,
};
use bt_crawler::{CrawlerMetrics, CrawlerMetricsSnapshot, CrawlerShutdownReport};
use bt_dht::{DhtMetrics, save_persisted_nodes};
use bt_metainfo::MetainfoMetrics;
use bt_protocol::infohash::{InfoHash, InfoHashV1};
use bt_search::{
    CompositeSearchEngine, LiveStatsLookup, SearchError, SearchIndexReader, SearchIndexWriter,
    SqliteSourceFactory, StatsLookup,
};
use bt_store::{
    BackfillCancellation, NewTorrentRecord, PrewarmOutcome, PrewarmReport, ReadOnlyLookupStore,
    SqliteMetadataReader, StoreError, StoredFilesLayout, TorrentId, TorrentStore,
    WalCheckpointStats,
};
use tempfile::TempDir;
use tokio::sync::watch;

use crate::api::{HealthService, LookupService, StatsService};
use crate::cli::{
    Cli, Command, ConfigCommand, LookupHash, OutputFormat, SearchFormat, SearchModeArg,
};
use crate::dto::{ServerMode, StatsDto, TorrentDto};
use crate::error::{AppError, LookupError};
use crate::server::ApiServer;
use crate::web_ui::VerifiedWebUiDir;

use super::config::{CliEnv, resolve_uds_socket_path, resolve_web_ui_dir};
use super::daemon::{
    DerivedPrewarmPolicy, MAX_DERIVED_PREWARM_DURATION, compute_derived_prewarm_policy,
    run_serve_daemon_with_hooks_for_test, run_serve_daemon_with_prewarm_and_shutdown,
    run_serve_daemon_with_shutdown, run_serve_search_only_with_shutdown,
    spawn_torrent_count_backfill,
};
use super::services::{
    LiveHealthService, LiveLookupService, LiveStatsService, ReadOnlyDerivedLookupService,
    ReadOnlyDerivedStatsService, ReadOnlyHealthService, ReadOnlyStatsLookup,
    collect_readonly_stats,
};
use super::*;

struct BrokenPipeWriter;

impl Write for BrokenPipeWriter {
    fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
        Err(io::Error::from(io::ErrorKind::BrokenPipe))
    }

    fn flush(&mut self) -> io::Result<()> {
        Err(io::Error::from(io::ErrorKind::BrokenPipe))
    }
}

fn textproto_path(path: &Path) -> String {
    format!("{:?}", path.to_string_lossy())
}

fn write_test_config(dir: &TempDir, disable_api: bool) -> PathBuf {
    let data_dir = dir.path().join("data");
    let cfg_path = dir.path().join("btindexer.textproto");
    let content = format!(
        "storage {{\n  data_dir: {}\n}}\napi {{\n  disable_api: {}\n}}\n",
        textproto_path(&data_dir),
        disable_api
    );
    std::fs::write(&cfg_path, content).expect("write config");
    cfg_path
}

fn populate_single_torrent(cfg_path: &Path) -> InfoHashV1 {
    let outcome = bt_config::load_from_file(cfg_path).expect("load config");
    let (store, _) = TorrentStore::open(&outcome.config.storage).expect("open store");
    let v1: InfoHashV1 = "0123456789abcdef0123456789abcdef01234567"
        .parse()
        .expect("v1");
    let rec = NewTorrentRecord::new(
        InfoHash::V1(v1),
        "Ubuntu 24.04".to_owned(),
        10_000,
        StoredFilesLayout::SingleFile,
        false,
        None,
        1_700_000_000,
        5,
    )
    .expect("record");
    store.persist_batch(&[rec]).expect("persist");
    store.sync().expect("sync");
    v1
}

#[test]
fn evaluate_shutdown_report_checks_all_three_durability_results() {
    let ok_report = CrawlerShutdownReport {
        metrics: CrawlerMetricsSnapshot::default(),
        aborted_tasks: 0,
        final_stats_flush: Ok(0),
        final_wal_checkpoint: Ok(WalCheckpointStats {
            busy: 0,
            log_frames: 0,
            checkpointed_frames: 0,
        }),
        final_sync: Ok(()),
    };
    assert!(evaluate_shutdown_report(&ok_report).is_ok());

    let flush_err = CrawlerShutdownReport {
        final_stats_flush: Err(StoreError::Io(io::Error::other("flush failed"))),
        final_wal_checkpoint: Ok(WalCheckpointStats {
            busy: 0,
            log_frames: 0,
            checkpointed_frames: 0,
        }),
        final_sync: Ok(()),
        ..ok_report
    };
    let err1 = evaluate_shutdown_report(&flush_err).expect_err("flush err");
    assert_eq!(err1.exit_code_u8(), 1);

    let wal_err = CrawlerShutdownReport {
        metrics: CrawlerMetricsSnapshot::default(),
        aborted_tasks: 0,
        final_stats_flush: Ok(0),
        final_wal_checkpoint: Err(StoreError::Io(io::Error::other("wal failed"))),
        final_sync: Ok(()),
    };
    let err2 = evaluate_shutdown_report(&wal_err).expect_err("wal err");
    assert_eq!(err2.exit_code_u8(), 1);

    let sync_err = CrawlerShutdownReport {
        metrics: CrawlerMetricsSnapshot::default(),
        aborted_tasks: 0,
        final_stats_flush: Ok(0),
        final_wal_checkpoint: Ok(WalCheckpointStats {
            busy: 0,
            log_frames: 0,
            checkpointed_frames: 0,
        }),
        final_sync: Err(StoreError::Io(io::Error::other("sync failed"))),
    };
    let err3 = evaluate_shutdown_report(&sync_err).expect_err("sync err");
    assert_eq!(err3.exit_code_u8(), 1);
}

#[tokio::test]
async fn validation_before_io_and_non_creating_offline_reads() {
    let dir = tempfile::Builder::new()
        .prefix("btindexer app test ")
        .tempdir()
        .expect("tempdir");
    let cfg_path = write_test_config(&dir, true);
    let data_dir = dir.path().join("data");

    // 1. Missing --config -> exit 2
    let missing_cfg = Cli {
        config: Some(dir.path().join("does-not-exist.textproto")),
        command: Command::Stats {
            format: OutputFormat::Text,
            offline: true,
            socket: None,
        },
    };
    let err = run_cli_with_env(missing_cfg, &CliEnv::empty(), &mut Vec::new())
        .await
        .expect_err("missing config");
    assert_eq!(err.exit_code_u8(), 2);

    // 2. serve --search-only with disable_api: true -> exit 2
    let serve_contradiction = Cli {
        config: Some(cfg_path.clone()),
        command: Command::Serve {
            search_only: true,
            web_ui_dir: None,
        },
    };
    let err = run_cli_with_env(serve_contradiction, &CliEnv::empty(), &mut Vec::new())
        .await
        .expect_err("contradictory search-only");
    assert_eq!(err.exit_code_u8(), 2);

    // 3. Invalid search query against missing DB -> exit 2 (and creates zero files!)
    let bad_search = Cli {
        config: Some(cfg_path.clone()),
        command: Command::Search {
            query: "\"unclosed".to_owned(),
            include_files: false,
            limit: None,
            format: SearchFormat::Ndjson,
            mode: SearchModeArg::Stream,
            offline: true,
            socket: None,
        },
    };
    let err = run_cli_with_env(bad_search, &CliEnv::empty(), &mut Vec::new())
        .await
        .expect_err("invalid query");
    assert_eq!(err.exit_code_u8(), 2);
    assert!(!data_dir.exists());

    // 4. Invalid lookup hash against missing DB -> exit 2 (and creates zero files!)
    let bad_lookup = Cli {
        config: Some(cfg_path.clone()),
        command: Command::Lookup {
            hash: "badhash".to_owned(),
            format: OutputFormat::Text,
            offline: true,
            socket: None,
        },
    };
    let err = run_cli_with_env(bad_lookup, &CliEnv::empty(), &mut Vec::new())
        .await
        .expect_err("invalid hash");
    assert_eq!(err.exit_code_u8(), 2);
    assert!(!data_dir.exists());

    // 5. Valid lookup/stats against missing DB -> exit 1 without creating files
    let missing_db_lookup = Cli {
        config: Some(cfg_path.clone()),
        command: Command::Lookup {
            hash: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            format: OutputFormat::Text,
            offline: true,
            socket: None,
        },
    };
    let err = run_cli_with_env(missing_db_lookup, &CliEnv::empty(), &mut Vec::new())
        .await
        .expect_err("missing db lookup");
    assert_eq!(err.exit_code_u8(), 1);
    assert!(!data_dir.exists());

    let missing_db_stats = Cli {
        config: Some(cfg_path),
        command: Command::Stats {
            format: OutputFormat::Json,
            offline: true,
            socket: None,
        },
    };
    let err = run_cli_with_env(missing_db_stats, &CliEnv::empty(), &mut Vec::new())
        .await
        .expect_err("missing db stats");
    assert_eq!(err.exit_code_u8(), 1);
    assert!(!data_dir.exists());
}

#[tokio::test]
async fn broken_pipe_maps_to_exit_zero_across_all_stdout_commands() {
    let dir = tempfile::Builder::new()
        .prefix("btindexer pipe ")
        .tempdir()
        .expect("tempdir");
    let cfg_path = write_test_config(&dir, false);
    let v1 = populate_single_torrent(&cfg_path);

    for command in [
        Command::Config {
            command: ConfigCommand::Dump,
        },
        Command::RebuildSearch { resume: false },
        Command::Search {
            query: "ubuntu".to_owned(),
            include_files: false,
            limit: None,
            format: SearchFormat::Ndjson,
            mode: SearchModeArg::Stream,
            offline: true,
            socket: None,
        },
        Command::Search {
            query: "ubuntu".to_owned(),
            include_files: false,
            limit: None,
            format: SearchFormat::Ndjson,
            mode: SearchModeArg::Linear,
            offline: true,
            socket: None,
        },
        Command::Lookup {
            hash: v1.to_string(),
            format: OutputFormat::Json,
            offline: true,
            socket: None,
        },
        Command::Stats {
            format: OutputFormat::Text,
            offline: true,
            socket: None,
        },
        Command::RebuildDerived,
    ] {
        let cli = Cli {
            config: Some(cfg_path.clone()),
            command,
        };
        let err = run_cli_with_env(cli, &CliEnv::empty(), &mut BrokenPipeWriter)
            .await
            .expect_err("broken pipe expected");
        assert!(matches!(err, AppError::BrokenPipe));
        assert_eq!(err.exit_code_u8(), 0);
    }
}

#[tokio::test]
async fn config_dump_emits_valid_reparseable_textproto() {
    let mut out = Vec::new();
    run_cli_with_env(
        Cli {
            config: None,
            command: Command::Config {
                command: ConfigCommand::Dump,
            },
        },
        &CliEnv::empty(),
        &mut out,
    )
    .await
    .expect("config dump");

    let dumped = String::from_utf8(out).expect("utf8 textproto");
    let reparsed = load_from_str(&dumped).expect("dumped textproto must reparse");
    assert_eq!(
        reparsed.config.to_textproto().expect("re-serialize"),
        dumped.trim_end_matches('\n')
    );
}

#[derive(Clone, Default)]
struct LogCaptureWriter(Arc<std::sync::Mutex<Vec<u8>>>);

impl Write for LogCaptureWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogCaptureWriter {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

fn alloc_free_v4_port() -> u16 {
    std::net::UdpSocket::bind("127.0.0.1:0")
        .expect("bind ephemeral")
        .local_addr()
        .expect("local addr")
        .port()
}

fn daemon_cfg_text(
    data_dir: &Path,
    dht_port: u16,
    bootstrap_addr: std::net::SocketAddr,
    disable_persistence: bool,
) -> String {
    format!(
        "storage {{\n  data_dir: {}\n}}\ndht {{\n  disable_ipv6: true\n  listen_ipv4: \"127.0.0.1:{}\"\n  disable_default_bootstrap_nodes: true\n  bootstrap_nodes: [\"{}\"]\n  disable_node_persistence: {}\n}}\napi {{\n  disable_api: true\n}}\n",
        textproto_path(data_dir),
        dht_port,
        bootstrap_addr,
        disable_persistence
    )
}

#[tokio::test]
async fn daemon_warm_start_seeds_from_persisted_nodes_and_saves_on_shutdown() {
    use bt_protocol::dht_nodes_proto::{
        PersistedBep51Support, PersistedNodeEntry, PersistedNodeSnapshot, decode_persisted_nodes,
    };
    use bt_protocol::id::NodeId;
    use bt_protocol::krpc::{
        KrpcBodyIn, KrpcBodyOut, KrpcMessageOut, KrpcQueryIn, KrpcQueryOut, KrpcResponse,
        decode_krpc, encode_krpc,
    };

    let dir = TempDir::new().expect("tempdir");
    let data_dir = dir.path().join("data");
    let persisted_path = data_dir.join("dht_nodes.pb");

    // Keep silent bootstrap socket bound so bootstrap_nodes never replies.
    let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
    let boot_addr = silent_boot.local_addr().expect("boot addr");

    // Fake loopback DHT peer that replies to ping and signals once queried from RoutingTable.
    let fake_peer = tokio::net::UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("fake peer");
    let fake_peer_addr = fake_peer.local_addr().expect("peer addr");
    let peer_id = NodeId::new([0x42; 20]);

    save_persisted_nodes(
        &persisted_path,
        &PersistedNodeSnapshot {
            saved_at_unix: 1_700_000_000,
            nodes: vec![PersistedNodeEntry {
                id: None,
                addr: fake_peer_addr,
                bep42_verified: false,
                bep51_support: PersistedBep51Support::Unknown,
                last_responded_unix: 1_700_000_000,
            }],
        },
    )
    .expect("seed initial dht_nodes.pb");

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let peer_task = tokio::spawn(async move {
        let mut buf = [0u8; 4096];
        let mut entered_tx = Some(entered_tx);
        while let Ok((len, from)) = fake_peer.recv_from(&mut buf).await {
            let Ok(msg) = decode_krpc(&buf[..len]) else {
                continue;
            };
            if let KrpcBodyIn::Query(q) = msg.body {
                let is_followup = matches!(
                    q,
                    KrpcQueryIn::Known(
                        KrpcQueryOut::FindNode { .. } | KrpcQueryOut::SampleInfohashes { .. }
                    )
                );
                let reply = KrpcMessageOut {
                    tx_id: msg.tx_id,
                    external_ip: None,
                    body: KrpcBodyOut::Response(KrpcResponse {
                        id: peer_id,
                        token: None,
                        nodes: Vec::new(),
                        nodes6: Vec::new(),
                        values: Vec::new(),
                        samples: None,
                        interval: None,
                        num: None,
                    }),
                };
                let _ = fake_peer.send_to(&encode_krpc(&reply), from).await;
                if is_followup && let Some(tx) = entered_tx.take() {
                    let _ = tx.send(());
                }
            }
        }
    });

    let dht_port = alloc_free_v4_port();
    let cfg = load_from_str(&daemon_cfg_text(&data_dir, dht_port, boot_addr, false))
        .expect("config")
        .config;

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let daemon = tokio::spawn(run_serve_daemon_with_shutdown(
        cfg,
        DerivedPrewarmPolicy::Skip,
        None,
        None,
        async move {
            let _ = shutdown_rx.await;
            "SIGTERM"
        },
    ));

    // Deterministic proof: fake_peer responded to persisted-seed ping, entered RoutingTable,
    // and was subsequently queried by find_node_task / sample_infohashes_task.
    tokio::time::timeout(Duration::from_secs(5), entered_rx)
        .await
        .expect("peer should enter routing table from persisted seed ping")
        .expect("entered_tx");

    let _ = shutdown_tx.send(());
    daemon.await.expect("join").expect("clean shutdown");
    peer_task.abort();
    drop(silent_boot);

    // Graceful shutdown persisted the live RoutingTable contact (with verified NodeId) to disk.
    let saved_bytes = std::fs::read(&persisted_path).expect("read saved dht_nodes.pb");
    let saved = decode_persisted_nodes(&saved_bytes).expect("decode saved dht_nodes.pb");
    assert_eq!(saved.nodes.len(), 1);
    assert_eq!(saved.nodes[0].addr, fake_peer_addr);
    assert_eq!(saved.nodes[0].id, Some(peer_id));
}

async fn spawn_loopback_dht_peer_and_seed(
    persisted_path: &Path,
    peer_id: bt_protocol::id::NodeId,
    expected_get_peers_hash: Option<bt_protocol::id::DhtHash>,
) -> (
    std::net::SocketAddr,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Receiver<()>,
    tokio::task::JoinHandle<()>,
) {
    use bt_protocol::dht_nodes_proto::{
        PersistedBep51Support, PersistedNodeEntry, PersistedNodeSnapshot,
    };
    use bt_protocol::krpc::{
        KrpcBodyIn, KrpcBodyOut, KrpcMessageOut, KrpcQueryIn, KrpcQueryOut, KrpcResponse,
        decode_krpc, encode_krpc,
    };

    let fake_peer = tokio::net::UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("fake peer");
    let fake_peer_addr = fake_peer.local_addr().expect("peer addr");
    save_persisted_nodes(
        persisted_path,
        &PersistedNodeSnapshot {
            saved_at_unix: 1_700_000_000,
            nodes: vec![PersistedNodeEntry {
                id: None,
                addr: fake_peer_addr,
                bep42_verified: false,
                bep51_support: PersistedBep51Support::Unknown,
                last_responded_unix: 1_700_000_000,
            }],
        },
    )
    .expect("seed initial dht_nodes.pb");

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (got_get_peers_tx, got_get_peers_rx) = tokio::sync::oneshot::channel();
    let peer_task = tokio::spawn(async move {
        let mut buf = [0u8; 4096];
        let mut entered_tx = Some(entered_tx);
        let mut got_get_peers_tx = Some(got_get_peers_tx);
        while let Ok((len, from)) = fake_peer.recv_from(&mut buf).await {
            let Ok(msg) = decode_krpc(&buf[..len]) else {
                continue;
            };
            if let KrpcBodyIn::Query(q) = msg.body {
                let is_followup = matches!(
                    q,
                    KrpcQueryIn::Known(
                        KrpcQueryOut::FindNode { .. } | KrpcQueryOut::SampleInfohashes { .. }
                    )
                );
                let matched_get_peers = matches!(
                    q,
                    KrpcQueryIn::Known(KrpcQueryOut::GetPeers { info_hash, .. })
                        if expected_get_peers_hash == Some(info_hash)
                );
                let reply = KrpcMessageOut {
                    tx_id: msg.tx_id,
                    external_ip: None,
                    body: KrpcBodyOut::Response(KrpcResponse {
                        id: peer_id,
                        token: None,
                        nodes: Vec::new(),
                        nodes6: Vec::new(),
                        values: Vec::new(),
                        samples: None,
                        interval: None,
                        num: None,
                    }),
                };
                let _ = fake_peer.send_to(&encode_krpc(&reply), from).await;
                if is_followup && let Some(tx) = entered_tx.take() {
                    let _ = tx.send(());
                }
                if matched_get_peers && let Some(tx) = got_get_peers_tx.take() {
                    let _ = tx.send(());
                    break;
                }
            }
        }
    });

    (fake_peer_addr, entered_rx, got_get_peers_rx, peer_task)
}

#[tokio::test]
async fn daemon_harvests_inbound_get_peers_and_queries_routing_table() {
    use bt_protocol::id::{DhtHash, NodeId};
    use bt_protocol::krpc::{KrpcBodyOut, KrpcMessageOut, KrpcQueryOut, TxId, encode_krpc};

    let dir = TempDir::new().expect("tempdir");
    let data_dir = dir.path().join("data");
    let persisted_path = data_dir.join("dht_nodes.pb");

    let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
    let boot_addr = silent_boot.local_addr().expect("boot addr");
    let target_info_hash = DhtHash::new([0xAB; 20]);

    let (_fake_peer_addr, entered_rx, got_get_peers_rx, peer_task) =
        spawn_loopback_dht_peer_and_seed(
            &persisted_path,
            NodeId::new([0x55; 20]),
            Some(target_info_hash),
        )
        .await;

    let dht_port = alloc_free_v4_port();
    let cfg_text = format!(
        "storage {{\n  data_dir: {}\n}}\ndht {{\n  disable_ipv6: true\n  listen_ipv4: \"127.0.0.1:{}\"\n  disable_default_bootstrap_nodes: true\n  bootstrap_nodes: [\"{}\"]\n  disable_node_persistence: false\n  outbound_per_ip_limit {{ rps: 100.0 burst: 100 }}\n}}\ncrawler {{\n  triage_batch_wait_ms: 10\n}}\napi {{\n  disable_api: true\n}}\n",
        textproto_path(&data_dir),
        dht_port,
        boot_addr,
    );
    let cfg = load_from_str(&cfg_text).expect("config").config;

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let daemon = tokio::spawn(run_serve_daemon_with_shutdown(
        cfg,
        DerivedPrewarmPolicy::Skip,
        None,
        None,
        async move {
            let _ = shutdown_rx.await;
            "SIGTERM"
        },
    ));

    // Wait until fake_peer is confirmed inside the daemon's RoutingTable.
    tokio::time::timeout(Duration::from_secs(5), entered_rx)
        .await
        .expect("peer should enter routing table")
        .expect("entered_tx");

    // Send an inbound KRPC get_peers(target_info_hash) from a routable loopback UDP socket.
    let querier = tokio::net::UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("querier socket");
    let daemon_dht_addr: std::net::SocketAddr = format!("127.0.0.1:{dht_port}")
        .parse()
        .expect("valid daemon addr");
    let inbound_gp = KrpcMessageOut {
        tx_id: TxId::new(b"gp").expect("tx"),
        external_ip: None,
        body: KrpcBodyOut::Query(KrpcQueryOut::GetPeers {
            id: NodeId::new([0x77; 20]),
            info_hash: target_info_hash,
            want: None,
        }),
    };
    querier
        .send_to(&encode_krpc(&inbound_gp), daemon_dht_addr)
        .await
        .expect("send inbound get_peers");

    // Daemon must harvest target_info_hash via take_passive_get_peers_rx() -> Crawler ->
    // outbound get_peers(target_info_hash) to fake_peer in its RoutingTable.
    tokio::time::timeout(Duration::from_secs(5), got_get_peers_rx)
        .await
        .expect("daemon should query routing table for passively observed get_peers hash")
        .expect("got_get_peers_tx");

    let _ = shutdown_tx.send(());
    daemon.await.expect("join").expect("clean shutdown");
    peer_task.abort();
    drop(silent_boot);
}

#[tokio::test]
async fn daemon_corrupt_persisted_nodes_fails_open_with_warn_and_shuts_down_cleanly() {
    let dir = TempDir::new().expect("tempdir");
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("mkdir");
    let persisted_path = data_dir.join("dht_nodes.pb");
    std::fs::write(&persisted_path, b"\x08\x80").expect("write corrupt pb");

    let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
    let boot_addr = silent_boot.local_addr().expect("boot addr");
    let cfg = load_from_str(&daemon_cfg_text(
        &data_dir,
        alloc_free_v4_port(),
        boot_addr,
        false,
    ))
    .expect("config")
    .config;

    let capture = LogCaptureWriter::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(capture.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    run_serve_daemon_with_shutdown(cfg, DerivedPrewarmPolicy::Skip, None, None, async {
        "SIGTERM"
    })
    .await
    .expect("corrupt dht_nodes.pb must fail open");
    drop(silent_boot);

    let logs = String::from_utf8_lossy(&capture.0.lock().unwrap()).into_owned();
    assert!(logs.contains("WARN"), "expected WARN log, got:\n{logs}");
    assert!(
        logs.contains("failed to load persisted DHT nodes"),
        "expected load warning in logs, got:\n{logs}"
    );
}

#[tokio::test]
async fn daemon_empty_shutdown_preserves_existing_non_empty_persisted_nodes() {
    use bt_protocol::dht_nodes_proto::{
        PersistedBep51Support, PersistedNodeEntry, PersistedNodeSnapshot,
    };

    let dir = TempDir::new().expect("tempdir");
    let data_dir = dir.path().join("data");
    let persisted_path = data_dir.join("dht_nodes.pb");

    save_persisted_nodes(
        &persisted_path,
        &PersistedNodeSnapshot {
            saved_at_unix: 1_700_000_000,
            nodes: vec![PersistedNodeEntry {
                id: None,
                addr: "198.51.100.42:6881".parse().unwrap(),
                bep42_verified: false,
                bep51_support: PersistedBep51Support::Unknown,
                last_responded_unix: 1_700_000_000,
            }],
        },
    )
    .expect("write existing cache");
    let before = std::fs::read(&persisted_path).expect("read before");

    let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
    let boot_addr = silent_boot.local_addr().expect("boot addr");
    let cfg = load_from_str(&daemon_cfg_text(
        &data_dir,
        alloc_free_v4_port(),
        boot_addr,
        false,
    ))
    .expect("config")
    .config;

    run_serve_daemon_with_shutdown(cfg, DerivedPrewarmPolicy::Skip, None, None, async {
        "SIGTERM"
    })
    .await
    .expect("clean shutdown");
    drop(silent_boot);

    assert_eq!(std::fs::read(&persisted_path).expect("read after"), before);
}

#[tokio::test]
async fn daemon_disable_node_persistence_neither_reads_nor_writes() {
    let dir = TempDir::new().expect("tempdir");
    let data_dir = dir.path().join("data");
    let persisted_path = data_dir.join("dht_nodes.pb");
    let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
    let boot_addr = silent_boot.local_addr().expect("boot addr");

    // 1. No file exists before -> not created on shutdown
    let cfg = load_from_str(&daemon_cfg_text(
        &data_dir,
        alloc_free_v4_port(),
        boot_addr,
        true,
    ))
    .expect("config")
    .config;
    run_serve_daemon_with_shutdown(cfg.clone(), DerivedPrewarmPolicy::Skip, None, None, async {
        "SIGTERM"
    })
    .await
    .expect("clean shutdown");
    assert!(!persisted_path.exists());

    // 2. Existing sentinel file is neither loaded nor overwritten
    let sentinel = b"disabled-persistence-sentinel";
    std::fs::write(&persisted_path, sentinel).expect("write sentinel");
    run_serve_daemon_with_shutdown(cfg, DerivedPrewarmPolicy::Skip, None, None, async {
        "SIGTERM"
    })
    .await
    .expect("clean shutdown");
    assert_eq!(std::fs::read(&persisted_path).expect("read"), sentinel);
    drop(silent_boot);
}

#[tokio::test]
async fn serve_search_only_leaves_persisted_nodes_untouched() {
    let dir = TempDir::new().expect("tempdir");
    let data_dir = dir.path().join("data");
    let cfg_path = dir.path().join("btindexer.textproto");
    let content = format!(
        "storage {{\n  data_dir: {}\n}}\napi {{\n  listen_addr: \"127.0.0.1:0\"\n}}\n",
        textproto_path(&data_dir),
    );
    std::fs::write(&cfg_path, content).expect("write config");
    let _ = populate_single_torrent(&cfg_path);
    run_cli_with_env(
        Cli {
            config: Some(cfg_path.clone()),
            command: Command::RebuildSearch { resume: false },
        },
        &CliEnv::empty(),
        &mut Vec::new(),
    )
    .await
    .expect("rebuild-search succeeds");

    let persisted_path = data_dir.join("dht_nodes.pb");
    let sentinel = b"search-only-untouched-sentinel";
    std::fs::write(&persisted_path, sentinel).expect("write sentinel");

    let cfg = bt_config::load_from_file(&cfg_path)
        .expect("load config")
        .config;
    let ApiConfigResolved::Enabled { listeners, .. } = &cfg.api else {
        panic!("expected enabled API");
    };
    let bound = ApiServer::bind(listeners).await.expect("bind API");

    run_serve_search_only_with_shutdown(cfg, bound, None, async { "SIGTERM" })
        .await
        .expect("clean search-only shutdown");
    assert_eq!(std::fs::read(&persisted_path).expect("read"), sentinel);
}

#[tokio::test]
async fn serve_logs_effective_host_resources_while_config_dump_stays_silent_on_info() {
    let dir = TempDir::new().expect("tempdir");
    let data_dir = dir.path().join("data");
    let cfg_path = dir.path().join("btindexer.textproto");
    let content = format!(
        "storage {{\n  data_dir: {}\n}}\napi {{\n  listen_addr: \"127.0.0.1:0\"\n}}\n",
        textproto_path(&data_dir),
    );
    std::fs::write(&cfg_path, content).expect("write config");

    let capture = LogCaptureWriter::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_ansi(false)
        .with_writer(capture.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    // 1. config dump must not emit INFO resource logs
    let mut out = Vec::new();
    run_cli_with_env(
        Cli {
            config: Some(cfg_path.clone()),
            command: Command::Config {
                command: ConfigCommand::Dump,
            },
        },
        &CliEnv::empty(),
        &mut out,
    )
    .await
    .expect("config dump");
    let dump_logs = {
        let mut buf = capture.0.lock().unwrap();
        let s = String::from_utf8_lossy(&buf).into_owned();
        buf.clear();
        s
    };
    assert!(
        !dump_logs.contains("INFO"),
        "config dump must stay silent on INFO, got:\n{dump_logs}"
    );
    assert!(
        !dump_logs.contains("effective_ram_mb"),
        "config dump must not log resource summary, got:\n{dump_logs}"
    );

    // 2. run_serve logs resolved configuration + effective host hardware resources
    let outcome = bt_config::load_from_file(&cfg_path).expect("load config");
    let err = run_serve(
        outcome.config,
        &outcome.host,
        &ConfigSource::Explicit(cfg_path),
        true,
        None,
    )
    .await
    .expect_err("missing metadata.db should fail fast after logging resources");
    assert_eq!(err.exit_code_u8(), 1);

    let serve_logs = String::from_utf8_lossy(&capture.0.lock().unwrap()).into_owned();
    assert!(
        serve_logs.contains("INFO"),
        "expected INFO log from run_serve, got:\n{serve_logs}"
    );
    for field in [
        "resolved configuration",
        "effective_ram_mb=",
        "effective_cpus=",
        "metadata_storage=",
        "derived_storage=",
        "search_index_storage=",
    ] {
        assert!(
            serve_logs.contains(field),
            "expected {field} in serve logs, got:\n{serve_logs}"
        );
    }
}

#[tokio::test]
async fn read_only_search_only_services_and_cancellation() {
    let dir = TempDir::new().expect("tempdir");
    let cfg_path = write_test_config(&dir, false);
    let v1 = populate_single_torrent(&cfg_path);
    let cfg = bt_config::load_from_file(&cfg_path)
        .expect("load config")
        .config;

    let ro_store = Arc::new(
        ReadOnlyLookupStore::open_existing(&cfg.storage).expect("open ReadOnlyLookupStore"),
    );
    let ro_health = ReadOnlyHealthService {
        store: Arc::clone(&ro_store),
    };
    ro_health.check().await.expect("ro health ok");
    let ro_stats = ReadOnlyDerivedStatsService {
        store: Arc::clone(&ro_store),
        search_reader: None,
    };
    let snap = ro_stats.snapshot().await.expect("ro stats ok");
    assert_eq!(snap.mode, ServerMode::SearchOnly);
    assert_eq!(snap.store.last_indexed_id, Some(1));
    assert!(!snap.store.derived_locked);
    assert!(snap.search_index.is_none());
    assert!(
        ReadOnlyStatsLookup(Arc::clone(&ro_store))
            .get_live_stats(TorrentId::try_from_u64(1).expect("id"), 1_700_000_005)
            .expect("stats lookup")
            .is_some()
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ro_lookup = ReadOnlyDerivedLookupService {
        store: Arc::clone(&ro_store),
        shutdown_rx,
    };
    let found = ro_lookup
        .lookup(LookupHash::V1(v1))
        .await
        .expect("lookup ok")
        .expect("torrent present");
    assert_eq!(found.torrent.name, "Ubuntu 24.04");
    let _ = shutdown_tx.send(true);
    assert!(matches!(
        ro_lookup.lookup(LookupHash::V1(v1)).await,
        Err(LookupError::Cancelled)
    ));
    drop(ro_lookup);
    drop(ro_stats);
    drop(ro_health);
    drop(ro_store);

    // ReadOnlyHealthService fails closed if metadata.db disappears (POSIX unlink-while-open).
    #[cfg(unix)]
    {
        let missing_ro_dir = TempDir::new().expect("missing ro dir");
        let missing_ro_cfg_path = write_test_config(&missing_ro_dir, true);
        let _ = populate_single_torrent(&missing_ro_cfg_path);
        let missing_ro_cfg = bt_config::load_from_file(&missing_ro_cfg_path)
            .expect("load missing ro")
            .config;
        let broken_ro_store = Arc::new(
            ReadOnlyLookupStore::open_existing(&missing_ro_cfg.storage).expect("open broken ro"),
        );
        let broken_ro_health = ReadOnlyHealthService {
            store: broken_ro_store,
        };
        std::fs::remove_file(&missing_ro_cfg.storage.metadata_db_path).expect("remove ro db");
        assert!(broken_ro_health.check().await.is_err());
    }
}

#[tokio::test]
async fn health_services_and_daemon_backfill_lifecycle_and_cancellation() {
    let dir = TempDir::new().expect("tempdir");
    let cfg_path = write_test_config(&dir, false);
    let _ = populate_single_torrent(&cfg_path);
    let cfg = bt_config::load_from_file(&cfg_path)
        .expect("load config")
        .config;
    let db_path = cfg.storage.metadata_db_path.clone();

    // 2. LiveHealthService succeeds on live TorrentStore and fails closed if DB disappears.
    let (store, _) = TorrentStore::open(&cfg.storage).expect("open store");
    let store = Arc::new(store);
    let live_health = LiveHealthService {
        store: Arc::clone(&store),
    };
    live_health.check().await.expect("live health ok");

    // 3. spawn_torrent_count_backfill handles both Cancelled and AlreadyPopulated cleanly.
    let pre_cancelled = BackfillCancellation::new();
    pre_cancelled.cancel();
    spawn_torrent_count_backfill(Arc::clone(&store), pre_cancelled)
        .await
        .expect("cancelled backfill join");

    spawn_torrent_count_backfill(Arc::clone(&store), BackfillCancellation::new())
        .await
        .expect("populated backfill join");

    // Verify LiveHealthService fails closed when DB file is removed (POSIX unlink-while-open).
    #[cfg(unix)]
    {
        let broken_dir = TempDir::new().expect("broken dir");
        let broken_cfg_path = write_test_config(&broken_dir, true);
        let broken_cfg = bt_config::load_from_file(&broken_cfg_path)
            .expect("load broken")
            .config;
        let (broken_store, _) = TorrentStore::open(&broken_cfg.storage).expect("open broken");
        let broken_live = LiveHealthService {
            store: Arc::new(broken_store),
        };
        std::fs::remove_file(&broken_cfg.storage.metadata_db_path).expect("remove db");
        assert!(broken_live.check().await.is_err());
        drop(broken_live);
    }
    drop(live_health);
    drop(store);

    // 4. Full daemon run with populated v2 store executes backfill and shuts down cleanly.
    let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
    let boot_addr = silent_boot.local_addr().expect("boot addr");
    let daemon_cfg = load_from_str(&daemon_cfg_text(
        &dir.path().join("data"),
        alloc_free_v4_port(),
        boot_addr,
        true,
    ))
    .expect("config")
    .config;

    run_serve_daemon_with_shutdown(
        daemon_cfg.clone(),
        DerivedPrewarmPolicy::Skip,
        None,
        None,
        async { "SIGTERM" },
    )
    .await
    .expect("clean daemon shutdown");
    drop(silent_boot);

    let reader = SqliteMetadataReader::open_readonly(&db_path).expect("final reader");
    assert_eq!(reader.schema_version(), 2);
    let final_stats = reader.stats().expect("final stats");
    assert_eq!(final_stats.max_id, 1);
    assert_eq!(final_stats.torrent_count, 1);

    // Daemon initialized search_index/ with valid commit payload and released its lock cleanly.
    let SearchConfigResolved::Enabled(ref search_cfg) = daemon_cfg.search else {
        panic!("expected enabled search config");
    };
    let _idx_reader = SearchIndexReader::open_existing(
        &daemon_cfg.storage.search_index_dir,
        search_cfg,
        final_stats.max_id,
    )
    .expect("daemon initialized valid search index");
    // Re-acquiring writer succeeds immediately (lock was released on shutdown).
    SearchIndexWriter::open_or_create(
        &daemon_cfg.storage.search_index_dir,
        search_cfg,
        final_stats.max_id,
    )
    .expect("search index writer lock released after daemon shutdown");
}

fn write_data_dir_cfg(path: &Path, data_dir: &Path) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("mkdir");
    }
    std::fs::write(
        path,
        format!("storage {{ data_dir: {} }}\n", textproto_path(data_dir)),
    )
    .expect("write config");
}

async fn dump_data_dir_with_env(
    explicit: Option<PathBuf>,
    env: CliEnv,
) -> Result<PathBuf, AppError> {
    let mut out = Vec::new();
    run_cli_with_env(
        Cli {
            config: explicit,
            command: Command::Config {
                command: ConfigCommand::Dump,
            },
        },
        &env,
        &mut out,
    )
    .await?;
    let text = String::from_utf8(out).expect("utf8");
    Ok(load_from_str(&text)
        .expect("reparse")
        .config
        .storage
        .data_dir)
}

#[tokio::test]
async fn cli_env_config_discovery_precedence() {
    let dir = tempfile::Builder::new()
        .prefix("btindexer cli env ")
        .tempdir()
        .expect("tempdir");

    let explicit_cfg = dir.path().join("explicit.textproto");
    let explicit_data = dir.path().join("explicit_data");
    write_data_dir_cfg(&explicit_cfg, &explicit_data);

    let env_cfg = dir.path().join("env.textproto");
    let env_data = dir.path().join("env_data");
    write_data_dir_cfg(&env_cfg, &env_data);

    let xdg_root = dir.path().join("xdg");
    let xdg_cfg = xdg_root.join("btindexer").join("btindexer.textproto");
    let xdg_data = dir.path().join("xdg_data");
    write_data_dir_cfg(&xdg_cfg, &xdg_data);

    let home_root = dir.path().join("home");
    let home_cfg = home_root
        .join(".config")
        .join("btindexer")
        .join("btindexer.textproto");
    let home_data = dir.path().join("home_data");
    write_data_dir_cfg(&home_cfg, &home_data);

    let sys_cfg = dir.path().join("etc").join("btindexer.textproto");
    let sys_data = dir.path().join("sys_data");
    write_data_dir_cfg(&sys_cfg, &sys_data);

    // 1. Explicit --config wins over BTINDEXER_CONFIG, XDG_CONFIG_HOME, HOME, and system path.
    let full_env = CliEnv {
        btindexer_config: Some(env_cfg.as_os_str().to_os_string()),
        xdg_config_home: Some(xdg_root.as_os_str().to_os_string()),
        home: Some(home_root.as_os_str().to_os_string()),
        xdg_runtime_dir: None,
        system_config_path: Some(sys_cfg.clone()),
    };
    assert_eq!(
        dump_data_dir_with_env(Some(explicit_cfg), full_env.clone())
            .await
            .expect("explicit"),
        explicit_data
    );

    // 2. BTINDEXER_CONFIG wins over XDG_CONFIG_HOME, HOME, and system path.
    assert_eq!(
        dump_data_dir_with_env(None, full_env).await.expect("env"),
        env_data
    );

    // 3. Empty BTINDEXER_CONFIG is ignored -> XDG_CONFIG_HOME wins over HOME and system path.
    assert_eq!(
        dump_data_dir_with_env(
            None,
            CliEnv {
                btindexer_config: Some(OsString::new()),
                xdg_config_home: Some(xdg_root.as_os_str().to_os_string()),
                home: Some(home_root.as_os_str().to_os_string()),
                xdg_runtime_dir: None,
                system_config_path: Some(sys_cfg.clone()),
            }
        )
        .await
        .expect("xdg"),
        xdg_data
    );

    // 4. Relative or unset XDG_CONFIG_HOME falls back to HOME.
    assert_eq!(
        dump_data_dir_with_env(
            None,
            CliEnv {
                btindexer_config: None,
                xdg_config_home: Some(OsString::from("relative/xdg")),
                home: Some(home_root.as_os_str().to_os_string()),
                xdg_runtime_dir: None,
                system_config_path: Some(sys_cfg.clone()),
            }
        )
        .await
        .expect("home fallback"),
        home_data
    );

    // 5. Absent user config falls back to system_config_path.
    assert_eq!(
        dump_data_dir_with_env(
            None,
            CliEnv {
                btindexer_config: None,
                xdg_config_home: Some(dir.path().join("absent_xdg").into_os_string()),
                home: None,
                xdg_runtime_dir: None,
                system_config_path: Some(sys_cfg),
            }
        )
        .await
        .expect("system fallback"),
        sys_data
    );
}

#[tokio::test]
async fn cli_env_builtin_defaults_and_fail_fast_errors() {
    let dir = tempfile::Builder::new()
        .prefix("btindexer cli env err ")
        .tempdir()
        .expect("tempdir");

    let xdg_root = dir.path().join("xdg");
    let xdg_cfg = xdg_root.join("btindexer").join("btindexer.textproto");
    write_data_dir_cfg(&xdg_cfg, &dir.path().join("xdg_data"));

    // 1. Empty env falls back to built-in defaults.
    assert_eq!(
        dump_data_dir_with_env(None, CliEnv::empty())
            .await
            .expect("builtin defaults"),
        PathBuf::from(bt_config::DEFAULT_DATA_DIR)
    );

    // 2. Missing BTINDEXER_CONFIG fails fast (exit 2) even when XDG config exists.
    let err = dump_data_dir_with_env(
        None,
        CliEnv {
            btindexer_config: Some(dir.path().join("missing.textproto").into_os_string()),
            xdg_config_home: Some(xdg_root.as_os_str().to_os_string()),
            home: None,
            xdg_runtime_dir: None,
            system_config_path: None,
        },
    )
    .await
    .expect_err("missing BTINDEXER_CONFIG must fail");
    assert_eq!(err.exit_code_u8(), 2);

    // 3. CliEnv::from_process sets system_config_path to SYSTEM_CONFIG_PATH.
    assert_eq!(
        CliEnv::from_process().system_config_path,
        Some(PathBuf::from(bt_config::SYSTEM_CONFIG_PATH))
    );
}

#[test]
fn resolve_uds_socket_path_priority_matrix_and_validation() {
    use bt_config::{UnixSocketConfig, UnixSocketMode, UnixSocketPath};

    let unix_only = ApiConfigResolved::Enabled {
        listeners: ApiListeners::UnixOnly(UnixSocketConfig {
            path: UnixSocketPath::parse("/run/bt/cfg.sock").expect("uds"),
            mode: UnixSocketMode::DEFAULT,
        }),
        scan_chunk_size: DEFAULT_SCAN_CHUNK_SIZE,
        max_concurrent_searches: DEFAULT_MAX_CONCURRENT_SEARCHES,
        web_ui_dir: None,
    };
    let both = ApiConfigResolved::Enabled {
        listeners: ApiListeners::Both {
            tcp: "127.0.0.1:33336".parse().expect("tcp"),
            unix: UnixSocketConfig {
                path: UnixSocketPath::parse("/run/bt/both.sock").expect("uds"),
                mode: UnixSocketMode::DEFAULT,
            },
        },
        scan_chunk_size: DEFAULT_SCAN_CHUNK_SIZE,
        max_concurrent_searches: DEFAULT_MAX_CONCURRENT_SEARCHES,
        web_ui_dir: None,
    };
    let tcp_only = ApiConfigResolved::Enabled {
        listeners: ApiListeners::TcpOnly("127.0.0.1:33336".parse().expect("tcp")),
        scan_chunk_size: DEFAULT_SCAN_CHUNK_SIZE,
        max_concurrent_searches: DEFAULT_MAX_CONCURRENT_SEARCHES,
        web_ui_dir: None,
    };

    #[cfg(windows)]
    let xdg_runtime = r"C:\run\user\1000";
    #[cfg(not(windows))]
    let xdg_runtime = "/run/user/1000";
    let expected_xdg_sock = Path::new(xdg_runtime).join("btindexer").join("api.sock");

    // 1. Explicit --socket wins over UnixOnly/Both and XDG_RUNTIME_DIR.
    assert_eq!(
        resolve_uds_socket_path(
            Some(Path::new("/tmp/explicit.sock")),
            &unix_only,
            Some(OsStr::new(xdg_runtime)),
        )
        .expect("explicit"),
        PathBuf::from("/tmp/explicit.sock")
    );

    // 2. Empty or NUL-containing --socket rejected with AppError::Usage (exit 2).
    for bad in [Path::new(""), Path::new("/tmp/bad\0.sock")] {
        let err =
            resolve_uds_socket_path(Some(bad), &unix_only, None).expect_err("invalid --socket");
        assert!(matches!(err, AppError::Usage(_)));
        assert_eq!(err.exit_code_u8(), 2);
    }

    // 3. Config UnixOnly and Both win over XDG_RUNTIME_DIR.
    assert_eq!(
        resolve_uds_socket_path(None, &unix_only, Some(OsStr::new(xdg_runtime)))
            .expect("unix_only"),
        PathBuf::from("/run/bt/cfg.sock")
    );
    assert_eq!(
        resolve_uds_socket_path(None, &both, Some(OsStr::new(xdg_runtime))).expect("both"),
        PathBuf::from("/run/bt/both.sock")
    );

    // 4. TcpOnly / Disabled fall back to absolute XDG_RUNTIME_DIR/btindexer/api.sock.
    for no_uds_api in [&tcp_only, &ApiConfigResolved::Disabled] {
        assert_eq!(
            resolve_uds_socket_path(None, no_uds_api, Some(OsStr::new(xdg_runtime)))
                .expect("xdg_runtime_dir"),
            expected_xdg_sock
        );
        for bad_xdg in [None, Some(OsStr::new("")), Some(OsStr::new("relative/run"))] {
            let err = resolve_uds_socket_path(None, no_uds_api, bad_xdg)
                .expect_err("no uds path available");
            assert!(matches!(err, AppError::Usage(_)));
            assert_eq!(err.exit_code_u8(), 2);
        }
    }
}

#[tokio::test]
async fn online_validation_before_io_rejects_bad_query_and_hash_without_socket() {
    let dir = TempDir::new().expect("tempdir");
    let cfg_path = write_test_config(&dir, true);

    let bad_search = Cli {
        config: Some(cfg_path.clone()),
        command: Command::Search {
            query: "\"unclosed".to_owned(),
            include_files: false,
            limit: None,
            format: SearchFormat::Text,
            mode: SearchModeArg::Stream,
            offline: false,
            socket: None,
        },
    };
    let err = run_cli_with_env(bad_search, &CliEnv::empty(), &mut Vec::new())
        .await
        .expect_err("bad query must fail before UDS resolution");
    assert!(matches!(err, AppError::InvalidQuery(_)));
    assert_eq!(err.exit_code_u8(), 2);

    let bad_hash = Cli {
        config: Some(cfg_path),
        command: Command::Lookup {
            hash: "not_hex".to_owned(),
            format: OutputFormat::Json,
            offline: false,
            socket: None,
        },
    };
    let err = run_cli_with_env(bad_hash, &CliEnv::empty(), &mut Vec::new())
        .await
        .expect_err("bad hash must fail before UDS resolution");
    assert!(matches!(err, AppError::ParseHash(_)));
    assert_eq!(err.exit_code_u8(), 2);
}

#[cfg(unix)]
async fn run_with_empty_env(cfg_path: &Path, command: Command) -> Vec<u8> {
    let mut out = Vec::new();
    run_cli_with_env(
        Cli {
            config: Some(cfg_path.to_path_buf()),
            command,
        },
        &CliEnv::empty(),
        &mut out,
    )
    .await
    .expect("run_cli_with_env succeeds");
    out
}

#[cfg(unix)]
fn online_query_commands(hash: &str, text: bool) -> [Command; 3] {
    let search_fmt = if text {
        SearchFormat::Text
    } else {
        SearchFormat::Ndjson
    };
    let out_fmt = if text {
        OutputFormat::Text
    } else {
        OutputFormat::Json
    };
    [
        Command::Search {
            query: "ubuntu".to_owned(),
            include_files: false,
            limit: None,
            format: search_fmt,
            mode: SearchModeArg::Stream,
            offline: false,
            socket: None,
        },
        Command::Stats {
            format: out_fmt,
            offline: false,
            socket: None,
        },
        Command::Lookup {
            hash: hash.to_owned(),
            format: out_fmt,
            offline: false,
            socket: None,
        },
    ]
}

#[cfg(unix)]
#[tokio::test]
async fn online_search_stats_lookup_and_broken_pipe_against_live_api_server() {
    let dir = TempDir::new().expect("tempdir");
    let uds_dir = tempfile::Builder::new()
        .prefix("btapp_")
        .tempdir_in("/tmp")
        .expect("short /tmp dir");
    let sock_path = uds_dir.path().join("api.sock");
    let cfg_path = dir.path().join("btindexer.textproto");
    std::fs::write(
        &cfg_path,
        format!(
            "storage {{\n  data_dir: {}\n}}\napi {{\n  listen_unix: {}\n}}\n",
            textproto_path(&dir.path().join("data")),
            textproto_path(&sock_path)
        ),
    )
    .expect("write cfg");
    let v1 = populate_single_torrent(&cfg_path);
    let mut rebuild_out = Vec::new();
    run_cli_with_env(
        Cli {
            config: Some(cfg_path.clone()),
            command: Command::RebuildSearch { resume: false },
        },
        &CliEnv::empty(),
        &mut rebuild_out,
    )
    .await
    .expect("rebuild-search succeeds");
    let rebuild_str = String::from_utf8(rebuild_out).expect("utf8");
    assert!(rebuild_str.contains("scanned_rows: 1"));
    assert!(rebuild_str.contains("last_indexed_id: 1"));

    let cfg = bt_config::load_from_file(&cfg_path)
        .expect("load cfg")
        .config;
    let ApiConfigResolved::Enabled { listeners, .. } = &cfg.api else {
        panic!("expected enabled api");
    };
    let bound = ApiServer::bind(listeners).await.expect("bind");
    let (server_stop_tx, server_stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        run_serve_search_only_with_shutdown(cfg, bound, None, async move {
            let _ = server_stop_rx.await;
            "SIGTERM"
        })
        .await
    });

    let [search_cmd, stats_cmd, lookup_cmd] = online_query_commands(&v1.to_string(), false);
    let hit: TorrentDto = serde_json::from_slice(&run_with_empty_env(&cfg_path, search_cmd).await)
        .expect("search json");
    assert_eq!(hit.name, "Ubuntu 24.04");

    let stats_dto: StatsDto =
        serde_json::from_slice(&run_with_empty_env(&cfg_path, stats_cmd).await)
            .expect("stats json");
    assert_eq!(stats_dto.store.torrent_count, 1);
    let si = stats_dto
        .search_index
        .expect("search_only should report read-only search_index stats");
    assert_eq!(si.last_indexed_id, 1);
    assert_eq!(si.lag_rows, 0);
    assert_eq!(si.docs, 1);
    assert!(si.commits_total.is_none());

    let looked: TorrentDto =
        serde_json::from_slice(&run_with_empty_env(&cfg_path, lookup_cmd).await)
            .expect("lookup json");
    assert_eq!(looked.name, "Ubuntu 24.04");

    for cmd in online_query_commands(&v1.to_string(), true) {
        let err = run_cli_with_env(
            Cli {
                config: Some(cfg_path.clone()),
                command: cmd,
            },
            &CliEnv::empty(),
            &mut BrokenPipeWriter,
        )
        .await
        .expect_err("broken pipe expected");
        assert!(matches!(err, AppError::BrokenPipe));
        assert_eq!(err.exit_code_u8(), 0);
    }

    let _ = server_stop_tx.send(());
    server_task
        .await
        .expect("join")
        .expect("clean server shutdown");
}

async fn run_offline_search_text(
    cfg_path: &Path,
    query: &str,
    mode: SearchModeArg,
) -> Result<String, AppError> {
    let mut out = Vec::new();
    run_cli_with_env(
        Cli {
            config: Some(cfg_path.to_path_buf()),
            command: Command::Search {
                query: query.to_owned(),
                include_files: false,
                limit: None,
                format: SearchFormat::Ndjson,
                mode,
                offline: true,
                socket: None,
            },
        },
        &CliEnv::empty(),
        &mut out,
    )
    .await?;
    Ok(String::from_utf8(out).expect("utf8"))
}

async fn run_offline_stats_dto(cfg_path: &Path) -> StatsDto {
    let mut out = Vec::new();
    run_cli_with_env(
        Cli {
            config: Some(cfg_path.to_path_buf()),
            command: Command::Stats {
                format: OutputFormat::Json,
                offline: true,
                socket: None,
            },
        },
        &CliEnv::empty(),
        &mut out,
    )
    .await
    .expect("offline stats succeeds");
    serde_json::from_slice(&out).expect("stats json")
}

#[tokio::test]
async fn offline_search_and_rebuild_when_search_index_disabled() {
    let dir = TempDir::new().expect("tempdir");
    let data_dir = dir.path().join("data");
    let disabled_cfg = dir.path().join("disabled.textproto");
    std::fs::write(
        &disabled_cfg,
        format!(
            "storage {{\n  data_dir: {}\n}}\napi {{\n  disable_api: true\n}}\nsearch {{\n  disable_search_index: true\n}}\n",
            textproto_path(&data_dir),
        ),
    )
    .expect("write disabled cfg");
    let _v1 = populate_single_torrent(&disabled_cfg);

    let rebuild_err = run_cli_with_env(
        Cli {
            config: Some(disabled_cfg.clone()),
            command: Command::RebuildSearch { resume: false },
        },
        &CliEnv::empty(),
        &mut Vec::new(),
    )
    .await
    .expect_err("rebuild-search when disabled must return Usage (exit 2)");
    assert!(matches!(rebuild_err, AppError::Usage(_)));
    assert_eq!(rebuild_err.exit_code_u8(), 2);

    for mode in [SearchModeArg::Stream, SearchModeArg::Ranked] {
        let err = run_offline_search_text(&disabled_cfg, "ubuntu", mode)
            .await
            .expect_err("indexed search when disabled must fail fast");
        assert!(matches!(
            err,
            AppError::Search(SearchError::SearchIndexDisabled)
        ));
        assert_eq!(err.exit_code_u8(), 1);
    }

    let linear_out = run_offline_search_text(&disabled_cfg, "ubuntu", SearchModeArg::Linear)
        .await
        .expect("linear search works even with disabled search index");
    assert!(linear_out.contains("Ubuntu 24.04"));
    assert!(
        run_offline_stats_dto(&disabled_cfg)
            .await
            .search_index
            .is_none()
    );
}

#[tokio::test]
async fn offline_search_missing_index_fails_while_stats_fails_open() {
    let dir = TempDir::new().expect("tempdir");
    let enabled_cfg = write_test_config(&dir, true);
    let _v1 = populate_single_torrent(&enabled_cfg);

    let capture = LogCaptureWriter::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(capture.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let missing_err = run_offline_search_text(&enabled_cfg, "ubuntu", SearchModeArg::Stream)
        .await
        .expect_err("missing search_index/ must fail offline stream");
    assert!(matches!(
        missing_err,
        AppError::Search(SearchError::IndexMissing(_))
    ));

    let stats_before = run_offline_stats_dto(&enabled_cfg).await;
    assert!(stats_before.search_index.is_none());

    // Calling collect_readonly_stats directly on this thread confirms WARN log capture.
    let resolved_cfg = bt_config::load_from_file(&enabled_cfg)
        .expect("load cfg")
        .config;
    let direct_stats = collect_readonly_stats(&resolved_cfg.storage, &resolved_cfg.search)
        .expect("collect_readonly_stats fails open");
    assert!(direct_stats.search_index.is_none());
    assert!(
        String::from_utf8_lossy(&capture.0.lock().unwrap())
            .contains("failed to inspect search index during offline stats")
    );
}

#[tokio::test]
async fn offline_search_modes_concurrent_reader_and_rebuild_resume() {
    use bt_protocol::infohash::InfoHashV2;

    let dir = TempDir::new().expect("tempdir");
    let enabled_cfg = write_test_config(&dir, true);
    let _v1 = populate_single_torrent(&enabled_cfg);

    run_cli_with_env(
        Cli {
            config: Some(enabled_cfg.clone()),
            command: Command::RebuildSearch { resume: false },
        },
        &CliEnv::empty(),
        &mut Vec::new(),
    )
    .await
    .expect("rebuild-search succeeds");

    let unindexable_err = run_offline_search_text(&enabled_cfg, "---", SearchModeArg::Stream)
        .await
        .expect_err("unindexable query must return exit 2 offline");
    assert_eq!(unindexable_err.exit_code_u8(), 2);

    let resolved = bt_config::load_from_file(&enabled_cfg)
        .expect("load cfg")
        .config;
    let (store, _) = TorrentStore::open(&resolved.storage).expect("open store");
    let v2: InfoHashV2 = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
        .parse()
        .expect("v2");
    let rec2 = NewTorrentRecord::new(
        InfoHash::V2(v2),
        "Debian Bookworm Live".to_owned(),
        20_000,
        StoredFilesLayout::SingleFile,
        false,
        None,
        1_700_000_010,
        2,
    )
    .expect("record 2");
    store.persist_batch(&[rec2]).expect("persist 2");
    store.sync().expect("sync 2");
    drop(store);

    let SearchConfigResolved::Enabled(ref search_cfg) = resolved.search else {
        panic!("expected enabled search config");
    };
    let held_writer =
        SearchIndexWriter::open_or_create(&resolved.storage.search_index_dir, search_cfg, 2)
            .expect("open writer");

    let concurrent_out = run_offline_search_text(&enabled_cfg, "ubuntu", SearchModeArg::Ranked)
        .await
        .expect("offline ranked search succeeds while writer holds lock");
    assert!(concurrent_out.contains("Ubuntu 24.04"));

    let locked_rebuild = run_cli_with_env(
        Cli {
            config: Some(enabled_cfg.clone()),
            command: Command::RebuildSearch { resume: false },
        },
        &CliEnv::empty(),
        &mut Vec::new(),
    )
    .await
    .expect_err("rebuild-search while locked must fail fast");
    assert!(matches!(
        locked_rebuild,
        AppError::Search(SearchError::IndexLocked(_))
    ));
    drop(held_writer);

    let mut resume_out = Vec::new();
    run_cli_with_env(
        Cli {
            config: Some(enabled_cfg.clone()),
            command: Command::RebuildSearch { resume: true },
        },
        &CliEnv::empty(),
        &mut resume_out,
    )
    .await
    .expect("rebuild-search --resume succeeds");
    let resume_text = String::from_utf8(resume_out).expect("utf8");
    assert!(resume_text.contains("scanned_rows: 1\n"));
    assert!(resume_text.contains("last_indexed_id: 2\n"));

    let si = run_offline_stats_dto(&enabled_cfg)
        .await
        .search_index
        .expect("search_index present");
    assert_eq!(si.last_indexed_id, 2);
    assert_eq!(si.lag_rows, 0);
    assert_eq!(si.docs, 2);
    assert!(si.commits_total.is_none());
}

async fn tcp_http_get(addr: std::net::SocketAddr, path: &str) -> io::Result<String> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut stream = tokio::net::TcpStream::connect(addr).await?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await?;
    Ok(raw)
}

#[tokio::test]
async fn daemon_with_disabled_api_fails_fast_when_search_index_locked_and_indexes_with_api() {
    let dir = TempDir::new().expect("tempdir");
    let data_dir = dir.path().join("data");
    let cfg_path = dir.path().join("btindexer.textproto");

    let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
    let boot_addr = silent_boot.local_addr().expect("boot addr");
    std::fs::write(
        &cfg_path,
        format!(
            "storage {{\n  data_dir: {}\n}}\ndht {{\n  disable_ipv6: true\n  listen_ipv4: \"127.0.0.1:{}\"\n  disable_default_bootstrap_nodes: true\n  bootstrap_nodes: [\"{}\"]\n  disable_node_persistence: true\n}}\nsearch {{\n  commit_interval_secs: 1\n}}\napi {{\n  listen_addr: \"127.0.0.1:0\"\n}}\n",
            textproto_path(&data_dir),
            alloc_free_v4_port(),
            boot_addr,
        ),
    )
    .expect("write cfg");
    let _ = populate_single_torrent(&cfg_path);

    let cfg = bt_config::load_from_file(&cfg_path)
        .expect("load cfg")
        .config;
    let SearchConfigResolved::Enabled(ref search_cfg) = cfg.search else {
        panic!("expected enabled search");
    };

    // 1. Even with api.disable_api == true, daemon open_or_create fails fast on locked search index
    //    BEFORE binding DHT sockets.
    let held_lock = SearchIndexWriter::open_or_create(&cfg.storage.search_index_dir, search_cfg, 1)
        .expect("acquire search lock");
    let mut no_api_cfg = cfg.clone();
    no_api_cfg.api = ApiConfigResolved::Disabled;
    let lock_err =
        run_serve_daemon_with_shutdown(no_api_cfg, DerivedPrewarmPolicy::Skip, None, None, async {
            "SIGTERM"
        })
        .await
        .expect_err("daemon must fail fast on locked search index even when API is disabled");
    assert!(matches!(
        lock_err,
        AppError::Search(SearchError::IndexLocked(_))
    ));
    drop(held_lock);

    // 2. Live daemon with API catches up pre-existing SQLite row, serves /v1/stats and WebUI /,
    //    and releases search index writer lock cleanly on shutdown.
    let web_ui_dir = dir.path().join("webui");
    std::fs::create_dir_all(&web_ui_dir).expect("mkdir webui");
    std::fs::write(
        web_ui_dir.join("index.html"),
        "<!doctype html><h1>daemon UI</h1>",
    )
    .expect("write index.html");
    let protected = bt_config::collect_protected_runtime_paths(&cfg.storage, &cfg.dht, &cfg.api);
    let verified_ui = VerifiedWebUiDir::open_existing(&web_ui_dir, &protected, dir.path())
        .expect("verify daemon webui");

    let ApiConfigResolved::Enabled { ref listeners, .. } = cfg.api else {
        panic!("expected enabled API");
    };
    let bound = ApiServer::bind(listeners).await.expect("bind TCP");
    let tcp_addr = bound.tcp_addr().expect("tcp addr");
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let daemon_handle = tokio::spawn(run_serve_daemon_with_shutdown(
        cfg.clone(),
        DerivedPrewarmPolicy::Skip,
        Some(bound),
        Some(verified_ui),
        async move {
            let _ = stop_rx.await;
            "SIGTERM"
        },
    ));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(raw) = tcp_http_get(tcp_addr, "/v1/stats").await
            && let Some((_, body)) = raw.split_once("\r\n\r\n")
            && let Ok(dto) = serde_json::from_str::<StatsDto>(body)
            && let Some(si) = dto.search_index
            && si.last_indexed_id == 1
            && si.lag_rows == 0
            && si.docs == 1
            && si.commits_total.is_some_and(|c| c >= 1)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for daemon SearchIndexerTask to index row 1"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Confirm daemon-mode HTTP server also serves the verified static WebUI on GET /.
    let raw = tcp_http_get(tcp_addr, "/").await.expect("GET /");
    assert!(
        raw.starts_with("HTTP/1.1 200 OK"),
        "unexpected GET /:\n{raw}"
    );
    assert!(raw.contains("<h1>daemon UI</h1>"), "missing body:\n{raw}");

    let _ = stop_tx.send(());
    daemon_handle
        .await
        .expect("join daemon")
        .expect("clean daemon shutdown");
    drop(silent_boot);
}

#[test]
fn resolve_web_ui_dir_enforces_precedence_api_enabled_validation_and_overlap() {
    let base = load_from_str(
        "storage {\n  data_dir: \"/srv/bt/data\"\n}\napi {\n  listen_unix: \"/run/bt/api.sock\"\n  web_ui_dir: \"/srv/bt/from-cfg\"\n}\n",
    )
    .expect("load base")
    .config;

    // 1. None CLI falls back to config api.web_ui_dir.
    assert_eq!(
        resolve_web_ui_dir(None, &base)
            .expect("config fallback")
            .as_ref()
            .map(WebUiDir::as_path),
        Some(Path::new("/srv/bt/from-cfg"))
    );

    // 2. CLI overrides valid config web_ui_dir.
    assert_eq!(
        resolve_web_ui_dir(Some(Path::new("/srv/bt/from-cli")), &base)
            .expect("cli override")
            .as_ref()
            .map(WebUiDir::as_path),
        Some(Path::new("/srv/bt/from-cli"))
    );

    // 3. CLI overrides broken/missing config web_ui_dir without touching disk.
    let broken_cfg = load_from_str(
        "storage {\n  data_dir: \"/srv/bt/data\"\n}\napi {\n  web_ui_dir: \"/definitely/missing/dir\"\n}\n",
    )
    .expect("load broken")
    .config;
    assert_eq!(
        resolve_web_ui_dir(Some(Path::new("/srv/bt/cli-wins")), &broken_cfg)
            .expect("cli overrides broken config")
            .as_ref()
            .map(WebUiDir::as_path),
        Some(Path::new("/srv/bt/cli-wins"))
    );

    // 4. Empty, whitespace-only, or NUL CLI -> AppError::Usage (exit 2).
    for bad in ["", "   ", "/tmp/bad\0ui"] {
        let err = resolve_web_ui_dir(Some(Path::new(bad)), &base)
            .expect_err("malformed CLI path must fail");
        assert!(matches!(err, AppError::Usage(_)));
        assert_eq!(err.exit_code_u8(), 2);
    }

    // 5. CLI overlapping storage.data_dir or api.listen_unix -> AppError::Usage (exit 2).
    for overlap in [
        "/srv/bt/data",
        "/srv/bt/data/ui",
        "/run/bt/api.sock",
        "/run/bt",
    ] {
        let err = resolve_web_ui_dir(Some(Path::new(overlap)), &base)
            .expect_err("overlapping CLI path must fail");
        assert!(matches!(err, AppError::Usage(_)), "overlap={overlap}");
        assert_eq!(err.exit_code_u8(), 2, "overlap={overlap}");
    }

    // 6. api.disable_api: true + CLI override -> AppError::Usage (exit 2); None -> Ok(None).
    let disabled_cfg = load_from_str("api {\n  disable_api: true\n}\n")
        .expect("load disabled")
        .config;
    assert_eq!(resolve_web_ui_dir(None, &disabled_cfg).expect("none"), None);
    let err = resolve_web_ui_dir(Some(Path::new("/srv/bt/ui")), &disabled_cfg)
        .expect_err("cli with disabled api must fail");
    assert!(matches!(err, AppError::Usage(_)));
    assert_eq!(err.exit_code_u8(), 2);
}

#[tokio::test]
async fn live_and_read_only_lookup_services_support_lookup_by_id_and_cancellation() {
    use std::num::NonZeroU64;

    use bt_protocol::metainfo::TorrentFile;
    use bt_store::TriageDecision;

    let dir = TempDir::new().expect("tempdir");
    let cfg_path = write_test_config(&dir, false);
    let cfg = bt_config::load_from_file(&cfg_path)
        .expect("load config")
        .config;

    let v1: InfoHashV1 = "11223344556677889900aabbccddeeff00112233"
        .parse()
        .expect("v1");
    let now = current_unix_secs();
    let rec = NewTorrentRecord::new(
        InfoHash::V1(v1),
        "Arch Linux".to_owned(),
        20_000,
        StoredFilesLayout::MultiFile {
            total_files: NonZeroU64::new(2).expect("nz"),
            top_files: vec![
                TorrentFile {
                    path: "arch.iso".to_owned(),
                    size: 19_000,
                },
                TorrentFile {
                    path: "arch.iso.sig".to_owned(),
                    size: 1_000,
                },
            ],
        },
        false,
        Some("dht".to_owned()),
        now,
        4,
    )
    .expect("record");

    let (store, _) = TorrentStore::open(&cfg.storage).expect("open store");
    let outcome = store.persist_batch(&[rec]).expect("persist");
    let id = outcome.inserted[0].0;
    let missing_id = TorrentId::try_from_u64(999).expect("missing id");

    // Record an un-flushed passive hit into SwarmStatsBuffer so live lookup sees merged stats.
    let decisions = store
        .triage_batch(&[v1.to_dht_hash()], now)
        .expect("triage_batch");
    assert_eq!(
        decisions,
        vec![(v1.to_dht_hash(), TriageDecision::SkipKnown(id))]
    );
    assert_eq!(store.stats().expect("stats").dirty_stats_entries, 1);

    let live_store = Arc::new(store);
    let live_lookup = LiveLookupService {
        store: Arc::clone(&live_store),
    };
    let live_found = live_lookup
        .lookup_by_id(id)
        .await
        .expect("live lookup_by_id ok")
        .expect("live torrent present");
    assert_eq!(live_found.torrent.id, id);
    assert_eq!(live_found.torrent.files.len(), 2);
    let live_stats = live_found.stats.expect("merged live stats");
    assert_eq!(live_stats.passive_hits_total, 1);
    assert!(live_stats.recent_activity_milli > 0);
    assert!(
        live_lookup
            .lookup_by_id(missing_id)
            .await
            .expect("missing")
            .is_none()
    );

    live_store.sync().expect("sync store");
    drop(live_lookup);
    drop(live_store);

    let ro_store = Arc::new(
        ReadOnlyLookupStore::open_existing(&cfg.storage).expect("open ReadOnlyLookupStore"),
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ro_lookup = ReadOnlyDerivedLookupService {
        store: Arc::clone(&ro_store),
        shutdown_rx,
    };
    let ro_found = ro_lookup
        .lookup_by_id(id)
        .await
        .expect("ro lookup_by_id ok")
        .expect("ro torrent present");
    assert_eq!(ro_found.torrent.id, id);
    assert_eq!(ro_found.torrent.files.len(), 2);
    assert!(ro_found.stats.is_some());
    assert!(
        ro_lookup
            .lookup_by_id(missing_id)
            .await
            .expect("missing")
            .is_none()
    );

    let _ = shutdown_tx.send(true);
    assert!(matches!(
        ro_lookup.lookup_by_id(id).await,
        Err(LookupError::Cancelled)
    ));
}

#[test]
fn compute_derived_prewarm_policy_matrix() {
    use std::num::{NonZeroU64, NonZeroUsize};

    const GIB: u64 = 1024 * 1024 * 1024;
    const MIB: u64 = 1024 * 1024;

    let mut storage = load_from_str("").expect("default config").config.storage;
    storage.triage_cache.memory_size = MemorySizeMb::new(128, "triage_mb").expect("valid");
    storage.fjall.cache_size = MemorySizeMb::new(256, "fjall_mb").expect("valid");
    let fixed_reserved = 128 * MIB + 256 * MIB + GIB;

    let host_with = |ram_bytes: u64, derived_storage: StorageKind| HostResources {
        total_ram_bytes: ram_bytes,
        cpu_count: NonZeroUsize::new(4).expect("nz"),
        metadata_storage: StorageKind::Hdd,
        derived_storage,
        search_index_storage: StorageKind::Hdd,
        warnings: Vec::new(),
    };

    // 1. SSD derived storage always skips regardless of RAM.
    assert_eq!(
        compute_derived_prewarm_policy(&host_with(16 * GIB, StorageKind::Ssd), &storage),
        DerivedPrewarmPolicy::Skip
    );

    // 2. HDD with 0, 512 MiB, or <= 1 GiB RAM skips (OS headroom leaves 0 budget).
    for ram in [0, 512 * MIB, GIB] {
        assert_eq!(
            compute_derived_prewarm_policy(&host_with(ram, StorageKind::Hdd), &storage),
            DerivedPrewarmPolicy::Skip,
            "ram={ram}"
        );
    }

    // 3. HDD with 2 GiB: total - reserved (640 MiB) < total / 2 (1024 MiB) -> 640 MiB.
    assert_eq!(
        compute_derived_prewarm_policy(&host_with(2 * GIB, StorageKind::Hdd), &storage),
        DerivedPrewarmPolicy::Sequential {
            max_bytes: NonZeroU64::new(2 * GIB - fixed_reserved).expect("nz"),
            max_duration: MAX_DERIVED_PREWARM_DURATION,
        }
    );

    // 4. HDD with 4 GiB, 8 GiB, 16 GiB -> bounded by total_ram_bytes / 2.
    for ram_gib in [4_u64, 8, 16] {
        let ram = ram_gib * GIB;
        assert_eq!(
            compute_derived_prewarm_policy(&host_with(ram, StorageKind::Hdd), &storage),
            DerivedPrewarmPolicy::Sequential {
                max_bytes: NonZeroU64::new(ram / 2).expect("nz"),
                max_duration: MAX_DERIVED_PREWARM_DURATION,
            },
            "ram_gib={ram_gib}"
        );
    }

    // 5. Oversized triage_cache / fjall.cache saturates cleanly to Skip without overflow/underflow.
    let mut huge_storage = storage;
    huge_storage.triage_cache.memory_size =
        MemorySizeMb::new(1_048_576, "triage_mb").expect("valid");
    huge_storage.fjall.cache_size = MemorySizeMb::new(1_048_576, "fjall_mb").expect("valid");
    assert_eq!(
        compute_derived_prewarm_policy(&host_with(4 * GIB, StorageKind::Hdd), &huge_storage),
        DerivedPrewarmPolicy::Skip
    );
}

#[tokio::test]
async fn live_stats_service_oncelock_before_and_after_set_on_v1_stats_and_prometheus_metrics() {
    use std::sync::OnceLock;

    use crate::api::ApiState;

    let dir = TempDir::new().expect("tempdir");
    let cfg_path = write_test_config(&dir, false);
    let cfg = bt_config::load_from_file(&cfg_path)
        .expect("load config")
        .config;
    let (store, _) = TorrentStore::open(&cfg.storage).expect("open store");
    let store = Arc::new(store);

    let search = Arc::new(
        CompositeSearchEngine::<SqliteSourceFactory, SqliteSourceFactory, LiveStatsLookup>::new(
            None,
            Arc::new(SqliteSourceFactory::new(&cfg.storage.metadata_db_path)),
            Arc::new(LiveStatsLookup::new(Arc::clone(&store))),
            DEFAULT_SCAN_CHUNK_SIZE,
            DEFAULT_MAX_CONCURRENT_SEARCHES,
        )
        .expect("composite search"),
    );

    let crawler_metrics_slot: Arc<OnceLock<Arc<CrawlerMetrics>>> = Arc::new(OnceLock::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let state = ApiState {
        search,
        lookup: Arc::new(LiveLookupService {
            store: Arc::clone(&store),
        }),
        stats: Arc::new(LiveStatsService {
            store: Arc::clone(&store),
            search_index: None,
            dht_metrics: Arc::new(DhtMetrics::default()),
            metainfo_metrics: Arc::new(MetainfoMetrics::default()),
            crawler_metrics: Arc::clone(&crawler_metrics_slot),
        }),
        health: Arc::new(LiveHealthService {
            store: Arc::clone(&store),
        }),
        shutdown_rx,
        web_ui_dir: None,
    };

    let bound = ApiServer::bind(&ApiListeners::TcpOnly(
        "127.0.0.1:0".parse().expect("loopback"),
    ))
    .await
    .expect("bind api");
    let tcp_addr = bound.tcp_addr().expect("tcp addr");
    let api_handle = ApiServer::serve(bound, state, shutdown_tx);

    // Before OnceLock::set: /v1/stats and /metrics expose crawler counters at 0.
    let raw_stats_before = tcp_http_get(tcp_addr, "/v1/stats")
        .await
        .expect("GET /v1/stats before");
    assert!(raw_stats_before.starts_with("HTTP/1.1 200 OK"));
    let (_, body_before) = raw_stats_before.split_once("\r\n\r\n").expect("http split");
    let dto_before: StatsDto = serde_json::from_str(body_before).expect("decode StatsDto before");
    assert_eq!(
        dto_before.crawler,
        Some(CrawlerMetricsSnapshot::default().into())
    );

    let raw_metrics_before = tcp_http_get(tcp_addr, "/metrics")
        .await
        .expect("GET /metrics before");
    assert!(raw_metrics_before.starts_with("HTTP/1.1 200 OK"));
    assert!(
        raw_metrics_before.contains("btindexer_crawler_bootstrap_runs_total 0\n"),
        "missing zeroed crawler series in /metrics before set:\n{raw_metrics_before}"
    );

    // Publish live CrawlerMetrics via OnceLock::set and increment bootstrap_runs.
    let live_crawler_metrics = Arc::new(CrawlerMetrics::default());
    live_crawler_metrics.inc_bootstrap_runs();
    assert!(crawler_metrics_slot.set(live_crawler_metrics).is_ok());

    let raw_stats_after = tcp_http_get(tcp_addr, "/v1/stats")
        .await
        .expect("GET /v1/stats after");
    assert!(raw_stats_after.starts_with("HTTP/1.1 200 OK"));
    let (_, body_after) = raw_stats_after.split_once("\r\n\r\n").expect("http split");
    let dto_after: StatsDto = serde_json::from_str(body_after).expect("decode StatsDto after");
    assert_eq!(dto_after.crawler.expect("crawler dto").bootstrap_runs, 1);

    let raw_metrics_after = tcp_http_get(tcp_addr, "/metrics")
        .await
        .expect("GET /metrics after");
    assert!(raw_metrics_after.starts_with("HTTP/1.1 200 OK"));
    assert!(
        raw_metrics_after.contains("btindexer_crawler_bootstrap_runs_total 1\n"),
        "missing incremented crawler series in /metrics after set:\n{raw_metrics_after}"
    );

    api_handle.shutdown().await;
}

#[tokio::test]
async fn daemon_serves_api_during_paused_prewarm_and_transitions_to_live_crawler() {
    use std::num::NonZeroU64;

    let dir = TempDir::new().expect("tempdir");
    let data_dir = dir.path().join("data");
    let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
    let boot_addr = silent_boot.local_addr().expect("boot addr");

    let cfg_text = daemon_cfg_text(&data_dir, alloc_free_v4_port(), boot_addr, true)
        .replace("disable_api: true", "listen_addr: \"127.0.0.1:0\"");
    let cfg = load_from_str(&cfg_text).expect("load cfg").config;
    let ApiConfigResolved::Enabled { ref listeners, .. } = cfg.api else {
        panic!("expected enabled API");
    };
    let bound = ApiServer::bind(listeners).await.expect("bind TCP");
    let tcp_addr = bound.tcp_addr().expect("tcp addr");

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (unblock_tx, unblock_rx) = std::sync::mpsc::channel::<()>();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();

    let policy = DerivedPrewarmPolicy::Sequential {
        max_bytes: NonZeroU64::new(1024 * 1024).expect("nz"),
        max_duration: Duration::from_secs(60),
    };
    let daemon = tokio::spawn(run_serve_daemon_with_prewarm_and_shutdown(
        cfg,
        policy,
        Some(bound),
        None,
        async move {
            let _ = stop_rx.await;
            "SIGTERM"
        },
        move |_store, _cfg, _cancel| {
            let _ = entered_tx.send(());
            let _ = unblock_rx.recv();
            PrewarmReport {
                outcome: PrewarmOutcome::Completed,
                files_read: 2,
                bytes_read: 2048,
                elapsed: Duration::from_millis(4),
            }
        },
    ));

    // Wait until daemon is deterministically paused inside Step 4 pre-warm.
    tokio::time::timeout(Duration::from_secs(5), entered_rx)
        .await
        .expect("prewarm should start")
        .expect("entered_tx");

    // During paused pre-warm: /healthz and /v1/stats return 200 OK with zeroed crawler counters.
    let health_raw = tcp_http_get(tcp_addr, "/healthz")
        .await
        .expect("GET /healthz during prewarm");
    assert!(
        health_raw.starts_with("HTTP/1.1 200 OK"),
        "expected 200 OK from /healthz during prewarm:\n{health_raw}"
    );
    let stats_raw = tcp_http_get(tcp_addr, "/v1/stats")
        .await
        .expect("GET /v1/stats during prewarm");
    assert!(
        stats_raw.starts_with("HTTP/1.1 200 OK"),
        "expected 200 OK from /v1/stats during prewarm:\n{stats_raw}"
    );
    let (_, stats_body) = stats_raw.split_once("\r\n\r\n").expect("http split");
    let dto_during: StatsDto = serde_json::from_str(stats_body).expect("decode StatsDto");
    assert_eq!(
        dto_during.crawler,
        Some(CrawlerMetricsSnapshot::default().into())
    );

    // Unblock pre-warm -> crawler starts in Step 5 and OnceLock transitions to live metrics.
    unblock_tx.send(()).expect("unblock prewarm");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(raw) = tcp_http_get(tcp_addr, "/v1/stats").await
            && let Some((_, body)) = raw.split_once("\r\n\r\n")
            && let Ok(dto) = serde_json::from_str::<StatsDto>(body)
            && dto.crawler.is_some_and(|c| c.bootstrap_runs >= 1)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for crawler metrics to go live after prewarm"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let _ = stop_tx.send(());
    daemon.await.expect("join").expect("clean shutdown");
    drop(silent_boot);
}

fn assert_store_and_search_locks_released(cfg: &bt_config::ResolvedConfig) {
    let (reopened_store, _) =
        TorrentStore::open(&cfg.storage).expect("derived lock must be released");
    drop(reopened_store);
    let SearchConfigResolved::Enabled(ref search_cfg) = cfg.search else {
        panic!("expected enabled search");
    };
    let reopened_search =
        SearchIndexWriter::open_or_create(&cfg.storage.search_index_dir, search_cfg, 0)
            .expect("search index lock must be released");
    drop(reopened_search);
}

#[tokio::test]
async fn daemon_mid_prewarm_sigterm_cancels_prewarm_releases_locks_preserves_dht_nodes_and_skips_crawler()
 {
    use std::num::NonZeroU64;
    use std::sync::atomic::{AtomicBool, Ordering};

    use bt_protocol::dht_nodes_proto::{
        PersistedBep51Support, PersistedNodeEntry, PersistedNodeSnapshot,
    };

    let dir = TempDir::new().expect("tempdir");
    let data_dir = dir.path().join("data");
    let persisted_path = data_dir.join("dht_nodes.pb");
    save_persisted_nodes(
        &persisted_path,
        &PersistedNodeSnapshot {
            saved_at_unix: 1_700_000_000,
            nodes: vec![PersistedNodeEntry {
                id: None,
                addr: "198.51.100.77:6881".parse().expect("addr"),
                bep42_verified: false,
                bep51_support: PersistedBep51Support::Unknown,
                last_responded_unix: 1_700_000_000,
            }],
        },
    )
    .expect("seed dht_nodes.pb");
    let before_dht_bytes = std::fs::read(&persisted_path).expect("read seeded dht_nodes.pb");

    let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
    let boot_addr = silent_boot.local_addr().expect("boot addr");
    let cfg_text = daemon_cfg_text(&data_dir, alloc_free_v4_port(), boot_addr, false)
        .replace("disable_api: true", "listen_addr: \"127.0.0.1:0\"");
    let cfg = load_from_str(&cfg_text).expect("load cfg").config;
    let ApiConfigResolved::Enabled { ref listeners, .. } = cfg.api else {
        panic!("expected enabled API");
    };
    let bound = ApiServer::bind(listeners).await.expect("bind TCP");

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let observed_cancel = Arc::new(AtomicBool::new(false));
    let observed_cancel_clone = Arc::clone(&observed_cancel);
    let crawler_called = Arc::new(AtomicBool::new(false));
    let crawler_called_clone = Arc::clone(&crawler_called);

    let policy = DerivedPrewarmPolicy::Sequential {
        max_bytes: NonZeroU64::new(1024 * 1024).expect("nz"),
        max_duration: Duration::from_secs(60),
    };
    let daemon = tokio::spawn(run_serve_daemon_with_hooks_for_test(
        cfg.clone(),
        policy,
        Some(bound),
        None,
        async move {
            let _ = stop_rx.await;
            "SIGTERM"
        },
        move |_store, _cfg, cancel| {
            let _ = entered_tx.send(());
            while !cancel.is_cancelled() {
                std::thread::sleep(Duration::from_millis(1));
            }
            observed_cancel_clone.store(true, Ordering::SeqCst);
            PrewarmReport {
                outcome: PrewarmOutcome::Cancelled,
                files_read: 0,
                bytes_read: 0,
                elapsed: Duration::from_millis(1),
            }
        },
        move |_cfg, _store, started| {
            crawler_called_clone.store(true, Ordering::SeqCst);
            Err((
                started.into_dht(),
                AppError::Io(io::Error::other("crawler must not be called")),
            ))
        },
    ));

    tokio::time::timeout(Duration::from_secs(5), entered_rx)
        .await
        .expect("prewarm started")
        .expect("entered_tx");

    let _ = stop_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), daemon)
        .await
        .expect("daemon exits promptly after cancel")
        .expect("join")
        .expect("early SIGTERM during prewarm exits Ok(())");
    drop(silent_boot);

    assert!(observed_cancel.load(Ordering::SeqCst));
    assert!(!crawler_called.load(Ordering::SeqCst));
    assert_eq!(
        std::fs::read(&persisted_path).expect("read dht_nodes.pb after"),
        before_dht_bytes
    );

    assert_store_and_search_locks_released(&cfg);
}

#[tokio::test]
async fn daemon_step5_crawler_start_failure_tears_down_api_and_dht_and_releases_locks() {
    let dir = TempDir::new().expect("tempdir");
    let data_dir = dir.path().join("data");
    let silent_boot = std::net::UdpSocket::bind("127.0.0.1:0").expect("silent boot");
    let boot_addr = silent_boot.local_addr().expect("boot addr");
    let dht_port = alloc_free_v4_port();

    let cfg_text = daemon_cfg_text(&data_dir, dht_port, boot_addr, true)
        .replace("disable_api: true", "listen_addr: \"127.0.0.1:0\"");
    let cfg = load_from_str(&cfg_text).expect("load cfg").config;
    let ApiConfigResolved::Enabled { ref listeners, .. } = cfg.api else {
        panic!("expected enabled API");
    };
    let bound = ApiServer::bind(listeners).await.expect("bind TCP");
    let tcp_addr = bound.tcp_addr().expect("tcp addr");

    let err = run_serve_daemon_with_hooks_for_test(
        cfg.clone(),
        DerivedPrewarmPolicy::Skip,
        Some(bound),
        None,
        async { "SIGTERM" },
        |_store, _cfg, _cancel| unreachable!("prewarm skipped"),
        |_cfg, _store, started| {
            Err((
                started.into_dht(),
                AppError::Io(io::Error::other("injected step-5 crawler start failure")),
            ))
        },
    )
    .await
    .expect_err("step 5 crawler failure must propagate Err");
    assert!(matches!(err, AppError::Io(_)));
    drop(silent_boot);

    // ApiServer must be torn down cleanly (TCP port closed).
    let connect_res = tokio::net::TcpStream::connect(tcp_addr).await;
    assert!(
        connect_res.is_err(),
        "API listener must be closed after Step 5 failure"
    );

    // DhtService must be torn down cleanly (UDP port rebound immediately).
    let rebound_udp = std::net::UdpSocket::bind(("127.0.0.1", dht_port))
        .expect("DHT UDP port must be released after Step 5 failure");
    drop(rebound_udp);

    assert_store_and_search_locks_released(&cfg);
}
