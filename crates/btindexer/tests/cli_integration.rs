#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::fs;
use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::num::NonZeroU64;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use bt_protocol::infohash::{InfoHash, InfoHashV1, InfoHashV2};
use bt_protocol::metainfo::TorrentFile;
use bt_store::{NewTorrentRecord, StoredFilesLayout, TorrentStore};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_btindexer");

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn id(&self) -> u32 {
        self.0.as_ref().expect("child active").id()
    }

    fn wait_status(&mut self) -> std::process::ExitStatus {
        self.0.take().expect("child active").wait().expect("wait")
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn btindexer_cmd() -> Command {
    let mut cmd = Command::new(BIN);
    cmd.env_remove("BTINDEXER_CONFIG")
        .env_remove("XDG_CONFIG_HOME")
        .env_remove("HOME")
        .env_remove("XDG_RUNTIME_DIR");
    cmd
}

fn temp_dir_with_spaces(prefix: &str) -> TempDir {
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir()
        .expect("create tempdir")
}

fn write_config(
    dir: &Path,
    data_dir: &Path,
    listen_addr: Option<SocketAddr>,
    listen_unix: Option<&Path>,
    disable_api: bool,
) -> PathBuf {
    let cfg_path = dir.join("btindexer config.textproto");
    let mut api_lines = format!("  disable_api: {disable_api}\n");
    if let Some(addr) = listen_addr {
        let _ = writeln!(api_lines, "  listen_addr: \"{addr}\"");
    }
    if let Some(unix) = listen_unix {
        let _ = writeln!(api_lines, "  listen_unix: \"{}\"", unix.display());
    }
    let text = format!(
        "storage {{\n  data_dir: \"{}\"\n}}\napi {{\n{api_lines}}}\n",
        data_dir.display()
    );
    fs::write(&cfg_path, text).expect("write config");
    cfg_path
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

fn missing_v1() -> InfoHashV1 {
    "ffffffffffffffffffffffffffffffffffffffff"
        .parse()
        .expect("missing v1")
}

fn populate_store(cfg_path: &Path) -> TorrentStore {
    let outcome = bt_config::load_from_file(cfg_path).expect("load config");
    let (store, _) = TorrentStore::open(&outcome.config.storage).expect("open store");

    let ubuntu = NewTorrentRecord::new(
        InfoHash::V1(sample_v1()),
        "Ubuntu 24.04 LTS".to_owned(),
        4_500_000_000,
        StoredFilesLayout::MultiFile {
            total_files: NonZeroU64::new(2).expect("non-zero"),
            top_files: vec![
                TorrentFile {
                    path: "ubuntu-24.04.iso".to_owned(),
                    size: 4_499_999_000,
                },
                TorrentFile {
                    path: "SHA256SUMS".to_owned(),
                    size: 1_000,
                },
            ],
        },
        false,
        Some("dht".to_owned()),
        1_700_000_001,
        12,
    )
    .expect("ubuntu record");

    let ubuntu_beta = NewTorrentRecord::new(
        InfoHash::V2(sample_v2()),
        "Ubuntu 24.10 beta".to_owned(),
        2_000_000_000,
        StoredFilesLayout::SingleFile,
        false,
        None,
        1_700_000_002,
        3,
    )
    .expect("beta record");

    store
        .persist_batch(&[ubuntu, ubuntu_beta])
        .expect("persist batch");
    store.sync().expect("sync store");
    store
}

#[test]
fn bin_config_dump_emits_valid_reparseable_textproto() {
    let dir = temp_dir_with_spaces("btindexer bin dump ");
    let data_dir = dir.path().join("store data");
    let cfg_path = write_config(dir.path(), &data_dir, None, None, false);

    let output = btindexer_cmd()
        .args([
            "--config",
            cfg_path.to_str().expect("utf8"),
            "config",
            "dump",
        ])
        .output()
        .expect("run config dump");
    assert_eq!(output.status.code(), Some(0));

    let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
    let reparsed = bt_config::load_from_str(&stdout).expect("stdout must parse as textproto");
    assert_eq!(reparsed.config.storage.data_dir, data_dir);
}

fn run_btindexer_json(args: &[&str]) -> serde_json::Value {
    let out = btindexer_cmd().args(args).output().expect("run btindexer");
    assert_eq!(
        out.status.code(),
        Some(0),
        "expected exit 0 for {:?}, stderr: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("valid json stdout")
}

fn assert_offline_search_text(cfg_str: &str) {
    let text_out = btindexer_cmd()
        .args([
            "--config",
            cfg_str,
            "search",
            "--offline",
            "ubuntu NOT beta",
        ])
        .output()
        .expect("run text search");
    assert_eq!(text_out.status.code(), Some(0));
    let text_stdout = String::from_utf8(text_out.stdout).expect("utf8 text search");
    assert!(
        text_stdout.contains("Discovered At: 2023-11-14T22:13:21Z\n"),
        "expected UTC RFC 3339 timestamp in search text output:\n{text_stdout}"
    );
}

#[test]
fn bin_populated_store_search_lookup_stats_and_rebuild_with_lock_contention() {
    let dir = temp_dir_with_spaces("btindexer bin store ");
    let data_dir = dir.path().join("data with spaces");
    let cfg_path = write_config(dir.path(), &data_dir, None, None, true);
    let cfg_str = cfg_path.to_str().expect("utf8 cfg");

    // Hold `<derived_dir>.lock` live while running concurrent search & stats!
    let live_store = populate_store(&cfg_path);

    // 1. Concurrent `search --offline "ubuntu NOT beta" --format ndjson` & default text
    let hit = run_btindexer_json(&[
        "--config",
        cfg_str,
        "search",
        "--offline",
        "ubuntu NOT beta",
        "--include-files",
        "--format",
        "ndjson",
    ]);
    assert_eq!(hit["name"], "Ubuntu 24.04 LTS");
    assert_eq!(hit["files"].as_array().expect("files").len(), 2);
    assert_offline_search_text(cfg_str);

    // 2. Concurrent `stats --offline --format json` reports derived_locked=true
    let stats_json = run_btindexer_json(&[
        "--config",
        cfg_str,
        "stats",
        "--offline",
        "--format",
        "json",
    ]);
    assert_eq!(stats_json["mode"], "search_only");
    assert_eq!(stats_json["store"]["torrent_count"], 2);
    assert_eq!(stats_json["store"]["derived_locked"], true);

    // 3. `rebuild-derived` and `lookup --offline` fail with exit 1 while live_store holds lock
    let rebuild_locked = btindexer_cmd()
        .args(["--config", cfg_str, "rebuild-derived"])
        .output()
        .expect("run rebuild locked");
    assert_eq!(rebuild_locked.status.code(), Some(1));
    assert_eq!(rebuild_locked.stdout, [] as [u8; 0]);
    assert!(String::from_utf8_lossy(&rebuild_locked.stderr).contains("store lock"));

    let v1_str = sample_v1().to_string();
    let v2_str = sample_v2().to_string();
    let lookup_locked = btindexer_cmd()
        .args(["--config", cfg_str, "lookup", "--offline", &v1_str])
        .output()
        .expect("run lookup locked");
    assert_eq!(lookup_locked.status.code(), Some(1));
    assert_eq!(lookup_locked.stdout, [] as [u8; 0]);
    assert!(String::from_utf8_lossy(&lookup_locked.stderr).contains("GET /v1/torrents/"));

    drop(live_store);

    // 4. `lookup --offline` v1, v2, and missing hash
    let v1_json = run_btindexer_json(&[
        "--config",
        cfg_str,
        "lookup",
        "--offline",
        &v1_str,
        "--format",
        "json",
    ]);
    assert_eq!(v1_json["name"], "Ubuntu 24.04 LTS");

    let v2_json = run_btindexer_json(&[
        "--config",
        cfg_str,
        "lookup",
        "--offline",
        &v2_str,
        "--format",
        "json",
    ]);
    assert_eq!(v2_json["name"], "Ubuntu 24.10 beta");

    let missing_out = btindexer_cmd()
        .args([
            "--config",
            cfg_str,
            "lookup",
            "--offline",
            &missing_v1().to_string(),
        ])
        .output()
        .expect("run lookup missing");
    assert_eq!(missing_out.status.code(), Some(1));
    assert_eq!(missing_out.stdout, [] as [u8; 0]);
    assert_ne!(missing_out.stderr, [] as [u8; 0]);

    // 5. Offline `rebuild-derived` succeeds
    let rebuild_ok = btindexer_cmd()
        .args(["--config", cfg_str, "rebuild-derived"])
        .output()
        .expect("run rebuild ok");
    assert_eq!(rebuild_ok.status.code(), Some(0));
    let rebuild_stdout = String::from_utf8(rebuild_ok.stdout).expect("utf8");
    assert!(rebuild_stdout.contains("scanned_rows: 2"));
    assert!(rebuild_stdout.contains("indexed_hashes: 2"));
}

#[test]
fn bin_non_creating_offline_and_validation_before_io_exit_codes() {
    let dir = temp_dir_with_spaces("btindexer bin val ");
    let data_dir = dir.path().join("never_created");
    let cfg_path = write_config(dir.path(), &data_dir, None, None, true);
    let cfg_str = cfg_path.to_str().expect("utf8 cfg");

    // 1. Missing --config -> exit 2
    let missing_cfg = btindexer_cmd()
        .args([
            "--config",
            dir.path().join("missing.textproto").to_str().expect("utf8"),
            "stats",
        ])
        .output()
        .expect("run missing cfg");
    assert_eq!(missing_cfg.status.code(), Some(2));

    // 2. serve --search-only with disable_api: true -> exit 2
    let search_only_disabled = btindexer_cmd()
        .args(["--config", cfg_str, "serve", "--search-only"])
        .output()
        .expect("run serve search-only disabled");
    assert_eq!(search_only_disabled.status.code(), Some(2));

    // 3. Invalid query / invalid hash on missing DB (both offline and online) -> exit 2 & zero created files
    let bad_search = btindexer_cmd()
        .args(["--config", cfg_str, "search", "--offline", "\"unclosed"])
        .output()
        .expect("run bad search");
    assert_eq!(bad_search.status.code(), Some(2));
    assert!(!data_dir.exists());

    let bad_hash = btindexer_cmd()
        .args(["--config", cfg_str, "lookup", "--offline", "not_hex"])
        .output()
        .expect("run bad lookup");
    assert_eq!(bad_hash.status.code(), Some(2));
    assert!(!data_dir.exists());

    // 4. Valid offline lookup / stats on missing DB -> exit 1 & zero created files
    let missing_db_lookup = btindexer_cmd()
        .args([
            "--config",
            cfg_str,
            "lookup",
            "--offline",
            &sample_v1().to_string(),
        ])
        .output()
        .expect("run missing db lookup");
    assert_eq!(missing_db_lookup.status.code(), Some(1));
    assert!(!data_dir.exists());

    let missing_db_stats = btindexer_cmd()
        .args(["--config", cfg_str, "stats", "--offline"])
        .output()
        .expect("run missing db stats");
    assert_eq!(missing_db_stats.status.code(), Some(1));
    assert!(!data_dir.exists());
}

#[cfg(unix)]
fn send_http_request_tcp(addr: SocketAddr, req: &str) -> std::io::Result<String> {
    let mut stream = TcpStream::connect(addr)?;
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.write_all(req.as_bytes())?;
    let mut resp = String::new();
    stream.read_to_string(&mut resp)?;
    Ok(resp)
}

#[cfg(unix)]
fn send_http_request_uds(path: &Path, req: &str) -> std::io::Result<String> {
    let mut stream = UnixStream::connect(path)?;
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.write_all(req.as_bytes())?;
    let mut resp = String::new();
    stream.read_to_string(&mut resp)?;
    Ok(resp)
}

#[cfg(unix)]
fn uds_get_response(
    uds_path: &Path,
    path_and_query: &str,
    expected_status: &str,
) -> (String, String) {
    let req =
        format!("GET {path_and_query} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    let resp = send_http_request_uds(uds_path, &req).expect("UDS GET");
    assert!(
        resp.starts_with(expected_status),
        "expected {expected_status} for {path_and_query}, got:\n{resp}"
    );
    let (headers, body) = resp
        .split_once("\r\n\r\n")
        .expect("HTTP headers/body separator");
    (headers.to_owned(), body.to_owned())
}

#[cfg(unix)]
fn uds_get_body(uds_path: &Path, path_and_query: &str, expected_status: &str) -> String {
    uds_get_response(uds_path, path_and_query, expected_status).1
}

#[cfg(unix)]
fn assert_uds_search_only_metrics(uds_path: &Path) {
    let (metrics_headers, metrics_body) = uds_get_response(uds_path, "/metrics", "HTTP/1.1 200 OK");
    let metrics_headers_lower = metrics_headers.to_ascii_lowercase();
    assert!(
        metrics_headers_lower.contains(&format!(
            "content-type: {}",
            btindexer::CONTENT_TYPE_PROMETHEUS
        )),
        "missing Prometheus content-type header in:\n{metrics_headers}"
    );
    assert!(
        metrics_headers_lower.contains("x-content-type-options: nosniff"),
        "missing nosniff header in:\n{metrics_headers}"
    );
    assert!(
        metrics_headers_lower.contains("cache-control: no-store"),
        "missing no-store header in:\n{metrics_headers}"
    );
    assert!(
        metrics_body.contains("btindexer_mode_info{mode=\"search_only\"} 1"),
        "missing mode_info in:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("btindexer_store_torrents 2"),
        "missing store_torrents in:\n{metrics_body}"
    );
    for forbidden in [
        "btindexer_dht_",
        "btindexer_metainfo_",
        "btindexer_crawler_",
    ] {
        assert!(
            !metrics_body.contains(forbidden),
            "search-only /metrics must omit {forbidden}:\n{metrics_body}"
        );
    }
}

#[cfg(unix)]
#[test]
fn bin_live_serve_search_only_tcp_and_uds_handles_sigterm_cleanly() {
    let dir = temp_dir_with_spaces("btindexer live ");
    let data_dir = dir.path().join("data");

    // Pick a free ephemeral TCP port for api.listen_addr.
    let probe = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let tcp_addr = probe.local_addr().expect("local addr");
    drop(probe);

    // Keep UDS path safely under Linux 107B sun_path limit (temp_dir + .bti.xxxxxxxx <= 107B).
    let uds_dir = tempfile::Builder::new()
        .prefix("bti_")
        .tempdir_in("/tmp")
        .expect("short /tmp dir");
    let uds_path = uds_dir.path().join("s.sock");
    assert!(uds_path.as_os_str().len() <= 90);

    let cfg_path = write_config(
        dir.path(),
        &data_dir,
        Some(tcp_addr),
        Some(&uds_path),
        false,
    );
    let live_store = populate_store(&cfg_path);
    drop(live_store);

    let child = btindexer_cmd()
        .args([
            "--config",
            cfg_path.to_str().expect("utf8 cfg"),
            "serve",
            "--search-only",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn serve --search-only");
    let mut child_guard = ChildGuard::new(child);

    // Poll /healthz over TCP until server is ready.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(resp) = send_http_request_tcp(
            tcp_addr,
            "GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        ) && resp.starts_with("HTTP/1.1 200 OK")
            && resp.contains(r#"{"status":"ok"}"#)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for btindexer serve --search-only /healthz"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    // Query /v1/search over TCP.
    let search_resp = send_http_request_tcp(
        tcp_addr,
        "GET /v1/search?q=ubuntu%20NOT%20beta HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .expect("TCP /v1/search");
    assert!(search_resp.starts_with("HTTP/1.1 200 OK"));
    assert!(search_resp.contains("Ubuntu 24.04 LTS"));
    assert!(!search_resp.contains("Ubuntu 24.10 beta"));

    // Query /healthz and /v1/stats over UDS against v2 store.
    let health_body = uds_get_body(&uds_path, "/healthz", "HTTP/1.1 200 OK");
    assert!(health_body.contains(r#"{"status":"ok"}"#));

    let stats_body = uds_get_body(&uds_path, "/v1/stats", "HTTP/1.1 200 OK");
    let stats_json: serde_json::Value = serde_json::from_str(&stats_body).expect("UDS stats json");
    assert_eq!(stats_json["mode"], "search_only");
    assert_eq!(stats_json["store"]["torrent_count"], 2);
    assert_eq!(stats_json["store"]["max_id"], 2);
    assert_eq!(stats_json["store"]["derived_locked"], false);

    // Query /metrics over UDS and verify Prometheus exposition format, headers, and search-only omission.
    assert_uds_search_only_metrics(&uds_path);

    // Query /v1/torrents/{v1}, /v1/torrents/{v2}, and missing hash over UDS.
    let v1_body = uds_get_body(
        &uds_path,
        &format!("/v1/torrents/{}", sample_v1()),
        "HTTP/1.1 200 OK",
    );
    let v1_json: serde_json::Value = serde_json::from_str(&v1_body).expect("v1 lookup json");
    assert_eq!(v1_json["name"], "Ubuntu 24.04 LTS");
    assert_eq!(v1_json["stats"]["discovery_peers"], 12);
    assert_eq!(v1_json["files"].as_array().expect("files").len(), 2);

    let v2_body = uds_get_body(
        &uds_path,
        &format!("/v1/torrents/{}", sample_v2()),
        "HTTP/1.1 200 OK",
    );
    let v2_json: serde_json::Value = serde_json::from_str(&v2_body).expect("v2 lookup json");
    assert_eq!(v2_json["name"], "Ubuntu 24.10 beta");
    assert_eq!(v2_json["stats"]["discovery_peers"], 3);

    let missing_body = uds_get_body(
        &uds_path,
        &format!("/v1/torrents/{}", missing_v1()),
        "HTTP/1.1 404 Not Found",
    );
    assert!(missing_body.contains("not_found"));

    // Send real SIGTERM without unsafe code.
    let pid_str = child_guard.id().to_string();
    let kill_status = Command::new("kill")
        .args(["-TERM", &pid_str])
        .status()
        .expect("send SIGTERM");
    assert!(kill_status.success());

    let exit_status = child_guard.wait_status();
    assert_eq!(exit_status.code(), Some(0));
    assert!(
        !uds_path.exists(),
        "UDS socket must be unlinked after SIGTERM shutdown"
    );
}

#[test]
fn bin_serve_search_only_aborts_fast_when_locked_or_derived_missing() {
    let dir = temp_dir_with_spaces("btindexer search-only lock ");
    let data_dir = dir.path().join("data");
    let cfg_path = write_config(
        dir.path(),
        &data_dir,
        Some("127.0.0.1:0".parse().unwrap()),
        None,
        false,
    );
    let cfg_str = cfg_path.to_str().expect("utf8 cfg");

    // 1. Live store holds <derived_dir>.lock -> serve --search-only aborts fast with exit 1.
    let live_store = populate_store(&cfg_path);
    let locked_out = btindexer_cmd()
        .args(["--config", cfg_str, "serve", "--search-only"])
        .output()
        .expect("run locked serve --search-only");
    assert_eq!(locked_out.status.code(), Some(1));
    let locked_stderr = String::from_utf8_lossy(&locked_out.stderr);
    assert!(
        locked_stderr.contains("store lock"),
        "expected lock message on stderr, got:\n{locked_stderr}"
    );
    drop(live_store);

    // 2. Missing derived/ -> serve --search-only aborts fast with exit 1.
    let outcome = bt_config::load_from_file(&cfg_path).expect("load cfg");
    fs::remove_dir_all(&outcome.config.storage.derived_dir).expect("remove derived dir");
    let missing_derived_out = btindexer_cmd()
        .args(["--config", cfg_str, "serve", "--search-only"])
        .output()
        .expect("run missing-derived serve --search-only");
    assert_eq!(missing_derived_out.status.code(), Some(1));
    let missing_stderr = String::from_utf8_lossy(&missing_derived_out.stderr);
    assert!(
        missing_stderr.contains("rebuild-derived"),
        "expected rebuild-derived hint on stderr, got:\n{missing_stderr}"
    );
}

#[cfg(unix)]
fn wait_for_uds_healthz(uds_path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(resp) = send_http_request_uds(
            uds_path,
            "GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        ) && resp.starts_with("HTTP/1.1 200 OK")
            && resp.contains(r#"{"status":"ok"}"#)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for UDS /healthz at {}",
            uds_path.display()
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[cfg(unix)]
#[test]
fn bin_online_uds_search_stats_lookup_socket_override_and_zero_flag_discovery() {
    let dir = temp_dir_with_spaces("btindexer online uds ");
    let data_dir = dir.path().join("data");
    let uds_dir = tempfile::Builder::new()
        .prefix("bti_on_")
        .tempdir_in("/tmp")
        .expect("short /tmp dir");
    let uds_path = uds_dir.path().join("api.sock");

    let xdg_root = dir.path().join("xdg");
    let xdg_app_dir = xdg_root.join("btindexer");
    fs::create_dir_all(&xdg_app_dir).expect("mkdir xdg");
    let cfg_path = xdg_app_dir.join("btindexer.textproto");
    fs::write(
        &cfg_path,
        format!(
            "storage {{\n  data_dir: \"{}\"\n}}\napi {{\n  listen_unix: \"{}\"\n}}\n",
            data_dir.display(),
            uds_path.display()
        ),
    )
    .expect("write xdg cfg");
    let live = populate_store(&cfg_path);
    drop(live);

    let child = btindexer_cmd()
        .args([
            "--config",
            cfg_path.to_str().expect("utf8 cfg"),
            "serve",
            "--search-only",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn serve");
    let mut child_guard = ChildGuard::new(child);
    wait_for_uds_healthz(&uds_path);

    let cfg_str = cfg_path.to_str().expect("utf8");
    let v1_str = sample_v1().to_string();
    let v2_str = sample_v2().to_string();

    // 1. Default online mode with `--config`: search, stats, lookup (v1, v2, missing).
    let hit = run_btindexer_json(&[
        "--config",
        cfg_str,
        "search",
        "ubuntu NOT beta",
        "--include-files",
        "--format",
        "ndjson",
    ]);
    assert_eq!(hit["name"], "Ubuntu 24.04 LTS");
    assert_eq!(hit["files"].as_array().expect("files").len(), 2);

    let stats_json = run_btindexer_json(&["--config", cfg_str, "stats", "--format", "json"]);
    assert_eq!(stats_json["store"]["torrent_count"], 2);

    let v2_json = run_btindexer_json(&["--config", cfg_str, "lookup", &v2_str, "--format", "json"]);
    assert_eq!(v2_json["name"], "Ubuntu 24.10 beta");

    let lookup_missing = btindexer_cmd()
        .args(["--config", cfg_str, "lookup", &missing_v1().to_string()])
        .output()
        .expect("online lookup missing");
    assert_eq!(lookup_missing.status.code(), Some(1));

    // 2. Zero-flag discovery via XDG_CONFIG_HOME (no --config, no --socket, no --offline).
    let zero_flag_lookup = btindexer_cmd()
        .env("XDG_CONFIG_HOME", &xdg_root)
        .args(["lookup", &v1_str, "--format", "json"])
        .output()
        .expect("zero-flag lookup");
    assert_eq!(zero_flag_lookup.status.code(), Some(0));
    let v1_json: serde_json::Value =
        serde_json::from_slice(&zero_flag_lookup.stdout).expect("zero-flag v1");
    assert_eq!(v1_json["name"], "Ubuntu 24.04 LTS");

    // 3. Explicit `--socket <PATH>` override with disabled-API config.
    let disabled_cfg = write_config(dir.path(), &data_dir, None, None, true);
    let override_json = run_btindexer_json(&[
        "--config",
        disabled_cfg.to_str().expect("utf8"),
        "stats",
        "--socket",
        uds_path.to_str().expect("utf8"),
        "--format",
        "json",
    ]);
    assert_eq!(override_json["store"]["torrent_count"], 2);

    let pid_str = child_guard.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid_str])
            .status()
            .expect("kill")
            .success()
    );
    assert_eq!(child_guard.wait_status().code(), Some(0));
}

#[cfg(unix)]
#[test]
fn bin_online_uds_xdg_runtime_dir_fallback_and_fail_fast_errors() {
    let dir = temp_dir_with_spaces("btindexer xdg runtime ");
    let data_dir = dir.path().join("data");
    let runtime_dir = tempfile::Builder::new()
        .prefix("bti_rt_")
        .tempdir_in("/tmp")
        .expect("short /tmp dir");
    let sock_path = runtime_dir.path().join("btindexer").join("api.sock");
    let cfg_path = write_config(dir.path(), &data_dir, None, Some(&sock_path), false);
    let live = populate_store(&cfg_path);
    drop(live);

    let child = btindexer_cmd()
        .args([
            "--config",
            cfg_path.to_str().expect("utf8"),
            "serve",
            "--search-only",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn serve");
    let mut child_guard = ChildGuard::new(child);
    wait_for_uds_healthz(&sock_path);

    // 1. XDG_RUNTIME_DIR fallback when config has no UDS listener.
    let disabled_dir = dir.path().join("disabled_cfg");
    fs::create_dir_all(&disabled_dir).expect("mkdir disabled_cfg");
    let disabled_cfg = write_config(&disabled_dir, &data_dir, None, None, true);
    let xdg_rt_out = btindexer_cmd()
        .env("XDG_RUNTIME_DIR", runtime_dir.path())
        .args([
            "--config",
            disabled_cfg.to_str().expect("utf8"),
            "stats",
            "--format",
            "json",
        ])
        .output()
        .expect("stats via XDG_RUNTIME_DIR");
    assert_eq!(xdg_rt_out.status.code(), Some(0));
    let stats_json: serde_json::Value =
        serde_json::from_slice(&xdg_rt_out.stdout).expect("stats json");
    assert_eq!(stats_json["store"]["torrent_count"], 2);

    // Stop server so UDS becomes unreachable.
    let pid_str = child_guard.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid_str])
            .status()
            .expect("kill")
            .success()
    );
    assert_eq!(child_guard.wait_status().code(), Some(0));

    // 2. Unreachable UDS fails fast (exit 1) with no silent disk fallback and actionable hints.
    let unreachable = btindexer_cmd()
        .args(["--config", cfg_path.to_str().expect("utf8"), "stats"])
        .output()
        .expect("unreachable UDS stats");
    assert_eq!(unreachable.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&unreachable.stderr);
    assert!(stderr.contains("--socket"), "got:\n{stderr}");
    assert!(stderr.contains("--offline"), "got:\n{stderr}");

    // 3. Contradictory `--offline --socket`, empty `--socket ""`, and online invalid query/hash -> exit 2.
    let conflict = btindexer_cmd()
        .args(["stats", "--offline", "--socket", "/tmp/a.sock"])
        .output()
        .expect("offline + socket");
    assert_eq!(conflict.status.code(), Some(2));

    let empty_socket = btindexer_cmd()
        .args(["stats", "--socket", ""])
        .output()
        .expect("empty socket");
    assert_eq!(empty_socket.status.code(), Some(2));

    let bad_query = btindexer_cmd()
        .args(["search", "\"unclosed"])
        .output()
        .expect("online bad query");
    assert_eq!(bad_query.status.code(), Some(2));

    let bad_hash = btindexer_cmd()
        .args(["lookup", "not_hex"])
        .output()
        .expect("online bad hash");
    assert_eq!(bad_hash.status.code(), Some(2));
}

#[test]
fn bin_search_help_renders_query_syntax_cheat_sheet() {
    let output = btindexer_cmd()
        .args(["search", "--help"])
        .output()
        .expect("run search --help");
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(output.stderr, [] as [u8; 0]);

    let stdout = String::from_utf8(output.stdout).expect("utf8 help stdout");
    for expected in [
        "Usage: btindexer search",
        "Query syntax:",
        "Case-insensitive literal substring match",
        "stored file paths",
        "implicit AND",
        "(...) > NOT > AND / space > OR",
        "Lowercase and, or, not",
        "Must start after start/whitespace/( and end before",
        "end/whitespace/).",
        r#"\" and \\"#,
        "ASCII control chars are rejected (except whitespace outside",
        "4 KiB",
        "depth: 32",
        "terms: 64",
        "Examples:",
        "btindexer search 'ubuntu 24.04 NOT beta'",
        r#"btindexer search '"Ubuntu 24.04" (iso OR sha256sums)'"#,
        r#"btindexer search 'dungeons and dragons NOT "a \"sample\""' --limit 20"#,
    ] {
        assert!(
            stdout.contains(expected),
            "missing {expected:?} in search --help output:\n{stdout}"
        );
    }
}

fn extract_fenced_blocks<'a>(markdown: &'a str, lang: &str) -> Vec<&'a str> {
    let mut blocks = Vec::new();
    let mut active_start: Option<usize> = None;
    let mut offset = 0usize;

    for line in markdown.split_inclusive('\n') {
        let trimmed = line.trim();
        if let Some(start) = active_start {
            if trimmed == "```" {
                let end = offset;
                blocks.push(&markdown[start..end]);
                active_start = None;
            }
        } else if let Some(rest) = trimmed.strip_prefix("```")
            && rest.trim() == lang
        {
            active_start = Some(offset + line.len());
        }
        offset += line.len();
    }
    assert!(
        active_start.is_none(),
        "unclosed ```{lang} fenced block in markdown"
    );
    blocks
}

fn extract_markdown_link_targets(markdown: &str) -> Vec<String> {
    let mut targets = Vec::new();
    let mut in_fence = false;

    for raw_line in markdown.lines() {
        let trimmed = raw_line.trim_start();
        if trimmed.starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence {
            continue;
        }

        let bytes = raw_line.as_bytes();
        let mut i = 0usize;
        let mut in_inline_code = false;
        while i < bytes.len() {
            if bytes[i] == b'`' {
                in_inline_code = !in_inline_code;
                i += 1;
                continue;
            }
            if in_inline_code {
                i += 1;
                continue;
            }
            if bytes[i] == b']' && i + 1 < bytes.len() && bytes[i + 1] == b'(' {
                // Scan backward to confirm a matching '[' on this line (not preceded by '!').
                let before = &raw_line[..i];
                if let Some(open_bracket) = before.rfind('[')
                    && !before[open_bracket + 1..].contains(']')
                    && let Some(close_paren_rel) = raw_line[i + 2..].find(')')
                {
                    let target = raw_line[i + 2..i + 2 + close_paren_rel].trim();
                    targets.push(target.to_owned());
                    i = i + 2 + close_paren_rel + 1;
                    continue;
                }
            }
            i += 1;
        }
    }

    targets
}

fn workspace_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("workspace root")
}

fn read_utf8_bom_free_lf(abs: &Path, label: &str) -> String {
    let content =
        fs::read_to_string(abs).unwrap_or_else(|e| panic!("failed to read {}: {e}", abs.display()));
    assert!(
        !content.starts_with('\u{FEFF}'),
        "{label} must not contain a UTF-8 BOM"
    );
    assert!(
        !content.contains('\r'),
        "{label} must use LF line endings (found CR)"
    );
    content
}

#[test]
fn static_docs_are_bom_free_lf_valid_textproto_and_resolved_links() {
    let root = workspace_root();

    let doc_rel_paths = [
        "README.md",
        "docs/search.md",
        "docs/configuration.md",
        "docs/api-and-cli.md",
        "docs/operations.md",
    ];

    for rel in doc_rel_paths {
        let abs = root.join(rel);
        let content = read_utf8_bom_free_lf(&abs, rel);

        let parent_dir = abs.parent().expect("doc parent dir");
        let links = extract_markdown_link_targets(&content);
        assert!(!links.is_empty(), "{rel} should contain markdown links");

        for target in links {
            if target.starts_with("http://")
                || target.starts_with("https://")
                || target.starts_with("mailto:")
                || target.starts_with('#')
            {
                continue;
            }
            let path_part = target
                .split(['#', '?'])
                .next()
                .expect("split returns first element");
            assert!(
                !path_part.is_empty(),
                "empty local link target {target:?} in {rel}"
            );
            let resolved = parent_dir.join(path_part);
            assert!(
                resolved.exists(),
                "broken relative link {target:?} in {rel} (resolved to {})",
                resolved.display()
            );
        }
    }

    let config_doc =
        read_utf8_bom_free_lf(&root.join("docs/configuration.md"), "docs/configuration.md");
    let textproto_blocks = extract_fenced_blocks(&config_doc, "textproto");
    assert!(
        !textproto_blocks.is_empty(),
        "docs/configuration.md must contain at least one ```textproto block"
    );
    for (idx, block) in textproto_blocks.iter().enumerate() {
        bt_config::load_from_str(block).unwrap_or_else(|e| {
            panic!("docs/configuration.md ```textproto block #{idx} failed to parse: {e}\n{block}")
        });
    }
}

#[test]
fn static_containerfile_and_containerignore_are_valid() {
    let root = workspace_root();

    let containerfile = read_utf8_bom_free_lf(&root.join("Containerfile"), "Containerfile");
    assert!(
        !containerfile.contains("# syntax="),
        "Containerfile must not reference external BuildKit syntax frontends"
    );
    for required in [
        "AS builder",
        "AS runtime-base",
        "AS host-runtime",
        "AS runtime",
        "STOPSIGNAL SIGTERM",
        "USER btindexer:btindexer",
        "ARG HOST_BIN=target/release/btindexer",
        "ENTRYPOINT [\"/usr/local/bin/btindexer\"]",
    ] {
        assert!(
            containerfile.contains(required),
            "Containerfile missing required directive: {required}"
        );
    }

    let containerignore = read_utf8_bom_free_lf(&root.join(".containerignore"), ".containerignore");
    let lines: Vec<&str> = containerignore.lines().collect();
    for expected_line in [
        "data/",
        "target/*",
        "!target/release",
        "target/release/*",
        "!target/release/btindexer",
        "**/mutants.out*/",
        "**/rustc-ice-*.txt",
        "**/*.db",
        "**/*.db-wal",
        "**/*.db-shm",
        "**/*.sock",
        "**/dht_nodes.pb",
    ] {
        assert!(
            lines.contains(&expected_line),
            ".containerignore missing exact rule line: {expected_line}"
        );
    }
}

fn validate_btindexer_container(root: &Path) {
    let container_unit = read_utf8_bom_free_lf(
        &root.join("deploy/btindexer.container"),
        "deploy/btindexer.container",
    );
    let unit_lines: Vec<&str> = container_unit.lines().collect();
    for required_line in [
        "Network=host",
        "UserNS=keep-id:uid=10001,gid=10001",
        "ReadOnly=true",
        "NoNewPrivileges=true",
        "DropCapability=all",
        "StopSignal=SIGTERM",
        "StopTimeout=30",
        "TimeoutStopSec=45",
        "HealthInterval=7m",
        "Volume=%h/.local/state/btindexer:/var/lib/btindexer:z",
        "Volume=%h/.config/btindexer:/etc/btindexer:ro,z",
        "Volume=%t/btindexer:/run/btindexer:z",
    ] {
        assert!(
            unit_lines.contains(&required_line),
            "deploy/btindexer.container missing exact line: {required_line}"
        );
    }

    for line in &unit_lines {
        let trimmed = line.trim_start();
        if trimmed.starts_with('#') {
            continue;
        }
        for shared_path in [
            "%h/.local/state/btindexer",
            "%h/.config/btindexer",
            "%t/btindexer",
        ] {
            if trimmed.starts_with("Volume=") && trimmed.contains(shared_path) {
                assert!(
                    !trimmed.contains(":Z"),
                    "shared path {shared_path} must use :z, not :Z, in: {trimmed}"
                );
            }
        }
    }
}

fn validate_vm_image_version(unit_lines: &[&str]) {
    let image_line = unit_lines
        .iter()
        .copied()
        .find(|l| l.starts_with("Image="))
        .expect("deploy/btindexer-vm.container missing Image= line");
    assert_eq!(
        image_line,
        "Image=docker.io/victoriametrics/victoria-metrics:v1.158.0"
    );

    let tag = image_line
        .rsplit_once(':')
        .map(|(_, t)| t)
        .expect("Image= must carry an explicit semver tag");
    assert_ne!(tag, "latest", "Image tag must not be :latest");
    let semver_raw = tag
        .strip_prefix('v')
        .unwrap_or_else(|| panic!("Image tag must start with 'v': {tag}"));
    let mut parts = semver_raw.split('.');
    let major: u64 = parts
        .next()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("invalid major version in tag {tag}"));
    let minor: u64 = parts
        .next()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("invalid minor version in tag {tag}"));
    let patch: u64 = parts
        .next()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("invalid patch version in tag {tag}"));
    assert!(
        parts.next().is_none(),
        "unexpected extra tag segments: {tag}"
    );
    let _ = patch;
    assert!(
        (major, minor) >= (1, 148),
        "VictoriaMetrics tag {tag} must be >= v1.148.0 for __unix_socket__ support"
    );
}

fn validate_btindexer_vm_container(root: &Path) {
    let vm_unit = read_utf8_bom_free_lf(
        &root.join("deploy/btindexer-vm.container"),
        "deploy/btindexer-vm.container",
    );
    let vm_lines: Vec<&str> = vm_unit.lines().collect();

    validate_vm_image_version(&vm_lines);

    for required_line in [
        "ContainerName=btindexer-vm",
        "PublishPort=127.0.0.1:38428:8428",
        "UserNS=keep-id:uid=10001,gid=10001",
        "User=10001",
        "Group=10001",
        "ReadOnly=true",
        "NoNewPrivileges=true",
        "DropCapability=all",
        "StopSignal=SIGTERM",
        "StopTimeout=30",
        "TimeoutStopSec=45",
        "Volume=%h/.local/state/btindexer/metrics:/victoria-metrics-data:z",
        "Volume=%h/.config/btindexer:/etc/btindexer:ro,z",
        "Volume=%t/btindexer:/run/btindexer:z",
        "ExecStartPre=/usr/bin/mkdir -p %h/.local/state/btindexer/metrics %h/.config/btindexer %t/btindexer",
    ] {
        assert!(
            vm_lines.contains(&required_line),
            "deploy/btindexer-vm.container missing exact line: {required_line}"
        );
    }

    let active_lines: Vec<&str> = vm_lines
        .iter()
        .copied()
        .map(str::trim_start)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .collect();

    assert!(
        !active_lines.contains(&"Network=host"),
        "deploy/btindexer-vm.container must not set Network=host"
    );

    let publish_ports: Vec<&&str> = active_lines
        .iter()
        .filter(|l| l.starts_with("PublishPort="))
        .collect();
    assert!(!publish_ports.is_empty(), "PublishPort= must be present");
    for port_line in publish_ports {
        assert!(
            port_line.starts_with("PublishPort=127.0.0.1:")
                || port_line.starts_with("PublishPort=[::1]:"),
            "every PublishPort= must bind strictly to loopback, found: {port_line}"
        );
    }

    assert!(
        !active_lines
            .iter()
            .any(|l| l.starts_with("Volume=") && l.contains(":Z")),
        "deploy/btindexer-vm.container must not use :Z mounts"
    );

    let exec_line = active_lines
        .iter()
        .copied()
        .find(|l| l.starts_with("Exec="))
        .expect("deploy/btindexer-vm.container missing Exec= line");
    for flag in [
        "-storageDataPath=/victoria-metrics-data",
        "-promscrape.config=/etc/btindexer/vm-scrape.yml",
        "-retentionPeriod=90d",
        "-httpListenAddr=:8428",
        "-memory.allowedBytes=256MB",
    ] {
        assert!(
            exec_line.contains(flag),
            "deploy/btindexer-vm.container Exec= missing flag {flag}: {exec_line}"
        );
    }

    let stop_timeout: u64 = active_lines
        .iter()
        .find_map(|l| l.strip_prefix("StopTimeout="))
        .and_then(|v| v.parse().ok())
        .expect("valid StopTimeout");
    let timeout_stop_sec: u64 = active_lines
        .iter()
        .find_map(|l| l.strip_prefix("TimeoutStopSec="))
        .and_then(|v| v.parse().ok())
        .expect("valid TimeoutStopSec");
    assert!(
        stop_timeout < timeout_stop_sec,
        "StopTimeout ({stop_timeout}) must be strictly less than TimeoutStopSec ({timeout_stop_sec})"
    );
}

fn validate_vm_scrape_yml(root: &Path) {
    let scrape_yml =
        read_utf8_bom_free_lf(&root.join("deploy/vm-scrape.yml"), "deploy/vm-scrape.yml");
    for required_fragment in [
        "scrape_interval: 30s",
        "scrape_timeout: 5s",
        "metrics_path: /metrics",
        "__unix_socket__: '/run/btindexer/api.sock'",
    ] {
        assert!(
            scrape_yml.contains(required_fragment),
            "deploy/vm-scrape.yml missing required fragment: {required_fragment}"
        );
    }
}

#[test]
fn static_deploy_quadlet_and_config_are_valid() {
    use bt_config::{ApiConfigResolved, ApiListeners, IpFamilies};

    let root = workspace_root();

    validate_btindexer_container(root);
    validate_btindexer_vm_container(root);
    validate_vm_scrape_yml(root);

    let starter_cfg = read_utf8_bom_free_lf(
        &root.join("deploy/btindexer.textproto"),
        "deploy/btindexer.textproto",
    );
    let outcome = bt_config::load_from_str(&starter_cfg)
        .expect("deploy/btindexer.textproto must parse and validate cleanly");
    assert_eq!(
        outcome.config.storage.data_dir,
        Path::new("/var/lib/btindexer")
    );
    assert_eq!(
        outcome.config.dht.ip_families,
        IpFamilies::DualStack {
            v4: bt_config::Ipv4DhtEndpoint::from_addr("0.0.0.0:33337".parse().unwrap()).unwrap(),
            v6: bt_config::Ipv6DhtEndpoint::from_addr("[::]:33337".parse().unwrap()).unwrap(),
        }
    );
    assert!(matches!(
        outcome.config.api,
        ApiConfigResolved::Enabled {
            listeners: ApiListeners::UnixOnly(ref unix),
            ..
        } if unix.path.as_str() == "/run/btindexer/api.sock" && unix.mode.get() == 0o600
    ));
}

fn parse_dumped_data_dir(output: std::process::Output) -> PathBuf {
    assert_eq!(
        output.status.code(),
        Some(0),
        "expected exit 0, stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
    bt_config::load_from_str(&stdout)
        .expect("dumped textproto parses")
        .config
        .storage
        .data_dir
}

#[test]
fn bin_config_dump_discovers_env_xdg_home_and_explicit_overrides() {
    let dir = temp_dir_with_spaces("btindexer bin discovery ");

    let explicit_data = dir.path().join("explicit data");
    let explicit_cfg = write_config(dir.path(), &explicit_data, None, None, true);

    let env_dir = dir.path().join("env cfg");
    fs::create_dir_all(&env_dir).expect("mkdir env");
    let env_data = dir.path().join("env data");
    let env_cfg = write_config(&env_dir, &env_data, None, None, true);

    let xdg_root = dir.path().join("xdg root");
    let xdg_app_dir = xdg_root.join("btindexer");
    fs::create_dir_all(&xdg_app_dir).expect("mkdir xdg");
    let xdg_data = dir.path().join("xdg data");
    fs::write(
        xdg_app_dir.join("btindexer.textproto"),
        format!("storage {{\n  data_dir: \"{}\"\n}}\n", xdg_data.display()),
    )
    .expect("write xdg cfg");

    let home_root = dir.path().join("home root");
    let home_app_dir = home_root.join(".config").join("btindexer");
    fs::create_dir_all(&home_app_dir).expect("mkdir home");
    let home_data = dir.path().join("home data");
    fs::write(
        home_app_dir.join("btindexer.textproto"),
        format!("storage {{\n  data_dir: \"{}\"\n}}\n", home_data.display()),
    )
    .expect("write home cfg");

    // 1. Explicit --config overrides BTINDEXER_CONFIG and XDG_CONFIG_HOME.
    let out = btindexer_cmd()
        .env("BTINDEXER_CONFIG", &env_cfg)
        .env("XDG_CONFIG_HOME", &xdg_root)
        .env("HOME", &home_root)
        .args([
            "--config",
            explicit_cfg.to_str().expect("utf8"),
            "config",
            "dump",
        ])
        .output()
        .expect("explicit override");
    assert_eq!(parse_dumped_data_dir(out), explicit_data);

    // 2. BTINDEXER_CONFIG valid -> loads env config.
    let out = btindexer_cmd()
        .env("BTINDEXER_CONFIG", &env_cfg)
        .env("XDG_CONFIG_HOME", &xdg_root)
        .env("HOME", &home_root)
        .args(["config", "dump"])
        .output()
        .expect("valid BTINDEXER_CONFIG");
    assert_eq!(parse_dumped_data_dir(out), env_data);

    // 3. XDG_CONFIG_HOME/btindexer/btindexer.textproto valid -> loads XDG config.
    let out = btindexer_cmd()
        .env("XDG_CONFIG_HOME", &xdg_root)
        .env("HOME", &home_root)
        .args(["config", "dump"])
        .output()
        .expect("valid XDG_CONFIG_HOME");
    assert_eq!(parse_dumped_data_dir(out), xdg_data);

    // 4. HOME/.config/btindexer/btindexer.textproto used when XDG_CONFIG_HOME is unset or relative.
    let out_unset = btindexer_cmd()
        .env("HOME", &home_root)
        .args(["config", "dump"])
        .output()
        .expect("HOME with unset XDG");
    assert_eq!(parse_dumped_data_dir(out_unset), home_data);

    let out_rel = btindexer_cmd()
        .env("XDG_CONFIG_HOME", "relative/xdg")
        .env("HOME", &home_root)
        .args(["config", "dump"])
        .output()
        .expect("HOME with relative XDG");
    assert_eq!(parse_dumped_data_dir(out_rel), home_data);
}

#[test]
fn bin_config_dump_fails_fast_on_missing_env_malformed_xdg_and_dangling_symlink() {
    let dir = temp_dir_with_spaces("btindexer bin cfg err ");

    let xdg_root = dir.path().join("valid xdg");
    let xdg_app_dir = xdg_root.join("btindexer");
    fs::create_dir_all(&xdg_app_dir).expect("mkdir xdg");
    fs::write(
        xdg_app_dir.join("btindexer.textproto"),
        format!(
            "storage {{\n  data_dir: \"{}\"\n}}\n",
            dir.path().join("data").display()
        ),
    )
    .expect("write valid xdg cfg");

    // 1. Missing BTINDEXER_CONFIG -> exit 2 (never falls back to XDG).
    let missing_env = btindexer_cmd()
        .env("BTINDEXER_CONFIG", dir.path().join("missing.textproto"))
        .env("XDG_CONFIG_HOME", &xdg_root)
        .args(["config", "dump"])
        .output()
        .expect("missing BTINDEXER_CONFIG");
    assert_eq!(missing_env.status.code(), Some(2));
    assert_eq!(missing_env.stdout, [] as [u8; 0]);

    // 2. Malformed XDG config -> exit 2 (fail-fast).
    let bad_xdg_root = dir.path().join("bad xdg");
    let bad_xdg_app_dir = bad_xdg_root.join("btindexer");
    fs::create_dir_all(&bad_xdg_app_dir).expect("mkdir bad xdg");
    fs::write(
        bad_xdg_app_dir.join("btindexer.textproto"),
        "unknown_field: 1\n",
    )
    .expect("write malformed xdg cfg");
    let bad_xdg_out = btindexer_cmd()
        .env("XDG_CONFIG_HOME", &bad_xdg_root)
        .args(["config", "dump"])
        .output()
        .expect("malformed XDG config");
    assert_eq!(bad_xdg_out.status.code(), Some(2));
    assert_eq!(bad_xdg_out.stdout, [] as [u8; 0]);

    // 3. Dangling symlink at XDG config path -> exit 2 (fail-fast).
    #[cfg(unix)]
    {
        let symlink_xdg_root = dir.path().join("symlink xdg");
        let symlink_xdg_app_dir = symlink_xdg_root.join("btindexer");
        fs::create_dir_all(&symlink_xdg_app_dir).expect("mkdir symlink xdg");
        std::os::unix::fs::symlink(
            dir.path().join("nonexistent_target.textproto"),
            symlink_xdg_app_dir.join("btindexer.textproto"),
        )
        .expect("create dangling symlink");

        let symlink_out = btindexer_cmd()
            .env("XDG_CONFIG_HOME", &symlink_xdg_root)
            .args(["config", "dump"])
            .output()
            .expect("dangling symlink XDG config");
        assert_eq!(symlink_out.status.code(), Some(2));
        assert_eq!(symlink_out.stdout, [] as [u8; 0]);
    }
}
