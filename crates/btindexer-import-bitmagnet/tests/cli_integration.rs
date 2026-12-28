#![forbid(unsafe_code)]

use std::fs;
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;

use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_btindexer-import-bitmagnet");

fn temp_dir_with_spaces(prefix: &str) -> TempDir {
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir()
        .expect("create tempdir with spaces")
}

fn write_config(dir: &Path, data_dir: &Path) -> std::path::PathBuf {
    let cfg_path = dir.join("importer config.textproto");
    let data_dir_str = data_dir.to_string_lossy();
    let text = format!("storage {{\n  data_dir: {data_dir_str:?}\n}}\n");
    fs::write(&cfg_path, text).expect("write config");
    cfg_path
}

fn isolated_bin_cmd() -> Command {
    let mut cmd = Command::new(BIN);
    cmd.env_remove("BTINDEXER_CONFIG")
        .env_remove("XDG_CONFIG_HOME")
        .env_remove("HOME");
    cmd
}

#[test]
fn bin_contradictory_flags_exit_2() {
    let cases: &[&[&str]] = &[
        &[
            "--resume-from-page",
            "10",
            "--resume-from-hash",
            "0123456789abcdef0123456789abcdef01234567",
        ],
        &["--strategy", "keyset", "--resume-from-page", "5"],
        &[
            "--strategy",
            "ctid",
            "--resume-from-hash",
            "0123456789abcdef0123456789abcdef01234567",
        ],
        &["--dsn", "postgres://localhost/bitmagnet", "--pg-host", "db"],
        &["--pg-port", "0"],
        &[
            "--dsn",
            "postgres://alice:secret_xyz@127.0.0.1:badport/bitmagnet",
        ],
        &["--strategy", "copy-partitioned", "--copy-buckets", "3"],
        &["--copy-buckets", "32"],
        &["--strategy", "copy-partitioned", "--resume-from-page", "1"],
        &["--defer-derived", "--dry-run"],
        &["--temp-dir", "/tmp"],
    ];

    for args in cases {
        let out = isolated_bin_cmd().args(*args).output().expect("run bin");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(
            out.status.code(),
            Some(2),
            "expected exit 2 for {args:?}, stderr: {stderr}"
        );
        assert!(
            !stderr.contains("secret_xyz"),
            "CLI stderr must never leak DSN secret: {stderr}"
        );
    }
}

#[test]
fn bin_invalid_and_missing_config_in_path_with_spaces_exit_2_without_creating_store() {
    let dir = temp_dir_with_spaces("btindexer import cfg spaces ");
    let data_dir = dir.path().join("store dir");
    fs::create_dir_all(&data_dir).expect("mkdir");

    let bad_cfg = dir.path().join("bad config.textproto");
    fs::write(&bad_cfg, "unknown_field: 123\n").expect("write bad config");

    let out_bad = isolated_bin_cmd()
        .arg("--config")
        .arg(&bad_cfg)
        .output()
        .expect("run bin");
    assert_eq!(out_bad.status.code(), Some(2));
    assert!(!data_dir.join("metadata.db").exists());
    assert!(!data_dir.join("derived").exists());

    let missing_cfg = dir.path().join("missing config.textproto");
    let out_missing = isolated_bin_cmd()
        .arg("--config")
        .arg(&missing_cfg)
        .output()
        .expect("run bin");
    assert_eq!(out_missing.status.code(), Some(2));
}

#[test]
fn bin_unreachable_postgres_exits_1_without_creating_store_files() {
    let dir = temp_dir_with_spaces("btindexer import pg fail ");
    let data_dir = dir.path().join("store data");
    fs::create_dir_all(&data_dir).expect("mkdir");
    let cfg_path = write_config(dir.path(), &data_dir);

    // Bind an ephemeral port and immediately drop it so connection refuses quickly.
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let out = isolated_bin_cmd()
        .arg("--config")
        .arg(&cfg_path)
        .args([
            "--pg-host",
            "127.0.0.1",
            "--pg-port",
            &port.to_string(),
            "--pg-ssl-mode",
            "disable",
        ])
        .output()
        .expect("run bin");

    assert_eq!(
        out.status.code(),
        Some(1),
        "expected exit 1 on unreachable PG, stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !data_dir.join("metadata.db").exists(),
        "metadata.db must not be created when PostgreSQL pre-check fails"
    );
    assert!(
        !data_dir.join("derived").exists(),
        "derived/ must not be created when PostgreSQL pre-check fails"
    );
    assert!(
        out.stdout.is_empty(),
        "stdout must remain empty on startup failure"
    );
}

#[test]
fn bin_help_and_version_exit_0() {
    let help = isolated_bin_cmd().arg("--help").output().expect("help");
    assert_eq!(help.status.code(), Some(0));
    let help_text = String::from_utf8_lossy(&help.stdout);
    assert!(help_text.contains("--strategy"));
    assert!(help_text.contains("--resume-from-page"));
    assert!(help_text.contains("--resume-from-hash"));
    assert!(help_text.contains("--copy-buckets"));
    assert!(help_text.contains("--temp-dir"));
    assert!(help_text.contains("--defer-derived"));
    assert!(help_text.contains("copy-partitioned"));
    assert!(help_text.contains("BTINDEXER_CONFIG"));

    let ver = isolated_bin_cmd()
        .arg("--version")
        .output()
        .expect("version");
    assert_eq!(ver.status.code(), Some(0));
}

#[cfg(unix)]
#[test]
fn bin_temp_dir_collision_exits_2_before_connecting_to_postgres() {
    use std::os::unix::fs::symlink;

    let dir = temp_dir_with_spaces("btindexer import tempdir fail ");
    let data_dir = dir.path().join("store data");
    let derived_dir = data_dir.join("derived");
    fs::create_dir_all(derived_dir.join("nested")).expect("mkdir derived");
    let cfg_path = write_config(dir.path(), &data_dir);

    let sym_to_derived = dir.path().join("link_to_derived");
    symlink(&derived_dir, &sym_to_derived).expect("symlink");

    // Bind and drop an ephemeral port so any accidental PG connect attempt would fail with exit 1!
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);
    let port_str = port.to_string();

    let bad_temp_dirs = [
        derived_dir.clone(),
        derived_dir.join("nested"),
        data_dir.join("metadata.db"),
        sym_to_derived,
    ];

    for bad_dir in &bad_temp_dirs {
        for mode_args in [
            vec!["--strategy", "copy-partitioned"],
            vec!["--defer-derived"],
        ] {
            let mut cmd = isolated_bin_cmd();
            cmd.arg("--config")
                .arg(&cfg_path)
                .args(&mode_args)
                .arg("--temp-dir")
                .arg(bad_dir)
                .args([
                    "--pg-host",
                    "127.0.0.1",
                    "--pg-port",
                    &port_str,
                    "--pg-ssl-mode",
                    "disable",
                ]);
            let out = cmd.output().expect("run bin");
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert_eq!(
                out.status.code(),
                Some(2),
                "expected exit 2 before PG connect for {bad_dir:?} with {mode_args:?}, stderr: {stderr}",
            );
            assert!(
                !data_dir.join("metadata.db").exists(),
                "metadata.db must not be created on --temp-dir validation failure"
            );
        }
    }
}

#[test]
fn bin_btindexer_config_env_discovery_and_cli_override() {
    let dir = temp_dir_with_spaces("btindexer import env cfg ");
    let data_dir = dir.path().join("store data");
    fs::create_dir_all(&data_dir).expect("mkdir");
    let valid_cfg = write_config(dir.path(), &data_dir);
    let bad_cfg = dir.path().join("bad env config.textproto");
    fs::write(&bad_cfg, "unknown_field: 123\n").expect("write bad cfg");

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port_str = listener
        .local_addr()
        .expect("local addr")
        .port()
        .to_string();
    drop(listener);

    // 1. Invalid BTINDEXER_CONFIG without --config exits 2 before connecting to PostgreSQL.
    let out_bad_env = isolated_bin_cmd()
        .env("BTINDEXER_CONFIG", &bad_cfg)
        .args([
            "--pg-host",
            "127.0.0.1",
            "--pg-port",
            &port_str,
            "--pg-ssl-mode",
            "disable",
        ])
        .output()
        .expect("run bin");
    assert_eq!(out_bad_env.status.code(), Some(2));
    assert!(!data_dir.join("metadata.db").exists());

    // 2. Missing/whitespace BTINDEXER_CONFIG without --config exits 2.
    let out_ws_env = isolated_bin_cmd()
        .env("BTINDEXER_CONFIG", "   ")
        .output()
        .expect("run bin");
    assert_eq!(out_ws_env.status.code(), Some(2));

    // 3. Explicit --config overrides invalid BTINDEXER_CONFIG and reaches PG connection (exit 1).
    let out_override = isolated_bin_cmd()
        .env("BTINDEXER_CONFIG", &bad_cfg)
        .arg("--config")
        .arg(&valid_cfg)
        .args([
            "--pg-host",
            "127.0.0.1",
            "--pg-port",
            &port_str,
            "--pg-ssl-mode",
            "disable",
        ])
        .output()
        .expect("run bin");
    assert_eq!(
        out_override.status.code(),
        Some(1),
        "expected exit 1 on PG connect after --config override, stderr: {}",
        String::from_utf8_lossy(&out_override.stderr)
    );
    assert!(!data_dir.join("metadata.db").exists());

    // 4. Valid BTINDEXER_CONFIG without --config loads cleanly and reaches PG connection (exit 1).
    let out_valid_env = isolated_bin_cmd()
        .env("BTINDEXER_CONFIG", &valid_cfg)
        .args([
            "--pg-host",
            "127.0.0.1",
            "--pg-port",
            &port_str,
            "--pg-ssl-mode",
            "disable",
        ])
        .output()
        .expect("run bin");
    assert_eq!(
        out_valid_env.status.code(),
        Some(1),
        "expected exit 1 on PG connect via BTINDEXER_CONFIG, stderr: {}",
        String::from_utf8_lossy(&out_valid_env.stderr)
    );
    assert!(!data_dir.join("metadata.db").exists());

    // 5. Invalid XDG_CONFIG_HOME config is discovered and fails fast with exit 2 when --config & BTINDEXER_CONFIG are unset.
    let xdg_root = dir.path().join("xdg");
    let xdg_cfg_dir = xdg_root.join("btindexer");
    fs::create_dir_all(&xdg_cfg_dir).expect("mkdir xdg");
    fs::write(
        xdg_cfg_dir.join("btindexer.textproto"),
        "unknown_field: 1\n",
    )
    .expect("write bad xdg cfg");
    let out_xdg = isolated_bin_cmd()
        .env("XDG_CONFIG_HOME", &xdg_root)
        .output()
        .expect("run bin");
    assert_eq!(out_xdg.status.code(), Some(2));
}
