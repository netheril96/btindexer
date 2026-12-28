#![forbid(unsafe_code)]
//! End-to-end Podman fake-public peer network integration test (`#[ignore]`) and offline
//! static container-bundle validator (runs on every `cargo test --workspace`).

use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use btindexer_e2e::client::{ServerMode, StatsDto, TorrentDto, UdsApiClient};
use btindexer_e2e::configs::{
    QbtConfigVariant, render_btindexer_textproto, render_qbittorrent_conf,
    render_transmission_settings_json,
};
use btindexer_e2e::error::E2eError;
use btindexer_e2e::fixtures::{self, FixtureSet, FixtureSpec, SeedPhase};
use btindexer_e2e::podman::{
    BTINDEXER_IMAGE_TAG, BTINDEXER_RUNTIME_BASE_TAG, BindMount, ContainerRunSpec, HostBinPaths,
    MountMode, PodmanCli, PodmanClusterGuard, create_short_run_tempdir, format_bind_mount,
    generate_run_id, host_bins_from_env, parse_ss_tuln, verify_ipv6_only_sockets,
    verify_utp_only_sockets, wait_for,
};
use btindexer_e2e::topology::{ClusterTopology, DEFAULT_DHT_PORT, PeerRole};
use tempfile::TempDir;

const POLL_INTERVAL: Duration = Duration::from_millis(250);

struct RunPaths {
    _tempdir: TempDir,
    fixtures: FixtureSet,
    btindexer_cfg_dir: PathBuf,
    btindexer_data_dir: PathBuf,
    btindexer_run_dir: PathBuf,
    host_uds_path: PathBuf,
    qbt_dual_cfg_dir: PathBuf,
    qbt_utp_cfg_dir: PathBuf,
    qbt_v6_cfg_dir: PathBuf,
    tx_cfg_dir: PathBuf,
}

struct ImageRefs {
    qbt_image: String,
    tx_image: String,
    btindexer_image: String,
    host_bins: Option<HostBinPaths>,
}

struct Timeouts {
    ready: Duration,
    crawl: Duration,
}

fn containers_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("containers")
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("workspace root")
        .to_path_buf()
}

fn read_timeouts() -> Timeouts {
    let env_secs = std::env::var("BTINDEXER_E2E_TIMEOUT_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok());
    let crawl_secs = env_secs.unwrap_or(90);
    let ready_secs = env_secs.map_or(30, |s| s.clamp(10, 60));
    Timeouts {
        ready: Duration::from_secs(ready_secs),
        crawl: Duration::from_secs(crawl_secs),
    }
}

fn prepare_run_paths(topo: &ClusterTopology) -> Result<RunPaths, E2eError> {
    let tempdir = create_short_run_tempdir()?;
    let root = tempdir.path();
    let fixtures = fixtures::generate_all(root)?;

    let btindexer_cfg_dir = root.join("bt-cfg");
    let btindexer_data_dir = root.join("bt-data");
    let btindexer_run_dir = root.join("run");
    fs::create_dir_all(&btindexer_cfg_dir)?;
    fs::create_dir_all(&btindexer_data_dir)?;
    fs::create_dir_all(&btindexer_run_dir)?;
    fs::write(
        btindexer_cfg_dir.join("btindexer.textproto"),
        render_btindexer_textproto(topo),
    )?;

    let qbt_dual_cfg_dir =
        write_qbt_config_dir(root, "qbt-dual-cfg", topo, QbtConfigVariant::Dual)?;
    let qbt_utp_cfg_dir =
        write_qbt_config_dir(root, "qbt-utp-cfg", topo, QbtConfigVariant::UtpOnly)?;
    let qbt_v6_cfg_dir = write_qbt_config_dir(root, "qbt-v6-cfg", topo, QbtConfigVariant::V6Only)?;

    let tx_cfg_dir = root.join("tx-cfg");
    fs::create_dir_all(&tx_cfg_dir)?;
    fs::write(
        tx_cfg_dir.join("settings.json"),
        render_transmission_settings_json(topo)?,
    )?;

    let host_uds_path = btindexer_run_dir.join("api.sock");
    Ok(RunPaths {
        _tempdir: tempdir,
        fixtures,
        btindexer_cfg_dir,
        btindexer_data_dir,
        btindexer_run_dir,
        host_uds_path,
        qbt_dual_cfg_dir,
        qbt_utp_cfg_dir,
        qbt_v6_cfg_dir,
        tx_cfg_dir,
    })
}

fn write_qbt_config_dir(
    root: &Path,
    dir_name: &str,
    topo: &ClusterTopology,
    variant: QbtConfigVariant,
) -> Result<PathBuf, E2eError> {
    let cfg_dir = root.join(dir_name);
    let inner = cfg_dir.join("qBittorrent/config");
    fs::create_dir_all(&inner)?;
    fs::write(
        inner.join("qBittorrent.conf"),
        render_qbittorrent_conf(topo, variant),
    )?;
    Ok(cfg_dir)
}

fn ensure_images(podman: &PodmanCli) -> Result<ImageRefs, E2eError> {
    let cdir = containers_dir();
    let ignorefile = cdir.join(".containerignore");
    let peers_cf = cdir.join("Containerfile.peers");
    let btindexer_cf = cdir.join("Containerfile.btindexer");
    let ws_root = workspace_root();

    let qbt_image = podman.ensure_peers_image("qbittorrent", &peers_cf, &ignorefile, &cdir)?;
    let tx_image = podman.ensure_peers_image("transmission", &peers_cf, &ignorefile, &cdir)?;

    let host_bins = host_bins_from_env()?;
    let btindexer_image = if let Some(ref bins) = host_bins {
        if !podman.image_exists(BTINDEXER_RUNTIME_BASE_TAG) {
            podman.build_image(
                BTINDEXER_RUNTIME_BASE_TAG,
                "runtime-base",
                &btindexer_cf,
                &ignorefile,
                &ws_root,
                &[],
            )?;
        }
        podman.smoke_check_host_bins(BTINDEXER_RUNTIME_BASE_TAG, bins)?;
        BTINDEXER_RUNTIME_BASE_TAG.to_owned()
    } else {
        let rust_image = std::env::var("BTINDEXER_E2E_RUST_IMAGE").ok();
        let build_args: Vec<(&str, &str)> = rust_image
            .as_deref()
            .map_or_else(Vec::new, |img| vec![("RUST_IMAGE", img)]);
        podman.build_image(
            BTINDEXER_IMAGE_TAG,
            "runtime",
            &btindexer_cf,
            &ignorefile,
            &ws_root,
            &build_args,
        )?;
        BTINDEXER_IMAGE_TAG.to_owned()
    };

    Ok(ImageRefs {
        qbt_image,
        tx_image,
        btindexer_image,
        host_bins,
    })
}

fn start_dht_router(
    guard: &mut PodmanClusterGuard,
    topo: &ClusterTopology,
    images: &ImageRefs,
) -> Result<(), E2eError> {
    let podman = guard.podman().clone();
    let run_id = guard.run_id().clone();
    let net_name = guard.network_name().to_owned();

    // Start dht-router with --seed for ALL 5 peer containers INCLUDING btindexer.
    let router_ep = topo.peer(PeerRole::DhtRouter);
    let mut router_cmd = vec![
        "--listen-v4".to_owned(),
        router_ep.dht_v4().to_string(),
        "--listen-v6".to_owned(),
        router_ep.dht_v6().to_string(),
    ];
    for role in [
        PeerRole::QbtDual,
        PeerRole::TransmissionV1,
        PeerRole::QbtUtp,
        PeerRole::Btindexer,
    ] {
        let peer = topo.peer(role);
        router_cmd.push("--seed".to_owned());
        router_cmd.push(peer.dht_v4().to_string());
        router_cmd.push("--seed".to_owned());
        router_cmd.push(peer.dht_v6().to_string());
    }
    router_cmd.push("--seed".to_owned());
    router_cmd.push(topo.peer(PeerRole::QbtV6).dht_v6().to_string());

    let mut router_mounts = Vec::new();
    if let Some(ref bins) = images.host_bins {
        router_mounts.push(BindMount {
            host_path: &bins.router,
            container_path: "/usr/local/bin/e2e-dht-router",
            mode: MountMode::SharedReadOnly,
        });
    }

    let router_name = podman.run_detached(
        &run_id,
        &net_name,
        topo,
        &ContainerRunSpec {
            role: PeerRole::DhtRouter,
            image: &images.btindexer_image,
            entrypoint: Some("/usr/local/bin/e2e-dht-router"),
            mounts: &router_mounts,
            command_args: &router_cmd,
        },
    )?;
    guard.register_container(router_name.clone());

    // Fail-closed isolation check before launching any BitTorrent peer.
    podman.verify_network_isolated(&router_name)
}

fn start_torrent_peers(
    guard: &mut PodmanClusterGuard,
    topo: &ClusterTopology,
    paths: &RunPaths,
    images: &ImageRefs,
) -> Result<(), E2eError> {
    let podman = guard.podman().clone();
    let run_id = guard.run_id().clone();
    let net_name = guard.network_name().to_owned();

    let qbt_cmd = vec![
        "--confirm-legal-notice".to_owned(),
        "--profile=/config".to_owned(),
    ];
    for (role, cfg_dir) in [
        (PeerRole::QbtDual, &paths.qbt_dual_cfg_dir),
        (PeerRole::QbtUtp, &paths.qbt_utp_cfg_dir),
        (PeerRole::QbtV6, &paths.qbt_v6_cfg_dir),
    ] {
        let mounts = [
            BindMount {
                host_path: paths.fixtures.payloads_dir(),
                container_path: "/payloads",
                mode: MountMode::SharedReadOnly,
            },
            BindMount {
                host_path: paths.fixtures.torrents_dir(),
                container_path: "/torrents",
                mode: MountMode::SharedReadOnly,
            },
            BindMount {
                host_path: cfg_dir,
                container_path: "/config",
                mode: MountMode::ExclusiveReadWrite,
            },
        ];
        let name = podman.run_detached(
            &run_id,
            &net_name,
            topo,
            &ContainerRunSpec {
                role,
                image: &images.qbt_image,
                entrypoint: None,
                mounts: &mounts,
                command_args: &qbt_cmd,
            },
        )?;
        guard.register_container(name);
    }

    let tx_cmd = vec![
        "--foreground".to_owned(),
        "--config-dir".to_owned(),
        "/config".to_owned(),
        "--no-portmap".to_owned(),
    ];
    let tx_mounts = [
        BindMount {
            host_path: paths.fixtures.payloads_dir(),
            container_path: "/payloads",
            mode: MountMode::SharedReadOnly,
        },
        BindMount {
            host_path: paths.fixtures.torrents_dir(),
            container_path: "/torrents",
            mode: MountMode::SharedReadOnly,
        },
        BindMount {
            host_path: &paths.tx_cfg_dir,
            container_path: "/config",
            mode: MountMode::ExclusiveReadWrite,
        },
    ];
    let tx_name = podman.run_detached(
        &run_id,
        &net_name,
        topo,
        &ContainerRunSpec {
            role: PeerRole::TransmissionV1,
            image: &images.tx_image,
            entrypoint: None,
            mounts: &tx_mounts,
            command_args: &tx_cmd,
        },
    )?;
    guard.register_container(tx_name);
    Ok(())
}

async fn wait_peers_ready_and_verify_sockets(
    podman: &PodmanCli,
    run_id: &btindexer_e2e::topology::RunId,
    timeouts: &Timeouts,
) -> Result<(), E2eError> {
    for role in [PeerRole::QbtDual, PeerRole::QbtUtp, PeerRole::QbtV6] {
        let cname = role.container_name(run_id);
        wait_for(
            &format!("{cname} WebUI"),
            timeouts.ready,
            POLL_INTERVAL,
            || async {
                match podman.exec(
                    &cname,
                    &["curl", "-fsS", "http://127.0.0.1:8080/api/v2/app/version"],
                ) {
                    Ok(out) if !out.trim().is_empty() => Ok(Some(())),
                    Ok(_) | Err(_) => Ok(None),
                }
            },
        )
        .await?;
    }

    let tx_name = PeerRole::TransmissionV1.container_name(run_id);
    wait_for(
        &format!("{tx_name} RPC"),
        timeouts.ready,
        POLL_INTERVAL,
        || async {
            match podman.exec(
                &tx_name,
                &["transmission-remote", "127.0.0.1:9091", "--session-info"],
            ) {
                Ok(_) => Ok(Some(())),
                Err(_) => Ok(None),
            }
        },
    )
    .await?;

    let qbt_utp_name = PeerRole::QbtUtp.container_name(run_id);
    let prefs_raw = podman.exec(
        &qbt_utp_name,
        &[
            "curl",
            "-fsS",
            "http://127.0.0.1:8080/api/v2/app/preferences",
        ],
    )?;
    let prefs: serde_json::Value = serde_json::from_str(&prefs_raw).map_err(|err| {
        E2eError::PeerMisconfigured(format!("invalid qbt-utp preferences JSON: {err}"))
    })?;
    if prefs["bittorrent_protocol"].as_u64() != Some(2) {
        return Err(E2eError::PeerMisconfigured(format!(
            "qbt-utp bittorrent_protocol expected 2 (uTP-only), got {}",
            prefs["bittorrent_protocol"]
        )));
    }
    let utp_ss = podman.exec(&qbt_utp_name, &["ss", "-tuln"])?;
    verify_utp_only_sockets(&parse_ss_tuln(&utp_ss)?, DEFAULT_DHT_PORT)?;

    let qbt_v6_name = PeerRole::QbtV6.container_name(run_id);
    let v6_ss = podman.exec(&qbt_v6_name, &["ss", "-tuln"])?;
    verify_ipv6_only_sockets(&parse_ss_tuln(&v6_ss)?, DEFAULT_DHT_PORT)?;

    Ok(())
}

fn add_torrent_to_qbt(
    podman: &PodmanCli,
    container: &str,
    spec: &FixtureSpec,
) -> Result<(), E2eError> {
    let torrent_arg = format!("torrents=@/torrents/{}.torrent", spec.slug);
    let _ = podman.exec(
        container,
        &[
            "curl",
            "-fsS",
            "-F",
            &torrent_arg,
            "-F",
            "savepath=/payloads",
            "-F",
            "autoTMM=false",
            "-F",
            "contentLayout=Original",
            "http://127.0.0.1:8080/api/v2/torrents/add",
        ],
    )?;
    Ok(())
}

async fn wait_qbt_seeding(
    podman: &PodmanCli,
    container: &str,
    expected_count: usize,
    timeout: Duration,
) -> Result<(), E2eError> {
    wait_for(
        &format!("{container} seeding {expected_count} torrent(s) + DHT"),
        timeout,
        POLL_INTERVAL,
        || async {
            let Ok(info_raw) = podman.exec(
                container,
                &["curl", "-fsS", "http://127.0.0.1:8080/api/v2/torrents/info"],
            ) else {
                return Ok(None);
            };
            let torrents: Vec<serde_json::Value> = match serde_json::from_str(&info_raw) {
                Ok(v) => v,
                Err(_) => return Ok(None),
            };
            if torrents.len() < expected_count {
                return Ok(None);
            }
            let all_seeding = torrents.iter().all(|t| {
                let complete = t["progress"]
                    .as_f64()
                    .is_some_and(|p| (p - 1.0).abs() < 1e-6);
                let state_ok = matches!(
                    t["state"].as_str(),
                    Some("uploading" | "stalledUP" | "forcedUP")
                );
                complete && state_ok
            });
            if !all_seeding {
                return Ok(None);
            }

            let Ok(xfer_raw) = podman.exec(
                container,
                &["curl", "-fsS", "http://127.0.0.1:8080/api/v2/transfer/info"],
            ) else {
                return Ok(None);
            };
            let xfer: serde_json::Value = match serde_json::from_str(&xfer_raw) {
                Ok(v) => v,
                Err(_) => return Ok(None),
            };
            if xfer["dht_nodes"].as_u64().unwrap_or(0) >= 1 {
                Ok(Some(()))
            } else {
                Ok(None)
            }
        },
    )
    .await
}

async fn seed_phase_a(
    podman: &PodmanCli,
    run_id: &btindexer_e2e::topology::RunId,
    fixtures: &FixtureSet,
    timeouts: &Timeouts,
) -> Result<(), E2eError> {
    for (role, expected_count) in [
        (PeerRole::QbtDual, 4_usize),
        (PeerRole::QbtUtp, 1_usize),
        (PeerRole::QbtV6, 1_usize),
    ] {
        let container = role.container_name(run_id);
        for spec in fixtures.for_seeder_and_phase(role, SeedPhase::PhaseA) {
            add_torrent_to_qbt(podman, &container, spec)?;
        }
        wait_qbt_seeding(podman, &container, expected_count, timeouts.ready).await?;
    }
    Ok(())
}

async fn start_btindexer_and_wait_bep42(
    guard: &mut PodmanClusterGuard,
    topo: &ClusterTopology,
    paths: &RunPaths,
    images: &ImageRefs,
    timeouts: &Timeouts,
) -> Result<(UdsApiClient, StatsDto), E2eError> {
    let podman = guard.podman().clone();
    let run_id = guard.run_id().clone();
    let net_name = guard.network_name().to_owned();

    let mut mounts = vec![
        BindMount {
            host_path: &paths.btindexer_cfg_dir,
            container_path: "/etc/btindexer",
            mode: MountMode::ExclusiveReadOnly,
        },
        BindMount {
            host_path: &paths.btindexer_data_dir,
            container_path: "/var/lib/btindexer",
            mode: MountMode::ExclusiveReadWrite,
        },
        BindMount {
            host_path: &paths.btindexer_run_dir,
            container_path: "/run/btindexer",
            mode: MountMode::ExclusiveReadWrite,
        },
    ];
    if let Some(ref bins) = images.host_bins {
        mounts.push(BindMount {
            host_path: &bins.btindexer,
            container_path: "/usr/local/bin/btindexer",
            mode: MountMode::SharedReadOnly,
        });
    }

    let cmd = vec![
        "serve".to_owned(),
        "--config".to_owned(),
        "/etc/btindexer/btindexer.textproto".to_owned(),
    ];
    let bt_name = podman.run_detached(
        &run_id,
        &net_name,
        topo,
        &ContainerRunSpec {
            role: PeerRole::Btindexer,
            image: &images.btindexer_image,
            entrypoint: None,
            mounts: &mounts,
            command_args: &cmd,
        },
    )?;
    guard.register_container(bt_name);

    let client = UdsApiClient::new(&paths.host_uds_path);
    wait_for(
        "btindexer /healthz",
        timeouts.ready,
        POLL_INTERVAL,
        || async {
            match client.healthz().await {
                Ok(h) if h.status == "ok" => Ok(Some(())),
                Ok(_) | Err(E2eError::Io(_)) => Ok(None),
                Err(err) => Err(err),
            }
        },
    )
    .await?;

    let mode = fs::metadata(&paths.host_uds_path)?.permissions().mode() & 0o777;
    assert_eq!(
        mode, 0o600,
        "api.sock permissions must be 0o600, got {mode:#o}"
    );

    let stats_rekeyed = wait_for(
        "BEP 42 dual-stack consensus (bep42_rekeys >= 2)",
        timeouts.crawl,
        POLL_INTERVAL,
        || async {
            let stats = client.stats().await?;
            if stats.dht.is_some_and(|d| d.bep42_rekeys >= 2) {
                Ok(Some(stats))
            } else {
                Ok(None)
            }
        },
    )
    .await?;

    // Wait for at least one dht-router 2s ping cycle post-rekey so dht-router stores
    // btindexer's new BEP 42 NodeId before Phase B announce_peer waves begin.
    let rx_at_rekey = stats_rekeyed.dht.map_or(0, |d| d.packets_received);
    let refreshed_stats = wait_for(
        "dht-router post-rekey NodeId refresh",
        timeouts.ready,
        POLL_INTERVAL,
        || async {
            let stats = client.stats().await?;
            if stats
                .dht
                .is_some_and(|d| d.packets_received >= rx_at_rekey + 4)
            {
                Ok(Some(stats))
            } else {
                Ok(None)
            }
        },
    )
    .await?;

    Ok((client, refreshed_stats))
}

async fn seed_phase_b_and_wait_convergence(
    podman: &PodmanCli,
    run_id: &btindexer_e2e::topology::RunId,
    fixtures: &FixtureSet,
    client: &UdsApiClient,
    timeouts: &Timeouts,
) -> Result<StatsDto, E2eError> {
    let tx_name = PeerRole::TransmissionV1.container_name(run_id);
    let delta = fixtures.by_slug("delta-transmission-v1");
    let tx_torrent_path = format!("/torrents/{}.torrent", delta.slug);
    let _ = podman.exec(
        &tx_name,
        &[
            "transmission-remote",
            "127.0.0.1:9091",
            "-a",
            &tx_torrent_path,
        ],
    )?;
    wait_for(
        "transmission-v1 seeding delta-transmission-v1",
        timeouts.ready,
        POLL_INTERVAL,
        || async {
            let Ok(list) = podman.exec(&tx_name, &["transmission-remote", "127.0.0.1:9091", "-l"])
            else {
                return Ok(None);
            };
            let seeding = list.lines().any(|line| {
                line.contains(&delta.name)
                    && line.contains("100%")
                    && (line.contains("Seeding") || line.contains("Idle"))
            });
            if seeding { Ok(Some(())) } else { Ok(None) }
        },
    )
    .await?;

    let qbt_dual_name = PeerRole::QbtDual.container_name(run_id);
    let golf = fixtures.by_slug("golf-qbt-phase-b");
    add_torrent_to_qbt(podman, &qbt_dual_name, golf)?;
    wait_qbt_seeding(podman, &qbt_dual_name, 5, timeouts.ready).await?;

    wait_for(
        "btindexer full crawl + search_index convergence (>=7 torrents, tcp+utp, passive announce, lag_rows == 0)",
        timeouts.crawl,
        POLL_INTERVAL,
        || async {
            let stats = client.stats().await?;
            let converged = stats.mode == ServerMode::Daemon
                && stats.store.torrent_count >= 7
                && stats.search_index.is_some_and(|si| {
                    si.lag_rows == 0
                        && si.last_indexed_id >= stats.store.max_id
                        && si.docs >= stats.store.torrent_count
                })
                && stats
                    .dht
                    .is_some_and(|d| d.bep42_rekeys >= 2 && d.passive_announces_emitted >= 1)
                && stats
                    .metainfo
                    .is_some_and(|m| m.tcp_success >= 1 && m.utp_success >= 1);
            if converged { Ok(Some(stats)) } else { Ok(None) }
        },
    )
    .await
}

async fn verify_api_lookups(fixtures: &FixtureSet, client: &UdsApiClient) -> Result<(), E2eError> {
    // 1. alpha-v1-multi: BEP 47 padding stripped, top-50 cap, Unicode filename preserved.
    let alpha = fixtures.by_slug("alpha-v1-multi");
    let alpha_dto = client
        .lookup_torrent(&alpha.info_hash.v1().unwrap().to_string())
        .await?
        .expect("alpha-v1-multi must be indexed");
    assert_eq!(alpha_dto.total_size, alpha.total_size);
    assert_eq!(alpha_dto.file_count, 55);
    assert!(alpha_dto.files_truncated);
    let alpha_files = alpha_dto.files.expect("alpha files");
    assert_eq!(alpha_files.len(), 50);
    assert!(
        alpha_files
            .iter()
            .any(|f| f.path == "文档/测试-alpha.txt" && f.size == 8_192)
    );
    assert!(alpha_files.iter().all(|f| !f.path.contains(".pad")));

    // 2. bravo-v2-only: BEP 52 v2-only.
    let bravo = fixtures.by_slug("bravo-v2-only");
    let bravo_v2_hex = bravo.info_hash.v2().unwrap().to_string();
    let bravo_dto = client
        .lookup_torrent(&bravo_v2_hex)
        .await?
        .expect("bravo-v2-only must be indexed");
    assert!(bravo_dto.v1_hash.is_none());
    assert_eq!(bravo_dto.v2_hash.as_deref(), Some(bravo_v2_hex.as_str()));
    assert!(
        bravo_dto
            .magnet
            .contains(&format!("xt=urn:btmh:1220{bravo_v2_hex}"))
    );

    // 3. charlie-hybrid: single merged row accessible by both v1 and v2 hashes.
    let charlie = fixtures.by_slug("charlie-hybrid");
    let charlie_v1 = charlie.info_hash.v1().unwrap().to_string();
    let charlie_v2 = charlie.info_hash.v2().unwrap().to_string();
    let charlie_by_v1 = client
        .lookup_torrent(&charlie_v1)
        .await?
        .expect("charlie by v1");
    let charlie_by_v2 = client
        .lookup_torrent(&charlie_v2)
        .await?
        .expect("charlie by v2");
    assert_eq!(charlie_by_v1.id, charlie_by_v2.id);
    assert_eq!(charlie_by_v1.v1_hash.as_deref(), Some(charlie_v1.as_str()));
    assert_eq!(charlie_by_v1.v2_hash.as_deref(), Some(charlie_v2.as_str()));
    assert!(
        charlie_by_v1
            .magnet
            .contains(&format!("xt=urn:btih:{charlie_v1}"))
    );
    assert!(
        charlie_by_v1
            .magnet
            .contains(&format!("xt=urn:btmh:1220{charlie_v2}"))
    );

    // 4. echo (uTP-only), foxtrot (IPv6-only), delta (Transmission Phase B), golf (qBt Phase B).
    for slug in [
        "echo-utp-only",
        "foxtrot-ipv6-only",
        "delta-transmission-v1",
        "golf-qbt-phase-b",
    ] {
        let spec = fixtures.by_slug(slug);
        let dto = client
            .lookup_torrent(&spec.info_hash.v1().unwrap().to_string())
            .await?
            .unwrap_or_else(|| panic!("{slug} must be indexed"));
        assert_eq!(dto.total_size, spec.total_size);
    }

    // 5. private-secret MUST NOT be indexed (404).
    let secret = fixtures.by_slug("private-secret");
    assert!(
        client
            .lookup_torrent(&secret.info_hash.v1().unwrap().to_string())
            .await?
            .is_none(),
        "private-secret must return 404"
    );

    Ok(())
}

async fn verify_api_search_uds_and_tcp(
    podman: &PodmanCli,
    bt_container: &str,
    fixtures: &FixtureSet,
    client: &UdsApiClient,
) -> Result<(), E2eError> {
    let alpha = fixtures.by_slug("alpha-v1-multi");
    let bravo = fixtures.by_slug("bravo-v2-only");
    let charlie = fixtures.by_slug("charlie-hybrid");

    // UDS streaming NDJSON search (Unicode + boolean AND/OR/NOT).
    let unicode_hits = client.search_ndjson("测试", true, Some(10)).await?;
    assert!(unicode_hits.iter().any(|t| t.name == alpha.name));

    let or_hits = client
        .search_ndjson("alpha OR bravo", false, Some(10))
        .await?;
    let or_names: BTreeSet<String> = or_hits.into_iter().map(|t| t.name).collect();
    assert!(or_names.contains(&alpha.name));
    assert!(or_names.contains(&bravo.name));

    let not_hits = client
        .search_ndjson("alpha AND NOT missing_term_xyz", false, Some(10))
        .await?;
    assert!(not_hits.iter().any(|t| t.name == alpha.name));

    // In-container TCP API check (127.0.0.1:33336) verifying headers + NDJSON body.
    let tcp_resp = podman.exec(
        bt_container,
        &[
            "curl",
            "-fsS",
            "-i",
            "http://127.0.0.1:33336/v1/search?q=charlie&include_files=true",
        ],
    )?;
    let (head, body) = tcp_resp
        .split_once("\r\n\r\n")
        .or_else(|| tcp_resp.split_once("\n\n"))
        .expect("HTTP headers/body separator");
    let head_lower = head.to_ascii_lowercase();
    assert!(head_lower.contains("x-content-type-options: nosniff"));
    assert!(head_lower.contains("cache-control: no-store"));
    let tcp_hits: Vec<TorrentDto> = body
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("valid TCP NDJSON line"))
        .collect();
    assert!(tcp_hits.iter().any(|t| t.name == charlie.name));

    Ok(())
}

fn verify_live_cli_and_offline_durability(
    podman: &PodmanCli,
    bt_container: &str,
    paths: &RunPaths,
    images: &ImageRefs,
    fixtures: &FixtureSet,
) -> Result<(), E2eError> {
    // 10. Live concurrent WAL CLI reads while btindexer serve is running.
    let live_search_out = podman.exec(
        bt_container,
        &[
            "btindexer",
            "--config",
            "/etc/btindexer/btindexer.textproto",
            "search",
            "--format",
            "ndjson",
            "charlie",
        ],
    )?;
    let live_hits: Vec<TorrentDto> = live_search_out
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("valid CLI NDJSON"))
        .collect();
    assert!(
        live_hits
            .iter()
            .any(|t| t.name == fixtures.by_slug("charlie-hybrid").name)
    );

    let live_stats_out = podman.exec(
        bt_container,
        &[
            "btindexer",
            "--config",
            "/etc/btindexer/btindexer.textproto",
            "stats",
            "--format",
            "json",
        ],
    )?;
    let live_stats: StatsDto = serde_json::from_str(&live_stats_out).expect("valid CLI stats JSON");
    assert!(live_stats.store.torrent_count >= 7);
    assert!(
        live_stats
            .search_index
            .is_some_and(|si| si.lag_rows == 0 && si.docs >= 7)
    );

    // 11. Graceful SIGTERM durability & offline lookup / rebuild-derived.
    podman.stop_container(bt_container, 20)?;
    let exit_code = podman.inspect_exit_code(bt_container)?;
    assert_eq!(exit_code, 0, "btindexer must exit 0 on SIGTERM (not 137)");
    assert!(
        !paths.host_uds_path.exists(),
        "api.sock must be unlinked on graceful shutdown"
    );

    let bravo_v2 = fixtures
        .by_slug("bravo-v2-only")
        .info_hash
        .v2()
        .unwrap()
        .to_string();
    let charlie_v1 = fixtures
        .by_slug("charlie-hybrid")
        .info_hash
        .v1()
        .unwrap()
        .to_string();
    let charlie_v2 = fixtures
        .by_slug("charlie-hybrid")
        .info_hash
        .v2()
        .unwrap()
        .to_string();

    let bravo_json = run_offline_btindexer(
        podman,
        paths,
        images,
        &["lookup", "--offline", &bravo_v2, "--format", "json"],
    )?;
    let bravo_offline: TorrentDto = serde_json::from_str(&bravo_json).expect("offline lookup JSON");
    assert_eq!(bravo_offline.v2_hash.as_deref(), Some(bravo_v2.as_str()));

    let _ = run_offline_btindexer(podman, paths, images, &["rebuild-derived"])?;

    let c1_json = run_offline_btindexer(
        podman,
        paths,
        images,
        &["lookup", "--offline", &charlie_v1, "--format", "json"],
    )?;
    let c2_json = run_offline_btindexer(
        podman,
        paths,
        images,
        &["lookup", "--offline", &charlie_v2, "--format", "json"],
    )?;
    let c1: TorrentDto = serde_json::from_str(&c1_json).expect("offline charlie v1");
    let c2: TorrentDto = serde_json::from_str(&c2_json).expect("offline charlie v2");
    assert_eq!(c1.id, c2.id);

    Ok(())
}

fn run_offline_btindexer(
    podman: &PodmanCli,
    paths: &RunPaths,
    images: &ImageRefs,
    subcommand_args: &[&str],
) -> Result<String, E2eError> {
    let mut args = vec![
        "run".to_owned(),
        "--rm".to_owned(),
        "--network=none".to_owned(),
        "--cap-drop=ALL".to_owned(),
        "--security-opt=no-new-privileges:true".to_owned(),
    ];
    if podman.env().rootless {
        args.push("--userns=keep-id".to_owned());
    }
    args.push("-v".to_owned());
    args.push(format_bind_mount(
        podman.env(),
        &BindMount {
            host_path: &paths.btindexer_cfg_dir,
            container_path: "/etc/btindexer",
            mode: MountMode::ExclusiveReadOnly,
        },
    ));
    args.push("-v".to_owned());
    args.push(format_bind_mount(
        podman.env(),
        &BindMount {
            host_path: &paths.btindexer_data_dir,
            container_path: "/var/lib/btindexer",
            mode: MountMode::ExclusiveReadWrite,
        },
    ));
    if let Some(ref bins) = images.host_bins {
        args.push("-v".to_owned());
        args.push(format_bind_mount(
            podman.env(),
            &BindMount {
                host_path: &bins.btindexer,
                container_path: "/usr/local/bin/btindexer",
                mode: MountMode::SharedReadOnly,
            },
        ));
    }
    args.push(images.btindexer_image.clone());
    args.push("--config".to_owned());
    args.push("/etc/btindexer/btindexer.textproto".to_owned());
    args.extend(subcommand_args.iter().map(|s| (*s).to_owned()));
    podman.run(&args)
}

async fn run_e2e_inner(
    guard: &mut PodmanClusterGuard,
    topo: &ClusterTopology,
    paths: &RunPaths,
    images: &ImageRefs,
    timeouts: &Timeouts,
) -> Result<(), E2eError> {
    start_dht_router(guard, topo, images)?;
    start_torrent_peers(guard, topo, paths, images)?;
    wait_peers_ready_and_verify_sockets(guard.podman(), guard.run_id(), timeouts).await?;
    seed_phase_a(guard.podman(), guard.run_id(), &paths.fixtures, timeouts).await?;
    let (client, _stats_after_rekey) =
        start_btindexer_and_wait_bep42(guard, topo, paths, images, timeouts).await?;
    let _final_stats = seed_phase_b_and_wait_convergence(
        guard.podman(),
        guard.run_id(),
        &paths.fixtures,
        &client,
        timeouts,
    )
    .await?;

    let bt_container = PeerRole::Btindexer.container_name(guard.run_id());
    verify_api_lookups(&paths.fixtures, &client).await?;
    verify_api_search_uds_and_tcp(guard.podman(), &bt_container, &paths.fixtures, &client).await?;
    verify_live_cli_and_offline_durability(
        guard.podman(),
        &bt_container,
        paths,
        images,
        &paths.fixtures,
    )?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires podman; run with: cargo test -p btindexer-e2e --test podman_network -- --ignored --nocapture"]
async fn podman_fake_public_network_e2e() {
    let podman = PodmanCli::preflight().expect("Podman + Netavark preflight");
    let topo = ClusterTopology::default_topology();
    let timeouts = read_timeouts();
    let paths = prepare_run_paths(&topo).expect("prepare fixtures and configs");
    let images = ensure_images(&podman).expect("build or validate Podman images");

    let run_id = generate_run_id();
    let network_name = format!("bti-net-{run_id}");
    podman
        .create_network(&network_name, &run_id, &topo)
        .expect("create isolated Podman network");

    let mut guard = PodmanClusterGuard::new(podman, run_id, network_name);
    let outcome = tokio::select! {
        res = run_e2e_inner(&mut guard, &topo, &paths, &images, &timeouts) => res,
        _ = tokio::signal::ctrl_c() => Err(E2eError::Interrupted),
    };

    if let Err(err) = outcome {
        guard.dump_logs(200);
        guard.cleanup();
        panic!("Podman E2E test failed: {err}");
    }
    guard.cleanup();
}

#[test]
fn static_container_bundle_is_valid_bom_free_and_pinned() {
    let cdir = containers_dir();
    let ignore = fs::read_to_string(cdir.join(".containerignore")).expect("read .containerignore");
    let peers_cf =
        fs::read_to_string(cdir.join("Containerfile.peers")).expect("read Containerfile.peers");
    let btindexer_cf = fs::read_to_string(cdir.join("Containerfile.btindexer"))
        .expect("read Containerfile.btindexer");

    for (name, content) in [
        (".containerignore", &ignore),
        ("Containerfile.peers", &peers_cf),
        ("Containerfile.btindexer", &btindexer_cf),
    ] {
        assert!(
            !content.starts_with('\u{FEFF}'),
            "{name} must not contain UTF-8 BOM"
        );
    }

    assert!(ignore.lines().any(|l| l.trim() == "target/"));
    assert!(ignore.lines().any(|l| l.trim() == ".git/"));
    assert!(ignore.lines().any(|l| l.trim() == "*.db"));
    assert!(ignore.lines().any(|l| l.trim() == "*.sock"));

    assert!(peers_cf.contains("ARG BASE_IMAGE=docker.io/library/debian:trixie-slim"));
    assert!(peers_cf.contains("AS qbittorrent"));
    assert!(peers_cf.contains("AS transmission"));
    assert!(peers_cf.contains(r#"ENTRYPOINT ["qbittorrent-nox"]"#));
    assert!(peers_cf.contains(r#"ENTRYPOINT ["transmission-daemon"]"#));

    assert!(btindexer_cf.contains("ARG BASE_IMAGE=docker.io/library/debian:trixie-slim"));
    assert!(btindexer_cf.contains("ARG RUST_IMAGE=docker.io/library/rust:1.100-slim-trixie"));
    assert!(btindexer_cf.contains("AS builder"));
    assert!(btindexer_cf.contains("build-essential"));
    assert!(btindexer_cf.contains("pkg-config"));
    assert!(btindexer_cf.contains("AS runtime-base"));
    assert!(btindexer_cf.contains("AS runtime"));
    assert!(btindexer_cf.contains(r#"ENTRYPOINT ["/usr/local/bin/btindexer"]"#));
}
