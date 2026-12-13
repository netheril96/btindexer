#![forbid(unsafe_code)]
//! Lightweight dual-stack `bt-dht` bootstrap router for the Podman E2E peer network.

use std::fmt::Write as _;
use std::future::Future;
use std::net::{SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use bt_config::{DhtConfigResolved, load_from_str};
use bt_dht::{DhtService, canonicalize_socket_addr};
use clap::Parser;
use tokio::task::JoinSet;
use tracing::{Level, debug, info, warn};

const DEFAULT_PING_INTERVAL_MS: u64 = 2_000;
const PASSIVE_CHANNEL_CAP: usize = 64;

#[derive(Debug, Parser)]
#[command(
    name = "e2e-dht-router",
    version,
    about = "Dual-stack bt-dht bootstrap router for Podman E2E tests"
)]
struct Args {
    /// IPv4 UDP listen socket address (e.g. `203.114.1.10:6881`).
    #[arg(long)]
    listen_v4: SocketAddrV4,

    /// IPv6 UDP listen socket address (e.g. `[2001:db9:1::10]:6881`).
    #[arg(long)]
    listen_v6: SocketAddrV6,

    /// Seed DHT peer socket addresses to actively ping every 2s (repeatable).
    #[arg(long = "seed", required = true)]
    seeds: Vec<SocketAddr>,

    /// Active ping interval in milliseconds.
    #[arg(long, default_value_t = DEFAULT_PING_INTERVAL_MS)]
    ping_interval_ms: u64,
}

fn render_router_textproto(
    listen_v4: SocketAddrV4,
    listen_v6: SocketAddrV6,
    seeds: &[SocketAddr],
) -> String {
    let mut out = String::with_capacity(512);
    let _ = writeln!(out, "dht {{");
    let _ = writeln!(out, "  listen_ipv4: \"{listen_v4}\"");
    let _ = writeln!(out, "  listen_ipv6: \"{listen_v6}\"");
    let _ = writeln!(out, "  disable_default_bootstrap_nodes: true");
    for seed in seeds {
        let _ = writeln!(out, "  bootstrap_nodes: \"{seed}\"");
    }
    let _ = writeln!(out, "  disable_bep42: false");
    let _ = writeln!(out, "  disable_incoming_announce_harvesting: true");
    let _ = writeln!(out, "  query_timeout_ms: 2000");
    let _ = writeln!(out, "  bep51_interval_clamp_secs: 5");
    let _ = writeln!(out, "  bep51_zero_yield_backoff_secs: 10");
    let _ = writeln!(out, "  find_node_target_rotate_secs: 3");
    let _ = writeln!(out, "  outbound_per_ip_limit {{ rps: 50.0 burst: 100 }}");
    let _ = writeln!(out, "  inbound_global_limit {{ rps: 500.0 burst: 200 }}");
    let _ = writeln!(out, "  inbound_per_ip_limit {{ rps: 50.0 burst: 100 }}");
    let _ = writeln!(out, "}}");
    out
}

fn build_router_config(args: &Args) -> Result<DhtConfigResolved, Box<dyn std::error::Error>> {
    let textproto = render_router_textproto(args.listen_v4, args.listen_v6, &args.seeds);
    let outcome = load_from_str(&textproto)?;
    Ok(outcome.config.dht)
}

async fn ping_all_seeds(dht: &Arc<DhtService>, seeds: &[SocketAddr]) {
    let mut set = JoinSet::new();
    for &seed in seeds {
        let dht = Arc::clone(dht);
        let target = canonicalize_socket_addr(seed);
        set.spawn(async move {
            let res = dht.query_ping(target).await;
            (target, res)
        });
    }
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok((target, Ok(_))) => {
                debug!(%target, "seed ping succeeded");
            }
            Ok((target, Err(err))) => {
                debug!(%target, error = %err, "seed ping failed or timed out");
            }
            Err(err) => {
                warn!(error = %err, "seed ping task panicked");
            }
        }
    }
}

async fn run_router_with_shutdown<F>(
    cfg: &DhtConfigResolved,
    seeds: &[SocketAddr],
    ping_interval: Duration,
    shutdown: F,
) -> Result<(), Box<dyn std::error::Error>>
where
    F: Future<Output = ()>,
{
    let cap = NonZeroUsize::new(PASSIVE_CHANNEL_CAP).expect("non-zero passive channel cap");
    let (dht, _passive_rx) = DhtService::bind(cfg, cap)?;
    let dht = Arc::new(dht);
    info!(
        vnodes = ?dht.local_addrs(),
        seed_count = seeds.len(),
        "e2e-dht-router listening"
    );

    tokio::pin!(shutdown);
    let mut ticker = tokio::time::interval(ping_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => {
                info!("shutdown signal received; stopping e2e-dht-router");
                break;
            }
            _ = ticker.tick() => {
                tokio::select! {
                    biased;
                    () = &mut shutdown => {
                        info!("shutdown signal received during ping round; stopping e2e-dht-router");
                        break;
                    }
                    () = ping_all_seeds(&dht, seeds) => {}
                }
            }
        }
    }

    dht.shutdown().await;
    Ok(())
}

async fn wait_for_termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).expect("install SIGTERM signal handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let level = match std::env::var("RUST_LOG").ok().as_deref() {
        Some("trace") => Level::TRACE,
        Some("debug") => Level::DEBUG,
        Some("warn") => Level::WARN,
        Some("error") => Level::ERROR,
        _ => Level::INFO,
    };
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_max_level(level)
        .try_init();

    let args = Args::parse();
    let cfg = build_router_config(&args)?;
    let ping_interval = Duration::from_millis(args.ping_interval_ms.max(100));
    run_router_with_shutdown(
        &cfg,
        &args.seeds,
        ping_interval,
        wait_for_termination_signal(),
    )
    .await
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr, UdpSocket};

    use bt_config::IpFamilies;

    use super::*;

    #[test]
    fn cli_parses_dual_stack_listen_and_multiple_seeds() {
        let args = Args::try_parse_from([
            "e2e-dht-router",
            "--listen-v4",
            "203.114.1.10:6881",
            "--listen-v6",
            "[2001:db9:1::10]:6881",
            "--seed",
            "203.114.2.10:6881",
            "--seed",
            "[2001:db9:2::10]:6881",
            "--seed",
            "203.114.10.10:6881",
        ])
        .expect("valid CLI flags");

        assert_eq!(args.listen_v4, "203.114.1.10:6881".parse().unwrap());
        assert_eq!(args.listen_v6, "[2001:db9:1::10]:6881".parse().unwrap());
        assert_eq!(args.seeds.len(), 3);
        assert_eq!(args.ping_interval_ms, DEFAULT_PING_INTERVAL_MS);

        // --version must succeed cleanly (required by PodmanCli::smoke_check_host_bins).
        let ver_err = Args::try_parse_from(["e2e-dht-router", "--version"])
            .expect_err("--version returns DisplayVersion");
        assert_eq!(ver_err.kind(), clap::error::ErrorKind::DisplayVersion);

        // Missing --seed must fail fast.
        assert!(
            Args::try_parse_from([
                "e2e-dht-router",
                "--listen-v4",
                "203.114.1.10:6881",
                "--listen-v6",
                "[2001:db9:1::10]:6881",
            ])
            .is_err()
        );
    }

    #[test]
    fn router_config_builder_passes_bt_config_validation() {
        let args = Args {
            listen_v4: "203.114.1.10:6881".parse().unwrap(),
            listen_v6: "[2001:db9:1::10]:6881".parse().unwrap(),
            seeds: vec![
                "203.114.2.10:6881".parse().unwrap(),
                "[2001:db9:2::10]:6881".parse().unwrap(),
            ],
            ping_interval_ms: DEFAULT_PING_INTERVAL_MS,
        };
        let cfg = build_router_config(&args).expect("router config must validate");
        match cfg.ip_families {
            IpFamilies::DualStack { v4, v6 } => {
                assert_eq!(v4.addr(), args.listen_v4);
                assert_eq!(v6.addr(), args.listen_v6);
            }
            other => panic!("expected DualStack, got {other:?}"),
        }
        assert!(cfg.enable_bep42);
        assert!(!cfg.enable_incoming_announce_harvesting);
        assert_eq!(cfg.bootstrap_nodes.len(), 2);
        assert!((cfg.outbound_per_ip_limit.rps().get() - 50.0).abs() < f64::EPSILON);
        assert_eq!(cfg.outbound_per_ip_limit.burst().get(), 100);
        assert!((cfg.inbound_global_limit.rps().get() - 500.0).abs() < f64::EPSILON);
        assert_eq!(cfg.inbound_global_limit.burst().get(), 200);
    }

    fn free_v4_port() -> u16 {
        let sock = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).unwrap();
        sock.local_addr().unwrap().port()
    }

    fn free_v6_port() -> u16 {
        let sock = UdpSocket::bind(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0)).unwrap();
        sock.local_addr().unwrap().port()
    }

    #[tokio::test]
    async fn loopback_dual_stack_startup_ping_and_clean_shutdown() {
        let peer_v4_port = free_v4_port();
        let peer_v6_port = free_v6_port();
        let router_v4_port = free_v4_port();
        let router_v6_port = free_v6_port();

        let peer_v4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, peer_v4_port);
        let peer_v6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, peer_v6_port, 0, 0);
        let peer_args = Args {
            listen_v4: peer_v4,
            listen_v6: peer_v6,
            seeds: vec![
                SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, router_v4_port)),
                SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, router_v6_port, 0, 0)),
            ],
            ping_interval_ms: 200,
        };
        let peer_cfg = build_router_config(&peer_args).unwrap();
        let (peer_dht, _peer_rx) =
            DhtService::bind(&peer_cfg, NonZeroUsize::new(16).unwrap()).unwrap();

        let router_args = Args {
            listen_v4: SocketAddrV4::new(Ipv4Addr::LOCALHOST, router_v4_port),
            listen_v6: SocketAddrV6::new(Ipv6Addr::LOCALHOST, router_v6_port, 0, 0),
            seeds: vec![SocketAddr::V4(peer_v4), SocketAddr::V6(peer_v6)],
            ping_interval_ms: 150,
        };
        let router_cfg = build_router_config(&router_args).unwrap();

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let router_task = tokio::spawn(async move {
            run_router_with_shutdown(
                &router_cfg,
                &router_args.seeds,
                Duration::from_millis(150),
                async move {
                    let _ = shutdown_rx.await;
                },
            )
            .await
            .map_err(|err| err.to_string())
        });

        // Wait until the peer receives at least one ping packet from the router.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while peer_dht.metrics().packets_received < 2 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for dual-stack loopback pings"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let _ = shutdown_tx.send(());
        let res = tokio::time::timeout(Duration::from_secs(5), router_task)
            .await
            .expect("router shutdown must not hang")
            .expect("router task join");
        assert_eq!(res, Ok(()));
        peer_dht.shutdown().await;
    }
}
