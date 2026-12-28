//! Deterministic configuration renderers for `btindexer`, `qbittorrent-nox`, and `transmission-daemon`.

use std::fmt::Write as _;

use serde::Serialize;

use crate::error::E2eError;
use crate::topology::{ClusterTopology, DEFAULT_DHT_PORT, PeerRole};

/// Container-internal Unix domain socket path for `btindexer` HTTP API.
pub const BTINDEXER_CONTAINER_UNIX_SOCKET: &str = "/run/btindexer/api.sock";

/// Container-internal TCP loopback listen address for `btindexer` HTTP API.
pub const BTINDEXER_CONTAINER_TCP_ADDR: &str = "127.0.0.1:33336";

/// Container-internal storage root for `btindexer`.
pub const BTINDEXER_CONTAINER_DATA_DIR: &str = "/var/lib/btindexer";

/// Configuration variant for `qbittorrent-nox` 5.1 containers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QbtConfigVariant {
    /// Dual-stack TCP + uTP (`qbt-dual`).
    Dual,
    /// Dual-stack uTP-only (`qbt-utp`).
    UtpOnly,
    /// IPv6-only TCP + uTP (`qbt-v6`).
    V6Only,
}

/// Renders `/etc/btindexer/btindexer.textproto` parameterized by `topology`.
#[must_use]
pub fn render_btindexer_textproto(topology: &ClusterTopology) -> String {
    let btindexer = topology.peer(PeerRole::Btindexer);
    let router = topology.peer(PeerRole::DhtRouter);

    let mut out = String::with_capacity(1024);
    let _ = writeln!(out, "storage {{");
    let _ = writeln!(out, "  data_dir: \"{BTINDEXER_CONTAINER_DATA_DIR}\"");
    let _ = writeln!(out, "  sqlite {{");
    let _ = writeln!(out, "    persist_batch_size: 1");
    let _ = writeln!(out, "    persist_batch_interval_secs: 1");
    let _ = writeln!(out, "  }}");
    let _ = writeln!(out, "  fjall {{");
    let _ = writeln!(out, "    stats_flush_interval_secs: 2");
    let _ = writeln!(out, "  }}");
    let _ = writeln!(out, "}}");
    let _ = writeln!(out);
    let _ = writeln!(out, "dht {{");
    let _ = writeln!(out, "  listen_ipv4: \"{}\"", btindexer.dht_v4());
    let _ = writeln!(out, "  listen_ipv6: \"{}\"", btindexer.dht_v6());
    let _ = writeln!(out, "  disable_default_bootstrap_nodes: true");
    let _ = writeln!(out, "  bootstrap_nodes: \"{}\"", router.dht_v4());
    let _ = writeln!(out, "  bootstrap_nodes: \"{}\"", router.dht_v6());
    let _ = writeln!(out, "  disable_bep42: false");
    let _ = writeln!(out, "  disable_incoming_announce_harvesting: false");
    let _ = writeln!(out, "  query_timeout_ms: 2000");
    let _ = writeln!(out, "  bep51_interval_clamp_secs: 5");
    let _ = writeln!(out, "  bep51_zero_yield_backoff_secs: 10");
    let _ = writeln!(out, "  find_node_target_rotate_secs: 3");
    let _ = writeln!(out, "  outbound_per_ip_limit {{ rps: 50.0 burst: 100 }}");
    let _ = writeln!(out, "  inbound_global_limit {{ rps: 500.0 burst: 200 }}");
    let _ = writeln!(out, "  inbound_per_ip_limit {{ rps: 50.0 burst: 100 }}");
    let _ = writeln!(out, "}}");
    let _ = writeln!(out);
    let _ = writeln!(out, "metainfo {{");
    let _ = writeln!(out, "  disable_tcp: false");
    let _ = writeln!(out, "  disable_utp: false");
    let _ = writeln!(out, "  tcp_connect_timeout_ms: 1500");
    let _ = writeln!(out, "  utp_connect_timeout_ms: 3000");
    let _ = writeln!(out, "  fetch_timeout_ms: 5000");
    let _ = writeln!(out, "  per_ip_limit {{ rps: 50.0 burst: 100 }}");
    let _ = writeln!(out, "}}");
    let _ = writeln!(out);
    let _ = writeln!(out, "crawler {{");
    let _ = writeln!(out, "  triage_batch_size: 1");
    let _ = writeln!(out, "  triage_batch_wait_ms: 200");
    let _ = writeln!(
        out,
        "  failed_hash_backoff {{ initial_delay_secs: 2 max_delay_secs: 10 multiplier: 2.0 max_retries: 8 }}"
    );
    let _ = writeln!(
        out,
        "  filter {{ max_files_per_torrent: 50 allow_private: false disable_bep47_padding_filter: false }}"
    );
    let _ = writeln!(out, "}}");
    let _ = writeln!(out);
    let _ = writeln!(out, "api {{");
    let _ = writeln!(out, "  listen_addr: \"{BTINDEXER_CONTAINER_TCP_ADDR}\"");
    let _ = writeln!(out, "  listen_unix: \"{BTINDEXER_CONTAINER_UNIX_SOCKET}\"");
    let _ = writeln!(out, "}}");
    let _ = writeln!(out);
    let _ = writeln!(out, "search {{");
    let _ = writeln!(out, "  commit_interval_secs: 1");
    let _ = writeln!(out, "}}");
    out
}

/// Renders `qBittorrent.conf` for `qbittorrent-nox` 5.1 according to `variant` and `topology`.
#[must_use]
pub fn render_qbittorrent_conf(topology: &ClusterTopology, variant: QbtConfigVariant) -> String {
    let router = topology.peer(PeerRole::DhtRouter);
    let qbt_v6 = topology.peer(PeerRole::QbtV6);

    let bt_protocol = match variant {
        QbtConfigVariant::Dual | QbtConfigVariant::V6Only => "Both",
        QbtConfigVariant::UtpOnly => "uTP",
    };

    let bootstrap_nodes = match variant {
        QbtConfigVariant::Dual | QbtConfigVariant::UtpOnly => {
            format!("{},{}", router.dht_v4(), router.dht_v6())
        }
        QbtConfigVariant::V6Only => router.dht_v6().to_string(),
    };

    let mut out = String::with_capacity(512);
    let _ = writeln!(out, "[LegalNotice]");
    let _ = writeln!(out, "Accepted=true");
    let _ = writeln!(out);
    let _ = writeln!(out, "[BitTorrent]");
    let _ = writeln!(out, "Session\\Port={DEFAULT_DHT_PORT}");
    let _ = writeln!(out, "Session\\DHTEnabled=true");
    let _ = writeln!(out, "Session\\PeXEnabled=true");
    let _ = writeln!(out, "Session\\LSDEnabled=false");
    let _ = writeln!(out, "Session\\QueueingSystemEnabled=false");
    let _ = writeln!(out, "Session\\DefaultSavePath=/payloads");
    let _ = writeln!(out, "Session\\DisableAutoTMMByDefault=true");
    let _ = writeln!(out, "Session\\BTProtocol={bt_protocol}");
    if matches!(variant, QbtConfigVariant::V6Only) {
        let _ = writeln!(out, "Session\\InterfaceAddress={}", qbt_v6.ipv6());
    }
    let _ = writeln!(out, "Session\\DHTBootstrapNodes={bootstrap_nodes}");
    let _ = writeln!(out);
    let _ = writeln!(out, "[Preferences]");
    let _ = writeln!(out, "Connection\\UPnP=false");
    let _ = writeln!(out, "WebUI\\Address=127.0.0.1");
    let _ = writeln!(out, "WebUI\\Port=8080");
    let _ = writeln!(out, "WebUI\\LocalHostAuth=false");
    let _ = writeln!(out, "WebUI\\CSRFProtection=false");
    let _ = writeln!(out, "WebUI\\HostHeaderValidation=false");
    out
}

#[derive(Debug, Serialize)]
#[allow(clippy::struct_excessive_bools)]
struct TransmissionSettings {
    #[serde(rename = "dht-enabled")]
    dht_enabled: bool,
    #[serde(rename = "utp-enabled")]
    utp_enabled: bool,
    #[serde(rename = "pex-enabled")]
    pex_enabled: bool,
    #[serde(rename = "lpd-enabled")]
    lpd_enabled: bool,
    #[serde(rename = "port-forwarding-enabled")]
    port_forwarding_enabled: bool,
    #[serde(rename = "peer-port")]
    peer_port: u16,
    #[serde(rename = "peer-port-random-on-start")]
    peer_port_random_on_start: bool,
    #[serde(rename = "bind-address-ipv4")]
    bind_address_ipv4: String,
    #[serde(rename = "bind-address-ipv6")]
    bind_address_ipv6: String,
    #[serde(rename = "download-dir")]
    download_dir: &'static str,
    #[serde(rename = "rpc-enabled")]
    rpc_enabled: bool,
    #[serde(rename = "rpc-bind-address")]
    rpc_bind_address: &'static str,
    #[serde(rename = "rpc-port")]
    rpc_port: u16,
    #[serde(rename = "rpc-authentication-required")]
    rpc_authentication_required: bool,
    #[serde(rename = "rpc-whitelist-enabled")]
    rpc_whitelist_enabled: bool,
    #[serde(rename = "rpc-host-whitelist-enabled")]
    rpc_host_whitelist_enabled: bool,
}

/// Renders `transmission/settings.json` parameterized by `topology`.
///
/// # Errors
///
/// Returns [`E2eError::Fixture`] if JSON serialization fails.
pub fn render_transmission_settings_json(topology: &ClusterTopology) -> Result<String, E2eError> {
    let tx = topology.peer(PeerRole::TransmissionV1);
    let settings = TransmissionSettings {
        dht_enabled: true,
        utp_enabled: true,
        pex_enabled: true,
        lpd_enabled: false,
        port_forwarding_enabled: false,
        peer_port: DEFAULT_DHT_PORT,
        peer_port_random_on_start: false,
        bind_address_ipv4: tx.ipv4().to_string(),
        bind_address_ipv6: tx.ipv6().to_string(),
        download_dir: "/payloads",
        rpc_enabled: true,
        rpc_bind_address: "127.0.0.1",
        rpc_port: 9091,
        rpc_authentication_required: false,
        rpc_whitelist_enabled: false,
        rpc_host_whitelist_enabled: false,
    };
    serde_json::to_string_pretty(&settings).map_err(|err| {
        E2eError::Fixture(format!("failed to serialize transmission settings: {err}"))
    })
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::path::Path;
    use std::time::Duration;

    use bt_config::hardware::{HostProbe, HostResources, StorageKind};
    use bt_config::loader::load_from_str_with_probe;
    use bt_config::resolved::{
        ApiConfigResolved, ApiListeners, IpFamilies, PeerTransports, SearchConfigResolved,
        UnixSocketMode,
    };

    use super::*;

    struct FixedProbe;

    impl HostProbe for FixedProbe {
        fn probe(
            &self,
            _metadata_path: &Path,
            _derived_path: &Path,
            _search_index_path: &Path,
        ) -> HostResources {
            HostResources {
                total_ram_bytes: 2 * 1024 * 1024 * 1024,
                cpu_count: NonZeroUsize::new(4).unwrap(),
                metadata_storage: StorageKind::Ssd,
                derived_storage: StorageKind::Ssd,
                search_index_storage: StorageKind::Ssd,
                warnings: Vec::new(),
            }
        }
    }

    #[test]
    fn btindexer_textproto_parses_through_bt_config_without_schema_drift() {
        let topo = ClusterTopology::default_topology();
        let textproto = render_btindexer_textproto(&topo);
        let outcome = load_from_str_with_probe(&textproto, &FixedProbe)
            .expect("rendered btindexer.textproto must parse and validate cleanly");
        let cfg = outcome.config;

        // Storage
        assert_eq!(cfg.storage.sqlite.persist_batch_size.get(), 1);
        assert_eq!(
            cfg.storage.sqlite.persist_batch_interval,
            Duration::from_secs(1)
        );
        assert_eq!(
            cfg.storage.fjall.stats_flush_interval,
            Duration::from_secs(2)
        );

        // DHT dual-stack + isolated bootstrap + BEP 42 + passive harvesting + E2E rate limits
        match cfg.dht.ip_families {
            IpFamilies::DualStack { v4, v6 } => {
                assert_eq!(v4.addr(), topo.peer(PeerRole::Btindexer).dht_v4());
                assert_eq!(v6.addr(), topo.peer(PeerRole::Btindexer).dht_v6());
            }
            other => panic!("expected DualStack DHT, got {other:?}"),
        }
        assert!(cfg.dht.enable_bep42);
        assert!(cfg.dht.enable_incoming_announce_harvesting);
        assert_eq!(cfg.dht.bootstrap_nodes.len(), 2);
        assert_eq!(
            cfg.dht.bootstrap_nodes[0].to_string(),
            topo.peer(PeerRole::DhtRouter).dht_v4().to_string()
        );
        assert_eq!(
            cfg.dht.bootstrap_nodes[1].to_string(),
            topo.peer(PeerRole::DhtRouter).dht_v6().to_string()
        );
        assert_eq!(cfg.dht.query_timeout, Duration::from_millis(2000));
        assert_eq!(cfg.dht.bep51_interval_clamp, Duration::from_secs(5));
        assert_eq!(cfg.dht.bep51_zero_yield_backoff, Duration::from_secs(10));
        assert_eq!(cfg.dht.find_node_target_rotate, Duration::from_secs(3));
        assert!((cfg.dht.outbound_per_ip_limit.rps().get() - 50.0).abs() < f64::EPSILON);
        assert_eq!(cfg.dht.outbound_per_ip_limit.burst().get(), 100);
        assert!((cfg.dht.inbound_global_limit.rps().get() - 500.0).abs() < f64::EPSILON);
        assert_eq!(cfg.dht.inbound_global_limit.burst().get(), 200);
        assert!((cfg.dht.inbound_per_ip_limit.rps().get() - 50.0).abs() < f64::EPSILON);
        assert_eq!(cfg.dht.inbound_per_ip_limit.burst().get(), 100);

        // Metainfo TCP + uTP
        match cfg.metainfo.transports {
            PeerTransports::Both { tcp, utp } => {
                assert_eq!(tcp.connect_timeout, Duration::from_millis(1500));
                assert_eq!(utp.connect_timeout, Duration::from_millis(3000));
            }
            other => panic!("expected PeerTransports::Both, got {other:?}"),
        }
        assert_eq!(cfg.metainfo.fetch_timeout, Duration::from_millis(5000));
        assert!((cfg.metainfo.per_ip_limit.rps().get() - 50.0).abs() < f64::EPSILON);
        assert_eq!(cfg.metainfo.per_ip_limit.burst().get(), 100);

        // Crawler triage + fast backoff + filter
        assert_eq!(cfg.crawler.triage_batch_size.get(), 1);
        assert_eq!(cfg.crawler.triage_batch_wait, Duration::from_millis(200));
        assert_eq!(
            cfg.crawler.failed_hash_backoff.initial_delay(),
            Duration::from_secs(2)
        );
        assert_eq!(
            cfg.crawler.failed_hash_backoff.max_delay(),
            Duration::from_secs(10)
        );
        assert!((cfg.crawler.failed_hash_backoff.multiplier().get() - 2.0).abs() < f64::EPSILON);
        assert_eq!(cfg.crawler.failed_hash_backoff.max_retries().get(), 8);
        assert_eq!(cfg.crawler.filter.max_files_per_torrent, 50);
        assert!(!cfg.crawler.filter.allow_private);
        assert!(cfg.crawler.filter.enable_bep47_padding_filter);

        // API listeners: Both TCP + UDS (0o600)
        match cfg.api {
            ApiConfigResolved::Enabled { listeners, .. } => match listeners {
                ApiListeners::Both { tcp, unix } => {
                    assert_eq!(tcp.to_string(), BTINDEXER_CONTAINER_TCP_ADDR);
                    assert_eq!(unix.path.as_str(), BTINDEXER_CONTAINER_UNIX_SOCKET);
                    assert_eq!(unix.mode, UnixSocketMode::DEFAULT);
                }
                other => panic!("expected ApiListeners::Both, got {other:?}"),
            },
            ApiConfigResolved::Disabled => panic!("API must be enabled"),
        }

        // Search index
        match cfg.search {
            SearchConfigResolved::Enabled(ref search) => {
                assert_eq!(search.commit_interval, Duration::from_secs(1));
            }
            SearchConfigResolved::Disabled => panic!("Search index must be enabled"),
        }
    }

    #[test]
    fn transmission_settings_json_contains_all_required_keys() {
        let topo = ClusterTopology::default_topology();
        let raw = render_transmission_settings_json(&topo).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();

        assert_eq!(parsed["dht-enabled"], true);
        assert_eq!(parsed["utp-enabled"], true);
        assert_eq!(parsed["pex-enabled"], true);
        assert_eq!(parsed["lpd-enabled"], false);
        assert_eq!(parsed["port-forwarding-enabled"], false);
        assert_eq!(parsed["peer-port"], 6881);
        assert_eq!(parsed["peer-port-random-on-start"], false);
        assert_eq!(parsed["bind-address-ipv4"], "203.114.3.10");
        assert_eq!(parsed["bind-address-ipv6"], "2001:db9:3::10");
        assert_eq!(parsed["download-dir"], "/payloads");
        assert_eq!(parsed["rpc-enabled"], true);
        assert_eq!(parsed["rpc-bind-address"], "127.0.0.1");
        assert_eq!(parsed["rpc-port"], 9091);
        assert_eq!(parsed["rpc-authentication-required"], false);
        assert_eq!(parsed["rpc-whitelist-enabled"], false);
        assert_eq!(parsed["rpc-host-whitelist-enabled"], false);
    }

    #[test]
    fn qbittorrent_conf_variants_contain_expected_keys() {
        let topo = ClusterTopology::default_topology();

        let dual = render_qbittorrent_conf(&topo, QbtConfigVariant::Dual);
        assert!(dual.contains("[LegalNotice]\nAccepted=true"));
        assert!(dual.contains("Session\\QueueingSystemEnabled=false"));
        assert!(dual.contains("Session\\LSDEnabled=false"));
        assert!(dual.contains("Session\\DefaultSavePath=/payloads"));
        assert!(dual.contains("Session\\DisableAutoTMMByDefault=true"));
        assert!(dual.contains("Session\\BTProtocol=Both"));
        assert!(
            dual.contains("Session\\DHTBootstrapNodes=203.114.1.10:6881,[2001:db9:1::10]:6881")
        );
        assert!(!dual.contains("Session\\InterfaceAddress="));
        assert!(dual.contains("Connection\\UPnP=false"));
        assert!(dual.contains("WebUI\\LocalHostAuth=false"));
        assert!(dual.contains("WebUI\\CSRFProtection=false"));
        assert!(dual.contains("WebUI\\HostHeaderValidation=false"));

        let utp = render_qbittorrent_conf(&topo, QbtConfigVariant::UtpOnly);
        assert!(utp.contains("Session\\BTProtocol=uTP"));
        assert!(utp.contains("Session\\DHTBootstrapNodes=203.114.1.10:6881,[2001:db9:1::10]:6881"));
        assert!(!utp.contains("Session\\InterfaceAddress="));

        let v6 = render_qbittorrent_conf(&topo, QbtConfigVariant::V6Only);
        assert!(v6.contains("Session\\BTProtocol=Both"));
        assert!(v6.contains("Session\\InterfaceAddress=2001:db9:5::10"));
        assert!(v6.contains("Session\\DHTBootstrapNodes=[2001:db9:1::10]:6881\n"));
        assert!(!v6.contains("203.114.1.10:6881"));
    }
}
