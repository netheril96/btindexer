//! Dual-stack DNS bootstrap resolution with injectable [`HostResolver`] seam.

use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::io;
use std::net::SocketAddr;

use bt_config::{BootstrapNode, BootstrapNodeKind, IpFamilies};

use crate::addr::{CanonicalAddr, IpFamily, canonicalize_socket_addr};
use crate::error::DhtError;

/// Narrow async DNS resolution seam for DHT bootstrap nodes.
pub trait HostResolver: Send + Sync {
    /// Resolves `(host, port)` into all available socket addresses (A and AAAA records).
    fn lookup_host(
        &self,
        host: &str,
        port: u16,
    ) -> impl Future<Output = io::Result<Vec<SocketAddr>>> + Send;
}

/// Default [`HostResolver`] backed by [`tokio::net::lookup_host`].
#[derive(Debug, Default, Clone, Copy)]
pub struct TokioHostResolver;

impl HostResolver for TokioHostResolver {
    async fn lookup_host(&self, host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
        let addrs = tokio::net::lookup_host((host, port)).await?;
        Ok(addrs.collect())
    }
}

/// Diagnostic error recorded when a single bootstrap node produces no usable addresses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapFailure {
    /// Bootstrap entry that failed to yield a usable address.
    pub node: String,
    /// Human-readable reason for the failure.
    pub reason: String,
}

impl fmt::Display for BootstrapFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.node, self.reason)
    }
}

/// Result of resolving configured bootstrap nodes across enabled IP families.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BootstrapOutcome {
    /// Deduplicated routable IPv4 bootstrap endpoints in resolution order.
    pub v4: Vec<CanonicalAddr>,
    /// Deduplicated routable IPv6 bootstrap endpoints in resolution order.
    pub v6: Vec<CanonicalAddr>,
    /// Per-node resolution failures encountered alongside usable addresses.
    pub failures: Vec<BootstrapFailure>,
}

/// Resolves all configured `nodes` into canonicalized, routable, deduplicated endpoints
/// filtered to the families enabled in `families`.
///
/// # Errors
///
/// Returns [`DhtError::NoBootstrapAddresses`] if zero usable addresses remain across all
/// enabled IP families.
pub async fn resolve_bootstrap_nodes(
    nodes: &[BootstrapNode],
    families: &IpFamilies,
    resolver: &impl HostResolver,
) -> Result<BootstrapOutcome, DhtError> {
    let (allow_v4, allow_v6) = match families {
        IpFamilies::V4Only(_) => (true, false),
        IpFamilies::V6Only(_) => (false, true),
        IpFamilies::DualStack { .. } => (true, true),
    };

    let mut outcome = BootstrapOutcome::default();
    let mut seen_v4 = HashSet::new();
    let mut seen_v6 = HashSet::new();

    for node in nodes {
        let node_label = node.to_string();
        let raw_addrs: Vec<SocketAddr> = match node.kind() {
            BootstrapNodeKind::SocketAddr(addr) => vec![addr],
            BootstrapNodeKind::Domain { host, port } => {
                match resolver.lookup_host(host, port.get()).await {
                    Ok(addrs) => addrs,
                    Err(err) => {
                        outcome.failures.push(BootstrapFailure {
                            node: node_label,
                            reason: err.to_string(),
                        });
                        continue;
                    }
                }
            }
        };

        let mut usable_for_node = 0usize;
        for raw_addr in raw_addrs {
            let canon = canonicalize_socket_addr(raw_addr);
            if !canon.is_routable_peer() {
                continue;
            }
            match canon.family() {
                IpFamily::V4 if allow_v4 => {
                    usable_for_node += 1;
                    if seen_v4.insert(canon) {
                        outcome.v4.push(canon);
                    }
                }
                IpFamily::V6 if allow_v6 => {
                    usable_for_node += 1;
                    if seen_v6.insert(canon) {
                        outcome.v6.push(canon);
                    }
                }
                IpFamily::V4 | IpFamily::V6 => {}
            }
        }

        if usable_for_node == 0 {
            outcome.failures.push(BootstrapFailure {
                node: node_label,
                reason: "no routable addresses matched enabled IP families".to_owned(),
            });
        }
    }

    if outcome.v4.is_empty() && outcome.v6.is_empty() {
        return Err(DhtError::NoBootstrapAddresses {
            failures: outcome.failures,
        });
    }

    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};

    use bt_config::{Ipv4DhtEndpoint, Ipv6DhtEndpoint};

    use super::*;

    struct FakeHostResolver {
        responses: HashMap<(String, u16), Result<Vec<SocketAddr>, io::ErrorKind>>,
    }

    impl FakeHostResolver {
        fn new() -> Self {
            Self {
                responses: HashMap::new(),
            }
        }

        fn insert_ok(&mut self, host: &str, port: u16, addrs: Vec<SocketAddr>) {
            self.responses.insert((host.to_owned(), port), Ok(addrs));
        }

        fn insert_err(&mut self, host: &str, port: u16, kind: io::ErrorKind) {
            self.responses.insert((host.to_owned(), port), Err(kind));
        }
    }

    impl HostResolver for FakeHostResolver {
        fn lookup_host(
            &self,
            host: &str,
            port: u16,
        ) -> impl Future<Output = io::Result<Vec<SocketAddr>>> + Send {
            let res = match self.responses.get(&(host.to_owned(), port)) {
                Some(Ok(addrs)) => Ok(addrs.clone()),
                Some(Err(kind)) => Err(io::Error::new(*kind, "simulated DNS failure")),
                None => Err(io::Error::new(io::ErrorKind::NotFound, "unknown host")),
            };
            std::future::ready(res)
        }
    }

    fn dual_stack() -> IpFamilies {
        IpFamilies::DualStack {
            v4: Ipv4DhtEndpoint::default(),
            v6: Ipv6DhtEndpoint::default(),
        }
    }

    fn v4_only() -> IpFamilies {
        IpFamilies::V4Only(Ipv4DhtEndpoint::default())
    }

    fn v6_only() -> IpFamilies {
        IpFamilies::V6Only(Ipv6DhtEndpoint::default())
    }

    #[tokio::test]
    async fn resolves_multi_a_aaaa_unmaps_dedups_and_filters_unroutable() {
        let mut resolver = FakeHostResolver::new();
        let v4_a: SocketAddr = "198.51.100.1:6881".parse().expect("valid");
        let v4_b: SocketAddr = "198.51.100.2:6881".parse().expect("valid");
        let v4_mapped = SocketAddr::V6(SocketAddrV6::new(
            Ipv4Addr::new(198, 51, 100, 1).to_ipv6_mapped(),
            6881,
            0x1234,
            0,
        ));
        let v6_a: SocketAddr = "[2001:db8::1]:6881".parse().expect("valid");
        let v6_a_flow = SocketAddr::V6(SocketAddrV6::new(
            "2001:db8::1".parse::<Ipv6Addr>().expect("valid"),
            6881,
            0xabcd,
            0,
        ));
        let v6_b: SocketAddr = "[2001:db8::2]:6881".parse().expect("valid");

        resolver.insert_ok(
            "router.example",
            6881,
            vec![
                // Unroutable entries must be filtered out.
                "198.51.100.9:0".parse().expect("valid"),
                "0.0.0.0:6881".parse().expect("valid"),
                "[::]:6881".parse().expect("valid"),
                "224.0.0.1:6881".parse().expect("valid"),
                "255.255.255.255:6881".parse().expect("valid"),
                // Usable multi-A/AAAA + duplicates via v4-mapped and flowinfo.
                v4_a,
                v4_mapped,
                v6_a,
                v6_a_flow,
                v4_b,
                v6_b,
            ],
        );

        let nodes = vec![
            BootstrapNode::parse("router.example:6881").expect("valid"),
            // Duplicate literal IPv4 endpoint must not duplicate output or emit a failure.
            BootstrapNode::parse("198.51.100.1:6881").expect("valid"),
        ];

        let outcome = resolve_bootstrap_nodes(&nodes, &dual_stack(), &resolver)
            .await
            .expect("resolution succeeds");
        assert_eq!(
            outcome.v4,
            vec![
                canonicalize_socket_addr(v4_a),
                canonicalize_socket_addr(v4_b),
            ]
        );
        assert_eq!(
            outcome.v6,
            vec![
                canonicalize_socket_addr(v6_a),
                canonicalize_socket_addr(v6_b),
            ]
        );
        assert_eq!(outcome.failures, []);
    }

    #[tokio::test]
    async fn respects_ip_family_filtering_and_allows_single_family_bootstrap_on_dual_stack() {
        let mut resolver = FakeHostResolver::new();
        let v4_addr: SocketAddr = "198.51.100.10:6881".parse().expect("valid");
        let v6_addr: SocketAddr = "[2001:db8::10]:6881".parse().expect("valid");

        resolver.insert_ok("mixed.example", 6881, vec![v4_addr, v6_addr]);
        resolver.insert_ok("v4only.example", 6881, vec![v4_addr]);
        resolver.insert_err("broken.example", 6881, io::ErrorKind::TimedOut);

        let mixed_nodes = vec![BootstrapNode::parse("mixed.example:6881").expect("valid")];

        let only_v4 = resolve_bootstrap_nodes(&mixed_nodes, &v4_only(), &resolver)
            .await
            .expect("v4only succeeds");
        assert_eq!(only_v4.v4, vec![canonicalize_socket_addr(v4_addr)]);
        assert_eq!(only_v4.v6, []);

        let only_v6 = resolve_bootstrap_nodes(&mixed_nodes, &v6_only(), &resolver)
            .await
            .expect("v6only succeeds");
        assert_eq!(only_v6.v4, []);
        assert_eq!(only_v6.v6, vec![canonicalize_socket_addr(v6_addr)]);

        // Dual-stack with IPv4-only bootstrap + one failed node still succeeds.
        let partial_nodes = vec![
            BootstrapNode::parse("v4only.example:6881").expect("valid"),
            BootstrapNode::parse("broken.example:6881").expect("valid"),
        ];
        let partial = resolve_bootstrap_nodes(&partial_nodes, &dual_stack(), &resolver)
            .await
            .expect("dual-stack with IPv4-only bootstrap is Ok");
        assert_eq!(partial.v4, vec![canonicalize_socket_addr(v4_addr)]);
        assert_eq!(partial.v6, []);
        assert_eq!(partial.failures.len(), 1);
        assert_eq!(partial.failures[0].node, "broken.example:6881");
    }

    #[tokio::test]
    async fn all_failed_or_zero_usable_returns_no_bootstrap_addresses_error() {
        let mut resolver = FakeHostResolver::new();
        resolver.insert_err("dns-fail.example", 6881, io::ErrorKind::HostUnreachable);
        resolver.insert_ok(
            "only-unroutable.example",
            6881,
            vec![SocketAddr::V4(SocketAddrV4::new(
                Ipv4Addr::UNSPECIFIED,
                6881,
            ))],
        );
        resolver.insert_ok(
            "v4-only-host.example",
            6881,
            vec!["198.51.100.5:6881".parse().expect("valid")],
        );

        let nodes = vec![
            BootstrapNode::parse("dns-fail.example:6881").expect("valid"),
            BootstrapNode::parse("only-unroutable.example:6881").expect("valid"),
        ];
        let err = resolve_bootstrap_nodes(&nodes, &dual_stack(), &resolver)
            .await
            .expect_err("all failed must return Err");
        match err {
            DhtError::NoBootstrapAddresses { failures } => {
                assert_eq!(failures.len(), 2);
                assert_eq!(failures[0].node, "dns-fail.example:6881");
                assert_eq!(failures[1].node, "only-unroutable.example:6881");
            }
            other => panic!("unexpected error variant: {other:?}"),
        }

        // V6Only with only V4 endpoints resolves zero usable addresses -> Err.
        let v4_nodes = vec![
            BootstrapNode::parse("v4-only-host.example:6881").expect("valid"),
            BootstrapNode::parse("198.51.100.6:6881").expect("valid"),
        ];
        let err_v6 = resolve_bootstrap_nodes(&v4_nodes, &v6_only(), &resolver)
            .await
            .expect_err("v6_only with only v4 addresses must fail");
        assert!(matches!(
            err_v6,
            DhtError::NoBootstrapAddresses { ref failures } if failures.len() == 2
        ));

        // Empty bootstrap list -> Err.
        let empty_err = resolve_bootstrap_nodes(&[], &dual_stack(), &resolver)
            .await
            .expect_err("empty node list must fail");
        assert!(matches!(
            empty_err,
            DhtError::NoBootstrapAddresses { ref failures } if failures.is_empty()
        ));
    }
}
