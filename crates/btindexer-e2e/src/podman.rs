//! Podman 5.x + Netavark orchestration, isolation/socket parsers, and RAII cluster cleanup guard.

use std::fmt::Write as _;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Duration;

use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use tokio::time::Instant;

use crate::error::E2eError;
use crate::topology::{ClusterTopology, PeerRole, RunId};

/// Linux `sockaddr_un.sun_path` limit (108 bytes minus trailing NUL).
pub const MAX_UNIX_SOCKET_PATH_BYTES: usize = 107;

/// Stable tag for the full `btindexer` + `e2e-dht-router` container image.
pub const BTINDEXER_IMAGE_TAG: &str = "localhost/btindexer-e2e-btindexer:local";

/// Stable tag for the slim Debian Trixie runtime base image used in host-binary mode.
pub const BTINDEXER_RUNTIME_BASE_TAG: &str = "localhost/btindexer-e2e-btindexer-base:local";

/// Detected host Podman capabilities from `podman info --format json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PodmanEnv {
    pub network_backend: String,
    pub rootless: bool,
    pub selinux_enabled: bool,
}

/// Bind-mount sharing and mutability mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountMode {
    /// Shared across multiple containers, read-only (`:ro` or `:ro,z` under `SELinux`).
    SharedReadOnly,
    /// Exclusive to one container, read-only (`:ro` or `:ro,Z` under `SELinux`).
    ExclusiveReadOnly,
    /// Exclusive to one container, read-write (`:rw` or `:rw,Z` under `SELinux`).
    ExclusiveReadWrite,
}

/// Host-to-container bind mount specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BindMount<'a> {
    pub host_path: &'a Path,
    pub container_path: &'a str,
    pub mode: MountMode,
}

/// Specification for launching a container via [`build_container_run_args`].
#[derive(Debug, Clone)]
pub struct ContainerRunSpec<'a> {
    pub role: PeerRole,
    pub image: &'a str,
    pub entrypoint: Option<&'a str>,
    pub mounts: &'a [BindMount<'a>],
    pub command_args: &'a [String],
}

/// Explicit host-binary override paths when `BTINDEXER_E2E_HOST_BINS=1`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostBinPaths {
    pub btindexer: PathBuf,
    pub router: PathBuf,
}

/// Transport protocol column parsed from `ss -tuln`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SocketProto {
    Tcp,
    Udp,
}

/// Address family parsed from `ss -tuln` local address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SocketFamily {
    V4,
    V6,
}

/// One listening socket entry parsed from `ss -tuln`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListeningSocket {
    pub proto: SocketProto,
    pub family: SocketFamily,
    pub local_addr: String,
    pub port: u16,
}

/// Generates a random 8-character lowercase hex [`RunId`].
///
/// # Panics
///
/// Never panics; formatting `u32` as `{:08x}` always yields 8 lowercase ASCII hex characters.
#[must_use]
pub fn generate_run_id() -> RunId {
    let val = rand::random::<u32>();
    RunId::parse(&format!("{val:08x}")).expect("8 lowercase hex chars is always valid RunId")
}

/// Parses `podman info --format json` output and verifies Netavark network backend.
///
/// # Errors
///
/// Returns [`E2eError::PodmanUnavailable`] on malformed JSON, missing fields, or non-Netavark backend.
pub fn parse_podman_info_json(raw: &str) -> Result<PodmanEnv, E2eError> {
    let val: serde_json::Value = serde_json::from_str(raw)
        .map_err(|err| E2eError::PodmanUnavailable(format!("invalid podman info JSON: {err}")))?;

    let host = val
        .get("host")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| E2eError::PodmanUnavailable("missing 'host' in podman info".to_owned()))?;

    let network_backend = host
        .get("networkBackend")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            E2eError::PodmanUnavailable("missing 'host.networkBackend' in podman info".to_owned())
        })?;

    if network_backend != "netavark" {
        return Err(E2eError::PodmanUnavailable(format!(
            "Podman networkBackend must be 'netavark', got '{network_backend}'"
        )));
    }

    let security = host
        .get("security")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| {
            E2eError::PodmanUnavailable("missing 'host.security' in podman info".to_owned())
        })?;

    let rootless = security
        .get("rootless")
        .and_then(serde_json::Value::as_bool)
        .ok_or_else(|| {
            E2eError::PodmanUnavailable(
                "missing 'host.security.rootless' in podman info".to_owned(),
            )
        })?;

    let selinux_enabled = security
        .get("selinuxEnabled")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);

    Ok(PodmanEnv {
        network_backend: network_backend.to_owned(),
        rootless,
        selinux_enabled,
    })
}

/// Validates that a host Unix domain socket path fits within Linux's 107-byte `sun_path` limit.
///
/// # Errors
///
/// Returns [`E2eError::UnixSocketPathTooLong`] if `path` exceeds [`MAX_UNIX_SOCKET_PATH_BYTES`] bytes.
pub fn validate_uds_path_len(path: &Path) -> Result<(), E2eError> {
    let len = path.as_os_str().as_encoded_bytes().len();
    if len > MAX_UNIX_SOCKET_PATH_BYTES {
        return Err(E2eError::UnixSocketPathTooLong {
            path: path.display().to_string(),
            len,
            max: MAX_UNIX_SOCKET_PATH_BYTES,
        });
    }
    Ok(())
}

/// Creates a short temporary run directory under `/tmp` (`bti-XXXXXX`) and validates that
/// `<dir>/run/api.sock` fits within [`MAX_UNIX_SOCKET_PATH_BYTES`].
///
/// # Errors
///
/// Returns [`E2eError::Io`] on creation failure or [`E2eError::UnixSocketPathTooLong`] if `/tmp`
/// path somehow exceeds 107 bytes.
pub fn create_short_run_tempdir() -> Result<TempDir, E2eError> {
    let dir = tempfile::Builder::new().prefix("bti-").tempdir_in("/tmp")?;
    validate_uds_path_len(&dir.path().join("run/api.sock"))?;
    Ok(dir)
}

/// Computes the deterministic content-addressed image tag for `Containerfile.peers` targets.
#[must_use]
pub fn peers_image_tag(containerfile_bytes: &[u8], target: &str) -> String {
    let digest: [u8; 32] = Sha256::digest(containerfile_bytes).into();
    let mut short_hex = String::with_capacity(16);
    for byte in &digest[..8] {
        let _ = write!(short_hex, "{byte:02x}");
    }
    format!("localhost/btindexer-e2e-{target}:{short_hex}")
}

/// Parses host-binary override configuration from environment values.
///
/// When `BTINDEXER_E2E_HOST_BINS=1`, BOTH `BTINDEXER_E2E_BTINDEXER_BIN` and
/// `BTINDEXER_E2E_ROUTER_BIN` must be explicitly provided and point to existing files.
///
/// # Errors
///
/// Returns [`E2eError::HostBinaryIncompatible`] if enabled without valid explicit paths.
pub fn parse_host_bins_env(
    enabled: Option<&str>,
    btindexer_bin: Option<&str>,
    router_bin: Option<&str>,
) -> Result<Option<HostBinPaths>, E2eError> {
    if enabled != Some("1") {
        return Ok(None);
    }

    let btindexer_raw = btindexer_bin
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| {
            E2eError::HostBinaryIncompatible(
                "BTINDEXER_E2E_HOST_BINS=1 requires explicit BTINDEXER_E2E_BTINDEXER_BIN"
                    .to_owned(),
            )
        })?;
    let router_raw = router_bin.filter(|s| !s.trim().is_empty()).ok_or_else(|| {
        E2eError::HostBinaryIncompatible(
            "BTINDEXER_E2E_HOST_BINS=1 requires explicit BTINDEXER_E2E_ROUTER_BIN".to_owned(),
        )
    })?;

    let btindexer = PathBuf::from(btindexer_raw);
    let router = PathBuf::from(router_raw);

    if !btindexer.is_file() {
        return Err(E2eError::HostBinaryIncompatible(format!(
            "BTINDEXER_E2E_BTINDEXER_BIN '{}' does not exist or is not a file",
            btindexer.display()
        )));
    }
    if !router.is_file() {
        return Err(E2eError::HostBinaryIncompatible(format!(
            "BTINDEXER_E2E_ROUTER_BIN '{}' does not exist or is not a file",
            router.display()
        )));
    }

    Ok(Some(HostBinPaths { btindexer, router }))
}

/// Reads host-binary override settings from the current process environment.
///
/// # Errors
///
/// Returns [`E2eError::HostBinaryIncompatible`] if `BTINDEXER_E2E_HOST_BINS=1` with missing/invalid paths.
pub fn host_bins_from_env() -> Result<Option<HostBinPaths>, E2eError> {
    let enabled = std::env::var("BTINDEXER_E2E_HOST_BINS").ok();
    let btindexer_bin = std::env::var("BTINDEXER_E2E_BTINDEXER_BIN").ok();
    let router_bin = std::env::var("BTINDEXER_E2E_ROUTER_BIN").ok();
    parse_host_bins_env(
        enabled.as_deref(),
        btindexer_bin.as_deref(),
        router_bin.as_deref(),
    )
}

/// Builds `podman network create` arguments for an isolated `--internal --ipv6` dual-stack network.
#[must_use]
pub fn build_network_create_args(
    network_name: &str,
    run_id: &RunId,
    topo: &ClusterTopology,
) -> Vec<String> {
    vec![
        "network".to_owned(),
        "create".to_owned(),
        "--internal".to_owned(),
        "--ipv6".to_owned(),
        "--subnet".to_owned(),
        topo.v4_subnet().to_string(),
        "--gateway".to_owned(),
        topo.v4_gateway().to_string(),
        "--ip-range".to_owned(),
        topo.v4_ip_range().to_string(),
        "--subnet".to_owned(),
        topo.v6_subnet().to_string(),
        "--gateway".to_owned(),
        topo.v6_gateway().to_string(),
        "--label".to_owned(),
        "btindexer.e2e=true".to_owned(),
        "--label".to_owned(),
        format!("btindexer.e2e.run={run_id}"),
        network_name.to_owned(),
    ]
}

/// Formats a `-v` bind-mount argument applying `SELinux` `:z` / `:Z` iff `env.selinux_enabled`.
#[must_use]
pub fn format_bind_mount(env: &PodmanEnv, mount: &BindMount<'_>) -> String {
    let rw_flag = match mount.mode {
        MountMode::SharedReadOnly | MountMode::ExclusiveReadOnly => "ro",
        MountMode::ExclusiveReadWrite => "rw",
    };
    let selinux_suffix = if env.selinux_enabled {
        match mount.mode {
            MountMode::SharedReadOnly => ",z",
            MountMode::ExclusiveReadOnly | MountMode::ExclusiveReadWrite => ",Z",
        }
    } else {
        ""
    };
    format!(
        "{}:{}:{rw_flag}{selinux_suffix}",
        mount.host_path.display(),
        mount.container_path
    )
}

/// Builds `podman run -d` arguments enforcing privilege minimization, static IPs, and zero host ports.
#[must_use]
pub fn build_container_run_args(
    env: &PodmanEnv,
    run_id: &RunId,
    network_name: &str,
    topo: &ClusterTopology,
    spec: &ContainerRunSpec<'_>,
) -> Vec<String> {
    let peer = topo.peer(spec.role);
    let mut args = vec![
        "run".to_owned(),
        "-d".to_owned(),
        "--name".to_owned(),
        spec.role.container_name(run_id),
        "--hostname".to_owned(),
        spec.role.slug().to_owned(),
        "--network".to_owned(),
        network_name.to_owned(),
        "--ip".to_owned(),
        peer.ipv4().to_string(),
        "--ip6".to_owned(),
        peer.ipv6().to_string(),
        "--cap-drop=ALL".to_owned(),
        "--security-opt=no-new-privileges:true".to_owned(),
    ];

    if env.rootless {
        args.push("--userns=keep-id".to_owned());
    }

    args.extend([
        "--label".to_owned(),
        "btindexer.e2e=true".to_owned(),
        "--label".to_owned(),
        format!("btindexer.e2e.run={run_id}"),
        "--label".to_owned(),
        format!("btindexer.e2e.role={}", spec.role.slug()),
    ]);

    if spec.role == PeerRole::TransmissionV1 {
        let router = topo.peer(PeerRole::DhtRouter);
        args.extend([
            "--add-host".to_owned(),
            format!("dht.transmissionbt.com:{}", router.ipv4()),
            "--add-host".to_owned(),
            format!("dht.transmissionbt.com:{}", router.ipv6()),
        ]);
    }

    for mount in spec.mounts {
        args.push("-v".to_owned());
        args.push(format_bind_mount(env, mount));
    }

    if let Some(ep) = spec.entrypoint {
        args.push("--entrypoint".to_owned());
        args.push(ep.to_owned());
    }

    args.push(spec.image.to_owned());
    args.extend(spec.command_args.iter().cloned());
    args
}

/// Builds `podman build` arguments with explicit `Containerfile`, `.containerignore`, and target.
#[must_use]
pub fn build_image_args(
    tag: &str,
    target: &str,
    containerfile: &Path,
    ignorefile: &Path,
    context_dir: &Path,
    build_args: &[(&str, &str)],
) -> Vec<String> {
    let mut args = vec![
        "build".to_owned(),
        "-t".to_owned(),
        tag.to_owned(),
        "--target".to_owned(),
        target.to_owned(),
        "-f".to_owned(),
        containerfile.display().to_string(),
        "--ignorefile".to_owned(),
        ignorefile.display().to_string(),
    ];
    for &(k, v) in build_args {
        args.push("--build-arg".to_owned());
        args.push(format!("{k}={v}"));
    }
    args.push(context_dir.display().to_string());
    args
}

/// Verifies that both IPv4 and IPv6 default route outputs are empty.
///
/// # Errors
///
/// Returns [`E2eError::NetworkNotIsolated`] if either default route output is non-empty.
pub fn parse_default_routes_empty(v4_routes: &str, v6_routes: &str) -> Result<(), E2eError> {
    let v4_trimmed = v4_routes.trim();
    let v6_trimmed = v6_routes.trim();
    if !v4_trimmed.is_empty() || !v6_trimmed.is_empty() {
        return Err(E2eError::NetworkNotIsolated(format!(
            "container has non-empty default route(s): ipv4='{v4_trimmed}', ipv6='{v6_trimmed}'"
        )));
    }
    Ok(())
}

/// Parses `ss -tuln` output into structured [`ListeningSocket`] records.
///
/// # Errors
///
/// Returns [`E2eError::PeerMisconfigured`] if a socket line cannot be parsed cleanly.
pub fn parse_ss_tuln(output: &str) -> Result<Vec<ListeningSocket>, E2eError> {
    let mut sockets = Vec::new();
    for raw_line in output.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with("Netid") || line.starts_with("State") {
            continue;
        }
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() < 5 {
            return Err(E2eError::PeerMisconfigured(format!(
                "unexpected ss -tuln row: '{line}'"
            )));
        }
        let proto = match cols[0] {
            "tcp" => SocketProto::Tcp,
            "udp" => SocketProto::Udp,
            other => {
                return Err(E2eError::PeerMisconfigured(format!(
                    "unexpected protocol '{other}' in ss -tuln row: '{line}'"
                )));
            }
        };

        let local_col = cols[4];
        let (addr_part, port_str) = local_col.rsplit_once(':').ok_or_else(|| {
            E2eError::PeerMisconfigured(format!(
                "missing port separator in ss -tuln local address '{local_col}'"
            ))
        })?;
        let port: u16 = port_str.parse().map_err(|err| {
            E2eError::PeerMisconfigured(format!(
                "invalid port '{port_str}' in ss -tuln row '{line}': {err}"
            ))
        })?;

        let family = classify_ss_local_family(addr_part);

        sockets.push(ListeningSocket {
            proto,
            family,
            local_addr: addr_part.to_owned(),
            port,
        });
    }
    Ok(sockets)
}

fn strip_ss_addr_brackets_and_scope(addr_part: &str) -> &str {
    let unbracketed = addr_part
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(addr_part);
    unbracketed.split('%').next().unwrap_or(unbracketed)
}

fn classify_ss_local_family(addr_part: &str) -> SocketFamily {
    let stripped = strip_ss_addr_brackets_and_scope(addr_part);
    if let Ok(v6) = stripped.parse::<std::net::Ipv6Addr>() {
        return if v6.to_ipv4_mapped().is_some() {
            SocketFamily::V4
        } else {
            SocketFamily::V6
        };
    }
    if stripped.parse::<std::net::Ipv4Addr>().is_ok() || stripped == "*" {
        return SocketFamily::V4;
    }
    if addr_part.starts_with('[') || addr_part.contains(':') {
        SocketFamily::V6
    } else {
        SocketFamily::V4
    }
}

fn is_wildcard_or_unspecified_addr(addr_part: &str) -> bool {
    let stripped = strip_ss_addr_brackets_and_scope(addr_part);
    if stripped == "*" || stripped == "::" {
        return true;
    }
    if let Ok(v6) = stripped.parse::<std::net::Ipv6Addr>() {
        return v6.is_unspecified();
    }
    if let Ok(v4) = stripped.parse::<std::net::Ipv4Addr>() {
        return v4.is_unspecified();
    }
    false
}

/// Verifies `qbt-utp` has zero TCP sockets and at least one UDP socket on `port`.
///
/// # Errors
///
/// Returns [`E2eError::PeerMisconfigured`] if any TCP socket listens on `port` or no UDP socket does.
pub fn verify_utp_only_sockets(sockets: &[ListeningSocket], port: u16) -> Result<(), E2eError> {
    if sockets
        .iter()
        .any(|s| s.port == port && s.proto == SocketProto::Tcp)
    {
        return Err(E2eError::PeerMisconfigured(format!(
            "uTP-only peer unexpectedly listening on TCP port {port}"
        )));
    }
    if !sockets
        .iter()
        .any(|s| s.port == port && s.proto == SocketProto::Udp)
    {
        return Err(E2eError::PeerMisconfigured(format!(
            "uTP-only peer has no listening UDP socket on port {port}"
        )));
    }
    Ok(())
}

/// Verifies `qbt-v6` has zero IPv4 (including IPv4-mapped IPv6) or wildcard sockets and at
/// least one specific IPv6 socket on `port`.
///
/// # Errors
///
/// Returns [`E2eError::PeerMisconfigured`] if any IPv4 or wildcard socket listens on `port`, or
/// if no IPv6 socket does.
pub fn verify_ipv6_only_sockets(sockets: &[ListeningSocket], port: u16) -> Result<(), E2eError> {
    if let Some(bad) = sockets.iter().find(|s| {
        s.port == port
            && (s.family == SocketFamily::V4 || is_wildcard_or_unspecified_addr(&s.local_addr))
    }) {
        return Err(E2eError::PeerMisconfigured(format!(
            "IPv6-only peer unexpectedly listening on IPv4 or wildcard address '{}' port {port}",
            bad.local_addr
        )));
    }
    if !sockets
        .iter()
        .any(|s| s.port == port && s.family == SocketFamily::V6)
    {
        return Err(E2eError::PeerMisconfigured(format!(
            "IPv6-only peer has no listening IPv6 socket on port {port}"
        )));
    }
    Ok(())
}

/// Async bounded readiness/convergence poll helper.
///
/// Calls `probe` repeatedly every `interval` (each probe bounded by the remaining deadline) until
/// it returns `Ok(Some(value))`, propagates any fatal `Err(e)`, or returns [`E2eError::Timeout`]
/// once `timeout` elapses.
///
/// # Errors
///
/// Returns [`E2eError::Timeout`] if the deadline expires before `Ok(Some(_))`, or any fatal
/// [`E2eError`] returned by `probe`.
pub async fn wait_for<F, Fut, T>(
    label: &str,
    timeout: Duration,
    interval: Duration,
    mut probe: F,
) -> Result<T, E2eError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Option<T>, E2eError>>,
{
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(E2eError::Timeout(label.to_owned()));
        }
        let step = tokio::time::timeout(remaining, probe())
            .await
            .map_err(|_| E2eError::Timeout(label.to_owned()))??;
        if let Some(value) = step {
            return Ok(value);
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(E2eError::Timeout(label.to_owned()));
        }
        tokio::time::sleep(interval.min(deadline.saturating_duration_since(now))).await;
    }
}

/// Thin typed wrapper around the `podman` CLI (strictly `Command::new("podman").args(...)`).
#[derive(Debug, Clone)]
pub struct PodmanCli {
    env: PodmanEnv,
}

impl PodmanCli {
    /// Runs `podman --version` and `podman info --format json`, verifying Netavark support.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::PodmanUnavailable`] if `podman` is missing, errors, or uses non-Netavark networking.
    pub fn preflight() -> Result<Self, E2eError> {
        let ver_out = Command::new("podman")
            .arg("--version")
            .output()
            .map_err(|err| E2eError::PodmanUnavailable(format!("failed to run podman: {err}")))?;
        if !ver_out.status.success() {
            return Err(E2eError::PodmanUnavailable(format!(
                "podman --version failed: {}",
                String::from_utf8_lossy(&ver_out.stderr)
            )));
        }

        let info_out = Command::new("podman")
            .args(["info", "--format", "json"])
            .output()
            .map_err(|err| {
                E2eError::PodmanUnavailable(format!("failed to run podman info: {err}"))
            })?;
        if !info_out.status.success() {
            return Err(E2eError::PodmanUnavailable(format!(
                "podman info failed: {}",
                String::from_utf8_lossy(&info_out.stderr)
            )));
        }
        let info_json = String::from_utf8_lossy(&info_out.stdout);
        let env = parse_podman_info_json(&info_json)?;
        Ok(Self { env })
    }

    /// Constructs a [`PodmanCli`] from an explicit [`PodmanEnv`] (primarily for tests).
    #[must_use]
    pub const fn from_env(env: PodmanEnv) -> Self {
        Self { env }
    }

    /// Detected host Podman environment.
    #[must_use]
    pub const fn env(&self) -> &PodmanEnv {
        &self.env
    }

    /// Executes `podman <args...>` and returns `stdout` on success.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::CommandFailed`] if spawning fails or exit code is non-zero.
    pub fn run(&self, args: &[String]) -> Result<String, E2eError> {
        let out = run_podman_raw(args)?;
        ensure_output_ok("podman", args, &out)
    }

    /// Executes `podman exec <container> <cmd_args...>` and returns `stdout`.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::CommandFailed`] on spawn or non-zero exit failure.
    pub fn exec(&self, container: &str, cmd_args: &[&str]) -> Result<String, E2eError> {
        let mut args = Vec::with_capacity(2 + cmd_args.len());
        args.push("exec".to_owned());
        args.push(container.to_owned());
        args.extend(cmd_args.iter().map(|s| (*s).to_owned()));
        self.run(&args)
    }

    /// Creates the isolated `--internal --ipv6` Podman network.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::CommandFailed`] if `podman network create` fails.
    pub fn create_network(
        &self,
        network_name: &str,
        run_id: &RunId,
        topo: &ClusterTopology,
    ) -> Result<(), E2eError> {
        let args = build_network_create_args(network_name, run_id, topo);
        let _ = self.run(&args)?;
        Ok(())
    }

    /// Starts a detached container and returns its container name.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::CommandFailed`] if `podman run` fails.
    pub fn run_detached(
        &self,
        run_id: &RunId,
        network_name: &str,
        topo: &ClusterTopology,
        spec: &ContainerRunSpec<'_>,
    ) -> Result<String, E2eError> {
        let args = build_container_run_args(&self.env, run_id, network_name, topo, spec);
        let _ = self.run(&args)?;
        Ok(spec.role.container_name(run_id))
    }

    /// Returns `true` if `image` already exists in local Podman storage.
    #[must_use]
    pub fn image_exists(&self, image: &str) -> bool {
        let args = vec!["image".to_owned(), "exists".to_owned(), image.to_owned()];
        run_podman_raw(&args).is_ok_and(|out| out.status.success())
    }

    /// Builds a container image via `podman build`.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::CommandFailed`] if `podman build` exits non-zero.
    pub fn build_image(
        &self,
        tag: &str,
        target: &str,
        containerfile: &Path,
        ignorefile: &Path,
        context_dir: &Path,
        build_args: &[(&str, &str)],
    ) -> Result<(), E2eError> {
        let args = build_image_args(
            tag,
            target,
            containerfile,
            ignorefile,
            context_dir,
            build_args,
        );
        let _ = self.run(&args)?;
        Ok(())
    }

    /// Ensures a peer target image from `Containerfile.peers` is built (reusing cached content-hash tag).
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::Io`] or [`E2eError::CommandFailed`].
    pub fn ensure_peers_image(
        &self,
        target: &str,
        containerfile: &Path,
        ignorefile: &Path,
        context_dir: &Path,
    ) -> Result<String, E2eError> {
        let bytes = std::fs::read(containerfile)?;
        let tag = peers_image_tag(&bytes, target);
        if !self.image_exists(&tag) {
            self.build_image(&tag, target, containerfile, ignorefile, context_dir, &[])?;
        }
        Ok(tag)
    }

    /// Smoke-checks explicit host binaries inside `runtime_base_image` via `--version`.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::HostBinaryIncompatible`] if either binary fails to execute inside the container.
    pub fn smoke_check_host_bins(
        &self,
        runtime_base_image: &str,
        bins: &HostBinPaths,
    ) -> Result<(), E2eError> {
        for (host_path, container_bin) in [
            (&bins.btindexer, "/usr/local/bin/btindexer"),
            (&bins.router, "/usr/local/bin/e2e-dht-router"),
        ] {
            let mount = format_bind_mount(
                &self.env,
                &BindMount {
                    host_path,
                    container_path: container_bin,
                    mode: MountMode::SharedReadOnly,
                },
            );
            let mut args = vec![
                "run".to_owned(),
                "--rm".to_owned(),
                "--network=none".to_owned(),
                "--cap-drop=ALL".to_owned(),
                "--security-opt=no-new-privileges:true".to_owned(),
            ];
            if self.env.rootless {
                args.push("--userns=keep-id".to_owned());
            }
            args.extend([
                "-v".to_owned(),
                mount,
                runtime_base_image.to_owned(),
                container_bin.to_owned(),
                "--version".to_owned(),
            ]);
            let out = run_podman_raw(&args).map_err(|err| {
                E2eError::HostBinaryIncompatible(format!(
                    "failed running host binary smoke check for {container_bin}: {err}"
                ))
            })?;
            if !out.status.success() {
                return Err(E2eError::HostBinaryIncompatible(format!(
                    "host binary '{}' failed inside {runtime_base_image} (consider omitting BTINDEXER_E2E_HOST_BINS=1 to use container build): {}",
                    host_path.display(),
                    String::from_utf8_lossy(&out.stderr)
                )));
            }
        }
        Ok(())
    }

    /// Verifies inside `container` that both IPv4 and IPv6 default routes are empty.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::NetworkNotIsolated`] if any default route exists or [`E2eError::CommandFailed`]
    /// if `ip route` fails.
    pub fn verify_network_isolated(&self, container: &str) -> Result<(), E2eError> {
        let v4 = self.exec(container, &["ip", "route", "show", "default"])?;
        let v6 = self.exec(container, &["ip", "-6", "route", "show", "default"])?;
        parse_default_routes_empty(&v4, &v6)
    }

    /// Inspects `container`'s exit code via `podman inspect --format '{{.State.ExitCode}}'`.
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::CommandFailed`] if `podman inspect` fails or returns non-integer output.
    pub fn inspect_exit_code(&self, container: &str) -> Result<i32, E2eError> {
        let args = vec![
            "inspect".to_owned(),
            "--format".to_owned(),
            "{{.State.ExitCode}}".to_owned(),
            container.to_owned(),
        ];
        let out = self.run(&args)?;
        out.trim()
            .parse::<i32>()
            .map_err(|err| E2eError::CommandFailed {
                cmd: format!("podman {}", args.join(" ")),
                status: Some(0),
                stderr: format!("unexpected ExitCode '{out}': {err}"),
            })
    }

    /// Stops `container` with `SIGKILL` timeout `grace_secs` (`podman stop -t <grace_secs>`).
    ///
    /// # Errors
    ///
    /// Returns [`E2eError::CommandFailed`] if `podman stop` fails.
    pub fn stop_container(&self, container: &str, grace_secs: u64) -> Result<(), E2eError> {
        let args = vec![
            "stop".to_owned(),
            "-t".to_owned(),
            grace_secs.to_string(),
            container.to_owned(),
        ];
        let _ = self.run(&args)?;
        Ok(())
    }
}

/// RAII cleanup guard ensuring containers and networks labeled `btindexer.e2e.run=<run_id>`
/// are removed on normal completion, early error, `Ctrl-C`, or panic unwind.
pub struct PodmanClusterGuard {
    podman: PodmanCli,
    run_id: RunId,
    network_name: String,
    containers: Vec<String>,
    cleaned: bool,
}

impl PodmanClusterGuard {
    /// Creates a guard for `run_id` and `network_name`.
    #[must_use]
    pub const fn new(podman: PodmanCli, run_id: RunId, network_name: String) -> Self {
        Self {
            podman,
            run_id,
            network_name,
            containers: Vec::new(),
            cleaned: false,
        }
    }

    /// Returns the underlying [`PodmanCli`].
    #[must_use]
    pub const fn podman(&self) -> &PodmanCli {
        &self.podman
    }

    /// Returns the run's validated [`RunId`].
    #[must_use]
    pub const fn run_id(&self) -> &RunId {
        &self.run_id
    }

    /// Returns the isolated network name.
    #[must_use]
    pub fn network_name(&self) -> &str {
        &self.network_name
    }

    /// Registers a launched container name for log-dumping on failure.
    pub fn register_container(&mut self, container_name: String) {
        self.containers.push(container_name);
    }

    /// Dumps the last `tail_lines` lines of logs for every registered container to `stderr`.
    pub fn dump_logs(&self, tail_lines: usize) {
        for container in &self.containers {
            let args = vec![
                "logs".to_owned(),
                "--tail".to_owned(),
                tail_lines.to_string(),
                container.clone(),
            ];
            if let Ok(out) = run_podman_raw(&args) {
                eprintln!(
                    "=== podman logs --tail {tail_lines} {container} ===\n{}{}",
                    String::from_utf8_lossy(&out.stdout),
                    String::from_utf8_lossy(&out.stderr),
                );
            }
        }
    }

    /// Idempotently removes all containers and networks carrying `label=btindexer.e2e.run=<run_id>`.
    pub fn cleanup(&mut self) {
        if self.cleaned {
            return;
        }
        self.cleaned = true;

        let label_filter = format!("label=btindexer.e2e.run={}", self.run_id);

        if let Ok(out) = run_podman_raw(&[
            "ps".to_owned(),
            "-aq".to_owned(),
            "--filter".to_owned(),
            label_filter.clone(),
        ]) {
            let ids: Vec<String> = String::from_utf8_lossy(&out.stdout)
                .split_whitespace()
                .map(ToOwned::to_owned)
                .collect();
            if !ids.is_empty() {
                let mut rm_args = vec!["rm".to_owned(), "-f".to_owned(), "--ignore".to_owned()];
                rm_args.extend(ids);
                let _ = run_podman_raw(&rm_args);
            }
        }

        if !self.containers.is_empty() {
            let mut rm_args = vec!["rm".to_owned(), "-f".to_owned(), "--ignore".to_owned()];
            rm_args.extend(self.containers.iter().cloned());
            let _ = run_podman_raw(&rm_args);
        }

        if let Ok(out) = run_podman_raw(&[
            "network".to_owned(),
            "ls".to_owned(),
            "-q".to_owned(),
            "--filter".to_owned(),
            label_filter,
        ]) {
            let nets: Vec<String> = String::from_utf8_lossy(&out.stdout)
                .split_whitespace()
                .map(ToOwned::to_owned)
                .collect();
            if !nets.is_empty() {
                let mut rm_args = vec!["network".to_owned(), "rm".to_owned(), "-f".to_owned()];
                rm_args.extend(nets);
                let _ = run_podman_raw(&rm_args);
            }
        }

        let _ = run_podman_raw(&[
            "network".to_owned(),
            "rm".to_owned(),
            "-f".to_owned(),
            self.network_name.clone(),
        ]);
    }
}

impl Drop for PodmanClusterGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.dump_logs(200);
        }
        self.cleanup();
    }
}

fn run_podman_raw(args: &[String]) -> Result<Output, E2eError> {
    Command::new("podman")
        .args(args)
        .output()
        .map_err(|err| E2eError::CommandFailed {
            cmd: format!("podman {}", args.join(" ")),
            status: None,
            stderr: err.to_string(),
        })
}

fn ensure_output_ok(bin: &str, args: &[String], out: &Output) -> Result<String, E2eError> {
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        Err(E2eError::CommandFailed {
            cmd: format!("{bin} {}", args.join(" ")),
            status: out.status.code(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn podman_info_json_parser_handles_netavark_cni_rootless_and_selinux() {
        let rootless_no_selinux = r#"{
            "host": {
                "networkBackend": "netavark",
                "security": {
                    "rootless": true,
                    "selinuxEnabled": false
                }
            }
        }"#;
        assert_eq!(
            parse_podman_info_json(rootless_no_selinux).unwrap(),
            PodmanEnv {
                network_backend: "netavark".to_owned(),
                rootless: true,
                selinux_enabled: false,
            }
        );

        let rootful_selinux = r#"{
            "host": {
                "networkBackend": "netavark",
                "security": {
                    "rootless": false,
                    "selinuxEnabled": true
                }
            }
        }"#;
        assert_eq!(
            parse_podman_info_json(rootful_selinux).unwrap(),
            PodmanEnv {
                network_backend: "netavark".to_owned(),
                rootless: false,
                selinux_enabled: true,
            }
        );

        let cni = r#"{
            "host": {
                "networkBackend": "cni",
                "security": {
                    "rootless": true,
                    "selinuxEnabled": false
                }
            }
        }"#;
        assert!(matches!(
            parse_podman_info_json(cni),
            Err(E2eError::PodmanUnavailable(_))
        ));
    }

    #[test]
    fn podman_cli_arg_builders_enforce_isolation_rootless_selinux_and_add_host() {
        let topo = ClusterTopology::default_topology();
        let run_id = RunId::parse("deadbeef").unwrap();

        let net_args = build_network_create_args("bti-net-deadbeef", &run_id, &topo);
        assert!(net_args.contains(&"--internal".to_owned()));
        assert!(net_args.contains(&"--ipv6".to_owned()));
        assert!(net_args.contains(&"--ip-range".to_owned()));
        assert!(net_args.contains(&"203.114.200.0/24".to_owned()));
        assert!(net_args.contains(&"2001:db9::/40".to_owned()));
        assert!(net_args.contains(&"btindexer.e2e.run=deadbeef".to_owned()));

        let rootless_plain = PodmanEnv {
            network_backend: "netavark".to_owned(),
            rootless: true,
            selinux_enabled: false,
        };
        let rootful_selinux = PodmanEnv {
            network_backend: "netavark".to_owned(),
            rootless: false,
            selinux_enabled: true,
        };

        let mounts = [
            BindMount {
                host_path: Path::new("/tmp/bti-1/payloads"),
                container_path: "/payloads",
                mode: MountMode::SharedReadOnly,
            },
            BindMount {
                host_path: Path::new("/tmp/bti-1/tx-cfg"),
                container_path: "/config",
                mode: MountMode::ExclusiveReadWrite,
            },
        ];

        let tx_cmd = vec!["--foreground".to_owned()];
        let tx_args = build_container_run_args(
            &rootless_plain,
            &run_id,
            "bti-net-deadbeef",
            &topo,
            &ContainerRunSpec {
                role: PeerRole::TransmissionV1,
                image: "localhost/btindexer-e2e-transmission:abc",
                entrypoint: None,
                mounts: &mounts,
                command_args: &tx_cmd,
            },
        );
        assert!(tx_args.contains(&"--cap-drop=ALL".to_owned()));
        assert!(tx_args.contains(&"--security-opt=no-new-privileges:true".to_owned()));
        assert!(tx_args.contains(&"--userns=keep-id".to_owned()));
        assert!(!tx_args.iter().any(|a| a == "-p" || a == "--publish"));
        assert!(tx_args.contains(&"dht.transmissionbt.com:203.114.1.10".to_owned()));
        assert!(tx_args.contains(&"dht.transmissionbt.com:2001:db9:1::10".to_owned()));
        assert!(tx_args.contains(&"/tmp/bti-1/payloads:/payloads:ro".to_owned()));
        assert!(tx_args.contains(&"/tmp/bti-1/tx-cfg:/config:rw".to_owned()));
        assert!(
            !tx_args
                .iter()
                .any(|a| a.ends_with(",z") || a.ends_with(",Z"))
        );

        let qbt_args = build_container_run_args(
            &rootful_selinux,
            &run_id,
            "bti-net-deadbeef",
            &topo,
            &ContainerRunSpec {
                role: PeerRole::QbtDual,
                image: "localhost/btindexer-e2e-qbittorrent:abc",
                entrypoint: None,
                mounts: &mounts,
                command_args: &[],
            },
        );
        assert!(!qbt_args.contains(&"--userns=keep-id".to_owned()));
        assert!(!qbt_args.iter().any(|a| a.contains("--add-host")));
        assert!(qbt_args.contains(&"/tmp/bti-1/payloads:/payloads:ro,z".to_owned()));
        assert!(qbt_args.contains(&"/tmp/bti-1/tx-cfg:/config:rw,Z".to_owned()));

        let router_args = build_container_run_args(
            &rootless_plain,
            &run_id,
            "bti-net-deadbeef",
            &topo,
            &ContainerRunSpec {
                role: PeerRole::DhtRouter,
                image: BTINDEXER_IMAGE_TAG,
                entrypoint: Some("/usr/local/bin/e2e-dht-router"),
                mounts: &[],
                command_args: &[],
            },
        );
        assert!(
            router_args
                .windows(2)
                .any(|w| w == ["--entrypoint", "/usr/local/bin/e2e-dht-router"])
        );
    }

    #[test]
    fn route_isolation_and_ss_tuln_parsers_enforce_strict_invariants() {
        assert!(parse_default_routes_empty("", "  \n ").is_ok());
        assert!(matches!(
            parse_default_routes_empty("default via 10.0.2.2 dev eth0\n", ""),
            Err(E2eError::NetworkNotIsolated(_))
        ));
        assert!(matches!(
            parse_default_routes_empty("", "default via fe80::1 dev eth0\n"),
            Err(E2eError::NetworkNotIsolated(_))
        ));

        // Valid uTP-only ss -tuln output (UDP 6881 + WebUI TCP 8080, zero TCP 6881).
        let utp_ok = "\
Netid  State   Recv-Q  Send-Q   Local Address:Port   Peer Address:Port  Process
udp    UNCONN  0       0        203.114.4.10:6881    0.0.0.0:*
udp    UNCONN  0       0        [2001:db9:4::10]:6881 [::]:*
tcp    LISTEN  0       128      127.0.0.1:8080       0.0.0.0:*
";
        let utp_sockets = parse_ss_tuln(utp_ok).unwrap();
        assert_eq!(utp_sockets.len(), 3);
        verify_utp_only_sockets(&utp_sockets, 6881).unwrap();

        // uTP-only with TCP 6881 must fail fast.
        let utp_bad = "\
Netid  State   Recv-Q  Send-Q   Local Address:Port   Peer Address:Port
udp    UNCONN  0       0        203.114.4.10:6881    0.0.0.0:*
tcp    LISTEN  0       128      203.114.4.10:6881    0.0.0.0:*
";
        assert!(matches!(
            verify_utp_only_sockets(&parse_ss_tuln(utp_bad).unwrap(), 6881),
            Err(E2eError::PeerMisconfigured(_))
        ));

        // Valid IPv6-only ss -tuln output (only [2001:db9:5::10]:6881 on port 6881).
        let v6_ok = "\
Netid  State   Recv-Q  Send-Q   Local Address:Port      Peer Address:Port
tcp    LISTEN  0       128      [2001:db9:5::10]:6881   [::]:*
udp    UNCONN  0       0        [2001:db9:5::10]:6881   [::]:*
tcp    LISTEN  0       128      127.0.0.1:8080          0.0.0.0:*
";
        verify_ipv6_only_sockets(&parse_ss_tuln(v6_ok).unwrap(), 6881).unwrap();

        // IPv6-only with IPv4 or wildcard *:6881 must fail fast.
        let v6_bad = "\
Netid  State   Recv-Q  Send-Q   Local Address:Port      Peer Address:Port
tcp    LISTEN  0       128      *:6881                  *:*
udp    UNCONN  0       0        [2001:db9:5::10]:6881   [::]:*
";
        assert!(matches!(
            verify_ipv6_only_sockets(&parse_ss_tuln(v6_bad).unwrap(), 6881),
            Err(E2eError::PeerMisconfigured(_))
        ));

        // IPv6-only with IPv4-mapped IPv6 [::ffff:203.114.199.5]:6881 must fail fast.
        let v6_bad_mapped = "\
Netid  State   Recv-Q  Send-Q   Local Address:Port                Peer Address:Port
tcp    LISTEN  0       128      [::ffff:203.114.199.5]:6881       [::]:*
udp    UNCONN  0       0        [2001:db9:5::10]:6881             [::]:*
";
        assert!(matches!(
            verify_ipv6_only_sockets(&parse_ss_tuln(v6_bad_mapped).unwrap(), 6881),
            Err(E2eError::PeerMisconfigured(_))
        ));

        // IPv6-only with wildcard [::]:6881 must fail fast.
        let v6_bad_wildcard = "\
Netid  State   Recv-Q  Send-Q   Local Address:Port      Peer Address:Port
tcp    LISTEN  0       128      [::]:6881               [::]:*
udp    UNCONN  0       0        [2001:db9:5::10]:6881   [::]:*
";
        assert!(matches!(
            verify_ipv6_only_sockets(&parse_ss_tuln(v6_bad_wildcard).unwrap(), 6881),
            Err(E2eError::PeerMisconfigured(_))
        ));
    }

    #[test]
    fn uds_path_length_boundary_host_bins_and_short_tempdir() {
        let exact_107 = PathBuf::from(format!("/{}", "a".repeat(MAX_UNIX_SOCKET_PATH_BYTES - 1)));
        assert_eq!(exact_107.as_os_str().len(), 107);
        assert!(validate_uds_path_len(&exact_107).is_ok());

        let over_108 = PathBuf::from(format!("/{}", "a".repeat(MAX_UNIX_SOCKET_PATH_BYTES)));
        assert_eq!(over_108.as_os_str().len(), 108);
        assert!(matches!(
            validate_uds_path_len(&over_108),
            Err(E2eError::UnixSocketPathTooLong {
                len: 108,
                max: 107,
                ..
            })
        ));

        let dir = create_short_run_tempdir().unwrap();
        assert!(dir.path().join("run/api.sock").as_os_str().len() <= MAX_UNIX_SOCKET_PATH_BYTES);

        assert_eq!(parse_host_bins_env(None, None, None).unwrap(), None);
        assert!(matches!(
            parse_host_bins_env(Some("1"), None, Some("/tmp/router")),
            Err(E2eError::HostBinaryIncompatible(_))
        ));
        assert!(matches!(
            parse_host_bins_env(
                Some("1"),
                Some("/nonexistent/btindexer"),
                Some("/nonexistent/router")
            ),
            Err(E2eError::HostBinaryIncompatible(_))
        ));

        let tag_a = peers_image_tag(b"FROM debian:trixie-slim\n", "qbittorrent");
        let tag_b = peers_image_tag(b"FROM debian:trixie-slim\n", "qbittorrent");
        let tag_c = peers_image_tag(b"FROM debian:bookworm-slim\n", "qbittorrent");
        assert_eq!(tag_a, tag_b);
        assert_ne!(tag_a, tag_c);
        assert!(tag_a.starts_with("localhost/btindexer-e2e-qbittorrent:"));
    }

    #[tokio::test]
    async fn wait_for_handles_retry_success_fatal_error_and_timeout() {
        let attempts = AtomicUsize::new(0);
        let value = wait_for(
            "eventual value",
            Duration::from_millis(250),
            Duration::from_millis(5),
            || {
                let n = attempts.fetch_add(1, Ordering::Relaxed);
                async move { if n < 2 { Ok(None) } else { Ok(Some(42_u32)) } }
            },
        )
        .await
        .unwrap();
        assert_eq!(value, 42);

        let err = wait_for::<_, _, ()>(
            "never ready",
            Duration::from_millis(30),
            Duration::from_millis(5),
            || async { Ok(None) },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, E2eError::Timeout(msg) if msg == "never ready"));

        let fatal = wait_for::<_, _, ()>(
            "fatal probe",
            Duration::from_secs(1),
            Duration::from_millis(5),
            || async { Err(E2eError::PeerMisconfigured("bad socket".to_owned())) },
        )
        .await
        .unwrap_err();
        assert!(matches!(fatal, E2eError::PeerMisconfigured(_)));

        let hung = wait_for::<_, _, ()>(
            "hung probe",
            Duration::from_millis(35),
            Duration::from_millis(5),
            std::future::pending,
        )
        .await
        .unwrap_err();
        assert!(matches!(hung, E2eError::Timeout(msg) if msg == "hung probe"));
    }
}
