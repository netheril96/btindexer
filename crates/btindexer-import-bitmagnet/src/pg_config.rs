//! PostgreSQL connection configuration resolution, `sslmode` validation, and secret redaction.

use std::fmt;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use crate::cli::{Cli, has_individual_pg_cli_flags};
use crate::error::ImportError;

const DEFAULT_PG_HOST: &str = "localhost";
const DEFAULT_PG_PORT: NonZeroU16 = NonZeroU16::new(5432).unwrap();
const DEFAULT_PG_NAME: &str = "bitmagnet";
const DEFAULT_PG_USER: &str = "postgres";

const CLIENT_CERT_ENV_VARS: [&str; 4] = [
    "POSTGRES_SSL_CERT_PATH",
    "POSTGRES_SSL_KEY_PATH",
    "PGSSLCERT",
    "PGSSLKEY",
];

/// Supported PostgreSQL TLS verification modes (strictly excluding `allow` and `verify-ca`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PgSslMode {
    /// Plaintext TCP connection (`disable`).
    #[default]
    Disable,
    /// Attempt TLS with CA+hostname verification; fall back to plaintext only if server declines SSL.
    Prefer,
    /// Require TLS with full CA+hostname verification.
    Require,
    /// Require TLS with full CA+hostname verification (`verify-full`).
    VerifyFull,
}

impl PgSslMode {
    /// Parses a PostgreSQL `sslmode` string, rejecting `allow`, `verify-ca`, and unknown values.
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::UnsupportedSslMode`] if `raw` is not one of
    /// `disable`, `prefer`, `require`, or `verify-full`.
    pub fn parse(raw: &str) -> Result<Self, ImportError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "disable" => Ok(Self::Disable),
            "prefer" => Ok(Self::Prefer),
            "require" => Ok(Self::Require),
            "verify-full" => Ok(Self::VerifyFull),
            _ => Err(ImportError::UnsupportedSslMode(raw.to_owned())),
        }
    }

    /// Returns the canonical lowercase PostgreSQL `sslmode` label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disable => "disable",
            Self::Prefer => "prefer",
            Self::Require => "require",
            Self::VerifyFull => "verify-full",
        }
    }
}

impl FromStr for PgSslMode {
    type Err = ImportError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// Heap-allocated credential wrapper that always prints `[REDACTED]` in `Debug` and `Display`.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretString(String);

impl SecretString {
    /// Wraps a sensitive credential string.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Exposes the underlying secret strictly at the PostgreSQL connection boundary.
    #[must_use]
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"[REDACTED]\"")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Resolved PostgreSQL connection target (either a raw DSN or discrete connection fields).
#[derive(Clone, PartialEq, Eq)]
pub enum PgConnTarget {
    /// Raw URI or libpq key-value connection string.
    Dsn(SecretString),
    /// Discrete PostgreSQL connection parameters.
    Params {
        /// Server hostname or Unix socket directory.
        host: String,
        /// TCP port (`1..=65535`).
        port: NonZeroU16,
        /// Target database name.
        dbname: String,
        /// Database username.
        user: String,
        /// Optional password secret.
        password: Option<SecretString>,
    },
}

impl fmt::Debug for PgConnTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Dsn(dsn) => f
                .debug_tuple("Dsn")
                .field(&redact_dsn(dsn.expose_secret()))
                .finish(),
            Self::Params {
                host,
                port,
                dbname,
                user,
                password,
            } => f
                .debug_struct("Params")
                .field("host", host)
                .field("port", port)
                .field("dbname", dbname)
                .field("user", user)
                .field("password", password)
                .finish(),
        }
    }
}

/// Complete, validated PostgreSQL connection configuration with redacted `Debug`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgConnConfig {
    target: PgConnTarget,
    ssl_mode: PgSslMode,
    ssl_root_cert: Option<PathBuf>,
}

impl PgConnConfig {
    /// Returns the resolved connection target (`Dsn` or `Params`).
    #[must_use]
    pub const fn target(&self) -> &PgConnTarget {
        &self.target
    }

    /// Returns the resolved PostgreSQL TLS verification mode.
    #[must_use]
    pub const fn ssl_mode(&self) -> PgSslMode {
        self.ssl_mode
    }

    /// Returns the optional PEM root CA certificate path.
    #[must_use]
    pub fn ssl_root_cert(&self) -> Option<&Path> {
        self.ssl_root_cert.as_deref()
    }
}

#[derive(Debug, Default)]
struct DsnSslParams {
    ssl_mode: Option<PgSslMode>,
    ssl_root_cert: Option<PathBuf>,
}

fn is_uri_dsn(dsn: &str) -> Option<usize> {
    let trimmed = dsn.trim_start();
    let leading = dsn.len() - trimmed.len();
    for prefix in ["postgres://", "postgresql://"] {
        if trimmed
            .get(..prefix.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
        {
            return Some(leading + prefix.len());
        }
    }
    None
}

/// Redacts passwords in both URI DSNs (`://user:pass@`, `?password=...`, `&password=...`) and
/// libpq key-value connection strings (`password=secret`, `password='s\'ecret'`).
#[must_use]
pub fn redact_dsn(dsn: &str) -> String {
    if let Some(after_scheme) = is_uri_dsn(dsn) {
        redact_uri_dsn(dsn, after_scheme)
    } else {
        redact_kv_dsn(dsn)
    }
}

fn redact_uri_dsn(dsn: &str, after_scheme: usize) -> String {
    let rest = &dsn[after_scheme..];
    let authority_end_rel = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority_end = after_scheme + authority_end_rel;
    let authority = &dsn[after_scheme..authority_end];

    let mut out = String::with_capacity(dsn.len());
    out.push_str(&dsn[..after_scheme]);

    if let Some(at_rel) = authority.rfind('@') {
        let userinfo = &authority[..at_rel];
        if let Some(colon_rel) = userinfo.find(':') {
            out.push_str(&userinfo[..=colon_rel]);
            out.push_str("[REDACTED]");
        } else {
            out.push_str(userinfo);
        }
        out.push_str(&authority[at_rel..]);
    } else {
        out.push_str(authority);
    }

    let tail = &dsn[authority_end..];
    let frag_start = tail.find('#').unwrap_or(tail.len());
    let (before_frag, frag) = tail.split_at(frag_start);

    if let Some(q_idx) = before_frag.find('?') {
        out.push_str(&before_frag[..=q_idx]);
        let query = &before_frag[q_idx + 1..];
        for (idx, param) in query.split('&').enumerate() {
            if idx > 0 {
                out.push('&');
            }
            if let Some(eq_idx) = param.find('=') {
                let key = &param[..eq_idx];
                if key.eq_ignore_ascii_case("password") {
                    out.push_str(key);
                    out.push_str("=[REDACTED]");
                } else {
                    out.push_str(param);
                }
            } else {
                out.push_str(param);
            }
        }
    } else {
        out.push_str(before_frag);
    }

    out.push_str(frag);
    out
}

#[derive(Debug)]
pub(crate) struct KvToken {
    pub(crate) key: String,
    pub(crate) key_start: usize,
    pub(crate) value_span: (usize, usize),
    pub(crate) unescaped_value: String,
}

pub(crate) fn scan_kv_tokens(dsn: &str) -> Vec<KvToken> {
    let bytes = dsn.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut tokens = Vec::new();

    while i < len {
        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= len {
            break;
        }

        let key_start = i;
        while i < len && bytes[i] != b'=' && !bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let key = dsn[key_start..i].to_owned();

        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= len || bytes[i] != b'=' {
            while i < len && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            continue;
        }
        i += 1; // consume '='

        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }

        let val_start = i;
        let mut unescaped = String::new();
        if i < len && bytes[i] == b'\'' {
            i += 1; // opening quote
            while i < len {
                if bytes[i] == b'\\' && i + 1 < len {
                    let next_start = i + 1;
                    let ch = dsn[next_start..].chars().next().unwrap_or('\\');
                    unescaped.push(ch);
                    i = next_start + ch.len_utf8();
                } else if bytes[i] == b'\'' {
                    i += 1; // closing quote
                    break;
                } else {
                    let ch = dsn[i..].chars().next().unwrap_or('\0');
                    unescaped.push(ch);
                    i += ch.len_utf8();
                }
            }
        } else {
            while i < len && !bytes[i].is_ascii_whitespace() {
                if bytes[i] == b'\\' && i + 1 < len {
                    let next_start = i + 1;
                    let ch = dsn[next_start..].chars().next().unwrap_or('\\');
                    unescaped.push(ch);
                    i = next_start + ch.len_utf8();
                } else {
                    let ch = dsn[i..].chars().next().unwrap_or('\0');
                    unescaped.push(ch);
                    i += ch.len_utf8();
                }
            }
        }
        let val_end = i;

        tokens.push(KvToken {
            key,
            key_start,
            value_span: (val_start, val_end),
            unescaped_value: unescaped,
        });
    }

    tokens
}

fn redact_kv_dsn(dsn: &str) -> String {
    let tokens = scan_kv_tokens(dsn);
    let mut out = String::with_capacity(dsn.len());
    let mut cursor = 0;

    for token in tokens {
        if token.key.eq_ignore_ascii_case("password") {
            let (val_start, val_end) = token.value_span;
            out.push_str(&dsn[cursor..val_start]);
            out.push_str("[REDACTED]");
            cursor = val_end;
        }
    }
    out.push_str(&dsn[cursor..]);
    out
}

pub(crate) fn is_uri_dsn_pub(dsn: &str) -> Option<usize> {
    is_uri_dsn(dsn)
}

pub(crate) fn percent_decode_uri_value(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            decoded.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        decoded.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

const fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn inspect_dsn_params(dsn: &str) -> Result<DsnSslParams, ImportError> {
    let mut params = DsnSslParams::default();

    if let Some(after_scheme) = is_uri_dsn(dsn) {
        let rest = &dsn[after_scheme..];
        let authority_end_rel = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let tail = &rest[authority_end_rel..];
        let frag_start = tail.find('#').unwrap_or(tail.len());
        let before_frag = &tail[..frag_start];
        if let Some(q_idx) = before_frag.find('?') {
            let query = &before_frag[q_idx + 1..];
            for item in query.split('&') {
                if item.is_empty() {
                    continue;
                }
                let (key, val) = match item.split_once('=') {
                    Some((k, v)) => (k, percent_decode_uri_value(v)),
                    None => (item, String::new()),
                };
                apply_dsn_ssl_param(key, &val, &mut params)?;
            }
        }
    } else {
        for token in scan_kv_tokens(dsn) {
            apply_dsn_ssl_param(&token.key, &token.unescaped_value, &mut params)?;
        }
    }

    Ok(params)
}

fn apply_dsn_ssl_param(key: &str, val: &str, params: &mut DsnSslParams) -> Result<(), ImportError> {
    if key.eq_ignore_ascii_case("sslcert") || key.eq_ignore_ascii_case("sslkey") {
        return Err(ImportError::UnsupportedClientCert(format!(
            "DSN parameter `{key}` is not supported"
        )));
    }
    if key.eq_ignore_ascii_case("sslmode") {
        params.ssl_mode = Some(PgSslMode::parse(val)?);
    } else if key.eq_ignore_ascii_case("sslrootcert") && !val.trim().is_empty() {
        params.ssl_root_cert = Some(PathBuf::from(val));
    }
    Ok(())
}

fn env_non_empty(env_lookup: &impl Fn(&str) -> Option<String>, key: &str) -> Option<String> {
    env_lookup(key).filter(|val| !val.is_empty())
}

fn parse_pg_port(source: &str, raw: &str) -> Result<NonZeroU16, ImportError> {
    let trimmed = raw.trim();
    let parsed: u16 = trimmed
        .parse()
        .map_err(|_| ImportError::InvalidPgPort(format!("{source}={raw:?}")))?;
    NonZeroU16::new(parsed)
        .ok_or_else(|| ImportError::InvalidPgPort(format!("{source}={raw:?} (must be >= 1)")))
}

fn resolve_ssl_mode(
    cli: &Cli,
    dsn_ssl_mode: Option<PgSslMode>,
    env_lookup: &impl Fn(&str) -> Option<String>,
) -> Result<PgSslMode, ImportError> {
    if let Some(raw) = &cli.pg_ssl_mode {
        PgSslMode::parse(raw)
    } else if let Some(mode) = dsn_ssl_mode {
        Ok(mode)
    } else if let Some(raw) = env_non_empty(env_lookup, "POSTGRES_SSL_MODE") {
        PgSslMode::parse(&raw)
    } else if let Some(raw) = env_non_empty(env_lookup, "PGSSLMODE") {
        PgSslMode::parse(&raw)
    } else {
        Ok(PgSslMode::Disable)
    }
}

fn resolve_ssl_root_cert(
    cli: &Cli,
    dsn_ssl_root_cert: Option<PathBuf>,
    env_lookup: &impl Fn(&str) -> Option<String>,
) -> Option<PathBuf> {
    cli.pg_ssl_root_cert
        .clone()
        .or(dsn_ssl_root_cert)
        .or_else(|| env_non_empty(env_lookup, "POSTGRES_SSL_ROOT_CERT_PATH").map(PathBuf::from))
        .or_else(|| env_non_empty(env_lookup, "PGSSLROOTCERT").map(PathBuf::from))
}

fn resolve_dsn_config(
    cli: &Cli,
    raw_dsn: String,
    env_lookup: &impl Fn(&str) -> Option<String>,
) -> Result<PgConnConfig, ImportError> {
    if raw_dsn.trim().is_empty() {
        return Err(ImportError::InvalidDsn("DSN must not be empty".to_owned()));
    }
    let dsn_ssl = inspect_dsn_params(&raw_dsn)?;
    let ssl_mode = resolve_ssl_mode(cli, dsn_ssl.ssl_mode, env_lookup)?;
    let ssl_root_cert = resolve_ssl_root_cert(cli, dsn_ssl.ssl_root_cert, env_lookup);

    Ok(PgConnConfig {
        target: PgConnTarget::Dsn(SecretString::new(raw_dsn)),
        ssl_mode,
        ssl_root_cert,
    })
}

fn resolve_discrete_config(
    cli: &Cli,
    env_lookup: &impl Fn(&str) -> Option<String>,
) -> Result<PgConnConfig, ImportError> {
    let host = cli
        .pg_host
        .clone()
        .or_else(|| env_non_empty(env_lookup, "POSTGRES_HOST"))
        .or_else(|| env_non_empty(env_lookup, "PGHOST"))
        .unwrap_or_else(|| DEFAULT_PG_HOST.to_owned());

    let port = if let Some(port) = cli.pg_port {
        port
    } else if let Some(raw) = env_non_empty(env_lookup, "POSTGRES_PORT") {
        parse_pg_port("POSTGRES_PORT", &raw)?
    } else if let Some(raw) = env_non_empty(env_lookup, "PGPORT") {
        parse_pg_port("PGPORT", &raw)?
    } else {
        DEFAULT_PG_PORT
    };

    let dbname = cli
        .pg_name
        .clone()
        .or_else(|| env_non_empty(env_lookup, "POSTGRES_NAME"))
        .or_else(|| env_non_empty(env_lookup, "PGDATABASE"))
        .unwrap_or_else(|| DEFAULT_PG_NAME.to_owned());

    let user = cli
        .pg_user
        .clone()
        .or_else(|| env_non_empty(env_lookup, "POSTGRES_USER"))
        .or_else(|| env_non_empty(env_lookup, "PGUSER"))
        .unwrap_or_else(|| DEFAULT_PG_USER.to_owned());

    let password = env_non_empty(env_lookup, "POSTGRES_PASSWORD")
        .or_else(|| env_non_empty(env_lookup, "PGPASSWORD"))
        .map(SecretString::new);

    let ssl_mode = resolve_ssl_mode(cli, None, env_lookup)?;
    let ssl_root_cert = resolve_ssl_root_cert(cli, None, env_lookup);

    Ok(PgConnConfig {
        target: PgConnTarget::Params {
            host,
            port,
            dbname,
            user,
            password,
        },
        ssl_mode,
        ssl_root_cert,
    })
}

/// Resolves [`PgConnConfig`] purely from CLI flags and an injected environment lookup closure.
///
/// Precedence: CLI flags → `POSTGRES_*` → `PG*` → bitmagnet defaults
/// (`localhost`, `5432`, `bitmagnet`, `postgres`, [`PgSslMode::Disable`]).
///
/// # Errors
///
/// Returns [`ImportError`] (exit `2`) when client-cert settings (`POSTGRES_SSL_CERT_PATH`,
/// `POSTGRES_SSL_KEY_PATH`, `PGSSLCERT`, `PGSSLKEY`, or `sslcert`/`sslkey` in DSN) are supplied,
/// when `--dsn` is combined with discrete CLI flags, when `sslmode` is unsupported, or when a
/// port/DSN is invalid.
pub fn resolve_pg_config(
    cli: &Cli,
    env_lookup: &impl Fn(&str) -> Option<String>,
) -> Result<PgConnConfig, ImportError> {
    for var in CLIENT_CERT_ENV_VARS {
        if env_non_empty(env_lookup, var).is_some() {
            return Err(ImportError::UnsupportedClientCert(format!(
                "environment variable `{var}` is not supported"
            )));
        }
    }

    if cli.dsn.is_some() && has_individual_pg_cli_flags(cli) {
        return Err(ImportError::Usage(
            "--dsn cannot be combined with --pg-host, --pg-port, --pg-name, or --pg-user"
                .to_owned(),
        ));
    }

    let dsn_opt = if let Some(dsn) = &cli.dsn {
        Some(dsn.clone())
    } else if !has_individual_pg_cli_flags(cli) {
        env_non_empty(env_lookup, "POSTGRES_DSN")
    } else {
        None
    };

    match dsn_opt {
        Some(raw_dsn) => resolve_dsn_config(cli, raw_dsn, env_lookup),
        None => resolve_discrete_config(cli, env_lookup),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use clap::Parser as _;

    use super::*;

    fn env_from(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let map: BTreeMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |k| map.get(k).cloned()
    }

    fn parse_cli(args: &[&str]) -> Cli {
        let mut cmd_args = vec!["btindexer-import-bitmagnet"];
        cmd_args.extend_from_slice(args);
        Cli::try_parse_from(cmd_args).expect("valid cli")
    }

    #[test]
    fn defaults_match_bitmagnet_conventions() {
        let cli = parse_cli(&[]);
        let cfg = resolve_pg_config(&cli, &env_from(&[])).expect("default config");
        assert_eq!(cfg.ssl_mode(), PgSslMode::Disable);
        assert_eq!(cfg.ssl_root_cert(), None);
        assert_eq!(
            cfg.target(),
            &PgConnTarget::Params {
                host: "localhost".to_owned(),
                port: NonZeroU16::new(5432).unwrap(),
                dbname: "bitmagnet".to_owned(),
                user: "postgres".to_owned(),
                password: None,
            }
        );
    }

    #[test]
    fn precedence_cli_over_postgres_env_over_pg_env_over_defaults() {
        // PG* overrides defaults.
        let pg_env = env_from(&[
            ("PGHOST", "pg-host"),
            ("PGPORT", "5433"),
            ("PGDATABASE", "pg-db"),
            ("PGUSER", "pg-user"),
            ("PGPASSWORD", "pg-secret"),
            ("PGSSLMODE", "prefer"),
            ("PGSSLROOTCERT", "/pg/ca.pem"),
        ]);
        let cfg = resolve_pg_config(&parse_cli(&[]), &pg_env).expect("PG* resolves");
        assert_eq!(cfg.ssl_mode(), PgSslMode::Prefer);
        assert_eq!(cfg.ssl_root_cert(), Some(Path::new("/pg/ca.pem")));
        assert_eq!(
            cfg.target(),
            &PgConnTarget::Params {
                host: "pg-host".to_owned(),
                port: NonZeroU16::new(5433).unwrap(),
                dbname: "pg-db".to_owned(),
                user: "pg-user".to_owned(),
                password: Some(SecretString::new("pg-secret")),
            }
        );

        // POSTGRES_* overrides PG*.
        let postgres_env = env_from(&[
            ("PGHOST", "pg-host"),
            ("PGPORT", "5433"),
            ("PGDATABASE", "pg-db"),
            ("PGUSER", "pg-user"),
            ("PGPASSWORD", "pg-secret"),
            ("PGSSLMODE", "prefer"),
            ("PGSSLROOTCERT", "/pg/ca.pem"),
            ("POSTGRES_HOST", "bm-host"),
            ("POSTGRES_PORT", "5434"),
            ("POSTGRES_NAME", "bm-db"),
            ("POSTGRES_USER", "bm-user"),
            ("POSTGRES_PASSWORD", "bm-secret"),
            ("POSTGRES_SSL_MODE", "require"),
            ("POSTGRES_SSL_ROOT_CERT_PATH", "/bm/ca.pem"),
        ]);
        let cfg = resolve_pg_config(&parse_cli(&[]), &postgres_env).expect("POSTGRES_* wins");
        assert_eq!(cfg.ssl_mode(), PgSslMode::Require);
        assert_eq!(cfg.ssl_root_cert(), Some(Path::new("/bm/ca.pem")));
        assert_eq!(
            cfg.target(),
            &PgConnTarget::Params {
                host: "bm-host".to_owned(),
                port: NonZeroU16::new(5434).unwrap(),
                dbname: "bm-db".to_owned(),
                user: "bm-user".to_owned(),
                password: Some(SecretString::new("bm-secret")),
            }
        );

        // CLI overrides POSTGRES_* and PG*.
        let cli = parse_cli(&[
            "--pg-host",
            "cli-host",
            "--pg-port",
            "5435",
            "--pg-name",
            "cli-db",
            "--pg-user",
            "cli-user",
            "--pg-ssl-mode",
            "verify-full",
            "--pg-ssl-root-cert",
            "/cli/ca.pem",
        ]);
        let cfg = resolve_pg_config(&cli, &postgres_env).expect("CLI wins");
        assert_eq!(cfg.ssl_mode(), PgSslMode::VerifyFull);
        assert_eq!(cfg.ssl_root_cert(), Some(Path::new("/cli/ca.pem")));
        assert_eq!(
            cfg.target(),
            &PgConnTarget::Params {
                host: "cli-host".to_owned(),
                port: NonZeroU16::new(5435).unwrap(),
                dbname: "cli-db".to_owned(),
                user: "cli-user".to_owned(),
                password: Some(SecretString::new("bm-secret")),
            }
        );
    }

    #[test]
    fn sslmode_rejects_allow_verify_ca_and_unknown_values() {
        for bad in ["allow", "verify-ca", "invalid", ""] {
            let err = PgSslMode::parse(bad).unwrap_err();
            assert_eq!(err.exit_code_u8(), 2);
            assert!(matches!(err, ImportError::UnsupportedSslMode(_)));
        }

        // Unsupported POSTGRES_SSL_MODE must fail fast even if PGSSLMODE is valid.
        let env = env_from(&[("POSTGRES_SSL_MODE", "verify-ca"), ("PGSSLMODE", "disable")]);
        let err = resolve_pg_config(&parse_cli(&[]), &env).unwrap_err();
        assert!(matches!(err, ImportError::UnsupportedSslMode(_)));

        // Unsupported sslmode inside DSN must also fail fast.
        let cli = parse_cli(&["--dsn", "postgres://user@localhost/db?sslmode=allow"]);
        let err = resolve_pg_config(&cli, &env_from(&[])).unwrap_err();
        assert!(matches!(err, ImportError::UnsupportedSslMode(_)));
    }

    #[test]
    fn rejects_invalid_ports_in_env_without_falling_back() {
        for bad in ["0", "65536", "-1", "abc"] {
            let env = env_from(&[("POSTGRES_PORT", bad), ("PGPORT", "5432")]);
            let err = resolve_pg_config(&parse_cli(&[]), &env).unwrap_err();
            assert_eq!(err.exit_code_u8(), 2);
            assert!(matches!(err, ImportError::InvalidPgPort(_)));
        }
    }

    #[test]
    fn rejects_client_cert_env_vars_and_dsn_params() {
        for var in CLIENT_CERT_ENV_VARS {
            let env = env_from(&[(var, "/etc/ssl/client.pem")]);
            let err = resolve_pg_config(&parse_cli(&[]), &env).unwrap_err();
            assert_eq!(err.exit_code_u8(), 2);
            assert!(matches!(err, ImportError::UnsupportedClientCert(_)));
        }

        for dsn in [
            "postgres://user@localhost/bitmagnet?sslcert=/client.crt",
            "postgresql://user@localhost/bitmagnet?sslmode=require&sslkey=/client.key",
            "host=localhost dbname=bitmagnet sslcert='/path/cert.pem'",
            "host=localhost dbname=bitmagnet sslkey=/path/key.pem",
        ] {
            let cli = parse_cli(&["--dsn", dsn]);
            let err = resolve_pg_config(&cli, &env_from(&[])).unwrap_err();
            assert_eq!(err.exit_code_u8(), 2);
            assert!(matches!(err, ImportError::UnsupportedClientCert(_)));
        }
    }

    #[test]
    fn redacts_secrets_in_debug_display_and_all_dsn_forms() {
        let secret = "super_secret_pw_123";
        let env = env_from(&[("POSTGRES_PASSWORD", secret)]);
        let cfg = resolve_pg_config(&parse_cli(&[]), &env).expect("params cfg");
        let debug_str = format!("{cfg:?}");
        assert!(!debug_str.contains(secret));
        assert!(debug_str.contains("[REDACTED]"));

        // URI DSN with user:pass@ and ?password=
        let uri_dsn = "postgres://alice:uri_pw_999@db.example:5432/bitmagnet?sslmode=require&password=qp_secret&application_name=imp";
        let redacted_uri = redact_dsn(uri_dsn);
        assert!(!redacted_uri.contains("uri_pw_999"));
        assert!(!redacted_uri.contains("qp_secret"));
        assert_eq!(
            redacted_uri,
            "postgres://alice:[REDACTED]@db.example:5432/bitmagnet?sslmode=require&password=[REDACTED]&application_name=imp"
        );

        let cli = parse_cli(&["--dsn", uri_dsn]);
        let dsn_cfg = resolve_pg_config(&cli, &env_from(&[])).expect("dsn cfg");
        let dsn_debug = format!("{dsn_cfg:?}");
        assert!(!dsn_debug.contains("uri_pw_999"));
        assert!(!dsn_debug.contains("qp_secret"));
        assert!(dsn_debug.contains("[REDACTED]"));

        // Libpq key-value DSN with plain and single-quoted escaped passwords
        let kv_plain = "host=localhost port=5432 dbname=bitmagnet user=postgres password=kv_secret sslmode=prefer";
        assert_eq!(
            redact_dsn(kv_plain),
            "host=localhost port=5432 dbname=bitmagnet user=postgres password=[REDACTED] sslmode=prefer"
        );

        let kv_quoted = r"host=localhost password='s\'ecret\\with spaces' user=postgres";
        let redacted_kv = redact_dsn(kv_quoted);
        assert!(!redacted_kv.contains("ecret"));
        assert_eq!(
            redacted_kv,
            "host=localhost password=[REDACTED] user=postgres"
        );

        let kv_cfg = resolve_pg_config(&parse_cli(&["--dsn", kv_quoted]), &env_from(&[]))
            .expect("kv dsn cfg");
        let kv_debug = format!("{kv_cfg:?}");
        assert!(!kv_debug.contains("ecret"));
        assert!(kv_debug.contains("[REDACTED]"));

        // Percent-decoded URI query value and unquoted backslash-escaped space in kv DSN.
        let uri_pct = resolve_pg_config(
            &parse_cli(&[
                "--dsn",
                "postgres://user@localhost/bitmagnet?sslrootcert=%2Fetc%2Fssl%2Fmy%20ca.pem",
            ]),
            &env_from(&[]),
        )
        .expect("uri percent-decoded sslrootcert");
        assert_eq!(
            uri_pct.ssl_root_cert(),
            Some(Path::new("/etc/ssl/my ca.pem"))
        );

        let kv_escaped =
            r"host=localhost sslrootcert=/etc/ssl/my\ ca.pem password=my\ secret user=postgres";
        let kv_esc_cfg = resolve_pg_config(&parse_cli(&["--dsn", kv_escaped]), &env_from(&[]))
            .expect("kv escaped spaces");
        assert_eq!(
            kv_esc_cfg.ssl_root_cert(),
            Some(Path::new("/etc/ssl/my ca.pem"))
        );
        assert_eq!(
            redact_dsn(kv_escaped),
            r"host=localhost sslrootcert=/etc/ssl/my\ ca.pem password=[REDACTED] user=postgres"
        );
    }
}
