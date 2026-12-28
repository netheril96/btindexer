use std::ffi::OsStr;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use prost_reflect::text_format::FormatOptions;
use prost_reflect::{DynamicMessage, MessageDescriptor, ReflectMessage, Value};

use crate::descriptor_pool;
use crate::error::ConfigError;
use crate::hardware::{HostProbe, HostResources, SysHostProbe};
use crate::proto;
use crate::resolved::{ResolvedConfig, resolve_storage_paths, resolve_with_resources};

/// Maximum accepted configuration file size (`4 MiB`).
pub const MAX_CONFIG_BYTES: usize = 4 * 1024 * 1024;

/// Environment variable overriding default configuration discovery.
pub const CONFIG_ENV_VAR: &str = "BTINDEXER_CONFIG";

/// Default configuration filename searched under user and system config directories.
pub const DEFAULT_CONFIG_FILENAME: &str = "btindexer.textproto";

/// System-wide and container default configuration file path.
pub const SYSTEM_CONFIG_PATH: &str = "/etc/btindexer/btindexer.textproto";

/// Combined result of loading configuration and probing host resources.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadOutcome {
    pub config: ResolvedConfig,
    pub host: HostResources,
}

/// Origin of a loaded configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigSource {
    /// Loaded from an explicit `--config <PATH>` argument.
    Explicit(PathBuf),
    /// Loaded from the `BTINDEXER_CONFIG` environment variable.
    EnvVar(PathBuf),
    /// Discovered at a standard default configuration path.
    Discovered(PathBuf),
    /// No configuration file present; resolved from built-in hardware auto-tuned defaults.
    BuiltinDefaults,
}

fn non_empty_absolute_path(raw: Option<&OsStr>) -> Option<&Path> {
    let val = raw?;
    if val.is_empty() {
        return None;
    }
    let path = Path::new(val);
    path.is_absolute().then_some(path)
}

/// Builds the ordered list of default configuration file candidates with an optional system-wide
/// fallback path.
///
/// Order:
/// 1. `$XDG_CONFIG_HOME/btindexer/btindexer.textproto` when `xdg_config_home` is non-empty and
///    absolute; otherwise `$HOME/.config/btindexer/btindexer.textproto` when `home` is non-empty
///    and absolute.
/// 2. `system_path`, when `Some(...)`.
#[must_use]
pub fn default_config_candidates_with_system(
    xdg_config_home: Option<&OsStr>,
    home: Option<&OsStr>,
    system_path: Option<&Path>,
) -> Vec<PathBuf> {
    let mut candidates = Vec::with_capacity(2);
    if let Some(xdg) = non_empty_absolute_path(xdg_config_home) {
        candidates.push(xdg.join("btindexer").join(DEFAULT_CONFIG_FILENAME));
    } else if let Some(home_dir) = non_empty_absolute_path(home) {
        candidates.push(
            home_dir
                .join(".config")
                .join("btindexer")
                .join(DEFAULT_CONFIG_FILENAME),
        );
    }
    if let Some(sys) = system_path {
        candidates.push(sys.to_path_buf());
    }
    candidates
}

/// Builds the ordered list of default configuration file candidates.
///
/// Order:
/// 1. `$XDG_CONFIG_HOME/btindexer/btindexer.textproto` when `xdg_config_home` is non-empty and
///    absolute; otherwise `$HOME/.config/btindexer/btindexer.textproto` when `home` is non-empty
///    and absolute.
/// 2. [`SYSTEM_CONFIG_PATH`] (`/etc/btindexer/btindexer.textproto`).
#[must_use]
pub fn default_config_candidates(
    xdg_config_home: Option<&OsStr>,
    home: Option<&OsStr>,
) -> Vec<PathBuf> {
    default_config_candidates_with_system(
        xdg_config_home,
        home,
        Some(Path::new(SYSTEM_CONFIG_PATH)),
    )
}

/// Resolves and loads configuration across `--config`, `BTINDEXER_CONFIG`, default candidate
/// paths, and built-in defaults using a custom [`HostProbe`].
///
/// Precedence:
/// 1. `explicit` (`--config <PATH>`): fails fast on any error.
/// 2. `env_config` (`BTINDEXER_CONFIG`, when set and non-empty): fails fast on any error.
/// 3. `candidates`: loads the first existing file; fails fast on any non-`NotFound` error or on a
///    dangling symlink where `File::open` reports `NotFound` while `symlink_metadata` succeeds.
/// 4. Built-in hardware auto-tuned defaults (`""`).
///
/// # Errors
///
/// Returns [`ConfigError`] if an explicit/env config fails to load, a discovered candidate is a
/// dangling symlink or fails to read/parse/validate, or built-in defaults fail to resolve.
pub fn load_with_default_paths_and_probe(
    explicit: Option<&Path>,
    env_config: Option<&OsStr>,
    candidates: &[PathBuf],
    probe: &impl HostProbe,
) -> Result<(LoadOutcome, ConfigSource), ConfigError> {
    if let Some(path) = explicit {
        let outcome = load_from_file_with_probe(path, probe)?;
        return Ok((outcome, ConfigSource::Explicit(path.to_path_buf())));
    }

    if let Some(raw) = env_config.filter(|val| !val.is_empty()) {
        let path = Path::new(raw);
        let outcome = load_from_file_with_probe(path, probe)?;
        return Ok((outcome, ConfigSource::EnvVar(path.to_path_buf())));
    }

    for candidate in candidates {
        match load_from_file_with_probe(candidate, probe) {
            Ok(outcome) => return Ok((outcome, ConfigSource::Discovered(candidate.clone()))),
            Err(err) => {
                let is_not_found = matches!(
                    &err,
                    ConfigError::Io { source, .. } if source.kind() == std::io::ErrorKind::NotFound
                );
                // Only advance past genuinely absent paths; dangling symlinks and any other
                // error (permission denied, directory, BOM, syntax, constraint) fail fast.
                if is_not_found && std::fs::symlink_metadata(candidate).is_err() {
                    continue;
                }
                return Err(err);
            }
        }
    }

    let outcome = load_from_str_with_probe("", probe)?;
    Ok((outcome, ConfigSource::BuiltinDefaults))
}

/// Resolves and loads configuration from `--config`, `BTINDEXER_CONFIG`, `$XDG_CONFIG_HOME` /
/// `$HOME`, [`SYSTEM_CONFIG_PATH`], or built-in hardware auto-tuned defaults using [`SysHostProbe`].
///
/// # Errors
///
/// Returns [`ConfigError`] if an explicit/env config fails to load, a discovered candidate is a
/// dangling symlink or fails to read/parse/validate, or built-in defaults fail to resolve.
pub fn load_with_default_paths(
    explicit: Option<&Path>,
) -> Result<(LoadOutcome, ConfigSource), ConfigError> {
    let env_config = std::env::var_os(CONFIG_ENV_VAR);
    let xdg_config_home = std::env::var_os("XDG_CONFIG_HOME");
    let home = std::env::var_os("HOME");
    let candidates = default_config_candidates(xdg_config_home.as_deref(), home.as_deref());
    load_with_default_paths_and_probe(
        explicit,
        env_config.as_deref(),
        &candidates,
        &SysHostProbe::new(),
    )
}

/// Loads, validates, and auto-tunes configuration from a `.textproto` file using [`SysHostProbe`].
///
/// # Errors
///
/// Returns [`ConfigError`] if the file cannot be read, exceeds [`MAX_CONFIG_BYTES`], is a
/// directory, contains invalid UTF-8 or a UTF-8 BOM, fails textproto parsing, or violates any
/// configuration invariant.
pub fn load_from_file(path: &Path) -> Result<LoadOutcome, ConfigError> {
    load_from_file_with_probe(path, &SysHostProbe::new())
}

/// Loads, validates, and auto-tunes configuration from a `.textproto` file using a custom
/// [`HostProbe`].
///
/// Uses a bounded `File::take(MAX_CONFIG_BYTES + 1)` read on the open file descriptor so growing
/// files, FIFOs, and TOCTOU races cannot exhaust memory.
///
/// # Errors
///
/// Returns [`ConfigError`] on I/O, size-bound, encoding, parsing, or validation errors.
pub fn load_from_file_with_probe(
    path: &Path,
    probe: &impl HostProbe,
) -> Result<LoadOutcome, ConfigError> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(source) => {
            // On Windows, `File::open` on a directory fails with `PermissionDenied`
            // (`ERROR_ACCESS_DENIED`) instead of returning a directory handle.
            if std::fs::metadata(path).is_ok_and(|meta| meta.is_dir()) {
                return Err(ConfigError::IsDirectory {
                    path: path.to_path_buf(),
                });
            }
            return Err(ConfigError::Io {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    let meta = file.metadata().map_err(|source| ConfigError::Io {
        path: path.to_path_buf(),
        source,
    })?;

    if meta.is_dir() {
        return Err(ConfigError::IsDirectory {
            path: path.to_path_buf(),
        });
    }

    let max_u64 = u64::try_from(MAX_CONFIG_BYTES).unwrap_or(u64::MAX);
    if meta.is_file() && meta.len() > max_u64 {
        return Err(ConfigError::FileTooLarge {
            path: path.to_path_buf(),
            max_bytes: MAX_CONFIG_BYTES,
        });
    }

    let mut buf = Vec::new();
    file.take(max_u64.saturating_add(1))
        .read_to_end(&mut buf)
        .map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })?;

    if buf.len() > MAX_CONFIG_BYTES {
        return Err(ConfigError::FileTooLarge {
            path: path.to_path_buf(),
            max_bytes: MAX_CONFIG_BYTES,
        });
    }

    let contents = std::str::from_utf8(&buf).map_err(|source| ConfigError::InvalidUtf8 {
        path: path.to_path_buf(),
        source,
    })?;

    load_from_str_with_probe(contents, probe)
}

/// Parses, validates, and auto-tunes configuration from an in-memory `.textproto` string using
/// [`SysHostProbe`].
///
/// # Errors
///
/// Returns [`ConfigError`] if the input begins with a UTF-8 BOM, fails strict textproto parsing,
/// contains unknown fields, or violates any configuration invariant.
pub fn load_from_str(input: &str) -> Result<LoadOutcome, ConfigError> {
    load_from_str_with_probe(input, &SysHostProbe::new())
}

/// Parses, validates, and auto-tunes configuration from an in-memory `.textproto` string using a
/// custom [`HostProbe`].
///
/// # Errors
///
/// Returns [`ConfigError`] if the input begins with a UTF-8 BOM, fails strict textproto parsing,
/// contains unknown fields, or violates any configuration invariant.
pub fn load_from_str_with_probe(
    input: &str,
    probe: &impl HostProbe,
) -> Result<LoadOutcome, ConfigError> {
    if input.starts_with('\u{FEFF}') {
        return Err(ConfigError::Utf8Bom);
    }

    let descriptor = config_message_descriptor()?;
    let dynamic = DynamicMessage::parse_text_format(descriptor, input)?;
    assert_no_unknown_fields(&dynamic)?;

    let raw: proto::Config = dynamic.transcode_to()?;
    let (metadata_db_path, derived_dir, search_index_dir) = resolve_storage_paths(&raw)?;
    let host = probe.probe(&metadata_db_path, &derived_dir, &search_index_dir);
    let config = resolve_with_resources(&raw, &host)?;

    Ok(LoadOutcome { config, host })
}

impl ResolvedConfig {
    /// Serializes this resolved configuration into canonical pretty-printed `.textproto` format.
    ///
    /// Every resolved and auto-tuned parameter is emitted explicitly so re-loading on a different
    /// host reproduces the exact same [`ResolvedConfig`].
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Descriptor`] or [`ConfigError::Transcode`] if protobuf reflection
    /// metadata cannot encode the resolved message.
    pub fn to_textproto(&self) -> Result<String, ConfigError> {
        let descriptor = config_message_descriptor()?;
        let raw = self.to_proto();
        let mut dynamic = DynamicMessage::new(descriptor);
        dynamic.transcode_from(&raw)?;
        let options = FormatOptions::new().pretty(true);
        Ok(dynamic.to_text_format_with_options(&options))
    }
}

fn config_message_descriptor() -> Result<MessageDescriptor, ConfigError> {
    let pool = descriptor_pool().map_err(|err| ConfigError::Descriptor(err.to_string()))?;
    pool.get_message_by_name("btindexer.config.v1.Config")
        .ok_or_else(|| {
            ConfigError::Descriptor("missing btindexer.config.v1.Config descriptor".to_owned())
        })
}

fn assert_no_unknown_fields(message: &DynamicMessage) -> Result<(), ConfigError> {
    if let Some(unknown) = message.unknown_fields().next() {
        return Err(ConfigError::UnknownField {
            message: message.descriptor().full_name().to_owned(),
            field_number: unknown.number(),
        });
    }

    for (_, value) in message.fields() {
        check_value_for_unknown_fields(value)?;
    }
    for (_, value) in message.extensions() {
        check_value_for_unknown_fields(value)?;
    }

    Ok(())
}

fn check_value_for_unknown_fields(value: &Value) -> Result<(), ConfigError> {
    match value {
        Value::Message(nested) => assert_no_unknown_fields(nested),
        Value::List(items) => {
            for item in items {
                check_value_for_unknown_fields(item)?;
            }
            Ok(())
        }
        Value::Map(entries) => {
            for entry_val in entries.values() {
                check_value_for_unknown_fields(entry_val)?;
            }
            Ok(())
        }
        Value::Bool(_)
        | Value::I32(_)
        | Value::I64(_)
        | Value::U32(_)
        | Value::U64(_)
        | Value::F32(_)
        | Value::F64(_)
        | Value::String(_)
        | Value::Bytes(_)
        | Value::EnumNumber(_) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::fs;
    use std::num::NonZeroUsize;
    use std::path::PathBuf;

    use tempfile::TempDir;

    use super::*;
    use crate::hardware::StorageKind;
    use crate::resolved::{ApiConfigResolved, IpFamilies, PeerTransports, SearchConfigResolved};

    struct FixedProbe {
        ram_bytes: u64,
        cpus: NonZeroUsize,
        metadata_storage: StorageKind,
        derived_storage: StorageKind,
        search_index_storage: StorageKind,
        observed_paths: RefCell<Option<(PathBuf, PathBuf, PathBuf)>>,
    }

    impl FixedProbe {
        fn new(
            ram_bytes: u64,
            cpus: usize,
            metadata_storage: StorageKind,
            derived_storage: StorageKind,
        ) -> Self {
            Self::with_search(
                ram_bytes,
                cpus,
                metadata_storage,
                derived_storage,
                derived_storage,
            )
        }

        fn with_search(
            ram_bytes: u64,
            cpus: usize,
            metadata_storage: StorageKind,
            derived_storage: StorageKind,
            search_index_storage: StorageKind,
        ) -> Self {
            Self {
                ram_bytes,
                cpus: NonZeroUsize::new(cpus).unwrap(),
                metadata_storage,
                derived_storage,
                search_index_storage,
                observed_paths: RefCell::new(None),
            }
        }
    }

    impl HostProbe for FixedProbe {
        fn probe(
            &self,
            metadata_path: &Path,
            derived_path: &Path,
            search_index_path: &Path,
        ) -> HostResources {
            *self.observed_paths.borrow_mut() = Some((
                metadata_path.to_path_buf(),
                derived_path.to_path_buf(),
                search_index_path.to_path_buf(),
            ));
            HostResources {
                total_ram_bytes: self.ram_bytes,
                cpu_count: self.cpus,
                metadata_storage: self.metadata_storage,
                derived_storage: self.derived_storage,
                search_index_storage: self.search_index_storage,
                warnings: Vec::new(),
            }
        }
    }

    const MIB: u64 = 1024 * 1024;

    #[test]
    fn load_from_file_enforces_exact_4mib_size_boundary() {
        let dir = TempDir::new().unwrap();
        let probe = FixedProbe::new(2 * 1024 * MIB, 4, StorageKind::Hdd, StorageKind::Hdd);

        let comment_prefix = b"# padding\n";
        let make_sized_file = |name: &str, len: usize| -> PathBuf {
            let path = dir.path().join(name);
            let mut bytes = vec![b' '; len];
            bytes[..comment_prefix.len()].copy_from_slice(comment_prefix);
            fs::write(&path, bytes).unwrap();
            path
        };

        let under = make_sized_file("under.textproto", MAX_CONFIG_BYTES - 1);
        assert!(load_from_file_with_probe(&under, &probe).is_ok());

        let exact = make_sized_file("exact.textproto", MAX_CONFIG_BYTES);
        assert!(load_from_file_with_probe(&exact, &probe).is_ok());

        let over = make_sized_file("over.textproto", MAX_CONFIG_BYTES + 1);
        assert!(matches!(
            load_from_file_with_probe(&over, &probe),
            Err(ConfigError::FileTooLarge {
                max_bytes: MAX_CONFIG_BYTES,
                ..
            })
        ));
    }

    #[test]
    fn load_from_file_rejects_directory_missing_invalid_utf8_and_bom_and_accepts_unicode_spaces_and_crlf()
     {
        let dir = TempDir::new().unwrap();
        let probe = FixedProbe::new(2 * 1024 * MIB, 4, StorageKind::Hdd, StorageKind::Hdd);

        // Directory path rejected
        assert!(matches!(
            load_from_file_with_probe(dir.path(), &probe),
            Err(ConfigError::IsDirectory { .. })
        ));

        // Missing file rejected
        let missing = dir.path().join("does_not_exist.textproto");
        assert!(matches!(
            load_from_file_with_probe(&missing, &probe),
            Err(ConfigError::Io { .. })
        ));

        // Invalid UTF-8 bytes rejected
        let bad_utf8 = dir.path().join("bad_utf8.textproto");
        fs::write(&bad_utf8, [0xFF, 0xFE, 0xFD]).unwrap();
        assert!(matches!(
            load_from_file_with_probe(&bad_utf8, &probe),
            Err(ConfigError::InvalidUtf8 { .. })
        ));

        // Leading UTF-8 BOM rejected on both file and str
        let bom_file = dir.path().join("bom.textproto");
        fs::write(&bom_file, "\u{FEFF}logging { level: INFO }\n").unwrap();
        assert!(matches!(
            load_from_file_with_probe(&bom_file, &probe),
            Err(ConfigError::Utf8Bom)
        ));
        assert!(matches!(
            load_from_str_with_probe("\u{FEFF}logging { level: INFO }", &probe),
            Err(ConfigError::Utf8Bom)
        ));

        // Path with spaces and Unicode + CRLF line endings accepted
        let unicode_dir = dir.path().join("conf dir 日本語");
        fs::create_dir_all(&unicode_dir).unwrap();
        let crlf_file = unicode_dir.join("my config.textproto");
        fs::write(
            &crlf_file,
            "logging {\r\n  level: WARN\r\n  json_format: true\r\n}\r\n",
        )
        .unwrap();
        let outcome = load_from_file_with_probe(&crlf_file, &probe).unwrap();
        assert!(outcome.config.logging.json_format);
    }

    #[test]
    fn load_from_str_rejects_unknown_fields_and_invalid_enums() {
        let probe = FixedProbe::new(2 * 1024 * MIB, 4, StorageKind::Hdd, StorageKind::Hdd);

        // Unknown root field
        assert!(matches!(
            load_from_str_with_probe("unknown_root_field: 1", &probe),
            Err(ConfigError::TextFormatParse(_))
        ));

        // Unknown nested field
        assert!(matches!(
            load_from_str_with_probe("storage { sqlite { no_such_knob: 42 } }", &probe),
            Err(ConfigError::TextFormatParse(_))
        ));

        // Open-enum numeric 99 rejected
        assert!(matches!(
            load_from_str_with_probe("logging { level: 99 }", &probe),
            Err(ConfigError::InvalidEnumValue {
                field: "logging.level",
                value: 99
            })
        ));
        assert!(matches!(
            load_from_str_with_probe("storage { sqlite { synchronous: 99 } }", &probe),
            Err(ConfigError::InvalidEnumValue {
                field: "storage.sqlite.synchronous",
                value: 99
            })
        ));

        // Lowercase enum identifier rejected
        assert!(matches!(
            load_from_str_with_probe("logging { level: info }", &probe),
            Err(ConfigError::TextFormatParse(_))
        ));

        // Defense-in-depth unknown field check catches wire-level unknown fields on root and nested messages
        let desc = config_message_descriptor().unwrap();
        let wire_with_unknown = b"\xf8\x07\x01"; // root field 127 varint 1
        let dyn_msg = DynamicMessage::decode(desc.clone(), wire_with_unknown.as_slice()).unwrap();
        assert!(matches!(
            assert_no_unknown_fields(&dyn_msg),
            Err(ConfigError::UnknownField {
                field_number: 127,
                ..
            })
        ));
        let wire_with_nested_unknown = b"\x0a\x03\xf8\x07\x01"; // Config.storage (field 1) -> unknown field 127
        let dyn_nested = DynamicMessage::decode(desc, wire_with_nested_unknown.as_slice()).unwrap();
        assert!(matches!(
            assert_no_unknown_fields(&dyn_nested),
            Err(ConfigError::UnknownField {
                ref message,
                field_number: 127,
            }) if message == "btindexer.config.v1.StorageConfig"
        ));
    }

    #[test]
    fn load_from_str_probes_resolved_hybrid_storage_paths_before_auto_tuning() {
        let probe = FixedProbe::with_search(
            16 * 1024 * MIB,
            16,
            StorageKind::Hdd,
            StorageKind::Ssd,
            StorageKind::Hdd,
        );
        let input = r#"
            storage {
              data_dir: "/var/lib/btindexer"
              metadata_db_path: "/mnt/hdd/btindexer/metadata.db"
              derived_dir: "/mnt/nvme/btindexer/derived"
              search_index_dir: "/mnt/hdd/btindexer/search_index"
            }
        "#;

        let outcome = load_from_str_with_probe(input, &probe).unwrap();
        assert_eq!(
            *probe.observed_paths.borrow(),
            Some((
                PathBuf::from("/mnt/hdd/btindexer/metadata.db"),
                PathBuf::from("/mnt/nvme/btindexer/derived"),
                PathBuf::from("/mnt/hdd/btindexer/search_index"),
            ))
        );
        // Hybrid tuning: SQLite tuned for HDD, Fjall tuned for SSD, Search tuned for HDD + 16 GiB RAM
        assert_eq!(outcome.config.storage.sqlite.page_size.as_u32(), 32_768);
        assert_eq!(outcome.config.storage.fjall.compaction_workers.get(), 4);
        match &outcome.config.search {
            SearchConfigResolved::Enabled(search) => {
                assert_eq!(search.writer_memory_mb.as_mb(), 256);
                assert_eq!(search.merge_threads.get(), 1);
            }
            SearchConfigResolved::Disabled => panic!("expected SearchConfigResolved::Enabled"),
        }
    }

    #[test]
    fn cross_host_round_trip_invariance_preserves_hdd_resolved_config_on_ssd_host() {
        let hdd_probe = FixedProbe::new(2 * 1024 * MIB, 4, StorageKind::Hdd, StorageKind::Hdd);
        let ssd_probe = FixedProbe::new(64 * 1024 * MIB, 32, StorageKind::Ssd, StorageKind::Ssd);

        for raw_input in [
            "",
            "dht { disable_ipv4: true }\nmetainfo { disable_tcp: true }\napi { disable_api: true }\n",
            "dht { disable_ipv6: true }\nmetainfo { disable_utp: true }\napi { listen_unix: \"/tmp/bt.sock\" }\n",
            "dht { disable_node_persistence: true }\n",
            "dht { persisted_nodes_path: \"/var/lib/bt/custom.pb\" max_persisted_nodes_per_family: 1234 }\n",
            "crawler { filter { max_files_per_torrent: 0 min_name_length: 0 min_total_size_bytes: 0 } }\n",
            "search { disable_search_index: true }\n",
            "api { web_ui_dir: \"/srv/btindexer/web ui\" }\n",
            "api { listen_unix: \"/tmp/bt.sock\" web_ui_dir: \"./webui\" }\n",
            "storage { search_index_dir: \"/mnt/idx\" }\nsearch { writer_memory_mb: 128 merge_threads: 3 commit_batch_size: 500 commit_interval_secs: 15 rebuild_commit_batch_size: 10000 max_indexed_name_tokens: 128 max_indexed_file_tokens: 1024 max_token_bytes: 48 name_boost: 3.5 default_ranked_limit: 50 max_ranked_limit: 5000 hydration_batch_size: 128 }\n",
        ] {
            let hdd_outcome = load_from_str_with_probe(raw_input, &hdd_probe).unwrap();
            let dumped = hdd_outcome.config.to_textproto().unwrap();
            let reloaded_on_ssd = load_from_str_with_probe(&dumped, &ssd_probe).unwrap();
            assert_eq!(
                reloaded_on_ssd.config, hdd_outcome.config,
                "round-trip mismatch for input:\n{raw_input}\ndumped:\n{dumped}"
            );
        }

        // Spot check variant preservation on round-trip
        let v6_utp_disabled_api = load_from_str_with_probe(
            "dht { disable_ipv4: true }\nmetainfo { disable_tcp: true }\napi { disable_api: true }\nsearch { disable_search_index: true }\n",
            &hdd_probe,
        )
        .unwrap();
        assert!(matches!(
            v6_utp_disabled_api.config.dht.ip_families,
            IpFamilies::V6Only(_)
        ));
        assert!(matches!(
            v6_utp_disabled_api.config.metainfo.transports,
            PeerTransports::UtpOnly(_)
        ));
        assert_eq!(v6_utp_disabled_api.config.api, ApiConfigResolved::Disabled);
        assert_eq!(
            v6_utp_disabled_api.config.search,
            SearchConfigResolved::Disabled
        );
    }

    #[test]
    fn default_config_candidates_respects_absolute_xdg_home_and_system_fallback() {
        let sys = PathBuf::from(SYSTEM_CONFIG_PATH);
        #[cfg(windows)]
        let (xdg_space, xdg_plain, home_abs, custom_sys_raw) = (
            r"C:\tmp\xdg config",
            r"C:\tmp\xdg",
            r"C:\Users\alice",
            r"C:\opt\btindexer\btindexer.textproto",
        );
        #[cfg(not(windows))]
        let (xdg_space, xdg_plain, home_abs, custom_sys_raw) = (
            "/tmp/xdg config",
            "/tmp/xdg",
            "/home/alice",
            "/opt/btindexer/btindexer.textproto",
        );

        let expected_xdg_space = Path::new(xdg_space)
            .join("btindexer")
            .join(DEFAULT_CONFIG_FILENAME);
        let expected_xdg_plain = Path::new(xdg_plain)
            .join("btindexer")
            .join(DEFAULT_CONFIG_FILENAME);
        let expected_home = Path::new(home_abs)
            .join(".config")
            .join("btindexer")
            .join(DEFAULT_CONFIG_FILENAME);

        // 1. Absolute XDG takes precedence over absolute HOME.
        assert_eq!(
            default_config_candidates(Some(OsStr::new(xdg_space)), Some(OsStr::new(home_abs))),
            vec![expected_xdg_space, sys.clone()]
        );

        // 2. Relative or empty XDG falls back to absolute HOME.
        for bad_xdg in [None, Some(OsStr::new("")), Some(OsStr::new("relative/xdg"))] {
            assert_eq!(
                default_config_candidates(bad_xdg, Some(OsStr::new(home_abs))),
                vec![expected_home.clone(), sys.clone()]
            );
        }

        // 3. Relative/empty HOME is ignored -> system path only.
        for bad_home in [None, Some(OsStr::new("")), Some(OsStr::new("home/alice"))] {
            assert_eq!(default_config_candidates(None, bad_home), vec![sys.clone()]);
            assert_eq!(
                default_config_candidates(Some(OsStr::new("relative/xdg")), bad_home),
                vec![sys.clone()]
            );
        }

        // 4. `default_config_candidates_with_system` supports custom and omitted system paths,
        // and matches `default_config_candidates` when passed `SYSTEM_CONFIG_PATH`.
        let custom_sys = Path::new(custom_sys_raw);
        assert_eq!(
            default_config_candidates_with_system(
                Some(OsStr::new(xdg_plain)),
                Some(OsStr::new(home_abs)),
                Some(custom_sys),
            ),
            vec![expected_xdg_plain.clone(), custom_sys.to_path_buf()]
        );
        assert_eq!(
            default_config_candidates_with_system(
                Some(OsStr::new(xdg_plain)),
                Some(OsStr::new(home_abs)),
                None,
            ),
            vec![expected_xdg_plain]
        );
        assert_eq!(
            default_config_candidates_with_system(None, None, None),
            Vec::<PathBuf>::new()
        );
        assert_eq!(
            default_config_candidates_with_system(
                None,
                Some(OsStr::new(home_abs)),
                Some(Path::new(SYSTEM_CONFIG_PATH)),
            ),
            default_config_candidates(None, Some(OsStr::new(home_abs)))
        );
    }

    #[test]
    fn load_with_default_paths_and_probe_precedence_and_defaults() {
        let dir = tempfile::Builder::new()
            .prefix("bt-config discovery ")
            .tempdir()
            .unwrap();
        let probe = FixedProbe::new(2 * 1024 * MIB, 4, StorageKind::Hdd, StorageKind::Hdd);

        let write_data_dir_cfg = |name: &str, data_dir: &Path| -> PathBuf {
            let p = dir.path().join(name);
            fs::write(
                &p,
                format!("storage {{ data_dir: {:?} }}\n", data_dir.to_string_lossy()),
            )
            .unwrap();
            p
        };

        let explicit_data = dir.path().join("explicit_data");
        let env_data = dir.path().join("env_data");
        let cand1_data = dir.path().join("cand1_data");
        let cand2_data = dir.path().join("cand2_data");

        let explicit_cfg = write_data_dir_cfg("explicit.textproto", &explicit_data);
        let env_cfg = write_data_dir_cfg("env.textproto", &env_data);
        let cand1_cfg = write_data_dir_cfg("cand1.textproto", &cand1_data);
        let cand2_cfg = write_data_dir_cfg("cand2.textproto", &cand2_data);
        let missing_cand = dir.path().join("absent.textproto");

        // Precedence: --config > BTINDEXER_CONFIG > candidate 1 > candidate 2 > BuiltinDefaults
        let candidates = [cand1_cfg.clone(), cand2_cfg.clone()];
        let (outcome, source) = load_with_default_paths_and_probe(
            Some(&explicit_cfg),
            Some(env_cfg.as_os_str()),
            &candidates,
            &probe,
        )
        .unwrap();
        assert_eq!(source, ConfigSource::Explicit(explicit_cfg));
        assert_eq!(outcome.config.storage.data_dir, explicit_data);

        let (outcome, source) =
            load_with_default_paths_and_probe(None, Some(env_cfg.as_os_str()), &candidates, &probe)
                .unwrap();
        assert_eq!(source, ConfigSource::EnvVar(env_cfg));
        assert_eq!(outcome.config.storage.data_dir, env_data);

        // Empty BTINDEXER_CONFIG is ignored and falls through to candidate 1.
        let (outcome, source) =
            load_with_default_paths_and_probe(None, Some(OsStr::new("")), &candidates, &probe)
                .unwrap();
        assert_eq!(source, ConfigSource::Discovered(cand1_cfg));
        assert_eq!(outcome.config.storage.data_dir, cand1_data);

        // Absent candidate 1 advances to candidate 2.
        let (outcome, source) = load_with_default_paths_and_probe(
            None,
            None,
            &[missing_cand.clone(), cand2_cfg.clone()],
            &probe,
        )
        .unwrap();
        assert_eq!(source, ConfigSource::Discovered(cand2_cfg));
        assert_eq!(outcome.config.storage.data_dir, cand2_data);

        // All candidates absent -> BuiltinDefaults.
        let (outcome, source) = load_with_default_paths_and_probe(
            None,
            None,
            std::slice::from_ref(&missing_cand),
            &probe,
        )
        .unwrap();
        assert_eq!(source, ConfigSource::BuiltinDefaults);
        assert_eq!(
            outcome.config.storage.data_dir,
            PathBuf::from(crate::resolved::DEFAULT_DATA_DIR)
        );
    }

    #[test]
    fn load_with_default_paths_and_probe_fails_fast_on_broken_inputs() {
        let dir = tempfile::Builder::new()
            .prefix("bt-config fail-fast ")
            .tempdir()
            .unwrap();
        let probe = FixedProbe::new(2 * 1024 * MIB, 4, StorageKind::Hdd, StorageKind::Hdd);

        let fallback_cand = dir.path().join("fallback.textproto");
        fs::write(&fallback_cand, "").unwrap();
        let candidates = std::slice::from_ref(&fallback_cand);

        // 1. Missing or malformed BTINDEXER_CONFIG fails fast even when valid candidates exist.
        let missing_env = dir.path().join("missing_env.textproto");
        assert!(matches!(
            load_with_default_paths_and_probe(
                None,
                Some(missing_env.as_os_str()),
                candidates,
                &probe,
            ),
            Err(ConfigError::Io { path, .. }) if path == missing_env
        ));

        let bad_env = dir.path().join("bad_env.textproto");
        fs::write(&bad_env, "unknown_field: 1\n").unwrap();
        assert!(matches!(
            load_with_default_paths_and_probe(None, Some(bad_env.as_os_str()), candidates, &probe),
            Err(ConfigError::TextFormatParse(_))
        ));

        // 2. Malformed or directory discovered candidate fails fast (no silent skip to fallback).
        let bad_cand = dir.path().join("bad_cand.textproto");
        fs::write(&bad_cand, "not valid textproto {{{\n").unwrap();
        assert!(matches!(
            load_with_default_paths_and_probe(
                None,
                None,
                &[bad_cand, fallback_cand.clone()],
                &probe,
            ),
            Err(ConfigError::TextFormatParse(_))
        ));

        let dir_cand = dir.path().join("dir_cand.textproto");
        fs::create_dir(&dir_cand).unwrap();
        assert!(matches!(
            load_with_default_paths_and_probe(
                None,
                None,
                &[dir_cand, fallback_cand.clone()],
                &probe,
            ),
            Err(ConfigError::IsDirectory { .. })
        ));

        // 3. Dangling symlink candidate fails fast (does NOT silently skip to fallback or defaults).
        #[cfg(unix)]
        {
            let dangling = dir.path().join("dangling.textproto");
            std::os::unix::fs::symlink(dir.path().join("nonexistent_target.textproto"), &dangling)
                .unwrap();
            assert!(matches!(
                load_with_default_paths_and_probe(
                    None,
                    None,
                    &[dangling.clone(), fallback_cand],
                    &probe,
                ),
                Err(ConfigError::Io { path, ref source })
                    if path == dangling && source.kind() == std::io::ErrorKind::NotFound
            ));
        }
    }
}
