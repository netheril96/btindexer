use std::fs::File;
use std::io::Read;
use std::path::Path;

use prost_reflect::text_format::FormatOptions;
use prost_reflect::{DynamicMessage, MessageDescriptor, ReflectMessage, Value};

use crate::descriptor_pool;
use crate::error::ConfigError;
use crate::hardware::{HostProbe, HostResources, SysHostProbe};
use crate::proto;
use crate::resolved::{ResolvedConfig, resolve_storage_paths, resolve_with_resources};

/// Maximum accepted configuration file size (`4 MiB`).
pub const MAX_CONFIG_BYTES: usize = 4 * 1024 * 1024;

/// Combined result of loading configuration and probing host resources.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadOutcome {
    pub config: ResolvedConfig,
    pub host: HostResources,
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
    let file = File::open(path).map_err(|source| ConfigError::Io {
        path: path.to_path_buf(),
        source,
    })?;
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
    let (metadata_db_path, derived_dir) = resolve_storage_paths(&raw)?;
    let host = probe.probe(&metadata_db_path, &derived_dir);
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
    use crate::resolved::{ApiConfigResolved, IpFamilies, PeerTransports};

    struct FixedProbe {
        ram_bytes: u64,
        cpus: NonZeroUsize,
        metadata_storage: StorageKind,
        derived_storage: StorageKind,
        observed_paths: RefCell<Option<(PathBuf, PathBuf)>>,
    }

    impl FixedProbe {
        fn new(
            ram_bytes: u64,
            cpus: usize,
            metadata_storage: StorageKind,
            derived_storage: StorageKind,
        ) -> Self {
            Self {
                ram_bytes,
                cpus: NonZeroUsize::new(cpus).unwrap(),
                metadata_storage,
                derived_storage,
                observed_paths: RefCell::new(None),
            }
        }
    }

    impl HostProbe for FixedProbe {
        fn probe(&self, metadata_path: &Path, derived_path: &Path) -> HostResources {
            *self.observed_paths.borrow_mut() =
                Some((metadata_path.to_path_buf(), derived_path.to_path_buf()));
            HostResources {
                total_ram_bytes: self.ram_bytes,
                cpu_count: self.cpus,
                metadata_storage: self.metadata_storage,
                derived_storage: self.derived_storage,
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
        let probe = FixedProbe::new(16 * 1024 * MIB, 16, StorageKind::Hdd, StorageKind::Ssd);
        let input = r#"
            storage {
              data_dir: "/var/lib/btindexer"
              metadata_db_path: "/mnt/hdd/btindexer/metadata.db"
              derived_dir: "/mnt/nvme/btindexer/derived"
            }
        "#;

        let outcome = load_from_str_with_probe(input, &probe).unwrap();
        assert_eq!(
            *probe.observed_paths.borrow(),
            Some((
                PathBuf::from("/mnt/hdd/btindexer/metadata.db"),
                PathBuf::from("/mnt/nvme/btindexer/derived"),
            ))
        );
        // Hybrid tuning: SQLite tuned for HDD, Fjall tuned for SSD
        assert_eq!(outcome.config.storage.sqlite.page_size.as_u32(), 32_768);
        assert_eq!(outcome.config.storage.fjall.compaction_workers.get(), 4);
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
            "dht { disable_ipv4: true }\nmetainfo { disable_tcp: true }\napi { disable_api: true }\n",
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
    }
}
