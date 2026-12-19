use std::path::{Component, Path, PathBuf};

use crate::error::ConfigError;
pub use crate::path_safety::is_same_or_descendant;
use crate::path_safety::{is_same_or_descendant_normalized, lexical_normalize};
use crate::proto;

use super::network::{DhtConfigResolved, NodePersistenceConfig};
use super::search_api::{ApiConfigResolved, ApiListeners};
use super::storage::StorageConfigResolved;

/// Default root data directory when `storage.data_dir` is omitted.
pub const DEFAULT_DATA_DIR: &str = "./data";

/// Default directory name inside `storage.data_dir` for the Tantivy search index.
pub const DEFAULT_SEARCH_INDEX_DIRNAME: &str = "search_index";

pub(super) fn validate_and_resolve_storage_paths(
    raw: Option<&proto::StorageConfig>,
) -> Result<(PathBuf, PathBuf, PathBuf, PathBuf), ConfigError> {
    let data_dir_str = match raw.and_then(|s| s.data_dir.as_deref()) {
        Some(v) => {
            validate_storage_path_str(v, "storage.data_dir")?;
            v
        }
        None => DEFAULT_DATA_DIR,
    };
    let data_dir = PathBuf::from(data_dir_str);

    let metadata_db_path = match raw.and_then(|s| s.metadata_db_path.as_deref()) {
        Some(v) => {
            validate_storage_path_str(v, "storage.metadata_db_path")?;
            PathBuf::from(v)
        }
        None => data_dir.join("metadata.db"),
    };

    let derived_dir = match raw.and_then(|s| s.derived_dir.as_deref()) {
        Some(v) => {
            validate_storage_path_str(v, "storage.derived_dir")?;
            PathBuf::from(v)
        }
        None => data_dir.join("derived"),
    };

    let search_index_dir = match raw.and_then(|s| s.search_index_dir.as_deref()) {
        Some(v) => {
            validate_storage_path_str(v, "storage.search_index_dir")?;
            PathBuf::from(v)
        }
        None => data_dir.join(DEFAULT_SEARCH_INDEX_DIRNAME),
    };

    let norm_data = lexical_normalize(&data_dir);
    let entries = collect_labeled_runtime_paths(&RuntimePathInputs {
        metadata_db_path: &metadata_db_path,
        derived_dir: &derived_dir,
        search_index_dir: &search_index_dir,
        unix_socket_path: None,
        persisted_nodes_path: None,
    });
    validate_runtime_path_matrix(&norm_data, &data_dir, &entries)?;

    Ok((data_dir, metadata_db_path, derived_dir, search_index_dir))
}

fn validate_storage_path_str(raw: &str, field: &'static str) -> Result<(), ConfigError> {
    if raw.trim().is_empty() {
        return Err(ConfigError::InvalidStoragePath {
            field,
            reason: "path must not be empty or whitespace-only".to_owned(),
        });
    }
    if raw.contains('\0') {
        return Err(ConfigError::InvalidStoragePath {
            field,
            reason: "path must not contain interior NUL bytes".to_owned(),
        });
    }
    Ok(())
}

pub(super) fn validate_persisted_nodes_path_str(raw: &str) -> Result<(), ConfigError> {
    const FIELD: &str = "dht.persisted_nodes_path";
    if raw.trim().is_empty() {
        return Err(ConfigError::InvalidStoragePath {
            field: FIELD,
            reason: "path must not be empty or whitespace-only".to_owned(),
        });
    }
    if raw.contains('\0') {
        return Err(ConfigError::InvalidStoragePath {
            field: FIELD,
            reason: "path must not contain interior NUL bytes".to_owned(),
        });
    }
    if raw.ends_with('/') || raw.ends_with('\\') {
        return Err(ConfigError::InvalidStoragePath {
            field: FIELD,
            reason: "path must not end with '/' or '\\'".to_owned(),
        });
    }
    if raw == "." || raw.ends_with("/.") || raw.ends_with("\\.") {
        return Err(ConfigError::InvalidStoragePath {
            field: FIELD,
            reason: "path must refer to a file, not a directory".to_owned(),
        });
    }
    let path = Path::new(raw);
    if !matches!(path.components().next_back(), Some(Component::Normal(_)))
        || lexical_normalize(path).file_name().is_none()
    {
        return Err(ConfigError::InvalidStoragePath {
            field: FIELD,
            reason: "path must end with a file name".to_owned(),
        });
    }
    Ok(())
}

fn append_path_suffix(base: &Path, suffix: &str) -> PathBuf {
    let mut os = base.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn lock_sidecar_if_named(norm_dir: &Path) -> Option<PathBuf> {
    norm_dir
        .file_name()
        .map(|_| append_path_suffix(norm_dir, ".lock"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuntimePathGroup {
    Metadata,
    Derived,
    SearchIndex,
    ApiUnixSocket,
    DhtPersistedNodes,
}

struct LabeledRuntimePath {
    group: RuntimePathGroup,
    norm: PathBuf,
    label: &'static str,
    raw: PathBuf,
}

struct RuntimePathInputs<'a> {
    metadata_db_path: &'a Path,
    derived_dir: &'a Path,
    search_index_dir: &'a Path,
    unix_socket_path: Option<&'a Path>,
    persisted_nodes_path: Option<&'a Path>,
}

#[derive(Clone, Copy)]
struct DirLockSpec {
    group: RuntimePathGroup,
    dir_label: &'static str,
    lock_label: &'static str,
}

#[derive(Clone, Copy)]
struct PathRef<'a> {
    norm: &'a Path,
    label: &'a str,
    raw: &'a Path,
}

fn append_sqlite_path_and_sidecars(out: &mut Vec<LabeledRuntimePath>, raw_meta: &Path) {
    let norm_meta = lexical_normalize(raw_meta);
    let has_name = norm_meta.file_name().is_some();
    out.push(LabeledRuntimePath {
        group: RuntimePathGroup::Metadata,
        norm: norm_meta.clone(),
        label: "storage.metadata_db_path",
        raw: raw_meta.to_path_buf(),
    });
    if has_name {
        for suffix in ["-wal", "-shm", "-journal"] {
            let sidecar = append_path_suffix(&norm_meta, suffix);
            out.push(LabeledRuntimePath {
                group: RuntimePathGroup::Metadata,
                norm: sidecar.clone(),
                label: "SQLite sidecar path",
                raw: sidecar,
            });
        }
    }
}

fn append_dir_and_lock(out: &mut Vec<LabeledRuntimePath>, spec: DirLockSpec, raw_dir: &Path) {
    let norm_dir = lexical_normalize(raw_dir);
    let lock = lock_sidecar_if_named(&norm_dir);
    out.push(LabeledRuntimePath {
        group: spec.group,
        norm: norm_dir,
        label: spec.dir_label,
        raw: raw_dir.to_path_buf(),
    });
    if let Some(lock) = lock {
        out.push(LabeledRuntimePath {
            group: spec.group,
            norm: lock.clone(),
            label: spec.lock_label,
            raw: lock,
        });
    }
}

fn collect_labeled_runtime_paths(inputs: &RuntimePathInputs<'_>) -> Vec<LabeledRuntimePath> {
    let mut out = Vec::with_capacity(10);
    append_sqlite_path_and_sidecars(&mut out, inputs.metadata_db_path);
    append_dir_and_lock(
        &mut out,
        DirLockSpec {
            group: RuntimePathGroup::Derived,
            dir_label: "storage.derived_dir",
            lock_label: "derived_dir lock path",
        },
        inputs.derived_dir,
    );
    append_dir_and_lock(
        &mut out,
        DirLockSpec {
            group: RuntimePathGroup::SearchIndex,
            dir_label: "storage.search_index_dir",
            lock_label: "search_index_dir lock path",
        },
        inputs.search_index_dir,
    );
    if let Some(unix_path) = inputs.unix_socket_path {
        out.push(LabeledRuntimePath {
            group: RuntimePathGroup::ApiUnixSocket,
            norm: lexical_normalize(unix_path),
            label: "api.listen_unix",
            raw: unix_path.to_path_buf(),
        });
    }
    if let Some(persisted_path) = inputs.persisted_nodes_path {
        out.push(LabeledRuntimePath {
            group: RuntimePathGroup::DhtPersistedNodes,
            norm: lexical_normalize(persisted_path),
            label: "dht.persisted_nodes_path",
            raw: persisted_path.to_path_buf(),
        });
    }
    out
}

fn validate_runtime_path_matrix(
    norm_data_dir: &Path,
    raw_data_dir: &Path,
    entries: &[LabeledRuntimePath],
) -> Result<(), ConfigError> {
    // Directional rule against `storage.data_dir`: runtime paths may live as strict
    // descendants inside `data_dir`, but must never equal or contain `data_dir`.
    for entry in entries {
        if entry.norm == norm_data_dir
            || is_same_or_descendant_normalized(norm_data_dir, &entry.norm)
        {
            return Err(ConfigError::StoragePathConflict {
                reason: format!(
                    "{} ('{}') conflicts with storage.data_dir ('{}')",
                    entry.label,
                    entry.raw.display(),
                    raw_data_dir.display()
                ),
            });
        }
    }

    // Bidirectional disjointness across all distinct subsystem groups.
    for (idx, a) in entries.iter().enumerate() {
        for b in &entries[idx + 1..] {
            if a.group != b.group {
                check_bidirectional_path_conflict(
                    PathRef {
                        norm: &a.norm,
                        label: a.label,
                        raw: &a.raw,
                    },
                    PathRef {
                        norm: &b.norm,
                        label: b.label,
                        raw: &b.raw,
                    },
                )?;
            }
        }
    }

    Ok(())
}

fn check_bidirectional_path_conflict(a: PathRef<'_>, b: PathRef<'_>) -> Result<(), ConfigError> {
    if is_same_or_descendant_normalized(a.norm, b.norm)
        || is_same_or_descendant_normalized(b.norm, a.norm)
    {
        return Err(ConfigError::StoragePathConflict {
            reason: format!(
                "{} ('{}') conflicts with {} ('{}')",
                a.label,
                a.raw.display(),
                b.label,
                b.raw.display()
            ),
        });
    }
    Ok(())
}

fn api_unix_socket_path(api: &ApiConfigResolved) -> Option<&Path> {
    match api {
        ApiConfigResolved::Enabled {
            listeners: ApiListeners::UnixOnly(unix) | ApiListeners::Both { unix, .. },
            ..
        } => Some(unix.path.as_path()),
        ApiConfigResolved::Disabled
        | ApiConfigResolved::Enabled {
            listeners: ApiListeners::TcpOnly(_),
            ..
        } => None,
    }
}

fn dht_persisted_nodes_path(dht: &DhtConfigResolved) -> Option<&Path> {
    match &dht.node_persistence {
        NodePersistenceConfig::Enabled { path, .. } => Some(path.as_path()),
        NodePersistenceConfig::Disabled => None,
    }
}

/// Collects all protected runtime paths (`data_dir`, SQLite DB + sidecars, `derived_dir` + `.lock`,
/// `search_index_dir` + `.lock`, enabled DHT persisted nodes path, and enabled API Unix socket)
/// that must never overlap static web assets.
#[must_use]
pub fn collect_protected_runtime_paths(
    storage: &StorageConfigResolved,
    dht: &DhtConfigResolved,
    api: &ApiConfigResolved,
) -> Vec<(&'static str, PathBuf)> {
    let entries = collect_labeled_runtime_paths(&RuntimePathInputs {
        metadata_db_path: &storage.metadata_db_path,
        derived_dir: &storage.derived_dir,
        search_index_dir: &storage.search_index_dir,
        unix_socket_path: api_unix_socket_path(api),
        persisted_nodes_path: dht_persisted_nodes_path(dht),
    });
    let mut paths = Vec::with_capacity(entries.len() + 1);
    paths.push(("storage.data_dir", storage.data_dir.clone()));
    for entry in entries {
        paths.push((entry.label, entry.raw));
    }
    paths
}

/// Validates that `web_ui_dir` does not lexically equal, sit inside, or contain any protected
/// runtime storage, persistence, lock, sidecar, or Unix socket path.
///
/// # Errors
///
/// Returns [`ConfigError::StoragePathConflict`] if `web_ui_dir` overlaps any protected path after
/// lexical normalization.
pub fn validate_web_ui_dir_no_storage_overlap(
    web_ui_dir: &Path,
    storage: &StorageConfigResolved,
    dht: &DhtConfigResolved,
    api: &ApiConfigResolved,
) -> Result<(), ConfigError> {
    let norm_web_ui = lexical_normalize(web_ui_dir);
    for (label, protected_path) in collect_protected_runtime_paths(storage, dht, api) {
        let norm_protected = lexical_normalize(&protected_path);
        check_bidirectional_path_conflict(
            PathRef {
                norm: &norm_web_ui,
                label: "api.web_ui_dir",
                raw: web_ui_dir,
            },
            PathRef {
                norm: &norm_protected,
                label,
                raw: &protected_path,
            },
        )?;
    }
    Ok(())
}

pub(super) fn validate_cross_subsystem_paths(
    storage: &StorageConfigResolved,
    dht: &DhtConfigResolved,
    api: &ApiConfigResolved,
) -> Result<(), ConfigError> {
    let norm_data = lexical_normalize(&storage.data_dir);
    let entries = collect_labeled_runtime_paths(&RuntimePathInputs {
        metadata_db_path: &storage.metadata_db_path,
        derived_dir: &storage.derived_dir,
        search_index_dir: &storage.search_index_dir,
        unix_socket_path: api_unix_socket_path(api),
        persisted_nodes_path: dht_persisted_nodes_path(dht),
    });
    validate_runtime_path_matrix(&norm_data, &storage.data_dir, &entries)
}
