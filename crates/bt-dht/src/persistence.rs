//! Crash-safe atomic persistence and TOCTOU-hardened loading for `dht_nodes.pb`.

use std::collections::HashSet;
use std::fs;
use std::io::{self, Read as _, Write as _};
use std::num::NonZeroUsize;
use std::path::{Component, Path, PathBuf};

use bt_config::IpFamilies;
pub use bt_config::path_safety::normalize_parent_dir;
use bt_protocol::dht_nodes_proto::{
    DhtNodesProtoError, MAX_PERSISTED_NODES_FILE_BYTES, PersistedNodeSnapshot,
    decode_persisted_nodes, encode_persisted_nodes,
};
use tempfile::NamedTempFile;

use crate::addr::{CanonicalAddr, IpFamily, canonicalize_socket_addr};

/// Error returned when loading or saving persisted DHT contacts fails.
#[derive(Debug, thiserror::Error)]
pub enum NodePersistenceError {
    /// Target path failed lexical safety checks or points to a non-regular file (symlink, dir, FIFO, etc.).
    #[error("unsafe persistence path '{}': {reason}", path.display())]
    UnsafePath { path: PathBuf, reason: String },

    /// Persisted file exceeds [`MAX_PERSISTED_NODES_FILE_BYTES`].
    #[error(
        "persisted DHT nodes file '{}' exceeds maximum allowed size of {max_bytes} bytes",
        path.display()
    )]
    TooLarge { path: PathBuf, max_bytes: usize },

    /// Protobuf encoding, validation, or decoding error.
    #[error("invalid persisted DHT nodes protobuf payload: {0}")]
    Proto(#[from] DhtNodesProtoError),

    /// Underlying filesystem I/O error.
    #[error("I/O error on persisted DHT nodes file '{}': {source}", path.display())]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

/// Summary returned by [`save_persisted_nodes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SaveNodesReport {
    /// Number of node records written to disk (`0` when `skipped_empty` is `true`).
    pub written: usize,
    /// `true` when an empty snapshot was skipped to preserve an existing non-empty cache file.
    pub skipped_empty: bool,
}

/// Result returned by [`load_persisted_nodes`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoadedNodesOutcome {
    /// No persisted file exists at the configured path (clean cold start).
    Missing,
    /// Valid persisted contacts filtered and capped for the active IP families.
    Loaded {
        v4: Vec<CanonicalAddr>,
        v6: Vec<CanonicalAddr>,
        saved_at_unix: u64,
        discarded_unroutable_or_filtered: usize,
    },
}

impl LoadedNodesOutcome {
    /// Consumes the outcome and interleaves loaded IPv4 and IPv6 seed contacts fairly.
    #[must_use]
    pub fn into_interleaved_seeds(self) -> Vec<CanonicalAddr> {
        let Self::Loaded { v4, v6, .. } = self else {
            return Vec::new();
        };

        let mut out = Vec::with_capacity(v4.len() + v6.len());
        let mut iter_v4 = v4.into_iter();
        let mut iter_v6 = v6.into_iter();
        loop {
            match (iter_v4.next(), iter_v6.next()) {
                (Some(a), Some(b)) => {
                    out.push(a);
                    out.push(b);
                }
                (Some(a), None) => {
                    out.push(a);
                    out.extend(iter_v4);
                    break;
                }
                (None, Some(b)) => {
                    out.push(b);
                    out.extend(iter_v6);
                    break;
                }
                (None, None) => break,
            }
        }
        out
    }
}

/// Validates persistence file-path syntax and checks `fs::symlink_metadata` (if the target exists)
/// to reject symlinks, directories, FIFOs, sockets, device files, and file-under-file paths.
///
/// Returns `Ok(Some(metadata))` if an existing regular file is present, or `Ok(None)` if no
/// entry exists at `path`.
///
/// # Errors
///
/// Returns [`NodePersistenceError::UnsafePath`] on invalid path syntax, `NotADirectory`, or
/// non-regular target metadata, or [`NodePersistenceError::Io`] on other metadata failures.
pub fn validate_persistence_file_path(
    path: &Path,
) -> Result<Option<fs::Metadata>, NodePersistenceError> {
    validate_path_syntax(path)?;

    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if !meta.is_file() {
                return Err(NodePersistenceError::UnsafePath {
                    path: path.to_path_buf(),
                    reason: "target exists and is not a regular file".to_owned(),
                });
            }
            Ok(Some(meta))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            ensure_existing_ancestor_is_dir(path)?;
            Ok(None)
        }
        Err(err) if err.kind() == io::ErrorKind::NotADirectory => {
            Err(NodePersistenceError::UnsafePath {
                path: path.to_path_buf(),
                reason: "parent path component is not a directory".to_owned(),
            })
        }
        Err(source) => Err(NodePersistenceError::Io {
            path: path.to_path_buf(),
            source,
        }),
    }
}

/// Rejects paths whose nearest existing ancestor is not a directory.
///
/// On Windows, `symlink_metadata("dir\\regular.pb\\child.pb")` reports `ERROR_PATH_NOT_FOUND`
/// (`ErrorKind::NotFound`) rather than `ErrorKind::NotADirectory`. Checking the first existing
/// ancestor handles both platforms consistently (including nested paths beneath a regular file).
fn ensure_existing_ancestor_is_dir(path: &Path) -> Result<(), NodePersistenceError> {
    for ancestor in path.ancestors().skip(1) {
        if ancestor.as_os_str().is_empty() {
            break;
        }
        match fs::symlink_metadata(ancestor) {
            Ok(meta) => {
                let is_dir = if meta.file_type().is_symlink() {
                    fs::metadata(ancestor).is_ok_and(|target| target.is_dir())
                } else {
                    meta.is_dir()
                };
                if !is_dir {
                    return Err(NodePersistenceError::UnsafePath {
                        path: path.to_path_buf(),
                        reason: "parent path component is not a directory".to_owned(),
                    });
                }
                break;
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) if err.kind() == io::ErrorKind::NotADirectory => {
                return Err(NodePersistenceError::UnsafePath {
                    path: path.to_path_buf(),
                    reason: "parent path component is not a directory".to_owned(),
                });
            }
            Err(source) => {
                return Err(NodePersistenceError::Io {
                    path: path.to_path_buf(),
                    source,
                });
            }
        }
    }
    Ok(())
}

/// Atomically writes `snapshot` as binary protobuf to `path` via a sibling `NamedTempFile`,
/// `sync_all`, atomic rename, and best-effort Unix parent-directory `fsync`.
///
/// If `snapshot.nodes` is empty and a non-empty regular file already exists at `path`, skips
/// writing to avoid clobbering a warm cache after a brief startup/shutdown.
///
/// # Errors
///
/// Returns [`NodePersistenceError`] on unsafe paths, protobuf encoding errors, or filesystem I/O
/// failures.
pub fn save_persisted_nodes(
    path: &Path,
    snapshot: &PersistedNodeSnapshot,
) -> Result<SaveNodesReport, NodePersistenceError> {
    let existing_meta = validate_persistence_file_path(path)?;
    if snapshot.nodes.is_empty() && existing_meta.is_some_and(|meta| meta.len() > 0) {
        return Ok(SaveNodesReport {
            written: 0,
            skipped_empty: true,
        });
    }

    let encoded = encode_persisted_nodes(snapshot)?;
    let parent_dir = normalize_parent_dir(path);
    fs::create_dir_all(parent_dir).map_err(|source| NodePersistenceError::Io {
        path: parent_dir.to_path_buf(),
        source,
    })?;

    let mut tmp = NamedTempFile::new_in(parent_dir).map_err(|source| NodePersistenceError::Io {
        path: parent_dir.to_path_buf(),
        source,
    })?;
    tmp.write_all(&encoded)
        .map_err(|source| NodePersistenceError::Io {
            path: tmp.path().to_path_buf(),
            source,
        })?;
    tmp.as_file()
        .sync_all()
        .map_err(|source| NodePersistenceError::Io {
            path: tmp.path().to_path_buf(),
            source,
        })?;
    tmp.persist(path).map_err(|err| NodePersistenceError::Io {
        path: path.to_path_buf(),
        source: err.error,
    })?;

    #[cfg(unix)]
    if let Ok(dir) = fs::File::open(parent_dir) {
        let _ = dir.sync_all();
    }

    Ok(SaveNodesReport {
        written: snapshot.nodes.len(),
        skipped_empty: false,
    })
}

/// Safely loads and validates persisted DHT contacts from `path` with atomic `O_NOFOLLOW` +
/// `O_NONBLOCK` open (on Unix), FD-bound metadata verification, and size-bound checks, filtering
/// by routability and `families`, deduplicating, and capping each family to `max_per_family`.
///
/// # Errors
///
/// Returns [`NodePersistenceError`] on unsafe paths (symlinks, directories, FIFOs, etc.),
/// oversized files (`> 8 MiB`), malformed protobuf payloads, or filesystem I/O errors.
pub fn load_persisted_nodes(
    path: &Path,
    families: &IpFamilies,
    max_per_family: NonZeroUsize,
) -> Result<LoadedNodesOutcome, NodePersistenceError> {
    let Some(file) = open_persisted_file_no_toctou(path)? else {
        return Ok(LoadedNodesOutcome::Missing);
    };

    let file_meta = file.metadata().map_err(|source| NodePersistenceError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if !file_meta.file_type().is_file() {
        return Err(NodePersistenceError::UnsafePath {
            path: path.to_path_buf(),
            reason: "target is not a regular file".to_owned(),
        });
    }

    let max_u64 = u64::try_from(MAX_PERSISTED_NODES_FILE_BYTES).unwrap_or(u64::MAX);
    if file_meta.len() > max_u64 {
        return Err(NodePersistenceError::TooLarge {
            path: path.to_path_buf(),
            max_bytes: MAX_PERSISTED_NODES_FILE_BYTES,
        });
    }

    let cap_hint = usize::try_from(file_meta.len())
        .unwrap_or(0)
        .min(MAX_PERSISTED_NODES_FILE_BYTES);
    let mut buf = Vec::with_capacity(cap_hint);
    file.take(max_u64.saturating_add(1))
        .read_to_end(&mut buf)
        .map_err(|source| NodePersistenceError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    if buf.len() > MAX_PERSISTED_NODES_FILE_BYTES {
        return Err(NodePersistenceError::TooLarge {
            path: path.to_path_buf(),
            max_bytes: MAX_PERSISTED_NODES_FILE_BYTES,
        });
    }

    let decoded = decode_persisted_nodes(&buf)?;
    let (allow_v4, allow_v6) = match families {
        IpFamilies::V4Only(_) => (true, false),
        IpFamilies::V6Only(_) => (false, true),
        IpFamilies::DualStack { .. } => (true, true),
    };

    let cap = max_per_family.get();
    let mut v4 = Vec::new();
    let mut v6 = Vec::new();
    let mut seen = HashSet::new();
    let mut discarded_unroutable_or_filtered: usize = 0;

    for entry in decoded.nodes {
        let addr = canonicalize_socket_addr(entry.addr);
        if !addr.is_routable_peer() {
            discarded_unroutable_or_filtered += 1;
            continue;
        }
        match addr.family() {
            IpFamily::V4 => {
                if !allow_v4 {
                    discarded_unroutable_or_filtered += 1;
                    continue;
                }
                if seen.insert(addr) && v4.len() < cap {
                    v4.push(addr);
                }
            }
            IpFamily::V6 => {
                if !allow_v6 {
                    discarded_unroutable_or_filtered += 1;
                    continue;
                }
                if seen.insert(addr) && v6.len() < cap {
                    v6.push(addr);
                }
            }
        }
    }

    Ok(LoadedNodesOutcome::Loaded {
        v4,
        v6,
        saved_at_unix: decoded.saved_at_unix,
        discarded_unroutable_or_filtered,
    })
}

#[cfg(unix)]
fn open_persisted_file_no_toctou(path: &Path) -> Result<Option<fs::File>, NodePersistenceError> {
    use std::os::unix::fs::OpenOptionsExt as _;

    validate_path_syntax(path)?;
    match fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => Ok(Some(file)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) if err.kind() == io::ErrorKind::NotADirectory => {
            Err(NodePersistenceError::UnsafePath {
                path: path.to_path_buf(),
                reason: "parent path component is not a directory".to_owned(),
            })
        }
        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => {
            Err(NodePersistenceError::UnsafePath {
                path: path.to_path_buf(),
                reason: "target is a symlink (O_NOFOLLOW)".to_owned(),
            })
        }
        Err(err) if err.raw_os_error() == Some(libc::ENXIO) => {
            Err(NodePersistenceError::UnsafePath {
                path: path.to_path_buf(),
                reason: "target exists and is not a regular file".to_owned(),
            })
        }
        Err(source) => Err(NodePersistenceError::Io {
            path: path.to_path_buf(),
            source,
        }),
    }
}

#[cfg(not(unix))]
fn open_persisted_file_no_toctou(path: &Path) -> Result<Option<fs::File>, NodePersistenceError> {
    if validate_persistence_file_path(path)?.is_none() {
        return Ok(None);
    }

    match fs::File::open(path) {
        Ok(file) => Ok(Some(file)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(NodePersistenceError::Io {
            path: path.to_path_buf(),
            source,
        }),
    }
}

fn validate_path_syntax(path: &Path) -> Result<(), NodePersistenceError> {
    let raw_bytes = path.as_os_str().as_encoded_bytes();
    if raw_bytes.is_empty() {
        return Err(NodePersistenceError::UnsafePath {
            path: path.to_path_buf(),
            reason: "path must not be empty".to_owned(),
        });
    }
    if raw_bytes.contains(&b'\0') {
        return Err(NodePersistenceError::UnsafePath {
            path: path.to_path_buf(),
            reason: "path must not contain interior NUL bytes".to_owned(),
        });
    }
    if raw_bytes.ends_with(b"/") || raw_bytes.ends_with(b"\\") {
        return Err(NodePersistenceError::UnsafePath {
            path: path.to_path_buf(),
            reason: "path must not end with '/' or '\\'".to_owned(),
        });
    }
    if raw_bytes == b"." || raw_bytes.ends_with(b"/.") || raw_bytes.ends_with(b"\\.") {
        return Err(NodePersistenceError::UnsafePath {
            path: path.to_path_buf(),
            reason: "path must refer to a file, not a directory".to_owned(),
        });
    }
    if !matches!(path.components().next_back(), Some(Component::Normal(_)))
        || !has_normalized_file_name(path)
    {
        return Err(NodePersistenceError::UnsafePath {
            path: path.to_path_buf(),
            reason: "path must end with a file name".to_owned(),
        });
    }
    Ok(())
}

fn has_normalized_file_name(path: &Path) -> bool {
    let mut is_absolute = false;
    let mut out: Vec<Component<'_>> = Vec::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(_) | Component::RootDir => {
                is_absolute = true;
                out.push(comp);
            }
            Component::CurDir => {}
            Component::ParentDir => match out.last() {
                Some(Component::Normal(_)) => {
                    out.pop();
                }
                _ if !is_absolute => out.push(Component::ParentDir),
                _ => {}
            },
            Component::Normal(_) => out.push(comp),
        }
    }
    let normalized: PathBuf = if out.is_empty() {
        PathBuf::from(".")
    } else {
        out.iter().collect()
    };
    normalized.file_name().is_some()
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};

    use bt_config::{Ipv4DhtEndpoint, Ipv6DhtEndpoint};
    use bt_protocol::dht_nodes_proto::{PersistedBep51Support, PersistedNodeEntry};
    use bt_protocol::id::NodeId;
    use tempfile::TempDir;

    use super::*;

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("non-zero")
    }

    fn dual_stack_families() -> IpFamilies {
        IpFamilies::DualStack {
            v4: Ipv4DhtEndpoint::from_addr(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6881)).unwrap(),
            v6: Ipv6DhtEndpoint::from_addr(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0))
                .unwrap(),
        }
    }

    fn v4_only_families() -> IpFamilies {
        IpFamilies::V4Only(
            Ipv4DhtEndpoint::from_addr(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6881)).unwrap(),
        )
    }

    fn v6_only_families() -> IpFamilies {
        IpFamilies::V6Only(
            Ipv6DhtEndpoint::from_addr(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0)).unwrap(),
        )
    }

    fn entry(addr: &str, id_byte: u8) -> PersistedNodeEntry {
        PersistedNodeEntry {
            id: Some(NodeId::new([id_byte; 20])),
            addr: addr.parse().unwrap(),
            bep42_verified: true,
            bep51_support: PersistedBep51Support::Supported,
            last_responded_unix: 1_700_000_000,
        }
    }

    #[test]
    fn atomic_save_and_load_round_trip_unicode_paths_and_zero_temp_leftovers() {
        let dir = TempDir::new().unwrap();
        let nested_dir = dir.path().join("cache dir 日本語");
        let target = nested_dir.join("dht nodes.pb");

        // Missing file returns Missing cleanly
        assert_eq!(
            load_persisted_nodes(&target, &dual_stack_families(), nz(10)).unwrap(),
            LoadedNodesOutcome::Missing
        );

        let snap = PersistedNodeSnapshot {
            saved_at_unix: 1_700_000_123,
            nodes: vec![
                entry("198.51.100.1:6881", 0x01),
                entry("198.51.100.2:6882", 0x02),
                entry("[2001:db8::1]:6883", 0x03),
            ],
        };
        let report = save_persisted_nodes(&target, &snap).expect("save succeeds");
        assert_eq!(
            report,
            SaveNodesReport {
                written: 3,
                skipped_empty: false,
            }
        );

        // Zero leftover temp files in parent directory; file contains valid binary protobuf
        let entries: Vec<PathBuf> = fs::read_dir(&nested_dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert_eq!(entries, vec![target.clone()]);
        let raw_bytes = fs::read(&target).unwrap();
        assert_eq!(decode_persisted_nodes(&raw_bytes).unwrap(), snap);

        let loaded = load_persisted_nodes(&target, &dual_stack_families(), nz(10)).unwrap();
        assert_eq!(
            loaded,
            LoadedNodesOutcome::Loaded {
                v4: vec![
                    canonicalize_socket_addr("198.51.100.1:6881".parse().unwrap()),
                    canonicalize_socket_addr("198.51.100.2:6882".parse().unwrap()),
                ],
                v6: vec![canonicalize_socket_addr(
                    "[2001:db8::1]:6883".parse().unwrap()
                )],
                saved_at_unix: 1_700_000_123,
                discarded_unroutable_or_filtered: 0,
            }
        );

        // Fair v4/v6 interleaving
        let interleaved: Vec<String> = loaded
            .into_interleaved_seeds()
            .into_iter()
            .map(|a| a.to_string())
            .collect();
        assert_eq!(
            interleaved,
            vec![
                "198.51.100.1:6881",
                "[2001:db8::1]:6883",
                "198.51.100.2:6882",
            ]
        );
        assert_eq!(
            LoadedNodesOutcome::Missing.into_interleaved_seeds(),
            Vec::new()
        );
    }

    #[test]
    fn non_clobbering_empty_guard_preserves_existing_non_empty_file() {
        let dir = TempDir::new().unwrap();
        let target = dir.path().join("dht_nodes.pb");

        // Initial empty save on missing path writes the empty snapshot cleanly
        let empty = PersistedNodeSnapshot {
            saved_at_unix: 100,
            nodes: Vec::new(),
        };
        assert_eq!(
            save_persisted_nodes(&target, &empty).unwrap(),
            SaveNodesReport {
                written: 0,
                skipped_empty: false,
            }
        );
        assert!(target.exists());

        // Populate with warm contacts
        let warm = PersistedNodeSnapshot {
            saved_at_unix: 200,
            nodes: vec![entry("198.51.100.10:6881", 0xaa)],
        };
        assert_eq!(
            save_persisted_nodes(&target, &warm).unwrap(),
            SaveNodesReport {
                written: 1,
                skipped_empty: false,
            }
        );
        let warm_bytes = fs::read(&target).unwrap();

        // Subsequent empty save must NOT overwrite the existing non-empty file
        let empty_later = PersistedNodeSnapshot {
            saved_at_unix: 300,
            nodes: Vec::new(),
        };
        assert_eq!(
            save_persisted_nodes(&target, &empty_later).unwrap(),
            SaveNodesReport {
                written: 0,
                skipped_empty: true,
            }
        );
        assert_eq!(fs::read(&target).unwrap(), warm_bytes);
    }

    #[test]
    fn load_filters_unroutable_and_disabled_families_deduplicates_and_caps() {
        let dir = TempDir::new().unwrap();
        let target = dir.path().join("dht_nodes.pb");

        let snap = PersistedNodeSnapshot {
            saved_at_unix: 555,
            nodes: vec![
                entry("0.0.0.0:6881", 0x01),       // unroutable
                entry("224.0.0.1:6881", 0x02),     // multicast
                entry("[ff02::1]:6881", 0x03),     // v6 multicast
                entry("198.51.100.1:6881", 0x04),  // v4 #1
                entry("198.51.100.1:6881", 0x05),  // duplicate v4
                entry("198.51.100.2:6881", 0x06),  // v4 #2
                entry("198.51.100.3:6881", 0x07),  // v4 #3 (over cap=2)
                entry("[2001:db8::1]:6881", 0x08), // v6 #1
                entry("[2001:db8::2]:6881", 0x09), // v6 #2
            ],
        };
        save_persisted_nodes(&target, &snap).unwrap();

        let v4_only = load_persisted_nodes(&target, &v4_only_families(), nz(2)).unwrap();
        assert_eq!(
            v4_only,
            LoadedNodesOutcome::Loaded {
                v4: vec![
                    canonicalize_socket_addr("198.51.100.1:6881".parse().unwrap()),
                    canonicalize_socket_addr("198.51.100.2:6881".parse().unwrap()),
                ],
                v6: Vec::new(),
                saved_at_unix: 555,
                // 3 unroutable + 2 v6 entries filtered out
                discarded_unroutable_or_filtered: 5,
            }
        );

        let v6_only = load_persisted_nodes(&target, &v6_only_families(), nz(1)).unwrap();
        assert_eq!(
            v6_only,
            LoadedNodesOutcome::Loaded {
                v4: Vec::new(),
                v6: vec![canonicalize_socket_addr(
                    "[2001:db8::1]:6881".parse().unwrap()
                )],
                saved_at_unix: 555,
                // 3 unroutable + 4 v4 entries filtered out
                discarded_unroutable_or_filtered: 7,
            }
        );
    }

    #[test]
    fn bare_relative_filename_and_unsafe_paths_are_handled_correctly() {
        // Pure helpers work for bare relative filename without mutating process CWD
        assert_eq!(
            normalize_parent_dir(Path::new("dht_nodes.pb")),
            Path::new(".")
        );
        assert_eq!(
            normalize_parent_dir(Path::new("./dht_nodes.pb")),
            Path::new(".")
        );
        assert_eq!(
            normalize_parent_dir(Path::new("/var/lib/bt/dht_nodes.pb")),
            Path::new("/var/lib/bt")
        );
        // Syntax validation passes for a bare relative filename
        validate_path_syntax(Path::new("dht_nodes.pb")).expect("bare relative filename is valid");

        let dir = TempDir::new().unwrap();
        let snap = PersistedNodeSnapshot {
            saved_at_unix: 1,
            nodes: vec![entry("198.51.100.1:6881", 0x01)],
        };

        for bad in [
            Path::new(""),
            Path::new("bad\0name.pb"),
            Path::new("/tmp/dir/"),
            Path::new("foo\\"),
            Path::new("."),
            Path::new(".."),
            Path::new("foo/."),
            Path::new("foo/.."),
            Path::new("a/b/../.."),
            Path::new("/"),
        ] {
            assert!(
                matches!(
                    save_persisted_nodes(bad, &snap),
                    Err(NodePersistenceError::UnsafePath { .. })
                ),
                "save should reject {bad:?}"
            );
            assert!(
                matches!(
                    load_persisted_nodes(bad, &dual_stack_families(), nz(10)),
                    Err(NodePersistenceError::UnsafePath { .. })
                ),
                "load should reject {bad:?}"
            );
        }

        // Directory at target path -> UnsafePath
        let dir_target = dir.path().join("subdir");
        fs::create_dir(&dir_target).unwrap();
        assert!(matches!(
            save_persisted_nodes(&dir_target, &snap),
            Err(NodePersistenceError::UnsafePath { .. })
        ));
        assert!(matches!(
            load_persisted_nodes(&dir_target, &dual_stack_families(), nz(10)),
            Err(NodePersistenceError::UnsafePath { .. })
        ));

        // Regular file used as ancestor directory -> UnsafePath (NotADirectory)
        let regular = dir.path().join("regular.pb");
        fs::write(&regular, b"x").unwrap();
        let under_file = regular.join("child.pb");
        assert!(matches!(
            save_persisted_nodes(&under_file, &snap),
            Err(NodePersistenceError::UnsafePath { .. })
        ));
        assert!(matches!(
            load_persisted_nodes(&under_file, &dual_stack_families(), nz(10)),
            Err(NodePersistenceError::UnsafePath { .. })
        ));
    }

    #[cfg(unix)]
    #[test]
    fn unix_symlink_and_fifo_targets_are_refused_as_unsafe_path() {
        let dir = TempDir::new().unwrap();
        let snap = PersistedNodeSnapshot {
            saved_at_unix: 1,
            nodes: vec![entry("198.51.100.1:6881", 0x01)],
        };

        // Symlink pointing to an existing regular file
        let real_file = dir.path().join("real.pb");
        save_persisted_nodes(&real_file, &snap).unwrap();
        let link_file = dir.path().join("link.pb");
        std::os::unix::fs::symlink(&real_file, &link_file).unwrap();
        assert!(matches!(
            save_persisted_nodes(&link_file, &snap),
            Err(NodePersistenceError::UnsafePath { .. })
        ));
        assert!(matches!(
            load_persisted_nodes(&link_file, &dual_stack_families(), nz(10)),
            Err(NodePersistenceError::UnsafePath { ref reason, .. })
                if reason.contains("O_NOFOLLOW")
        ));

        // Dangling symlink
        let dangling = dir.path().join("dangling.pb");
        std::os::unix::fs::symlink(dir.path().join("missing.pb"), &dangling).unwrap();
        assert!(matches!(
            save_persisted_nodes(&dangling, &snap),
            Err(NodePersistenceError::UnsafePath { .. })
        ));
        assert!(matches!(
            load_persisted_nodes(&dangling, &dual_stack_families(), nz(10)),
            Err(NodePersistenceError::UnsafePath { ref reason, .. })
                if reason.contains("O_NOFOLLOW")
        ));

        // FIFO (named pipe) — fails immediately without blocking
        let fifo = dir.path().join("pipe.pb");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .expect("mkfifo should execute");
        assert!(status.success());
        assert!(matches!(
            save_persisted_nodes(&fifo, &snap),
            Err(NodePersistenceError::UnsafePath { .. })
        ));
        assert!(matches!(
            load_persisted_nodes(&fifo, &dual_stack_families(), nz(10)),
            Err(NodePersistenceError::UnsafePath { ref reason, .. })
                if reason.contains("not a regular file")
        ));

        // Unix domain socket — fails immediately with UnsafePath
        let sock = dir.path().join("sock.pb");
        let _listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
        assert!(matches!(
            load_persisted_nodes(&sock, &dual_stack_families(), nz(10)),
            Err(NodePersistenceError::UnsafePath { ref reason, .. })
                if reason.contains("not a regular file")
        ));
    }

    #[test]
    fn load_enforces_exact_8mib_boundary_and_rejects_corrupt_files() {
        let dir = TempDir::new().unwrap();

        // Exact 8 MiB valid payload (unknown top-level tag 99 padding)
        let base = encode_persisted_nodes(&PersistedNodeSnapshot {
            saved_at_unix: 42,
            nodes: vec![entry("198.51.100.1:6881", 0x11)],
        })
        .unwrap();
        // Tag 99 wire type 2 (LengthDelimited) = varint (99 << 3) | 2 = 794 -> [0x9a, 0x06]
        let mut exact_8mib = base.clone();
        exact_8mib.extend_from_slice(&[0x9a, 0x06]);
        // Payload len around 8 MiB takes a 4-byte varint: (len <= 2^28 - 1)
        let pad_len = MAX_PERSISTED_NODES_FILE_BYTES - exact_8mib.len() - 4;
        // Encode 4-byte LEB128 varint
        let mut v = pad_len;
        for _ in 0..3 {
            #[allow(clippy::cast_possible_truncation)]
            exact_8mib.push(((v & 0x7f) as u8) | 0x80);
            v >>= 7;
        }
        #[allow(clippy::cast_possible_truncation)]
        exact_8mib.push(v as u8);
        exact_8mib.resize(MAX_PERSISTED_NODES_FILE_BYTES, 0x55);

        let exact_path = dir.path().join("exact_8mib.pb");
        fs::write(&exact_path, &exact_8mib).unwrap();
        assert!(matches!(
            load_persisted_nodes(&exact_path, &dual_stack_families(), nz(10)),
            Ok(LoadedNodesOutcome::Loaded { .. })
        ));

        let over_path = dir.path().join("over_8mib.pb");
        let mut over = exact_8mib;
        over.push(0x00);
        fs::write(&over_path, &over).unwrap();
        assert!(matches!(
            load_persisted_nodes(&over_path, &dual_stack_families(), nz(10)),
            Err(NodePersistenceError::TooLarge {
                max_bytes: MAX_PERSISTED_NODES_FILE_BYTES,
                ..
            })
        ));

        let corrupt_path = dir.path().join("corrupt.pb");
        fs::write(&corrupt_path, b"\x08\x80").unwrap();
        assert!(matches!(
            load_persisted_nodes(&corrupt_path, &dual_stack_families(), nz(10)),
            Err(NodePersistenceError::Proto(_))
        ));
    }
}
