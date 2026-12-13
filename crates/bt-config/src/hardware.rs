use std::env;
use std::fmt;
use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

/// Conservative fallback RAM assumption (2 GiB) when `/proc/meminfo` is unavailable.
pub const DEFAULT_RAM_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// Conservative fallback logical CPU count when `available_parallelism` fails.
pub const DEFAULT_CPU_COUNT: NonZeroUsize = NonZeroUsize::new(2).unwrap();

const MIB: u64 = 1024 * 1024;

/// Physical storage medium classification used for database & I/O auto-tuning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StorageKind {
    Hdd,
    Ssd,
}

/// Identifies which storage path a [`ProbeWarning::StorageFallback`] applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StorageRole {
    Metadata,
    Derived,
}

impl fmt::Display for StorageRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Metadata => f.write_str("metadata"),
            Self::Derived => f.write_str("derived"),
        }
    }
}

/// Non-fatal diagnostic emitted when host hardware probing degrades to conservative defaults.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProbeWarning {
    RamFallback,
    CpuFallback,
    StorageFallback { role: StorageRole, reason: String },
}

impl fmt::Display for ProbeWarning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RamFallback => {
                f.write_str("failed to probe host RAM; falling back to conservative 2 GiB default")
            }
            Self::CpuFallback => f.write_str(
                "failed to probe CPU parallelism; falling back to conservative 2-CPU default",
            ),
            Self::StorageFallback { role, reason } => write!(
                f,
                "failed to probe {role} storage kind ({reason}); falling back to HDD-safe defaults"
            ),
        }
    }
}

/// Probed host hardware characteristics and any advisory fallback warnings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostResources {
    pub total_ram_bytes: u64,
    pub cpu_count: NonZeroUsize,
    pub metadata_storage: StorageKind,
    pub derived_storage: StorageKind,
    pub warnings: Vec<ProbeWarning>,
}

/// Narrow hardware-probing seam supporting independent metadata and derived storage paths.
pub trait HostProbe {
    fn probe(&self, metadata_path: &Path, derived_path: &Path) -> HostResources;
}

/// Extracts Linux `(major, minor)` device numbers from a `dev_t` (`st_dev`) value
/// using glibc `sysmacros.h` split bitmasks.
#[must_use]
#[allow(clippy::cast_possible_truncation)]
pub const fn linux_dev_major_minor(dev: u64) -> (u32, u32) {
    // Bitmasks constrain both values to 32 bits before casting.
    let major =
        (((dev & 0x0000_0000_000f_ff00) >> 8) | ((dev & 0xffff_f000_0000_0000) >> 32)) as u32;
    let minor = ((dev & 0x0000_0000_0000_00ff) | ((dev & 0x0000_0fff_fff0_0000) >> 12)) as u32;
    (major, minor)
}

/// Parses `MemTotal: <n> kB` from `/proc/meminfo` into bytes.
///
/// Rejects zero values, unexpected units, trailing tokens, and `u64` byte overflow.
#[must_use]
pub fn parse_proc_meminfo(contents: &str) -> Option<u64> {
    for line in contents.lines() {
        let Some(rest) = line.strip_prefix("MemTotal:") else {
            continue;
        };
        let mut parts = rest.split_whitespace();
        let kb_str = parts.next()?;
        let unit = parts.next()?;
        if unit != "kB" || parts.next().is_some() {
            return None;
        }
        let kb: u64 = kb_str.parse().ok()?;
        if kb == 0 {
            return None;
        }
        return kb.checked_mul(1024);
    }
    None
}

/// Parses a sysfs `queue/rotational` file (`"0"` -> `Ssd`, `"1"` -> `Hdd`).
#[must_use]
pub fn parse_rotational(contents: &str) -> Option<StorageKind> {
    match contents.trim() {
        "0" => Some(StorageKind::Ssd),
        "1" => Some(StorageKind::Hdd),
        _ => None,
    }
}

/// Linux sysfs/procfs [`HostProbe`] implementation with conservative fallbacks on other platforms
/// or restricted containers.
#[derive(Debug, Clone)]
pub struct SysHostProbe {
    proc_root: PathBuf,
    sys_root: PathBuf,
}

impl Default for SysHostProbe {
    fn default() -> Self {
        Self {
            proc_root: PathBuf::from("/proc"),
            sys_root: PathBuf::from("/sys"),
        }
    }
}

impl SysHostProbe {
    /// Creates a [`SysHostProbe`] reading `/proc` and `/sys`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a [`SysHostProbe`] rooted at custom `proc_root` and `sys_root` directories,
    /// primarily for deterministic testing.
    #[must_use]
    pub fn with_roots(proc_root: impl Into<PathBuf>, sys_root: impl Into<PathBuf>) -> Self {
        Self {
            proc_root: proc_root.into(),
            sys_root: sys_root.into(),
        }
    }

    #[cfg(target_os = "linux")]
    fn probe_with_dev_fn<F>(
        &self,
        metadata_path: &Path,
        derived_path: &Path,
        dev_of: F,
    ) -> HostResources
    where
        F: Fn(&Path) -> Result<(u32, u32), String>,
    {
        let mut warnings = Vec::new();

        let total_ram_bytes = if let Some(bytes) =
            fs::read_to_string(self.proc_root.join("meminfo"))
                .ok()
                .and_then(|s| parse_proc_meminfo(&s))
        {
            bytes
        } else {
            warnings.push(ProbeWarning::RamFallback);
            DEFAULT_RAM_BYTES
        };

        let cpu_count = if let Ok(n) = std::thread::available_parallelism() {
            n
        } else {
            warnings.push(ProbeWarning::CpuFallback);
            DEFAULT_CPU_COUNT
        };

        let (metadata_storage, meta_warn) =
            self.probe_storage_with(metadata_path, StorageRole::Metadata, &dev_of);
        if let Some(w) = meta_warn {
            warnings.push(w);
        }

        let (derived_storage, derived_warn) =
            self.probe_storage_with(derived_path, StorageRole::Derived, &dev_of);
        if let Some(w) = derived_warn {
            warnings.push(w);
        }

        HostResources {
            total_ram_bytes,
            cpu_count,
            metadata_storage,
            derived_storage,
            warnings,
        }
    }

    #[cfg(target_os = "linux")]
    fn probe_storage_with<F>(
        &self,
        path: &Path,
        role: StorageRole,
        dev_of: &F,
    ) -> (StorageKind, Option<ProbeWarning>)
    where
        F: Fn(&Path) -> Result<(u32, u32), String>,
    {
        let (major, minor) = match dev_of(path) {
            Ok(pair) => pair,
            Err(reason) => {
                return (
                    StorageKind::Hdd,
                    Some(ProbeWarning::StorageFallback { role, reason }),
                );
            }
        };

        match read_rotational_from_sysfs(&self.sys_root, major, minor) {
            Ok(kind) => (kind, None),
            Err(reason) => (
                StorageKind::Hdd,
                Some(ProbeWarning::StorageFallback { role, reason }),
            ),
        }
    }
}

impl HostProbe for SysHostProbe {
    #[cfg(target_os = "linux")]
    fn probe(&self, metadata_path: &Path, derived_path: &Path) -> HostResources {
        self.probe_with_dev_fn(metadata_path, derived_path, linux_ancestor_dev)
    }

    #[cfg(not(target_os = "linux"))]
    fn probe(&self, _metadata_path: &Path, _derived_path: &Path) -> HostResources {
        HostResources {
            total_ram_bytes: DEFAULT_RAM_BYTES,
            cpu_count: DEFAULT_CPU_COUNT,
            metadata_storage: StorageKind::Hdd,
            derived_storage: StorageKind::Hdd,
            warnings: vec![
                ProbeWarning::RamFallback,
                ProbeWarning::CpuFallback,
                ProbeWarning::StorageFallback {
                    role: StorageRole::Metadata,
                    reason: "non-Linux platform".to_owned(),
                },
                ProbeWarning::StorageFallback {
                    role: StorageRole::Derived,
                    reason: "non-Linux platform".to_owned(),
                },
            ],
        }
    }
}

/// Anchors a relative path against `current_dir()` (mapping empty `""` to `"."`), walks up to the
/// nearest existing ancestor, and extracts `(major, minor)` from `st_dev()`.
#[cfg(target_os = "linux")]
fn linux_ancestor_dev(path: &Path) -> Result<(u32, u32), String> {
    use std::os::linux::fs::MetadataExt;

    let normalized = if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    };

    let anchored = if normalized.is_relative() {
        let cwd = env::current_dir().map_err(|e| format!("failed to read current_dir: {e}"))?;
        cwd.join(normalized)
    } else {
        normalized.to_path_buf()
    };

    let mut cur: Option<&Path> = Some(&anchored);
    while let Some(candidate) = cur {
        match fs::metadata(candidate) {
            Ok(meta) => return Ok(linux_dev_major_minor(meta.st_dev())),
            Err(_) => {
                cur = match candidate.parent() {
                    Some(parent) if parent.as_os_str().is_empty() => Some(Path::new(".")),
                    other => other,
                };
            }
        }
    }

    Err(format!(
        "no existing ancestor found for path '{}'",
        path.display()
    ))
}

#[cfg(target_os = "linux")]
fn read_rotational_from_sysfs(
    sys_root: &Path,
    major: u32,
    minor: u32,
) -> Result<StorageKind, String> {
    if major == 0 {
        return Err(format!("anonymous or virtual device ({major}:{minor})"));
    }

    let block_dir = sys_root.join("dev/block").join(format!("{major}:{minor}"));
    let direct_path = block_dir.join("queue/rotational");

    if let Ok(contents) = fs::read_to_string(&direct_path) {
        return parse_rotational(&contents).ok_or_else(|| {
            format!(
                "unrecognized rotational value in '{}'",
                direct_path.display()
            )
        });
    }

    let canonical_block = fs::canonicalize(&block_dir).map_err(|e| {
        format!(
            "cannot inspect block device sysfs entry '{}': {e}",
            block_dir.display()
        )
    })?;

    let parent_rotational = canonical_block
        .parent()
        .ok_or_else(|| {
            format!(
                "sysfs block entry '{}' has no parent directory",
                canonical_block.display()
            )
        })?
        .join("queue/rotational");

    let contents = fs::read_to_string(&parent_rotational).map_err(|e| {
        format!(
            "cannot read rotational flag at '{}': {e}",
            parent_rotational.display()
        )
    })?;

    parse_rotational(&contents).ok_or_else(|| {
        format!(
            "unrecognized rotational value in '{}'",
            parent_rotational.display()
        )
    })
}

/// Deterministic auto-tuned storage and cache defaults derived from [`HostResources`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoDefaults {
    pub sqlite_page_size: u32,
    pub sqlite_persist_batch_size: u32,
    pub sqlite_persist_batch_interval_secs: u32,
    pub fjall_cache_mb: u32,
    pub fjall_write_buffer_mb: u32,
    pub fjall_compaction_workers: u32,
    pub triage_cache_memory_mb: u32,
}

impl AutoDefaults {
    /// Computes deterministic defaults from probed [`HostResources`].
    #[must_use]
    pub fn compute(host: &HostResources) -> Self {
        let (sqlite_page_size, sqlite_persist_batch_size, sqlite_persist_batch_interval_secs) =
            match host.metadata_storage {
                StorageKind::Hdd => (32_768, 1_000, 30),
                StorageKind::Ssd => (16_384, 500, 15),
            };

        let ram_mb = host.total_ram_bytes / MIB;

        let fjall_cache_mb = u32::try_from((ram_mb / 16).clamp(64, 1024)).unwrap_or(1024);

        let write_buffer_cap = match host.derived_storage {
            StorageKind::Hdd => 64_u64,
            StorageKind::Ssd => 128_u64,
        };
        let fjall_write_buffer_mb =
            u32::try_from((ram_mb / 32).clamp(16, 128).min(write_buffer_cap)).unwrap_or(128);

        let fjall_compaction_workers = match host.derived_storage {
            StorageKind::Hdd => 1,
            StorageKind::Ssd => u32::try_from((host.cpu_count.get() / 4).clamp(2, 4)).unwrap_or(4),
        };

        let triage_cache_memory_mb = u32::try_from((ram_mb / 16).clamp(64, 2048)).unwrap_or(2048);

        Self {
            sqlite_page_size,
            sqlite_persist_batch_size,
            sqlite_persist_batch_interval_secs,
            fjall_cache_mb,
            fjall_write_buffer_mb,
            fjall_compaction_workers,
            triage_cache_memory_mb,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn encode_glibc_dev(major: u32, minor: u32) -> u64 {
        let maj = u64::from(major);
        let min = u64::from(minor);
        ((maj & 0x0fff) << 8) | ((maj & !0x0fff) << 32) | (min & 0x00ff) | ((min & !0x00ff) << 12)
    }

    #[test]
    fn linux_dev_major_minor_decodes_standard_and_extended_ids() {
        assert_eq!(linux_dev_major_minor(encode_glibc_dev(8, 1)), (8, 1));
        assert_eq!(linux_dev_major_minor(encode_glibc_dev(259, 2)), (259, 2));
        assert_eq!(
            linux_dev_major_minor(encode_glibc_dev(259, 300)),
            (259, 300)
        );
        assert_eq!(linux_dev_major_minor(encode_glibc_dev(0, 42)), (0, 42));
        assert_eq!(
            linux_dev_major_minor(encode_glibc_dev(0x1_2345, 0x6_789a)),
            (0x1_2345, 0x6_789a)
        );
        assert_eq!(
            linux_dev_major_minor(encode_glibc_dev(u32::MAX, u32::MAX)),
            (u32::MAX, u32::MAX)
        );
    }

    #[test]
    fn parse_proc_meminfo_handles_valid_zero_overflow_and_malformed() {
        let valid = "\
MemTotal:       16384000 kB
MemFree:         8000000 kB
";
        assert_eq!(parse_proc_meminfo(valid), Some(16_384_000 * 1024));

        assert_eq!(parse_proc_meminfo("MemTotal: 0 kB\n"), None);
        assert_eq!(
            parse_proc_meminfo(&format!("MemTotal: {} kB\n", u64::MAX)),
            None
        );
        assert_eq!(parse_proc_meminfo("MemTotal: 1024 MB\n"), None);
        assert_eq!(parse_proc_meminfo("MemTotal: 1024\n"), None);
        assert_eq!(parse_proc_meminfo("MemTotal: 1024 kB extra\n"), None);
        assert_eq!(parse_proc_meminfo("MemTotal: notanumber kB\n"), None);
        assert_eq!(parse_proc_meminfo("MemFree: 1024 kB\n"), None);
        assert_eq!(parse_proc_meminfo(""), None);
    }

    #[test]
    fn parse_rotational_validates_strictly() {
        assert_eq!(parse_rotational("0"), Some(StorageKind::Ssd));
        assert_eq!(parse_rotational("0\n"), Some(StorageKind::Ssd));
        assert_eq!(parse_rotational(" 0 \r\n"), Some(StorageKind::Ssd));
        assert_eq!(parse_rotational("1"), Some(StorageKind::Hdd));
        assert_eq!(parse_rotational(" 1\n"), Some(StorageKind::Hdd));
        assert_eq!(parse_rotational(""), None);
        assert_eq!(parse_rotational("2"), None);
        assert_eq!(parse_rotational("ssd"), None);
        assert_eq!(parse_rotational("0 1"), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn sys_host_probe_reads_meminfo_and_sysfs_rotational_and_partitions() {
        use std::os::unix::fs::symlink;

        let temp = TempDir::new().expect("create tempdir");
        let proc_root = temp.path().join("proc");
        let sys_root = temp.path().join("sys");
        fs::create_dir_all(&proc_root).unwrap();
        fs::write(proc_root.join("meminfo"), "MemTotal: 16777216 kB\n").unwrap();

        // Direct block device 259:2 -> SSD (0)
        let nvme_queue = sys_root.join("dev/block/259:2/queue");
        fs::create_dir_all(&nvme_queue).unwrap();
        fs::write(nvme_queue.join("rotational"), "0\n").unwrap();

        // Partition 8:1 -> symlink to ../../devices/pci/sda/sda1, parent sda/queue/rotational -> HDD (1)
        let disk_dir = sys_root.join("devices/pci/sda");
        let part_dir = disk_dir.join("sda1");
        fs::create_dir_all(disk_dir.join("queue")).unwrap();
        fs::create_dir_all(&part_dir).unwrap();
        fs::write(disk_dir.join("queue/rotational"), "1\n").unwrap();
        fs::create_dir_all(sys_root.join("dev/block")).unwrap();
        symlink("../../devices/pci/sda/sda1", sys_root.join("dev/block/8:1")).unwrap();

        let probe = SysHostProbe::with_roots(&proc_root, &sys_root);
        let res = probe.probe_with_dev_fn(
            Path::new("/data/metadata.db"),
            Path::new("/ssd/derived"),
            |p| {
                if p == Path::new("/data/metadata.db") {
                    Ok((8, 1))
                } else {
                    Ok((259, 2))
                }
            },
        );

        assert_eq!(res.total_ram_bytes, 16_777_216 * 1024);
        assert_eq!(res.metadata_storage, StorageKind::Hdd);
        assert_eq!(res.derived_storage, StorageKind::Ssd);
        assert!(
            res.warnings.is_empty(),
            "unexpected warnings: {:?}",
            res.warnings
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn sys_host_probe_fallbacks_on_missing_files_and_anonymous_device() {
        let temp = TempDir::new().expect("create tempdir");
        let proc_root = temp.path().join("missing_proc");
        let sys_root = temp.path().join("missing_sys");

        let probe = SysHostProbe::with_roots(&proc_root, &sys_root);

        // Anonymous device 0:42 -> HDD fallback with StorageFallback warning
        let res = probe.probe_with_dev_fn(
            Path::new("relative_metadata.db"),
            Path::new("nested/derived_dir"),
            |p| {
                if p == Path::new("relative_metadata.db") {
                    Ok((0, 42))
                } else {
                    Ok((8, 99))
                }
            },
        );

        assert_eq!(res.total_ram_bytes, DEFAULT_RAM_BYTES);
        assert_eq!(res.metadata_storage, StorageKind::Hdd);
        assert_eq!(res.derived_storage, StorageKind::Hdd);
        assert!(res.warnings.contains(&ProbeWarning::RamFallback));
        assert!(res.warnings.iter().any(|w| matches!(
            w,
            ProbeWarning::StorageFallback {
                role: StorageRole::Metadata,
                reason
            } if reason.contains("0:42")
        )));
        assert!(res.warnings.iter().any(|w| matches!(
            w,
            ProbeWarning::StorageFallback {
                role: StorageRole::Derived,
                ..
            }
        )));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_ancestor_dev_anchors_relative_and_missing_paths() {
        // Bare relative file name has empty `parent() == ""` before anchoring; must still resolve.
        let (maj_dot, _min_dot) = linux_ancestor_dev(Path::new(".")).expect("cwd '.' should stat");
        let (maj_rel, _min_rel) = linux_ancestor_dev(Path::new("nonexistent_probe_test_file.db"))
            .expect("bare relative path should anchor to cwd");
        assert_eq!(maj_rel, maj_dot);

        // Empty path maps to "."
        let (maj_empty, _) = linux_ancestor_dev(Path::new("")).expect("empty path maps to '.'");
        assert_eq!(maj_empty, maj_dot);

        // Real probe call with nested non-existent path inside a TempDir
        let temp = TempDir::new().expect("create tempdir");
        let probe = SysHostProbe::with_roots(temp.path().join("proc"), temp.path().join("sys"));
        let nested_meta = temp.path().join("a/b/c/metadata.db");
        let nested_derived = temp.path().join("x/y/derived");
        let res = probe.probe(&nested_meta, &nested_derived);
        assert_eq!(res.total_ram_bytes, DEFAULT_RAM_BYTES);
        assert!(res.warnings.contains(&ProbeWarning::RamFallback));
    }

    #[test]
    fn auto_defaults_compute_matrix_covers_ram_cpu_and_hybrid_storage() {
        let ram_cases: &[(u64, u32, u32, u32, u32)] = &[
            // (ram_bytes, expected_fjall_cache, wb_hdd, wb_ssd, triage_mb)
            (512 * MIB, 64, 16, 16, 64),
            (2 * 1024 * MIB, 128, 64, 64, 128),
            (16 * 1024 * MIB, 1024, 64, 128, 1024),
            (128 * 1024 * MIB, 1024, 64, 128, 2048),
        ];
        let cpu_cases: &[(usize, u32)] = &[
            // (cpus, expected_ssd_workers)
            (1, 2),
            (2, 2),
            (4, 2),
            (8, 2),
            (16, 4),
            (64, 4),
        ];

        for &(ram_bytes, expected_cache, wb_hdd, wb_ssd, expected_triage) in ram_cases {
            for &(cpus, ssd_workers) in cpu_cases {
                let cpu_nz = NonZeroUsize::new(cpus).unwrap();

                for &(meta_kind, exp_page, exp_batch, exp_interval) in &[
                    (StorageKind::Hdd, 32_768_u32, 1_000_u32, 30_u32),
                    (StorageKind::Ssd, 16_384_u32, 500_u32, 15_u32),
                ] {
                    for &(derived_kind, exp_wb, exp_workers) in &[
                        (StorageKind::Hdd, wb_hdd, 1_u32),
                        (StorageKind::Ssd, wb_ssd, ssd_workers),
                    ] {
                        let host = HostResources {
                            total_ram_bytes: ram_bytes,
                            cpu_count: cpu_nz,
                            metadata_storage: meta_kind,
                            derived_storage: derived_kind,
                            warnings: Vec::new(),
                        };
                        let defaults = AutoDefaults::compute(&host);
                        assert_eq!(defaults.sqlite_page_size, exp_page);
                        assert_eq!(defaults.sqlite_persist_batch_size, exp_batch);
                        assert_eq!(defaults.sqlite_persist_batch_interval_secs, exp_interval);
                        assert_eq!(defaults.fjall_cache_mb, expected_cache);
                        assert_eq!(defaults.fjall_write_buffer_mb, exp_wb);
                        assert_eq!(defaults.fjall_compaction_workers, exp_workers);
                        assert_eq!(defaults.triage_cache_memory_mb, expected_triage);
                    }
                }
            }
        }
    }
}
