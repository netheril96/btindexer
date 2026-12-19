use std::env;
use std::fmt;
use std::fs;
use std::num::NonZeroUsize;
use std::path::{Component, Path, PathBuf};

/// Conservative fallback RAM assumption (2 GiB) when `/proc/meminfo` is unavailable.
pub const DEFAULT_RAM_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// Conservative fallback logical CPU count when `available_parallelism` fails.
pub const DEFAULT_CPU_COUNT: NonZeroUsize = NonZeroUsize::new(2).unwrap();

const MIB: u64 = 1024 * 1024;
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
const MAX_SYSFS_READ_BYTES: usize = 64 * 1024;
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
const MAX_CGROUP_PATH_BYTES: usize = 4096;
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
const MAX_CGROUP_PATH_DEPTH: usize = 64;
const CGROUP_V1_UNLIMITED_THRESHOLD: u64 = 1u64 << 60;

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
    SearchIndex,
}

impl fmt::Display for StorageRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Metadata => f.write_str("metadata"),
            Self::Derived => f.write_str("derived"),
            Self::SearchIndex => f.write_str("search_index"),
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
    pub search_index_storage: StorageKind,
    pub warnings: Vec<ProbeWarning>,
}

/// Narrow hardware-probing seam supporting independent metadata, derived, and search index paths.
pub trait HostProbe {
    fn probe(
        &self,
        metadata_path: &Path,
        derived_path: &Path,
        search_index_path: &Path,
    ) -> HostResources;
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

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct CgroupPaths {
    v2_path: Option<PathBuf>,
    v1_memory_controller: Option<(String, PathBuf)>,
    v1_cpu_controller: Option<(String, PathBuf)>,
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn is_valid_cgroup_controller_name(ctrl: &str) -> bool {
    if ctrl.is_empty() || ctrl == "." || ctrl == ".." || ctrl.len() > 255 {
        return false;
    }
    if !ctrl
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b',' | b'=' | b'-'))
    {
        return false;
    }
    let mut comps = Path::new(ctrl).components();
    matches!(comps.next(), Some(Component::Normal(_))) && comps.next().is_none()
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn sanitize_cgroup_rel_path(raw: &str) -> Option<PathBuf> {
    if raw.contains('\0') || raw.len() > MAX_CGROUP_PATH_BYTES {
        return None;
    }
    let mut sanitized = PathBuf::new();
    let mut depth = 0usize;
    for comp in Path::new(raw).components() {
        match comp {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(seg) => {
                depth += 1;
                if depth > MAX_CGROUP_PATH_DEPTH {
                    return None;
                }
                sanitized.push(seg);
            }
            Component::ParentDir | Component::Prefix(_) => return None,
        }
    }
    Some(sanitized)
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_proc_self_cgroup(contents: &str) -> CgroupPaths {
    let mut paths = CgroupPaths::default();
    for line in contents.lines() {
        if line.is_empty() {
            continue;
        }
        let mut parts = line.splitn(3, ':');
        let (Some(id), Some(controllers), Some(raw_path)) =
            (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };

        if id == "0" && controllers.is_empty() {
            if paths.v2_path.is_none() {
                paths.v2_path = sanitize_cgroup_rel_path(raw_path);
            }
        } else if is_valid_cgroup_controller_name(controllers) {
            if paths.v1_memory_controller.is_none()
                && controllers.split(',').any(|c| c == "memory")
                && let Some(rel) = sanitize_cgroup_rel_path(raw_path)
            {
                paths.v1_memory_controller = Some((controllers.to_owned(), rel));
            }
            if paths.v1_cpu_controller.is_none()
                && controllers.split(',').any(|c| c == "cpu")
                && let Some(rel) = sanitize_cgroup_rel_path(raw_path)
            {
                paths.v1_cpu_controller = Some((controllers.to_owned(), rel));
            }
        }
    }
    paths
}

/// Parses a Linux cgroup v2 `memory.max` or `memory.high` file into a byte limit.
///
/// Returns `None` for `"max"` (unlimited), `0`, or malformed values.
#[must_use]
pub fn parse_cgroup_v2_memory_limit(contents: &str) -> Option<u64> {
    let trimmed = contents.trim();
    if trimmed == "max" {
        return None;
    }
    let bytes: u64 = trimmed.parse().ok()?;
    (bytes > 0).then_some(bytes)
}

/// Parses a Linux cgroup v1 `memory.limit_in_bytes` file into a byte limit.
///
/// Returns `None` for `0`, malformed values, or unlimited sentinels (`>= 1 << 60`).
#[must_use]
pub fn parse_cgroup_v1_memory_limit(contents: &str) -> Option<u64> {
    let bytes: u64 = contents.trim().parse().ok()?;
    (bytes > 0 && bytes < CGROUP_V1_UNLIMITED_THRESHOLD).then_some(bytes)
}

/// Parses a Linux cgroup v2 `cpu.max` file (`"<quota> <period>"`) into a ceiling CPU count.
///
/// Returns `None` when quota is `"max"` (unlimited) or on malformed/zero values.
#[must_use]
pub fn parse_cgroup_v2_cpu_max(contents: &str) -> Option<NonZeroUsize> {
    let mut parts = contents.split_whitespace();
    let quota_str = parts.next()?;
    let period_str = parts.next()?;
    if parts.next().is_some() || quota_str == "max" {
        return None;
    }
    let quota: u64 = quota_str.parse().ok()?;
    let period: u64 = period_str.parse().ok()?;
    if quota == 0 || period == 0 {
        return None;
    }
    let cpus = quota.div_ceil(period);
    let capped = usize::try_from(cpus).unwrap_or(usize::MAX).max(1);
    NonZeroUsize::new(capped)
}

/// Parses Linux cgroup v1 `cpu.cfs_quota_us` and `cpu.cfs_period_us` into a ceiling CPU count.
///
/// Returns `None` when quota is `<= 0` (including `-1` unlimited), period is `0`, or input is malformed.
#[must_use]
pub fn parse_cgroup_v1_cpu_quota(
    quota_contents: &str,
    period_contents: &str,
) -> Option<NonZeroUsize> {
    let quota: i64 = quota_contents.trim().parse().ok()?;
    let period: u64 = period_contents.trim().parse().ok()?;
    if quota <= 0 || period == 0 {
        return None;
    }
    let quota_u64 = u64::try_from(quota).ok()?;
    let cpus = quota_u64.div_ceil(period);
    let capped = usize::try_from(cpus).unwrap_or(usize::MAX).max(1);
    NonZeroUsize::new(capped)
}

#[cfg(target_os = "linux")]
fn read_bounded_result(path: &Path) -> Result<String, std::io::Error> {
    use std::io::{self, Read as _};

    let file = fs::File::open(path)?;
    let cap = u64::try_from(MAX_SYSFS_READ_BYTES)
        .unwrap_or(u64::MAX)
        .saturating_add(1);
    let mut buf = Vec::new();
    file.take(cap).read_to_end(&mut buf)?;
    if buf.len() > MAX_SYSFS_READ_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("file exceeds {MAX_SYSFS_READ_BYTES} byte read cap"),
        ));
    }
    String::from_utf8(buf).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

#[cfg(target_os = "linux")]
fn read_bounded_string(path: &Path) -> Option<String> {
    read_bounded_result(path).ok()
}

#[cfg(target_os = "linux")]
fn cgroup_ancestor_dirs<'a>(root: &'a Path, rel: &'a Path) -> impl Iterator<Item = PathBuf> + 'a {
    rel.ancestors().map(move |suffix| {
        if suffix.as_os_str().is_empty() {
            root.to_path_buf()
        } else {
            root.join(suffix)
        }
    })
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
        search_index_path: &Path,
        dev_of: F,
    ) -> HostResources
    where
        F: Fn(&Path) -> Result<(u32, u32), String>,
    {
        self.probe_with_host_fns(
            metadata_path,
            derived_path,
            search_index_path,
            || std::thread::available_parallelism().ok(),
            dev_of,
        )
    }

    #[cfg(target_os = "linux")]
    fn probe_with_host_fns<C, F>(
        &self,
        metadata_path: &Path,
        derived_path: &Path,
        search_index_path: &Path,
        cpu_fn: C,
        dev_of: F,
    ) -> HostResources
    where
        C: FnOnce() -> Option<NonZeroUsize>,
        F: Fn(&Path) -> Result<(u32, u32), String>,
    {
        let mut warnings = Vec::new();

        let host_ram_bytes = if let Some(bytes) =
            read_bounded_string(&self.proc_root.join("meminfo"))
                .and_then(|s| parse_proc_meminfo(&s))
        {
            bytes
        } else {
            warnings.push(ProbeWarning::RamFallback);
            DEFAULT_RAM_BYTES
        };

        let host_cpu_count = if let Some(n) = cpu_fn() {
            n
        } else {
            warnings.push(ProbeWarning::CpuFallback);
            DEFAULT_CPU_COUNT
        };

        let (cgroup_mem_limit, cgroup_cpu_limit) = self.probe_cgroup_limits();
        let total_ram_bytes =
            cgroup_mem_limit.map_or(host_ram_bytes, |limit| host_ram_bytes.min(limit));
        let cpu_count = cgroup_cpu_limit.map_or(host_cpu_count, |limit| host_cpu_count.min(limit));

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

        let (search_index_storage, search_warn) =
            self.probe_storage_with(search_index_path, StorageRole::SearchIndex, &dev_of);
        if let Some(w) = search_warn {
            warnings.push(w);
        }

        HostResources {
            total_ram_bytes,
            cpu_count,
            metadata_storage,
            derived_storage,
            search_index_storage,
            warnings,
        }
    }

    #[cfg(target_os = "linux")]
    fn min_across_v1_controller<T: Ord, F>(
        &self,
        ctrl: &str,
        default_ctrl: &str,
        rel: &Path,
        mut read_dir: F,
    ) -> Option<T>
    where
        F: FnMut(&Path) -> Option<T>,
    {
        let cgroup_root = self.sys_root.join("fs/cgroup");
        let primary = cgroup_ancestor_dirs(&cgroup_root.join(ctrl), rel)
            .filter_map(|dir| read_dir(&dir))
            .min();
        if primary.is_some() || ctrl == default_ctrl {
            return primary;
        }
        cgroup_ancestor_dirs(&cgroup_root.join(default_ctrl), rel)
            .filter_map(|dir| read_dir(&dir))
            .min()
    }

    #[cfg(target_os = "linux")]
    fn probe_cgroup_limits(&self) -> (Option<u64>, Option<NonZeroUsize>) {
        let Some(proc_cgroup) = read_bounded_string(&self.proc_root.join("self/cgroup")) else {
            return (None, None);
        };
        let paths = parse_proc_self_cgroup(&proc_cgroup);
        let cgroup_root = self.sys_root.join("fs/cgroup");

        let v2_mem = paths.v2_path.as_deref().and_then(|rel| {
            cgroup_ancestor_dirs(&cgroup_root, rel)
                .flat_map(|dir| {
                    let max = read_bounded_string(&dir.join("memory.max"))
                        .and_then(|s| parse_cgroup_v2_memory_limit(&s));
                    let high = read_bounded_string(&dir.join("memory.high"))
                        .and_then(|s| parse_cgroup_v2_memory_limit(&s));
                    [max, high]
                })
                .flatten()
                .min()
        });
        let mem_limit = v2_mem.or_else(|| {
            let (ctrl, rel) = paths.v1_memory_controller.as_ref()?;
            self.min_across_v1_controller(ctrl, "memory", rel, |dir| {
                read_bounded_string(&dir.join("memory.limit_in_bytes"))
                    .and_then(|s| parse_cgroup_v1_memory_limit(&s))
            })
        });

        let v2_cpu = paths.v2_path.as_deref().and_then(|rel| {
            cgroup_ancestor_dirs(&cgroup_root, rel)
                .filter_map(|dir| {
                    read_bounded_string(&dir.join("cpu.max"))
                        .and_then(|s| parse_cgroup_v2_cpu_max(&s))
                })
                .min()
        });
        let cpu_limit = v2_cpu.or_else(|| {
            let (ctrl, rel) = paths.v1_cpu_controller.as_ref()?;
            self.min_across_v1_controller(ctrl, "cpu", rel, |dir| {
                let quota = read_bounded_string(&dir.join("cpu.cfs_quota_us"))?;
                let period = read_bounded_string(&dir.join("cpu.cfs_period_us"))?;
                parse_cgroup_v1_cpu_quota(&quota, &period)
            })
        });

        (mem_limit, cpu_limit)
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

#[cfg(any(not(target_os = "linux"), test))]
fn probe_non_linux_with_cpu_fn<C>(cpu_fn: C) -> HostResources
where
    C: FnOnce() -> Option<NonZeroUsize>,
{
    let mut warnings = vec![ProbeWarning::RamFallback];
    let cpu_count = if let Some(n) = cpu_fn() {
        n
    } else {
        warnings.push(ProbeWarning::CpuFallback);
        DEFAULT_CPU_COUNT
    };
    warnings.extend([
        ProbeWarning::StorageFallback {
            role: StorageRole::Metadata,
            reason: "non-Linux platform".to_owned(),
        },
        ProbeWarning::StorageFallback {
            role: StorageRole::Derived,
            reason: "non-Linux platform".to_owned(),
        },
        ProbeWarning::StorageFallback {
            role: StorageRole::SearchIndex,
            reason: "non-Linux platform".to_owned(),
        },
    ]);
    HostResources {
        total_ram_bytes: DEFAULT_RAM_BYTES,
        cpu_count,
        metadata_storage: StorageKind::Hdd,
        derived_storage: StorageKind::Hdd,
        search_index_storage: StorageKind::Hdd,
        warnings,
    }
}

impl HostProbe for SysHostProbe {
    #[cfg(target_os = "linux")]
    fn probe(
        &self,
        metadata_path: &Path,
        derived_path: &Path,
        search_index_path: &Path,
    ) -> HostResources {
        self.probe_with_dev_fn(
            metadata_path,
            derived_path,
            search_index_path,
            linux_ancestor_dev,
        )
    }

    #[cfg(not(target_os = "linux"))]
    fn probe(
        &self,
        _metadata_path: &Path,
        _derived_path: &Path,
        _search_index_path: &Path,
    ) -> HostResources {
        probe_non_linux_with_cpu_fn(|| std::thread::available_parallelism().ok())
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

    match read_bounded_result(&direct_path) {
        Ok(contents) => {
            return parse_rotational(&contents).ok_or_else(|| {
                format!(
                    "unrecognized rotational value in '{}'",
                    direct_path.display()
                )
            });
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(format!(
                "cannot read rotational flag at '{}': {err}",
                direct_path.display()
            ));
        }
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

    let contents = read_bounded_result(&parent_rotational).map_err(|e| {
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
    pub search_writer_memory_mb: u32,
    pub search_merge_threads: u32,
}

impl AutoDefaults {
    /// Computes deterministic defaults from probed [`HostResources`].
    #[must_use]
    pub fn compute(host: &HostResources) -> Self {
        const GIB: u64 = 1024 * MIB;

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

        let search_writer_memory_mb = if host.total_ram_bytes < 4 * GIB {
            64
        } else if host.total_ram_bytes < 12 * GIB {
            128
        } else if host.total_ram_bytes < 24 * GIB {
            256
        } else {
            512
        };

        let search_merge_threads = match host.search_index_storage {
            StorageKind::Hdd => 1,
            StorageKind::Ssd => u32::try_from((host.cpu_count.get() / 2).clamp(1, 4)).unwrap_or(4),
        };

        Self {
            sqlite_page_size,
            sqlite_persist_batch_size,
            sqlite_persist_batch_interval_secs,
            fjall_cache_mb,
            fjall_write_buffer_mb,
            fjall_compaction_workers,
            triage_cache_memory_mb,
            search_writer_memory_mb,
            search_merge_threads,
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

    #[test]
    fn parse_cgroup_v2_and_v1_memory_limits_validate_boundaries_and_malformed() {
        assert_eq!(
            parse_cgroup_v2_memory_limit("536870912\n"),
            Some(536_870_912)
        );
        assert_eq!(parse_cgroup_v2_memory_limit(" 1 "), Some(1));
        assert_eq!(
            parse_cgroup_v2_memory_limit(&u64::MAX.to_string()),
            Some(u64::MAX)
        );
        assert_eq!(parse_cgroup_v2_memory_limit("max\n"), None);
        assert_eq!(parse_cgroup_v2_memory_limit("0\n"), None);
        assert_eq!(parse_cgroup_v2_memory_limit("-1"), None);
        assert_eq!(parse_cgroup_v2_memory_limit("1024 2048"), None);
        assert_eq!(parse_cgroup_v2_memory_limit(""), None);
        assert_eq!(parse_cgroup_v2_memory_limit("notanumber"), None);

        assert_eq!(parse_cgroup_v1_memory_limit("1\n"), Some(1));
        assert_eq!(
            parse_cgroup_v1_memory_limit(&((1u64 << 60) - 1).to_string()),
            Some((1u64 << 60) - 1)
        );
        assert_eq!(
            parse_cgroup_v1_memory_limit(&(1u64 << 60).to_string()),
            None
        );
        // Linux cgroup v1 PAGE_ALIGN(i64::MAX) unlimited sentinel
        assert_eq!(parse_cgroup_v1_memory_limit("9223372036854771712\n"), None);
        assert_eq!(parse_cgroup_v1_memory_limit(&u64::MAX.to_string()), None);
        assert_eq!(parse_cgroup_v1_memory_limit("0\n"), None);
        assert_eq!(parse_cgroup_v1_memory_limit("-1"), None);
        assert_eq!(parse_cgroup_v1_memory_limit(""), None);
    }

    #[test]
    fn parse_cgroup_v2_and_v1_cpu_limits_handle_fractional_ceil_and_malformed() {
        assert_eq!(
            parse_cgroup_v2_cpu_max("1 100000\n"),
            Some(NonZeroUsize::new(1).unwrap())
        );
        assert_eq!(
            parse_cgroup_v2_cpu_max("100000 100000"),
            Some(NonZeroUsize::new(1).unwrap())
        );
        assert_eq!(
            parse_cgroup_v2_cpu_max("100001 100000"),
            Some(NonZeroUsize::new(2).unwrap())
        );
        assert_eq!(
            parse_cgroup_v2_cpu_max("200000 100000\n"),
            Some(NonZeroUsize::new(2).unwrap())
        );
        assert_eq!(
            parse_cgroup_v2_cpu_max(&format!("{} 1", u64::MAX)),
            Some(NonZeroUsize::new(usize::MAX).unwrap())
        );
        assert_eq!(parse_cgroup_v2_cpu_max("max 100000\n"), None);
        assert_eq!(parse_cgroup_v2_cpu_max("max"), None);
        assert_eq!(parse_cgroup_v2_cpu_max("0 100000"), None);
        assert_eq!(parse_cgroup_v2_cpu_max("100000 0"), None);
        assert_eq!(parse_cgroup_v2_cpu_max("-1 100000"), None);
        assert_eq!(parse_cgroup_v2_cpu_max("100000"), None);
        assert_eq!(parse_cgroup_v2_cpu_max("100000 100000 extra"), None);
        assert_eq!(parse_cgroup_v2_cpu_max(""), None);

        assert_eq!(
            parse_cgroup_v1_cpu_quota("1\n", "100000\n"),
            Some(NonZeroUsize::new(1).unwrap())
        );
        assert_eq!(
            parse_cgroup_v1_cpu_quota("100000", "100000"),
            Some(NonZeroUsize::new(1).unwrap())
        );
        assert_eq!(
            parse_cgroup_v1_cpu_quota("100001", "100000"),
            Some(NonZeroUsize::new(2).unwrap())
        );
        assert_eq!(
            parse_cgroup_v1_cpu_quota("200000", "100000"),
            Some(NonZeroUsize::new(2).unwrap())
        );
        assert_eq!(parse_cgroup_v1_cpu_quota("-1\n", "100000\n"), None);
        assert_eq!(parse_cgroup_v1_cpu_quota("0", "100000"), None);
        assert_eq!(parse_cgroup_v1_cpu_quota("100000", "0"), None);
        assert_eq!(parse_cgroup_v1_cpu_quota("100000 extra", "100000"), None);
        assert_eq!(parse_cgroup_v1_cpu_quota("abc", "100000"), None);
    }

    #[test]
    fn cgroup_controller_and_rel_path_sanitizers_enforce_bounds_and_reject_traversal() {
        for good in ["memory", "cpu", "cpu,cpuacct", "name=systemd", "blkio_v1-a"] {
            assert!(
                is_valid_cgroup_controller_name(good),
                "expected valid controller: {good}"
            );
        }
        assert!(is_valid_cgroup_controller_name(&"a".repeat(255)));
        assert!(!is_valid_cgroup_controller_name(&"a".repeat(256)));
        for bad in [
            "",
            ".",
            "..",
            "../cpu",
            "cpu/sub",
            "cpu\\sub",
            "cpu\0",
            "cpu space",
        ] {
            assert!(
                !is_valid_cgroup_controller_name(bad),
                "expected invalid controller: {bad:?}"
            );
        }

        assert_eq!(sanitize_cgroup_rel_path("/"), Some(PathBuf::new()));
        assert_eq!(sanitize_cgroup_rel_path(""), Some(PathBuf::new()));
        assert_eq!(
            sanitize_cgroup_rel_path("/user.slice/./sub/"),
            Some(PathBuf::from("user.slice/sub"))
        );

        // Exact byte length boundary: 4096 accepted, 4097 rejected
        let exact_bytes = format!("/{}", "a".repeat(MAX_CGROUP_PATH_BYTES - 1));
        assert_eq!(exact_bytes.len(), MAX_CGROUP_PATH_BYTES);
        assert!(sanitize_cgroup_rel_path(&exact_bytes).is_some());
        let too_many_bytes = format!("/{}", "a".repeat(MAX_CGROUP_PATH_BYTES));
        assert_eq!(too_many_bytes.len(), MAX_CGROUP_PATH_BYTES + 1);
        assert_eq!(sanitize_cgroup_rel_path(&too_many_bytes), None);

        // Exact depth boundary: 64 segments accepted, 65 rejected
        let depth_64 = vec!["s"; MAX_CGROUP_PATH_DEPTH].join("/");
        assert!(sanitize_cgroup_rel_path(&depth_64).is_some());
        let depth_65 = vec!["s"; MAX_CGROUP_PATH_DEPTH + 1].join("/");
        assert_eq!(sanitize_cgroup_rel_path(&depth_65), None);

        // Traversal and NUL rejection
        for bad_path in ["../../etc/passwd", "/user.slice/../etc", "/a\0b", "\0"] {
            assert_eq!(
                sanitize_cgroup_rel_path(bad_path),
                None,
                "expected rejected path: {bad_path:?}"
            );
        }
    }

    #[test]
    fn parse_proc_self_cgroup_handles_v2_v1_comounted_and_adversarial_entries() {
        let hybrid = "\
12:cpuacct:/ignored
11:memory_custom:/ignored
10:../cpu:/kubepods/evil
9:memory:/../../etc
8:cpu,cpuacct:/kubepods/pod1
7:memory:/kubepods/pod1
0::/user.slice/user-1000.slice
malformed_no_colons
";
        let parsed = parse_proc_self_cgroup(hybrid);
        assert_eq!(
            parsed.v2_path,
            Some(PathBuf::from("user.slice/user-1000.slice"))
        );
        assert_eq!(
            parsed.v1_memory_controller,
            Some(("memory".to_owned(), PathBuf::from("kubepods/pod1")))
        );
        assert_eq!(
            parsed.v1_cpu_controller,
            Some(("cpu,cpuacct".to_owned(), PathBuf::from("kubepods/pod1")))
        );

        let comounted = "4:cpu,memory:/slice\n";
        let parsed_co = parse_proc_self_cgroup(comounted);
        assert_eq!(
            parsed_co.v1_memory_controller,
            Some(("cpu,memory".to_owned(), PathBuf::from("slice")))
        );
        assert_eq!(
            parsed_co.v1_cpu_controller,
            Some(("cpu,memory".to_owned(), PathBuf::from("slice")))
        );

        let traversal_v2 = "0::/user.slice/../../etc\n";
        assert_eq!(parse_proc_self_cgroup(traversal_v2).v2_path, None);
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
            Path::new("/data/search_index"),
            |p| {
                if p == Path::new("/data/metadata.db") || p == Path::new("/data/search_index") {
                    Ok((8, 1))
                } else {
                    Ok((259, 2))
                }
            },
        );

        assert_eq!(res.total_ram_bytes, 16_777_216 * 1024);
        assert_eq!(res.metadata_storage, StorageKind::Hdd);
        assert_eq!(res.derived_storage, StorageKind::Ssd);
        assert_eq!(res.search_index_storage, StorageKind::Hdd);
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
            Path::new("nested/search_index"),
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
        assert_eq!(res.search_index_storage, StorageKind::Hdd);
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
        assert!(res.warnings.iter().any(|w| matches!(
            w,
            ProbeWarning::StorageFallback {
                role: StorageRole::SearchIndex,
                ..
            }
        )));
        assert_eq!(StorageRole::SearchIndex.to_string(), "search_index");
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
        let nested_search = temp.path().join("z/search_index");
        let res = probe.probe(&nested_meta, &nested_derived, &nested_search);
        assert_eq!(res.total_ram_bytes, DEFAULT_RAM_BYTES);
        assert!(res.warnings.contains(&ProbeWarning::RamFallback));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cgroup_ancestor_dirs_and_bounded_reader_enforce_contracts() {
        let root = Path::new("/sys/fs/cgroup");
        assert_eq!(
            cgroup_ancestor_dirs(root, Path::new("")).collect::<Vec<_>>(),
            vec![PathBuf::from("/sys/fs/cgroup")]
        );
        assert_eq!(
            cgroup_ancestor_dirs(root, Path::new("a/b")).collect::<Vec<_>>(),
            vec![
                PathBuf::from("/sys/fs/cgroup/a/b"),
                PathBuf::from("/sys/fs/cgroup/a"),
                PathBuf::from("/sys/fs/cgroup"),
            ]
        );

        let temp = TempDir::new().expect("create tempdir");
        let exact_path = temp.path().join("exact.txt");
        let over_path = temp.path().join("over.txt");
        let bad_utf8_path = temp.path().join("bad_utf8.bin");

        fs::write(&exact_path, vec![b'1'; MAX_SYSFS_READ_BYTES]).unwrap();
        fs::write(&over_path, vec![b'1'; MAX_SYSFS_READ_BYTES + 1]).unwrap();
        fs::write(&bad_utf8_path, [0xff, 0xfe]).unwrap();

        assert_eq!(
            read_bounded_string(&exact_path).map(|s| s.len()),
            Some(MAX_SYSFS_READ_BYTES)
        );
        assert_eq!(read_bounded_string(&over_path), None);
        assert_eq!(read_bounded_string(&bad_utf8_path), None);
        assert_eq!(read_bounded_string(&temp.path().join("missing")), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn sys_host_probe_clamps_cgroup_v2_private_ns_ancestors_and_oversized_files() {
        let temp = TempDir::new().expect("create tempdir");
        let proc_root = temp.path().join("proc");
        let sys_root = temp.path().join("sys");
        fs::create_dir_all(proc_root.join("self")).unwrap();
        fs::create_dir_all(sys_root.join("fs/cgroup")).unwrap();

        // Host has 16 GiB RAM and 16 CPUs
        fs::write(proc_root.join("meminfo"), "MemTotal: 16777216 kB\n").unwrap();
        let cpu16 = || NonZeroUsize::new(16);
        let probe = SysHostProbe::with_roots(&proc_root, &sys_root);

        // 1. Private cgroup namespace (0::/): 512 MiB RAM, 2 CPUs -> AutoDefaults reflects clamped values
        fs::write(proc_root.join("self/cgroup"), "0::/\n").unwrap();
        fs::write(
            sys_root.join("fs/cgroup/memory.max"),
            format!("{}\n", 512 * MIB),
        )
        .unwrap();
        fs::write(sys_root.join("fs/cgroup/cpu.max"), "200000 100000\n").unwrap();

        let res_ns = probe.probe_with_host_fns(
            Path::new("/data/meta.db"),
            Path::new("/data/derived"),
            Path::new("/data/search_index"),
            cpu16,
            |_| Err("skip storage probe".to_owned()),
        );
        assert_eq!(res_ns.total_ram_bytes, 512 * MIB);
        assert_eq!(res_ns.cpu_count.get(), 2);
        let defaults = AutoDefaults::compute(&res_ns);
        assert_eq!(defaults.fjall_cache_mb, 64);
        assert_eq!(defaults.fjall_write_buffer_mb, 16);
        assert_eq!(defaults.triage_cache_memory_mb, 64);
        assert!(!res_ns.warnings.contains(&ProbeWarning::RamFallback));
        assert!(!res_ns.warnings.contains(&ProbeWarning::CpuFallback));

        // 2. Multi-level v2 ancestor walk: parent memory.high (1 GiB) < parent memory.max (2 GiB),
        // leaf unlimited ("max"), parent cpu.max = 3 CPUs -> takes minimum across ancestors.
        let parent_dir = sys_root.join("fs/cgroup/parent");
        let leaf_dir = parent_dir.join("leaf");
        fs::create_dir_all(&leaf_dir).unwrap();
        fs::write(proc_root.join("self/cgroup"), "0::/parent/leaf\n").unwrap();
        fs::write(sys_root.join("fs/cgroup/memory.max"), "max\n").unwrap();
        fs::write(sys_root.join("fs/cgroup/cpu.max"), "max 100000\n").unwrap();
        fs::write(
            parent_dir.join("memory.max"),
            format!("{}\n", 2 * 1024 * MIB),
        )
        .unwrap();
        fs::write(parent_dir.join("memory.high"), format!("{}\n", 1024 * MIB)).unwrap();
        fs::write(parent_dir.join("cpu.max"), "250000 100000\n").unwrap();
        fs::write(leaf_dir.join("memory.max"), "max\n").unwrap();
        fs::write(
            leaf_dir.join("memory.high"),
            format!("{}\n", 4 * 1024 * MIB),
        )
        .unwrap();
        fs::write(leaf_dir.join("cpu.max"), "max 100000\n").unwrap();

        let res_hier = probe.probe_with_host_fns(
            Path::new("/data/meta.db"),
            Path::new("/data/derived"),
            Path::new("/data/search_index"),
            cpu16,
            |_| Err("skip".to_owned()),
        );
        assert_eq!(res_hier.total_ram_bytes, 1024 * MIB);
        assert_eq!(res_hier.cpu_count.get(), 3);

        // 3. Host < cgroup does NOT inflate host resources
        fs::write(proc_root.join("meminfo"), "MemTotal: 524288 kB\n").unwrap(); // 512 MiB
        fs::write(parent_dir.join("memory.high"), "max\n").unwrap();
        fs::write(
            parent_dir.join("memory.max"),
            format!("{}\n", 4 * 1024 * MIB),
        )
        .unwrap();
        fs::write(parent_dir.join("cpu.max"), "800000 100000\n").unwrap();
        let res_no_inflate = probe.probe_with_host_fns(
            Path::new("/data/meta.db"),
            Path::new("/data/derived"),
            Path::new("/data/search_index"),
            || NonZeroUsize::new(2),
            |_| Err("skip".to_owned()),
        );
        assert_eq!(res_no_inflate.total_ram_bytes, 512 * MIB);
        assert_eq!(res_no_inflate.cpu_count.get(), 2);

        // 4. Oversized > 64 KiB cgroup file fails closed to host resources
        let oversized_dir = sys_root.join("fs/cgroup/oversized");
        fs::create_dir_all(&oversized_dir).unwrap();
        fs::write(proc_root.join("self/cgroup"), "0::/oversized\n").unwrap();
        fs::write(proc_root.join("meminfo"), "MemTotal: 16777216 kB\n").unwrap();
        fs::write(
            oversized_dir.join("memory.max"),
            vec![b'9'; MAX_SYSFS_READ_BYTES + 1],
        )
        .unwrap();
        fs::write(
            oversized_dir.join("cpu.max"),
            vec![b'9'; MAX_SYSFS_READ_BYTES + 1],
        )
        .unwrap();
        let res_oversized = probe.probe_with_host_fns(
            Path::new("/data/meta.db"),
            Path::new("/data/derived"),
            Path::new("/data/search_index"),
            cpu16,
            |_| Err("skip".to_owned()),
        );
        assert_eq!(res_oversized.total_ram_bytes, 16_777_216 * 1024);
        assert_eq!(res_oversized.cpu_count.get(), 16);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn sys_host_probe_handles_v1_comounted_hybrid_and_absent_cgroup_without_warnings() {
        let temp = TempDir::new().expect("create tempdir");
        let proc_root = temp.path().join("proc");
        let sys_root = temp.path().join("sys");
        fs::create_dir_all(proc_root.join("self")).unwrap();
        fs::create_dir_all(sys_root.join("dev/block/259:2/queue")).unwrap();
        fs::write(sys_root.join("dev/block/259:2/queue/rotational"), "0\n").unwrap();
        fs::write(proc_root.join("meminfo"), "MemTotal: 16777216 kB\n").unwrap();

        let probe = SysHostProbe::with_roots(&proc_root, &sys_root);
        let dev_ssd = |_: &Path| Ok((259, 2));

        // 1. Missing /proc/self/cgroup -> host values, zero warnings
        let res_absent = probe.probe_with_host_fns(
            Path::new("/meta"),
            Path::new("/derived"),
            Path::new("/search_index"),
            || NonZeroUsize::new(8),
            dev_ssd,
        );
        assert_eq!(res_absent.total_ram_bytes, 16_777_216 * 1024);
        assert_eq!(res_absent.cpu_count.get(), 8);
        assert_eq!(res_absent.warnings, Vec::new());

        // 2. Hybrid v1 + v2 with co-mounted `cpu,cpuacct` falling back to `cpu` dir
        fs::write(
            proc_root.join("self/cgroup"),
            "5:memory:/app\n4:cpu,cpuacct:/app\n0::/app\n",
        )
        .unwrap();
        fs::create_dir_all(sys_root.join("fs/cgroup/app")).unwrap();
        fs::write(sys_root.join("fs/cgroup/app/memory.max"), "max\n").unwrap();
        fs::create_dir_all(sys_root.join("fs/cgroup/memory/app")).unwrap();
        fs::write(
            sys_root.join("fs/cgroup/memory/app/memory.limit_in_bytes"),
            format!("{}\n", 2 * 1024 * MIB),
        )
        .unwrap();
        fs::create_dir_all(sys_root.join("fs/cgroup/cpu/app")).unwrap();
        fs::write(
            sys_root.join("fs/cgroup/cpu/app/cpu.cfs_quota_us"),
            "150000\n",
        )
        .unwrap();
        fs::write(
            sys_root.join("fs/cgroup/cpu/app/cpu.cfs_period_us"),
            "100000\n",
        )
        .unwrap();

        let res_hybrid = probe.probe_with_host_fns(
            Path::new("/meta"),
            Path::new("/derived"),
            Path::new("/search_index"),
            || NonZeroUsize::new(8),
            dev_ssd,
        );
        assert_eq!(res_hybrid.total_ram_bytes, 2 * 1024 * MIB);
        assert_eq!(res_hybrid.cpu_count.get(), 2);
        assert_eq!(res_hybrid.warnings, Vec::new());

        // 3. Co-mounted `cpu,cpuacct` directory present directly
        fs::create_dir_all(sys_root.join("fs/cgroup/cpu,cpuacct/app")).unwrap();
        fs::write(
            sys_root.join("fs/cgroup/cpu,cpuacct/app/cpu.cfs_quota_us"),
            "100000\n",
        )
        .unwrap();
        fs::write(
            sys_root.join("fs/cgroup/cpu,cpuacct/app/cpu.cfs_period_us"),
            "100000\n",
        )
        .unwrap();
        let res_comount = probe.probe_with_host_fns(
            Path::new("/meta"),
            Path::new("/derived"),
            Path::new("/search_index"),
            || NonZeroUsize::new(8),
            dev_ssd,
        );
        assert_eq!(res_comount.cpu_count.get(), 1);
        assert_eq!(res_comount.warnings, Vec::new());
    }

    #[test]
    fn auto_defaults_compute_matrix_covers_ram_cpu_and_hybrid_storage() {
        let ram_cases: &[(u64, u32, u32, u32, u32, u32)] = &[
            // (ram_bytes, expected_fjall_cache, wb_hdd, wb_ssd, triage_mb, search_writer_mb)
            (512 * MIB, 64, 16, 16, 64, 64),
            (2 * 1024 * MIB, 128, 64, 64, 128, 64),
            (4 * 1024 * MIB, 256, 64, 128, 256, 128),
            (12 * 1024 * MIB, 768, 64, 128, 768, 256),
            (16 * 1024 * MIB, 1024, 64, 128, 1024, 256),
            (24 * 1024 * MIB, 1024, 64, 128, 1536, 512),
            (128 * 1024 * MIB, 1024, 64, 128, 2048, 512),
        ];
        let cpu_cases: &[(usize, u32, u32)] = &[
            // (cpus, expected_fjall_ssd_workers, expected_search_ssd_merge_threads)
            (1, 2, 1),
            (2, 2, 1),
            (4, 2, 2),
            (8, 2, 4),
            (16, 4, 4),
            (64, 4, 4),
        ];

        for &(
            ram_bytes,
            expected_cache,
            wb_hdd,
            wb_ssd,
            expected_triage,
            expected_search_writer_mb,
        ) in ram_cases
        {
            for &(cpus, ssd_workers, ssd_search_threads) in cpu_cases {
                let cpu_nz = NonZeroUsize::new(cpus).unwrap();

                for &(meta_kind, exp_page, exp_batch, exp_interval) in &[
                    (StorageKind::Hdd, 32_768_u32, 1_000_u32, 30_u32),
                    (StorageKind::Ssd, 16_384_u32, 500_u32, 15_u32),
                ] {
                    for &(derived_kind, exp_wb, exp_workers) in &[
                        (StorageKind::Hdd, wb_hdd, 1_u32),
                        (StorageKind::Ssd, wb_ssd, ssd_workers),
                    ] {
                        for &(search_kind, exp_search_threads) in &[
                            (StorageKind::Hdd, 1_u32),
                            (StorageKind::Ssd, ssd_search_threads),
                        ] {
                            let host = HostResources {
                                total_ram_bytes: ram_bytes,
                                cpu_count: cpu_nz,
                                metadata_storage: meta_kind,
                                derived_storage: derived_kind,
                                search_index_storage: search_kind,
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
                            assert_eq!(defaults.search_writer_memory_mb, expected_search_writer_mb);
                            assert_eq!(defaults.search_merge_threads, exp_search_threads);
                        }
                    }
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn read_rotational_from_sysfs_enforces_bounded_read_limit() {
        let temp = TempDir::new().expect("create tempdir");
        let sys_root = temp.path().join("sys");

        // 1. Direct `dev/block/<major>:<minor>/queue/rotational` exceeding 64 KiB fails closed.
        let direct_queue = sys_root.join("dev/block/8:0/queue");
        fs::create_dir_all(&direct_queue).unwrap();
        let mut oversized = vec![b' '; MAX_SYSFS_READ_BYTES];
        oversized.extend_from_slice(b"0\n");
        fs::write(direct_queue.join("rotational"), &oversized).unwrap();
        let direct_err = read_rotational_from_sysfs(&sys_root, 8, 0)
            .expect_err("oversized direct rotational file must fail");
        assert!(direct_err.contains("cannot read rotational flag"));

        // 2. Partition symlink parent `queue/rotational` exceeding 64 KiB also fails closed.
        let disk_dir = sys_root.join("devices/pci/sda");
        let part_dir = disk_dir.join("sda1");
        fs::create_dir_all(disk_dir.join("queue")).unwrap();
        fs::create_dir_all(&part_dir).unwrap();
        fs::write(disk_dir.join("queue/rotational"), &oversized).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&part_dir, sys_root.join("dev/block/8:1")).unwrap();
        let parent_err = read_rotational_from_sysfs(&sys_root, 8, 1)
            .expect_err("oversized parent rotational file must fail");
        assert!(parent_err.contains("cannot read rotational flag"));
    }

    #[test]
    fn probe_non_linux_uses_detected_cpus_and_warns_only_on_fallback() {
        let detected = probe_non_linux_with_cpu_fn(|| NonZeroUsize::new(12));
        assert_eq!(detected.cpu_count.get(), 12);
        assert_eq!(detected.total_ram_bytes, DEFAULT_RAM_BYTES);
        assert!(!detected.warnings.contains(&ProbeWarning::CpuFallback));
        assert!(detected.warnings.contains(&ProbeWarning::RamFallback));

        let fallback = probe_non_linux_with_cpu_fn(|| None);
        assert_eq!(fallback.cpu_count, DEFAULT_CPU_COUNT);
        assert!(fallback.warnings.contains(&ProbeWarning::CpuFallback));
    }
}
