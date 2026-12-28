//! Shared lexical path normalization, descendant checks, symlink-aware canonicalization, and
//! portable advisory directory locks.

use std::ffi::OsString;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::path::{Component, Path, PathBuf};

use thiserror::Error;

/// Policy controlling how [`canonicalize_with_existing_ancestor_from`] handles dangling symlinks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DanglingSymlinkPolicy {
    /// Reject any direct or intermediate dangling symlink with [`PathSafetyError::DanglingSymlink`].
    Reject,
    /// Follow dangling symlinks up to `max_hops` hops before failing with [`PathSafetyError::SymlinkLoop`].
    ResolveBounded {
        /// Maximum number of symlink hops to follow.
        max_hops: usize,
    },
}

/// Errors returned by [`canonicalize_with_existing_ancestor`] and
/// [`canonicalize_with_existing_ancestor_from`].
#[derive(Debug, Error)]
pub enum PathSafetyError {
    /// A direct or intermediate dangling symlink was encountered under [`DanglingSymlinkPolicy::Reject`].
    #[error("dangling symlink at '{}'", .0.display())]
    DanglingSymlink(PathBuf),
    /// Symlink loop encountered or `max_hops` exceeded during symlink resolution.
    #[error("{}", format_symlink_loop(path, *max_hops))]
    SymlinkLoop {
        /// Original path being resolved.
        path: PathBuf,
        /// Configured hop limit when running under [`DanglingSymlinkPolicy::ResolveBounded`].
        max_hops: Option<usize>,
    },
    /// Input path was syntactically invalid (e.g., empty).
    #[error("{0}")]
    InvalidPath(String),
    /// Underlying filesystem I/O error.
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Errors returned by [`DirAdvisoryLock`].
#[derive(Debug, Error)]
pub enum DirLockError {
    /// Directory or lock path was empty or lacked a terminal file/directory component (e.g., `/`).
    #[error("invalid lock directory path '{}'", .0.display())]
    InvalidPath(PathBuf),
    /// Another handle already holds the advisory OS lock on the `.lock` file.
    #[error("directory lock already held at '{}'", .0.display())]
    AlreadyLocked(PathBuf),
    /// Underlying filesystem I/O error.
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Exclusive non-blocking OS advisory lock on a sibling `.lock` file (e.g., `<dir>.lock`).
#[derive(Debug)]
pub struct DirAdvisoryLock {
    _file: File,
    path: PathBuf,
}

impl DirAdvisoryLock {
    /// Computes the sibling `<dir>.lock` path for `dir` after lexical normalization, or `None` if
    /// `dir` is empty or lacks a terminal component (such as `/` or `.`).
    #[must_use]
    pub fn lock_path_for_dir(dir: &Path) -> Option<PathBuf> {
        if dir.as_os_str().is_empty() {
            return None;
        }
        let norm = lexical_normalize(dir);
        let name = norm.file_name()?;
        let mut lock_name = OsString::from(name);
        lock_name.push(".lock");
        Some(norm.with_file_name(lock_name))
    }

    /// Acquires an exclusive non-blocking OS lock on `lock_path`, creating parent directories
    /// and the lock file if needed.
    ///
    /// # Errors
    ///
    /// Returns [`DirLockError::InvalidPath`] if `lock_path` is empty or lacks a terminal file
    /// name, [`DirLockError::AlreadyLocked`] if another handle holds the lock, or
    /// [`DirLockError::Io`] on filesystem error.
    pub fn acquire(lock_path: PathBuf) -> Result<Self, DirLockError> {
        if lock_path.as_os_str().is_empty() || lock_path.file_name().is_none() {
            return Err(DirLockError::InvalidPath(lock_path));
        }
        if let Some(parent) = lock_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        match file.try_lock() {
            Ok(()) => Ok(Self {
                _file: file,
                path: lock_path,
            }),
            Err(TryLockError::WouldBlock) => Err(DirLockError::AlreadyLocked(lock_path)),
            Err(TryLockError::Error(err)) => Err(DirLockError::Io(err)),
        }
    }

    /// Acquires an exclusive non-blocking OS lock on `<dir>.lock`.
    ///
    /// # Errors
    ///
    /// Returns [`DirLockError::InvalidPath`], [`DirLockError::AlreadyLocked`], or
    /// [`DirLockError::Io`].
    pub fn acquire_for_dir(dir: &Path) -> Result<Self, DirLockError> {
        let lock_path = Self::lock_path_for_dir(dir)
            .ok_or_else(|| DirLockError::InvalidPath(dir.to_path_buf()))?;
        Self::acquire(lock_path)
    }

    /// Returns the filesystem path of the `.lock` file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Pure lexical normalization of `.` and `..` without touching the filesystem.
#[must_use]
pub fn lexical_normalize(path: &Path) -> PathBuf {
    let mut is_absolute = false;
    let mut out: Vec<Component<'_>> = Vec::new();

    for comp in path.components() {
        match comp {
            Component::RootDir => {
                is_absolute = true;
                out.push(comp);
            }
            Component::CurDir => {}
            Component::ParentDir => match out.last() {
                Some(Component::Normal(_)) => {
                    out.pop();
                }
                _ if !is_absolute => {
                    out.push(Component::ParentDir);
                }
                _ => {}
            },
            Component::Prefix(_) | Component::Normal(_) => out.push(comp),
        }
    }

    if out.is_empty() {
        PathBuf::from(".")
    } else {
        out.iter().collect()
    }
}

/// Anchors a relative `path` against `std::env::current_dir()` and normalizes it lexically.
///
/// # Errors
///
/// Returns [`io::Error`] if reading the current working directory fails for a relative path.
pub fn anchor_and_normalize(path: &Path) -> io::Result<PathBuf> {
    let anchored = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    Ok(lexical_normalize(&anchored))
}

/// Normalizes a file path's parent directory so bare relative filenames (`"dht_nodes.pb"`)
/// map to `"."` instead of an empty path (`""`).
#[must_use]
pub fn normalize_parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

fn is_posix_root(path: &Path) -> bool {
    let mut comps = path.components();
    matches!(comps.next(), Some(Component::RootDir)) && comps.next().is_none()
}

/// If `path` is a normalized pure-relative ancestor consisting only of `.` (`Some(0)`) or
/// `n >= 1` `..` components (`Some(n)`), returns that upward depth; otherwise returns `None`.
fn pure_relative_upward_depth(path: &Path) -> Option<usize> {
    let mut comps = path.components();
    let first = comps.next()?;
    match first {
        Component::CurDir => comps.next().is_none().then_some(0),
        Component::ParentDir => {
            let mut depth = 1usize;
            for comp in comps {
                match comp {
                    Component::ParentDir => depth = depth.saturating_add(1),
                    _ => return None,
                }
            }
            Some(depth)
        }
        _ => None,
    }
}

/// Returns `true` if pre-normalized `candidate` equals pre-normalized `dir` or lexically sits
/// underneath `dir`.
///
/// Empty paths always return `false`.
#[must_use]
pub fn is_same_or_descendant_normalized(candidate: &Path, dir: &Path) -> bool {
    if candidate.as_os_str().is_empty() || dir.as_os_str().is_empty() {
        return false;
    }
    if candidate == dir {
        return true;
    }
    if is_posix_root(dir) {
        return !candidate
            .components()
            .any(|c| matches!(c, Component::Prefix(_)));
    }
    if let Some(ancestor_up_depth) = pure_relative_upward_depth(dir) {
        if candidate
            .components()
            .any(|c| matches!(c, Component::Prefix(_) | Component::RootDir))
        {
            return false;
        }
        let candidate_up_depth = candidate
            .components()
            .take_while(|c| matches!(c, Component::ParentDir))
            .count();
        return candidate_up_depth <= ancestor_up_depth;
    }
    if candidate.is_absolute() != dir.is_absolute() {
        return false;
    }
    candidate.starts_with(dir)
}

/// Returns `true` if `candidate` equals `dir` or lexically sits underneath `dir` after pure
/// lexical `.`/`..` normalization.
///
/// Empty paths always return `false`.
#[must_use]
pub fn is_same_or_descendant(candidate: &Path, dir: &Path) -> bool {
    if candidate.as_os_str().is_empty() || dir.as_os_str().is_empty() {
        return false;
    }
    let norm_candidate = lexical_normalize(candidate);
    let norm_dir = lexical_normalize(dir);
    is_same_or_descendant_normalized(&norm_candidate, &norm_dir)
}

/// Resolves `path` (joining relative paths onto canonicalized `cwd`) by canonicalizing the
/// deepest existing ancestor via [`fs::canonicalize`], applying `policy` to dangling symlinks,
/// and lexically normalizing only the non-existent tail.
///
/// Strips `Component::CurDir` (`.`) prior to canonicalization without collapsing `..`, preserving
/// POSIX symlink-before-`..` traversal semantics.
///
/// # Errors
///
/// Returns [`PathSafetyError::InvalidPath`] if `path` is empty,
/// [`PathSafetyError::DanglingSymlink`] under [`DanglingSymlinkPolicy::Reject`],
/// [`PathSafetyError::SymlinkLoop`] if `max_hops` is exceeded under
/// [`DanglingSymlinkPolicy::ResolveBounded`], or [`PathSafetyError::Io`] on filesystem failure.
pub fn canonicalize_with_existing_ancestor_from(
    path: &Path,
    cwd: &Path,
    policy: DanglingSymlinkPolicy,
) -> Result<PathBuf, PathSafetyError> {
    if path.as_os_str().is_empty() {
        return Err(PathSafetyError::InvalidPath(
            "path must not be empty".to_owned(),
        ));
    }

    let abs_cwd = if path.is_relative() {
        Some(fs::canonicalize(cwd)?)
    } else {
        None
    };
    let joined = match abs_cwd {
        Some(ref base) => base.join(path),
        None => path.to_path_buf(),
    };
    let mut current = strip_cur_dir(&joined);
    let mut tail_rev: Vec<OsString> = Vec::new();
    let mut symlink_hops: usize = 0;

    loop {
        if current.as_os_str().is_empty() {
            return Err(PathSafetyError::Io(io::Error::new(
                io::ErrorKind::NotFound,
                format!("no existing ancestor found for '{}'", path.display()),
            )));
        }

        match fs::canonicalize(&current) {
            Ok(canon_ancestor) => {
                return Ok(append_normalized_tail(
                    &canon_ancestor,
                    tail_rev.iter().rev().map(Path::new),
                ));
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                match fs::symlink_metadata(&current) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        current = resolve_dangling_symlink_hop(
                            path,
                            &current,
                            cwd,
                            abs_cwd.as_deref(),
                            &mut tail_rev,
                            &mut symlink_hops,
                            policy,
                        )?;
                        continue;
                    }
                    Err(meta_err) if meta_err.kind() != io::ErrorKind::NotFound => {
                        return Err(PathSafetyError::Io(meta_err));
                    }
                    Ok(_) | Err(_) => {}
                }

                let mut comps: Vec<Component<'_>> = current.components().collect();
                let Some(popped) = comps.pop() else {
                    return Err(PathSafetyError::Io(err));
                };
                if matches!(popped, Component::Prefix(_) | Component::RootDir) {
                    return Err(PathSafetyError::Io(err));
                }
                tail_rev.push(popped.as_os_str().to_os_string());
                current = comps.iter().collect::<PathBuf>();
            }
            Err(err) => {
                if !matches!(
                    err.kind(),
                    io::ErrorKind::PermissionDenied | io::ErrorKind::NotADirectory
                ) && has_unresolvable_symlink_ancestor(&current)
                {
                    let max_hops = match policy {
                        DanglingSymlinkPolicy::Reject => None,
                        DanglingSymlinkPolicy::ResolveBounded { max_hops } => Some(max_hops),
                    };
                    return Err(PathSafetyError::SymlinkLoop {
                        path: path.to_path_buf(),
                        max_hops,
                    });
                }
                return Err(PathSafetyError::Io(err));
            }
        }
    }
}

fn resolve_dangling_symlink_hop(
    orig_path: &Path,
    current: &Path,
    cwd: &Path,
    abs_cwd: Option<&Path>,
    tail_rev: &mut Vec<OsString>,
    symlink_hops: &mut usize,
    policy: DanglingSymlinkPolicy,
) -> Result<PathBuf, PathSafetyError> {
    let DanglingSymlinkPolicy::ResolveBounded { max_hops } = policy else {
        return Err(PathSafetyError::DanglingSymlink(current.to_path_buf()));
    };
    *symlink_hops = symlink_hops.saturating_add(1);
    if *symlink_hops > max_hops {
        return Err(PathSafetyError::SymlinkLoop {
            path: orig_path.to_path_buf(),
            max_hops: Some(max_hops),
        });
    }
    let target = fs::read_link(current)?;
    let mut next_path = if target.is_relative() {
        let parent_or_cwd = current.parent().filter(|p| !p.as_os_str().is_empty());
        match parent_or_cwd {
            Some(parent) => parent.join(&target),
            None => match abs_cwd {
                Some(base) => base.join(&target),
                None => fs::canonicalize(cwd)?.join(&target),
            },
        }
    } else {
        target
    };
    for seg in tail_rev.drain(..).rev() {
        next_path.push(seg);
    }
    Ok(strip_cur_dir(&next_path))
}

fn format_symlink_loop(path: &Path, max_hops: Option<usize>) -> String {
    match max_hops {
        Some(limit) => format!(
            "too many symbolic link levels (>{limit}) while resolving '{}'",
            path.display()
        ),
        None => format!("symbolic link loop while resolving '{}'", path.display()),
    }
}

fn has_unresolvable_symlink_ancestor(path: &Path) -> bool {
    let mut cursor = path.to_path_buf();
    loop {
        if let Ok(meta) = fs::symlink_metadata(&cursor)
            && meta.file_type().is_symlink()
            && let Err(canon_err) = fs::canonicalize(&cursor)
            && !matches!(
                canon_err.kind(),
                io::ErrorKind::NotFound
                    | io::ErrorKind::PermissionDenied
                    | io::ErrorKind::NotADirectory
            )
        {
            return true;
        }
        if !cursor.pop() {
            return false;
        }
    }
}

/// Convenience wrapper for [`canonicalize_with_existing_ancestor_from`] using
/// `std::env::current_dir()` when `path` is relative.
///
/// # Errors
///
/// Returns [`PathSafetyError`] on invalid paths, dangling symlinks (under `Reject`), symlink
/// loops, or underlying I/O errors.
pub fn canonicalize_with_existing_ancestor(
    path: &Path,
    policy: DanglingSymlinkPolicy,
) -> Result<PathBuf, PathSafetyError> {
    if path.is_relative() {
        let cwd = std::env::current_dir()?;
        canonicalize_with_existing_ancestor_from(path, &cwd, policy)
    } else {
        canonicalize_with_existing_ancestor_from(path, Path::new("/"), policy)
    }
}

fn strip_cur_dir(path: &Path) -> PathBuf {
    let out: PathBuf = path
        .components()
        .filter(|c| !matches!(c, Component::CurDir))
        .collect();
    if out.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        out
    }
}

fn append_normalized_tail<'a>(
    canon_ancestor: &Path,
    tail: impl Iterator<Item = &'a Path>,
) -> PathBuf {
    let mut is_absolute = false;
    let mut out: Vec<Component<'_>> = Vec::new();
    for comp in canon_ancestor.components() {
        if matches!(comp, Component::Prefix(_) | Component::RootDir) {
            is_absolute = true;
        }
        out.push(comp);
    }

    for seg in tail {
        for comp in seg.components() {
            match comp {
                Component::CurDir | Component::Prefix(_) | Component::RootDir => {}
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
    }

    out.iter().collect()
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn lexical_normalize_and_is_same_or_descendant_behave_consistently() {
        assert_eq!(lexical_normalize(Path::new("")), PathBuf::from("."));
        assert_eq!(
            lexical_normalize(Path::new("./a/b/../c")),
            PathBuf::from("a/c")
        );
        assert_eq!(
            lexical_normalize(Path::new("/a/b/../../..")),
            PathBuf::from("/")
        );
        assert_eq!(
            lexical_normalize(Path::new("a/../../b")),
            PathBuf::from("../b")
        );

        assert!(is_same_or_descendant(Path::new("/a/b"), Path::new("/a/b")));
        assert!(is_same_or_descendant(
            Path::new("/a/b/c"),
            Path::new("/a/b")
        ));
        assert!(!is_same_or_descendant(
            Path::new("/a/bc"),
            Path::new("/a/b")
        ));
        assert!(!is_same_or_descendant(
            Path::new("/a/b"),
            Path::new("/a/bc")
        ));
        assert!(!is_same_or_descendant(Path::new(""), Path::new("/")));
        assert!(!is_same_or_descendant(Path::new("/"), Path::new("")));
        assert!(is_same_or_descendant(
            Path::new("./data/sub"),
            Path::new("data")
        ));
    }

    #[test]
    fn normalize_parent_dir_maps_bare_filenames_to_dot() {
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
        assert_eq!(normalize_parent_dir(Path::new("/")), Path::new("."));
    }

    #[cfg(unix)]
    #[test]
    fn canonicalize_with_existing_ancestor_from_handles_reject_and_resolve_bounded() {
        use std::os::unix::fs::symlink;

        let tmp = TempDir::new().expect("tempdir");
        let canon_tmp = fs::canonicalize(tmp.path()).expect("canon tmp");
        let existing_dir = canon_tmp.join("existing");
        fs::create_dir_all(&existing_dir).expect("mkdir existing");
        let existing_file = existing_dir.join("file.txt");
        fs::write(&existing_file, b"ok").expect("write file");

        // Relative existing & non-existent descendants
        assert_eq!(
            canonicalize_with_existing_ancestor_from(
                Path::new("existing/file.txt"),
                tmp.path(),
                DanglingSymlinkPolicy::Reject,
            )
            .expect("relative existing"),
            existing_file
        );
        assert_eq!(
            canonicalize_with_existing_ancestor_from(
                Path::new("existing/missing/sub"),
                tmp.path(),
                DanglingSymlinkPolicy::Reject,
            )
            .expect("non-existent descendant"),
            existing_dir.join("missing/sub")
        );

        // Empty path fails
        assert!(matches!(
            canonicalize_with_existing_ancestor_from(
                Path::new(""),
                tmp.path(),
                DanglingSymlinkPolicy::Reject,
            ),
            Err(PathSafetyError::InvalidPath(_))
        ));

        // Direct & intermediate dangling symlinks under Reject
        let dangling = canon_tmp.join("dangling");
        symlink(Path::new("existing/target_missing"), &dangling).expect("dangling");
        assert!(matches!(
            canonicalize_with_existing_ancestor_from(
                &dangling,
                tmp.path(),
                DanglingSymlinkPolicy::Reject,
            ),
            Err(PathSafetyError::DanglingSymlink(ref p)) if p == &dangling
        ));
        assert!(matches!(
            canonicalize_with_existing_ancestor_from(
                &dangling.join("sub"),
                tmp.path(),
                DanglingSymlinkPolicy::Reject,
            ),
            Err(PathSafetyError::DanglingSymlink(ref p)) if p == &dangling
        ));

        // Dangling symlinks + chained relative symlinks under ResolveBounded
        let hop1 = canon_tmp.join("hop1");
        let hop2 = canon_tmp.join("hop2");
        symlink(Path::new("hop2/leaf"), &hop1).expect("hop1 -> hop2/leaf");
        symlink(Path::new("existing/deep_missing"), &hop2).expect("hop2 -> existing/deep_missing");
        assert_eq!(
            canonicalize_with_existing_ancestor_from(
                &hop1,
                tmp.path(),
                DanglingSymlinkPolicy::ResolveBounded { max_hops: 40 },
            )
            .expect("chained relative symlinks resolve"),
            existing_dir.join("deep_missing/leaf")
        );
        assert_eq!(
            canonicalize_with_existing_ancestor_from(
                &dangling.join("sub"),
                tmp.path(),
                DanglingSymlinkPolicy::ResolveBounded { max_hops: 40 },
            )
            .expect("dangling + child resolves"),
            existing_dir.join("target_missing/sub")
        );

        // POSIX symlink-before-`..` traversal and trailing `..` over non-existent segments
        let existing_sub = existing_dir.join("sub");
        fs::create_dir_all(&existing_sub).expect("mkdir sub");
        let link_to_sub = canon_tmp.join("link_to_sub");
        symlink(&existing_sub, &link_to_sub).expect("symlink link_to_sub -> existing/sub");
        for policy in [
            DanglingSymlinkPolicy::Reject,
            DanglingSymlinkPolicy::ResolveBounded { max_hops: 40 },
        ] {
            assert_eq!(
                canonicalize_with_existing_ancestor_from(
                    &link_to_sub.join("../target"),
                    tmp.path(),
                    policy,
                )
                .expect("symlink before .."),
                existing_dir.join("target")
            );
        }
        assert_eq!(
            canonicalize_with_existing_ancestor_from(
                &existing_dir.join("missing/.."),
                tmp.path(),
                DanglingSymlinkPolicy::Reject,
            )
            .expect("trailing .. on missing segment"),
            existing_dir
        );
    }

    #[cfg(unix)]
    #[test]
    fn canonicalize_with_existing_ancestor_from_rejects_symlink_loops_and_exceeded_hops() {
        use std::os::unix::fs::symlink;

        let tmp = TempDir::new().expect("tempdir");
        let canon_tmp = fs::canonicalize(tmp.path()).expect("canon tmp");
        let existing_dir = canon_tmp.join("existing");
        fs::create_dir_all(&existing_dir).expect("mkdir existing");

        // Direct (`loop_a`) and intermediate (`loop_a/child`) symlink loops hit SymlinkLoop under both policies
        let loop_a = canon_tmp.join("a");
        let loop_b = canon_tmp.join("b");
        symlink(Path::new("b"), &loop_a).expect("a -> b");
        symlink(Path::new("a"), &loop_b).expect("b -> a");
        for loop_path in [loop_a.clone(), loop_a.join("child")] {
            assert!(
                matches!(
                    canonicalize_with_existing_ancestor_from(
                        &loop_path,
                        tmp.path(),
                        DanglingSymlinkPolicy::Reject,
                    ),
                    Err(PathSafetyError::SymlinkLoop { max_hops: None, .. })
                ),
                "expected SymlinkLoop under Reject for {loop_path:?}"
            );
            assert!(
                matches!(
                    canonicalize_with_existing_ancestor_from(
                        &loop_path,
                        tmp.path(),
                        DanglingSymlinkPolicy::ResolveBounded { max_hops: 40 },
                    ),
                    Err(PathSafetyError::SymlinkLoop {
                        max_hops: Some(40),
                        ..
                    })
                ),
                "expected SymlinkLoop under ResolveBounded for {loop_path:?}"
            );
        }

        // Userspace bounded hop limit triggers SymlinkLoop when dangling symlink chain exceeds max_hops
        let hop0 = canon_tmp.join("hop0");
        let hop1 = canon_tmp.join("hop1");
        let hop2 = canon_tmp.join("hop2");
        symlink(Path::new("hop1"), &hop0).expect("hop0 -> hop1");
        symlink(Path::new("hop2"), &hop1).expect("hop1 -> hop2");
        symlink(Path::new("existing/deep_missing"), &hop2).expect("hop2 -> existing/deep_missing");
        assert!(matches!(
            canonicalize_with_existing_ancestor_from(
                &hop0,
                tmp.path(),
                DanglingSymlinkPolicy::ResolveBounded { max_hops: 2 },
            ),
            Err(PathSafetyError::SymlinkLoop {
                max_hops: Some(2),
                ..
            })
        ));
    }

    #[test]
    fn dir_advisory_lock_enforces_exclusivity_drop_release_and_path_validation() {
        assert_eq!(DirAdvisoryLock::lock_path_for_dir(Path::new("")), None);
        assert_eq!(DirAdvisoryLock::lock_path_for_dir(Path::new("/")), None);
        assert_eq!(DirAdvisoryLock::lock_path_for_dir(Path::new(".")), None);
        assert_eq!(
            DirAdvisoryLock::lock_path_for_dir(Path::new("a/derived")),
            Some(PathBuf::from("a/derived.lock"))
        );
        assert!(matches!(
            DirAdvisoryLock::acquire(PathBuf::new()),
            Err(DirLockError::InvalidPath(_))
        ));
        assert!(matches!(
            DirAdvisoryLock::acquire(PathBuf::from("/")),
            Err(DirLockError::InvalidPath(_))
        ));

        let tmp = TempDir::new().expect("tempdir");
        let target_dir = tmp.path().join("derived");
        let lock = DirAdvisoryLock::acquire_for_dir(&target_dir).expect("acquire");
        assert_eq!(lock.path(), tmp.path().join("derived.lock"));

        assert!(matches!(
            DirAdvisoryLock::acquire_for_dir(&target_dir),
            Err(DirLockError::AlreadyLocked(ref p)) if p == lock.path()
        ));

        drop(lock);
        let reacquired =
            DirAdvisoryLock::acquire_for_dir(&target_dir).expect("reacquire after drop");
        drop(reacquired);

        let deep_target = tmp.path().join("nested/deep/derived");
        let deep_lock =
            DirAdvisoryLock::acquire_for_dir(&deep_target).expect("acquire creates nested parents");
        assert_eq!(
            deep_lock.path(),
            tmp.path().join("nested/deep/derived.lock")
        );
        assert!(deep_lock.path().exists());
        drop(deep_lock);
    }
}
