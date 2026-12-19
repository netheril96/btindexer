//! Verified static web UI directory validation and canonical storage-overlap checks.

use std::fs::{self, File};
use std::io;
use std::path::{Component, Path, PathBuf};

use crate::error::ApiError;

/// Canonicalized, readable static web UI directory containing `index.html` and verified not to
/// overlap any protected runtime storage, lock, sidecar, or Unix domain socket path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedWebUiDir(PathBuf);

impl VerifiedWebUiDir {
    /// Validates that `dir` exists as a readable directory containing a readable regular
    /// `index.html` file and does not overlap any entry in `protected_paths` after symlink-aware
    /// canonicalization relative to `cwd`.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::WebUiDir`] if `dir` is empty, missing, not a directory, lacks a
    /// readable regular `index.html`, if any protected path cannot be canonicalized, or if
    /// `canonical_dir` equals, sits inside, or contains any canonicalized protected path.
    pub fn open_existing(
        dir: &Path,
        protected_paths: &[(&'static str, PathBuf)],
        cwd: &Path,
    ) -> Result<Self, ApiError> {
        if dir.as_os_str().is_empty() {
            return Err(ApiError::WebUiDir {
                path: dir.to_path_buf(),
                reason: "path must not be empty".to_owned(),
            });
        }

        let target_dir = if dir.is_relative() {
            cwd.join(dir)
        } else {
            dir.to_path_buf()
        };

        let canonical_dir = fs::canonicalize(&target_dir).map_err(|err| ApiError::WebUiDir {
            path: dir.to_path_buf(),
            reason: format!("failed to canonicalize directory: {err}"),
        })?;

        let dir_meta = fs::metadata(&canonical_dir).map_err(|err| ApiError::WebUiDir {
            path: dir.to_path_buf(),
            reason: format!("failed to stat directory: {err}"),
        })?;
        if !dir_meta.is_dir() {
            return Err(ApiError::WebUiDir {
                path: dir.to_path_buf(),
                reason: "path is not a directory".to_owned(),
            });
        }

        let index_path = canonical_dir.join("index.html");
        let pre_open_meta = fs::metadata(&index_path).map_err(|err| ApiError::WebUiDir {
            path: dir.to_path_buf(),
            reason: format!("failed to stat '{}': {err}", index_path.display()),
        })?;
        if !pre_open_meta.is_file() {
            return Err(ApiError::WebUiDir {
                path: dir.to_path_buf(),
                reason: format!("'{}' is not a regular file", index_path.display()),
            });
        }

        let index_file = File::open(&index_path).map_err(|err| ApiError::WebUiDir {
            path: dir.to_path_buf(),
            reason: format!("failed to open '{}': {err}", index_path.display()),
        })?;
        let index_meta = index_file.metadata().map_err(|err| ApiError::WebUiDir {
            path: dir.to_path_buf(),
            reason: format!("failed to stat '{}': {err}", index_path.display()),
        })?;
        if !index_meta.is_file() {
            return Err(ApiError::WebUiDir {
                path: dir.to_path_buf(),
                reason: format!("'{}' is not a regular file", index_path.display()),
            });
        }

        for (label, protected_path) in protected_paths {
            let canonical_protected = canonicalize_with_existing_ancestor(protected_path, cwd)
                .map_err(|err| ApiError::WebUiDir {
                    path: dir.to_path_buf(),
                    reason: format!(
                        "failed to canonicalize protected {label} ('{}'): {err}",
                        protected_path.display()
                    ),
                })?;

            if bt_config::is_same_or_descendant(&canonical_protected, &canonical_dir)
                || bt_config::is_same_or_descendant(&canonical_dir, &canonical_protected)
            {
                return Err(ApiError::WebUiDir {
                    path: dir.to_path_buf(),
                    reason: format!(
                        "canonical path '{}' overlaps protected {label} ('{}' -> '{}')",
                        canonical_dir.display(),
                        protected_path.display(),
                        canonical_protected.display()
                    ),
                });
            }
        }

        Ok(Self(canonical_dir))
    }

    /// Returns the canonicalized directory path.
    #[must_use]
    pub fn as_path(&self) -> &Path {
        &self.0
    }
}

const MAX_SYMLINK_HOPS: usize = 40;

/// Resolves `path` (joining relative paths onto canonicalized `cwd`) by canonicalizing the
/// deepest existing ancestor via [`fs::canonicalize`], following dangling symlinks up to
/// [`MAX_SYMLINK_HOPS`], and lexically normalizing only the non-existent tail.
///
/// Strips `Component::CurDir` (`.`) prior to canonicalization without collapsing `..`, preserving
/// POSIX symlink-before-`..` traversal semantics.
fn canonicalize_with_existing_ancestor(path: &Path, cwd: &Path) -> Result<PathBuf, io::Error> {
    if path.as_os_str().is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path must not be empty",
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
    let mut tail_rev: Vec<std::ffi::OsString> = Vec::new();
    let mut symlink_hops: usize = 0;

    loop {
        if current.as_os_str().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("no existing ancestor found for '{}'", path.display()),
            ));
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
                        symlink_hops = symlink_hops.saturating_add(1);
                        if symlink_hops > MAX_SYMLINK_HOPS {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidInput,
                                format!(
                                    "too many symbolic link levels while resolving '{}'",
                                    path.display()
                                ),
                            ));
                        }
                        let target = fs::read_link(&current)?;
                        let mut next_path = if target.is_relative() {
                            let parent_or_cwd = current
                                .parent()
                                .filter(|p| !p.as_os_str().is_empty());
                            match parent_or_cwd {
                                Some(parent) => parent.join(&target),
                                None => match abs_cwd {
                                    Some(ref base) => base.join(&target),
                                    None => fs::canonicalize(cwd)?.join(&target),
                                },
                            }
                        } else {
                            target
                        };
                        for seg in tail_rev.drain(..).rev() {
                            next_path.push(seg);
                        }
                        current = strip_cur_dir(&next_path);
                        continue;
                    }
                    Err(meta_err) if meta_err.kind() != io::ErrorKind::NotFound => {
                        return Err(meta_err);
                    }
                    Ok(_) | Err(_) => {}
                }

                let parent_candidate = {
                    let mut comps: Vec<Component<'_>> = current.components().collect();
                    let Some(popped) = comps.pop() else {
                        return Err(err);
                    };
                    if matches!(popped, Component::Prefix(_) | Component::RootDir) {
                        return Err(err);
                    }
                    tail_rev.push(popped.as_os_str().to_os_string());
                    comps.iter().collect::<PathBuf>()
                };
                current = parent_candidate;
            }
            Err(err) => return Err(err),
        }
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
    use std::fs;
    use tempfile::TempDir;

    use super::*;

    fn create_valid_web_ui(root: &Path, name: &str) -> PathBuf {
        let dir = root.join(name);
        fs::create_dir_all(&dir).expect("create webui dir");
        fs::write(dir.join("index.html"), "<!doctype html><h1>ok</h1>").expect("write index.html");
        dir
    }

    #[test]
    fn open_existing_rejects_missing_non_dir_missing_index_and_directory_index() {
        let tmp = TempDir::new().expect("tempdir");
        let cwd = tmp.path();

        // Missing directory
        let missing = tmp.path().join("does_not_exist");
        assert!(matches!(
            VerifiedWebUiDir::open_existing(&missing, &[], cwd),
            Err(ApiError::WebUiDir { .. })
        ));

        // Regular file instead of directory
        let reg_file = tmp.path().join("not_a_dir");
        fs::write(&reg_file, "hello").expect("write file");
        assert!(matches!(
            VerifiedWebUiDir::open_existing(&reg_file, &[], cwd),
            Err(ApiError::WebUiDir { .. })
        ));

        // Directory missing index.html
        let empty_dir = tmp.path().join("empty_ui");
        fs::create_dir_all(&empty_dir).expect("create empty dir");
        assert!(matches!(
            VerifiedWebUiDir::open_existing(&empty_dir, &[], cwd),
            Err(ApiError::WebUiDir { .. })
        ));

        // index.html is a directory instead of a regular file
        let dir_index = tmp.path().join("dir_index_ui");
        fs::create_dir_all(dir_index.join("index.html")).expect("create index.html dir");
        assert!(matches!(
            VerifiedWebUiDir::open_existing(&dir_index, &[], cwd),
            Err(ApiError::WebUiDir { .. })
        ));
    }

    #[cfg(unix)]
    #[test]
    fn open_existing_rejects_unreadable_dir_and_unreadable_index() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = TempDir::new().expect("tempdir");
        let cwd = tmp.path();

        // Unreadable index.html (0o000)
        let ui_bad_file = create_valid_web_ui(tmp.path(), "unreadable_file_ui");
        let index_path = ui_bad_file.join("index.html");
        fs::set_permissions(&index_path, fs::Permissions::from_mode(0o000)).expect("chmod 000");
        let file_actually_unreadable = File::open(&index_path).is_err();
        if file_actually_unreadable {
            assert!(matches!(
                VerifiedWebUiDir::open_existing(&ui_bad_file, &[], cwd),
                Err(ApiError::WebUiDir { .. })
            ));
        }
        fs::set_permissions(&index_path, fs::Permissions::from_mode(0o644)).expect("restore 644");

        // Unreadable directory (0o000)
        let ui_bad_dir = create_valid_web_ui(tmp.path(), "unreadable_dir_ui");
        fs::set_permissions(&ui_bad_dir, fs::Permissions::from_mode(0o000)).expect("chmod 000 dir");
        let dir_actually_unreadable = fs::metadata(ui_bad_dir.join("index.html")).is_err();
        if dir_actually_unreadable {
            assert!(matches!(
                VerifiedWebUiDir::open_existing(&ui_bad_dir, &[], cwd),
                Err(ApiError::WebUiDir { .. })
            ));
        }
        fs::set_permissions(&ui_bad_dir, fs::Permissions::from_mode(0o755)).expect("restore 755");
    }

    #[cfg(unix)]
    #[test]
    fn open_existing_detects_symlink_and_dotdot_overlaps_for_nonexistent_protected_paths() {
        use std::os::unix::fs::symlink;

        let tmp = TempDir::new().expect("tempdir");
        let cwd = tmp.path();
        let web_ui = create_valid_web_ui(tmp.path(), "srv/webui");
        let web_ui_sub = web_ui.join("sub");
        fs::create_dir_all(&web_ui_sub).expect("create sub");

        // 1. Non-existent storage path under a symlink pointing into web_ui_dir
        let data_link = tmp.path().join("data_link");
        symlink(&web_ui, &data_link).expect("symlink data_link -> web_ui");
        let protected_via_link = [(
            "storage.metadata_db_path",
            data_link.join("missing_nested/metadata.db"),
        )];
        let err = VerifiedWebUiDir::open_existing(&web_ui, &protected_via_link, cwd)
            .expect_err("symlinked protected path inside web_ui_dir must fail");
        assert!(matches!(err, ApiError::WebUiDir { .. }));
        assert!(err.to_string().contains("storage.metadata_db_path"));

        // 2. Symlink + `..` traversal: /tmp/link_to_webui_sub/../data where link -> srv/webui/sub
        // resolves to srv/webui/data (inside srv/webui), even when `data` does not exist yet.
        let sub_link = tmp.path().join("link_to_webui_sub");
        symlink(&web_ui_sub, &sub_link).expect("symlink sub_link -> web_ui/sub");
        let protected_dotdot = [("storage.data_dir", sub_link.join("../data"))];
        let err2 = VerifiedWebUiDir::open_existing(&web_ui, &protected_dotdot, cwd)
            .expect_err("symlink + .. resolving inside web_ui_dir must fail");
        assert!(matches!(err2, ApiError::WebUiDir { .. }));
        assert!(err2.to_string().contains("storage.data_dir"));
    }

    #[test]
    fn open_existing_detects_relative_cwd_unix_socket_and_allows_sibling_and_unicode() {
        let tmp = TempDir::new().expect("tempdir");
        let cwd = tmp.path();

        // Relative `./data` vs absolute web_ui_dir pointing at CWD or CWD/data
        let data_dir = cwd.join("data");
        fs::create_dir_all(&data_dir).expect("create data");
        fs::write(cwd.join("index.html"), "<h1>cwd</h1>").expect("cwd index");
        fs::write(data_dir.join("index.html"), "<h1>data</h1>").expect("data index");
        let rel_protected = [("storage.data_dir", PathBuf::from("./data"))];

        assert!(matches!(
            VerifiedWebUiDir::open_existing(cwd, &rel_protected, cwd),
            Err(ApiError::WebUiDir { .. })
        ));
        assert!(matches!(
            VerifiedWebUiDir::open_existing(&data_dir, &rel_protected, cwd),
            Err(ApiError::WebUiDir { .. })
        ));

        // Overlap with api.listen_unix (non-existent socket file inside web_ui_dir)
        let web_ui = create_valid_web_ui(cwd, "dist");
        let unix_protected = [("api.listen_unix", web_ui.join("api.sock"))];
        let err = VerifiedWebUiDir::open_existing(&web_ui, &unix_protected, cwd)
            .expect_err("unix socket inside web_ui_dir must fail");
        assert!(matches!(err, ApiError::WebUiDir { .. }));
        assert!(err.to_string().contains("api.listen_unix"));

        // Sibling metadata_db_path is allowed
        let sibling_db = [("storage.metadata_db_path", cwd.join("metadata.db"))];
        let verified = VerifiedWebUiDir::open_existing(&web_ui, &sibling_db, cwd)
            .expect("sibling metadata.db must be allowed");
        assert_eq!(verified.as_path(), fs::canonicalize(&web_ui).unwrap());

        // Valid dir with spaces and Unicode characters in path
        let unicode_ui = create_valid_web_ui(cwd, "web ui assets 日本語");
        let verified_unicode = VerifiedWebUiDir::open_existing(&unicode_ui, &sibling_db, cwd)
            .expect("spaces and Unicode dir must succeed");
        assert_eq!(
            verified_unicode.as_path(),
            fs::canonicalize(&unicode_ui).unwrap()
        );

        // Trailing .. after non-existent segment (`web_ui/missing/..` -> `web_ui`) is rejected
        let trailing_dotdot = [("storage.data_dir", web_ui.join("missing/.."))];
        assert!(matches!(
            VerifiedWebUiDir::open_existing(&web_ui, &trailing_dotdot, cwd),
            Err(ApiError::WebUiDir { .. })
        ));

        // Empty web_ui dir and empty protected path fail closed
        assert!(matches!(
            VerifiedWebUiDir::open_existing(Path::new(""), &[], cwd),
            Err(ApiError::WebUiDir { .. })
        ));
        assert!(matches!(
            VerifiedWebUiDir::open_existing(&web_ui, &[("storage.data_dir", PathBuf::new())], cwd),
            Err(ApiError::WebUiDir { .. })
        ));
    }

    #[cfg(unix)]
    #[test]
    fn open_existing_follows_dangling_symlinks_and_fails_closed_on_loops_and_eacces() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let tmp = TempDir::new().expect("tempdir");
        let cwd = tmp.path();
        let web_ui = create_valid_web_ui(cwd, "srv/webui");

        // 1. Dangling symlink pointing directly to non-existent path inside web_ui_dir
        let direct_dangling = cwd.join("dangling_direct");
        symlink(web_ui.join("missing.db"), &direct_dangling).expect("dangling direct");
        assert!(matches!(
            VerifiedWebUiDir::open_existing(
                &web_ui,
                &[("storage.metadata_db_path", direct_dangling)],
                cwd,
            ),
            Err(ApiError::WebUiDir { .. })
        ));

        // 2. Dangling symlink with nested child (`link/child`)
        let dir_dangling = cwd.join("dangling_dir");
        symlink(web_ui.join("missing_dir"), &dir_dangling).expect("dangling dir");
        assert!(matches!(
            VerifiedWebUiDir::open_existing(
                &web_ui,
                &[("storage.derived_dir", dir_dangling.join("child"))],
                cwd,
            ),
            Err(ApiError::WebUiDir { .. })
        ));

        // 3. Dangling symlink + `..` (`link/../data` where `link -> web_ui/missing_sub`)
        let sub_dangling = cwd.join("dangling_sub");
        symlink(web_ui.join("missing_sub"), &sub_dangling).expect("dangling sub");
        assert!(matches!(
            VerifiedWebUiDir::open_existing(
                &web_ui,
                &[("storage.data_dir", sub_dangling.join("../data"))],
                cwd,
            ),
            Err(ApiError::WebUiDir { .. })
        ));

        // 4. Dangling-target symlink cycle (`a -> b/x`, `b -> a/y`) fails closed
        let cyc_a = cwd.join("cyc_a");
        let cyc_b = cwd.join("cyc_b");
        symlink(Path::new("cyc_b/x"), &cyc_a).expect("cyc_a");
        symlink(Path::new("cyc_a/y"), &cyc_b).expect("cyc_b");
        assert!(matches!(
            VerifiedWebUiDir::open_existing(
                &web_ui,
                &[("storage.data_dir", cyc_a)],
                cwd,
            ),
            Err(ApiError::WebUiDir { .. })
        ));

        // 5. Existing direct symlink loop (`loop_a -> loop_b`, `loop_b -> loop_a`) fails closed
        let loop_a = cwd.join("loop_a");
        let loop_b = cwd.join("loop_b");
        symlink(&loop_b, &loop_a).expect("loop_a");
        symlink(&loop_a, &loop_b).expect("loop_b");
        assert!(matches!(
            VerifiedWebUiDir::open_existing(
                &web_ui,
                &[("storage.data_dir", loop_a)],
                cwd,
            ),
            Err(ApiError::WebUiDir { .. })
        ));

        // 6. EACCES permission denied on a protected ancestor directory fails closed (root-safe)
        let locked_parent = cwd.join("locked_parent");
        fs::create_dir_all(&locked_parent).expect("create locked_parent");
        fs::set_permissions(&locked_parent, fs::Permissions::from_mode(0o000)).expect("chmod 000");
        let eacces_enforced = fs::metadata(locked_parent.join("child")).is_err();
        if eacces_enforced {
            assert!(matches!(
                VerifiedWebUiDir::open_existing(
                    &web_ui,
                    &[("storage.data_dir", locked_parent.join("child"))],
                    cwd,
                ),
                Err(ApiError::WebUiDir { .. })
            ));
        }
        fs::set_permissions(&locked_parent, fs::Permissions::from_mode(0o755))
            .expect("restore 755");
    }

    fn relative_path_between(base: &Path, target: &Path) -> Option<PathBuf> {
        let base_comps: Vec<Component<'_>> = base.components().collect();
        let target_comps: Vec<Component<'_>> = target.components().collect();
        let common = base_comps
            .iter()
            .zip(target_comps.iter())
            .take_while(|(a, b)| a == b)
            .count();
        if common == 0 {
            return None;
        }
        let mut rel = PathBuf::new();
        for _ in common..base_comps.len() {
            rel.push("..");
        }
        for comp in &target_comps[common..] {
            rel.push(comp.as_os_str());
        }
        if rel.as_os_str().is_empty() {
            rel.push(".");
        }
        Some(rel)
    }

    #[test]
    fn open_existing_handles_relative_dot_cwd_without_mutating_process_cwd() {
        let tmp = TempDir::new().expect("tempdir");
        let web_ui = create_valid_web_ui(tmp.path(), "webui");
        let rel_dot = Path::new(".");

        // Relative protected path against `cwd = Path::new(".")` resolves against CWD cleanly
        let ok = VerifiedWebUiDir::open_existing(
            &web_ui,
            &[(
                "storage.data_dir",
                PathBuf::from("./nonexistent_relative_data_dir_for_test"),
            )],
            rel_dot,
        );
        assert!(ok.is_ok(), "relative ./path under cwd '.' should resolve: {ok:?}");

        // Relative `dir` and relative non-existent `protected_path` with `cwd = Path::new(".")`
        let canon_cwd = fs::canonicalize(rel_dot).expect("canon cwd");
        let canon_ui = fs::canonicalize(&web_ui).expect("canon webui");
        if let Some(rel_ui) = relative_path_between(&canon_cwd, &canon_ui) {
            assert!(rel_ui.is_relative());
            let rel_overlap = rel_ui.join("missing_db");
            assert!(matches!(
                VerifiedWebUiDir::open_existing(
                    &rel_ui,
                    &[("storage.metadata_db_path", rel_overlap)],
                    rel_dot,
                ),
                Err(ApiError::WebUiDir { .. })
            ));
        }
    }
}
