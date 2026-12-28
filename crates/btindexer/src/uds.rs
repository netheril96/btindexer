//! Race-free, fail-closed Unix domain socket listener binding and inode-verified RAII cleanup.

use std::fs::{self, Permissions};
use std::io;
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};

pub(crate) use bt_config::path_safety::normalize_parent_dir;
use bt_config::{MAX_UNIX_SOCKET_PATH_BYTES, UnixSocketMode};
use tokio::net::UnixListener;

use crate::error::ApiError;

/// RAII guard for a published Unix domain socket that unlinks ONLY if `(dev, ino)` still matches.
#[derive(Debug)]
pub struct UnixSocketGuard {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl UnixSocketGuard {
    /// Returns the filesystem path of the bound socket.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns the device ID captured at bind time.
    #[must_use]
    pub const fn dev(&self) -> u64 {
        self.dev
    }

    /// Returns the inode number captured at bind time.
    #[must_use]
    pub const fn ino(&self) -> u64 {
        self.ino
    }
}

impl Drop for UnixSocketGuard {
    fn drop(&mut self) {
        if let Ok(meta) = fs::symlink_metadata(&self.path)
            && meta.dev() == self.dev
            && meta.ino() == self.ino
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

struct TempSocketGuard {
    path: Option<PathBuf>,
}

impl TempSocketGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for TempSocketGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = fs::remove_file(path);
        }
    }
}

trait UdsPublishOps {
    fn hard_link(&self, src: &Path, dst: &Path) -> io::Result<()>;
    fn rename(&self, src: &Path, dst: &Path) -> io::Result<()>;
}

struct RealUdsPublishOps;

impl UdsPublishOps for RealUdsPublishOps {
    fn hard_link(&self, src: &Path, dst: &Path) -> io::Result<()> {
        fs::hard_link(src, dst)
    }

    fn rename(&self, src: &Path, dst: &Path) -> io::Result<()> {
        fs::rename(src, dst)
    }
}

pub(crate) fn build_temp_socket_path(final_path: &Path, suffix: u32) -> PathBuf {
    let parent = normalize_parent_dir(final_path);
    parent.join(format!(".bti.{suffix:08x}"))
}

fn check_path_len(path: &Path) -> Result<(), ApiError> {
    let actual_bytes = path.as_os_str().len();
    if actual_bytes > MAX_UNIX_SOCKET_PATH_BYTES {
        return Err(ApiError::UnixSocketPathTooLong {
            path: path.to_path_buf(),
            actual_bytes,
            max_bytes: MAX_UNIX_SOCKET_PATH_BYTES,
        });
    }
    Ok(())
}

/// Binds a Unix domain socket at `final_path` with `mode` using a fail-closed temp-bind + `chmod`
/// + atomic publish sequence, returning the bound [`UnixListener`] and an inode-verified [`UnixSocketGuard`].
///
/// # Errors
///
/// Fails closed with [`ApiError`] if `final_path` or its sibling `.bti.<8-hex>` temp path exceeds
/// `107` bytes, if `final_path` is an existing non-socket (file, symlink, or directory), if an
/// active listener is already accepting connections at `final_path`, or on any OS bind/publish failure.
pub fn bind_unix_listener(
    final_path: &Path,
    mode: UnixSocketMode,
) -> Result<(UnixListener, UnixSocketGuard), ApiError> {
    bind_unix_listener_with_ops(final_path, mode, &RealUdsPublishOps)
}

fn bind_unix_listener_with_ops(
    final_path: &Path,
    mode: UnixSocketMode,
    ops: &dyn UdsPublishOps,
) -> Result<(UnixListener, UnixSocketGuard), ApiError> {
    check_path_len(final_path)?;

    let parent = normalize_parent_dir(final_path);
    let rand_suffix: u32 = rand::random();
    let temp_path = build_temp_socket_path(final_path, rand_suffix);
    check_path_len(&temp_path)?;

    fs::create_dir_all(parent).map_err(|source| ApiError::Bind {
        address: final_path.display().to_string(),
        source,
    })?;

    let publish_via_hard_link = match fs::symlink_metadata(final_path) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => true,
        Err(err) => return Err(ApiError::Io(err)),
        Ok(meta) => {
            if !meta.file_type().is_socket() {
                return Err(ApiError::UnixPathNotASocket {
                    path: final_path.to_path_buf(),
                });
            }
            match StdUnixStream::connect(final_path) {
                Ok(_stream) => {
                    return Err(ApiError::UnixSocketInUse {
                        path: final_path.to_path_buf(),
                    });
                }
                Err(err) if err.kind() == io::ErrorKind::ConnectionRefused => false,
                Err(source) => {
                    return Err(ApiError::Bind {
                        address: final_path.display().to_string(),
                        source,
                    });
                }
            }
        }
    };

    let listener = UnixListener::bind(&temp_path).map_err(|source| ApiError::Bind {
        address: final_path.display().to_string(),
        source,
    })?;
    let mut temp_guard = TempSocketGuard::new(temp_path.clone());

    fs::set_permissions(&temp_path, Permissions::from_mode(mode.get()))?;
    let temp_meta = fs::symlink_metadata(&temp_path)?;
    let (dev, ino) = (temp_meta.dev(), temp_meta.ino());

    if publish_via_hard_link {
        if let Err(err) = ops.hard_link(&temp_path, final_path) {
            if err.kind() == io::ErrorKind::AlreadyExists {
                return Err(ApiError::UnixSocketInUse {
                    path: final_path.to_path_buf(),
                });
            }
            return Err(ApiError::Io(err));
        }
        // Dropping `temp_guard` removes `temp_path` while `final_path` keeps the socket inode alive.
    } else {
        ops.rename(&temp_path, final_path)?;
        temp_guard.disarm();
    }

    let guard = UnixSocketGuard {
        path: final_path.to_path_buf(),
        dev,
        ino,
    };
    Ok((listener, guard))
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixListener as StdUnixListener;

    use tempfile::TempDir;

    use super::*;

    fn temp_dir_with_spaces() -> TempDir {
        tempfile::Builder::new()
            .prefix("btindexer uds test ")
            .tempdir()
            .expect("create tempdir")
    }

    fn count_temp_sockets(dir: &Path) -> usize {
        fs::read_dir(dir)
            .expect("read dir")
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with(".bti."))
            })
            .count()
    }

    #[tokio::test]
    async fn uds_binds_with_0600_mode_in_path_with_spaces_and_cleans_up_on_drop() {
        let dir = temp_dir_with_spaces();
        let sock_path = dir.path().join("api socket.sock");
        let mode = UnixSocketMode::DEFAULT;

        let (listener, guard) = bind_unix_listener(&sock_path, mode).expect("bind uds");
        let meta = fs::symlink_metadata(&sock_path).expect("socket metadata");
        assert!(meta.file_type().is_socket());
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        assert_eq!(count_temp_sockets(dir.path()), 0);
        assert_eq!(guard.path(), sock_path.as_path());

        drop(listener);
        drop(guard);
        assert!(!sock_path.exists());
    }

    #[tokio::test]
    async fn uds_replaces_stale_connection_refused_socket_cleanly() {
        let dir = temp_dir_with_spaces();
        let sock_path = dir.path().join("stale.sock");

        let stale_listener = StdUnixListener::bind(&sock_path).expect("bind stale");
        drop(stale_listener);
        assert!(sock_path.exists());

        let custom_mode = UnixSocketMode::new(0o660).expect("valid mode");
        let (_listener, guard) =
            bind_unix_listener(&sock_path, custom_mode).expect("replace stale socket");
        let meta = fs::symlink_metadata(&sock_path).expect("replaced socket metadata");
        assert_eq!(meta.permissions().mode() & 0o777, 0o660);
        assert_eq!(count_temp_sockets(dir.path()), 0);
        drop(guard);
    }

    #[tokio::test]
    async fn uds_refuses_to_overwrite_regular_file_symlink_directory_or_live_socket() {
        let dir = temp_dir_with_spaces();

        // 1. Regular file untouched
        let regular = dir.path().join("regular.sock");
        fs::write(&regular, b"do-not-delete").expect("write regular");
        let err_reg = bind_unix_listener(&regular, UnixSocketMode::DEFAULT)
            .expect_err("regular file must fail");
        assert!(matches!(err_reg, ApiError::UnixPathNotASocket { .. }));
        assert_eq!(fs::read(&regular).expect("read regular"), b"do-not-delete");

        // 2. Symlink untouched
        let target = dir.path().join("target.txt");
        fs::write(&target, b"target-data").expect("write target");
        let symlink = dir.path().join("link.sock");
        std::os::unix::fs::symlink(&target, &symlink).expect("create symlink");
        let err_sym =
            bind_unix_listener(&symlink, UnixSocketMode::DEFAULT).expect_err("symlink must fail");
        assert!(matches!(err_sym, ApiError::UnixPathNotASocket { .. }));
        assert!(
            fs::symlink_metadata(&symlink)
                .expect("symlink metadata")
                .file_type()
                .is_symlink()
        );
        assert_eq!(fs::read(&target).expect("read target"), b"target-data");

        // 3. Directory untouched
        let sub_dir = dir.path().join("dir.sock");
        fs::create_dir(&sub_dir).expect("create dir");
        let err_dir =
            bind_unix_listener(&sub_dir, UnixSocketMode::DEFAULT).expect_err("dir must fail");
        assert!(matches!(err_dir, ApiError::UnixPathNotASocket { .. }));
        assert!(sub_dir.is_dir());

        // 4. Live socket untouched
        let live_path = dir.path().join("live.sock");
        let (_live_listener, live_guard) =
            bind_unix_listener(&live_path, UnixSocketMode::DEFAULT).expect("bind live");
        let live_meta = fs::symlink_metadata(&live_path).expect("live meta");
        let err_live = bind_unix_listener(&live_path, UnixSocketMode::DEFAULT)
            .expect_err("live socket must fail");
        assert!(matches!(err_live, ApiError::UnixSocketInUse { .. }));
        let after_meta = fs::symlink_metadata(&live_path).expect("live meta after");
        assert_eq!(
            (live_meta.dev(), live_meta.ino()),
            (after_meta.dev(), after_meta.ino())
        );
        drop(live_guard);
    }

    #[test]
    fn uds_normalizes_relative_empty_parent_and_rejects_temp_path_over_107_bytes() {
        assert_eq!(normalize_parent_dir(Path::new("api.sock")), Path::new("."));
        assert_eq!(
            build_temp_socket_path(Path::new("api.sock"), 0x1234_abcd),
            PathBuf::from("./.bti.1234abcd")
        );

        let dir = TempDir::new().expect("tempdir");
        // Construct a nested directory such that `<parent>/a.sock` is <= 107 bytes,
        // while `<parent>/.bti.xxxxxxxx` exceeds 107 bytes (e.g. parent len = 95 => final=102, temp=109).
        let base_len = dir.path().as_os_str().len();
        assert!(base_len < 90, "unexpectedly long tempdir: {base_len}");
        let pad_len = 95 - base_len - 1;
        let nested = dir.path().join("x".repeat(pad_len));
        let final_path = nested.join("a.sock");
        assert!(final_path.as_os_str().len() <= MAX_UNIX_SOCKET_PATH_BYTES);
        assert!(
            build_temp_socket_path(&final_path, 0).as_os_str().len() > MAX_UNIX_SOCKET_PATH_BYTES
        );

        let err = bind_unix_listener(&final_path, UnixSocketMode::DEFAULT)
            .expect_err("oversized temp path must fail closed");
        assert!(matches!(err, ApiError::UnixSocketPathTooLong { .. }));
        assert!(!nested.exists());
    }

    #[tokio::test]
    async fn uds_failed_rename_cleans_up_temp_socket_without_leaks() {
        struct FailingRenameOps;
        impl UdsPublishOps for FailingRenameOps {
            fn hard_link(&self, src: &Path, dst: &Path) -> io::Result<()> {
                fs::hard_link(src, dst)
            }

            fn rename(&self, _src: &Path, _dst: &Path) -> io::Result<()> {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "simulated rename failure",
                ))
            }
        }

        let dir = temp_dir_with_spaces();
        let sock_path = dir.path().join("stale.sock");
        let stale = StdUnixListener::bind(&sock_path).expect("bind stale");
        drop(stale);

        let err =
            bind_unix_listener_with_ops(&sock_path, UnixSocketMode::DEFAULT, &FailingRenameOps)
                .expect_err("simulated rename failure");
        assert!(matches!(err, ApiError::Io(_)));
        assert_eq!(count_temp_sockets(dir.path()), 0);
        assert!(sock_path.exists());
    }

    #[tokio::test]
    async fn uds_guard_drop_refuses_to_unlink_externally_replaced_socket() {
        let dir = temp_dir_with_spaces();
        let sock_path = dir.path().join("replace.sock");

        let (listener_a, guard_a) =
            bind_unix_listener(&sock_path, UnixSocketMode::DEFAULT).expect("bind A");
        let old_ino = guard_a.ino();

        // Bind B at a distinct path while A is still live so the filesystem cannot recycle A's
        // inode (e.g. under Podman overlayfs), then atomically replace `sock_path` with B.
        let sock_b_path = dir.path().join("replace_b.sock");
        let listener_b = StdUnixListener::bind(&sock_b_path).expect("bind B");
        fs::rename(&sock_b_path, &sock_path).expect("replace A with B");
        let meta_b = fs::symlink_metadata(&sock_path).expect("meta B");
        assert_ne!(meta_b.ino(), old_ino);
        drop(listener_a);

        // Dropping guard_a must NOT unlink socket B.
        drop(guard_a);
        let meta_after = fs::symlink_metadata(&sock_path).expect("B still exists");
        assert_eq!(
            (meta_after.dev(), meta_after.ino()),
            (meta_b.dev(), meta_b.ino())
        );
        drop(listener_b);
    }

    #[tokio::test]
    async fn uds_hard_link_already_exists_returns_in_use_without_leaking_temp_socket() {
        struct AlreadyExistsHardLinkOps;
        impl UdsPublishOps for AlreadyExistsHardLinkOps {
            fn hard_link(&self, _src: &Path, _dst: &Path) -> io::Result<()> {
                Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "simulated concurrent startup race",
                ))
            }

            fn rename(&self, src: &Path, dst: &Path) -> io::Result<()> {
                fs::rename(src, dst)
            }
        }

        let dir = temp_dir_with_spaces();
        let sock_path = dir.path().join("race.sock");

        let err = bind_unix_listener_with_ops(
            &sock_path,
            UnixSocketMode::DEFAULT,
            &AlreadyExistsHardLinkOps,
        )
        .expect_err("simulated hard_link AlreadyExists");
        assert!(matches!(err, ApiError::UnixSocketInUse { .. }));
        assert_eq!(count_temp_sockets(dir.path()), 0);
        assert!(!sock_path.exists());
    }
}
