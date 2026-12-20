//! Bounded sequential page-cache pre-warming for Fjall derived keyspace SST directories.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const PREWARM_READ_CHUNK_BYTES: usize = 1024 * 1024;
const MAX_KEYSPACE_WALK_DEPTH: usize = 3;

/// Cooperative cancellation token for derived page-cache pre-warming.
#[derive(Debug, Clone, Default)]
pub struct PrewarmCancellation(Arc<AtomicBool>);

impl PrewarmCancellation {
    /// Creates a new uncancelled [`PrewarmCancellation`] token.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Marks the token cancelled so in-flight pre-warming stops promptly.
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }

    /// Returns `true` if [`PrewarmCancellation::cancel`] has been called.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Byte and wall-clock budgets for sequential derived page-cache pre-warming.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DerivedPrewarmConfig {
    /// Maximum total bytes to read sequentially across keyspace directories (`0` skips pre-warm).
    pub max_bytes: u64,
    /// Maximum wall-clock duration before stopping pre-warm (`Duration::ZERO` skips pre-warm).
    pub max_duration: Duration,
}

/// Terminal outcome of a derived page-cache pre-warm run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrewarmOutcome {
    /// All candidate regular files across all target directories were read within budgets.
    Completed,
    /// Stopped because `max_bytes` was reached with unread bytes remaining.
    BudgetReached,
    /// Stopped because `max_duration` elapsed before completion.
    TimeLimitReached,
    /// Stopped because [`PrewarmCancellation`] was triggered.
    Cancelled,
    /// Skipped immediately because `max_bytes == 0` or `max_duration.is_zero()`.
    Skipped,
    /// Stopped on an unexpected filesystem I/O error.
    StoppedOnError,
}

/// Summary metrics and outcome returned by derived page-cache pre-warming.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrewarmReport {
    /// Terminal outcome of the pre-warm pass.
    pub outcome: PrewarmOutcome,
    /// Number of regular files opened and entered for reading.
    pub files_read: usize,
    /// Total bytes sequentially read into the reusable buffer.
    pub bytes_read: u64,
    /// Elapsed wall-clock duration measured by the pre-warm clock.
    pub elapsed: Duration,
}

enum FileReadOutcome {
    Eof,
    BudgetReached(Duration),
    TimeLimitReached(Duration),
    Cancelled(Duration),
    StoppedOnError(Duration),
}

pub(crate) fn prewarm_dirs_sequential_with_clock(
    dirs: &[&Path],
    cfg: &DerivedPrewarmConfig,
    cancel: &PrewarmCancellation,
    mut now: impl FnMut() -> Instant,
) -> PrewarmReport {
    if cancel.is_cancelled() {
        return report(PrewarmOutcome::Cancelled, 0, 0, Duration::ZERO);
    }
    if cfg.max_bytes == 0 || cfg.max_duration.is_zero() {
        return report(PrewarmOutcome::Skipped, 0, 0, Duration::ZERO);
    }

    let start = now();
    let mut buf = vec![0u8; PREWARM_READ_CHUNK_BYTES];
    let mut files_read = 0usize;
    let mut bytes_read = 0u64;

    for &dir in dirs {
        if let Some(early_report) = prewarm_single_dir(
            dir,
            cfg,
            cancel,
            start,
            &mut now,
            &mut buf,
            &mut files_read,
            &mut bytes_read,
        ) {
            return early_report;
        }
    }

    report(
        PrewarmOutcome::Completed,
        files_read,
        bytes_read,
        now().saturating_duration_since(start),
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "directory walker shares prewarm budgets, cancellation, clock, buffer, and counters"
)]
fn prewarm_single_dir(
    dir: &Path,
    cfg: &DerivedPrewarmConfig,
    cancel: &PrewarmCancellation,
    start: Instant,
    now: &mut impl FnMut() -> Instant,
    buf: &mut [u8],
    files_read: &mut usize,
    bytes_read: &mut u64,
) -> Option<PrewarmReport> {
    if let Some(early) = check_limits(cancel, cfg, start, now, *files_read, *bytes_read) {
        return Some(early);
    }

    let Ok(paths) = collect_dir_files(dir) else {
        return Some(report(
            PrewarmOutcome::StoppedOnError,
            *files_read,
            *bytes_read,
            now().saturating_duration_since(start),
        ));
    };

    for path in paths {
        if let Some(early) = check_limits(cancel, cfg, start, now, *files_read, *bytes_read) {
            return Some(early);
        }

        let (mut file, file_len) = match open_regular_non_symlink(&path) {
            Ok(Some(opened)) => opened,
            Ok(None) => continue,
            Err(err) => {
                tracing::warn!(
                    path = %path.display(),
                    error = %err,
                    "prewarm failed to open candidate file"
                );
                return Some(report(
                    PrewarmOutcome::StoppedOnError,
                    *files_read,
                    *bytes_read,
                    now().saturating_duration_since(start),
                ));
            }
        };

        if *bytes_read >= cfg.max_bytes {
            if file_len > 0 {
                return Some(report(
                    PrewarmOutcome::BudgetReached,
                    *files_read,
                    *bytes_read,
                    now().saturating_duration_since(start),
                ));
            }
            continue;
        }

        *files_read += 1;
        let outcome = read_file_within_budget(
            &path,
            &mut file,
            file_len,
            buf,
            bytes_read,
            cfg,
            cancel,
            start,
            now,
        );
        match outcome {
            FileReadOutcome::Eof => {}
            FileReadOutcome::BudgetReached(elapsed) => {
                return Some(report(
                    PrewarmOutcome::BudgetReached,
                    *files_read,
                    *bytes_read,
                    elapsed,
                ));
            }
            FileReadOutcome::TimeLimitReached(elapsed) => {
                return Some(report(
                    PrewarmOutcome::TimeLimitReached,
                    *files_read,
                    *bytes_read,
                    elapsed,
                ));
            }
            FileReadOutcome::Cancelled(elapsed) => {
                return Some(report(
                    PrewarmOutcome::Cancelled,
                    *files_read,
                    *bytes_read,
                    elapsed,
                ));
            }
            FileReadOutcome::StoppedOnError(elapsed) => {
                return Some(report(
                    PrewarmOutcome::StoppedOnError,
                    *files_read,
                    *bytes_read,
                    elapsed,
                ));
            }
        }
    }

    None
}

fn check_limits(
    cancel: &PrewarmCancellation,
    cfg: &DerivedPrewarmConfig,
    start: Instant,
    now: &mut impl FnMut() -> Instant,
    files_read: usize,
    bytes_read: u64,
) -> Option<PrewarmReport> {
    if cancel.is_cancelled() {
        return Some(report(
            PrewarmOutcome::Cancelled,
            files_read,
            bytes_read,
            now().saturating_duration_since(start),
        ));
    }
    let elapsed = now().saturating_duration_since(start);
    if elapsed >= cfg.max_duration {
        return Some(report(
            PrewarmOutcome::TimeLimitReached,
            files_read,
            bytes_read,
            elapsed,
        ));
    }
    None
}

const fn report(
    outcome: PrewarmOutcome,
    files_read: usize,
    bytes_read: u64,
    elapsed: Duration,
) -> PrewarmReport {
    PrewarmReport {
        outcome,
        files_read,
        bytes_read,
        elapsed,
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "sequential reader tracks file handle, reusable buffer, budgets, cancellation, and clock"
)]
fn read_file_within_budget(
    path: &Path,
    file: &mut File,
    file_len: u64,
    buf: &mut [u8],
    bytes_read: &mut u64,
    cfg: &DerivedPrewarmConfig,
    cancel: &PrewarmCancellation,
    start: Instant,
    now: &mut impl FnMut() -> Instant,
) -> FileReadOutcome {
    let mut file_bytes_read = 0u64;
    loop {
        if cancel.is_cancelled() {
            return FileReadOutcome::Cancelled(now().saturating_duration_since(start));
        }
        let elapsed = now().saturating_duration_since(start);
        if elapsed >= cfg.max_duration {
            return FileReadOutcome::TimeLimitReached(elapsed);
        }

        let remaining = cfg.max_bytes.saturating_sub(*bytes_read);
        if remaining == 0 {
            if file_bytes_read < file_len {
                return FileReadOutcome::BudgetReached(elapsed);
            }
            return FileReadOutcome::Eof;
        }

        let buf_len_u64 = u64::try_from(buf.len()).unwrap_or(u64::MAX);
        let to_read = usize::try_from(remaining.min(buf_len_u64)).unwrap_or(buf.len());
        match file.read(&mut buf[..to_read]) {
            Ok(0) => return FileReadOutcome::Eof,
            Ok(n) => {
                let n_u64 = u64::try_from(n).unwrap_or(u64::MAX);
                *bytes_read = bytes_read.saturating_add(n_u64);
                file_bytes_read = file_bytes_read.saturating_add(n_u64);
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => {
                tracing::warn!(
                    path = %path.display(),
                    error = %err,
                    "prewarm failed while reading file"
                );
                return FileReadOutcome::StoppedOnError(now().saturating_duration_since(start));
            }
        }
    }
}

fn collect_dir_files(root: &Path) -> Result<Vec<PathBuf>, io::Error> {
    let mut files = Vec::new();
    collect_dir_files_recursive(root, 0, &mut files)?;
    files.sort();
    Ok(files)
}

fn collect_dir_files_recursive(
    dir: &Path,
    depth: usize,
    out: &mut Vec<PathBuf>,
) -> Result<(), io::Error> {
    if depth >= MAX_KEYSPACE_WALK_DEPTH {
        return Ok(());
    }

    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => {
            tracing::warn!(
                path = %dir.display(),
                error = %err,
                "prewarm failed to read directory"
            );
            return Err(err);
        }
    };

    for entry_res in entries {
        let entry = match entry_res {
            Ok(entry) => entry,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => {
                tracing::warn!(
                    path = %dir.display(),
                    error = %err,
                    "prewarm failed while iterating directory"
                );
                return Err(err);
            }
        };

        let ft = match entry.file_type() {
            Ok(ft) => ft,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => {
                tracing::warn!(
                    path = %entry.path().display(),
                    error = %err,
                    "prewarm failed to inspect directory entry type"
                );
                return Err(err);
            }
        };

        if ft.is_symlink() {
            continue;
        }
        if ft.is_file() {
            out.push(entry.path());
        } else if ft.is_dir() && depth + 1 < MAX_KEYSPACE_WALK_DEPTH {
            collect_dir_files_recursive(&entry.path(), depth + 1, out)?;
        }
    }

    Ok(())
}

fn open_regular_non_symlink(path: &Path) -> Result<Option<(File, u64)>, io::Error> {
    #[cfg(unix)]
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => file,
        Err(err)
            if err.kind() == io::ErrorKind::NotFound
                || matches!(err.raw_os_error(), Some(libc::ELOOP | libc::ENXIO)) =>
        {
            return Ok(None);
        }
        Err(err) => return Err(err),
    };

    #[cfg(not(unix))]
    let file = {
        let symlink_meta = match fs::symlink_metadata(path) {
            Ok(meta) => meta,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err),
        };
        if symlink_meta.file_type().is_symlink() || !symlink_meta.file_type().is_file() {
            return Ok(None);
        }
        match File::open(path) {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err),
        }
    };

    let meta = file.metadata()?;
    if !meta.file_type().is_file() {
        return Ok(None);
    }
    Ok(Some((file, meta.len())))
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    #[cfg(unix)]
    use std::os::unix::fs::{PermissionsExt, symlink};
    #[cfg(unix)]
    use std::os::unix::net::UnixListener;
    #[cfg(unix)]
    use std::process::Command;

    use tempfile::TempDir;

    use super::*;

    fn write_bytes(path: &Path, len: usize, fill: u8) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("create parent dirs");
        }
        fs::write(path, vec![fill; len]).expect("write test file");
    }

    fn cfg(max_bytes: u64, max_duration: Duration) -> DerivedPrewarmConfig {
        DerivedPrewarmConfig {
            max_bytes,
            max_duration,
        }
    }

    #[test]
    fn cancelled_takes_precedence_over_skipped() {
        let dir = TempDir::new().expect("tempdir");
        let cancel = PrewarmCancellation::new();
        cancel.cancel();
        assert!(cancel.is_cancelled());

        let r1 = prewarm_dirs_sequential_with_clock(
            &[dir.path()],
            &cfg(0, Duration::ZERO),
            &cancel,
            Instant::now,
        );
        assert_eq!(
            r1,
            PrewarmReport {
                outcome: PrewarmOutcome::Cancelled,
                files_read: 0,
                bytes_read: 0,
                elapsed: Duration::ZERO,
            }
        );

        let r2 = prewarm_dirs_sequential_with_clock(
            &[dir.path()],
            &cfg(0, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(r2.outcome, PrewarmOutcome::Cancelled);

        let r3 = prewarm_dirs_sequential_with_clock(
            &[dir.path()],
            &cfg(1024, Duration::ZERO),
            &cancel,
            Instant::now,
        );
        assert_eq!(r3.outcome, PrewarmOutcome::Cancelled);
    }

    #[test]
    fn zero_budget_or_zero_duration_returns_skipped_without_reading() {
        let dir = TempDir::new().expect("tempdir");
        write_bytes(&dir.path().join("a.sst"), 512, 0x11);
        let cancel = PrewarmCancellation::new();

        let r1 = prewarm_dirs_sequential_with_clock(
            &[dir.path()],
            &cfg(0, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(
            r1,
            PrewarmReport {
                outcome: PrewarmOutcome::Skipped,
                files_read: 0,
                bytes_read: 0,
                elapsed: Duration::ZERO,
            }
        );

        let r2 = prewarm_dirs_sequential_with_clock(
            &[dir.path()],
            &cfg(1024, Duration::ZERO),
            &cancel,
            Instant::now,
        );
        assert_eq!(
            r2,
            PrewarmReport {
                outcome: PrewarmOutcome::Skipped,
                files_read: 0,
                bytes_read: 0,
                elapsed: Duration::ZERO,
            }
        );
    }

    #[test]
    fn multi_dir_priority_truncation_reads_in_dir_and_sorted_path_order() {
        let tmp = TempDir::new().expect("tempdir");
        let d1 = tmp.path().join("ks_1");
        let d2 = tmp.path().join("ks_2");
        let d3 = tmp.path().join("ks_3");

        write_bytes(&d1.join("b.sst"), 100, 1);
        write_bytes(&d1.join("a.sst"), 100, 2);
        write_bytes(&d2.join("01.sst"), 150, 3);
        write_bytes(&d2.join("02.sst"), 150, 4);
        write_bytes(&d3.join("01.sst"), 500, 5);

        let cancel = PrewarmCancellation::new();

        // Budget stops exactly inside d2/02.sst: d1 (200) + d2/01 (150) + partial d2/02 (50) = 400.
        let r = prewarm_dirs_sequential_with_clock(
            &[&d1, &d2, &d3],
            &cfg(400, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(r.outcome, PrewarmOutcome::BudgetReached);
        assert_eq!(r.files_read, 4);
        assert_eq!(r.bytes_read, 400);

        // Budget matches d1 + d2/01 (350) exactly; d2/02 still has unread bytes -> BudgetReached
        // without opening/counting d2/02 as read.
        let r_exact_prev = prewarm_dirs_sequential_with_clock(
            &[&d1, &d2, &d3],
            &cfg(350, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(r_exact_prev.outcome, PrewarmOutcome::BudgetReached);
        assert_eq!(r_exact_prev.files_read, 3);
        assert_eq!(r_exact_prev.bytes_read, 350);

        // Full budget completes all 3 directories.
        let r_full = prewarm_dirs_sequential_with_clock(
            &[&d1, &d2, &d3],
            &cfg(10_000, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(r_full.outcome, PrewarmOutcome::Completed);
        assert_eq!(r_full.files_read, 5);
        assert_eq!(r_full.bytes_read, 1_000);
    }

    #[test]
    fn exact_max_bytes_boundaries_single_and_multi_chunk_zero_overshoot() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().join("ks");

        let small_size = 4096usize;
        write_bytes(&dir.join("01_small.sst"), small_size, 0xaa);
        let cancel = PrewarmCancellation::new();

        // size - 1 -> BudgetReached, zero overshoot
        let r_minus = prewarm_dirs_sequential_with_clock(
            &[&dir],
            &cfg((small_size - 1) as u64, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(r_minus.outcome, PrewarmOutcome::BudgetReached);
        assert_eq!(r_minus.files_read, 1);
        assert_eq!(r_minus.bytes_read, (small_size - 1) as u64);

        // exact size -> Completed
        let r_exact = prewarm_dirs_sequential_with_clock(
            &[&dir],
            &cfg(small_size as u64, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(r_exact.outcome, PrewarmOutcome::Completed);
        assert_eq!(r_exact.files_read, 1);
        assert_eq!(r_exact.bytes_read, small_size as u64);

        // size + 1 -> Completed
        let r_plus = prewarm_dirs_sequential_with_clock(
            &[&dir],
            &cfg((small_size + 1) as u64, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(r_plus.outcome, PrewarmOutcome::Completed);
        assert_eq!(r_plus.files_read, 1);
        assert_eq!(r_plus.bytes_read, small_size as u64);

        // Trailing zero-byte file at exact max_bytes still yields Completed.
        write_bytes(&dir.join("02_empty.sst"), 0, 0);
        let r_trailing_empty = prewarm_dirs_sequential_with_clock(
            &[&dir],
            &cfg(small_size as u64, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(r_trailing_empty.outcome, PrewarmOutcome::Completed);
        assert_eq!(r_trailing_empty.files_read, 1);
        assert_eq!(r_trailing_empty.bytes_read, small_size as u64);

        // Multi-chunk > 1 MiB (1.5 MiB file with max_bytes = 1 MiB + 123).
        let multi_dir = tmp.path().join("multi");
        let large_size = (PREWARM_READ_CHUNK_BYTES * 3) / 2;
        write_bytes(&multi_dir.join("large.sst"), large_size, 0xbb);

        let budget = (PREWARM_READ_CHUNK_BYTES as u64) + 123;
        let r_multi = prewarm_dirs_sequential_with_clock(
            &[&multi_dir],
            &cfg(budget, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(r_multi.outcome, PrewarmOutcome::BudgetReached);
        assert_eq!(r_multi.files_read, 1);
        assert_eq!(r_multi.bytes_read, budget);

        // Multi-chunk exact EOF.
        let r_multi_exact = prewarm_dirs_sequential_with_clock(
            &[&multi_dir],
            &cfg(large_size as u64, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(r_multi_exact.outcome, PrewarmOutcome::Completed);
        assert_eq!(r_multi_exact.files_read, 1);
        assert_eq!(r_multi_exact.bytes_read, large_size as u64);
    }

    #[test]
    fn injected_clock_time_limit_reached_boundaries() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().join("ks");
        write_bytes(&dir.join("01.sst"), 1024, 1);
        write_bytes(&dir.join("02.sst"), 1024, 2);

        let cancel = PrewarmCancellation::new();
        let base = Instant::now();

        // First call returns start (base), second call (dir check) already hits max_duration.
        let calls = Cell::new(0u64);
        let r_immediate = prewarm_dirs_sequential_with_clock(
            &[&dir],
            &cfg(10_000, Duration::from_millis(50)),
            &cancel,
            || {
                let n = calls.get();
                calls.set(n + 1);
                if n == 0 {
                    base
                } else {
                    base + Duration::from_millis(50)
                }
            },
        );
        assert_eq!(r_immediate.outcome, PrewarmOutcome::TimeLimitReached);
        assert_eq!(r_immediate.files_read, 0);
        assert_eq!(r_immediate.bytes_read, 0);
        assert_eq!(r_immediate.elapsed, Duration::from_millis(50));

        // Advances past max_duration after reading first file, before reading second file.
        // Call sequence: 0=start, 1=dir check, 2=file1 check, 3=read1 check, 4=read1 eof check,
        // 5=file2 check -> hit 100ms.
        let calls = Cell::new(0u64);
        let r_mid = prewarm_dirs_sequential_with_clock(
            &[&dir],
            &cfg(10_000, Duration::from_millis(100)),
            &cancel,
            || {
                let n = calls.get();
                calls.set(n + 1);
                if n < 5 {
                    base + Duration::from_millis(n * 10)
                } else {
                    base + Duration::from_millis(100)
                }
            },
        );
        assert_eq!(r_mid.outcome, PrewarmOutcome::TimeLimitReached);
        assert_eq!(r_mid.files_read, 1);
        assert_eq!(r_mid.bytes_read, 1024);
        assert_eq!(r_mid.elapsed, Duration::from_millis(100));
    }

    #[test]
    fn pre_cancelled_and_mid_chunk_cancellation() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().join("ks");
        let large_size = (PREWARM_READ_CHUNK_BYTES * 3) / 2;
        write_bytes(&dir.join("01_large.sst"), large_size, 0x55);
        write_bytes(&dir.join("02_next.sst"), 1024, 0x66);

        // Pre-cancelled with files present reads zero bytes.
        let pre = PrewarmCancellation::new();
        pre.cancel();
        let r_pre = prewarm_dirs_sequential_with_clock(
            &[&dir],
            &cfg(10_000_000, Duration::from_secs(10)),
            &pre,
            Instant::now,
        );
        assert_eq!(
            r_pre,
            PrewarmReport {
                outcome: PrewarmOutcome::Cancelled,
                files_read: 0,
                bytes_read: 0,
                elapsed: Duration::ZERO,
            }
        );

        // Mid-chunk cancellation via injected clock after chunk 1 (1 MiB) of 01_large.sst.
        let mid_cancel = PrewarmCancellation::new();
        let mid_cancel_clone = mid_cancel.clone();
        let base = Instant::now();
        let calls = Cell::new(0u64);
        let r_mid = prewarm_dirs_sequential_with_clock(
            &[&dir],
            &cfg(10_000_000, Duration::from_secs(10)),
            &mid_cancel,
            || {
                let n = calls.get();
                calls.set(n + 1);
                // Call 0: start; 1: dir; 2: file1; 3: chunk1 time check -> trigger cancel so
                // chunk1 finishes (1 MiB) and chunk2 stops at the top-of-loop cancel check.
                if n == 3 {
                    mid_cancel_clone.cancel();
                }
                base + Duration::from_millis(n)
            },
        );
        assert_eq!(r_mid.outcome, PrewarmOutcome::Cancelled);
        assert_eq!(r_mid.files_read, 1);
        assert_eq!(r_mid.bytes_read, PREWARM_READ_CHUNK_BYTES as u64);
    }

    #[cfg(unix)]
    #[test]
    fn unix_symlinks_fifo_and_socket_skipped_without_blocking() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().join("ks");
        fs::create_dir_all(&dir).expect("mkdir");

        let outside_file = tmp.path().join("outside_secret.dat");
        write_bytes(&outside_file, 2048, 0x99);
        let outside_dir = tmp.path().join("outside_dir");
        write_bytes(&outside_dir.join("nested.dat"), 2048, 0x88);

        // Valid regular file inside dir.
        write_bytes(&dir.join("00_regular.sst"), 256, 0x11);

        // Symlinked file, dangling symlink, symlinked subdir.
        let symlink_file = dir.join("01_link.sst");
        symlink(&outside_file, &symlink_file).expect("symlink file");
        let dangling_link = dir.join("02_dangling.sst");
        symlink(tmp.path().join("nonexistent.sst"), &dangling_link).expect("dangling symlink");
        let symlink_dir = dir.join("03_link_dir");
        symlink(&outside_dir, &symlink_dir).expect("symlink dir");

        // mkfifo FIFO (must not block on open or read!).
        let fifo_path = dir.join("04_pipe.fifo");
        let status = Command::new("mkfifo")
            .arg(&fifo_path)
            .status()
            .expect("invoke mkfifo");
        assert!(status.success(), "mkfifo must succeed");

        // Unix domain socket (ENXIO on open).
        let sock_path = dir.join("05_sock.sock");
        let _listener = UnixListener::bind(&sock_path).expect("bind unix socket");

        // Verify direct open_regular_non_symlink behavior on each special path.
        assert!(
            open_regular_non_symlink(&symlink_file)
                .expect("eloop returns Ok(None)")
                .is_none()
        );
        assert!(
            open_regular_non_symlink(&dangling_link)
                .expect("dangling symlink returns Ok(None)")
                .is_none()
        );
        assert!(
            open_regular_non_symlink(&fifo_path)
                .expect("fifo with O_NONBLOCK returns Ok(None) without blocking")
                .is_none()
        );
        assert!(
            open_regular_non_symlink(&sock_path)
                .expect("unix socket ENXIO returns Ok(None)")
                .is_none()
        );

        let cancel = PrewarmCancellation::new();
        let report = prewarm_dirs_sequential_with_clock(
            &[&dir],
            &cfg(1024 * 1024, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(report.outcome, PrewarmOutcome::Completed);
        assert_eq!(report.files_read, 1);
        assert_eq!(report.bytes_read, 256);
    }

    #[test]
    fn walk_depth_boundary_reads_depth_3_and_skips_depth_4() {
        let tmp = TempDir::new().expect("tempdir");
        let root = tmp.path().join("ks");

        write_bytes(&root.join("d1.sst"), 10, 1); // depth 1
        write_bytes(&root.join("tables/d2.sst"), 20, 2); // depth 2
        write_bytes(&root.join("tables/0/d3.sst"), 30, 3); // depth 3
        write_bytes(&root.join("tables/0/too_deep/d4.sst"), 40, 4); // depth 4 -> skipped

        let cancel = PrewarmCancellation::new();
        let report = prewarm_dirs_sequential_with_clock(
            &[&root],
            &cfg(1024 * 1024, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(report.outcome, PrewarmOutcome::Completed);
        assert_eq!(report.files_read, 3);
        assert_eq!(report.bytes_read, 60);
    }

    #[test]
    fn unicode_spaces_paths_and_missing_dirs() {
        let tmp = TempDir::new().expect("tempdir");
        let missing = tmp.path().join("does_not_exist");
        let unicode_dir = tmp.path().join("keyspace 目录 with spaces");
        write_bytes(
            &unicode_dir.join("sub dir/データ file 🦀.sst"),
            128,
            0x42,
        );

        let cancel = PrewarmCancellation::new();
        let report = prewarm_dirs_sequential_with_clock(
            &[&missing, &unicode_dir],
            &cfg(1024 * 1024, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );
        assert_eq!(report.outcome, PrewarmOutcome::Completed);
        assert_eq!(report.files_read, 1);
        assert_eq!(report.bytes_read, 128);
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_file_returns_stopped_on_error() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().join("ks");
        let readable = dir.join("01_ok.sst");
        let unreadable = dir.join("02_blocked.sst");
        write_bytes(&readable, 64, 1);
        write_bytes(&unreadable, 64, 2);

        fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o000))
            .expect("chmod 000");

        // Non-root guard: root / CAP_DAC_OVERRIDE can still open chmod 000 files.
        if File::open(&unreadable).is_ok() {
            fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o644))
                .expect("restore perms");
            return;
        }

        let cancel = PrewarmCancellation::new();
        let report = prewarm_dirs_sequential_with_clock(
            &[&dir],
            &cfg(1024 * 1024, Duration::from_secs(10)),
            &cancel,
            Instant::now,
        );

        fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o644))
            .expect("restore perms");

        assert_eq!(report.outcome, PrewarmOutcome::StoppedOnError);
        assert_eq!(report.files_read, 1);
        assert_eq!(report.bytes_read, 64);
    }
}

