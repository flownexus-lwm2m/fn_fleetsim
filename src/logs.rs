// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! Per-run log directory management and size-capped rotating gzip log writer.

use crate::error::FleetSimError;
use chrono::Local;
use flate2::write::GzEncoder;
use flate2::Compression;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

/// Configuration for size-capped rotating log writers.
#[derive(Debug, Clone, Copy)]
pub struct LogRotationConfig {
    pub max_bytes: u64,
    pub backup_count: usize,
    pub compress: bool,
}

/// Generate a unique run ID (`YYYYMMDD-HHMMSS`, with numeric suffix if collision).
pub fn allocate_run_id(log_dir: &Path) -> String {
    let base_name = Local::now().format("%Y%m%d-%H%M%S").to_string();
    let mut candidate_name = base_name.clone();
    let mut suffix = 1usize;
    while log_dir.join(&candidate_name).exists() {
        candidate_name = format!("{base_name}-{suffix}");
        suffix += 1;
    }
    candidate_name
}

/// Create a timestamped per-run log directory `<log_dir>/<YYYYMMDD-HHMMSS>/`
/// and atomically update `<log_dir>/latest` to point to it.
pub fn create_run_log_dir(log_dir: &Path) -> Result<PathBuf, FleetSimError> {
    let run_id = allocate_run_id(log_dir);
    create_named_run_log_dir(log_dir, &run_id)
}

/// Create `<log_dir>/<run_id>/` and atomically update `<log_dir>/latest` to point to it.
pub fn create_named_run_log_dir(log_dir: &Path, run_id: &str) -> Result<PathBuf, FleetSimError> {
    fs::create_dir_all(log_dir)?;

    let mut candidate_name = run_id.to_string();
    let mut suffix = 1usize;
    let run_dir = loop {
        let candidate = log_dir.join(&candidate_name);
        match fs::create_dir(&candidate) {
            Ok(()) => break candidate,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                candidate_name = format!("{run_id}-{suffix}");
                suffix += 1;
            }
            Err(e) => return Err(e.into()),
        }
    };

    update_latest_symlink(log_dir, &candidate_name)?;
    Ok(run_dir)
}

/// Retention policy for pruning historical per-run log directories under `log_dir`.
#[derive(Debug, Clone, Copy, Default)]
pub struct LogRetentionPolicy {
    /// Maximum number of run directories to keep (including the active run).
    pub keep_runs: Option<usize>,
    /// Maximum total byte size across all run directories under `log_dir`.
    pub max_total_bytes: Option<u64>,
}

/// Summary of directories and bytes reclaimed by [`prune_old_runs`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PruneSummary {
    pub removed_runs: usize,
    pub reclaimed_bytes: u64,
}

/// Prune oldest run directories in `log_dir` to satisfy `policy`.
///
/// Never removes `active_run_dir`, symlinks (`latest`, `control.sock`), or hidden entries.
pub fn prune_old_runs(
    log_dir: &Path,
    active_run_dir: &Path,
    policy: LogRetentionPolicy,
) -> Result<PruneSummary, FleetSimError> {
    if policy.keep_runs.is_none() && policy.max_total_bytes.is_none() {
        return Ok(PruneSummary::default());
    }
    if !log_dir.is_dir() {
        return Ok(PruneSummary::default());
    }

    let active_name = active_run_dir.file_name().map(|n| n.to_os_string());
    let active_bytes = dir_size_bytes(active_run_dir);
    let mut candidates: Vec<(String, PathBuf, u64)> = Vec::new();

    for entry in fs::read_dir(log_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if !is_run_dir_name(&name_str) {
            continue;
        }
        if active_name.as_ref() == Some(&name) {
            continue;
        }
        let ft = entry.file_type()?;
        if !ft.is_dir() {
            // Skip symlinks (latest, control.sock) and regular files.
            continue;
        }
        let path = entry.path();
        if is_run_dir_locked(&path) {
            continue;
        }
        let size = dir_size_bytes(&path);
        candidates.push((name_str.into_owned(), path, size));
    }

    // Run directory names are timestamped `YYYYMMDD-HHMMSS[-N]`, so lexicographical order is oldest-first.
    candidates.sort_by(|a, b| a.0.cmp(&b.0));

    let mut total_runs = candidates.len() + usize::from(active_run_dir.is_dir());
    let mut total_bytes: u64 = active_bytes + candidates.iter().map(|(_, _, sz)| *sz).sum::<u64>();
    let mut summary = PruneSummary::default();

    for (_name, path, size) in candidates {
        let over_runs = policy.keep_runs.is_some_and(|limit| total_runs > limit);
        let over_bytes = policy
            .max_total_bytes
            .is_some_and(|limit| total_bytes > limit);
        if !over_runs && !over_bytes {
            break;
        }
        match fs::remove_dir_all(&path) {
            Ok(()) => {
                total_runs = total_runs.saturating_sub(1);
                total_bytes = total_bytes.saturating_sub(size);
                summary.removed_runs += 1;
                summary.reclaimed_bytes += size;
            }
            Err(err) => {
                eprintln!(
                    "[logs] warning: failed to prune old run {}: {err}",
                    path.display()
                );
            }
        }
    }

    Ok(summary)
}

const RUN_LOCK_FILENAME: &str = ".fn_fleetsim.run.lock";

/// Exclusive advisory lock on `<run_dir>/.fn_fleetsim.run.lock` so concurrent
/// instances sharing a `log_dir` never prune each other's active run directory.
pub struct RunDirLock {
    _file: File,
}

impl RunDirLock {
    pub fn acquire(run_dir: &Path) -> Result<Self, FleetSimError> {
        use std::os::fd::AsRawFd;

        fs::create_dir_all(run_dir)?;
        let lock_path = run_dir.join(RUN_LOCK_FILENAME);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)?;
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            return Err(FleetSimError::Prerequisite(format!(
                "run_dir '{}' is locked by another running fn_fleetsim instance",
                run_dir.display()
            )));
        }
        Ok(Self { _file: file })
    }
}

fn is_run_dir_locked(run_dir: &Path) -> bool {
    use std::os::fd::AsRawFd;

    let lock_path = run_dir.join(RUN_LOCK_FILENAME);
    let Ok(file) = OpenOptions::new().read(true).write(true).open(&lock_path) else {
        return false;
    };
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc == 0 {
        let _ = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) };
        false
    } else {
        true
    }
}

/// Returns `true` if `name` matches `YYYYMMDD-HHMMSS` or `YYYYMMDD-HHMMSS-<digits>`.
fn is_run_dir_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.len() < 15 {
        return false;
    }
    let date_ok = bytes[0..8].iter().all(u8::is_ascii_digit);
    let dash_ok = bytes[8] == b'-';
    let time_ok = bytes[9..15].iter().all(u8::is_ascii_digit);
    if !(date_ok && dash_ok && time_ok) {
        return false;
    }
    if bytes.len() == 15 {
        return true;
    }
    bytes[15] == b'-' && bytes.len() > 16 && bytes[16..].iter().all(u8::is_ascii_digit)
}

fn dir_size_bytes(path: &Path) -> u64 {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return 0;
    };
    if meta.file_type().is_symlink() {
        return 0;
    }
    if meta.is_file() {
        return meta.len();
    }
    if !meta.is_dir() {
        return 0;
    }
    let mut total = 0u64;
    if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
            total = total.saturating_add(dir_size_bytes(&entry.path()));
        }
    }
    total
}

/// Exclusive advisory lock on `<state_dir>/.fn_fleetsim.lock` (B25).
/// Released automatically when dropped.
pub struct StateDirLock {
    _file: File,
}

impl StateDirLock {
    pub fn acquire(state_dir: &Path) -> Result<Self, FleetSimError> {
        use std::os::fd::AsRawFd;

        fs::create_dir_all(state_dir)?;
        let lock_path = state_dir.join(".fn_fleetsim.lock");
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)?;
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            return Err(FleetSimError::Prerequisite(format!(
                "state_dir '{}' is locked by another running fn_fleetsim instance",
                state_dir.display()
            )));
        }
        Ok(Self { _file: file })
    }
}

#[cfg(unix)]
fn update_latest_symlink(log_dir: &Path, target_name: &str) -> Result<(), FleetSimError> {
    use std::os::unix::fs::symlink;

    let tmp_link = log_dir.join(format!(".latest.{}.tmp", std::process::id()));
    let _ = fs::remove_file(&tmp_link);
    symlink(target_name, &tmp_link)?;
    let latest_link = log_dir.join("latest");
    fs::rename(&tmp_link, &latest_link)?;
    Ok(())
}

/// A size-capped rotating file writer that optionally gzip-compresses rotated backups.
///
/// Active log is written to `<path>`. When rotating:
/// - If `compress == true`: backups are `<path>.1.gz`, `<path>.2.gz`, ..., `<path>.<N>.gz`.
/// - If `compress == false`: backups are `<path>.1`, `<path>.2`, ..., `<path>.<N>`.
pub struct RotatingLogWriter {
    path: PathBuf,
    config: LogRotationConfig,
    writer: BufWriter<File>,
    written: u64,
}

impl RotatingLogWriter {
    /// Open or create a rotating log writer at `path`.
    pub fn new(path: PathBuf, config: LogRotationConfig) -> io::Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let written = file.metadata()?.len();
        Ok(Self {
            path,
            config,
            writer: BufWriter::new(file),
            written,
        })
    }

    fn would_rotate(&self, needed: u64) -> bool {
        self.written > 0 && self.written + needed > self.config.max_bytes
    }

    /// Write a single line (appending `\n`) and flush.
    pub fn write_line(&mut self, line: &str) -> io::Result<()> {
        let needed = line.len() as u64 + 1;
        if self.would_rotate(needed) {
            self.rotate()?;
        }
        self.writer.write_all(line.as_bytes())?;
        self.writer.write_all(b"\n")?;
        self.writer.flush()?;
        self.written += needed;
        Ok(())
    }

    /// Write raw text bytes and flush.
    pub fn write_text(&mut self, text: &str) -> io::Result<()> {
        let needed = text.len() as u64;
        if self.would_rotate(needed) {
            self.rotate()?;
        }
        self.writer.write_all(text.as_bytes())?;
        self.writer.flush()?;
        self.written += needed;
        Ok(())
    }

    fn backup_path(&self, index: usize) -> PathBuf {
        let mut os = self.path.as_os_str().to_os_string();
        if self.config.compress {
            os.push(format!(".{index}.gz"));
        } else {
            os.push(format!(".{index}"));
        }
        PathBuf::from(os)
    }

    fn rotate(&mut self) -> io::Result<()> {
        self.writer.flush()?;

        if self.config.backup_count == 0 {
            let file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&self.path)?;
            self.writer = BufWriter::new(file);
            self.written = 0;
            return Ok(());
        }

        let oldest = self.backup_path(self.config.backup_count);
        if oldest.exists() {
            let _ = fs::remove_file(&oldest);
        }

        for idx in (1..self.config.backup_count).rev() {
            let src = self.backup_path(idx);
            let dst = self.backup_path(idx + 1);
            if src.exists() {
                fs::rename(&src, &dst)?;
            }
        }

        let first_backup = self.backup_path(1);
        if self.config.compress {
            compress_file(&self.path, &first_backup)?;
            let _ = fs::remove_file(&self.path);
        } else if self.path.exists() {
            fs::rename(&self.path, &first_backup)?;
        }

        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.path)?;
        self.writer = BufWriter::new(file);
        self.written = 0;
        Ok(())
    }
}

fn compress_file(src: &Path, dst: &Path) -> io::Result<()> {
    let mut input = File::open(src)?;
    let output = File::create(dst)?;
    let mut encoder = GzEncoder::new(output, Compression::default());
    io::copy(&mut input, &mut encoder)?;
    encoder.finish()?;
    Ok(())
}

/// Thread-safe handle to a `RotatingLogWriter` that surfaces write/rotation errors
/// via a rate-limited stderr warning and error counter.
#[derive(Clone)]
pub struct SharedLogWriter {
    path: Arc<PathBuf>,
    inner: Arc<Mutex<RotatingLogWriter>>,
    write_errors: Arc<AtomicU64>,
    last_warn_ms: Arc<AtomicU64>,
}

impl SharedLogWriter {
    pub fn new(path: PathBuf, config: LogRotationConfig) -> io::Result<Self> {
        let writer = RotatingLogWriter::new(path.clone(), config)?;
        Ok(Self {
            path: Arc::new(path),
            inner: Arc::new(Mutex::new(writer)),
            write_errors: Arc::new(AtomicU64::new(0)),
            last_warn_ms: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Total number of write or rotation errors observed on this writer.
    pub fn error_count(&self) -> u64 {
        self.write_errors.load(Ordering::Relaxed)
    }

    fn record_error(&self, err: &io::Error) {
        let total = self.write_errors.fetch_add(1, Ordering::Relaxed) + 1;
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let prev = self.last_warn_ms.load(Ordering::Relaxed);
        if total == 1 || now_ms.saturating_sub(prev) >= 5_000 {
            self.last_warn_ms.store(now_ms, Ordering::Relaxed);
            eprintln!(
                "[logs] write error on {}: {err} (total_errors={total})",
                self.path.display()
            );
        }
    }

    /// Synchronous line write (intended for dedicated blocking OS threads).
    pub fn write_line(&self, line: &str) {
        if let Ok(mut guard) = self.inner.lock() {
            if let Err(err) = guard.write_line(line) {
                self.record_error(&err);
            }
        }
    }

    /// Async-safe line write that offloads gzip rotation onto `spawn_blocking`.
    pub async fn write_line_async(&self, line: &str) {
        let needed = line.len() as u64 + 1;
        let needs_rotate = {
            if let Ok(mut guard) = self.inner.lock() {
                if !guard.would_rotate(needed) {
                    if let Err(err) = guard.write_line(line) {
                        self.record_error(&err);
                    }
                    return;
                }
                true
            } else {
                false
            }
        };

        if needs_rotate {
            let writer = self.clone();
            let owned = line.to_string();
            let _ = tokio::task::spawn_blocking(move || {
                writer.write_line(&owned);
            })
            .await;
        }
    }

    /// Synchronous raw text write (intended for dedicated blocking OS threads).
    pub fn write_text(&self, text: &str) {
        if let Ok(mut guard) = self.inner.lock() {
            if let Err(err) = guard.write_text(text) {
                self.record_error(&err);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::GzDecoder;
    use std::io::Read;
    use tempfile::tempdir;

    #[test]
    fn creates_run_dir_and_atomic_latest_symlink() {
        let dir = tempdir().unwrap();
        let run1 = create_run_log_dir(dir.path()).unwrap();
        let run2 = create_run_log_dir(dir.path()).unwrap();

        assert!(run1.is_dir());
        assert!(run2.is_dir());
        assert_ne!(run1, run2);

        let latest = dir.path().join("latest");
        let target = fs::read_link(&latest).unwrap();
        assert_eq!(target, Path::new(run2.file_name().unwrap()));
    }

    #[test]
    fn rotates_and_gzip_compresses_backups() {
        let dir = tempdir().unwrap();
        let log_path = dir.path().join("sim-01.log");
        let mut writer = RotatingLogWriter::new(
            log_path.clone(),
            LogRotationConfig {
                max_bytes: 32,
                backup_count: 2,
                compress: true,
            },
        )
        .unwrap();

        writer.write_line("line-1-aaaaaaaaaaaaaaaaaaaa").unwrap();
        writer.write_line("line-2-bbbbbbbbbbbbbbbbbbbb").unwrap();
        writer.write_line("line-3-cccccccccccccccccccc").unwrap();

        let gz1 = dir.path().join("sim-01.log.1.gz");
        let gz2 = dir.path().join("sim-01.log.2.gz");
        let gz3 = dir.path().join("sim-01.log.3.gz");

        assert!(log_path.is_file());
        assert!(gz1.is_file());
        assert!(gz2.is_file());
        assert!(!gz3.exists());

        let mut decoded = String::new();
        GzDecoder::new(File::open(&gz1).unwrap())
            .read_to_string(&mut decoded)
            .unwrap();
        assert!(decoded.contains("line-2-"));

        let mut decoded2 = String::new();
        GzDecoder::new(File::open(&gz2).unwrap())
            .read_to_string(&mut decoded2)
            .unwrap();
        assert!(decoded2.contains("line-1-"));
    }

    #[test]
    fn rotates_uncompressed_when_disabled() {
        let dir = tempdir().unwrap();
        let log_path = dir.path().join("sim-01.log");
        let mut writer = RotatingLogWriter::new(
            log_path.clone(),
            LogRotationConfig {
                max_bytes: 20,
                backup_count: 1,
                compress: false,
            },
        )
        .unwrap();

        writer.write_line("first-line-123456").unwrap();
        writer.write_line("second-line-123456").unwrap();

        assert!(dir.path().join("sim-01.log.1").is_file());
        assert!(!dir.path().join("sim-01.log.1.gz").exists());
    }

    #[test]
    fn prunes_old_runs_by_count_and_total_bytes_preserving_active() {
        let dir = tempdir().unwrap();
        let r1 = create_named_run_log_dir(dir.path(), "20260101-000001").unwrap();
        let r2 = create_named_run_log_dir(dir.path(), "20260101-000002").unwrap();
        let r3 = create_named_run_log_dir(dir.path(), "20260101-000003").unwrap();
        let active = create_named_run_log_dir(dir.path(), "20260101-000004").unwrap();

        fs::write(r1.join("a.log"), vec![b'a'; 100]).unwrap();
        fs::write(r2.join("b.log"), vec![b'b'; 100]).unwrap();
        fs::write(r3.join("c.log"), vec![b'c'; 100]).unwrap();
        fs::write(active.join("d.log"), vec![b'd'; 100]).unwrap();

        let summary = prune_old_runs(
            dir.path(),
            &active,
            LogRetentionPolicy {
                keep_runs: Some(2),
                max_total_bytes: None,
            },
        )
        .unwrap();
        assert_eq!(summary.removed_runs, 2);
        assert_eq!(summary.reclaimed_bytes, 200);
        assert!(!r1.exists());
        assert!(!r2.exists());
        assert!(r3.exists());
        assert!(active.exists());

        // Now enforce max_total_bytes = 150: r3 is removed, active is preserved.
        let summary2 = prune_old_runs(
            dir.path(),
            &active,
            LogRetentionPolicy {
                keep_runs: None,
                max_total_bytes: Some(150),
            },
        )
        .unwrap();
        assert_eq!(summary2.removed_runs, 1);
        assert!(!r3.exists());
        assert!(active.exists());
    }
}
