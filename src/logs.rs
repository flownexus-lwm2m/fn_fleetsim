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
use std::sync::{Arc, Mutex};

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

/// Thread-safe handle to a `RotatingLogWriter`.
#[derive(Clone)]
pub struct SharedLogWriter {
    inner: Arc<Mutex<RotatingLogWriter>>,
}

impl SharedLogWriter {
    pub fn new(path: PathBuf, config: LogRotationConfig) -> io::Result<Self> {
        Ok(Self {
            inner: Arc::new(Mutex::new(RotatingLogWriter::new(path, config)?)),
        })
    }

    /// Synchronous line write (intended for dedicated blocking OS threads).
    pub fn write_line(&self, line: &str) {
        if let Ok(mut guard) = self.inner.lock() {
            let _ = guard.write_line(line);
        }
    }

    /// Async-safe line write that offloads gzip rotation onto `spawn_blocking`.
    pub async fn write_line_async(&self, line: &str) {
        let needed = line.len() as u64 + 1;
        let needs_rotate = {
            if let Ok(mut guard) = self.inner.lock() {
                if !guard.would_rotate(needed) {
                    let _ = guard.write_line(line);
                    return;
                }
                true
            } else {
                false
            }
        };

        if needs_rotate {
            let inner = Arc::clone(&self.inner);
            let owned = line.to_string();
            let _ = tokio::task::spawn_blocking(move || {
                if let Ok(mut guard) = inner.lock() {
                    let _ = guard.write_line(&owned);
                }
            })
            .await;
        }
    }

    /// Synchronous raw text write (intended for dedicated blocking OS threads).
    pub fn write_text(&self, text: &str) {
        if let Ok(mut guard) = self.inner.lock() {
            let _ = guard.write_text(text);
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
}
