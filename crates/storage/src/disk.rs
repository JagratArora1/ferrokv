//! Every change to the file system goes through [`Disk`].
//!
//! That gives one place for the fsync rules, and lets tests stop the storage
//! before any single step, as a crash would.
//!
//! What "synced" means per platform:
//! - Linux: `sync_data` is `fdatasync` (which also flushes a changed file
//!   size), `sync_all` is `fsync`.
//! - macOS: plain `fsync` leaves data in the drive's cache, so std uses
//!   `fcntl(F_FULLFSYNC)` for both `sync_all` and `sync_data`. Both are
//!   therefore safe, and equally slow.
//! - Windows: files are flushed with `FlushFileBuffers`. Directories cannot be
//!   synced through std, so [`Disk::sync_dir`] does nothing: after a power
//!   loss a rename, creation or deletion may be missing even though the call
//!   returned. File contents are still durable. Known limitation.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::error::{IoContext, Result};

/// Suffix of files that are still being written. Recovery deletes them.
pub(crate) const TMP_SUFFIX: &str = ".tmp";

/// Clones share the injected crash, as threads of one process would.
#[derive(Debug, Clone)]
pub(crate) struct Disk {
    fsync: bool,
    /// Steps left until the injected crash.
    #[cfg(test)]
    pub(crate) crash_after: CrashPoint,
}

#[cfg(test)]
#[derive(Debug, Clone, Default)]
pub(crate) struct CrashPoint(std::sync::Arc<std::sync::Mutex<Option<u64>>>);

#[cfg(test)]
impl CrashPoint {
    pub(crate) fn get(&self) -> Option<u64> {
        *self.0.lock().unwrap()
    }

    pub(crate) fn set(&self, steps: Option<u64>) {
        *self.0.lock().unwrap() = steps;
    }
}

impl Disk {
    pub(crate) fn new(fsync: bool) -> Self {
        Self {
            fsync,
            #[cfg(test)]
            crash_after: CrashPoint::default(),
        }
    }

    #[cfg(test)]
    fn step(&self) -> io::Result<()> {
        match self.crash_after.get() {
            Some(0) => Err(io::Error::other("injected crash")),
            Some(n) => {
                self.crash_after.set(Some(n - 1));
                Ok(())
            }
            None => Ok(()),
        }
    }

    #[cfg(not(test))]
    #[allow(clippy::unused_self, clippy::unnecessary_wraps)] // mirrors the test version
    fn step(&self) -> io::Result<()> {
        Ok(())
    }

    /// Writes `bytes` at the file's current position. An injected crash leaves
    /// half of them behind.
    pub(crate) fn write(&self, file: &mut File, path: &Path, bytes: &[u8]) -> Result<()> {
        if let Err(crash) = self.step() {
            file.write_all(&bytes[..bytes.len() / 2])
                .during("write", path)?;
            return Err(crash).during("write", path);
        }
        file.write_all(bytes).during("write", path)
    }

    /// Makes written data, and the file size, durable.
    pub(crate) fn sync_data(&self, file: &File, path: &Path) -> Result<()> {
        self.step().during("fsync", path)?;
        if self.fsync {
            file.sync_data().during("fsync", path)?;
        }
        Ok(())
    }

    /// Makes data and all metadata durable.
    pub(crate) fn sync_all(&self, file: &File, path: &Path) -> Result<()> {
        self.step().during("fsync", path)?;
        if self.fsync {
            file.sync_all().during("fsync", path)?;
        }
        Ok(())
    }

    /// Makes creations, renames and deletions in `dir` durable (Unix only, see
    /// the module docs).
    pub(crate) fn sync_dir(&self, dir: &Path) -> Result<()> {
        self.step().during("fsync directory", dir)?;
        #[cfg(unix)]
        if self.fsync {
            File::open(dir)
                .and_then(|d| d.sync_all())
                .during("fsync directory", dir)?;
        }
        Ok(())
    }

    /// Shortens a file. The caller syncs.
    pub(crate) fn set_len(&self, file: &File, path: &Path, len: u64) -> Result<()> {
        self.step().during("truncate", path)?;
        file.set_len(len).during("truncate", path)
    }

    /// Deletes a file. The caller syncs the directory.
    pub(crate) fn remove(&self, path: &Path) -> Result<()> {
        self.step().during("delete", path)?;
        fs::remove_file(path).during("delete", path)
    }

    /// Like [`Disk::remove`], for a leftover that someone else may be deleting:
    /// a snapshot writer can outlive its storage for a moment.
    pub(crate) fn remove_leftover(&self, path: &Path) -> Result<()> {
        self.step().during("delete", path)?;
        match fs::remove_file(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            result => result.during("delete", path),
        }
    }

    /// Creates or replaces `path` so that a crash leaves either the old file
    /// (or none) or the complete new one: write a temporary file, sync it,
    /// rename it, sync the directory.
    pub(crate) fn write_atomic(&self, path: &Path, parts: &[&[u8]]) -> Result<()> {
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(TMP_SUFFIX);
        let tmp = PathBuf::from(tmp);
        let mut file = File::create(&tmp).during("create", &tmp)?;
        for part in parts {
            self.write(&mut file, &tmp, part)?;
        }
        self.sync_all(&file, &tmp)?;
        drop(file);
        self.rename(&tmp, path)
    }

    /// Creates an empty file that must not exist yet. Neither the file nor its
    /// name is durable.
    pub(crate) fn create_new(&self, path: &Path) -> Result<File> {
        self.step().during("create", path)?;
        File::create_new(path).during("create", path)
    }

    /// Moves a synced file to its final name in the same directory, durably.
    pub(crate) fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        self.step().during("rename", from)?;
        fs::rename(from, to).during("rename", from)?;
        match to.parent() {
            Some(dir) => self.sync_dir(dir),
            None => Ok(()),
        }
    }

    /// Creates `dir` and any missing parents, durably.
    pub(crate) fn create_dir_all(&self, dir: &Path) -> Result<()> {
        let missing: Vec<&Path> = dir
            .ancestors()
            .take_while(|d| !d.as_os_str().is_empty() && !d.exists())
            .collect();
        fs::create_dir_all(dir).during("create directory", dir)?;
        for created in missing {
            match created.parent() {
                Some(p) if p.as_os_str().is_empty() => self.sync_dir(Path::new("."))?,
                Some(p) => self.sync_dir(p)?,
                None => {}
            }
        }
        Ok(())
    }
}

/// Opens an existing file for appending.
pub(crate) fn open_append(path: &Path) -> Result<File> {
    OpenOptions::new()
        .append(true)
        .open(path)
        .during("open", path)
}

/// File names in `dir`, sorted. Names that are not UTF-8 are not ours and are
/// skipped.
pub(crate) fn list(dir: &Path) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in fs::read_dir(dir).during("list", dir)? {
        let entry = entry.during("list", dir)?;
        if let Ok(name) = entry.file_name().into_string() {
            names.push(name);
        }
    }
    names.sort_unstable();
    Ok(names)
}
