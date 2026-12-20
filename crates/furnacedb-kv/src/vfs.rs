//! VFS abstraction: disk filesystem plus an in-memory filesystem for tests.
//!
//! 对应 Zig: `src/kv/vfs.zig`；对应 Go: `kv/vfs.go`。

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use crate::errors::{Error, Result};

/// Filesystem kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum VfsKind {
    #[default]
    Disk,
    Mem,
}

#[derive(Clone, Debug, Default)]
struct MemFsInner {
    files: HashMap<String, Vec<u8>>,
    dirs: HashSet<String>,
}

/// In-memory filesystem (test helper), cheaply cloneable and shareable.
#[derive(Clone, Debug, Default)]
pub struct MemFs {
    inner: Arc<Mutex<MemFsInner>>,
}

impl MemFs {
    /// Create an empty in-memory filesystem.
    pub fn new() -> Self {
        MemFs::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MemFsInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Record a directory path.
    pub fn mkdir_all(&self, path: &str) -> Result<()> {
        self.lock().dirs.insert(path.to_string());
        Ok(())
    }

    /// Create or replace a file's contents.
    pub fn write_file(&self, path: &str, data: &[u8]) -> Result<()> {
        self.lock().files.insert(path.to_string(), data.to_vec());
        Ok(())
    }

    /// Read a file copy; missing files return `Io { kind: NotFound }`.
    pub fn read_file(&self, path: &str) -> Result<Vec<u8>> {
        match self.lock().files.get(path) {
            Some(v) => Ok(v.clone()),
            None => Err(Error::io(
                std::io::ErrorKind::NotFound,
                format!("memfs: file not found: {path}"),
            )),
        }
    }

    /// Delete a file; missing files return `Io { kind: NotFound }`.
    pub fn delete_file(&self, path: &str) -> Result<()> {
        if self.lock().files.remove(path).is_none() {
            return Err(Error::io(
                std::io::ErrorKind::NotFound,
                format!("memfs: file not found: {path}"),
            ));
        }
        Ok(())
    }

    /// Whether a file exists.
    pub fn exists(&self, path: &str) -> bool {
        self.lock().files.contains_key(path)
    }

    /// Snapshot of current file names (diagnostics/tests).
    pub fn file_paths(&self) -> Vec<String> {
        self.lock().files.keys().cloned().collect()
    }
}

/// Unified filesystem handle.
#[derive(Clone, Debug)]
pub struct Vfs {
    kind: VfsKind,
    memfs: Option<MemFs>,
}

impl Default for Vfs {
    fn default() -> Self {
        Vfs::disk()
    }
}

impl Vfs {
    /// Disk-backed filesystem.
    pub fn disk() -> Self {
        Vfs {
            kind: VfsKind::Disk,
            memfs: None,
        }
    }

    /// In-memory filesystem wrapper.
    pub fn mem(fs: MemFs) -> Self {
        Vfs {
            kind: VfsKind::Mem,
            memfs: Some(fs),
        }
    }

    /// Kind of this filesystem.
    pub fn kind(&self) -> VfsKind {
        self.kind
    }

    /// Create a directory (recursively on disk).
    pub fn mkdir_all(&self, path: impl AsRef<Path>) -> Result<()> {
        if let Some(fs) = &self.memfs {
            return fs.mkdir_all(path.as_ref().to_string_lossy().as_ref());
        }
        std::fs::create_dir_all(path.as_ref()).map_err(|e| Error::from_io(&e))
    }

    /// Create or replace a file (creating parent directories on disk).
    pub fn write_file(&self, path: impl AsRef<Path>, data: &[u8]) -> Result<()> {
        if let Some(fs) = &self.memfs {
            return fs.write_file(path.as_ref().to_string_lossy().as_ref(), data);
        }
        let path = path.as_ref();
        if let Some(dir) = path.parent() {
            if dir != Path::new("") && dir != Path::new(".") {
                let _ = std::fs::create_dir_all(dir);
            }
        }
        std::fs::write(path, data).map_err(|e| Error::from_io(&e))
    }

    /// Read a whole file.
    pub fn read_file(&self, path: impl AsRef<Path>) -> Result<Vec<u8>> {
        if let Some(fs) = &self.memfs {
            return fs.read_file(path.as_ref().to_string_lossy().as_ref());
        }
        std::fs::read(path.as_ref()).map_err(|e| Error::from_io(&e))
    }

    /// Delete one file.
    pub fn delete_file(&self, path: impl AsRef<Path>) -> Result<()> {
        if let Some(fs) = &self.memfs {
            return fs.delete_file(path.as_ref().to_string_lossy().as_ref());
        }
        std::fs::remove_file(path.as_ref()).map_err(|e| Error::from_io(&e))
    }

    /// Recursively delete a directory tree.
    pub fn delete_tree(&self, path: impl AsRef<Path>) -> Result<()> {
        if let Some(fs) = &self.memfs {
            let root = path.as_ref().to_string_lossy().into_owned();
            let prefix = format!("{root}/");
            let mut inner = fs.lock();
            inner
                .files
                .retain(|k, _| k != &root && !k.starts_with(&prefix));
            inner.dirs.retain(|k| k != &root && !k.starts_with(&prefix));
            return Ok(());
        }
        std::fs::remove_dir_all(path.as_ref()).map_err(|e| Error::from_io(&e))
    }
}

/// Disk VFS constructor.
pub fn disk_vfs() -> Vfs {
    Vfs::disk()
}

/// Memory VFS constructor.
pub fn mem_vfs(fs: MemFs) -> Vfs {
    Vfs::mem(fs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vfs_tree_boundary() {
        let fs = MemFs::new();
        let v = mem_vfs(fs.clone());
        v.write_file("db/a", b"1").unwrap();
        v.write_file("db2/b", b"2").unwrap();
        v.delete_tree("db").unwrap();
        assert!(!fs.exists("db/a"));
        assert!(fs.exists("db2/b"));
        assert_eq!(v.read_file("db2/b").unwrap(), b"2");
        assert!(matches!(
            v.read_file("missing"),
            Err(Error::Io {
                kind: std::io::ErrorKind::NotFound,
                ..
            })
        ));
        let a = fs.read_file("db2/b").unwrap();
        assert_eq!(a, b"2");
        assert!(fs.delete_file("db2/b").is_ok());
        assert!(fs.delete_file("db2/b").is_err());
        assert_eq!(v.kind(), VfsKind::Mem);
    }

    #[test]
    fn disk_vfs_roundtrip() {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!("furnacedb-vfs-{}-{}", std::process::id(), n));
        let _ = std::fs::remove_dir_all(&dir);
        let p = dir.join("x");
        let v = disk_vfs();
        v.write_file(&p, b"z").unwrap();
        assert_eq!(std::fs::read(&p).unwrap(), b"z");
        assert_eq!(v.read_file(&p).unwrap(), b"z");
        v.delete_tree(&dir).unwrap();
        assert!(!dir.exists());
    }
}
