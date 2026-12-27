//! Abstract bulk object storage for content-addressed blobs and authenticated
//! REPL checkpoint sidecars.
//!
//! `FsObjectStore` preserves Cant's exact on-disk layout (`blobs/<2-hex>/<hash>.zst`
//! and `checkpoints/<2-hex>/<blob_id>.ckpt.zst`) along with strict `0700`/`0600`,
//! `O_NOFOLLOW`, atomic rename, and `fsync` invariants for checkpoints.
//! `MemoryObjectStore` provides an in-memory implementation for tests and
//! validates keys with the same rules.

use std::collections::HashMap;
use std::fmt;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::RwLock;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ObjectNamespace {
    Blobs,
    Checkpoints,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub key: String,
    pub size_bytes: u64,
    pub mtime_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NamespaceStats {
    pub count: usize,
    pub total_bytes: u64,
}

pub trait ObjectStore: Send + Sync + fmt::Debug {
    /// Atomically persist `bytes` under `(ns, key)`, returning the stored byte count.
    fn put(&self, ns: ObjectNamespace, key: &str, bytes: &[u8]) -> io::Result<u64>;

    /// Read at most `max_bytes` for `(ns, key)`.
    ///
    /// For `Checkpoints`, implementations must reject empty objects, objects larger
    /// than `max_bytes`, and (on filesystem backends) symlinks or non-private files.
    fn get_bounded(&self, ns: ObjectNamespace, key: &str, max_bytes: u64) -> io::Result<Vec<u8>>;

    /// Read the full object bytes for `(ns, key)`.
    fn get(&self, ns: ObjectNamespace, key: &str) -> io::Result<Vec<u8>> {
        self.get_bounded(ns, key, u64::MAX)
    }

    /// Return the stored byte length of `(ns, key)` if present without following symlinks.
    fn size(&self, ns: ObjectNamespace, key: &str) -> io::Result<Option<u64>>;

    /// Return whether `(ns, key)` exists.
    fn exists(&self, ns: ObjectNamespace, key: &str) -> io::Result<bool> {
        self.size(ns, key).map(|sz| sz.is_some())
    }

    /// Delete `(ns, key)` if present without following symlinks. Returns freed bytes.
    fn delete(&self, ns: ObjectNamespace, key: &str) -> io::Result<u64>;

    /// Enumerate stored objects in `ns`.
    fn list(&self, ns: ObjectNamespace) -> io::Result<Vec<ObjectMeta>>;

    /// Aggregate count and byte size for `ns`.
    fn stats(&self, ns: ObjectNamespace) -> io::Result<NamespaceStats>;

    /// Remove stale temporary upload/write files older than `cutoff_ms` (if any).
    /// Non-filesystem backends leave this as a no-op.
    fn sweep_stale_temps(
        &self,
        _ns: ObjectNamespace,
        _cutoff_ms: u64,
        _dry_run: bool,
    ) -> (usize, u64) {
        (0, 0)
    }

    /// Optional backend-specific verification of the bucket/container holding a checkpoint key.
    fn verify_checkpoint_bucket(&self, _key: &str) -> io::Result<()> {
        Ok(())
    }
}

fn is_lower_hex(s: &str) -> bool {
    s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub(crate) fn valid_blob_key(key: &str) -> bool {
    key.len() >= 4 && key.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Valid checkpoint keys are either 32 lowercase hex chars (v3) or `"v2-"` + 32
/// lowercase hex chars (migrated from v24 `janet_checkpoints`).
pub(crate) fn valid_checkpoint_key(key: &str) -> bool {
    if let Some(rest) = key.strip_prefix("v2-") {
        rest.len() == 32 && is_lower_hex(rest)
    } else {
        key.len() == 32 && is_lower_hex(key)
    }
}

pub(crate) fn checkpoint_bucket(key: &str) -> Option<&str> {
    if !valid_checkpoint_key(key) {
        return None;
    }
    if let Some(rest) = key.strip_prefix("v2-") {
        Some(&rest[..2])
    } else {
        Some(&key[..2])
    }
}

fn validate_key(ns: ObjectNamespace, key: &str) -> io::Result<()> {
    let ok = match ns {
        ObjectNamespace::Blobs => valid_blob_key(key),
        ObjectNamespace::Checkpoints => valid_checkpoint_key(key),
    };
    if ok {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid {ns:?} object key"),
        ))
    }
}

fn owned_private_dir(meta: &fs::Metadata) -> bool {
    meta.is_dir()
        && meta.uid() == rustix::process::geteuid().as_raw()
        && meta.mode() & 0o7777 == 0o700
}

fn owned_private_file(meta: &fs::Metadata) -> bool {
    meta.is_file()
        && meta.uid() == rustix::process::geteuid().as_raw()
        && meta.nlink() == 1
        && matches!(meta.mode() & 0o7777, 0o400 | 0o600)
}

pub(crate) fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            if owned_private_dir(&meta) {
                Ok(())
            } else {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "checkpoint directory must be a private 0700 directory",
                ))
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let created = match DirBuilder::new().mode(0o700).create(dir) {
                Ok(()) => true,
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => false,
                Err(err) => return Err(err),
            };
            let meta = fs::symlink_metadata(dir)?;
            if !owned_private_dir(&meta) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "checkpoint directory must be a private 0700 directory",
                ));
            }
            if created {
                if let Some(parent) = dir.parent() {
                    let _ = File::open(parent).and_then(|f| f.sync_all());
                }
            }
            Ok(())
        }
        Err(e) => Err(e),
    }
}

fn file_mtime_ms(meta: &fs::Metadata) -> Option<u64> {
    meta.modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|d| d.as_millis() as u64)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Filesystem-backed `ObjectStore` storing blobs under `<blobs_dir>/<2-hex>/<hash>.zst`
/// and checkpoints under `<checkpoints_dir>/<2-hex>/<blob_id>.ckpt.zst`.
#[derive(Debug, Clone)]
pub struct FsObjectStore {
    blobs_dir: Option<PathBuf>,
    checkpoints_dir: Option<PathBuf>,
}

impl FsObjectStore {
    pub fn new(data_dir: PathBuf) -> Self {
        Self {
            blobs_dir: Some(data_dir.join("blobs")),
            checkpoints_dir: Some(data_dir.join("checkpoints")),
        }
    }

    pub fn from_dirs(blobs_dir: Option<PathBuf>, checkpoints_dir: Option<PathBuf>) -> Self {
        Self {
            blobs_dir,
            checkpoints_dir,
        }
    }

    pub fn blobs_only(blobs_dir: PathBuf) -> Self {
        Self::from_dirs(Some(blobs_dir), None)
    }

    pub fn checkpoints_only(checkpoints_dir: PathBuf) -> Self {
        Self::from_dirs(None, Some(checkpoints_dir))
    }

    fn root_dir(&self, ns: ObjectNamespace) -> io::Result<&Path> {
        let dir = match ns {
            ObjectNamespace::Blobs => self.blobs_dir.as_deref(),
            ObjectNamespace::Checkpoints => self.checkpoints_dir.as_deref(),
        };
        dir.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("{ns:?} directory not configured"),
            )
        })
    }

    pub(crate) fn object_path(&self, ns: ObjectNamespace, key: &str) -> io::Result<PathBuf> {
        validate_key(ns, key)?;
        let root = self.root_dir(ns)?;
        match ns {
            ObjectNamespace::Blobs => Ok(root.join(&key[..2]).join(format!("{key}.zst"))),
            ObjectNamespace::Checkpoints => {
                let bucket = checkpoint_bucket(key).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "invalid blob_id")
                })?;
                Ok(root.join(bucket).join(format!("{key}.ckpt.zst")))
            }
        }
    }

    fn walk_dir_stats(dir: &Path) -> NamespaceStats {
        let Ok(meta) = fs::symlink_metadata(dir) else {
            return NamespaceStats::default();
        };
        if !meta.is_dir() {
            return NamespaceStats::default();
        }
        let Ok(entries) = fs::read_dir(dir) else {
            return NamespaceStats::default();
        };
        let mut stats = NamespaceStats::default();
        for entry in entries.flatten() {
            let p = entry.path();
            let Ok(m) = fs::symlink_metadata(&p) else {
                continue;
            };
            if m.is_dir() {
                let sub = Self::walk_dir_stats(&p);
                stats.count = stats.count.saturating_add(sub.count);
                stats.total_bytes = stats.total_bytes.saturating_add(sub.total_bytes);
            } else if m.is_file() {
                stats.count = stats.count.saturating_add(1);
                stats.total_bytes = stats.total_bytes.saturating_add(m.len());
            }
        }
        stats
    }
}

impl ObjectStore for FsObjectStore {
    fn put(&self, ns: ObjectNamespace, key: &str, bytes: &[u8]) -> io::Result<u64> {
        validate_key(ns, key)?;
        match ns {
            ObjectNamespace::Blobs => {
                let path = self.object_path(ns, key)?;
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent)?;
                }
                let nonce = uuid::Uuid::new_v4().simple();
                let tmp = path.with_extension(format!("zst.tmp.{}.{nonce}", std::process::id()));
                let write_res = (|| -> io::Result<()> {
                    let mut f = OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .custom_flags(libc::O_NOFOLLOW)
                        .open(&tmp)?;
                    f.write_all(bytes)?;
                    Ok(())
                })();
                if let Err(e) = write_res {
                    let _ = fs::remove_file(&tmp);
                    return Err(e);
                }
                if let Err(e) = fs::rename(&tmp, &path) {
                    let _ = fs::remove_file(&tmp);
                    if !path.exists() {
                        return Err(e);
                    }
                }
                Ok(bytes.len() as u64)
            }
            ObjectNamespace::Checkpoints => {
                let root = self.root_dir(ns)?;
                let bucket = checkpoint_bucket(key).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "invalid blob_id")
                })?;
                ensure_private_dir(root)?;
                let bucket_dir = root.join(bucket);
                ensure_private_dir(&bucket_dir)?;

                let final_path = bucket_dir.join(format!("{key}.ckpt.zst"));
                let nonce = uuid::Uuid::new_v4().simple();
                let tmp_path = bucket_dir.join(format!("{key}.ckpt.zst.tmp.{nonce}"));

                let write_res = (|| -> io::Result<u64> {
                    let mut file = OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .mode(0o600)
                        .custom_flags(libc::O_NOFOLLOW)
                        .open(&tmp_path)?;
                    file.write_all(bytes)?;
                    file.sync_all()?;
                    let len = file.metadata()?.len();
                    drop(file);
                    fs::rename(&tmp_path, &final_path)?;
                    File::open(&bucket_dir)?.sync_all()?;
                    Ok(len)
                })();

                if write_res.is_err() {
                    let _ = fs::remove_file(&tmp_path);
                }
                write_res
            }
        }
    }

    fn get_bounded(&self, ns: ObjectNamespace, key: &str, max_bytes: u64) -> io::Result<Vec<u8>> {
        let path = self.object_path(ns, key)?;
        match ns {
            ObjectNamespace::Blobs => {
                let file = OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                    .open(&path)?;
                let meta = file.metadata()?;
                if !meta.is_file() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "blob object must be a regular file",
                    ));
                }
                if meta.len() > max_bytes {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "blob object exceeds max_bytes",
                    ));
                }
                let cap = max_bytes.saturating_add(1);
                let mut out = Vec::with_capacity((meta.len() as usize).min(1024 * 1024));
                file.take(cap).read_to_end(&mut out)?;
                if (out.len() as u64) > max_bytes {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "blob object exceeds max_bytes",
                    ));
                }
                Ok(out)
            }
            ObjectNamespace::Checkpoints => {
                let file = OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                    .open(&path)?;
                let meta = file.metadata()?;
                if !owned_private_file(&meta) {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "checkpoint sidecar must be an owned private single-link file",
                    ));
                }
                let file_len = meta.len();
                if file_len == 0 || file_len > max_bytes {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "checkpoint sidecar compressed size exceeds limit",
                    ));
                }
                let cap = max_bytes.saturating_add(1);
                let mut out = Vec::with_capacity((file_len as usize).min(1024 * 1024));
                file.take(cap).read_to_end(&mut out)?;
                if out.len() as u64 != file_len {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "checkpoint sidecar size changed during read",
                    ));
                }
                Ok(out)
            }
        }
    }

    fn size(&self, ns: ObjectNamespace, key: &str) -> io::Result<Option<u64>> {
        let path = self.object_path(ns, key)?;
        match fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_file() => Ok(Some(meta.len())),
            Ok(_) => Ok(None),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn delete(&self, ns: ObjectNamespace, key: &str) -> io::Result<u64> {
        let path = self.object_path(ns, key)?;
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(e),
        };
        if !meta.is_file() {
            return Ok(0);
        }
        let len = meta.len();
        match fs::remove_file(&path) {
            Ok(()) => Ok(len),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(e),
        }
    }

    fn list(&self, ns: ObjectNamespace) -> io::Result<Vec<ObjectMeta>> {
        let root = match self.root_dir(ns) {
            Ok(root) => root,
            Err(_) => return Ok(Vec::new()),
        };
        let Ok(root_meta) = fs::symlink_metadata(root) else {
            return Ok(Vec::new());
        };
        if !root_meta.is_dir() {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let suffix = match ns {
            ObjectNamespace::Blobs => ".zst",
            ObjectNamespace::Checkpoints => ".ckpt.zst",
        };
        let mut visit = |path: &Path| {
            let Ok(meta) = fs::symlink_metadata(path) else {
                return;
            };
            if !meta.is_file() {
                return;
            }
            let Some(fname) = path.file_name().and_then(|s| s.to_str()) else {
                return;
            };
            let Some(key) = fname.strip_suffix(suffix) else {
                return;
            };
            if validate_key(ns, key).is_err() {
                return;
            }
            out.push(ObjectMeta {
                key: key.to_owned(),
                size_bytes: meta.len(),
                mtime_ms: file_mtime_ms(&meta),
            });
        };
        let Ok(entries) = fs::read_dir(root) else {
            return Ok(out);
        };
        for entry in entries.flatten() {
            let p = entry.path();
            let Ok(meta) = fs::symlink_metadata(&p) else {
                continue;
            };
            if meta.is_dir() {
                if let Ok(sub) = fs::read_dir(&p) {
                    for child in sub.flatten() {
                        visit(&child.path());
                    }
                }
            }
        }
        Ok(out)
    }

    fn stats(&self, ns: ObjectNamespace) -> io::Result<NamespaceStats> {
        let Ok(root) = self.root_dir(ns) else {
            return Ok(NamespaceStats::default());
        };
        Ok(Self::walk_dir_stats(root))
    }

    fn sweep_stale_temps(
        &self,
        ns: ObjectNamespace,
        cutoff_ms: u64,
        dry_run: bool,
    ) -> (usize, u64) {
        if ns != ObjectNamespace::Checkpoints {
            return (0, 0);
        }
        let Ok(root) = self.root_dir(ns) else {
            return (0, 0);
        };
        let Ok(root_meta) = fs::symlink_metadata(root) else {
            return (0, 0);
        };
        if !root_meta.is_dir() {
            return (0, 0);
        }
        let mut removed = 0usize;
        let mut freed = 0u64;
        let mut visit = |path: &Path| {
            let Ok(meta) = fs::symlink_metadata(path) else {
                return;
            };
            if !meta.is_file() {
                return;
            }
            let Some(fname) = path.file_name().and_then(|s| s.to_str()) else {
                return;
            };
            let is_temp = fname.contains(".ckpt.zst.tmp.") || fname.ends_with(".tmp");
            if !is_temp {
                return;
            }
            let Some(mtime_ms) = file_mtime_ms(&meta) else {
                return;
            };
            if mtime_ms > cutoff_ms {
                return;
            }
            let sz = meta.len();
            if dry_run || fs::remove_file(path).is_ok() {
                removed += 1;
                freed = freed.saturating_add(sz);
            }
        };
        let Ok(entries) = fs::read_dir(root) else {
            return (0, 0);
        };
        for entry in entries.flatten() {
            let p = entry.path();
            let Ok(meta) = fs::symlink_metadata(&p) else {
                continue;
            };
            if meta.is_dir() {
                if let Ok(sub) = fs::read_dir(&p) {
                    for child in sub.flatten() {
                        visit(&child.path());
                    }
                }
            } else if meta.is_file() {
                visit(&p);
            }
        }
        (removed, freed)
    }

    fn verify_checkpoint_bucket(&self, key: &str) -> io::Result<()> {
        let root = self.root_dir(ObjectNamespace::Checkpoints)?;
        let root_meta = fs::symlink_metadata(root)?;
        if !owned_private_dir(&root_meta) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "checkpoint root must be a private 0700 directory",
            ));
        }
        let bucket = checkpoint_bucket(key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid blob_id"))?;
        let meta = fs::symlink_metadata(root.join(bucket))?;
        if owned_private_dir(&meta) {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "checkpoint bucket must be a private 0700 directory",
            ))
        }
    }
}

type MemoryObjectKey = (ObjectNamespace, String);
type MemoryObjectEntry = (Vec<u8>, u64);

/// In-memory `ObjectStore` for unit tests and ephemeral/remote-backed harnesses.
#[derive(Debug, Default)]
pub struct MemoryObjectStore {
    inner: RwLock<HashMap<MemoryObjectKey, MemoryObjectEntry>>,
}

impl MemoryObjectStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ObjectStore for MemoryObjectStore {
    fn put(&self, ns: ObjectNamespace, key: &str, bytes: &[u8]) -> io::Result<u64> {
        validate_key(ns, key)?;
        let len = bytes.len() as u64;
        let mut map = self
            .inner
            .write()
            .map_err(|_| io::Error::other("memory object store lock poisoned"))?;
        map.insert((ns, key.to_owned()), (bytes.to_vec(), now_ms()));
        Ok(len)
    }

    fn get_bounded(&self, ns: ObjectNamespace, key: &str, max_bytes: u64) -> io::Result<Vec<u8>> {
        validate_key(ns, key)?;
        let map = self
            .inner
            .read()
            .map_err(|_| io::Error::other("memory object store lock poisoned"))?;
        let (bytes, _) = map
            .get(&(ns, key.to_owned()))
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "object not found"))?;
        let len = bytes.len() as u64;
        if (ns == ObjectNamespace::Checkpoints && len == 0) || len > max_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "object size exceeds max_bytes",
            ));
        }
        Ok(bytes.clone())
    }

    fn size(&self, ns: ObjectNamespace, key: &str) -> io::Result<Option<u64>> {
        validate_key(ns, key)?;
        let map = self
            .inner
            .read()
            .map_err(|_| io::Error::other("memory object store lock poisoned"))?;
        Ok(map.get(&(ns, key.to_owned())).map(|(b, _)| b.len() as u64))
    }

    fn delete(&self, ns: ObjectNamespace, key: &str) -> io::Result<u64> {
        validate_key(ns, key)?;
        let mut map = self
            .inner
            .write()
            .map_err(|_| io::Error::other("memory object store lock poisoned"))?;
        Ok(map
            .remove(&(ns, key.to_owned()))
            .map(|(b, _)| b.len() as u64)
            .unwrap_or(0))
    }

    fn list(&self, ns: ObjectNamespace) -> io::Result<Vec<ObjectMeta>> {
        let map = self
            .inner
            .read()
            .map_err(|_| io::Error::other("memory object store lock poisoned"))?;
        Ok(map
            .iter()
            .filter(|((entry_ns, _), _)| *entry_ns == ns)
            .map(|((_, key), (bytes, mtime_ms))| ObjectMeta {
                key: key.clone(),
                size_bytes: bytes.len() as u64,
                mtime_ms: Some(*mtime_ms),
            })
            .collect())
    }

    fn stats(&self, ns: ObjectNamespace) -> io::Result<NamespaceStats> {
        let map = self
            .inner
            .read()
            .map_err(|_| io::Error::other("memory object store lock poisoned"))?;
        let mut stats = NamespaceStats::default();
        for ((entry_ns, _), (bytes, _)) in map.iter() {
            if *entry_ns == ns {
                stats.count = stats.count.saturating_add(1);
                stats.total_bytes = stats.total_bytes.saturating_add(bytes.len() as u64);
            }
        }
        Ok(stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};

    #[test]
    fn memory_object_store_roundtrip_and_bounds() {
        let store = MemoryObjectStore::new();
        let blob_key = "a1b2c3d4e5f60718";
        let ckpt_key = "0123456789abcdef0123456789abcdef";

        assert_eq!(
            store
                .put(ObjectNamespace::Blobs, blob_key, b"hello")
                .unwrap(),
            5
        );
        assert_eq!(
            store.get(ObjectNamespace::Blobs, blob_key).unwrap(),
            b"hello"
        );
        assert_eq!(
            store.size(ObjectNamespace::Blobs, blob_key).unwrap(),
            Some(5)
        );
        assert_eq!(
            store
                .put(ObjectNamespace::Checkpoints, ckpt_key, b"ckpt")
                .unwrap(),
            4
        );
        assert!(store
            .get_bounded(ObjectNamespace::Checkpoints, ckpt_key, 3)
            .is_err());
        assert_eq!(
            store
                .get_bounded(ObjectNamespace::Checkpoints, ckpt_key, 4)
                .unwrap(),
            b"ckpt"
        );
        assert_eq!(
            store.stats(ObjectNamespace::Blobs).unwrap(),
            NamespaceStats {
                count: 1,
                total_bytes: 5
            }
        );
        assert_eq!(store.list(ObjectNamespace::Checkpoints).unwrap().len(), 1);
        assert_eq!(
            store
                .delete(ObjectNamespace::Checkpoints, ckpt_key)
                .unwrap(),
            4
        );
        assert!(!store
            .exists(ObjectNamespace::Checkpoints, ckpt_key)
            .unwrap());
        assert!(store
            .put(ObjectNamespace::Checkpoints, "../escape", b"x")
            .is_err());
        assert!(store.put(ObjectNamespace::Blobs, "zz", b"x").is_err());
    }

    #[test]
    fn fs_object_store_enforces_checkpoint_permissions_and_rejects_symlinks() {
        let tmp = tempfile::tempdir().unwrap();
        let store = FsObjectStore::new(tmp.path().to_path_buf());
        let key = "0123456789abcdef0123456789abcdef";

        assert_eq!(
            store
                .put(ObjectNamespace::Checkpoints, key, b"payload")
                .unwrap(),
            7
        );
        store.verify_checkpoint_bucket(key).unwrap();
        assert_eq!(
            store
                .get_bounded(ObjectNamespace::Checkpoints, key, 16)
                .unwrap(),
            b"payload"
        );

        // Relaxing file mode to 0644 must fail closed on read.
        let path = store
            .object_path(ObjectNamespace::Checkpoints, key)
            .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(
            store
                .get_bounded(ObjectNamespace::Checkpoints, key, 16)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );

        // Replacing sidecar with a symlink must fail closed on read and not delete target.
        let target = tmp.path().join("target.bin");
        fs::write(&target, b"secret").unwrap();
        fs::remove_file(&path).unwrap();
        symlink(&target, &path).unwrap();
        assert!(store
            .get_bounded(ObjectNamespace::Checkpoints, key, 16)
            .is_err());
        assert_eq!(store.delete(ObjectNamespace::Checkpoints, key).unwrap(), 0);
        assert!(target.exists());
    }

    #[test]
    fn blob_store_and_sidecar_roundtrip_on_memory_object_store() {
        use crate::store::blobs::BlobStore;
        use crate::store::checkpoints::sidecar;
        use std::sync::Arc;

        let mem = Arc::new(MemoryObjectStore::new());
        let blobs = BlobStore::with_object_store(
            Some(mem.clone() as Arc<dyn ObjectStore>),
            1024,
            64 * 1024,
        );
        let large = "hello world! ".repeat(200);
        let stored = blobs.put_text(&large).unwrap();
        let hash = stored.blob_hash.as_deref().expect("stored as blob");
        assert!(mem.exists(ObjectNamespace::Blobs, hash).unwrap());
        assert_eq!(
            blobs.get_text(&stored.inline_text, Some(hash), stored.raw_bytes),
            large
        );
        assert_eq!(
            blobs
                .sweep_orphans(&std::collections::HashSet::new(), false)
                .0,
            1
        );
        assert!(!mem.exists(ObjectNamespace::Blobs, hash).unwrap());

        let blob_id = sidecar::fresh_blob_id();
        let payload = b"checkpoint-state-payload".repeat(32);
        let comp = sidecar::write_sidecar_to(mem.as_ref(), &blob_id, &payload).unwrap();
        let restored = sidecar::read_sidecar_bounded_from(
            mem.as_ref(),
            &blob_id,
            payload.len() as u64,
            Some(comp),
            1024 * 1024,
        )
        .unwrap();
        assert_eq!(restored, payload);
        assert!(sidecar::delete_sidecar_from(mem.as_ref(), &blob_id) > 0);
        assert!(!mem.exists(ObjectNamespace::Checkpoints, &blob_id).unwrap());
    }
}
