//! The data-dir lock does not exclude daemons using another database.
use cant_protocol::pool::PoolError;
use std::{
    ffi::CString,
    fs::{self, File, TryLockError},
    io::{Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::{ffi::OsStrExt, fs::MetadataExt},
    },
    path::{Component, Path, PathBuf},
};
use uuid::Uuid;

/// An inode number alone may be recycled immediately after cache eviction.
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SlotIdentity {
    dev: u64,
    ino: u64,
    created: std::time::SystemTime,
}

impl SlotIdentity {
    pub fn capture(path: &Path) -> Result<Self, PoolError> {
        Self::from_metadata(fs::symlink_metadata(path).map_err(|_| PoolError::Unsafe)?)
    }

    pub(super) fn from_metadata(meta: fs::Metadata) -> Result<Self, PoolError> {
        if !meta.is_dir() || meta.uid() != unsafe { libc::geteuid() } {
            return Err(PoolError::Unsafe);
        }
        Ok(Self {
            dev: meta.dev(),
            ino: meta.ino(),
            created: meta.created().map_err(|_| PoolError::Unsupported)?,
        })
    }
}

pub(super) struct RootLock {
    pub(super) path: PathBuf,
    directory: File,
    lock: File,
}

fn child(parent: &File, name: &std::ffi::CStr, flags: i32) -> std::io::Result<File> {
    // SAFETY: valid directory descriptor and NUL-terminated basename; take
    // ownership only of a successful open. Never follow the final component.
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            flags | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            0o600 as libc::c_uint,
        )
    };
    if fd < 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(unsafe { File::from_raw_fd(fd) })
    }
}

pub fn capture_external_slot(
    allowed_root: &Path,
    slot_path: &Path,
) -> Result<SlotIdentity, PoolError> {
    use super::vcs::{canonical, ensure, safe};
    ensure(allowed_root.is_absolute() && !allowed_root.ancestors().any(Path::is_symlink))?;
    let relative = safe(slot_path.strip_prefix(allowed_root))?;
    ensure(!relative.as_os_str().is_empty())?;
    let mut dir = safe(File::open("/"))?;
    for part in allowed_root
        .components()
        .skip(1)
        .chain(relative.components())
    {
        let Component::Normal(name) = part else {
            return Err(PoolError::Unsafe);
        };
        let name = safe(CString::new(name.as_bytes()))?;
        dir = safe(child(&dir, &name, libc::O_RDONLY | libc::O_DIRECTORY))?;
    }
    let identity = SlotIdentity::from_metadata(safe(dir.metadata())?)?;
    canonical(slot_path)?;
    ensure(identity == SlotIdentity::capture(slot_path)?)?;
    Ok(identity)
}

pub fn verify_external_slot(
    allowed_root: &Path,
    slot_path: &Path,
    expected: &SlotIdentity,
) -> Result<(), PoolError> {
    super::vcs::ensure(&capture_external_slot(allowed_root, slot_path)? == expected)
}

impl RootLock {
    pub fn acquire(path: PathBuf) -> Result<(Self, String, bool), PoolError> {
        let mut directory = File::open("/").map_err(|_| PoolError::Unsafe)?;
        for component in path.components() {
            let name = match component {
                Component::RootDir => continue,
                Component::Normal(n) => {
                    CString::new(n.as_bytes()).map_err(|_| PoolError::Unsafe)?
                }
                _ => return Err(PoolError::Unsafe),
            };
            let open = || child(&directory, &name, libc::O_RDONLY | libc::O_DIRECTORY);
            directory = match open() {
                Ok(dir) => dir,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    // SAFETY: the parent is held open, name is one C-string component.
                    unsafe {
                        libc::mkdirat(directory.as_raw_fd(), name.as_ptr(), 0o700);
                    }
                    open().map_err(|_| PoolError::Unsafe)?
                }
                Err(_) => return Err(PoolError::Unsafe),
            };
        }
        let meta = directory.metadata().map_err(|_| PoolError::Unsafe)?;
        if meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o7777 != 0o700 {
            return Err(PoolError::Unsafe);
        }
        // A cache purge that leaves files behind must not turn them into a
        // fresh, adoptable pool. Refuse before writing even a lock file.
        if !path
            .join(".cant.lock")
            .try_exists()
            .map_err(|_| PoolError::Unsafe)?
            && fs::read_dir(&path)
                .map_err(|_| PoolError::Unsafe)?
                .next()
                .is_some()
        {
            return Err(PoolError::RecoveryRequired);
        }
        let name = c".cant.lock";
        let (mut lock, fresh) = match child(
            &directory,
            name,
            libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
        ) {
            Ok(lock) => (lock, true),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (
                child(&directory, name, libc::O_RDWR | libc::O_NONBLOCK)
                    .map_err(|_| PoolError::Unsafe)?,
                false,
            ),
            Err(_) => return Err(PoolError::Unsafe),
        };
        let info = lock.metadata().map_err(|_| PoolError::Unsafe)?;
        if !info.is_file()
            || info.nlink() != 1
            || info.uid() != meta.uid()
            || info.mode() & 0o077 != 0
        {
            return Err(PoolError::Unsafe);
        }
        lock.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => PoolError::Busy,
            _ => PoolError::Unsafe,
        })?;
        let nonce = if fresh {
            if fs::read_dir(&path).map_err(|_| PoolError::Unsafe)?.count() != 1 {
                return Err(PoolError::RecoveryRequired);
            }
            let nonce = Uuid::new_v4().to_string();
            lock.write_all(nonce.as_bytes())
                .and_then(|_| lock.sync_all())
                .and_then(|_| directory.sync_all())
                .map_err(|_| PoolError::Unsafe)?;
            nonce
        } else {
            let mut raw = [0; 36];
            if info.len() != 36 || lock.read_exact(&mut raw).is_err() {
                return Err(PoolError::RecoveryRequired);
            }
            Uuid::try_parse_ascii(&raw)
                .map_err(|_| PoolError::RecoveryRequired)?
                .to_string()
        };
        let identity = format!("{nonce}:{}:{}:{}", meta.dev(), meta.ino(), path.display());
        let guard = Self {
            path,
            directory,
            lock,
        };
        guard.verify()?;
        Ok((guard, identity, fresh))
    }

    /// Resolve both components relative to the held directory, not through a
    /// potentially swapped bucket symlink. Recheck the named lock at the end.
    pub fn verify_slot(&self, slot: &super::SlotRecord) -> Result<(), PoolError> {
        let expected = &slot.anchor.as_ref().ok_or(PoolError::Unsafe)?.identity;
        let relative = slot
            .path
            .strip_prefix(&self.path)
            .map_err(|_| PoolError::Unsafe)?;
        let mut components = relative.components();
        let mut open = |dir: &File| {
            let Some(Component::Normal(part)) = components.next() else {
                return Err(PoolError::Unsafe);
            };
            let name = CString::new(part.as_bytes()).map_err(|_| PoolError::Unsafe)?;
            child(dir, &name, libc::O_RDONLY | libc::O_DIRECTORY).map_err(|_| PoolError::Unsafe)
        };
        let bucket = open(&self.directory)?;
        let directory = open(&bucket)?;
        let actual =
            SlotIdentity::from_metadata(directory.metadata().map_err(|_| PoolError::Unsafe)?)?;
        if components.next().is_some() || &actual != expected {
            return Err(PoolError::Unsafe);
        }
        self.verify()
    }

    pub fn verify(&self) -> Result<(), PoolError> {
        if self.path.ancestors().any(Path::is_symlink) {
            return Err(PoolError::Unsafe);
        }
        for (file, path) in [
            (&self.directory, self.path.clone()),
            (&self.lock, self.path.join(".cant.lock")),
        ] {
            let held = file.metadata().map_err(|_| PoolError::Unsafe)?;
            let actual = fs::symlink_metadata(path).map_err(|_| PoolError::RecoveryRequired)?;
            if held.ino() != actual.ino()
                || held.dev() != actual.dev()
                || held.mode() & 0o077 != 0
                || held.uid() != unsafe { libc::geteuid() }
            {
                return Err(PoolError::Unsafe);
            }
        }
        Ok(())
    }
}

impl Drop for RootLock {
    fn drop(&mut self) {
        // flock belongs to the open file description, not the descriptor.
        // A concurrent fork can retain a duplicate until exec despite CLOEXEC.
        // Release explicitly when the final manager/actor guard goes away.
        let _ = self.lock.unlock();
    }
}

#[cfg(test)]
#[test]
fn final_guard_unlocks_even_if_a_fork_retains_the_description() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("pool");
    let (guard, identity, _) = RootLock::acquire(path.clone()).unwrap();
    let inherited = guard.lock.try_clone().unwrap();
    assert!(matches!(
        RootLock::acquire(path.clone()),
        Err(PoolError::Busy)
    ));
    drop(guard);
    let (_next, reopened, fresh) = RootLock::acquire(path).unwrap();
    assert!(!fresh);
    assert_eq!(identity, reopened);
    drop(inherited);
}

#[cfg(test)]
#[test]
fn external_slot_requires_a_strict_descendant_and_stable_identity() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().canonicalize().unwrap();
    let root = dir.join("trees");
    let slot = root.join("group/demo");
    fs::create_dir_all(&slot).unwrap();
    fs::create_dir_all(dir.join("outside/demo")).unwrap();
    std::os::unix::fs::symlink(dir.join("outside"), root.join("link")).unwrap();
    std::os::unix::fs::symlink(&root, dir.join("alias")).unwrap();
    for invalid in [
        root.clone(),
        root.join("link/demo"),
        root.join("group/../group/demo"),
        dir.join("outside/demo"),
    ] {
        assert!(capture_external_slot(&root, &invalid).is_err());
    }
    assert!(capture_external_slot(&dir.join("alias"), &dir.join("alias/group/demo")).is_err());
    let id = capture_external_slot(&root, &slot).unwrap();
    verify_external_slot(&root, &slot, &id).unwrap();
    fs::rename(&slot, root.join("old")).unwrap();
    fs::create_dir(&slot).unwrap();
    assert_eq!(
        verify_external_slot(&root, &slot, &id),
        Err(PoolError::Unsafe)
    );
}
