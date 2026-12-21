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
/// `dev` is retained for serialized backward compatibility and refreshed after
/// reboots that reassign anonymous filesystem device numbers (e.g. Linux btrfs)
/// while `(ino, created)` and the live parent filesystem still match.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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

    pub(super) fn dev(&self) -> u64 {
        self.dev
    }

    pub(super) fn matches_on_fs(&self, observed: &Self, expected_dev: u64) -> bool {
        observed.dev == expected_dev && self.ino == observed.ino && self.created == observed.created
    }

    pub(super) fn refresh_dev(&mut self, dev: u64) {
        self.dev = dev;
    }

    #[cfg(test)]
    pub(super) fn with_dev(mut self, dev: u64) -> Self {
        self.dev = dev;
        self
    }

    #[cfg(test)]
    pub(super) fn with_created(mut self, created: std::time::SystemTime) -> Self {
        self.created = created;
        self
    }
}

/// Reboot-stable identity of the locked workspace pool root directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RootIdentity {
    nonce: String,
    ino: u64,
    path: PathBuf,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RootMatch {
    Current,
    LegacyNeedsUpgrade,
}

impl RootIdentity {
    #[cfg(test)]
    pub(crate) fn for_test(nonce: impl Into<String>, ino: u64, path: impl Into<PathBuf>) -> Self {
        Self {
            nonce: nonce.into(),
            ino,
            path: path.into(),
        }
    }

    pub(crate) fn encode(&self) -> String {
        format!("{}:{}:{}", self.nonce, self.ino, self.path.display())
    }

    pub(crate) fn match_stored(&self, stored: &str) -> Option<RootMatch> {
        if stored == self.encode() {
            return Some(RootMatch::Current);
        }
        // Backward compatibility: accept legacy 4-part "{uuid}:{old_dev}:{ino}:{path}"
        // rows when the lock nonce, inode, and canonical path all match identically.
        let rest = stored.strip_prefix(&self.nonce)?.strip_prefix(':')?;
        let (old_dev, tail) = rest.split_once(':')?;
        if !old_dev.is_empty()
            && old_dev.bytes().all(|b| b.is_ascii_digit())
            && old_dev.parse::<u64>().is_ok()
            && tail == format!("{}:{}", self.ino, self.path.display())
        {
            return Some(RootMatch::LegacyNeedsUpgrade);
        }
        None
    }
}

pub(super) struct RootLock {
    pub(super) path: PathBuf,
    dev: u64,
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

fn inspect_external_slot(
    allowed_root: &Path,
    slot_path: &Path,
) -> Result<(SlotIdentity, u64), PoolError> {
    use super::vcs::{canonical, ensure, safe};
    ensure(allowed_root.is_absolute() && !allowed_root.ancestors().any(Path::is_symlink))?;
    let relative = safe(slot_path.strip_prefix(allowed_root))?;
    ensure(!relative.as_os_str().is_empty())?;
    let mut dir = safe(File::open("/"))?;
    for part in allowed_root.components().skip(1) {
        let Component::Normal(name) = part else {
            return Err(PoolError::Unsafe);
        };
        let name = safe(CString::new(name.as_bytes()))?;
        dir = safe(child(&dir, &name, libc::O_RDONLY | libc::O_DIRECTORY))?;
    }
    let allowed_root_dev = safe(dir.metadata())?.dev();
    for part in relative.components() {
        let Component::Normal(name) = part else {
            return Err(PoolError::Unsafe);
        };
        let name = safe(CString::new(name.as_bytes()))?;
        dir = safe(child(&dir, &name, libc::O_RDONLY | libc::O_DIRECTORY))?;
        ensure(safe(dir.metadata())?.dev() == allowed_root_dev)?;
    }
    let identity = SlotIdentity::from_metadata(safe(dir.metadata())?)?;
    ensure(identity.dev == allowed_root_dev)?;
    canonical(slot_path)?;
    ensure(identity == SlotIdentity::capture(slot_path)?)?;
    Ok((identity, allowed_root_dev))
}

pub fn capture_external_slot(
    allowed_root: &Path,
    slot_path: &Path,
) -> Result<SlotIdentity, PoolError> {
    Ok(inspect_external_slot(allowed_root, slot_path)?.0)
}

pub fn verify_external_slot(
    allowed_root: &Path,
    slot_path: &Path,
    expected: &SlotIdentity,
) -> Result<SlotIdentity, PoolError> {
    let (observed, allowed_root_dev) = inspect_external_slot(allowed_root, slot_path)?;
    super::vcs::ensure(expected.matches_on_fs(&observed, allowed_root_dev))?;
    Ok(observed)
}

impl RootLock {
    pub(super) fn dev(&self) -> u64 {
        self.dev
    }

    pub fn acquire(path: PathBuf) -> Result<(Self, RootIdentity, bool), PoolError> {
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
        let identity = RootIdentity {
            nonce,
            ino: meta.ino(),
            path: path.clone(),
        };
        let guard = Self {
            path,
            dev: meta.dev(),
            directory,
            lock,
        };
        guard.verify()?;
        Ok((guard, identity, fresh))
    }

    /// Resolve both components relative to the held directory, not through a
    /// potentially swapped bucket symlink. Recheck the named lock at the end.
    pub fn verify_slot(&self, slot: &super::SlotRecord) -> Result<SlotIdentity, PoolError> {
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
        let bucket_meta = bucket.metadata().map_err(|_| PoolError::Unsafe)?;
        if bucket_meta.dev() != self.dev() {
            return Err(PoolError::Unsafe);
        }
        let directory = open(&bucket)?;
        let actual =
            SlotIdentity::from_metadata(directory.metadata().map_err(|_| PoolError::Unsafe)?)?;
        if components.next().is_some() || !expected.matches_on_fs(&actual, self.dev()) {
            return Err(PoolError::Unsafe);
        }
        self.verify()?;
        Ok(actual)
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
    assert_eq!(verify_external_slot(&root, &slot, &id).unwrap(), id);
    // Survive a btrfs-style st_dev shift when observed.dev == allowed_root_dev
    // and persistent (ino, created) still match.
    let shifted = id.clone().with_dev(id.dev().wrapping_add(1));
    assert_eq!(verify_external_slot(&root, &slot, &shifted).unwrap(), id);
    // Reject changed birth time (created) even when ino matches.
    let bad_created = id
        .clone()
        .with_created(id.created + std::time::Duration::from_secs(1));
    assert_eq!(
        verify_external_slot(&root, &slot, &bad_created),
        Err(PoolError::Unsafe)
    );
    // Reject deleted/recreated directory (different ino/created).
    fs::rename(&slot, root.join("old")).unwrap();
    fs::create_dir(&slot).unwrap();
    assert_eq!(
        verify_external_slot(&root, &slot, &id),
        Err(PoolError::Unsafe)
    );
}

#[cfg(test)]
#[test]
fn root_identity_accepts_current_and_legacy_and_rejects_tampering() {
    let nonce = "11111111-2222-3333-4444-555555555555";
    let id = RootIdentity::for_test(nonce, 424242, "/workspace/demo:v1/workspaces");
    assert_eq!(
        id.encode(),
        "11111111-2222-3333-4444-555555555555:424242:/workspace/demo:v1/workspaces"
    );
    assert_eq!(id.match_stored(&id.encode()), Some(RootMatch::Current));
    assert_eq!(
        id.match_stored(
            "11111111-2222-3333-4444-555555555555:12:424242:/workspace/demo:v1/workspaces"
        ),
        Some(RootMatch::LegacyNeedsUpgrade)
    );
    for invalid in [
        // Wrong UUID
        "99999999-2222-3333-4444-555555555555:12:424242:/workspace/demo:v1/workspaces",
        "99999999-2222-3333-4444-555555555555:424242:/workspace/demo:v1/workspaces",
        // Wrong ino
        "11111111-2222-3333-4444-555555555555:12:999999:/workspace/demo:v1/workspaces",
        "11111111-2222-3333-4444-555555555555:999999:/workspace/demo:v1/workspaces",
        // Wrong path
        "11111111-2222-3333-4444-555555555555:12:424242:/workspace/other/workspaces",
        // Malformed legacy dev
        "11111111-2222-3333-4444-555555555555:+12:424242:/workspace/demo:v1/workspaces",
        "11111111-2222-3333-4444-555555555555:abc:424242:/workspace/demo:v1/workspaces",
        "11111111-2222-3333-4444-555555555555::424242:/workspace/demo:v1/workspaces",
        "11111111-2222-3333-4444-555555555555:12:13:424242:/workspace/demo:v1/workspaces",
    ] {
        assert_eq!(id.match_stored(invalid), None, "must reject {invalid}");
    }
}

#[cfg(test)]
#[test]
fn verify_slot_survives_dev_shift_and_rejects_cross_mount_or_tampering() {
    let tmp = tempfile::tempdir().unwrap();
    let root_path = tmp.path().canonicalize().unwrap().join("pool");
    let (mut guard, _, _) = RootLock::acquire(root_path.clone()).unwrap();
    let bucket = root_path.join("demo-01234567");
    let slot_path = bucket.join("slot-1");
    fs::create_dir_all(&slot_path).unwrap();
    let actual = SlotIdentity::capture(&slot_path).unwrap();
    assert_eq!(actual.dev(), guard.dev());

    let make_slot = |identity: SlotIdentity| super::SlotRecord {
        id: cant_protocol::pool::SlotId("slot-1".into()),
        repo: cant_protocol::pool::RepoId("demo".into()),
        index: 1,
        path: slot_path.clone(),
        version: cant_protocol::pool::SlotVersion(1),
        state: cant_protocol::pool::SlotState::Idle,
        anchor: Some(super::Anchor {
            bound_session: false,
            head_mode: super::CheckoutHead::Detached,
            returning: None,
            identity,
            base_ref: "trunk".into(),
            base_rev: cant_protocol::pool::Revision("rev".into()),
            expected_head: cant_protocol::pool::Revision("rev".into()),
            cursor: String::new(),
            last_owner: cant_protocol::pool::LeaseOwner::External {
                client: "demo".into(),
                run_id: "run".into(),
                expires_at_ms: 0,
            },
            task: "demo".into(),
        }),
        observed: None,
        observed_at_ms: None,
        discard_review: None,
        pending_overlay: None,
        overlay_manifest: Default::default(),
        lease_hash: None,
        pending: None,
        sccache: cant_protocol::pool::SccacheStatus::Off,
        busy: false,
        deadline: None,
        returned_path: None,
    };

    // Shifted st_dev on same filesystem passes and returns live identity.
    let shifted = actual.clone().with_dev(actual.dev().wrapping_add(1));
    assert_eq!(
        guard.verify_slot(&make_slot(shifted.clone())).unwrap(),
        actual
    );

    // Simulated cross-mount (live root.dev != observed slot.dev) is rejected.
    let real_dev = guard.dev;
    guard.dev = real_dev.wrapping_add(99);
    assert_eq!(
        guard.verify_slot(&make_slot(actual.clone())),
        Err(PoolError::Unsafe)
    );
    guard.dev = real_dev;

    // Changed created timestamp is rejected.
    let bad_created = actual
        .clone()
        .with_created(actual.created + std::time::Duration::from_secs(1));
    assert_eq!(
        guard.verify_slot(&make_slot(bad_created)),
        Err(PoolError::Unsafe)
    );

    // Recreated slot directory (different ino) is rejected.
    fs::rename(&slot_path, bucket.join("slot-1-old")).unwrap();
    fs::create_dir(&slot_path).unwrap();
    assert_eq!(
        guard.verify_slot(&make_slot(actual.clone())),
        Err(PoolError::Unsafe)
    );

    // Symlink swap of bucket is rejected.
    let outside = tmp.path().canonicalize().unwrap().join("outside");
    fs::create_dir_all(outside.join("slot-1")).unwrap();
    let outside_id = SlotIdentity::capture(&outside.join("slot-1")).unwrap();
    fs::remove_dir_all(&bucket).unwrap();
    std::os::unix::fs::symlink(&outside, &bucket).unwrap();
    assert_eq!(
        guard.verify_slot(&make_slot(outside_id)),
        Err(PoolError::Unsafe)
    );
}
