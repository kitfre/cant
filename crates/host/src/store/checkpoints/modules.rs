//! Private module sources are ordinary files. SQL fences the live scope, but
//! never stores a draft, a file index, or a revision.
use super::{Fault, GuestId, ScopeGuard, StateStore};
use cant_protocol::runner::{
    is_valid_module_name, MAX_MODULES, MAX_MODULES_BYTES, MAX_MODULE_SOURCE_BYTES,
};
use rustix::{
    fs::{self as at, AtFlags, Mode, OFlags},
    io::Errno,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{File, Metadata},
    io::{self, Read, Write},
    os::unix::fs::MetadataExt,
    path::{Component, Path, PathBuf},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub(crate) const MAX_REVISION: u64 = (1 << 53) - 1;
const MAX_ENTRIES: usize = 128;
type Scan = BTreeMap<String, Option<Draft>>;
type Result<T> = std::result::Result<T, ModuleError>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Draft {
    pub name: String,
    pub source: String,
    pub revision: u64,
    pub path: String,
}

impl Draft {
    // Called in the blocking publication task, just before the repo rename.
    pub(crate) fn is_current(&self) -> bool {
        let path = Path::new(&self.path);
        let (Some(parent), Some(file)) = (path.parent(), path.file_name().and_then(|f| f.to_str()))
        else {
            return false;
        };
        let Ok(dir) = directory(parent, false) else {
            return false;
        };
        matches!(snapshot(&dir, file), Ok(Some(s)) if s.revision() == self.revision
            && s.source == self.source && current_dir(parent, &dir).is_ok())
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ModuleError {
    #[error("Invalid module name, source, revision or private file")]
    Invalid,
    #[error("Module revision changed; read the current draft before retrying")]
    Conflict,
    #[error("Workspace module quota exceeded; discard a draft or save less source")]
    Limit,
    #[error("Module workspace expired")]
    Stale,
    #[error("Module store unavailable; check the private directory for .recover-* files")]
    Store,
}

impl From<Fault> for ModuleError {
    fn from(error: Fault) -> Self {
        match error {
            Fault::Stale => Self::Stale,
            _ => Self::Store,
        }
    }
}
impl From<io::Error> for ModuleError {
    fn from(_: io::Error) -> Self {
        Self::Store
    }
}
impl From<Errno> for ModuleError {
    fn from(error: Errno) -> Self {
        match error {
            Errno::EXIST | Errno::NOENT => Self::Conflict,
            _ => Self::Store,
        }
    }
}

fn valid_source(source: &str) -> bool {
    source.len() <= MAX_MODULE_SOURCE_BYTES && !source.contains('\0')
}

// Open from /, not from the caller's cwd. Require the data directory and
// both private subdirectories to be owned and private; only create the latter.
fn directory(path: &Path, create: bool) -> io::Result<File> {
    let invalid = || io::Error::other("Invalid private module directory");
    let modules = path.parent().ok_or_else(invalid)?;
    let root = modules.parent().ok_or_else(invalid)?;
    if !root.is_absolute() || std::fs::symlink_metadata(root)?.file_type().is_symlink() {
        return Err(invalid());
    }
    let canonical_root = std::fs::canonicalize(root)?;
    let mut dir = File::open("/")?;
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
    for part in canonical_root
        .strip_prefix("/")
        .map_err(io::Error::other)?
        .components()
    {
        let Component::Normal(name) = part else {
            return Err(invalid());
        };
        dir = at::openat(&dir, name, flags, Mode::empty())?.into();
    }
    for child in [Some(modules), Some(path), None] {
        let meta = dir.metadata()?;
        if meta.uid() != rustix::process::geteuid().as_raw() || meta.mode() & 0o7777 != 0o700 {
            return Err(invalid());
        }
        let Some(child) = child else { break };
        let name = child.file_name().ok_or_else(invalid)?;
        if create {
            match at::mkdirat(&dir, name, Mode::RWXU) {
                Ok(()) => dir.sync_all()?,
                Err(Errno::EXIST) => (),
                Err(e) => return Err(e.into()),
            }
        }
        dir = at::openat(&dir, name, flags, Mode::empty())?.into();
    }
    Ok(dir)
}

fn current_dir(path: &Path, dir: &File) -> Result<()> {
    let actual = directory(path, false)?.metadata()?;
    let pinned = dir.metadata()?;
    if (actual.dev(), actual.ino()) != (pinned.dev(), pinned.ino()) {
        return Err(ModuleError::Conflict);
    }
    Ok(())
}

// Keep the inode pinned across the compare and rename. A rename itself
// changes ctime, so compare everything else again on the claimed object.
struct Snapshot {
    _file: File,
    meta: Metadata,
    source: String,
}

fn stamp(meta: &Metadata) -> [u64; 7] {
    [
        meta.dev(),
        meta.ino(),
        meta.len(),
        meta.mtime() as u64,
        meta.mtime_nsec() as u64,
        meta.ctime() as u64,
        meta.ctime_nsec() as u64,
    ]
}

impl Snapshot {
    fn revision(&self) -> u64 {
        let mut hash = Sha256::new();
        for field in stamp(&self.meta) {
            hash.update(field.to_le_bytes());
        }
        hash.update(self.source.as_bytes());
        let bits = u64::from_le_bytes(hash.finalize()[..8].try_into().unwrap());
        (bits & MAX_REVISION).max(1)
    }

    fn moved_from(&self, old: &Self) -> bool {
        stamp(&self.meta)[..5] == stamp(&old.meta)[..5]
            && self.meta.mode() == old.meta.mode()
            && self.source == old.source
    }
}

fn snapshot(dir: &File, name: &str) -> Result<Option<Snapshot>> {
    let stat = match at::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => stat,
        Err(Errno::NOENT) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if at::FileType::from_raw_mode(stat.st_mode) != at::FileType::RegularFile {
        return Err(ModuleError::Invalid);
    }
    let file: File = at::openat(
        dir,
        name,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY,
        Mode::empty(),
    )?
    .into();
    let meta = file.metadata()?;
    if !meta.is_file()
        || meta.uid() != rustix::process::geteuid().as_raw()
        || !matches!(meta.mode() & 0o7777, 0o400 | 0o600)
        || meta.nlink() != 1
        || meta.len() > MAX_MODULE_SOURCE_BYTES as u64
    {
        return Err(ModuleError::Invalid);
    }
    let mut source = String::new();
    (&file)
        .take(MAX_MODULE_SOURCE_BYTES as u64 + 1)
        .read_to_string(&mut source)?;
    let after = at::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)?;
    if dev_ino(&stat) != (meta.dev(), meta.ino())
        || dev_ino(&after) != (meta.dev(), meta.ino())
        || stamp(&file.metadata()?) != stamp(&meta)
        || source.len() as u64 != meta.len()
    {
        return Err(ModuleError::Conflict);
    }
    if !valid_source(&source) {
        return Err(ModuleError::Invalid);
    }
    Ok(Some(Snapshot {
        _file: file,
        meta,
        source,
    }))
}

#[allow(clippy::unnecessary_cast)]
fn dev_ino(stat: &rustix::fs::Stat) -> (u64, u64) {
    (stat.st_dev as u64, stat.st_ino as u64)
}

struct Workspace {
    path: PathBuf,
    dir: File,
    ext: &'static str,
    guard: ScopeGuard,
    cancel: CancellationToken,
}

impl Workspace {
    fn check_live(&self) -> Result<()> {
        if self.guard.is_revoked() || self.cancel.is_cancelled() {
            return Err(ModuleError::Stale);
        }
        Ok(())
    }

    fn check(&self) -> Result<()> {
        current_dir(&self.path, &self.dir)?;
        self.check_live()
    }

    fn filename(&self, name: &str) -> String {
        format!("{name}.{}", self.ext)
    }

    fn draft(&self, name: &str, snapshot: Snapshot) -> Draft {
        Draft {
            name: name.into(),
            revision: snapshot.revision(),
            source: snapshot.source,
            path: self.path.join(self.filename(name)).display().to_string(),
        }
    }

    fn read(&self, name: &str) -> Result<Option<Draft>> {
        Ok(snapshot(&self.dir, &self.filename(name))?.map(|s| self.draft(name, s)))
    }

    // Unusable private names still collide with the checkout. Do not let
    // one bad sibling poison access to the others or select a fallback.
    fn scan(&self, replacing: Option<&str>) -> Result<Scan> {
        let mut drafts = Scan::new();
        let suffix = format!(".{}", self.ext);
        let mut count = 0;
        let mut bytes = 0;
        for (i, entry) in at::Dir::read_from(&self.dir)?.enumerate() {
            if i >= MAX_ENTRIES + 2 {
                return Err(ModuleError::Limit);
            }
            let entry = entry?;
            let Ok(file) = entry.file_name().to_str() else {
                continue;
            };
            let Some(name) = file.strip_suffix(&suffix) else {
                continue;
            };
            if !is_valid_module_name(name) || Some(name) == replacing {
                continue;
            }
            let draft = self.read(name).ok().flatten();
            if let Some(d) = &draft {
                count += 1;
                bytes += d.source.len();
                if count > MAX_MODULES || bytes > MAX_MODULES_BYTES {
                    return Err(ModuleError::Limit);
                }
            }
            if drafts.insert(name.into(), draft).is_some() {
                return Err(ModuleError::Conflict);
            }
        }
        Ok(drafts)
    }

    fn expected(&self, filename: &str, revision: u64) -> Result<Snapshot> {
        snapshot(&self.dir, filename)?
            .filter(|s| s.revision() == revision)
            .ok_or(ModuleError::Conflict)
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        at::renameat_with(&self.dir, from, &self.dir, to, at::RenameFlags::NOREPLACE)?;
        Ok(())
    }

    // There is no POSIX compare-and-unlink. Move the live name aside, then
    // verify what we actually got, never overwriting a concurrent recreation.
    // If rollback collides, keep the hidden copy for manual recovery. An
    // editor writing via a retained FD after the final check cannot be fenced.
    fn claim<T>(
        &self,
        filename: &str,
        old: Snapshot,
        publish: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let backup = format!(".recover-{filename}-{}", Uuid::new_v4());
        self.check()?;
        self.rename(filename, &backup)?;
        let result = (|| {
            let moved = snapshot(&self.dir, &backup)?
                .filter(|s| s.moved_from(&old))
                .ok_or(ModuleError::Conflict)?;
            let value = publish()?;
            self.check()?;
            self.expected(&backup, moved.revision())?;
            self.check_live()?;
            at::unlinkat(&self.dir, backup.as_str(), AtFlags::empty())?;
            Ok(value)
        })();
        if result.is_err() && self.rename(&backup, filename).is_err() {
            self.dir.sync_all()?;
            return Err(ModuleError::Store);
        }
        self.dir.sync_all()?;
        result
    }

    fn save(&self, name: &str, source: &str, based_on: u64) -> Result<Draft> {
        let siblings = self.scan(Some(name))?;
        let valid = siblings.values().flatten();
        if valid.clone().count() >= MAX_MODULES
            || valid.map(|d| d.source.len()).sum::<usize>() + source.len() > MAX_MODULES_BYTES
        {
            return Err(ModuleError::Limit);
        }
        let filename = self.filename(name);
        let temp = format!(".save-{}", Uuid::new_v4());
        let file: File = at::openat(
            &self.dir,
            temp.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?
        .into();
        let publish = || {
            let meta = file.metadata()?;
            let staged = snapshot(&self.dir, &temp)?.ok_or(ModuleError::Conflict)?;
            if stamp(&staged.meta) != stamp(&meta) || staged.source != source {
                return Err(ModuleError::Conflict);
            }
            self.check()?;
            self.rename(&temp, &filename)?;
            self.dir.sync_all()?;
            let saved = snapshot(&self.dir, &filename)?.ok_or(ModuleError::Conflict)?;
            if !saved.moved_from(&staged) {
                return Err(ModuleError::Conflict);
            }
            Ok(self.draft(name, saved))
        };
        let result = (|| {
            (&file).write_all(source.as_bytes())?;
            file.sync_all()?;
            if based_on == 0 {
                publish()
            } else {
                let old = self.expected(&filename, based_on)?;
                self.claim(&filename, old, publish)
            }
        })();
        if result.is_err() {
            // A successful rename consumed our staging name. Never clean up
            // a visible file on an uncertain publication.
            if let Ok(stat) = at::statat(&self.dir, temp.as_str(), AtFlags::SYMLINK_NOFOLLOW) {
                let meta = file.metadata()?;
                if dev_ino(&stat) == (meta.dev(), meta.ino()) {
                    at::unlinkat(&self.dir, temp.as_str(), AtFlags::empty())?;
                }
            }
        }
        result
    }
}

impl StateStore {
    // Keep our own readers out of the brief claim window, and serialize
    // quota decisions. Neither the SQLite actor nor a runtime worker does IO.
    async fn module_io<T: Send + 'static>(
        &self,
        guard: &ScopeGuard,
        create: bool,
        op: impl FnOnce(&Workspace) -> Result<T> + Send + 'static,
    ) -> Result<Option<T>> {
        static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let serial = SERIAL.lock().await;
        let captured = guard.clone();
        let Some(id) = self
            .checkpoint(guard, move |tx, _, _, _| captured.directory_id(tx, create))
            .await?
        else {
            return Ok(None);
        };
        let guest = guard
            .language()
            .parse::<GuestId>()
            .map_err(|_| ModuleError::Invalid)?;
        let ext = crate::repl::modules::extension(guest.language()).ok_or(ModuleError::Invalid)?;
        let path = self
            .data_dir()
            .ok_or(ModuleError::Store)?
            .join("modules")
            .join(&id);
        let captured = guard.clone();
        let cancel = CancellationToken::new();
        let _on_drop = cancel.clone().drop_guard();
        let result = tokio::task::spawn_blocking(move || {
            let _serial = serial;
            if captured.is_revoked() || cancel.is_cancelled() {
                return Err(ModuleError::Stale);
            }
            let dir = match directory(&path, create) {
                Ok(dir) => dir,
                Err(e) if !create && e.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e.into()),
            };
            let workspace = Workspace {
                dir,
                path,
                ext,
                guard: captured,
                cancel,
            };
            let value = op(&workspace)?;
            workspace.check()?;
            Ok(Some(value))
        })
        .await
        .map_err(|_| ModuleError::Store)?;
        let captured = guard.clone();
        self.checkpoint(guard, move |tx, _, _, _| {
            if captured.directory_id(tx, false)? != Some(id) {
                return Err(Fault::Stale);
            }
            Ok(())
        })
        .await?;
        result
    }

    pub(crate) async fn module_directory(&self, guard: &ScopeGuard) -> Result<String> {
        self.module_io(guard, true, |w| Ok(w.path.display().to_string()))
            .await?
            .ok_or(ModuleError::Store)
    }

    pub(crate) async fn module_scan(&self, guard: &ScopeGuard) -> Result<Scan> {
        Ok(self
            .module_io(guard, false, |w| w.scan(None))
            .await?
            .unwrap_or_default())
    }

    pub(crate) async fn module_list(&self, guard: &ScopeGuard) -> Result<Vec<Draft>> {
        Ok(self
            .module_scan(guard)
            .await?
            .into_values()
            .flatten()
            .collect())
    }

    pub(crate) async fn module_read(
        &self,
        guard: &ScopeGuard,
        name: &str,
    ) -> Result<Option<Draft>> {
        if !is_valid_module_name(name) {
            return Err(ModuleError::Invalid);
        }
        let name = name.to_owned();
        Ok(self
            .module_io(guard, false, move |w| w.read(&name))
            .await?
            .flatten())
    }

    pub(crate) async fn module_save(
        &self,
        guard: &ScopeGuard,
        name: &str,
        source: &str,
        based_on: u64,
    ) -> Result<Draft> {
        if !is_valid_module_name(name) || !valid_source(source) || based_on > MAX_REVISION {
            return Err(ModuleError::Invalid);
        }
        let name = name.to_owned();
        let source = source.to_owned();
        self.module_io(guard, based_on == 0, move |w| {
            w.save(&name, &source, based_on)
        })
        .await?
        .ok_or(ModuleError::Conflict)
    }

    pub(crate) async fn module_discard(
        &self,
        guard: &ScopeGuard,
        name: &str,
        revision: u64,
    ) -> Result<()> {
        self.module_retire(guard, name, revision, || true).await
    }

    // Recheck a pinned publication after any queueing and inside the claim:
    // a failed verification restores the private name like any other conflict.
    pub(crate) async fn module_retire(
        &self,
        guard: &ScopeGuard,
        name: &str,
        revision: u64,
        verify: impl FnOnce() -> bool + Send + 'static,
    ) -> Result<()> {
        if !is_valid_module_name(name) || !(1..=MAX_REVISION).contains(&revision) {
            return Err(ModuleError::Invalid);
        }
        let name = name.to_owned();
        self.module_io(guard, false, move |w| {
            let filename = w.filename(&name);
            let old = w.expected(&filename, revision)?;
            w.claim(&filename, old, || {
                if !verify() {
                    return Err(ModuleError::Conflict);
                }
                match at::statat(&w.dir, filename.as_str(), AtFlags::SYMLINK_NOFOLLOW) {
                    Err(Errno::NOENT) => Ok(()),
                    _ => Err(ModuleError::Conflict),
                }
            })
        })
        .await?
        .ok_or(ModuleError::Conflict)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::checkpoints::tests::{partition, scope, Disk};
    use crate::store::StoreOp;
    use std::{
        fs,
        os::unix::fs::{symlink, PermissionsExt},
    };

    #[tokio::test]
    async fn stale_saves_and_promotions_cannot_clobber_a_recreated_draft() {
        let disk = Disk::new();
        let store = disk.open();
        store.enable_janet().unwrap();
        let g = scope(&store, "demo");
        let save = |source, rev| store.module_save(&g, "helper", source, rev);
        let first = save("original", 0).await.unwrap();
        let (left, right) = tokio::join!(save("a", first.revision), save("b", first.revision));
        let current = match (left, right) {
            (Ok(d), Err(ModuleError::Conflict)) | (Err(ModuleError::Conflict), Ok(d)) => d,
            _ => panic!("exactly one writer should win"),
        };
        assert_ne!(current.revision, first.revision);
        store
            .module_discard(&g, "helper", current.revision)
            .await
            .unwrap();
        let fresh = save("recreated", 0).await.unwrap();
        assert_ne!(fresh.revision, current.revision);
        assert_eq!(
            store.module_discard(&g, "helper", current.revision).await,
            Err(ModuleError::Conflict)
        );
        assert_eq!(store.module_list(&g).await.unwrap(), vec![fresh]);
    }

    #[tokio::test]
    async fn drafts_outlive_checkpoint_reset_and_restart_but_not_room_closure() {
        let disk = Disk::new();
        let store = disk.open();
        store.enable_janet().unwrap();
        disk.db()
            .execute_batch(
                "INSERT INTO channels(id,kind,members_json,created_at,updated_at)
             VALUES ('demo','room','[]',1,1)",
            )
            .unwrap();
        let room = partition(&store, "guest", Some("demo"));
        let draft = store
            .module_save(&room, "helper", "(unfinished", 0)
            .await
            .unwrap();
        store.forget(&room).await.unwrap();
        assert_eq!(store.module_list(&room).await, Err(ModuleError::Stale));
        store.shutdown();

        let store = disk.open();
        store.enable_janet().unwrap();
        let room = partition(&store, "guest", Some("demo"));
        let unbound = scope(&store, "guest");
        assert_eq!(
            store.module_read(&room, "helper").await.unwrap(),
            Some(draft.clone())
        );
        assert_eq!(store.module_read(&unbound, "helper").await.unwrap(), None);
        let kept = store
            .module_save(&unbound, "helper", "unbound", 0)
            .await
            .unwrap();
        let mut row = store.load_comms_snapshot().unwrap().channels.remove(0).row;
        row.closed = true;
        store.commit(StoreOp::UpsertChannel(row)).unwrap();
        assert_eq!(
            store.module_save(&room, "late", "", 0).await,
            Err(ModuleError::Stale)
        );
        assert_eq!(store.module_list(&unbound).await.unwrap(), vec![kept]);
        assert_eq!(fs::read_to_string(draft.path).unwrap(), "(unfinished");
    }

    #[tokio::test]
    async fn quota_charges_exact_utf8_bytes_and_only_the_latest_source() {
        let disk = Disk::new();
        let store = disk.open();
        store.enable_janet().unwrap();
        let g = scope(&store, "demo");
        let full = "é".repeat(MAX_MODULE_SOURCE_BYTES / 2);
        assert_eq!(
            store.module_save(&g, "bad", &format!("{full}x"), 0).await,
            Err(ModuleError::Invalid)
        );
        for name in ["a", "b", "c", "d"] {
            store.module_save(&g, name, &full, 0).await.unwrap();
        }
        assert_eq!(
            store.module_save(&g, "extra", "x", 0).await,
            Err(ModuleError::Limit)
        );
        let a = store.module_read(&g, "a").await.unwrap().unwrap();
        store
            .module_save(&g, "a", "small", a.revision)
            .await
            .unwrap();
        store.module_save(&g, "extra", "x", 0).await.unwrap();
        assert_eq!(store.module_list(&g).await.unwrap().len(), 5);
    }

    #[tokio::test]
    async fn private_directory_and_malformed_siblings() {
        let disk = Disk::new();
        let store = disk.open();
        store.enable_janet().unwrap();
        let g = scope(&store, "demo");
        assert!(store.module_list(&g).await.unwrap().is_empty());
        assert!(!store.data_dir().unwrap().join("modules").exists());
        let dir = PathBuf::from(store.module_directory(&g).await.unwrap());
        assert!(dir.is_absolute());
        for path in [&*dir, dir.parent().unwrap()] {
            assert_eq!(fs::metadata(path).unwrap().mode() & 0o777, 0o700);
        }
        let bad = store.module_save(&g, "bad", "demo", 0).await.unwrap();
        assert_eq!(fs::metadata(&bad.path).unwrap().mode() & 0o777, 0o600);
        fs::write(&bad.path, [0xff]).unwrap();
        let other = store.module_save(&g, "other", "ok", 0).await.unwrap();
        fs::hard_link(&other.path, dir.join("linked.janet")).unwrap();
        symlink(&other.path, dir.join("alias.janet")).unwrap();
        for name in ["other", "linked", "alias", "bad"] {
            assert!(store.module_read(&g, name).await.is_err());
            assert!(store.module_save(&g, name, "no", 0).await.is_err());
        }
        let draft = store.module_save(&g, "good", "ok", 0).await.unwrap();
        let scan = store.module_scan(&g).await.unwrap();
        assert_eq!(scan.len(), 5);
        assert_eq!(store.module_list(&g).await.unwrap(), vec![draft.clone()]);
        fs::set_permissions(&draft.path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(!draft.is_current());
        let moved = dir.with_file_name("old");
        fs::rename(&dir, &moved).unwrap();
        symlink(&moved, &dir).unwrap();
        assert!(store.module_directory(&g).await.is_err());
        assert!(store.module_save(&g, "new", "no", 0).await.is_err());
        assert!(!moved.join("new.janet").exists());
    }

    #[tokio::test]
    async fn edits_and_replacements_invalidate_the_revision() {
        let disk = Disk::new();
        let store = disk.open();
        store.enable_janet().unwrap();
        let g = scope(&store, "demo");
        let a = store.module_save(&g, "demo", "one", 0).await.unwrap();
        assert!(a.is_current());
        fs::write(&a.path, "two").unwrap();
        assert!(!a.is_current());
        assert_eq!(
            store.module_save(&g, "demo", "stale", a.revision).await,
            Err(ModuleError::Conflict)
        );
        let b = store.module_read(&g, "demo").await.unwrap().unwrap();
        let c = store
            .module_save(&g, "replacement", "two", 0)
            .await
            .unwrap();
        fs::rename(&c.path, &b.path).unwrap();
        assert!(!b.is_current());
        assert_eq!(
            store.module_discard(&g, "demo", b.revision).await,
            Err(ModuleError::Conflict)
        );
        assert_eq!(fs::read_to_string(&a.path).unwrap(), "two");
    }

    #[tokio::test]
    async fn retirement_restores_on_failed_verification_or_mid_claim_revocation() {
        let disk = Disk::new();
        let store = disk.open();
        store.enable_janet().unwrap();
        let g = scope(&store, "demo");
        let draft = store.module_save(&g, "demo", "keep", 0).await.unwrap();
        let path = draft.path.clone();
        assert_eq!(
            store
                .module_retire(&g, "demo", draft.revision, move || {
                    assert!(!Path::new(&path).exists());
                    false
                })
                .await,
            Err(ModuleError::Conflict)
        );
        // Restoring the original inode may change ctime; take a fresh revision.
        let restored = store.module_read(&g, "demo").await.unwrap().unwrap();
        assert_eq!(restored.source, draft.source);
        let revoke = g.clone();
        assert_eq!(
            store
                .module_retire(&g, "demo", restored.revision, move || {
                    revoke.retire();
                    true
                })
                .await,
            Err(ModuleError::Stale)
        );
        assert_eq!(fs::read_to_string(draft.path).unwrap(), "keep");
    }

    #[tokio::test]
    async fn claim_restores_a_swapped_file_and_preserves_both_on_recreation() {
        let disk = Disk::new();
        let store = disk.open();
        store.enable_janet().unwrap();
        let g = scope(&store, "demo");
        let a = store.module_save(&g, "demo", "original", 0).await.unwrap();
        let b = store.module_save(&g, "edit", "edit", 0).await.unwrap();
        store
            .module_io(&g, false, move |w| {
                let file = "demo.janet";
                let old = w.expected(file, a.revision)?;
                fs::rename(&b.path, &a.path)?;
                assert_eq!(w.claim(file, old, || Ok(())), Err(ModuleError::Conflict));
                let edited = snapshot(&w.dir, file)?.unwrap();
                assert_eq!(edited.source, "edit");
                let result = w.claim(file, edited, || {
                    fs::write(w.path.join("another"), "pending")?;
                    fs::write(&a.path, "recreated")?;
                    w.rename("another", file)
                });
                assert_eq!(result, Err(ModuleError::Store));
                assert_eq!(fs::read_to_string(&a.path)?, "recreated");
                let recovery = fs::read_dir(&w.path)?
                    .flatten()
                    .find(|e| {
                        e.file_name()
                            .to_string_lossy()
                            .starts_with(".recover-demo.janet-")
                    })
                    .unwrap();
                assert_eq!(fs::read_to_string(recovery.path())?, "edit");
                Ok(())
            })
            .await
            .unwrap()
            .unwrap();
    }
}
