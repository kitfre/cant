//! Host-only authentication and live revocation. No persisted value grants a lease.
use super::{Fault, Result};
use crate::store::StoreOp;
use ring::{
    hmac,
    rand::{SecureRandom, SystemRandom},
};
use rusqlite::{params, Connection};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    sync::{Arc, Mutex, OnceLock, Weak},
};
use tokio_util::sync::CancellationToken;

pub(super) struct Seal {
    key: hmac::Key,
    host: [u8; 32],
}

fn owned_file(meta: &fs::Metadata) -> bool {
    meta.is_file() && meta.uid() == rustix::process::geteuid().as_raw() && meta.nlink() == 1
}

fn private_key(meta: &fs::Metadata) -> bool {
    owned_file(meta) && matches!(meta.mode() & 0o7777, 0o400 | 0o600) && meta.len() == 32
}

pub(super) const STORE_FILES: [&str; 6] = [
    "cant.db",
    "cant.db-wal",
    "cant.db-shm",
    "cant.db-journal",
    "cant.db.lock",
    "janet.key",
];

// Binding also creates missing ancestors and opens/chmods the sibling lock.
// Check physical parents, not just spelling: a directory may alias the root.
pub(super) fn check_socket(dir: &Path, socket: &Path, lock: &Path) -> Result<()> {
    let root = fs::metadata(dir)?;
    for path in socket.ancestors().chain([lock]) {
        // mkdir(new) can make new/../rpc.lock resolve to an existing symlink.
        if path.ends_with("..") && !path.is_dir() {
            return Err(Fault::Private);
        }
        if path
            .file_name()
            .is_some_and(|name| STORE_FILES.iter().any(|file| name == *file))
        {
            let parent = fs::metadata(path.parent().ok_or(Fault::Private)?)?;
            if (parent.dev(), parent.ino()) == (root.dev(), root.ino()) {
                return Err(Fault::Private);
            }
        }
    }
    match fs::symlink_metadata(lock) {
        Ok(meta) if owned_file(&meta) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        _ => Err(Fault::Private),
    }
}

// Check before the lock or SQLite can create, chmod or follow any store file.
// The live seal repeats these checks and verifies the opened key descriptor.
pub(super) fn check_files(dir: &Path, require_db: bool) -> Result<()> {
    let meta = fs::symlink_metadata(dir)?;
    if !meta.is_dir()
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.mode() & 0o7777 != 0o700
        || dir.canonicalize()? != dir
    {
        return Err(Fault::Private);
    }
    // SQLite may inherit a permissive umask. The directory protects its
    // contents only if files have no other names outside it.
    for name in STORE_FILES {
        let required = require_db && name == "cant.db";
        match fs::symlink_metadata(dir.join(name)) {
            Ok(m) if name == "janet.key" && private_key(&m) => (),
            Ok(m) if name != "janet.key" && owned_file(&m) && m.mode() & 0o600 == 0o600 => (),
            Err(e) if !required && e.kind() == io::ErrorKind::NotFound => (),
            _ => return Err(Fault::Private),
        }
    }
    Ok(())
}

impl Seal {
    pub(super) fn open(dir: &Path, db: &Connection) -> Result<Self> {
        check_files(dir, true)?;
        static HOST: OnceLock<Option<[u8; 32]>> = OnceLock::new();
        let host = HOST
            .get_or_init(|| {
                let mut digest = Sha256::new();
                io::copy(&mut File::open("/proc/self/exe").ok()?, &mut digest).ok()?;
                Some(digest.finalize().into())
            })
            .ok_or(Fault::Private)?;
        let path = dir.join("janet.key");
        let mut bytes = [0; 32];
        match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)
        {
            Ok(mut file) => {
                let meta = file.metadata()?;
                if !private_key(&meta) {
                    return Err(Fault::Private);
                }
                file.read_exact(&mut bytes)?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if db.query_row("SELECT EXISTS(SELECT 1 FROM janet_checkpoints)", [], |r| {
                    r.get::<_, bool>(0)
                })? {
                    return Err(Fault::Private);
                }
                SystemRandom::new()
                    .fill(&mut bytes)
                    .map_err(|_| Fault::Private)?;
                let mut file = OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .mode(0o600)
                    .open(path)?;
                file.write_all(&bytes)?;
                file.sync_all()?;
                File::open(dir)?.sync_all()?;
            }
            Err(_) => return Err(Fault::Private),
        }
        Ok(Self {
            key: hmac::Key::new(hmac::HMAC_SHA256, &bytes),
            host,
        })
    }

    pub(super) fn authenticate(
        &self,
        fields: impl Serialize,
        parts: [&[u8]; 3],
        stored: Option<&[u8]>,
    ) -> Result<[u8; 32]> {
        let encoded = serde_json::to_vec(&fields).map_err(|_| Fault::Invalid)?;
        let mut msg = b"cant/janet/checkpoint/v2\0".to_vec();
        msg.extend_from_slice(&self.host);
        for part in [encoded.as_slice()].into_iter().chain(parts) {
            msg.extend_from_slice(&(part.len() as u64).to_be_bytes());
            msg.extend_from_slice(part);
        }
        let tag = match stored {
            Some(tag) => {
                hmac::verify(&self.key, &msg, tag).map_err(|_| Fault::Invalid)?;
                return tag.try_into().map_err(|_| Fault::Invalid);
            }
            None => hmac::sign(&self.key, &msg),
        };
        Ok(tag.as_ref().try_into().expect("HMAC-SHA256 tag"))
    }
}

// Route epochs authorize admission, but never identify an image across restart.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub(crate) enum Partition {
    Unbound,
    Channel(String),
}

impl Partition {
    pub(crate) fn channel(&self) -> Option<&str> {
        match self {
            Self::Unbound => None,
            Self::Channel(id) => Some(id),
        }
    }
}

#[derive(PartialEq, Serialize)]
pub(crate) struct Scope {
    pub(crate) sid: String,
    pub(crate) cwd: String,
    pub(crate) owner: Option<String>,
    pub(crate) partition: Partition,
    pub(crate) lease: Option<(String, u64)>,
}

impl Scope {
    pub(super) fn slot(&self) -> Option<&str> {
        self.lease.as_ref().map(|x| x.0.as_str())
    }
    pub(super) fn version(&self) -> Option<u64> {
        self.lease.as_ref().map(|x| x.1)
    }

    // pool_bindings is historical provenance: it alone does not establish a live grant.
    pub(super) fn current(&self, db: &Connection) -> Result<bool> {
        Ok(db.query_row(
            "SELECT CASE WHEN ?1 IS NULL THEN NOT EXISTS(SELECT 1 FROM sessions WHERE id=?6)
              ELSE EXISTS(SELECT 1 FROM sessions WHERE id=?1 AND channel_id IS ?2 AND left_room=0
                          AND (?2 IS NOT NULL OR parent_session_id IS NULL)) END
             AND (?2 IS NULL OR EXISTS(SELECT 1 FROM channels WHERE id=?2 AND closed=0 AND archived_at IS NULL
                  AND (?1 IS NULL OR ?1 IN (SELECT value FROM json_each(members_json)))
                  AND ((kind='room' AND private=0) OR ?6 IN (SELECT value FROM json_each(members_json)))))
             AND CASE WHEN ?3 IS NULL THEN NOT EXISTS(SELECT 1 FROM pool_bindings WHERE session_id=?5)
              ELSE EXISTS(SELECT 1 FROM pool_bindings b JOIN pool_slots s ON b.slot_id=s.slot_id
                          WHERE b.session_id=?1 AND b.slot_id=?3 AND b.generation=?4 AND s.version=?4
                            AND json_extract(s.record_json,'$.state.kind')='leased'
                            AND json_extract(s.record_json,'$.state.owner.kind')='session'
                            AND json_extract(s.record_json,'$.state.owner.session_id')=?1) END",
            params![self.owner, self.partition.channel(), self.slot(), self.version(), self.owner.as_ref().unwrap_or(&self.sid), self.sid], |r| r.get(0))?)
    }
}

struct Epoch {
    scope: Scope,
    revoked: CancellationToken,
    alias: Option<CancellationToken>,
}

impl Epoch {
    fn expired(&self) -> bool {
        self.revoked.is_cancelled()
            || self
                .alias
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }
}

#[derive(Clone)]
pub(crate) struct ScopeGuard(Arc<Epoch>);

impl ScopeGuard {
    pub(crate) fn same_epoch(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
    pub(crate) fn is_revoked(&self) -> bool {
        self.0.expired()
    }
    pub(crate) async fn revoked(&self) {
        if let Some(alias) = &self.0.alias {
            tokio::select! {
                _ = self.0.revoked.cancelled() => (),
                _ = alias.cancelled() => (),
            }
        } else {
            self.0.revoked.cancelled().await
        }
    }
    pub(crate) fn sid(&self) -> &str {
        &self.0.scope.sid
    }
    pub(crate) fn partition(&self) -> &Partition {
        &self.0.scope.partition
    }
    pub(crate) fn is_managed(&self) -> bool {
        self.0.scope.owner.is_some()
    }
    pub(crate) fn scope(&self) -> &Scope {
        &self.0.scope
    }
    pub(super) fn retire(&self) {
        self.0.revoked.cancel();
    }

    pub(super) fn transaction<T>(
        &self,
        db: &mut Connection,
        operation: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let tx = db.transaction()?;
        if self.is_revoked() || !self.scope().current(&tx)? {
            return Err(Fault::Stale);
        }
        let value = operation(&tx)?;
        // A writer can detach independently of the actor while SQLite waits.
        if self.is_revoked() {
            return Err(Fault::Stale);
        }
        tx.commit()?;
        Ok(value)
    }
}

#[derive(Default)]
pub(crate) struct Registry {
    pub(super) seal: OnceLock<Seal>,
    scopes: Mutex<Vec<Weak<Epoch>>>,
}

impl Registry {
    pub(crate) fn capture(
        &self,
        scope: Scope,
        revoked: CancellationToken,
        alias: Option<CancellationToken>,
    ) -> Result<ScopeGuard> {
        if [
            scope.owner.as_deref(),
            scope.partition.channel(),
            scope.slot(),
        ]
        .into_iter()
        .flatten()
        .any(|id| id.is_empty() || id.len() > 512)
        {
            return Err(Fault::Invalid);
        }
        if self.seal.get().is_none()
            || revoked.is_cancelled()
            || alias.as_ref().is_some_and(CancellationToken::is_cancelled)
        {
            return Err(Fault::Stale);
        }
        let mut entries = self.scopes.lock().unwrap();
        entries.retain(|w| w.strong_count() != 0);
        for old in entries.iter().filter_map(Weak::upgrade) {
            if !old.expired()
                && old.scope.sid == scope.sid
                && old.scope.cwd == scope.cwd
                && old.scope.partition == scope.partition
            {
                return if old.scope == scope {
                    Ok(ScopeGuard(old))
                } else {
                    Err(Fault::Stale)
                };
            }
        }
        let epoch = Arc::new(Epoch {
            scope,
            revoked,
            alias,
        });
        entries.push(Arc::downgrade(&epoch));
        Ok(ScopeGuard(epoch))
    }

    // Store actor only, after commit and BEFORE ack/next command. Never take workspace locks
    // or notify while holding the registry mutex. Also fences a queued Empty -> first insert.
    fn revoke(&self, matches: impl Fn(&Scope) -> bool) {
        let live: Vec<_> = self
            .scopes
            .lock()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        for entry in live {
            if matches(&entry.scope) {
                entry.revoked.cancel();
            }
        }
    }
    pub(in crate::store) fn revoke_slot(&self, id: &str) {
        self.revoke(|s| s.slot() == Some(id));
    }
    pub(in crate::store) fn revoke_owner(&self, id: &str) {
        self.revoke(|s| s.owner.as_deref() == Some(id));
    }
    pub(in crate::store) fn revoke_home(&self, id: &str) {
        self.revoke(|s| s.partition.channel() == Some(id));
    }
    pub(in crate::store) fn revoke_all(&self) {
        self.revoke(|_| true);
    }
    pub(in crate::store) fn prune(&self, db: &Connection) {
        self.revoke(|s| !s.current(db).unwrap_or(false));
    }
    pub(in crate::store) fn committed(&self, db: &Connection, op: &StoreOp) {
        match op {
            StoreOp::Atomic(ops) => {
                for op in ops {
                    self.committed(db, op);
                }
            }
            StoreOp::DeleteSession(id) | StoreOp::StopSession(id) => self.revoke_owner(id),
            StoreOp::RevokePeer { session_id, .. } => self.revoke(|s| {
                s.owner.as_ref() == Some(session_id) && !s.current(db).unwrap_or(false)
            }),
            StoreOp::UpsertChannel(row) if row.closed => self.revoke_home(&row.id),
            StoreOp::ChangeChannelRoute(row) | StoreOp::PrivatizeChannel(row) => {
                self.revoke_home(&row.id)
            }
            StoreOp::LeaveRoom(row, sid) => self.revoke(|s| {
                s.partition.channel() == Some(&row.id)
                    && (row.protected() || s.owner.as_ref() == Some(sid))
            }),
            StoreOp::SetChannelWorkspaces { channel_id, .. }
            | StoreOp::SetChannelArchived { channel_id, .. } => self.revoke_home(channel_id),
            _ => (),
        }
    }
}
