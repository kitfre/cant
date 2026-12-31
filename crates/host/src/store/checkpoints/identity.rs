//! Host-only authentication and live revocation. No persisted value grants a lease.
use super::{Fault, Result};
use crate::store::StoreOp;
use ring::{
    hmac,
    rand::{SecureRandom, SystemRandom},
};
use rusqlite::{params, Connection, OptionalExtension};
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

pub(in crate::store) struct Seal {
    key: hmac::Key,
}

fn owned_file(meta: &fs::Metadata) -> bool {
    meta.is_file() && meta.uid() == rustix::process::geteuid().as_raw() && meta.nlink() == 1
}

fn private_key(meta: &fs::Metadata) -> bool {
    owned_file(meta) && matches!(meta.mode() & 0o7777, 0o400 | 0o600) && meta.len() == 32
}

pub(super) const STORE_FILES: [&str; 10] = [
    "cant.db",
    "cant.db-wal",
    "cant.db-shm",
    "cant.db-journal",
    "cant.db.lock",
    "janet.key",
    "local.db",
    "local.db-wal",
    "local.db-shm",
    "local.db-journal",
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
    match fs::symlink_metadata(dir.join("checkpoints")) {
        Ok(m)
            if m.is_dir()
                && m.uid() == rustix::process::geteuid().as_raw()
                && m.mode() & 0o7777 == 0o700 => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        _ => return Err(Fault::Private),
    }
    Ok(())
}

pub(in crate::store) const SEAL_KEY_ENV: &str = "CANT_SEAL_KEY";

pub(in crate::store) fn parse_seal_key_hex(raw: &str) -> Result<[u8; 32]> {
    if raw.len() != 64 || !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Fault::Invalid);
    }
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&raw[2 * i..2 * i + 2], 16).map_err(|_| Fault::Invalid)?;
    }
    Ok(out)
}

fn parse_env_seal_key(raw: Option<std::ffi::OsString>) -> Result<Option<[u8; 32]>> {
    let Some(os) = raw else {
        return Ok(None);
    };
    let s = os.to_str().ok_or(Fault::Invalid)?;
    parse_seal_key_hex(s).map(Some)
}

pub(super) fn validate_env_seal_key() -> std::result::Result<(), String> {
    parse_env_seal_key(std::env::var_os(SEAL_KEY_ENV))
        .map(|_| ())
        .map_err(|_| format!("{SEAL_KEY_ENV} must be exactly 64 hex characters"))
}

impl Seal {
    /// Construct a `Seal` directly from injected 32-byte key material (for env/secret-manager
    /// deployments or tests without a host-local `janet.key` file).
    pub(in crate::store) fn from_key_bytes(bytes: &[u8; 32]) -> Result<Self> {
        Ok(Self {
            key: hmac::Key::new(hmac::HMAC_SHA256, bytes),
        })
    }

    /// Read-only open of an existing seal key (`CANT_SEAL_KEY` if set, otherwise private
    /// `janet.key`) without ever creating one. Fails closed if `CANT_SEAL_KEY` is malformed.
    pub(in crate::store) fn try_open_existing(dir: &Path) -> Option<Self> {
        Self::try_open_existing_with_env(dir, std::env::var_os(SEAL_KEY_ENV))
    }

    fn try_open_existing_with_env(dir: &Path, env_val: Option<std::ffi::OsString>) -> Option<Self> {
        check_files(dir, false).ok()?;
        match parse_env_seal_key(env_val) {
            Ok(Some(bytes)) => return Self::from_key_bytes(&bytes).ok(),
            Err(_) => return None,
            Ok(None) => {}
        }
        let path = dir.join("janet.key");
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)
            .ok()?;
        let meta = file.metadata().ok()?;
        if !private_key(&meta) {
            return None;
        }
        let mut bytes = [0u8; 32];
        file.read_exact(&mut bytes).ok()?;
        Some(Self {
            key: hmac::Key::new(hmac::HMAC_SHA256, &bytes),
        })
    }

    pub(super) fn open(dir: &Path, db: &Connection) -> Result<Self> {
        Self::open_with_env(dir, db, std::env::var_os(SEAL_KEY_ENV))
    }

    fn open_with_env(
        dir: &Path,
        db: &Connection,
        env_val: Option<std::ffi::OsString>,
    ) -> Result<Self> {
        check_files(dir, true)?;
        if let Some(bytes) = parse_env_seal_key(env_val)? {
            return Self::from_key_bytes(&bytes);
        }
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
                if db.query_row("SELECT EXISTS(SELECT 1 FROM repl_checkpoints)", [], |r| {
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
        })
    }

    fn sign_stream(&self, domain: &[u8], encoded: &[u8], parts: &[&[u8]]) -> hmac::Tag {
        let mut ctx = hmac::Context::with_key(&self.key);
        ctx.update(domain);
        ctx.update(&(encoded.len() as u64).to_be_bytes());
        ctx.update(encoded);
        for part in parts {
            ctx.update(&(part.len() as u64).to_be_bytes());
            for chunk in part.chunks(64 * 1024) {
                ctx.update(chunk);
            }
        }
        ctx.sign()
    }

    fn verify_or_sign(
        &self,
        domain: &[u8],
        fields: impl Serialize,
        parts: &[&[u8]],
        stored: Option<&[u8]>,
    ) -> Result<[u8; 32]> {
        let encoded = serde_json::to_vec(&fields).map_err(|_| Fault::Invalid)?;
        let computed = self.sign_stream(domain, &encoded, parts);
        if let Some(tag) = stored {
            if tag.len() != 32 {
                return Err(Fault::Invalid);
            }
            let mut diff = 0u8;
            for (&a, &b) in computed.as_ref().iter().zip(tag.iter()) {
                diff |= a ^ b;
            }
            if std::hint::black_box(diff) == 0 {
                return tag.try_into().map_err(|_| Fault::Invalid);
            }
            return Err(Fault::Invalid);
        }
        Ok(computed.as_ref().try_into().expect("HMAC-SHA256 tag"))
    }

    /// Streaming v4 MAC covering metadata fields and payload slices without
    /// coupling authenticity to the host executable hash.
    pub(super) fn authenticate(
        &self,
        fields: impl Serialize,
        parts: [&[u8]; 3],
        stored: Option<&[u8]>,
    ) -> Result<[u8; 32]> {
        self.verify_or_sign(b"cant/repl/checkpoint/v4\0", fields, &parts, stored)
    }

    /// Streaming MAC authenticating a `phase='evicted'` tombstone so an
    /// unauthenticated DB edit cannot forge `'evicted'` to bypass a `'flight'` fence.
    pub(in crate::store) fn authenticate_evicted(
        &self,
        fields: impl Serialize,
        stored: Option<&[u8]>,
    ) -> Result<[u8; 32]> {
        self.verify_or_sign(b"cant/repl/evicted/v2\0", fields, &[], stored)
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
             AND CASE WHEN ?3 IS NULL THEN NOT EXISTS(SELECT 1 FROM local.pool_bindings WHERE session_id=?5)
              ELSE EXISTS(SELECT 1 FROM local.pool_bindings b JOIN local.pool_slots s ON b.slot_id=s.slot_id
                          WHERE b.session_id=?1 AND b.slot_id=?3 AND b.generation=?4 AND s.version=?4
                            AND json_extract(s.record_json,'$.state.kind')='leased'
                            AND json_extract(s.record_json,'$.state.owner.kind')='session'
                            AND json_extract(s.record_json,'$.state.owner.session_id')=?1) END",
            params![self.owner, self.partition.channel(), self.slot(), self.version(), self.owner.as_ref().unwrap_or(&self.sid), self.sid], |r| r.get(0))?)
    }
}

struct Epoch {
    // Protect an idle cursor from GC between launches. Never authorizes a call.
    parked: std::sync::atomic::AtomicBool,
    language: String,
    scope: Scope,
    revoked: CancellationToken,
    alias: Option<CancellationToken>,
}

impl Epoch {
    fn parked(&self) -> bool {
        self.parked.load(std::sync::atomic::Ordering::Acquire) && !self.revoked.is_cancelled()
    }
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
    pub(crate) fn set_parked(&self, parked: bool) {
        self.0
            .parked
            .store(parked, std::sync::atomic::Ordering::Release);
    }
    pub(crate) fn parked(&self) -> bool {
        self.0.parked()
    }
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
    // A parked workspace may outlive the driver launch, but never the lease,
    // room or session. This token alone never authorizes a REPL request.
    pub(crate) fn authority_revoked(&self) -> &CancellationToken {
        &self.0.revoked
    }
    pub(crate) fn language(&self) -> &str {
        &self.0.language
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

    /// Resolve only inside a guarded transaction. The nonce survives runner
    /// retirement and is shared across languages, directories and lease versions
    /// for this admission. Only an explicit request to create may mint one.
    pub(super) fn directory_id(&self, tx: &Connection, create: bool) -> Result<Option<String>> {
        let s = self.scope();
        let admission = serde_json::to_string(&(&s.sid, &s.owner, s.partition.channel(), s.slot()))
            .map_err(|_| Fault::Invalid)?;
        let key = format!("admission:{admission}");
        let nonce = match tx
            .query_row("SELECT value FROM meta WHERE key=?1", [&key], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
        {
            Some(nonce) => nonce,
            None if !create => return Ok(None),
            None => tx.query_row(
                "INSERT INTO meta(key,value) VALUES (?1,hex(randomblob(16))) RETURNING value",
                [&key],
                |r| r.get(0),
            )?,
        };
        if nonce.len() != 32 || !nonce.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Fault::Invalid);
        }
        let identity = serde_json::to_vec(&("cant/directory/v1", self.language(), s, nonce))
            .map_err(|_| Fault::Invalid)?;
        Ok(Some(format!("{:x}", Sha256::digest(identity))))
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

/// Project the admission key onto the same columns as the checkpoint predicate.
/// Forgetting a grant makes its old directory unreachable even after rejoining;
/// the user's files stay intact and a rolled-back revocation changes nothing.
pub(in crate::store) fn revoke_admissions(
    db: &Connection,
    predicate: &'static str,
    args: &[&dyn rusqlite::ToSql],
) -> std::result::Result<(), String> {
    crate::store::revoke_all(
        db,
        &format!(
            "meta WHERE key IN (
                SELECT key FROM (
                    SELECT key, admission ->> 0 AS sid, admission ->> 1 AS owner,
                           admission ->> 2 AS home, admission ->> 3 AS slot
                    FROM (SELECT key, substr(key, length('admission:') + 1) AS admission
                          FROM meta WHERE key GLOB 'admission:*')
                ) WHERE {predicate}
            )"
        ),
        args,
    )
}

#[derive(Default)]
pub(crate) struct Registry {
    pub(in crate::store) seal: OnceLock<Seal>,
    scopes: Mutex<Vec<Weak<Epoch>>>,
}

impl Registry {
    pub(in crate::store) fn seal(&self) -> Option<&Seal> {
        self.seal.get()
    }

    pub(in crate::store) fn has_live_scope_for(
        &self,
        language: &str,
        sid: &str,
        cwd: &str,
        home: Option<&str>,
    ) -> bool {
        let entries = self.scopes.lock().unwrap();
        entries.iter().filter_map(Weak::upgrade).any(|entry| {
            (!entry.expired() || entry.parked())
                && entry.language == language
                && entry.scope.sid == sid
                && entry.scope.cwd == cwd
                && entry.scope.partition.channel() == home
        })
    }
    pub(crate) fn capture(
        &self,
        language: &str,
        scope: Scope,
        revoked: CancellationToken,
        alias: Option<CancellationToken>,
    ) -> Result<ScopeGuard> {
        if language.parse::<crate::config::GuestId>().is_err()
            || [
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
                && old.language == language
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
            parked: false.into(),
            language: language.to_owned(),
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
            // Deferred cwd changes keep the old launch valid until its turn ends.
            // RotateSession is the commit boundary for that case, including a
            // parked runner not yet reclaimed by the current launch.
            StoreOp::SetSessionCwd {
                session_id,
                cwd,
                deferred: false,
                ..
            }
            | StoreOp::RotateSession {
                session_id, cwd, ..
            } => self.revoke(|s| s.owner.as_ref() == Some(session_id) && s.cwd != *cwd),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seal_authenticates_key_fields_and_parts_without_host_executable() {
        let primary = Seal::from_key_bytes(&[7; 32]).unwrap();
        let other_key = Seal::from_key_bytes(&[8; 32]).unwrap();
        let fields = ("/workspace/demo", [0u8; 16], 2u64, "clean", 1u64);
        let parts: [&[u8]; 3] = [b"header", b"names", b"body"];
        let tag = primary.authenticate(fields, parts, None).unwrap();
        assert_eq!(
            primary.authenticate(fields, parts, Some(&tag)).unwrap(),
            tag
        );
        assert!(other_key.authenticate(fields, parts, Some(&tag)).is_err());
        let mut forged = tag;
        forged[0] ^= 1;
        assert!(primary.authenticate(fields, parts, Some(&forged)).is_err());
        let mut changed = fields;
        changed.2 += 1;
        assert!(primary.authenticate(changed, parts, Some(&tag)).is_err());
        for i in 0..3 {
            let mut damaged = parts;
            damaged[i] = b"changed";
            assert!(primary.authenticate(fields, damaged, Some(&tag)).is_err());
        }
    }

    #[test]
    fn env_seal_key_parses_authenticates_and_fails_closed() {
        use std::ffi::OsString;
        use std::os::unix::fs::PermissionsExt;

        let valid_hex = "0123456789abcdef".repeat(4);
        let parsed = parse_seal_key_hex(&valid_hex).unwrap();
        assert_eq!(parsed[0], 0x01);
        assert_eq!(parsed[31], 0xef);
        for bad in ["", "0123", &"z".repeat(64), &format!(" {valid_hex}")] {
            assert!(parse_seal_key_hex(bad).is_err(), "expected err for {bad:?}");
        }

        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().canonicalize().unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        let db_path = dir.join("cant.db");
        let db = Connection::open(&db_path).unwrap();
        db.execute_batch("CREATE TABLE repl_checkpoints (id INTEGER PRIMARY KEY);")
            .unwrap();
        fs::set_permissions(&db_path, fs::Permissions::from_mode(0o600)).unwrap();

        // Valid CANT_SEAL_KEY opens without creating janet.key on disk.
        let seal_a = Seal::open_with_env(&dir, &db, Some(OsString::from(&valid_hex))).unwrap();
        assert!(!dir.join("janet.key").exists());
        let seal_b =
            Seal::try_open_existing_with_env(&dir, Some(OsString::from(&valid_hex))).unwrap();
        let tag = seal_a
            .authenticate(
                "probe",
                [b"hdr".as_slice(), b"res".as_slice(), b"body".as_slice()],
                None,
            )
            .unwrap();
        assert_eq!(
            seal_b
                .authenticate(
                    "probe",
                    [b"hdr".as_slice(), b"res".as_slice(), b"body".as_slice()],
                    Some(&tag)
                )
                .unwrap(),
            tag
        );

        // Even if janet.key exists on disk, malformed CANT_SEAL_KEY must fail closed.
        let key_path = dir.join("janet.key");
        fs::write(&key_path, [0x42u8; 32]).unwrap();
        fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(Seal::open_with_env(&dir, &db, Some(OsString::from("not-hex"))).is_err());
        assert!(Seal::try_open_existing_with_env(&dir, Some(OsString::from("not-hex"))).is_none());
        // Unset CANT_SEAL_KEY falls back to janet.key.
        assert!(Seal::open_with_env(&dir, &db, None).is_ok());
        assert!(Seal::try_open_existing_with_env(&dir, None).is_some());
    }
}
