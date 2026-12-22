//! A single authenticated checkpoint per Janet workspace. Only a committed Clean
//! row is restorable; neither cancellation nor a failed save resurrects old bytes.
mod identity;
#[cfg(test)]
mod tests;
use super::{BlobStore, PersistenceConfig, StateStore, StoreCmd, StoreOp};
use cant_protocol::runner::{
    janet::{Frontier, Offer, MAX_BODY},
    RunnerUsage,
};
use identity::Seal;
pub(crate) use identity::{Partition, Registry, Scope, ScopeGuard};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};
use serde::{Deserialize, Serialize};
use std::path::Path;
use tokio::sync::oneshot;

pub(crate) const MAX_RESERVATIONS: usize = 512 * 1024;
// Fixed per-row overhead outside the payload quota: a ≤512 byte counters header,
// 16 byte incarnation, 32 byte tag, ≤6144 bytes for cwd + four identities,
// plus SQLite counters, phase and index bookkeeping.
const MAX_HEADER: usize = 512;
const MAX_ROWS: usize = 1024;
const MAX_BYTES: u64 = 256 << 20;

type Result<T> = std::result::Result<T, Fault>;
#[derive(Debug, thiserror::Error)]
pub(crate) enum Fault {
    #[error("Janet checkpoints require a private persistent store and host key")]
    Private,
    #[error("Janet checkpoint store unavailable")]
    Store,
    #[error("Janet workspace scope or revision changed")]
    Stale,
    #[error("Invalid or incompatible Janet checkpoint")]
    Invalid,
    #[error("Janet checkpoint row limit reached")]
    Full,
}
impl From<rusqlite::Error> for Fault {
    fn from(_: rusqlite::Error) -> Self {
        Self::Store
    }
}
impl From<std::io::Error> for Fault {
    fn from(_: std::io::Error) -> Self {
        Self::Private
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Reason {
    #[error("Previous Janet execution did not commit a checkpoint")]
    InFlight,
    #[error("Last Janet state was not durable")]
    Unavailable,
    #[error("Invalid or incompatible Janet checkpoint")]
    Invalid,
}

pub(crate) struct ResumeMeta {
    pub(crate) generation: u64,
    pub(crate) usage: Option<RunnerUsage>,
    pub(crate) reservations: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    frontier: Frontier,
    generation: u64,
    usage: Option<RunnerUsage>,
}

pub(crate) struct Verified(Frontier, ResumeMeta, Vec<u8>);
impl Verified {
    pub(crate) fn into_parts(self) -> (Frontier, ResumeMeta, Vec<u8>) {
        (self.0, self.1, self.2)
    }
}

pub(crate) enum Load {
    Empty(Cursor),
    Clean(Cursor, Verified),
    Lost(Reason),
}
pub(crate) enum Save {
    Image {
        offer: Offer,
        frontier: Frontier,
        meta: ResumeMeta,
        body: Vec<u8>,
    },
    Unavailable,
}
pub(crate) enum Outcome {
    Clean(Cursor),
    LiveOnly {
        cursor: Cursor,
        quota: Option<(u64, u64)>,
    },
}

#[derive(Clone)]
pub(crate) struct Cursor {
    guard: ScopeGuard,
    offer: Offer,
    epoch: [u8; 16],
    revision: u64,
    phase: &'static str,
    attempt: u64,
    tag: [u8; 32],
}

pub(crate) struct Flight(Cursor);

// Validate both reads and CAS in the same transaction as the actual access.
// typeof and octet_length on bare columns use SQLite record metadata, even for
// TEXT containing embedded NULs. SQLite 3.43+ (workspace uses bundled SQLite).
fn shape(tx: &Transaction<'_>, s: &Scope) -> Result<Option<bool>> {
    Ok(tx.query_row(
        "SELECT CASE
            WHEN typeof(owner) NOT IN ('text','null') OR typeof(home) NOT IN ('text','null')
              OR typeof(slot) NOT IN ('text','null') OR typeof(lease) NOT IN ('integer','null')
              OR typeof(phase)!='text' OR typeof(revision)!='integer' OR typeof(attempt)!='integer'
              OR typeof(epoch)!='blob' OR typeof(tag)!='blob' OR typeof(header)!='blob'
              OR typeof(reservations)!='blob' OR typeof(body)!='blob' THEN 0
            WHEN octet_length(owner)>512 OR octet_length(home)>512 OR octet_length(slot)>512
              OR octet_length(phase)>11 OR octet_length(epoch)!=16 OR octet_length(tag)!=32
              OR octet_length(header)>?3 OR octet_length(reservations)>?4 OR octet_length(body)>?5 THEN 0
            ELSE 1 END FROM janet_checkpoints WHERE sid=?1 AND cwd=?2 AND home IS ?6",
        params![s.sid, s.cwd, MAX_HEADER, MAX_RESERVATIONS, MAX_BODY, s.partition.channel()], |r| r.get(0),
    ).optional()?)
}

impl Cursor {
    fn auth(&self, seal: &Seal, parts: [&[u8]; 3], tag: Option<&[u8]>) -> Result<[u8; 32]> {
        seal.authenticate(
            (
                self.guard.scope(),
                self.offer,
                self.epoch,
                self.revision,
                self.phase,
                self.attempt,
            ),
            parts,
            tag,
        )
    }

    // Only a first begin can insert. Every transition after that, including
    // finish, must still own the previous incarnation, revision, phase, attempt and tag.
    fn advance(
        mut self,
        tx: &Transaction<'_>,
        seal: &Seal,
        phase: &'static str,
        parts: [&[u8]; 3],
    ) -> Result<Self> {
        let (revision, previous, tag, attempt) =
            (self.revision, self.phase, self.tag, self.attempt);
        if phase == "flight" {
            self.attempt = attempt.checked_add(1).ok_or(Fault::Invalid)?;
        }
        self.revision = self.revision.checked_add(1).ok_or(Fault::Invalid)?;
        self.phase = phase;
        self.tag = self.auth(seal, parts, None)?;
        let s = self.guard.scope();
        let [header, names, body] = parts;
        let count = if revision == 0 {
            if tx.query_row("SELECT count(*) FROM janet_checkpoints", [], |r| {
                r.get::<_, usize>(0)
            })? >= MAX_ROWS
            {
                return Err(Fault::Full);
            }
            tx.execute("INSERT INTO janet_checkpoints
                (sid,cwd,owner,home,slot,lease,epoch,revision,phase,attempt,header,reservations,body,tag)
                VALUES (?1,?2,?3,?4,?5,?6,?7,1,'flight',?8,x'',x'',x'',?9) ON CONFLICT DO NOTHING",
                params![s.sid, s.cwd, s.owner, s.partition.channel(), s.slot(), s.version(), self.epoch, self.attempt, self.tag])?
        } else {
            if !matches!(shape(tx, s)?, Some(true)) {
                return Err(Fault::Stale);
            }
            tx.execute("UPDATE janet_checkpoints SET revision=?1,phase=?2,attempt=?3,header=?4,reservations=?5,body=?6,tag=?7
                WHERE sid=?8 AND cwd=?9 AND epoch=?10 AND revision=?11 AND phase=?12 AND tag=?13
                  AND owner IS ?14 AND home IS ?15 AND slot IS ?16 AND lease IS ?17 AND attempt=?18",
                params![self.revision, phase, self.attempt, header, names, body, self.tag,
                    s.sid, s.cwd, self.epoch, revision, previous, tag,
                    s.owner, s.partition.channel(), s.slot(), s.version(), attempt])?
        };
        if count != 1 {
            return Err(Fault::Stale);
        }
        Ok(self)
    }
}

fn valid(frontier: Frontier, attempt: u64) -> bool {
    attempt > 0 && frontier.attempt == attempt && frontier.serial <= i32::MAX as u32
}

fn decode(row: &Row<'_>, mut cursor: Cursor, seal: &Seal) -> Result<Load> {
    if !row.get::<_, bool>(0)? {
        return Err(Fault::Invalid);
    }
    cursor.phase = match row.get_ref(1)?.as_str().map_err(|_| Fault::Invalid)? {
        "flight" => return Ok(Load::Lost(Reason::InFlight)),
        "unavailable" => return Ok(Load::Lost(Reason::Unavailable)),
        "clean" => "clean",
        _ => return Err(Fault::Invalid),
    };
    cursor.epoch = row.get(2)?;
    cursor.revision = row.get(3)?;
    cursor.attempt = row.get(4)?;
    let blob = |i| row.get_ref(i)?.as_blob().map_err(|_| Fault::Invalid);
    let (header, reservations, body, tag) = (blob(5)?, blob(6)?, blob(7)?, blob(8)?);
    if cursor.revision == 0
        || header.len() > MAX_HEADER
        || reservations.len() > MAX_RESERVATIONS
        || !(1..=MAX_BODY).contains(&body.len())
        || tag.len() != 32
    {
        return Err(Fault::Invalid);
    }
    cursor.tag = cursor.auth(seal, [header, reservations, body], Some(tag))?;
    let Header {
        frontier,
        generation,
        usage,
    } = serde_json::from_slice(header).map_err(|_| Fault::Invalid)?;
    if !valid(frontier, cursor.attempt) || generation == 0 {
        return Err(Fault::Invalid);
    }
    Ok(Load::Clean(
        cursor,
        Verified(
            frontier,
            ResumeMeta {
                generation,
                usage,
                reservations: reservations.to_vec(),
            },
            body.to_vec(),
        ),
    ))
}

type Action = dyn FnOnce(&mut Connection, &Registry, &PersistenceConfig, &BlobStore) + Send;
pub(super) struct Command(Box<Action>);
impl Command {
    pub(super) fn execute(
        self,
        db: &mut Connection,
        registry: &Registry,
        cfg: &PersistenceConfig,
        blobs: &BlobStore,
    ) {
        (self.0)(db, registry, cfg, blobs)
    }
}

impl StateStore {
    /// Metadata only: suitable before stopping an existing daemon. Does not
    /// acquire its lock, open SQLite, or read or create a key.
    pub fn preflight_janet(
        cfg: &PersistenceConfig,
        socket: &Path,
        active_dir: Option<&Path>,
    ) -> std::result::Result<(), String> {
        if !cfg.enabled {
            return Err("Janet requires persistent storage".into());
        }
        if std::env::var_os("CANT_DATA_DIR")
            .is_some_and(|raw| raw.to_str().is_none() || !Path::new(&raw).is_absolute())
        {
            return Err("Janet requires an absolute UTF-8 CANT_DATA_DIR".into());
        }
        let configured = cfg.resolved_data_dir();
        let dir = active_dir
            .or(configured.as_deref())
            .filter(|dir| dir.is_absolute() && dir.to_str().is_some())
            .ok_or("Janet requires an absolute UTF-8 data directory")?;
        identity::check_files(dir, false).map_err(|_| "Janet requires an existing private 0700 data directory with owned, single-link store files and a private key if present")?;
        let socket = crate::daemon::absolute_socket_path(socket)?;
        let lock = crate::daemon::socket_lock_path(&socket);
        identity::check_socket(dir, &socket, &lock)
            .map_err(|_| "Unsafe Janet socket or lock path near persistent storage".into())
    }

    fn janet_command(
        &self,
        action: impl FnOnce(&mut Connection, &Registry, &PersistenceConfig, &BlobStore) + Send + 'static,
    ) -> Result<()> {
        self.tx
            .send(StoreCmd::Janet(Command(Box::new(action))))
            .map_err(|_| Fault::Store)
    }

    // Synchronous startup only. FULL applies to this opted-in connection, including
    // reset/delete transactions, and is preserved by the pool's durability wrapper.
    pub(crate) fn enable_janet(&self) -> Result<()> {
        let dir = self.data_dir.clone().ok_or(Fault::Private)?;
        let (tx, rx) = std::sync::mpsc::channel();
        self.janet_command(move |db, reg, _, _| {
            let result = (|| {
                let seal = Seal::open(&dir, db)?;
                db.pragma_update(None, "synchronous", "FULL")?;
                reg.seal.set(seal).map_err(|_| Fault::Private)
            })();
            let _ = tx.send(result);
        })?;
        rx.recv().map_err(|_| Fault::Store)?
    }

    pub(crate) fn janet_guard(
        &self,
        scope: Scope,
        revoked: tokio_util::sync::CancellationToken,
        alias: Option<tokio_util::sync::CancellationToken>,
    ) -> Result<ScopeGuard> {
        self.janet.capture(scope, revoked, alias)
    }

    async fn checkpoint<T: Send + 'static>(
        &self,
        guard: &ScopeGuard,
        op: impl FnOnce(&Transaction<'_>, &Seal, u64) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let guard = guard.clone();
        let (reply, rx) = oneshot::channel();
        self.janet_command(move |db, reg, cfg, _| {
            let result = guard.transaction(db, |tx| {
                let seal = reg.seal.get().ok_or(Fault::Private)?;
                let cap = match cfg.max_total_bytes() {
                    0 => MAX_BYTES,
                    n => n.min(MAX_BYTES),
                };
                op(tx, seal, cap)
            });
            let _ = reply.send(result);
        })?;
        rx.await.map_err(|_| Fault::Store)?
    }

    pub(crate) async fn load(&self, guard: &ScopeGuard, offer: Offer) -> Result<Load> {
        let captured = guard.clone();
        self.checkpoint(guard, move |tx, seal, _| {
            let cursor = Cursor {
                guard: captured,
                offer,
                epoch: *uuid::Uuid::new_v4().as_bytes(),
                revision: 0,
                phase: "empty",
                attempt: 0,
                tag: [0; 32],
            };
            let s = cursor.guard.scope();
            match shape(tx, s)? {
                None => return Ok(Load::Empty(cursor)),
                Some(false) => return Ok(Load::Lost(Reason::Invalid)),
                Some(true) => (),
            }
            let mut stmt = tx.prepare(
                "SELECT owner IS ?3 AND slot IS ?5 AND lease IS ?6,
                    phase, epoch, revision, attempt, header, reservations, body, tag
                 FROM janet_checkpoints WHERE sid=?1 AND cwd=?2 AND home IS ?4",
            )?;
            let mut rows = stmt.query(params![
                s.sid,
                s.cwd,
                s.owner,
                s.partition.channel(),
                s.slot(),
                s.version()
            ])?;
            let row = rows.next()?.ok_or(Fault::Stale)?;
            Ok(decode(row, cursor, seal).unwrap_or(Load::Lost(Reason::Invalid)))
        })
        .await
    }

    pub(crate) async fn begin(
        &self,
        guard: &ScopeGuard,
        cursor: &Cursor,
        attempt: u64,
    ) -> Result<Flight> {
        if !guard.same_epoch(&cursor.guard) || cursor.attempt.checked_add(1) != Some(attempt) {
            return Err(Fault::Stale);
        }
        let next = cursor.clone();
        self.checkpoint(guard, move |tx, seal, _| {
            next.advance(tx, seal, "flight", [&[]; 3]).map(Flight)
        })
        .await
    }

    pub(crate) async fn finish(
        &self,
        guard: &ScopeGuard,
        Flight(cursor): Flight,
        save: Save,
    ) -> Result<Outcome> {
        if !guard.same_epoch(&cursor.guard) {
            return Err(Fault::Stale);
        }
        self.checkpoint(guard, move |tx, seal, cap| {
            if let Save::Image {
                offer,
                frontier,
                meta,
                body,
            } = save
            {
                if offer != cursor.offer
                    || !valid(frontier, cursor.attempt)
                    || meta.generation == 0
                    || !(1..=MAX_BODY).contains(&body.len())
                {
                    return Err(Fault::Invalid);
                }
                let used: u64 = tx.query_row(
                    // A malformed payload closes the byte budget; never discount it
                    // as NULL, a count of Unicode characters, or a prefix before NUL.
                    "SELECT coalesce(sum(CASE
                         WHEN typeof(reservations)!='blob' OR typeof(body)!='blob' THEN ?1
                         WHEN octet_length(reservations)>?2 OR octet_length(body)>?3 THEN ?1
                         ELSE octet_length(reservations)+octet_length(body) END),0)
                     FROM janet_checkpoints",
                    params![cap, MAX_RESERVATIONS, MAX_BODY],
                    |r| r.get(0),
                )?;
                if meta.reservations.len() <= MAX_RESERVATIONS
                    && (body.len() + meta.reservations.len()) as u64 <= cap.saturating_sub(used)
                {
                    let header = serde_json::to_vec(&Header {
                        frontier,
                        generation: meta.generation,
                        usage: meta.usage,
                    })
                    .map_err(|_| Fault::Invalid)?;
                    if header.len() > MAX_HEADER {
                        return Err(Fault::Invalid);
                    }
                    return cursor
                        .advance(tx, seal, "clean", [&header, &meta.reservations, &body])
                        .map(Outcome::Clean);
                }
                let attempted = used.saturating_add((body.len() + meta.reservations.len()) as u64);
                return cursor
                    .advance(tx, seal, "unavailable", [&[]; 3])
                    .map(|cursor| Outcome::LiveOnly {
                        cursor,
                        quota: Some((attempted, cap)),
                    });
            }
            cursor
                .advance(tx, seal, "unavailable", [&[]; 3])
                .map(|cursor| Outcome::LiveOnly {
                    cursor,
                    quota: None,
                })
        })
        .await
    }

    pub(crate) async fn forget(&self, guard: &ScopeGuard) -> Result<()> {
        let guard = guard.clone();
        let (reply, rx) = oneshot::channel();
        self.janet_command(move |db, _, _, _| {
            let result = guard.transaction(db, |tx| {
                let s = guard.scope();
                super::revoke_all(
                    tx,
                    "janet_checkpoints WHERE sid=?1 AND cwd=?2 AND home IS ?3",
                    params![s.sid, s.cwd, s.partition.channel()],
                )
                .map_err(|_| Fault::Store)
            });
            if result.is_ok() {
                // All queued users share this epoch. Never retire a later reattachment.
                guard.retire();
            }
            let _ = reply.send(result);
        })?;
        rx.await.map_err(|_| Fault::Store)?
    }

    pub(crate) fn send_janet_frame(
        &self,
        guard: &ScopeGuard,
        frame: Box<super::context::NewContextFrame>,
    ) {
        if !guard.is_managed() {
            return;
        }
        let guard = guard.clone();
        let _ = self.janet_command(move |db, _, cfg, blobs| {
            let _ = guard.transaction(db, |tx| {
                super::apply_op(
                    tx,
                    blobs,
                    &StoreOp::AppendContextFrame(frame),
                    cfg.max_context_frames_per_session,
                )
                .map_err(|_| Fault::Store)
            });
        });
    }
}

#[test]
fn janet_preflight_is_metadata_only_and_rejects_unsafe_paths() {
    if crate::daemon::launch_tests::run_isolated(
        "store::janet::janet_preflight_is_metadata_only_and_rejects_unsafe_paths",
    ) {
        return;
    }
    use std::{
        fs,
        os::unix::fs::{symlink, PermissionsExt},
    };
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().canonicalize().unwrap().join("private");
    let mut cfg = PersistenceConfig {
        data_dir: Some(dir.clone()),
        ..Default::default()
    };
    assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
    let check = |cfg: &PersistenceConfig| StateStore::preflight_janet(cfg, &dir.join("rpc"), None);
    assert!(check(&cfg).is_err());
    assert!(!dir.exists());
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(check(&cfg).is_err());
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    cfg.enabled = false;
    assert!(check(&cfg).is_err());
    cfg.enabled = true;
    check(&cfg).unwrap();
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
    let alias = temp.path().join("alias");
    symlink(&dir, &alias).unwrap();
    assert!(identity::check_files(&alias, false).is_err());
    let bind = |socket: &Path| StateStore::preflight_janet(&cfg, socket, None);
    for name in identity::STORE_FILES {
        assert!(bind(&dir.join(name)).is_err());
        assert!(bind(&alias.join(name).join("rpc")).is_err());
    }
    let lock = dir.join("rpc.lock");
    symlink(dir.join("janet.key"), &lock).unwrap();
    assert!(bind(&dir.join("rpc")).is_err());
    assert!(bind(&dir.join("new/../rpc")).is_err());
    fs::remove_file(lock).unwrap();
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
    let outside = temp.path().join("other");
    fs::write(&outside, [0; 32]).unwrap();
    for name in identity::STORE_FILES {
        let file = dir.join(name);
        symlink(&outside, &file).unwrap();
        assert!(check(&cfg).is_err());
        fs::remove_file(&file).unwrap();
        fs::hard_link(&outside, &file).unwrap();
        assert!(check(&cfg).is_err());
        fs::remove_file(&file).unwrap();
    }
    let key = dir.join("janet.key");
    fs::write(&key, [0; 31]).unwrap();
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(check(&cfg).is_err());
    fs::write(&key, [0; 32]).unwrap();
    fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(check(&cfg).is_err());
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();
    check(&cfg).unwrap();
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
}
