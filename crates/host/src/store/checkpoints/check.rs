//! No daemon, store actor, migrations, LRU updates, key creation or VM admission.
use super::*;
use crate::capability::CapabilityCatalog;
use rusqlite::OpenFlags;
use std::future::Future;

impl StateStore {
    /// Authenticate a closed snapshot against actual offers from the candidate
    /// runners. This checks the builtin contract, not live mounts or VM restore.
    pub async fn check_checkpoint_snapshot<F>(
        dir: &Path,
        catalog: &CapabilityCatalog,
        offers: impl Fn(GuestId) -> F,
    ) -> std::result::Result<serde_json::Value, String>
    where
        F: Future<Output = std::result::Result<Vec<Offer>, String>>,
    {
        let mut db = open_snapshot(dir).map_err(|_| {
            "Expected a private, closed v29-v31 snapshot at an absolute path (no pending WAL or journal)"
        })?;
        let mut candidates = Vec::new();
        for guest in GuestId::ALL {
            let needed: bool = db
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM repl_checkpoints WHERE phase='clean' AND language=?1)",
                    params![guest.as_str()],
                    |r| r.get(0),
                )
                .map_err(|_| "Cannot read checkpoint inventory")?;
            if needed {
                candidates.push((guest, offers(guest).await?));
            }
        }
        verify_rows(&mut db, dir, catalog, &candidates).map_err(|e| {
            match e {
                Fault::Private => "Checkpoint key or sidecar missing or unsafe",
                Fault::Invalid => {
                    "Invalid or incompatible checkpoint, runner offer or builtin contract"
                }
                _ => "Cannot read checkpoint inventory",
            }
            .into()
        })
    }
}

fn open_snapshot(dir: &Path) -> Result<Connection> {
    if !dir.is_absolute() {
        return Err(Fault::Private);
    }
    identity::check_files(dir, true)?;
    // READ_ONLY alone can still create WAL/SHM files. Immutable SQLite never
    // does, but would silently ignore pending transactions, so reject them.
    for name in ["cant.db-wal", "cant.db-journal"] {
        let path = dir.join(name);
        if path.try_exists()? && path.metadata()?.len() != 0 {
            return Err(Fault::Private);
        }
    }
    let mut uri = url::Url::from_file_path(dir.join("cant.db")).map_err(|_| Fault::Private)?;
    uri.set_query(Some("mode=ro&immutable=1"));
    let db = Connection::open_with_flags(
        uri.as_str(),
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    let version = db.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))?;
    if !(29..=crate::store::schema::CURRENT_SCHEMA_VERSION).contains(&version) {
        return Err(Fault::Invalid);
    }
    Ok(db)
}

fn verify_rows(
    db: &mut Connection,
    dir: &Path,
    catalog: &CapabilityCatalog,
    candidates: &[(GuestId, Vec<Offer>)],
) -> Result<serde_json::Value> {
    let tx = db.transaction()?;
    let mut stmt = tx.prepare(
        "SELECT CASE WHEN octet_length(language)<=64 THEN language END,
                CASE WHEN octet_length(sid)<=65536 THEN sid END,
                CASE WHEN octet_length(cwd)<=65536 THEN cwd END,
                owner, home, slot, lease,
                octet_length(owner)>512 OR octet_length(home)>512 OR octet_length(slot)>512,
                phase='clean' OR (blob_id IS NULL AND raw_bytes=0 AND compressed_bytes=0
                    AND octet_length(header)=0 AND octet_length(reservations)=0),
                (phase='evicted') = (evicted_reason IS NOT NULL)
         FROM repl_checkpoints rc NOT INDEXED",
    )?;
    let mut rows = stmt.query([])?;
    let objects =
        crate::store::object_store::FsObjectStore::checkpoints_only(dir.join("checkpoints"));
    let seal = Seal::try_open_existing(dir);
    let (mut verified, mut in_flight, mut unavailable, mut evicted) = (0u64, 0u64, 0u64, 0u64);
    while let Some(row) = rows.next()? {
        let seal = seal.as_ref().ok_or(Fault::Private)?;
        if row.get::<_, Option<bool>>(7)?.unwrap_or(false)
            || !row.get::<_, bool>(8)?
            || !row.get::<_, bool>(9)?
        {
            return Err(Fault::Invalid);
        }
        let key = row.get::<_, String>(0)?;
        let guest = key.parse::<GuestId>().map_err(|_| Fault::Invalid)?;
        let scope = Scope {
            sid: row.get(1)?,
            cwd: row.get(2)?,
            owner: row.get(3)?,
            partition: row
                .get::<_, Option<String>>(4)?
                .map_or(Partition::Unbound, Partition::Channel),
            lease: match (row.get(5)?, row.get(6)?) {
                (None, None) => None,
                (Some(slot), Some(lease)) => Some((slot, lease)),
                _ => return Err(Fault::Invalid),
            },
        };
        let saved = read_meta(&tx, seal, &key, &scope)?;
        match saved {
            LoadMeta::Clean(clean) => {
                use crate::store::object_store::ObjectStore;
                objects
                    .verify_checkpoint_bucket(&clean.blob_id)
                    .map_err(|_| Fault::Private)?;
                let (_, offers) = candidates
                    .iter()
                    .find(|(g, _)| *g == guest)
                    .ok_or(Fault::Invalid)?;
                let Verified(_, meta, _, _, _) =
                    match clean.verify(&objects, seal, guest.as_str(), &scope, offers)? {
                        VerifyResult::Compatible(verified) => verified,
                        VerifyResult::Incompatible { .. } => return Err(Fault::Invalid),
                    };
                if meta.generation == u64::MAX
                    || (guest == GuestId::Janet && meta.usage.is_some())
                    || !catalog.accepts_checkpoint_reservations(&meta.reservations)
                {
                    return Err(Fault::Invalid);
                }
                verified += 1;
            }
            LoadMeta::Evicted(..) => evicted += 1,
            // Unsaved attempts are fences, not images. Never replay them.
            LoadMeta::Lost(Reason::InFlight) => in_flight += 1,
            LoadMeta::Lost(Reason::Unavailable) => unavailable += 1,
            LoadMeta::Lost(Reason::Invalid) | LoadMeta::Empty => return Err(Fault::Invalid),
        }
    }
    Ok(serde_json::json!({
        "verified": verified, "inFlight": in_flight, "unavailable": unavailable, "evicted": evicted
    }))
}
