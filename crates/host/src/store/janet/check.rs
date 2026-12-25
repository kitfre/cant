//! No daemon, store actor, migrations, LRU updates, key creation or VM admission.
use super::*;
use crate::capability::CapabilityCatalog;
use rusqlite::OpenFlags;
use std::{fs, future::Future, os::unix::fs::MetadataExt};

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
            "Expected a private, closed v29 snapshot at an absolute path (no pending WAL or journal)"
        })?;
        let mut candidates = Vec::new();
        for guest in GuestId::ALL {
            let needed: bool = db
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM repl_checkpoints WHERE phase='clean'
                 AND (language=?1 OR (?1='janet' AND language IN (?2,?3))))",
                    params![guest.as_str(), BEFORE, AFTER],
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
    if db.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))? != 29 {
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
    let mut stmt = tx.prepare(&format!(
        "SELECT CASE WHEN octet_length(language)<=64 THEN language END,
                CASE WHEN octet_length(sid)<=65536 THEN sid END,
                CASE WHEN octet_length(cwd)<=65536 THEN cwd END,
                owner, home, slot, lease,
                octet_length(owner)>512 OR octet_length(home)>512 OR octet_length(slot)>512,
                phase='clean' OR (blob_id IS NULL AND raw_bytes=0 AND compressed_bytes=0
                    AND octet_length(header)=0 AND octet_length(reservations)=0),
                (phase='evicted') = (evicted_reason IS NOT NULL), {SWITCH_PROTECTED}
         FROM repl_checkpoints rc NOT INDEXED",
    ))?;
    let mut rows = stmt.query([])?;
    let checkpoints = dir.join("checkpoints");
    let seal = Seal::try_open_existing(dir);
    let (mut verified, mut in_flight, mut unavailable, mut evicted) = (0u64, 0u64, 0u64, 0u64);
    // Only retain worker positions, never images, across rows. A later release
    // may prepend new workers but must preserve the ordering of both sides.
    #[derive(Default)]
    struct Workers {
        active: Option<usize>,
        before: Option<usize>,
        after: Option<usize>,
        fenced: bool,
    }
    let mut pairs = std::collections::HashMap::<String, Workers>::new();
    while let Some(row) = rows.next()? {
        let seal = seal.as_ref().ok_or(Fault::Private)?;
        if row.get::<_, Option<bool>>(7)?.unwrap_or(false)
            || !row.get::<_, bool>(8)?
            || !row.get::<_, bool>(9)?
        {
            return Err(Fault::Invalid);
        }
        let key = row.get::<_, String>(0)?;
        let guest = logical_language(&key)
            .parse::<GuestId>()
            .map_err(|_| Fault::Invalid)?;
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
        let pair = if row.get::<_, bool>(10)? {
            if !switch::managed_home(&tx, &scope)?
                || matches!(saved, LoadMeta::Evicted(..))
                || (key != JANET_LANGUAGE && !matches!(saved, LoadMeta::Clean(_)))
            {
                return Err(Fault::Invalid);
            }
            let pair = pairs.entry(scope.sid.clone()).or_default();
            if matches!(saved, LoadMeta::Lost(_)) {
                pair.fenced = true;
            }
            Some(pair)
        } else {
            None
        };
        match saved {
            LoadMeta::Clean(clean) => {
                let bucket = sidecar::blob_bucket(&clean.blob_id).ok_or(Fault::Invalid)?;
                let meta = fs::symlink_metadata(checkpoints.join(bucket))?;
                if !meta.is_dir()
                    || meta.uid() != rustix::process::geteuid().as_raw()
                    || meta.mode() & 0o7777 != 0o700
                {
                    return Err(Fault::Private);
                }
                let (_, offers) = candidates
                    .iter()
                    .find(|(g, _)| *g == guest)
                    .ok_or(Fault::Invalid)?;
                let Verified(_, meta, _, offer) =
                    clean.verify(&checkpoints, seal, guest.as_str(), &scope, offers)?;
                if meta.generation == u64::MAX
                    || (guest == GuestId::Janet && meta.usage.is_some())
                    || !catalog.accepts_checkpoint_reservations(&meta.reservations)
                {
                    return Err(Fault::Invalid);
                }
                if let Some(pair) = pair {
                    let position = offers
                        .iter()
                        .position(|o| *o == offer)
                        .ok_or(Fault::Invalid)?;
                    match key.as_str() {
                        BEFORE => pair.before = Some(position),
                        AFTER => pair.after = Some(position),
                        _ => pair.active = Some(position),
                    }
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
    for pair in pairs.values() {
        match (pair.before, pair.after) {
            (Some(old), None) if old > pair.active.unwrap_or(0) => (),
            (None, Some(new)) if pair.fenced || pair.active.is_some_and(|old| old > new) => (),
            _ => return Err(Fault::Invalid),
        }
    }
    Ok(serde_json::json!({
        "verified": verified, "inFlight": in_flight, "unavailable": unavailable, "evicted": evicted
    }))
}
