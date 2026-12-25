//! Reversible managed Janet upgrades. The selector changes; the authenticated
//! scope, checkpoint metadata and sidecars never do. Only the active workspace
//! is addressable by the normal REPL path.
use super::*;
use sha2::{Digest, Sha256};
use ReplUpgradeAction::{Restore, Upgrade};

// Opaque, single-use CAS input. Constructed only after authenticating both
// images against the candidate workers. No guest bytes travel back to SQLite.
pub(crate) struct SwitchCommit {
    scope: Scope,
    expected: Pair,
    // Still expose the authenticated image for the caller's already-current
    // diagnostic, but never let that plan park the primary as its own backup.
    already_current: bool,
}

#[derive(PartialEq, Serialize)]
struct Pair {
    active: Option<CleanMeta>,
    parked: Option<CleanMeta>,
    action: ReplUpgradeAction,
}

impl Pair {
    fn read(tx: &Transaction<'_>, seal: &Seal, scope: &Scope) -> Result<Self> {
        if !scope.current(tx)? || !managed_home(tx, scope)? {
            return Err(Fault::Stale);
        }
        let read = |key| match read_meta(tx, seal, key, scope)? {
            LoadMeta::Empty => Ok(None),
            LoadMeta::Clean(clean) => Ok(Some(clean)),
            _ => Err(Fault::Invalid),
        };
        let active = read(JANET_LANGUAGE)?;
        let (action, parked) = match (read(BEFORE)?, read(AFTER)?) {
            (Some(old), None) => (Restore, Some(old)),
            (None, newer) if active.is_some() => (Upgrade, newer),
            _ => return Err(Fault::Invalid),
        };
        if let (Some(a), Some(b)) = (&active, &parked) {
            if a.blob_id == b.blob_id || a.stored.epoch == b.stored.epoch {
                return Err(Fault::Invalid);
            }
        }
        Ok(Self {
            active,
            parked,
            action,
        })
    }
}

// An alias must belong to this exact managed session (never a standalone,
// delegated route or pool lease). Snapshot checks also use this predicate,
// without requiring a currently open/unarchived channel.
pub(super) fn managed_home(tx: &Transaction<'_>, scope: &Scope) -> Result<bool> {
    Ok(scope.owner.as_ref() == Some(&scope.sid)
        && scope.lease.is_none()
        && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sessions s JOIN channels c ON c.id=s.channel_id
             WHERE s.id=?1 AND s.cwd=?2 AND s.channel_id=?3 AND s.repl_guest='janet' AND c.kind='room')
             AND NOT EXISTS(SELECT 1 FROM repl_checkpoints
             WHERE language IN (?4,?5) AND (sid=?1 OR owner=?1)
               AND (sid!=?1 OR owner IS NOT ?1 OR cwd!=?2 OR home IS NOT ?3))",
            params![scope.sid, scope.cwd, scope.partition.channel(), BEFORE, AFTER], |r| r.get(0),
        )?)
}

impl SwitchCommit {
    fn apply(self, db: &mut Connection, registry: &Registry) -> Result<()> {
        let Self {
            scope,
            mut expected,
            already_current,
        } = self;
        if already_current {
            return Err(Fault::Invalid);
        }
        let tx = db.transaction()?;
        let seal = registry.seal().ok_or(Fault::Private)?;
        if Pair::read(&tx, seal, &scope)? != expected {
            return Err(Fault::Stale);
        }
        let rename = |from: &str, to: &str| {
            let changed = tx.execute(
                "UPDATE repl_checkpoints SET language=?1
                 WHERE language=?2 AND sid=?3 AND cwd=?4 AND home=?5",
                params![to, from, scope.sid, scope.cwd, scope.partition.channel()],
            )?;
            if changed != 1 {
                return Err(Fault::Stale);
            }
            Ok(())
        };
        // The opposite private key is vacant. This avoids a temporary key or
        // deleting either row, even for a two-way swap.
        let (from, to, next) = match expected.action {
            Upgrade => (AFTER, BEFORE, Restore),
            Restore => (BEFORE, AFTER, Upgrade),
        };
        if expected.active.is_some() {
            rename(JANET_LANGUAGE, to)?;
        }
        if expected.parked.is_some() {
            rename(from, JANET_LANGUAGE)?;
        }
        std::mem::swap(&mut expected.active, &mut expected.parked);
        expected.action = next;
        if Pair::read(&tx, seal, &scope)? != expected {
            return Err(Fault::Stale);
        }
        tx.commit()?;
        registry.revoke_janet(&scope);
        Ok(())
    }
}

impl StateStore {
    /// Read without capturing a live lease, refreshing LRU, or starting a writer.
    pub(crate) async fn inspect_switch(
        &self,
        sid: &str,
        cwd: &str,
        channel_id: &str,
        offers: Vec<Offer>,
    ) -> Result<SwitchProof> {
        if sid.is_empty()
            || sid.len() > 512
            || channel_id.is_empty()
            || channel_id.len() > 512
            || cwd.len() > 4096
            || !Path::new(cwd).is_absolute()
        {
            return Err(Fault::Invalid);
        }
        let scope = Scope {
            sid: sid.into(),
            owner: Some(sid.into()),
            cwd: cwd.into(),
            partition: Partition::Channel(channel_id.into()),
            lease: None,
        };
        let (reply, rx) = oneshot::channel();
        self.janet_command(move |db, reg, _, _| {
            let result = (|| {
                let tx = db.transaction()?;
                let expected = Pair::read(&tx, reg.seal().ok_or(Fault::Private)?, &scope)?;
                Ok::<_, Fault>((scope, expected))
            })();
            let _ = reply.send(result);
        })?;
        let (scope, expected) = rx.await.map_err(|_| Fault::Store)??;
        let dir = self.checkpoints_dir().ok_or(Fault::Private)?;
        let registry = std::sync::Arc::clone(&self.janet);
        tokio::task::spawn_blocking(move || {
            let seal = registry.seal().ok_or(Fault::Private)?;
            let verify = |meta: &CleanMeta| {
                let saved = meta
                    .clone()
                    .verify(&dir, seal, JANET_LANGUAGE, &scope, &offers)?;
                Ok::<_, Fault>((saved.offer(), saved))
            };
            let active = expected.active.as_ref().map(verify).transpose()?;
            let parked = expected.parked.as_ref().map(verify).transpose()?;
            let action = expected.action;
            let primary = offers.first().ok_or(Fault::Invalid)?;
            // A later release may prepend workers without changing the order
            // of the saved pair. Only the unsaved fresh side means primary.
            if let Some((parked_offer, _)) = &parked {
                let position =
                    |offer: &Offer| offers.iter().position(|o| o == offer).ok_or(Fault::Invalid);
                let active_index = position(active.as_ref().map_or(primary, |(o, _)| o))?;
                let parked_index = position(parked_offer)?;
                let (original, upgraded) = match action {
                    Restore => (parked_index, active_index),
                    Upgrade => (active_index, parked_index),
                };
                if original <= upgraded {
                    return Err(Fault::Invalid);
                }
            }
            let already_current =
                action == Upgrade && active.as_ref().is_some_and(|(o, _)| o == primary);
            let stamp = Sha256::digest(
                serde_json::to_vec(&(&scope, &expected)).map_err(|_| Fault::Invalid)?,
            )
            .into();
            Ok(SwitchProof {
                active,
                parked,
                action,
                stamp,
                commit: SwitchCommit {
                    scope,
                    expected,
                    already_current,
                },
            })
        })
        .await
        .map_err(|_| Fault::Store)?
    }

    /// Called under the session + REPL writer fence. No async cancellation
    /// point between submitting the actor command and learning its outcome.
    pub(crate) fn commit_switch(&self, commit: SwitchCommit) -> Result<()> {
        let (reply, rx) = std::sync::mpsc::channel();
        self.janet_command(move |db, reg, _, _| {
            let result = commit.apply(db, reg);
            let _ = reply.send(result);
        })?;
        rx.recv().map_err(|_| Fault::Store)?
    }
}
