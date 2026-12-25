//! Explicit per-agent workspace switches. Staging is disposable; the only
//! mutation is an authenticated store CAS under the existing admission gates.
use super::*;
use crate::sessions::UpgradeTarget;
use crate::store::janet::{Partition, SwitchCommit};
use cant_protocol::daemon::{ReplUpgradeAction as Action, ReplUpgradePlan as Plan};
use cant_protocol::runner::MountedPrelude;
use tokio::sync::OwnedMutexGuard;

const STALE: &str = "REPL upgrade changed; review again";
const UNSAVED: &str = "A clean, compatible Janet checkpoint is required";
const BUSY: &str = "REPL busy; review again when idle";
const WARNINGS: [&str; 3] = [
    "Definitions stay in their own workspace. Switching back parks any new definitions; nothing is merged or replayed.",
    "REPL history, result IDs and output handles do not carry over.",
    "Both workspaces need compatible runners and saved state. Reset or close discards both.",
];

struct Review {
    target: UpgradeTarget,
    workspace: Option<String>,
    rows: Vec<MountedPrelude>,
    commit: SwitchCommit,
    // Bound simultaneous candidate VMs. Rotate even on a switch straight
    // back to an unchanged checkpoint: an earlier confirmation stays stale.
    epoch: OwnedMutexGuard<Uuid>,
    action: Action,
    summary: &'static str,
    revision: String,
}

// The map must remain locked even if the agent is hibernated with no slot.
// Admission can hold the workspace while acquiring the map, so never wait
// for the workspace here.
fn lock_slot(
    slots: &HashMap<SlotKey, WorkspaceSlot>,
    key: &SlotKey,
) -> Result<Option<OwnedMutexGuard<ReplWorkspace>>, String> {
    let mut owned = slots.iter().filter(|(k, slot)| {
        k.sid == key.sid
            || slot
                .watch
                .as_ref()
                .is_some_and(|w| w.scope.scope().owner.as_ref() == Some(&key.sid))
    });
    let Some((candidate, slot)) = owned.next() else {
        return Ok(None);
    };
    if candidate != key || owned.next().is_some() || !slot.visible() {
        return Err("Expected one managed home workspace".into());
    }
    let ws = slot.workspace.clone().try_lock_owned().map_err(|_| BUSY)?;
    let durable = ws.durable.as_ref().ok_or(UNSAVED)?;
    let (_, scope) = ws.meta.managed_caller().ok_or(STALE)?;
    if !scope.same_epoch(&durable.scope)
        || scope.is_revoked()
        || durable.lost()
        || durable.is_live_only()
        || durable.is_deferred()
    {
        return Err(UNSAVED.into());
    }
    if !ws.meta.ptys.is_empty() {
        return Err("Close open PTYs before switching workspaces".into());
    }
    if !ws.pins.snapshot().is_empty() {
        return Err("Save workspace pins elsewhere, then unpin them before switching".into());
    }
    Ok(Some(ws))
}

fn home(channel: &str, sid: &str, target: &UpgradeTarget) -> SlotKey {
    SlotKey {
        guest: "janet",
        sid: sid.into(),
        cwd: target.cwd.clone(),
        partition: Partition::Channel(channel.into()),
    }
}

impl ReplManager {
    // Match wake-up eligibility without acquiring a lease or launching a writer.
    // Path resolution can block; call outside the slot and session fences.
    fn check_upgrade_cwd(&self, cwd: &str) -> Result<(), String> {
        let path = Path::new(cwd);
        self.sessions.pool().reject_bare(path)?;
        if !path.is_dir() {
            return Err("Session working directory unavailable".into());
        }
        Ok(())
    }

    async fn review_upgrade(self: &Arc<Self>, channel: &str, sid: &str) -> Result<Review, String> {
        let epoch = self
            .upgrade_epoch
            .clone()
            .try_lock_owned()
            .map_err(|_| "Another REPL upgrade is being checked")?;
        let target = self.sessions.upgrade_target(channel, sid)?;
        let manager = self.clone();
        let target = tokio::task::spawn_blocking(move || {
            manager.check_upgrade_cwd(&target.cwd)?;
            Ok::<_, String>(target)
        })
        .await
        .map_err(|_| STALE)??;
        let workspace = {
            let slots = self.workspaces.lock().await;
            lock_slot(&slots, &home(channel, sid, &target))?.map(|ws| ws.workspace_id.clone())
        };
        let language = self.provider("janet")?.as_ref();
        let id = language.identity();
        let rows = self.sessions.preludes.snapshot_for(id)?;
        let offers = crate::executor::checkpoint_offers(language.runner_command()?, id).await?;
        let primary = *offers.first().ok_or(UNSAVED)?;
        let proof = self
            .store
            .inspect_switch(sid, &target.cwd, channel, offers)
            .await
            .map_err(|_| UNSAVED)?;
        let action = proof.action;
        let summary = match (action, proof.parked.is_some()) {
            (Action::Upgrade, false) => "Open a fresh Janet workspace with current tools. Keep this agent’s conversation and room.",
            (Action::Upgrade, true) => "Reopen the upgraded Janet workspace. Keep this agent’s conversation and room.",
            (Action::Restore, _) => "Reopen the original Janet workspace. Keep this agent’s conversation and room.",
        };
        if let Some((offer, saved)) = proof.active {
            if action == Action::Upgrade && offer == primary {
                return Err("Already using the current Janet workspace".into());
            }
            janet::verify_upgrade_side(
                language,
                &self.catalog,
                &self.budgets,
                offer,
                Some(saved),
                offer == primary,
                &rows,
            )
            .await?;
        }
        let (offer, saved) = proof
            .parked
            .map_or((primary, None), |(offer, image)| (offer, Some(image)));
        let mounts = janet::verify_upgrade_side(
            language,
            &self.catalog,
            &self.budgets,
            offer,
            saved,
            offer == primary,
            &rows,
        )
        .await?;
        let bytes = serde_json::to_vec(&(
            epoch.as_bytes(),
            target.stamp,
            &workspace,
            proof.stamp,
            primary,
            offer,
            mounts,
            action,
            summary,
            WARNINGS,
        ))
        .map_err(|_| STALE)?;
        Ok(Review {
            target,
            workspace,
            rows,
            commit: proof.commit,
            epoch,
            action,
            summary,
            revision: blake3::hash(&bytes).to_string(),
        })
    }

    pub(crate) async fn upgrade_preview(self: &Arc<Self>, channel: &str, sid: &str) -> Plan {
        match self.review_upgrade(channel, sid).await {
            Ok(review) => Plan::Ready {
                revision: review.revision,
                action: review.action,
                summary: review.summary.into(),
                warnings: WARNINGS.map(String::from).into(),
            },
            Err(reason) => Plan::Unavailable { reason },
        }
    }

    pub(crate) async fn upgrade_apply(
        self: &Arc<Self>,
        channel: &str,
        sid: &str,
        action: Action,
        revision: &str,
    ) -> Result<String, String> {
        let mut review = self.review_upgrade(channel, sid).await?;
        if review.action != action || review.revision != revision {
            return Err(STALE.into());
        }
        let manager = self.clone();
        let key = home(channel, sid, &review.target);
        let channel = channel.to_owned();
        // Once submitted, the blocking task owns *all* fences through commit
        // and invalidation, even if the workbench disconnects before its reply.
        tokio::task::spawn_blocking(move || {
            manager.check_upgrade_cwd(&key.cwd)?;
            let next = Uuid::new_v4();
            let mut slots = manager.workspaces.blocking_lock();
            let ws = lock_slot(&slots, &key)?;
            if ws.as_ref().map(|w| &w.workspace_id) != review.workspace.as_ref() {
                return Err(STALE.into());
            }
            let _mounts = manager.sessions.preludes.fence_mounts(&review.rows)?;
            manager
                .sessions
                .with_upgrade_fence(&channel, &key.sid, &review.target, || {
                    manager
                        .store
                        .commit_switch(review.commit)
                        .map_err(|_| STALE.to_string())
                })?;
            *review.epoch = next;
            let retired = slots.remove(&key);
            drop(slots);
            drop(retired);
            Ok(match action {
                Action::Upgrade => "Upgraded Janet workspace selected. Original workspace parked.",
                Action::Restore => "Original Janet workspace restored.",
            }
            .into())
        })
        .await
        .map_err(|_| "REPL switch outcome unknown; review again")?
    }
}
