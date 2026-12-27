//! Review and fence one managed writer without waking or replacing it.
use super::{bounce, GuestId, SessionManager};
use cant_protocol::daemon::BounceAction;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UpgradeTarget {
    pub cwd: String,
    pub stamp: [u8; 32],
}

impl SessionManager {
    pub(crate) fn upgrade_target(
        &self,
        channel_id: &str,
        sid: &str,
    ) -> Result<UpgradeTarget, String> {
        self.with_upgrade_target(channel_id, sid, Ok)
    }

    /// The caller has already staged both images and fenced the REPL slots.
    /// Only a synchronous store CAS belongs here. No calls back into the REPL,
    /// sessions or comms; the admission gate also excludes a concurrent drain.
    pub(crate) fn with_upgrade_fence<T>(
        &self,
        channel_id: &str,
        sid: &str,
        expected: &UpgradeTarget,
        commit: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        self.with_upgrade_target(channel_id, sid, |current| {
            if current != *expected {
                return Err("Room or agent changed; review the REPL upgrade again".into());
            }
            commit()
        })
    }

    fn with_upgrade_target<T>(
        &self,
        channel_id: &str,
        sid: &str,
        f: impl FnOnce(UpgradeTarget) -> Result<T, String>,
    ) -> Result<T, String> {
        let _gate = self.admit()?;
        let inner = self.inner.lock().unwrap();
        let entry = inner
            .sessions
            .get(sid)
            .filter(|e| e.summary.channel_id.as_deref() == Some(channel_id))
            .ok_or("Agent not found in this room")?;
        if !self.janet_launches_enabled() || entry.repl_guest != Some(GuestId::Janet) {
            return Err("REPL upgrade requires a managed Janet agent".into());
        }
        if self.pool.is_bound(sid) {
            return Err("REPL upgrade is unavailable for pooled agents".into());
        }
        let store = self.store().ok_or("REPL store unavailable")?;
        let (_permit, room) = self.comms.repl_upgrade_room(sid, channel_id)?;
        if self.jobs.has_active_notice(sid) {
            return Err("Agent has queued work".into());
        }
        let launch = match (
            self.bounce_action(entry, &room, None),
            &entry.runtime.janet_launch,
        ) {
            (BounceAction::OnWake, None) => None,
            (BounceAction::Restart, Some(launch)) => {
                Some(launch.active_id().ok_or("Managed REPL launch expired")?)
            }
            (BounceAction::Skip { reason }, _) => return Err(reason),
            _ => return Err("Managed REPL launch unavailable".into()),
        };
        let identity = serde_json::to_vec(&(store.daemon_epoch_id(), &entry.summary.cwd, launch))
            .map_err(|e| e.to_string())?;
        let mut stamp = blake3::Hasher::new();
        stamp.update(bounce::room_stamp(&room)?.as_bytes());
        stamp.update(bounce::writer_stamp(entry)?.as_bytes());
        stamp.update(&identity);
        f(UpgradeTarget {
            cwd: entry.summary.cwd.clone(),
            stamp: *stamp.finalize().as_bytes(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use crate::comms::OpenChannelOpts;
    use cant_protocol::daemon::ReplLaunchId;

    const SID: &str = "sess_orchard";

    fn detached() -> (SessionManager, String) {
        let mgr = SessionManager::with_store(
            Arc::new(CommsHub::new()),
            Default::default(),
            Arc::new(StateStore::in_memory()),
        );
        mgr.enable_janet_launches();
        let cwd = Path::new("/workspace/demo");
        mgr.daemon_socket.set(cwd.join("fixture.sock")).unwrap();
        let room = mgr
            .comms
            .open_channel(
                SID,
                cwd,
                OpenChannelOpts {
                    name: Some("orchard".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        mgr.comms.register_managed(SID, Some(&room));
        let entry = SessionEntry {
            repl_guest: Some(GuestId::Janet),
            summary: serde_json::from_value(serde_json::json!({
                "id": SID, "channelId": room, "driver": "pi", "cwd": cwd,
                "status": "hibernated"
            }))
            .unwrap(),
            imported_through: None,
            turns: vec![],
            next_turn_seq: 1,
            system_prompt: None,
            driver_handle_json: None,
            resume_mode: None,
            created_at: 1,
            runtime: Default::default(),
            pending_permissions: Default::default(),
            pending_rotation: None,
            checkpoint_seed_pending: false,
            sample_origin: None,
        };
        mgr.inner.lock().unwrap().sessions.insert(SID.into(), entry);
        (mgr, room)
    }

    #[test]
    fn detached_upgrade_never_wakes_and_rechecks_unticketed_input() {
        let (mgr, room) = detached();
        let target = mgr.upgrade_target(&room, SID).unwrap();
        let apply =
            |expected: &UpgradeTarget| mgr.with_upgrade_fence(&room, SID, expected, || Ok(()));
        apply(&target).unwrap();
        assert!(mgr.inner.lock().unwrap().sessions[SID]
            .runtime
            .live
            .is_none());
        mgr.comms
            .join_channel("visitor", Path::new(&target.cwd), &room)
            .unwrap();
        let current = mgr.upgrade_target(&room, SID).unwrap();
        assert!(apply(&target).is_err());
        mgr.comms
            .stage_prompt(SID, Some(&room), "Inspect the orchard".into())
            .unwrap();
        assert!(!mgr.drain.has_work(SID, None));
        assert!(apply(&current).is_err());
        assert!(mgr.upgrade_target(&room, SID).is_err());
        assert_eq!(mgr.comms.pending_notices().len(), 1);
    }

    #[test]
    fn upgrade_requires_the_same_quiet_writer_and_keeps_the_launch() {
        let (mgr, room) = detached();
        let asleep = mgr.upgrade_target(&room, SID).unwrap();
        let launch = ReplLaunchId(Uuid::new_v4().to_string());
        let inbox = {
            let mut inner = mgr.inner.lock().unwrap();
            let entry = inner.sessions.get_mut(SID).unwrap();
            entry.summary.status = SessionStatus::Idle;
            let inbox = entry.runtime.attach(None);
            entry.runtime.janet_launch = Some(janet::Published::new(
                launch.clone(),
                entry.summary.cwd.clone(),
                &inbox.stop,
            ));
            inbox
        };
        let apply = |target: &UpgradeTarget| mgr.with_upgrade_fence(&room, SID, target, || Ok(()));
        assert!(apply(&asleep).is_err());
        let idle = mgr.upgrade_target(&room, SID).unwrap();
        let queued = mgr.drain.ticket(SID, DrainPhase::Queued);
        assert!(apply(&idle).is_err());
        drop(queued);
        apply(&idle).unwrap();
        mgr.with_pi(SID, &launch, |_| ()).unwrap();
        let change = |turn| {
            let mut inner = mgr.inner.lock().unwrap();
            let entry = inner.sessions.get_mut(SID).unwrap();
            entry.runtime.turn = turn;
            entry.next_turn_seq = 2;
        };
        change(TurnState::InFlight(2));
        assert!(mgr.upgrade_target(&room, SID).is_err());
        change(TurnState::Idle);
        let next = mgr.upgrade_target(&room, SID).unwrap();
        assert!(apply(&idle).is_err());
        // Isolate the launch proof from the writer generation and turn.
        {
            let mut inner = mgr.inner.lock().unwrap();
            let entry = inner.sessions.get_mut(SID).unwrap();
            let replacement = ReplLaunchId(Uuid::new_v4().to_string());
            entry.runtime.janet_launch = Some(janet::Published::new(
                replacement,
                entry.summary.cwd.clone(),
                &inbox.stop,
            ));
        }
        let fresh = mgr.upgrade_target(&room, SID).unwrap();
        assert!(apply(&next).is_err());
        inbox.stop.cancel();
        assert!(apply(&fresh).is_err());
    }
}
