//! Review and renew room writers without manufacturing a turn or changing the session.
use super::{skills::WorkbenchSkills, *};
use cant_protocol::daemon::{BounceAction, BounceAgent, ChannelKind};

const STALE: &str = "Room or agents changed; review again";

pub(super) fn room_stamp(room: &ChannelSummary) -> Result<blake3::Hash, String> {
    if room.kind != ChannelKind::Room || room.closed || room.archived_at.is_some() {
        return Err("Bounce requires an open room".into());
    }
    // Ignore chat activity. Member IDs come from the room's ordered set.
    let bytes = serde_json::to_vec(&(
        &room.id,
        &room.name,
        room.visibility,
        &room.member_ids,
        &room.prompts,
        room.workspaces_rev,
        &room.repl_route_epoch,
    ))
    .map_err(|e| e.to_string())?;
    Ok(blake3::hash(&bytes))
}

/// A command can follow a model handoff or wait behind a just-admitted turn.
/// Check again on the writer, before touching its process.
pub(super) struct Guard {
    room: blake3::Hash,
    writer: blake3::Hash,
    launch: Option<CancellationToken>,
    skills: WorkbenchSkills,
}

impl Guard {
    pub(super) async fn check(
        &self,
        mgr: &Arc<SessionManager>,
        sid: &str,
        ticket: &Ticket,
    ) -> Result<(), String> {
        let (language, room, cwd, native, needs_file) = {
            let inner = mgr.inner.lock().unwrap();
            let entry = inner.sessions.get(sid).ok_or(STALE)?;
            if writer_stamp(entry)? != self.writer {
                return Err(STALE.into());
            }
            let handle = entry
                .driver_handle_json
                .as_deref()
                .map(serde_json::from_str::<DriverSessionHandle>)
                .transpose()
                .map_err(|_| "Invalid driver resume handle")?;
            if handle.is_none() && entry.imported_through.is_some() {
                return Err("Native session unavailable".into());
            }
            (
                mgr.managed_language(entry.repl_guest)?,
                entry.summary.channel_id.clone().ok_or(STALE)?,
                PathBuf::from(&entry.summary.cwd),
                handle,
                entry.imported_through.is_some()
                    || (entry.next_turn_seq > 0 && !entry.checkpoint_seed_pending),
            )
        };
        let sessions = mgr.clone();
        let id = sid.to_owned();
        tokio::task::spawn_blocking(move || {
            if !cwd.is_dir() {
                return Err("Working directory unavailable".into());
            }
            if let Some(DriverSessionHandle::Pi { session_file }) = native {
                if needs_file
                    && !session_file
                        .symlink_metadata()
                        .is_ok_and(|m| m.is_file() && m.len() > 0)
                {
                    return Err("Pi session file unavailable".into());
                }
            }
            sessions.check_room_skills(language, &id, &room, &cwd)
        })
        .await
        .map_err(|_| "Skill preflight interrupted")??;
        let retire = || self.retire(mgr, sid, ticket);
        match (mgr.janet_launches.get(), &self.launch) {
            (Some(workspaces), Some(launch)) => {
                workspaces.retire_when_saved(sid, launch, retire).await
            }
            _ => retire(),
        }
    }

    fn retire(&self, mgr: &SessionManager, sid: &str, ticket: &Ticket) -> Result<(), String> {
        let _gate = mgr.admit()?;
        let mut inner = mgr.inner.lock().unwrap();
        let entry = inner.sessions.get_mut(sid).ok_or(STALE)?;
        let id = entry.summary.channel_id.as_deref().ok_or(STALE)?;
        let room = mgr.comms.channel_summary(Some(sid), id).ok_or(STALE)?;
        if room_stamp(&room)? != self.room
            || writer_stamp(entry)? != self.writer
            || mgr.bounce_action(entry, &room, Some(ticket)) != BounceAction::Restart
            || !mgr
                .comms
                .skill_context(sid, id)
                .is_some_and(|(skills, _)| skills == self.skills)
        {
            return Err(STALE.into());
        }
        entry.runtime.janet_launch = None;
        Ok(())
    }
}

pub(super) fn writer_stamp(entry: &SessionEntry) -> Result<blake3::Hash, String> {
    let s = &entry.summary;
    let bytes = serde_json::to_vec(&(
        &s.id,
        &s.channel_id,
        &s.handle,
        s.role,
        s.status,
        &s.driver,
        &s.model,
        entry.repl_guest.map(|g| g.as_str()),
        entry.runtime.incarnation.0.as_bytes(),
        entry.runtime.generation,
        entry.next_turn_seq,
        &s.active_checkpoint_id,
    ))
    .map_err(|e| e.to_string())?;
    Ok(blake3::hash(&bytes))
}

impl SessionManager {
    pub(super) fn bounce_action(
        &self,
        entry: &SessionEntry,
        room: &ChannelSummary,
        except: Option<&Ticket>,
    ) -> BounceAction {
        let runtime = &entry.runtime;
        let s = &entry.summary;
        let skip = |reason: &str| BounceAction::Skip {
            reason: reason.into(),
        };
        if !room.member_ids.contains(&s.id) {
            return skip("not a room member");
        }
        if runtime.auto_paused {
            return skip("paused");
        }
        if self.drain.has_work(&s.id, except) {
            return skip("busy");
        }
        if !entry.awaits_jobs()
            || entry.pending_rotation.is_some()
            || runtime.rotating_handoff.is_some()
            || !entry.pending_permissions.is_empty()
        {
            return skip(&format!("unavailable ({:?})", s.status));
        }
        if let Err(reason) = self.check_janet_entry(entry, None) {
            return BounceAction::Skip { reason };
        }
        match (&runtime.live, s.status) {
            (None, SessionStatus::Hibernated) => BounceAction::OnWake,
            (Some(_), SessionStatus::Idle) if runtime.active() => BounceAction::Restart,
            _ => skip("busy or detaching"),
        }
    }

    pub(crate) fn bounce_preview(
        &self,
        channel_id: &str,
    ) -> Result<(String, Vec<BounceAgent>), String> {
        let _gate = self.admit()?;
        let inner = self.inner.lock().unwrap();
        let room = self
            .comms
            .channel_summary(None, channel_id)
            .ok_or("Unknown room")?;
        self.bounce_plan(&inner, &room)
    }

    fn bounce_plan(
        &self,
        inner: &SessionsInner,
        room: &ChannelSummary,
    ) -> Result<(String, Vec<BounceAgent>), String> {
        let channel_id = room.id.as_str();
        let mut hash = blake3::Hasher::new();
        hash.update(room_stamp(room)?.as_bytes());
        let mut agents = Vec::new();
        for entry in inner.order.iter().filter_map(|id| inner.sessions.get(id)) {
            let s = &entry.summary;
            if s.channel_id.as_deref() != Some(channel_id) || s.status == SessionStatus::Stopped {
                continue;
            }
            hash.update(writer_stamp(entry)?.as_bytes());
            agents.push(BounceAgent {
                session_id: s.id.clone(),
                handle: s.handle.clone(),
                role: s.role,
                action: self.bounce_action(entry, room, None),
            });
        }
        hash.update(&serde_json::to_vec(&agents).map_err(|e| e.to_string())?);
        Ok((hash.finalize().to_string(), agents))
    }

    pub(crate) async fn bounce(
        self: &Arc<Self>,
        channel_id: &str,
        revision: &str,
        skills: WorkbenchSkills,
    ) -> Result<Vec<BounceAgent>, String> {
        let (mut agents, replies) = {
            let _gate = self.admit()?;
            let inner = self.inner.lock().unwrap();
            let room = self
                .comms
                .channel_summary(None, channel_id)
                .ok_or("Unknown room")?;
            let stamp = room_stamp(&room)?;
            let (current, mut agents) = self.bounce_plan(&inner, &room)?;
            if current != revision {
                return Err(STALE.into());
            }
            self.comms
                .set_workbench_skills_checked(channel_id, skills.clone(), |ch| {
                    if room_stamp(ch)? != stamp {
                        return Err(STALE.into());
                    }
                    Ok(())
                })?;
            let mut replies = Vec::new();
            for (i, agent) in agents.iter_mut().enumerate() {
                if agent.action != BounceAction::Restart {
                    continue;
                }
                let sid = &agent.session_id;
                let entry = &inner.sessions[sid];
                let guard = Box::new(Guard {
                    room: stamp,
                    writer: writer_stamp(entry)?,
                    launch: entry
                        .runtime
                        .janet_launch
                        .as_ref()
                        .map(durable::Published::stop_token),
                    skills: skills.clone(),
                });
                let (reply, rx) = oneshot::channel();
                let command = self.admitted(sid, SessionCommand::Bounce { guard, reply });
                let live = entry.runtime.live.as_ref().expect("reviewed live writer");
                match live.cmd_tx.try_send(command) {
                    Ok(()) => replies.push((i, rx)),
                    Err(_) => {
                        agent.action = BounceAction::Skip {
                            reason: "writer unavailable".into(),
                        }
                    }
                }
            }
            (agents, replies)
        };
        // All writers have independent handoffs. Never hold the gate over shutdown.
        for (i, rx) in replies {
            agents[i].action = match rx.await {
                Ok(Ok(())) => BounceAction::Restarting,
                Ok(Err(reason)) => BounceAction::Failed { reason },
                Err(_) => BounceAction::Failed {
                    reason: "writer exited before confirming restart".into(),
                },
            };
        }
        Ok(agents)
    }
}
