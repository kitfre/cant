//! Room primer assembly, handoff candidates, and checkpoint resume-replay preambles.

use super::*;

impl SessionManager {
    pub(super) fn append_room_prompts(
        header: &mut Vec<String>,
        ch: &ChannelSummary,
        role: AgentRole,
    ) {
        if let Some(prompts) = ch.prompts.as_ref() {
            if let Some(common) = prompts.common.as_deref() {
                header.push(common.to_string());
            }
            if let Some(role_prompt) = prompts.for_role(role) {
                header.push(role_prompt.to_string());
            }
        } else {
            header.push(if role == AgentRole::Steward {
                "Role: Steward. Coordinate peers and maintain shared room state.".into()
            } else {
                "Role: Peer. Read shared specs and publish status handoffs.".into()
            });
        }
    }

    // A native transcript may contain stale room instructions. Refresh just the
    // mutable room guidance on the first real turn, not the history or user text.
    pub(super) fn resumed_room_guidance(
        &self,
        language: Language,
        session_id: &str,
        room: &str,
        role: AgentRole,
    ) -> String {
        let mut header = vec![language.room_repl_guidance()];
        if let Some(ch) = self
            .comms
            .channel_summary(Some(session_id), room)
            .filter(|ch| {
                !ch.closed
                    && ch.archived_at.is_none()
                    && ch.member_ids.iter().any(|id| id == session_id)
            })
        {
            header.push("Current room instructions supersede earlier room instructions:".into());
            Self::append_room_prompts(&mut header, &ch, role);
        }
        header.join("\n")
    }

    pub(super) fn build_room_primer(
        &self,
        language: Language,
        session_id: &str,
        channel_id: &str,
        handle: Option<&str>,
        role: AgentRole,
        system_prompt: Option<&str>,
    ) -> Option<String> {
        let ch = self.comms.channel_summary(Some(session_id), channel_id)?;
        let room_label = ch
            .name
            .as_deref()
            .map(|n| format!("#{n}"))
            .unwrap_or_else(|| ch.id.clone());
        let my_handle = handle.unwrap_or(session_id);
        let mut header = vec![format!(
            "[workbench-context]\nYou are `@{my_handle}` in room `{room_label}` (`{}`).",
            ch.id
        )];
        if let Some(topic) = ch.topic.as_deref().filter(|t| !t.trim().is_empty()) {
            header.push(format!("Topic: {topic}"));
        }
        if !ch.workspaces.is_empty() {
            let ws_list: Vec<String> = ch
                .workspaces
                .iter()
                .map(|w| match w.label.as_deref() {
                    Some(lbl) => format!("{lbl} ({})", w.path),
                    None => w.path.clone(),
                })
                .collect();
            header.push(format!("Mounted workspaces: {}", ws_list.join(", ")));
        }
        if !ch.members.is_empty() {
            header.push(format!("Room peers: {}", ch.members.join(", ")));
        }
        let syntax = language.prompt_syntax();
        header.push(
            "Room mechanics:\n\
             - Only [room reply] answers auto-post. [coordination] turns are internal, including direct session prompts, peer handoffs and room watches.\n\
             - Only `@mention` another agent when you intentionally want to wake them (mentions inside markdown code spans/fences are ignored).".into(),
        );
        header.push(language.room_repl_guidance());
        Self::append_room_prompts(&mut header, &ch, role);
        let manifest = {
            let inner = self.inner.lock().unwrap();
            self.comms.active_room_manifest(session_id, &ch.id, |id| {
                inner.sessions.get(id).map(|entry| &entry.summary)
            })
        };
        if let Some((rev, active, omitted)) = manifest {
            if !active.is_empty() || omitted > 0 {
                let mut lines = vec![format!(
                    "Active Room Env manifest (rev r{rev}, {} bindings):",
                    active.len()
                )];
                for b in active.iter().take(20) {
                    let doc_suffix = b
                        .doc
                        .as_deref()
                        .filter(|d| !d.trim().is_empty())
                        .map(|d| format!(" — {d}"))
                        .unwrap_or_default();
                    lines.push(format!(
                        "  - {} (r{} · {}){doc_suffix}",
                        b.key, b.rev, b.shape
                    ));
                }
                let list = syntax.room_list();
                if active.len() > 20 {
                    lines.push(format!("  … and {} more via {list}", active.len() - 20));
                }
                if omitted > 0 {
                    lines.push(format!("  … +{omitted} inactive-peer bindings via {list}"));
                }
                header.push(lines.join("\n"));
            }
        }
        if let Some(sp) = system_prompt.map(str::trim).filter(|s| !s.is_empty()) {
            header.push(format!("Additional instructions:\n{sp}"));
        }
        Some(header.join("\n"))
    }

    // Snapshot identity and status even when the parent has no live writer.
    pub(super) fn parent_steward(
        &self,
        inner: &SessionsInner,
        session_id: &str,
        channel_id: &str,
    ) -> Option<(String, ParentStewardTarget)> {
        let child = inner.sessions.get(session_id)?;
        if child.summary.status == SessionStatus::Stopped
            || child.summary.channel_id.as_deref() != Some(channel_id)
        {
            return None;
        }
        let parent_id = child.summary.parent_session_id.as_deref()?;
        if parent_id == session_id {
            return None;
        }
        let parent = inner.sessions.get(parent_id)?;
        if parent.summary.role != AgentRole::Steward
            || !self.comms.authorized_child(
                channel_id,
                session_id,
                parent_id,
                parent.summary.channel_id.as_deref()?,
            )
            || parent.summary.status == SessionStatus::Stopped
        {
            return None;
        }
        let child_handle = child
            .summary
            .handle
            .clone()
            .unwrap_or_else(|| session_id.to_string());
        Some((
            child_handle,
            ParentStewardTarget {
                parent_session_id: parent.summary.id.clone(),
                parent_handle: parent.summary.handle.clone(),
            },
        ))
    }

    pub(super) fn snapshot_child_room_rev(
        &self,
        session_id: &str,
        channel_id: &str,
    ) -> Option<u64> {
        let inner = self.inner.lock().unwrap();
        self.parent_steward(&inner, session_id, channel_id)?;
        self.comms.room_revision(channel_id)
    }

    pub(super) fn handoff_candidate(
        &self,
        inner: &SessionsInner,
        session_id: &str,
        stamp: TurnStamp,
        posted: &[DeliveryReport],
        assistant_text: &str,
        turn_error: Option<&str>,
    ) -> Option<ChildHandoff> {
        if stamp.audience == TurnAudience::Direct {
            return None;
        }
        let room_rev_before = stamp.before?;
        let channel_id = inner
            .sessions
            .get(session_id)?
            .summary
            .channel_id
            .as_deref()?;
        let (peer_handle, parent) = self.parent_steward(inner, session_id, channel_id)?;
        let errored = turn_error.is_some();
        if !errored && (stamp.origin.is_job() || crate::comms::coordination::silent(assistant_text))
        {
            return None;
        }
        let mentioned = stamp.audience == TurnAudience::Room
            && parent
                .parent_handle
                .as_deref()
                .is_some_and(|h| mentions_handle(assistant_text, h))
            && posted.iter().any(|r| {
                r.peer == parent.parent_session_id
                    && matches!(
                        r.delivery,
                        DeliveryOutcome::Managed(
                            TurnDisposition::Persisted
                                | TurnDisposition::Enqueued
                                | TurnDisposition::Deferred { .. }
                        )
                    )
            });
        if mentioned && !errored {
            tracing::debug!(child = session_id, parent = %parent.parent_session_id, reason = "mention admitted", "parent handoff suppressed");
            return None;
        }
        let mut excerpt = redact(assistant_text.trim().to_owned());
        if let Some(error) = turn_error {
            let detail = redact(error.trim().to_owned());
            let detail = if detail.is_empty() {
                "turn failed"
            } else {
                &detail
            };
            // Keep the failure visible even if the accompanying reply exceeds the preview.
            excerpt = if crate::comms::coordination::silent(&excerpt) || excerpt == detail {
                detail.to_owned()
            } else {
                format!("{detail}\n{excerpt}")
            };
        }
        Some(ChildHandoff {
            room: channel_id.into(),
            parent: parent.parent_session_id,
            before: room_rev_before,
            child_id: session_id.into(),
            turn_seq: stamp.seq,
            handle: peer_handle,
            failed: errored,
            excerpt,
        })
    }

    pub(super) fn has_pending_checkpoint_seed(&self, session_id: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(session_id)
            .is_some_and(|e| e.checkpoint_seed_pending && e.summary.active_checkpoint_id.is_some())
    }

    /// Atomically validate/fetch the owned checkpoint seed and clear `checkpoint_seed_pending`
    /// in SQLite BEFORE updating RAM; propagates storage/missing-seed errors cleanly.
    pub(super) fn consume_pending_checkpoint_seed(
        &self,
        session_id: &str,
    ) -> Result<Option<(String, Option<String>)>, String> {
        let mut inner = self.inner.lock().unwrap();
        let Some(entry) = inner.sessions.get_mut(session_id) else {
            return Ok(None);
        };
        if !entry.checkpoint_seed_pending {
            return Ok(None);
        }
        let Some(cp_id) = entry.summary.active_checkpoint_id.clone() else {
            return Err("Pending checkpoint seed has no active checkpoint ID.".into());
        };
        let Some(ref store) = self.store else {
            return Err("Durable state store unavailable for pending checkpoint seed.".into());
        };
        let seed = store.consume_pending_checkpoint_seed(session_id, &cp_id)?;
        entry.checkpoint_seed_pending = false;
        Ok(Some((seed, entry.guest_switch_note.take())))
    }

    pub(super) fn build_resume_replay_preamble(
        &self,
        session_id: &str,
        exclude_turn_seq: u64,
    ) -> Option<String> {
        let (active_cp, fallback_turns) = {
            let inner = self.inner.lock().unwrap();
            let entry = inner.sessions.get(session_id)?;
            let prior_turns: Vec<SessionTurn> = entry
                .turns
                .iter()
                .filter(|t| t.seq < exclude_turn_seq)
                .cloned()
                .collect();
            (entry.summary.active_checkpoint_id.clone(), prior_turns)
        };
        if let Some(ref store) = self.store {
            // Non-native ContextReplay fallback: use observation-masked durable frame projection,
            // excluding the just-claimed live turn so it is never duplicated and legacy v19
            // sessions without prior frames fall through cleanly to legacy turn history.
            let cfg = self.context_config_policy();
            let prior_brief = active_cp.as_deref().and_then(|id| {
                let cp = store.get_context_checkpoint(id).ok().flatten()?;
                if cp.session_id == session_id && !cp.brief.trim().is_empty() {
                    Some((cp.id, cp.brief))
                } else {
                    None
                }
            });
            let (digest_rev, digest_snapshot) = self
                .room_channel_for_session(session_id)
                .map(|ch| self.comms.room_digest_info(&ch))
                .unwrap_or((None, None));
            let opts = crate::store::context::SliceOptions {
                recent_full_frames: cfg.context.recent_full_frames,
                max_seed_tokens: cfg.context.max_seed_tokens,
                header_label: active_cp.clone().unwrap_or_else(|| "context-replay".into()),
                brief: None,
                prior_brief,
                pins: Some(self.snapshot_pins(session_id)),
                digest_rev,
                digest_snapshot,
                carry_pinned: true,
                exclude_turn_seq: Some(exclude_turn_seq),
            };
            if let Ok(proj) =
                store.slice_context_frames(session_id, active_cp.clone(), None, None, opts)
            {
                if !proj.frames.is_empty() {
                    return Some(proj.seed_text);
                }
            }
            if let Some(cp_id) = active_cp {
                if let Ok(Some(cp)) = store.get_context_checkpoint(&cp_id) {
                    if cp.session_id == session_id {
                        return Some(cp.projected_seed);
                    }
                }
            }
        }
        if fallback_turns.is_empty() {
            return None;
        }
        let recent: Vec<String> = fallback_turns
            .iter()
            .rev()
            .take(10)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .map(|t| {
                let mut body = t.text.clone();
                if body.len() > 800 {
                    let mut end = 800;
                    while end > 0 && !body.is_char_boundary(end) {
                        end -= 1;
                    }
                    body.truncate(end);
                    body.push('…');
                }
                format!("- [{}]: {}", t.role, body.replace('\n', " "))
            })
            .collect();
        Some(format!(
            "[resumed-session-context]\nYour previous process restarted; here are the latest turns from this session for continuity:\n{}",
            recent.join("\n")
        ))
    }
}
