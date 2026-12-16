//! Managed notices live under the room mutation lock. The wake signal is only a hint:
//! neither a broadcast nor accepting a command consumes a notice.
use super::*;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct NoticeKey {
    pub(crate) room: Option<String>,
    pub(crate) recipient: String,
    pub(crate) cause: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct InterruptedChild {
    pub(crate) id: String,
    pub(crate) seq: u64,
    pub(crate) parent: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum Coordination {
    RoomPost {
        room: String,
        seq: u64,
        sender: String,
        audience: TurnAudience,
    },
    Prompt {
        prompt_id: String,
        order: u64,
        prompt: String,
        audience: TurnAudience,
    },
    Direct {
        source: String,
        seq: u64,
        sender: String,
    },
    Watch {
        watch_id: String,
        change: Box<RoomEnvChange>,
        note: Option<String>,
        count: u64,
        // This exact payload replaced a child-ended notification at commit.
        #[serde(default)]
        handoff: bool,
    },
    ChildEnded {
        child_id: String,
        turn_seq: u64,
        handle: String,
        failed: bool,
        excerpt: String,
    },
    Recovered {
        children: Vec<InterruptedChild>,
    },
}

pub(crate) fn room_header(msg: &ChannelMessage) -> String {
    let Some(origin) = &msg.origin else {
        return format!("[{}]: ", msg.from_handle);
    };
    let source = origin.channel_name.as_deref().unwrap_or(&origin.channel_id);
    let label = if origin.is_hub { "hub " } else { "" };
    format!("[{label}#{source} · @{}]: ", msg.from_handle)
}

pub(crate) fn direct_header(msg: &ChannelMessage) -> String {
    format!(
        "[direct-message {source} #{seq} from @{sender}]\nYour answer stays in session history. Reply in this direct thread with (channels/send \"{source}\" \"...\") if needed.\n\n",
        source = msg.channel_id, seq = msg.seq, sender = msg.from_handle,
    )
}

impl Coordination {
    pub(crate) fn revision(&self) -> u64 {
        match self {
            Self::Direct { seq, .. } | Self::RoomPost { seq, .. } => *seq,
            Self::Prompt { order, .. } => *order,
            Self::Watch { change, .. } => change.rev,
            Self::ChildEnded { turn_seq, .. } => *turn_seq,
            Self::Recovered { .. } => 1, // each fenced aggregate has a unique key
        }
    }

    pub(super) fn key(&self, room: Option<&str>, recipient: &str) -> NoticeKey {
        let cause = match self {
            Self::RoomPost { seq, .. } => format!("room:{seq}"),
            Self::Prompt {
                order, prompt_id, ..
            } => format!("prompt:{order:020}:{prompt_id}"),
            Self::Direct { seq, .. } => format!("dm:{seq}"),
            Self::Watch {
                watch_id, change, ..
            } => format!("{watch_id}:{}", change.rev),
            Self::ChildEnded {
                child_id, turn_seq, ..
            } => format!("child:{child_id}:{turn_seq}"),
            Self::Recovered { .. } => format!("recovery:{}", uuid::Uuid::new_v4()),
        };
        NoticeKey {
            room: room.map(str::to_owned),
            recipient: recipient.into(),
            cause,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Pending {
    pub(crate) notice: Coordination,
    pub(crate) wake: bool,
    // Stable across restart, independent of room sequence and binding revision.
    pub(crate) order: u64,
}

// Scheduling metadata only; a scan never copies a pending prompt body.
pub(crate) struct Offer {
    pub key: NoticeKey,
    pub wake: bool,
    pub lane: Lane,
}

#[derive(PartialEq)]
pub(crate) enum Lane {
    Direct,
    Input,
    Notice,
}

impl Pending {
    pub(super) fn new(notice: Coordination, order: u64) -> Self {
        Self {
            wake: !matches!(notice, Coordination::Recovered { .. }),
            notice,
            order,
        }
    }
    pub(super) fn put(&self, key: &NoticeKey) -> StoreOp {
        StoreOp::PutNotice(key.clone(), Box::new(self.clone()))
    }
}

/// A candidate, not a notice: only the room-locked decision may turn it
/// into a fallback or rely on a specific committed watch payload instead.
pub(crate) struct ChildHandoff {
    pub room: String,
    pub parent: String,
    pub before: u64,
    pub child_id: String,
    pub turn_seq: u64,
    pub handle: String,
    pub failed: bool,
    pub excerpt: String,
}

enum WatchProof<'a> {
    Claimed,
    Pending(&'a NoticeKey, &'a mut Pending),
}

impl ChannelRecord {
    fn watch_proof(
        &mut self,
        child: &str,
        handle: &str,
        parent: &str,
        before: u64,
    ) -> Option<WatchProof<'_>> {
        let (binding, revision) = self.env.child_status(child, handle)?;
        if revision <= before {
            return None;
        }
        if self.claimed_watches.get(&(binding.clone(), parent.into())) == Some(&revision) {
            return Some(WatchProof::Claimed);
        }
        self.pending.iter_mut().find_map(|(k, p)| {
            if k.recipient == parent
                && matches!(&p.notice, Coordination::Watch { change, .. }
                if change.key == binding && change.rev == revision)
            {
                Some(WatchProof::Pending(k, p))
            } else {
                None
            }
        })
    }

    pub(super) fn active_member(&self, sid: &str) -> bool {
        self.is_open_room()
            && self.archived_at.is_none()
            && self.can_access(Some(sid))
            && self.members.contains(sid)
    }

    pub(super) fn direct_member(&self, sid: &str) -> bool {
        self.kind == ChannelKind::Direct
            && !self.closed
            && self.archived_at.is_none()
            && self.can_access(Some(sid))
            && self.members.contains(sid)
    }

    pub(super) fn forget_notices(&mut self, sid: &str) {
        self.claimed_watches
            .retain(|(_, watcher), _| watcher != sid);
        self.pending.retain(|k, p| {
            if k.recipient == sid {
                return false;
            }
            match &mut p.notice {
                Coordination::ChildEnded { child_id, .. } => child_id != sid,
                Coordination::Recovered { children } => {
                    children.retain(|c| c.id != sid && c.parent != sid);
                    !children.is_empty()
                }
                Coordination::Watch { .. }
                | Coordination::Direct { .. }
                | Coordination::Prompt { .. }
                | Coordination::RoomPost { .. } => true,
            }
        });
    }
}

impl CommsInner {
    // All reservations stay in pending until claimed. A watch can replace
    // only its own tail, never step across a later item in another channel.
    pub(super) fn pending_tail(&self, recipient: &str) -> Option<(&NoticeKey, &Pending)> {
        self.channels
            .values()
            .flat_map(|ch| &ch.pending)
            .chain(&self.headless)
            .filter(|(k, _)| k.recipient == recipient)
            .max_by_key(|(k, p)| (p.order, &k.cause))
    }

    /// Closure is the synchronization point with GC: only closed rooms can be
    /// collected. Retire their dependents before releasing the mutation lock.
    pub(super) fn retire_home(&mut self, room: &str) {
        for (sid, home) in &self.managed {
            if home.as_deref() != Some(room) {
                continue;
            }
            for ch in self.channels.values_mut() {
                ch.forget_notices(sid);
                let _ = ch.env.remove_watch(sid, "*");
            }
        }
    }

    pub(super) fn active_home(&self, sid: &str, home: Option<&str>) -> bool {
        home.is_none_or(|id| {
            self.channels
                .get(id)
                .is_some_and(|ch| ch.active_member(sid))
        })
    }

    fn authorized(&self, key: &NoticeKey, session: &SessionSummary) -> bool {
        let home = session.channel_id.as_deref();
        if session.id != key.recipient
            || matches!(
                session.status,
                SessionStatus::Stopped | SessionStatus::Error
            )
            || !self.active_home(&key.recipient, home)
        {
            return false;
        }
        let Some(room) = key.room.as_deref() else {
            return home.is_none()
                && self.headless.get(key).is_some_and(|p| {
                    matches!(
                        p.notice,
                        Coordination::Prompt {
                            audience: TurnAudience::Coordination,
                            ..
                        }
                    )
                });
        };
        let Some(ch) = self.channels.get(room) else {
            return false;
        };
        let Some(p) = ch.pending.get(key) else {
            return false;
        };
        match &p.notice {
            Coordination::Direct { source, .. } => {
                source == room && ch.direct_member(&key.recipient)
            }
            Coordination::Prompt { audience, .. } => {
                home == Some(room) && *audience == TurnAudience::Coordination
            }
            Coordination::RoomPost {
                room: source,
                audience,
                ..
            } => home == Some(room) && source == room && *audience != TurnAudience::Direct,
            Coordination::Watch { .. } => {
                ch.is_open_room() && ch.archived_at.is_none() && ch.can_access(Some(&key.recipient))
            }
            Coordination::ChildEnded { child_id, .. } => {
                session.role == cant_protocol::daemon::AgentRole::Steward
                    && home.is_some()
                    && ch.active_member(child_id)
                    && ch.can_access(Some(&key.recipient))
            }
            Coordination::Recovered { children } => {
                home == Some(room)
                    && children
                        .iter()
                        .any(|c| ch.active_member(&c.id) && ch.active_member(&c.parent))
            }
        }
    }
}

pub(crate) struct ClaimContext<'a> {
    pub notice: &'a Coordination,
    pub label: &'a str,
    pub delta: Option<String>,
    pub members: &'a BTreeSet<String>,
    pub message: Option<&'a ChannelMessage>,
    pub consume: StoreOp,
}

impl CommsHub {
    pub(crate) fn register_managed(&self, sid: &str, home: Option<&str>) {
        self.inner
            .lock()
            .unwrap()
            .managed
            .insert(sid.to_owned(), home.map(str::to_owned));
    }

    pub(crate) fn authorized_members(&self, room: &str, ids: &[&str]) -> bool {
        self.inner
            .lock()
            .unwrap()
            .channels
            .get(room)
            .is_some_and(|ch| ids.iter().all(|id| ch.active_member(id)))
    }

    pub(crate) fn authorized_notice(&self, key: &NoticeKey, session: &SessionSummary) -> bool {
        self.inner.lock().unwrap().authorized(key, session)
    }

    pub(crate) fn pending_notices(&self) -> Vec<Offer> {
        let inner = self.inner.lock().unwrap();
        let mut pending: Vec<_> = inner
            .channels
            .values()
            .flat_map(|ch| ch.pending.iter())
            .chain(inner.headless.iter())
            .collect();
        pending.sort_unstable_by_key(|(key, p)| (p.order, &key.recipient, &key.cause));
        pending
            .into_iter()
            .map(|(key, p)| Offer {
                key: key.clone(),
                wake: p.wake,
                lane: match &p.notice {
                    Coordination::Direct { .. } => Lane::Direct,
                    Coordination::Prompt { .. } | Coordination::RoomPost { .. } => Lane::Input,
                    _ => Lane::Notice,
                },
            })
            .collect()
    }

    pub(crate) fn stage_prompt(
        &self,
        recipient: &str,
        home: Option<&str>,
        prompt: String,
    ) -> Result<NoticeKey, String> {
        let mut inner = self.inner.lock().unwrap();
        if !inner.active_home(recipient, home) {
            return Err("Session home room is no longer available".into());
        }
        if self
            .store
            .as_ref()
            .is_some_and(|store| prompt.len() > store.max_blob_bytes)
        {
            return Err("Prompt exceeds lossless storage limit".into());
        }
        let prompt = crate::pool::runtime::redact(prompt);
        let order = inner.last_order + 1;
        let notice = Coordination::Prompt {
            prompt_id: uuid::Uuid::new_v4().to_string(),
            order,
            prompt,
            audience: TurnAudience::Coordination,
        };
        let key = notice.key(home, recipient);
        let pending = Pending::new(notice, order);
        if let Some(store) = &self.store {
            store.commit(pending.put(&key))?;
        }
        inner.last_order = order;
        match home {
            Some(room) => &mut inner.channels.get_mut(room).unwrap().pending,
            None => &mut inner.headless,
        }
        .insert(key.clone(), pending);
        self.coordination_ready.notify_one();
        Ok(key)
    }

    pub(crate) fn authorized_child(
        &self,
        room: &str,
        child: &str,
        parent: &str,
        home: &str,
    ) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.active_home(parent, Some(home))
            && inner
                .channels
                .get(room)
                .is_some_and(|ch| ch.active_member(child) && ch.can_access(Some(parent)))
    }

    // The child completion and its fallback have a single commit point. Even
    // when access is revoked mid-turn we must still finalize the child.
    pub(crate) fn commit_handoff(
        &self,
        candidate: ChildHandoff,
        commit: impl FnOnce(Option<StoreOp>) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        let ChildHandoff {
            room,
            parent,
            before,
            child_id,
            handle,
            turn_seq,
            failed,
            excerpt,
        } = candidate;
        let Some(Some(home)) = inner.managed.get(&parent) else {
            return commit(None);
        };
        if !inner.active_home(&parent, Some(home)) {
            return commit(None);
        }
        let order = inner.last_order + 1;
        let Some(ch) = inner
            .channels
            .get_mut(&room)
            .filter(|ch| ch.can_access(Some(&parent)) && ch.active_member(&child_id))
        else {
            return commit(None);
        };
        // Hold the room lock across proof validation and turn release. A
        // pending proof becomes immutable in the very same SQLite transaction.
        if !failed {
            if let Some(proof) = ch.watch_proof(&child_id, &handle, &parent, before) {
                tracing::debug!(child = %child_id, parent = %parent, before, reason = "watch proof", "parent handoff suppressed");
                return match proof {
                    WatchProof::Claimed => commit(None),
                    WatchProof::Pending(key, pending) => {
                        let mut pinned = pending.clone();
                        if let Coordination::Watch { handoff, .. } = &mut pinned.notice {
                            *handoff = true;
                        }
                        commit(Some(pinned.put(key)))?;
                        *pending = pinned;
                        Ok(())
                    }
                };
            }
        }
        tracing::debug!(child = %child_id, parent = %parent, before, failed, "staging parent handoff");
        let notice = Coordination::ChildEnded {
            child_id,
            turn_seq,
            handle,
            failed,
            excerpt,
        };
        let key = notice.key(Some(&room), &parent);
        if ch.pending.contains_key(&key) {
            return commit(None);
        }
        let pending = Pending::new(notice, order);
        commit(Some(pending.put(&key)))?;
        ch.pending.insert(key, pending);
        inner.last_order = order;
        self.coordination_ready.notify_one();
        Ok(())
    }

    pub(crate) fn stage_recovery(
        &self,
        room: &str,
        recipient: &str,
        mut children: Vec<InterruptedChild>,
        still_interrupted: impl Fn(&InterruptedChild) -> bool,
    ) -> Result<Option<NoticeKey>, String> {
        let mut inner = self.inner.lock().unwrap();
        let order = inner.last_order + 1;
        let Some(ch) = inner
            .channels
            .get_mut(room)
            .filter(|ch| ch.active_member(recipient))
        else {
            return Ok(None);
        };
        let eligible = |c: &InterruptedChild| {
            ch.active_member(&c.id) && ch.active_member(&c.parent) && still_interrupted(c)
        };
        if children.is_empty() || !children.iter().all(&eligible) {
            return Ok(None);
        }
        // Fence only fresh interruptions. Fold valid, unclaimed summaries from
        // previous boots into the same turn without spending another attempt.
        let mut ops = vec![StoreOp::FenceRecovery(room.into(), children.clone())];
        for (key, pending) in &ch.pending {
            if let Coordination::Recovered { children: old } = &pending.notice {
                children.extend(old.iter().filter(|c| eligible(c)).cloned());
                ops.push(StoreOp::DeleteNotice(
                    key.clone(),
                    pending.notice.revision(),
                ));
            }
        }
        children.sort_by(|a, b| a.id.cmp(&b.id));
        children.dedup_by(|a, b| a.id == b.id);
        let notice = Coordination::Recovered { children };
        let key = notice.key(Some(room), recipient);
        let pending = Pending::new(notice, order);
        if let Some(store) = &self.store {
            ops.push(pending.put(&key));
            store.commit(StoreOp::Atomic(ops))?;
        }
        ch.pending
            .retain(|_, p| !matches!(p.notice, Coordination::Recovered { .. }));
        ch.pending.insert(key.clone(), pending);
        inner.last_order = order;
        Ok(Some(key))
    }

    /// Caller holds sessions.inner. Resolve the *current* version, render and commit
    /// before advancing any cursor or releasing the channel mutation lock.
    pub(crate) fn claim_notice<T>(
        &self,
        key: &NoticeKey,
        session: &SessionSummary,
        claim: impl FnOnce(ClaimContext<'_>) -> Result<T, String>,
    ) -> Result<Option<T>, String> {
        let mut inner = self.inner.lock().unwrap();
        if !inner.authorized(key, session) {
            return Ok(None);
        }
        let Some(room) = &key.room else {
            let notice = &inner.headless[key].notice;
            let value = claim(ClaimContext {
                notice,
                label: "",
                delta: None,
                members: &BTreeSet::new(),
                message: None,
                consume: StoreOp::DeleteNotice(key.clone(), notice.revision()),
            })?;
            inner.headless.remove(key);
            return Ok(Some(value));
        };
        let ch = inner.channels.get_mut(room).unwrap();
        let notice = &ch.pending[key].notice;
        let mut consume = StoreOp::DeleteNotice(key.clone(), notice.revision());
        let mut message = None;
        let mut cursor = None;
        if let Coordination::Direct { seq, sender, .. }
        | Coordination::RoomPost { seq, sender, .. } = notice
        {
            message = ch
                .messages
                .binary_search_by_key(seq, |m| m.seq)
                .ok()
                .map(|i| &ch.messages[i])
                .filter(|m| {
                    &m.from == sender && m.history.is_none() && !ch.unavailable_bodies.contains(seq)
                });
            if message.is_none() {
                tracing::warn!(recipient = %key.recipient, cause = %key.cause, reason = "source unavailable", "pruning notice");
                if let Some(store) = &self.store {
                    store.commit(consume)?;
                }
                ch.pending.remove(key);
                self.coordination_ready.notify_one();
                return Ok(None);
            }
            let mut row = ch.to_row();
            let notified = row
                .notified_cursors
                .entry(key.recipient.clone())
                .or_default();
            *notified = (*notified).max(*seq);
            cursor = Some(*notified);
            consume = StoreOp::Atomic(vec![consume, StoreOp::UpsertChannel(row)]);
        }
        let label = ch.room_label();
        let mut env = matches!(
            notice,
            Coordination::ChildEnded { .. } | Coordination::RoomPost { .. }
        )
        .then(|| ch.env.clone());
        let delta = env
            .as_mut()
            .and_then(|e| e.take_delta(&key.recipient, &label));
        let value = claim(ClaimContext {
            notice,
            label: &label,
            delta,
            members: &ch.members,
            message,
            consume,
        })?;
        if let Coordination::Watch { change, .. } = notice {
            ch.claimed_watches
                .insert((change.key.clone(), key.recipient.clone()), change.rev);
        }
        if let Some(seq) = cursor {
            ch.notified_cursors.insert(key.recipient.clone(), seq);
            self.coordination_ready.notify_one();
        }
        if let Some(env) = env {
            ch.env = env;
        }
        ch.pending.remove(key);
        Ok(Some(value))
    }

    pub(crate) fn reset_coordination(
        &self,
        sid: &str,
        reset: impl FnOnce() -> Result<(), String>,
    ) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        reset()?;
        inner.headless.retain(|k, _| k.recipient != sid);
        for ch in inner.channels.values_mut() {
            ch.forget_notices(sid);
            ch.env.remove_watch(sid, "*")?;
        }
        Ok(())
    }
}
