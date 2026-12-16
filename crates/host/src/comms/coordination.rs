//! Managed notices live under the room mutation lock. The wake signal is only a hint:
//! neither a broadcast nor accepting a command consumes a notice.
use super::*;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct NoticeKey {
    pub(crate) room: String,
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

pub(crate) fn direct_header(msg: &ChannelMessage) -> String {
    format!(
        "[direct-message {source} #{seq} from @{sender}]\nYour answer stays in session history. Reply in this direct thread with (channels/send \"{source}\" \"...\") if needed.\n\n",
        source = msg.channel_id, seq = msg.seq, sender = msg.from_handle,
    )
}

impl Coordination {
    pub(crate) fn revision(&self) -> u64 {
        match self {
            Self::Direct { seq, .. } => *seq,
            Self::Watch { change, .. } => change.rev,
            Self::ChildEnded { turn_seq, .. } => *turn_seq,
            Self::Recovered { .. } => 1, // each fenced aggregate has a unique key
        }
    }

    pub(super) fn key(&self, room: &str, recipient: &str) -> NoticeKey {
        let cause = match self {
            Self::Direct { seq, .. } => format!("dm:{seq}"),
            Self::Watch { watch_id, .. } => watch_id.clone(),
            Self::ChildEnded {
                child_id, failed, ..
            } => format!("child:{child_id}:{failed}"),
            Self::Recovered { .. } => format!("recovery:{}", uuid::Uuid::new_v4()),
        };
        NoticeKey {
            room: match self {
                Self::Direct { source, .. } => source.clone(),
                _ => room.into(),
            },
            recipient: recipient.into(),
            cause,
        }
    }
}

#[derive(Clone)]
pub(super) struct Pending {
    pub(super) notice: Coordination,
    // Not durable. Hydration by itself is never a reason to start a writer.
    pub(super) wake: bool,
}

impl ChannelRecord {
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
                Coordination::Watch { .. } | Coordination::Direct { .. } => true,
            }
        });
    }
}

impl CommsInner {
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

    fn authorized(&self, key: &NoticeKey, home: Option<&str>) -> bool {
        if !self.active_home(&key.recipient, home) {
            return false;
        }
        let Some(ch) = self.channels.get(&key.room) else {
            return false;
        };
        let Some(p) = ch.pending.get(key) else {
            return false;
        };
        match &p.notice {
            Coordination::Direct { source, .. } => {
                source == &key.room && ch.direct_member(&key.recipient)
            }
            Coordination::Watch { .. } => {
                ch.is_open_room() && ch.archived_at.is_none() && ch.can_access(Some(&key.recipient))
            }
            Coordination::ChildEnded { child_id, .. } => {
                home == Some(&key.room) && ch.active_member(child_id)
            }
            Coordination::Recovered { children } => {
                home == Some(&key.room)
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

    pub(crate) fn authorized_notice(&self, key: &NoticeKey, home: Option<&str>) -> bool {
        self.inner.lock().unwrap().authorized(key, home)
    }

    pub(crate) fn pending_notices(&self) -> Vec<(NoticeKey, bool)> {
        let inner = self.inner.lock().unwrap();
        let mut pending: Vec<_> = inner
            .channels
            .values()
            .flat_map(|ch| ch.pending.iter())
            .collect();
        pending.sort_unstable_by_key(|(key, p)| (&key.room, p.notice.revision(), &key.recipient));
        pending
            .into_iter()
            .map(|(key, p)| (key.clone(), p.wake))
            .collect()
    }

    /// Only the oldest unclaimed DM in each thread may enter a writer. A
    /// fresh wake can therefore drain older messages hydrated without intent,
    /// but neither backpressure nor a writer replacement can reorder them.
    pub(crate) fn ready_notices(&self) -> Vec<(NoticeKey, bool)> {
        let mut heads = HashMap::new();
        let mut ready: Vec<(NoticeKey, bool)> = Vec::new();
        for (key, wake) in self.pending_notices() {
            if key.cause.starts_with("dm:") {
                let index = heads
                    .entry((key.room.clone(), key.recipient.clone()))
                    .or_insert(ready.len());
                if *index != ready.len() {
                    ready[*index].1 |= wake;
                    continue;
                }
            }
            ready.push((key, wake));
        }
        ready
    }

    // The child completion and its fallback have a single commit point. Even
    // when access is revoked mid-turn we must still finalize the child.
    pub(crate) fn commit_handoff(
        &self,
        room: &str,
        recipient: &str,
        notice: Coordination,
        commit: impl FnOnce(Option<StoreOp>) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        let Some(ch) = inner
            .channels
            .get_mut(room)
            .filter(|ch| ch.active_member(recipient))
        else {
            return commit(None);
        };
        if !matches!(&notice,Coordination::ChildEnded{child_id,..} if ch.active_member(child_id)) {
            return commit(None);
        }
        let key = notice.key(room, recipient);
        if ch
            .pending
            .get(&key)
            .is_some_and(|p| p.notice.revision() >= notice.revision())
        {
            return commit(None);
        }
        commit(Some(StoreOp::PutNotice(
            key.clone(),
            Box::new(notice.clone()),
        )))?;
        ch.pending.insert(key, Pending { notice, wake: true });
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
        let key = notice.key(room, recipient);
        if let Some(store) = &self.store {
            ops.push(StoreOp::PutNotice(key.clone(), Box::new(notice.clone())));
            store.commit(StoreOp::Atomic(ops))?;
        }
        ch.pending
            .retain(|_, p| !matches!(p.notice, Coordination::Recovered { .. }));
        ch.pending.insert(
            key.clone(),
            Pending {
                notice,
                wake: false,
            },
        );
        Ok(Some(key))
    }

    /// Caller holds sessions.inner. Resolve the *current* version, render and commit
    /// before advancing any cursor or releasing the channel mutation lock.
    pub(crate) fn claim_notice<T>(
        &self,
        key: &NoticeKey,
        home: Option<&str>,
        claim: impl FnOnce(ClaimContext<'_>) -> Result<T, String>,
    ) -> Result<Option<T>, String> {
        let mut inner = self.inner.lock().unwrap();
        if !inner.authorized(key, home) {
            return Ok(None);
        }
        let ch = inner.channels.get_mut(&key.room).unwrap();
        let notice = &ch.pending[key].notice;
        let mut consume = StoreOp::DeleteNotice(key.clone(), notice.revision());
        let mut message = None;
        let mut cursor = None;
        if let Coordination::Direct { seq, sender, .. } = notice {
            message = ch
                .messages
                .binary_search_by_key(seq, |m| m.seq)
                .ok()
                .map(|i| &ch.messages[i])
                .filter(|m| {
                    &m.from == sender && m.history.is_none() && !ch.unavailable_bodies.contains(seq)
                });
            if message.is_none() {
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
        let mut env = matches!(notice, Coordination::ChildEnded { .. }).then(|| ch.env.clone());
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
        for ch in inner.channels.values_mut() {
            ch.forget_notices(sid);
            ch.env.remove_watch(sid, "*")?;
        }
        Ok(())
    }
}
