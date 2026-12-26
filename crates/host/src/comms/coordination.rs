//! Managed notices live under the room mutation lock. The wake signal is only a hint:
//! neither a broadcast nor accepting a command consumes a notice.
use super::*;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct NoticeKey {
    pub(crate) room: Option<String>,
    pub(crate) recipient: String,
    pub(crate) cause: String,
}

impl NoticeKey {
    const JOBS: &str = "jobs";

    pub(crate) fn is_jobs(&self) -> bool {
        self.cause == Self::JOBS
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct InterruptedChild {
    pub(crate) id: String,
    pub(crate) seq: u64,
    pub(crate) parent: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InterruptedSelf {
    pub(crate) id: String,
    pub(crate) seq: u64,
    pub(crate) room: Option<String>,
}

#[derive(Clone, Debug)]
pub struct RecoveryFence {
    pub(crate) room: Option<String>,
    pub(crate) recipient: Option<(String, u64)>,
    pub(crate) children: Vec<InterruptedChild>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ChildReport {
    pub(crate) turn_seq: u64,
    pub(crate) failed: bool,
    pub(crate) excerpt: String,
}

const REPORT_BYTES: usize = 1024;
const EARLIER_REPORTS: usize = 7;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct OmittedReports {
    pub(crate) total: u64,
    pub(crate) errors: u64,
}

fn status_fields(binding: &RoomBinding) -> impl Iterator<Item = &str> {
    let fields = match &binding.kind {
        cant_protocol::daemon::RoomBindingKind::Value { value } => {
            [Some(value), value.get("status"), value.get("summary")]
        }
        _ => [None; 3],
    };
    fields.into_iter().flatten().filter_map(|v| v.as_str())
}

// Capture the same fields used as evidence of duplicate delivery, before a
// claimed watch can race a child final or a subsequent write to the binding.
pub(super) fn status_snapshot(binding: &RoomBinding) -> Option<String> {
    if !binding.key.ends_with("/status") {
        return None;
    }
    let fields: Vec<_> = status_fields(binding)
        .map(|s| {
            let (preview, clipped) = truncate_utf8(
                &crate::pool::runtime::redact(s.trim().to_owned()),
                REPORT_BYTES,
            );
            if clipped {
                format!(
                    "{preview} (see session history {})",
                    binding.owner_session_id
                )
            } else {
                preview
            }
        })
        .collect();
    (!fields.is_empty()).then(|| fields.join(" · "))
}

pub(crate) fn silent(text: &str) -> bool {
    matches!(text.trim(), "" | NO_REPLY)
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        snapshot: Option<String>,
        // Pinned at commit: this watch replaces or carries a child report.
        #[serde(default)]
        handoff: bool,
    },
    ChildEnded {
        child_id: String,
        turn_seq: u64,
        handle: String,
        failed: bool,
        excerpt: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        earlier: Vec<ChildReport>,
        #[serde(default)]
        omitted: OmittedReports,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        watch_rev: Option<u64>,
    },
    Recovered {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        self_seq: Option<u64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        children: Vec<InterruptedChild>,
    },
    /// Background jobs settled while the recipient was idle. Rendered from the
    /// job queue at claim time, so anything already delivered inline is skipped.
    Jobs,
    // In-memory interpretation of an unconsumed marker from a prior epoch.
    LostJobs,
}

pub(crate) const NO_REPLY: &str = "(no reply)";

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
        "[direct-message {source} #{seq} from @{sender}]\nYour answer stays in session history. If needed, send a direct reply to {source}.\n\n",
        source = msg.channel_id, seq = msg.seq, sender = msg.from_handle,
    )
}

impl Coordination {
    // Apply on restore as well: older rows may contain unbounded aggregates.
    fn limit_reports(&mut self) {
        let Self::ChildEnded {
            child_id,
            turn_seq,
            excerpt,
            earlier,
            omitted,
            ..
        } = self
        else {
            return;
        };
        let bound = |text: &mut String, seq| {
            if text.len() > REPORT_BYTES {
                let (preview, _) = truncate_utf8(text, REPORT_BYTES);
                *text = format!("{preview} (see session history {child_id}, turn {seq})");
            }
        };
        bound(excerpt, *turn_seq);
        // Reserve the latest report separately; prefer recent errors to old successes.
        if earlier.len() > EARLIER_REPORTS {
            let excess = earlier.len() - EARLIER_REPORTS;
            let mut errors = earlier
                .iter()
                .filter(|r| r.failed)
                .count()
                .saturating_sub(EARLIER_REPORTS);
            let mut successes = excess - errors;
            omitted.total += excess as u64;
            omitted.errors += errors as u64;
            earlier.retain(|r| {
                let discard = if r.failed {
                    &mut errors
                } else {
                    &mut successes
                };
                if *discard == 0 {
                    return true;
                }
                *discard -= 1;
                false
            });
            earlier.shrink_to_fit();
        }
        for report in earlier {
            bound(&mut report.excerpt, report.turn_seq);
        }
    }

    pub(crate) fn revision(&self) -> u64 {
        match self {
            Self::Direct { seq, .. } | Self::RoomPost { seq, .. } => *seq,
            Self::Prompt { order, .. } => *order,
            Self::Watch { change, .. } => change.rev,
            Self::ChildEnded { turn_seq, .. } => *turn_seq,
            Self::Recovered { .. } => 1, // each fenced aggregate has a unique key
            Self::Jobs | Self::LostJobs => 1, // at most one per recipient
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
            Self::Jobs | Self::LostJobs => NoticeKey::JOBS.into(),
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
    pub(super) fn restore((key, mut pending): (NoticeKey, Self)) -> (NoticeKey, Self) {
        if matches!(pending.notice, Coordination::Jobs) {
            pending.notice = Coordination::LostJobs;
        }
        pending.notice.limit_reports();
        (key, pending)
    }
    pub(super) fn new(mut notice: Coordination, order: u64) -> Self {
        notice.limit_reports();
        Self {
            wake: !matches!(notice, Coordination::Recovered { .. } | Coordination::Jobs),
            notice,
            order,
        }
    }
    pub(super) fn put(&self, key: &NoticeKey) -> StoreOp {
        StoreOp::PutNotice(key.clone(), Box::new(self.clone()))
    }
    pub(super) fn delete(&self, key: &NoticeKey) -> StoreOp {
        StoreOp::DeleteNotice(key.clone(), self.notice.revision())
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

impl ChannelRecord {
    /// Returns the child's `<handle>/status` binding and revision if updated
    /// during this turn (`binding.rev > before`).
    fn status_update(&self, child: &str, handle: &str, before: u64) -> Option<(&str, u64)> {
        let binding = self.env.child_status(child, handle)?;
        (binding.rev > before).then_some((&binding.key, binding.rev))
    }

    /// Unclaimed silent (non-failed) endings from `child`, optionally only those owed to `parent`.
    pub(super) fn idle_handoffs(&self, child: &str, parent: Option<&str>) -> Vec<NoticeKey> {
        self.pending
            .iter()
            .filter(|(k, p)| {
                parent.is_none_or(|id| k.recipient == id)
                    && matches!(&p.notice, Coordination::ChildEnded { child_id, failed: false, excerpt, .. } if child_id == child && silent(excerpt))
            })
            .map(|(k, _)| k.clone())
            .collect()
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
                Coordination::Recovered { self_seq, children } => {
                    children.retain(|c| c.id != sid && c.parent != sid);
                    self_seq.is_some() || !children.is_empty()
                }
                Coordination::Watch { .. }
                | Coordination::Direct { .. }
                | Coordination::Prompt { .. }
                | Coordination::RoomPost { .. }
                | Coordination::Jobs
                | Coordination::LostJobs => true,
            }
        });
    }
}

impl CommsInner {
    fn inbox(&mut self, home: Option<&str>) -> &mut HashMap<NoticeKey, Pending> {
        match home {
            Some(room) => &mut self.channels.get_mut(room).unwrap().pending,
            None => &mut self.headless,
        }
    }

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
                        &p.notice,
                        Coordination::Prompt {
                            audience: TurnAudience::Coordination,
                            ..
                        } | Coordination::Jobs
                            | Coordination::LostJobs
                    ) || matches!(
                        &p.notice,
                        Coordination::Recovered {
                            self_seq: Some(_),
                            children,
                        } if children.is_empty()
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
            Coordination::Jobs | Coordination::LostJobs => home == Some(room),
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
            Coordination::Recovered { self_seq, children } => {
                home == Some(room)
                    && (children.is_empty()
                        || session.role == cant_protocol::daemon::AgentRole::Steward)
                    && (self_seq.is_some()
                        || children
                            .iter()
                            .any(|c| ch.active_member(&c.id) && ch.active_member(&c.parent)))
            }
        }
    }
}

pub(crate) struct ClaimContext<'a> {
    pub notice: &'a Coordination,
    pub linked: Option<&'a Coordination>,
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
                wake: p.wake && !matches!(&p.notice, Coordination::ChildEnded { failed:false, excerpt, earlier, .. } if silent(excerpt) && earlier.is_empty()),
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
        inner.inbox(home).insert(key.clone(), pending);
        self.coordination_ready.notify_one();
        Ok(key)
    }

    /// A consumed batch must not look lost after restart. Serialize the empty
    /// check with staging and claim (room lock before the job queue lock).
    pub(crate) fn retire_job_wake(
        &self,
        sid: &str,
        jobs: &crate::jobs::JobManager,
    ) -> Result<(), String> {
        self.retire_job_wake_locked(&mut self.inner.lock().unwrap(), sid, jobs)
    }

    pub(super) fn retire_job_wake_locked(
        &self,
        inner: &mut CommsInner,
        sid: &str,
        jobs: &crate::jobs::JobManager,
    ) -> Result<(), String> {
        let Some(home) = inner.managed.get(sid).cloned() else {
            return Ok(());
        };
        let key = Coordination::Jobs.key(home.as_deref(), sid);
        let inbox = match home {
            Some(room) => {
                &mut inner
                    .channels
                    .get_mut(&room)
                    .ok_or("Job home unavailable")?
                    .pending
            }
            None => &mut inner.headless,
        };
        let Some(p) = inbox.get(&key) else {
            return Ok(());
        };
        if matches!(p.notice, Coordination::Jobs) && !jobs.has_active_notice(sid) {
            if let Some(store) = &self.store {
                store.commit(p.delete(&key))?;
            }
            inbox.remove(&key);
        }
        Ok(())
    }

    /// One pending wake per recipient, however many jobs settle before it runs.
    pub(crate) fn stage_jobs(
        &self,
        recipient: &str,
        home: Option<&str>,
        jobs: &crate::jobs::JobManager,
    ) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        if !inner.active_home(recipient, home) {
            return Ok(());
        }
        let key = Coordination::Jobs.key(home, recipient);
        if inner.inbox(home).contains_key(&key) || !jobs.has_active_notice(recipient) {
            return Ok(());
        }
        let order = inner.last_order + 1;
        let pending = Pending::new(Coordination::Jobs, order);
        if let Some(store) = &self.store {
            store.commit(pending.put(&key))?;
        }
        inner.last_order = order;
        inner.inbox(home).insert(key, pending);
        self.coordination_ready.notify_one();
        Ok(())
    }

    /// A child that begins a newer turn makes its earlier silent endings stale.
    /// Failures stay: a blocker is still owed to the parent.
    pub(crate) fn retire_idle_handoffs(&self, child: &str) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        let stale: Vec<(String, NoticeKey)> = inner
            .channels
            .iter()
            .flat_map(|(room, ch)| {
                ch.idle_handoffs(child, None)
                    .into_iter()
                    .map(move |k| (room.clone(), k))
            })
            .collect();
        if stale.is_empty() {
            return Ok(());
        }
        if let Some(store) = &self.store {
            let ops = stale
                .iter()
                .map(|(room, k)| inner.channels[room].pending[k].delete(k))
                .collect();
            store.commit(StoreOp::Atomic(ops))?;
        }
        for (room, k) in stale {
            tracing::debug!(child, recipient = %k.recipient, cause = %k.cause, reason = "newer turn", "pruning notice");
            inner.channels.get_mut(&room).unwrap().pending.remove(&k);
        }
        Ok(())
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
        // Keep the child row independently revocable. A pending watch can
        // claim it in the same transaction, but only with child authorization.
        let mut pin = None;
        let mut watch_rev = None;
        if let Some((binding, rev)) = ch.status_update(&child_id, &handle, before) {
            if !failed
                && ch
                    .claimed_watches
                    .get(&(binding.to_owned(), parent.clone()))
                    == Some(&rev)
            {
                return commit(None);
            }
            let watch = ch.pending.iter().find(|(key, p)| {
                key.recipient == parent
                    && matches!(
                        &p.notice, Coordination::Watch { change, .. }
                            if change.key == binding && change.rev == rev
                    )
            });
            if let Some((k, p)) = watch {
                let mut pinned = p.clone();
                if let Coordination::Watch { handoff, .. } = &mut pinned.notice {
                    *handoff = true;
                }
                if !failed {
                    commit(Some(pinned.put(k)))?;
                    let k = k.clone();
                    ch.pending.insert(k, pinned);
                    return Ok(());
                }
                pin = Some((k.clone(), pinned));
                watch_rev = Some(rev);
            }
        }
        let mut earlier = Vec::new();
        let mut omitted = OmittedReports::default();
        let mut superseded = Vec::new();
        for (key, pending) in &ch.pending {
            let Coordination::ChildEnded {
                child_id: child,
                turn_seq: seq,
                failed,
                excerpt,
                earlier: reports,
                omitted: prior,
                ..
            } = &pending.notice
            else {
                continue;
            };
            if key.recipient != parent || child != &child_id {
                continue;
            }
            if *seq >= turn_seq {
                return commit(None);
            }
            omitted.total += prior.total;
            omitted.errors += prior.errors;
            earlier.extend_from_slice(reports);
            if *failed || !silent(excerpt) {
                earlier.push(ChildReport {
                    turn_seq: *seq,
                    failed: *failed,
                    excerpt: excerpt.clone(),
                });
            }
            superseded.push(key.clone());
        }
        earlier.sort_by_key(|r| r.turn_seq);
        let notice = Coordination::ChildEnded {
            child_id,
            turn_seq,
            handle,
            failed,
            excerpt,
            earlier,
            watch_rev,
            omitted,
        };
        let key = notice.key(Some(&room), &parent);
        let pending = Pending::new(notice, order);
        let mut ops: Vec<StoreOp> = superseded.iter().map(|k| ch.pending[k].delete(k)).collect();
        ops.extend(pin.as_ref().map(|(k, p)| p.put(k)));
        ops.push(pending.put(&key));
        commit(Some(StoreOp::Atomic(ops)))?;
        if let Some((k, p)) = pin {
            ch.pending.insert(k, p);
        }
        for k in &superseded {
            ch.pending.remove(k);
        }
        ch.pending.insert(key, pending);
        inner.last_order = order;
        self.coordination_ready.notify_one();
        Ok(())
    }

    pub(crate) fn stage_recovery(
        &self,
        room: Option<&str>,
        recipient: &str,
        mut self_seq: Option<u64>,
        mut children: Vec<InterruptedChild>,
        still_self: impl Fn(u64) -> bool,
        still_child: impl Fn(&InterruptedChild) -> bool,
    ) -> Result<Option<NoticeKey>, String> {
        let mut inner = self.inner.lock().unwrap();
        let order = inner.last_order + 1;
        if let Some(seq) = self_seq {
            if !still_self(seq) {
                return Ok(None);
            }
        }
        let Some(room) = room else {
            if !children.is_empty() || self_seq.is_none() {
                return Ok(None);
            }
            let fence = RecoveryFence {
                room: None,
                recipient: self_seq.map(|seq| (recipient.into(), seq)),
                children: Vec::new(),
            };
            let mut ops = vec![StoreOp::FenceRecovery(fence)];
            for (key, pending) in &inner.headless {
                if key.recipient == recipient
                    && matches!(pending.notice, Coordination::Recovered { .. })
                {
                    ops.push(StoreOp::DeleteNotice(
                        key.clone(),
                        pending.notice.revision(),
                    ));
                }
            }
            let notice = Coordination::Recovered {
                self_seq,
                children: Vec::new(),
            };
            let key = notice.key(None, recipient);
            let pending = Pending::new(notice, order);
            if let Some(store) = &self.store {
                ops.push(pending.put(&key));
                store.commit(StoreOp::Atomic(ops))?;
            }
            inner.headless.retain(|k, p| {
                !(k.recipient == recipient && matches!(p.notice, Coordination::Recovered { .. }))
            });
            inner.headless.insert(key.clone(), pending);
            inner.last_order = order;
            return Ok(Some(key));
        };
        let Some(ch) = inner
            .channels
            .get_mut(room)
            .filter(|ch| ch.active_member(recipient))
        else {
            return Ok(None);
        };
        let eligible = |c: &InterruptedChild| {
            ch.active_member(&c.id) && ch.active_member(&c.parent) && still_child(c)
        };
        if (self_seq.is_none() && children.is_empty()) || !children.iter().all(&eligible) {
            return Ok(None);
        }
        // Fence only fresh interruptions. Fold valid, unclaimed summaries from
        // previous boots into the same turn without spending another attempt.
        let fence = RecoveryFence {
            room: Some(room.into()),
            recipient: self_seq.map(|seq| (recipient.into(), seq)),
            children: children.clone(),
        };
        let mut ops = vec![StoreOp::FenceRecovery(fence)];
        let replacing_children = !children.is_empty();
        let mut superseded = Vec::new();
        for (key, pending) in &ch.pending {
            let Coordination::Recovered {
                self_seq: old_self,
                children: old_children,
            } = &pending.notice
            else {
                continue;
            };
            let same_recipient = key.recipient == recipient;
            let fold_other_children = !same_recipient
                && replacing_children
                && old_self.is_none()
                && !old_children.is_empty();
            if !same_recipient && !fold_other_children {
                continue;
            }
            if same_recipient && self_seq.is_none() {
                self_seq = (*old_self).filter(|seq| still_self(*seq));
            }
            if same_recipient || fold_other_children {
                children.extend(old_children.iter().filter(|c| eligible(c)).cloned());
                superseded.push(key.clone());
                ops.push(StoreOp::DeleteNotice(
                    key.clone(),
                    pending.notice.revision(),
                ));
            }
        }
        children.sort_by(|a, b| a.id.cmp(&b.id));
        children.dedup_by(|a, b| a.id == b.id);
        let notice = Coordination::Recovered { self_seq, children };
        let key = notice.key(Some(room), recipient);
        let pending = Pending::new(notice, order);
        if let Some(store) = &self.store {
            ops.push(pending.put(&key));
            store.commit(StoreOp::Atomic(ops))?;
        }
        for old_key in superseded {
            ch.pending.remove(&old_key);
        }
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
        claim: impl FnOnce(ClaimContext<'_>) -> Result<Option<T>, String>,
    ) -> Result<Option<T>, String> {
        let mut inner = self.inner.lock().unwrap();
        if !inner.authorized(key, session) {
            return Ok(None);
        }
        let Some(room) = &key.room else {
            let notice = &inner.headless[key].notice;
            let value = claim(ClaimContext {
                notice,
                linked: None,
                label: "",
                delta: None,
                members: &BTreeSet::new(),
                message: None,
                consume: StoreOp::DeleteNotice(key.clone(), notice.revision()),
            })?;
            inner.headless.remove(key);
            return Ok(value);
        };
        let ch = &inner.channels[room];
        let link = match &ch.pending[key].notice {
            Coordination::Watch {
                change,
                handoff: true,
                ..
            } => ch.pending.iter().find_map(|(k, p)| {
                let linked = matches!(
                    &p.notice, Coordination::ChildEnded { child_id, watch_rev: Some(rev), .. }
                        if *rev == change.rev && *child_id == change.by_session_id
                );
                (linked && inner.authorized(k, session)).then(|| k.clone())
            }),
            _ => None,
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
        let linked = if let Some(k) = &link {
            consume = StoreOp::Atomic(vec![consume, ch.pending[k].delete(k)]);
            Some(&ch.pending[k].notice)
        } else {
            None
        };
        let value = claim(ClaimContext {
            notice,
            linked,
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
        // Dropping an obsolete ending must not acknowledge an unseen room delta.
        if let Some(env) = env.filter(|_| value.is_some()) {
            ch.env = env;
        }
        ch.pending.remove(key);
        if let Some(k) = link {
            ch.pending.remove(&k);
        }
        Ok(value)
    }

    /// Prune already-seen or pre-checkpoint pending watch notices for `recipient`
    /// in `room` when rotating to a checkpoint. Keeps post-checkpoint watches and
    /// any watch linked to a failed child report.
    pub(crate) fn reconcile_watches_on_rotation(
        &self,
        recipient: &str,
        room: &str,
        digest_rev: Option<u64>,
    ) -> usize {
        let mut inner = self.inner.lock().unwrap();
        let Some(ch) = inner.channels.get_mut(room) else {
            return 0;
        };
        let has_digest = ch.env.has_binding("room/digest");
        let mut to_remove: Vec<(NoticeKey, Option<(String, u64)>)> = Vec::new();
        let mut pruned_watches: Vec<(String, u64)> = Vec::new();
        for (key, pending) in &ch.pending {
            if key.recipient != recipient {
                continue;
            }
            let Coordination::Watch { change, .. } = &pending.notice else {
                continue;
            };
            let already_read = ch
                .env
                .read_rev(recipient, &change.key)
                .is_some_and(|r| r >= change.rev);
            let covered_by_digest = has_digest && digest_rev.is_some_and(|d| change.rev <= d);
            if !already_read && !covered_by_digest {
                continue;
            }
            let failed_link = ch.pending.iter().any(|(ck, cp)| {
                ck.recipient == recipient
                    && matches!(
                        &cp.notice,
                        Coordination::ChildEnded {
                            child_id,
                            watch_rev: Some(rev),
                            failed: true,
                            ..
                        } if *rev == change.rev && *child_id == change.by_session_id
                    )
            });
            if failed_link {
                continue;
            }
            to_remove.push((key.clone(), Some((change.key.clone(), change.rev))));
            pruned_watches.push((change.by_session_id.clone(), change.rev));
        }
        let mut removed = 0usize;
        if !to_remove.is_empty() {
            // Also prune any non-failed ChildEnded linked to a pruned watch revision.
            for (key, pending) in &ch.pending {
                if key.recipient != recipient {
                    continue;
                }
                if let Coordination::ChildEnded {
                    child_id,
                    watch_rev: Some(rev),
                    failed: false,
                    ..
                } = &pending.notice
                {
                    if pruned_watches
                        .iter()
                        .any(|(cid, wrev)| cid == child_id && wrev == rev)
                    {
                        to_remove.push((key.clone(), None));
                    }
                }
            }
            let ops: Vec<StoreOp> = to_remove
                .iter()
                .filter_map(|(k, _)| ch.pending.get(k).map(|p| p.delete(k)))
                .collect();
            let commit_ok = match &self.store {
                Some(store) => match store.commit(StoreOp::Atomic(ops)) {
                    Ok(()) => true,
                    Err(err) => {
                        tracing::warn!(%recipient, %room, %err, "failed to prune pre-checkpoint watches on rotation");
                        false
                    }
                },
                None => true,
            };
            if commit_ok {
                for (k, watch_meta) in to_remove {
                    if ch.pending.remove(&k).is_some() {
                        removed += 1;
                    }
                    if let Some((binding_key, rev)) = watch_meta {
                        let entry = ch
                            .claimed_watches
                            .entry((binding_key, recipient.to_owned()))
                            .or_insert(0);
                        *entry = (*entry).max(rev);
                    }
                }
            }
        }
        // Coalesce any remaining post-checkpoint duplicate watches for the same (key, rev).
        let mut remaining_watches: Vec<(NoticeKey, u64, String, u64)> = ch
            .pending
            .iter()
            .filter_map(|(k, p)| {
                if k.recipient != recipient {
                    return None;
                }
                let Coordination::Watch { change, .. } = &p.notice else {
                    return None;
                };
                Some((k.clone(), p.order, change.key.clone(), change.rev))
            })
            .collect();
        remaining_watches.sort_by(|a, b| (a.1, &a.0.cause).cmp(&(b.1, &b.0.cause)));
        let mut seen: HashMap<(String, u64), NoticeKey> = HashMap::new();
        let mut dup_keys: Vec<(NoticeKey, NoticeKey)> = Vec::new();
        for (k, _, bkey, rev) in remaining_watches {
            if let Some(keeper) = seen.get(&(bkey.clone(), rev)) {
                dup_keys.push((k, keeper.clone()));
            } else {
                seen.insert((bkey, rev), k);
            }
        }
        if !dup_keys.is_empty() {
            let mut dedup_ops = Vec::new();
            let mut merged_updates: Vec<(NoticeKey, Pending)> = Vec::new();
            for (dup, keeper) in &dup_keys {
                if let Some(dup_p) = ch.pending.get(dup) {
                    dedup_ops.push(dup_p.delete(dup));
                    if let Coordination::Watch {
                        handoff: dup_handoff,
                        note: dup_note,
                        ..
                    } = &dup_p.notice
                    {
                        let mut updated = merged_updates
                            .iter()
                            .find(|(k, _)| k == keeper)
                            .map(|(_, p)| p.clone())
                            .or_else(|| ch.pending.get(keeper).cloned())
                            .unwrap();
                        let mut changed = false;
                        if let Coordination::Watch { handoff, note, .. } = &mut updated.notice {
                            if *dup_handoff && !*handoff {
                                *handoff = true;
                                changed = true;
                            }
                            if note.is_none() && dup_note.is_some() {
                                *note = dup_note.clone();
                                changed = true;
                            }
                        }
                        if changed {
                            if let Some((_, slot)) =
                                merged_updates.iter_mut().find(|(k, _)| k == keeper)
                            {
                                *slot = updated;
                            } else {
                                merged_updates.push((keeper.clone(), updated));
                            }
                        }
                    }
                }
            }
            for (k, p) in &merged_updates {
                dedup_ops.push(p.put(k));
            }
            let commit_ok = match &self.store {
                Some(store) => store.commit(StoreOp::Atomic(dedup_ops)).is_ok(),
                None => true,
            };
            if commit_ok {
                for (dup, _) in dup_keys {
                    if ch.pending.remove(&dup).is_some() {
                        removed += 1;
                    }
                }
                for (k, p) in merged_updates {
                    ch.pending.insert(k, p);
                }
            }
        }
        removed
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
