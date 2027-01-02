use super::{
    command::{Action, Renewal, Reply, Request},
    *,
};
use std::time::Duration;
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::Instant,
};
use uuid::Uuid;

type Latest = watch::Sender<Arc<PoolSnapshot>>;

#[derive(Clone)]
enum BindingGrant {
    New(String),
    Rebind {
        session_id: String,
        restore_state: SlotState,
    },
}

struct Grant {
    credential: LeaseGrant,
    binding: Option<BindingGrant>,
}

pub(super) struct Actor {
    repo: Arc<Repository>,
    store: Arc<StateStore>,
    backend: Arc<dyn PoolBackend>,
    root: Arc<root::RootLock>,
    slots: Vec<SlotRecord>,
}

fn ttl(ms: u64) -> Result<Duration> {
    if !(1..=86_400_000).contains(&ms) {
        return Err(PoolError::InvalidRequest);
    }
    Ok(Duration::from_millis(ms))
}

fn hash(lease: &LeaseId) -> blake3::Hash {
    blake3::hash(lease.0.as_bytes())
}

impl SlotRecord {
    fn summary(&self) -> SlotSummary {
        let mut state = self.state.clone();
        if let SlotState::Leased { task, .. }
        | SlotState::ReadyToLand { task, .. }
        | SlotState::Dirty { task, .. } = &mut state
        {
            // Keep the full task in the journal, never an unbounded/escaped
            // control string in a live snapshot.
            if task.len() > 256 {
                let mut end = 253;
                while !task.is_char_boundary(end) {
                    end -= 1;
                }
                task.truncate(end);
                task.push('…');
            }
            *task = task.replace(char::is_control, " ");
        }
        let observed = self
            .observed
            .as_ref()
            .filter(|_| !self.unverified_lineage());
        SlotSummary {
            id: self.id.clone(),
            version: self.version,
            path: self.path.clone(),
            state,
            base_rev: self.anchor.as_ref().map(|a| a.base_rev.clone()),
            head_rev: observed.map(|o| o.head.clone()),
            head_subject: observed
                .filter(|_| !matches!(self.state, SlotState::Idle))
                .and_then(|o| o.head_subject.clone()),
            head_label: observed.and_then(|o| o.head_label.clone()),
            ahead: observed.map(|o| o.ahead),
            observed_at_ms: observed.and(self.observed_at_ms),
            busy: self.busy,
            sccache: self.sccache,
            node_id: None,
            node_name: None,
            node_labels: Vec::new(),
            node_status: None,
        }
    }

    fn unverified_lineage(&self) -> bool {
        matches!(
            self.state,
            SlotState::Dirty {
                reason: DirtyReason::Unsafe | DirtyReason::Missing,
                ..
            }
        )
    }

    async fn failed_inspection(
        &mut self,
        repo: &Repository,
        backend: &dyn PoolBackend,
        error: PoolError,
    ) {
        if error == PoolError::RecoveryRequired {
            self.dirty(DirtyReason::Incomplete);
            return;
        }
        self.dirty(if error == PoolError::NotFound {
            DirtyReason::Missing
        } else {
            DirtyReason::Unsafe
        });
        // Keep the last verified observation for refresh/lineage. A separate
        // read-only inventory can authorize discard, never land or reuse.
        self.discard_review = backend.review_discard(repo, self).await.ok();
    }

    fn quarantined(&self) -> bool {
        matches!(
            self.state,
            SlotState::Dirty {
                reason: DirtyReason::WriterUnverified | DirtyReason::Incomplete,
                ..
            }
        )
    }

    fn owner_task(&self) -> (LeaseOwner, String) {
        match &self.state {
            SlotState::Leased { owner, task, .. }
            | SlotState::Dirty {
                last_owner: owner,
                task,
                ..
            }
            | SlotState::ReadyToLand {
                last_owner: owner,
                task,
                ..
            } => (owner.clone(), task.clone()),
            SlotState::Idle => {
                let anchor = self.anchor.as_ref().expect("validated idle anchor");
                (anchor.last_owner.clone(), anchor.task.clone())
            }
        }
    }

    fn dirty(&mut self, reason: DirtyReason) {
        self.discard_review = None;
        let (last_owner, task) = self.owner_task();
        self.state = SlotState::Dirty {
            last_owner,
            task,
            reason,
        };
        self.deadline = None;
    }

    fn observe(&mut self, observed: Observed) {
        self.discard_review = None;
        let (last_owner, task) = self.owner_task();
        let anchor = self.anchor.as_mut().expect("validated anchor");
        self.state = if let Some(reason) = observed.dirty {
            SlotState::Dirty {
                last_owner,
                task,
                reason,
            }
        } else if observed.ahead > 0 {
            SlotState::ReadyToLand {
                last_owner,
                task,
                base_ref: anchor.base_ref.clone(),
                head_rev: observed.head.clone(),
                commit_count: observed.ahead,
            }
        } else {
            SlotState::Idle
        };
        self.observed = Some(observed);
        self.observed_at_ms = Some(now_ms());
        self.deadline = None;
    }

    async fn reconcile_land(&mut self, repo: &Repository, backend: &dyn PoolBackend) -> bool {
        let Some(intent) = &self.pending else {
            return false;
        };
        if intent.kind != Operation::Land || !matches!(self.state, SlotState::ReadyToLand { .. }) {
            return false;
        }
        let Ok(obs) = backend.inspect(repo, self).await else {
            return false;
        };
        let separate_branch = intent.target_ref.as_deref().filter(|dest| {
            self.anchor
                .as_ref()
                .is_some_and(|anchor| *dest != anchor.base_ref)
        });
        let published_clean = if let Some(dest) = separate_branch {
            // Never accept a separate-branch land without verifying `target_ref`
            // actually points to `intent.candidate`.
            matches!(intent.phase, Phase::Publishing | Phase::Published)
                && obs.target == obs.head
                && obs.ahead == 0
                && obs.dirty.is_none()
                && intent.candidate.is_some()
                && backend.resolve_ref(repo, dest).await.ok().flatten() == intent.candidate
        } else {
            matches!(intent.phase, Phase::Publishing | Phase::Published)
                && intent.candidate.as_ref() == Some(&obs.head)
                && obs.target == obs.head
                && obs.ahead == 0
                && obs.dirty.is_none()
        };
        if published_clean {
            let Some(anchor) = self.anchor.as_mut() else {
                return false;
            };
            anchor.base_rev = obs.head.clone();
            anchor.expected_head = obs.head.clone();
            anchor.cursor = obs.cursor.clone();
        } else if intent.phase == Phase::Published
            || intent.target.as_ref() != Some(&obs.target)
            || !self
                .observed
                .as_ref()
                .is_some_and(|old| old.same_work(&obs))
            || intent.old_head.as_ref() != Some(&obs.head)
        {
            return false;
        }
        self.observe(obs);
        self.pending = None;
        true
    }

    fn verify_fs(&self, root: &root::RootLock, repo: &Repository) -> Result<SlotIdentity> {
        if let Some(ext) = &repo.config.external_git {
            root.verify()?;
            root::verify_external_slot(&ext.allowed_root, &self.path, &vcs::anchor(self)?.identity)
        } else {
            root.verify_slot(self)
        }
    }

    fn verify(
        &self,
        root: &root::RootLock,
        repo: &Repository,
        backend: &dyn PoolBackend,
    ) -> Result<()> {
        self.verify_fs(root, repo)?;
        backend.verify_registration(repo, self)
    }

    fn verify_and_refresh(
        &mut self,
        root: &root::RootLock,
        repo: &Repository,
        backend: &dyn PoolBackend,
    ) -> Result<()> {
        let observed = self.verify_fs(root, repo)?;
        if let Some(anchor) = &mut self.anchor {
            anchor.identity.refresh_dev(observed.dev());
        }
        backend.verify_registration(repo, self)
    }

    fn record_inspection(&mut self, obs: Observed) -> bool {
        let idle = matches!(self.state, SlotState::Idle);
        let mut changed = self.changed(&obs);
        // jj only admits a different zero-ahead parent after proving an
        // untouched scratch followed a metadata-only destination rewrite.
        // Roll its anchor together with the observation, including on boot.
        if jj::idle_move(self, &obs) {
            let anchor = self.anchor.as_mut().expect("validated anchor");
            anchor.base_rev = obs.head.clone();
            anchor.expected_head = obs.head.clone();
            anchor.cursor = obs.cursor.clone();
            changed = false;
        } else if !changed {
            // Keep anchor.cursor aligned across 2-part -> 3-part cursor backfill
            // and idle Git reflog prefix compaction.
            let roll_anchor = self.observed.as_ref().is_some_and(|old| {
                old.cursor != obs.cursor
                    && git::same_cursor(&old.cursor, &obs.cursor)
                    && self.anchor.as_ref().is_some_and(|a| a.cursor == old.cursor)
            });
            if roll_anchor {
                if let Some(anchor) = &mut self.anchor {
                    anchor.cursor = obs.cursor.clone();
                }
            }
        }
        self.observe(obs);
        if changed && idle {
            self.dirty(DirtyReason::Drift);
        }
        changed
    }

    fn changed(&self, obs: &Observed) -> bool {
        let Some(old) = &self.observed else {
            return true;
        };
        // A sibling can advance the shared destination while this slot sits
        // idle. Only a clean, unchanged local stack may ignore that advance.
        if matches!(self.state, SlotState::Idle) && obs.ahead == 0 && obs.dirty.is_none() {
            return old.head != obs.head
                || old.fingerprint != obs.fingerprint
                || !git::same_cursor(&old.cursor, &obs.cursor);
        }
        !old.same_work(obs)
    }

    fn clear_external(&mut self, repo: &Repository) {
        if self.anchor.take().is_some() {
            self.returned_path = Some(self.path.clone());
        }
        self.path = repo.bucket.join(format!("slot-{}", self.index));
        self.state = SlotState::Idle;
        self.observed = None;
        self.observed_at_ms = None;
        self.discard_review = None;
        self.pending_overlay = None;
        self.lease_hash = None;
        self.deadline = None;
        self.sccache = SccacheStatus::Off;
    }

    async fn commit(
        &mut self,
        repo: &Repository,
        store: &StateStore,
        binding: Option<String>,
    ) -> Result<()> {
        let binding = binding.map(BindingGrant::New);
        self.commit_grant(repo, store, binding.as_ref()).await
    }

    async fn commit_grant(
        &mut self,
        repo: &Repository,
        store: &StateStore,
        binding: Option<&BindingGrant>,
    ) -> Result<()> {
        match binding {
            None => store.pool_cas(self, None).await?,
            Some(BindingGrant::New(sid)) => store.pool_cas(self, Some(sid.clone())).await?,
            Some(BindingGrant::Rebind { session_id, .. }) => {
                store.pool_rebind(self, session_id.clone()).await?
            }
        }
        // Another lane may journal this path as soon as the mutex is released.
        // On any failed write the previous durable owner must retain its claim.
        if let Some(path) = self.returned_path.take() {
            repo.active_external.lock().unwrap().remove(&path);
        }
        Ok(())
    }

    fn returning(&self) -> bool {
        self.anchor.as_ref().is_some_and(|a| a.returning.is_some())
    }

    fn mark_returning(&mut self, kind: ExternalReturn) -> Result<()> {
        if self.returning() {
            return Err(PoolError::RecoveryRequired);
        }
        self.anchor
            .as_mut()
            .ok_or(PoolError::RecoveryRequired)?
            .returning = Some(kind);
        self.lease_hash = None;
        self.dirty(DirtyReason::Incomplete);
        Ok(())
    }

    async fn run_return(&mut self, repo: &Repository, backend: &dyn PoolBackend) -> Result<()> {
        match vcs::anchor(self)?
            .returning
            .ok_or(PoolError::RecoveryRequired)?
        {
            ExternalReturn::Discard => backend.discard_external(repo, self).await?,
            ExternalReturn::Release | ExternalReturn::Compensate => {
                backend.release_external(repo, self).await?
            }
        }
        self.clear_external(repo);
        Ok(())
    }

    async fn return_external(
        &mut self,
        repo: &Repository,
        backend: &dyn PoolBackend,
        store: &StateStore,
        kind: ExternalReturn,
    ) -> Result<()> {
        if kind == ExternalReturn::Discard {
            // Keep the pending intent and review fence until all worktree
            // checks and pin cleanup finish. The marker forbids any replay.
            backend.prepare_discard_external(repo, self).await?;
        }
        self.mark_returning(kind)?;
        store.pool_cas(self, None).await?;
        self.run_return(repo, backend).await
    }

    async fn release_if_idle(
        &mut self,
        repo: &Repository,
        backend: &dyn PoolBackend,
        store: &StateStore,
    ) -> Result<()> {
        if repo.config.external_git.is_some()
            && self.anchor.is_some()
            && self.state == SlotState::Idle
        {
            self.return_external(repo, backend, store, ExternalReturn::Release)
                .await?;
        }
        Ok(())
    }

    fn undelivered(&mut self) {
        // No writer received the token and provision proved a clean base. The
        // next acquire still performs the normal identity + lineage inspection.
        self.state = SlotState::Idle;
        self.lease_hash = None;
        self.deadline = None;
    }

    fn restore_reacquire(&mut self, state: SlotState) {
        self.state = state;
        self.lease_hash = None;
        self.deadline = None;
    }

    fn check_reacquire(&self, session_id: &str) -> Result<&Anchor> {
        if self.busy {
            return Err(PoolError::Busy);
        }
        if self.quarantined() || self.pending.is_some() || self.returning() {
            return Err(PoolError::RecoveryRequired);
        }
        let anchor = self
            .anchor
            .as_ref()
            .filter(|a| a.bound_session)
            .ok_or(PoolError::StaleLease)?;
        let owns = |owner: &LeaseOwner| matches!(owner, LeaseOwner::Session { session_id: sid, .. } if sid == session_id);
        match &self.state {
            SlotState::Dirty {
                last_owner,
                reason: DirtyReason::Edits | DirtyReason::Conflict,
                ..
            }
            | SlotState::ReadyToLand { last_owner, .. } => {
                if !owns(last_owner) {
                    return Err(PoolError::StaleLease);
                }
            }
            SlotState::Idle => {
                if !owns(&anchor.last_owner) {
                    return Err(PoolError::StaleLease);
                }
            }
            SlotState::Dirty { .. } => return Err(PoolError::RecoveryRequired),
            SlotState::Leased { .. } => return Err(PoolError::StaleLease),
        }
        Ok(anchor)
    }

    fn check(&self, lease: &LeaseId) -> Result<()> {
        if self.lease_hash.map(blake3::Hash::from_bytes) != Some(hash(lease)) || self.expired() {
            return Err(PoolError::StaleLease);
        }
        if self.pending.is_some() {
            return Err(PoolError::Busy);
        }
        Ok(())
    }

    fn expiry(&self) -> Option<u64> {
        match &self.state {
            SlotState::Leased {
                owner: LeaseOwner::External { expires_at_ms, .. },
                ..
            } => Some(*expires_at_ms),
            _ => None,
        }
    }

    fn expired(&self) -> bool {
        self.expiry().is_some_and(|e| e <= now_ms())
            || self.deadline.is_some_and(|t| t <= Instant::now())
    }
}

impl Actor {
    pub(super) async fn recover(
        repo: Repository,
        store: Arc<StateStore>,
        backend: Arc<dyn PoolBackend>,
        root: Arc<root::RootLock>,
        mut slots: Vec<SlotRecord>,
    ) -> Result<Self> {
        for slot in &mut slots {
            let placeholder = repo.bucket.join(format!("slot-{}", slot.index));
            if repo.config.external_git.is_some() {
                if slot.anchor.is_some() {
                    if slot.quarantined() {
                        if let Ok(observed) = slot.verify_fs(&root, &repo) {
                            if let Some(anchor) = &mut slot.anchor {
                                anchor.identity.refresh_dev(observed.dev());
                            }
                        }
                        continue;
                    }
                    let verified = slot.verify_and_refresh(&root, &repo, backend.as_ref());
                    if slot.state == SlotState::Idle || slot.returning() || verified.is_err() {
                        // The pool may have removed or reassigned a tree before a
                        // crash. Fence only this slot until a confirmed reset.
                        slot.dirty(DirtyReason::Incomplete);
                        slot.lease_hash = None;
                        store.pool_cas(slot, None).await?;
                        continue;
                    }
                } else if slot.path == placeholder
                    && (slot.quarantined()
                        || (slot.state == SlotState::Idle && slot.pending.is_none()))
                {
                    continue;
                } else {
                    return Err(PoolError::RecoveryRequired);
                }
            } else if slot.path != placeholder || (slot.anchor.is_none() && !slot.quarantined()) {
                return Err(PoolError::RecoveryRequired);
            }
            if repo.config.external_git.is_none() && slot.anchor.is_some() {
                if slot.quarantined() {
                    if let Ok(observed) = slot.verify_fs(&root, &repo) {
                        if let Some(anchor) = &mut slot.anchor {
                            anchor.identity.refresh_dev(observed.dev());
                        }
                    }
                } else if slot
                    .verify_and_refresh(&root, &repo, backend.as_ref())
                    .is_err()
                {
                    slot.dirty(DirtyReason::WriterUnverified);
                    store.pool_cas(slot, None).await?;
                    continue;
                }
            }
            if slot.pending.is_some() {
                // Never replay an interrupted checkout, publish or discard. Preserve
                // the heads and phase for verification/repair by the operator.
                if slot.quarantined() {
                    continue;
                }
                if slot.reconcile_land(&repo, backend.as_ref()).await {
                    let _ = slot.release_if_idle(&repo, backend.as_ref(), &store).await;
                    slot.commit(&repo, &store, None).await?;
                    continue;
                }
                slot.dirty(if matches!(slot.state, SlotState::Leased { .. }) {
                    DirtyReason::WriterUnverified
                } else {
                    DirtyReason::Incomplete
                });
            } else if matches!(slot.state, SlotState::Leased { .. }) {
                if let Some(ms) = slot
                    .expiry()
                    .and_then(|e| e.checked_sub(now_ms()))
                    .filter(|v| *v > 0)
                {
                    slot.deadline =
                        Some(Instant::now() + ttl(ms).map_err(|_| PoolError::RecoveryRequired)?);
                    continue;
                }
                slot.dirty(DirtyReason::WriterUnverified);
            } else if slot.quarantined() {
                continue;
            } else {
                match backend.inspect(&repo, slot).await {
                    Ok(obs) => {
                        // Backfill display metadata or upgraded/compacted cursor without
                        // reclassifying the slot or invalidating a review fence on upgrade.
                        if !slot.unverified_lineage()
                            && slot.observed.as_ref().is_some_and(|old| {
                                old.same_work(&obs) && old.verified_op == obs.verified_op
                            })
                        {
                            let cursor_rolled = slot.observed.as_ref().is_some_and(|old| {
                                old.cursor != obs.cursor
                                    && slot.anchor.as_ref().is_some_and(|a| a.cursor == old.cursor)
                            });
                            if cursor_rolled {
                                if let Some(anchor) = &mut slot.anchor {
                                    anchor.cursor = obs.cursor.clone();
                                }
                            }
                            slot.observed = Some(obs);
                            if cursor_rolled && matches!(slot.state, SlotState::Idle) {
                                slot.commit(&repo, &store, None).await?;
                            }
                            continue;
                        }
                        let was_idle = matches!(slot.state, SlotState::Idle);
                        let was_idle_move = jj::idle_move(slot, &obs);
                        slot.record_inspection(obs);
                        if !was_idle
                            && !was_idle_move
                            && matches!(slot.state, SlotState::Idle)
                            && slot
                                .observed
                                .as_ref()
                                .is_some_and(|o| o.ahead == 0 && o.dirty.is_none())
                        {
                            if let Some(current_obs) = slot.observed.clone() {
                                let needs_reclaim = current_obs.head != current_obs.target
                                    || slot
                                        .anchor
                                        .as_ref()
                                        .is_some_and(|a| a.expected_head != current_obs.head);
                                if needs_reclaim {
                                    match backend
                                        .reclaim_clean_merged(&repo, slot, current_obs)
                                        .await
                                    {
                                        Ok(reclaimed)
                                            if reclaimed.ahead == 0
                                                && reclaimed.dirty.is_none() =>
                                        {
                                            if let Some(anchor) = slot.anchor.as_mut() {
                                                anchor.base_rev = reclaimed.head.clone();
                                                anchor.expected_head = reclaimed.head.clone();
                                                anchor.cursor = reclaimed.cursor.clone();
                                            }
                                            slot.observe(reclaimed);
                                        }
                                        _ => slot.dirty(DirtyReason::Incomplete),
                                    }
                                }
                            }
                        }
                        let _ = slot.release_if_idle(&repo, backend.as_ref(), &store).await;
                    }
                    Err(e) => slot.failed_inspection(&repo, backend.as_ref(), e).await,
                }
            }
            slot.commit(&repo, &store, None).await?;
        }
        Ok(Self {
            repo: Arc::new(repo),
            store,
            backend,
            root,
            slots,
        })
    }

    pub(super) fn bucket(&self) -> &Path {
        &self.repo.bucket
    }

    pub(super) fn summary(&self) -> RepoSummary {
        let r = &self.repo;
        RepoSummary {
            id: r.id.clone(),
            repo_key: r.repo_key.clone(),
            root_commit: r.root_commit.clone(),
            repo: r.source.clone(),
            vcs: r.vcs,
            limit: r.limit,
            base_ref: r.config.base_ref.clone(),
            sccache: Some(r.sccache),
            overlay: r.config.overlay.iter().map(|e| e.path.clone()).collect(),
            overlay_entries: r.config.overlay.clone(),
            run_cmd: r.config.run_cmd.clone(),
            slots: self.slots.iter().map(SlotRecord::summary).collect(),
        }
    }

    fn publish(&self, tx: &Latest) {
        let summary = self.summary();
        tx.send_modify(|latest| {
            let latest = Arc::make_mut(latest);
            let index = latest
                .repos
                .binary_search_by(|r| r.id.cmp(&self.repo.id))
                .expect("registered repository");
            latest.repos[index] = summary;
            latest.rev += 1;
        });
    }

    fn locate(&self, id: &SlotId) -> Result<usize> {
        self.slots
            .iter()
            .position(|s| s.id == *id)
            .ok_or(PoolError::NotFound)
    }

    fn wait(&self) -> Duration {
        self.slots
            .iter()
            .filter(|s| s.pending.is_none())
            .filter_map(|s| s.deadline)
            .map(|d| {
                d.saturating_duration_since(Instant::now())
                    .min(Duration::from_secs(1))
            })
            .min()
            .unwrap_or(Duration::from_secs(86400))
    }

    async fn expire(&mut self, tx: &Latest) -> Result<()> {
        let mut changed = false;
        for slot in &mut self.slots {
            if slot.pending.is_none() && slot.expired() {
                changed = true;
                slot.dirty(DirtyReason::WriterUnverified);
                self.store.pool_cas(slot, None).await?;
            }
        }
        if changed {
            self.publish(tx);
        }
        Ok(())
    }

    async fn renew(&mut self, (id, lease, ms, reply): Renewal, tx: &Latest) {
        let result = async {
            let duration = ttl(ms)?;
            let i = self.locate(&id)?;
            let mut slot = self.slots[i].clone();
            slot.check(&lease)?;
            let SlotState::Leased {
                owner: LeaseOwner::External { expires_at_ms, .. },
                ..
            } = &mut slot.state
            else {
                return Err(PoolError::StaleLease);
            };
            *expires_at_ms = (*expires_at_ms).max(now_ms() + ms);
            slot.deadline = slot.deadline.max(Some(Instant::now() + duration));
            let verified = |s: &SlotRecord| {
                s.verify(&self.root, &self.repo, self.backend.as_ref())
                    .is_ok()
            };
            let valid = if verified(&slot) {
                self.store.pool_cas(&mut slot, None).await?;
                verified(&slot)
            } else {
                false
            };
            if !valid {
                slot.dirty(DirtyReason::WriterUnverified);
                self.store.pool_cas(&mut slot, None).await?;
            }
            self.slots[i] = slot;
            self.publish(tx);
            if !valid {
                return Err(PoolError::RecoveryRequired);
            }
            Ok(self.slots[i].summary())
        }
        .await;
        let _ = reply.send(result);
    }

    fn select(&self, action: &Action) -> Result<(SlotRecord, Operation)> {
        let (id, op) = match action {
            Action::Acquire(args) => {
                let owner = args.claimant.owner()?;
                // Leases in draining slots still count against the reduced cap.
                if self
                    .slots
                    .iter()
                    .filter(|s| matches!(s.state, SlotState::Leased { .. }))
                    .count()
                    >= self.repo.limit as usize
                {
                    return Err(PoolError::Exhausted);
                }
                if let Some(slot) = self.slots.iter().find(|s| {
                    s.index <= self.repo.limit
                        && matches!(s.state, SlotState::Idle)
                        && s.pending.is_none()
                }) {
                    return Ok((slot.clone(), Operation::Acquire));
                }
                let index = (1..=self.repo.limit)
                    .find(|i| !self.slots.iter().any(|s| s.index == *i))
                    .ok_or(PoolError::Exhausted)?;
                let slot = SlotRecord {
                    id: SlotId(Uuid::new_v4().to_string()),
                    repo: self.repo.id.clone(),
                    index,
                    path: self.repo.bucket.join(format!("slot-{index}")),
                    version: SlotVersion(0),
                    state: SlotState::Dirty {
                        last_owner: owner,
                        task: args.task.clone(),
                        reason: DirtyReason::Incomplete,
                    },
                    anchor: None,
                    observed: None,
                    discard_review: None,
                    overlay_manifest: BTreeMap::new(),
                    pending_overlay: None,
                    pending: None,
                    busy: false,
                    lease_hash: None,
                    returned_path: None,
                    deadline: None,
                    observed_at_ms: None,
                    sccache: SccacheStatus::Off,
                };
                return Ok((slot, Operation::Acquire));
            }
            Action::Reacquire(id, session_id) => {
                if self
                    .slots
                    .iter()
                    .filter(|s| matches!(s.state, SlotState::Leased { .. }))
                    .count()
                    >= self.repo.limit as usize
                {
                    return Err(PoolError::Exhausted);
                }
                let slot = &self.slots[self.locate(id)?];
                slot.check_reacquire(session_id)?;
                (id, Operation::Reacquire)
            }
            Action::Release(id, lease, _) => {
                let slot = &self.slots[self.locate(id)?];
                match lease {
                    Some(lease) => slot.check(lease)?,
                    None => {
                        if !matches!(slot.state.owner(), Some(LeaseOwner::External { .. })) {
                            return Err(PoolError::StaleLease);
                        }
                    }
                }
                if !matches!(slot.state, SlotState::Leased { .. }) {
                    return Err(PoolError::StaleLease);
                }
                (id, Operation::Release)
            }
            Action::Land(fence, _, _) | Action::Discard(fence) => {
                let slot = &self.slots[self.locate(&fence.slot)?];
                match &fence.credential {
                    command::Credential::Lease(lease) => slot.check(lease)?,
                    command::Credential::BoundSession(expected) => {
                        if slot.pending.is_some()
                            || !slot.anchor.as_ref().is_some_and(|a| a.bound_session)
                            || !matches!(slot.owner_task().0, LeaseOwner::Session {session_id,..} if session_id == *expected)
                        {
                            return Err(PoolError::StaleLease);
                        }
                    }
                    command::Credential::AdminExternal => {
                        if slot.pending.is_some()
                            || !matches!(slot.owner_task().0, LeaseOwner::External { .. })
                        {
                            return Err(PoolError::StaleLease);
                        }
                    }
                }
                if slot.version != fence.version {
                    return Err(PoolError::Changed);
                }
                if slot.quarantined() || slot.pending.is_some() {
                    return Err(PoolError::RecoveryRequired);
                }
                let op = match (action, &slot.state) {
                    (Action::Discard(_), _) if slot.unverified_lineage() => {
                        slot.discard_review
                            .as_ref()
                            .ok_or(PoolError::RecoveryRequired)?;
                        Operation::Discard
                    }
                    (Action::Land(_, head, _), SlotState::ReadyToLand { head_rev, .. })
                        if head == head_rev =>
                    {
                        Operation::Land
                    }
                    (
                        Action::Discard(_),
                        SlotState::ReadyToLand { .. }
                        | SlotState::Dirty {
                            reason: DirtyReason::Edits | DirtyReason::Conflict,
                            ..
                        },
                    ) => Operation::Discard,
                    _ => return Err(PoolError::Changed),
                };
                (&fence.slot, op)
            }
            Action::Reset(id, version) => {
                let slot = &self.slots[self.locate(id)?];
                if slot.busy {
                    return Err(PoolError::Busy);
                }
                if slot.version != *version
                    || !matches!(
                        slot.state,
                        SlotState::Dirty { .. } | SlotState::ReadyToLand { .. }
                    )
                {
                    return Err(PoolError::Changed);
                }
                // An external return can legitimately remove the checkout.
                // The worker reconciles that case without touching its path.
                if self.repo.config.external_git.is_none() {
                    slot.verify(&self.root, &self.repo, self.backend.as_ref())?;
                }
                (id, Operation::Reset)
            }
            Action::Refresh(id, version) => {
                let slot = &self.slots[self.locate(id)?];
                if version.is_some_and(|v| v != slot.version) {
                    return Err(PoolError::Changed);
                }
                if slot.quarantined() || slot.pending.is_some() {
                    return Err(PoolError::RecoveryRequired);
                }
                if matches!(slot.state, SlotState::Leased { .. }) {
                    return Err(PoolError::Busy);
                }
                (id, Operation::Refresh)
            }
            Action::UpdateConfig { .. }
            | Action::DrainForRemove { .. }
            | Action::EditSlot { .. }
            | Action::RemoveSlot { .. }
            | Action::Diff { .. }
            | Action::ReadFile { .. } => unreachable!("handled before reserve"),
        };
        Ok((self.slots[self.locate(id)?].clone(), op))
    }

    async fn reserve(
        &mut self,
        action: &Action,
        base: Option<&Base>,
        tx: &Latest,
    ) -> Result<usize> {
        let (mut slot, kind) = self.select(action)?;
        if let Action::Acquire(args) = action {
            if self.repo.config.external_git.is_some() {
                // An idle placeholder has no previous owner. Persist the new
                // provenance before asking the hook for a worktree.
                slot.state = SlotState::Dirty {
                    last_owner: args.claimant.owner()?,
                    task: args.task.clone(),
                    reason: DirtyReason::Incomplete,
                };
            }
        }
        if kind == Operation::Reset {
            // Atomically supersede any stale intent and revoke old cleanup
            // credentials. A crash never turns partial cleanup into reuse.
            slot.dirty(DirtyReason::Incomplete);
            slot.lease_hash = None;
        }
        slot.busy = true;
        slot.pending = Some(Intent {
            acquiring_channel: match action {
                Action::Acquire(Acquire {
                    claimant: Claimant::Session { channel_id, .. },
                    ..
                }) => channel_id.clone(),
                _ => None,
            },
            op_id: Uuid::new_v4().to_string(),
            kind,
            expected_version: slot.version,
            old_head: slot.observed.as_ref().map(|o| o.head.clone()),
            target: base.map(|b| b.rev.clone()),
            candidate: None,
            target_ref: match action {
                Action::Land(_, _, target_ref) => target_ref.clone(),
                _ => None,
            },
            staged_op: None,
            phase: if base.is_some() {
                Phase::Prepared
            } else {
                Phase::Reserved
            },
        });
        self.store.pool_reserve(&mut slot).await?;
        let i = match self.slots.binary_search_by_key(&slot.index, |s| s.index) {
            Ok(i) => {
                self.slots[i] = slot;
                i
            }
            Err(i) => {
                self.slots.insert(i, slot);
                i
            }
        };
        self.publish(tx);
        Ok(i)
    }

    /// Keep renewals and expiry live during both read-only preflight and VCS work.
    async fn during<T>(
        &mut self,
        worker: impl std::future::Future<Output = T>,
        renewals: &mut mpsc::Receiver<Renewal>,
        tx: &Latest,
    ) -> Result<T> {
        tokio::pin!(worker);
        loop {
            tokio::select! {
                result = &mut worker => return Ok(result),
                Some(renewal) = renewals.recv() => self.renew(renewal, tx).await,
                _ = tokio::time::sleep(self.wait()) => {
                    if let Err(error) = self.expire(tx).await {
                        // Dropping a spawn_blocking handle detaches its work.
                        // Keep the actor (and root lock) alive until every
                        // in-flight mutation has drained, then fail the lane.
                        let _ = worker.await;
                        return Err(error);
                    }
                },
            }
        }
    }

    pub(super) async fn run(
        mut self,
        mut requests: mpsc::Receiver<Request>,
        mut renewals: mpsc::Receiver<Renewal>,
        tx: Latest,
    ) -> Result<()> {
        loop {
            let (action, reply) = tokio::select! {
                Some(renewal) = renewals.recv() => { self.renew(renewal, &tx).await; continue; }
                _ = tokio::time::sleep(self.wait()) => { self.expire(&tx).await?; continue; }
                request = requests.recv() => match request { Some(request) => request, None => break },
            };
            let backend = self.backend.clone();
            let repo = self.repo.clone();
            let root = self.root.clone();
            match action {
                Action::UpdateConfig {
                    config,
                    limit,
                    sccache,
                } => {
                    let mut updated = (*self.repo).clone();
                    updated.config = config;
                    updated.limit = limit;
                    updated.sccache = sccache;
                    self.repo = Arc::new(updated);
                    self.publish(&tx);
                    let _ = reply.send(Ok(Reply::RepoUpdated));
                    continue;
                }
                Action::DrainForRemove { prune_disk } => {
                    if self.slots.iter().any(|s| {
                        s.busy || s.pending.is_some() || !matches!(s.state, SlotState::Idle)
                    }) {
                        let _ = reply.send(Err(PoolFailure::new(PoolError::Busy)));
                        continue;
                    }
                    if prune_disk {
                        if let Err(e) = root.verify() {
                            let _ = reply.send(Err(PoolFailure::from(e)));
                            continue;
                        }
                        let mut err = None;
                        for slot in &self.slots {
                            if let Err(e) = backend.remove_slot(&repo, slot).await {
                                err = Some(e);
                                break;
                            }
                        }
                        if let Some(e) = err {
                            let _ = reply.send(Err(PoolFailure::from(e)));
                            continue;
                        }
                    }
                    if let Err(e) = self.store.pool_delete_repo(repo.id.0.clone()).await {
                        let _ = reply.send(Err(PoolFailure::from(e)));
                        continue;
                    }
                    self.slots.clear();
                    let _ = reply.send(Ok(Reply::RepoRemoved));
                    break;
                }
                Action::Diff { slot_id, max_bytes } => {
                    let slot_clone = match self.locate(&slot_id) {
                        Ok(i) => self.slots[i].clone(),
                        Err(e) => {
                            let _ = reply.send(Err(PoolFailure::from(e)));
                            continue;
                        }
                    };
                    let work = async { backend.diff(&repo, &slot_clone, max_bytes).await };
                    match self.during(work, &mut renewals, &tx).await {
                        Ok(Ok(diff)) => {
                            let _ = reply.send(Ok(Reply::Diff(diff)));
                        }
                        Ok(Err(e)) => {
                            let _ = reply.send(Err(PoolFailure::from(e)));
                        }
                        Err(e) => return Err(e),
                    }
                    continue;
                }
                Action::ReadFile {
                    slot_id,
                    rel_path,
                    offset,
                    limit,
                } => {
                    let slot_path = match self.locate(&slot_id) {
                        Ok(i) => self.slots[i].path.clone(),
                        Err(e) => {
                            let _ = reply.send(Err(PoolFailure::from(e)));
                            continue;
                        }
                    };
                    let work = async move {
                        tokio::task::spawn_blocking(move || {
                            read_slot_file(&slot_path, &rel_path, offset, limit)
                        })
                        .await
                        .map_err(|_| PoolFailure::new(PoolError::RecoveryRequired))?
                    };
                    match self.during(work, &mut renewals, &tx).await {
                        Ok(Ok(content)) => {
                            let _ = reply.send(Ok(Reply::FileContent(content)));
                        }
                        Ok(Err(e)) => {
                            let _ = reply.send(Err(e));
                        }
                        Err(e) => return Err(e),
                    }
                    continue;
                }
                Action::EditSlot {
                    slot_id,
                    expected_version,
                    task,
                    base_ref,
                } => {
                    let result: Result<SlotSummary> = async {
                        let idx = self.locate(&slot_id)?;
                        {
                            let slot = &self.slots[idx];
                            if slot.busy {
                                return Err(PoolError::Busy);
                            }
                            if slot.version != expected_version {
                                return Err(PoolError::Changed);
                            }
                            if slot.quarantined() || slot.pending.is_some() {
                                return Err(PoolError::RecoveryRequired);
                            }
                            match &slot.state {
                                SlotState::Idle => return Err(PoolError::Changed),
                                SlotState::Leased { .. }
                                    if slot.anchor.as_ref().is_some_and(|a| a.bound_session)
                                        || base_ref.is_some() =>
                                {
                                    return Err(PoolError::Busy);
                                }
                                SlotState::Dirty { .. } if base_ref.is_some() => {
                                    return Err(PoolError::Changed);
                                }
                                _ => {}
                            }
                        }
                        let new_base = if let Some(ref br) = base_ref {
                            let rev = backend
                                .resolve_ref(&repo, br)
                                .await?
                                .ok_or(PoolError::NotFound)?;
                            Some((br.clone(), rev))
                        } else {
                            None
                        };
                        let mut slot = self.slots[idx].clone();
                        if let Some(new_task) = task {
                            match &mut slot.state {
                                SlotState::Leased { task, .. }
                                | SlotState::ReadyToLand { task, .. }
                                | SlotState::Dirty { task, .. } => *task = new_task,
                                SlotState::Idle => return Err(PoolError::Changed),
                            }
                        }
                        if let Some((new_ref, _new_rev)) = new_base {
                            if !matches!(slot.state, SlotState::ReadyToLand { .. }) {
                                return Err(PoolError::Changed);
                            }
                            if let Some(anchor) = slot.anchor.as_mut() {
                                anchor.base_ref = new_ref.clone();
                            }
                            if let SlotState::ReadyToLand { base_ref, .. } = &mut slot.state {
                                *base_ref = new_ref;
                            }
                            if slot.anchor.is_some() {
                                let obs = backend.inspect(&repo, &slot).await?;
                                slot.observe(obs);
                            }
                        }
                        slot.commit(&repo, &self.store, None).await?;
                        let summary = slot.summary();
                        self.slots[idx] = slot;
                        self.publish(&tx);
                        Ok(summary)
                    }
                    .await;
                    let _ = reply.send(result.map(Reply::Updated).map_err(PoolFailure::from));
                    continue;
                }
                Action::RemoveSlot {
                    slot_id,
                    expected_version,
                } => {
                    let result: Result<()> = async {
                        let idx = self.locate(&slot_id)?;
                        let slot = self.slots[idx].clone();
                        if slot.busy {
                            return Err(PoolError::Busy);
                        }
                        if slot.version != expected_version
                            || !matches!(slot.state, SlotState::Idle)
                        {
                            return Err(PoolError::Changed);
                        }
                        if slot.quarantined() || slot.pending.is_some() {
                            return Err(PoolError::RecoveryRequired);
                        }
                        if repo.config.external_git.is_some() && slot.anchor.is_some() {
                            return Err(PoolError::Unsupported);
                        }
                        root.verify()?;
                        backend.remove_slot(&repo, &slot).await?;
                        self.store.pool_delete_slot(slot_id).await?;
                        self.slots.remove(idx);
                        self.publish(&tx);
                        Ok(())
                    }
                    .await;
                    let _ = reply.send(
                        result
                            .map(|()| Reply::SlotRemoved)
                            .map_err(PoolFailure::from),
                    );
                    continue;
                }
                action => {
                    let needs_base = match (&action, &repo.config.external_git) {
                        (Action::Acquire(_), _) | (Action::Reset(..), None) => true,
                        (Action::Reset(id, _), Some(ext)) => {
                            ext.discard_cmd.is_none()
                                && self.slots.iter().any(|s| {
                                    &s.id == id
                                        && !s.returning()
                                        && s.verify(&root, &repo, backend.as_ref()).is_ok()
                                })
                        }
                        _ => false,
                    };
                    // A returned placeholder has no checkout to inspect or journal.
                    if let Action::Refresh(id, expected) = &action {
                        if let Some(slot) = self.slots.iter().find(|s| {
                            &s.id == id && s.state == SlotState::Idle && s.anchor.is_none()
                        }) {
                            let result = if expected.is_some_and(|version| version != slot.version)
                            {
                                Err(PoolFailure::new(PoolError::Changed))
                            } else {
                                Ok(Reply::Updated(slot.summary()))
                            };
                            let _ = reply.send(result);
                            continue;
                        }
                    }
                    if matches!(action, Action::Acquire(_))
                        && !self.slots.iter().any(|s| {
                            s.index <= self.repo.limit
                                && matches!(s.state, SlotState::Idle)
                                && s.pending.is_none()
                        })
                    {
                        self.reclaim_clean_merged_slots(&mut renewals, &tx).await?;
                    }
                    let base = if needs_base {
                        if reply.is_closed() {
                            continue;
                        }
                        let store = self.store.clone();
                        let preflight = async {
                            root.verify()?;
                            let requested = if let Action::Acquire(args) = &action {
                                if let Claimant::Session {
                                    session_id,
                                    bind_cwd: true,
                                    ..
                                } = &args.claimant
                                {
                                    if store.pool_binding(session_id.clone()).await?.is_some() {
                                        return Err(PoolError::StaleLease);
                                    }
                                }
                                args.base_ref.as_deref()
                            } else {
                                None
                            }
                            .or(repo.config.base_ref.as_deref());
                            let base = backend.preflight(&repo, requested).await?;
                            if !crate::config::valid_base_ref(&base.name)
                                || requested.is_some_and(|name| name != base.name)
                                || base.rev.0.is_empty()
                                || base.rev.0.len() > 256
                            {
                                return Err(PoolError::Unsafe);
                            }
                            Ok(base)
                        };
                        match self.during(preflight, &mut renewals, &tx).await {
                            Ok(Ok(_)) if reply.is_closed() => continue,
                            Ok(Ok(base)) => Some(base),
                            Ok(Err(err)) => {
                                let _ = reply.send(Err(PoolFailure::from(err)));
                                continue;
                            }
                            Err(error) => return Err(error),
                        }
                    } else {
                        None
                    };
                    let i = match self.reserve(&action, base.as_ref(), &tx).await {
                        Ok(i) => i,
                        Err(err) => {
                            let _ = reply.send(Err(PoolFailure::from(err)));
                            continue;
                        }
                    };
                    let mut journal = Journal {
                        store: self.store.clone(),
                        slot: self.slots[i].clone(),
                        failure_detail: None,
                    };
                    let worker = journal.perform(&repo, backend.as_ref(), &root, action, base);
                    let outcome = self.during(worker, &mut renewals, &tx).await?;
                    let failure_detail = journal.take_failure_detail();
                    let outcome = outcome.map_err(|code| PoolFailure {
                        code,
                        detail: failure_detail,
                    });
                    self.finish(i, journal.slot, outcome, reply, &mut renewals, &tx)
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn reclaim_clean_merged_slots(
        &mut self,
        renewals: &mut mpsc::Receiver<Renewal>,
        tx: &Latest,
    ) -> Result<()> {
        let candidates: Vec<usize> = self
            .slots
            .iter()
            .enumerate()
            .filter_map(|(i, s)| {
                let eligible = s.index <= self.repo.limit
                    && !s.busy
                    && s.pending.is_none()
                    && s.anchor.is_some()
                    && !s.returning()
                    && matches!(
                        s.state,
                        SlotState::ReadyToLand { .. }
                            | SlotState::Dirty {
                                reason: DirtyReason::Drift
                                    | DirtyReason::Edits
                                    | DirtyReason::Conflict
                                    | DirtyReason::Unsafe,
                                ..
                            }
                    );
                eligible.then_some(i)
            })
            .collect();
        for i in candidates {
            let candidate = self.slots[i].clone();
            if candidate
                .verify(&self.root, &self.repo, self.backend.as_ref())
                .is_err()
            {
                continue;
            }
            let repo = self.repo.clone();
            let backend = self.backend.clone();
            // Step 1: read-only inspection (never mutate disk or slot version if unpreserved work exists).
            let inspect = async {
                let obs = backend.inspect(&repo, &candidate).await?;
                if obs.ahead != 0 || obs.dirty.is_some() {
                    return Ok::<_, PoolError>(None);
                }
                Ok(Some(obs))
            };
            let Ok(Some(obs)) = self.during(inspect, renewals, tx).await? else {
                continue;
            };
            // Re-verify the slot wasn't mutated while we inspected.
            if self.slots[i].version != candidate.version
                || self.slots[i].busy
                || self.slots[i].pending.is_some()
                || matches!(self.slots[i].state, SlotState::Leased { .. })
            {
                continue;
            }
            // Step 2: fence and journal a pending intent before any disk checkout or external return,
            // so a crash mid-reclaim recovers cleanly to Incomplete rather than unjournaled Unsafe.
            let mut slot = self.slots[i].clone();
            slot.busy = true;
            slot.pending = Some(Intent {
                acquiring_channel: None,
                op_id: Uuid::new_v4().to_string(),
                kind: Operation::Refresh,
                expected_version: slot.version,
                old_head: Some(obs.head.clone()),
                target: Some(obs.target.clone()),
                candidate: None,
                target_ref: None,
                staged_op: None,
                phase: Phase::Prepared,
            });
            self.store.pool_reserve(&mut slot).await?;
            self.slots[i] = slot.clone();
            self.publish(tx);

            let repo = self.repo.clone();
            let backend = self.backend.clone();
            let reclaim_slot = slot.clone();
            let reclaim_work = async {
                let reclaimed = backend
                    .reclaim_clean_merged(&repo, &reclaim_slot, obs)
                    .await?;
                if reclaimed.ahead != 0 || reclaimed.dirty.is_some() {
                    return Err(PoolError::RecoveryRequired);
                }
                Ok(reclaimed)
            };
            let outcome = self.during(reclaim_work, renewals, tx).await?;
            slot.busy = false;
            match outcome {
                Ok(reclaimed) => {
                    if let Some(anchor) = slot.anchor.as_mut() {
                        anchor.base_rev = reclaimed.head.clone();
                        anchor.expected_head = reclaimed.head.clone();
                        anchor.cursor = reclaimed.cursor.clone();
                    }
                    slot.lease_hash = None;
                    slot.pending = None;
                    slot.observe(reclaimed);
                    if slot
                        .release_if_idle(&self.repo, self.backend.as_ref(), &self.store)
                        .await
                        .is_err()
                    {
                        slot.dirty(DirtyReason::Incomplete);
                    }
                    slot.commit(&self.repo, &self.store, None).await?;
                    self.slots[i] = slot;
                    self.publish(tx);
                    if matches!(self.slots[i].state, SlotState::Idle)
                        && self.slots[i].pending.is_none()
                    {
                        break;
                    }
                }
                Err(_) => {
                    slot.dirty(DirtyReason::Incomplete);
                    slot.commit(&self.repo, &self.store, None).await?;
                    self.slots[i] = slot;
                    self.publish(tx);
                }
            }
        }
        Ok(())
    }

    // No binding committed: persist the same quarantine used by post-CAS
    // retraction before allowing an external hook to transfer the directory.
    async fn retract(
        &mut self,
        slot: &mut SlotRecord,
        renewals: &mut mpsc::Receiver<Renewal>,
        tx: &Latest,
    ) -> Result<()> {
        if self.repo.config.external_git.is_none() {
            slot.undelivered();
            return Ok(());
        }
        slot.mark_returning(ExternalReturn::Release)?;
        self.store.pool_cas(slot, None).await?;
        self.return_undelivered(slot, renewals, tx).await
    }

    async fn return_undelivered(
        &mut self,
        slot: &mut SlotRecord,
        renewals: &mut mpsc::Receiver<Renewal>,
        tx: &Latest,
    ) -> Result<()> {
        let repo = self.repo.clone();
        let backend = self.backend.clone();
        // A failed return leaves the path claimed and quarantined for reset.
        let _ = self
            .during(slot.run_return(&repo, backend.as_ref()), renewals, tx)
            .await?;
        Ok(())
    }

    async fn finish(
        &mut self,
        i: usize,
        mut slot: SlotRecord,
        mut outcome: std::result::Result<Option<Grant>, PoolFailure>,
        reply: oneshot::Sender<std::result::Result<Reply, PoolFailure>>,
        renewals: &mut mpsc::Receiver<Renewal>,
        tx: &Latest,
    ) -> Result<()> {
        let reserved = self.slots[i]
            .pending
            .as_ref()
            .ok_or(PoolError::RecoveryRequired)?;
        let intent = slot.pending.take().ok_or(PoolError::RecoveryRequired)?;
        if intent.op_id != reserved.op_id || intent.expected_version != reserved.expected_version {
            return Err(PoolError::RecoveryRequired);
        }
        slot.busy = false;
        if let Err(err) = &outcome {
            let unverified = matches!(
                slot.state,
                SlotState::Dirty {
                    reason: DirtyReason::WriterUnverified,
                    ..
                }
            );
            let unchanged = (matches!(
                err.code,
                PoolError::Changed | PoolError::Conflict | PoolError::Unsupported
            ) || (err.code == PoolError::StaleLease
                && intent.kind == Operation::Reacquire))
                && matches!(intent.phase, Phase::Reserved | Phase::Prepared)
                && slot.anchor.is_some();
            let resetting = intent.kind == Operation::Reset
                || (intent.kind == Operation::Discard
                    && intent.phase == Phase::Prepared
                    && slot.unverified_lineage());
            // A completed return (including compensating a rejected acquire)
            // has no pending work. A failed return is quarantined for reset,
            // not an ambiguous publication to reconcile on restart.
            let returned = self.repo.config.external_git.is_some()
                && (slot.state == SlotState::Idle || slot.quarantined());
            if !returned && (resetting || (!unverified && !unchanged)) {
                slot.dirty(DirtyReason::Incomplete);
                slot.pending = Some(intent.clone());
            }
        } else if let Ok(Some(grant)) = &outcome {
            if reply.is_closed() {
                // Provisioning finished but the requester has already gone away.
                if let Some(BindingGrant::Rebind { restore_state, .. }) = &grant.binding {
                    slot.restore_reacquire(restore_state.clone());
                } else {
                    self.retract(&mut slot, renewals, tx).await?;
                }
                outcome = Err(PoolFailure::new(PoolError::StaleLease));
            }
        }
        let binding = match &outcome {
            Ok(Some(grant)) => grant.binding.clone(),
            _ => None,
        };
        // Concurrent repo lanes may race for a SID despite admission checks;
        // the loser never bound it. Quarantine rejected backend metadata, not
        // the whole lane: other writers still need renewals and expiry.
        if let Err(err) = slot
            .commit_grant(&self.repo, &self.store, binding.as_ref())
            .await
        {
            match err {
                PoolError::StaleLease => {
                    if let Some(BindingGrant::Rebind { restore_state, .. }) = &binding {
                        slot.restore_reacquire(restore_state.clone());
                    } else {
                        self.retract(&mut slot, renewals, tx).await?;
                    }
                }
                PoolError::Unsafe
                    if self.repo.config.external_git.is_some()
                        && matches!(outcome, Ok(Some(_))) =>
                {
                    self.retract(&mut slot, renewals, tx).await?
                }
                PoolError::Unsafe => {
                    slot = SlotRecord {
                        version: slot.version,
                        overlay_manifest: slot.overlay_manifest,
                        pending_overlay: slot.pending_overlay,
                        pending: Some(intent),
                        busy: false,
                        ..self.slots[i].clone()
                    };
                    slot.dirty(DirtyReason::Incomplete);
                }
                _ => {
                    let _ = reply.send(Err(PoolFailure::from(err)));
                    return Err(err);
                }
            }
            slot.commit(&self.repo, &self.store, None).await?;
            outcome = Err(PoolFailure::from(err));
        }
        self.slots[i] = slot;
        match outcome {
            Ok(Some(grant)) => self.deliver(i, grant, reply, renewals, tx).await,
            result => {
                self.publish(tx);
                let _ = reply.send(result.map(|_| Reply::Updated(self.slots[i].summary())));
                Ok(())
            }
        }
    }

    async fn deliver(
        &mut self,
        i: usize,
        grant: Grant,
        reply: oneshot::Sender<std::result::Result<Reply, PoolFailure>>,
        renewals: &mut mpsc::Receiver<Renewal>,
        tx: &Latest,
    ) -> Result<()> {
        let generation = self.slots[i].version;
        let verified = self.slots[i]
            .verify(&self.root, &self.repo, self.backend.as_ref())
            .is_ok();
        if verified && !self.slots[i].expired() {
            self.publish(tx);
            // A successful send can still be cancelled before the receiver
            // polls. Only its synchronous receipt transfers ownership.
            let (received, mut receipt) = oneshot::channel();
            if reply
                .send(Ok(Reply::Granted(grant.credential, received)))
                .is_ok()
            {
                let delivery = async {
                    match tokio::time::timeout(Duration::from_secs(5), &mut receipt).await {
                        Ok(result) => result.is_ok(),
                        Err(_) => {
                            receipt.close();
                            receipt.try_recv().is_ok()
                        }
                    }
                };
                if self.during(delivery, renewals, tx).await? {
                    return Ok(());
                }
            }
        } else {
            let _ = reply.send(Err(PoolFailure::new(PoolError::RecoveryRequired)));
        }
        // Only retract the exact committed generation. If expiry won,
        // leave the quarantine in place rather than overriding it.
        if self.slots[i].version == generation {
            let mut slot = self.slots[i].clone();
            let valid = verified
                && slot
                    .verify(&self.root, &self.repo, self.backend.as_ref())
                    .is_ok();
            if let Some(BindingGrant::Rebind { restore_state, .. }) = grant.binding {
                if valid {
                    slot.restore_reacquire(restore_state);
                } else {
                    slot.lease_hash = None;
                    slot.dirty(DirtyReason::WriterUnverified);
                }
                slot.commit(&self.repo, &self.store, None).await?;
            } else {
                let returning = valid && self.repo.config.external_git.is_some();
                if returning {
                    slot.mark_returning(ExternalReturn::Release)?;
                } else {
                    slot.undelivered();
                    if !valid {
                        slot.dirty(DirtyReason::WriterUnverified);
                    }
                }
                let new_binding = match grant.binding {
                    Some(BindingGrant::New(sid)) => Some(sid),
                    _ => None,
                };
                // Atomically revoke this exact generation and its binding before
                // the hook can hand the tree to another writer.
                self.store.pool_retract(&mut slot, new_binding).await?;
                if returning {
                    self.slots[i] = slot.clone();
                    self.slots[i].busy = true;
                    self.publish(tx);
                    self.return_undelivered(&mut slot, renewals, tx).await?;
                    if slot.state == SlotState::Idle {
                        slot.commit(&self.repo, &self.store, None).await?;
                    }
                }
            }
            self.slots[i] = slot;
            self.publish(tx);
        }
        Ok(())
    }
}

impl Claimant {
    pub(super) fn validate(&self) -> Result<()> {
        let valid = |s: &str| {
            !s.trim().is_empty()
                && !runtime::has_credential(s)
                && s.len() <= 256
                && !s.chars().any(char::is_control)
        };
        match self {
            Self::Session {
                session_id,
                handle,
                channel_id,
                ..
            } if valid(session_id)
                && handle.as_deref().is_none_or(valid)
                && channel_id.as_deref().is_none_or(valid) =>
            {
                Ok(())
            }
            Self::External {
                client,
                run_id,
                ttl_ms,
            } if valid(client) && valid(run_id) => ttl(*ttl_ms).map(|_| ()),
            _ => Err(PoolError::InvalidRequest),
        }
    }

    fn owner(&self) -> Result<LeaseOwner> {
        match self {
            Self::Session {
                session_id,
                handle,
                channel_id,
                ..
            } if !session_id.is_empty() => Ok(LeaseOwner::Session {
                session_id: session_id.clone(),
                handle: handle.clone(),
                channel_id: channel_id.clone(),
            }),
            Self::External {
                client,
                run_id,
                ttl_ms,
            } if !client.is_empty() && !run_id.is_empty() => {
                ttl(*ttl_ms)?;
                Ok(LeaseOwner::External {
                    client: client.clone(),
                    run_id: run_id.clone(),
                    expires_at_ms: now_ms() + ttl_ms,
                })
            }
            _ => Err(PoolError::InvalidRequest),
        }
    }
}

impl Journal {
    async fn perform(
        &mut self,
        repo: &Repository,
        backend: &dyn PoolBackend,
        root: &root::RootLock,
        action: Action,
        base: Option<Base>,
    ) -> Result<Option<Grant>> {
        let acquiring = matches!(action, Action::Acquire(_));
        let outcome = self.apply(repo, backend, root, action, base).await;
        if acquiring && repo.config.external_git.is_some() && outcome.is_err() {
            if self.slot.anchor.is_some() {
                // A verified, newly claimed directory is ours even when Git
                // rejected its registration. Never compensate a duplicate.
                let _ = self
                    .slot
                    .return_external(repo, backend, &self.store, ExternalReturn::Compensate)
                    .await;
            } else if matches!(outcome, Err(PoolError::Busy)) {
                self.slot.clear_external(repo);
            }
        } else {
            self.slot
                .release_if_idle(repo, backend, &self.store)
                .await?;
        }
        outcome
    }

    async fn apply(
        &mut self,
        repo: &Repository,
        backend: &dyn PoolBackend,
        root: &root::RootLock,
        action: Action,
        mut base: Option<Base>,
    ) -> Result<Option<Grant>> {
        if root.verify().is_err() {
            self.slot.dirty(DirtyReason::WriterUnverified);
            return Err(PoolError::RecoveryRequired);
        }
        // A hook may already have transferred the checkout in place. Even an
        // identical directory and registration cannot prove we still own it.
        let reset_external =
            repo.config.external_git.is_some() && matches!(action, Action::Reset(..));
        let reconcile = reset_external && (self.slot.returning() || self.slot.anchor.is_none());
        let invalid = !reconcile
            && self.slot.anchor.is_some()
            && self.slot.verify(root, repo, backend).is_err();
        if reconcile
            || (reset_external
                && invalid
                && (self.slot.observed.is_none() || vcs::absent(&self.slot.path)))
        {
            // A private ref can outlive the checkout. Reconcile it through
            // the source before making this slot ID available again.
            git::retire_external_pin(repo, &self.slot).await?;
            self.slot.clear_external(repo);
            return Ok(None);
        }
        if invalid {
            self.slot.dirty(DirtyReason::WriterUnverified);
            return Err(PoolError::RecoveryRequired);
        }
        if matches!(action, Action::Release(_, _, WriterStatus::Unverified)) {
            self.slot.dirty(DirtyReason::WriterUnverified);
            return Ok(None);
        }
        if matches!(action, Action::Release(_, _, WriterStatus::Fenced)) {
            self.slot.dirty(DirtyReason::Fenced);
            return Ok(None);
        }
        // A confirmed discard of unprovable lineage uses the same in-place
        // reset as the operator, but only against the reviewed bytes and base.
        if matches!(action, Action::Discard(_)) && self.slot.unverified_lineage() {
            let review = backend.review_discard(repo, &self.slot).await.ok();
            if review != self.slot.discard_review {
                self.slot.discard_review = review;
                return Err(PoolError::Changed);
            }
            let reviewed = review.ok_or(PoolError::RecoveryRequired)?.base;
            self.checkpoint(Phase::Prepared, reviewed.rev.clone(), None)
                .await?;
            base = Some(reviewed);
        } else if self.slot.anchor.is_some() && !matches!(action, Action::Reset(..)) {
            let obs = match backend.inspect(repo, &self.slot).await {
                Ok(obs) => obs,
                Err(e) => {
                    self.slot.failed_inspection(repo, backend, e).await;
                    if e == PoolError::RecoveryRequired {
                        return Err(e);
                    }
                    if matches!(action, Action::Refresh(..)) {
                        return Ok(None);
                    }
                    return Err(PoolError::Changed);
                }
            };
            let was_idle = matches!(self.slot.state, SlotState::Idle);
            let was_idle_move = jj::idle_move(&self.slot, &obs);
            let prev_obs = self.slot.observed.clone();
            let changed = self.slot.record_inspection(obs);
            if matches!(action, Action::Release(..) | Action::Refresh(..)) {
                if !was_idle
                    && !was_idle_move
                    && matches!(self.slot.state, SlotState::Idle)
                    && self
                        .slot
                        .observed
                        .as_ref()
                        .is_some_and(|o| o.ahead == 0 && o.dirty.is_none())
                {
                    if let Some(current_obs) = self.slot.observed.clone() {
                        let needs_reclaim = current_obs.head != current_obs.target
                            || self
                                .slot
                                .anchor
                                .as_ref()
                                .is_some_and(|a| a.expected_head != current_obs.head);
                        if needs_reclaim {
                            let reclaimed = backend
                                .reclaim_clean_merged(repo, &self.slot, current_obs)
                                .await?;
                            if reclaimed.ahead != 0 || reclaimed.dirty.is_some() {
                                return Err(PoolError::RecoveryRequired);
                            }
                            if let Some(anchor) = self.slot.anchor.as_mut() {
                                anchor.base_rev = reclaimed.head.clone();
                                anchor.expected_head = reclaimed.head.clone();
                                anchor.cursor = reclaimed.cursor.clone();
                            }
                            self.slot.lease_hash = None;
                            self.slot.observe(reclaimed);
                        }
                    }
                }
                return Ok(None);
            }
            // Sequential parallel lands: when a sibling advanced `base_ref`
            // (`target`) while this slot's own commits/tree stayed untouched,
            // proceed directly into the existing jj rebase / git replay path.
            let target_only_advance = matches!(action, Action::Land(..))
                && prev_obs
                    .as_ref()
                    .zip(self.slot.observed.as_ref())
                    .is_some_and(|(old, cur)| old.same_slot_work(cur) && cur.dirty.is_none());
            if changed && !matches!(action, Action::Reacquire(..)) && !target_only_advance {
                return Err(PoolError::Changed);
            }
        }
        if let Action::Reacquire(_, session_id) = action {
            if matches!(
                self.slot.state,
                SlotState::Dirty {
                    reason: DirtyReason::Drift,
                    ..
                }
            ) {
                return Err(PoolError::Changed);
            }
            let restore_state = self.slot.state.clone();
            let (base_ref, base_rev) = {
                let anchor = self
                    .slot
                    .anchor
                    .as_ref()
                    .filter(|a| a.bound_session)
                    .ok_or(PoolError::StaleLease)?;
                let owns = |owner: &LeaseOwner| matches!(owner, LeaseOwner::Session { session_id: sid, .. } if sid == &session_id);
                match &self.slot.state {
                    SlotState::Dirty {
                        last_owner,
                        reason: DirtyReason::Edits | DirtyReason::Conflict,
                        ..
                    }
                    | SlotState::ReadyToLand { last_owner, .. } => {
                        if !owns(last_owner) {
                            return Err(PoolError::StaleLease);
                        }
                    }
                    SlotState::Idle => {
                        if !owns(&anchor.last_owner) {
                            return Err(PoolError::StaleLease);
                        }
                    }
                    SlotState::Dirty { .. } => return Err(PoolError::RecoveryRequired),
                    SlotState::Leased { .. } => return Err(PoolError::StaleLease),
                }
                (anchor.base_ref.clone(), anchor.base_rev.clone())
            };
            let (owner, task) = self.slot.owner_task();
            let lease_id = LeaseId(format!("cant_lease_{}", Uuid::new_v4().simple()));
            let (sccache, env) = vcs::slot_sccache(repo.sccache, &[]);
            self.slot.lease_hash = Some(*hash(&lease_id).as_bytes());
            self.slot.sccache = sccache;
            self.slot.state = SlotState::Leased {
                owner,
                task,
                base_ref,
                base_rev: base_rev.clone(),
                leased_at_ms: now_ms(),
            };
            self.slot.discard_review = None;
            if self.slot.verify(root, repo, backend).is_err() {
                self.slot.dirty(DirtyReason::WriterUnverified);
                self.slot.lease_hash = None;
                return Err(PoolError::RecoveryRequired);
            }
            return Ok(Some(Grant {
                credential: LeaseGrant {
                    slot_id: self.slot.id.clone(),
                    path: self.slot.path.clone(),
                    lease_id,
                    base_rev,
                    env,
                    expires_at_ms: None,
                },
                binding: Some(BindingGrant::Rebind {
                    session_id,
                    restore_state,
                }),
            }));
        }
        if let Some(ext) = &repo.config.external_git {
            if matches!(action, Action::Acquire(_)) {
                let base = base.as_ref().ok_or(PoolError::RecoveryRequired)?;
                let (path, identity) = external::acquire(repo, ext, &self.slot.id, base).await?;
                let (last_owner, task) = self.slot.owner_task();
                self.slot.path = path;
                self.slot.anchor = Some(Anchor {
                    identity,
                    head_mode: CheckoutHead::Unknown,
                    base_ref: base.name.clone(),
                    returning: None,
                    base_rev: base.rev.clone(),
                    expected_head: base.rev.clone(),
                    cursor: String::new(),
                    last_owner,
                    task,
                    bound_session: false,
                });
                self.store.pool_cas(&mut self.slot, None).await?;
            }
            self.resolve_external_head(repo).await?;
            if matches!(action, Action::Reset(..) | Action::Discard(_)) && ext.discard_cmd.is_some()
            {
                if matches!(action, Action::Discard(_)) && base.is_none() {
                    self.checkpoint(
                        Phase::Prepared,
                        vcs::previous(&self.slot)?.target.clone(),
                        None,
                    )
                    .await?;
                }
                self.slot
                    .return_external(repo, backend, &self.store, ExternalReturn::Discard)
                    .await?;
                return Ok(None);
            }
        }
        if let Some(base) = base {
            let provisioned = backend.provision(repo, self, &base).await?;
            let obs = provisioned.observed;
            if obs.dirty.is_some()
                || obs.ahead != 0
                || obs.head != base.rev
                || obs.target != base.rev
            {
                return Err(PoolError::Unsafe);
            }
            if self
                .slot
                .anchor
                .as_ref()
                .is_some_and(|a| a.identity != provisioned.identity)
            {
                return Err(PoolError::RecoveryRequired);
            }
            self.slot.path = provisioned.path;
            let grant = if let Action::Acquire(args) = action {
                let owner = args.claimant.owner()?;
                let binding = match args.claimant {
                    Claimant::Session {
                        session_id,
                        bind_cwd: true,
                        ..
                    } => Some(session_id),
                    Claimant::External { ttl_ms, .. } => {
                        self.slot.deadline = Some(Instant::now() + ttl(ttl_ms)?);
                        None
                    }
                    _ => None,
                };
                let lease_id = LeaseId(format!("cant_lease_{}", Uuid::new_v4().simple()));
                self.slot.lease_hash = Some(*hash(&lease_id).as_bytes());
                self.slot.state = SlotState::Leased {
                    owner,
                    task: args.task,
                    base_ref: base.name.clone(),
                    base_rev: obs.head.clone(),
                    leased_at_ms: now_ms(),
                };
                Some(Grant {
                    credential: LeaseGrant {
                        slot_id: self.slot.id.clone(),
                        path: self.slot.path.clone(),
                        lease_id,
                        base_rev: obs.head.clone(),
                        env: provisioned.env,
                        expires_at_ms: self.slot.expiry(),
                    },
                    binding: binding.map(BindingGrant::New),
                })
            } else {
                None
            };
            let (last_owner, task) = self.slot.owner_task();
            self.slot.anchor = Some(Anchor {
                bound_session: grant.as_ref().is_some_and(|g| g.binding.is_some()),
                head_mode: provisioned.head_mode,
                returning: None,
                identity: provisioned.identity,
                base_ref: base.name,
                base_rev: obs.head.clone(),
                expected_head: obs.head.clone(),
                cursor: obs.cursor.clone(),
                last_owner,
                task,
            });
            if self.slot.pending_overlay.is_some() {
                return Err(PoolError::RecoveryRequired);
            }
            self.slot.sccache = provisioned.sccache;
            self.slot.overlay_manifest = provisioned.overlay_manifest;
            self.slot.observed = Some(obs);
            self.slot.discard_review = None;
            self.slot.observed_at_ms = Some(now_ms());
            if self.slot.verify(root, repo, backend).is_err() {
                self.slot.dirty(DirtyReason::WriterUnverified);
                self.slot.lease_hash = None;
                return Err(PoolError::RecoveryRequired);
            }
            if grant.is_none() {
                self.slot.lease_hash = None;
                self.slot.state = SlotState::Idle;
            }
            return Ok(grant);
        }
        let observed = match action {
            Action::Land(_, _, ref target_ref) => {
                let observed = backend.land(repo, self).await?;
                let separate_branch = target_ref.as_deref().is_some_and(|dest| {
                    self.slot
                        .anchor
                        .as_ref()
                        .is_some_and(|a| dest != a.base_ref)
                });
                let valid_post = if separate_branch {
                    observed.target == observed.head
                        && self.slot.pending.as_ref().is_some_and(|intent| {
                            intent.phase == Phase::Published && intent.candidate.is_some()
                        })
                } else {
                    observed.target == observed.head
                        && self.slot.pending.as_ref().is_some_and(|intent| {
                            intent.phase == Phase::Published
                                && intent.candidate.as_ref() == Some(&observed.head)
                        })
                };
                if !valid_post {
                    return Err(PoolError::RecoveryRequired);
                }
                observed
            }
            Action::Discard(_) => {
                let target = self
                    .slot
                    .observed
                    .as_ref()
                    .ok_or(PoolError::RecoveryRequired)?
                    .target
                    .clone();
                self.checkpoint(Phase::Prepared, target.clone(), None)
                    .await?;
                let observed = backend.discard(repo, self).await?;
                if observed.head != target || observed.target != target {
                    return Err(PoolError::RecoveryRequired);
                }
                observed
            }
            _ => return Err(PoolError::RecoveryRequired),
        };
        if observed.dirty.is_some() || observed.ahead != 0 {
            return Err(PoolError::RecoveryRequired);
        }
        let anchor = self
            .slot
            .anchor
            .as_mut()
            .ok_or(PoolError::RecoveryRequired)?;
        anchor.expected_head = observed.head.clone();
        anchor.cursor = observed.cursor.clone();
        self.slot.observe(observed);
        Ok(None)
    }
}
