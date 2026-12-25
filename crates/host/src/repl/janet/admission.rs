//! An idle child stays owned by the workspace until final admission. A cold
//! candidate, its restored locks and a proposed catalog are disposable until then.
use super::*;
use crate::executor::janet::{
    verify_upgrade_candidate, EncodedMounts, OpenError, Opened, RestoreError,
};
use crate::language::Language;
use crate::store::janet::Verified;
use cant_protocol::runner::{checkpoint::Offer, MountedPrelude};

pub(super) const MISMATCH: &str = "Mounted preludes changed. Restore the exact prelude set and retry, or explicitly reset the workspace.";
pub(super) const OVERFLOW: &str = "Janet catalog reservations exceed the checkpoint limit.";

pub(in crate::repl) struct Intent {
    rows: Vec<MountedPrelude>,
    encoded: EncodedMounts,
}

impl Intent {
    pub(in crate::repl) fn capture(
        sessions: &SessionManager,
        request: &ReplRequest,
        language: Language,
    ) -> Result<Option<Self>, String> {
        if matches!(
            request,
            ReplRequest::History { .. } | ReplRequest::Reset | ReplRequest::Close
        ) {
            return Ok(None);
        }
        let rows = sessions.preludes.snapshot_for(language)?;
        let encoded = EncodedMounts::new(&rows)?;
        Ok(Some(Self { rows, encoded }))
    }
}

pub(in crate::repl) struct Pending<'a, 'w> {
    pub slots: &'a Slots,
    pub key: &'a SlotKey,
    pub workspace: &'w Arc<Mutex<ReplWorkspace>>,
    pub owner: &'a ScopeGuard,
    pub observation: &'a JanetObservation,
    pub attached: Option<&'a str>,
    pub disabled: &'a [String],
}

impl<'w> Pending<'_, 'w> {
    fn slot<'s>(
        &self,
        slots: &'s mut HashMap<SlotKey, WorkspaceSlot>,
        ws: &mut ReplWorkspace,
    ) -> Result<&'s mut WorkspaceSlot, String> {
        let slot = slots
            .get_mut(self.key)
            .filter(|s| Arc::ptr_eq(&s.workspace, self.workspace))
            .ok_or(STALE)?;
        if self.owner.is_revoked()
            || !ws
                .durable
                .as_ref()
                .is_some_and(|d| d.scope.same_epoch(self.owner))
            || self
                .attached
                .is_some_and(|id| id != ws.workspace_id || !slot.visible())
        {
            return Err(STALE.into());
        }
        // Switching backends must not revoke a suspended workspace. Its scope
        // can therefore outlive a route, even through an A→B→A switch. Recheck
        // this request's observation after queuing and again after cold staging.
        if let JanetObservation::Room(route) = self.observation {
            drop(
                ws.comms
                    .check_repl_route(&self.key.sid, &route.channel_id, &route.epoch)
                    .map_err(|_| STALE)?,
            );
        }
        // UUID equality alone is insufficient: a LiveOnly loss retains its UUID.
        // Probe again after the final wait for the slot map. Cleanly reaped
        // workspaces (`Phase::Reaped`) keep their UUID and cold-restore
        // transparently on the next op (including `Attached`).
        if self.attached.is_some() && !ws.live_janet() && !ws.reaped_cold() {
            ws.rotate_dead();
            slot.meta = ws.meta.clone();
            return Err(STALE.into());
        }
        Ok(slot)
    }

    pub(in crate::repl) async fn admit(
        &self,
        intent: Option<Intent>,
        reply: &Snapshot,
    ) -> Result<(tokio::sync::MutexGuard<'w, ReplWorkspace>, Turn), String> {
        let mut ws = tokio::select! {
            biased;
            _ = self.owner.revoked() => return Err(STALE.into()),
            ws = self.workspace.lock() => ws,
        };
        let intent = {
            let mut slots = self.slots.lock().await;
            let slot = self.slot(&mut slots, &mut ws)?;
            if self.attached.is_some() {
                ws.check_attachment(self.disabled)?;
            }
            let Some(intent) = intent else {
                slot.watch.as_mut().unwrap().published = true;
                return Ok((ws, Turn::Janet(None)));
            };
            intent
        };
        let live = ws.live_janet();
        let disabled = if self.attached.is_some() {
            &ws.disabled_namespaces
        } else {
            self.disabled
        };
        let staged = ws.stage(intent, live, reply, disabled).await;
        let mut slots = self.slots.lock().await;
        let slot = self.slot(&mut slots, &mut ws)?;
        let plan = staged?.publish(&mut ws)?;
        slot.meta = ws.meta.clone();
        slot.watch.as_mut().unwrap().published = true;
        Ok((ws, Turn::Janet(plan)))
    }
}

type Restored = (u64, Option<RunnerUsage>, GenerationContracts);
type Candidate = Opened<Restored>;

fn restore_generation(
    meta: ResumeMeta,
    catalog: &CapabilityCatalog,
    language: &dyn GuestLanguage,
    id: MountId,
    rows: &[MountedPrelude],
) -> Result<Restored, RestoreError> {
    if meta.generation == 0
        || meta.generation == u64::MAX
        || (language.identity().guest() == Some(GuestId::Janet) && meta.usage.is_some())
    {
        return Err(RestoreError::Invalid);
    }
    let locks = GenerationContracts::unpack(&meta.reservations, catalog, language, id, rows)?;
    Ok((meta.generation, meta.usage, locks))
}

fn check_upgrade_generation(
    meta: Option<ResumeMeta>,
    primary: bool,
    catalog: &CapabilityCatalog,
    language: &dyn GuestLanguage,
    id: MountId,
    rows: &[MountedPrelude],
) -> Result<(), RestoreError> {
    let locks = if let Some(meta) = meta {
        restore_generation(meta, catalog, language, id, rows)?.2
    } else {
        GenerationContracts::check_builtins(catalog, language, rows)
            .map_err(|_| RestoreError::Invalid)?;
        let mut locks = GenerationContracts::default();
        if !locks.reserve_exports(rows, language) {
            return Err(RestoreError::Invalid);
        }
        locks
    };
    // Older workers may share the current builtin fingerprint, but a
    // primary must never adopt a restricted historical generation.
    if (primary && !locks.uses_current_builtins()) || locks.pack(catalog, id).is_none() {
        return Err(RestoreError::Invalid);
    }
    Ok(())
}

/// Check one side against the same frozen prelude snapshot as its counterpart.
/// The caller rechecks that snapshot before committing the switch.
pub(in crate::repl) async fn verify_upgrade_side(
    language: &dyn GuestLanguage,
    catalog: &CapabilityCatalog,
    budgets: &ReplBudgets,
    expected: Offer,
    saved: Option<Verified>,
    current: bool,
    rows: &[MountedPrelude],
) -> Result<MountId, String> {
    let identity = language.identity();
    if identity.guest() != Some(GuestId::Janet) {
        return Err("REPL upgrades require Janet.".into());
    }
    crate::sessions::validate_mounts(identity, rows)?;
    let encoded = EncodedMounts::new(rows)?;
    let id = encoded.id;
    verify_upgrade_candidate(
        language.runner_command()?,
        identity,
        *budgets,
        expected,
        saved,
        encoded,
        |primary, meta| {
            if primary != current {
                return Err(RestoreError::Invalid);
            }
            check_upgrade_generation(meta, primary, catalog, language, id, rows)
        },
    )
    .await
    .map_err(|error| match error {
        OpenError::Mismatch => "Mounted preludes differ from the saved Janet workspace.",
        OpenError::Lost(_) => "Cannot validate the Janet workspace with its exact runner.",
    })?;
    Ok(id)
}

pub(super) enum Stage {
    Lost(Option<String>),
    Ready {
        plan: Box<Plan>,
        opened: Option<Box<Candidate>>,
        mounts: MountId,
    },
}

impl ReplWorkspace {
    fn live_janet(&mut self) -> bool {
        matches!(
            self.durable.as_ref().unwrap().phase,
            Phase::Idle { .. } | Phase::Deferred(_)
        ) && self
            .executor
            .as_mut()
            .is_some_and(RunnerExecutor::checkpoint_idle)
    }

    fn reaped_cold(&self) -> bool {
        self.durable
            .as_ref()
            .is_some_and(|d| matches!(d.phase, Phase::Reaped { .. }))
    }

    pub(super) async fn stage(
        &self,
        intent: Intent,
        live: bool,
        reply: &Snapshot,
        disabled: &[String],
    ) -> Result<Stage, String> {
        let d = self.durable.as_ref().unwrap();
        let Intent { rows, encoded } = intent;
        let id = encoded.id;
        let expected = match &d.phase {
            Phase::Idle {
                live_only: Some(_), ..
            } if !live => return Ok(Stage::Lost(None)),
            Phase::Deferred(_) if !live => return Ok(Stage::Lost(None)),
            Phase::Lost => return Ok(Stage::Lost(None)),
            Phase::Idle { mounts, .. }
            | Phase::Cold(Some((_, mounts)))
            | Phase::Reaped { mounts, .. } => Some(*mounts),
            Phase::Deferred(state) => Some(state.mounts),
            Phase::Cold(None) => None,
        };
        if expected.is_some_and(|mounts| mounts != id)
            || !self
                .sessions
                .preludes
                .matches_for(self.language.identity(), &rows)
        {
            return Err(MISMATCH.into());
        }
        GenerationContracts::check_builtins(&self.catalog, self.language.as_ref(), &rows)?;
        let opened = if live {
            None
        } else {
            let Ok(command) = self.language.runner_command() else {
                return Ok(Stage::Lost(None));
            };
            let open = RunnerExecutor::open_checkpoint(
                command,
                self.language.identity(),
                self.budgets,
                &self.store,
                &d.scope,
                encoded,
                |meta| {
                    if self.catalog.version() != d.version {
                        return Err(RestoreError::Invalid);
                    }
                    restore_generation(meta, &self.catalog, self.language.as_ref(), id, &rows)
                },
            );
            let result = tokio::select! {
                biased;
                _ = d.scope.revoked() => return Err(STALE.into()),
                result = open => result,
            };
            match result {
                Err(OpenError::Mismatch) => return Err(MISMATCH.into()),
                Err(OpenError::Lost(reason)) => return Ok(Stage::Lost(Some(reason.to_string()))),
                Ok(candidate) => Some(Box::new(candidate)),
            }
        };
        self.stage_plan(rows, id, opened, reply, disabled)
    }

    pub(super) fn stage_plan(
        &self,
        rows: Vec<MountedPrelude>,
        mounts: MountId,
        opened: Option<Box<Candidate>>,
        reply: &Snapshot,
        disabled: &[String],
    ) -> Result<Stage, String> {
        let mut contracts = match (&self.durable.as_ref().unwrap().phase, &opened) {
            // Before the first Begin, an idle child can die with no image. Only
            // Empty has the default frontier; verified images have attempt > 0.
            (
                Phase::Idle { frontier, .. }
                | Phase::Cold(Some((frontier, _)))
                | Phase::Reaped { frontier, .. },
                Some(candidate),
            ) if *frontier != candidate.frontier => {
                return Ok(Stage::Lost(None));
            }
            (_, Some(candidate)) => candidate
                .restored
                .as_ref()
                .map(|(_, _, locks)| locks.clone())
                .unwrap_or_default(),
            (_, None) => self.meta.contracts.lock().unwrap().clone(),
        };
        let catalog = self.plan_catalog(reply, disabled, rows, &mut contracts);
        if !contracts.reserve_exports(&catalog.preludes, self.language.as_ref()) {
            return Err("Janet mounted exports conflict with the workspace catalog.".into());
        }
        let reservations = contracts.pack(&self.catalog, mounts).ok_or(OVERFLOW)?;
        let plan = Box::new(Plan {
            catalog,
            contracts,
            reservations: Some(reservations),
        });
        Ok(Stage::Ready {
            plan,
            opened,
            mounts,
        })
    }
}

impl Stage {
    // Last fallible mount check, under the workspace and slot locks. No registry
    // guard survives this read. Later remounts affect only the next admission.
    pub(super) fn publish(self, ws: &mut ReplWorkspace) -> Result<Option<Box<Plan>>, String> {
        let d = ws.durable.as_mut().unwrap();
        let (plan, opened, mounts) = match self {
            Self::Lost(reason) => {
                if reason.is_some() {
                    d.failure = reason;
                }
                d.restored = false;
                return Ok(None);
            }
            Self::Ready {
                plan,
                opened,
                mounts,
            } => (plan, opened, mounts),
        };
        if !ws
            .sessions
            .preludes
            .matches_for(ws.language.identity(), &plan.catalog.preludes)
        {
            return Err(MISMATCH.into());
        }
        d.restored = false;
        if ws.catalog.version() != d.version {
            return Ok(None);
        }
        if let Some(opened) = opened {
            ws.rotate_dead();
            let d = ws.durable.as_mut().unwrap();
            if let Some((generation, usage, locks)) = opened.restored {
                ws.generation = generation;
                ws.usage = usage;
                *ws.meta.contracts.lock().unwrap() = locks;
                d.restored = true;
            } else if let Some(reason) = opened.evicted_reason {
                d.pending_notice = Some(DurabilityNotice::Evicted(reason));
            }
            if opened.raw_bytes.is_some() {
                d.approx_bytes = opened.raw_bytes;
            }
            ws.executor = Some(opened.executor);
            ws.next_submission = opened.frontier.submission;
            ws.last_activity = Instant::now();
            d.phase = Phase::Idle {
                cursor: opened.cursor,
                frontier: opened.frontier,
                mounts,
                live_only: None,
            };
            ws.sync_meta();
        }
        Ok(Some(plan))
    }
}

#[test]
fn upgrade_worker_identity_is_not_a_catalog_fingerprint() {
    use crate::language::StubLang;

    let catalog = CapabilityCatalog::new();
    crate::capabilities::register_builtin_capabilities(&catalog);
    let id = EncodedMounts::new(&[]).unwrap().id;
    let check = |primary, locks: &GenerationContracts, saved_mounts| {
        let meta = ResumeMeta {
            generation: 1,
            usage: None,
            reservations: locks.pack(&catalog, saved_mounts).unwrap(),
        };
        check_upgrade_generation(Some(meta), primary, &catalog, &StubLang, id, &[])
    };
    let current = GenerationContracts::default();
    let legacy = GenerationContracts::unscoped_janet();
    assert!(check(true, &current, id).is_ok());
    assert!(check(false, &current, id).is_ok());
    assert!(check(false, &legacy, id).is_ok());
    assert_eq!(check(true, &legacy, id), Err(RestoreError::Invalid));
    assert_eq!(
        check(false, &current, MountId([0; 32])),
        Err(RestoreError::Mismatch)
    );
}

#[tokio::test]
async fn standalone_admission_ignores_primary_preludes() {
    use crate::{
        config::GuestId,
        language::{TEST_JANET, TEST_MONTY},
    };

    let sessions = SessionManager::new(Default::default());
    let js = GuestId::PsychoScript.language();
    let request = ReplRequest::Eval {
        code: "42".into(),
        inputs: Default::default(),
        tool_summary: None,
    };
    let capture = |language| Intent::capture(&sessions, &request, language);
    let registry = &sessions.preludes;
    registry.register_test_kind("demo.card/v1");
    let janet = capture(TEST_JANET).unwrap().unwrap();
    let standalone = capture(js).unwrap().unwrap();
    assert_eq!(janet.rows.len(), 1);
    assert!(standalone.rows.is_empty());
    assert!(registry.matches_for(js, &standalone.rows));
    assert!(!registry.matches_for(js, &janet.rows));
    assert!(capture(TEST_MONTY).is_err());
    assert!(!registry.matches_for(TEST_MONTY, &janet.rows));

    sessions.unmount_prelude("demo".into()).await.unwrap();
    assert!(!registry.matches_for(TEST_JANET, &janet.rows));
    assert!(registry.matches_for(js, &standalone.rows));
}
