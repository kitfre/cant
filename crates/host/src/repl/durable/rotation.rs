use super::*;

// Hold the retiring workspace through the rotation commit. Never await a runner
// while holding the slot map, session gate or registry. A failed commit leaves
// the launch and its admission exactly where they were.
pub(crate) struct Rotation {
    slots: tokio::sync::OwnedMutexGuard<HashMap<SlotKey, WorkspaceSlot>>,
    workspace: Option<Retiring>,
}

type LockedWorkspace = tokio::sync::OwnedMutexGuard<ReplWorkspace>;

enum Retiring {
    Keep(LockedWorkspace),
    Switch {
        key: SlotKey,
        scope: ScopeGuard,
        pins: Arc<crate::capabilities::workspace::Pins>,
        names: Vec<String>,
        _probe: tokio::task::JoinHandle<LockedWorkspace>,
    },
}

impl ManagedWorkspaces {
    pub(crate) async fn prepare_rotation(
        &self,
        session: &cant_protocol::daemon::SessionSummary,
        guest: GuestId,
        switching: bool,
    ) -> Result<Option<Rotation>, String> {
        let Some(slots) = self.0.upgrade() else {
            return Ok(None);
        };
        let map = slots.clone().lock_owned().await;
        let key = SlotKey {
            sid: session.id.clone(),
            guest: guest.as_str(),
            cwd: session.cwd.clone(),
            partition: session.channel_id.clone().map_or(
                crate::store::checkpoints::Partition::Unbound,
                crate::store::checkpoints::Partition::Channel,
            ),
        };
        let Some(slot) = map.get(&key).filter(|slot| {
            slot.watch.as_ref().is_some_and(|w| {
                w.scope.is_managed() && (!w.scope.is_revoked() || w.scope.parked())
            })
        }) else {
            return Ok(Some(Rotation {
                slots: map,
                workspace: None,
            }));
        };
        let workspace = slot.workspace.clone();
        let parked = slot.watch.as_ref().unwrap().scope.parked();
        drop(map);
        let mut ws = workspace.clone().lock_owned().await;
        let durable = ws.durable.as_ref().ok_or(STALE)?;
        if durable.scope.authority_revoked().is_cancelled()
            || (!parked && durable.scope.is_revoked())
        {
            return Err(STALE.into());
        }
        if durable.is_deferred() && !ws.flush_deferred().await {
            return Err("Unable to save REPL checkpoint".into());
        }
        let retiring = if switching {
            let pins = Arc::new(ws.pins.copy_for_rotation());
            let scope = ws.durable.as_ref().unwrap().scope.clone();
            // Do not cancel a partial stdio frame on timeout: if SQLite then
            // refuses rotation the next caller must not read the probe reply.
            // The task (then its output) holds the guard through commit. A
            // successful switch revokes the launch, ending any outstanding read.
            let (tx, rx) = tokio::sync::oneshot::channel();
            let probe = tokio::spawn(async move {
                let _ = tx.send(ws.rotation_bindings().await.unwrap_or_default());
                ws
            });
            let names = tokio::time::timeout(std::time::Duration::from_millis(500), rx)
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_default();
            Retiring::Switch {
                key: key.clone(),
                scope,
                pins,
                names,
                _probe: probe,
            }
        } else {
            Retiring::Keep(ws)
        };
        let map = slots.lock_owned().await;
        if !map
            .get(&key)
            .is_some_and(|s| Arc::ptr_eq(&s.workspace, &workspace))
        {
            return Err(STALE.into());
        }
        Ok(Some(Rotation {
            slots: map,
            workspace: Some(retiring),
        }))
    }
}

impl ReplWorkspace {
    // Metadata only. A changed catalog or unavailable runner should omit names,
    // not restart a workspace if the subsequent rotation commit fails.
    pub(super) async fn rotation_bindings(&mut self) -> Option<Vec<String>> {
        let d = self.durable.as_ref()?;
        if d.scope.is_revoked()
            || !matches!(d.phase, Phase::Idle { .. })
            || self.catalog.version() != d.version
            || !self.executor.as_mut()?.checkpoint_idle()
        {
            return None;
        }
        let reply = self.sessions.reply_routes.snapshot(&self.session_id);
        let (catalog, _) = self.snapshot_catalog(&reply).ok()?;
        let _ticket = self.sessions.checkpoint_ticket(&d.scope).ok()?;
        let executor = self.executor.as_mut()?;
        let response = tokio::select! {
            biased;
            _ = d.scope.revoked() => return None,
            result = executor.search_user_bindings(
                self.language.identity(), catalog.bindings(), catalog.preludes,
            ) => result?,
        };
        Some(
            response["items"]
                .as_array()?
                .iter()
                .filter_map(|v| v["name"].as_str())
                .filter(|name| {
                    !name.is_empty()
                        && name.len() <= 96
                        && !name.contains(|c: char| c.is_whitespace() || c.is_control())
                })
                .take(20)
                .map(str::to_owned)
                .collect(),
        )
    }
}

impl Rotation {
    pub(crate) fn commit(&mut self, sessions: &SessionManager) -> Vec<String> {
        match &mut self.workspace {
            Some(Retiring::Switch {
                key,
                scope,
                pins,
                names,
                ..
            }) if !scope.authority_revoked().is_cancelled() => {
                sessions.carry_pins(scope, pins.clone());
                scope.set_parked(false);
                self.slots.remove(key);
                std::mem::take(names)
            }
            Some(Retiring::Keep(ws)) => {
                let scope = &ws.durable.as_ref().unwrap().scope;
                if !scope.authority_revoked().is_cancelled() {
                    // Only a new exact managed launch may reclaim this idle runner.
                    scope.set_parked(true);
                    sessions.carry_pins(scope, ws.pins.clone());
                }
                vec![]
            }
            _ => vec![],
        }
    }
}

impl WorkspaceSlot {
    pub(in crate::repl) fn resume_rotation(
        &mut self,
        selected: &Selection,
        slots: &Arc<Slots>,
        key: &SlotKey,
    ) -> Result<(), String> {
        let JanetObservation::Managed(id) = &selected.observation else {
            return Err(STALE.into());
        };
        let old = self.watch.as_ref().unwrap();
        let next = &selected.scope;
        if !next.is_managed()
            || next.is_revoked()
            || old.scope.scope() != next.scope()
            || old.scope.authority_revoked().is_cancelled()
        {
            return Err(STALE.into());
        }
        let mut ws = self.workspace.try_lock().map_err(|_| STALE)?;
        let d = ws.durable.as_mut().ok_or(STALE)?;
        if let Phase::Idle { cursor, .. } = &mut d.phase {
            cursor.resume_rotation(next).map_err(|_| STALE)?;
        }
        old.scope.set_parked(false);
        d.scope = next.clone();
        // Do not upgrade existing metadata references held by the old caller.
        self.meta = Arc::new(WorkspaceMeta {
            authority: Some((next.clone(), Some(id.clone()))),
            contracts: std::sync::Mutex::new(ws.meta.contracts.lock().unwrap().clone()),
            ptys: ws.meta.ptys.clone(),
            state: std::sync::Mutex::new(ws.meta.live_state()),
            ..WorkspaceMeta::new(
                ws.session_id.clone(),
                &ws.cwd,
                ws.workspace_id.clone(),
                ws.language.identity(),
            )
        });
        ws.meta = self.meta.clone();
        self.watch = Some(Watch::monitor(selected, slots, key.clone()));
        Ok(())
    }
}
