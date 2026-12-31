use super::*;

// Hold the retiring workspace through the rotation commit. Never await a runner
// while holding the slot map, session gate or registry. A failed commit leaves
// the launch and its admission exactly where they were.
pub(crate) struct Rotation {
    slots: tokio::sync::OwnedMutexGuard<HashMap<SlotKey, WorkspaceSlot>>,
    workspace: Option<(SlotKey, tokio::sync::OwnedMutexGuard<ReplWorkspace>)>,
    switch: Option<(Arc<crate::capabilities::workspace::Pins>, Vec<String>)>,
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
                switch: None,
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
        let switch = if switching {
            let pins = Arc::new(ws.pins.copy_for_rotation());
            let names = if parked {
                vec![]
            } else {
                ws.rotation_bindings().await.unwrap_or_default()
            };
            Some((pins, names))
        } else {
            None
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
            workspace: Some((key, ws)),
            switch,
        }))
    }
}

impl ReplWorkspace {
    // Metadata only. A changed catalog or unavailable runner should omit names,
    // not restart a workspace if the subsequent rotation commit fails.
    async fn rotation_bindings(&mut self) -> Option<Vec<String>> {
        self.executor.as_mut().filter(|e| e.is_alive())?;
        let reply = self.sessions.reply_routes.snapshot(&self.session_id);
        let (catalog, contracts) = self.snapshot_catalog(&reply).ok()?;
        let plan = Plan {
            catalog,
            contracts,
            reservations: None,
        };
        let response = self
            .run_scoped(
                ReplRequest::Search {
                    query: None,
                    origin: Some(cant_protocol::runner::ReplOrigin::User),
                    offset: None,
                    limit: Some(20),
                },
                Turn::Janet(Some(Box::new(plan))),
                BTreeMap::new(),
            )
            .await;
        Some(
            response.raw_value?["items"]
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
    pub(crate) fn commit(&mut self) -> Vec<String> {
        let Some((key, ws)) = &self.workspace else {
            return vec![];
        };
        let scope = &ws.durable.as_ref().unwrap().scope;
        if scope.authority_revoked().is_cancelled() {
            return vec![];
        }
        if let Some((pins, names)) = self.switch.take() {
            ws.sessions.carry_pins(scope, pins);
            scope.set_parked(false);
            self.slots.remove(key);
            names
        } else {
            // Only a new exact managed launch may reclaim this idle runner.
            scope.set_parked(true);
            ws.sessions.carry_pins(scope, ws.pins.clone());
            vec![]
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
