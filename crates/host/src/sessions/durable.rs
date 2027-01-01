//! Resolve durable ownership before queuing, separately from the original REPL key.
use super::{
    DrainPhase, InteractiveDriver, SessionEntry, SessionManager, SessionSummary, StartSessionOpts,
};
use crate::config::SessionGuest;
use crate::language::{Language, Managed};
use crate::pool::runtime::Writer;
use crate::store::checkpoints::{Fault, Partition, Scope, ScopeGuard};
use cant_protocol::daemon::{AdapterScope, ReplLaunchId, ReplRoomRoute};
use std::path::Path;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub(crate) enum JanetObservation {
    Direct,
    Room(ReplRoomRoute),
    Managed(ReplLaunchId),
}

// Published once by the live interactive writer. A later request can observe
// this proof but never create or renew one, even for the same native handle.
pub(super) struct Published {
    id: ReplLaunchId,
    cwd: String,
    stop: CancellationToken,
}

impl Published {
    #[cfg(test)]
    pub(super) fn active_id(&self) -> Option<&ReplLaunchId> {
        (!self.stop.is_cancelled()).then_some(&self.id)
    }

    pub(super) fn cwd(&self) -> &str {
        &self.cwd
    }

    pub(super) fn stop_token(&self) -> CancellationToken {
        self.stop.clone()
    }

    pub(super) fn new(id: ReplLaunchId, cwd: String, writer: &CancellationToken) -> Self {
        Self {
            id,
            cwd,
            stop: writer.child_token(),
        }
    }
}

impl Drop for Published {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn indirect(sid: &str) -> bool {
    sid.starts_with("codex-")
        || sid.starts_with("worker-")
        || sid.starts_with("pi-worker-")
        || sid
            .strip_prefix("mcp-")
            .is_some_and(|pid| !pid.is_empty() && pid.bytes().all(|b| b.is_ascii_digit()))
}

// A restored session can outlive the daemon's guest configuration. Never infer
// its language from the new default, a client key or a checkpoint.
pub(super) fn resolve_guest(
    primary: Language,
    additional: &[Language],
    pin: Option<SessionGuest>,
) -> Result<Language, String> {
    let guest = pin.ok_or(
        "Session REPL guest is unknown. For an unpinned legacy session, set CANT_DATA_DIR to the \
         existing data directory and confirm its original guest with cant daemon \
         --adopt-legacy-guest <janet|monty> --adopt-legacy-session <id>.",
    )?;
    let SessionGuest::Repl(guest) = guest else {
        if additional.is_empty() {
            return Err("Native sessions require a mixed host".into());
        }
        return Ok(crate::language::NATIVE);
    };
    if let Some(&language) = additional.iter().find(|l| l.guest() == Some(guest)) {
        return Ok(language);
    }
    if primary.guest() != Some(guest) {
        if guest.language().integration().managed == Managed::MixedOnly {
            return Err(format!(
                "Session is pinned to {name} ({}). Resume with a mixed host that supports managed {name}.",
                guest.as_str(), name = guest.name()
            ));
        }
        return Err(format!(
            "Session is pinned to {} but this daemon runs {}. Restart Cant with the {} guest to resume.",
            guest.name(), primary.name, guest.as_str()
        ));
    }
    if primary.integration().managed != Managed::Primary {
        return Err(format!(
            "{} does not support managed sessions.",
            primary.name
        ));
    }
    Ok(primary)
}

impl SessionEntry {
    fn janet_launch(&self, sid: &str, id: &ReplLaunchId, language: Language) -> Option<&Published> {
        let launch = self.runtime.janet_launch.as_ref()?;
        (self.summary.id == sid
            && language.check_managed_driver(&self.summary.driver).is_ok()
            && &launch.id == id
            && self.runtime.active()
            && !launch.stop.is_cancelled())
        .then_some(launch)
    }
}

impl SessionManager {
    pub(crate) fn managed_language(&self, pin: Option<SessionGuest>) -> Result<Language, String> {
        resolve_guest(self.language, &self.additional_guests, pin)
    }

    /// Resolve identity at the same live launch fence as managed execution. The
    /// optional wire identity and cwd are assertions, never overrides.
    pub(crate) fn control_context(
        self: &std::sync::Arc<Self>,
        catalog: &std::sync::Arc<crate::capability::CapabilityCatalog>,
        sid: Option<String>,
        launch: Option<ReplLaunchId>,
        cwd: Option<String>,
        disabled_namespaces: Vec<String>,
    ) -> Result<
        (
            crate::capability::CallContext,
            Option<cant_protocol::daemon::AgentRole>,
        ),
        String,
    > {
        use crate::capability::{CallContext, CallOrigin};
        let (session_id, cwd, worker_driver, language, role) = if let Some(id) = &launch {
            let sid = sid
                .or_else(|| {
                    self.inner
                        .lock()
                        .unwrap()
                        .sessions
                        .iter()
                        .find_map(|(sid, entry)| {
                            (entry.runtime.janet_launch.as_ref().map(|l| &l.id) == Some(id))
                                .then(|| sid.clone())
                        })
                })
                .ok_or("Stale managed REPL launch")?;
            self.with_launch(&sid, id, |session, language, published| {
                if cwd.as_deref().is_some_and(|c| c != published.cwd()) {
                    return None;
                }
                if let Some(room) = &session.channel_id {
                    self.comms
                        .with_guest_policy_home(&sid, room, |_| Some(()))?;
                } else if session.parent_session_id.is_some() {
                    return None;
                }
                Some((
                    sid.clone(),
                    published.cwd().to_owned(),
                    session.driver.clone(),
                    language,
                    Some(session.role),
                ))
            })?
        } else {
            let sid = sid.unwrap_or_else(|| "cli".into());
            if sid.is_empty()
                || sid.trim() != sid
                || sid.len() > 512
                || sid.chars().any(char::is_control)
                || sid.starts_with("sess_")
                || indirect(&sid)
                || self.has_session(&sid)
            {
                return Err(
                    "Invalid standalone control session; managed identities require a live launch"
                        .into(),
                );
            }
            let cwd = cwd.unwrap_or_else(|| "/".into());
            if !Path::new(&cwd).is_absolute() || cwd.len() > 4096 || cwd.contains('\0') {
                return Err("Expected an absolute control cwd".into());
            }
            (sid, cwd, String::new(), self.language, None)
        };
        Ok((
            CallContext {
                cwd: cwd.into(),
                session_id,
                worker_driver,
                disabled_namespaces,
                origin: CallOrigin::Control { launch, language },
                catalog: catalog.clone(),
                comms: self.comms.clone(),
                jobs: self.jobs.clone(),
                sessions: self.clone(),
                env: Default::default(),
                file_coverage: Default::default(),
                outputs: Default::default(),
                pins: Default::default(),
                extra_capabilities: vec![],
            },
            role,
        ))
    }

    pub(crate) fn managed_launch_language(
        &self,
        sid: &str,
        cwd: &str,
        worker_driver: &str,
        id: &ReplLaunchId,
    ) -> Result<Language, String> {
        self.with_launch(sid, id, |session, language, launch| {
            (language.guest().is_some()
                && launch.cwd() == cwd
                && language
                    .integration()
                    .managed
                    .accepts_key_driver(&session.driver, worker_driver))
            .then_some(language)
        })
    }

    pub(crate) fn managed_launch_exact_driver(
        &self,
        sid: &str,
        cwd: &str,
        driver: &str,
        id: &ReplLaunchId,
    ) -> Result<Language, String> {
        self.with_launch(sid, id, |session, language, launch| {
            (language.guest().is_some() && launch.cwd() == cwd && session.driver == driver)
                .then_some(language)
        })
    }

    pub(crate) fn janet_launches_enabled(&self) -> bool {
        self.janet_launches.get().is_some()
    }

    pub(crate) fn check_legacy_adapter(&self, sid: &str) -> Result<(), String> {
        if self.janet_launches_enabled()
            && (sid.starts_with("sess_") || indirect(sid) || self.has_session(sid))
        {
            return Err("Managed sessions require a launch-bound adapter".into());
        }
        self.check_legacy_guest(sid, self.language)
    }

    pub(crate) fn check_legacy_guest(&self, sid: &str, language: Language) -> Result<(), String> {
        let inner = self.inner.lock().unwrap();
        if let Some(entry) = inner.sessions.get(sid) {
            resolve_guest(language, &[], entry.repl_guest)?;
        }
        Ok(())
    }

    // Publication and enqueue must be synchronous with the launch check. The
    // caller may take the hub lock here, never wait for a socket or a reply.
    pub(crate) fn with_pi<T>(
        &self,
        sid: &str,
        id: &ReplLaunchId,
        f: impl FnOnce(&CancellationToken) -> T,
    ) -> Result<T, String> {
        self.with_launch(sid, id, |session, language, launch| {
            (session.driver == "pi" && language.guest().is_some()).then(|| f(&launch.stop))
        })
    }

    // Any admitted launch may call a global adapter. Session providers and
    // their callers remain Pi-only; never use this gate for publication.
    pub(crate) fn with_adapter_caller<T>(
        &self,
        sid: &str,
        id: &ReplLaunchId,
        guest: Language,
        target: AdapterScope,
        f: impl FnOnce(&CancellationToken) -> T,
    ) -> Result<T, String> {
        self.with_launch(sid, id, |session, language, launch| {
            (language.id == guest.id && (target == AdapterScope::Global || session.driver == "pi"))
                .then(|| f(&launch.stop))
        })
    }

    /// Preflight for auxiliary MCP calls only. Never admit a workspace here.
    pub(crate) fn check_agy_launch(
        &self,
        sid: &str,
        cwd: &str,
        id: &ReplLaunchId,
    ) -> Result<(), String> {
        self.with_launch(sid, id, |session, language, launch| {
            (language.integration().managed == Managed::Primary
                && session.driver == "agy"
                && launch.cwd() == cwd)
                .then_some(())
        })
    }

    fn with_launch<T>(
        &self,
        sid: &str,
        id: &ReplLaunchId,
        f: impl FnOnce(&SessionSummary, Language, &Published) -> Option<T>,
    ) -> Result<T, String> {
        let stale = "Stale managed REPL launch";
        if !self.janet_launches_enabled() || indirect(sid) {
            return Err(stale.into());
        }
        let _gate = self.admit()?;
        let inner = self.inner.lock().unwrap();
        let entry = inner.sessions.get(sid).ok_or(stale)?;
        let language = self.managed_language(entry.repl_guest)?;
        let launch = entry.janet_launch(sid, id, language).ok_or(stale)?;
        f(&entry.summary, language, launch).ok_or_else(|| stale.into())
    }

    #[cfg(test)]
    pub(crate) fn enable_janet_launches(&self) {
        self.enable_durable_launches(Default::default());
    }

    pub(crate) fn enable_durable_launches(&self, workspaces: crate::repl::ManagedWorkspaces) {
        self.janet_launches.get_or_init(|| workspaces);
    }

    pub(super) fn check_janet_start(
        &self,
        opts: &StartSessionOpts,
        driver: InteractiveDriver,
        guest: SessionGuest,
    ) -> Result<(), String> {
        self.check_janet_launch(
            self.managed_language(Some(guest))?,
            driver.name(),
            opts.cwd.trim(),
            opts.parent_session_id.as_deref(),
            opts.channel.as_deref(),
        )
    }

    pub(super) fn check_janet_entry(
        &self,
        entry: &SessionEntry,
        requested: Option<InteractiveDriver>,
    ) -> Result<SessionGuest, String> {
        let language = self.managed_language(entry.repl_guest)?;
        self.check_janet_summary(language, &entry.summary, requested)?;
        Ok(entry.repl_guest.expect("validated session pin"))
    }

    pub(super) fn check_janet_summary(
        &self,
        language: Language,
        summary: &SessionSummary,
        requested: Option<InteractiveDriver>,
    ) -> Result<(), String> {
        if self.janet_launches_enabled()
            && (summary.id.is_empty() || summary.id.trim() != summary.id || summary.id.len() > 512)
        {
            return Err(format!("Invalid managed {} session ID", language.name));
        }
        self.check_janet_launch(
            language,
            requested
                .map(InteractiveDriver::name)
                .unwrap_or(&summary.driver),
            &summary.cwd,
            summary.parent_session_id.as_deref(),
            summary.channel_id.as_deref(),
        )
    }

    fn check_janet_launch(
        &self,
        language: Language,
        driver: &str,
        cwd: &str,
        parent: Option<&str>,
        channel: Option<&str>,
    ) -> Result<(), String> {
        let lang = language.name;
        if !self.janet_launches_enabled() {
            if language.integration().managed != Managed::Primary {
                return Err(format!(
                    "Managed {lang} sessions require a launch-bound driver"
                ));
            }
            return Ok(());
        }
        language.check_managed_driver(driver)?;
        if parent.is_some() && channel.is_none_or(|id| id.trim().is_empty()) {
            return Err(format!(
                "Managed {lang} child sessions require an explicit room"
            ));
        }
        if !Path::new(cwd).is_absolute()
            || cwd.len() > 4096
            || !self
                .daemon_socket
                .get()
                .is_some_and(|p| p.is_absolute() && p.to_str().is_some())
        {
            return Err(format!(
                "Managed {lang} sessions require an absolute cwd and daemon socket"
            ));
        }
        Ok(())
    }

    pub(crate) fn checkpoint_scope(
        &self,
        language: &str,
        sid: &str,
        cwd: &str,
        alias: Option<&str>,
        writer: &Writer,
        observation: &JanetObservation,
    ) -> Result<ScopeGuard, Fault> {
        if sid.is_empty() || sid.len() > 512 || cwd.len() > 4096 || !Path::new(cwd).is_absolute() {
            return Err(Fault::Invalid);
        }
        if alias.is_some() || indirect(sid) {
            return Err(Fault::Stale);
        }
        let proof = self
            .pool()
            .janet_lease(writer, sid, Path::new(cwd))
            .map_err(|_| Fault::Stale)?;
        let (lease, stop) = match proof {
            Some((id, version, stop)) => (Some((id.0, version.0)), stop),
            None => (None, Default::default()),
        };
        let _gate = self.admit().map_err(|_| Fault::Stale)?;
        let inner = self.inner.lock().unwrap();
        let entry = inner.sessions.get(sid);
        if entry.is_none() && (sid.starts_with("sess_") || lease.is_some()) {
            return Err(Fault::Stale);
        }
        // Keep the comms permit through registry capture: otherwise a reset
        // could revoke zero scopes between validating a route and publishing it.
        let (partition, runtime, _permit) = match (entry, observation) {
            (Some(entry), JanetObservation::Managed(id)) => {
                if entry.repl_guest == Some(SessionGuest::Native) {
                    return Err(Fault::Stale);
                }
                let guest = self
                    .managed_language(entry.repl_guest)
                    .map_err(|_| Fault::Stale)?;
                let launch = entry.janet_launch(sid, id, guest).ok_or(Fault::Stale)?;
                if launch.cwd() != cwd || guest.id != language {
                    return Err(Fault::Stale);
                }
                let runtime = Some(launch.stop_token());
                match &entry.summary.channel_id {
                    Some(id) => (
                        Partition::Channel(id.clone()),
                        runtime,
                        Some(self.comms.check_managed_repl_home(sid, sid, id)?),
                    ),
                    // A delegated public default isn't proof of an admitted home.
                    None if entry.summary.parent_session_id.is_some() => return Err(Fault::Stale),
                    None => (Partition::Unbound, runtime, None),
                }
            }
            (None, JanetObservation::Room(route)) => (
                Partition::Channel(route.channel_id.clone()),
                None,
                Some(
                    self.comms
                        .check_repl_route(sid, &route.channel_id, &route.epoch)?,
                ),
            ),
            (None, JanetObservation::Direct) => (Partition::Unbound, None, None),
            _ => return Err(Fault::Stale),
        };
        self.store.as_ref().ok_or(Fault::Private)?.checkpoint_guard(
            language,
            Scope {
                sid: sid.into(),
                cwd: cwd.into(),
                owner: entry.map(|_| sid.into()),
                partition,
                lease,
            },
            stop,
            runtime,
        )
    }

    pub(crate) fn janet_suffix(
        &self,
        guard: &ScopeGuard,
        sid: &str,
        frame_sid: &str,
    ) -> [Option<String>; 2] {
        let owner = guard.scope().owner.as_deref();
        if guard.sid() != sid || owner != Some(frame_sid) {
            return [None, None];
        }
        self.comms.take_janet_suffix(guard, &self.jobs)
    }

    // A ticket is held for execution through the save acknowledgement, never while
    // idle. The separate REPL_RESPONSE ticket covers a self-requested restart.
    pub(crate) fn checkpoint_ticket(&self, guard: &ScopeGuard) -> Result<impl Send + use<>, Fault> {
        self.janet_ticket(guard)
    }

    pub(crate) fn janet_ticket(&self, guard: &ScopeGuard) -> Result<impl Send + use<>, Fault> {
        let _gate = self.admit().map_err(|_| Fault::Stale)?;
        let _inner = self.inner.lock().unwrap();
        let scope = guard.scope();
        if guard.is_revoked() {
            return Err(Fault::Stale);
        }
        Ok(self.drain.ticket(
            scope.owner.as_deref().unwrap_or(&scope.sid),
            DrainPhase::Running,
        ))
    }
}

#[tokio::test]
async fn psychoscript_never_falls_back_to_unstamped_managed_launches() {
    use crate::language::TEST_PSYCHOSCRIPT;
    use std::sync::Arc;

    let sessions = Arc::new(SessionManager::build(
        Default::default(),
        Default::default(),
        None,
        Arc::new(crate::jobs::JobManager::new(Default::default())),
        TEST_PSYCHOSCRIPT,
    ));
    assert!(!sessions.janet_launches_enabled());
    for driver in ["pi", "agy", "codex"] {
        let error = sessions
            .start_session(StartSessionOpts {
                driver: driver.into(),
                cwd: "/workspace/demo".into(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(
            error.contains("does not support managed sessions"),
            "{error}"
        );
    }
    assert!(sessions.list_sessions().0.is_empty());
    sessions.start_channel_router();
    assert!(!sessions
        .router_started
        .load(std::sync::atomic::Ordering::Acquire));
}
