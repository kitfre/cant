//! Resolve durable ownership before queuing, separately from the original REPL key.
use super::{
    DrainPhase, InteractiveDriver, SessionEntry, SessionManager, SessionSummary, StartSessionOpts,
};
use crate::pool::runtime::Writer;
use crate::store::janet::{Fault, Partition, Scope, ScopeGuard};
use cant_protocol::daemon::{ReplLaunchId, ReplRoomRoute};
use std::path::Path;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub(crate) enum JanetObservation {
    Direct,
    Room(ReplRoomRoute),
    Managed(ReplLaunchId),
}

// Published once by the initialized interactive writer. A later request can observe
// this proof but never create or renew one, even for the same native handle.
pub(super) struct Published {
    id: ReplLaunchId,
    stop: CancellationToken,
}

impl Published {
    pub(super) fn new(id: ReplLaunchId, writer: &CancellationToken) -> Self {
        Self {
            id,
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

impl SessionEntry {
    fn janet_launch(&self, sid: &str, id: &ReplLaunchId) -> Option<&CancellationToken> {
        let launch = self.runtime.janet_launch.as_ref()?;
        (self.summary.id == sid
            && matches!(self.summary.driver.as_str(), "pi" | "agy")
            && &launch.id == id
            && self.runtime.active()
            && !launch.stop.is_cancelled())
        .then_some(&launch.stop)
    }
}

impl SessionManager {
    pub(crate) fn janet_launches_enabled(&self) -> bool {
        self.janet_launches.get().is_some()
    }

    pub(crate) fn check_legacy_adapter(&self, sid: &str) -> Result<(), String> {
        if self.janet_launches_enabled()
            && (sid.starts_with("sess_") || indirect(sid) || self.has_session(sid))
        {
            return Err("Managed sessions require a launch-bound adapter".into());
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
        self.with_launch(sid, id, |session, stop| {
            (session.driver == "pi").then(|| f(stop))
        })
    }

    /// Preflight for auxiliary MCP calls only. Never admit a workspace here.
    pub(crate) fn check_agy_launch(
        &self,
        sid: &str,
        cwd: &str,
        id: &ReplLaunchId,
    ) -> Result<(), String> {
        self.with_launch(sid, id, |session, _| {
            (session.driver == "agy" && session.cwd == cwd).then_some(())
        })
    }

    fn with_launch<T>(
        &self,
        sid: &str,
        id: &ReplLaunchId,
        f: impl FnOnce(&SessionSummary, &CancellationToken) -> Option<T>,
    ) -> Result<T, String> {
        let stale = "Stale managed Janet launch";
        if !self.janet_launches_enabled() || indirect(sid) {
            return Err(stale.into());
        }
        let _gate = self.admit()?;
        let inner = self.inner.lock().unwrap();
        let entry = inner.sessions.get(sid).ok_or(stale)?;
        let stop = entry.janet_launch(sid, id).ok_or(stale)?;
        f(&entry.summary, stop).ok_or_else(|| stale.into())
    }

    #[cfg(test)]
    pub(crate) fn enable_janet_launches(&self) {
        self.enable_durable_launches();
    }

    pub(crate) fn enable_durable_launches(&self) {
        self.janet_launches.get_or_init(|| ());
    }

    pub(super) fn check_janet_start(
        &self,
        opts: &StartSessionOpts,
        driver: InteractiveDriver,
    ) -> Result<(), String> {
        self.check_janet_launch(
            driver.name(),
            opts.cwd.trim(),
            opts.parent_session_id.as_deref(),
            opts.channel.as_deref(),
        )
    }

    pub(super) fn check_janet_entry(
        &self,
        summary: &SessionSummary,
        requested: Option<InteractiveDriver>,
    ) -> Result<(), String> {
        if self.janet_launches_enabled()
            && (summary.id.is_empty() || summary.id.trim() != summary.id || summary.id.len() > 512)
        {
            return Err(format!("Invalid managed {} session ID", self.language.name));
        }
        self.check_janet_launch(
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
        driver: &str,
        cwd: &str,
        parent: Option<&str>,
        channel: Option<&str>,
    ) -> Result<(), String> {
        self.language.require_integration("managed sessions")?;
        if !self.janet_launches_enabled() {
            return Ok(());
        }
        let lang = self.language.name;
        if !matches!(driver, "pi" | "agy") {
            return Err(format!(
                "Managed {lang} sessions require the Pi or agy driver"
            ));
        }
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

    #[allow(dead_code)]
    pub(crate) fn janet_scope(
        &self,
        sid: &str,
        cwd: &str,
        alias: Option<&str>,
        writer: &Writer,
        observation: &JanetObservation,
    ) -> Result<ScopeGuard, Fault> {
        self.checkpoint_scope("janet", sid, cwd, alias, writer, observation)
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
                if entry.summary.cwd != cwd {
                    return Err(Fault::Stale);
                }
                let runtime = Some(entry.janet_launch(sid, id).ok_or(Fault::Stale)?.clone());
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
    use crate::{config::GuestId, language::Language};
    use std::sync::Arc;

    let guest = GuestId::PsychoScript;
    let sessions = Arc::new(SessionManager::build(
        Default::default(),
        Default::default(),
        None,
        Arc::new(crate::jobs::JobManager::new(Default::default())),
        Language {
            id: guest.as_str(),
            name: guest.name(),
            program_format: "javascript",
        },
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
