//! Resolve durable ownership before queuing, separately from the original REPL key.
use super::{skills::resolve_live_codex_session_locked, DrainPhase, SessionManager};
use crate::pool::runtime::Writer;
use crate::store::janet::{Fault, Partition, Scope, ScopeGuard};
use cant_protocol::daemon::ReplRoomRoute;
use std::path::Path;
use tokio_util::sync::CancellationToken;

// A runtime incarnation/generation owns this proof, not the durable locator.
// Clearing the handle, detaching or replacing the writer drops it synchronously;
// cancelling the writer also invalidates it, independently of the pool lease.
pub(super) struct Alias(CancellationToken);

impl Drop for Alias {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl SessionManager {
    pub(crate) fn janet_scope(
        &self,
        sid: &str,
        cwd: &str,
        alias: Option<&str>,
        writer: &Writer,
        route: Option<&ReplRoomRoute>,
    ) -> Result<ScopeGuard, Fault> {
        if sid.is_empty() || sid.len() > 512 || cwd.len() > 4096 || !Path::new(cwd).is_absolute() {
            return Err(Fault::Invalid);
        }
        if sid
            .strip_prefix("mcp-")
            .is_some_and(|pid| !pid.is_empty() && pid.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err(Fault::Stale);
        }
        let owner = alias.unwrap_or(sid);
        let proof = self
            .pool()
            .janet_lease(writer, owner, Path::new(cwd))
            .map_err(|_| Fault::Stale)?;
        let (lease, stop) = match proof {
            Some((id, version, stop)) => (Some((id.0, version.0)), stop),
            None => (None, Default::default()),
        };
        let _gate = self.admit().map_err(|_| Fault::Stale)?;
        let mut inner = self.inner.lock().unwrap();
        if sid.starts_with("codex-") != alias.is_some()
            || resolve_live_codex_session_locked(&inner, sid).as_deref() != alias
        {
            return Err(Fault::Stale);
        }
        let runtime = if let Some(id) = alias {
            let runtime = &mut inner.sessions.get_mut(id).ok_or(Fault::Stale)?.runtime;
            let live = runtime.live.as_ref().ok_or(Fault::Stale)?;
            Some(
                runtime
                    .janet_alias
                    .get_or_insert_with(|| Alias(live.stop.child_token()))
                    .0
                    .clone(),
            )
        } else {
            None
        };
        let entry = inner.sessions.get(owner);
        if entry.is_none() && (sid.starts_with("sess_") || alias.is_some() || lease.is_some()) {
            return Err(Fault::Stale);
        }
        // Keep the comms permit through registry capture: otherwise a reset
        // could revoke zero scopes between validating a route and publishing it.
        let (partition, _permit) = match (entry, route) {
            (Some(_), Some(_)) => return Err(Fault::Stale),
            (Some(entry), None) => match &entry.summary.channel_id {
                Some(id) => (
                    Partition::Channel(id.clone()),
                    Some(self.comms.check_managed_repl_home(sid, owner, id)?),
                ),
                // A delegated public default isn't proof of an admitted home.
                None if entry.summary.parent_session_id.is_some() => return Err(Fault::Stale),
                None => (Partition::Unbound, None),
            },
            (None, Some(route)) => (
                Partition::Channel(route.channel_id.clone()),
                Some(
                    self.comms
                        .check_repl_route(sid, &route.channel_id, &route.epoch)?,
                ),
            ),
            (None, None) => (Partition::Unbound, None),
        };
        self.store.as_ref().ok_or(Fault::Private)?.janet_guard(
            Scope {
                sid: sid.into(),
                cwd: cwd.into(),
                owner: entry.map(|_| owner.into()),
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
    pub(crate) fn janet_ticket(&self, guard: &ScopeGuard) -> Result<impl Send + use<>, Fault> {
        let _gate = self.admit().map_err(|_| Fault::Stale)?;
        let inner = self.inner.lock().unwrap();
        let scope = guard.scope();
        if guard.is_revoked()
            || (guard.sid().starts_with("codex-")
                && resolve_live_codex_session_locked(&inner, guard.sid()) != scope.owner)
        {
            return Err(Fault::Stale);
        }
        Ok(self.drain.ticket(
            scope.owner.as_deref().unwrap_or(&scope.sid),
            DrainPhase::Running,
        ))
    }
}
