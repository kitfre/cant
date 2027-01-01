//! Guest choice is part of the route guarded by the comms lock. The wire tag
//! lets clients dispatch a draft; we never parse it to authorize the guest.
use super::{ChannelKind, ChannelRecord, CommsHub, CommsInner, ReplRouteEpoch};
use crate::store::BackendPolicy;
use cant_protocol::daemon::{Backend, BackendChange, BackendSettings, ReplRoomRoute};
use uuid::Uuid;

#[derive(Default)]
pub(super) enum Routes {
    #[default]
    Disabled,
    Primary,
    Mixed {
        default: Backend,
        available: Vec<Backend>,
        revision: Uuid,
    },
}

impl Routes {
    pub(super) fn route(&self, kind: ChannelKind, guest: Option<Backend>) -> Option<Route> {
        let choice = match (self, kind) {
            (Self::Disabled, _) => return None,
            (Self::Mixed { default, .. }, ChannelKind::Room) => Choice::room(*default, guest),
            _ => Choice::Primary,
        };
        Some(Route::new(choice, Uuid::new_v4()))
    }

    pub(super) fn invalidate_settings(&mut self) {
        if let Self::Mixed { revision, .. } = self {
            *revision = Uuid::new_v4();
        }
    }
}

#[derive(Clone, Copy)]
enum Choice {
    Primary, // single host or direct thread
    Inherit(Backend),
    Override(Backend),
}

impl Choice {
    fn room(default: Backend, guest: Option<Backend>) -> Self {
        guest.map_or(Self::Inherit(default), Self::Override)
    }

    fn backend(self) -> Option<Backend> {
        match self {
            Self::Primary => None,
            Self::Inherit(guest) | Self::Override(guest) => Some(guest),
        }
    }
}

pub(super) struct Route {
    choice: Choice,
    base: Uuid,
    pub(super) epoch: ReplRouteEpoch,
}

impl Route {
    fn new(choice: Choice, base: Uuid) -> Self {
        let epoch = match choice.backend() {
            Some(guest) => format!("mixed:v1:{}:{base}:{}", guest.as_str(), Uuid::new_v4()),
            None => base.to_string(),
        };
        Self {
            choice,
            base,
            epoch: ReplRouteEpoch(epoch),
        }
    }

    fn select(&mut self, choice: Choice) {
        if self.choice.backend() == choice.backend() {
            self.choice = choice;
        } else {
            // Distinguish a guest switch (including ABA) from a missed room reset.
            *self = Self::new(choice, self.base);
        }
    }
}

impl ChannelRecord {
    pub(super) fn rotate_repl_route(&mut self) {
        if let Some(route) = &mut self.repl_route {
            *route = Route::new(route.choice, Uuid::new_v4());
        }
    }
}

impl CommsInner {
    fn open_room_route(&self, id: &str) -> Result<&Route, String> {
        self.channels
            .get(id)
            .filter(|ch| ch.is_open_room() && ch.archived_at.is_none())
            .and_then(|ch| ch.repl_route.as_ref())
            .ok_or_else(|| "Expected an exact, open room ID.".into())
    }

    pub(super) fn new_session_backend(
        &self,
        channel_id: Option<&str>,
    ) -> Result<Option<Backend>, String> {
        let Routes::Mixed { default, .. } = self.repl_routes else {
            return Ok(None);
        };
        match channel_id {
            Some(id) => Ok(self.open_room_route(id)?.choice.backend()),
            None => Ok(Some(default)),
        }
    }

    fn settings(&self, channel_id: Option<&str>) -> Result<BackendSettings, String> {
        let Routes::Mixed {
            default,
            ref available,
            revision,
        } = self.repl_routes
        else {
            return Err("Backend settings require a mixed host.".into());
        };
        let mut revision = revision.to_string();
        let mut channel_override = None;
        let mut route = None;
        if let Some(id) = channel_id {
            let observed = self.open_room_route(id)?;
            revision = format!("{revision}:{id}:{}", observed.epoch.0);
            if let Choice::Override(guest) = observed.choice {
                channel_override = Some(guest);
            }
            route = Some(observed.epoch.clone());
        }
        Ok(BackendSettings {
            channel_id: channel_id.map(str::to_owned),
            revision,
            available: available.clone(),
            default,
            channel_override,
            route,
            pins: vec![],
        })
    }
}

impl CommsHub {
    pub(crate) fn enable_repl_routes(&self) {
        let mut inner = self.inner.lock().unwrap();
        if matches!(inner.repl_routes, Routes::Disabled) {
            inner.repl_routes = Routes::Primary;
            for ch in inner.channels.values_mut() {
                ch.repl_route = Routes::Primary.route(ch.kind, None);
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn enable_mixed_backends(&self, policy: BackendPolicy) {
        self.enable_mixed_backends_with(
            policy,
            vec![Backend::Janet, Backend::PsychoScript, Backend::Native],
        );
    }

    pub(crate) fn enable_mixed_backends_with(
        &self,
        policy: BackendPolicy,
        available: Vec<Backend>,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let routes = Routes::Mixed {
            default: policy.default,
            available,
            revision: Uuid::new_v4(),
        };
        for ch in inner.channels.values_mut() {
            ch.repl_route = routes.route(ch.kind, policy.overrides.get(&ch.id).copied());
        }
        inner.repl_routes = routes;
    }

    pub(crate) fn new_session_backend(
        &self,
        channel_id: Option<&str>,
    ) -> Result<Option<Backend>, String> {
        self.inner.lock().unwrap().new_session_backend(channel_id)
    }

    pub(crate) fn room_backend(
        &self,
        viewer: &str,
        route: &ReplRoomRoute,
    ) -> Result<Option<Backend>, String> {
        let permit = self
            .check_repl_route(viewer, &route.channel_id, &route.epoch)
            .map_err(|e| e.to_string())?;
        Ok(permit.inner.channels[&route.channel_id]
            .repl_route
            .as_ref()
            .unwrap()
            .choice
            .backend())
    }

    pub(crate) fn backend_settings(
        &self,
        channel_id: Option<&str>,
        update: Option<(&str, BackendChange)>,
    ) -> Result<BackendSettings, String> {
        let mut inner = self.inner.lock().unwrap();
        let current = inner.settings(channel_id)?;
        let Some((revision, change)) = update else {
            return Ok(current);
        };
        if revision != current.revision {
            return Err("Stale backend settings; refresh before confirming.".into());
        }
        // The actor commits only policy; no channel writes, checkpoint
        // invalidation or callbacks into comms. Publish only after commit.
        let store = self
            .store
            .as_ref()
            .ok_or("Backend settings require a store.")?;
        match change {
            BackendChange::Default { guest } => {
                if !current.available.contains(&guest) {
                    return Err(format!(
                        "Backend '{}' is not available on this host.",
                        guest.as_str()
                    ));
                }
                if guest == current.default {
                    return Ok(current);
                }
                store.set_backend(None, change)?;
                inner.repl_routes = Routes::Mixed {
                    default: guest,
                    available: current.available.clone(),
                    revision: Uuid::new_v4(),
                };
                for ch in inner.channels.values_mut().filter(|ch| ch.is_open_room()) {
                    let route = ch.repl_route.as_mut().expect("mixed room route");
                    if matches!(route.choice, Choice::Inherit(_)) {
                        route.select(Choice::Inherit(guest));
                    }
                    let _ = self.channel_updates_tx.send((ch.id.clone(), None));
                }
            }
            BackendChange::Channel { guest } => {
                if let Some(g) = guest {
                    if !current.available.contains(&g) {
                        return Err(format!(
                            "Backend '{}' is not available on this host.",
                            g.as_str()
                        ));
                    }
                }
                let id = channel_id.ok_or("A channel override requires an exact room ID.")?;
                if guest == current.channel_override {
                    return Ok(current);
                }
                let ch = inner.channels.get_mut(id).expect("observed room");
                let route = ch.repl_route.as_mut().expect("mixed room route");
                store.set_backend(Some(id), change)?;
                route.select(Choice::room(current.default, guest));
                inner.repl_routes.invalidate_settings();
                let _ = self.channel_updates_tx.send((id.to_owned(), None));
            }
        }
        inner.settings(channel_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::comms::OpenChannelOpts;
    use crate::store::StateStore;
    use std::{path::Path, sync::Arc};
    use Backend::{Janet, PsychoScript};
    use BackendChange::{Channel, Default as SetDefault};

    const CWD: &str = "/workspace/demo";
    const SWITCH: BackendChange = SetDefault {
        guest: PsychoScript,
    };

    fn mixed() -> CommsHub {
        let hub = CommsHub::with_store(Arc::new(StateStore::in_memory()));
        hub.enable_mixed_backends(hub.store.as_ref().unwrap().backend_policy().unwrap());
        hub.enable_repl_routes();
        hub
    }

    fn room(hub: &CommsHub, name: &str) -> String {
        hub.open_channel(
            "owner",
            Path::new(CWD),
            OpenChannelOpts {
                name: Some(name.into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id
    }

    fn read(hub: &CommsHub, id: &str) -> BackendSettings {
        hub.backend_settings(Some(id), None).unwrap()
    }

    fn base(settings: &BackendSettings) -> &str {
        let tag = &settings.route.as_ref().unwrap().0;
        tag.split(':').nth(3).unwrap()
    }

    #[test]
    fn mixed_only_rotates_changed_guests_and_preserves_reset_identity() {
        let hub = mixed();
        let a = room(&hub, "garden");
        let b = room(&hub, "orchard");
        let before = read(&hub, &a);
        let other = read(&hub, &b);
        let mut updates = hub.subscribe_channel_updates();
        let pinned = hub
            .backend_settings(
                Some(&a),
                Some((&before.revision, Channel { guest: Some(Janet) })),
            )
            .unwrap();
        assert_eq!(pinned.route, before.route);
        assert_ne!(pinned.revision, before.revision);
        let (id, post) = updates.try_recv().unwrap();
        assert_eq!(id, a);
        assert!(post.is_none());

        assert!(hub
            .backend_settings(Some(&a), Some((&before.revision, SWITCH)))
            .is_err());
        let kept = hub
            .backend_settings(Some(&a), Some((&pinned.revision, SWITCH)))
            .unwrap();
        assert_eq!(kept.route, pinned.route);
        let switched = read(&hub, &b);
        assert_ne!(switched.route, other.route);
        assert_eq!(base(&switched), base(&other));
        assert!(switched
            .route
            .as_ref()
            .unwrap()
            .0
            .starts_with("mixed:v1:psychoscript:"));
        assert_eq!(hub.new_session_backend(None).unwrap(), Some(PsychoScript));
        assert_eq!(hub.new_session_backend(Some(&a)).unwrap(), Some(Janet));
        let inherited = hub
            .backend_settings(Some(&a), Some((&kept.revision, Channel { guest: None })))
            .unwrap();
        assert_ne!(inherited.route, kept.route);
        hub.set_workspaces(None, &a, vec![], None).unwrap();
        let mounted = read(&hub, &a);
        assert_ne!(base(&mounted), base(&inherited));
        assert!(hub
            .backend_settings(Some(&a), Some((&inherited.revision, SWITCH)))
            .is_err());
        hub.reset_channel(
            "owner",
            &a,
            None,
            &[],
            &[],
            cant_protocol::daemon::SessionStatus::Hibernated,
        )
        .unwrap();
        let reset = read(&hub, &a);
        assert_ne!(base(&reset), base(&mounted));
        assert!(reset.route.unwrap().0.starts_with("mixed:v1:psychoscript:"));
    }

    #[test]
    fn mixed_confirmation_tracks_exact_observation_and_store_commit() {
        let hub = mixed();
        let a = room(&hub, "garden");
        let b = room(&hub, "orchard");

        let first = read(&hub, &a);
        let apply =
            |id: Option<&str>, revision: &str| hub.backend_settings(id, Some((revision, SWITCH)));
        assert!(apply(Some("#garden"), &first.revision).is_err());
        assert!(apply(Some(&b), &first.revision).is_err());
        assert!(apply(None, &first.revision).is_err());
        for name in ["grove", "garden"] {
            let update =
                serde_json::from_value(serde_json::json!({"channel": a, "name": name})).unwrap();
            hub.update_channel(None, None, update, |_| 0).unwrap();
        }
        let renamed = read(&hub, &a);
        assert_eq!(renamed.route, first.route);
        assert!(apply(Some(&a), &first.revision).is_err());
        hub.archive_channel(None, &a, true).unwrap();
        assert!(hub.backend_settings(Some(&a), None).is_err());
        hub.archive_channel(None, &a, false).unwrap();
        assert!(apply(Some(&a), &renamed.revision).is_err());
        let restored = read(&hub, &a);
        let mut updates = hub.subscribe_channel_updates();
        hub.store.as_ref().unwrap().shutdown();
        assert!(apply(Some(&a), &restored.revision).is_err());
        assert_eq!(read(&hub, &a), restored);
        assert!(updates.try_recv().is_err());
    }

    #[test]
    fn mixed_routes_check_viewer_and_keep_direct_threads_primary() {
        let hub = mixed();
        let cwd = Path::new(CWD);
        let rev = hub.backend_settings(None, None).unwrap().revision;
        hub.backend_settings(None, Some((&rev, SWITCH))).unwrap();
        let private = hub
            .open_private_room("owner", "editor", cwd, None, Default::default())
            .unwrap();
        let route = ReplRoomRoute {
            channel_id: private.id,
            epoch: private.repl_route_epoch.unwrap(),
        };
        assert_eq!(
            hub.room_backend("owner", &route).unwrap(),
            Some(PsychoScript)
        );
        assert!(hub.room_backend("visitor", &route).is_err());
        hub.announce("peer", cwd, Some("peer"), None, None).unwrap();
        let dm = hub
            .open_channel(
                "owner",
                cwd,
                OpenChannelOpts {
                    to: Some("peer".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        assert!(hub.backend_settings(Some(&dm.id), None).is_err());
        let route = ReplRoomRoute {
            channel_id: dm.id,
            epoch: dm.repl_route_epoch.unwrap(),
        };
        assert!(!route.epoch.0.starts_with("mixed:"));
        assert_eq!(hub.room_backend("owner", &route).unwrap(), None);
    }
}
