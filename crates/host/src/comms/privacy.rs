//! Private rooms use durable session IDs, never handles, roles or workspace hints.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionAdmission {
    LocalAdmin,
    Agent,
}

#[derive(PartialEq, Eq)]
pub(super) enum PeerView {
    Hidden,
    RoutingOnly,
    Full,
}

impl CommsInner {
    pub(super) fn peer_view(&self, viewer: Option<&str>, peer_id: &str) -> PeerView {
        let mut shared = false;
        let mut restricted = false;
        for ch in self
            .channels
            .values()
            .filter(|ch| ch.members.contains(peer_id))
        {
            if ch.can_access(viewer) {
                shared = true;
            } else if ch.visibility == ChannelVisibility::Private {
                restricted = true;
            }
        }
        // The same owner may be active in many rooms. Preserve routing through visible
        // rooms, but don't expose a private working directory or topic via search.
        match (restricted, shared) {
            (false, _) => PeerView::Full,
            (true, true) => PeerView::RoutingOnly,
            (true, false) => PeerView::Hidden,
        }
    }
}

#[derive(Default)]
pub(crate) struct PrivateRoomOpts {
    pub name: Option<String>,
    pub group: Option<String>,
    pub topic: Option<String>,
    pub prompts: RoomPrompts,
    pub workspaces: Option<Vec<ChannelWorkspace>>,
    pub ephemeral: bool,
}

fn stage_private_room(
    inner: &CommsInner,
    owner_id: &str,
    handle: &str,
    cwd: &Path,
    name: Option<&str>,
    topic: Option<String>,
) -> Result<ChannelRecord, String> {
    if owner_id.trim().is_empty() || sanitize_slug(handle).is_empty() {
        return Err("A private room requires an owner session and handle.".into());
    }

    let next = inner.next_channel_num + 1;
    let taken = |name: &str| {
        inner
            .channels
            .values()
            .any(|ch| ch.name.as_deref() == Some(name))
    };
    let name = if let Some(raw) = name {
        let name = normalize_room_name(raw)?;
        if taken(&name) {
            return Err("Room name is unavailable.".into());
        }
        name
    } else {
        let stem = derive_base_handle("room", cwd);
        (next..)
            .map(|i| format!("{stem}-{i}"))
            .find(|name| !taken(name))
            .unwrap()
    };
    Ok(stage_channel(
        inner,
        ChannelKind::Room,
        ChannelVisibility::Private,
        Some(name),
        topic,
        BTreeSet::from([owner_id.to_owned()]),
    ))
}

impl CommsHub {
    #[cfg(test)]
    pub(crate) fn open_private_room(
        &self,
        owner_id: &str,
        handle: &str,
        cwd: &Path,
        name: Option<&str>,
        prompts: RoomPrompts,
    ) -> Result<ChannelSummary, String> {
        self.create_private_room(
            owner_id,
            handle,
            cwd,
            PrivateRoomOpts {
                name: name.map(str::to_owned),
                prompts,
                ..Default::default()
            },
        )
    }

    pub(crate) fn create_private_room(
        &self,
        owner_id: &str,
        handle: &str,
        cwd: &Path,
        opts: PrivateRoomOpts,
    ) -> Result<ChannelSummary, String> {
        let group = opts.group.as_deref().map(normalize_group).transpose()?;
        let mut mounts = match opts.workspaces {
            Some(mounts) => workspaces::initial(mounts)?,
            None => vec![ChannelWorkspace {
                path: workspaces::legacy_path(&cwd.to_string_lossy())?,
                label: None,
                added_by: None,
            }],
        };
        for ws in &mut mounts {
            ws.added_by = Some(handle.to_owned());
        }
        let mut inner = self.inner.lock().unwrap();
        let mut room = stage_private_room(
            &inner,
            owner_id,
            handle,
            cwd,
            opts.name.as_deref(),
            opts.topic,
        )?;
        room.ephemeral = opts.ephemeral;
        room.set_initial_group(&inner, group);
        room.workspaces = mounts;
        room.prompts = opts
            .prompts
            .normalized()
            .or_else(|| inner.inherited_prompts(owner_id, room.group.as_deref(), room.visibility));
        let now = now_ms();
        let previous = inner.peers.get(owner_id).cloned();
        ensure_peer_locked(&mut inner, owner_id, cwd, infer_harness(owner_id), now);
        let displaced = self.set_handle_locked(
            &mut inner,
            owner_id,
            handle,
            HandleScope::Room(&room.id),
            now,
        )?;
        let summary = room.summary(Some(owner_id), &inner.peers, self.ephemeral_ttl_ms);
        self.commit_new_channel(&mut inner, room)
            .inspect_err(|_| inner.restore_sender(owner_id, previous, displaced))?;
        Ok(summary)
    }

    #[cfg(test)]
    pub(crate) fn bind_new_session(
        &self,
        id: &str,
        cwd: &Path,
        harness: HarnessKind,
        handle: Option<&str>,
        channel: &str,
        admission: SessionAdmission,
    ) -> Result<(String, String), String> {
        self.bind_new_session_checked(id, cwd, harness, handle, channel, admission, |_, _| Ok(()))
            .map(|(room, handle, ())| (room, handle))
    }

    /// Resolve a target room reference using the exact lookup, open-room, and
    /// private-room admission rules of `bind_new_session_checked`, without
    /// mutating room state. Returns `Ok(Some((channel_id, is_private)))` for an
    /// accessible open room, `Ok(None)` for a missing `#name` that start will
    /// create as a public room, or `Err(...)` when closed/inaccessible/unknown.
    pub(crate) fn inspect_start_room(
        &self,
        channel: &str,
        admission: SessionAdmission,
    ) -> Result<Option<(String, bool)>, String> {
        let trimmed = channel.trim();
        let inner = self.inner.lock().unwrap();
        let existing = lookup_channel_locked(&inner, trimmed);
        if let Some(ch_id) = existing {
            let room = &inner.channels[&ch_id];
            if !room.is_open_room()
                || (room.visibility == ChannelVisibility::Private
                    && (admission != SessionAdmission::LocalAdmin || trimmed != ch_id))
            {
                return Err("Unknown or inaccessible room.".into());
            }
            Ok(Some((ch_id, room.visibility == ChannelVisibility::Private)))
        } else if trimmed.starts_with('#') {
            Ok(None)
        } else {
            Err("Unknown room.".into())
        }
    }

    /// Only an immutable ID is an invitation target. Never convert an authorization
    /// or handle conflict into a request to create a public room.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn bind_new_session_checked<T>(
        &self,
        id: &str,
        cwd: &Path,
        harness: HarnessKind,
        handle: Option<&str>,
        channel: &str,
        admission: SessionAdmission,
        check: impl FnOnce(Option<&str>, Option<cant_protocol::daemon::Backend>) -> Result<T, String>,
    ) -> Result<(String, String, T), String> {
        let mut inner = self.inner.lock().unwrap();
        let existing = lookup_channel_locked(&inner, channel);
        if let Some(ch_id) = &existing {
            let room = &inner.channels[ch_id];
            if !room.is_open_room()
                || (room.visibility == ChannelVisibility::Private
                    && (admission != SessionAdmission::LocalAdmin || channel != ch_id))
            {
                return Err("Unknown or inaccessible room.".into());
            }
        } else if !channel.starts_with('#') {
            return Err("Unknown room.".into());
        }
        // Check the exact room under the same lock as name resolution, before
        // claiming a handle, inviting a member, or creating a missing #name.
        let room = existing.as_deref();
        let pin = check(room, inner.new_session_backend(room)?)?;
        let now = now_ms();
        ensure_peer_locked(&mut inner, id, cwd, harness, now);
        if let Some(handle) = handle {
            self.set_handle_locked(&mut inner, id, handle, HandleScope::Room(channel), now)?;
        }
        let members = BTreeSet::from([id.to_owned()]);
        let ch_id = if let Some(ch_id) = existing {
            admit_members_locked(&mut inner, &ch_id, &members, now, self.stale_after_ms)?;
            ch_id
        } else {
            // Legacy explicit #name on a session is create-if-absent.
            let name = normalize_room_name(channel)?;
            create_channel_locked(&mut inner, ChannelKind::Room, Some(name), None, members)
        };
        let handle = inner.peers[id].handle.clone();
        self.publish_locked(&mut inner, ch_id.clone());
        Ok((ch_id, handle, pin))
    }

    /// Admit a nonblocking operation under the same lock as visibility and
    /// membership changes. Never resolve a stale home by name.
    pub(crate) fn with_public_home<T>(
        &self,
        sid: &str,
        room: &str,
        admit: impl FnOnce() -> Option<T>,
    ) -> Option<T> {
        let inner = self.inner.lock().unwrap();
        let ch = inner.channels.get(room)?;
        if inner.managed.get(sid)?.as_deref() != Some(room)
            || !ch.active_member(sid)
            || ch.visibility != ChannelVisibility::Public
            || ch.ephemeral
        {
            return None;
        }
        admit()
    }

    // Check home membership and visibility through policy enqueue, never through the await.
    pub(crate) fn with_guest_policy_home<T>(
        &self,
        sid: &str,
        room: &str,
        admit: impl FnOnce(bool) -> Option<T>,
    ) -> Option<T> {
        let inner = self.inner.lock().unwrap();
        let ch = inner.channels.get(room)?;
        if inner.managed.get(sid)?.as_deref() != Some(room) || !ch.active_member(sid) {
            return None;
        }
        admit(ch.visibility == ChannelVisibility::Private)
    }

    /// Standalone callers may belong to several rooms. A non-aware provider
    /// must not see the caller if any of those memberships is private.
    pub(crate) fn with_private_membership<T>(&self, sid: &str, admit: impl FnOnce(bool) -> T) -> T {
        let inner = self.inner.lock().unwrap();
        let private = inner
            .channels
            .values()
            .any(|ch| ch.visibility == ChannelVisibility::Private && ch.members.contains(sid));
        admit(private)
    }

    pub(crate) fn is_private_room(&self, id: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .channels
            .get(id)
            .is_some_and(|ch| ch.visibility == ChannelVisibility::Private)
    }

    /// Resolve a channel by ID or `#name` and report whether it is member-only
    /// (`ChannelKind::Direct` DM or `ChannelVisibility::Private`).
    pub(crate) fn channel_is_member_only(&self, channel_ref: &str) -> bool {
        let inner = self.inner.lock().unwrap();
        let Ok(id) = super::resolve_channel_locked(&inner, channel_ref) else {
            return false;
        };
        inner
            .channels
            .get(&id)
            .is_some_and(ChannelRecord::member_only)
    }
}
