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

/// Prepare without publishing: import can persist this and its transcript atomically.
pub(super) fn stage_private_room(
    inner: &CommsInner,
    owner_id: &str,
    handle: &str,
    cwd: &Path,
    name: Option<&str>,
    prompts: RoomPrompts,
) -> Result<ChannelRecord, String> {
    if owner_id.trim().is_empty() || sanitize_slug(handle).is_empty() {
        return Err("A private room requires an owner session and handle.".into());
    }
    let path = normalize_workspace_path(&cwd.to_string_lossy())?;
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
    let mut room = stage_channel(
        inner,
        ChannelKind::Room,
        ChannelVisibility::Private,
        Some(name),
        None,
        BTreeSet::from([owner_id.to_owned()]),
    );
    room.workspaces.push(ChannelWorkspace {
        path,
        label: None,
        added_by: Some(handle.to_owned()),
    });
    room.prompts = prompts.normalized();
    Ok(room)
}

pub(super) fn install_private_room(inner: &mut CommsInner, room: ChannelRecord) {
    debug_assert_eq!(room.visibility, ChannelVisibility::Private);
    install_channel(inner, room);
}

impl CommsHub {
    pub(crate) fn open_private_room(
        &self,
        owner_id: &str,
        handle: &str,
        cwd: &Path,
        name: Option<&str>,
        prompts: RoomPrompts,
    ) -> Result<ChannelSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let room = stage_private_room(&inner, owner_id, handle, cwd, name, prompts)?;
        let now = now_ms();
        ensure_peer_locked(&mut inner, owner_id, cwd, infer_harness(owner_id), now);
        self.set_handle_locked(
            &mut inner,
            owner_id,
            handle,
            HandleScope::Room(&room.id),
            now,
        )?;
        let summary = room.summary(Some(owner_id), &inner.peers);
        install_private_room(&mut inner, room);
        drop(inner);
        self.emit_channel_update(summary.id.clone(), None);
        Ok(summary)
    }

    /// Only an immutable ID is an invitation target. Never convert an authorization
    /// or handle conflict into a request to create a public room.
    pub(crate) fn bind_new_session(
        &self,
        id: &str,
        cwd: &Path,
        harness: HarnessKind,
        handle: Option<&str>,
        channel: &str,
        admission: SessionAdmission,
    ) -> Result<(String, String), String> {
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
        drop(inner);
        self.emit_channel_update(ch_id.clone(), None);
        Ok((ch_id, handle))
    }

    pub(crate) fn is_private_room(&self, id: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .channels
            .get(id)
            .is_some_and(|ch| ch.visibility == ChannelVisibility::Private)
    }
}
