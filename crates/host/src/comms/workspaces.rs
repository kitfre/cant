//! Mount changes share one authorization, revision and commit boundary.
use super::*;

// A stale editor ID must never resolve to a new room with the same name.
pub(crate) enum Target<'a> {
    Id(&'a str),
    Reference(&'a str),
}

fn directory(path: &str) -> Result<String, String> {
    let path = Path::new(path.trim());
    if !path.is_absolute() {
        return Err("Workspace path must be absolute.".into());
    }
    path.canonicalize()
        .ok()
        .filter(|p| p.is_dir())
        .and_then(|p| p.into_os_string().into_string().ok())
        .ok_or_else(|| {
            format!(
                "Workspace '{}' is not an existing directory.",
                path.display()
            )
        })
}

/// Legacy private opens and removal also support paths that no longer exist.
/// Resolve symlinks before `..` whenever the directory is still available.
pub(super) fn legacy_path(raw: &str) -> Result<String, String> {
    if let Ok(path) = directory(raw) {
        return Ok(path);
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Workspace path cannot be empty.".into());
    }
    use std::path::Component;
    let mut out = PathBuf::new();
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                let can_pop = matches!(out.components().next_back(), Some(Component::Normal(_)));
                if can_pop {
                    out.pop();
                } else if !matches!(
                    out.components().next_back(),
                    Some(Component::RootDir | Component::Prefix(_))
                ) {
                    out.push(comp);
                }
            }
            other => out.push(other),
        }
    }
    let s = out.to_string_lossy().into_owned();
    if s.is_empty() {
        Ok(".".into())
    } else {
        Ok(s)
    }
}

fn mount(path: &str, label: Option<String>) -> Result<ChannelWorkspace, String> {
    Ok(ChannelWorkspace {
        path: directory(path)?,
        label: label.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty()),
        added_by: None,
    })
}

pub(super) fn initial(workspaces: Vec<ChannelWorkspace>) -> Result<Vec<ChannelWorkspace>, String> {
    let mut out = Vec::new();
    for ws in workspaces {
        // Keep legacy open's normalized upsert semantics. Attribution is never caller-supplied.
        upsert(&mut out, mount(&ws.path, ws.label)?);
    }
    Ok(out)
}

fn upsert(workspaces: &mut Vec<ChannelWorkspace>, ws: ChannelWorkspace) {
    if let Some(existing) = workspaces.iter_mut().find(|w| w.path == ws.path) {
        if ws.label.is_some() {
            existing.label = ws.label;
        }
    } else {
        workspaces.push(ws);
    }
}

impl CommsInner {
    pub(super) fn ensure_room_editor(
        &self,
        id: &str,
        caller: Option<&str>,
        recipients: Recipients<'_>,
    ) -> Result<(), String> {
        let ch = self
            .channels
            .get(id)
            .ok_or("Unknown or inaccessible channel.")?;
        ch.ensure_open(caller)?;
        if ch.kind != ChannelKind::Room {
            return Err("Only rooms can be edited.".into());
        }
        if let Some(caller_id) = caller {
            if !ch.members.contains(caller_id)
                && !matches!(
                    CommsHub::cleanup_authority(
                        caller_id,
                        None,
                        self.peers.get(caller_id),
                        Some(ch),
                    ),
                    CleanupAuthority::Operator
                )
                && !self.is_group_hub_steward(caller_id, ch, recipients)
            {
                return Err("Join the room before editing it.".into());
            }
        }
        Ok(())
    }
}

impl CommsHub {
    pub fn add_workspace(
        &self,
        caller: Option<&str>,
        channel: &str,
        path: &str,
        label: Option<String>,
    ) -> Result<ChannelSummary, String> {
        self.add_workspace_with_recipients(caller, channel, path, label, Recipients::default())
    }

    pub(crate) fn add_workspace_with_recipients(
        &self,
        caller: Option<&str>,
        channel: &str,
        path: &str,
        label: Option<String>,
        recipients: Recipients<'_>,
    ) -> Result<ChannelSummary, String> {
        let ws = mount(path, label)?;
        self.edit_workspaces(
            caller,
            Target::Reference(channel),
            None,
            recipients,
            |next| upsert(next, ws),
        )
    }

    pub fn remove_workspace(
        &self,
        caller: Option<&str>,
        channel: &str,
        path: &str,
    ) -> Result<ChannelSummary, String> {
        self.remove_workspace_with_recipients(caller, channel, path, Recipients::default())
    }

    pub(crate) fn remove_workspace_with_recipients(
        &self,
        caller: Option<&str>,
        channel: &str,
        path: &str,
        recipients: Recipients<'_>,
    ) -> Result<ChannelSummary, String> {
        let path = legacy_path(path)?;
        self.edit_workspaces(
            caller,
            Target::Reference(channel),
            None,
            recipients,
            |next| {
                next.retain(|ws| ws.path != path);
            },
        )
    }

    pub fn set_workspaces(
        &self,
        caller: Option<&str>,
        channel_id: &str,
        workspaces: Vec<ChannelWorkspaceInput>,
        expected_rev: Option<u64>,
    ) -> Result<ChannelSummary, String> {
        self.replace_workspaces_with_recipients(
            caller,
            Target::Id(channel_id),
            workspaces,
            expected_rev,
            Recipients::default(),
        )
    }

    pub(crate) fn set_workspaces_with_recipients(
        &self,
        caller: Option<&str>,
        channel_id: &str,
        workspaces: Vec<ChannelWorkspaceInput>,
        expected_rev: Option<u64>,
        recipients: Recipients<'_>,
    ) -> Result<ChannelSummary, String> {
        self.replace_workspaces_with_recipients(
            caller,
            Target::Id(channel_id),
            workspaces,
            expected_rev,
            recipients,
        )
    }

    pub(crate) fn replace_workspaces_with_recipients(
        &self,
        caller: Option<&str>,
        target: Target<'_>,
        workspaces: Vec<ChannelWorkspaceInput>,
        expected_rev: Option<u64>,
        recipients: Recipients<'_>,
    ) -> Result<ChannelSummary, String> {
        let mut seen = BTreeSet::new();
        let mut mounts = Vec::with_capacity(workspaces.len());
        for ws in workspaces {
            let ws = mount(&ws.path, ws.label)?;
            if !seen.insert(ws.path.clone()) {
                return Err(format!("Duplicate workspace '{}'.", ws.path));
            }
            mounts.push(ws);
        }
        self.edit_workspaces(caller, target, expected_rev, recipients, |next| {
            *next = mounts
        })
    }

    fn edit_workspaces(
        &self,
        caller: Option<&str>,
        target: Target<'_>,
        expected_rev: Option<u64>,
        recipients: Recipients<'_>,
        edit: impl FnOnce(&mut Vec<ChannelWorkspace>),
    ) -> Result<ChannelSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let id = match target {
            Target::Id(id) => id.to_owned(),
            Target::Reference(channel) => resolve_channel_locked(&inner, channel)?,
        };
        inner.ensure_room_editor(&id, caller, recipients)?;
        let CommsInner {
            channels, peers, ..
        } = &mut *inner;
        let ch = channels
            .get_mut(&id)
            .ok_or("Unknown or inaccessible channel.")?;
        if ch.archived_at.is_some() {
            return Err("Restore the room before editing workspaces.".into());
        }
        if expected_rev.is_some_and(|rev| rev != ch.workspaces_rev) {
            return Err(format!(
                "Stale workspaces revision; current revision is {}.",
                ch.workspaces_rev
            ));
        }
        // Older rooms stored lexical paths. Collapse aliases in mount order
        // before applying the edit, retaining the original contributor.
        let mut next = Vec::with_capacity(ch.workspaces.len());
        let mut old = HashMap::new();
        for ws in &ch.workspaces {
            let path = directory(&ws.path).unwrap_or_else(|_| ws.path.clone());
            if let std::collections::hash_map::Entry::Vacant(entry) = old.entry(path.clone()) {
                entry.insert(&ws.added_by);
                next.push(ChannelWorkspace { path, ..ws.clone() });
            }
        }
        edit(&mut next);
        for ws in &mut next {
            ws.added_by = old.remove(&ws.path).cloned().unwrap_or_else(|| {
                caller.map(|id| peers.get(id).map_or(id, |peer| &peer.handle).to_owned())
            });
        }
        let rev = ch
            .workspaces_rev
            .checked_add(1)
            .ok_or("Workspace revision exhausted")?;
        let updated_at = now_ms();
        if let Some(store) = &self.store {
            store.commit(StoreOp::SetChannelWorkspaces {
                channel_id: id.clone(),
                workspaces: next.clone(),
                detached: old.into_keys().collect(),
                rev,
                updated_at,
            })?;
        }
        ch.rotate_repl_route();
        ch.workspaces = next;
        ch.workspaces_rev = rev;
        ch.updated_at = updated_at;
        let summary = ch.summary(caller, peers, self.ephemeral_ttl_ms);
        let _ = self.channel_updates_tx.send((id, None));
        Ok(summary)
    }
}
