//! Maintain one hub per active group under the comms mutation lock.
use super::*;

impl ChannelRecord {
    pub(super) fn set_initial_group(&mut self, inner: &CommsInner, group: Option<String>) {
        self.hub = !self.ephemeral
            && group
                .as_deref()
                .is_some_and(|g| inner.group_hub(g).is_none());
        self.group = group;
    }
}

impl CommsInner {
    pub(super) fn visit_origin(
        &self,
        sender: &str,
        target: &ChannelRecord,
        recipients: Recipients<'_>,
    ) -> Option<MessageOrigin> {
        let source = self.channels.get(recipients.live_steward_home(sender)?)?;
        if !source.active_member(sender)
            || !source.is_open_room()
            || source.archived_at.is_some()
            || source.visibility != ChannelVisibility::Public
            || source.id == target.id
            || !target.is_open_room()
            || target.archived_at.is_some()
            || target.visibility != ChannelVisibility::Public
        {
            return None;
        }
        match (&source.group, &target.group) {
            (None, None) if !source.ephemeral && !target.ephemeral => {}
            (Some(_), None) if source.hub && !target.ephemeral => {}
            (None, Some(_)) if !source.ephemeral && target.hub => {}
            (Some(a), Some(b)) if source.hub && (a == b || target.hub) => {}
            _ => return None,
        }
        Some(MessageOrigin {
            channel_id: source.id.clone(),
            channel_name: source.name.clone(),
            is_hub: source.hub,
        })
    }

    /// True iff `caller_id` is a live Steward bound to the active public Hub
    /// room of `target`'s normalized group, and `target` is a different public,
    /// non-hub open room in that same group.
    pub(super) fn is_group_hub_steward(
        &self,
        caller_id: &str,
        target: &ChannelRecord,
        recipients: Recipients<'_>,
    ) -> bool {
        let Some(target_group) = target.group.as_deref() else {
            return false;
        };
        if target.hub || !target.is_open_room() || target.visibility != ChannelVisibility::Public {
            return false;
        }
        let Some(home_id) = recipients.live_steward_home(caller_id) else {
            return false;
        };
        if home_id == target.id {
            return false;
        }
        let Some(hub) = self.channels.get(home_id) else {
            return false;
        };
        hub.hub
            && hub.is_open_room()
            && hub.archived_at.is_none()
            && hub.visibility == ChannelVisibility::Public
            && hub.active_member(caller_id)
            && hub.group.as_deref() == Some(target_group)
    }

    fn group_hub(&self, group: &str) -> Option<&ChannelRecord> {
        self.channels
            .values()
            .find(|ch| ch.hub && ch.group.as_deref() == Some(group))
    }

    /// Resolve inherited prompts for a newly created room when explicit prompts are absent:
    /// 1. The target group's active (open, unarchived, accessible) Hub room.
    /// 2. The caller's active bound room (for managed sessions), if the new room is
    ///    ungrouped or belongs to the same normalized group.
    ///
    /// Never declassify prompts from a private source room into a public room.
    pub(super) fn inherited_prompts(
        &self,
        caller_id: &str,
        group: Option<&str>,
        target_visibility: ChannelVisibility,
    ) -> Option<RoomPrompts> {
        let visibility_ok = |source: &ChannelRecord| {
            source.visibility == ChannelVisibility::Public
                || target_visibility == ChannelVisibility::Private
        };
        if let Some(hub_prompts) = group
            .and_then(|g| {
                self.channels.values().find(|ch| {
                    ch.hub
                        && ch.group.as_deref() == Some(g)
                        && ch.is_open_room()
                        && ch.archived_at.is_none()
                })
            })
            .filter(|ch| visibility_ok(ch) && ch.can_access(Some(caller_id)))
            .and_then(|ch| ch.prompts.clone().and_then(RoomPrompts::normalized))
        {
            return Some(hub_prompts);
        }
        let home_id = self.managed.get(caller_id)?.as_deref()?;
        let home = self.channels.get(home_id)?;
        if !visibility_ok(home) || !home.active_member(caller_id) {
            return None;
        }
        if let Some(target_group) = group {
            if home.group.as_deref() != Some(target_group) {
                return None;
            }
        }
        home.prompts.clone().and_then(RoomPrompts::normalized)
    }

    /// SQLite enforces uniqueness after each statement, not just at commit.
    /// Release the destination, move the edited room, then fill its old seat.
    fn plan_change(
        &self,
        mut row: ChannelRow,
        request: Option<bool>,
    ) -> Result<Vec<ChannelRow>, String> {
        let old = &self.channels[&row.id];
        let active = row.kind == ChannelKind::Room && !row.closed && row.archived_at.is_none();
        let destination = row.group.as_deref().filter(|_| active);
        let mut changes = Vec::new();
        row.hub = false;
        if row.ephemeral {
            if request == Some(true) {
                return Err("Promote an ephemeral room before making it a group hub.".into());
            }
        } else if let Some(group) = destination {
            let incumbent = self.group_hub(group).filter(|ch| ch.id != row.id);
            row.hub = request.unwrap_or(incumbent.is_none());
            if row.hub {
                if let Some(ch) = incumbent {
                    let mut demoted = ch.to_row();
                    demoted.hub = false;
                    changes.push(demoted);
                }
            } else if incumbent.is_none() && !(old.hub && old.group == row.group) {
                return Err("Cannot demote the only active room in a group.".into());
            }
        } else if request == Some(true) {
            return Err("Only an active grouped room can be a hub.".into());
        }
        let vacated = old.hub && (!row.hub || old.group != row.group);
        let demoting = vacated && destination == old.group.as_deref();
        changes.push(row);
        if vacated {
            let successor = self
                .channels
                .values()
                .filter(|ch| {
                    ch.id != old.id
                        && ch.group == old.group
                        && ch.is_open_room()
                        && ch.archived_at.is_none()
                        && !ch.ephemeral
                })
                .min_by_key(|ch| (ch.created_at, &ch.id));
            if let Some(ch) = successor {
                let mut promoted = ch.to_row();
                promoted.hub = true;
                changes.push(promoted);
            } else if demoting {
                return Err("Cannot demote the only active room in a group.".into());
            }
        }
        Ok(changes)
    }
}

impl CommsHub {
    pub(super) fn commit_new_channel(
        &self,
        inner: &mut CommsInner,
        channel: ChannelRecord,
    ) -> Result<String, String> {
        if let Some(store) = &self.store {
            store.commit(StoreOp::Atomic(vec![
                StoreOp::SetNextChannelNum(inner.next_channel_num + 1),
                StoreOp::UpsertChannel(channel.to_row()),
            ]))?;
        }
        let id = channel.id.clone();
        install_channel(inner, channel);
        let _ = self.channel_updates_tx.send((id.clone(), None));
        Ok(id)
    }

    pub(super) fn commit_room_change(
        &self,
        inner: &mut CommsInner,
        row: ChannelRow,
        hub: Option<bool>,
    ) -> Result<(), String> {
        let changes = inner.plan_change(row, hub)?;
        if let Some(store) = &self.store {
            let ops = changes
                .iter()
                .map(|row| {
                    let old = &inner.channels[&row.id];
                    if old.archived_at != row.archived_at {
                        StoreOp::SetChannelArchived {
                            channel_id: row.id.clone(),
                            archived_at: row.archived_at,
                            updated_at: row.updated_at,
                            hub: row.hub,
                        }
                    } else if old.visibility != row.visibility
                        && row.visibility == ChannelVisibility::Private
                    {
                        StoreOp::PrivatizeChannel(row.clone())
                    } else if old.visibility != row.visibility {
                        StoreOp::ChangeChannelRoute(row.clone())
                    } else {
                        StoreOp::UpsertChannel(row.clone())
                    }
                })
                .collect();
            store.commit(StoreOp::Atomic(ops))?;
        }
        for row in changes {
            let ch = inner.channels.get_mut(&row.id).unwrap();
            if ch.name != row.name {
                if let Some(old) = &ch.name {
                    if inner.room_by_name.get(old) == Some(&row.id) {
                        inner.room_by_name.remove(old);
                    }
                }
                if let Some(name) = &row.name {
                    inner.room_by_name.insert(name.clone(), row.id.clone());
                }
                ch.name = row.name;
            }
            if ch.visibility != row.visibility && row.visibility == ChannelVisibility::Private {
                ch.env.retain_member_watches(&ch.members);
                ch.pending.retain(|k, _| ch.members.contains(&k.recipient));
            }
            if ch.visibility != row.visibility
                || ch.archived_at != row.archived_at
                || ch.closed != row.closed
            {
                ch.rotate_repl_route();
            }
            ch.topic = row.topic;
            ch.visibility = row.visibility;
            ch.pinned = row.pinned;
            ch.group = row.group;
            ch.hub = row.hub;
            ch.archived_at = row.archived_at;
            ch.ephemeral = row.ephemeral;
            ch.closed = row.closed;
            ch.summary = row.summary;
            ch.updated_at = row.updated_at;
            let _ = self.channel_updates_tx.send((row.id, None));
        }
        Ok(())
    }
}
