//! Maintain one hub per active group under the comms mutation lock.
use super::*;

impl ChannelRecord {
    pub(super) fn set_initial_group(&mut self, inner: &CommsInner, group: Option<String>) {
        self.hub = group
            .as_deref()
            .is_some_and(|g| inner.group_hub(g).is_none());
        self.group = group;
    }
}

impl CommsInner {
    pub(super) fn hub_origin(
        &self,
        sender: &str,
        target: &ChannelRecord,
        recipients: Recipients<'_>,
    ) -> Option<MessageOrigin> {
        let source = self.channels.get(recipients.live_steward_home(sender)?)?;
        if !source.hub
            || !source.active_member(sender)
            || source.id == target.id
            || !target.is_open_room()
            || target.archived_at.is_some()
            || target.visibility != ChannelVisibility::Public
            || source.group.is_none()
            || source.group != target.group
        {
            return None;
        }
        Some(MessageOrigin {
            channel_id: source.id.clone(),
            channel_name: source.name.clone(),
            is_hub: source.hub,
        })
    }

    fn group_hub(&self, group: &str) -> Option<&ChannelRecord> {
        self.channels
            .values()
            .find(|ch| ch.hub && ch.group.as_deref() == Some(group))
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
        if let Some(group) = destination {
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
            ch.topic = row.topic;
            ch.visibility = row.visibility;
            ch.pinned = row.pinned;
            ch.group = row.group;
            ch.hub = row.hub;
            ch.archived_at = row.archived_at;
            ch.closed = row.closed;
            ch.summary = row.summary;
            ch.updated_at = row.updated_at;
            let _ = self.channel_updates_tx.send((row.id, None));
        }
        Ok(())
    }
}
