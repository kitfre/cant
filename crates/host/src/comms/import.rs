//! Imported history is an immutable block in channel sequence order. It is
//! never dispatched, even to a reader who joins long after the import.
use super::*;
use crate::store::{
    import::{Batch, Key},
    SessionRow,
};
use cant_protocol::conversation::{HistoricalOrigin, Message, Receipt, Response, Role, Target};
use cant_protocol::runner::DEFAULT_MAX_PROTOCOL_BYTES;

// Reserve room for both tagged response envelopes, the largest cursor, and LF.
// Measure the JSON on the wire, not raw Markdown bytes (escaping can expand it).
const PAGE_BYTES: usize = DEFAULT_MAX_PROTOCOL_BYTES - 256;
const OVERSIZE: &str =
    "Conversation message exceeds storage or protocol limit; cannot import partial text";

pub(crate) fn page_len<'a, T: Serialize + 'a>(
    items: impl Iterator<Item = &'a T>,
    limit: usize,
) -> Result<usize, String> {
    let mut bytes = 0;
    let mut count = 0;
    for item in items.take(limit.clamp(1, 500)) {
        bytes += serde_json::to_vec(item).map_err(|e| e.to_string())?.len() + 1;
        if bytes > PAGE_BYTES {
            if count == 0 {
                return Err(OVERSIZE.into());
            }
            break;
        }
        count += 1;
    }
    Ok(count)
}

pub(crate) struct Destination<'a> {
    pub owner: &'a str,
    pub handle: &'a str,
    pub cwd: &'a Path,
    pub target: &'a Target,
    pub agent_handle: &'a str,
}

impl Destination<'_> {
    /// Called before native fork and again under the commit lock. Never resolve
    /// an alias, reuse an existing name, or assume the audience stayed the same.
    fn stage(&self, inner: &CommsInner) -> Result<(ChannelRow, Option<ChannelRecord>), String> {
        let agent = sanitize_slug(self.agent_handle);
        if agent.is_empty() || agent.len() > 128 || agent != self.agent_handle {
            return Err("Choose a lowercase agent handle with letters, digits and dashes".into());
        }
        match self.target {
            Target::NewPrivate { name, prompts } => {
                let room = stage_private_room(
                    inner,
                    self.owner,
                    self.handle,
                    self.cwd,
                    name.as_deref(),
                    prompts.clone(),
                )?;
                let owner_handle = sanitize_slug(self.handle);
                if agent == owner_handle {
                    return Err("Agent and owner handles must differ".into());
                }
                // The human may also belong to other rooms. Don't introduce a
                // conflicting owner handle there as a side effect of this import.
                for other in open_rooms_of(inner, self.owner) {
                    if other
                        .members
                        .iter()
                        .filter(|id| *id != self.owner)
                        .filter_map(|id| inner.peers.get(id))
                        .any(|p| p.handle == owner_handle)
                    {
                        return Err(handle_in_use(&owner_handle, Some(&other.room_label())));
                    }
                }
                Ok((room.to_row(), Some(room)))
            }
            Target::Existing {
                channel_id,
                expected_member_ids,
                expected_visibility,
            } => {
                let ch = inner
                    .channels
                    .get(channel_id)
                    .ok_or("Unknown destination room")?;
                ch.ensure_access(Some(self.owner))?;
                if !ch.is_open_room() || ch.archived_at.is_some() {
                    return Err("Import requires an open, unarchived room".into());
                }
                if ch.visibility != *expected_visibility
                    || ch.members.len() != expected_member_ids.len()
                    || ch.members != expected_member_ids.iter().cloned().collect()
                {
                    return Err("Room audience changed; review sharing again".into());
                }
                if ch
                    .members
                    .iter()
                    .filter_map(|id| inner.peers.get(id))
                    .any(|p| p.handle.eq_ignore_ascii_case(&agent))
                {
                    return Err(handle_in_use(&agent, Some(&ch.room_label())));
                }
                Ok((ch.to_row(), None))
            }
        }
    }
}

impl CommsHub {
    pub(crate) fn history_page(
        &self,
        owner: &str,
        id: &str,
        before: Option<u64>,
        limit: usize,
    ) -> Result<Response, String> {
        let inner = self.inner.lock().unwrap();
        let ch = inner.channels.get(id).ok_or("Unknown room")?;
        ch.ensure_access(Some(owner))?;
        let end = before.map_or(ch.messages.len(), |seq| {
            ch.messages.partition_point(|m| m.seq < seq)
        });
        let count = page_len(ch.messages[..end].iter().rev(), limit)?;
        let start = end - count;
        Ok(Response::HistoryPage {
            messages: ch.messages[start..end].to_vec(),
            next_before_seq: (start > 0).then(|| ch.messages[start].seq),
        })
    }

    pub(crate) fn check_import(
        &self,
        dest: &Destination<'_>,
        messages: &[Message],
    ) -> Result<(), String> {
        dest.stage(&self.inner.lock().unwrap())?;
        let store = self.store.as_ref().ok_or("Missing import store")?;
        for message in messages {
            // Worst-case channel and sequence widths, synthetic sender and import UUIDs,
            // history metadata and default author. No truncation, even with a custom blob cap.
            if message.at_ms.is_some_and(|ts| ts > i64::MAX as u64)
                || message.text.len() > store.max_blob_bytes
                || serde_json::to_vec(message)
                    .map_err(|e| e.to_string())?
                    .len()
                    + 512
                    > PAGE_BYTES
            {
                return Err(OVERSIZE.into());
            }
        }
        Ok(())
    }

    // The caller holds the sessions lock. Neither lock spans driver I/O. Store
    // commands never call back into the hubs. There is no visible partial room.
    pub(crate) fn import_history(
        &self,
        dest: Destination<'_>,
        mut session: SessionRow,
        key: Key,
        source_key: String,
        messages: Vec<Message>,
    ) -> Result<Receipt, String> {
        let store = self.store.as_ref().ok_or("Missing import store")?;
        let mut inner = self.inner.lock().unwrap();
        let (mut row, new_room) = dest.stage(&inner)?;
        let sid = session.summary.id.clone();
        let end = row
            .next_seq
            .checked_add(messages.len() as u64)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or("History sequence exhausted")?;
        let receipt = Receipt {
            import_id: uuid::Uuid::new_v4().to_string(),
            channel_id: row.id.clone(),
            session_id: sid.clone(),
            first_seq: row.next_seq + 1,
            last_seq: end,
        };
        let history = messages
            .into_iter()
            .enumerate()
            .map(|(i, m)| {
                let role = match m.role {
                    Role::User => "user",
                    Role::Assistant => "assistant",
                };
                ChannelMessage {
                    seq: receipt.first_seq + i as u64,
                    channel_id: row.id.clone(),
                    from: format!("history:{}:{role}", receipt.import_id),
                    from_handle: m.author.unwrap_or_else(|| role.into()),
                    body: m.text,
                    timestamp_ms: m.at_ms.unwrap_or(0),
                    reply_position: None,
                    history: Some(HistoricalOrigin {
                        import_id: receipt.import_id.clone(),
                        role: m.role,
                        timestamp_known: m.at_ms.is_some(),
                    }),
                }
            })
            .collect();
        session.summary.channel_id = Some(row.id.clone());
        let harness =
            crate::sessions::driver::InteractiveBackend::harness_kind(&session.summary.driver);
        let now = now_ms();
        row.updated_at = now;
        row.members.insert(sid.clone());
        row.next_seq = end;
        row.read_cursors.insert(sid.clone(), end);
        row.notified_cursors.insert(sid.clone(), end);
        let messages = store.commit_import(Batch {
            key,
            source_key,
            receipt: receipt.clone(),
            new_channel_num: new_room.as_ref().map(|_| inner.next_channel_num + 1),
            channel: row,
            session,
            messages: history,
        })?;
        if let Some(room) = new_room {
            let owner = ensure_peer_locked(
                &mut inner,
                dest.owner,
                dest.cwd,
                infer_harness(dest.owner),
                now,
            );
            owner.handle = sanitize_slug(dest.handle);
            owner.explicit_handle = true;
            install_private_room(&mut inner, room);
        }
        let agent = ensure_peer_locked(&mut inner, &sid, dest.cwd, harness, now);
        agent.handle = dest.agent_handle.into();
        agent.explicit_handle = true;
        let room = inner.channels.get_mut(&receipt.channel_id).unwrap();
        room.members.insert(sid.clone());
        room.read_cursors.insert(sid.clone(), end);
        room.notified_cursors.insert(sid, end);
        room.updated_at = now;
        room.next_seq = end;
        room.messages.extend(messages);
        drop(inner);
        let _ = self
            .channel_updates_tx
            .send((receipt.channel_id.clone(), None));
        Ok(receipt)
    }
}
