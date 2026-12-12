//! Import is a control command, not a burst of best-effort Write messages. The
//! caller publishes the staged room and detached agent only after SQLite commits.
use super::*;
use cant_protocol::conversation::Receipt;

#[derive(Clone)]
pub(crate) struct Key {
    pub request: String,
    pub intent: String,
}

pub(crate) struct Batch {
    pub key: Key,
    pub source_key: String,
    pub receipt: Receipt,
    pub new_channel_num: Option<u64>,
    pub channel: ChannelRow,
    pub session: SessionRow,
    pub messages: Vec<ChannelMessage>,
}

type Reply<T> = Sender<Result<T, String>>;

pub(super) enum Command {
    Lookup(Key, Reply<Option<Receipt>>),
    CheckSource(String, Option<String>, Reply<()>),
    Commit(Box<Batch>, Reply<Vec<ChannelMessage>>),
}

impl StateStore {
    fn import_command<T>(&self, build: impl FnOnce(Reply<T>) -> Command) -> Result<T, String> {
        let (reply, rx) = mpsc::channel();
        self.tx
            .send(StoreCmd::Import(build(reply)))
            .map_err(|_| "Store unavailable")?;
        rx.recv()
            .map_err(|_| "Import result unavailable; check the room before retrying")?
    }

    pub(crate) fn import_receipt(&self, key: &Key) -> Result<Option<Receipt>, String> {
        self.import_command(|reply| Command::Lookup(key.clone(), reply))
    }

    pub(crate) fn check_import_source(
        &self,
        source: &str,
        channel: Option<&str>,
    ) -> Result<(), String> {
        self.import_command(|reply| {
            Command::CheckSource(source.into(), channel.map(str::to_owned), reply)
        })
    }

    pub(crate) fn commit_import(&self, batch: Batch) -> Result<Vec<ChannelMessage>, String> {
        self.import_command(|reply| Command::Commit(Box::new(batch), reply))
    }
}

impl Command {
    pub(super) fn execute(self, conn: &mut Connection, blobs: &BlobStore) {
        match self {
            Self::Lookup(key, reply) => {
                let _ = reply.send(lookup(conn, &key));
            }
            Self::CheckSource(source, channel, reply) => {
                let result = conn
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM conversation_imports WHERE source_key=?1
                     AND (channel_id=?2 OR (?2 IS NULL AND created_room)))",
                        params![source, channel],
                        |r| r.get::<_, bool>(0),
                    )
                    .map_err(|e| format!("check import source: {e}"))
                    .and_then(|exists| {
                        if exists {
                            Err("Conversation already imported to this destination".into())
                        } else {
                            Ok(())
                        }
                    });
                let _ = reply.send(result);
            }
            Self::Commit(batch, reply) => {
                let _ = reply.send(commit(conn, blobs, *batch));
            }
        }
    }
}

fn lookup(conn: &Connection, key: &Key) -> Result<Option<Receipt>, String> {
    let found = conn
        .query_row(
            "SELECT intent, import_id, channel_id, session_id, first_seq, last_seq
         FROM conversation_imports WHERE request_key=?1",
            [&key.request],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    Receipt {
                        import_id: r.get(1)?,
                        channel_id: r.get(2)?,
                        session_id: r.get(3)?,
                        first_seq: r.get(4)?,
                        last_seq: r.get(5)?,
                    },
                ))
            },
        )
        .optional()
        .map_err(|e| format!("lookup import: {e}"))?;
    match found {
        Some((intent, _)) if intent != key.intent => {
            Err("Import request ID already used for another intent".into())
        }
        _ => Ok(found.map(|(_, receipt)| receipt)),
    }
}

fn commit(
    conn: &mut Connection,
    blobs: &BlobStore,
    batch: Batch,
) -> Result<Vec<ChannelMessage>, String> {
    let tx = conn
        .transaction()
        .map_err(|e| format!("begin import: {e}"))?;
    let receipt = batch.receipt;
    if let Some(n) = batch.new_channel_num {
        apply_op(&tx, blobs, &StoreOp::SetNextChannelNum(n))?;
    }
    // Never replace live history, even if hydration and durable state disagree.
    let occupied = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM channel_messages WHERE channel_id=?1 AND seq>=?2)",
            params![receipt.channel_id, receipt.first_seq],
            |r| r.get::<_, bool>(0),
        )
        .map_err(|e| format!("check history range: {e}"))?;
    if occupied {
        return Err("Import would overwrite channel history".into());
    }
    apply_op(&tx, blobs, &StoreOp::UpsertChannel(batch.channel))?;
    apply_op(&tx, blobs, &StoreOp::UpsertSession(batch.session))?;
    tx.execute("INSERT INTO conversation_imports(request_key,intent,source_key,created_room,import_id,channel_id,session_id,first_seq,last_seq)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
        params![batch.key.request, batch.key.intent, batch.source_key, batch.new_channel_num.is_some(), receipt.import_id,
            receipt.channel_id, receipt.session_id, receipt.first_seq, receipt.last_seq])
        .map_err(|e| format!("record import: {e}"))?;
    for message in &batch.messages {
        apply_op(
            &tx,
            blobs,
            &StoreOp::InsertMessage {
                channel_id: receipt.channel_id.clone(),
                message: message.clone(),
            },
        )?;
    }
    tx.commit().map_err(|e| format!("commit import: {e}"))?;
    Ok(batch.messages)
}
