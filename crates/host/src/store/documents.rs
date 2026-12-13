//! Room documents are loaded on demand, never as part of a comms snapshot.
use super::{mpsc, Connection, Sender, StateStore, StoreCmd};
use cant_protocol::daemon::{DocumentMeta, DocumentReply, DocumentRequest};
use rusqlite::{params, OptionalExtension, Row};
use serde_json::Value;

const MAX_DOCUMENTS: usize = 32;
const MAX_REVISIONS: u64 = 20;
const MAX_BYTES: usize = 256 * 1024;

pub(super) struct Command {
    channel_id: String,
    request: DocumentRequest,
    reply: Sender<Result<DocumentReply, String>>,
}

impl StateStore {
    pub(crate) fn room_document(
        &self,
        channel_id: &str,
        request: DocumentRequest,
    ) -> Result<DocumentReply, String> {
        use DocumentRequest::*;
        let id = match &request {
            List => None,
            History { id } | Get { id, .. } => Some(id),
            Create { id, .. } | Update { id, .. } | Restore { id, .. } => {
                if !self.is_persistent() {
                    return Err("Saving room documents requires persistence".into());
                }
                Some(id)
            }
        };
        if let Some(id) = id {
            if !(1..=64).contains(&id.len())
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            {
                return Err("Document ID must be 1–64 ASCII letters, digits, '_' or '-'".into());
            }
        }
        let (reply, rx) = mpsc::channel();
        self.tx
            .send(StoreCmd::Document(Command {
                channel_id: channel_id.into(),
                request,
                reply,
            }))
            .map_err(|_| "Store unavailable")?;
        rx.recv().map_err(|_| "Document result unavailable")?
    }
}

impl Command {
    pub(super) fn execute(self, conn: &mut Connection) {
        let _ = self.reply.send(run(conn, &self.channel_id, self.request));
    }
}

fn db_error(e: rusqlite::Error) -> String {
    format!("Room document storage: {e}")
}

fn metadata(row: &Row<'_>) -> rusqlite::Result<DocumentMeta> {
    Ok(DocumentMeta {
        id: row.get(0)?,
        title: row.get(1)?,
        revision: row.get(2)?,
        author: row.get(3)?,
        restored_from: row.get(4)?,
    })
}

fn entries(
    conn: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
) -> Result<Vec<DocumentMeta>, String> {
    let mut stmt = conn.prepare(sql).map_err(db_error)?;
    let rows = stmt.query_map(params, metadata).map_err(db_error)?;
    rows.collect::<rusqlite::Result<_>>().map_err(db_error)
}

fn load(
    conn: &Connection,
    room: &str,
    id: &str,
    revision: Option<u64>,
) -> Result<(DocumentMeta, String), String> {
    conn.query_row(
        "SELECT id, title, revision, author, restored_from, value_json FROM room_documents
         WHERE channel_id = ?1 AND id = ?2 AND (?3 IS NULL OR revision = ?3)
         ORDER BY revision DESC LIMIT 1",
        params![room, id, revision],
        |row| Ok((metadata(row)?, row.get(5)?)),
    )
    .optional()
    .map_err(db_error)?
    .ok_or_else(|| "Document or revision not found".into())
}

fn encode(value: Value) -> Result<String, String> {
    let json = serde_json::to_string(&value).map_err(|e| e.to_string())?;
    if json.len() > MAX_BYTES {
        return Err(format!("Document exceeds {MAX_BYTES} bytes"));
    }
    Ok(json)
}

fn validate_title(title: &str) -> Result<(), String> {
    let unsafe_char = |c: char| {
        c.is_control()
            || matches!(c,
                '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}'
            )
    };
    if title.is_empty()
        || title.trim() != title
        || title.chars().count() > 80
        || title.chars().any(unsafe_char)
    {
        return Err("Title must be trimmed, 1–80 characters without controls or bidi marks".into());
    }
    Ok(())
}

fn run(
    conn: &mut Connection,
    room: &str,
    request: DocumentRequest,
) -> Result<DocumentReply, String> {
    use DocumentRequest::*;
    // Compare the head, append and prune in one transaction before acknowledging.
    let tx = conn.transaction().map_err(db_error)?;
    let open: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM channels WHERE id = ?1 AND kind = 'room'
                       AND closed = 0 AND archived_at IS NULL)",
            [room],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if !open {
        return Err("Document requires an open, persisted room".into());
    }

    // Only Get and Restore need to load an existing body.
    let head = |id: &str| {
        tx.query_row(
            "SELECT id, title, revision, author, restored_from FROM room_documents
             WHERE channel_id = ?1 AND id = ?2 ORDER BY revision DESC LIMIT 1",
            params![room, id],
            metadata,
        )
        .optional()
        .map_err(db_error)?
        .ok_or_else(|| "Document not found".to_string())
    };

    let (meta, json) = match request {
        List => {
            // SQLite takes the other columns from the unique maximum row in each group.
            let entries = entries(
                &tx,
                "SELECT id, title, max(revision), author, restored_from FROM room_documents
                 WHERE channel_id = ?1 GROUP BY id ORDER BY id",
                [room],
            )?;
            return Ok(DocumentReply::List { entries });
        }
        History { id } => {
            let entries = entries(
                &tx,
                "SELECT id, title, revision, author, restored_from FROM room_documents
                 WHERE channel_id = ?1 AND id = ?2 ORDER BY revision DESC",
                params![room, id],
            )?;
            return Ok(DocumentReply::History { entries });
        }
        Get { id, revision } => {
            let (meta, json) = load(&tx, room, &id, revision)?;
            let value = serde_json::from_str(&json).map_err(|e| format!("Read document: {e}"))?;
            return Ok(DocumentReply::Document { meta, value });
        }
        Create {
            id,
            title,
            author,
            value,
        } => {
            validate_title(&title)?;
            let (count, current): (usize, Option<u64>) = tx
                .query_row(
                    "SELECT count(DISTINCT id), max(revision) FILTER (WHERE id = ?2)
                     FROM room_documents WHERE channel_id = ?1",
                    params![room, id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(db_error)?;
            if let Some(current) = current {
                return Ok(DocumentReply::Conflict { current });
            }
            if count >= MAX_DOCUMENTS {
                return Err(format!("Room already has {MAX_DOCUMENTS} documents"));
            }
            (
                DocumentMeta {
                    id,
                    title,
                    revision: 1,
                    author,
                    restored_from: None,
                },
                encode(value)?,
            )
        }
        Update {
            id,
            expected,
            author,
            value,
        } => {
            let mut meta = head(&id)?;
            if meta.revision != expected {
                return Ok(DocumentReply::Conflict {
                    current: meta.revision,
                });
            }
            meta.revision += 1;
            meta.author = author;
            meta.restored_from = None;
            (meta, encode(value)?)
        }
        Restore { id, expected, from } => {
            let current = head(&id)?.revision;
            if current != expected {
                return Ok(DocumentReply::Conflict { current });
            }
            if from >= expected {
                return Err("Restore requires an older revision".into());
            }
            let (mut meta, json) = load(&tx, room, &id, Some(from))?;
            meta.revision = expected + 1;
            meta.restored_from = Some(from);
            (meta, json)
        }
    };
    tx.execute(
        "INSERT INTO room_documents
            (channel_id, id, revision, title, author, restored_from, value_json)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            room,
            meta.id,
            meta.revision,
            meta.title,
            meta.author,
            meta.restored_from,
            json,
        ],
    )
    .map_err(db_error)?;
    if meta.revision > MAX_REVISIONS {
        tx.execute(
            "DELETE FROM room_documents WHERE channel_id = ?1 AND id = ?2 AND revision <= ?3",
            params![room, meta.id, meta.revision - MAX_REVISIONS],
        )
        .map_err(db_error)?;
    }
    tx.commit().map_err(db_error)?;
    Ok(DocumentReply::Saved { meta })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PersistenceConfig;
    use crate::store::StoreOp;
    use serde_json::json;
    use tempfile::TempDir;
    use DocumentRequest::*;

    fn open(dir: &TempDir) -> StateStore {
        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().into()),
            ..Default::default()
        };
        assert_eq!(cfg.resolved_data_dir().as_deref(), Some(dir.path()));
        StateStore::open(&cfg).unwrap().0
    }

    fn fixture(dir: &TempDir) -> StateStore {
        let store = open(dir);
        let conn = Connection::open(dir.path().join("cant.db")).unwrap();
        conn.execute_batch(
            "INSERT INTO channels(id, kind, closed, archived_at, created_at, updated_at) VALUES
                ('ch-1', 'room', 0, NULL, 1, 1), ('ch-2', 'room', 0, NULL, 1, 1),
                ('ch-3', 'direct', 0, NULL, 1, 1), ('ch-4', 'room', 1, NULL, 1, 1),
                ('ch-5', 'room', 0, 1, 1, 1);",
        )
        .unwrap();
        store
    }

    fn create(id: &str, title: &str, value: Value) -> DocumentRequest {
        Create {
            id: id.into(),
            title: title.into(),
            author: Some("agent".into()),
            value,
        }
    }

    fn update(expected: u64) -> DocumentRequest {
        Update {
            id: "map".into(),
            expected,
            author: None,
            value: json!(expected + 1),
        }
    }

    fn get(revision: Option<u64>) -> DocumentRequest {
        Get {
            id: "map".into(),
            revision,
        }
    }

    fn restore(expected: u64, from: u64) -> DocumentRequest {
        Restore {
            id: "map".into(),
            expected,
            from,
        }
    }

    fn saved(result: Result<DocumentReply, String>) -> DocumentMeta {
        let DocumentReply::Saved { meta } = result.unwrap() else {
            panic!("expected saved document")
        };
        meta
    }

    #[test]
    fn compare_and_swap_and_restore_survive_restart() {
        let dir = tempfile::tempdir().unwrap();
        let store = fixture(&dir);
        let send = |req| store.room_document("ch-1", req);
        let value = json!({"points": [1,2]});
        let first = saved(send(create("map", "Map", value.clone())));
        let second = saved(send(update(1)));
        assert_eq!(first.revision, 1);
        assert_eq!(second.author, None);
        for stale in [create("map", "Other", json!(0)), update(1), restore(1, 1)] {
            assert_eq!(send(stale).unwrap(), DocumentReply::Conflict { current: 2 });
        }
        assert!(send(restore(2, 2)).is_err());
        let third = saved(send(restore(2, 1)));
        assert_eq!(
            third,
            DocumentMeta {
                revision: 3,
                restored_from: Some(1),
                ..first.clone()
            }
        );
        drop(store);

        let store = open(&dir);
        let send = |req| store.room_document("ch-1", req).unwrap();
        assert_eq!(
            send(get(None)),
            DocumentReply::Document {
                meta: third.clone(),
                value
            }
        );
        assert_eq!(
            send(get(Some(2))),
            DocumentReply::Document {
                meta: second.clone(),
                value: json!(2)
            }
        );
        assert_eq!(
            send(History { id: "map".into() }),
            DocumentReply::History {
                entries: vec![third, second, first]
            }
        );
        assert!(store
            .load_comms_snapshot()
            .unwrap()
            .channels
            .iter()
            .all(|ch| ch.bindings.is_empty() && ch.changelog.is_empty()));
    }

    #[test]
    fn rejects_ephemeral_writes_and_isolates_open_rooms_by_exact_id() {
        let dir = tempfile::tempdir().unwrap();
        let store = fixture(&dir);
        let request = create("map", "Map", json!(1));
        assert!(StateStore::in_memory()
            .room_document("ch-1", request.clone())
            .unwrap_err()
            .contains("persistence"));
        for room in ["ch-3", "ch-4", "ch-5", "ch-6", "#alias"] {
            assert!(store.room_document(room, request.clone()).is_err());
            assert!(store.room_document(room, List).is_err());
        }
        saved(store.room_document("ch-1", request));
        assert!(store.room_document("ch-2", get(None)).is_err());
        assert!(store.room_document("ch-2", update(1)).is_err());
        let other = saved(store.room_document("ch-2", create("map", "Other", json!(0))));
        let latest = saved(store.room_document("ch-1", update(1)));
        let upper = saved(store.room_document("ch-1", create("Map", "Upper", json!(3))));
        assert_eq!(
            store.room_document("ch-1", List).unwrap(),
            DocumentReply::List {
                entries: vec![upper, latest]
            }
        );
        store.send(StoreOp::DeleteChannel("ch-1".into()));
        assert_eq!(
            store.room_document("ch-2", List).unwrap(),
            DocumentReply::List {
                entries: vec![other]
            }
        );
        let conn = Connection::open(dir.path().join("cant.db")).unwrap();
        let count: usize = conn
            .query_row("SELECT count(*) FROM room_documents", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn enforces_metadata_compact_json_and_room_limits() {
        let dir = tempfile::tempdir().unwrap();
        let store = fixture(&dir);
        let send = |req| store.room_document("ch-1", req);
        for id in ["", "a/b", "x.y", "ø", &"a".repeat(65)] {
            assert!(send(create(id, "Map", Value::Null)).is_err());
            assert!(send(History { id: id.into() }).is_err());
        }
        for title in [
            "",
            "  ",
            " Map",
            "a\nb",
            "a\u{202e}b",
            "a\u{2067}b",
            &"界".repeat(81),
        ] {
            assert!(send(create("map", title, Value::Null)).is_err());
        }
        saved(send(create(
            &"aA0_".repeat(16),
            &"界".repeat(80),
            Value::Null,
        )));
        assert!(send(create("map", "Map", json!("a".repeat(MAX_BYTES - 1)))).is_err());
        saved(send(create("map", "Map", json!("a".repeat(MAX_BYTES - 2)))));
        assert!(send(Update {
            id: "map".into(),
            expected: 1,
            author: None,
            value: json!("\n".repeat(MAX_BYTES / 2))
        })
        .is_err());
        for idx in 2..32 {
            saved(send(create(&format!("map-{idx}"), "Map", Value::Null)));
        }
        assert!(send(create("extra", "Map", Value::Null)).is_err());
        assert_eq!(saved(send(update(1))).revision, 2);
        saved(store.room_document("ch-2", create("extra", "Map", Value::Null)));
    }

    #[test]
    fn failed_prune_rolls_back_append_then_retains_latest_twenty() {
        let dir = tempfile::tempdir().unwrap();
        let store = fixture(&dir);
        let send = |req| store.room_document("ch-1", req);
        saved(send(create("map", "Map", json!(1))));
        for expected in 1..20 {
            saved(send(update(expected)));
        }
        let conn = Connection::open(dir.path().join("cant.db")).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_prune BEFORE DELETE ON room_documents
             BEGIN SELECT RAISE(ABORT, 'prune failed'); END;",
        )
        .unwrap();
        assert!(send(update(20)).unwrap_err().contains("prune failed"));
        conn.execute_batch("DROP TRIGGER fail_prune").unwrap();
        assert_eq!(saved(send(restore(20, 1))).revision, 21);
        assert!(send(get(Some(1))).is_err());
        assert!(send(restore(21, 1)).is_err());
        let DocumentReply::History { entries } = send(History { id: "map".into() }).unwrap() else {
            panic!("expected history")
        };
        assert_eq!(entries.len(), 20);
        assert_eq!(entries[0].revision, 21);
        assert_eq!(entries[19].revision, 2);
    }
}
