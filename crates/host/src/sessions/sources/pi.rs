//! Pi v3: the last persisted entry is the leaf. Follow parent IDs through
//! compaction and non-message entries; do not copy the rest of the tree.
use super::{
    required, timestamp, DriverSessionHandle, Harness, Material, Message, Prepared, Source,
    SourcePage, CHANGED, LIMIT, PAGE, TOO_LARGE,
};
use cant_protocol::conversation::Role;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::task::spawn_blocking;

fn root() -> Result<(PathBuf, usize), String> {
    if let Some(dir) = std::env::var_os("PI_CODING_AGENT_SESSION_DIR").filter(|s| !s.is_empty()) {
        return Ok((dir.into(), 1));
    }
    let dir = std::env::var_os("PI_CODING_AGENT_DIR")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".pi/agent")))
        .ok_or("Pi agent directory unavailable")?;
    Ok((dir.join("sessions"), 2))
}

struct Candidate {
    id: String,
    path: PathBuf,
    modified: Option<u64>,
}

fn paths((root, depth): (PathBuf, usize)) -> Result<Vec<Candidate>, String> {
    let mut files = Vec::new();
    if !root
        .try_exists()
        .map_err(|_| "Cannot open Pi sessions directory")?
    {
        return Ok(files);
    }
    // Pi stores one folder per workspace, or a flat explicitly configured
    // session directory. Never follow links or join a user-supplied path.
    for entry in ignore::WalkBuilder::new(root)
        .standard_filters(false)
        .max_depth(Some(depth))
        .build()
    {
        let entry = entry.map_err(|_| "Cannot list Pi sessions")?;
        if entry.depth() != depth
            || !entry.file_type().is_some_and(|t| t.is_file())
            || entry.path().extension().is_none_or(|ext| ext != "jsonl")
        {
            continue;
        }
        let modified = entry
            .metadata()
            .ok()
            .and_then(|m| m.modified().ok())
            .and_then(|m| m.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as u64);
        let path = entry.into_path();
        let id = blake3::hash(path.as_os_str().as_encoded_bytes())
            .to_hex()
            .to_string();
        files.push(Candidate { id, path, modified });
    }
    Ok(files)
}

fn open(path: &Path) -> Result<File, String> {
    let mut opts = File::options();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    opts.open(path)
        .ok()
        .filter(|f| f.metadata().is_ok_and(|m| m.is_file()))
        .ok_or_else(|| "Cannot open Pi conversation".into())
}

fn header(line: &str, id: String, updated_at_ms: Option<u64>) -> Result<Source, String> {
    let h: Value = serde_json::from_str(line).map_err(|_| "Malformed Pi header")?;
    if h["type"] != "session" || h["version"] != 3 {
        return Err("Only Pi v3 sessions support safe native fork".into());
    }
    let original = required(&h, "id")?;
    let cwd = required(&h, "cwd")?;
    let created = timestamp(required(&h, "timestamp")?);
    Ok(Source {
        harness: Harness::Pi,
        id,
        title: super::title(None, cwd, original, created),
        cwd: cwd.into(),
        updated_at_ms,
        model: None,
    })
}

pub(super) async fn list(cursor: Option<String>) -> Result<SourcePage, String> {
    let root = root()?;
    spawn_blocking(move || inventory(paths(root)?, cursor))
        .await
        .map_err(|_| "Pi inventory unavailable")?
}

fn inventory(mut files: Vec<Candidate>, cursor: Option<String>) -> Result<SourcePage, String> {
    files.sort_unstable_by(|a, b| b.modified.cmp(&a.modified).then(a.id.cmp(&b.id)));
    let offset = match cursor {
        Some(id) => {
            files
                .iter()
                .position(|entry| entry.id == id)
                .ok_or("Pi list changed; refresh")?
                + 1
        }
        None => 0,
    };
    let mut sources = Vec::new();
    let mut next_cursor = None;
    for Candidate { id, path, modified } in files.into_iter().skip(offset) {
        if sources.len() == PAGE {
            next_cursor = sources.last().map(|s: &Source| s.id.clone());
            break;
        }
        // Session names are metadata, not transcript text. Limit picker IO
        // even when an early system/tool entry spans several megabytes.
        let Ok(file) = open(&path) else {
            continue;
        };
        let mut lines = BufReader::new(file.take(128 * 1024))
            .lines()
            .map_while(Result::ok);
        let Some(first) = lines.next() else {
            continue;
        };
        let Ok(mut source) = header(&first, id, modified) else {
            continue;
        };
        for line in lines.filter(|s| s.contains("\"session_info\"")) {
            if let Ok(entry) = serde_json::from_str::<Value>(&line) {
                if entry["type"] == "session_info" {
                    if let Some(name) = entry["name"].as_str() {
                        source.title = name.chars().take(160).collect();
                    }
                }
            }
        }
        sources.push(source);
    }
    Ok(SourcePage {
        sources,
        next_cursor,
    })
}

fn read(path: &Path) -> Result<String, String> {
    let mut data = String::new();
    open(path)?
        .take(LIMIT as u64 + 1)
        .read_to_string(&mut data)
        .map_err(|_| "Cannot read Pi session")?;
    if data.len() > LIMIT {
        return Err(TOO_LARGE.into());
    }
    Ok(data)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Link<'a> {
    id: &'a str,
    parent_id: Value,
    #[serde(rename = "type")]
    kind: &'a str,
}

fn branch(data: &str) -> Result<Vec<&str>, String> {
    let mut tree = HashMap::new();
    let mut leaf = None;
    for line in data.lines().skip(1).filter(|l| !l.trim().is_empty()) {
        let link: Link = serde_json::from_str(line).map_err(|_| "Incomplete Pi session entry")?;
        let parent = match link.parent_id {
            Value::Null => None,
            Value::String(id) if tree.contains_key(id.as_str()) => Some(id),
            _ => return Err("Missing Pi parent entry".into()),
        };
        if link.kind == "session"
            || link.id.is_empty()
            || tree.insert(link.id, (parent, line)).is_some()
        {
            return Err("Invalid Pi session tree".into());
        }
        if tree.len() > 250_000 {
            return Err(TOO_LARGE.into());
        }
        leaf = Some(link.id);
    }
    let mut active = Vec::new();
    while let Some(id) = leaf {
        let (parent, line) = &tree[id];
        active.push(*line);
        leaf = parent.as_deref();
    }
    active.reverse();
    Ok(active)
}

// Match Pi's context projection: the last model_change or assistant selects
// the model. The provider matters when several providers offer the same ID.
fn model(value: &Value, key: &str) -> Option<String> {
    let id = value[key].as_str().filter(|s| !s.is_empty())?;
    Some(match value["provider"].as_str().filter(|s| !s.is_empty()) {
        Some(provider) => format!("{provider}/{id}"),
        None => id.into(),
    })
}

pub(super) fn parse(
    data: &str,
    path: PathBuf,
    id: String,
    modified: Option<u64>,
) -> Result<Prepared, String> {
    let mut source = header(data.lines().next().ok_or("Empty Pi session")?, id, modified)?;
    let mut messages = Vec::new();
    let mut complete = false;
    for line in branch(data)? {
        let entry: Value = serde_json::from_str(line).map_err(|_| "Malformed Pi entry")?;
        match entry["type"].as_str() {
            Some("session_info") => {
                if let Some(name) = entry["name"].as_str() {
                    source.title = name.chars().take(160).collect();
                }
                continue;
            }
            Some("model_change") => {
                source.model = model(&entry, "modelId");
                continue;
            }
            Some("message") => (),
            _ => continue,
        }
        let m = &entry["message"];
        let role = match required(m, "role")? {
            "user" => Role::User,
            "assistant" => Role::Assistant,
            _ => continue,
        };
        complete = role == Role::Assistant
            && !matches!(
                m["stopReason"].as_str(),
                Some("pending" | "deferred" | "toolUse")
            );
        let mut text = String::new();
        match &m["content"] {
            Value::String(s) => text.push_str(s),
            Value::Array(blocks) => {
                for b in blocks {
                    match b["type"].as_str() {
                        Some("text") => {
                            text.push_str(b["text"].as_str().ok_or("Invalid Pi text block")?)
                        }
                        Some("thinking" | "toolCall") if role == Role::Assistant => (),
                        _ => return Err("Pi message contains unsupported non-text content".into()),
                    }
                }
            }
            _ => return Err("Invalid Pi message content".into()),
        }
        if role == Role::Assistant {
            source.model = model(m, "model").or(source.model);
        }
        if text.is_empty() {
            continue;
        }
        messages.push(Message {
            role,
            text,
            at_ms: m["timestamp"]
                .as_u64()
                .or_else(|| entry["timestamp"].as_str().and_then(timestamp)),
            author: m["name"]
                .as_str()
                .or_else(|| m["model"].as_str())
                .map(String::from),
        });
    }
    if !complete {
        return Err("Pi conversation has no completed final response".into());
    }
    Ok(Prepared {
        source,
        messages,
        material: Material::Pi {
            path,
            digest: blake3::hash(data.as_bytes()),
        },
    })
}

pub(super) async fn preview(id: String) -> Result<Prepared, String> {
    spawn_blocking(move || {
        let Candidate { path, modified, .. } = paths(root()?)?
            .into_iter()
            .find(|entry| entry.id == id)
            .ok_or("Pi conversation not found")?;
        parse(&read(&path)?, path, id, modified)
    })
    .await
    .map_err(|_| "Pi preview unavailable")?
}

pub(super) async fn fork(
    path: &Path,
    digest: blake3::Hash,
    target: &Path,
) -> Result<DriverSessionHandle, String> {
    let path = path.to_owned();
    let dir = target.parent().ok_or("Invalid Pi destination")?.to_owned();
    // Persist only after awaiting the blocking work. Timeout/cancellation drops
    // the private temporary file and can never install a late destination.
    let copy = spawn_blocking(move || -> Result<_, String> {
        let data = read(&path)?;
        if blake3::hash(data.as_bytes()) != digest {
            return Err(CHANGED.into());
        }
        let mut h: Value =
            serde_json::from_str(data.lines().next().ok_or(CHANGED)?).map_err(|_| CHANGED)?;
        h["id"] = json!(uuid::Uuid::new_v4().to_string());
        h["timestamp"] = json!(chrono::DateTime::<chrono::Utc>::from(SystemTime::now())
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        h["parentSession"] = json!(path);
        let mut tmp = tempfile::NamedTempFile::new_in(dir).map_err(|_| "Cannot stage Pi fork")?;
        writeln!(tmp, "{h}").map_err(|_| "Cannot write Pi header")?;
        for line in branch(&data)? {
            writeln!(tmp, "{line}").map_err(|_| "Cannot write Pi fork")?;
        }
        tmp.as_file()
            .sync_all()
            .map_err(|_| "Cannot save Pi fork")?;
        Ok(tmp)
    })
    .await
    .map_err(|_| "Pi fork unavailable")??;
    copy.persist_noclobber(target)
        .map_err(|_| "Cannot install Pi fork at a fresh destination")?;
    Ok(DriverSessionHandle::Pi {
        session_file: target.into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    const TREE: &str = r#"{"type":"session","id":"source","version":3,"cwd":"/workspace/demo","timestamp":"2026-02-03T00:00:00Z"}
{"type":"message","id":"a","parentId":null,"message":{"role":"user","content":"@helper `do not execute`","timestamp":10}}
{"type":"message","id":"b","parentId":"a","message":{"role":"assistant","content":[{"type":"text","text":"inactive"}]}}
{"type":"message","id":"c","parentId":"a","message":{"role":"assistant","content":[{"type":"thinking","thinking":"hidden"},{"type":"toolCall","name":"ignored"}],"stopReason":"toolUse"}}
{"type":"message","id":"d","parentId":"c","message":{"role":"toolResult","content":"not visible"}}
{"type":"compaction","id":"e","parentId":"d","firstKeptEntryId":"d","summary":"not a message"}
{"type":"message","id":"f","parentId":"e","timestamp":"1970-01-01T00:00:01Z","message":{"role":"assistant","provider":"test-provider","model":"test-model","content":[{"type":"text","text":"**answer"},{"type":"text","text":"**\n"}]}}
{"type":"session_info","id":"g","parentId":"f","name":"Demo"}
"#;

    #[tokio::test]
    async fn only_active_branch_and_distinct_noclobber_fork() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("input.jsonl");
        let target = dir.path().join("fork.jsonl");
        fs::write(&path, TREE).unwrap();
        let files = paths((dir.path().to_owned(), 1)).unwrap();
        assert_eq!(files.len(), 1);
        let prepared = super::super::test_pi(&path);
        assert_eq!(prepared.source.title, "Demo");
        assert_eq!(
            prepared.source.model.as_deref(),
            Some("test-provider/test-model")
        );
        assert_eq!(
            prepared.messages,
            vec![
                Message {
                    role: Role::User,
                    text: "@helper `do not execute`".into(),
                    at_ms: Some(10),
                    author: None
                },
                Message {
                    role: Role::Assistant,
                    text: "**answer**\n".into(),
                    at_ms: Some(1000),
                    author: Some("test-model".into())
                },
            ]
        );
        let handle = super::super::fork(&prepared, Some(&target)).await.unwrap();
        assert_eq!(
            handle,
            DriverSessionHandle::Pi {
                session_file: target.clone()
            }
        );
        let copy = read(&target).unwrap();
        let h: Value = serde_json::from_str(copy.lines().next().unwrap()).unwrap();
        assert_ne!(h["id"], "source");
        assert_eq!(h["parentSession"], json!(path));
        assert!(!copy.contains("inactive"));
        assert_eq!(branch(&copy).unwrap(), branch(TREE).unwrap());
        assert!(super::super::fork(&prepared, Some(&target)).await.is_err());
        assert_eq!(read(&target).unwrap(), copy);
        assert_eq!(read(&path).unwrap(), TREE);
        fs::write(&path, TREE.replace("answer", "updated")).unwrap();
        fs::remove_file(&target).unwrap();
        assert_eq!(
            super::super::fork(&prepared, Some(&target))
                .await
                .unwrap_err(),
            CHANGED
        );
        assert!(!target.exists());
    }

    #[test]
    fn lists_only_real_pi_files_with_opaque_stable_cursors() {
        let dir = tempfile::tempdir().unwrap();
        let unnamed = header(TREE.lines().next().unwrap(), "sample".into(), None).unwrap();
        assert_eq!(unnamed.title, "demo · 2026-02-03 00:00 · source");
        let workspace = dir.path().join("--demo--");
        fs::create_dir(&workspace).unwrap();
        for i in 0..=PAGE {
            fs::write(workspace.join(format!("{i}.jsonl")), TREE).unwrap();
        }
        fs::write(
            workspace.join("legacy.jsonl"),
            TREE.replace("\"version\":3", "\"version\":2"),
        )
        .unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(workspace.join("1.jsonl"), workspace.join("link.jsonl"))
            .unwrap();
        let entries = || paths((dir.path().to_owned(), 2)).unwrap();
        let mut with_removed = entries();
        with_removed.push(Candidate {
            id: "gone".into(),
            path: workspace.join("gone.jsonl"),
            modified: Some(u64::MAX),
        });
        let page = inventory(with_removed, None).unwrap();
        assert_eq!(page.sources.len(), PAGE);
        assert!(page
            .sources
            .iter()
            .all(|s| s.title == "Demo" && super::super::validate_id(&s.id).is_ok()));
        let last = inventory(entries(), page.next_cursor).unwrap();
        assert_eq!(last.sources.len(), 1);
        assert!(last.next_cursor.is_none());
        assert!(!page.sources.contains(&last.sources[0]));
        assert!(inventory(entries(), Some("unknown".into())).is_err());
    }

    #[test]
    fn reject_ambiguous_or_incomplete_tree() {
        for broken in [
            TREE.replace("\"parentId\":\"a\"", "\"parentId\":\"gone\""),
            TREE.replace("\"id\":\"b\"", "\"id\":\"a\""),
            format!("{TREE}{{"),
        ] {
            assert!(branch(&broken).is_err());
        }
    }

    #[test]
    fn preserves_all_messages_before_and_after_compaction() {
        let mut tree = TREE.to_owned();
        let mut parent = "g".to_owned();
        for i in 0..2100 {
            let entry = json!({"type":"message","id":i.to_string(),"parentId":parent,"message":{
                "role":if i%2==0 {"user"} else {"assistant"},"content":i.to_string(),"timestamp":2100-i
            }});
            tree.push_str(&format!("{entry}\n"));
            parent = i.to_string();
        }
        let p = parse(
            &tree,
            PathBuf::from("/workspace/demo/example.jsonl"),
            "example".into(),
            None,
        )
        .unwrap();
        assert_eq!(p.messages.len(), 2102);
        assert_eq!(p.messages[2101].text, "2099");
    }
}
