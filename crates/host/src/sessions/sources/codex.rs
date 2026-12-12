//! app-server v2. Never resume the external thread or accept a rollout path.
use super::{
    adapter_env, required, validate_id, DriverSessionHandle, Harness, Material, Message, Prepared,
    Source, SourcePage, CHANGED, LIMIT, PAGE, TOO_LARGE,
};
use crate::sessions::codex_app::{CodexAppProcess, CodexLaunchConfig};
use cant_protocol::conversation::Role;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::path::Path;
use tokio_util::sync::CancellationToken;

async fn connect(launch: &CodexLaunchConfig) -> Result<CodexAppProcess, String> {
    let mut app = CodexAppProcess::spawn(launch, Path::new("."), &adapter_env())?;
    app.negotiate(&CancellationToken::new())
        .await
        .map_err(|_| "Codex app-server negotiation failed")?;
    Ok(app)
}

fn source(thread: &Value) -> Result<Source, String> {
    let id = required(thread, "id")?;
    validate_id(id)?;
    let cwd = required(thread, "cwd")?;
    let updated_at_ms = thread["updatedAt"]
        .as_u64()
        .and_then(|s| s.checked_mul(1000));
    Ok(Source {
        harness: Harness::Codex,
        id: id.into(),
        title: super::title(thread["name"].as_str(), cwd, id, updated_at_ms),
        cwd: cwd.into(),
        updated_at_ms,
        model: thread["model"].as_str().map(String::from),
    })
}

pub(super) async fn list(cursor: Option<String>) -> Result<SourcePage, String> {
    let mut app = connect(&CodexLaunchConfig::default()).await?;
    let page = app
        .control(
            "thread/list",
            json!({"limit":PAGE,"cursor":cursor,"sortKey":"updated_at","modelProviders":[]}),
        )
        .await
        .map_err(|_| "Codex cannot list local conversations")?;
    let sources = page["data"]
        .as_array()
        .ok_or("Invalid Codex thread list")?
        .iter()
        .map(source)
        .collect::<Result<_, _>>()?;
    Ok(SourcePage {
        sources,
        next_cursor: page["nextCursor"].as_str().map(String::from),
    })
}

fn append_turn(turn: &Value, messages: &mut Vec<Message>) -> Result<(), String> {
    if turn["itemsView"] != "full" {
        return Err("Codex returned incomplete turn history".into());
    }
    if turn["status"] == "inProgress" {
        return Err("Codex thread still active".into());
    }
    for item in turn["items"].as_array().ok_or("Missing Codex turn items")? {
        let (role, text) = match required(item, "type")? {
            "userMessage" => {
                let mut text = String::new();
                for block in item["content"]
                    .as_array()
                    .ok_or("Invalid Codex user message")?
                {
                    if block["type"] != "text" {
                        return Err("Codex message contains unsupported non-text content".into());
                    }
                    text.push_str(block["text"].as_str().ok_or("Missing Codex user text")?);
                }
                (Role::User, text)
            }
            "agentMessage" => (
                Role::Assistant,
                item["text"]
                    .as_str()
                    .ok_or("Missing Codex assistant text")?
                    .to_owned(),
            ),
            _ => continue,
        };
        if text.is_empty() {
            continue;
        }
        let start = item["startedAtMs"].as_u64();
        let end = item["completedAtMs"].as_u64();
        messages.push(Message {
            role,
            text,
            at_ms: if role == Role::User {
                start.or(end)
            } else {
                end.or(start)
            },
            author: None,
        });
    }
    Ok(())
}

async fn history(
    app: &mut CodexAppProcess,
    id: &str,
) -> Result<(Vec<Message>, String, blake3::Hash), String> {
    let mut cursor: Option<String> = None;
    let mut seen = HashSet::new();
    let mut messages = Vec::new();
    let mut last = None;
    let mut digest = blake3::Hasher::new();
    let mut bytes = 0;
    loop {
        let params = json!({
            "threadId": id, "sortDirection": "asc", "itemsView": "full",
            "limit": 16, "cursor": cursor,
        });
        let page = app
            .control("thread/turns/list", params)
            .await
            .map_err(|_| "Codex full turn pagination unavailable or page too large")?;
        let turns = page["data"].as_array().ok_or("Invalid Codex turn page")?;
        for turn in turns {
            let key = required(turn, "id")?;
            if !seen.insert(key.to_owned()) {
                return Err("Repeated Codex turn".into());
            }
            let data = serde_json::to_vec(turn).map_err(|_| "Malformed Codex turn")?;
            bytes += data.len();
            if bytes > LIMIT {
                return Err(TOO_LARGE.into());
            }
            digest.update(&data);
            append_turn(turn, &mut messages)?;
            last = Some((key.to_string(), turn["status"] == "completed"));
        }
        match page.get("nextCursor") {
            Some(Value::Null) => break,
            Some(Value::String(next)) if !next.is_empty() && !turns.is_empty() => {
                cursor = Some(next.to_owned())
            }
            _ => return Err("Invalid Codex turn cursor".into()),
        }
    }
    let Some((last, true)) = last else {
        return Err("Codex thread has no completed final turn".into());
    };
    Ok((messages, last, digest.finalize()))
}

async fn read(app: &mut CodexAppProcess, id: &str) -> Result<Prepared, String> {
    let response = app
        .control("thread/read", json!({"threadId":id,"includeTurns":false}))
        .await
        .map_err(|_| "Codex thread unavailable")?;
    let thread = &response["thread"];
    let source = source(thread)?;
    if source.id != id
        || thread["ephemeral"] != false
        || !matches!(
            thread["status"]["type"].as_str(),
            Some("idle" | "notLoaded")
        )
    {
        return Err("Codex thread is active, ephemeral or unavailable".into());
    }
    let (messages, last_turn, digest) = history(app, id).await?;
    Ok(Prepared {
        source,
        messages,
        material: Material::Codex { last_turn, digest },
    })
}

pub(super) async fn preview(id: &str) -> Result<Prepared, String> {
    let mut app = connect(&CodexLaunchConfig::default()).await?;
    read(&mut app, id).await
}

pub(super) async fn fork(
    prepared: &Prepared,
    last_turn: &str,
    digest: blake3::Hash,
) -> Result<DriverSessionHandle, String> {
    let mut app = connect(&CodexLaunchConfig::default()).await?;
    let handle = fork_with(&mut app, prepared, last_turn, digest).await?;
    app.shutdown().await;
    Ok(handle)
}

async fn fork_with(
    app: &mut CodexAppProcess,
    prepared: &Prepared,
    last_turn: &str,
    digest: blake3::Hash,
) -> Result<DriverSessionHandle, String> {
    let id = &prepared.source.id;
    let current = read(app, id).await?;
    if current.source != prepared.source
        || !matches!(current.material, Material::Codex { digest: now,.. } if now == digest)
    {
        return Err(CHANGED.into());
    }
    // Pin the reviewed boundary even if the external CLI appends another turn
    // between revalidation and fork. Never send a turn or load the original.
    let params = json!({
        "threadId": id, "lastTurnId": last_turn, "cwd": prepared.source.cwd,
        "excludeTurns": true, "ephemeral": false,
    });
    let result = app
        .control("thread/fork", params)
        .await
        .map_err(|_| "Codex could not fork at the reviewed turn")?;
    let copy = &result["thread"];
    let thread_id = required(copy, "id")?;
    validate_id(thread_id)?;
    if thread_id == id
        || copy["forkedFromId"] != *id
        || copy["ephemeral"] != false
        || copy["cwd"] != prepared.source.cwd
    {
        return Err("Codex did not confirm an independent persistent fork".into());
    }
    let (messages, tail, _) = history(app, thread_id).await?;
    if tail != last_turn || messages != prepared.messages {
        return Err("Codex fork does not match the preview".into());
    }
    Ok(DriverSessionHandle::Codex {
        thread_id: thread_id.into(),
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn pages_then_pins_the_last_turn_and_verifies_the_fork() {
        let script = r#"
while IFS= read -r request; do
  case "$request" in
    *'"method":"initialized"'*) continue ;;
    *'"method":"initialize"'*) result='{}' ;;
    *'"thread/read"'*) result='{"thread":{"id":"demo","cwd":"/workspace/demo","ephemeral":false,"status":{"type":"notLoaded"}}}' ;;
    *'"thread/turns/list"'*)
      case "$request" in *'"itemsView":"full"'*'"sortDirection":"asc"'*) ;; *) exit 1;; esac
      case "$request" in
        *'"cursor":null'*) result='{"data":[{"id":"first","status":"completed","itemsView":"full","items":[{"type":"userMessage","startedAtMs":20,"content":[{"type":"text","text":"hello"}]},{"type":"reasoning","text":"hidden"},{"type":"agentMessage","text":"one"}]}],"nextCursor":"next"}' ;;
        *'"cursor":"next"'*) result='{"data":[{"id":"last","status":"completed","itemsView":"full","items":[{"type":"userMessage","content":[{"type":"text","text":"again"}]},{"type":"commandExecution","command":"ignored"},{"type":"agentMessage","text":"**two**","completedAtMs":5}]}],"nextCursor":null}' ;;
        *) exit 1;;
      esac ;;
    *'"thread/fork"'*'"lastTurnId":"last"'*) result='{"thread":{"id":"copy","forkedFromId":"demo","ephemeral":false,"cwd":"/workspace/demo"}}' ;;
    *) exit 1 ;;
  esac
  id=$((id+1))
  printf '{"id":%d,"result":%s}\n' "$id" "$result"
done
"#;
        let launch = CodexLaunchConfig {
            program: "sh".into(),
            prefix_args: vec!["-c".into(), script.into()],
        };
        let mut app = connect(&launch).await.unwrap();
        let prepared = read(&mut app, "demo").await.unwrap();
        let Material::Codex { last_turn, digest } = &prepared.material else {
            panic!()
        };
        assert_eq!(
            prepared
                .messages
                .iter()
                .map(|m| m.text.as_str())
                .collect::<Vec<_>>(),
            ["hello", "one", "again", "**two**"]
        );
        assert_eq!(prepared.messages[0].at_ms, Some(20));
        assert_eq!(prepared.messages[1].at_ms, None);
        assert_eq!(prepared.messages[3].at_ms, Some(5));
        assert_eq!(
            fork_with(&mut app, &prepared, last_turn, blake3::hash(b"stale"))
                .await
                .unwrap_err(),
            CHANGED
        );
        assert_eq!(
            fork_with(&mut app, &prepared, last_turn, *digest)
                .await
                .unwrap(),
            DriverSessionHandle::Codex {
                thread_id: "copy".into()
            }
        );
    }

    #[test]
    fn picker_never_uses_a_raw_user_prompt_as_title() {
        let row =
            source(&json!({"cwd":"/workspace/demo","id":"sample","preview":"private prompt"}))
                .unwrap();
        assert_eq!(row.title, "demo · sample");
    }

    #[test]
    fn partial_or_active_turn_is_not_a_preview() {
        for turn in [
            json!({"itemsView":"summary","items":[]}),
            json!({"itemsView":"full","status":"inProgress","items":[]}),
        ] {
            assert!(append_turn(&turn, &mut Vec::new()).is_err());
        }
    }
}
