//! ACP replay is delivered as session/update notifications during session/load.
//! Loading the original could attach a second writer. Only load a new fork,
//! in a fresh process, and check that it still replays identically at commit.
use super::{
    adapter_env, required, timestamp, validate_id, DriverSessionHandle, Harness, Material, Message,
    Prepared, Source, SourcePage, CHANGED, LIMIT, TOO_LARGE,
};
use crate::sessions::agy_acp::{AgyInteractiveProcess, AgyLaunchConfig};
use cant_protocol::conversation::Role;
use serde_json::{json, Value};
use std::path::Path;
use tokio_util::sync::CancellationToken;

async fn connect(launch: &AgyLaunchConfig) -> Result<AgyInteractiveProcess, String> {
    let mut acp = AgyInteractiveProcess::spawn(launch, Path::new("."), &adapter_env())?;
    let init = acp
        .negotiate(&CancellationToken::new())
        .await
        .map_err(|_| "Antigravity ACP negotiation failed")?;
    let caps = &init["agentCapabilities"];
    let sessions = &caps["sessionCapabilities"];
    if !sessions["list"].is_object() || !sessions["fork"].is_object() || caps["loadSession"] != true
    {
        return Err("Antigravity ACP must support list, fork and load to import safely".into());
    }
    Ok(acp)
}

async fn page(
    acp: &mut AgyInteractiveProcess,
    n: u64,
    cursor: Option<String>,
) -> Result<SourcePage, String> {
    let params = cursor.map_or_else(|| json!({}), |cursor| json!({"cursor":cursor}));
    let result = acp
        .control(n, "session/list", params, &CancellationToken::new(), |_| {
            Ok(())
        })
        .await
        .map_err(|_| "Antigravity cannot list conversations; check ACP authentication")?;
    let mut sources = Vec::new();
    for session in result["sessions"]
        .as_array()
        .ok_or("Missing ACP session list")?
    {
        let id = required(session, "sessionId")?;
        validate_id(id)?;
        let cwd = required(session, "cwd")?;
        let updated_at_ms = session["updatedAt"].as_str().and_then(timestamp);
        sources.push(Source {
            harness: Harness::Antigravity,
            id: id.into(),
            title: super::title(session["title"].as_str(), cwd, id, updated_at_ms),
            cwd: cwd.into(),
            updated_at_ms,
            model: None,
        });
    }
    Ok(SourcePage {
        sources,
        next_cursor: result["nextCursor"].as_str().map(String::from),
    })
}

pub(super) async fn list(cursor: Option<String>) -> Result<SourcePage, String> {
    let mut acp = connect(&AgyLaunchConfig::default()).await?;
    page(&mut acp, 2, cursor).await
}

async fn lookup(acp: &mut AgyInteractiveProcess, id: &str) -> Result<Source, String> {
    let mut cursor = None;
    for n in 2..1026 {
        let page = page(acp, n, cursor).await?;
        if let Some(source) = page.sources.into_iter().find(|s| s.id == id) {
            return Ok(source);
        }
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    Err("Antigravity conversation not found".into())
}

#[derive(Default)]
struct Replay {
    messages: Vec<Message>,
    last_id: Option<String>,
    bytes: usize,
}

impl Replay {
    fn push(&mut self, id: &str, notification: &Value) -> Result<(), String> {
        if notification["method"] != "session/update" {
            return Ok(());
        }
        let params = &notification["params"];
        if params["sessionId"] != id {
            return Err("Unexpected session in ACP replay".into());
        }
        let update = &params["update"];
        let role = match required(update, "sessionUpdate")? {
            "user_message_chunk" => Role::User,
            "agent_message_chunk" => Role::Assistant,
            _ => return Ok(()),
        };
        if update["content"]["type"] != "text" {
            return Err("Unsupported message in ACP replay".into());
        }
        let text = update["content"]["text"]
            .as_str()
            .ok_or("Missing ACP message text")?;
        if text.is_empty() {
            return Ok(());
        }
        self.bytes += text.len();
        if self.bytes > LIMIT || self.messages.len() >= 100_000 {
            return Err(TOO_LARGE.into());
        }
        let message_id = update["messageId"].as_str();
        let at_ms = update["timestamp"].as_str().and_then(timestamp);
        if let Some(last) = self.messages.last_mut() {
            if last.role == role && self.last_id.as_deref() == message_id {
                last.text.push_str(text);
                last.at_ms = last.at_ms.or(at_ms);
                return Ok(());
            }
        }
        self.last_id = message_id.map(String::from);
        self.messages.push(Message {
            role,
            text: text.into(),
            at_ms,
            author: None,
        });
        Ok(())
    }

    fn finish(self) -> Result<Vec<Message>, String> {
        if self.messages.first().is_none_or(|m| m.role != Role::User)
            || self
                .messages
                .last()
                .is_none_or(|m| m.role != Role::Assistant)
        {
            return Err("Antigravity did not replay a complete user/assistant conversation".into());
        }
        Ok(self.messages)
    }
}

async fn load(
    acp: &mut AgyInteractiveProcess,
    source: &Source,
    fork_id: &str,
) -> Result<Vec<Message>, String> {
    validate_id(fork_id)?;
    if fork_id == source.id {
        return Err("Antigravity did not create an independent fork".into());
    }
    let mut replay = Replay::default();
    let result = acp
        .control(
            1027,
            "session/load",
            json!({"cwd":source.cwd,"sessionId":fork_id,"mcpServers":[]}),
            &CancellationToken::new(),
            |msg| replay.push(fork_id, msg),
        )
        .await
        .map_err(|_| {
            "Antigravity could not safely replay the fork; it may remain in the provider"
        })?;
    if !result.is_object() || result.get("sessionId").is_some_and(|id| id != fork_id) {
        return Err("Unexpected Antigravity fork identity".into());
    }
    replay.finish()
}

pub(super) async fn preview(id: &str) -> Result<Prepared, String> {
    prepare(&AgyLaunchConfig::default(), id).await
}

async fn prepare(launch: &AgyLaunchConfig, id: &str) -> Result<Prepared, String> {
    let mut acp = connect(launch).await?;
    let source = lookup(&mut acp, id).await?;
    let result = acp
        .control(
            1026,
            "session/fork",
            json!({"sessionId":id,"cwd":source.cwd,"mcpServers":[]}),
            &CancellationToken::new(),
            |_| Ok(()),
        )
        .await
        .map_err(|_| "Antigravity cannot fork without attaching to the original")?;
    let fork_id = required(&result, "sessionId")?.to_owned();
    acp.shutdown().await;
    let mut acp = connect(launch).await?;
    let messages = load(&mut acp, &source, &fork_id).await?;
    acp.shutdown().await;
    Ok(Prepared {
        source,
        messages,
        material: Material::Agy { fork_id },
    })
}

pub(super) async fn fork(
    prepared: &Prepared,
    fork_id: &str,
) -> Result<DriverSessionHandle, String> {
    let mut acp = connect(&AgyLaunchConfig::default()).await?;
    if lookup(&mut acp, &prepared.source.id).await? != prepared.source
        || load(&mut acp, &prepared.source, fork_id).await? != prepared.messages
    {
        return Err(CHANGED.into());
    }
    acp.shutdown().await;
    Ok(DriverSessionHandle::Agy {
        acp_session_id: fork_id.into(),
        supports_load: true,
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn opt_in_forks_then_replays_only_the_copy() {
        assert!(
            super::super::preview(Harness::Antigravity, "demo".into(), false)
                .await
                .is_err()
        );
        let script = r#"
while IFS= read -r request; do
  case "$request" in
    *'"initialize"'*) echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"sessionCapabilities":{"list":{},"fork":{}}}}}' ;;
    *'"session/list"'*) echo '{"jsonrpc":"2.0","id":2,"result":{"sessions":[{"sessionId":"demo","title":"Sample","cwd":"/workspace/demo"}]}}' ;;
    *'"session/fork"'*'"sessionId":"demo"'*) echo '{"jsonrpc":"2.0","id":1026,"result":{"sessionId":"copy"}}' ;;
    *'"session/load"'*'"sessionId":"copy"'*)
      for pair in user_message_chunk:hello agent_thought_chunk:hidden tool_call:ignore agent_message_chunk:first agent_message_chunk:second; do
        printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"copy","update":{"sessionUpdate":"%s","content":{"type":"text","text":"%s"}}}}\n' "${pair%:*}" "${pair#*:}"
      done
      echo '{"jsonrpc":"2.0","id":1027,"result":{}}' ;;
    *) exit 1;;
  esac
done
"#;
        let launch = AgyLaunchConfig {
            program: "sh".into(),
            prefix_args: vec!["-c".into(), script.into()],
        };
        let prepared = prepare(&launch, "demo").await.unwrap();
        assert_eq!(prepared.messages.len(), 2);
        assert_eq!(prepared.messages[0].text, "hello");
        assert_eq!(prepared.messages[1].text, "firstsecond");
        assert!(matches!(prepared.material,Material::Agy{fork_id} if fork_id=="copy"));
        let mut acp = connect(&launch).await.unwrap();
        assert!(load(&mut acp, &prepared.source, "demo")
            .await
            .unwrap_err()
            .contains("independent"));
    }

    #[test]
    fn reject_cross_session_or_incomplete_replay() {
        let mut replay = Replay::default();
        let update = json!({"method":"session/update","params":{"sessionId":"other","update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"test"}}}});
        assert!(replay.push("copy", &update).is_err());
        replay.push("other", &update).unwrap();
        assert!(replay.finish().is_err());
    }
}
