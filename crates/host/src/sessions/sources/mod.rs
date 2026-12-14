//! External harnesses only. Nothing in a transcript is a Cant prompt or event.
mod agy;
mod codex;
mod pi;

use super::driver::{DriverSessionHandle, InteractiveSpawnEnv};
use cant_protocol::conversation::{Harness, Message, Source, SourcePage};
use cant_protocol::runner::DEFAULT_MAX_PROTOCOL_BYTES;
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::timeout;

const PAGE: usize = 50;
const LIMIT: usize = 64 * 1024 * 1024;
// Reserve space for the outer Conversation RPC, including opaque preview IDs.
const MAX_BODY: usize = DEFAULT_MAX_PROTOCOL_BYTES - 512;
const TOO_LARGE: &str = "Conversation exceeds import limits; refusing partial history";
const CHANGED: &str = "Conversation changed; prepare a new preview";
const TIMEOUT: &str = "Conversation adapter timed out";
const DEADLINE: Duration = Duration::from_secs(60);

pub(crate) struct Prepared {
    pub source: Source,
    pub messages: Vec<Message>,
    material: Material,
}

// Held only on the host. Pi and Codex previews are read-only; ACP needs an
// explicitly authorized independent fork before we can safely request replay.
enum Material {
    Pi {
        path: PathBuf,
        digest: blake3::Hash,
    },
    Codex {
        last_turn: String,
        digest: blake3::Hash,
    },
    Agy {
        fork_id: String,
    },
}

pub(crate) async fn list(harness: Harness, cursor: Option<String>) -> Result<SourcePage, String> {
    if cursor.as_ref().is_some_and(|s| s.len() > 4096) {
        return Err("Invalid conversation cursor".into());
    }
    let page = timeout(DEADLINE, async {
        match harness {
            Harness::Pi => pi::list(cursor).await,
            Harness::Codex => codex::list(cursor).await,
            Harness::Antigravity => agy::list(cursor).await,
        }
    })
    .await
    .map_err(|_| TIMEOUT)??;
    if serde_json::to_vec(&page).map_err(|_| TOO_LARGE)?.len() > MAX_BODY {
        return Err(TOO_LARGE.into());
    }
    Ok(page)
}

pub(crate) async fn preview(
    harness: Harness,
    id: String,
    allow_fork: bool,
) -> Result<Prepared, String> {
    validate_id(&id)?;
    if harness == Harness::Antigravity && !allow_fork {
        return Err("Antigravity preview requires permission to create a native fork, which can remain after cancellation".into());
    }
    let prepared = timeout(DEADLINE, async {
        match harness {
            Harness::Pi => pi::preview(id).await,
            Harness::Codex => codex::preview(&id).await,
            Harness::Antigravity => agy::preview(&id).await,
        }
    })
    .await
    .map_err(|_| TIMEOUT)??;
    if prepared.messages.is_empty() {
        return Err("No conversation text available".into());
    }
    if serde_json::to_vec(&prepared.source)
        .map_err(|_| TOO_LARGE)?
        .len()
        > MAX_BODY
    {
        return Err(TOO_LARGE.into());
    }
    Ok(prepared)
}

pub(crate) async fn fork(
    prepared: &Prepared,
    pi_target: Option<&Path>,
) -> Result<DriverSessionHandle, String> {
    timeout(DEADLINE, async {
        match &prepared.material {
            Material::Pi { path, digest } => {
                pi::fork(
                    path,
                    *digest,
                    pi_target.ok_or("Pi imports require a persistent session directory")?,
                )
                .await
            }
            Material::Codex { last_turn, digest } => {
                codex::fork(prepared, last_turn, *digest).await
            }
            Material::Agy { fork_id } => agy::fork(prepared, fork_id).await,
        }
    })
    .await
    .map_err(|_| TIMEOUT)?
}

fn validate_id(id: &str) -> Result<(), String> {
    if id.is_empty()
        || id.len() > 256
        || !id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
    {
        return Err("Invalid conversation id".into());
    }
    Ok(())
}

fn required<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("Missing conversation field: {key}"))
}

// Provider previews can be raw prompt text. A picker uses only names and
// metadata, leaving message disclosure to an explicit Prepare operation.
fn title(name: Option<&str>, cwd: &str, id: &str, ms: Option<u64>) -> String {
    if let Some(name) = name.filter(|n| !n.trim().is_empty()) {
        return name.chars().take(160).collect();
    }
    let workspace = Path::new(cwd)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(cwd);
    let short = id.chars().take(8).collect::<String>();
    match ms
        .and_then(|t| i64::try_from(t).ok())
        .and_then(chrono::DateTime::from_timestamp_millis)
    {
        Some(time) => format!("{workspace} · {} · {short}", time.format("%Y-%m-%d %H:%M")),
        None => format!("{workspace} · {short}"),
    }
}

fn timestamp(text: &str) -> Option<u64> {
    chrono::DateTime::parse_from_rfc3339(text)
        .ok()?
        .timestamp_millis()
        .try_into()
        .ok()
}

fn adapter_env() -> InteractiveSpawnEnv {
    InteractiveSpawnEnv {
        slot_env: Default::default(),
        session_id: format!("preview-{}", uuid::Uuid::new_v4()),
        room_channel: None,
        model: None,
        system_prompt: None,
        workbench_skills: Default::default(),
        pi_session_file: None,
        resume_handle: None,
        strict_native: false,
    }
}

#[cfg(test)]
pub(crate) fn test_pi(path: &Path) -> Prepared {
    pi::parse(
        &std::fs::read_to_string(path).unwrap(),
        path.to_owned(),
        "test".into(),
        None,
    )
    .unwrap()
}
