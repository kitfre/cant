//! Language-neutral NDJSON wire protocol between the Cant host and language runners.
//!
//! Any language runner (Janet, Python, Lua, TypeScript, etc.) can plug into Cant by
//! speaking these newline-delimited JSON frames over private process pipes.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub mod checkpoint;

pub const RUNNER_PROTOCOL_VERSION: u32 = 1;
pub const DEFAULT_MAX_PROTOCOL_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_SOURCE_BYTES: usize = 256 * 1024;
pub const MAX_INPUTS_BYTES: usize = 256 * 1024;
pub const MAX_SCRIPT_BINDINGS: usize = 32;
pub const MAX_SCRIPT_BINDINGS_BYTES: usize = 256 * 1024;

/// Pre-validated structured binding injected into a stateless `EvalScript` run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScriptBinding {
    pub name: String,
    pub value: Value,
    /// Optional serialized `cant_host::capability::Type` for typed record projection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_type: Option<Value>,
}

pub const MAX_MODULES: usize = 32;
pub const MAX_MODULE_SOURCE_BYTES: usize = 64 * 1024;
pub const MAX_MODULES_BYTES: usize = 256 * 1024;

pub fn is_valid_module_name(name: &str) -> bool {
    (1..=48).contains(&name.len())
        && name.as_bytes()[0].is_ascii_lowercase()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModuleOrigin {
    Repo,
    Global,
    Workspace,
}

/// A candidate for explicit import in this submission, not an installed binding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModuleSource {
    pub name: String,
    pub source: String,
    pub origin: ModuleOrigin,
}

pub const MAX_PRELUDE_SOURCE_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct PreludeExport {
    pub name: String,
    pub signature: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub doc: Option<String>,
}

/// Host-validated source and metadata, in deterministic installation order by name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct MountedPrelude {
    pub name: String,
    #[serde(default = "crate::daemon::default_language")]
    pub language: String,
    #[serde(default)]
    pub preview_kinds: Vec<String>,
    pub source: String,
    #[serde(default)]
    pub exports: Vec<PreludeExport>,
    pub sha256: String,
}

impl MountedPrelude {
    pub const CHECK_FLAG: &'static str = "--check-prelude";
}

/// Keep the standalone check wire-compatible with a single mounted prelude.
/// The candidate must work independently, then coexist with every sibling.
#[derive(Serialize, Deserialize)]
pub struct PreludeCheck {
    #[serde(flatten)]
    pub candidate: MountedPrelude,
    #[serde(default)]
    pub siblings: Vec<MountedPrelude>,
    #[serde(default)]
    pub reserved: Vec<String>,
}

/// One-shot guest process: one JSON request to EOF, one JSON value back on success.
/// This is deliberately separate from the interactive capability protocol.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoomComputation {
    /// One-shot runners have no ready handshake, including when no prelude is mounted.
    #[serde(default = "crate::daemon::default_language")]
    pub language: String,
    pub source: String,
    pub state: Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preludes: Vec<MountedPrelude>,
}

impl RoomComputation {
    pub const FLAG: &'static str = "--room-compute";
    pub const MAX_STATE_BYTES: usize = 64 * 1024;
    pub const MAX_RESULT_BYTES: usize = 512 * 1024;

    pub fn valid_state(state: &Value) -> bool {
        state.is_object()
            && serde_json::to_vec(state).is_ok_and(|bytes| bytes.len() <= Self::MAX_STATE_BYTES)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunnerIdentity {
    pub id: String,
    pub program_format: String,
    /// Opt in before the host sends the optional eval field to strict v1 runners.
    #[serde(default)]
    pub submission_ids: bool,
    /// The runner can install additional capability names between submissions.
    #[serde(default)]
    pub additive_bindings: bool,
    #[serde(default)]
    pub mounted_preludes: bool,
    /// Accept per-execution project module candidates, independent of frozen mounts.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub project_modules: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum ReplOrigin {
    User,
    All,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum RunnerReplOp {
    Eval {
        #[serde(rename = "submissionId", skip_serializing_if = "Option::is_none")]
        submission_id: Option<u64>,
        #[serde(
            default,
            rename = "returnJson",
            skip_serializing_if = "std::ops::Not::not"
        )]
        return_json: bool,
    },
    Describe {
        name: String,
    },
    Inspect {
        #[serde(skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        origin: Option<ReplOrigin>,
        #[serde(skip_serializing_if = "Option::is_none")]
        offset: Option<usize>,
        #[serde(skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
    },
    Search {
        #[serde(skip_serializing_if = "Option::is_none")]
        query: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        origin: Option<ReplOrigin>,
        #[serde(skip_serializing_if = "Option::is_none")]
        offset: Option<usize>,
        #[serde(skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Program {
    pub format: String,
    pub source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repl: Option<RunnerReplOp>,
}

/// Capability bindings snapshot sent to the runner.
///
/// `language_bindings` carries opaque, language-specific projection metadata (for example,
/// positional/keyword descriptors) so core protocol types remain language-neutral.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Bindings {
    pub api_paths: Vec<Vec<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub spread_api_paths: Vec<Vec<String>>,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub language_bindings: Value,
}

/// Validates a capability `api_path` against the runner binding segment contract
/// (`[A-Za-z_$][A-Za-z0-9_$]*` per segment, non-empty path).
pub fn is_valid_api_path(path: &[String]) -> bool {
    !path.is_empty()
        && path.iter().all(|segment| {
            !segment.is_empty()
                && segment.bytes().enumerate().all(|(index, byte)| {
                    byte.is_ascii_alphabetic()
                        || byte == b'_'
                        || byte == b'$'
                        || (index > 0 && byte.is_ascii_digit())
                })
        })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunnerExecution {
    pub program: Program,
    pub inputs: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub script_bindings: Vec<ScriptBinding>,
    pub bindings: Bindings,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SerializedError {
    pub name: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum HostCallRequest {
    Path { path: Vec<String>, args: Value },
    Tool { name: String, args: Value },
    Raw { name: String, args: Value },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointMode {
    #[default]
    Inline,
    Deferred,
}

impl CheckpointMode {
    pub fn is_default(&self) -> bool {
        matches!(self, Self::Inline)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ParentMessage {
    Execute {
        #[serde(rename = "runId")]
        run_id: String,
        program: Program,
        inputs: BTreeMap<String, String>,
        #[serde(
            default,
            rename = "scriptBindings",
            skip_serializing_if = "Vec::is_empty"
        )]
        script_bindings: Vec<ScriptBinding>,
        bindings: Bindings,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        preludes: Vec<MountedPrelude>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        modules: Vec<ModuleSource>,
        #[serde(default, skip_serializing_if = "CheckpointMode::is_default")]
        checkpoint: CheckpointMode,
    },
    /// Ask an idle durable runner to emit a deferred checkpoint over its private socket.
    Checkpoint {
        #[serde(rename = "runId")]
        run_id: String,
    },
    ToolResult {
        #[serde(rename = "runId")]
        run_id: String,
        #[serde(rename = "callId")]
        call_id: String,
        ok: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        value: Option<Value>,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<SerializedError>,
    },
    Cancel {
        #[serde(rename = "runId")]
        run_id: String,
    },
    Shutdown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConsoleLevel {
    Log,
    Warn,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ChildMessage {
    Ready {
        #[serde(rename = "protocolVersion")]
        protocol_version: u32,
        runner: RunnerIdentity,
    },
    ToolCall {
        #[serde(rename = "runId")]
        run_id: String,
        #[serde(rename = "callId")]
        call_id: String,
        request: HostCallRequest,
    },
    Console {
        #[serde(rename = "runId")]
        run_id: String,
        level: ConsoleLevel,
        values: Vec<Value>,
    },
    Complete {
        #[serde(rename = "runId")]
        run_id: String,
        ok: bool,
        #[serde(default)]
        value: Value,
        #[serde(default)]
        error: Option<SerializedError>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<RunnerUsage>,
    },
    Fatal {
        error: SerializedError,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        budget: Option<BudgetExceeded>,
    },
}

/// Lifetime consumption of one persistent runner workspace against its own caps.
/// Runners report it after every completed submission; it resets with the workspace.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunnerUsage {
    pub evaluations: u64,
    pub max_evaluations: u64,
    pub source_bytes: u64,
    pub max_sources: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum BudgetKind {
    Evaluations,
    Sources,
}

/// Typed fatal cause: the runner discarded its workspace after exhausting a lifetime cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetExceeded {
    pub kind: BudgetKind,
    #[serde(flatten)]
    pub usage: RunnerUsage,
}

impl std::fmt::Display for BudgetExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let RunnerUsage {
            evaluations,
            max_evaluations,
            source_bytes,
            max_sources,
        } = self.usage;
        let kind = match self.kind {
            BudgetKind::Evaluations => "evaluation",
            BudgetKind::Sources => "retained-source",
        };
        write!(
            f,
            "REPL {kind} lifetime budget exhausted ({evaluations}/{max_evaluations} evaluations, {source_bytes}/{max_sources} source bytes); workspace lost"
        )
    }
}

impl std::error::Error for BudgetExceeded {}

pub fn encode_frame<T: Serialize>(msg: &T, max_bytes: usize) -> Result<String, String> {
    let mut encoded =
        serde_json::to_string(msg).map_err(|e| format!("Failed to serialize frame: {e}"))?;
    if encoded.len() > max_bytes {
        return Err(format!("Protocol frame exceeds {max_bytes}-byte limit."));
    }
    encoded.push('\n');
    Ok(encoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_execute_and_child_messages() {
        let exec = ParentMessage::Execute {
            run_id: "run-1".into(),
            program: Program {
                format: "scheme".into(),
                source: "(+ 1 2)".into(),
                repl: Some(RunnerReplOp::Eval {
                    submission_id: Some(9),
                    return_json: false,
                }),
            },
            inputs: BTreeMap::new(),
            script_bindings: vec![],
            preludes: vec![],
            modules: vec![],
            checkpoint: CheckpointMode::Inline,
            bindings: Bindings {
                api_paths: vec![vec!["files".into(), "read".into()]],
                spread_api_paths: vec![],
                language_bindings: serde_json::json!([]),
            },
        };
        let line = encode_frame(&exec, DEFAULT_MAX_PROTOCOL_BYTES).unwrap();
        assert!(line.contains(r#""submissionId":9"#));
        let parsed: ParentMessage = serde_json::from_str(line.trim_end()).unwrap();
        assert!(
            matches!(parsed, ParentMessage::Execute { run_id, checkpoint: CheckpointMode::Inline, .. } if run_id == "run-1")
        );
        assert!(!line.contains("\"checkpoint\""));
        assert!(!line.contains("\"modules\""));

        let deferred = ParentMessage::Execute {
            run_id: "run-2".into(),
            program: Program {
                format: "janet".into(),
                source: "(+ 1 2)".into(),
                repl: Some(RunnerReplOp::Eval {
                    submission_id: Some(10),
                    return_json: false,
                }),
            },
            inputs: BTreeMap::new(),
            script_bindings: vec![],
            preludes: vec![],
            modules: vec![ModuleSource {
                name: "demo".into(),
                source: "".into(),
                origin: ModuleOrigin::Repo,
            }],
            checkpoint: CheckpointMode::Deferred,
            bindings: Bindings {
                api_paths: vec![],
                spread_api_paths: vec![],
                language_bindings: serde_json::json!([]),
            },
        };
        let def_line = encode_frame(&deferred, DEFAULT_MAX_PROTOCOL_BYTES).unwrap();
        assert!(def_line.contains(r#""checkpoint":"deferred""#));
        assert!(def_line.contains(r#""origin":"repo""#));
        let def_parsed: ParentMessage = serde_json::from_str(def_line.trim_end()).unwrap();
        assert!(
            matches!(def_parsed, ParentMessage::Execute { run_id, checkpoint: CheckpointMode::Deferred, .. } if run_id == "run-2")
        );

        let ckpt = ParentMessage::Checkpoint {
            run_id: "r3".into(),
        };
        let ckpt_line = encode_frame(&ckpt, DEFAULT_MAX_PROTOCOL_BYTES).unwrap();
        assert!(
            ckpt_line.contains(r#""type":"checkpoint""#) && ckpt_line.contains(r#""runId":"r3""#)
        );
        let ckpt_parsed: ParentMessage = serde_json::from_str(ckpt_line.trim_end()).unwrap();
        assert!(matches!(ckpt_parsed, ParentMessage::Checkpoint { run_id } if run_id == "r3"));

        let legacy = serde_json::json!({"op":"eval"});
        let op: RunnerReplOp = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!(serde_json::to_value(op).unwrap(), legacy);

        let usage = RunnerUsage {
            evaluations: 3,
            max_evaluations: 10,
            source_bytes: 40,
            max_sources: 100,
        };
        let fatal = ChildMessage::Fatal {
            error: SerializedError {
                name: "RunnerError".into(),
                message: "lost".into(),
                stack: None,
            },
            budget: Some(BudgetExceeded {
                kind: BudgetKind::Sources,
                usage,
            }),
        };
        let line = encode_frame(&fatal, DEFAULT_MAX_PROTOCOL_BYTES).unwrap();
        assert!(line.contains(r#""budget":{"kind":"sources","evaluations":3,"maxEvaluations":10,"sourceBytes":40,"maxSources":100}"#));
        assert!(matches!(
            serde_json::from_str(line.trim_end()).unwrap(),
            ChildMessage::Fatal { budget: Some(BudgetExceeded { kind: BudgetKind::Sources, usage: u }), .. } if u == usage
        ));
        // Older runners omit both typed fields.
        let legacy: ChildMessage = serde_json::from_str(
            r#"{"type":"fatal","error":{"name":"RunnerError","message":"lost"}}"#,
        )
        .unwrap();
        assert!(matches!(legacy, ChildMessage::Fatal { budget: None, .. }));
        let complete: ChildMessage =
            serde_json::from_str(r#"{"type":"complete","runId":"r1","ok":true}"#).unwrap();
        assert!(matches!(
            complete,
            ChildMessage::Complete { usage: None, .. }
        ));

        let ready_json = r#"{"type":"ready","protocolVersion":1,"runner":{"id":"janet-repl","programFormat":"janet"}}"#;
        let ready: ChildMessage = serde_json::from_str(ready_json).unwrap();
        assert!(matches!(
            ready,
            ChildMessage::Ready {
                protocol_version: 1,
                runner: RunnerIdentity {
                    submission_ids: false,
                    additive_bindings: false,
                    mounted_preludes: false,
                    project_modules: false,
                    ..
                }
            }
        ));
    }
}
