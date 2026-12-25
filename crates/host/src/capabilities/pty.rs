//! Interactive PTYs are workspace resources, not persisted or detached jobs.

use crate::capability::{
    is_path_disabled, req_str, Arguments, CallContext, Capability, CapabilityCatalog,
    CapabilityError as Error, CapabilityMeta, DeliveryRollback,
};
use crate::pool::runtime::GroupChild;
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::timeout;
use tokio_util::task::AbortOnDropHandle;
use uuid::Uuid;

mod unix;
use unix::Stream;

const MAX_BYTES: usize = 64 * 1024;
const MAX_TERMINALS: usize = 4;
const LIFETIME: Duration = Duration::from_secs(600);

fn error(e: impl ToString) -> Error {
    Error::exec("PtyError", e.to_string())
}

// Only the registry owns the supervisor. A pending read may hold the stream,
// but cannot keep the group alive after close, reset or workspace drop.
struct Terminal {
    stream: Arc<Stream>,
    child: GroupChild,
    _expiry: AbortOnDropHandle<()>,
}

#[derive(Default)]
pub(crate) struct Terminals(Arc<Mutex<HashMap<String, Terminal>>>);

impl Terminals {
    pub(crate) fn is_empty(&self) -> bool {
        self.0.lock().unwrap().is_empty()
    }

    fn take_all(&self) -> HashMap<String, Terminal> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }

    pub(crate) fn clear(&self) {
        drop(self.take_all()); // GroupChild::drop requests cancellation.
    }

    // Request every kill before waiting. The owners run concurrently, and
    // daemon shutdown must not stop Tokio before they signal and reap.
    pub(crate) async fn shutdown(&self) {
        let terminals = self.take_all();
        for terminal in terminals.values() {
            terminal.child.start_kill();
        }
        for mut terminal in terminals.into_values() {
            let _ = terminal.child.wait().await;
        }
    }

    fn remove(&self, id: &str) -> Option<Terminal> {
        self.0.lock().unwrap().remove(id)
    }

    fn stream(&self, id: &str) -> Result<Arc<Stream>, Error> {
        self.0
            .lock()
            .unwrap()
            .get(id)
            .map(|t| t.stream.clone())
            .ok_or_else(|| error("Unknown or expired terminal"))
    }

    fn start(&self, ctx: &CallContext, args: Value) -> Result<Value, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Start {
            argv: Vec<String>,
            #[serde(default)]
            cwd: String,
            #[serde(default)]
            env: BTreeMap<String, String>,
            rows: Option<u64>,
            cols: Option<u64>,
        }
        let invalid = |msg| Error::invalid_args("pty.start", msg);
        let args: Start = serde_json::from_value(args).map_err(|e| invalid(e.to_string()))?;
        let (program, argv) = args
            .argv
            .split_first()
            .filter(|(p, _)| !p.is_empty())
            .ok_or_else(|| invalid("Expected a nonempty argv with a program".into()))?;
        let size = size(args.rows.unwrap_or(24), args.cols.unwrap_or(80))?;
        let cwd = ctx.cwd.join(args.cwd);
        let mut env = ctx.merged_env(args.env);
        env.entry("TERM".into())
            .or_insert_with(|| "xterm-256color".into());
        let writer = ctx
            .sessions
            .pool()
            .command(&ctx.session_id, &cwd, &mut env)?;
        let mut cmd = super::process::child_command(program, &env);
        cmd.args(argv).current_dir(cwd).kill_on_drop(true);

        let mut terminals = self.0.lock().unwrap();
        if terminals.len() >= MAX_TERMINALS {
            return Err(error("Terminal limit reached; close a terminal first"));
        }
        let (stream, mut child) = Stream::spawn(cmd, size).map_err(error)?;
        child.supervise_group(&writer, None);
        let id = Uuid::new_v4().to_string();
        let key = id.clone();
        let weak = Arc::downgrade(&self.0);
        let expiry = tokio::spawn(async move {
            tokio::time::sleep(LIFETIME).await;
            if let Some(map) = weak.upgrade() {
                map.lock().unwrap().remove(&key);
            }
        });
        terminals.insert(
            id.clone(),
            Terminal {
                stream: Arc::new(stream),
                child,
                _expiry: AbortOnDropHandle::new(expiry),
            },
        );
        Ok(json!({"id":id}))
    }
}

fn size(rows: u64, cols: u64) -> Result<libc::winsize, Error> {
    if !(1..=1000).contains(&rows) || !(1..=1000).contains(&cols) {
        return Err(Error::invalid_args(
            "pty",
            "rows and cols must be in 1..=1000",
        ));
    }
    Ok(libc::winsize {
        ws_row: rows as u16,
        ws_col: cols as u16,
        ws_xpixel: 0,
        ws_ypixel: 0,
    })
}

struct Pty(CapabilityMeta);

#[async_trait]
impl Capability for Pty {
    fn meta(&self) -> &CapabilityMeta {
        &self.0
    }

    fn delivery_rollback(&self, ctx: &CallContext, result: &Value) -> Option<DeliveryRollback> {
        let id = result.get("id")?.as_str()?.to_owned();
        let workspace = ctx.workspace.clone();
        Some(Box::new(move || {
            workspace.ptys.remove(&id);
        }))
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, Error> {
        let terminals = &ctx.workspace.ptys;
        let op = self.0.api_path[1].as_str();
        if op != "close"
            && is_path_disabled(&["system".into(), "exec".into()], &ctx.disabled_namespaces)
        {
            return Err(Error::Disabled("system.exec".into()));
        }
        if op == "start" {
            return terminals.start(ctx, args);
        }
        let tool = self.0.public_name();
        let id = req_str(&args, "id", &tool)?;
        let number = |key: &str, default: Option<u64>| {
            args.get(key).map_or(default, Value::as_u64).ok_or_else(|| {
                Error::invalid_args(&tool, format!("Expected unsigned integer {key}"))
            })
        };
        match op {
            "send" => {
                let data = args["data"]
                    .as_str()
                    .filter(|s| s.len() <= MAX_BYTES)
                    .ok_or_else(|| {
                        Error::invalid_args(tool, "Expected a string up to 65536 bytes")
                    })?;
                timeout(
                    Duration::from_secs(1),
                    terminals.stream(id)?.send(data.as_bytes()),
                )
                .await
                .map_err(|_| error("Send timed out; some input may have been written"))?
                .map_err(error)?;
                Ok(json!({"bytes":data.len()}))
            }
            "read" | "readUntil" => {
                let max = number("maxBytes", Some(8192))?;
                let ms = number("timeoutMs", Some(100))?;
                if !(4..=MAX_BYTES as u64).contains(&max) || ms > 5000 {
                    return Err(Error::invalid_args(
                        tool,
                        "Expected maxBytes 4..=65536 and timeoutMs 0..=5000",
                    ));
                }
                let wait = Duration::from_millis(ms);
                if op == "readUntil" {
                    // req_str trims whitespace, but prompts and delimiters are literal.
                    let marker = args["marker"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            Error::invalid_args(tool, "Expected a nonempty string marker")
                        })?;
                    let (output, reason) = terminals
                        .stream(id)?
                        .read_until(max as usize, marker, wait)
                        .await
                        .map_err(error)?;
                    return Ok(json!({"output":output, "reason":reason}));
                }
                let (output, eof) = timeout(wait, terminals.stream(id)?.read(max as usize))
                    .await
                    .unwrap_or_else(|_| Ok((String::new(), false)))
                    .map_err(error)?;
                Ok(json!({"output":output, "eof":eof}))
            }
            "resize" => {
                let size = size(number("rows", None)?, number("cols", None)?)?;
                terminals.stream(id)?.resize(size).map_err(error)?;
                Ok(json!(true))
            }
            "close" => {
                let mut terminal = terminals
                    .remove(id)
                    .ok_or_else(|| error("Unknown or expired terminal"))?;
                terminal.child.start_kill();
                timeout(Duration::from_secs(3), terminal.child.wait())
                    .await
                    .map_err(|_| error("Terminal cleanup still pending"))?
                    .map_err(error)?;
                Ok(json!(true))
            }
            _ => unreachable!(),
        }
    }
}

pub fn register(catalog: &CapabilityCatalog) {
    if !cfg!(any(target_os = "linux", target_os = "macos")) {
        return;
    }
    let add =
        |name: &str, description: &str, required: &[&str], properties: Value, result_schema| {
            let tool = if name == "readUntil" {
                "read_until"
            } else {
                name
            };
            catalog.register(Arc::new(Pty(CapabilityMeta {
                tool_name: format!("__cant_pty_{tool}"),
                api_path: vec!["pty".into(), name.into()],
                description: description.into(),
                params_schema: json!({
                    "type": "object", "additionalProperties": false,
                    "required": required, "properties": properties,
                }),
                result_schema,
                arguments: Arguments::positional(required),
            })));
        };
    let text = json!({"type":"string"});
    let dimension = json!({"type":"integer","minimum":1,"maximum":1000});
    let boolean = json!({"type":"boolean"});
    add("start", "Start literal argv on a 24×80 interactive terminal (max 4 per workspace, 10 min each). Close after use, including EOF.", &["argv"],
        json!({
            "argv": {"type": "array", "items": text, "minItems": 1},
            "cwd": text, "env": {"type": "object", "additionalProperties": text},
            "rows": dimension, "cols": dimension,
        }),
        json!({"type":"object","properties":{"id":text},"required":["id"]}));
    add(
        "send",
        "Send UTF-8 input verbatim to the terminal, including control characters (max 65536 bytes; 1 s timeout).",
        &["id", "data"],
        json!({"id":text,"data":text}),
        json!({"type":"object","properties":{"bytes":{"type":"integer"}},"required":["bytes"]}),
    );
    let mut read_args = json!({
        "id": text,
        "maxBytes": {"type": "integer", "minimum": 4, "maximum": MAX_BYTES},
        "timeoutMs": {"type": "integer", "minimum": 0, "maximum": 5000},
    });
    add("read", "Consume one UTF-8 terminal chunk including escapes (default 8192 bytes, 100 ms). Empty output without EOF means timeout.", &["id"],
        read_args.clone(),
        json!({"type":"object","properties":{"output":text,"eof":boolean},"required":["output","eof"]}));
    read_args["marker"] = json!({"type":"string","minLength":1});
    add("readUntil", "Consume UTF-8 terminal output through the first nonempty literal marker, leaving later bytes for the next read. Returns partial output on timeout, EOF or limit (default 100 ms, 8192 bytes).", &["id", "marker"],
        read_args,
        json!({
            "type":"object", "required":["output","reason"],
            "properties":{
                "output":text,
                "reason":{"type":"string","enum":["matched","timeout","eof","limit"]}
            }
        }));
    add(
        "resize",
        "Set the terminal dimensions.",
        &["id", "rows", "cols"],
        json!({"id":text,"rows":dimension,"cols":dimension}),
        boolean.clone(),
    );
    add(
        "close",
        "Discard the terminal and kill its process group.",
        &["id"],
        json!({"id":text}),
        boolean,
    );
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests;
