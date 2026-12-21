//! Explicit standalone Janet. Neither the MCP caller nor a replacement daemon
//! can supply a different target after selection.
use super::*;
use crate::daemon::{exchange, pong_guest};
use tokio::net::UnixStream;
use tokio::sync::OnceCell;

#[derive(Debug)]
pub struct Direct(String);

impl Direct {
    pub fn check_environment() -> Result<(), String> {
        Self::check_routes(|key| std::env::var_os(key))
    }

    fn check_routes(get: impl Fn(&str) -> Option<std::ffi::OsString>) -> Result<(), String> {
        check_launch(get("CANT_REPL_LAUNCH"))?;
        for key in [
            "CANT_WORKER",
            "CANT_WORKER_SESSION_ID",
            "CANT_WORKER_TURNS",
            "CANT_SESSION_ID",
            "CANT_CHANNEL",
            "CANT_ROOM_CHANNEL",
            "CODEX_THREAD_ID",
        ] {
            if get(key).is_some() {
                return Err(
                    "Direct Janet access cannot inherit worker, session or room routing.".into(),
                );
            }
        }
        Ok(())
    }

    pub fn new(sid: String) -> Result<Self, String> {
        Self::check_environment()?;
        if sid.is_empty()
            || sid.trim() != sid
            || sid.len() > 512
            || sid.chars().any(char::is_control)
            || ["sess_", "codex-", "worker-", "pi-worker-"]
                .iter()
                .any(|p| sid.starts_with(p))
            || sid
                .strip_prefix("mcp-")
                .is_some_and(|pid| !pid.is_empty() && pid.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err("Expected a stable, non-reserved direct Janet session ID.".into());
        }
        Ok(Self(sid))
    }

    pub fn into_session_id(self) -> String {
        self.0
    }
}

#[derive(Debug, Clone)]
pub(super) struct Client {
    session_id: String,
    cwd: String,
    discovery: OnceCell<Result<Value, String>>,
}

impl Client {
    pub(super) fn new(direct: Direct) -> Result<Self, String> {
        let cwd = std::env::current_dir()
            .ok()
            .filter(|p| p.is_absolute())
            .and_then(|p| p.into_os_string().into_string().ok())
            .filter(|s| s.len() <= 4096)
            .ok_or("Janet MCP requires an absolute UTF-8 working directory.")?;
        Ok(Self {
            session_id: direct.into_session_id(),
            cwd,
            discovery: OnceCell::new(),
        })
    }

    async fn discover(&self, socket: &Path, disabled: &[String]) -> Result<Value, String> {
        let mut stream = connect(socket).await?;
        if pong_guest(exchange(&mut stream, &DaemonRequest::Ping).await?)? != GuestId::Janet {
            return Err("Janet MCP requires a running Janet daemon.".into());
        }
        let info = DaemonRequest::ToolInfo {
            language: GuestId::Janet.as_str().into(),
            disabled_namespaces: disabled.to_vec(),
            session_id: None,
        };
        let DaemonResponse::ToolInfo {
            name,
            description,
            mut input_schema,
        } = exchange(&mut stream, &info).await?
        else {
            return Err("Expected Janet REPL tool information.".into());
        };
        let props = &input_schema["properties"];
        if name != "repl"
            || description.trim().is_empty()
            || input_schema["type"] != "object"
            || input_schema["additionalProperties"] != false
            || input_schema["required"] != json!(["op"])
            || props["language"]["type"] != "string"
            || props["language"]["enum"] != json!(["janet"])
            || props["op"]["type"] != "string"
            || props["op"]["enum"]
                != json!(["eval", "inspect", "search", "describe", "history", "reset", "close"])
            || props["code"]["type"] != "string"
            || props["inputs"]["type"] != "object"
            || props["inputs"]["additionalProperties"]["type"] != "string"
        {
            return Err("Incompatible Janet REPL tool information.".into());
        }
        input_schema["properties"]
            .as_object_mut()
            .unwrap()
            .retain(|field, _| {
                matches!(
                    field.as_str(),
                    "language"
                        | "op"
                        | "code"
                        | "inputs"
                        | "name"
                        | "origin"
                        | "query"
                        | "id"
                        | "offset"
                        | "limit"
                )
            });
        input_schema["required"] = json!(["op", "language"]);
        Ok(json!({"name":name,"description":description,"inputSchema":input_schema}))
    }

    pub(super) async fn tool(
        &self,
        socket: &Path,
        disabled: &[String],
        id: Value,
        method: &str,
        params: Value,
        cancel: CancellationToken,
    ) -> Value {
        let invalid = || jsonrpc_error(id.clone(), -32602, "Invalid direct Janet MCP request.");
        let request = match method {
            "tools/list" => None,
            "tools/call" if params["name"] == "repl" => {
                let Some(request) = arguments(params["arguments"].clone()) else {
                    return invalid();
                };
                Some(request)
            }
            _ => return jsonrpc_error(id, -32601, "Method not found."),
        };
        // Cache failures too. Neither a concurrent caller nor a later list may
        // retry discovery against a replacement listener.
        let entry = self
            .discovery
            .get_or_init(|| async {
                tokio::time::timeout(DISCOVERY_TIMEOUT, self.discover(socket, disabled))
                    .await
                    .unwrap_or_else(|_| Err("Timed out discovering Janet MCP.".into()))
            })
            .await;
        let entry = match entry {
            Ok(entry) => entry,
            Err(message) => return jsonrpc_error(id, -32603, message),
        };
        let Some(request) = request else {
            return json!({"jsonrpc":"2.0", "id":id, "result":{"tools":[entry]}});
        };
        let req = DaemonRequest::Repl {
            key: WorkspaceKey {
                session_id: self.session_id.clone(),
                cwd: self.cwd.clone(),
                language: GuestId::Janet.as_str().into(),
                disabled_namespaces: disabled.to_vec(),
                worker_driver: "agy".into(),
                env: Default::default(),
            },
            request,
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => mcp_tool_result(id, "Janet request cancelled.".into(), true),
            reply = async { exchange(&mut connect(socket).await?, &req).await } => repl_result(id, reply),
        }
    }
}

async fn connect(socket: &Path) -> Result<UnixStream, String> {
    UnixStream::connect(socket)
        .await
        .map_err(|_| "Janet MCP requires a running daemon.".into())
}

fn arguments(mut args: Value) -> Option<ReplRequest> {
    let fields = args.as_object_mut()?;
    if fields.remove("language")? != "janet" {
        return None;
    }
    // Compare against the exact variant: serde ignores fields from other
    // operations and optional nulls. Empty eval inputs are omitted on the wire.
    if fields.get("op")?.as_str()? == "eval"
        && fields
            .get("inputs")
            .is_some_and(|v| v.as_object().is_some_and(|m| m.is_empty()))
    {
        fields.remove("inputs");
    }
    let request: ReplRequest = serde_json::from_value(args.clone()).ok()?;
    (serde_json::to_value(&request).ok()? == args).then_some(request)
}

// serde_json::Value would erase duplicate keys, including escaped spellings.
// Validate the original object at each routing boundary before dispatch. Inputs
// themselves are literal strings, never another routing envelope.
pub(super) fn valid_envelope(raw: &str, msg: &Value) -> bool {
    use serde::de::{IgnoredAny, MapAccess, Visitor};
    use serde::Deserialize;
    struct Unique {
        arguments: bool,
    }
    impl<'de> Visitor<'de> for Unique {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("unique REPL arguments")
        }
        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
            let mut keys = std::collections::HashSet::new();
            while let Some(key) = map.next_key::<String>()? {
                let inputs = self.arguments && key == "inputs";
                if !keys.insert(key) {
                    return Err(serde::de::Error::custom("duplicate field"));
                }
                if inputs {
                    map.next_value::<LiteralInputs>()?;
                } else {
                    map.next_value::<IgnoredAny>()?;
                }
            }
            Ok(())
        }
    }
    fn unique<'de, D: serde::Deserializer<'de>>(d: D) -> Result<(), D::Error> {
        d.deserialize_map(Unique { arguments: true })
    }
    struct LiteralInputs;
    impl<'de> Deserialize<'de> for LiteralInputs {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            d.deserialize_map(Unique { arguments: false })?;
            Ok(Self)
        }
    }
    #[derive(Deserialize, Default)]
    #[serde(deny_unknown_fields)]
    struct Params {
        #[serde(default, rename = "name")]
        _name: Option<IgnoredAny>,
        #[serde(default, rename = "arguments", deserialize_with = "unique")]
        _arguments: (),
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Envelope {
        jsonrpc: String,
        id: Value,
        method: String,
        #[serde(default, rename = "params")]
        _params: Params,
    }
    let Ok(env) = serde_json::from_str::<Envelope>(raw) else {
        return false;
    };
    env.jsonrpc == "2.0"
        && request_id_key(&env.id).is_some()
        && match env.method.as_str() {
            "tools/list" => msg.get("params").is_none_or(|params| params == &json!({})),
            "tools/call" => {
                msg["params"]["name"] == "repl" && msg["params"]["arguments"].is_object()
            }
            _ => false,
        }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    #[test]
    fn raw_routing_markers_are_never_treated_as_absent() {
        for marker in [
            "CANT_REPL_LAUNCH",
            "CANT_WORKER",
            "CANT_WORKER_SESSION_ID",
            "CANT_WORKER_TURNS",
            "CANT_SESSION_ID",
            "CANT_CHANNEL",
            "CANT_ROOM_CHANNEL",
            "CODEX_THREAD_ID",
        ] {
            for value in [
                OsString::new(),
                OsString::from_vec(vec![0xff]),
                "demo".into(),
            ] {
                assert!(
                    Direct::check_routes(|key| (key == marker).then(|| value.clone())).is_err(),
                    "{marker}"
                );
            }
        }
    }
}
