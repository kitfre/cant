//! Explicit Janet transports share discovery but not routing authority.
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

    pub(super) fn check_routes(
        get: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> Result<(), String> {
        check_launch(get("CANT_REPL_LAUNCH"))?;
        for key in [
            "CANT_AGY_CWD",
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
        Self::parse(sid)
    }

    pub(super) fn parse(sid: String) -> Result<Self, String> {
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
enum Binding {
    Direct { session_id: String, cwd: String },
    Agy(agy::Target),
}

#[derive(Debug, Clone)]
pub(super) struct Client {
    guest: GuestId,
    binding: Binding,
    discovery: OnceCell<Result<Value, String>>,
}

impl Client {
    pub(super) fn new(guest: GuestId, direct: Direct) -> Result<Self, String> {
        let cwd = std::env::current_dir()
            .ok()
            .filter(|p| p.is_absolute())
            .and_then(|p| p.into_os_string().into_string().ok())
            .filter(|s| s.len() <= 4096)
            .ok_or("Direct MCP requires an absolute UTF-8 working directory.")?;
        Ok(Self {
            guest,
            binding: Binding::Direct {
                session_id: direct.into_session_id(),
                cwd,
            },
            discovery: OnceCell::new(),
        })
    }

    pub(super) fn agy(guest: GuestId) -> Result<Self, String> {
        Ok(Self {
            guest,
            binding: Binding::Agy(agy::Target::from_env()?),
            discovery: OnceCell::new(),
        })
    }

    #[cfg(test)]
    pub(super) fn agy_for_test(target: agy::Target) -> Self {
        Self {
            guest: GuestId::Janet,
            binding: Binding::Agy(target),
            discovery: OnceCell::new(),
        }
    }

    pub(super) fn is_agy(&self) -> bool {
        matches!(self.binding, Binding::Agy(_))
    }

    pub(super) fn check_agy(&self, driver: &str) -> Result<(), String> {
        if driver != "agy"
            || !matches!(&self.binding, Binding::Agy(target) if *target == agy::Target::from_env()?)
        {
            return Err("Antigravity MCP launch changed.".into());
        }
        Ok(())
    }

    async fn discover(&self, socket: &Path, disabled: &[String]) -> Result<Value, String> {
        let mut stream = connect(socket).await?;
        check_guest(&mut stream, self.guest).await?;
        let lang = self.guest.as_str();
        let info = DaemonRequest::ToolInfo {
            language: lang.into(),
            disabled_namespaces: disabled.to_vec(),
            session_id: None,
        };
        let DaemonResponse::ToolInfo {
            name,
            description,
            mut input_schema,
        } = exchange(&mut stream, &info).await?
        else {
            return Err(format!("Expected {lang} REPL tool information."));
        };
        let props = &input_schema["properties"];
        if name != "repl"
            || description.trim().is_empty()
            || input_schema["type"] != "object"
            || input_schema["additionalProperties"] != false
            || input_schema["required"] != json!(["op"])
            || props["language"]["type"] != "string"
            || props["language"]["enum"] != json!([lang])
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
                (self.is_agy() && matches!(field.as_str(), "sessionId" | "cwd"))
                    || matches!(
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
        if self.is_agy() {
            return Ok(build_tool_entry(name, description, input_schema, "agy"));
        }
        input_schema["required"] = json!(["op", "language"]);
        Ok(json!({"name":name,"description":description,"inputSchema":input_schema}))
    }

    pub(super) async fn tool(
        &self,
        socket: &Path,
        options: &McpOptions,
        id: Value,
        method: &str,
        mut params: Value,
        cancel: CancellationToken,
    ) -> Value {
        let invalid = || jsonrpc_error(id.clone(), -32602, "Invalid Janet MCP request.");
        let disabled = &options.disabled_namespaces;
        let request = match method {
            "tools/list" => None,
            "tools/call" => {
                let mut args = params
                    .as_object_mut()
                    .and_then(|p| p.remove("arguments"))
                    .unwrap_or_else(|| json!({}));
                let name = params["name"].as_str().unwrap_or("");
                let (session_id, cwd) = match &self.binding {
                    Binding::Direct { session_id, cwd } => {
                        if name != "repl"
                            || args.as_object_mut().and_then(|o| o.remove("language"))
                                != Some(json!(self.guest.as_str()))
                        {
                            return invalid();
                        }
                        (session_id.clone(), cwd.clone())
                    }
                    Binding::Agy(target) => {
                        let Some(scope) = target.scope(self.guest, &mut args) else {
                            return invalid();
                        };
                        let endpoint = Endpoint::Agy {
                            path: socket,
                            target,
                            guest: self.guest,
                        };
                        match name {
                            "jobs" if args["allSessions"] != true => {
                                return handle_jobs_tool_call(endpoint, id, scope.0, args).await
                            }
                            "background" if options.background_enabled() => {
                                return handle_background_tool_call(
                                    endpoint, id, scope.0, scope.1, args, cancel,
                                )
                                .await
                            }
                            "repl" => scope,
                            _ => return invalid(),
                        }
                    }
                };
                let Some(request) = arguments(args) else {
                    return invalid();
                };
                let key = WorkspaceKey {
                    session_id,
                    cwd,
                    language: self.guest.as_str().into(),
                    disabled_namespaces: disabled.clone(),
                    worker_driver: "agy".into(),
                    env: Default::default(),
                };
                Some(match &self.binding {
                    Binding::Agy(agy::Target::Managed { launch, .. }) => {
                        DaemonRequest::ReplManagedV1 {
                            key,
                            launch: launch.clone(),
                            request,
                        }
                    }
                    _ => DaemonRequest::Repl { key, request },
                })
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
        let Some(req) = request else {
            let tools = if self.is_agy() {
                options.tools(entry.clone())
            } else {
                vec![entry.clone()]
            };
            return json!({"jsonrpc":"2.0", "id":id, "result":{"tools":tools}});
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => mcp_tool_result(id, "Janet request cancelled.".into(), true),
            reply = async {
                let mut stream = connect(socket).await?;
                if self.is_agy() {
                    tokio::time::timeout(DISCOVERY_TIMEOUT, check_guest(&mut stream, self.guest)).await.map_err(|_| "Timed out verifying Cant daemon.")??;
                }
                exchange(&mut stream, &req).await
            } => repl_result(id, reply),
        }
    }
}

async fn check_guest(stream: &mut UnixStream, expected: GuestId) -> Result<(), String> {
    if pong_guest(exchange(stream, &DaemonRequest::Ping).await?)? != expected {
        let name = match expected {
            GuestId::Janet => "Janet",
            GuestId::Monty => "Monty",
        };
        return Err(format!("{name} MCP requires a running {name} daemon."));
    }
    Ok(())
}

pub(super) async fn connect(socket: &Path) -> Result<UnixStream, String> {
    UnixStream::connect(socket)
        .await
        .map_err(|_| "Janet MCP requires a running daemon.".into())
}

fn arguments(mut args: Value) -> Option<ReplRequest> {
    let fields = args.as_object_mut()?;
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
pub(super) fn valid_envelope(raw: &str, msg: &Value, agy: bool) -> bool {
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
        #[serde(default)]
        _meta: Option<IgnoredAny>,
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
    let params = &msg["params"];
    if msg.get("params").is_some_and(|p| !p.is_object())
        || params
            .get("_meta")
            .is_some_and(|meta| !agy || !meta.is_object())
    {
        return false;
    }
    env.jsonrpc == "2.0"
        && request_id_key(&env.id).is_some()
        && match env.method.as_str() {
            "tools/list" => params.get("name").is_none() && params.get("arguments").is_none(),
            "tools/call" => match params["name"].as_str() {
                Some("repl") => params["arguments"].is_object(),
                Some("jobs" | "background") if agy => {
                    params.get("arguments").is_none_or(Value::is_object)
                }
                _ => false,
            },
            _ => false,
        }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    #[test]
    fn agy_accepts_mcp_metadata_but_not_duplicate_hook_fields() {
        let raw = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"repl","_meta":{"progressToken":1},"arguments":{"op":"history","cwd":"/workspace/demo"}}}"#;
        let msg = serde_json::from_str(raw).unwrap();
        assert!(valid_envelope(raw, &msg, true));
        assert!(!valid_envelope(raw, &msg, false));
        let duplicate = raw.replace(r#""cwd":"#, r#""cw\u0064":"/workspace/other","cwd":"#);
        assert!(!valid_envelope(&duplicate, &msg, true));
    }

    #[test]
    fn raw_routing_markers_are_never_treated_as_absent() {
        for marker in [
            "CANT_AGY_CWD",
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
