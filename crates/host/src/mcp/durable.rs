//! Explicit MCP transports share discovery but not routing authority.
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
                    "Direct REPL access cannot inherit worker, session or room routing.".into(),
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
            return Err("Expected a stable, non-reserved direct REPL session ID.".into());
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
    Managed(managed::Target),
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

    pub(super) fn managed(target: managed::Target) -> Self {
        Self {
            guest: target.guest,
            binding: Binding::Managed(target),
            discovery: OnceCell::new(),
        }
    }

    pub(super) fn managed_guest_id(&self) -> Option<GuestId> {
        match &self.binding {
            Binding::Managed(target) => Some(target.guest),
            _ => None,
        }
    }

    fn agy_ui(&self) -> bool {
        matches!(
            &self.binding,
            Binding::Agy(_) | Binding::Managed(managed::Target { driver: "agy", .. })
        )
    }

    pub(super) fn check_environment(&self, driver: &str, socket: &Path) -> Result<(), String> {
        match &self.binding {
            Binding::Managed(target) => {
                if *target != managed::Target::from_env(driver, socket)? {
                    return Err("Managed PsychoScript MCP launch changed.".into());
                }
            }
            Binding::Agy(target) => {
                reject_managed_hints()?;
                if driver != "agy" || *target != agy::Target::from_env()? {
                    return Err("Antigravity MCP launch changed.".into());
                }
            }
            Binding::Direct { .. } => {
                reject_managed_hints()?;
                check_launch(std::env::var_os("CANT_REPL_LAUNCH"))?;
            }
        }
        Ok(())
    }

    pub(super) fn valid_envelope(&self, raw: &str, msg: &Value) -> bool {
        valid_envelope(raw, msg, &self.binding)
    }

    pub(super) async fn check_aux(
        &self,
        stream: &mut UnixStream,
        guest: GuestId,
        disabled: &[String],
    ) -> Result<(), String> {
        match &self.binding {
            Binding::Agy(target) => target.check_aux(stream, self.guest, guest).await,
            Binding::Managed(target) if guest == GuestId::Janet || guest == target.guest => {
                // As for REPL, verify mixed support before sending any launch ID.
                self.tool_info(stream, disabled).await?;
                match exchange(stream, &target.check()).await? {
                    DaemonResponse::Ok => Ok(()),
                    _ => Err("Stale managed REPL launch".into()),
                }
            }
            _ => Err("Invalid auxiliary MCP target.".into()),
        }
    }

    async fn discover(
        &self,
        socket: &Path,
        disabled: &[String],
    ) -> Result<(UnixStream, Value), String> {
        tokio::time::timeout(DISCOVERY_TIMEOUT, async {
            let mut stream = connect(socket).await?;
            match &self.binding {
                Binding::Managed(target) => {
                    let observed = pong_guest(exchange(&mut stream, &DaemonRequest::Ping).await?)?;
                    if observed != GuestId::Janet && observed != target.guest {
                        let name = target.guest.name();
                        return Err(format!(
                            "{name} managed MCP requires a Janet mixed or {name} daemon."
                        ));
                    }
                }
                _ => check_guest(&mut stream, self.guest).await?,
            }
            let entry = self.tool_info(&mut stream, disabled).await?;
            Ok((stream, entry))
        })
        .await
        .map_err(|_| "Timed out discovering Cant MCP.")?
    }

    async fn tool_info(
        &self,
        stream: &mut UnixStream,
        disabled: &[String],
    ) -> Result<Value, String> {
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
        } = exchange(stream, &info).await?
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
            return Err(format!("Incompatible {lang} REPL tool information."));
        }
        input_schema["properties"]
            .as_object_mut()
            .unwrap()
            .retain(|field, _| {
                (matches!(self.binding, Binding::Agy(_))
                    && matches!(field.as_str(), "sessionId" | "cwd"))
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
        if self.agy_ui() {
            return Ok(build_tool_entry(name, description, input_schema, "agy"));
        }
        if matches!(self.binding, Binding::Direct { .. }) {
            input_schema["required"] = json!(["op", "language"]);
        }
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
        let invalid = || jsonrpc_error(id.clone(), -32602, "Invalid MCP request.");
        let disabled = &options.disabled_namespaces;
        let managed = matches!(self.binding, Binding::Managed(_));
        let request = match method {
            "tools/list" => None,
            "tools/call" => {
                let mut args = params
                    .as_object_mut()
                    .and_then(|p| p.remove("arguments"))
                    .unwrap_or_else(|| json!({}));
                let name = params["name"].as_str().unwrap_or("");
                let scope = match &self.binding {
                    Binding::Direct { session_id, cwd } => {
                        if name != "repl"
                            || args.as_object_mut().and_then(|o| o.remove("language"))
                                != Some(json!(self.guest.as_str()))
                        {
                            return invalid();
                        }
                        Some((session_id.clone(), cwd.clone()))
                    }
                    Binding::Managed(target) => target.scope(&mut args),
                    Binding::Agy(target) => target.scope(self.guest, &mut args),
                };
                let Some((session_id, cwd)) = scope else {
                    return invalid();
                };
                let endpoint = Endpoint::Guarded {
                    path: socket,
                    client: self,
                    disabled,
                };
                match name {
                    "jobs" => {
                        if args["allSessions"] == true
                            || (managed && !managed::valid_jobs(&args, disabled))
                        {
                            return invalid();
                        }
                        return handle_jobs_tool_call(endpoint, id, session_id, args).await;
                    }
                    "background" if options.background_enabled() => {
                        if managed && !managed::valid_background(&args) {
                            return jsonrpc_error(id, -32602, "Provide a script to run or a job id to watch. Room messages arrive as managed turns.");
                        }
                        return handle_background_tool_call(
                            endpoint, id, session_id, cwd, args, cancel,
                        )
                        .await;
                    }
                    "repl" => {}
                    _ => return invalid(),
                }
                let Some(request) = arguments(args) else {
                    return invalid();
                };
                let key = WorkspaceKey {
                    session_id,
                    cwd,
                    language: self.guest.as_str().into(),
                    disabled_namespaces: disabled.clone(),
                    worker_driver: match &self.binding {
                        Binding::Managed(target) => target.driver,
                        _ => "agy",
                    }
                    .into(),
                    env: Default::default(),
                };
                Some(match &self.binding {
                    Binding::Agy(agy::Target::Managed { launch, .. })
                    | Binding::Managed(managed::Target { launch, .. }) => {
                        DaemonRequest::ReplManagedV1 {
                            key,
                            launch: launch.clone(),
                            request,
                        }
                    }
                    Binding::Direct { .. } | Binding::Agy(agy::Target::Hook) => {
                        DaemonRequest::Repl { key, request }
                    }
                })
            }
            _ => return jsonrpc_error(id, -32601, "Method not found."),
        };
        // A Janet pong alone doesn't identify a mixed host. Verify the JS
        // schema before sending a launch on this very stream. No session
        // authority is needed for tools/list during harness initialization.
        let verified = if managed {
            match self.discover(socket, disabled).await {
                Ok(pair) => Some(pair),
                Err(message) => return jsonrpc_error(id, -32603, &message),
            }
        } else {
            None
        };
        let entry = if let Some((_, entry)) = &verified {
            entry
        } else {
            // Keep legacy discovery sticky, even on failure.
            match self
                .discovery
                .get_or_init(|| async {
                    self.discover(socket, disabled)
                        .await
                        .map(|(_, entry)| entry)
                })
                .await
            {
                Ok(entry) => entry,
                Err(message) => return jsonrpc_error(id, -32603, message),
            }
        };
        let Some(req) = request else {
            let tools = match &self.binding {
                Binding::Agy(_) => options.tools(entry.clone()),
                Binding::Managed(_) => managed::tools(options, entry.clone()),
                Binding::Direct { .. } => vec![entry.clone()],
            };
            return json!({"jsonrpc":"2.0", "id":id, "result":{"tools":tools}});
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => mcp_tool_result(id, "REPL request cancelled.".into(), true),
            reply = async {
                if let Some((mut stream, _)) = verified {
                    return exchange(&mut stream, &req).await;
                }
                let mut stream = connect(socket).await?;
                if matches!(self.binding, Binding::Agy(_)) {
                    tokio::time::timeout(DISCOVERY_TIMEOUT, check_guest(&mut stream, self.guest)).await.map_err(|_| "Timed out verifying Cant daemon.")??;
                }
                exchange(&mut stream, &req).await
            } => repl_result(id, reply),
        }
    }
}

async fn check_guest(stream: &mut UnixStream, expected: GuestId) -> Result<(), String> {
    if pong_guest(exchange(stream, &DaemonRequest::Ping).await?)? != expected {
        let name = expected.name();
        return Err(format!("{name} MCP requires a running {name} daemon."));
    }
    Ok(())
}

pub(super) async fn connect(socket: &Path) -> Result<UnixStream, String> {
    UnixStream::connect(socket)
        .await
        .map_err(|_| "Cant MCP requires a running daemon.".into())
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
fn valid_envelope(raw: &str, msg: &Value, binding: &Binding) -> bool {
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
    fn unique_meta<'de, D: serde::Deserializer<'de>>(d: D) -> Result<(), D::Error> {
        d.deserialize_map(Unique { arguments: false })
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
        #[serde(default, deserialize_with = "unique_meta")]
        _meta: (),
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
            .is_some_and(|meta| matches!(binding, Binding::Direct { .. }) || !meta.is_object())
    {
        return false;
    }
    env.jsonrpc == "2.0"
        && request_id_key(&env.id).is_some()
        && match env.method.as_str() {
            "tools/list" => params.get("name").is_none() && params.get("arguments").is_none(),
            "tools/call" => match params["name"].as_str() {
                Some("repl") => params["arguments"].is_object(),
                Some("jobs" | "background") if !matches!(binding, Binding::Direct { .. }) => {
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
        let agy = Binding::Agy(agy::Target::Hook);
        let direct = Binding::Direct {
            session_id: "demo".into(),
            cwd: "/workspace/demo".into(),
        };
        assert!(valid_envelope(raw, &msg, &agy));
        assert!(!valid_envelope(raw, &msg, &direct));
        let duplicate = raw.replace(r#""cwd":"#, r#""cw\u0064":"/workspace/other","cwd":"#);
        assert!(!valid_envelope(&duplicate, &msg, &agy));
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
