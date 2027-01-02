//! Control-only MCP projection. Resolve each request from live authority and
//! registrations. Never accept a tool path, a session role or a cached route
//! from the caller.
use crate::capability::{
    is_path_disabled, tool_path, CallContext, Capability, CapabilityCatalog, DeliveryRollback,
};
use crate::sessions::SessionManager;
use cant_protocol::daemon::{AgentRole, ControlToolSpec, ReplLaunchId};
use serde_json::{json, Map, Value};
use std::{collections::BTreeMap, sync::Arc};

type Cap = Arc<dyn Capability>;
type Actions = BTreeMap<String, Cap>;

pub(crate) struct ControlTools {
    ctx: CallContext,
    groups: BTreeMap<String, Actions>,
    adapters: BTreeMap<String, Cap>,
}

// Explicit even within a namespace: new catalog entries require review.
fn action(namespace: &str, op: &str) -> Option<(String, String)> {
    let allowed = match namespace {
        "room" => "get set list del watch unwatch watches history documents document",
        "channels" => "list read send open update join leave close archive restore addWorkspace removeWorkspace setWorkspaces",
        "peers" => "list me announce",
        "skills" => "list read",
        "ctx" => "log frame pin unpin fold slice checkpoint checkpoints inspect branch",
        "sessions" => "list start prompt resume stop remove rename setModel setCwd",
        "workspaces" => "list acquire renew release land discard reset refresh diff readFile editSlot removeSlot upsertRepo removeRepo",
        _ => return None,
    };
    if !allowed.split_whitespace().any(|name| name == op) {
        return None;
    }
    if namespace == "peers" {
        return Some(("cant_channels".into(), format!("peers_{op}")));
    }
    let mut name = String::new();
    for c in if op == "del" { "delete" } else { op }.chars() {
        if c.is_ascii_uppercase() {
            name.push('_');
        }
        name.push(c.to_ascii_lowercase());
    }
    Some((format!("cant_{namespace}"), name))
}

fn adapter_name(cap: &Cap, disabled: &[String]) -> Option<String> {
    let meta = cap.meta();
    for path in [&meta.api_path, &tool_path(&meta.tool_name)] {
        let ns = path.first()?.as_str();
        if is_path_disabled(path, disabled)
            || ns.starts_with("cant_")
            || ns.starts_with("__cant_")
            || matches!(
                ns,
                "cant"
                    | "repl"
                    | "room"
                    | "channels"
                    | "peers"
                    | "skills"
                    | "ctx"
                    | "sessions"
                    | "workspaces"
                    | "files"
                    | "system"
                    | "scripts"
                    | "http"
                    | "web"
                    | "sqlite"
                    | "pty"
                    | "unix"
                    | "workspace"
                    | "modules"
                    | "output"
                    | "llm"
                    | "jobs"
                    | "background"
                    | "daemon"
                    | "client"
                    | "capabilities"
                    | "json"
                    | "agents"
            )
        {
            return None;
        }
    }
    // Admitted segments contain only ASCII alphanumerics, '_' and '$'. Reserve
    // '_' for separators, so ui/read_state cannot collide with ui/read/state.
    let name = meta
        .api_path
        .iter()
        .map(|s| s.replace('_', "-u").replace('$', "-d"))
        .collect::<Vec<_>>()
        .join("_");
    (name.len() <= 128).then_some(name)
}

impl ControlTools {
    pub(crate) fn resolve(
        sessions: &Arc<SessionManager>,
        catalog: &Arc<CapabilityCatalog>,
        session_id: Option<String>,
        launch: Option<ReplLaunchId>,
        cwd: Option<String>,
        disabled: Vec<String>,
    ) -> Result<Self, String> {
        let (ctx, role) =
            sessions.control_context(catalog, session_id, launch.clone(), cwd, disabled)?;
        Ok(Self::resolve_for_context(
            sessions, catalog, ctx, role, launch,
        ))
    }

    pub(crate) fn resolve_for_context(
        sessions: &Arc<SessionManager>,
        catalog: &Arc<CapabilityCatalog>,
        ctx: CallContext,
        role: Option<AgentRole>,
        launch: Option<ReplLaunchId>,
    ) -> Self {
        let mut groups: BTreeMap<String, Actions> = BTreeMap::new();
        for cap in catalog.list() {
            let path = &cap.meta().api_path;
            let [ns, op] = path.as_slice() else { continue };
            let Some((group, name)) = action(ns, op) else {
                continue;
            };
            // ctx.branch also starts a (possibly pooled) session with a chosen role.
            let starts_session = ns == "ctx" && op == "branch";
            if (role == Some(AgentRole::Peer)
                && (matches!(ns.as_str(), "sessions" | "workspaces") || starts_session))
                || (starts_session
                    && is_path_disabled(
                        &["sessions".into(), "start".into()],
                        &ctx.disabled_namespaces,
                    ))
                || is_path_disabled(path, &ctx.disabled_namespaces)
                || is_path_disabled(&[group[5..].into(), name.clone()], &ctx.disabled_namespaces)
            {
                continue;
            }
            groups.entry(group).or_default().insert(name, cap);
        }
        let adapters = ctx
            .comms
            .with_private_membership(&ctx.session_id, |private| {
                sessions
                    .adapters
                    .control_capabilities(&ctx.session_id, launch.as_ref(), private)
            })
            .into_iter()
            .filter_map(|cap| Some((adapter_name(&cap, &ctx.disabled_namespaces)?, cap)))
            .collect();
        Self {
            ctx,
            groups,
            adapters,
        }
    }

    pub(crate) fn specs(&self) -> Vec<ControlToolSpec> {
        self.groups
            .iter()
            .map(|(name, actions)| group_spec(name, actions))
            .chain(self.adapters.iter().map(|(name, cap)| ControlToolSpec {
                name: name.clone(),
                description: cap.meta().description.clone(),
                input_schema: adapter_input_schema(&cap.meta().params_schema),
            }))
            .collect()
    }

    pub(crate) async fn call(
        &self,
        tool: &str,
        mut args: Value,
    ) -> Result<(Value, Option<DeliveryRollback>), String> {
        let fields = args.as_object_mut().ok_or("Expected an arguments object")?;
        let (cap, call_args) = if let Some(actions) = self.groups.get(tool) {
            let action = fields.remove("action").ok_or("Missing action")?;
            let cap = action
                .as_str()
                .and_then(|name| actions.get(name))
                .ok_or("Unknown or disabled action")?;
            let schema = &cap.meta().params_schema;
            if let Some(key) = fields
                .keys()
                .find(|key| schema["properties"].get(*key).is_none())
            {
                return Err(format!("Unexpected field '{key}' for {action}"));
            }
            (cap, args)
        } else {
            let cap = self
                .adapters
                .get(tool)
                .ok_or("Unknown or disabled control tool")?;
            if adapter_uses_object_schema(&cap.meta().params_schema) {
                (cap, args)
            } else {
                let value = fields.remove("value").ok_or("Missing 'value' argument")?;
                if let Some(key) = fields.keys().next() {
                    return Err(format!("Unexpected field '{key}' for {tool}"));
                }
                (cap, value)
            }
        };
        let value = cap
            .call(&self.ctx, call_args)
            .await
            .map_err(|e| e.to_string())?;
        let rollback = cap.delivery_rollback(&self.ctx, &value);
        Ok((value, rollback))
    }
}

fn adapter_uses_object_schema(schema: &Value) -> bool {
    schema.get("type").and_then(Value::as_str) == Some("object")
        && schema.get("oneOf").is_none()
        && schema.get("anyOf").is_none()
        && schema.get("allOf").is_none()
        && schema.get("not").is_none()
}

fn adapter_input_schema(schema: &Value) -> Value {
    if adapter_uses_object_schema(schema) {
        let mut obj = schema.clone();
        if let Some(map) = obj.as_object_mut() {
            map.entry("properties").or_insert_with(|| json!({}));
        }
        obj
    } else {
        json!({
            "type": "object",
            "properties": { "value": schema },
            "required": ["value"],
            "additionalProperties": false,
        })
    }
}

// One flat schema per family. Give the model per-action signatures without
// duplicating full schemas (and repeated channel/session fields) in oneOf.
fn group_spec(name: &str, actions: &Actions) -> ControlToolSpec {
    let mut properties = Map::new();
    let mut signatures = Vec::new();
    for (action, cap) in actions {
        let schema = &cap.meta().params_schema;
        let mut params = vec![];
        if let Some(fields) = schema["properties"].as_object() {
            for (key, field) in fields {
                let required = schema["required"]
                    .as_array()
                    .is_some_and(|r| r.iter().any(|v| v == key));
                params.push(if required {
                    key.clone()
                } else {
                    format!("{key}?")
                });
                let mut field = field.clone();
                if let Some(obj) = field.as_object_mut() {
                    obj.remove("description");
                }
                properties
                    .entry(key)
                    .and_modify(|prior| {
                        if *prior != field {
                            *prior = json!({});
                        }
                    })
                    .or_insert(field);
            }
        }
        signatures.push(format!("{action}({})", params.join(",")));
    }
    properties.insert(
        "action".into(),
        json!({"type":"string","enum":actions.keys().collect::<Vec<_>>()}),
    );
    ControlToolSpec {
        name: name.to_owned(),
        description: format!("{}: {}", name, signatures.join("; ")),
        input_schema: json!({"type":"object","required":["action"],"properties":properties,"additionalProperties":false}),
    }
}
