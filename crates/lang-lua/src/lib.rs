//! Dotted, exact-wire Lua projection. No implicit positional aliases.
use cant_host::capability::{format_result_shape, CallShape, CapabilityMeta};
use cant_host::language::{
    Binding, BindingPlan, CheckpointSpec, DurabilitySupport, GuestLanguage, Language,
};
use cant_host::runner_process::{RunnerCommand, RunnerExecutable};
use cant_protocol::runner::{is_valid_api_path, Bindings};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeSet, sync::Arc};

pub const LUA: Language = cant_host::config::GuestId::Lua.language();
const HELP:&str=concat!(
    "Lua 5.4. Globals persist, locals are per submission. Enter an expression or use return in a chunk. ",
    "Dotted tools take exact wire-key tables, a single value, an array table for spread or no arguments. ",
    "Saved tool handles expire: resolve inside functions. Use json.null for null, json.array{} for []. ",
    "The local JSON codec is json; host JSON tools are host_json. ",
    "Import a module with cant.import('name'); cant.reload('name') explicitly replaces it."
);

pub struct LuaLanguage(RunnerExecutable);
impl LuaLanguage {
    pub fn with_runner(runner: RunnerExecutable) -> Self {
        Self(runner)
    }
}
impl GuestLanguage for LuaLanguage {
    fn identity(&self) -> Language {
        LUA
    }
    fn runner_command(&self) -> Result<RunnerCommand, String> {
        Ok(RunnerCommand {
            executable: self.0.clone(),
            args: vec![],
        })
    }
    fn durability(&self) -> DurabilitySupport {
        DurabilitySupport::Supported(CheckpointSpec {
            drop_binding_prefix: "",
            drop_binding_suffix: " = nil",
        })
    }
    fn live_namespaces(&self) -> bool {
        true
    }
    fn binding_key(&self, path: &[String]) -> String {
        spelling(path)
    }
    fn raw_binding_key(&self, path: &[String]) -> String {
        path.join(".")
    }
    fn admits_path(&self, path: &[String]) -> bool {
        valid_projection(path) && !reserved(&path[0])
    }
    fn project(&self, metas: Vec<CapabilityMeta>) -> Arc<dyn BindingPlan> {
        let rows = metas.iter().map(Call::new).collect();
        Arc::new(Plan { metas, rows })
    }
    fn source_description(&self) -> &'static str {
        HELP
    }
    fn inputs_description(&self) -> &'static str {
        "Eval-only literal strings via inputs['key']."
    }
    fn format_metadata(&self, value: &Value) -> String {
        value.to_string()
    }
}
// json is the local codec. Give the host JSON tools a separate root,
// retaining their original path in the descriptor and on every call.
fn spelling(path: &[String]) -> String {
    let raw = path.join(".");
    if path.first().is_some_and(|s| s == "json") {
        format!("host_{raw}")
    } else {
        raw
    }
}
// Mirror Vm::install for dynamic routes and for the runner wire snapshot.
fn valid_projection(path: &[String]) -> bool {
    path.len() <= 16
        && path.iter().all(|part| part.len() <= 512)
        && is_valid_api_path(path)
        && path[0] != "host_json"
        && spelling(path).len() <= 512
}

pub fn keyword(name: &str) -> bool {
    matches!(
        name,
        "and"
            | "break"
            | "do"
            | "else"
            | "elseif"
            | "end"
            | "false"
            | "for"
            | "function"
            | "goto"
            | "if"
            | "in"
            | "local"
            | "nil"
            | "not"
            | "or"
            | "repeat"
            | "return"
            | "then"
            | "true"
            | "until"
            | "while"
    )
}

pub fn reserved(name: &str) -> bool {
    keyword(name)
        || matches!(
            name,
            "cant"
                | "inputs"
                | "json"
                | "_G"
                | "_ENV"
                | "_VERSION"
                | "table"
                | "string"
                | "math"
                | "utf8"
                | "coroutine"
                | "assert"
                | "error"
                | "getmetatable"
                | "ipairs"
                | "load"
                | "next"
                | "pairs"
                | "pcall"
                | "print"
                | "rawequal"
                | "rawget"
                | "rawlen"
                | "rawset"
                | "select"
                | "setmetatable"
                | "tonumber"
                | "tostring"
                | "type"
                | "xpcall"
        )
}
#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    None,
    Object,
    Spread,
    Value,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Call {
    pub path: Vec<String>,
    pub name: String,
    pub signature: String,
    pub doc: String,
    pub kind: Kind,
}
impl Call {
    fn new(meta: &CapabilityMeta) -> Self {
        let name = spelling(&meta.api_path);
        let (kind, args) = match meta.call_shape() {
            CallShape::Single => (Kind::Value, "value".into()),
            CallShape::Spread => (Kind::Spread, "{...}".into()),
            CallShape::Object { fields, .. } if fields.is_empty() => (Kind::None, String::new()),
            CallShape::Object { mut fields, .. } => {
                fields.sort_by_key(|f| !f.required);
                let keys = fields
                    .into_iter()
                    .map(|f| format!("{}{} = ...", f.name, if f.required { "" } else { "?" }))
                    .collect::<Vec<_>>()
                    .join(", ");
                (Kind::Object, format!("{{{keys}}}"))
            }
        };
        Self {
            path: meta.api_path.clone(),
            signature: format!("{name}({args})"),
            name,
            doc: meta.description.clone(),
            kind,
        }
    }
}
pub fn validate_snapshot(snapshot: &Bindings) -> Result<Vec<Call>, String> {
    let rows: Vec<Call> =
        serde_json::from_value(snapshot.language_bindings.clone()).map_err(|e| e.to_string())?;
    let mut names = BTreeSet::new();
    let spread = snapshot.spread_api_paths.iter().collect::<BTreeSet<_>>();
    if spread.len() != snapshot.spread_api_paths.len()
        || snapshot.api_paths.len() != rows.len()
        || spread.len() != rows.iter().filter(|r| r.kind == Kind::Spread).count()
        || rows.iter().zip(&snapshot.api_paths).any(|(r, path)| {
            !valid_projection(path)
                || (reserved(&path[0]) && path[0] != "json")
                || r.path != *path
                || r.name != spelling(path)
                || !names.insert(&r.name)
                || spread.contains(path) != (r.kind == Kind::Spread)
        })
    {
        return Err("Inconsistent Lua capability projection".into());
    }
    Ok(rows)
}
struct Plan {
    metas: Vec<CapabilityMeta>,
    rows: Vec<Call>,
}
impl BindingPlan for Plan {
    fn metas(&self) -> &[CapabilityMeta] {
        &self.metas
    }
    fn descriptors(&self) -> Value {
        json!(self.rows)
    }
    fn discovery(&self) -> Vec<Binding<'_>> {
        self.metas
            .iter()
            .zip(&self.rows)
            .map(|(meta, row)| Binding {
                meta,
                name: &row.name,
                signature: row.signature.clone(),
                language: "Lua",
            })
            .collect()
    }
    fn tool_description(&self) -> String {
        let mut text =
            format!("Persistent {HELP} Use op=search or op=describe (? marks optional keys).");
        if self.rows.iter().any(|r| r.name == "files.read") {
            text.push_str(" Example: files.read{path='README.md', limit=20}.text");
        }
        for row in &self.rows {
            if text.len() + row.signature.len() > 16384 {
                break;
            }
            text.push_str("\n- ");
            text.push_str(&row.signature);
        }
        text
    }
    fn post_describe(&self, name: &str, mut value: Value) -> Value {
        if value["provenance"] == "capability-catalog" && value["origin"] == "builtin" {
            if let Some((meta, row)) = self
                .metas
                .iter()
                .zip(&self.rows)
                .find(|(_, r)| r.name == name)
            {
                value["capability"] = json!({
                    "apiPath":meta.public_name(),
                    "binding":name,
                    "signature":row.signature,
                    "description":row.doc,
                    "parameters":meta.params_schema,
                    "resultShape":format_result_shape(&meta.result_schema),
                    "resultSchema":meta.result_schema,
                    "provenance":"capability-catalog"
                });
            }
        }
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dynamic_paths_fit_the_vm_projection() {
        let lua = LuaLanguage::with_runner("cant-lua-runner".into());
        assert!(lua.admits_path(&vec!["x".into(); 16]));
        assert!(!lua.admits_path(&vec!["x".into(); 17]));
        assert!(lua.admits_path(&["x".repeat(512)]));
        assert!(!lua.admits_path(&["x".repeat(513)]));
        assert!(lua.admits_path(&["card".into(), "x".repeat(507)]));
        assert!(!lua.admits_path(&["card".into(), "x".repeat(508)]));
        // Host JSON tools have a longer projected spelling than the raw path.
        assert!(!valid_projection(&["json".into(), "x".repeat(503)]));
    }
}
