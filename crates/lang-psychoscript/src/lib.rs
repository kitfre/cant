//! Project the visible catalog as a fresh JavaScript `cant()` tree per cell.
use cant_host::capability::{format_result_shape, CallShape, CapabilityMeta};
use cant_host::language::{
    Binding, BindingPlan, CheckpointSpec, DurabilitySupport, GuestLanguage, Language,
};
use cant_host::runner_process::{RunnerCommand, RunnerExecutable};
use serde_json::{json, Value};
use std::sync::Arc;

#[cfg(test)]
mod tests;

#[derive(Debug)]
pub struct PsychoScriptLanguage {
    runner: RunnerExecutable,
}

impl PsychoScriptLanguage {
    pub fn with_runner(runner: RunnerExecutable) -> Self {
        Self { runner }
    }
}

impl GuestLanguage for PsychoScriptLanguage {
    fn identity(&self) -> Language {
        Language {
            id: "psychoscript",
            name: "PsychoScript",
            program_format: "javascript",
        }
    }

    fn runner_command(&self) -> Result<RunnerCommand, String> {
        Ok(RunnerCommand {
            executable: self.runner.clone(),
            args: vec![],
        })
    }

    fn durability(&self) -> DurabilitySupport {
        // Session declarations may be replaced across cells, including const.
        DurabilitySupport::Supported(CheckpointSpec {
            drop_binding_prefix: "let ",
            drop_binding_suffix: " = null",
        })
    }

    fn binding_key(&self, path: &[String]) -> String {
        path.join(".")
    }

    fn live_namespaces(&self) -> bool {
        // The runner retires every tool handle between cells, even if the
        // catalog is unchanged. Per-path incarnation numbers aren't needed.
        true
    }

    fn project(&self, metas: Vec<CapabilityMeta>) -> Arc<dyn BindingPlan> {
        let calls = metas.iter().map(Call::new).collect();
        Arc::new(Plan { metas, calls })
    }

    fn source_description(&self) -> &'static str {
        "Required for eval: PsychoScript JavaScript. Top-level bindings persist. End with an expression to return its value. Get fresh tools from cant() in each cell."
    }

    fn inputs_description(&self) -> &'static str {
        "Eval-only map of literal strings. Use inputs['key'] in JavaScript."
    }

    fn format_metadata(&self, value: &Value) -> String {
        value.to_string()
    }
}

struct Call {
    name: String,
    signature: String,
    kind: &'static str,
}

impl Call {
    fn new(meta: &CapabilityMeta) -> Self {
        let name = meta.public_name();
        // Keep exact wire keys, not positional hints or keyword aliases.
        let (kind, args) = match meta.call_shape() {
            CallShape::Single => ("value", "value".into()),
            CallShape::Spread => ("spread", "[...values]".into()),
            CallShape::Object { fields, .. } if fields.is_empty() => ("none", String::new()),
            CallShape::Object { mut fields, .. } => {
                fields.sort_by_key(|f| !f.required);
                let keys = fields
                    .into_iter()
                    .map(|f| {
                        if f.required {
                            f.name.to_owned()
                        } else {
                            format!("{}?", f.name)
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                ("object", format!("{{{keys}}}"))
            }
        };
        Self {
            signature: format!("cant().{name}({args})"),
            name,
            kind,
        }
    }
}

struct Plan {
    metas: Vec<CapabilityMeta>,
    calls: Vec<Call>,
}

impl Plan {
    fn entries(&self) -> impl Iterator<Item = (&CapabilityMeta, &Call)> {
        self.metas.iter().zip(&self.calls)
    }
}

impl BindingPlan for Plan {
    fn metas(&self) -> &[CapabilityMeta] {
        &self.metas
    }

    fn descriptors(&self) -> Value {
        self.entries()
            .map(|(meta, call)| {
                json!({
                    "path": meta.api_path,
                    "name": call.name,
                    "signature": call.signature,
                    "doc": meta.description,
                    "kind": call.kind,
                })
            })
            .collect()
    }

    fn discovery(&self) -> Vec<Binding<'_>> {
        self.entries()
            .map(|(meta, call)| Binding {
                meta,
                name: &call.name,
                language: "JavaScript",
                signature: call.signature.clone(),
            })
            .collect()
    }

    fn tool_description(&self) -> String {
        let mut text = String::from(
            "Persistent PsychoScript JavaScript REPL. Top-level declarations persist; the last expression is returned. \
             Read literal inputs with inputs['key']. Call cant() for fresh synchronous tools each cell; saved handles expire. \
             Pass one object with exact keys (? marks optional fields; use {} for defaults), one array for spread, one JSON value for (value), or no arguments for (). \
             Use op=search and op=describe with dotted names without cant().",
        );
        if self.calls.iter().any(|c| c.name == "files.read") {
            text.push_str(" Example: `cant().files.read({path: 'README.md', limit: 5}).text`.");
        }
        for call in &self.calls {
            if text.len() + call.signature.len() > 16 * 1024 {
                text.push_str("\nMore calls available via op=search.");
                break;
            }
            text.push_str("\n- ");
            text.push_str(&call.signature);
        }
        text
    }

    fn post_describe(&self, name: &str, mut value: Value) -> Value {
        if value["origin"] != "builtin"
            || value["kind"] != "binding"
            || value["initialized"] != true
            || value["provenance"] != "capability-catalog"
        {
            return value;
        }
        if let Some((meta, call)) = self.entries().find(|(_, c)| c.name == name) {
            value["capability"] = json!({
                "apiPath": call.name,
                "binding": call.name,
                "signature": call.signature,
                "description": meta.description,
                "parameters": meta.params_schema,
                "resultShape": format_result_shape(&meta.result_schema),
                "resultSchema": meta.result_schema,
                "provenance": "capability-catalog",
            });
        }
        value
    }
}
