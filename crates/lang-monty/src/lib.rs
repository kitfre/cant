//! Python surface for Cant's Monty runner. No interpreter in the host.

mod binding;
#[cfg(test)]
mod tests;
pub use binding::{
    identifier, sdk_path, validate_sdk_paths, Call, MontyBinding, Parameter, BUILTINS,
};
pub use cant_host::capability::semantic::{
    ArgumentError, Bounds, ErrorKind, Id, RecordField, Type,
};

use cant_host::capability::{format_result_shape, CapabilityMeta};
use cant_host::language::{Binding, BindingPlan, GuestLanguage, Language, MountPolicy};
use cant_host::runner_process::RunnerCommand;
use serde_json::{json, Value};
use std::sync::Arc;

#[derive(Debug, Default)]
pub struct MontyLanguage;

impl GuestLanguage for MontyLanguage {
    fn identity(&self) -> Language {
        Language {
            id: "monty",
            name: "Monty",
            program_format: "python",
            mounts: MountPolicy::Frozen,
        }
    }

    fn runner_command(&self) -> Result<RunnerCommand, String> {
        let executable = match std::env::var_os("CANT_MONTY_RUNNER").filter(|s| !s.is_empty()) {
            Some(path) => path.into(),
            None => {
                let path = std::env::current_exe()
                    .map_err(|e| format!("Cannot locate cant executable: {e}"))?
                    .with_file_name(format!("cant-monty-runner{}", std::env::consts::EXE_SUFFIX));
                if !path.is_file() {
                    return Err(format!(
                        "Monty runner not found at {}. Reinstall Cant or set CANT_MONTY_RUNNER.",
                        path.display()
                    ));
                }
                path
            }
        };
        Ok(RunnerCommand {
            executable,
            args: vec![],
        })
    }

    fn binding_key(&self, path: &[String]) -> String {
        binding::name(path)
    }

    fn project(&self, metas: Vec<CapabilityMeta>) -> Arc<dyn BindingPlan> {
        let bindings = binding::project(&metas);
        Arc::new(MontyPlan { metas, bindings })
    }

    fn source_description(&self) -> &'static str {
        "Required for eval: Monty code (Python subset). End with an expression to return its value."
    }

    fn inputs_description(&self) -> &'static str {
        "Eval-only map of literal strings. Use input_text('key') in Python to read prompts, edits or multi-line text without escaping."
    }

    fn format_metadata(&self, value: &Value) -> String {
        match value {
            Value::Null => "None".into(),
            Value::Bool(true) => "True".into(),
            Value::Bool(false) => "False".into(),
            Value::Object(map) => {
                let entries = map
                    .iter()
                    .map(|(k, v)| format!("{}: {}", json!(k), self.format_metadata(v)))
                    .collect::<Vec<_>>();
                format!("{{{}}}", entries.join(", "))
            }
            Value::Array(values) => {
                let items = values
                    .iter()
                    .map(|v| self.format_metadata(v))
                    .collect::<Vec<_>>();
                format!("[{}]", items.join(", "))
            }
            _ => value.to_string(),
        }
    }
}

struct MontyPlan {
    metas: Vec<CapabilityMeta>,
    bindings: Vec<MontyBinding>,
}

impl BindingPlan for MontyPlan {
    fn metas(&self) -> &[CapabilityMeta] {
        &self.metas
    }

    fn descriptors(&self) -> Value {
        serde_json::to_value(&self.bindings).expect("MontyBinding is JSON-compatible")
    }

    fn discovery(&self) -> Vec<Binding<'_>> {
        self.metas
            .iter()
            .zip(&self.bindings)
            .map(|(meta, b)| Binding {
                meta,
                name: &b.name,
                language: "Python",
                signature: b.signature.clone(),
            })
            .collect()
    }

    fn tool_description(&self) -> String {
        let mut signatures = self
            .bindings
            .iter()
            .filter(|b| b.path.first().is_none_or(|s| s != "mcp"))
            .map(|b| b.signature.as_str())
            .collect::<Vec<_>>();
        signatures.sort_unstable();
        let mut text = String::from(
            "Persistent local Monty REPL (Python subset). Operations: eval, inspect, search, describe, history, reset, close. \
            For eval put Python in code; read literal inputs with input_text('key'). Assign variables to reuse them across evaluations. The last expression is returned. \
            Recent bounded results: result(id) by submission ID, last_result(), results() for inventory.\n\n\
            Call native functions directly. After * use keyword arguments; =... marks optional arguments (omit to use host defaults). Python keywords take a trailing underscore. Result dictionary keys retain their original JSON spelling. Use op=describe with a function name for details."
        );
        if self
            .bindings
            .iter()
            .any(|b| b.path == ["capabilities", "search"])
        {
            text.push_str(" Discover calls with capabilities_search().");
        }
        for sig in signatures {
            text.push_str("\n- ");
            text.push_str(sig);
        }
        text
    }

    fn post_describe(&self, name: &str, mut value: Value) -> Value {
        if value["origin"] == "builtin"
            && value["kind"] == "binding"
            && value["initialized"] == true
            && value["provenance"] == "capability-catalog"
        {
            if let Some((meta, binding)) = self
                .metas
                .iter()
                .zip(&self.bindings)
                .find(|(_, b)| b.name == name)
            {
                value["capability"] = json!({
                    "apiPath": meta.public_name(),
                    "binding": name,
                    "signature": binding.signature,
                    "description": meta.description,
                    "parameters": meta.params_schema,
                    "resultShape": format_result_shape(&meta.result_schema),
                    "resultSchema": meta.result_schema,
                    "provenance": "capability-catalog",
                });
            }
        }
        value
    }
}
