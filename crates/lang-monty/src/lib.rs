//! Python surface for Cant's Monty runner. No interpreter in the host.

mod binding;
pub mod sdk;
mod surface;
#[cfg(test)]
mod tests;
pub use binding::{
    identifier, sdk_path, validate_sdk_paths, Call, MontyBinding, Parameter, BUILTINS,
};
pub use cant_host::capability::semantic::{
    ArgumentError, Bounds, ErrorKind, Id, RecordField, Type,
};

use cant_host::capability::CapabilityMeta;
use cant_host::language::{
    Binding, BindingPlan, CheckpointSpec, DurabilitySupport, GuestLanguage, Language,
};
use cant_host::runner_process::{RunnerCommand, RunnerExecutable};
use serde_json::{json, Value};
use std::{collections::HashMap, path::PathBuf, sync::Arc};

pub const MONTY: Language = Language {
    id: "monty",
    name: "Monty",
    program_format: "python",
};

#[derive(Debug, Default)]
pub struct MontyLanguage {
    executable: Option<RunnerExecutable>,
}

impl MontyLanguage {
    pub fn new(executable: PathBuf) -> Self {
        Self::with_runner(executable.into())
    }

    pub fn with_runner(executable: RunnerExecutable) -> Self {
        Self {
            executable: Some(executable),
        }
    }
}

impl GuestLanguage for MontyLanguage {
    fn identity(&self) -> Language {
        MONTY
    }

    fn runner_command(&self) -> Result<RunnerCommand, String> {
        if let Some(executable) = &self.executable {
            return Ok(RunnerCommand {
                executable: executable.clone(),
                args: vec![],
            });
        }
        let executable = match std::env::var_os("CANT_MONTY_RUNNER").filter(|s| !s.is_empty()) {
            Some(path) => PathBuf::from(path),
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
            executable: executable.into(),
            args: vec![],
        })
    }

    fn durability(&self) -> DurabilitySupport {
        DurabilitySupport::Supported(CheckpointSpec::monty())
    }

    fn binding_key(&self, path: &[String]) -> String {
        sdk_path(path).join(".")
    }

    fn raw_binding_key(&self, path: &[String]) -> String {
        binding::raw_path(path).join(".")
    }

    fn live_namespaces(&self) -> bool {
        true
    }

    fn admits_path(&self, path: &[String]) -> bool {
        binding::admitted(path)
    }

    fn project(&self, metas: Vec<CapabilityMeta>) -> Arc<dyn BindingPlan> {
        self.project_live(metas, &HashMap::new())
    }

    fn project_live(
        &self,
        metas: Vec<CapabilityMeta>,
        incarnations: &HashMap<Vec<String>, u64>,
    ) -> Arc<dyn BindingPlan> {
        let mut bindings = binding::project(&metas);
        for b in &mut bindings {
            b.incarnation = incarnations.get(&b.path).copied().unwrap_or(0);
        }
        Arc::new(MontyPlan { metas, bindings })
    }

    fn source_description(&self) -> &'static str {
        "Required for eval: Monty code (Python subset). End with an expression to return its value. Enabled SDK namespaces are prebound or importable from cant. Search and describe dotted names."
    }

    fn inputs_description(&self) -> &'static str {
        "Eval-only map of literal strings. Read inputs['key'] in Python to avoid escaping multi-line text."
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
        surface::tool_description(&self.bindings)
    }

    fn post_describe(&self, name: &str, value: Value) -> Value {
        surface::post_describe(&self.metas, &self.bindings, name, value)
    }
}
