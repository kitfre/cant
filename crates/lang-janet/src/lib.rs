//! Pure Rust projection shared by the host and the opt-in Janet worker.
//! Only the worker owns a VM, a live global environment and callable serials.

mod codec;
mod help;
mod plan;
#[cfg(test)]
mod tests;
mod vocabulary;

pub use cant_host::capability::semantic::{ArgumentError, Type};
pub use codec::{Arg, CheckedResult};
pub use help::error_hint;
pub use plan::{validate_snapshot, CheckedBinding};
pub use vocabulary::field_keyword;

use cant_host::capability::CapabilityMeta;
use cant_host::language::{
    Binding, BindingPlan, CheckpointSpec, DurabilitySupport, GuestLanguage, Language,
};
use cant_host::runner_process::{RunnerCommand, RunnerExecutable};
use serde_json::Value;
use std::{collections::HashMap, path::PathBuf, sync::Arc};

pub const JANET: Language = cant_host::config::GuestId::Janet.language();

pub struct JanetLanguage {
    executable: RunnerExecutable,
}

impl JanetLanguage {
    pub fn new(executable: PathBuf) -> Self {
        Self::with_runner(executable.into())
    }

    pub fn with_runner(executable: RunnerExecutable) -> Self {
        Self { executable }
    }
}

impl GuestLanguage for JanetLanguage {
    fn identity(&self) -> Language {
        JANET
    }

    fn runner_command(&self) -> Result<RunnerCommand, String> {
        Ok(RunnerCommand {
            executable: self.executable.clone(),
            args: vec![],
        })
    }

    fn durability(&self) -> DurabilitySupport {
        DurabilitySupport::Supported(CheckpointSpec::janet())
    }

    fn live_namespaces(&self) -> bool {
        true
    }

    fn binding_key(&self, path: &[String]) -> String {
        vocabulary::name(path)
    }

    fn raw_binding_key(&self, path: &[String]) -> String {
        path.join("/")
    }

    fn binding_root<'a>(&self, key: &'a str) -> &'a str {
        // In Janet the slash is part of the symbol, not a lookup.
        key
    }

    fn admits_path(&self, path: &[String]) -> bool {
        vocabulary::valid_path(path) && !vocabulary::reviewed(path)
    }

    fn project(&self, metas: Vec<CapabilityMeta>) -> Arc<dyn BindingPlan> {
        self.project_live(metas, &HashMap::new())
    }

    fn project_live(
        &self,
        metas: Vec<CapabilityMeta>,
        incarnations: &HashMap<Vec<String>, u64>,
    ) -> Arc<dyn BindingPlan> {
        let bindings = metas
            .iter()
            .map(|meta| {
                let incarnation = incarnations.get(&meta.api_path).copied().unwrap_or(0);
                plan::Descriptor::project(meta, incarnation).render()
            })
            .collect();
        Arc::new(Plan { metas, bindings })
    }

    fn source_description(&self) -> &'static str {
        help::SOURCE
    }

    fn inputs_description(&self) -> &'static str {
        help::INPUTS
    }

    fn format_metadata(&self, value: &Value) -> String {
        value.to_string()
    }
}

struct Plan {
    metas: Vec<CapabilityMeta>,
    bindings: Vec<CheckedBinding>,
}

impl BindingPlan for Plan {
    fn metas(&self) -> &[CapabilityMeta] {
        &self.metas
    }

    fn descriptors(&self) -> Value {
        Value::Array(
            self.bindings
                .iter()
                .map(|b| {
                    serde_json::to_value(&b.descriptor)
                        .expect("Janet descriptor is JSON-compatible")
                })
                .collect(),
        )
    }

    fn discovery(&self) -> Vec<Binding<'_>> {
        self.metas
            .iter()
            .zip(&self.bindings)
            .map(|(meta, b)| Binding {
                meta,
                name: b.name(),
                language: JANET.name,
                signature: b.signature().to_owned(),
            })
            .collect()
    }

    fn intent_map(&self) -> String {
        help::intent_map(&self.bindings)
    }

    fn tool_description(&self) -> String {
        help::overview(&self.bindings)
    }

    fn post_describe(&self, _: &str, value: Value) -> Value {
        // Only the VM can tell whether a name still belongs to this catalog.
        value
    }
}
