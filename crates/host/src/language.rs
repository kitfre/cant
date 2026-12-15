//! Steel runner and binding provider, injected by the CLI to keep the host independent of lang-steel.

use crate::capability::CapabilityMeta;
use crate::runner_process::RunnerCommand;
use serde_json::Value;

pub trait GuestLanguage: Send + Sync {
    fn runner_command(&self) -> Result<RunnerCommand, String>;
    fn project_bindings(&self, metas: &[CapabilityMeta]) -> Value;
    /// Paths that would compete for the same native name must have equal keys.
    fn binding_key(&self, path: &[String]) -> String {
        path.join("/")
    }
    fn binding_name(&self, metas: &[CapabilityMeta], meta: &CapabilityMeta) -> String;
    fn signature(&self, metas: &[CapabilityMeta], meta: &CapabilityMeta) -> String;
    fn tool_description(&self, metas: &[CapabilityMeta]) -> String;
    fn source_description(&self) -> &'static str;
    fn inputs_description(&self) -> &'static str;
    fn format_metadata(&self, value: &Value) -> String;
    fn post_describe(&self, name: &str, value: Value, metas: &[CapabilityMeta]) -> Value;
}

#[cfg(test)]
pub(crate) struct StubLang;

#[cfg(test)]
impl GuestLanguage for StubLang {
    fn runner_command(&self) -> Result<RunnerCommand, String> {
        Err("stub".into())
    }
    fn project_bindings(&self, _: &[CapabilityMeta]) -> Value {
        Value::Array(vec![])
    }
    fn binding_name(&self, _: &[CapabilityMeta], meta: &CapabilityMeta) -> String {
        meta.api_path.join("/")
    }
    fn signature(&self, metas: &[CapabilityMeta], meta: &CapabilityMeta) -> String {
        format!("({})", self.binding_name(metas, meta))
    }
    fn tool_description(&self, _: &[CapabilityMeta]) -> String {
        "stub repl".into()
    }
    fn source_description(&self) -> &'static str {
        "code"
    }
    fn inputs_description(&self) -> &'static str {
        "inputs"
    }
    fn format_metadata(&self, value: &Value) -> String {
        value.to_string()
    }
    fn post_describe(&self, _: &str, value: Value, _: &[CapabilityMeta]) -> Value {
        value
    }
}
