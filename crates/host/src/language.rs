//! One guest provider injected at startup. Projection is per visible catalog,
//! not per lookup: names and signatures must reflect the same collision set
//! and argument encoders as the runner descriptors.
use crate::capability::CapabilityMeta;
use crate::runner_process::RunnerCommand;
use serde_json::Value;
use std::sync::Arc;

/// How the provider handles a changed prelude snapshot within one generation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum MountPolicy {
    /// The runner transactionally replaces definitions before executing.
    Live,
    /// Stop before submission and require a fresh VM.
    Frozen,
}

#[derive(Clone, Copy)]
pub struct Language {
    pub id: &'static str,
    pub name: &'static str,
    pub program_format: &'static str,
    pub mounts: MountPolicy,
}

impl Language {
    pub(crate) fn channel_send(self) -> &'static str {
        if self.id == STEEL.id {
            "channels/send"
        } else {
            "channels_send"
        }
    }
}

/// Default for standalone host clients. A REPL takes this identity from
/// its provider instead, including when it reopens a persisted session.
pub const STEEL: Language = Language {
    id: cant_protocol::daemon::STEEL,
    name: "Steel",
    program_format: "scheme",
    mounts: MountPolicy::Live,
};

pub trait GuestLanguage: Send + Sync {
    fn identity(&self) -> Language;
    fn runner_command(&self) -> Result<RunnerCommand, String>;
    /// Paths that would compete for the same native name must have equal keys.
    fn binding_key(&self, path: &[String]) -> String;
    fn project(&self, metas: Vec<CapabilityMeta>) -> Arc<dyn BindingPlan>;
    fn source_description(&self) -> &'static str;
    fn inputs_description(&self) -> &'static str;
    fn format_metadata(&self, value: &Value) -> String;
}

pub struct Binding<'a> {
    pub meta: &'a CapabilityMeta,
    pub language: &'static str,
    pub name: &'a str,
    pub signature: String,
}

pub trait BindingPlan: Send + Sync {
    fn metas(&self) -> &[CapabilityMeta];
    fn descriptors(&self) -> Value;
    fn discovery(&self) -> Vec<Binding<'_>>;
    fn tool_description(&self) -> String;
    fn post_describe(&self, name: &str, value: Value) -> Value;
}

#[cfg(test)]
pub(crate) const TEST_MONTY: Language = Language {
    id: "monty",
    name: "Monty",
    program_format: "python",
    mounts: MountPolicy::Frozen,
};

#[cfg(test)]
pub(crate) struct StubLang;

#[cfg(test)]
impl StubLang {
    pub(crate) fn empty_plan() -> Arc<dyn BindingPlan> {
        Self.project(vec![])
    }
}

#[cfg(test)]
impl GuestLanguage for StubLang {
    fn identity(&self) -> Language {
        STEEL
    }
    fn runner_command(&self) -> Result<RunnerCommand, String> {
        Err("stub".into())
    }
    fn binding_key(&self, path: &[String]) -> String {
        path.join("/")
    }
    fn project(&self, metas: Vec<CapabilityMeta>) -> Arc<dyn BindingPlan> {
        let names = metas
            .iter()
            .map(|m| self.binding_key(&m.api_path))
            .collect();
        Arc::new(StubBindings { metas, names })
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
}

#[cfg(test)]
struct StubBindings {
    metas: Vec<CapabilityMeta>,
    names: Vec<String>,
}

#[cfg(test)]
impl BindingPlan for StubBindings {
    fn metas(&self) -> &[CapabilityMeta] {
        &self.metas
    }
    fn descriptors(&self) -> Value {
        Value::Array(vec![])
    }
    fn discovery(&self) -> Vec<Binding<'_>> {
        self.metas
            .iter()
            .zip(&self.names)
            .map(|(meta, name)| Binding {
                meta,
                name,
                signature: format!("({name})"),
                language: "Stub",
            })
            .collect()
    }
    fn tool_description(&self) -> String {
        "stub repl".into()
    }
    fn post_describe(&self, _: &str, value: Value) -> Value {
        value
    }
}
