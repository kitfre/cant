//! One guest provider injected at startup. Projection is per visible catalog,
//! not per lookup: names and signatures must reflect the same collision set
//! and argument encoders as the runner descriptors.
use crate::capability::CapabilityMeta;
use crate::runner_process::RunnerCommand;
use serde_json::Value;
use std::{collections::HashMap, sync::Arc};

/// How the provider handles a changed prelude snapshot within one generation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum MountPolicy {
    /// The runner transactionally replaces definitions before executing.
    Live,
    /// Stop before submission and require a fresh VM.
    Frozen,
}

/// A fresh VM must be able to reserve every mounted global in its ledger.
pub(crate) const MAX_MOUNT_GLOBALS: usize = 4096;

/// Global slots owned by a mounted export. A qualified `demo.panel.draw`
/// occupies both `demo` and the prebound `panel`; `demo.draw` only `demo`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum MountNames {
    Exact,
    Qualified,
}

impl MountNames {
    /// Check the public shape before trusting a stored or unchanged mount.
    /// The runner additionally checks language keywords, globals and definitions.
    pub fn valid_export(self, name: &str) -> bool {
        if self == Self::Exact {
            return true;
        }
        name.len() <= 128
            && !name.contains("__")
            && matches!(name.split('.').count(), 2 | 3)
            && name.split('.').all(|part| {
                part.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
                    && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            })
    }

    pub fn globals(self, export: &str) -> impl Iterator<Item = &str> {
        let (root, child) = match (self, export.split_once('.')) {
            (Self::Qualified, Some((root, tail))) => {
                (root, tail.split_once('.').map(|(name, _)| name))
            }
            _ => (export, None),
        };
        std::iter::once(root).chain(child)
    }
}

#[derive(Clone, Copy)]
pub struct Language {
    pub id: &'static str,
    pub name: &'static str,
    pub program_format: &'static str,
    pub mounts: MountPolicy,
}

impl Language {
    pub fn mount_names(self) -> MountNames {
        if self.id == "monty" {
            MountNames::Qualified
        } else {
            MountNames::Exact
        }
    }

    pub(crate) fn prompt_syntax(self) -> PromptSyntax {
        match self.id {
            cant_protocol::daemon::STEEL => PromptSyntax::Steel,
            "monty" => PromptSyntax::Monty,
            "janet" => PromptSyntax::Janet,
            _ => PromptSyntax::Neutral,
        }
    }

    pub(crate) fn recovery_guidance(self) -> String {
        let (frame, log) = match self.prompt_syntax() {
            PromptSyntax::Steel => ("(ctx/frame id)", "(ctx/log)"),
            PromptSyntax::Monty => ("ctx.frame(frame_id)", "ctx.log()"),
            PromptSyntax::Janet => ("(ctx/frame \"<id>\")", "(ctx/log)"),
            PromptSyntax::Neutral => ("the frame reader", "the context log"),
        };
        format!(
            "Current `repl` syntax ({}) supersedes earlier REPL instructions. \
             Do not replay prior calls. If enabled, read a frame by ID with `{frame}` or browse with `{log}`.",
            self.program_format,
        )
    }
}

/// Host-authored examples follow the injected provider, never the session driver
/// or the guest that produced an earlier turn.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PromptSyntax {
    Steel,
    Monty,
    Janet,
    Neutral,
}

impl PromptSyntax {
    pub(crate) fn channel_send(self) -> &'static str {
        match self {
            Self::Steel | Self::Janet => "channels/send",
            Self::Monty => "channels.send",
            Self::Neutral => "channel messaging",
        }
    }

    pub(crate) fn skill_calls(self) -> (&'static str, &'static str) {
        match self {
            Self::Steel => ("`(skills/read \"<name>\")`", "`(skills/list)`"),
            Self::Monty => ("`skills.read(\"<name>\")`", "`skills.list()`"),
            Self::Janet => (
                "`(get (skills/read \"<name>\") :markdown)`",
                "`(skills/list)`",
            ),
            Self::Neutral => ("the skill reader", "the skill list"),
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
    /// Opt in only if the runner can retire old callables and reissue namespaces.
    fn live_namespaces(&self) -> bool {
        false
    }
    /// Mounts export globals, not leaves of a generated namespace.
    fn binding_root<'a>(&self, key: &'a str) -> &'a str {
        if self.live_namespaces() {
            key.split_once('.').map_or(key, |(root, _)| root)
        } else {
            key
        }
    }
    /// Check dynamic paths before they can occupy a generation slot.
    fn admits_path(&self, _path: &[String]) -> bool {
        true
    }
    /// Reserve displaced builtin spellings as well as their published names.
    fn raw_binding_key(&self, path: &[String]) -> String {
        self.binding_key(path)
    }
    fn project_live(
        &self,
        metas: Vec<CapabilityMeta>,
        _incarnations: &HashMap<Vec<String>, u64>,
    ) -> Arc<dyn BindingPlan> {
        self.project(metas)
    }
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
pub(crate) const TEST_JANET: Language = Language {
    id: "janet",
    name: "Janet",
    program_format: "janet",
    mounts: MountPolicy::Frozen,
};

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
