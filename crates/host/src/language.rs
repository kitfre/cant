//! Guest providers are injected at startup. Projection is per visible catalog,
//! not per lookup: names and signatures must reflect the same collision set
//! and argument encoders as the runner descriptors.
use crate::capability::CapabilityMeta;
use crate::config::GuestId;
use crate::runner_process::RunnerCommand;
use serde_json::Value;
use std::{collections::HashMap, sync::Arc};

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
}

impl GuestId {
    /// Spell a discovery name as a callable expression, without arguments.
    pub fn callable(self, binding: &str) -> String {
        match self {
            Self::Janet | Self::Monty | Self::Lua => binding.to_owned(),
            Self::PsychoScript => format!("cant().{binding}"),
        }
    }

    pub const fn language(self) -> Language {
        let (id, name, program_format) = match self {
            Self::Lua => ("lua", "Lua", "lua"),
            Self::Janet => ("janet", "Janet", "janet"),
            Self::Monty => ("monty", "Monty", "python"),
            Self::PsychoScript => ("psychoscript", "PsychoScript", "javascript"),
        };
        Language {
            id,
            name,
            program_format,
        }
    }
}

/// Shared code (mounted preludes and room functions) runs only in guests
/// with a host registry. Isolated workspaces require private checkpoints.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Execution {
    Shared(MountNames),
    Isolated,
    Unsupported,
}

/// Managed sessions can be hosted by a primary or require a mixed host and
/// a driver-bound launch. Legacy keys can name a worker preference instead.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Managed {
    Primary,
    MixedOnly,
    Unsupported,
}

impl Managed {
    pub(crate) fn accepts_key_driver(self, actual: &str, requested: &str) -> bool {
        match self {
            Self::Primary => true,
            Self::MixedOnly => actual == requested,
            Self::Unsupported => false,
        }
    }
}

/// Which proof exposes session-scoped providers and replies? A verified
/// room can see orchestration tools but never substitutes for a launch.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Exposure {
    SessionId,
    LaunchOnly,
    None,
}

impl Exposure {
    pub(crate) fn allows_session(self, managed: bool) -> bool {
        match self {
            Self::SessionId => true,
            Self::LaunchOnly => managed,
            Self::None => false,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum HostCalls {
    NamedAndPath,
    PathOnly,
    None,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Presentation {
    AtomicView,
    Display,
    Plain,
}

#[derive(Clone, Copy)]
pub(crate) struct Integration {
    pub managed: Managed,
    pub exposure: Exposure,
    pub calls: HostCalls,
    pub execution: Execution,
    pub presentation: Presentation,
    syntax: PromptSyntax,
}

impl Language {
    pub(crate) fn guest(self) -> Option<GuestId> {
        self.id.parse().ok()
    }

    pub(crate) fn integration(self) -> Integration {
        match self.guest() {
            Some(GuestId::Janet) => Integration {
                managed: Managed::Primary,
                exposure: Exposure::SessionId,
                calls: HostCalls::NamedAndPath,
                execution: Execution::Shared(MountNames::Exact),
                presentation: Presentation::AtomicView,
                syntax: PromptSyntax::Janet,
            },
            Some(GuestId::Lua) => Integration {
                managed: Managed::Primary,
                exposure: Exposure::LaunchOnly,
                calls: HostCalls::PathOnly,
                execution: Execution::Shared(MountNames::Qualified),
                presentation: Presentation::Plain,
                syntax: PromptSyntax::Lua,
            },
            Some(GuestId::Monty) => Integration {
                managed: Managed::Primary,
                exposure: Exposure::SessionId,
                calls: HostCalls::NamedAndPath,
                execution: Execution::Shared(MountNames::Qualified),
                presentation: Presentation::Display,
                syntax: PromptSyntax::Monty,
            },
            Some(GuestId::PsychoScript) => Integration {
                managed: Managed::MixedOnly,
                exposure: Exposure::LaunchOnly,
                calls: HostCalls::PathOnly,
                execution: Execution::Isolated,
                presentation: Presentation::Plain,
                syntax: PromptSyntax::PsychoScript,
            },
            None => Integration {
                managed: Managed::Unsupported,
                exposure: Exposure::None,
                calls: HostCalls::None,
                execution: Execution::Unsupported,
                presentation: Presentation::Plain,
                syntax: PromptSyntax::Neutral,
            },
        }
    }

    pub(crate) fn check_managed_driver(self, driver: &str) -> Result<(), String> {
        if self.id == NATIVE.id && matches!(driver, "pi" | "agy" | "codex") {
            return Ok(());
        }
        let codex = match self.integration().managed {
            Managed::Primary => self.guest() == Some(GuestId::Lua),
            Managed::MixedOnly => true,
            Managed::Unsupported => {
                return Err(format!("{} does not support managed sessions.", self.name))
            }
        };
        if matches!(driver, "pi" | "agy") || (codex && driver == "codex") {
            return Ok(());
        }
        let expected = if codex {
            "Pi, agy or codex"
        } else {
            "Pi or agy"
        };
        Err(format!(
            "Managed {} sessions require the {expected} driver",
            self.name
        ))
    }

    pub(crate) fn supports_display(self) -> bool {
        self.integration().presentation == Presentation::Display
            && self.program_format == GuestId::Monty.language().program_format
    }

    pub(crate) fn mounts(self) -> Option<MountNames> {
        match self.integration().execution {
            Execution::Shared(names) => Some(names),
            Execution::Isolated | Execution::Unsupported => None,
        }
    }

    pub(crate) fn require_mounts(self) -> Result<MountNames, String> {
        self.mounts()
            .ok_or_else(|| format!("{} does not support mounted preludes.", self.name))
    }

    /// Export spelling, not permission to install mounts.
    pub fn mount_names(self) -> MountNames {
        self.mounts().unwrap_or(MountNames::Exact)
    }

    pub(crate) fn prompt_syntax(self) -> PromptSyntax {
        if self.id == NATIVE.id {
            PromptSyntax::Native
        } else {
            self.integration().syntax
        }
    }

    pub(crate) fn launch_help(self) -> Option<(&'static str, &'static str)> {
        match self.prompt_syntax() {
            PromptSyntax::Janet => Some((":channel", r#"Use "pi" or "agy"."#)),
            PromptSyntax::PsychoScript => Some((
                "channel",
                r#"Use "pi" or "agy"; "codex" requires a PsychoScript destination room."#,
            )),
            PromptSyntax::Lua => Some(("channel", r#"Use "pi", "agy" or "codex"."#)),
            PromptSyntax::Monty | PromptSyntax::Native | PromptSyntax::Neutral => None,
        }
    }

    pub(crate) fn repl_guidance(self) -> String {
        let syntax = self.prompt_syntax();
        let (read, list) = syntax.skill_calls();
        if syntax == PromptSyntax::Native {
            return format!("- Native mode: use your harness coding tools; no Cant REPL. Use `cant_channels` for messages, `cant_room` for shared state, `cant_ctx` for context, and {list} / {read} for skills.");
        }
        if syntax == PromptSyntax::PsychoScript {
            return format!(
                "- Active REPL: PsychoScript (JavaScript). Use op=search and op=describe for enabled calls. \
                 Get fresh tools from `cant()` in each cell, including inside helpers; saved handles expire.\n\
                 - For scoped skills, use {list} and {read}. For explicitly enabled package skills, read the supplied SKILL.md and its references with `cant().files.read({{path}}).text`. \
                 If `cant-repl` is enabled, follow only its PsychoScript guide. Never bypass a disabled, conflicting or unavailable skill."
            );
        }
        if syntax == PromptSyntax::Lua {
            return format!("- Active REPL: Lua 5.4. Use op=search and op=describe. Call files.read{{path=\"README.md\"}}; look up tools anew inside functions. For skills use {list} and {read}. Follow only the Lua guide when enabled.");
        }
        if syntax == PromptSyntax::Monty {
            return format!(
                "- Active REPL: Monty (Python). Use op=\"search\" and op=\"describe\" for enabled calls.\n\
                 - For scoped skills, use {list} and {read}. For explicitly enabled package skills, read the supplied SKILL.md and its references with `files.read(\"<absolute-path>\")[\"text\"]`. \
                 If `cant-repl` is enabled, follow only its Monty guide. Never bypass a disabled, conflicting or unavailable skill."
            );
        }
        format!(
            "- Active REPL: Janet. Inspect enabled calls with `(doc skills/read)` or `(doc \"skills/\")`.\n\
             - For scoped skills, use {list} and {read}. \
             For an explicitly enabled package skill, read its supplied SKILL.md router and adjacent references with `(get (files/read \"<absolute-path>\") :text)`. Never use files to bypass a disabled, conflicting or unavailable skill."
        )
    }

    pub(crate) fn room_repl_guidance(self) -> String {
        let syntax = self.prompt_syntax();
        let room_tools = match syntax {
            PromptSyntax::PsychoScript => return format!(
                "- Shared Room Env: use `cant().room.list({{}})`, `cant().room.get`, `cant().room.set` and `cant().room.watch`. Recheck stale reads before acting.\n{}",
                self.repl_guidance()
            ),
            PromptSyntax::Lua => "room.set, room.get and room.watch with wire-key tables",
            PromptSyntax::Monty => "`room.set`, `room.set_fn`, `room.get` and `room.watch`",
            PromptSyntax::Janet => return format!(
                "- Shared Room Env: see `(doc \"room/\")`. Use `(room/list)`, `room/get`, `room/watch`, `room/put` and `room/publish-fn` (`:based-on` for guarded writes). \
                 Recheck peer handoffs against current status; `[room-env ...]` deltas flag `! stale-read:`. `#t`/`#f` are display notation; write `true`/`false` in Janet.\n\
                 {} If `cant-repl` is enabled, use only its Janet guide.",
                self.repl_guidance()
            ),
            PromptSyntax::Native => return format!("{}\n- Shared Room Env: `cant_room` actions list, get, set and watch. Pass basedOn for guarded writes and recheck stale reads.", self.repl_guidance()),
            PromptSyntax::Neutral => "the room environment capabilities",
        };
        format!(
            "- Shared Room Env: use {room_tools}. Updates arrive automatically as `[room-env ...]` deltas with `! stale-read:` warnings.\n\
             - Active REPL: {name}. If enabled, read `cant-repl` (`references/{id}/index.md`, `references/{id}/room-env.md`, `references/{id}/channels.md`).",
            name = self.name,
            id = self.id,
        )
    }

    pub(crate) fn recovery_guidance(self) -> String {
        let (frame, log) = match self.prompt_syntax() {
            PromptSyntax::Lua => ("ctx.frame{id=...}", "ctx.log{}"),
            PromptSyntax::Monty => ("ctx.frame(frame_id)", "ctx.log()"),
            PromptSyntax::Janet => ("(ctx/frame \"<id>\")", "(ctx/log)"),
            PromptSyntax::PsychoScript => {
                ("cant().ctx.frame({id: \"<id>\"})", "cant().ctx.log({})")
            }
            PromptSyntax::Native => return "Use native harness tools, not earlier REPL instructions. Do not replay prior calls. Use `cant_ctx` with action log or frame (id) to recover context; checkpoint to save it.".into(),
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
    Monty,
    Janet,
    PsychoScript,
    Lua,
    Native,
    Neutral,
}

impl PromptSyntax {
    pub(crate) fn room_list(self) -> &'static str {
        match self {
            Self::Janet => "`(room/list)`",
            Self::Monty | Self::Lua => "`room.list()`",
            Self::PsychoScript => "`cant().room.list({})`",
            Self::Native => "`cant_room` (action: list)",
            Self::Neutral => "the room binding list",
        }
    }

    pub(crate) fn channel_send(self) -> &'static str {
        match self {
            Self::Janet => "channels/send",
            Self::Monty | Self::Lua => "channels.send",
            Self::PsychoScript => "cant().channels.send",
            Self::Native => "cant_channels (action: send)",
            Self::Neutral => "channel messaging",
        }
    }

    pub(crate) fn skill_calls(self) -> (&'static str, &'static str) {
        match self {
            Self::Lua => ("skills.read{name=\"<name>\"}.markdown", "skills.list{}"),
            Self::Monty => ("`skills.read(\"<name>\")`", "`skills.list()`"),
            Self::Janet => (
                "`(get (skills/read \"<name>\") :markdown)`",
                "`(skills/list)`",
            ),
            Self::PsychoScript => (
                "`cant().skills.read({name: \"<name>\"}).markdown`",
                "`cant().skills.list()`",
            ),
            Self::Native => (
                r#"`cant_skills` (action: "read", name: "<name>")"#,
                r#"`cant_skills` (action: "list")"#,
            ),
            Self::Neutral => ("the skill reader", "the skill list"),
        }
    }
}

/// Default for standalone host clients. A REPL takes this identity from
/// its provider instead, including when it reopens a persisted session.
pub const JANET: Language = GuestId::Janet.language();

/// Presentation metadata only: no GuestId, provider, host calls or execution.
pub(crate) const NATIVE: Language = Language {
    id: "native",
    name: "native",
    program_format: "",
};

/// Backend-specific checkpoint presentation and recovery hints for a durable guest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointSpec {
    /// Prefix placed before the binding name in recovery drop hints.
    pub drop_binding_prefix: &'static str,
    /// Suffix placed after the binding name in recovery drop hints.
    pub drop_binding_suffix: &'static str,
}

impl CheckpointSpec {
    pub fn janet() -> Self {
        Self {
            drop_binding_prefix: "(def ",
            drop_binding_suffix: " nil)",
        }
    }

    pub fn monty() -> Self {
        // Monty 1.7 does not implement Python's `del` statement; rebinding to `None` frees the value.
        Self {
            drop_binding_prefix: "",
            drop_binding_suffix: " = None",
        }
    }

    pub fn format_drop_hint(&self, binding: &str) -> String {
        format!(
            "{}{binding}{}",
            self.drop_binding_prefix, self.drop_binding_suffix
        )
    }
}

/// Whether a guest language supports authenticated persistent checkpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurabilitySupport {
    Ephemeral,
    Supported(CheckpointSpec),
}

pub trait GuestLanguage: Send + Sync {
    fn identity(&self) -> Language;
    fn runner_command(&self) -> Result<RunnerCommand, String>;
    /// Paths that would compete for the same native name must have equal keys.
    fn binding_key(&self, path: &[String]) -> String;
    fn project(&self, metas: Vec<CapabilityMeta>) -> Arc<dyn BindingPlan>;
    /// Whether this guest language supports persistent checkpoints.
    fn durability(&self) -> DurabilitySupport {
        DurabilitySupport::Ephemeral
    }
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
    /// Optional one-line guide to the calls admitted in this workspace.
    fn intent_map(&self) -> String {
        String::new()
    }
    fn tool_description(&self) -> String;
    fn post_describe(&self, name: &str, value: Value) -> Value;
}

#[cfg(test)]
pub(crate) const TEST_JANET: Language = JANET;

#[cfg(test)]
pub(crate) const TEST_PSYCHOSCRIPT: Language = GuestId::PsychoScript.language();

#[cfg(test)]
pub(crate) const TEST_MONTY: Language = GuestId::Monty.language();

#[cfg(test)]
pub(crate) struct StubLang;

#[cfg(test)]
pub(crate) struct StubMontyLang;

#[cfg(test)]
impl GuestLanguage for StubMontyLang {
    fn identity(&self) -> Language {
        TEST_MONTY
    }
    fn runner_command(&self) -> Result<RunnerCommand, String> {
        Err("stub".into())
    }
    fn binding_key(&self, path: &[String]) -> String {
        path.join(".")
    }
    fn project(&self, metas: Vec<CapabilityMeta>) -> Arc<dyn BindingPlan> {
        StubLang.project(metas)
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
impl StubLang {
    pub(crate) fn empty_plan() -> Arc<dyn BindingPlan> {
        Self.project(vec![])
    }
}

#[cfg(test)]
impl GuestLanguage for StubLang {
    fn identity(&self) -> Language {
        TEST_JANET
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
