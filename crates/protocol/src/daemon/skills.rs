//! Scoped workbench skill registration and catalog wire types.

use serde::{Deserialize, Serialize};

/// Explicit registration and override targets. Workbench skills come from SessionStart or live adapters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SkillScope {
    Workspace(String),
    Room(String),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SkillOrigin {
    Room,
    Workspace,
    Workbench,
    SharedGlobal,
    SharedRepo,
    HarnessLocal { driver: String },
}

impl SkillOrigin {
    pub fn default_enabled(&self) -> bool {
        !matches!(self, Self::HarnessLocal { .. })
    }

    pub fn label(&self) -> String {
        match self {
            Self::Room => "room".into(),
            Self::Workspace => "workspace".into(),
            Self::Workbench => "workbench".into(),
            Self::SharedGlobal => "shared_global".into(),
            Self::SharedRepo => "shared_repo".into(),
            Self::HarnessLocal { driver } => format!("harness_local:{driver}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SkillDeliveryMode {
    /// Explicitly staged by Cant via validated snapshot (e.g. Pi `--skill`).
    StagedExact,
    /// Expected native auto-discovery by that harness (not verified against driver config).
    NativeAssumed,
    /// Advertised in `[room skills]` launch index and readable via `(skills/read)`.
    BridgedIndex,
    /// Disabled or conflicting in Cant, but harness may still auto-load its own dir;
    /// marked disabled in launch prompt.
    PromptSuppressed,
    /// Excluded from this driver (e.g. not bridged or suppressed via Pi `--no-skills`).
    Disabled,
    /// Harness-local skill belonging to another driver and not opted in.
    Inactive,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DriverSkillDelivery {
    pub driver: String,
    pub mode: SkillDeliveryMode,
}

/// Maximum byte length of a single skill document (`SKILL.md`).
pub const MAX_SKILL_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum SkillRequest {
    Add {
        scope: SkillScope,
        markdown: String,
    },
    Remove {
        scope: SkillScope,
        name: String,
    },
    List {
        scope: SkillScope,
        cwd: String,
    },
    /// Read a single skill document on demand without leaking bodies into `SkillCatalogEntry`.
    Read {
        scope: SkillScope,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        digest: Option<String>,
    },
    SetEnabled {
        scope: SkillScope,
        name: String,
        #[serde(default)]
        enabled: Option<bool>,
    },
}

/// One row per distinct document, including withheld conflicts. Never its body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SkillCatalogEntry {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub digest: String,
    pub origin: SkillOrigin,
    /// All origins sharing this exact document, including the primary origin.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub all_origins: Vec<SkillOrigin>,
    pub sources: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    pub conflict: bool,
    pub default_enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_override: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_override: Option<bool>,
    pub effective_enabled: bool,
    pub delivery: Vec<DriverSkillDelivery>,
}
