//! Optional user configuration (`~/.config/cant/config.json` or `$CANT_CONFIG`).

use cant_protocol::daemon::AgentProfile;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CantConfig {
    /// Capability namespaces disabled by default (e.g., `["web"]`).
    #[serde(default)]
    pub disabled_namespaces: Vec<String>,
    /// Default worker driver for `delegate/*` and `agents/*` (default: `"agy"`).
    #[serde(default)]
    pub worker_driver: Option<String>,
    /// Optional default model passed to the worker driver.
    #[serde(default)]
    pub worker_model: Option<String>,
    /// Enable strict mode in PreToolUse hooks (blocks direct file/shell tools in favor of cant repl).
    #[serde(default)]
    pub strict: Option<bool>,
    /// Optional default room steward profile (auto-ready on new rooms, lazy-woken by default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_steward: Option<AgentProfile>,
    /// Optional named specialist profiles selectable in rooms or by stewards.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agent_profiles: Vec<AgentProfile>,
    /// Durable daemon persistence & bounded retention configuration.
    #[serde(default)]
    pub persistence: PersistenceConfig,
}

fn default_true() -> bool {
    true
}

fn default_max_total_mb() -> u64 {
    1024
}

fn default_blob_ttl_days() -> u32 {
    14
}

fn default_closed_room_ttl_days() -> u32 {
    90
}

fn default_max_blob_bytes() -> usize {
    2 * 1024 * 1024
}

fn default_inline_threshold_bytes() -> usize {
    16 * 1024
}

/// Configuration for `cantd`'s local SQLite + compressed blob state store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PersistenceConfig {
    /// Master switch for on-disk persistence (default: `true`).
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Optional override for the state directory (`$CANT_DATA_DIR` still takes precedence).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_dir: Option<PathBuf>,
    /// Hard disk budget in MiB across `cant.db`, `blobs/`, and `driver-sessions/` (default: 1024 MiB).
    #[serde(default = "default_max_total_mb")]
    pub max_total_mb: u64,
    /// Age in days before unpinned cold tool/REPL output blobs are pruned while keeping previews (default: 14).
    #[serde(default = "default_blob_ttl_days")]
    pub blob_ttl_days: u32,
    /// Age in days before unpinned closed rooms are pruned (`0` = keep closed chat forever; default: 90).
    #[serde(default = "default_closed_room_ttl_days")]
    pub closed_room_ttl_days: u32,
    /// Max pre-compression payload size per stored output before middle-truncation (default: 2 MiB).
    #[serde(default = "default_max_blob_bytes")]
    pub max_blob_bytes: usize,
    /// Payloads larger than this spill out of SQLite into `blobs/<2-hex>/<blake3>.zst` (default: 16 KiB).
    #[serde(default = "default_inline_threshold_bytes")]
    pub inline_threshold_bytes: usize,
}

impl Default for PersistenceConfig {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            data_dir: None,
            max_total_mb: default_max_total_mb(),
            blob_ttl_days: default_blob_ttl_days(),
            closed_room_ttl_days: default_closed_room_ttl_days(),
            max_blob_bytes: default_max_blob_bytes(),
            inline_threshold_bytes: default_inline_threshold_bytes(),
        }
    }
}

impl PersistenceConfig {
    /// Resolve the active state directory: `$CANT_DATA_DIR` -> `self.data_dir` ->
    /// `$XDG_DATA_HOME/cant` -> `$HOME/.local/share/cant`.
    pub fn resolved_data_dir(&self) -> Option<PathBuf> {
        std::env::var("CANT_DATA_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .or_else(|| self.data_dir.clone())
            .or_else(|| {
                std::env::var("XDG_DATA_HOME")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
                    .map(|p| PathBuf::from(p).join("cant"))
            })
            .or_else(|| {
                std::env::var("HOME")
                    .ok()
                    .map(|h| PathBuf::from(h).join(".local").join("share").join("cant"))
            })
    }

    pub fn max_total_bytes(&self) -> u64 {
        self.max_total_mb.saturating_mul(1024 * 1024)
    }
}

impl CantConfig {
    pub fn config_path() -> Option<PathBuf> {
        std::env::var("CANT_CONFIG")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var("XDG_CONFIG_HOME")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
                    .map(|p| PathBuf::from(p).join("cant").join("config.json"))
            })
            .or_else(|| {
                std::env::var("HOME").ok().map(|h| {
                    PathBuf::from(h)
                        .join(".config")
                        .join("cant")
                        .join("config.json")
                })
            })
    }

    pub fn load() -> Self {
        let Some(p) = Self::config_path() else {
            return Self::default();
        };
        Self::load_from(&p)
    }

    pub fn load_from(path: &Path) -> Self {
        std::fs::read_to_string(path)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default()
    }

    pub fn save(&self) -> Result<PathBuf, String> {
        let path = Self::config_path().ok_or_else(|| {
            "Unable to resolve Cant config path (HOME/CANT_CONFIG unset).".to_string()
        })?;
        self.save_to(&path)?;
        Ok(path)
    }

    pub fn save_to(&self, path: &Path) -> Result<(), String> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("creating config dir {}: {e}", parent.display()))?;
        }
        let body = serde_json::to_string_pretty(self)
            .map_err(|e| format!("serializing Cant config: {e}"))?;
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, format!("{body}\n"))
            .map_err(|e| format!("writing temp config {}: {e}", tmp.display()))?;
        std::fs::rename(&tmp, path)
            .map_err(|e| format!("committing config {}: {e}", path.display()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cant_protocol::daemon::{AgentRole, WakeMode};

    #[test]
    fn saves_and_loads_default_steward_and_profiles_atomically() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("cant").join("config.json");
        let cfg = CantConfig {
            worker_driver: Some("pi".into()),
            default_steward: Some(AgentProfile {
                id: "steward".into(),
                handle: "chief".into(),
                driver: "pi".into(),
                model: Some("sonnet".into()),
                system_prompt: Some("Be concise.".into()),
                role: AgentRole::Steward,
                wake: WakeMode::Lazy,
            }),
            agent_profiles: vec![AgentProfile {
                id: "scout".into(),
                handle: "scout".into(),
                driver: "codex".into(),
                model: None,
                system_prompt: None,
                role: AgentRole::Peer,
                wake: WakeMode::Lazy,
            }],
            ..Default::default()
        };
        cfg.save_to(&path).expect("save config");
        let loaded = CantConfig::load_from(&path);
        assert_eq!(loaded.default_steward, cfg.default_steward);
        assert_eq!(loaded.agent_profiles, cfg.agent_profiles);
        assert_eq!(loaded.worker_driver.as_deref(), Some("pi"));
    }
}
