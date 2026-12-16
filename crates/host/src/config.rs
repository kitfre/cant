//! Optional user configuration (`~/.config/cant/config.json` or `$CANT_CONFIG`).

use cant_protocol::pool::PoolError;
pub use cant_protocol::pool::SccacheMode;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CantConfig {
    /// Capability namespaces disabled by default (e.g., `["web"]`).
    #[serde(default)]
    pub disabled_namespaces: Vec<String>,
    /// Default worker driver for `agents/*` (default: `"agy"`).
    #[serde(default)]
    pub worker_driver: Option<String>,
    /// Optional default model passed to the worker driver.
    #[serde(default)]
    pub worker_model: Option<String>,
    /// Enable strict mode in PreToolUse hooks (blocks direct file/shell tools in favor of cant repl).
    #[serde(default)]
    pub strict: Option<bool>,
    /// Durable daemon persistence & bounded retention configuration.
    #[serde(default)]
    pub persistence: PersistenceConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_dir: Option<PathBuf>,
    #[serde(default)]
    pub pool: PoolConfig,
    /// Non-pool consumers still get their historical best-effort settings. Never
    /// authorize a pool (or write defaults back) after a failed parse.
    #[serde(skip)]
    pub pool_parse_error: bool,
    #[serde(skip)]
    pub loaded_from: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum OverlayMode {
    #[default]
    Copy,
    Symlink,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OverlayEntry {
    pub path: PathBuf,
    #[serde(default)]
    pub mode: OverlayMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExternalGitPoolConfig {
    pub allowed_root: PathBuf,
    pub acquire_cmd: Vec<String>,
    pub release_cmd: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discard_cmd: Option<Vec<String>>,
    #[serde(default = "default_hook_timeout_secs")]
    pub timeout_secs: u64,
}

fn default_hook_timeout_secs() -> u64 {
    120
}

// Parse once, left to right: substituted values are never themselves templates.
pub(crate) fn expand_hook_arg<'a>(
    arg: &str,
    value: impl Fn(&str) -> Option<&'a str>,
) -> Option<String> {
    let mut out = String::new();
    let mut rest = arg;
    while let Some(i) = rest.find(['{', '}']) {
        out.push_str(&rest[..i]);
        let (key, tail) = rest[i..].strip_prefix('{')?.split_once('}')?;
        out.push_str(value(key)?);
        rest = tail;
    }
    out.push_str(rest);
    Some(out)
}

impl ExternalGitPoolConfig {
    fn validate(&self, repo: &Path) -> Result<(), String> {
        if !canonical_dir(&self.allowed_root)
            || self.allowed_root.ancestors().any(Path::is_symlink)
            || self.allowed_root.starts_with(repo)
            || repo.starts_with(&self.allowed_root)
        {
            return Err(
                "allowedRoot must be an existing canonical directory disjoint from the repo".into(),
            );
        }
        if !(1..=600).contains(&self.timeout_secs) {
            return Err("timeoutSecs must be in 1..=600".into());
        }
        for (name, args) in [
            ("acquireCmd", Some(&self.acquire_cmd)),
            ("releaseCmd", Some(&self.release_cmd)),
            ("discardCmd", self.discard_cmd.as_ref()),
        ] {
            let Some(args) = args else { continue };
            if args.is_empty() || args[0].trim().is_empty() || args.iter().any(|a| a.contains('\0'))
            {
                return Err(format!("expected a nonempty {name} with no NUL bytes"));
            }
            for arg in args {
                expand_hook_arg(arg, |key| match key {
                    "repo" | "baseRef" | "baseRev" | "branch" | "slotId" => Some(""),
                    "slotPath" if name != "acquireCmd" => Some(""),
                    _ => None,
                })
                .ok_or_else(|| format!("invalid placeholder in {name}"))?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct RepoPoolConfig {
    pub slots: Option<u32>,
    pub base_ref: Option<String>,
    pub overlay: Vec<OverlayEntry>,
    pub siblings: BTreeMap<String, PathBuf>,
    pub run_cmd: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_git: Option<ExternalGitPoolConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct PoolConfig {
    pub slots: u32,
    pub sccache: SccacheMode,
    pub repos: BTreeMap<PathBuf, RepoPoolConfig>,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            slots: 5,
            sccache: SccacheMode::Auto,
            repos: BTreeMap::new(),
        }
    }
}

/// Only validated, operator-owned configuration can reach the actor.
#[derive(Debug, Clone)]
pub struct PoolSettings {
    pub(crate) root: PathBuf,
    pub(crate) config: PoolConfig,
}

fn canonical_dir(path: &Path) -> bool {
    path.is_dir()
        && path
            .canonicalize()
            .is_ok_and(|p| p.as_os_str() == path.as_os_str())
}

pub(crate) fn valid_base_ref(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && name != "HEAD"
        && !name.starts_with('-')
        && !name.contains("..")
        && !name.ends_with('.')
        && name.split('/').all(|s| {
            !s.is_empty()
                && !s.starts_with('.')
                && !s.ends_with(".lock")
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        })
}

// The socket budget is 2 MiB for a complete snapshot (not per repo). Reserve
// 128 KiB for configured paths/overlay/argv, 6 KiB per slot including escaped
// owner, task and root, and the remainder for repo metadata and framing.
pub(crate) const MAX_POOL_SLOTS: usize = 256;
impl PoolConfig {
    pub fn validate(&self) -> Result<(), PoolError> {
        self.validate_detailed()
            .map_err(|_| PoolError::InvalidConfig)
    }

    /// Operator diagnostics only. Keep local paths out of daemon errors.
    pub fn validate_detailed(&self) -> Result<(), String> {
        const LIMIT: std::ops::RangeInclusive<u32> = 1..=64;
        if !LIMIT.contains(&self.slots) {
            return Err("default slots must be in 1..=64".into());
        }
        let total = self
            .repos
            .values()
            .map(|cfg| cfg.slots.unwrap_or(self.slots) as u64)
            .sum::<u64>();
        if total > MAX_POOL_SLOTS as u64 {
            return Err(format!("more than {MAX_POOL_SLOTS} total slots"));
        }
        if serde_json::to_vec(self)
            .map_err(|_| "pool paths must be UTF-8")?
            .len()
            > 128 * 1024
        {
            return Err("pool configuration exceeds 128 KiB".into());
        }
        for (repo, cfg) in &self.repos {
            if !canonical_dir(repo) {
                return Err(format!(
                    "expected an existing canonical repo directory: {}",
                    repo.display()
                ));
            }
            if !LIMIT.contains(&cfg.slots.unwrap_or(self.slots)) {
                return Err(format!("{}: slots must be in 1..=64", repo.display()));
            }
            if cfg.base_ref.as_deref().is_some_and(|s| !valid_base_ref(s)) {
                return Err(format!(
                    "{}: baseRef must be a literal branch or bookmark",
                    repo.display()
                ));
            }
            if cfg.run_cmd.as_ref().is_some_and(|args| {
                args.is_empty()
                    || args[0].trim().is_empty()
                    || args.iter().any(|a| a.contains('\0'))
            }) {
                return Err(format!(
                    "{}: expected a nonempty runCmd with no NUL bytes",
                    repo.display()
                ));
            }

            if let Some(ext) = &cfg.external_git {
                if !cfg.siblings.is_empty() || !cfg.overlay.is_empty() {
                    return Err(format!(
                        "{}: externalGit cannot be combined with siblings or overlay",
                        repo.display()
                    ));
                }
                ext.validate(repo)
                    .map_err(|msg| format!("{}: externalGit: {msg}", repo.display()))?;
            }
            for (name, target) in &cfg.siblings {
                if !valid_base_ref(name) || name.contains('/') || name.starts_with("slot-") {
                    return Err(format!("{}: invalid sibling name {name:?}", repo.display()));
                }
                if target == repo || !canonical_dir(target) || target.parent() != repo.parent() {
                    return Err(format!(
                        "{}: sibling {name:?} must target an adjacent directory",
                        repo.display()
                    ));
                }
            }
            for (i, item) in cfg.overlay.iter().enumerate() {
                let path = &item.path;
                if path.to_str().is_none_or(|p| {
                    p.contains(['\\', '\0'])
                        || p.split('/')
                            .any(|s| matches!(s, "" | "." | ".." | ".git" | ".jj" | "target"))
                }) || cfg.overlay[..i]
                    .iter()
                    .any(|other| path.starts_with(&other.path) || other.path.starts_with(path))
                {
                    return Err(format!(
                        "{}: invalid or overlapping overlay {path:?}; use relative paths without .., .git, .jj or target",
                        repo.display()
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Resolve existing aliases even when the final protected directory does not exist yet.
pub(crate) fn check_separate(root: &Path, protected: &Path) -> Result<(), PoolError> {
    let path = std::path::absolute(protected).map_err(|_| PoolError::Unsafe)?;
    let mut parent = path.as_path();
    let resolved = loop {
        match parent.canonicalize() {
            Ok(p) => break p.join(path.strip_prefix(parent).map_err(|_| PoolError::Unsafe)?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && !parent.is_symlink() => {
                parent = parent.parent().ok_or(PoolError::Unsafe)?;
            }
            _ => return Err(PoolError::Unsafe),
        }
    };
    if resolved
        .components()
        .any(|c| c == std::path::Component::ParentDir)
        || resolved.starts_with(root)
        || root.starts_with(resolved)
    {
        return Err(PoolError::Unsafe);
    }
    Ok(())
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
        let mut config = Self::read_config(path);
        config.loaded_from = Some(path.to_owned());
        config
    }

    fn read_config(path: &Path) -> Self {
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && !path.is_symlink() => {
                return Self::default()
            }
            Err(_) => {
                return Self {
                    pool_parse_error: true,
                    ..Self::default()
                }
            }
        };
        serde_json::from_str(&text).unwrap_or_else(|_| {
            let mut config = serde_json::from_str::<serde_json::Value>(&text)
                .ok()
                .and_then(|mut v| {
                    let fields = v.as_object_mut()?;
                    fields.remove("pool");
                    fields.remove("poolDir");
                    serde_json::from_value::<Self>(v).ok()
                })
                .unwrap_or_default();
            config.pool_parse_error = true;
            config
        })
    }

    pub fn pool_settings(&self) -> Result<PoolSettings, PoolError> {
        Ok(PoolSettings {
            root: self.validated_pool_root()?,
            config: self.pool.clone(),
        })
    }

    /// Validate without creating the pool or acquiring its runtime lock.
    pub fn validated_pool_root(&self) -> Result<PathBuf, PoolError> {
        if self.pool_parse_error {
            return Err(PoolError::InvalidConfig);
        }
        self.pool.validate()?;
        let root = std::env::var_os("CANT_POOL_DIR")
            .map(PathBuf::from)
            .or_else(|| self.pool_dir.clone())
            .or_else(|| {
                std::env::var_os("XDG_CACHE_HOME")
                    .filter(|p| !p.is_empty())
                    .map(PathBuf::from)
                    .or_else(|| std::env::var_os("HOME").map(|p| PathBuf::from(p).join(".cache")))
                    .map(|p| p.join("cant/workspaces"))
            })
            .ok_or(PoolError::InvalidConfig)?;
        // A transient override must not mask an unsafe persisted path when editing.
        if let Some(stored) = &self.pool_dir {
            if stored.as_os_str() != root.as_os_str() {
                self.validate_pool_root(stored)?;
            }
        }
        self.validate_pool_root(&root)?;
        Ok(root)
    }

    fn validate_pool_root(&self, root: &Path) -> Result<(), PoolError> {
        if serde_json::to_vec(root)
            .map_err(|_| PoolError::InvalidConfig)?
            .len()
            > 1024
        {
            return Err(PoolError::InvalidConfig);
        }
        if !root.is_absolute()
            || root.parent().is_none()
            || root.to_str().is_none_or(|s| s.contains('\0'))
            || root
                .components()
                .any(|c| c == std::path::Component::ParentDir)
            || root
                .ancestors()
                .any(|p| p.is_symlink() || (p.exists() && !p.is_dir()))
        {
            return Err(PoolError::Unsafe);
        }
        if let Some(data) = self.persistence.resolved_data_dir() {
            check_separate(root, &data)?;
        }
        if let Some(path) = self.loaded_from.clone().or_else(Self::config_path) {
            check_separate(root, path.parent().ok_or(PoolError::Unsafe)?)?;
            if path.is_symlink() {
                let resolved = path.canonicalize().map_err(|_| PoolError::Unsafe)?;
                check_separate(root, resolved.parent().ok_or(PoolError::Unsafe)?)?;
            }
        }
        for (repo, cfg) in &self.pool.repos {
            check_separate(root, repo)?;
            for sibling in cfg.siblings.values() {
                check_separate(root, sibling)?;
            }
        }
        Ok(())
    }

    pub fn save_to(&self, path: &Path) -> Result<(), String> {
        if self.pool_parse_error {
            return Err(PoolError::InvalidConfig.to_string());
        }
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

    #[test]
    fn pool_parse_failures_do_not_enable_defaults_or_drop_non_pool_settings() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        for bad in [
            "{",
            r#"{"workerDriver":"pi","pool":{"sccache":"always"}}"#,
            r#"{"pool":{"sltos":1}}"#,
        ] {
            std::fs::write(&path, bad).unwrap();
            let cfg = CantConfig::load_from(&path);
            assert_eq!(cfg.pool_settings().unwrap_err(), PoolError::InvalidConfig);
            if bad.contains("workerDriver") {
                assert_eq!(cfg.worker_driver.as_deref(), Some("pi"));
            }
            assert!(cfg.save_to(&path).is_err());
        }
    }

    #[test]
    fn pool_validates_paths_limits_and_operator_argv() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("demo");
        let sibling = dir.path().join("support");
        std::fs::create_dir(&source).unwrap();
        std::fs::create_dir(&sibling).unwrap();
        let value = serde_json::json!({
            "poolDir":dir.path().join("pool"),
            "pool":{"sccache":"off", "repos":{(source.to_str().unwrap()):{
                "slots":2, "baseRef":"trunk", "runCmd":["cargo","run"],
                "overlay":[{"path":".cargo/config.toml"}], "siblings":{"support":sibling}
            }}}
        });
        let cfg: CantConfig = serde_json::from_value(value).unwrap();
        cfg.pool_settings().unwrap();
        let mut too_large = cfg.clone();
        too_large.pool.repos.get_mut(&source).unwrap().run_cmd = Some(vec!["x".repeat(128 * 1024)]);
        assert_eq!(too_large.pool.validate(), Err(PoolError::InvalidConfig));
        let path = dir.path().join("config.json");
        cfg.save_to(&path).unwrap();
        assert_eq!(
            CantConfig::load_from(&path).pool_settings().unwrap_err(),
            PoolError::Unsafe
        );
        for path in [
            "../escape",
            "/etc/demo",
            "a/../b",
            "target/demo",
            ".git/config",
            "",
        ] {
            let mut bad = cfg.clone();
            bad.pool.repos.get_mut(&source).unwrap().overlay[0].path = path.into();
            assert_eq!(bad.pool.validate(), Err(PoolError::InvalidConfig));
        }
        for name in ["..", "slot-1", "a/b", ".cant.lock"] {
            let mut bad = cfg.clone();
            bad.pool
                .repos
                .get_mut(&source)
                .unwrap()
                .siblings
                .insert(name.into(), sibling.clone());
            assert!(bad.pool.validate().is_err());
        }
        for n in [0, 65] {
            let mut bad = cfg.clone();
            bad.pool.slots = n;
            assert!(bad.pool.validate().is_err());
        }
        let mut bad = cfg.clone();
        bad.pool.repos.get_mut(&source).unwrap().run_cmd = Some(vec![]);
        assert!(bad.pool.validate().is_err());
        let mut bad = cfg.clone();
        bad.pool_dir = Some(source.join("pool"));
        assert_eq!(bad.pool_settings().unwrap_err(), PoolError::Unsafe);
        let alias = dir.path().join("alias");
        std::os::unix::fs::symlink(dir.path(), &alias).unwrap();
        bad.pool_dir = Some(alias.join("pool"));
        assert_eq!(bad.pool_settings().unwrap_err(), PoolError::Unsafe);
        assert!(check_separate(&source, &alias.join("demo/data")).is_err());
    }

    #[test]
    fn external_git_validates_roots_commands_and_placeholders() {
        use serde_json::json;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().canonicalize().unwrap();
        let source = dir.join("demo");
        let root = dir.join("trees");
        std::fs::create_dir_all(source.join("inner")).unwrap();
        std::fs::create_dir(&root).unwrap();
        std::os::unix::fs::symlink(&root, dir.join("alias")).unwrap();
        let valid = json!({"externalGit": {
            "allowedRoot":root,
            "acquireCmd":["claim", "{repo}", "--at={baseRev}", "{baseRef}", "{branch}", "{slotId}"],
            "releaseCmd":["return", "{slotPath}"],
            "discardCmd":["discard", "{slotPath}:{slotId}"]
        }});
        let parse = |entry| {
            serde_json::from_value::<PoolConfig>(
                json!({"repos":{(source.to_str().unwrap()):entry}}),
            )
            .unwrap()
        };
        let pool = parse(valid.clone());
        pool.validate().unwrap();
        assert_eq!(
            pool.repos[&source]
                .external_git
                .as_ref()
                .unwrap()
                .timeout_secs,
            120
        );
        for (key, value) in [
            ("allowedRoot", json!(dir.join("trees/../trees"))),
            ("allowedRoot", json!(dir.join("alias"))),
            ("allowedRoot", json!(dir.join("missing"))),
            ("allowedRoot", json!(source.join("inner"))),
            ("allowedRoot", json!(dir)),
            ("allowedRoot", json!(source)),
            ("acquireCmd", json!([])),
            ("acquireCmd", json!([" "])),
            ("releaseCmd", json!(["x", "\0"])),
            ("acquireCmd", json!(["x", "{slotPath}"])),
            ("discardCmd", json!(["x", "{unknown}"])),
            ("releaseCmd", json!(["x", "{repo"])),
            ("acquireCmd", json!(["x", "foo}"])),
            ("timeoutSecs", json!(0)),
            ("timeoutSecs", json!(601)),
        ] {
            let mut bad = valid.clone();
            bad["externalGit"][key] = value;
            assert_eq!(
                parse(bad).validate(),
                Err(PoolError::InvalidConfig),
                "{key}"
            );
        }
        for (key, value) in [
            ("siblings", json!({"support":root})),
            ("overlay", json!([{"path":"local"}])),
        ] {
            let mut bad = valid.clone();
            bad[key] = value;
            assert!(parse(bad)
                .validate_detailed()
                .unwrap_err()
                .contains("externalGit"));
        }
    }

    #[test]
    fn saves_and_loads_config_atomically() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("cant").join("config.json");
        let cfg = CantConfig {
            worker_driver: Some("pi".into()),
            worker_model: Some("demo-model".into()),
            strict: Some(true),
            ..Default::default()
        };
        cfg.save_to(&path).expect("save config");
        let loaded = CantConfig::load_from(&path);
        assert_eq!(loaded.worker_driver.as_deref(), Some("pi"));
        assert_eq!(loaded.worker_model.as_deref(), Some("demo-model"));
        assert_eq!(loaded.strict, Some(true));
    }

    #[test]
    fn loads_legacy_default_steward_and_agent_profiles_cleanly() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().canonicalize().unwrap();
        let source = root.join("demo");
        let config_dir = root.join("config");
        std::fs::create_dir(&source).unwrap();
        std::fs::create_dir(&config_dir).unwrap();
        let pool_dir = root.join("pool");
        let path = config_dir.join("config.json");
        let legacy = serde_json::json!({
            "workerDriver": "pi",
            "defaultSteward": {
                "id": "steward",
                "handle": "chief",
                "driver": "pi",
                "model": "demo-model",
                "role": "steward",
                "wake": "lazy"
            },
            "agentProfiles": [
                {
                    "id": "scout",
                    "handle": "scout",
                    "driver": "codex",
                    "role": "peer",
                    "wake": "eager"
                }
            ],
            "poolDir": pool_dir,
            "pool": {
                "slots": 4,
                "sccache": "off",
                "repos": {
                    (source.to_str().unwrap()): {
                        "slots": 2,
                        "baseRef": "trunk"
                    }
                }
            }
        });
        std::fs::write(&path, legacy.to_string()).unwrap();
        let loaded = CantConfig::load_from(&path);
        assert!(!loaded.pool_parse_error);
        assert_eq!(loaded.worker_driver.as_deref(), Some("pi"));
        assert_eq!(loaded.pool_dir.as_deref(), Some(pool_dir.as_path()));
        let settings = loaded.pool_settings().expect("pool settings");
        assert_eq!(settings.root, pool_dir);
        assert_eq!(settings.config.slots, 4);
        assert_eq!(settings.config.sccache, SccacheMode::Off);
        let repo = settings
            .config
            .repos
            .get(&source)
            .expect("demo repo config");
        assert_eq!(repo.slots, Some(2));
        assert_eq!(repo.base_ref.as_deref(), Some("trunk"));
    }
}
