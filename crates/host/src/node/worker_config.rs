//! Persistent worker node configuration and explicit opt-in repository registry (`node.json`).
//!
//! State directory layout (`$CANT_NODE_STATE_DIR` or `$XDG_STATE_HOME/cant/node`, mode `0700`):
//! - `node-identity.key` (`0600`, `HybridKeypair`: Ed25519 + ML-DSA-65)
//! - `node.json` (`0600`, atomic write via `write_atomic_file`)
//! - `repos/<repo_key>` (optional managed clones added via `cant node repo add`)
//! - `pool/` (local `WorkspacePoolManager` slot checkouts)
//! - `sockets/` (`0700`, per-assignment local Unix control-proxy sockets)

use crate::config::{PoolConfig, RepoPoolConfig, SccacheMode};
use crate::node::crypto::{
    decode_hex_32, encode_hex_32, read_regular_file, write_atomic_file, HybridKeypair,
    HybridPublicKey, JoinToken,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use cant_protocol::daemon::{HubId, NodeId, RepoKey};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;

/// Maximum persisted `node.json` file size (256 KiB).
const MAX_NODE_CONFIG_BYTES: u64 = 256 * 1024;

/// Maximum operator labels allowed on a worker node.
pub const MAX_NODE_LABELS: usize = 16;

/// Maximum timeout for `git clone` during `cant node repo add`.
const CLONE_TIMEOUT: Duration = Duration::from_secs(300);

/// One explicitly opted-in repository registered on this worker node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerRepoEntry {
    pub key: RepoKey,
    pub repo: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_ref: Option<String>,
    #[serde(default = "default_worker_slots")]
    pub slots: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub managed_url: Option<String>,
}

fn default_worker_slots() -> u32 {
    2
}

fn default_true() -> bool {
    true
}

fn default_key_version() -> u64 {
    1
}

/// Persisted worker node state (`<state_dir>/node.json`, `0600`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerNodeConfig {
    pub hub_url: String,
    pub hub_id: HubId,
    pub hub_tls_sha256: String,
    pub hub_ed25519_pk: String,
    pub hub_mldsa65_pk: String,
    pub node_id: NodeId,
    pub node_name: String,
    #[serde(default = "default_key_version")]
    pub key_version: u64,
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default = "default_true")]
    pub require_pq_kx: bool,
    #[serde(default)]
    pub trust_system_ca: bool,
    #[serde(default)]
    pub repos: Vec<WorkerRepoEntry>,
}

impl WorkerNodeConfig {
    pub fn from_join_token(
        token: &JoinToken,
        node_id: NodeId,
        node_name: String,
        labels: Vec<String>,
        require_pq_kx: bool,
        trust_system_ca: bool,
    ) -> Result<Self, String> {
        validate_node_name(&node_name)?;
        let labels = validate_labels(labels)?;
        Ok(Self {
            hub_url: token.url.clone(),
            hub_id: token.hub_id.clone(),
            hub_tls_sha256: token.hub_tls_sha256.clone(),
            hub_ed25519_pk: token.hub_ed25519_pk.clone(),
            hub_mldsa65_pk: token.hub_mldsa65_pk.clone(),
            node_id,
            node_name,
            key_version: 1,
            labels,
            require_pq_kx,
            trust_system_ca,
            repos: Vec::new(),
        })
    }

    pub fn hub_tls_fingerprint(&self) -> Result<[u8; 32], String> {
        decode_hex_32(&self.hub_tls_sha256).map_err(|e| format!("invalid hub_tls_sha256: {e}"))
    }

    pub fn hub_public_key(&self) -> Result<HybridPublicKey, String> {
        let ed = URL_SAFE_NO_PAD
            .decode(self.hub_ed25519_pk.as_bytes())
            .map_err(|e| format!("invalid hub_ed25519_pk: {e}"))?;
        let ml = URL_SAFE_NO_PAD
            .decode(self.hub_mldsa65_pk.as_bytes())
            .map_err(|e| format!("invalid hub_mldsa65_pk: {e}"))?;
        let pk = HybridPublicKey {
            ed25519_pk: ed,
            mldsa65_pk: ml,
        };
        pk.validate().map_err(|e| e.to_string())?;
        Ok(pk)
    }

    /// Build the local `PoolConfig` for this worker's explicitly registered repos.
    pub fn to_pool_config(&self) -> PoolConfig {
        let mut repos = BTreeMap::new();
        for entry in &self.repos {
            repos.insert(
                entry.repo.clone(),
                RepoPoolConfig {
                    key: Some(entry.key.clone()),
                    slots: Some(entry.slots.clamp(1, 64)),
                    base_ref: entry.base_ref.clone(),
                    sccache: Some(SccacheMode::Off),
                    ..Default::default()
                },
            );
        }
        PoolConfig {
            slots: 2,
            sccache: SccacheMode::Off,
            repos,
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        validate_hub_ws_url(&self.hub_url)?;
        let _ = self.hub_tls_fingerprint()?;
        let _ = self.hub_public_key()?;
        validate_node_name(&self.node_name)?;
        let _ = validate_labels(self.labels.clone())?;
        let mut seen = std::collections::BTreeSet::new();
        for r in &self.repos {
            if !seen.insert(r.key.clone()) {
                return Err(format!("duplicate worker repo key '{}'", r.key));
            }
            if !(1..=64).contains(&r.slots) {
                return Err(format!(
                    "repo '{}': slots must be in 1..=64 (got {})",
                    r.key, r.slots
                ));
            }
            if let Some(ref br) = r.base_ref {
                if !crate::config::valid_base_ref(br) {
                    return Err(format!("repo '{}': invalid base_ref '{br}'", r.key));
                }
            }
        }
        Ok(())
    }
}

/// Resolve the default worker node state directory (`$CANT_NODE_STATE_DIR` ->
/// `$XDG_STATE_HOME/cant/node` -> `$HOME/.local/state/cant/node`).
pub fn default_node_state_dir() -> Result<PathBuf, String> {
    if let Some(explicit) = std::env::var_os("CANT_NODE_STATE_DIR") {
        if !explicit.is_empty() {
            return Ok(PathBuf::from(explicit));
        }
    }
    if let Some(xdg) = std::env::var_os("XDG_STATE_HOME") {
        if !xdg.is_empty() {
            return Ok(PathBuf::from(xdg).join("cant").join("node"));
        }
    }
    if let Some(home) = std::env::var_os("HOME") {
        if !home.is_empty() {
            return Ok(PathBuf::from(home)
                .join(".local")
                .join("state")
                .join("cant")
                .join("node"));
        }
    }
    Err(
        "Cannot determine worker node state directory (set --state-dir or CANT_NODE_STATE_DIR)"
            .into(),
    )
}

/// Create the worker state directory with `0700` permissions (refusing symlinks).
pub fn ensure_state_dir(state_dir: &Path) -> Result<PathBuf, String> {
    if let Ok(meta) = fs::symlink_metadata(state_dir) {
        if meta.file_type().is_symlink() {
            return Err(format!(
                "refusing symlinked node state directory '{}'",
                state_dir.display()
            ));
        }
        if !meta.is_dir() {
            return Err(format!(
                "node state path '{}' is not a directory",
                state_dir.display()
            ));
        }
    } else {
        fs::create_dir_all(state_dir)
            .map_err(|e| format!("creating node state dir '{}': {e}", state_dir.display()))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(state_dir, fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("chmod 0700 '{}': {e}", state_dir.display()))?;
    }
    state_dir
        .canonicalize()
        .map_err(|e| format!("canonicalizing '{}': {e}", state_dir.display()))
}

pub fn node_identity_path(state_dir: &Path) -> PathBuf {
    state_dir.join("node-identity.key")
}

pub fn node_config_path(state_dir: &Path) -> PathBuf {
    state_dir.join("node.json")
}

pub fn load_node_config(state_dir: &Path) -> Result<WorkerNodeConfig, String> {
    let path = node_config_path(state_dir);
    let raw = read_regular_file(&path, MAX_NODE_CONFIG_BYTES)
        .map_err(|e| format!("reading '{}': {e}", path.display()))?;
    let cfg: WorkerNodeConfig =
        serde_json::from_slice(&raw).map_err(|e| format!("parsing '{}': {e}", path.display()))?;
    cfg.validate()?;
    Ok(cfg)
}

pub fn save_node_config(state_dir: &Path, cfg: &WorkerNodeConfig) -> Result<(), String> {
    cfg.validate()?;
    let state_dir = ensure_state_dir(state_dir)?;
    let path = node_config_path(&state_dir);
    let mut bytes = serde_json::to_vec_pretty(cfg).map_err(|e| e.to_string())?;
    bytes.push(b'\n');
    write_atomic_file(&path, &bytes, 0o600)
        .map_err(|e| format!("writing '{}': {e}", path.display()))
}

pub fn load_node_identity(state_dir: &Path) -> Result<HybridKeypair, String> {
    let state_dir = ensure_state_dir(state_dir)?;
    let path = node_identity_path(&state_dir);
    HybridKeypair::load_from_path(&path).map_err(|e| e.to_string())
}

pub fn load_or_generate_node_identity(state_dir: &Path) -> Result<HybridKeypair, String> {
    let state_dir = ensure_state_dir(state_dir)?;
    let path = node_identity_path(&state_dir);
    HybridKeypair::load_or_generate(&path).map_err(|e| e.to_string())
}

pub fn save_node_identity(state_dir: &Path, kp: &HybridKeypair) -> Result<(), String> {
    let state_dir = ensure_state_dir(state_dir)?;
    let path = node_identity_path(&state_dir);
    kp.save_to_path(&path).map_err(|e| e.to_string())
}

pub fn validate_node_name(name: &str) -> Result<(), String> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.len() > 64 || trimmed != name {
        return Err("node name must be 1..=64 chars without leading/trailing whitespace".into());
    }
    if trimmed.chars().any(char::is_control) {
        return Err("node name must not contain control characters".into());
    }
    Ok(())
}

pub fn validate_label(raw: &str) -> Result<String, String> {
    let s = raw.trim().to_ascii_lowercase();
    if s.is_empty() || s.len() > 32 {
        return Err(format!("invalid label '{raw}': expected 1..=32 chars"));
    }
    let bytes = s.as_bytes();
    if !bytes[0].is_ascii_lowercase() && !bytes[0].is_ascii_digit() {
        return Err(format!("invalid label '{raw}': must start with a-z or 0-9"));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(format!(
            "invalid label '{raw}': allowed chars are [a-z0-9._-]"
        ));
    }
    Ok(s)
}

pub fn validate_labels(labels: Vec<String>) -> Result<Vec<String>, String> {
    if labels.len() > MAX_NODE_LABELS {
        return Err(format!("at most {MAX_NODE_LABELS} labels are allowed"));
    }
    let mut out = Vec::with_capacity(labels.len());
    for raw in labels {
        let norm = validate_label(&raw)?;
        if !out.contains(&norm) {
            out.push(norm);
        }
    }
    Ok(out)
}

pub fn validate_clone_url(url: &str) -> Result<(), String> {
    let trimmed = url.trim();
    if trimmed.is_empty()
        || trimmed.len() > 2048
        || trimmed.starts_with('-')
        || trimmed.chars().any(char::is_control)
    {
        return Err("invalid repository URL".into());
    }
    if trimmed.to_ascii_lowercase().starts_with("ext::") {
        return Err("ext:: Git protocol is forbidden".into());
    }
    Ok(())
}

/// Register an existing local Git or `jj` clone in `<state_dir>/node.json`.
pub fn link_worker_repo(
    state_dir: &Path,
    key: RepoKey,
    repo_path: &Path,
    slots: u32,
    base_ref: Option<String>,
) -> Result<WorkerRepoEntry, String> {
    if !(1..=64).contains(&slots) {
        return Err(format!("slots must be in 1..=64 (got {slots})"));
    }
    if let Some(ref br) = base_ref {
        if !crate::config::valid_base_ref(br) {
            return Err(format!("invalid base_ref '{br}'"));
        }
    }
    let canon = repo_path
        .canonicalize()
        .map_err(|e| format!("resolving repo path '{}': {e}", repo_path.display()))?;
    if !canon.is_dir() {
        return Err(format!("'{}' is not a directory", canon.display()));
    }
    if !canon.join(".git").exists() && !canon.join(".jj").exists() {
        return Err(format!(
            "'{}' is neither a Git nor a jj repository",
            canon.display()
        ));
    }

    let mut cfg = load_node_config(state_dir)?;
    if cfg.repos.iter().any(|r| r.key == key) {
        return Err(format!(
            "repo key '{key}' is already registered on this node"
        ));
    }
    let entry = WorkerRepoEntry {
        key,
        repo: canon,
        base_ref,
        slots,
        managed_url: None,
    };
    cfg.repos.push(entry.clone());
    save_node_config(state_dir, &cfg)?;
    Ok(entry)
}

/// Safely clone `url` with `-c core.hooksPath=/dev/null -c protocol.ext.allow=never` into
/// `<state_dir>/repos/<key>` and register it in `<state_dir>/node.json`.
pub async fn add_worker_repo_clone(
    state_dir: &Path,
    key: RepoKey,
    url: &str,
    slots: u32,
    base_ref: Option<String>,
) -> Result<WorkerRepoEntry, String> {
    let url = url.trim();
    validate_clone_url(url)?;
    if !(1..=64).contains(&slots) {
        return Err(format!("slots must be in 1..=64 (got {slots})"));
    }
    if let Some(ref br) = base_ref {
        if !crate::config::valid_base_ref(br) {
            return Err(format!("invalid base_ref '{br}'"));
        }
    }

    let state_dir = ensure_state_dir(state_dir)?;
    let mut cfg = load_node_config(&state_dir)?;
    if cfg.repos.iter().any(|r| r.key == key) {
        return Err(format!(
            "repo key '{key}' is already registered on this node"
        ));
    }

    let repos_dir = state_dir.join("repos");
    if let Ok(meta) = fs::symlink_metadata(&repos_dir) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(format!(
                "repos directory '{}' must be a real directory, not a symlink",
                repos_dir.display()
            ));
        }
    } else {
        fs::create_dir_all(&repos_dir)
            .map_err(|e| format!("creating '{}': {e}", repos_dir.display()))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&repos_dir, fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("chmod 0700 '{}': {e}", repos_dir.display()))?;
    }
    let dest = repos_dir.join(key.as_str());
    if fs::symlink_metadata(&dest).is_ok() {
        return Err(format!(
            "target clone directory '{}' already exists",
            dest.display()
        ));
    }

    let mut cmd = Command::new("git");
    cmd.env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_CONFIG_PARAMETERS")
        .env_remove("GIT_CONFIG_COUNT")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "protocol.ext.allow=never",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "submodule.recurse=false",
            "-c",
            "gc.auto=0",
            "clone",
            "--no-tags",
            "--",
            url,
        ])
        .arg(&dest)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let out = tokio::time::timeout(CLONE_TIMEOUT, cmd.output())
        .await
        .map_err(|_| "git clone timed out".to_owned())?
        .map_err(|e| format!("spawning git clone: {e}"))?;
    if !out.status.success() {
        let _ = fs::remove_dir_all(&dest);
        return Err(format!(
            "git clone failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }

    let canon = dest
        .canonicalize()
        .map_err(|e| format!("canonicalizing cloned repo: {e}"))?;
    let entry = WorkerRepoEntry {
        key,
        repo: canon,
        base_ref,
        slots,
        managed_url: Some(url.to_owned()),
    };
    cfg.repos.push(entry.clone());
    save_node_config(&state_dir, &cfg)?;
    Ok(entry)
}

/// Validate that `hub_ws_url` is a clean `wss://` URL (no plaintext `ws://`, userinfo,
/// query string, or fragment).
pub fn validate_hub_ws_url(hub_ws_url: &str) -> Result<url::Url, String> {
    if hub_ws_url.len() > 2048 || hub_ws_url.chars().any(char::is_control) {
        return Err("hub_url is oversized or contains control characters".into());
    }
    let parsed = url::Url::parse(hub_ws_url).map_err(|e| format!("invalid hub_url: {e}"))?;
    if parsed.scheme() != "wss" {
        return Err(format!(
            "hub_url must use wss:// (got '{}')",
            parsed.scheme()
        ));
    }
    if parsed.host_str().is_none() {
        return Err("hub_url missing host".into());
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("hub_url must not contain userinfo".into());
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err("hub_url must not contain query or fragment".into());
    }
    Ok(parsed)
}

/// Format a Hub HTTP base URL (`https://host:port`) from `hub_url` (`wss://host:port/v2/node`).
pub fn hub_http_origin(hub_ws_url: &str) -> Result<String, String> {
    let parsed = validate_hub_ws_url(hub_ws_url)?;
    let host = parsed
        .host_str()
        .ok_or_else(|| "hub_url missing host".to_owned())?;
    let port_part = parsed.port().map(|p| format!(":{p}")).unwrap_or_default();
    Ok(format!("https://{host}{port_part}"))
}

/// Helper for tests and CLI to encode a 32-byte fingerprint as lowercase hex.
pub fn format_tls_fingerprint(fp: &[u8; 32]) -> String {
    encode_hex_32(fp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn label_and_url_validation() {
        assert_eq!(validate_label("Mac-Studio_1").unwrap(), "mac-studio_1");
        assert!(validate_label("-bad").is_err());
        assert!(validate_label("bad space").is_err());
        assert!(validate_clone_url("https://example.com/repo.git").is_ok());
        assert!(validate_clone_url("-u/evil").is_err());
        assert!(validate_clone_url("ext::sh -c id").is_err());
        assert_eq!(
            hub_http_origin("wss://127.0.0.1:9443/v2/node").unwrap(),
            "https://127.0.0.1:9443"
        );
        assert!(hub_http_origin("ws://127.0.0.1:9443/v2/node").is_err());
        assert!(validate_hub_ws_url("wss://user:pass@127.0.0.1:9443/v2/node").is_err());
    }
}
