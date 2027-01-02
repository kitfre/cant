//! Optional user configuration (`~/.config/cant/config.json` or `$CANT_CONFIG`).

use cant_protocol::pool::PoolError;
pub use cant_protocol::pool::{OverlayEntry, OverlayMode, SccacheMode, UnavailableRepo};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// A guest identity, independent of the worker driver.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum GuestId {
    #[default]
    Janet,
    Monty,
    PsychoScript,
    Lua,
}

impl GuestId {
    pub const ALL: [Self; 4] = [Self::Janet, Self::Monty, Self::PsychoScript, Self::Lua];
    const EXPECTED: &'static str = "expected 'janet', 'monty', 'psychoscript' or 'lua'";

    pub const fn as_str(self) -> &'static str {
        self.language().id
    }

    pub const fn name(self) -> &'static str {
        self.language().name
    }

    pub fn requires_checkpoints(self) -> bool {
        match self {
            Self::Janet | Self::PsychoScript | Self::Lua => true,
            Self::Monty => false,
        }
    }
}

impl std::str::FromStr for GuestId {
    type Err = &'static str;

    fn from_str(id: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|g| g.as_str() == id)
            .ok_or(Self::EXPECTED)
    }
}

impl<'de> Deserialize<'de> for GuestId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

impl From<GuestId> for cant_protocol::daemon::CodeBackend {
    fn from(id: GuestId) -> Self {
        match id {
            GuestId::Janet => Self::Janet,
            GuestId::Lua => Self::Lua,
            GuestId::Monty => Self::Monty,
            GuestId::PsychoScript => Self::PsychoScript,
        }
    }
}

/// A pinned managed session, not a VM selector. A missing pin is a legacy
/// session requiring adoption; it never means native.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionGuest {
    Repl(GuestId),
    Native,
}

impl SessionGuest {
    pub const fn language(self) -> crate::language::Language {
        match self {
            Self::Repl(id) => id.language(),
            Self::Native => crate::language::NATIVE,
        }
    }

    pub const fn as_str(self) -> &'static str {
        self.language().id
    }
}

impl From<GuestId> for SessionGuest {
    fn from(id: GuestId) -> Self {
        Self::Repl(id)
    }
}

impl From<cant_protocol::daemon::Backend> for SessionGuest {
    fn from(backend: cant_protocol::daemon::Backend) -> Self {
        use cant_protocol::daemon::Backend;
        match backend {
            Backend::Native => Self::Native,
            Backend::Janet => Self::Repl(GuestId::Janet),
            Backend::Lua => Self::Repl(GuestId::Lua),
            Backend::Monty => Self::Repl(GuestId::Monty),
            Backend::PsychoScript => Self::Repl(GuestId::PsychoScript),
        }
    }
}

impl std::str::FromStr for SessionGuest {
    type Err = &'static str;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "native" => Ok(Self::Native),
            _ => value.parse().map(Self::Repl),
        }
    }
}

/// Configuration sections that failed to parse or validate in `config.json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConfigSection {
    Language,
    Pool,
    Llm,
    Sessions,
    Context,
    Persistence,
    Http,
}

impl ConfigSection {
    pub const ALL: [Self; 7] = [
        Self::Language,
        Self::Pool,
        Self::Llm,
        Self::Sessions,
        Self::Context,
        Self::Persistence,
        Self::Http,
    ];
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CantConfig {
    /// Default to Janet when the setting is absent.
    #[serde(default)]
    pub language: GuestId,
    /// Also pin PsychoScript for room REPLs and managed sessions on a Janet host.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub mixed_guests: bool,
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
    /// Pure sub-LM calls (`llm/ask`, `llm/map`) through an isolated backend.
    #[serde(default, skip_serializing_if = "LlmConfig::is_empty")]
    pub llm: LlmConfig,
    /// Managed session settings (including optional single-backup quota failover).
    #[serde(default, skip_serializing_if = "SessionsConfig::is_empty")]
    pub sessions: SessionsConfig,
    /// Durable context frame log, observation masking, and per-harness auto-rotation.
    #[serde(default, skip_serializing_if = "ContextConfig::is_default")]
    pub context: ContextConfig,
    /// Optional loopback-only HTTP/WebSocket listener (`http.listen`).
    #[serde(default, skip_serializing_if = "HttpConfig::is_empty")]
    pub http: HttpConfig,
    /// Sections that failed to parse or validate. Refuses dependent operations
    /// and prevents `save_to` from overwriting a malformed config.
    #[serde(skip)]
    pub parse_errors: BTreeSet<ConfigSection>,
    #[serde(skip)]
    pub loaded_from: Option<PathBuf>,
}

/// Optional loopback-only HTTP/WebSocket listener settings (`http` section in `config.json`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HttpConfig {
    /// Loopback TCP address (e.g. `"127.0.0.1:7420"` or `"[::1]:7420"`).
    /// Non-loopback bind addresses are rejected until scoped capability tokens ship.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen: Option<String>,
    /// Opt-in PQ-TLS listener address for `/v2/node` and `/v2/node/transfers/*`
    /// (may bind non-loopback addresses because it requires PQ-TLS + hybrid node auth).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_listen: Option<String>,
    /// Optional custom PEM certificate chain path for `nodeListen`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_tls_cert: Option<PathBuf>,
    /// Optional custom PEM private key path for `nodeListen`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_tls_key: Option<PathBuf>,
    /// Require `X25519MLKEM768` key exchange on `nodeListen` (defaults to `true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_require_pq_kx: Option<bool>,
}

impl HttpConfig {
    pub fn is_empty(&self) -> bool {
        self.listen.is_none()
            && self.node_listen.is_none()
            && self.node_tls_cert.is_none()
            && self.node_tls_key.is_none()
            && self.node_require_pq_kx.is_none()
    }

    pub fn parse_loopback_addr(raw: &str) -> Result<std::net::SocketAddr, String> {
        let trimmed = raw.trim();
        let addr: std::net::SocketAddr = trimmed.parse().map_err(|e| {
            format!("Invalid HTTP listen address '{trimmed}' (expected host:port like 127.0.0.1:7420): {e}")
        })?;
        if !addr.ip().is_loopback() {
            return Err(format!(
                "Refusing non-loopback HTTP listen address '{addr}': scoped capability tokens are deferred; bind 127.0.0.1 / [::1] and expose via Tailscale Serve or SSH."
            ));
        }
        Ok(addr)
    }

    pub fn parse_node_listen_addr(raw: &str) -> Result<std::net::SocketAddr, String> {
        let trimmed = raw.trim();
        trimmed.parse().map_err(|e| {
            format!("Invalid nodeListen address '{trimmed}' (expected host:port like 0.0.0.0:7443): {e}")
        })
    }

    pub fn require_pq_kx(&self) -> bool {
        self.node_require_pq_kx.unwrap_or(true)
    }

    pub fn resolved_node_listen(&self) -> Result<Option<std::net::SocketAddr>, String> {
        match self
            .node_listen
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => Self::parse_node_listen_addr(raw).map(Some),
            None => Ok(None),
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if let Some(ref raw) = self.listen {
            Self::parse_loopback_addr(raw)?;
        }
        if let Some(ref raw) = self.node_listen {
            Self::parse_node_listen_addr(raw)?;
        }
        if self.node_tls_cert.is_some() != self.node_tls_key.is_some() {
            return Err("nodeTlsCert and nodeTlsKey must both be set or both be omitted".into());
        }
        Ok(())
    }

    pub fn resolved_listen(
        &self,
        cli_override: Option<&str>,
    ) -> Result<Option<std::net::SocketAddr>, String> {
        if let Some(raw) = cli_override.map(str::trim).filter(|s| !s.is_empty()) {
            return Self::parse_loopback_addr(raw).map(Some);
        }
        if let Ok(raw) = std::env::var("CANT_HTTP_LISTEN") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return Self::parse_loopback_addr(trimmed).map(Some);
            }
        }
        match self
            .listen
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => Self::parse_loopback_addr(raw).map(Some),
            None => Ok(None),
        }
    }
}

fn default_auto_rotate_percent() -> Option<u8> {
    Some(80)
}

fn default_recent_full_frames() -> usize {
    8
}

fn default_max_seed_tokens() -> usize {
    12_000
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContextConfig {
    /// Global auto-rotation threshold percent (`Some(1..=99)` enables; `None` or `Some(0)` disables).
    #[serde(default = "default_auto_rotate_percent")]
    pub auto_rotate_percent: Option<u8>,
    /// Per-driver threshold overrides keyed by driver name (`"agy"`, `"pi"`, `"codex"`).
    /// Setting a driver to `null` or `0` disables auto-rotation for that driver.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub drivers: BTreeMap<String, Option<u8>>,
    /// Number of most-recent non-pinned frames kept `full` in default observation masking.
    #[serde(default = "default_recent_full_frames")]
    pub recent_full_frames: usize,
    /// Hard token cap on projected checkpoint seed size.
    #[serde(default = "default_max_seed_tokens")]
    pub max_seed_tokens: usize,
}

impl Default for ContextConfig {
    fn default() -> Self {
        Self {
            auto_rotate_percent: default_auto_rotate_percent(),
            drivers: BTreeMap::new(),
            recent_full_frames: default_recent_full_frames(),
            max_seed_tokens: default_max_seed_tokens(),
        }
    }
}

impl ContextConfig {
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    pub fn validate(&self) -> Result<(), String> {
        if let Some(pct) = self.auto_rotate_percent {
            if pct > 99 {
                return Err(format!(
                    "context.autoRotatePercent must be between 0 and 99 (got {pct})"
                ));
            }
        }
        for (driver, pct) in &self.drivers {
            if driver.trim().is_empty() {
                return Err("context.drivers keys must be non-empty".into());
            }
            if let Some(p) = pct {
                if *p > 99 {
                    return Err(format!(
                        "context.drivers.{driver} must be between 0 and 99 (got {p})"
                    ));
                }
            }
        }
        if self.max_seed_tokens == 0 {
            return Err("context.maxSeedTokens must be positive".into());
        }
        Ok(())
    }

    /// Resolve effective auto-rotation threshold for a driver (`None` = disabled).
    pub fn effective_rotate_percent(&self, driver: &str) -> Option<u8> {
        let override_val = self.drivers.get(driver).or_else(|| {
            let lower = driver.to_ascii_lowercase();
            self.drivers.get(&lower).or_else(|| {
                self.drivers
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(driver))
                    .map(|(_, v)| v)
            })
        });
        let raw = match override_val {
            Some(opt) => *opt,
            None => self.auto_rotate_percent,
        };
        raw.filter(|&p| p > 0 && p <= 99)
    }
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<cant_protocol::daemon::RepoKey>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slots: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sccache: Option<SccacheMode>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub overlay: Vec<OverlayEntry>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub siblings: BTreeMap<String, PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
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

/// Resolve a repository's logical `RepoKey` from an explicit config key or a sanitized
/// lowercase slug derived from the repository directory basename.
pub fn derive_repo_key(
    repo: &Path,
    explicit: Option<&cant_protocol::daemon::RepoKey>,
) -> Result<cant_protocol::daemon::RepoKey, String> {
    if let Some(key) = explicit {
        return Ok(key.clone());
    }
    let name = repo
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| "repository path has no UTF-8 basename for RepoKey".to_owned())?;
    let mut slug = String::new();
    for ch in name.chars() {
        let lower = ch.to_ascii_lowercase();
        let mapped = if lower.is_ascii_lowercase()
            || lower.is_ascii_digit()
            || matches!(lower, '.' | '_' | '-')
        {
            lower
        } else {
            '-'
        };
        if slug.is_empty() && !mapped.is_ascii_alphanumeric() {
            continue;
        }
        if slug.len() < 64 {
            slug.push(mapped);
        }
    }
    cant_protocol::daemon::RepoKey::parse(slug)
        .map_err(|e| format!("cannot derive valid RepoKey from basename '{name}': {e}"))
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase", try_from = "String")]
pub enum LlmDriver {
    #[default]
    Agy,
    Pi,
}

// Serde's default externally tagged enum also accepts {"pi": null}.
impl TryFrom<String> for LlmDriver {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.as_str() {
            "agy" => Ok(Self::Agy),
            "pi" => Ok(Self::Pi),
            _ => Err("expected 'agy' or 'pi'"),
        }
    }
}

const MAX_CONFIG_MODEL_BYTES: usize = 128;

fn validate_model_string(field: &str, value: &str) -> Result<(), String> {
    if value.chars().any(char::is_control) {
        return Err(format!("{field} must not contain control characters"));
    }
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(format!("{field} must be non-empty"));
    }
    if trimmed.len() > MAX_CONFIG_MODEL_BYTES {
        return Err(format!("{field} exceeds {MAX_CONFIG_MODEL_BYTES} bytes"));
    }
    if trimmed.starts_with('-') {
        return Err(format!("{field} must not start with '-'"));
    }
    Ok(())
}

fn is_valid_pi_llm_model(model: &str) -> bool {
    model.contains('/')
        && model.split('/').all(|part| {
            part.starts_with(|c: char| c.is_ascii_alphanumeric())
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        })
}

/// Operator overrides for `llm/*`; every value is clamped to the capability's hard bounds.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct LlmConfig {
    /// Driver for calls without an explicit selection (default: agy).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_driver: Option<LlmDriver>,
    /// Model for the default driver only; switching drivers uses the other driver's own default.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    /// Optional single backup driver used when a primary `llm/ask` or `llm/map` turn hits quota.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback_driver: Option<LlmDriver>,
    /// Optional backup model for `fallback_driver` (defaults to `fallback_driver`'s native model).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback_model: Option<String>,
    /// Ceiling for `llm/map` concurrency (default and hard maximum: 4 and 8).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<usize>,
    /// Per-call timeout when `#:timeout-seconds` is omitted (default: 60, range 5..=300).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_timeout_seconds: Option<u64>,
    /// `agy` executable (default: `$CANT_AGY_BIN`, then `agy` on the daemon's `PATH`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub binary: Option<PathBuf>,
}

impl LlmConfig {
    pub fn is_empty(&self) -> bool {
        self.default_driver.is_none()
            && self.default_model.is_none()
            && self.fallback_driver.is_none()
            && self.fallback_model.is_none()
            && self.max_concurrency.is_none()
            && self.default_timeout_seconds.is_none()
            && self.binary.is_none()
    }

    pub fn validate(&self) -> Result<(), String> {
        if let Some(ref model) = self.fallback_model {
            let Some(driver) = self.fallback_driver else {
                return Err("llm.fallbackModel requires llm.fallbackDriver".into());
            };
            validate_model_string("llm.fallbackModel", model)?;
            if driver == LlmDriver::Pi && !is_valid_pi_llm_model(model.trim()) {
                return Err(
                    "llm.fallbackModel requires an exact provider/model ID when llm.fallbackDriver is 'pi'"
                        .into(),
                );
            }
        }
        Ok(())
    }
}

/// Single backup driver and model for automatic managed-session quota failover.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionFallbackConfig {
    pub driver: String,
    pub model: String,
}

impl SessionFallbackConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !matches!(self.driver.as_str(), "agy" | "pi" | "codex") {
            return Err(format!(
                "sessions.fallback.driver must be 'agy', 'pi', or 'codex' (got '{}')",
                self.driver
            ));
        }
        validate_model_string("sessions.fallback.model", &self.model)?;
        Ok(())
    }
}

/// Managed session settings (`sessions` section in `config.json`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionsConfig {
    /// Optional single backup driver/model for automatic failover on quota exhaustion.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback: Option<SessionFallbackConfig>,
}

impl SessionsConfig {
    pub fn is_empty(&self) -> bool {
        self.fallback.is_none()
    }

    pub fn validate(&self) -> Result<(), String> {
        if let Some(ref fallback) = self.fallback {
            fallback.validate()?;
        }
        Ok(())
    }
}

/// Only validated, operator-owned configuration can reach the actor.
#[derive(Debug, Clone)]
pub struct PoolSettings {
    pub(crate) root: PathBuf,
    pub(crate) config: PoolConfig,
    pub(crate) unavailable_repos: Vec<UnavailableRepo>,
    pub(crate) resilient: bool,
    pub(crate) config_path: Option<PathBuf>,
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
        && name != "refs"
        && !name.starts_with("refs/")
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

    pub fn validate_repo_config(
        repo: &Path,
        cfg: &RepoPoolConfig,
        default_slots: u32,
    ) -> Result<(), String> {
        const LIMIT: std::ops::RangeInclusive<u32> = 1..=64;
        if !canonical_dir(repo) {
            return Err(format!(
                "expected an existing canonical repo directory: {}",
                repo.display()
            ));
        }
        if !LIMIT.contains(&cfg.slots.unwrap_or(default_slots)) {
            return Err(format!("{}: slots must be in 1..=64", repo.display()));
        }
        if cfg.base_ref.as_deref().is_some_and(|s| !valid_base_ref(s)) {
            return Err(format!(
                "{}: baseRef must be a literal branch or bookmark",
                repo.display()
            ));
        }
        if cfg.run_cmd.as_ref().is_some_and(|args| {
            args.is_empty() || args[0].trim().is_empty() || args.iter().any(|a| a.contains('\0'))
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
        Ok(())
    }

    fn validate_global(&self) -> Result<(), String> {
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
        Ok(())
    }

    /// Operator diagnostics only. Keep local paths out of daemon errors.
    pub fn validate_detailed(&self) -> Result<(), String> {
        self.validate_global()?;
        let mut seen_keys = std::collections::BTreeSet::new();
        for (repo, cfg) in &self.repos {
            Self::validate_repo_config(repo, cfg, self.slots)?;
            let key = derive_repo_key(repo, cfg.key.as_ref())
                .map_err(|msg| format!("{}: {msg}", repo.display()))?;
            if !seen_keys.insert(key.clone()) {
                return Err(format!(
                    "{}: duplicate repository key '{key}' (set an explicit unique 'key' in workspaces.repos)",
                    repo.display()
                ));
            }
        }
        Ok(())
    }

    /// Partition `self.repos` into valid runnable repos and per-repo unavailable entries.
    pub fn partition_repos(&self) -> Result<(PoolConfig, Vec<UnavailableRepo>), PoolError> {
        const LIMIT: std::ops::RangeInclusive<u32> = 1..=64;
        if !LIMIT.contains(&self.slots) {
            return Err(PoolError::InvalidConfig);
        }
        if serde_json::to_vec(self)
            .map_err(|_| PoolError::InvalidConfig)?
            .len()
            > 128 * 1024
        {
            return Err(PoolError::InvalidConfig);
        }
        let mut valid = BTreeMap::new();
        let mut unavailable = Vec::new();
        let mut seen_keys = std::collections::BTreeSet::new();
        let mut total_slots: u64 = 0;
        for (repo, cfg) in &self.repos {
            match Self::validate_repo_config(repo, cfg, self.slots).and_then(|()| {
                let key = derive_repo_key(repo, cfg.key.as_ref())?;
                if !seen_keys.insert(key.clone()) {
                    return Err(format!("duplicate repository key '{key}'"));
                }
                Ok(())
            }) {
                Ok(()) => {
                    let count = cfg.slots.unwrap_or(self.slots) as u64;
                    if total_slots + count > MAX_POOL_SLOTS as u64 {
                        unavailable.push(UnavailableRepo {
                            repo: repo.clone(),
                            reason: format!(
                                "exceeds global pool limit of {MAX_POOL_SLOTS} total slots"
                            ),
                        });
                    } else {
                        total_slots += count;
                        valid.insert(repo.clone(), cfg.clone());
                    }
                }
                Err(reason) => {
                    unavailable.push(UnavailableRepo {
                        repo: repo.clone(),
                        reason,
                    });
                }
            }
        }
        Ok((
            PoolConfig {
                slots: self.slots,
                sccache: self.sccache,
                repos: valid,
            },
            unavailable,
        ))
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
    2048
}

fn default_repl_snapshots_max_mb() -> u64 {
    512
}

fn default_repl_max_snapshot_mb() -> u64 {
    64
}

fn default_repl_inline_checkpoint_max_mb() -> u64 {
    8
}

pub const MAX_REPL_IDLE_CHECKPOINT_DELAY_MS: u64 = 60_000;

fn default_repl_idle_checkpoint_delay_ms() -> u64 {
    1500
}

fn default_repl_idle_reap_secs() -> u64 {
    1200
}

fn default_repl_live_memory_mb() -> u64 {
    512
}

fn default_stopped_session_ttl_days() -> u32 {
    14
}

fn default_hibernated_checkpoint_ttl_days() -> u32 {
    7
}

fn default_standalone_checkpoint_ttl_days() -> u32 {
    3
}

fn default_blob_ttl_days() -> u32 {
    14
}

fn default_closed_room_ttl_days() -> u32 {
    90
}

fn default_ephemeral_room_ttl_hours() -> u32 {
    24
}

fn default_max_blob_bytes() -> usize {
    2 * 1024 * 1024
}

fn default_inline_threshold_bytes() -> usize {
    16 * 1024
}

fn default_max_context_frames_per_session() -> usize {
    500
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
    /// Hard disk budget in MiB across `cant.db`, `blobs/`, `checkpoints/`, and `driver-sessions/` (default: 2048 MiB).
    #[serde(default = "default_max_total_mb")]
    pub max_total_mb: u64,
    /// Compressed sidecar REPL checkpoint pool cap in MiB (default: 512 MiB; `0` = unbounded up to `max_total_mb`).
    #[serde(default = "default_repl_snapshots_max_mb")]
    pub repl_snapshots_max_mb: u64,
    /// Per-workspace uncompressed REPL snapshot cap in MiB (default: 64 MiB; validated `1..=256`).
    #[serde(default = "default_repl_max_snapshot_mb")]
    pub repl_max_snapshot_mb: u64,
    /// Uncompressed snapshot size threshold in MiB for synchronous inline saves (default: 8 MiB; `0` = always defer, `>= repl_max_snapshot_mb` = always inline).
    #[serde(default = "default_repl_inline_checkpoint_max_mb")]
    pub repl_inline_checkpoint_max_mb: u64,
    /// Idle debounce delay in milliseconds before flushing a deferred large checkpoint (default: 1500 ms).
    #[serde(default = "default_repl_idle_checkpoint_delay_ms")]
    pub repl_idle_checkpoint_delay_ms: u64,
    /// Idle time in seconds before reaping clean durable REPL worker processes (default: 1200 s / 20 min; `0` = disable reaping).
    #[serde(default = "default_repl_idle_reap_secs")]
    pub repl_idle_reap_secs: u64,
    /// Per-runner live memory budget in MiB (default: 512 MiB; validated `64..=1024`).
    #[serde(default = "default_repl_live_memory_mb")]
    pub repl_live_memory_mb: u64,
    /// Age in days before stopped sessions in open, unpinned rooms have heavy artifacts pruned (`0` = disabled; default: 14).
    #[serde(default = "default_stopped_session_ttl_days")]
    pub stopped_session_ttl_days: u32,
    /// Age in days before hibernated session REPL checkpoints expire (`0` = disabled; default: 7).
    #[serde(default = "default_hibernated_checkpoint_ttl_days")]
    pub hibernated_checkpoint_ttl_days: u32,
    /// Age in days before unowned/standalone REPL checkpoints expire (`0` = disabled; default: 3).
    #[serde(default = "default_standalone_checkpoint_ttl_days")]
    pub standalone_checkpoint_ttl_days: u32,
    /// Age in days before unpinned cold tool/REPL output blobs are pruned while keeping previews (default: 14).
    #[serde(default = "default_blob_ttl_days")]
    pub blob_ttl_days: u32,
    /// Age in days before unpinned closed rooms are pruned (`0` = keep closed chat forever; default: 90).
    #[serde(default = "default_closed_room_ttl_days")]
    pub closed_room_ttl_days: u32,
    /// Age in hours since last activity before unpinned ephemeral rooms are pruned (`0` = never auto-expire; default: 24).
    #[serde(default = "default_ephemeral_room_ttl_hours")]
    pub ephemeral_room_ttl_hours: u32,
    /// Max pre-compression payload size per stored output before middle-truncation (default: 2 MiB).
    #[serde(default = "default_max_blob_bytes")]
    pub max_blob_bytes: usize,
    /// Payloads larger than this spill out of SQLite into `blobs/<2-hex>/<blake3>.zst` (default: 16 KiB).
    #[serde(default = "default_inline_threshold_bytes")]
    pub inline_threshold_bytes: usize,
    /// Maximum unpinned, unreferenced context frames retained per session (default: 500).
    #[serde(default = "default_max_context_frames_per_session")]
    pub max_context_frames_per_session: usize,
}

/// Resolved per-workspace REPL durability and lifecycle budgets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplBudgets {
    pub max_snapshot_bytes: usize,
    pub inline_checkpoint_max_bytes: u64,
    pub idle_checkpoint_delay: std::time::Duration,
    pub idle_reap_after: Option<std::time::Duration>,
    pub live_memory_mb: u64,
}

impl Default for ReplBudgets {
    fn default() -> Self {
        PersistenceConfig::default().repl_budgets()
    }
}

impl Default for PersistenceConfig {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            data_dir: None,
            max_total_mb: default_max_total_mb(),
            repl_snapshots_max_mb: default_repl_snapshots_max_mb(),
            repl_max_snapshot_mb: default_repl_max_snapshot_mb(),
            repl_inline_checkpoint_max_mb: default_repl_inline_checkpoint_max_mb(),
            repl_idle_checkpoint_delay_ms: default_repl_idle_checkpoint_delay_ms(),
            repl_idle_reap_secs: default_repl_idle_reap_secs(),
            repl_live_memory_mb: default_repl_live_memory_mb(),
            stopped_session_ttl_days: default_stopped_session_ttl_days(),
            hibernated_checkpoint_ttl_days: default_hibernated_checkpoint_ttl_days(),
            standalone_checkpoint_ttl_days: default_standalone_checkpoint_ttl_days(),
            blob_ttl_days: default_blob_ttl_days(),
            closed_room_ttl_days: default_closed_room_ttl_days(),
            ephemeral_room_ttl_hours: default_ephemeral_room_ttl_hours(),
            max_blob_bytes: default_max_blob_bytes(),
            inline_threshold_bytes: default_inline_threshold_bytes(),
            max_context_frames_per_session: default_max_context_frames_per_session(),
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

    pub fn repl_snapshots_max_bytes(&self) -> u64 {
        self.repl_snapshots_max_mb.saturating_mul(1024 * 1024)
    }

    pub fn validate(&self) -> Result<(), String> {
        if !(1..=256).contains(&self.repl_max_snapshot_mb) {
            return Err(format!(
                "persistence.replMaxSnapshotMb must be in 1..=256 (got {})",
                self.repl_max_snapshot_mb
            ));
        }
        if self.repl_idle_checkpoint_delay_ms > MAX_REPL_IDLE_CHECKPOINT_DELAY_MS {
            return Err(format!(
                "persistence.replIdleCheckpointDelayMs must be in 0..={MAX_REPL_IDLE_CHECKPOINT_DELAY_MS} (got {})",
                self.repl_idle_checkpoint_delay_ms
            ));
        }
        if !(64..=1024).contains(&self.repl_live_memory_mb) {
            return Err(format!(
                "persistence.replLiveMemoryMb must be in 64..=1024 (got {})",
                self.repl_live_memory_mb
            ));
        }
        Ok(())
    }

    pub fn repl_max_snapshot_bytes(&self) -> usize {
        (self.repl_max_snapshot_mb.clamp(1, 256) as usize).saturating_mul(1024 * 1024)
    }

    pub fn repl_inline_checkpoint_max_bytes(&self) -> u64 {
        self.repl_inline_checkpoint_max_mb
            .saturating_mul(1024 * 1024)
    }

    pub fn repl_idle_checkpoint_delay(&self) -> std::time::Duration {
        std::time::Duration::from_millis(
            self.repl_idle_checkpoint_delay_ms
                .min(MAX_REPL_IDLE_CHECKPOINT_DELAY_MS),
        )
    }

    pub fn repl_idle_reap_after(&self) -> Option<std::time::Duration> {
        (self.repl_idle_reap_secs > 0)
            .then(|| std::time::Duration::from_secs(self.repl_idle_reap_secs))
    }

    pub fn repl_live_memory_mb_clamped(&self) -> u64 {
        self.repl_live_memory_mb.clamp(64, 1024)
    }

    pub fn repl_budgets(&self) -> ReplBudgets {
        ReplBudgets {
            max_snapshot_bytes: self.repl_max_snapshot_bytes(),
            inline_checkpoint_max_bytes: self.repl_inline_checkpoint_max_bytes(),
            idle_checkpoint_delay: self.repl_idle_checkpoint_delay(),
            idle_reap_after: self.repl_idle_reap_after(),
            live_memory_mb: self.repl_live_memory_mb_clamped(),
        }
    }

    pub fn ephemeral_room_ttl_ms(&self) -> u64 {
        u64::from(self.ephemeral_room_ttl_hours).saturating_mul(60 * 60 * 1000)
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
            Err(_) => return Self::invalid(),
        };
        Self::from_json_str(&text)
    }

    fn from_json_str(text: &str) -> Self {
        // Serde structs also accept positional sequences. Config must be an object.
        if !text.trim_start().starts_with('{') {
            return Self::invalid();
        }
        if let Ok(config) = serde_json::from_str::<Self>(text) {
            if config.llm.validate().is_ok()
                && config.sessions.validate().is_ok()
                && config.context.validate().is_ok()
                && config.persistence.validate().is_ok()
                && config.http.validate().is_ok()
            {
                return config;
            }
        }
        let Ok(mut value) = serde_json::from_str::<serde_json::Value>(text) else {
            return Self::invalid();
        };
        let Some(fields) = value.as_object_mut() else {
            return Self::invalid();
        };
        let mut errors = BTreeSet::new();
        // Recheck the original bytes: Value alone would collapse duplicate guest selectors.
        #[derive(Deserialize)]
        struct Selector {
            #[serde(default, rename = "language")]
            _language: GuestId,
            #[serde(default, rename = "mixedGuests")]
            _mixed_guests: bool,
        }
        if serde_json::from_str::<Selector>(text).is_err() {
            fields.remove("language");
            fields.remove("mixedGuests");
            errors.insert(ConfigSection::Language);
        }
        let pool_bad = fields
            .get("pool")
            .is_some_and(|v| serde_json::from_value::<PoolConfig>(v.clone()).is_err())
            || fields
                .get("poolDir")
                .is_some_and(|v| serde_json::from_value::<Option<PathBuf>>(v.clone()).is_err());
        if pool_bad {
            fields.remove("pool");
            fields.remove("poolDir");
            errors.insert(ConfigSection::Pool);
        }
        fn check_section<T, E>(
            fields: &mut serde_json::Map<String, serde_json::Value>,
            key: &str,
            section: ConfigSection,
            validate: impl FnOnce(&T) -> Result<(), E>,
            errors: &mut BTreeSet<ConfigSection>,
        ) where
            T: for<'de> Deserialize<'de>,
        {
            if fields.get(key).is_some_and(|v| {
                serde_json::from_value::<T>(v.clone())
                    .ok()
                    .and_then(|c| validate(&c).ok())
                    .is_none()
            }) {
                fields.remove(key);
                errors.insert(section);
            }
        }
        check_section::<LlmConfig, _>(
            fields,
            "llm",
            ConfigSection::Llm,
            LlmConfig::validate,
            &mut errors,
        );
        check_section::<SessionsConfig, _>(
            fields,
            "sessions",
            ConfigSection::Sessions,
            SessionsConfig::validate,
            &mut errors,
        );
        check_section::<ContextConfig, _>(
            fields,
            "context",
            ConfigSection::Context,
            ContextConfig::validate,
            &mut errors,
        );
        check_section::<PersistenceConfig, _>(
            fields,
            "persistence",
            ConfigSection::Persistence,
            PersistenceConfig::validate,
            &mut errors,
        );
        check_section::<HttpConfig, _>(
            fields,
            "http",
            ConfigSection::Http,
            HttpConfig::validate,
            &mut errors,
        );
        if errors.is_empty() {
            for key in [
                "pool",
                "poolDir",
                "llm",
                "sessions",
                "context",
                "persistence",
                "http",
            ] {
                fields.remove(key);
            }
            errors.extend(ConfigSection::ALL);
        }
        match serde_json::from_value::<Self>(value) {
            Ok(mut config) => {
                config.parse_errors = errors;
                config
            }
            Err(_) => Self::invalid(),
        }
    }

    fn invalid() -> Self {
        Self {
            parse_errors: ConfigSection::ALL.into_iter().collect(),
            ..Self::default()
        }
    }

    pub fn has_parse_errors(&self) -> bool {
        !self.parse_errors.is_empty()
    }

    pub fn has_parse_error(&self, section: ConfigSection) -> bool {
        self.parse_errors.contains(&section)
    }

    pub fn validated_language(&self) -> Result<GuestId, String> {
        if self.has_parse_error(ConfigSection::Language) {
            return Err(format!(
                "Cant config is unreadable or invalid; for 'language' {}, 'mixedGuests' must be a boolean.",
                GuestId::EXPECTED
            ));
        }
        if self.mixed_guests && self.language != GuestId::Janet {
            return Err("'mixedGuests' requires a Janet primary (language: janet).".into());
        }
        if self.language.requires_checkpoints() {
            self.require_full_config(self.language)?;
        }
        Ok(self.language)
    }

    pub fn require_full_config(&self, guest: GuestId) -> Result<(), String> {
        if self.has_parse_errors() {
            return Err(format!(
                "{} requires a fully parsed Cant config",
                guest.name()
            ));
        }
        Ok(())
    }

    pub fn validated_llm(&self) -> Result<&LlmConfig, String> {
        if self.has_parse_error(ConfigSection::Llm) {
            return Err("Cant config is unreadable or has an invalid 'llm' section.".into());
        }
        self.llm.validate()?;
        Ok(&self.llm)
    }

    pub fn validated_sessions(&self) -> Result<&SessionsConfig, String> {
        if self.has_parse_error(ConfigSection::Sessions) {
            return Err("Cant config is unreadable or has an invalid 'sessions' section.".into());
        }
        self.sessions.validate()?;
        Ok(&self.sessions)
    }

    pub fn validated_session_fallback(&self) -> Option<&SessionFallbackConfig> {
        self.validated_sessions()
            .ok()
            .and_then(|s| s.fallback.as_ref())
    }

    /// Effective auto-rotation threshold for a driver, safely disabled if `context` config failed to parse.
    pub fn effective_rotate_percent(&self, driver: &str) -> Option<u8> {
        if self.has_parse_error(ConfigSection::Context) {
            return None;
        }
        self.context.effective_rotate_percent(driver)
    }

    /// Global auto-rotation threshold, safely disabled if `context` config failed to parse.
    pub fn global_auto_rotate_percent(&self) -> Option<u8> {
        if self.has_parse_error(ConfigSection::Context) {
            return None;
        }
        self.context
            .auto_rotate_percent
            .filter(|&p| p > 0 && p <= 99)
    }

    pub fn pool_settings(&self) -> Result<PoolSettings, PoolError> {
        Ok(PoolSettings {
            root: self.validated_pool_root()?,
            config: self.pool.clone(),
            unavailable_repos: Vec::new(),
            resilient: false,
            config_path: self.loaded_from.clone(),
        })
    }

    /// Resilient variant for live daemon boot: validates global pool invariants
    /// strictly, but isolates invalid/missing per-repo entries into
    /// `unavailable_repos` instead of bricking healthy repositories.
    pub fn pool_settings_resilient(&self) -> Result<PoolSettings, PoolError> {
        if self.has_parse_error(ConfigSection::Pool) {
            return Err(PoolError::InvalidConfig);
        }
        let (mut config, mut unavailable_repos) = self.pool.partition_repos()?;
        let root = self.resolve_and_validate_pool_root(&PoolConfig {
            slots: config.slots,
            sccache: config.sccache,
            repos: BTreeMap::new(),
        })?;
        let mut separate_repos = BTreeMap::new();
        for (repo, repo_cfg) in std::mem::take(&mut config.repos) {
            let sep_ok = check_separate(&root, &repo).is_ok()
                && repo_cfg
                    .siblings
                    .values()
                    .all(|sib| check_separate(&root, sib).is_ok());
            if sep_ok {
                separate_repos.insert(repo, repo_cfg);
            } else {
                unavailable_repos.push(UnavailableRepo {
                    repo,
                    reason: "repository or sibling overlaps the workspace pool root".into(),
                });
            }
        }
        config.repos = separate_repos;
        Ok(PoolSettings {
            root,
            config,
            unavailable_repos,
            resilient: true,
            config_path: self.loaded_from.clone(),
        })
    }

    /// Validate without creating the pool or acquiring its runtime lock.
    pub fn validated_pool_root(&self) -> Result<PathBuf, PoolError> {
        if self.has_parse_error(ConfigSection::Pool) {
            return Err(PoolError::InvalidConfig);
        }
        self.pool.validate()?;
        self.resolve_and_validate_pool_root(&self.pool)
    }

    fn resolve_and_validate_pool_root(&self, pool: &PoolConfig) -> Result<PathBuf, PoolError> {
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
                self.validate_pool_root_for(stored, pool)?;
            }
        }
        self.validate_pool_root_for(&root, pool)?;
        Ok(root)
    }

    fn validate_pool_root_for(&self, root: &Path, pool: &PoolConfig) -> Result<(), PoolError> {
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
        for (repo, cfg) in &pool.repos {
            check_separate(root, repo)?;
            for sibling in cfg.siblings.values() {
                check_separate(root, sibling)?;
            }
        }
        Ok(())
    }

    /// Atomically persist a single `pool.repos[repo]` upsert or removal into `path`,
    /// preserving all other sections and unknown keys in `config.json`.
    pub fn persist_pool_repo_change(
        path: &Path,
        repo: &Path,
        entry: Option<&RepoPoolConfig>,
    ) -> Result<(), String> {
        let mut root: serde_json::Map<String, serde_json::Value> = if path.exists() {
            let raw = std::fs::read_to_string(path)
                .map_err(|e| format!("reading config {}: {e}", path.display()))?;
            let parsed: serde_json::Value = serde_json::from_str(&raw)
                .map_err(|e| format!("parsing config {}: {e}", path.display()))?;
            parsed
                .as_object()
                .cloned()
                .ok_or_else(|| format!("config {} must be a JSON object", path.display()))?
        } else {
            serde_json::Map::new()
        };

        let key = repo
            .to_str()
            .ok_or_else(|| "repository path must be valid UTF-8".to_owned())?
            .to_owned();
        let pool_val = root
            .entry("pool".to_owned())
            .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
        let pool_obj = pool_val
            .as_object_mut()
            .ok_or_else(|| "config.pool must be a JSON object".to_owned())?;
        let repos_val = pool_obj
            .entry("repos".to_owned())
            .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
        let repos_obj = repos_val
            .as_object_mut()
            .ok_or_else(|| "config.pool.repos must be a JSON object".to_owned())?;

        match entry {
            Some(cfg) => {
                let serialized = serde_json::to_value(cfg)
                    .map_err(|e| format!("serializing repo pool config: {e}"))?;
                repos_obj.insert(key, serialized);
            }
            None => {
                repos_obj.remove(&key);
            }
        }

        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("creating config dir {}: {e}", parent.display()))?;
        }
        let body = serde_json::to_string_pretty(&serde_json::Value::Object(root))
            .map_err(|e| format!("serializing Cant config: {e}"))?;
        let nonce = uuid::Uuid::new_v4().simple();
        let tmp = path.with_extension(format!("json.tmp.{nonce}"));
        std::fs::write(&tmp, format!("{body}\n"))
            .map_err(|e| format!("writing temp config {}: {e}", tmp.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
        }
        std::fs::rename(&tmp, path).map_err(|e| {
            let _ = std::fs::remove_file(&tmp);
            format!("committing config {}: {e}", path.display())
        })
    }

    pub fn save_to(&self, path: &Path) -> Result<(), String> {
        if self.has_parse_errors() {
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

    /// Parse and validate an in-memory update to ONLY `"language"` in `path`,
    /// preserving all existing fields (including `pool`, `persistence`, `llm`,
    /// `context`, and unknown future keys) without modifying disk yet.
    pub fn prepare_language_update(
        path: &Path,
        target: GuestId,
    ) -> Result<PreparedLanguageUpdate, String> {
        let (target_path, existing_text, existing_permissions) =
            match std::fs::symlink_metadata(path) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (path.to_owned(), None, None),
                Err(e) => {
                    return Err(format!("Inspecting Cant config {}: {e}", path.display()));
                }
                Ok(meta) if meta.file_type().is_symlink() => {
                    let resolved = path.canonicalize().map_err(|e| {
                        format!("Resolving Cant config symlink {}: {e}", path.display())
                    })?;
                    let resolved_meta = std::fs::metadata(&resolved).map_err(|e| {
                        format!("Inspecting Cant config {}: {e}", resolved.display())
                    })?;
                    if !resolved_meta.is_file() {
                        return Err(format!(
                            "Cant config path is not a regular file: {}",
                            resolved.display()
                        ));
                    }
                    let text = std::fs::read_to_string(&resolved)
                        .map_err(|e| format!("Reading Cant config {}: {e}", resolved.display()))?;
                    (resolved, Some(text), Some(resolved_meta.permissions()))
                }
                Ok(meta) if meta.is_file() => {
                    let text = std::fs::read_to_string(path)
                        .map_err(|e| format!("Reading Cant config {}: {e}", path.display()))?;
                    (path.to_owned(), Some(text), Some(meta.permissions()))
                }
                Ok(_) => {
                    return Err(format!(
                        "Cant config path is not a regular file: {}",
                        path.display()
                    ));
                }
            };

        let (mut map, existing_valid_language) = match existing_text {
            None => (serde_json::Map::new(), Some(GuestId::default())),
            Some(text) => {
                let value: serde_json::Value = serde_json::from_str(&text).map_err(|e| {
                    format!(
                        "Cant config {} is not valid JSON: {e}",
                        target_path.display()
                    )
                })?;
                let serde_json::Value::Object(map) = value else {
                    return Err(format!(
                        "Cant config {} must be a JSON object",
                        target_path.display()
                    ));
                };
                // A single-host daemon may still be running after a manual config
                // edit. Its legacy switch cannot preflight a second runner.
                let existing = Self::from_json_str(&text);
                if existing.mixed_guests
                    || (existing.has_parse_error(ConfigSection::Language)
                        && map.contains_key("mixedGuests"))
                {
                    return Err("Cannot switch the primary with 'mixedGuests' enabled or invalid; check the config and restart Cant.".into());
                }
                (map, existing.validated_language().ok())
            }
        };

        map.insert(
            "language".to_string(),
            serde_json::Value::String(target.as_str().to_string()),
        );
        let rendered = format!(
            "{}\n",
            serde_json::to_string_pretty(&serde_json::Value::Object(map))
                .map_err(|e| format!("Serializing Cant config: {e}"))?
        );
        let mut config = Self::from_json_str(&rendered);
        config.loaded_from = Some(target_path.clone());
        config.validated_language()?;

        Ok(PreparedLanguageUpdate {
            target_path,
            rendered,
            config,
            already_matches: existing_valid_language == Some(target),
            existing_permissions,
        })
    }
}

/// Validated, in-memory `config.json` language update ready for atomic commit.
#[derive(Debug, Clone)]
pub struct PreparedLanguageUpdate {
    target_path: PathBuf,
    rendered: String,
    pub config: CantConfig,
    /// `true` when the existing on-disk config already validly resolves to the
    /// requested language.
    pub already_matches: bool,
    existing_permissions: Option<std::fs::Permissions>,
}

impl PreparedLanguageUpdate {
    pub fn target_path(&self) -> &Path {
        &self.target_path
    }

    /// Atomically write the prepared config via a temp file in the same directory
    /// followed by rename, preserving existing file permissions when present.
    pub fn commit(&self) -> Result<(), String> {
        let parent = match self.target_path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("creating config dir {}: {e}", parent.display()))?;
        let mut tmp = tempfile::Builder::new()
            .prefix(".cant-config.")
            .suffix(".tmp")
            .tempfile_in(parent)
            .map_err(|e| format!("creating temp config in {}: {e}", parent.display()))?;
        if let Some(perms) = &self.existing_permissions {
            tmp.as_file()
                .set_permissions(perms.clone())
                .map_err(|e| format!("setting temp config permissions: {e}"))?;
        }
        std::io::Write::write_all(tmp.as_file_mut(), self.rendered.as_bytes())
            .map_err(|e| format!("writing temp config: {e}"))?;
        tmp.as_file()
            .sync_all()
            .map_err(|e| format!("syncing temp config: {e}"))?;
        tmp.persist(&self.target_path).map_err(|e| {
            format!(
                "committing config {}: {}",
                self.target_path.display(),
                e.error
            )
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_guests_are_explicit_and_require_a_janet_primary() {
        assert!(!CantConfig::default().mixed_guests);
        let mixed = CantConfig::from_json_str(r#"{"mixedGuests":true}"#);
        assert!(mixed.mixed_guests);
        assert_eq!(mixed.validated_language().unwrap(), GuestId::Janet);
        assert_eq!(serde_json::to_value(mixed).unwrap()["mixedGuests"], true);
        for language in ["monty", "psychoscript"] {
            let mut config = serde_json::json!({"language": language, "mixedGuests": false});
            let parse = |v: &serde_json::Value| {
                CantConfig::from_json_str(&v.to_string()).validated_language()
            };
            assert_eq!(parse(&config).unwrap().as_str(), language);
            config["mixedGuests"] = true.into();
            assert!(parse(&config).unwrap_err().contains("mixedGuests"));
        }
    }

    #[test]
    fn guest_selection_is_strict_and_survives_config_edits() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        let load = || CantConfig::load_from(&path);
        assert_eq!(load().validated_language().unwrap(), GuestId::Janet);
        for bad in [
            "{",
            "null",
            "[]",
            r#"{"language":"python"}"#,
            r#"{"language":"steel"}"#,
            r#"{"language":"Monty"}"#,
            r#"{"language":"PsychoScript"}"#,
            r#"{"language":"psychoscript","persistence":{"replMaxSnapshotMb":0}}"#,
            r#"{"language":null}"#,
            r#"{"language":{"monty":null}}"#,
            r#"{"language":"monty","language":"janet"}"#,
            r#"{"language":"janet","langu\u0061ge":"monty"}"#,
            r#"{"mixedGuests":"true"}"#,
            r#"{"mixedGuests":null}"#,
            r#"{"mixedGuests":true,"mixedGuests":false}"#,
            r#"{"language":"Janet"}"#,
            r#"{"language":" janet"}"#,
            r#"{"language":"janet","pool":{"sccache":"bad"}}"#,
        ] {
            std::fs::write(&path, bad).unwrap();
            let cfg = load();
            assert!(cfg.validated_language().is_err(), "{bad}");
            assert!(cfg.save_to(&path).is_err());
            assert_eq!(std::fs::read_to_string(&path).unwrap(), bad);
        }
        std::fs::write(&path, r#"{"language":"psychoscript"}"#).unwrap();
        let cfg = load();
        assert_eq!(cfg.validated_language().unwrap(), GuestId::PsychoScript);
        cfg.save_to(&path).unwrap();
        assert_eq!(load().validated_language().unwrap(), GuestId::PsychoScript);
        std::fs::write(&path, r#"{"language":"monty","pool":{"sccache":"bad"}}"#).unwrap();
        assert_eq!(load().validated_language().unwrap(), GuestId::Monty);
        std::fs::write(&path, r#"{"language":"monty"}"#).unwrap();
        let mut cfg = load();
        cfg.strict = Some(true);
        cfg.save_to(&path).unwrap();
        assert_eq!(load().validated_language().unwrap(), GuestId::Monty);
    }

    #[test]
    fn janet_selector_persists_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        std::fs::write(&path, r#"{"language":"janet"}"#).unwrap();
        let cfg = CantConfig::load_from(&path);
        assert_eq!(cfg.validated_language().unwrap(), GuestId::Janet);
        cfg.save_to(&path).unwrap();
        assert_eq!(
            CantConfig::load_from(&path)
                .validated_language()
                .unwrap()
                .as_str(),
            "janet"
        );
    }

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
        assert!(loaded.llm.is_empty());
    }

    #[test]
    fn llm_config_is_optional_and_round_trips() {
        let legacy: CantConfig = serde_json::from_str(r#"{"workerDriver":"agy"}"#).unwrap();
        assert!(legacy.llm.is_empty());
        let only_driver = serde_json::json!({"defaultDriver":"pi"});
        let pi: LlmConfig = serde_json::from_value(only_driver.clone()).unwrap();
        assert!(!pi.is_empty());
        assert_eq!(pi.default_driver, Some(LlmDriver::Pi));
        assert_eq!(serde_json::to_value(pi).unwrap(), only_driver);
        assert!(serde_json::from_str::<LlmConfig>(r#"{"defaultDriver":"codex"}"#).is_err());

        let parsed: CantConfig = serde_json::from_str(
            r#"{
                "llm": {
                    "defaultModel": "gemini-helium-medium",
                    "maxConcurrency": 6,
                    "defaultTimeoutSeconds": 90,
                    "binary": "/workspace/demo/bin/agy"
                }
            }"#,
        )
        .unwrap();
        assert_eq!(
            parsed.llm.default_model.as_deref(),
            Some("gemini-helium-medium")
        );
        assert_eq!(parsed.llm.max_concurrency, Some(6));
        assert_eq!(parsed.llm.default_timeout_seconds, Some(90));
        assert_eq!(
            parsed.llm.binary.as_deref(),
            Some(Path::new("/workspace/demo/bin/agy"))
        );
    }

    #[test]
    fn malformed_llm_preserves_other_settings_refuses_llm_and_blocks_save() {
        let dir = tempfile::tempdir().unwrap();
        let pool_tmp = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        let pool_dir = pool_tmp.path().join("pool");
        for bad in [
            format!(
                r#"{{"disabledNamespaces":["llm"],"workerDriver":"pi","poolDir":{pool:?},"llm":{{"maxConcurrency":"4"}}}}"#,
                pool = pool_dir.to_string_lossy()
            ),
            format!(
                r#"{{"disabledNamespaces":["llm"],"workerDriver":"pi","poolDir":{pool:?},"llm":{{"unknownKey":true}}}}"#,
                pool = pool_dir.to_string_lossy()
            ),
        ] {
            std::fs::write(&path, &bad).unwrap();
            let cfg = CantConfig::load_from(&path);
            assert_eq!(cfg.disabled_namespaces, vec!["llm"]);
            assert_eq!(cfg.worker_driver.as_deref(), Some("pi"));
            assert!(!cfg.has_parse_error(ConfigSection::Pool));
            assert!(cfg.pool_settings().is_ok());
            assert!(cfg.has_parse_error(ConfigSection::Llm));
            assert!(cfg.validated_llm().is_err());
            assert!(cfg.save_to(&path).is_err());
        }

        // Malformed JSON or broken symlink fails both pool and llm safely.
        std::fs::write(&path, "{").unwrap();
        let corrupt = CantConfig::load_from(&path);
        assert!(corrupt.has_parse_error(ConfigSection::Pool));
        assert!(corrupt.has_parse_error(ConfigSection::Llm));
        assert!(corrupt.validated_llm().is_err());
        assert!(corrupt.save_to(&path).is_err());

        // Malformed pool still preserves a valid llm section.
        std::fs::write(
            &path,
            r#"{"pool":{"sccache":"always"},"llm":{"defaultModel":"gemini-helium-medium"}}"#,
        )
        .unwrap();
        let bad_pool = CantConfig::load_from(&path);
        assert!(bad_pool.has_parse_error(ConfigSection::Pool));
        assert!(!bad_pool.has_parse_error(ConfigSection::Llm));
        assert_eq!(
            bad_pool.validated_llm().unwrap().default_model.as_deref(),
            Some("gemini-helium-medium")
        );
        assert!(bad_pool.save_to(&path).is_err());
    }

    #[test]
    fn context_config_defaults_overrides_and_malformed_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");

        // Default config: 80% global, 8 recent full frames, 12_000 max seed tokens.
        let def = ContextConfig::default();
        assert_eq!(def.auto_rotate_percent, Some(80));
        assert_eq!(def.recent_full_frames, 8);
        assert_eq!(def.max_seed_tokens, 12_000);
        assert_eq!(def.effective_rotate_percent("agy"), Some(80));
        assert_eq!(def.effective_rotate_percent("pi"), Some(80));
        assert_eq!(def.effective_rotate_percent("codex"), Some(80));

        // Per-driver overrides + explicit null/0 disable.
        std::fs::write(
            &path,
            r#"{"context":{"autoRotatePercent":80,"drivers":{"agy":85,"pi":null,"codex":0},"recentFullFrames":6,"maxSeedTokens":9000}}"#,
        )
        .unwrap();
        let cfg = CantConfig::load_from(&path);
        assert!(!cfg.has_parse_error(ConfigSection::Context));
        assert_eq!(cfg.effective_rotate_percent("agy"), Some(85));
        assert_eq!(cfg.effective_rotate_percent("AGY"), Some(85));
        assert_eq!(cfg.effective_rotate_percent("pi"), None);
        assert_eq!(cfg.effective_rotate_percent("codex"), None);
        assert_eq!(cfg.effective_rotate_percent("other"), Some(80));
        assert_eq!(cfg.context.recent_full_frames, 6);
        assert_eq!(cfg.context.max_seed_tokens, 9000);

        // Explicit global null disables unless driver overrides.
        std::fs::write(
            &path,
            r#"{"context":{"autoRotatePercent":null,"drivers":{"agy":70}}}"#,
        )
        .unwrap();
        let disabled_global = CantConfig::load_from(&path);
        assert!(!disabled_global.has_parse_error(ConfigSection::Context));
        assert_eq!(disabled_global.effective_rotate_percent("pi"), None);
        assert_eq!(disabled_global.effective_rotate_percent("agy"), Some(70));

        // Malformed context (unknown field, out-of-range > 99, zero maxSeedTokens)
        // disables auto-rotation safely while preserving valid pool, llm, disabledNamespaces.
        let pool_tmp = tempfile::tempdir().unwrap();
        let pool_dir = pool_tmp.path().join("pool-root");
        for bad in [
            format!(
                r#"{{"disabledNamespaces":["net"],"poolDir":{pool:?},"llm":{{"defaultModel":"gemini-helium-medium"}},"context":{{"unknownField":1}}}}"#,
                pool = pool_dir.to_string_lossy()
            ),
            format!(
                r#"{{"disabledNamespaces":["net"],"poolDir":{pool:?},"llm":{{"defaultModel":"gemini-helium-medium"}},"context":{{"autoRotatePercent":100}}}}"#,
                pool = pool_dir.to_string_lossy()
            ),
            format!(
                r#"{{"disabledNamespaces":["net"],"poolDir":{pool:?},"llm":{{"defaultModel":"gemini-helium-medium"}},"context":{{"drivers":{{"pi":120}}}}}}"#,
                pool = pool_dir.to_string_lossy()
            ),
            format!(
                r#"{{"disabledNamespaces":["net"],"poolDir":{pool:?},"llm":{{"defaultModel":"gemini-helium-medium"}},"context":{{"maxSeedTokens":0}}}}"#,
                pool = pool_dir.to_string_lossy()
            ),
        ] {
            std::fs::write(&path, &bad).unwrap();
            let parsed = CantConfig::load_from(&path);
            assert!(
                parsed.has_parse_error(ConfigSection::Context),
                "expected context parse error for {bad}"
            );
            assert!(
                !parsed.has_parse_error(ConfigSection::Pool),
                "pool should remain valid for {bad}"
            );
            assert!(
                !parsed.has_parse_error(ConfigSection::Llm),
                "llm should remain valid for {bad}"
            );
            assert_eq!(parsed.disabled_namespaces, vec!["net"]);
            assert_eq!(
                parsed.validated_llm().unwrap().default_model.as_deref(),
                Some("gemini-helium-medium")
            );
            assert!(parsed.pool_settings().is_ok());
            assert_eq!(parsed.effective_rotate_percent("agy"), None);
            assert_eq!(parsed.global_auto_rotate_percent(), None);
            assert!(parsed.save_to(&path).is_err());
        }
    }

    #[test]
    fn prepare_language_update_preserves_all_fields_and_creates_missing_file() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("nested").join("cant").join("config.json");

        // Missing file defaults to Janet -> already_matches for Janet, creates cleanly for Monty.
        let noop = CantConfig::prepare_language_update(&nested, GuestId::Janet).unwrap();
        assert!(noop.already_matches);
        assert!(!nested.exists());

        let to_monty = CantConfig::prepare_language_update(&nested, GuestId::Monty).unwrap();
        assert!(!to_monty.already_matches);
        to_monty.commit().unwrap();
        assert_eq!(
            CantConfig::load_from(&nested).validated_language().unwrap(),
            GuestId::Monty
        );

        // Rich config with pool, persistence, models, and unknown future keys.
        let rich = serde_json::json!({
            "language": "janet",
            "strict": true,
            "persistence": { "enabled": true, "maxTotalMb": 512 },
            "pool": { "sccache": "auto" },
            "models": { "default": "demo-model", "aliases": ["fast", "deep"] },
            "futureFeature": { "nested": [1, 2, 3], "flag": false }
        });
        std::fs::write(&nested, serde_json::to_string_pretty(&rich).unwrap()).unwrap();

        let update = CantConfig::prepare_language_update(&nested, GuestId::Monty).unwrap();
        assert!(!update.already_matches);
        update.commit().unwrap();

        let parsed: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&nested).unwrap()).unwrap();
        assert_eq!(parsed["language"], "monty");
        assert_eq!(parsed["strict"], true);
        assert_eq!(parsed["persistence"], rich["persistence"]);
        assert_eq!(parsed["pool"], rich["pool"]);
        assert_eq!(parsed["models"], rich["models"]);
        assert_eq!(parsed["futureFeature"], rich["futureFeature"]);
    }

    #[test]
    fn prepare_language_update_rejects_corrupt_or_incomplete_janet_configs_without_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");

        // Corrupt JSON is rejected without touching disk.
        std::fs::write(&path, "{not valid json").unwrap();
        assert!(CantConfig::prepare_language_update(&path, GuestId::Monty).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "{not valid json");

        // Non-object JSON is rejected.
        std::fs::write(&path, "[1, 2, 3]").unwrap();
        assert!(CantConfig::prepare_language_update(&path, GuestId::Monty).is_err());

        // Never let a legacy switch activate mixed mode or collapse duplicate selectors.
        for mixed in [
            r#"{"mixedGuests":true}"#,
            r#"{"mixedGuests":true,"mixedGuests":false}"#,
        ] {
            std::fs::write(&path, mixed).unwrap();
            assert!(CantConfig::prepare_language_update(&path, GuestId::Janet).is_err());
            assert_eq!(std::fs::read_to_string(&path).unwrap(), mixed);
        }

        // Broken pool section fails validation when switching to Janet.
        let bad_pool = r#"{"language":"monty","pool":{"sccache":"bad"}}"#;
        std::fs::write(&path, bad_pool).unwrap();
        assert!(CantConfig::prepare_language_update(&path, GuestId::Janet).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), bad_pool);
    }

    #[cfg(unix)]
    #[test]
    fn prepare_language_update_follows_symlink_and_rejects_dangling_symlink() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real.json");
        let link = dir.path().join("config.json");
        std::fs::write(&real, r#"{"language":"janet","extra":42}"#).unwrap();
        symlink(&real, &link).unwrap();

        let update = CantConfig::prepare_language_update(&link, GuestId::Monty).unwrap();
        assert_eq!(update.target_path(), real.canonicalize().unwrap());
        update.commit().unwrap();
        assert!(std::fs::symlink_metadata(&link)
            .unwrap()
            .file_type()
            .is_symlink());
        let parsed: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&real).unwrap()).unwrap();
        assert_eq!(parsed["language"], "monty");
        assert_eq!(parsed["extra"], 42);

        let dangling = dir.path().join("dangling.json");
        symlink(dir.path().join("missing.json"), &dangling).unwrap();
        assert!(CantConfig::prepare_language_update(&dangling, GuestId::Monty).is_err());
    }

    #[test]
    fn repl_durability_budget_defaults_backwards_compat_and_validation() {
        let defaults = PersistenceConfig::default();
        assert_eq!(defaults.repl_max_snapshot_mb, 64);
        assert_eq!(defaults.repl_inline_checkpoint_max_mb, 8);
        assert_eq!(defaults.repl_idle_checkpoint_delay_ms, 1500);
        assert_eq!(defaults.repl_idle_reap_secs, 1200);
        assert_eq!(defaults.repl_live_memory_mb, 512);
        assert!(defaults.validate().is_ok());
        let b = defaults.repl_budgets();
        assert_eq!(b.max_snapshot_bytes, 64 * 1024 * 1024);
        assert_eq!(b.inline_checkpoint_max_bytes, 8 * 1024 * 1024);
        assert_eq!(
            b.idle_checkpoint_delay,
            std::time::Duration::from_millis(1500)
        );
        assert_eq!(
            b.idle_reap_after,
            Some(std::time::Duration::from_secs(1200))
        );
        assert_eq!(b.live_memory_mb, 512);

        // Existing configs omitting the new fields parse with exact defaults.
        let legacy =
            CantConfig::from_json_str(r#"{"language":"janet","persistence":{"enabled":true}}"#);
        assert!(!legacy.has_parse_errors());
        assert_eq!(legacy.persistence.repl_max_snapshot_mb, 64);
        assert_eq!(legacy.persistence.repl_live_memory_mb, 512);

        // Custom valid values + reap disabled (0).
        let custom = CantConfig::from_json_str(
            r#"{
            "persistence": {
                "replMaxSnapshotMb": 128,
                "replInlineCheckpointMaxMb": 0,
                "replIdleCheckpointDelayMs": 2500,
                "replIdleReapSecs": 0,
                "replLiveMemoryMb": 1024
            }
        }"#,
        );
        assert!(!custom.has_parse_errors());
        let cb = custom.persistence.repl_budgets();
        assert_eq!(cb.max_snapshot_bytes, 128 * 1024 * 1024);
        assert_eq!(cb.inline_checkpoint_max_bytes, 0);
        assert_eq!(
            cb.idle_checkpoint_delay,
            std::time::Duration::from_millis(2500)
        );
        assert_eq!(cb.idle_reap_after, None);
        assert_eq!(cb.live_memory_mb, 1024);

        // Max allowed idle checkpoint delay (60_000 ms) is accepted.
        let max_delay =
            CantConfig::from_json_str(r#"{"persistence":{"replIdleCheckpointDelayMs":60000}}"#);
        assert!(!max_delay.has_parse_errors());
        assert_eq!(
            max_delay.persistence.repl_idle_checkpoint_delay(),
            std::time::Duration::from_millis(60_000)
        );
        // Programmatic out-of-range delay clamps defensively.
        let clamped = PersistenceConfig {
            repl_idle_checkpoint_delay_ms: 999_999,
            ..Default::default()
        };
        assert!(clamped.validate().is_err());
        assert_eq!(
            clamped.repl_idle_checkpoint_delay(),
            std::time::Duration::from_millis(MAX_REPL_IDLE_CHECKPOINT_DELAY_MS)
        );

        // Out-of-range snapshot, idle delay, or live memory values flag ConfigSection::Persistence.
        for bad in [
            r#"{"persistence":{"replMaxSnapshotMb":0}}"#,
            r#"{"persistence":{"replMaxSnapshotMb":257}}"#,
            r#"{"persistence":{"replIdleCheckpointDelayMs":60001}}"#,
            r#"{"persistence":{"replLiveMemoryMb":63}}"#,
            r#"{"persistence":{"replLiveMemoryMb":1025}}"#,
        ] {
            let parsed = CantConfig::from_json_str(bad);
            assert!(parsed.has_parse_error(ConfigSection::Persistence), "{bad}");
            assert!(parsed.has_parse_errors(), "{bad}");
        }
    }

    #[test]
    fn fallback_config_backwards_compat_round_trip_and_validation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");

        // 1. Existing configs without sessions.fallback or llm.fallback* load identically.
        let legacy =
            CantConfig::from_json_str(r#"{"workerDriver":"agy","llm":{"defaultDriver":"agy"}}"#);
        assert!(!legacy.has_parse_errors());
        assert_eq!(legacy.llm.fallback_driver, None);
        assert_eq!(legacy.llm.fallback_model, None);
        assert!(legacy.sessions.is_empty());
        assert_eq!(legacy.validated_session_fallback(), None);

        // 2. Valid llm.fallbackDriver without fallbackModel defaults cleanly, and full config round-trips.
        let only_driver = CantConfig::from_json_str(r#"{"llm":{"fallbackDriver":"pi"}}"#);
        assert!(!only_driver.has_parse_errors());
        assert_eq!(only_driver.llm.fallback_driver, Some(LlmDriver::Pi));
        assert_eq!(only_driver.llm.fallback_model, None);
        assert!(only_driver.validated_llm().is_ok());

        let full = CantConfig::from_json_str(
            r#"{
                "llm": {
                    "defaultDriver": "agy",
                    "defaultModel": "gemini-helium-low",
                    "fallbackDriver": "pi",
                    "fallbackModel": "openai-codex/gpt-6-luna"
                },
                "sessions": {
                    "fallback": {
                        "driver": "pi",
                        "model": "openai-codex/gpt-6.3-astra"
                    }
                }
            }"#,
        );
        assert!(!full.has_parse_errors());
        assert_eq!(full.llm.fallback_driver, Some(LlmDriver::Pi));
        assert_eq!(
            full.llm.fallback_model.as_deref(),
            Some("openai-codex/gpt-6-luna")
        );
        let fb = full.validated_session_fallback().unwrap();
        assert_eq!(fb.driver, "pi");
        assert_eq!(fb.model, "openai-codex/gpt-6.3-astra");
        let round_tripped: CantConfig =
            serde_json::from_str(&serde_json::to_string(&full).unwrap()).unwrap();
        assert_eq!(round_tripped.llm, full.llm);
        assert_eq!(round_tripped.sessions, full.sessions);

        // 3. Invalid llm fallback configs set ConfigSection::Llm, block save, and preserve sessions.
        for bad_llm in [
            r#"{"llm":{"fallbackModel":"gemini-helium-medium"},"sessions":{"fallback":{"driver":"pi","model":"demo/backup"}}}"#,
            r#"{"llm":{"fallbackDriver":"agy","fallbackModel":"   "},"sessions":{"fallback":{"driver":"pi","model":"demo/backup"}}}"#,
            r#"{"llm":{"fallbackDriver":"agy","fallbackModel":"bad\nmodel"},"sessions":{"fallback":{"driver":"pi","model":"demo/backup"}}}"#,
            r#"{"llm":{"fallbackDriver":"agy","fallbackModel":"--flag"},"sessions":{"fallback":{"driver":"pi","model":"demo/backup"}}}"#,
            r#"{"llm":{"fallbackDriver":"pi","fallbackModel":"no-provider-slash"},"sessions":{"fallback":{"driver":"pi","model":"demo/backup"}}}"#,
            r#"{"llm":{"fallbackDriver":"codex"},"sessions":{"fallback":{"driver":"pi","model":"demo/backup"}}}"#,
        ] {
            std::fs::write(&path, bad_llm).unwrap();
            let cfg = CantConfig::load_from(&path);
            assert!(
                cfg.has_parse_error(ConfigSection::Llm),
                "expected llm parse error for {bad_llm}"
            );
            assert!(cfg.validated_llm().is_err(), "{bad_llm}");
            assert!(
                !cfg.has_parse_error(ConfigSection::Sessions),
                "sessions should remain valid for {bad_llm}"
            );
            assert!(cfg.validated_session_fallback().is_some(), "{bad_llm}");
            assert!(cfg.save_to(&path).is_err(), "{bad_llm}");
        }

        // 4. Invalid sessions.fallback configs set ConfigSection::Sessions, block save, and preserve llm.
        for bad_sessions in [
            r#"{"llm":{"fallbackDriver":"pi"},"sessions":{"fallback":{"driver":"unknown","model":"demo/m"}}}"#,
            r#"{"llm":{"fallbackDriver":"pi"},"sessions":{"fallback":{"driver":"pi","model":"   "}}}"#,
            r#"{"llm":{"fallbackDriver":"pi"},"sessions":{"fallback":{"driver":"pi","model":"bad\u0007model"}}}"#,
            r#"{"llm":{"fallbackDriver":"pi"},"sessions":{"fallback":{"driver":"agy","model":"--evil"}}}"#,
            r#"{"llm":{"fallbackDriver":"pi"},"sessions":{"fallback":{"driver":"pi","model":"demo/m","extra":true}}}"#,
            r#"{"llm":{"fallbackDriver":"pi"},"sessions":{"unknownKey":1}}"#,
        ] {
            std::fs::write(&path, bad_sessions).unwrap();
            let cfg = CantConfig::load_from(&path);
            assert!(
                cfg.has_parse_error(ConfigSection::Sessions),
                "expected sessions parse error for {bad_sessions}"
            );
            assert!(cfg.validated_sessions().is_err(), "{bad_sessions}");
            assert_eq!(cfg.validated_session_fallback(), None, "{bad_sessions}");
            assert!(
                !cfg.has_parse_error(ConfigSection::Llm),
                "llm should remain valid for {bad_sessions}"
            );
            assert!(cfg.validated_llm().is_ok(), "{bad_sessions}");
            assert!(cfg.save_to(&path).is_err(), "{bad_sessions}");
        }
    }

    #[test]
    fn http_node_listen_and_pool_repo_key_validation() {
        let mut http = HttpConfig::default();
        assert!(http.require_pq_kx());
        http.node_listen = Some("0.0.0.0:9443".into());
        assert!(http.validate().is_ok());
        assert_eq!(
            http.resolved_node_listen().unwrap(),
            Some("0.0.0.0:9443".parse().unwrap())
        );

        // Cert without key (and vice versa) must fail validation.
        http.node_tls_cert = Some(PathBuf::from("/workspace/demo/cert.pem"));
        assert!(http.validate().is_err());
        http.node_tls_key = Some(PathBuf::from("/workspace/demo/key.pem"));
        assert!(http.validate().is_ok());

        // Pool RepoKey defaults from basename and rejects duplicates.
        let tmp = tempfile::tempdir().unwrap();
        let alpha_a = tmp.path().join("a/alpha");
        let alpha_b = tmp.path().join("b/alpha");
        std::fs::create_dir_all(&alpha_a).unwrap();
        std::fs::create_dir_all(&alpha_b).unwrap();
        let alpha_a = alpha_a.canonicalize().unwrap();
        let alpha_b = alpha_b.canonicalize().unwrap();
        let mut repos = BTreeMap::new();
        repos.insert(alpha_a, RepoPoolConfig::default());
        repos.insert(alpha_b.clone(), RepoPoolConfig::default());
        let pool = PoolConfig {
            repos,
            ..Default::default()
        };
        assert!(pool.validate_detailed().is_err());

        let mut distinct = pool;
        distinct.repos.get_mut(&alpha_b).unwrap().key =
            Some(cant_protocol::daemon::RepoKey::parse("alpha-alt").unwrap());
        assert!(distinct.validate_detailed().is_ok());
    }
}
