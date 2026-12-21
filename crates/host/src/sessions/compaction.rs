//! Self-adapting 3-tier context compaction ceiling resolution and drop calibration.
//!
//! Strict resolution order per emitted `ContextUsage` sample:
//! 1. **Wire** — explicit ceiling advertised by a harness over its protocol.
//! 2. **Config** — driver-native configuration/formula (`pi` settings.json + `modelOverrides`,
//!    `codex` config.toml). Authoritative whenever resolved.
//! 3. **Observed** — version-keyed automatic calibration from sharp exact-usage drops or explicit
//!    harness auto-compaction events, persisted in SQLite (`context_compaction_ceilings`), used
//!    when neither `Wire` nor `Config` applies.

use super::driver::InteractiveDriver;
use cant_protocol::daemon::{CompactionCeilingSource, ContextUsage, ContextUsageSource};
use serde_json::Value;
use std::collections::HashMap;
use std::ffi::OsStr;
use std::io::Read;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::time::timeout;

/// Pi's built-in default compaction reserve tokens when `compaction.reserveTokens` is unset.
pub(crate) const DEFAULT_PI_RESERVE_TOKENS: u64 = 16_384;
/// Codex's built-in default auto-compaction ceiling share of `context_window`.
pub(crate) const CODEX_DEFAULT_CEILING_PCT: u64 = 90;
/// Minimum prior exact peak required before a drop can calibrate an observed ceiling.
pub(crate) const MIN_CALIBRATION_PEAK_TOKENS: u64 = 50_000;
/// Minimum absolute token drop required to count as a harness compaction event.
pub(crate) const MIN_CALIBRATION_DROP_TOKENS: u64 = 30_000;
/// Post-compaction usage must fall strictly below this percentage of the prior peak.
pub(crate) const CALIBRATION_DROP_RATIO_PCT: u64 = 60;
/// Fallback `driver_version` key when a harness neither reports a version nor responds to `--version`.
pub(crate) const UNKNOWN_DRIVER_VERSION: &str = "unknown";

const MAX_CONFIG_FILE_BYTES: u64 = 256 * 1024;
const VERSION_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_VERSION_STDOUT_BYTES: usize = 64 * 1024;
const MAX_VERSION_LINE_LEN: usize = 128;

/// Injectable filesystem roots for Tier 2 driver config discovery so tests never read real `$HOME`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct CompactionConfigRoots {
    home_dir: Option<PathBuf>,
    explicit_pi_agent_dir: Option<PathBuf>,
    explicit_codex_home: Option<PathBuf>,
}

impl CompactionConfigRoots {
    #[cfg(test)]
    pub(crate) fn empty() -> Self {
        Self::default()
    }

    #[cfg(not(test))]
    pub(crate) fn from_env() -> Self {
        let home_dir = std::env::var_os("HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let explicit_pi_agent_dir = std::env::var_os("PI_CODING_AGENT_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let explicit_codex_home = std::env::var_os("CODEX_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        Self {
            home_dir,
            explicit_pi_agent_dir,
            explicit_codex_home,
        }
    }

    pub(crate) fn default_for_runtime() -> Self {
        #[cfg(test)]
        {
            Self::empty()
        }
        #[cfg(not(test))]
        {
            Self::from_env()
        }
    }

    #[cfg(test)]
    pub(crate) fn from_home(home: impl Into<PathBuf>) -> Self {
        Self {
            home_dir: Some(home.into()),
            explicit_pi_agent_dir: None,
            explicit_codex_home: None,
        }
    }

    fn pi_global_settings_path(&self) -> Option<PathBuf> {
        if let Some(dir) = &self.explicit_pi_agent_dir {
            return Some(dir.join("settings.json"));
        }
        self.home_dir
            .as_ref()
            .map(|h| h.join(".pi").join("agent").join("settings.json"))
    }

    fn codex_config_path(&self) -> Option<PathBuf> {
        if let Some(dir) = &self.explicit_codex_home {
            return Some(dir.join("config.toml"));
        }
        self.home_dir
            .as_ref()
            .map(|h| h.join(".codex").join("config.toml"))
    }
}

/// Snapshot of a driver's Tier 2 native compaction configuration, resolved once per handle init.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DriverCompactionConfig {
    Pi {
        enabled: bool,
        reserve_tokens: u64,
        /// Per-model reserve overrides (`compaction.modelOverrides`), keyed by exact provider/id.
        model_overrides: HashMap<String, u64>,
    },
    Codex {
        auto_compact_token_limit: Option<u64>,
    },
    None,
}

impl DriverCompactionConfig {
    /// Honor explicit `autoCompactionEnabled: false` reported by a live Pi RPC `get_state` probe.
    pub(crate) fn apply_driver_auto_compaction_flag(
        &mut self,
        auto_compaction_enabled: Option<bool>,
    ) {
        if auto_compaction_enabled == Some(false) {
            if let Self::Pi { enabled, .. } = self {
                *enabled = false;
            }
        }
    }

    /// Compute the Tier 2 config/formula ceiling for `context_window` and optional observed `model`.
    pub(crate) fn ceiling_for_window(
        &self,
        context_window: NonZeroU64,
        model: Option<&str>,
    ) -> Option<NonZeroU64> {
        let w = context_window.get();
        match self {
            Self::Pi {
                enabled,
                reserve_tokens,
                model_overrides,
            } => {
                if !*enabled {
                    return None;
                }
                let effective_reserve = model
                    .and_then(|id| model_overrides.get(id))
                    .copied()
                    .unwrap_or(*reserve_tokens);
                if effective_reserve >= w {
                    return None;
                }
                NonZeroU64::new(w - effective_reserve)
            }
            Self::Codex {
                auto_compact_token_limit,
            } => {
                let default_ceiling =
                    ((w as u128 * CODEX_DEFAULT_CEILING_PCT as u128) / 100) as u64;
                let effective = match auto_compact_token_limit.filter(|&lim| lim > 0) {
                    Some(lim) => default_ceiling.min(lim),
                    None => default_ceiling,
                };
                NonZeroU64::new(effective.min(w))
            }
            Self::None => None,
        }
    }
}

/// Load Tier 2 compaction configuration for `driver` (blocking filesystem read; offload off Tokio).
pub(super) fn load_driver_compaction_config(
    driver: InteractiveDriver,
    roots: &CompactionConfigRoots,
    cwd: &Path,
) -> DriverCompactionConfig {
    match driver {
        InteractiveDriver::Pi => load_pi_compaction_config(roots, cwd),
        InteractiveDriver::Codex => load_codex_compaction_config(roots),
        InteractiveDriver::Agy => DriverCompactionConfig::None,
    }
}

fn load_pi_compaction_config(roots: &CompactionConfigRoots, cwd: &Path) -> DriverCompactionConfig {
    let mut enabled = true;
    let mut reserve_tokens = DEFAULT_PI_RESERVE_TOKENS;
    let mut model_overrides = HashMap::new();

    if let Some(global_path) = roots.pi_global_settings_path() {
        apply_pi_settings_file(
            &global_path,
            &mut enabled,
            &mut reserve_tokens,
            &mut model_overrides,
        );
    }
    let project_path = cwd.join(".pi").join("settings.json");
    apply_pi_settings_file(
        &project_path,
        &mut enabled,
        &mut reserve_tokens,
        &mut model_overrides,
    );

    DriverCompactionConfig::Pi {
        enabled,
        reserve_tokens,
        model_overrides,
    }
}

fn apply_pi_settings_file(
    path: &Path,
    enabled: &mut bool,
    reserve_tokens: &mut u64,
    model_overrides: &mut HashMap<String, u64>,
) {
    let Some(raw) = read_bounded_utf8(path) else {
        return;
    };
    let trimmed = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
    let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
        return;
    };
    let Some(compaction) = val.get("compaction").and_then(Value::as_object) else {
        return;
    };
    if let Some(en) = compaction.get("enabled").and_then(Value::as_bool) {
        *enabled = en;
    }
    if let Some(rt) = compaction
        .get("reserveTokens")
        .or_else(|| compaction.get("reserve_tokens"))
        .and_then(Value::as_u64)
    {
        *reserve_tokens = rt;
    }
    if let Some(overrides) = compaction.get("modelOverrides").and_then(Value::as_object) {
        for (key, entry) in overrides {
            if !key.contains('/') {
                continue;
            }
            if let Some(rt) = entry.get("reserveTokens").and_then(Value::as_u64) {
                model_overrides.insert(key.clone(), rt);
            }
        }
    }
}

fn load_codex_compaction_config(roots: &CompactionConfigRoots) -> DriverCompactionConfig {
    let auto_compact_token_limit = roots
        .codex_config_path()
        .as_deref()
        .and_then(read_bounded_utf8)
        .and_then(|raw| parse_codex_auto_compact_limit(&raw));
    DriverCompactionConfig::Codex {
        auto_compact_token_limit,
    }
}

/// Read a bounded UTF-8 regular file without blocking on FIFOs or non-regular devices.
fn read_bounded_utf8(path: &Path) -> Option<String> {
    #[cfg(unix)]
    let file = {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)
            .ok()?
    };
    #[cfg(not(unix))]
    let file = std::fs::File::open(path).ok()?;

    let meta = file.metadata().ok()?;
    if !meta.is_file() {
        return None;
    }
    let mut out = String::new();
    let mut limited = file.take(MAX_CONFIG_FILE_BYTES + 1);
    limited.read_to_string(&mut out).ok()?;
    if out.len() as u64 > MAX_CONFIG_FILE_BYTES {
        return None;
    }
    Some(out)
}

/// Lightweight root-table TOML extractor for Codex's `model_auto_compact_token_limit`.
///
/// Only scans root-level assignments before the first `[table]` header, skipping comments and
/// multiline string blocks (`"""..."""` / `'''...'''`). Returns `None` when absent, non-positive,
/// or unparseable.
pub(crate) fn parse_codex_auto_compact_limit(raw: &str) -> Option<u64> {
    let content = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let mut in_multiline: Option<&'static str> = None;
    let mut found: Option<u64> = None;

    for line in content.lines() {
        if in_multiline.is_some() {
            in_multiline = next_multiline_state(line, in_multiline);
            continue;
        }

        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if trimmed.starts_with('[') {
            // Entered a TOML table/array-table section; root-level keys are finished.
            break;
        }

        if let Some((raw_key, raw_val)) = trimmed.split_once('=') {
            let key = raw_key.trim().trim_matches('"').trim_matches('\'').trim();
            let val_trimmed = raw_val.trim();
            in_multiline = next_multiline_state(val_trimmed, None);
            if key == "model_auto_compact_token_limit" {
                let value_part = val_trimmed.split('#').next().unwrap_or("").trim();
                found = parse_toml_positive_u64(value_part);
            }
        }
    }

    found
}

fn next_multiline_state(s: &str, mut state: Option<&'static str>) -> Option<&'static str> {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(delim) = state {
            if delim == "\"\"\"" && bytes[i] == b'\\' {
                i += 2;
                continue;
            }
            if bytes[i..].starts_with(delim.as_bytes()) {
                state = None;
                i += 3;
                continue;
            }
            i += 1;
            continue;
        }
        match bytes[i] {
            b'#' => break,
            b'"' if bytes[i..].starts_with(b"\"\"\"") => {
                state = Some("\"\"\"");
                i += 3;
            }
            b'\'' if bytes[i..].starts_with(b"'''") => {
                state = Some("'''");
                i += 3;
            }
            b'"' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\\' {
                        i += 2;
                        continue;
                    }
                    if bytes[i] == b'"' {
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'\'' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'\'' {
                    i += 1;
                }
                if i < bytes.len() {
                    i += 1;
                }
            }
            _ => i += 1,
        }
    }
    state
}

fn parse_toml_positive_u64(raw: &str) -> Option<u64> {
    let s = raw.strip_prefix('+').unwrap_or(raw);
    if s.is_empty() || s.starts_with('_') || s.ends_with('_') || s.contains("__") {
        return None;
    }
    if !s.bytes().all(|b| b.is_ascii_digit() || b == b'_') {
        return None;
    }
    let compact: String = s.chars().filter(|&c| c != '_').collect();
    compact.parse::<u64>().ok().filter(|&v| v > 0)
}

/// Resolve the effective compaction ceiling in strict 3-tier order: `Wire > Config > Observed`.
///
/// - Tier 1 (`Wire`): authoritative whenever present on `usage`, clamped to `usage.context_window`.
/// - Tier 2 (`Config`): authoritative whenever driver-native config/formula resolves, preventing
///   stale global `Observed` entries from trapping raised or per-project config ceilings.
/// - Tier 3 (`Observed`): version-keyed automatic calibration backup (and primary for drivers
///   without native config such as `agy`).
pub(crate) fn resolve_effective_ceiling(
    usage: &ContextUsage,
    config: &DriverCompactionConfig,
    observed: Option<NonZeroU64>,
) -> Option<(NonZeroU64, CompactionCeilingSource)> {
    let window = usage.context_window;
    if let (Some(wire), Some(CompactionCeilingSource::Wire)) =
        (usage.compaction_ceiling, usage.compaction_ceiling_source)
    {
        return Some((wire.min(window), CompactionCeilingSource::Wire));
    }

    if let Some(cfg) = config.ceiling_for_window(window, usage.model.as_deref()) {
        return Some((cfg.min(window), CompactionCeilingSource::Config));
    }

    observed.map(|obs| (obs.min(window), CompactionCeilingSource::Observed))
}

/// True when a user/caller prompt invokes an explicit manual compaction or conversation reset
/// (`/compact`, `/clear`, or `/new`, case-insensitive, followed by end-of-string or whitespace).
pub(crate) fn is_manual_compact_prompt(prompt: &str) -> bool {
    let trimmed = prompt.trim_start();
    for cmd in ["/compact", "/clear", "/new"] {
        if let Some(rest) = trimmed
            .get(..cmd.len())
            .filter(|prefix| prefix.eq_ignore_ascii_case(cmd))
            .map(|_| &trimmed[cmd.len()..])
        {
            if rest.is_empty() || rest.starts_with(char::is_whitespace) {
                return true;
            }
        }
    }
    false
}

/// Action returned by [`CompactionPeakTracker::on_exact_sample`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PeakSampleAction {
    None,
    CalibrateObserved {
        model: String,
        context_window: u64,
        ceiling_tokens: u64,
    },
    MaybeBumpObserved {
        model: String,
        context_window: u64,
        used_tokens: u64,
    },
}

/// Per-handle tracker that observes `Exact` context-usage peaks across mid-turn and cross-turn
/// updates to calibrate Tier 3 `Observed` ceilings on sharp drops or explicit auto-compaction.
#[derive(Debug, Default, Clone)]
pub(crate) struct CompactionPeakTracker {
    peak_exact_used: Option<u64>,
    peak_model: Option<String>,
    peak_window: Option<u64>,
}

impl CompactionPeakTracker {
    /// Seed initial peak state from a preserved `Exact` usage sample on confirmed native resume.
    pub(crate) fn seed_from_preserved_usage(&mut self, usage: &ContextUsage) {
        if usage.source != ContextUsageSource::Exact {
            return;
        }
        let Some(model) = usage
            .model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return;
        };
        self.peak_model = Some(model.to_string());
        self.peak_window = Some(usage.context_window.get());
        self.peak_exact_used = Some(usage.used_tokens);
    }

    /// Clear peak state at the start of an explicit manual `/compact`, `/clear`, or `/new` turn.
    pub(crate) fn on_manual_compact_turn_start(&mut self) {
        self.reset();
    }

    /// Clear only the active peak (e.g. when a harness authoritatively clears usage to `None`).
    pub(crate) fn clear_peak(&mut self) {
        self.peak_exact_used = None;
    }

    /// Reset all tracked peak state (fresh handle start, confirmed `set_model`, or Cant rotation).
    pub(crate) fn reset(&mut self) {
        self.peak_exact_used = None;
        self.peak_model = None;
        self.peak_window = None;
    }

    /// An estimate can disprove the previous window, but cannot supply an exact peak.
    pub(crate) fn on_estimated_window(&mut self, window: u64) {
        if self.peak_window.is_some_and(|previous| previous != window) {
            self.reset();
        }
    }

    /// Process an `Exact` context-usage sample.
    pub(crate) fn on_exact_sample(
        &mut self,
        used: u64,
        window: u64,
        model: Option<&str>,
        is_manual_compact_turn: bool,
    ) -> PeakSampleAction {
        // Never seed or calibrate from exact samples emitted during a manual /compact, /clear, or
        // /new turn; otherwise a pre-compact sample on the manual turn would arm a false drop on
        // the next non-manual turn.
        if is_manual_compact_turn {
            self.reset();
            return PeakSampleAction::None;
        }

        let Some(model) = model.map(str::trim).filter(|s| !s.is_empty()) else {
            self.reset();
            return PeakSampleAction::None;
        };

        let same_context =
            self.peak_model.as_deref() == Some(model) && self.peak_window == Some(window);
        if !same_context {
            self.peak_model = Some(model.to_string());
            self.peak_window = Some(window);
            self.peak_exact_used = Some(used);
            return if used > 0 && used <= window {
                PeakSampleAction::MaybeBumpObserved {
                    model: model.to_string(),
                    context_window: window,
                    used_tokens: used,
                }
            } else {
                PeakSampleAction::None
            };
        }

        if let Some(peak) = self.peak_exact_used {
            let strict_ratio_drop =
                (used as u128) * 100 < (peak as u128) * (CALIBRATION_DROP_RATIO_PCT as u128);
            if peak >= MIN_CALIBRATION_PEAK_TOKENS
                && strict_ratio_drop
                && peak.saturating_sub(used) >= MIN_CALIBRATION_DROP_TOKENS
            {
                let ceiling_tokens = peak.min(window);
                self.peak_exact_used = Some(used);
                if ceiling_tokens > 0 {
                    return PeakSampleAction::CalibrateObserved {
                        model: model.to_string(),
                        context_window: window,
                        ceiling_tokens,
                    };
                }
                return PeakSampleAction::None;
            }
        }

        self.peak_exact_used = Some(self.peak_exact_used.map_or(used, |p| p.max(used)));
        if used > 0 && used <= window {
            PeakSampleAction::MaybeBumpObserved {
                model: model.to_string(),
                context_window: window,
                used_tokens: used,
            }
        } else {
            PeakSampleAction::None
        }
    }

    /// Process an explicit harness auto-compaction signal (e.g. Pi `compaction_end` threshold/overflow).
    ///
    /// Returns `Some((model, context_window, ceiling_tokens))` when calibration qualifies.
    pub(crate) fn on_harness_auto_compacted(
        &mut self,
        is_manual_compact_turn: bool,
    ) -> Option<(String, u64, u64)> {
        let peak = self.peak_exact_used.take();
        if is_manual_compact_turn {
            self.reset();
            return None;
        }
        let peak = peak?;
        let model = self.peak_model.as_ref()?;
        let window = self.peak_window?;
        if peak < MIN_CALIBRATION_PEAK_TOKENS || window == 0 {
            return None;
        }
        let ceiling_tokens = peak.min(window);
        (ceiling_tokens > 0).then(|| (model.clone(), window, ceiling_tokens))
    }
}

/// Probe a driver executable's `--version` asynchronously with a bounded stdout read and timeout.
pub(crate) async fn probe_cli_version(program: &OsStr) -> Option<String> {
    let mut cmd = Command::new(program);
    cmd.arg("--version")
        .env_remove("CANT_REPL_LAUNCH")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let mut child = cmd.spawn().ok()?;
    let stdout = child.stdout.take()?;

    let fut = async {
        let mut buf = Vec::new();
        let mut limited = stdout.take((MAX_VERSION_STDOUT_BYTES + 1) as u64);
        limited.read_to_end(&mut buf).await.ok()?;
        if buf.len() > MAX_VERSION_STDOUT_BYTES {
            let _ = child.kill().await;
            return None;
        }
        let status = child.wait().await.ok()?;
        if !status.success() {
            return None;
        }
        let text = String::from_utf8_lossy(&buf);
        text.lines()
            .map(str::trim)
            .find(|line| {
                !line.is_empty() && !line.starts_with('{') && line.len() <= MAX_VERSION_LINE_LEN
            })
            .map(ToString::to_string)
    };

    timeout(VERSION_PROBE_TIMEOUT, fut).await.ok().flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nz(v: u64) -> NonZeroU64 {
        NonZeroU64::new(v).unwrap()
    }

    #[test]
    fn pi_config_defaults_overrides_model_overrides_bom_and_disabled() {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let roots = CompactionConfigRoots::from_home(home.path());

        // Missing files -> default enabled=true, reserveTokens=16384.
        let cfg = load_driver_compaction_config(InteractiveDriver::Pi, &roots, cwd.path());
        assert_eq!(
            cfg,
            DriverCompactionConfig::Pi {
                enabled: true,
                reserve_tokens: 16_384,
                model_overrides: HashMap::new(),
            }
        );
        assert_eq!(cfg.ceiling_for_window(nz(200_000), None), Some(nz(183_616)));

        // Global settings with UTF-8 BOM, reserveTokens, and per-model overrides.
        let global_dir = home.path().join(".pi").join("agent");
        std::fs::create_dir_all(&global_dir).unwrap();
        std::fs::write(
            global_dir.join("settings.json"),
            concat!(
                "\u{feff}",
                r#"{"compaction":{"enabled":true,"reserveTokens":24000,"modelOverrides":{
                "demo/alpha":{"reserveTokens":40000},"demo/Alpha":{"reserveTokens":45000},
                "beta":{"reserveTokens":12000},"demo/gamma":9000
            }}}"#
            ),
        )
        .unwrap();
        let cfg = load_driver_compaction_config(InteractiveDriver::Pi, &roots, cwd.path());
        assert_eq!(
            cfg.ceiling_for_window(nz(200_000), Some("demo/alpha")),
            Some(nz(160_000))
        );
        assert_eq!(
            cfg.ceiling_for_window(nz(200_000), Some("other-provider/beta")),
            Some(nz(176_000))
        );
        assert_eq!(
            cfg.ceiling_for_window(nz(200_000), Some("demo/Alpha")),
            Some(nz(155_000))
        );
        assert_eq!(
            cfg.ceiling_for_window(nz(200_000), Some("Demo/alpha")),
            Some(nz(176_000))
        );
        assert_eq!(
            cfg.ceiling_for_window(nz(200_000), Some("demo/gamma")),
            Some(nz(176_000))
        );

        assert_eq!(
            cfg.ceiling_for_window(nz(200_000), Some("beta")),
            Some(nz(176_000))
        );

        // Project settings (also UTF-8 BOM) override general reserveTokens & one model override
        // while preserving global overrides for other models.
        let proj_dir = cwd.path().join(".pi");
        std::fs::create_dir_all(&proj_dir).unwrap();
        std::fs::write(
            proj_dir.join("settings.json"),
            "\u{feff}{\"compaction\":{\"reserveTokens\":32000,\"modelOverrides\":{\"demo/alpha\":{\"reserveTokens\":50000}}}}",
        )
        .unwrap();
        let mut cfg = load_driver_compaction_config(InteractiveDriver::Pi, &roots, cwd.path());
        assert_eq!(
            cfg.ceiling_for_window(nz(200_000), Some("demo/alpha")),
            Some(nz(150_000))
        );
        assert_eq!(
            cfg.ceiling_for_window(nz(200_000), Some("demo/beta")),
            Some(nz(168_000))
        );
        assert_eq!(
            cfg.ceiling_for_window(nz(200_000), Some("demo/Alpha")),
            Some(nz(155_000))
        );
        assert_eq!(
            cfg.ceiling_for_window(nz(200_000), Some("demo/gamma")),
            Some(nz(168_000))
        );

        // Explicit autoCompactionEnabled: false from Pi RPC get_state disables Tier 2 config.
        cfg.apply_driver_auto_compaction_flag(Some(false));
        assert_eq!(
            cfg.ceiling_for_window(nz(200_000), Some("demo/alpha")),
            None
        );

        // Project disables compaction -> ceiling is None.
        std::fs::write(
            proj_dir.join("settings.json"),
            r#"{"compaction":{"enabled":false}}"#,
        )
        .unwrap();
        let cfg = load_driver_compaction_config(InteractiveDriver::Pi, &roots, cwd.path());
        assert_eq!(cfg.ceiling_for_window(nz(200_000), None), None);

        // reserveTokens >= context_window -> ceiling is None.
        let huge = DriverCompactionConfig::Pi {
            enabled: true,
            reserve_tokens: 200_000,
            model_overrides: HashMap::new(),
        };
        assert_eq!(huge.ceiling_for_window(nz(200_000), None), None);
    }

    #[test]
    fn codex_config_default_and_toml_limit_clamping() {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let roots = CompactionConfigRoots::from_home(home.path());

        // Missing config.toml -> default 90%.
        let cfg = load_driver_compaction_config(InteractiveDriver::Codex, &roots, cwd.path());
        assert_eq!(cfg.ceiling_for_window(nz(200_000), None), Some(nz(180_000)));

        // Lower explicit limit clamps below 90% (including UTF-8 multiline string before key).
        let codex_dir = home.path().join(".codex");
        std::fs::create_dir_all(&codex_dir).unwrap();
        std::fs::write(
            codex_dir.join("config.toml"),
            r#"
# Codex settings — UTF-8 café 🚀
developer_instructions = """
[not_a_section]
escaped \"\"\" quote
model_auto_compact_token_limit = 999
"""
model_auto_compact_token_limit = 150_000 # inline comment

[profiles.demo]
model_auto_compact_token_limit = 42_000
"#,
        )
        .unwrap();
        let cfg = load_driver_compaction_config(InteractiveDriver::Codex, &roots, cwd.path());
        assert_eq!(
            cfg,
            DriverCompactionConfig::Codex {
                auto_compact_token_limit: Some(150_000)
            }
        );
        assert_eq!(cfg.ceiling_for_window(nz(200_000), None), Some(nz(150_000)));

        // Higher explicit limit is still capped at 90% default.
        std::fs::write(
            codex_dir.join("config.toml"),
            "model_auto_compact_token_limit = 195_000\n",
        )
        .unwrap();
        let cfg = load_driver_compaction_config(InteractiveDriver::Codex, &roots, cwd.path());
        assert_eq!(cfg.ceiling_for_window(nz(200_000), None), Some(nz(180_000)));

        // Non-root key under [section] is ignored.
        std::fs::write(
            codex_dir.join("config.toml"),
            "[section]\nmodel_auto_compact_token_limit = 100_000\n",
        )
        .unwrap();
        let cfg = load_driver_compaction_config(InteractiveDriver::Codex, &roots, cwd.path());
        assert_eq!(
            cfg,
            DriverCompactionConfig::Codex {
                auto_compact_token_limit: None
            }
        );
        assert_eq!(cfg.ceiling_for_window(nz(200_000), None), Some(nz(180_000)));
    }

    #[cfg(unix)]
    #[test]
    fn non_regular_fifo_config_file_is_skipped_without_blocking() {
        let cwd = tempfile::tempdir().unwrap();
        let pi_dir = cwd.path().join(".pi");
        std::fs::create_dir_all(&pi_dir).unwrap();
        let fifo = pi_dir.join("settings.json");
        let c_path = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
        let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo failed");

        let roots = CompactionConfigRoots::empty();
        // Must return immediately with defaults instead of hanging on FIFO open/read.
        let cfg = load_driver_compaction_config(InteractiveDriver::Pi, &roots, cwd.path());
        assert_eq!(
            cfg,
            DriverCompactionConfig::Pi {
                enabled: true,
                reserve_tokens: DEFAULT_PI_RESERVE_TOKENS,
                model_overrides: HashMap::new(),
            }
        );
    }

    #[test]
    fn agy_config_returns_none_and_strict_3tier_precedence_holds() {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let roots = CompactionConfigRoots::from_home(home.path());
        assert_eq!(
            load_driver_compaction_config(InteractiveDriver::Agy, &roots, cwd.path()),
            DriverCompactionConfig::None
        );

        let base =
            ContextUsage::new(100_000, 200_000, ContextUsageSource::Exact, 1, Some(1)).unwrap();
        let cfg = DriverCompactionConfig::Codex {
            auto_compact_token_limit: None,
        }; // 180k

        // Tier 1 Wire beats both Config (180k) and Observed (90k).
        let with_wire = base
            .clone()
            .with_compaction_ceiling(nz(170_000), CompactionCeilingSource::Wire);
        assert_eq!(
            resolve_effective_ceiling(&with_wire, &cfg, Some(nz(90_000))),
            Some((nz(170_000), CompactionCeilingSource::Wire))
        );

        // Tier 2 Config beats Observed even when Observed is lower (prevents stale global Observed
        // rows from trapping raised or per-project config ceilings).
        assert_eq!(
            resolve_effective_ceiling(&base, &cfg, Some(nz(90_000))),
            Some((nz(180_000), CompactionCeilingSource::Config))
        );
        assert_eq!(
            resolve_effective_ceiling(&base, &cfg, Some(nz(190_000))),
            Some((nz(180_000), CompactionCeilingSource::Config))
        );

        // Agy (Config=None) uses Tier 3 Observed when present, else None.
        assert_eq!(
            resolve_effective_ceiling(&base, &DriverCompactionConfig::None, Some(nz(150_000))),
            Some((nz(150_000), CompactionCeilingSource::Observed))
        );
        assert_eq!(
            resolve_effective_ceiling(&base, &DriverCompactionConfig::None, None),
            None
        );
    }

    #[test]
    fn manual_compact_prompt_detection() {
        for yes in [
            "/compact",
            "  /compact",
            "/COMPACT keep tests",
            "/clear",
            "\n\t/clear  ",
            "/new",
            "/New\nstart fresh",
        ] {
            assert!(is_manual_compact_prompt(yes), "expected true for {yes:?}");
        }
        for no in [
            "",
            "please /compact",
            "/compaction",
            "/cleared",
            "/newly",
            "hello world",
            "🚀 /compact",
        ] {
            assert!(!is_manual_compact_prompt(no), "expected false for {no:?}");
        }
    }

    #[test]
    fn peak_tracker_calibrates_exact_ratio_boundaries_and_never_rearms_on_manual_turns() {
        let mut t = CompactionPeakTracker::default();

        // Exact fractional ratio boundary: peak=75_001, used=45_000 -> 45000*100=4_500_000 < 75001*60=4_500_060
        // and drop=30_001 >= 30_000 -> MUST calibrate!
        t.on_exact_sample(75_001, 1_000_000, Some("demo-model"), false);
        assert_eq!(
            t.on_exact_sample(45_000, 1_000_000, Some("demo-model"), false),
            PeakSampleAction::CalibrateObserved {
                model: "demo-model".into(),
                context_window: 1_000_000,
                ceiling_tokens: 75_001,
            }
        );

        // Exact 60% equality: peak=100_000, used=60_000 -> 60000*100 == 100000*60 -> MUST NOT calibrate!
        t.reset();
        t.on_exact_sample(100_000, 1_000_000, Some("demo-model"), false);
        assert_eq!(
            t.on_exact_sample(60_000, 1_000_000, Some("demo-model"), false),
            PeakSampleAction::MaybeBumpObserved {
                model: "demo-model".into(),
                context_window: 1_000_000,
                used_tokens: 60_000,
            }
        );

        // Exact 1-token-below-60%: peak=100_000, used=59_999 -> MUST calibrate!
        assert_eq!(
            t.on_exact_sample(59_999, 1_000_000, Some("demo-model"), false),
            PeakSampleAction::CalibrateObserved {
                model: "demo-model".into(),
                context_window: 1_000_000,
                ceiling_tokens: 100_000,
            }
        );

        // Manual compact turn emitting pre-compact 180k MUST NOT re-arm peak for next turn's 25k!
        t.reset();
        t.on_exact_sample(180_000, 1_000_000, Some("demo-model"), false);
        t.on_manual_compact_turn_start();
        assert_eq!(
            t.on_exact_sample(180_000, 1_000_000, Some("demo-model"), true),
            PeakSampleAction::None
        );
        // Next normal turn reports post-compaction 25k -> primes peak cleanly, NO calibration!
        assert_eq!(
            t.on_exact_sample(25_000, 1_000_000, Some("demo-model"), false),
            PeakSampleAction::MaybeBumpObserved {
                model: "demo-model".into(),
                context_window: 1_000_000,
                used_tokens: 25_000,
            }
        );

        // Small absolute drop (< 30k: 55k -> 26k, drop=29k) must NOT calibrate.
        t.reset();
        t.on_exact_sample(55_000, 1_000_000, Some("demo-model"), false);
        assert_eq!(
            t.on_exact_sample(26_000, 1_000_000, Some("demo-model"), false),
            PeakSampleAction::MaybeBumpObserved {
                model: "demo-model".into(),
                context_window: 1_000_000,
                used_tokens: 26_000,
            }
        );

        // Explicit HarnessAutoCompacted calibrates when peak >= 50k and resets peak.
        t.reset();
        t.on_exact_sample(165_000, 200_000, Some("demo-pi-model"), false);
        assert_eq!(
            t.on_harness_auto_compacted(false),
            Some(("demo-pi-model".into(), 200_000, 165_000))
        );
        assert_eq!(t.on_harness_auto_compacted(false), None);
    }
}
