//! Unified cross-harness model catalog discovery (`agy`, `pi`, `codex`).
//!
//! Discovers available models from local harness sources (`pi --list-models`,
//! `~/.codex/models_cache.json`, and `agy` ACP session metadata), normalizes
//! overlapping model slugs into single `CatalogModel` entries, and caches
//! external probe results with a short TTL.

use cant_protocol::daemon::{CatalogModel, HarnessModelSupport, ModelOption};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tokio::process::Command;
use tokio::sync::Mutex;
use tokio::time::timeout;

const EXTERNAL_CACHE_TTL: Duration = Duration::from_secs(300);
const PI_PROBE_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Debug, Clone)]
pub(crate) struct DiscoveredModel {
    pub canonical_id: String,
    pub label: String,
    pub description: Option<String>,
    pub support: HarnessModelSupport,
}

#[derive(Default)]
struct CachedExternal {
    fetched_at: Option<Instant>,
    entries: Vec<DiscoveredModel>,
}

/// Async cache for external harness model probes (`pi` + `codex`).
#[derive(Default)]
pub struct ModelCatalogCache {
    external: Mutex<CachedExternal>,
}

impl ModelCatalogCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Return the merged cross-harness model catalog, merging live/persisted `agy`
    /// models with cached (or refreshed) `pi` and `codex` probe results.
    pub async fn list_models(
        &self,
        agy_models: Vec<ModelOption>,
        refresh: bool,
    ) -> Vec<CatalogModel> {
        self.list_models_with_probes(agy_models, refresh, true)
            .await
    }

    pub(crate) async fn list_models_with_probes(
        &self,
        agy_models: Vec<ModelOption>,
        refresh: bool,
        probe_pi: bool,
    ) -> Vec<CatalogModel> {
        let external = {
            let mut guard = self.external.lock().await;
            let stale = refresh
                || guard
                    .fetched_at
                    .is_none_or(|t| t.elapsed() >= EXTERNAL_CACHE_TTL);
            if stale {
                let (pi_entries, codex_entries) = if probe_pi {
                    tokio::join!(probe_pi_models(), probe_codex_models())
                } else {
                    (Vec::new(), probe_codex_models().await)
                };
                let mut combined = Vec::with_capacity(pi_entries.len() + codex_entries.len());
                combined.extend(pi_entries);
                combined.extend(codex_entries);
                guard.entries = combined;
                guard.fetched_at = Some(Instant::now());
            }
            guard.entries.clone()
        };

        let agy_entries = agy_models_to_discovered(agy_models);
        let mut all = Vec::with_capacity(agy_entries.len() + external.len());
        all.extend(agy_entries);
        all.extend(external);
        merge_catalog(all)
    }

    #[cfg(test)]
    pub(crate) async fn seed_external_for_test(&self, entries: Vec<DiscoveredModel>) {
        let mut guard = self.external.lock().await;
        guard.entries = entries;
        guard.fetched_at = Some(Instant::now());
    }
}

fn agy_models_to_discovered(models: Vec<ModelOption>) -> Vec<DiscoveredModel> {
    let source = if models.is_empty() {
        vec![
            ModelOption {
                id: "gemini-4-neon".into(),
                label: "Gemini 4 Neon".into(),
                description: None,
            },
            ModelOption {
                id: "gemini-4-carbon".into(),
                label: "Gemini 4 Carbon".into(),
                description: None,
            },
            ModelOption {
                id: "gemini-4-hydrogen".into(),
                label: "Gemini 4 Hydrogen".into(),
                description: None,
            },
            ModelOption {
                id: "gemini-helium".into(),
                label: "Gemini Helium".into(),
                description: None,
            },
            ModelOption {
                id: "claude-opus-5-5".into(),
                label: "Claude Opus 5.5".into(),
                description: None,
            },
            ModelOption {
                id: "claude-sonnet-5-5".into(),
                label: "Claude Sonnet 5.5".into(),
                description: None,
            },
        ]
    } else {
        models
    };

    source
        .into_iter()
        .filter(|m| !m.id.trim().is_empty())
        .map(|m| {
            let id = m.id.trim().to_string();
            let label = if m.label.trim().is_empty() {
                id.clone()
            } else {
                m.label.trim().to_string()
            };
            DiscoveredModel {
                canonical_id: canonicalize_model_slug(&id),
                label,
                description: m.description.filter(|d| !d.trim().is_empty()),
                support: HarnessModelSupport {
                    driver: "agy".into(),
                    raw_id: id,
                    provider: None,
                    context_window: None,
                    thinking: true,
                },
            }
        })
        .collect()
}

async fn probe_pi_models() -> Vec<DiscoveredModel> {
    let program = std::env::var_os("CANT_PI_BIN").unwrap_or_else(|| "pi".into());
    let mut cmd = Command::new(program);
    cmd.arg("--list-models")
        .env_remove("CANT_REPL_LAUNCH")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    let Ok(Ok(output)) = timeout(PI_PROBE_TIMEOUT, cmd.output()).await else {
        return Vec::new();
    };
    if !output.status.success() {
        return Vec::new();
    }
    parse_pi_list_models(&String::from_utf8_lossy(&output.stdout))
}

async fn probe_codex_models() -> Vec<DiscoveredModel> {
    let Some(path) = codex_models_cache_path() else {
        return Vec::new();
    };
    let Ok(raw) = tokio::fs::read_to_string(path).await else {
        return Vec::new();
    };
    parse_codex_models_cache(&raw)
}

fn codex_models_cache_path() -> Option<PathBuf> {
    if let Some(codex_home) = std::env::var_os("CODEX_HOME") {
        return Some(PathBuf::from(codex_home).join("models_cache.json"));
    }
    std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".codex").join("models_cache.json"))
}

pub(crate) fn canonicalize_model_slug(raw: &str) -> String {
    raw.trim().to_ascii_lowercase()
}

fn format_context_tokens(tokens: u64) -> String {
    if tokens >= 1_000_000 {
        if tokens.is_multiple_of(1_000_000) {
            format!("{}M", tokens / 1_000_000)
        } else {
            format!("{:.1}M", tokens as f64 / 1_000_000.0)
        }
    } else if tokens >= 1_000 {
        format!("{}K", tokens / 1_000)
    } else {
        tokens.to_string()
    }
}

/// Parse tabular `pi --list-models` output (`provider model context max-out thinking images`).
pub(crate) fn parse_pi_list_models(stdout: &str) -> Vec<DiscoveredModel> {
    let mut out = Vec::new();
    // With no configured models Pi exits successfully and prints login help instead of a table.
    let mut in_table = false;
    for line in stdout.lines() {
        let cols: Vec<&str> = line.split_whitespace().collect();
        let [provider, model, ..] = cols.as_slice() else {
            continue;
        };
        if provider.eq_ignore_ascii_case("provider") && model.eq_ignore_ascii_case("model") {
            in_table = true;
            continue;
        }
        if !in_table {
            continue;
        }
        let context_window = cols.get(2).map(|s| (*s).to_string());
        let thinking = cols
            .get(4)
            .is_some_and(|s| s.eq_ignore_ascii_case("yes") || s.eq_ignore_ascii_case("true"));
        out.push(DiscoveredModel {
            canonical_id: canonicalize_model_slug(model),
            label: model.to_string(),
            description: None,
            support: HarnessModelSupport {
                driver: "pi".into(),
                raw_id: format!("{provider}/{model}"),
                provider: Some(provider.to_string()),
                context_window,
                thinking,
            },
        });
    }
    out
}

/// Parse `~/.codex/models_cache.json` (`{ "models": [{ slug, display_name, visibility, ... }] }`).
pub(crate) fn parse_codex_models_cache(raw: &str) -> Vec<DiscoveredModel> {
    let Ok(val) = serde_json::from_str::<Value>(raw) else {
        return Vec::new();
    };
    let Some(arr) = val.get("models").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in arr {
        if item
            .get("visibility")
            .and_then(Value::as_str)
            .is_some_and(|v| v.eq_ignore_ascii_case("hide"))
        {
            continue;
        }
        let Some(slug) = item
            .get("slug")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let label = item
            .get("display_name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(slug)
            .to_string();
        let description = item
            .get("description")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let context_window = item
            .get("context_window")
            .and_then(Value::as_u64)
            .filter(|&n| n > 0)
            .map(format_context_tokens);
        out.push(DiscoveredModel {
            canonical_id: canonicalize_model_slug(slug),
            label,
            description,
            support: HarnessModelSupport {
                driver: "codex".into(),
                raw_id: slug.to_string(),
                provider: Some("openai-codex".into()),
                context_window,
                thinking: true,
            },
        });
    }
    out
}

fn driver_sort_rank(driver: &str) -> u8 {
    match driver {
        "agy" => 0,
        "pi" => 1,
        "codex" => 2,
        _ => 3,
    }
}

fn is_human_label(label: &str, canonical_id: &str) -> bool {
    !label.trim().is_empty() && label != canonical_id
}

/// Merge discovered per-harness model entries into canonical `CatalogModel` rows.
pub(crate) fn merge_catalog(entries: Vec<DiscoveredModel>) -> Vec<CatalogModel> {
    let mut grouped: BTreeMap<String, CatalogModel> = BTreeMap::new();
    for entry in entries {
        let key = entry.canonical_id.clone();
        let slot = grouped.entry(key.clone()).or_insert_with(|| CatalogModel {
            canonical_id: key.clone(),
            label: entry.label.clone(),
            description: entry.description.clone(),
            harnesses: Vec::new(),
        });
        if !is_human_label(&slot.label, &slot.canonical_id)
            && is_human_label(&entry.label, &slot.canonical_id)
        {
            slot.label = entry.label;
        }
        if slot.description.is_none() && entry.description.is_some() {
            slot.description = entry.description;
        }
        let already = slot.harnesses.iter().any(|h| {
            h.driver.eq_ignore_ascii_case(&entry.support.driver)
                && h.raw_id.eq_ignore_ascii_case(&entry.support.raw_id)
        });
        if !already {
            slot.harnesses.push(entry.support);
        }
    }

    let mut result: Vec<CatalogModel> = grouped.into_values().collect();
    for model in &mut result {
        model.harnesses.sort_by(|a, b| {
            driver_sort_rank(&a.driver)
                .cmp(&driver_sort_rank(&b.driver))
                .then_with(|| a.raw_id.cmp(&b.raw_id))
        });
    }
    result
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ModelCheck {
    /// Matched live available_models or catalog; returns exact driver raw_id.
    Resolved(String),
    /// Harness catalog unavailable (e.g. probe empty) or caller set force=true.
    UnverifiedPassThrough(String),
    /// Catalog was available for this driver and model did not match (or was ambiguous).
    Rejected(String),
}

fn agy_matches_with_thought_suffix(option_id: &str, requested: &str) -> bool {
    if option_id.eq_ignore_ascii_case(requested) {
        return true;
    }
    let opt_lower = option_id.to_ascii_lowercase();
    let req_lower = requested.to_ascii_lowercase();
    let Some(rest) = req_lower.strip_prefix(&opt_lower) else {
        return false;
    };
    matches!(rest, "-minimal" | "-low" | "-medium" | "-high" | "-max")
}

fn close_suggestions(query: &str, candidates: &[(&str, &str)]) -> Vec<String> {
    let q = query.trim().to_ascii_lowercase();
    let tokens: Vec<&str> = q
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|t| t.len() >= 2)
        .collect();
    let mut scored: Vec<(usize, &str)> = candidates
        .iter()
        .filter_map(|&(raw_id, label)| {
            let raw_l = raw_id.to_ascii_lowercase();
            let lbl_l = label.to_ascii_lowercase();
            let mut score = 0usize;
            if raw_l.contains(&q) || lbl_l.contains(&q) {
                score += 10;
            }
            for tok in &tokens {
                if raw_l.contains(tok) || lbl_l.contains(tok) {
                    score += 3;
                }
            }
            (score > 0).then_some((score, raw_id))
        })
        .collect();
    scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(b.1)));
    let mut out = Vec::new();
    for (_, raw_id) in scored {
        if !out.iter().any(|existing| existing == raw_id) {
            out.push(raw_id.to_string());
            if out.len() >= 4 {
                break;
            }
        }
    }
    out
}

/// Validate and normalize `(driver, requested)` against live `agy` options and the merged catalog.
pub(crate) fn validate_model_for_driver(
    driver: &str,
    requested: &str,
    live_agy_models: &[ModelOption],
    catalog: &[CatalogModel],
    force: bool,
) -> ModelCheck {
    let clean = requested.trim();
    if force {
        return ModelCheck::UnverifiedPassThrough(clean.to_string());
    }

    if driver.eq_ignore_ascii_case("agy") {
        if live_agy_models.is_empty() {
            // Do not reject against the hardcoded static fallback when no live agy session has reported models.
            return ModelCheck::UnverifiedPassThrough(clean.to_string());
        }
        if let Some(opt) = live_agy_models
            .iter()
            .find(|m| m.id.eq_ignore_ascii_case(clean))
        {
            return ModelCheck::Resolved(opt.id.clone());
        }
        if live_agy_models
            .iter()
            .any(|m| agy_matches_with_thought_suffix(&m.id, clean))
        {
            return ModelCheck::Resolved(clean.to_string());
        }
        let label_matches: Vec<&ModelOption> = live_agy_models
            .iter()
            .filter(|m| m.label.eq_ignore_ascii_case(clean))
            .collect();
        if label_matches.len() == 1 {
            return ModelCheck::Resolved(label_matches[0].id.clone());
        }
        let cands: Vec<(&str, &str)> = live_agy_models
            .iter()
            .map(|m| (m.id.as_str(), m.label.as_str()))
            .collect();
        let hints = close_suggestions(clean, &cands);
        let did_you_mean = if hints.is_empty() {
            String::new()
        } else {
            format!(" Did you mean: {}?", hints.join(", "))
        };
        return ModelCheck::Rejected(format!(
            "Unknown model ID '{clean}' for driver '{driver}'.{did_you_mean} Use raw override to force an unlisted model."
        ));
    }

    let driver_entries: Vec<(&CatalogModel, &HarnessModelSupport)> = catalog
        .iter()
        .flat_map(|m| {
            m.harnesses
                .iter()
                .filter(|h| h.driver.eq_ignore_ascii_case(driver))
                .map(move |h| (m, h))
        })
        .collect();
    if driver_entries.is_empty() {
        return ModelCheck::UnverifiedPassThrough(clean.to_string());
    }

    // Pi tries the complete model ID before interpreting a final :thinking level.
    let pi_base = match clean.rsplit_once(':') {
        Some((base, "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max"))
            if driver.eq_ignore_ascii_case("pi") =>
        {
            Some(base)
        }
        _ => None,
    };
    for query in std::iter::once(clean).chain(pi_base) {
        let suffix = &clean[query.len()..];
        if let Some((_, support)) = driver_entries
            .iter()
            .find(|(_, h)| h.raw_id.eq_ignore_ascii_case(query))
        {
            return ModelCheck::Resolved(format!("{}{suffix}", support.raw_id));
        }

        let mut ids: Vec<_> = driver_entries
            .iter()
            .filter(|(m, _)| {
                m.canonical_id.eq_ignore_ascii_case(query) || m.label.eq_ignore_ascii_case(query)
            })
            .map(|(_, h)| format!("{}{suffix}", h.raw_id))
            .collect();
        ids.sort_unstable();
        ids.dedup();
        if ids.len() > 1 {
            return ModelCheck::Rejected(format!(
                "Model '{clean}' is ambiguous for driver '{driver}'. Specify one of: {}.",
                ids.join(", ")
            ));
        }
        if let Some(id) = ids.pop() {
            return ModelCheck::Resolved(id);
        }
    }

    let cands: Vec<(&str, &str)> = driver_entries
        .iter()
        .map(|(m, h)| (h.raw_id.as_str(), m.label.as_str()))
        .collect();
    let hints = close_suggestions(clean, &cands);
    let did_you_mean = if hints.is_empty() {
        String::new()
    } else {
        format!(" Did you mean: {}?", hints.join(", "))
    };
    ModelCheck::Rejected(format!(
        "Unknown model '{clean}' for driver '{driver}'.{did_you_mean} Use raw override to force an unlisted model."
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pi_login_guidance_is_not_a_model_listing() {
        let sample = "\
No models available. Use /login to configure a provider. See:
  /workspace/demo docs/providers.md
";
        assert!(parse_pi_list_models(sample).is_empty());
    }

    #[test]
    fn parses_pi_list_models_table() {
        let sample = "\
provider         model                                  context  max-out  thinking  images
anthropic        claude-opus-5-5                        1M       128K     yes       yes
google-ai-ultra  gemini-4-neon                          1.0M     65.5K    yes       yes
llama-cpp        unsloth/GLM-4.7-Flash-GGUF:UD-Q4_K_XL  202.8K   8.2K     no        no
openai-codex     gpt-6.2-astra                          272K     128K     yes       yes
";
        let parsed = parse_pi_list_models(sample);
        assert_eq!(parsed.len(), 4);
        assert_eq!(parsed[0].canonical_id, "claude-opus-5-5");
        assert_eq!(parsed[0].support.raw_id, "anthropic/claude-opus-5-5");
        assert_eq!(parsed[0].support.context_window.as_deref(), Some("1M"));
        assert!(parsed[0].support.thinking);
        assert!(!parsed[2].support.thinking);
        assert_eq!(parsed[3].canonical_id, "gpt-6.2-astra");
        assert_eq!(parsed[3].support.raw_id, "openai-codex/gpt-6.2-astra");
    }

    #[test]
    fn parses_codex_models_cache_and_skips_hidden() {
        let sample = r#"{
            "models": [
                {
                    "slug": "gpt-6.2-astra",
                    "display_name": "GPT-6.2-Astra",
                    "visibility": "list",
                    "description": "Deep reasoning model.",
                    "context_window": 272000
                },
                {
                    "slug": "gpt-reserve",
                    "display_name": "GPT-Reserve",
                    "visibility": "hide",
                    "context_window": 500000
                }
            ]
        }"#;
        let parsed = parse_codex_models_cache(sample);
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].canonical_id, "gpt-6.2-astra");
        assert_eq!(parsed[0].label, "GPT-6.2-Astra");
        assert_eq!(parsed[0].support.driver, "codex");
        assert_eq!(parsed[0].support.context_window.as_deref(), Some("272K"));
    }

    #[test]
    fn merges_overlapping_models_across_agy_pi_and_codex() {
        let mut all = agy_models_to_discovered(vec![ModelOption {
            id: "gemini-4-neon".into(),
            label: "Gemini 4 Neon".into(),
            description: None,
        }]);
        all.extend(parse_pi_list_models(
            "provider model context max-out thinking images\n\
             google-ai-ultra gemini-4-neon 1.0M 65.5K yes yes\n\
             openai-codex gpt-6.2-astra 272K 128K yes yes\n",
        ));
        all.extend(parse_codex_models_cache(
            r#"{"models":[{"slug":"gpt-6.2-astra","display_name":"GPT-6.2-Astra","visibility":"list","description":"Astra coding","context_window":272000}]}"#,
        ));

        let merged = merge_catalog(all);
        let neon = merged
            .iter()
            .find(|m| m.canonical_id == "gemini-4-neon")
            .expect("neon");
        assert_eq!(neon.label, "Gemini 4 Neon");
        let neon_drivers: Vec<&str> = neon.harnesses.iter().map(|h| h.driver.as_str()).collect();
        assert_eq!(neon_drivers, vec!["agy", "pi"]);

        let astra = merged
            .iter()
            .find(|m| m.canonical_id == "gpt-6.2-astra")
            .expect("astra");
        assert_eq!(astra.label, "GPT-6.2-Astra");
        assert_eq!(astra.description.as_deref(), Some("Astra coding"));
        let astra_drivers: Vec<&str> = astra.harnesses.iter().map(|h| h.driver.as_str()).collect();
        assert_eq!(astra_drivers, vec!["pi", "codex"]);
        assert_eq!(astra.harnesses[0].raw_id, "openai-codex/gpt-6.2-astra");
        assert_eq!(astra.harnesses[1].raw_id, "gpt-6.2-astra");
    }

    #[test]
    fn pi_thinking_suffix_respects_catalog_ids_and_ambiguity() {
        let catalog = merge_catalog(parse_pi_list_models(
            "provider model context max-out thinking images\n\
             demo Atlas 32K 8K yes yes\n\
             other Atlas:low 32K 8K yes yes\n\
             demo shared 32K 8K yes yes\n\
             other shared 32K 8K yes yes\n",
        ));
        let check = |model| validate_model_for_driver("pi", model, &[], &catalog, false);
        assert_eq!(
            check("demo/atlas:max"),
            ModelCheck::Resolved("demo/Atlas:max".into())
        );
        assert_eq!(
            check("atlas:low"),
            ModelCheck::Resolved("other/Atlas:low".into())
        );
        assert_eq!(
            check("atlas:low:high"),
            ModelCheck::Resolved("other/Atlas:low:high".into())
        );
        assert!(
            matches!(check("shared:high"), ModelCheck::Rejected(err) if err.contains("demo/shared:high, other/shared:high"))
        );
        assert!(matches!(check("atlas:typo"), ModelCheck::Rejected(_)));
        assert!(matches!(check("unknown:high"), ModelCheck::Rejected(_)));
    }

    #[test]
    fn validate_model_resolves_normalizes_rejects_and_honors_trapdoor() {
        let mut entries = Vec::new();
        entries.extend(parse_pi_list_models(
            "provider model context max-out thinking images\n\
             anthropic claude-opus-5-5 1M 128K yes yes\n\
             anthropic claude-sonnet-5-5 1M 128K yes yes\n\
             openrouter claude-sonnet-5-5 1M 128K yes yes\n",
        ));
        entries.extend(parse_codex_models_cache(
            r#"{"models":[{"slug":"gpt-6.3-astra","display_name":"GPT-6.3-Astra","visibility":"list"}]}"#, 
        ));
        let catalog = merge_catalog(entries);
        let live_agy = vec![ModelOption {
            id: "gemini-4-neon".into(),
            label: "Gemini 4 Neon".into(),
            description: None,
        }];

        // Exact raw_id and canonical->raw normalization on pi.
        assert_eq!(
            validate_model_for_driver(
                "pi",
                "anthropic/claude-opus-5-5",
                &live_agy,
                &catalog,
                false
            ),
            ModelCheck::Resolved("anthropic/claude-opus-5-5".into())
        );
        assert_eq!(
            validate_model_for_driver("pi", "claude-opus-5-5", &live_agy, &catalog, false),
            ModelCheck::Resolved("anthropic/claude-opus-5-5".into())
        );
        // Ambiguous canonical slug across two pi providers is rejected with exact choices.
        let amb = validate_model_for_driver("pi", "claude-sonnet-5-5", &live_agy, &catalog, false);
        assert!(
            matches!(amb, ModelCheck::Rejected(ref m) if m.contains("anthropic/claude-sonnet-5-5") && m.contains("openrouter/claude-sonnet-5-5"))
        );

        // Wrong-harness model rejected with close suggestions.
        let wrong =
            validate_model_for_driver("codex", "claude-opus-5-5", &live_agy, &catalog, false);
        assert!(matches!(wrong, ModelCheck::Rejected(ref m) if m.contains("Unknown model")));
        let typo = validate_model_for_driver("codex", "gpt-6.3-astr", &live_agy, &catalog, false);
        assert!(matches!(typo, ModelCheck::Rejected(ref m) if m.contains("gpt-6.3-astra")));

        // Force trapdoor bypasses catalog rejection.
        assert_eq!(
            validate_model_for_driver("codex", "gpt-7-preview", &live_agy, &catalog, true),
            ModelCheck::UnverifiedPassThrough("gpt-7-preview".into())
        );

        // Empty catalog for a driver passes through rather than hard-locking.
        let empty_catalog: Vec<CatalogModel> = Vec::new();
        assert_eq!(
            validate_model_for_driver("codex", "gpt-6.3-astra", &[], &empty_catalog, false),
            ModelCheck::UnverifiedPassThrough("gpt-6.3-astra".into())
        );
        // Agy supports thought-level suffixes and passes through when live_agy is empty.
        assert_eq!(
            validate_model_for_driver("agy", "gemini-4-neon-high", &live_agy, &catalog, false),
            ModelCheck::Resolved("gemini-4-neon-high".into())
        );
        assert_eq!(
            validate_model_for_driver("agy", "anything-new", &[], &catalog, false),
            ModelCheck::UnverifiedPassThrough("anything-new".into())
        );
    }

    #[test]
    fn agy_fallback_includes_gemini_helium_and_resolves_thought_levels() {
        let fallback = agy_models_to_discovered(vec![]);
        let helium = fallback
            .iter()
            .find(|m| m.support.raw_id == "gemini-helium")
            .expect("gemini-helium in agy fallback catalog");
        assert_eq!(helium.canonical_id, "gemini-helium");
        assert_eq!(helium.label, "Gemini Helium");
        assert_eq!(helium.support.driver, "agy");

        let live_agy: Vec<ModelOption> = fallback
            .iter()
            .map(|m| ModelOption {
                id: m.support.raw_id.clone(),
                label: m.label.clone(),
                description: m.description.clone(),
            })
            .collect();
        let catalog = merge_catalog(fallback);

        assert_eq!(
            validate_model_for_driver("agy", "gemini-helium", &live_agy, &catalog, false),
            ModelCheck::Resolved("gemini-helium".into())
        );
        assert_eq!(
            validate_model_for_driver("agy", "gemini-helium-low", &live_agy, &catalog, false),
            ModelCheck::Resolved("gemini-helium-low".into())
        );
        assert_eq!(
            validate_model_for_driver("agy", "gemini-helium-medium", &live_agy, &catalog, false),
            ModelCheck::Resolved("gemini-helium-medium".into())
        );
        assert_eq!(
            validate_model_for_driver("agy", "Gemini Helium", &live_agy, &catalog, false),
            ModelCheck::Resolved("gemini-helium".into())
        );
    }
}
