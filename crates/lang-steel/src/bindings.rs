//! Projects Cant capability catalog entries into Steel native slash/kebab-case bindings.

use crate::catalog;
use cant_host::capability::{CallShape, CapabilityMeta};
use serde::{de::IntoDeserializer, Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BindingMode {
    Single,
    Spread,
    Object,
    Options,
}

// A mode is a string on the wire, not an externally tagged JSON object.
fn deserialize_mode<'de, D: Deserializer<'de>>(de: D) -> Result<BindingMode, D::Error> {
    BindingMode::deserialize(String::deserialize(de)?.into_deserializer())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SteelKeyword {
    pub keyword: String,
    pub field: String,
    pub required: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub symbols: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SteelBinding {
    pub path: Vec<String>,
    pub name: String,
    #[serde(deserialize_with = "deserialize_mode")]
    pub mode: BindingMode,
    pub positional: Vec<String>,
    pub keywords: Vec<SteelKeyword>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature_args: Option<Vec<String>>,
}

/// Short source views are projections of a native file binding, not extra
/// capabilities. Registration and discovery must agree even with a filtered catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceView {
    Grep,
    Excerpt,
    List,
}

impl SourceView {
    pub fn name(self) -> &'static str {
        match self {
            Self::Grep => "grep",
            Self::Excerpt => "excerpt",
            Self::List => "ls",
        }
    }
}

impl SteelBinding {
    pub fn source_view(&self) -> Option<SourceView> {
        if self.mode != BindingMode::Object {
            return None;
        }
        match self.name.as_str() {
            "files/grep" if self.path == ["files", "grep"] => Some(SourceView::Grep),
            "files/read" if self.path == ["files", "read"] => Some(SourceView::Excerpt),
            "files/list" if self.path == ["files", "list"] => Some(SourceView::List),
            _ => None,
        }
    }
    /// Projection can fall back to a dotted call; the runner must reject malformed wire data.
    pub fn validate_call_shape(&self) -> Result<(), &'static str> {
        if (!matches!(self.mode, BindingMode::Object | BindingMode::Options)
            && (!self.positional.is_empty() || !self.keywords.is_empty()))
            || self.keywords.len() > 1024
            || self
                .signature_args
                .as_ref()
                .is_some_and(|args| args.len() > 64 || args.iter().any(|arg| arg.len() > 512))
        {
            return Err("Invalid Steel binding call shape");
        }
        let mut keywords = HashSet::new();
        let mut fields = HashSet::new();
        for entry in &self.keywords {
            if entry.field.len() > 4096
                || !fields.insert(&entry.field)
                || !is_wire_keyword(&entry.keyword)
                || !keywords.insert(&entry.keyword)
            {
                return Err("Invalid or duplicate Steel keyword");
            }
            for alias in &entry.aliases {
                if !is_wire_keyword(alias) || !keywords.insert(alias) {
                    return Err("Invalid or duplicate Steel keyword alias");
                }
            }
        }
        let mut positionals = HashSet::new();
        for field in &self.positional {
            if (self.mode != BindingMode::Options && !fields.contains(field))
                || field.len() > 4096
                || !positionals.insert(field)
            {
                return Err("Invalid or duplicate Steel positional field");
            }
        }
        Ok(())
    }
}

fn is_wire_keyword(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 256
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-$".contains(&c))
}

fn reserved_names() -> &'static HashSet<String> {
    static RESERVED: OnceLock<HashSet<String>> = OnceLock::new();
    RESERVED.get_or_init(|| {
        let mut set = catalog::native_reservations();
        for constructor in catalog::constructors().expect("invalid bundled Steel constructors") {
            set.insert(constructor.name);
        }
        set
    })
}

pub fn kebab(value: &str) -> String {
    let chars: Vec<char> = value.chars().collect();
    let mut out = String::with_capacity(value.len() + 4);
    for (i, &c) in chars.iter().enumerate() {
        if c == '_' {
            out.push('-');
            continue;
        }
        if c.is_ascii_uppercase() && i > 0 {
            let prev = chars[i - 1];
            let next_lower = chars.get(i + 1).is_some_and(|n| n.is_ascii_lowercase());
            if prev.is_ascii_lowercase()
                || prev.is_ascii_digit()
                || (prev.is_ascii_uppercase() && next_lower)
            {
                out.push('-');
            }
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

fn is_identifier(s: &str) -> bool {
    let mut bytes = s.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    first.is_ascii_lowercase()
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn enum_symbols(property: &Value) -> Vec<String> {
    if property["type"] != "string" || property["x-steel-symbols"] != true {
        return vec![];
    }
    let Some(values) = property["enum"].as_array() else {
        return vec![];
    };
    values
        .iter()
        .map(|v| v.as_str().map(str::to_owned))
        .collect::<Option<_>>()
        .unwrap_or_default()
}

pub(crate) fn segments(path: &[String]) -> Vec<String> {
    path.iter().map(|s| kebab(s)).collect()
}

pub fn resolve_steel_bindings(metas: &[CapabilityMeta]) -> Vec<SteelBinding> {
    let reserved = reserved_names();
    let mut candidates = Vec::new();
    let mut counts: HashMap<String, usize> = HashMap::new();
    for meta in metas {
        let (mode, positional, keywords) = match meta.call_shape() {
            CallShape::Spread => (BindingMode::Spread, vec![], vec![]),
            CallShape::Single => (BindingMode::Single, vec![], vec![]),
            CallShape::Object { positional, fields } => {
                let keywords = fields
                    .into_iter()
                    .map(|field| {
                        let default = kebab(field.name);
                        let keyword = field.keyword.map(kebab).unwrap_or_else(|| default.clone());
                        SteelKeyword {
                            aliases: if keyword == default {
                                vec![]
                            } else {
                                vec![default]
                            },
                            keyword,
                            field: field.name.into(),
                            required: field.required,
                            symbols: enum_symbols(field.schema),
                        }
                    })
                    .collect();
                (BindingMode::Object, positional.to_vec(), keywords)
            }
        };
        let segments = segments(&meta.api_path);
        let binding = SteelBinding {
            path: meta.api_path.clone(),
            name: segments.join("/"),
            mode,
            positional,
            keywords,
            signature_args: None,
        };
        let safe = segments.len() > 1
            && binding.name.len() <= 1024
            && segments.iter().all(|s| is_identifier(s))
            && !reserved.contains(&binding.name)
            && mode != BindingMode::Single
            && binding
                .keywords
                .iter()
                .all(|k| is_identifier(&k.keyword) && k.aliases.iter().all(|a| is_identifier(a)))
            && binding.validate_call_shape().is_ok();
        *counts.entry(binding.name.clone()).or_default() += 1;
        candidates.push((binding, safe));
    }

    candidates
        .into_iter()
        .map(|(mut binding, safe)| {
            if !safe || counts.get(&binding.name) != Some(&1) {
                binding.name = format!("tools.{}", binding.path.join("."));
                if binding.mode != BindingMode::Spread {
                    binding.mode = BindingMode::Single;
                }
                binding.positional.clear();
                binding.keywords.clear();
            }
            binding
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binding_modes_are_a_closed_wire_contract() {
        let mut wire = serde_json::json!({
            "name": "demo/read", "path": ["demo", "read"],
            "positional": [], "keywords": []
        });
        for mode in ["object", "single", "spread", "options"] {
            wire["mode"] = mode.into();
            let binding: SteelBinding = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(serde_json::to_value(binding).unwrap(), wire);
        }
        wire["mode"] = serde_json::json!({"single": null});
        assert!(serde_json::from_value::<SteelBinding>(wire.clone()).is_err());
        wire["mode"] = "other".into();
        assert!(serde_json::from_value::<SteelBinding>(wire).is_err());
    }

    #[test]
    fn kebab_converts_camel_and_snake() {
        assert_eq!(kebab("readMany"), "read-many");
        assert_eq!(kebab("expectedSha256"), "expected-sha256");
        assert_eq!(kebab("timeout_seconds"), "timeout-seconds");
    }
}
