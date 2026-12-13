//! Projects Cant capability catalog entries into Steel native slash/kebab-case bindings.

use crate::catalog;
use cant_host::capability::{ArgumentMode, CapabilityMeta};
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

struct ObjectShape {
    fields: Vec<String>,
    required: HashSet<String>,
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

fn object_shape(schema: &Value, depth: usize) -> Option<ObjectShape> {
    if depth > 16 {
        return None;
    }
    let obj = schema.as_object()?;
    if obj.contains_key("$ref") || obj.contains_key("patternProperties") {
        return None;
    }
    if let Some(ap) = obj.get("additionalProperties") {
        if ap != &Value::Bool(false) {
            return None;
        }
    }
    for key in ["anyOf", "oneOf", "allOf"] {
        if let Some(branches) = obj.get(key).and_then(Value::as_array) {
            if branches.is_empty() {
                return None;
            }
            let shapes: Option<Vec<ObjectShape>> = branches
                .iter()
                .map(|b| object_shape(b, depth + 1))
                .collect();
            let shapes = shapes?;
            let mut fields = Vec::new();
            let mut seen = HashSet::new();
            for s in &shapes {
                for f in &s.fields {
                    if seen.insert(f.clone()) {
                        fields.push(f.clone());
                    }
                }
            }
            let required = if key == "allOf" {
                shapes
                    .iter()
                    .flat_map(|s| s.required.iter().cloned())
                    .collect()
            } else {
                shapes[0]
                    .required
                    .iter()
                    .filter(|f| shapes.iter().all(|s| s.required.contains(*f)))
                    .cloned()
                    .collect()
            };
            return Some(ObjectShape { fields, required });
        }
    }

    if obj.get("type").and_then(Value::as_str) != Some("object") {
        return None;
    }
    let props = obj.get("properties").and_then(Value::as_object);
    let fields: Vec<String> = match props {
        Some(map) => map.keys().cloned().collect(),
        None if obj.get("additionalProperties") == Some(&Value::Bool(false)) => vec![],
        None => return None,
    };
    let required: HashSet<String> = obj
        .get("required")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(ToString::to_string))
                .collect()
        })
        .unwrap_or_default();
    Some(ObjectShape { fields, required })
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

pub fn resolve_steel_bindings(metas: &[CapabilityMeta]) -> Vec<SteelBinding> {
    let reserved = reserved_names();
    let mut candidates = Vec::new();
    let mut counts: HashMap<String, usize> = HashMap::new();
    for meta in metas {
        let spread = meta.argument_mode == ArgumentMode::Spread;
        let shape = if spread {
            None
        } else {
            object_shape(&meta.params_schema, 0)
        };
        let steel_hints = meta.language_hints.get("steel").and_then(Value::as_object);
        let hint_positional: Vec<String> = steel_hints
            .and_then(|h| h.get("positional"))
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(ToString::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let hint_keywords: HashMap<String, String> = steel_hints
            .and_then(|h| h.get("keywords"))
            .and_then(Value::as_object)
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                    .collect()
            })
            .unwrap_or_default();

        let mode = if spread {
            BindingMode::Spread
        } else if shape.is_some() {
            BindingMode::Object
        } else {
            BindingMode::Single
        };

        let keywords: Vec<SteelKeyword> = match &shape {
            Some(s) => s
                .fields
                .iter()
                .map(|field| {
                    let default_kw = kebab(field);
                    let kw = hint_keywords
                        .get(field)
                        .cloned()
                        .unwrap_or_else(|| default_kw.clone());
                    let aliases = if kw != default_kw {
                        vec![default_kw]
                    } else {
                        vec![]
                    };
                    SteelKeyword {
                        keyword: kw,
                        field: field.clone(),
                        required: s.required.contains(field),
                        aliases,
                        symbols: enum_symbols(&meta.params_schema["properties"][field]),
                    }
                })
                .collect(),
            None => vec![],
        };

        let segments: Vec<String> = meta.api_path.iter().map(|s| kebab(s)).collect();
        let binding = SteelBinding {
            path: meta.api_path.clone(),
            name: segments.join("/"),
            mode,
            positional: hint_positional,
            keywords,
            signature_args: None,
        };
        let safe = segments.len() > 1
            && binding.name.len() <= 1024
            && segments.iter().all(|s| is_identifier(s))
            && !reserved.contains(&binding.name)
            && (spread || shape.is_some())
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
