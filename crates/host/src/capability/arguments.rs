//! The operation's JSON contract stays on CapabilityMeta. This is the part a
//! provider needs to turn a single JSON object into a native procedure call.
use super::CapabilityMeta;
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

/// Calling convention in terms of *wire fields*, not guest syntax. Both
/// Inferred and Fields take a single JSON value; Spread takes an argument list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Arguments {
    Inferred,
    Fields {
        positional: Vec<String>,
        keywords: BTreeMap<String, String>,
    },
    Spread,
}

impl Arguments {
    pub fn positional(fields: &[&str]) -> Self {
        Self::fields(fields, &[])
    }

    /// Map wire field names to preferred logical names. The provider applies
    /// its spelling rules to both (e.g. timeoutSeconds becomes timeout-seconds).
    pub fn fields(positional: &[&str], keywords: &[(&str, &str)]) -> Self {
        Self::Fields {
            positional: positional.iter().map(|&s| s.into()).collect(),
            keywords: keywords
                .iter()
                .map(|&(k, v)| (k.into(), v.into()))
                .collect(),
        }
    }
}

#[derive(Debug)]
pub enum CallShape<'a> {
    Single,
    Spread,
    Object {
        positional: &'a [String],
        fields: Vec<Field<'a>>,
    },
}

#[derive(Debug)]
pub struct Field<'a> {
    pub name: &'a str,
    pub required: bool,
    pub keyword: Option<&'a str>,
    /// Top-level property, if present. A branch-local constraint does not
    /// necessarily apply to the other alternatives.
    pub schema: &'a Value,
}

impl CapabilityMeta {
    /// A call layout, not a schema validator. A shape we cannot safely unpack
    /// remains callable with a single argument; never drop a capability.
    pub fn call_shape(&self) -> CallShape<'_> {
        let (positional, keywords): (&[String], _) = match &self.arguments {
            Arguments::Spread => return CallShape::Spread,
            Arguments::Inferred => (&[], None),
            Arguments::Fields {
                positional,
                keywords,
            } => (positional, Some(keywords)),
        };
        let Some(object) = object_shape(&self.params_schema, 0) else {
            return CallShape::Single;
        };
        let mut declared: HashSet<_> = object.fields.iter().copied().collect();
        if positional.iter().any(|p| !declared.remove(p.as_str())) {
            return CallShape::Single;
        }
        let fields = object
            .fields
            .into_iter()
            .map(|name| Field {
                name,
                required: object.required.contains(name),
                keyword: keywords.and_then(|k| k.get(name)).map(String::as_str),
                schema: &self.params_schema["properties"][name],
            })
            .collect();
        CallShape::Object { positional, fields }
    }
}

struct ObjectShape<'a> {
    fields: Vec<&'a str>,
    required: HashSet<&'a str>,
}

fn object_shape(schema: &Value, depth: usize) -> Option<ObjectShape<'_>> {
    if depth > 16 {
        return None;
    }
    let obj = schema.as_object()?;
    if obj.contains_key("$ref")
        || obj.contains_key("patternProperties")
        || obj
            .get("additionalProperties")
            .is_some_and(|ap| ap != false)
    {
        return None;
    }
    for key in ["anyOf", "oneOf", "allOf"] {
        if let Some(branches) = obj.get(key).and_then(Value::as_array) {
            let (first, rest) = branches.split_first()?;
            let mut shape = object_shape(first, depth + 1)?;
            let mut seen: HashSet<_> = shape.fields.iter().copied().collect();
            for branch in rest {
                let other = object_shape(branch, depth + 1)?;
                shape
                    .fields
                    .extend(other.fields.into_iter().filter(|&f| seen.insert(f)));
                if key == "allOf" {
                    shape.required.extend(other.required);
                } else {
                    shape
                        .required
                        .retain(|field| other.required.contains(field));
                }
            }
            return Some(shape);
        }
    }
    if obj.get("type")?.as_str()? != "object" {
        return None;
    }
    let fields = match obj.get("properties").and_then(Value::as_object) {
        Some(map) => map.keys().map(String::as_str).collect(),
        None if obj.get("additionalProperties") == Some(&Value::Bool(false)) => vec![],
        None => return None,
    };
    let required = obj
        .get("required")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    Some(ObjectShape { fields, required })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn inference_does_not_merge_siblings_or_expand_explicitly_open_maps() {
        let mut schema = json!({"type":"object", "properties":{"tenant":{}}, "required":["tenant"],
            "allOf":[{"type":"object", "properties":{"id":{}}}]});
        let shape = object_shape(&schema, 0).unwrap();
        assert_eq!(shape.fields, ["id"]);
        assert!(shape.required.is_empty());
        schema["oneOf"] = json!([{"type":"object", "properties":{"slug":{}}}]);
        assert_eq!(object_shape(&schema, 0).unwrap().fields, ["slug"]);
        schema["additionalProperties"] = json!(true);
        assert!(object_shape(&schema, 0).is_none());
    }

    #[test]
    fn alternatives_keep_first_seen_order_and_only_shared_requirements() {
        let branches = json!([
            {"type":"object", "properties":{"source":{}, "targetId":{}}, "required":["source", "targetId"]},
            {"type":"object", "properties":{"alternate":{}, "source":{}}, "required":["source", "alternate"]}
        ]);
        let mut op = CapabilityMeta {
            tool_name: "demo_select".into(),
            api_path: vec!["demo".into(), "select".into()],
            description: String::new(),
            result_schema: Value::Null,
            arguments: Arguments::fields(&["source"], &[("targetId", "destination")]),
            params_schema: Value::Null,
        };
        for (key, required) in [("anyOf", false), ("oneOf", false), ("allOf", true)] {
            op.params_schema = json!({(key): branches});
            let CallShape::Object { positional, fields } = op.call_shape() else {
                panic!("{key}")
            };
            assert_eq!(positional, ["source"]);
            assert_eq!(
                fields
                    .iter()
                    .map(|f| (f.name, f.required, f.keyword))
                    .collect::<Vec<_>>(),
                [
                    ("source", true, None),
                    ("targetId", required, Some("destination")),
                    ("alternate", required, None)
                ]
            );
        }
    }
}
