//! Live capability catalog discovery: `capabilities/list`, `capabilities/search`, `capabilities/describe`.

use crate::capability::{
    Arguments, CallContext, Capability, CapabilityCatalog, CapabilityError, CapabilityMeta,
};
use crate::language::Binding;
use async_trait::async_trait;
use serde_json::{json, Value};
use std::sync::Arc;

/// Ordered entry points for common tasks. A label is only a hint: the
/// caller must match its wire path against the visible catalog first.
pub const INTENTS: &[(&str, [&str; 2])] = &[
    ("read files", ["files", "read"]),
    ("parse JSON", ["json", "decode"]),
    ("encode JSON", ["json", "encode"]),
    ("database", ["sqlite", "query"]),
    ("back up database", ["sqlite", "backup"]),
    ("terminal", ["pty", "start"]),
    ("run commands", ["system", "exec"]),
    ("background jobs", ["background", "start"]),
];

pub fn intent_match(query: &str) -> impl Fn(&[String]) -> bool {
    let preferred = INTENTS
        .iter()
        .find(|(label, _)| label.eq_ignore_ascii_case(query));
    move |path| preferred.is_some_and(|(_, target)| path == target)
}

const SEARCH_DEFAULT_LIMIT: usize = 20;
const SEARCH_MAX_LIMIT: usize = 50;
const SEARCH_MAX_BYTES: usize = 16 * 1024;
const SEARCH_DESC_BYTES: usize = 240;
const SEARCH_SIG_BYTES: usize = 2048;

fn compact_text(text: &str, max_bytes: usize) -> (String, bool) {
    if text.len() <= max_bytes {
        return (text.to_string(), false);
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    (text[..end].to_string(), true)
}

fn matches_namespace(entry: &Binding<'_>, namespace: Option<&str>) -> bool {
    let Some(ns) = namespace.filter(|s| !s.is_empty()) else {
        return true;
    };
    let mut prefix = ns.split(['.', '/']).filter(|s| !s.is_empty());
    let mut path = entry.meta.api_path.iter().map(String::as_str);
    if prefix.clone().all(|part| path.next() == Some(part)) {
        return true;
    }
    // A native SDK namespace can span multiple wire namespaces (e.g. jobs).
    let separator = match entry.language {
        "Python" => '.',
        "Janet" => '/',
        _ => return false,
    };
    let mut binding = entry.name.split(separator);
    prefix.all(|part| binding.next() == Some(part))
}

fn summary_json(entry: &Binding<'_>) -> Value {
    let meta = entry.meta;
    let api_path = meta.public_name();
    json!({
        "name": api_path,
        "apiPath": api_path,
        "binding": entry.name,
        "language": entry.language,
        "argumentMode": match meta.arguments {
            Arguments::Inferred | Arguments::Fields {..} => "single",
            Arguments::Spread => "spread",
        },
        "toolName": meta.tool_name,
        "description": meta.description,
    })
}

struct CapabilitiesList {
    meta: CapabilityMeta,
}

#[async_trait]
impl Capability for CapabilitiesList {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let namespace = args.get("namespace").and_then(Value::as_str);
        let mut items: Vec<(String, Value)> = ctx
            .bindings
            .discovery()
            .into_iter()
            .filter(|b| matches_namespace(b, namespace))
            .map(|b| (b.meta.public_name(), summary_json(&b)))
            .collect();
        items.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(Value::Array(items.into_iter().map(|(_, v)| v).collect()))
    }
}

struct CapabilitiesSearch {
    meta: CapabilityMeta,
}

#[async_trait]
impl Capability for CapabilitiesSearch {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let query = args
            .get("query")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_lowercase();
        let namespace = args.get("namespace").and_then(Value::as_str);
        let offset = args.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
        let limit = (args
            .get("limit")
            .and_then(Value::as_u64)
            .unwrap_or(SEARCH_DEFAULT_LIMIT as u64) as usize)
            .clamp(1, SEARCH_MAX_LIMIT);

        let entry_point = intent_match(&query);
        let mut matches: Vec<_> = ctx
            .bindings
            .discovery()
            .into_iter()
            .filter(|b| matches_namespace(b, namespace))
            .map(|b| (b.meta.public_name(), b))
            .filter(|(api_path, b)| {
                query.is_empty()
                    || entry_point(&b.meta.api_path)
                    || api_path.to_lowercase().contains(&query)
                    || b.name.to_lowercase().contains(&query)
                    || b.meta.description.to_lowercase().contains(&query)
            })
            .collect();
        matches.sort_by(|a, b| {
            entry_point(&b.1.meta.api_path)
                .cmp(&entry_point(&a.1.meta.api_path))
                .then_with(|| a.0.cmp(&b.0))
        });

        let total = matches.len();
        let mut items: Vec<Value> = Vec::new();
        for (api_path, entry) in matches.into_iter().skip(offset).take(limit) {
            let (desc, desc_trunc) = compact_text(&entry.meta.description, SEARCH_DESC_BYTES);
            let (sig, sig_trunc) = compact_text(&entry.signature, SEARCH_SIG_BYTES);
            items.push(json!({
                "apiPath": api_path,
                "binding": entry.name,
                "signature": sig,
                "description": desc,
                "descriptionTruncated": desc_trunc,
                "signatureTruncated": sig_trunc,
            }));
            let page_est = serde_json::to_vec(&items).map(|b| b.len()).unwrap_or(0);
            if page_est > SEARCH_MAX_BYTES && items.len() > 1 {
                items.pop();
                break;
            }
        }
        let has_more = offset + items.len() < total;
        Ok(json!({
            "items": items,
            "total": total,
            "hasMore": has_more,
            "nextOffset": if has_more { json!(offset + items.len()) } else { Value::Null },
        }))
    }
}

struct CapabilitiesDescribe {
    meta: CapabilityMeta,
}

#[async_trait]
impl Capability for CapabilitiesDescribe {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        Self::describe(&ctx.bindings.discovery(), args)
    }
}

impl CapabilitiesDescribe {
    fn describe(entries: &[Binding<'_>], args: Value) -> Result<Value, CapabilityError> {
        let describe_one = |name: &str| -> Value {
            let path = crate::capability::tool_path(name);
            // Resolve the spelling the SDK actually advertises before tool_path
            // strips a tools. prefix or interprets a remapped name as a wire path.
            let found = if entries
                .first()
                .is_some_and(|e| matches!(e.language, "Python" | "Janet"))
            {
                entries
                    .iter()
                    .find(|b| b.name == name)
                    .or_else(|| entries.iter().find(|b| b.meta.tool_name == name))
                    .or_else(|| entries.iter().find(|b| b.meta.api_path == path))
            } else {
                entries
                    .iter()
                    .find(|b| b.meta.api_path == path || b.meta.tool_name == name || b.name == name)
            };
            match found {
                Some(entry) => {
                    let m = entry.meta;
                    let mut obj = summary_json(entry);
                    if let Some(map) = obj.as_object_mut() {
                        map.insert("parameters".into(), m.params_schema.clone());
                        map.insert("resultSchema".into(), m.result_schema.clone());
                        map.insert(
                            "resultShape".into(),
                            Value::String(crate::capability::format_result_shape(&m.result_schema)),
                        );
                        map.insert("signature".into(), Value::String(entry.signature.clone()));
                    }
                    obj
                }
                None => Value::Null,
            }
        };

        if let Some(names) = args.get("names").and_then(Value::as_array) {
            let out: Vec<Value> = names
                .iter()
                .map(|v| v.as_str().map(describe_one).unwrap_or(Value::Null))
                .collect();
            Ok(Value::Array(out))
        } else if let Some(name) = args.get("name").and_then(Value::as_str) {
            Ok(describe_one(name))
        } else {
            Err(CapabilityError::invalid_args(
                "capabilities.describe",
                "Expected 'name' string or 'names' array.",
            ))
        }
    }
}

fn capability_summary_schema() -> Value {
    json!({
        "type": "object",
        "required": ["name", "apiPath", "binding", "language", "argumentMode", "toolName", "description"],
        "properties": {
            "name": { "type": "string" },
            "apiPath": { "type": "string" },
            "binding": { "type": "string" },
            "language": { "type": "string" },
            "argumentMode": { "type": "string", "enum": ["single", "spread"] },
            "toolName": { "type": "string" },
            "description": { "type": "string" }
        }
    })
}

fn capability_detail_schema() -> Value {
    json!({
        "type": "object",
        "required": ["name", "apiPath", "binding", "language", "argumentMode", "toolName", "description", "parameters", "resultSchema", "resultShape", "signature"],
        "properties": {
            "name": { "type": "string" },
            "apiPath": { "type": "string" },
            "binding": { "type": "string" },
            "language": { "type": "string" },
            "argumentMode": { "type": "string", "enum": ["single", "spread"] },
            "toolName": { "type": "string" },
            "description": { "type": "string" },
            // External schemas are opaque JSON, including booleans and null defaults.
            "parameters": {},
            "resultSchema": {},
            "resultShape": { "type": "string" },
            "signature": { "type": "string" }
        }
    })
}

pub fn register(catalog: &CapabilityCatalog) {
    catalog.register(Arc::new(CapabilitiesList {
        meta: CapabilityMeta {
            tool_name: "__cant_capabilities_list".into(),
            api_path: vec!["capabilities".into(), "list".into()],
            description: "List the live callable capability catalog, optionally filtered by namespace prefix.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "namespace": { "type": "string", "description": "Optional API namespace prefix, e.g. files or system." }
                }
            }),
            result_schema: json!({
                "type": "array",
                "items": capability_summary_schema()
            }),
            arguments: Arguments::Inferred,
        },
    }));

    catalog.register(Arc::new(CapabilitiesSearch {
        meta: CapabilityMeta {
            tool_name: "__cant_capabilities_search".into(),
            api_path: vec!["capabilities".into(), "search".into()],
            description: "Search callable capabilities by purpose or case-insensitive substring in API paths, bindings, or descriptions. Returns compact paginated signatures.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "query": { "type": "string" },
                    "namespace": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 50 },
                    "offset": { "type": "integer", "minimum": 0 }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["items", "total", "hasMore", "nextOffset"],
                "properties": {
                    "items": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "required": ["apiPath", "binding", "signature", "description", "descriptionTruncated", "signatureTruncated"],
                            "properties": {
                                "apiPath": { "type": "string" },
                                "binding": { "type": "string" },
                                "signature": { "type": "string" },
                                "description": { "type": "string" },
                                "descriptionTruncated": { "type": "boolean" },
                                "signatureTruncated": { "type": "boolean" }
                            }
                        }
                    },
                    "total": { "type": "integer" },
                    "hasMore": { "type": "boolean" },
                    "nextOffset": { "type": ["integer", "null"] }
                }
            }),
            arguments: Arguments::positional(&["query"]),
        },
    }));

    catalog.register(Arc::new(CapabilitiesDescribe {
        meta: CapabilityMeta {
            tool_name: "__cant_capabilities_describe".into(),
            api_path: vec!["capabilities".into(), "describe".into()],
            description: "Describe one or more callable capabilities with full descriptions, parameter/result JSON schemas, and compact resultShape.".into(),
            params_schema: json!({
                "anyOf": [
                    {
                        "type": "object",
                        "additionalProperties": false,
                        "required": ["name"],
                        "properties": { "name": { "type": "string" } }
                    },
                    {
                        "type": "object",
                        "additionalProperties": false,
                        "required": ["names"],
                        "properties": { "names": { "type": "array", "items": { "type": "string" } } }
                    }
                ]
            }),
            result_schema: json!({
                "oneOf": [
                    capability_detail_schema(),
                    { "type": "null" },
                    { "type": "array", "items": { "oneOf": [capability_detail_schema(), { "type": "null" }] } }
                ]
            }),
            arguments: Arguments::positional(&["name"]),
        },
    }));
}

#[test]
fn python_discovery_prefers_sdk_names_then_tools_then_wire_paths() {
    let meta = |root: &str, tool: &str| CapabilityMeta {
        api_path: vec![root.into(), "start".into()],
        tool_name: tool.into(),
        description: String::new(),
        params_schema: json!({}),
        result_schema: json!({}),
        arguments: Arguments::Inferred,
    };
    let metas = [
        meta("jobs", "raw"),
        meta("local", "jobs.start"),
        meta("background", "script"),
    ];
    let mut entries = metas
        .iter()
        .zip(["jobs.other", "local.start", "jobs.start"])
        .map(|(meta, name)| Binding {
            meta,
            name,
            language: "Python",
            signature: format!("{name}()"),
        })
        .collect::<Vec<_>>();
    assert!(matches_namespace(&entries[2], Some("jobs/start")));
    assert!(matches_namespace(&entries[2], Some("background")));
    assert!(!matches_namespace(&entries[2], Some("job")));
    assert!(!matches_namespace(&entries[2], Some("jobs.start.x")));
    for _ in 0..2 {
        let batch = CapabilitiesDescribe::describe(
            &entries,
            json!({"names": ["jobs.start", "jobs/start", "tools.jobs.start", "script", "unknown"]}),
        )
        .unwrap();
        assert_eq!(batch[0]["apiPath"], "background.start");
        assert_eq!(batch[1]["binding"], "jobs.other");
        assert_eq!(batch[2], batch[1]);
        assert_eq!(batch[3], batch[0]);
        assert!(batch[4].is_null());
        entries.reverse();
    }
    entries.pop();
    assert_eq!(
        CapabilitiesDescribe::describe(&entries, json!({"name": "jobs.start"})).unwrap()["binding"],
        "local.start"
    );
}

#[test]
fn janet_discovery_prefers_exact_symbols_and_matches_whole_segments() {
    let meta = |root: &str, tool: &str| CapabilityMeta {
        api_path: vec![root.into(), "start".into()],
        tool_name: tool.into(),
        description: String::new(),
        params_schema: json!({}),
        result_schema: json!({}),
        arguments: Arguments::Inferred,
    };
    // Exercise lookup independently of catalog admission, in both orders.
    let metas = [meta("jobs", "other"), meta("background", "script")];
    let mut entries = metas
        .iter()
        .zip(["tools/jobs/start", "jobs/start"])
        .map(|(meta, name)| Binding {
            meta,
            name,
            language: "Janet",
            signature: format!("({name} argv)"),
        })
        .collect::<Vec<_>>();
    assert!(matches_namespace(&entries[0], Some("tools/jobs/")));
    for ns in ["jobs", "jobs/", "jobs/start", "background.start"] {
        assert!(matches_namespace(&entries[1], Some(ns)));
    }
    for ns in ["job", "jobs/sta", "jobs/start/other", "tools"] {
        assert!(!matches_namespace(&entries[1], Some(ns)));
    }
    for _ in 0..2 {
        let batch = CapabilitiesDescribe::describe(&entries,
            json!({"names": ["jobs/start", "tools/jobs/start", "script", "background.start", "jobs/missing"]}),
        ).unwrap();
        assert_eq!(batch[0]["apiPath"], "background.start");
        assert_eq!(batch[1]["apiPath"], "jobs.start");
        assert_eq!(batch[2], batch[0]);
        assert_eq!(batch[3], batch[0]);
        assert!(batch[4].is_null());
        entries.reverse();
    }
}

#[test]
fn describe_preserves_external_schemas_in_single_and_batch_results() {
    use crate::capability::semantic::Type;
    use crate::language::{GuestLanguage, StubLang};
    use cant_protocol::daemon::ExternalCapabilitySpec;

    let catalog = CapabilityCatalog::new();
    register(&catalog);
    let cap = catalog
        .get_by_api_path(&["capabilities".into(), "describe".into()])
        .unwrap();
    let meta = cap.meta();
    let result = Type::result(&meta.api_path, &meta.result_key());

    for mut spec in [
        json!({}),
        json!({"paramsSchema": null, "resultSchema": null}),
        json!({"paramsSchema": true, "resultSchema": false}),
        json!({
            "paramsSchema": {"properties": {"itemID": {"type": "string"}}},
            "resultSchema": {"x-demo": {"raw.Key": [null, true, 3]}}
        }),
    ] {
        spec["apiPath"] = json!(["demo", "getState"]);
        spec["toolName"] = json!("demo_lookup");
        spec["description"] = json!("Look up a demo item.");
        let external: ExternalCapabilitySpec = serde_json::from_value(spec.clone()).unwrap();
        let plan = StubLang.project(vec![external.into()]);
        let describe = |args| CapabilitiesDescribe::describe(&plan.discovery(), args).unwrap();
        let detail = describe(json!({"name": "demo_lookup"}));
        result.check(&detail).unwrap();
        assert_eq!(detail["apiPath"], "demo.getState");
        assert_eq!(detail["parameters"], spec["paramsSchema"]);
        assert_eq!(detail["resultSchema"], spec["resultSchema"]);
        let batch = describe(json!({"names": ["demo/getState", "demo/missing"]}));
        result.check(&batch).unwrap();
        assert_eq!(batch, json!([detail, null]));

        for key in ["parameters", "resultSchema"] {
            let mut incomplete = detail.clone();
            incomplete.as_object_mut().unwrap().remove(key);
            assert!(result.check(&incomplete).is_err());
        }
    }
}
