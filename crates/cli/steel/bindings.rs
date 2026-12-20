//! Native call shapes are inert metadata. They only lower to the existing path request.
use crate::{json, wire::Bindings};
use cant_lang_steel::bindings::{BindingMode, SteelBinding};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashSet};
use steel::{rvals::Result, SteelVal};

pub fn validate(bindings: &Bindings) -> Result<()> {
    if bindings.steel_bindings.len() > 4096 {
        return Err(json::error("Too many Steel bindings"));
    }
    let mut names = HashSet::new();
    let mut paths = HashSet::new();
    for binding in &bindings.steel_bindings {
        let legacy = format!("tools.{}", binding.path.join("."));
        if !bindings.api_paths.contains(&binding.path)
            || !paths.insert(&binding.path)
            || !names.insert(&binding.name)
            || (binding.name != legacy
                && (binding.name.len() > 1024
                    || !binding.name.contains('/')
                    || !binding
                        .name
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"/_-$".contains(&c))))
        {
            return Err(json::error("Invalid or duplicate Steel binding identity"));
        }
        let spread = bindings.spread_api_paths.contains(&binding.path);
        if spread != matches!(binding.mode, BindingMode::Spread | BindingMode::Options) {
            return Err(json::error("Invalid Steel binding call shape"));
        }
        binding.validate_call_shape().map_err(json::error)?;
    }
    Ok(())
}

fn keyword(value: &SteelVal) -> Option<&str> {
    if let SteelVal::SymbolV(value) = value {
        value.as_str().strip_prefix("#:")
    } else {
        None
    }
}

fn identifier(value: &SteelVal, names: &BTreeMap<String, String>, location: &str) -> Result<Value> {
    match value {
        SteelVal::SymbolV(name) => names.get(name.as_str()).map(|v| Value::String(v.clone()))
            .ok_or_else(|| json::error(format!("Unknown capability symbol {name}; use a discovered binding or an exact canonical string"))),
        SteelVal::StringV(name) => Ok(Value::String(names.get(name.as_str()).cloned().unwrap_or_else(|| name.to_string()))),
        _ => json::to_json_at(value, location),
    }
}

pub fn arguments(
    binding: &SteelBinding,
    args: &[SteelVal],
    names: &BTreeMap<String, String>,
) -> Result<Value> {
    let argument = |value: &SteelVal, i: usize| {
        json::to_json_at(value, &format!("{} argument {}", binding.name, i + 1))
    };
    match binding.mode {
        BindingMode::Options => {
            let prefix = binding.positional.len();
            let first_keyword = args.iter().position(|value| keyword(value).is_some());
            if let Some(index) = first_keyword {
                if index != prefix {
                    return Err(json::argument_error(format!("{}: expected {prefix} positional arguments before options; missing prefix or mixed options record/keywords", binding.name)));
                }
                let mut values = args[..prefix]
                    .iter()
                    .enumerate()
                    .map(|(i, v)| argument(v, i))
                    .collect::<Result<Vec<_>>>()?;
                let mut options = binding.clone();
                options.mode = BindingMode::Object;
                options.positional.clear();
                values.push(arguments(&options, &args[prefix..], names)?);
                return Ok(Value::Array(values));
            }
            if args.len() < prefix || args.len() > prefix + 1 {
                return Err(json::argument_error(format!(
                    "{}: expected {prefix} positional arguments and an optional options record",
                    binding.name
                )));
            }
            return args
                .iter()
                .enumerate()
                .map(|(i, v)| argument(v, i))
                .collect::<Result<Vec<_>>>()
                .map(Value::Array);
        }
        BindingMode::Spread => {
            if args.iter().any(|value| keyword(value).is_some()) {
                return Err(json::argument_error(format!(
                    "{}: keywords are not supported; use positional arguments",
                    binding.name
                )));
            }
            return args
                .iter()
                .enumerate()
                .map(|(i, v)| argument(v, i))
                .collect::<Result<Vec<_>>>()
                .map(Value::Array);
        }
        BindingMode::Single => {
            return if args.len() == 1 {
                argument(&args[0], 0)
            } else {
                Err(json::argument_error(format!(
                    "{} expects exactly one argument",
                    binding.name
                )))
            }
        }
        BindingMode::Object => {}
    }
    let fail = |message: String| json::argument_error(format!("{}: {message}", binding.name));
    let mut object = Map::new();
    let mut positional = 0;
    let mut saw_keyword = false;
    let mut index = 0;
    while index < args.len() {
        let (field, value) = if let Some(key) = keyword(&args[index]) {
            saw_keyword = true;
            let Some(field) = binding.keywords.iter().find(|field| {
                field.keyword == key || field.aliases.iter().any(|alias| alias == key)
            }) else {
                let available = binding
                    .keywords
                    .iter()
                    .take(12)
                    .map(|field| format!("#:{}", field.keyword))
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(fail(format!(
                    "unknown keyword #:{key}; expected {available}"
                )));
            };
            index += 1;
            if index >= args.len() || keyword(&args[index]).is_some() {
                return Err(fail(format!("missing value for #:{key}")));
            }
            (&field.field, &args[index])
        } else {
            if saw_keyword {
                return Err(fail("positional arguments must precede keywords".into()));
            }
            let Some(field) = binding.positional.get(positional) else {
                return Err(fail(format!(
                    "expected at most {} positional arguments; use keywords for options",
                    binding.positional.len()
                )));
            };
            positional += 1;
            (field, &args[index])
        };
        if object.contains_key(field) {
            return Err(fail(format!("duplicate argument {field}")));
        }
        let keyword = binding
            .keywords
            .iter()
            .find(|entry| &entry.field == field)
            .unwrap();
        let location = format!("{} argument #:{}", binding.name, keyword.keyword);
        let value = if binding.path == ["capabilities", "describe"] && field == "name" {
            identifier(value, names, &location)?
        } else if binding.path == ["capabilities", "describe"] && field == "names" {
            match value {
                SteelVal::ListV(values) => Value::Array(
                    values
                        .iter()
                        .enumerate()
                        .map(|(i, v)| identifier(v, names, &format!("{location}[{i}]")))
                        .collect::<Result<Vec<_>>>()?,
                ),
                _ => json::to_json_at(value, &location)?,
            }
        } else {
            match value {
                SteelVal::SymbolV(s) if keyword.symbols.iter().any(|v| v == s.as_str()) => {
                    Value::String(s.to_string())
                }
                _ => json::to_json_at(value, &location)?,
            }
        };
        object.insert(field.clone(), value);
        index += 1;
    }
    for field in &binding.keywords {
        if field.required && !object.contains_key(&field.field) {
            return Err(fail(format!(
                "missing required argument #:{}",
                field.keyword
            )));
        }
    }
    Ok(Value::Object(object))
}

#[test]
fn builtin_discovery_and_runner_encode_the_same_call_layout() {
    use cant_host::{
        capabilities::register_builtin_capabilities, capability::CapabilityCatalog,
        language::GuestLanguage,
    };
    use serde_json::json;
    let catalog = CapabilityCatalog::new();
    register_builtin_capabilities(&catalog);
    let plan = cant_lang_steel::SteelLanguage.project(catalog.metas());
    let wire: Vec<SteelBinding> = serde_json::from_value(plan.descriptors()).unwrap();
    let discovery = plan.discovery();
    let tool = plan.tool_description();
    assert_eq!(wire.len(), catalog.list().len());
    assert_eq!(wire.len(), discovery.len());
    for (entry, binding) in discovery.iter().zip(&wire) {
        assert_eq!(entry.meta.api_path, binding.path);
        assert_eq!(entry.name, binding.name);
        assert_eq!(binding.mode, BindingMode::Object, "{}", binding.name);
        assert!(tool.contains(&entry.signature), "{}", entry.signature);
    }
    let mut engine = crate::test_engine();
    let mut encode = |name: &str, source: &'static str| {
        let binding = wire.iter().find(|b| b.name == name).unwrap();
        let args = engine.compile_and_run_raw_program(source).unwrap();
        arguments(binding, &args, &BTreeMap::new())
    };
    assert!(tool.contains("(files/read path [#:limit limit] [#:offset offset])"));
    assert_eq!(
        encode("files/read", r#""demo.rs" '#:limit 5 '#:offset 2"#).unwrap(),
        json!({"path":"demo.rs", "limit":5, "offset":2})
    );
    assert!(encode("files/read", "'#:limit 5").is_err());
    assert!(tool.contains("(llm/map prompt items [#:concurrency concurrency] [#:driver driver] [#:max-items maxItems] [#:model model] [#:schema schema] [#:timeout-seconds timeoutSeconds])"));
    assert_eq!(
        encode(
            "llm/map",
            r#""label" '(1 2) '#:concurrency 2 '#:max-items 4"#
        )
        .unwrap(),
        json!({"prompt":"label", "items":[1,2], "concurrency":2, "maxItems":4})
    );
    for source in [
        r#""demo" '#:timeout-seconds 5"#,
        r#""demo" '#:timeout-sec 5"#,
    ] {
        assert_eq!(
            encode("agents/run", source).unwrap(),
            json!({"task":"demo", "timeoutSec":5})
        );
    }
    assert!(encode(
        "agents/run",
        r#""demo" '#:timeout-seconds 5 '#:timeout-sec 6"#
    )
    .is_err());
}

#[test]
fn nullable_required_field_distinguishes_presence_from_value() {
    use cant_host::capability::{Arguments, CapabilityMeta};
    use cant_host::language::GuestLanguage;
    use serde_json::json;
    let plan = cant_lang_steel::SteelLanguage.project(vec![CapabilityMeta {
        tool_name: "demo_choose".into(), api_path: vec!["demo".into(), "choose".into()],
        description: String::new(), result_schema: Value::Null,
        params_schema: json!({"type":"object", "properties":{"choice":{"type":["string","null"]}, "extra":{}}, "required":["choice"]}),
        arguments: Arguments::positional(&["choice"]),
    }]);
    let [binding]: [SteelBinding; 1] = serde_json::from_value(plan.descriptors()).unwrap();
    let call = |args: &[SteelVal]| arguments(&binding, args, &BTreeMap::new());
    assert_eq!(call(&[json::null()]).unwrap(), json!({"choice":null}));
    assert!(call(&[]).is_err());
    assert!(call(&[
        json::null(),
        SteelVal::SymbolV("#:choice".into()),
        json::null()
    ])
    .is_err());
}

#[test]
fn only_opted_in_string_enums_accept_matching_symbols() {
    use cant_host::capability::{Arguments, CapabilityMeta};
    use cant_host::language::GuestLanguage;
    use serde_json::json;

    let meta = CapabilityMeta {
        tool_name: "demo_select".into(),
        api_path: vec!["demo".into(), "select".into()],
        description: String::new(),
        params_schema: json!({"type": "object", "properties": {
            "mode": {"type": "string", "enum": ["fast"], "x-steel-symbols": true},
            "plain": {"type": "string", "enum": ["fast"]}
        }}),
        result_schema: Value::Null,
        arguments: Arguments::positional(&["mode"]),
    };
    let wire = cant_lang_steel::SteelLanguage::new()
        .project(vec![meta])
        .descriptors();
    let [binding]: [SteelBinding; 1] = serde_json::from_value(wire).unwrap();
    let mut engine = crate::test_engine();
    let mut call = |source: &'static str| {
        let args = engine.compile_and_run_raw_program(source).unwrap();
        arguments(&binding, &args, &BTreeMap::new())
    };
    assert_eq!(call("'fast").unwrap(), json!({"mode": "fast"}));
    assert_eq!(call("'#:mode 'fast").unwrap(), json!({"mode": "fast"}));
    assert_eq!(call(r#""fast""#).unwrap(), json!({"mode": "fast"}));
    assert!(call("'slow").is_err());
    assert!(call("'#:plain 'fast").is_err());
    assert!(call("'(fast)").is_err());
}

#[test]
fn pinned_reservations_cover_all_shadowable_runtime_globals() {
    let reserved = cant_lang_steel::catalog::native_reservations();
    let engine = crate::test_engine();
    for name in engine
        .globals()
        .iter()
        .map(|v| v.resolve().to_string())
        .filter(|name| {
            name.contains('/')
                && name.split('/').all(|segment| {
                    !segment.is_empty()
                        && segment.as_bytes()[0].is_ascii_lowercase()
                        && segment
                            .bytes()
                            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
                })
        })
    {
        assert!(reserved.contains(&name), "Reserve Steel primitive {name} in native-reservations.json before upgrading the engine");
    }
}
