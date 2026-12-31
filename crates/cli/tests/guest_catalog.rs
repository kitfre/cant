//! Projection only: no daemon, permissions, guest processes or installed runners.
use cant_host::adapter::AdapterHub;
use cant_host::capabilities::register_builtin_capabilities;
use cant_host::capability::{Arguments, CallShape, CapabilityCatalog};
use cant_host::config::GuestId;
use cant_host::language::{Binding, GuestLanguage};
use cant_lang_janet::{validate_snapshot, JanetLanguage};
use cant_lang_monty::{validate_sdk_paths, MontyBinding, MontyLanguage};
use cant_lang_psychoscript::PsychoScriptLanguage;
use cant_protocol::{daemon::AdapterScope, runner::Bindings};
use serde_json::json;
use std::collections::{HashMap, HashSet};

fn adapter() -> AdapterHub {
    let hub = AdapterHub::new();
    let specs = serde_json::from_value(json!([
        {"toolName":"project/actions", "apiPath":["project","actions"],
         "description":"List project actions", "paramsSchema":{"type":"string"}},
        {"toolName":"board/receipt", "apiPath":["board","receipt"],
         "description":"Record a receipt", "paramsSchema":{
             "type":"object", "additionalProperties":false, "required":["id"],
             "properties":{"id":{"type":"string"}, "summary":{"type":"string"}}}}
    ]))
    .unwrap();
    let (_, rejected) = hub.attach(
        "demo".into(),
        "session".into(),
        AdapterScope::Session,
        false,
        None,
        specs,
        tokio::sync::mpsc::channel(1).0,
    );
    assert!(rejected.is_empty(), "{rejected:?}");
    hub
}

#[test]
fn every_guest_projects_the_whole_catalog() {
    for id in GuestId::ALL {
        match id {
            GuestId::Janet => check_catalog(
                &JanetLanguage::new("cant-janet-runner".into()),
                "Janet",
                janet,
            ),
            GuestId::Lua => check_catalog(
                &cant_lang_lua::LuaLanguage::with_runner("cant-lua-runner".into()),
                "Lua",
                |snapshot, entries| {
                    let rows = cant_lang_lua::validate_snapshot(&snapshot).unwrap();
                    for (row, entry) in rows.iter().zip(entries) {
                        assert_eq!(row.name, entry.name);
                        assert_eq!(row.signature, entry.signature);
                        assert_eq!(row.path, entry.meta.api_path);
                    }
                },
            ),
            GuestId::Monty => check_catalog(&MontyLanguage::default(), "Python", monty),
            GuestId::PsychoScript => check_catalog(
                &PsychoScriptLanguage::with_runner("cant-psychoscript-runner".into()),
                "JavaScript",
                psychoscript,
            ),
        }
    }
}

fn check_catalog(
    guest: &dyn GuestLanguage,
    language: &str,
    check_descriptors: impl Fn(Bindings, &[Binding<'_>]),
) {
    let catalog = CapabilityCatalog::new();
    register_builtin_capabilities(&catalog);
    for live in [false, true] {
        let mut expected = catalog.metas();
        // Registering a duplicate tool ID silently replaces its metadata.
        assert_eq!(catalog.version(), expected.len() as u64);
        let plan = if live {
            let extra = adapter().capabilities_for_session("session");
            assert_eq!(extra.len(), 2);
            let mut incarnations = HashMap::new();
            for cap in extra {
                let path = &cap.meta().api_path;
                assert!(guest.admits_path(path), "{path:?}");
                incarnations.insert(path.clone(), cap.incarnation());
                expected.push(cap.meta().clone());
            }
            guest.project_live(expected.clone(), &incarnations)
        } else {
            guest.project(expected.clone())
        };

        // Compare against the input, not just the plan: a projection could
        // silently drop the same operation from every one of its surfaces.
        let entries = plan.discovery();
        let descriptors = plan.descriptors();
        assert_eq!(plan.metas().len(), expected.len(), "{language}: metadata");
        assert_eq!(entries.len(), expected.len(), "{language}: discovery");
        assert_eq!(
            descriptors.as_array().unwrap().len(),
            expected.len(),
            "{language}: descriptors"
        );
        let signature = |op: &str| {
            entries
                .iter()
                .find(|b| b.meta.api_path == ["modules", op])
                .unwrap()
                .signature
                .as_str()
        };
        let save = signature("save");
        match language {
            "Janet" => assert!(save.starts_with("(modules/save name source based-on)")),
            "Python" => assert!(save.starts_with("modules.save(name, source, based_on)")),
            "Lua" => {
                assert!(save.starts_with("modules.save({") && save.contains("basedOn"));
                assert_eq!(signature("list"), "modules.list()");
            }
            "JavaScript" => {
                assert!(save.starts_with("cant().modules.save({") && save.contains("basedOn"));
                assert_eq!(signature("list"), "cant().modules.list()");
            }
            _ => unreachable!(),
        }
        let mut paths = HashSet::new();
        let mut owners = HashMap::new();
        for ((meta, projected), entry) in expected.iter().zip(plan.metas()).zip(&entries) {
            let path = &meta.api_path;
            assert!(paths.insert(path), "duplicate path {path:?}");
            assert_eq!(projected, meta);
            assert_eq!(entry.meta, meta);
            assert_eq!(entry.language, language);
            assert_eq!(entry.name, guest.binding_key(path), "{path:?}");
            assert!(
                entry.signature.contains(entry.name),
                "{path:?}: {}",
                entry.signature
            );
            // A native alias must not occupy another operation's displaced spelling.
            for key in [
                entry.name.to_owned(),
                guest.raw_binding_key(path),
                meta.tool_name.clone(),
            ] {
                if let Some(owner) = owners.insert(key.clone(), path) {
                    assert_eq!(owner, path, "{language}: ambiguous {key}");
                }
            }
        }
        let snapshot = Bindings {
            api_paths: expected.iter().map(|m| m.api_path.clone()).collect(),
            spread_api_paths: expected
                .iter()
                .filter(|m| m.arguments == Arguments::Spread)
                .map(|m| m.api_path.clone())
                .collect(),
            language_bindings: descriptors,
        };
        check_descriptors(snapshot, &entries);
    }
}

fn janet(snapshot: Bindings, entries: &[Binding<'_>]) {
    // The worker reconstructs names and signatures from these descriptors.
    for (b, entry) in validate_snapshot(&snapshot).unwrap().iter().zip(entries) {
        assert_eq!(b.name(), entry.name);
        assert_eq!(b.signature(), entry.signature);
        assert_eq!(
            b.name().starts_with("tools/"),
            b.incarnation() != 0,
            "{}",
            b.name()
        );
    }
}

fn monty(snapshot: Bindings, entries: &[Binding<'_>]) {
    let rows: Vec<MontyBinding> = serde_json::from_value(snapshot.language_bindings).unwrap();
    validate_sdk_paths(&rows).unwrap();
    for (row, entry) in rows.iter().zip(entries) {
        row.validate(entry.meta.arguments == Arguments::Spread)
            .unwrap();
        assert_eq!(row.path, entry.meta.api_path);
        assert_eq!(row.name, entry.name);
        assert_eq!(row.signature, entry.signature);
    }
}

fn psychoscript(snapshot: Bindings, entries: &[Binding<'_>]) {
    let rows = snapshot.language_bindings.as_array().unwrap();
    for (row, entry) in rows.iter().zip(entries) {
        let name = entry.meta.public_name();
        assert_eq!(row["path"], json!(entry.meta.api_path));
        assert_eq!(row["name"], entry.name);
        assert_eq!(entry.name, name);
        assert_eq!(row["signature"], entry.signature);
        assert!(entry.signature.starts_with(&format!("cant().{name}(")));
        let kind = match entry.meta.call_shape() {
            CallShape::Single => "value",
            CallShape::Spread => "spread",
            CallShape::Object { fields, .. } if fields.is_empty() => "none",
            CallShape::Object { .. } => "object",
        };
        assert_eq!(row["kind"], kind, "{name}");
    }
}
