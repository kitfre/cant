pub mod context;
pub mod discovery;
pub mod files;
mod json;
pub mod llm;
pub(crate) mod modules;
pub mod net;
pub mod output;
pub mod process;
pub(crate) mod pty;
mod sqlite;
mod unix;
pub mod workspace;
pub(crate) mod workspaces;

use crate::capability::CapabilityCatalog;

pub fn register_builtin_capabilities(catalog: &CapabilityCatalog) {
    files::register(catalog);
    json::register(catalog);
    sqlite::register(catalog);
    process::register(catalog);
    pty::register(catalog);
    output::register(catalog);
    workspace::register(catalog);
    modules::register(catalog);
    workspaces::register(catalog);
    net::register(catalog);
    unix::register(catalog);
    llm::register(catalog);
    context::register(catalog);
    crate::jobs::register_job_capabilities(catalog);
    crate::comms::register_comms_capabilities(catalog);
    crate::sessions::register_session_capabilities(catalog);
    discovery::register(catalog);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capability::format_result_shape;
    use serde_json::Value;

    #[test]
    fn all_builtin_capabilities_expose_concrete_result_schemas_and_shapes() {
        let catalog = CapabilityCatalog::new();
        register_builtin_capabilities(&catalog);
        let metas = catalog.metas();
        assert!(
            metas.len() >= 70,
            "expected full built-in catalog, got {}",
            metas.len()
        );

        // Only genuinely arbitrary JSON payloads may omit concrete object properties.
        const DYNAMIC_ALLOWLIST: &[&str] = &[
            "json.decode",
            "room.get",
            "room.document",
            "unix.request",
            "workspace.pins",
        ];

        for meta in &metas {
            let name = meta.public_name();
            let shape = format_result_shape(&meta.result_schema);
            assert!(
                !shape.is_empty(),
                "capability `{name}` produced empty resultShape"
            );
            if DYNAMIC_ALLOWLIST.contains(&name.as_str()) {
                continue;
            }
            let obj = meta
                .result_schema
                .as_object()
                .unwrap_or_else(|| panic!("capability `{name}` result_schema must be an object"));
            assert!(
                !obj.is_empty(),
                "capability `{name}` has empty placeholder result_schema"
            );
            assert_ne!(
                shape, "object",
                "capability `{name}` has bare placeholder object result_schema: {}",
                meta.result_schema
            );
            assert_ne!(
                shape, "[object]",
                "capability `{name}` has bare placeholder array<object> result_schema: {}",
                meta.result_schema
            );
            assert_ne!(
                shape, "[any]",
                "capability `{name}` has untyped array result_schema: {}",
                meta.result_schema
            );
            if obj.get("type").and_then(Value::as_str) == Some("object") {
                let has_props = obj
                    .get("properties")
                    .and_then(Value::as_object)
                    .is_some_and(|p| !p.is_empty());
                assert!(
                    has_props,
                    "object capability `{name}` must declare concrete properties: {}",
                    meta.result_schema
                );
            }
            if obj.get("type").and_then(Value::as_str) == Some("array") {
                let items = obj
                    .get("items")
                    .and_then(Value::as_object)
                    .unwrap_or_else(|| panic!("array capability `{name}` must declare items"));
                if items.get("type").and_then(Value::as_str) == Some("object") {
                    let has_props = items
                        .get("properties")
                        .and_then(Value::as_object)
                        .is_some_and(|p| !p.is_empty());
                    assert!(
                        has_props,
                        "array capability `{name}` item object must declare concrete properties: {}",
                        meta.result_schema
                    );
                }
            }
        }

        // Spot-check key rendered shapes agents rely on.
        let by_name = |name: &str| {
            metas
                .iter()
                .find(|m| m.public_name() == name)
                .map(|m| format_result_shape(&m.result_schema))
                .unwrap_or_else(|| panic!("missing capability `{name}`"))
        };
        assert_eq!(
            by_name("capabilities.list"),
            "[{apiPath, argumentMode, binding, description, language, name, toolName}]"
        );
        assert!(by_name("room.list").contains("bindings: [{"));
        assert!(by_name("room.list").contains("channelId"));
        assert!(by_name("sessions.list").contains("sessions: [{"));
        assert!(by_name("sessions.list").contains("pendingPermissions: [{"));
        assert_eq!(by_name("workspace.unpin"), "boolean");
        assert_eq!(by_name("workspace.pins"), "object<string, any>");
        assert!(by_name("workspace.stats").contains("evaluations"));
        assert!(by_name("workspace.stats").contains("restarts: {"));
        assert_eq!(by_name("room.get"), "any");
        assert_eq!(
            by_name("skills.list"),
            "[{description?, digest, name, origin}]"
        );
        assert_eq!(
            by_name("skills.read"),
            "{description?, digest, markdown, name, origin, path?}"
        );
        assert!(by_name("llm.ask").contains("structured"));
        assert!(by_name("llm.ask").contains("durationMs"));
        assert!(by_name("llm.map").contains("results: [{"));
        assert!(by_name("llm.map").contains("succeeded"));
    }
}
