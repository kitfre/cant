//! Canonical Protocol v2 JSON Schema (Draft 2020-12) generator and contract tests.
//!
//! Gated behind the optional `schema` feature so `cant-protocol` stays minimal for
//! lightweight dependents while `cant protocol schema`, checked-in `docs/protocol/v2.schema.json`,
//! and CI contract tests share one single source of truth derived directly from serde wire types.

use crate::daemon::{
    DaemonEvent, DaemonRequest, DaemonResponse, HealthResponse, WsClientFrame, WsServerFrame,
    EPHEMERAL_EVENT_TAGS, PROTOCOL_V2, WS_ONLY_REQUEST_TAGS,
};
use schemars::generate::SchemaSettings;
use schemars::{JsonSchema, SchemaGenerator};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;

/// Stable schema identifier for Cant Protocol v2.
pub const PROTOCOL_V2_SCHEMA_ID: &str = "https://cant.dev/schemas/protocol-v2.schema.json";

/// Detect the single discriminator property name for any internally tagged union `$def`
/// whose `oneOf` variants all require a string `const` on that key (with distinct const values).
fn detect_discriminator(def: &Value) -> Option<String> {
    let variants = def.get("oneOf")?.as_array()?;
    if variants.is_empty() {
        return None;
    }
    let mut shared: Option<BTreeSet<String>> = None;
    for variant in variants {
        let props = variant.get("properties")?.as_object()?;
        let required: BTreeSet<&str> = variant
            .get("required")?
            .as_array()?
            .iter()
            .filter_map(Value::as_str)
            .collect();
        let keys: BTreeSet<String> = props
            .iter()
            .filter(|(k, v)| {
                required.contains(k.as_str())
                    && v.get("type").and_then(Value::as_str) == Some("string")
                    && v.get("const").and_then(Value::as_str).is_some()
            })
            .map(|(k, _)| k.clone())
            .collect();
        shared = Some(match shared {
            None => keys,
            Some(prev) => prev.intersection(&keys).cloned().collect(),
        });
    }
    let candidates = shared?;
    if candidates.len() != 1 {
        return None;
    }
    let tag_key = candidates.into_iter().next()?;
    let mut tags = BTreeSet::new();
    for variant in variants {
        let tag = variant["properties"][&tag_key]["const"].as_str()?;
        if !tags.insert(tag) {
            return None;
        }
    }
    Some(tag_key)
}

/// Emit the canonical, deterministically ordered Protocol v2 JSON Schema (Draft 2020-12)
/// covering all 6 wire roots (`HealthResponse`, `DaemonRequest`, `DaemonResponse`,
/// `DaemonEvent`, `WsClientFrame`, `WsServerFrame`) plus top-level `"x-cant"` transport metadata.
pub fn protocol_v2_schema() -> Value {
    let mut generator = SchemaSettings::draft2020_12().into_generator();

    fn register_root<T: JsonSchema>(
        gen: &mut SchemaGenerator,
        defs: &mut Map<String, Value>,
        roots: &mut Map<String, Value>,
    ) {
        let name = T::schema_name().into_owned();
        let schema = gen.subschema_for::<T>();
        let val = serde_json::to_value(schema).expect("schemars Schema serializes to JSON");
        if val.get("$ref").is_none() {
            defs.insert(name.clone(), val);
        }
        roots.insert(name.clone(), json!({ "$ref": format!("#/$defs/{name}") }));
    }

    let mut defs = Map::new();
    let mut roots = Map::new();

    register_root::<HealthResponse>(&mut generator, &mut defs, &mut roots);
    register_root::<DaemonRequest>(&mut generator, &mut defs, &mut roots);
    register_root::<DaemonResponse>(&mut generator, &mut defs, &mut roots);
    register_root::<DaemonEvent>(&mut generator, &mut defs, &mut roots);
    register_root::<WsClientFrame>(&mut generator, &mut defs, &mut roots);
    register_root::<WsServerFrame>(&mut generator, &mut defs, &mut roots);

    for (k, v) in generator.take_definitions(true) {
        defs.insert(k, v);
    }

    let mut discriminators = Map::new();
    for (name, def) in &defs {
        if let Some(tag) = detect_discriminator(def) {
            discriminators.insert(name.clone(), Value::String(tag));
        }
    }

    let mut root = Map::new();
    root.insert(
        "$schema".into(),
        Value::String("https://json-schema.org/draft/2020-12/schema".into()),
    );
    root.insert("$id".into(), Value::String(PROTOCOL_V2_SCHEMA_ID.into()));
    root.insert("title".into(), Value::String("Cant Protocol v2".into()));
    root.insert(
        "description".into(),
        Value::String(
            "Canonical wire schema for Cant Daemon Protocol v2 (HTTP/1.1 + WebSocket).".into(),
        ),
    );
    root.insert(
        "x-cant".into(),
        json!({
            "protocol": PROTOCOL_V2,
            "endpoints": {
                "health": "GET /v2/health",
                "rpc": "POST /v2/rpc",
                "ws": "GET /v2/ws",
            },
            "roots": Value::Object(roots),
            "discriminators": Value::Object(discriminators),
            "ephemeralEvents": EPHEMERAL_EVENT_TAGS,
            "wsOnlyRequests": WS_ONLY_REQUEST_TAGS,
            "wsOnlyConditionalRequests": {
                "channel_send": "when reply_capabilities is non-empty",
            },
        }),
    );
    root.insert("$defs".into(), Value::Object(defs));
    Value::Object(root)
}

/// Emit the pretty-printed canonical Protocol v2 schema JSON with trailing newline.
pub fn protocol_v2_schema_json() -> String {
    let mut out = serde_json::to_string_pretty(&protocol_v2_schema())
        .expect("protocol_v2_schema serializes to JSON");
    out.push('\n');
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::{
        ExternalCapabilitySpec, ResyncReason, RoomBinding, RoomBindingKind, RoomChangeOp,
        RoomEnvChange,
    };
    use crate::pool::{
        LeaseId, PoolReply, PoolRequest, PoolSnapshot, Revision, SccacheMode, SlotId, SlotVersion,
        UnavailableRepo,
    };
    use std::path::PathBuf;

    fn collect_refs<'a>(val: &'a Value, out: &mut Vec<&'a str>) {
        match val {
            Value::Object(map) => {
                if let Some(r) = map.get("$ref").and_then(Value::as_str) {
                    out.push(r);
                }
                for v in map.values() {
                    collect_refs(v, out);
                }
            }
            Value::Array(items) => {
                for item in items {
                    collect_refs(item, out);
                }
            }
            _ => {}
        }
    }

    fn union_tags(defs: &Map<String, Value>, name: &str, disc: &str) -> BTreeSet<String> {
        defs[name]["oneOf"]
            .as_array()
            .expect("union oneOf")
            .iter()
            .map(|v| {
                v["properties"][disc]["const"]
                    .as_str()
                    .expect("variant const tag")
                    .to_owned()
            })
            .collect()
    }

    /// Minimal structural validator for wire fixtures against our emitted Draft 2020-12 `$defs`.
    fn validate_against(
        defs: &Map<String, Value>,
        schema: &Value,
        value: &Value,
    ) -> Result<(), String> {
        if schema.as_bool() == Some(true) {
            return Ok(());
        }
        if schema.as_bool() == Some(false) {
            return Err(format!("false schema rejected {value}"));
        }
        if let Some(r) = schema.get("$ref").and_then(Value::as_str) {
            let name = r
                .strip_prefix("#/$defs/")
                .ok_or_else(|| format!("unexpected $ref {r}"))?;
            let target = defs
                .get(name)
                .ok_or_else(|| format!("missing $def {name}"))?;
            return validate_against(defs, target, value);
        }
        if let Some(expected) = schema.get("const") {
            if value != expected {
                return Err(format!("expected const {expected}, got {value}"));
            }
        }
        if let Some(enum_vals) = schema.get("enum").and_then(Value::as_array) {
            if !enum_vals.contains(value) {
                return Err(format!("value {value} not in enum {enum_vals:?}"));
            }
        }
        if let Some(any_of) = schema.get("anyOf").and_then(Value::as_array) {
            if !any_of
                .iter()
                .any(|s| validate_against(defs, s, value).is_ok())
            {
                return Err(format!("value {value} matched no branch of anyOf"));
            }
        }
        if let Some(one_of) = schema.get("oneOf").and_then(Value::as_array) {
            let matches = one_of
                .iter()
                .filter(|s| validate_against(defs, s, value).is_ok())
                .count();
            if matches != 1 {
                return Err(format!(
                    "value {value} matched {matches} branches of oneOf (expected 1)"
                ));
            }
        }
        if let Some(all_of) = schema.get("allOf").and_then(Value::as_array) {
            for s in all_of {
                validate_against(defs, s, value)?;
            }
        }
        if let Some(ty) = schema.get("type") {
            let matches_type = |t: &str| match t {
                "null" => value.is_null(),
                "boolean" => value.is_boolean(),
                "integer" => value.is_i64() || value.is_u64(),
                "number" => value.is_number(),
                "string" => value.is_string(),
                "array" => value.is_array(),
                "object" => value.is_object(),
                _ => false,
            };
            let ok = match ty {
                Value::String(s) => matches_type(s),
                Value::Array(ts) => ts.iter().filter_map(Value::as_str).any(matches_type),
                _ => false,
            };
            if !ok {
                return Err(format!("expected type {ty}, got {value}"));
            }
        }
        if let Some(obj) = value.as_object() {
            if let Some(req) = schema.get("required").and_then(Value::as_array) {
                for key in req.iter().filter_map(Value::as_str) {
                    if !obj.contains_key(key) {
                        return Err(format!("missing required key '{key}' in {value}"));
                    }
                }
            }
            let props = schema.get("properties").and_then(Value::as_object);
            let disallow_extra =
                schema.get("additionalProperties").and_then(Value::as_bool) == Some(false);
            for (k, v) in obj {
                if let Some(prop_schema) = props.and_then(|p| p.get(k)) {
                    validate_against(defs, prop_schema, v)?;
                } else if let Some(extra_schema) =
                    schema.get("additionalProperties").filter(|s| s.is_object())
                {
                    validate_against(defs, extra_schema, v)?;
                } else if disallow_extra {
                    return Err(format!("unexpected extra key '{k}' in {value}"));
                }
            }
        }
        if let Some(arr) = value.as_array() {
            if let Some(item_schema) = schema.get("items") {
                for item in arr {
                    validate_against(defs, item_schema, item)?;
                }
            }
        }
        Ok(())
    }

    #[test]
    fn protocol_v2_schema_is_deterministic_and_matches_checked_in_snapshot() {
        let first = protocol_v2_schema_json();
        let second = protocol_v2_schema_json();
        assert_eq!(
            first, second,
            "protocol_v2_schema_json must be deterministic"
        );

        let checked_in = include_str!("../../../docs/protocol/v2.schema.json");
        assert_eq!(
            first, checked_in,
            "docs/protocol/v2.schema.json is out of date; regenerate with:\n  cargo run --locked -p cant -- protocol schema > docs/protocol/v2.schema.json"
        );
    }

    #[test]
    fn protocol_v2_schema_has_no_dangling_refs_and_consistent_x_cant_metadata() {
        let schema = protocol_v2_schema();
        let defs = schema["$defs"].as_object().expect("$defs object");

        // All 6 roots present and referenced.
        let roots = schema["x-cant"]["roots"].as_object().expect("x-cant.roots");
        for root in [
            "HealthResponse",
            "DaemonRequest",
            "DaemonResponse",
            "DaemonEvent",
            "WsClientFrame",
            "WsServerFrame",
        ] {
            assert!(roots.contains_key(root), "missing root {root}");
            assert!(defs.contains_key(root), "missing $def for root {root}");
        }

        // Zero dangling $refs anywhere in the document.
        let mut refs = Vec::new();
        collect_refs(&schema, &mut refs);
        assert!(!refs.is_empty());
        for r in refs {
            let name = r
                .strip_prefix("#/$defs/")
                .unwrap_or_else(|| panic!("non-local $ref: {r}"));
            assert!(defs.contains_key(name), "dangling $ref: {r}");
        }

        // No generic unprefixed collision names.
        for bad in ["Request", "Response", "Role", "Node", "Kind"] {
            assert!(
                !defs.contains_key(bad),
                "generic $def name '{bad}' should be scoped via schemars(rename = ...)"
            );
        }

        // Discriminators match actual $defs and cover key wire unions.
        let discs = schema["x-cant"]["discriminators"]
            .as_object()
            .expect("discriminators");
        assert_eq!(discs["DaemonRequest"], "type");
        assert_eq!(discs["DaemonResponse"], "type");
        assert_eq!(discs["DaemonEvent"], "event");
        assert_eq!(discs["WsClientFrame"], "kind");
        assert_eq!(discs["WsServerFrame"], "kind");
        assert_eq!(discs["PoolRequest"], "op");
        assert_eq!(discs["PoolReply"], "kind");
        assert_eq!(discs["RoomBinding"], "kind");
        assert_eq!(discs["SkillRequest"], "action");
        assert_eq!(discs["ConversationRequest"], "op");
        assert_eq!(discs["ConversationResponse"], "op");

        // Ephemeral events & WS-only requests exist in DaemonEvent / DaemonRequest tags.
        let event_tags = union_tags(defs, "DaemonEvent", "event");
        for ev in schema["x-cant"]["ephemeralEvents"].as_array().unwrap() {
            let tag = ev.as_str().unwrap();
            assert!(event_tags.contains(tag), "unknown ephemeral event {tag}");
        }
        let req_tags = union_tags(defs, "DaemonRequest", "type");
        for req in schema["x-cant"]["wsOnlyRequests"].as_array().unwrap() {
            let tag = req.as_str().unwrap();
            assert!(req_tags.contains(tag), "unknown wsOnlyRequest {tag}");
        }
        for tag in schema["x-cant"]["wsOnlyConditionalRequests"]
            .as_object()
            .unwrap()
            .keys()
        {
            assert!(
                req_tags.contains(tag),
                "unknown wsOnlyConditionalRequest {tag}"
            );
        }

        // ChannelUpdate.group carries x-nullable-patch marker.
        let ch_update = defs["DaemonRequest"]["oneOf"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["properties"]["type"]["const"] == "channel_update")
            .expect("channel_update variant");
        assert_eq!(ch_update["properties"]["group"]["x-nullable-patch"], true);
    }

    #[test]
    fn protocol_v2_schema_validates_representative_wire_fixtures() {
        let schema = protocol_v2_schema();
        let defs = schema["$defs"].as_object().unwrap();

        let health = HealthResponse {
            protocol: PROTOCOL_V2,
            version: "0.1.0".into(),
            pid: 42,
            supervised: true,
            languages: vec!["janet".into()],
            drivers: vec!["pi".into()],
            epoch: "ep-demo".into(),
            earliest_seq: 0,
            latest_seq: 10,
        };
        validate_against(defs, &defs["HealthResponse"], &json!(health)).unwrap();

        let ws_frames: Vec<WsClientFrame> = vec![
            WsClientFrame::Sync {
                epoch: Some("ep-demo".into()),
                since: Some(5),
                session_id: None,
                include_channels: true,
                include_channel_updates: true,
                include_workspace_pool: true,
                include_output: false,
            },
            WsClientFrame::Request {
                id: "req-1".into(),
                idempotency_key: Some("idem-1".into()),
                request: DaemonRequest::WorkspacePool {
                    request: PoolRequest::UpsertRepo {
                        repo: PathBuf::from("/workspace/demo"),
                        slots: Some(4),
                        base_ref: Some("trunk".into()),
                        sccache: Some(SccacheMode::Auto),
                        overlay: None,
                        run_cmd: None,
                    },
                },
            },
            WsClientFrame::Request {
                id: "req-2".into(),
                idempotency_key: None,
                request: DaemonRequest::ChannelUpdate {
                    channel: "ch-1".into(),
                    group: Some(None),
                    session_id: None,
                    name: Some("demo".into()),
                    topic: None,
                    visibility: None,
                    pinned: Some(true),
                    hub: None,
                    ephemeral: None,
                },
            },
            WsClientFrame::Request {
                id: "req-3".into(),
                idempotency_key: None,
                request: DaemonRequest::ChannelSend {
                    target: "ch-1".into(),
                    body: "hello".into(),
                    session_id: None,
                    handle: Some("alice".into()),
                    cwd: None,
                    reply_capabilities: vec![ExternalCapabilitySpec {
                        tool_name: "demo_ping".into(),
                        api_path: vec!["demo".into(), "ping".into()],
                        description: "ping".into(),
                        params_schema: json!({ "type": "object" }),
                        result_schema: json!({ "type": "object" }),
                        positional: None,
                    }],
                },
            },
        ];
        for frame in &ws_frames {
            validate_against(defs, &defs["WsClientFrame"], &json!(frame)).unwrap();
        }
        if let WsClientFrame::Request { request, .. } = &ws_frames[3] {
            assert!(request.is_ws_only());
        }

        let server_frames: Vec<WsServerFrame> = vec![
            WsServerFrame::Synced {
                epoch: "ep-demo".into(),
                seq: 10,
            },
            WsServerFrame::ResyncRequired {
                epoch: "ep-demo".into(),
                earliest_seq: 1,
                latest_seq: 10,
                reason: ResyncReason::CursorEvicted,
            },
            WsServerFrame::Response {
                id: "req-1".into(),
                response: DaemonResponse::WorkspacePool {
                    reply: PoolReply::Diff {
                        slot_id: SlotId("slot-1".into()),
                        base_ref: "trunk".into(),
                        base_rev: Some(Revision("abc".into())),
                        head_rev: Some(Revision("def".into())),
                        stat: "1 file changed".into(),
                        diff: "+ok\n".into(),
                        truncated: false,
                    },
                },
            },
            WsServerFrame::Event {
                seq: Some(11),
                event: DaemonEvent::WorkspacePoolUpdated {
                    snapshot: PoolSnapshot {
                        epoch: "ep-demo".into(),
                        rev: 1,
                        repos: vec![],
                        unavailable_repos: vec![UnavailableRepo {
                            repo: PathBuf::from("/workspace/missing"),
                            reason: "not found".into(),
                        }],
                        nodes: vec![],
                    },
                },
            },
            WsServerFrame::Event {
                seq: None,
                event: DaemonEvent::SessionDelta {
                    session_id: "sess-1".into(),
                    text: "hi".into(),
                    reply_position: None,
                },
            },
        ];
        for frame in &server_frames {
            validate_against(defs, &defs["WsServerFrame"], &json!(frame)).unwrap();
        }
        if let WsServerFrame::Event { event, .. } = &server_frames[4] {
            assert!(event.is_ephemeral());
        }

        let binding_val = RoomBinding {
            key: "room/digest".into(),
            kind: RoomBindingKind::Value {
                value: json!({ "direction": "ship" }),
            },
            owner_handle: "steward".into(),
            owner_session_id: "sess-1".into(),
            doc: Some("digest".into()),
            shape: "hash{direction}".into(),
            rev: 1,
            updated_ms: 1000,
        };
        let binding_fn = RoomBinding {
            key: "demo/ping".into(),
            kind: RoomBindingKind::Fn {
                language: "janet".into(),
                source: "(fn [] :ok)".into(),
                params: vec![],
            },
            owner_handle: "steward".into(),
            owner_session_id: "sess-1".into(),
            doc: None,
            shape: "fn/0".into(),
            rev: 2,
            updated_ms: 2000,
        };
        validate_against(defs, &defs["RoomBinding"], &json!(binding_val)).unwrap();
        validate_against(defs, &defs["RoomBinding"], &json!(binding_fn)).unwrap();

        let pool_reqs = [
            PoolRequest::Release {
                slot_id: SlotId("slot-1".into()),
                lease_id: Some(LeaseId("lease-demo".into())),
            },
            PoolRequest::Release {
                slot_id: SlotId("slot-1".into()),
                lease_id: None,
            },
            PoolRequest::RemoveSlot {
                slot_id: SlotId("slot-1".into()),
                expected_version: SlotVersion(2),
                confirm: true,
            },
            PoolRequest::Diff {
                slot_id: SlotId("slot-1".into()),
                max_bytes: Some(65536),
            },
        ];
        for req in &pool_reqs {
            validate_against(defs, &defs["PoolRequest"], &json!(req)).unwrap();
        }

        let env_change = RoomEnvChange {
            key: "k".into(),
            op: RoomChangeOp::Updated,
            rev: 1,
            by_handle: "steward".into(),
            by_session_id: "sess-1".into(),
            doc: None,
            shape: "int".into(),
            diff: None,
            timestamp_ms: 1000,
        };
        validate_against(defs, &defs["RoomEnvChange"], &json!(env_change)).unwrap();

        // BackendChange::Channel requires explicit `guest` key (matching serde's deserialize_with).
        let omitted_guest = json!({ "kind": "channel" });
        assert!(
            serde_json::from_value::<crate::daemon::BackendChange>(omitted_guest.clone()).is_err()
        );
        assert!(validate_against(defs, &defs["BackendChange"], &omitted_guest).is_err());
        let null_guest = json!({ "kind": "channel", "guest": null });
        assert!(serde_json::from_value::<crate::daemon::BackendChange>(null_guest.clone()).is_ok());
        validate_against(defs, &defs["BackendChange"], &null_guest).unwrap();

        // Display & DisplayNode schema enforces format const, additionalProperties: false, and non-null optional fields.
        let valid_display = crate::display::Display::new(
            "42",
            vec![crate::display::Node {
                kind: crate::display::Kind::Scalar,
                span: [0, 2],
                count: None,
                label: None,
                name: None,
            }],
        )
        .unwrap();
        let valid_display_json = json!(valid_display);
        assert!(
            serde_json::from_value::<crate::display::Display>(valid_display_json.clone()).is_ok()
        );
        validate_against(defs, &defs["Display"], &valid_display_json).unwrap();

        let bad_format = json!({
            "format": "display/v2",
            "start": 0,
            "end": 2,
            "nodes": [{ "kind": "scalar", "span": [0, 2] }]
        });
        assert!(serde_json::from_value::<crate::display::Display>(bad_format.clone()).is_err());
        assert!(validate_against(defs, &defs["Display"], &bad_format).is_err());

        let extra_field = json!({
            "format": "display/v1",
            "start": 0,
            "end": 2,
            "nodes": [{ "kind": "scalar", "span": [0, 2] }],
            "extra": true
        });
        assert!(serde_json::from_value::<crate::display::Display>(extra_field.clone()).is_err());
        assert!(validate_against(defs, &defs["Display"], &extra_field).is_err());

        let null_node_opt = json!({
            "format": "display/v1",
            "start": 0,
            "end": 2,
            "nodes": [{ "kind": "scalar", "span": [0, 2], "count": null }]
        });
        assert!(serde_json::from_value::<crate::display::Display>(null_node_opt.clone()).is_err());
        assert!(validate_against(defs, &defs["Display"], &null_node_opt).is_err());
    }
}
