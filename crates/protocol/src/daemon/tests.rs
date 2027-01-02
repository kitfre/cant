use super::{collect_forwarded_env, JobSummary, PermissionRequest};

#[test]
fn managed_adapter_requires_explicit_launch_scope_and_versioned_updates() {
    use super::{DaemonRequest, DaemonResponse};
    use serde_json::json;

    let attach = json!({
        "type":"attach_managed_v1", "session_id":"visitor", "launch":"demo-launch",
        "adapter_id":"demo", "scope":"session", "private_room_aware":true, "capabilities":[]
    });
    for field in ["launch", "scope", "capabilities"] {
        let mut incomplete = attach.clone();
        incomplete.as_object_mut().unwrap().remove(field);
        assert!(serde_json::from_value::<DaemonRequest>(incomplete).is_err());
    }
    let mut update = json!({"type":"update_managed_capabilities_v1", "capabilities":[]});
    assert!(serde_json::from_value::<DaemonRequest>(update.clone()).is_err());
    update["revision"] = json!(1);
    for wire in [attach, update] {
        let req: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
        assert!(!format!("{req:?}").contains("demo-launch"));
        assert_eq!(serde_json::to_value(req).unwrap(), wire);
    }
    let ack = json!({"type":"managed_capabilities_updated", "revision":1});
    let reply: DaemonResponse = serde_json::from_value(ack.clone()).unwrap();
    assert!(matches!(
        reply,
        DaemonResponse::ManagedCapabilitiesUpdated { revision: 1 }
    ));
    assert_eq!(serde_json::to_value(reply).unwrap(), ack);
}

#[test]
fn repl_managed_v1_requires_a_launch_and_cannot_decode_as_legacy() {
    use super::{DaemonRequest, ReplLaunchId};
    use serde_json::json;

    #[derive(serde::Deserialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    enum Legacy {
        #[serde(rename = "repl")]
        Plain,
        ReplRoomV1,
        ReplAttached,
    }

    let mut wire = json!({
        "type": "repl_managed_v1", "request": {"op": "close"},
        "key": {"sessionId": "visitor", "cwd": "/workspace/demo", "language": "janet", "workerDriver": "pi"}
    });
    assert!(serde_json::from_value::<DaemonRequest>(wire.clone()).is_err());
    wire["launch"] = json!(null);
    assert!(serde_json::from_value::<DaemonRequest>(wire.clone()).is_err());
    wire["launch"] = json!("demo-launch");
    let req: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
    assert!(
        matches!(&req, DaemonRequest::ReplManagedV1 { launch: ReplLaunchId(id), .. } if id == "demo-launch")
    );
    assert!(!format!("{req:?}").contains("demo-launch"));
    assert_eq!(serde_json::to_value(req).unwrap(), wire);
    assert!(serde_json::from_value::<Legacy>(wire.clone()).is_err());

    for mut old in [
        json!({"type":"repl"}),
        json!({"type":"repl_attached", "workspace_id":"live"}),
        json!({"type":"repl_room_v1", "route":{"channelId":"ch-1", "epoch":"generation"}}),
    ] {
        old["request"] = wire["request"].clone();
        old["key"] = wire["key"].clone();
        let req: DaemonRequest = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(serde_json::to_value(req).unwrap(), old);
        serde_json::from_value::<Legacy>(old).unwrap();
    }
}

#[test]
fn repl_completion_names_are_optional() {
    use super::ReplToolResponse;
    use serde_json::json;

    let legacy = json!({
        "text": "ok", "isError": false, "workspaceId": "demo", "generation": 1,
        "submissionId": 1, "status": "ok"
    });
    let mut reply: ReplToolResponse = serde_json::from_value(legacy.clone()).unwrap();
    assert!(reply.completion_names.is_empty());
    assert_eq!(serde_json::to_value(&reply).unwrap(), legacy);
    reply.completion_names.push("tools/demo/read".into());
    let wire = serde_json::to_value(reply).unwrap();
    assert_eq!(wire["completionNames"], json!(["tools/demo/read"]));
}

#[test]
fn repl_room_v1_requires_a_route_but_old_summaries_still_decode() {
    use super::{ChannelSummary, DaemonRequest};
    use serde_json::json;

    let legacy = json!({
        "id": "ch-1", "kind": "room", "closed": false, "members": [],
        "memberIds": [], "messageCount": 0, "unread": 0
    });
    let channel: ChannelSummary = serde_json::from_value(legacy.clone()).unwrap();
    assert!(channel.repl_route_epoch.is_none());
    assert!(serde_json::to_value(channel)
        .unwrap()
        .get("replRouteEpoch")
        .is_none());
    let mut wire = json!({
        "type": "repl_room_v1", "request": {"op": "reset"},
        "key": {"sessionId": "visitor", "cwd": "/workspace/demo", "language": "janet", "workerDriver": "pi"}
    });
    assert!(serde_json::from_value::<DaemonRequest>(wire.clone()).is_err());
    wire["route"] = json!({"channelId":"ch-1"});
    assert!(serde_json::from_value::<DaemonRequest>(wire.clone()).is_err());
    // A bad observation must revoke the route, not hide the entire update.
    // The same malformed value in a dispatch request remains an error.
    for bad in [json!(null), json!(false), json!(7), json!({}), json!(["x"])] {
        let mut updated = legacy.clone();
        updated["replRouteEpoch"] = bad.clone();
        updated["closed"] = json!(true);
        let channel: ChannelSummary = serde_json::from_value(updated).unwrap();
        assert!(channel.closed);
        assert!(channel.repl_route_epoch.is_none());
        wire["route"]["epoch"] = bad;
        assert!(serde_json::from_value::<DaemonRequest>(wire.clone()).is_err());
    }
    let mut published = legacy;
    published["replRouteEpoch"] = json!("generation");
    let channel: ChannelSummary = serde_json::from_value(published).unwrap();
    wire["route"]["epoch"] = json!(channel.repl_route_epoch.unwrap());
    let req: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(req).unwrap(), wire);
}

#[test]
fn channel_reset_keeping_is_a_distinct_request_with_a_required_key() {
    use super::DaemonRequest;
    use serde_json::json;

    let mut wire = json!({"type":"channel_reset", "session_id":"local", "channel_id":"ch-1"});
    let reset: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(reset).unwrap(), wire);
    wire["type"] = json!("channel_reset_keeping");
    assert!(serde_json::from_value::<DaemonRequest>(wire.clone()).is_err());
    wire["keep_key"] = json!("room/outline");
    let keeping: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(keeping).unwrap(), wire);
}

#[test]
fn steward_controls_round_trip_with_and_without_optional_fields() {
    use super::{DaemonRequest, DaemonResponse};
    use serde_json::json;
    for wire in [
        json!({"type":"request_daemon_restart","session_id":"s"}),
        json!({"type":"request_daemon_restart","session_id":"s","reason":"update","drain_timeout_secs":8}),
        json!({"type":"client_signal","session_id":"s","target":"web","kind":"refresh"}),
        json!({"type":"client_signal","session_id":"s","target":"web","kind":"refresh","reason":"update"}),
    ] {
        let parsed: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
    }
    for wire in [
        json!({"type":"restart_scheduled","already_scheduled":false,"active_turns":2}),
        json!({"type":"client_signaled","target":"web","kind":"refresh"}),
    ] {
        let parsed: DaemonResponse = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
    }
    for wire in [
        json!({"kind":"event","seq":1,"event":{"event":"client_signal","target":"web","kind":"refresh","from_session_id":"s","from_handle":"lead"}}),
        json!({"kind":"event","seq":2,"event":{"event":"client_signal","target":"web","kind":"refresh","from_session_id":"s","from_handle":"lead","channel_id":"ch-1","reason":"update"}}),
    ] {
        let parsed: super::WsServerFrame = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
    }
}

#[test]
fn room_hub_and_message_origin_are_backward_compatible() {
    use super::{ChannelMessage, ChannelSummary, DaemonRequest};
    use serde_json::json;

    let mut room: ChannelSummary = serde_json::from_value(json!({
        "id":"ch-1", "kind":"room", "closed":false, "members":[], "memberIds":[],
        "messageCount":0, "unread":0
    }))
    .unwrap();
    assert!(!room.hub);
    room.hub = true;
    let wire = serde_json::to_value(room).unwrap();
    assert_eq!(wire["hub"], true);
    assert!(serde_json::from_value::<ChannelSummary>(wire).unwrap().hub);

    for hub in [None, Some(false), Some(true)] {
        let mut patch = json!({"type":"channel_update", "channel":"ch-1"});
        if let Some(flag) = hub {
            patch["hub"] = json!(flag);
        }
        let request: DaemonRequest = serde_json::from_value(patch.clone()).unwrap();
        assert!(matches!(request, DaemonRequest::ChannelUpdate {hub: value, ..} if value == hub));
        assert_eq!(serde_json::to_value(request).unwrap(), patch);
    }

    let mut wire = json!({"seq":1, "channelId":"ch-2", "from":"s", "fromHandle":"lead",
        "body":"hello", "timestampMs":100});
    let plain: ChannelMessage = serde_json::from_value(wire.clone()).unwrap();
    assert!(plain.origin.is_none());
    assert_eq!(serde_json::to_value(plain).unwrap(), wire);
    wire["origin"] = json!({"channelId":"ch-1", "channelName":"garden", "isHub":true});
    let post: ChannelMessage = serde_json::from_value(wire.clone()).unwrap();
    assert!(post.origin.as_ref().unwrap().is_hub);
    assert_eq!(serde_json::to_value(post).unwrap(), wire);
}

#[test]
fn channel_update_distinguishes_absent_null_and_named_groups() {
    use super::DaemonRequest;
    use serde_json::json;
    for expected in [None, Some(None), Some(Some("Workbench".to_owned()))] {
        let mut wire = json!({"type":"channel_update", "channel":"ch-1", "topic":"Ideas"});
        if let Some(value) = &expected {
            wire["group"] = json!(value);
        }
        let parsed: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(&parsed, DaemonRequest::ChannelUpdate {group,..} if group == &expected));
        assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
    }
}

#[test]
fn room_env_compare_and_set_has_a_distinct_wire_tag_and_defaults_to_absent() {
    use super::DaemonRequest;
    use serde_json::json;

    let mut wire = json!({"type":"room_env_compare_and_set", "channel":"ch-1",
        "name":"room/notes", "value":["draft"]});
    let parsed: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
    assert!(matches!(
        parsed,
        DaemonRequest::RoomEnvCompareAndSet {
            expected_rev: None,
            shared: false,
            ..
        }
    ));

    wire["expected_rev"] = json!(4);
    wire["shared"] = json!(true);
    let parsed: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
}

#[test]
fn room_document_wire_uses_nested_action_and_result() {
    use super::{DaemonRequest, DaemonResponse};
    use serde_json::json;

    let request = json!({"type":"room_document", "channel_id":"ch-1", "session_id":"kea-demo",
        "request":{"action":"restore", "id":"map", "expected":3, "from":1}});
    let parsed: DaemonRequest = serde_json::from_value(request.clone()).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), request);

    let reply = json!({"type":"room_document", "channel_id":"ch-1",
        "reply":{"result":"saved", "meta":{"id":"map", "title":"Map", "revision":4,
            "author":"agent", "restored_from":1}}});
    let parsed: DaemonResponse = serde_json::from_value(reply.clone()).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), reply);
}

#[test]
fn session_previews_wire_is_snake_case_and_view_only() {
    use super::{DaemonRequest, DaemonResponse, SessionPreview};
    use serde_json::json;

    let request = DaemonRequest::SessionPreviews {
        session_id: "kea-demo".into(),
        channel_id: "ch-1".into(),
    };
    assert_eq!(
        serde_json::to_value(request).unwrap(),
        json!({"type":"session_previews","session_id":"kea-demo","channel_id":"ch-1"})
    );
    let view = json!({"kind":"demo.card/v1","type":"text","text":"Hello"});
    let response = DaemonResponse::SessionPreviews {
        channel_id: "ch-1".into(),
        entries: vec![SessionPreview {
            session_id: "agent".into(),
            call_id: "repl-1".into(),
            revision: 1,
            view: view.clone(),
        }],
    };
    assert_eq!(
        serde_json::to_value(response).unwrap(),
        json!({"type":"session_previews","channel_id":"ch-1","entries":[{
            "session_id":"agent","call_id":"repl-1","revision":1,"view":view
        }]})
    );
}

#[test]
fn auto_wrapper_does_not_escape_into_mcp_workspace_key() {
    for (wrapper, expected) in [
        ("", Some("")),
        ("/bin/demo", None),
        ("/bin/custom", Some("/bin/custom")),
    ] {
        let env = collect_forwarded_env([
            ("CANT_POOL_RUSTC_WRAPPER", "/bin/demo"),
            ("RUSTC_WRAPPER", wrapper),
        ]);
        assert_eq!(env.get("RUSTC_WRAPPER").map(String::as_str), expected);
    }
}

#[test]
fn collect_forwarded_env_selects_cache_beaver_and_explicit_vars() {
    let env = collect_forwarded_env([
        ("CARGO_TARGET_DIR", "/cache/target"),
        ("BEAVER_WORKSPACE", "/repo/spindle"),
        ("SCCACHE_DIR", "/cache/sccache"),
        ("RUSTC_WRAPPER", "sccache"),
        (
            "CANT_FORWARD_ENV",
            "CUSTOM_TOOL_CACHE, EMPTY_VAR, CANT_REPL_LAUNCH, CANT_AGY_CWD",
        ),
        ("CANT_REPL_LAUNCH", "demo-launch"),
        ("CANT_AGY_CWD", "/workspace/demo"),
        ("CANT_SUB_LLM", "1"),
        ("CUSTOM_TOOL_CACHE", "/cache/custom"),
        ("EMPTY_VAR", ""),
        ("TERM", "xterm-256color"),
        ("SSH_AUTH_SOCK", "/tmp/agent.sock"),
    ]);
    assert_eq!(
        env.get("CARGO_TARGET_DIR").map(String::as_str),
        Some("/cache/target")
    );
    assert_eq!(
        env.get("BEAVER_WORKSPACE").map(String::as_str),
        Some("/repo/spindle")
    );
    assert_eq!(env.get(super::SUB_LLM_ENV).map(String::as_str), Some("1"));
    assert_eq!(
        env.get("SCCACHE_DIR").map(String::as_str),
        Some("/cache/sccache")
    );
    assert_eq!(
        env.get("RUSTC_WRAPPER").map(String::as_str),
        Some("sccache")
    );
    assert_eq!(
        env.get("CUSTOM_TOOL_CACHE").map(String::as_str),
        Some("/cache/custom")
    );
    assert!(!env.contains_key("EMPTY_VAR"));
    assert!(!env.contains_key("CANT_REPL_LAUNCH"));
    assert!(!env.contains_key("CANT_AGY_CWD"));
    assert!(!env.contains_key("TERM"));
    assert!(!env.contains_key("SSH_AUTH_SOCK"));
}

#[test]
fn reply_position_is_optional_and_does_not_replace_the_message_cursor() {
    use super::{ChannelMessage, DaemonEvent, ReplyPosition};
    let original = serde_json::json!({"seq": 8, "channelId": "room", "from": "s",
        "fromHandle": "helper", "body": "hello", "timestampMs": 100});
    let mut msg: ChannelMessage = serde_json::from_value(original.clone()).unwrap();
    assert_eq!(serde_json::to_value(&msg).unwrap(), original);
    msg.reply_position = Some(ReplyPosition {
        after_seq: 5,
        ordinal: 2,
    });
    let row = serde_json::to_value(&msg).unwrap();
    assert_eq!(row["seq"], 8);
    assert_eq!(
        row["replyPosition"],
        serde_json::json!({"afterSeq":5,"ordinal":2})
    );
    let delta = serde_json::json!({"event":"session_delta", "session_id":"s", "text":"hello"});
    let event: DaemonEvent = serde_json::from_value(delta.clone()).unwrap();
    assert_eq!(serde_json::to_value(event).unwrap(), delta);
}

#[test]
fn job_summary_cwd_roundtrip_and_backwards_compat() {
    let with_cwd = JobSummary {
        id: "bg-1".into(),
        kind: "script".into(),
        name: "cargo test".into(),
        session_id: "sess-1".into(),
        status: "running".into(),
        elapsed_ms: 42,
        started_at_ms: Some(1_700_000_000_000),
        finished_at_ms: None,
        summary: "cargo test".into(),
        cwd: Some("/workspace/demo".into()),
    };
    let json_with = serde_json::to_value(&with_cwd).unwrap();
    assert_eq!(json_with["cwd"], "/workspace/demo");
    assert_eq!(json_with["startedAtMs"], 1_700_000_000_000_u64);
    assert!(json_with.get("finishedAtMs").is_none());
    let parsed_with: JobSummary = serde_json::from_value(json_with).unwrap();
    assert_eq!(parsed_with.cwd.as_deref(), Some("/workspace/demo"));

    let without_cwd = JobSummary {
        cwd: None,
        ..with_cwd
    };
    let json_without = serde_json::to_value(&without_cwd).unwrap();
    assert!(json_without.get("cwd").is_none());
    let parsed_without: JobSummary = serde_json::from_value(json_without).unwrap();
    assert_eq!(parsed_without.cwd, None);
}

#[test]
fn legacy_inbox_payloads_have_no_invented_wall_time() {
    let job: JobSummary = serde_json::from_value(serde_json::json!({
        "id":"job", "kind":"script", "name":"Check", "sessionId":"worker",
        "status":"failed", "elapsedMs":123, "summary":"Check docs"
    }))
    .unwrap();
    assert_eq!((job.started_at_ms, job.finished_at_ms), (None, None));
    let request: PermissionRequest = serde_json::from_value(serde_json::json!({
        "requestId":"permission", "sessionId":"worker", "title":"Review"
    }))
    .unwrap();
    assert_eq!(request.requested_at_ms, None);
    assert!(serde_json::to_value(request)
        .unwrap()
        .get("requestedAtMs")
        .is_none());
}

#[test]
fn skill_read_and_document_wire_roundtrip_keeps_catalog_body_free() {
    use super::{
        DaemonRequest, DaemonResponse, SkillCatalogEntry, SkillOrigin, SkillRequest, SkillScope,
    };
    use serde_json::json;

    let minimal_read = json!({
        "type": "skills",
        "session_id": "owner-1",
        "request": {
            "action": "read",
            "scope": { "room": "ch-1" },
            "name": "demo-skill"
        }
    });
    let parsed_min: DaemonRequest = serde_json::from_value(minimal_read.clone()).unwrap();
    assert!(matches!(
        &parsed_min,
        DaemonRequest::Skills {
            request: SkillRequest::Read {
                scope: SkillScope::Room(id),
                name,
                cwd: None,
                digest: None,
            },
            ..
        } if id == "ch-1" && name == "demo-skill"
    ));
    assert_eq!(serde_json::to_value(&parsed_min).unwrap(), minimal_read);

    let full_read = json!({
        "type": "skills",
        "session_id": "owner-1",
        "request": {
            "action": "read",
            "scope": { "workspace": "/workspace/demo" },
            "name": "demo-skill",
            "cwd": "/workspace/demo",
            "digest": "abcd"
        }
    });
    let parsed_full: DaemonRequest = serde_json::from_value(full_read.clone()).unwrap();
    assert_eq!(serde_json::to_value(&parsed_full).unwrap(), full_read);

    // Unknown fields on SkillRequest::Read are rejected (deny_unknown_fields).
    let mut unknown = full_read.clone();
    unknown["request"]["extra"] = json!(true);
    assert!(serde_json::from_value::<DaemonRequest>(unknown).is_err());

    let db_doc = json!({
        "type": "skill_document",
        "name": "demo-skill",
        "origin": { "kind": "room" },
        "digest": "0123",
        "markdown": "---\nname: demo-skill\n---\nBody.\n",
        "editable": true
    });
    let parsed_db: DaemonResponse = serde_json::from_value(db_doc.clone()).unwrap();
    assert_eq!(serde_json::to_value(&parsed_db).unwrap(), db_doc);

    let disk_doc = json!({
        "type": "skill_document",
        "name": "repo-skill",
        "origin": { "kind": "shared_repo" },
        "digest": "4567",
        "path": "/workspace/demo/.agents/skills/repo-skill/SKILL.md",
        "markdown": "---\nname: repo-skill\n---\nBody.\n",
        "editable": false
    });
    let parsed_disk: DaemonResponse = serde_json::from_value(disk_doc.clone()).unwrap();
    assert_eq!(serde_json::to_value(&parsed_disk).unwrap(), disk_doc);

    // SkillCatalogEntry remains strictly body-free.
    let entry = SkillCatalogEntry {
        name: "demo-skill".into(),
        description: Some("Demo".into()),
        digest: "0123".into(),
        origin: SkillOrigin::Room,
        all_origins: vec![SkillOrigin::Room],
        sources: vec!["room:ch-1".into()],
        path: None,
        conflict: false,
        default_enabled: true,
        room_override: None,
        workspace_override: None,
        effective_enabled: true,
        delivery: Vec::new(),
    };
    let entry_json = serde_json::to_value(&entry).unwrap();
    assert!(entry_json.get("markdown").is_none());
}

#[test]
fn ephemeral_channel_wire_roundtrip_and_legacy_defaults() {
    use super::{ChannelSummary, DaemonRequest, StorageGcReport};
    use serde_json::json;

    // Legacy ChannelSummary without ephemeral / expiresAtMs deserializes cleanly.
    let legacy_summary: ChannelSummary = serde_json::from_value(json!({
        "id": "ch-1",
        "kind": "room",
        "closed": false,
        "members": [],
        "memberIds": [],
        "messageCount": 0,
        "unread": 0
    }))
    .unwrap();
    assert!(!legacy_summary.ephemeral);
    assert_eq!(legacy_summary.expires_at_ms, None);
    assert!(serde_json::to_value(&legacy_summary)
        .unwrap()
        .get("expiresAtMs")
        .is_none());

    // Ephemeral summary carries ephemeral=true and expiresAtMs.
    let eph_wire = json!({
        "id": "ch-2",
        "kind": "room",
        "closed": false,
        "members": [],
        "memberIds": [],
        "messageCount": 1,
        "unread": 0,
        "ephemeral": true,
        "expiresAtMs": 1_700_086_400_000_u64
    });
    let eph: ChannelSummary = serde_json::from_value(eph_wire).unwrap();
    assert!(eph.ephemeral);
    assert_eq!(eph.expires_at_ms, Some(1_700_086_400_000));
    let reencoded = serde_json::to_value(&eph).unwrap();
    assert_eq!(reencoded["ephemeral"], true);
    assert_eq!(reencoded["expiresAtMs"], 1_700_086_400_000_u64);

    // Legacy StorageGcReport without expiredEphemeralRooms defaults to 0.
    let legacy_gc: StorageGcReport = serde_json::from_value(json!({
        "dryRun": false,
        "expiredBlobs": 1,
        "expiredClosedRooms": 2,
        "budgetEvictedBlobs": 0,
        "budgetEvictedRooms": 0,
        "orphanFilesRemoved": 0,
        "freedBytes": 64
    }))
    .unwrap();
    assert_eq!(legacy_gc.expired_ephemeral_rooms, 0);
    assert_eq!(legacy_gc.pruned_stopped_sessions, 0);
    assert_eq!(legacy_gc.pruned_checkpoints, 0);
    assert_eq!(legacy_gc.orphan_driver_session_files, 0);
    assert_eq!(legacy_gc.orphan_checkpoint_files, 0);
    assert_eq!(legacy_gc.freelist_reclaimed_bytes, 0);

    let legacy_status: super::StorageStatusSummary = serde_json::from_value(json!({
        "enabled": true,
        "dbBytes": 100,
        "blobsBytes": 20,
        "driverSessionsBytes": 10,
        "totalBytes": 130,
        "maxTotalBytes": 1024,
        "channelCount": 1,
        "openChannelCount": 1,
        "closedChannelCount": 0,
        "pinnedChannelCount": 0,
        "messageCount": 2,
        "sessionCount": 1,
        "blobCount": 0
    }))
    .unwrap();
    assert_eq!(legacy_status.db_freelist_bytes, 0);
    assert_eq!(legacy_status.checkpoints_bytes, 0);
    assert_eq!(legacy_status.reclaimable_bytes, 0);
    assert!(legacy_status.repl_checkpoints.top_largest.is_empty());

    // Legacy ChannelOpen / ChannelOpenPrivate / ChannelUpdate omitting ephemeral default cleanly.
    let legacy_open: DaemonRequest = serde_json::from_value(json!({
        "type": "channel_open",
        "name": "general"
    }))
    .unwrap();
    assert!(matches!(
        legacy_open,
        DaemonRequest::ChannelOpen {
            ephemeral: false,
            ..
        }
    ));
    assert!(serde_json::to_value(&legacy_open)
        .unwrap()
        .get("ephemeral")
        .is_none());

    let eph_open: DaemonRequest = serde_json::from_value(json!({
        "type": "channel_open",
        "name": "scratch-1",
        "ephemeral": true
    }))
    .unwrap();
    assert!(matches!(
        eph_open,
        DaemonRequest::ChannelOpen {
            ephemeral: true,
            ..
        }
    ));
    assert_eq!(serde_json::to_value(&eph_open).unwrap()["ephemeral"], true);

    let eph_priv: DaemonRequest = serde_json::from_value(json!({
        "type": "channel_open_private",
        "session_id": "kea-demo",
        "handle": "demo",
        "cwd": "/workspace/demo",
        "prompts": {},
        "ephemeral": true
    }))
    .unwrap();
    assert!(matches!(
        eph_priv,
        DaemonRequest::ChannelOpenPrivate {
            ephemeral: true,
            ..
        }
    ));

    let promote: DaemonRequest = serde_json::from_value(json!({
        "type": "channel_update",
        "channel": "ch-2",
        "name": "saved",
        "ephemeral": false
    }))
    .unwrap();
    assert!(matches!(
        promote,
        DaemonRequest::ChannelUpdate {
            ephemeral: Some(false),
            ..
        }
    ));
    assert_eq!(serde_json::to_value(&promote).unwrap()["ephemeral"], false);

    let discard_wire = json!({
        "type": "channel_delete_ephemeral",
        "session_id": "kea-demo",
        "channel_id": "ch-2"
    });
    let discard: DaemonRequest = serde_json::from_value(discard_wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(&discard).unwrap(), discard_wire);
}

#[test]
fn context_usage_effective_window_percents_and_serde_compat() {
    use super::{CompactionCeilingSource, ContextUsage, ContextUsageSource};
    use std::num::NonZeroU64;

    // Legacy payload without compaction ceiling fields deserializes cleanly.
    let legacy: ContextUsage = serde_json::from_value(serde_json::json!({
        "usedTokens": 100_000,
        "contextWindow": 1_000_000,
        "source": "exact",
        "updatedAtMs": 1_700_000_000_000_u64,
        "turnSeq": 4,
        "model": "demo-model"
    }))
    .unwrap();
    assert_eq!(legacy.compaction_ceiling, None);
    assert_eq!(legacy.compaction_ceiling_source, None);
    assert_eq!(legacy.effective_window().get(), 1_000_000);
    assert!((legacy.percent() - 10.0).abs() < 1e-9);
    assert!((legacy.raw_window_percent() - 10.0).abs() < 1e-9);
    let serialized_legacy = serde_json::to_value(&legacy).unwrap();
    assert!(serialized_legacy.get("compactionCeiling").is_none());
    assert!(serialized_legacy.get("compactionCeilingSource").is_none());

    // With ceiling < context_window: percent() uses effective_window, raw_window_percent() uses context_window.
    let with_ceiling = ContextUsage::new(
        160_000,
        1_000_000,
        ContextUsageSource::Exact,
        1_700_000_000_123,
        Some(5),
    )
    .unwrap()
    .with_compaction_ceiling(
        NonZeroU64::new(200_000).unwrap(),
        CompactionCeilingSource::Observed,
    );
    assert_eq!(with_ceiling.effective_window().get(), 200_000);
    assert!((with_ceiling.percent() - 80.0).abs() < 1e-9);
    assert!((with_ceiling.raw_window_percent() - 16.0).abs() < 1e-9);
    let json = serde_json::to_value(&with_ceiling).unwrap();
    assert_eq!(json["compactionCeiling"], 200_000);
    assert_eq!(json["compactionCeilingSource"], "observed");
    let round_trip: ContextUsage = serde_json::from_value(json).unwrap();
    assert_eq!(round_trip, with_ceiling);

    // Ceiling larger than context_window is clamped to context_window.
    let clamped = ContextUsage::new(
        100_000,
        200_000,
        ContextUsageSource::Exact,
        1_700_000_000_456,
        None,
    )
    .unwrap()
    .with_compaction_ceiling(
        NonZeroU64::new(500_000).unwrap(),
        CompactionCeilingSource::Wire,
    );
    assert_eq!(clamped.compaction_ceiling.unwrap().get(), 200_000);
    assert_eq!(clamped.effective_window().get(), 200_000);
    assert!((clamped.percent() - 50.0).abs() < 1e-9);

    // Even if deserialized with an unclamped ceiling > context_window, effective_window clamps.
    let unclamped: ContextUsage = serde_json::from_value(serde_json::json!({
        "usedTokens": 100_000,
        "contextWindow": 200_000,
        "source": "exact",
        "updatedAtMs": 1_700_000_000_789_u64,
        "compactionCeiling": 400_000,
        "compactionCeilingSource": "config"
    }))
    .unwrap();
    assert_eq!(unclamped.effective_window().get(), 200_000);
    assert!((unclamped.percent() - 50.0).abs() < 1e-9);
}

#[test]
fn native_is_a_session_backend_not_a_script_language() {
    use super::{Backend, DaemonRequest};
    assert_eq!(
        serde_json::from_str::<Backend>(r#""native""#).unwrap(),
        Backend::Native
    );
    let mut request = serde_json::json!({"type":"eval_script", "language":"janet", "cwd":"/workspace/demo", "code":"42"});
    assert!(serde_json::from_value::<DaemonRequest>(request.clone()).is_ok());
    for kind in ["session_start", "session_start_pooled"] {
        let mut wire = serde_json::json!({"type":kind, "driver":"pi", "cwd":"/workspace/demo", "guest":"native"});
        if kind == "session_start_pooled" {
            wire["workspace"] = serde_json::json!({});
        }
        let parsed = serde_json::from_value::<DaemonRequest>(wire).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap()["guest"], "native");
    }
    request["language"] = "native".into();
    assert!(serde_json::from_value::<DaemonRequest>(request).is_err());
}

#[test]
fn backend_inheritance_requires_an_explicit_choice() {
    use super::{Backend, BackendChange};
    let parse = serde_json::from_str::<BackendChange>;
    assert_eq!(
        parse(r#"{"kind":"channel","guest":null}"#).unwrap(),
        BackendChange::Channel { guest: None }
    );
    assert_eq!(
        parse(r#"{"kind":"default","guest":"psychoscript"}"#).unwrap(),
        BackendChange::Default {
            guest: Backend::PsychoScript
        }
    );
    assert!(parse(r#"{"kind":"channel"}"#).is_err());
    assert!(parse(r#"{"kind":"default","guest":null}"#).is_err());
    assert_eq!(
        parse(r#"{"kind":"channel","guest":"monty"}"#).unwrap(),
        BackendChange::Channel {
            guest: Some(Backend::Monty)
        }
    );
    assert!(parse(r#"{"kind":"channel","guest":"ruby"}"#).is_err());
}

#[test]
fn set_guest_language_request_and_response_roundtrip() {
    use super::{DaemonRequest, DaemonResponse};
    let minimal: DaemonRequest =
        serde_json::from_str(r#"{"type":"set_guest_language","language":"monty"}"#).unwrap();
    match minimal {
        DaemonRequest::SetGuestLanguage {
            session_id,
            language,
            restart,
            drain_timeout_secs,
        } => {
            assert_eq!(session_id, None);
            assert_eq!(language, "monty");
            assert!(!restart);
            assert_eq!(drain_timeout_secs, None);
        }
        other => panic!("unexpected request: {other:?}"),
    }

    let full = DaemonRequest::SetGuestLanguage {
        session_id: Some("sid-1".into()),
        language: "janet".into(),
        restart: true,
        drain_timeout_secs: Some(15),
    };
    let wire = serde_json::to_value(&full).unwrap();
    assert_eq!(wire["type"], "set_guest_language");
    assert_eq!(wire["session_id"], "sid-1");
    assert_eq!(wire["language"], "janet");
    assert_eq!(wire["restart"], true);
    assert_eq!(wire["drain_timeout_secs"], 15);
    let parsed: DaemonRequest = serde_json::from_value(wire).unwrap();
    assert!(matches!(
        parsed,
        DaemonRequest::SetGuestLanguage {
            session_id: Some(ref sid),
            ref language,
            restart: true,
            drain_timeout_secs: Some(15),
        } if sid == "sid-1" && language == "janet"
    ));

    let resp = DaemonResponse::GuestLanguageSet {
        language: "monty".into(),
        previous: "janet".into(),
        restart_scheduled: true,
        active_turns: 2,
    };
    let resp_wire = serde_json::to_value(&resp).unwrap();
    assert_eq!(resp_wire["type"], "guest_language_set");
    assert_eq!(resp_wire["language"], "monty");
    assert_eq!(resp_wire["previous"], "janet");
    assert_eq!(resp_wire["restart_scheduled"], true);
    assert_eq!(resp_wire["active_turns"], 2);
    let resp_parsed: DaemonResponse = serde_json::from_value(resp_wire).unwrap();
    assert!(matches!(
        resp_parsed,
        DaemonResponse::GuestLanguageSet {
            ref language,
            ref previous,
            restart_scheduled: true,
            active_turns: 2,
        } if language == "monty" && previous == "janet"
    ));
}

#[test]
fn session_turn_metrics_serde_backwards_compatible() {
    use super::{SessionTurn, TurnMetrics};

    let legacy: SessionTurn =
        serde_json::from_str(r#"{"seq":1,"role":"assistant","text":"hello","timestampMs":42}"#)
            .unwrap();
    assert_eq!(legacy.metrics, None);
    let legacy_wire = serde_json::to_value(&legacy).unwrap();
    assert!(legacy_wire.get("metrics").is_none());

    let metrics = TurnMetrics {
        turn_seq: 1,
        init_ms: Some(120),
        ttft_ms: Some(250),
        first_text_ms: Some(310),
        tool_calls: 2,
        tool_exec_ms: 400,
        turn_total_ms: 900,
    };
    let with_metrics = SessionTurn {
        seq: 2,
        role: "assistant".into(),
        text: "done".into(),
        timestamp_ms: 99,
        metrics: Some(metrics.clone()),
    };
    let wire = serde_json::to_value(&with_metrics).unwrap();
    assert_eq!(wire["metrics"]["turnSeq"], 1);
    assert_eq!(wire["metrics"]["toolCalls"], 2);
    assert_eq!(wire["metrics"]["turnTotalMs"], 900);
    let parsed: SessionTurn = serde_json::from_value(wire).unwrap();
    assert_eq!(parsed, with_metrics);
    assert_eq!(parsed.metrics, Some(metrics));
}

#[test]
fn channel_set_workbench_skills_round_trips_and_requires_documents() {
    use super::DaemonRequest;
    use serde_json::json;

    for wire in [
        json!({
            "type": "channel_set_workbench_skills",
            "channel_id": "ch-1",
            "documents": ["---\nname: kea-apps\ndescription: Views.\n---\nBody.\n"]
        }),
        json!({
            "type": "channel_set_workbench_skills",
            "channel_id": "ch-1",
            "documents": []
        }),
    ] {
        let parsed: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
    }

    // Omitting `documents` must fail so callers cannot accidentally wipe room skills.
    let missing_docs = json!({
        "type": "channel_set_workbench_skills",
        "channel_id": "ch-1"
    });
    assert!(serde_json::from_value::<DaemonRequest>(missing_docs).is_err());
}

#[test]
fn guest_override_and_guest_policy_v1_round_trip() {
    use super::{
        AdapterScope, AgentRole, Backend, DaemonRequest, DaemonResponse, WorkspaceOptions,
        WsServerFrame,
    };
    use serde_json::json;

    let start_none = DaemonRequest::SessionStart {
        driver: "pi".into(),
        cwd: "/workspace/demo".into(),
        channel: None,
        handle: None,
        model: None,
        role: AgentRole::Peer,
        system_prompt: None,
        parent_session_id: None,
        workbench_skills: None,
        guest: None,
    };
    let wire_none = serde_json::to_value(&start_none).unwrap();
    assert!(wire_none.get("guest").is_none());
    let start_ps = DaemonRequest::SessionStart {
        driver: "pi".into(),
        cwd: "/workspace/demo".into(),
        channel: None,
        handle: None,
        model: None,
        role: AgentRole::Peer,
        system_prompt: None,
        parent_session_id: None,
        workbench_skills: None,
        guest: Some(Backend::PsychoScript),
    };
    let wire_ps = serde_json::to_value(&start_ps).unwrap();
    assert_eq!(wire_ps["guest"], "psychoscript");
    let parsed_start: DaemonRequest = serde_json::from_value(wire_ps.clone()).unwrap();
    assert_eq!(serde_json::to_value(&parsed_start).unwrap(), wire_ps);

    let pooled = DaemonRequest::SessionStartPooled {
        driver: "pi".into(),
        cwd: "/workspace/demo".into(),
        channel: Some("ch-1".into()),
        handle: None,
        model: None,
        role: AgentRole::Peer,
        system_prompt: None,
        parent_session_id: None,
        workbench_skills: None,
        guest: Some(Backend::Janet),
        workspace: WorkspaceOptions {
            task: Some("demo".into()),
            base_ref: None,
            node: None,
            labels: Vec::new(),
        },
        node: None,
        labels: Vec::new(),
    };
    let pooled_wire = serde_json::to_value(&pooled).unwrap();
    assert_eq!(pooled_wire["guest"], "janet");
    let parsed_pooled: DaemonRequest = serde_json::from_value(pooled_wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(&parsed_pooled).unwrap(), pooled_wire);

    let attach_off = DaemonRequest::AttachAdapter {
        workbench_skills: vec![],
        adapter_id: "bridge".into(),
        session_id: "demo".into(),
        scope: AdapterScope::Global,
        capabilities: vec![],
        worker_driver: None,
        private_room_aware: false,
        rotation_policy_v1: false,
        guest_policy_v1: false,
    };
    assert!(serde_json::to_value(&attach_off)
        .unwrap()
        .get("guest_policy_v1")
        .is_none());
    let attach_on = DaemonRequest::AttachAdapter {
        workbench_skills: vec![],
        adapter_id: "bridge".into(),
        session_id: "demo".into(),
        scope: AdapterScope::Global,
        capabilities: vec![],
        worker_driver: None,
        private_room_aware: false,
        rotation_policy_v1: false,
        guest_policy_v1: true,
    };
    let attach_wire = serde_json::to_value(&attach_on).unwrap();
    assert_eq!(attach_wire["guest_policy_v1"], true);
    let parsed_attach: DaemonRequest = serde_json::from_value(attach_wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(&parsed_attach).unwrap(), attach_wire);

    let ack_off = DaemonResponse::AdapterAttached {
        adapter_id: "bridge".into(),
        rejected_capabilities: vec![],
        rotation_policy_v1: false,
        guest_policy_v1: false,
    };
    assert!(serde_json::to_value(&ack_off)
        .unwrap()
        .get("guest_policy_v1")
        .is_none());
    let ack_on = DaemonResponse::AdapterAttached {
        adapter_id: "bridge".into(),
        rejected_capabilities: vec![],
        rotation_policy_v1: false,
        guest_policy_v1: true,
    };
    let ack_wire = serde_json::to_value(&ack_on).unwrap();
    assert_eq!(ack_wire["guest_policy_v1"], true);
    let parsed_ack: DaemonResponse = serde_json::from_value(ack_wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(&parsed_ack).unwrap(), ack_wire);

    let frame = WsServerFrame::GuestPolicyV1 {
        call_id: "gst_1".into(),
        channel_id: Some("ch-1".into()),
        role: AgentRole::Peer,
        driver: "pi".into(),
        available: vec![Backend::Janet, Backend::PsychoScript],
    };
    let frame_wire = serde_json::to_value(&frame).unwrap();
    assert_eq!(
        frame_wire,
        json!({
            "kind": "guest_policy_v1",
            "call_id": "gst_1",
            "channel_id": "ch-1",
            "role": "peer",
            "driver": "pi",
            "available": ["janet", "psychoscript"]
        })
    );
    let parsed_frame: WsServerFrame = serde_json::from_value(frame_wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(&parsed_frame).unwrap(), frame_wire);

    let unbound = WsServerFrame::GuestPolicyV1 {
        call_id: "gst_2".into(),
        channel_id: None,
        role: AgentRole::Steward,
        driver: "agy".into(),
        available: vec![Backend::Janet],
    };
    assert!(serde_json::to_value(&unbound)
        .unwrap()
        .get("channel_id")
        .is_none());
}

#[test]
fn node_wire_types_repo_key_validation_and_backwards_compat() {
    use super::*;
    use serde_json::json;
    // RepoKey slug validation: [a-z0-9][a-z0-9._-]{0,63}
    assert!(RepoKey::parse("spindle").is_ok());
    assert!(RepoKey::parse("a.b_c-0").is_ok());
    assert!(RepoKey::parse("a".repeat(64)).is_ok());
    for bad in [
        "",
        "Spindle",
        "-leading",
        ".leading",
        "a/b",
        "a b",
        &"a".repeat(65),
    ] {
        assert!(
            RepoKey::parse(bad).is_err(),
            "expected invalid RepoKey for {bad:?}"
        );
        assert!(
            serde_json::from_value::<RepoKey>(json!(bad)).is_err(),
            "expected deserialize failure for {bad:?}"
        );
    }

    // ReadFile & FileContent roundtrip
    let req = DaemonRequest::WorkspacePool {
        request: PoolRequest::ReadFile {
            slot_id: SlotId("slot-1".into()),
            rel_path: "src/lib.rs".into(),
            offset: Some(10),
            limit: Some(50),
        },
    };
    let req_val = serde_json::to_value(&req).unwrap();
    let req_back: DaemonRequest = serde_json::from_value(req_val.clone()).unwrap();
    assert_eq!(serde_json::to_value(&req_back).unwrap(), req_val);

    let rep = DaemonResponse::WorkspacePool {
        reply: PoolReply::FileContent {
            content: "fn main() {}".into(),
            truncated: false,
            total_lines: 1,
        },
    };
    let rep_val = serde_json::to_value(&rep).unwrap();
    let rep_back: DaemonResponse = serde_json::from_value(rep_val.clone()).unwrap();
    assert_eq!(serde_json::to_value(&rep_back).unwrap(), rep_val);

    // ListNodes & NodePolicyUpdate + Nodes response
    let list_req = DaemonRequest::ListNodes;
    assert_eq!(
        serde_json::to_value(&list_req).unwrap(),
        json!({ "type": "list_nodes" })
    );
    let policy_req = DaemonRequest::NodePolicyUpdate {
        node_id: NodeId("node_0123456789abcdef".into()),
        allow_private_rooms: Some(true),
        allowed_repos: Some(vec![RepoKey::parse("spindle").unwrap()]),
        revoke: false,
    };
    let pol_val = serde_json::to_value(&policy_req).unwrap();
    let pol_back: DaemonRequest = serde_json::from_value(pol_val.clone()).unwrap();
    assert_eq!(serde_json::to_value(&pol_back).unwrap(), pol_val);

    let nodes_resp = DaemonResponse::Nodes {
        nodes: vec![NodeSummary {
            id: NodeId("node_0123456789abcdef".into()),
            name: "mac-build".into(),
            status: NodeHealth::Online,
            os: "macos".into(),
            arch: "aarch64".into(),
            cpu_cores: 12,
            memory_gib: 32,
            gpu: None,
            drivers: vec!["pi".into()],
            backends: vec![Backend::PsychoScript],
            toolchains: vec!["cargo".into()],
            labels: vec!["macos".into()],
            allow_private_rooms: false,
            allowed_repos: vec![RepoKey::parse("spindle").unwrap()],
            active_sessions: 1,
            last_seen_ms: 12_345,
        }],
        node_listen: Some("0.0.0.0:9443".into()),
    };
    let nr_val = serde_json::to_value(&nodes_resp).unwrap();
    assert_eq!(nr_val["node_listen"], "0.0.0.0:9443");
    assert_eq!(nr_val["nodes"][0]["allowedRepos"], json!(["spindle"]));
    let nr_back: DaemonResponse = serde_json::from_value(nr_val.clone()).unwrap();
    assert_eq!(serde_json::to_value(&nr_back).unwrap(), nr_val);

    // WsNodeHubFrame & WsNodeClientFrame roundtrip + TransferGrant redacted Debug
    let grant = TransferGrant {
        transfer_id: "tx-1".into(),
        direction: TransferDirection::Upload,
        token: "super-secret-token".into(),
        url_path: "/v2/node/transfers/tx-1".into(),
        max_bytes: 64 * 1024 * 1024,
        expected_sha256: None,
        expires_at_ms: 99_000,
    };
    let dbg = format!("{grant:?}");
    assert!(dbg.contains("[redacted]"));
    assert!(!dbg.contains("super-secret-token"));

    let hub_frame = WsNodeHubFrame::SlotCreateBundle {
        req_id: "req-1".into(),
        slot_id: SlotId("slot-1".into()),
        base_rev: Revision("0123456789abcdef0123456789abcdef01234567".into()),
        expected_head: Revision("fedcba9876543210fedcba9876543210fedcba98".into()),
        transfer: grant,
    };
    let hf_val = serde_json::to_value(&hub_frame).unwrap();
    let hf_back: WsNodeHubFrame = serde_json::from_value(hf_val.clone()).unwrap();
    assert_eq!(serde_json::to_value(&hf_back).unwrap(), hf_val);

    let cli_frame = WsNodeClientFrame::SessionEvent {
        assignment_id: "asgn-1".into(),
        lease_epoch: 3,
        event_seq: 42,
        turn_seq: 1,
        event: RemoteSessionEvent::Activity {
            call_id: Some("c1".into()),
            kind: "shell".into(),
            summary: "cargo test".into(),
            code: None,
            language: None,
            output: Some("ok".into()),
            is_error: false,
        },
    };
    let cf_val = serde_json::to_value(&cli_frame).unwrap();
    let cf_back: WsNodeClientFrame = serde_json::from_value(cf_val.clone()).unwrap();
    assert_eq!(serde_json::to_value(&cf_back).unwrap(), cf_val);

    // WsNodeClientFrame::Enroll must redact token_secret in Debug output.
    let enroll_frame = WsNodeClientFrame::Enroll {
        protocol: 2,
        auth_alg: "ed25519+ml-dsa-65-v1".into(),
        token_secret: "very-secret-enrollment-material".into(),
        node_name: "mac-studio".into(),
        ed25519_pk: "pk1".into(),
        mldsa65_pk: "pk2".into(),
        client_nonce: "nonce".into(),
        ed25519_sig: "sig1".into(),
        mldsa65_sig: "sig2".into(),
    };
    let enroll_dbg = format!("{enroll_frame:?}");
    assert!(enroll_dbg.contains("[redacted]"));
    assert!(!enroll_dbg.contains("very-secret-enrollment-material"));

    // Backwards compatibility: legacy PoolSnapshot without nodes, repoKey, nodeId, etc.
    let legacy_snap: PoolSnapshot = serde_json::from_value(json!({
        "epoch": "ep-legacy",
        "rev": 2,
        "repos": [{
            "id": "r1",
            "repo": "/workspace/demo",
            "vcs": "git",
            "limit": 2,
            "baseRef": null,
            "sccache": null,
            "overlay": [],
            "runCmd": null,
            "slots": [{
                "id": "s1",
                "path": "/workspace/demo/slot-1",
                "version": 1,
                "state": { "kind": "idle" },
                "baseRev": null,
                "headRev": null,
                "ahead": null,
                "observedAtMs": null,
                "busy": false,
                "sccache": "off"
            }]
        }]
    }))
    .unwrap();
    assert!(legacy_snap.nodes.is_empty());
    assert!(legacy_snap.repos[0].repo_key.is_none());
    assert!(legacy_snap.repos[0].slots[0].node_id.is_none());

    // DirtyReason::Fenced serializes as "fenced".
    assert_eq!(
        serde_json::to_value(DirtyReason::Fenced).unwrap(),
        json!("fenced")
    );
}
