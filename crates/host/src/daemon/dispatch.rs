//! Protocol v2 daemon RPC dispatch, REPL activity summarization, and undelivered response rollback.

use super::adapter::truncate_repl_event_output;
use super::field_present;
use super::launch::{backend_settings, set_guest_language};
use crate::comms::env::CasExpectation;
use crate::jobs::NotifyMode;
use crate::repl::{ReplManager, ReplTarget};
use crate::sessions::DocumentCaller;
use cant_protocol::daemon::{DaemonRequest, DaemonResponse, ReplToolResponse, RoomBindingRevision};
use cant_protocol::display::Display;
use serde::Deserialize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use tokio_util::sync::CancellationToken;
use tokio_util::task::task_tracker::TaskTrackerToken;

pub(super) fn describe_repl_request(
    request: &cant_protocol::daemon::ReplRequest,
    installed: crate::language::Language,
) -> (String, String, Option<String>, Option<String>) {
    use cant_protocol::daemon::ReplRequest;
    match request {
        ReplRequest::Eval { code, .. } => (
            "repl eval".into(),
            "repl eval".into(),
            Some(code.clone()),
            Some(installed.program_format.to_string()),
        ),
        ReplRequest::Inspect { name, .. } => {
            let detail = match name {
                Some(n) => format!("repl inspect {n}"),
                None => "repl inspect".into(),
            };
            ("repl inspect".into(), detail, None, None)
        }
        ReplRequest::Search { query, .. } => {
            let detail = match query {
                Some(q) => format!("repl search {q:?}"),
                None => "repl search".into(),
            };
            ("repl search".into(), detail, None, None)
        }
        ReplRequest::Describe { name } => (
            "repl describe".into(),
            format!("repl describe {name}"),
            None,
            None,
        ),
        ReplRequest::History { id, .. } => {
            let detail = match id {
                Some(i) => format!("repl history #{i}"),
                None => "repl history".into(),
            };
            ("repl history".into(), detail, None, None)
        }
        ReplRequest::Reset => ("repl reset".into(), "repl reset".into(), None, None),
        ReplRequest::Close => ("repl close".into(), "repl close".into(), None, None),
    }
}

pub(super) const ACTIVITY_OUTPUT_BYTES: usize = 16 * 1024;

// The runner's spans have already been rebased onto the final reply. Never
// apply them to a shortened managed copy, even when the slot itself would fit.
pub(super) fn activity_display(
    language: crate::language::Language,
    is_eval: bool,
    reply: &ReplToolResponse,
) -> Option<Display> {
    if !is_eval
        || !language.supports_display()
        || reply.is_error
        || reply.status != "ok"
        || reply.submission_id? == 0
        || reply.text.len() > ACTIVITY_OUTPUT_BYTES
    {
        return None;
    }
    let raw = reply.raw_value.as_ref()?;
    if raw.get("kind")?.as_str()? != language.program_format
        || raw.get("truncated")?.as_bool()?
        || raw.get("view").is_some()
    {
        return None;
    }
    let display = Display::decode(&reply.text, raw.get("display")?)?;
    let slot = reply.text.get(display.start..display.end)?;
    (slot == raw.get("preview")?.as_str()?).then_some(display)
}

// DaemonRequest requires the right selector for each scoped variant, but ignores
// unrelated fields for compatibility. Scan just the REPL envelope for extras:
// aliases make any two selectors a duplicate, even with escaped keys or nulls.
pub(super) fn valid_repl_selector(line: &str, target: ReplTarget<'_>) -> bool {
    #[derive(Deserialize)]
    struct Envelope {
        #[serde(
            default,
            rename = "launch",
            alias = "route",
            alias = "workspace_id",
            deserialize_with = "field_present"
        )]
        selected: bool,
    }

    serde_json::from_str::<Envelope>(line)
        .is_ok_and(|fields| fields.selected != matches!(target, ReplTarget::Plain))
}

pub(crate) struct DispatchOutcome<'a> {
    pub control_rollback: Option<ReplySocketCleanup>,
    pub response: DaemonResponse,
    pub ack: Option<TaskTrackerToken>,
    pub pooled_start: bool,
    pub repl_response: Option<Arc<OnceLock<crate::sessions::DrainTicket>>>,
    pub reply_socket: Option<crate::sessions::reply_routes::Socket<'a>>,
}

pub(crate) enum ReplySocketCleanup {
    Control(crate::capability::DeliveryRollback),
    StopSession {
        manager: Arc<ReplManager>,
        session_id: String,
    },
    ReleaseSlot {
        manager: Arc<ReplManager>,
        slot_id: cant_protocol::pool::SlotId,
        lease_id: cant_protocol::pool::LeaseId,
    },
}

impl ReplySocketCleanup {
    pub(crate) fn from_response(
        resp: &DaemonResponse,
        pooled_start: bool,
        manager: &Arc<ReplManager>,
    ) -> Option<Self> {
        match resp {
            DaemonResponse::SessionStarted { session } if pooled_start => Some(Self::StopSession {
                manager: Arc::clone(manager),
                session_id: session.id.clone(),
            }),
            DaemonResponse::WorkspacePool {
                reply: cant_protocol::pool::PoolReply::Granted { grant },
            } => Some(Self::ReleaseSlot {
                manager: Arc::clone(manager),
                slot_id: grant.slot_id.clone(),
                lease_id: grant.lease_id.clone(),
            }),
            _ => None,
        }
    }
}

pub(crate) async fn rollback_undelivered_response(cleanup: ReplySocketCleanup) {
    match cleanup {
        ReplySocketCleanup::Control(rollback) => rollback(),
        ReplySocketCleanup::StopSession {
            manager,
            session_id,
        } => {
            let _ = manager.sessions().stop_session(&session_id);
        }
        ReplySocketCleanup::ReleaseSlot {
            manager,
            slot_id,
            lease_id,
        } => {
            if let Ok(pool) = manager.sessions().pool().manager() {
                let _ = pool
                    .release(slot_id, lease_id, crate::pool::WriterStatus::Quiescent)
                    .await;
            }
        }
    }
}

pub(crate) async fn dispatch_rpc<'a>(
    req: DaemonRequest,
    line: &str,
    manager: &'a Arc<ReplManager>,
    notifier: &crate::systemd::Notifier,
    shutdown: &CancellationToken,
) -> Option<DispatchOutcome<'a>> {
    // Borrow the variant-specific field before moving the common fields in the shared arm.
    let keep_key = match &req {
        DaemonRequest::ChannelResetKeeping { keep_key, .. } => Some(keep_key.clone()),
        _ => None,
    };
    let compute_data = match req {
        DaemonRequest::RoomComputeData { ref data, .. } => Some(data.as_str()),
        _ => None,
    };
    let expectation = match req {
        DaemonRequest::RoomEnvCompareAndSet { expected_rev, .. } => {
            expected_rev.map_or(CasExpectation::Absent, CasExpectation::Rev)
        }
        _ => CasExpectation::Any,
    };
    let target = match req {
        DaemonRequest::ReplAttached {
            ref workspace_id, ..
        } => ReplTarget::Attached(workspace_id),
        DaemonRequest::ReplRoomV1 { ref route, .. } => ReplTarget::Room(route),
        DaemonRequest::ReplManagedV1 { ref launch, .. } => ReplTarget::Managed(launch),
        _ => ReplTarget::Plain,
    };
    let pooled_start = matches!(&req, DaemonRequest::SessionStartPooled { .. });
    // Keep restart/drain acknowledgements alive until the response flushes.
    let mut repl_response = None;
    let mut ack = matches!(
        &req,
        DaemonRequest::RequestDaemonRestart { .. }
            | DaemonRequest::SetGuestLanguage { restart: true, .. }
    )
    .then(|| manager.sessions().response_guard());
    let mut reply_socket = None;
    let mut control_rollback = None;
    let resolve = |sid, launch, cwd, disabled| {
        crate::control::ControlTools::resolve(
            manager.sessions(),
            manager.catalog(),
            sid,
            launch,
            cwd,
            disabled,
        )
    };
    let resp = match req {
        DaemonRequest::ControlTools {
            session_id,
            launch,
            cwd,
            disabled_namespaces,
        } => match resolve(session_id, launch, cwd, disabled_namespaces) {
            Ok(view) => DaemonResponse::ControlTools {
                tools: view.specs(),
            },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ControlCall {
            session_id,
            launch,
            cwd,
            disabled_namespaces,
            tool,
            arguments,
        } => {
            let result = match resolve(session_id, launch, cwd, disabled_namespaces) {
                Ok(view) => view.call(&tool, arguments).await,
                Err(message) => Err(message),
            };
            match result {
                Ok((value, rollback)) => {
                    control_rollback = rollback.map(ReplySocketCleanup::Control);
                    DaemonResponse::ControlCall {
                        ok: true,
                        value: Some(value),
                        error: None,
                    }
                }
                Err(error) => DaemonResponse::ControlCall {
                    ok: false,
                    value: None,
                    error: Some(error),
                },
            }
        }
        DaemonRequest::Ping => DaemonResponse::Pong {
            version: env!("CARGO_PKG_VERSION").to_string(),
            pid: std::process::id(),
            languages: vec![manager.language().identity().id.into()],
            drivers: manager.jobs().drivers.ids(),
            supervised: notifier.is_supervised(),
        },
        DaemonRequest::CheckManagedLaunchV1 {
            driver,
            session_id,
            cwd,
            launch,
        } => {
            if matches!(driver.as_str(), "agy" | "codex")
                && manager
                    .sessions()
                    .managed_launch_exact_driver(&session_id, &cwd, &driver, &launch)
                    .is_ok_and(|language| {
                        language.guest() != Some(crate::config::GuestId::Janet)
                            && language.check_managed_driver(&driver).is_ok()
                    })
            {
                DaemonResponse::Ok
            } else {
                DaemonResponse::Error {
                    message: "Stale managed REPL launch".into(),
                }
            }
        }
        DaemonRequest::CheckAgyLaunchV1 {
            session_id,
            cwd,
            launch,
        } => {
            match manager
                .sessions()
                .check_agy_launch(&session_id, &cwd, &launch)
            {
                Ok(()) => DaemonResponse::Ok,
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::Status => {
            let workspaces = manager.list_workspaces().await;
            let auto_rotate_percent = manager.sessions().global_auto_rotate_percent();
            let st = Arc::clone(manager.store());
            match tokio::task::spawn_blocking(move || st.restart_totals(None)).await {
                Ok(Ok(repl_restarts)) => DaemonResponse::Status {
                    status: cant_protocol::daemon::DaemonStatusSnapshot {
                        version: env!("CARGO_PKG_VERSION").to_string(),
                        pid: std::process::id(),
                        workspaces,
                        repl_restarts,
                        auto_rotate_percent,
                    },
                },
                Ok(Err(message)) => DaemonResponse::Error { message },
                Err(e) => DaemonResponse::Error {
                    message: format!("status task failed: {e}"),
                },
            }
        }
        DaemonRequest::Repl { key, request }
        | DaemonRequest::ReplRoomV1 { key, request, .. }
        | DaemonRequest::ReplManagedV1 { key, request, .. }
        | DaemonRequest::ReplAttached { key, request, .. } => 'repl: {
            if !valid_repl_selector(line, target) {
                break 'repl DaemonResponse::Error {
                    message: "Conflicting REPL selectors.".into(),
                };
            }

            let slot = Arc::new(std::sync::OnceLock::new());
            repl_response = Some(Arc::clone(&slot));
            let is_eval = matches!(request, cant_protocol::daemon::ReplRequest::Eval { .. });
            let run = manager.run_target(key, request, target, |admission, call| {
                let (tool_name, summary, code, lang) =
                    describe_repl_request(call.request, call.language);
                manager.sessions().begin_managed_repl(
                    admission,
                    format!("repl-{}", uuid::Uuid::new_v4().simple()),
                    tool_name,
                    summary,
                    code,
                    lang,
                )
            });
            let result = tokio::select! {
                _ = shutdown.cancelled() => return None,
                result = crate::sessions::REPL_RESPONSE.scope(slot, run) => result,
            };
            match result {
                Ok((reply, receipt)) => {
                    if let Some(receipt) = receipt {
                        let output = truncate_repl_event_output(&reply.text, ACTIVITY_OUTPUT_BYTES);
                        let display = activity_display(receipt.pin_language, is_eval, &reply);
                        // A stale receipt loses the managed completion and preview,
                        // not the original caller's response.
                        manager
                            .sessions()
                            .complete_managed_repl(receipt, is_eval, &reply, output, display);
                    }
                    DaemonResponse::Repl(reply)
                }
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::ListWorkspaces => DaemonResponse::Workspaces {
            workspaces: manager.list_workspaces().await,
        },
        DaemonRequest::ToolInfo {
            language,
            disabled_namespaces,
            session_id,
        } => match manager
            .tool_info(&language, &disabled_namespaces, session_id.as_deref())
            .await
        {
            Ok((description, input_schema)) => DaemonResponse::ToolInfo {
                name: "repl".into(),
                description,
                input_schema,
            },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ListJobs { session_id } => DaemonResponse::Jobs {
            jobs: manager.jobs().list_all_jobs(
                session_id
                    .as_deref()
                    .map(|s| manager.sessions().job_owner(s))
                    .as_deref(),
            ),
        },
        DaemonRequest::JobTail {
            id,
            max_bytes,
            session_id,
        } => match manager.jobs().read_tail(
            &id,
            max_bytes,
            session_id
                .as_deref()
                .map(|s| manager.sessions().job_owner(s))
                .as_deref(),
        ) {
            Ok(tail) => DaemonResponse::JobTail {
                id,
                kind: tail.summary.kind.clone(),
                status: tail.summary.status.clone(),
                output: tail.output,
                summary: Some(tail.summary),
            },
            Err(err) => DaemonResponse::Error {
                message: err.to_string(),
            },
        },
        DaemonRequest::StartScriptJob {
            session_id,
            cwd,
            script,
            args,
            env,
            notify,
        } => match NotifyMode::parse(Some(&notify)) {
            Ok(mode) => {
                let cwd_path = PathBuf::from(&cwd);
                manager.comms().touch_peer(
                    &session_id,
                    &cwd_path,
                    crate::comms::infer_harness(&session_id),
                );
                match crate::jobs::background::start_script_job(
                    manager.sessions(),
                    manager.jobs(),
                    session_id,
                    cwd_path,
                    script,
                    args,
                    env,
                    mode,
                )
                .await
                {
                    Ok((job, pid)) => DaemonResponse::ScriptJobStarted { job, pid },
                    Err(err) => DaemonResponse::Error {
                        message: err.to_string(),
                    },
                }
            }
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::CancelJob { id, session_id } => {
            match manager.jobs().cancel_any_job(
                &id,
                session_id
                    .as_deref()
                    .map(|s| manager.sessions().job_owner(s))
                    .as_deref(),
            ) {
                Ok(()) => DaemonResponse::Ok,
                Err(err) => DaemonResponse::Error {
                    message: err.to_string(),
                },
            }
        }
        DaemonRequest::DismissNotice { session_id, job_id } => {
            manager
                .jobs()
                .dismiss_notice(&manager.sessions().job_owner(&session_id), &job_id);
            DaemonResponse::Ok
        }
        DaemonRequest::DrainNotices {
            session_id,
            include_passive,
            cwd,
            harness,
        } => {
            let cwd_path = Path::new(cwd.as_deref().unwrap_or(""));
            let kind = harness.unwrap_or_else(|| crate::comms::infer_harness(&session_id));
            manager.comms().touch_peer(&session_id, cwd_path, kind);
            DaemonResponse::Notices {
                notices: manager
                    .jobs()
                    .drain_notices(&manager.sessions().job_owner(&session_id), include_passive),
                channel_messages: manager.comms().drain_notices(&session_id),
            }
        }
        DaemonRequest::ListPeers { include_stale } => DaemonResponse::Peers {
            peers: manager.comms().list_peers(None, None, include_stale),
        },
        DaemonRequest::ListChannels {
            session_id,
            include_closed,
        } => DaemonResponse::Channels {
            channels: manager
                .comms()
                .list_channels(session_id.as_deref(), include_closed),
        },
        // Trusted local control socket only. Never expose as a REPL capability.
        DaemonRequest::Conversation {
            session_id,
            handle,
            request,
        } => match manager.comms().history_page(&session_id, &handle, request) {
            Ok(response) => DaemonResponse::Conversation { response },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ChannelRead {
            channel,
            session_id,
            limit,
        } => match manager
            .comms()
            .peek_channel(session_id.as_deref(), &channel, limit)
        {
            Ok((summary, messages)) => DaemonResponse::ChannelMessages {
                channel: summary,
                messages,
            },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ChannelForget {
            channel_id,
            member_id,
        } => match manager
            .comms()
            .forget_channel_member(&channel_id, &member_id)
        {
            Ok(()) => DaemonResponse::Ok,
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ChannelSend {
            target,
            body,
            session_id,
            handle,
            cwd,
            reply_capabilities,
        } => {
            let sid = session_id.unwrap_or_else(|| "cli".into());
            let cwd_path = Path::new(cwd.as_deref().unwrap_or(""));
            let sent = manager.sessions().publish(|recipients| {
                let send = || {
                    manager.comms().send_to_target_with(
                        &sid,
                        cwd_path,
                        handle.as_deref(),
                        &target,
                        body,
                        recipients,
                    )
                };
                if !reply_capabilities.is_empty() {
                    manager
                        .sessions()
                        .reply_routes
                        .send(reply_capabilities, send)
                        .map(|(result, socket)| {
                            reply_socket = Some(socket);
                            result
                        })
                } else {
                    send()
                }
            });
            match sent {
                Ok(res) => DaemonResponse::ChannelSent {
                    channel_id: res.channel_id,
                    message: res.message,
                    deliveries: res.deliveries,
                },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::ChannelOpenPrivate {
            session_id,
            handle,
            cwd,
            name,
            prompts,
            group,
            workspaces,
            ephemeral,
        } => match manager.comms().create_private_room(
            &session_id,
            &handle,
            Path::new(&cwd),
            crate::comms::PrivateRoomOpts {
                name,
                prompts,
                group,
                workspaces,
                topic: None,
                ephemeral,
            },
        ) {
            Ok(channel) => DaemonResponse::ChannelOpened {
                channel,
                message: None,
                deliveries: Vec::new(),
            },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ChannelOpen {
            group,
            name,
            topic,
            workspaces,
            prompts,
            message,
            session_id,
            handle,
            cwd,
            ephemeral,
        } => {
            let sid = session_id.unwrap_or_else(|| "cli".into());
            let cwd_path = Path::new(cwd.as_deref().unwrap_or(""));
            let posting = message.is_some();
            let open = |recipients: crate::sessions::Recipients<'_>| {
                manager.comms().open_channel_with_mode(
                    &sid,
                    cwd_path,
                    crate::comms::OpenChannelOpts {
                        to: None,
                        group,
                        name,
                        members: Vec::new(),
                        topic,
                        workspaces,
                        prompts,
                        message,
                        ephemeral,
                    },
                    crate::comms::OpenMode::Join,
                    handle.as_deref(),
                    recipients,
                )
            };
            match if posting {
                manager.sessions().publish(open)
            } else {
                open(Default::default())
            } {
                Ok(res) => DaemonResponse::ChannelOpened {
                    channel: res.channel,
                    message: res.message,
                    deliveries: res.deliveries,
                },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::ChannelSetPrompts {
            channel,
            prompts,
            session_id,
        } => match manager
            .comms()
            .set_channel_prompts(session_id.as_deref(), &channel, prompts)
        {
            Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ChannelAddWorkspace {
            channel,
            path,
            label,
            session_id,
        } => match manager
            .sessions()
            .add_workspace(session_id.as_deref(), &channel, &path, label)
        {
            Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ChannelRemoveWorkspace {
            channel,
            path,
            session_id,
        } => match manager
            .sessions()
            .remove_workspace(session_id.as_deref(), &channel, &path)
        {
            Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ChannelSetWorkspaces {
            channel_id,
            session_id,
            workspaces,
            expected_workspaces_rev,
        } => match manager.sessions().set_workspaces(
            session_id.as_deref(),
            &channel_id,
            workspaces,
            expected_workspaces_rev,
        ) {
            Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ChannelBouncePreview { channel_id } => {
            match manager.sessions().bounce_preview(&channel_id) {
                Ok((revision, agents)) => DaemonResponse::ChannelBouncePlan {
                    channel_id,
                    revision,
                    agents,
                },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::ChannelBounce {
            channel_id,
            revision,
            documents,
        } => match crate::sessions::skills::WorkbenchSkills::try_from(documents) {
            Ok(skills) => match manager
                .sessions()
                .bounce(&channel_id, &revision, skills)
                .await
            {
                Ok(agents) => DaemonResponse::ChannelBounced { channel_id, agents },
                Err(message) => DaemonResponse::Error { message },
            },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ChannelSetWorkbenchSkills {
            channel_id,
            documents,
        } => match crate::sessions::skills::WorkbenchSkills::try_from(documents)
            .and_then(|skills| manager.comms().set_workbench_skills(&channel_id, skills))
        {
            Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ChannelUpdate {
            channel,
            group,
            session_id,
            name,
            topic,
            visibility,
            pinned,
            hub,
            ephemeral,
        } => match manager
            .sessions()
            .update_channel(
                session_id,
                crate::comms::ChannelUpdate {
                    channel,
                    group,
                    name,
                    topic,
                    visibility,
                    pinned,
                    hub,
                    ephemeral,
                },
            )
            .await
        {
            Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ChannelClose {
            channel,
            summary,
            session_id,
        } => match manager
            .comms()
            .close_channel_opt(session_id.as_deref(), &channel, summary)
        {
            Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::Skills {
            session_id,
            request,
        } => match manager.sessions().manage_skills(&session_id, request) {
            Ok(crate::sessions::skills::SkillManageReply::Ok) => DaemonResponse::Ok,
            Ok(crate::sessions::skills::SkillManageReply::Catalog(entries)) => {
                DaemonResponse::SkillCatalog { entries }
            }
            Ok(crate::sessions::skills::SkillManageReply::Document(doc)) => {
                DaemonResponse::SkillDocument {
                    name: doc.name,
                    origin: doc.origin,
                    digest: doc.digest,
                    path: doc.path,
                    markdown: doc.markdown,
                    editable: doc.editable,
                }
            }
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::SessionStart {
            driver,
            cwd,
            model,
            channel,
            handle,
            parent_session_id,
            system_prompt,
            role,
            workbench_skills,
            guest,
        } => match manager
            .sessions()
            .start_session(crate::sessions::StartSessionOpts {
                workbench_skills,
                driver,
                cwd,
                model,
                channel,
                handle,
                parent_session_id,
                system_prompt,
                role,
                guest,
            })
            .await
        {
            Ok(session) => DaemonResponse::SessionStarted { session },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::SessionStartPooled {
            mut workspace,
            driver,
            cwd,
            model,
            channel,
            handle,
            parent_session_id,
            system_prompt,
            role,
            workbench_skills,
            guest,
            node,
            labels,
        } => {
            if workspace.node.is_none() {
                workspace.node = node;
            }
            for label in labels {
                if !workspace.labels.contains(&label) {
                    workspace.labels.push(label);
                }
            }
            match manager
                .sessions()
                .start_pooled(
                    crate::sessions::StartSessionOpts {
                        workbench_skills,
                        driver,
                        cwd,
                        model,
                        channel,
                        handle,
                        parent_session_id,
                        system_prompt,
                        role,
                        guest,
                    },
                    workspace,
                    crate::comms::SessionAdmission::LocalAdmin,
                )
                .await
            {
                Ok(session) => DaemonResponse::SessionStarted { session },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::ListNodes => {
            let node_listen = manager.pool_config.http.node_listen.clone();
            if let Some(hub) = manager.sessions().node_hub() {
                match hub.list_nodes().await {
                    Ok(nodes) => DaemonResponse::Nodes { nodes, node_listen },
                    Err(message) => DaemonResponse::Error { message },
                }
            } else {
                let st = Arc::clone(manager.store());
                match st.node_list().await {
                    Ok(records) => DaemonResponse::Nodes {
                        nodes: records.iter().map(|r| r.to_summary(None, 0)).collect(),
                        node_listen,
                    },
                    Err(e) => DaemonResponse::Error {
                        message: e.to_string(),
                    },
                }
            }
        }
        DaemonRequest::NodePolicyUpdate {
            node_id,
            allow_private_rooms,
            allowed_repos,
            revoke,
        } => {
            let node_listen = manager.pool_config.http.node_listen.clone();
            if let Some(hub) = manager.sessions().node_hub() {
                match hub
                    .update_node_policy(node_id, allow_private_rooms, allowed_repos, revoke)
                    .await
                {
                    Ok(summary) => DaemonResponse::Nodes {
                        nodes: vec![summary],
                        node_listen,
                    },
                    Err(message) => DaemonResponse::Error { message },
                }
            } else {
                let st = Arc::clone(manager.store());
                let revoke_at = revoke.then(crate::now_ms);
                match st
                    .node_update_policy(node_id, allow_private_rooms, allowed_repos, revoke_at)
                    .await
                {
                    Ok(rec) => DaemonResponse::Nodes {
                        nodes: vec![rec.to_summary(None, 0)],
                        node_listen,
                    },
                    Err(e) => DaemonResponse::Error {
                        message: e.to_string(),
                    },
                }
            }
        }
        DaemonRequest::NodeCreateToken {
            name,
            ttl_secs,
            allowed_repos,
            allow_private_rooms,
        } => {
            if let Some(hub) = manager.sessions().node_hub() {
                match hub
                    .create_enrollment_token(name, ttl_secs, allowed_repos, allow_private_rooms)
                    .await
                {
                    Ok((join_token, expires_at_ms)) => DaemonResponse::NodeToken {
                        join_token,
                        expires_at_ms,
                    },
                    Err(message) => DaemonResponse::Error { message },
                }
            } else {
                DaemonResponse::Error {
                    message: "Hub nodeListen is not configured; set http.nodeListen in config.json"
                        .into(),
                }
            }
        }
        DaemonRequest::WorkspacePool { request } => {
            use crate::capabilities::workspaces::{dispatch, Caller};
            use cant_protocol::pool::PoolReply;
            let sessions = manager.sessions();
            let reply = dispatch(sessions, manager.comms(), Caller::Admin, request)
                .await
                .unwrap_or_else(|failure| PoolReply::Failed {
                    code: failure.code,
                    message: failure.message(),
                });
            DaemonResponse::WorkspacePool { reply }
        }
        DaemonRequest::SessionPrompt { session_id, prompt } => {
            match manager.sessions().prompt(&session_id, prompt).await {
                Ok(()) => DaemonResponse::Ok,
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::SessionPermissionRespond {
            session_id,
            request_id,
            option_id,
        } => match manager
            .sessions()
            .respond_permission(&session_id, &request_id, option_id)
        {
            Ok(()) => DaemonResponse::Ok,
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::SessionCancel { session_id } => {
            match manager.sessions().cancel_turn(&session_id) {
                Ok(()) => DaemonResponse::Ok,
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::SessionRename { session_id, handle } => {
            match manager.sessions().rename_session(&session_id, &handle) {
                Ok(session) => DaemonResponse::SessionRenamed { session },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::SessionSetModel {
            session_id,
            driver,
            model,
            force,
        } => {
            match manager
                .sessions()
                .set_runtime_with_options(&session_id, driver.as_deref(), &model, force)
                .await
            {
                Ok((session, mode)) => DaemonResponse::SessionModelSet { session, mode },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::SessionSetCwd { session_id, cwd } => {
            match manager.sessions().set_cwd(&session_id, &cwd).await {
                Ok((session, mode)) => DaemonResponse::SessionCwdSet { session, mode },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::SessionReset { session_id } => {
            let sessions = Arc::clone(manager.sessions());
            match tokio::task::spawn_blocking(move || sessions.reset_session(&session_id)).await {
                Ok(Ok(session)) => DaemonResponse::SessionReset { session },
                Ok(Err(message)) => DaemonResponse::Error { message },
                Err(e) => DaemonResponse::Error {
                    message: format!("Session reset interrupted: {e}"),
                },
            }
        }
        DaemonRequest::ModelsList { refresh } => {
            let models = manager.sessions().list_models(refresh).await;
            DaemonResponse::ModelsList { models }
        }
        DaemonRequest::SessionStop { session_id } => {
            match manager.sessions().stop_session_settled(&session_id).await {
                Ok(()) => DaemonResponse::Ok,
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::SessionRemove { session_id } => {
            match manager.sessions().remove_session(&session_id) {
                Ok(()) => DaemonResponse::Ok,
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::SessionResume {
            session_id,
            retry_interrupted,
        } => match manager
            .sessions()
            .wake_session(&session_id, retry_interrupted)
            .await
        {
            Ok(session) => DaemonResponse::SessionStarted { session },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ListSessions => {
            let (sessions, pending_permissions) = manager.sessions().list_sessions();
            DaemonResponse::Sessions {
                sessions,
                pending_permissions,
            }
        }
        DaemonRequest::SessionHistory { session_id } => {
            match manager.sessions().session_history(&session_id) {
                Ok((session, turns)) => DaemonResponse::SessionHistoryResp { session, turns },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::SessionActivities { session_id, limit } => {
            match manager
                .sessions()
                .session_activities(&session_id, limit.unwrap_or(100))
            {
                Ok(activities) => DaemonResponse::SessionActivities {
                    session_id,
                    activities,
                },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::ListPreludes => match manager.sessions().preludes.snapshot() {
            Ok(preludes) => DaemonResponse::Preludes { preludes },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::MountPrelude {
            name,
            language,
            preview_kinds,
            source,
            exports,
        } => {
            let prelude = cant_protocol::runner::MountedPrelude {
                name: name.clone(),
                language,
                preview_kinds,
                source,
                exports,
                sha256: String::new(),
            };
            match manager
                .sessions()
                .mount_prelude(manager.language(), manager.catalog(), prelude)
                .await
            {
                Ok((sha256, updated)) => DaemonResponse::PreludeMounted {
                    name,
                    sha256,
                    updated,
                },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::UnmountPrelude { name } => {
            match manager.sessions().unmount_prelude(name).await {
                Ok(()) => DaemonResponse::Ok,
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::SessionPreviews {
            session_id,
            channel_id,
        } => match manager
            .sessions()
            .session_previews(&session_id, &channel_id)
        {
            Ok(entries) => DaemonResponse::SessionPreviews {
                channel_id,
                entries,
            },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::RoomCompute {
            session_id,
            channel_id,
            key,
            revision,
            state,
        }
        | DaemonRequest::RoomComputeData {
            session_id,
            channel_id,
            key,
            revision,
            state,
            ..
        } => {
            let pin = RoomBindingRevision { key, revision };
            // Kea keeps its write half open until cancellation. EOF or shutdown
            // drops the runner and slot; nonempty lookahead stays buffered for
            // the next request and disables only the EOF arm of this select.
            let result = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return None,
                result = manager.sessions().room_compute(
                    manager.language(), &session_id, &channel_id, &pin, compute_data, state,
                ) => result,
            };
            let RoomBindingRevision { key, revision } = pin;
            match result {
                Ok((value, Some(data))) => DaemonResponse::RoomComputeData {
                    channel_id,
                    key,
                    revision,
                    value,
                    data,
                },
                Ok((value, None)) => DaemonResponse::RoomCompute {
                    channel_id,
                    key,
                    revision,
                    value,
                },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::EvalScript {
            cwd,
            language,
            code,
            inputs,
            bindings,
            disabled_namespaces,
            env,
            timeout_ms,
        } => {
            let outcome = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return None,
                outcome = manager.eval_script(
                    cwd,
                    language,
                    code,
                    inputs,
                    bindings,
                    disabled_namespaces,
                    env,
                    timeout_ms,
                ) => outcome,
            };
            DaemonResponse::EvalScript {
                ok: outcome.ok,
                value: outcome.value,
                error: outcome.error,
                console: outcome.console,
                duration_ms: outcome.duration_ms,
            }
        }
        DaemonRequest::RoomDocument {
            session_id,
            channel_id,
            request,
        } => match manager
            .sessions()
            .room_document(
                DocumentCaller::LocalKea(session_id),
                channel_id.clone(),
                request,
            )
            .await
        {
            Ok(reply) => DaemonResponse::RoomDocument { channel_id, reply },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ChannelPin {
            channel,
            pinned,
            session_id,
        } => match manager
            .comms()
            .pin_channel(session_id.as_deref(), &channel, pinned)
        {
            Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::ChannelDelete {
            session_id,
            channel_id,
            expected_name,
            archived_at,
        } => {
            let sessions = Arc::clone(manager.sessions());
            match tokio::task::spawn_blocking(move || {
                sessions.delete_channel(&session_id, &channel_id, &expected_name, archived_at)?;
                Ok::<_, String>(channel_id)
            })
            .await
            {
                Ok(Ok(channel_id)) => DaemonResponse::ChannelDeleted { channel_id },
                Ok(Err(message)) => DaemonResponse::Error { message },
                Err(e) => DaemonResponse::Error {
                    message: format!("Channel deletion interrupted: {e}"),
                },
            }
        }
        DaemonRequest::ChannelDeleteEphemeral {
            session_id,
            channel_id,
        } => {
            let sessions = Arc::clone(manager.sessions());
            match tokio::task::spawn_blocking(move || {
                sessions.delete_ephemeral_channel(&session_id, &channel_id)?;
                Ok::<_, String>(channel_id)
            })
            .await
            {
                Ok(Ok(channel_id)) => DaemonResponse::ChannelDeleted { channel_id },
                Ok(Err(message)) => DaemonResponse::Error { message },
                Err(e) => DaemonResponse::Error {
                    message: format!("Ephemeral channel deletion interrupted: {e}"),
                },
            }
        }
        DaemonRequest::ChannelReset {
            session_id,
            channel_id,
        }
        | DaemonRequest::ChannelResetKeeping {
            session_id,
            channel_id,
            ..
        } => {
            let sessions = Arc::clone(manager.sessions());
            match tokio::task::spawn_blocking(move || {
                sessions.reset_channel(&session_id, &channel_id, keep_key.as_deref())
            })
            .await
            {
                Ok(Ok((channel, pruned_session_ids, reset_sessions))) => {
                    DaemonResponse::ChannelReset {
                        channel,
                        pruned_session_ids,
                        reset_sessions,
                    }
                }
                Ok(Err(message)) => DaemonResponse::Error { message },
                Err(e) => DaemonResponse::Error {
                    message: format!("Channel reset interrupted: {e}"),
                },
            }
        }
        DaemonRequest::ChannelArchive {
            channel,
            archived,
            session_id,
        } => match manager
            .sessions()
            .archive_channel(session_id.as_deref(), &channel, archived)
        {
            Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::SearchMessages { query, limit } => {
            let st = Arc::clone(manager.store());
            let lim = limit.unwrap_or(30);
            match tokio::task::spawn_blocking(move || st.search_messages(&query, lim)).await {
                Ok(Ok(hits)) => DaemonResponse::SearchResults { hits },
                Ok(Err(message)) => DaemonResponse::Error { message },
                Err(e) => DaemonResponse::Error {
                    message: format!("search task failed: {e}"),
                },
            }
        }
        DaemonRequest::StorageStatus => {
            let st = Arc::clone(manager.store());
            match tokio::task::spawn_blocking(move || st.storage_stats()).await {
                Ok(Ok(status)) => DaemonResponse::StorageStatus { status },
                Ok(Err(message)) => DaemonResponse::Error { message },
                Err(e) => DaemonResponse::Error {
                    message: format!("storage status failed: {e}"),
                },
            }
        }
        DaemonRequest::StorageGc { dry_run } => {
            let st = Arc::clone(manager.store());
            let sessions = Arc::clone(manager.sessions());
            match tokio::task::spawn_blocking(move || {
                let pruned = sessions.prune_expired_ephemeral_channels_now(dry_run)?;
                let mut report = st.run_gc_without_ephemeral(dry_run, true)?;
                report.expired_ephemeral_rooms = pruned.len();
                Ok::<_, String>(report)
            })
            .await
            {
                Ok(Ok(report)) => DaemonResponse::StorageGc { report },
                Ok(Err(message)) => DaemonResponse::Error { message },
                Err(e) => DaemonResponse::Error {
                    message: format!("storage gc failed: {e}"),
                },
            }
        }
        DaemonRequest::RoomEnvSnapshot {
            channel,
            session_id,
        } => match manager
            .comms()
            .room_env_snapshot(session_id.as_deref(), &channel)
        {
            Ok(snapshot) => DaemonResponse::RoomEnv { snapshot },
            Err(message) => DaemonResponse::Error { message },
        },
        DaemonRequest::RoomEnvSet {
            channel,
            name,
            value,
            doc,
            shared,
            session_id,
        }
        | DaemonRequest::RoomEnvCompareAndSet {
            channel,
            name,
            value,
            doc,
            shared,
            session_id,
            ..
        } => {
            let opts = crate::comms::env::RoomSetOpts {
                name,
                kind: cant_protocol::daemon::RoomBindingKind::Value { value },
                doc,
                shared,
                expectation,
            };
            match manager
                .comms()
                .room_env_set_snapshot(session_id.as_deref(), &channel, opts)
            {
                Ok(snapshot) => DaemonResponse::RoomEnv { snapshot },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::RequestDaemonRestart {
            session_id,
            reason,
            drain_timeout_secs,
        } => {
            match manager.sessions().request_restart(
                &session_id,
                reason.as_deref(),
                drain_timeout_secs,
            ) {
                Ok((already_scheduled, active_turns)) => DaemonResponse::RestartScheduled {
                    already_scheduled,
                    active_turns,
                },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        // Local administration only; these are not registered agent capabilities.
        DaemonRequest::BackendSettings { channel_id } => {
            backend_settings(manager, channel_id, None).await
        }
        DaemonRequest::SetBackend {
            channel_id,
            revision,
            change,
        } => backend_settings(manager, channel_id, Some((revision, change))).await,
        DaemonRequest::SetGuestLanguage {
            session_id,
            language,
            restart,
            drain_timeout_secs,
        } => {
            match set_guest_language(manager, session_id, language, restart, drain_timeout_secs)
                .await
            {
                Ok(response) => response,
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::ClientSignal {
            session_id,
            target,
            kind,
            reason,
        } => {
            match manager
                .sessions()
                .client_signal(&session_id, &target, &kind, reason.as_deref())
            {
                Ok(()) => DaemonResponse::ClientSignaled { target, kind },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::Shutdown | DaemonRequest::DrainShutdown { .. } => {
            let (duration, restart, force) = match req {
                DaemonRequest::DrainShutdown {
                    drain_ms,
                    restart,
                    force,
                } => {
                    // Only hand restart off to the daemon exit path when supervised
                    // (exiting RESTART_EXIT_CODE=75 for systemd). Unsupervised CLI
                    // `cant restart` spawns the replacement itself with caller flags.
                    let sup = notifier.is_supervised();
                    (Some(drain_ms), restart && sup, force && sup)
                }
                _ => (None, false, false),
            };
            match manager
                .sessions()
                .request_shutdown_with_restart(duration, restart, force)
            {
                Ok((mut response, token)) => {
                    if let DaemonResponse::Draining {
                        ref mut supervised, ..
                    } = response
                    {
                        *supervised = notifier.is_supervised();
                    }
                    ack = Some(token);
                    response
                }
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::UpdateCapabilities { .. }
        | DaemonRequest::UpdateManagedCapabilitiesV1 { .. }
        | DaemonRequest::AttachAdapter { .. }
        | DaemonRequest::AttachManagedV1 { .. } => DaemonResponse::Error {
            message: "Adapter messages require a /v2/ws WebSocket connection.".into(),
        },
    };
    Some(DispatchOutcome {
        control_rollback,
        response: resp,
        ack,
        pooled_start,
        repl_response,
        reply_socket,
    })
}
