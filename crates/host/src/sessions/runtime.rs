//! Interactive session turn loop (`run_session`) and per-turn timing tracker.

use super::*;
use crate::usage_log::RotationReason;

impl SessionManager {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn run_session(
        exit: RuntimeExit,
        summary: SessionSummary,
        pin_language: Language,
        spawn_env: InteractiveSpawnEnv,
        mut proc: InteractiveBackend,
        (inbox, init): (Inbox, Ticket),
        mut push_guard: Option<PushGuard>,
        is_resume: bool,
        failover_origin: Option<Box<FailoverOrigin>>,
    ) {
        let mgr = &exit.sessions;
        let runtime_gen = exit.generation;
        // The process, not mutable session metadata, decides whether a handoff is needed.
        let current_driver = match &proc {
            InteractiveBackend::Agy(_) => InteractiveDriver::Agy,
            InteractiveBackend::Pi(_) => InteractiveDriver::Pi,
            InteractiveBackend::Codex(_) => InteractiveDriver::Codex,
        };
        let SessionSummary {
            id: session_id,
            cwd,
            channel_id,
            handle,
            role,
            ..
        } = summary;
        let cwd_path = PathBuf::from(cwd);
        let Inbox {
            overflow_ready,
            mut cmd_rx,
            mut perm_reply_rx,
            mut cancel_rx,
            stop,
        } = inbox;
        let init_started = Instant::now();
        let init_outcome = match proc.initialize(&cwd_path, &spawn_env, &stop).await {
            Ok(outcome) => outcome,
            Err(err) => {
                let err = if !stop.is_cancelled() {
                    if let Some(origin) = failover_origin {
                        let msg = format!(
                            "{}{}; auto-failover ({} -> {}/{}) failed: {}",
                            coordination::QUOTA_PAUSE,
                            origin.quota_code,
                            origin.from_driver,
                            origin.to_driver,
                            origin.to_model,
                            redact(err)
                        );
                        mgr.pause_with_quota_error(
                            &session_id,
                            runtime_gen,
                            SessionStatus::Error,
                            msg.clone(),
                            Some(origin.handoff_stamp),
                            None,
                        );
                        msg
                    } else {
                        err
                    }
                } else {
                    err
                };
                exit.fail(proc, push_guard, &stop, err, None).await;
                return;
            }
        };

        // Record driver resume handle & resume mode.
        let mut active_observed_model = init_outcome
            .observed_model
            .clone()
            .or_else(|| init_outcome.model.clone());
        let Some(driver_version) = mgr
            .resolve_driver_version(current_driver, init_outcome.driver_version.clone(), &stop)
            .await
        else {
            let _ = proc.shutdown().await;
            drop(push_guard);
            mgr.finish_runtime(&session_id, runtime_gen, RuntimeEnd::Stopped);
            return;
        };
        let (mut driver_compaction_config, policy) = {
            let roots = mgr.compaction_config_roots();
            let cwd_for_cfg = cwd_path.clone();
            let sessions = Arc::clone(mgr);
            let cfg_task = tokio::task::spawn_blocking(move || {
                (
                    compaction::load_driver_compaction_config(current_driver, &roots, &cwd_for_cfg),
                    sessions.context_config_policy(),
                )
            });
            tokio::select! {
                biased;
                _ = stop.cancelled() => {
                    let _ = proc.shutdown().await;
                    drop(push_guard);
                    mgr.finish_runtime(&session_id, runtime_gen, RuntimeEnd::Stopped);
                    return;
                }
                res = cfg_task => res.unwrap_or_else(|_| (compaction::DriverCompactionConfig::None, Default::default())),
            }
        };
        driver_compaction_config
            .apply_driver_auto_compaction_flag(init_outcome.auto_compaction_enabled);
        let mut peak_tracker = compaction::CompactionPeakTracker::default();
        let handle_json = init_outcome
            .driver_handle
            .as_ref()
            .and_then(|h| serde_json::to_string(h).ok());
        let origin = SampleOrigin::new(handle_json.as_deref(), &driver_version);
        let published = {
            let mut gate = mgr.gate();
            if !mgr.continuing(&mut gate) {
                false
            } else {
                let resume_mode = if is_resume {
                    Some(if init_outcome.resumed_natively {
                        ResumeMode::Native
                    } else {
                        ResumeMode::ContextReplay
                    })
                } else {
                    None
                };
                let mut inner = mgr.inner.lock().unwrap();
                inner
                    .sessions
                    .get_mut(&session_id)
                    .filter(|entry| {
                        entry.runtime.generation == runtime_gen
                            && !stop.is_cancelled()
                            && entry.summary.status != SessionStatus::Stopped
                            // The inbox also identifies the exact writer if a SID is reused.
                            && entry.runtime.live.as_ref().is_some_and(|live| {
                                !live.stop.is_cancelled()
                                    && Arc::ptr_eq(&live.overflow_ready, &overflow_ready)
                            })
                    })
                    .map(|entry| {
                        let handle_changed =
                            handle_json.is_some() && entry.driver_handle_json != handle_json;
                        let configured_mismatch =
                            active_observed_model.as_deref().is_some_and(|model| {
                                entry.summary.model.as_deref().is_some_and(|prev| {
                                    !observed_model_matches_configured(prev, model)
                                })
                            });
                        let sample_changed =
                            entry.summary.context_usage.as_ref().is_some_and(|u| {
                                init_outcome
                                    .observed_context_window
                                    .is_some_and(|w| u.context_window.get() != w)
                                    || active_observed_model
                                        .as_ref()
                                        .zip(u.model.as_ref())
                                        .is_some_and(|(a, b)| a != b)
                            });
                        if !init_outcome.resumed_natively
                            || handle_changed
                            || configured_mismatch
                            || sample_changed
                        {
                            entry.summary.context_usage = None;
                            entry.sample_origin = None;
                        } else if let Some(preserved) = entry.summary.context_usage.as_mut() {
                            // Historical occupancy may still be useful to display. Never promote it
                            // to a sample of this process merely because the process attached.
                            let proven = origin.is_some()
                                && entry.sample_origin == origin
                                && handle_json == entry.driver_handle_json
                                && active_observed_model.as_deref().is_some_and(|m| {
                                    !m.is_empty() && Some(m) == preserved.model.as_deref()
                                })
                                && init_outcome.observed_context_window
                                    == Some(preserved.context_window.get());
                            if proven {
                                peak_tracker.seed_from_preserved_usage(preserved);
                            } else {
                                entry.sample_origin = None;
                                preserved.set_compaction_ceiling(None);
                            }
                            mgr.enrich_context_usage(
                                preserved,
                                current_driver.name(),
                                &driver_version,
                                &driver_compaction_config,
                            );
                        }
                        if handle_json.is_some() {
                            entry.set_driver_handle(handle_json.clone());
                            if let Some(id) = spawn_env
                                .launch
                                .filter(|_| entry.runtime.janet_launch.is_none())
                            {
                                entry.runtime.janet_launch = Some(durable::Published::new(
                                    id,
                                    cwd_path.to_string_lossy().into_owned(),
                                    &stop,
                                ));
                            }
                        }
                        if let Some(m) = init_outcome.model {
                            entry.summary.model = Some(m);
                        }
                        if !init_outcome.available_models.is_empty() {
                            entry.summary.available_models = init_outcome.available_models;
                        }
                        if let Some(rm) = resume_mode {
                            entry.summary.resume_mode = Some(rm);
                            entry.resume_mode = Some(match rm {
                                ResumeMode::Native => "native".into(),
                                ResumeMode::ContextReplay => "context_replay".into(),
                            });
                        }
                        entry.summary.status = SessionStatus::Idle;
                        entry.summary.last_error = None;
                        Self::enrich_summary_with(
                            &policy,
                            &mut entry.summary,
                            entry.imported_through.is_some(),
                        );
                        if !mgr.shutting_down.load(Ordering::SeqCst) {
                            entry.persist(mgr.store.as_deref());
                            if let Some(ref store) = mgr.store {
                                if handle_json.is_some() {
                                    store.send(StoreOp::UpdateDriverHandle {
                                        session_id: session_id.clone(),
                                        driver_handle_json: handle_json,
                                    });
                                }
                            }
                        }
                        mgr.publish_summary(entry);
                    })
                    .is_some()
            }
        };
        if !published {
            let _ = proc.shutdown().await;
            drop(push_guard);
            mgr.finish_runtime(&session_id, runtime_gen, RuntimeEnd::Stopped);
            return;
        }
        if let Some(origin) = failover_origin {
            mgr.emit_failover_activity(
                &session_id,
                origin.turn_seq,
                origin.from_driver,
                origin.from_model.as_deref(),
                origin.to_driver,
                active_observed_model.as_deref().unwrap_or(&origin.to_model),
            );
        }

        let mut pending_init_ms = Some(init_started.elapsed().as_millis() as u64);
        drop(init);
        mgr.comms.coordination_ready.notify_one();
        // An imported conversation or an idle writer relaunched before its
        // first prompt can have a native handle but no Cant primer yet.
        let needs_primer = (spawn_env.strict_native || channel_id.is_some())
            && mgr
                .inner
                .lock()
                .unwrap()
                .sessions
                .get(&session_id)
                .is_some_and(|e| e.next_turn_seq == 0);
        let native_resume = is_resume && init_outcome.resumed_natively;
        let has_native_primer = native_resume && !needs_primer;
        let started_from_checkpoint = mgr.has_pending_checkpoint_seed(&session_id);
        let mut seed_delivered_this_handle = false;
        let context_resume = is_resume && !init_outcome.resumed_natively;
        // Seed delivery may retry without advancing turns_on_handle. Billing
        // counts every harness attempt, including a first-turn quota retry.
        let mut handle_turn = 0_u64;
        let mut turns_on_handle: u64 = 0;
        let syntax = pin_language.prompt_syntax();
        let mut skill_context = spawn_env.session_skills.format_prompt_context(syntax);
        let mut advertised_skills = spawn_env.session_skills.advertised_skills;

        let mut immediate_cmd: Option<Admitted> = None;
        let mut pending_failover_seed: Option<(String, Option<String>)> = None;

        loop {
            let Admitted {
                command: cmd,
                ticket,
            } = if let Some(cmd) = immediate_cmd.take() {
                cmd
            } else {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    _ = proc.child().wait(), if mgr.pool.subscribe().is_ok() => {
                        let stderr = proc.shutdown().await;
                        drop(push_guard);
                        mgr.finish_runtime(&session_id, runtime_gen, RuntimeEnd::Error(enrich_error("Session process exited".into(), &stderr)));
                        return;
                    }
                    maybe_cmd = cmd_rx.recv() => match maybe_cmd {
                        Some(c) => c,
                        None => break,
                    },
                    _ = overflow_ready.notified() => match mgr.take_overflow(&session_id, runtime_gen, &mut cmd_rx) {
                        Some(c) => c,
                        None => continue,
                    },
                }
            };

            if !mgr.continuing(&mut mgr.gate()) {
                break;
            }
            mgr.comms.coordination_ready.notify_one();
            let (cmd, claim) = match cmd {
                SessionCommand::Coordinate(key) => {
                    match mgr.begin_coordination(&key, runtime_gen) {
                        Ok(Some(NoticeClaim { prompt, seq, kind })) => (
                            SessionCommand::Prompt {
                                prompt,
                                source_seq: kind.source_seq(),
                                audience: kind.audience(),
                                failover_retry: None,
                            },
                            Some((seq, kind)),
                        ),
                        Ok(None) => {
                            if mgr.is_recovering(&session_id) {
                                break;
                            }
                            continue;
                        }
                        Err(_) => {
                            exit.fail(
                                proc,
                                push_guard,
                                &stop,
                                "Could not claim durable coordination turn".into(),
                                None,
                            )
                            .await;
                            return;
                        }
                    }
                }
                other => (other, None),
            };
            match cmd {
                SessionCommand::Coordinate(_) => unreachable!(),
                SessionCommand::Prompt {
                    prompt,
                    audience,
                    source_seq,
                    failover_retry,
                } => {
                    let original_prompt = prompt.clone();
                    let failover_attempted = failover_retry.is_some();
                    while cancel_rx.try_recv().is_ok() {}
                    let is_manual_compact_turn = compaction::is_manual_compact_prompt(&prompt);
                    if is_manual_compact_turn {
                        peak_tracker.on_manual_compact_turn_start();
                    }
                    let recovery = matches!(
                        claim,
                        Some((_, NoticeKind::Recovery | NoticeKind::RecoveryOnly))
                    );
                    // A direct thread has its own reply instruction. Never forward
                    // its response excerpt to a home-room parent as a handoff.
                    let direct = audience == TurnAudience::Direct;
                    let (turn_seq, turn_origin, before) = if let Some(retry) = failover_retry {
                        match mgr.reclaim_turn_for_failover(
                            &session_id,
                            runtime_gen,
                            retry.turn_seq,
                        ) {
                            Ok(Some(seq)) => (seq, retry.origin, retry.before),
                            Ok(None) => break,
                            Err(_) => {
                                exit.fail(
                                    proc,
                                    push_guard,
                                    &stop,
                                    "Could not re-claim session turn for failover".into(),
                                    None,
                                )
                                .await;
                                return;
                            }
                        }
                    } else {
                        let turn_seq = match claim {
                            Some((seq, _)) => seq,
                            None => {
                                match mgr.begin_prompt(&session_id, runtime_gen, &prompt, audience)
                                {
                                    Ok(Some(seq)) => seq,
                                    Ok(None) => break,
                                    Err(_) => {
                                        exit.fail(
                                            proc,
                                            push_guard,
                                            &stop,
                                            "Could not claim session turn".into(),
                                            None,
                                        )
                                        .await;
                                        return;
                                    }
                                }
                            }
                        };
                        let before = channel_id
                            .as_deref()
                            .filter(|_| !recovery && !direct)
                            .and_then(|ch_id| mgr.snapshot_child_room_rev(&session_id, ch_id));
                        let turn_origin = claim.map_or(NoticeKind::Ordinary, |(_, kind)| kind);
                        (turn_seq, turn_origin, before)
                    };

                    let stamp = TurnStamp {
                        generation: runtime_gen,
                        seq: turn_seq,
                        origin: turn_origin,
                        audience,
                        before,
                    };

                    if is_manual_compact_turn {
                        mgr.with_active_turn(&session_id, stamp, |entry| {
                            mgr.publish_usage(entry, None, None);
                        });
                    }

                    // Atomically fetch + consume durable checkpoint seed ONLY after an eligible
                    // non-recovery turn is claimed; propagate storage/missing-seed failures cleanly.
                    let mut consumed_checkpoint_seed = None;
                    let mut guest_switch = None;
                    let context = if let Some((seed, note)) = pending_failover_seed.take() {
                        guest_switch = note;
                        consumed_checkpoint_seed = Some((seed.clone(), guest_switch.clone()));
                        Some(seed)
                    } else if !recovery && !mgr.cwd_diverged(&session_id, &cwd_path) {
                        match mgr.consume_pending_checkpoint_seed(&session_id) {
                            Ok(Some((seed, note))) => {
                                seed_delivered_this_handle = true;
                                guest_switch = note;
                                consumed_checkpoint_seed =
                                    Some((seed.clone(), guest_switch.clone()));
                                Some(seed)
                            }
                            Ok(None) if context_resume && turns_on_handle == 0 => {
                                mgr.build_resume_replay_preamble(&session_id, turn_seq)
                            }
                            Ok(None) => None,
                            Err(err) => {
                                exit.fail(
                                    proc,
                                    push_guard,
                                    &stop,
                                    format!("Could not consume pending checkpoint seed: {err}"),
                                    Some(stamp),
                                )
                                .await;
                                return;
                            }
                        }
                    } else {
                        None
                    };

                    ticket.set(DrainPhase::Running, Some(turn_seq));
                    let prompt = match channel_id
                        .as_deref()
                        .and_then(|room| audience.instruction(room, role, pin_language))
                    {
                        Some(instruction) => format!("{instruction}\n{prompt}"),
                        None => prompt,
                    };
                    let native_room_resume = channel_id
                        .as_deref()
                        .filter(|_| turns_on_handle == 0 && has_native_primer);
                    let effective_prompt = if let Some(room) = native_room_resume {
                        let guidance =
                            mgr.resumed_room_guidance(pin_language, &session_id, room, role);
                        format!("{guidance}\n\n{prompt}")
                    } else if turns_on_handle == 0 && !has_native_primer {
                        if let Some(ref ch_id) = channel_id {
                            match mgr.build_room_primer(
                                pin_language,
                                &session_id,
                                ch_id,
                                handle.as_deref(),
                                role,
                                spawn_env.system_prompt.as_deref(),
                            ) {
                                Some(primer) => format!("{primer}\n\n{prompt}"),
                                None => prompt,
                            }
                        } else if let Some(ref sp) = spawn_env.system_prompt {
                            format!("[instructions]\n{sp}\n\n{prompt}")
                        } else {
                            prompt
                        }
                    } else {
                        prompt
                    };
                    // A native handle may contain another guest's instructions even
                    // without a room, a prior Cant turn, or a projected seed.
                    let refresh_guest = turns_on_handle == 0
                        && matches!(
                            syntax,
                            PromptSyntax::Janet
                                | PromptSyntax::PsychoScript
                                | PromptSyntax::Lua
                                | PromptSyntax::Native
                        );
                    let effective_prompt = if refresh_guest && channel_id.is_none() {
                        format!("{}\n\n{effective_prompt}", pin_language.repl_guidance())
                    } else {
                        effective_prompt
                    };
                    let effective_prompt = if syntax == PromptSyntax::Native
                        && turns_on_handle == 0
                        && role == AgentRole::Steward
                    {
                        format!("Use `cant_sessions` for peers and `cant_workspaces` for pooled slots.\n\n{effective_prompt}")
                    } else {
                        effective_prompt
                    };
                    // Stored projections may include another guest's recovery syntax.
                    // Correct it after the history, outside the immutable seed and its budget.
                    let effective_prompt = match context {
                        Some(seed) => format!(
                            "{seed}\n\n[context recovery · {}] {}{}\n\n{effective_prompt}",
                            pin_language.name, guest_switch.map(|n| format!("{n}\n")).unwrap_or_default(), pin_language.recovery_guidance(),
                        ),
                        None if refresh_guest && native_resume => format!(
                            "[workbench-resume]\n{}\n{effective_prompt}",
                            pin_language.recovery_guidance(),
                        ),
                        None if native_room_resume.is_some() => format!(
                            "[workbench-resume]\nCurrent `repl` syntax ({}) supersedes earlier REPL instructions. Do not replay prior calls.\n{effective_prompt}",
                            pin_language.program_format,
                        ),
                        None => effective_prompt,
                    };

                    // Even the first prompt can follow an attach/change after spawn.
                    // Keep launch metadata before any corrections to that snapshot.
                    let pending_skills = mgr
                        .live_advertised_skills(&session_id, &cwd_path, pin_language)
                        .await;
                    let effective_prompt = match pending_skills
                        .as_ref()
                        .and_then(|now| now.updates_since(&advertised_skills, syntax))
                    {
                        Some(delta) => format!("{delta}\n\n{effective_prompt}"),
                        None => effective_prompt,
                    };
                    let effective_prompt = match skill_context.as_deref() {
                        Some(ctx) => format!("{ctx}\n\n{effective_prompt}"),
                        None => effective_prompt,
                    };

                    let reply_channel = channel_id
                        .as_deref()
                        .filter(|_| audience == TurnAudience::Room);
                    let mut progress = String::new();
                    let mut reply_position = None;
                    let mut timing = TurnTimingTracker::new(Instant::now());
                    let mut turn_outcome: Option<(String, String, Option<String>)> = None;
                    let mut exact_usage_this_turn = None;
                    let mut harness_compacted_this_turn = false;
                    let reply_turn = reply_channel
                        .zip(source_seq)
                        .and_then(|(room, seq)| mgr.reply_routes.activate(&session_id, room, seq));
                    let mut turn_token_usage = crate::usage_log::TurnTokenUsage::default();
                    let turn_res = proc
                        .run_turn(
                            &session_id,
                            handle.as_deref(),
                            turn_seq,
                            &effective_prompt,
                            &mut perm_reply_rx,
                            &mut cancel_rx,
                            &stop,
                            |ev| match ev {
                                SessionEvent::Delta(text) => {
                                    timing.on_delta(Instant::now());
                                    // A room client treats every delta as a chat bubble, even
                                    // without a reply position. Keep unbound driver streams intact.
                                    if direct
                                        || stop.is_cancelled()
                                        || (channel_id.is_some() && reply_channel.is_none())
                                    {
                                        return;
                                    }
                                    if reply_position.is_none() && !text.is_empty() {
                                        reply_position = reply_channel.and_then(|room| {
                                            mgr.comms.start_reply(&session_id, room)
                                        });
                                    }
                                    mgr.emit(
                                        &session_id,
                                        DaemonEvent::SessionDelta {
                                            session_id: session_id.clone(),
                                            reply_position,
                                            text: redact(text),
                                        },
                                    );
                                }
                                SessionEvent::DiscardPartial => reply_position = None,
                                SessionEvent::Progress(text) => {
                                    let text = redact(text);
                                    if !progress.is_empty() {
                                        progress.push_str("\n\n");
                                    }
                                    progress.push_str(&text);
                                    mgr.publish_progress(
                                        &session_id,
                                        stamp,
                                        text,
                                        reply_position.take(),
                                    );
                                }
                                SessionEvent::Activity {
                                    is_error,
                                    summary,
                                    active,
                                    call_id,
                                    tool_name,
                                    code,
                                    language,
                                    output,
                                } => {
                                    let (summary, code, output) =
                                        (redact(summary), code.map(redact), output.map(redact));
                                    timing.on_activity(
                                        Instant::now(),
                                        call_id.as_deref(),
                                        tool_name.as_deref(),
                                        active,
                                        is_error,
                                    );
                                    let is_thought = is_thought_activity(
                                        call_id.as_deref(),
                                        tool_name.as_deref(),
                                    );
                                    let is_clear_sentinel = !active
                                        && call_id.is_none()
                                        && tool_name.is_none()
                                        && summary.is_empty()
                                        && output.is_none();
                                    let should_persist = if is_clear_sentinel {
                                        false
                                    } else if is_thought {
                                        !active
                                    } else {
                                        !active || output.is_some()
                                    };
                                    let language = if code.is_some()
                                        && tool_name.as_deref().is_some_and(|name| {
                                            matches!(name, "repl" | "cant_repl" | "cant/repl")
                                                || name.starts_with("repl ")
                                        })
                                        && language
                                            .as_deref()
                                            .is_none_or(|id| id == pin_language.id)
                                    {
                                        Some(pin_language.program_format.into())
                                    } else {
                                        language.and_then(activity_language)
                                    };
                                    if should_persist {
                                        mgr.persist_activity(
                                            &session_id,
                                            turn_seq,
                                            stamp,
                                            call_id.clone(),
                                            tool_name.clone().unwrap_or_else(|| "tool".into()),
                                            summary.clone(),
                                            code.clone(),
                                            language.clone(),
                                            output.clone(),
                                        );
                                    }
                                    mgr.emit(
                                        &session_id,
                                        DaemonEvent::SessionActivity {
                                            session_id: session_id.clone(),
                                            summary,
                                            active,
                                            call_id,
                                            tool_name,
                                            code,
                                            language,
                                            output,
                                            display: None,
                                        },
                                    );
                                }
                                SessionEvent::PermissionRequested { rpc_id, request } => {
                                    mgr.register_permission(
                                        &session_id,
                                        Some(stamp),
                                        rpc_id,
                                        request,
                                    );
                                }
                                SessionEvent::ObservedModel(model) => {
                                    active_observed_model = Some(model);
                                    peak_tracker.reset();
                                    exact_usage_this_turn = None;
                                    harness_compacted_this_turn = false;
                                    mgr.with_active_turn(&session_id, stamp, |entry| {
                                        mgr.publish_usage(entry, None, None);
                                    });
                                }
                                SessionEvent::ContextUsage(mut usage) => {
                                    if is_manual_compact_turn {
                                        usage = None;
                                    }
                                    if let Some(u) = usage.as_mut().filter(|u| u.model.is_none()) {
                                        u.model.clone_from(&active_observed_model);
                                    }
                                    let action = match usage.as_ref() {
                                        Some(u) if u.source == ContextUsageSource::Exact => {
                                            peak_tracker.on_exact_sample(
                                                u.used_tokens,
                                                u.context_window.get(),
                                                u.model.as_deref(),
                                                is_manual_compact_turn,
                                            )
                                        }
                                        Some(u) => {
                                            peak_tracker
                                                .on_estimated_window(u.context_window.get());
                                            compaction::PeakSampleAction::None
                                        }
                                        None => {
                                            peak_tracker.clear_peak();
                                            compaction::PeakSampleAction::None
                                        }
                                    };
                                    mgr.with_active_turn(&session_id, stamp, |entry| {
                                        harness_compacted_this_turn |= mgr.apply_peak_action(
                                            current_driver.name(),
                                            &driver_version,
                                            action,
                                        );
                                        if let Some(u) = usage.as_mut() {
                                            mgr.enrich_context_usage(
                                                u,
                                                current_driver.name(),
                                                &driver_version,
                                                &driver_compaction_config,
                                            );
                                        }
                                        exact_usage_this_turn = usage
                                            .as_ref()
                                            .filter(|u| u.source == ContextUsageSource::Exact)
                                            .map(|u| (u.used_tokens, u.effective_window().get()));
                                        mgr.publish_usage(
                                            entry,
                                            usage,
                                            exact_usage_this_turn.and(origin.as_ref()),
                                        );
                                    });
                                }
                                SessionEvent::HarnessAutoCompacted => {
                                    if let Some((model, context_window, ceiling_tokens)) =
                                        peak_tracker
                                            .on_harness_auto_compacted(is_manual_compact_turn)
                                    {
                                        mgr.with_active_turn(&session_id, stamp, |_| {
                                            mgr.record_observed_ceiling(
                                                current_driver.name(),
                                                &driver_version,
                                                &model,
                                                context_window,
                                                ceiling_tokens,
                                                true,
                                            );
                                            harness_compacted_this_turn = true;
                                        });
                                    }
                                }
                                SessionEvent::TurnTokenUsage(usage) => {
                                    turn_token_usage.saturating_add_assign(usage);
                                }
                                SessionEvent::TurnComplete {
                                    assistant_text,
                                    stop_reason,
                                    error,
                                } => {
                                    turn_outcome = Some((
                                        redact(assistant_text),
                                        stop_reason,
                                        error.map(redact),
                                    ));
                                }
                            },
                        )
                        .await;

                    let tool_errors = timing.tool_errors;
                    let metrics = timing.finish(Instant::now(), turn_seq, pending_init_ms.take());
                    // Snapshot the billing identity of this attempt, not a replacement
                    // session/model after handoff. The entry may already be gone.
                    handle_turn = handle_turn.saturating_add(1);
                    let billed = mgr
                        .store
                        .as_ref()
                        .and_then(|store| store.data_dir())
                        .filter(|_| turn_token_usage.has_activity())
                        .and_then(|dir| {
                            let channel_name = channel_id
                                .as_deref()
                                .and_then(|id| mgr.usage_channel_name(id));
                            crate::usage_log::pending_session_usage(
                                Some(dir),
                                crate::usage_log::SessionUsageRecord {
                                    session_id: &session_id,
                                    turn_seq,
                                    role,
                                    driver: current_driver.name(),
                                    model: active_observed_model
                                        .as_deref()
                                        .filter(|m| !m.trim().is_empty())
                                        .or(summary.model.as_deref())
                                        .unwrap_or_default(),
                                    language: pin_language.id,
                                    channel_id: channel_id.as_deref(),
                                    channel_name: channel_name.as_deref(),
                                    usage: turn_token_usage,
                                    handle_turn: Some(handle_turn),
                                    rotated: None,
                                    context_tokens: exact_usage_this_turn.map(|(used, _)| used),
                                    context_percent: exact_usage_this_turn.map(|(used, window)| {
                                        (u128::from(used) * 10_000 / u128::from(window)) as f64
                                            / 100.0
                                    }),
                                    tool_calls: Some(metrics.tool_calls),
                                    tool_errors: Some(tool_errors),
                                    turn_ms: Some(metrics.turn_total_ms),
                                    tool_ms: Some(metrics.tool_exec_ms),
                                },
                            )
                        });

                    ticket.set(DrainPhase::Finalizing, Some(turn_seq));
                    drop(reply_turn);
                    mgr.clear_pending_permissions(&session_id, stamp);

                    let renew = matches!(&proc, InteractiveBackend::Pi(pi) if pi.retired);
                    match turn_res {
                        Ok(()) => {
                            let (text, stop_reason, error) = turn_outcome.unwrap_or_default();
                            let cancelled = renew
                                || stop.is_cancelled()
                                || stop_reason.eq_ignore_ascii_case("cancelled");
                            let quota = !cancelled
                                && crate::quota::is_quota_exhausted(error.as_deref(), &text);
                            let mut quota_note: Option<String> = None;

                            if quota && !failover_attempted && !recovery {
                                let code = if error.as_deref().is_some_and(|e| e.contains("429")) {
                                    " (429)"
                                } else {
                                    ""
                                };
                                match mgr.resolve_quota_failover(
                                    &session_id,
                                    current_driver,
                                    active_observed_model.as_deref(),
                                ) {
                                    Ok(Some((target_driver, target_model))) => {
                                        if mgr
                                            .finalize_turn_for_failover(
                                                &session_id,
                                                stamp,
                                                Some(metrics.clone()),
                                            )
                                            .is_err()
                                        {
                                            let _ = proc.shutdown().await;
                                            drop(push_guard);
                                            mgr.finish_runtime(
                                                &session_id,
                                                runtime_gen,
                                                RuntimeEnd::Uncommitted(stamp),
                                            );
                                            return;
                                        }
                                        let retry_cmd = SessionCommand::Prompt {
                                            source_seq,
                                            prompt: original_prompt,
                                            audience,
                                            failover_retry: Some(FailoverRetry {
                                                turn_seq: stamp.seq,
                                                origin: stamp.origin,
                                                before: stamp.before,
                                            }),
                                        };
                                        if target_driver == current_driver
                                            && !mgr.cwd_diverged(&session_id, &cwd_path)
                                        {
                                            if let InteractiveBackend::Agy(agy) = &mut proc {
                                                match agy.set_model(&target_model, &stop).await {
                                                    Ok(outcome) => {
                                                        let policy = mgr.context_config_policy();
                                                        let prev_model = {
                                                            let mut inner =
                                                                mgr.inner.lock().unwrap();
                                                            let Some(entry) = inner
                                                                .sessions
                                                                .get_mut(&session_id)
                                                                .filter(|e| {
                                                                    e.runtime.generation
                                                                        == runtime_gen
                                                                        && e.runtime.active()
                                                                        && !stop.is_cancelled()
                                                                })
                                                            else {
                                                                break;
                                                            };
                                                            let prev_model = active_observed_model
                                                                .clone()
                                                                .or_else(|| {
                                                                    entry.summary.model.clone()
                                                                });
                                                            if active_observed_model.as_ref()
                                                                != Some(&outcome.model)
                                                            {
                                                                entry.summary.context_usage = None;
                                                            }
                                                            entry.sample_origin = None;
                                                            peak_tracker.reset();
                                                            active_observed_model =
                                                                Some(outcome.model.clone());
                                                            entry.summary.model =
                                                                Some(outcome.model.clone());
                                                            if !outcome.available_models.is_empty()
                                                            {
                                                                entry.summary.available_models =
                                                                    outcome.available_models;
                                                            }
                                                            entry.runtime.auto_paused = false;
                                                            entry.summary.last_error = None;
                                                            Self::enrich_summary_with(
                                                                &policy,
                                                                &mut entry.summary,
                                                                entry.imported_through.is_some(),
                                                            );
                                                            entry.persist(mgr.store.as_deref());
                                                            mgr.publish_summary(entry);
                                                            prev_model
                                                        };
                                                        mgr.emit_failover_activity(
                                                            &session_id,
                                                            turn_seq,
                                                            current_driver.name(),
                                                            prev_model.as_deref(),
                                                            target_driver.name(),
                                                            active_observed_model
                                                                .as_deref()
                                                                .unwrap_or(&target_model),
                                                        );
                                                        if turns_on_handle == 0 {
                                                            pending_failover_seed =
                                                                consumed_checkpoint_seed;
                                                        } else {
                                                            turns_on_handle =
                                                                turns_on_handle.saturating_add(1);
                                                        }
                                                        immediate_cmd = Some(
                                                            mgr.admitted(&session_id, retry_cmd),
                                                        );
                                                        continue;
                                                    }
                                                    Err(SetModelError::Rejected(err)) => {
                                                        if stop.is_cancelled() {
                                                            break;
                                                        }
                                                        let msg = format!(
                                                            "{}{code}; auto-failover to {}/{} failed: {}",
                                                            coordination::QUOTA_PAUSE,
                                                            target_driver.name(),
                                                            target_model,
                                                            redact(err)
                                                        );
                                                        mgr.pause_with_quota_error(
                                                            &session_id,
                                                            runtime_gen,
                                                            SessionStatus::Idle,
                                                            msg,
                                                            Some(stamp),
                                                            Some(metrics),
                                                        );
                                                        if let Some(pending) = mgr
                                                            .take_pending_cwd_rotation(&session_id)
                                                        {
                                                            match Self::perform_deferred_rotation(
                                                                mgr,
                                                                &session_id,
                                                                runtime_gen,
                                                                pending,
                                                                RotationReason::Manual,
                                                                billed,
                                                                proc,
                                                                push_guard,
                                                                &stop,
                                                                ticket,
                                                                &mut cmd_rx,
                                                            )
                                                            .await
                                                            {
                                                                Ok(()) => return,
                                                                Err(err_box) => {
                                                                    let (kept_proc, kept_push, err) =
                                                                        *err_box;
                                                                    eprintln!(
                                                                        "cant cwd rotation failed after quota failover reject for {session_id}: {err}"
                                                                    );
                                                                    proc = kept_proc;
                                                                    push_guard = kept_push;
                                                                }
                                                            }
                                                        }
                                                        continue;
                                                    }
                                                    Err(SetModelError::Transport(err)) => {
                                                        let msg = format!(
                                                            "{}{code}; auto-failover to {}/{} failed: {}",
                                                            coordination::QUOTA_PAUSE,
                                                            target_driver.name(),
                                                            target_model,
                                                            redact(err)
                                                        );
                                                        if !stop.is_cancelled() {
                                                            mgr.pause_with_quota_error(
                                                                &session_id,
                                                                runtime_gen,
                                                                SessionStatus::Error,
                                                                msg.clone(),
                                                                Some(stamp),
                                                                None,
                                                            );
                                                        }
                                                        exit.fail(
                                                            proc, push_guard, &stop, msg, None,
                                                        )
                                                        .await;
                                                        return;
                                                    }
                                                }
                                            }
                                        }
                                        Self::perform_quota_failover_handoff(
                                            mgr,
                                            &session_id,
                                            runtime_gen,
                                            stamp,
                                            current_driver,
                                            target_driver,
                                            target_model,
                                            code,
                                            consumed_checkpoint_seed.is_some(),
                                            retry_cmd,
                                            proc,
                                            push_guard,
                                            &stop,
                                            ticket,
                                            &mut cmd_rx,
                                        )
                                        .await;
                                        return;
                                    }
                                    Ok(None) => {}
                                    Err(err) => {
                                        quota_note =
                                            Some(format!("auto-failover unavailable: {err}"));
                                    }
                                }
                            } else if quota && failover_attempted {
                                let backup_model = active_observed_model
                                    .clone()
                                    .or_else(|| {
                                        mgr.inner
                                            .lock()
                                            .unwrap()
                                            .sessions
                                            .get(&session_id)
                                            .and_then(|e| e.summary.model.clone())
                                    })
                                    .unwrap_or_else(|| "default".into());
                                quota_note = Some(format!(
                                    "backup {}/{} also exhausted quota",
                                    current_driver.name(),
                                    backup_model
                                ));
                            }

                            // Interrupted, failed, direct and incomplete turns are
                            // never delegated, even if the driver supplied usage.
                            let succeeded = !cancelled
                                && !quota
                                && error.is_none()
                                && matches!(
                                    stop_reason.as_str(),
                                    "end_turn" | "completed" | "stop"
                                );
                            let policy_room =
                                channel_id.as_deref().filter(|_| !direct && succeeded);
                            let end = TurnEnd::Complete {
                                renew,
                                metrics,
                                progress,
                                text,
                                error,
                            };
                            let committed = mgr.finalize_turn_with_note(
                                &session_id,
                                stamp,
                                end,
                                quota_note.as_deref(),
                                |text, recipients| {
                                    reply_channel.map_or_else(Vec::new, |room| {
                                        mgr.comms
                                            .send_message_with_position(
                                                &session_id,
                                                &cwd_path,
                                                room,
                                                text.to_owned(),
                                                reply_position,
                                                recipients,
                                            )
                                            .map(|sent| sent.deliveries)
                                            .unwrap_or_default()
                                    })
                                },
                            );
                            if committed.is_err() {
                                let _ = proc.shutdown().await;
                                drop(push_guard);
                                mgr.finish_runtime(
                                    &session_id,
                                    runtime_gen,
                                    RuntimeEnd::Uncommitted(stamp),
                                );
                                return;
                            }
                            // Leave both snapshots untouched on failure, cancellation, or
                            // quota retry so the next prompt gets the same pending changes.
                            if succeeded {
                                skill_context = None;
                                if let Some(current) = pending_skills {
                                    advertised_skills = current;
                                }
                            }
                            if mgr.is_recovering(&session_id) {
                                break;
                            }
                            turns_on_handle = turns_on_handle.saturating_add(1);
                            if !renew && mgr.coordination_paused(&session_id) {
                                if let Some(pending) = mgr.take_pending_cwd_rotation(&session_id) {
                                    match Self::perform_deferred_rotation(
                                        mgr,
                                        &session_id,
                                        runtime_gen,
                                        pending,
                                        RotationReason::Manual,
                                        billed,
                                        proc,
                                        push_guard,
                                        &stop,
                                        ticket,
                                        &mut cmd_rx,
                                    )
                                    .await
                                    {
                                        Ok(()) => return,
                                        Err(err_box) => {
                                            let (kept_proc, kept_push, err) = *err_box;
                                            eprintln!(
                                                "cant cwd rotation failed after quota pause for {session_id}: {err}"
                                            );
                                            proc = kept_proc;
                                            push_guard = kept_push;
                                            continue;
                                        }
                                    }
                                }
                                continue;
                            }
                            let manual_cp = mgr.take_pending_rotation(&session_id);
                            let is_manual_rotation = manual_cp.is_some();
                            let rotation = if manual_cp.is_some() {
                                manual_cp
                            } else if !renew && !mgr.is_strict_import(&session_id) {
                                let min_turns =
                                    if started_from_checkpoint || seed_delivered_this_handle {
                                        2
                                    } else {
                                        1
                                    };
                                if turns_on_handle >= min_turns && mgr.store.is_some() {
                                    if let Some(threshold) =
                                        mgr.effective_rotate_percent(current_driver.name())
                                    {
                                        if harness_compacted_this_turn
                                            || mgr
                                                .rotate_on_usage(
                                                    &session_id,
                                                    policy_room,
                                                    current_driver.name(),
                                                    threshold,
                                                    exact_usage_this_turn,
                                                    &stop,
                                                )
                                                .await
                                        {
                                            #[cfg(test)]
                                            {
                                                let delay = mgr
                                                    .auto_checkpoint_delay_ms
                                                    .load(Ordering::SeqCst);
                                                if delay > 0 {
                                                    tokio::time::sleep(
                                                        std::time::Duration::from_millis(delay),
                                                    )
                                                    .await;
                                                }
                                            }
                                            match mgr
                                                .materialize_auto_checkpoint_async(
                                                    &session_id,
                                                    channel_id.as_deref(),
                                                    runtime_gen,
                                                    &stop,
                                                )
                                                .await
                                            {
                                                Ok(Some(cp)) => {
                                                    Some(PendingRotation::context(cp.id))
                                                }
                                                Ok(None) => None,
                                                Err(e) => {
                                                    eprintln!(
                                                        "cant auto-checkpoint error for {session_id}: {e}"
                                                    );
                                                    None
                                                }
                                            }
                                        } else {
                                            None
                                        }
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                }
                            } else {
                                None
                            };
                            let mut ticket = ticket;
                            if let Some(rotation) = rotation {
                                match Self::perform_deferred_rotation(
                                    mgr,
                                    &session_id,
                                    runtime_gen,
                                    rotation,
                                    if is_manual_rotation {
                                        RotationReason::Manual
                                    } else if harness_compacted_this_turn {
                                        RotationReason::Compacted
                                    } else {
                                        RotationReason::Usage
                                    },
                                    billed,
                                    proc,
                                    push_guard,
                                    &stop,
                                    ticket,
                                    &mut cmd_rx,
                                )
                                .await
                                {
                                    Ok(()) => return,
                                    Err(err_box) => {
                                        let (kept_proc, kept_push, err) = *err_box;
                                        eprintln!(
                                            "cant deferred rotation failed for {session_id}: {err}"
                                        );
                                        proc = kept_proc;
                                        push_guard = kept_push;
                                        ticket =
                                            mgr.drain.ticket(&session_id, DrainPhase::Finalizing);
                                    }
                                }
                            }
                            if renew {
                                let _ = proc.shutdown().await;
                                drop(push_guard);
                                exit.renew_pi(&stop, ticket, &mut cmd_rx);
                                return;
                            }
                        }
                        Err(err) => {
                            if !renew
                                && !stop.is_cancelled()
                                && !failover_attempted
                                && !recovery
                                && crate::quota::is_quota_exhausted(Some(&err), "")
                            {
                                if let Ok(Some((target_driver, target_model))) = mgr
                                    .resolve_quota_failover(
                                        &session_id,
                                        current_driver,
                                        active_observed_model.as_deref(),
                                    )
                                {
                                    if mgr
                                        .finalize_turn_for_failover(&session_id, stamp, None)
                                        .is_ok()
                                    {
                                        let code = if err.contains("429") { " (429)" } else { "" };
                                        let retry_cmd = SessionCommand::Prompt {
                                            source_seq,
                                            prompt: original_prompt,
                                            audience,
                                            failover_retry: Some(FailoverRetry {
                                                turn_seq: stamp.seq,
                                                origin: stamp.origin,
                                                before: stamp.before,
                                            }),
                                        };
                                        Self::perform_quota_failover_handoff(
                                            mgr,
                                            &session_id,
                                            runtime_gen,
                                            stamp,
                                            current_driver,
                                            target_driver,
                                            target_model,
                                            code,
                                            consumed_checkpoint_seed.is_some(),
                                            retry_cmd,
                                            proc,
                                            push_guard,
                                            &stop,
                                            ticket,
                                            &mut cmd_rx,
                                        )
                                        .await;
                                        return;
                                    }
                                }
                            }
                            exit.fail(proc, push_guard, &stop, err, Some(stamp)).await;
                            return;
                        }
                    }
                }
                SessionCommand::Rotate { checkpoint_id } => {
                    if mgr.coordination_paused(&session_id) {
                        continue;
                    }
                    match Self::perform_deferred_rotation(
                        mgr,
                        &session_id,
                        runtime_gen,
                        PendingRotation::context(checkpoint_id),
                        RotationReason::Manual,
                        None,
                        proc,
                        push_guard,
                        &stop,
                        ticket,
                        &mut cmd_rx,
                    )
                    .await
                    {
                        Ok(()) => return,
                        Err(err_box) => {
                            let (kept_proc, kept_push, err) = *err_box;
                            eprintln!("cant idle rotation failed for {session_id}: {err}");
                            proc = kept_proc;
                            push_guard = kept_push;
                        }
                    }
                }
                SessionCommand::SetCwd { cwd, reply } => {
                    ticket.set(DrainPhase::Running, None);
                    match Self::perform_live_set_cwd(
                        mgr,
                        &session_id,
                        runtime_gen,
                        cwd,
                        proc,
                        push_guard,
                        &stop,
                        ticket,
                        &mut cmd_rx,
                    )
                    .await
                    {
                        LiveSetCwdOutcome::Detached(result) => {
                            let _ = reply.send(*result);
                            return;
                        }
                        LiveSetCwdOutcome::Kept(kept) => {
                            let KeptLiveSetCwd {
                                proc: kept_proc,
                                push_guard: kept_push,
                                result,
                            } = *kept;
                            proc = kept_proc;
                            push_guard = kept_push;
                            let _ = reply.send(result);
                        }
                    }
                }
                SessionCommand::SetModel {
                    driver: requested_driver,
                    model,
                    reply,
                } => {
                    ticket.set(DrainPhase::Running, None);
                    let switched_driver = requested_driver.filter(|d| *d != current_driver);
                    if let (InteractiveBackend::Agy(agy), None) = (&mut proc, switched_driver) {
                        match agy.set_model(&model, &stop).await {
                            Ok(outcome) => {
                                let policy = mgr.context_config_policy();
                                let summary = {
                                    let mut inner = mgr.inner.lock().unwrap();
                                    let Some(entry) = inner.sessions.get_mut(&session_id) else {
                                        let _ = reply
                                            .send(Err(format!("Unknown session '{session_id}'.")));
                                        continue;
                                    };
                                    if entry.runtime.generation != runtime_gen
                                        || !entry.runtime.active()
                                    {
                                        let _ = reply.send(Err("Session no longer active".into()));
                                        continue;
                                    }
                                    if active_observed_model.as_ref() != Some(&outcome.model) {
                                        entry.summary.context_usage = None;
                                    }
                                    entry.sample_origin = None;
                                    peak_tracker.reset();
                                    active_observed_model = Some(outcome.model.clone());
                                    entry.summary.model = Some(outcome.model);
                                    if !outcome.available_models.is_empty() {
                                        entry.summary.available_models = outcome.available_models;
                                    }
                                    entry.runtime.auto_paused = false;
                                    entry.summary.last_error = None;
                                    Self::enrich_summary_with(
                                        &policy,
                                        &mut entry.summary,
                                        entry.imported_through.is_some(),
                                    );
                                    entry.persist(mgr.store.as_deref());
                                    mgr.publish_summary(entry);
                                    mgr.comms.coordination_ready.notify_one();
                                    entry.summary.clone()
                                };
                                let _ = reply.send(Ok((summary, ModelSwitchMode::InPlace)));
                            }
                            Err(SetModelError::Rejected(err)) => {
                                let _ = reply.send(Err(err));
                            }
                            Err(SetModelError::Transport(err)) => {
                                let enriched = exit.fail(proc, push_guard, &stop, err, None).await;
                                let _ = reply.send(Err(enriched));
                                return;
                            }
                        }
                    } else {
                        let switch_mode = if switched_driver.is_some() {
                            ModelSwitchMode::Handoff
                        } else {
                            ModelSwitchMode::Resumed
                        };
                        let result = exit
                            .restart(
                                RestartReason::SetModel {
                                    driver: switched_driver,
                                    model,
                                },
                                proc,
                                push_guard,
                                &stop,
                                ticket,
                                &mut cmd_rx,
                            )
                            .await;
                        let _ = reply.send(result.map(|summary| (summary, switch_mode)));
                        return;
                    }
                }
                SessionCommand::Bounce { guard, reply } => {
                    ticket.set(DrainPhase::Running, None);
                    if let Err(err) = guard.check(mgr, &session_id, &ticket).await {
                        let _ = reply.send(Err(err));
                        continue;
                    }
                    let result = exit
                        .restart(
                            RestartReason::Bounce,
                            proc,
                            push_guard,
                            &stop,
                            ticket,
                            &mut cmd_rx,
                        )
                        .await;
                    let _ = reply.send(result.map(|_| ()));
                    return;
                }
            }
        }

        let _ = proc.shutdown().await;
        drop(push_guard);
        mgr.finish_runtime(&session_id, runtime_gen, RuntimeEnd::Stopped);
    }
}

/// Tracks wall-clock phase timings for a single interactive agent turn.
/// Uses active-interval union for `tool_exec_ms` so overlapping tool calls are never double-counted.
pub(super) struct TurnTimingTracker {
    started_at: Instant,
    ttft_ms: Option<u64>,
    first_text_ms: Option<u64>,
    tool_calls: u32,
    pub(super) tool_errors: u32,
    active_tools: HashSet<String>,
    tool_span_started: Option<Instant>,
    tool_exec_ms: u64,
    next_anon_tool: u64,
}

pub(super) fn observed_model_matches_configured(configured: &str, observed: &str) -> bool {
    let cfg = configured.trim().split(':').next().unwrap_or("").trim();
    let obs = observed.trim().split(':').next().unwrap_or("").trim();
    if cfg.is_empty() || obs.is_empty() {
        return true;
    }
    model_matches_strict(cfg, obs)
}

/// Strict non-empty normalized model equality for quota self-switch guards:
/// ASCII case-insensitive, strips optional `:thinking` suffix, and matches a
/// bare model name against `provider/model` (e.g. `gpt-6.3-astra` == `openai-codex/gpt-6.3-astra`).
pub(super) fn model_matches_strict(a: &str, b: &str) -> bool {
    let a = a.trim().split(':').next().unwrap_or("").trim();
    let b = b.trim().split(':').next().unwrap_or("").trim();
    if a.is_empty() || b.is_empty() {
        return false;
    }
    if a.eq_ignore_ascii_case(b) {
        return true;
    }
    match (a.split_once('/'), b.split_once('/')) {
        (Some((ap, am)), Some((bp, bm))) => {
            ap.eq_ignore_ascii_case(bp) && am.eq_ignore_ascii_case(bm)
        }
        (None, Some((_, bm))) => a.eq_ignore_ascii_case(bm),
        (Some((_, am)), None) => am.eq_ignore_ascii_case(b),
        (None, None) => false,
    }
}

impl TurnTimingTracker {
    pub(super) fn new(started_at: Instant) -> Self {
        Self {
            started_at,
            ttft_ms: None,
            first_text_ms: None,
            tool_calls: 0,
            tool_errors: 0,
            active_tools: HashSet::new(),
            tool_span_started: None,
            tool_exec_ms: 0,
            next_anon_tool: 0,
        }
    }

    pub(super) fn elapsed_ms(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.started_at).as_millis() as u64
    }

    pub(super) fn on_delta(&mut self, now: Instant) {
        let ms = self.elapsed_ms(now);
        if self.ttft_ms.is_none() {
            self.ttft_ms = Some(ms);
        }
        if self.first_text_ms.is_none() {
            self.first_text_ms = Some(ms);
        }
    }

    pub(super) fn on_activity(
        &mut self,
        now: Instant,
        call_id: Option<&str>,
        tool_name: Option<&str>,
        active: bool,
        is_error: bool,
    ) {
        if is_thought_activity(call_id, tool_name)
            || call_id == Some("plan")
            || tool_name == Some("plan")
        {
            return;
        }
        if active {
            if tool_name.is_none() && call_id.is_none() {
                return;
            }
            if self.ttft_ms.is_none() {
                self.ttft_ms = Some(self.elapsed_ms(now));
            }
            let key = match call_id {
                Some(id) if !id.is_empty() => id.to_string(),
                _ => {
                    self.next_anon_tool += 1;
                    format!("anon-{}", self.next_anon_tool)
                }
            };
            if self.active_tools.insert(key) {
                self.tool_calls += 1;
                if self.active_tools.len() == 1 {
                    self.tool_span_started = Some(now);
                }
            }
        } else {
            if let Some(id) = call_id.filter(|id| !id.is_empty()) {
                if self.active_tools.remove(id) && is_error {
                    self.tool_errors += 1;
                }
            } else {
                if is_error {
                    self.tool_errors += 1;
                }
                self.active_tools.clear();
            }
            if self.active_tools.is_empty() {
                if let Some(span_start) = self.tool_span_started.take() {
                    self.tool_exec_ms = self.tool_exec_ms.saturating_add(
                        now.saturating_duration_since(span_start).as_millis() as u64,
                    );
                }
            }
        }
    }

    pub(super) fn finish(
        mut self,
        now: Instant,
        turn_seq: u64,
        init_ms: Option<u64>,
    ) -> TurnMetrics {
        if let Some(span_start) = self.tool_span_started.take() {
            self.tool_exec_ms = self
                .tool_exec_ms
                .saturating_add(now.saturating_duration_since(span_start).as_millis() as u64);
        }
        let turn_total_ms = self.elapsed_ms(now);
        TurnMetrics {
            turn_seq,
            init_ms,
            ttft_ms: self.ttft_ms,
            first_text_ms: self.first_text_ms,
            tool_calls: self.tool_calls,
            tool_exec_ms: self.tool_exec_ms.min(turn_total_ms),
            turn_total_ms,
        }
    }
}
