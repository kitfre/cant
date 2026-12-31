//! Persistent runner process executor over NDJSON stdio.

use crate::capability::{CallContext, CapabilityError};
use crate::language::{HostCalls, Presentation};
use crate::runner_process::{RunnerCommand, RunnerProcess};
use cant_protocol::runner::{
    BudgetExceeded, CheckpointMode, ChildMessage, ConsoleLevel, HostCallRequest, ModuleSource,
    ParentMessage, RunnerExecution, RunnerReplOp, RunnerUsage, SerializedError,
    DEFAULT_MAX_PROTOCOL_BYTES, RUNNER_PROTOCOL_VERSION,
};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, ChildStdout};
use tokio::task::JoinSet;
use tokio::time::{timeout, timeout_at, Instant};

pub(crate) mod checkpoint;
pub use checkpoint::checkpoint_offers;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(15);
const GUEST_TIMEOUT: Duration = Duration::from_secs(120);
// Leave room for a maximum-duration system/exec, but bound even endless host-call loops.
const WALL_TIMEOUT: Duration = Duration::from_secs(3600 + GUEST_TIMEOUT.as_secs());
const MAX_CONSOLE_BYTES: usize = 64 * 1024;
const MAX_CONSOLE_EVENTS: usize = 512;

#[derive(Debug, Clone)]
pub struct ConsoleEntry {
    pub level: ConsoleLevel,
    pub values: Vec<Value>,
}

#[derive(Debug, Clone)]
pub struct ExecutionOutput {
    pub value: Value,
    pub console: Vec<ConsoleEntry>,
}

#[derive(Debug)]
pub enum ExecutorError {
    /// Guest-level parse/compile/runtime error; persistent REPL workspace survives.
    Guest {
        name: String,
        message: String,
        console: Vec<ConsoleEntry>,
    },
    /// Runner/protocol/timeout failure; persistent REPL workspace is discarded.
    Runtime {
        name: String,
        message: String,
        console: Vec<ConsoleEntry>,
    },
    /// The runner exhausted a lifetime cap and discarded its workspace.
    Budget {
        exceeded: BudgetExceeded,
        console: Vec<ConsoleEntry>,
    },
}

struct RunningChild {
    link: Option<checkpoint::Link>,
    process: RunnerProcess,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    identity: cant_protocol::runner::RunnerIdentity,
    frozen_mounts: Option<Vec<(String, String)>>,
    /// Last usage this process reported; a fresh process has reported none.
    usage: Option<RunnerUsage>,
}

pub(crate) struct Dispatch {
    pub scope: Option<crate::store::checkpoints::ScopeGuard>,
    pub ctx: CallContext,
    // Includes withheld winners. Exact tool lookup must not silently fall
    // through to a different path, even one reserved for a builtin.
    pub exact_tools: std::collections::HashSet<String>,
}

pub(crate) struct PreparedRun {
    run_id: String,
    frame: String,
    monty_eval: bool,
    pub project_modules: bool,
    pub module_warning: Option<&'static str>,
}

pub(crate) enum PrepareError {
    MountsChanged,
    Startup(ExecutorError),
    Frame(String),
}

pub(crate) fn encode_execution(
    run_id: &str,
    execution: RunnerExecution,
    preludes: Vec<cant_protocol::runner::MountedPrelude>,
    checkpoint: CheckpointMode,
    modules: Result<Vec<ModuleSource>, &'static str>,
) -> Result<(String, Option<&'static str>), String> {
    let (modules, warning) = match modules {
        Ok(modules) => (modules, None),
        Err(reason) => (vec![], Some(reason)),
    };
    let mut message = ParentMessage::Execute {
        run_id: run_id.into(),
        program: execution.program,
        inputs: execution.inputs,
        script_bindings: execution.script_bindings,
        bindings: execution.bindings,
        preludes,
        modules,
        checkpoint,
    };
    let encode = |message: &ParentMessage| {
        cant_protocol::runner::encode_frame(message, DEFAULT_MAX_PROTOCOL_BYTES)
    };
    match encode(&message) {
        Ok(frame) => Ok((frame, warning)),
        Err(err) => {
            // Escaping source can push an otherwise legal submission over the wire
            // limit. Omit the whole optional snapshot, never a prefix of it.
            let ParentMessage::Execute { modules, .. } = &mut message else {
                unreachable!()
            };
            if modules.is_empty() {
                return Err(err);
            }
            modules.clear();
            Ok((
                encode(&message)?,
                Some("Project modules omitted: runner frame limit."),
            ))
        }
    }
}

pub struct RunnerExecutor {
    command: RunnerCommand,
    child: Option<RunningChild>,
    next_run_id: u64,
    guest_timeout: Duration,
    wall_timeout: Duration,
    live_memory_mb: Option<u64>,
}

impl RunnerExecutor {
    pub fn new(command: RunnerCommand) -> Self {
        Self {
            command,
            child: None,
            next_run_id: 0,
            guest_timeout: GUEST_TIMEOUT,
            wall_timeout: WALL_TIMEOUT,
            live_memory_mb: None,
        }
    }

    pub(crate) fn with_live_memory_mb(mut self, mb: u64) -> Self {
        self.live_memory_mb = Some(mb);
        self
    }

    pub(crate) fn with_timeouts(mut self, guest: Duration, wall: Duration) -> Self {
        self.guest_timeout = guest;
        self.wall_timeout = wall;
        self
    }

    pub fn is_alive(&self) -> bool {
        self.child.is_some()
    }

    pub fn usage(&self) -> Option<RunnerUsage> {
        self.child.as_ref().and_then(|child| child.usage)
    }

    pub(crate) fn additive_bindings(&self) -> bool {
        self.child
            .as_ref()
            .is_some_and(|child| child.identity.additive_bindings)
    }

    async fn ensure_started(&mut self) -> Result<&mut RunningChild, ExecutorError> {
        if self.child.is_none() {
            let process = self
                .command
                .spawn_with_memory_mb(self.live_memory_mb)
                .map_err(|e| ExecutorError::Runtime {
                    name: "RunnerLaunchError".into(),
                    message: format!("Could not start runner {}: {e}", self.command.executable),
                    console: vec![],
                })?;

            self.child = Some(Self::ready(process, false).await?);
        }
        Ok(self.child.as_mut().unwrap())
    }

    async fn ready(
        mut process: RunnerProcess,
        strict: bool,
    ) -> Result<RunningChild, ExecutorError> {
        let stdin = process
            .child
            .stdin
            .take()
            .ok_or_else(|| ExecutorError::Runtime {
                name: "RunnerLaunchError".into(),
                message: "Runner child stdin unavailable.".into(),
                console: vec![],
            })?;
        let stdout = process
            .child
            .stdout
            .take()
            .ok_or_else(|| ExecutorError::Runtime {
                name: "RunnerLaunchError".into(),
                message: "Runner child stdout unavailable.".into(),
                console: vec![],
            })?;
        // Drain stderr asynchronously so the child never blocks on stderr pipe buffer.
        // In strict (durable) mode, never expose stderr to guests, but forward a bounded
        // raw-byte snippet to daemon stderr (journalctl) so startup/contract failures are visible.
        if let Some(mut stderr) = process.child.stderr.take() {
            tokio::spawn(async move {
                use tokio::io::AsyncReadExt;
                const STRICT_LOG_CAP: usize = 4096;
                if !strict {
                    let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
                    return;
                }
                let mut collected = Vec::new();
                let mut chunk = [0u8; 1024];
                loop {
                    match stderr.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            let rem = STRICT_LOG_CAP.saturating_sub(collected.len());
                            if rem > 0 {
                                collected.extend_from_slice(&chunk[..n.min(rem)]);
                            }
                            if collected.len() >= STRICT_LOG_CAP {
                                let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
                                break;
                            }
                        }
                    }
                }
                if !collected.is_empty() {
                    let text = String::from_utf8_lossy(&collected);
                    for line in text.lines() {
                        let trimmed = line.trim();
                        if !trimmed.is_empty() {
                            eprintln!("[cantd] runner stderr: {trimmed}");
                        }
                    }
                }
            });
        }

        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let read_res = timeout(
            STARTUP_TIMEOUT,
            (&mut reader)
                .take(DEFAULT_MAX_PROTOCOL_BYTES as u64 + 1)
                .read_line(&mut line),
        )
        .await;
        let bytes = match read_res {
            Ok(Ok(n)) if n > 0 => n,
            Ok(Ok(_)) => {
                process.terminate().await;
                return Err(ExecutorError::Runtime {
                    name: "RunnerStartupError".into(),
                    message: "Runner exited before sending ready handshake.".into(),
                    console: vec![],
                });
            }
            Ok(Err(e)) => {
                process.terminate().await;
                return Err(ExecutorError::Runtime {
                    name: "RunnerStartupError".into(),
                    message: format!("Failed reading ready handshake: {e}"),
                    console: vec![],
                });
            }
            Err(_) => {
                process.terminate().await;
                return Err(ExecutorError::Runtime {
                    name: "RunnerStartupError".into(),
                    message: "Timed out waiting for runner ready handshake.".into(),
                    console: vec![],
                });
            }
        };
        if bytes > DEFAULT_MAX_PROTOCOL_BYTES || (strict && !line.ends_with('\n')) {
            process.terminate().await;
            return Err(ExecutorError::Runtime {
                name: "ProtocolError".into(),
                message: "Oversized or incomplete runner ready frame.".into(),
                console: vec![],
            });
        }
        let ready: ChildMessage = match serde_json::from_str(line.trim_end()) {
            Ok(ready) => ready,
            Err(e) => {
                process.terminate().await;
                return Err(ExecutorError::Runtime {
                    name: "ProtocolError".into(),
                    message: format!("Malformed runner ready handshake: {e}"),
                    console: vec![],
                });
            }
        };
        let identity = match ready {
            ChildMessage::Ready {
                protocol_version,
                runner,
            } if protocol_version == RUNNER_PROTOCOL_VERSION => runner,
            ChildMessage::Fatal { error, .. } => {
                process.terminate().await;
                return Err(ExecutorError::Runtime {
                    name: error.name,
                    message: error.message,
                    console: vec![],
                });
            }
            _ => {
                process.terminate().await;
                return Err(ExecutorError::Runtime {
                    name: "ProtocolError".into(),
                    message: "Unexpected message before ready handshake.".into(),
                    console: vec![],
                });
            }
        };

        Ok(RunningChild {
            identity,
            process,
            frozen_mounts: None,
            stdin,
            stdout: reader,
            usage: None,
            link: None,
        })
    }

    pub async fn execute(
        &mut self,
        execution: RunnerExecution,
        ctx: CallContext,
    ) -> Result<ExecutionOutput, ExecutorError> {
        let preludes = ctx
            .sessions
            .preludes
            .snapshot_for(ctx.workspace.language)
            .map_err(|message| ExecutorError::Runtime {
                name: "PreludesUnavailable".into(),
                message,
                console: vec![],
            })?;
        let prepared = self
            .prepare(execution, ctx.workspace.language, preludes)
            .await
            .map_err(|err| match err {
                PrepareError::MountsChanged => ExecutorError::Runtime {
                    name: "CatalogChanged".into(),
                    message: "Mounted preludes changed. Start a fresh runner.".into(),
                    console: vec![],
                },
                PrepareError::Startup(error) => error,
                PrepareError::Frame(message) => ExecutorError::Guest {
                    name: "ReplPreparationError".into(),
                    message,
                    console: vec![],
                },
            })?;
        self.execute_prepared(
            prepared,
            Dispatch {
                ctx,
                scope: None,
                exact_tools: Default::default(),
            },
        )
        .await
    }

    /// Prepare the frame with the negotiated runner features and current
    /// preludes. Nothing has been submitted if this frame doesn't fit.
    pub(crate) async fn prepare(
        &mut self,
        execution: RunnerExecution,
        language: crate::language::Language,
        preludes: Vec<cant_protocol::runner::MountedPrelude>,
    ) -> Result<PreparedRun, PrepareError> {
        self.prepare_with_checkpoint(
            execution,
            language,
            preludes,
            CheckpointMode::Inline,
            async { Ok(vec![]) },
        )
        .await
    }

    pub(crate) async fn prepare_with_checkpoint(
        &mut self,
        mut execution: RunnerExecution,
        language: crate::language::Language,
        preludes: Vec<cant_protocol::runner::MountedPrelude>,
        checkpoint: CheckpointMode,
        modules: impl std::future::Future<Output = Result<Vec<ModuleSource>, &'static str>>,
    ) -> Result<PreparedRun, PrepareError> {
        let run_id = format!("r{}", self.next_run_id + 1);
        let child = self.ensure_started().await.map_err(PrepareError::Startup)?;
        if !child.identity.submission_ids {
            if let Some(RunnerReplOp::Eval { submission_id, .. }) = &mut execution.program.repl {
                *submission_id = None;
            }
        }
        if child.identity.program_format != language.program_format
            || child.identity.program_format != execution.program.format
        {
            return Err(PrepareError::Frame(format!(
                "Runner format '{}' does not match the active {} REPL. Check the runner installation and reset the workspace.",
                child.identity.program_format, language.name
            )));
        }
        // Every guest uses frozen mounts and must see the same ordered snapshot, even when empty.
        let mounts = Some(
            preludes
                .iter()
                .map(|p| (p.name.clone(), p.sha256.clone()))
                .collect(),
        );
        if child.frozen_mounts.is_some() && child.frozen_mounts != mounts {
            return Err(PrepareError::MountsChanged);
        }
        if !preludes.is_empty() && !child.identity.mounted_preludes {
            return Err(PrepareError::Frame(
                "Runner does not support mounted preludes. Update the runner and reset the workspace.".into(),
            ));
        }
        let monty_eval = language.integration().presentation == Presentation::Display
            && matches!(execution.program.repl, Some(RunnerReplOp::Eval { .. }));
        // Only poll discovery after the actual worker (including an older
        // pinned checkpoint runner) has explicitly advertised support.
        let project_modules = child.identity.project_modules;
        let modules = if project_modules {
            modules.await
        } else {
            Ok(vec![])
        };
        let (frame, module_warning) =
            encode_execution(&run_id, execution, preludes, checkpoint, modules)
                .map_err(PrepareError::Frame)?;
        child.frozen_mounts = mounts;
        Ok(PreparedRun {
            run_id,
            frame,
            monty_eval,
            project_modules,
            module_warning,
        })
    }

    pub(crate) async fn execute_prepared(
        &mut self,
        run: PreparedRun,
        dispatch: Dispatch,
    ) -> Result<ExecutionOutput, ExecutorError> {
        self.next_run_id += 1;
        let (guest, wall) = (self.guest_timeout, self.wall_timeout);
        let child = self.child.as_mut().expect("prepared runner");
        let result = Self::run_frame(
            child,
            run,
            Some(Arc::new(dispatch)),
            RunBudget::new(guest, wall),
        )
        .await;
        if matches!(
            result,
            Err(ExecutorError::Runtime { .. } | ExecutorError::Budget { .. })
        ) {
            // The runner may have stopped consuming stdin. Never block trying to
            // send a shutdown frame after a timeout or protocol failure.
            if let Some(mut child) = self.child.take() {
                child.process.terminate().await;
            }
        }
        result
    }

    async fn run_frame(
        child: &mut RunningChild,
        PreparedRun {
            run_id,
            frame,
            monty_eval,
            ..
        }: PreparedRun,
        dispatch: Option<Arc<Dispatch>>,
        mut budget: RunBudget,
    ) -> Result<ExecutionOutput, ExecutorError> {
        let mut console = Vec::new();
        let mut console_bytes = 0usize;
        let mut console_clipped = false;
        // JoinSet aborts outstanding host work on timeout, protocol loss or cancellation.
        let mut calls = JoinSet::<(ParentMessage, PendingDelivery)>::new();
        let mut line = Vec::new();
        let mut sequence = child
            .link
            .as_ref()
            .map(|_| checkpoint::Sequence::for_runner(&child.identity.id));
        budget
            .write_frame(&mut child.stdin, &frame, &console)
            .await?;

        loop {
            // read_until is cancellation-safe: a partial frame survives a racing tool result.
            let remaining = DEFAULT_MAX_PROTOCOL_BYTES + 1 - line.len();
            let mut reader = (&mut child.stdout).take(remaining as u64);
            let deadline = budget.deadline();
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => return Err(budget.expired(console)),
                Some(result) = calls.join_next(), if !calls.is_empty() => {
                    if calls.is_empty() {
                        budget.resume(Instant::now());
                    }
                    let (reply_msg, mut pending) = result.map_err(|_| ExecutorError::Runtime {
                        name: "HostCallError".into(),
                        message: "Host capability task aborted unexpectedly.".into(),
                        console: console.clone(),
                    })?;
                    let encoded = cant_protocol::runner::encode_frame(&reply_msg, DEFAULT_MAX_PROTOCOL_BYTES)
                        .unwrap_or_else(|e| {
                            pending.rollback();
                            let fallback = match reply_msg {
                                ParentMessage::ToolResult { run_id, call_id, .. } => ParentMessage::ToolResult {
                                    run_id,
                                    call_id,
                                    ok: false,
                                    value: None,
                                    error: Some(SerializedError {
                                        name: "ProtocolError".into(),
                                        message: e,
                                        stack: None,
                                    }),
                                },
                                other => other,
                            };
                            cant_protocol::runner::encode_frame(&fallback, DEFAULT_MAX_PROTOCOL_BYTES).unwrap()
                        });
                    budget.write_frame(&mut child.stdin, &encoded, &console).await?;
                    pending.0 = None;
                }
                read_res = reader.read_until(b'\n', &mut line) => {
                    // A continuously readable stream must not outrun the timer driver.
                    if Instant::now() >= deadline {
                        return Err(budget.expired(console));
                    }
                    let n = read_res.map_err(|e| ExecutorError::Runtime {
                        name: "ProtocolError".into(),
                        message: format!("Error reading runner stdout: {e}"),
                        console: console.clone(),
                    })?;
                    if n == 0 {
                        return Err(ExecutorError::Runtime {
                            name: "RunnerExitError".into(),
                            message: "Runner exited unexpectedly.".into(),
                            console,
                        });
                    }
                    if line.len() > DEFAULT_MAX_PROTOCOL_BYTES {
                        return Err(ExecutorError::Runtime {
                            name: "ProtocolError".into(),
                            message: "Runner message exceeded protocol byte limit.".into(),
                            console,
                        });
                    }
                    let msg: ChildMessage = serde_json::from_slice(&line).map_err(|e| {
                        ExecutorError::Runtime {
                            name: "ProtocolError".into(),
                            message: format!("Malformed runner message: {e}"),
                            console: console.clone(),
                        }
                    })?;
                    if sequence.as_mut().is_some_and(|seq| !seq.accept(&msg, &line, calls.is_empty())) {
                        return Err(ExecutorError::Runtime {
                            name: "ProtocolError".into(),
                            message: "Invalid Janet runner sequence.".into(),
                            console,
                        });
                    }
                    line.clear();

                    match msg {
                        ChildMessage::Console { run_id: rid, level, values } if rid == run_id => {
                            if console.len() < MAX_CONSOLE_EVENTS {
                                let est = serde_json::to_vec(&values).map(|b| b.len()).unwrap_or(0);
                                if console_bytes + est <= MAX_CONSOLE_BYTES {
                                    console_bytes += est;
                                    console.push(ConsoleEntry { level, values });
                                    continue;
                                }
                            }
                            console_clipped = true;
                        }
                        ChildMessage::ToolCall { run_id: rid, call_id, request } if rid == run_id => {
                            let Some(dispatch) = dispatch.clone() else {
                                return Err(ExecutorError::Runtime {
                                    name: "ProtocolError".into(),
                                    message: "Unexpected tool call during metadata probe.".into(),
                                    console,
                                });
                            };
                            budget.pause(Instant::now());
                            // JoinSet tasks do not inherit the originating REPL's task locals.
                            let response = crate::sessions::REPL_RESPONSE.try_with(Clone::clone).unwrap_or_default();
                            calls.spawn(crate::sessions::REPL_RESPONSE.scope(response, async move {
                                let (value, error, pending) = match dispatch_host_call(&dispatch, request).await {
                                    Ok((value, pending)) => (Some(value), None, pending),
                                    Err(err) => (None, Some(SerializedError {
                                        name: err.name().to_string(),
                                        message: err.message(),
                                        stack: None,
                                    }), PendingDelivery(None)),
                                };
                                let result = ParentMessage::ToolResult {
                                    run_id: rid,
                                    call_id,
                                    ok: error.is_none(),
                                    value,
                                    error,
                                };
                                (result, pending)
                            }));
                        }
                        ChildMessage::Complete { run_id: rid, ok, value, error, usage } if rid == run_id && calls.is_empty() => {
                            if usage.is_some() {
                                child.usage = usage;
                            }
                            if ok {
                                // Only the REPL envelope reserves this field. A one-shot
                                // result can contain arbitrary user data named `display`.
                                let mut value = value;
                                if monty_eval && (!child.identity.submission_ids || error.is_some() || console_clipped) {
                                    if let Some(raw) = value.as_object_mut() {
                                        raw.remove("display");
                                    }
                                }
                                return Ok(ExecutionOutput { value, console });
                            } else {
                                let err = error.unwrap_or(SerializedError {
                                    name: "GuestError".into(),
                                    message: "Execution failed.".into(),
                                    stack: None,
                                });
                                return Err(ExecutorError::Guest {
                                    name: err.name,
                                    message: err.message,
                                    console,
                                });
                            }
                        }
                        ChildMessage::Fatal { budget: Some(exceeded), .. } => {
                            return Err(ExecutorError::Budget { exceeded, console });
                        }
                        ChildMessage::Fatal { error, budget: None } => {
                            return Err(ExecutorError::Runtime {
                                name: error.name,
                                message: error.message,
                                console,
                            });
                        }
                        _ => {
                            return Err(ExecutorError::Runtime {
                                name: "ProtocolError".into(),
                                message: "Unexpected or mismatched runner frame.".into(),
                                console,
                            });
                        }
                    }
                }
            }
        }
    }

    pub async fn dispose(&mut self) {
        if let Some(mut running) = self.child.take() {
            if let Ok(shutdown) = cant_protocol::runner::encode_frame(
                &ParentMessage::Shutdown,
                DEFAULT_MAX_PROTOCOL_BYTES,
            ) {
                let _ = timeout(Duration::from_millis(250), async {
                    running.stdin.write_all(shutdown.as_bytes()).await?;
                    running.stdin.flush().await
                })
                .await;
            }
            drop(running.stdin);
            let _ = timeout(Duration::from_millis(250), running.process.child.wait()).await;
            running.process.terminate().await;
        }
    }
}

// The runner bridge runs no guest code while any host call is pending. Credit the
// union of those intervals once, never a fresh budget for each call or frame.
struct RunBudget {
    guest: Instant,
    wall: Instant,
    waiting_since: Option<Instant>,
}

impl RunBudget {
    fn new(guest: Duration, wall: Duration) -> Self {
        let now = Instant::now();
        Self {
            guest: now + guest,
            wall: now + wall,
            waiting_since: None,
        }
    }

    fn pause(&mut self, now: Instant) {
        self.waiting_since.get_or_insert(now);
    }

    fn resume(&mut self, now: Instant) {
        if let Some(start) = self.waiting_since.take() {
            self.guest += now - start;
        }
    }

    fn deadline(&self) -> Instant {
        if self.waiting_since.is_some() {
            self.wall
        } else {
            self.guest.min(self.wall)
        }
    }

    fn expired(&self, console: Vec<ConsoleEntry>) -> ExecutorError {
        let message = if self.deadline() == self.wall {
            "Runner exceeded the absolute wall-time limit, including host calls."
        } else {
            "Runner exceeded the guest execution time limit."
        };
        ExecutorError::Runtime {
            name: "TimeoutError".into(),
            message: message.into(),
            console,
        }
    }

    async fn write_frame(
        &self,
        stdin: &mut ChildStdin,
        frame: &str,
        console: &[ConsoleEntry],
    ) -> Result<(), ExecutorError> {
        timeout_at(self.deadline(), async {
            stdin.write_all(frame.as_bytes()).await?;
            stdin.flush().await
        })
        .await
        .map_err(|_| self.expired(console.to_vec()))?
        .map_err(|e| ExecutorError::Runtime {
            name: "ProtocolError".into(),
            message: format!("Failed writing runner frame: {e}"),
            console: console.to_vec(),
        })
    }
}

// Travels with the result through the JoinSet and the frame write. Dropping
// a ready but uncollected result must also unwind the allocation.
struct PendingDelivery(Option<crate::capability::DeliveryRollback>);
impl PendingDelivery {
    fn rollback(&mut self) {
        if let Some(undo) = self.0.take() {
            undo()
        }
    }
}
impl Drop for PendingDelivery {
    fn drop(&mut self) {
        self.rollback()
    }
}

#[cfg(test)]
impl Dispatch {
    pub(crate) async fn call_for_test(
        &self,
        request: HostCallRequest,
    ) -> Result<Value, CapabilityError> {
        dispatch_host_call(self, request)
            .await
            .map(|(value, _)| value)
    }
}

async fn dispatch_host_call(
    dispatch: &Dispatch,
    request: HostCallRequest,
) -> Result<(Value, PendingDelivery), CapabilityError> {
    let ctx = &dispatch.ctx;
    match ctx.workspace.language.integration().calls {
        HostCalls::None => return Err(CapabilityError::Disabled("host calls".into())),
        HostCalls::PathOnly if !matches!(request, HostCallRequest::Path { .. }) => {
            return Err(CapabilityError::Disabled("named tool calls".into()));
        }
        HostCalls::NamedAndPath | HostCalls::PathOnly => {}
    }
    let (capability, args, raw, name) = match request {
        HostCallRequest::Path { path, args } => {
            if crate::capability::is_path_disabled(&path, &ctx.disabled_namespaces) {
                return Err(CapabilityError::Disabled(path.join(".")));
            }
            let cap = ctx
                .catalog
                .get_by_api_path(&path)
                .or_else(|| {
                    ctx.extra_capabilities
                        .iter()
                        .find(|c| c.meta().api_path == path)
                        .cloned()
                })
                .ok_or_else(|| CapabilityError::NotFound(path.join(".")))?;
            (cap, args, false, None)
        }
        HostCallRequest::Tool { name, args } => {
            let cap = resolve_by_name(dispatch, &name)?;
            (cap, args, false, Some(name))
        }
        HostCallRequest::Raw { name, args } => {
            let cap = resolve_by_name(dispatch, &name)?;
            (cap, args, true, Some(name))
        }
    };
    if crate::capability::is_path_disabled(&capability.meta().api_path, &ctx.disabled_namespaces) {
        return Err(CapabilityError::Disabled(capability.meta().public_name()));
    }
    if dispatch.scope.as_ref().is_some_and(|s| s.is_revoked()) {
        return Err(CapabilityError::Disabled("revoked workspace".into()));
    }
    let result = match name {
        Some(name) => capability.call_named(ctx, args, &name).await?,
        None => capability.call(ctx, args).await?,
    };
    let pending = PendingDelivery(capability.delivery_rollback(ctx, &result));
    let result = if raw {
        serde_json::json!({
            "text": serde_json::to_string(&result).unwrap_or_default(),
            "details": result,
            "isError": false,
        })
    } else {
        result
    };
    Ok((result, pending))
}

fn resolve_by_name(
    dispatch: &Dispatch,
    name: &str,
) -> Result<Arc<dyn crate::capability::Capability>, CapabilityError> {
    let catalog = &dispatch.ctx.catalog;
    let extras = &dispatch.ctx.extra_capabilities;
    if let Some(cap) = catalog.get_by_tool_name(name) {
        return Ok(cap);
    }
    if let Some(cap) = extras.iter().find(|c| c.meta().tool_name == name) {
        return Ok(Arc::clone(cap));
    }
    if dispatch.exact_tools.contains(name) {
        return Err(CapabilityError::NotFound(name.to_string()));
    }
    let path = crate::capability::tool_path(name);
    if let Some(cap) = catalog.get_by_api_path(&path) {
        return Ok(cap);
    }
    if let Some(cap) = extras.iter().find(|c| c.meta().api_path == path) {
        return Ok(Arc::clone(cap));
    }
    Err(CapabilityError::NotFound(name.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escaping_optional_modules_cannot_break_an_ordinary_submission() {
        use cant_protocol::runner::{
            Bindings, ModuleOrigin, Program, MAX_MODULE_SOURCE_BYTES, MAX_SOURCE_BYTES,
        };
        let execution = RunnerExecution {
            program: Program {
                format: "janet".into(),
                source: "\"".repeat(MAX_SOURCE_BYTES),
                repl: None,
            },
            inputs: Default::default(),
            script_bindings: vec![],
            bindings: Bindings {
                api_paths: vec![],
                spread_api_paths: vec![],
                language_bindings: Value::Null,
            },
        };
        let modules = (0..4)
            .map(|i| ModuleSource {
                name: format!("demo{i}"),
                source: "\x01".repeat(MAX_MODULE_SOURCE_BYTES),
                origin: ModuleOrigin::Repo,
            })
            .collect();
        let (frame, warning) =
            encode_execution("r1", execution, vec![], CheckpointMode::Inline, Ok(modules)).unwrap();
        assert!(warning.is_some());
        assert!(frame.len() <= DEFAULT_MAX_PROTOCOL_BYTES);
        assert!(!frame.contains("\"modules\""));
    }

    #[test]
    fn guest_budget_credits_only_the_union_of_pending_calls() {
        let ms = Duration::from_millis;
        let mut budget = RunBudget::new(ms(100), ms(500));
        let start = budget.deadline() - ms(100);
        budget.pause(start + ms(40));
        budget.pause(start + ms(70));
        assert_eq!(budget.deadline(), start + ms(500));
        budget.resume(start + ms(200));
        assert_eq!(budget.deadline(), start + ms(260));
        budget.pause(start + ms(250));
        budget.resume(start + ms(400));
        assert_eq!(budget.deadline(), start + ms(410));
    }
}
