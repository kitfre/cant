//! Private Lua worker. One outstanding synchronous call per VM; no replay.
#[path = "../checkpoint_io.rs"]
mod checkpoint_io;
mod discovery;
mod image;
mod mounts;
#[path = "../process_setup.rs"]
mod process_setup;
use cant_lang_lua::{validate_snapshot, Call, Kind, LUA};
use cant_lua_vm::{Binding, Mode, Step, Vm};
use cant_protocol::runner::{
    encode_frame, CheckpointMode, ChildMessage as Child, ConsoleLevel, HostCallRequest,
    MountedPrelude, ParentMessage as Parent, RoomComputation, RunnerIdentity, RunnerReplOp,
    SerializedError, DEFAULT_MAX_PROTOCOL_BYTES, MAX_INPUTS_BYTES, MAX_SOURCE_BYTES,
    RUNNER_PROTOCOL_VERSION,
};
use serde_json::{json, Value as Json};
use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read, Write},
    num::NonZeroU64,
    os::unix::net::UnixStream,
};

type Reply = Result<Json, SerializedError>;
fn new_vm() -> io::Result<Vm> {
    Vm::with_heap_limit((process_setup::live_memory_mb() as usize) << 20).map_err(io::Error::other)
}
fn error(name: &str, message: impl Into<String>) -> SerializedError {
    SerializedError {
        name: name.into(),
        message: message.into(),
        stack: None,
    }
}

struct Wire {
    input: BufReader<File>,
    output: File,
    inherited: Option<UnixStream>,
}

impl Wire {
    fn send(&mut self, message: &Child) -> io::Result<()> {
        // The host counts the newline, encode_frame appends it after checking.
        let frame =
            encode_frame(message, DEFAULT_MAX_PROTOCOL_BYTES - 1).map_err(io::Error::other)?;
        self.output.write_all(frame.as_bytes())
    }

    fn read(&mut self) -> io::Result<Parent> {
        let mut line = Vec::new();
        self.input
            .by_ref()
            .take(DEFAULT_MAX_PROTOCOL_BYTES as u64 + 1)
            .read_until(b'\n', &mut line)?;
        // Parent encoding caps the JSON payload, then appends one LF. A
        // longer frame cannot include its terminator in the bounded read.
        if line.last() != Some(&b'\n') {
            return Err(io::Error::other("Incomplete or oversized protocol frame"));
        }
        let message = serde_json::from_slice(&line)?;
        // Option<Value> loses the difference between explicit null and a
        // missing field. Only the former is a successful result.
        if matches!(
            message,
            Parent::ToolResult {
                ok: true,
                value: None,
                ..
            }
        ) && serde_json::from_slice::<Json>(&line)?
            .get("value")
            .is_none()
        {
            return Err(io::Error::other("Missing tool result"));
        }
        Ok(message)
    }

    fn call(&mut self, run: &str, index: u32, binding: &Call, args: Json) -> io::Result<Reply> {
        let valid = match binding.kind {
            Kind::None => args.as_object().is_some_and(|o| o.is_empty()),
            Kind::Object => args.is_object(),
            Kind::Spread => args.is_array(),
            Kind::Value => true,
        };
        if !valid {
            return Ok(Err(error(
                "ToolArgumentError",
                format!("Expected {}", binding.signature),
            )));
        }
        let request = HostCallRequest::Path {
            path: binding.path.clone(),
            args,
        };
        let id = index.to_string();
        self.send(&Child::ToolCall {
            run_id: run.into(),
            call_id: id.clone(),
            request,
        })?;
        let Parent::ToolResult {
            run_id,
            call_id,
            ok,
            value,
            error: cause,
        } = self.read()?
        else {
            return Err(io::Error::other("Expected ToolResult"));
        };
        if run != run_id || id != call_id {
            return Err(io::Error::other("Mismatched tool result"));
        }
        match (ok, value, cause) {
            (true, value, None) => Ok(Ok(value.unwrap_or(Json::Null))),
            (false, None, Some(e)) => Ok(Err(e)),
            _ => Err(io::Error::other("Malformed tool result")),
        }
    }
    fn eval(
        &mut self,
        vm: &mut Vm,
        checked: &[Call],
        run: &str,
        mut step: Step,
        strict: bool,
    ) -> io::Result<Reply> {
        let mut budget = 65536;
        for calls in 0..=256 {
            let console = match &step {
                Step::Call { console, .. }
                | Step::Failed { console, .. }
                | Step::Complete { console, .. } => console,
            };
            if budget > 0 && !console.is_empty() {
                let end = console.floor_char_boundary(budget);
                budget -= end;
                self.send(&Child::Console {
                    run_id: run.into(),
                    level: ConsoleLevel::Log,
                    values: vec![console[..end].into()],
                })?;
            }
            match step {
                Step::Complete { result, .. } => {
                    return Ok(Ok(if strict {
                        json!({"kind":"lua","json":result.value.ok_or_else(||io::Error::other("Missing strict result"))?})
                    } else {
                        json!({"kind":"lua","type":result.ty,"preview":result.preview,"truncated":result.truncated,"value":result.value})
                    }))
                }
                Step::Failed { message, .. } => return Ok(Err(error("LuaError", message))),
                Step::Call { path, args, .. } => {
                    if calls == 256 {
                        break;
                    }
                    let binding = checked
                        .iter()
                        .find(|c| c.path.join(".") == path)
                        .ok_or_else(|| io::Error::other("unregistered Lua wrapper"))?;
                    step = match self.call(run, calls + 1, binding, args)? {
                        Ok(value) => vm.resume(&value),
                        Err(e) => vm.deny(&e.name, &e.message),
                    }
                    .map_err(io::Error::other)?;
                }
            }
        }
        Err(io::Error::other("Lua suspension limit"))
    }
    fn run(&mut self) -> io::Result<()> {
        let mut vm = new_vm()?;
        let mut last_submission = 0;
        let mut frozen = None;
        self.send(&Child::Ready {
            protocol_version: RUNNER_PROTOCOL_VERSION,
            runner: RunnerIdentity {
                id: LUA.id.into(),
                program_format: LUA.program_format.into(),
                submission_ids: true,
                additive_bindings: true,
                mounted_preludes: true,
                project_modules: true,
            },
        })?;
        let mut images = self
            .inherited
            .take()
            .map(|socket| image::admit(socket, &mut vm, &mut frozen, &mut last_submission))
            .transpose()?;
        loop {
            let frame = self.read()?;
            let (run_id, program, inputs, script_bindings, bindings, preludes, modules, checkpoint) =
                match frame {
                    Parent::Execute {
                        run_id,
                        program,
                        inputs,
                        script_bindings,
                        bindings,
                        preludes,
                        modules,
                        checkpoint,
                    } => (
                        run_id,
                        program,
                        inputs,
                        script_bindings,
                        bindings,
                        preludes,
                        modules,
                        checkpoint,
                    ),
                    Parent::Checkpoint { run_id } => {
                        let Some(port) = &mut images else {
                            return Err(io::Error::other(
                                "Checkpoint requested without image port",
                            ));
                        };
                        port.begin_checkpoint(&run_id)?;
                        image::save(port, &mut vm, last_submission)
                            .map_err(|_| io::Error::other("Lua image transfer failed"))?;
                        continue;
                    }
                    Parent::Shutdown => return Ok(()),
                    _ => return Err(io::Error::other("Expected Execute, Checkpoint or Shutdown")),
                };
            if run_id.is_empty()
                || program.format != LUA.program_format
                || program.source.len() > MAX_SOURCE_BYTES
                || serde_json::to_vec(&inputs)?.len() > MAX_INPUTS_BYTES
                || (!inputs.is_empty() && !matches!(program.repl, Some(RunnerReplOp::Eval { .. })))
                || (!script_bindings.is_empty()
                    && (images.is_some()
                        || !matches!(
                            program.repl,
                            Some(RunnerReplOp::Eval {
                                return_json: true,
                                ..
                            })
                        )
                        || script_bindings.len() > cant_protocol::runner::MAX_SCRIPT_BINDINGS
                        || serde_json::to_vec(&script_bindings)?.len()
                            > cant_protocol::runner::MAX_SCRIPT_BINDINGS_BYTES))
            {
                return Err(io::Error::other("Invalid or unsupported Lua program"));
            }
            let op = program
                .repl
                .ok_or_else(|| io::Error::other("Missing REPL operation"))?;
            let checked = validate_snapshot(&bindings).map_err(io::Error::other)?;
            match &frozen {
                Some(old) if old != &preludes => {
                    return Err(io::Error::other("Changed Lua mounts"))
                }
                Some(_) => (),
                None => {
                    mounts::install(&mut vm, &preludes, Mode::Live)?;
                    frozen = Some(preludes.clone());
                }
            }
            // Track attempts, not successful cache inserts. Reject replay before
            // touching the VM, including after a failed or unretained submission.
            let id = match op {
                RunnerReplOp::Eval { submission_id, .. } => submission_id.and_then(NonZeroU64::new),
                _ => None,
            };
            if let Some(id) = id {
                if id.get() <= last_submission {
                    return Err(io::Error::other("Non-increasing Lua submission ID"));
                }
                last_submission = id.get();
            }
            let is_eval = matches!(op, RunnerReplOp::Eval { .. });
            if let Some(port) = &mut images {
                if is_eval {
                    if id.is_none() {
                        return Err(io::Error::other("Missing Lua submission ID"));
                    }
                    port.begin(&run_id)?;
                } else {
                    port.note_readonly(&run_id)?;
                }
            }
            let paths: Vec<_> = checked.iter().map(|c| c.path.join(".")).collect();
            let bindings: Vec<_> = checked
                .iter()
                .zip(&paths)
                .map(|(c, path)| Binding {
                    name: &c.name,
                    path,
                })
                .collect();
            vm.install(&bindings).map_err(io::Error::other)?;
            let project = discovery::Project::install(&mut vm, &modules, &checked, &preludes)?;
            let reply = match op {
                RunnerReplOp::Eval { return_json, .. } => {
                    if !script_bindings.is_empty() {
                        let mut seen = std::collections::BTreeSet::new();
                        for binding in script_bindings {
                            if !cant_protocol::runner::is_valid_module_name(&binding.name)
                                || cant_lang_lua::reserved(&binding.name)
                                || matches!(
                                    binding.name.as_str(),
                                    "inputs" | "cant" | "tools" | "modules"
                                )
                                || !seen.insert(binding.name.clone())
                            {
                                return Err(io::Error::other(
                                    "Invalid or duplicate script binding",
                                ));
                            }
                            if let Some(raw) = binding.schema_type {
                                let ty: cant_host::capability::semantic::Type =
                                    serde_json::from_value(raw)?;
                                ty.check(&binding.value).map_err(io::Error::other)?;
                            }
                            vm.define_binding(&binding.name, &binding.value)
                                .map_err(io::Error::other)?;
                        }
                    }
                    let inputs = json!(inputs);
                    let step = if return_json {
                        vm.eval_json_with_inputs(&program.source, &inputs)
                    } else {
                        vm.eval_with_inputs(&program.source, &inputs)
                    }
                    .map_err(io::Error::other)?;
                    self.eval(&mut vm, &checked, &run_id, step, return_json)?
                        .map(|mut value| {
                            if !return_json {
                                project.hint(&mut value)
                            }
                            value
                        })
                }
                op => project.metadata(&mut vm, &checked, &preludes, op)?,
            };
            let (value, error) = match reply {
                Ok(v) => (v, None),
                Err(e) => (Json::Null, Some(e)),
            };
            let message = Child::Complete {
                run_id,
                ok: error.is_none(),
                value,
                error,
                usage: None,
            };
            self.send(&message)?;
            if is_eval {
                if let Some(port) = &mut images {
                    match checkpoint {
                        CheckpointMode::Inline => {
                            image::save(port, &mut vm, last_submission)
                                .map_err(|_| io::Error::other("Lua image transfer failed"))?;
                        }
                        CheckpointMode::Deferred => {
                            port.mark_deferred();
                        }
                    }
                }
            }
        }
    }
}

fn one_shot<T: serde::de::DeserializeOwned>(input: impl Read) -> io::Result<T> {
    let mut bytes = Vec::new();
    input
        .take(DEFAULT_MAX_PROTOCOL_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > DEFAULT_MAX_PROTOCOL_BYTES {
        return Err(io::Error::other("Oversized Lua request"));
    }
    Ok(serde_json::from_slice(&bytes)?)
}

fn main() -> io::Result<()> {
    let mut args = std::env::args_os().skip(1);
    if let (Some(flag), None) = (args.next(), args.next()) {
        if flag == MountedPrelude::CHECK_FLAG || flag == RoomComputation::FLAG {
            let (input, output) = process_setup::private_protocol()?;
            process_setup::resource_limits()?;
            return if flag == RoomComputation::FLAG {
                mounts::compute(one_shot(input)?, output)
            } else {
                mounts::check(one_shot(input)?, output)
            };
        }
    }
    let inherited = checkpoint_io::inherited_socket()?;
    let (input, output) = process_setup::private_protocol()?;
    process_setup::resource_limits()?;
    let mut wire = Wire {
        input: BufReader::new(input),
        output,
        inherited,
    };
    let result = wire.run();
    if let Err(e) = &result {
        let _ = wire.send(&Child::Fatal {
            error: error("LuaRunnerError", e.to_string()),
            budget: None,
        });
    }
    result
}
