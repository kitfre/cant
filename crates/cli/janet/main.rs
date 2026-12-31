//! Persistent Janet worker. Only this process owns a native VM. One outstanding
//! synchronous call; a transport failure discards the VM rather than replaying.
mod bindings;
#[path = "../checkpoint_io.rs"]
mod checkpoint_io;
mod compute;
mod image;
mod modules;
mod mounts;
#[path = "../process_setup.rs"]
mod process_setup;
mod values;

use bindings::Registry;
use cant_janet_vm::{Event, Presentation, Step, Value, Vm};
use cant_lang_janet::{validate_snapshot, CheckedBinding, JANET};
use cant_protocol::runner::{
    encode_frame, CheckpointMode, ChildMessage as Child, ConsoleLevel, MountedPrelude,
    ParentMessage as Parent, RoomComputation, RunnerIdentity, RunnerReplOp, SerializedError,
    DEFAULT_MAX_PROTOCOL_BYTES, MAX_INPUTS_BYTES, MAX_SOURCE_BYTES, RUNNER_PROTOCOL_VERSION,
};
use modules::Project;
use mounts::Frozen;
use serde_json::Value as Json;
use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read, Write},
    num::NonZeroU64,
};

type Reply<T = Json> = Result<T, SerializedError>;

enum EvalResult {
    Presentation(Presentation),
    Value(Value),
}

fn error(name: &str, message: impl Into<String>) -> SerializedError {
    SerializedError {
        name: name.into(),
        message: message.into(),
        stack: None,
    }
}

// Only a successful evaluation has an optional view. Size the complete frame
// (including the LF) before writing any bytes: a failed write is never replayed.
fn eval_frame(mut message: Child, limit: usize) -> io::Result<String> {
    let mut frame = serde_json::to_string(&message)?;
    if frame.len() < limit {
        frame.push('\n');
        return Ok(frame);
    }
    if let Child::Complete {
        ok: true,
        value: Json::Object(envelope),
        ..
    } = &mut message
    {
        if envelope.remove("view").is_some() {
            return encode_frame(&message, limit.saturating_sub(1)).map_err(io::Error::other);
        }
    }
    Err(io::Error::other("Oversized Janet completion"))
}

struct Wire {
    input: BufReader<File>,
    output: File,
    inherited: Option<image::Inherited>,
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

    fn call(
        &mut self,
        run: &str,
        index: u32,
        binding: &CheckedBinding,
        args: Vec<Value>,
    ) -> io::Result<Result<Value, SerializedError>> {
        let request = args
            .into_iter()
            .map(values::argument)
            .collect::<Result<Vec<_>, _>>()
            .and_then(|args| binding.encode(&args).map_err(|e| e.to_string()));
        let request = match request {
            Ok(request) => request,
            Err(e) => return Ok(Err(error("ToolArgumentError", e))),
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
            (true, value, None) => Ok(binding
                .checked_result(value.unwrap_or(Json::Null))
                .and_then(values::result)
                .map_err(|e| error("ToolResultError", e))),
            (false, None, Some(e)) => Ok(Err(e)),
            _ => Err(io::Error::other("Malformed tool result")),
        }
    }

    fn eval(
        &mut self,
        vm: &mut Vm,
        registry: &Registry,
        run: &str,
        mut step: Step,
    ) -> io::Result<Reply<EvalResult>> {
        let mut calls = 0;
        loop {
            if !step.console.is_empty() {
                self.send(&Child::Console {
                    run_id: run.into(),
                    level: ConsoleLevel::Log,
                    values: vec![step.console.into()],
                })?;
            }
            let response = match step.event {
                Event::Complete(result) => return Ok(Ok(EvalResult::Presentation(result))),
                Event::CompleteValue(value) => return Ok(Ok(EvalResult::Value(value))),
                Event::Failed(v) => return Ok(Err(values::failure(v))),
                Event::Call { serial, args } => {
                    // Bound suspensions, including locally rejected calls.
                    if calls == 256 {
                        return Err(io::Error::other("Janet suspension limit"));
                    }
                    calls += 1;
                    match registry.get(serial) {
                        Some(binding) => self
                            .call(run, calls, binding, args)?
                            .map_err(|e| values::exception(binding.name(), e)),
                        None => Err(values::exception(
                            "",
                            error("CapabilityNotFoundError", "retired binding"),
                        )),
                    }
                }
            };
            step = vm.resume(response.as_ref()).map_err(io::Error::other)?;
        }
    }

    fn run(&mut self) -> io::Result<()> {
        let mut vm = Vm::new().map_err(io::Error::other)?;
        let mut registry = Registry::default();
        let mut last_submission = 0;
        let mut frozen = None;
        self.send(&Child::Ready {
            protocol_version: RUNNER_PROTOCOL_VERSION,
            runner: RunnerIdentity {
                id: JANET.id.into(),
                program_format: JANET.program_format.into(),
                submission_ids: true,
                additive_bindings: true,
                mounted_preludes: true,
                project_modules: true,
            },
        })?;
        let mut images = if let Some(port) = self.inherited.take() {
            let (channel, mounts) = port
                .admit(&mut vm, &mut registry, &mut last_submission)
                .map_err(|_| io::Error::other("Janet image admission failed"))?;
            frozen = Some(mounts);
            Some(channel)
        } else {
            None
        };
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
                        port.save(&mut vm, registry.high_water(), last_submission)
                            .map_err(|_| io::Error::other("Janet image transfer failed"))?;
                        continue;
                    }
                    Parent::Shutdown => return Ok(()),
                    _ => return Err(io::Error::other("Expected Execute, Checkpoint or Shutdown")),
                };
            if run_id.is_empty()
                || program.format != JANET.program_format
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
                return Err(io::Error::other("Invalid or unsupported Janet program"));
            }
            let op = program
                .repl
                .ok_or_else(|| io::Error::other("Missing REPL operation"))?;
            let checked = validate_snapshot(&bindings).map_err(io::Error::other)?;
            let mounts = Frozen::for_execute(&mut frozen, &mut vm, preludes, &checked)?;
            // Track attempts, not successful cache inserts. Reject replay before
            // touching the VM, including after a failed or unretained submission.
            let id = match op {
                RunnerReplOp::Eval { submission_id, .. } => submission_id.and_then(NonZeroU64::new),
                _ => None,
            };
            if let Some(id) = id {
                if id.get() <= last_submission {
                    return Err(io::Error::other("Non-increasing Janet submission ID"));
                }
                last_submission = id.get();
            }
            let is_eval = matches!(op, RunnerReplOp::Eval { .. });
            if let Some(port) = &mut images {
                if is_eval {
                    if id.is_none() {
                        return Err(io::Error::other("Missing Janet submission ID"));
                    }
                    port.begin(&run_id)?;
                } else {
                    port.note_readonly(&run_id)?;
                }
            }
            registry.sync(&mut vm, checked)?;
            let project = Project::read(&mut vm, &modules)?;
            let reply = match op {
                RunnerReplOp::Eval { return_json, .. } => {
                    if !script_bindings.is_empty() {
                        let mut seen = std::collections::BTreeSet::new();
                        for binding in script_bindings {
                            if !cant_protocol::runner::is_valid_module_name(&binding.name)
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
                            let ty: cant_lang_janet::Type = match binding.schema_type {
                                Some(raw) => serde_json::from_value(raw).map_err(|e| {
                                    io::Error::other(format!("Invalid script binding schema: {e}"))
                                })?,
                                None => cant_lang_janet::Type::Json,
                            };
                            ty.check(&binding.value).map_err(io::Error::other)?;
                            let val =
                                values::from_json(binding.value, &ty).map_err(io::Error::other)?;
                            vm.define_binding(&binding.name, &val)
                                .map_err(io::Error::other)?;
                        }
                    }
                    let step = if return_json {
                        vm.eval_json_with_modules(&program.source, &inputs, id, &project.modules())
                    } else {
                        vm.eval_with_modules(&program.source, &inputs, id, &project.modules())
                    }
                    .map_err(io::Error::other)?;
                    match self.eval(&mut vm, &registry, &run_id, step)? {
                        Ok(EvalResult::Presentation(result)) => {
                            let mut value = values::complete(result, id, mounts);
                            project.hint(&mut value);
                            Ok(value)
                        }
                        Ok(EvalResult::Value(val)) => match values::script_json(val) {
                            Ok(json_val) => Ok(serde_json::json!({
                                "kind": "janet",
                                "json": json_val,
                            })),
                            Err(message) => Err(error("JsonValueError", message)),
                        },
                        Err(e) => Err(e),
                    }
                }
                op => registry.metadata(&mut vm, mounts, &project, op)?,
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
            if is_eval {
                let frame = eval_frame(message, DEFAULT_MAX_PROTOCOL_BYTES)?;
                self.output.write_all(frame.as_bytes())?;
            } else {
                self.send(&message)?;
            }
            if is_eval {
                if let Some(port) = &mut images {
                    match checkpoint {
                        CheckpointMode::Inline => {
                            port.save(&mut vm, registry.high_water(), last_submission)
                                .map_err(|_| io::Error::other("Janet image transfer failed"))?;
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
        return Err(io::Error::other("Oversized Janet request"));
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
                compute::run(one_shot(input)?, output)
            } else {
                mounts::check(one_shot(input)?, output)
            };
        }
    }
    let inherited = image::inherited()?;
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
            error: error("JanetRunnerError", e.to_string()),
            budget: None,
        });
    }
    result
}

#[test]
fn completion_limit_counts_lf_and_drops_only_the_optional_view() {
    let envelope = serde_json::json!({"kind":"janet", "preview":"demo\n", "retained":true});
    let complete = |value| Child::Complete {
        run_id: "test".into(),
        ok: true,
        value,
        error: None,
        usage: None,
    };
    let base = encode_frame(&complete(envelope.clone()), DEFAULT_MAX_PROTOCOL_BYTES).unwrap();
    let mut with_view = envelope;
    with_view["view"] = serde_json::json!({"kind":"demo/v1", "text":"\u{0}"});
    let msg = complete(with_view);
    let full = encode_frame(&msg, DEFAULT_MAX_PROTOCOL_BYTES).unwrap();
    assert_eq!(eval_frame(msg.clone(), full.len()).unwrap(), full);
    assert_eq!(eval_frame(msg.clone(), full.len() - 1).unwrap(), base);
    assert_eq!(eval_frame(msg.clone(), base.len()).unwrap(), base);
    assert!(eval_frame(msg, base.len() - 1).is_err());
}
