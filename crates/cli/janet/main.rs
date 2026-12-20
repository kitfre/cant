//! Persistent Janet worker. Only this process owns a native VM. One outstanding
//! synchronous call; a transport failure discards the VM rather than replaying.
mod bindings;
#[cfg(target_os = "linux")]
mod image;
mod mounts;
#[path = "../steel/process_setup.rs"]
mod process_setup;
mod values;

use bindings::Registry;
use cant_janet_vm::{Event, Value, Vm};
use cant_lang_janet::{validate_snapshot, CheckedBinding, JANET};
use cant_protocol::runner::{
    encode_frame, ChildMessage as Child, ConsoleLevel, MountedPrelude, ParentMessage as Parent,
    RunnerIdentity, RunnerReplOp, SerializedError, DEFAULT_MAX_PROTOCOL_BYTES, MAX_INPUTS_BYTES,
    MAX_SOURCE_BYTES, RUNNER_PROTOCOL_VERSION,
};
use mounts::Frozen;
use serde_json::Value as Json;
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, BufRead, BufReader, Read, Write},
    num::NonZeroU64,
};

type Reply = Result<Json, SerializedError>;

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
    #[cfg(target_os = "linux")]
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
        source: &str,
        inputs: &BTreeMap<String, String>,
        id: Option<NonZeroU64>,
    ) -> io::Result<Reply> {
        let mut step = vm.eval(source, inputs, id).map_err(io::Error::other)?;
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
                Event::Complete(result) => return Ok(Ok(values::complete(result, id))),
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
        // Image admission does not yet carry a manifest. Lock those workers
        // to the empty set without trying to install after a restore.
        #[cfg(target_os = "linux")]
        let mounted_preludes = self.inherited.is_none();
        #[cfg(not(target_os = "linux"))]
        let mounted_preludes = true;
        let mut frozen = (!mounted_preludes).then(Frozen::default);
        self.send(&Child::Ready {
            protocol_version: RUNNER_PROTOCOL_VERSION,
            runner: RunnerIdentity {
                id: JANET.id.into(),
                program_format: JANET.program_format.into(),
                submission_ids: true,
                additive_bindings: true,
                mounted_preludes,
            },
        })?;
        #[cfg(target_os = "linux")]
        let mut images = self
            .inherited
            .take()
            .map(|port| {
                port.admit(&mut vm, &mut registry, &mut last_submission)
                    .map_err(|_| io::Error::other("Janet image admission failed"))
            })
            .transpose()?;
        loop {
            let frame = self.read()?;
            let Parent::Execute {
                run_id,
                program,
                inputs,
                bindings,
                preludes,
            } = frame
            else {
                if matches!(frame, Parent::Shutdown) {
                    return Ok(());
                }
                return Err(io::Error::other("Expected Execute or Shutdown"));
            };
            if run_id.is_empty()
                || program.format != JANET.program_format
                || program.source.len() > MAX_SOURCE_BYTES
                || serde_json::to_vec(&inputs)?.len() > MAX_INPUTS_BYTES
                || (!inputs.is_empty() && !matches!(program.repl, Some(RunnerReplOp::Eval { .. })))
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
                RunnerReplOp::Eval { submission_id } => submission_id.and_then(NonZeroU64::new),
                _ => None,
            };
            if let Some(id) = id {
                if id.get() <= last_submission {
                    return Err(io::Error::other("Non-increasing Janet submission ID"));
                }
                last_submission = id.get();
            }
            #[cfg(target_os = "linux")]
            if let Some(port) = &mut images {
                if matches!(op, RunnerReplOp::Eval { .. }) && id.is_none() {
                    return Err(io::Error::other("Missing Janet submission ID"));
                }
                port.begin(&run_id)?;
            }
            registry.sync(&mut vm, checked)?;
            let reply = match op {
                RunnerReplOp::Eval { .. } => {
                    self.eval(&mut vm, &registry, &run_id, &program.source, &inputs, id)?
                }
                op => registry.metadata(&mut vm, mounts, op)?,
            };
            let (value, error) = match reply {
                Ok(v) => (v, None),
                Err(e) => (Json::Null, Some(e)),
            };
            self.send(&Child::Complete {
                run_id,
                ok: error.is_none(),
                value,
                error,
                usage: None,
            })?;
            #[cfg(target_os = "linux")]
            if let Some(port) = &images {
                port.save(&mut vm, registry.high_water(), last_submission)
                    .map_err(|_| io::Error::other("Janet image transfer failed"))?;
            }
        }
    }
}

fn main() -> io::Result<()> {
    if std::env::args_os().skip(1).eq([MountedPrelude::CHECK_FLAG]) {
        let (input, output) = process_setup::private_protocol()?;
        process_setup::resource_limits()?;
        return mounts::check(input, output);
    }
    #[cfg(target_os = "linux")]
    let inherited = image::inherited()?;
    let (input, output) = process_setup::private_protocol()?;
    process_setup::resource_limits()?;
    #[cfg(not(target_os = "linux"))]
    if std::env::args_os().len() != 1 {
        return Err(io::Error::other("Unexpected argument"));
    }
    let mut wire = Wire {
        input: BufReader::new(input),
        output,
        #[cfg(target_os = "linux")]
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
