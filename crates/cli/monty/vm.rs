//! One interpreter per process. Only trusted in-memory sources can resolve imports.
use crate::{bridge::Bridge, values::bounded};
use cant_protocol::runner::SerializedError;
use monty::{MontyRepl, ReplProgress};
use monty_types::{
    CompileOptions, DateTimeSource, ExcType, MontyException, MontyObject, NameLookupResult,
    NamedValues, OsFunctionCall, OsPolicy, PrintWriter, RandomStart, ResourceLimits,
    ResourceTracker, SleepMode,
};
use std::{io, time::Duration};

pub const MEMORY: usize = 512 * 1024 * 1024;
const SUSPENSIONS: usize = 1024;

pub fn error(message: impl std::fmt::Display) -> SerializedError {
    SerializedError {
        name: "MontyError".into(),
        message: bounded(message, 8192).0,
        stack: None,
    }
}

fn exception(e: MontyException) -> SerializedError {
    SerializedError {
        name: e.exc_type().to_string(),
        ..error(e)
    }
}

pub struct Vm(Option<MontyRepl>);

impl Vm {
    #[cfg(test)]
    pub fn new() -> Self {
        Self::new_with_memory(MEMORY)
    }

    pub fn os_policy() -> OsPolicy {
        OsPolicy {
            datetime: DateTimeSource::System,
            sleep: SleepMode::CallHost,
            random_start: RandomStart::System,
            ..OsPolicy::default()
        }
    }

    pub fn resource_limits(memory_bytes: usize) -> ResourceLimits {
        ResourceLimits::default()
            .max_memory(memory_bytes)
            .max_feed_duration(Duration::from_secs(3))
            .max_recursion_depth(128)
    }

    pub fn new_with_memory(memory_bytes: usize) -> Self {
        Self::with_policy(memory_bytes, Self::os_policy())
    }

    /// Prelude checks and room computations must not acquire entropy or time.
    pub fn one_shot() -> Self {
        Self::with_policy(
            MEMORY,
            OsPolicy {
                datetime: DateTimeSource::CallHost,
                random_start: RandomStart::CallHost,
                ..Self::os_policy()
            },
        )
    }

    fn with_policy(memory_bytes: usize, policy: OsPolicy) -> Self {
        Self(Some(
            MontyRepl::new(
                "cant.py",
                ResourceTracker::new(Self::resource_limits(memory_bytes)),
                CompileOptions::default(),
            )
            .with_os_policy(policy),
        ))
    }

    /// Read-only serialization of the live `MontyRepl`. Never consumes or
    /// mutates `self.0`, so any error leaves the live VM completely intact.
    pub fn dump_state(&self) -> Result<Vec<u8>, String> {
        let repl = self
            .0
            .as_ref()
            .ok_or_else(|| "Monty VM is not initialized".to_string())?;
        monty::dump("cant.py", None, &[], monty::SessionRef::Idle(repl)).map_err(|e| e.to_string())
    }

    /// Restore a `MontyRepl` from a verified dump, re-applying the host's
    /// `OsPolicy` and `ResourceLimits` (including any updated memory budget).
    pub fn restore_state(bytes: &[u8], memory_bytes: usize) -> io::Result<Self> {
        let dump = monty::Dump::load(bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        let monty::Session::Idle(mut repl) = dump.state else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Expected idle Monty REPL dump",
            ));
        };
        repl.set_os_policy(Self::os_policy());
        *repl.tracker_mut() = ResourceTracker::new(Self::resource_limits(memory_bytes));
        Ok(Self(Some(*repl)))
    }

    pub fn has_function(&self, name: &str) -> bool {
        self.0.as_ref().unwrap().has_function(name)
    }

    /// Only fixed metadata probes, mounted definitions and one-shot compute.
    /// Never resume a suspension here, even if guest code would catch it.
    pub fn isolated(&mut self, source: &str, names: NamedValues) -> io::Result<MontyObject> {
        self.definitions(source, names, None)
    }

    pub fn definitions(
        &mut self,
        source: &str,
        names: NamedValues,
        module: Option<(&str, monty_types::ModuleFile)>,
    ) -> io::Result<MontyObject> {
        let mut output = String::new();
        let result = self.feed(source, names, &mut output, None, module)?;
        if !output.is_empty() {
            return Err(io::Error::other("Console output outside evaluation"));
        }
        result.map_err(|e| io::Error::other(e.message))
    }

    pub fn eval(
        &mut self,
        source: &str,
        mut bridge: Bridge<'_>,
    ) -> io::Result<Result<MontyObject, SerializedError>> {
        let mut output = String::new();
        let mut names = NamedValues::new();
        // __getitem__ cannot suspend in Monty. Replace this guest-local copy
        // for every evaluation, even after an error or with no current inputs.
        names.push(
            "_cant_inputs",
            MontyObject::dict(
                bridge
                    .inputs
                    .iter()
                    .map(|(k, v)| (MontyObject::string(k), MontyObject::string(v))),
            ),
        );
        let result = self.feed(source, names, &mut output, Some(&mut bridge), None)?;
        // Do not leave literal inputs visible during later metadata probes or
        // catalog refreshes. Both successful and failed evaluations reach here.
        self.isolated("_cant_inputs = {}", NamedValues::new())?;
        bridge.console(output)?;
        Ok(result)
    }

    fn feed(
        &mut self,
        source: &str,
        names: NamedValues,
        output: &mut String,
        mut bridge: Option<&mut Bridge<'_>>,
        mut module: Option<(&str, monty_types::ModuleFile)>,
    ) -> io::Result<Result<MontyObject, SerializedError>> {
        let mut print = PrintWriter::CollectString(output, Some(64 * 1024));
        let mut step = self
            .0
            .take()
            .unwrap()
            .feed_start(source, names, print.reborrow());
        for index in 0.. {
            let progress = match step {
                Ok(ReplProgress::Complete { repl, value }) => {
                    self.0 = Some(repl);
                    return Ok(Ok(value));
                }
                Err(e) => {
                    self.0 = Some(e.repl);
                    return Ok(Err(exception(e.error)));
                }
                // Only the bootstrap snippet can serve this single in-memory module.
                // The eval-only resolver below never runs for bootstrap or isolated feeds.
                Ok(ReplProgress::OsCall(call)) if matches!((&call.function_call, &module), (OsFunctionCall::Import(i), Some((name, _))) if i.module == *name) =>
                {
                    step = call.resume(
                        monty_types::ExtFunctionResult::ModuleFile(module.take().unwrap().1),
                        print.reborrow(),
                    );
                    continue;
                }
                Ok(p) => p,
            };
            let Some(host) = bridge.as_deref_mut() else {
                self.0 = Some(progress.into_repl());
                return Ok(Err(error("External calls are disabled")));
            };
            if index >= SUSPENSIONS {
                self.0 = Some(progress.into_repl());
                return Ok(Err(error("Monty suspension limit exceeded")));
            }
            step = match progress {
                ReplProgress::FunctionCall(call) => {
                    let response = host.call(&call, index)?;
                    call.resume(response, print.reborrow())
                }
                ReplProgress::NameLookup(lookup) => {
                    lookup.resume(NameLookupResult::Undefined, print.reborrow())
                }
                ReplProgress::OsCall(call) => {
                    use monty_types::ExtFunctionResult;
                    let response = match &call.function_call {
                        OsFunctionCall::Import(i) => crate::stdlib::lookup(&i.module)
                            .map(ExtFunctionResult::ModuleFile)
                            .unwrap_or_else(|| call.function_call.no_handler_result()),
                        _ => ExtFunctionResult::Error(MontyException::new(
                            ExcType::PermissionError,
                            Some("OS calls are disabled".into()),
                        )),
                    };
                    call.resume(response, print.reborrow())
                }
                other => {
                    self.0 = Some(other.into_repl());
                    return Ok(Err(error("Pending futures are not supported")));
                }
            };
        }
        unreachable!()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sdk;
    use monty::{dump, Dump, Session, SessionRef};

    #[test]
    fn idle_vm_snapshot_restores_sdk_identity_without_replay() {
        let mut vm = Vm::new();
        sdk::install(&mut vm).unwrap();
        let before = vm.isolated(
            "from cant import FileRead\np = FileRead(text='abc', complete=True, coverage_complete=True, start_line=1, end_line=1, total_lines=1, total_bytes=3, sha256='sample', next_offset=None)\nalias = p\np",
            NamedValues::new(),
        ).unwrap();
        let bytes = dump(
            "cant.py",
            None,
            &[],
            SessionRef::Idle(vm.0.as_ref().unwrap()),
        )
        .unwrap();
        drop(vm);
        let Session::Idle(repl) = Dump::load(&bytes).unwrap().state else {
            panic!("expected idle VM")
        };
        let mut restored = Vm(Some(*repl));
        let mut inputs = NamedValues::new();
        inputs.push("old", before);
        let answer = restored.isolated(
            "import cant\nassert cant.inputs is inputs and type(p) is cant.FileRead\nassert p is alias and alias is old\np.text",
            inputs,
        ).unwrap();
        assert_eq!(answer.as_ref().as_str(), Some("abc"));
    }

    #[test]
    fn os_policy_allows_system_datetime() {
        let mut vm = Vm::new();
        let ok = vm
            .isolated(
                "import datetime, time\nnow = datetime.datetime.now(datetime.timezone.utc)\ntoday = datetime.date.today()\n(now.year >= 2025, len(today.isoformat()) == 10, time.time() > 0)",
                NamedValues::new(),
            )
            .unwrap();
        assert_eq!(
            ok,
            MontyObject::tuple(vec![
                MontyObject::bool(true),
                MontyObject::bool(true),
                MontyObject::bool(true),
            ])
        );
    }

    #[test]
    fn one_shot_cannot_resolve_stdlib_or_access_os_sources() {
        for source in [
            "import random\nrandom.random()",
            "import time\ntime.time()",
            "import time\ntime.sleep(0)",
            "from pathlib import Path\nPath('/').exists()",
            "import uuid",
        ] {
            let err = Vm::one_shot()
                .isolated(source, NamedValues::new())
                .unwrap_err();
            assert!(err.to_string().contains("External calls are disabled"));
        }
    }
}
