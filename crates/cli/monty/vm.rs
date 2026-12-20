//! One interpreter per process. No filesystem or import resolver is installed.
use crate::{bridge::Bridge, values::bounded};
use cant_protocol::runner::SerializedError;
use monty::{MontyRepl, ReplProgress};
use monty_types::{
    CompileOptions, DateTimeSource, ExcType, MontyException, MontyObject, NameLookupResult,
    NamedValues, OsPolicy, PrintWriter, RandomStart, ResourceLimits, ResourceTracker, SleepMode,
};
use std::{io, time::Duration};

pub const MEMORY: usize = 192 * 1024 * 1024;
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
    pub fn new() -> Self {
        let limits = ResourceLimits::default()
            .max_memory(MEMORY)
            .max_feed_duration(Duration::from_secs(3))
            .max_recursion_depth(128);
        let policy = OsPolicy {
            datetime: DateTimeSource::CallHost,
            sleep: SleepMode::CallHost,
            random_start: RandomStart::CallHost,
            ..OsPolicy::default()
        };
        Self(Some(
            MontyRepl::new(
                "cant.py",
                ResourceTracker::new(limits),
                CompileOptions::default(),
            )
            .with_os_policy(policy),
        ))
    }

    pub fn has_function(&self, name: &str) -> bool {
        self.0.as_ref().unwrap().has_function(name)
    }

    /// Only fixed metadata probes, mounted definitions and one-shot compute.
    /// Never resume a suspension here, even if guest code would catch it.
    pub fn isolated(&mut self, source: &str, names: NamedValues) -> io::Result<MontyObject> {
        let mut output = String::new();
        let result = self.feed(source, names, &mut output, None)?;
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
        let result = self.feed(source, NamedValues::new(), &mut output, Some(&mut bridge))?;
        bridge.console(output)?;
        Ok(result)
    }

    fn feed(
        &mut self,
        source: &str,
        names: NamedValues,
        output: &mut String,
        mut bridge: Option<&mut Bridge<'_>>,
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
                ReplProgress::OsCall(call) => call.resume(
                    MontyException::new(
                        ExcType::PermissionError,
                        Some("OS calls are disabled".into()),
                    ),
                    print.reborrow(),
                ),
                other => {
                    self.0 = Some(other.into_repl());
                    return Ok(Err(error("Pending futures are not supported")));
                }
            };
        }
        unreachable!()
    }
}
