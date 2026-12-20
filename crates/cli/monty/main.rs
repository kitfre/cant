//! Private NDJSON worker. Only this binary installs Monty's process allocator.
mod bindings;
mod bridge;
mod metadata;
mod mounts;
#[path = "../steel/process_setup.rs"]
mod process_setup;
mod records;
mod sdk;
mod values;
mod vm;

use bindings::Registry;
use bridge::{Bridge, Wire};
use cant_protocol::runner::{
    BudgetExceeded, BudgetKind, ChildMessage, MountedPrelude, ParentMessage, RoomComputation,
    RunnerIdentity, RunnerReplOp, RunnerUsage, MAX_INPUTS_BYTES, MAX_SOURCE_BYTES,
    RUNNER_PROTOCOL_VERSION,
};
use std::io;
use values::Results;
use vm::Vm;

#[global_allocator]
static ALLOC: monty_alloc::LimitedAllocator = monty_alloc::LimitedAllocator;

fn charge(usage: &mut RunnerUsage, source: &str) -> io::Result<()> {
    let kind = if usage.evaluations >= usage.max_evaluations {
        BudgetKind::Evaluations
    } else if usage.source_bytes + source.len() as u64 > usage.max_sources {
        BudgetKind::Sources
    } else {
        usage.evaluations += 1;
        usage.source_bytes += source.len() as u64;
        return Ok(());
    };
    Err(io::Error::other(BudgetExceeded {
        kind,
        usage: *usage,
    }))
}

fn run(wire: &mut Wire) -> io::Result<()> {
    let mut vm = Vm::new();
    let mut registry = Registry::default();
    let mut results = Results::default();
    let mut usage = RunnerUsage {
        max_evaluations: 10_000,
        max_sources: 1024 * 1024 * 1024,
        ..RunnerUsage::default()
    };
    wire.send(ChildMessage::Ready {
        protocol_version: RUNNER_PROTOCOL_VERSION,
        runner: RunnerIdentity {
            id: "monty-repl".into(),
            program_format: "python".into(),
            submission_ids: true,
            additive_bindings: true,
            mounted_preludes: true,
        },
    })?;
    loop {
        let frame = wire.read()?;
        let ParentMessage::Execute {
            run_id,
            program,
            inputs,
            bindings,
            preludes,
        } = frame
        else {
            if matches!(frame, ParentMessage::Shutdown) {
                return Ok(());
            }
            return Err(io::Error::other("Expected execute or shutdown"));
        };
        if run_id.is_empty()
            || program.format != "python"
            || program.source.len() > MAX_SOURCE_BYTES
            || serde_json::to_vec(&inputs)?.len() > MAX_INPUTS_BYTES
        {
            return Err(io::Error::other("Invalid Monty program"));
        }
        if let Some(reason) = registry.sync(&mut vm, bindings, preludes)? {
            wire.send(ChildMessage::Complete {
                run_id,
                ok: false,
                value: Default::default(),
                error: Some(vm::error(reason)),
                usage: Some(usage),
            })?;
            continue;
        }
        let op = program
            .repl
            .ok_or_else(|| io::Error::other("Missing REPL operation"))?;
        let result = match op {
            RunnerReplOp::Eval { submission_id } => {
                charge(&mut usage, &program.source)?;
                let bridge = Bridge {
                    wire,
                    run: &run_id,
                    inputs: &inputs,
                    results: &results,
                    records: registry.records(),
                    routes: &registry.routes,
                };
                vm.eval(&program.source, bridge)?.map(|value| {
                    results.reply(value, submission_id, registry.records(), |kind| {
                        registry
                            .mounts
                            .iter()
                            .flat_map(|p| &p.preview_kinds)
                            .any(|k| k == kind)
                    })
                })
            }
            _ => metadata::inspect(&mut vm, &registry, op).map_err(vm::error),
        };
        let (value, error) = match result {
            Ok(value) => (value, None),
            Err(e) => (Default::default(), Some(e)),
        };
        wire.send(ChildMessage::Complete {
            run_id,
            ok: error.is_none(),
            value,
            error,
            usage: Some(usage),
        })?;
    }
}

fn main() -> io::Result<()> {
    let (input, output) = process_setup::private_protocol()?;
    process_setup::resource_limits()?;
    monty_alloc::set_hard_limit(monty_types::memory_limit_with_headroom(
        Some(vm::MEMORY),
        false,
    ))
    .map_err(io::Error::other)?;
    match std::env::args().nth(1).as_deref() {
        Some(MountedPrelude::CHECK_FLAG) => mounts::one_shot(input, output, true),
        Some(RoomComputation::FLAG) => mounts::one_shot(input, output, false),
        Some(_) => Err(io::Error::other("Unexpected argument")),
        None => {
            let mut wire = Wire::new(input, output);
            let result = run(&mut wire);
            if let Err(e) = &result {
                let budget = e
                    .get_ref()
                    .and_then(|e| e.downcast_ref::<BudgetExceeded>())
                    .copied();
                let _ = wire.send(ChildMessage::Fatal {
                    error: vm::error(e),
                    budget,
                });
            }
            result
        }
    }
}
