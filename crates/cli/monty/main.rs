//! Private NDJSON worker. Only this binary installs Monty's process allocator.
mod bindings;
mod bridge;
#[path = "../checkpoint_io.rs"]
mod checkpoint_io;
mod image;
mod metadata;
mod modules;
mod mounts;
#[path = "../process_setup.rs"]
mod process_setup;
mod records;
mod sdk;
mod size;
mod values;
mod vm;

use bindings::Registry;
use bridge::{Bridge, Wire};
use cant_protocol::runner::{
    BudgetExceeded, BudgetKind, CheckpointMode, ChildMessage, MountedPrelude, ParentMessage,
    RoomComputation, RunnerIdentity, RunnerReplOp, RunnerUsage, SerializedError, MAX_INPUTS_BYTES,
    MAX_SOURCE_BYTES, RUNNER_PROTOCOL_VERSION,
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

fn run(
    wire: &mut Wire,
    inherited: Option<image::Inherited>,
    memory_bytes: usize,
) -> io::Result<()> {
    let mut vm = Vm::new_with_memory(memory_bytes);
    let mut registry = Registry::default();
    let mut results = Results::default();
    let mut last_submission: u64 = 0;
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
            project_modules: true,
        },
    })?;
    let mut images = if let Some(port) = inherited {
        Some(
            port.admit(
                &mut vm,
                &mut registry,
                &mut usage,
                &mut last_submission,
                memory_bytes,
            )
            .map_err(|_| io::Error::other("Monty checkpoint admission failed"))?,
        )
    } else {
        None
    };
    loop {
        let frame = wire.read()?;
        let (run_id, program, inputs, bindings, preludes, modules, checkpoint) = match frame {
            ParentMessage::Execute {
                run_id,
                program,
                inputs,
                bindings,
                preludes,
                modules,
                checkpoint,
            } => (
                run_id, program, inputs, bindings, preludes, modules, checkpoint,
            ),
            ParentMessage::Checkpoint { run_id } => {
                let Some(port) = &mut images else {
                    return Err(io::Error::other(
                        "Checkpoint requested without checkpoint port",
                    ));
                };
                port.begin_checkpoint(&run_id)?;
                port.save(&mut vm, &registry, usage, last_submission)
                    .map_err(|_| io::Error::other("Monty checkpoint transfer failed"))?;
                continue;
            }
            ParentMessage::Shutdown => return Ok(()),
            _ => return Err(io::Error::other("Expected execute, checkpoint or shutdown")),
        };
        if run_id.is_empty()
            || program.format != "python"
            || program.source.len() > MAX_SOURCE_BYTES
            || serde_json::to_vec(&inputs)?.len() > MAX_INPUTS_BYTES
        {
            return Err(io::Error::other("Invalid Monty program"));
        }
        let op = program
            .repl
            .ok_or_else(|| io::Error::other("Missing REPL operation"))?;
        let is_eval = matches!(op, RunnerReplOp::Eval { .. });
        if let Some(port) = &mut images {
            if let RunnerReplOp::Eval { submission_id, .. } = op {
                let id = submission_id
                    .filter(|&id| id > 0)
                    .ok_or_else(|| io::Error::other("Missing Monty submission ID"))?;
                if id <= last_submission {
                    return Err(io::Error::other("Non-increasing Monty submission ID"));
                }
                last_submission = id;
                port.begin(&run_id)?;
            } else {
                port.note_readonly(&run_id)?;
            }
        }
        let result = if let Some(reason) = registry.sync(&mut vm, bindings, preludes)? {
            Err(vm::error(reason))
        } else {
            let catalog = modules::Catalog::new(&mut vm, &registry, &modules)?;
            match op {
                RunnerReplOp::Eval {
                    submission_id,
                    return_json,
                } => {
                    charge(&mut usage, &program.source)?;
                    match registry.modules.prepare(
                        &mut vm,
                        &registry.sdk.pin,
                        &catalog,
                        &program.source,
                    ) {
                        Err(reason) => Err(vm::error(reason)),
                        Ok(source) => {
                            let bridge = Bridge {
                                wire,
                                run: &run_id,
                                inputs: &inputs,
                                results: &results,
                                records: registry.records(),
                                routes: &registry.routes,
                            };
                            match vm.eval(source, bridge)? {
                                Ok(value) if return_json => {
                                    let converted =
                                        values::Budget::with_records(registry.records())
                                            .json(value.as_ref());
                                    match converted.and_then(|json_val| {
                                        let size = serde_json::to_vec(&json_val)
                                            .map_err(|e| e.to_string())?
                                            .len();
                                        if size > (1 << 20) {
                                            Err(format!(
                                                "Script JSON result exceeds {}-byte limit",
                                                1usize << 20
                                            ))
                                        } else {
                                            Ok(json_val)
                                        }
                                    }) {
                                        Ok(json_val) => Ok(serde_json::json!({
                                            "kind": "python",
                                            "json": json_val,
                                        })),
                                        Err(message) => Err(SerializedError {
                                            name: "JsonValueError".into(),
                                            message,
                                            stack: None,
                                        }),
                                    }
                                }
                                Ok(value) => {
                                    let mut reply =
                                        results.reply(value, submission_id, registry.records());
                                    catalog.hints(&mut reply);
                                    Ok(reply)
                                }
                                Err(e) => Err(e),
                            }
                        }
                    }
                }
                _ => metadata::inspect(&mut vm, &registry, &catalog, op).map_err(vm::error),
            }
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
        if is_eval {
            if let Some(port) = &mut images {
                match checkpoint {
                    CheckpointMode::Inline => {
                        port.save(&mut vm, &registry, usage, last_submission)
                            .map_err(|_| io::Error::other("Monty checkpoint transfer failed"))?;
                    }
                    CheckpointMode::Deferred => {
                        port.mark_deferred();
                    }
                }
            }
        }
    }
}

fn main() -> io::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let one_shot = match (args.next(), args.next()) {
        (Some(flag), None) if flag == MountedPrelude::CHECK_FLAG => Some(true),
        (Some(flag), None) if flag == RoomComputation::FLAG => Some(false),
        _ => None,
    };
    let inherited = if one_shot.is_some() {
        None
    } else {
        image::inherited()?
    };
    let (input, output) = process_setup::private_protocol()?;
    let memory_bytes = process_setup::configured_live_memory_mb()
        .map(|mb| (mb as usize).saturating_mul(1024 * 1024))
        .unwrap_or(vm::MEMORY);
    process_setup::resource_limits()?;
    monty_alloc::set_hard_limit(monty_types::memory_limit_with_headroom(
        Some(memory_bytes),
        false,
    ))
    .map_err(io::Error::other)?;
    match one_shot {
        Some(check) => mounts::one_shot(input, output, check),
        None => {
            let mut wire = Wire::new(input, output);
            let result = run(&mut wire, inherited, memory_bytes);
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
