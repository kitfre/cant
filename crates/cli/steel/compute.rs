//! One invocation per process; never install a bridge, history, or host bindings.
use crate::{json, linux_seccomp, prelude, process_setup};
use cant_protocol::runner::{
    MountedPrelude, RoomComputation, DEFAULT_MAX_PROTOCOL_BYTES, MAX_PRELUDE_SOURCE_BYTES,
    MAX_SOURCE_BYTES,
};
use std::{
    fs::File,
    io::{Read, Write},
};
use steel::steel_vm::engine::Engine;

pub fn run(input: File, mut output: File, check: bool) -> Result<(), Box<dyn std::error::Error>> {
    process_setup::resource_limits()?;
    let mut engine = Engine::new_sandboxed();
    linux_seccomp::install_filter(false)?;
    engine.register_value("inputs", json::from_json(&serde_json::json!({}))?);
    prelude::install(&mut engine)?;

    let mut bytes = Vec::new();
    input
        .take(DEFAULT_MAX_PROTOCOL_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > DEFAULT_MAX_PROTOCOL_BYTES {
        return Err("Oversized computation".into());
    }
    if check {
        let p: MountedPrelude = serde_json::from_slice(&bytes)?;
        if p.source.len() > MAX_PRELUDE_SOURCE_BYTES || p.language != "steel" {
            return Err("Invalid prelude".into());
        }
        let defined = |engine: &Engine, name: &str| {
            engine.global_exists(name) || engine.in_scope_macros().contains_key(&name.into())
        };
        if p.exports.iter().any(|e| defined(&engine, &e.name)) {
            return Err("Cannot claim built-in exports".into());
        }
        engine.compile_and_run_raw_program(p.source)?;
        if p.exports.iter().any(|e| !defined(&engine, &e.name)) {
            return Err("Missing prelude export".into());
        }
        output.write_all(b"true")?;
        return Ok(());
    }
    let RoomComputation {
        source,
        state,
        preludes,
    } = serde_json::from_slice(&bytes)?;
    if source.len() > MAX_SOURCE_BYTES || !RoomComputation::valid_state(&state) {
        return Err("Invalid computation".into());
    }
    for p in preludes {
        engine.compile_and_run_raw_program(p.source)?;
    }
    // room/share stores a lambda expression. Never interpolate state into guest code.
    let mut values = engine.compile_and_run_raw_program(source)?;
    // Steel lifts nested component lambdas to definitions, contributing a
    // leading Void per lifted function even for one source expression.
    let function = values.pop().ok_or("Expected a function")?;
    if !values.iter().all(|v| matches!(v, steel::SteelVal::Void)) {
        return Err("Expected one function".into());
    }
    let result = engine.call_function_with_args(function, vec![json::from_json(&state)?])?;
    let bytes = json::bounded_json(&result).ok_or("Invalid or oversized result")?;
    output.write_all(&bytes)?;
    Ok(())
}
