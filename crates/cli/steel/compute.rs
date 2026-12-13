//! One invocation per process; never install a bridge, history, or host bindings.
use crate::{json, linux_seccomp, prelude, process_setup};
use cant_protocol::runner::{RoomComputation, DEFAULT_MAX_PROTOCOL_BYTES, MAX_SOURCE_BYTES};
use std::{
    fs::File,
    io::{Read, Write},
};
use steel::steel_vm::engine::Engine;

pub fn run(input: File, mut output: File) -> Result<(), Box<dyn std::error::Error>> {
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
    let RoomComputation { source, state } = serde_json::from_slice(&bytes)?;
    if source.len() > MAX_SOURCE_BYTES || !RoomComputation::valid_state(&state) {
        return Err("Invalid computation".into());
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
    let bytes = serde_json::to_vec(&json::to_json(&result)?)?;
    if bytes.len() > RoomComputation::MAX_RESULT_BYTES {
        return Err("Oversized result".into());
    }
    output.write_all(&bytes)?;
    Ok(())
}
