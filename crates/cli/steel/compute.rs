//! One invocation per process; never install a bridge, history, or host bindings.
use crate::{json, prelude, process_setup, repl::mounts::install_checked};
use cant_protocol::runner::{
    PreludeCheck, RoomComputation, DEFAULT_MAX_PROTOCOL_BYTES, MAX_SOURCE_BYTES,
};
use std::{
    fs::File,
    io::{Read, Write},
};
use steel::steel_vm::engine::Engine;

pub fn run(input: File, mut output: File, check: bool) -> Result<(), Box<dyn std::error::Error>> {
    process_setup::resource_limits()?;
    let mut engine = Engine::new_sandboxed();
    engine.register_value("inputs", json::from_json(&serde_json::json!({}))?);
    prelude::install(&mut engine)?;

    let mut bytes = Vec::new();
    input
        .take(DEFAULT_MAX_PROTOCOL_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > DEFAULT_MAX_PROTOCOL_BYTES {
        return Err("Oversized computation".into());
    }
    let mut reserved = cant_lang_steel::catalog::native_reservations();
    if check {
        let request: PreludeCheck = serde_json::from_slice(&bytes)?;
        reserved.extend(request.reserved);
        install_checked(&mut engine, request.candidate, &reserved)?;
        for sibling in request.siblings {
            install_checked(&mut engine, sibling, &reserved)?;
        }
        output.write_all(b"true")?;
        return Ok(());
    }
    let RoomComputation {
        language,
        source,
        state,
        preludes,
    } = serde_json::from_slice(&bytes)?;
    if language != cant_protocol::daemon::STEEL
        || source.len() > MAX_SOURCE_BYTES
        || !RoomComputation::valid_state(&state)
    {
        return Err("Invalid computation".into());
    }
    for p in preludes {
        install_checked(&mut engine, p, &reserved)?;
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
