//! A workspace uses one immutable prelude snapshot. The host changes
//! generations before sending an updated set, never replaying guest code.
use crate::{
    bindings::reserved,
    values::{python, Budget},
    vm::Vm,
};
use cant_protocol::runner::{
    MountedPrelude, PreludeCheck, RoomComputation, DEFAULT_MAX_PROTOCOL_BYTES,
    MAX_PRELUDE_SOURCE_BYTES, MAX_SOURCE_BYTES,
};
use monty_types::NamedValues;
use ruff_python_ast::{Expr, Stmt};
use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, Read, Write},
};

pub fn install(
    vm: &mut Vm,
    mounts: &[MountedPrelude],
    mut taken: BTreeSet<String>,
) -> io::Result<()> {
    taken.extend(reserved());
    for mount in mounts {
        if mount.language != "monty" || mount.source.len() > MAX_PRELUDE_SOURCE_BYTES {
            return Err(io::Error::other("Invalid Monty prelude"));
        }
        // No top-level effects, including decorators and computed defaults.
        let ast = ruff_python_parser::parse_module(&mount.source).map_err(io::Error::other)?;
        let mut names = BTreeSet::new();
        for stmt in &ast.syntax().body {
            let Stmt::FunctionDef(def) = stmt else {
                return Err(io::Error::other("Expected Monty function definitions"));
            };
            if !def.decorator_list.is_empty()
                || def.type_params.is_some()
                || def.returns.is_some()
                || def.parameters.iter().any(|p| p.annotation().is_some())
                || def
                    .parameters
                    .iter_non_variadic_params()
                    .any(|p| p.default().is_some_and(|d| !d.is_literal_expr()))
            {
                return Err(io::Error::other(
                    "Expected plain definitions with literal defaults",
                ));
            }
            let name = def.name.as_str();
            // The host reserves public exports before projecting adapters. Private
            // definitions must live outside both native and escaped spellings.
            if !mount.exports.iter().any(|e| e.name == name)
                && (!name.starts_with('_') || name.starts_with("_cap_"))
            {
                return Err(io::Error::other(
                    "Private Monty definitions need an underscore prefix",
                ));
            }
            if !taken.insert(name.to_string()) {
                return Err(io::Error::other("Reserved or duplicate prelude name"));
            }
            names.insert(name);
        }
        if names.is_empty()
            || mount
                .exports
                .iter()
                .any(|e| !names.contains(e.name.as_str()))
        {
            return Err(io::Error::other("Missing Monty prelude definition"));
        }
        vm.isolated(&mount.source, NamedValues::new())?;
    }
    Ok(())
}

pub fn one_shot(input: File, mut output: File, check: bool) -> io::Result<()> {
    let mut bytes = Vec::new();
    input
        .take(DEFAULT_MAX_PROTOCOL_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > DEFAULT_MAX_PROTOCOL_BYTES {
        return Err(io::Error::other("Oversized computation"));
    }
    let mut vm = Vm::new();
    if check {
        let request: PreludeCheck = serde_json::from_slice(&bytes)?;
        let mut mounts = vec![request.candidate];
        mounts.extend(request.siblings);
        install(&mut vm, &mounts, request.reserved.into_iter().collect())?;
        return output.write_all(b"true");
    }
    let RoomComputation {
        language,
        source,
        state,
        preludes,
    } = serde_json::from_slice(&bytes)?;
    if language != "monty"
        || source.len() > MAX_SOURCE_BYTES
        || !RoomComputation::valid_state(&state)
    {
        return Err(io::Error::other("Invalid computation"));
    }
    let parsed = ruff_python_parser::parse_expression(source.trim()).map_err(io::Error::other)?;
    if !matches!(parsed.syntax().body.as_ref(), Expr::Lambda(_)) {
        return Err(io::Error::other("Expected one lambda"));
    }
    install(&mut vm, &preludes, BTreeSet::new())?;
    let mut input = NamedValues::new();
    input.push("__cant_state", python(state));
    let result = vm.isolated(&format!("(\n{source}\n)(__cant_state)"), input)?;
    let data = Budget::new()
        .json(result.as_ref())
        .map_err(io::Error::other)?;
    let bytes = serde_json::to_vec(&data)?;
    if bytes.len() > RoomComputation::MAX_RESULT_BYTES {
        return Err(io::Error::other("Oversized result"));
    }
    output.write_all(&bytes)
}
