//! One immutable set per VM. Validate the complete set before serving one
//! cached in-memory module per root. These imports need no resolver during eval.
mod module;

use crate::{
    bindings::reserved,
    records::Records,
    values::{python, Budget},
    vm::Vm,
};
use cant_protocol::runner::{
    MountedPrelude, PreludeCheck, RoomComputation, DEFAULT_MAX_PROTOCOL_BYTES,
    MAX_PRELUDE_SOURCE_BYTES, MAX_SOURCE_BYTES,
};
use module::Module;
use monty_types::{BuiltinsFunctions, MontyObject, NamedValues};
use ruff_python_ast::Expr;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, Read, Write},
};

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct MountedRoleMeta {
    pub path: String,
    pub role: String,
    pub preview_kinds: Vec<String>,
}

pub fn install(
    vm: &mut Vm,
    mounts: &[MountedPrelude],
    mut taken: BTreeSet<String>,
    records: &mut Records,
    pin: Option<&str>,
) -> io::Result<Vec<MountedRoleMeta>> {
    if mounts.is_empty() {
        return Ok(Vec::new());
    }
    taken.extend(reserved());
    taken.extend(monty::builtin_module_names().into_iter().map(String::from));
    taken.extend(
        crate::stdlib::MODULES
            .iter()
            .map(|(name, _)| name.split('.').next().unwrap().to_owned()),
    );
    let mut modules = BTreeMap::<&str, Module>::new();
    for mount in mounts {
        if mount.language != "monty"
            || mount.source.len() > MAX_PRELUDE_SOURCE_BYTES
            || mount.exports.len() > 128
        {
            return Err(io::Error::other("Invalid Monty prelude"));
        }
        let root = mount
            .exports
            .first()
            .and_then(|e| e.name.split_once('.'))
            .map(|(root, _)| root)
            .ok_or_else(|| {
                io::Error::other("Republish with qualified Monty exports, e.g. demo.card")
            })?;
        modules.entry(root).or_default().add(root, mount)?;
    }
    for (root, module) in &modules {
        for name in std::iter::once(*root).chain(module.children.keys().copied()) {
            if !taken.insert(name.to_owned()) {
                return Err(io::Error::other(format!(
                    "Reserved or conflicting prelude global: {name}"
                )));
            }
        }
    }
    // Charge and compile the exact same generated modules in --check-prelude,
    // --room-compute and interactive workspaces. Only the latter keeps the
    // class and callable roots pinned after bootstrap for recall and metadata.
    let setup = match pin {
        Some(pin) => {
            format!("import {pin} as _cant_pin\n_cant_bank = _cant_pin._members\n_cant_pin = None")
        }
        None => "_cant_bank = []\n_cant_restore = None".to_owned(),
    };
    vm.isolated(&setup, NamedValues::new())?;
    let mut remaining = DEFAULT_MAX_PROTOCOL_BYTES;
    let mut roles = Vec::new();
    for (root, module) in modules {
        roles.extend(module.publish(vm, root, records, &mut remaining)?);
    }
    vm.isolated("_cant_bank = _cant_check = None", NamedValues::new())?;
    Ok(roles)
}

/// Probe the pinned module and original namespace objects only. In particular,
/// a user replacement for a child is never the receiver of a lookup here.
pub fn owned(vm: &mut Vm, pin: &str) -> io::Result<BTreeSet<String>> {
    let mut args = NamedValues::new();
    args.push(
        "_cant_getattr",
        MontyObject::builtin_function(BuiltinsFunctions::Getattr),
    );
    let names=vm.isolated(&format!(r#"import {pin} as _cant_pin
_cant_check = [path for path, parent, name, original in _cant_pin._members if _cant_getattr(parent, name, None) is original]
_cant_pin = None
_cant_check"#),args)?;
    let invalid = || io::Error::other("Invalid mounted ownership probe");
    names
        .as_ref()
        .items()
        .ok_or_else(invalid)?
        .iter()
        .map(|item| item.as_str().map(String::from).ok_or_else(invalid))
        .collect()
}

pub fn one_shot(input: File, mut output: File, check: bool) -> io::Result<()> {
    let mut bytes = Vec::new();
    input
        .take(DEFAULT_MAX_PROTOCOL_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > DEFAULT_MAX_PROTOCOL_BYTES {
        return Err(io::Error::other("Oversized computation"));
    }
    let mut vm = Vm::one_shot();
    let mut records = Records::default();
    if check {
        let request: PreludeCheck = serde_json::from_slice(&bytes)?;
        let mut mounts = vec![request.candidate];
        mounts.extend(request.siblings);
        install(
            &mut vm,
            &mounts,
            request.reserved.into_iter().collect(),
            &mut records,
            None,
        )?;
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
    install(&mut vm, &preludes, BTreeSet::new(), &mut records, None)?;
    let mut input = NamedValues::new();
    input.push("__cant_state", python(state));
    let result = vm.isolated(&format!("(\n{source}\n)(__cant_state)"), input)?;
    let data = Budget::with_records(&records)
        .json(result.as_ref())
        .map_err(io::Error::other)?;
    let bytes = serde_json::to_vec(&data)?;
    if bytes.len() > RoomComputation::MAX_RESULT_BYTES {
        return Err(io::Error::other("Oversized result"));
    }
    output.write_all(&bytes)
}
