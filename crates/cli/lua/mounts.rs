use cant_host::sessions::validate_mounts;
use cant_lang_lua::LUA;
use cant_lua_vm::{Mode, Mount, Vm};
use cant_protocol::runner::{MountedPrelude, PreludeCheck, RoomComputation, MAX_SOURCE_BYTES};
use std::io::{self, Write};

pub fn install(vm: &mut Vm, rows: &[MountedPrelude], mode: Mode) -> io::Result<()> {
    validate_mounts(LUA, rows).map_err(io::Error::other)?;
    for export in rows.iter().flat_map(|m| &m.exports) {
        let (root, field) = export.name.split_once('.').unwrap(); // checked by validate_mounts
        if cant_lang_lua::reserved(root)
            || matches!(root, "host_json" | "modules" | "tools")
            || cant_lang_lua::keyword(field)
        {
            return Err(io::Error::other("reserved Lua export"));
        }
    }
    let exports: Vec<Vec<_>> = rows
        .iter()
        .map(|row| {
            row.exports
                .iter()
                .map(|e| e.name.split_once('.').unwrap().1)
                .collect()
        })
        .collect();
    let mounts: Vec<_> = rows
        .iter()
        .zip(&exports)
        .map(|(row, exports)| Mount {
            name: row.exports[0].name.split_once('.').unwrap().0,
            source: &row.source,
            exports,
        })
        .collect();
    vm.install_mounts(&mounts, mode).map_err(io::Error::other)
}
pub fn check(req: PreludeCheck, mut out: impl Write) -> io::Result<()> {
    let PreludeCheck {
        candidate,
        mut siblings,
        reserved,
    } = req;
    if candidate.exports.iter().any(|e| {
        reserved
            .iter()
            .any(|s| s == e.name.split('.').next().unwrap())
    }) {
        return Err(io::Error::other("reserved Lua mount"));
    }
    if !siblings.is_empty() {
        install(
            &mut crate::new_vm()?,
            std::slice::from_ref(&candidate),
            Mode::Pure,
        )?;
    }
    siblings.push(candidate);
    siblings.sort_by(|a, b| a.name.cmp(&b.name));
    install(&mut crate::new_vm()?, &siblings, Mode::Pure)?;
    out.write_all(b"true")
}
pub fn compute(req: RoomComputation, mut out: impl Write) -> io::Result<()> {
    if req.language != LUA.id
        || req.source.len() > MAX_SOURCE_BYTES
        || !RoomComputation::valid_state(&req.state)
    {
        return Err(io::Error::other("invalid Lua computation"));
    }
    let mut vm = crate::new_vm()?;
    install(&mut vm, &req.preludes, Mode::Pure)?;
    let value = vm
        .room_compute(&req.source, &req.state)
        .map_err(io::Error::other)?;
    let bytes = serde_json::to_vec(&value)?;
    if bytes.len() > RoomComputation::MAX_RESULT_BYTES {
        return Err(io::Error::other("oversized computation result"));
    }
    out.write_all(&bytes)
}
