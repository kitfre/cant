//! One request in a fresh Pure VM. No interactive registry or image port.
use crate::{mounts::Frozen, values};
use cant_janet_vm::{Mode, Vm};
use cant_lang_janet::JANET;
use cant_protocol::runner::{RoomComputation, MAX_SOURCE_BYTES};
use std::io::{self, Write};

pub fn run(request: RoomComputation, mut output: impl Write) -> io::Result<()> {
    let RoomComputation {
        language,
        source,
        state,
        preludes,
    } = request;
    if language != JANET.id
        || source.len() > MAX_SOURCE_BYTES
        || !RoomComputation::valid_state(&state)
    {
        return Err(io::Error::other("Invalid Janet computation"));
    }
    let state = values::state(state)?;
    let mounts = Frozen::new(preludes)?;
    let mut vm = Vm::new_sandboxed().map_err(io::Error::other)?;
    mounts.install(&mut vm, Mode::Pure)?;
    let result = vm.compute(&source, &state).map_err(io::Error::other)?;
    output.write_all(&values::computation(result)?)
}
