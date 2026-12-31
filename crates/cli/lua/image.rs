//! Only the inherited, peer-verified side channel can supply native bytecode.
use crate::{
    checkpoint_io::{executable_sha256, invalid, receive_raw_start, SessionChannel},
    mounts,
};
use cant_lua_vm::{Mode, SaveIssue, SnapshotLimits, Vm};
use cant_protocol::runner::{
    checkpoint::{Accepted, Issue, Offer, Outcome, Transfer, MAX_BODY_HARD, VERSION},
    MountedPrelude,
};
use sha2::{Digest, Sha256};
use std::{
    io,
    os::unix::net::UnixStream,
    time::{Duration, Instant},
};

pub fn admit(
    socket: UnixStream,
    vm: &mut Vm,
    frozen: &mut Option<Vec<MountedPrelude>>,
    submission: &mut u64,
) -> io::Result<SessionChannel> {
    let mut wire = Transfer::new(&socket, Instant::now() + Duration::from_secs(30));
    let offer = Offer {
        version: VERSION,
        executable: executable_sha256()?,
        stamp: Sha256::new()
            .chain_update(b"cant-lua-image-v1\0")
            .chain_update(Vm::image_abi())
            .finalize()
            .into(),
    };
    wire.send(&offer)?;
    let start = receive_raw_start(&mut wire, offer)?;
    let rows: Vec<MountedPrelude> = serde_json::from_slice(&start.preamble)?;
    let (mounts, bytes) = cant_host::sessions::encode_mounts(&rows).map_err(|_| invalid())?;
    if bytes != start.preamble || mounts != start.mounts || start.frontier.serial != 0 {
        return Err(invalid());
    }
    mounts::install(vm, &rows, Mode::Live)?;
    if !start.body.is_empty() {
        // SAFETY: only the trusted parent can write this private socket. It has
        // authenticated the exact bytes, image ABI and ordered mount identity.
        unsafe {
            vm.restore_verified_with_limits(
                &start.body,
                SnapshotLimits {
                    max_image_bytes: MAX_BODY_HARD,
                    ..Default::default()
                },
            )
        }
        .map_err(|_| invalid())?;
    }
    *frozen = Some(rows);
    *submission = start.frontier.submission;
    wire.send(&Accepted {
        launch: start.launch,
        frontier: start.frontier,
        mounts,
    })?;
    Ok(SessionChannel::new(
        socket,
        start.launch,
        start.frontier.attempt,
        start.max_body,
    ))
}

pub fn save(port: &mut SessionChannel, vm: &mut Vm, submission: u64) -> io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    let l = SnapshotLimits {
        max_image_bytes: port.max_body(),
        ..Default::default()
    };
    let (outcome, bytes, approx) = match vm.snapshot_with_limits(l) {
        Ok(snapshot) => {
            let bytes = snapshot.into_bytes();
            let n = bytes.len();
            (Outcome::Image { length: n as u32 }, bytes, n as u64)
        }
        Err(issue) => {
            let mut top_bindings: Vec<_> = vm
                .inspect()
                .unwrap_or_default()
                .into_iter()
                .filter(|b| b.name.len() <= 128)
                .map(|b| (b.name, b.approx_bytes))
                .collect();
            let approx_bytes = top_bindings.iter().map(|b| b.1).sum();
            top_bindings.sort_by_key(|b| std::cmp::Reverse(b.1));
            top_bindings.truncate(5);
            let issue = match issue {
                SaveIssue::LimitBytes => Issue::LimitBytes {
                    limit_bytes: l.max_image_bytes as _,
                    approx_bytes,
                    top_bindings,
                },
                SaveIssue::LimitNodes => Issue::LimitNodes {
                    limit_nodes: l.max_nodes as _,
                    top_bindings,
                },
                SaveIssue::LimitSlots => Issue::LimitSlots {
                    limit_slots: l.max_slots as _,
                    top_bindings,
                },
                SaveIssue::LimitDepth => Issue::LimitDepth {
                    binding: None,
                    limit_depth: l.max_depth as _,
                },
                SaveIssue::LimitDefs => Issue::LimitDefsOrEnvs {
                    kind: "defs".into(),
                    limit: l.max_defs as _,
                },
                SaveIssue::Unsupported { binding, detail } => Issue::Unsupported {
                    binding: (binding.len() <= 128).then_some(binding),
                    detail,
                },
                SaveIssue::Runtime(detail) => Issue::Unsupported {
                    binding: None,
                    detail,
                },
                _ => return Err(invalid()),
            };
            (Outcome::Unavailable(issue), Vec::new(), approx_bytes)
        }
    };
    // No callable serials cross a Lua image: saved wrappers are retired stubs.
    port.send_report(deadline, 0, submission, outcome, approx, &bytes)
}
