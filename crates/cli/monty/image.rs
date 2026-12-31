//! Private, one-shot checkpoint admission and save channel from the trusted
//! direct launcher only. Never exposed to guest Python code or JSONL stdio.
use crate::{
    bindings::Registry,
    checkpoint_io::{
        executable_sha256, inherited_socket, invalid, receive_raw_start, RawStart, SessionChannel,
    },
    mounts::MountedRoleMeta,
    size,
    vm::Vm,
};
use cant_host::sessions::{encode_mounts, validate_mounts};
use cant_protocol::runner::{
    checkpoint::{Accepted, Issue, Offer, Outcome, Transfer, MAX_BODY_HARD, VERSION},
    MountedPrelude, RunnerUsage,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io,
    os::unix::net::UnixStream,
    time::{Duration, Instant},
};

const BODY_MAGIC: &[u8; 8] = b"CMTYCKP1";

#[derive(Serialize, Deserialize)]
pub struct CheckpointMeta {
    pub pin: String,
    pub baseline: BTreeMap<String, String>,
    pub mounted_roles: Vec<MountedRoleMeta>,
    #[serde(default)]
    pub modules: crate::modules::Modules,
    pub active_roots: Vec<String>,
    pub usage: RunnerUsage,
}

pub struct Inherited(UnixStream);

pub fn inherited() -> io::Result<Option<Inherited>> {
    Ok(inherited_socket()?.map(Inherited))
}

fn offer() -> io::Result<Offer> {
    let executable = executable_sha256()?;
    Ok(Offer {
        version: VERSION,
        executable,
        stamp: stamp(crate::stdlib::MODULES)?,
    })
}

fn stamp(modules: &[(&str, &str)]) -> io::Result<[u8; 32]> {
    let bank = cant_lang_monty::sdk::bank().map_err(io::Error::other)?;
    let mut hasher = Sha256::new();
    hasher.update(b"cant-monty-image-v2\0");
    hasher.update(BODY_MAGIC);
    hasher.update(monty::DUMP_VERSION.to_le_bytes());
    hasher.update(monty::MIN_SUPPORTED_DUMP_VERSION.to_le_bytes());
    for part in [
        bank.module.as_bytes(),
        bank.public.as_bytes(),
        bank.samples.as_bytes(),
        crate::sdk::HELPERS.as_bytes(),
        crate::values::RESTORE.as_bytes(),
    ]
    .into_iter()
    .chain(
        modules
            .iter()
            .flat_map(|(name, source)| [name.as_bytes(), source.as_bytes()]),
    ) {
        hasher.update((part.len() as u64).to_le_bytes());
        hasher.update(part);
    }
    Ok(hasher.finalize().into())
}

pub struct Channel {
    io: SessionChannel,
    memory_bytes: usize,
}

fn receive_start(
    wire: &mut Transfer<'_>,
    identity: Offer,
) -> io::Result<(Accepted, Vec<MountedPrelude>, Vec<u8>, usize)> {
    let RawStart {
        launch,
        frontier,
        mounts: expected_mounts,
        preamble,
        body,
        max_body,
    } = receive_raw_start(wire, identity)?;
    let records: Vec<MountedPrelude> = serde_json::from_slice(&preamble).map_err(|_| invalid())?;
    validate_mounts(cant_lang_monty::MONTY, &records).map_err(|_| invalid())?;
    let (mounts, canonical) = encode_mounts(&records).map_err(|_| invalid())?;
    if canonical != preamble || mounts != expected_mounts {
        return Err(invalid());
    }
    Ok((
        Accepted {
            launch,
            frontier,
            mounts,
        },
        records,
        body,
        max_body,
    ))
}

fn decode_body(body: &[u8]) -> io::Result<(CheckpointMeta, &[u8])> {
    if body.len() < 12 || &body[..8] != BODY_MAGIC {
        return Err(invalid());
    }
    let meta_len = u32::from_be_bytes([body[8], body[9], body[10], body[11]]) as usize;
    let payload_start = 12usize.checked_add(meta_len).ok_or_else(invalid)?;
    if payload_start >= body.len() {
        return Err(invalid());
    }
    let meta: CheckpointMeta =
        serde_json::from_slice(&body[12..payload_start]).map_err(|_| invalid())?;
    Ok((meta, &body[payload_start..]))
}

/// Temporarily raises the `monty-alloc` hard limit while a checkpoint buffer is
/// allocated and transferred, then restores the configured worker limit on drop.
struct HardLimitGuard {
    memory_bytes: usize,
}

impl HardLimitGuard {
    fn enter(memory_bytes: usize, extra_bytes: usize) -> Self {
        let boosted = monty_types::memory_limit_with_headroom(
            Some(memory_bytes.saturating_add(extra_bytes)),
            false,
        );
        let _ = monty_alloc::set_hard_limit(boosted);
        Self { memory_bytes }
    }
}

impl Drop for HardLimitGuard {
    fn drop(&mut self) {
        let normal = monty_types::memory_limit_with_headroom(Some(self.memory_bytes), false);
        let _ = monty_alloc::set_hard_limit(normal);
    }
}

impl Inherited {
    pub fn admit(
        self,
        vm: &mut Vm,
        registry: &mut Registry,
        usage: &mut RunnerUsage,
        submission: &mut u64,
        memory_bytes: usize,
    ) -> io::Result<Channel> {
        // Arm headroom BEFORE receive_start() so allocating up to MAX_BODY_HARD
        // never OOM-kills a restore when live_memory_mb < checkpoint body size.
        let _guard = HardLimitGuard::enter(memory_bytes, MAX_BODY_HARD.saturating_add(16 << 20));
        let mut wire = Transfer::new(&self.0, Instant::now() + Duration::from_secs(30));
        let identity = offer()?;
        wire.send(&identity)?;
        let (accepted, records, body, max_body) = receive_start(&mut wire, identity)?;
        let Accepted {
            launch, frontier, ..
        } = accepted;
        if body.is_empty() {
            drop(body);
            registry.init_fresh(vm, records)?;
            *submission = 0;
        } else {
            let (meta, dump_bytes) = decode_body(&body)?;
            let restored_usage = meta.usage;
            *vm = Vm::restore_state(dump_bytes, memory_bytes)?;
            // Free the raw restore buffer strictly before reconstructing registry,
            // sending Accepted, and dropping HardLimitGuard.
            drop(body);
            registry.restore_from_checkpoint(vm, records, meta, frontier.serial)?;
            *usage = restored_usage;
            *submission = frontier.submission;
        }
        wire.send(&accepted)?;
        drop(_guard);
        Ok(Channel {
            io: SessionChannel::new(self.0, launch, frontier.attempt, max_body),
            memory_bytes,
        })
    }
}

impl Channel {
    pub fn note_readonly(&mut self, run_id: &str) -> io::Result<()> {
        self.io.note_readonly(run_id)
    }

    pub fn begin(&mut self, run_id: &str) -> io::Result<()> {
        self.io.begin(run_id)
    }

    pub fn mark_deferred(&mut self) {
        self.io.mark_deferred();
    }

    pub fn begin_checkpoint(&mut self, run_id: &str) -> io::Result<()> {
        self.io.begin_checkpoint(run_id)
    }

    pub fn save(
        &mut self,
        vm: &mut Vm,
        registry: &Registry,
        usage: RunnerUsage,
        submission: u64,
    ) -> io::Result<()> {
        // Arm headroom for the entire save (probe + dump_state + framing) so dumping
        // up to the live memory budget never OOM-kills a live workspace even if
        // custom objects exceed the heuristic size estimate.
        let max_body = self.io.max_body();
        let extra = self
            .memory_bytes
            .max(max_body.saturating_mul(2))
            .saturating_add(32 << 20);
        let _guard = HardLimitGuard::enter(self.memory_bytes, extra);
        let deadline = Instant::now() + Duration::from_secs(15);
        let meta = registry.checkpoint_meta(usage);
        let meta_bytes = serde_json::to_vec(&meta).map_err(|_| invalid())?;

        let probe = registry
            .user_global_names(vm)
            .and_then(|names| size::estimate_user_globals(vm, &names));
        let (outcome, body, approx_bytes) = match probe {
            Err(err) => (
                Outcome::Unavailable(Issue::Unsupported {
                    binding: None,
                    detail: format!("Monty size probe unavailable: {err}"),
                }),
                Vec::new(),
                0,
            ),
            Ok(sizes) => {
                let top = size::top_bindings(&sizes.per_binding, 3);
                if sizes.approx_bytes > (max_body as u64).saturating_mul(2) {
                    (
                        Outcome::Unavailable(Issue::LimitBytes {
                            limit_bytes: max_body as u64,
                            approx_bytes: sizes.approx_bytes,
                            top_bindings: top,
                        }),
                        Vec::new(),
                        sizes.approx_bytes,
                    )
                } else {
                    match vm.dump_state() {
                        Ok(dump_bytes) => {
                            let total = 12usize
                                .saturating_add(meta_bytes.len())
                                .saturating_add(dump_bytes.len());
                            if total > max_body {
                                drop(dump_bytes);
                                let approx = sizes.approx_bytes.max(total as u64);
                                (
                                    Outcome::Unavailable(Issue::LimitBytes {
                                        limit_bytes: max_body as u64,
                                        approx_bytes: approx,
                                        top_bindings: top,
                                    }),
                                    Vec::new(),
                                    approx,
                                )
                            } else {
                                let mut framed = Vec::with_capacity(total);
                                framed.extend_from_slice(BODY_MAGIC);
                                framed.extend_from_slice(&(meta_bytes.len() as u32).to_be_bytes());
                                framed.extend_from_slice(&meta_bytes);
                                framed.extend_from_slice(&dump_bytes);
                                drop(dump_bytes);
                                let approx = sizes.approx_bytes.max(framed.len() as u64);
                                (
                                    Outcome::Image {
                                        length: framed.len() as u32,
                                    },
                                    framed,
                                    approx,
                                )
                            }
                        }
                        Err(detail) => (
                            Outcome::Unavailable(Issue::Unsupported {
                                binding: None,
                                detail,
                            }),
                            Vec::new(),
                            sizes.approx_bytes,
                        ),
                    }
                }
            }
        };

        let serial = registry.high_water()?;
        self.io
            .send_report(deadline, serial, submission, outcome, approx_bytes, &body)?;
        drop(body);
        drop(_guard);
        Ok(())
    }
}

#[test]
fn stamp_covers_sorted_length_prefixed_stdlib() {
    let modules = crate::stdlib::MODULES;
    assert!(modules.windows(2).all(|pair| pair[0].0 < pair[1].0));
    let expected = stamp(modules).unwrap();
    assert_eq!(expected, stamp(modules).unwrap());
    for i in 0..modules.len() {
        let mut changed = modules.to_vec();
        changed[i].1 = "# changed";
        assert_ne!(expected, stamp(&changed).unwrap());
        changed[i] = ("renamed", modules[i].1);
        assert_ne!(expected, stamp(&changed).unwrap());
    }
    assert_ne!(
        stamp(&[("a", "bc")]).unwrap(),
        stamp(&[("ab", "c")]).unwrap()
    );
}
