//! Private, one-shot checkpoint admission and save channel from the trusted
//! direct launcher only. Never exposed to guest Python code or JSONL stdio.
use crate::{bindings::Registry, mounts::MountedRoleMeta, size, vm::Vm};
use cant_host::sessions::{encode_mounts, validate_mounts};
use cant_protocol::runner::{
    checkpoint::{
        Accepted, Admission, Frontier, Issue, Offer, Outcome, Report, Start, Transfer, FD_ARG,
        MAX_BODY, MAX_BODY_HARD, MAX_MOUNTS, VERSION,
    },
    MountedPrelude, RunnerUsage,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, Read, Write},
    os::{
        fd::{FromRawFd, RawFd},
        unix::net::UnixStream,
    },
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

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}

fn fd_identity(fd: RawFd) -> io::Result<(u64, u64)> {
    let mut st = std::mem::MaybeUninit::<libc::stat>::zeroed();
    // SAFETY: fstat validates fd in the kernel and initializes st on success.
    if unsafe { libc::fstat(fd, st.as_mut_ptr()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let st = unsafe { st.assume_init() };
    #[allow(clippy::unnecessary_cast)]
    Ok((st.st_dev as u64, st.st_ino as u64))
}

fn check_peer(fd: RawFd) -> bool {
    #[cfg(target_os = "linux")]
    {
        let mut peer = libc::ucred {
            pid: 0,
            uid: 0,
            gid: 0,
        };
        let mut len = size_of_val(&peer) as libc::socklen_t;
        // SAFETY: getsockopt validates fd and writes at most len bytes into peer.
        unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&raw mut peer).cast(),
                &mut len,
            ) == 0
                && len as usize == size_of_val(&peer)
                && peer.uid == libc::getuid()
                && peer.pid > 0
                && peer.pid == libc::getppid()
        }
    }
    #[cfg(target_os = "macos")]
    {
        let mut euid: libc::uid_t = 0;
        let mut egid: libc::gid_t = 0;
        let mut peer_pid: libc::pid_t = 0;
        let mut len = size_of_val(&peer_pid) as libc::socklen_t;
        // SAFETY: getpeereid/getsockopt validate fd and write to valid local outputs.
        unsafe {
            libc::getpeereid(fd, &mut euid, &mut egid) == 0
                && euid == libc::geteuid()
                && libc::getsockopt(
                    fd,
                    libc::SOL_LOCAL,
                    libc::LOCAL_PEERPID,
                    (&raw mut peer_pid).cast(),
                    &mut len,
                ) == 0
                && len as usize == size_of_val(&peer_pid)
                && peer_pid > 0
                && peer_pid == libc::getppid()
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let mut euid: libc::uid_t = 0;
        let mut egid: libc::gid_t = 0;
        // SAFETY: getpeereid validates fd and writes to valid local outputs.
        unsafe { libc::getpeereid(fd, &mut euid, &mut egid) == 0 && euid == libc::geteuid() }
    }
}

/// Inspect `--checkpoint-fd=<fd>` BEFORE duplicating stdio so a missing
/// descriptor cannot select one of the protocol pipes.
pub fn inherited() -> io::Result<Option<Inherited>> {
    let mut args = std::env::args_os().skip(1);
    let Some(selector) = args.next() else {
        return Ok(None);
    };
    let fd: RawFd = selector
        .to_str()
        .and_then(|s| s.strip_prefix(FD_ARG))
        .and_then(|s| s.parse().ok())
        .filter(|&n| n >= 3)
        .ok_or_else(invalid)?;
    if args.next().is_some() {
        return Err(invalid());
    }
    let mut kind: libc::c_int = 0;
    let mut kind_len = size_of_val(&kind) as libc::socklen_t;
    // SAFETY: fcntl/getsockopt validate the integer in the kernel.
    unsafe {
        if libc::fcntl(fd, libc::F_GETFD) != 0
            || libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) < 0
            || libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_TYPE,
                (&raw mut kind).cast(),
                &mut kind_len,
            ) < 0
            || kind_len as usize != size_of_val(&kind)
            || kind != libc::SOCK_STREAM
            || !check_peer(fd)
        {
            return Err(invalid());
        }
    }
    let selected = fd_identity(fd)?;
    for stdio in 0..3 {
        if selected == fd_identity(stdio)? {
            return Err(invalid());
        }
    }
    // SAFETY: launcher's inherited, previously non-CLOEXEC stream, verified
    // above, not a standard port, startup is single-threaded.
    let socket = unsafe { UnixStream::from_raw_fd(fd) };
    if !socket.local_addr()?.is_unnamed() || !socket.peer_addr()?.is_unnamed() {
        return Err(invalid());
    }
    Ok(Some(Inherited(socket)))
}

fn offer() -> io::Result<Offer> {
    let mut hash = Sha256::new();
    #[cfg(target_os = "linux")]
    let mut exe = File::open("/proc/self/exe")?;
    #[cfg(not(target_os = "linux"))]
    let mut exe = File::open(std::env::current_exe()?)?;
    io::copy(&mut exe, &mut hash)?;
    let executable: [u8; 32] = hash.finalize().into();
    let stamp = Sha256::new()
        .chain_update(b"cant-monty-image-v1\0")
        .chain_update(executable)
        .chain_update(BODY_MAGIC)
        .chain_update(monty::DUMP_VERSION.to_le_bytes())
        .chain_update(monty::MIN_SUPPORTED_DUMP_VERSION.to_le_bytes())
        .finalize()
        .into();
    Ok(Offer {
        version: VERSION,
        executable,
        stamp,
    })
}

pub struct Channel {
    socket: UnixStream,
    launch: u64,
    attempt: u64,
    run: u64,
    deferred: bool,
    max_body: usize,
    memory_bytes: usize,
}

fn receive_start(
    wire: &mut Transfer<'_>,
    identity: Offer,
) -> io::Result<(Accepted, Vec<MountedPrelude>, Vec<u8>, usize)> {
    let admission: Admission = wire.receive()?;
    let launch = admission.launch;
    let mounts_len = admission.mounts_len as usize;
    let max_body = match admission.max_body {
        Some(n) if (1..=MAX_BODY_HARD).contains(&(n as usize)) => n as usize,
        None => MAX_BODY,
        Some(_) => return Err(invalid()),
    };
    if launch == 0 || admission.offer != identity || !(2..=MAX_MOUNTS).contains(&mounts_len) {
        return Err(invalid());
    }
    let (frontier, length) = match admission.start {
        Start::Fresh => (Frontier::default(), 0),
        Start::Restore { frontier, length }
            if (1..=MAX_BODY_HARD).contains(&(length as usize))
                && frontier.attempt > 0
                && frontier.serial <= i32::MAX as u32 =>
        {
            (frontier, length as usize)
        }
        _ => return Err(invalid()),
    };
    let mut preamble = vec![0; mounts_len];
    wire.read_exact(&mut preamble)?;
    let mut body = vec![0; length];
    wire.read_exact(&mut body)?;
    // Require the parent to close its write half BEFORE touching VM state.
    if wire.read(&mut [0])? != 0 {
        return Err(invalid());
    }
    let records: Vec<MountedPrelude> = serde_json::from_slice(&preamble).map_err(|_| invalid())?;
    validate_mounts(cant_lang_monty::MONTY, &records).map_err(|_| invalid())?;
    let (mounts, canonical) = encode_mounts(&records).map_err(|_| invalid())?;
    if canonical != preamble || mounts != admission.mounts {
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
            socket: self.0,
            launch,
            attempt: frontier.attempt,
            run: 0,
            deferred: false,
            max_body,
            memory_bytes,
        })
    }
}

impl Channel {
    pub fn note_readonly(&mut self, run_id: &str) -> io::Result<()> {
        self.run = self.run.checked_add(1).ok_or_else(invalid)?;
        if run_id != format!("r{}", self.run) {
            return Err(invalid());
        }
        Ok(())
    }

    pub fn begin(&mut self, run_id: &str) -> io::Result<()> {
        self.run = self.run.checked_add(1).ok_or_else(invalid)?;
        if !self.deferred {
            self.attempt = self.attempt.checked_add(1).ok_or_else(invalid)?;
        }
        if run_id != format!("r{}", self.run) {
            return Err(invalid());
        }
        Ok(())
    }

    pub fn mark_deferred(&mut self) {
        self.deferred = true;
    }

    pub fn begin_checkpoint(&mut self, run_id: &str) -> io::Result<()> {
        if !self.deferred {
            return Err(invalid());
        }
        self.run = self.run.checked_add(1).ok_or_else(invalid)?;
        if run_id != format!("r{}", self.run) {
            return Err(invalid());
        }
        Ok(())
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
        let extra = self
            .memory_bytes
            .max(self.max_body.saturating_mul(2))
            .saturating_add(32 << 20);
        let _guard = HardLimitGuard::enter(self.memory_bytes, extra);
        let mut wire = Transfer::new(&self.socket, Instant::now() + Duration::from_secs(15));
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
                if sizes.approx_bytes > (self.max_body as u64).saturating_mul(2) {
                    (
                        Outcome::Unavailable(Issue::LimitBytes {
                            limit_bytes: self.max_body as u64,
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
                            if total > self.max_body {
                                drop(dump_bytes);
                                let approx = sizes.approx_bytes.max(total as u64);
                                (
                                    Outcome::Unavailable(Issue::LimitBytes {
                                        limit_bytes: self.max_body as u64,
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
        self.deferred = false;
        wire.send(&Report {
            launch: self.launch,
            run_id: format!("r{}", self.run),
            frontier: Frontier {
                attempt: self.attempt,
                submission,
                serial,
            },
            outcome,
            approx_bytes,
        })?;
        if !body.is_empty() {
            wire.write_all(&body)?;
        }
        drop(body);
        drop(_guard);
        Ok(())
    }
}
