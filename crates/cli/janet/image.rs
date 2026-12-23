//! Private, one-shot admission from the trusted direct launcher only. The
//! image socket is never a Janet port or part of the execution protocol.
use crate::{bindings::Registry, mounts::Frozen};
use cant_host::sessions::encode_janet_mounts;
use cant_janet_vm::{
    Mode, SaveIssue, Snapshot, SnapshotLimits, Vm, MAX_IMAGE_BYTES, MAX_IMAGE_BYTES_HARD,
};
use cant_protocol::runner::checkpoint::{
    Accepted, Admission, Frontier, Issue, Offer, Outcome, Report, Start, Transfer, FD_ARG,
    LEGACY_JANET_FD_ARG, MAX_BODY, MAX_BODY_HARD, MAX_MOUNTS, VERSION,
};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read, Write},
    os::{
        fd::{FromRawFd, RawFd},
        unix::net::UnixStream,
    },
    time::{Duration, Instant},
};

const _: () = assert!(MAX_BODY == MAX_IMAGE_BYTES);
const _: () = assert!(MAX_BODY_HARD == MAX_IMAGE_BYTES_HARD);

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

/// Check *before* duplicating stdio, so a missing descriptor cannot select
/// one of the new protocol pipes. Peer credentials identify the socketpair's
/// creator, not a defence against an intentionally malicious same-uid launcher.
pub fn inherited() -> io::Result<Option<Inherited>> {
    let mut args = std::env::args_os().skip(1);
    let Some(selector) = args.next() else {
        return Ok(None);
    };
    let fd: RawFd = selector
        .to_str()
        .and_then(|s| {
            s.strip_prefix(FD_ARG)
                .or_else(|| s.strip_prefix(LEGACY_JANET_FD_ARG))
        })
        .and_then(|s| s.parse().ok())
        .filter(|&n| n >= 3)
        .ok_or_else(invalid)?;
    if args.next().is_some() {
        return Err(invalid());
    }
    let mut kind: libc::c_int = 0;
    let mut kind_len = size_of_val(&kind) as libc::socklen_t;
    // SAFETY: fcntl/getsockopt validate the integer in the kernel. Both
    // outputs and their lengths refer to correctly sized, writable objects.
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
    // A duplicate of a standard port is not a separate image channel.
    let selected = fd_identity(fd)?;
    for stdio in 0..3 {
        if selected == fd_identity(stdio)? {
            return Err(invalid());
        }
    }
    // SAFETY: this is the launcher's inherited, previously non-CLOEXEC
    // stream, verified above, not a standard port. At this point startup is
    // single threaded and no protocol files have been opened. Take it once.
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
    let executable = hash.finalize().into();
    let (abi, config) = Vm::image_abi();
    let stamp = Sha256::new()
        .chain_update(b"cant-janet-image-v1\0")
        .chain_update(executable)
        .chain_update(abi)
        .chain_update(config.to_be_bytes())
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
}

fn receive_start(
    wire: &mut Transfer<'_>,
    identity: Offer,
) -> io::Result<(Accepted, Frozen, Vec<u8>, usize)> {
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
    // Require the parent to close its write half BEFORE native entry.
    if wire.read(&mut [0])? != 0 {
        return Err(invalid());
    }
    let records = serde_json::from_slice(&preamble).map_err(|_| invalid())?;
    let frozen = Frozen::new(records).map_err(|_| invalid())?;
    let (mounts, canonical) = encode_janet_mounts(frozen.records()).map_err(|_| invalid())?;
    if canonical != preamble || mounts != admission.mounts {
        return Err(invalid());
    }
    Ok((
        Accepted {
            launch,
            frontier,
            mounts,
        },
        frozen,
        body,
        max_body,
    ))
}

impl Inherited {
    pub fn admit(
        self,
        vm: &mut Vm,
        registry: &mut Registry,
        submission: &mut u64,
    ) -> io::Result<(Channel, Frozen)> {
        let mut wire = Transfer::new(&self.0, Instant::now() + Duration::from_secs(30));
        let identity = offer()?;
        wire.send(&identity)?;
        let (accepted, frozen, body, max_body) = receive_start(&mut wire, identity)?;
        let Accepted {
            launch, frontier, ..
        } = accepted;
        frozen.install(vm, Mode::Live)?;
        if !body.is_empty() {
            let restore_limits = SnapshotLimits {
                max_image_bytes: MAX_BODY_HARD,
                max_heap_bytes: MAX_IMAGE_BYTES_HARD * 2,
                ..SnapshotLimits::default()
            };
            // SAFETY: only the trusted direct launcher supplies complete original
            // images and their matching ordered mount identity from this exact
            // executable and ABI. We checked the canonical manifest against that
            // identity and installed it Live on the pristine VM before decoding.
            unsafe { vm.restore_verified_with_limits(&body, restore_limits) }
                .map_err(|_| invalid())?;
        }
        registry.reseed(vm, frontier.serial)?;
        *submission = frontier.submission;
        wire.send(&accepted)?;
        Ok((
            Channel {
                socket: self.0,
                launch,
                attempt: frontier.attempt,
                run: 0,
                deferred: false,
                max_body,
            },
            frozen,
        ))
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

    fn save_limits(&self) -> SnapshotLimits {
        let max_heap_bytes = self
            .max_body
            .saturating_mul(2)
            .clamp(self.max_body, MAX_IMAGE_BYTES_HARD * 2);
        SnapshotLimits {
            max_image_bytes: self.max_body,
            max_heap_bytes,
            ..SnapshotLimits::default()
        }
    }

    pub fn save(&mut self, vm: &mut Vm, serial: u32, submission: u64) -> io::Result<()> {
        let mut wire = Transfer::new(&self.socket, Instant::now() + Duration::from_secs(15));
        let limits = self.save_limits();
        let (outcome, body, approx_bytes) =
            match vm.snapshot_with_limits(limits).map_err(|_| invalid())? {
                Snapshot::Saved {
                    bytes,
                    approx_bytes,
                } if (1..=self.max_body).contains(&bytes.len()) => (
                    Outcome::Image {
                        length: bytes.len() as u32,
                    },
                    bytes,
                    approx_bytes,
                ),
                Snapshot::Saved { .. } => return Err(invalid()),
                Snapshot::Unavailable {
                    issue,
                    approx_bytes,
                } => (
                    Outcome::Unavailable(match issue {
                        SaveIssue::LimitBytes {
                            limit_bytes,
                            approx_bytes,
                            top_bindings,
                        } => Issue::LimitBytes {
                            limit_bytes,
                            approx_bytes,
                            top_bindings,
                        },
                        SaveIssue::LimitNodes {
                            limit_nodes,
                            top_bindings,
                        } => Issue::LimitNodes {
                            limit_nodes,
                            top_bindings,
                        },
                        SaveIssue::LimitSlots {
                            limit_slots,
                            top_bindings,
                        } => Issue::LimitSlots {
                            limit_slots,
                            top_bindings,
                        },
                        SaveIssue::LimitDepth {
                            binding,
                            limit_depth,
                        } => Issue::LimitDepth {
                            binding,
                            limit_depth,
                        },
                        SaveIssue::LimitDefsOrEnvs { kind, limit } => {
                            Issue::LimitDefsOrEnvs { kind, limit }
                        }
                        SaveIssue::Unsupported { binding, detail } => {
                            Issue::Unsupported { binding, detail }
                        }
                    }),
                    Vec::new(),
                    approx_bytes,
                ),
            };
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
        wire.write_all(&body)?;
        self.deferred = false;
        Ok(())
    }
}

// Malformed transfers exercise framing only. No invented bytes are decoded.
#[cfg(test)]
mod tests {
    use super::*;
    use cant_protocol::runner::{
        janet::{MountId, MAX_HEADER},
        MountedPrelude, PreludeExport,
    };
    use std::net::Shutdown;

    const ID: Offer = Offer {
        version: VERSION,
        executable: [1; 32],
        stamp: [2; 32],
    };

    fn fresh(bytes: &[u8]) -> Admission {
        let hash = Sha256::new()
            .chain_update(b"cant/janet/mounts/v1\0")
            .chain_update(bytes);
        Admission {
            launch: 1,
            offer: ID,
            mounts_len: bytes.len() as u32,
            mounts: MountId(hash.finalize().into()),
            start: Start::Fresh,
            max_body: None,
        }
    }

    fn receive(send: impl FnOnce(&mut Transfer<'_>), eof: bool) -> io::Result<Accepted> {
        let (tx, rx) = UnixStream::pair().unwrap();
        let until = Instant::now() + Duration::from_secs(2);
        send(&mut Transfer::new(&tx, until));
        let deadline = if eof {
            tx.shutdown(Shutdown::Write).unwrap();
            until
        } else {
            Instant::now() + Duration::from_millis(100)
        };
        receive_start(&mut Transfer::new(&rx, deadline), ID).map(|(accepted, _, _, _)| accepted)
    }

    fn frame(msg: &Admission, bytes: &[u8]) -> io::Result<Accepted> {
        receive(
            |w| {
                w.send(msg).unwrap();
                w.write_all(bytes).unwrap();
            },
            true,
        )
    }

    fn rejected(send: impl FnOnce(&mut Transfer<'_>), eof: bool) -> io::ErrorKind {
        receive(send, eof)
            .err()
            .expect("bad admission accepted")
            .kind()
    }

    #[test]
    fn fresh_requires_exact_canonical_preamble_and_digest() {
        use io::ErrorKind::{InvalidData, UnexpectedEof};
        let msg = fresh(b"[]");
        assert!(frame(&msg, b"[]").unwrap().mounts == msg.mounts);
        for len in [0, 1, MAX_MOUNTS + 1, u32::MAX as usize] {
            let bad = Admission {
                mounts_len: len as u32,
                ..fresh(b"[]")
            };
            assert_eq!(frame(&bad, b"").err().unwrap().kind(), InvalidData);
        }
        for (payload, expected) in [
            (b"".as_slice(), UnexpectedEof),
            (b"[", UnexpectedEof),
            (b"[]!", InvalidData),
            (b"{}", InvalidData),
        ] {
            assert_eq!(frame(&msg, payload).err().unwrap().kind(), expected);
        }
        let mut bad = fresh(b"[]");
        bad.mounts.0[0] ^= 1;
        assert!(frame(&bad, b"[]").is_err());
        // Neither the raw nor the canonical digest permits alternate encodings.
        let spaced = b"[ ]";
        assert!(frame(&fresh(spaced), spaced).is_err());
        bad = fresh(spaced);
        bad.mounts = msg.mounts;
        assert!(frame(&bad, spaced).is_err());
    }

    #[test]
    fn matching_wire_digest_cannot_bless_invalid_or_unordered_rows() {
        let module = |name: &str| {
            let source = format!("(defn demo/{name} [] nil)");
            let exports = vec![PreludeExport {
                name: format!("demo/{name}"),
                signature: format!("(demo/{name})"),
                doc: None,
            }];
            let bytes =
                serde_json::to_vec(&("janet", Vec::<String>::new(), &source, &exports)).unwrap();
            MountedPrelude {
                name: name.into(),
                language: "janet".into(),
                preview_kinds: vec![],
                source,
                exports,
                sha256: format!("{:x}", Sha256::digest(bytes)),
            }
        };
        let mut rows = [module("alpha"), module("beta")];
        let accept = |rows: &[MountedPrelude]| {
            let bytes = serde_json::to_vec(rows).unwrap();
            frame(&fresh(&bytes), &bytes).is_ok()
        };
        assert!(accept(&rows));
        rows.reverse();
        assert!(!accept(&rows));
        rows.reverse();
        rows[1].exports[0].doc = Some("changed".into());
        assert!(!accept(&rows));
    }

    #[test]
    fn admission_requires_an_exact_header_body_and_eof() {
        use io::ErrorKind::{InvalidData, TimedOut, UnexpectedEof, WouldBlock};
        for (attempt, serial, length, expected) in [
            (1, 0, 0, InvalidData),
            (1, 0, MAX_BODY_HARD as u32 + 1, InvalidData),
            (0, 0, 1, InvalidData),
            (1, u32::MAX, 1, InvalidData),
            (1, 0, 1, UnexpectedEof),
        ] {
            let frontier = Frontier {
                attempt,
                serial,
                submission: 1,
            };
            let start = Start::Restore { frontier, length };
            let msg = Admission {
                start,
                ..fresh(b"[]")
            };
            assert_eq!(frame(&msg, b"[]").err().unwrap().kind(), expected);
        }
        assert_eq!(rejected(|_| {}, true), UnexpectedEof);
        assert_eq!(
            rejected(|w| w.write_all(&[0]).unwrap(), true),
            UnexpectedEof
        );
        let over = (MAX_HEADER as u16 - 1).to_be_bytes();
        assert_eq!(rejected(|w| w.write_all(&over).unwrap(), true), InvalidData);
        let fresh = fresh(b"[]");
        assert!(matches!(
            rejected(
                |w| {
                    w.send(&fresh).unwrap();
                    w.write_all(b"[]").unwrap();
                },
                false
            ),
            TimedOut | WouldBlock
        ));
        let mut extra = serde_json::to_value(fresh).unwrap();
        extra["unexpected"] = "sentinel".into();
        assert_eq!(rejected(|w| w.send(&extra).unwrap(), true), InvalidData);
    }
}
