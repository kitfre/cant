//! Shared checkpoint socket adoption, peer-credential verification, executable
//! hashing, admission framing, and report transport for durable CLI runners.
use cant_protocol::runner::checkpoint::{
    Admission, Frontier, MountId, Offer, Outcome, Report, Start, Transfer, FD_ARG, MAX_BODY,
    MAX_BODY_HARD, MAX_MOUNTS,
};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read, Write},
    os::{
        fd::{FromRawFd, RawFd},
        unix::net::UnixStream,
    },
    time::Instant,
};

pub fn invalid() -> io::Error {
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

/// Inspect `--checkpoint-fd=<fd>` *before* duplicating stdio, so a missing
/// descriptor cannot select one of the new protocol pipes. Peer credentials
/// identify the socketpair's creator, not a defence against an intentionally
/// malicious same-uid launcher.
pub fn inherited_socket() -> io::Result<Option<UnixStream>> {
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
    Ok(Some(socket))
}

pub fn executable_sha256() -> io::Result<[u8; 32]> {
    let mut hash = Sha256::new();
    #[cfg(target_os = "linux")]
    let mut exe = File::open("/proc/self/exe")?;
    #[cfg(not(target_os = "linux"))]
    let mut exe = File::open(std::env::current_exe()?)?;
    io::copy(&mut exe, &mut hash)?;
    Ok(hash.finalize().into())
}

pub struct RawStart {
    pub launch: u64,
    pub frontier: Frontier,
    pub mounts: MountId,
    pub preamble: Vec<u8>,
    pub body: Vec<u8>,
    pub max_body: usize,
}

pub fn receive_raw_start(wire: &mut Transfer<'_>, identity: Offer) -> io::Result<RawStart> {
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
    Ok(RawStart {
        launch,
        frontier,
        mounts: admission.mounts,
        preamble,
        body,
        max_body,
    })
}

pub struct SessionChannel {
    socket: UnixStream,
    launch: u64,
    attempt: u64,
    run: u64,
    deferred: bool,
    max_body: usize,
}

impl SessionChannel {
    pub fn new(socket: UnixStream, launch: u64, attempt: u64, max_body: usize) -> Self {
        Self {
            socket,
            launch,
            attempt,
            run: 0,
            deferred: false,
            max_body,
        }
    }

    pub fn max_body(&self) -> usize {
        self.max_body
    }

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

    pub fn send_report(
        &mut self,
        deadline: Instant,
        serial: u32,
        submission: u64,
        outcome: Outcome,
        approx_bytes: u64,
        body: &[u8],
    ) -> io::Result<()> {
        let mut wire = Transfer::new(&self.socket, deadline);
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
            wire.write_all(body)?;
        }
        self.deferred = false;
        Ok(())
    }
}
