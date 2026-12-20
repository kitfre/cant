//! Private, one-shot admission from the trusted direct launcher only. The
//! image socket is never a Janet port or part of the execution protocol.
use crate::bindings::Registry;
use cant_janet_vm::{SaveIssue, Snapshot, Vm, MAX_IMAGE_BYTES};
use cant_protocol::runner::janet::{
    Accepted, Admission, Frontier, Issue, Offer, Outcome, Report, Start, Transfer, FD_ARG, MAX_BODY,
};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read, Write},
    os::{
        fd::{FromRawFd, RawFd},
        unix::{fs::MetadataExt, net::UnixStream},
    },
    time::{Duration, Instant},
};

const _: () = assert!(MAX_BODY == MAX_IMAGE_BYTES);

pub struct Inherited(UnixStream);

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}

/// Check *before* duplicating stdio, so a missing descriptor cannot select
/// one of the new protocol pipes. SO_PEERCRED identifies the socketpair's
/// creator, not a defence against an intentionally malicious same-uid launcher.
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
    let mut peer = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut len = size_of_val(&peer) as libc::socklen_t;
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
            || libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&raw mut peer).cast(),
                &mut len,
            ) < 0
            || len as usize != size_of_val(&peer)
            || peer.uid != libc::getuid()
            || peer.pid <= 0
            || peer.pid != libc::getppid()
        {
            return Err(invalid());
        }
    }
    // A duplicate of a standard port is not a separate image channel.
    let identity = |n| std::fs::metadata(format!("/proc/self/fd/{n}")).map(|m| (m.dev(), m.ino()));
    let selected = identity(fd)?;
    for stdio in 0..3 {
        if selected == identity(stdio)? {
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
    io::copy(&mut File::open("/proc/self/exe")?, &mut hash)?;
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
        version: 1,
        executable,
        stamp,
    })
}

pub struct Channel {
    socket: UnixStream,
    launch: u64,
    attempt: u64,
    run: u64,
}

fn receive_start(wire: &mut Transfer<'_>, identity: Offer) -> io::Result<(Accepted, Vec<u8>)> {
    let admission: Admission = wire.receive()?;
    let launch = admission.launch;
    if launch == 0 || admission.offer != identity {
        return Err(invalid());
    }
    let (frontier, length) = match admission.start {
        Start::Fresh => (Frontier::default(), 0),
        Start::Restore { frontier, length }
            if (1..=MAX_BODY).contains(&(length as usize))
                && frontier.attempt > 0
                && frontier.serial <= i32::MAX as u32 =>
        {
            (frontier, length as usize)
        }
        _ => return Err(invalid()),
    };
    let mut body = vec![0; length];
    wire.read_exact(&mut body)?;
    // Require the parent to close its write half BEFORE native entry.
    if wire.read(&mut [0])? != 0 {
        return Err(invalid());
    }
    Ok((Accepted { launch, frontier }, body))
}

impl Inherited {
    pub fn admit(
        self,
        vm: &mut Vm,
        registry: &mut Registry,
        submission: &mut u64,
    ) -> io::Result<Channel> {
        let mut wire = Transfer::new(&self.0, Instant::now() + Duration::from_secs(30));
        let identity = offer()?;
        wire.send(&identity)?;
        let (accepted, body) = receive_start(&mut wire, identity)?;
        let Accepted { launch, frontier } = accepted;
        if !body.is_empty() {
            // SAFETY: only our trusted direct launcher supplies complete original
            // snapshots from a matching worker. No source other than this verified
            // inherited port is accepted. The VM has only run its bootstrap.
            unsafe { vm.restore_verified(&body) }.map_err(|_| invalid())?;
        }
        registry.reseed(vm, frontier.serial)?;
        *submission = frontier.submission;
        wire.send(&accepted)?;
        Ok(Channel {
            socket: self.0,
            launch,
            attempt: frontier.attempt,
            run: 0,
        })
    }
}

impl Channel {
    pub fn begin(&mut self, run_id: &str) -> io::Result<()> {
        self.run = self.run.checked_add(1).ok_or_else(invalid)?;
        self.attempt = self.attempt.checked_add(1).ok_or_else(invalid)?;
        if run_id != format!("r{}", self.run) {
            return Err(invalid());
        }
        Ok(())
    }

    pub fn save(&self, vm: &mut Vm, serial: u32, submission: u64) -> io::Result<()> {
        let mut wire = Transfer::new(&self.socket, Instant::now() + Duration::from_secs(5));
        let (outcome, body) = match vm.snapshot().map_err(|_| invalid())? {
            Snapshot::Saved(bytes) if (1..=MAX_BODY).contains(&bytes.len()) => (
                Outcome::Image {
                    length: bytes.len() as u32,
                },
                bytes,
            ),
            Snapshot::Saved(_) => return Err(invalid()),
            Snapshot::Unavailable(why) => (
                Outcome::Unavailable(match why {
                    SaveIssue::Unsupported => Issue::Unsupported,
                    SaveIssue::Limit => Issue::Limit,
                }),
                &[][..],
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
        })?;
        wire.write_all(body)
    }
}

// Malformed transfers exercise framing only. No invented bytes are decoded.
#[cfg(test)]
mod tests {
    use super::*;
    use cant_protocol::runner::janet::MAX_HEADER;
    use std::net::Shutdown;

    const ID: Offer = Offer {
        version: 1,
        executable: [1; 32],
        stamp: [2; 32],
    };

    fn rejected(send: impl FnOnce(&mut Transfer<'_>), eof: bool) -> io::ErrorKind {
        let (tx, rx) = UnixStream::pair().unwrap();
        let until = Instant::now() + Duration::from_secs(2);
        send(&mut Transfer::new(&tx, until));
        let deadline = if eof {
            tx.shutdown(Shutdown::Write).unwrap();
            until
        } else {
            Instant::now() + Duration::from_millis(100)
        };
        receive_start(&mut Transfer::new(&rx, deadline), ID)
            .err()
            .expect("bad admission accepted")
            .kind()
    }

    #[test]
    fn admission_requires_an_exact_header_body_and_eof() {
        use io::ErrorKind::{InvalidData, TimedOut, UnexpectedEof, WouldBlock};
        for (attempt, serial, length, expected) in [
            (1, 0, 0, InvalidData),
            (1, 0, MAX_BODY as u32 + 1, InvalidData),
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
                launch: 1,
                offer: ID,
                start,
            };
            assert_eq!(rejected(|w| w.send(&msg).unwrap(), true), expected);
        }
        assert_eq!(rejected(|_| {}, true), UnexpectedEof);
        assert_eq!(
            rejected(|w| w.write_all(&[0]).unwrap(), true),
            UnexpectedEof
        );
        let over = (MAX_HEADER as u16 - 1).to_be_bytes();
        assert_eq!(rejected(|w| w.write_all(&over).unwrap(), true), InvalidData);
        let fresh = Admission {
            launch: 1,
            offer: ID,
            start: Start::Fresh,
        };
        assert!(matches!(
            rejected(|w| w.send(&fresh).unwrap(), false),
            TimedOut | WouldBlock
        ));
        assert_eq!(
            rejected(
                |w| {
                    w.send(&fresh).unwrap();
                    w.send(&fresh).unwrap()
                },
                true
            ),
            InvalidData
        );
        let mut extra = serde_json::to_value(fresh).unwrap();
        extra["unexpected"] = "sentinel".into();
        assert_eq!(rejected(|w| w.send(&extra).unwrap(), true), InvalidData);
    }
}
