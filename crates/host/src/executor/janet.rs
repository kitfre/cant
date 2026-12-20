//! Trusted Linux direct-child transport. The configured executable is the
//! trust root. Nothing from runner stdout can authorize a native restore.
use super::*;
use crate::store::{
    janet::{Cursor, Load, Reason, ResumeMeta, ScopeGuard},
    StateStore,
};
use cant_protocol::runner::janet::*;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read, Write},
    net::Shutdown,
    os::{
        fd::AsRawFd,
        unix::{fs::MetadataExt, net::UnixStream},
    },
    sync::atomic::{AtomicU64, Ordering},
};

pub(super) struct Link {
    socket: UnixStream,
    launch: u64,
    offer: Offer,
}

impl Link {
    fn admit(self, frontier: Frontier, body: &[u8], deadline: Instant) -> io::Result<Self> {
        let mut wire = Transfer::new(&self.socket, deadline.into_std());
        // Only the empty snapshot is eligible until checkpoints bind reservations to mounts.
        let (mounts, bytes) =
            crate::sessions::encode_janet_mounts(&[]).map_err(|_| io::ErrorKind::InvalidData)?;
        let start = if body.is_empty() {
            Start::Fresh
        } else {
            Start::Restore {
                frontier,
                length: body.len() as u32,
            }
        };
        wire.send(&Admission {
            launch: self.launch,
            offer: self.offer,
            mounts_len: bytes.len() as u32,
            mounts,
            start,
        })?;
        wire.write_all(&bytes)?;
        wire.write_all(body)?;
        self.socket.shutdown(Shutdown::Write)?;
        let ack: Accepted = wire.receive()?;
        if ack.launch != self.launch || ack.frontier != frontier || ack.mounts != mounts {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(self)
    }
}

#[derive(Default)]
pub(super) struct Sequence(u32);
impl Sequence {
    pub(super) fn accept(&mut self, msg: &ChildMessage, line: &[u8], idle: bool) -> bool {
        if line.last() != Some(&b'\n') || !idle {
            return false;
        }
        match msg {
            ChildMessage::ToolCall { call_id, .. } => {
                let Ok(n) = call_id.parse::<u32>() else {
                    return false;
                };
                if n <= self.0 || call_id != &n.to_string() {
                    return false;
                }
                self.0 = n;
                true
            }
            ChildMessage::Complete {
                ok, error, usage, ..
            } => *ok == error.is_none() && usage.is_none(),
            _ => true,
        }
    }
}

fn digest(mut file: File) -> io::Result<[u8; 32]> {
    let mut hash = Sha256::new();
    io::copy(&mut file, &mut hash)?;
    Ok(hash.finalize().into())
}

fn identify(pinned: File, pid: u32, socket: &UnixStream, deadline: Instant) -> io::Result<Offer> {
    let running = File::open(format!("/proc/{pid}/exe"))?;
    let a = pinned.metadata()?;
    let b = running.metadata()?;
    if (a.dev(), a.ino()) != (b.dev(), b.ino()) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let offer: Offer = Transfer::new(socket, deadline.into_std()).receive()?;
    if offer.version != VERSION
        || offer.executable != digest(pinned)?
        || offer.executable != digest(running)?
    {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(offer)
}

pub(crate) struct Opened<T> {
    pub executor: RunnerExecutor,
    pub cursor: Cursor,
    pub frontier: Frontier,
    pub restored: Option<T>,
}

pub(crate) struct Snapshot {
    pub offer: Offer,
    pub frontier: Frontier,
    pub image: Option<Vec<u8>>,
}

impl PreparedRun {
    pub(crate) fn id(&self) -> &str {
        &self.run_id
    }
}

impl RunnerExecutor {
    pub(crate) async fn open_janet<T>(
        command: RunnerCommand,
        store: &StateStore,
        scope: &ScopeGuard,
        validate: impl FnOnce(ResumeMeta) -> Option<T>,
    ) -> Result<Opened<T>, Reason> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let deadline = Instant::now() + Duration::from_secs(30);
        timeout_at(deadline, async {
            let launch = NEXT
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                .ok()?;
            let (process, pinned, socket) = command.spawn_janet().ok()?;
            let mut child = Self::ready(process, true).await.ok()?;
            let id = &child.identity;
            if id.id != "janet"
                || id.program_format != "janet"
                || !id.submission_ids
                || !id.additive_bindings
                || !id.mounted_preludes
            {
                return None;
            }
            let pid = child.process.child.id()?;
            let link = tokio::task::spawn_blocking(move || {
                let offer = identify(pinned, pid, &socket, deadline).ok()?;
                Some(Link {
                    socket,
                    launch,
                    offer,
                })
            })
            .await
            .ok()??;
            let (cursor, frontier, restored, body) =
                match store.load(scope, link.offer).await.ok()? {
                    Load::Empty(cursor) => (cursor, Frontier::default(), None, vec![]),
                    Load::Clean(cursor, verified) => {
                        let (frontier, meta, body) = verified.into_parts();
                        if frontier.attempt == 0
                            || frontier.submission > frontier.attempt
                            || frontier.serial > i32::MAX as u32
                            || !(1..=MAX_BODY).contains(&body.len())
                        {
                            return None;
                        }
                        (cursor, frontier, Some(validate(meta)?), body)
                    }
                    Load::Lost(reason) => return Some(Err(reason)),
                };
            if scope.is_revoked() {
                return None;
            }
            child.link = Some(
                tokio::task::spawn_blocking(move || link.admit(frontier, &body, deadline))
                    .await
                    .ok()?
                    .ok()?,
            );
            child.frozen_mounts = Some(Vec::new());
            let mut executor = Self::new(command);
            executor.child = Some(child);
            Some(Ok(Opened {
                executor,
                cursor,
                frontier,
                restored,
            }))
        })
        .await
        .ok()
        .flatten()
        .unwrap_or(Err(Reason::Invalid))
    }

    /// Only probe between attempts. After the fence even a failed first write
    /// is an ambiguous submission, not permission to restart the process.
    pub(crate) fn janet_idle(&mut self) -> bool {
        let Some(child) = self.child.as_mut() else {
            return false;
        };
        let Some(link) = &child.link else {
            return false;
        };
        if !matches!(child.process.child.try_wait(), Ok(None)) || !child.stdout.buffer().is_empty()
        {
            return false;
        }
        let mut fds = [
            link.socket.as_raw_fd(),
            child.stdout.get_ref().as_raw_fd(),
            child.stdin.as_raw_fd(),
        ]
        .map(|fd| libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        });
        loop {
            // SAFETY: owned descriptors, valid pollfd array, nonblocking poll.
            let n = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, 0) };
            if n >= 0 || io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                return n == 0;
            }
        }
    }

    /// The caller already has a valid Complete. Never replace it with an
    /// image-transport error, and never leave a failed link reusable.
    pub(crate) async fn janet_report(
        &mut self,
        run_id: String,
        expected: Frontier,
    ) -> Option<Snapshot> {
        let child = self.child.as_mut()?;
        let link = child.link.take()?;
        let deadline = Instant::now() + Duration::from_secs(5);
        let (link, snapshot) = timeout_at(
            deadline,
            tokio::task::spawn_blocking(move || {
                let mut wire = Transfer::new(&link.socket, deadline.into_std());
                let report: Report = wire.receive().ok()?;
                let f = report.frontier;
                if report.launch != link.launch
                    || report.run_id != run_id
                    || f.attempt != expected.attempt
                    || f.submission != expected.submission
                    || f.serial < expected.serial
                    || f.serial > i32::MAX as u32
                {
                    return None;
                }
                let image = match report.outcome {
                    Outcome::Unavailable(_) => None,
                    Outcome::Image { length } if (1..=MAX_BODY).contains(&(length as usize)) => {
                        let mut buf = vec![0; length as usize];
                        wire.read_exact(&mut buf).ok()?;
                        Some(buf)
                    }
                    _ => return None,
                };
                let snapshot = Snapshot {
                    offer: link.offer,
                    frontier: f,
                    image,
                };
                Some((link, snapshot))
            }),
        )
        .await
        .ok()?
        .ok()??;
        child.link = Some(link);
        Some(snapshot)
    }
}

#[test]
fn admission_sends_empty_array_and_requires_exact_ack() {
    let (mounts, _) = crate::sessions::encode_janet_mounts(&[]).unwrap();
    let frontier = Frontier::default();
    let launch = 7;
    let offer = Offer {
        version: VERSION,
        executable: [1; 32],
        stamp: [2; 32],
    };
    let exchange = |ack: Accepted| {
        let (socket, peer) = UnixStream::pair().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut wire = Transfer::new(&peer, deadline.into_std());
        wire.send(&ack).unwrap();
        let link = Link {
            socket,
            launch,
            offer,
        };
        let result = link.admit(frontier, &[], deadline);
        let admission: Admission = wire.receive().unwrap();
        assert!(matches!(admission.start, Start::Fresh));
        assert!(admission.mounts == mounts && admission.mounts_len == 2);
        let mut bytes = Vec::new();
        wire.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"[]");
        result
    };
    let ack = || Accepted {
        launch,
        mounts,
        frontier,
    };
    assert!(exchange(ack()).is_ok());
    for bad in [
        Accepted {
            launch: launch + 1,
            ..ack()
        },
        Accepted {
            mounts: MountId([0; 32]),
            ..ack()
        },
        Accepted {
            frontier: Frontier {
                serial: 1,
                ..frontier
            },
            ..ack()
        },
    ] {
        assert!(matches!(exchange(bad), Err(e) if e.kind() == io::ErrorKind::InvalidData));
    }
}
