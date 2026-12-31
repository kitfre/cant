//! Trusted Linux direct-child transport. The configured executable is the
//! trust root. Nothing from runner stdout can authorize a native restore.
use super::*;
use crate::config::ReplBudgets;
use crate::language::Language;
use crate::runner_process::RunnerExecutable;
use crate::store::{
    checkpoints::{Abi, Cursor, Load, Reason, ResumeMeta, ScopeGuard, Verified, UPGRADE_REASON},
    StateStore,
};
use cant_protocol::runner::{checkpoint::*, MountedPrelude};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read, Write},
    net::Shutdown,
    os::{fd::AsRawFd, unix::net::UnixStream},
    sync::atomic::{AtomicU64, Ordering},
};

pub(crate) struct EncodedMounts {
    pub id: MountId,
    bytes: Vec<u8>,
    pairs: Vec<(String, String)>,
}

impl EncodedMounts {
    /// Capture one ordered, validated registry snapshot for both the private
    /// admission and the first (and subsequent) prepare checks.
    pub(crate) fn new(rows: &[MountedPrelude]) -> Result<Self, String> {
        let (id, bytes) = crate::sessions::encode_janet_mounts(rows)?;
        let pairs = rows
            .iter()
            .map(|p| (p.name.clone(), p.sha256.clone()))
            .collect();
        Ok(Self { id, bytes, pairs })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RestoreError {
    Invalid,
    Mismatch,
    Upgraded,
}

#[derive(Debug)]
pub(crate) enum OpenError {
    Lost(Reason),
    Mismatch,
}

const INVALID: OpenError = OpenError::Lost(Reason::Invalid);

impl From<RestoreError> for OpenError {
    fn from(error: RestoreError) -> Self {
        match error {
            RestoreError::Invalid | RestoreError::Upgraded => INVALID,
            RestoreError::Mismatch => Self::Mismatch,
        }
    }
}

pub(super) struct Link {
    socket: UnixStream,
    launch: u64,
    offer: Offer,
}

struct Admitted {
    link: Link,
    pairs: Vec<(String, String)>,
}

impl Link {
    fn admit(
        self,
        frontier: Frontier,
        body: &[u8],
        snapshot: EncodedMounts,
        max_body: Option<u32>,
        deadline: Instant,
    ) -> io::Result<Admitted> {
        let mut wire = Transfer::new(&self.socket, deadline.into_std());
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
            mounts_len: snapshot.bytes.len() as u32,
            mounts: snapshot.id,
            start,
            max_body,
        })?;
        wire.write_all(&snapshot.bytes)?;
        wire.write_all(body)?;
        self.socket.shutdown(Shutdown::Write)?;
        let ack: Accepted = wire.receive()?;
        if ack.launch != self.launch || ack.frontier != frontier || ack.mounts != snapshot.id {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(Admitted {
            link: self,
            pairs: snapshot.pairs,
        })
    }
}

pub(super) struct Sequence {
    next: u32,
    monty: bool,
}
impl Sequence {
    pub(super) fn for_runner(runner_id: &str) -> Self {
        let monty = matches!(runner_id, "monty" | "monty-repl");
        Self {
            next: if monty { 0 } else { 1 },
            monty,
        }
    }

    pub(super) fn accept(&mut self, msg: &ChildMessage, line: &[u8], idle: bool) -> bool {
        if line.last() != Some(&b'\n') || !idle {
            return false;
        }
        match msg {
            ChildMessage::ToolCall { call_id, .. } => {
                let parsed = if self.monty {
                    call_id
                        .strip_prefix("call_")
                        .and_then(|s| s.parse::<u32>().ok())
                        .filter(|n| call_id == &format!("call_{n}"))
                } else {
                    call_id
                        .parse::<u32>()
                        .ok()
                        .filter(|n| call_id == &n.to_string())
                };
                let Some(n) = parsed else {
                    return false;
                };
                if n < self.next {
                    return false;
                }
                self.next = match n.checked_add(1) {
                    Some(next) => next,
                    None => return false,
                };
                true
            }
            ChildMessage::Complete {
                ok, error, usage, ..
            } => *ok == error.is_none() && (self.monty || usage.is_none()),
            _ => true,
        }
    }
}

fn digest(mut file: File) -> io::Result<[u8; 32]> {
    let mut hash = Sha256::new();
    io::copy(&mut file, &mut hash)?;
    Ok(hash.finalize().into())
}

#[cfg(target_os = "linux")]
fn identify(pinned: File, pid: u32, socket: &UnixStream, deadline: Instant) -> io::Result<Offer> {
    use std::os::unix::fs::MetadataExt;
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

#[cfg(not(target_os = "linux"))]
fn identify(pinned: File, pid: u32, socket: &UnixStream, deadline: Instant) -> io::Result<Offer> {
    // Receive the offer before checking peer credentials: on XNU, socketpair()
    // initializes both endpoints' last_pid to the parent until the child writes.
    let offer: Offer = Transfer::new(socket, deadline.into_std()).receive()?;
    let fd = socket.as_raw_fd();
    let mut euid: libc::uid_t = 0;
    let mut egid: libc::gid_t = 0;
    // SAFETY: getpeereid writes to the valid local uid/gid pointers for the open Unix socket.
    unsafe {
        if libc::getpeereid(fd, &mut euid, &mut egid) != 0 || euid != libc::geteuid() {
            return Err(io::ErrorKind::InvalidData.into());
        }
    }
    #[cfg(target_os = "macos")]
    {
        let mut peer_pid: libc::pid_t = 0;
        let mut len = size_of_val(&peer_pid) as libc::socklen_t;
        // SAFETY: getsockopt validates fd and writes at most len bytes into peer_pid.
        unsafe {
            if libc::getsockopt(
                fd,
                libc::SOL_LOCAL,
                libc::LOCAL_PEERPID,
                (&raw mut peer_pid).cast(),
                &mut len,
            ) < 0
                || len as usize != size_of_val(&peer_pid)
                || peer_pid <= 0
                || peer_pid as u32 != pid
            {
                return Err(io::ErrorKind::InvalidData.into());
            }
        }
    }
    #[cfg(not(target_os = "macos"))]
    let _ = pid;
    if offer.version != VERSION || offer.executable != digest(pinned)? {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(offer)
}

pub(crate) struct Opened<T> {
    pub executor: RunnerExecutor,
    pub cursor: Cursor,
    pub frontier: Frontier,
    pub restored: Option<T>,
    pub evicted_reason: Option<String>,
    pub raw_bytes: Option<u64>,
}

pub(crate) struct Snapshot {
    pub offer: Offer,
    pub frontier: Frontier,
    pub outcome: SnapshotOutcome,
    pub approx_bytes: u64,
}

pub(crate) enum SnapshotOutcome {
    Image(Vec<u8>),
    Unavailable(Issue),
}

impl PreparedRun {
    pub(crate) fn id(&self) -> &str {
        &self.run_id
    }
}

const OPEN_TIMEOUT: Duration = Duration::from_secs(30);

/// Keep an authenticated offer tied to the exact process and command that made it.
struct Candidate {
    command: RunnerCommand,
    child: RunningChild,
    link: Link,
}

impl Candidate {
    async fn probe(
        command: RunnerCommand,
        expected_language: Language,
        budgets: ReplBudgets,
        mounts: &EncodedMounts,
        deadline: Instant,
    ) -> Result<Self, OpenError> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let launch = NEXT
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| INVALID)?;
        let (process, pinned, socket) = command
            .spawn_checkpoint(Some(budgets.live_memory_mb))
            .map_err(|_| INVALID)?;
        let child = RunnerExecutor::ready(process, true)
            .await
            .map_err(|_| INVALID)?;
        let id = &child.identity;
        let guest = expected_language.guest().ok_or(INVALID)?;
        let id_ok = id.id == guest.as_str()
            || (guest == crate::config::GuestId::Monty && id.id == "monty-repl");
        let mounts_ok = match expected_language.mounts() {
            Some(_) => id.mounted_preludes,
            None => mounts.pairs.is_empty(),
        };
        if !id_ok
            || id.program_format != expected_language.program_format
            || !id.submission_ids
            || !id.additive_bindings
            || !mounts_ok
        {
            return Err(INVALID);
        }
        let pid = child.process.child.id().ok_or(INVALID)?;
        let link = tokio::task::spawn_blocking(move || {
            identify(pinned, pid, &socket, deadline)
                .map(|offer| Link {
                    socket,
                    launch,
                    offer,
                })
                .map_err(|_| INVALID)
        })
        .await
        .map_err(|_| INVALID)??;
        // On non-Linux hosts the installed path can change after startup.
        if matches!(&command.executable, RunnerExecutable::Pinned(pin) if pin.digest() != link.offer.executable)
        {
            return Err(INVALID);
        }
        Ok(Self {
            command,
            child,
            link,
        })
    }

    async fn load(&self, store: &StateStore, scope: &ScopeGuard) -> Result<Load, OpenError> {
        store
            .load(scope, self.link.offer)
            .await
            .map_err(|_| INVALID)
    }

    async fn terminate(mut self) {
        self.child.process.terminate().await;
    }
}

/// Authenticate the packaged current runner as for a cold open, without sending
/// any admission, checkpoint data or user code.
pub async fn checkpoint_offers(
    command: RunnerCommand,
    language: Language,
) -> Result<Vec<Offer>, String> {
    if !matches!(command.executable, RunnerExecutable::Pinned(_)) {
        return Err("Checkpoint verification requires a pinned runner".into());
    }
    let deadline = Instant::now() + OPEN_TIMEOUT;
    timeout_at(deadline, async {
        let mounts = EncodedMounts::new(&[])?;
        let candidate =
            Candidate::probe(command, language, ReplBudgets::default(), &mounts, deadline)
                .await
                .map_err(|_| format!("Cannot identify {} checkpoint runner", language.name))?;
        let offer = candidate.link.offer;
        candidate.terminate().await;
        Ok(vec![offer])
    })
    .await
    .map_err(|_| format!("Timed out identifying {} checkpoint runner", language.name))?
}

fn checked_parts(
    verified: Verified,
    expected: Offer,
) -> Result<(Frontier, ResumeMeta, Vec<u8>, String), OpenError> {
    // Both the checkpoint's authenticated ABI and the direct child's ABI
    // must match.
    if Abi::from(verified.offer()) != Abi::from(expected) {
        return Err(INVALID);
    }
    let (frontier, meta, body, blob_id) = verified.into_parts();
    if frontier.attempt == 0
        || frontier.serial > i32::MAX as u32
        || !(1..=MAX_BODY_HARD).contains(&body.len())
    {
        return Err(INVALID);
    }
    Ok((frontier, meta, body, blob_id))
}

fn max_body(budgets: ReplBudgets) -> Option<u32> {
    u32::try_from(budgets.max_snapshot_bytes.clamp(1, MAX_BODY_HARD)).ok()
}

impl RunnerExecutor {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn open_checkpoint<T>(
        command: RunnerCommand,
        expected_language: Language,
        budgets: ReplBudgets,
        store: &StateStore,
        scope: &ScopeGuard,
        mounts: EncodedMounts,
        validate: impl FnOnce(ResumeMeta) -> Result<T, RestoreError>,
        validate_upgrade: impl FnOnce(&ResumeMeta) -> Result<(), RestoreError>,
    ) -> Result<Opened<T>, OpenError> {
        let deadline = Instant::now() + OPEN_TIMEOUT;
        timeout_at(deadline, async {
            let candidate =
                Candidate::probe(command, expected_language, budgets, &mounts, deadline).await?;
            let loaded = candidate.load(store, scope).await?;
            let Candidate {
                command,
                mut child,
                link,
            } = candidate;
            let (cursor, frontier, restored, evicted_reason, raw_bytes, body) = match loaded {
                Load::Empty(cursor) => (cursor, Frontier::default(), None, None, None, vec![]),
                Load::Evicted { cursor, reason } => (
                    cursor,
                    Frontier::default(),
                    None,
                    Some(reason),
                    None,
                    vec![],
                ),
                Load::Upgraded {
                    cursor,
                    meta,
                    blob_id,
                } => {
                    if let Err(err) = validate_upgrade(&meta) {
                        child.process.terminate().await;
                        return Err(err.into());
                    }
                    let cursor = match store
                        .transition_upgraded(scope, cursor, blob_id, UPGRADE_REASON)
                        .await
                    {
                        Ok(cursor) => cursor,
                        Err(_) => {
                            child.process.terminate().await;
                            return Err(INVALID);
                        }
                    };
                    (
                        cursor,
                        Frontier::default(),
                        None,
                        Some(UPGRADE_REASON.to_owned()),
                        None,
                        vec![],
                    )
                }
                Load::Clean(cursor, verified) => {
                    let (frontier, meta, body, blob_id) = match checked_parts(verified, link.offer)
                    {
                        Ok(parts) => parts,
                        Err(err) => {
                            child.process.terminate().await;
                            return Err(err);
                        }
                    };
                    let raw = body.len() as u64;
                    // Check the authenticated reservations (including mount identity)
                    // before handing the link or the original body to the writer.
                    match validate(meta) {
                        Ok(restored) => (cursor, frontier, Some(restored), None, Some(raw), body),
                        Err(RestoreError::Upgraded) => {
                            let cursor = match store
                                .transition_upgraded(scope, cursor, blob_id, UPGRADE_REASON)
                                .await
                            {
                                Ok(cursor) => cursor,
                                Err(_) => {
                                    child.process.terminate().await;
                                    return Err(INVALID);
                                }
                            };
                            (
                                cursor,
                                Frontier::default(),
                                None,
                                Some(UPGRADE_REASON.to_owned()),
                                None,
                                vec![],
                            )
                        }
                        Err(err) => {
                            child.process.terminate().await;
                            return Err(err.into());
                        }
                    }
                }
                Load::Lost(reason) => {
                    child.process.terminate().await;
                    return Err(OpenError::Lost(reason));
                }
            };
            let max_body_u32 = max_body(budgets);
            let guard = scope.clone();
            let admitted = tokio::task::spawn_blocking(move || {
                // The blocking pool may have queued us after validation.
                if guard.is_revoked() {
                    return Err(INVALID);
                }
                link.admit(frontier, &body, mounts, max_body_u32, deadline)
                    .map_err(|_| INVALID)
            })
            .await
            .map_err(|_| INVALID)??;
            child.link = Some(admitted.link);
            child.frozen_mounts = Some(admitted.pairs);
            let mut executor = Self::new(command).with_live_memory_mb(budgets.live_memory_mb);
            executor.child = Some(child);
            Ok(Opened {
                executor,
                cursor,
                frontier,
                restored,
                evicted_reason,
                raw_bytes,
            })
        })
        .await
        .unwrap_or(Err(INVALID))
    }

    /// Only probe between attempts. After the fence even a failed first write
    /// is an ambiguous submission, not permission to restart the process.
    pub(crate) fn checkpoint_idle(&mut self) -> bool {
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

    #[cfg(test)]
    pub(crate) async fn mock_checkpoint_link(&mut self, offer: Offer) -> UnixStream {
        let (socket, peer) = UnixStream::pair().unwrap();
        self.ensure_started().await.unwrap().link = Some(Link {
            socket,
            launch: 1,
            offer,
        });
        peer
    }

    /// Read-only, without host dispatch. The caller holds the workspace until
    /// the frame drains, even if it has stopped waiting for the result.
    pub(crate) async fn search_user_bindings(
        &mut self,
        language: Language,
        bindings: cant_protocol::runner::Bindings,
        preludes: Vec<MountedPrelude>,
    ) -> Option<Value> {
        if !self.checkpoint_idle() {
            return None;
        }
        let execution = RunnerExecution {
            program: cant_protocol::runner::Program {
                format: language.program_format.into(),
                source: String::new(),
                repl: Some(RunnerReplOp::Search {
                    query: None,
                    origin: Some(cant_protocol::runner::ReplOrigin::User),
                    offset: None,
                    limit: Some(20),
                }),
            },
            inputs: Default::default(),
            script_bindings: vec![],
            bindings,
        };
        let run = self.prepare(execution, language, preludes).await.ok()?;
        self.next_run_id += 1;
        let drain = Duration::from_secs(5);
        let result = Self::run_frame(
            self.child.as_mut()?,
            run,
            None,
            RunBudget::new(drain, drain),
        )
        .await;
        if matches!(
            result,
            Err(ExecutorError::Runtime { .. } | ExecutorError::Budget { .. })
        ) {
            // If rotation rolls back, cold-restore rather than fence the next
            // evaluation against a potentially desynchronized stream.
            if let Some(mut child) = self.child.take() {
                child.process.terminate().await;
            }
        }
        result.ok().map(|out| out.value)
    }

    /// Ask an idle durable runner with pending deferred mutations to emit its
    /// checkpoint now over the private socket.
    pub(crate) async fn request_checkpoint(&mut self, expected: Frontier) -> Option<Snapshot> {
        if !self.checkpoint_idle() {
            return None;
        }
        let next = self.next_run_id.checked_add(1)?;
        let run_id = format!("r{next}");
        let frame = cant_protocol::runner::encode_frame(
            &ParentMessage::Checkpoint {
                run_id: run_id.clone(),
            },
            DEFAULT_MAX_PROTOCOL_BYTES,
        )
        .ok()?;
        self.next_run_id = next;
        let write_ok = {
            let child = self.child.as_mut()?;
            timeout(Duration::from_secs(5), async {
                child.stdin.write_all(frame.as_bytes()).await?;
                child.stdin.flush().await
            })
            .await
            .is_ok_and(|res| res.is_ok())
        };
        if !write_ok {
            let _ = self.child.take();
            return None;
        }
        self.checkpoint_report(run_id, expected).await
    }

    /// The caller already has a valid Complete. Never replace it with an
    /// image-transport error, and never leave a failed link reusable.
    pub(crate) async fn checkpoint_report(
        &mut self,
        run_id: String,
        expected: Frontier,
    ) -> Option<Snapshot> {
        let child = self.child.as_mut()?;
        let link = child.link.take()?;
        let deadline = Instant::now() + Duration::from_secs(15);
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
                let outcome = match report.outcome {
                    Outcome::Unavailable(issue) => SnapshotOutcome::Unavailable(issue),
                    Outcome::Image { length }
                        if (1..=MAX_BODY_HARD).contains(&(length as usize)) =>
                    {
                        let mut buf = vec![0; length as usize];
                        wire.read_exact(&mut buf).ok()?;
                        SnapshotOutcome::Image(buf)
                    }
                    _ => return None,
                };
                let snapshot = Snapshot {
                    offer: link.offer,
                    frontier: f,
                    outcome,
                    approx_bytes: report.approx_bytes,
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
fn mismatched_reservations_are_retryable_not_lost() {
    assert!(matches!(
        OpenError::from(RestoreError::Mismatch),
        OpenError::Mismatch
    ));
    assert!(matches!(
        OpenError::from(RestoreError::Invalid),
        OpenError::Lost(Reason::Invalid)
    ));
}

#[test]
fn admission_returns_ordered_pairs_only_after_exact_ack() {
    use cant_protocol::runner::PreludeExport;

    let module = |name: &str| {
        let source = format!("(defn demo/{name} [] nil)");
        let exports = vec![PreludeExport {
            name: format!("demo/{name}"),
            signature: format!("(demo/{name})"),
            doc: None,
        }];
        let preview_kinds = vec![];
        let bytes = serde_json::to_vec(&("janet", &preview_kinds, &source, &exports)).unwrap();
        MountedPrelude {
            name: name.into(),
            language: "janet".into(),
            preview_kinds,
            source,
            exports,
            sha256: format!("{:x}", Sha256::digest(bytes)),
        }
    };
    let frontier = Frontier::default();
    let launch = 7;
    let offer = Offer {
        version: VERSION,
        executable: [1; 32],
        stamp: [2; 32],
    };
    for rows in [vec![], vec![module("card"), module("panel")]] {
        let (mounts, expected) = crate::sessions::encode_janet_mounts(&rows).unwrap();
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
            let result = link.admit(
                frontier,
                &[],
                EncodedMounts::new(&rows).unwrap(),
                None,
                deadline,
            );
            let admission: Admission = wire.receive().unwrap();
            assert!(matches!(admission.start, Start::Fresh));
            assert!(admission.mounts == mounts && admission.mounts_len as usize == expected.len());
            let mut bytes = Vec::new();
            wire.read_to_end(&mut bytes).unwrap();
            assert_eq!(bytes, expected);
            result
        };
        let ack = || Accepted {
            launch,
            mounts,
            frontier,
        };
        let admitted = exchange(ack()).unwrap();
        let pairs: Vec<_> = rows
            .iter()
            .map(|p| (p.name.clone(), p.sha256.clone()))
            .collect();
        assert_eq!(admitted.pairs, pairs);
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
}
