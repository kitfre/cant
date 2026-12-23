//! Language-neutral private checkpoint socket protocol between the Cant host
//! and durable language runners (Janet, Monty, etc.).
//!
//! These are NOT runner NDJSON frames. Admission is followed by the canonical
//! mounts array (even `[]`), then the optional native/serialized body. Neither
//! payload is embedded in the header.
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{
    io::{self, Read, Write},
    os::unix::net::UnixStream,
    time::{Duration, Instant},
};

pub const VERSION: u32 = 2;
pub const FD_ARG: &str = "--checkpoint-fd=";
/// Accepted by `cant-janet-runner` alongside `--checkpoint-fd=` for CLI compatibility.
pub const LEGACY_JANET_FD_ARG: &str = "--janet-image-fd=";
/// Includes the big-endian u16 length prefix.
pub const MAX_HEADER: usize = 4096;
/// Default per-workspace raw snapshot cap (64 MiB).
pub const MAX_BODY: usize = 64 << 20;
/// Hard ceiling for configurable per-workspace raw snapshots (256 MiB).
pub const MAX_BODY_HARD: usize = 256 << 20;
pub const MAX_MOUNTS: usize = 512 * 1024;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MountId(pub [u8; 32]);

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Offer {
    pub version: u32,
    pub executable: [u8; 32],
    pub stamp: [u8; 32],
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frontier {
    pub attempt: u64,
    pub submission: u64,
    pub serial: u32,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Admission {
    pub launch: u64,
    pub offer: Offer,
    pub mounts_len: u32,
    pub mounts: MountId,
    pub start: Start,
    /// Optional configured raw snapshot cap in bytes (`1..=MAX_BODY_HARD`).
    /// When omitted, runners default to `MAX_BODY` (64 MiB).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_body: Option<u32>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Start {
    Fresh,
    Restore { frontier: Frontier, length: u32 },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Accepted {
    pub launch: u64,
    pub mounts: MountId,
    pub frontier: Frontier,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub launch: u64,
    pub run_id: String,
    pub frontier: Frontier,
    pub outcome: Outcome,
    #[serde(default)]
    pub approx_bytes: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Outcome {
    Image { length: u32 },
    Unavailable(Issue),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum Issue {
    LimitBytes {
        limit_bytes: u64,
        approx_bytes: u64,
        #[serde(default)]
        top_bindings: Vec<(String, u64)>,
    },
    LimitNodes {
        limit_nodes: u64,
        #[serde(default)]
        top_bindings: Vec<(String, u64)>,
    },
    LimitSlots {
        limit_slots: u64,
        #[serde(default)]
        top_bindings: Vec<(String, u64)>,
    },
    LimitDepth {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        binding: Option<String>,
        limit_depth: u64,
    },
    LimitDefsOrEnvs {
        kind: String,
        limit: u64,
    },
    Unsupported {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        binding: Option<String>,
        detail: String,
    },
}

/// One absolute deadline for a whole exchange, including short reads/writes.
/// Both endpoints use blocking sockets with a single owner on each side.
pub struct Transfer<'a> {
    socket: &'a UnixStream,
    deadline: Instant,
}

impl<'a> Transfer<'a> {
    pub fn new(socket: &'a UnixStream, deadline: Instant) -> Self {
        Self { socket, deadline }
    }

    fn remaining(&self) -> io::Result<Duration> {
        self.deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or(io::ErrorKind::TimedOut.into())
    }

    pub fn send(&mut self, header: &impl Serialize) -> io::Result<()> {
        let bytes = serde_json::to_vec(header).map_err(|_| io::ErrorKind::InvalidData)?;
        if bytes.len() > MAX_HEADER - 2 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        self.write_all(&(bytes.len() as u16).to_be_bytes())?;
        self.write_all(&bytes)
    }

    pub fn receive<T: DeserializeOwned>(&mut self) -> io::Result<T> {
        let mut length = [0; 2];
        self.read_exact(&mut length)?;
        let mut buf = [0; MAX_HEADER - 2];
        let bytes = buf
            .get_mut(..u16::from_be_bytes(length) as usize)
            .ok_or(io::ErrorKind::InvalidData)?;
        self.read_exact(bytes)?;
        serde_json::from_slice(bytes).map_err(|_| io::ErrorKind::InvalidData.into())
    }
}

const MAX_SOCKET_TIMEOUT: Duration = Duration::from_secs(86_400);

fn ignore_shutdown_timeout(result: io::Result<()>) -> io::Result<()> {
    match result {
        // On macOS/iOS (XNU), sosetoptlock rejects SO_RCVTIMEO/SO_SNDTIMEO with
        // EINVAL once both directions are shut down (e.g. after peer close),
        // even when buffered bytes or EOF are waiting. Subsequent read/write
        // cannot block in that state.
        Err(err) if cfg!(target_vendor = "apple") && err.kind() == io::ErrorKind::InvalidInput => {
            Ok(())
        }
        other => other,
    }
}

impl Read for Transfer<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let timeout = self.remaining()?.min(MAX_SOCKET_TIMEOUT);
        ignore_shutdown_timeout(self.socket.set_read_timeout(Some(timeout)))?;
        let n = self.socket.read(buf)?;
        self.remaining()?;
        Ok(n)
    }
}

impl Write for Transfer<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let timeout = self.remaining()?.min(MAX_SOCKET_TIMEOUT);
        ignore_shutdown_timeout(self.socket.set_write_timeout(Some(timeout)))?;
        let n = self.socket.write(buf)?;
        self.remaining()?;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn maximum_admission_and_ack_fit_the_header_budget() {
    let frontier = Frontier {
        attempt: u64::MAX,
        submission: u64::MAX,
        serial: u32::MAX,
    };
    let mounts = MountId([255; 32]);
    let admission = Admission {
        launch: u64::MAX,
        offer: Offer {
            version: VERSION,
            executable: [255; 32],
            stamp: [255; 32],
        },
        mounts_len: MAX_MOUNTS as u32,
        mounts,
        start: Start::Restore {
            frontier,
            length: MAX_BODY_HARD as u32,
        },
        max_body: Some(MAX_BODY_HARD as u32),
    };
    let ack = Accepted {
        launch: u64::MAX,
        mounts,
        frontier,
    };
    let report = Report {
        launch: u64::MAX,
        run_id: "r18446744073709551615".into(),
        frontier,
        outcome: Outcome::Unavailable(Issue::LimitBytes {
            limit_bytes: MAX_BODY_HARD as u64,
            approx_bytes: u64::MAX,
            top_bindings: vec![
                ("x".repeat(64), u64::MAX),
                ("y".repeat(64), u64::MAX),
                ("z".repeat(64), u64::MAX),
            ],
        }),
        approx_bytes: u64::MAX,
    };
    for header in [
        serde_json::to_vec(&admission),
        serde_json::to_vec(&ack),
        serde_json::to_vec(&report),
    ] {
        assert!(header.unwrap().len() + 2 <= MAX_HEADER);
    }
}

#[test]
fn transfer_drains_buffered_bytes_and_observes_eof_or_epipe_after_peer_close() {
    let (mut tx, rx) = UnixStream::pair().unwrap();
    tx.write_all(b"hi").unwrap();
    drop(tx);
    let mut wire = Transfer::new(&rx, Instant::now() + Duration::from_secs(2));
    let mut buf = [0; 2];
    wire.read_exact(&mut buf).unwrap();
    assert_eq!(&buf, b"hi");
    assert_eq!(
        wire.read_exact(&mut [0]).unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    assert_eq!(
        wire.write_all(b"x").unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}
