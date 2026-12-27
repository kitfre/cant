//! Private, one-shot admission from the trusted direct launcher only. The
//! image socket is never a Janet port or part of the execution protocol.
use crate::{
    bindings::Registry,
    checkpoint_io::{
        executable_sha256, inherited_socket, invalid, receive_raw_start, RawStart, SessionChannel,
    },
    mounts::Frozen,
};
use cant_host::sessions::encode_janet_mounts;
use cant_janet_vm::{
    Mode, SaveIssue, Snapshot, SnapshotLimits, Vm, MAX_IMAGE_BYTES, MAX_IMAGE_BYTES_HARD,
};
use cant_protocol::runner::checkpoint::{
    Accepted, Issue, Offer, Outcome, Transfer, MAX_BODY, MAX_BODY_HARD, VERSION,
};
use sha2::{Digest, Sha256};
use std::{
    io,
    os::unix::net::UnixStream,
    time::{Duration, Instant},
};

const _: () = assert!(MAX_BODY == MAX_IMAGE_BYTES);
const _: () = assert!(MAX_BODY_HARD == MAX_IMAGE_BYTES_HARD);

pub struct Inherited(UnixStream);

pub fn inherited() -> io::Result<Option<Inherited>> {
    Ok(inherited_socket()?.map(Inherited))
}

fn offer() -> io::Result<Offer> {
    let executable = executable_sha256()?;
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

pub struct Channel(SessionChannel);

fn receive_start(
    wire: &mut Transfer<'_>,
    identity: Offer,
) -> io::Result<(Accepted, Frozen, Vec<u8>, usize)> {
    let RawStart {
        launch,
        frontier,
        mounts: expected_mounts,
        preamble,
        body,
        max_body,
    } = receive_raw_start(wire, identity)?;
    let records = serde_json::from_slice(&preamble).map_err(|_| invalid())?;
    let frozen = Frozen::new(records).map_err(|_| invalid())?;
    let (mounts, canonical) = encode_janet_mounts(frozen.records()).map_err(|_| invalid())?;
    if canonical != preamble || mounts != expected_mounts {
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
            Channel(SessionChannel::new(
                self.0,
                launch,
                frontier.attempt,
                max_body,
            )),
            frozen,
        ))
    }
}

impl Channel {
    pub fn note_readonly(&mut self, run_id: &str) -> io::Result<()> {
        self.0.note_readonly(run_id)
    }

    pub fn begin(&mut self, run_id: &str) -> io::Result<()> {
        self.0.begin(run_id)
    }

    pub fn mark_deferred(&mut self) {
        self.0.mark_deferred();
    }

    pub fn begin_checkpoint(&mut self, run_id: &str) -> io::Result<()> {
        self.0.begin_checkpoint(run_id)
    }

    fn save_limits(&self) -> SnapshotLimits {
        let max_body = self.0.max_body();
        let max_heap_bytes = max_body
            .saturating_mul(2)
            .clamp(max_body, MAX_IMAGE_BYTES_HARD * 2);
        SnapshotLimits {
            max_image_bytes: max_body,
            max_heap_bytes,
            ..SnapshotLimits::default()
        }
    }

    pub fn save(&mut self, vm: &mut Vm, serial: u32, submission: u64) -> io::Result<()> {
        let deadline = Instant::now() + Duration::from_secs(15);
        let limits = self.save_limits();
        let (outcome, body, approx_bytes) =
            match vm.snapshot_with_limits(limits).map_err(|_| invalid())? {
                Snapshot::Saved {
                    bytes,
                    approx_bytes,
                } if (1..=self.0.max_body()).contains(&bytes.len()) => (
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
        self.0
            .send_report(deadline, serial, submission, outcome, approx_bytes, &body)
    }
}

// Malformed transfers exercise framing only. No invented bytes are decoded.
#[cfg(test)]
mod tests {
    use super::*;
    use cant_protocol::runner::{
        checkpoint::{Admission, Frontier, MountId, Start, MAX_HEADER, MAX_MOUNTS},
        MountedPrelude, PreludeExport,
    };
    use std::{io::Write, net::Shutdown};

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
