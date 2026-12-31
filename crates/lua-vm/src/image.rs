use super::{Mode, Op, Reply, Vm};
use sha2::{Digest, Sha256};

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct SnapshotLimits {
    pub max_image_bytes: usize,
    pub max_nodes: usize,
    pub max_slots: usize,
    pub max_depth: usize,
    pub max_defs: usize,
}
impl Default for SnapshotLimits {
    fn default() -> Self {
        Self {
            max_image_bytes: 64 << 20,
            max_nodes: 2_000_000,
            max_slots: 4_000_000,
            max_depth: 128,
            max_defs: 4096,
        }
    }
}
impl SnapshotLimits {
    fn payload(mut self) -> Result<Self, SaveIssue> {
        let max = Self::default();
        if self.max_image_bytes > 256 << 20
            || self.max_nodes > max.max_nodes
            || self.max_slots > max.max_slots
            || self.max_depth > max.max_depth
            || self.max_defs > max.max_defs
        {
            return Err(SaveIssue::InvalidLimits);
        }
        self.max_image_bytes = self
            .max_image_bytes
            .checked_sub(32)
            .ok_or(SaveIssue::LimitBytes)?;
        Ok(self)
    }
}
#[derive(Debug, PartialEq, Eq)]
pub enum SaveIssue {
    Busy,
    InvalidLimits,
    LimitBytes,
    LimitNodes,
    LimitSlots,
    LimitDepth,
    LimitDefs,
    Unsupported { binding: String, detail: String },
    InvalidImage,
    Runtime(String),
}
fn checked(r: Reply) -> Result<Vec<u8>, SaveIssue> {
    Err(match r.status {
        0 => return Ok(r.data),
        3 => SaveIssue::LimitBytes,
        4 => SaveIssue::LimitNodes,
        5 => SaveIssue::LimitSlots,
        6 => SaveIssue::LimitDepth,
        7 => SaveIssue::LimitDefs,
        8 => SaveIssue::Unsupported {
            detail: r.message(),
            binding: r.info,
        },
        9 => SaveIssue::InvalidImage,
        _ => SaveIssue::Runtime(r.message()),
    })
}
/// Opaque because stock Lua does not validate bytecode safety. Only the
/// creating worker and a trusted checkpoint store may handle these bytes.
pub struct Snapshot(Vec<u8>);
impl Snapshot {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}
impl Vm {
    pub fn image_abi() -> [u8; 32] {
        *include_bytes!(concat!(env!("OUT_DIR"), "/image-abi"))
    }
    fn checksum(&self, body: &[u8]) -> [u8; 32] {
        Sha256::new()
            .chain_update(Self::image_abi())
            .chain_update(Sha256::digest(&self.mounts))
            .chain_update(body)
            .finalize()
            .into()
    }
    pub fn snapshot(&mut self) -> Result<Snapshot, SaveIssue> {
        self.snapshot_with_limits(SnapshotLimits::default())
    }
    pub fn snapshot_with_limits(&mut self, limits: SnapshotLimits) -> Result<Snapshot, SaveIssue> {
        if self.waiting || self.mode != Mode::Live {
            return Err(SaveIssue::Busy);
        }
        let mut bytes = checked(self.invoke(Op::Save, &[], &[], limits.payload()?))?;
        bytes.extend_from_slice(&self.checksum(&bytes));
        Ok(Snapshot(bytes))
    }
    pub fn restore(&mut self, image: &Snapshot) -> Result<(), SaveIssue> {
        self.restore_with_limits(image, SnapshotLimits::default())
    }
    pub fn restore_with_limits(
        &mut self,
        image: &Snapshot,
        limits: SnapshotLimits,
    ) -> Result<(), SaveIssue> {
        // SAFETY: only snapshot_with_limits constructs an opaque Snapshot.
        unsafe { self.restore_verified_with_limits(image.as_bytes(), limits) }
    }
    /// # Safety
    /// As for [`Vm::restore_verified_with_limits`].
    pub unsafe fn restore_verified(&mut self, bytes: &[u8]) -> Result<(), SaveIssue> {
        // SAFETY: caller guarantees native image provenance.
        unsafe { self.restore_verified_with_limits(bytes, SnapshotLimits::default()) }
    }
    /// Restore transactionally into a fresh Lua state with identical mounts.
    ///
    /// # Safety
    /// Caller must establish trusted provenance: only complete, unchanged
    /// bytes produced by this worker with the same ABI and ordered mounts.
    /// The checksum detects corruption, not maliciously crafted bytecode.
    pub unsafe fn restore_verified_with_limits(
        &mut self,
        bytes: &[u8],
        limits: SnapshotLimits,
    ) -> Result<(), SaveIssue> {
        if self.waiting || self.mode != Mode::Live {
            return Err(SaveIssue::Busy);
        }
        let limits = limits.payload()?;
        if bytes.len() <= 32 {
            return Err(SaveIssue::InvalidImage);
        }
        let (body, digest) = bytes.split_at(bytes.len() - 32);
        if body.len() > limits.max_image_bytes {
            return Err(SaveIssue::LimitBytes);
        }
        if self.checksum(body) != digest {
            return Err(SaveIssue::InvalidImage);
        }
        let mut next = Self::create(self.heap, self.cancel.clone(), self.mode)
            .map_err(|e| SaveIssue::Runtime(e.0))?;
        next.control(Op::Mount, &self.mounts, &[])
            .map_err(|e| SaveIssue::Runtime(e.0))?;
        // Dynamic roots must yield to the image's user globals, just as on a live turn.
        checked(next.invoke(Op::Restore, body, &[], limits))?;
        next.control(Op::Install, &self.tools, &[])
            .map_err(|e| SaveIssue::Runtime(e.0))?;
        next.mounts = std::mem::take(&mut self.mounts);
        next.tools = std::mem::take(&mut self.tools);
        next.fresh = false;
        *self = next;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Step;

    #[test]
    fn rejects_corrupt_images_without_replacing_the_live_state() {
        let mut vm = Vm::new().unwrap();
        vm.eval("kept=7").unwrap();
        let bytes = vm.snapshot().unwrap().into_bytes();
        for n in [0, 1, bytes.len() - 1] {
            assert_eq!(
                vm.restore(&Snapshot(bytes[..n].into())),
                Err(SaveIssue::InvalidImage)
            );
        }
        let mut bad = bytes.clone();
        bad[0] ^= 1;
        assert_eq!(vm.restore(&Snapshot(bad)), Err(SaveIssue::InvalidImage));
        // Exercise the graph validator independently of the checksum. None
        // of these data-only images contain a native code record.
        let body = &bytes[..bytes.len() - 32];
        for mut bad in [
            body[..body.len() - 1].to_vec(),
            [body, &[0]].concat(),
            b"?".to_vec(),
        ] {
            bad.extend_from_slice(&vm.checksum(&bad));
            assert_eq!(vm.restore(&Snapshot(bad)), Err(SaveIssue::InvalidImage));
        }
        assert!(
            matches!(vm.eval("kept").unwrap(),Step::Complete{result,..} if result.preview=="7")
        );
    }
}
