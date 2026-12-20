use super::{Encoder, Error, Op, Vm};

pub struct Mount<'a> {
    pub source: &'a str,
    pub exports: &'a [Export<'a>],
}

pub struct Export<'a> {
    pub name: &'a str,
    /// Manifest signature followed by an optional newline and description.
    pub doc: &'a str,
}

#[derive(Clone, Copy)]
pub enum Mode {
    Live,
    /// For validation and one-shot computation. No tools or image transfer.
    Pure,
}

impl Vm {
    /// Freeze the complete ordered set once, immediately after creation.
    /// The worker validates the manifest, order, digest and catalog reservations.
    /// Only declarations are compiled; no module initializer is executed.
    /// Discard the VM on failure. Later tool installations never replace mounts.
    pub fn install_mounts(&mut self, mounts: &[Mount<'_>], mode: Mode) -> Result<(), Error> {
        let mut data = Encoder::default();
        data.word(u32::from(matches!(mode, Mode::Pure)))?;
        if mounts.len() > 32 {
            return Err(Error("too many Janet mounts"));
        }
        for mount in mounts {
            if mount.source.len() > 64 * 1024
                || mount.source.contains('\0')
                || mount.exports.len() > 128
            {
                return Err(Error("invalid Janet mount"));
            }
            data.string(mount.source)?;
            data.word(mount.exports.len() as u32)?;
            for export in mount.exports {
                if export.name.is_empty()
                    || export.name.len() > 128
                    || export.name.contains('\0')
                    || export.doc.trim().is_empty()
                    || export.doc.len() > 512 + 1 + 4096
                    || export.doc.contains('\0')
                {
                    return Err(Error("invalid Janet export"));
                }
                data.string(export.name)?;
                data.string(export.doc)?;
            }
        }
        self.control(Op::Mounts, &data.bytes)
    }
}
