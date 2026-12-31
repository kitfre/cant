use super::{Encoder, Error, Op, Reader, Vm};

/// The runner owns admission, reserved catalog roots and source hashing.
#[derive(Debug, Clone, Copy)]
pub struct ProjectModule<'a> {
    pub name: &'a str,
    pub source: &'a str,
    pub sha256: &'a str,
    pub origin: &'a str,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModuleExport {
    /// Unqualified, e.g. `wait-for`.
    pub name: String,
    pub params: Vec<String>,
    pub doc: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedExport {
    pub sha256: String,
    pub origin: String,
    pub params: Vec<String>,
    pub doc: String,
}

impl ProjectModule<'_> {
    pub(super) fn encode(self, data: &mut Encoder) -> Result<(), Error> {
        if self.name.len() > 48
            || !self.name.starts_with(|c: char| c.is_ascii_lowercase())
            || !self
                .name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
            || self.source.len() > 64 * 1024
            || self.sha256.len() != 64
            || !self
                .sha256
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
            || !matches!(self.origin, "repo" | "global" | "workspace")
        {
            return Err(Error("invalid Janet project module"));
        }
        data.string(self.name)?;
        data.string(self.sha256)?;
        data.string(self.origin)?;
        data.string(self.source)
    }
}

impl Vm {
    /// Read declaration syntax only. No compilation, name resolution, macro
    /// expansion or guest evaluation. Malformed sources yield an empty list;
    /// lifecycle and protocol faults remain errors.
    pub fn module_exports(
        &mut self,
        module: ProjectModule<'_>,
    ) -> Result<Vec<ModuleExport>, Error> {
        let mut data = Encoder::default();
        module.encode(&mut data)?;
        let (tag, report) = self.run(Op::ModuleExports, &data.bytes)?;
        match (tag, report.printed) {
            (0, 0) => Reader::new(&self.buffer[..report.len]).module_exports(),
            (4, 0) => Ok(Vec::new()),
            _ => Err(Error("invalid Janet module discovery response")),
        }
    }
}
