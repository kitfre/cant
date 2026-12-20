//! Admission (or the first Execute without an image channel) freezes the
//! entire manifest, even for discovery or an empty set. Only tools may change.
use cant_host::sessions::validate_mounts;
use cant_janet_vm::{Export, Mode, Mount, Vm};
use cant_lang_janet::{CheckedBinding, JANET};
use cant_protocol::runner::{
    MountedPrelude, PreludeCheck, PreludeExport, DEFAULT_MAX_PROTOCOL_BYTES,
};
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
};

pub struct Frozen {
    records: Vec<MountedPrelude>,
    exports: BTreeMap<String, (usize, usize)>,
}

impl Frozen {
    pub fn new(records: Vec<MountedPrelude>) -> io::Result<Self> {
        validate_mounts(JANET, &records).map_err(io::Error::other)?;
        let mut exports = BTreeMap::new();
        for (i, mount) in records.iter().enumerate() {
            for (j, e) in mount.exports.iter().enumerate() {
                exports.insert(e.name.clone(), (i, j));
            }
        }
        Ok(Self { records, exports })
    }

    pub fn records(&self) -> &[MountedPrelude] {
        &self.records
    }

    pub fn install(&self, vm: &mut Vm, mode: Mode) -> io::Result<()> {
        let records = self.records();
        let mut docs = BTreeMap::new();
        for mount in records {
            for e in &mount.exports {
                let mut text = e.signature.clone();
                if let Some(doc) = &e.doc {
                    text.push('\n');
                    text.push_str(doc);
                }
                docs.insert(&e.name, text);
            }
        }
        let lists: Vec<Vec<_>> = records
            .iter()
            .map(|p| {
                p.exports
                    .iter()
                    .map(|e| Export {
                        name: &e.name,
                        doc: &docs[&e.name],
                    })
                    .collect()
            })
            .collect();
        let modules: Vec<_> = records
            .iter()
            .zip(&lists)
            .map(|(p, exports)| Mount {
                source: &p.source,
                exports,
            })
            .collect();
        vm.install_mounts(&modules, mode).map_err(io::Error::other)
    }

    pub fn for_execute<'a>(
        slot: &'a mut Option<Self>,
        vm: &mut Vm,
        records: Vec<MountedPrelude>,
        bindings: &[CheckedBinding],
    ) -> io::Result<&'a Self> {
        let frozen = match slot {
            Some(frozen) if frozen.records != records => {
                return Err(io::Error::other("Changed Janet prelude snapshot"))
            }
            Some(frozen) => frozen,
            None => {
                let frozen = Self::new(records)?;
                frozen.install(vm, Mode::Live)?;
                slot.insert(frozen)
            }
        };
        if !frozen.exports.is_empty()
            && bindings.iter().any(|b| {
                frozen.exports.contains_key(b.name())
                    || frozen.exports.contains_key(&b.path().join("/"))
            })
        {
            return Err(io::Error::other("Janet prelude collides with a binding"));
        }
        Ok(frozen)
    }

    pub fn lookup(&self, name: &str) -> io::Result<(&str, &PreludeExport)> {
        let &(i, j) = self
            .exports
            .get(name)
            .ok_or_else(|| io::Error::other("Inconsistent Janet mounted export"))?;
        let mount = &self.records[i];
        Ok((&mount.name, &mount.exports[j]))
    }
}

pub fn check(input: impl Read, mut output: impl Write) -> io::Result<()> {
    let mut bytes = Vec::new();
    input
        .take(DEFAULT_MAX_PROTOCOL_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > DEFAULT_MAX_PROTOCOL_BYTES {
        return Err(io::Error::other("Oversized Janet prelude check"));
    }
    let PreludeCheck {
        candidate,
        mut siblings,
        reserved,
    } = serde_json::from_slice(&bytes)?;
    let compile = |records| {
        let frozen = Frozen::new(records)?;
        if reserved
            .iter()
            .any(|name| frozen.exports.contains_key(name))
        {
            return Err(io::Error::other("Reserved Janet prelude export"));
        }
        // The VM owns a thread-local slot. Drop it between independent checks.
        let mut vm = Vm::new().map_err(io::Error::other)?;
        frozen.install(&mut vm, Mode::Pure)
    };
    if !siblings.is_empty() {
        compile(vec![candidate.clone()])?;
    }
    siblings.push(candidate);
    siblings.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    compile(siblings)?;
    output.write_all(b"true")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Registry;
    use cant_protocol::runner::RunnerReplOp;
    use sha2::{Digest, Sha256};

    fn card() -> MountedPrelude {
        let mut p = MountedPrelude {
            name: "cards".into(),
            language: JANET.id.into(),
            preview_kinds: vec![],
            source: "(defn demo/card [x] x)".into(),
            exports: vec![PreludeExport {
                name: "demo/card".into(),
                signature: "(demo/card x)".into(),
                doc: Some(format!("{}find-this-tail", "x".repeat(3000))),
            }],
            sha256: String::new(),
        };
        let bytes =
            serde_json::to_vec(&(&p.language, &p.preview_kinds, &p.source, &p.exports)).unwrap();
        p.sha256 = format!("{:x}", Sha256::digest(bytes));
        p
    }

    #[test]
    fn search_matches_beyond_native_and_display_clips_and_locks_the_owner() {
        let mut vm = Vm::new().unwrap();
        let mut slot = None;
        let mut p = card();
        let frozen = Frozen::for_execute(&mut slot, &mut vm, vec![p.clone()], &[]).unwrap();
        let op = RunnerReplOp::Search {
            query: Some("FIND-THIS-TAIL".into()),
            origin: None,
            offset: None,
            limit: None,
        };
        let page = Registry::default()
            .metadata(&mut vm, frozen, op)
            .unwrap()
            .unwrap();
        assert_eq!(page["total"], 1);
        let item = &page["items"][0];
        assert_eq!(item["mount"], "cards");
        assert_eq!(item["docTruncated"], true);
        assert_eq!(item["doc"].as_str().unwrap().len(), 2048);
        // A rename keeps the content hash, but changes discovery provenance.
        p.name = "renamed".into();
        validate_mounts(JANET, std::slice::from_ref(&p)).unwrap();
        assert!(Frozen::for_execute(&mut slot, &mut vm, vec![p], &[]).is_err());
    }

    #[test]
    fn preseeded_empty_set_never_installs_after_admission() {
        let mut vm = Vm::new().unwrap();
        let frozen = Frozen::new(vec![]).unwrap();
        frozen.install(&mut vm, Mode::Live).unwrap();
        vm.install(&[]).unwrap();
        let mut slot = Some(frozen);
        Frozen::for_execute(&mut slot, &mut vm, vec![], &[]).unwrap();
        assert!(Frozen::for_execute(&mut slot, &mut vm, vec![card()], &[]).is_err());
    }
}
