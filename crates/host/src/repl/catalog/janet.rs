//! Non-authorizing generation locks. No callable, projection, route,
//! incarnation, documentation or schema is part of the durable record.
use super::*;
use crate::store::janet::MAX_RESERVATIONS;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Reservations {
    version: u8,
    builtins: [u8; 32],
    entries: Vec<Entry>,
}
#[derive(Serialize, Deserialize)]
struct Entry(String, String, Owner, bool, String, String, usize);

fn fingerprint(catalog: &CapabilityCatalog) -> Option<([u8; 32], usize)> {
    let mut shapes = catalog
        .metas()
        .into_iter()
        .map(|m| {
            let mut bytes = crate::adapter::contract_bytes(&m).ok()?;
            bytes.push(u8::from(m.arguments == Arguments::Spread));
            Some(bytes)
        })
        .collect::<Option<Vec<_>>>()?;
    shapes.sort_unstable();
    let mut hash = blake3::Hasher::new();
    for b in &shapes {
        hash.update(&(b.len() as u64).to_be_bytes());
        hash.update(b);
    }
    Some((*hash.finalize().as_bytes(), shapes.len()))
}

impl GenerationContracts {
    pub(in crate::repl) fn pack(&self, catalog: &CapabilityCatalog) -> Option<Vec<u8>> {
        if self.sealed || !self.exports.is_empty() {
            return None;
        }
        let (builtins, _) = fingerprint(catalog)?;
        let mut entries = self
            .paths
            .iter()
            .map(|(path, c)| {
                Entry(
                    path.clone(),
                    c.binding.clone(),
                    c.owner,
                    c.spread,
                    c.shape.to_hex().to_string(),
                    c.reservation.0.clone(),
                    c.reservation.1,
                )
            })
            .collect::<Vec<_>>();
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut bytes = vec![0; MAX_RESERVATIONS];
        let mut out = std::io::Cursor::new(&mut bytes[..]);
        serde_json::to_writer(
            &mut out,
            &Reservations {
                version: 1,
                builtins,
                entries,
            },
        )
        .ok()?;
        let len = out.position() as usize;
        bytes.truncate(len);
        bytes.shrink_to_fit();
        Some(bytes)
    }

    pub(in crate::repl) fn unpack(
        bytes: &[u8],
        catalog: &CapabilityCatalog,
        language: &dyn GuestLanguage,
    ) -> Option<Self> {
        if bytes.len() > MAX_RESERVATIONS {
            return None;
        }
        let r: Reservations = serde_json::from_slice(bytes).ok()?;
        let (builtins, count) = fingerprint(catalog)?;
        if r.version != 1 || builtins != r.builtins || count + r.entries.len() > MAX_BINDINGS {
            return None;
        }
        let mut locks = Self::default();
        for Entry(path, binding, owner, spread, shape, tool, cost) in r.entries {
            let api_path = path.split('/').map(str::to_owned).collect::<Vec<_>>();
            let fallback = crate::capability::tool_path(&tool).join("/");
            locks.bytes = locks.bytes.checked_add(cost)?;
            locks.replies += usize::from(owner == Owner::Reply);
            if cost == 0
                || locks.bytes > MAX_CONTRACT_BYTES
                || locks.replies > MAX_REPLY_NAMES
                || !language.admits_path(&api_path)
                || language.binding_key(&api_path) != binding
                || [&path, &binding, &fallback, &tool]
                    .iter()
                    .any(|n| locks.names.contains(*n))
            {
                return None;
            }
            locks
                .names
                .extend([path.clone(), binding.clone(), fallback, tool.clone()]);
            locks.paths.insert(
                path,
                Contract {
                    binding,
                    owner,
                    spread,
                    shape: blake3::Hash::from_hex(shape).ok()?,
                    reservation: (tool, cost),
                },
            );
        }
        Some(locks)
    }
}
