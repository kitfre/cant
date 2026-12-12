//! Per-workspace result snapshots. Steel's callbacks are Send + Sync but its GC values
//! are not. Copy only bounded data; never root guest code, heaps or backing collections.
use crate::{json, register};
use serde_json::Value;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard},
};
use steel::{gc::Gc, rvals::Result as SteelResult, steel_vm::engine::Engine, SteelVal};

const MAX_COUNT: usize = 16;
const MAX_BYTES: usize = 4 * 1024 * 1024;
const MAX_NODES: usize = 65_536;
const MAX_DEPTH: usize = 64;

#[derive(Clone, Default)]
pub(super) struct Results(Arc<Mutex<Store>>);

#[derive(Default)]
struct Store {
    entries: VecDeque<Entry>,
    // Distinguish an evicted result from a skipped or unknown submission. At most
    // MAX_EVALUATIONS IDs over this workspace's lifetime; never retain the value.
    evicted: Vec<u64>,
}

struct Entry {
    id: u64,
    kind: &'static str,
    bytes: usize,
    data: Data,
}

impl Results {
    pub(super) fn install(engine: &mut Engine) -> Self {
        let results = Self::default();
        let store = results.clone();
        register(engine, "result", move |args| {
            let [id] = args else {
                return Err(json::arity_error("result", "1", args.len()));
            };
            let SteelVal::IntV(id) = id else {
                return Err(json::type_error("result", "a submission ID", id));
            };
            if *id <= 0 {
                return Err(json::argument_error(
                    "result: expected a positive submission ID",
                ));
            }
            let id = *id as u64;
            let store = store.lock()?;
            if let Some(entry) = store.entries.iter().find(|entry| entry.id == id) {
                return entry.data.restore();
            }
            let reason = if store.evicted.contains(&id) {
                "evicted"
            } else {
                "not retained in this workspace"
            };
            Err(json::error(format!(
                "result {id} was {reason}; see (results)"
            )))
        });
        let store = results.clone();
        register(engine, "last-result", move |args| {
            if !args.is_empty() {
                return Err(json::arity_error("last-result", "0", args.len()));
            }
            store
                .lock()?
                .entries
                .back()
                .ok_or_else(|| json::error("no retained results in this workspace"))?
                .data
                .restore()
        });
        let store = results.clone();
        register(engine, "results", move |args| {
            if !args.is_empty() {
                return Err(json::arity_error("results", "0", args.len()));
            }
            json::from_json(&Value::Array(
                store
                    .lock()?
                    .entries
                    .iter()
                    .rev()
                    .map(|entry| json!({"id":entry.id,"type":entry.kind,"bytes":entry.bytes}))
                    .collect(),
            ))
        });
        results
    }

    fn lock(&self) -> SteelResult<MutexGuard<'_, Store>> {
        self.0
            .lock()
            .map_err(|_| json::error("Result store lock failed"))
    }

    pub(super) fn remember(&self, id: u64, value: &SteelVal, reply: &mut Value) -> SteelResult<()> {
        reply["retained"] = json!(false);
        if matches!(value, SteelVal::Void) {
            return Ok(());
        }
        let truncated = reply["truncated"] == true;
        let mut budget = Budget {
            bytes: MAX_BYTES,
            nodes: MAX_NODES,
        };
        let data = match budget.copy(value, 0) {
            Ok(data) => data,
            Err(reason) => {
                let prefix = if truncated {
                    "Value preview truncated. "
                } else {
                    ""
                };
                reply["retentionReason"] = json!(reason);
                reply["resultHint"] = json!(format!(
                    "{prefix}Result not retained: {reason}. Use a definition to keep it."
                ));
                return Ok(());
            }
        };
        let bytes = MAX_BYTES - budget.bytes;
        let mut store = self.lock()?;
        let Store { entries, evicted } = &mut *store;
        let mut total = bytes + entries.iter().map(|entry| entry.bytes).sum::<usize>();
        let start = evicted.len();
        while entries.len() >= MAX_COUNT || total > MAX_BYTES {
            let oldest = entries.pop_front().unwrap();
            total -= oldest.bytes;
            evicted.push(oldest.id);
        }
        entries.push_back(Entry {
            id,
            kind: json::type_name(value),
            bytes,
            data,
        });
        reply["retained"] = json!(true);
        if evicted.len() > start {
            reply["evicted"] = json!(&evicted[start..]);
        }
        if truncated {
            reply["resultHint"] = json!(format!("Value preview truncated; full value retained as (result {id}). Explore with shape, page or lines."));
        }
        Ok(())
    }
}

// Boxed slices keep byte accounting independent of collection capacity. Count shared
// subtrees each time they occur; a compact guest DAG must not expand without limit.
enum Data {
    Null,
    Void,
    Bool(bool),
    Int(isize),
    Float(f64),
    Char(char),
    String(Box<str>),
    Symbol(Box<str>),
    List(Box<[Data]>),
    Vector(Box<[Data]>),
    Pair(Box<(Data, Data)>),
    Hash(Box<[(Data, Data)]>),
}

struct Budget {
    bytes: usize,
    nodes: usize,
}

impl Budget {
    fn copy(&mut self, value: &SteelVal, depth: usize) -> Result<Data, &'static str> {
        if depth > MAX_DEPTH || self.nodes == 0 {
            return Err("depth or node limit exceeded");
        }
        self.nodes -= 1;
        let extra = match value {
            SteelVal::StringV(s) | SteelVal::SymbolV(s) => s.len(),
            _ => 0,
        };
        self.bytes = self
            .bytes
            .checked_sub(size_of::<Data>() + extra)
            .ok_or("4 MiB limit exceeded")?;
        let mut child = |v: &SteelVal| self.copy(v, depth + 1);
        Ok(match value {
            SteelVal::Void => Data::Void,
            SteelVal::BoolV(v) => Data::Bool(*v),
            SteelVal::IntV(v) => Data::Int(*v),
            SteelVal::NumV(v) => Data::Float(*v),
            SteelVal::CharV(v) => Data::Char(*v),
            SteelVal::StringV(v) => Data::String(v.as_str().into()),
            SteelVal::SymbolV(v) => Data::Symbol(v.as_str().into()),
            SteelVal::ListV(v) => Data::List(v.iter().map(child).collect::<Result<_, _>>()?),
            SteelVal::VectorV(v) => Data::Vector(v.iter().map(child).collect::<Result<_, _>>()?),
            SteelVal::Pair(v) => Data::Pair(Box::new((child(v.car_ref())?, child(v.cdr_ref())?))),
            SteelVal::HashMapV(v) => Data::Hash(
                v.iter()
                    .map(|(k, v)| Ok((child(k)?, child(v)?)))
                    .collect::<Result<_, &'static str>>()?,
            ),
            _ if json::is_null(value) => Data::Null,
            _ => return Err("contains mutable, executable or unsupported data"),
        })
    }
}

impl Data {
    fn restore(&self) -> SteelResult<SteelVal> {
        Ok(match self {
            Self::Null => json::null(),
            Self::Void => SteelVal::Void,
            Self::Bool(v) => SteelVal::BoolV(*v),
            Self::Int(v) => SteelVal::IntV(*v),
            Self::Float(v) => SteelVal::NumV(*v),
            Self::Char(v) => SteelVal::CharV(*v),
            Self::String(v) => SteelVal::StringV(v.as_ref().into()),
            Self::Symbol(v) => SteelVal::SymbolV(v.as_ref().into()),
            Self::List(v) => SteelVal::ListV(
                v.iter()
                    .map(Data::restore)
                    .collect::<SteelResult<Vec<_>>>()?
                    .into(),
            ),
            Self::Vector(v) => steel::Vector::from_iter(
                v.iter()
                    .map(Data::restore)
                    .collect::<SteelResult<Vec<_>>>()?,
            )
            .into(),
            Self::Pair(v) => {
                steel::primitives::lists::cons(&mut v.0.restore()?, &mut v.1.restore()?)?
            }
            Self::Hash(v) => {
                let mut map = steel::HashMap::new();
                for (key, value) in v {
                    map.insert(key.restore()?, value.restore()?);
                }
                SteelVal::HashMapV(Gc::new(map).into())
            }
        })
    }
}
