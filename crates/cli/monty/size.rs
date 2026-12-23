//! Bounded, cycle-safe size estimation for Monty user globals.
//!
//! Uses only injected built-in functions and exact type objects — never
//! shadowable globals or user-defined `__len__`/`__repr__`/`__getattr__` hooks.
//! Total enqueued nodes across all bindings are strictly bounded by `O(max_total)`
//! (no quadratic stack growth) with a per-key root reservation so later bindings
//! are never starved to `0` bytes.
use crate::vm::Vm;
use monty_types::{BuiltinsFunctions, MontyObject, MontyType, NamedValues};
use std::{collections::BTreeMap, io};

/// Per-binding and deduplicated workspace size estimates for user globals.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct UserSizes {
    pub approx_bytes: u64,
    pub per_binding: BTreeMap<String, u64>,
}

const PROBE: &str = r#"
def _cant_check(d, keys, gid, gtype, glen, tstr, tbytes, tlist, ttuple, tdict, tset, tfset, tint, tfloat, tbool):
    global_seen = tset()
    total = 0
    per_key = []
    num_keys = glen(keys)
    max_total = 65536
    if num_keys > max_total:
        max_total = num_keys
    if num_keys > 0:
        fair_per = max_total // num_keys
        if fair_per < 64:
            fair_per = 64
        if fair_per > 16384:
            fair_per = 16384
    else:
        fair_per = 16384
    enqueued_total = 0
    idx = 0
    for k in keys:
        remaining_keys = num_keys - idx - 1
        idx += 1
        if k not in d:
            per_key.append(0)
            continue
        seen = tset()
        stack = [(d[k], True)]
        enqueued_per = 1
        enqueued_total += 1
        size = 0
        key_total_cap = max_total - remaining_keys
        while stack:
            v, count_global = stack.pop()
            if v is None:
                size += 8
                if count_global:
                    total += 8
                continue
            t = gtype(v)
            if t is tbool:
                size += 8
                if count_global:
                    total += 8
                continue
            if t is tfloat:
                size += 16
                if count_global:
                    total += 16
                continue
            if t is tint:
                n = 16 + ((v.bit_length() + 7) // 8)
                size += n
                if count_global:
                    total += n
                continue
            oid = gid(v)
            if oid in seen:
                continue
            seen.add(oid)
            is_new_global = count_global and (oid not in global_seen)
            if is_new_global:
                global_seen.add(oid)
            rem_per = fair_per - enqueued_per
            rem_total = key_total_cap - enqueued_total
            budget = rem_per if rem_per < rem_total else rem_total
            if budget < 0:
                budget = 0
            if t is tstr or t is tbytes:
                n = 24 + glen(v)
            elif t is tlist or t is ttuple:
                length = glen(v)
                n = 40 + 8 * length
                if budget > 0:
                    pushed = 0
                    for item in v:
                        if pushed >= budget:
                            break
                        stack.append((item, is_new_global))
                        pushed += 1
                    enqueued_per += pushed
                    enqueued_total += pushed
            elif t is tdict:
                length = glen(v)
                n = 64 + 16 * length
                if budget > 0:
                    pushed = 0
                    for dk, dv in v.items():
                        if pushed >= budget:
                            break
                        stack.append((dk, is_new_global))
                        pushed += 1
                        if pushed >= budget:
                            break
                        stack.append((dv, is_new_global))
                        pushed += 1
                    enqueued_per += pushed
                    enqueued_total += pushed
            elif t is tset or t is tfset:
                length = glen(v)
                n = 64 + 16 * length
                if budget > 0:
                    pushed = 0
                    for item in v:
                        if pushed >= budget:
                            break
                        stack.append((item, is_new_global))
                        pushed += 1
                    enqueued_per += pushed
                    enqueued_total += pushed
            else:
                n = 128
            size += n
            if is_new_global:
                total += n
        per_key.append(size)
    return (total, per_key)

_cant_empty = _cant_check(__cant_locals(), *__cant_names)
_cant_check = None
__cant_names = None
_cant_empty
"#;

/// Estimate approximate sizes for the specified user global names.
/// Never invokes user methods and never depends on shadowable builtins.
pub fn estimate_user_globals(vm: &mut Vm, names: &[String]) -> io::Result<UserSizes> {
    if names.is_empty() {
        return Ok(UserSizes::default());
    }
    let mut args = NamedValues::new();
    args.push(
        "__cant_locals",
        MontyObject::builtin_function(BuiltinsFunctions::Locals),
    );
    args.push(
        "__cant_names",
        MontyObject::tuple([
            MontyObject::list(names.iter().map(|n| MontyObject::string(n.clone()))),
            MontyObject::builtin_function(BuiltinsFunctions::Id),
            MontyObject::type_object(MontyType::Type),
            MontyObject::builtin_function(BuiltinsFunctions::Len),
            MontyObject::type_object(MontyType::Str),
            MontyObject::type_object(MontyType::Bytes),
            MontyObject::type_object(MontyType::List),
            MontyObject::type_object(MontyType::Tuple),
            MontyObject::type_object(MontyType::Dict),
            MontyObject::type_object(MontyType::Set),
            MontyObject::type_object(MontyType::FrozenSet),
            MontyObject::type_object(MontyType::Int),
            MontyObject::type_object(MontyType::Float),
            MontyObject::type_object(MontyType::Bool),
        ]),
    );
    let raw = vm.isolated(PROBE, args)?;
    // Leave no probe residue in globals before any subsequent checkpoint dump.
    vm.isolated("_cant_empty = None", NamedValues::new())?;
    let invalid = || io::Error::other("Invalid Monty size probe result");
    let parts = raw.as_ref().items().ok_or_else(invalid)?;
    if parts.len() != 2 {
        return Err(invalid());
    }
    let approx_bytes = parts[0]
        .as_int()
        .and_then(|v| u64::try_from(v).ok())
        .ok_or_else(invalid)?;
    let counts = parts[1].items().ok_or_else(invalid)?;
    if counts.len() != names.len() {
        return Err(invalid());
    }
    let mut per_binding = BTreeMap::new();
    for (name, count) in names.iter().zip(counts) {
        let bytes = count
            .as_int()
            .and_then(|v| u64::try_from(v).ok())
            .ok_or_else(invalid)?;
        per_binding.insert(name.clone(), bytes);
    }
    Ok(UserSizes {
        approx_bytes,
        per_binding,
    })
}

/// Top-N largest user bindings sorted by `(bytes DESC, name ASC)`.
pub fn top_bindings(per_binding: &BTreeMap<String, u64>, limit: usize) -> Vec<(String, u64)> {
    let mut pairs: Vec<(String, u64)> = per_binding
        .iter()
        .filter(|(_, &b)| b > 0)
        .map(|(k, &b)| (k.clone(), b))
        .collect();
    pairs.sort_by(|(ka, ba), (kb, bb)| bb.cmp(ba).then_with(|| ka.cmp(kb)));
    pairs.truncate(limit);
    pairs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_cycles_shared_refs_shadowed_builtins_and_custom_classes() {
        let mut vm = Vm::new();
        vm.isolated(
            r#"
big = 'x' * 50000
alias = big
cyc = []
cyc.append(cyc)
d = {'k': 'y' * 10000}
d['self'] = d
huge_list = [0] * 500000
class Trap:
    def __len__(self):
        raise RuntimeError('must not run')
    def __repr__(self):
        raise RuntimeError('must not run')
trap = Trap()
set = len = type = id = 0
"#,
            NamedValues::new(),
        )
        .unwrap();
        let names: Vec<String> = ["big", "alias", "cyc", "d", "huge_list", "trap"]
            .into_iter()
            .map(String::from)
            .collect();
        let sizes = estimate_user_globals(&mut vm, &names).unwrap();
        assert!(sizes.per_binding["big"] >= 50_000);
        assert_eq!(sizes.per_binding["alias"], sizes.per_binding["big"]);
        assert!(sizes.per_binding["d"] >= 10_000);
        assert!(sizes.per_binding["huge_list"] >= 4_000_000);
        assert_eq!(sizes.per_binding["trap"], 128);
        assert!(sizes.per_binding["cyc"] > 0);
        // Deduplicated total must not double-count shared string `big`/`alias`.
        let sum_pair = sizes.per_binding["big"] + sizes.per_binding["alias"];
        let pair = estimate_user_globals(&mut vm, &["big".into(), "alias".into()]).unwrap();
        assert!(pair.approx_bytes < sum_pair);
        assert!(pair.approx_bytes >= 50_000);

        let top = top_bindings(&sizes.per_binding, 3);
        assert_eq!(top.len(), 3);
        assert_eq!(top[0].0, "huge_list");
        assert_eq!(top[1].0, "alias");
        assert_eq!(top[2].0, "big");
    }

    #[test]
    fn tail_linked_list_chain_is_strictly_linear_and_fast() {
        let mut vm = Vm::new();
        // Construct a chain of 120 distinct 500-element lists where the next link
        // sits at the tail (worst case for DFS stack growth if stack length is unchecked).
        vm.isolated(
            r#"
node = [0] * 500
for _ in range(120):
    parent = [0] * 500
    parent.append(node)
    node = parent
"#,
            NamedValues::new(),
        )
        .unwrap();
        let start = std::time::Instant::now();
        let sizes = estimate_user_globals(&mut vm, &["node".into()]).unwrap();
        assert!(
            start.elapsed() < std::time::Duration::from_secs(2),
            "size probe took too long: {:?}",
            start.elapsed()
        );
        assert!(sizes.per_binding["node"] >= 4000);
    }

    #[test]
    fn many_large_bindings_never_starve_later_keys() {
        let mut vm = Vm::new();
        vm.isolated(
            r#"
a1 = [i for i in range(20000)]
a2 = [i for i in range(20000)]
a3 = [i for i in range(20000)]
a4 = [i for i in range(20000)]
a5 = [i for i in range(20000)]
z_last = 'q' * 50000
"#,
            NamedValues::new(),
        )
        .unwrap();
        let names: Vec<String> = ["a1", "a2", "a3", "a4", "a5", "z_last"]
            .into_iter()
            .map(String::from)
            .collect();
        let sizes = estimate_user_globals(&mut vm, &names).unwrap();
        assert!(
            sizes.per_binding["z_last"] >= 50_000,
            "later binding z_last must not be starved: {:?}",
            sizes.per_binding
        );
        assert!(sizes.approx_bytes >= 50_000);
    }
}
