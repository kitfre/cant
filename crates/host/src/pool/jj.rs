//! Jujutsu operations share one store, not a working copy. All graph queries
//! are pinned; the only staged operation ever integrated is the verified Q.
use super::{vcs::*, *};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
};

async fn jj(p: &Path, args: &[&str]) -> Result<String> {
    run(p, Vcs::Jj, args).await?.success()
}
// Unlike pinned graph queries, these commands can snapshot the disk into
// the shared store. Never snapshot orphaned overlay staging bytes.
async fn snapshotting(
    repo: &Repository,
    slot: &SlotRecord,
    held: &overlay::Reservation,
    args: &[&str],
) -> Result<()> {
    held.reject_staging(repo, slot).await?;
    held.run(&slot.path, Vcs::Jj, args).await?;
    Ok(())
}
async fn at(p: &Path, op: &str, args: &[&str]) -> Result<String> {
    let mut cmd = vec!["--ignore-working-copy", "--at-op", op];
    cmd.extend(args);
    jj(p, &cmd).await
}
fn hex_op(id: &str) -> Result<()> {
    ensure(id.len() == 128 && id.bytes().all(|b| b.is_ascii_hexdigit()))
}
pub(super) async fn live(p: &Path) -> Result<String> {
    // Do not let a read-only query implicitly reconcile concurrent heads.
    let heads = store(p)?.join("op_heads/heads");
    canonical(&heads)?;
    let mut entries = safe(fs::read_dir(heads))?;
    let head = safe(entries.next().ok_or(PoolError::Unsafe)?)?;
    ensure(entries.next().is_none() && safe(head.file_type())?.is_file())?;
    let op = safe(head.file_name().into_string())?;
    hex_op(&op)?;
    ensure(at(p, "@", &["op", "log", "-G", "-n1", "-T", "id"]).await? == op)?;
    Ok(op)
}
fn id(r: &Revision) -> String {
    format!("commit_id({})", r.0)
}
async fn log(p: &Path, op: &str, set: &str, template: &str) -> Result<String> {
    at(p, op, &["log", "-G", "-r", set, "-T", template]).await
}
pub(super) fn store(p: &Path) -> Result<PathBuf> {
    let dot = p.join(".jj");
    canonical(&dot)?;
    let repo = dot.join("repo");
    let store = if repo.is_dir() {
        canonical(&repo)?;
        repo
    } else {
        safe(dot.join(metadata(&repo)?).canonicalize())?
    };
    ensure(
        store.ends_with(".jj/repo")
            && metadata(&store.join("store/type"))? == "git"
            && metadata(&dot.join("working_copy/type"))? == "local",
    )?;
    for cfg in [
        dot.join("config.toml"),
        dot.join("working_copy/config.toml"),
        store.join("config.toml"),
    ] {
        ensure(absent(&cfg))?;
    }
    Ok(store)
}
pub(super) fn git_dir(store: &Path) -> Result<PathBuf> {
    let root = store.join("store");
    let dir = match metadata(&root.join("git_target"))?.as_str() {
        "git" => root.join("git"),
        "../../../.git" => store
            .ancestors()
            .nth(2)
            .ok_or(PoolError::Unsafe)?
            .join(".git"),
        _ => return Err(PoolError::Unsafe),
    };
    canonical(&dir)?;
    Ok(dir)
}
pub(super) async fn identify(p: &Path) -> Result<(RepoId, Vcs)> {
    let repo = store(p)?;
    let git = git_dir(&repo)?;
    git::validate(&git).await?;
    let o = live(p).await?;
    ensure(
        at(p, &o, &["workspace", "root"]).await?.trim_end() == string(p)?
            && at(p, &o, &["git", "root"]).await?.trim_end() == string(&git)?,
    )?;
    Ok((key(&repo), Vcs::Jj))
}
fn workspace(repo: &Repository, s: &SlotRecord) -> String {
    format!("cant-{}-{}", &repo.id.0[..16], s.index)
}

// The cheap lease/renew path must not invoke jj or snapshot. Read only the
// length-delimited fields of the local 0.47 checkout and workspace index.
// An unknown layout deliberately invalidates registration.
fn field<'a>(buf: &mut &'a [u8], tag: u8) -> Result<&'a [u8]> {
    ensure(buf.first() == Some(&tag))?;
    *buf = &buf[1..];
    let mut len = 0;
    for shift in [0, 7, 14, 21] {
        let (&byte, rest) = buf.split_first().ok_or(PoolError::Unsafe)?;
        *buf = rest;
        len |= usize::from(byte & 127) << shift;
        if byte < 128 {
            let (value, tail) = buf.split_at_checked(len).ok_or(PoolError::Unsafe)?;
            *buf = tail;
            return Ok(value);
        }
    }
    Err(PoolError::Unsafe)
}
fn checkout_op(p: &Path, workspace: &str) -> Result<[u8; 64]> {
    let checkout = metadata_bytes(&p.join(".jj/working_copy/checkout"))?;
    let mut data = checkout.as_slice();
    let op = safe(field(&mut data, 18)?.try_into())?;
    ensure(field(&mut data, 26)? == workspace.as_bytes() && data.is_empty())?;
    Ok(op)
}
pub(super) fn registration(repo: &Repository, s: &SlotRecord) -> Result<()> {
    let root = repo.store()?;
    ensure(store(&s.path)? == root && absent(&s.path.join(".git")))?;
    let w = workspace(repo, s);
    checkout_op(&s.path, &w)?;
    let index = metadata_bytes(&root.join("workspace_store/index"))?;
    let mut data = index.as_slice();
    let mut found = false;
    while !data.is_empty() {
        let mut entry = field(&mut data, 10)?;
        let name = field(&mut entry, 10)?;
        let path = safe(std::str::from_utf8(field(&mut entry, 18)?))?;
        ensure(entry.is_empty())?;
        if name == w.as_bytes() {
            ensure(!found && safe(root.join(path).canonicalize())? == s.path)?;
            found = true;
        }
    }
    ensure(found)
}
fn base_revset(name: &str) -> String {
    if let Some(oid) = super::cant_base_oid(name) {
        format!("commit_id({oid})")
    } else {
        format!(r#"exactly(bookmarks(exact:"{name}"),1)"#)
    }
}

async fn bookmark(p: &Path, op: &str, name: &str) -> Result<Revision> {
    let set = if let Some(oid) = super::cant_base_oid(name) {
        format!("commit_id({oid})")
    } else {
        let value = at(
            p,
            op,
            &[
                "bookmark",
                "list",
                &format!("exact:{name}"),
                "-T",
                r#"if(!remote, conflict ++ "\n")"#,
            ],
        )
        .await?;
        if value.is_empty() {
            return Err(PoolError::NotFound);
        }
        ensure(value == "false\n")?;
        format!(r#"exactly(bookmarks(exact:"{name}"),1)"#)
    };
    let target = revision(&log(p, op, &set, "commit_id").await?)?;
    ensure(
        log(
            p,
            op,
            &format!("{} & (conflicts() | divergent())", id(&target)),
            "commit_id",
        )
        .await?
        .is_empty(),
    )?;
    Ok(target)
}
pub(super) async fn target(p: &Path, name: &str) -> Result<Revision> {
    bookmark(p, &live(p).await?, name).await
}
pub(super) async fn provision(
    repo: &Repository,
    s: &SlotRecord,
    base: &Base,
    reservation: &overlay::Reservation,
) -> Result<()> {
    let w = workspace(repo, s);
    let r = &repo.source;
    let op = live(r).await?;
    ensure(bookmark(r, &op, &base.name).await? == base.rev)?;
    if s.anchor.is_none() {
        ensure(
            !at(r, &op, &["workspace", "list", "-T", r#"name ++ "\n""#])
                .await?
                .lines()
                .any(|n| n == w),
        )?;
        reservation.verify(&s.path)?;
        jj(
            r,
            &[
                "--at-op",
                &op,
                "workspace",
                "add",
                "--no-colocate",
                "--sparse-patterns",
                "full",
                "--name",
                &w,
                "-r",
                &id(&base.rev),
                string(&s.path)?,
            ],
        )
        .await?;
    } else if previous(s)?.head != base.rev || !scratch_author_matches(&s.path, &op).await? {
        overlay::protect_cache(repo, &s.path, &base.rev).await?;
        snapshotting(repo, s, reservation, &["new", &id(&base.rev)]).await?;
    }
    reservation.verify(&s.path)?;
    ensure(
        at(r, &live(r).await?, &["workspace", "root", "--name", &w])
            .await?
            .trim_end()
            == string(&s.path)?,
    )?;
    Ok(())
}

// A peer's `jj commit` leaves a new scratch under the peer's identity. Old
// pools may also have an untouched placeholder scratch on the same base.
async fn scratch_author_matches(p: &Path, op: &str) -> Result<bool> {
    let value = log(p, op, "@", "json(author)").await?;
    let current: author::Author = safe(serde_json::from_str(&value))?;
    Ok(&current == author::operator(Vcs::Jj).await)
}

struct Scratch {
    wc: Revision,
    head: Revision,
    dirty: Option<DirtyReason>,
}
async fn scratch(p: &Path, op: &str) -> Result<Scratch> {
    let template = concat!(
        r#"commit_id ++ " " ++ empty ++ " " ++ conflict ++ " " ++ description.len()"#,
        r#" ++ " " ++ parents.map(|p| p.commit_id()).join(",")"#,
    );
    let text = log(p, op, "@", template).await?;
    let parts = text.split(' ').collect::<Vec<_>>();
    let [wc, empty, conflict, len, parent] = parts.as_slice() else {
        return Err(PoolError::Unsafe);
    };
    let dirty = match (*empty, *conflict, *len) {
        (_, "true", _) => Some(DirtyReason::Conflict),
        ("true", "false", "0") => None,
        _ => Some(DirtyReason::Edits),
    };
    Ok(Scratch {
        wc: revision(wc)?,
        head: revision(parent)?,
        dirty,
    })
}
const STACK: &str = r#"commit_id ++ " " ++ change_id ++ "\n""#;
struct Step<'a> {
    op: &'a str,
    parent: &'a str,
    local: bool,
}

struct OpNode<'a> {
    op: &'a str,
    parents: Vec<&'a str>,
    local: bool,
}

struct OpDag<'a> {
    nodes: BTreeMap<&'a str, OpNode<'a>>,
    /// Operations in `(checkpoint..op]` ordered from oldest to newest.
    order: Vec<&'a str>,
}

// Require a gap-free subgraph back to the last verified shared op.
// Compare the workspace in the template, never parse free-form command text.
async fn interval(p: &Path, op: &str, w: &str, checkpoint: &str) -> Result<String> {
    if op == checkpoint {
        return Ok(String::new());
    }
    let template = format!(
        r#"id ++ " " ++ parents.map(|p| p.id()).join(",") ++ " " ++ (workspace_name == "{w}@") ++ "\n""#,
    );
    let mut last = String::new();
    for limit in [64usize, 512, 4096] {
        let arg = format!("-n{limit}");
        let out = at(p, op, &["op", "log", "-G", &arg, "-T", &template]).await?;
        let found = out.lines().any(|row| {
            row.starts_with(checkpoint) && row.as_bytes().get(checkpoint.len()) == Some(&b' ')
        });
        if found || out.lines().count() < limit {
            return Ok(out);
        }
        last = out;
    }
    Ok(last)
}

fn op_dag<'a>(ops: &'a str, op: &'a str, checkpoint: &'a str) -> Result<OpDag<'a>> {
    if op == checkpoint {
        return Ok(OpDag {
            nodes: BTreeMap::new(),
            order: Vec::new(),
        });
    }
    let mut all = BTreeMap::new();
    let mut rows = Vec::new();
    for row in ops.lines() {
        let (current, rest) = row.split_once(' ').ok_or(PoolError::Unsafe)?;
        hex_op(current)?;
        let (parents_raw, local) = rest.split_once(' ').ok_or(PoolError::Unsafe)?;
        let parents = if parents_raw.is_empty() {
            Vec::new()
        } else {
            let mut list = Vec::new();
            for parent in parents_raw.split(',') {
                hex_op(parent)?;
                list.push(parent);
            }
            list
        };
        let local = safe(local.parse())?;
        rows.push(current);
        all.insert(
            current,
            OpNode {
                op: current,
                parents,
                local,
            },
        );
    }
    ensure(all.contains_key(op))?;
    // First collect ancestors of `op` stopping at `checkpoint`.
    let mut ancestors = BTreeSet::new();
    let mut stack = vec![op];
    while let Some(cur) = stack.pop() {
        if cur == checkpoint || !ancestors.insert(cur) {
            continue;
        }
        let Some(node) = all.get(cur) else {
            continue;
        };
        for &parent in &node.parents {
            stack.push(parent);
        }
    }
    // Now mark which ancestors descend from `checkpoint`, walking oldest -> newest.
    let mut reaches = BTreeSet::new();
    reaches.insert(checkpoint);
    let mut order = Vec::new();
    for &cur in rows.iter().rev() {
        if !ancestors.contains(cur) {
            continue;
        }
        let node = all.get(cur).ok_or(PoolError::Unsafe)?;
        if node.parents.iter().any(|par| reaches.contains(par)) {
            reaches.insert(cur);
            order.push(cur);
        }
    }
    ensure(reaches.contains(op))?;
    let nodes = order
        .iter()
        .filter_map(|&id| all.remove(id).map(|n| (id, n)))
        .collect();
    Ok(OpDag { nodes, order })
}

async fn verify_unchanged_ops(
    p: &Path,
    w: &str,
    from: &str,
    to: &str,
    expected_wc: &Revision,
) -> Result<()> {
    if from == to {
        return Ok(());
    }
    let ops = interval(p, to, w, from).await?;
    let dag = op_dag(&ops, to, from)?;
    for op_id in dag.order {
        let current = log(p, op_id, "@", "commit_id").await?;
        ensure(current == expected_wc.0)?;
    }
    Ok(())
}

// A change ID alone isn't provenance: a slot can check out someone else's
// unbookmarked change, or leave its own tip behind on another branch.
async fn rewrite(p: &Path, step: &Step<'_>, base: &Revision, w: &str) -> Result<()> {
    ensure(step.local)?;
    let before = exclusive(p, step.parent, base, w).await?;
    let after = exclusive(p, step.op, base, w).await?;
    let range = format!("({}..@)", id(base));
    let prior = format!("at_operation({}, {range})", step.parent);
    // Reject both a parked old tip and a rewritten successor that escaped
    // the stack: a rebase can hide every old ID while stranding a new one.
    let new_visible = format!("(visible() ~ at_operation({}, visible()))", step.parent);
    let unsafe_set = format!(
        "(roots({range}) ~ {}+) | ((({prior} & visible()) | {new_visible}) ~ {range})",
        id(base)
    );
    ensure(log(p, step.op, &unsafe_set, "commit_id").await?.is_empty())?;

    let old: BTreeSet<_> = before.iter().map(|c| c.commit.0.as_str()).collect();
    let mut added: BTreeSet<_> = after
        .iter()
        .map(|c| c.commit.0.as_str())
        .filter(|c| !old.contains(c))
        .collect();
    if added.is_empty() {
        return Ok(());
    }
    // A partial squash can rewrite, then rebase, the source in one op.
    // Allow at most 16 extra evolution rows for hidden intermediates. jj
    // emits successors first, so in reverse order each input must already
    // be proven. A missing row, cycle or foreign leaf fails closed.
    let template = concat!(
        r#"commit.commit_id() ++ " " ++ operation.id() ++ " " ++ commit.hidden() ++ " " ++ "#,
        r#"commit.empty() ++ " " ++ predecessors.map(|c| c.commit_id()).join(",") ++ "\n""#,
    );
    let set = format!("{range} ~ {prior}");
    let limit = format!("-n{}", added.len() + 16);
    let rows = at(
        p,
        step.op,
        &["evolog", "-G", "-r", &set, &limit, "-T", template],
    )
    .await?;
    let mut proven = old;
    for row in rows.lines().rev() {
        let fields = row.split(' ').collect::<Vec<_>>();
        let [commit, birth, hidden, empty, inputs] = fields.as_slice() else {
            return Err(PoolError::Unsafe);
        };
        if *birth != step.op {
            continue; // prior history never extends the trusted input set
        }
        let visible = !safe(hidden.parse::<bool>())?;
        ensure(added.remove(commit) == visible)?;
        if inputs.is_empty() {
            // A fresh scratch cannot itself vouch for any other commit.
            ensure(
                visible && *empty == "true" && after.first().is_some_and(|c| c.commit.0 == *commit),
            )?;
        } else {
            ensure(inputs.split(',').all(|c| proven.contains(c)) && proven.insert(commit))?;
        }
    }
    ensure(added.is_empty())
}

// A zero-ahead parent change is never admitted by ordinary lineage. Only
// the proof below can return such an observation to the actor for adoption.
pub(super) fn idle_move(s: &SlotRecord, obs: &Observed) -> bool {
    let (Some(a), Some(old)) = (&s.anchor, &s.observed) else {
        return false;
    };
    matches!(
        s.state,
        SlotState::Idle
            | SlotState::Dirty {
                reason: DirtyReason::Unsafe,
                ..
            }
    ) && old.verified_op.is_some()
        && obs.verified_op.is_some()
        && old.ahead == 0
        && old.dirty.is_none()
        && old.head == a.expected_head
        && obs.ahead == 0
        && obs.dirty.is_none()
        && obs.head != a.expected_head
}

// An externally rewritten destination can rebase an idle scratch without
// changing any files. Prove that exact transition, not a general stale reset.
async fn idle_rewrite(
    repo: &Repository,
    s: &SlotRecord,
    w: &str,
    dag: &OpDag<'_>,
) -> Result<String> {
    let p = &s.path;
    let a = anchor(s)?;
    let old = previous(s)?;
    ensure(!dag.order.is_empty())?;
    let checkpoint = old.verified_op.as_deref().ok_or(PoolError::Unsafe)?;
    let wc = scratch(p, checkpoint).await?;
    ensure(wc.dirty.is_none() && wc.head == old.head)?;
    let mut disk = old.clone();
    disk.fingerprint = wc.wc.0.clone();
    overlay::inspect(repo, s, &mut disk).await?;
    ensure(old.same_work(&disk))?;

    // Keep the parent on the bookmark's ancestry even after a later fast
    // forward. Its change ID and its own parents must not change either.
    let base_rs = base_revset(&a.base_ref);
    let parent = format!(r#"@- & ::({base_rs})"#);
    let identity = r#"change_id ++ " " ++ parents.map(|c| c.commit_id()).join(",")"#;
    let original = log(p, checkpoint, &parent, identity).await?;
    ensure(!original.is_empty())?;
    // For this single-commit stack, exclusivity is exactly a private,
    // unprotected visible head. Check that and bookmark ancestry even on
    // unrelated ops; an identical commit ID pins its parents and tree.
    let set = format!(r#"(@ & visible_heads() & (::({base_rs}))+) ~ ({PROTECTED})"#);
    let tip = r#"commit_id ++ " " ++ working_copies.map(|w| w.name()).join(",")"#;
    let mut cursor = old.cursor.clone();
    let mut state_at: BTreeMap<&str, Scratch> = BTreeMap::new();
    state_at.insert(checkpoint, wc);
    for op_id in &dag.order {
        let node = dag.nodes.get(op_id).ok_or(PoolError::Unsafe)?;
        let row = log(p, node.op, &set, tip).await?;
        let (commit, copies) = row.split_once(' ').ok_or(PoolError::Unsafe)?;
        ensure(copies == w)?;
        let reached_parents: Vec<&str> = node
            .parents
            .iter()
            .copied()
            .filter(|par| state_at.contains_key(par))
            .collect();
        ensure(!reached_parents.is_empty())?;
        if node.parents.len() > 1 {
            // Merged op: if any parent was unreached from checkpoint, require
            // this slot's scratch to match every reached parent unchanged.
            let matched = if reached_parents.len() != node.parents.len() {
                ensure(
                    reached_parents
                        .iter()
                        .all(|par| state_at.get(par).is_some_and(|prev| prev.wc.0 == commit)),
                )?;
                state_at.get(reached_parents[0]).ok_or(PoolError::Unsafe)?
            } else {
                reached_parents
                    .iter()
                    .find_map(|par| state_at.get(par).filter(|prev| prev.wc.0 == commit))
                    .ok_or(PoolError::Unsafe)?
            };
            let next = Scratch {
                wc: matched.wc.clone(),
                head: matched.head.clone(),
                dirty: matched.dirty,
            };
            state_at.insert(node.op, next);
            continue;
        }
        let prev = state_at.get(reached_parents[0]).ok_or(PoolError::Unsafe)?;
        if commit != prev.wc.0 {
            let next = scratch(p, node.op).await?;
            ensure(next.dirty.is_none() && log(p, node.op, &parent, identity).await? == original)?;
            ensure(!node.local && next.head != prev.head)?;
            let template = concat!(
                r#"operation.id() ++ " " ++ commit.commit_id() ++ " " ++ predecessors.map(|c| "#,
                r#"if(stringify(c.change_id()) == stringify(commit.change_id()), c.commit_id(), "!"))"#,
                r#".join(",") ++ "\n""#,
            );
            let rows = at(
                p,
                node.op,
                &["evolog", "-G", "-r", "@ | @-", "-n2", "-T", template],
            )
            .await?;
            for (new, prior) in [(&next.wc, &prev.wc), (&next.head, &prev.head)] {
                let expected = format!("{} {} {}", node.op, new.0, prior.0);
                ensure(rows.lines().any(|row| row == expected))?;
            }
            // Both scratch commits are empty, so matching the parent trees
            // proves both trees unchanged. Do not update-stale over edits.
            let dir = format!("--git-dir={}", string(&repo.git_dir()?)?);
            let trees = git::git(
                &repo.source,
                &[
                    &dir,
                    "rev-parse",
                    &format!("{}^{{tree}}", prev.head.0),
                    &format!("{}^{{tree}}", next.head.0),
                ],
            )
            .await?;
            let (left, right) = trees.trim_end().split_once('\n').ok_or(PoolError::Unsafe)?;
            ensure(revision(left)? == revision(right)?)?;
            cursor = node.op.to_owned();
            state_at.insert(node.op, next);
        } else {
            let same = Scratch {
                wc: prev.wc.clone(),
                head: prev.head.clone(),
                dirty: prev.dirty,
            };
            state_at.insert(node.op, same);
        }
    }
    Ok(cursor)
}

async fn lineage(
    repo: &Repository,
    s: &SlotRecord,
    op: &str,
    w: &str,
    obs: &Observed,
) -> Result<String> {
    let p = &s.path;
    let a = anchor(s)?;
    let old = previous(s)?;
    let checkpoint = old.verified_op.as_deref().unwrap_or(&a.cursor);
    let ops = interval(p, op, w, checkpoint).await?;
    let dag = op_dag(&ops, op, checkpoint)?;
    if idle_move(s, obs) {
        return idle_rewrite(repo, s, w, &dag).await;
    }
    // The land range must be exactly the audited stack, not a suffix or a
    // range extended by a rewind of the destination bookmark. An already-merged
    // clean released slot (`ahead == 0`, `dirty == None`, not previously `Idle`)
    // is allowed when its head sits cleanly between `expected_head` and `target`.
    let t = &obs.target;
    let merged_clean = obs.ahead == 0
        && obs.dirty.is_none()
        && !matches!(s.state, SlotState::Idle)
        && obs.head != a.expected_head;
    if merged_clean {
        ensure(
            !log(
                p,
                op,
                &format!("{} & ::{}", id(&a.expected_head), id(&obs.head)),
                "commit_id",
            )
            .await?
            .is_empty()
                && !log(
                    p,
                    op,
                    &format!("{} & ::{}", id(&obs.head), id(t)),
                    "commit_id",
                )
                .await?
                .is_empty(),
        )?;
    } else {
        let root = format!("roots({}..@)-", id(t));
        ensure(log(p, op, &root, "commit_id").await? == a.expected_head.0)?;
    }
    let base = id(&a.base_rev);
    ensure(
        log(p, op, &format!("{base} & ::@- & ::{}", id(t)), "commit_id").await? == a.base_rev.0,
    )?;
    let mut cursor = old.cursor.clone();
    if !dag.order.is_empty() {
        let checkpoint_tip = log(p, checkpoint, "@", "commit_id").await?;
        let mut tip_at: BTreeMap<&str, String> = BTreeMap::new();
        let mut changed_at: BTreeMap<&str, Option<&str>> = BTreeMap::new();
        tip_at.insert(checkpoint, checkpoint_tip);
        changed_at.insert(checkpoint, None);
        for op_id in &dag.order {
            let node = dag.nodes.get(op_id).ok_or(PoolError::Unsafe)?;
            let current = log(p, node.op, "@", "commit_id").await?;
            let reached_parents: Vec<&str> = node
                .parents
                .iter()
                .copied()
                .filter(|par| tip_at.contains_key(par))
                .collect();
            ensure(!reached_parents.is_empty())?;
            if node.parents.len() > 1 {
                // Concurrent merge op in shared jj store: never route a
                // multi-parent merge into single-parent `rewrite()`.
                let mut distinct_changes: BTreeSet<&str> = BTreeSet::new();
                for par in &reached_parents {
                    if let Some(ch) = changed_at.get(par).copied().flatten() {
                        distinct_changes.insert(ch);
                    }
                }
                ensure(distinct_changes.len() <= 1)?;
                if reached_parents.len() != node.parents.len() {
                    // An unreached parent did not descend from checkpoint (or
                    // fell outside the window): admit only if `@` stayed
                    // identical across every reached parent.
                    ensure(
                        reached_parents
                            .iter()
                            .all(|par| tip_at.get(par) == Some(&current)),
                    )?;
                }
                let winning = reached_parents
                    .iter()
                    .copied()
                    .find(|par| changed_at.get(par).copied().flatten().is_some())
                    .unwrap_or(reached_parents[0]);
                ensure(tip_at.get(winning) == Some(&current))?;
                let inherited_change = changed_at.get(winning).copied().flatten();
                tip_at.insert(node.op, current);
                changed_at.insert(node.op, inherited_change);
            } else {
                let par = reached_parents[0];
                let prev = tip_at.get(par).ok_or(PoolError::Unsafe)?;
                if &current != prev {
                    let step = Step {
                        op: node.op,
                        parent: par,
                        local: node.local,
                    };
                    rewrite(p, &step, &a.expected_head, w).await?;
                    cursor = node.op.to_owned();
                    changed_at.insert(node.op, Some(node.op));
                } else {
                    let inherited_change = changed_at.get(par).copied().flatten();
                    changed_at.insert(node.op, inherited_change);
                }
                tip_at.insert(node.op, current);
            }
        }
    }
    Ok(cursor)
}

struct Entry {
    commit: Revision,
    change: String,
}

const PROTECTED: &str =
    "bookmarks() | remote_bookmarks() | tags() | immutable() | divergent() | merges()";

// Require the entire mutable descendant set to be exactly this linear stack.
async fn exclusive(p: &Path, op: &str, t: &Revision, w: &str) -> Result<Vec<Entry>> {
    let range = format!("({}..@)", id(t));
    let unsafe_set = format!("(roots({range}):: ~ {range}) | ({range} & ({PROTECTED}))");
    ensure(log(p, op, &unsafe_set, "commit_id").await?.is_empty())?;
    let copies = log(
        p,
        op,
        &range,
        r#"working_copies.map(|w|w.name() ++ "\n").join("")"#,
    )
    .await?;
    ensure(copies == format!("{w}\n"))?;
    log(p, op, &range, STACK)
        .await?
        .lines()
        .map(|row| {
            let (commit, change) = row.split_once(' ').ok_or(PoolError::Unsafe)?;
            Ok(Entry {
                commit: revision(commit)?,
                change: change.to_owned(),
            })
        })
        .collect()
}
pub(super) async fn verify_slot_live(
    repo: &Repository,
    s: &SlotRecord,
    name: &str,
    op: &str,
    wc: &Revision,
    target: &Revision,
) -> Result<String> {
    let p = &s.path;
    let now = live(p).await?;
    if now == op {
        return Ok(now);
    }
    let w = workspace(repo, s);
    let current = scratch(p, &now).await?;
    ensure(current.wc == *wc && bookmark(p, &now, name).await? == *target)?;
    exclusive(p, &now, target, &w).await?;
    verify_unchanged_ops(p, &w, op, &now, wc).await?;
    Ok(now)
}

pub(super) async fn inspect(
    repo: &Repository,
    s: &SlotRecord,
    name: &str,
    reservation: Option<&overlay::Reservation>,
) -> Result<Observed> {
    let fresh = reservation.is_some();
    let p = &s.path;
    let before = live(p).await?;
    let interrupted = !fresh
        && s.pending
            .as_ref()
            .is_some_and(|i| matches!(i.phase, Phase::Publishing | Phase::Published));
    if interrupted {
        return Err(PoolError::RecoveryRequired);
    }
    // Snapshotting can rebase descendants and move refs,
    // so establish private ownership and overlay safety *before* it runs.
    let mut proof = prove(repo, s, name, fresh, before.clone()).await?;
    if !repo.config.overlay.is_empty() {
        overlay::tracked(repo, p, Some(&before)).await?;
        overlay::check_rules(repo, p, true).await?;
    }
    repo.registration(s)?;
    let pinned_before = verify_slot_live(
        repo,
        s,
        name,
        &before,
        &Revision(proof.fingerprint.clone()),
        &proof.target,
    )
    .await?;
    proof.verified_op = Some(pinned_before.clone());
    let existing;
    let held = match reservation {
        Some(held) => held,
        None => {
            existing = overlay::Reservation::existing(s)?;
            &existing
        }
    };
    snapshotting(repo, s, held, &["util", "snapshot"]).await?;
    repo.registration(s)?;
    let mut op = live(p).await?;
    // An identical pinned operation proves the graph is unchanged. If only
    // unrelated sibling operations advanced the shared log, verify this slot's
    // working copy stayed untouched. If jj rewrote the private WC, repeat the
    // whole proof at its new operation.
    let mut obs = if op == pinned_before {
        proof
    } else if let Ok(live_op) = verify_slot_live(
        repo,
        s,
        name,
        &pinned_before,
        &Revision(proof.fingerprint.clone()),
        &proof.target,
    )
    .await
    {
        proof.verified_op = Some(live_op.clone());
        op = live_op;
        proof
    } else {
        ensure(!fresh && !idle_move(s, &proof))?;
        prove(repo, s, name, false, op.clone()).await?
    };
    // Keep free-form descriptions out of the proof. With no committed
    // work, show the scratch only if described, otherwise its warm parent.
    let (rev, template) = if obs.ahead > 0 {
        (
            "@-",
            r#"change_id.short(8) ++ "\n" ++ description.first_line()"#,
        )
    } else {
        (
            "@",
            concat!(
                r#"if(description, change_id.short(8), parents.map(|p| p.change_id().short(8)).join(""))"#,
                r#" ++ "\n" ++ description.first_line()"#,
            ),
        )
    };
    let text = log(p, &op, rev, template).await.unwrap_or_default();
    if let Some((label, subject)) = text.split_once('\n') {
        obs.head_label = Some(label.to_owned());
        obs.head_subject = head_subject(subject);
    }
    Ok(obs)
}
async fn prove(
    repo: &Repository,
    s: &SlotRecord,
    name: &str,
    fresh: bool,
    op: String,
) -> Result<Observed> {
    let p = &s.path;
    let w = workspace(repo, s);
    let t = bookmark(p, &op, name).await?;
    let wc = scratch(p, &op).await?;
    let stack = exclusive(p, &op, &t, &w).await?;
    let ahead = safe(
        stack
            .len()
            .checked_sub(1)
            .ok_or(PoolError::Unsafe)?
            .try_into(),
    )?;
    let conflict = !log(
        p,
        &op,
        &format!("({}..@) & conflicts()", id(&t)),
        "commit_id",
    )
    .await?
    .is_empty();
    let mut obs = Observed {
        target: t,
        head: wc.head,
        head_subject: None,
        head_label: None,
        ahead,
        dirty: if conflict {
            Some(DirtyReason::Conflict)
        } else {
            wc.dirty
        },
        fingerprint: wc.wc.0,
        verified_op: Some(op.clone()),
        cursor: op.clone(),
    };
    if !fresh {
        obs.cursor = lineage(repo, s, &op, &w, &obs).await?;
    }
    let live_op = verify_slot_live(
        repo,
        s,
        name,
        &op,
        &Revision(obs.fingerprint.clone()),
        &obs.target,
    )
    .await?;
    obs.verified_op = Some(live_op);
    Ok(obs)
}

async fn stage(p: &Path, parent: &str, args: &[&str]) -> Result<String> {
    let mut cmd = vec!["--at-op", parent, "--no-integrate-operation"];
    cmd.extend(args);
    let output = run(p, Vcs::Jj, &cmd).await?;
    if output.code != 0 {
        return Err(PoolError::Unsupported);
    }
    let mut matches = output.err.lines().filter_map(|line| {
        line.strip_prefix(
            "Operation left uncommitted because --no-integrate-operation was requested: ",
        )
    });
    let prefix = matches.next().ok_or(PoolError::Unsupported)?;
    ensure(
        matches.next().is_none()
            && prefix.len() == 12
            && prefix.bytes().all(|b| b.is_ascii_hexdigit()),
    )?;
    let row = at(
        p,
        prefix,
        &[
            "op",
            "log",
            "-G",
            "-n1",
            "-T",
            r#"id ++ " " ++ parents.map(|p| p.id()).join(",")"#,
        ],
    )
    .await?;
    let (full, actual) = row.split_once(' ').ok_or(PoolError::Unsafe)?;
    hex_op(full)?;
    ensure(full.starts_with(prefix) && parent == actual)?;
    Ok(full.to_owned())
}
async fn peers(p: &Path, op: &str, w: &str, name: &str) -> Result<(String, String)> {
    let workspaces = at(
        p,
        op,
        &[
            "workspace",
            "list",
            "-T",
            &format!(r#"if(name != "{w}",json(self) ++ "\n")"#),
        ],
    )
    .await?;
    let refs = at(
        p,
        op,
        &[
            "bookmark",
            "list",
            "--all-remotes",
            "-T",
            &format!(r#"if(name != "{name}" || remote, json(self) ++ "\n")"#),
        ],
    )
    .await?;
    // A remote's tracking_target is the *local* bookmark. Moving the
    // latter changes this derived field, not the remote's actual target.
    let mut refs_only = String::new();
    for row in refs.lines() {
        let mut value: serde_json::Value = safe(serde_json::from_str(row))?;
        value
            .as_object_mut()
            .ok_or(PoolError::Unsafe)?
            .remove("tracking_target");
        refs_only.push_str(&value.to_string());
    }
    Ok((workspaces, refs_only))
}
pub(super) async fn land(repo: &Repository, j: &mut Journal) -> Result<Observed> {
    let s = j.slot().clone();
    let p = &s.path;
    let base_name = anchor(&s)?.base_ref.clone();
    let target_ref = s
        .pending
        .as_ref()
        .and_then(|i| i.target_ref.clone())
        .filter(|name| name != &base_name);
    if let Some(dest) = target_ref {
        return land_to_branch(repo, j, &base_name, &dest).await;
    }
    let name = &base_name;
    let obs = previous(&s)?;
    let t = &obs.target;
    let w = workspace(repo, &s);
    let o = live(p).await?;
    let mirror = repo.git_dir()? == repo.source.join(".git");
    if mirror {
        git::checked_out(repo, name, t).await?;
    }
    j.checkpoint(Phase::Prepared, t.clone(), None).await?;
    let stack = exclusive(p, &o, t, &w).await?;
    let ff = !log(p, &o, &format!("{} & ::@-", id(t)), "commit_id")
        .await?
        .is_empty();
    let staged = if ff {
        o.clone()
    } else {
        let first = &stack.last().ok_or(PoolError::Unsafe)?.commit;
        stage(p, &o, &["rebase", "-s", &id(first), "-o", &id(t)]).await?
    };
    if !log(
        p,
        &staged,
        &format!("({}..@) & (conflicts() | divergent())", id(t)),
        "commit_id",
    )
    .await?
    .is_empty()
    {
        return Err(PoolError::Conflict);
    }
    let new = exclusive(p, &staged, t, &w).await?;
    ensure(
        stack
            .iter()
            .map(|v| &v.change)
            .eq(new.iter().map(|v| &v.change)),
    )?;
    let candidate = scratch(p, &staged).await?;
    let c = candidate.head;
    ensure(
        candidate.dirty.is_none()
            && !log(p, &staged, &format!("{} & ::@-", id(t)), "commit_id")
                .await?
                .is_empty(),
    )?;
    overlay::incoming(repo, &c, false).await?;
    if !ff {
        // update-stale will materialize the rebased tree after publication.
        overlay::protect_cache(repo, p, &c).await?;
    }
    let q = stage(
        p,
        &staged,
        &[
            "bookmark",
            "move",
            &format!("exact:{name}"),
            "--from",
            &id(t),
            "--to",
            &id(&c),
        ],
    )
    .await?;
    ensure(
        bookmark(p, &q, name).await? == c
            && scratch(p, &q).await?.wc == candidate.wc
            && peers(p, &o, &w, name).await? == peers(p, &q, &w, name).await?,
    )?;
    repo.recheck(&s).await?;
    if mirror {
        git::checked_out(repo, name, t).await?;
    }
    ensure(live(p).await? == o)?;
    j.slot.pending.as_mut().ok_or(PoolError::Unsafe)?.staged_op = Some(q.clone());
    j.checkpoint(Phase::Publishing, t.clone(), Some(c.clone()))
        .await?;
    ensure(live(p).await? == o)?;
    jj(p, &["--ignore-working-copy", "op", "integrate", &q]).await?;
    ensure(live(p).await? == q && bookmark(p, &q, name).await? == c)?;
    if mirror {
        git::publish(repo, name, t, &c).await?;
    }
    j.checkpoint(Phase::Published, t.clone(), Some(c.clone()))
        .await?;
    repo.registration(&s)?;
    ensure(live(p).await? == q)?;
    let held = overlay::Reservation::existing(&s)?;
    if !ff {
        snapshotting(repo, &s, &held, &["workspace", "update-stale"]).await?;
    }
    ensure(live(p).await? == q)?;
    repo.observe(&s, name, Some(&held)).await
}

async fn land_to_branch(
    repo: &Repository,
    j: &mut Journal,
    base_name: &str,
    dest: &str,
) -> Result<Observed> {
    if !crate::config::valid_base_ref(dest) {
        return Err(PoolError::InvalidRequest);
    }
    let s = j.slot().clone();
    let p = &s.path;
    let obs = previous(&s)?;
    let t = &obs.target;
    let w = workspace(repo, &s);
    let o = live(p).await?;
    let existing_dest = match bookmark(p, &o, dest).await {
        Ok(rev) => Some(rev),
        Err(PoolError::NotFound) => None,
        Err(e) => return Err(e),
    };
    let mirror = repo.git_dir()? == repo.source.join(".git");
    if mirror {
        match &existing_dest {
            Some(dest_rev) => {
                git::checked_out(repo, dest, dest_rev).await?;
            }
            None => {
                git::ensure_branch_absent(&repo.source, dest).await?;
            }
        }
    }
    j.checkpoint(Phase::Prepared, t.clone(), None).await?;
    let stack = exclusive(p, &o, t, &w).await?;
    ensure(stack.len() > 1)?;
    if !log(
        p,
        &o,
        &format!("({}..@) & (conflicts() | divergent())", id(t)),
        "commit_id",
    )
    .await?
    .is_empty()
    {
        return Err(PoolError::Conflict);
    }
    let candidate = scratch(p, &o).await?;
    let c = candidate.head;
    ensure(candidate.dirty.is_none() && c == obs.head)?;
    if let Some(dest_rev) = &existing_dest {
        // Strict fast-forward safety: refuse to clobber unrelated or divergent commits.
        if log(
            p,
            &o,
            &format!("{} & ::{}", id(dest_rev), id(&c)),
            "commit_id",
        )
        .await?
        .is_empty()
        {
            return Err(PoolError::Conflict);
        }
    }
    overlay::incoming(repo, &c, false).await?;
    overlay::incoming(repo, t, false).await?;
    // Refuse an unsafe return to base before publishing the bookmark.
    overlay::protect_cache(repo, p, t).await?;
    let q = match &existing_dest {
        None => stage(p, &o, &["bookmark", "create", dest, "-r", &id(&c)]).await?,
        Some(dest_rev) if dest_rev != &c => {
            stage(
                p,
                &o,
                &[
                    "bookmark",
                    "move",
                    &format!("exact:{dest}"),
                    "--from",
                    &id(dest_rev),
                    "--to",
                    &id(&c),
                ],
            )
            .await?
        }
        Some(_) => o.clone(),
    };
    ensure(
        bookmark(p, &q, dest).await? == c
            && bookmark(p, &q, base_name).await? == *t
            && scratch(p, &q).await?.wc == candidate.wc
            && peers(p, &o, &w, dest).await? == peers(p, &q, &w, dest).await?,
    )?;
    repo.recheck(&s).await?;
    if mirror {
        match &existing_dest {
            Some(dest_rev) => {
                git::checked_out(repo, dest, dest_rev).await?;
            }
            None => {
                git::ensure_branch_absent(&repo.source, dest).await?;
            }
        }
    }
    ensure(live(p).await? == o)?;
    j.slot.pending.as_mut().ok_or(PoolError::Unsafe)?.staged_op = Some(q.clone());
    j.checkpoint(Phase::Publishing, t.clone(), Some(c.clone()))
        .await?;
    ensure(live(p).await? == o)?;
    if q != o {
        jj(p, &["--ignore-working-copy", "op", "integrate", &q]).await?;
    }
    ensure(
        live(p).await? == q
            && bookmark(p, &q, dest).await? == c
            && bookmark(p, &q, base_name).await? == *t,
    )?;
    if mirror {
        match &existing_dest {
            None => git::publish_new(repo, dest, &c).await?,
            Some(dest_rev) if dest_rev != &c => git::publish(repo, dest, dest_rev, &c).await?,
            Some(_) => (),
        }
    }
    j.checkpoint(Phase::Published, t.clone(), Some(c.clone()))
        .await?;
    repo.registration(&s)?;
    let held = overlay::Reservation::existing(&s)?;
    overlay::protect_cache(repo, p, t).await?;
    snapshotting(repo, &s, &held, &["new", &id(t)]).await?;
    repo.observe(&s, base_name, Some(&held)).await
}

pub(super) async fn reclaim_clean_merged(
    repo: &Repository,
    s: &SlotRecord,
    obs: Observed,
) -> Result<Observed> {
    if obs.head == obs.target {
        return Ok(obs);
    }
    let held = overlay::Reservation::existing(s)?;
    overlay::incoming(repo, &obs.target, false).await?;
    overlay::protect_cache(repo, &s.path, &obs.target).await?;
    snapshotting(repo, s, &held, &["new", &id(&obs.target)]).await?;
    repo.observe(s, &anchor(s)?.base_ref, Some(&held)).await
}
// Snapshotting a shared @ can rewrite another workspace or move a bookmark.
// Reset needs no proof of its ancestry, but it must still be a private tip.
async fn private_tip(p: &Path, op: &str, w: &str) -> Result<Revision> {
    let set = format!("(@ & visible_heads()) ~ ({PROTECTED})");
    let row = log(
        p,
        op,
        &set,
        r#"commit_id ++ " " ++ working_copies.map(|w| w.name()).join(",")"#,
    )
    .await?;
    let (commit, copies) = row.split_once(' ').ok_or(PoolError::Unsafe)?;
    ensure(copies == w)?;
    revision(commit)
}

async fn checkout_tip(p: &Path, w: &str) -> Result<(String, Revision)> {
    use std::fmt::Write;
    let mut checkout = String::with_capacity(128);
    for byte in checkout_op(p, w)? {
        write!(checkout, "{byte:02x}").unwrap();
    }
    let old = private_tip(p, &checkout, w).await?;
    Ok((checkout, old))
}

pub(super) async fn discard_fingerprint(repo: &Repository, s: &SlotRecord) -> Result<String> {
    let p = &s.path;
    let w = workspace(repo, s);
    let op = live(p).await?;
    let tip = private_tip(p, &op, &w).await?;
    let (checkout, old) = checkout_tip(p, &w).await?;
    // Never snapshot to establish a discard fence. In particular a stale
    // checkout must match its original tree before update-stale is safe.
    let mode = if old == tip {
        overlay::Inventory::Dirty
    } else {
        overlay::Inventory::Clean
    };
    let seed = format!("{}:{}", old.0, tip.0);
    let digest = overlay::inventory(repo, s, &old, Some(&checkout), mode, &seed).await?;
    ensure(live(p).await? == op)?;
    Ok(digest)
}

async fn verify_reset_live(
    repo: &Repository,
    s: &SlotRecord,
    base_name: &str,
    op: &str,
    tip: &Revision,
    base_rev: &Revision,
) -> Result<String> {
    let p = &s.path;
    let now = live(p).await?;
    if now == op {
        return Ok(now);
    }
    let w = workspace(repo, s);
    ensure(private_tip(p, &now, &w).await? == *tip)?;
    ensure(bookmark(p, &now, base_name).await? == *base_rev)?;
    verify_unchanged_ops(p, &w, op, &now, tip).await?;
    Ok(now)
}

pub(super) async fn reset(
    repo: &Repository,
    j: &mut Journal,
    base: &Base,
    held: &overlay::Reservation,
    reconcile_overlays: bool,
) -> Result<()> {
    let s = j.slot().clone();
    let p = &s.path;
    let w = workspace(repo, &s);
    let mut op = live(p).await?;
    let tip = private_tip(p, &op, &w).await?;
    let (checkout, old) = checkout_tip(p, &w).await?;
    held.reject_staging(repo, &s).await?;
    let active = if reconcile_overlays {
        let mut protected = overlay::tracked_for_reset(repo, p, Some(&op), &tip).await?;
        let old_tracked = if old != tip {
            let tracked = overlay::tracked_for_reset(repo, p, Some(&checkout), &old).await?;
            protected.extend(tracked.iter().cloned());
            Some(tracked)
        } else {
            None
        };
        let plan = overlay::plan_reset(repo, &s, held, &protected).await?;
        overlay::check_rules_for(&plan.active.entries, p, true).await?;
        if old != tip {
            overlay::incoming_for(repo, &plan.active.entries, &tip, false).await?;
        }
        repo.registration(&s)?;
        ensure(bookmark(p, &op, &base.name).await? == base.rev)?;
        op = verify_reset_live(repo, &s, &base.name, &op, &tip, &base.rev).await?;
        plan.apply(held, p).await?;
        j.checkpoint_overlay_manifest(plan.active.manifest.clone())
            .await?;
        j.record_failure(
            overlay::purge_stray_for_reset(
                repo,
                &s,
                held,
                &plan.active,
                &protected,
                old_tracked.as_ref(),
                &base.rev,
            )
            .await,
        )?;
        // Verify remaining warm build caches (`target/`, preserved `.blood/`) are ignored
        // before any jj snapshot (`update-stale` or `jj new`).
        overlay::protect_cache(repo, p, &base.rev).await?;
        if old != tip {
            overlay::protect_cache(repo, p, &tip).await?;
        }
        plan.active
    } else {
        overlay::protect_cache(repo, p, &base.rev).await?;
        let active = overlay::ActiveOverlays::strict(repo, &s);
        overlay::check_rules_for(&active.entries, p, true).await?;
        active
    };
    if old != tip {
        // update-stale snapshots at the checkout operation *and* at the
        // current operation. Never merge edits from a stale checkout.
        j.record_failure(
            overlay::inventory_for_detailed(
                repo,
                p,
                &active,
                &old,
                Some(&checkout),
                overlay::Inventory::Clean,
                "",
            )
            .await,
        )?;
        if !reconcile_overlays {
            overlay::incoming_for(repo, &active.entries, &tip, false).await?;
            overlay::protect_cache(repo, p, &tip).await?;
        }
        repo.registration(&s)?;
        op = verify_reset_live(repo, &s, &base.name, &op, &tip, &base.rev).await?;
        snapshotting(repo, &s, held, &["workspace", "update-stale"]).await?;
        repo.registration(&s)?;
        op = verify_reset_live(repo, &s, &base.name, &op, &tip, &base.rev).await?;
        overlay::check_rules_for(&active.entries, p, true).await?;
    }
    j.record_failure(
        overlay::inventory_for_detailed(
            repo,
            p,
            &active,
            &tip,
            Some(&op),
            overlay::Inventory::BeforeSnapshot,
            "",
        )
        .await,
    )?;
    repo.registration(&s)?;
    let _ = verify_reset_live(repo, &s, &base.name, &op, &tip, &base.rev).await?;
    // Never abandon the previous stack. A new scratch establishes the next
    // proof interval without moving any shared bookmark.
    snapshotting(repo, &s, held, &["new", &id(&base.rev)]).await
}

pub(super) async fn discard(repo: &Repository, s: &SlotRecord) -> Result<Observed> {
    let t = &previous(s)?.target;
    let p = &s.path;
    let op = live(p).await?;
    exclusive(p, &op, t, &workspace(repo, s)).await?;
    // Leave the old stack recoverable. Do not abandon shared history.
    let held = overlay::Reservation::existing(s)?;
    overlay::protect_cache(repo, p, t).await?;
    snapshotting(repo, s, &held, &["new", &id(t)]).await?;
    repo.observe(s, &anchor(s)?.base_ref, Some(&held)).await
}

pub(super) async fn diff(repo: &Repository, s: &SlotRecord, max_bytes: usize) -> Result<SlotDiff> {
    let configured_base = s
        .anchor
        .as_ref()
        .map(|a| a.base_ref.clone())
        .or_else(|| repo.config.base_ref.clone());
    let base_ref = configured_base
        .clone()
        .unwrap_or_else(|| "trunk".to_owned());
    let base_rev = s
        .anchor
        .as_ref()
        .map(|a| a.base_rev.clone())
        .or_else(|| s.observed.as_ref().map(|o| o.target.clone()));
    let head_rev = s.observed.as_ref().map(|o| o.head.clone());
    if matches!(s.state, SlotState::Idle) || !s.path.is_dir() {
        return Ok(SlotDiff {
            slot_id: s.id.clone(),
            base_ref,
            base_rev,
            head_rev,
            stat: String::new(),
            diff: String::new(),
            truncated: false,
        });
    }
    let from = if let Some(ref rev) = base_rev {
        id(rev)
    } else if let Some(ref br) = configured_base {
        format!("exactly(bookmarks(exact:\"{br}\"),1)")
    } else {
        "trunk()".to_owned()
    };
    let stat = run(
        &s.path,
        Vcs::Jj,
        &[
            "--ignore-working-copy",
            "--no-pager",
            "--color=never",
            "diff",
            "--from",
            &from,
            "--to",
            "@",
            "--stat",
        ],
    )
    .await?
    .success()?;
    let raw_diff = run(
        &s.path,
        Vcs::Jj,
        &[
            "--ignore-working-copy",
            "--no-pager",
            "--color=never",
            "diff",
            "--from",
            &from,
            "--to",
            "@",
            "--git",
        ],
    )
    .await?
    .success()?;
    let (diff, truncated) = truncate_utf8_bytes(raw_diff, max_bytes);
    Ok(SlotDiff {
        slot_id: s.id.clone(),
        base_ref,
        base_rev,
        head_rev,
        stat: stat.trim_end().to_owned(),
        diff,
        truncated,
    })
}

pub(super) async fn remove_slot(repo: &Repository, s: &SlotRecord) -> Result<()> {
    ensure(s.path == repo.bucket.join(format!("slot-{}", s.index)))?;
    let ws = workspace(repo, s);
    let _ = run(
        &repo.source,
        Vcs::Jj,
        &["--ignore-working-copy", "workspace", "forget", &ws],
    )
    .await;
    if s.path.exists() {
        let path = s.path.clone();
        tokio::task::spawn_blocking(move || fs::remove_dir_all(&path))
            .await
            .map_err(|_| PoolError::Unsafe)?
            .map_err(|_| PoolError::Unsafe)?;
    }
    Ok(())
}
