//! Native locked worktrees and verified external Git worktrees. Replay only
//! computes objects; publish by expected-old CAS or the primary's clean FF.
use super::{vcs::*, *};

pub(super) async fn git(p: &Path, args: &[&str]) -> Result<String> {
    run(p, Vcs::Git, args).await?.success()
}
fn admin(p: &Path) -> Result<PathBuf> {
    let dot = p.join(".git");
    if dot.is_dir() {
        canonical(&dot)?;
        return Ok(dot);
    }
    let file = metadata(&dot)?;
    let dir = p.join(file.strip_prefix("gitdir: ").ok_or(PoolError::Unsafe)?);
    canonical(&dir)?;
    ensure(
        metadata(&dir.join("gitdir"))? == string(&dot)?
            && metadata(&dir.join("commondir"))? == "../..",
    )?;
    Ok(dir)
}
pub(super) fn common(p: &Path) -> Result<PathBuf> {
    let dir = admin(p)?;
    if dir == p.join(".git") {
        return Ok(dir);
    }
    let parent = dir.parent().ok_or(PoolError::Unsafe)?;
    ensure(parent.ends_with("worktrees"))?;
    Ok(parent.parent().ok_or(PoolError::Unsafe)?.to_owned())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConfigScope {
    NativeRepo,
    ExternalRepo,
    ExternalWorktree,
}

// Read through the Git config parser, explicitly *without* includes, from
// outside the repository. Unknown execution/configuration surfaces fail closed.
pub(super) async fn validate(dir: &Path) -> Result<()> {
    validate_for(dir, false).await
}
pub(super) async fn validate_for(dir: &Path, external: bool) -> Result<()> {
    canonical(dir)?;
    for name in ["objects", "refs", "HEAD", "config"] {
        canonical(&dir.join(name))?;
    }
    for name in [
        "objects/info/alternates",
        "objects/info/http-alternates",
        "info/grafts",
        "modules",
    ] {
        ensure(absent(&dir.join(name)))?;
    }
    let shallow = dir.join("shallow");
    if external {
        if !absent(&shallow) {
            metadata_bytes(&shallow)?;
        }
    } else {
        ensure(absent(&shallow))?;
    }
    for name in [
        "objects/info",
        "objects/pack",
        "refs/heads",
        "refs/cant",
        "refs/cant/pool",
        "worktrees",
        "logs",
        "packed-refs",
        "info",
    ] {
        ensure(!dir.join(name).is_symlink())?;
    }
    let scope = if external {
        validate_sparse(dir).await?;
        ConfigScope::ExternalRepo
    } else {
        for name in ["config.worktree", "info/sparse-checkout"] {
            ensure(absent(&dir.join(name)))?;
        }
        ConfigScope::NativeRepo
    };
    validate_config(&dir.join("config"), scope).await
}

pub(super) async fn validate_worktree(path: &Path) -> Result<()> {
    validate_sparse(&admin(path)?).await
}

async fn validate_sparse(dir: &Path) -> Result<()> {
    let config = dir.join("config.worktree");
    if !absent(&config) {
        validate_config(&config, ConfigScope::ExternalWorktree).await?;
    }
    let patterns = dir.join("info/sparse-checkout");
    ensure(!dir.join("info").is_symlink())?;
    if !absent(&patterns) {
        metadata_bytes(&patterns)?;
    }
    Ok(())
}

fn resolve_include(cfg: &Path, raw: &str) -> Result<PathBuf> {
    use std::path::Component;
    ensure(!raw.is_empty() && !raw.starts_with("~/") && !raw.contains(['\0', '\r', '\n']))?;
    let path = Path::new(raw);
    let mut out = if path.is_absolute() {
        PathBuf::new()
    } else {
        cfg.parent().ok_or(PoolError::Unsafe)?.to_path_buf()
    };
    let mut saw_normal = false;
    for comp in path.components() {
        match comp {
            Component::RootDir => out.push(Component::RootDir),
            Component::CurDir => {}
            Component::ParentDir => {
                // Only allow leading `..` on the already-canonical base so a
                // symlink component cannot make lexical and OS paths diverge.
                ensure(!saw_normal && out.pop())?;
            }
            Component::Normal(part) => {
                saw_normal = true;
                out.push(part);
            }
            Component::Prefix(_) => return Err(PoolError::Unsafe),
        }
    }
    ensure(out.is_absolute() && saw_normal)?;
    Ok(out)
}

fn is_reserved_git_section(section: &str) -> bool {
    matches!(
        section,
        "add"
            | "advice"
            | "alias"
            | "am"
            | "apply"
            | "attr"
            | "author"
            | "bitmappseudomerge"
            | "blame"
            | "branch"
            | "browser"
            | "bundle"
            | "checkout"
            | "clean"
            | "clone"
            | "color"
            | "column"
            | "commit"
            | "commitgraph"
            | "committer"
            | "completion"
            | "core"
            | "credential"
            | "credentialcache"
            | "credentialstore"
            | "cvs"
            | "diff"
            | "difftool"
            | "extensions"
            | "fastimport"
            | "feature"
            | "fetch"
            | "filter"
            | "format"
            | "fsck"
            | "fsmonitor"
            | "gc"
            | "git-p4"
            | "git-svn"
            | "gitcvs"
            | "gitk"
            | "gitweb"
            | "gpg"
            | "grep"
            | "gui"
            | "guitool"
            | "help"
            | "hook"
            | "http"
            | "i18n"
            | "imap"
            | "include"
            | "includeif"
            | "index"
            | "init"
            | "instaweb"
            | "interactive"
            | "lfs"
            | "log"
            | "lsrefs"
            | "mailinfo"
            | "mailmap"
            | "maintenance"
            | "man"
            | "merge"
            | "mergetool"
            | "notes"
            | "p4"
            | "pack"
            | "pager"
            | "pretty"
            | "promisor"
            | "protocol"
            | "pull"
            | "push"
            | "rebase"
            | "receive"
            | "reftable"
            | "remote"
            | "remotes"
            | "repack"
            | "replay"
            | "rerere"
            | "revert"
            | "safe"
            | "scalar"
            | "sendemail"
            | "sequence"
            | "showbranch"
            | "sideband"
            | "sparse"
            | "splitindex"
            | "ssh"
            | "stash"
            | "status"
            | "submodule"
            | "svn"
            | "tag"
            | "tar"
            | "trace2"
            | "trailer"
            | "transfer"
            | "uploadarchive"
            | "uploadpack"
            | "uploadpackfilter"
            | "url"
            | "user"
            | "versionsort"
            | "web"
            | "worktree"
    )
}

fn is_dangerous_var(var: &str) -> bool {
    matches!(
        var,
        "cmd"
            | "command"
            | "driver"
            | "clean"
            | "smudge"
            | "process"
            | "textconv"
            | "external"
            | "helper"
            | "program"
            | "hook"
            | "hookspath"
            | "fsmonitor"
            | "editor"
            | "pager"
            | "askpass"
            | "sshcommand"
            | "gitproxy"
            | "uploadpack"
            | "receivepack"
    )
}

fn allowed_config_entry(scope: ConfigScope, k: &str, v: Option<&str>) -> bool {
    let external = scope != ConfigScope::NativeRepo;
    let Some((section, _)) = k.split_once('.') else {
        return false;
    };
    let var = k.rsplit('.').next().unwrap_or("");
    matches!(
        k,
        "core.repositoryformatversion"
            | "core.filemode"
            | "core.bare"
            | "core.logallrefupdates"
            | "core.ignorecase"
            | "core.precomposeunicode"
            | "core.symlinks"
            | "core.hookspath"
            | "core.fsmonitor"
            | "user.name"
            | "user.email"
            | "user.signingkey"
            | "commit.gpgsign"
            | "extensions.objectformat"
            | "push.default"
            | "pull.rebase"
            | "pull.ff"
    ) || (external
        && matches!(
            k,
            "core.sparsecheckout"
                | "core.sparsecheckoutcone"
                | "extensions.worktreeconfig"
                | "feature.manyfiles"
                | "fetch.prune"
                | "index.sparse"
                | "index.threads"
                | "maintenance.auto"
                | "maintenance.strategy"
                | "status.showuntrackedfiles"
        ))
        || (scope == ConfigScope::ExternalRepo
            && ((k == "merge.ours.driver" && v == Some("true")) || k == "merge.ours.name"))
        || (section == "remote"
            && (matches!(var, "url" | "fetch" | "pushurl" | "push" | "tagopt")
                || (external && var == "gh-resolved")))
        || (section == "branch"
            && (matches!(var, "remote" | "merge" | "rebase" | "pushremote")
                || (external && var == "vscode-merge-base")))
        || (scope == ConfigScope::ExternalRepo
            && !is_reserved_git_section(section)
            && !is_dangerous_var(var))
}

async fn validate_config(cfg: &Path, scope: ConfigScope) -> Result<()> {
    let mut pending = vec![(cfg.to_path_buf(), vec![cfg.to_path_buf()])];
    let mut visited = 0usize;
    while let Some((path, chain)) = pending.pop() {
        visited += 1;
        ensure(visited <= 16)?;
        metadata_bytes(&path)?;
        let entries = git(
            Path::new("/"),
            &[
                "config",
                "--file",
                string(&path)?,
                "--no-includes",
                "--list",
                "-z",
            ],
        )
        .await?;
        for entry in entries.split_terminator('\0') {
            let (k, v) = match entry.split_once('\n') {
                Some((k, v)) => (k, Some(v)),
                None => (entry, None),
            };
            if scope == ConfigScope::ExternalRepo && k == "include.path" {
                let raw = v.ok_or(PoolError::Unsafe)?;
                let included = resolve_include(&path, raw)?;
                ensure(chain.len() < 5 && !chain.contains(&included))?;
                let mut next = chain.clone();
                next.push(included.clone());
                pending.push((included, next));
                continue;
            }
            ensure(allowed_config_entry(scope, k, v))?;
        }
    }
    Ok(())
}
pub(super) async fn identify(p: &Path, external: bool) -> Result<(RepoId, Vcs)> {
    let dir = common(p)?;
    validate_for(&dir, external).await?;
    if external && admin(p)? != dir {
        validate_worktree(p).await?;
    }
    // A Git-only linked checkout must not open a second mutation lane
    // against the Git backend of a colocated jj source.
    ensure(absent(&dir.parent().ok_or(PoolError::Unsafe)?.join(".jj")))?;
    ensure(
        git(
            p,
            &[
                "rev-parse",
                "--show-toplevel",
                "--path-format=absolute",
                "--git-common-dir",
            ],
        )
        .await?
            == format!("{}\n{}\n", string(p)?, string(&dir)?),
    )?;
    Ok((key(&dir), Vcs::Git))
}
pub(super) fn registration(repo: &Repository, s: &SlotRecord) -> Result<()> {
    let dir = admin(&s.path)?;
    ensure(
        absent(&s.path.join(".jj"))
            && dir.parent() == Some(repo.store()?.join("worktrees").as_path())
            && (repo.config.external_git.is_some()
                || (metadata(&dir.join("locked"))? == "cant-pool"
                    && absent(&dir.join("config.worktree")))),
    )?;
    for file in ["HEAD", "index", "logs/HEAD"] {
        let file = dir.join(file);
        canonical(&file)?;
        ensure(safe(file.metadata())?.is_file())?;
    }
    Ok(())
}
// Git can write through a redirected directory or append to a hard-linked
// reflog even when the final ref itself is updated with --no-deref.
fn check_ref_paths(p: &Path, name: &str) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let dir = common(p)?;
    for base in [&dir, &dir.join("logs")] {
        let mut path = base.clone();
        for part in name.split('/') {
            ensure(!matches!(part, "" | "." | ".."))?;
            path.push(part);
            if absent(&path) {
                break;
            }
            let m = safe(path.symlink_metadata())?;
            ensure(m.is_dir() || (m.is_file() && m.nlink() == 1))?;
        }
    }
    Ok(())
}
pub(super) async fn target(p: &Path, name: &str) -> Result<Revision> {
    let branch = if let Some(oid) = super::cant_base_oid(name) {
        format!("refs/cant/bases/{oid}")
    } else {
        format!("refs/heads/{name}")
    };
    git(p, &["check-ref-format", &branch]).await?;
    check_ref_paths(p, &branch)?;
    let check = run(p, Vcs::Git, &["show-ref", "--verify", "--quiet", &branch]).await?;
    if check.code == 1 {
        return Err(PoolError::NotFound);
    }
    check.success()?;
    ensure(
        run(p, Vcs::Git, &["symbolic-ref", "-q", &branch])
            .await?
            .code
            == 1,
    )?;
    revision(
        git(
            p,
            &[
                "rev-parse",
                "--verify",
                "--end-of-options",
                &format!("{branch}^{{commit}}"),
            ],
        )
        .await?
        .trim(),
    )
}
async fn head(p: &Path) -> Result<Revision> {
    revision(git(p, &["rev-parse", "--verify", "HEAD"]).await?.trim())
}
async fn checkout(s: &SlotRecord, to: &Revision, held: &overlay::Reservation) -> Result<()> {
    let p = &s.path;
    let mode = &anchor(s)?.head_mode;
    check_head_mode(p, mode).await?;
    if head(p).await? != *to {
        if let CheckoutHead::Branch { name } = mode {
            check_ref_paths(p, &format!("refs/heads/{name}"))?;
            held.run(
                p,
                Vcs::Git,
                &["checkout", "--no-overwrite-ignore", "-B", name, &to.0],
            )
            .await?;
        } else {
            held.run(
                p,
                Vcs::Git,
                &["checkout", "--detach", "--no-overwrite-ignore", &to.0],
            )
            .await?;
        }
    }
    Ok(())
}

pub(super) async fn head_mode(p: &Path) -> Result<CheckoutHead> {
    let output = run(p, Vcs::Git, &["symbolic-ref", "-q", "HEAD"]).await?;
    if output.code == 1 {
        return Ok(CheckoutHead::Detached);
    }
    let name = output.success()?;
    let name = name
        .strip_suffix('\n')
        .and_then(|s| s.strip_prefix("refs/heads/"))
        .ok_or(PoolError::Unsafe)?;
    ensure(crate::config::valid_base_ref(name))?;
    Ok(CheckoutHead::Branch {
        name: name.to_owned(),
    })
}

async fn check_head_mode(p: &Path, expected: &CheckoutHead) -> Result<()> {
    ensure(&head_mode(p).await? == expected)
}
pub(super) async fn provision(
    repo: &Repository,
    s: &SlotRecord,
    base: &Base,
    reservation: &overlay::Reservation,
) -> Result<()> {
    reservation.verify(&s.path)?;
    if s.anchor.is_none() {
        git(
            &repo.source,
            &[
                "worktree",
                "add",
                "--detach",
                "--lock",
                "--reason",
                "cant-pool",
                string(&s.path)?,
                &base.rev.0,
            ],
        )
        .await?;
    } else {
        checkout(s, &base.rev, reservation).await?;
    }
    reservation.verify(&s.path)
}
async fn check_index_flags(p: &Path, external: bool) -> Result<()> {
    // Expect `<tag> <path>\0` records where tag is H, M, or (for external
    // sparse checkouts) S. Stream stdout so monorepo indexes never buffer.
    let mut state = 0u8;
    stream_git_stdout(p, &["ls-files", "-v", "-z"], |chunk| {
        for &b in chunk {
            state = match state {
                0 => {
                    ensure(matches!(b, b'H' | b'M') || (external && b == b'S'))?;
                    1
                }
                1 => {
                    ensure(b == b' ')?;
                    2
                }
                2 => {
                    ensure(b != 0)?;
                    3
                }
                _ => {
                    if b == 0 {
                        0
                    } else {
                        3
                    }
                }
            };
        }
        Ok(())
    })
    .await?;
    ensure(state == 0)
}
async fn status(p: &Path, external: bool) -> Result<String> {
    let dir = admin(p)?;
    for name in [
        "MERGE_HEAD",
        "CHERRY_PICK_HEAD",
        "REVERT_HEAD",
        "REBASE_HEAD",
        "rebase-apply",
        "rebase-merge",
        "sequencer",
        "BISECT_START",
        "index.lock",
    ] {
        ensure(absent(&dir.join(name)))?;
    }
    ensure(external || absent(&dir.join("info/sparse-checkout")))?;
    check_index_flags(p, external).await?;
    git(
        p,
        &[
            "status",
            "--porcelain=v2",
            "-z",
            "--untracked-files=all",
            "--ignore-submodules=none",
        ],
    )
    .await
}
async fn ancestor(p: &Path, a: &Revision, b: &Revision) -> Result<bool> {
    match run(p, Vcs::Git, &["merge-base", "--is-ancestor", &a.0, &b.0])
        .await?
        .code
    {
        0 => Ok(true),
        1 => Ok(false),
        _ => Err(PoolError::Unsafe),
    }
}
async fn stack(p: &Path, t: &Revision, h: &Revision) -> Result<String> {
    let range = format!("{}..{}", t.0, h.0);
    ensure(git(p, &["rev-list", "--merges", &range]).await?.is_empty())?;
    git(
        p,
        &[
            "log",
            "--no-show-signature",
            "--format=%an%x00%ae%x00%at%x00%B",
            "-z",
            &range,
        ],
    )
    .await
}
fn parse_reflog_cursor(cursor: &str) -> Result<(usize, &str, Option<&str>)> {
    let (len, rest) = cursor.split_once(':').ok_or(PoolError::Unsafe)?;
    let len = safe(len.parse())?;
    let (hash, tail_hash) = match rest.split_once(':') {
        Some((h, t)) if !h.is_empty() && !t.is_empty() && !t.contains(':') => (h, Some(t)),
        Some(_) => return Err(PoolError::Unsafe),
        None if !rest.is_empty() => (rest, None),
        None => return Err(PoolError::Unsafe),
    };
    Ok((len, hash, tail_hash))
}

/// True when `new` represents the same slot cursor as `old`:
/// - exact equality (all `jj` op cursors and unchanged Git cursors),
/// - legacy 2-part `{len}:{hash}` upgraded in place to 3-part `{len}:{hash}:{tail}`,
/// - compacted 3-part Git reflog cursor where `new_len < old_len` and `tail` is identical.
pub(super) fn same_cursor(old: &str, new: &str) -> bool {
    if old == new {
        return true;
    }
    let (Ok((old_len, old_hash, old_tail)), Ok((new_len, new_hash, Some(new_tail)))) =
        (parse_reflog_cursor(old), parse_reflog_cursor(new))
    else {
        return false;
    };
    match old_tail {
        None => old_len == new_len && old_hash == new_hash,
        Some(old_t) => new_len < old_len && old_t == new_tail,
    }
}

fn reflog(s: &SlotRecord, h: &Revision, fresh: bool) -> Result<String> {
    let log = metadata_bytes(&admin(&s.path)?.join("logs/HEAD"))?;
    let text = safe(std::str::from_utf8(&log))?;
    let last_line = text
        .strip_suffix('\n')
        .and_then(|t| t.rsplit('\n').next())
        .ok_or(PoolError::Unsafe)?;
    ensure(last_line.split(' ').nth(1) == Some(&h.0))?;
    if !fresh {
        let a = anchor(s)?;
        let (len, hash, tail_hash) = parse_reflog_cursor(&a.cursor)?;
        let after = if let Some((before, after)) = text.split_at_checked(len) {
            if blake3::hash(before.as_bytes()).to_hex().as_str() == hash {
                Some(after)
            } else {
                None
            }
        } else {
            None
        };
        let after = match after {
            Some(after) => after,
            None => {
                // Allow genuine Git reflog prefix compaction (e.g., `git gc --auto` expiring
                // pre-lease entries at the top of `logs/HEAD`): the exact pre-lease anchor line
                // must still appear uniquely at a strictly smaller byte offset (`prefix_end < len`)
                // with `new_oid == expected_head`, and every entry after it must still form a
                // strict forward `commit: ` chain to `h`.
                let expected_tail = tail_hash.ok_or(PoolError::Unsafe)?;
                let mut offset = 0usize;
                let mut matched_end: Option<usize> = None;
                for raw in text.split_inclusive('\n') {
                    let line = raw.strip_suffix('\n').unwrap_or(raw);
                    offset += raw.len();
                    if line.split(' ').nth(1) == Some(&a.expected_head.0)
                        && blake3::hash(line.as_bytes()).to_hex().as_str() == expected_tail
                    {
                        if matched_end.is_some() {
                            return Err(PoolError::Unsafe);
                        }
                        matched_end = Some(offset);
                    }
                }
                let prefix_end = matched_end.ok_or(PoolError::Unsafe)?;
                ensure(prefix_end < len)?;
                &text[prefix_end..]
            }
        };
        let mut tip = a.expected_head.clone();
        for raw in after.split_inclusive('\n') {
            let entry = raw.strip_suffix('\n').unwrap_or(raw);
            let (ids, msg) = entry.split_once('\t').ok_or(PoolError::Unsafe)?;
            let mut ids = ids.split(' ');
            ensure(ids.next() == Some(&tip.0) && msg.starts_with("commit: "))?;
            tip = revision(ids.next().ok_or(PoolError::Unsafe)?)?;
        }
        ensure(&tip == h)?;
    }
    Ok(format!(
        "{}:{}:{}",
        log.len(),
        blake3::hash(&log).to_hex(),
        blake3::hash(last_line.as_bytes()).to_hex()
    ))
}
fn pin_name(s: &SlotRecord) -> String {
    format!("refs/cant/pool/{}", s.id.0)
}
async fn pin(s: &SlotRecord, h: &Revision, ahead: u32, fresh: bool) -> Result<()> {
    let name = pin_name(s);
    check_ref_paths(&s.path, &name)?;
    let current = run(&s.path, Vcs::Git, &["rev-parse", "--verify", "-q", &name]).await?;
    match current.code {
        0 => {
            ensure(!fresh && revision(current.out.trim())? == *h)?;
            if ahead == 0 {
                ensure(!matches!(
                    s.pending.as_ref().map(|i| i.phase),
                    Some(Phase::Publishing | Phase::Published)
                ))?;
                unpin(s, h, &overlay::Reservation::existing(s)?).await?;
            }
        }
        1 if ahead > 0 => {
            ensure(!fresh && s.observed.as_ref().is_some_and(|o| o.ahead == 0))?;
            git(&s.path, &["update-ref", "--no-deref", &name, &h.0, ""]).await?;
        }
        1 => (),
        _ => return Err(PoolError::Unsafe),
    }
    Ok(())
}
async fn unpin(s: &SlotRecord, h: &Revision, held: &overlay::Reservation) -> Result<()> {
    check_ref_paths(&s.path, &pin_name(s))?;
    held.run(
        &s.path,
        Vcs::Git,
        &["update-ref", "--no-deref", "-d", &pin_name(s), &h.0],
    )
    .await?;
    Ok(())
}

pub(super) async fn inspect(
    repo: &Repository,
    s: &SlotRecord,
    name: &str,
    fresh: bool,
) -> Result<Observed> {
    let p = &s.path;
    let h = head(p).await?;
    let external = repo.config.external_git.is_some();
    let expected = s
        .anchor
        .as_ref()
        .map_or(&CheckoutHead::Detached, |a| &a.head_mode);
    check_head_mode(p, expected).await?;
    let mode = match expected {
        CheckoutHead::Detached => "detached".to_owned(),
        CheckoutHead::Branch { name: branch } if external && branch != name => {
            format!("branch refs/heads/{branch}")
        }
        _ => return Err(PoolError::Unsafe),
    };
    let t = repo.target(name).await?;
    let trees = git(&repo.source, &["worktree", "list", "--porcelain", "-z"]).await?;
    let path = format!("worktree {}", p.display());
    let mut records = trees
        .split("\0\0")
        .filter_map(|r| r.strip_prefix(&path)?.strip_prefix('\0'));
    let prefix = format!("HEAD {}\0{mode}", h.0);
    let lock = records
        .next()
        .and_then(|r| r.strip_prefix(&prefix))
        .ok_or(PoolError::Unsafe)?;
    ensure(records.next().is_none())?;
    ensure(if external {
        lock.is_empty()
            || lock == "\0locked"
            || lock
                .strip_prefix("\0locked ")
                .is_some_and(|reason| !reason.contains('\0'))
    } else {
        lock == "\0locked cant-pool"
    })?;
    let cursor = reflog(s, &h, fresh)?;
    if !fresh {
        let b = &anchor(s)?.base_rev;
        ensure(ancestor(p, b, &h).await? && ancestor(p, b, &t).await?)?;
    }
    let range = format!("{}..{}", t.0, h.0);
    ensure(git(p, &["rev-list", "--merges", &range]).await?.is_empty())?;
    let ahead = safe(
        git(p, &["rev-list", "--count", &range])
            .await?
            .trim()
            .parse(),
    )?;
    let status = status(p, external).await?;
    let dirty = if status.split('\0').any(|r| r.starts_with("u ")) {
        Some(DirtyReason::Conflict)
    } else {
        (!status.is_empty()).then_some(DirtyReason::Edits)
    };
    pin(s, &h, ahead, fresh).await?;
    let subject = if ahead > 0 {
        git(
            p,
            &[
                "log",
                "-1",
                "--no-show-signature",
                "--format=%s",
                &h.0,
                "--",
            ],
        )
        .await
        .ok()
        .and_then(|s| head_subject(&s))
    } else {
        None
    };
    Ok(Observed {
        target: t,
        head_label: Some(h.0[..8].to_owned()),
        head_subject: subject,
        head: h,
        ahead,
        dirty,
        cursor,
        fingerprint: status,
        verified_op: None,
    })
}

// Return true only if an FF in the source is required and safe. A colocated
// jj primary must never be switched or merged by Git.
pub(super) async fn checked_out(repo: &Repository, name: &str, t: &Revision) -> Result<bool> {
    let p = &repo.source;
    ensure(target(p, name).await? == *t)?;
    let branch = format!("refs/heads/{name}");
    let list = git(p, &["worktree", "list", "--porcelain", "-z"]).await?;
    let mut found = false;
    for rec in list.split("\0\0") {
        if rec.split('\0').any(|a| a == format!("branch {branch}")) {
            if found
                || repo.vcs != Vcs::Git
                || !rec.starts_with(&format!("worktree {}\0", p.display()))
                || git(p, &["symbolic-ref", "HEAD"]).await?.trim() != branch
                || head(p).await? != *t
                || !status(p, repo.config.external_git.is_some())
                    .await?
                    .is_empty()
            {
                return Err(PoolError::Changed);
            }
            // FF appends to the checked-out worktree's own HEAD log as well
            // as the common branch log. Reject aliases before either write.
            let log = admin(p)?.join("logs/HEAD");
            if !absent(&log) {
                metadata_bytes(&log)?;
            } else {
                ensure(!log.parent().ok_or(PoolError::Unsafe)?.is_symlink())?;
            }
            found = true;
        }
    }
    Ok(found)
}
pub(super) async fn ensure_branch_absent(source: &Path, name: &str) -> Result<()> {
    let branch = format!("refs/heads/{name}");
    check_ref_paths(source, &branch)?;
    match target(source, name).await {
        Err(PoolError::NotFound) => (),
        Ok(_) => return Err(PoolError::Changed),
        Err(e) => return Err(e),
    }
    let list = git(source, &["worktree", "list", "--porcelain", "-z"]).await?;
    let expected = format!("branch {branch}");
    if list
        .split("\0\0")
        .any(|rec| rec.split('\0').any(|line| line == expected))
    {
        return Err(PoolError::Changed);
    }
    Ok(())
}

pub(super) async fn publish_new(repo: &Repository, name: &str, c: &Revision) -> Result<()> {
    let p = &repo.source;
    let branch = format!("refs/heads/{name}");
    check_ref_paths(p, &branch)?;
    git(p, &["update-ref", "--no-deref", &branch, &c.0, ""]).await?;
    ensure(target(p, name).await? == *c)?;
    Ok(())
}

pub(super) async fn publish(
    repo: &Repository,
    name: &str,
    t: &Revision,
    c: &Revision,
) -> Result<()> {
    let p = &repo.source;
    if checked_out(repo, name, t).await? {
        git(
            p,
            &[
                "merge",
                "--ff-only",
                "--no-overwrite-ignore",
                "--no-edit",
                &c.0,
            ],
        )
        .await?;
        ensure(checked_out(repo, name, c).await?)?;
    } else {
        git(
            p,
            &[
                "update-ref",
                "--no-deref",
                &format!("refs/heads/{name}"),
                &c.0,
                &t.0,
            ],
        )
        .await?;
        ensure(target(p, name).await? == *c)?;
    }
    Ok(())
}
async fn candidate(p: &Path, name: &str, t: &Revision, h: &Revision) -> Result<Revision> {
    if ancestor(p, t, h).await? {
        return Ok(h.clone());
    }
    let help = run(p, Vcs::Git, &["replay", "-h"]).await?;
    if !help.out.contains("--ref-action") || !help.out.contains("print") {
        return Err(PoolError::Unsupported);
    }
    let branch = format!("refs/heads/{name}");
    let result = run(
        p,
        Vcs::Git,
        &[
            "replay",
            "--ref-action=print",
            &format!("--onto={}", t.0),
            &format!("--ref={branch}"),
            &format!("{}..{}", t.0, h.0),
        ],
    )
    .await?;
    match result.code {
        1 => return Err(PoolError::Conflict),
        0 => (),
        _ => return Err(PoolError::Unsupported),
    }
    let c = revision(
        result
            .out
            .strip_prefix(&format!("update {branch} "))
            .and_then(|r| r.strip_suffix(&format!(" {}\n", t.0)))
            .ok_or(PoolError::Unsafe)?,
    )?;
    ensure(ancestor(p, t, &c).await? && stack(p, t, h).await? == stack(p, t, &c).await?)?;
    Ok(c)
}
pub(super) async fn land(repo: &Repository, j: &mut Journal) -> Result<Observed> {
    let s = j.slot().clone();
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
    let h = &obs.head;
    checked_out(repo, name, t).await?;
    j.checkpoint(Phase::Prepared, t.clone(), None).await?;
    let c = candidate(&s.path, name, t, h).await?;
    overlay::incoming(repo, &c, false).await?;
    repo.recheck(&s).await?;
    checked_out(repo, name, t).await?;
    j.checkpoint(Phase::Publishing, t.clone(), Some(c.clone()))
        .await?;
    publish(repo, name, t, &c).await?;
    j.checkpoint(Phase::Published, t.clone(), Some(c.clone()))
        .await?;
    repo.registration(&s)?;
    ensure(
        head(&s.path).await? == *h
            && status(&s.path, repo.config.external_git.is_some())
                .await?
                .is_empty(),
    )?;
    let held = overlay::Reservation::existing(&s)?;
    checkout(&s, &c, &held).await?;
    unpin(&s, h, &held).await?;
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
    let obs = previous(&s)?;
    let t = &obs.target;
    let h = &obs.head;
    let existing_dest = match target(&repo.source, dest).await {
        Ok(rev) => Some(rev),
        Err(PoolError::NotFound) => None,
        Err(e) => return Err(e),
    };
    match &existing_dest {
        Some(dest_rev) => {
            checked_out(repo, dest, dest_rev).await?;
            // Strict fast-forward safety: refuse to clobber unrelated or divergent commits.
            if !ancestor(&s.path, dest_rev, h).await? {
                return Err(PoolError::Conflict);
            }
        }
        None => {
            ensure_branch_absent(&repo.source, dest).await?;
        }
    }
    j.checkpoint(Phase::Prepared, t.clone(), None).await?;
    overlay::incoming(repo, h, false).await?;
    overlay::incoming(repo, t, false).await?;
    repo.recheck(&s).await?;
    match &existing_dest {
        Some(dest_rev) => {
            checked_out(repo, dest, dest_rev).await?;
        }
        None => {
            ensure_branch_absent(&repo.source, dest).await?;
        }
    }
    j.checkpoint(Phase::Publishing, t.clone(), Some(h.clone()))
        .await?;
    match &existing_dest {
        None => publish_new(repo, dest, h).await?,
        Some(dest_rev) if dest_rev != h => publish(repo, dest, dest_rev, h).await?,
        Some(_) => (),
    }
    j.checkpoint(Phase::Published, t.clone(), Some(h.clone()))
        .await?;
    repo.registration(&s)?;
    ensure(
        head(&s.path).await? == *h
            && status(&s.path, repo.config.external_git.is_some())
                .await?
                .is_empty(),
    )?;
    let held = overlay::Reservation::existing(&s)?;
    checkout(&s, t, &held).await?;
    unpin(&s, h, &held).await?;
    repo.observe(&s, base_name, Some(&held)).await
}

pub(super) async fn reclaim_clean_merged(
    repo: &Repository,
    s: &SlotRecord,
    obs: Observed,
) -> Result<Observed> {
    if repo.config.external_git.is_some() || obs.head == obs.target {
        return Ok(obs);
    }
    let held = overlay::Reservation::existing(s)?;
    overlay::incoming(repo, &obs.target, false).await?;
    checkout(s, &obs.target, &held).await?;
    repo.observe(s, &anchor(s)?.base_ref, Some(&held)).await
}
// Use literal file pathspecs, never `clean .` or a directory preview that
// implicitly grants permission to remove an entire unreviewed subtree.
async fn removals(entries: &[crate::config::OverlayEntry], p: &Path) -> Result<Vec<String>> {
    let files = git(p, &["ls-files", "--others", "--exclude-standard", "-z"]).await?;
    files
        .split_terminator('\0')
        .map(|name| {
            let path = Path::new(name);
            ensure(!overlay::in_slot_warm_cache(p, path)? && !overlay::overlaps(entries, path))?;
            ensure(
                !name.contains(['\r', '\n']) && safe(p.join(path).symlink_metadata())?.is_file(),
            )?;
            Ok(name.to_owned())
        })
        .collect()
}

pub(super) async fn discard_fingerprint(repo: &Repository, s: &SlotRecord) -> Result<String> {
    let p = &s.path;
    check_head_mode(p, &anchor(s)?.head_mode).await?;
    let current = head(p).await?;
    let st = status(p, repo.config.external_git.is_some()).await?;
    let seed = format!("{}:{st}", reflog(s, &current, true)?);
    if repo.config.external_git.is_some() {
        overlay::external_inventory(repo, s, &current, &st, &seed).await
    } else {
        overlay::inventory(repo, s, &current, None, overlay::Inventory::Dirty, &seed).await
    }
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
    check_head_mode(p, &anchor(&s)?.head_mode).await?;
    let current = head(p).await?;
    // Ignore the old lineage, not admin-file safety, index flags, or the
    // inventory. A restore must never touch tracked target/ or overlay files.
    reflog(&s, &current, true)?;
    let pinned = if reconcile_overlays {
        read_pin(&s.path, &pin_name(&s)).await?
    } else {
        discard_pin(&s, &current).await?
    };
    if repo.config.external_git.is_some() {
        overlay::incoming(repo, &current, false).await?;
        let st = status(p, true).await?;
        overlay::external_inventory(repo, &s, &current, &st, "").await?;
        let allowed = removals(&repo.config.overlay, p).await?;
        repo.registration(&s)?;
        ensure(head(p).await? == current && repo.target(&base.name).await? == base.rev)?;
        restore(repo, &s, &repo.config.overlay, &base.rev, allowed, held).await?;
        if let Some(rev) = pinned {
            unpin(&s, &rev, held).await?;
        }
        return Ok(());
    }
    let active = if reconcile_overlays {
        held.reject_staging(repo, &s).await?;
        let protected = overlay::tracked_for_reset(repo, p, None, &current).await?;
        let plan = overlay::plan_reset(repo, &s, held, &protected).await?;
        overlay::incoming_for(repo, &plan.active.entries, &current, false).await?;
        repo.registration(&s)?;
        ensure(head(p).await? == current && repo.target(&base.name).await? == base.rev)?;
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
                None,
                &base.rev,
            )
            .await,
        )?;
        plan.active
    } else {
        let active = overlay::ActiveOverlays::strict(repo, &s);
        overlay::incoming_for(repo, &active.entries, &current, false).await?;
        active
    };
    j.record_failure(
        overlay::inventory_for_detailed(
            repo,
            p,
            &active,
            &current,
            None,
            overlay::Inventory::Dirty,
            "",
        )
        .await,
    )?;
    let allowed = removals(&active.entries, p).await?;
    repo.registration(&s)?;
    ensure(head(p).await? == current && repo.target(&base.name).await? == base.rev)?;
    restore(repo, &s, &active.entries, &base.rev, allowed, held).await?;
    if let Some(rev) = pinned {
        unpin(&s, &rev, held).await?;
    }
    Ok(())
}

async fn discard_pin(s: &SlotRecord, current: &Revision) -> Result<Option<Revision>> {
    let pin = read_pin(&s.path, &pin_name(s)).await?;
    if let Some(rev) = &pin {
        ensure(rev == current || s.observed.as_ref().is_some_and(|o| &o.head == rev))?;
    }
    Ok(pin)
}

async fn read_pin(p: &Path, name: &str) -> Result<Option<Revision>> {
    check_ref_paths(p, name)?;
    ensure(run(p, Vcs::Git, &["symbolic-ref", "-q", name]).await?.code == 1)?;
    let pin = run(p, Vcs::Git, &["rev-parse", "--verify", "-q", name]).await?;
    if pin.code == 1 {
        // A malformed loose ref is not the same as a missing pin.
        ensure(absent(&common(p)?.join(name)))?;
        return Ok(None);
    }
    let rev = revision(pin.success()?.trim())?;
    ensure(git(p, &["cat-file", "-t", &rev.0]).await? == "commit\n")?;
    Ok(Some(rev))
}

/// Confirmed reconciliation has no authority over the old checkout. Only
/// delete Cant's own shared ref, fenced by the last recorded pin and its OID.
pub(super) async fn retire_external_pin(repo: &Repository, s: &SlotRecord) -> Result<()> {
    repo.validate().await?;
    let p = &repo.source;
    let name = pin_name(s);
    let Some(rev) = read_pin(p, &name).await? else {
        return Ok(());
    };
    let expected = s
        .observed
        .as_ref()
        .filter(|o| o.ahead > 0)
        .map(|o| &o.head)
        .or_else(|| s.anchor.as_ref().map(|a| &a.expected_head));
    ensure(expected.is_none_or(|head| head == &rev))?;
    check_ref_paths(p, &name)?;
    git(p, &["update-ref", "--no-deref", "-d", &name, &rev.0]).await?;
    Ok(())
}

// A discard hook may remove the checkout, so retire Cant's private pin first.
pub(super) async fn prepare_discard_hook(s: &SlotRecord) -> Result<()> {
    let p = &s.path;
    if let Some(rev) = discard_pin(s, &head(p).await?).await? {
        unpin(s, &rev, &overlay::Reservation::existing(s)?).await?;
    }
    Ok(())
}

pub(super) async fn discard(repo: &Repository, s: &SlotRecord) -> Result<Observed> {
    let obs = previous(s)?;
    let p = &s.path;
    check_head_mode(p, &anchor(s)?.head_mode).await?;
    ensure(head(p).await? == obs.head)?;
    // Restore can itself change .gitignore. The old HEAD must protect all
    // overlays, and no newly unignored path is authorized for removal.
    overlay::incoming(repo, &obs.head, false).await?;
    let allowed = removals(&repo.config.overlay, p).await?;
    repo.recheck(s).await?;
    let held = overlay::Reservation::existing(s)?;
    restore(repo, s, &repo.config.overlay, &obs.target, allowed, &held).await?;
    if obs.ahead > 0 {
        unpin(s, &obs.head, &held).await?;
    }
    repo.observe(s, &anchor(s)?.base_ref, Some(&held)).await
}

async fn restore(
    repo: &Repository,
    s: &SlotRecord,
    entries: &[crate::config::OverlayEntry],
    target: &Revision,
    mut allowed: Vec<String>,
    held: &overlay::Reservation,
) -> Result<()> {
    let p = &s.path;
    check_head_mode(p, &anchor(s)?.head_mode).await?;
    // An empty tree with only untracked files has no restore pathspec.
    if status(p, repo.config.external_git.is_some())
        .await?
        .split_terminator('\0')
        .any(|row| !row.starts_with("? "))
    {
        // A staged deletion can leave a HEAD file on disk as untracked.
        // Restore re-tracks it. Only the remaining exact set may be cleaned.
        if !allowed.is_empty() {
            let mut tracked = std::collections::BTreeSet::new();
            for files in allowed.chunks(64) {
                let mut args = vec![
                    "--literal-pathspecs",
                    "ls-tree",
                    "-rz",
                    "--name-only",
                    "HEAD",
                    "--",
                ];
                args.extend(files.iter().map(String::as_str));
                let tree = git(p, &args).await?;
                tracked.extend(tree.split_terminator('\0').map(str::to_owned));
            }
            allowed.retain(|path| !tracked.contains(path.as_str()));
        }
        held.run(
            p,
            Vcs::Git,
            &[
                "restore",
                "--source=HEAD",
                "--staged",
                "--worktree",
                "--",
                ".",
            ],
        )
        .await?;
    }
    repo.registration(s)?;
    check_head_mode(p, &anchor(s)?.head_mode).await?;
    ensure(removals(entries, p).await? == allowed)?;
    for files in allowed.chunks(64) {
        let mut clean = vec!["--literal-pathspecs", "clean", "-n", "-e", "/target/", "--"];
        clean.extend(files.iter().map(String::as_str));
        let preview = git(p, &clean).await?;
        ensure(
            preview
                .lines()
                .eq(files.iter().map(|name| format!("Would remove {name}"))),
        )?;
        clean[2] = "-f";
        held.run(p, Vcs::Git, &clean).await?;
    }
    ensure(
        status(p, repo.config.external_git.is_some())
            .await?
            .is_empty(),
    )?;
    checkout(s, target, held).await
}

pub(super) async fn diff(repo: &Repository, s: &SlotRecord, max_bytes: usize) -> Result<SlotDiff> {
    let base_ref = s
        .anchor
        .as_ref()
        .map(|a| a.base_ref.clone())
        .or_else(|| repo.config.base_ref.clone())
        .unwrap_or_else(|| "HEAD".to_owned());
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
    let from = base_rev
        .as_ref()
        .map(|r| r.0.clone())
        .unwrap_or_else(|| base_ref.clone());
    let stat = run(
        &s.path,
        Vcs::Git,
        &[
            "diff",
            "--no-color",
            "--no-ext-diff",
            "--no-textconv",
            "--stat",
            &from,
            "--",
        ],
    )
    .await?
    .success()?;
    let raw_diff = run(
        &s.path,
        Vcs::Git,
        &[
            "diff",
            "--no-color",
            "--no-ext-diff",
            "--no-textconv",
            &from,
            "--",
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
    if repo.config.external_git.is_some() {
        return Ok(());
    }
    ensure(s.path == repo.bucket.join(format!("slot-{}", s.index)))?;
    if let Some(p) = s.path.to_str() {
        let _ = run(
            &repo.source,
            Vcs::Git,
            &["worktree", "remove", "--force", p],
        )
        .await;
    }
    let _ = run(&repo.source, Vcs::Git, &["worktree", "prune"]).await;
    let _ = run(
        &repo.source,
        Vcs::Git,
        &["update-ref", "--no-deref", "-d", &pin_name(s)],
    )
    .await;
    if s.path.exists() {
        let path = s.path.clone();
        tokio::task::spawn_blocking(move || std::fs::remove_dir_all(&path))
            .await
            .map_err(|_| PoolError::Unsafe)?
            .map_err(|_| PoolError::Unsafe)?;
    }
    Ok(())
}
