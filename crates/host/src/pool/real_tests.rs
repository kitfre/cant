//! Real CLI tests use disposable repositories and the public manager fences.
use super::*;
#[path = "runtime_tests.rs"]
mod runtime_tests;
use crate::config::{OverlayEntry, OverlayMode};
use std::{
    os::unix::fs::{symlink, MetadataExt},
    process::Command,
};

fn cmd(p: &Path, args: &str) -> String {
    let mut words = args.split_ascii_whitespace();
    let out = Command::new(words.next().unwrap())
        .args(words)
        .current_dir(p)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .envs([
            ("HOME", "/dev/null"),
            ("JJ_CONFIG", "/dev/null"),
            ("JJ_USER", "Demo"),
            ("JJ_EMAIL", "demo@example.com"),
            ("GIT_CONFIG_GLOBAL", "/dev/null"),
            ("GIT_CONFIG_NOSYSTEM", "1"),
            ("GIT_AUTHOR_NAME", "Demo"),
            ("GIT_AUTHOR_EMAIL", "demo@example.com"),
            ("GIT_COMMITTER_NAME", "Demo"),
            ("GIT_COMMITTER_EMAIL", "demo@example.com"),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{args}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().into()
}
fn put(p: &Path, file: &str, data: &str) {
    fs::write(p.join(file), data).unwrap();
}
fn get(p: &Path, file: &str) -> String {
    fs::read_to_string(p.join(file)).unwrap()
}
fn jj_available() -> bool {
    Command::new("jj")
        .arg("version")
        .output()
        .is_ok_and(|o| o.status.success())
}
fn init(kind: &str) -> (Fixture, PathBuf) {
    let f = Fixture::new();
    let r = f.dir.path().join("demo");
    if kind == "git" {
        cmd(&r, "git init -b trunk");
    } else {
        cmd(&r, &format!("jj git init --{kind} ."));
    }
    put(&r, ".gitignore", "/target/\n.env\n/local\n*.tmp\n");
    put(&r, "base", "original\n");
    if kind == "git" {
        cmd(&r, "git add .");
        cmd(&r, "git commit -m base");
    } else {
        cmd(&r, "jj commit -m base");
        cmd(&r, "jj bookmark create trunk -r @-");
    }
    (f, r)
}
async fn start(f: &Fixture) -> WorkspacePoolManager {
    WorkspacePoolManager::start(
        f.store.clone(),
        f.config.pool_settings().unwrap(),
        Arc::new(VcsBackend),
    )
    .await
    .unwrap()
}
async fn grant(pool: &WorkspacePoolManager) -> Result<LeaseGrant> {
    pool.acquire(Acquire {
        repo: pool.snapshot().repos[0].id.clone(),
        ..acquire()
    })
    .await
}
fn sentinel(p: &Path) {
    fs::create_dir(p.join("target")).unwrap();
    put(p, "target/warm", "kept");
}
fn dirty_reason(state: &SlotState) -> DirtyReason {
    match state {
        SlotState::Dirty { reason, .. } => *reason,
        _ => panic!("not dirty: {state:?}"),
    }
}
fn ready(s: &SlotSummary) -> Revision {
    match &s.state {
        SlotState::ReadyToLand {
            head_rev,
            commit_count: 1,
            ..
        } => head_rev.clone(),
        state => panic!("not ready: {state:?}"),
    }
}

#[tokio::test]
async fn git_default_pool_is_exclusive_across_channels() {
    let (f, _) = init("git");
    assert_default_exclusivity(&f, &start(&f).await).await;
}

#[tokio::test]
async fn jj_discard_rebased_stack_reanchors_at_current_trunk() {
    if !jj_available() {
        return;
    }
    use runtime_tests::{call, manager};
    use serde_json::{from_value, json};
    let (f, r) = init("no-colocate");
    let (mgr, ctx) = manager(&f);
    mgr.sessions().pool().boot(&mgr, &f.config).await.unwrap();
    let pool = mgr.sessions().pool().manager().unwrap();
    let g = grant(&pool).await.unwrap();
    let p = &g.path;
    sentinel(p);
    put(p, "draft", "work");
    cmd(p, "jj commit -m local");
    put(&r, "upstream", "advance");
    cmd(&r, "jj commit -m advance");
    cmd(&r, "jj bookmark move trunk --to @-");
    let tip = jj_rev(&r, "trunk");
    assert_ne!(tip, g.base_rev.0);
    cmd(p, "jj rebase -s @- -o trunk");
    assert_eq!(jj_rev(p, "@--"), tip);
    assert_eq!(release(&pool, &g).await, Err(PoolError::Changed));
    let released = &pool.snapshot().repos[0].slots[0];
    assert_eq!(dirty_reason(&released.state), DirtyReason::Unsafe);
    let op = jj::live(p).await.unwrap();
    let dirty: SlotSummary =
        from_value(call(&ctx, "workspaces_refresh", json!({"slotId":g.slot_id})).await).unwrap();
    assert_eq!(dirty.state, released.state);
    assert_eq!(
        pool.discard(fence(&g, released.version), true).await,
        Err(PoolError::Changed)
    );
    assert_eq!(
        pool.discard(fence(&g, dirty.version), false).await,
        Err(PoolError::InvalidRequest)
    );
    assert_eq!(jj::live(p).await.unwrap(), op);
    let args = json!({
        "slotId": g.slot_id, "leaseId": g.lease_id,
        "expectedVersion": dirty.version, "confirm": true
    });
    let idle: SlotSummary = from_value(call(&ctx, "workspaces_discard", args).await).unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert_eq!(idle.base_rev, Some(Revision(tip.clone())));
    assert_eq!(jj_rev(p, "@-"), tip);
    assert_eq!(jj_rev(&r, "trunk"), tip);
    assert!(!p.join("draft").exists());
    assert_eq!(get(p, "target/warm"), "kept");
    let next = grant(&pool).await.unwrap();
    assert_eq!(next.slot_id, g.slot_id);
    assert_ne!(next.lease_id, g.lease_id);
    assert_eq!(next.base_rev.0, tip);
    drop(pool);
    mgr.shutdown().await;
}

#[tokio::test]
async fn git_discard_unmerged_index_restores_detached_checkout() {
    let (f, r) = init("git");
    for side in ["left", "right"] {
        cmd(&r, &format!("git switch -c {side} trunk"));
        put(&r, "base", side);
        cmd(&r, "git commit -am change");
    }
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    cmd(&g.path, "git read-tree left");
    cmd(&g.path, "git read-tree -i -m trunk left right");
    let conflict = release(&pool, &g).await.unwrap();
    assert_eq!(dirty_reason(&conflict.state), DirtyReason::Conflict);
    let idle = pool
        .discard(fence(&g, conflict.version), true)
        .await
        .unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert_eq!(get(&g.path, "base"), "original\n");
    assert_eq!(get(&r, "base"), "right");
}

#[tokio::test]
async fn git_missing_lease_ref_recovers_on_default_base() {
    for reset in [false, true] {
        let (f, r) = init("git");
        cmd(&r, "git branch temporary");
        let pool = start(&f).await;
        let g = pool
            .acquire(Acquire {
                repo: pool.snapshot().repos[0].id.clone(),
                base_ref: Some("temporary".into()),
                ..acquire()
            })
            .await
            .unwrap();
        put(&g.path, "base", "draft");
        cmd(&r, "git branch -d temporary");
        assert_eq!(release(&pool, &g).await, Err(PoolError::Changed));
        let dirty = &pool.snapshot().repos[0].slots[0];
        assert_eq!(dirty_reason(&dirty.state), DirtyReason::Missing);
        let idle = if reset {
            pool.reset(g.slot_id.clone(), dirty.version, true).await
        } else {
            pool.discard(fence(&g, dirty.version), true).await
        }
        .unwrap();
        assert_eq!(idle.state, SlotState::Idle);
        assert_eq!(get(&g.path, "base"), "original\n");
        assert_eq!(grant(&pool).await.unwrap().slot_id, g.slot_id);
    }
}

#[tokio::test]
async fn reset_jj_unsafe_stale_scratch_then_reuse_and_land() {
    if !jj_available() {
        return;
    }
    let (mut f, r) = init("no-colocate");
    put(&r, ".env", "before");
    f.config
        .pool
        .repos
        .get_mut(&r)
        .unwrap()
        .overlay
        .push(entry(".env", OverlayMode::Copy));
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    let p = &g.path;
    sentinel(p);
    release(&pool, &g).await.unwrap();
    put(&r, "base", "upstream\n");
    cmd(&r, "jj squash");
    let tip = jj_rev(&r, "trunk");
    assert_ne!(tip, g.base_rev.0);
    let dirty = pool.refresh(g.slot_id.clone()).await.unwrap();
    assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
    assert_eq!(get(p, "base"), "original\n");
    put(&r, ".env", "after");
    let old = jj_rev(p, "@");
    let idle = pool
        .reset(g.slot_id.clone(), dirty.version, true)
        .await
        .unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert_eq!(idle.base_rev, Some(Revision(tip.clone())));
    assert_eq!(idle.head_rev, idle.base_rev);
    assert_eq!(jj_rev(p, "@-"), tip);
    assert_ne!(jj_rev(p, "@"), old);
    assert_eq!(get(p, "base"), "upstream\n");
    assert_eq!(get(p, ".env"), "after");
    assert_eq!(get(p, "target/warm"), "kept");
    let record = f.record();
    let op = jj::live(p).await.unwrap();
    assert_eq!(record.observed.unwrap().verified_op, Some(op.clone()));
    assert_eq!(record.anchor.unwrap().cursor, op);
    let next = grant(&pool).await.unwrap();
    assert_eq!(next.slot_id, g.slot_id);
    put(p, "change", "work");
    cmd(p, "jj commit -m change");
    let released = release(&pool, &next).await.unwrap();
    let head = ready(&released);
    let landed = pool
        .land(fence(&next, released.version), head.clone())
        .await
        .unwrap();
    assert_eq!(landed.state, SlotState::Idle);
    assert_eq!(jj_rev(&r, "trunk"), head.0);
}

#[tokio::test]
async fn reset_jj_never_snapshots_interrupted_overlay_staging() {
    if !jj_available() {
        return;
    }
    let (mut f, r) = init("colocate");
    fs::create_dir(r.join("config")).unwrap();
    put(&r, "config/.env", "old overlay");
    f.config
        .pool
        .repos
        .get_mut(&r)
        .unwrap()
        .overlay
        .push(entry("config/.env", OverlayMode::Copy));
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    let p = &g.path;
    let mut slot = pool
        .release(g.slot_id.clone(), g.lease_id, WriterStatus::Unverified)
        .await
        .unwrap();
    // Interrupted install: the old private copy still matches its manifest,
    // but a sibling staging entry contains the new ignored source bytes.
    put(&r, "config/.env", "new overlay bytes");
    let blob = cmd(&r, "git hash-object --no-filters config/.env");
    let op = jj::live(p).await.unwrap();
    let stage = p
        .join("config")
        .join(format!(".cant-{}", uuid::Uuid::new_v4()));
    for directory in [false, true] {
        if directory {
            fs::remove_file(&stage).unwrap();
            fs::create_dir(&stage).unwrap();
            put(&stage, "data", "new overlay bytes");
        } else {
            fs::write(&stage, "new overlay bytes").unwrap();
        }
        assert_eq!(
            pool.reset(g.slot_id.clone(), slot.version, true).await,
            Err(PoolError::Unsafe)
        );
        assert_eq!(jj::live(p).await.unwrap(), op);
        assert_eq!(get(p, "config/.env"), "old overlay");
        assert_eq!(
            vcs::run(&r, Vcs::Git, &["cat-file", "-e", &blob])
                .await
                .unwrap()
                .code,
            1
        );
        slot = pool.snapshot().repos[0].slots[0].clone();
        assert!(matches!(
            slot.state,
            SlotState::Dirty {
                reason: DirtyReason::Incomplete,
                ..
            }
        ));
    }
}

#[tokio::test]
async fn reset_mutation_cannot_follow_replacement_after_reservation() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("slot-1");
    let held = overlay::Reservation::acquire(&path, None).unwrap();
    put(&path, "sentinel", "original");
    let mut child = tokio::process::Command::new("/bin/cat");
    child.arg("sentinel");
    held.pin_cwd(&path, &mut child).unwrap();
    fs::rename(&path, tmp.path().join("moved")).unwrap();
    fs::create_dir(&path).unwrap();
    cmd(&path, "git init -b trunk");
    put(&path, "sentinel", "replacement");
    // An already-configured child uses the held fd even after the final
    // identity check. A newly requested mutation refuses the changed name.
    let out = child.output().await.unwrap();
    assert!(out.status.success());
    assert_eq!(out.stdout, b"original");
    assert_eq!(
        held.run(&path, Vcs::Git, &["clean", "-f", "--", "sentinel"])
            .await,
        Err(PoolError::Unsafe)
    );
    assert_eq!(get(&path, "sentinel"), "replacement");
}

#[tokio::test]
async fn reset_git_retracks_cached_deletion_and_cleans_only_untracked() {
    let (f, _) = init("git");
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    let p = &g.path;
    sentinel(p);
    cmd(p, "git rm --cached base");
    put(p, "base", "local");
    put(p, "extra", "untracked");
    let dirty = release(&pool, &g).await.unwrap();
    let idle = pool.reset(g.slot_id, dirty.version, true).await.unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert_eq!(cmd(p, "git ls-files base"), "base");
    assert_eq!(get(p, "base"), "original\n");
    assert!(!p.join("extra").exists());
    assert_eq!(get(p, "target/warm"), "kept");
}

#[tokio::test]
async fn reset_git_quarantine_restores_detached_base_and_preserves_cache() {
    let (mut f, r) = init("git");
    put(&r, ".env", "before");
    f.config
        .pool
        .repos
        .get_mut(&r)
        .unwrap()
        .overlay
        .push(entry(".env", OverlayMode::Copy));
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    let p = &g.path;
    sentinel(p);
    put(p, "base", "staged");
    cmd(p, "git add base");
    put(p, "extra", "untracked");
    let dirty = pool
        .release(
            g.slot_id.clone(),
            g.lease_id.clone(),
            WriterStatus::Unverified,
        )
        .await
        .unwrap();
    assert!(matches!(
        dirty.state,
        SlotState::Dirty {
            reason: DirtyReason::WriterUnverified,
            ..
        }
    ));
    put(&r, "base", "upstream");
    cmd(&r, "git commit -am advance");
    put(&r, ".env", "after");
    let tip = cmd(&r, "git rev-parse trunk");
    let mut watch = pool.subscribe();
    let idle = pool
        .reset(g.slot_id.clone(), dirty.version, true)
        .await
        .unwrap();
    watch.changed().await.unwrap();
    assert_eq!(watch.borrow().repos[0].slots[0], idle);
    assert_eq!(idle.state, SlotState::Idle);
    assert_eq!(idle.head_rev, Some(Revision(tip)));
    assert_eq!(idle.head_rev, idle.base_rev);
    assert_eq!(get(p, "target/warm"), "kept");
    assert_eq!(get(p, "base"), "upstream");
    assert_eq!(get(p, ".env"), "after");
    assert!(!p.join("extra").exists());
    assert_eq!(cmd(p, "git rev-parse --abbrev-ref HEAD"), "HEAD");
    pool.shutdown().await.unwrap();
    let pool = start(&f).await;
    assert_eq!(grant(&pool).await.unwrap().slot_id, g.slot_id);
}

#[tokio::test]
async fn reset_git_reflog_drift_clears_only_the_slot_pin() {
    let (f, r) = init("git");
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    put(&g.path, "base", "work");
    cmd(&g.path, "git commit -am local");
    let head = ready(&release(&pool, &g).await.unwrap());
    let pin = format!("refs/cant/pool/{}", g.slot_id.0);
    assert_eq!(cmd(&r, &format!("git rev-parse {pin}")), head.0);
    cmd(&g.path, "git checkout --detach trunk");
    let dirty = pool.refresh(g.slot_id.clone()).await.unwrap();
    assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
    let idle = pool.reset(g.slot_id, dirty.version, true).await.unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert!(cmd(&r, &format!("git for-each-ref {pin}")).is_empty());
    assert_eq!(cmd(&r, "git rev-parse trunk"), g.base_rev.0);
}

#[tokio::test]
async fn reset_and_discard_refuse_symlinked_slot_without_touching_checkout() {
    let (f, _) = init("git");
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    put(&g.path, "base", "keep");
    let dirty = release(&pool, &g).await.unwrap();
    let moved = f.dir.path().join("moved");
    fs::rename(&g.path, &moved).unwrap();
    symlink(&moved, &g.path).unwrap();
    assert_eq!(
        pool.reset(g.slot_id.clone(), dirty.version, true).await,
        Err(PoolError::Unsafe)
    );
    assert_eq!(pool.snapshot().repos[0].slots[0], dirty);
    assert_eq!(
        pool.discard(fence(&g, dirty.version), true).await,
        Err(PoolError::RecoveryRequired)
    );
    assert_eq!(get(&moved, "base"), "keep");
}

#[tokio::test]
async fn git_warm_reuse_dirty_discard_and_ff() {
    let (f, r) = init("git");
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    let p = &g.path;
    sentinel(p);
    put(p, "base", "edit");
    cmd(p, "git add base");
    put(p, "extra", "new");
    let dirty = release(&pool, &g).await.unwrap();
    assert!(matches!(
        dirty.state,
        SlotState::Dirty {
            reason: DirtyReason::Edits,
            ..
        }
    ));
    assert_eq!(
        pool.discard(fence(&g, dirty.version), false).await,
        Err(PoolError::InvalidRequest)
    );
    put(p, "extra", "changed");
    assert_eq!(
        pool.discard(fence(&g, dirty.version), true).await,
        Err(PoolError::Changed)
    );
    let version = pool.snapshot().repos[0].slots[0].version;
    assert_eq!(
        pool.discard(fence(&g, version), true).await.unwrap().state,
        SlotState::Idle
    );
    assert!(!p.join("extra").exists());
    assert_eq!(get(p, "base"), "original\n");
    let g = grant(&pool).await.unwrap();
    assert_eq!(p, &g.path);
    put(p, "base", "landed");
    cmd(p, "git commit -am update");
    let s = release(&pool, &g).await.unwrap();
    let head = ready(&s);
    assert_eq!(s.head_subject.as_deref(), Some("update"));
    assert_eq!(s.head_label.as_deref(), Some(&head.0[..8]));
    put(&r, "dirty", "keep");
    assert_eq!(
        pool.land(fence(&g, s.version), head.clone()).await,
        Err(PoolError::Changed)
    );
    assert_eq!(get(&r, "dirty"), "keep");
    fs::remove_file(r.join("dirty")).unwrap();
    let version = pool.snapshot().repos[0].slots[0].version;
    let idle = pool.land(fence(&g, version), head).await.unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert_eq!(idle.head_subject, None);
    assert_eq!(idle.head_label, s.head_label);
    assert_eq!(get(&r, "base"), "landed");
    assert_eq!(get(p, "target/warm"), "kept");
}
#[tokio::test]
async fn git_replay_and_conflict() {
    if !Command::new("git")
        .args(["replay", "-h"])
        .output()
        .is_ok_and(|o| String::from_utf8_lossy(&o.stdout).contains("--ref-action"))
    {
        return;
    }
    for conflict in [false, true] {
        let (f, r) = init("git");
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let p = &g.path;
        sentinel(p);
        put(p, "base", "local\n");
        cmd(p, "git commit -am local");
        put(&r, if conflict { "base" } else { "upstream" }, "upstream\n");
        cmd(&r, "git add .");
        cmd(&r, "git commit -m remote");
        let t = cmd(&r, "git rev-parse trunk");
        let s = release(&pool, &g).await.unwrap();
        let h = ready(&s);
        let result = pool.land(fence(&g, s.version), h.clone()).await;
        if conflict {
            assert_eq!(result, Err(PoolError::Conflict));
            assert_eq!(cmd(&r, "git rev-parse trunk"), t);
            assert_eq!(cmd(p, "git rev-parse HEAD"), h.0);
            assert_eq!(get(p, "base"), "local\n");
            assert!(cmd(p, "git status --porcelain").is_empty());
            assert_eq!(ready(&pool.snapshot().repos[0].slots[0]), h);
        } else {
            assert_eq!(result.unwrap().state, SlotState::Idle);
            assert_eq!(get(&r, "base"), "local\n");
            assert_eq!(get(p, "upstream"), "upstream\n");
            let operator = author::operator(Vcs::Git).await;
            assert_eq!(cmd(p, "git log -1 --format=%ae"), "demo@example.com");
            assert!(
                cmd(p, "git log -1 --format=%cn%x00%ce")
                    == format!("{}\0{}", operator.name, operator.email)
            );
        }
        assert_eq!(get(p, "target/warm"), "kept");
    }
}

#[tokio::test]
async fn jj_pool_scratch_author_survives_peer_commit() {
    // Isolate both HOME and the daemon's cached identity from parallel tests.
    let Ok(expected) = std::env::var("CANT_TEST_SCRATCH_AUTHOR") else {
        if !jj_available() {
            return;
        }
        for (git, jj, expected) in [
            (false, false, "Cant <pool@example.com>"),
            (true, false, "Git Operator <git@example.com>"),
            (true, true, "JJ Operator <jj@example.com>"),
        ] {
            let home = tempfile::tempdir().unwrap();
            let p = home.path();
            if git {
                put(
                    p,
                    "dotfile",
                    "[user]\nname = Git Operator\nemail = git@example.com\n[include]\npath = ignored\n",
                );
                symlink("dotfile", p.join(".gitconfig")).unwrap();
                put(
                    p,
                    "ignored",
                    "[user]\nname = Wrong\nemail = wrong@example.com\n",
                );
            }
            if jj {
                fs::create_dir_all(p.join(".config/jj")).unwrap();
                put(
                    p,
                    ".config/jj/config.toml",
                    "[user]\nname = 'JJ Operator'\nemail = 'jj@example.com'\n",
                );
            }
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", std::thread::current().name().unwrap()])
                .env_clear()
                .env("PATH", std::env::var_os("PATH").unwrap())
                .env("HOME", p)
                .env("CANT_TEST_SCRATCH_AUTHOR", expected)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return;
    };
    let (f, _) = init("no-colocate");
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    let p = &g.path;
    assert_eq!(cmd(p, "jj log -G -r @ -T author"), expected);
    put(p, "base", "local\n");
    cmd(p, "jj commit -m local"); // peer has a different JJ_USER/JJ_EMAIL
    assert_eq!(cmd(p, "jj log -G -r @- -T author"), expected);
    let s = release(&pool, &g).await.unwrap();
    pool.land(fence(&g, s.version), ready(&s)).await.unwrap();
    assert_eq!(
        cmd(p, "jj log -G -r @ -T author"),
        "Demo <demo@example.com>"
    );
    let next = grant(&pool).await.unwrap();
    assert_eq!(&next.path, p);
    assert_eq!(cmd(p, "jj log -G -r @ -T author"), expected);
    assert_eq!(cmd(p, "jj log -G -r @- -T author"), expected);

    // A matching clean scratch needs no further replacement.
    let scratch = cmd(p, "jj log -G -r @ -T commit_id");
    release(&pool, &next).await.unwrap();
    let again = grant(&pool).await.unwrap();
    assert_eq!(cmd(&again.path, "jj log -G -r @ -T commit_id"), scratch);
}

#[tokio::test]
async fn jj_dirty_scratch_discard_reuse() {
    if !jj_available() {
        return;
    }
    for kind in ["colocate", "no-colocate"] {
        let (f, r) = init(kind);
        put(&r, "base", "primary dirty\n");
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let p = &g.path;
        sentinel(p);
        assert_eq!(get(p, "base"), "original\n");
        assert_eq!(get(&r, "base"), "primary dirty\n");
        let change = |rev: &str| {
            let id = cmd(
                p,
                &format!("jj --ignore-working-copy log -G -r {rev} -T change_id"),
            );
            id[..8].to_owned()
        };
        let idle = release(&pool, &g).await.unwrap();
        assert_eq!(idle.state, SlotState::Idle);
        assert_eq!(idle.head_subject, None);
        assert_eq!(idle.head_label, Some(change("@-")));
        for edit in ["describe", "edit", "both"] {
            let g = grant(&pool).await.unwrap();
            assert_eq!(&g.path, p);
            if edit == "both" {
                put(p, "committed", "commit");
                cmd(p, "jj commit -m local");
            }
            if edit == "describe" {
                cmd(p, "jj describe -m work -m details");
            } else {
                put(p, "base", "dirty");
            }
            let s = release(&pool, &g).await.unwrap();
            assert!(
                matches!(
                    s.state,
                    SlotState::Dirty {
                        reason: DirtyReason::Edits,
                        ..
                    }
                ),
                "{:?}",
                s.state
            );
            assert_eq!(s.ahead, Some(u32::from(edit == "both")));
            let (subject, rev) = match edit {
                "describe" => (Some("work"), "@"),
                "both" => (Some("local"), "@-"),
                _ => (None, "@-"),
            };
            assert_eq!(s.head_subject.as_deref(), subject);
            assert_eq!(s.head_label, Some(change(rev)));
            assert_eq!(
                pool.discard(fence(&g, s.version), true)
                    .await
                    .unwrap()
                    .state,
                SlotState::Idle
            );
            assert_eq!(get(p, "target/warm"), "kept");
            assert_eq!(get(&r, "base"), "primary dirty\n");
        }
    }
}
#[tokio::test]
async fn jj_staged_rebase_preserves_primary() {
    if !jj_available() {
        return;
    }
    for kind in ["colocate", "no-colocate"] {
        for conflict in [false, true] {
            let (f, r) = init(kind);
            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            let p = &g.path;
            sentinel(p);
            put(p, "base", "local\n");
            cmd(p, "jj commit -m local");
            put(&r, if conflict { "base" } else { "remote" }, "upstream\n");
            cmd(&r, "jj commit -m remote");
            cmd(&r, "jj bookmark move trunk --to @-");
            let rev = |path: &Path, set: &str| {
                cmd(
                    path,
                    &format!("jj --ignore-working-copy log -G -r {set} -T commit_id"),
                )
            };
            let t = rev(&r, "trunk");
            let primary = rev(&r, "@");
            put(&r, "unrelated", "dirty");
            let s = release(&pool, &g).await.unwrap();
            let h = ready(&s);
            let op = jj::live(p).await.unwrap();
            let result = pool.land(fence(&g, s.version), h.clone()).await;
            if conflict {
                assert_eq!(result, Err(PoolError::Conflict));
                assert_eq!(jj::live(p).await.unwrap(), op);
                assert_eq!(rev(p, "trunk"), t);
                assert_eq!(rev(p, "@-"), h.0);
                assert_eq!(ready(&pool.snapshot().repos[0].slots[0]), h);
            } else {
                assert_eq!(result.unwrap().state, SlotState::Idle);
                let c = rev(p, "trunk");
                assert_ne!(c, t);
                assert_eq!(rev(p, "@-"), c);
                assert_eq!(rev(p, "@--"), t);
                assert_eq!(get(p, "remote"), "upstream\n");
                if kind == "colocate" {
                    assert_eq!(cmd(&r, "git rev-parse trunk"), c);
                }
            }
            assert_eq!(rev(&r, "@"), primary);
            assert_eq!(get(&r, "unrelated"), "dirty");
            assert_eq!(get(p, "base"), "local\n");
            assert_eq!(get(p, "target/warm"), "kept");
        }
    }
}

fn entry(path: &str, mode: OverlayMode) -> OverlayEntry {
    OverlayEntry {
        path: path.into(),
        mode,
    }
}
#[tokio::test]
async fn managed_copy_link_sibling_and_drift() {
    for kind in ["git", "no-colocate"] {
        if kind != "git" && !jj_available() {
            continue;
        }
        let (mut f, r) = init(kind);
        let sibling = f.dir.path().join("support");
        fs::create_dir(&sibling).unwrap();
        cmd(&sibling, "git init -b trunk");
        let repo = f.config.pool.repos.get_mut(&r).unwrap();
        repo.siblings.insert("support".into(), sibling.clone());
        repo.overlay = vec![
            entry(".env", OverlayMode::Copy),
            entry("local", OverlayMode::Symlink),
        ];
        put(&r, ".env", "sample");
        fs::create_dir(r.join("local")).unwrap();
        put(&r, "local/data", "shared");
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let p = &g.path;
        assert_eq!(
            fs::read_link(p.parent().unwrap().join("support")).unwrap(),
            sibling
        );
        assert_eq!(get(p, ".env"), "sample");
        assert_eq!(
            fs::metadata(p.join(".env")).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(fs::read_link(p.join("local")).unwrap(), r.join("local"));
        assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
        put(&r, ".env", "refresh");
        let g = grant(&pool).await.unwrap();
        assert_eq!(get(p, ".env"), "refresh");
        put(p, ".env", "changed");
        assert_eq!(release(&pool, &g).await, Err(PoolError::Changed));
        assert!(matches!(
            pool.snapshot().repos[0].slots[0].state,
            SlotState::Dirty { .. }
        ));
        assert_eq!(get(p, ".env"), "changed");
        assert_eq!(get(&r, ".env"), "refresh");
    }
}
#[tokio::test]
async fn unsafe_overlays_and_configuration_fail_before_reservation() {
    for path in ["../other", "base", "local/escape", ".env"] {
        let (mut f, r) = init("git");
        f.config
            .pool
            .repos
            .get_mut(&r)
            .unwrap()
            .overlay
            .push(entry(path, OverlayMode::Copy));
        if path.starts_with("../") {
            assert!(f.config.pool_settings().is_err());
            continue;
        }
        if path == "local/escape" {
            symlink(f.dir.path(), r.join("local")).unwrap();
            put(f.dir.path(), "escape", "untouched");
        }
        if path == ".env" {
            fs::hard_link(r.join("base"), r.join(".env")).unwrap();
        }
        let pool = start(&f).await;
        assert_eq!(grant(&pool).await, Err(PoolError::Unsafe));
        assert!(pool.snapshot().repos[0].slots.is_empty());
    }
    let (f, r) = init("git");
    let logs = r.join(".git/logs/refs/heads");
    fs::rename(&logs, f.dir.path().join("redirect")).unwrap();
    symlink(f.dir.path().join("redirect"), logs).unwrap();
    let pool = start(&f).await;
    assert_eq!(grant(&pool).await, Err(PoolError::Unsafe));
    assert!(pool.snapshot().repos[0].slots.is_empty());
    let (_f, r) = init("git");
    cmd(&r, "git config filter.example.clean false");
    assert_eq!(VcsBackend.identify(&r).await, Err(PoolError::Unsafe));
}
#[tokio::test]
async fn git_ignored_artifacts_and_attached_head_are_not_reusable() {
    for attached in [false, true] {
        let (f, _) = init("git");
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        if attached {
            cmd(&g.path, "git switch -c other");
        } else {
            put(&g.path, "unknown.tmp", "keep");
        }
        assert_eq!(release(&pool, &g).await, Err(PoolError::Changed));
        assert!(matches!(
            pool.snapshot().repos[0].slots[0].state,
            SlotState::Dirty { .. }
        ));
    }
}
#[test]
fn slot_wrapper_is_a_delta_and_respects_empty_overrides() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sccache");
    let base = BTreeMap::from([("PATH".into(), format!(".:{}", dir.path().display()))]);
    if std::env::var_os("RUSTC_WRAPPER").is_some() {
        assert_eq!(
            slot_sccache(SccacheMode::Auto, &[&base]).0,
            SccacheStatus::Off
        );
        return;
    }
    assert_eq!(
        slot_sccache(SccacheMode::Auto, &[&base]).0,
        SccacheStatus::Unavailable
    );
    fs::write(&path, "").unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(
        slot_sccache(SccacheMode::Auto, &[&base]),
        (
            SccacheStatus::Active,
            BTreeMap::from([("RUSTC_WRAPPER".into(), path.display().to_string())])
        )
    );
    assert_eq!(
        slot_sccache(SccacheMode::Off, &[&base]),
        (SccacheStatus::Off, BTreeMap::new())
    );
    for value in ["", "custom"] {
        let overrides = BTreeMap::from([("RUSTC_WRAPPER".into(), value.into())]);
        assert_eq!(
            slot_sccache(SccacheMode::Auto, &[&base, &overrides]),
            (SccacheStatus::Off, BTreeMap::new())
        );
    }
}

#[tokio::test]
async fn unchecked_git_cas_pin_and_reflog_drift() {
    let (f, r) = init("git");
    cmd(&r, "git switch -c primary");
    put(&r, "base", "dirty primary");
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    put(&g.path, "base", "local");
    cmd(&g.path, "git commit -am update");
    let s = release(&pool, &g).await.unwrap();
    let h = ready(&s);
    let pin = format!("refs/cant/pool/{}", g.slot_id.0);
    assert_eq!(cmd(&r, &format!("git rev-parse {pin}")), h.0);
    assert_eq!(
        pool.land(fence(&g, s.version), h.clone())
            .await
            .unwrap()
            .state,
        SlotState::Idle
    );
    assert_eq!(cmd(&r, "git rev-parse trunk"), h.0);
    assert_eq!(get(&r, "base"), "dirty primary");
    assert!(cmd(&r, "git for-each-ref refs/cant").is_empty());
    let g = grant(&pool).await.unwrap();
    put(&g.path, "base", "lost tip");
    cmd(&g.path, "git commit -am side");
    cmd(&g.path, "git reset --hard HEAD^");
    assert_eq!(release(&pool, &g).await, Err(PoolError::Changed));
    let dirty = &pool.snapshot().repos[0].slots[0];
    assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
    put(&g.path, "late", "not reviewed");
    assert_eq!(
        pool.discard(fence(&g, dirty.version), true).await,
        Err(PoolError::Changed)
    );
    assert_eq!(get(&g.path, "late"), "not reviewed");
    let reviewed = pool.refresh(g.slot_id.clone()).await.unwrap();
    let idle = pool
        .discard(fence(&g, reviewed.version), true)
        .await
        .unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert!(!g.path.join("late").exists());
    assert_eq!(get(&r, "base"), "dirty primary");
}

#[tokio::test]
async fn jj_two_workspaces_ff_reuse_and_shared_stack_refusal() {
    if !jj_available() {
        return;
    }
    let (f, r) = init("no-colocate");
    let pool = start(&f).await;
    let a = grant(&pool).await.unwrap();
    let b = grant(&pool).await.unwrap();
    assert_ne!(a.path, b.path);
    sentinel(&a.path);
    assert_eq!(release(&pool, &a).await.unwrap().state, SlotState::Idle);
    put(&b.path, "new", "land");
    cmd(&b.path, "jj commit -m update");
    let s = release(&pool, &b).await.unwrap();
    let h = ready(&s);
    assert_eq!(
        pool.land(fence(&b, s.version), h.clone())
            .await
            .unwrap()
            .state,
        SlotState::Idle
    );
    assert_eq!(
        cmd(&r, "jj --ignore-working-copy log -G -r trunk -T commit_id"),
        h.0
    );
    let again = grant(&pool).await.unwrap();
    assert_eq!(again.path, a.path);
    assert_eq!(get(&a.path, "target/warm"), "kept");
    assert_eq!(get(&a.path, "new"), "land");
    put(&a.path, "new", "pending");
    cmd(&a.path, "jj commit -m pending");
    cmd(&a.path, "jj bookmark create shared -r @-");
    assert_eq!(release(&pool, &again).await, Err(PoolError::Changed));
    assert!(matches!(
        pool.snapshot().repos[0].slots[0].state,
        SlotState::Dirty { .. }
    ));
    cmd(&a.path, "jj bookmark delete shared");
    let reviewed = pool.refresh(again.slot_id.clone()).await.unwrap();
    assert_eq!(ready(&reviewed).0, jj_rev(&a.path, "@-"));
    assert_eq!(
        pool.discard(fence(&again, reviewed.version), true)
            .await
            .unwrap()
            .state,
        SlotState::Idle
    );
}

#[tokio::test]
async fn jj_never_snapshots_overlay_after_ignore_rule_removed() {
    if !jj_available() {
        return;
    }
    let (mut f, r) = init("no-colocate");
    put(&r, ".env", "sample");
    f.config
        .pool
        .repos
        .get_mut(&r)
        .unwrap()
        .overlay
        .push(entry(".env", OverlayMode::Copy));
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    let op = jj::live(&g.path).await.unwrap();
    put(&g.path, ".gitignore", "");
    assert_eq!(release(&pool, &g).await, Err(PoolError::Changed));
    assert_eq!(jj::live(&g.path).await.unwrap(), op);
    let version = pool.snapshot().repos[0].slots[0].version;
    assert_eq!(
        pool.reset(g.slot_id, version, true).await,
        Err(PoolError::Unsafe)
    );
    assert_eq!(jj::live(&g.path).await.unwrap(), op);
    assert_eq!(get(&g.path, ".env"), "sample");
}

#[tokio::test]
async fn git_hooks_disabled_and_sibling_swap_invalidates_registration() {
    let (mut f, r) = init("git");
    let hook = r.join(".git/hooks/post-checkout");
    fs::write(&hook, "#!/bin/sh\ntouch hook-ran\n").unwrap();
    fs::set_permissions(&hook, fs::Permissions::from_mode(0o700)).unwrap();
    let other = f.dir.path().join("other");
    fs::create_dir(&other).unwrap();
    cmd(&other, "git init -b trunk");
    f.config
        .pool
        .repos
        .get_mut(&r)
        .unwrap()
        .siblings
        .insert("other".into(), other);
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    assert!(!g.path.join("hook-ran").exists());
    let alias = g.path.parent().unwrap().join("other");
    fs::remove_file(&alias).unwrap();
    symlink(&r, &alias).unwrap();
    assert_eq!(
        pool.renew(g.slot_id, g.lease_id, 60000).await,
        Err(PoolError::RecoveryRequired)
    );
    assert_eq!(fs::read_link(alias).unwrap(), r);
}

#[tokio::test]
async fn jj_refuses_shared_scratch_before_rewriting_peer() {
    if !jj_available() {
        return;
    }
    let (f, _) = init("no-colocate");
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    let p = &g.path;
    let peer = f.dir.path().join("peer");
    cmd(
        p,
        &format!(
            "jj workspace add --no-colocate --name peer -r @ {}",
            peer.display()
        ),
    );
    cmd(&peer, "jj bookmark create peer-tip -r @");
    let tip = || {
        cmd(
            &peer,
            "jj --ignore-working-copy log -G -r peer-tip -T commit_id",
        )
    };
    let old = tip();
    let op = jj::live(p).await.unwrap();
    put(p, "base", "unsnapshotted");
    assert_eq!(release(&pool, &g).await, Err(PoolError::Changed));
    assert_eq!(jj::live(p).await.unwrap(), op);
    assert_eq!(tip(), old);
    let version = pool.snapshot().repos[0].slots[0].version;
    assert_eq!(
        pool.reset(g.slot_id, version, true).await,
        Err(PoolError::Unsafe)
    );
    assert_eq!(jj::live(p).await.unwrap(), op);
    assert_eq!(tip(), old);
    assert_eq!(
        cmd(&peer, "jj --ignore-working-copy log -G -r @ -T commit_id"),
        old
    );
    assert_eq!(get(&peer, "base"), "original\n");
}

#[tokio::test]
async fn jj_ignore_language_and_previously_tracked_files_cannot_leak_overlay_blobs() {
    if !jj_available() {
        return;
    }
    for tracked in [false, true] {
        let (mut f, r) = init("colocate");
        put(&r, ".env", "managed sample");
        f.config
            .pool
            .repos
            .get_mut(&r)
            .unwrap()
            .overlay
            .push(entry(".env", OverlayMode::Copy));
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let p = &g.path;
        if tracked {
            put(p, ".gitignore", "");
            put(p, ".env", "formerly public");
            cmd(p, "jj util snapshot");
            put(p, ".gitignore", "/.env\n");
            put(p, ".env", "managed sample");
        } else {
            put(p, ".gitignore", "/.{env,local}\n");
        }
        let blob = cmd(&r, "git hash-object --no-filters .env");
        let op = jj::live(p).await.unwrap();
        assert_eq!(release(&pool, &g).await, Err(PoolError::Changed));
        assert_eq!(jj::live(p).await.unwrap(), op);
        assert_ne!(
            vcs::run(&r, Vcs::Git, &["cat-file", "-e", &blob])
                .await
                .unwrap()
                .code,
            0
        );
    }
}

#[tokio::test]
async fn jj_preserved_stat_edit_is_never_clean_even_with_commits() {
    if !jj_available() {
        return;
    }
    for commit in [false, true] {
        let (f, _) = init("no-colocate");
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let p = &g.path;
        let file = fs::File::open(p.join("base")).unwrap();
        let stamp = std::time::UNIX_EPOCH + Duration::from_secs(60);
        file.set_modified(stamp).unwrap();
        if commit {
            put(p, "committed", "first");
            cmd(p, "jj commit -m first");
        } else {
            cmd(p, "jj util snapshot");
        }
        put(p, "base", "modified\n");
        file.set_modified(stamp).unwrap();
        cmd(p, "jj util snapshot");
        assert_eq!(
            cmd(p, "jj --ignore-working-copy log -G -r @ -T empty"),
            "true"
        );
        assert_eq!(release(&pool, &g).await, Err(PoolError::Changed));
        assert!(matches!(
            pool.snapshot().repos[0].slots[0].state,
            SlotState::Dirty { .. }
        ));
        assert_eq!(get(p, "base"), "modified\n");
    }
}

fn jj_rev(p: &Path, rev: &str) -> String {
    cmd(
        p,
        &format!("jj --ignore-working-copy log -G -r {rev} -T commit_id"),
    )
}

#[tokio::test]
async fn jj_private_rewrites_keep_review_fences_and_land() {
    if !jj_available() {
        return;
    }
    let (f, r) = init("no-colocate");
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    let p = &g.path;
    put(p, "first", "local");
    cmd(p, "jj commit -m first");
    put(p, "second", "to-split");
    cmd(p, "jj squash");
    cmd(
        p,
        "jj --config=user.name=Other metaedit --update-author -r @-",
    );
    let first = release(&pool, &g).await.unwrap();
    let old = ready(&first);
    let cursor = f.record().observed.unwrap().cursor;
    cmd(p, "jj describe -m renamed -r @-");
    cmd(p, "jj split -r @- -m keep first");
    cmd(p, "jj abandon @-");
    cmd(p, "jj abandon @");
    assert_eq!(
        pool.land(fence(&g, first.version), old.clone()).await,
        Err(PoolError::Changed)
    );
    assert_eq!(jj_rev(&r, "trunk"), g.base_rev.0);
    let current = pool.snapshot().repos[0].slots[0].clone();
    let head = ready(&current);
    assert_ne!(old, head);
    assert_ne!(current.version, first.version);
    assert_ne!(cursor, f.record().observed.unwrap().cursor);
    assert_eq!(
        pool.discard(fence(&g, first.version), true).await,
        Err(PoolError::Changed)
    );
    assert_eq!(
        pool.land(fence(&g, current.version), head.clone())
            .await
            .unwrap()
            .state,
        SlotState::Idle
    );
    assert_eq!(jj_rev(&r, "trunk"), head.0);
    assert_eq!(get(p, "first"), "local");
    assert!(!p.join("second").exists());
}

#[tokio::test]
async fn jj_partial_squash_resolves_hidden_same_operation_predecessors() {
    if !jj_available() {
        return;
    }
    let (f, r) = init("no-colocate");
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    let p = &g.path;
    put(p, "first", "local");
    cmd(p, "jj commit -m first");
    put(p, "x", "squashed");
    put(p, "y", "remaining");
    cmd(p, "jj squash x");
    cmd(p, "jj commit -m remaining");
    let s = release(&pool, &g).await.unwrap();
    let SlotState::ReadyToLand {
        head_rev,
        commit_count: 2,
        ..
    } = s.state
    else {
        panic!("not ready: {:?}", s.state);
    };
    assert_eq!(
        pool.land(fence(&g, s.version), head_rev.clone())
            .await
            .unwrap()
            .state,
        SlotState::Idle
    );
    assert_eq!(jj_rev(&r, "trunk"), head_rev.0);
    assert_eq!(cmd(&r, "jj file show -r trunk- x"), "squashed");
    assert_eq!(cmd(&r, "jj file show -r trunk y"), "remaining");
}

#[tokio::test]
async fn jj_rejects_foreign_commits_side_tips_and_shared_rewrites_before_snapshot() {
    if !jj_available() {
        return;
    }
    for case in [
        "foreign",
        "side",
        "off-stack-rewrite",
        "other-workspace",
        "protected",
        "foreign-squash",
    ] {
        let (f, r) = init("no-colocate");
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let p = &g.path;
        put(&r, "outside", "foreign");
        cmd(&r, "jj commit -m outside");
        let outside = jj_rev(&r, "@-");
        cmd(&r, "jj new trunk"); // unbookmarked, no other working copy
        if case == "foreign" {
            cmd(p, &format!("jj new {outside}"));
        } else {
            put(p, "first", "local");
            cmd(p, "jj commit -m first");
            match case {
                "side" => {
                    cmd(p, "jj new trunk");
                }
                "off-stack-rewrite" => {
                    cmd(p, "jj rebase -r @- -o root()");
                }
                "other-workspace" => {
                    cmd(
                        &r,
                        &format!("jj describe -m outside -r {}", jj_rev(p, "@-")),
                    );
                }
                "protected" => {
                    cmd(p, "jj bookmark create shared -r @-");
                    cmd(p, "jj describe -m rewritten -r @-");
                    cmd(p, "jj bookmark delete shared");
                }
                "foreign-squash" => {
                    cmd(p, &format!("jj squash -m mixed --from {outside} --into @-"));
                }
                _ => unreachable!(),
            }
        }
        let before = jj::live(p).await.unwrap();
        put(p, "unsnapped", "keep");
        assert_eq!(release(&pool, &g).await, Err(PoolError::Changed), "{case}");
        let slot = &pool.snapshot().repos[0].slots[0];
        assert_eq!(dirty_reason(&slot.state), DirtyReason::Unsafe);
        assert_eq!(
            pool.discard(fence(&g, slot.version), true).await,
            Err(PoolError::RecoveryRequired)
        );
        assert_eq!(
            pool.refresh(g.slot_id.clone()).await.unwrap().state,
            slot.state
        );
        assert_eq!(jj::live(p).await.unwrap(), before);
        assert_eq!(jj_rev(&r, "trunk"), g.base_rev.0);
        assert_eq!(get(p, "unsnapped"), "keep");
    }
}

#[tokio::test]
async fn jj_idle_destination_rewrite_then_advance_recovers_on_refresh_boot_and_reuse() {
    if !jj_available() {
        return;
    }
    for route in ["refresh", "boot", "acquire"] {
        let (f, r) = init("no-colocate");
        let mut pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let p = &g.path;
        sentinel(p);
        if route == "boot" {
            put(p, "first", "local");
            cmd(p, "jj commit -m first");
            let s = release(&pool, &g).await.unwrap();
            pool.land(fence(&g, s.version), ready(&s)).await.unwrap();
        } else {
            assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
        }
        let before = jj_rev(p, "@-");
        cmd(
            &r,
            "jj --config=user.name=Other metaedit --update-author -r trunk",
        );
        let rewritten = jj_rev(&r, "trunk");
        assert_ne!(before, rewritten);
        assert_eq!(jj_rev(p, "@-"), rewritten);
        cmd(&r, "jj new trunk");
        put(&r, "upstream", "next");
        cmd(&r, "jj commit -m next");
        cmd(&r, "jj bookmark move trunk --to @-");
        let tip = jj_rev(&r, "trunk");
        assert_ne!(tip, rewritten);
        if route == "boot" {
            pool.shutdown().await.unwrap();
            pool = start(&f).await;
        } else if route == "refresh" {
            // Dirty bytes must block before a snapshot, even on the stale path.
            put(p, "base", "modified\n");
            let op = jj::live(p).await.unwrap();
            let slot = pool.refresh(g.slot_id.clone()).await.unwrap();
            assert_eq!(jj::live(p).await.unwrap(), op);
            assert_eq!(get(p, "base"), "modified\n");
            assert_eq!(dirty_reason(&slot.state), DirtyReason::Unsafe);
            assert_eq!(
                pool.discard(fence(&g, slot.version), true).await,
                Err(PoolError::RecoveryRequired)
            );
            put(p, "base", "original\n");
            pool.refresh(g.slot_id.clone()).await.unwrap();
        }
        if route != "acquire" {
            let slot = &pool.snapshot().repos[0].slots[0];
            assert_eq!(slot.state, SlotState::Idle);
            assert_eq!(slot.head_rev.as_ref().unwrap().0, rewritten);
            assert_eq!(f.record().anchor.unwrap().expected_head.0, rewritten);
            assert_eq!(f.record().observed.unwrap().target.0, tip);
        }
        let next = grant(&pool).await.unwrap();
        assert_eq!(next.path, *p);
        assert_eq!(next.base_rev.0, tip);
        assert_eq!(get(p, "upstream"), "next");
        assert_eq!(get(p, "target/warm"), "kept");
    }
}

#[tokio::test]
async fn jj_idle_recovery_rejects_changed_tree_lineage_or_shared_scratch() {
    if !jj_available() {
        return;
    }
    for case in ["tree", "scratch-parent", "base-parent", "shared"] {
        let (f, r) = init("no-colocate");
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        release(&pool, &g).await.unwrap();
        match case {
            "shared" => {
                cmd(
                    &r,
                    "jj --config=user.name=Other metaedit --update-author -r trunk",
                );
                // Neither bookmark operation changes the scratch ID. The
                // interval must still prove exclusive ownership throughout.
                cmd(
                    &r,
                    &format!("jj bookmark create shared -r {}", jj_rev(&g.path, "@")),
                );
                cmd(&r, "jj bookmark delete shared");
            }
            "scratch-parent" => {
                cmd(&r, "jj new trunk");
                cmd(&r, "jj bookmark move trunk --to @");
                cmd(
                    &r,
                    &format!("jj rebase -r {} -o trunk", jj_rev(&g.path, "@")),
                );
            }
            "base-parent" => {
                cmd(&r, "jj new root() -m unrelated");
                cmd(&r, "jj rebase -s trunk -o @");
            }
            _ => {
                put(&r, "base", "changed\n");
                cmd(&r, "jj squash");
            }
        }
        assert_ne!(jj_rev(&g.path, "@-"), g.base_rev.0);
        let op = jj::live(&r).await.unwrap();
        let dirty = pool.refresh(g.slot_id).await.unwrap();
        assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
        assert_eq!(op, jj::live(&r).await.unwrap());
        assert_eq!(get(&g.path, "base"), "original\n");
    }
}

#[tokio::test]
async fn jj_idle_refresh_rolls_proof_without_changing_local_cursor() {
    if !jj_available() {
        return;
    }
    let (f, r) = init("no-colocate");
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    release(&pool, &g).await.unwrap();
    let initial = f.record().observed.unwrap();
    for name in ["marker1", "marker2"] {
        cmd(&r, &format!("jj bookmark create {name} -r @-"));
        assert_eq!(
            pool.refresh(g.slot_id.clone()).await.unwrap().state,
            SlotState::Idle
        );
        let obs = f.record().observed.unwrap();
        assert!(obs.same_work(&initial));
        assert_ne!(obs.verified_op, initial.verified_op);
        assert_eq!(obs.verified_op, Some(jj::live(&r).await.unwrap()));
    }
}

#[test]
fn exclusive_reservation_rejects_preexisting_directory_and_link_swap() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("slot-1");
    fs::create_dir(&path).unwrap();
    assert!(overlay::Reservation::acquire(&path, None).is_err());
    let other = tmp.path().join("other");
    fs::rename(&path, &other).unwrap();
    let reserved = overlay::Reservation::acquire(&path, None).unwrap();
    fs::rename(&path, tmp.path().join("moved")).unwrap();
    symlink(&other, &path).unwrap();
    assert!(reserved.verify(&path).is_err());
    assert!(overlay::Reservation::acquire(&path, None).is_err());
    assert_eq!(fs::read_dir(other).unwrap().count(), 0);
}

#[tokio::test]
async fn git_ff_refuses_hardlinked_primary_head_log() {
    let (f, r) = init("git");
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    put(&g.path, "base", "candidate");
    cmd(&g.path, "git commit -am advance");
    let s = release(&pool, &g).await.unwrap();
    let other = f.dir.path().join("other");
    fs::hard_link(r.join(".git/logs/HEAD"), &other).unwrap();
    let before = fs::read(&other).unwrap();
    assert!(pool.land(fence(&g, s.version), ready(&s)).await.is_err());
    assert_eq!(fs::read(other).unwrap(), before);
    assert_eq!(get(&r, "base"), "original\n");
    assert_eq!(cmd(&r, "git rev-parse trunk"), g.base_rev.0);
}

#[tokio::test]
async fn git_discard_cannot_restore_rules_that_expose_managed_files() {
    let (mut f, r) = init("git");
    put(&r, ".env", "managed");
    f.config
        .pool
        .repos
        .get_mut(&r)
        .unwrap()
        .overlay
        .push(entry(".env", OverlayMode::Copy));
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    let p = &g.path;
    let ignored = get(p, ".gitignore");
    put(p, ".gitignore", "/target/\n");
    cmd(p, "git commit -am expose");
    put(p, ".gitignore", &ignored);
    put(p, "untracked", "keep");
    let s = release(&pool, &g).await.unwrap();
    assert!(pool.discard(fence(&g, s.version), true).await.is_err());
    assert_eq!(get(p, ".env"), "managed");
    assert_eq!(get(p, ".gitignore"), ignored);
    assert_eq!(get(p, "untracked"), "keep");
}

#[tokio::test]
async fn symlink_overlay_walks_large_assets_without_copying_them() {
    let (mut f, r) = init("git");
    fs::create_dir(r.join("local")).unwrap();
    fs::File::create(r.join("local/asset"))
        .unwrap()
        .set_len(64 << 20)
        .unwrap();
    f.config
        .pool
        .repos
        .get_mut(&r)
        .unwrap()
        .overlay
        .push(entry("local", OverlayMode::Symlink));
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    assert_eq!(
        fs::read_link(g.path.join("local")).unwrap(),
        r.join("local")
    );
    assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
}

// A standalone hook owns the physical worktrees; Cant owns only the leases.
fn external_pool(mode: &str, discard: bool) -> (Fixture, PathBuf, PathBuf) {
    let (mut f, repo) = init("git");
    let dir = f.dir.path();
    let root = dir.join("external trees");
    fs::create_dir(&root).unwrap();
    put(
        dir,
        "hook.sh",
        r#"set -eu
export GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
export GIT_AUTHOR_NAME=Demo GIT_AUTHOR_EMAIL=demo@example.com
export GIT_COMMITTER_NAME=Demo GIT_COMMITTER_EMAIL=demo@example.com
test "$PWD" = "$CANT_POOL_REPO"
test "$CANT_POOL_BASE_REF" = trunk
op=$1
root=$2
mode=$3
path="$root/tree"
echo "$op" >> "$root/log"
case $op in
acquire)
    test "$4" = "$CANT_POOL_BRANCH"
    test "$5" = "$CANT_POOL_BASE_REV"
    test "$6" = "$CANT_POOL_SLOT_ID"
    test -z "${CANT_POOL_SLOT_PATH+x}"
    if test -f "$root/second"; then path="$root/second-tree"; fi
    if test -f "$root/pause"; then
        touch "$root/entered"
        while test -f "$root/pause"; do sleep 0.02; done
    fi
    if test "$mode" = outside; then echo "$PWD"; exit; fi
    if ! test -d "$path"; then
        case $mode in
        branch) git worktree add -b "$4" "$path" "$5" >&2;;
        custom|dirty-branch)
            git worktree add -b work/custom-branch "$path" "$5" >&2
            if test "$mode" = dirty-branch; then echo edited > "$path/base"; fi;;
        unregistered) mkdir "$path";;
        destination) git worktree add --force "$path" trunk >&2;;
        sparse) git worktree add --detach "$path" "$5" >&2
                git -C "$path" sparse-checkout set --cone --sparse-index kept >&2;;
        *) git worktree add --detach "$path" "$5" >&2;;
        esac
    fi
    printf '%s\n' "$path";;
release|discard)
    test "$4" = "$CANT_POOL_SLOT_PATH"
    test "$5" = "$CANT_POOL_BRANCH"
    case $mode in
    custom|dirty-branch) test "$5" = work/custom-branch;;
    esac
    if test -f "$root/pause-return"; then
        touch "$root/returning"
        while test -f "$root/pause-return"; do sleep 0.02; done
    fi
    test ! -f "$root/fail"
    if test "$op" = discard; then
        git worktree remove --force "$4"
        test ! -f "$root/fail-after-removal"
    else
        test -z "$(git -C "$4" status --porcelain)"
    fi;;
esac
"#,
    );
    let argv = |op: &str, args: &[&str]| {
        let mut cmd = vec![
            "sh".into(),
            dir.join("hook.sh").to_str().unwrap().into(),
            op.into(),
            root.to_str().unwrap().into(),
            mode.into(),
        ];
        cmd.extend(args.iter().map(|arg| arg.to_string()));
        cmd
    };
    f.config.pool.repos.get_mut(&repo).unwrap().external_git =
        Some(crate::config::ExternalGitPoolConfig {
            allowed_root: root.clone(),
            acquire_cmd: argv("acquire", &["{branch}", "{baseRev}", "{slotId}"]),
            release_cmd: argv("release", &["{slotPath}", "{branch}"]),
            discard_cmd: discard.then(|| argv("discard", &["{slotPath}", "{branch}"])),
            timeout_secs: 10,
        });
    (f, repo, root)
}

#[tokio::test]
async fn external_git_lands_and_reuses_detached_branch_and_sparse_checkouts() {
    for mode in ["detached", "branch", "sparse"] {
        let (f, repo, root) = external_pool(mode, false);
        if mode == "sparse" {
            fs::create_dir(repo.join("omitted")).unwrap();
            put(&repo, "omitted/file", "omitted");
            cmd(&repo, "git add .");
            cmd(&repo, "git commit -m nested");
        }
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        assert_eq!(g.path, root.join("tree"));
        if mode == "branch" {
            assert!(cmd(&g.path, "git branch --show-current").starts_with("cant/slot-"));
        }
        assert!(!g.path.join("omitted/file").exists());
        put(&g.path, "base", "published");
        cmd(&g.path, "git commit -am change");
        let s = release(&pool, &g).await.unwrap();
        assert_eq!(get(&root, "log"), "acquire\n");
        let idle = pool.land(fence(&g, s.version), ready(&s)).await.unwrap();
        assert_eq!(get(&repo, "base"), "published");
        assert_eq!(idle.state, SlotState::Idle);
        assert!(idle.path.starts_with(f.dir.path().join("pool")));
        assert!(idle.base_rev.is_none() && idle.head_rev.is_none());
        assert!(f.record().anchor.is_none());
        assert_eq!(get(&root, "log"), "acquire\nrelease\n");
        assert_eq!(pool.refresh(g.slot_id.clone()).await.unwrap(), idle);
        pool.shutdown().await.unwrap();
        let pool = start(&f).await;
        let next = grant(&pool).await.unwrap();
        assert_eq!(next.path, g.path);
        assert_eq!(next.slot_id, g.slot_id);
        assert_eq!(release(&pool, &next).await.unwrap().state, SlotState::Idle);
        assert_eq!(get(&root, "log"), "acquire\nrelease\nacquire\nrelease\n");
    }
}

#[tokio::test]
async fn external_git_discard_fences_work_then_removes_or_restores_it() {
    for discard in [true, false] {
        let (f, _, root) = external_pool("branch", discard);
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let branch = cmd(&g.path, "git branch --show-current");
        put(&g.path, "base", "draft");
        cmd(&g.path, "git commit -am draft");
        put(&g.path, "new", "untracked");
        let s = release(&pool, &g).await.unwrap();
        assert_eq!(dirty_reason(&s.state), DirtyReason::Edits);
        put(&g.path, "new", "changed");
        assert_eq!(
            pool.discard(fence(&g, s.version), true).await,
            Err(PoolError::Changed)
        );
        assert_eq!(get(&root, "log"), "acquire\n");
        let s = &pool.snapshot().repos[0].slots[0];
        let idle = pool.discard(fence(&g, s.version), true).await.unwrap();
        assert_eq!(idle.state, SlotState::Idle);
        assert!(!g.path.join("new").exists());
        if discard {
            assert!(!g.path.exists());
            assert_eq!(get(&root, "log"), "acquire\ndiscard\n");
        } else {
            assert_eq!(cmd(&g.path, "git branch --show-current"), branch);
            assert_eq!(cmd(&g.path, "git rev-parse HEAD"), g.base_rev.0);
            assert_eq!(get(&root, "log"), "acquire\nrelease\n");
        }
    }
}

#[tokio::test]
async fn external_git_rejects_escape_and_compensates_only_safe_new_claims() {
    for mode in ["outside", "destination"] {
        let (f, _, root) = external_pool(mode, false);
        let pool = start(&f).await;
        assert!(matches!(grant(&pool).await, Err(PoolError::Unsafe)));
        if mode == "outside" {
            assert_eq!(get(&root, "log"), "acquire\n");
            let s = &pool.snapshot().repos[0].slots[0];
            assert_eq!(
                pool.reset(s.id.clone(), s.version, true)
                    .await
                    .unwrap()
                    .state,
                SlotState::Idle
            );
            assert_eq!(get(&root, "log"), "acquire\n");
        } else {
            assert_eq!(get(&root, "log"), "acquire\nrelease\n");
        }
    }
}

#[tokio::test]
async fn external_git_restart_preserves_ready_claim_and_returned_placeholder() {
    let (f, _, root) = external_pool("detached", false);
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    assert!(matches!(grant(&pool).await, Err(PoolError::Busy)));
    assert_eq!(get(&root, "log"), "acquire\nacquire\n");
    put(&g.path, "base", "change");
    cmd(&g.path, "git commit -am demo");
    let s = release(&pool, &g).await.unwrap();
    put(&root, "second", "");
    let next = grant(&pool).await.unwrap();
    assert_eq!(release(&pool, &next).await.unwrap().state, SlotState::Idle);
    pool.shutdown().await.unwrap();
    fs::remove_file(root.join("second")).unwrap();
    let pool = start(&f).await;
    let slots = &pool.snapshot().repos[0].slots;
    assert_eq!(slots[0].state, s.state);
    assert_eq!(slots[1].state, SlotState::Idle);
    assert!(matches!(grant(&pool).await, Err(PoolError::Busy)));
    assert_eq!(
        get(&root, "log"),
        "acquire\nacquire\nacquire\nrelease\nacquire\n"
    );
    assert_eq!(
        pool.land(fence(&g, s.version), ready(&s))
            .await
            .unwrap()
            .state,
        SlotState::Idle
    );
}

fn two_external_lanes(discard: bool) -> (Fixture, PathBuf) {
    let (mut f, repo, root) = external_pool("detached", discard);
    let other = f.dir.path().join("other");
    fs::create_dir(&other).unwrap();
    cmd(&other, "git init -b trunk");
    cmd(&other, "git commit --allow-empty -m other");
    f.config
        .pool
        .repos
        .insert(other, f.config.pool.repos[&repo].clone());
    (f, root)
}

#[tokio::test]
async fn external_git_duplicate_claims_are_exclusive_across_repository_lanes() {
    let (f, root) = two_external_lanes(false);
    let pool = start(&f).await;
    let owner = grant(&pool).await.unwrap();
    let other = pool
        .acquire(Acquire {
            repo: pool.snapshot().repos[1].id.clone(),
            ..acquire()
        })
        .await;
    assert!(matches!(other, Err(PoolError::Busy)));
    assert_eq!(get(&root, "log"), "acquire\nacquire\n");
    assert_eq!(release(&pool, &owner).await.unwrap().state, SlotState::Idle);
}

#[tokio::test]
async fn external_git_return_failures_preserve_claim_for_confirmed_reset() {
    for op in ["release", "land", "discard"] {
        let (f, repo, root) = external_pool("branch", op == "discard");
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        put(&root, "fail", "");
        let result = match op {
            "land" => {
                put(&g.path, "base", "published");
                cmd(&g.path, "git commit -am change");
                let s = release(&pool, &g).await.unwrap();
                let result = pool.land(fence(&g, s.version), ready(&s)).await;
                assert_eq!(get(&repo, "base"), "published");
                result
            }
            "discard" => {
                put(&g.path, "base", "unpublished");
                let s = release(&pool, &g).await.unwrap();
                pool.discard(fence(&g, s.version), true).await
            }
            _ => release(&pool, &g).await,
        };
        assert_eq!(result, Err(PoolError::Unsafe));
        let slot = f.record();
        assert!(slot.pending.is_none() && slot.anchor.is_some());
        assert_eq!(slot.path, g.path);
        assert_eq!(dirty_reason(&slot.state), DirtyReason::Incomplete);
        pool.shutdown().await.unwrap();
        let pool = start(&f).await;
        assert!(matches!(grant(&pool).await, Err(PoolError::Busy)));
        fs::remove_file(root.join("fail")).unwrap();
        let idle = pool.reset(slot.id, slot.version, true).await.unwrap();
        assert_eq!(idle.state, SlotState::Idle);
        assert!(f.record().anchor.is_none());
        let hook = if op == "discard" {
            "discard"
        } else {
            "release"
        };
        assert_eq!(get(&root, "log"), format!("acquire\n{hook}\nacquire\n"));
    }
}

#[tokio::test]
async fn external_git_cancelled_grant_is_returned_before_reuse() {
    let (f, _, root) = external_pool("detached", false);
    let pool = start(&f).await;
    put(&root, "pause", "");
    let request = pool.clone();
    let claim = tokio::spawn(async move { grant(&request).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !root.join("entered").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    claim.abort();
    assert!(claim.await.is_err());
    fs::remove_file(root.join("pause")).unwrap();
    // Also drop a bound grant after its CAS but before acknowledging receipt.
    let mut pending = Box::pin(pool.acquire(Acquire {
        repo: pool.snapshot().repos[0].id.clone(),
        ..session("uncollected")
    }));
    tokio::select! {biased; _ = &mut pending => panic!("unexpected grant"), _ = std::future::ready(()) => {}}
    let mut watch = pool.subscribe();
    tokio::time::timeout(
        Duration::from_secs(5),
        watch.wait_for(|snapshot| {
            matches!(
                snapshot.repos[0].slots[0].state,
                SlotState::Leased {
                    owner: LeaseOwner::Session { .. },
                    ..
                }
            )
        }),
    )
    .await
    .unwrap()
    .unwrap();
    drop(pending);
    let g = grant(&pool).await.unwrap();
    assert!(f
        .store
        .pool_binding("uncollected".into())
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        get(&root, "log"),
        "acquire\nrelease\nacquire\nrelease\nacquire\n"
    );
    assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
}

#[tokio::test]
async fn external_git_root_requires_a_lease_even_outside_any_current_slot() {
    let (f, repo, root) = external_pool("detached", false);
    let (mgr, _) = runtime_tests::manager(&f);
    let pool = mgr.sessions().pool();
    pool.boot(&mgr, &f.config).await.unwrap();
    assert!(pool.reject_bare(&repo).is_ok());
    assert!(pool.reject_bare(&root.join("unused")).is_err());
    assert!(matches!(
        pool.writer("unbound", &root.join("unused"), false, &mut BTreeMap::new()),
        Err(PoolError::StaleLease)
    ));
    mgr.shutdown().await;
}

#[tokio::test]
async fn external_git_start_rejects_protected_roots_and_non_git_sources() {
    let (mut f, repo, root) = external_pool("detached", false);
    for path in ["state", "pool", "external trees"] {
        let allowed = f.dir.path().join(path);
        fs::create_dir_all(&allowed).unwrap();
        if path == "pool" {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&allowed, fs::Permissions::from_mode(0o700)).unwrap();
        }
        f.config
            .pool
            .repos
            .get_mut(&repo)
            .unwrap()
            .external_git
            .as_mut()
            .unwrap()
            .allowed_root = allowed;
        let expected = if path == "external trees" {
            fs::create_dir(repo.join(".jj")).unwrap();
            PoolError::InvalidConfig
        } else {
            PoolError::Unsafe
        };
        let result = WorkspacePoolManager::start(
            f.store.clone(),
            f.config.pool_settings().unwrap(),
            Arc::new(VcsBackend),
        )
        .await;
        assert_eq!(result.err(), Some(expected));
    }
    assert!(!root.join("log").exists());
}

#[tokio::test]
async fn external_git_duplicate_durable_claims_fail_recovery_without_hooks() {
    let (f, _, root) = external_pool("detached", false);
    let pool = start(&f).await;
    grant(&pool).await.unwrap();
    pool.shutdown().await.unwrap();
    let mut duplicate = f.record();
    duplicate.id = SlotId(uuid::Uuid::new_v4().to_string());
    duplicate.index = 2;
    duplicate.version = SlotVersion(0);
    f.store.pool_cas(&mut duplicate, None).await.unwrap();
    let result = WorkspacePoolManager::start(
        f.store.clone(),
        f.config.pool_settings().unwrap(),
        Arc::new(VcsBackend),
    )
    .await;
    assert_eq!(result.err(), Some(PoolError::RecoveryRequired));
    assert_eq!(get(&root, "log"), "acquire\n");
}

#[tokio::test]
async fn external_git_still_rejects_unknown_worktree_config_and_foreign_stores() {
    for foreign in [false, true] {
        let (f, repo, root) = external_pool("detached", false);
        if foreign {
            cmd(&repo, "git init -b trunk ../other");
            let other = f.dir.path().join("other");
            cmd(&other, "git commit --allow-empty -m other");
            cmd(
                &root,
                "git --git-dir=../other/.git worktree add --detach tree HEAD",
            );
        } else {
            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            release(&pool, &g).await.unwrap();
            pool.shutdown().await.unwrap();
            cmd(&repo, "git config extensions.worktreeConfig true");
            cmd(&g.path, "git config --worktree demo.unexpected true");
        }
        let pool = start(&f).await;
        assert!(matches!(grant(&pool).await, Err(PoolError::Unsafe)));
        assert!(get(&root, "log").ends_with("acquire\nrelease\n"));
    }
}

#[test]
fn external_git_no_receipt_retracts_durably_before_the_return_hook() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    for bound in [true, false] {
        let (f, _, root) = external_pool("detached", false);
        put(&root, "pause-return", "");
        runtime().block_on(async {
            let pool = start(&f).await;
            let mut pending = Box::pin(pool.acquire(Acquire {
                repo: pool.snapshot().repos[0].id.clone(),
                ..if bound { session("uncollected") } else { acquire() }
            }));
            tokio::select! {biased; _ = &mut pending => panic!("unexpected grant"), _ = std::future::ready(()) => {}}
            let mut watch = pool.subscribe();
            tokio::time::timeout(Duration::from_secs(5), watch.wait_for(|s| {
                s.repos[0].slots.first().is_some_and(|s| matches!(s.state, SlotState::Leased { .. }))
            })).await.unwrap().unwrap();
            assert_eq!(f.store.pool_binding("uncollected".into()).await.unwrap().is_some(), bound);
            drop(pending);
            tokio::time::timeout(Duration::from_secs(5), async {
                while !root.join("returning").exists() { tokio::time::sleep(Duration::from_millis(10)).await; }
            }).await.unwrap();
            let slot = f.record();
            assert_eq!(dirty_reason(&slot.state), DirtyReason::Incomplete);
            assert!(slot.anchor.unwrap().returning == Some(ExternalReturn::Release));
            assert!(slot.lease_hash.is_none());
            assert!(f.store.pool_binding("uncollected".into()).await.unwrap().is_none());
            // Drop the executor with the hook suspended, before a final CAS.
        });
        fs::remove_file(root.join("pause-return")).unwrap();
        runtime().block_on(async {
            let pool = start(&f).await;
            let s = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&s.state), DirtyReason::Incomplete);
            assert_eq!(get(&root, "log"), "acquire\nrelease\n");
            assert_eq!(
                pool.reset(s.id.clone(), s.version, true)
                    .await
                    .unwrap()
                    .state,
                SlotState::Idle
            );
            pool.shutdown().await.unwrap();
        });
    }
}

fn reject_placeholder(f: &Fixture) -> rusqlite::Connection {
    let db = rusqlite::Connection::open(f.dir.path().join("state/local.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_placeholder BEFORE UPDATE ON pool_slots
        WHEN json_type(OLD.record_json, '$.anchor') = 'object'
         AND json_type(NEW.record_json, '$.anchor') = 'null'
        BEGIN SELECT RAISE(ABORT, 'injected write failure'); END;",
    )
    .unwrap();
    db
}

#[tokio::test]
async fn external_git_failed_placeholder_cas_keeps_the_cross_lane_claim() {
    let (f, root) = two_external_lanes(false);
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    // The hook succeeds, but its durable owner cannot commit the placeholder.
    reject_placeholder(&f);
    assert_eq!(
        release(&pool, &g).await,
        Err(PoolError::PersistenceUnavailable)
    );
    assert_eq!(get(&root, "log"), "acquire\nrelease\n");
    let slot = f.record();
    assert_eq!(slot.path, g.path);
    assert_eq!(dirty_reason(&slot.state), DirtyReason::Incomplete);
    let other = pool
        .acquire(Acquire {
            repo: pool.snapshot().repos[1].id.clone(),
            ..acquire()
        })
        .await;
    assert!(matches!(other, Err(PoolError::Busy)));
    assert_eq!(get(&root, "log"), "acquire\nrelease\nacquire\n");
    assert_eq!(
        pool.shutdown().await,
        Err(PoolError::PersistenceUnavailable)
    );
}

#[tokio::test]
async fn external_git_rejected_branch_preserves_mode_but_never_retries_compensation() {
    let (f, _, root) = external_pool("dirty-branch", false);
    let pool = start(&f).await;
    // The hook refuses to return dirty work; the branch must survive both failures.
    assert!(matches!(grant(&pool).await, Err(PoolError::Unsafe)));
    let s = f.record();
    assert_eq!(dirty_reason(&s.state), DirtyReason::Incomplete);
    let a = s.anchor.unwrap();
    assert_eq!(
        a.head_mode,
        CheckoutHead::Branch {
            name: "work/custom-branch".into()
        }
    );
    assert!(a.returning == Some(ExternalReturn::Compensate));
    assert_eq!(get(&root, "log"), "acquire\nrelease\n");
    pool.shutdown().await.unwrap();
    let pool = start(&f).await;
    let idle = pool.reset(s.id, s.version, true).await.unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert_eq!(get(&s.path, "base"), "edited\n");
    assert_eq!(get(&root, "log"), "acquire\nrelease\n");
}

#[tokio::test]
async fn external_git_missing_or_reassigned_returns_are_reconciled_without_replay() {
    for replace in [false, true] {
        let (f, root) = two_external_lanes(true);
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        put(&g.path, "base", "dirty");
        let s = release(&pool, &g).await.unwrap();
        put(&root, "fail-after-removal", "");
        assert_eq!(
            pool.discard(fence(&g, s.version), true).await,
            Err(PoolError::Unsafe)
        );
        assert!(!g.path.exists());
        pool.shutdown().await.unwrap();
        if replace {
            fs::create_dir(&g.path).unwrap();
            put(&g.path, "sentinel", "unrelated");
        }
        let pool = start(&f).await;
        let s = &pool.snapshot().repos[0].slots[0];
        assert_eq!(dirty_reason(&s.state), DirtyReason::Incomplete);
        put(&root, "second", "");
        let other = pool
            .acquire(Acquire {
                repo: pool.snapshot().repos[1].id.clone(),
                ..acquire()
            })
            .await
            .unwrap();
        release(&pool, &other).await.unwrap();
        let before = get(&root, "log");
        assert_eq!(
            pool.reset(s.id.clone(), s.version, true)
                .await
                .unwrap()
                .state,
            SlotState::Idle
        );
        assert_eq!(get(&root, "log"), before);
        if replace {
            assert_eq!(get(&g.path, "sentinel"), "unrelated");
        } else {
            fs::remove_file(root.join("second")).unwrap();
            let reused = grant(&pool).await.unwrap();
            assert_eq!(reused.path, g.path);
            release(&pool, &reused).await.unwrap();
        }
    }
}

#[tokio::test]
async fn external_git_missing_live_checkout_quarantines_only_its_slot() {
    let (f, _, root) = external_pool("detached", false);
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    pool.shutdown().await.unwrap();
    fs::remove_dir_all(&g.path).unwrap();
    let pool = start(&f).await;
    let s = &pool.snapshot().repos[0].slots[0];
    assert_eq!(dirty_reason(&s.state), DirtyReason::Incomplete);
    let idle = pool.reset(s.id.clone(), s.version, true).await.unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert_eq!(get(&root, "log"), "acquire\n");
}

#[tokio::test]
async fn external_git_failed_unregistered_compensation_is_reconciled_without_hooks() {
    let (f, _, root) = external_pool("unregistered", false);
    put(&root, "fail", "");
    let pool = start(&f).await;
    assert!(matches!(grant(&pool).await, Err(PoolError::Unsafe)));
    let slot = f.record();
    assert!(slot.anchor.unwrap().returning == Some(ExternalReturn::Compensate));
    pool.shutdown().await.unwrap();
    let pool = start(&f).await;
    let idle = pool.reset(slot.id, slot.version, true).await.unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert!(slot.path.exists());
    assert_eq!(get(&root, "log"), "acquire\nrelease\n");
}

#[tokio::test]
async fn external_git_return_hooks_receive_the_verified_custom_branch() {
    let (f, _, root) = external_pool("custom", true);
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    assert_eq!(
        cmd(&g.path, "git branch --show-current"),
        "work/custom-branch"
    );
    // Both hooks check the argv substitution and CANT_POOL_BRANCH.
    assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
    let next = grant(&pool).await.unwrap();
    put(&next.path, "base", "dirty");
    let s = release(&pool, &next).await.unwrap();
    assert_eq!(
        pool.discard(fence(&next, s.version), true)
            .await
            .unwrap()
            .state,
        SlotState::Idle
    );
    assert_eq!(get(&root, "log"), "acquire\nrelease\nacquire\ndiscard\n");
}

#[tokio::test]
async fn external_git_reset_resolves_unknown_head_from_first_claim_cas() {
    for discard in [false, true] {
        let (f, _, root) = external_pool("dirty-branch", discard);
        let pool = start(&f).await;
        // Stop all writes after the first anchored CAS. No actor cleanup or
        // compensation can advance the durable record beyond that boundary.
        let db = rusqlite::Connection::open(f.dir.path().join("state/local.db")).unwrap();
        db.execute_batch(
            "CREATE TRIGGER stop_after_claim BEFORE UPDATE ON pool_slots
            WHEN json_extract(OLD.record_json, '$.anchor.head_mode.kind') = 'unknown'
            BEGIN SELECT RAISE(ABORT, 'stop after claim'); END;",
        )
        .unwrap();
        assert!(matches!(
            grant(&pool).await,
            Err(PoolError::PersistenceUnavailable)
        ));
        assert_eq!(
            pool.shutdown().await,
            Err(PoolError::PersistenceUnavailable)
        );
        let slot = f.record();
        let a = slot.anchor.unwrap();
        assert_eq!(a.head_mode, CheckoutHead::Unknown);
        assert!(a.returning.is_none());
        assert_eq!(slot.pending.unwrap().kind, Operation::Acquire);
        assert_eq!(get(&root, "log"), "acquire\n");
        db.execute_batch("DROP TRIGGER stop_after_claim;
            CREATE TRIGGER require_verified_mode BEFORE UPDATE ON pool_slots
            WHEN json_extract(NEW.record_json, '$.anchor.returning') IS NOT NULL
              AND json_extract(OLD.record_json, '$.anchor.head_mode.name') IS NOT 'work/custom-branch'
            BEGIN SELECT RAISE(ABORT, 'branch not durable before handoff'); END;").unwrap();
        let pool = start(&f).await;
        let idle = pool.reset(slot.id, slot.version, true).await.unwrap();
        assert_eq!(idle.state, SlotState::Idle);
        // Both hooks check the custom branch in argv and the environment.
        if discard {
            assert_eq!(get(&root, "log"), "acquire\ndiscard\n");
            assert!(!slot.path.exists());
        } else {
            assert_eq!(get(&root, "log"), "acquire\nrelease\n");
            assert_eq!(
                cmd(&slot.path, "git branch --show-current"),
                "work/custom-branch"
            );
            assert!(cmd(&slot.path, "git status --porcelain").is_empty());
        }
    }
}

#[tokio::test]
async fn external_git_reset_after_failed_cas_never_touches_in_place_reassignment() {
    for discard in [false, true] {
        let (f, _, root) = external_pool("detached", discard);
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let db = reject_placeholder(&f);
        assert_eq!(
            release(&pool, &g).await,
            Err(PoolError::PersistenceUnavailable)
        );
        assert_eq!(
            pool.shutdown().await,
            Err(PoolError::PersistenceUnavailable)
        );
        db.execute_batch("DROP TRIGGER reject_placeholder").unwrap();
        let slot = f.record();
        let a = slot.anchor.unwrap();
        assert!(a.returning == Some(ExternalReturn::Release));
        let registration = get(&g.path, ".git");
        cmd(&g.path, "git switch -c work/reassigned");
        put(&g.path, "base", "new assignment");
        cmd(&g.path, "git commit -am reassigned");
        let head = cmd(&g.path, "git rev-parse HEAD");
        put(&g.path, "base", "pending edits");
        put(&g.path, "local-draft", "untracked");
        assert!(SlotIdentity::capture(&g.path).unwrap() == a.identity);
        let pool = start(&f).await;
        assert_eq!(
            pool.reset(slot.id, slot.version, true).await.unwrap().state,
            SlotState::Idle
        );
        assert!(f.record().anchor.is_none());
        assert_eq!(get(&root, "log"), "acquire\nrelease\n");
        assert_eq!(get(&g.path, ".git"), registration);
        assert_eq!(cmd(&g.path, "git branch --show-current"), "work/reassigned");
        assert_eq!(cmd(&g.path, "git rev-parse HEAD"), head);
        assert_eq!(get(&g.path, "base"), "pending edits");
        assert_eq!(get(&g.path, "local-draft"), "untracked");
        // The new owner finishes separately and offers the same tree again.
        cmd(&g.path, "git stash push -u");
        cmd(&g.path, "git switch --detach trunk");
        let next = grant(&pool).await.unwrap();
        assert_eq!(next.path, g.path);
        release(&pool, &next).await.unwrap();
    }
}

async fn pinned_external_slot(
    pool: &WorkspacePoolManager,
    repo: &Path,
) -> (LeaseGrant, SlotSummary, String) {
    let g = grant(pool).await.unwrap();
    put(&g.path, "base", "work");
    cmd(&g.path, "git commit -am local");
    let s = release(pool, &g).await.unwrap();
    let pin = format!("refs/cant/pool/{}", g.slot_id.0);
    assert_eq!(cmd(repo, &format!("git rev-parse {pin}")), ready(&s).0);
    (g, s, pin)
}

#[tokio::test]
async fn external_git_discard_retires_pin_before_handoff_marker() {
    let (f, repo, root) = external_pool("detached", true);
    let pool = start(&f).await;
    let (g, s, pin) = pinned_external_slot(&pool, &repo).await;
    // Stop at the marker CAS. The durable intent still permits recovery, but
    // the private ref must already be gone and the hook must not have run.
    let db = rusqlite::Connection::open(f.dir.path().join("state/local.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER interrupt_discard BEFORE UPDATE ON pool_slots
        WHEN json_extract(NEW.record_json, '$.anchor.returning') = 'Discard'
        BEGIN SELECT RAISE(ABORT, 'stop before handoff'); END;",
    )
    .unwrap();
    assert_eq!(
        pool.discard(fence(&g, s.version), true).await,
        Err(PoolError::PersistenceUnavailable)
    );
    assert_eq!(
        pool.shutdown().await,
        Err(PoolError::PersistenceUnavailable)
    );
    db.execute_batch("DROP TRIGGER interrupt_discard").unwrap();
    let slot = f.record();
    assert!(slot.anchor.unwrap().returning.is_none());
    let intent = slot.pending.unwrap();
    assert_eq!(
        (intent.kind, intent.phase),
        (Operation::Discard, Phase::Prepared)
    );
    assert!(cmd(&repo, &format!("git for-each-ref {pin}")).is_empty());
    assert_eq!(get(&root, "log"), "acquire\n");
    let pool = start(&f).await;
    let s = &pool.snapshot().repos[0].slots[0];
    let idle = pool.reset(s.id.clone(), s.version, true).await.unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert!(!g.path.exists());
    let next = grant(&pool).await.unwrap();
    assert_eq!(next.slot_id, g.slot_id);
    assert_eq!(get(&root, "log"), "acquire\ndiscard\nacquire\n");
    release(&pool, &next).await.unwrap();
}

#[tokio::test]
async fn external_git_reset_retires_stale_source_pin_and_reuses_slot_id() {
    for handed_off in [false, true] {
        let (f, repo, root) = external_pool("detached", true);
        let pool = start(&f).await;
        let (g, s, pin) = pinned_external_slot(&pool, &repo).await;
        if handed_off {
            let db = reject_placeholder(&f);
            assert_eq!(
                pool.discard(fence(&g, s.version), true).await,
                Err(PoolError::PersistenceUnavailable)
            );
            assert_eq!(
                pool.shutdown().await,
                Err(PoolError::PersistenceUnavailable)
            );
            db.execute_batch("DROP TRIGGER reject_placeholder").unwrap();
            assert!(f.record().anchor.unwrap().returning == Some(ExternalReturn::Discard));
            // Reproduce a legacy handoff with the old private ref still present.
            cmd(&repo, &format!("git update-ref {pin} {}", ready(&s).0));
            fs::create_dir(&g.path).unwrap();
            put(&g.path, "sentinel", "another assignment");
        } else {
            pool.shutdown().await.unwrap();
            fs::remove_dir_all(&g.path).unwrap();
        }
        let before = get(&root, "log");
        let pool = start(&f).await;
        let dirty = &pool.snapshot().repos[0].slots[0];
        assert_eq!(dirty_reason(&dirty.state), DirtyReason::Incomplete);
        assert_eq!(cmd(&repo, &format!("git rev-parse {pin}")), ready(&s).0);
        let idle = pool
            .reset(dirty.id.clone(), dirty.version, true)
            .await
            .unwrap();
        assert_eq!(idle.state, SlotState::Idle);
        assert!(cmd(&repo, &format!("git for-each-ref {pin}")).is_empty());
        assert_eq!(get(&root, "log"), before);
        if handed_off {
            assert_eq!(get(&g.path, "sentinel"), "another assignment");
        }
        put(&root, "second", "");
        let next = grant(&pool).await.unwrap();
        assert_eq!(next.slot_id, g.slot_id);
        assert_ne!(next.path, g.path);
        release(&pool, &next).await.unwrap();
    }
}

#[tokio::test]
async fn external_git_source_reconciliation_refuses_symbolic_or_changed_pins() {
    let (f, repo, root) = external_pool("detached", false);
    let pool = start(&f).await;
    let (g, s, pin) = pinned_external_slot(&pool, &repo).await;
    pool.shutdown().await.unwrap();
    fs::remove_dir_all(&g.path).unwrap();
    let pool = start(&f).await;
    cmd(&repo, &format!("git branch retained {}", ready(&s).0));
    cmd(
        &repo,
        &format!("git symbolic-ref {pin} refs/heads/retained"),
    );
    let reset = || {
        pool.reset(
            g.slot_id.clone(),
            pool.snapshot().repos[0].slots[0].version,
            true,
        )
    };
    assert_eq!(reset().await, Err(PoolError::Unsafe));
    assert_eq!(
        cmd(&repo, &format!("git symbolic-ref {pin}")),
        "refs/heads/retained"
    );
    cmd(&repo, &format!("git update-ref --no-deref {pin} trunk"));
    assert_eq!(reset().await, Err(PoolError::Unsafe));
    assert_eq!(cmd(&repo, &format!("git rev-parse {pin}")), g.base_rev.0);
    let loose = repo.join(".git").join(&pin);
    fs::write(&loose, "invalid\n").unwrap();
    assert_eq!(reset().await, Err(PoolError::Unsafe));
    assert_eq!(fs::read_to_string(loose).unwrap(), "invalid\n");
    assert_eq!(cmd(&repo, "git rev-parse retained"), ready(&s).0);
    assert_eq!(get(&root, "log"), "acquire\n");
    assert_eq!(dirty_reason(&f.record().state), DirtyReason::Incomplete);
}

#[tokio::test]
async fn external_git_accepts_shallow_includes_and_tool_config_while_native_stays_strict() {
    let (f, repo, root) = external_pool("branch", false);
    // Make a real shallow boundary so `.git/shallow` matches a shallow clone.
    let head = cmd(&repo, "git rev-parse HEAD");
    put(&repo, ".git/shallow", &format!("{head}\n"));
    put(
        &repo,
        ".git-shared-config",
        concat!(
            "[core]\n\tfsmonitor = true\n",
            "[feature]\n\tmanyFiles = true\n",
            "[fetch]\n\tprune = true\n",
            "[index]\n\tthreads = true\n",
            "[merge \"ours\"]\n\tdriver = true\n",
        ),
    );
    cmd(&repo, "git add .git-shared-config");
    cmd(&repo, "git commit -m shared-config");
    for setting in [
        "include.path ../.git-shared-config",
        "maintenance.auto false",
        "maintenance.strategy geometric",
        "status.showUntrackedFiles no",
        "remote.origin.gh-resolved base",
        "branch.trunk.vscode-merge-base origin/trunk",
        "gh-stack.remote origin",
        "acme.version v1.0.0",
        "monorepo.maintenance-set true",
    ] {
        cmd(&repo, &format!("git config {setting}"));
    }
    assert!(VcsBackend.identify_external(&repo).await.is_ok());
    assert_eq!(VcsBackend.identify(&repo).await, Err(PoolError::Unsafe));
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
    assert_eq!(get(&root, "log"), "acquire\nrelease\n");
}

#[tokio::test]
async fn external_git_config_validation_fails_closed_on_unsafe_surfaces() {
    for (key, value) in [
        ("core.sshCommand", "false"),
        ("alias.status", "!false"),
        ("filter.demo.clean", "false"),
        ("diff.external", "false"),
        ("credential.helper", "store"),
        ("hook.pre-commit.command", "false"),
        ("merge.ours.driver", "sh -c true"),
        ("merge.custom.driver", "true"),
        ("acme.command", "false"),
    ] {
        let (_f, repo) = init("git");
        let out = Command::new("git")
            .args(["config", key, value])
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(out.status.success(), "{key}={value}");
        assert_eq!(
            VcsBackend.identify_external(&repo).await,
            Err(PoolError::Unsafe),
            "expected {key}={value} to be rejected"
        );
    }

    // Conditional includes, missing/symlinked/unsafe/cyclic includes, and
    // worktree-scoped includes all fail closed.
    let (_f, repo) = init("git");
    put(&repo, ".git-shared-config", "[fetch]\n\tprune = true\n");
    cmd(
        &repo,
        "git config includeIf.gitdir:/.path ../.git-shared-config",
    );
    assert_eq!(
        VcsBackend.identify_external(&repo).await,
        Err(PoolError::Unsafe)
    );

    let (_f, repo) = init("git");
    cmd(&repo, "git config include.path ../.missing-config");
    assert_eq!(
        VcsBackend.identify_external(&repo).await,
        Err(PoolError::Unsafe)
    );

    let (_f, repo) = init("git");
    put(&repo, ".git-shared-config", "[fetch]\n\tprune = true\n");
    symlink(".git-shared-config", repo.join(".git-link-config")).unwrap();
    cmd(&repo, "git config include.path ../.git-link-config");
    assert_eq!(
        VcsBackend.identify_external(&repo).await,
        Err(PoolError::Unsafe)
    );

    let (_f, repo) = init("git");
    put(
        &repo,
        ".git-shared-config",
        "[core]\n\tsshCommand = false\n",
    );
    cmd(&repo, "git config include.path ../.git-shared-config");
    assert_eq!(
        VcsBackend.identify_external(&repo).await,
        Err(PoolError::Unsafe)
    );

    let (_f, repo) = init("git");
    put(&repo, ".inc-a", "[include]\n\tpath = .inc-b\n");
    put(&repo, ".inc-b", "[include]\n\tpath = .inc-a\n");
    cmd(&repo, "git config include.path ../.inc-a");
    assert_eq!(
        VcsBackend.identify_external(&repo).await,
        Err(PoolError::Unsafe)
    );

    let (_f, repo) = init("git");
    put(&repo, ".git-shared-config", "[fetch]\n\tprune = true\n");
    cmd(&repo, "git config extensions.worktreeConfig true");
    cmd(
        &repo,
        "git config --worktree include.path ../.git-shared-config",
    );
    assert_eq!(
        VcsBackend.identify_external(&repo).await,
        Err(PoolError::Unsafe)
    );

    // Symlinked `.git/shallow` fails closed even for external repositories.
    let (_f, repo) = init("git");
    let head = cmd(&repo, "git rev-parse HEAD");
    put(&repo, ".shallow-target", &format!("{head}\n"));
    symlink("../.shallow-target", repo.join(".git/shallow")).unwrap();
    assert_eq!(
        VcsBackend.identify_external(&repo).await,
        Err(PoolError::Unsafe)
    );
}

#[tokio::test]
async fn external_git_handles_tracked_symlinks_fences_dirty_edits_and_rejects_assume_unchanged() {
    let (f, repo, _root) = external_pool("branch", false);
    symlink("base", repo.join("base-link")).unwrap();
    cmd(&repo, "git add base-link");
    cmd(&repo, "git commit -m tracked-symlink");

    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    put(&g.path, "base", "edited");
    put(&g.path, "extra", "v1");
    let s = release(&pool, &g).await.unwrap();
    assert_eq!(dirty_reason(&s.state), DirtyReason::Edits);

    // Post-release edits to dirty files must invalidate the discard fingerprint.
    put(&g.path, "extra", "v2");
    assert_eq!(
        pool.discard(fence(&g, s.version), true).await,
        Err(PoolError::Changed)
    );
    let updated = &pool.snapshot().repos[0].slots[0];
    assert_eq!(
        pool.discard(fence(&g, updated.version), true)
            .await
            .unwrap()
            .state,
        SlotState::Idle
    );

    // Clean commit + land succeeds with tracked symlinks intact.
    let g = grant(&pool).await.unwrap();
    put(&g.path, "base", "landed\n");
    cmd(&g.path, "git commit -am landed");
    let s = release(&pool, &g).await.unwrap();
    let idle = pool.land(fence(&g, s.version), ready(&s)).await.unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert_eq!(get(&repo, "base"), "landed\n");

    // Streamed `ls-files -v -z` still rejects `assume-unchanged` index entries.
    let g = grant(&pool).await.unwrap();
    cmd(&g.path, "git update-index --assume-unchanged base");
    assert_eq!(release(&pool, &g).await, Err(PoolError::Changed));
    assert_eq!(
        dirty_reason(&pool.snapshot().repos[0].slots[0].state),
        DirtyReason::Unsafe
    );
    cmd(&g.path, "git update-index --no-assume-unchanged base");
    assert_eq!(
        pool.refresh(g.slot_id.clone()).await.unwrap().state,
        SlotState::Idle
    );

    // Tracked `.gitmodules` still fails closed before acquire.
    put(&repo, ".gitmodules", "[submodule \"demo\"]\n\tpath = sub\n");
    cmd(&repo, "git add .gitmodules");
    cmd(&repo, "git commit -m gitmodules");
    assert_eq!(grant(&pool).await, Err(PoolError::Unsafe));
}

#[tokio::test]
async fn reset_reconciles_removed_overlay_present_and_absent() {
    for kind in ["git", "no-colocate"] {
        if kind != "git" && !jj_available() {
            continue;
        }
        for delete_first in [false, true] {
            let (mut f, r) = init(kind);
            put(
                &r,
                ".gitignore",
                "/target/\n.env\n/local\n/.cargo/config.toml\n*.tmp\n",
            );
            if kind == "git" {
                cmd(&r, "git commit -am ignore-cargo");
            } else {
                cmd(&r, "jj commit -m ignore-cargo");
                cmd(&r, "jj bookmark set trunk -r @-");
            }
            fs::create_dir(r.join(".cargo")).unwrap();
            put(&r, ".cargo/config.toml", "[build]\njobs = 4\n");
            fs::create_dir(r.join("local")).unwrap();
            put(&r, "local/data", "shared");
            let repo_cfg = f.config.pool.repos.get_mut(&r).unwrap();
            repo_cfg.slots = Some(1);
            repo_cfg.overlay = vec![
                entry(".cargo/config.toml", OverlayMode::Copy),
                entry("local", OverlayMode::Symlink),
            ];

            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            let p = &g.path;
            sentinel(p);
            assert_eq!(get(p, ".cargo/config.toml"), "[build]\njobs = 4\n");
            assert_eq!(fs::read_link(p.join("local")).unwrap(), r.join("local"));
            assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
            pool.shutdown().await.unwrap();

            // Remove all overlays from config. Also remove source `local` to verify
            // dangling removed symlink overlays reconcile cleanly.
            f.config.pool.repos.get_mut(&r).unwrap().overlay.clear();
            fs::remove_dir_all(r.join("local")).unwrap();
            if delete_first {
                fs::remove_file(p.join(".cargo/config.toml")).unwrap();
                fs::remove_file(p.join("local")).unwrap();
            }

            let pool = start(&f).await;
            let dirty = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
            assert_eq!(grant(&pool).await, Err(PoolError::Exhausted));

            let idle = pool
                .reset(dirty.id.clone(), dirty.version, true)
                .await
                .unwrap();
            assert_eq!(idle.state, SlotState::Idle);
            assert!(!p.join(".cargo/config.toml").exists());
            assert!(!p.join(".cargo").exists());
            assert!(p.join("local").symlink_metadata().is_err());
            assert_eq!(get(p, "target/warm"), "kept");
            assert!(f.record().overlay_manifest.is_empty());

            // Subsequent acquire, commit, and land succeed with empty manifest.
            let next = grant(&pool).await.unwrap();
            assert_eq!(next.slot_id, g.slot_id);
            put(p, "base", "after-removal\n");
            if kind == "git" {
                cmd(p, "git commit -am after-removal");
            } else {
                cmd(p, "jj commit -m after-removal");
            }
            let released = release(&pool, &next).await.unwrap();
            let head = ready(&released);
            let landed = pool
                .land(fence(&next, released.version), head.clone())
                .await
                .unwrap();
            assert_eq!(landed.state, SlotState::Idle);
            if kind == "git" {
                assert_eq!(get(&r, "base"), "after-removal\n");
            } else {
                assert_eq!(jj_rev(&r, "trunk"), head.0);
            }
            pool.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn reset_reconciles_added_and_mode_changed_overlays() {
    for kind in ["git", "no-colocate"] {
        if kind != "git" && !jj_available() {
            continue;
        }
        for delete_first in [false, true] {
            let (mut f, r) = init(kind);
            put(&r, ".env", "v1");
            fs::create_dir(r.join("local")).unwrap();
            put(&r, "local/data", "shared");
            f.config.pool.repos.get_mut(&r).unwrap().overlay =
                vec![entry(".env", OverlayMode::Copy)];

            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            let p = &g.path;
            assert_eq!(get(p, ".env"), "v1");
            assert!(!fs::symlink_metadata(p.join(".env")).unwrap().is_symlink());
            assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
            pool.shutdown().await.unwrap();

            // Advance trunk with a new ignore rule for `config/app.env`, flip `.env` Copy -> Symlink,
            // and add `local` (Symlink) + `config/app.env` (Copy).
            put(
                &r,
                ".gitignore",
                "/target/\n.env\n/local\n/config/app.env\n*.tmp\n",
            );
            if kind == "git" {
                cmd(&r, "git commit -am ignore-config-env");
            } else {
                cmd(&r, "jj commit -m ignore-config-env");
                cmd(&r, "jj bookmark set trunk -r @-");
            }
            fs::create_dir(r.join("config")).unwrap();
            put(&r, "config/app.env", "added");
            f.config.pool.repos.get_mut(&r).unwrap().overlay = vec![
                entry(".env", OverlayMode::Symlink),
                entry("local", OverlayMode::Symlink),
                entry("config/app.env", OverlayMode::Copy),
            ];
            if delete_first {
                fs::remove_file(p.join(".env")).unwrap();
            }

            let pool = start(&f).await;
            let dirty = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
            let idle = pool
                .reset(dirty.id.clone(), dirty.version, true)
                .await
                .unwrap();
            assert_eq!(idle.state, SlotState::Idle);
            assert_eq!(fs::read_link(p.join(".env")).unwrap(), r.join(".env"));
            assert_eq!(fs::read_link(p.join("local")).unwrap(), r.join("local"));
            assert_eq!(get(p, "config/app.env"), "added");
            assert_eq!(
                fs::symlink_metadata(p.join("config/app.env"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
            let manifest = f.record().overlay_manifest;
            assert_eq!(manifest.len(), 3);
            assert!(manifest[Path::new(".env")].starts_with("link:"));
            assert!(manifest[Path::new("local")].starts_with("link:"));
            assert!(!manifest[Path::new("config/app.env")].starts_with("link:"));
            pool.shutdown().await.unwrap();

            // Restart, refresh, acquire, and land after Copy -> Symlink flip.
            let pool = start(&f).await;
            assert_eq!(
                pool.refresh(g.slot_id.clone()).await.unwrap().state,
                SlotState::Idle
            );
            let next = grant(&pool).await.unwrap();
            assert_eq!(next.slot_id, g.slot_id);
            put(p, "base", "after-symlink-flip\n");
            if kind == "git" {
                cmd(p, "git commit -am after-symlink-flip");
            } else {
                cmd(p, "jj commit -m after-symlink-flip");
            }
            let released = release(&pool, &next).await.unwrap();
            let head = ready(&released);
            let landed = pool
                .land(fence(&next, released.version), head.clone())
                .await
                .unwrap();
            assert_eq!(landed.state, SlotState::Idle);
            if kind == "git" {
                assert_eq!(get(&r, "base"), "after-symlink-flip\n");
            } else {
                assert_eq!(jj_rev(&r, "trunk"), head.0);
            }
            pool.shutdown().await.unwrap();

            // Now flip `.env` and `local` Symlink -> Copy and remove `config/app.env`.
            f.config.pool.repos.get_mut(&r).unwrap().overlay = vec![
                entry(".env", OverlayMode::Copy),
                entry("local", OverlayMode::Copy),
            ];
            if delete_first {
                fs::remove_file(p.join(".env")).unwrap();
                fs::remove_file(p.join("local")).unwrap();
                fs::remove_file(p.join("config/app.env")).unwrap();
            }
            let pool = start(&f).await;
            let dirty = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
            let idle = pool
                .reset(dirty.id.clone(), dirty.version, true)
                .await
                .unwrap();
            assert_eq!(idle.state, SlotState::Idle);
            assert!(!fs::symlink_metadata(p.join(".env")).unwrap().is_symlink());
            assert_eq!(get(p, ".env"), "v1");
            assert!(!fs::symlink_metadata(p.join("local")).unwrap().is_symlink());
            assert_eq!(get(p, "local/data"), "shared");
            assert_eq!(get(&r, "local/data"), "shared");
            assert!(!p.join("config/app.env").exists());
            assert!(!p.join("config").exists());
            let manifest = f.record().overlay_manifest;
            assert_eq!(manifest.len(), 2);
            assert!(!manifest[Path::new(".env")].starts_with("link:"));
            assert!(!manifest[Path::new("local")].starts_with("link:"));
            pool.shutdown().await.unwrap();

            // Restart, refresh, acquire, and land after Symlink -> Copy flip.
            let pool = start(&f).await;
            assert_eq!(
                pool.refresh(g.slot_id.clone()).await.unwrap().state,
                SlotState::Idle
            );
            let next = grant(&pool).await.unwrap();
            assert_eq!(next.slot_id, g.slot_id);
            put(p, "base", "after-copy-flip\n");
            if kind == "git" {
                cmd(p, "git commit -am after-copy-flip");
            } else {
                cmd(p, "jj commit -m after-copy-flip");
            }
            let released = release(&pool, &next).await.unwrap();
            let head = ready(&released);
            let landed = pool
                .land(fence(&next, released.version), head.clone())
                .await
                .unwrap();
            assert_eq!(landed.state, SlotState::Idle);
            if kind == "git" {
                assert_eq!(get(&r, "base"), "after-copy-flip\n");
            } else {
                assert_eq!(jj_rev(&r, "trunk"), head.0);
            }
            pool.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn reset_jj_recovers_unsafe_incomplete_and_missing_after_overlay_removal() {
    if !jj_available() {
        return;
    }
    for reason in [
        DirtyReason::Unsafe,
        DirtyReason::Incomplete,
        DirtyReason::Missing,
    ] {
        let (mut f, r) = init("no-colocate");
        put(&r, ".gitignore", "/target/\n/.cargo/config.toml\n");
        cmd(&r, "jj commit -m ignore-cargo");
        cmd(&r, "jj bookmark set trunk -r @-");
        cmd(&r, "jj bookmark create temporary -r trunk");
        fs::create_dir(r.join(".cargo")).unwrap();
        put(&r, ".cargo/config.toml", "[build]\njobs = 2\n");
        f.config.pool.repos.get_mut(&r).unwrap().overlay =
            vec![entry(".cargo/config.toml", OverlayMode::Copy)];

        let pool = start(&f).await;
        let g = pool
            .acquire(Acquire {
                repo: pool.snapshot().repos[0].id.clone(),
                base_ref: (reason == DirtyReason::Missing).then(|| "temporary".into()),
                ..acquire()
            })
            .await
            .unwrap();
        let p = &g.path;
        assert_eq!(get(p, ".cargo/config.toml"), "[build]\njobs = 2\n");

        match reason {
            DirtyReason::Unsafe => {
                assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
                // Rewrite trunk so the slot checkout is also stale (old != tip) on reset.
                put(&r, "base", "rewritten\n");
                cmd(&r, "jj squash");
            }
            DirtyReason::Incomplete => {
                // Force a real interrupted reset right before the final Idle SQLite
                // commit so Dirty(Incomplete) + pending Operation::Reset persist on boot.
                put(p, "extra", "dirty-edit");
                let dirty = release(&pool, &g).await.unwrap();
                assert_eq!(dirty_reason(&dirty.state), DirtyReason::Edits);
                let db = rusqlite::Connection::open(f.dir.path().join("state/local.db")).unwrap();
                db.execute_batch(
                    "CREATE TRIGGER interrupt_jj_reset_idle BEFORE UPDATE ON pool_slots
                    WHEN json_extract(NEW.record_json, '$.state.kind') = 'idle'
                    BEGIN SELECT RAISE(ABORT, 'simulated crash before idle'); END;",
                )
                .unwrap();
                assert_eq!(
                    pool.reset(dirty.id.clone(), dirty.version, true).await,
                    Err(PoolError::PersistenceUnavailable)
                );
                db.execute_batch("DROP TRIGGER interrupt_jj_reset_idle;")
                    .unwrap();
                let persisted = f.record();
                assert_eq!(dirty_reason(&persisted.state), DirtyReason::Incomplete);
                assert_eq!(persisted.pending.unwrap().kind, Operation::Reset);
            }
            DirtyReason::Missing => {
                cmd(&r, "jj bookmark delete temporary");
                assert_eq!(release(&pool, &g).await, Err(PoolError::Changed));
                assert_eq!(
                    dirty_reason(&pool.snapshot().repos[0].slots[0].state),
                    DirtyReason::Missing
                );
            }
            _ => unreachable!(),
        }
        if reason == DirtyReason::Incomplete {
            assert_eq!(
                pool.shutdown().await,
                Err(PoolError::PersistenceUnavailable)
            );
        } else {
            pool.shutdown().await.unwrap();
        }

        // Remove the overlay from config and restart.
        f.config.pool.repos.get_mut(&r).unwrap().overlay.clear();
        let pool = start(&f).await;
        let dirty = &pool.snapshot().repos[0].slots[0];
        assert_eq!(dirty_reason(&dirty.state), reason);

        let idle = pool
            .reset(dirty.id.clone(), dirty.version, true)
            .await
            .unwrap();
        assert_eq!(idle.state, SlotState::Idle);
        assert!(!p.join(".cargo/config.toml").exists());
        assert!(!p.join(".cargo").exists());
        assert!(f.record().overlay_manifest.is_empty());
        assert_eq!(f.record().anchor.unwrap().base_ref, "trunk");
        assert_eq!(grant(&pool).await.unwrap().slot_id, g.slot_id);
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn reset_overlay_reconciliation_refuses_symlink_escape_hardlink_and_tracked_overlap() {
    for kind in ["git", "no-colocate"] {
        if kind != "git" && !jj_available() {
            continue;
        }
        // Subcase A: stale Copy leaf replaced with symlink pointing outside slot.
        {
            let (mut f, r) = init(kind);
            put(&r, ".gitignore", "/target/\n/.cargo/config.toml\n");
            if kind == "git" {
                cmd(&r, "git commit -am ignore-cargo");
            } else {
                cmd(&r, "jj commit -m ignore-cargo");
                cmd(&r, "jj bookmark set trunk -r @-");
            }
            fs::create_dir(r.join(".cargo")).unwrap();
            put(&r, ".cargo/config.toml", "managed");
            f.config.pool.repos.get_mut(&r).unwrap().overlay =
                vec![entry(".cargo/config.toml", OverlayMode::Copy)];
            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            let p = &g.path;
            assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
            pool.shutdown().await.unwrap();

            let outside = f.dir.path().join("outside-secret");
            fs::write(&outside, "keep-me").unwrap();
            fs::remove_file(p.join(".cargo/config.toml")).unwrap();
            symlink(&outside, p.join(".cargo/config.toml")).unwrap();

            f.config.pool.repos.get_mut(&r).unwrap().overlay.clear();
            let pool = start(&f).await;
            let dirty = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
            assert_eq!(
                pool.reset(dirty.id.clone(), dirty.version, true).await,
                Err(PoolError::Unsafe)
            );
            assert_eq!(fs::read_to_string(&outside).unwrap(), "keep-me");
            assert_eq!(
                fs::read_link(p.join(".cargo/config.toml")).unwrap(),
                outside
            );
            pool.shutdown().await.unwrap();
        }

        // Subcase B: stale Copy parent directory replaced with symlink pointing outside slot.
        {
            let (mut f, r) = init(kind);
            put(&r, ".gitignore", "/target/\n/.cargo/config.toml\n");
            if kind == "git" {
                cmd(&r, "git commit -am ignore-cargo");
            } else {
                cmd(&r, "jj commit -m ignore-cargo");
                cmd(&r, "jj bookmark set trunk -r @-");
            }
            fs::create_dir(r.join(".cargo")).unwrap();
            put(&r, ".cargo/config.toml", "managed");
            f.config.pool.repos.get_mut(&r).unwrap().overlay =
                vec![entry(".cargo/config.toml", OverlayMode::Copy)];
            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            let p = &g.path;
            assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
            pool.shutdown().await.unwrap();

            let outside_dir = f.dir.path().join("outside-dir");
            fs::create_dir(&outside_dir).unwrap();
            put(&outside_dir, "config.toml", "outside-file");
            fs::remove_dir_all(p.join(".cargo")).unwrap();
            symlink(&outside_dir, p.join(".cargo")).unwrap();

            f.config.pool.repos.get_mut(&r).unwrap().overlay.clear();
            let pool = start(&f).await;
            let dirty = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
            assert_eq!(
                pool.reset(dirty.id.clone(), dirty.version, true).await,
                Err(PoolError::Unsafe)
            );
            assert_eq!(get(&outside_dir, "config.toml"), "outside-file");
            assert_eq!(fs::read_link(p.join(".cargo")).unwrap(), outside_dir);
            pool.shutdown().await.unwrap();
        }

        // Subcase C: stale Symlink overlay repointed outside slot.
        {
            let (mut f, r) = init(kind);
            fs::create_dir(r.join("local")).unwrap();
            put(&r, "local/data", "shared");
            f.config.pool.repos.get_mut(&r).unwrap().overlay =
                vec![entry("local", OverlayMode::Symlink)];
            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            let p = &g.path;
            assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
            pool.shutdown().await.unwrap();

            let outside = f.dir.path().join("outside-target");
            fs::write(&outside, "keep-me").unwrap();
            fs::remove_file(p.join("local")).unwrap();
            symlink(&outside, p.join("local")).unwrap();

            f.config.pool.repos.get_mut(&r).unwrap().overlay.clear();
            let pool = start(&f).await;
            let dirty = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
            assert_eq!(
                pool.reset(dirty.id.clone(), dirty.version, true).await,
                Err(PoolError::Unsafe)
            );
            assert_eq!(fs::read_to_string(&outside).unwrap(), "keep-me");
            assert_eq!(fs::read_link(p.join("local")).unwrap(), outside);
            pool.shutdown().await.unwrap();
        }

        // Subcase D: stale Copy overlay replaced with hardlink to external file.
        {
            let (mut f, r) = init(kind);
            put(&r, ".env", "managed");
            f.config.pool.repos.get_mut(&r).unwrap().overlay =
                vec![entry(".env", OverlayMode::Copy)];
            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            let p = &g.path;
            assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
            pool.shutdown().await.unwrap();

            let outside = f.dir.path().join("outside-hardlink");
            fs::write(&outside, "keep-me").unwrap();
            fs::remove_file(p.join(".env")).unwrap();
            fs::hard_link(&outside, p.join(".env")).unwrap();

            f.config.pool.repos.get_mut(&r).unwrap().overlay.clear();
            let pool = start(&f).await;
            let dirty = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
            assert_eq!(
                pool.reset(dirty.id.clone(), dirty.version, true).await,
                Err(PoolError::Unsafe)
            );
            assert!(p.join(".env").exists());
            assert_eq!(fs::read_to_string(&outside).unwrap(), "keep-me");
            pool.shutdown().await.unwrap();
        }

        // Subcase E: stale overlay overlaps a tracked file in the slot.
        {
            let (mut f, r) = init(kind);
            put(&r, ".gitignore", "/target/\n/.cargo/config.toml\n");
            fs::create_dir(r.join(".cargo")).unwrap();
            put(&r, ".cargo/keep.toml", "tracked-sibling\n");
            if kind == "git" {
                cmd(&r, "git add .gitignore .cargo/keep.toml");
                cmd(&r, "git commit -am tracked-cargo-sibling");
            } else {
                cmd(&r, "jj commit -m tracked-cargo-sibling");
                cmd(&r, "jj bookmark set trunk -r @-");
            }
            put(&r, ".cargo/config.toml", "managed");
            f.config.pool.repos.get_mut(&r).unwrap().overlay =
                vec![entry(".cargo/config.toml", OverlayMode::Copy)];
            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            let p = &g.path;
            assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);

            // Force-track `.cargo/config.toml` in the slot itself.
            if kind == "git" {
                cmd(p, "git add -f .cargo/config.toml");
                assert_eq!(
                    cmd(p, "git ls-files .cargo/config.toml"),
                    ".cargo/config.toml"
                );
            } else {
                cmd(p, "jj file track --include-ignored .cargo/config.toml");
                assert_eq!(
                    cmd(p, "jj file list .cargo/config.toml"),
                    ".cargo/config.toml"
                );
            }
            pool.shutdown().await.unwrap();

            f.config.pool.repos.get_mut(&r).unwrap().overlay.clear();
            let pool = start(&f).await;
            let dirty = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
            assert_eq!(
                pool.reset(dirty.id.clone(), dirty.version, true).await,
                Err(PoolError::Unsafe)
            );
            assert_eq!(get(p, ".cargo/config.toml"), "managed");
            assert_eq!(get(p, ".cargo/keep.toml"), "tracked-sibling\n");
            pool.shutdown().await.unwrap();
        }

        // Subcase F: removing stale overlay preserves non-empty parent with tracked sibling.
        {
            let (mut f, r) = init(kind);
            put(&r, ".gitignore", "/target/\n/.cargo/config.toml\n");
            fs::create_dir(r.join(".cargo")).unwrap();
            put(&r, ".cargo/keep.toml", "tracked-sibling\n");
            if kind == "git" {
                cmd(&r, "git add .gitignore .cargo/keep.toml");
                cmd(&r, "git commit -am tracked-cargo-sibling");
            } else {
                cmd(&r, "jj commit -m tracked-cargo-sibling");
                cmd(&r, "jj bookmark set trunk -r @-");
            }
            put(&r, ".cargo/config.toml", "managed");
            f.config.pool.repos.get_mut(&r).unwrap().overlay =
                vec![entry(".cargo/config.toml", OverlayMode::Copy)];
            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            let p = &g.path;
            assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
            pool.shutdown().await.unwrap();

            f.config.pool.repos.get_mut(&r).unwrap().overlay.clear();
            let pool = start(&f).await;
            let dirty = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
            let idle = pool
                .reset(dirty.id.clone(), dirty.version, true)
                .await
                .unwrap();
            assert_eq!(idle.state, SlotState::Idle);
            assert!(!p.join(".cargo/config.toml").exists());
            assert_eq!(get(p, ".cargo/keep.toml"), "tracked-sibling\n");
            pool.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn non_reset_operations_stay_strict_after_overlay_removal() {
    for kind in ["git", "no-colocate"] {
        if kind != "git" && !jj_available() {
            continue;
        }
        let (mut f, r) = init(kind);
        put(&r, ".gitignore", "/target/\n/.cargo/config.toml\n");
        if kind == "git" {
            cmd(&r, "git commit -am ignore-cargo");
        } else {
            cmd(&r, "jj commit -m ignore-cargo");
            cmd(&r, "jj bookmark set trunk -r @-");
        }
        fs::create_dir(r.join(".cargo")).unwrap();
        put(&r, ".cargo/config.toml", "managed");
        let repo_cfg = f.config.pool.repos.get_mut(&r).unwrap();
        repo_cfg.slots = Some(1);
        repo_cfg.overlay = vec![entry(".cargo/config.toml", OverlayMode::Copy)];

        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let p = &g.path;
        put(p, "base", "committed\n");
        if kind == "git" {
            cmd(p, "git commit -am committed");
        } else {
            cmd(p, "jj commit -m committed");
        }
        let released = release(&pool, &g).await.unwrap();
        let head = ready(&released);
        pool.shutdown().await.unwrap();

        // Remove overlay and restart: slot must become Dirty(Unsafe), refusing refresh/land/discard/reuse.
        f.config.pool.repos.get_mut(&r).unwrap().overlay.clear();
        let pool = start(&f).await;
        let dirty = &pool.snapshot().repos[0].slots[0];
        assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);
        let refreshed = pool.refresh(dirty.id.clone()).await.unwrap();
        assert_eq!(dirty_reason(&refreshed.state), DirtyReason::Unsafe);
        assert_eq!(
            pool.land(fence(&g, refreshed.version), head).await,
            Err(PoolError::Changed)
        );
        assert_eq!(
            pool.discard(fence(&g, refreshed.version), true).await,
            Err(PoolError::RecoveryRequired)
        );
        assert_eq!(grant(&pool).await, Err(PoolError::Exhausted));
        // Only confirmed operator reset reconciles and returns the slot to Idle.
        let idle = pool
            .reset(refreshed.id.clone(), refreshed.version, true)
            .await
            .unwrap();
        assert_eq!(idle.state, SlotState::Idle);
        assert!(!p.join(".cargo/config.toml").exists());
        assert_eq!(get(p, "base"), "original\n");
        assert!(f.record().overlay_manifest.is_empty());
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn reset_recovers_from_interrupted_install_and_final_commit_on_mode_flip() {
    for kind in ["git", "no-colocate"] {
        if kind != "git" && !jj_available() {
            continue;
        }

        // Case 1: Crash AFTER full overlay::install of mode-flipped overlays, BEFORE final Idle SQLite commit.
        {
            let (mut f, r) = init(kind);
            put(&r, ".env", "v1");
            fs::create_dir(r.join("local")).unwrap();
            put(&r, "local/data", "shared");
            f.config.pool.repos.get_mut(&r).unwrap().overlay = vec![
                entry(".env", OverlayMode::Copy),
                entry("local", OverlayMode::Symlink),
            ];
            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            let p = &g.path;
            assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
            pool.shutdown().await.unwrap();

            // Flip both modes simultaneously: `.env` Copy -> Symlink, `local` Symlink -> Copy.
            f.config.pool.repos.get_mut(&r).unwrap().overlay = vec![
                entry(".env", OverlayMode::Symlink),
                entry("local", OverlayMode::Copy),
            ];
            let pool = start(&f).await;
            let dirty = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);

            let db = rusqlite::Connection::open(f.dir.path().join("state/local.db")).unwrap();
            db.execute_batch(
                "CREATE TRIGGER interrupt_mode_flip_idle BEFORE UPDATE ON pool_slots
                WHEN json_extract(NEW.record_json, '$.state.kind') = 'idle'
                BEGIN SELECT RAISE(ABORT, 'crash before final idle commit'); END;",
            )
            .unwrap();
            assert_eq!(
                pool.reset(dirty.id.clone(), dirty.version, true).await,
                Err(PoolError::PersistenceUnavailable)
            );
            db.execute_batch("DROP TRIGGER interrupt_mode_flip_idle;")
                .unwrap();

            // Disk already holds the flipped entries, and SQLite holds the journaled
            // new manifest with Dirty(Incomplete) + pending Operation::Reset.
            assert_eq!(fs::read_link(p.join(".env")).unwrap(), r.join(".env"));
            assert!(!fs::symlink_metadata(p.join("local")).unwrap().is_symlink());
            assert_eq!(get(p, "local/data"), "shared");
            let persisted = f.record();
            assert_eq!(dirty_reason(&persisted.state), DirtyReason::Incomplete);
            assert_eq!(persisted.pending.unwrap().kind, Operation::Reset);
            assert!(persisted.overlay_manifest[Path::new(".env")].starts_with("link:"));
            assert!(!persisted.overlay_manifest[Path::new("local")].starts_with("link:"));
            assert_eq!(
                pool.shutdown().await,
                Err(PoolError::PersistenceUnavailable)
            );

            // Reboot and confirm reset recovers cleanly to Idle, then refresh/acquire/land.
            let pool = start(&f).await;
            let recovered_dirty = &pool.snapshot().repos[0].slots[0];
            assert_eq!(
                dirty_reason(&recovered_dirty.state),
                DirtyReason::Incomplete
            );
            let idle = pool
                .reset(recovered_dirty.id.clone(), recovered_dirty.version, true)
                .await
                .unwrap();
            assert_eq!(idle.state, SlotState::Idle);
            assert_eq!(
                pool.refresh(idle.id.clone()).await.unwrap().state,
                SlotState::Idle
            );
            let next = grant(&pool).await.unwrap();
            assert_eq!(next.slot_id, g.slot_id);
            put(p, "base", "post-crash-land\n");
            if kind == "git" {
                cmd(p, "git commit -am post-crash-land");
            } else {
                cmd(p, "jj commit -m post-crash-land");
            }
            let released = release(&pool, &next).await.unwrap();
            let head = ready(&released);
            let landed = pool
                .land(fence(&next, released.version), head.clone())
                .await
                .unwrap();
            assert_eq!(landed.state, SlotState::Idle);
            if kind == "git" {
                assert_eq!(get(&r, "base"), "post-crash-land\n");
            } else {
                assert_eq!(jj_rev(&r, "trunk"), head.0);
            }
            pool.shutdown().await.unwrap();
        }

        // Case 2: Mid-install crash AFTER entry 1 (`.env` -> Symlink) is installed and journaled,
        // BEFORE entry 2 (`local` -> Copy) is installed.
        {
            let (mut f, r) = init(kind);
            put(&r, ".env", "v1");
            fs::create_dir(r.join("local")).unwrap();
            put(&r, "local/data", "shared");
            f.config.pool.repos.get_mut(&r).unwrap().overlay = vec![
                entry(".env", OverlayMode::Copy),
                entry("local", OverlayMode::Symlink),
            ];
            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            let p = &g.path;
            assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
            pool.shutdown().await.unwrap();

            f.config.pool.repos.get_mut(&r).unwrap().overlay = vec![
                entry(".env", OverlayMode::Symlink),
                entry("local", OverlayMode::Copy),
            ];
            let pool = start(&f).await;
            let dirty = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);

            let db = rusqlite::Connection::open(f.dir.path().join("state/local.db")).unwrap();
            db.execute_batch(
                "CREATE TRIGGER interrupt_mid_install BEFORE UPDATE ON pool_slots
                WHEN json_extract(OLD.record_json, '$.overlay_manifest.local') IS NULL
                 AND json_extract(NEW.record_json, '$.overlay_manifest.local') IS NOT NULL
                BEGIN SELECT RAISE(ABORT, 'crash before second overlay'); END;",
            )
            .unwrap();
            assert_eq!(
                pool.reset(dirty.id.clone(), dirty.version, true).await,
                Err(PoolError::PersistenceUnavailable)
            );
            db.execute_batch("DROP TRIGGER interrupt_mid_install;")
                .unwrap();

            assert_eq!(fs::read_link(p.join(".env")).unwrap(), r.join(".env"));
            assert!(p.join("local").symlink_metadata().is_err());
            let persisted = f.record();
            assert_eq!(dirty_reason(&persisted.state), DirtyReason::Incomplete);
            assert_eq!(persisted.pending.unwrap().kind, Operation::Reset);
            assert_eq!(persisted.overlay_manifest.len(), 1);
            assert!(persisted.overlay_manifest[Path::new(".env")].starts_with("link:"));
            pool.shutdown().await.unwrap();

            // Reboot and retry confirmed reset: completes remaining entry and lands in Idle.
            let pool = start(&f).await;
            let incomplete = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&incomplete.state), DirtyReason::Incomplete);
            let idle = pool
                .reset(incomplete.id.clone(), incomplete.version, true)
                .await
                .unwrap();
            assert_eq!(idle.state, SlotState::Idle);
            assert_eq!(fs::read_link(p.join(".env")).unwrap(), r.join(".env"));
            assert!(!fs::symlink_metadata(p.join("local")).unwrap().is_symlink());
            assert_eq!(get(p, "local/data"), "shared");
            assert_eq!(f.record().overlay_manifest.len(), 2);
            pool.shutdown().await.unwrap();
        }

        // Case 3: Post-crash tampering with a journaled overlay still fails closed with Unsafe.
        {
            let (mut f, r) = init(kind);
            put(&r, ".env", "v1");
            f.config.pool.repos.get_mut(&r).unwrap().overlay =
                vec![entry(".env", OverlayMode::Copy)];
            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            let p = &g.path;
            assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
            pool.shutdown().await.unwrap();

            f.config.pool.repos.get_mut(&r).unwrap().overlay =
                vec![entry(".env", OverlayMode::Symlink)];
            let pool = start(&f).await;
            let dirty = &pool.snapshot().repos[0].slots[0];
            let db = rusqlite::Connection::open(f.dir.path().join("state/local.db")).unwrap();
            db.execute_batch(
                "CREATE TRIGGER interrupt_tamper_test BEFORE UPDATE ON pool_slots
                WHEN json_extract(NEW.record_json, '$.state.kind') = 'idle'
                BEGIN SELECT RAISE(ABORT, 'crash before final idle commit'); END;",
            )
            .unwrap();
            assert_eq!(
                pool.reset(dirty.id.clone(), dirty.version, true).await,
                Err(PoolError::PersistenceUnavailable)
            );
            db.execute_batch("DROP TRIGGER interrupt_tamper_test;")
                .unwrap();
            assert_eq!(
                pool.shutdown().await,
                Err(PoolError::PersistenceUnavailable)
            );

            let outside = f.dir.path().join("outside-post-crash");
            fs::write(&outside, "untouched").unwrap();
            fs::remove_file(p.join(".env")).unwrap();
            symlink(&outside, p.join(".env")).unwrap();

            let pool = start(&f).await;
            let incomplete = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&incomplete.state), DirtyReason::Incomplete);
            assert_eq!(
                pool.reset(incomplete.id.clone(), incomplete.version, true)
                    .await,
                Err(PoolError::Unsafe)
            );
            assert_eq!(fs::read_to_string(&outside).unwrap(), "untouched");
            assert_eq!(fs::read_link(p.join(".env")).unwrap(), outside);
            pool.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn reset_recovers_retained_copy_replacement_across_post_rename_crash() {
    for kind in ["git", "no-colocate"] {
        if kind != "git" && !jj_available() {
            continue;
        }
        for outcome in [
            "recover",
            "tamper",
            "orphan-staging",
            "remove-tamper",
            "remove-recover",
            "flip-recover",
        ] {
            let (mut f, r) = init(kind);
            put(&r, ".env", "v1");
            fs::create_dir(r.join("local")).unwrap();
            put(&r, "local/data", "shared");
            f.config.pool.repos.get_mut(&r).unwrap().overlay = vec![
                entry(".env", OverlayMode::Copy),
                entry("local", OverlayMode::Symlink),
            ];
            let pool = start(&f).await;
            let g = grant(&pool).await.unwrap();
            let p = &g.path;
            let old_env_hash = f.record().overlay_manifest[Path::new(".env")].clone();
            assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);
            pool.shutdown().await.unwrap();

            // Change source bytes of retained Copy `.env` while also flipping `local` Symlink -> Copy.
            put(&r, ".env", "v2");
            f.config.pool.repos.get_mut(&r).unwrap().overlay = vec![
                entry(".env", OverlayMode::Copy),
                entry("local", OverlayMode::Copy),
            ];
            let pool = start(&f).await;
            let dirty = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&dirty.state), DirtyReason::Unsafe);

            // Interrupt finish_overlay_replacement right after `.env` is renamed on disk.
            let db = rusqlite::Connection::open(f.dir.path().join("state/local.db")).unwrap();
            db.execute_batch(
                "CREATE TRIGGER interrupt_copy_finalize BEFORE UPDATE ON pool_slots
                WHEN json_extract(OLD.record_json, '$.pending_overlay.path') = '.env'
                 AND json_extract(NEW.record_json, '$.pending_overlay') IS NULL
                BEGIN SELECT RAISE(ABORT, 'crash after rename before digest finalize'); END;",
            )
            .unwrap();
            assert_eq!(
                pool.reset(dirty.id.clone(), dirty.version, true).await,
                Err(PoolError::PersistenceUnavailable)
            );
            db.execute_batch("DROP TRIGGER interrupt_copy_finalize;")
                .unwrap();

            // Disk holds the new `.env` bytes while SQLite still has the old digest
            // plus the journaled pending_overlay replacement.
            assert_eq!(get(p, ".env"), "v2");
            let persisted = f.record();
            assert_eq!(dirty_reason(&persisted.state), DirtyReason::Incomplete);
            assert_eq!(persisted.pending.unwrap().kind, Operation::Reset);
            assert_eq!(persisted.overlay_manifest[Path::new(".env")], old_env_hash);
            let pending_overlay = persisted.pending_overlay.expect("pending_overlay durable");
            assert_eq!(pending_overlay.path, PathBuf::from(".env"));
            assert_eq!(pending_overlay.old_hash, old_env_hash);
            assert_ne!(pending_overlay.new_hash, old_env_hash);
            pool.shutdown().await.unwrap();

            if outcome == "tamper" {
                put(p, ".env", "unrelated-tampered");
                let pool = start(&f).await;
                let incomplete = &pool.snapshot().repos[0].slots[0];
                assert_eq!(dirty_reason(&incomplete.state), DirtyReason::Incomplete);
                assert_eq!(
                    pool.reset(incomplete.id.clone(), incomplete.version, true)
                        .await,
                    Err(PoolError::Unsafe)
                );
                assert_eq!(get(p, ".env"), "unrelated-tampered");
                assert_eq!(f.record().pending_overlay, Some(pending_overlay));
                pool.shutdown().await.unwrap();
                continue;
            }

            if outcome == "remove-tamper" {
                // Config removes `.env` between interruption and retry, while disk was tampered.
                // Must still verify pending_overlay before stale classification and fail closed.
                f.config.pool.repos.get_mut(&r).unwrap().overlay =
                    vec![entry("local", OverlayMode::Copy)];
                put(p, ".env", "unrelated-tampered");
                let pool = start(&f).await;
                let incomplete = &pool.snapshot().repos[0].slots[0];
                assert_eq!(dirty_reason(&incomplete.state), DirtyReason::Incomplete);
                assert_eq!(
                    pool.reset(incomplete.id.clone(), incomplete.version, true)
                        .await,
                    Err(PoolError::Unsafe)
                );
                assert_eq!(get(p, ".env"), "unrelated-tampered");
                assert_eq!(f.record().pending_overlay, Some(pending_overlay));
                pool.shutdown().await.unwrap();
                continue;
            }

            if outcome == "remove-recover" {
                // Config removes `.env` between interruption and retry; authentic `new_hash` bytes
                // pass pending_overlay verification and are cleanly removed.
                f.config.pool.repos.get_mut(&r).unwrap().overlay =
                    vec![entry("local", OverlayMode::Copy)];
                let pool = start(&f).await;
                let incomplete = &pool.snapshot().repos[0].slots[0];
                assert_eq!(dirty_reason(&incomplete.state), DirtyReason::Incomplete);
                let idle = pool
                    .reset(incomplete.id.clone(), incomplete.version, true)
                    .await
                    .unwrap();
                assert_eq!(idle.state, SlotState::Idle);
                assert!(p.join(".env").symlink_metadata().is_err());
                assert!(!fs::symlink_metadata(p.join("local")).unwrap().is_symlink());
                assert_eq!(get(p, "local/data"), "shared");
                let final_record = f.record();
                assert!(final_record.pending_overlay.is_none());
                assert!(!final_record
                    .overlay_manifest
                    .contains_key(Path::new(".env")));
                assert_eq!(
                    pool.refresh(idle.id.clone()).await.unwrap().state,
                    SlotState::Idle
                );
                pool.shutdown().await.unwrap();
                continue;
            }

            if outcome == "flip-recover" {
                // Config flips `.env` Copy -> Symlink between interruption and retry; authentic
                // `new_hash` bytes pass pending_overlay verification and flip cleanly to Symlink.
                f.config.pool.repos.get_mut(&r).unwrap().overlay = vec![
                    entry(".env", OverlayMode::Symlink),
                    entry("local", OverlayMode::Copy),
                ];
                let pool = start(&f).await;
                let incomplete = &pool.snapshot().repos[0].slots[0];
                assert_eq!(dirty_reason(&incomplete.state), DirtyReason::Incomplete);
                let idle = pool
                    .reset(incomplete.id.clone(), incomplete.version, true)
                    .await
                    .unwrap();
                assert_eq!(idle.state, SlotState::Idle);
                assert_eq!(fs::read_link(p.join(".env")).unwrap(), r.join(".env"));
                assert!(!fs::symlink_metadata(p.join("local")).unwrap().is_symlink());
                assert_eq!(get(p, "local/data"), "shared");
                let final_record = f.record();
                assert!(final_record.pending_overlay.is_none());
                assert!(final_record.overlay_manifest[Path::new(".env")].starts_with("link:"));
                assert_eq!(
                    pool.refresh(idle.id.clone()).await.unwrap().state,
                    SlotState::Idle
                );
                pool.shutdown().await.unwrap();
                continue;
            }

            if outcome == "orphan-staging" {
                let stage = p.join(format!(".cant-{}", uuid::Uuid::new_v4()));
                fs::write(&stage, "orphaned staging bytes").unwrap();
                let pool = start(&f).await;
                let incomplete = &pool.snapshot().repos[0].slots[0];
                assert_eq!(dirty_reason(&incomplete.state), DirtyReason::Incomplete);
                assert_eq!(
                    pool.reset(incomplete.id.clone(), incomplete.version, true)
                        .await,
                    Err(PoolError::Unsafe)
                );
                assert!(stage.exists());
                pool.shutdown().await.unwrap();
                continue;
            }

            // Clean restart + confirmed reset recovers both the replaced Copy and mode flip.
            let pool = start(&f).await;
            let incomplete = &pool.snapshot().repos[0].slots[0];
            assert_eq!(dirty_reason(&incomplete.state), DirtyReason::Incomplete);
            let idle = pool
                .reset(incomplete.id.clone(), incomplete.version, true)
                .await
                .unwrap();
            assert_eq!(idle.state, SlotState::Idle);
            assert_eq!(get(p, ".env"), "v2");
            assert!(!fs::symlink_metadata(p.join("local")).unwrap().is_symlink());
            assert_eq!(get(p, "local/data"), "shared");
            let final_record = f.record();
            assert!(final_record.pending_overlay.is_none());
            assert_eq!(
                final_record.overlay_manifest[Path::new(".env")],
                pending_overlay.new_hash
            );
            assert_eq!(
                pool.refresh(idle.id.clone()).await.unwrap().state,
                SlotState::Idle
            );
            let next = grant(&pool).await.unwrap();
            assert_eq!(next.slot_id, g.slot_id);
            put(p, "base", "after-copy-crash-recover\n");
            if kind == "git" {
                cmd(p, "git commit -am after-copy-crash-recover");
            } else {
                cmd(p, "jj commit -m after-copy-crash-recover");
            }
            let released = release(&pool, &next).await.unwrap();
            let head = ready(&released);
            let landed = pool
                .land(fence(&next, released.version), head.clone())
                .await
                .unwrap();
            assert_eq!(landed.state, SlotState::Idle);
            if kind == "git" {
                assert_eq!(get(&r, "base"), "after-copy-crash-recover\n");
            } else {
                assert_eq!(jj_rev(&r, "trunk"), head.0);
            }
            pool.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn btrfs_reboot_dev_shift_preserves_idle_and_dirty_slots_and_upgrades_pool_root() {
    let (f, _repo) = init("git");
    let pool = start(&f).await;

    // Slot 1: clean acquire + release -> Idle.
    let g1 = grant(&pool).await.unwrap();
    let idle_before = release(&pool, &g1).await.unwrap();
    assert_eq!(idle_before.state, SlotState::Idle);

    // Slot 2: acquire, create uncommitted edits, release -> Dirty { Edits }.
    let g1_reacquired = grant(&pool).await.unwrap();
    let g2 = grant(&pool).await.unwrap();
    put(&g2.path, "base", "uncommitted-local-edit\n");
    put(&g2.path, "scratch.txt", "keep-me\n");
    let dirty_before = release(&pool, &g2).await.unwrap();
    assert!(matches!(
        dirty_before.state,
        SlotState::Dirty {
            reason: DirtyReason::Edits,
            ..
        }
    ));
    let idle_after_re = release(&pool, &g1_reacquired).await.unwrap();
    assert_eq!(idle_after_re.state, SlotState::Idle);
    pool.shutdown().await.unwrap();

    // Rewrite SQLite directly to simulate pre-fix state after a btrfs reboot
    // where st_dev shifted (old_dev != actual_dev) while UUID, ino, created,
    // and canonical path are unchanged.
    let db_path = f.dir.path().join("state/cant.db");
    let pool_root = f.dir.path().join("pool");
    let actual_dev = fs::symlink_metadata(&pool_root).unwrap().dev();
    let old_dev = actual_dev.wrapping_add(17);
    let actual_ino = fs::symlink_metadata(&pool_root).unwrap().ino();
    let lock_uuid = fs::read_to_string(pool_root.join(".cant.lock")).unwrap();
    let expected_new_root = format!("{lock_uuid}:{actual_ino}:{}", pool_root.display());
    let legacy_root = format!("{lock_uuid}:{old_dev}:{actual_ino}:{}", pool_root.display());

    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        let stored_root: String = conn
            .query_row("SELECT value FROM meta WHERE key='pool_root'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(stored_root, expected_new_root);

        conn.execute(
            "UPDATE meta SET value=?1 WHERE key='pool_root'",
            [&legacy_root],
        )
        .unwrap();

        let local_conn = rusqlite::Connection::open(db_path.with_file_name("local.db")).unwrap();
        let mut stmt = local_conn
            .prepare("SELECT slot_id, record_json FROM pool_slots ORDER BY slot_no")
            .unwrap();
        let rows: Vec<(String, String)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(rows.len(), 2);
        for (slot_id, json) in rows {
            let mut record: SlotRecord = serde_json::from_str(&json).unwrap();
            let anchor = record.anchor.as_mut().unwrap();
            assert_eq!(anchor.identity.dev(), actual_dev);
            anchor.identity = anchor.identity.clone().with_dev(old_dev);
            let updated = serde_json::to_string(&record).unwrap();
            local_conn
                .execute(
                    "UPDATE pool_slots SET record_json=?1 WHERE slot_id=?2",
                    rusqlite::params![updated, slot_id],
                )
                .unwrap();
        }
    }

    // Boot after simulated reboot: must succeed, upgrade meta.pool_root, and
    // preserve both the idle slot and dirty edits without WriterUnverified.
    let pool = start(&f).await;
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        let migrated: String = conn
            .query_row("SELECT value FROM meta WHERE key='pool_root'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(migrated, expected_new_root);
    }

    let snapshot = pool.snapshot();
    let slots = &snapshot.repos[0].slots;
    assert_eq!(slots.len(), 2);
    assert_eq!(slots[0].state, SlotState::Idle);
    assert_eq!(slots[0].version, idle_after_re.version);
    assert_eq!(slots[1].state, dirty_before.state);
    assert_eq!(slots[1].version, dirty_before.version);
    assert_eq!(get(&g2.path, "base"), "uncommitted-local-edit\n");
    assert_eq!(get(&g2.path, "scratch.txt"), "keep-me\n");

    // Idle slot can still be acquired and released; dirty slot can still be refreshed.
    let refreshed = pool.refresh(dirty_before.id.clone()).await.unwrap();
    assert!(matches!(
        refreshed.state,
        SlotState::Dirty {
            reason: DirtyReason::Edits,
            ..
        }
    ));
    let acquired = grant(&pool).await.unwrap();
    assert_eq!(acquired.slot_id, g1.slot_id);
    assert_eq!(
        release(&pool, &acquired).await.unwrap().state,
        SlotState::Idle
    );
    pool.shutdown().await.unwrap();

    // Real tampering must still be caught:
    // 1. Changing .cant.lock UUID fails startup with RecoveryRequired.
    let tampered_uuid = uuid::Uuid::new_v4().to_string();
    fs::write(pool_root.join(".cant.lock"), &tampered_uuid).unwrap();
    assert!(matches!(
        WorkspacePoolManager::start(
            f.store.clone(),
            f.config.pool_settings().unwrap(),
            Arc::new(VcsBackend),
        )
        .await,
        Err(PoolError::RecoveryRequired)
    ));
    fs::write(pool_root.join(".cant.lock"), &lock_uuid).unwrap();

    // 2. Recreating a slot directory (new ino/created) flags WriterUnverified.
    let backup = f.dir.path().join("slot-1-backup");
    fs::rename(&g1.path, &backup).unwrap();
    fs::create_dir(&g1.path).unwrap();
    let pool = start(&f).await;
    let slots = &pool.snapshot().repos[0].slots;
    assert!(matches!(
        slots[0].state,
        SlotState::Dirty {
            reason: DirtyReason::WriterUnverified,
            ..
        }
    ));
    assert!(matches!(
        slots[1].state,
        SlotState::Dirty {
            reason: DirtyReason::Edits,
            ..
        }
    ));
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn btrfs_reboot_dev_shift_preserves_external_git_slot_and_rejects_swap() {
    let (f, _, _root) = external_pool("detached", false);
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    put(&g.path, "base", "external-change\n");
    cmd(&g.path, "git commit -am external-change");
    let ready_before = release(&pool, &g).await.unwrap();
    assert!(matches!(ready_before.state, SlotState::ReadyToLand { .. }));
    pool.shutdown().await.unwrap();

    // Shift stored st_dev in both meta.pool_root and the external slot record.
    let db_path = f.dir.path().join("state/cant.db");
    let pool_root = f.dir.path().join("pool");
    let actual_dev = fs::symlink_metadata(&g.path).unwrap().dev();
    let old_dev = actual_dev.wrapping_add(23);
    let root_ino = fs::symlink_metadata(&pool_root).unwrap().ino();
    let lock_uuid = fs::read_to_string(pool_root.join(".cant.lock")).unwrap();
    let legacy_root = format!("{lock_uuid}:{old_dev}:{root_ino}:{}", pool_root.display());
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE meta SET value=?1 WHERE key='pool_root'",
            [&legacy_root],
        )
        .unwrap();
        let local_conn = rusqlite::Connection::open(db_path.with_file_name("local.db")).unwrap();
        let json: String = local_conn
            .query_row(
                "SELECT record_json FROM pool_slots WHERE slot_id=?1",
                [&g.slot_id.0],
                |r| r.get(0),
            )
            .unwrap();
        let mut record: SlotRecord = serde_json::from_str(&json).unwrap();
        let anchor = record.anchor.as_mut().unwrap();
        anchor.identity = anchor.identity.clone().with_dev(old_dev);
        local_conn
            .execute(
                "UPDATE pool_slots SET record_json=?1 WHERE slot_id=?2",
                rusqlite::params![serde_json::to_string(&record).unwrap(), g.slot_id.0],
            )
            .unwrap();
    }

    // Boot after simulated reboot: external slot remains ReadyToLand and can land!
    let pool = start(&f).await;
    let slot = &pool.snapshot().repos[0].slots[0];
    assert_eq!(slot.state, ready_before.state);
    assert_eq!(slot.version, ready_before.version);
    assert_eq!(
        pool.land(fence(&g, ready_before.version), ready(&ready_before))
            .await
            .unwrap()
            .state,
        SlotState::Idle
    );
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn auto_reclaim_clean_merged_slots_and_protect_unpreserved_work() {
    for kind in ["git", "no-colocate"] {
        if kind != "git" && !jj_available() {
            continue;
        }
        let (mut f, r) = init(kind);
        f.config.pool.slots = 1;
        let pool = start(&f).await;

        // 1. Commit in slot -> release (ReadyToLand) -> merge onto trunk -> refresh auto-reclaims to Idle preserving target/.
        let g = grant(&pool).await.unwrap();
        sentinel(&g.path);
        put(&g.path, "merged_one.txt", "one\n");
        if kind == "git" {
            cmd(&g.path, "git add merged_one.txt");
            cmd(&g.path, "git commit -m merged-one");
        } else {
            cmd(&g.path, "jj commit -m merged-one");
        }
        let ready_slot = release(&pool, &g).await.unwrap();
        let c1 = ready(&ready_slot);
        if kind == "git" {
            cmd(&r, &format!("git merge --ff-only {}", c1.0));
            put(&r, "upstream.txt", "after\n");
            cmd(&r, "git add upstream.txt");
            cmd(&r, "git commit -m upstream");
        } else {
            cmd(&r, &format!("jj bookmark move trunk --to {}", c1.0));
            cmd(&r, "jj new trunk");
            put(&r, "upstream.txt", "after\n");
            cmd(&r, "jj commit -m upstream");
            cmd(&r, "jj bookmark move trunk --to @-");
        }
        let reclaimed = pool.refresh(g.slot_id.clone()).await.unwrap();
        assert_eq!(
            reclaimed.state,
            SlotState::Idle,
            "{kind}: refresh auto-reclaim"
        );
        assert_eq!(reclaimed.ahead, Some(0));
        assert_eq!(get(&g.path, "target/warm"), "kept");
        assert_eq!(get(&g.path, "upstream.txt"), "after\n");

        // 2. Commit in slot -> release -> merge onto trunk -> acquire scans & auto-reclaims without manual refresh.
        let g2 = grant(&pool).await.unwrap();
        assert_eq!(g2.slot_id, g.slot_id);
        put(&g2.path, "merged_two.txt", "two\n");
        if kind == "git" {
            cmd(&g2.path, "git add merged_two.txt");
            cmd(&g2.path, "git commit -m merged-two");
        } else {
            cmd(&g2.path, "jj commit -m merged-two");
        }
        let ready2 = release(&pool, &g2).await.unwrap();
        let c2 = ready(&ready2);
        if kind == "git" {
            cmd(&r, &format!("git merge --ff-only {}", c2.0));
        } else {
            cmd(&r, &format!("jj bookmark move trunk --to {}", c2.0));
        }
        let g3 = grant(&pool).await.unwrap();
        assert_eq!(g3.slot_id, g.slot_id, "{kind}: acquire auto-reclaimed slot");
        assert_eq!(get(&g3.path, "target/warm"), "kept");

        // 3. Safety invariant: 1 unmerged commit (ahead == 1) is NEVER auto-reclaimed.
        put(&g3.path, "unmerged.txt", "keep-me\n");
        if kind == "git" {
            cmd(&g3.path, "git add unmerged.txt");
            cmd(&g3.path, "git commit -m unmerged");
        } else {
            cmd(&g3.path, "jj commit -m unmerged");
        }
        let unmerged = release(&pool, &g3).await.unwrap();
        assert!(matches!(unmerged.state, SlotState::ReadyToLand { .. }));
        assert_eq!(grant(&pool).await, Err(PoolError::Exhausted));
        let refreshed_unmerged = pool.refresh(g3.slot_id.clone()).await.unwrap();
        assert!(matches!(
            refreshed_unmerged.state,
            SlotState::ReadyToLand { .. }
        ));
        assert_eq!(get(&g3.path, "unmerged.txt"), "keep-me\n");
        pool.discard(fence(&g3, refreshed_unmerged.version), true)
            .await
            .unwrap();

        // 4. Safety invariant: 1 uncommitted/untracked file (ahead == 0) is NEVER auto-reclaimed.
        let g4 = grant(&pool).await.unwrap();
        put(&g4.path, "untracked.txt", "precious\n");
        let dirty = release(&pool, &g4).await.unwrap();
        assert_eq!(dirty_reason(&dirty.state), DirtyReason::Edits);
        assert_eq!(grant(&pool).await, Err(PoolError::Exhausted));
        let refreshed_dirty = pool.refresh(g4.slot_id.clone()).await.unwrap();
        assert_eq!(dirty_reason(&refreshed_dirty.state), DirtyReason::Edits);
        assert_eq!(get(&g4.path, "untracked.txt"), "precious\n");

        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn reset_cleans_stray_ignored_files_in_one_call_and_refuses_symlink_escape_with_path() {
    for kind in ["git", "no-colocate"] {
        if kind != "git" && !jj_available() {
            continue;
        }
        let (f, r) = init(kind);
        put(&r, ".gitignore", "/target/\n.cargo/\n**/target/\n.env\n");
        if kind == "git" {
            cmd(&r, "git add .gitignore");
            cmd(&r, "git commit -m ignore-strays");
        } else {
            cmd(&r, "jj commit -m ignore-strays");
            cmd(&r, "jj bookmark move trunk --to @-");
        }
        let pool = start(&f).await;

        // Dirty slot with stray gitignored .cargo/config.toml & nested crates/foo/target/
        // resets cleanly in ONE call while preserving root target/warm.
        let g = grant(&pool).await.unwrap();
        sentinel(&g.path);
        fs::create_dir_all(g.path.join(".cargo")).unwrap();
        put(&g.path, ".cargo/config.toml", "[build]\njobs = 2\n");
        fs::create_dir_all(g.path.join("crates/foo/target/debug")).unwrap();
        put(&g.path, "crates/foo/target/debug/artifact", "nested-cache");
        put(&g.path, "dirty.txt", "uncommitted");
        let _ = release(&pool, &g).await;
        let reviewed = pool.snapshot().repos[0].slots[0].clone();
        assert!(matches!(reviewed.state, SlotState::Dirty { .. }));

        let idle = pool
            .reset_detailed(g.slot_id.clone(), reviewed.version, true)
            .await
            .unwrap();
        assert_eq!(idle.state, SlotState::Idle, "{kind}: single-call reset");
        assert!(!g.path.join(".cargo/config.toml").exists());
        assert!(!g.path.join("crates/foo/target").exists());
        assert!(!g.path.join("dirty.txt").exists());
        assert_eq!(get(&g.path, "target/warm"), "kept");

        // ReadyToLand slot with stray .cargo/config.toml also resets in ONE call.
        let g_ready = grant(&pool).await.unwrap();
        put(&g_ready.path, "feature.txt", "work\n");
        if kind == "git" {
            cmd(&g_ready.path, "git add feature.txt");
            cmd(&g_ready.path, "git commit -m feature");
        } else {
            cmd(&g_ready.path, "jj commit -m feature");
        }
        let ready_slot = release(&pool, &g_ready).await.unwrap();
        assert!(matches!(ready_slot.state, SlotState::ReadyToLand { .. }));
        fs::create_dir_all(g_ready.path.join(".cargo")).unwrap();
        put(&g_ready.path, ".cargo/config.toml", "[build]\n");
        let idle2 = pool
            .reset_detailed(g_ready.slot_id.clone(), ready_slot.version, true)
            .await
            .unwrap();
        assert_eq!(idle2.state, SlotState::Idle);
        assert!(!g_ready.path.join(".cargo/config.toml").exists());
        assert_eq!(get(&g_ready.path, "target/warm"), "kept");

        // Symlink escaping outside slot root is refused with exact relative path in message.
        let g_sym = grant(&pool).await.unwrap();
        let outside = f.dir.path().join(format!("outside-{kind}.txt"));
        fs::write(&outside, "secret-outside").unwrap();
        put(&g_sym.path, "edit.txt", "dirty");
        let dirty_sym = release(&pool, &g_sym).await.unwrap();
        symlink(&outside, g_sym.path.join("escape_link")).unwrap();
        let err = pool
            .reset_detailed(g_sym.slot_id.clone(), dirty_sym.version, true)
            .await
            .unwrap_err();
        assert_eq!(err.code, PoolError::Unsafe, "{kind}: symlink escape code");
        let msg = err.message();
        assert!(
            msg.contains("escape_link"),
            "{kind}: expected offending path in error message, got: {msg}"
        );
        assert_eq!(fs::read_to_string(&outside).unwrap(), "secret-outside");

        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn land_target_ref_creates_fast_forwards_and_rejects_divergent_or_invalid() {
    for kind in ["git", "no-colocate", "colocate"] {
        if kind != "git" && !jj_available() {
            continue;
        }
        let (f, r) = init(kind);
        let pool = start(&f).await;
        let trunk_before = if kind == "git" {
            cmd(&r, "git rev-parse refs/heads/trunk")
        } else {
            jj_rev(&r, "trunk")
        };

        // 1. Land onto new feature branch feat/demo without touching trunk.
        let g1 = grant(&pool).await.unwrap();
        sentinel(&g1.path);
        put(&g1.path, "m1.txt", "milestone-1\n");
        if kind == "git" {
            cmd(&g1.path, "git add m1.txt");
            cmd(&g1.path, "git commit -m m1");
        } else {
            cmd(&g1.path, "jj commit -m m1");
        }
        let s1 = release(&pool, &g1).await.unwrap();
        let h1 = ready(&s1);

        // Reject invalid target_ref names before touching state.
        for bad in [
            "--evil",
            "../bad",
            "bad name",
            "",
            "refs",
            "refs/heads/feat/demo",
            "refs/tags/v1",
        ] {
            assert_eq!(
                pool.land_to(fence(&g1, s1.version), h1.clone(), Some(bad.into()))
                    .await,
                Err(PoolError::InvalidRequest),
                "{kind}: invalid target_ref {bad:?}"
            );
        }

        if kind == "git" {
            // Reject creating a target_ref that is an unborn checked-out branch in another worktree.
            let orphan_dir = f.dir.path().join("orphan-wt");
            cmd(
                &r,
                &format!(
                    "git worktree add --orphan -b feat/unborn {}",
                    orphan_dir.display()
                ),
            );
            assert_eq!(
                pool.land_to(
                    fence(&g1, s1.version),
                    h1.clone(),
                    Some("feat/unborn".into())
                )
                .await,
                Err(PoolError::Changed),
                "git: unborn checked-out target_ref must be rejected"
            );
            cmd(
                &r,
                &format!("git worktree remove --force {}", orphan_dir.display()),
            );
        }

        let s1_ver = pool.snapshot().repos[0].slots[0].version;
        let landed1 = pool
            .land_to(fence(&g1, s1_ver), h1.clone(), Some("feat/demo".into()))
            .await
            .unwrap();
        assert_eq!(landed1.state, SlotState::Idle, "{kind}: landed1 idle");
        assert_eq!(get(&g1.path, "target/warm"), "kept");
        if kind == "git" {
            assert_eq!(cmd(&r, "git rev-parse refs/heads/trunk"), trunk_before);
            assert_eq!(cmd(&r, "git rev-parse refs/heads/feat/demo"), h1.0);
        } else {
            assert_eq!(jj_rev(&r, "trunk"), trunk_before);
            assert_eq!(jj_rev(&r, "feat/demo"), h1.0);
            if kind == "colocate" {
                assert_eq!(cmd(&r, "git rev-parse refs/heads/feat/demo"), h1.0);
            }
        }

        // 2. Stack a second milestone onto existing feat/demo (fast-forward) without touching trunk.
        let g2 = pool
            .acquire(Acquire {
                repo: pool.snapshot().repos[0].id.clone(),
                base_ref: Some("feat/demo".into()),
                ..acquire()
            })
            .await
            .unwrap();
        put(&g2.path, "m2.txt", "milestone-2\n");
        if kind == "git" {
            cmd(&g2.path, "git add m2.txt");
            cmd(&g2.path, "git commit -m m2");
        } else {
            cmd(&g2.path, "jj commit -m m2");
        }
        let s2 = release(&pool, &g2).await.unwrap();
        let h2 = ready(&s2);
        let landed2 = pool
            .land_to(fence(&g2, s2.version), h2.clone(), Some("feat/demo".into()))
            .await
            .unwrap();
        assert_eq!(landed2.state, SlotState::Idle, "{kind}: landed2 idle");
        if kind == "git" {
            assert_eq!(cmd(&r, "git rev-parse refs/heads/trunk"), trunk_before);
            assert_eq!(cmd(&r, "git rev-parse refs/heads/feat/demo"), h2.0);
        } else {
            assert_eq!(jj_rev(&r, "trunk"), trunk_before);
            assert_eq!(jj_rev(&r, "feat/demo"), h2.0);
        }

        // 3. Reject non-fast-forward onto divergent feat/demo without clobbering feat/demo or trunk.
        let g3 = grant(&pool).await.unwrap();
        put(&g3.path, "divergent.txt", "diverge\n");
        if kind == "git" {
            cmd(&g3.path, "git add divergent.txt");
            cmd(&g3.path, "git commit -m divergent");
        } else {
            cmd(&g3.path, "jj commit -m divergent");
        }
        let s3 = release(&pool, &g3).await.unwrap();
        let h3 = ready(&s3);
        assert_eq!(
            pool.land_to(fence(&g3, s3.version), h3, Some("feat/demo".into()))
                .await,
            Err(PoolError::Conflict),
            "{kind}: divergent target_ref must be rejected"
        );
        if kind == "git" {
            assert_eq!(cmd(&r, "git rev-parse refs/heads/trunk"), trunk_before);
            assert_eq!(cmd(&r, "git rev-parse refs/heads/feat/demo"), h2.0);
        } else {
            assert_eq!(jj_rev(&r, "trunk"), trunk_before);
            assert_eq!(jj_rev(&r, "feat/demo"), h2.0);
        }

        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn jj_sibling_bookmark_isolation_and_concurrent_op_merge() {
    if !jj_available() {
        return;
    }
    for kind in ["no-colocate", "colocate"] {
        for action in ["land", "discard"] {
            let (mut f, r) = init(kind);
            f.config.pool.slots = 2;
            let pool = start(&f).await;

            // Acquire two slots: slot-A becomes ready_to_land, slot-B stays idle.
            let a = grant(&pool).await.unwrap();
            let b = grant(&pool).await.unwrap();
            assert_ne!(a.slot_id, b.slot_id);
            assert_eq!(release(&pool, &b).await.unwrap().state, SlotState::Idle);

            put(&a.path, "slot_a.txt", "work-a\n");
            cmd(&a.path, "jj commit -m slot-a-work");
            let ready_a = release(&pool, &a).await.unwrap();
            let head_a = ready(&ready_a);

            // Create an unrelated commit + move unrelated bookmark feat/other in the main repo.
            let base_op = jj::live(&r).await.unwrap();
            cmd(&r, "jj new trunk");
            put(&r, "unrelated.txt", "other\n");
            cmd(&r, "jj commit -m unrelated");
            cmd(&r, "jj bookmark create feat/other -r @-");

            // Also simulate a real concurrent merged operation in jj's shared op log
            // (e.g., another workspace mutating concurrently with the main repo).
            let op_before_branch = jj::live(&r).await.unwrap();
            cmd(
                &r,
                &format!("jj --at-op {base_op} bookmark create feat/concurrent -r trunk"),
            );
            // Trigger jj op-head reconciliation (creates a 2-parent merged operation).
            let _ = cmd(&r, "jj op log -n 1 -T id");
            let op_after_merge = jj::live(&r).await.unwrap();
            assert_ne!(op_after_merge, op_before_branch);

            // slot-A MUST NOT flip to dirty (unsafe) or fail observation on refresh/land/discard!
            let refreshed = pool.refresh(a.slot_id.clone()).await.unwrap();
            assert_eq!(
                ready(&refreshed),
                head_a,
                "{kind}/{action}: slot-A stayed ready_to_land"
            );
            let final_slot = if action == "land" {
                pool.land(fence(&a, refreshed.version), head_a.clone())
                    .await
                    .unwrap()
            } else {
                pool.discard(fence(&a, refreshed.version), true)
                    .await
                    .unwrap()
            };
            assert_eq!(
                final_slot.state,
                SlotState::Idle,
                "{kind}/{action}: completed cleanly"
            );

            pool.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn jj_merge_op_with_unreached_parent_preserves_unchanged_and_rejects_changed_wc() {
    if !jj_available() {
        return;
    }
    for mutate_wc in [false, true] {
        let (f, r) = init("no-colocate");
        let pool = start(&f).await;

        let g = grant(&pool).await.unwrap();
        // Record an op BEFORE the slot commits and releases (so an off-branch op
        // rooted here does NOT descend from the post-release checkpoint).
        let pre_checkpoint_op = jj::live(&r).await.unwrap();

        put(&g.path, "slot_a.txt", "work\n");
        cmd(&g.path, "jj commit -m slot-a-work");
        let ready_slot = release(&pool, &g).await.unwrap();
        let head_a = ready(&ready_slot);

        // Create a concurrent branch from `pre_checkpoint_op` (unreached by checkpoint)
        // that merges with the post-release op (`reached_parents.len() == 1 < parents.len() == 2`).
        if mutate_wc {
            cmd(
                &g.path,
                &format!("jj --at-op {pre_checkpoint_op} describe -m hijacked-unreached"),
            );
        } else {
            cmd(
                &r,
                &format!("jj --at-op {pre_checkpoint_op} bookmark create feat/pre -r trunk"),
            );
        }
        // Trigger jj op-head reconciliation (produces a 2-parent merge op whose
        // second parent did not descend from `ready_slot`'s verified checkpoint).
        let _ = cmd(&r, "jj op log -n 1 -T id");

        let refreshed = pool.refresh(g.slot_id.clone()).await.unwrap();
        if mutate_wc {
            assert_eq!(
                dirty_reason(&refreshed.state),
                DirtyReason::Unsafe,
                "merge op with unreached parent that altered @ must fail closed to Unsafe"
            );
        } else {
            assert_eq!(
                ready(&refreshed),
                head_a,
                "merge op with unreached parent leaving @ unchanged must stay ReadyToLand"
            );
        }

        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn jj_clean_merged_slot_stays_idle_across_restart_and_first_refresh() {
    if !jj_available() {
        return;
    }
    let (f, r) = init("no-colocate");
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    let p = &g.path;
    sentinel(p);
    put(p, "merged.txt", "shipped\n");
    cmd(p, "jj commit -m shipped");
    let s = release(&pool, &g).await.unwrap();
    let merged_head = ready(&s);

    // Externally advance trunk to the released slot's commit before daemon restart.
    cmd(
        &r,
        &format!("jj bookmark move trunk --to {}", merged_head.0),
    );
    assert_eq!(jj_rev(&r, "trunk"), merged_head.0);

    // Restart pool (runs boot recovery) and immediately refresh.
    pool.shutdown().await.unwrap();
    let pool = start(&f).await;
    let recovered = &pool.snapshot().repos[0].slots[0];
    assert_eq!(recovered.state, SlotState::Idle);
    assert_eq!(f.record().anchor.unwrap().expected_head, merged_head);

    let refreshed = pool.refresh(g.slot_id.clone()).await.unwrap();
    assert_eq!(
        refreshed.state,
        SlotState::Idle,
        "first refresh after restart must keep clean merged jj slot Idle, not Dirty(Unsafe)"
    );

    let next = grant(&pool).await.unwrap();
    assert_eq!(next.path, *p);
    assert_eq!(next.base_rev, merged_head);
    assert_eq!(get(p, "merged.txt"), "shipped\n");
    assert_eq!(get(p, "target/warm"), "kept");
    pool.shutdown().await.unwrap();
}

fn external() -> Claimant {
    Claimant::External {
        client: "test".into(),
        run_id: uuid::Uuid::new_v4().to_string(),
        ttl_ms: 60_000,
    }
}

#[tokio::test]
async fn resilient_boot_skips_missing_repo_and_prunes_idle_orphans_while_preserving_unlanded() {
    let (mut f, r) = init("git");
    // Create a second repo whose idle slot will become an orphan, and a third whose ready slot stays preserved.
    let idle_orphan_repo = f.dir.path().join("orphan-idle");
    fs::create_dir(&idle_orphan_repo).unwrap();
    cmd(&idle_orphan_repo, "git init -b main");
    cmd(&idle_orphan_repo, "git config user.name test");
    cmd(&idle_orphan_repo, "git config user.email test@example.com");
    put(&idle_orphan_repo, "a.txt", "1\n");
    cmd(&idle_orphan_repo, "git add a.txt");
    cmd(&idle_orphan_repo, "git commit -m init");
    let idle_orphan_canon = idle_orphan_repo.canonicalize().unwrap();

    let dirty_orphan_repo = f.dir.path().join("orphan-dirty");
    fs::create_dir(&dirty_orphan_repo).unwrap();
    cmd(&dirty_orphan_repo, "git init -b main");
    cmd(&dirty_orphan_repo, "git config user.name test");
    cmd(&dirty_orphan_repo, "git config user.email test@example.com");
    put(&dirty_orphan_repo, "b.txt", "1\n");
    cmd(&dirty_orphan_repo, "git add b.txt");
    cmd(&dirty_orphan_repo, "git commit -m init");
    let dirty_orphan_canon = dirty_orphan_repo.canonicalize().unwrap();

    f.config
        .pool
        .repos
        .insert(idle_orphan_canon.clone(), RepoPoolConfig::default());
    f.config
        .pool
        .repos
        .insert(dirty_orphan_canon.clone(), RepoPoolConfig::default());
    let pool = start(&f).await;

    // Allocate an idle slot in idle_orphan_repo (acquire then release with 0 commits -> Idle).
    let idle_repo_id = pool
        .snapshot()
        .repos
        .iter()
        .find(|x| x.repo == idle_orphan_canon)
        .unwrap()
        .id
        .clone();
    let g_idle = pool
        .acquire(Acquire {
            repo: idle_repo_id,
            claimant: external(),
            task: "noop".into(),
            base_ref: None,
        })
        .await
        .unwrap();
    let s_idle = release(&pool, &g_idle).await.unwrap();
    assert_eq!(s_idle.state, SlotState::Idle);

    // Allocate a ReadyToLand slot in dirty_orphan_repo (1 unlanded commit).
    let dirty_repo_id = pool
        .snapshot()
        .repos
        .iter()
        .find(|x| x.repo == dirty_orphan_canon)
        .unwrap()
        .id
        .clone();
    let g_dirty = pool
        .acquire(Acquire {
            repo: dirty_repo_id,
            claimant: external(),
            task: "unlanded".into(),
            base_ref: None,
        })
        .await
        .unwrap();
    put(&g_dirty.path, "work.txt", "keep me\n");
    cmd(&g_dirty.path, "git add work.txt");
    cmd(&g_dirty.path, "git commit -m work");
    let s_dirty = release(&pool, &g_dirty).await.unwrap();
    assert!(matches!(s_dirty.state, SlotState::ReadyToLand { .. }));

    pool.shutdown().await.unwrap();

    // Now remove both orphan repos from config and add a non-existent path.
    f.config.pool.repos.remove(&idle_orphan_canon);
    f.config.pool.repos.remove(&dirty_orphan_canon);
    let missing_path = f.dir.path().join("deleted-repo");
    f.config
        .pool
        .repos
        .insert(missing_path.clone(), RepoPoolConfig::default());

    let resilient = f.config.pool_settings_resilient().unwrap();
    let pool = WorkspacePoolManager::start(f.store.clone(), resilient, Arc::new(VcsBackend))
        .await
        .unwrap();
    let snap = pool.snapshot();
    // Healthy repo still boots and works cleanly!
    assert_eq!(snap.repos.len(), 1);
    assert_eq!(snap.repos[0].repo, r);
    // Missing repo + non-idle orphan repo are reported in unavailable_repos; idle orphan was pruned!
    assert!(
        snap.unavailable_repos
            .iter()
            .any(|u| u.repo == missing_path),
        "expected missing_path in unavailable_repos: {:?}",
        snap.unavailable_repos
    );
    assert!(
        snap.unavailable_repos
            .iter()
            .any(|u| u.repo == dirty_orphan_canon),
        "expected unlanded orphan in unavailable_repos: {:?}",
        snap.unavailable_repos
    );
    assert!(
        !snap
            .unavailable_repos
            .iter()
            .any(|u| u.repo == idle_orphan_canon),
        "idle orphan should be cleanly pruned: {:?}",
        snap.unavailable_repos
    );
    // Healthy repo acquires cleanly.
    let g = grant(&pool).await.unwrap();
    let _ = release(&pool, &g).await.unwrap();

    // Live re-enroll of the unlanded orphan repo recovers its preserved ReadyToLand slot from local.db!
    let reenrolled = pool
        .upsert_repo_detailed(dirty_orphan_canon.clone(), Some(2), None, None, None, None)
        .await
        .unwrap();
    let recovered = reenrolled
        .repos
        .iter()
        .find(|x| x.repo == dirty_orphan_canon)
        .expect("re-enrolled repo present");
    assert!(
        recovered
            .slots
            .iter()
            .any(|s| matches!(s.state, SlotState::ReadyToLand { .. })),
        "preserved ReadyToLand slot must be recovered on live re-enroll: {:?}",
        recovered.slots
    );
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn live_repo_crud_slot_edit_diff_remove_and_sequential_parallel_land() {
    for kind in ["git", "no-colocate"] {
        if kind == "no-colocate" && !jj_available() {
            continue;
        }
        let (mut f, r) = init(kind);
        let cfg_dir = f.dir.path().join("cfg");
        fs::create_dir_all(&cfg_dir).unwrap();
        let cfg_path = cfg_dir.join("config.json");
        f.config.loaded_from = Some(cfg_path.clone());
        f.config.pool.repos.clear();
        f.config.save_to(&cfg_path).unwrap();

        let settings = f.config.pool_settings_resilient().unwrap();
        let pool = WorkspacePoolManager::start(f.store.clone(), settings, Arc::new(VcsBackend))
            .await
            .unwrap();
        assert!(pool.snapshot().repos.is_empty());

        // 1. Live UpsertRepo enrolls repo without restart and persists to config.json.
        let snap = pool
            .upsert_repo_detailed(r.clone(), Some(3), None, Some(SccacheMode::Off), None, None)
            .await
            .unwrap();
        assert_eq!(snap.repos.len(), 1);
        assert_eq!(snap.repos[0].limit, 3);
        assert_eq!(snap.repos[0].sccache, Some(SccacheMode::Off));
        let repo_id = snap.repos[0].id.clone();

        // Live edit of repo settings (slots 3 -> 4).
        let snap = pool
            .upsert_repo_detailed(r.clone(), Some(4), None, None, None, None)
            .await
            .unwrap();
        assert_eq!(snap.repos[0].limit, 4);
        let reloaded = CantConfig::load_from(&cfg_path);
        assert_eq!(reloaded.pool.repos[&r].slots, Some(4));

        // 2. Acquire two parallel slots and commit non-overlapping changes in each.
        let g1 = pool
            .acquire(Acquire {
                repo: repo_id.clone(),
                claimant: external(),
                task: "slot one".into(),
                base_ref: None,
            })
            .await
            .unwrap();
        let g2 = pool
            .acquire(Acquire {
                repo: repo_id.clone(),
                claimant: external(),
                task: "slot two".into(),
                base_ref: None,
            })
            .await
            .unwrap();

        put(&g1.path, "one.txt", "hello one\n");
        put(&g2.path, "two.txt", "hello two\n");
        if kind == "git" {
            cmd(&g1.path, "git add one.txt");
            cmd(&g1.path, "git commit -m one");
            cmd(&g2.path, "git add two.txt");
            cmd(&g2.path, "git commit -m two");
        } else {
            cmd(&g1.path, "jj commit -m one");
            cmd(&g2.path, "jj commit -m two");
        }

        // 3. Diff peek works while Leased without mutating version, and respects maxBytes.
        let v1_before = pool.snapshot().repos[0]
            .slots
            .iter()
            .find(|s| s.id == g1.slot_id)
            .unwrap()
            .version;
        let diff_full = pool
            .diff_slot_detailed(g1.slot_id.clone(), None)
            .await
            .unwrap();
        assert!(
            diff_full.stat.contains("one.txt"),
            "stat={}",
            diff_full.stat
        );
        assert!(
            diff_full.diff.contains("hello one"),
            "diff={}",
            diff_full.diff
        );
        assert!(!diff_full.truncated);

        // 4. EditSlot updates task label at reviewed version, rejects stale version, and rejects
        // base_ref changes while Leased without dropping the lease.
        assert_eq!(
            pool.edit_slot_detailed(
                g1.slot_id.clone(),
                v1_before,
                None,
                Some("other-ref".into()),
            )
            .await
            .unwrap_err()
            .code,
            PoolError::Busy
        );
        let edited = pool
            .edit_slot_detailed(
                g1.slot_id.clone(),
                v1_before,
                Some("renamed task".into()),
                None,
            )
            .await
            .unwrap();
        assert_eq!(edited.version, SlotVersion(v1_before.0 + 1));
        assert!(matches!(&edited.state, SlotState::Leased { task, .. } if task == "renamed task"));
        assert_eq!(
            pool.edit_slot_detailed(g1.slot_id.clone(), v1_before, Some("stale".into()), None)
                .await
                .unwrap_err()
                .code,
            PoolError::Changed
        );

        // 5. Operator admin release without leaseId transitions both to ReadyToLand.
        let s1 = pool
            .release_admin(g1.slot_id.clone(), WriterStatus::Quiescent)
            .await
            .unwrap();
        let s1 = pool
            .edit_slot_detailed(
                g1.slot_id.clone(),
                s1.version,
                Some("ready task".into()),
                Some("trunk".into()),
            )
            .await
            .unwrap();
        assert!(matches!(
            &s1.state,
            SlotState::ReadyToLand { task, .. } if task == "ready task"
        ));
        let s2 = pool
            .release_admin(g2.slot_id.clone(), WriterStatus::Quiescent)
            .await
            .unwrap();
        let h1 = ready(&s1);
        let h2 = ready(&s2);

        // 6. Land slot-1, then IMMEDIATELY land slot-2 at its pre-slot-1 version (seamless restack!).
        let landed1 = pool
            .cleanup_external_detailed(g1.slot_id.clone(), s1.version, Some((h1, None)))
            .await
            .unwrap();
        assert_eq!(landed1.state, SlotState::Idle);

        let landed2 = pool
            .cleanup_external_detailed(g2.slot_id.clone(), s2.version, Some((h2, None)))
            .await
            .unwrap();
        assert_eq!(landed2.state, SlotState::Idle);
        if kind == "git" {
            assert_eq!(get(&r, "one.txt"), "hello one\n");
            assert_eq!(get(&r, "two.txt"), "hello two\n");
        } else {
            assert_eq!(cmd(&r, "jj file show -r trunk one.txt"), "hello one");
            assert_eq!(cmd(&r, "jj file show -r trunk two.txt"), "hello two");
        }

        // 7. RemoveSlot deletes idle slot checkout from disk + local.db.
        let p2 = g2.path.clone();
        assert!(p2.exists());
        let after_rm_slot = pool
            .remove_slot_detailed(g2.slot_id.clone(), landed2.version, true)
            .await
            .unwrap();
        assert!(
            !p2.exists(),
            "removed slot directory must be deleted from disk"
        );
        assert_eq!(after_rm_slot.repos[0].slots.len(), 1);

        // 8. RemoveRepo refuses when a slot is Leased, then succeeds with prune_disk when all idle.
        let g_busy = pool
            .acquire(Acquire {
                repo: repo_id.clone(),
                claimant: external(),
                task: "busy check".into(),
                base_ref: None,
            })
            .await
            .unwrap();
        assert_eq!(
            pool.remove_repo_detailed(r.clone(), true)
                .await
                .unwrap_err()
                .code,
            PoolError::Busy
        );
        let _ = pool
            .release_admin(g_busy.slot_id.clone(), WriterStatus::Quiescent)
            .await
            .unwrap();
        let p1 = g1.path.clone();
        let after_rm_repo = pool.remove_repo_detailed(r.clone(), true).await.unwrap();
        assert!(after_rm_repo.repos.is_empty());
        assert!(
            !p1.exists(),
            "prune_disk must delete remaining idle slot checkouts"
        );
        assert!(!CantConfig::load_from(&cfg_path).pool.repos.contains_key(&r));

        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn jj_repo_with_per_repo_config_id_boots_and_acquires_without_enotdir() {
    if !jj_available() {
        return;
    }
    let (f, r) = init("no-colocate");
    // Modern jj (>=0.47) writes .jj/repo/config-id and looks up $XDG_CONFIG_HOME/jj/repos/<id>.
    // Simulate a repo initialized under a real user HOME so vcs::execute cannot rely on HOME=/dev/null.
    fs::write(r.join(".jj/repo/config-id"), "0123456789abcdef0123").unwrap();

    let pool = start(&f).await;
    assert_eq!(pool.snapshot().repos.len(), 1);
    assert!(pool.snapshot().unavailable_repos.is_empty());

    let g = grant(&pool).await.unwrap();
    put(&g.path, "jj_cfg.txt", "ok\n");
    let user_home = tempfile::tempdir().unwrap();
    let out = std::process::Command::new("jj")
        .args(["commit", "-m", "jj-config-id"])
        .current_dir(&g.path)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .envs([
            ("HOME", user_home.path().to_str().unwrap()),
            (
                "XDG_CONFIG_HOME",
                user_home.path().join("cfg").to_str().unwrap(),
            ),
            ("JJ_CONFIG", "/dev/null"),
            ("JJ_USER", "Demo"),
            ("JJ_EMAIL", "demo@example.com"),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "jj commit failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let diff = pool
        .diff_slot_detailed(g.slot_id.clone(), None)
        .await
        .unwrap();
    assert!(diff.stat.contains("jj_cfg.txt"), "stat={}", diff.stat);
    let s = release(&pool, &g).await.unwrap();
    let landed = pool.land(fence(&g, s.version), ready(&s)).await.unwrap();
    assert_eq!(landed.state, SlotState::Idle);
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn ignored_node_modules_release_and_reset_without_following_links() {
    for kind in ["git", "no-colocate"] {
        if kind != "git" && !jj_available() {
            continue;
        }
        let (f, r) = init(kind);
        let runner = "crates/demo/runner";
        fs::create_dir_all(r.join(runner)).unwrap();
        put(&r.join(runner), ".gitignore", "node_modules/\n");
        if kind == "git" {
            cmd(&r, "git add .");
            cmd(&r, "git commit -m runner");
        } else {
            cmd(&r, "jj commit -m runner");
            cmd(&r, "jj bookmark move trunk --to @-");
        }
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let deps = g.path.join(runner).join("node_modules");
        fs::create_dir_all(deps.join(".bin")).unwrap();
        fs::create_dir_all(deps.join("typescript/bin")).unwrap();
        // Bun hardlinks the package from its store when on the same filesystem.
        let store = f.dir.path().join("store");
        fs::write(&store, "compiler").unwrap();
        fs::hard_link(&store, deps.join("typescript/bin/tsc")).unwrap();
        symlink("../typescript/bin/tsc", deps.join(".bin/tsc")).unwrap();
        put(&g.path, "base", "change\n");
        cmd(
            &g.path,
            if kind == "git" {
                "git commit -am change"
            } else {
                "jj commit -m change"
            },
        );
        let released = release(&pool, &g).await.unwrap();
        ready(&released);
        let reset = pool
            .reset(g.slot_id.clone(), released.version, true)
            .await
            .unwrap();
        assert_eq!(reset.state, SlotState::Idle);
        assert!(!deps.exists());
        assert_eq!(fs::read_to_string(&store).unwrap(), "compiler");
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn node_modules_exception_rejects_escapes_and_unmanaged_links() {
    let (f, r) = init("git");
    put(&r, ".gitignore", "/ignored/node_modules/\n");
    cmd(&r, "git commit -am ignore");
    let pool = start(&f).await;
    let g = grant(&pool).await.unwrap();
    let deps = g.path.join("ignored/node_modules");
    fs::create_dir_all(deps.join(".bin")).unwrap();
    let outside = f.dir.path().join("outside");
    let depth = deps
        .join(".bin")
        .strip_prefix(f.dir.path())
        .unwrap()
        .components()
        .count();
    let escape = PathBuf::from("../".repeat(depth)).join("outside");
    fs::write(&outside, "untouched").unwrap();
    let link = deps.join(".bin/escape");
    symlink(&escape, &link).unwrap();
    assert_eq!(fs::read_to_string(&link).unwrap(), "untouched");
    assert_eq!(release(&pool, &g).await, Err(PoolError::Changed));
    assert_eq!(
        dirty_reason(&pool.snapshot().repos[0].slots[0].state),
        DirtyReason::Unsafe
    );
    fs::remove_file(&link).unwrap();
    put(&deps, "file", "keep until validation succeeds");
    symlink("file", deps.join("alias")).unwrap();
    let unignored = g.path.join("node_modules");
    fs::create_dir(&unignored).unwrap();
    put(&unignored, "file", "not ignored");
    for (path, target) in [
        (link.clone(), outside.as_path()),
        (link.clone(), escape.as_path()),
        (link.clone(), Path::new("../missing")),
        (link.clone(), Path::new("../file/")),
        (link.clone(), Path::new(".")),
        (link.clone(), Path::new("..")),
        (link.clone(), Path::new("../alias")),
        (link.clone(), Path::new("../alias/../file")),
        (deps.join(".git"), Path::new("file")),
        (deps.join(".jj"), Path::new("file")),
        (unignored.join("link"), Path::new("file")),
    ] {
        symlink(target, &path).unwrap();
        let version = pool.snapshot().repos[0].slots[0].version;
        assert_eq!(
            pool.reset(g.slot_id.clone(), version, true).await,
            Err(PoolError::Unsafe),
            "{path:?} -> {target:?}"
        );
        assert!(path.is_symlink());
        assert!(deps.join("file").exists());
        assert_eq!(fs::read_to_string(&outside).unwrap(), "untouched");
        fs::remove_file(path).unwrap();
    }
    // Even a direct, in-tree link cannot use the exception once staged.
    cmd(&g.path, "git add -f ignored/node_modules/alias");
    let version = pool.snapshot().repos[0].slots[0].version;
    assert_eq!(
        pool.reset(g.slot_id.clone(), version, true).await,
        Err(PoolError::Unsafe)
    );
    assert!(deps.join("alias").is_symlink());
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn jj_never_snapshots_node_modules_when_only_the_branch_ignores_them() {
    if !jj_available() {
        return;
    }
    for land in [false, true] {
        let (f, r) = init("colocate");
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let runner = g.path.join("crates/demo/runner");
        let deps = runner.join("node_modules");
        fs::create_dir_all(deps.join(".bin")).unwrap();
        put(&runner, ".gitignore", "node_modules/\n");
        cmd(&g.path, "jj commit -m runner");
        put(
            f.dir.path(),
            "package",
            "package bytes outside the shared store",
        );
        fs::hard_link(f.dir.path().join("package"), deps.join("tool")).unwrap();
        symlink("../tool", deps.join(".bin/tool")).unwrap();
        let blob = cmd(&r, "git hash-object --no-filters ../package");
        let slot = release(&pool, &g).await.unwrap();
        let head = ready(&slot);
        let op = jj::live(&g.path).await.unwrap();
        let result = if land {
            pool.land_to(fence(&g, slot.version), head, Some("feat/runner".into()))
                .await
        } else {
            pool.discard(fence(&g, slot.version), true).await
        };
        // Checking @ alone would miss a transient snapshot left in the store.
        assert_eq!(
            vcs::run(&r, Vcs::Git, &["cat-file", "-e", &blob])
                .await
                .unwrap()
                .code,
            1
        );
        assert_eq!(result, Err(PoolError::Unsafe));
        assert_eq!(jj::live(&g.path).await.unwrap(), op);
        assert!(deps.join(".bin/tool").is_symlink());
        let version = pool.snapshot().repos[0].slots[0].version;
        assert_eq!(
            pool.reset(g.slot_id.clone(), version, true)
                .await
                .unwrap()
                .state,
            SlotState::Idle
        );
        assert!(!deps.exists());
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn blood_warm_cache_with_cas_hardlinks_lands_and_resets_safely() {
    for kind in ["git", "no-colocate"] {
        if kind == "no-colocate" && !jj_available() {
            continue;
        }
        let (f, r) = init(kind);
        put(&r, ".gitignore", "/target/\n.blood/\n");
        fs::create_dir_all(r.join("clients/blood")).unwrap();
        put(&r, "clients/blood/.gitignore", ".blood/\n");
        put(&r, "clients/blood/lib.blood", "fn ok() {}\n");
        if kind == "git" {
            cmd(
                &r,
                "git add .gitignore clients/blood/.gitignore clients/blood/lib.blood",
            );
            cmd(&r, "git commit -m add-blood-pkg");
        } else {
            cmd(&r, "jj commit -m add-blood-pkg");
            cmd(&r, "jj bookmark move trunk --to @-");
        }

        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let p = &g.path;

        // Simulate Blood CAS hardlinked build cache at both repo root and nested package.
        let external_cas = f.dir.path().join(format!("blood-cas-{kind}"));
        fs::write(&external_cas, "shared-cas-blob").unwrap();
        fs::create_dir_all(p.join(".blood/store/k2")).unwrap();
        fs::hard_link(&external_cas, p.join(".blood/store/k2/backing")).unwrap();
        fs::create_dir_all(p.join("clients/blood/.blood/store/k2")).unwrap();
        fs::hard_link(
            &external_cas,
            p.join("clients/blood/.blood/store/k2/backing"),
        )
        .unwrap();

        // 1. Clean commit lands smoothly despite nlink>1 files inside both .blood/ caches.
        put(p, "clients/blood/lib.blood", "fn ok() { 1 }\n");
        if kind == "git" {
            cmd(p, "git commit -am blood-change");
        } else {
            cmd(p, "jj commit -m blood-change");
        }
        let s = release(&pool, &g).await.unwrap();
        assert!(
            matches!(s.state, SlotState::ReadyToLand { .. }),
            "{kind}: expected ReadyToLand, got {:?}",
            s.state
        );
        let landed = pool.land(fence(&g, s.version), ready(&s)).await.unwrap();
        assert_eq!(landed.state, SlotState::Idle);
        assert!(p.join(".blood/store/k2/backing").exists());
        assert!(p.join("clients/blood/.blood/store/k2/backing").exists());
        assert_eq!(
            fs::read_to_string(&external_cas).unwrap(),
            "shared-cas-blob"
        );

        // 2. Dirty slot with an orphaned nested pkg/.blood/ (hardlinked CAS) resets cleanly
        // without touching external_cas, while preserving tracked packages' warm .blood/.
        let g2 = grant(&pool).await.unwrap();
        put(p, "stray.txt", "remove me");
        fs::create_dir_all(p.join("orphan-pkg/.blood/store")).unwrap();
        fs::hard_link(&external_cas, p.join("orphan-pkg/.blood/store/blob")).unwrap();
        let dirty = release(&pool, &g2).await.unwrap();
        let reset = pool
            .reset(g2.slot_id.clone(), dirty.version, true)
            .await
            .unwrap();
        assert_eq!(reset.state, SlotState::Idle);
        assert!(!p.join("stray.txt").exists());
        assert!(
            !p.join("orphan-pkg").exists(),
            "orphaned nested .blood/ must be purged"
        );
        assert!(p.join(".blood/store/k2/backing").exists());
        assert!(p.join("clients/blood/.blood/store/k2/backing").exists());
        assert_eq!(
            fs::read_to_string(&external_cas).unwrap(),
            "shared-cas-blob"
        );

        // 3. Hardlinks OUTSIDE .blood/ are STILL rejected on both release and reset!
        let g3 = grant(&pool).await.unwrap();
        fs::hard_link(&external_cas, p.join("escaped-hardlink")).unwrap();
        assert_eq!(release(&pool, &g3).await, Err(PoolError::Changed));
        let unsafe_slot = &pool.snapshot().repos[0].slots[0];
        assert_eq!(dirty_reason(&unsafe_slot.state), DirtyReason::Unsafe);
        assert_eq!(
            pool.reset(g3.slot_id.clone(), unsafe_slot.version, true)
                .await,
            Err(PoolError::Unsafe)
        );
        fs::remove_file(p.join("escaped-hardlink")).unwrap();
        let ver_now = pool.snapshot().repos[0].slots[0].version;
        let recovered = pool.reset(g3.slot_id.clone(), ver_now, true).await.unwrap();
        assert_eq!(recovered.state, SlotState::Idle);

        // 4. Symlinked .blood/ is STILL rejected!
        let g4 = grant(&pool).await.unwrap();
        fs::remove_dir_all(p.join(".blood")).unwrap();
        symlink(f.dir.path(), p.join(".blood")).unwrap();
        assert_eq!(release(&pool, &g4).await, Err(PoolError::Changed));
        let sym_slot = &pool.snapshot().repos[0].slots[0];
        assert_eq!(dirty_reason(&sym_slot.state), DirtyReason::Unsafe);
        assert_eq!(
            pool.reset(g4.slot_id.clone(), sym_slot.version, true).await,
            Err(PoolError::Unsafe)
        );
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn git_reflog_prefix_compaction_lands_while_rewrites_and_anchor_wipes_stay_unsafe() {
    let (f, r) = init("git");
    let pool = start(&f).await;

    // Seed several historical reflog entries in slot-1 before our test lease.
    for i in 0..3 {
        let g = grant(&pool).await.unwrap();
        put(&g.path, "seed.txt", &format!("seed-{i}\n"));
        cmd(&g.path, "git add seed.txt");
        cmd(&g.path, &format!("git commit -m seed-{i}"));
        let s = release(&pool, &g).await.unwrap();
        let _ = pool.land(fence(&g, s.version), ready(&s)).await.unwrap();
    }

    let git_log_path = |slot_path: &Path| {
        let gitfile = fs::read_to_string(slot_path.join(".git")).unwrap();
        PathBuf::from(gitfile.trim().strip_prefix("gitdir:").unwrap().trim()).join("logs/HEAD")
    };

    // 1. Simulate `git gc --auto` / `reflog expire` dropping old pre-lease lines from the top
    // of logs/HEAD while keeping the anchor line + post-lease commits intact -> lands cleanly!
    let g = grant(&pool).await.unwrap();
    put(&g.path, "feat.txt", "compacted\n");
    cmd(&g.path, "git add feat.txt");
    cmd(&g.path, "git commit -m feat-after-compaction");
    let log_path = git_log_path(&g.path);
    let full_log = fs::read_to_string(&log_path).unwrap();
    let lines: Vec<&str> = full_log.lines().collect();
    assert!(lines.len() >= 4, "expected prior reflog history");
    // Drop the oldest 2 pre-lease entries, keeping the anchor line and new commit line.
    let compacted = format!("{}\n", lines[2..].join("\n"));
    fs::write(&log_path, &compacted).unwrap();

    let s = release(&pool, &g).await.unwrap();
    assert!(
        matches!(s.state, SlotState::ReadyToLand { .. }),
        "got {:?}",
        s.state
    );
    let landed = pool.land(fence(&g, s.version), ready(&s)).await.unwrap();
    assert_eq!(landed.state, SlotState::Idle);
    assert_eq!(get(&r, "feat.txt"), "compacted\n");

    // 2. Non-commit rewrite (`git reset --hard HEAD^`) AFTER anchor line is STILL rejected even
    // if pre-lease entries were compacted!
    let g2 = grant(&pool).await.unwrap();
    put(&g2.path, "bad.txt", "side\n");
    cmd(&g2.path, "git add bad.txt");
    cmd(&g2.path, "git commit -m side");
    cmd(&g2.path, "git reset --hard HEAD^");
    let full_log2 = fs::read_to_string(&log_path).unwrap();
    let lines2: Vec<&str> = full_log2.lines().collect();
    fs::write(&log_path, format!("{}\n", lines2[1..].join("\n"))).unwrap();
    assert_eq!(release(&pool, &g2).await, Err(PoolError::Changed));
    let dirty2 = &pool.snapshot().repos[0].slots[0];
    assert_eq!(dirty_reason(&dirty2.state), DirtyReason::Unsafe);
    let _ = pool
        .reset(g2.slot_id.clone(), dirty2.version, true)
        .await
        .unwrap();

    // 3. Wiping the anchor line itself (e.g., `reflog expire --expire=now`) is STILL rejected!
    let g3 = grant(&pool).await.unwrap();
    put(&g3.path, "wiped.txt", "gone\n");
    cmd(&g3.path, "git add wiped.txt");
    cmd(&g3.path, "git commit -m wiped-anchor");
    let full_log3 = fs::read_to_string(&log_path).unwrap();
    let last_only = format!("{}\n", full_log3.lines().last().unwrap());
    fs::write(&log_path, last_only).unwrap();
    assert_eq!(release(&pool, &g3).await, Err(PoolError::Changed));
    let dirty3 = &pool.snapshot().repos[0].slots[0];
    assert_eq!(dirty_reason(&dirty3.state), DirtyReason::Unsafe);
    let _ = pool
        .reset(g3.slot_id.clone(), dirty3.version, true)
        .await
        .unwrap();

    // 4. Reflog prefix compaction while IDLE must keep the slot Idle (not Dirty(Drift))
    // and roll the persisted anchor cursor so the next lease succeeds!
    let full_idle = fs::read_to_string(&log_path).unwrap();
    let idle_lines: Vec<&str> = full_idle.lines().collect();
    assert!(idle_lines.len() >= 2);
    fs::write(&log_path, format!("{}\n", idle_lines[1..].join("\n"))).unwrap();
    let refreshed_idle = pool.refresh(g3.slot_id.clone()).await.unwrap();
    assert_eq!(refreshed_idle.state, SlotState::Idle);

    // 5. Reflog prefix compaction between `release` and `land` (ReadyToLand) must still land!
    // First land one commit so logs/HEAD naturally has a pre-anchor entry to compact.
    let g_seed = grant(&pool).await.unwrap();
    put(&g_seed.path, "seed.txt", "seed\n");
    cmd(&g_seed.path, "git add seed.txt");
    cmd(&g_seed.path, "git commit -m seed-pre-anchor");
    let seed_ready = release(&pool, &g_seed).await.unwrap();
    let _ = pool
        .land(fence(&g_seed, seed_ready.version), ready(&seed_ready))
        .await
        .unwrap();

    let g4 = grant(&pool).await.unwrap();
    put(&g4.path, "post-release.txt", "still-lands\n");
    cmd(&g4.path, "git add post-release.txt");
    cmd(&g4.path, "git commit -m post-release-compaction");
    let ready_slot = release(&pool, &g4).await.unwrap();
    let ready_head = ready(&ready_slot);
    let full_ready = fs::read_to_string(&log_path).unwrap();
    let ready_lines: Vec<&str> = full_ready.lines().collect();
    assert!(ready_lines.len() >= 3);
    fs::write(&log_path, format!("{}\n", ready_lines[1..].join("\n"))).unwrap();
    let landed4 = pool
        .land(fence(&g4, ready_slot.version), ready_head)
        .await
        .unwrap();
    assert_eq!(landed4.state, SlotState::Idle);
    assert_eq!(get(&r, "post-release.txt"), "still-lands\n");

    pool.shutdown().await.unwrap();

    // 6. Legacy 2-part `{len}:{hash}` cursor in local.db upgrades seamlessly to 3-part on boot
    // without marking an Idle Git slot Dirty(Drift)!
    let local_db = f.dir.path().join("state/local.db");
    {
        let local_conn = rusqlite::Connection::open(&local_db).unwrap();
        let json: String = local_conn
            .query_row(
                "SELECT record_json FROM pool_slots WHERE slot_id=?1",
                [&g4.slot_id.0],
                |r| r.get(0),
            )
            .unwrap();
        let mut legacy: SlotRecord = serde_json::from_str(&json).unwrap();
        let strip_tail = |c: &str| {
            let mut parts = c.split(':');
            format!("{}:{}", parts.next().unwrap(), parts.next().unwrap())
        };
        if let Some(a) = legacy.anchor.as_mut() {
            a.cursor = strip_tail(&a.cursor);
        }
        if let Some(o) = legacy.observed.as_mut() {
            o.cursor = strip_tail(&o.cursor);
        }
        local_conn
            .execute(
                "UPDATE pool_slots SET record_json=?1 WHERE slot_id=?2",
                rusqlite::params![serde_json::to_string(&legacy).unwrap(), g4.slot_id.0],
            )
            .unwrap();
    }
    let pool_restarted = start(&f).await;
    let booted_slot = &pool_restarted.snapshot().repos[0].slots[0];
    assert_eq!(
        booted_slot.state,
        SlotState::Idle,
        "legacy 2-part cursor must boot Idle, got {:?}",
        booted_slot.state
    );
    // Confirm the persisted anchor cursor was upgraded to 3-part on boot.
    {
        let local_conn = rusqlite::Connection::open(&local_db).unwrap();
        let json: String = local_conn
            .query_row(
                "SELECT record_json FROM pool_slots WHERE slot_id=?1",
                [&g4.slot_id.0],
                |r| r.get(0),
            )
            .unwrap();
        let upgraded: SlotRecord = serde_json::from_str(&json).unwrap();
        assert_eq!(
            upgraded.anchor.as_ref().unwrap().cursor.split(':').count(),
            3
        );
    }
    let g5 = grant(&pool_restarted).await.unwrap();
    assert_eq!(
        release(&pool_restarted, &g5).await.unwrap().state,
        SlotState::Idle
    );
    pool_restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn reset_purges_branch_added_blood_cache_without_root_gitignore_and_validates_atomically() {
    for kind in ["git", "no-colocate"] {
        if kind == "no-colocate" && !jj_available() {
            continue;
        }
        // Repo WITHOUT `.blood/` in root `.gitignore` (e.g., `cant` before `clients/blood/` existed).
        let (f, _r) = init(kind);
        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let p = &g.path;
        let external_cas = f.dir.path().join(format!("branch-cas-{kind}"));
        fs::write(&external_cas, "keep-cas").unwrap();

        // Branch commit adds `clients/blood/` + package-local `.gitignore`, then builds `.blood/`.
        fs::create_dir_all(p.join("clients/blood/.blood/store")).unwrap();
        put(p, "clients/blood/.gitignore", ".blood/\n");
        put(p, "clients/blood/lib.blood", "fn demo() {}\n");
        fs::hard_link(&external_cas, p.join("clients/blood/.blood/store/blob")).unwrap();
        if kind == "git" {
            cmd(
                p,
                "git add clients/blood/.gitignore clients/blood/lib.blood",
            );
            cmd(p, "git commit -m add-branch-blood-pkg");
        } else {
            cmd(p, "jj commit -m add-branch-blood-pkg");
        }
        // Also leave a stray untracked file so the slot goes Dirty and needs reset back to `base.rev`.
        put(p, "stray-keep-check.txt", "before-atomic-fail");
        let dirty = release(&pool, &g).await.unwrap();

        // Subcase A: invalid component inside orphaned `.blood/` fails atomically with ZERO partial deletions!
        fs::create_dir_all(p.join("clients/blood/.blood/.gitmodules")).unwrap();
        assert_eq!(
            pool.reset(g.slot_id.clone(), dirty.version, true).await,
            Err(PoolError::Unsafe)
        );
        assert!(
            p.join("stray-keep-check.txt").exists(),
            "{kind}: failed reset must not partially delete stray files"
        );
        fs::remove_dir_all(p.join("clients/blood/.blood/.gitmodules")).unwrap();

        // Subcase B: confirmed reset back to pre-package `base.rev` purges branch-added
        // `clients/blood/.blood/` cleanly (no jj protect_cache deadlock, no leftover unignored dir)
        // and leaves external CAS blob untouched!
        let ver = pool.snapshot().repos[0].slots[0].version;
        let idle = pool.reset(g.slot_id.clone(), ver, true).await.unwrap();
        assert_eq!(idle.state, SlotState::Idle);
        assert!(!p.join("clients/blood").exists());
        assert!(!p.join("stray-keep-check.txt").exists());
        assert_eq!(fs::read_to_string(&external_cas).unwrap(), "keep-cas");

        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn nested_cargo_target_cache_with_cachedir_tag_is_preserved_while_tracked_target_and_orphans_stay_strict(
) {
    const TAG: &str = "Signature: 8a477f597d28d172789f06886806bc55\n# created by cargo\n";
    for kind in ["git", "no-colocate"] {
        if kind == "no-colocate" && !jj_available() {
            continue;
        }
        let (f, r) = init(kind);
        // Track both a source directory named `src/target/mod.rs` and a nested
        // Cargo sub-workspace `extensions/guests/` that ignores `/target/`.
        fs::create_dir_all(r.join("src/target")).unwrap();
        fs::create_dir_all(r.join("extensions/guests")).unwrap();
        put(&r, "src/target/mod.rs", "pub fn ok() {}\n");
        put(&r, "extensions/guests/.gitignore", "/target/\n");
        put(
            &r,
            "extensions/guests/Cargo.toml",
            "[package]\nname = \"g\"\n",
        );
        if kind == "git" {
            cmd(
                &r,
                "git add src/target/mod.rs extensions/guests/.gitignore extensions/guests/Cargo.toml",
            );
            cmd(&r, "git commit -m add-nested-cargo-and-tracked-target");
        } else {
            cmd(&r, "jj commit -m add-nested-cargo-and-tracked-target");
            cmd(&r, "jj bookmark move trunk --to @-");
        }

        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let p = &g.path;

        // 1. Nested Cargo target dir with CACHEDIR.TAG + hardlinked artifact (nlink=2)
        // releases and lands cleanly without Dirty(Unsafe), and stays warm on disk.
        let backing = f.dir.path().join(format!("cargo-backing-{kind}"));
        fs::write(&backing, "compiled-bin").unwrap();
        let nested_target = p.join("extensions/guests/target");
        let build_out = nested_target.join("debug/build/componentize/out");
        fs::create_dir_all(&build_out).unwrap();
        fs::write(nested_target.join("CACHEDIR.TAG"), TAG).unwrap();
        let hardlinked_bin = build_out.join("componentize");
        fs::hard_link(&backing, &hardlinked_bin).unwrap();
        assert_eq!(fs::metadata(&hardlinked_bin).unwrap().nlink(), 2);

        put(
            p,
            "extensions/guests/Cargo.toml",
            "[package]\nname = \"g2\"\n",
        );
        if kind == "git" {
            cmd(p, "git commit -am bump-guest");
        } else {
            cmd(p, "jj commit -m bump-guest");
        }
        let ready_slot = release(&pool, &g).await.unwrap();
        assert!(
            matches!(ready_slot.state, SlotState::ReadyToLand { .. }),
            "{kind}: expected ReadyToLand with nested Cargo target cache, got {:?}",
            ready_slot.state
        );
        let landed = pool
            .land(fence(&g, ready_slot.version), ready(&ready_slot))
            .await
            .unwrap();
        assert_eq!(landed.state, SlotState::Idle);
        assert!(
            hardlinked_bin.exists(),
            "{kind}: nested Cargo target cache should remain warm across land"
        );

        // 2. Editing tracked `src/target/mod.rs` is still detected as dirty (never skipped!).
        let g2 = grant(&pool).await.unwrap();
        put(&g2.path, "src/target/mod.rs", "pub fn edited() {}\n");
        let dirty_tracked = release(&pool, &g2).await.unwrap();
        assert!(
            matches!(dirty_tracked.state, SlotState::Dirty { .. }),
            "{kind}: tracked src/target/mod.rs edit must remain Dirty, got {:?}",
            dirty_tracked.state
        );
        let reset_idle = pool
            .reset(g2.slot_id.clone(), dirty_tracked.version, true)
            .await
            .unwrap();
        assert_eq!(reset_idle.state, SlotState::Idle);
        assert!(
            hardlinked_bin.exists(),
            "{kind}: base_rev-ignored nested Cargo target cache stays warm on reset"
        );

        // 3. Orphaned nested Cargo target dir (untracked package not in base_rev) with
        // nlink=2 hardlink is purged safely on confirmed reset without touching backing file.
        let g3 = grant(&pool).await.unwrap();
        let orphan_target = g3.path.join("orphan-guest/target");
        fs::create_dir_all(orphan_target.join("debug")).unwrap();
        fs::write(orphan_target.join("CACHEDIR.TAG"), TAG).unwrap();
        fs::hard_link(&backing, orphan_target.join("debug/bin")).unwrap();
        let _ = release(&pool, &g3).await;
        let dirty_orphan = pool.snapshot().repos[0].slots[0].clone();
        assert!(matches!(dirty_orphan.state, SlotState::Dirty { .. }));
        let purged_idle = pool
            .reset(g3.slot_id.clone(), dirty_orphan.version, true)
            .await
            .unwrap();
        assert_eq!(purged_idle.state, SlotState::Idle);
        assert!(!g3.path.join("orphan-guest").exists());
        assert!(hardlinked_bin.exists());
        assert_eq!(fs::read_to_string(&backing).unwrap(), "compiled-bin");

        // 4. Dropping a forged CACHEDIR.TAG inside tracked `src/target/` must NEVER
        // hide edits, deadlock `jj::reset` via `protect_cache`, or delete `src/target/mod.rs`.
        let g4 = grant(&pool).await.unwrap();
        fs::write(g4.path.join("src/target/CACHEDIR.TAG"), TAG).unwrap();
        put(&g4.path, "src/target/mod.rs", "pub fn forged() {}\n");
        let _ = release(&pool, &g4).await;
        let dirty_forged = pool.snapshot().repos[0].slots[0].clone();
        assert!(
            matches!(dirty_forged.state, SlotState::Dirty { .. }),
            "{kind}: forged CACHEDIR.TAG in tracked src/target/ must stay Dirty"
        );
        let recovered = pool
            .reset(g4.slot_id.clone(), dirty_forged.version, true)
            .await
            .unwrap();
        assert_eq!(recovered.state, SlotState::Idle);
        assert_eq!(
            fs::read_to_string(g4.path.join("src/target/mod.rs")).unwrap(),
            "pub fn ok() {}\n"
        );
        assert!(!g4.path.join("src/target/CACHEDIR.TAG").exists());
        assert!(hardlinked_bin.exists());

        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn large_copy_overlay_streams_within_256mib_cap_stays_isolated_and_rejects_oversized() {
    use std::io::{Read, Seek, SeekFrom, Write};
    for kind in ["git", "no-colocate"] {
        if kind == "no-colocate" && !jj_available() {
            continue;
        }
        let (mut f, r) = init(kind);
        put(&r, ".gitignore", "local/\n");
        if kind == "git" {
            cmd(&r, "git add .gitignore");
            cmd(&r, "git commit -m ignore-local");
        } else {
            cmd(&r, "jj commit -m ignore-local");
            cmd(&r, "jj bookmark move trunk --to @-");
        }

        // 1. 40 MiB sparse-backed file (> old 32 MiB cap, < 256 MiB cap) overlays cleanly.
        let size: u64 = 40 << 20;
        fs::create_dir_all(r.join("local")).unwrap();
        let src_blob = r.join("local/libdemo.a");
        {
            let mut file = fs::File::create(&src_blob).unwrap();
            file.write_all(b"!<arch>\nhead-v1").unwrap();
            file.seek(SeekFrom::Start(size - 8)).unwrap();
            file.write_all(b"tail-v1!").unwrap();
        }
        f.config
            .pool
            .repos
            .get_mut(&r)
            .unwrap()
            .overlay
            .push(entry("local/libdemo.a", OverlayMode::Copy));

        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let dst_blob = g.path.join("local/libdemo.a");
        let meta = fs::symlink_metadata(&dst_blob).unwrap();
        assert!(meta.is_file());
        assert_eq!(meta.nlink(), 1);
        assert_eq!(meta.mode() & 0o7777, 0o600);
        assert_eq!(meta.len(), size);
        assert_eq!(release(&pool, &g).await.unwrap().state, SlotState::Idle);

        // 2. Mutating the slot's copy must NOT mutate the source file (CoW isolation)
        // and must fail verification on release; confirmed reset restores it cleanly.
        let g2 = grant(&pool).await.unwrap();
        {
            let mut dst = fs::OpenOptions::new().write(true).open(&dst_blob).unwrap();
            dst.write_all(b"TAMPERED").unwrap();
        }
        let mut src_head = [0u8; 15];
        fs::File::open(&src_blob)
            .unwrap()
            .read_exact(&mut src_head)
            .unwrap();
        assert_eq!(
            &src_head, b"!<arch>\nhead-v1",
            "{kind}: mutating slot Copy overlay must never modify source"
        );
        let _ = release(&pool, &g2).await;
        let dirty = pool.snapshot().repos[0].slots[0].clone();
        assert!(matches!(dirty.state, SlotState::Dirty { .. }));
        // Tampered Copy overlay refuses silent overwrite on reset until cleared.
        assert_eq!(
            pool.reset(g2.slot_id.clone(), dirty.version, true).await,
            Err(PoolError::Unsafe)
        );
        fs::remove_file(&dst_blob).unwrap();
        let ver = pool.snapshot().repos[0].slots[0].version;
        let idle = pool.reset(g2.slot_id.clone(), ver, true).await.unwrap();
        assert_eq!(idle.state, SlotState::Idle);
        let mut restored_head = [0u8; 15];
        fs::File::open(&dst_blob)
            .unwrap()
            .read_exact(&mut restored_head)
            .unwrap();
        assert_eq!(&restored_head, b"!<arch>\nhead-v1");

        // 3. Updating source replaces the Copy overlay cleanly on next lease.
        {
            let mut file = fs::OpenOptions::new().write(true).open(&src_blob).unwrap();
            file.write_all(b"!<arch>\nhead-v2").unwrap();
        }
        let g3 = grant(&pool).await.unwrap();
        let mut updated_head = [0u8; 15];
        fs::File::open(&dst_blob)
            .unwrap()
            .read_exact(&mut updated_head)
            .unwrap();
        assert_eq!(&updated_head, b"!<arch>\nhead-v2");
        assert_eq!(release(&pool, &g3).await.unwrap().state, SlotState::Idle);

        // 4. Exceeding the 256 MiB Copy cap fails closed without installing.
        fs::File::create(&src_blob)
            .unwrap()
            .set_len(257 << 20)
            .unwrap();
        assert_eq!(grant(&pool).await.unwrap_err(), PoolError::Unsafe);

        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn seed_overlay_supports_rebuild_delete_warm_skip_land_reset_and_safety_boundaries() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    for kind in ["git", "no-colocate"] {
        if kind != "git" && !jj_available() {
            continue;
        }
        let (mut f, r) = init(kind);
        put(&r, ".gitignore", "local/libdemo.a\nlocal/out/\n");
        if kind == "git" {
            cmd(&r, "git add .gitignore");
            cmd(&r, "git commit -m ignore-local");
        } else {
            cmd(&r, "jj commit -m ignore-local");
            cmd(&r, "jj bookmark move trunk --to @-");
        }

        fs::create_dir_all(r.join("local/out")).unwrap();
        put(&r, "local/libdemo.a", "seed-v1");
        put(&r, "local/out/plugin.wasm", "wasm-v1");
        let repo_cfg = f.config.pool.repos.get_mut(&r).unwrap();
        repo_cfg
            .overlay
            .push(entry("local/libdemo.a", OverlayMode::Seed));
        repo_cfg.overlay.push(entry("local/out", OverlayMode::Seed));

        let pool = start(&f).await;
        let snap_repo = &pool.snapshot().repos[0];
        assert_eq!(
            snap_repo.overlay,
            vec![PathBuf::from("local/libdemo.a"), PathBuf::from("local/out")]
        );
        assert_eq!(
            snap_repo.overlay_entries,
            vec![
                entry("local/libdemo.a", OverlayMode::Seed),
                entry("local/out", OverlayMode::Seed),
            ]
        );

        // 1. Rebuild Seed overlays in-place with 0644 perms + commit work -> ReadyToLand -> Land -> next Acquire re-seeds.
        let g = grant(&pool).await.unwrap();
        let dst_lib = g.path.join("local/libdemo.a");
        let dst_wasm = g.path.join("local/out/plugin.wasm");
        assert_eq!(fs::read_to_string(&dst_lib).unwrap(), "seed-v1");
        assert_eq!(fs::read_to_string(&dst_wasm).unwrap(), "wasm-v1");

        put(&g.path, "feature.txt", "work-1");
        if kind == "git" {
            cmd(&g.path, "git add feature.txt");
            cmd(&g.path, "git commit -m work-1");
        } else {
            cmd(&g.path, "jj commit -m work-1");
        }
        fs::write(&dst_lib, "rebuilt-in-slot").unwrap();
        fs::set_permissions(&dst_lib, fs::Permissions::from_mode(0o644)).unwrap();
        fs::write(&dst_wasm, "rebuilt-wasm").unwrap();
        fs::set_permissions(&dst_wasm, fs::Permissions::from_mode(0o644)).unwrap();
        // Source repo artifacts remain untouched.
        assert_eq!(
            fs::read_to_string(r.join("local/libdemo.a")).unwrap(),
            "seed-v1"
        );

        let released = release(&pool, &g).await.unwrap();
        let head = ready(&released);
        let landed = pool.land(fence(&g, released.version), head).await.unwrap();
        assert_eq!(landed.state, SlotState::Idle);

        // Next acquire re-seeds fresh source bytes.
        let g2 = grant(&pool).await.unwrap();
        assert_eq!(fs::read_to_string(&dst_lib).unwrap(), "seed-v1");
        assert_eq!(fs::read_to_string(&dst_wasm).unwrap(), "wasm-v1");
        let warm_ino = fs::symlink_metadata(&dst_lib).unwrap().ino();

        // 2. Untouched Seed overlay skips recopying across release + next Acquire (warm inode preserved).
        assert_eq!(release(&pool, &g2).await.unwrap().state, SlotState::Idle);
        let g3 = grant(&pool).await.unwrap();
        assert_eq!(
            fs::symlink_metadata(&dst_lib).unwrap().ino(),
            warm_ino,
            "{kind}: unchanged Seed overlay should skip recopy"
        );

        // 3. Deleting Seed files & parent dir inside slot still allows ReadyToLand + Discard, and next Acquire re-seeds.
        fs::remove_file(&dst_lib).unwrap();
        fs::remove_dir_all(g3.path.join("local/out")).unwrap();
        put(&g3.path, "discarded.txt", "tmp");
        if kind == "git" {
            cmd(&g3.path, "git add discarded.txt");
            cmd(&g3.path, "git commit -m tmp");
        } else {
            cmd(&g3.path, "jj commit -m tmp");
        }
        let released3 = release(&pool, &g3).await.unwrap();
        let _ = ready(&released3);
        let discarded = pool
            .discard(fence(&g3, released3.version), true)
            .await
            .unwrap();
        assert_eq!(discarded.state, SlotState::Idle);

        // Next acquire after Discard re-seeds deleted Seed files cleanly.
        let g4 = grant(&pool).await.unwrap();
        assert_eq!(fs::read_to_string(&dst_lib).unwrap(), "seed-v1");
        assert_eq!(fs::read_to_string(&dst_wasm).unwrap(), "wasm-v1");

        // 4. Overwritten Seed + uncommitted edits -> Dirty -> confirmed Reset re-seeds cleanly.
        fs::write(&dst_lib, "rebuilt-dirty").unwrap();
        fs::set_permissions(&dst_lib, fs::Permissions::from_mode(0o644)).unwrap();
        put(&g4.path, "uncommitted.txt", "dirty");
        let dirty4 = release(&pool, &g4).await.unwrap();
        assert!(matches!(dirty4.state, SlotState::Dirty { .. }));
        let reset4 = pool
            .reset(g4.slot_id.clone(), dirty4.version, true)
            .await
            .unwrap();
        assert_eq!(reset4.state, SlotState::Idle);
        assert_eq!(fs::read_to_string(&dst_lib).unwrap(), "seed-v1");

        // 5. Security boundaries: symlink or hardlink at a Seed path must fail closed (Unsafe).
        let outside = f.dir.path().join(format!("outside-{kind}"));
        fs::write(&outside, "secret").unwrap();

        let g5 = grant(&pool).await.unwrap();
        fs::remove_file(&dst_lib).unwrap();
        std::os::unix::fs::symlink(&outside, &dst_lib).unwrap();
        let _ = release(&pool, &g5).await;
        let s5 = pool.snapshot().repos[0].slots[0].clone();
        assert_eq!(dirty_reason(&s5.state), DirtyReason::Unsafe);
        assert_eq!(
            pool.reset(g5.slot_id.clone(), s5.version, true).await,
            Err(PoolError::Unsafe)
        );
        assert!(fs::symlink_metadata(&dst_lib)
            .unwrap()
            .file_type()
            .is_symlink());
        fs::remove_file(&dst_lib).unwrap();
        let s5_ver = pool.snapshot().repos[0].slots[0].version;
        assert_eq!(
            pool.reset(g5.slot_id.clone(), s5_ver, true)
                .await
                .unwrap()
                .state,
            SlotState::Idle
        );

        let g6 = grant(&pool).await.unwrap();
        fs::remove_file(&dst_lib).unwrap();
        fs::hard_link(&outside, &dst_lib).unwrap();
        let _ = release(&pool, &g6).await;
        let s6 = pool.snapshot().repos[0].slots[0].clone();
        assert_eq!(dirty_reason(&s6.state), DirtyReason::Unsafe);
        assert_eq!(
            pool.reset(g6.slot_id.clone(), s6.version, true).await,
            Err(PoolError::Unsafe)
        );
        assert_eq!(fs::symlink_metadata(&dst_lib).unwrap().nlink(), 2);
        fs::remove_file(&dst_lib).unwrap();
        let s6_ver = pool.snapshot().repos[0].slots[0].version;
        assert_eq!(
            pool.reset(g6.slot_id.clone(), s6_ver, true)
                .await
                .unwrap()
                .state,
            SlotState::Idle
        );
        assert_eq!(fs::read_to_string(&outside).unwrap(), "secret");

        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn copy_to_seed_config_upgrade_auto_heals_poisoned_slot_on_reset() {
    use std::os::unix::fs::PermissionsExt;

    for kind in ["git", "no-colocate"] {
        if kind != "git" && !jj_available() {
            continue;
        }
        let (mut f, r) = init(kind);
        put(&r, ".gitignore", "local/\n");
        if kind == "git" {
            cmd(&r, "git add .gitignore");
            cmd(&r, "git commit -m ignore-local");
        } else {
            cmd(&r, "jj commit -m ignore-local");
            cmd(&r, "jj bookmark move trunk --to @-");
        }
        fs::create_dir_all(r.join("local")).unwrap();
        put(&r, "local/libdemo.a", "v1");
        f.config
            .pool
            .repos
            .get_mut(&r)
            .unwrap()
            .overlay
            .push(entry("local/libdemo.a", OverlayMode::Copy));

        let pool = start(&f).await;
        let g = grant(&pool).await.unwrap();
        let dst_lib = g.path.join("local/libdemo.a");
        // Overwriting a strict Copy overlay poisons the slot as Dirty(Unsafe) and blocks reset.
        fs::write(&dst_lib, "rebuilt-under-copy").unwrap();
        fs::set_permissions(&dst_lib, fs::Permissions::from_mode(0o644)).unwrap();
        let _ = release(&pool, &g).await;
        let poisoned = pool.snapshot().repos[0].slots[0].clone();
        assert_eq!(dirty_reason(&poisoned.state), DirtyReason::Unsafe);
        assert_eq!(
            pool.reset(g.slot_id.clone(), poisoned.version, true).await,
            Err(PoolError::Unsafe)
        );
        pool.shutdown().await.unwrap();

        // Switching config from Copy -> Seed lets confirmed reset auto-heal with zero manual rm.
        f.config.pool.repos.get_mut(&r).unwrap().overlay =
            vec![entry("local/libdemo.a", OverlayMode::Seed)];
        let pool2 = start(&f).await;
        let slot = pool2.snapshot().repos[0].slots[0].clone();
        let healed = pool2
            .reset(slot.id.clone(), slot.version, true)
            .await
            .unwrap();
        assert_eq!(healed.state, SlotState::Idle);
        assert_eq!(fs::read_to_string(&dst_lib).unwrap(), "v1");
        pool2.shutdown().await.unwrap();
    }
}
