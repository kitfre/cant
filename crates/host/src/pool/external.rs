//! Operator-configured argv hooks. No command or template is read from a checkout.
use super::{vcs::*, *};
use crate::config::{expand_hook_arg, ExternalGitPoolConfig};
use std::{env, time::Duration};
use tokio::process::Command;

fn slot_branch_name(slot_id: &SlotId) -> String {
    let suffix: String = slot_id
        .0
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .take(8)
        .collect();
    format!("cant/slot-{suffix}")
}

struct Hook<'a> {
    repo: &'a Path,
    id: &'a SlotId,
    base_ref: &'a str,
    base_rev: &'a Revision,
    path: Option<&'a Path>,
    branch: Option<&'a str>,
}

fn expand_argv(template: &[String], hook: &Hook<'_>, branch: &str) -> Result<Vec<String>> {
    template
        .iter()
        .map(|arg| {
            expand_hook_arg(arg, |key| match key {
                "repo" => hook.repo.to_str(),
                "baseRef" => Some(hook.base_ref),
                "baseRev" => Some(&hook.base_rev.0),
                "branch" => Some(branch),
                "slotId" => Some(&hook.id.0),
                "slotPath" => hook.path?.to_str(),
                _ => None,
            })
            .ok_or(PoolError::InvalidConfig)
        })
        .collect()
}

fn parse_acquire_path(stdout: &str) -> Result<PathBuf> {
    let line = stdout.trim();
    ensure(!line.contains(['\0', '\n', '\r']))?;
    let json;
    let raw = if line.starts_with('{') {
        json = safe(serde_json::from_str::<serde_json::Value>(line))?;
        json.get("path")
            .and_then(|v| v.as_str())
            .ok_or(PoolError::Unsafe)?
    } else {
        line
    };
    ensure(!raw.contains(['\0', '\n', '\r']) && Path::new(raw).is_absolute())?;
    Ok(raw.into())
}

async fn run_hook(template: &[String], hook: Hook<'_>, timeout_secs: u64) -> Result<String> {
    let suggested = slot_branch_name(hook.id);
    let branch = hook.branch.unwrap_or(&suggested);
    let argv = expand_argv(template, &hook, branch)?;
    let (program, args) = argv.split_first().ok_or(PoolError::InvalidConfig)?;
    let mut cmd = Command::new(program);
    cmd.args(args).current_dir(hook.repo).env_clear();
    for key in [
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "LANG",
        "LC_ALL",
        "TMPDIR",
        "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME",
        "XDG_DATA_HOME",
        "XDG_RUNTIME_DIR",
    ] {
        if let Some(value) = env::var_os(key) {
            cmd.env(key, value);
        }
    }
    cmd.env("CANT_POOL_REPO", hook.repo)
        .env("CANT_POOL_SLOT_ID", &hook.id.0)
        .env("CANT_POOL_BASE_REF", hook.base_ref)
        .env("CANT_POOL_BASE_REV", &hook.base_rev.0)
        .env("CANT_POOL_BRANCH", branch);
    if let Some(path) = hook.path {
        cmd.env("CANT_POOL_SLOT_PATH", path);
    }
    bounded(&mut cmd, Duration::from_secs(timeout_secs), 1 << 20)
        .await?
        .success()
}

impl Repository {
    pub(super) fn claim_external(&self, path: &Path) -> Result<()> {
        let mut active = self
            .active_external
            .lock()
            .map_err(|_| PoolError::RecoveryRequired)?;
        if !active.insert(path.to_owned()) {
            return Err(PoolError::Busy);
        }
        Ok(())
    }
}

pub(super) async fn acquire(
    repo: &Repository,
    ext: &ExternalGitPoolConfig,
    id: &SlotId,
    base: &Base,
) -> Result<(PathBuf, SlotIdentity)> {
    let hook = Hook {
        repo: &repo.source,
        id,
        base_ref: &base.name,
        base_rev: &base.rev,
        branch: None,
        path: None,
    };
    let path = parse_acquire_path(&run_hook(&ext.acquire_cmd, hook, ext.timeout_secs).await?)?;
    let identity = root::capture_external_slot(&ext.allowed_root, &path)?;
    // A duplicate belongs to another lane. Never run a compensating hook on it.
    repo.claim_external(&path)?;
    Ok((path, identity))
}

pub(super) async fn release(repo: &Repository, slot: &SlotRecord, discard: bool) -> Result<()> {
    let ext = repo
        .config
        .external_git
        .as_ref()
        .ok_or(PoolError::InvalidConfig)?;
    let a = anchor(slot)?;
    root::verify_external_slot(&ext.allowed_root, &slot.path, &a.identity)?;
    let hook = Hook {
        repo: &repo.source,
        id: &slot.id,
        base_ref: &a.base_ref,
        base_rev: &a.base_rev,
        branch: match &a.head_mode {
            CheckoutHead::Branch { name } => Some(name),
            CheckoutHead::Detached => None,
            CheckoutHead::Unknown if a.returning == Some(ExternalReturn::Compensate) => None,
            CheckoutHead::Unknown => return Err(PoolError::Unsafe),
        },
        path: Some(&slot.path),
    };
    let argv = if discard {
        ext.discard_cmd.as_ref().ok_or(PoolError::InvalidConfig)?
    } else {
        &ext.release_cmd
    };
    run_hook(argv, hook, ext.timeout_secs).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_are_single_absolute_lines_or_json_objects() {
        for stdout in [" /workspace/demo\r\n", r#"{"path":"/workspace/demo"}"#] {
            assert_eq!(
                parse_acquire_path(stdout).unwrap(),
                Path::new("/workspace/demo")
            );
        }
        for stdout in [
            "",
            "\n",
            "relative",
            "/a\nb",
            "/a\rb",
            "/a\0",
            "{}",
            "{",
            r#"{"path":""}"#,
            r#"{"path":"relative"}"#,
            r#"{"path":"/a\n"}"#,
            r#"{"path":"/a\u0000"}"#,
        ] {
            assert_eq!(parse_acquire_path(stdout), Err(PoolError::Unsafe));
        }
    }

    #[tokio::test]
    async fn argv_expansion_is_literal_and_non_recursive() {
        let tmp = tempfile::tempdir().unwrap();
        let hook = Hook {
            repo: tmp.path(),
            id: &SlotId("abc-123".into()),
            branch: None,
            base_ref: "trunk",
            base_rev: &Revision("123".into()),
            path: Some(Path::new("/workspace/{repo}; rm -rf /")),
        };
        let out = run_hook(
            &[
                "printf".into(),
                "%s\\n".into(),
                "--path={slotPath}".into(),
                "{branch}:{baseRef}:{baseRev}".into(),
            ],
            hook,
            5,
        )
        .await
        .unwrap();
        assert_eq!(
            out,
            "--path=/workspace/{repo}; rm -rf /\ncant/slot-abc123:trunk:123\n"
        );
    }

    #[tokio::test]
    async fn timeout_kills_the_hooks_descendants() {
        let tmp = tempfile::tempdir().unwrap();
        let hook = Hook {
            repo: tmp.path(),
            id: &SlotId("demo".into()),
            branch: None,
            base_ref: "trunk",
            base_rev: &Revision("123".into()),
            path: None,
        };
        let result = run_hook(
            &[
                "sh".into(),
                "-c".into(),
                "(sleep 2; touch escaped) & touch started; wait".into(),
            ],
            hook,
            1,
        )
        .await;
        assert_eq!(result, Err(PoolError::Unsafe));
        assert!(tmp.path().join("started").exists());
        tokio::time::sleep(Duration::from_millis(1300)).await;
        assert!(!tmp.path().join("escaped").exists());
    }
}
