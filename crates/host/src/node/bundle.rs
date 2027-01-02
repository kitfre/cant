//! Quarantined Git + colocated/non-colocated `jj` bundle creation, verification, and import.
//!
//! Security invariants:
//! - Every `git` invocation passes `-c core.hooksPath=/dev/null` and explicit `--git-dir` with
//!   sanitized config environment (`GIT_CONFIG_NOSYSTEM=1`, `GIT_CONFIG_GLOBAL=/dev/null`).
//! - Untrusted bundles are verified in a private `0700` temporary bare quarantine repository
//!   borrowing target objects read-only via `GIT_ALTERNATE_OBJECT_DIRECTORIES`. Hostile bundles
//!   are rejected without writing a single byte into the target repository's `objects/`.
//! - Landing bundles require: `byte_len <= max_bytes`, exact SHA-256, `bundle verify` with
//!   `transfer.fsckObjects=true`, **exact single `HEAD` ref** equal to `expected_head` (zero tags
//!   or extra refs), `git fsck --strict --no-dangling`, linear ancestry (`base_rev` ancestor of
//!   `expected_head`, zero merges, `1..=MAX_LANDING_COMMITS`), and zero `.git`/`.jj`/unsafe paths.
//! - Reverse delta bundles import ONLY into `refs/cant/bases/<base_rev>` and never mutate any
//!   branch (`trunk`/`main`/`HEAD`) on the worker node.

use crate::pool::resolve_repo_git_dir;
use aws_lc_rs::constant_time;
use cant_protocol::pool::{Revision, Vcs};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use tokio::process::Command;

/// Default hard cap on bundle size (64 MiB).
pub const DEFAULT_MAX_BUNDLE_BYTES: u64 = 64 * 1024 * 1024;

/// Maximum linear commits permitted in a single landing bundle.
pub const MAX_LANDING_COMMITS: usize = 256;

/// Maximum `have_tips` considered when creating a Hub -> Node reverse delta bundle.
pub const MAX_NODE_TIPS: usize = 16;

#[derive(Debug, thiserror::Error)]
pub enum BundleError {
    #[error("invalid revision OID: {0}")]
    InvalidRevision(String),
    #[error("invalid bundle path or size: {0}")]
    SizeLimit(String),
    #[error("bundle SHA-256 mismatch")]
    Sha256Mismatch,
    #[error("bundle verification rejected: {0}")]
    Rejected(String),
    #[error("repository resolution failed: {0}")]
    Repo(String),
    #[error("git/jj command failed ({step}): {detail}")]
    Command { step: &'static str, detail: String },
    #[error("I/O error ({context}): {source}")]
    Io {
        context: &'static str,
        #[source]
        source: std::io::Error,
    },
}

/// Output of creating a landing or reverse-delta bundle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BundleArtifact {
    pub path: PathBuf,
    pub sha256: [u8; 32],
    pub byte_len: u64,
}

/// Summary returned after verifying and importing a landing bundle into Hub.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandingImportReport {
    pub head_rev: Revision,
    pub commit_count: u32,
    pub imported_ref: String,
}

fn validate_oid(rev: &Revision) -> Result<&str, BundleError> {
    let s = rev.0.as_str();
    if matches!(s.len(), 40 | 64) && s.bytes().all(|b| b.is_ascii_hexdigit()) {
        Ok(s)
    } else {
        Err(BundleError::InvalidRevision(s.to_owned()))
    }
}

fn make_private_tempdir(prefix: &str) -> Result<tempfile::TempDir, BundleError> {
    let dir = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir()
        .map_err(|source| BundleError::Io {
            context: "create private temp dir",
            source,
        })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).map_err(|source| {
            BundleError::Io {
                context: "chmod 0700 temp dir",
                source,
            }
        })?;
    }
    Ok(dir)
}

fn sanitized_git(git_dir: &Path, alternates: Option<&Path>) -> Command {
    let mut cmd = Command::new("git");
    cmd.env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_OBJECT_DIRECTORY")
        .env_remove("GIT_ALTERNATE_OBJECT_DIRECTORIES")
        .env_remove("GIT_CONFIG_PARAMETERS")
        .env_remove("GIT_CONFIG_COUNT")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("LC_ALL", "C");
    if let Some(alt) = alternates {
        cmd.env("GIT_ALTERNATE_OBJECT_DIRECTORIES", alt);
    }
    cmd.arg("--git-dir")
        .arg(git_dir)
        .arg("-c")
        .arg("core.hooksPath=/dev/null");
    cmd
}

async fn run_git_checked(
    step: &'static str,
    git_dir: &Path,
    alternates: Option<&Path>,
    args: &[&str],
) -> Result<Vec<u8>, BundleError> {
    let out = sanitized_git(git_dir, alternates)
        .args(args)
        .output()
        .await
        .map_err(|source| BundleError::Io {
            context: step,
            source,
        })?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        return Err(BundleError::Command { step, detail });
    }
    Ok(out.stdout)
}

async fn run_git_status(
    step: &'static str,
    git_dir: &Path,
    alternates: Option<&Path>,
    args: &[&str],
) -> Result<bool, BundleError> {
    let out = sanitized_git(git_dir, alternates)
        .args(args)
        .output()
        .await
        .map_err(|source| BundleError::Io {
            context: step,
            source,
        })?;
    Ok(out.status.success())
}

async fn init_quarantine_bare(
    quarantine_dir: &Path,
    borrow_git_dir: &Path,
) -> Result<PathBuf, BundleError> {
    let out = Command::new("git")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_ALTERNATE_OBJECT_DIRECTORIES")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("LC_ALL", "C")
        .args(["init", "--bare", "-q"])
        .arg(quarantine_dir)
        .output()
        .await
        .map_err(|source| BundleError::Io {
            context: "git init --bare quarantine",
            source,
        })?;
    if !out.status.success() {
        return Err(BundleError::Command {
            step: "git init --bare quarantine",
            detail: String::from_utf8_lossy(&out.stderr).trim().to_owned(),
        });
    }
    let alternates = borrow_git_dir.join("objects");
    if !alternates.is_dir() {
        return Err(BundleError::Repo(format!(
            "missing objects directory in {}",
            borrow_git_dir.display()
        )));
    }
    // Persist the read-only alternate inside the private 0700 quarantine repo so child processes
    // such as `git upload-pack` during the final verified fetch from quarantine can traverse
    // prerequisite parent commits without ever writing into the target repository's objects/.
    let alt_path = quarantine_dir.join("objects/info/alternates");
    let alt_line = format!(
        "{}
",
        alternates
            .to_str()
            .ok_or_else(|| BundleError::Repo("non-UTF-8 objects directory path".into()))?
    );
    fs::write(&alt_path, alt_line).map_err(|source| BundleError::Io {
        context: "write quarantine objects/info/alternates",
        source,
    })?;
    Ok(alternates)
}

fn hash_and_measure_file(path: &Path, max_bytes: u64) -> Result<(u64, [u8; 32]), BundleError> {
    let meta = fs::symlink_metadata(path).map_err(|source| BundleError::Io {
        context: "stat bundle file",
        source,
    })?;
    if !meta.file_type().is_file() {
        return Err(BundleError::Rejected(
            "bundle path is not a regular file".into(),
        ));
    }
    if meta.len() > max_bytes {
        return Err(BundleError::SizeLimit(format!(
            "bundle size {} exceeds cap {}",
            meta.len(),
            max_bytes
        )));
    }
    let mut file = File::open(path).map_err(|source| BundleError::Io {
        context: "open bundle file",
        source,
    })?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = file.read(&mut buf).map_err(|source| BundleError::Io {
            context: "read bundle file",
            source,
        })?;
        if n == 0 {
            break;
        }
        total = total.saturating_add(n as u64);
        if total > max_bytes {
            return Err(BundleError::SizeLimit(format!(
                "bundle size exceeds cap {max_bytes}"
            )));
        }
        hasher.update(&buf[..n]);
    }
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    Ok((total, out))
}

fn parse_single_head_bundle_list(raw: &[u8], expected_head: &str) -> Result<(), BundleError> {
    let text = std::str::from_utf8(raw)
        .map_err(|_| BundleError::Rejected("bundle list-heads output is not UTF-8".into()))?;
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    if lines.len() != 1 {
        return Err(BundleError::Rejected(format!(
            "bundle must contain exactly 1 ref (HEAD), found {}",
            lines.len()
        )));
    }
    let mut parts = lines[0].split_whitespace();
    let oid = parts
        .next()
        .ok_or_else(|| BundleError::Rejected("malformed bundle head line".into()))?;
    let ref_name = parts
        .next()
        .ok_or_else(|| BundleError::Rejected("malformed bundle ref name".into()))?;
    if parts.next().is_some() {
        return Err(BundleError::Rejected(
            "unexpected trailing tokens in bundle list-heads".into(),
        ));
    }
    if ref_name != "HEAD" {
        return Err(BundleError::Rejected(format!(
            "bundle ref must be HEAD, found '{ref_name}'"
        )));
    }
    if !oid.eq_ignore_ascii_case(expected_head) {
        return Err(BundleError::Rejected(format!(
            "bundle HEAD OID mismatch: expected {expected_head}, got {oid}"
        )));
    }
    Ok(())
}

/// Reject `.git`, `.jj`, dot/dotdot, leading `/`, NUL bytes, or Windows/HFS+ `.git` lookalikes.
fn validate_tree_path(raw_path: &[u8]) -> Result<(), BundleError> {
    if raw_path.is_empty() || raw_path.contains(&0) {
        return Err(BundleError::Rejected("empty or NUL path in commit".into()));
    }
    let s = std::str::from_utf8(raw_path)
        .map_err(|_| BundleError::Rejected("non-UTF-8 path in commit".into()))?;
    if s.starts_with('/') || s.ends_with('/') || s.contains('\\') {
        return Err(BundleError::Rejected(format!(
            "unsafe absolute or backslash path '{s}'"
        )));
    }
    for comp in s.split('/') {
        if comp.is_empty() || comp == "." || comp == ".." {
            return Err(BundleError::Rejected(format!(
                "unsafe path component '{comp}' in '{s}'"
            )));
        }
        // Strip trailing dots/spaces (Windows normalization) and zero-width HFS+ ignorable chars.
        let cleaned: String = comp
            .chars()
            .filter(|c| !matches!(c, '\u{200C}'..='\u{200F}' | '\u{202A}'..='\u{202E}' | '\u{206A}'..='\u{206F}' | '\u{FEFF}'))
            .collect();
        let trimmed = cleaned.trim_end_matches(['.', ' ']);
        if trimmed.eq_ignore_ascii_case(".git")
            || trimmed.eq_ignore_ascii_case(".jj")
            || trimmed.to_ascii_lowercase().starts_with("git~")
        {
            return Err(BundleError::Rejected(format!(
                "forbidden VCS metadata path component '{comp}' in '{s}'"
            )));
        }
    }
    Ok(())
}

async fn check_commit_chain_paths(
    quarantine_dir: &Path,
    alternates: &Path,
    base_oid: &str,
    head_oid: &str,
) -> Result<u32, BundleError> {
    let range = format!("{base_oid}..{head_oid}");
    let rev_list_out = run_git_checked(
        "git rev-list",
        quarantine_dir,
        Some(alternates),
        &["rev-list", &range],
    )
    .await?;
    let commits: Vec<&str> = std::str::from_utf8(&rev_list_out)
        .map_err(|_| BundleError::Rejected("non-UTF-8 rev-list output".into()))?
        .lines()
        .filter(|l| !l.trim().is_empty())
        .collect();
    if commits.is_empty() {
        return Err(BundleError::Rejected(
            "bundle contains zero new commits beyond base_rev".into(),
        ));
    }
    if commits.len() > MAX_LANDING_COMMITS {
        return Err(BundleError::Rejected(format!(
            "bundle contains {} commits, exceeding cap {MAX_LANDING_COMMITS}",
            commits.len()
        )));
    }

    // Verify linear commit history (zero merge commits in base..head).
    let merges_out = run_git_checked(
        "git rev-list --merges",
        quarantine_dir,
        Some(alternates),
        &["rev-list", "--merges", &range],
    )
    .await?;
    if !String::from_utf8_lossy(&merges_out).trim().is_empty() {
        return Err(BundleError::Rejected(
            "merge commits are not permitted in landing bundles".into(),
        ));
    }

    // Inspect EVERY commit's diff-tree for forbidden `.git`/`.jj`/unsafe paths.
    for commit in &commits {
        let diff_out = run_git_checked(
            "git diff-tree",
            quarantine_dir,
            Some(alternates),
            &[
                "diff-tree",
                "-r",
                "--root",
                "--no-commit-id",
                "--name-only",
                "-z",
                commit,
            ],
        )
        .await?;
        for path_bytes in diff_out.split(|&b| b == 0).filter(|p| !p.is_empty()) {
            validate_tree_path(path_bytes)?;
        }
    }

    Ok(commits.len() as u32)
}

async fn import_into_jj(repo_path: &Path, git_dir: &Path, oid: &str) -> Result<(), BundleError> {
    // `jj git import` discovers commits reachable from refs/heads/* or refs/remotes/* (not refs/cant/*).
    // Point a short-lived temporary branch ref, run `jj --ignore-working-copy git import`, then clean
    // up the temporary ref + bookmark so `jj` retains the commit cleanly without polluting branches.
    let tmp_branch = format!("cant-import-{}", &oid[..12]);
    let tmp_ref = format!("refs/heads/{tmp_branch}");

    run_git_checked(
        "git update-ref temp jj import",
        git_dir,
        None,
        &["update-ref", &tmp_ref, oid],
    )
    .await?;

    let import_out = Command::new("jj")
        .current_dir(repo_path)
        .env("LC_ALL", "C")
        .args(["--ignore-working-copy", "git", "import"])
        .output()
        .await;

    // Always clean up the temporary ref even if `jj git import` failed.
    let _ = run_git_checked(
        "git update-ref -d temp jj import",
        git_dir,
        None,
        &["update-ref", "-d", &tmp_ref],
    )
    .await;

    let import_out = import_out.map_err(|source| BundleError::Io {
        context: "jj git import",
        source,
    })?;
    if !import_out.status.success() {
        return Err(BundleError::Command {
            step: "jj git import",
            detail: String::from_utf8_lossy(&import_out.stderr)
                .trim()
                .to_owned(),
        });
    }

    // Forget the temporary bookmark inside jj so it leaves zero bookmark clutter while keeping the commit.
    let _ = Command::new("jj")
        .current_dir(repo_path)
        .env("LC_ALL", "C")
        .args(["--ignore-working-copy", "bookmark", "forget", &tmp_branch])
        .output()
        .await;

    Ok(())
}

/// Create a bounded Node -> Hub landing bundle containing the single `HEAD` ref for
/// `base_rev..head_rev` (zero tags, linear history, `1..=MAX_LANDING_COMMITS`, `<= max_bytes`).
pub async fn create_landing_bundle(
    repo_path: &Path,
    vcs: Vcs,
    base_rev: &Revision,
    head_rev: &Revision,
    out_path: &Path,
    max_bytes: u64,
) -> Result<BundleArtifact, BundleError> {
    let base_oid = validate_oid(base_rev)?;
    let head_oid = validate_oid(head_rev)?;
    let git_dir =
        resolve_repo_git_dir(repo_path, vcs).map_err(|e| BundleError::Repo(e.to_string()))?;

    // Verify ancestry, linearity, and commit count in source git_dir before bundling.
    if !run_git_status(
        "git merge-base --is-ancestor",
        &git_dir,
        None,
        &["merge-base", "--is-ancestor", base_oid, head_oid],
    )
    .await?
    {
        return Err(BundleError::Rejected(
            "base_rev is not an ancestor of head_rev".into(),
        ));
    }

    let range = format!("{base_oid}..{head_oid}");
    let count_raw = run_git_checked(
        "git rev-list --count",
        &git_dir,
        None,
        &["rev-list", "--count", &range],
    )
    .await?;
    let count: usize = String::from_utf8_lossy(&count_raw)
        .trim()
        .parse()
        .map_err(|_| BundleError::Rejected("invalid rev-list count".into()))?;
    if count == 0 {
        return Err(BundleError::Rejected(
            "no commits between base_rev and head_rev".into(),
        ));
    }
    if count > MAX_LANDING_COMMITS {
        return Err(BundleError::Rejected(format!(
            "commit count {count} exceeds limit {MAX_LANDING_COMMITS}"
        )));
    }
    let merges = run_git_checked(
        "git rev-list --merges",
        &git_dir,
        None,
        &["rev-list", "--merges", &range],
    )
    .await?;
    if !String::from_utf8_lossy(&merges).trim().is_empty() {
        return Err(BundleError::Rejected(
            "merge commits are not permitted in landing bundles".into(),
        ));
    }

    // Use a temporary staging bare repo borrowing `git_dir/objects` so we never mutate source refs
    // and always emit a bundle with strictly ONE ref (`HEAD` -> `head_oid`) and ZERO tags.
    let stage = make_private_tempdir("cant-bundle-stage-")?;
    let alternates = init_quarantine_bare(stage.path(), &git_dir).await?;
    run_git_checked(
        "git update-ref HEAD",
        stage.path(),
        Some(&alternates),
        &["update-ref", "--no-deref", "HEAD", head_oid],
    )
    .await?;

    let exclude = format!("^{base_oid}");
    let out_str = out_path
        .to_str()
        .ok_or_else(|| BundleError::Rejected("non-UTF-8 output bundle path".into()))?;
    run_git_checked(
        "git bundle create",
        stage.path(),
        Some(&alternates),
        &["bundle", "create", out_str, "HEAD", &exclude],
    )
    .await?;

    match hash_and_measure_file(out_path, max_bytes) {
        Ok((byte_len, sha256)) => Ok(BundleArtifact {
            path: out_path.to_path_buf(),
            sha256,
            byte_len,
        }),
        Err(e) => {
            let _ = fs::remove_file(out_path);
            Err(e)
        }
    }
}

/// Strictly verify a Node -> Hub landing bundle inside an isolated `0700` quarantine bare repo,
/// and ONLY after all checks pass import the verified commit chain into Hub's object store
/// (plus `jj git import` when Hub's repo is `Vcs::Jj`, supporting both colocated and non-colocated).
pub async fn verify_and_import_landing_bundle(
    hub_repo_path: &Path,
    hub_vcs: Vcs,
    bundle_path: &Path,
    expected_sha256: &[u8; 32],
    base_rev: &Revision,
    expected_head: &Revision,
    max_bytes: u64,
) -> Result<LandingImportReport, BundleError> {
    let base_oid = validate_oid(base_rev)?;
    let head_oid = validate_oid(expected_head)?;
    let hub_git_dir = resolve_repo_git_dir(hub_repo_path, hub_vcs)
        .map_err(|e| BundleError::Repo(e.to_string()))?;

    // 1. Check file size cap and exact SHA-256 before handing bytes to Git.
    let (_byte_len, actual_sha256) = hash_and_measure_file(bundle_path, max_bytes)?;
    if constant_time::verify_slices_are_equal(&actual_sha256, expected_sha256).is_err() {
        return Err(BundleError::Sha256Mismatch);
    }

    let bundle_str = bundle_path
        .to_str()
        .ok_or_else(|| BundleError::Rejected("non-UTF-8 bundle path".into()))?;

    // 2. Create private 0700 quarantine bare repo borrowing Hub objects read-only.
    let quarantine = make_private_tempdir("cant-bundle-quarantine-")?;
    let alternates = init_quarantine_bare(quarantine.path(), &hub_git_dir).await?;

    // 3. Verify bundle header & prerequisite base_rev against Hub objects.
    run_git_checked(
        "git bundle verify",
        quarantine.path(),
        Some(&alternates),
        &[
            "-c",
            "transfer.fsckObjects=true",
            "bundle",
            "verify",
            bundle_str,
        ],
    )
    .await
    .map_err(|e| BundleError::Rejected(format!("bundle verify failed: {e}")))?;

    // 4. Inspect bundle heads: MUST be strictly a single `HEAD` ref equal to `expected_head`.
    let heads_out = run_git_checked(
        "git bundle list-heads",
        quarantine.path(),
        Some(&alternates),
        &["bundle", "list-heads", bundle_str],
    )
    .await?;
    parse_single_head_bundle_list(&heads_out, head_oid)?;

    // 5. Unbundle into quarantine with strict fsck, verify ancestry/linearity/count/paths.
    run_git_checked(
        "git bundle unbundle",
        quarantine.path(),
        Some(&alternates),
        &[
            "-c",
            "transfer.fsckObjects=true",
            "-c",
            "receive.fsckObjects=true",
            "bundle",
            "unbundle",
            bundle_str,
        ],
    )
    .await
    .map_err(|e| BundleError::Rejected(format!("bundle unbundle failed: {e}")))?;

    run_git_checked(
        "git update-ref quarantine HEAD",
        quarantine.path(),
        Some(&alternates),
        &["update-ref", "--no-deref", "HEAD", head_oid],
    )
    .await?;

    run_git_checked(
        "git fsck --strict",
        quarantine.path(),
        Some(&alternates),
        &["fsck", "--strict", "--no-dangling"],
    )
    .await
    .map_err(|e| BundleError::Rejected(format!("git fsck failed: {e}")))?;

    if !run_git_status(
        "git merge-base --is-ancestor",
        quarantine.path(),
        Some(&alternates),
        &["merge-base", "--is-ancestor", base_oid, head_oid],
    )
    .await?
    {
        return Err(BundleError::Rejected(
            "verified bundle HEAD does not descend from base_rev".into(),
        ));
    }

    let commit_count =
        check_commit_chain_paths(quarantine.path(), &alternates, base_oid, head_oid).await?;

    // 6. All quarantine checks passed! Import verified chain from quarantine into Hub's git_dir.
    let imported_ref = format!("refs/cant/landing/{head_oid}");
    let quarantine_str = quarantine
        .path()
        .to_str()
        .ok_or_else(|| BundleError::Rejected("non-UTF-8 quarantine path".into()))?;
    let refspec = format!("HEAD:{imported_ref}");
    run_git_checked(
        "git fetch from quarantine",
        &hub_git_dir,
        None,
        &[
            "-c",
            "transfer.fsckObjects=true",
            "fetch",
            "--no-tags",
            quarantine_str,
            &refspec,
        ],
    )
    .await?;

    if hub_vcs == Vcs::Jj {
        import_into_jj(hub_repo_path, &hub_git_dir, head_oid).await?;
    }

    Ok(LandingImportReport {
        head_rev: expected_head.clone(),
        commit_count,
        imported_ref,
    })
}

/// Create a Hub -> Node reverse delta bundle containing `base_rev` while excluding up to
/// `MAX_NODE_TIPS` commits the node already possesses.
pub async fn create_reverse_delta_bundle(
    hub_repo_path: &Path,
    hub_vcs: Vcs,
    base_rev: &Revision,
    node_tips: &[Revision],
    out_path: &Path,
    max_bytes: u64,
) -> Result<BundleArtifact, BundleError> {
    let base_oid = validate_oid(base_rev)?;
    let hub_git_dir = resolve_repo_git_dir(hub_repo_path, hub_vcs)
        .map_err(|e| BundleError::Repo(e.to_string()))?;

    let base_spec = format!("{base_oid}^{{commit}}");
    if !run_git_status(
        "git cat-file -e base_rev",
        &hub_git_dir,
        None,
        &["cat-file", "-e", &base_spec],
    )
    .await?
    {
        return Err(BundleError::Rejected(format!(
            "base_rev {base_oid} does not exist in Hub repository"
        )));
    }

    // Filter up to MAX_NODE_TIPS valid commits present in Hub (excluding tips that already contain base_rev).
    let mut known_excludes = Vec::new();
    for tip in node_tips.iter().take(MAX_NODE_TIPS) {
        let Ok(tip_oid) = validate_oid(tip) else {
            continue;
        };
        let tip_spec = format!("{tip_oid}^{{commit}}");
        if !run_git_status(
            "git cat-file -e node_tip",
            &hub_git_dir,
            None,
            &["cat-file", "-e", &tip_spec],
        )
        .await?
        {
            continue;
        }
        // If base_rev is already an ancestor of tip_oid, excluding tip_oid would produce an empty bundle.
        if run_git_status(
            "git merge-base --is-ancestor",
            &hub_git_dir,
            None,
            &["merge-base", "--is-ancestor", base_oid, tip_oid],
        )
        .await?
        {
            continue;
        }
        known_excludes.push(format!("^{tip_oid}"));
    }

    let stage = make_private_tempdir("cant-reverse-stage-")?;
    let alternates = init_quarantine_bare(stage.path(), &hub_git_dir).await?;
    run_git_checked(
        "git update-ref HEAD",
        stage.path(),
        Some(&alternates),
        &["update-ref", "--no-deref", "HEAD", base_oid],
    )
    .await?;

    let out_str = out_path
        .to_str()
        .ok_or_else(|| BundleError::Rejected("non-UTF-8 output bundle path".into()))?;
    let mut args: Vec<&str> = vec!["bundle", "create", out_str, "HEAD"];
    for ex in &known_excludes {
        args.push(ex.as_str());
    }
    run_git_checked(
        "git bundle create reverse",
        stage.path(),
        Some(&alternates),
        &args,
    )
    .await?;

    match hash_and_measure_file(out_path, max_bytes) {
        Ok((byte_len, sha256)) => Ok(BundleArtifact {
            path: out_path.to_path_buf(),
            sha256,
            byte_len,
        }),
        Err(e) => {
            let _ = fs::remove_file(out_path);
            Err(e)
        }
    }
}

/// Verify a Hub -> Node reverse delta bundle in quarantine and import it ONLY into the isolated
/// private ref `refs/cant/bases/<expected_base_rev>` without touching any branch on the node.
pub async fn verify_and_import_reverse_bundle(
    node_repo_path: &Path,
    node_vcs: Vcs,
    bundle_path: &Path,
    expected_sha256: &[u8; 32],
    expected_base_rev: &Revision,
    max_bytes: u64,
) -> Result<String, BundleError> {
    let base_oid = validate_oid(expected_base_rev)?;
    let node_git_dir = resolve_repo_git_dir(node_repo_path, node_vcs)
        .map_err(|e| BundleError::Repo(e.to_string()))?;

    let (_byte_len, actual_sha256) = hash_and_measure_file(bundle_path, max_bytes)?;
    if constant_time::verify_slices_are_equal(&actual_sha256, expected_sha256).is_err() {
        return Err(BundleError::Sha256Mismatch);
    }

    let bundle_str = bundle_path
        .to_str()
        .ok_or_else(|| BundleError::Rejected("non-UTF-8 bundle path".into()))?;

    let quarantine = make_private_tempdir("cant-reverse-quarantine-")?;
    let alternates = init_quarantine_bare(quarantine.path(), &node_git_dir).await?;

    run_git_checked(
        "git bundle verify reverse",
        quarantine.path(),
        Some(&alternates),
        &[
            "-c",
            "transfer.fsckObjects=true",
            "bundle",
            "verify",
            bundle_str,
        ],
    )
    .await
    .map_err(|e| BundleError::Rejected(format!("reverse bundle verify failed: {e}")))?;

    let heads_out = run_git_checked(
        "git bundle list-heads reverse",
        quarantine.path(),
        Some(&alternates),
        &["bundle", "list-heads", bundle_str],
    )
    .await?;
    parse_single_head_bundle_list(&heads_out, base_oid)?;

    run_git_checked(
        "git bundle unbundle reverse",
        quarantine.path(),
        Some(&alternates),
        &[
            "-c",
            "transfer.fsckObjects=true",
            "-c",
            "receive.fsckObjects=true",
            "bundle",
            "unbundle",
            bundle_str,
        ],
    )
    .await
    .map_err(|e| BundleError::Rejected(format!("reverse bundle unbundle failed: {e}")))?;

    run_git_checked(
        "git update-ref quarantine HEAD reverse",
        quarantine.path(),
        Some(&alternates),
        &["update-ref", "--no-deref", "HEAD", base_oid],
    )
    .await?;

    run_git_checked(
        "git fsck --strict reverse",
        quarantine.path(),
        Some(&alternates),
        &["fsck", "--strict", "--no-dangling"],
    )
    .await
    .map_err(|e| BundleError::Rejected(format!("reverse bundle fsck failed: {e}")))?;

    let isolated_ref = format!("refs/cant/bases/{base_oid}");
    let quarantine_str = quarantine
        .path()
        .to_str()
        .ok_or_else(|| BundleError::Rejected("non-UTF-8 quarantine path".into()))?;
    let refspec = format!("HEAD:{isolated_ref}");
    run_git_checked(
        "git fetch reverse into isolated ref",
        &node_git_dir,
        None,
        &[
            "-c",
            "transfer.fsckObjects=true",
            "fetch",
            "--no-tags",
            quarantine_str,
            &refspec,
        ],
    )
    .await?;

    if node_vcs == Vcs::Jj {
        import_into_jj(node_repo_path, &node_git_dir, base_oid).await?;
    }

    Ok(isolated_ref)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pool::root_commit_oids;
    use std::process::Command as StdCommand;

    fn git_sync(dir: &Path, args: &[&str]) -> String {
        let out = StdCommand::new("git")
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "Cant Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Cant Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .args(args)
            .output()
            .expect("spawn git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn jj_sync(dir: &Path, args: &[&str]) -> String {
        let out = StdCommand::new("jj")
            .current_dir(dir)
            .env("JJ_USER", "Cant Test")
            .env("JJ_EMAIL", "test@example.com")
            .args(args)
            .output()
            .expect("spawn jj");
        assert!(
            out.status.success(),
            "jj {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn init_git_repo(dir: &Path) -> Revision {
        fs::create_dir_all(dir).unwrap();
        git_sync(dir, &["init", "-b", "trunk", "-q"]);
        fs::write(dir.join("README.md"), "hello\n").unwrap();
        git_sync(dir, &["add", "README.md"]);
        git_sync(dir, &["commit", "-q", "-m", "initial"]);
        Revision(git_sync(dir, &["rev-parse", "HEAD"]))
    }

    fn object_count(git_dir: &Path) -> usize {
        let out = StdCommand::new("git")
            .arg("--git-dir")
            .arg(git_dir)
            .args(["rev-list", "--all", "--objects"])
            .output()
            .unwrap();
        let loose_and_packed = StdCommand::new("git")
            .arg("--git-dir")
            .arg(git_dir)
            .args(["count-objects", "-v"])
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&loose_and_packed.stdout);
        let mut total = 0usize;
        for line in text.lines() {
            if let Some(v) = line
                .strip_prefix("count: ")
                .or_else(|| line.strip_prefix("in-pack: "))
            {
                total += v.trim().parse::<usize>().unwrap_or(0);
            }
        }
        let _ = out;
        total
    }

    #[tokio::test]
    async fn landing_bundle_git_and_hostile_rejections_without_polluting_hub() {
        let tmp = tempfile::tempdir().unwrap();
        let hub = tmp.path().join("hub");
        let node = tmp.path().join("node");

        let base_rev = init_git_repo(&hub);
        git_sync(
            tmp.path(),
            &["clone", "-q", hub.to_str().unwrap(), node.to_str().unwrap()],
        );

        let hub_git = resolve_repo_git_dir(&hub, Vcs::Git).unwrap();
        let roots = root_commit_oids(&hub_git).await.unwrap();
        assert_eq!(roots, vec![base_rev.clone()]);

        // Node creates a valid linear commit.
        fs::write(node.join("feature.txt"), "clean change\n").unwrap();
        git_sync(&node, &["add", "feature.txt"]);
        git_sync(&node, &["commit", "-q", "-m", "add feature"]);
        let head_rev = Revision(git_sync(&node, &["rev-parse", "HEAD"]));

        let bundle_file = tmp.path().join("valid.bundle");
        let art = create_landing_bundle(
            &node,
            Vcs::Git,
            &base_rev,
            &head_rev,
            &bundle_file,
            DEFAULT_MAX_BUNDLE_BYTES,
        )
        .await
        .unwrap();

        let before_objs = object_count(&hub_git);

        // Hostile 1: SHA-256 mismatch -> rejected, Hub objects untouched.
        let mut bad_sha = art.sha256;
        bad_sha[0] ^= 0xff;
        assert!(matches!(
            verify_and_import_landing_bundle(
                &hub,
                Vcs::Git,
                &art.path,
                &bad_sha,
                &base_rev,
                &head_rev,
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await,
            Err(BundleError::Sha256Mismatch)
        ));
        assert_eq!(object_count(&hub_git), before_objs);

        // Hostile 2: max_bytes exceeded -> rejected.
        assert!(matches!(
            verify_and_import_landing_bundle(
                &hub,
                Vcs::Git,
                &art.path,
                &art.sha256,
                &base_rev,
                &head_rev,
                art.byte_len - 1,
            )
            .await,
            Err(BundleError::SizeLimit(_))
        ));
        assert_eq!(object_count(&hub_git), before_objs);

        // Hostile 3: wrong expected_head -> rejected, Hub objects untouched.
        let fake_head = Revision("0123456789abcdef0123456789abcdef01234567".into());
        assert!(matches!(
            verify_and_import_landing_bundle(
                &hub,
                Vcs::Git,
                &art.path,
                &art.sha256,
                &base_rev,
                &fake_head,
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await,
            Err(BundleError::Rejected(_))
        ));
        assert_eq!(object_count(&hub_git), before_objs);

        // Hostile 4: extra ref / tag in bundle -> rejected, Hub objects untouched.
        git_sync(&node, &["tag", "sneaky-tag", "HEAD"]);
        let tag_bundle = tmp.path().join("extra-ref.bundle");
        git_sync(
            &node,
            &[
                "bundle",
                "create",
                tag_bundle.to_str().unwrap(),
                "HEAD",
                "refs/tags/sneaky-tag",
                &format!("^{}", base_rev.0),
            ],
        );
        let (_, tag_sha) = hash_and_measure_file(&tag_bundle, DEFAULT_MAX_BUNDLE_BYTES).unwrap();
        assert!(matches!(
            verify_and_import_landing_bundle(
                &hub,
                Vcs::Git,
                &tag_bundle,
                &tag_sha,
                &base_rev,
                &head_rev,
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await,
            Err(BundleError::Rejected(_))
        ));
        assert_eq!(object_count(&hub_git), before_objs);

        // Hostile 5: merge commit bundle -> rejected, Hub objects untouched.
        let merge_node = tmp.path().join("merge-node");
        git_sync(
            tmp.path(),
            &[
                "clone",
                "-q",
                hub.to_str().unwrap(),
                merge_node.to_str().unwrap(),
            ],
        );
        git_sync(&merge_node, &["checkout", "-q", "-b", "side"]);
        fs::write(merge_node.join("side.txt"), "side\n").unwrap();
        git_sync(&merge_node, &["add", "side.txt"]);
        git_sync(&merge_node, &["commit", "-q", "-m", "side"]);
        git_sync(&merge_node, &["checkout", "-q", "trunk"]);
        fs::write(merge_node.join("main2.txt"), "main2\n").unwrap();
        git_sync(&merge_node, &["add", "main2.txt"]);
        git_sync(&merge_node, &["commit", "-q", "-m", "main2"]);
        git_sync(
            &merge_node,
            &["merge", "--no-ff", "-q", "side", "-m", "merge side"],
        );
        let merge_head = Revision(git_sync(&merge_node, &["rev-parse", "HEAD"]));
        let merge_bundle = tmp.path().join("merge.bundle");
        git_sync(
            &merge_node,
            &[
                "bundle",
                "create",
                merge_bundle.to_str().unwrap(),
                "HEAD",
                &format!("^{}", base_rev.0),
            ],
        );
        let (_, merge_sha) =
            hash_and_measure_file(&merge_bundle, DEFAULT_MAX_BUNDLE_BYTES).unwrap();
        assert!(matches!(
            verify_and_import_landing_bundle(
                &hub,
                Vcs::Git,
                &merge_bundle,
                &merge_sha,
                &base_rev,
                &merge_head,
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await,
            Err(BundleError::Rejected(_))
        ));
        assert_eq!(object_count(&hub_git), before_objs);

        // Hostile 6: `.git` path injection in tree -> rejected, Hub objects untouched.
        let evil_node = tmp.path().join("evil-node");
        git_sync(
            tmp.path(),
            &[
                "clone",
                "-q",
                hub.to_str().unwrap(),
                evil_node.to_str().unwrap(),
            ],
        );
        let blob_oid = git_sync(&evil_node, &["hash-object", "-w", "--stdin"]);
        let inner_tree = {
            let mut child = StdCommand::new("git")
                .current_dir(&evil_node)
                .args(["mktree"])
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            use std::io::Write as _;
            writeln!(
                child.stdin.as_mut().unwrap(),
                "100644 blob {blob_oid}\tconfig"
            )
            .unwrap();
            let out = child.wait_with_output().unwrap();
            assert!(out.status.success());
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };
        let outer_tree = {
            let mut child = StdCommand::new("git")
                .current_dir(&evil_node)
                .args(["mktree"])
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            use std::io::Write as _;
            writeln!(
                child.stdin.as_mut().unwrap(),
                "040000 tree {inner_tree}\t.GIT"
            )
            .unwrap();
            let out = child.wait_with_output().unwrap();
            assert!(out.status.success());
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };
        let evil_commit = Revision(git_sync(
            &evil_node,
            &[
                "commit-tree",
                &outer_tree,
                "-p",
                &base_rev.0,
                "-m",
                "sneaky .GIT",
            ],
        ));
        git_sync(
            &evil_node,
            &["update-ref", "--no-deref", "HEAD", &evil_commit.0],
        );
        let evil_bundle = tmp.path().join("evil.bundle");
        git_sync(
            &evil_node,
            &[
                "bundle",
                "create",
                evil_bundle.to_str().unwrap(),
                "HEAD",
                &format!("^{}", base_rev.0),
            ],
        );
        let (_, evil_sha) = hash_and_measure_file(&evil_bundle, DEFAULT_MAX_BUNDLE_BYTES).unwrap();
        assert!(matches!(
            verify_and_import_landing_bundle(
                &hub,
                Vcs::Git,
                &evil_bundle,
                &evil_sha,
                &base_rev,
                &evil_commit,
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await,
            Err(BundleError::Rejected(_))
        ));
        assert_eq!(object_count(&hub_git), before_objs);

        // Finally: valid bundle imports cleanly into Hub!
        let report = verify_and_import_landing_bundle(
            &hub,
            Vcs::Git,
            &art.path,
            &art.sha256,
            &base_rev,
            &head_rev,
            DEFAULT_MAX_BUNDLE_BYTES,
        )
        .await
        .unwrap();
        assert_eq!(report.head_rev, head_rev);
        assert_eq!(report.commit_count, 1);
        assert_eq!(
            git_sync(&hub, &["rev-parse", &report.imported_ref]),
            head_rev.0
        );
    }

    #[tokio::test]
    async fn landing_and_reverse_bundle_work_for_colocated_and_non_colocated_jj() {
        for colocated in [true, false] {
            let tmp = tempfile::tempdir().unwrap();
            let hub = tmp.path().join("hub-jj");
            let node = tmp.path().join("node-jj");
            fs::create_dir_all(&hub).unwrap();
            fs::create_dir_all(&node).unwrap();

            let init_flag = if colocated {
                "--colocate"
            } else {
                "--no-colocate"
            };
            jj_sync(&hub, &["git", "init", init_flag, "."]);
            fs::write(hub.join("a.txt"), "base\n").unwrap();
            jj_sync(&hub, &["commit", "-m", "base commit"]);
            jj_sync(&hub, &["bookmark", "create", "trunk", "-r", "@-"]);
            jj_sync(&hub, &["git", "export"]);

            let hub_git = resolve_repo_git_dir(&hub, Vcs::Jj).unwrap();
            let base_rev = Revision(jj_sync(
                &hub,
                &["log", "-G", "--no-pager", "-r", "trunk", "-T", "commit_id"],
            ));
            let roots = root_commit_oids(&hub_git).await.unwrap();
            assert!(
                roots.contains(&base_rev),
                "colocated={colocated}: expected {base_rev:?} in {roots:?}"
            );

            // Clone hub's git store into node jj repo (also colocated or non-colocated).
            jj_sync(
                &node,
                &["git", "clone", init_flag, hub_git.to_str().unwrap(), "."],
            );
            jj_sync(&node, &["bookmark", "track", "trunk", "--remote=origin"]);
            let node_trunk_before = jj_sync(
                &node,
                &["log", "-G", "--no-pager", "-r", "trunk", "-T", "commit_id"],
            );
            assert_eq!(node_trunk_before, base_rev.0);

            // 1. Hub -> Node reverse delta bundle for an UNPUSHED local Hub commit.
            jj_sync(&hub, &["new", "trunk"]);
            fs::write(hub.join("unpushed.txt"), "hub unpushed\n").unwrap();
            jj_sync(&hub, &["commit", "-m", "hub unpushed commit"]);
            jj_sync(&hub, &["bookmark", "set", "trunk", "-r", "@-"]);
            jj_sync(&hub, &["git", "export"]);
            let hub_new_rev = Revision(jj_sync(
                &hub,
                &["log", "-G", "--no-pager", "-r", "trunk", "-T", "commit_id"],
            ));

            let rev_bundle = tmp.path().join("reverse.bundle");
            let rev_art = create_reverse_delta_bundle(
                &hub,
                Vcs::Jj,
                &hub_new_rev,
                std::slice::from_ref(&base_rev),
                &rev_bundle,
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await
            .unwrap();

            let isolated_ref = verify_and_import_reverse_bundle(
                &node,
                Vcs::Jj,
                &rev_art.path,
                &rev_art.sha256,
                &hub_new_rev,
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await
            .unwrap();
            assert_eq!(isolated_ref, format!("refs/cant/bases/{}", hub_new_rev.0));

            // Node's own `trunk` MUST NOT have moved!
            let node_trunk_after = jj_sync(
                &node,
                &["log", "-G", "--no-pager", "-r", "trunk", "-T", "commit_id"],
            );
            assert_eq!(node_trunk_after, base_rev.0);

            // Yet `jj log` on Node sees the reverse-synced unpushed commit!
            let seen_on_node = jj_sync(
                &node,
                &[
                    "log",
                    "-G",
                    "--no-pager",
                    "-r",
                    &format!("commit_id({})", hub_new_rev.0),
                    "-T",
                    "description.first_line()",
                ],
            );
            assert_eq!(seen_on_node, "hub unpushed commit");

            // 2. Node commits on top of hub_new_rev and lands back to Hub via quarantined bundle!
            jj_sync(&node, &["new", &hub_new_rev.0]);
            fs::write(node.join("node_work.txt"), "built on mac\n").unwrap();
            jj_sync(&node, &["commit", "-m", "node jj commit"]);
            let node_head_rev = Revision(jj_sync(
                &node,
                &["log", "-G", "--no-pager", "-r", "@-", "-T", "commit_id"],
            ));
            jj_sync(&node, &["git", "export"]);

            let land_bundle = tmp.path().join("land-jj.bundle");
            let land_art = create_landing_bundle(
                &node,
                Vcs::Jj,
                &hub_new_rev,
                &node_head_rev,
                &land_bundle,
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await
            .unwrap();

            let report = verify_and_import_landing_bundle(
                &hub,
                Vcs::Jj,
                &land_art.path,
                &land_art.sha256,
                &hub_new_rev,
                &node_head_rev,
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await
            .unwrap();
            assert_eq!(report.head_rev, node_head_rev);
            assert_eq!(report.commit_count, 1);

            // `jj log` on Hub sees the landed commit cleanly!
            let seen_on_hub = jj_sync(
                &hub,
                &[
                    "log",
                    "-G",
                    "--no-pager",
                    "-r",
                    &format!("commit_id({})", node_head_rev.0),
                    "-T",
                    "description.first_line()",
                ],
            );
            assert_eq!(seen_on_hub, "node jj commit");
        }
    }

    #[tokio::test]
    async fn reverse_delta_bundle_plain_git_preserves_node_trunk() {
        let tmp = tempfile::tempdir().unwrap();
        let hub = tmp.path().join("hub");
        let node = tmp.path().join("node");

        let base_rev = init_git_repo(&hub);
        git_sync(
            tmp.path(),
            &["clone", "-q", hub.to_str().unwrap(), node.to_str().unwrap()],
        );

        // Hub creates an unpushed local commit.
        fs::write(hub.join("hub_local.txt"), "unpushed on hub\n").unwrap();
        git_sync(&hub, &["add", "hub_local.txt"]);
        git_sync(&hub, &["commit", "-q", "-m", "hub unpushed"]);
        let hub_head = Revision(git_sync(&hub, &["rev-parse", "HEAD"]));

        let bundle = tmp.path().join("rev-git.bundle");
        let art = create_reverse_delta_bundle(
            &hub,
            Vcs::Git,
            &hub_head,
            std::slice::from_ref(&base_rev),
            &bundle,
            DEFAULT_MAX_BUNDLE_BYTES,
        )
        .await
        .unwrap();

        let isolated_ref = verify_and_import_reverse_bundle(
            &node,
            Vcs::Git,
            &art.path,
            &art.sha256,
            &hub_head,
            DEFAULT_MAX_BUNDLE_BYTES,
        )
        .await
        .unwrap();
        assert_eq!(isolated_ref, format!("refs/cant/bases/{}", hub_head.0));
        assert_eq!(git_sync(&node, &["rev-parse", "trunk"]), base_rev.0);
        assert_eq!(git_sync(&node, &["rev-parse", &isolated_ref]), hub_head.0);
    }
}
