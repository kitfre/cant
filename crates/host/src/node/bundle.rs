//! Quarantined Git + colocated/non-colocated `jj` bundle creation, verification, and import.
//!
//! Security invariants:
//! - Every `git` invocation passes `-c core.hooksPath=/dev/null`, `-c protocol.ext.allow=never`,
//!   `-c core.fsmonitor=false`, `-c submodule.recurse=false`, `-c gc.auto=0`, explicit `--git-dir`,
//!   sanitized config/protocol environment (`GIT_CONFIG_NOSYSTEM=1`, `GIT_CONFIG_GLOBAL=/dev/null`,
//!   `GIT_NO_LAZY_FETCH=1`, `GIT_NO_REPLACE_OBJECTS=1`, `GIT_ALLOW_PROTOCOL=""` or `"file"` for
//!   local quarantine fetches), and a bounded 60s subprocess timeout with process-group kill.
//! - Untrusted bundles are verified in a private `0700` temporary bare quarantine repository
//!   (`--template=`) borrowing target objects read-only via `objects/info/alternates`. Hostile
//!   bundles are rejected without writing a single byte into the target repository's `objects/`.
//! - Object verification is strictly O(bundle): `bundle unbundle` runs `index-pack --strict` via
//!   `transfer.fsckObjects=true` + `fetch.fsckObjects=true` + `receive.fsckObjects=true`, followed
//!   by `verify-pack` on quarantine packs only (never scanning Hub's entire alternate object store).
//! - Both landing and reverse bundles enforce `git cat-file -t <oid> == "commit"` (rejecting
//!   annotated tags, trees, or blobs advertised as `HEAD`).
//! - Landing bundles inspect `git diff-tree -r --root --no-commit-id --raw --no-abbrev --no-renames -z`
//!   for every commit, rejecting gitlinks (`160000`), `.gitmodules`, `.git`, `.jj`, HFS+ ignorable
//!   codepoint lookalikes, and unsafe paths.
//! - Reverse delta bundles import ONLY into `refs/cant/bases/<base_rev>` and never mutate any
//!   branch (`trunk`/`main`/`HEAD`) on the worker node.

use crate::pool::resolve_repo_git_dir;
use aws_lc_rs::constant_time;
use cant_protocol::pool::{Revision, Vcs};
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::process::{Child, Command};

/// Default hard cap on bundle size (64 MiB).
pub const DEFAULT_MAX_BUNDLE_BYTES: u64 = 64 * 1024 * 1024;

/// Maximum linear commits permitted in a single landing bundle.
pub const MAX_LANDING_COMMITS: usize = 256;

/// Maximum `have_tips` considered when creating a Hub -> Node reverse delta bundle.
pub const MAX_NODE_TIPS: usize = 16;

/// Bounded execution timeout for `git` / `jj` subprocesses.
pub const SUBPROCESS_TIMEOUT: Duration = Duration::from_secs(60);

/// Maximum stdout/stderr bytes drained from a single `git` / `jj` command (16 MiB).
const MAX_SUBPROCESS_OUTPUT_BYTES: u64 = 16 * 1024 * 1024;

const ZERO_OID_SHA1: &str = "0000000000000000000000000000000000000000";
const ZERO_OID_SHA256: &str = "0000000000000000000000000000000000000000000000000000000000000000";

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
    #[error("git/jj command timed out ({step})")]
    Timeout { step: &'static str },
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

fn zero_oid_for(oid: &str) -> &'static str {
    if oid.len() == 64 {
        ZERO_OID_SHA256
    } else {
        ZERO_OID_SHA1
    }
}

/// Ensure a filesystem path passed as a positional CLI argument can never be parsed as a flag
/// (never starts with `-`, valid UTF-8, no NUL).
fn safe_path_arg(path: &Path) -> Result<String, BundleError> {
    let raw = path
        .to_str()
        .ok_or_else(|| BundleError::Rejected("non-UTF-8 filesystem path".into()))?;
    if raw.is_empty() || raw.contains('\0') {
        return Err(BundleError::Rejected("empty or NUL filesystem path".into()));
    }
    if raw.starts_with('-') {
        Ok(format!("./{raw}"))
    } else {
        Ok(raw.to_owned())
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

struct ChildGroup(Option<Child>);

impl ChildGroup {
    fn terminate(&mut self) -> Option<Child> {
        let mut child = self.0.take()?;
        #[cfg(unix)]
        if let Some(pid) = child.id() {
            // SAFETY: child was spawned as its own process group leader (`process_group(0)`).
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
        #[cfg(not(unix))]
        let _ = child.start_kill();
        let _ = &mut child;
        Some(child)
    }
}

impl Drop for ChildGroup {
    fn drop(&mut self) {
        if let Some(mut child) = self.terminate() {
            tokio::spawn(async move {
                let _ = child.wait().await;
            });
        }
    }
}

struct BoundedOutput {
    success: bool,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

async fn drain_bounded<R: tokio::io::AsyncRead + Unpin>(
    pipe: R,
    cap: u64,
    step: &'static str,
) -> Result<Vec<u8>, BundleError> {
    let mut buf = Vec::new();
    pipe.take(cap + 1)
        .read_to_end(&mut buf)
        .await
        .map_err(|source| BundleError::Io {
            context: step,
            source,
        })?;
    if buf.len() as u64 > cap {
        return Err(BundleError::Rejected(format!(
            "subprocess output exceeded cap ({cap} bytes) during {step}"
        )));
    }
    Ok(buf)
}

async fn run_bounded(
    step: &'static str,
    cmd: &mut Command,
    timeout: Duration,
) -> Result<BoundedOutput, BundleError> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = cmd.spawn().map_err(|source| BundleError::Io {
        context: step,
        source,
    })?;
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let mut group = ChildGroup(Some(child));

    let res = tokio::time::timeout(timeout, async {
        let (out, err) = tokio::try_join!(
            drain_bounded(stdout, MAX_SUBPROCESS_OUTPUT_BYTES, step),
            drain_bounded(stderr, MAX_SUBPROCESS_OUTPUT_BYTES, step)
        )?;
        let status = group
            .0
            .as_mut()
            .expect("child present")
            .wait()
            .await
            .map_err(|source| BundleError::Io {
                context: step,
                source,
            })?;
        group.0 = None;
        Ok::<BoundedOutput, BundleError>(BoundedOutput {
            success: status.success(),
            stdout: out,
            stderr: err,
        })
    })
    .await;

    match res {
        Ok(inner) => inner,
        Err(_) => {
            if let Some(mut child) = group.terminate() {
                let _ = child.wait().await;
            }
            Err(BundleError::Timeout { step })
        }
    }
}

fn strip_git_env(cmd: &mut Command) {
    for var in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_TEMPLATE_DIR",
        "GIT_CONFIG",
        "GIT_CONFIG_PARAMETERS",
        "GIT_CONFIG_COUNT",
        "GIT_COMMON_DIR",
        "GIT_NAMESPACE",
    ] {
        cmd.env_remove(var);
    }
    cmd.env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_ATTR_NOSYSTEM", "1")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("LC_ALL", "C");
}

fn sanitized_git(git_dir: &Path, alternates: Option<&Path>, allow_protocol: &str) -> Command {
    let mut cmd = Command::new("git");
    strip_git_env(&mut cmd);
    cmd.env("GIT_ALLOW_PROTOCOL", allow_protocol);
    if let Some(alt) = alternates {
        cmd.env("GIT_ALTERNATE_OBJECT_DIRECTORIES", alt);
    }
    cmd.arg("--git-dir").arg(git_dir).args([
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "protocol.ext.allow=never",
        "-c",
        "core.fsmonitor=false",
        "-c",
        "submodule.recurse=false",
        "-c",
        "gc.auto=0",
    ]);
    cmd
}

async fn run_git_checked(
    step: &'static str,
    git_dir: &Path,
    alternates: Option<&Path>,
    args: &[&str],
) -> Result<Vec<u8>, BundleError> {
    let mut cmd = sanitized_git(git_dir, alternates, "");
    cmd.args(args);
    let out = run_bounded(step, &mut cmd, SUBPROCESS_TIMEOUT).await?;
    if !out.success {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        return Err(BundleError::Command { step, detail });
    }
    Ok(out.stdout)
}

async fn run_git_file_fetch(
    step: &'static str,
    git_dir: &Path,
    source_repo: &Path,
    refspec: &str,
) -> Result<(), BundleError> {
    let source_canon = source_repo
        .canonicalize()
        .map_err(|source| BundleError::Io {
            context: "canonicalize quarantine repo",
            source,
        })?;
    let source_arg = safe_path_arg(&source_canon)?;
    let mut cmd = sanitized_git(git_dir, None, "file");
    cmd.args([
        "-c",
        "protocol.allow=never",
        "-c",
        "protocol.file.allow=always",
        "-c",
        "transfer.fsckObjects=true",
        "-c",
        "fetch.fsckObjects=true",
        "fetch",
        "--no-tags",
        "--",
        &source_arg,
        refspec,
    ]);
    let out = run_bounded(step, &mut cmd, SUBPROCESS_TIMEOUT).await?;
    if !out.success {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        return Err(BundleError::Command { step, detail });
    }
    Ok(())
}

async fn run_git_status(
    step: &'static str,
    git_dir: &Path,
    alternates: Option<&Path>,
    args: &[&str],
) -> Result<bool, BundleError> {
    let mut cmd = sanitized_git(git_dir, alternates, "");
    cmd.args(args);
    let out = run_bounded(step, &mut cmd, SUBPROCESS_TIMEOUT).await?;
    Ok(out.success)
}

async fn init_quarantine_bare(
    quarantine_dir: &Path,
    borrow_git_dir: &Path,
) -> Result<PathBuf, BundleError> {
    let q_arg = safe_path_arg(quarantine_dir)?;
    let mut cmd = Command::new("git");
    strip_git_env(&mut cmd);
    cmd.env("GIT_ALLOW_PROTOCOL", "").args([
        "-c",
        "core.hooksPath=/dev/null",
        "init",
        "--bare",
        "--template=",
        "-q",
        "--",
        &q_arg,
    ]);
    let out = run_bounded("git init --bare quarantine", &mut cmd, SUBPROCESS_TIMEOUT).await?;
    if !out.success {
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
        "{}\n",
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

/// Open `path` without following symlinks or blocking on FIFOs, `fstat` the open fd to confirm it
/// is a regular file within `max_bytes`, and compute its exact byte length and SHA-256 digest.
fn hash_and_measure_file(path: &Path, max_bytes: u64) -> Result<(u64, [u8; 32]), BundleError> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let mut file = opts.open(path).map_err(|source| BundleError::Io {
        context: "open bundle file",
        source,
    })?;
    let meta = file.metadata().map_err(|source| BundleError::Io {
        context: "fstat bundle file",
        source,
    })?;
    if !meta.is_file() {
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

/// Verify only the newly unpacked pack(s) inside `quarantine_dir/objects/pack` in O(bundle) time
/// (never scanning Hub's alternate object store).
async fn verify_quarantine_packs(
    quarantine_dir: &Path,
    alternates: &Path,
) -> Result<(), BundleError> {
    let pack_dir = quarantine_dir.join("objects/pack");
    if !pack_dir.is_dir() {
        return Ok(());
    }
    let mut pack_paths = Vec::new();
    let entries = fs::read_dir(&pack_dir).map_err(|source| BundleError::Io {
        context: "read quarantine pack dir",
        source,
    })?;
    for entry in entries {
        let entry = entry.map_err(|source| BundleError::Io {
            context: "read quarantine pack entry",
            source,
        })?;
        let p = entry.path();
        if p.extension().and_then(|s| s.to_str()) == Some("pack") {
            pack_paths.push(p);
        }
    }
    for pack in pack_paths {
        let arg = safe_path_arg(&pack)?;
        run_git_checked(
            "git verify-pack",
            quarantine_dir,
            Some(alternates),
            &["verify-pack", "--", &arg],
        )
        .await
        .map_err(|e| BundleError::Rejected(format!("quarantine pack verification failed: {e}")))?;
    }
    Ok(())
}

/// Ensure `oid` resolves specifically to a `"commit"` object (never an annotated tag, tree, or blob).
async fn ensure_object_is_commit(
    quarantine_dir: &Path,
    alternates: &Path,
    oid: &str,
) -> Result<(), BundleError> {
    let out = run_git_checked(
        "git cat-file -t",
        quarantine_dir,
        Some(alternates),
        &["cat-file", "-t", "--", oid],
    )
    .await
    .map_err(|e| BundleError::Rejected(format!("unable to inspect target object {oid}: {e}")))?;
    let kind = String::from_utf8_lossy(&out).trim().to_owned();
    if kind != "commit" {
        return Err(BundleError::Rejected(format!(
            "bundle HEAD object {oid} has type '{kind}', expected 'commit'"
        )));
    }
    Ok(())
}

fn is_hfs_ignorable(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}'
            | '\u{034F}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'
            | '\u{206A}'..='\u{206F}'
            | '\u{FEFF}'
    )
}

/// Reject `.git`, `.jj`, `.gitmodules`, dot/dotdot, leading `/`, NUL bytes, or Windows/HFS+ lookalikes.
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
        let cleaned: String = comp.chars().filter(|&c| !is_hfs_ignorable(c)).collect();
        let trimmed = cleaned.trim_end_matches(['.', ' ']);
        if trimmed.eq_ignore_ascii_case(".git")
            || trimmed.eq_ignore_ascii_case(".jj")
            || trimmed.eq_ignore_ascii_case(".gitmodules")
            || trimmed.to_ascii_lowercase().starts_with("git~")
        {
            return Err(BundleError::Rejected(format!(
                "forbidden VCS metadata path component '{comp}' in '{s}'"
            )));
        }
    }
    Ok(())
}

/// Parse `git diff-tree -r --root --no-commit-id --raw --no-abbrev --no-renames -z <commit>`
/// output, rejecting `160000` gitlink modes (old or new) as well as forbidden/unsafe paths.
fn validate_diff_tree_raw_z(raw: &[u8]) -> Result<(), BundleError> {
    if raw.is_empty() {
        return Ok(());
    }
    let mut fields = raw.split(|&b| b == 0);
    while let Some(meta_bytes) = fields.next() {
        if meta_bytes.is_empty() {
            // Trailing NUL at end of output.
            if fields.next().is_none() {
                break;
            }
            return Err(BundleError::Rejected(
                "unexpected empty entry in diff-tree --raw -z output".into(),
            ));
        }
        let meta = std::str::from_utf8(meta_bytes)
            .map_err(|_| BundleError::Rejected("non-UTF-8 diff-tree metadata".into()))?;
        let rest = meta.strip_prefix(':').ok_or_else(|| {
            BundleError::Rejected(format!("malformed diff-tree --raw header '{meta}'"))
        })?;
        let mut parts = rest.split_ascii_whitespace();
        let old_mode = parts
            .next()
            .ok_or_else(|| BundleError::Rejected("missing old mode in diff-tree".into()))?;
        let new_mode = parts
            .next()
            .ok_or_else(|| BundleError::Rejected("missing new mode in diff-tree".into()))?;
        let _old_oid = parts
            .next()
            .ok_or_else(|| BundleError::Rejected("missing old oid in diff-tree".into()))?;
        let _new_oid = parts
            .next()
            .ok_or_else(|| BundleError::Rejected("missing new oid in diff-tree".into()))?;
        let _status = parts
            .next()
            .ok_or_else(|| BundleError::Rejected("missing status in diff-tree".into()))?;

        if old_mode == "160000" || new_mode == "160000" {
            return Err(BundleError::Rejected(
                "gitlink/submodule entries (mode 160000) are not permitted in landing bundles"
                    .into(),
            ));
        }

        let path_bytes = fields.next().ok_or_else(|| {
            BundleError::Rejected("truncated path entry in diff-tree --raw -z output".into())
        })?;
        validate_tree_path(path_bytes)?;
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

    // Inspect EVERY commit's raw diff-tree (modes + paths) for gitlinks, .gitmodules, .git, .jj.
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
                "--raw",
                "--no-abbrev",
                "--no-renames",
                "-z",
                commit,
            ],
        )
        .await?;
        validate_diff_tree_raw_z(&diff_out)?;
    }

    Ok(commits.len() as u32)
}

fn sanitized_jj(repo_path: &Path, jj_home: &Path) -> Command {
    let mut cmd = Command::new("jj");
    strip_git_env(&mut cmd);
    cmd.current_dir(repo_path)
        .env("JJ_CONFIG", "/dev/null")
        .env("HOME", jj_home)
        .env("XDG_CONFIG_HOME", jj_home.join("config"))
        .env("GIT_ALLOW_PROTOCOL", "")
        .args([
            "--no-pager",
            "--color=never",
            "--config",
            "signing.behavior='drop'",
            "--ignore-working-copy",
        ]);
    cmd
}

async fn import_into_jj(repo_path: &Path, git_dir: &Path, oid: &str) -> Result<(), BundleError> {
    // `jj git import` discovers commits reachable from refs/heads/* or refs/remotes/* (not refs/cant/*).
    // Use a unique per-invocation ref created with zero-OID CAS so concurrent imports never collide
    // or clobber an existing branch, and isolate `jj` config/HOME mirroring `pool/vcs.rs`.
    let tmp_branch = format!("cant-import-{}", uuid::Uuid::new_v4().simple());
    let tmp_ref = format!("refs/heads/{tmp_branch}");
    let zero_oid = zero_oid_for(oid);
    let jj_home = make_private_tempdir("cant-jj-home-")?;

    run_git_checked(
        "git update-ref temp jj import",
        git_dir,
        None,
        &["update-ref", &tmp_ref, oid, zero_oid],
    )
    .await?;

    let mut import_cmd = sanitized_jj(repo_path, jj_home.path());
    import_cmd.args(["git", "import"]);
    let import_res = run_bounded("jj git import", &mut import_cmd, SUBPROCESS_TIMEOUT).await;

    // Always clean up the temporary ref with expected-old CAS even if `jj git import` failed.
    let _ = run_git_checked(
        "git update-ref -d temp jj import",
        git_dir,
        None,
        &["update-ref", "-d", &tmp_ref, oid],
    )
    .await;

    let import_out = import_res?;
    if !import_out.success {
        return Err(BundleError::Command {
            step: "jj git import",
            detail: String::from_utf8_lossy(&import_out.stderr)
                .trim()
                .to_owned(),
        });
    }

    // Forget the temporary bookmark inside jj so it leaves zero bookmark clutter while keeping the commit.
    let mut forget_cmd = sanitized_jj(repo_path, jj_home.path());
    forget_cmd.args(["bookmark", "forget", &tmp_branch]);
    let _ = run_bounded("jj bookmark forget", &mut forget_cmd, SUBPROCESS_TIMEOUT).await;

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
    let out_str = safe_path_arg(out_path)?;
    run_git_checked(
        "git bundle create",
        stage.path(),
        Some(&alternates),
        &["bundle", "create", &out_str, "HEAD", &exclude],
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

    // 1. Check file size cap and exact SHA-256 (O_NOFOLLOW | O_NONBLOCK + fstat) before Git touches it.
    let (_byte_len, actual_sha256) = hash_and_measure_file(bundle_path, max_bytes)?;
    if constant_time::verify_slices_are_equal(&actual_sha256, expected_sha256).is_err() {
        return Err(BundleError::Sha256Mismatch);
    }

    let bundle_canon = bundle_path
        .canonicalize()
        .map_err(|source| BundleError::Io {
            context: "canonicalize bundle path",
            source,
        })?;
    let bundle_str = safe_path_arg(&bundle_canon)?;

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
            "-c",
            "fetch.fsckObjects=true",
            "bundle",
            "verify",
            "--",
            &bundle_str,
        ],
    )
    .await
    .map_err(|e| BundleError::Rejected(format!("bundle verify failed: {e}")))?;

    // 4. Inspect bundle heads: MUST be strictly a single `HEAD` ref equal to `expected_head`.
    let heads_out = run_git_checked(
        "git bundle list-heads",
        quarantine.path(),
        Some(&alternates),
        &["bundle", "list-heads", &bundle_str],
    )
    .await?;
    parse_single_head_bundle_list(&heads_out, head_oid)?;

    // 5. Unbundle into quarantine with strict O(bundle) fsck (`index-pack --strict` via fsckObjects),
    // verify quarantine packs, verify HEAD is a commit (not tag/tree/blob), and inspect ancestry/paths.
    run_git_checked(
        "git bundle unbundle",
        quarantine.path(),
        Some(&alternates),
        &[
            "-c",
            "transfer.fsckObjects=true",
            "-c",
            "fetch.fsckObjects=true",
            "-c",
            "receive.fsckObjects=true",
            "bundle",
            "unbundle",
            &bundle_str,
        ],
    )
    .await
    .map_err(|e| BundleError::Rejected(format!("bundle unbundle failed: {e}")))?;

    verify_quarantine_packs(quarantine.path(), &alternates).await?;
    ensure_object_is_commit(quarantine.path(), &alternates, head_oid).await?;

    run_git_checked(
        "git update-ref quarantine HEAD",
        quarantine.path(),
        Some(&alternates),
        &["update-ref", "--no-deref", "HEAD", head_oid],
    )
    .await?;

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
    let refspec = format!("HEAD:{imported_ref}");
    run_git_file_fetch(
        "git fetch from quarantine",
        &hub_git_dir,
        quarantine.path(),
        &refspec,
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

    let out_str = safe_path_arg(out_path)?;
    let mut args: Vec<&str> = vec!["bundle", "create", &out_str, "HEAD"];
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

    let bundle_canon = bundle_path
        .canonicalize()
        .map_err(|source| BundleError::Io {
            context: "canonicalize reverse bundle path",
            source,
        })?;
    let bundle_str = safe_path_arg(&bundle_canon)?;

    let quarantine = make_private_tempdir("cant-reverse-quarantine-")?;
    let alternates = init_quarantine_bare(quarantine.path(), &node_git_dir).await?;

    run_git_checked(
        "git bundle verify reverse",
        quarantine.path(),
        Some(&alternates),
        &[
            "-c",
            "transfer.fsckObjects=true",
            "-c",
            "fetch.fsckObjects=true",
            "bundle",
            "verify",
            "--",
            &bundle_str,
        ],
    )
    .await
    .map_err(|e| BundleError::Rejected(format!("reverse bundle verify failed: {e}")))?;

    let heads_out = run_git_checked(
        "git bundle list-heads reverse",
        quarantine.path(),
        Some(&alternates),
        &["bundle", "list-heads", &bundle_str],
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
            "fetch.fsckObjects=true",
            "-c",
            "receive.fsckObjects=true",
            "bundle",
            "unbundle",
            &bundle_str,
        ],
    )
    .await
    .map_err(|e| BundleError::Rejected(format!("reverse bundle unbundle failed: {e}")))?;

    verify_quarantine_packs(quarantine.path(), &alternates).await?;
    ensure_object_is_commit(quarantine.path(), &alternates, base_oid).await?;

    run_git_checked(
        "git update-ref quarantine HEAD reverse",
        quarantine.path(),
        Some(&alternates),
        &["update-ref", "--no-deref", "HEAD", base_oid],
    )
    .await?;

    let isolated_ref = format!("refs/cant/bases/{base_oid}");
    let refspec = format!("HEAD:{isolated_ref}");
    run_git_file_fetch(
        "git fetch reverse into isolated ref",
        &node_git_dir,
        quarantine.path(),
        &refspec,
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
    use std::io::Write as _;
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
        total
    }

    fn mktree_with_line(dir: &Path, line: &str) -> String {
        let mut child = StdCommand::new("git")
            .current_dir(dir)
            .args(["mktree"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        writeln!(child.stdin.as_mut().unwrap(), "{line}").unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success());
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    /// Craft a synthetic git bundle v2 whose header advertises a single `HEAD` pointing at
    /// `target_oid` (which may be a tag, blob, or tree!) packed via `git pack-objects`.
    fn craft_raw_object_bundle(
        repo_dir: &Path,
        target_oid: &str,
        prereq_oid: Option<&str>,
        out_path: &Path,
    ) {
        let mut pack_child = StdCommand::new("git")
            .current_dir(repo_dir)
            .args(["pack-objects", "--stdout", "-q"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        writeln!(pack_child.stdin.as_mut().unwrap(), "{target_oid}").unwrap();
        let pack_out = pack_child.wait_with_output().unwrap();
        assert!(pack_out.status.success());

        let mut bundle = Vec::new();
        bundle.extend_from_slice(b"# v2 git bundle\n");
        if let Some(pre) = prereq_oid {
            bundle.extend_from_slice(format!("-{pre} prereq\n").as_bytes());
        }
        bundle.extend_from_slice(format!("{target_oid} HEAD\n\n").as_bytes());
        bundle.extend_from_slice(&pack_out.stdout);
        fs::write(out_path, bundle).unwrap();
    }

    #[test]
    fn hfs_ignorable_codepoints_and_gitmodules_are_rejected() {
        for bad in [
            ".git/config",
            ".GIT/hooks/post-checkout",
            ".\u{200B}git/config",
            ".\u{2060}jj/config",
            ".\u{00AD}jj/repo",
            ".\u{034F}git/HEAD",
            ".gitmodules",
            "sub/.GITMODULES",
            "sub/.\u{200B}gitmodules",
        ] {
            assert!(
                validate_tree_path(bad.as_bytes()).is_err(),
                "expected rejection for {bad:?}"
            );
        }
        assert!(validate_tree_path(b"src/lib.rs").is_ok());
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

        // Hostile 4: corrupt pack object inside bundle (with matching bundle SHA-256!) -> rejected.
        let corrupt_bundle = tmp.path().join("corrupt.bundle");
        let mut corrupt_bytes = fs::read(&art.path).unwrap();
        let idx = corrupt_bytes.len() - 25;
        corrupt_bytes[idx] ^= 0xff;
        fs::write(&corrupt_bundle, &corrupt_bytes).unwrap();
        let (_, corrupt_sha) =
            hash_and_measure_file(&corrupt_bundle, DEFAULT_MAX_BUNDLE_BYTES).unwrap();
        assert!(matches!(
            verify_and_import_landing_bundle(
                &hub,
                Vcs::Git,
                &corrupt_bundle,
                &corrupt_sha,
                &base_rev,
                &head_rev,
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await,
            Err(BundleError::Rejected(_))
        ));
        assert_eq!(object_count(&hub_git), before_objs);

        // Hostile 5: extra ref / tag in bundle -> rejected, Hub objects untouched.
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

        // Hostile 6: annotated tag advertised as HEAD -> rejected by cat-file -t == "commit".
        git_sync(&node, &["tag", "-a", "ann-tag", "-m", "annotated", "HEAD"]);
        let ann_tag_oid = Revision(git_sync(&node, &["rev-parse", "refs/tags/ann-tag"]));
        let ann_bundle = tmp.path().join("ann-tag-head.bundle");
        craft_raw_object_bundle(&node, &ann_tag_oid.0, Some(&base_rev.0), &ann_bundle);
        let (_, ann_sha) = hash_and_measure_file(&ann_bundle, DEFAULT_MAX_BUNDLE_BYTES).unwrap();
        assert!(matches!(
            verify_and_import_landing_bundle(
                &hub,
                Vcs::Git,
                &ann_bundle,
                &ann_sha,
                &base_rev,
                &ann_tag_oid,
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await,
            Err(BundleError::Rejected(_))
        ));
        assert_eq!(object_count(&hub_git), before_objs);

        // Hostile 7: merge commit bundle -> rejected, Hub objects untouched.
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

        // Hostile 8: `.git` path injection in tree -> rejected, Hub objects untouched.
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
        let inner_tree = mktree_with_line(&evil_node, &format!("100644 blob {blob_oid}\tconfig"));
        let outer_tree = mktree_with_line(&evil_node, &format!("040000 tree {inner_tree}\t.GIT"));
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

        // Hostile 9: `160000` gitlink/submodule entry -> rejected, Hub objects untouched.
        let gitlink_tree =
            mktree_with_line(&evil_node, &format!("160000 commit {}\tsubmod", base_rev.0));
        let gitlink_commit = Revision(git_sync(
            &evil_node,
            &[
                "commit-tree",
                &gitlink_tree,
                "-p",
                &base_rev.0,
                "-m",
                "sneaky gitlink",
            ],
        ));
        git_sync(
            &evil_node,
            &["update-ref", "--no-deref", "HEAD", &gitlink_commit.0],
        );
        let gitlink_bundle = tmp.path().join("gitlink.bundle");
        git_sync(
            &evil_node,
            &[
                "bundle",
                "create",
                gitlink_bundle.to_str().unwrap(),
                "HEAD",
                &format!("^{}", base_rev.0),
            ],
        );
        let (_, gitlink_sha) =
            hash_and_measure_file(&gitlink_bundle, DEFAULT_MAX_BUNDLE_BYTES).unwrap();
        assert!(matches!(
            verify_and_import_landing_bundle(
                &hub,
                Vcs::Git,
                &gitlink_bundle,
                &gitlink_sha,
                &base_rev,
                &gitlink_commit,
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await,
            Err(BundleError::Rejected(_))
        ));
        assert_eq!(object_count(&hub_git), before_objs);

        // Hostile 10: `.gitmodules` file -> rejected, Hub objects untouched.
        let gm_tree = mktree_with_line(&evil_node, &format!("100644 blob {blob_oid}\t.gitmodules"));
        let gm_commit = Revision(git_sync(
            &evil_node,
            &[
                "commit-tree",
                &gm_tree,
                "-p",
                &base_rev.0,
                "-m",
                "sneaky gitmodules",
            ],
        ));
        git_sync(
            &evil_node,
            &["update-ref", "--no-deref", "HEAD", &gm_commit.0],
        );
        let gm_bundle = tmp.path().join("gitmodules.bundle");
        git_sync(
            &evil_node,
            &[
                "bundle",
                "create",
                gm_bundle.to_str().unwrap(),
                "HEAD",
                &format!("^{}", base_rev.0),
            ],
        );
        let (_, gm_sha) = hash_and_measure_file(&gm_bundle, DEFAULT_MAX_BUNDLE_BYTES).unwrap();
        assert!(matches!(
            verify_and_import_landing_bundle(
                &hub,
                Vcs::Git,
                &gm_bundle,
                &gm_sha,
                &base_rev,
                &gm_commit,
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
    async fn reverse_delta_bundle_plain_git_preserves_node_trunk_and_rejects_non_commit_head() {
        let tmp = tempfile::tempdir().unwrap();
        let hub = tmp.path().join("hub");
        let node = tmp.path().join("node");

        let base_rev = init_git_repo(&hub);
        git_sync(
            tmp.path(),
            &["clone", "-q", hub.to_str().unwrap(), node.to_str().unwrap()],
        );
        let node_git = resolve_repo_git_dir(&node, Vcs::Git).unwrap();
        let node_objs_before = object_count(&node_git);

        // Hostile reverse bundle advertising a raw blob OID as HEAD -> rejected, Node objects untouched.
        let raw_blob_oid = {
            let mut child = StdCommand::new("git")
                .current_dir(&hub)
                .args(["hash-object", "-w", "--stdin"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            writeln!(child.stdin.as_mut().unwrap(), "not a commit").unwrap();
            let out = child.wait_with_output().unwrap();
            assert!(out.status.success());
            Revision(String::from_utf8_lossy(&out.stdout).trim().to_owned())
        };
        let blob_bundle = tmp.path().join("blob-head.bundle");
        craft_raw_object_bundle(&hub, &raw_blob_oid.0, None, &blob_bundle);
        let (_, blob_sha) = hash_and_measure_file(&blob_bundle, DEFAULT_MAX_BUNDLE_BYTES).unwrap();
        assert!(matches!(
            verify_and_import_reverse_bundle(
                &node,
                Vcs::Git,
                &blob_bundle,
                &blob_sha,
                &raw_blob_oid,
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await,
            Err(BundleError::Rejected(_))
        ));
        assert_eq!(object_count(&node_git), node_objs_before);

        // Valid reverse delta bundle: Hub creates an unpushed local commit.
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
