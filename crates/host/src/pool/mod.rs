//! Durable workspace leases. A repository has one mutation lane; its timer and
//! renewals remain live while the backend performs work outside the actor.
mod actor;
mod author;
mod command;
mod external;
mod git;
mod jj;
mod overlay;
mod read_file;
mod root;
pub(crate) mod runtime;
mod vcs;
pub use read_file::{read_slot_file, SlotFileContent};
pub use root::SlotIdentity;
pub(crate) use root::{RootIdentity, RootMatch};
pub use runtime::redact as redact_credentials;
pub use vcs::{slot_sccache, VcsBackend};
#[cfg(test)]
mod tests;

use crate::now_ms;
use crate::{
    config::{RepoPoolConfig, SccacheMode},
    store::StateStore,
};
use cant_protocol::pool::*;
pub use command::{Acquire, Claimant, Fence, WorkspacePoolManager, WriterStatus};

/// If `name` is an isolated Hub-synced base ref (`cant/bases/<40-or-64-lowercase-hex-oid>`),
/// return the commit OID suffix.
pub(crate) fn cant_base_oid(name: &str) -> Option<&str> {
    let oid = name.strip_prefix("cant/bases/")?;
    if matches!(oid.len(), 40 | 64)
        && oid
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        Some(oid)
    } else {
        None
    }
}
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};

type Result<T> = std::result::Result<T, PoolError>;

/// Pool error code paired with an optional safe, relative-path diagnostic
/// message surfaced to CLI and REPL callers without breaking wire `PoolError`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolFailure {
    pub code: PoolError,
    pub detail: Option<String>,
}

impl PoolFailure {
    pub const fn new(code: PoolError) -> Self {
        Self { code, detail: None }
    }

    pub fn with_detail(code: PoolError, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: Some(detail.into()),
        }
    }

    pub fn unsafe_path(path: &Path, reason: impl std::fmt::Display) -> Self {
        let display = path.display();
        Self::with_detail(
            PoolError::Unsafe,
            if path.as_os_str().is_empty() {
                reason.to_string()
            } else {
                format!("{reason} at '{display}'")
            },
        )
    }

    pub fn message(&self) -> String {
        match &self.detail {
            Some(detail) if !detail.is_empty() => format!("{}: {detail}", self.code),
            _ => self.code.to_string(),
        }
    }
}

impl From<PoolError> for PoolFailure {
    fn from(code: PoolError) -> Self {
        Self::new(code)
    }
}

impl PartialEq<PoolError> for PoolFailure {
    fn eq(&self, other: &PoolError) -> bool {
        self.code == *other
    }
}

impl std::fmt::Display for PoolFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message())
    }
}

impl std::error::Error for PoolFailure {}

type ExternalClaims = Arc<std::sync::Mutex<std::collections::BTreeSet<PathBuf>>>;

#[derive(Clone)]
pub struct Repository {
    pub id: RepoId,
    pub repo_key: Option<cant_protocol::daemon::RepoKey>,
    pub root_commit: Option<Revision>,
    pub source: PathBuf,
    pub vcs: Vcs,
    pub config: RepoPoolConfig,
    pub sccache: SccacheMode,
    bucket: PathBuf,
    limit: u32,
    active_external: ExternalClaims,
}

/// Persisted before a hook can transfer or remove a worktree. An interrupted
/// return requires operator reconciliation, never an automatic replay.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum ExternalReturn {
    Release,
    Discard,
    Compensate,
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CheckoutHead {
    /// An external path is claimed but Git has not yet verified HEAD.
    Unknown,
    #[default]
    Detached,
    Branch {
        name: String,
    },
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Anchor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    returning: Option<ExternalReturn>,
    #[serde(default)]
    pub head_mode: CheckoutHead,
    pub identity: SlotIdentity,
    pub base_ref: String,
    pub base_rev: Revision,
    pub expected_head: Revision,
    pub cursor: String,
    #[serde(default)]
    pub bound_session: bool,
    pub last_owner: LeaseOwner,
    pub task: String,
}

/// A successful inspection includes proof of slot identity and lineage. The
/// fingerprint and cursor describe only this slot's working copy, lineage and
/// managed overlay. The target ref is compared separately for land/discard.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Observed {
    /// Current, verified destination bookmark or local branch.
    pub target: Revision,
    pub head: Revision,
    /// Display only: neither field is part of the work or lineage proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_subject: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_label: Option<String>,
    pub ahead: u32,
    pub dirty: Option<DirtyReason>,
    pub fingerprint: String,
    pub cursor: String,
    /// Last fully verified shared operation. Persist on each observation, but
    /// do not fence a slot merely because another workspace advanced the log.
    #[serde(default)]
    pub verified_op: Option<String>,
}

impl Observed {
    /// Directional check (`self` = older observation, `other` = newer observation):
    /// accepts unchanged work as well as monotonic Git reflog cursor upgrades
    /// (2-part -> 3-part) and prefix compaction (`new_len < old_len`).
    fn same_slot_work(&self, other: &Self) -> bool {
        self.head == other.head
            && self.ahead == other.ahead
            && self.dirty == other.dirty
            && self.fingerprint == other.fingerprint
            && git::same_cursor(&self.cursor, &other.cursor)
    }

    /// Directional check (`self` = older observation, `other` = newer observation)
    /// that both the slot's work and destination target remain unchanged.
    fn same_work(&self, other: &Self) -> bool {
        self.target == other.target && self.same_slot_work(other)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlotDiff {
    pub slot_id: SlotId,
    pub base_ref: String,
    pub base_rev: Option<Revision>,
    pub head_rev: Option<Revision>,
    pub stat: String,
    pub diff: String,
    pub truncated: bool,
}

pub(super) fn truncate_utf8_bytes(mut text: String, max_bytes: usize) -> (String, bool) {
    if text.len() <= max_bytes {
        return (text, false);
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    (text, true)
}

/// A read-only fence for discarding a registered checkout whose lineage cannot
/// be proved. Never substitute this for an observation or advance its cursor.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscardReview {
    pub base: Base,
    pub fingerprint: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Base {
    pub name: String,
    pub rev: Revision,
}

pub struct Provisioned {
    pub path: PathBuf,
    pub head_mode: CheckoutHead,
    /// Captured at exclusive directory reservation and checked after registration.
    pub identity: SlotIdentity,
    pub observed: Observed,
    pub overlay_manifest: BTreeMap<PathBuf, String>,
    pub env: BTreeMap<String, String>,
    pub sccache: SccacheStatus,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Operation {
    Acquire,
    Reacquire,
    Release,
    Land,
    Discard,
    Reset,
    Refresh,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Reserved,
    Prepared,
    Publishing,
    Published,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Intent {
    // A reused idle slot still has the previous owner until provisioning finishes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acquiring_channel: Option<String>,
    pub op_id: String,
    pub kind: Operation,
    pub expected_version: SlotVersion,
    pub old_head: Option<Revision>,
    pub target: Option<Revision>,
    pub candidate: Option<Revision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_ref: Option<String>,
    #[serde(default)]
    pub staged_op: Option<String>,
    pub phase: Phase,
}

/// Recorded before replacing an existing managed `Copy` overlay during a
/// confirmed reset and cleared once the finalized digest is durable. Never
/// accepted by non-reset inspection, land, or discard.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingOverlayReplacement {
    pub path: PathBuf,
    pub old_hash: String,
    pub new_hash: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct SlotRecord {
    pub id: SlotId,
    pub repo: RepoId,
    pub index: u32,
    pub path: PathBuf,
    pub version: SlotVersion,
    pub state: SlotState,
    pub anchor: Option<Anchor>,
    pub observed: Option<Observed>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    discard_review: Option<DiscardReview>,
    pub overlay_manifest: BTreeMap<PathBuf, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_overlay: Option<PendingOverlayReplacement>,
    pub pending: Option<Intent>,
    lease_hash: Option<[u8; 32]>,
    #[serde(skip)]
    deadline: Option<tokio::time::Instant>,
    #[serde(skip)]
    busy: bool,
    /// Path to unclaim only once the idle placeholder is durable.
    #[serde(skip)]
    returned_path: Option<PathBuf>,
    observed_at_ms: Option<u64>,
    sccache: SccacheStatus,
}

/// Resolve the underlying Git object directory for a Git repo, colocated `jj` repo, or pure
/// non-colocated Git-backed `jj` repo (`.jj/repo/store/git`).
pub fn resolve_repo_git_dir(repo_path: &Path, vcs: Vcs) -> std::result::Result<PathBuf, PoolError> {
    let canonical_root = repo_path.canonicalize().map_err(|_| PoolError::Unsafe)?;
    match vcs {
        Vcs::Git => git::common(&canonical_root),
        Vcs::Jj => {
            let store = jj::store(&canonical_root)?;
            jj::git_dir(&store)
        }
    }
}

/// Compute sorted, deduplicated root commit OIDs for `git_dir` via
/// `git --git-dir=<git_dir> -c core.hooksPath=/dev/null rev-list --max-parents=0 ...`.
/// Falls back to `--branches --remotes` and `--all` when `HEAD` is unborn (e.g. non-colocated `jj`).
pub async fn root_commit_oids(git_dir: &Path) -> std::result::Result<Vec<Revision>, PoolError> {
    async fn query(git_dir: &Path, rev_args: &[&str]) -> Option<Vec<Revision>> {
        let out = tokio::process::Command::new("git")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .arg("--git-dir")
            .arg(git_dir)
            .arg("-c")
            .arg("core.hooksPath=/dev/null")
            .args(["rev-list", "--max-parents=0"])
            .args(rev_args)
            .output()
            .await
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let mut roots: Vec<Revision> = String::from_utf8(out.stdout)
            .ok()?
            .lines()
            .map(str::trim)
            .filter(|s| matches!(s.len(), 40 | 64) && s.bytes().all(|b| b.is_ascii_hexdigit()))
            .map(|s| Revision(s.to_owned()))
            .collect();
        roots.sort();
        roots.dedup();
        (!roots.is_empty()).then_some(roots)
    }

    if let Some(roots) = query(git_dir, &["HEAD"]).await {
        return Ok(roots);
    }
    if let Some(roots) = query(git_dir, &["--branches", "--remotes"]).await {
        return Ok(roots);
    }
    if let Some(roots) = query(git_dir, &["--all"]).await {
        return Ok(roots);
    }
    Err(PoolError::Unsafe)
}

/// The backend cannot modify the actor's lease, slot identity or version.
/// Checkpoint before moving a ref, then again before post-publish cleanup.
pub struct Journal {
    store: Arc<StateStore>,
    slot: SlotRecord,
    failure_detail: Option<String>,
}

impl Journal {
    pub fn slot(&self) -> &SlotRecord {
        &self.slot
    }

    pub(super) fn set_failure_detail(&mut self, detail: impl Into<String>) {
        self.failure_detail = Some(detail.into());
    }

    pub(super) fn take_failure_detail(&mut self) -> Option<String> {
        self.failure_detail.take()
    }

    pub(super) fn record_failure<T>(
        &mut self,
        result: std::result::Result<T, PoolFailure>,
    ) -> Result<T> {
        result.map_err(|failure| {
            if let Some(detail) = failure.detail {
                self.set_failure_detail(detail);
            }
            failure.code
        })
    }

    pub async fn checkpoint(
        &mut self,
        phase: Phase,
        target: Revision,
        candidate: Option<Revision>,
    ) -> Result<()> {
        let intent = self
            .slot
            .pending
            .as_mut()
            .ok_or(PoolError::RecoveryRequired)?;
        if !matches!(
            (intent.phase, phase),
            (Phase::Reserved, Phase::Prepared)
                | (Phase::Prepared, Phase::Publishing)
                | (Phase::Publishing, Phase::Published)
        ) || intent.target.as_ref().is_some_and(|old| *old != target)
            || intent
                .candidate
                .as_ref()
                .is_some_and(|old| Some(old) != candidate.as_ref())
            || (phase != Phase::Prepared && candidate.is_none())
        {
            return Err(PoolError::Unsafe);
        }
        intent.phase = phase;
        intent.target = Some(target);
        intent.candidate = candidate;
        self.store.pool_cas(&mut self.slot, None).await
    }

    /// Persist reconciled overlay manifest changes during an active operator
    /// reset so a crash across install or final commit cannot leave SQLite
    /// claiming the previous mode while disk holds the reconciled entries.
    pub(super) async fn checkpoint_overlay_manifest(
        &mut self,
        manifest: BTreeMap<PathBuf, String>,
    ) -> Result<()> {
        if !self
            .slot
            .pending
            .as_ref()
            .is_some_and(|i| i.kind == Operation::Reset)
        {
            return Err(PoolError::Unsafe);
        }
        if self.slot.overlay_manifest == manifest && self.slot.pending_overlay.is_none() {
            return Ok(());
        }
        let previous = std::mem::replace(&mut self.slot.overlay_manifest, manifest);
        let prev_pending = self.slot.pending_overlay.take();
        if let Err(err) = self.store.pool_cas(&mut self.slot, None).await {
            self.slot.overlay_manifest = previous;
            self.slot.pending_overlay = prev_pending;
            return Err(err);
        }
        Ok(())
    }

    pub(super) async fn checkpoint_overlay_entry(
        &mut self,
        path: PathBuf,
        hash: String,
    ) -> Result<()> {
        if !self
            .slot
            .pending
            .as_ref()
            .is_some_and(|i| i.kind == Operation::Reset)
        {
            return Err(PoolError::Unsafe);
        }
        if self.slot.overlay_manifest.get(&path) == Some(&hash) {
            return Ok(());
        }
        let previous = self.slot.overlay_manifest.insert(path.clone(), hash);
        if let Err(err) = self.store.pool_cas(&mut self.slot, None).await {
            match previous {
                Some(old) => {
                    self.slot.overlay_manifest.insert(path, old);
                }
                None => {
                    self.slot.overlay_manifest.remove(&path);
                }
            }
            return Err(err);
        }
        Ok(())
    }

    pub(super) async fn begin_overlay_replacement(
        &mut self,
        path: PathBuf,
        old_hash: String,
        new_hash: String,
    ) -> Result<()> {
        if !self
            .slot
            .pending
            .as_ref()
            .is_some_and(|i| i.kind == Operation::Reset)
            || self.slot.overlay_manifest.get(&path) != Some(&old_hash)
            || self.slot.pending_overlay.is_some()
        {
            return Err(PoolError::Unsafe);
        }
        self.slot.pending_overlay = Some(PendingOverlayReplacement {
            path,
            old_hash,
            new_hash,
        });
        if let Err(err) = self.store.pool_cas(&mut self.slot, None).await {
            self.slot.pending_overlay = None;
            return Err(err);
        }
        Ok(())
    }

    pub(super) async fn finish_overlay_replacement(
        &mut self,
        path: PathBuf,
        new_hash: String,
    ) -> Result<()> {
        if !self
            .slot
            .pending
            .as_ref()
            .is_some_and(|i| i.kind == Operation::Reset)
            || !self
                .slot
                .pending_overlay
                .as_ref()
                .is_some_and(|p| p.path == path && p.new_hash == new_hash)
        {
            return Err(PoolError::Unsafe);
        }
        let prev_pending = self.slot.pending_overlay.take();
        let prev_entry = self.slot.overlay_manifest.insert(path.clone(), new_hash);
        if let Err(err) = self.store.pool_cas(&mut self.slot, None).await {
            self.slot.pending_overlay = prev_pending;
            match prev_entry {
                Some(old) => {
                    self.slot.overlay_manifest.insert(path, old);
                }
                None => {
                    self.slot.overlay_manifest.remove(&path);
                }
            }
            return Err(err);
        }
        Ok(())
    }
}

/// Implementations must verify registration, refuse unknown existing directories,
/// and bound/reap their subprocesses. `Conflict`/`Unsupported` on land mean no
/// publication or working-copy change. Ambiguous outcomes require recovery.
#[async_trait::async_trait]
pub trait PoolBackend: Send + Sync + 'static {
    /// The stable ID is the full shared-store identity, not the checkout alias.
    async fn identify(&self, source: &Path) -> Result<(RepoId, Vcs)>;
    async fn identify_external(&self, source: &Path) -> Result<(RepoId, Vcs)> {
        self.identify(source).await
    }
    async fn release_external(&self, _repo: &Repository, _slot: &SlotRecord) -> Result<()> {
        Ok(())
    }
    /// Verify the discard fence and retire the private pin before handoff.
    async fn prepare_discard_external(&self, _repo: &Repository, _slot: &SlotRecord) -> Result<()> {
        Err(PoolError::Unsupported)
    }
    async fn discard_external(&self, _repo: &Repository, _slot: &SlotRecord) -> Result<()> {
        Err(PoolError::Unsupported)
    }
    /// Cheap, read-only registration evidence (no subprocess or WC snapshot).
    /// May run during a sibling's mutation while the writer is still live.
    fn verify_registration(&self, repo: &Repository, slot: &SlotRecord) -> Result<()>;
    /// On a pending land, return a clean candidate only after verifying both
    /// publication and completed cleanup. Never replay an interrupted operation.
    async fn inspect(&self, repo: &Repository, slot: &SlotRecord) -> Result<Observed>;
    /// Opt in to read-only discard review when ordinary lineage verification fails.
    async fn review_discard(
        &self,
        _repo: &Repository,
        _slot: &SlotRecord,
    ) -> Result<DiscardReview> {
        Err(PoolError::Unsupported)
    }
    /// Resolve and pin a literal local ref. No slot creation or other side effects.
    async fn preflight(&self, repo: &Repository, base_ref: Option<&str>) -> Result<Base>;
    /// The actor has already journaled Prepared for the pinned base.
    async fn provision(
        &self,
        repo: &Repository,
        journal: &mut Journal,
        base: &Base,
    ) -> Result<Provisioned>;
    /// Resolve a local ref or bookmark if present, without side effects.
    async fn resolve_ref(&self, repo: &Repository, name: &str) -> Result<Option<Revision>> {
        match self.preflight(repo, Some(name)).await {
            Ok(base) => Ok(Some(base.rev)),
            Err(PoolError::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }
    /// Cleanly advance a verified clean, already-merged (`ahead == 0`) slot to
    /// its current `baseRef` while preserving `target/` build caches.
    async fn reclaim_clean_merged(
        &self,
        _repo: &Repository,
        _slot: &SlotRecord,
        observed: Observed,
    ) -> Result<Observed> {
        Ok(observed)
    }
    async fn land(&self, repo: &Repository, journal: &mut Journal) -> Result<Observed>;
    async fn discard(&self, repo: &Repository, journal: &mut Journal) -> Result<Observed>;
    async fn diff(
        &self,
        repo: &Repository,
        slot: &SlotRecord,
        _max_bytes: usize,
    ) -> Result<SlotDiff> {
        Ok(SlotDiff {
            slot_id: slot.id.clone(),
            base_ref: slot
                .anchor
                .as_ref()
                .map(|a| a.base_ref.clone())
                .or_else(|| repo.config.base_ref.clone())
                .unwrap_or_default(),
            base_rev: slot
                .anchor
                .as_ref()
                .map(|a| a.base_rev.clone())
                .or_else(|| slot.observed.as_ref().map(|o| o.target.clone())),
            head_rev: slot.observed.as_ref().map(|o| o.head.clone()),
            stat: String::new(),
            diff: String::new(),
            truncated: false,
        })
    }
    async fn remove_slot(&self, _repo: &Repository, _slot: &SlotRecord) -> Result<()> {
        Ok(())
    }
}
