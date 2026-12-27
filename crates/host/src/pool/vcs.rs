//! Real, local-only pool backend. Never pass repository text back to a shell,
//! a revision parser, or a client as an error message.
use super::*;
use crate::config::valid_base_ref;
use std::{
    env,
    ffi::OsStr,
    fs,
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::{Child, Command},
};

pub struct VcsBackend;

fn executable(path: &OsStr, name: &str) -> Option<PathBuf> {
    env::split_paths(path)
        .filter(|p| p.is_absolute())
        .map(|p| p.join(name))
        .find(|p| {
            p.metadata()
                .is_ok_and(|m| m.is_file() && m.mode() & 0o111 != 0)
                && rustix::fs::access(p, rustix::fs::Access::EXEC_OK).is_ok()
        })
}

/// Call only after resolving a pooled cwd. Layers are in increasing priority;
/// an explicitly empty wrapper disables injection just like any other override.
pub fn slot_sccache(
    mode: SccacheMode,
    layers: &[&BTreeMap<String, String>],
) -> (SccacheStatus, BTreeMap<String, String>) {
    let mut delta = BTreeMap::new();
    if mode == SccacheMode::Off
        || env::var_os("RUSTC_WRAPPER").is_some()
        || layers.iter().any(|l| l.contains_key("RUSTC_WRAPPER"))
    {
        return (SccacheStatus::Off, delta);
    }
    let path = layers
        .iter()
        .rev()
        .find_map(|l| l.get("PATH"))
        .map(Into::into)
        .or_else(|| env::var_os("PATH"));
    let Some(bin) = path
        .and_then(|p| executable(&p, "sccache"))
        .and_then(|p| p.into_os_string().into_string().ok())
    else {
        return (SccacheStatus::Unavailable, delta);
    };
    delta.insert("RUSTC_WRAPPER".into(), bin);
    (SccacheStatus::Active, delta)
}

pub(super) fn ensure(b: bool) -> Result<()> {
    b.then_some(()).ok_or(PoolError::Unsafe)
}
pub(super) fn safe<T, E>(r: std::result::Result<T, E>) -> Result<T> {
    r.map_err(|_| PoolError::Unsafe)
}
pub(super) fn string(p: &Path) -> Result<&str> {
    p.to_str()
        .filter(|s| !s.contains(['\r', '\n']))
        .ok_or(PoolError::Unsafe)
}
pub(super) fn canonical(p: &Path) -> Result<()> {
    ensure(safe(p.canonicalize())?.as_os_str() == p.as_os_str())
}
pub(super) fn absent(p: &Path) -> bool {
    p.symlink_metadata()
        .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
}
pub(super) fn metadata_bytes(p: &Path) -> Result<Vec<u8>> {
    canonical(p)?;
    let f = safe(
        fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(p),
    )?;
    let m = safe(f.metadata())?;
    ensure(m.is_file() && m.nlink() == 1)?;
    let mut buf = Vec::new();
    safe(f.take(4 << 20).read_to_end(&mut buf))?;
    ensure(buf.len() < 4 << 20)?;
    Ok(buf)
}
pub(super) fn metadata(p: &Path) -> Result<String> {
    Ok(safe(String::from_utf8(metadata_bytes(p)?))?
        .trim_end_matches('\n')
        .into())
}
pub(super) fn revision(s: &str) -> Result<Revision> {
    ensure(matches!(s.len(), 40 | 64) && s.bytes().all(|b| b.is_ascii_hexdigit()))?;
    Ok(Revision(s.into()))
}
pub(super) fn head_subject(raw: &str) -> Option<String> {
    let mut subject: String = raw
        .split(|c: char| c.is_control() || c.is_whitespace())
        .filter(|word| !word.is_empty())
        .flat_map(|word| word.chars().chain([' ']))
        .take(120)
        .collect();
    if subject.ends_with(' ') {
        subject.pop();
    }
    (!subject.is_empty()).then_some(subject)
}
pub(super) fn key(store: &Path) -> RepoId {
    RepoId(
        blake3::hash(store.as_os_str().as_encoded_bytes())
            .to_hex()
            .to_string(),
    )
}

// Drain both pipes before wait: until then the leader (possibly a zombie)
// keeps the process group ID from being recycled. Cancellation also reaps.
struct Group(Option<Child>);
impl Group {
    fn terminate(&mut self) -> Option<Child> {
        let child = self.0.take()?;
        let pid = child.id()?;
        // SAFETY: spawned in its own group, not yet waited on.
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
        Some(child)
    }
}
impl Drop for Group {
    fn drop(&mut self) {
        if let Some(mut child) = self.terminate() {
            tokio::spawn(async move {
                let _ = child.wait().await;
            });
        }
    }
}
async fn drain(pipe: impl AsyncRead + Unpin, cap: u64) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    safe(pipe.take(cap + 1).read_to_end(&mut buf).await)?;
    ensure(buf.len() as u64 <= cap)?;
    Ok(buf)
}
pub(super) struct Output {
    pub code: i32,
    pub out: String,
    pub err: String,
}
impl Output {
    pub fn success(self) -> Result<String> {
        ensure(self.code == 0)?;
        Ok(self.out)
    }
}
pub(super) async fn run(cwd: &Path, vcs: Vcs, args: &[&str]) -> Result<Output> {
    run_as(cwd, vcs, args, Some(author::operator(vcs).await)).await
}

impl overlay::Reservation {
    pub(super) async fn run(&self, path: &Path, vcs: Vcs, args: &[&str]) -> Result<String> {
        execute(
            path,
            vcs,
            args,
            Some(author::operator(vcs).await),
            Some(self),
        )
        .await?
        .success()
    }
}

pub(super) async fn run_as(
    cwd: &Path,
    vcs: Vcs,
    args: &[&str],
    author: Option<&author::Author>,
) -> Result<Output> {
    execute(cwd, vcs, args, author, None).await
}

fn build_command(
    cwd: &Path,
    vcs: Vcs,
    args: &[&str],
    author: Option<&author::Author>,
    held: Option<&overlay::Reservation>,
    jj_home: Option<&Path>,
) -> Result<Command> {
    let path = env::var_os("PATH").ok_or(PoolError::Unsupported)?;
    let bin = |name| executable(&path, name).ok_or(PoolError::Unsupported);
    let git = bin("git")?;
    let mut cmd = Command::new(match vcs {
        Vcs::Git => git.clone(),
        Vcs::Jj => bin("jj")?,
    });
    cmd.env_clear()
        .env("PATH", git.parent().ok_or(PoolError::Unsafe)?)
        .envs([
            ("LC_ALL", "C"),
            ("JJ_CONFIG", "/dev/null"),
            ("GIT_CONFIG_NOSYSTEM", "1"),
            ("GIT_CONFIG_GLOBAL", "/dev/null"),
            ("GIT_ATTR_NOSYSTEM", "1"),
            ("GIT_TERMINAL_PROMPT", "0"),
            ("GIT_NO_LAZY_FETCH", "1"),
            ("GIT_NO_REPLACE_OBJECTS", "1"),
            ("GIT_OPTIONAL_LOCKS", "0"),
            ("GIT_PAGER", "cat"),
            ("GIT_ALLOW_PROTOCOL", ""),
        ]);
    if let Some(home) = jj_home {
        // Modern jj (>=0.47) resolves per-repo config under $XDG_CONFIG_HOME/jj/repos/<config-id>
        // and aborts with ENOTDIR when HOME is /dev/null. Give jj an isolated empty 0700 home.
        cmd.env("HOME", home)
            .env("XDG_CONFIG_HOME", home.join("config"));
    } else {
        cmd.env("HOME", "/dev/null");
    }
    if let Some(author) = author {
        cmd.env("JJ_USER", &author.name)
            .env("JJ_EMAIL", &author.email)
            .env("GIT_AUTHOR_NAME", &author.name)
            .env("GIT_COMMITTER_NAME", &author.name)
            .env("GIT_AUTHOR_EMAIL", &author.email)
            .env("GIT_COMMITTER_EMAIL", &author.email);
    }
    let settings = [
        ("core.hooksPath", "/dev/null"),
        ("core.fsmonitor", "false"),
        ("maintenance.auto", "false"),
        ("gc.auto", "0"),
        ("commit.gpgSign", "false"),
        ("merge.autoStash", "false"),
        ("submodule.recurse", "false"),
        ("color.ui", "false"),
        ("core.untrackedCache", "false"),
    ];
    cmd.env("GIT_CONFIG_COUNT", settings.len().to_string());
    for (i, (k, v)) in settings.iter().enumerate() {
        cmd.env(format!("GIT_CONFIG_KEY_{i}"), k)
            .env(format!("GIT_CONFIG_VALUE_{i}"), v);
    }
    if vcs == Vcs::Jj {
        cmd.args([
            "--no-pager",
            "--color=never",
            "--config",
            "signing.behavior='drop'",
        ]);
    }
    if let Some(reservation) = held {
        reservation.pin_cwd(cwd, &mut cmd)?;
    } else {
        cmd.current_dir(cwd);
    }
    cmd.args(args);
    Ok(cmd)
}

async fn execute(
    cwd: &Path,
    vcs: Vcs,
    args: &[&str],
    author: Option<&author::Author>,
    held: Option<&overlay::Reservation>,
) -> Result<Output> {
    let _jj_home = if vcs == Vcs::Jj {
        Some(safe(
            tempfile::Builder::new().prefix("cant-jj-home-").tempdir(),
        )?)
    } else {
        None
    };
    let mut cmd = build_command(
        cwd,
        vcs,
        args,
        author,
        held,
        _jj_home.as_ref().map(|d| d.path()),
    )?;
    bounded(&mut cmd, Duration::from_secs(60), (8 << 20) - 1).await
}

/// Stream a Git command's stdout through `check` in constant memory so large
/// monorepo indexes never exceed the buffered stdout cap.
pub(super) async fn stream_git_stdout(
    cwd: &Path,
    args: &[&str],
    mut check: impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    let mut cmd = build_command(
        cwd,
        Vcs::Git,
        args,
        Some(author::operator(Vcs::Git).await),
        None,
        None,
    )?;
    let mut child = safe(
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .kill_on_drop(true)
            .spawn(),
    )?;
    let mut stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let mut group = Group(Some(child));
    let result = tokio::time::timeout(Duration::from_secs(60), async {
        let scan = async {
            let mut buf = [0u8; 16384];
            loop {
                let n = safe(stdout.read(&mut buf).await)?;
                if n == 0 {
                    return Ok(());
                }
                check(&buf[..n])?;
            }
        };
        let ((), _err) = tokio::try_join!(scan, drain(stderr, (8 << 20) - 1))?;
        let status = safe(group.0.as_mut().unwrap().wait().await)?;
        group.0 = None;
        ensure(status.code() == Some(0))
    })
    .await;
    if let Some(mut child) = group.terminate() {
        safe(child.wait().await)?;
    }
    safe(result)?
}

// process_group(0) sets setpgid(0, 0) in the child before exec.
pub(super) async fn bounded(cmd: &mut Command, timeout: Duration, cap: u64) -> Result<Output> {
    let mut child = safe(
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .kill_on_drop(true)
            .spawn(),
    )?;
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let mut group = Group(Some(child));
    let result = tokio::time::timeout(timeout, async {
        let (out, err) = tokio::try_join!(drain(stdout, cap), drain(stderr, cap))?;
        let status = safe(group.0.as_mut().unwrap().wait().await)?;
        group.0 = None;
        Ok((status.code().ok_or(PoolError::Unsafe)?, out, err))
    })
    .await;
    if let Some(mut child) = group.terminate() {
        safe(child.wait().await)?;
    }
    let (code, out, err) = safe(result)??;
    Ok(Output {
        code,
        out: safe(String::from_utf8(out))?,
        err: String::from_utf8_lossy(&err).into_owned(),
    })
}

pub(super) fn anchor(slot: &SlotRecord) -> Result<&Anchor> {
    slot.anchor.as_ref().ok_or(PoolError::Unsafe)
}
pub(super) fn previous(slot: &SlotRecord) -> Result<&Observed> {
    slot.observed.as_ref().ok_or(PoolError::Unsafe)
}

impl Repository {
    pub(super) fn store(&self) -> Result<PathBuf> {
        let store = match self.vcs {
            Vcs::Git => git::common(&self.source)?,
            Vcs::Jj => jj::store(&self.source)?,
        };
        ensure(key(&store) == self.id)?;
        Ok(store)
    }
    pub(super) fn git_dir(&self) -> Result<PathBuf> {
        let store = self.store()?;
        match self.vcs {
            Vcs::Git => Ok(store),
            Vcs::Jj => jj::git_dir(&store),
        }
    }
    pub(super) async fn validate(&self) -> Result<()> {
        canonical(&self.source)?;
        let dir = self.git_dir()?;
        let external = self.config.external_git.is_some();
        git::validate_for(&dir, external).await?;
        if external && self.source.join(".git") != dir {
            git::validate_worktree(&self.source).await?;
        }
        ensure((self.vcs == Vcs::Jj) == !absent(&self.source.join(".jj")))
    }
    pub(super) async fn target(&self, name: &str) -> Result<Revision> {
        ensure(
            valid_base_ref(name) && !name.starts_with("refs/") && !name.starts_with("remotes/"),
        )?;
        match self.vcs {
            Vcs::Git => git::target(&self.source, name).await,
            Vcs::Jj => jj::target(&self.source, name).await,
        }
    }
    pub(super) fn registration(&self, slot: &SlotRecord) -> Result<()> {
        ensure(slot.repo == self.id)?;
        if let Some(ext) = &self.config.external_git {
            root::verify_external_slot(&ext.allowed_root, &slot.path, &anchor(slot)?.identity)?;
        } else {
            ensure(slot.path == self.bucket.join(format!("slot-{}", slot.index)))?;
            canonical(&slot.path)?;
            if let Some(a) = &slot.anchor {
                ensure(a.identity == SlotIdentity::capture(&slot.path)?)?;
            }
            overlay::siblings(self, false)?;
        }
        match self.vcs {
            Vcs::Git => git::registration(self, slot),
            Vcs::Jj => jj::registration(self, slot),
        }
    }
    pub(super) async fn observe(
        &self,
        slot: &SlotRecord,
        name: &str,
        fresh: Option<&overlay::Reservation>,
    ) -> Result<Observed> {
        self.registration(slot)?;
        if self.config.external_git.is_some() {
            git::validate_worktree(&slot.path).await?;
        }
        let mut obs = match self.vcs {
            Vcs::Git => git::inspect(self, slot, name, fresh.is_some()).await?,
            Vcs::Jj => jj::inspect(self, slot, name, fresh).await?,
        };
        let jj_wc = obs
            .verified_op
            .as_ref()
            .map(|_| Revision(obs.fingerprint.clone()));
        overlay::inspect(self, slot, &mut obs).await?;
        if let (Some(op), Some(wc)) = (&obs.verified_op, &jj_wc) {
            let live_op = jj::verify_slot_live(self, slot, name, op, wc, &obs.target).await?;
            obs.verified_op = Some(live_op);
        }
        self.registration(slot)?;
        Ok(obs)
    }
    pub(super) async fn recheck(&self, slot: &SlotRecord) -> Result<()> {
        self.validate().await?;
        if !self
            .observe(slot, &anchor(slot)?.base_ref, None)
            .await?
            .same_work(previous(slot)?)
        {
            return Err(PoolError::Changed);
        }
        Ok(())
    }
}

impl Journal {
    /// The initial claim may survive a crash before HEAD discovery. Use the
    /// same verified probe on acquire and confirmed reset, before either hook
    /// or built-in cleanup can depend on the checkout mode.
    pub(super) async fn resolve_external_head(&mut self, repo: &Repository) -> Result<()> {
        let a = anchor(&self.slot)?;
        if a.head_mode != CheckoutHead::Unknown {
            return Ok(());
        }
        repo.validate().await?;
        repo.registration(&self.slot)?;
        git::validate_worktree(&self.slot.path).await?;
        let mode = git::head_mode(&self.slot.path).await?;
        ensure(!matches!(&mode, CheckoutHead::Branch { name } if name == &a.base_ref))?;
        repo.registration(&self.slot)?;
        self.slot
            .anchor
            .as_mut()
            .ok_or(PoolError::Unsafe)?
            .head_mode = mode;
        self.store.pool_cas(&mut self.slot, None).await
    }
}

#[async_trait::async_trait]
impl PoolBackend for VcsBackend {
    async fn identify(&self, source: &Path) -> Result<(RepoId, Vcs)> {
        canonical(source)?;
        string(source)?;
        if !absent(&source.join(".jj")) {
            jj::identify(source).await
        } else {
            git::identify(source, false).await
        }
    }
    async fn identify_external(&self, source: &Path) -> Result<(RepoId, Vcs)> {
        canonical(source)?;
        if !absent(&source.join(".jj")) {
            return Err(PoolError::InvalidConfig);
        }
        git::identify(source, true).await
    }
    async fn release_external(&self, repo: &Repository, slot: &SlotRecord) -> Result<()> {
        external::release(repo, slot, false).await
    }
    async fn prepare_discard_external(&self, repo: &Repository, slot: &SlotRecord) -> Result<()> {
        repo.validate().await?;
        repo.registration(slot)?;
        git::validate_worktree(&slot.path).await?;
        if let Some(review) = &slot.discard_review {
            if self.review_discard(repo, slot).await? != *review {
                return Err(PoolError::Changed);
            }
        } else if slot
            .pending
            .as_ref()
            .is_some_and(|i| i.kind == Operation::Discard)
        {
            repo.recheck(slot).await?;
        }
        git::prepare_discard_hook(slot).await?;
        repo.registration(slot)
    }
    async fn discard_external(&self, repo: &Repository, slot: &SlotRecord) -> Result<()> {
        external::release(repo, slot, true).await
    }
    fn verify_registration(&self, repo: &Repository, slot: &SlotRecord) -> Result<()> {
        repo.registration(slot)
    }
    async fn review_discard(&self, repo: &Repository, slot: &SlotRecord) -> Result<DiscardReview> {
        let base = self
            .preflight(repo, repo.config.base_ref.as_deref())
            .await?;
        repo.registration(slot)?;
        if repo.config.external_git.is_some() {
            git::validate_worktree(&slot.path).await?;
        }
        let fingerprint = match repo.vcs {
            Vcs::Git => git::discard_fingerprint(repo, slot).await?,
            Vcs::Jj => jj::discard_fingerprint(repo, slot).await?,
        };
        repo.registration(slot)?;
        Ok(DiscardReview { base, fingerprint })
    }
    async fn preflight(&self, repo: &Repository, base_ref: Option<&str>) -> Result<Base> {
        repo.validate().await?;
        for path in repo.config.siblings.values() {
            self.identify(path).await?;
        }
        let default = ["trunk", "main", "master"];
        for &name in base_ref
            .as_ref()
            .map(std::slice::from_ref)
            .unwrap_or(&default)
        {
            match repo.target(name).await {
                Ok(rev) => {
                    overlay::incoming(repo, &rev, true).await?;
                    return Ok(Base {
                        name: name.into(),
                        rev,
                    });
                }
                Err(PoolError::NotFound) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(PoolError::NotFound)
    }
    async fn provision(
        &self,
        repo: &Repository,
        j: &mut Journal,
        base: &Base,
    ) -> Result<Provisioned> {
        let slot = j.slot().clone();
        repo.validate().await?;
        let reset = slot
            .pending
            .as_ref()
            .is_some_and(|i| matches!(i.kind, Operation::Reset | Operation::Discard));
        let operator_reset = slot
            .pending
            .as_ref()
            .is_some_and(|i| i.kind == Operation::Reset);
        if repo.config.external_git.is_some() {
            repo.registration(&slot)?;
            let held = overlay::Reservation::open_existing(&slot.path)?;
            ensure(held.identity == anchor(&slot)?.identity)?;
            git::validate_worktree(&slot.path).await?;
            ensure(repo.target(&base.name).await? == base.rev)?;
            overlay::incoming(repo, &base.rev, true).await?;
            if reset {
                git::reset(repo, j, base, &held, false).await?;
            }
            let observed = repo.observe(j.slot(), &base.name, Some(&held)).await?;
            held.verify(&slot.path)?;
            let (sccache, env) = slot_sccache(repo.sccache, &[]);
            return Ok(Provisioned {
                identity: held.identity,
                path: slot.path.clone(),
                head_mode: anchor(&slot)?.head_mode.clone(),
                observed,
                overlay_manifest: BTreeMap::new(),
                env,
                sccache,
            });
        }
        ensure(repo.target(&base.name).await? == base.rev)?;
        overlay::incoming(repo, &base.rev, true).await?;
        if reset {
            anchor(&slot)?;
            repo.registration(&slot)?;
        } else if slot.anchor.is_some() {
            repo.recheck(&slot).await?;
        }
        overlay::siblings(repo, true)?;
        ensure(slot.path == repo.bucket.join(format!("slot-{}", slot.index)))?;
        let reservation =
            overlay::Reservation::acquire(&slot.path, slot.anchor.as_ref().map(|a| &a.identity))?;
        match (repo.vcs, reset) {
            (Vcs::Git, true) => git::reset(repo, j, base, &reservation, operator_reset).await?,
            (Vcs::Jj, true) => jj::reset(repo, j, base, &reservation, operator_reset).await?,
            (Vcs::Git, false) => git::provision(repo, j.slot(), base, &reservation).await?,
            (Vcs::Jj, false) => jj::provision(repo, j.slot(), base, &reservation).await?,
        }
        reservation.verify(&slot.path)?;
        repo.registration(j.slot())?;
        let mut prepared = j.slot().clone();
        prepared.overlay_manifest = if operator_reset {
            overlay::install_journaled(repo, j, &reservation).await?
        } else {
            overlay::install(repo, &prepared, &reservation).await?
        };
        reservation.verify(&slot.path)?;
        let observed = repo
            .observe(&prepared, &base.name, Some(&reservation))
            .await?;
        reservation.verify(&slot.path)?;
        let identity = reservation.identity;
        let (sccache, env) = slot_sccache(repo.sccache, &[]);
        Ok(Provisioned {
            identity,
            path: slot.path.clone(),
            head_mode: CheckoutHead::Detached,
            observed,
            overlay_manifest: prepared.overlay_manifest,
            env,
            sccache,
        })
    }
    async fn inspect(&self, repo: &Repository, slot: &SlotRecord) -> Result<Observed> {
        repo.validate().await?;
        repo.observe(slot, &anchor(slot)?.base_ref, None).await
    }
    async fn resolve_ref(&self, repo: &Repository, name: &str) -> Result<Option<Revision>> {
        match repo.target(name).await {
            Ok(rev) => Ok(Some(rev)),
            Err(PoolError::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }
    async fn reclaim_clean_merged(
        &self,
        repo: &Repository,
        slot: &SlotRecord,
        observed: Observed,
    ) -> Result<Observed> {
        match repo.vcs {
            Vcs::Git => git::reclaim_clean_merged(repo, slot, observed).await,
            Vcs::Jj => jj::reclaim_clean_merged(repo, slot, observed).await,
        }
    }
    async fn land(&self, repo: &Repository, j: &mut Journal) -> Result<Observed> {
        match repo.vcs {
            Vcs::Git => git::land(repo, j).await,
            Vcs::Jj => jj::land(repo, j).await,
        }
    }
    async fn discard(&self, repo: &Repository, j: &mut Journal) -> Result<Observed> {
        let slot = j.slot();
        overlay::incoming(repo, &previous(slot)?.target, false).await?;
        repo.recheck(slot).await?;
        match repo.vcs {
            Vcs::Git => git::discard(repo, slot).await,
            Vcs::Jj => jj::discard(repo, slot).await,
        }
    }
    async fn diff(
        &self,
        repo: &Repository,
        slot: &SlotRecord,
        max_bytes: usize,
    ) -> Result<SlotDiff> {
        match repo.vcs {
            Vcs::Git => git::diff(repo, slot, max_bytes).await,
            Vcs::Jj => jj::diff(repo, slot, max_bytes).await,
        }
    }
    async fn remove_slot(&self, repo: &Repository, slot: &SlotRecord) -> Result<()> {
        match repo.vcs {
            Vcs::Git => git::remove_slot(repo, slot).await,
            Vcs::Jj => jj::remove_slot(repo, slot).await,
        }
    }
}
