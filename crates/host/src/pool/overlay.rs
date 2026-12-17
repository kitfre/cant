//! Managed files are an exception to the exact disk inventory, not a blanket
//! exemption for ignored paths. All copy, rename and removal use held dirfds.
use super::{vcs::*, *};
use crate::config::{OverlayEntry, OverlayMode};
use gix_ignore::Search;
use rustix::fs::{self as at, AtFlags, Mode, OFlags, RenameFlags};
use sha1::{Digest, Sha1};
use std::{
    collections::BTreeSet,
    fs::File,
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::Component,
};

fn open(dir: &File, name: &Path, flags: OFlags) -> Result<File> {
    ensure(
        name.components().count() == 1
            && matches!(name.components().next(), Some(Component::Normal(_))),
    )?;
    Ok(safe(at::openat(
        dir,
        name,
        flags | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::RUSR | Mode::WUSR,
    ))?
    .into())
}
fn root(path: &Path) -> Result<File> {
    ensure(path.is_absolute())?;
    descend(
        &safe(File::open("/"))?,
        safe(path.strip_prefix("/"))?,
        false,
    )
}
fn descend(dir: &File, path: &Path, create: bool) -> Result<File> {
    let mut dir = safe(dir.try_clone())?;
    for component in path.components() {
        let Component::Normal(n) = component else {
            return Err(PoolError::Unsafe);
        };
        if create {
            match at::mkdirat(&dir, n, Mode::RWXU) {
                Ok(()) | Err(rustix::io::Errno::EXIST) => (),
                Err(_) => return Err(PoolError::Unsafe),
            }
        }
        dir = open(&dir, Path::new(n), OFlags::DIRECTORY | OFlags::RDONLY)?;
    }
    Ok(dir)
}
fn names(dir: &File) -> Result<Vec<PathBuf>> {
    let mut entries = Vec::new();
    for ent in safe(at::Dir::read_from(dir))? {
        let ent = safe(ent)?;
        let n = safe(ent.file_name().to_str())?;
        if !matches!(n, "." | "..") {
            entries.push(PathBuf::from(n));
        }
    }
    entries.sort();
    Ok(entries)
}
fn link(dir: &File, n: &Path, target: &Path) -> Result<()> {
    ensure(
        safe(at::readlinkat(dir, n, Vec::new()))?.as_bytes()
            == target.as_os_str().as_encoded_bytes(),
    )
}
// Both Git and jj accept an existing empty destination. Claim it ourselves
// and keep the descriptor across checkout so a replacement is never adopted.
pub(super) struct Reservation {
    dir: File,
    pub identity: SlotIdentity,
}
impl Reservation {
    pub fn open_existing(path: &Path) -> Result<Self> {
        canonical(path)?;
        let dir = root(path)?;
        let identity = SlotIdentity::from_metadata(safe(dir.metadata())?)?;
        Ok(Self { dir, identity })
    }

    pub fn existing(slot: &SlotRecord) -> Result<Self> {
        Self::acquire(&slot.path, Some(&anchor(slot)?.identity))
    }

    pub fn pin_cwd(&self, path: &Path, cmd: &mut tokio::process::Command) -> Result<()> {
        self.verify(path)?;
        let dir = safe(self.dir.try_clone())?;
        // SAFETY: the command owns the fd through exec. The child calls only
        // async-signal-safe fchdir, never resolving the slot by name again.
        unsafe {
            cmd.pre_exec(move || rustix::process::fchdir(&dir).map_err(Into::into));
        }
        Ok(())
    }

    // A crash can leave unignored copy bytes next to an intact old overlay.
    // Check the parent itself, not just the manifest or tracked paths.
    pub async fn reject_staging(&self, repo: &Repository) -> Result<()> {
        if repo.config.overlay.is_empty() {
            return Ok(());
        }
        let dir = safe(self.dir.try_clone())?;
        let parents = repo
            .config
            .overlay
            .iter()
            .map(|e| e.path.parent().map(Path::to_owned).ok_or(PoolError::Unsafe))
            .collect::<Result<Paths>>()?;
        blocking(move || {
            for path in parents {
                let parent = descend(&dir, &path, false)?;
                ensure(
                    !names(&parent)?
                        .iter()
                        .any(|n| n.as_os_str().as_encoded_bytes().starts_with(b".cant-")),
                )?;
            }
            Ok(())
        })
        .await
    }

    pub fn acquire(path: &Path, expected: Option<&SlotIdentity>) -> Result<Self> {
        let dir = if expected.is_none() {
            let parent = root(path.parent().ok_or(PoolError::Unsafe)?)?;
            let name = Path::new(path.file_name().ok_or(PoolError::Unsafe)?);
            safe(at::mkdirat(&parent, name, Mode::RWXU))?;
            open(&parent, name, OFlags::DIRECTORY | OFlags::RDONLY)?
        } else {
            root(path)?
        };
        let identity = SlotIdentity::from_metadata(safe(dir.metadata())?)?;
        ensure(expected.is_none_or(|e| *e == identity))?;
        let held = Self { dir, identity };
        held.verify(path)?;
        Ok(held)
    }
    pub fn verify(&self, path: &Path) -> Result<()> {
        ensure(self.identity == SlotIdentity::from_metadata(safe(root(path)?.metadata())?)?)
    }
}

pub(super) fn siblings(repo: &Repository, create: bool) -> Result<()> {
    let fresh = create && absent(&repo.bucket);
    if fresh {
        let parent = root(repo.bucket.parent().ok_or(PoolError::Unsafe)?)?;
        safe(at::mkdirat(
            &parent,
            repo.bucket.file_name().ok_or(PoolError::Unsafe)?,
            Mode::RWXU,
        ))?;
    }
    let bucket = root(&repo.bucket)?;
    let m = safe(bucket.metadata())?;
    ensure(m.uid() == unsafe { libc::geteuid() } && m.mode() & 0o777 == 0o700)?;
    for (n, target) in &repo.config.siblings {
        ensure(
            crate::config::valid_base_ref(n)
                && !n.contains('/')
                && !n.starts_with("slot-")
                && target.parent() == repo.source.parent()
                && target != &repo.source,
        )?;
        canonical(target)?;
        if fresh {
            safe(at::symlinkat(target, &bucket, n.as_str()))?;
        }
        link(&bucket, Path::new(n), target)?;
    }
    for name in names(&bucket)? {
        if !repo.config.siblings.contains_key(string(&name)?) {
            ensure(
                string(&name)?
                    .strip_prefix("slot-")
                    .is_some_and(|s| s.parse::<u32>().is_ok())
                    && repo
                        .bucket
                        .join(&name)
                        .symlink_metadata()
                        .is_ok_and(|m| m.is_dir()),
            )?;
        }
    }
    Ok(())
}

fn valid(path: &Path) -> Result<()> {
    ensure(
        string(path)?.split('/').all(|n| {
            !matches!(n, "" | "." | ".." | ".git" | ".jj" | ".gitmodules") && !n.contains('\\')
        }) && !path.starts_with("target"),
    )
}
type Paths = BTreeSet<PathBuf>;
pub(super) fn overlaps(entries: &[OverlayEntry], path: &Path) -> bool {
    entries
        .iter()
        .any(|e| path.starts_with(&e.path) || e.path.starts_with(path))
}

type Blobs = BTreeMap<PathBuf, (Revision, bool)>;
struct Tree {
    rules: Vec<(PathBuf, Search)>,
    blobs: Blobs,
}
// The jj backend also uses a Git object store. Inspect the *incoming* tree,
// not just the checkout's old ignore rules, before any checkout/publication.
async fn tree(repo: &Repository, rev: &Revision) -> Result<Tree> {
    let git_dir = format!("--git-dir={}", string(&repo.git_dir()?)?);
    let listing = git::git(&repo.source, &[&git_dir, "ls-tree", "-rz", &rev.0]).await?;
    let mut rules = Vec::new();
    let mut blobs = BTreeMap::new();
    for row in listing.split_terminator('\0') {
        let (meta, name) = row.split_once('\t').ok_or(PoolError::Unsafe)?;
        let path = Path::new(name);
        valid(path)?;
        ensure(
            (meta.starts_with("100644 blob ") || meta.starts_with("100755 blob "))
                && !overlaps(&repo.config.overlay, path),
        )?;
        let blob = revision(meta.rsplit(' ').next().ok_or(PoolError::Unsafe)?)?;
        blobs.insert(path.to_owned(), (blob.clone(), meta.starts_with("100755")));
        if path.ends_with(".gitignore") && !repo.config.overlay.is_empty() {
            let text = git::git(&repo.source, &[&git_dir, "cat-file", "blob", &blob.0]).await?;
            let parent = path.parent().ok_or(PoolError::Unsafe)?;
            rules.push((parent.to_owned(), matcher(text.as_bytes())?));
        }
    }
    rules.sort_by_key(|(p, _)| p.components().count());
    Ok(Tree { rules, blobs })
}
// Use the same matcher and options as jj-lib. In particular globset's
// brace alternation would treat some *unignored* secrets as ignored.
fn matcher(bytes: &[u8]) -> Result<Search> {
    let mut set = Search::default();
    safe(set.add_patterns_buffer(
        bytes,
        Path::new(".gitignore"),
        None,
        gix_ignore::search::Ignore {
            support_precious: false,
        },
    ))?;
    Ok(set)
}
fn ignored(rules: &[(PathBuf, Search)], path: &Path, dir: bool) -> bool {
    // A directory excluded at traversal time excludes its whole subtree.
    path.ancestors().any(|item| {
        for (base, set) in rules.iter().rev() {
            let Ok(rel) = item.strip_prefix(base) else {
                continue;
            };
            if rel.as_os_str().is_empty() {
                continue;
            }
            if let Some(m) = set.pattern_matching_relative_path(
                rel.as_os_str().as_encoded_bytes().as_ref(),
                Some(item != path || dir),
                gix_ignore::glob::pattern::Case::Sensitive,
            ) {
                return !m.pattern.is_negative();
            }
        }
        false
    })
}
async fn check_ignore(p: &Path, paths: &Paths) -> Result<()> {
    let items: Vec<_> = paths.iter().map(|v| string(v)).collect::<Result<_>>()?;
    for chunk in items.chunks(64) {
        let mut cmd = vec!["check-ignore", "--no-index", "--"];
        cmd.extend(chunk);
        // Git may quote unusual paths. Ambiguous output is not evidence.
        let out = git::git(p, &cmd).await?;
        ensure(out.lines().eq(chunk.iter().copied()))?;
    }
    Ok(())
}
pub(super) async fn tracked(repo: &Repository, p: &Path, op: Option<&str>) -> Result<Paths> {
    let live;
    let list = match repo.vcs {
        Vcs::Git if repo.config.external_git.is_some() => {
            git::git(p, &["ls-files", "-v", "-z"]).await?
        }
        Vcs::Git => git::git(p, &["ls-files", "-z"]).await?,
        Vcs::Jj => run(
            p,
            Vcs::Jj,
            &[
                "--ignore-working-copy",
                "--at-op",
                match op {
                    Some(o) => o,
                    None => {
                        live = jj::live(p).await?;
                        &live
                    }
                },
                "file",
                "list",
                "-T",
                r#"path ++ "\0""#,
            ],
        )
        .await?
        .success()?,
    };
    let mut paths = Paths::new();
    for entry in list.split_terminator('\0') {
        let (skipped, name) = if repo.config.external_git.is_some() {
            let (flag, name) = entry.split_once(' ').ok_or(PoolError::Unsafe)?;
            ensure(matches!(flag, "S" | "H" | "M"))?;
            (flag == "S", name)
        } else {
            (false, entry)
        };
        let path = Path::new(name);
        valid(path)?;
        ensure(!overlaps(&repo.config.overlay, path))?;
        // Sparse paths must be absent, not exempt from the disk inventory.
        if !skipped {
            paths.insert(path.to_owned());
        }
    }
    Ok(paths)
}

// A bounded snapshot lets us validate all source entries before creating any
// destination. None denotes a directory; even empty directories are managed.
type CopyTree = BTreeMap<PathBuf, Option<Vec<u8>>>;
fn capture(
    dir: &File,
    name: &Path,
    path: &Path,
    private: bool,
    files: &mut CopyTree,
    remaining: &mut Option<u64>,
) -> Result<()> {
    valid(path)?;
    ensure(files.len() < 16384 && path.components().count() < 128)?;
    let child = open(dir, name, OFlags::RDONLY)?;
    let m = safe(child.metadata())?;
    ensure(
        !private
            || (m.uid() == unsafe { libc::geteuid() }
                && m.mode() & 0o7777 == if m.is_dir() { 0o700 } else { 0o600 }),
    )?;
    if m.is_dir() {
        files.insert(path.to_owned(), None);
        for n in names(&child)? {
            capture(&child, &n, &path.join(&n), private, files, remaining)?;
        }
    } else {
        ensure(m.is_file() && m.nlink() == 1)?;
        // Write-through overlays need the no-follow type/ownership walk,
        // not a copy (or a size limit) of the asset bytes.
        let Some(remaining) = remaining else {
            files.insert(path.to_owned(), Some(Vec::new()));
            return Ok(());
        };
        ensure(m.len() <= *remaining)?;
        let mut data = Vec::new();
        safe(child.take(*remaining + 1).read_to_end(&mut data))?;
        *remaining = remaining
            .checked_sub(data.len() as u64)
            .ok_or(PoolError::Unsafe)?;
        files.insert(path.to_owned(), Some(data));
    }
    Ok(())
}
fn copy_tree(root: &File, e: &OverlayEntry, private: bool) -> Result<CopyTree> {
    let (parent, name) = parent(root, &e.path, false)?;
    let mut files = BTreeMap::new();
    let mut remaining = (e.mode == OverlayMode::Copy).then_some(32 << 20);
    capture(&parent, name, &e.path, private, &mut files, &mut remaining)?;
    Ok(files)
}
fn parent<'a>(root: &File, p: &'a Path, create: bool) -> Result<(File, &'a Path)> {
    valid(p)?;
    Ok((
        descend(root, p.parent().ok_or(PoolError::Unsafe)?, create)?,
        Path::new(p.file_name().ok_or(PoolError::Unsafe)?),
    ))
}
fn hash_field(h: &mut blake3::Hasher, data: &[u8]) {
    h.update(&(data.len() as u64).to_le_bytes());
    h.update(data);
}
fn digest(tree: &CopyTree) -> String {
    let mut h = blake3::Hasher::new();
    for (p, bytes) in tree {
        hash_field(&mut h, p.as_os_str().as_encoded_bytes());
        h.update(&[u8::from(bytes.is_some())]);
        if let Some(data) = bytes {
            hash_field(&mut h, data);
        }
    }
    h.finalize().to_hex().to_string()
}
pub(super) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    safe(tokio::task::spawn_blocking(f).await)?
}

pub(super) async fn incoming(repo: &Repository, rev: &Revision, source: bool) -> Result<()> {
    if repo.config.external_git.is_some() {
        ensure(repo.config.overlay.is_empty())?;
        let git_dir = format!("--git-dir={}", string(&repo.git_dir()?)?);
        let modules = git::git(
            &repo.source,
            &[
                &git_dir,
                "ls-tree",
                "-z",
                "--name-only",
                &rev.0,
                "--",
                ".gitmodules",
            ],
        )
        .await?;
        ensure(modules.is_empty())?;
        return Ok(());
    }
    let rules = tree(repo, rev).await?.rules;
    if repo.config.overlay.is_empty() {
        return Ok(());
    }
    if source {
        if repo.vcs == Vcs::Jj {
            check_rules(repo, &repo.source, false).await?;
        }
        tracked(repo, &repo.source, None).await?;
    }
    let mut paths = Paths::new();
    for e in &repo.config.overlay {
        let r = repo.source.clone();
        let entry = e.clone();
        let files = blocking(move || copy_tree(&root(&r)?, &entry, false)).await?;
        for (path, data) in files {
            let directory = data.is_none() && (path != e.path || e.mode == OverlayMode::Copy);
            ensure(ignored(&rules, &path, directory))?;
            paths.insert(path);
        }
    }
    if source {
        match repo.vcs {
            Vcs::Git => check_ignore(&repo.source, &paths).await?,
            Vcs::Jj => {
                let op = jj::live(&repo.source).await?;
                let current = run(
                    &repo.source,
                    Vcs::Jj,
                    &[
                        "--ignore-working-copy",
                        "--at-op",
                        &op,
                        "log",
                        "-G",
                        "-r",
                        "@",
                        "-T",
                        "commit_id",
                    ],
                )
                .await?
                .success()?;
                let rules = tree(repo, &revision(&current)?).await?.rules;
                for path in paths {
                    ensure(ignored(&rules, &path, repo.source.join(&path).is_dir()))?;
                }
            }
        }
    }
    Ok(())
}
// jj snapshots before switching commits. A warm build directory must be
// ignored both on disk and by the tree we're about to materialize.
pub(super) async fn protect_cache(repo: &Repository, p: &Path, rev: &Revision) -> Result<()> {
    let target = Path::new("target");
    if absent(&p.join(target)) {
        return Ok(());
    }
    ensure(safe(p.join(target).symlink_metadata())?.is_dir())?;
    let dir = format!("--git-dir={}", string(&repo.git_dir()?)?);
    let rules = git::git(
        &repo.source,
        &[&dir, "cat-file", "blob", &format!("{}:.gitignore", rev.0)],
    )
    .await?;
    for bytes in [metadata_bytes(&p.join(".gitignore"))?, rules.into_bytes()] {
        ensure(ignored(&[(PathBuf::new(), matcher(&bytes)?)], target, true))?;
    }
    Ok(())
}

// jj util snapshot can write new files into the shared object store. Check
// effective on-disk rules *before* snapshotting, not only the revision's
// rules: a local edit to .gitignore must not accidentally commit a secret.
pub(super) async fn check_rules(repo: &Repository, p: &Path, slot: bool) -> Result<()> {
    if repo.config.overlay.is_empty() {
        return Ok(());
    }
    let entries = repo.config.overlay.clone();
    let p = p.to_owned();
    blocking(move || {
        for e in entries {
            let mut rules = Vec::new();
            for base in e
                .path
                .ancestors()
                .skip(1)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
            {
                let ignore = p.join(base).join(".gitignore");
                if absent(&ignore) {
                    continue;
                }
                rules.push((base.to_owned(), matcher(&metadata_bytes(&ignore)?)?));
            }
            let directory = (!slot || e.mode == OverlayMode::Copy)
                && safe(p.join(&e.path).symlink_metadata())?.is_dir();
            ensure(ignored(&rules, &e.path, directory))?;
        }
        Ok(())
    })
    .await
}
fn managed(src: &Path, dest: &File, e: &OverlayEntry) -> Result<String> {
    match e.mode {
        OverlayMode::Copy => Ok(digest(&copy_tree(dest, e, true)?)),
        OverlayMode::Symlink => {
            let (d, n) = parent(dest, &e.path, false)?;
            let target = src.join(&e.path);
            link(&d, n, &target)?;
            copy_tree(&root(src)?, e, false)?;
            Ok(format!(
                "link:{}",
                blake3::hash(target.as_os_str().as_encoded_bytes())
            ))
        }
    }
}
fn install_entry(
    src: &Path,
    dest: &File,
    e: &OverlayEntry,
    old: Option<&String>,
) -> Result<String> {
    if let Some(old) = old {
        ensure(managed(src, dest, e)? == *old)?;
    }
    let (dir, name) = parent(dest, &e.path, true)?;
    if e.mode == OverlayMode::Symlink {
        if old.is_none() {
            safe(at::symlinkat(src.join(&e.path), &dir, name))?;
        }
        return managed(src, dest, e);
    }
    let files = copy_tree(&root(src)?, e, false)?;
    let hash = digest(&files);
    if old == Some(&hash) {
        return Ok(hash);
    }
    let temp = PathBuf::from(format!(".cant-{}", uuid::Uuid::new_v4()));
    for (path, data) in &files {
        let relative = safe(path.strip_prefix(&e.path))?;
        let stage = if relative.as_os_str().is_empty() {
            temp.clone()
        } else {
            temp.join(relative)
        };
        let (d, n) = parent(&dir, &stage, false)?;
        if let Some(data) = data {
            safe(open(&d, n, OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL)?.write_all(data))?;
        } else {
            safe(at::mkdirat(&d, n, Mode::RWXU))?;
        }
    }
    if let Some(old) = old {
        let existing = copy_tree(dest, e, true)?;
        ensure(digest(&existing) == *old)?;
        // Only remove the names in the verified manifest, never recursive rm.
        for (path, data) in existing.iter().rev() {
            let (d, n) = parent(dest, path, false)?;
            safe(at::unlinkat(
                &d,
                n,
                if data.is_none() {
                    AtFlags::REMOVEDIR
                } else {
                    AtFlags::empty()
                },
            ))?;
        }
    }
    safe(at::renameat_with(
        &dir,
        &temp,
        &dir,
        name,
        RenameFlags::NOREPLACE,
    ))?;
    ensure(managed(src, dest, e)? == hash)?;
    Ok(hash)
}
pub(super) async fn install(
    repo: &Repository,
    s: &SlotRecord,
    reservation: &Reservation,
) -> Result<BTreeMap<PathBuf, String>> {
    tracked(repo, &s.path, None).await?;
    let entries = repo.config.overlay.clone();
    let src = repo.source.clone();
    reservation.verify(&s.path)?;
    let dest = safe(reservation.dir.try_clone())?;
    let old = s.overlay_manifest.clone();
    blocking(move || {
        entries
            .iter()
            .map(|e| {
                Ok((
                    e.path.clone(),
                    install_entry(&src, &dest, e, old.get(&e.path))?,
                ))
            })
            .collect()
    })
    .await
}

fn walk(
    dir: &File,
    path: &Path,
    entries: &[OverlayEntry],
    mut known: Option<&mut Paths>,
    expected: Option<&Blobs>,
    h: &mut blake3::Hasher,
) -> Result<()> {
    ensure(path.components().count() < 128)?;
    for name in names(dir)? {
        let p = path.join(&name);
        if p == Path::new(".git") || p == Path::new(".jj") || entries.iter().any(|e| e.path == p) {
            continue;
        }
        let mut f = open(dir, &name, OFlags::RDONLY)?;
        let m = safe(f.metadata())?;
        if p == Path::new("target") {
            ensure(m.is_dir())?;
            continue;
        }
        valid(&p)?;
        hash_field(h, p.as_os_str().as_encoded_bytes());
        h.update(&m.mode().to_le_bytes());
        if m.is_dir() {
            walk(&f, &p, entries, known.as_deref_mut(), expected, h)?;
        } else {
            ensure(
                m.is_file()
                    && m.nlink() == 1
                    && known.as_mut().is_none_or(|paths| paths.remove(&p)),
            )?;
            h.update(&m.len().to_le_bytes());
            if let Some(expected) = expected {
                // jj may trust cached stat information. Hash the actual bytes
                // through the same held fd used for the disk fingerprint.
                let (oid, executable) = expected.get(&p).ok_or(PoolError::Unsafe)?;
                ensure(*executable == (m.mode() & 0o111 != 0))?;
                let mut blob = Sha1::new();
                blob.update(format!("blob {}\0", m.len()));
                let mut buf = [0; 16384];
                loop {
                    let n = safe(f.read(&mut buf))?;
                    if n == 0 {
                        break;
                    }
                    blob.update(&buf[..n]);
                    h.update(&buf[..n]);
                }
                ensure(format!("{:x}", blob.finalize()) == oid.0)?;
            } else {
                safe(std::io::copy(&mut f, h))?;
            }
        }
    }
    Ok(())
}
fn parse_porcelain_v2_paths(status: &str) -> Result<Paths> {
    let mut paths = Paths::new();
    let mut items = status.split_terminator('\0');
    while let Some(entry) = items.next() {
        let path = if let Some(rest) = entry.strip_prefix("1 ") {
            rest.splitn(8, ' ').nth(7).ok_or(PoolError::Unsafe)?
        } else if let Some(rest) = entry.strip_prefix("2 ") {
            let dst = rest.splitn(9, ' ').nth(8).ok_or(PoolError::Unsafe)?;
            let orig = items.next().ok_or(PoolError::Unsafe)?;
            paths.insert(PathBuf::from(orig));
            dst
        } else if let Some(rest) = entry.strip_prefix("u ") {
            rest.splitn(10, ' ').nth(9).ok_or(PoolError::Unsafe)?
        } else if let Some(rest) = entry.strip_prefix("? ") {
            rest
        } else {
            return Err(PoolError::Unsafe);
        };
        paths.insert(PathBuf::from(path));
    }
    Ok(paths)
}

fn hash_external_path(dest: &File, path: &Path, h: &mut blake3::Hasher) -> Result<()> {
    ensure(string(path)?.split('/').all(|n| {
        !matches!(n, "" | "." | ".." | ".git" | ".jj" | ".gitmodules") && !n.contains('\\')
    }))?;
    hash_field(h, path.as_os_str().as_encoded_bytes());
    let mut dir = safe(dest.try_clone())?;
    let mut comps = path.components().peekable();
    while let Some(comp) = comps.next() {
        let Component::Normal(name) = comp else {
            return Err(PoolError::Unsafe);
        };
        if comps.peek().is_some() {
            match at::openat(
                &dir,
                name,
                OFlags::DIRECTORY
                    | OFlags::RDONLY
                    | OFlags::CLOEXEC
                    | OFlags::NOFOLLOW
                    | OFlags::NONBLOCK,
                Mode::empty(),
            ) {
                Ok(fd) => dir = fd.into(),
                Err(rustix::io::Errno::NOENT) => {
                    h.update(&[0]);
                    return Ok(());
                }
                Err(_) => return Err(PoolError::Unsafe),
            }
            continue;
        }
        let st = match at::statat(&dir, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(st) => st,
            Err(rustix::io::Errno::NOENT) => {
                h.update(&[0]);
                return Ok(());
            }
            Err(_) => return Err(PoolError::Unsafe),
        };
        match at::FileType::from_raw_mode(st.st_mode) {
            at::FileType::Symlink => {
                h.update(&[1]);
                h.update(&u32::from(st.st_mode).to_le_bytes());
                let target = safe(at::readlinkat(&dir, name, Vec::new()))?;
                hash_field(h, target.as_bytes());
            }
            at::FileType::RegularFile => {
                let mut f = open(&dir, Path::new(name), OFlags::RDONLY)?;
                let m = safe(f.metadata())?;
                ensure(m.is_file())?;
                h.update(&[2]);
                h.update(&m.mode().to_le_bytes());
                h.update(&m.len().to_le_bytes());
                safe(std::io::copy(&mut f, h))?;
            }
            _ => return Err(PoolError::Unsafe),
        }
    }
    Ok(())
}

// External pools forbid overlays/siblings and may wrap large monorepos with
// tracked symlinks. Fingerprint HEAD, the Git status/reflog seed, and the exact
// on-disk state of every dirty or untracked path without walking the full tree.
pub(super) async fn external_inventory(
    repo: &Repository,
    s: &SlotRecord,
    head: &Revision,
    status: &str,
    seed: &str,
) -> Result<String> {
    ensure(
        repo.config.external_git.is_some()
            && repo.config.overlay.is_empty()
            && s.overlay_manifest.is_empty(),
    )?;
    let paths = parse_porcelain_v2_paths(status)?;
    let slot = s.path.clone();
    let mut h = blake3::Hasher::new();
    hash_field(&mut h, head.0.as_bytes());
    hash_field(&mut h, seed.as_bytes());
    blocking(move || {
        let dest = root(&slot)?;
        for path in paths {
            hash_external_path(&dest, &path, &mut h)?;
        }
        Ok(h.finalize().to_hex().to_string())
    })
    .await
}

pub(super) async fn inspect(repo: &Repository, s: &SlotRecord, obs: &mut Observed) -> Result<()> {
    if repo.config.external_git.is_some() {
        obs.fingerprint =
            external_inventory(repo, s, &obs.head, &obs.fingerprint, &obs.fingerprint).await?;
        return Ok(());
    }
    let mode = if obs.dirty.is_none() {
        Inventory::Clean
    } else {
        Inventory::Dirty
    };
    obs.fingerprint = inventory(
        repo,
        s,
        &obs.head,
        obs.verified_op.as_deref(),
        mode,
        &obs.fingerprint,
    )
    .await?;
    Ok(())
}

pub(super) enum Inventory {
    Clean,
    Dirty,
    // New regular files are allowed only before snapshotting a private jj scratch.
    BeforeSnapshot,
}

pub(super) async fn inventory(
    repo: &Repository,
    s: &SlotRecord,
    head: &Revision,
    op: Option<&str>,
    mode: Inventory,
    seed: &str,
) -> Result<String> {
    // Validate HEAD separately from the index (which may contain staged
    // deletions). Never restore a tracked file over a managed destination.
    let head = tree(repo, head).await?;
    let mut known = tracked(repo, &s.path, op).await?;
    let clean = matches!(mode, Inventory::Clean);
    let expected = (repo.vcs == Vcs::Jj && clean).then_some(head.blobs);
    if repo.vcs == Vcs::Git {
        let managed = repo
            .config
            .overlay
            .iter()
            .map(|entry| entry.path.clone())
            .collect();
        check_ignore(&s.path, &managed).await?;
        let others = git::git(
            &s.path,
            &["ls-files", "--others", "--exclude-standard", "-z"],
        )
        .await?;
        known.extend(others.split_terminator('\0').map(PathBuf::from));
    }
    let entries = repo.config.overlay.clone();
    let src = repo.source.clone();
    let slot = s.path.clone();
    let manifest = s.overlay_manifest.clone();
    let mut h = blake3::Hasher::new();
    hash_field(&mut h, seed.as_bytes());
    blocking(move || {
        let dest = root(&slot)?;
        ensure(entries.len() == manifest.len())?;
        for e in &entries {
            let hash = managed(&src, &dest, e)?;
            ensure(manifest.get(&e.path) == Some(&hash))?;
            hash_field(&mut h, hash.as_bytes());
        }
        if let Some(blobs) = &expected {
            ensure(known.iter().eq(blobs.keys()))?;
        }
        walk(
            &dest,
            Path::new(""),
            &entries,
            (!matches!(mode, Inventory::BeforeSnapshot)).then_some(&mut known),
            expected.as_ref(),
            &mut h,
        )?;
        ensure(!clean || known.is_empty())?;
        Ok(h.finalize().to_hex().to_string())
    })
    .await
}
