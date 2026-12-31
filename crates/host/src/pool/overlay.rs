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
fn descend_if_exists(dir: &File, path: &Path) -> Result<Option<File>> {
    let mut dir = safe(dir.try_clone())?;
    for component in path.components() {
        let Component::Normal(n) = component else {
            return Err(PoolError::Unsafe);
        };
        match at::openat(
            &dir,
            n,
            OFlags::DIRECTORY
                | OFlags::RDONLY
                | OFlags::CLOEXEC
                | OFlags::NOFOLLOW
                | OFlags::NONBLOCK,
            Mode::empty(),
        ) {
            Ok(fd) => dir = fd.into(),
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(_) => return Err(PoolError::Unsafe),
        }
    }
    Ok(Some(dir))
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
    pub async fn reject_staging(&self, repo: &Repository, slot: &SlotRecord) -> Result<()> {
        if repo.config.overlay.is_empty() && slot.overlay_manifest.is_empty() {
            return Ok(());
        }
        let dir = safe(self.dir.try_clone())?;
        let mut parents = Paths::new();
        for path in repo
            .config
            .overlay
            .iter()
            .map(|e| e.path.as_path())
            .chain(slot.overlay_manifest.keys().map(PathBuf::as_path))
        {
            valid(path)?;
            parents.insert(path.parent().ok_or(PoolError::Unsafe)?.to_owned());
        }
        blocking(move || {
            for path in parents {
                let Some(parent) = descend_if_exists(&dir, &path)? else {
                    continue;
                };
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

const CACHEDIR_TAG_SIGNATURE: &[u8] = b"Signature: 8a477f597d28d172789f06886806bc55";

fn has_cachedir_tag(dir: &File) -> bool {
    let Ok(mut f) = open(dir, Path::new("CACHEDIR.TAG"), OFlags::RDONLY) else {
        return false;
    };
    let Ok(m) = f.metadata() else {
        return false;
    };
    if !m.is_file() || m.nlink() != 1 || m.uid() != unsafe { libc::geteuid() } {
        return false;
    }
    let mut buf = [0u8; 43];
    f.read_exact(&mut buf).is_ok() && buf == CACHEDIR_TAG_SIGNATURE
}

/// True when `path` is a nested Cargo build directory (`<pkg>/target`) proven by
/// a user-owned regular `CACHEDIR.TAG` file inside `dir`.
fn is_nested_cargo_cache_dir(dir: &File, path: &Path) -> bool {
    path != Path::new("target")
        && path.file_name() == Some(std::ffi::OsStr::new("target"))
        && has_cachedir_tag(dir)
}

/// Warm tool build cache directories identified by path alone (Cargo root `target/`
/// and Blood `.blood/` at any package depth).
pub(super) fn is_warm_cache_dir(path: &Path) -> bool {
    path == Path::new("target") || path.file_name() == Some(std::ffi::OsStr::new(".blood"))
}

/// True when `path` is or lies inside a path-identified warm build cache
/// (root `target/` or any `.blood/`).
pub(super) fn in_warm_cache(path: &Path) -> bool {
    path.starts_with("target") || path.components().any(|c| c.as_os_str() == ".blood")
}

/// True when `path` lies inside any warm build cache in `slot`, including a
/// nested Cargo `<pkg>/target/` directory verified by `CACHEDIR.TAG`.
pub(super) fn in_slot_warm_cache(slot: &Path, path: &Path) -> Result<bool> {
    if in_warm_cache(path) {
        return Ok(true);
    }
    if !path.components().any(|c| c.as_os_str() == "target") {
        return Ok(false);
    }
    let root_dir = root(slot)?;
    let mut cur = PathBuf::new();
    for component in path.components() {
        let Component::Normal(seg) = component else {
            return Err(PoolError::Unsafe);
        };
        cur.push(seg);
        if seg == "target" && cur != Path::new("target") {
            if let Ok(dir) = descend(&root_dir, &cur, false) {
                if has_cachedir_tag(&dir) {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

fn valid_components(path: &Path) -> Result<()> {
    ensure(string(path)?.split('/').all(|n| {
        !matches!(n, "" | "." | ".." | ".git" | ".jj" | ".gitmodules") && !n.contains('\\')
    }))
}

fn valid(path: &Path) -> Result<()> {
    valid_components(path)?;
    ensure(!in_warm_cache(path))
}
pub(super) type Paths = BTreeSet<PathBuf>;
fn overlaps_path(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}
pub(super) fn overlaps(entries: &[OverlayEntry], path: &Path) -> bool {
    entries.iter().any(|e| overlaps_path(&e.path, path))
}

type Blobs = BTreeMap<PathBuf, (Revision, bool)>;
struct Tree {
    rules: Vec<(PathBuf, Search)>,
    blobs: Blobs,
}
// The jj backend also uses a Git object store. Inspect the *incoming* tree,
// not just the checkout's old ignore rules, before any checkout/publication.
async fn tree_for(repo: &Repository, rev: &Revision, entries: &[OverlayEntry]) -> Result<Tree> {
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
                && !overlaps(entries, path),
        )?;
        let blob = revision(meta.rsplit(' ').next().ok_or(PoolError::Unsafe)?)?;
        blobs.insert(path.to_owned(), (blob.clone(), meta.starts_with("100755")));
        if path.ends_with(".gitignore") && !entries.is_empty() {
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
    tracked_for(repo, p, op, &repo.config.overlay).await
}
async fn tracked_for(
    repo: &Repository,
    p: &Path,
    op: Option<&str>,
    entries: &[OverlayEntry],
) -> Result<Paths> {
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
        ensure(!overlaps(entries, path))?;
        // Sparse paths must be absent, not exempt from the disk inventory.
        if !skipped {
            paths.insert(path.to_owned());
        }
    }
    Ok(paths)
}
pub(super) async fn tracked_for_reset(
    repo: &Repository,
    p: &Path,
    op: Option<&str>,
    head: &Revision,
) -> Result<Paths> {
    let mut paths = tracked_for(repo, p, op, &[]).await?;
    paths.extend(tree_for(repo, head, &[]).await?.blobs.into_keys());
    Ok(paths)
}

const COPY_MAX_BYTES: u64 = 256 << 20;
const COPY_BUF_BYTES: usize = 64 << 10;

// A bounded tree inventory (`path -> is_dir`) lets us validate all source
// entries before creating any destination, without buffering file bytes in RAM.
type CopyManifest = BTreeMap<PathBuf, bool>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum TreeAccess {
    /// Source repository tree: regular files/dirs (may carry normal umask permissions).
    Source,
    /// Immutable managed `Copy` overlay in a slot: owned by euid with exact 0700/0600 mode.
    SlotStrict,
    /// Mutable `Seed` overlay in a slot: owned by euid, regular files/dirs with nlink == 1,
    /// allowing build scripts to overwrite with normal permissions (e.g. 0644/0755).
    SlotSeed,
}

fn check_tree_access(m: &std::fs::Metadata, access: TreeAccess) -> Result<()> {
    match access {
        TreeAccess::Source => Ok(()),
        TreeAccess::SlotStrict => ensure(
            m.uid() == unsafe { libc::geteuid() }
                && m.mode() & 0o7777 == if m.is_dir() { 0o700 } else { 0o600 },
        ),
        TreeAccess::SlotSeed => ensure(m.uid() == unsafe { libc::geteuid() }),
    }
}

fn inspect_entry(
    dir: &File,
    name: &Path,
    path: &Path,
    access: TreeAccess,
    entries: &mut CopyManifest,
    remaining: &mut Option<u64>,
) -> Result<()> {
    valid(path)?;
    ensure(entries.len() < 16384 && path.components().count() < 128)?;
    let child = open(dir, name, OFlags::RDONLY)?;
    let m = safe(child.metadata())?;
    check_tree_access(&m, access)?;
    if m.is_dir() {
        entries.insert(path.to_owned(), true);
        for n in names(&child)? {
            inspect_entry(&child, &n, &path.join(&n), access, entries, remaining)?;
        }
    } else {
        ensure(m.is_file() && m.nlink() == 1)?;
        if let Some(rem) = remaining.as_mut() {
            *rem = rem.checked_sub(m.len()).ok_or(PoolError::Unsafe)?;
        }
        entries.insert(path.to_owned(), false);
    }
    Ok(())
}

fn inspect_copy_tree(root: &File, e: &OverlayEntry, access: TreeAccess) -> Result<CopyManifest> {
    let (parent, name) = parent(root, &e.path, false)?;
    let mut entries = BTreeMap::new();
    let mut remaining =
        matches!(e.mode, OverlayMode::Copy | OverlayMode::Seed).then_some(COPY_MAX_BYTES);
    inspect_entry(&parent, name, &e.path, access, &mut entries, &mut remaining)?;
    Ok(entries)
}

fn stream_hash_file(
    file: &mut File,
    expected_len: u64,
    remaining: &mut u64,
    h: &mut blake3::Hasher,
    buf: &mut [u8],
) -> Result<()> {
    ensure(expected_len <= *remaining)?;
    h.update(&expected_len.to_le_bytes());
    let mut read_total: u64 = 0;
    loop {
        let n = safe(file.read(buf))?;
        if n == 0 {
            break;
        }
        read_total = read_total.checked_add(n as u64).ok_or(PoolError::Unsafe)?;
        ensure(read_total <= expected_len)?;
        h.update(&buf[..n]);
    }
    ensure(read_total == expected_len)?;
    *remaining = remaining.checked_sub(read_total).ok_or(PoolError::Unsafe)?;
    Ok(())
}

/// Stream-hash a validated `Copy` or `Seed` tree in deterministic `PathBuf`
/// order using a bounded 64 KiB buffer (byte-for-byte identical BLAKE3 manifest
/// digest without buffering whole files in RAM).
fn hash_copy_tree(
    root: &File,
    e: &OverlayEntry,
    access: TreeAccess,
) -> Result<(CopyManifest, String)> {
    let entries = inspect_copy_tree(root, e, access)?;
    let mut remaining = COPY_MAX_BYTES;
    let mut h = blake3::Hasher::new();
    let mut buf = vec![0u8; COPY_BUF_BYTES];
    for (p, is_dir) in &entries {
        hash_field(&mut h, p.as_os_str().as_encoded_bytes());
        h.update(&[u8::from(!*is_dir)]);
        if !*is_dir {
            let (parent_fd, name) = parent(root, p, false)?;
            let mut file = open(&parent_fd, name, OFlags::RDONLY)?;
            let m = safe(file.metadata())?;
            ensure(m.is_file() && m.nlink() == 1)?;
            check_tree_access(&m, access)?;
            stream_hash_file(&mut file, m.len(), &mut remaining, &mut h, &mut buf)?;
        }
    }
    Ok((entries, h.finalize().to_hex().to_string()))
}

fn stat_entry_nofollow(root_fd: &File, rel: &Path) -> Result<Option<at::Stat>> {
    let parent_rel = rel.parent().ok_or(PoolError::Unsafe)?;
    let leaf = Path::new(rel.file_name().ok_or(PoolError::Unsafe)?);
    let Some(parent_fd) = descend_if_exists(root_fd, parent_rel)? else {
        return Ok(None);
    };
    match at::statat(&parent_fd, leaf, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) => Ok(Some(st)),
        Err(rustix::io::Errno::NOENT) => Ok(None),
        Err(_) => Err(PoolError::Unsafe),
    }
}

fn hash_seed_tree_if_present(
    dest: &File,
    e: &OverlayEntry,
) -> Result<Option<(CopyManifest, String)>> {
    match stat_entry_nofollow(dest, &e.path)? {
        Some(_) => hash_copy_tree(dest, e, TreeAccess::SlotSeed).map(Some),
        None => Ok(None),
    }
}

fn copy_and_hash_file(
    src_file: &mut File,
    dst_file: &mut File,
    expected_len: u64,
    remaining: &mut u64,
    h: &mut blake3::Hasher,
    buf: &mut [u8],
) -> Result<()> {
    #[cfg(target_os = "linux")]
    if at::ioctl_ficlone(&*dst_file, &*src_file).is_ok() {
        let dst_m = safe(dst_file.metadata())?;
        ensure(
            dst_m.is_file()
                && dst_m.nlink() == 1
                && dst_m.uid() == unsafe { libc::geteuid() }
                && dst_m.mode() & 0o7777 == 0o600,
        )?;
        safe(std::io::Seek::rewind(dst_file))?;
        return stream_hash_file(dst_file, dst_m.len(), remaining, h, buf);
    }

    safe(dst_file.set_len(0))?;
    ensure(expected_len <= *remaining)?;
    h.update(&expected_len.to_le_bytes());
    let mut copied: u64 = 0;
    loop {
        let n = safe(src_file.read(buf))?;
        if n == 0 {
            break;
        }
        copied = copied.checked_add(n as u64).ok_or(PoolError::Unsafe)?;
        ensure(copied <= expected_len)?;
        safe(dst_file.write_all(&buf[..n]))?;
        h.update(&buf[..n]);
    }
    ensure(copied == expected_len)?;
    *remaining = remaining.checked_sub(copied).ok_or(PoolError::Unsafe)?;
    Ok(())
}

fn parent<'a>(root: &File, p: &'a Path, create: bool) -> Result<(File, &'a Path)> {
    valid(p)?;
    Ok((
        descend(root, p.parent().ok_or(PoolError::Unsafe)?, create)?,
        Path::new(p.file_name().ok_or(PoolError::Unsafe)?),
    ))
}

fn parent_in_orphan_cache<'a>(root: &File, p: &'a Path) -> Result<(File, &'a Path)> {
    valid_components(p)?;
    ensure(
        p.components()
            .any(|c| c.as_os_str() == ".blood" || c.as_os_str() == "target"),
    )?;
    Ok((
        descend(root, p.parent().ok_or(PoolError::Unsafe)?, false)?,
        Path::new(p.file_name().ok_or(PoolError::Unsafe)?),
    ))
}
fn hash_field(h: &mut blake3::Hasher, data: &[u8]) {
    h.update(&(data.len() as u64).to_le_bytes());
    h.update(data);
}
pub(super) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    safe(tokio::task::spawn_blocking(f).await)?
}

pub(super) async fn incoming(repo: &Repository, rev: &Revision, source: bool) -> Result<()> {
    incoming_for(repo, &repo.config.overlay, rev, source).await
}
pub(super) async fn incoming_for(
    repo: &Repository,
    entries: &[OverlayEntry],
    rev: &Revision,
    source: bool,
) -> Result<()> {
    if repo.config.external_git.is_some() {
        ensure(repo.config.overlay.is_empty() && entries.is_empty())?;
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
    let rules = tree_for(repo, rev, entries).await?.rules;
    if entries.is_empty() {
        return Ok(());
    }
    if source {
        if repo.vcs == Vcs::Jj {
            check_rules_for(entries, &repo.source, false).await?;
        }
        tracked_for(repo, &repo.source, None, entries).await?;
    }
    let mut paths = Paths::new();
    for e in entries {
        let r = repo.source.clone();
        let entry = e.clone();
        let files =
            blocking(move || inspect_copy_tree(&root(&r)?, &entry, TreeAccess::Source)).await?;
        for (path, is_dir) in files {
            let directory = is_dir
                && (path != e.path || matches!(e.mode, OverlayMode::Copy | OverlayMode::Seed));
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
                let rules = tree_for(repo, &revision(&current)?, entries).await?.rules;
                for path in paths {
                    ensure(ignored(&rules, &path, repo.source.join(&path).is_dir()))?;
                }
            }
        }
    }
    Ok(())
}
// Only jj revision switches need to fence ignored installs. Confirmed
// reset purges them; never classify node_modules as a preserved warm cache.
fn find_cache_dirs(
    snapshot_root: Option<&File>,
    dir: &File,
    path: &Path,
    tracked_in_rev: Option<&Paths>,
    out: &mut Vec<PathBuf>,
) -> Result<()> {
    ensure(path.components().count() < 128)?;
    for name in names(dir)? {
        let p = path.join(&name);
        if p == Path::new(".git") || p == Path::new(".jj") {
            continue;
        }
        let st = safe(at::statat(dir, &name, AtFlags::SYMLINK_NOFOLLOW))?;
        let ftype = at::FileType::from_raw_mode(st.st_mode);
        if is_warm_cache_dir(&p) {
            ensure(ftype == at::FileType::Directory)?;
            out.push(p);
            continue;
        }
        if ftype == at::FileType::Directory {
            if let Some(root) = snapshot_root {
                if p.ends_with("node_modules") && ignored_directory(root, &p)? {
                    // Ignore rules do not protect files tracked in the next tree.
                    ensure(
                        tracked_in_rev.is_none_or(|tr| !tr.iter().any(|t| overlaps_path(t, &p))),
                    )?;
                    out.push(p);
                    continue;
                }
            }
            let child = open(dir, &name, OFlags::RDONLY | OFlags::DIRECTORY)?;
            if is_nested_cargo_cache_dir(&child, &p)
                && tracked_in_rev.is_none_or(|tr| !tr.iter().any(|t| t.starts_with(&p)))
            {
                out.push(p);
                continue;
            }
            find_cache_dirs(snapshot_root, &child, &p, tracked_in_rev, out)?;
        }
    }
    Ok(())
}

// jj snapshots both before and after switching commits. The incoming tree
// must still ignore any warm caches and currently ignored dependency trees.
pub(super) async fn protect_cache(repo: &Repository, p: &Path, rev: &Revision) -> Result<()> {
    let slot = p.to_owned();
    let initial = blocking(move || {
        let dest = root(&slot)?;
        let mut found = Vec::new();
        find_cache_dirs(Some(&dest), &dest, Path::new(""), None, &mut found)?;
        Ok(found)
    })
    .await?;
    if initial.is_empty() {
        return Ok(());
    }
    let dir = format!("--git-dir={}", string(&repo.git_dir()?)?);
    let needs_tracked = initial.iter().any(|c| {
        c.ends_with("node_modules") || (c != Path::new("target") && c.ends_with("target"))
    });
    let caches = if needs_tracked {
        let listing = git::git(
            &repo.source,
            &[&dir, "ls-tree", "-rz", "--name-only", &rev.0],
        )
        .await?;
        let rev_tracked: Paths = listing.split_terminator('\0').map(PathBuf::from).collect();
        let slot = p.to_owned();
        blocking(move || {
            let dest = root(&slot)?;
            let mut found = Vec::new();
            find_cache_dirs(
                Some(&dest),
                &dest,
                Path::new(""),
                Some(&rev_tracked),
                &mut found,
            )?;
            Ok(found)
        })
        .await?
    } else {
        initial
    };
    if caches.is_empty() {
        return Ok(());
    }
    let mut rev_ignores: BTreeMap<PathBuf, Option<Vec<u8>>> = BTreeMap::new();
    for cache in &caches {
        for base in cache.ancestors().skip(1) {
            if rev_ignores.contains_key(base) {
                continue;
            }
            let spec = if base.as_os_str().is_empty() {
                format!("{}:.gitignore", rev.0)
            } else {
                format!("{}:{}/.gitignore", rev.0, string(base)?)
            };
            let out = run(&repo.source, Vcs::Git, &[&dir, "cat-file", "blob", &spec]).await?;
            let bytes = if out.code == 0 {
                Some(out.out.into_bytes())
            } else {
                None
            };
            rev_ignores.insert(base.to_owned(), bytes);
        }
    }
    let slot = p.to_owned();
    blocking(move || {
        let dest = root(&slot)?;
        for cache in &caches {
            let mut rev_rules = Vec::new();
            let ancestors: Vec<&Path> = cache.ancestors().skip(1).collect();
            for base in ancestors.into_iter().rev() {
                if let Some(Some(bytes)) = rev_ignores.get(base) {
                    rev_rules.push((base.to_owned(), matcher(bytes)?));
                }
            }
            ensure(ignored_directory(&dest, cache)? && ignored(&rev_rules, cache, true))?;
        }
        Ok(())
    })
    .await
}

// jj util snapshot can write new files into the shared object store. Check
// effective on-disk rules *before* snapshotting, not only the revision's
// rules: a local edit to .gitignore must not accidentally commit a secret.
pub(super) async fn check_rules(repo: &Repository, p: &Path, slot: bool) -> Result<()> {
    check_rules_for(&repo.config.overlay, p, slot).await
}
pub(super) async fn check_rules_for(entries: &[OverlayEntry], p: &Path, slot: bool) -> Result<()> {
    if entries.is_empty() {
        return Ok(());
    }
    let entries = entries.to_vec();
    let p = p.to_owned();
    blocking(move || {
        let base_fd = root(&p)?;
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
            let st = match stat_entry_nofollow(&base_fd, &e.path)? {
                Some(st) => st,
                None if slot && e.mode == OverlayMode::Seed => continue,
                None => return Err(PoolError::Unsafe),
            };
            let is_dir = at::FileType::from_raw_mode(st.st_mode) == at::FileType::Directory;
            let directory =
                (!slot || matches!(e.mode, OverlayMode::Copy | OverlayMode::Seed)) && is_dir;
            ensure(ignored(&rules, &e.path, directory))?;
        }
        Ok(())
    })
    .await
}
fn is_link_hash(hash: &str) -> bool {
    hash.starts_with("link:")
}
fn is_seed_hash(hash: &str) -> bool {
    hash.starts_with("seed:")
}
fn seed_hash(content_hash: &str) -> String {
    format!("seed:{content_hash}")
}
fn manifest_matches_mode(mode: OverlayMode, hash: &str) -> bool {
    match mode {
        OverlayMode::Symlink => is_link_hash(hash),
        OverlayMode::Seed => is_seed_hash(hash),
        OverlayMode::Copy => !is_link_hash(hash) && !is_seed_hash(hash),
    }
}
fn link_hash(target: &Path) -> String {
    format!(
        "link:{}",
        blake3::hash(target.as_os_str().as_encoded_bytes())
    )
}
fn managed(src: &Path, dest: &File, e: &OverlayEntry) -> Result<String> {
    match e.mode {
        OverlayMode::Copy => Ok(hash_copy_tree(dest, e, TreeAccess::SlotStrict)?.1),
        OverlayMode::Seed => Err(PoolError::Unsafe),
        OverlayMode::Symlink => {
            let (d, n) = parent(dest, &e.path, false)?;
            let target = src.join(&e.path);
            link(&d, n, &target)?;
            inspect_copy_tree(&root(src)?, e, TreeAccess::Source)?;
            Ok(link_hash(&target))
        }
    }
}

fn cleanup_staged(dir: &File, created: &[(PathBuf, bool)]) {
    for (stage, is_dir) in created.iter().rev() {
        if let Ok((d, n)) = parent(dir, stage, false) {
            let _ = at::unlinkat(
                &d,
                n,
                if *is_dir {
                    AtFlags::REMOVEDIR
                } else {
                    AtFlags::empty()
                },
            );
        }
    }
}

enum ExistingCopy<'a> {
    None,
    StrictHash(&'a str),
    MutableSeed,
}

struct StagedCleanup<'a> {
    dir: &'a File,
    created: Vec<(PathBuf, bool)>,
    armed: bool,
}

impl Drop for StagedCleanup<'_> {
    fn drop(&mut self) {
        if self.armed {
            cleanup_staged(self.dir, &self.created);
        }
    }
}

fn install_copy_tree(
    src: &Path,
    dest: &File,
    e: &OverlayEntry,
    existing_mode: ExistingCopy<'_>,
    expected_hash: &str,
) -> Result<String> {
    let src_root = root(src)?;
    let entries = inspect_copy_tree(&src_root, e, TreeAccess::Source)?;
    let (dir, name) = parent(dest, &e.path, true)?;
    let temp = PathBuf::from(format!(".cant-{}", uuid::Uuid::new_v4()));
    let mut staged_guard = StagedCleanup {
        dir: &dir,
        created: Vec::new(),
        armed: true,
    };
    let staged_hash = {
        let mut remaining = COPY_MAX_BYTES;
        let mut h = blake3::Hasher::new();
        let mut buf = vec![0u8; COPY_BUF_BYTES];
        for (path, is_dir) in &entries {
            hash_field(&mut h, path.as_os_str().as_encoded_bytes());
            h.update(&[u8::from(!*is_dir)]);
            let relative = safe(path.strip_prefix(&e.path))?;
            let stage = if relative.as_os_str().is_empty() {
                temp.clone()
            } else {
                temp.join(relative)
            };
            let (d, n) = parent(&dir, &stage, false)?;
            if *is_dir {
                safe(at::mkdirat(&d, n, Mode::RWXU))?;
                staged_guard.created.push((stage, true));
            } else {
                let (src_parent, src_name) = parent(&src_root, path, false)?;
                let mut src_file = open(&src_parent, src_name, OFlags::RDONLY)?;
                let src_m = safe(src_file.metadata())?;
                ensure(src_m.is_file() && src_m.nlink() == 1)?;
                let mut dst_file = open(&d, n, OFlags::RDWR | OFlags::CREATE | OFlags::EXCL)?;
                staged_guard.created.push((stage, false));
                copy_and_hash_file(
                    &mut src_file,
                    &mut dst_file,
                    src_m.len(),
                    &mut remaining,
                    &mut h,
                    &mut buf,
                )?;
            }
        }
        h.finalize().to_hex().to_string()
    };
    ensure(staged_hash == expected_hash)?;
    match existing_mode {
        ExistingCopy::None => {}
        ExistingCopy::StrictHash(old) => {
            let (existing, existing_hash) = hash_copy_tree(dest, e, TreeAccess::SlotStrict)?;
            ensure(existing_hash == old)?;
            // Only remove the names in the verified manifest, never recursive rm.
            for (path, is_dir) in existing.iter().rev() {
                let (d, n) = parent(dest, path, false)?;
                safe(at::unlinkat(
                    &d,
                    n,
                    if *is_dir {
                        AtFlags::REMOVEDIR
                    } else {
                        AtFlags::empty()
                    },
                ))?;
            }
        }
        ExistingCopy::MutableSeed => {
            if let Some((existing, _)) = hash_seed_tree_if_present(dest, e)? {
                let uid = unsafe { libc::geteuid() };
                for (path, is_dir) in existing.iter().rev() {
                    let (d, n) = parent(dest, path, false)?;
                    if *is_dir {
                        safe(at::unlinkat(&d, n, AtFlags::REMOVEDIR))?;
                    } else {
                        let st = safe(at::statat(&d, n, AtFlags::SYMLINK_NOFOLLOW))?;
                        ensure(
                            at::FileType::from_raw_mode(st.st_mode) == at::FileType::RegularFile
                                && st.st_nlink == 1
                                && st.st_uid == uid,
                        )?;
                        safe(at::unlinkat(&d, n, AtFlags::empty()))?;
                    }
                }
            }
        }
    }
    safe(at::renameat_with(
        &dir,
        &temp,
        &dir,
        name,
        RenameFlags::NOREPLACE,
    ))?;
    staged_guard.armed = false;
    ensure(hash_copy_tree(dest, e, TreeAccess::SlotStrict)?.1 == staged_hash)?;
    Ok(staged_hash)
}
fn install_entry(
    src: &Path,
    dest: &File,
    e: &OverlayEntry,
    old: Option<&String>,
) -> Result<String> {
    if e.mode == OverlayMode::Seed {
        if let Some(old) = old {
            ensure(is_seed_hash(old))?;
        }
        let (_, source_hash) = hash_copy_tree(&root(src)?, e, TreeAccess::Source)?;
        if old.is_some() {
            if let Some((_, disk_hash)) = hash_seed_tree_if_present(dest, e)? {
                if disk_hash == source_hash {
                    return Ok(seed_hash(&source_hash));
                }
            }
        }
        let existing_mode = if old.is_some() {
            ExistingCopy::MutableSeed
        } else {
            ExistingCopy::None
        };
        let installed = install_copy_tree(src, dest, e, existing_mode, &source_hash)?;
        return Ok(seed_hash(&installed));
    }
    if let Some(old) = old {
        ensure(managed(src, dest, e)? == *old)?;
    }
    if e.mode == OverlayMode::Symlink {
        let (dir, name) = parent(dest, &e.path, true)?;
        if old.is_none() {
            safe(at::symlinkat(src.join(&e.path), &dir, name))?;
        }
        return managed(src, dest, e);
    }
    let (_, hash) = hash_copy_tree(&root(src)?, e, TreeAccess::Source)?;
    if old == Some(&hash) {
        return Ok(hash);
    }
    let existing_mode = match old {
        Some(old) => ExistingCopy::StrictHash(old.as_str()),
        None => ExistingCopy::None,
    };
    install_copy_tree(src, dest, e, existing_mode, &hash)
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

/// Install overlays during a confirmed operator reset, journaling each entry
/// through `Journal` so crashes mid-install or before the final Idle commit
/// keep SQLite's manifest aligned with disk without inferring ownership.
pub(super) async fn install_journaled(
    repo: &Repository,
    j: &mut Journal,
    reservation: &Reservation,
) -> Result<BTreeMap<PathBuf, String>> {
    let slot_path = j.slot().path.clone();
    tracked(repo, &slot_path, None).await?;
    reservation.verify(&slot_path)?;
    for e in &repo.config.overlay {
        let old = j.slot().overlay_manifest.get(&e.path).cloned();
        let src = repo.source.clone();
        let entry = e.clone();
        if let Some(old_hash) = old {
            if e.mode == OverlayMode::Symlink {
                let dest = safe(reservation.dir.try_clone())?;
                blocking(move || {
                    ensure(install_entry(&src, &dest, &entry, Some(&old_hash))? == old_hash)
                })
                .await?;
                continue;
            }
            if e.mode == OverlayMode::Seed {
                ensure(is_seed_hash(&old_hash))?;
                let dest = safe(reservation.dir.try_clone())?;
                let src_read = src.clone();
                let entry_read = entry.clone();
                let (disk_hash, new_hash) = blocking(move || {
                    let disk = hash_seed_tree_if_present(&dest, &entry_read)?.map(|(_, h)| h);
                    let (_, source) =
                        hash_copy_tree(&root(&src_read)?, &entry_read, TreeAccess::Source)?;
                    Ok((disk, source))
                })
                .await?;
                let new_manifest = seed_hash(&new_hash);
                if disk_hash.as_deref() == Some(new_hash.as_str()) {
                    if new_manifest != old_hash {
                        j.begin_overlay_replacement(
                            e.path.clone(),
                            old_hash.clone(),
                            new_manifest.clone(),
                        )
                        .await?;
                        j.finish_overlay_replacement(e.path.clone(), new_manifest)
                            .await?;
                    }
                    continue;
                }
                j.begin_overlay_replacement(e.path.clone(), old_hash.clone(), new_manifest.clone())
                    .await?;
                let dest = safe(reservation.dir.try_clone())?;
                let new_for_replace = new_hash.clone();
                blocking(move || {
                    install_copy_tree(
                        &src,
                        &dest,
                        &entry,
                        ExistingCopy::MutableSeed,
                        &new_for_replace,
                    )
                })
                .await?;
                j.finish_overlay_replacement(e.path.clone(), new_manifest)
                    .await?;
                continue;
            }
            // Retained Copy overlay: verify old bytes and stream-hash source first.
            // If source changed, journal old + intended new digests before
            // replacing so crashes on either side of rename recover cleanly.
            let dest = safe(reservation.dir.try_clone())?;
            let src_read = src.clone();
            let entry_read = entry.clone();
            let old_check = old_hash.clone();
            let new_hash = blocking(move || {
                ensure(managed(&src_read, &dest, &entry_read)? == old_check)?;
                let (_, hash) = hash_copy_tree(&root(&src_read)?, &entry_read, TreeAccess::Source)?;
                Ok(hash)
            })
            .await?;
            if new_hash == old_hash {
                continue;
            }
            j.begin_overlay_replacement(e.path.clone(), old_hash.clone(), new_hash.clone())
                .await?;
            let dest = safe(reservation.dir.try_clone())?;
            let old_for_replace = old_hash.clone();
            let new_for_replace = new_hash.clone();
            blocking(move || {
                install_copy_tree(
                    &src,
                    &dest,
                    &entry,
                    ExistingCopy::StrictHash(old_for_replace.as_str()),
                    &new_for_replace,
                )
            })
            .await?;
            j.finish_overlay_replacement(e.path.clone(), new_hash)
                .await?;
            continue;
        }
        // Write-ahead the exact target hash/link-hash before creating the new
        // entry on disk: a crash before creation leaves NOENT (reinstalled on
        // retry), and a crash after creation matches the journaled digest.
        match e.mode {
            OverlayMode::Symlink => {
                let target = repo.source.join(&e.path);
                let expected = link_hash(&target);
                let src_check = src.clone();
                let entry_check = entry.clone();
                blocking(move || {
                    inspect_copy_tree(&root(&src_check)?, &entry_check, TreeAccess::Source)?;
                    Ok(())
                })
                .await?;
                j.checkpoint_overlay_entry(e.path.clone(), expected.clone())
                    .await?;
                let dest = safe(reservation.dir.try_clone())?;
                let installed = blocking(move || install_entry(&src, &dest, &entry, None)).await?;
                ensure(installed == expected)?;
            }
            OverlayMode::Copy => {
                let src_read = src.clone();
                let entry_read = entry.clone();
                let expected = blocking(move || {
                    let (_, hash) =
                        hash_copy_tree(&root(&src_read)?, &entry_read, TreeAccess::Source)?;
                    Ok(hash)
                })
                .await?;
                j.checkpoint_overlay_entry(e.path.clone(), expected.clone())
                    .await?;
                let dest = safe(reservation.dir.try_clone())?;
                blocking(move || {
                    install_copy_tree(&src, &dest, &entry, ExistingCopy::None, &expected)
                })
                .await?;
            }
            OverlayMode::Seed => {
                let src_read = src.clone();
                let entry_read = entry.clone();
                let expected = blocking(move || {
                    let (_, hash) =
                        hash_copy_tree(&root(&src_read)?, &entry_read, TreeAccess::Source)?;
                    Ok(hash)
                })
                .await?;
                j.checkpoint_overlay_entry(e.path.clone(), seed_hash(&expected))
                    .await?;
                let dest = safe(reservation.dir.try_clone())?;
                blocking(move || {
                    install_copy_tree(&src, &dest, &entry, ExistingCopy::None, &expected)
                })
                .await?;
            }
        }
    }
    reservation.verify(&slot_path)?;
    Ok(j.slot().overlay_manifest.clone())
}

// A dependency install isn't a warm cache: validate its entire contents on
// observation and give reset the same, exact unlink plan. Bun may hardlink
// every package file from a shared store. Never read or write those bytes.
struct Worktree<'a> {
    root: &'a File,
    entries: &'a [OverlayEntry],
    tracked: &'a Paths,
}

impl Worktree<'_> {
    fn dependencies(
        &self,
        dir: &File,
        path: &Path,
    ) -> std::result::Result<Option<Removals>, PoolFailure> {
        if !path.ends_with("node_modules")
            || overlaps(self.entries, path)
            || self.tracked.iter().any(|t| overlaps_path(t, path))
            || !ignored_directory(self.root, path)?
        {
            return Ok(None);
        }
        let mut plan = Removals::new();
        collect_dependencies(dir, path, &mut plan)?;
        for (p, entry) in &plan {
            if let StrayRemoval::Symlink(target) = entry {
                check_dependency_link(path, p, target, &plan).map_err(|_| {
                    PoolFailure::unsafe_path(
                        p,
                        "expected a relative link to a dependency in the same node_modules tree",
                    )
                })?;
            }
        }
        Ok(Some(plan))
    }
}

fn directory_ignore(dir: &File, uid: u32) -> Result<Option<Search>> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let file = match at::openat(dir, ".gitignore", flags, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(rustix::io::Errno::NOENT) => return Ok(None),
        Err(_) => return Err(PoolError::Unsafe),
    };
    let m = safe(file.metadata())?;
    ensure(m.is_file() && m.nlink() == 1 && m.uid() == uid)?;
    let mut bytes = Vec::new();
    safe(file.take(4 << 20).read_to_end(&mut bytes))?;
    ensure(bytes.len() < 4 << 20)?;
    Ok(Some(matcher(&bytes)?))
}

#[test]
fn node_modules_ignore_checks_open_file_type_links_and_owner() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = File::open(tmp.path()).unwrap();
    let file = tmp.path().join(".gitignore");
    let uid = unsafe { libc::geteuid() };
    assert!(directory_ignore(&dir, uid).unwrap().is_none());
    std::fs::write(&file, "node_modules/\n").unwrap();
    assert!(directory_ignore(&dir, uid).unwrap().is_some());
    assert!(directory_ignore(&dir, uid ^ 1).is_err());
    let second = tmp.path().join("second");
    std::fs::hard_link(&file, &second).unwrap();
    assert!(directory_ignore(&dir, uid).is_err());
    std::fs::remove_file(&file).unwrap();
    std::os::unix::fs::symlink(&second, &file).unwrap();
    assert!(directory_ignore(&dir, uid).is_err());
    std::fs::remove_file(&file).unwrap();
    std::fs::create_dir(&file).unwrap();
    assert!(directory_ignore(&dir, uid).is_err());
}

// Require a repository ignore rule for the directory itself, not just
// individual ignored files or absence from the index. Use held dirs even
// during reset, when the rest of the tree has not yet been validated.
fn ignored_directory(root: &File, path: &Path) -> Result<bool> {
    let mut rules = Vec::new();
    let uid = unsafe { libc::geteuid() };
    for base in path.ancestors().skip(1) {
        let Some(dir) = descend_if_exists(root, base)? else {
            continue;
        };
        if let Some(rule) = directory_ignore(&dir, uid)? {
            rules.push((base.to_owned(), rule));
        }
    }
    rules.reverse();
    Ok(ignored(&rules, path, true))
}

fn collect_dependencies(
    dir: &File,
    path: &Path,
    plan: &mut Removals,
) -> std::result::Result<(), PoolFailure> {
    let uid = unsafe { libc::geteuid() };
    ensure(path.components().count() < 128 && safe(dir.metadata())?.uid() == uid)?;
    plan.insert(path.to_owned(), StrayRemoval::Directory);
    for name in names(dir)? {
        let p = path.join(&name);
        let st = safe(at::statat(dir, &name, AtFlags::SYMLINK_NOFOLLOW))?;
        if valid(&p).is_err() || st.st_uid != uid {
            return Err(PoolFailure::unsafe_path(
                &p,
                "invalid dependency path or owner",
            ));
        }
        let entry = match at::FileType::from_raw_mode(st.st_mode) {
            at::FileType::Directory => {
                let child = open(dir, &name, OFlags::RDONLY | OFlags::DIRECTORY)?;
                collect_dependencies(&child, &p, plan)?;
                continue;
            }
            at::FileType::RegularFile => StrayRemoval::CacheFile,
            at::FileType::Symlink if st.st_nlink == 1 => {
                let target = safe(at::readlinkat(dir, &name, Vec::new()))?;
                StrayRemoval::Symlink(PathBuf::from(safe(target.to_str())?))
            }
            _ => return Err(PoolFailure::unsafe_path(&p, "invalid dependency type")),
        };
        plan.insert(p, entry);
    }
    Ok(())
}

// Resolve against the no-follow inventory, not canonicalize or lexical
// normalization: even a component immediately followed by '..' must be a
// real directory. This rejects chains, dangling links and escape/re-entry.
fn check_dependency_link(base: &Path, link: &Path, target: &Path, plan: &Removals) -> Result<()> {
    let mut path = link.parent().ok_or(PoolError::Unsafe)?.to_owned();
    ensure(target.is_relative())?;
    // Unlike Path::components, preserve a final slash or '/.': both
    // require the preceding component to be a directory.
    for part in string(target)?.split('/') {
        ensure(matches!(plan.get(&path), Some(StrayRemoval::Directory)))?;
        match part {
            "" | "." => (),
            ".." => ensure(path != base && path.pop())?,
            name => path.push(name),
        }
    }
    ensure(!link.starts_with(&path))?;
    ensure(matches!(
        plan.get(&path),
        Some(StrayRemoval::Directory | StrayRemoval::CacheFile)
    ))
}

fn walk(
    dir: &File,
    path: &Path,
    tree: &Worktree<'_>,
    mut known: Option<&mut Paths>,
    expected: Option<&Blobs>,
    h: &mut blake3::Hasher,
) -> std::result::Result<(), PoolFailure> {
    let entries = tree.entries;
    if path.components().count() >= 128 {
        return Err(PoolFailure::unsafe_path(path, "path nesting exceeds limit"));
    }
    for name in names(dir)? {
        let p = path.join(&name);
        if p == Path::new(".git") || p == Path::new(".jj") || entries.iter().any(|e| e.path == p) {
            continue;
        }
        let st = at::statat(dir, &name, AtFlags::SYMLINK_NOFOLLOW).map_err(|_| {
            PoolFailure::unsafe_path(&p, "cannot inspect entry without following symlinks")
        })?;
        if at::FileType::from_raw_mode(st.st_mode) == at::FileType::Symlink {
            return Err(PoolFailure::unsafe_path(
                &p,
                "symlink outside managed overlays is not allowed",
            ));
        }
        let mut f = open(dir, &name, OFlags::RDONLY)
            .map_err(|_| PoolFailure::unsafe_path(&p, "cannot open workspace entry safely"))?;
        let m = f
            .metadata()
            .map_err(|_| PoolFailure::unsafe_path(&p, "cannot read entry metadata"))?;
        if is_warm_cache_dir(&p) {
            if !m.is_dir() {
                return Err(PoolFailure::unsafe_path(
                    &p,
                    "build cache path must be a directory",
                ));
            }
            if m.uid() != unsafe { libc::geteuid() } {
                return Err(PoolFailure::unsafe_path(
                    &p,
                    "build cache directory is not owned by current user",
                ));
            }
            continue;
        }
        if m.is_dir()
            && is_nested_cargo_cache_dir(&f, &p)
            && !tree.tracked.iter().any(|t| t.starts_with(&p))
            && !entries.iter().any(|e| e.path.starts_with(&p))
        {
            if m.uid() != unsafe { libc::geteuid() } {
                return Err(PoolFailure::unsafe_path(
                    &p,
                    "build cache directory is not owned by current user",
                ));
            }
            continue;
        }
        if valid(&p).is_err() {
            return Err(PoolFailure::unsafe_path(&p, "invalid workspace path"));
        }
        if m.is_dir() && tree.dependencies(&f, &p)?.is_some() {
            continue;
        }
        hash_field(h, p.as_os_str().as_encoded_bytes());
        h.update(&m.mode().to_le_bytes());
        if m.is_dir() {
            walk(&f, &p, tree, known.as_deref_mut(), expected, h)?;
        } else {
            if !m.is_file() {
                return Err(PoolFailure::unsafe_path(
                    &p,
                    "non-regular file is not allowed",
                ));
            }
            if m.nlink() != 1 {
                return Err(PoolFailure::unsafe_path(
                    &p,
                    format!("hardlinked file (nlink={})", m.nlink()),
                ));
            }
            if !known.as_mut().is_none_or(|paths| paths.remove(&p)) {
                return Err(PoolFailure::unsafe_path(
                    &p,
                    "unexpected untracked or ignored file",
                ));
            }
            h.update(&m.len().to_le_bytes());
            if let Some(expected) = expected {
                // jj may trust cached stat information. Hash the actual bytes
                // through the same held fd used for the disk fingerprint.
                let (oid, executable) = expected.get(&p).ok_or_else(|| {
                    PoolFailure::unsafe_path(&p, "file missing from expected commit tree")
                })?;
                if *executable != (m.mode() & 0o111 != 0) {
                    return Err(PoolFailure::unsafe_path(
                        &p,
                        "file executable bit does not match commit tree",
                    ));
                }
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
                if format!("{:x}", blob.finalize()) != oid.0 {
                    return Err(PoolFailure::unsafe_path(
                        &p,
                        "file contents do not match commit tree",
                    ));
                }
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
                #[allow(clippy::useless_conversion, reason = "mode_t is narrower on macOS")]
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
            && s.overlay_manifest.is_empty()
            && s.pending_overlay.is_none(),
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

pub(super) struct ActiveOverlays {
    pub entries: Vec<OverlayEntry>,
    pub manifest: BTreeMap<PathBuf, String>,
}

impl ActiveOverlays {
    pub fn strict(repo: &Repository, s: &SlotRecord) -> Self {
        Self {
            entries: repo.config.overlay.clone(),
            manifest: s.overlay_manifest.clone(),
        }
    }
}

enum StaleRemoval {
    Symlink { path: PathBuf, target: PathBuf },
    CopyTree { entries: BTreeMap<PathBuf, bool> },
    EmptyParentsOnly { path: PathBuf },
}

pub(super) struct ResetPlan {
    pub active: ActiveOverlays,
    removals: Vec<StaleRemoval>,
}

fn capture_removal(
    dir: &File,
    name: &Path,
    path: &Path,
    entries: &mut BTreeMap<PathBuf, bool>,
) -> Result<()> {
    valid(path)?;
    ensure(entries.len() < 16384 && path.components().count() < 128)?;
    let child = open(dir, name, OFlags::RDONLY)?;
    let m = safe(child.metadata())?;
    ensure(m.uid() == unsafe { libc::geteuid() })?;
    if m.is_dir() {
        entries.insert(path.to_owned(), true);
        for n in names(&child)? {
            capture_removal(&child, &n, &path.join(&n), entries)?;
        }
    } else {
        ensure(m.is_file() && m.nlink() == 1)?;
        entries.insert(path.to_owned(), false);
    }
    Ok(())
}

fn prune_empty_parents(dest: &File, path: &Path) -> Result<()> {
    let mut cur = path.parent();
    while let Some(ancestor) = cur {
        if ancestor.as_os_str().is_empty() {
            break;
        }
        valid(ancestor)?;
        let Some(grandparent) =
            descend_if_exists(dest, ancestor.parent().ok_or(PoolError::Unsafe)?)?
        else {
            break;
        };
        let name = Path::new(ancestor.file_name().ok_or(PoolError::Unsafe)?);
        match at::unlinkat(&grandparent, name, AtFlags::REMOVEDIR) {
            Ok(()) => cur = ancestor.parent(),
            Err(
                rustix::io::Errno::NOTEMPTY | rustix::io::Errno::EXIST | rustix::io::Errno::NOENT,
            ) => break,
            Err(_) => return Err(PoolError::Unsafe),
        }
    }
    Ok(())
}

/// Plan overlay reconciliation for a confirmed operator reset without mutating
/// disk. Stale (removed or mode-changed) entries are validated with held dirfds
/// and `O_NOFOLLOW`; retained entries already deleted on disk are dropped from
/// the active set so `install` recreates them cleanly.
pub(super) async fn plan_reset(
    repo: &Repository,
    s: &SlotRecord,
    held: &Reservation,
    protected_tracked: &Paths,
) -> Result<ResetPlan> {
    held.verify(&s.path)?;
    let dest = safe(held.dir.try_clone())?;
    let configured = repo.config.overlay.clone();
    let old_manifest = s.overlay_manifest.clone();
    let pending = s.pending_overlay.clone();
    let src = repo.source.clone();
    let protected = protected_tracked.clone();
    let plan = blocking(move || {
        let resolved_pending = if let Some(p) = &pending {
            valid(&p.path)?;
            let is_seed = is_seed_hash(&p.old_hash) && is_seed_hash(&p.new_hash);
            let is_copy = manifest_matches_mode(OverlayMode::Copy, &p.old_hash)
                && manifest_matches_mode(OverlayMode::Copy, &p.new_hash);
            ensure((is_copy || is_seed) && old_manifest.get(&p.path) == Some(&p.old_hash))?;
            let parent_rel = p.path.parent().ok_or(PoolError::Unsafe)?;
            let leaf = Path::new(p.path.file_name().ok_or(PoolError::Unsafe)?);
            if let Some(parent_fd) = descend_if_exists(&dest, parent_rel)? {
                match at::statat(&parent_fd, leaf, AtFlags::SYMLINK_NOFOLLOW) {
                    Ok(_) if is_seed => {
                        let seed = OverlayEntry {
                            path: p.path.clone(),
                            mode: OverlayMode::Seed,
                        };
                        let (_, disk_hash) = hash_copy_tree(&dest, &seed, TreeAccess::SlotSeed)?;
                        Some((p.path.clone(), seed_hash(&disk_hash)))
                    }
                    Ok(_) => {
                        let copy = OverlayEntry {
                            path: p.path.clone(),
                            mode: OverlayMode::Copy,
                        };
                        let (_, disk_hash) = hash_copy_tree(&dest, &copy, TreeAccess::SlotStrict)?;
                        ensure(disk_hash == p.old_hash || disk_hash == p.new_hash)?;
                        Some((p.path.clone(), disk_hash))
                    }
                    Err(rustix::io::Errno::NOENT) => None,
                    Err(_) => return Err(PoolError::Unsafe),
                }
            } else {
                None
            }
        } else {
            None
        };
        let mut active_entries = Vec::new();
        let mut active_manifest = BTreeMap::new();
        let mut removals = Vec::new();
        for (path, old_hash) in &old_manifest {
            valid(path)?;
            let parent_rel = path.parent().ok_or(PoolError::Unsafe)?;
            let leaf = Path::new(path.file_name().ok_or(PoolError::Unsafe)?);
            let retained = configured
                .iter()
                .find(|e| e.path == *path && manifest_matches_mode(e.mode, old_hash));
            if let Some(entry) = retained {
                let Some(parent_fd) = descend_if_exists(&dest, parent_rel)? else {
                    continue;
                };
                match at::statat(&parent_fd, leaf, AtFlags::SYMLINK_NOFOLLOW) {
                    Ok(_) => {
                        let resolved = resolved_pending
                            .as_ref()
                            .filter(|(p, _)| p == path)
                            .map(|(_, h)| h.clone())
                            .unwrap_or_else(|| old_hash.clone());
                        active_entries.push(entry.clone());
                        active_manifest.insert(path.clone(), resolved);
                    }
                    Err(rustix::io::Errno::NOENT) => (),
                    Err(_) => return Err(PoolError::Unsafe),
                }
                continue;
            }
            ensure(!protected.iter().any(|t| overlaps_path(t, path)))?;
            let Some(parent_fd) = descend_if_exists(&dest, parent_rel)? else {
                continue;
            };
            match at::statat(&parent_fd, leaf, AtFlags::SYMLINK_NOFOLLOW) {
                Err(rustix::io::Errno::NOENT) => {
                    removals.push(StaleRemoval::EmptyParentsOnly { path: path.clone() });
                }
                Err(_) => return Err(PoolError::Unsafe),
                Ok(st) => {
                    if is_link_hash(old_hash) {
                        ensure(at::FileType::from_raw_mode(st.st_mode) == at::FileType::Symlink)?;
                        let target = src.join(path);
                        ensure(link_hash(&target) == *old_hash)?;
                        link(&parent_fd, leaf, &target)?;
                        removals.push(StaleRemoval::Symlink {
                            path: path.clone(),
                            target,
                        });
                    } else {
                        let mut entries = BTreeMap::new();
                        capture_removal(&parent_fd, leaf, path, &mut entries)?;
                        removals.push(StaleRemoval::CopyTree { entries });
                    }
                }
            }
        }
        Ok(ResetPlan {
            active: ActiveOverlays {
                entries: active_entries,
                manifest: active_manifest,
            },
            removals,
        })
    })
    .await?;
    held.verify(&s.path)?;
    Ok(plan)
}

impl ResetPlan {
    pub(super) async fn apply(&self, held: &Reservation, slot_path: &Path) -> Result<()> {
        if self.removals.is_empty() {
            return Ok(());
        }
        held.verify(slot_path)?;
        let dest = safe(held.dir.try_clone())?;
        let removals: Vec<_> = self
            .removals
            .iter()
            .map(|r| match r {
                StaleRemoval::Symlink { path, target } => StaleRemoval::Symlink {
                    path: path.clone(),
                    target: target.clone(),
                },
                StaleRemoval::CopyTree { entries } => StaleRemoval::CopyTree {
                    entries: entries.clone(),
                },
                StaleRemoval::EmptyParentsOnly { path } => {
                    StaleRemoval::EmptyParentsOnly { path: path.clone() }
                }
            })
            .collect();
        blocking(move || {
            let uid = unsafe { libc::geteuid() };
            for removal in removals {
                match removal {
                    StaleRemoval::Symlink { path, target } => {
                        let (parent_fd, leaf) = parent(&dest, &path, false)?;
                        let st = safe(at::statat(&parent_fd, leaf, AtFlags::SYMLINK_NOFOLLOW))?;
                        ensure(at::FileType::from_raw_mode(st.st_mode) == at::FileType::Symlink)?;
                        link(&parent_fd, leaf, &target)?;
                        safe(at::unlinkat(&parent_fd, leaf, AtFlags::empty()))?;
                        prune_empty_parents(&dest, &path)?;
                    }
                    StaleRemoval::CopyTree { entries } => {
                        for (entry_path, is_dir) in entries.iter().rev() {
                            let (d, n) = parent(&dest, entry_path, false)?;
                            if *is_dir {
                                safe(at::unlinkat(&d, n, AtFlags::REMOVEDIR))?;
                            } else {
                                let st = safe(at::statat(&d, n, AtFlags::SYMLINK_NOFOLLOW))?;
                                ensure(
                                    at::FileType::from_raw_mode(st.st_mode)
                                        == at::FileType::RegularFile
                                        && st.st_nlink == 1
                                        && st.st_uid == uid,
                                )?;
                                safe(at::unlinkat(&d, n, AtFlags::empty()))?;
                            }
                        }
                        if let Some(root_path) = entries.keys().next() {
                            prune_empty_parents(&dest, root_path)?;
                        }
                    }
                    StaleRemoval::EmptyParentsOnly { path } => {
                        prune_empty_parents(&dest, &path)?;
                    }
                }
            }
            Ok(())
        })
        .await?;
        held.verify(slot_path)
    }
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
    ensure(s.pending_overlay.is_none())?;
    let active = ActiveOverlays::strict(repo, s);
    inventory_for(repo, &s.path, &active, head, op, mode, seed).await
}

pub(super) async fn blocking_detailed<T: Send + 'static>(
    f: impl FnOnce() -> std::result::Result<T, PoolFailure> + Send + 'static,
) -> std::result::Result<T, PoolFailure> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|_| PoolFailure::new(PoolError::RecoveryRequired))?
}

type Removals = BTreeMap<PathBuf, StrayRemoval>;

enum StrayRemoval {
    Directory,
    File,
    CacheFile,
    Symlink(PathBuf),
}

struct ResetCachePlan {
    preserved: Paths,
    /// Full set of paths tracked in `base_rev` (and in `old` during a stale
    /// `jj` checkout reset). Any directory containing a path in this set is
    /// never classified as an orphan build cache, preventing TOCTOU, nested
    /// `a/target/b/target/`, and stale-checkout deletions.
    never_orphan_tracked: Paths,
}

/// Determine which existing non-root warm caches (`.blood/` at any depth and
/// nested Cargo `<pkg>/target/` verified by `CACHEDIR.TAG`) should be preserved
/// across a reset to `base_rev`: a cache is preserved only if `base_rev` ignores
/// it (and for nested caches, its parent package still has at least one tracked
/// file in `base_rev` and no tracked file inside the cache dir itself). Any
/// other cache (unignored root `.blood/`, untracked `orphan-pkg/.blood/`, or a
/// branch-added package's `.blood/` or `target/` when resetting to a
/// pre-package `base_rev`) is purged cleanly.
async fn plan_reset_warm_caches(
    repo: &Repository,
    slot_path: &Path,
    old_tracked: Option<&Paths>,
    base_rev: &Revision,
) -> Result<ResetCachePlan> {
    let dir = format!("--git-dir={}", string(&repo.git_dir()?)?);
    let listing = git::git(
        &repo.source,
        &[&dir, "ls-tree", "-rz", "--name-only", &base_rev.0],
    )
    .await?;
    let base_tracked: Paths = listing.split_terminator('\0').map(PathBuf::from).collect();
    let mut never_orphan_tracked = base_tracked.clone();
    if let Some(old) = old_tracked {
        never_orphan_tracked.extend(old.iter().cloned());
    }
    let slot = slot_path.to_owned();
    let tracked_for_scan = never_orphan_tracked.clone();
    let cache_dirs: Vec<PathBuf> = blocking(move || {
        let dest = root(&slot)?;
        let mut found = Vec::new();
        find_cache_dirs(
            None,
            &dest,
            Path::new(""),
            Some(&tracked_for_scan),
            &mut found,
        )?;
        found.retain(|p| p != Path::new("target"));
        Ok(found)
    })
    .await?;
    if cache_dirs.is_empty() {
        return Ok(ResetCachePlan {
            preserved: Paths::new(),
            never_orphan_tracked,
        });
    }
    let mut rev_ignores: BTreeMap<PathBuf, Option<Vec<u8>>> = BTreeMap::new();
    for cache in &cache_dirs {
        for base in cache.ancestors().skip(1) {
            if rev_ignores.contains_key(base) {
                continue;
            }
            let spec = if base.as_os_str().is_empty() {
                format!("{}:.gitignore", base_rev.0)
            } else {
                format!("{}:{}/.gitignore", base_rev.0, string(base)?)
            };
            let out = run(&repo.source, Vcs::Git, &[&dir, "cat-file", "blob", &spec]).await?;
            rev_ignores.insert(
                base.to_owned(),
                (out.code == 0).then(|| out.out.into_bytes()),
            );
        }
    }
    blocking(move || {
        let mut preserved = Paths::new();
        for cache in cache_dirs {
            if never_orphan_tracked.iter().any(|t| t.starts_with(&cache)) {
                continue;
            }
            let parent_exists_in_base = cache == Path::new(".blood")
                || cache
                    .parent()
                    .is_some_and(|parent| base_tracked.iter().any(|t| t.starts_with(parent)));
            if !parent_exists_in_base {
                continue;
            }
            let mut rules = Vec::new();
            let ancestors: Vec<&Path> = cache.ancestors().skip(1).collect();
            for base in ancestors.into_iter().rev() {
                if let Some(Some(bytes)) = rev_ignores.get(base) {
                    rules.push((base.to_owned(), matcher(bytes)?));
                }
            }
            if ignored(&rules, &cache, true) {
                preserved.insert(cache);
            }
        }
        Ok(ResetCachePlan {
            preserved,
            never_orphan_tracked,
        })
    })
    .await
}

#[allow(clippy::too_many_arguments)]
fn collect_stray_removals(
    dir: &File,
    path: &Path,
    tree: &Worktree<'_>,
    protected: &Paths,
    caches: &ResetCachePlan,
    uid: u32,
    in_orphan_cache: bool,
    removals: &mut Removals,
) -> std::result::Result<(), PoolFailure> {
    let entries = tree.entries;
    if path.components().count() >= 128 {
        return Err(PoolFailure::unsafe_path(path, "path nesting exceeds limit"));
    }
    for name in names(dir)? {
        let p = path.join(&name);
        if p == Path::new(".git") || p == Path::new(".jj") || entries.iter().any(|e| e.path == p) {
            continue;
        }
        let st = at::statat(dir, &name, AtFlags::SYMLINK_NOFOLLOW).map_err(|_| {
            PoolFailure::unsafe_path(&p, "cannot inspect entry without following symlinks")
        })?;
        let ftype = at::FileType::from_raw_mode(st.st_mode);
        if ftype == at::FileType::Symlink {
            return Err(PoolFailure::unsafe_path(
                &p,
                "symlink outside managed overlays is not allowed",
            ));
        }
        if !in_orphan_cache && is_warm_cache_dir(&p) {
            if ftype != at::FileType::Directory {
                return Err(PoolFailure::unsafe_path(
                    &p,
                    "build cache path must be a directory",
                ));
            }
            if st.st_uid != uid {
                return Err(PoolFailure::unsafe_path(
                    &p,
                    "build cache directory is not owned by current user",
                ));
            }
            if p == Path::new("target") || caches.preserved.contains(&p) {
                continue;
            }
            if !caches
                .never_orphan_tracked
                .iter()
                .any(|t| t.starts_with(&p))
            {
                let child = open(dir, &name, OFlags::RDONLY | OFlags::DIRECTORY)
                    .map_err(|_| PoolFailure::unsafe_path(&p, "cannot open directory safely"))?;
                collect_stray_removals(&child, &p, tree, protected, caches, uid, true, removals)?;
                removals.insert(p, StrayRemoval::Directory);
                continue;
            }
        }
        if !in_orphan_cache
            && ftype == at::FileType::Directory
            && p.file_name() == Some(std::ffi::OsStr::new("target"))
            && !caches
                .never_orphan_tracked
                .iter()
                .any(|t| t.starts_with(&p))
            && !entries.iter().any(|e| e.path.starts_with(&p))
        {
            let child = open(dir, &name, OFlags::RDONLY | OFlags::DIRECTORY)
                .map_err(|_| PoolFailure::unsafe_path(&p, "cannot open directory safely"))?;
            if is_nested_cargo_cache_dir(&child, &p) {
                if st.st_uid != uid {
                    return Err(PoolFailure::unsafe_path(
                        &p,
                        "build cache directory is not owned by current user",
                    ));
                }
                if caches.preserved.contains(&p) {
                    continue;
                }
                collect_stray_removals(&child, &p, tree, protected, caches, uid, true, removals)?;
                removals.insert(p, StrayRemoval::Directory);
                continue;
            }
        }
        if in_orphan_cache {
            if valid_components(&p).is_err() {
                return Err(PoolFailure::unsafe_path(&p, "invalid workspace path"));
            }
        } else if valid(&p).is_err() {
            return Err(PoolFailure::unsafe_path(&p, "invalid workspace path"));
        }
        if st.st_uid != uid {
            return Err(PoolFailure::unsafe_path(
                &p,
                "entry is not owned by current user",
            ));
        }
        match ftype {
            at::FileType::Directory => {
                let child = open(dir, &name, OFlags::RDONLY | OFlags::DIRECTORY)
                    .map_err(|_| PoolFailure::unsafe_path(&p, "cannot open directory safely"))?;
                if !in_orphan_cache {
                    if let Some(deps) = tree.dependencies(&child, &p)? {
                        removals.extend(deps);
                        continue;
                    }
                }
                collect_stray_removals(
                    &child,
                    &p,
                    tree,
                    protected,
                    caches,
                    uid,
                    in_orphan_cache,
                    removals,
                )?;
                let has_protected = !in_orphan_cache
                    && (protected
                        .iter()
                        .any(|t| t.starts_with(&p) && !removals.contains_key(t))
                        || entries.iter().any(|e| e.path.starts_with(&p))
                        || caches.preserved.iter().any(|c| c.starts_with(&p)));
                if !has_protected {
                    removals.insert(p, StrayRemoval::Directory);
                }
            }
            at::FileType::RegularFile => {
                if !in_orphan_cache && st.st_nlink != 1 {
                    return Err(PoolFailure::unsafe_path(
                        &p,
                        format!("hardlinked file (nlink={})", st.st_nlink),
                    ));
                }
                if in_orphan_cache || !protected.contains(&p) {
                    removals.insert(
                        p,
                        if in_orphan_cache {
                            StrayRemoval::CacheFile
                        } else {
                            StrayRemoval::File
                        },
                    );
                }
            }
            _ => {
                return Err(PoolFailure::unsafe_path(
                    &p,
                    "non-regular file type is not allowed",
                ));
            }
        }
    }
    Ok(())
}

/// For an explicit confirmed operator reset, validate the entire slot tree
/// before removing stray untracked/ignored files and empty directories outside
/// `.git`, `.jj`, warm `target/` / `base_rev`-ignored `.blood/` caches, active overlays,
/// and `protected_tracked`. Never follows symlinks or escapes the slot root.
pub(super) async fn purge_stray_for_reset(
    repo: &Repository,
    s: &SlotRecord,
    held: &Reservation,
    active: &ActiveOverlays,
    protected_tracked: &Paths,
    old_tracked: Option<&Paths>,
    base_rev: &Revision,
) -> std::result::Result<(), PoolFailure> {
    held.verify(&s.path)?;
    let caches = plan_reset_warm_caches(repo, &s.path, old_tracked, base_rev).await?;
    let root_fd: File = at::openat(
        &held.dir,
        ".",
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    )
    .map_err(|_| PoolFailure::unsafe_path(Path::new(""), "cannot open slot root"))?
    .into();
    let entries = active.entries.clone();
    let protected = protected_tracked.clone();
    blocking_detailed(move || {
        let uid = unsafe { libc::geteuid() };
        let mut removals = BTreeMap::new();
        let mut tracked = caches.never_orphan_tracked.clone();
        tracked.extend(protected.iter().cloned());
        collect_stray_removals(
            &root_fd,
            Path::new(""),
            &Worktree {
                root: &root_fd,
                entries: &entries,
                tracked: &tracked,
            },
            &protected,
            &caches,
            uid,
            false,
            &mut removals,
        )?;
        for (entry_path, removal) in removals.iter().rev() {
            let resolved = if in_warm_cache(entry_path) {
                parent_in_orphan_cache(&root_fd, entry_path)
            } else {
                parent(&root_fd, entry_path, false)
            };
            let (d, n) = resolved.map_err(|_| {
                PoolFailure::unsafe_path(entry_path, "cannot resolve parent directory safely")
            })?;
            if matches!(removal, StrayRemoval::Directory) {
                match at::unlinkat(&d, n, AtFlags::REMOVEDIR) {
                    Ok(())
                    | Err(
                        rustix::io::Errno::NOTEMPTY
                        | rustix::io::Errno::EXIST
                        | rustix::io::Errno::NOENT,
                    ) => (),
                    Err(_) => {
                        return Err(PoolFailure::unsafe_path(
                            entry_path,
                            "cannot remove stray directory",
                        ));
                    }
                }
            } else {
                let st = at::statat(&d, n, AtFlags::SYMLINK_NOFOLLOW).map_err(|_| {
                    PoolFailure::unsafe_path(entry_path, "cannot re-verify stray file")
                })?;
                let kind = at::FileType::from_raw_mode(st.st_mode);
                let valid_type = match removal {
                    StrayRemoval::Symlink(target) => {
                        kind == at::FileType::Symlink && link(&d, n, target).is_ok()
                    }
                    _ => kind == at::FileType::RegularFile,
                };
                if !valid_type
                    || (!matches!(removal, StrayRemoval::CacheFile) && st.st_nlink != 1)
                    || st.st_uid != uid
                {
                    return Err(PoolFailure::unsafe_path(
                        entry_path,
                        "stray file failed safety re-verification before removal",
                    ));
                }
                at::unlinkat(&d, n, AtFlags::empty()).map_err(|_| {
                    PoolFailure::unsafe_path(entry_path, "cannot unlink stray file")
                })?;
            }
        }
        Ok(())
    })
    .await?;
    held.verify(&s.path)?;
    Ok(())
}

pub(super) async fn inventory_for(
    repo: &Repository,
    slot_path: &Path,
    active: &ActiveOverlays,
    head: &Revision,
    op: Option<&str>,
    mode: Inventory,
    seed: &str,
) -> Result<String> {
    inventory_for_detailed(repo, slot_path, active, head, op, mode, seed)
        .await
        .map_err(|failure| failure.code)
}

pub(super) async fn inventory_for_detailed(
    repo: &Repository,
    slot_path: &Path,
    active: &ActiveOverlays,
    head: &Revision,
    op: Option<&str>,
    mode: Inventory,
    seed: &str,
) -> std::result::Result<String, PoolFailure> {
    // Validate HEAD separately from the index (which may contain staged
    // deletions). Never restore a tracked file over a managed destination.
    let head = tree_for(repo, head, &active.entries).await?;
    let mut known = tracked_for(repo, slot_path, op, &active.entries).await?;
    let mut cache_disallowed = known.clone();
    cache_disallowed.extend(head.blobs.keys().cloned());
    let clean = matches!(mode, Inventory::Clean);
    let expected = (repo.vcs == Vcs::Jj && clean).then_some(head.blobs);
    if repo.vcs == Vcs::Git {
        let slot_for_ignore = slot_path.to_owned();
        let entries_for_ignore = active.entries.clone();
        let managed = blocking(move || {
            let slot_root = root(&slot_for_ignore)?;
            let mut paths = Paths::new();
            for entry in &entries_for_ignore {
                if entry.mode == OverlayMode::Seed
                    && stat_entry_nofollow(&slot_root, &entry.path)?.is_none()
                {
                    continue;
                }
                paths.insert(entry.path.clone());
            }
            Ok(paths)
        })
        .await?;
        check_ignore(slot_path, &managed).await?;
        let others = git::git(
            slot_path,
            &["ls-files", "--others", "--exclude-standard", "-z"],
        )
        .await?;
        known.extend(others.split_terminator('\0').map(PathBuf::from));
        cache_disallowed.extend(known.iter().cloned());
    }
    let entries = active.entries.clone();
    let src = repo.source.clone();
    let slot = slot_path.to_owned();
    let manifest = active.manifest.clone();
    let mut h = blake3::Hasher::new();
    hash_field(&mut h, seed.as_bytes());
    blocking_detailed(move || {
        let dest = root(&slot)?;
        ensure(entries.len() == manifest.len())?;
        for e in &entries {
            match e.mode {
                OverlayMode::Seed => {
                    ensure(manifest.get(&e.path).is_some_and(|h| is_seed_hash(h)))?;
                    let state = match hash_seed_tree_if_present(&dest, e)? {
                        Some((_, disk_hash)) => seed_hash(&disk_hash),
                        None => "seed:absent".to_owned(),
                    };
                    hash_field(&mut h, state.as_bytes());
                }
                OverlayMode::Copy | OverlayMode::Symlink => {
                    let hash = managed(&src, &dest, e)?;
                    ensure(manifest.get(&e.path) == Some(&hash))?;
                    hash_field(&mut h, hash.as_bytes());
                }
            }
        }
        if let Some(blobs) = &expected {
            ensure(known.iter().eq(blobs.keys()))?;
        }
        walk(
            &dest,
            Path::new(""),
            &Worktree {
                root: &dest,
                entries: &entries,
                tracked: &cache_disallowed,
            },
            (!matches!(mode, Inventory::BeforeSnapshot)).then_some(&mut known),
            expected.as_ref(),
            &mut h,
        )?;
        ensure(!clean || known.is_empty())?;
        Ok(h.finalize().to_hex().to_string())
    })
    .await
}
