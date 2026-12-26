//! Per-submission candidates, never mounts. Only the runner reads guest syntax;
//! only the host reads files from the admitted private scope and checkout.
use super::*;
use cant_protocol::runner::{
    is_valid_module_name, ModuleOrigin, ModuleSource, MAX_MODULES, MAX_MODULES_BYTES,
    MAX_MODULE_SOURCE_BYTES,
};
use rustix::fs::{self as at, AtFlags, Mode, OFlags};
use std::{
    collections::HashSet, fs::File, io::Read, os::unix::fs::MetadataExt, path::Component,
    sync::LazyLock,
};

const LIMIT: &str = "Modules omitted: directory or source limits exceeded.";
const UNAVAILABLE: &str = "Modules omitted: cannot read module directory.";
const MAX_ENTRIES: usize = 128;

// Both the filename and recovery guidance belong to the admitted guest, not
// the daemon's primary language (a Janet host can also run PsychoScript).
fn native(language: Language) -> Option<(&'static str, &'static str)> {
    let guest = language.guest()?;
    if language.program_format != guest.language().program_format {
        return None;
    }
    Some(match guest {
        GuestId::Janet => ("janet", "modules/read"),
        GuestId::Monty => ("py", "modules.read"),
        GuestId::PsychoScript => ("js", "cant().modules.read"),
    })
}

pub(crate) fn extension(language: Language) -> Option<&'static str> {
    native(language).map(|(ext, _)| ext)
}

// Even a disabled or unregistered builtin owns its namespace. Don't infer this
// from the visible projection. Guests also check core, mounted and user names.
pub(crate) fn reserved_roots(catalog: &CapabilityCatalog) -> HashSet<String> {
    fn roots(catalog: &CapabilityCatalog) -> impl Iterator<Item = String> {
        catalog
            .list()
            .into_iter()
            .filter_map(|c| c.meta().api_path.first().cloned())
    }
    static BUILTINS: LazyLock<HashSet<String>> = LazyLock::new(|| {
        let all = CapabilityCatalog::new();
        crate::capabilities::register_builtin_capabilities(&all);
        roots(&all)
            .chain(["cant", "inputs", "tools", "modules"].map(String::from))
            .collect()
    });
    let mut reserved = BUILTINS.clone();
    reserved.extend(roots(catalog));
    reserved
}

pub(super) async fn discover(
    meta: &WorkspaceMeta,
    store: &StateStore,
    catalog: &CapabilityCatalog,
    visible: &[CapabilityMeta],
    conflict: &mut Option<String>,
) -> Result<Vec<ModuleSource>, &'static str> {
    let Some((ext, read)) = native(meta.language) else {
        return Ok(vec![]);
    };
    let admitted = |path: [&str; 2]| visible.iter().any(|m| m.api_path == path);
    if !admitted(["files", "read"]) || !admitted(["files", "list"]) {
        return Ok(vec![]);
    }
    let reserved = reserved_roots(catalog);
    let mut drafts = BTreeMap::new();
    if let Some(scope) = meta
        .module_scope()
        .filter(|_| admitted(["modules", "read"]))
    {
        for (name, draft) in store
            .module_scan(scope)
            .await
            .map_err(|_| "Modules omitted: cannot read workspace drafts.")?
        {
            if !reserved.contains(&name) {
                drafts.insert(name, draft.map(|d| d.source));
            }
        }
    }
    let cwd = PathBuf::from(&meta.cwd);
    let repo = tokio::task::spawn_blocking(move || scan(&cwd, ext, &reserved))
        .await
        .map_err(|_| UNAVAILABLE)??;
    let (modules, warning) = merge(repo, drafts, read);
    *conflict = warning;
    Ok(modules)
}

// Preserve even unusable filenames until after collision detection. Neither
// broken syntax nor a failed read may silently choose the other origin.
type Candidates = BTreeMap<String, Option<String>>;

fn merge(
    repo: Candidates,
    mut drafts: Candidates,
    read: &str,
) -> (Vec<ModuleSource>, Option<String>) {
    let mut modules = Vec::new();
    let mut conflicts = Vec::new();
    for (name, source) in repo {
        if drafts.remove(&name).is_some() {
            conflicts.push(name);
        } else if let Some(source) = source {
            modules.push(ModuleSource {
                name,
                source,
                origin: ModuleOrigin::Repo,
            });
        }
    }
    for (name, source) in drafts {
        if let Some(source) = source {
            modules.push(ModuleSource {
                name,
                source,
                origin: ModuleOrigin::Workspace,
            });
        }
    }
    let warning = (!conflicts.is_empty()).then(|| format!(
        "Module conflict: {} in both workspace and repo. Neither offered. Inspect the draft with {read} or an editor, then rename or remove one file.",
        conflicts.join(", ")
    ));
    (modules, warning)
}

fn directory(cwd: &Path) -> Result<Option<File>, &'static str> {
    let path = cwd
        .strip_prefix("/")
        .map_err(|_| UNAVAILABLE)?
        .join(".cant/modules");
    let mut dir = File::open("/").map_err(|_| UNAVAILABLE)?;
    for part in path.components() {
        let Component::Normal(name) = part else {
            return Err(UNAVAILABLE);
        };
        dir = match at::openat(
            &dir,
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        ) {
            Ok(fd) => fd.into(),
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(_) => return Err(UNAVAILABLE),
        };
    }
    Ok(Some(dir))
}

fn source(dir: &File, name: &str) -> Option<String> {
    let stat = at::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW).ok()?;
    if at::FileType::from_raw_mode(stat.st_mode) != at::FileType::RegularFile {
        return None;
    }
    let file: File = at::openat(
        dir,
        name,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY,
        Mode::empty(),
    )
    .ok()?
    .into();
    // Re-check the opened object. A rename between stat and open must not
    // follow a link, block on a FIFO or turn into an unbounded read.
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.nlink() != 1 || meta.len() > MAX_MODULE_SOURCE_BYTES as u64 {
        return None;
    }
    let mut text = String::new();
    file.take(MAX_MODULE_SOURCE_BYTES as u64 + 1)
        .read_to_string(&mut text)
        .ok()?;
    (text.len() as u64 == meta.len() && !text.contains('\0')).then_some(text)
}

fn scan(cwd: &Path, ext: &str, reserved: &HashSet<String>) -> Result<Candidates, &'static str> {
    let mut repo = Candidates::new();
    let Some(dir) = directory(cwd)? else {
        return Ok(repo);
    };
    let mut bytes = 0;
    let mut count = 0;
    let suffix = format!(".{ext}");
    for (i, entry) in at::Dir::read_from(&dir)
        .map_err(|_| UNAVAILABLE)?
        .enumerate()
    {
        // The iterator includes . and ..
        if i >= MAX_ENTRIES + 2 {
            return Err(LIMIT);
        }
        let entry = entry.map_err(|_| UNAVAILABLE)?;
        let Ok(file) = entry.file_name().to_str() else {
            continue;
        };
        let Some(name) = file.strip_suffix(&suffix) else {
            continue;
        };
        if !is_valid_module_name(name) || reserved.contains(name) {
            continue;
        }
        let source = source(&dir, file);
        if let Some(source) = &source {
            bytes += source.len();
            count += 1;
            if count > MAX_MODULES || bytes > MAX_MODULES_BYTES {
                return Err(LIMIT);
            }
        }
        if repo.insert(name.into(), source).is_some() {
            return Err(UNAVAILABLE);
        }
    }
    Ok(repo)
}

// The runner knows which candidates parsed and did not collide. Consume its
// private fields even on later evals where the map is hidden.
pub(super) fn take_hint(value: &mut Value, map: &mut Option<String>) {
    let Some(object) = value.as_object_mut() else {
        return;
    };
    let hints = [
        ("Project", object.remove("projectNames")),
        ("Workspace", object.remove("workspaceNames")),
    ];
    let Some(map) = map else { return };
    let start = map.len();
    for (label, field) in hints {
        let Some(Value::Array(names)) = field else {
            continue;
        };
        let names: Vec<_> = names
            .iter()
            .filter_map(Value::as_str)
            .filter(|name| is_valid_module_name(name))
            .take(MAX_MODULES)
            .collect();
        if !names.is_empty() {
            if !map.is_empty() {
                map.push('\n');
            }
            map.push_str(&format!("{label}: {}", names.join(", ")));
        }
    }
    if map.len() != start {
        map.push_str(" — search before creating helpers; describe an export for import syntax.");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    #[test]
    fn guest_format_selects_one_native_source_and_reserves_displaced_roots() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let dir = root.join(".cant/modules");
        fs::create_dir_all(&dir).unwrap();
        let reserved = reserved_roots(&CapabilityCatalog::new());
        // Even without registered tools, keep both background.* and the
        // corresponding jobs.* SDK aliases reserved.
        for ext in ["janet", "py", "js"] {
            for name in ["demo", "background", "jobs", "system"] {
                fs::write(dir.join(format!("{name}.{ext}")), ext).unwrap();
            }
        }
        for (guest, expected) in [
            (GuestId::Janet, "janet"),
            (GuestId::Monty, "py"),
            (GuestId::PsychoScript, "js"),
        ] {
            let ext = extension(guest.language()).unwrap();
            let repo = scan(&root, ext, &reserved).unwrap();
            assert_eq!(
                repo,
                Candidates::from([("demo".into(), Some(expected.into()))])
            );
        }
        let mismatched = Language {
            program_format: "javascript",
            ..GuestId::Monty.language()
        };
        assert_eq!(extension(mismatched), None);
    }

    #[test]
    fn invalid_siblings_do_not_hide_valid_candidates_or_escape_the_workspace() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let dir = root.join(".cant/modules");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("demo_2.janet"), "ok").unwrap();
        fs::write(
            dir.join("large.janet"),
            vec![b'a'; MAX_MODULE_SOURCE_BYTES + 1],
        )
        .unwrap();
        fs::write(dir.join("binary.janet"), [0xff]).unwrap();
        fs::write(dir.join("nul.janet"), b"ok\0ignored").unwrap();
        for file in [
            "tools.janet",
            "pty.janet",
            "_bad.janet",
            "Demo.janet",
            "demo.py",
        ] {
            fs::write(dir.join(file), "ignored").unwrap();
        }
        fs::create_dir(dir.join("not_a_file.janet")).unwrap();
        let outside = root.join("other");
        fs::write(&outside, "not a module").unwrap();
        symlink(&outside, dir.join("link.janet")).unwrap();
        fs::hard_link(&outside, dir.join("hard.janet")).unwrap();
        let reserved = reserved_roots(&CapabilityCatalog::new());
        assert_eq!(
            merge(
                scan(&root, "janet", &reserved).unwrap(),
                BTreeMap::new(),
                "modules/read"
            )
            .0,
            [ModuleSource {
                name: "demo_2".into(),
                source: "ok".into(),
                origin: ModuleOrigin::Repo
            }]
        );

        let nested = root.join("nested");
        fs::create_dir(&nested).unwrap();
        symlink(root.join(".cant"), nested.join(".cant")).unwrap();
        assert_eq!(scan(&nested, "janet", &reserved), Err(UNAVAILABLE));
        fs::remove_file(nested.join(".cant")).unwrap();
        fs::create_dir(nested.join(".cant")).unwrap();
        symlink(&dir, nested.join(".cant/modules")).unwrap();
        assert_eq!(scan(&nested, "janet", &reserved), Err(UNAVAILABLE));
    }

    #[test]
    fn conflicts_omit_both_origins_before_parsing_without_hiding_other_names() {
        let repo = Candidates::from([
            ("binary".into(), None),
            ("broken_draft".into(), Some("valid".into())),
            ("duplicate".into(), Some("same".into())),
            ("ok".into(), Some("ok".into())),
        ]);
        let drafts = Candidates::from([
            ("binary".into(), Some("valid".into())),
            ("broken_draft".into(), None),
            ("duplicate".into(), Some("same".into())),
            ("invalid".into(), None),
            ("private".into(), Some("valid".into())),
        ]);
        let (sources, warning) = merge(repo, drafts, "modules/read");
        assert_eq!(sources.len(), 2);
        assert_eq!(
            (&*sources[0].name, sources[0].origin),
            ("ok", ModuleOrigin::Repo)
        );
        assert_eq!(
            (&*sources[1].name, sources[1].origin),
            ("private", ModuleOrigin::Workspace)
        );
        let warning = warning.unwrap();
        assert!(
            warning.contains("binary, broken_draft, duplicate") && warning.contains("modules/read")
        );
    }

    #[test]
    fn runner_names_are_private_to_the_map() {
        let envelope = json!({"projectNames":["repo"], "workspaceNames":["draft"], "preview":"ok"});
        for mut map in [None, Some("Here: files/".to_owned())] {
            let mut value = envelope.clone();
            take_hint(&mut value, &mut map);
            assert_eq!(value, json!({"preview":"ok"}));
            if let Some(text) = map {
                assert!(text.starts_with("Here: files/\nProject: repo\nWorkspace: draft"));
            }
        }
    }

    #[test]
    fn reject_overfull_snapshots_instead_of_selecting_a_directory_prefix() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let dir = root.join(".cant/modules");
        fs::create_dir_all(&dir).unwrap();
        let reserved = HashSet::new();
        for i in 0..=MAX_MODULES {
            fs::write(dir.join(format!("demo{i}.janet")), "").unwrap();
        }
        assert_eq!(scan(&root, "janet", &reserved), Err(LIMIT));
        fs::remove_file(dir.join(format!("demo{MAX_MODULES}.janet"))).unwrap();
        assert_eq!(scan(&root, "janet", &reserved).unwrap().len(), MAX_MODULES);
        for i in 0..=MAX_MODULES_BYTES / MAX_MODULE_SOURCE_BYTES {
            fs::write(
                dir.join(format!("demo{i}.janet")),
                vec![b'a'; MAX_MODULE_SOURCE_BYTES],
            )
            .unwrap();
        }
        assert_eq!(scan(&root, "janet", &reserved), Err(LIMIT));
    }
}
