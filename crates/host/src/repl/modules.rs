//! Per-submission candidates, never mounts. Only the runner reads guest syntax;
//! only the host reads files from the admitted private scope and checkout.
use super::*;
use cant_protocol::runner::{
    is_valid_module_name, ModuleOrigin, ModuleSource, MAX_MODULES, MAX_MODULES_BYTES,
    MAX_MODULE_SOURCE_BYTES,
};
use rustix::fs::{self as at, AtFlags, Mode, OFlags};
use std::{collections::HashSet, fs::File, io::Read, os::unix::fs::MetadataExt, sync::LazyLock};

const LIMIT: &str = "Modules omitted: directory or source limits exceeded.";
const LIMIT_GLOBAL: &str =
    "Modules omitted: global ~/.agents/modules directory or source limits exceeded.";
const UNAVAILABLE: &str = "Modules omitted: cannot read module directory.";
const UNAVAILABLE_GLOBAL: &str = "Modules omitted: cannot read global ~/.agents/modules directory.";
const MAX_ENTRIES: usize = 128;

// Both the language directory/extension and recovery guidance belong to the
// admitted guest, not the daemon's primary language (a Janet host can also run
// PsychoScript, Lua or Monty).
fn native(language: Language) -> Option<(&'static str, &'static str, &'static str)> {
    let guest = language.guest()?;
    if language.program_format != guest.language().program_format {
        return None;
    }
    Some(match guest {
        GuestId::Lua => ("lua", "lua", "modules.read"),
        GuestId::Janet => ("janet", "janet", "modules/read"),
        GuestId::Monty => ("python", "py", "modules.read"),
        GuestId::PsychoScript => ("javascript", "js", "cant().modules.read"),
    })
}

pub(crate) fn language_layout(language: Language) -> Option<(&'static str, &'static str)> {
    native(language).map(|(dir, ext, _)| (dir, ext))
}

pub(crate) fn extension(language: Language) -> Option<&'static str> {
    language_layout(language).map(|(_, ext)| ext)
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
    home_dir: Option<PathBuf>,
    conflict: &mut Option<String>,
) -> Result<Vec<ModuleSource>, &'static str> {
    let Some((lang_dir, ext, read)) = native(meta.language) else {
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
    let (repo, global) = tokio::task::spawn_blocking(move || {
        let repo = scan(&cwd, lang_dir, ext, &reserved)?;
        let global_root = home_dir
            .as_deref()
            .filter(|home| home.is_absolute())
            .filter(
                |home| match (std::fs::canonicalize(&cwd), std::fs::canonicalize(home)) {
                    (Ok(c), Ok(h)) => c != h,
                    _ => true,
                },
            );
        let global = match global_root {
            Some(home) => scan(home, lang_dir, ext, &reserved).map_err(|err| {
                if err == LIMIT {
                    LIMIT_GLOBAL
                } else {
                    UNAVAILABLE_GLOBAL
                }
            })?,
            None => Candidates::new(),
        };
        Ok::<_, &'static str>((repo, global))
    })
    .await
    .map_err(|_| UNAVAILABLE)??;
    let (modules, warning) = merge(repo, global, drafts, read);
    *conflict = warning;
    Ok(modules)
}

// Preserve even unusable filenames until after collision detection. Neither
// broken syntax nor a failed read may silently choose another origin.
type Candidates = BTreeMap<String, Option<String>>;

fn merge(
    repo: Candidates,
    mut global: Candidates,
    mut drafts: Candidates,
    read: &str,
) -> (Vec<ModuleSource>, Option<String>) {
    let mut modules = Vec::new();
    let mut conflicts = Vec::new();
    for (name, source) in repo {
        // Repo modules override global modules of the same name (even if the
        // repo candidate is unreadable, never silently fall back to global).
        global.remove(&name);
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
    for (name, source) in global {
        if drafts.remove(&name).is_some() {
            conflicts.push(name);
        } else if let Some(source) = source {
            modules.push(ModuleSource {
                name,
                source,
                origin: ModuleOrigin::Global,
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
    conflicts.sort();
    let warning = (!conflicts.is_empty()).then(|| format!(
        "Module conflict: {} in both workspace and project/global modules. Neither offered. Inspect the draft with {read} or an editor, then rename or remove one file.",
        conflicts.join(", ")
    ));
    (modules, warning)
}

fn directory(root: &Path, lang_dir: &str) -> Result<Option<File>, &'static str> {
    match crate::capabilities::modules::open_modules_dir(root, lang_dir, false) {
        Ok(dir) => Ok(Some(dir)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(UNAVAILABLE),
    }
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

fn scan(
    root: &Path,
    lang_dir: &str,
    ext: &str,
    reserved: &HashSet<String>,
) -> Result<Candidates, &'static str> {
    let mut found = Candidates::new();
    let Some(dir) = directory(root, lang_dir)? else {
        return Ok(found);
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
        if found.insert(name.into(), source).is_some() {
            return Err(UNAVAILABLE);
        }
    }
    Ok(found)
}

// The runner knows which candidates parsed and did not collide. Consume its
// private fields even on later evals where the map is hidden.
pub(super) fn take_hint(value: &mut Value, map: &mut Option<String>) {
    let Some(object) = value.as_object_mut() else {
        return;
    };
    let hints = [
        ("Project", object.remove("projectNames")),
        ("Global", object.remove("globalNames")),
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
        let reserved = reserved_roots(&CapabilityCatalog::new());
        // Even without registered tools, keep both background.* and the
        // corresponding jobs.* SDK aliases reserved.
        for (lang_dir, ext) in [("janet", "janet"), ("python", "py"), ("javascript", "js")] {
            let dir = root.join(".agents/modules").join(lang_dir);
            fs::create_dir_all(&dir).unwrap();
            for name in ["demo", "background", "jobs", "system"] {
                fs::write(dir.join(format!("{name}.{ext}")), ext).unwrap();
            }
        }
        for (guest, expected) in [
            (GuestId::Janet, "janet"),
            (GuestId::Monty, "py"),
            (GuestId::PsychoScript, "js"),
        ] {
            let (lang_dir, ext) = language_layout(guest.language()).unwrap();
            let repo = scan(&root, lang_dir, ext, &reserved).unwrap();
            assert_eq!(
                repo,
                Candidates::from([("demo".into(), Some(expected.into()))])
            );
        }
        let mismatched = Language {
            program_format: "javascript",
            ..GuestId::Monty.language()
        };
        assert_eq!(language_layout(mismatched), None);
    }

    #[test]
    fn invalid_siblings_do_not_hide_valid_candidates_or_escape_the_workspace() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let dir = root.join(".agents/modules/janet");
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
                scan(&root, "janet", "janet", &reserved).unwrap(),
                BTreeMap::new(),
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
        symlink(root.join(".agents"), nested.join(".agents")).unwrap();
        assert_eq!(scan(&nested, "janet", "janet", &reserved), Err(UNAVAILABLE));
        fs::remove_file(nested.join(".agents")).unwrap();
        fs::create_dir(nested.join(".agents")).unwrap();
        symlink(root.join(".agents/modules"), nested.join(".agents/modules")).unwrap();
        assert_eq!(scan(&nested, "janet", "janet", &reserved), Err(UNAVAILABLE));
        fs::remove_file(nested.join(".agents/modules")).unwrap();
        fs::create_dir(nested.join(".agents/modules")).unwrap();
        symlink(&dir, nested.join(".agents/modules/janet")).unwrap();
        assert_eq!(scan(&nested, "janet", "janet", &reserved), Err(UNAVAILABLE));
    }

    #[test]
    fn conflicts_omit_both_origins_before_parsing_without_hiding_other_names() {
        let repo = Candidates::from([
            ("binary".into(), None),
            ("broken_draft".into(), Some("valid".into())),
            ("duplicate".into(), Some("same".into())),
            ("ok".into(), Some("ok".into())),
        ]);
        let global = Candidates::from([
            ("ok".into(), Some("shadowed-global".into())),
            ("binary".into(), Some("never-fallback".into())),
            ("global_only".into(), Some("from-global".into())),
            ("global_clash".into(), Some("global-ver".into())),
        ]);
        let drafts = Candidates::from([
            ("binary".into(), Some("valid".into())),
            ("broken_draft".into(), None),
            ("duplicate".into(), Some("same".into())),
            ("global_clash".into(), Some("draft-ver".into())),
            ("invalid".into(), None),
            ("private".into(), Some("valid".into())),
        ]);
        let (sources, warning) = merge(repo, global, drafts, "modules/read");
        assert_eq!(sources.len(), 3);
        assert_eq!(
            (&*sources[0].name, sources[0].origin, &*sources[0].source),
            ("ok", ModuleOrigin::Repo, "ok")
        );
        assert_eq!(
            (&*sources[1].name, sources[1].origin, &*sources[1].source),
            ("global_only", ModuleOrigin::Global, "from-global")
        );
        assert_eq!(
            (&*sources[2].name, sources[2].origin, &*sources[2].source),
            ("private", ModuleOrigin::Workspace, "valid")
        );
        let warning = warning.unwrap();
        assert!(
            warning.contains("binary, broken_draft, duplicate, global_clash")
                && warning.contains("modules/read")
        );
    }

    #[test]
    fn repo_unreadable_candidate_shadows_global_instead_of_falling_back() {
        let repo = Candidates::from([("helper".into(), None)]);
        let global = Candidates::from([
            ("helper".into(), Some("global-helper".into())),
            ("shared".into(), Some("global-shared".into())),
        ]);
        let (sources, warning) = merge(repo, global, Candidates::new(), "modules/read");
        assert!(warning.is_none());
        assert_eq!(
            sources,
            vec![ModuleSource {
                name: "shared".into(),
                source: "global-shared".into(),
                origin: ModuleOrigin::Global,
            }]
        );
    }

    #[tokio::test]
    async fn discover_loads_global_modules_and_deduplicates_when_cwd_equals_home() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let home = root.join("home");
        let repo = root.join("repo");
        fs::create_dir_all(home.join(".agents/modules/janet")).unwrap();
        fs::create_dir_all(repo.join(".agents/modules/janet")).unwrap();
        fs::write(
            home.join(".agents/modules/janet/shared.janet"),
            "global-shared",
        )
        .unwrap();
        fs::write(home.join(".agents/modules/janet/over.janet"), "global-over").unwrap();
        fs::write(repo.join(".agents/modules/janet/over.janet"), "repo-over").unwrap();

        let store = StateStore::in_memory();
        let catalog = CapabilityCatalog::new();
        crate::capabilities::files::register(&catalog);
        let visible = catalog.metas();
        let meta_for = |cwd: &Path| {
            WorkspaceMeta::new(
                "sess-1".into(),
                cwd,
                "ws-1".into(),
                GuestId::Janet.language(),
            )
        };

        let mut conflict = None;
        let found = discover(
            &meta_for(&repo),
            &store,
            &catalog,
            &visible,
            Some(home.clone()),
            &mut conflict,
        )
        .await
        .unwrap();
        assert!(conflict.is_none());
        assert_eq!(
            found,
            vec![
                ModuleSource {
                    name: "over".into(),
                    source: "repo-over".into(),
                    origin: ModuleOrigin::Repo,
                },
                ModuleSource {
                    name: "shared".into(),
                    source: "global-shared".into(),
                    origin: ModuleOrigin::Global,
                },
            ]
        );

        // When cwd == home, only scan once as Repo (never double-emit as Global).
        let mut conflict = None;
        let same = discover(
            &meta_for(&home),
            &store,
            &catalog,
            &visible,
            Some(home.clone()),
            &mut conflict,
        )
        .await
        .unwrap();
        assert!(conflict.is_none());
        assert_eq!(
            same,
            vec![
                ModuleSource {
                    name: "over".into(),
                    source: "global-over".into(),
                    origin: ModuleOrigin::Repo,
                },
                ModuleSource {
                    name: "shared".into(),
                    source: "global-shared".into(),
                    origin: ModuleOrigin::Repo,
                },
            ]
        );

        // Missing, relative, and nonexistent home dirs skip global cleanly.
        for home_opt in [
            None,
            Some(PathBuf::from("relative/home")),
            Some(root.join("does-not-exist")),
        ] {
            let mut conflict = None;
            let res = discover(
                &meta_for(&repo),
                &store,
                &catalog,
                &visible,
                home_opt,
                &mut conflict,
            )
            .await
            .unwrap();
            assert!(conflict.is_none());
            assert_eq!(
                res,
                vec![ModuleSource {
                    name: "over".into(),
                    source: "repo-over".into(),
                    origin: ModuleOrigin::Repo,
                }]
            );
        }

        // Symlinked $HOME (including with trailing slash) or symlinked ~/.agents fails closed with a distinct message.
        let linked_home = root.join("linked-home");
        symlink(&home, &linked_home).unwrap();
        for bad_home in [
            linked_home.clone(),
            PathBuf::from(format!("{}/", linked_home.display())),
        ] {
            let mut conflict = None;
            let err = discover(
                &meta_for(&repo),
                &store,
                &catalog,
                &visible,
                Some(bad_home),
                &mut conflict,
            )
            .await
            .unwrap_err();
            assert_eq!(err, UNAVAILABLE_GLOBAL);
        }
        let home_with_link = root.join("home-with-link");
        fs::create_dir(&home_with_link).unwrap();
        symlink(home.join(".agents"), home_with_link.join(".agents")).unwrap();
        let mut conflict = None;
        let err = discover(
            &meta_for(&repo),
            &store,
            &catalog,
            &visible,
            Some(home_with_link),
            &mut conflict,
        )
        .await
        .unwrap_err();
        assert_eq!(err, UNAVAILABLE_GLOBAL);
    }

    #[test]
    fn runner_names_are_private_to_the_map() {
        let envelope = json!({
            "projectNames": ["repo"],
            "globalNames": ["shared"],
            "workspaceNames": ["draft"],
            "preview": "ok"
        });
        for mut map in [None, Some("Here: files/".to_owned())] {
            let mut value = envelope.clone();
            take_hint(&mut value, &mut map);
            assert_eq!(value, json!({"preview":"ok"}));
            if let Some(text) = map {
                assert!(text
                    .starts_with("Here: files/\nProject: repo\nGlobal: shared\nWorkspace: draft"));
            }
        }
    }

    #[test]
    fn reject_overfull_snapshots_instead_of_selecting_a_directory_prefix() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let dir = root.join(".agents/modules/janet");
        fs::create_dir_all(&dir).unwrap();
        let reserved = HashSet::new();
        for i in 0..=MAX_MODULES {
            fs::write(dir.join(format!("demo{i}.janet")), "").unwrap();
        }
        assert_eq!(scan(&root, "janet", "janet", &reserved), Err(LIMIT));
        fs::remove_file(dir.join(format!("demo{MAX_MODULES}.janet"))).unwrap();
        assert_eq!(
            scan(&root, "janet", "janet", &reserved).unwrap().len(),
            MAX_MODULES
        );
        for i in 0..=MAX_MODULES_BYTES / MAX_MODULE_SOURCE_BYTES {
            fs::write(
                dir.join(format!("demo{i}.janet")),
                vec![b'a'; MAX_MODULE_SOURCE_BYTES],
            )
            .unwrap();
        }
        assert_eq!(scan(&root, "janet", "janet", &reserved), Err(LIMIT));
    }
}
