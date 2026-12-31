//! Per-Execute candidates only. Loaded bindings live solely in the VM; a
//! replacement file must not change their docs, signatures or ownership.
use cant_janet_vm::{Discovery, LoadedExport, ModuleExport, ProjectModule, Vm};
use cant_protocol::runner::{
    is_valid_module_name, ModuleOrigin, ModuleSource, MAX_MODULES, MAX_MODULES_BYTES,
    MAX_MODULE_SOURCE_BYTES,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, io};

struct Candidate<'a> {
    record: &'a ModuleSource,
    sha256: String,
    exports: Vec<ModuleExport>,
    loaded: bool,
}

impl Candidate<'_> {
    fn module(&self) -> ProjectModule<'_> {
        ProjectModule {
            name: &self.record.name,
            source: &self.record.source,
            origin: match self.record.origin {
                ModuleOrigin::Repo => "repo",
                ModuleOrigin::Global => "global",
                ModuleOrigin::Workspace => "workspace",
            },
            sha256: &self.sha256,
        }
    }
}

#[derive(Default)]
pub struct Project<'a>(BTreeMap<&'a str, Candidate<'a>>);

impl<'a> Project<'a> {
    pub fn read(vm: &mut Vm, sources: &'a [ModuleSource]) -> io::Result<Self> {
        let mut project = Self::default();
        if sources.is_empty() {
            return Ok(project);
        }
        // Count before parsing or resolving collisions. Never fall back to the
        // other origin when one side exceeds its independent snapshot budget.
        for origin in [
            ModuleOrigin::Repo,
            ModuleOrigin::Global,
            ModuleOrigin::Workspace,
        ] {
            let group = sources.iter().filter(|s| s.origin == origin);
            if group.clone().count() > MAX_MODULES
                || group.map(|s| s.source.len()).sum::<usize>() > MAX_MODULES_BYTES
            {
                return Ok(project);
            }
        }
        // The host reserves capability roots even when disabled. Also reject
        // ambiguous names and entire namespaces already occupied in this VM.
        for source in sources {
            let name = source.name.as_str();
            if !is_valid_module_name(name)
                || source.source.len() > MAX_MODULE_SOURCE_BYTES
                || sources.iter().filter(|s| s.name == name).count() != 1
            {
                continue;
            }
            project.0.insert(
                name,
                Candidate {
                    record: source,
                    sha256: format!("{:x}", Sha256::digest(&source.source)),
                    exports: vec![],
                    loaded: false,
                },
            );
        }
        let Discovery::Rows(rows) = vm.discover(None).map_err(io::Error::other)? else {
            // Never infer absence from a partial scan. Exact VM lookups and
            // ordinary submissions remain available even at the scan limit.
            return Ok(Self::default());
        };
        for row in rows {
            let root = row.name.split('/').next().unwrap();
            if row.project.is_none() {
                project.0.remove(root);
            } else if let Some(candidate) = project.0.get_mut(root) {
                candidate.loaded = true;
            }
        }
        for candidate in project.0.values_mut() {
            candidate.exports = vm
                .module_exports(candidate.module())
                .map_err(io::Error::other)?;
        }
        project
            .0
            .retain(|_, candidate| !candidate.exports.is_empty());
        Ok(project)
    }

    pub fn modules(&self) -> Vec<ProjectModule<'_>> {
        self.0.values().map(Candidate::module).collect()
    }

    pub fn hint(&self, value: &mut Value) {
        for (origin, key) in [
            (ModuleOrigin::Repo, "projectNames"),
            (ModuleOrigin::Global, "globalNames"),
            (ModuleOrigin::Workspace, "workspaceNames"),
        ] {
            let names: Vec<_> = self
                .0
                .values()
                .filter(|c| c.record.origin == origin)
                .map(|c| &c.record.name)
                .collect();
            if !names.is_empty() {
                value[key] = json!(names);
            }
        }
    }

    pub fn pending(&self) -> impl Iterator<Item = Export<'_>> + use<'_, 'a> {
        self.0.values().filter(|c| !c.loaded).flat_map(|candidate| {
            let module = candidate.module();
            candidate.exports.iter().map(move |export| Export {
                name: format!("{}/{}", module.name, export.name),
                origin: module.origin,
                sha256: module.sha256,
                doc: &export.doc,
                params: &export.params,
                loaded: false,
                available: None,
            })
        })
    }

    pub fn loaded<'b>(&'b self, name: &str, export: &'b LoadedExport) -> Export<'b> {
        let root = name.split('/').next().unwrap();
        Export {
            name: name.into(),
            origin: &export.origin,
            sha256: &export.sha256,
            doc: &export.doc,
            params: &export.params,
            loaded: true,
            available: self.0.get(root).map(Candidate::module),
        }
    }
}

pub struct Export<'a> {
    pub name: String,
    pub doc: &'a str,
    params: &'a [String],
    origin: &'a str,
    sha256: &'a str,
    loaded: bool,
    available: Option<ProjectModule<'a>>,
}

impl Export<'_> {
    pub fn signature(&self) -> String {
        let mut signature = format!("({}", self.name);
        for param in self.params {
            signature.push(' ');
            signature.push_str(param);
        }
        signature.push(')');
        signature
    }

    pub fn describe(&self) -> Value {
        let module = self.name.split('/').next().unwrap();
        let path = match self.origin {
            "repo" => format!(".agents/modules/janet/{module}.janet"),
            "global" => format!("~/.agents/modules/janet/{module}.janet"),
            _ => format!("workspace:{module}"),
        };
        let mut row = json!({
            "name":self.name, "kind":"binding", "type":"function", "shadowsBuiltin":false,
            "origin":self.origin, "provenance":"module", "module":module, "path":path,
            "import":format!("(import cant/{module})"), "signature":self.signature(), "doc":self.doc,
            "initialized":self.loaded, "loaded":self.loaded, "sha256":self.sha256,
        });
        if self.loaded {
            match self.available {
                Some(m) if self.sha256 == m.sha256 && self.origin == m.origin => {}
                Some(m) => {
                    row["stale"] = true.into();
                    row["availableSha256"] = m.sha256.into();
                    row["availableOrigin"] = m.origin.into();
                }
                None => row["stale"] = true.into(),
            }
        }
        row
    }
}

#[test]
fn namespace_hits_rank_before_user_prefixes_across_pages() {
    use crate::{mounts::Frozen, Registry};
    use cant_protocol::runner::{ReplOrigin, RunnerReplOp};

    let mut vm = Vm::new().unwrap();
    vm.install(&[]).unwrap();
    vm.eval("(def parcel-index 1)", &BTreeMap::new(), None)
        .unwrap();
    let sources = [ModuleSource {
        name: "parcel".into(),
        source: r#"(defn label "Label a box." [id] id)"#.into(),
        origin: ModuleOrigin::Repo,
    }];
    let project = Project::read(&mut vm, &sources).unwrap();
    let mounts = Frozen::new(vec![]).unwrap();
    let mut page = |offset, origin| {
        let op = RunnerReplOp::Search {
            query: Some("parcel".into()),
            origin,
            offset: Some(offset),
            limit: Some(1),
        };
        Registry::default()
            .metadata(&mut vm, &mounts, &project, op)
            .unwrap()
            .unwrap()
    };
    let first = page(0, None);
    assert_eq!(first["items"][0]["name"], "parcel/label");
    assert_eq!(first["nextOffset"], 1);
    assert_eq!(page(1, None)["items"][0]["name"], "parcel-index");
    assert_eq!(
        page(0, Some(ReplOrigin::User))["items"][0]["name"],
        "parcel-index"
    );
}

#[test]
fn independent_origin_budgets_and_no_fallback_to_a_malformed_twin() {
    let mut vm = Vm::new().unwrap();
    let mut sources = Vec::new();
    for (prefix, origin) in [
        ("draft", ModuleOrigin::Workspace),
        ("shared", ModuleOrigin::Global),
        ("file", ModuleOrigin::Repo),
    ] {
        for i in 0..MAX_MODULES {
            let mut source = r#"(defn box "Label." [] 1)"#.to_string();
            source.push_str(&" ".repeat(MAX_MODULES_BYTES / MAX_MODULES - source.len()));
            sources.push(ModuleSource {
                name: format!("{prefix}{i}"),
                source,
                origin,
            });
        }
    }
    let mut hint = json!({});
    let project = Project::read(&mut vm, &sources).unwrap();
    project.hint(&mut hint);
    for key in ["workspaceNames", "globalNames", "projectNames"] {
        assert_eq!(hint[key].as_array().unwrap().len(), MAX_MODULES);
    }
    let global_row = project
        .pending()
        .find(|e| e.name == "shared0/box")
        .unwrap()
        .describe();
    assert_eq!(global_row["origin"], "global");
    assert_eq!(global_row["path"], "~/.agents/modules/janet/shared0.janet");
    sources[0].source.push(' ');
    assert!(Project::read(&mut vm, &sources)
        .unwrap()
        .modules()
        .is_empty());
    sources[0].source = "(".into();
    sources[0].name = "file0".into();
    let project = Project::read(&mut vm, &sources).unwrap();
    assert_eq!(project.modules().len(), MAX_MODULES * 3 - 2);
    assert!(project.modules().iter().all(|m| m.name != "file0"));
}

#[test]
fn equal_bytes_promoted_to_repo_keep_loaded_workspace_provenance() {
    use crate::{mounts::Frozen, Registry};
    use cant_protocol::runner::RunnerReplOp;

    let mut vm = Vm::new().unwrap();
    vm.install(&[]).unwrap();
    let mut sources = [ModuleSource {
        name: "parcel".into(),
        source: r#"(defn label "Label." [] 1)"#.into(),
        origin: ModuleOrigin::Workspace,
    }];
    let project = Project::read(&mut vm, &sources).unwrap();
    vm.eval_with_modules(
        "(import cant/parcel)",
        &BTreeMap::new(),
        None,
        &project.modules(),
    )
    .unwrap();
    sources[0].origin = ModuleOrigin::Repo;
    let project = Project::read(&mut vm, &sources).unwrap();
    let op = RunnerReplOp::Describe {
        name: "parcel/label".into(),
    };
    let row = Registry::default()
        .metadata(&mut vm, &Frozen::new(vec![]).unwrap(), &project, op)
        .unwrap()
        .unwrap();
    assert_eq!(row["stale"], true);
    assert_eq!(row["origin"], "workspace");
    assert_eq!(row["availableOrigin"], "repo");
    assert_eq!(row["availableSha256"], row["sha256"]);
}

#[test]
fn late_adapter_with_matching_raw_path_dispatches_only_under_tools() {
    use crate::Registry;
    use cant_janet_vm::{Event, Value as Janet};
    use cant_lang_janet::validate_snapshot;
    use cant_protocol::runner::Bindings;

    let mut vm = Vm::new().unwrap();
    vm.install(&[]).unwrap();
    let sources = [ModuleSource {
        name: "parcel".into(),
        source: r#"(defn label "Label a box." [id] (string "box-" id))"#.into(),
        origin: ModuleOrigin::Repo,
    }];
    let project = Project::read(&mut vm, &sources).unwrap();
    let inputs = BTreeMap::new();
    vm.eval_with_modules("(import cant/parcel)", &inputs, None, &project.modules())
        .unwrap();

    let path = vec!["parcel".into(), "label".into()];
    let checked = validate_snapshot(&Bindings {
        api_paths: vec![path.clone()],
        spread_api_paths: vec![path.clone()],
        language_bindings: json!([{
            "path":path, "incarnation":1, "call":"spread",
            "resultKey":"a".repeat(64), "description":"Label adapter."
        }]),
    })
    .unwrap();
    let mut registry = Registry::default();
    registry.sync(&mut vm, checked).unwrap();
    let step = vm
        .eval(
            r#"(tools/parcel/label (parcel/label "small"))"#,
            &inputs,
            None,
        )
        .unwrap();
    let Event::Call { serial, args } = step.event else {
        panic!("expected adapter call")
    };
    assert_eq!(registry.get(serial).unwrap().name(), "tools/parcel/label");
    assert_eq!(args, [Janet::String("box-small".into())]);
    assert!(matches!(
        vm.resume(Ok(&Janet::Nil)).unwrap().event,
        Event::Complete(_)
    ));
}
