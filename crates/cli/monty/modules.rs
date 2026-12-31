//! The host owns source selection. A catalog lasts one request; only loaded
//! definitions and their help survive. Project imports never resolve filesystem paths.
use crate::{
    bindings::{self, Registry},
    vm::Vm,
};
use cant_protocol::runner::{
    is_valid_module_name, ModuleOrigin, ModuleSource, MAX_MODULES, MAX_MODULES_BYTES,
    MAX_MODULE_SOURCE_BYTES,
};
use monty_types::{BuiltinsFunctions, ModuleFile, MontyObject, NamedValues};
use ruff_python_ast::{Expr, ModModule, Stmt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write,
    io,
};

#[derive(Clone, Serialize, Deserialize)]
struct Help {
    origin: ModuleOrigin,
    sha256: String,
    exports: BTreeMap<String, Export>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Export {
    pub signature: String,
    pub doc: String,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Modules {
    generation: u64,
    // Pinned frozen namespace identity, independent of each SDK root.
    loaded: BTreeMap<String, (String, Help)>,
}

struct Candidate<'a> {
    source: &'a str,
    help: Help,
}

#[derive(Default)]
pub struct Catalog<'a> {
    entries: BTreeMap<&'a str, Result<Candidate<'a>, &'static str>>,
    hidden: BTreeSet<String>,
    owns_cant: bool,
}

// Monty bounds both parser recursion and AST *drop* depth, even for errors.
// A direct Ruff parse alone does not protect against a long flat a+a+... chain.
fn parse(source: &str) -> Option<ModModule> {
    monty::type_check_nesting_exception(source, "module.py", 0).ok()?;
    Some(ruff_python_parser::parse_module(source).ok()?.into_syntax())
}

fn valid_root(name: &str) -> bool {
    is_valid_module_name(name)
        && !matches!(name, "modules" | "tools" | "to_wire" | "reload" | "jobs")
        && ruff_python_parser::parse_expression(name)
            .is_ok_and(|p| matches!(p.syntax().body.as_ref(), Expr::Name(_)))
}

fn candidate(file: &ModuleSource) -> Option<Candidate<'_>> {
    if file.source.len() > MAX_MODULE_SOURCE_BYTES || file.source.contains('\0') {
        return None;
    }
    let parsed = parse(&file.source)?;
    if !(1..=128).contains(&parsed.body.len()) {
        return None;
    }
    let mut exports = BTreeMap::new();
    for stmt in &parsed.body {
        let Stmt::FunctionDef(def) = stmt else {
            return None;
        };
        let name = def.name.as_str();
        let params = &def.parameters;
        if def.is_async
            || !def.decorator_list.is_empty()
            || def.type_params.is_some()
            || def.returns.is_some()
            || params.vararg.is_some()
            || params.kwarg.is_some()
            || !params.kwonlyargs.is_empty()
            || !params.posonlyargs.is_empty()
            || !name.is_ascii()
            || name.starts_with('_')
            || name == "cant"
            || name.len() > 128
            || exports.contains_key(name)
        {
            return None;
        }
        let mut names = BTreeSet::new();
        let mut args = Vec::new();
        for p in &params.args {
            let arg = p.name().as_str();
            if !arg.is_ascii()
                || p.annotation().is_some()
                || p.default().is_some()
                || !names.insert(arg)
            {
                return None;
            }
            args.push(arg);
        }
        let Stmt::Expr(first) = def.body.first()? else {
            return None;
        };
        let Expr::StringLiteral(s) = first.value.as_ref() else {
            return None;
        };
        let doc = s.value.to_str().trim();
        let signature = format!("{}.{name}({})", file.name, args.join(", "));
        if s.value.is_implicit_concatenated()
            || doc.is_empty()
            || doc.len() > 4096
            || signature.len() > 1024
        {
            return None;
        }
        exports.insert(
            name.to_owned(),
            Export {
                signature,
                doc: doc.to_owned(),
            },
        );
    }
    Some(Candidate {
        source: &file.source,
        help: Help {
            origin: file.origin,
            sha256: format!("{:x}", Sha256::digest(&file.source)),
            exports,
        },
    })
}

impl<'a> Catalog<'a> {
    pub fn new(vm: &mut Vm, registry: &Registry, files: &'a [ModuleSource]) -> io::Result<Self> {
        let mut catalog = Self::default();
        // Never truncate one side of an ambiguity. The wire budget applies
        // independently to each origin.
        let oversized = [
            ModuleOrigin::Repo,
            ModuleOrigin::Global,
            ModuleOrigin::Workspace,
        ]
        .into_iter()
        .any(|origin| {
            let matching = files.iter().filter(|s| s.origin == origin);
            matching.clone().count() > MAX_MODULES
                || matching.map(|s| s.source.len()).sum::<usize>() > MAX_MODULES_BYTES
        });
        let files = if oversized { &[] } else { files };
        if files.is_empty() && registry.modules.loaded.is_empty() {
            return Ok(catalog);
        }
        // Reject ambiguity before parsing either side. A malformed file must
        // never be a way to opt into the other source silently.
        let mut reserved = bindings::reserved();
        reserved.extend(monty::builtin_module_names().into_iter().map(String::from));
        let mut unique = BTreeMap::new();
        for file in files {
            let name = file.name.as_str();
            if valid_root(name) && !reserved.contains(name) && !registry.baseline.contains_key(name)
            {
                unique
                    .entry(name)
                    .and_modify(|f| *f = None)
                    .or_insert(Some(file));
            }
        }
        for (name, file) in unique {
            let entry = file.ok_or("ambiguous module sources").and_then(|file| {
                candidate(file).ok_or("expected plain def declarations with literal docstrings")
            });
            catalog.entries.insert(name, entry);
        }
        let names: BTreeSet<_> = catalog
            .entries
            .keys()
            .copied()
            .chain(registry.modules.loaded.keys().map(String::as_str))
            .collect();
        if names.is_empty() {
            return Ok(catalog);
        }
        let current = bindings::globals(vm, NamedValues::new())?;
        catalog.owns_cant = registry.owns("cant", &current);
        // Never follow a global or SDK slot that the user has replaced.
        // Frozen dataclasses still admit object.__setattr__; pin the original
        // functions as well and only inspect members of the pinned view.
        let mut input = NamedValues::new();
        input.push(
            "__cant_names",
            MontyObject::list(names.into_iter().map(MontyObject::string)),
        );
        input.push(
            "_cant_getattr",
            MontyObject::builtin_function(BuiltinsFunctions::Getattr),
        );
        input.push(
            "__cant_locals",
            MontyObject::builtin_function(BuiltinsFunctions::Locals),
        );
        let hidden = vm.isolated(&format!(r#"import cant as _cant_sdk
import {pin} as _cant_pin
def _cant_check(names, current, originals, sdk, get):
    hidden = []
    absent = []
    for name in names:
        root, members = originals.get(name, (absent, ()))
        if current.get(name, absent) is not root or get(sdk, name, absent) is not root:
            hidden.append(name)
        else:
            for key, original in members:
                if get(root, key, absent) is not original:
                    hidden.append(name)
                    break
    return hidden
try:
    _cant_check = _cant_check(__cant_names, __cant_locals(), _cant_getattr(_cant_pin, '_projects', {{}}), _cant_sdk, _cant_getattr)
finally:
    _cant_pin = None
_cant_check"#,pin=registry.sdk.pin),input)?;
        let invalid = || io::Error::other("Invalid module ownership probe");
        for key in hidden.as_ref().items().ok_or_else(invalid)? {
            catalog
                .hidden
                .insert(key.as_str().ok_or_else(invalid)?.to_owned());
        }
        Ok(catalog)
    }

    pub fn hints(&self, value: &mut Value) {
        for (origin, key) in [
            (ModuleOrigin::Repo, "projectNames"),
            (ModuleOrigin::Global, "globalNames"),
            (ModuleOrigin::Workspace, "workspaceNames"),
        ] {
            let names: Vec<_> = self
                .entries
                .iter()
                .filter_map(|(&name, entry)| {
                    (entry.as_ref().ok()?.help.origin == origin && !self.hidden.contains(name))
                        .then_some(name)
                })
                .collect();
            if !names.is_empty() {
                value[key] = json!(names);
            }
        }
    }

    pub fn rows<'b>(&'b self, modules: &'b Modules) -> Vec<Row<'b>> {
        let mut rows = Vec::new();
        let mut add = |name: &'b str, help: &'b Help, loaded, available| {
            if self.hidden.contains(name) {
                return;
            }
            for (member, export) in &help.exports {
                rows.push(Row {
                    module: name,
                    name: format!("{name}.{member}"),
                    export,
                    help,
                    loaded,
                    available,
                });
            }
        };
        for (name, (_, help)) in &modules.loaded {
            let available = self
                .entries
                .get(name.as_str())
                .and_then(|e| e.as_ref().ok());
            add(name, help, true, available.map(|c| &c.help));
        }
        for (&name, entry) in &self.entries {
            if let Ok(c) = entry {
                if !modules.loaded.contains_key(name) {
                    add(name, &c.help, false, None);
                }
            }
        }
        rows
    }
}

pub struct Row<'a> {
    pub name: String,
    pub export: &'a Export,
    module: &'a str,
    help: &'a Help,
    loaded: bool,
    available: Option<&'a Help>,
}

impl Row<'_> {
    pub fn describe(&self) -> Value {
        let module = self.module;
        let path = match self.help.origin {
            ModuleOrigin::Repo => format!(".agents/modules/python/{module}.py"),
            ModuleOrigin::Global => format!("~/.agents/modules/python/{module}.py"),
            ModuleOrigin::Workspace => format!("workspace:{module}"),
        };
        let mut row = json!({
            "name":self.name, "kind":"binding", "type":"function", "shadowsBuiltin":false,
            "origin":self.help.origin, "provenance":"module", "module":module, "path":path,
            "import":format!("from cant import {module}"), "signature":self.export.signature, "doc":self.export.doc,
            "initialized":self.loaded, "loaded":self.loaded, "sha256":self.help.sha256,
        });
        if self.loaded {
            match self.available {
                Some(next)
                    if next.sha256 == self.help.sha256 && next.origin == self.help.origin => {}
                Some(next) => {
                    row["stale"] = true.into();
                    row["availableSha256"] = json!(next.sha256);
                }
                None => row["stale"] = true.into(),
            }
        }
        row
    }
}

fn reload_name(ast: &ModModule) -> Option<&str> {
    let [Stmt::Expr(expr)] = ast.body.as_slice() else {
        return None;
    };
    let Expr::Call(call) = expr.value.as_ref() else {
        return None;
    };
    let Expr::Attribute(attr) = call.func.as_ref() else {
        return None;
    };
    let [Expr::Name(arg)] = call.arguments.args.as_slice() else {
        return None;
    };
    (attr.attr.as_str() == "reload"
        && call.arguments.keywords.is_empty()
        && matches!(attr.value.as_ref(), Expr::Name(n) if n.id.as_str() == "cant"))
    .then(|| arg.id.as_str())
}

impl Modules {
    pub fn contains(&self, name: &str) -> bool {
        self.loaded.contains_key(name)
    }

    pub fn owns(&self, name: &str, id: &str) -> bool {
        self.loaded
            .get(name)
            .is_some_and(|(original, _)| original == id)
    }

    /// Dispatch only a leading project import or standalone reload. Existing
    /// SDK imports, including aliases, are still Monty's own statements.
    pub fn prepare<'s>(
        &mut self,
        vm: &mut Vm,
        pin: &str,
        catalog: &Catalog<'_>,
        source: &'s str,
    ) -> io::Result<&'s str> {
        if (catalog.entries.is_empty() && self.loaded.is_empty())
            || !(source.contains("import") || source.contains("reload"))
        {
            return Ok(source);
        }
        let Some(ast) = parse(source) else {
            return Ok(source); // let Monty report the normal syntax error
        };
        let mut directive = None;
        for (i, stmt) in ast.body.iter().enumerate() {
            if let Stmt::ImportFrom(import) = stmt {
                if import.level != 0
                    || !import.module.as_ref().is_some_and(|m| m.as_str() == "cant")
                {
                    continue;
                }
                for alias in &import.names {
                    let name = alias.name.as_str();
                    if !catalog.entries.contains_key(name) && !self.loaded.contains_key(name) {
                        continue;
                    }
                    if i != 0 || import.names.len() != 1 || alias.asname.is_some() || import.is_lazy
                    {
                        return Err(io::Error::other(format!(
                            "Start the cell with: from cant import {name}"
                        )));
                    }
                    directive = Some((name, false));
                }
            }
        }
        if let Some(name) = reload_name(&ast) {
            if !catalog.owns_cant {
                return Err(io::Error::other("Cannot reload: cant is shadowed"));
            }
            directive = Some((name, true));
        }
        let Some((name, reload)) = directive else {
            return Ok(source);
        };
        let fail = |reason: &str| io::Error::other(format!("Module {name}: {reason}"));
        if catalog.hidden.contains(name) {
            return Err(fail("global or cant namespace already occupied"));
        }
        let candidate = catalog
            .entries
            .get(name)
            .ok_or_else(|| fail("source unavailable"))?
            .as_ref()
            .map_err(|e| fail(e))?;
        match self.loaded.get(name) {
            Some((_, old)) if !reload => {
                if old.sha256 == candidate.help.sha256 && old.origin == candidate.help.origin {
                    return Ok(source);
                }
                return Err(fail(&format!("source changed; use cant.reload({name})")));
            }
            None if reload => return Err(fail("not imported")),
            _ => {}
        }
        // Each successful load retains a private file in Monty's module cache.
        // Bound the cache independently of the tiny import directive itself.
        if self.generation >= 256 {
            return Err(fail(
                "module load limit reached; existing bindings remain available",
            ));
        }
        self.generation += 1;
        let id = publish(vm, pin, self.generation, name, candidate)?;
        self.loaded
            .insert(name.to_owned(), (id, candidate.help.clone()));
        Ok(if reload { "None" } else { source })
    }
}

// Monty's file cache has no eviction or reload primitive. Use an opaque fresh
// cache key, never the SDK pin or public stem. Module globals are private; the
// only public object is an immutable view of exactly the declared functions.
fn publish(
    vm: &mut Vm,
    pin: &str,
    generation: u64,
    name: &str,
    candidate: &Candidate<'_>,
) -> io::Result<String> {
    let digest = Sha256::new()
        .chain_update(pin)
        .chain_update(generation.to_be_bytes())
        .finalize();
    let key = format!("_cant_module_{digest:x}");
    let mut stage = format!(
        r#"def _cant_make():
    import {key} as _module
    from dataclasses import dataclass as _dataclass
    @_dataclass(frozen=True)
    class _Project:
"#
    );
    let mut args = String::new();
    let mut members = String::new();
    for export in candidate.help.exports.keys() {
        writeln!(stage, "        {export}: object").unwrap();
        write!(args, "_module.{export},").unwrap();
        write!(members, "('{export}',_module.{export}),").unwrap();
    }
    writeln!(
        stage,
        r#"    return _Project({args}), ({members})
try:
    _cant_root = _cant_make()
finally:
    _cant_make = None
__cant_id(_cant_root[0])"#
    )
    .unwrap();
    let file = ModuleFile {
        path: format!("/cant/{name}.py"),
        // Canonical SDK module, not a saved method or a REPL global. Look up
        // each capability at call time, including after a restore or revocation.
        source: format!("import cant\n{}", candidate.source),
    };
    let mut input = NamedValues::new();
    input.push(
        "__cant_id",
        MontyObject::builtin_function(BuiltinsFunctions::Id),
    );
    let id = vm
        .definitions(&stage, input, Some((&key, file)))
        .map_err(|err| io::Error::other(err.to_string().replace(&key, name)))?
        .to_string();
    // Nothing fallible from the candidate remains. Both targets were checked
    // against the last owned ID before staging, and no bridge ran in between.
    let mut input = NamedValues::new();
    input.push(
        "_cant_getattr",
        MontyObject::builtin_function(BuiltinsFunctions::Getattr),
    );
    vm.isolated(
        &format!(
            r#"import cant as _cant_sdk
import {pin} as _cant_pin
try:
    _cant_pin._projects = _cant_getattr(_cant_pin, '_projects', {{}})
    _cant_pin._projects['{name}'] = _cant_root
    _cant_sdk.{name} = _cant_root[0]
    from cant import {name}
finally:
    _cant_pin = _cant_root = None"#
        ),
        input,
    )?;
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(source: &str) -> ModuleSource {
        ModuleSource {
            name: "parcel".into(),
            source: source.into(),
            origin: ModuleOrigin::Repo,
        }
    }

    #[test]
    fn only_plain_documented_functions() {
        let valid = sample(
            "def label(id, text):\n    \"Label a parcel.\"\n    return cant.files.read(text)\n",
        );
        let c = candidate(&valid).unwrap();
        assert_eq!(c.help.exports["label"].signature, "parcel.label(id, text)");
        assert_eq!(c.help.exports["label"].doc, "Label a parcel.");
        for bad in [
            "print('unexpected')",
            "@decorate\ndef f(): 'doc'",
            "async def f(): 'doc'",
            "def f(a=effect()): 'doc'",
            "def f() -> effect(): 'doc'",
            "def f(a: effect()): 'doc'",
            "def f(*args): 'doc'",
            "def f(**kwargs): 'doc'",
            "def f(*, arg): 'doc'",
            "def f(a, a): 'doc'",
            "def f(): pass",
            "def f(): f'{effect()}'",
            "def f(): ''",
            "def label(): 'duplicate'",
            "def cant(): 'shadow'",
            "def broken(:",
        ] {
            assert!(
                candidate(&sample(&format!("{}{bad}", valid.source))).is_none(),
                "{bad}"
            );
        }
        let deep = format!("def f():\n    'doc'\n    return {}0", "1+".repeat(16_000));
        assert!(candidate(&sample(&deep)).is_none());
    }

    #[test]
    fn failed_stage_can_retry_and_reload_preserves_old_alias() {
        let mut vm = Vm::new();
        let mut registry = Registry::default();
        registry.init_fresh(&mut vm, Vec::new()).unwrap();
        let mut apply = |vm: &mut Vm, sources: &[ModuleSource], source: &str| {
            let catalog = Catalog::new(vm, &registry, sources)?;
            let code = registry
                .modules
                .prepare(vm, &registry.sdk.pin, &catalog, source)?;
            vm.isolated(code, NamedValues::new())
        };
        let import = "from cant import parcel";
        let reload = "cant.reload(parcel)";
        let bad = sample("def label():\n    'Invalid Monty.'\n    break");
        let v1 = sample("def label():\n    'One.'\n    return 1");
        let v2 = sample("def label():\n    'Two.'\n    return 2");
        let mut duplicate = sample("print('not a definition')");
        duplicate.origin = ModuleOrigin::Workspace;
        assert!(apply(&mut vm, &[v1.clone(), duplicate], import).is_err());
        assert!(apply(&mut vm, std::slice::from_ref(&bad), import).is_err());
        apply(
            &mut vm,
            &[v1],
            "from cant import parcel\nold = parcel.label",
        )
        .unwrap();
        assert!(apply(&mut vm, &[bad], reload).is_err());
        assert!(apply(&mut vm, std::slice::from_ref(&v2), import).is_err());
        vm.isolated(
            "assert parcel.label() == 1 and cant.parcel is parcel",
            NamedValues::new(),
        )
        .unwrap();
        apply(&mut vm, std::slice::from_ref(&v2), reload).unwrap();
        vm.isolated(
            "assert parcel.label() == 2 and old() == 1\nparcel = 42",
            NamedValues::new(),
        )
        .unwrap();
        assert!(apply(&mut vm, std::slice::from_ref(&v2), import).is_err());
        vm.isolated(
            "assert parcel == 42 and cant.parcel.label() == 2\nparcel = cant.parcel\nobject.__setattr__(parcel, 'label', 7)",
            NamedValues::new(),
        )
        .unwrap();
        assert!(apply(&mut vm, std::slice::from_ref(&v2), import).is_err());
        assert!(apply(&mut vm, std::slice::from_ref(&v2), reload).is_err());
        let sources = [v2];
        let catalog = Catalog::new(&mut vm, &registry, &sources).unwrap();
        assert!(catalog.rows(&registry.modules).is_empty());
    }

    #[test]
    fn global_modules_report_tilde_path_hint_and_origin_staleness() {
        let mut vm = Vm::new();
        let mut registry = Registry::default();
        registry.init_fresh(&mut vm, Vec::new()).unwrap();
        let global = ModuleSource {
            name: "parcel".into(),
            source: "def label():\n    'Global label.'\n    return 1".into(),
            origin: ModuleOrigin::Global,
        };
        let catalog = Catalog::new(&mut vm, &registry, std::slice::from_ref(&global)).unwrap();
        let mut hints = json!({});
        catalog.hints(&mut hints);
        assert_eq!(hints["globalNames"], json!(["parcel"]));
        let rows = catalog.rows(&registry.modules);
        assert_eq!(rows.len(), 1);
        let described = rows[0].describe();
        assert_eq!(described["origin"], "global");
        assert_eq!(described["path"], "~/.agents/modules/python/parcel.py");

        // Load from Global, then shadow with an identical-source Repo file:
        // origin change must mark the loaded binding stale and require reload.
        let code = registry
            .modules
            .prepare(
                &mut vm,
                &registry.sdk.pin,
                &catalog,
                "from cant import parcel",
            )
            .unwrap();
        vm.isolated(code, NamedValues::new()).unwrap();
        let repo = ModuleSource {
            origin: ModuleOrigin::Repo,
            ..global
        };
        let next = Catalog::new(&mut vm, &registry, std::slice::from_ref(&repo)).unwrap();
        let stale_row = next.rows(&registry.modules)[0].describe();
        assert_eq!(stale_row["origin"], "global");
        assert_eq!(stale_row["loaded"], true);
        assert_eq!(stale_row["stale"], true);
        assert_eq!(stale_row["availableSha256"], described["sha256"]);
        assert!(registry
            .modules
            .prepare(&mut vm, &registry.sdk.pin, &next, "from cant import parcel")
            .is_err());
    }
}
