//! Client text may supply plain private functions, never the factory,
//! decorators, classes, defaults with effects or publication expressions.
use crate::{mounts::MountedRoleMeta, records::Records, vm::Vm};
use cant_host::language::MountNames;
use cant_protocol::runner::MountedPrelude;
use monty_types::{ModuleFile, MontyObject, NamedValues};
use ruff_python_ast::{Expr, Stmt};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write,
    io,
};

// Each public member maps to a lexical function or role class, not a string
// to evaluate later. The host ID is independent of the module's public path.
type Members = BTreeMap<String, String>;
#[derive(Default)]
pub(super) struct Module<'a> {
    direct: Members,
    pub children: BTreeMap<&'a str, Members>,
    definitions: BTreeSet<String>,
    body: String,
    roles: BTreeMap<String, (&'a str, &'a [String])>,
}

fn identifier(name: &str) -> bool {
    ruff_python_parser::parse_expression(name)
        .is_ok_and(|p| matches!(p.syntax().body.as_ref(), Expr::Name(_)))
}

impl<'a> Module<'a> {
    pub fn add(&mut self, root: &'a str, mount: &'a MountedPrelude) -> io::Result<()> {
        let mut expected = BTreeMap::new();
        for export in &mount.exports {
            let path = export.name.as_str();
            if !MountNames::Qualified.valid_export(path)
                || !path.split('.').all(identifier)
                || !export
                    .signature
                    .strip_prefix(path)
                    .is_some_and(|s| s.starts_with('('))
            {
                return Err(io::Error::other(
                    "Expected a qualified Monty name and signature",
                ));
            }
            let (owner, tail) = path.split_once('.').unwrap();
            let (scope, name) = path.rsplit_once('.').unwrap();
            let local = format!("_{}", path.replace('.', "__"));
            let members = match tail.split_once('.') {
                None => &mut self.direct,
                Some((child, _)) => self.children.entry(child).or_default(),
            };
            if owner != root
                || members.insert(name.into(), local.clone()).is_some()
                || expected.insert(local, scope).is_some()
            {
                return Err(io::Error::other("Duplicate or mixed-module prelude export"));
            }
        }
        let ast = ruff_python_parser::parse_module(&mount.source).map_err(io::Error::other)?;
        // Adding a level of lexical scope must not rewrite a string literal
        // or allow indentation resets to escape the factory.
        if mount.source.contains(['\r', '\x0c', '\t'])
            || ast
                .tokens()
                .iter()
                .any(|t| t.string_flags().is_some() && mount.source[t.as_tuple().1].contains('\n'))
        {
            return Err(io::Error::other(
                "Use spaces, LF and single-line literals in Monty preludes",
            ));
        }
        for stmt in &ast.syntax().body {
            let Stmt::FunctionDef(def) = stmt else {
                return Err(io::Error::other("Expected Monty function definitions"));
            };
            let name = def.name.as_str();
            let export = expected.remove(name);
            if def.is_async
                || !def.decorator_list.is_empty()
                || def.type_params.is_some()
                || def.parameters.iter().any(|p| p.annotation().is_some())
                || def
                    .parameters
                    .iter_non_variadic_params()
                    .any(|p| p.default().is_some_and(|d| !d.is_literal_expr()))
                || !name.is_ascii()
                || !name.starts_with('_')
                || name.starts_with("_cant_")
                || name.starts_with("_cap_")
                || name == "_host"
                || (export.is_none() && name.contains("__"))
                || !self.definitions.insert(name.to_owned())
            {
                return Err(io::Error::other(
                    "Expected unique private plain definitions with literal defaults",
                ));
            }
            if let Some(annotation) = def.returns.as_deref() {
                let invalid =
                    || io::Error::other("Expected a literal data:Name or preview:Name return role");
                let (Some(scope), Expr::StringLiteral(s)) = (export, annotation) else {
                    return Err(invalid());
                };
                let (kind, role) = s.value.to_str().split_once(':').ok_or_else(invalid)?;
                let kinds = match kind {
                    "preview" if !mount.preview_kinds.is_empty() => mount.preview_kinds.as_slice(),
                    "data" => &[],
                    _ => return Err(invalid()),
                };
                if role.len() > 48
                    || !role.as_bytes().first().is_some_and(u8::is_ascii_uppercase)
                    || !role.bytes().all(|b| b.is_ascii_alphanumeric())
                    || !identifier(role)
                    || cant_lang_monty::BUILTINS.contains(&role)
                {
                    return Err(invalid());
                }
                if let Some(previous) = self.roles.insert(role.into(), (scope, kinds)) {
                    if previous != (scope, kinds) {
                        return Err(io::Error::other("Conflicting Monty roles"));
                    }
                }
            }
        }
        if !expected.is_empty() {
            return Err(io::Error::other("Missing Monty prelude definition"));
        }
        for line in mount.source.lines() {
            writeln!(self.body, "    {line}").unwrap();
        }
        Ok(())
    }

    pub fn publish(
        mut self,
        vm: &mut Vm,
        root: &str,
        records: &mut Records,
        remaining: &mut usize,
    ) -> io::Result<Vec<MountedRoleMeta>> {
        let mut source = format!(
            "def _cant_build(_cant_resolve, _cant_restore):\n{}",
            self.body
        );
        // Reparse the exact nested client region before appending trusted code.
        let wrapped = ruff_python_parser::parse_module(&source).map_err(io::Error::other)?;
        if !matches!(wrapped.syntax().body.as_slice(),[Stmt::FunctionDef(factory)] if factory.body.len()==self.definitions.len() && factory.body.iter().all(|s|matches!(s,Stmt::FunctionDef(_))))
        {
            return Err(io::Error::other("Invalid Monty factory body"));
        }
        source.push_str("    from dataclasses import dataclass as _cant_dataclass\n    def _host(name, /, *args, **kwargs):\n        return _cant_restore(_cant_resolve(name)(*args, **kwargs))\n");
        let mut samples = String::new();
        for (role, (scope, _)) in &self.roles {
            let members = match scope.split_once('.') {
                Some((_, child)) => self.children.get_mut(child).unwrap(),
                None => &mut self.direct,
            };
            if members.insert(role.clone(), role.clone()).is_some() {
                return Err(io::Error::other("Role name collides with export"));
            }
            writeln!(
                source,
                "    @_cant_dataclass(frozen=True)\n    class {role}:\n        payload: dict"
            )
            .unwrap();
            write!(samples, "{role}({{}}),").unwrap();
        }
        for (index, (child, members)) in self.children.iter().enumerate() {
            let class = format!("_cant_child{index}");
            writeln!(
                source,
                "    @_cant_dataclass(frozen=True)\n    class {class}:"
            )
            .unwrap();
            for name in members.keys() {
                writeln!(source, "        {name}: object").unwrap();
            }
            let args = members.values().cloned().collect::<Vec<_>>().join(", ");
            if self
                .direct
                .insert((*child).into(), format!("{class}(*({args},))"))
                .is_some()
            {
                return Err(io::Error::other("Prelude export collides with namespace"));
            }
        }
        let outputs = self.direct.values().cloned().collect::<Vec<_>>().join(", ");
        writeln!(source, "    return {outputs}, ({samples})").unwrap();
        // Monty's direct calls and unpack targets are limited to 255.
        // A single mount can contribute 128 constructors plus 128 roles.
        let mut init = format!(
            r#"import {root}
_cant_check = {root}._cant_build(_cant_calls, _cant_restore)
{root}._cant_build = None
_cant_calls = None
"#
        );
        for (index, name) in self.direct.keys().enumerate() {
            writeln!(init, "{root}.{name} = _cant_check[{index}]").unwrap();
        }
        for child in self.children.keys() {
            writeln!(init, "{child} = {root}.{child}").unwrap();
        }
        init.push_str("_cant_bank.extend([\n");
        let mut remember = |parent: &str, name: &str| {
            writeln!(
                init,
                "    ('{parent}.{name}', {parent}, '{name}', {parent}.{name}),"
            )
            .unwrap()
        };
        for name in self.direct.keys() {
            remember(root, name);
        }
        for (child, members) in &self.children {
            for name in members.keys() {
                remember(&format!("{root}.{child}"), name);
            }
        }
        init.push_str("])\n_cant_check = _cant_check[-1]\n_cant_check");
        *remaining = remaining
            .checked_sub(source.len() + init.len())
            .ok_or_else(|| io::Error::other("Generated Monty modules too large"))?;
        let mut args = NamedValues::new();
        args.push("_cant_calls", MontyObject::function("local:mounted", None));
        let samples = vm.definitions(
            &init,
            args,
            Some((
                root,
                ModuleFile {
                    path: format!("/{root}.py"),
                    source,
                },
            )),
        )?;
        let samples = samples
            .as_ref()
            .items()
            .ok_or_else(|| io::Error::other("Expected mounted class samples"))?;
        if samples.len() != self.roles.len() {
            return Err(io::Error::other("Invalid mounted class samples"));
        }
        let mut out = Vec::with_capacity(self.roles.len());
        for ((role, (scope, kinds)), sample) in self.roles.iter().zip(samples) {
            records.register_mounted(role, sample, kinds)?;
            out.push(MountedRoleMeta {
                path: format!("{scope}.{role}"),
                role: role.clone(),
                preview_kinds: kinds.to_vec(),
            });
        }
        Ok(out)
    }
}
