//! Private, revisioned source. Only promote touches the checkout; none of these
//! operations parses, imports or otherwise changes the running guest.
use crate::capability::{
    is_path_disabled, Arguments, CallContext, Capability, CapabilityCatalog,
    CapabilityError as Error, CapabilityMeta,
};
use crate::repl::modules::{language_layout, reserved_roots};
use crate::store::checkpoints::{
    modules::{Draft, ModuleError, MAX_REVISION},
    ScopeGuard,
};
use async_trait::async_trait;
use cant_protocol::runner::{is_valid_module_name, MAX_MODULE_SOURCE_BYTES};
use rustix::fs::{self as at, AtFlags, Mode, OFlags};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Write},
    os::unix::fs::FileExt,
    path::{Component, Path},
    sync::Arc,
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy)]
enum Op {
    Save,
    Read,
    List,
    Directory,
    Discard,
    Promote,
}

struct ModuleOp(Op, CapabilityMeta);

impl Op {
    fn fields(self) -> &'static [&'static str] {
        match self {
            Self::Save => &["name", "source", "basedOn"],
            Self::Read => &["name"],
            Self::List | Self::Directory => &[],
            Self::Discard | Self::Promote => &["name", "revision"],
        }
    }

    fn result_schema(self) -> Value {
        let mut fields = vec!["name", "revision", "bytes", "sha256", "path"];
        match self {
            Self::Read => fields.push("source"),
            Self::Directory => return json!({"type":"string"}),
            Self::Discard => return json!({"type":"boolean"}),
            _ => (),
        }
        let record = schema(&fields);
        match self {
            Self::List => json!({"type":"array", "items":record}),
            _ => record,
        }
    }
}

fn schema(fields: &[&str]) -> Value {
    let properties: Map<_, _> = fields
        .iter()
        .map(|&field| {
            let ty = match field {
                "revision" => json!({"type":"integer", "minimum":1, "maximum":MAX_REVISION}),
                "basedOn" => json!({"type":"integer", "minimum":0, "maximum":MAX_REVISION}),
                "bytes" => json!({"type":"integer"}),
                _ => json!({"type":"string"}),
            };
            (field.to_owned(), ty)
        })
        .collect();
    json!({"type":"object", "additionalProperties":false, "properties":properties, "required":fields})
}

pub(super) fn register(catalog: &CapabilityCatalog) {
    for (op, name, description) in [
        (Op::Save, "save", "Save a private module file without running it. Returns its absolute path. Use basedOn 0 to create, otherwise the current opaque revision. Name [a-z][a-z0-9_]{0,47}; 64 KiB UTF-8 each, 32 drafts and 256 KiB per workspace."),
        (Op::Read, "read", "Read one private module file, including absolute path, source and revision."),
        (Op::List, "list", "List readable private drafts by name with absolute paths, without source."),
        (Op::Directory, "directory", "Ensure the private module directory exists and return its absolute path, even when empty."),
        (Op::Discard, "discard", "Delete exactly this private draft revision. Does not unload imported code."),
        (Op::Promote, "promote", "Publish this draft revision to a new .agents/modules/<lang> file in the workspace language, then discard that revision. Never overwrites, commits or reloads."),
    ] {
        catalog.register(Arc::new(ModuleOp(op, CapabilityMeta {
            tool_name: format!("__cant_modules_{name}"),
            api_path: vec!["modules".into(), name.into()],
            description: description.into(),
            params_schema: schema(op.fields()),
            result_schema: op.result_schema(),
            arguments: Arguments::positional(op.fields()),
        })));
    }
}

fn store_error(e: ModuleError) -> Error {
    Error::exec("ModuleError", e.to_string())
}

fn metadata(draft: &Draft) -> Value {
    json!({
        "name":draft.name, "path":draft.path, "revision":draft.revision, "bytes":draft.source.len(),
        "sha256":format!("{:x}", Sha256::digest(draft.source.as_bytes())),
    })
}

#[async_trait]
impl Capability for ModuleOp {
    fn meta(&self) -> &CapabilityMeta {
        &self.1
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, Error> {
        // Use this submission's admitted projection, not a later catalog.
        let require = |path: [&str; 2]| {
            if !ctx.execution()?.bindings.metas().iter().any(|m| {
                m.api_path == path && !is_path_disabled(&m.api_path, &ctx.disabled_namespaces)
            }) {
                return Err(Error::Disabled(path.join(".")));
            }
            Ok(())
        };
        require(["modules", &self.1.api_path[1]])?;
        require(["modules", "read"])?;
        require(["files", "read"])?;
        require(["files", "list"])?;
        if !matches!(self.0, Op::Read | Op::List) {
            require(["files", "write"])?;
        }
        if matches!(self.0, Op::Promote) {
            require(["modules", "discard"])?;
        }
        let unavailable = || Error::Disabled("workspace modules".into());
        let (lang_dir, ext) = language_layout(ctx.language()).ok_or_else(unavailable)?;
        let guard = ctx
            .execution()?
            .workspace
            .module_scope()
            .filter(|g| {
                !g.is_revoked()
                    && g.language() == ctx.language().id
                    && g.sid() == ctx.session_id
                    && Path::new(&g.scope().cwd) == ctx.cwd
            })
            .ok_or_else(unavailable)?;
        let store = ctx.sessions.store().ok_or_else(unavailable)?;
        let invalid = |msg| Error::invalid_args(self.1.public_name(), msg);
        let fields = self.0.fields();
        if !args
            .as_object()
            .is_some_and(|o| o.len() == fields.len() && fields.iter().all(|&k| o.contains_key(k)))
        {
            return Err(invalid("Expected exactly the declared fields"));
        }
        if matches!(self.0, Op::Directory) {
            let path = store.module_directory(guard).await.map_err(store_error)?;
            return Ok(Value::String(path));
        }
        if matches!(self.0, Op::List) {
            let drafts = store.module_list(guard).await.map_err(store_error)?;
            return Ok(Value::Array(drafts.iter().map(metadata).collect()));
        }
        let name = args["name"]
            .as_str()
            .filter(|s| is_valid_module_name(s))
            .ok_or_else(|| invalid("Expected name [a-z][a-z0-9_]{0,47}"))?;
        // A newly reserved root must not make an existing draft unrecoverable.
        if matches!(self.0, Op::Save | Op::Promote) && reserved_roots(&ctx.catalog).contains(name) {
            return Err(invalid("Reserved module name"));
        }
        let revision = |key: &str, min| {
            args[key]
                .as_u64()
                .filter(|r| (min..=MAX_REVISION).contains(r))
                .ok_or_else(|| invalid("Expected an exact revision (0 only to create)"))
        };
        match self.0 {
            Op::List | Op::Directory => unreachable!(),
            Op::Save => {
                let source = args["source"]
                    .as_str()
                    .filter(|s| s.len() <= MAX_MODULE_SOURCE_BYTES && !s.contains('\0'))
                    .ok_or_else(|| invalid("Expected up to 64 KiB of UTF-8 source without NUL"))?;
                let draft = store
                    .module_save(guard, name, source, revision("basedOn", 0)?)
                    .await
                    .map_err(store_error)?;
                Ok(metadata(&draft))
            }
            Op::Discard => {
                store
                    .module_discard(guard, name, revision("revision", 1)?)
                    .await
                    .map_err(store_error)?;
                Ok(Value::Bool(true))
            }
            Op::Read | Op::Promote => {
                let draft = store
                    .module_read(guard, name)
                    .await
                    .map_err(store_error)?
                    .ok_or_else(|| Error::exec("ModuleError", "No private draft for this name"))?;
                let mut result = metadata(&draft);
                if matches!(self.0, Op::Read) {
                    result["source"] = Value::String(draft.source);
                    return Ok(result);
                }
                let rev = revision("revision", 1)?;
                if draft.revision != rev {
                    return Err(store_error(ModuleError::Conflict));
                }
                let (path, recheck) = promote(guard, draft, lang_dir, ext).await?;
                // Recheck inside the retirement claim, after any wait for the store.
                // Never roll back a visible file: a concurrent writer may now own it.
                store.module_retire(guard, name, rev, recheck).await.map_err(|e| {
                    Error::exec("ModulePromotionError", format!("Published {path}, but retiring revision {rev} failed: {e}. Check both the checkout and the private module directory."))
                })?;
                result["path"] = Value::String(path);
                Ok(result)
            }
        }
    }
}

async fn promote(
    guard: &ScopeGuard,
    draft: Draft,
    lang_dir: &'static str,
    ext: &str,
) -> Result<(String, impl FnOnce() -> bool + Send + 'static), Error> {
    let filename = format!("{}.{ext}", draft.name);
    let path = format!(".agents/modules/{lang_dir}/{filename}");
    let scope = guard.clone();
    // Dropping a spawn_blocking handle alone does not cancel queued work.
    let cancel = CancellationToken::new();
    let _on_drop = cancel.clone().drop_guard();
    let outcome = tokio::task::spawn_blocking(move || {
        publish(
            Path::new(&scope.scope().cwd),
            lang_dir,
            &filename,
            draft.source.as_bytes(),
            || draft.is_current(),
            || scope.is_revoked() || cancel.is_cancelled(),
        )
        .map(|file| {
            move || {
                verify(
                    Path::new(&scope.scope().cwd),
                    lang_dir,
                    &filename,
                    &file,
                    draft.source.as_bytes(),
                )
                .is_ok()
            }
        })
    })
    .await;
    match outcome.map_err(io::Error::other).and_then(|r| r) {
        Ok(recheck) => Ok((path, recheck)),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Err(Error::exec(
            "ModulePromotionError",
            format!("Destination {path} occupied; draft not retired"),
        )),
        Err(e) => Err(Error::exec(
            "ModulePromotionError",
            format!("Cannot confirm publication of {path}: {e}. Check the file; draft not retired"),
        )),
    }
}

// Pin every directory from `/` down to `.agents/modules/<lang>`. Reject a
// symlinked root, while allowing OS-level ancestor symlinks (such as macOS
// `/var -> /private/var` or `/tmp -> /private/tmp`) by canonicalizing `root`
// before walking with `O_NOFOLLOW`. Only create `.agents`, `modules`, and `lang_dir`.
pub(crate) fn open_modules_dir(root: &Path, lang_dir: &str, create: bool) -> io::Result<File> {
    if !root.is_absolute()
        || root
            .components()
            .any(|c| !matches!(c, Component::RootDir | Component::Normal(_)))
    {
        return Err(io::Error::other("Invalid root"));
    }
    // Strip trailing slashes and `/.` so POSIX `lstat` checks the final path
    // component itself instead of dereferencing a symlinked root.
    let normalized: std::path::PathBuf = root.components().collect();
    if std::fs::symlink_metadata(&normalized)?
        .file_type()
        .is_symlink()
    {
        return Err(io::Error::other("Invalid root"));
    }
    let canonical = std::fs::canonicalize(&normalized)?;
    let open = |dir: &File, part: &std::ffi::OsStr| {
        at::openat(
            dir,
            part,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )
        .map(File::from)
    };
    let mut dir = File::open("/")?;
    let path = canonical.strip_prefix("/").map_err(io::Error::other)?;
    for component in path.components() {
        let Component::Normal(part) = component else {
            return Err(io::Error::other("Invalid root"));
        };
        dir = open(&dir, part)?;
    }
    for part in [".agents", "modules", lang_dir] {
        if create {
            match at::mkdirat(&dir, part, Mode::RWXU) {
                Ok(()) => dir.sync_all()?,
                Err(rustix::io::Errno::EXIST) => (),
                Err(e) => return Err(e.into()),
            }
        }
        dir = open(&dir, part.as_ref())?;
    }
    Ok(dir)
}

fn directory(cwd: &Path, lang_dir: &str, create: bool) -> io::Result<File> {
    open_modules_dir(cwd, lang_dir, create)
}

fn publish(
    cwd: &Path,
    lang_dir: &str,
    filename: &str,
    source: &[u8],
    current: impl FnOnce() -> bool,
    revoked: impl Fn() -> bool,
) -> io::Result<File> {
    let check = || {
        if revoked() {
            Err(io::Error::other("Workspace expired"))
        } else {
            Ok(())
        }
    };
    check()?;
    let dir = directory(cwd, lang_dir, true)?;
    let temp = format!(".promote-{}", uuid::Uuid::new_v4());
    let mut file: File = at::openat(
        &dir,
        temp.as_str(),
        OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )?
    .into();
    // Never replace an occupied destination, even a dangling symlink.
    let published = (|| -> io::Result<()> {
        file.write_all(source)?;
        file.sync_all()?;
        check()?;
        verify(cwd, lang_dir, &temp, &file, source)?;
        // Recheck after staging: an editor can change the private file even
        // during this call. A later race is caught by the guarded discard.
        if !current() {
            return Err(io::Error::other(ModuleError::Conflict));
        }
        check()?;
        at::renameat_with(
            &dir,
            temp.as_str(),
            &dir,
            filename,
            at::RenameFlags::NOREPLACE,
        )?;
        Ok(())
    })();
    if let Err(e) = published {
        at::unlinkat(&dir, temp.as_str(), AtFlags::empty())?;
        return Err(e);
    }
    dir.sync_all()?;
    // If the path was exchanged, don't retire our only known good copy.
    verify(cwd, lang_dir, filename, &file, source)?;
    check()?;
    Ok(file)
}

fn verify(
    cwd: &Path,
    lang_dir: &str,
    filename: &str,
    file: &File,
    source: &[u8],
) -> io::Result<()> {
    let mut bytes = vec![0; source.len()];
    file.read_exact_at(&mut bytes, 0)?;
    let meta = at::fstat(file)?;
    let actual = at::statat(
        directory(cwd, lang_dir, false)?,
        filename,
        AtFlags::SYMLINK_NOFOLLOW,
    )?;
    if actual.st_dev != meta.st_dev
        || actual.st_ino != meta.st_ino
        || meta.st_nlink != 1
        || meta.st_size != source.len() as i64
        || bytes != source
    {
        return Err(io::Error::other("Module file changed"));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    #[test]
    fn promotes_exact_bytes_once_and_cancels_before_rename() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().canonicalize().unwrap();
        let dir = cwd.join(".agents/modules/janet");
        let file = "greet.janet";
        let source = "# Hello 🌎\r\n".as_bytes();
        assert!(publish(&cwd, "janet", file, source, || true, || dir.exists()).is_err());
        assert!(publish(&cwd, "janet", file, source, || false, || false).is_err());
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
        publish(&cwd, "janet", file, source, || true, || false).unwrap();
        let err = publish(&cwd, "janet", file, b"replacement", || true, || false).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read(dir.join(file)).unwrap(), source);
        assert_eq!(fs::read_dir(dir).unwrap().count(), 1);
    }

    #[test]
    fn retirement_recheck_rejects_in_place_edits_and_identical_replacements() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().canonicalize().unwrap();
        let name = "demo.js";
        let path = cwd.join(".agents/modules/javascript").join(name);
        let pinned = publish(&cwd, "javascript", name, b"first", || true, || false).unwrap();
        let recheck = || verify(&cwd, "javascript", name, &pinned, b"first");
        recheck().unwrap();
        fs::write(&path, b"other").unwrap();
        assert!(recheck().is_err());
        fs::write(&path, b"first").unwrap();
        fs::rename(&path, cwd.join("moved")).unwrap();
        fs::write(&path, b"first").unwrap();
        assert!(recheck().is_err());
    }

    #[test]
    fn cancellation_after_rename_never_rolls_back_the_visible_file() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().canonicalize().unwrap();
        let path = cwd.join(".agents/modules/javascript/demo.js");
        assert!(publish(
            &cwd,
            "javascript",
            "demo.js",
            b"source",
            || true,
            || path.exists()
        )
        .is_err());
        assert_eq!(fs::read(path).unwrap(), b"source");
    }

    #[test]
    fn exchanged_directory_is_not_a_valid_publish_target() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().canonicalize().unwrap();
        let dir = cwd.join(".agents/modules/janet");
        let moved = cwd.join("moved");
        let err = publish(
            &cwd,
            "janet",
            "greet.janet",
            b"test",
            || true,
            || {
                if dir.exists() && !moved.exists() {
                    fs::rename(&dir, &moved).unwrap();
                    fs::create_dir(&dir).unwrap();
                }
                false
            },
        );
        assert!(err.is_err());
        assert_eq!(fs::read_dir(moved).unwrap().count(), 0);
        assert_eq!(fs::read_dir(dir).unwrap().count(), 0);
    }

    #[test]
    fn no_symlink_traversal_or_replacement() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().canonicalize().unwrap();
        let outside = cwd.join("other");
        fs::create_dir(&outside).unwrap();
        let path = cwd.join(".agents/modules/janet/greet.janet");
        for link in [
            cwd.join(".agents"),
            cwd.join(".agents/modules"),
            cwd.join(".agents/modules/janet"),
            path,
        ] {
            symlink(&outside, &link).unwrap();
            assert!(publish(&cwd, "janet", "greet.janet", b"test", || true, || false).is_err());
            assert_eq!(fs::read_link(&link).unwrap(), outside);
            assert_eq!(fs::read_dir(&outside).unwrap().count(), 0);
            fs::remove_file(&link).unwrap();
            fs::create_dir(&link).unwrap();
        }
        // A symlinked root itself is still rejected, including with trailing `/` or `/.`.
        let linked_root = cwd.join("linked-root");
        symlink(&outside, &linked_root).unwrap();
        let trailing_slash = std::path::PathBuf::from(format!("{}/", linked_root.display()));
        let trailing_dot = std::path::PathBuf::from(format!("{}/.", linked_root.display()));
        for candidate in [linked_root, trailing_slash, trailing_dot] {
            assert!(publish(
                &candidate,
                "janet",
                "greet.janet",
                b"test",
                || true,
                || false
            )
            .is_err());
        }
    }

    #[test]
    fn allows_os_symlink_in_cwd_ancestor_prefix() {
        // Simulates macOS `/var -> /private/var` ancestor symlinks above a real workspace dir.
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let real_parent = root.join("private/var");
        let work = real_parent.join("workspace");
        fs::create_dir_all(&work).unwrap();
        let alias_parent = root.join("var");
        symlink(&real_parent, &alias_parent).unwrap();
        let aliased_cwd = alias_parent.join("workspace");

        let pinned = publish(
            &aliased_cwd,
            "janet",
            "greet.janet",
            b"ok",
            || true,
            || false,
        )
        .unwrap();
        verify(&aliased_cwd, "janet", "greet.janet", &pinned, b"ok").unwrap();
        assert_eq!(
            fs::read(work.join(".agents/modules/janet/greet.janet")).unwrap(),
            b"ok"
        );
    }
}
