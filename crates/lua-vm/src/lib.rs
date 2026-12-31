//! Private worker-side Lua VM. Only copied data crosses the C boundary.
//! A VM stays on one thread; the watchdog needs only a [`CancelHandle`].
mod image;
mod json;
#[cfg(test)]
mod tests;
pub use image::{SaveIssue, Snapshot, SnapshotLimits};
use serde_json::Value;
use std::{
    ffi::c_void,
    ptr::NonNull,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

pub const MAX_JSON_BYTES: usize = 1 << 20;
pub const DEFAULT_HEAP_BYTES: usize = 128 << 20;
const REQUEST_LIMIT: usize = 2 << 20;

#[derive(Clone, Default)]
pub struct CancelHandle(Arc<AtomicBool>);
impl CancelHandle {
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }
    /// Only reset after the previous evaluation has stopped.
    pub fn reset(&self) {
        self.0.store(false, Ordering::Release);
    }
}
#[unsafe(no_mangle)]
unsafe extern "C" fn cant_lua_cancelled(flag: *const AtomicBool) -> i32 {
    // SAFETY: Vm retains the Arc through cant_lua_drop.
    unsafe { (*flag).load(Ordering::Acquire).into() }
}

#[derive(Debug, PartialEq)]
pub struct Presentation {
    pub ty: String,
    pub preview: String,
    pub truncated: bool,
    /// Never reconstructed from the preview. None for non-JSON REPL values.
    pub value: Option<Value>,
}
#[derive(Debug, PartialEq)]
pub enum Step {
    Call {
        path: String,
        args: Value,
        console: String,
    },
    Complete {
        result: Presentation,
        console: String,
    },
    Failed {
        message: String,
        console: String,
    },
}
#[derive(Debug, PartialEq, Eq)]
pub struct Visible {
    pub name: String,
    pub ty: String,
    pub approx_bytes: u64,
    pub module: Option<LoadedModule>,
}
#[derive(Debug, PartialEq, Eq)]
pub struct LoadedModule {
    pub provenance: String,
    pub exports: Vec<String>,
}
pub struct Module<'a> {
    pub name: &'a str,
    pub source: &'a str,
    pub provenance: &'a str,
}

/// Dotted Lua name and the exact host path to dispatch.
pub struct Binding<'a> {
    pub name: &'a str,
    pub path: &'a str,
}
/// A text chunk receiving the per-call resolver via `...`. It returns a table
/// of named functions. Mounts are trusted, stateless definitions, not user state.
pub struct Mount<'a> {
    pub name: &'a str,
    pub source: &'a str,
    pub exports: &'a [&'a str],
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Live,
    Pure,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Error(String);
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Error {}
fn check(condition: bool, why: &str) -> Result<(), Error> {
    if condition {
        Ok(())
    } else {
        Err(Error(why.into()))
    }
}

#[repr(C)]
#[derive(Default, Copy, Clone)]
struct Span {
    p: *const u8,
    n: usize,
}
impl From<&[u8]> for Span {
    fn from(bytes: &[u8]) -> Self {
        Self {
            p: bytes.as_ptr(),
            n: bytes.len(),
        }
    }
}
impl Span {
    unsafe fn bytes(&self) -> &[u8] {
        if self.n == 0 {
            &[]
        } else {
            // SAFETY: the C caller/owner keeps all nonempty spans alive until copied.
            unsafe { std::slice::from_raw_parts(self.p, self.n) }
        }
    }
}
#[derive(PartialEq, Eq, Clone, Copy)]
#[repr(i32)]
enum Op {
    Init,
    Install,
    Mount,
    Modules,
    Bind,
    Eval,
    EvalJson,
    Resume,
    Deny,
    Compute,
    Inspect,
    Save,
    Restore,
}
#[repr(C)]
struct Request {
    a: Span,
    b: Span,
    limits: SnapshotLimits,
    scratch: *mut c_void,
    op: Op,
}
#[repr(C)]
#[derive(Default)]
struct Report {
    data: Span,
    info: Span,
    console: Span,
    status: i32,
}
struct Reply {
    data: Vec<u8>,
    info: String,
    console: String,
    status: i32,
}
impl Reply {
    fn message(&self) -> String {
        String::from_utf8_lossy(&self.data).into_owned()
    }
    fn success(self) -> Result<Self, Error> {
        if self.status == 0 {
            Ok(self)
        } else {
            Err(Error(self.message()))
        }
    }
    fn value(&self) -> Result<Value, Error> {
        serde_json::from_slice(&self.data).map_err(|_| Error("invalid Lua result".into()))
    }
}
unsafe extern "C" {
    fn cant_lua_new(heap: usize, cancel: *const AtomicBool, pure: i32) -> *mut c_void;
    fn cant_lua_drop(vm: *mut c_void);
    fn cant_lua_run(vm: *mut c_void, q: *const Request, r: *mut Report);
}

pub struct Vm {
    raw: NonNull<c_void>,
    cancel: CancelHandle,
    heap: usize,
    mode: Mode,
    fresh: bool,
    waiting: bool,
    mounts: Vec<u8>,
    tools: Vec<u8>,
}
impl Drop for Vm {
    fn drop(&mut self) {
        // SAFETY: unique, non-null owner, even on initialization failure.
        unsafe { cant_lua_drop(self.raw.as_ptr()) }
    }
}
fn valid(s: &str) -> bool {
    !s.is_empty() && !s.contains('\0') && s.len() <= 512
}
fn field(out: &mut Vec<u8>, s: &str) -> Result<(), Error> {
    check(
        s.len() <= REQUEST_LIMIT && out.len() + s.len() + 4 <= REQUEST_LIMIT,
        "oversized Lua request",
    )?;
    out.extend_from_slice(&(s.len() as u32).to_ne_bytes());
    out.extend_from_slice(s.as_bytes());
    Ok(())
}
fn json(v: &Value) -> Result<Vec<u8>, Error> {
    let mut data = vec![];
    check(json::encode(v, &mut data), "invalid or oversized JSON")?;
    Ok(data)
}
impl Vm {
    pub fn new() -> Result<Self, Error> {
        Self::with_heap_limit(DEFAULT_HEAP_BYTES)
    }
    pub fn with_heap_limit(max_heap_bytes: usize) -> Result<Self, Error> {
        Self::create(max_heap_bytes, CancelHandle::default(), Mode::Live)
    }
    fn create(heap: usize, cancel: CancelHandle, mode: Mode) -> Result<Self, Error> {
        // SAFETY: the Arc allocation is stable and lives until after lua_close.
        let raw =
            unsafe { cant_lua_new(heap, Arc::as_ptr(&cancel.0), (mode == Mode::Pure).into()) };
        let raw = NonNull::new(raw).ok_or_else(|| Error("Lua heap exhausted".into()))?;
        let mut vm = Self {
            raw,
            cancel,
            mode,
            heap,
            fresh: true,
            waiting: false,
            mounts: vec![],
            tools: vec![],
        };
        vm.control(Op::Init, &[], &[])?;
        Ok(vm)
    }
    pub fn cancel_handle(&self) -> CancelHandle {
        self.cancel.clone()
    }
    fn invoke(&mut self, op: Op, a: &[u8], b: &[u8], limits: SnapshotLimits) -> Reply {
        let mut scratch = Vec::<u8>::new();
        let req = Request {
            a: a.into(),
            b: b.into(),
            limits,
            scratch: (&raw mut scratch).cast(),
            op,
        };
        let mut r = Report::default();
        // SAFETY: exclusive VM use. The request and scratch are borrowed only
        // during run. The C stack is protected by pcall; copy the report before
        // reentering the VM or dropping any inputs.
        unsafe {
            cant_lua_run(self.raw.as_ptr(), &req, &mut r);
            let mut console = String::from_utf8_lossy(r.console.bytes()).into_owned();
            console.truncate(console.floor_char_boundary(65536));
            Reply {
                data: r.data.bytes().to_vec(),
                info: String::from_utf8_lossy(r.info.bytes()).into_owned(),
                console,
                status: r.status,
            }
        }
    }
    fn control(&mut self, op: Op, a: &[u8], b: &[u8]) -> Result<Reply, Error> {
        check(!self.waiting, "Lua call pending")?;
        self.invoke(op, a, b, SnapshotLimits::default()).success()
    }
    /// Install once on a fresh VM. Validate on a separate state so a failed
    /// prelude cannot leave partial definitions. Order is part of the image ABI.
    pub fn install_mounts(&mut self, mounts: &[Mount<'_>], mode: Mode) -> Result<(), Error> {
        check(self.fresh && mounts.len() <= 32, "invalid Lua mount set")?;
        let mut data = vec![];
        for m in mounts {
            check(
                valid(m.name)
                    && m.source.len() <= 65536
                    && !m.source.contains('\0')
                    && (1..=128).contains(&m.exports.len()),
                "invalid Lua mount",
            )?;
            field(&mut data, m.name)?;
            field(&mut data, m.source)?;
            data.extend_from_slice(&(m.exports.len() as u32).to_ne_bytes());
            for (i, name) in m.exports.iter().enumerate() {
                check(
                    valid(name) && !m.exports[..i].contains(name),
                    "invalid Lua export",
                )?;
                field(&mut data, name)?;
            }
        }
        let mut candidate = Self::create(self.heap, self.cancel.clone(), mode)?;
        candidate.control(Op::Mount, &data, &[])?;
        candidate.mounts = data;
        candidate.fresh = false;
        *self = candidate;
        Ok(())
    }
    pub fn check_prelude(mounts: &[Mount<'_>]) -> Result<(), Error> {
        Self::new()?.install_mounts(mounts, Mode::Pure)
    }
    /// Replace the complete projection. Tools are regenerated on every eval,
    /// even when the projection is unchanged.
    pub fn install(&mut self, bindings: &[Binding<'_>]) -> Result<(), Error> {
        check(self.mode == Mode::Live, "tools unavailable")?;
        let mut data = vec![];
        for b in bindings {
            check(
                valid(b.path)
                    && valid(b.name)
                    && b.name.split('.').count() <= 16
                    && b.name.split('.').all(valid),
                "invalid Lua capability",
            )?;
            field(&mut data, b.name)?;
            field(&mut data, b.path)?;
        }
        self.control(Op::Install, &data, &[])?;
        self.tools = data;
        self.fresh = false;
        Ok(())
    }
    pub fn define_binding(&mut self, name: &str, value: &Value) -> Result<(), Error> {
        check(
            self.mode == Mode::Live && valid(name) && !matches!(name, "_ENV" | "tools" | "modules"),
            "invalid Lua binding",
        )?;
        self.control(Op::Bind, name.as_bytes(), &json(value)?)?;
        self.fresh = false;
        Ok(())
    }
    /// Replace available source, without executing or unloading anything.
    pub fn set_modules(&mut self, modules: &[Module<'_>]) -> Result<(), Error> {
        check(self.mode == Mode::Live, "modules unavailable")?;
        let mut data = vec![];
        for m in modules {
            check(
                valid(m.name)
                    && !m.name.contains('\n')
                    && valid(m.provenance)
                    && !m.provenance.contains('\n'),
                "invalid module",
            )?;
            field(&mut data, m.name)?;
            field(&mut data, m.source)?;
            field(&mut data, m.provenance)?;
        }
        self.control(Op::Modules, &data, &[])?;
        self.fresh = false;
        Ok(())
    }
    pub fn eval(&mut self, source: &str) -> Result<Step, Error> {
        self.eval_with_inputs(source, &Value::Object(Default::default()))
    }
    pub fn eval_with_inputs(&mut self, source: &str, inputs: &Value) -> Result<Step, Error> {
        check(inputs.is_object(), "expected inputs object")?;
        self.step(Op::Eval, source.as_bytes(), &json(inputs)?)
    }
    pub fn eval_json(&mut self, source: &str) -> Result<Step, Error> {
        self.eval_json_with_inputs(source, &Value::Object(Default::default()))
    }
    pub fn eval_json_with_inputs(&mut self, source: &str, inputs: &Value) -> Result<Step, Error> {
        check(inputs.is_object(), "expected inputs object")?;
        self.step(Op::EvalJson, source.as_bytes(), &json(inputs)?)
    }
    pub fn resume(&mut self, reply: &Value) -> Result<Step, Error> {
        self.step(Op::Resume, &json(reply)?, &[])
    }
    pub fn deny(&mut self, name: &str, message: &str) -> Result<Step, Error> {
        self.step(Op::Deny, format!("{name}: {message}").as_bytes(), &[])
    }
    fn step(&mut self, op: Op, a: &[u8], b: &[u8]) -> Result<Step, Error> {
        check(
            self.mode == Mode::Live && self.waiting == matches!(op, Op::Resume | Op::Deny),
            "invalid Lua turn",
        )?;
        check(a.len() <= REQUEST_LIMIT, "oversized Lua request")?;
        self.fresh = false;
        let r = self.invoke(op, a, b, SnapshotLimits::default());
        self.waiting = r.status == 1;
        match r.status {
            0 | 10 => {
                let value = (r.status == 0 && !r.data.is_empty())
                    .then(|| r.value())
                    .transpose()?;
                let mut preview = if r.status == 10 && r.info == "string" {
                    Value::String(r.message()).to_string()
                } else if !r.data.is_empty() {
                    r.message()
                } else {
                    format!("<{}>", r.info)
                };
                let truncated = preview.len() > 4096;
                preview.truncate(preview.floor_char_boundary(4096));
                Ok(Step::Complete {
                    result: Presentation {
                        ty: r.info,
                        preview,
                        truncated,
                        value,
                    },
                    console: r.console,
                })
            }
            1 => Ok(Step::Call {
                args: r.value()?,
                path: r.info,
                console: r.console,
            }),
            _ => Ok(Step::Failed {
                message: r.message(),
                console: r.console,
            }),
        }
    }
    /// A pure one-shot accepts `function(state) ... end` and no tools.
    pub fn room_compute(mut self, source: &str, state: &Value) -> Result<Value, Error> {
        if self.fresh {
            self.install_mounts(&[], Mode::Pure)?;
        }
        check(
            self.mode == Mode::Pure && state.is_object() && source.len() <= REQUEST_LIMIT,
            "invalid room computation",
        )?;
        self.control(Op::Compute, source.as_bytes(), &json(state)?)?
            .value()
    }
    pub fn inspect(&mut self) -> Result<Vec<Visible>, Error> {
        let r = self.control(Op::Inspect, &[], &[])?;
        let mut data = r.data.as_slice();
        let mut items = vec![];
        while !data.is_empty() {
            let name = json::text(&mut data).ok_or_else(|| Error("invalid Lua name".into()))?;
            let ty = json::text(&mut data).ok_or_else(|| Error("invalid Lua type".into()))?;
            let info =
                json::text(&mut data).ok_or_else(|| Error("invalid module metadata".into()))?;
            let module = info
                .split_once('\n')
                .map(|(provenance, names)| LoadedModule {
                    provenance: provenance.into(),
                    exports: names.lines().map(String::from).collect(),
                });
            let bytes = data
                .split_off(..8)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| Error("invalid size".into()))?;
            items.push(Visible {
                name,
                ty,
                module,
                approx_bytes: u64::from_ne_bytes(bytes),
            });
        }
        items.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(items)
    }
}
