//! Private worker boundary. Only copied bytes pass between Rust and Janet.
//! A VM and all of its roots belong to one thread. No Rust callbacks run
//! inside the interpreter, including while waiting for a capability reply.
mod codec;
mod modules;
pub use modules::{LoadedExport, ModuleExport, ProjectModule};
mod mounts;
pub use mounts::{Export, Mode, Mount};
#[cfg(test)]
mod tests;

use codec::{Encoder, Reader};
use std::{
    collections::{BTreeMap, HashSet},
    ffi::c_void,
    fmt,
    marker::PhantomData,
    num::NonZeroU64,
    ptr::NonNull,
    rc::Rc,
};

const CAP: usize = 2 * 1024 * 1024;
const CONSOLE: usize = 64 * 1024;
const DEPTH: usize = 64;
const NODES: usize = 65536;
pub const MAX_IMAGE_BYTES: usize = 64 << 20;
pub const MAX_IMAGE_BYTES_HARD: usize = 256 << 20;
pub const IMAGE_MAX_HEAP_BYTES: usize = 128 << 20;
pub const IMAGE_MAX_NODES: usize = 2_000_000;
pub const IMAGE_MAX_SLOTS: usize = 4_000_000;
pub const IMAGE_MAX_DEPTH: usize = 128;
pub const IMAGE_MAX_DEFS: usize = 4096;
pub const IMAGE_MAX_ENVS: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotLimits {
    pub max_image_bytes: usize,
    pub max_heap_bytes: usize,
    pub max_nodes: usize,
    pub max_slots: usize,
    pub max_depth: usize,
    pub max_defs: usize,
    pub max_envs: usize,
}

impl Default for SnapshotLimits {
    fn default() -> Self {
        Self {
            max_image_bytes: MAX_IMAGE_BYTES,
            max_heap_bytes: IMAGE_MAX_HEAP_BYTES,
            max_nodes: IMAGE_MAX_NODES,
            max_slots: IMAGE_MAX_SLOTS,
            max_depth: IMAGE_MAX_DEPTH,
            max_defs: IMAGE_MAX_DEFS,
            max_envs: IMAGE_MAX_ENVS,
        }
    }
}

impl SnapshotLimits {
    fn to_ffi(self) -> Result<ImageLimitsFfi, Error> {
        if self.max_image_bytes == 0
            || self.max_image_bytes > MAX_IMAGE_BYTES_HARD
            || self.max_heap_bytes < self.max_image_bytes
            || self.max_heap_bytes > MAX_IMAGE_BYTES_HARD * 2
            || self.max_nodes == 0
            || self.max_nodes > IMAGE_MAX_NODES
            || self.max_slots == 0
            || self.max_slots > IMAGE_MAX_SLOTS
            || self.max_depth == 0
            || self.max_depth > IMAGE_MAX_DEPTH
            || self.max_defs == 0
            || self.max_defs > IMAGE_MAX_DEFS
            || self.max_envs == 0
            || self.max_envs > IMAGE_MAX_ENVS
        {
            return Err(Error("invalid Janet snapshot limits"));
        }
        Ok(ImageLimitsFfi {
            max_image_bytes: self.max_image_bytes,
            max_heap_bytes: self.max_heap_bytes,
            max_nodes: self.max_nodes,
            max_slots: self.max_slots,
            max_depth: self.max_depth as i32,
            max_defs: self.max_defs,
            max_envs: self.max_envs,
        })
    }
}

/// Private transfer only. Do not format or expose image bytes to a guest.
#[derive(Debug, PartialEq, Eq)]
pub enum Snapshot {
    Saved { bytes: Vec<u8>, approx_bytes: u64 },
    Unavailable { issue: SaveIssue, approx_bytes: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SaveIssue {
    LimitBytes {
        limit_bytes: u64,
        approx_bytes: u64,
        top_bindings: Vec<(String, u64)>,
    },
    LimitNodes {
        limit_nodes: u64,
        top_bindings: Vec<(String, u64)>,
    },
    LimitSlots {
        limit_slots: u64,
        top_bindings: Vec<(String, u64)>,
    },
    LimitDepth {
        binding: Option<String>,
        limit_depth: u64,
    },
    LimitDefsOrEnvs {
        kind: String,
        limit: u64,
    },
    /// A value cannot be faithfully restored (e.g. negative zero, a live
    /// fiber, an inherited dictionary or an unregistered native function).
    Unsupported {
        binding: Option<String>,
        detail: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Key {
    String(String),
    Keyword(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Nil,
    Null,
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(f64),
    String(String),
    Keyword(String),
    Tuple(Vec<Value>),
    Struct(Vec<(Key, Value)>),
}

#[derive(Debug)]
pub struct Binding<'a> {
    pub serial: u32,
    pub name: &'a str,
    pub doc: &'a str,
}

/// A limit is recoverable. Never infer missing names or totals from a partial scan.
#[derive(Debug, PartialEq)]
pub enum Discovery {
    Rows(Vec<Visible>),
    Limit,
}
#[derive(Debug, PartialEq)]
pub struct Visible {
    pub name: String,
    pub origin: Origin,
    pub project: Option<LoadedExport>,
    pub doc: Option<Prefix>,
    pub sample: Sample,
    pub approx_bytes: Option<u64>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    User { shadows_builtin: bool },
    Host(u32),
    Mounted,
    Core,
}
#[derive(Debug, PartialEq)]
pub struct Prefix {
    pub text: String,
    pub truncated: bool,
    /// Malformed metadata or bytes. Text is empty, never lossily converted.
    pub invalid: bool,
}
/// Shallow inspection only. Unlike `Value`, a sample is never a tool argument.
#[derive(Debug, PartialEq)]
pub enum Sample {
    Nil,
    Null,
    Bool(bool),
    Number(f64),
    I64(i64),
    U64(u64),
    String(Prefix),
    Keyword(Prefix),
    Symbol(Prefix),
    Other(&'static str),
}
impl Sample {
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Nil => "nil",
            Self::Null => "cant/null",
            Self::Bool(_) => "boolean",
            Self::Number(_) => "number",
            Self::I64(_) => "int/s64",
            Self::U64(_) => "int/u64",
            Self::String(_) => "string",
            Self::Keyword(_) => "keyword",
            Self::Symbol(_) => "symbol",
            Self::Other(name) => name,
        }
    }
}

#[derive(Debug, PartialEq)]
pub struct Presentation {
    pub ty: &'static str,
    pub preview: String,
    pub truncated: bool,
    pub retention: Retention,
    /// Whole untrusted data, never reconstructed from the preview. The worker
    /// must still check the registered kind and the final encoded size.
    pub candidate: Option<Value>,
}
#[derive(Debug, PartialEq)]
pub enum Retention {
    Stored,
    Unavailable(&'static str),
}

#[derive(Debug, PartialEq)]
pub struct Step {
    pub console: String,
    pub event: Event,
}
#[derive(Debug, PartialEq)]
pub enum Event {
    Call { serial: u32, args: Vec<Value> },
    Complete(Presentation),
    CompleteValue(Value),
    Failed(Value),
}

/// Boundary or lifecycle fault, not a Janet error. Discard the VM on error.
#[derive(Debug)]
pub struct Error(&'static str);
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Error {}

// Bridge ABI in bridge.c. Neither input nor output is retained by C.
#[repr(i32)]
enum Op {
    Start,
    Install,
    Scan,
    Exact,
    Mounts,
    ModuleExports,
    Eval,
    Resume,
    Deny,
    Compute,
    EvalJson,
    Bind,
}
#[repr(C)]
struct ImageLimitsFfi {
    max_image_bytes: usize,
    max_heap_bytes: usize,
    max_nodes: usize,
    max_slots: usize,
    max_depth: i32,
    max_defs: usize,
    max_envs: usize,
}
#[repr(C)]
#[derive(Default)]
struct Report {
    len: usize,
    printed: usize,
    tape_len: usize,
    serial: u32,
}
unsafe extern "C" {
    fn cant_janet_config_bits() -> u32;
    fn cant_janet_free_bytes(ptr: *mut u8);
    fn cant_janet_new() -> *mut c_void;
    fn cant_janet_drop(vm: *mut c_void);
    fn cant_janet_step(
        vm: *mut c_void,
        op: i32,
        data: *const u8,
        len: usize,
        buf: *mut u8,
        cap: usize,
        report: *mut Report,
    ) -> i32;
    fn cant_janet_snapshot(
        vm: *mut c_void,
        limits: *const ImageLimitsFfi,
        out_bytes: *mut *mut u8,
        out_len: *mut usize,
        diag_buf: *mut u8,
        diag_cap: usize,
        diag_len: *mut usize,
        approx_out: *mut u64,
    ) -> i32;
    fn cant_janet_restore(
        vm: *mut c_void,
        limits: *const ImageLimitsFfi,
        data: *const u8,
        len: usize,
    ) -> i32;
}

pub struct Vm {
    handle: NonNull<c_void>,
    buffer: Vec<u8>,
    return_json: bool,
    thread: PhantomData<Rc<()>>, // !Send + !Sync even if the handle representation changes
}
impl Drop for Vm {
    fn drop(&mut self) {
        // SAFETY: sole owner, on the creating thread, after the last call.
        unsafe { cant_janet_drop(self.handle.as_ptr()) }
    }
}
impl Vm {
    pub fn new() -> Result<Self, Error> {
        Self::create(false)
    }

    /// Start a VM with Janet's `JANET_SANDBOX_ALL` enabled for this VM instance
    /// (used by one-shot pure compute and prelude validation entrypoints).
    pub fn new_sandboxed() -> Result<Self, Error> {
        Self::create(true)
    }

    fn create(sandbox: bool) -> Result<Self, Error> {
        let buffer = vec![0; CAP + CONSOLE];
        // SAFETY: C guards its TLS slot against duplicate owners and transfers
        // the non-null handle exclusively to this value.
        let handle = NonNull::new(unsafe { cant_janet_new() })
            .ok_or(Error("cannot initialize Janet on this thread"))?;
        let mut vm = Self {
            handle,
            buffer,
            return_json: false,
            thread: PhantomData,
        };
        vm.control(Op::Start, if sandbox { &[1] } else { &[] })?;
        Ok(vm)
    }

    /// Combine with the running worker's exact identity before admission.
    pub fn image_abi() -> ([u8; 32], u32) {
        // SAFETY: the target configuration is a compile-time C constant.
        let bits = unsafe { cant_janet_config_bits() };
        (
            *include_bytes!(concat!(env!("OUT_DIR"), "/image-abi")),
            bits,
        )
    }

    /// Current persistent eval/discovery buffer capacity (stays compact even after large snapshots).
    pub fn buffer_capacity(&self) -> usize {
        self.buffer.capacity()
    }

    /// Save the idle user graph, not the capability projection or result ledger.
    /// An unavailable image leaves the live VM usable. Native images preserve
    /// mutable aliases but not table iteration order, immutable allocation
    /// identity or syntax tuples' parser coordinates. No cross-build support.
    pub fn snapshot(&mut self) -> Result<Snapshot, Error> {
        self.snapshot_with_limits(SnapshotLimits::default())
    }

    pub fn snapshot_with_limits(&mut self, limits: SnapshotLimits) -> Result<Snapshot, Error> {
        let ffi_limits = limits.to_ffi()?;
        struct OwnedCBytes(*mut u8);
        impl Drop for OwnedCBytes {
            fn drop(&mut self) {
                if !self.0.is_null() {
                    // SAFETY: allocated with malloc in cant_janet_snapshot.
                    unsafe { cant_janet_free_bytes(self.0) };
                }
            }
        }
        let mut raw_ptr: *mut u8 = std::ptr::null_mut();
        let mut raw_len: usize = 0;
        let mut diag_len: usize = 0;
        let mut approx_bytes: u64 = 0;
        // SAFETY: exclusive live handle, valid pointers, C traps Janet signals.
        let tag = unsafe {
            cant_janet_snapshot(
                self.handle.as_ptr(),
                &ffi_limits,
                &mut raw_ptr,
                &mut raw_len,
                self.buffer.as_mut_ptr(),
                self.buffer.len(),
                &mut diag_len,
                &mut approx_bytes,
            )
        };
        let _guard = OwnedCBytes(raw_ptr);
        match tag {
            0 if !raw_ptr.is_null() && (1..=limits.max_image_bytes).contains(&raw_len) => {
                // SAFETY: C initialized exactly raw_len bytes at raw_ptr.
                let bytes = unsafe { std::slice::from_raw_parts(raw_ptr, raw_len) }.to_vec();
                Ok(Snapshot::Saved {
                    bytes,
                    approx_bytes,
                })
            }
            4 | 5 if diag_len <= CAP => {
                let (issue, diag_approx) = Reader::new(&self.buffer[..diag_len]).save_issue()?;
                Ok(Snapshot::Unavailable {
                    issue,
                    approx_bytes: approx_bytes.max(diag_approx),
                })
            }
            _ => Err(Error("invalid Janet snapshot response")),
        }
    }

    /// One shot on a pristine VM. Discard the worker on failure. The caller
    /// must reseed the retired serial frontier before projecting any bindings.
    ///
    /// # Safety
    /// Janet's native decoder is not safe for untrusted data. The trusted
    /// parent must establish that these are exactly the complete, unmodified
    /// bytes from a successful snapshot of the same executable and image ABI.
    /// The parent must also verify the exact ordered mount set (including
    /// empty) and install it in Live mode before decoding. A fresh VM without
    /// an explicit installation is equivalent to the empty Live set.
    /// A length check or digest supplied alongside arbitrary bytes is not proof.
    pub unsafe fn restore_verified(&mut self, bytes: &[u8]) -> Result<(), Error> {
        // SAFETY: caller guarantees exact native image provenance above.
        unsafe { self.restore_verified_with_limits(bytes, SnapshotLimits::default()) }
    }

    /// Restore using explicit validator limits.
    ///
    /// # Safety
    /// Same provenance guarantees as `restore_verified`.
    pub unsafe fn restore_verified_with_limits(
        &mut self,
        bytes: &[u8],
        limits: SnapshotLimits,
    ) -> Result<(), Error> {
        let ffi_limits = limits.to_ffi()?;
        if !(1..=limits.max_image_bytes).contains(&bytes.len()) {
            return Err(Error("invalid Janet image length"));
        }
        // SAFETY: caller guarantees exact native image provenance above.
        let tag = unsafe {
            cant_janet_restore(
                self.handle.as_ptr(),
                &ffi_limits,
                bytes.as_ptr(),
                bytes.len(),
            )
        };
        match tag {
            0 => Ok(()),
            _ => Err(Error("invalid Janet restore response")),
        }
    }

    /// Replace the complete visible host layer, not user definitions. The
    /// runner retains the route ledger and must never recycle retired IDs.
    pub fn install(&mut self, bindings: &[Binding<'_>]) -> Result<(), Error> {
        let mut names = HashSet::new();
        let mut ids = HashSet::new();
        let mut data = Encoder::default();
        for b in bindings {
            if !(1..=i32::MAX as u32).contains(&b.serial)
                || !ids.insert(b.serial)
                || b.name.is_empty()
                || !names.insert(b.name)
                || b.doc.contains('\0')
                || !b
                    .name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-_/?!$".contains(&c))
            {
                return Err(Error("invalid or duplicate Janet binding"));
            }
            data.word(b.serial)?;
            data.string(b.name)?;
            data.string(b.doc)?;
        }
        self.control(Op::Install, &data.bytes)
    }

    /// Inspect idle bindings without running a guest form. Exact requests
    /// bypass scan limits but can hit probe or selected-entry limits.
    /// Oversized names return `Discovery::Limit` before checking VM state,
    /// even while a call is suspended.
    pub fn discover(&mut self, name: Option<&str>) -> Result<Discovery, Error> {
        let (op, data) = match name {
            Some(s) if s.len() > 4096 || s.chars().count() > 1024 => return Ok(Discovery::Limit),
            Some(s) => (Op::Exact, s.as_bytes()),
            None => (Op::Scan, &[][..]),
        };
        let (tag, r) = self.run(op, data)?;
        if r.printed != 0 {
            return Err(Error("unexpected Janet discovery output"));
        }
        match tag {
            0 => Reader::new(&self.buffer[..r.len]).discovery(),
            4 => Ok(Discovery::Limit),
            _ => Err(Error("Janet discovery failed")),
        }
    }

    /// Consume a fresh VM immediately after installing the complete Pure set
    /// (including an explicit empty set). Run exactly one `(fn [s] ...)` with
    /// JSON object state, returning whole JSON data or failing without a call.
    /// The worker still enforces request limits, deadlines and escaped JSON size.
    pub fn compute(mut self, source: &str, state: &Value) -> Result<Value, Error> {
        let data = Encoder::computation(source, state)?;
        let (tag, r) = self.run(Op::Compute, &data.bytes)?;
        if tag != 0 || r.printed != 0 || r.tape_len != 0 {
            return Err(Error("invalid Janet computation result"));
        }
        let mut input = Reader::new(&self.buffer[..r.len]);
        let value = input.value(0)?;
        input.finish()?;
        Ok(value)
    }

    /// Parse the entire submission, then run forms in order, returning the
    /// last result. Resolve each Call with resume. An error stops evaluation
    /// without rolling back earlier effects or definitions.
    /// The worker supplies strictly increasing positive submission IDs (gaps
    /// allowed). With no ID, presentation still works but nothing is stored.
    pub fn eval(
        &mut self,
        source: &str,
        inputs: &BTreeMap<String, String>,
        submission_id: Option<NonZeroU64>,
    ) -> Result<Step, Error> {
        self.eval_with_modules(source, inputs, submission_id, &[])
    }

    /// As `eval`, with an admitted source snapshot for explicit, top-level
    /// imports in this submission only. Never used by compute or restore.
    pub fn eval_with_modules(
        &mut self,
        source: &str,
        inputs: &BTreeMap<String, String>,
        submission_id: Option<NonZeroU64>,
        modules: &[ProjectModule<'_>],
    ) -> Result<Step, Error> {
        self.eval_op(Op::Eval, source, inputs, submission_id, modules)
    }

    /// Bind a top-level value directly into the workspace environment for
    /// stateless `EvalScript` execution. Must not be used on durable workspaces.
    pub fn define_binding(&mut self, name: &str, value: &Value) -> Result<(), Error> {
        if name.is_empty() || name.contains('\0') || name == "inputs" {
            return Err(Error("invalid Janet binding name"));
        }
        let mut data = Encoder::default();
        data.string(name)?;
        data.value(value, 0)?;
        self.control(Op::Bind, &data.bytes)
    }

    /// Evaluate a script and return its final value directly as a decoded `Value`
    /// (`Event::CompleteValue`) rather than a formatted `Presentation`.
    pub fn eval_json_with_modules(
        &mut self,
        source: &str,
        inputs: &BTreeMap<String, String>,
        submission_id: Option<NonZeroU64>,
        modules: &[ProjectModule<'_>],
    ) -> Result<Step, Error> {
        self.eval_op(Op::EvalJson, source, inputs, submission_id, modules)
    }

    fn eval_op(
        &mut self,
        op: Op,
        source: &str,
        inputs: &BTreeMap<String, String>,
        submission_id: Option<NonZeroU64>,
        modules: &[ProjectModule<'_>],
    ) -> Result<Step, Error> {
        let mut data = Encoder::default();
        data.bytes
            .extend(submission_id.map_or(0, NonZeroU64::get).to_le_bytes());
        data.string(source)?;
        data.count(inputs.len())?;
        for (key, value) in inputs {
            data.string(key)?;
            data.string(value)?;
        }
        for module in modules {
            module.encode(&mut data)?;
        }
        self.return_json = matches!(op, Op::EvalJson);
        let res = self.step(op, &data.bytes);
        if res.is_err() {
            self.return_json = false;
        }
        res
    }
    pub fn resume(&mut self, reply: Result<&Value, &Value>) -> Result<Step, Error> {
        let (op, v) = match reply {
            Ok(v) => (Op::Resume, v),
            Err(v) => (Op::Deny, v),
        };
        let mut data = Encoder::default();
        data.value(v, 0)?;
        self.step(op, &data.bytes)
    }
    fn control(&mut self, op: Op, data: &[u8]) -> Result<(), Error> {
        match self.run(op, data)? {
            (0, _) => Ok(()),
            _ => Err(Error("Janet setup failed")),
        }
    }
    fn step(&mut self, op: Op, data: &[u8]) -> Result<Step, Error> {
        let (tag, r) = match self.run(op, data) {
            Ok(res) => res,
            Err(e) => {
                self.return_json = false;
                return Err(e);
            }
        };
        let console = str::from_utf8(&self.buffer[CAP..CAP + r.printed])
            .unwrap_or("<invalid UTF-8 console output>")
            .to_owned();
        let (tape, data) = self.buffer[..r.len]
            .split_at_checked(r.tape_len)
            .ok_or(Error("invalid Janet tape length"))?;
        let mut input = Reader::new(data);
        let event = match tag {
            1 => {
                let want_json = self.return_json;
                self.return_json = false;
                if want_json {
                    if !tape.is_empty() {
                        return Err(Error("unexpected Janet tape on JSON result"));
                    }
                    Event::CompleteValue(input.value(0)?)
                } else {
                    let candidate = (!data.is_empty()).then(|| input.value(0)).transpose()?;
                    Event::Complete(Reader::new(tape).presentation(candidate)?)
                }
            }
            2 => {
                let Value::Tuple(args) = input.value(0)? else {
                    return Err(Error("invalid Janet arguments"));
                };
                Event::Call {
                    serial: r.serial,
                    args,
                }
            }
            3 => {
                self.return_json = false;
                Event::Failed(input.value(0)?)
            }
            _ => {
                self.return_json = false;
                return Err(Error("invalid Janet step"));
            }
        };
        input.finish()?;
        Ok(Step { console, event })
    }
    fn run(&mut self, op: Op, data: &[u8]) -> Result<(i32, Report), Error> {
        // SAFETY: Op excludes RESTORE. All other payloads are checked by C.
        unsafe { self.invoke(op as i32, data) }
    }
    // RESTORE requires the provenance guarantees of restore_verified.
    unsafe fn invoke(&mut self, op: i32, data: &[u8]) -> Result<(i32, Report), Error> {
        if data.len() > CAP {
            return Err(Error("Janet input too large"));
        }
        let mut r = Report::default();
        // SAFETY: exclusive live handle, three disjoint slices/objects for this
        // call only. C verifies capacity and catches all Janet signals in C.
        let tag = unsafe {
            cant_janet_step(
                self.handle.as_ptr(),
                op,
                data.as_ptr(),
                data.len(),
                self.buffer.as_mut_ptr(),
                self.buffer.len(),
                &mut r,
            )
        };
        if tag < 0 || r.len > CAP || r.printed > CONSOLE {
            return Err(Error("Janet bridge or state error"));
        }
        Ok((tag, r))
    }
}
