//! Private worker boundary. Only copied bytes pass between Rust and Janet.
//! A VM and all of its roots belong to one thread. No Rust callbacks run
//! inside the interpreter, including while waiting for a capability reply.
mod codec;
#[cfg(test)]
mod tests;

use codec::{Encoder, Reader};
use std::{
    collections::{BTreeMap, HashSet},
    ffi::c_void,
    fmt,
    marker::PhantomData,
    ptr::NonNull,
    rc::Rc,
};

const CAP: usize = 2 * 1024 * 1024;
const CONSOLE: usize = 64 * 1024;
const DEPTH: usize = 64;
const NODES: usize = 65536;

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
    /// A display label, never a handle. Cannot be sent back to Janet.
    Opaque(String),
}

#[derive(Debug)]
pub struct Binding<'a> {
    pub serial: u32,
    pub name: &'a str,
    pub doc: &'a str,
}
#[derive(Debug, PartialEq)]
pub enum Lookup {
    Host(u32),
    User { doc: Option<String> },
    Core { doc: Option<String> },
    Missing,
}
#[derive(Debug, PartialEq)]
pub struct Step {
    pub console: String,
    pub event: Event,
}
#[derive(Debug, PartialEq)]
pub enum Event {
    Call { serial: u32, args: Vec<Value> },
    Complete(Value),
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
    Lookup,
    Eval,
    Resume,
    Deny,
}
#[repr(C)]
#[derive(Default)]
struct Report {
    len: usize,
    printed: usize,
    serial: u32,
}
unsafe extern "C" {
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
}

pub struct Vm {
    handle: NonNull<c_void>,
    buffer: Vec<u8>,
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
        let buffer = vec![0; CAP + CONSOLE];
        // SAFETY: C guards its TLS slot against duplicate owners and transfers
        // the non-null handle exclusively to this value.
        let handle = NonNull::new(unsafe { cant_janet_new() })
            .ok_or(Error("cannot initialize Janet on this thread"))?;
        let mut vm = Self {
            handle,
            buffer,
            thread: PhantomData,
        };
        vm.control(Op::Start, &[])?;
        Ok(vm)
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

    /// Read the actual defining layer. Matching a value or its name alone
    /// would give user shadows the provenance of a catalog procedure.
    pub fn lookup(&mut self, name: &str) -> Result<Lookup, Error> {
        let (tag, r) = self.run(Op::Lookup, name.as_bytes())?;
        let mut input = Reader::new(&self.buffer[..r.len]);
        let result = match tag {
            4 => Lookup::Missing,
            5 => Lookup::Host(r.serial),
            6 => Lookup::User { doc: input.doc()? },
            7 => Lookup::Core { doc: input.doc()? },
            _ => return Err(Error("Janet lookup failed")),
        };
        input.finish()?;
        Ok(result)
    }

    /// Parse the entire submission, then run forms in order, returning the
    /// last result. Resolve each Call with resume. An error stops evaluation
    /// without rolling back earlier effects or definitions.
    pub fn eval(&mut self, source: &str, inputs: &BTreeMap<String, String>) -> Result<Step, Error> {
        let mut data = Encoder::default();
        data.string(source)?;
        data.count(inputs.len())?;
        for (key, value) in inputs {
            data.string(key)?;
            data.string(value)?;
        }
        self.step(Op::Eval, &data.bytes)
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
        let (tag, r) = self.run(op, data)?;
        let console = str::from_utf8(&self.buffer[CAP..CAP + r.printed])
            .map_err(|_| Error("non-UTF8 console"))?
            .to_owned();
        let mut input = Reader::new(&self.buffer[..r.len]);
        let value = input.value(0)?;
        input.finish()?;
        let event = match (tag, value) {
            (1, v) => Event::Complete(v),
            (2, Value::Tuple(args)) => Event::Call {
                serial: r.serial,
                args,
            },
            (3, v) => Event::Failed(v),
            _ => return Err(Error("invalid Janet step")),
        };
        Ok(Step { console, event })
    }
    fn run(&mut self, op: Op, data: &[u8]) -> Result<(i32, Report), Error> {
        if data.len() > CAP {
            return Err(Error("Janet input too large"));
        }
        let mut r = Report::default();
        // SAFETY: exclusive live handle, three disjoint slices/objects for this
        // call only. C verifies capacity and catches all Janet signals in C.
        let tag = unsafe {
            cant_janet_step(
                self.handle.as_ptr(),
                op as i32,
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
