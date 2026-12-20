//! Only Rust-generated declarations enter the bootstrap module cache. Neither
//! later imports nor namespace refreshes receive an OS or host-call resolver.
use crate::{records::Records, values, vm::Vm};
use cant_lang_monty::{sdk, MontyBinding};
use monty_types::{
    unstable::{node, MontyNode},
    BuiltinsFunctions, ModuleFile, MontyObject, NamedValues,
};
use std::io;

// Subscription runs synchronously in Monty. Inputs are a fresh map on each
// feed; result recall uses explicit methods so snapshots can stay host-side.
const HELPERS: &str = r#"
def _cant_helpers(calls, restore):
    from dataclasses import dataclass
    @dataclass(frozen=True)
    class Inputs:
        def __getitem__(self, key):
            return _cant_inputs[key]
    @dataclass(frozen=True)
    class Results:
        def get(self, n):
            return restore(calls[0](n))
        def last(self):
            return restore(calls[1]())
        def list(self):
            return calls[2]()
    def to_wire(value):
        return calls[3](value)
    return Inputs(), Results(), to_wire
inputs, results, _cant_to_wire = _cant_helpers(_cant_calls, _cant_restore)
cant.inputs = inputs
cant.results = results
cant.to_wire = _cant_to_wire
_cant_bank = None
_cant_calls = None
"#;

#[derive(Default)]
pub struct Sdk {
    pub records: Records,
    pub(crate) pin: String,
}

pub fn install(vm: &mut Vm) -> io::Result<Sdk> {
    let mut bank = sdk::bank().map_err(io::Error::other)?;
    let samples = vm.definitions(
        &bank.samples,
        NamedValues::new(),
        Some((
            "_cant_records",
            ModuleFile {
                path: "/_cant_records.py".into(),
                source: std::mem::take(&mut bank.module),
            },
        )),
    )?;
    let records = Records::new(&bank, &samples)?;
    vm.definitions(
        "import cant",
        NamedValues::new(),
        Some((
            "cant",
            ModuleFile {
                path: "/cant.py".into(),
                source: bank.public,
            },
        )),
    )?;
    let mut args = NamedValues::new();
    args.push("_cant_types", records.types());
    args.push(
        "_cant_calls",
        MontyObject::tuple(
            ["result", "last_result", "results", "to_wire"]
                .map(|name| MontyObject::function(format!("local:{name}"), None)),
        ),
    );
    vm.isolated(&format!("{}\n{HELPERS}", values::RESTORE), args)?;
    // Monty resolves class UUIDs weakly. Neither the public module nor the
    // importable declaration bank can keep canonical identities alive after
    // guest reassignment. Pin the originals in a cached module with no guest
    // alias. The fresh sample UUID selects its name; only routes grant access.
    let sample = samples
        .as_ref()
        .items()
        .and_then(|items| items.first().copied())
        .ok_or_else(|| io::Error::other("Empty SDK record bank"))?;
    let MontyNode::ClassInstance { instance_id, .. } = node(sample) else {
        return Err(io::Error::other("Invalid SDK record sample"));
    };
    let pin = format!("_cant_pin_{}", instance_id.to_string().replace('-', ""));
    vm.definitions(
        &format!("import {pin} as _cant_pin\n_cant_pin = None"),
        NamedValues::new(),
        Some((
            &pin,
            ModuleFile {
                path: "/_cant_pin.py".into(),
                source:
                    "from _cant_records import _roots\nfrom cant import inputs, results, to_wire\n_members = []"
                        .into(),
            },
        )),
    )?;
    Ok(Sdk { records, pin })
}

impl Sdk {
    pub fn owns_to_wire(&self, vm: &mut Vm) -> io::Result<bool> {
        let check = vm.isolated(
            &format!("import cant as _cant_sdk\nimport {} as _cant_pin\n_cant_check = _cant_sdk.to_wire is _cant_pin.to_wire\n_cant_pin = None\n_cant_check", self.pin),
            NamedValues::new(),
        )?;
        Ok(check.as_ref().as_bool() == Some(true))
    }

    // The module and prebound slots have independent ownership. Pin the latest
    // object in the bank even when both are shadowed, so its id cannot be reused.
    // Only a validated SDK root identifier, never the original wire path, is code.
    pub fn prepare(
        &self,
        root: &str,
        methods: &[(&str, &MontyBinding)],
        prebind: bool,
    ) -> Result<(String, usize), String> {
        let bindings: Vec<_> = methods.iter().map(|(_, b)| *b).collect();
        let namespace = sdk::namespace(&bindings)?;
        let assignment = format!("{root} = _cant_root");
        let prebind = if prebind { assignment.as_str() } else { "" };
        let source = format!(
            r#"{}
{namespace}
import cant as _cant_sdk
import {pin} as _cant_pin
_cant_empty = []
if _cant_getattr(_cant_sdk, '{root}', _cant_empty) is _cant_getattr(_cant_pin, '_ns_{root}', _cant_empty):
    _cant_sdk.{root} = _cant_root
_cant_pin._ns_{root} = _cant_root
_cant_pin = None
{prebind}
_cant_calls = None
__cant_id(_cant_root)"#,
            values::RESTORE,
            pin = self.pin
        );
        // Include the optional assignment even under a user shadow: a later
        // withdrawal must always fit, independent of prebound slot ownership.
        let charge = source.len() + assignment.len() - prebind.len();
        Ok((source, charge))
    }

    pub fn publish(
        &self,
        vm: &mut Vm,
        source: &str,
        methods: &[(&str, &MontyBinding)],
    ) -> io::Result<String> {
        let mut args = NamedValues::new();
        args.push("_cant_types", self.records.types());
        args.push(
            "_cant_calls",
            MontyObject::tuple(
                methods
                    .iter()
                    .map(|(route, _)| MontyObject::function(*route, None)),
            ),
        );
        args.push(
            "_cant_getattr",
            MontyObject::builtin_function(BuiltinsFunctions::Getattr),
        );
        args.push(
            "__cant_id",
            MontyObject::builtin_function(BuiltinsFunctions::Id),
        );
        Ok(vm.isolated(source, args)?.to_string())
    }
}
