//! Synchronous request/reply, one outstanding suspension. Transport errors
//! terminate the workspace; only ordinary capability errors resume the guest.
use crate::{
    records::Records,
    values::{self, Budget, Results},
};
use cant_lang_monty::{ArgumentError, Call, ErrorKind, MontyBinding};
use cant_protocol::runner::{
    encode_frame, ChildMessage, ConsoleLevel, HostCallRequest, ParentMessage,
    DEFAULT_MAX_PROTOCOL_BYTES,
};
use monty::ReplFunctionCall;
use monty_types::{CallArgs, ExcType, ExtFunctionResult, MontyException, MontyObject};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, BufRead, BufReader, Read, Write},
};

// Host reads include the newline; encode_frame appends it after checking.
const OUTGOING_JSON_BYTES: usize = DEFAULT_MAX_PROTOCOL_BYTES - 1;

pub struct Wire {
    input: BufReader<File>,
    output: File,
}
impl Wire {
    pub fn new(input: File, output: File) -> Self {
        Self {
            input: BufReader::new(input),
            output,
        }
    }
    pub fn send(&mut self, message: ChildMessage) -> io::Result<()> {
        let frame = encode_frame(&message, OUTGOING_JSON_BYTES).map_err(io::Error::other)?;
        self.write(&frame)
    }

    fn write(&mut self, frame: &str) -> io::Result<()> {
        self.output.write_all(frame.as_bytes())?;
        self.output.flush()
    }
    pub fn read(&mut self) -> io::Result<ParentMessage> {
        let mut bytes = Vec::new();
        self.input
            .by_ref()
            .take(DEFAULT_MAX_PROTOCOL_BYTES as u64 + 1)
            .read_until(b'\n', &mut bytes)?;
        if bytes.last() != Some(&b'\n') {
            return Err(io::Error::other("Oversized or incomplete protocol frame"));
        }
        // The protocol's Option<Value> cannot distinguish JSON null (valid)
        // from a missing success payload (a broken stream).
        let frame: Value = serde_json::from_slice(&bytes)?;
        if frame["type"] == "tool_result" && frame["ok"] == true && frame.get("value").is_none() {
            return Err(io::Error::other("Missing tool result"));
        }
        Ok(serde_json::from_value(frame)?)
    }
}

pub const HELPERS: [(&str, &str); 5] = [
    ("inputs", "inputs[key]"),
    ("results.get", "results.get(n)"),
    ("results.last", "results.last()"),
    ("results.list", "results.list()"),
    ("cant.to_wire", "cant.to_wire(value)"),
];

pub struct Bridge<'a> {
    pub wire: &'a mut Wire,
    pub run: &'a str,
    pub inputs: &'a BTreeMap<String, String>,
    pub results: &'a Results,
    pub records: &'a Records,
    pub routes: &'a BTreeMap<String, MontyBinding>,
}

impl Bridge<'_> {
    pub fn console(&mut self, text: String) -> io::Result<()> {
        if !text.is_empty() {
            self.wire.send(ChildMessage::Console {
                run_id: self.run.into(),
                level: ConsoleLevel::Log,
                values: vec![text.into()],
            })?;
        }
        Ok(())
    }

    fn helper(&self, name: &str, args: &CallArgs) -> Result<MontyObject, String> {
        match (name, args.args().len(), args.kwargs().len()) {
            // Mounted closures resolve only the currently enabled static SDK
            // entry. The returned serial is checked again by the normal call
            // path, including argument encoding and result validation.
            ("mounted", 1, 0) => {
                // Never fall back to a dotted tool name, alias or adapter.
                let name = args.arg(0).unwrap().as_str().ok_or("Expected SDK name")?;
                self.routes
                    .iter()
                    .find(|(_, binding)| binding.incarnation == 0 && binding.name == name)
                    .map(|(route, _)| MontyObject::function(route, None))
                    .ok_or_else(|| format!("Unavailable SDK function: {name}"))
            }
            ("result", 1, 0) => {
                let id = args
                    .arg(0)
                    .unwrap()
                    .as_int()
                    .filter(|i| *i > 0)
                    .ok_or("results.get expects a positive submission ID")?;
                self.results.get(Some(id as u64))
            }
            ("last_result", 0, 0) => self.results.get(None),
            ("results", 0, 0) => Ok(self.results.inventory()),
            ("to_wire", 1, 0) => values::to_wire(self.records, args.arg(0).unwrap()),
            _ => Err(format!("invalid arguments to {name}")),
        }
    }

    pub fn call(&mut self, call: &ReplFunctionCall, index: usize) -> io::Result<ExtFunctionResult> {
        let name = &call.function_name;
        if call.object_id.is_some() || call.is_async {
            return Ok(ExtFunctionResult::NotFound(name.clone()));
        }
        if let Some(helper) = name.strip_prefix("local:") {
            return Ok(match self.helper(helper, &call.args) {
                Ok(value) => value.into(),
                Err(message) => MontyException::runtime_error(message).into(),
            });
        }
        let Some(binding) = self.routes.get(name) else {
            return Ok(ExtFunctionResult::NotFound(name.clone()));
        };
        let args = match encode(self.records, binding, &call.args) {
            Ok(args) => args,
            Err(e) => {
                let (kind, message) = match e {
                    ArgumentError::Type(message) => (ExcType::TypeError, message),
                    ArgumentError::Value(message) => (ExcType::ValueError, message),
                };
                return Ok(MontyException::new(kind, Some(message)).into());
            }
        };
        let call_id = format!("call_{index}");
        let request = HostCallRequest::Path {
            path: binding.path.clone(),
            args,
        };
        let message = ChildMessage::ToolCall {
            run_id: self.run.into(),
            call_id: call_id.clone(),
            request,
        };
        let frame = match encode_frame(&message, OUTGOING_JSON_BYTES) {
            Ok(frame) => frame,
            Err(message) => return Ok(MontyException::runtime_error(message).into()),
        };
        self.wire.write(&frame)?;
        match self.wire.read()? {
            ParentMessage::ToolResult {
                run_id,
                call_id: id,
                ok,
                value,
                error,
            } if run_id == self.run && id == call_id => match (ok, error) {
                (true, None) => Ok(
                    match values::decode(self.records, &binding.result, value.unwrap_or_default()) {
                        Ok(payload) => payload.into(),
                        Err(reason) => MontyException::runtime_error(format!(
                            "{}: invalid result: {reason}",
                            binding.name
                        ))
                        .into(),
                    },
                ),
                (false, Some(e)) => {
                    let kind = match ErrorKind::classify(&e.name) {
                        ErrorKind::File => ExcType::OSError,
                        ErrorKind::Argument => ExcType::ValueError,
                        ErrorKind::Unavailable => ExcType::PermissionError,
                        ErrorKind::Execution => ExcType::RuntimeError,
                    };
                    Ok(
                        MontyException::new(kind, Some(format!("{}: {}", e.name, e.message)))
                            .into(),
                    )
                }
                _ => Err(io::Error::other("Invalid tool result")),
            },
            _ => Err(io::Error::other("Cancelled or mismatched tool result")),
        }
    }
}

fn encode(
    records: &Records,
    binding: &MontyBinding,
    args: &CallArgs,
) -> Result<Value, ArgumentError> {
    // JSON has only arrays: enforce the SDK's list[str] contract before
    // ordinary tuple arguments are lowered to the same wire representation.
    if matches!(binding.call, Call::Argv { .. }) {
        use monty_types::unstable::{node, MontyNode};
        let argv = args.arg(0).or_else(|| {
            args.kwargs()
                .find_map(|(key, value)| (key.as_str() == Some("argv")).then_some(value))
        });
        if argv.is_some_and(|arg| !matches!(node(arg), MontyNode::List(_))) {
            return Err(ArgumentError::Type("argv must be a list of strings".into()));
        }
    }
    let mut budget = Budget::with_records(records);
    let positional = args
        .args()
        .map(|v| budget.json(v))
        .collect::<Result<_, _>>()?;
    let mut keywords = Vec::new();
    for (key, value) in args.kwargs() {
        keywords.push((
            key.as_str()
                .ok_or_else(|| "expected keyword name".to_owned())?
                .to_owned(),
            budget.json(value)?,
        ));
    }
    binding.try_encode(positional, keywords)
}
