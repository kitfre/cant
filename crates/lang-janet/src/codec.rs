use crate::plan::{Call, Slot};
use crate::{ArgumentError, CheckedBinding, Type};
use cant_protocol::runner::HostCallRequest;
use serde_json::{Map, Value};
use std::collections::HashSet;

/// Ordered, before any Janet struct packing (which would erase duplicates
/// and nil). Only Json(Null) represents cant/null; optional keyword options
/// given Nil are omitted while required parameters still reject Nil.
#[derive(Debug, Clone, PartialEq)]
pub enum Arg {
    Nil,
    Keyword(String),
    Json(Value),
}

#[derive(Debug)]
pub struct CheckedResult {
    pub value: Value,
    pub ty: &'static Type,
}

impl Arg {
    fn json(&self) -> Result<&Value, ArgumentError> {
        match self {
            Self::Json(v) => Ok(v),
            Self::Nil => Err(ArgumentError::Type(
                "nil is not JSON; omit the option or use cant/null for JSON null".into(),
            )),
            Self::Keyword(_) => Err(ArgumentError::Type("expected JSON, got a keyword".into())),
        }
    }
}

impl Slot {
    fn set(&self, object: &mut Map<String, Value>, arg: &Arg) -> Result<(), ArgumentError> {
        if object.contains_key(&self.wire) {
            return Err(ArgumentError::Type(format!("duplicate :{}", self.keyword)));
        }
        // Only declared, closed choices can consume a keyword as a value.
        let value = match (arg, &self.ty) {
            (Arg::Keyword(word), Type::Choice { .. }) => Value::String(word.clone()),
            _ => arg.json()?.clone(),
        };
        self.ty.check_at(&value, &self.keyword)?;
        object.insert(self.wire.clone(), value);
        Ok(())
    }
}

fn options(
    mut object: Map<String, Value>,
    slots: &[Slot],
    mut tail: &[Arg],
) -> Result<Value, ArgumentError> {
    let mut seen = HashSet::new();
    while let [key, value, rest @ ..] = tail {
        let Arg::Keyword(word) = key else {
            return Err(ArgumentError::Type(
                "expected :keyword before option value".into(),
            ));
        };
        let slot = slots
            .iter()
            .find(|s| &s.keyword == word)
            .ok_or_else(|| ArgumentError::Type(format!("unknown option :{word:.128}")))?;
        if !seen.insert(slot.wire.as_str()) {
            return Err(ArgumentError::Type(format!("duplicate :{}", slot.keyword)));
        }
        if !slot.required && matches!(value, Arg::Nil) {
            tail = rest;
            continue;
        }
        slot.set(&mut object, value)?;
        tail = rest;
    }
    if !tail.is_empty() {
        return Err(ArgumentError::Type("expected :keyword value pairs".into()));
    }
    if let Some(slot) = slots
        .iter()
        .find(|s| s.required && !object.contains_key(&s.wire))
    {
        return Err(ArgumentError::Type(format!("missing :{}", slot.keyword)));
    }
    Ok(Value::Object(object))
}

impl CheckedBinding {
    pub fn encode(&self, args: &[Arg]) -> Result<HostCallRequest, ArgumentError> {
        let args = match &self.descriptor.call {
            Call::Single(ty) => {
                let [arg] = args else {
                    return Err(ArgumentError::Type("expected one JSON argument".into()));
                };
                let value = arg.json()?;
                ty.check_at(value, "value")?;
                value.clone()
            }
            Call::Spread => Value::Array(
                args.iter()
                    .map(|a| a.json().cloned())
                    .collect::<Result<_, _>>()?,
            ),
            Call::Fields { positional, fields } => {
                let mut object = Map::new();
                let mut tail = args;
                for slot in &fields[..*positional] {
                    // The first option starts the tail, even if a positional
                    // operand is optional. It must never become that operand.
                    if !slot.required && matches!(tail.first(), None | Some(Arg::Keyword(_))) {
                        break;
                    }
                    let Some((arg, rest)) = tail.split_first() else {
                        return Err(ArgumentError::Type(format!("missing {}", slot.keyword)));
                    };
                    slot.set(&mut object, arg)?;
                    tail = rest;
                }
                options(object, &fields[*positional..], tail)?
            }
            Call::Argv {
                head,
                options: slots,
            } => {
                let Some((Arg::Json(Value::Array(argv)), tail)) = args.split_first() else {
                    return Err(ArgumentError::Type("expected argv sequence".into()));
                };
                let Some((program, rest)) = argv
                    .split_first()
                    .filter(|_| argv.iter().all(Value::is_string))
                else {
                    return Err(ArgumentError::Value(
                        "argv must be a nonempty sequence of strings".into(),
                    ));
                };
                let mut object = Map::new();
                object.insert(head.clone(), program.clone());
                object.insert("args".into(), Value::Array(rest.to_vec()));
                options(object, slots, tail)?
            }
        };
        Ok(HostCallRequest::Path {
            path: self.path().to_vec(),
            args,
        })
    }

    /// Keep the trusted schema alongside the value through VM conversion.
    /// Only declared Record fields get keyword keys; Json/Map keys stay exact.
    pub fn checked_result(&self, value: Value) -> Result<CheckedResult, String> {
        let ty = self.result_type();
        ty.check(&value)?;
        Ok(CheckedResult { value, ty })
    }
}
