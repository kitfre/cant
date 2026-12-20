use super::{safe_choice, Bounds, Type, MAX_CHOICES, MAX_DEPTH};
use serde_json::Value;

/// Categories, not exception spellings. Keep the original provider name and
/// message in the diagnostic even if the guest only has a generic exception.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErrorKind {
    Unavailable,
    Argument,
    File,
    Execution,
}

impl ErrorKind {
    pub fn classify(name: &str) -> Self {
        match name {
            "CapabilityNotFoundError" | "CapabilityDisabledError" => Self::Unavailable,
            "ToolArgumentError" => Self::Argument,
            "FileReadError" | "FileTooLargeError" | "FileWriteError" => Self::File,
            _ => Self::Execution,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ArgumentError {
    #[error("{0}")]
    Type(String),
    #[error("{0}")]
    Value(String),
}

impl From<String> for ArgumentError {
    fn from(message: String) -> Self {
        Self::Type(message)
    }
}

impl Bounds {
    fn valid(&self) -> bool {
        self.min.zip(self.max).is_none_or(|(lo, hi)| lo <= hi)
    }
    fn check(&self, n: f64, path: &dyn Fn() -> String) -> Result<(), ArgumentError> {
        if let Some(lo) = self.min.filter(|&lo| n < lo) {
            return Err(ArgumentError::Value(format!("{} must be >= {lo}", path())));
        }
        if let Some(hi) = self.max.filter(|&hi| n > hi) {
            return Err(ArgumentError::Value(format!("{} must be <= {hi}", path())));
        }
        Ok(())
    }
}

impl Type {
    /// Inputs cannot define named classes. Recheck the structural bounds on
    /// deserialized plans before any guest source is generated.
    pub fn valid_parameter(&self) -> bool {
        fn valid(ty: &Type, depth: usize) -> bool {
            if depth >= MAX_DEPTH {
                return matches!(ty, Type::Json);
            }
            match ty {
                Type::Integer(b) | Type::Number(b) => b.valid(),
                Type::List { item, bounds } => bounds.valid() && valid(item, depth + 1),
                Type::Map(item) => valid(item, depth + 1),
                Type::Choice { name, values } => {
                    name.is_none()
                        && !values.is_empty()
                        && values.len() <= MAX_CHOICES
                        && values.iter().all(|s| safe_choice(s))
                }
                Type::Union(ts) => {
                    (2..=7).contains(&ts.len())
                        && ts
                            .iter()
                            .all(|t| !matches!(t, Type::Union(_)) && valid(t, depth))
                }
                Type::Record { .. } => false,
                _ => true,
            }
        }
        valid(self, 0)
    }

    /// A typed conversion must be lossless. Check before constructing guest
    /// instances; never discard extra fields or guess types for JSON payloads.
    pub fn check(&self, value: &Value) -> Result<(), String> {
        self.check_at(value, "result").map_err(|e| e.to_string())
    }

    pub fn check_at(&self, value: &Value, path: &str) -> Result<(), ArgumentError> {
        self.validate(value, &|| path.to_owned())
    }

    // Path prefixes may contain very large arbitrary map keys. Build them only
    // on failure, and cap the untrusted segment before formatting a diagnostic.
    fn validate(&self, value: &Value, path: &dyn Fn() -> String) -> Result<(), ArgumentError> {
        use ArgumentError::{Type as WrongType, Value as Invalid};
        match self {
            Self::Json => (),
            Self::Null if value.is_null() => (),
            Self::Bool if value.is_boolean() => (),
            Self::String | Self::Id(_) if value.is_string() => (),
            Self::Choice { values, .. } if value.is_string() => {
                if !values.iter().any(|s| value == s) {
                    return Err(Invalid(format!("{}: expected one of {values:?}", path())));
                }
            }
            Self::Integer(bounds) if value.is_i64() || value.is_u64() => {
                bounds.check(value.as_f64().unwrap(), path)?
            }
            Self::Number(bounds) if value.is_number() => {
                bounds.check(value.as_f64().unwrap(), path)?
            }
            Self::List { item, bounds } if value.is_array() => {
                let items = value.as_array().unwrap();
                bounds.check(items.len() as f64, path)?;
                if **item != Self::Json {
                    for (i, v) in items.iter().enumerate() {
                        item.validate(v, &|| format!("{}[{i}]", path()))?;
                    }
                }
            }
            Self::Map(item) if value.is_object() => {
                if **item != Self::Json {
                    for (k, v) in value.as_object().unwrap() {
                        item.validate(v, &|| format!("{}.{k:.128}", path()))?;
                    }
                }
            }
            Self::Record { fields, .. } if value.is_object() => {
                let obj = value.as_object().unwrap();
                for field in fields {
                    let key = &field.wire;
                    if let Some(v) = obj.get(key) {
                        field.ty.validate(v, &|| format!("{}.{key}", path()))?;
                    } else if field.required {
                        return Err(WrongType(format!(
                            "{}.{key}: missing required field",
                            path()
                        )));
                    }
                }
                if let Some(key) = obj.keys().find(|k| !fields.iter().any(|f| &f.wire == *k)) {
                    return Err(WrongType(format!(
                        "{}.{key:.128}: unexpected field",
                        path()
                    )));
                }
            }
            Self::Union(ts) => {
                if let [t, Self::Null] = ts.as_slice() {
                    if !value.is_null() {
                        t.validate(value, path)?;
                    }
                } else if !ts.iter().any(|t| t.validate(value, path).is_ok()) {
                    return Err(WrongType(format!("{}: no matching alternative", path())));
                }
            }
            _ => return Err(WrongType(format!("Invalid type for {}", path()))),
        }
        Ok(())
    }
}
