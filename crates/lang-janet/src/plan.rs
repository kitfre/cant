use crate::{field_keyword, help, vocabulary, Type};
use cant_host::capabilities::register_builtin_capabilities;
use cant_host::capability::{Arguments, CallShape, CapabilityCatalog, CapabilityMeta};
use cant_protocol::runner::Bindings;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    sync::LazyLock,
};

/// A wire descriptor contains neither Janet source nor result types. The
/// worker reconstructs all public names, help and trusted result schemas.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct Descriptor {
    path: Vec<String>,
    incarnation: u64,
    pub(super) call: Call,
    result_key: String,
    pub(super) description: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) enum Call {
    Single(Type),
    Spread,
    Fields {
        positional: usize,
        fields: Vec<Slot>,
    },
    Argv {
        head: String,
        options: Vec<Slot>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Slot {
    pub wire: String,
    pub keyword: String,
    pub required: bool,
    pub ty: Type,
}

impl Call {
    fn project(meta: &CapabilityMeta) -> Self {
        if meta.arguments == Arguments::Spread {
            return Self::Spread;
        }
        // Do not manufacture a Janet keyword interface from arbitrary JSON
        // property names. Preserve the complete wire argument in one slot.
        if !vocabulary::reviewed(&meta.api_path) {
            return Self::Single(meta.single_type());
        }
        let CallShape::Object { positional, fields } = meta.call_shape() else {
            return Self::Single(meta.single_type());
        };
        let mut fields: Vec<_> = fields
            .into_iter()
            .map(|field| Slot {
                wire: field.name.to_owned(),
                keyword: field_keyword(field.keyword.unwrap_or(field.name)),
                required: field.required,
                ty: meta.parameter_type(&field),
            })
            .collect();
        fields.sort_by_key(|f| {
            positional
                .iter()
                .position(|p| p == &f.wire)
                .unwrap_or(positional.len())
        });
        if let Some(head) = vocabulary::argv_head(&meta.api_path) {
            if positional != [head, "args"] {
                return Self::Single(meta.single_type());
            }
            return Self::Argv {
                head: head.into(),
                options: fields.split_off(2),
            };
        }
        Self::Fields {
            positional: positional.len(),
            fields,
        }
    }
}

const MAX_DESCRIPTION: usize = 2048;

impl Descriptor {
    pub(super) fn project(meta: &CapabilityMeta, incarnation: u64) -> Self {
        let description = meta
            .description
            .chars()
            .filter(|c| !c.is_control())
            .take(MAX_DESCRIPTION)
            .collect();
        Self {
            path: meta.api_path.clone(),
            incarnation,
            call: Call::project(meta),
            result_key: meta.result_key(),
            description,
        }
    }

    pub(super) fn render(self) -> CheckedBinding {
        let name = vocabulary::name(&self.path);
        let result = Type::result(&self.path, &self.result_key);
        let signature = help::signature(&name, &self.call, result);
        let doc = help::document(&signature, &self.path, &self.description, result);
        CheckedBinding {
            descriptor: self,
            name,
            signature,
            doc,
        }
    }

    fn valid(&self) -> bool {
        if !vocabulary::valid_path(&self.path)
            || self.description.chars().count() > MAX_DESCRIPTION
            || self.description.chars().any(char::is_control)
            || self.result_key.len() != 64
            || !self.result_key.bytes().all(|c| c.is_ascii_hexdigit())
        {
            return false;
        }
        if let Some((call, key)) = BUILTINS.get(&self.path) {
            return self.incarnation == 0 && &self.call == call && &self.result_key == key;
        }
        // An external registration must never borrow a builtin spelling,
        // define a class or impersonate an immutable route.
        self.incarnation != 0
            && !vocabulary::reviewed(&self.path)
            && match &self.call {
                Call::Single(ty) => ty.valid_parameter(),
                Call::Spread => true,
                _ => false,
            }
    }
}

// Validate builtin layouts against this worker's actual Rust contracts, not
// just the number of fields in an otherwise plausible deserialized layout.
static BUILTINS: LazyLock<HashMap<Vec<String>, (Call, String)>> = LazyLock::new(|| {
    let catalog = CapabilityCatalog::new();
    register_builtin_capabilities(&catalog);
    catalog
        .list()
        .into_iter()
        .map(|cap| {
            let meta = cap.meta();
            (
                meta.api_path.clone(),
                (Call::project(meta), meta.result_key()),
            )
        })
        .collect()
});

/// Complete registry identity. Workers must retire a serial if this changes,
/// even when the new provider has exactly the same name and wire schema.
#[derive(Debug, Clone, PartialEq)]
pub struct CheckedBinding {
    pub(super) descriptor: Descriptor,
    name: String,
    signature: String,
    doc: String,
}

impl CheckedBinding {
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn path(&self) -> &[String] {
        &self.descriptor.path
    }
    pub fn incarnation(&self) -> u64 {
        self.descriptor.incarnation
    }
    pub fn signature(&self) -> &str {
        &self.signature
    }
    pub fn doc(&self) -> &str {
        &self.doc
    }
    pub(super) fn result_type(&self) -> &'static Type {
        Type::result(self.path(), &self.descriptor.result_key)
    }

    pub fn describe(&self) -> Value {
        json!({
            "name": self.name, "kind": "binding", "origin": "builtin", "initialized": true,
            "provenance": "capability-catalog", "apiPath": self.path().join("."),
            "signature": self.signature, "doc": self.doc,
        })
    }
}

/// All-or-nothing: no names should be published before this returns success.
pub fn validate_snapshot(snapshot: &Bindings) -> Result<Vec<CheckedBinding>, String> {
    let rows = snapshot
        .language_bindings
        .as_array()
        .ok_or("expected Janet descriptors")?;
    if rows.len() != snapshot.api_paths.len() || rows.len() > 4096 {
        return Err("invalid Janet descriptor count".into());
    }
    let mut names = HashSet::new();
    let mut spread = snapshot.spread_api_paths.iter();
    let mut bindings = Vec::with_capacity(rows.len());
    for (path, row) in snapshot.api_paths.iter().zip(rows) {
        let descriptor =
            Descriptor::deserialize(row).map_err(|e| format!("invalid Janet descriptor: {e}"))?;
        if &descriptor.path != path
            || !descriptor.valid()
            || (descriptor.call == Call::Spread && spread.next() != Some(path))
        {
            return Err("inconsistent Janet binding contract".into());
        }
        let binding = descriptor.render();
        if !names.insert(binding.name.clone()) {
            return Err("duplicate Janet binding".into());
        }
        bindings.push(binding);
    }
    if spread.next().is_some() {
        return Err("unexpected Janet spread path".into());
    }
    Ok(bindings)
}
