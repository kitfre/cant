//! The class bank belongs to one VM. Guest-visible names can be rebound; only
//! UUIDs observed during trusted bootstrap can confer a wire schema.
use cant_lang_monty::sdk::{Bank, Field};
use monty_types::{
    unstable::{child, node, MontyNode},
    BuiltinsFunctions, MontyObject, MontyType, MontyUuid, ObjectRef,
};
use std::{collections::BTreeMap, io};

#[derive(Default)]
pub struct Records {
    classes: BTreeMap<String, MontyObject>,
    layouts: BTreeMap<MontyUuid, Layout>,
}

pub enum Layout {
    Sdk(Vec<Field>),
    // The owning mount's kinds for a preview role; empty for data roles.
    Mounted { preview_kinds: Vec<String> },
}

impl Records {
    pub fn new(bank: &Bank, samples: &MontyObject) -> io::Result<Self> {
        let mut records = Self::default();
        records.extend(bank, samples)?;
        Ok(records)
    }

    pub fn extend(&mut self, bank: &Bank, samples: &MontyObject) -> io::Result<()> {
        let samples = samples.as_ref();
        let MontyNode::Tuple(ids) = node(samples) else {
            return Err(io::Error::other("Expected SDK class samples"));
        };
        if ids.len() != bank.records.len() {
            return Err(io::Error::other("Incomplete SDK class bank"));
        }
        for ((name, fields), id) in bank.records.iter().zip(ids) {
            let (class, uuid) = sample_class(child(samples, *id), name)?;
            if self.classes.contains_key(name)
                || self.layouts.contains_key(&uuid)
                || fields.iter().any(|field| field.name == MISSING)
            {
                return Err(io::Error::other(format!("Invalid SDK class: {name}")));
            }
            self.classes.insert(name.clone(), class.to_owned());
            self.layouts.insert(uuid, Layout::Sdk(fields.clone()));
        }
        Ok(())
    }

    pub fn register_mounted(
        &mut self,
        name: &str,
        sample: ObjectRef<'_>,
        preview_kinds: &[String],
    ) -> io::Result<()> {
        let (_, uuid) = sample_class(sample, name)?;
        if self.layouts.contains_key(&uuid) || mounted_payload(sample).is_none() {
            return Err(io::Error::other(format!("Invalid mounted class: {name}")));
        }
        self.layouts.insert(
            uuid,
            Layout::Mounted {
                preview_kinds: preview_kinds.to_vec(),
            },
        );
        Ok(())
    }

    pub fn layout(&self, instance: ObjectRef<'_>) -> Option<&Layout> {
        let (_, uuid) = dataclass(instance)?;
        self.layouts.get(&uuid)
    }

    pub fn class(&self, name: &str) -> Result<(&MontyObject, &[Field]), String> {
        let class = self
            .classes
            .get(name)
            .ok_or_else(|| format!("Unregistered SDK record: {name}"))?;
        let MontyNode::ClassType(info) = node(class.as_ref()) else {
            unreachable!()
        };
        let Layout::Sdk(fields) = &self.layouts[&info.id] else {
            unreachable!()
        };
        Ok((class, fields))
    }

    // Inject fresh originals on every refresh, even when public module
    // attributes or builtins have been shadowed since the previous feed.
    pub fn types(&self) -> MontyObject {
        use MontyType::{Bool, Dict, Float, Int, List, Object, Str, Tuple, Type};
        let builtins = [
            ("object", Object),
            ("str", Str),
            ("int", Int),
            ("float", Float),
            ("bool", Bool),
            ("list", List),
            ("dict", Dict),
            ("tuple", Tuple),
            ("type", Type),
        ]
        .into_iter()
        .map(|(name, ty)| (MontyObject::string(name), MontyObject::type_object(ty)));
        let id = (
            MontyObject::string("id"),
            MontyObject::builtin_function(BuiltinsFunctions::Id),
        );
        let classes = self
            .classes
            .iter()
            .map(|(name, class)| (MontyObject::string(name), class.clone()));
        MontyObject::dict(builtins.chain([id]).chain(classes))
    }
}

fn dataclass(instance: ObjectRef<'_>) -> Option<(ObjectRef<'_>, MontyUuid)> {
    let MontyNode::ClassInstance { class_type, .. } = node(instance) else {
        return None;
    };
    let class = child(instance, *class_type);
    let MontyNode::ClassType(info) = node(class) else {
        return None;
    };
    (!info.host_defined && info.is_dataclass && info.attrs.is_empty()).then_some((class, info.id))
}

fn sample_class<'a>(sample: ObjectRef<'a>, name: &str) -> io::Result<(ObjectRef<'a>, MontyUuid)> {
    dataclass(sample)
        .filter(|_| sample.type_name() == name)
        .ok_or_else(|| io::Error::other(format!("Invalid record sample: {name}")))
}

pub fn mounted_payload(instance: ObjectRef<'_>) -> Option<ObjectRef<'_>> {
    let MontyNode::ClassInstance { attrs, .. } = node(instance) else {
        return None;
    };
    let [(key, value)] = attrs.as_slice() else {
        return None;
    };
    let payload = child(instance, *value);
    (child(instance, *key).as_str() == Some("payload")
        && matches!(node(payload), MontyNode::Dict(_)))
    .then_some(payload)
}

/// Host-provided absence metadata, only for optional fields accepting null.
pub const MISSING: &str = "_cant_missing";
