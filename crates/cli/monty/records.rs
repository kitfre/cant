//! The class bank belongs to one VM. Guest-visible names can be rebound; only
//! UUIDs observed during trusted bootstrap can confer a wire schema.
use cant_lang_monty::sdk::{Bank, Field};
use monty_types::{
    unstable::{child, node, MontyNode},
    BuiltinsFunctions, MontyObject, MontyType, MontyUuid,
};
use std::{collections::BTreeMap, io};

#[derive(Default)]
pub struct Records {
    classes: BTreeMap<String, MontyObject>,
    layouts: BTreeMap<MontyUuid, Vec<Field>>,
}

impl Records {
    pub fn new(bank: &Bank, samples: &MontyObject) -> io::Result<Self> {
        let mut records = Self::default();
        let samples = samples.as_ref();
        let MontyNode::Tuple(ids) = node(samples) else {
            return Err(io::Error::other("Expected SDK class samples"));
        };
        if ids.len() != bank.records.len() {
            return Err(io::Error::other("Incomplete SDK class bank"));
        }
        for ((name, fields), id) in bank.records.iter().zip(ids) {
            let MontyNode::ClassInstance { class_type, .. } = node(child(samples, *id)) else {
                return Err(io::Error::other("Expected SDK record instance"));
            };
            let class = child(samples, *class_type);
            let MontyNode::ClassType(info) = node(class) else {
                unreachable!()
            };
            if info.host_defined
                || !info.is_dataclass
                || !info.attrs.is_empty()
                || info.name != *name
                || records.layouts.contains_key(&info.id)
                || fields.iter().any(|field| field.name == MISSING)
            {
                return Err(io::Error::other(format!("Invalid SDK class: {name}")));
            }
            records.classes.insert(name.clone(), class.to_owned());
            records.layouts.insert(info.id, fields.clone());
        }
        Ok(records)
    }

    pub fn fields(&self, id: MontyUuid) -> Option<&[Field]> {
        self.layouts.get(&id).map(Vec::as_slice)
    }

    pub fn class(&self, name: &str) -> Result<(&MontyObject, &[Field]), String> {
        let class = self
            .classes
            .get(name)
            .ok_or_else(|| format!("Unregistered SDK record: {name}"))?;
        let MontyNode::ClassType(info) = node(class.as_ref()) else {
            unreachable!()
        };
        Ok((class, &self.layouts[&info.id]))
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

/// Host-provided absence metadata, only for optional fields accepting null.
pub const MISSING: &str = "_cant_missing";
