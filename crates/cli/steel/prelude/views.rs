//! Snapshot constructors. Validate borrowed Steel values (including manually built
//! children) rather than expanding shared rows or subtrees into an unbounded JSON tree.
use crate::{json, wire::MAX_VALUE};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    io,
};
use steel::{
    gc::Gc,
    rvals::{Result, SteelHashMap},
    steel_vm::engine::Engine,
    SteelVal,
};

const VIEW: &str = "kea.view/v1";
const VARIANT: &str = "kea.variant/v1";
const DATA: &str = "kea.data/v1";
const MAX_VARIANTS: usize = 8;
const MAX_NODES: usize = 128;
const MAX_FIELDS: usize = 32;
const MAX_ROWS: usize = 1000;
const MAX_DEPTH: usize = 12;
const STYLE_ENUMS: &[(&str, &[&str])] = &[
    (
        "tone",
        &["mint", "sky", "amber", "lavender", "soft", "white"],
    ),
    ("align", &["left", "center", "right"]),
    ("border", &["plain", "round", "double"]),
];

pub(super) fn install(engine: &mut Engine) {
    for &(name, signature) in CONSTRUCTORS {
        crate::register(engine, &format!("view/{name}"), move |args| {
            construct(name, args, signature)
        });
    }
}

const CONSTRUCTORS: &[(&str, &str)] = &[
    ("column", "child ..."),
    ("row", "child ..."),
    ("frame", "title child"),
    ("viewport", "child #:width width #:height height"),
    ("variant", "id label child"),
    ("variants", "variant ..."),
    ("grid", "columns child ..."),
    ("spacer", "lines"),
    ("progress", "label value max [#:id id]"),
    ("binding", "key revision"),
    (
        "button",
        "label [#:id id (#:target variant | #:ask #t | #:adjust deltas | #:compute binding [#:data key])]",
    ),
    ("toggle", "label #:id id #:checked bool"),
    (
        "style",
        "child [#:tone tone] [#:align align] [#:bold bool] [#:border border]",
    ),
    ("heading", "text"),
    ("text", "text"),
    ("metric", "label value"),
    ("data", "rows #:key field [#:id id]"),
    ("table", "data [#:columns fields]"),
    ("bar-chart", "data #:x field #:y field"),
];

pub(crate) fn view_payload(value: &SteelVal) -> Option<Value> {
    tagged(value, VIEW)?;
    Check::default().view(value, 1).ok()?;
    let payload = json::to_json(value).ok()?;
    let valid = match payload["variants"].as_array() {
        Some(variants) => variants.iter().all(|v| linked(&v["child"], variants)),
        None => linked(&payload, &[]),
    };
    valid.then_some(payload)
}

// Only a complete, structurally checked snapshot can resolve forward references.
// Each variant has its own ID space; only navigation spans screens.
fn linked(root: &Value, variants: &[Value]) -> bool {
    let mut ids = HashMap::new();
    let mut uses = HashSet::new();
    let mut adjusted = Vec::new();
    let mut pending = vec![root];
    while let Some(node) = pending.pop() {
        pending.extend(node.get("child"));
        if let Some(children) = node["children"].as_array() {
            pending.extend(children);
        }
        if let Some(id) = node["id"].as_str() {
            if ids.insert(id, node).is_some() {
                return false;
            }
        }
        let data = &node["data"];
        if let Some(id) = data["id"].as_str() {
            // One table and one chart may share exactly the same keyed rows.
            if !uses.insert((id, node["type"].as_str()))
                || ids.insert(id, data).is_some_and(|prior| prior != data)
            {
                return false;
            }
        }
        if let Some(target) = node.get("target") {
            if !variants.iter().any(|v| &v["id"] == target) {
                return false;
            }
        }
        if let Some(deltas) = node["adjust"].as_object() {
            adjusted.extend(deltas.keys());
        }
    }
    adjusted.into_iter().all(|id| {
        ids.get(id.as_str())
            .is_some_and(|v| v["type"] == "progress")
    })
}

fn tagged<'a>(value: &'a SteelVal, kind: &str) -> Option<&'a SteelHashMap> {
    let SteelVal::HashMapV(map) = value else {
        return None;
    };
    // The largest node (style) has seven fields.
    match map.get(&string("kind"))? {
        SteelVal::StringV(s) if s.as_str() == kind && map.len() <= 7 => Some(map),
        _ => None,
    }
}

fn string(s: &str) -> SteelVal {
    SteelVal::StringV(s.into())
}

fn selector(value: &SteelVal) -> Result<SteelVal> {
    match value {
        SteelVal::SymbolV(s) if s.starts_with("#:") => {
            Err(json::argument_error("missing view selector after keyword"))
        }
        _ => super::key(value),
    }
}

fn dataset(value: &SteelVal) -> Result<SteelVal> {
    if value.list().is_some() {
        super::object(&[string("kind"), string(DATA), string("rows"), value.clone()])
    } else {
        Ok(value.clone())
    }
}

fn children(name: &str, values: &[SteelVal]) -> Result<SteelVal> {
    if values.is_empty() || values.len() >= MAX_NODES {
        return Err(json::argument_error(format!(
            "view/{name} requires children (maximum {MAX_NODES} nodes including root)"
        )));
    }
    Ok(SteelVal::ListV(values.to_vec().into()))
}

fn construct(name: &str, args: &[SteelVal], signature: &str) -> Result<SteelVal> {
    use SteelVal::SymbolV as Sym;
    let invalid = || json::argument_error(format!("expected (view/{name} {signature})"));
    let mut fields = steel::HashMap::new();
    let mut set = |key, value| {
        fields.insert(string(key), value);
    };
    match name {
        "binding" => (), // Plain state data, not a tagged view.
        "data" => set("kind", string(DATA)),
        "variant" => set("kind", string(VARIANT)),
        _ => {
            set("kind", string(VIEW));
            set("type", string(name));
        }
    }
    match (name, args) {
        ("binding", [key, revision]) => {
            set("key", key.clone());
            set("revision", revision.clone());
        }
        ("column" | "row", values) => set("children", children(name, values)?),
        ("grid", [columns, values @ ..]) => {
            set("columns", columns.clone());
            set("children", children(name, values)?);
        }
        ("frame", [title, child]) => {
            set("title", title.clone());
            set("child", child.clone());
        }
        ("viewport", [child, Sym(a), first, Sym(b), second]) => {
            let (width, height) = match (a.as_str(), b.as_str()) {
                ("#:width", "#:height") => (first, second),
                ("#:height", "#:width") => (second, first),
                _ => return Err(invalid()),
            };
            set("child", child.clone());
            set("width", width.clone());
            set("height", height.clone());
        }
        ("variant", [id, label, child]) => {
            set("id", id.clone());
            set("label", label.clone());
            set("child", child.clone());
        }
        ("variants", values) => {
            if !(1..=MAX_VARIANTS).contains(&values.len()) {
                return Err(json::argument_error(
                    "view/variants requires 1 to 8 variants",
                ));
            }
            set("variants", SteelVal::ListV(values.to_vec().into()));
        }
        ("spacer", [lines]) => set("lines", lines.clone()),
        ("progress", [label, value, max, options @ ..]) => {
            set("label", label.clone());
            set("value", value.clone());
            set("max", max.clone());
            match options {
                [] => (),
                [Sym(k), id] if k.as_str() == "#:id" => set("id", id.clone()),
                _ => return Err(invalid()),
            }
        }
        ("style" | "button" | "toggle" | "data", [first, options @ ..]) => {
            match name {
                "style" => set("child", first.clone()),
                "data" => set("rows", first.clone()),
                _ => set("label", first.clone()),
            }

            let (pairs, rest) = options.as_chunks::<2>();
            if !rest.is_empty() {
                return Err(invalid());
            }
            for [key, value] in pairs {
                let Sym(keyword) = key else {
                    return Err(invalid());
                };
                let key = keyword.strip_prefix("#:").ok_or_else(invalid)?;
                let value = match (name, key) {
                    ("style", "bold")
                    | ("button", "id" | "target" | "ask" | "adjust" | "compute" | "data")
                    | ("toggle", "id" | "checked")
                    | ("data", "id") => value.clone(),
                    ("style", key) if STYLE_ENUMS.iter().any(|&(name, _)| name == key) => {
                        selector(value)?
                    }
                    ("data", "key") => selector(value)?,
                    _ => return Err(invalid()),
                };

                if fields.insert(string(key), value).is_some() {
                    return Err(json::argument_error(format!(
                        "duplicate view/{name} #:{key}"
                    )));
                }
            }
        }
        ("heading" | "text", [text]) => set("text", text.clone()),
        ("metric", [label, value]) => {
            set("label", label.clone());
            set("value", value.clone());
        }
        ("table", [data]) => set("data", dataset(data)?),
        ("table", [data, Sym(k), columns]) if k.as_str() == "#:columns" => {
            let names = columns
                .list_or_else(|| json::type_error("view/table #:columns", "a list", columns))?;
            if names.len() > MAX_FIELDS {
                return Err(json::argument_error("view/table allows at most 32 columns"));
            }
            let names = names.iter().map(selector).collect::<Result<Vec<_>>>()?;
            set("columns", SteelVal::ListV(names.into()));
            set("data", dataset(data)?);
        }
        ("bar-chart", [data, Sym(a), first, Sym(b), second]) => {
            let (x, y) = match (a.as_str(), b.as_str()) {
                ("#:x", "#:y") => (first, second),
                ("#:y", "#:x") => (second, first),
                _ => return Err(invalid()),
            };
            set("x", selector(x)?);
            set("y", selector(y)?);
            set("data", dataset(data)?);
        }
        _ => return Err(invalid()),
    }
    if name == "data" && !fields.contains_key(&string("key")) {
        return Err(invalid());
    }
    let value = SteelVal::HashMapV(Gc::new(fields).into());
    let mut check = Check::default();
    match name {
        "binding" => {
            check.binding(&value)?;
        }
        "data" => check.data(&value, &[])?,
        "variant" => {
            check.variant(&value, 1)?;
        }
        _ => check.view(&value, 1)?,
    }
    Ok(value)
}

// Count compact JSON bytes, including escapes, without allocating encoded strings.
#[derive(Default)]
struct Check {
    bytes: usize,
    nodes: usize,
}

impl io::Write for Check {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes += bytes.len();
        if self.bytes > MAX_VALUE {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn too_large() -> steel::rerrs::SteelErr {
    json::argument_error("view exceeds 256 KiB of encoded JSON")
}

fn field<'a>(map: &'a SteelHashMap, key: &str) -> Result<&'a SteelVal> {
    map.get(&string(key))
        .ok_or_else(|| json::argument_error(format!("view is missing {key}")))
}

fn valid_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn number(value: &SteelVal) -> bool {
    matches!(value, SteelVal::IntV(_) | SteelVal::NumV(_))
}

#[derive(Clone, Copy, PartialEq)]
enum Role {
    Column,
    X,
    Y,
}

#[derive(PartialEq, Eq, Hash)]
enum RowKey<'a> {
    Text(&'a str),
    Integer(isize),
}

impl Check {
    fn encoded(&mut self, value: impl serde::Serialize) -> Result<()> {
        serde_json::to_writer(self, &value).map_err(|_| too_large())
    }

    fn text<'a>(&mut self, what: &str, value: &'a SteelVal) -> Result<&'a str> {
        let SteelVal::StringV(text) = value else {
            return Err(json::type_error(what, "a string", value));
        };
        if text.len() > MAX_VALUE - self.bytes {
            return Err(too_large());
        }
        self.encoded(text.as_str())?;
        Ok(text.as_str())
    }

    fn name(&mut self, value: &SteelVal) -> Result<()> {
        if self.text("view field", value)?.trim().is_empty() {
            return Err(json::argument_error("view field names must not be blank"));
        }
        Ok(())
    }

    fn nonblank(&mut self, map: &SteelHashMap, key: &str) -> Result<()> {
        if self.text(key, field(map, key)?)?.trim().is_empty() {
            return Err(json::argument_error(format!("view {key} must be nonblank")));
        }
        Ok(())
    }

    fn integer(&mut self, map: &SteelHashMap, key: &str, min: isize, max: isize) -> Result<isize> {
        match field(map, key)? {
            SteelVal::IntV(n) if (min..=max).contains(n) => {
                self.encoded(n)?;
                Ok(*n)
            }
            _ => Err(json::argument_error(format!(
                "view {key} must be an exact integer in {min}..={max}"
            ))),
        }
    }

    fn boolean(&mut self, what: &str, value: &SteelVal) -> Result<()> {
        let SteelVal::BoolV(flag) = value else {
            return Err(json::type_error(what, "a boolean", value));
        };
        self.encoded(flag)
    }

    fn style(&mut self, map: &SteelHashMap) -> Result<usize> {
        let mut count = 0;
        for &(key, choices) in STYLE_ENUMS {
            if let Some(value) = map.get(&string(key)) {
                if !choices.contains(&self.text(key, value)?) {
                    return Err(json::argument_error(format!(
                        "view/style #:{key} must be one of {}",
                        choices.join(", ")
                    )));
                }
                count += 1;
            }
        }
        if let Some(value) = map.get(&string("bold")) {
            self.boolean("view/style #:bold", value)?;
            count += 1;
        }
        if count == 0 {
            return Err(json::argument_error(
                "view/style requires at least one option",
            ));
        }
        Ok(count)
    }

    // Brackets/braces, separators, and one colon per object member.
    fn container(&mut self, length: usize, colons: usize) -> Result<()> {
        self.bytes += 2 + length.saturating_sub(1) + colons;
        if self.bytes > MAX_VALUE {
            return Err(too_large());
        }
        Ok(())
    }

    fn record<'a>(&mut self, value: &'a SteelVal, kind: &str) -> Result<&'a SteelHashMap> {
        let map = tagged(value, kind)
            .ok_or_else(|| json::argument_error(format!("expected a {kind} record")))?;
        self.container(map.len(), map.len())?;
        for key in map.keys() {
            self.name(key)?;
        }
        self.encoded(kind)?;
        Ok(map)
    }

    fn node<'a>(
        &mut self,
        value: &'a SteelVal,
        kind: &str,
        depth: usize,
    ) -> Result<&'a SteelHashMap> {
        self.nodes += 1;
        if depth > MAX_DEPTH || self.nodes > MAX_NODES {
            return Err(json::argument_error("view exceeds 128 nodes or depth 12"));
        }
        self.record(value, kind)
    }

    fn id<'a>(&mut self, what: &str, value: &'a SteelVal) -> Result<&'a str> {
        let id = self.text(what, value)?;
        if !valid_id(id) {
            return Err(json::argument_error(format!(
                "{what} must be 1 to 64 ASCII letters, digits, '_' or '-'"
            )));
        }
        Ok(id)
    }

    fn adjust(&mut self, value: &SteelVal) -> Result<()> {
        let SteelVal::HashMapV(deltas) = value else {
            return Err(json::type_error("view/button #:adjust", "a record", value));
        };
        if !(1..=8).contains(&deltas.len()) {
            return Err(json::argument_error(
                "view/button #:adjust requires 1 to 8 meters",
            ));
        }
        self.container(deltas.len(), deltas.len())?;
        for (id, delta) in deltas.iter() {
            self.id("view/button meter id", id)?;
            match delta {
                SteelVal::IntV(n) if *n != 0 && (-1_000_000..=1_000_000).contains(n) => {
                    self.encoded(n)?
                }
                _ => {
                    return Err(json::argument_error(
                        "view/button deltas must be nonzero exact integers in -1000000..=1000000",
                    ))
                }
            }
        }
        Ok(())
    }

    fn room_key<'a>(&mut self, what: &str, value: &'a SteelVal) -> Result<&'a str> {
        let key = self.text(what, value)?;
        if !key.strip_prefix("room/").is_some_and(valid_id) {
            return Err(json::argument_error(format!(
                "{what} must be room/ followed by a valid ID"
            )));
        }
        Ok(key)
    }

    fn binding<'a>(&mut self, value: &'a SteelVal) -> Result<&'a str> {
        let SteelVal::HashMapV(map) = value else {
            return Err(json::type_error(
                "view/button #:compute",
                "a binding record",
                value,
            ));
        };
        if map.len() != 2 {
            return Err(json::argument_error(
                "view/binding requires only key and revision",
            ));
        }
        self.container(map.len(), map.len())?;
        for key in map.keys() {
            self.name(key)?;
        }
        let key = self.room_key("view/binding key", field(map, "key")?)?;
        self.integer(map, "revision", 1, 9_007_199_254_740_991)?;
        Ok(key)
    }

    fn button(&mut self, map: &SteelHashMap) -> Result<usize> {
        self.nonblank(map, "label")?;
        let data = map.get(&string("data"));
        let actions = (
            map.get(&string("target")),
            map.get(&string("ask")),
            map.get(&string("adjust")),
            map.get(&string("compute")),
            data,
        );
        match actions {
            (None, None, None, None, None) if !map.contains_key(&string("id")) => return Ok(3),
            (Some(target), None, None, None, None) => {
                self.id("view/button target", target)?;
            }
            (None, Some(SteelVal::BoolV(true)), None, None, None) => self.encoded(true)?,
            (None, None, Some(deltas), None, None) => self.adjust(deltas)?,
            (None, None, None, Some(binding), data) => {
                let key = self.binding(binding)?;
                if let Some(value) = data {
                    if self.room_key("view/button #:data", value)? == key {
                        return Err(json::argument_error(
                            "view/button #:data must differ from the #:compute key",
                        ));
                    }
                }
            }
            _ => {
                return Err(json::argument_error(
                    "view/button requires #:id and exactly one of #:target, #:ask #t, #:adjust or #:compute [#:data key]",
                ))
            }
        }
        self.id("view/button id", field(map, "id")?)?;
        Ok(5 + usize::from(data.is_some()))
    }

    fn variant<'a>(&mut self, value: &'a SteelVal, depth: usize) -> Result<&'a str> {
        let map = self.node(value, VARIANT, depth)?;
        let id = self.id("view/variant id", field(map, "id")?)?;
        self.nonblank(map, "label")?;
        self.view(field(map, "child")?, depth + 1)?;
        if map.len() != 4 {
            return Err(json::argument_error("unknown field on view/variant"));
        }
        Ok(id)
    }

    fn view(&mut self, value: &SteelVal, depth: usize) -> Result<()> {
        let map = self.node(value, VIEW, depth)?;
        let kind = self.text("view type", field(map, "type")?)?;
        let fields = match kind {
            "frame" => {
                self.nonblank(map, "title")?;
                self.view(field(map, "child")?, depth + 1)?;
                4
            }
            "viewport" => {
                self.integer(map, "width", 8, 240)?;
                self.integer(map, "height", 2, 100)?;
                self.view(field(map, "child")?, depth + 1)?;
                5
            }
            "variants" => {
                if depth != 1 {
                    return Err(json::argument_error("view/variants must be the root"));
                }
                let variants = field(map, "variants")?
                    .list()
                    .filter(|v| (1..=MAX_VARIANTS).contains(&v.len()))
                    .ok_or_else(|| {
                        json::argument_error("view/variants requires 1 to 8 variants")
                    })?;
                self.container(variants.len(), 0)?;
                let mut ids = HashSet::new();
                for variant in variants.iter() {
                    if !ids.insert(self.variant(variant, depth + 1)?) {
                        return Err(json::argument_error("duplicate view/variant id"));
                    }
                }
                3
            }
            "style" => {
                let options = self.style(map)?;
                self.view(field(map, "child")?, depth + 1)?;
                3 + options
            }
            "spacer" => {
                self.integer(map, "lines", 1, 4)?;
                3
            }
            "progress" => {
                self.nonblank(map, "label")?;
                let max = self.integer(map, "max", 1, 1_000_000)?;
                self.integer(map, "value", 0, max)?;
                if let Some(id) = map.get(&string("id")) {
                    self.id("view/progress id", id)?;
                    6
                } else {
                    5
                }
            }
            "button" => self.button(map)?,
            "toggle" => {
                self.nonblank(map, "label")?;
                self.id("view/toggle id", field(map, "id")?)?;
                self.boolean("view/toggle #:checked", field(map, "checked")?)?;
                5
            }
            "column" | "row" | "grid" => {
                if kind == "grid" {
                    self.integer(map, "columns", 1, 6)?;
                }
                let children = field(map, "children")?
                    .list()
                    .filter(|v| !v.is_empty() && v.len() < MAX_NODES)
                    .ok_or_else(|| {
                        json::argument_error(
                            "view requires a nonempty list of children (128 nodes maximum)",
                        )
                    })?;
                self.container(children.len(), 0)?;
                for child in children.iter() {
                    self.view(child, depth + 1)?;
                }
                3 + usize::from(kind == "grid")
            }
            "heading" | "text" => {
                self.text("view text", field(map, "text")?)?;
                3
            }
            "metric" => {
                self.text("view/metric label", field(map, "label")?)?;
                let value = field(map, "value")?;
                if number(value) {
                    self.encoded(json::to_json_at(value, "view/metric value")?)?;
                } else if matches!(value, SteelVal::StringV(_)) {
                    self.text("view/metric value", value)?;
                } else {
                    return Err(json::type_error(
                        "view/metric value",
                        "a string or number",
                        value,
                    ));
                }
                4
            }
            "table" => {
                let mut columns = Vec::new();
                if let Some(names) = map.get(&string("columns")) {
                    let names = names
                        .list()
                        .filter(|v| !v.is_empty() && v.len() <= MAX_FIELDS)
                        .ok_or_else(|| {
                            json::argument_error("view/table requires 1 to 32 columns")
                        })?;
                    self.container(names.len(), 0)?;
                    for name in names.iter() {
                        self.name(name)?;
                        if columns.contains(&(name, Role::Column)) {
                            return Err(json::argument_error("duplicate view/table column"));
                        }
                        columns.push((name, Role::Column));
                    }
                }
                self.data(field(map, "data")?, &columns)?;
                3 + usize::from(!columns.is_empty())
            }
            "bar-chart" => {
                let (x, y) = (field(map, "x")?, field(map, "y")?);
                self.name(x)?;
                self.name(y)?;
                self.data(field(map, "data")?, &[(x, Role::X), (y, Role::Y)])?;
                5
            }
            _ => return Err(json::argument_error("unknown view type")),
        };
        if map.len() != fields {
            return Err(json::argument_error("unknown field on view"));
        }
        Ok(())
    }

    fn data(&mut self, value: &SteelVal, selectors: &[(&SteelVal, Role)]) -> Result<()> {
        let data = self.record(value, DATA)?;
        let key = data.get(&string("key"));
        let named = data.get(&string("id"));
        if let Some(id) = named {
            self.id("view/data id", id)?;
            if key.is_none() {
                return Err(json::argument_error("named view/data requires #:key"));
            }
        }
        if let Some(key) = key {
            self.name(key)?;
        }
        let rows = field(data, "rows")?
            .list()
            .ok_or_else(|| json::argument_error("view data requires a list of rows"))?;
        if data.len() != 2 + usize::from(key.is_some()) + usize::from(named.is_some()) {
            return Err(json::argument_error("unknown field on view data"));
        }
        if rows.len() > MAX_ROWS {
            return Err(json::argument_error("view data exceeds 1000 rows"));
        }
        self.container(rows.len(), 0)?;
        let mut keys = HashSet::new();
        let mut first: Option<&SteelHashMap> = None;
        for (index, row) in rows.iter().enumerate() {
            let fail = |message: &str| {
                json::argument_error(format!("view data row {}: {message}", index + 1))
            };
            let SteelVal::HashMapV(row) = row else {
                return Err(fail("expected a record"));
            };
            if !(1..=MAX_FIELDS).contains(&row.len()) {
                return Err(fail("expected 1 to 32 fields"));
            }
            self.container(row.len(), row.len())?;
            let schema = *first.get_or_insert(row);
            for (name, value) in row.iter() {
                self.name(name)?;
                if row.len() != schema.len() || !schema.contains_key(name) {
                    return Err(fail("rows must have the same fields"));
                }
                match value {
                    SteelVal::StringV(_) => {
                        self.text("view data", value)?;
                    }
                    SteelVal::BoolV(_)
                    | SteelVal::IntV(_)
                    | SteelVal::NumV(_)
                    | SteelVal::Custom(_) => {
                        self.encoded(json::to_json_at(value, "view data cell")?)?
                    }
                    _ => {
                        return Err(fail(&format!(
                            "field {} must be a JSON scalar",
                            json::inspect(name)
                        )))
                    }
                }
            }
            let get = |name: &SteelVal| {
                row.get(name)
                    .ok_or_else(|| fail(&format!("missing field {}", json::inspect(name))))
            };
            if let Some(key) = key {
                let id = match get(key)? {
                    SteelVal::StringV(s) if named.is_some() && !valid_id(s.as_str()) => {
                        return Err(fail(
                            "named dataset keys must be ASCII IDs or safe integers",
                        ));
                    }
                    SteelVal::StringV(s) if !s.trim().is_empty() => RowKey::Text(s.as_str()),
                    SteelVal::IntV(n) => RowKey::Integer(*n),
                    _ => return Err(fail("key must be a nonblank string or safe integer")),
                };
                if !keys.insert(id) {
                    return Err(fail(&format!(
                        "duplicate row key in {}",
                        json::inspect(key)
                    )));
                }
            }
            for &(name, role) in selectors {
                let value = get(name)?;
                match role {
                    Role::X if !number(value) && !matches!(value, SteelVal::StringV(_)) => {
                        return Err(fail("bar-chart x must be a string or number"))
                    }
                    Role::Y if !number(value) => return Err(fail("bar-chart y must be a number")),
                    _ => (),
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prelude::tests::{engine, eval};
    use serde_json::json;

    #[test]
    fn views_compose_as_ordinary_functions_and_records() {
        let reserved = cant_lang_steel::catalog::native_reservations();
        for (name, _) in CONSTRUCTORS {
            assert!(
                reserved.contains(&format!("view/{name}")),
                "unreserved: {name}"
            );
        }
        let data = json!({"kind":"kea.data/v1", "key":"id", "rows":[
            {"id":1,"name":"North","score":1.25,"ok":true},
            {"id":"1","name":"South","score":3,"ok":null}
        ]});
        assert_eq!(
            eval(
                r#"
            (define rows (list (obj (id 1) (name "North") (score 1.25) (ok #t))
                               (obj (id "1") (name "South") (score 3) (ok json-null))))
            (define data (view/data rows #:key 'id))
            (view/column (view/heading "Scores")
                         (apply view/row (map view/text (pluck 'name (get data 'rows))))
                         (view/metric "Teams" (length rows))
                         (view/table data #:columns '(score "name"))
                         (view/bar-chart data #:y "score" #:x 'name))
        "#
            ),
            json!({"kind":VIEW, "type":"column", "children":[
                {"kind":VIEW,"type":"heading","text":"Scores"},
                {"kind":VIEW,"type":"row","children":[
                    {"kind":VIEW,"type":"text","text":"North"},
                    {"kind":VIEW,"type":"text","text":"South"}
                ]},
                {"kind":VIEW,"type":"metric","label":"Teams","value":2},
                {"kind":VIEW,"type":"table","data":data,"columns":["score","name"]},
                {"kind":VIEW,"type":"bar-chart","data":data,"x":"name","y":"score"}
            ]})
        );
        assert_eq!(
            eval(
                r#"(list (view/table '())
            (view/bar-chart (list (obj (x 1) (y 2))) #:x 'x #:y 'y)
            (view/data '() #:key "id"))"#
            ),
            json!([
                {"kind":VIEW,"type":"table","data":{"kind":DATA,"rows":[]}},
                {"kind":VIEW,"type":"bar-chart","x":"x","y":"y","data":{"kind":DATA,"rows":[{"x":1,"y":2}]}},
                {"kind":DATA,"key":"id","rows":[]}
            ])
        );
    }

    #[test]
    fn framed_grid_serializes_with_flat_style_and_inert_buttons() {
        let values = engine()
            .compile_and_run_raw_program(
                r#"
            (view/frame "Build"
              (view/style
                (apply view/grid 6 (list (view/progress "Queued" 0 1)
                                         (view/spacer 4)
                                         (view/progress "Ready" 1000000 1000000)
                                         (view/style (view/button "Next") #:bold #f)))
                #:border 'round #:bold #t #:tone 'mint #:align "center"))
        "#,
            )
            .unwrap();
        assert_eq!(
            view_payload(values.last().unwrap()).unwrap(),
            json!({
                "kind":VIEW,"type":"frame","title":"Build","child":{
                    "kind":VIEW,"type":"style","tone":"mint","align":"center","bold":true,"border":"round",
                    "child":{"kind":VIEW,"type":"grid","columns":6,"children":[
                        {"kind":VIEW,"type":"progress","label":"Queued","value":0,"max":1},
                        {"kind":VIEW,"type":"spacer","lines":4},
                        {"kind":VIEW,"type":"progress","label":"Ready","value":1000000,"max":1000000},
                        {"kind":VIEW,"type":"style","bold":false,"child":{
                            "kind":VIEW,"type":"button","label":"Next"
                        }}
                    ]}
                }
            })
        );
    }

    #[test]
    fn interactive_screens_serialize_with_only_declared_fields() {
        let values = engine().compile_and_run_raw_program(r#"
            (define rows (list (obj (item "1") (n 3)) (obj (item 1) (n 5))))
            (define loot (view/data rows #:id "loot" #:key 'item))
            (define scene
              (view/column (view/button "Map" #:target "map" #:id "go")
                           (view/button "Help" #:id "help" #:ask #t)
                           (view/button "Eat" #:adjust (obj (hp 25) (berries -1)) #:id "eat")
                           (view/toggle "Sound" #:checked #f #:id "sfx")
                           (view/progress "Health" 0 100 #:id "hp")
                           (view/progress "Berries" 4 4 #:id "berries")
                           (view/table loot)
                           (view/bar-chart (view/data rows #:key "item" #:id "loot") #:x 'item #:y 'n)))
            (view/variants (view/variant "camp" "Camp" scene) (view/variant "map" "Map" scene))
        "#).unwrap();
        let payload = view_payload(values.last().unwrap()).unwrap();
        let data = json!({"kind":DATA,"id":"loot","key":"item","rows":[{"item":"1","n":3},{"item":1,"n":5}]});
        assert_eq!(
            payload["variants"][0]["child"],
            json!({"kind":VIEW,"type":"column","children":[
                {"kind":VIEW,"type":"button","label":"Map","id":"go","target":"map"},
                {"kind":VIEW,"type":"button","label":"Help","id":"help","ask":true},
                {"kind":VIEW,"type":"button","label":"Eat","id":"eat","adjust":{"hp":25,"berries":-1}},
                {"kind":VIEW,"type":"toggle","label":"Sound","id":"sfx","checked":false},
                {"kind":VIEW,"type":"progress","label":"Health","value":0,"max":100,"id":"hp"},
                {"kind":VIEW,"type":"progress","label":"Berries","value":4,"max":4,"id":"berries"},
                {"kind":VIEW,"type":"table","data":data},
                {"kind":VIEW,"type":"bar-chart","data":data,"x":"item","y":"n"}
            ]})
        );
    }

    #[test]
    fn compute_binding_is_plain_data_reusable_from_state() {
        let mut engine = engine();
        let values = engine
            .compile_and_run_raw_program(r#"(view/binding "room/brew" 12)"#)
            .unwrap();
        let binding = values.last().unwrap();
        assert!(view_payload(binding).is_none());
        let pin = json::to_json(binding).unwrap();
        assert_eq!(pin, json!({"key":"room/brew", "revision":12}));

        engine.register_value("state", json::from_json(&json!({"binding":pin})).unwrap());
        for source in [
            r#"(view/button "Brew" #:id "brew" #:compute (view/binding "room/brew" 12))"#,
            r#"(view/button "Brew" #:compute (get state 'binding) #:id "brew")"#,
        ] {
            let values = engine.compile_and_run_raw_program(source).unwrap();
            assert_eq!(
                view_payload(values.last().unwrap()).unwrap(),
                json!({"kind":VIEW,"type":"button","id":"brew","label":"Brew","compute":pin})
            );
        }
    }

    #[test]
    fn compute_requires_one_strict_shared_function_pin() {
        let mut engine = engine();
        engine
            .compile_and_run_raw_program(
                r#"
            (define pin (view/binding "room/A_0-z" 1))
            (define (run b) (view/button "Run" #:id "go" #:compute b))
            (run (view/binding (string-append "room/" (make-string 64 #\a)) 9007199254740991))
        "#,
            )
            .unwrap();
        for source in [
            r#"(view/binding "room/a")"#,
            r#"(view/binding 'room/a 1)"#,
            r#"(view/binding "a" 1)"#,
            r#"(view/binding "peer/a" 1)"#,
            r#"(view/binding "Room/a" 1)"#,
            r#"(view/binding "room/" 1)"#,
            r#"(view/binding "room/a/b" 1)"#,
            r#"(view/binding "room/é" 1)"#,
            r#"(view/binding (string-append "room/" (make-string 65 #\a)) 1)"#,
            r#"(view/binding "room/a" 0)"#,
            r#"(view/binding "room/a" -1)"#,
            r#"(view/binding "room/a" 1.0)"#,
            r#"(view/binding "room/a" 9007199254740992)"#,
            r#"(view/button "Run" #:compute pin)"#,
            r#"(view/button "Run" #:id "go" #:compute pin #:compute pin)"#,
            r#"(view/button "Run" #:id "go" #:compute pin #:ask #t)"#,
            r#"(view/button "Run" #:id "go" #:compute pin #:target "next")"#,
            r#"(view/button "Run" #:id "go" #:adjust (obj (hp 1)) #:compute pin)"#,
            "(run json-null)",
            "(run (lambda (state) state))",
            r#"(run (obj (key "room/a") (rev 1)))"#,
            r#"(run (hash-insert pin "revision" "1"))"#,
            r#"(run (hash-insert pin "key" "room/a.b"))"#,
            r#"(run (hash-insert pin "source" "ignored"))"#,
            r#"(view/row (hash-insert (run pin) "compute" (hash-insert pin "revision" 0)))"#,
            r#"(view/row (hash-insert (run pin) "source" "ignored"))"#,
        ] {
            assert!(
                engine.compile_and_run_raw_program(source).is_err(),
                "{source}"
            );
        }
    }

    #[test]
    fn compute_data_is_a_flat_key_reusable_with_the_same_pin() {
        let mut engine = engine();
        let pin = json!({"key":"room/refresh", "revision":12});
        let state =
            json!({"binding":pin, "data":{"key":"room/recipes", "revision":13, "value":["tea"]}});
        engine.register_value("state", json::from_json(&state).unwrap());
        for source in [
            r#"(view/button "Refresh" #:id "refresh" #:compute (view/binding "room/refresh" 12) #:data "room/recipes")"#,
            r#"(view/button "Refresh" #:data (get (get state 'data) 'key) #:compute (get state 'binding) #:id "refresh")"#,
        ] {
            let values = engine.compile_and_run_raw_program(source).unwrap();
            assert_eq!(
                view_payload(values.last().unwrap()).unwrap(),
                json!({"kind":VIEW,"type":"button","id":"refresh","label":"Refresh","compute":pin,"data":"room/recipes"})
            );
        }
    }

    #[test]
    fn compute_data_requires_a_distinct_explicit_room_key_and_compute_action() {
        let mut engine = engine();
        engine
            .compile_and_run_raw_program(
                r#"
            (define pin (view/binding "room/run" 1))
            (define (run key) (view/button "Run" #:id "go" #:compute pin #:data key))
            (run (string-append "room/" (make-string 64 #\a)))
            (run "room/A_0-z")
        "#,
            )
            .unwrap();
        for source in [
            "(run json-null)",
            "(run 'room/items)",
            "(run pin)",
            r#"(run "room/run")"#,
            r#"(run "items")"#,
            r#"(run "peer/items")"#,
            r#"(run "room/")"#,
            r#"(run "room/a/b")"#,
            r#"(run "room/é")"#,
            r#"(run (string-append "room/" (make-string 65 #\a)))"#,
            r#"(view/button "Run" #:data "room/items")"#,
            r#"(view/button "Run" #:id "go" #:ask #t #:data "room/items")"#,
            r#"(view/button "Run" #:id "go" #:compute pin #:data "room/a" #:data "room/b")"#,
            r#"(view/row (hash-insert (run "room/items") "data" "room/run"))"#,
            r#"(view/row (hash-insert (run "room/items") "data" json-null))"#,
            r#"(view/row (hash-insert (run "room/items") "revision" 5))"#,
        ] {
            assert!(
                engine.compile_and_run_raw_program(source).is_err(),
                "{source}"
            );
        }
    }

    #[test]
    fn only_the_payload_resolves_links_and_screen_local_ids() {
        let mut engine = engine();
        engine.compile_and_run_raw_program(r#"
            (define go (view/button "Go" #:id "go" #:target "B"))
            (define heal (view/button "Heal" #:id "heal" #:adjust (obj (hp 1))))
            (define hp (view/progress "Health" 1 10 #:id "hp"))
            (define flag (view/toggle "Flag" #:id "hp" #:checked #t))
            (define (pair a b) (view/variants (view/variant "A" "One" a) (view/variant "B" "Two" b)))
            (define rows (list (obj (k "x") (n 1))))
            (define d (view/data rows #:key 'k #:id "hp"))
            (define t (view/table d))
            (define (bars data) (view/bar-chart data #:x 'k #:y 'n))
            (define chart (bars d))
        "#).unwrap();
        for source in [
            "(pair go hp)",
            "(view/row hp heal)",
            "(view/column heal hp)",
            "(pair (view/row t chart) (view/row hp heal))",
            r#"(view/table (view/data (list (obj (k -9007199254740991))) #:key 'k #:id "x"))"#,
        ] {
            let values = engine.compile_and_run_raw_program(source).unwrap();
            assert!(view_payload(values.last().unwrap()).is_some(), "{source}");
        }
        for source in [
            "go",
            "heal",
            "(pair heal hp)",
            "(view/row flag heal)",
            "(view/row t heal)",
            r#"(pair hp (hash-insert go "target" "b"))"#,
            r#"(view/row hp (hash-insert heal "adjust" (obj (hp 1) (other -1))))"#,
            r#"(view/grid 2 hp (view/frame "More" (view/style flag #:bold #t)))"#,
            "(pair go (view/row go go))",
            "(view/row hp hp)",
            "(view/row hp t)",
            "(view/row chart flag)",
            "(view/row t t)",
            "(view/row chart chart)",
            "(view/row t (bars (hash-insert d \"key\" \"n\")))",
            r#"(view/row t (bars (view/data (list (obj (k "x") (n 2))) #:key 'k #:id "hp")))"#,
        ] {
            let values = engine.compile_and_run_raw_program(source).unwrap();
            assert!(view_payload(values.last().unwrap()).is_none(), "{source}");
        }
    }

    #[test]
    fn reject_invalid_action_fields_and_named_data_at_construction() {
        let mut engine = engine();
        engine
            .compile_and_run_raw_program(
                r#"
            (define (delta d) (view/button "Change" #:id "change" #:adjust d))
            (define (named k) (view/data (list (obj (k k))) #:id "d" #:key 'k))
            (define ask (view/button "Help" #:ask #t #:id "help"))
            (delta (obj (a -1000000) (b 1000000) (c 1) (d 1) (e 1) (f 1) (g 1) (h 1)))
            (named (make-string 64 #\a))
            (view/data (list (obj (k "legacy key"))) #:key 'k)
        "#,
            )
            .unwrap();
        for source in [
            r#"(view/button "Go" #:id "go")"#,
            r#"(view/button "Go" #:target "next")"#,
            r#"(view/button "Go" #:id "go" #:target "next" #:ask #t)"#,
            r#"(view/button "Go" #:id "go" #:ask #f)"#,
            r#"(view/button "Go" #:id "go" #:ask json-null)"#,
            r#"(view/button "Go" #:id "go" #:target 'next)"#,
            r#"(view/button "Go" #:id "go" #:target "a.b")"#,
            r#"(view/button "Go" #:id "" #:ask #t)"#,
            r#"(view/button "Go" #:id "go" #:id "again" #:ask #t)"#,
            r#"(view/button "Go" #:id "go" #:ask #t #:ask #t)"#,
            r#"(view/button "Go" #:id "go" #:callback (lambda () 1))"#,
            r#"(view/row (hash-insert ask "adjust" (obj (hp 1))))"#,
            r#"(view/row (hash-insert ask "callback" (lambda () 1)))"#,
            "(delta (obj))",
            "(delta (obj (a 1) (b 1) (c 1) (d 1) (e 1) (f 1) (g 1) (h 1) (i 1)))",
            "(delta (obj (a 0)))",
            "(delta (obj (a 1.0)))",
            "(delta (obj (a -1000001)))",
            "(delta (obj (a 1000001)))",
            "(delta (obj (a json-null)))",
            "(delta (lambda () 1))",
            r#"(delta (object "bad id" 1))"#,
            r#"(view/progress "A" 1 2 #:id json-null)"#,
            r#"(view/progress "A" 1 2 #:id "a" #:id "b")"#,
            r#"(view/toggle "A" #:checked #f)"#,
            r#"(view/toggle "A" #:id "sfx")"#,
            r#"(view/toggle "A" #:id "sfx" #:checked 0)"#,
            r#"(view/toggle "A" #:id "sfx" #:checked json-null)"#,
            r#"(view/toggle " " #:id "sfx" #:checked #t)"#,
            r#"(view/toggle "A" #:id "á" #:checked #f)"#,
            r#"(view/data '() #:id "d")"#,
            r#"(view/data '() #:id 'd #:key 'k)"#,
            r#"(view/table (obj (kind "kea.data/v1") (id "d") (rows '())))"#,
            r#"(named "legacy key")"#,
            "(named (make-string 65 #\\a))",
            "(named 1.0)",
            "(named 9007199254740992)",
        ] {
            assert!(
                engine.compile_and_run_raw_program(source).is_err(),
                "{source}"
            );
        }
    }

    #[test]
    fn only_the_variants_root_and_ordinary_views_are_previewable() {
        let mut engine = engine();
        let record = engine
            .compile_and_run_raw_program(
                r#"
            (define gap (view/spacer 1))
            (define compact (view/variant "A-1_" "Compact"
              (view/viewport gap #:height 2 #:width 8)))
            compact
        "#,
            )
            .unwrap();
        assert!(view_payload(record.last().unwrap()).is_none());
        let root = engine
            .compile_and_run_raw_program(
                r#"
            (apply view/variants (list compact
              (view/variant "a-1_" "Wide" (view/viewport gap #:width 240 #:height 100))))
        "#,
            )
            .unwrap();
        let gap = json!({"kind":VIEW,"type":"spacer","lines":1});
        assert_eq!(
            view_payload(root.last().unwrap()).unwrap(),
            json!({"kind":VIEW,"type":"variants","variants":[
                {"kind":"kea.variant/v1","id":"A-1_","label":"Compact","child":{
                    "kind":VIEW,"type":"viewport","child":gap,"width":8,"height":2
                }},
                {"kind":"kea.variant/v1","id":"a-1_","label":"Wide","child":{
                    "kind":VIEW,"type":"viewport","child":gap,"width":240,"height":100
                }}
            ]})
        );
        for source in [
            r#"(hash-insert (view/variants compact) "variants" '())"#,
            r#"(hash-insert (view/variants compact) "variants" (list compact compact))"#,
            r#"(hash-insert (view/variants compact) "active" "A-1_")"#,
        ] {
            let forged = engine.compile_and_run_raw_program(source).unwrap();
            assert!(view_payload(forged.last().unwrap()).is_none(), "{source}");
        }
    }

    #[test]
    fn reject_invalid_viewports_variants_and_forged_children() {
        let mut engine = engine();
        engine
            .compile_and_run_raw_program(
                r#"
            (define gap (view/spacer 1))
            (define port (view/viewport gap #:width 40 #:height 24))
            (define item (view/variant "a" "First" port))
            (define root (view/variants item))
            (define (choices n) (apply view/variants
              (map (lambda (i) (view/variant (number->string i) "Choice" gap)) (range 0 n))))
            (choices 8)
            (view/variants (view/variant (make-string 64 #\x) "Full" gap))
        "#,
            )
            .unwrap();
        for (source, reason) in [
            ("(view/viewport gap #:width 40)", "expected"),
            ("(view/viewport gap #:height 24)", "expected"),
            ("(view/viewport gap #:height 24 #:height 40)", "expected"),
            ("(view/viewport gap #:width 40 #:rows 24)", "expected"),
            ("(view/viewport gap #:width 7 #:height 24)", "width"),
            ("(view/viewport gap #:width 241 #:height 24)", "width"),
            ("(view/viewport gap #:width 40 #:height 1)", "height"),
            ("(view/viewport gap #:width 40 #:height 101)", "height"),
            ("(view/viewport gap #:width 40.0 #:height 24)", "integer"),
            ("(view/viewport gap #:width 40 #:height 24.0)", "integer"),
            ("(view/viewport item #:width 40 #:height 24)", VIEW),
            ("(view/viewport root #:width 40 #:height 24)", "root"),
            ("(view/column root)", "root"),
            (r#"(view/variant "a" "First" root)"#, "root"),
            (r#"(view/variant 'a "First" gap)"#, "string"),
            (r#"(view/variant "" "First" gap)"#, "ASCII"),
            (r#"(view/variant "a.b" "First" gap)"#, "ASCII"),
            (r#"(view/variant "á" "First" gap)"#, "ASCII"),
            (
                r#"(view/variant (make-string 65 #\x) "First" gap)"#,
                "ASCII",
            ),
            (r#"(view/variant "a" "  " gap)"#, "nonblank"),
            ("(view/variants)", "1 to 8"),
            ("(choices 9)", "1 to 8"),
            ("(view/variants gap)", VARIANT),
            (
                r#"(view/variants item (view/variant "a" "Next" gap))"#,
                "duplicate",
            ),
            (r#"(view/variants (hash-insert item "child" root))"#, "root"),
            (r#"(view/variants (hash-insert item "id" "a b"))"#, "ASCII"),
            (
                r#"(view/variants (hash-insert item "action" #t))"#,
                "unknown field",
            ),
            (
                r#"(view/row (hash-insert port "extra" #t))"#,
                "unknown field",
            ),
        ] {
            let error = engine.compile_and_run_raw_program(source).unwrap_err();
            assert!(error.to_string().contains(reason), "{source}: {error}");
        }
    }

    #[test]
    fn reject_invalid_frames_and_style_including_forged_children() {
        let mut engine = engine();
        engine
            .compile_and_run_raw_program(
                r#"
            (define gap (view/spacer 1))
            (define styled (view/style gap #:tone "sky"))
        "#,
            )
            .unwrap();
        for (source, reason) in [
            (r#"(view/frame "  " gap)"#, "nonblank"),
            (r#"(view/frame "Title" (list gap))"#, VIEW),
            (r#"(view/frame "Title" gap gap)"#, "expected"),
            ("(view/grid 1)", "children"),
            ("(view/grid 0 gap)", "columns"),
            ("(view/grid 7 gap)", "columns"),
            ("(view/grid 1.0 gap)", "integer"),
            ("(view/spacer 0)", "lines"),
            ("(view/spacer 5)", "lines"),
            ("(view/spacer 2.0)", "integer"),
            (r#"(view/progress "" 0 1)"#, "nonblank"),
            (r#"(view/progress "A" -1 1)"#, "value"),
            (r#"(view/progress "A" 2 1)"#, "value"),
            (r#"(view/progress "A" 0 0)"#, "max"),
            (r#"(view/progress "A" 0 1000001)"#, "max"),
            (r#"(view/progress "A" 0.0 1)"#, "integer"),
            (r#"(view/progress "A" 0 1.0)"#, "integer"),
            (r#"(view/button " ")"#, "nonblank"),
            (r#"(view/button "Go" #:action 'run)"#, "expected"),
            (
                r#"(view/grid 1 (hash-insert (view/button "Go") "action" "run"))"#,
                "unknown field",
            ),
            ("(view/style gap)", "at least one"),
            ("(view/style gap #:bold #f #:bold #t)", "duplicate"),
            ("(view/style gap #:align 'left #:align 'right)", "duplicate"),
            ("(view/style gap #:color 'mint)", "expected"),
            ("(view/style gap #:tone)", "expected"),
            ("(view/style gap #:tone 'blue)", "tone"),
            ("(view/style gap #:align 'middle)", "align"),
            ("(view/style gap #:border 'dotted)", "border"),
            ("(view/style gap #:bold 1)", "boolean"),
            ("(view/style gap #:bold json-null)", "boolean"),
            ("(view/style gap #:tone json-null)", "string"),
            (
                r#"(view/row (hash-insert styled "align" json-null))"#,
                "string",
            ),
            (
                r#"(view/row (hash-insert styled "border" 'plain))"#,
                "string",
            ),
            (
                r#"(view/row (hash-insert styled "color" "mint"))"#,
                "unknown field",
            ),
        ] {
            let error = engine.compile_and_run_raw_program(source).unwrap_err();
            assert!(error.to_string().contains(reason), "{source}: {error}");
        }
    }

    #[test]
    fn reject_malformed_snapshots_at_construction() {
        let mut engine = engine();
        for (source, reason) in [
            ("(view/column)", "children"),
            ("(view/row (obj (text 2)))", VIEW),
            ("(view/text 'hi)", "string"),
            (r#"(view/metric "label" #t)"#, "string or number"),
            (r#"(view/metric "label" +nan.0)"#, "non-finite"),
            (
                r#"(view/row (hash-insert (view/text "hi") "callback" (lambda () 1)))"#,
                "unknown field",
            ),
            ("(view/data '())", "#:key"),
            (
                "(view/data (list (obj (id 1)) (obj (id 1))) #:key 'id)",
                "duplicate row key",
            ),
            (r#"(view/data (list (obj (id " "))) #:key 'id)"#, "nonblank"),
            ("(view/data (list (obj (id 1.0))) #:key 'id)", "integer"),
            ("(view/data (list (obj (id 1.5))) #:key 'id)", "integer"),
            (
                "(view/data (list (obj (id 9007199254740992))) #:key 'id)",
                "safe",
            ),
            ("(view/data (list (obj (v 1))) #:key 'id)", "missing field"),
            ("(view/table (list (obj)))", "fields"),
            (r#"(view/table (list (object "" 1)))"#, "blank"),
            ("(view/table (list (obj (f (lambda () 1)))))", "scalar"),
            ("(view/table (list (obj (f '(1)))))", "scalar"),
            ("(view/table (list (obj (a 1)) (obj (b 2))))", "same fields"),
            ("(view/table '() #:columns '())", "columns"),
            (r#"(view/table '() #:columns '(a "a"))"#, "duplicate"),
            (
                "(view/table (list (obj (x 1))) #:columns '(y))",
                "missing field",
            ),
            ("(view/bar-chart '() #:x 'a #:x 'b)", "#:y"),
            (
                "(view/bar-chart (list (obj (x #f) (y 0))) #:x 'x #:y 'y)",
                "x must",
            ),
            (
                "(view/bar-chart (list (obj (x 1) (y 1)) (obj (x 2) (y json-null))) #:x 'x #:y 'y)",
                "y must",
            ),
        ] {
            let error = engine.compile_and_run_raw_program(source).unwrap_err();
            assert!(error.to_string().contains(reason), "{source}: {error}");
        }
    }

    #[test]
    fn limits_include_root_escapes_and_each_use_of_shared_values() {
        let mut engine = engine();
        engine
            .compile_and_run_raw_program(
                r#"
            (define (repeat n value) (map (lambda (_) value) (range 0 n)))
            (define (deep n) (if (= n 1) (view/text "a") (view/row (deep (- n 1)))))
            (define rows (repeat 1000 (obj (n 1))))
            (define (fields n) (apply object (flat-map (lambda (i) (list (number->string i) i)) (range 0 n))))
            (view/table (list (fields 32)))
            (define wide (apply view/column (repeat 127 (view/text "x"))))
            (define half (view/table (list (obj (n (make-string 131072 #\x))))))
            (view/table rows)
            (deep 12)
            (define (pair child)
              (view/variants (view/variant "a" "First" child) (view/variant "b" "Next" child)))
            (pair (deep 10))
            (pair (apply view/row (repeat 61 (view/spacer 1))))
            (define (details size)
              (define data (view/data (list (obj (id "α\n") (n 1.5) (v json-null))) #:key 'id))
              (view/column (view/table data #:columns '(id n))
                           (view/bar-chart data #:x 'id #:y 'n)
                           (view/frame "Results\n"
                             (view/style (view/grid 1 (view/progress "Done" 10 12 #:id "n")
                                                     (view/button "Undo" #:adjust (obj (n -1)) #:id "undo")
                                                     (view/button "Run" #:id "run" #:compute (view/binding "room/run" 42) #:data "room/items")
                                                     (view/button "Ask" #:ask #t #:id "ask")
                                                     (view/toggle "Show" #:checked #f #:id "show")
                                                     (view/button "OK") (view/spacer 1)
                                                     (view/text (make-string size #\x)))
                                         #:tone 'soft #:bold #f #:align 'left #:border "double"))))
            (define (dashboard size)
              (view/variants (view/variant "details" "Details\n"
                (view/viewport (details size) #:width 40 #:height 24))))
        "#,
            )
            .unwrap();
        for (source, reason) in [
            ("(view/table (cons (car rows) rows))", "1000"),
            ("(view/table (list (fields 33)))", "32"),
            ("(view/row wide)", "128"),
            ("(view/style wide #:tone 'white)", "128"),
            (r#"(view/frame "Title" (deep 12))"#, "depth"),
            ("(view/grid 1 (deep 12))", "depth"),
            ("(pair (deep 11))", "depth"),
            ("(pair (apply view/row (repeat 62 (view/spacer 1))))", "128"),
            ("(pair half)", "256"),
            ("(deep 13)", "depth"),
            ("(view/row half half)", "256"),
            (r#"(view/text (make-string 131072 #\newline))"#, "256"),
        ] {
            let error = engine.compile_and_run_raw_program(source).unwrap_err();
            assert!(error.to_string().contains(reason), "{source}: {error}");
        }
        let example = |n| format!("(dashboard {n})");
        let empty = engine.compile_and_run_raw_program(example(0)).unwrap();
        let overhead = view_payload(empty.last().unwrap())
            .unwrap()
            .to_string()
            .len();
        let exact = MAX_VALUE - overhead;
        engine.compile_and_run_raw_program(example(exact)).unwrap();
        assert!(engine
            .compile_and_run_raw_program(example(exact + 1))
            .is_err());
    }
}
