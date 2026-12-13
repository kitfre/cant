//! Bundled Steel names shared by binding projection and the runner.
use crate::bindings::SteelKeyword;
use serde::Deserialize;
use std::collections::HashSet;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Constructor {
    pub name: String,
    pub positional: Vec<String>,
    pub fields: Vec<SteelKeyword>,
    pub fixed: serde_json::Map<String, serde_json::Value>,
}

pub fn constructors() -> serde_json::Result<Vec<Constructor>> {
    serde_json::from_str(include_str!("constructors.json"))
}

/// Unqualified names and argument signatures for the runner's `view/` procedures.
pub const VIEW_CONSTRUCTORS: &[(&str, &str)] = &[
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

pub fn native_reservations() -> HashSet<String> {
    let mut names: HashSet<String> = serde_json::from_str(include_str!("native-reservations.json"))
        .expect("invalid bundled Steel reservations");
    names.extend(
        VIEW_CONSTRUCTORS
            .iter()
            .map(|(name, _)| format!("view/{name}")),
    );
    names
}
