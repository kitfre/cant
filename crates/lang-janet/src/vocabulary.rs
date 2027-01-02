//! Reviewed words, not a second capability registry. A new builtin must be
//! deliberately placed here (coverage test); never infer aliases for adapters.
use cant_protocol::runner::is_valid_api_path;

pub(super) const REVIEWED: &[(&str, &str)] = &[
    ("files", "read readMany grep find findMany list stats write edit replace"),
    ("modules", "save read list directory discard promote"),
    ("json", "encode decode"),
    ("sqlite", "query backup"),
    ("pty", "start send read readUntil resize close"),
    ("system", "exec pipeline"),
    ("scripts", "run"),
    ("output", "tail lines search"),
    ("workspace", "pin unpin pins stats"),
    ("workspaces", "list acquire renew release land discard reset refresh upsertRepo removeRepo editSlot removeSlot diff readFile"),
    ("http", "request"),
    ("unix", "request"),
    ("web", "search fetch"),
    ("llm", "ask map"),
    ("ctx", "log frame pin unpin fold slice checkpoint checkpoints inspect branch"),
    ("capabilities", "list search describe"),
    ("background", "start output status list cancel"),
    ("agents", "start run result"),
    ("jobs", "list tail cancel"),
    ("peers", "list me announce"),
    ("channels", "open update list join leave send read wait archive restore setWorkspaces addWorkspace removeWorkspace close"),
    ("room", "set setFn get list documents document del history watch unwatch watches"),
    ("daemon", "restart"),
    ("client", "signal"),
    ("sessions", "start list rename prompt resume stop setModel setCwd remove"),
    ("skills", "list read"),
];

pub(super) fn valid_path(path: &[String]) -> bool {
    // Describe limits the public symbol, including any adapter namespace.
    is_valid_api_path(path) && name(path).len() <= 1024
}

pub(super) fn reviewed(path: &[String]) -> bool {
    matches!(path, [root, leaf] if REVIEWED.iter().any(|&(namespace, words)|
        namespace == root && words.split_ascii_whitespace().any(|w| w == leaf)))
}

pub(super) fn name(path: &[String]) -> String {
    if !reviewed(path) {
        return format!("tools/{}", path.join("/"));
    }
    let (namespace, word) = match (path[0].as_str(), path[1].as_str()) {
        ("room", "set") => ("room", "put"),
        ("room", "setFn") => ("room", "publish-fn"),
        ("room", "del") => ("room", "delete"),
        ("system", "exec") => ("system", "run"),
        ("background", "start") => ("jobs", "start"),
        ("background", "list") => ("jobs", "list-scripts"),
        ("background", "cancel") => ("jobs", "cancel-script"),
        ("background", word) => ("jobs", word),
        pair => pair,
    };
    format!("{namespace}/{}", field_keyword(word))
}

pub(super) fn argv_head(path: &[String]) -> Option<&'static str> {
    if path == ["background", "start"] {
        Some("script")
    } else if path == ["system", "exec"] {
        Some("command")
    } else {
        None
    }
}

/// Bare Janet keyword spelling for declared fields only. Never apply this to
/// keys of a JSON object or map supplied by a caller.
pub fn field_keyword(wire: &str) -> String {
    let mut word = String::with_capacity(wire.len());
    let bytes = wire.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        if b == b'_' {
            word.push('-');
            continue;
        }
        if b.is_ascii_uppercase()
            && i > 0
            && !word.ends_with('-')
            && (!bytes[i - 1].is_ascii_uppercase()
                || bytes.get(i + 1).is_some_and(u8::is_ascii_lowercase))
        {
            word.push('-');
        }
        word.push(b.to_ascii_lowercase() as char);
    }
    word
}
