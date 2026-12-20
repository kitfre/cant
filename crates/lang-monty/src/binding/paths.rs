//! One mapping for host admission, discovery, runtime dispatch and stubs.
use super::{identifier, MontyBinding, BUILTINS, RESERVED};
use cant_protocol::runner::is_valid_api_path;

// (exact wire path, public path, executable wire field for argv calls)
const REMAPS: [([&str; 2], [&str; 2], Option<&str>); 6] = [
    (["system", "exec"], ["system", "run"], Some("command")),
    (["background", "start"], ["jobs", "start"], Some("script")),
    (["background", "output"], ["jobs", "output"], None),
    (["background", "status"], ["jobs", "status"], None),
    (["background", "list"], ["jobs", "list_scripts"], None),
    (["background", "cancel"], ["jobs", "cancel_script"], None),
];

pub(super) fn argv_head(path: &[String]) -> Option<&'static str> {
    REMAPS
        .iter()
        .find(|(wire, _, _)| path == wire)
        .and_then(|(_, _, head)| *head)
}

pub(crate) fn raw_path(path: &[String]) -> Vec<String> {
    let root = (path.len() == 1).then(|| "tools".to_owned());
    root.into_iter()
        .chain(path.iter().map(|s| identifier(s).unwrap_or_default()))
        .collect()
}

pub fn sdk_path(path: &[String]) -> Vec<String> {
    REMAPS.iter().find(|(wire, _, _)| path == wire).map_or_else(
        || raw_path(path),
        |(_, sdk, _)| sdk.map(str::to_owned).into(),
    )
}

pub(crate) fn admitted(path: &[String]) -> bool {
    if path.len() > 8
        || !is_valid_api_path(path)
        || path
            .iter()
            .any(|part| part.starts_with('_') || part.len() > 256)
    {
        return false;
    }
    let raw = raw_path(path);
    let root = raw[0].as_str();
    if raw.iter().any(String::is_empty)
        || (root == "tools" && path.len() != 1)
        || BUILTINS.contains(&root)
        || RESERVED.split_ascii_whitespace().any(|s| s == root)
    {
        return false;
    }
    // Keep *both* names reserved even when the builtin is disabled. Neither
    // an alias nor a descendant may bring a displaced spelling back to life.
    !REMAPS
        .iter()
        .any(|(wire, sdk, _)| path != wire && (raw.get(..2).is_some_and(|p| p == wire || p == sdk)))
}

/// Host admission withholds conflicts. Check the same invariant again before
/// installing any part of an untrusted descriptor snapshot.
pub fn validate_sdk_paths(bindings: &[MontyBinding]) -> Result<(), String> {
    let mut paths = Vec::with_capacity(bindings.len());
    for b in bindings {
        if !admitted(&b.path) {
            return Err("Invalid or reserved SDK path".into());
        }
        paths.push(sdk_path(&b.path));
    }
    paths.sort_unstable();
    for pair in paths.windows(2) {
        if pair[1].starts_with(&pair[0]) {
            return Err(format!("Ambiguous SDK path: {}", pair[0].join(".")));
        }
    }
    Ok(())
}
