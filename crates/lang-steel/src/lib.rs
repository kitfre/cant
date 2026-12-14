//! Steel Scheme language adapter for Cant (`GuestLanguage` implementation).

pub mod bindings;
pub mod catalog;
pub mod presentation;

use bindings::SourceView;
use cant_host::capability::CapabilityMeta;
use cant_host::language::{GuestLanguage, LanguageIdentity};
use cant_host::runner_process::RunnerCommand;
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;

#[derive(Debug, Default)]
pub struct SteelLanguage {
    explicit_runner_path: Option<PathBuf>,
}

impl SteelLanguage {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_runner_path(path: PathBuf) -> Self {
        Self {
            explicit_runner_path: Some(path),
        }
    }

    pub fn resolve_runner_path(&self) -> Result<PathBuf, String> {
        if let Some(ref p) = self.explicit_runner_path {
            return Ok(p.clone());
        }
        if let Some(path) = std::env::var_os("CANT_STEEL_RUNNER").filter(|s| !s.is_empty()) {
            return Ok(path.into());
        }
        let executable =
            std::env::current_exe().map_err(|e| format!("Cannot locate cant executable: {e}"))?;
        let sibling = executable.with_file_name("cant-steel-runner");
        if sibling.is_file() {
            return Ok(sibling);
        }
        Err(format!(
            "Steel runner not found at {}. Reinstall the cant package to install both binaries, build both with cargo build, or set CANT_STEEL_RUNNER.",
            sibling.display()
        ))
    }
}

impl GuestLanguage for SteelLanguage {
    fn identity(&self) -> LanguageIdentity {
        LanguageIdentity {
            id: "steel",
            language: "Scheme",
            engine: "Steel",
            program_format: "scheme",
            result_kind: "scheme",
            console_prefix: "print",
        }
    }

    fn runner_command(&self) -> Result<RunnerCommand, String> {
        Ok(RunnerCommand {
            executable: self.resolve_runner_path()?,
            args: vec![],
        })
    }

    fn project_bindings(&self, metas: &[CapabilityMeta]) -> Value {
        let projected = bindings::resolve_steel_bindings(metas);
        serde_json::to_value(projected).unwrap_or(Value::Array(vec![]))
    }

    fn binding_key(&self, path: &[String]) -> String {
        path.iter()
            .map(|s| bindings::kebab(s))
            .collect::<Vec<_>>()
            .join("/")
    }

    fn binding_name(&self, metas: &[CapabilityMeta], meta: &CapabilityMeta) -> String {
        bindings::resolve_steel_bindings(metas)
            .into_iter()
            .find(|b| b.path == meta.api_path)
            .map(|b| b.name)
            .unwrap_or_else(|| format!("tools.{}", meta.api_path.join(".")))
    }

    fn signature(&self, metas: &[CapabilityMeta], meta: &CapabilityMeta) -> String {
        let binding = bindings::resolve_steel_bindings(metas)
            .into_iter()
            .find(|b| b.path == meta.api_path);
        presentation::signature(binding.as_ref(), meta)
    }

    fn tool_description(&self, metas: &[CapabilityMeta]) -> String {
        let resolved = bindings::resolve_steel_bindings(metas);
        let by_path: HashMap<&[String], &bindings::SteelBinding> =
            resolved.iter().map(|b| (b.path.as_slice(), b)).collect();
        let mut caps = Vec::new();
        let mut mcp_namespaces = BTreeSet::new();
        for m in metas {
            if m.api_path.first().map(String::as_str) == Some("mcp") {
                let ns = match m.api_path.get(1) {
                    Some(server) => format!("mcp/{}", bindings::kebab(server)),
                    None => "mcp".to_string(),
                };
                mcp_namespaces.insert(ns);
                continue;
            }
            let binding = by_path.get(m.api_path.as_slice()).copied();
            caps.push(presentation::signature(binding, m));
        }
        caps.sort();

        let has_ns = |ns: &str| {
            metas
                .iter()
                .any(|m| m.api_path.first().map(String::as_str) == Some(ns))
        };
        let has_path = |path: &[&str]| {
            metas.iter().any(|m| {
                m.api_path.len() == path.len() && m.api_path.iter().zip(path).all(|(a, b)| a == b)
            })
        };

        let mut purposes = vec![
            "investigations",
            "multi-file analysis",
            "batch edits",
            "data transformations",
        ];
        if has_ns("background") {
            purposes.push("background jobs");
        }
        if has_ns("delegate") || has_ns("agents") {
            purposes.push("delegated agent workflows");
        }
        if has_ns("peers") || has_ns("channels") {
            purposes.push("peer discovery and agent channels");
        }
        if has_ns("room") {
            purposes.push("shared room environments");
        }

        let mut examples = Vec::new();
        if has_path(&["files", "read"]) {
            examples.push("`(files/read \"README.md\" #:limit 80)`");
        }
        let views: Vec<_> = resolved.iter().filter_map(|b| b.source_view()).map(|view| match view {
            SourceView::Grep => "`(grep \"TODO|FIXME\" \"src\" #:context 2 #:limit 30)` (ripgrep; list of hits, optional multiple paths)",
            SourceView::Excerpt => "`(excerpt \"README.md\" 5 20)` (inclusive numbered lines)",
            SourceView::List => "`(ls \"src\")` (directory entries)",
        }).collect();
        let source_hint = if views.is_empty() {
            String::new()
        } else {
            format!("Prefer native source views over shell pipelines: {}. Compact display, structured values; batch with `parallel-calls`.\n\n", join_prose(&views))
        };
        if has_path(&["system", "exec"]) {
            examples.push("`(system/exec \"git\" '(\"status\" \"--short\"))`");
            if has_path(&["output", "lines"]) && has_path(&["output", "search"]) {
                examples.push("`#:capture #t` for large output; `(output/search (get-in reply '(stdoutArtifact id)) literal)`");
            }
        }
        if has_path(&["background", "start"]) {
            examples.push("`(background/start \"cargo\" '(\"test\"))`");
        }
        if has_path(&["delegate", "start"]) {
            examples.push("`(delegate/start (input 'task) #:name \"review\")`");
        }
        if has_path(&["peers", "list"]) {
            examples.push("`(peers/list)`");
        }
        if has_path(&["channels", "open"]) {
            examples.push("`(channels/open #:to \"frontend\" #:message \"...\")`");
        }
        if has_ns("room") {
            examples.push("`(room/share (verify) ...)`");
            examples.push("`(room/use 'room/verify)`");
        }
        if has_path(&["capabilities", "describe"]) {
            examples.push("`(capabilities/describe 'files/edit)`");
        }
        if has_path(&["workspace", "pin"]) && has_path(&["workspace", "pins"]) {
            examples.push("`(workspace/pin \"rows\" rows)` survives runner loss via `(workspace/pins)`; no replay");
        }
        let examples_clause = if examples.is_empty() {
            String::new()
        } else {
            format!(" Examples: {}.", examples.join(", "))
        };

        let mut constructors = vec!["`(obj (k v) ...)`", "`(get rec 'k)`"];
        if has_path(&["files", "edit"]) {
            constructors.push("`(replace-text old new)`");
            constructors.push("`(insert-before anchor text)`/`(insert-after anchor text)`");
            constructors.push("`(replace-between left right text)`");
        }
        if has_path(&["files", "write"]) && has_path(&["files", "read"]) {
            constructors.push("`(workspace/save path data)` (create-only JSON), `(workspace/load path)` (data only)");
        }
        if has_ns("scripts") || has_ns("background") || has_path(&["system", "pipeline"]) {
            constructors.push("`(scripts/inline interp src)`");
            constructors.push("`(scripts/file path)`");
        }
        if has_path(&["system", "pipeline"]) {
            constructors.push("`(system/exec-step cmd args)`");
            constructors.push("`(system/script-step script args)`");
        }
        if has_ns("agents") {
            constructors.push("`(agents/task task ...)`");
            constructors.push("`(agents/node id task ...)`");
            constructors.push("`(agents/from node pointer)`");
            constructors.push("`(agents/artifact-from node name)`");
        }
        if has_ns("room") {
            constructors.push("`(room/def name expr)`");
            constructors.push("`(room/share name expr)`");
            constructors.push("`(room/use 'ns/name)`");
        }

        let mcp_section = if mcp_namespaces.is_empty() {
            String::new()
        } else {
            let list = mcp_namespaces.into_iter().collect::<Vec<_>>().join(", ");
            if has_path(&["capabilities", "search"]) {
                format!(
                    "\n\nMCP namespaces (discover via `(capabilities/search \"...\" #:namespace \"mcp\")`): {list}."
                )
            } else {
                format!("\n\nMCP namespaces: {list}.")
            }
        };

        format!(
            "A persistent local Steel Scheme REPL workspace for {}. Retain parsed files, query results, narrowed candidates, definitions, and helper functions across evaluations.\n\n\
            Operations (`op`): `eval` (execute Scheme expressions in `code`, with optional literal string map `inputs` accessed via `(input 'key)`), `inspect`, `search`, `describe`, `history`, `reset`, `close`.\n\n\
            The last expression is your result. End with `(get reply 'stdout)` for command text. Use `print` for intermediates. Recent bounded immutable results: `(result 42)` by submission ID, `(last-result)`, `(results)` inventory. Prefer `define` for long-lived work. On truncation use `(shape rows)`, `(page rows #:offset 0 #:limit 20)`, `(sample rows 5)`, `(lines text #:start 1 #:count 40)` or `(table rows #:columns '(name score))`; preview limits differ from process capture.\n\n\
            {source_hint}Prefer native slash/kebab-case procedures with positional primary arguments and `#:kebab-case` keyword options.{examples_clause} Use `(parallel-calls #:limit 4 ...)` for concurrent independent calls.\n\n\
            Use `op=describe` for pure Steel help (e.g. `name=group-by`). Work in Steel before scripting: `json-parse`, `jsonl/parse`, `csv/parse` (string fields), `json/stringify`, `template`, `(get-in row '(a b))`. Filter and group: `(->> rows (filter (lambda (r) (get r 'ok))) (group-by 'team) (map-values length))`. Project with `pluck`, `sort-by`, `distinct-by`, `index-by` (key or function first); `(stats/describe (pluck 'score rows))`, `frequencies`, `median`, `(percentile xs 90)`. Use literal `inputs` for regex/scripts.\n\n\
            Constructors and forms: {}. Use `(let-fields ([text sha256] file) ...)`, `(split-many text sep)`, `map`/`filter`/`->`/`->>`.\n\n\
            Available capabilities:\n{}{mcp_section}",
            join_prose(&purposes),
            constructors.join(", "),
            caps.iter()
                .map(|s| format!("- {s}"))
                .collect::<Vec<_>>()
                .join("\n")
        )
    }

    fn source_description(&self) -> &'static str {
        "Required for eval: Steel Scheme expressions; the last value is returned."
    }

    fn inputs_description(&self) -> &'static str {
        "Eval-only literal string map; access inside Scheme with (input 'key)."
    }

    fn format_metadata(&self, value: &Value) -> String {
        presentation::format_steel_literal(value)
    }

    fn post_describe(&self, name: &str, mut value: Value, metas: &[CapabilityMeta]) -> Value {
        let is_builtin_binding = value.get("origin").and_then(Value::as_str) == Some("builtin")
            && value.get("kind").and_then(Value::as_str) == Some("binding")
            && value.get("initialized").and_then(Value::as_bool) == Some(true);
        if !is_builtin_binding {
            return value;
        }
        let bindings = bindings::resolve_steel_bindings(metas);
        let Some(binding) = bindings.iter().find(|b| {
            b.name == name
                || format!("tools.{}", b.path.join(".")) == name
                || b.source_view().is_some_and(|view| view.name() == name)
        }) else {
            return value;
        };
        let Some(meta) = metas.iter().find(|m| m.api_path == binding.path) else {
            return value;
        };
        let (sig, description) = match binding.source_view().filter(|v| v.name() == name) {
            Some(SourceView::Grep) => ("(grep pattern [path ...] [#:context n] [#:glob glob] [#:ignore-case bool] [#:literal bool] [#:limit n])".into(),
                "Ripgrep search. Returns a list of {path, line, column, text, limitReached} hits with optional before/after lines. Use files/grep for the full envelope."),
            Some(SourceView::Excerpt) => ("(excerpt path start end)".into(), "Read 1-based inclusive lines (up to 2000). Returns a files/read record with path and requestedEnd, displayed with line numbers."),
            Some(SourceView::List) => (presentation::signature(Some(binding), meta).replacen("files/list", "ls", 1), "Compact directory listing. Returns {path, entries, limitReached} with files/list options."),
            None => (presentation::signature(Some(binding), meta), meta.description.as_str()),
        };
        if let Some(obj) = value.as_object_mut() {
            obj.insert(
                "capability".into(),
                json!({
                    "apiPath": meta.public_name(),
                    "binding": name,
                    "signature": sig,
                    "description": description,
                    "provenance": "capability-catalog",
                }),
            );
        }
        value
    }
}

fn join_prose(items: &[&str]) -> String {
    match items {
        [] => String::new(),
        [a] => (*a).to_string(),
        [a, b] => format!("{a} and {b}"),
        [rest @ .., last] => format!("{}, and {last}", rest.join(", ")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cant_host::capability::ArgumentMode;
    use serde_json::Map;

    fn meta(path: &[&str]) -> CapabilityMeta {
        CapabilityMeta {
            tool_name: format!("__cant_{}", path.join("_")),
            api_path: path.iter().map(|s| (*s).to_string()).collect(),
            description: "test".into(),
            params_schema: json!({ "type": "object", "properties": {} }),
            result_schema: json!({ "type": "object" }),
            argument_mode: ArgumentMode::Single,
            language_hints: Map::new(),
        }
    }

    #[test]
    fn projected_names_fall_back_without_shadowing_runtime_or_prelude_names() {
        let lang = SteelLanguage::new();
        for (path, expected) in [
            (["channel", "send"], "tools.channel.send"),
            (["scripts", "inline"], "tools.scripts.inline"),
            (["room", "def"], "tools.room.def"),
            (["room", "share"], "tools.room.share"),
            (["room", "use"], "tools.room.use"),
            (["view", "binding"], "tools.view.binding"),
            (["demo", "read"], "demo/read"),
        ] {
            let projected = lang.project_bindings(&[meta(&path)]);
            assert_eq!(projected[0]["name"], expected, "{path:?}");
        }
    }

    #[test]
    fn invalid_call_shapes_fall_back_without_affecting_other_bindings() {
        for hints in [
            json!({"positional": ["missing"]}),
            json!({"positional": ["message", "message"]}),
            json!({"keywords": {"message": "a".repeat(257)}}),
        ] {
            let mut echo = meta(&["demo", "echo"]);
            echo.params_schema =
                json!({"type": "object", "properties": {"message": {"type": "string"}}});
            echo.language_hints.insert("steel".into(), hints);
            let projected = SteelLanguage::new().project_bindings(&[echo, meta(&["demo", "read"])]);
            assert_eq!(
                projected[0],
                json!({
                    "name": "tools.demo.echo", "path": ["demo", "echo"],
                    "mode": "single", "positional": [], "keywords": []
                })
            );
            assert_eq!(projected[1]["name"], "demo/read");
        }
    }

    #[test]
    fn colliding_native_names_keep_both_dotted_paths_and_their_call_modes() {
        // Both paths would be `demo/read-many` in native Steel syntax.
        let object = meta(&["demo", "readMany"]);
        let mut spread = meta(&["demo", "read_many"]);
        spread.argument_mode = ArgumentMode::Spread;
        let projected = SteelLanguage::new().project_bindings(&[object, spread]);
        let bindings = projected.as_array().unwrap();
        for (method, name, mode) in [
            ("readMany", "tools.demo.readMany", "single"),
            ("read_many", "tools.demo.read_many", "spread"),
        ] {
            let path = json!(["demo", method]);
            let binding = bindings.iter().find(|b| b["path"] == path).unwrap();
            assert_eq!(binding["name"], name, "{path}");
            assert_eq!(binding["mode"], mode, "{path}");
        }
    }

    #[test]
    fn source_view_hints_follow_the_catalog_and_respect_shadowing() {
        let lang = SteelLanguage::new();
        let metas = [meta(&["files", "grep"]), meta(&["files", "list"])];
        let desc = lang.tool_description(&metas);
        assert!(desc.contains("(grep ") && desc.contains("(ls "));
        assert!(!desc.contains("(excerpt "));
        let builtin = json!({"origin":"builtin", "kind":"binding", "initialized":true});
        let help = lang.post_describe("grep", builtin.clone(), &metas);
        assert_eq!(help["capability"]["apiPath"], "files.grep");
        assert!(help["capability"]["signature"]
            .as_str()
            .unwrap()
            .contains("#:context"));
        assert_eq!(
            lang.post_describe("excerpt", builtin.clone(), &metas),
            builtin
        );
        let mut user = builtin;
        user["origin"] = json!("user");
        assert_eq!(lang.post_describe("grep", user.clone(), &metas), user);
    }

    #[test]
    fn tool_description_omits_disabled_delegate_and_agent_references() {
        let lang = SteelLanguage::new();
        let metas = vec![
            meta(&["files", "read"]),
            meta(&["files", "grep"]),
            meta(&["files", "edit"]),
            meta(&["system", "exec"]),
            meta(&["system", "pipeline"]),
            meta(&["background", "start"]),
            meta(&["capabilities", "describe"]),
        ];
        let desc = lang.tool_description(&metas);
        assert!(
            !desc.contains("delegate/start"),
            "unexpected delegate example: {desc}"
        );
        assert!(
            !desc.contains("agents/task"),
            "unexpected agents/task: {desc}"
        );
        assert!(
            !desc.contains("agents/node"),
            "unexpected agents/node: {desc}"
        );
        assert!(
            !desc.contains("agents/from"),
            "unexpected agents/from: {desc}"
        );
        assert!(
            !desc.contains("agents/artifact-from"),
            "unexpected agents/artifact-from: {desc}"
        );
        assert!(
            !desc.contains("delegated agent workflows"),
            "unexpected delegated intro: {desc}"
        );
        assert!(desc.contains("background jobs"));
        assert!(desc.contains("(background/start \"cargo\" '(\"test\"))"));
        assert!(desc.contains("(replace-text old new)"));
        assert!(desc.contains("(group-by 'team)"));
        assert!(desc.contains("(stats/describe"));
        assert!(!desc.contains("output/search"));
        assert!(!desc.contains("workspace/pin"));
        assert!(desc.contains("(scripts/inline interp src)"));
        assert!(desc.contains("(system/exec-step cmd args)"));
    }

    #[test]
    fn tool_description_includes_delegate_and_agents_when_enabled() {
        let lang = SteelLanguage::new();
        let metas = vec![
            meta(&["files", "read"]),
            meta(&["background", "start"]),
            meta(&["delegate", "start"]),
            meta(&["agents", "run"]),
        ];
        let desc = lang.tool_description(&metas);
        assert!(desc.contains("background jobs, and delegated agent workflows"));
        assert!(desc.contains("(delegate/start (input 'task) #:name \"review\")"));
        assert!(desc.contains("(agents/task task ...)"));
        assert!(desc.contains("(agents/node id task ...)"));
        assert!(desc.contains("(agents/from node pointer)"));
        assert!(desc.contains("(agents/artifact-from node name)"));
    }

    #[test]
    fn tool_description_omits_background_and_edit_hints_when_disabled() {
        let lang = SteelLanguage::new();
        let metas = vec![
            meta(&["files", "read"]),
            meta(&["capabilities", "describe"]),
        ];
        let desc = lang.tool_description(&metas);
        assert!(!desc.contains("background jobs"));
        assert!(!desc.contains("background/start"));
        assert!(!desc.contains("delegated agent workflows"));
        assert!(!desc.contains("replace-text"));
        assert!(!desc.contains("system/exec-step"));
        assert!(desc.contains("(files/read \"README.md\" #:limit 80)"));
        assert!(desc.contains("(capabilities/describe 'files/edit)"));
        assert!(!desc.contains("peer discovery"));
        assert!(!desc.contains("(peers/list)"));
    }

    #[test]
    fn tool_description_includes_peers_and_channels_when_enabled() {
        let lang = SteelLanguage::new();
        let metas = vec![
            meta(&["files", "read"]),
            meta(&["peers", "list"]),
            meta(&["channels", "open"]),
            meta(&["channels", "send"]),
        ];
        let desc = lang.tool_description(&metas);
        assert!(desc.contains("peer discovery and agent channels"));
        assert!(desc.contains("(peers/list)"));
        assert!(desc.contains("(channels/open #:to \"frontend\" #:message \"...\")"));
        assert!(!desc.contains("MCP namespaces"));
    }

    #[test]
    fn tool_description_summarizes_mcp_namespaces_instead_of_inlining_tools() {
        let lang = SteelLanguage::new();
        let metas = vec![
            meta(&["files", "read"]),
            meta(&["capabilities", "search"]),
            meta(&["example", "inspect"]),
            meta(&["mcp", "slack", "slack_send_message"]),
            meta(&["mcp", "agentic_review", "get_findings"]),
            meta(&["mcp", "agentic_review", "get_status"]),
        ];
        let desc = lang.tool_description(&metas);
        assert!(desc.contains("- (files/read)"));
        assert!(desc.contains("- (example/inspect)"));
        assert!(!desc.contains("slack-send-message"));
        assert!(!desc.contains("get-findings"));
        assert!(desc.contains(
            "MCP namespaces (discover via `(capabilities/search \"...\" #:namespace \"mcp\")`): mcp/agentic-review, mcp/slack."
        ));
    }
}
