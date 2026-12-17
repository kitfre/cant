//! Workspace-local process output. IDs resolve only in this generation's store, never as paths.

use crate::capability::{
    ArgumentMode, CallContext, Capability, CapabilityCatalog, CapabilityError, CapabilityMeta,
};
use async_trait::async_trait;
use serde_json::{json, Map, Value};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

pub(super) const MAX_STREAM_BYTES: usize = 4 * 1024 * 1024;
const MAX_STORE_BYTES: usize = 16 * 1024 * 1024;
const MAX_STREAMS: usize = 32;
const MAX_PAGE_BYTES: usize = 50 * 1024;
const MAX_LINES: usize = 500;

struct Artifact {
    id: String,
    total_bytes: usize,
    data: Box<[u8]>,
}

impl Artifact {
    fn metadata(&self) -> Value {
        json!({
            "id": self.id,
            "bytes": self.total_bytes,
            "retainedBytes": self.data.len(),
            "truncated": self.data.len() < self.total_bytes,
        })
    }

    fn tail(&self, max_bytes: usize) -> Value {
        // Include up to one crossing scalar, then cut the decoded text on a UTF-8 boundary.
        let data = &self.data[self.data.len().saturating_sub(max_bytes + 3)..];
        let text = String::from_utf8_lossy(data);
        let start = text.ceil_char_boundary(text.len().saturating_sub(max_bytes));
        json!({
            "artifact": self.metadata(),
            "text": &text[start..],
            "truncated": data.len() < self.data.len() || start != 0,
        })
    }

    fn lines(&self, offset: usize, limit: usize, literal: &str) -> Value {
        let text = String::from_utf8_lossy(&self.data);
        let mut lines = Vec::new();
        let mut remaining = MAX_PAGE_BYTES;
        let mut next_offset = None;
        let mut truncated = false;
        for (index, line) in text.lines().enumerate().skip(offset - 1) {
            if line.len() < literal.len() {
                continue;
            }
            let Some(hit) = line.find(literal) else {
                continue;
            };
            if lines.len() == limit || (!lines.is_empty() && line.len() > remaining) {
                next_offset = Some(index + 1);
                break;
            }
            // Make progress even on a single huge line, keeping the hit in the preview.
            let start = if hit + literal.len() > remaining {
                hit
            } else {
                0
            };
            let end = line.floor_char_boundary(start + remaining);
            let clipped = start != 0 || end != line.len();
            truncated |= clipped;
            lines.push(json!({"line": index + 1, "text": &line[start..end], "truncated": clipped}));
            remaining -= end - start;
        }
        json!({
            "artifact": self.metadata(),
            "lines": lines,
            "nextOffset": next_offset,
            "truncated": truncated || next_offset.is_some(),
        })
    }
}

/// A small FIFO shared only by host calls within one REPL workspace generation.
#[derive(Default)]
pub struct OutputStore(Mutex<VecDeque<Arc<Artifact>>>);

impl OutputStore {
    pub(super) fn retain(&self, data: Vec<u8>, total_bytes: usize) -> Value {
        debug_assert!(data.len() <= MAX_STREAM_BYTES);
        let artifact = Arc::new(Artifact {
            id: format!("out-{}", Uuid::new_v4().simple()),
            total_bytes,
            data: data.into_boxed_slice(),
        });
        let metadata = artifact.metadata();
        let mut entries = self.0.lock().unwrap();
        entries.push_back(artifact);
        let mut size: usize = entries.iter().map(|a| a.data.len()).sum();
        while entries.len() > MAX_STREAMS || size > MAX_STORE_BYTES {
            size -= entries.pop_front().unwrap().data.len();
        }
        metadata
    }

    fn get(&self, id: &str) -> Result<Arc<Artifact>, CapabilityError> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .find(|a| a.id == id)
            .cloned()
            .ok_or_else(|| {
                CapabilityError::exec(
                    "OutputNotFoundError",
                    "Output not found in this workspace (unknown, evicted, or expired).",
                )
            })
    }
}

#[derive(Clone, Copy)]
enum Read {
    Tail,
    Lines,
    Search,
}

struct ReadOutput(CapabilityMeta, Read);

#[async_trait]
impl Capability for ReadOutput {
    fn meta(&self) -> &CapabilityMeta {
        &self.0
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let invalid = |msg: &str| CapabilityError::invalid_args(self.0.public_name(), msg);
        let number = |key: &str, default: usize, max: usize| {
            let Some(value) = args.get(key) else {
                return Ok(default);
            };
            value
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .filter(|n| (1..=max).contains(n))
                .ok_or_else(|| invalid(&format!("{key} must be an integer in 1..={max}.")))
        };
        let id = args
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("Missing output id."))?;
        let artifact = ctx.outputs.get(id)?;
        let literal = match self.1 {
            Read::Tail => return Ok(artifact.tail(number("maxBytes", 8192, MAX_PAGE_BYTES)?)),
            Read::Lines => "",
            Read::Search => args
                .get("literal")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty() && !s.contains('\n'))
                .ok_or_else(|| invalid("Expected a nonempty single-line literal."))?,
        };
        Ok(artifact.lines(
            number("offset", 1, usize::MAX)?,
            number("limit", 100, MAX_LINES)?,
            literal,
        ))
    }
}

pub(crate) fn artifact_meta_schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "bytes", "retainedBytes", "truncated"],
        "properties": {
            "id": { "type": "string" },
            "bytes": { "type": "integer" },
            "retainedBytes": { "type": "integer" },
            "truncated": { "type": "boolean" }
        }
    })
}

pub fn register(catalog: &CapabilityCatalog) {
    let artifact = artifact_meta_schema();
    let line_item = json!({
        "type": "object",
        "required": ["line", "text", "truncated"],
        "properties": {
            "line": { "type": "integer" },
            "text": { "type": "string" },
            "truncated": { "type": "boolean" }
        }
    });
    for (read, name, description) in [
        (Read::Tail, "tail", "Read the bounded text tail of a captured stdoutArtifact or stderrArtifact by id (default 8192 bytes)."),
        (Read::Lines, "lines", "Read numbered lines of a captured artifact by id. Offset is a 1-based line in retained output; continue at nextOffset."),
        (Read::Search, "search", "Find lines containing a case-sensitive literal in a captured artifact by id. Offset is a 1-based line in retained output; continue at nextOffset."),
    ] {
        let mut required = vec!["id"];
        let mut properties = json!({"id": {"type": "string"}});
        let result_schema = if matches!(read, Read::Tail) {
            properties["maxBytes"] = json!({"type": "integer", "minimum": 1, "maximum": MAX_PAGE_BYTES});
            json!({
                "type": "object",
                "required": ["artifact", "text", "truncated"],
                "properties": {
                    "artifact": artifact,
                    "text": { "type": "string" },
                    "truncated": { "type": "boolean" }
                }
            })
        } else {
            properties["offset"] = json!({"type": "integer", "minimum": 1});
            properties["limit"] = json!({"type": "integer", "minimum": 1, "maximum": MAX_LINES});
            if matches!(read, Read::Search) {
                required.push("literal");
                properties["literal"] = json!({"type": "string", "minLength": 1});
            }
            json!({
                "type": "object",
                "required": ["artifact", "lines", "nextOffset", "truncated"],
                "properties": {
                    "artifact": artifact,
                    "lines": { "type": "array", "items": line_item },
                    "nextOffset": { "type": ["integer", "null"] },
                    "truncated": { "type": "boolean" }
                }
            })
        };
        catalog.register(Arc::new(ReadOutput(CapabilityMeta {
            tool_name: format!("__cant_output_{name}"),
            api_path: vec!["output".into(), name.into()],
            description: description.into(),
            params_schema: json!({
                "type": "object", "additionalProperties": false,
                "required": required, "properties": properties,
            }),
            result_schema,
            argument_mode: ArgumentMode::Single,
            language_hints: Map::from_iter([("steel".into(), json!({ "positional": required }))]),
        }, read)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pages_search_retained_lines_literally_and_preserve_line_numbers() {
        let store = OutputStore::default();
        let data = "rose.*\r\nrosebud\nfir.*\n🌱x";
        let meta = store.retain(data.as_bytes().to_vec(), data.len());
        let artifact = store.get(meta["id"].as_str().unwrap()).unwrap();
        let page = artifact.lines(1, 1, ".*");
        assert_eq!(page["artifact"], meta);
        assert_eq!(
            page["lines"],
            json!([{"line": 1, "text": "rose.*", "truncated": false}])
        );
        assert_eq!(page["nextOffset"], 3);
        assert_eq!(page["truncated"], true);
        let next = artifact.lines(3, 1, ".*");
        assert_eq!(next["lines"][0]["text"], "fir.*");
        assert_eq!(next["truncated"], false);
        assert!(next["nextOffset"].is_null());
        assert_eq!(artifact.lines(2, 2, "")["lines"][0]["text"], "rosebud");
        assert_eq!(artifact.tail(4)["text"], "x");
        assert_eq!(artifact.tail(5)["text"], "🌱x");
        assert_eq!(artifact.tail(data.len())["truncated"], false);
    }

    #[test]
    fn oversized_lines_are_bounded_without_hiding_matches_or_blocking_paging() {
        let data = format!("{}flower\nseed", "葉".repeat(MAX_PAGE_BYTES));
        let store = OutputStore::default();
        let meta = store.retain(data.as_bytes().to_vec(), data.len());
        let artifact = store.get(meta["id"].as_str().unwrap()).unwrap();
        let page = artifact.lines(1, 10, "");
        assert!(page["lines"][0]["text"].as_str().unwrap().len() <= MAX_PAGE_BYTES);
        assert_eq!(page["lines"][0]["truncated"], true);
        assert_eq!(page["nextOffset"], 2);
        let search = artifact.lines(1, 10, "flower");
        assert_eq!(search["lines"][0]["text"], "flower");
        assert_eq!(search["truncated"], true);
    }

    #[test]
    fn handles_are_workspace_local_and_evicted_by_count_or_bytes() {
        let store = OutputStore::default();
        let first = store.retain(vec![], 0);
        let id = first["id"].as_str().unwrap();
        assert!(OutputStore::default().get(id).is_err());
        assert!(store.get("/workspace/demo/log").is_err());
        for _ in 1..MAX_STREAMS {
            store.retain(vec![], 0);
        }
        assert!(store.get(id).is_ok());
        let first_full = store.retain(vec![0; MAX_STREAM_BYTES], MAX_STREAM_BYTES);
        assert!(store.get(id).is_err());
        let full_id = first_full["id"].as_str().unwrap();
        for _ in 1..MAX_STORE_BYTES / MAX_STREAM_BYTES {
            store.retain(vec![0; MAX_STREAM_BYTES], MAX_STREAM_BYTES);
        }
        assert!(store.get(full_id).is_ok());
        let last = store.retain(vec![1], 1);
        assert!(store.get(full_id).is_err());
        assert!(store.get(last["id"].as_str().unwrap()).is_ok());
    }
}
