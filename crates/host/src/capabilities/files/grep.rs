//! Ripgrep supplies line matching; Cant owns file selection and bounded structured output.
use super::{
    build_globset, resolve_path, to_posix, CapabilityError, MAX_BATCH_ITEMS,
    MAX_BATCH_RESULT_BYTES, MAX_GREP_FILE_BYTES, MAX_SEARCH_RESULTS,
};
use grep_matcher::Matcher;
use grep_regex::RegexMatcherBuilder;
use grep_searcher::{sinks::UTF8, SearcherBuilder};
use ignore::WalkBuilder;
use serde_json::{json, Value};
use std::{collections::HashSet, fs, path::Path};

fn invalid(message: impl Into<String>) -> CapabilityError {
    CapabilityError::invalid_args("files.grep", message.into())
}

const MAX_COUNT_FILES: usize = 2_000;

fn clip(line: &str) -> &str {
    &line[..line.floor_char_boundary(2000)]
}

pub(super) fn search(cwd: &Path, args: &Value) -> Result<Value, CapabilityError> {
    let pattern = args["pattern"]
        .as_str()
        .ok_or_else(|| invalid("Missing 'pattern'."))?;
    let roots = match (args.get("path"), args.get("paths")) {
        (Some(_), Some(_)) => return Err(invalid("Specify path or paths, not both.")),
        (_, Some(Value::Array(paths))) if (1..=MAX_BATCH_ITEMS).contains(&paths.len()) => paths
            .iter()
            .map(|p| {
                resolve_path(
                    cwd,
                    p.as_str()
                        .ok_or_else(|| invalid("Expected a path string."))?,
                )
            })
            .collect::<Result<Vec<_>, _>>()?,
        (_, Some(_)) => return Err(invalid(format!("Expected 1..={MAX_BATCH_ITEMS} paths."))),
        _ => vec![resolve_path(cwd, args["path"].as_str().unwrap_or("."))?],
    };
    let glob = args["glob"]
        .as_str()
        .map(|g| build_globset(&[g.to_owned()]))
        .transpose()?;
    let count_only = match args.get("countOnly") {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(invalid("countOnly must be a boolean.")),
    };
    let limit = if count_only {
        args["limit"]
            .as_u64()
            .unwrap_or(MAX_COUNT_FILES as u64)
            .clamp(1, MAX_COUNT_FILES as u64) as usize
    } else {
        args["limit"]
            .as_u64()
            .unwrap_or(200)
            .clamp(1, MAX_SEARCH_RESULTS as u64) as usize
    };
    let context = match args.get("context") {
        None => 0,
        Some(value) => value.as_u64().filter(|&n| n <= 20).ok_or_else(|| {
            invalid(format!(
                "context must be an integer between 0 and 20 (got {value})"
            ))
        })? as usize,
    };
    if count_only && context > 0 {
        return Err(invalid("countOnly cannot be combined with context > 0."));
    }
    let matcher = RegexMatcherBuilder::new()
        .case_insensitive(args["ignoreCase"] == true)
        .fixed_strings(args["literal"] == true)
        .line_terminator(Some(b'\n'))
        .build(pattern)
        .map_err(|e| invalid(format!("Invalid regex: {e}")))?;
    let mut searcher = SearcherBuilder::new()
        .bom_sniffing(false)
        .line_number(true)
        .build();
    if count_only {
        return search_counts(cwd, &roots, glob.as_ref(), &matcher, &mut searcher, limit);
    }
    let mut matches = Vec::new();
    let mut limit_reached = false;
    let mut remaining = MAX_BATCH_RESULT_BYTES - br#"{"matches":[],"limitReached":false}"#.len();
    // Many short context lines can hit the guest JSON node limit before the
    // byte limit. Reserve the envelope and count the larger projected hit.
    let mut nodes = 65_536 - 3;
    let mut seen = HashSet::new();
    'roots: for root in &roots {
        let walker = WalkBuilder::new(root)
            .hidden(false)
            .filter_entry(|e| e.depth() == 0 || e.file_name() != ".git")
            .sort_by_file_path(|a, b| a.cmp(b))
            .build();
        for entry in walker.flatten() {
            let path = entry.path();
            if entry.depth() > 0 && !entry.file_type().is_some_and(|ft| ft.is_file()) {
                continue;
            }
            let relative = if entry.depth() == 0 {
                Path::new(entry.file_name())
            } else {
                path.strip_prefix(root).unwrap_or(path)
            };
            if glob.as_ref().is_some_and(|g| !g.is_match(relative)) {
                continue;
            }
            if seen.contains(path) {
                continue;
            }
            if !fs::metadata(path).is_ok_and(|m| m.is_file() && m.len() <= MAX_GREP_FILE_BYTES) {
                continue;
            }
            let Ok(text) = fs::read_to_string(path) else {
                continue;
            };
            if text.as_bytes().contains(&0) {
                continue;
            }
            let display = to_posix(path.strip_prefix(cwd).unwrap_or(path));
            // Only index lines when a matching file actually needs context. Context belongs
            // to the hit, never to the hit count or the file read-coverage ledger.
            let start = matches.len();
            let mut lines = None;
            let sink = UTF8(|number, raw| {
                if matches.len() == limit {
                    limit_reached = true;
                    return Ok(false);
                }
                let line = raw.strip_suffix('\n').unwrap_or(raw);
                let Some(found) = matcher
                    .find(line.as_bytes())
                    .expect("infallible regex matcher")
                else {
                    return Ok(true);
                };
                let column = line[..line.floor_char_boundary(found.start())]
                    .chars()
                    .count()
                    + 1;
                let mut hit =
                    json!({"path": display, "line": number, "column": column, "text": clip(line)});
                if context > 0 {
                    let lines = lines
                        .get_or_insert_with(|| text.split_terminator('\n').collect::<Vec<_>>());
                    let index = number as usize - 1;
                    let clipped = |slice: &[&str]| {
                        Value::Array(slice.iter().map(|s| Value::from(clip(s))).collect())
                    };
                    hit["before"] = clipped(&lines[index.saturating_sub(context)..index]);
                    hit["after"] = clipped(&lines[index + 1..lines.len().min(index + 1 + context)]);
                }
                let bytes = serde_json::to_vec(&hit).expect("JSON value").len() + 1;
                let cost = 6 + ["before", "after"]
                    .iter()
                    .filter_map(|key| hit[*key].as_array())
                    .map(|lines| lines.len() + 1)
                    .sum::<usize>();
                if bytes > remaining || cost > nodes {
                    limit_reached = true;
                    return Ok(false);
                }
                remaining -= bytes;
                nodes -= cost;
                matches.push(hit);
                Ok(true)
            });
            searcher
                .search_slice(&matcher, text.as_bytes(), sink)
                .map_err(|e| CapabilityError::exec("SearchError", e.to_string()))?;
            if limit_reached {
                break 'roots;
            }
            // Bound overlap tracking by the result limit, not by repository size.
            if roots.len() > 1 && matches.len() > start {
                seen.insert(path.to_owned());
            }
        }
    }
    Ok(json!({"matches": matches, "limitReached": limit_reached}))
}

fn search_counts(
    cwd: &Path,
    roots: &[std::path::PathBuf],
    glob: Option<&globset::GlobSet>,
    matcher: &grep_regex::RegexMatcher,
    searcher: &mut grep_searcher::Searcher,
    limit: usize,
) -> Result<Value, CapabilityError> {
    let mut counts: Vec<(String, usize)> = Vec::new();
    let mut limit_reached = false;
    let mut seen = HashSet::new();
    'roots: for root in roots {
        let walker = WalkBuilder::new(root)
            .hidden(false)
            .filter_entry(|e| e.depth() == 0 || e.file_name() != ".git")
            .sort_by_file_path(|a, b| a.cmp(b))
            .build();
        for entry in walker.flatten() {
            let path = entry.path();
            if entry.depth() > 0 && !entry.file_type().is_some_and(|ft| ft.is_file()) {
                continue;
            }
            let relative = if entry.depth() == 0 {
                Path::new(entry.file_name())
            } else {
                path.strip_prefix(root).unwrap_or(path)
            };
            if glob.is_some_and(|g| !g.is_match(relative)) {
                continue;
            }
            if seen.contains(path) {
                continue;
            }
            if !fs::metadata(path).is_ok_and(|m| m.is_file() && m.len() <= MAX_GREP_FILE_BYTES) {
                continue;
            }
            let Ok(text) = fs::read_to_string(path) else {
                continue;
            };
            if text.as_bytes().contains(&0) {
                continue;
            }
            let mut file_count: usize = 0;
            let sink = UTF8(|_number, raw| {
                let line = raw.strip_suffix('\n').unwrap_or(raw);
                if matcher
                    .find(line.as_bytes())
                    .expect("infallible regex matcher")
                    .is_some()
                {
                    file_count += 1;
                }
                Ok(true)
            });
            searcher
                .search_slice(matcher, text.as_bytes(), sink)
                .map_err(|e| CapabilityError::exec("SearchError", e.to_string()))?;
            if file_count > 0 {
                if counts.len() == MAX_COUNT_FILES {
                    limit_reached = true;
                    break 'roots;
                }
                let display = to_posix(path.strip_prefix(cwd).unwrap_or(path));
                counts.push((display, file_count));
                if roots.len() > 1 {
                    seen.insert(path.to_owned());
                }
            }
        }
    }
    counts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    if counts.len() > limit {
        counts.truncate(limit);
        limit_reached = true;
    }
    let mut out_counts = Vec::with_capacity(counts.len());
    let mut total_matches: u64 = 0;
    let mut remaining = MAX_BATCH_RESULT_BYTES
        - br#"{"counts":[],"totalMatches":18446744073709551615,"limitReached":false}"#.len();
    for (path, count) in counts {
        let item = json!({"path": path, "count": count});
        let bytes = serde_json::to_vec(&item).expect("JSON value").len() + 1;
        if bytes > remaining {
            limit_reached = true;
            break;
        }
        remaining -= bytes;
        total_matches += count as u64;
        out_counts.push(item);
    }
    Ok(json!({
        "counts": out_counts,
        "totalMatches": total_matches,
        "limitReached": limit_reached,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_roots_ignore_rules_and_one_global_limit() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path();
        fs::create_dir(cwd.join(".git")).unwrap();
        fs::write(cwd.join(".gitignore"), "ignored.rs\n").unwrap();
        for name in ["z.rs", "a.rs", "ignored.rs", ".git/data.rs", "notes.md"] {
            fs::write(cwd.join(name), "α A.B\na-b\n").unwrap();
        }
        fs::write(cwd.join("binary.rs"), b"a.b\0").unwrap();
        fs::write(cwd.join("invalid.rs"), b"a.b\xff").unwrap();
        let mut args = json!({"pattern":"a.b", "literal":true, "ignoreCase":true, "paths":["z.rs", "."], "glob":"*.rs", "limit":2});
        let reply = search(cwd, &args).unwrap();
        assert_eq!(
            reply,
            json!({"matches":[
            {"path":"z.rs", "line":1, "column":3, "text":"α A.B"},
            {"path":"a.rs", "line":1, "column":3, "text":"α A.B"}
        ], "limitReached":false})
        );
        args["limit"] = json!(1);
        let reply = search(cwd, &args).unwrap();
        assert_eq!(reply["limitReached"], true);
        assert_eq!(reply["matches"].as_array().unwrap().len(), 1);
        args["path"] = json!(".");
        assert!(search(cwd, &args).is_err());
    }

    #[test]
    fn context_does_not_count_as_hits_and_stays_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("demo");
        fs::write(&file, "start\nline 1\nline 2\nend").unwrap();
        let mut args = json!({"path":"demo", "pattern":r"^line \d$", "context":2, "limit":2});
        let reply = search(dir.path(), &args).unwrap();
        assert_eq!(reply["matches"][0]["before"], json!(["start"]));
        assert_eq!(reply["matches"][0]["after"], json!(["line 2", "end"]));
        assert_eq!(reply["matches"][1]["after"], json!(["end"]));
        assert_eq!(reply["limitReached"], false);
        args["context"] = json!(-1);
        assert!(search(dir.path(), &args).is_err());
        fs::write(file, format!("{}\n", "λ".repeat(1200)).repeat(100)).unwrap();
        let reply = search(dir.path(), &json!({"pattern":"λ", "context":20})).unwrap();
        assert_eq!(reply["limitReached"], true);
        assert!(serde_json::to_vec(&reply).unwrap().len() <= MAX_BATCH_RESULT_BYTES);
    }

    #[test]
    fn count_only_returns_exact_sorted_counts_and_rejects_context() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path();
        // >500 total matches across files: verify exact per-file counts with no 500-match truncation.
        fs::write(cwd.join("big.rs"), "needle\n".repeat(600)).unwrap();
        fs::write(cwd.join("med.rs"), "needle\n".repeat(250)).unwrap();
        fs::write(cwd.join("alpha.rs"), "needle\n".repeat(250)).unwrap();
        fs::write(cwd.join("empty.rs"), "other\n").unwrap();
        fs::write(cwd.join("bin.rs"), b"needle\0\n").unwrap();

        let reply = search(cwd, &json!({"pattern": "needle", "countOnly": true})).unwrap();
        assert_eq!(
            reply,
            json!({
                "counts": [
                    {"path": "big.rs", "count": 600},
                    {"path": "alpha.rs", "count": 250},
                    {"path": "med.rs", "count": 250},
                ],
                "totalMatches": 1100,
                "limitReached": false,
            })
        );
        assert!(reply.get("matches").is_none());

        // Overlapping roots do not double-count, and :limit returns top-N by descending count.
        let limited = search(
            cwd,
            &json!({"pattern": "needle", "countOnly": true, "paths": ["med.rs", "."], "limit": 2}),
        )
        .unwrap();
        assert_eq!(
            limited,
            json!({
                "counts": [
                    {"path": "big.rs", "count": 600},
                    {"path": "alpha.rs", "count": 250},
                ],
                "totalMatches": 850,
                "limitReached": true,
            })
        );

        // :count-only true + :context > 0 is rejected as invalid_args.
        let err = search(
            cwd,
            &json!({"pattern": "needle", "countOnly": true, "context": 2}),
        )
        .unwrap_err();
        assert_eq!(err.name(), "ToolArgumentError");
        // :context 0 with :count-only true is allowed.
        assert!(search(
            cwd,
            &json!({"pattern": "needle", "countOnly": true, "context": 0}),
        )
        .is_ok());
    }
}
