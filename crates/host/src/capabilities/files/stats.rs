//! Streaming file/line/byte statistics across one or more workspace targets.
use super::{
    build_globset, is_hidden_rel, resolve_path, to_posix, CapabilityError, MAX_BATCH_ITEMS,
};
use ignore::WalkBuilder;
use serde_json::{json, Value};
use std::{
    fs,
    io::{self, Read},
    path::Path,
};

const DEFAULT_MAX_FILES: usize = 10_000;
const HARD_MAX_FILES: usize = 50_000;
const CHUNK_BYTES: usize = 64 * 1024;

fn invalid(message: impl Into<String>) -> CapabilityError {
    CapabilityError::invalid_args("files.stats", message.into())
}

enum FileKind {
    Text { lines: u64, bytes: u64 },
    Binary,
}

fn inspect_file(path: &Path, buf: &mut [u8]) -> io::Result<FileKind> {
    let mut file = fs::File::open(path)?;
    let mut carry_len = 0usize;
    let mut total_bytes = 0u64;
    let mut newlines = 0u64;
    let mut last_byte = None;
    loop {
        let n = file.read(&mut buf[carry_len..])?;
        if n == 0 {
            break;
        }
        let fresh = &buf[carry_len..carry_len + n];
        if fresh.contains(&0) {
            return Ok(FileKind::Binary);
        }
        total_bytes += n as u64;
        newlines += fresh.iter().filter(|&&b| b == b'\n').count() as u64;
        last_byte = Some(fresh[n - 1]);

        let slice = &buf[..carry_len + n];
        match std::str::from_utf8(slice) {
            Ok(_) => carry_len = 0,
            Err(e) => {
                if e.error_len().is_some() {
                    return Ok(FileKind::Binary);
                }
                let valid = e.valid_up_to();
                let rem = slice.len() - valid;
                buf.copy_within(valid..slice.len(), 0);
                carry_len = rem;
            }
        }
    }
    if carry_len > 0 {
        return Ok(FileKind::Binary);
    }
    let lines = if total_bytes == 0 {
        0
    } else if last_byte == Some(b'\n') {
        newlines
    } else {
        newlines + 1
    };
    Ok(FileKind::Text {
        lines,
        bytes: total_bytes,
    })
}

pub(super) fn collect(cwd: &Path, args: &Value) -> Result<Value, CapabilityError> {
    let targets: Vec<String> = match (args.get("path"), args.get("paths")) {
        (Some(_), Some(_)) => return Err(invalid("Specify path or paths, not both.")),
        (_, Some(Value::Array(paths))) if (1..=MAX_BATCH_ITEMS).contains(&paths.len()) => paths
            .iter()
            .map(|p| {
                p.as_str()
                    .map(ToString::to_string)
                    .ok_or_else(|| invalid("Expected a path string."))
            })
            .collect::<Result<Vec<_>, _>>()?,
        (_, Some(_)) => return Err(invalid(format!("Expected 1..={MAX_BATCH_ITEMS} paths."))),
        (Some(p), None) => vec![p
            .as_str()
            .ok_or_else(|| invalid("Expected a path string."))?
            .to_string()],
        (None, None) => vec![".".to_string()],
    };
    let excludes: Vec<String> = match args.get("exclude") {
        None => Vec::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|v| {
                v.as_str()
                    .map(ToString::to_string)
                    .ok_or_else(|| invalid("Each exclude entry must be a string."))
            })
            .collect::<Result<Vec<_>, _>>()?,
        Some(_) => return Err(invalid("exclude must be an array of glob strings.")),
    };
    let respect_gitignore = match args.get("respectGitignore") {
        None => true,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(invalid("respectGitignore must be a boolean.")),
    };
    let include_hidden = match args.get("includeHidden") {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(invalid("includeHidden must be a boolean.")),
    };
    let max_files = match args.get("maxFiles") {
        None => DEFAULT_MAX_FILES,
        Some(v) => v
            .as_u64()
            .filter(|&n| (1..=HARD_MAX_FILES as u64).contains(&n))
            .ok_or_else(|| {
                invalid(format!(
                    "maxFiles must be an integer between 1 and {HARD_MAX_FILES}"
                ))
            })? as usize,
    };

    let exclude_set = build_globset(&excludes)?;
    let mut buf = vec![0u8; 4 + CHUNK_BYTES];
    let mut entries = Vec::with_capacity(targets.len());
    let mut total_files = 0u64;
    let mut total_lines = 0u64;
    let mut total_bytes = 0u64;
    let mut total_binary = 0u64;
    let mut inspected = 0usize;
    let mut overall_limit = false;

    for target in targets {
        let root = resolve_path(cwd, &target)?;
        fs::metadata(&root)
            .map_err(|e| CapabilityError::exec("FileReadError", format!("{target}: {e}")))?;
        let display = root
            .strip_prefix(cwd)
            .ok()
            .map(|rel| {
                if rel.as_os_str().is_empty() {
                    ".".to_string()
                } else {
                    to_posix(rel)
                }
            })
            .unwrap_or_else(|| to_posix(&root));

        let mut files = 0u64;
        let mut lines = 0u64;
        let mut bytes = 0u64;
        let mut binary_files = 0u64;
        let mut entry_limit = false;

        let mut builder = WalkBuilder::new(&root);
        builder
            .hidden(!include_hidden)
            .git_ignore(respect_gitignore)
            .git_global(respect_gitignore)
            .git_exclude(respect_gitignore)
            .filter_entry(|e| e.depth() == 0 || e.file_name() != ".git")
            .sort_by_file_path(|a, b| a.cmp(b));

        for result in builder.build() {
            let Ok(entry) = result else { continue };
            let is_file = if entry.depth() == 0 {
                fs::metadata(entry.path()).is_ok_and(|m| m.is_file())
            } else {
                entry.file_type().is_some_and(|ft| ft.is_file())
            };
            if !is_file {
                continue;
            }
            if entry.depth() > 0 {
                let rel = entry.path().strip_prefix(&root).unwrap_or(entry.path());
                if !include_hidden && is_hidden_rel(rel) {
                    continue;
                }
                if exclude_set.is_match(rel) {
                    continue;
                }
            }
            if inspected >= max_files {
                entry_limit = true;
                overall_limit = true;
                break;
            }
            inspected += 1;
            match inspect_file(entry.path(), &mut buf) {
                Ok(FileKind::Text {
                    lines: file_lines,
                    bytes: file_bytes,
                }) => {
                    files += 1;
                    lines += file_lines;
                    bytes += file_bytes;
                }
                Ok(FileKind::Binary) => {
                    binary_files += 1;
                }
                Err(_) => continue,
            }
        }

        total_files += files;
        total_lines += lines;
        total_bytes += bytes;
        total_binary += binary_files;
        entries.push(json!({
            "path": display,
            "files": files,
            "lines": lines,
            "bytes": bytes,
            "binaryFiles": binary_files,
            "limitReached": entry_limit,
        }));
    }

    Ok(json!({
        "entries": entries,
        "totals": {
            "files": total_files,
            "lines": total_lines,
            "bytes": total_bytes,
            "binaryFiles": total_binary,
        },
        "limitReached": overall_limit,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_text_handles_binaries_gitignore_hidden_and_utf8_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path();
        fs::create_dir(cwd.join(".git")).unwrap();
        fs::write(cwd.join(".git/config"), "git internal\n").unwrap();
        fs::write(cwd.join(".gitignore"), "ignored.txt\n").unwrap();
        fs::write(cwd.join("a.txt"), "one\ntwo\n").unwrap(); // 2 lines, 8 bytes
        fs::write(cwd.join("no_lf.txt"), "solo").unwrap(); // 1 line, 4 bytes
        fs::write(cwd.join("empty.txt"), "").unwrap(); // 0 lines, 0 bytes
        fs::write(cwd.join("ignored.txt"), "skip\n").unwrap();
        fs::write(cwd.join(".secret.txt"), "hidden\n").unwrap();
        fs::write(cwd.join("nul.bin"), b"abc\0def").unwrap();
        fs::write(cwd.join("bad_utf8.bin"), b"abc\xffdef").unwrap();
        fs::write(cwd.join("trunc_utf8.bin"), b"abc\xc3").unwrap();

        // Multi-byte UTF-8 character straddling the 64 KiB streaming chunk boundary.
        let mut boundary = vec![b'a'; CHUNK_BYTES - 2];
        boundary.extend_from_slice("🦀\n".as_bytes());
        let boundary_len = boundary.len() as u64;
        fs::write(cwd.join("utf8_chunk.txt"), &boundary).unwrap(); // 1 line

        // Defaults: respectGitignore=true, includeHidden=false.
        let reply = collect(cwd, &json!({})).unwrap();
        assert_eq!(
            reply,
            json!({
                "entries": [{
                    "path": ".",
                    "files": 4,
                    "lines": 4,
                    "bytes": 8 + 4 + boundary_len,
                    "binaryFiles": 3,
                    "limitReached": false,
                }],
                "totals": {
                    "files": 4,
                    "lines": 4,
                    "bytes": 8 + 4 + boundary_len,
                    "binaryFiles": 3,
                },
                "limitReached": false,
            })
        );

        // Toggle respectGitignore=false: picks up ignored.txt.
        let unignored = collect(cwd, &json!({"respectGitignore": false})).unwrap();
        assert_eq!(unignored["totals"]["files"], 5);
        assert_eq!(unignored["totals"]["lines"], 5);
        assert_eq!(unignored["totals"]["binaryFiles"], 3);

        // Toggle includeHidden=true: picks up .gitignore and .secret.txt, still skips .git/config.
        let with_hidden = collect(cwd, &json!({"includeHidden": true})).unwrap();
        assert_eq!(with_hidden["totals"]["files"], 6);

        // Exclude globs.
        let excluded = collect(cwd, &json!({"exclude": ["*.bin", "utf8_chunk.txt"]})).unwrap();
        assert_eq!(excluded["totals"]["files"], 3);
        assert_eq!(excluded["totals"]["binaryFiles"], 0);

        // Mutual exclusion, multi-path totals, single file target, and maxFiles cap.
        assert!(collect(cwd, &json!({"path": ".", "paths": ["."]})).is_err());
        let pair = collect(cwd, &json!({"paths": ["a.txt", "nul.bin"]})).unwrap();
        assert_eq!(pair["entries"].as_array().unwrap().len(), 2);
        assert_eq!(pair["totals"]["files"], 1);
        assert_eq!(pair["totals"]["lines"], 2);
        assert_eq!(pair["totals"]["binaryFiles"], 1);

        let capped = collect(cwd, &json!({"maxFiles": 2})).unwrap();
        assert_eq!(capped["limitReached"], true);
        assert_eq!(capped["entries"][0]["limitReached"], true);
        assert_eq!(
            capped["totals"]["files"].as_u64().unwrap()
                + capped["totals"]["binaryFiles"].as_u64().unwrap(),
            2
        );

        #[cfg(unix)]
        {
            let link = cwd.join("link_to_a.txt");
            std::os::unix::fs::symlink(cwd.join("a.txt"), &link).unwrap();
            let linked = collect(cwd, &json!({"path": "link_to_a.txt"})).unwrap();
            assert_eq!(
                linked,
                json!({
                    "entries": [{
                        "path": "link_to_a.txt",
                        "files": 1,
                        "lines": 2,
                        "bytes": 8,
                        "binaryFiles": 0,
                        "limitReached": false,
                    }],
                    "totals": {
                        "files": 1,
                        "lines": 2,
                        "bytes": 8,
                        "binaryFiles": 0,
                    },
                    "limitReached": false,
                })
            );
        }
    }
}
