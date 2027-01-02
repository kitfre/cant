//! Strictly scoped file reads inside a workspace slot root using `openat` + `O_NOFOLLOW`
//! component-by-component traversal (no symlink escapes, no `..`, no `.git`/`.jj`, no binaries).

use super::PoolFailure;
use cant_protocol::pool::PoolError;
use rustix::fs::{fstat, openat, FileType, Mode, OFlags, CWD};
use std::fs::File;
use std::io::Read;
use std::os::fd::OwnedFd;
use std::path::Path;

/// Hard byte cap for reading a file into memory (1 MiB).
pub const MAX_READ_FILE_BYTES: u64 = 1024 * 1024;

/// Maximum UTF-8 bytes returned in a single `FileContent.content` slice (256 KiB).
pub const MAX_RETURN_BYTES: usize = 256 * 1024;

/// Default and maximum line slice `limit`.
pub const DEFAULT_LINE_LIMIT: u32 = 200;
pub const MAX_LINE_LIMIT: u32 = 2000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotFileContent {
    pub content: String,
    pub truncated: bool,
    pub total_lines: u32,
}

fn validate_rel_path(rel_path: &str) -> Result<Vec<&str>, PoolFailure> {
    if rel_path.is_empty() || rel_path.contains('\0') {
        return Err(PoolFailure::with_detail(
            PoolError::Unsafe,
            "path must be non-empty and contain no NUL bytes",
        ));
    }
    if rel_path.starts_with('/') || rel_path.ends_with('/') || rel_path.contains('\\') {
        return Err(PoolFailure::with_detail(
            PoolError::Unsafe,
            "path must be a clean relative path inside the slot",
        ));
    }
    let mut parts = Vec::new();
    for comp in rel_path.split('/') {
        if comp.is_empty() || comp == "." || comp == ".." {
            return Err(PoolFailure::with_detail(
                PoolError::Unsafe,
                "path must not contain '.', '..', or empty segments",
            ));
        }
        let trimmed = comp.trim_end_matches(['.', ' ']);
        if trimmed.eq_ignore_ascii_case(".git") || trimmed.eq_ignore_ascii_case(".jj") {
            return Err(PoolFailure::with_detail(
                PoolError::Unsafe,
                "VCS metadata paths (.git, .jj) are not readable",
            ));
        }
        parts.push(comp);
    }
    Ok(parts)
}

fn open_slot_file_nofollow(slot_root: &Path, components: &[&str]) -> Result<OwnedFd, PoolFailure> {
    let mut dir_fd = openat(
        CWD,
        slot_root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| PoolFailure::with_detail(PoolError::NotFound, "slot directory unavailable"))?;

    let (parents, file_name) = components.split_at(components.len() - 1);
    for comp in parents {
        dir_fd = openat(
            &dir_fd,
            *comp,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|err| map_open_err(err, comp))?;
    }

    let fd = openat(
        &dir_fd,
        file_name[0],
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|err| map_open_err(err, file_name[0]))?;

    let st = fstat(&fd).map_err(|_| PoolFailure::new(PoolError::Unsafe))?;
    if FileType::from_raw_mode(st.st_mode) != FileType::RegularFile {
        return Err(PoolFailure::with_detail(
            PoolError::Unsafe,
            "target path is not a regular file",
        ));
    }
    if st.st_size < 0 || (st.st_size as u64) > MAX_READ_FILE_BYTES {
        return Err(PoolFailure::with_detail(
            PoolError::InvalidRequest,
            format!("file exceeds maximum readable size ({MAX_READ_FILE_BYTES} bytes)"),
        ));
    }
    Ok(fd)
}

fn map_open_err(err: rustix::io::Errno, comp: &str) -> PoolFailure {
    if err == rustix::io::Errno::LOOP {
        PoolFailure::with_detail(
            PoolError::Unsafe,
            format!("symlinks are not permitted ('{comp}')"),
        )
    } else if err == rustix::io::Errno::NOENT {
        PoolFailure::with_detail(PoolError::NotFound, format!("path not found ('{comp}')"))
    } else if err == rustix::io::Errno::NOTDIR {
        PoolFailure::with_detail(
            PoolError::Unsafe,
            format!("non-directory path segment ('{comp}')"),
        )
    } else {
        PoolFailure::with_detail(
            PoolError::Unsafe,
            format!("cannot safely open '{comp}': {err}"),
        )
    }
}

/// Safely read a bounded UTF-8 line slice from `rel_path` strictly inside `slot_root`.
///
/// `offset` is 1-based (default `1`); `limit` is clamped to `1..=2000` (default `200`).
pub fn read_slot_file(
    slot_root: &Path,
    rel_path: &str,
    offset: Option<u32>,
    limit: Option<u32>,
) -> Result<SlotFileContent, PoolFailure> {
    let components = validate_rel_path(rel_path)?;
    let fd = open_slot_file_nofollow(slot_root, &components)?;

    let file = File::from(fd);
    let mut raw = Vec::new();
    file.take(MAX_READ_FILE_BYTES + 1)
        .read_to_end(&mut raw)
        .map_err(|e| PoolFailure::with_detail(PoolError::Unsafe, format!("read failed: {e}")))?;
    if raw.len() as u64 > MAX_READ_FILE_BYTES {
        return Err(PoolFailure::with_detail(
            PoolError::InvalidRequest,
            format!("file exceeds maximum readable size ({MAX_READ_FILE_BYTES} bytes)"),
        ));
    }
    if raw.contains(&0) {
        return Err(PoolFailure::with_detail(
            PoolError::InvalidRequest,
            "binary files are not supported",
        ));
    }
    let text = String::from_utf8(raw).map_err(|_| {
        PoolFailure::with_detail(PoolError::InvalidRequest, "file is not valid UTF-8")
    })?;

    let lines: Vec<&str> = text.lines().collect();
    let total_lines = u32::try_from(lines.len()).unwrap_or(u32::MAX);
    let start_idx = offset.unwrap_or(1).saturating_sub(1) as usize;
    let max_lines = limit.unwrap_or(DEFAULT_LINE_LIMIT).clamp(1, MAX_LINE_LIMIT) as usize;

    if start_idx >= lines.len() {
        return Ok(SlotFileContent {
            content: String::new(),
            truncated: false,
            total_lines,
        });
    }

    let end_idx = (start_idx.saturating_add(max_lines)).min(lines.len());
    let mut truncated = end_idx < lines.len();
    let mut content = String::new();
    for (i, line) in lines[start_idx..end_idx].iter().enumerate() {
        let extra = line.len() + usize::from(i > 0);
        if content.len() + extra > MAX_RETURN_BYTES {
            truncated = true;
            break;
        }
        if i > 0 {
            content.push('\n');
        }
        content.push_str(line);
    }

    Ok(SlotFileContent {
        content,
        truncated,
        total_lines,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn scoped_read_file_slices_and_rejects_escapes() {
        let tmp = tempfile::tempdir().unwrap();
        let slot = tmp.path().join("slot");
        let outside = tmp.path().join("secret.txt");
        fs::create_dir_all(slot.join("src")).unwrap();
        fs::create_dir_all(slot.join(".git")).unwrap();
        fs::create_dir_all(slot.join(".jj")).unwrap();
        fs::write(&outside, "top secret\n").unwrap();
        fs::write(slot.join(".git/config"), "[core]\n").unwrap();
        fs::write(slot.join(".jj/state"), "meta\n").unwrap();
        fs::write(slot.join("src/demo.txt"), "l1\nl2\nl3\nl4\nl5\n").unwrap();
        fs::write(slot.join("bin.dat"), b"\x00\x01\x02").unwrap();

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&outside, slot.join("src/link.txt")).unwrap();
            std::os::unix::fs::symlink(tmp.path(), slot.join("escape_dir")).unwrap();
        }

        // Valid bounded slice.
        let r = read_slot_file(&slot, "src/demo.txt", Some(2), Some(2)).unwrap();
        assert_eq!(r.content, "l2\nl3");
        assert!(r.truncated);
        assert_eq!(r.total_lines, 5);

        let r_end = read_slot_file(&slot, "src/demo.txt", Some(4), Some(10)).unwrap();
        assert_eq!(r_end.content, "l4\nl5");
        assert!(!r_end.truncated);
        assert_eq!(r_end.total_lines, 5);

        // Rejects `..`, absolute paths, `.git/`, `.jj/`, NUL bytes, binary, and symlinks.
        for bad in [
            "../secret.txt",
            "src/../../secret.txt",
            "/etc/passwd",
            ".git/config",
            ".GIT/config",
            ".jj/state",
            "src/demo.txt\0",
            "",
        ] {
            let err = read_slot_file(&slot, bad, None, None).unwrap_err();
            assert_eq!(err.code, PoolError::Unsafe, "expected Unsafe for {bad:?}");
        }

        assert_eq!(
            read_slot_file(&slot, "bin.dat", None, None)
                .unwrap_err()
                .code,
            PoolError::InvalidRequest
        );

        #[cfg(unix)]
        {
            assert_eq!(
                read_slot_file(&slot, "src/link.txt", None, None)
                    .unwrap_err()
                    .code,
                PoolError::Unsafe
            );
            assert_eq!(
                read_slot_file(&slot, "escape_dir/secret.txt", None, None)
                    .unwrap_err()
                    .code,
                PoolError::Unsafe
            );
        }
    }
}
