//! Content-addressed zstd blob store for large messages, RoomEnv values, and tool/REPL outputs.

use std::collections::HashSet;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

const ZSTD_LEVEL: i32 = 3;
const PREVIEW_HALF_BYTES: usize = 2048;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredPayload {
    pub inline_text: String,
    pub blob_hash: Option<String>,
    pub raw_bytes: usize,
    pub compressed_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct BlobStore {
    blobs_dir: Option<PathBuf>,
    inline_threshold: usize,
    max_blob_bytes: usize,
}

impl BlobStore {
    pub fn new(blobs_dir: Option<PathBuf>, inline_threshold: usize, max_blob_bytes: usize) -> Self {
        Self {
            blobs_dir,
            inline_threshold: inline_threshold.max(1024),
            max_blob_bytes: max_blob_bytes.max(4096),
        }
    }

    pub fn blobs_dir(&self) -> Option<&Path> {
        self.blobs_dir.as_deref()
    }

    pub fn blob_path(&self, hash: &str) -> Option<PathBuf> {
        let dir = self.blobs_dir.as_ref()?;
        if hash.len() < 4 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        Some(dir.join(&hash[..2]).join(format!("{hash}.zst")))
    }

    /// Store text either inline (if `<= inline_threshold` or in-memory) or as a deduplicated
    /// `zstd` blob under `blobs/<2-hex>/<blake3>.zst` with an inline head/tail preview.
    pub fn put_text(&self, text: &str) -> Result<StoredPayload, String> {
        let bounded = middle_truncate_utf8(text, self.max_blob_bytes);
        let raw_bytes = bounded.len();
        let Some(_) = self.blobs_dir else {
            return Ok(StoredPayload {
                inline_text: bounded,
                blob_hash: None,
                raw_bytes,
                compressed_bytes: 0,
            });
        };
        if raw_bytes <= self.inline_threshold {
            return Ok(StoredPayload {
                inline_text: bounded,
                blob_hash: None,
                raw_bytes,
                compressed_bytes: 0,
            });
        }

        let hash = blake3::hash(bounded.as_bytes()).to_hex().to_string();
        let path = self
            .blob_path(&hash)
            .ok_or_else(|| "invalid blob hash".to_string())?;

        let compressed_bytes = if let Ok(meta) = fs::metadata(&path) {
            meta.len() as usize
        } else {
            let compressed = zstd::bulk::compress(bounded.as_bytes(), ZSTD_LEVEL)
                .map_err(|e| format!("zstd compress failed: {e}"))?;
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)
                    .map_err(|e| format!("create blob dir {}: {e}", parent.display()))?;
            }
            let tmp = path.with_extension(format!("zst.tmp.{}", std::process::id()));
            {
                let mut f = fs::File::create(&tmp)
                    .map_err(|e| format!("create temp blob {}: {e}", tmp.display()))?;
                f.write_all(&compressed)
                    .map_err(|e| format!("write temp blob {}: {e}", tmp.display()))?;
            }
            if let Err(e) = fs::rename(&tmp, &path) {
                let _ = fs::remove_file(&tmp);
                if !path.exists() {
                    return Err(format!("rename blob {}: {e}", path.display()));
                }
            }
            compressed.len()
        };

        Ok(StoredPayload {
            inline_text: head_tail_preview(&bounded, PREVIEW_HALF_BYTES),
            blob_hash: Some(hash),
            raw_bytes,
            compressed_bytes,
        })
    }

    pub(super) fn max_blob_bytes(&self) -> usize {
        self.max_blob_bytes
    }

    /// Err contains a display-only preview, never executable input.
    pub(super) fn resolve_text(
        &self,
        inline_text: &str,
        blob_hash: Option<&str>,
        raw_bytes: usize,
    ) -> Result<String, String> {
        let Some(hash) = blob_hash else {
            return if raw_bytes == 0 || raw_bytes == inline_text.len() {
                Ok(inline_text.to_owned())
            } else {
                Err(inline_text.to_owned())
            };
        };
        if let Some(path) = self.blob_path(hash) {
            if let Ok(compressed) = fs::read(&path) {
                if let Ok(raw) = zstd::decode_all(compressed.as_slice()) {
                    if blake3::hash(&raw).to_hex().as_str() == hash {
                        if let Ok(text) = String::from_utf8(raw) {
                            return Ok(text);
                        }
                    }
                }
            }
        }
        let size_note = if raw_bytes > 0 {
            format!("original {raw_bytes} bytes")
        } else {
            "blob evicted".into()
        };
        Err(format!(
            "{inline_text}\n\n[output pruned ({size_note}) — head/tail preview shown]"
        ))
    }

    pub fn get_text(&self, inline_text: &str, blob_hash: Option<&str>, raw_bytes: usize) -> String {
        self.resolve_text(inline_text, blob_hash, raw_bytes)
            .unwrap_or_else(|preview| preview)
    }

    pub fn delete_blob(&self, hash: &str) -> u64 {
        let Some(path) = self.blob_path(hash) else {
            return 0;
        };
        let sz = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        if fs::remove_file(&path).is_ok() {
            sz
        } else {
            0
        }
    }

    /// Delete any `.zst` files under `blobs/` whose hash is not in `live_hashes`.
    pub fn sweep_orphans(&self, live_hashes: &HashSet<String>, dry_run: bool) -> (usize, u64) {
        let Some(dir) = self.blobs_dir.as_ref() else {
            return (0, 0);
        };
        let Ok(buckets) = fs::read_dir(dir) else {
            return (0, 0);
        };
        let mut removed = 0usize;
        let mut freed = 0u64;
        for bucket in buckets.flatten() {
            let bpath = bucket.path();
            if !bpath.is_dir() {
                continue;
            }
            let Ok(files) = fs::read_dir(&bpath) else {
                continue;
            };
            for entry in files.flatten() {
                let path = entry.path();
                let Some(fname) = path.file_name().and_then(|s| s.to_str()) else {
                    continue;
                };
                let Some(hash) = fname.strip_suffix(".zst") else {
                    continue;
                };
                if !live_hashes.contains(hash) {
                    let sz = entry.metadata().map(|m| m.len()).unwrap_or(0);
                    if dry_run || fs::remove_file(&path).is_ok() {
                        removed += 1;
                        freed = freed.saturating_add(sz);
                    }
                }
            }
        }
        (removed, freed)
    }
}

pub fn dir_size_bytes(path: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let p = entry.path();
        if let Ok(meta) = entry.metadata() {
            if meta.is_dir() {
                total = total.saturating_add(dir_size_bytes(&p));
            } else {
                total = total.saturating_add(meta.len());
            }
        }
    }
    total
}

fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

fn ceil_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

pub fn middle_truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let half = (max_bytes / 2).saturating_sub(48).max(128);
    let head_end = floor_char_boundary(s, half);
    let tail_start = ceil_char_boundary(s, s.len().saturating_sub(half));
    if head_end >= tail_start {
        return s[..floor_char_boundary(s, max_bytes)].to_string();
    }
    let omitted = tail_start.saturating_sub(head_end);
    format!(
        "{}\n\n… [truncated {omitted} bytes at write time] …\n\n{}",
        &s[..head_end],
        &s[tail_start..]
    )
}

pub fn head_tail_preview(s: &str, half_bytes: usize) -> String {
    if s.len() <= half_bytes.saturating_mul(2) {
        return s.to_string();
    }
    let head_end = floor_char_boundary(s, half_bytes);
    let tail_start = ceil_char_boundary(s, s.len().saturating_sub(half_bytes));
    if head_end >= tail_start {
        return s.to_string();
    }
    let omitted = tail_start.saturating_sub(head_end);
    format!(
        "{}\n\n… [{omitted} bytes stored in compressed blob] …\n\n{}",
        &s[..head_end],
        &s[tail_start..]
    )
}
