//! Content-addressed zstd blob store for large messages, RoomEnv values, and tool/REPL outputs.

use super::object_store::{FsObjectStore, ObjectNamespace, ObjectStore};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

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
    objects: Option<Arc<dyn ObjectStore>>,
    inline_threshold: usize,
    max_blob_bytes: usize,
}

impl BlobStore {
    pub fn new(blobs_dir: Option<PathBuf>, inline_threshold: usize, max_blob_bytes: usize) -> Self {
        let objects: Option<Arc<dyn ObjectStore>> =
            blobs_dir.map(|dir| Arc::new(FsObjectStore::blobs_only(dir)) as Arc<dyn ObjectStore>);
        Self::with_object_store(objects, inline_threshold, max_blob_bytes)
    }

    pub fn with_object_store(
        objects: Option<Arc<dyn ObjectStore>>,
        inline_threshold: usize,
        max_blob_bytes: usize,
    ) -> Self {
        Self {
            objects,
            inline_threshold: inline_threshold.max(1024),
            max_blob_bytes: max_blob_bytes.max(4096),
        }
    }

    pub(crate) fn objects(&self) -> Option<&Arc<dyn ObjectStore>> {
        self.objects.as_ref()
    }

    /// Store text either inline (if `<= inline_threshold` or in-memory) or as a deduplicated
    /// `zstd` blob under `blobs/<2-hex>/<blake3>.zst` with an inline head/tail preview.
    pub fn put_text(&self, text: &str) -> Result<StoredPayload, String> {
        if text.len() > self.max_blob_bytes {
            return self.put_lossless_text(&middle_truncate_utf8(text, self.max_blob_bytes));
        }
        self.put_lossless_text(text)
    }

    pub(super) fn put_lossless_text(&self, text: &str) -> Result<StoredPayload, String> {
        let raw_bytes = text.len();
        let Some(objects) = self.objects.as_ref() else {
            return Ok(StoredPayload {
                inline_text: text.to_owned(),
                blob_hash: None,
                raw_bytes,
                compressed_bytes: 0,
            });
        };
        if raw_bytes <= self.inline_threshold {
            return Ok(StoredPayload {
                inline_text: text.to_owned(),
                blob_hash: None,
                raw_bytes,
                compressed_bytes: 0,
            });
        }

        let hash = blake3::hash(text.as_bytes()).to_hex().to_string();
        let compressed_bytes = if let Ok(Some(len)) = objects.size(ObjectNamespace::Blobs, &hash) {
            len as usize
        } else {
            let compressed = zstd::bulk::compress(text.as_bytes(), ZSTD_LEVEL)
                .map_err(|e| format!("zstd compress failed: {e}"))?;
            objects
                .put(ObjectNamespace::Blobs, &hash, &compressed)
                .map_err(|e| format!("put blob {hash}: {e}"))? as usize
        };

        Ok(StoredPayload {
            inline_text: head_tail_preview(text, PREVIEW_HALF_BYTES),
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
        if let Some(objects) = self.objects.as_ref() {
            if let Ok(compressed) = objects.get(ObjectNamespace::Blobs, hash) {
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
        let Some(objects) = self.objects.as_ref() else {
            return 0;
        };
        objects.delete(ObjectNamespace::Blobs, hash).unwrap_or(0)
    }

    /// Delete any stored blobs whose hash is not in `live_hashes`.
    pub fn sweep_orphans(&self, live_hashes: &HashSet<String>, dry_run: bool) -> (usize, u64) {
        let Some(objects) = self.objects.as_ref() else {
            return (0, 0);
        };
        let Ok(entries) = objects.list(ObjectNamespace::Blobs) else {
            return (0, 0);
        };
        let mut removed = 0usize;
        let mut freed = 0u64;
        for entry in entries {
            if !live_hashes.contains(&entry.key) {
                if dry_run {
                    removed += 1;
                    freed = freed.saturating_add(entry.size_bytes);
                } else if let Ok(sz) = objects.delete(ObjectNamespace::Blobs, &entry.key) {
                    if sz > 0 {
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
