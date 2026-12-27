//! Private atomic zstd sidecar objects for REPL checkpoints.
#[cfg(test)]
use crate::store::object_store::checkpoint_bucket;
use crate::store::object_store::{
    valid_checkpoint_key, FsObjectStore, ObjectNamespace, ObjectStore,
};
use std::io::{self, Cursor, Read, Write};
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;

pub(crate) const ZSTD_LEVEL: i32 = 2;

/// Valid blob IDs are either 32 lowercase hex chars (v3) or `"v2-"` + 32 lowercase hex chars
/// (migrated from v24 `janet_checkpoints`). Disallows path separators, `..`, and NULs.
pub(crate) fn valid_blob_id(blob_id: &str) -> bool {
    valid_checkpoint_key(blob_id)
}

pub(crate) fn is_legacy_v2_blob_id(blob_id: &str) -> bool {
    blob_id.starts_with("v2-") && valid_blob_id(blob_id)
}

pub(crate) fn fresh_blob_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

#[cfg(test)]
pub(crate) fn blob_bucket(blob_id: &str) -> Option<&str> {
    checkpoint_bucket(blob_id)
}

#[cfg(test)]
pub(crate) fn blob_path(checkpoints_dir: &Path, blob_id: &str) -> Option<PathBuf> {
    let bucket = blob_bucket(blob_id)?;
    Some(
        checkpoints_dir
            .join(bucket)
            .join(format!("{blob_id}.ckpt.zst")),
    )
}

/// Compress `body` and atomically persist it via `objects` under `ObjectNamespace::Checkpoints`.
pub(crate) fn write_sidecar_to(
    objects: &dyn ObjectStore,
    blob_id: &str,
    body: &[u8],
) -> io::Result<u64> {
    if !valid_blob_id(blob_id) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid blob_id",
        ));
    }
    let mut compressed = Vec::new();
    {
        let mut encoder = zstd::stream::write::Encoder::new(&mut compressed, ZSTD_LEVEL)?;
        encoder.write_all(body)?;
        encoder.finish()?;
    }
    objects.put(ObjectNamespace::Checkpoints, blob_id, &compressed)
}

/// Atomically stream-compress `body` to `<checkpoints_dir>/<2-hex>/<blob_id>.ckpt.zst`
/// with `0o600`, `O_NOFOLLOW`, `create_new`, `sync_all`, atomic `rename`, and parent dir sync.
pub(crate) fn write_sidecar(checkpoints_dir: &Path, blob_id: &str, body: &[u8]) -> io::Result<u64> {
    let objects = FsObjectStore::checkpoints_only(checkpoints_dir.to_path_buf());
    write_sidecar_to(&objects, blob_id, body)
}

/// Upper bound on valid zstd compressed bytes for a payload of at most `max_raw_bytes`.
pub(crate) fn max_compressed_bytes(max_raw_bytes: usize) -> u64 {
    (zstd::zstd_safe::compress_bound(max_raw_bytes) as u64).saturating_add(1024)
}

/// Fetch and stream-decompress a checkpoint sidecar from `objects` with strict bounds on
/// BOTH compressed size (defending against skippable/empty-frame padding DoS) and
/// decompressed output size (defending against zstd decompression bombs before OOM).
pub(crate) fn read_sidecar_bounded_from(
    objects: &dyn ObjectStore,
    blob_id: &str,
    expected_raw_bytes: u64,
    expected_compressed_bytes: Option<u64>,
    max_bytes: usize,
) -> io::Result<Vec<u8>> {
    if expected_raw_bytes == 0 || expected_raw_bytes > max_bytes as u64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid expected checkpoint byte length",
        ));
    }
    let max_comp = max_compressed_bytes(max_bytes);
    if let Some(exp_comp) = expected_compressed_bytes {
        if exp_comp == 0 || exp_comp > max_comp {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid expected compressed checkpoint byte length",
            ));
        }
    }
    let read_cap = expected_compressed_bytes.unwrap_or(max_comp).min(max_comp);
    let compressed = objects.get_bounded(ObjectNamespace::Checkpoints, blob_id, read_cap)?;
    if let Some(exp_comp) = expected_compressed_bytes {
        if compressed.len() as u64 != exp_comp {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "checkpoint sidecar compressed length mismatch",
            ));
        }
    }
    let limit = expected_raw_bytes as usize;
    let decoder = zstd::stream::read::Decoder::new(Cursor::new(compressed))?;
    let mut limited = decoder.take((limit as u64).saturating_add(1));
    let mut out = Vec::with_capacity(limit.min(1024 * 1024));
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = limited.read(&mut buf)?;
        if n == 0 {
            break;
        }
        if out.len().saturating_add(n) > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "checkpoint sidecar decompressed past declared byte bound",
            ));
        }
        out.extend_from_slice(&buf[..n]);
    }
    if out.len() != limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "checkpoint sidecar decompressed length mismatch",
        ));
    }
    Ok(out)
}

/// Open `<checkpoints_dir>/<2-hex>/<blob_id>.ckpt.zst` without following symlinks and
/// stream-decompress with strict bounds on both compressed and decompressed sizes.
#[cfg(test)]
pub(crate) fn read_sidecar_bounded(
    checkpoints_dir: &Path,
    blob_id: &str,
    expected_raw_bytes: u64,
    expected_compressed_bytes: Option<u64>,
    max_bytes: usize,
) -> io::Result<Vec<u8>> {
    let objects = FsObjectStore::checkpoints_only(checkpoints_dir.to_path_buf());
    read_sidecar_bounded_from(
        &objects,
        blob_id,
        expected_raw_bytes,
        expected_compressed_bytes,
        max_bytes,
    )
}

/// Remove a single sidecar object via `objects`. Returns freed bytes if removed.
pub(crate) fn delete_sidecar_from(objects: &dyn ObjectStore, blob_id: &str) -> u64 {
    objects
        .delete(ObjectNamespace::Checkpoints, blob_id)
        .unwrap_or(0)
}

pub(crate) fn delete_sidecars_from(objects: Option<&dyn ObjectStore>, blob_ids: &[String]) {
    let Some(objects) = objects else {
        return;
    };
    for id in blob_ids {
        let _ = delete_sidecar_from(objects, id);
    }
}

pub(crate) fn delete_sidecars(checkpoints_dir: Option<&Path>, blob_ids: &[String]) {
    let Some(dir) = checkpoints_dir else {
        return;
    };
    let objects = FsObjectStore::checkpoints_only(dir.to_path_buf());
    delete_sidecars_from(Some(&objects), blob_ids);
}
