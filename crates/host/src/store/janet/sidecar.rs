//! Private atomic zstd sidecar files for REPL checkpoints under `<data_dir>/checkpoints/`.
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

pub(crate) const ZSTD_LEVEL: i32 = 2;

fn is_lower_hex(s: &str) -> bool {
    s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Valid blob IDs are either 32 lowercase hex chars (v3) or `"v2-"` + 32 lowercase hex chars
/// (migrated from v24 `janet_checkpoints`). Disallows path separators, `..`, and NULs.
pub(crate) fn valid_blob_id(blob_id: &str) -> bool {
    if let Some(rest) = blob_id.strip_prefix("v2-") {
        rest.len() == 32 && is_lower_hex(rest)
    } else {
        blob_id.len() == 32 && is_lower_hex(blob_id)
    }
}

pub(crate) fn is_legacy_v2_blob_id(blob_id: &str) -> bool {
    blob_id.starts_with("v2-") && valid_blob_id(blob_id)
}

pub(crate) fn fresh_blob_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

pub(crate) fn blob_bucket(blob_id: &str) -> Option<&str> {
    if !valid_blob_id(blob_id) {
        return None;
    }
    if let Some(rest) = blob_id.strip_prefix("v2-") {
        Some(&rest[..2])
    } else {
        Some(&blob_id[..2])
    }
}

pub(crate) fn blob_path(checkpoints_dir: &Path, blob_id: &str) -> Option<PathBuf> {
    let bucket = blob_bucket(blob_id)?;
    Some(
        checkpoints_dir
            .join(bucket)
            .join(format!("{blob_id}.ckpt.zst")),
    )
}

fn owned_private_dir(meta: &fs::Metadata) -> bool {
    meta.is_dir()
        && meta.uid() == rustix::process::geteuid().as_raw()
        && meta.mode() & 0o7777 == 0o700
}

fn owned_private_file(meta: &fs::Metadata) -> bool {
    meta.is_file()
        && meta.uid() == rustix::process::geteuid().as_raw()
        && meta.nlink() == 1
        && matches!(meta.mode() & 0o7777, 0o400 | 0o600)
}

pub(crate) fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            if owned_private_dir(&meta) {
                Ok(())
            } else {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "checkpoint directory must be a private 0700 directory",
                ))
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            match DirBuilder::new().mode(0o700).create(dir) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
                Err(err) => return Err(err),
            }
            let meta = fs::symlink_metadata(dir)?;
            if owned_private_dir(&meta) {
                Ok(())
            } else {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "checkpoint directory must be a private 0700 directory",
                ))
            }
        }
        Err(e) => Err(e),
    }
}

/// Atomically stream-compress `body` to `<checkpoints_dir>/<2-hex>/<blob_id>.ckpt.zst`
/// with `0o600`, `O_NOFOLLOW`, `create_new`, `sync_all`, atomic `rename`, and parent dir sync.
pub(crate) fn write_sidecar(checkpoints_dir: &Path, blob_id: &str, body: &[u8]) -> io::Result<u64> {
    let bucket = blob_bucket(blob_id)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid blob_id"))?;
    ensure_private_dir(checkpoints_dir)?;
    let bucket_dir = checkpoints_dir.join(bucket);
    ensure_private_dir(&bucket_dir)?;

    let final_path = bucket_dir.join(format!("{blob_id}.ckpt.zst"));
    let nonce = uuid::Uuid::new_v4().simple();
    let tmp_path = bucket_dir.join(format!("{blob_id}.ckpt.zst.tmp.{nonce}"));

    let write_res = (|| -> io::Result<u64> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&tmp_path)?;
        {
            let mut encoder = zstd::stream::write::Encoder::new(&mut file, ZSTD_LEVEL)?;
            encoder.write_all(body)?;
            encoder.finish()?;
        }
        file.sync_all()?;
        let compressed_len = file.metadata()?.len();
        drop(file);
        fs::rename(&tmp_path, &final_path)?;
        File::open(&bucket_dir)?.sync_all()?;
        Ok(compressed_len)
    })();

    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_res
}

/// Open `<checkpoints_dir>/<2-hex>/<blob_id>.ckpt.zst` without following symlinks and
/// stream-decompress with a hard byte bound (`expected_raw_bytes <= max_bytes`), aborting
/// immediately on zstd decompression bombs before OOM.
pub(crate) fn read_sidecar_bounded(
    checkpoints_dir: &Path,
    blob_id: &str,
    expected_raw_bytes: u64,
    max_bytes: usize,
) -> io::Result<Vec<u8>> {
    if expected_raw_bytes == 0 || expected_raw_bytes > max_bytes as u64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid expected checkpoint byte length",
        ));
    }
    let path = blob_path(checkpoints_dir, blob_id)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid blob_id"))?;
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&path)?;
    let meta = file.metadata()?;
    if !owned_private_file(&meta) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "checkpoint sidecar must be an owned private single-link file",
        ));
    }
    let limit = expected_raw_bytes as usize;
    let decoder = zstd::stream::read::Decoder::new(file)?;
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

/// Remove a single sidecar file without following symlinks. Returns freed bytes if removed.
pub(crate) fn delete_sidecar(checkpoints_dir: &Path, blob_id: &str) -> u64 {
    let Some(path) = blob_path(checkpoints_dir, blob_id) else {
        return 0;
    };
    let Ok(meta) = fs::symlink_metadata(&path) else {
        return 0;
    };
    if !meta.is_file() {
        return 0;
    }
    let len = meta.len();
    if fs::remove_file(&path).is_ok() {
        len
    } else {
        0
    }
}

pub(crate) fn delete_sidecars(checkpoints_dir: Option<&Path>, blob_ids: &[String]) {
    let Some(dir) = checkpoints_dir else {
        return;
    };
    for id in blob_ids {
        let _ = delete_sidecar(dir, id);
    }
}
