//! One JSON line in each direction on a fresh filesystem Unix stream.
use super::json;
use crate::capability::{
    is_path_disabled, Arguments, CallContext, Capability, CapabilityCatalog,
    CapabilityError as Error, CapabilityMeta,
};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    os::unix::{
        fs::{FileTypeExt, MetadataExt},
        net::SocketAddr,
    },
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    time::{timeout_at, Instant},
};

#[cfg(test)]
mod tests;

const MAX_TIMEOUT_MS: u64 = 30_000;

struct UnixRequest(CapabilityMeta);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    path: String,
    value: Value,
    #[serde(default = "default_timeout")]
    timeout_ms: u64,
    #[serde(default = "default_limit")]
    max_bytes: usize,
}

fn default_timeout() -> u64 {
    5000
}
fn default_limit() -> usize {
    json::MAX_BYTES
}

fn error(message: &str) -> Error {
    Error::exec("UnixRequestError", message)
}

#[async_trait]
impl Capability for UnixRequest {
    fn meta(&self) -> &CapabilityMeta {
        &self.0
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, Error> {
        request(
            &ctx.cwd,
            ctx.sessions.daemon_socket.get().map(PathBuf::as_path),
            &ctx.disabled_namespaces,
            args,
        )
        .await
    }
}

async fn request(
    cwd: &Path,
    daemon: Option<&Path>,
    disabled: &[String],
    args: Value,
) -> Result<Value, Error> {
    for (ns, op) in [("unix", "request"), ("system", "exec"), ("http", "request")] {
        if is_path_disabled(&[ns.into(), op.into()], disabled) {
            return Err(Error::Disabled(format!("{ns}.{op}")));
        }
    }
    let invalid = |msg| Error::invalid_args("unix.request", msg);
    if args.get("value").is_none() {
        return Err(invalid("Missing required argument 'value'"));
    }
    let req: Request = serde_json::from_value(args)
        .map_err(|_| invalid("Expected path, value and optional integer timeoutMs and maxBytes"))?;
    if !(1..=MAX_TIMEOUT_MS).contains(&req.timeout_ms)
        || !(1..=json::MAX_BYTES).contains(&req.max_bytes)
    {
        return Err(invalid(
            "Expected timeoutMs 1..=30000 and maxBytes 1..=262144",
        ));
    }
    let path = cwd.join(&req.path);
    if req.path.trim().is_empty()
        || req.path.contains('\0')
        || req.path.contains("://")
        || SocketAddr::from_pathname(&path).is_err()
    {
        return Err(invalid("Expected a filesystem Unix socket path"));
    }
    let deadline = Instant::now() + Duration::from_millis(req.timeout_ms);
    let mut line =
        json::stringify(&req.value).map_err(|e| Error::invalid_args("unix.request", e))?;
    if line.len() > req.max_bytes {
        return Err(invalid("Request exceeds maxBytes"));
    }
    line.push('\n');
    // One deadline, no background transaction: cancellation drops the stream.
    timeout_at(deadline, async {
        let mut stream = connect(&path, daemon).await?;
        if Instant::now() >= deadline {
            return Err(error("Unix request timed out before write"));
        }
        stream
            .write_all(line.as_bytes())
            .await
            .map_err(|_| error("Unix socket write failed; the peer may have acted"))?;
        let mut reply = Vec::new();
        BufReader::new(stream.take(req.max_bytes as u64 + 1))
            .read_until(b'\n', &mut reply)
            .await
            .map_err(|_| error("Unix socket read failed"))?;
        if !reply.ends_with(b"\n") {
            return Err(error(if reply.len() > req.max_bytes {
                "Reply exceeds maxBytes"
            } else {
                "EOF before reply LF"
            }));
        }
        reply.pop();
        let text = std::str::from_utf8(&reply).map_err(|_| error("Reply is not UTF-8"))?;
        json::parse(text).map_err(|_| error("Reply is not valid JSON within the JSON limits"))
    })
    .await
    .map_err(|_| error("Unix request timed out; the peer may have acted"))?
}

async fn connect(path: &Path, daemon: Option<&Path>) -> Result<UnixStream, Error> {
    let target = tokio::fs::metadata(path)
        .await
        .map_err(|_| error("Cannot inspect Unix socket"))?;
    if !target.file_type().is_socket() {
        return Err(error("Not a Unix socket"));
    }
    if let Some(daemon) = daemon {
        let own = tokio::fs::metadata(daemon)
            .await
            .map_err(|_| error("Cannot verify daemon socket identity"))?;
        if (target.dev(), target.ino()) == (own.dev(), own.ino()) {
            return Err(error("Cannot request the Cant daemon socket"));
        }
    }
    // The name may have changed since metadata(). Check the connected peer
    // before sending any bytes, including for other listeners in this host.
    let stream = UnixStream::connect(path)
        .await
        .map_err(|_| error("Unix socket connection failed"))?;
    let pid = stream
        .peer_cred()
        .ok()
        .and_then(|cred| cred.pid())
        .filter(|&pid| pid > 0)
        .ok_or_else(|| error("Cannot verify Unix peer PID"))?;
    if pid as u32 == std::process::id() {
        return Err(error("Cannot request a socket in the Cant process"));
    }
    Ok(stream)
}

pub fn register(catalog: &CapabilityCatalog) {
    catalog.register(Arc::new(UnixRequest(CapabilityMeta {
        tool_name: "__cant_unix_request".into(),
        api_path: vec!["unix".into(), "request".into()],
        description: "Send one compact JSON line to a trusted Unix socket (absolute or relative to cwd), return the first LF-terminated JSON value. Default 5000 ms total, 262144 bytes each way excluding LF. No retries: the peer may have acted even on timeout.".into(),
        params_schema: json!({
            "type": "object", "additionalProperties": false, "required": ["path", "value"],
            "properties": {
                "path": {"type": "string"}, "value": {},
                "timeoutMs": {"type":"integer", "minimum":1, "maximum":MAX_TIMEOUT_MS},
                "maxBytes": {"type":"integer", "minimum":1, "maximum":json::MAX_BYTES}
            }
        }),
        result_schema: json!({}),
        arguments: Arguments::positional(&["path", "value"]),
    })));
}
