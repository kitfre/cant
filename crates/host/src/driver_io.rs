//! Shared driver transport. Keep policy (including flushing, blank records,
//! permissions and resume) at the caller.
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tokio::task::JoinHandle;

const MAX_FRAME: usize = 8 * 1024 * 1024;

pub(crate) fn capture_stderr(child: &mut Child) -> JoinHandle<String> {
    let mut stderr = child.stderr.take().expect("piped stderr");
    tokio::spawn(async move {
        let mut buf = [0; 4096];
        let mut first = Vec::new();
        // Continue draining even when we have enough diagnostics.
        while let Ok(n) = stderr.read(&mut buf).await {
            if n == 0 {
                break;
            }
            first.extend_from_slice(&buf[..n.min(4096 - first.len())]);
        }
        String::from_utf8_lossy(&first).trim().to_owned()
    })
}

pub(crate) async fn write(stdin: &mut ChildStdin, msg: &Value, label: &str) -> Result<(), String> {
    let mut bytes = serde_json::to_vec(msg).map_err(|e| e.to_string())?;
    bytes.push(b'\n');
    stdin
        .write_all(&bytes)
        .await
        .map_err(|e| format!("writing {label}: {e}"))
}

/// The caller owns partial bytes across cancelled reads; only clear after parsing.
pub(crate) async fn read_frame(
    stdout: &mut BufReader<ChildStdout>,
    frame: &mut Vec<u8>,
    driver: &str,
) -> Result<(), String> {
    stdout
        .take((MAX_FRAME - frame.len()) as u64)
        .read_until(b'\n', frame)
        .await
        .map_err(|e| format!("reading {driver} message: {e}"))?;
    if frame.last() != Some(&b'\n') {
        return Err(if frame.len() == MAX_FRAME {
            format!("{driver} exceeded frame limit")
        } else {
            format!("{driver} closed stdout before replying")
        });
    }
    Ok(())
}

pub(crate) async fn read_message(
    stdout: &mut BufReader<ChildStdout>,
    frame: &mut Vec<u8>,
    driver: &str,
) -> Result<Value, String> {
    read_frame(stdout, frame, driver).await?;
    let msg =
        serde_json::from_slice(frame).map_err(|e| format!("invalid {driver} message: {e}"))?;
    frame.clear();
    Ok(msg)
}

pub(crate) async fn read_acp(
    stdout: &mut BufReader<ChildStdout>,
    frame: &mut Vec<u8>,
) -> Result<Value, String> {
    let msg = read_message(stdout, frame, "agy ACP").await?;
    if msg["jsonrpc"] != "2.0" {
        return Err("agy ACP message is missing JSON-RPC 2.0 version".into());
    }
    Ok(msg)
}
