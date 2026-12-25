//! Explicit, local-only invocation. Never open a REPL workspace or capability dispatcher.
use super::SessionManager;
use crate::{
    language::{Execution, GuestLanguage},
    runner_process::RunnerCommand,
};
use cant_protocol::daemon::{RoomBinding, RoomBindingKind, RoomBindingRevision};
use cant_protocol::runner::RoomComputation;
use serde_json::{json, Value};
use std::{io, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Semaphore,
    time::timeout,
};

static SLOTS: Semaphore = Semaphore::const_new(2);
const INVALID_STATE: &str = "Room computation state must be an object of at most 64 KiB.";

impl SessionManager {
    pub(crate) async fn room_compute(
        &self,
        provider: &dyn GuestLanguage,
        viewer: &str,
        channel_id: &str,
        pin: &RoomBindingRevision,
        data: Option<&str>,
        mut state: Value,
    ) -> Result<(Value, Option<RoomBindingRevision>), String> {
        if !matches!(self.language.integration().execution, Execution::Shared(_)) {
            return Err(format!(
                "{} does not support room computations.",
                self.language.name
            ));
        }
        if !RoomComputation::valid_state(&state) {
            return Err(INVALID_STATE.into());
        }
        if state.get("data").is_some() {
            return Err("Room computation data must come from a shared binding.".into());
        }
        let _slot = SLOTS.try_acquire().map_err(|_| "Room computation busy.")?;
        let (source, input) = {
            let inner = self.inner.lock().unwrap();
            Self::check_local_kea(&inner, viewer)?;
            self.comms
                .room_computation(viewer, channel_id, pin, data, self.language.id)?
        };
        let provenance = input
            .map(|binding| inject_data(&mut state, &binding))
            .transpose()?;
        let command = provider.runner_command()?;
        let request = RoomComputation {
            language: self.language.id.into(),
            source,
            state,
            preludes: self.preludes.snapshot()?,
        };
        let value = timeout(
            Duration::from_secs(5),
            run(
                command,
                RoomComputation::FLAG,
                request,
                RoomComputation::MAX_RESULT_BYTES,
            ),
        )
        .await
        .map_err(|_| "Room computation timed out.")?
        .map_err(|_| "Room computation failed or returned invalid data.")?;
        Ok((value, provenance))
    }
}

fn inject_data(state: &mut Value, binding: &RoomBinding) -> Result<RoomBindingRevision, String> {
    let RoomBindingKind::Value { value } = &binding.kind else {
        return Err("Shared data unavailable.".into());
    };
    // Outside both locks: cap serialization before copying a potentially huge value,
    // then count the complete state including the envelope and JSON escaping.
    let mut buffer = vec![0; RoomComputation::MAX_STATE_BYTES];
    serde_json::to_writer(buffer.as_mut_slice(), value).map_err(|_| INVALID_STATE)?;
    state["data"] = json!({"key": binding.key, "revision": binding.rev, "value": value});
    if !RoomComputation::valid_state(state) {
        return Err(INVALID_STATE.into());
    }
    Ok(RoomBindingRevision {
        key: binding.key.clone(),
        revision: binding.rev,
    })
}

pub(super) async fn run(
    mut command: RunnerCommand,
    flag: &str,
    request: impl serde::Serialize,
    limit: usize,
) -> io::Result<Value> {
    command.args.push(flag.into());
    // Private scratch directory, cleared environment, kill-on-drop (including timeout).
    let mut process = command.spawn()?;
    let child = &mut process.child;
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(&serde_json::to_vec(&request)?).await?;
    drop(stdin);
    let mut bytes = Vec::new();
    child
        .stdout
        .take()
        .unwrap()
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() > limit || !child.wait().await?.success() {
        return Err(io::Error::other("Invalid computation result"));
    }
    Ok(serde_json::from_slice(&bytes)?)
}
