//! Explicit, local-only invocation. Never open a REPL workspace or capability dispatcher.
use super::SessionManager;
use crate::{language::LanguageRegistry, runner_process::RunnerCommand};
use cant_protocol::runner::RoomComputation;
use serde_json::Value;
use std::{io, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Semaphore,
    time::timeout,
};

static SLOTS: Semaphore = Semaphore::const_new(2);

impl SessionManager {
    pub(crate) async fn room_compute(
        &self,
        languages: &LanguageRegistry,
        viewer: &str,
        channel_id: &str,
        key: &str,
        revision: u64,
        state: Value,
    ) -> Result<Value, String> {
        if !cfg!(target_os = "linux") {
            return Err("Room computation requires the Linux sandbox.".into());
        }
        if !RoomComputation::valid_state(&state) {
            return Err("Room computation state must be an object of at most 64 KiB.".into());
        }
        let _slot = SLOTS.try_acquire().map_err(|_| "Room computation busy.")?;
        let source = {
            let inner = self.inner.lock().unwrap();
            Self::check_local_kea(&inner, viewer)?;
            self.comms
                .room_function(viewer, channel_id, key, revision)?
        };
        let command = languages
            .get("steel")
            .ok_or("Steel unavailable.")?
            .runner_command()?;
        let request = RoomComputation { source, state };
        timeout(Duration::from_secs(5), run(command, request))
            .await
            .map_err(|_| "Room computation timed out.")?
            .map_err(|_| "Room computation failed or returned invalid data.".into())
    }
}

async fn run(mut command: RunnerCommand, request: RoomComputation) -> io::Result<Value> {
    command.args.push(RoomComputation::FLAG.into());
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
        .take(RoomComputation::MAX_RESULT_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() > RoomComputation::MAX_RESULT_BYTES || !child.wait().await?.success() {
        return Err(io::Error::other("Invalid computation result"));
    }
    Ok(serde_json::from_slice(&bytes)?)
}
