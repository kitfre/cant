pub mod adapter;
pub mod capabilities;
pub mod capability;
pub mod comms;
pub mod config;
mod control;
pub mod daemon;
mod driver_io;
pub mod executor;
pub mod jobs;
pub mod language;
pub mod mcp;
pub mod node;
pub mod pool;
pub(crate) mod quota;
pub mod repl;
pub mod runner_process;
pub mod sessions;
pub mod statusline;
pub mod store;
pub mod systemd;
pub mod transport;
pub mod usage_log;

fn now_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
