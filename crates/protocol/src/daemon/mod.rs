//! Client <-> Daemon Protocol v2 (HTTP/1.1 + WebSocket).
//!
//! Shared by the Antigravity MCP bridge, CLI clients, Pi adapter, and future harness adapters
//! (Claude Code, Codex, etc.).

mod comms;
mod node;
mod repl;
mod rpc;
mod sessions;
mod skills;
mod storage;
mod wire_v2;

#[cfg(test)]
mod tests;

pub use crate::pool::*;
pub use crate::runner::{MountedPrelude, PreludeExport, RunnerUsage};

pub use comms::*;
pub use node::*;
pub use repl::*;
pub use rpc::*;
pub use sessions::*;
pub use skills::*;
pub use storage::*;
pub use wire_v2::*;

#[cfg(test)]
use repl::collect_forwarded_env;
