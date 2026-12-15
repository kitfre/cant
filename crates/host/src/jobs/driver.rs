//! Pluggable LLM worker drivers.
//!
//! Additional drivers (e.g. `claude -p` or reverse-RPC SDK workers)
//! simply implement `WorkerDriver` and register into `WorkerDriverRegistry`.

pub mod agy_acp;
pub mod codex;

use async_trait::async_trait;
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
pub struct WorkerSpec {
    pub name: String,
    pub task: String,
    pub input: Option<Value>,
    pub cwd: PathBuf,
    pub model: Option<String>,
    pub timeout_secs: Option<u64>,
    pub output_schema: Option<Value>,
    pub capabilities: Option<Vec<String>>,
    pub session_id: Option<String>,
    pub channels: Vec<String>,
}

impl WorkerSpec {
    fn effective_model<'a>(&'a self, default: Option<&'a str>) -> Option<&'a str> {
        self.model
            .as_deref()
            .into_iter()
            .chain(default)
            .map(str::trim)
            .find(|name| !name.is_empty())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerOutcome {
    pub text: String,
    pub data: Option<Value>,
    pub usage: Option<Value>,
}

pub type ProgressCallback = Arc<dyn Fn(String) + Send + Sync>;

#[async_trait]
pub trait WorkerDriver: Send + Sync {
    fn id(&self) -> &'static str;
    async fn run(
        &self,
        spec: WorkerSpec,
        on_progress: ProgressCallback,
        cancel: CancellationToken,
    ) -> Result<WorkerOutcome, String>;
}

#[derive(Default)]
pub struct WorkerDriverRegistry {
    drivers: HashMap<String, Arc<dyn WorkerDriver>>,
}

impl WorkerDriverRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, driver: Arc<dyn WorkerDriver>) {
        self.drivers.insert(driver.id().to_string(), driver);
    }

    pub fn get(&self, id: &str) -> Option<Arc<dyn WorkerDriver>> {
        self.drivers.get(id).cloned()
    }

    pub fn ids(&self) -> Vec<String> {
        let mut out: Vec<_> = self.drivers.keys().cloned().collect();
        out.sort();
        out
    }
}

fn build_worker_prompt(spec: &WorkerSpec) -> String {
    let mut sections = Vec::new();
    sections.push(spec.task.clone());
    if let Some(ref input) = spec.input {
        if let Ok(pretty) = serde_json::to_string_pretty(input) {
            sections.push(format!("## Structured Input\n```json\n{pretty}\n```"));
        }
    }
    if let Some(ref caps) = spec.capabilities {
        if caps.is_empty() {
            sections.push(
                "## Tool Constraints\nThis task has no external tool capabilities granted. Answer directly from the provided task and structured input without reading files or running commands.".into(),
            );
        } else {
            sections.push(format!(
                "## Scoped Capabilities\nStay within these granted capabilities: {}",
                caps.join(", ")
            ));
        }
    }
    if let Some(ref schema) = spec.output_schema {
        if let Ok(s) = serde_json::to_string(schema) {
            sections.push(format!(
                "## Output Contract\nReturn ONLY valid JSON conforming to this schema:\n```json\n{s}\n```"
            ));
        }
    }
    sections.join("\n\n")
}

fn kill_pg(pid: u32) {
    #[cfg(unix)]
    unsafe {
        libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
    }
    #[cfg(not(unix))]
    let _ = pid;
}
