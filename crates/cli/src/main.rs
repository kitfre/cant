mod checkpoint_check;
mod guest;
mod hook;
mod node_cli;
mod pool_cli;
mod sdk;

use cant_host::adapter::{AdapterHub, AdapterWorkerDriver};
use cant_host::capabilities::register_builtin_capabilities;
use cant_host::capability::CapabilityCatalog;
use cant_host::config::{CantConfig, GuestId};
use cant_host::daemon::{
    default_socket_path, restart_daemon, send_daemon_request_if_running, send_endpoint_request,
    send_guest_request, stop_daemon, StopMode,
};
use cant_host::jobs::driver::{
    agy_acp::AgyWorkerDriver, codex::CodexWorkerDriver, WorkerDriverRegistry,
};
use cant_host::jobs::JobManager;
use cant_host::mcp::{interactive_jobs, run_mcp_stdio, GuestPin, McpOptions, McpTarget};
use cant_host::repl::ReplManager;
use cant_host::store::StateStore;
use cant_host::transport::DaemonEndpoint;
use cant_protocol::daemon::{
    forwarded_env, DaemonRequest, DaemonResponse, ReplRequest, WorkspaceKey, WorkspaceSummary,
    SUB_LLM_ENV,
};
use cant_protocol::runner::ReplOrigin;
use clap::{Args, Parser, Subcommand, ValueEnum};
use guest::{Destination, LaunchPlan, Prepared};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Parser)]
#[command(
    name = "cant",
    version,
    about = "Local REPL host, jobs daemon & MCP server"
)]
struct Cli {
    /// Override daemon Unix socket path (defaults to $CANT_SOCKET or OS runtime dir)
    #[arg(long, global = true)]
    socket: Option<PathBuf>,

    /// Target a Protocol v2 HTTP/WS daemon URL (e.g. http://127.0.0.1:7420; defaults to $CANT_URL)
    #[arg(long, global = true, conflicts_with = "socket")]
    url: Option<String>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Args)]
struct DaemonArgs {
    /// Optional loopback-only TCP HTTP/WS listen address (e.g. 127.0.0.1:7420; also $CANT_HTTP_LISTEN or config http.listen)
    #[arg(long, value_name = "ADDR")]
    listen: Option<String>,
    /// Permanently confirm the configured guest for eligible legacy sessions in $CANT_DATA_DIR
    #[arg(long, value_name = "janet|monty", value_parser = parse_legacy_guest)]
    adopt_legacy_guest: Option<GuestId>,
    /// Confirm only the named sessions, even with conflicting checkpoints (repeat once per ID)
    #[arg(long, value_name = "ID", requires = "adopt_legacy_guest", value_parser = parse_legacy_session)]
    adopt_legacy_session: Option<Vec<String>>,
}

fn parse_legacy_guest(raw: &str) -> Result<GuestId, String> {
    match raw.parse() {
        Ok(guest @ (GuestId::Janet | GuestId::Monty)) => Ok(guest),
        _ => Err("expected 'janet' or 'monty'".into()),
    }
}

fn parse_legacy_session(raw: &str) -> Result<String, String> {
    if raw.is_empty() || raw.trim() != raw {
        return Err("expected an exact session ID without surrounding whitespace".into());
    }
    Ok(raw.to_owned())
}

impl DaemonArgs {
    fn validate(
        &self,
        cfg: &CantConfig,
        data_dir: Option<&OsStr>,
        config_path: Option<&OsStr>,
    ) -> Result<(), String> {
        let Some(guest) = self.adopt_legacy_guest else {
            return Ok(());
        };
        let configured = guest::configured(cfg)?;
        if guest != configured {
            return Err(format!(
                "--adopt-legacy-guest {} does not match the configured language ({})",
                guest.as_str(),
                configured.as_str()
            ));
        }
        // Never adopt against fallback persistence settings after a config error.
        cfg.require_full_config(guest)?;
        if !cfg.persistence.enabled {
            return Err("--adopt-legacy-guest requires persistent storage".into());
        }
        // Normal startup tolerates missing overrides. A permanent migration must
        // never fall through to a different database or the default language.
        let data_dir = data_dir.and_then(OsStr::to_str).map(Path::new);
        if data_dir.is_none_or(|dir| !dir.is_absolute() || !dir.join("cant.db").is_file()) {
            return Err("--adopt-legacy-guest requires an absolute UTF-8 CANT_DATA_DIR containing an existing cant.db".into());
        }
        if config_path.is_some_and(|path| {
            path.to_str()
                .is_none_or(|s| s.trim().is_empty() || !Path::new(s).is_file())
        }) {
            return Err("--adopt-legacy-guest requires CANT_CONFIG, if set, to name an existing file using a UTF-8 path".into());
        }
        Ok(())
    }
}

#[derive(Args)]
struct StopArgs {
    /// Wait up to SECS for admitted turns (restart defaults to 30; shutdown does not wait)
    #[arg(long, value_name = "SECS", value_parser = clap::value_parser!(u64).range(1..=3600), conflicts_with = "force")]
    drain: Option<u64>,
    /// Skip the turn wait, retaining safe driver and workspace teardown
    #[arg(long)]
    force: bool,
}

impl StopArgs {
    fn mode(self, default: StopMode) -> StopMode {
        if self.force {
            return StopMode::Immediate;
        }
        self.drain.map_or(default, |secs| {
            StopMode::Drain(std::time::Duration::from_secs(secs))
        })
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum ReplOp {
    Eval,
    Inspect,
    Search,
    Describe,
    History,
    Reset,
    Close,
}

#[derive(Subcommand)]
enum Commands {
    /// Authenticate checkpoints offline in a private, stopped v29-v31 snapshot (no VM restore)
    CheckpointCheck {
        #[arg(long, value_name = "ABS")]
        data_dir: PathBuf,
    },
    /// Generate SDK files and browse built-in bindings offline
    #[command(subcommand)]
    Sdk(SdkCommand),
    /// Inspect or emit the canonical Protocol v2 wire schema offline
    #[command(subcommand)]
    Protocol(ProtocolCommand),
    /// Work with skill documents offline
    #[command(subcommand)]
    Skills(SkillCommand),
    /// Start Cant on a Unix socket using config.json language (janet by default)
    Daemon(DaemonArgs),
    /// Run the stdio MCP server bridge
    Mcp {
        /// Expose the REPL or only native control tools on a running daemon
        #[arg(long, value_parser = ["repl", "native"])]
        mode: Option<String>,
        /// Direct unbound session on an already running daemon
        #[arg(long, conflicts_with = "background_tool")]
        session: Option<String>,
        /// Disable capability namespaces or paths (repeatable, e.g. --disable web)
        #[arg(long = "disable")]
        disable: Vec<String>,
        /// Worker driver for agents/* (default: agy)
        #[arg(long)]
        driver: Option<String>,
        /// Assert the guest (PsychoScript requires a managed launch)
        #[arg(long, value_name = guest::LANGUAGES.as_str(), value_parser = guest::parse)]
        language: Option<GuestId>,
        /// Expose the MCP `background` tool (for hosts with native background MCP tools)
        #[arg(long)]
        background_tool: bool,
    },
    /// Antigravity lifecycle hook helpers
    Hook {
        #[command(subcommand)]
        kind: HookCommand,
    },
    /// Send a REPL request to the daemon (or attach interactively if no code/op given)
    Repl {
        /// Session ID to attach to (default: "cli")
        #[arg(long)]
        session: Option<String>,
        /// Attach to an active workspace (nearest unless an exact ID is given)
        #[arg(long, conflicts_with = "driver")]
        attach: bool,
        /// Exact active workspace from `cant workspaces`, not a session ID
        #[arg(long, requires = "attach")]
        workspace_id: Option<String>,
        /// Working directory for file/process capabilities (default: current dir)
        #[arg(long)]
        cwd: Option<PathBuf>,
        /// Guest language to run (janet, lua, monty, or psychoscript on a mixed-guest daemon)
        #[arg(long, value_name = guest::LANGUAGES.as_str(), value_parser = guest::parse)]
        language: Option<GuestId>,
        /// Evaluate one-shot code via EvalScript (no workspace/checkpoint; prints JSON)
        #[arg(
            long,
            conflicts_with_all = ["session", "attach", "workspace_id", "driver", "op", "name", "query", "origin"]
        )]
        stateless: bool,
        /// Disable capability namespaces (repeatable, e.g. --disable web)
        #[arg(long = "disable")]
        disable: Vec<String>,
        /// Worker driver for agents/* (default: agy)
        #[arg(long)]
        driver: Option<String>,
        /// Operation: eval, inspect, search, describe, history, reset, close
        #[arg(long)]
        op: Option<String>,
        /// Optional binding name (for inspect/describe)
        #[arg(long)]
        name: Option<String>,
        /// Optional search query
        #[arg(long)]
        query: Option<String>,
        /// Optional origin: user or all
        #[arg(long)]
        origin: Option<String>,
        /// Source in the active language (quote multiline input as one argument)
        code: Option<String>,
    },
    /// Monitor and control background scripts and delegates
    Jobs {
        #[command(subcommand)]
        action: Option<JobsCommand>,
    },
    /// List active workspaces in the running daemon
    Workspaces,
    /// List active agent peers connected to the Cant daemon
    Peers {
        /// Include stale idle peers
        #[arg(long)]
        all: bool,
    },
    /// Inspect and manage interactive sessions
    Sessions {
        #[command(subcommand)]
        action: Option<SessionsCommand>,
    },
    /// Inspect and manage agent communication channels
    Channels {
        /// Optional session ID (required to inspect direct threads)
        #[arg(long, global = true)]
        session: Option<String>,
        #[command(subcommand)]
        action: Option<ChannelsCommand>,
    },
    /// Send a message to a channel, #room, or peer handle
    Say {
        /// Target channel ID, #room name, or peer handle
        target: String,
        /// Message body
        message: String,
        /// Sender handle (default: "human")
        #[arg(long = "as", default_value = "human")]
        handle: String,
        /// Session ID to send as (default: "cli")
        #[arg(long, default_value = "cli")]
        session: String,
    },
    /// Ping the daemon (auto-starts if not running)
    Ping,
    /// Show daemon workspaces, lifetime usage, and durable REPL restart totals
    Status {
        /// Output raw JSON status snapshot
        #[arg(long)]
        json: bool,
    },
    /// Gracefully shut down the daemon if running
    Shutdown(StopArgs),
    /// Restart the daemon (or start it if idle) and wait until ready
    Restart(StopArgs),
    /// Inspect and configure pooled workspaces
    #[command(args_conflicts_with_subcommands = true)]
    Pool {
        #[command(subcommand)]
        action: Option<pool_cli::PoolCommand>,
        #[command(flatten)]
        status: pool_cli::Status,
    },
    /// Manage distributed PQ-TLS worker nodes (Hub admin and worker runtime)
    Node {
        #[command(subcommand)]
        action: node_cli::NodeCommand,
    },
    /// Inspect or garbage-collect Cant's durable state store
    Storage {
        #[command(subcommand)]
        action: Option<StorageCommand>,
    },
}

#[derive(Subcommand)]
enum StorageCommand {
    /// Show database, blob, and driver-session disk usage (default)
    Status,
    /// Run retention TTL and budget garbage collection
    Gc {
        /// Preview what would be pruned without deleting anything
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum HookCommand {
    /// SessionStart hook reporting Cant daemon readiness to the user (zero model tokens)
    SessionStart {
        #[arg(long, value_enum, default_value_t = hook::HookHost::Auto)]
        host: hook::HookHost,
    },
    /// PreToolUse hook injecting sessionId/cwd and optionally enforcing strict Cant mode
    PreTool {
        /// Block direct workspace file/shell tools and redirect to cant repl (overridable via CANT_STRICT=0 or config.strict=false)
        #[arg(long)]
        strict: bool,
        /// Harness hook protocol (auto-detected from stdin JSON if omitted)
        #[arg(long, value_enum, default_value_t = hook::HookHost::Auto)]
        host: hook::HookHost,
    },
    /// PreInvocation / UserPromptSubmit hook injecting completed background job notices
    PreInvocation {
        #[arg(long, value_enum, default_value_t = hook::HookHost::Auto)]
        host: hook::HookHost,
    },
    /// PostToolUse hook injecting completed background job notices mid-turn
    PostTool {
        #[arg(long, value_enum, default_value_t = hook::HookHost::Auto)]
        host: hook::HookHost,
    },
    /// Stop hook waking the agent when active background jobs completed
    Stop {
        #[arg(long, value_enum, default_value_t = hook::HookHost::Auto)]
        host: hook::HookHost,
    },
}

#[derive(Subcommand)]
enum JobsCommand {
    /// List all jobs (default)
    List {
        /// Optional filter by session ID
        #[arg(long)]
        session: Option<String>,
        /// Filter to the active Codex/agent workspace for the current directory
        #[arg(long)]
        attach: bool,
    },
    /// Show bounded monitor output for a job ID
    Tail {
        id: String,
        #[arg(long, default_value_t = 16384)]
        max_bytes: usize,
    },
    /// Cancel a running job by ID
    Cancel { id: String },
}

#[derive(Subcommand)]
enum SessionsCommand {
    /// List interactive sessions (default)
    List,
    /// Change an interactive session's working directory
    SetCwd {
        /// Session ID to migrate
        session_id: String,
        /// Target existing directory path
        cwd: PathBuf,
    },
}

#[derive(Subcommand)]
enum ChannelsCommand {
    /// List channels (default)
    List {
        /// Include closed channels
        #[arg(long)]
        all: bool,
    },
    /// Remove an absent, unmanaged member from an open public room by exact IDs
    Forget {
        channel_id: String,
        member_id: String,
    },
    /// Show recent messages in a channel or #room
    Read {
        /// Channel ID or #room name
        channel: String,
        /// Max number of recent messages to display
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
}

#[derive(Subcommand)]
enum SdkCommand {
    /// Print built-in bindings for all guests as JSON (not live permissions or client extensions)
    Catalog {
        /// Include only this guest
        #[arg(long, value_name = guest::LANGUAGES.as_str(), value_parser = guest::parse)]
        language: Option<GuestId>,
        /// Generate a Markdown reference instead of JSON
        #[arg(long)]
        markdown: bool,
    },
    /// Print cant.pyi for all built-in Monty APIs (not live permissions or client extensions)
    Stubs,
}

#[derive(Subcommand)]
enum ProtocolCommand {
    /// Emit the canonical Protocol v2 JSON Schema (Draft 2020-12) offline
    Schema {
        /// Emit compact single-line JSON instead of pretty-printed JSON
        #[arg(long)]
        compact: bool,
    },
}

#[derive(Subcommand)]
enum SkillCommand {
    /// Render SKILL.md from stdin offline; --language here does not select a runtime
    Render {
        #[arg(long)]
        language: String,
    },
}

fn render_skill(language: &str) -> Result<(), String> {
    use cant_host::sessions::skills::{render, MAX_BYTES};
    use std::io::Read;
    let mut source = String::new();
    io::stdin()
        .take(MAX_BYTES as u64 + 1)
        .read_to_string(&mut source)
        .map_err(|e| e.to_string())?;
    let markdown = render(&source, language)?;
    io::stdout()
        .write_all(markdown.as_bytes())
        .map_err(|e| e.to_string())
}

fn build_manager(
    cfg: &CantConfig,
    socket: &Path,
    args: DaemonArgs,
) -> Result<Arc<ReplManager>, String> {
    let guests = guest::prepare(cfg, socket)?;
    let plan = LaunchPlan::resolve(cfg.language, cfg, socket);
    let adapters = Arc::new(AdapterHub::new());
    let mut drivers = WorkerDriverRegistry::new();
    if plan.supports_workers() {
        drivers.register(Arc::new(AgyWorkerDriver::new(cfg.worker_model.clone())));
        drivers.register(Arc::new(CodexWorkerDriver::new(cfg.worker_model.clone())));
    }
    // Interactive Pi sessions still use the adapter hub, not this one-shot driver.
    if plan.supports_pi_worker() {
        drivers.register(Arc::new(AdapterWorkerDriver::new(
            "pi",
            Arc::clone(&adapters),
        )));
    }
    let jobs = Arc::new(JobManager::new(Arc::new(drivers)));

    let catalog = Arc::new(CapabilityCatalog::new());
    register_builtin_capabilities(&catalog);

    let (st, notice) = StateStore::open(&cfg.persistence)
        .map_err(|e| format!("failed opening state store: {e}"))?;
    if let Some(msg) = notice {
        eprintln!("[cantd] {msg}");
    }
    if let Some(guest) = args.adopt_legacy_guest {
        st.adopt_legacy_guest(guest, args.adopt_legacy_session)?;
    }
    let store = Arc::new(st);
    let manager = match guests {
        Prepared::Single(language) => {
            let manager = ReplManager::with_store(language, catalog, adapters, jobs, store);
            if plan.checkpoints() {
                manager.with_durable_checkpoints()?
            } else {
                manager
            }
        }
        Prepared::Mixed {
            primary,
            additional,
        } => ReplManager::with_mixed_guests_list(
            primary,
            additional,
            catalog,
            adapters,
            jobs,
            store,
            Default::default(),
        )?,
    }
    .with_pool_config(cfg.clone())
    .with_janet_runner_pin(option_env!("CANT_BUILD_JANET_SHA256"))
    .with_monty_runner_pin(option_env!("CANT_BUILD_MONTY_SHA256"))
    .with_lua_runner_pin(option_env!("CANT_BUILD_LUA_SHA256"));
    Ok(Arc::new(manager))
}

fn merge_disabled(cfg: &CantConfig, cli_disable: Vec<String>) -> Vec<String> {
    let mut out = cfg.disabled_namespaces.clone();
    for item in cli_disable {
        if !out.contains(&item) {
            out.push(item);
        }
    }
    out
}

fn check_sub_llm_entry(command: &Commands, marker: Option<&std::ffi::OsStr>) -> Result<(), String> {
    if !matches!(command, Commands::Hook { .. }) && marker.is_some_and(|v| !v.is_empty()) {
        return Err(format!(
            "cant is disabled inside a sub-LM process ({SUB_LLM_ENV} is set)."
        ));
    }
    Ok(())
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let cli = Cli::parse();
    if let Err(e) = check_sub_llm_entry(&cli.command, std::env::var_os(SUB_LLM_ENV).as_deref()) {
        eprintln!("Error: {e}");
        return std::process::ExitCode::FAILURE;
    }
    match run_top(cli).await {
        Ok(code) => code,
        Err(e) => {
            eprintln!("cant error: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run_top(cli: Cli) -> Result<std::process::ExitCode, String> {
    if let Commands::Daemon(args) = cli.command {
        let cfg = CantConfig::load();
        if cli.url.is_some() {
            return Err(
                "--url cannot be used with `cant daemon` (use --listen to enable HTTP/WS)".into(),
            );
        }
        let socket = cli.socket.unwrap_or_else(default_socket_path);
        let env_listen = std::env::var("CANT_HTTP_LISTEN")
            .ok()
            .filter(|s| !s.trim().is_empty());
        if args.listen.is_none()
            && env_listen.is_none()
            && cfg.has_parse_error(cant_host::config::ConfigSection::Http)
        {
            return Err(
                "Invalid `http` configuration in config.json (http.listen must be a loopback host:port like 127.0.0.1:7420)"
                    .into(),
            );
        }
        let http_listen = cfg.http.resolved_listen(args.listen.as_deref())?;
        args.validate(
            &cfg,
            std::env::var_os("CANT_DATA_DIR").as_deref(),
            std::env::var_os("CANT_CONFIG").as_deref(),
        )?;
        guest::preflight(&cfg, &socket)?;
        return match cant_host::daemon::run_daemon_supervised_with_http(
            &socket,
            http_listen,
            || build_manager(&cfg, &socket, args),
        )
        .await?
        {
            cant_host::daemon::DaemonExit::Shutdown => Ok(std::process::ExitCode::SUCCESS),
            cant_host::daemon::DaemonExit::RestartViaSupervisor => Ok(
                std::process::ExitCode::from(cant_host::systemd::RESTART_EXIT_CODE as u8),
            ),
        };
    }
    run(cli).await.map(|()| std::process::ExitCode::SUCCESS)
}

async fn run(cli: Cli) -> Result<(), String> {
    let cfg = std::cell::LazyCell::new(CantConfig::load);
    let url_env = if cli.socket.is_none() {
        cli.url.clone().or_else(|| {
            std::env::var("CANT_URL")
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
    } else {
        None
    };
    let endpoint = match url_env {
        Some(raw) => DaemonEndpoint::parse_http(&raw)?,
        None => DaemonEndpoint::Unix(cli.socket.clone().unwrap_or_else(default_socket_path)),
    };
    let is_remote_url = matches!(endpoint, DaemonEndpoint::Http(_));
    let require_local = |cmd: &str| -> Result<(), String> {
        if is_remote_url {
            return Err(format!(
                "`cant {cmd}` requires a local Unix socket; omit `--url` / `CANT_URL`."
            ));
        }
        Ok(())
    };
    let socket = cli.socket.unwrap_or_else(default_socket_path);

    match cli.command {
        Commands::Sdk(command) => {
            let output = match command {
                SdkCommand::Catalog { language, markdown } => sdk::catalog(language, markdown)?,
                SdkCommand::Stubs => cant_lang_monty::sdk::builtin_stub()?,
            };
            io::stdout()
                .write_all(output.as_bytes())
                .map_err(|e| e.to_string())
        }
        Commands::Protocol(ProtocolCommand::Schema { compact }) => {
            let output = if compact {
                let mut s = serde_json::to_string(&cant_protocol::schema::protocol_v2_schema())
                    .map_err(|e| e.to_string())?;
                s.push('\n');
                s
            } else {
                cant_protocol::schema::protocol_v2_schema_json()
            };
            io::stdout()
                .write_all(output.as_bytes())
                .map_err(|e| e.to_string())
        }
        Commands::Skills(SkillCommand::Render { language }) => render_skill(&language),
        Commands::CheckpointCheck { data_dir } => {
            require_local("checkpoint-check")?;
            checkpoint_check::run(&data_dir).await
        }
        Commands::Daemon(_) => unreachable!("handled in run_top"),
        Commands::Mcp {
            mode,
            session,
            disable,
            driver,
            language,
            background_tool,
        } => {
            require_local("mcp")?;
            let stamped_native = std::env::var_os("CANT_REPL_GUEST").as_deref()
                == Some(std::ffi::OsStr::new("native"));
            if stamped_native
                && (mode.as_deref() == Some("repl")
                    || language.is_some()
                    || std::env::var_os("CANT_REPL_LAUNCH").is_none_or(|id| id.is_empty()))
            {
                return Err("Native MCP requires a live launch and cannot be combined with --mode repl or --language".into());
            }
            if stamped_native || mode.as_deref() == Some("native") {
                // Agy's static plugin also requests the REPL-only background tool.
                // Ignore that flag on managed native launches, never enable it.
                if language.is_some() || (!stamped_native && background_tool) {
                    return Err(
                        "--mode native cannot be combined with --language or --background-tool"
                            .into(),
                    );
                }
                return run_mcp_stdio(
                    &socket,
                    McpOptions {
                        target: McpTarget::native(&socket, session)?,
                        disabled_namespaces: merge_disabled(&cfg, disable),
                        worker_driver: driver.unwrap_or_default(),
                        enable_background_tool: false,
                    },
                )
                .await;
            }
            if session.is_some() && driver.is_some() {
                return Err("--session cannot be combined with --driver in REPL mode".into());
            }
            let configured = guest::configured(&cfg)?;
            if session.is_some() || language == Some(GuestId::Janet) {
                cfg.require_full_config(GuestId::Janet)?;
            }
            // Match the plugin's explicit flag, not the default worker driver.
            // The hooked agy route depends on the runner override, not checkpoint preflight.
            let use_agy = configured == GuestId::Janet
                || std::env::var_os("CANT_REPL_LAUNCH").is_some()
                || !guest::monty_override();
            // A partial managed bridge must not fall through to a hook or a
            // standalone session. Only the daemon can authorize the launch.
            let managed_bridge = std::env::var_os("CANT_MCP_CWD").is_some()
                || std::env::var_os("CANT_REPL_GUEST").is_some();
            let target = match (configured, driver.as_deref(), session) {
                (GuestId::Janet | GuestId::Lua, Some(driver @ ("agy" | "codex")), None)
                    if managed_bridge =>
                {
                    let target = McpTarget::managed_guest(driver, &socket)?;
                    if (configured == GuestId::Lua
                        && target.managed_guest_id() != Some(GuestId::Lua))
                        || language.is_some_and(|id| Some(id) != target.managed_guest_id())
                    {
                        return Err("Managed MCP language differs from launch guest".into());
                    }
                    target
                }
                (GuestId::Monty, Some("agy"), None) if managed_bridge => {
                    let target = McpTarget::managed_guest("agy", &socket)?;
                    if target.managed_guest_id() != Some(GuestId::Monty)
                        || language.is_some_and(|id| id != GuestId::Monty)
                    {
                        return Err("Invalid managed MCP target".into());
                    }
                    target
                }
                _ if managed_bridge => return Err("Invalid managed MCP target".into()),
                (guest @ (GuestId::Janet | GuestId::Monty), Some("agy"), None) if use_agy => {
                    if guest == GuestId::Janet {
                        cfg.require_full_config(GuestId::Janet)?;
                    }
                    if language.is_some_and(|id| id != guest) {
                        return Err(format!(
                            "Antigravity MCP language differs from configured {}",
                            guest.as_str()
                        ));
                    }
                    if std::env::var_os("CANT_REPL_LAUNCH").is_some()
                        && (!socket.is_absolute()
                            || std::env::var_os("CANT_SOCKET").as_deref()
                                != Some(socket.as_os_str()))
                    {
                        return Err("Managed Antigravity requires its launch socket".into());
                    }
                    McpTarget::agy_for(guest)?
                }
                (_, _, session) => McpTarget::select(configured, language, session)?,
            };
            let options = McpOptions {
                target,
                disabled_namespaces: merge_disabled(&cfg, disable),
                worker_driver: driver
                    .or_else(|| cfg.worker_driver.clone())
                    .unwrap_or_else(|| "agy".into()),
                enable_background_tool: background_tool,
            };
            run_mcp_stdio(&socket, options).await
        }
        Commands::Hook { kind } => {
            require_local("hook")?;
            match kind {
                HookCommand::SessionStart { host } => {
                    if hook::should_silence_session_start() {
                        println!("{{}}");
                        Ok(())
                    } else {
                        let effective_strict = hook::resolve_strict(true, cfg.strict);
                        hook::run_session_start(&socket, host, effective_strict).await
                    }
                }
                HookCommand::PreTool { strict, host } => {
                    let effective_strict = hook::resolve_strict(strict, cfg.strict);
                    hook::run_pre_tool(effective_strict, host)
                }
                HookCommand::PreInvocation { host } => {
                    hook::run_pre_invocation(&socket, host).await
                }
                HookCommand::PostTool { host } => hook::run_post_tool(&socket, host).await,
                HookCommand::Stop { host } => hook::run_stop(&socket, host).await,
            }
        }
        Commands::Ping => {
            match send_endpoint_request(&endpoint, &DaemonRequest::Ping, None).await {
                Ok(resp) => {
                    println!("{}", serde_json::to_string_pretty(&resp).unwrap());
                    Ok(())
                }
                Err(e) => Err(e),
            }
        }
        Commands::Status { json } => {
            match send_endpoint_request(&endpoint, &DaemonRequest::Status, None).await {
                Ok(DaemonResponse::Status { status }) => {
                    if json {
                        println!("{}", serde_json::to_string_pretty(&status).unwrap());
                    } else {
                        let active = status.workspaces.iter().filter(|w| w.active).count();
                        println!("cant daemon v{} (pid {})", status.version, status.pid);
                        println!(
                            "workspaces:    {} ({} active)",
                            status.workspaces.len(),
                            active
                        );
                        for ws in &status.workspaces {
                            let state = if ws.active { "active" } else { "idle" };
                            let usage = match ws.usage {
                                Some(u) => format!(
                                    "{}/{} evals, {}/{} source bytes",
                                    u.evaluations, u.max_evaluations, u.source_bytes, u.max_sources
                                ),
                                None => "no evals yet".into(),
                            };
                            println!(
                                "  {} · g{} · {} · {} · {}",
                                ws.session_id, ws.generation, state, usage, ws.cwd
                            );
                        }
                        let r = status.repl_restarts;
                        let last = r
                            .last_restart_at_ms
                            .map(|ms| format!(", last_restart_at_ms={ms}"))
                            .unwrap_or_default();
                        println!(
                            "repl restarts: {} (budget_evaluations={}, budget_sources={}, runtime_failure={}, catalog_changed={}, cancelled={}, reset={}{})",
                            r.total,
                            r.budget_evaluations,
                            r.budget_sources,
                            r.runtime_failure,
                            r.catalog_changed,
                            r.cancelled,
                            r.reset,
                            last
                        );
                    }
                    Ok(())
                }
                Ok(DaemonResponse::Error { message }) => Err(message),
                Ok(_) => Err("Unexpected daemon response.".into()),
                Err(e) => Err(e),
            }
        }
        Commands::Peers { all } => {
            match send_endpoint_request(
                &endpoint,
                &DaemonRequest::ListPeers { include_stale: all },
                None,
            )
            .await
            {
                Ok(DaemonResponse::Peers { peers }) => {
                    if peers.is_empty() {
                        println!("No active peers.");
                    } else {
                        for p in peers {
                            let topic = p
                                .topic
                                .as_deref()
                                .map(|t| format!(" — {t}"))
                                .unwrap_or_default();
                            let stale = if p.stale { " [stale]" } else { "" };
                            println!(
                                "{:<18} {:<11} {:<10} {}{stale}{topic}",
                                p.handle,
                                format!("{:?}", p.harness).to_lowercase(),
                                format!("{:?}", p.reachability).to_lowercase(),
                                p.cwd
                            );
                        }
                    }
                    Ok(())
                }
                Ok(DaemonResponse::Error { message }) => Err(message),
                Ok(_) => Err("Unexpected daemon response.".into()),
                Err(e) => Err(e),
            }
        }
        Commands::Sessions { action } => match action.unwrap_or(SessionsCommand::List) {
            SessionsCommand::List => {
                match send_endpoint_request(&endpoint, &DaemonRequest::ListSessions, None).await {
                    Ok(DaemonResponse::Sessions { sessions, .. }) => {
                        if sessions.is_empty() {
                            println!("No sessions.");
                        } else {
                            for s in sessions {
                                let handle = s.handle.as_deref().unwrap_or("-");
                                let ch = s.channel_id.as_deref().unwrap_or("-");
                                println!(
                                    "{:<18} {:<11} {:<8} {:<14} {:<8} {}",
                                    s.id,
                                    format!("{:?}", s.status).to_lowercase(),
                                    s.driver,
                                    handle,
                                    ch,
                                    s.cwd
                                );
                            }
                        }
                        Ok(())
                    }
                    Ok(DaemonResponse::Error { message }) => Err(message),
                    Ok(_) => Err("Unexpected daemon response.".into()),
                    Err(e) => Err(e),
                }
            }
            SessionsCommand::SetCwd { session_id, cwd } => {
                let resolved = if cwd.is_absolute() {
                    cwd
                } else {
                    if is_remote_url {
                        return Err(
                            "Target cwd must be an absolute path when targeting a remote --url."
                                .into(),
                        );
                    }
                    std::env::current_dir()
                        .map_err(|e| format!("Cannot read current directory: {e}"))?
                        .join(cwd)
                };
                let cwd_str = resolved
                    .to_str()
                    .ok_or_else(|| "Target cwd must be valid UTF-8.".to_owned())?
                    .to_owned();
                match send_endpoint_request(
                    &endpoint,
                    &DaemonRequest::SessionSetCwd {
                        session_id,
                        cwd: cwd_str,
                    },
                    None,
                )
                .await
                {
                    Ok(DaemonResponse::SessionCwdSet { session, mode }) => {
                        let mode_str = match mode {
                            cant_protocol::daemon::CwdSwitchMode::Unchanged => "unchanged",
                            cant_protocol::daemon::CwdSwitchMode::DeferredOnWake => {
                                "deferred_on_wake"
                            }
                            cant_protocol::daemon::CwdSwitchMode::DeferredAfterTurn => {
                                "deferred_after_turn"
                            }
                        };
                        println!(
                            "Updated {} cwd to {} ({mode_str}).",
                            session.id, session.cwd
                        );
                        Ok(())
                    }
                    Ok(DaemonResponse::Error { message }) => Err(message),
                    Ok(_) => Err("Unexpected daemon response.".into()),
                    Err(e) => Err(e),
                }
            }
        },
        Commands::Channels { session, action } => {
            match action.unwrap_or(ChannelsCommand::List { all: false }) {
                ChannelsCommand::List { all } => {
                    match send_endpoint_request(
                        &endpoint,
                        &DaemonRequest::ListChannels {
                            session_id: session,
                            include_closed: all,
                        },
                        None,
                    )
                    .await
                    {
                        Ok(DaemonResponse::Channels { channels }) => {
                            if channels.is_empty() {
                                println!("No channels.");
                            } else {
                                for c in channels {
                                    let state = if c.closed { "closed" } else { "open" };
                                    let label = match c.name.as_deref() {
                                        Some(name) => format!("{} (#{name})", c.id),
                                        None => c.id.clone(),
                                    };
                                    let topic = c
                                        .topic
                                        .as_deref()
                                        .map(|t| format!(" — {t}"))
                                        .unwrap_or_default();
                                    println!(
                                        "{:<24} {:<6} {:>3} msgs  [{}]{topic}",
                                        label,
                                        state,
                                        c.message_count,
                                        c.members.join(", ")
                                    );
                                }
                            }
                            Ok(())
                        }
                        Ok(DaemonResponse::Error { message }) => Err(message),
                        Ok(_) => Err("Unexpected daemon response.".into()),
                        Err(e) => Err(e),
                    }
                }
                ChannelsCommand::Forget {
                    channel_id,
                    member_id,
                } => {
                    if session.is_some() {
                        return Err("channels forget is local admin only; omit --session.".into());
                    }
                    let request = DaemonRequest::ChannelForget {
                        channel_id: channel_id.clone(),
                        member_id: member_id.clone(),
                    };
                    match send_endpoint_request(&endpoint, &request, None).await? {
                        DaemonResponse::Ok => {
                            println!("Removed {member_id} from {channel_id}.");
                            Ok(())
                        }
                        DaemonResponse::Error { message } => Err(message),
                        _ => Err("Unexpected daemon response.".into()),
                    }
                }
                ChannelsCommand::Read { channel, limit } => {
                    match send_endpoint_request(
                        &endpoint,
                        &DaemonRequest::ChannelRead {
                            channel,
                            session_id: session,
                            limit,
                        },
                        None,
                    )
                    .await
                    {
                        Ok(DaemonResponse::ChannelMessages { channel, messages }) => {
                            let label = match channel.name.as_deref() {
                                Some(name) => format!("{} (#{name})", channel.id),
                                None => channel.id.clone(),
                            };
                            println!(
                                "=== {} ({} msgs, members: {}) ===",
                                label,
                                channel.message_count,
                                channel.members.join(", ")
                            );
                            for m in messages {
                                println!("#{:<3} {}: {}", m.seq, m.from_handle, m.body);
                            }
                            Ok(())
                        }
                        Ok(DaemonResponse::Error { message }) => Err(message),
                        Ok(_) => Err("Unexpected daemon response.".into()),
                        Err(e) => Err(e),
                    }
                }
            }
        }
        Commands::Say {
            target,
            message,
            handle,
            session,
        } => {
            let cwd = std::env::current_dir()
                .ok()
                .map(|p| p.to_string_lossy().into_owned());
            match send_endpoint_request(
                &endpoint,
                &DaemonRequest::ChannelSend {
                    reply_capabilities: vec![],
                    target,
                    body: message,
                    session_id: Some(session),
                    handle: Some(handle),
                    cwd,
                },
                None,
            )
            .await
            {
                Ok(DaemonResponse::ChannelSent {
                    channel_id,
                    message,
                    ..
                }) => {
                    println!(
                        "Sent #{} to {} as {}.",
                        message.seq, channel_id, message.from_handle
                    );
                    Ok(())
                }
                Ok(DaemonResponse::Error { message }) => Err(message),
                Ok(_) => Err("Unexpected daemon response.".into()),
                Err(e) => Err(e),
            }
        }
        Commands::Pool { action, status } => {
            require_local("pool")?;
            let action = action.unwrap_or(pool_cli::PoolCommand::Status(status));
            pool_cli::run(&socket, cfg.clone(), action).await
        }
        Commands::Node { action } => {
            if action.requires_local_hub() {
                require_local("node")?;
            }
            node_cli::run(&socket, action).await
        }
        Commands::Storage { action } => match action.unwrap_or(StorageCommand::Status) {
            StorageCommand::Status => {
                match send_endpoint_request(&endpoint, &DaemonRequest::StorageStatus, None).await {
                    Ok(DaemonResponse::StorageStatus { status }) => {
                        let mb = |b: u64| format!("{:.2} MiB", b as f64 / (1024.0 * 1024.0));
                        println!(
                            "persistence: {}",
                            if status.enabled {
                                "enabled"
                            } else {
                                "disabled (in-memory)"
                            }
                        );
                        if let Some(dir) = status.data_dir {
                            println!("data dir:    {dir}");
                        }
                        println!(
                            "disk usage:  {} / {} (db {} [live {}, freelist {} reclaimable], blobs {}, checkpoints {}, driver sessions {})",
                            mb(status.total_bytes),
                            mb(status.max_total_bytes),
                            mb(status.db_bytes),
                            mb(status.db_live_bytes),
                            mb(status.db_freelist_bytes),
                            mb(status.blobs_bytes),
                            mb(status.checkpoints_bytes),
                            mb(status.driver_sessions_bytes),
                        );
                        let ck = &status.repl_checkpoints;
                        let ck_total = ck.active_count
                            + ck.hibernated_count
                            + ck.stopped_count
                            + ck.standalone_count;
                        let cap_str = if ck.max_bytes == 0 {
                            "unbounded".to_string()
                        } else {
                            mb(ck.max_bytes)
                        };
                        println!(
                            "repl checkpoints: {} total (active={}, hibernated={}, stopped={}, standalone={}), raw {} -> compressed {} / {}",
                            ck_total,
                            ck.active_count,
                            ck.hibernated_count,
                            ck.stopped_count,
                            ck.standalone_count,
                            mb(ck.raw_bytes),
                            mb(ck.compressed_bytes),
                            cap_str,
                        );
                        if !ck.top_largest.is_empty() {
                            let items: Vec<String> = ck
                                .top_largest
                                .iter()
                                .map(|e| {
                                    format!(
                                        "{} ({}/{}: {} -> {})",
                                        e.sid,
                                        e.language,
                                        e.tier,
                                        mb(e.raw_bytes),
                                        mb(e.compressed_bytes)
                                    )
                                })
                                .collect();
                            println!("  largest:   {}", items.join(", "));
                        }
                        let ds = &status.driver_sessions;
                        println!(
                            "driver sessions: active {} ({}), stopped {} ({}), orphaned {} ({})",
                            ds.active_files,
                            mb(ds.active_bytes),
                            ds.stopped_files,
                            mb(ds.stopped_bytes),
                            ds.orphan_files,
                            mb(ds.orphan_bytes),
                        );
                        println!(
                            "entities:    {} channels ({} open, {} closed, {} pinned), {} messages, {} sessions, {} blobs",
                            status.channel_count,
                            status.open_channel_count,
                            status.closed_channel_count,
                            status.pinned_channel_count,
                            status.message_count,
                            status.session_count,
                            status.blob_count,
                        );
                        let r = status.repl_restarts;
                        println!(
                            "restarts:    {} total (budget_evaluations={}, budget_sources={}, runtime_failure={}, catalog_changed={}, cancelled={}, reset={})",
                            r.total,
                            r.budget_evaluations,
                            r.budget_sources,
                            r.runtime_failure,
                            r.catalog_changed,
                            r.cancelled,
                            r.reset,
                        );
                        if status.reclaimable_bytes > 0 {
                            println!(
                                "reclaimable: ~{} (run 'cant storage gc' or 'cant storage gc --dry-run')",
                                mb(status.reclaimable_bytes),
                            );
                        }
                        Ok(())
                    }
                    Ok(DaemonResponse::Error { message }) => Err(message),
                    Ok(_) => Err("Unexpected daemon response.".into()),
                    Err(e) => Err(e),
                }
            }
            StorageCommand::Gc { dry_run } => {
                match send_endpoint_request(&endpoint, &DaemonRequest::StorageGc { dry_run }, None)
                    .await
                {
                    Ok(DaemonResponse::StorageGc { report }) => {
                        let mode = if report.dry_run { "dry-run" } else { "applied" };
                        let mb = |b: u64| format!("{:.2} MiB", b as f64 / (1024.0 * 1024.0));
                        println!(
                            "gc ({mode}): expired_blobs={}, expired_closed_rooms={}, expired_ephemeral_rooms={}, pruned_stopped_sessions={}, pruned_checkpoints={}, budget_evicted_blobs={}, budget_evicted_rooms={}, orphan_blobs={}, orphan_driver_sessions={}, orphan_checkpoints={}, freelist={}, freed={}",
                            report.expired_blobs,
                            report.expired_closed_rooms,
                            report.expired_ephemeral_rooms,
                            report.pruned_stopped_sessions,
                            report.pruned_checkpoints,
                            report.budget_evicted_blobs,
                            report.budget_evicted_rooms,
                            report.orphan_files_removed,
                            report.orphan_driver_session_files,
                            report.orphan_checkpoint_files,
                            mb(report.freelist_reclaimed_bytes),
                            mb(report.freed_bytes),
                        );
                        Ok(())
                    }
                    Ok(DaemonResponse::Error { message }) => Err(message),
                    Ok(_) => Err("Unexpected daemon response.".into()),
                    Err(e) => Err(e),
                }
            }
        },
        Commands::Workspaces => {
            match send_endpoint_request(&endpoint, &DaemonRequest::ListWorkspaces, None).await {
                Ok(resp) => {
                    println!("{}", serde_json::to_string_pretty(&resp).unwrap());
                    Ok(())
                }
                Err(e) => Err(e),
            }
        }
        Commands::Jobs { action } => match action.unwrap_or(JobsCommand::List {
            session: None,
            attach: false,
        }) {
            JobsCommand::List { session, attach } => {
                async {
                    let session_id = if attach {
                        let response =
                            send_endpoint_request(&endpoint, &DaemonRequest::ListWorkspaces, None)
                                .await?;
                        Some(
                            lookup_attached_session(response, None, session, None, None)
                                .await?
                                .session_id,
                        )
                    } else {
                        session
                    };
                    match send_endpoint_request(
                        &endpoint,
                        &DaemonRequest::ListJobs { session_id },
                        None,
                    )
                    .await
                    {
                        Ok(DaemonResponse::Jobs { jobs }) => {
                            if jobs.is_empty() {
                                println!("No jobs.");
                            } else {
                                for j in jobs {
                                    println!(
                                        "{:<18} {:<9} {:<10} {:>6}ms  {} — {}",
                                        j.id, j.kind, j.status, j.elapsed_ms, j.name, j.summary
                                    );
                                }
                            }
                            Ok(())
                        }
                        Ok(DaemonResponse::Error { message }) => Err(message),
                        Ok(_) => Err("Unexpected daemon response.".into()),
                        Err(e) => Err(e),
                    }
                }
                .await
            }
            JobsCommand::Tail { id, max_bytes } => {
                match send_endpoint_request(
                    &endpoint,
                    &DaemonRequest::JobTail {
                        id,
                        max_bytes,
                        session_id: None,
                    },
                    None,
                )
                .await
                {
                    Ok(DaemonResponse::JobTail {
                        id,
                        kind,
                        status,
                        output,
                        ..
                    }) => {
                        println!("=== {id} ({kind}, {status}) ===");
                        print!("{output}");
                        if !output.ends_with('\n') && !output.is_empty() {
                            println!();
                        }
                        Ok(())
                    }
                    Ok(DaemonResponse::Error { message }) => Err(message),
                    Ok(_) => Err("Unexpected daemon response.".into()),
                    Err(e) => Err(e),
                }
            }
            JobsCommand::Cancel { id } => {
                match send_endpoint_request(
                    &endpoint,
                    &DaemonRequest::CancelJob {
                        id: id.clone(),
                        session_id: None,
                    },
                    None,
                )
                .await
                {
                    Ok(DaemonResponse::Ok) => {
                        println!("Cancelled job {id}.");
                        Ok(())
                    }
                    Ok(DaemonResponse::Error { message }) => Err(message),
                    Ok(_) => Err("Unexpected daemon response.".into()),
                    Err(e) => Err(e),
                }
            }
        },
        Commands::Shutdown(args) => {
            require_local("shutdown")?;
            stop_daemon(&socket, args.mode(StopMode::Immediate))
                .await
                .map(|()| println!("Cant daemon shut down."))
        }
        Commands::Restart(args) => {
            require_local("restart")?;
            // Don't stop a working daemon if its replacement cannot select a guest.
            guest::prepare(&cfg, &socket)?;
            restart_daemon(
                &socket,
                args.mode(StopMode::Drain(std::time::Duration::from_secs(30))),
                cfg.language,
            )
            .await
            .map(|()| println!("Cant daemon restarted."))
        }
        Commands::Repl {
            session,
            attach,
            workspace_id,
            cwd,
            language,
            stateless,
            disable,
            driver,
            op,
            name,
            query,
            origin,
            code,
        } => {
            require_local("repl")?;
            if std::env::var_os("CANT_REPL_LAUNCH").is_some() {
                return Err("A managed REPL launch cannot use the CLI".into());
            }
            let configured = guest::configured(&cfg)?;
            let selected = language.unwrap_or(configured);
            if selected.requires_checkpoints() {
                cfg.require_full_config(selected)?;
            }
            let connection =
                Connection::for_guests(&socket, configured, selected, cfg.mixed_guests);
            if stateless {
                let source = match code {
                    Some(c) => c,
                    None => {
                        let mut buf = String::new();
                        io::Read::read_to_string(&mut io::stdin().lock(), &mut buf)
                            .map_err(|e| format!("Failed reading script from stdin: {e}"))?;
                        buf
                    }
                };
                if source.trim().is_empty() {
                    return Err(
                        "`cant repl --stateless` requires source code as an argument or on stdin."
                            .into(),
                    );
                }
                let raw_cwd = cwd
                    .or_else(|| std::env::current_dir().ok())
                    .ok_or("Cannot determine working directory")?;
                let abs_cwd = if raw_cwd.is_absolute() {
                    raw_cwd
                } else {
                    std::env::current_dir()
                        .map_err(|e| format!("Cannot determine working directory: {e}"))?
                        .join(raw_cwd)
                };
                let canon_cwd = abs_cwd
                    .canonicalize()
                    .map_err(|e| format!("Invalid --cwd {}: {e}", abs_cwd.display()))?;
                let cwd_str = canon_cwd
                    .into_os_string()
                    .into_string()
                    .map_err(|_| "Working directory must be valid UTF-8".to_string())?;
                let (_primary, observed) = connection.resolve_repl(GuestPin::new(language)).await?;
                let active = guest::active(selected, observed)?;
                let req = DaemonRequest::EvalScript {
                    cwd: cwd_str,
                    language: active.into(),
                    code: source,
                    inputs: BTreeMap::new(),
                    bindings: BTreeMap::new(),
                    disabled_namespaces: merge_disabled(&cfg, disable),
                    env: forwarded_env(),
                    timeout_ms: None,
                };
                match connection.request(&req, true).await? {
                    DaemonResponse::EvalScript {
                        ok: true,
                        value,
                        console,
                        ..
                    } => {
                        for line in console {
                            eprintln!("{line}");
                        }
                        let rendered =
                            serde_json::to_string(&value.unwrap_or(serde_json::Value::Null))
                                .map_err(|e| format!("Failed formatting JSON result: {e}"))?;
                        println!("{rendered}");
                        return Ok(());
                    }
                    DaemonResponse::EvalScript {
                        ok: false,
                        error,
                        console,
                        ..
                    } => {
                        for line in console {
                            eprintln!("{line}");
                        }
                        return Err(error.unwrap_or_else(|| "EvalScript failed".into()));
                    }
                    DaemonResponse::Error { message } => return Err(message),
                    _ => return Err("Unexpected daemon response.".into()),
                }
            }
            let plan = LaunchPlan::resolve(selected, &cfg, &socket);
            let worker_driver = if plan.supports_workers() {
                driver
                    .or_else(|| cfg.worker_driver.clone())
                    .unwrap_or_else(|| "agy".into())
            } else {
                if driver.is_some() {
                    return Err("PsychoScript does not support --driver".into());
                }
                // WorkspaceKey requires a driver even when none are registered.
                "agy".into()
            };
            let destination =
                Destination::new(plan, &worker_driver, session, cwd, attach, workspace_id)?;
            let (primary, observed) = connection.resolve_repl(GuestPin::new(language)).await?;
            let active = guest::active(selected, observed)?;
            let (session_id, cwd, attached) = match destination {
                Destination::Attach { session, cwd, id } => {
                    let list_pinned =
                        id.is_some() || !matches!(connection, Connection::Auto(_, GuestId::Monty));
                    let response = connection
                        .request(&DaemonRequest::ListWorkspaces, list_pinned)
                        .await?;
                    let ws = lookup_attached_session(
                        response,
                        cwd,
                        session,
                        id,
                        Some(active.as_str().into()),
                    )
                    .await?;
                    if ws.language != active.as_str() {
                        return Err(
                            "Workspace language differs from selected language; check `cant workspaces`."
                                .into(),
                        );
                    }
                    (ws.session_id, ws.cwd, Some(ws.workspace_id))
                }
                Destination::Direct { session, cwd } => (session, cwd, None),
            };
            let key = WorkspaceKey {
                session_id,
                cwd,
                language: active.as_str().into(),
                disabled_namespaces: merge_disabled(&cfg, disable),
                worker_driver,
                env: forwarded_env(),
            };
            if op.is_none() && code.is_none() {
                let allow_jobs = active == GuestId::Monty && primary == GuestId::Monty;
                run_interactive_repl(
                    connection,
                    active,
                    allow_jobs,
                    key,
                    attached.as_deref(),
                    io::stdin().lock(),
                )
                .await
            } else {
                let parsed_origin = match origin.as_deref() {
                    Some("user") => Some(ReplOrigin::User),
                    Some("all") => Some(ReplOrigin::All),
                    Some(other) => {
                        eprintln!("Invalid --origin '{other}' (expected 'user' or 'all')");
                        std::process::exit(2);
                    }
                    None => None,
                };
                let raw = op.as_deref().unwrap_or("eval");
                let Ok(op) = ReplOp::from_str(raw, false) else {
                    eprintln!("Unknown --op '{raw}'");
                    std::process::exit(2);
                };
                let request = match op {
                    ReplOp::Eval => ReplRequest::Eval {
                        code: code.unwrap_or_default(),
                        inputs: BTreeMap::new(),
                        tool_summary: None,
                    },
                    ReplOp::Inspect => ReplRequest::Inspect {
                        name,
                        origin: parsed_origin,
                        offset: None,
                        limit: None,
                    },
                    ReplOp::Search => ReplRequest::Search {
                        query,
                        origin: parsed_origin,
                        offset: None,
                        limit: None,
                    },
                    ReplOp::Describe => ReplRequest::Describe {
                        name: name.unwrap_or_default(),
                    },
                    ReplOp::History => ReplRequest::History {
                        id: None,
                        offset: None,
                        limit: None,
                    },
                    ReplOp::Reset => ReplRequest::Reset,
                    ReplOp::Close => ReplRequest::Close,
                };
                match send_repl(connection, key, request, attached.as_deref()).await {
                    Ok(DaemonResponse::Repl(reply)) => {
                        println!("{}", reply.text);
                        if reply.is_error {
                            std::process::exit(1);
                        }
                        Ok(())
                    }
                    Ok(DaemonResponse::Error { message }) => Err(message),
                    Ok(_) => Err("Unexpected daemon response.".into()),
                    Err(e) => Err(e),
                }
            }
        }
    }
}

fn resolve_attached_session<'a>(
    workspaces: &'a [WorkspaceSummary],
    cwd: &Path,
    session: Option<&str>,
    workspace_id: Option<&str>,
    language: Option<&str>,
) -> Result<&'a WorkspaceSummary, String> {
    const UTF8_ERROR: &str = "The attach directory must be valid UTF-8.";
    let cwd = cwd.to_str().ok_or(UTF8_ERROR)?;
    let target = std::fs::canonicalize(cwd)
        .map_err(|e| format!("Cannot resolve attach directory {cwd}: {e}"))?;
    target.to_str().ok_or(UTF8_ERROR)?;
    if !target.is_dir() {
        return Err(format!("Not a directory: {cwd}"));
    }

    // Select the literal ID before applying any session or ancestor filter.
    // A duplicate ID is ambiguous even if only one row would otherwise fit.
    let workspaces = if let Some(id) = workspace_id {
        let mut selected = workspaces.iter().filter(|ws| ws.workspace_id == id);
        let ws = selected.next().ok_or("Workspace ID is no longer listed")?;
        if id.trim().is_empty() || selected.next().is_some() {
            return Err("Expected one exact workspace ID".into());
        }
        std::slice::from_ref(ws)
    } else {
        workspaces
    };
    // Compare physical ancestors but keep the exact daemon key for dispatch.
    // A relative daemon cwd has no known base in this client.
    let mut candidates: Vec<_> = workspaces
        .iter()
        .filter(|ws| {
            ws.active
                && session.is_none_or(|sid| ws.session_id == sid)
                && (workspace_id.is_some() || language.is_none_or(|lang| ws.language == lang))
        })
        .filter_map(|ws| {
            let root = Path::new(&ws.cwd);
            if !root.is_absolute() {
                return None;
            }
            let root = root.canonicalize().ok()?;
            if !root.is_dir() || !target.starts_with(&root) {
                return None;
            }
            let rank = (
                root.components().count(),
                ws.session_id.starts_with("codex-"),
            );
            Some((rank, ws))
        })
        .collect();
    // Most specific root first, with Codex preferred among co-located clients.
    candidates.sort_unstable_by_key(|(rank, _)| *rank);
    let (rank, best) = candidates.pop().ok_or_else(|| {
        format!("No matching active workspace for {cwd}. Check `cant workspaces`.")
    })?;
    if candidates.last().is_some_and(|(other, _)| *other == rank) {
        return Err(format!(
            "Multiple active workspaces for {cwd}. Check `cant workspaces` and specify --session."
        ));
    }
    Ok(best)
}

// An explicit assertion can match an already running daemon despite config
// drift. Keep the no-spawn restriction through lookup and every piped line.
#[derive(Clone, Copy)]
enum Connection<'a> {
    Auto(&'a Path, GuestId),
    RunningOnly(&'a Path),
}

impl<'a> Connection<'a> {
    fn for_guests(
        socket: &'a Path,
        configured: GuestId,
        selected: GuestId,
        mixed_guests: bool,
    ) -> Self {
        if configured == selected || mixed_guests {
            Self::Auto(socket, configured)
        } else {
            Self::RunningOnly(socket)
        }
    }

    fn path(self) -> &'a Path {
        match self {
            Self::Auto(path, _) | Self::RunningOnly(path) => path,
        }
    }

    async fn resolve_repl(self, pin: GuestPin) -> Result<(GuestId, GuestId), String> {
        match self {
            Self::Auto(path, guest) => pin.resolve_repl(path, Some(guest)).await,
            Self::RunningOnly(path) => pin.resolve_repl(path, None).await,
        }
    }

    async fn request(
        self,
        request: &DaemonRequest,
        pinned: bool,
    ) -> Result<DaemonResponse, String> {
        match self {
            Self::Auto(path, guest) if !pinned => send_guest_request(path, guest, request).await,
            _ => send_daemon_request_if_running(self.path(), request)
                .await?
                .ok_or_else(|| "Cant daemon is no longer running".into()),
        }
    }
}

async fn lookup_attached_session(
    response: DaemonResponse,
    cwd: Option<PathBuf>,
    session: Option<String>,
    workspace_id: Option<String>,
    language: Option<String>,
) -> Result<WorkspaceSummary, String> {
    match response {
        DaemonResponse::Workspaces { workspaces } => tokio::task::spawn_blocking(move || {
            let cwd = cwd.as_deref().unwrap_or(Path::new("."));
            resolve_attached_session(
                &workspaces,
                cwd,
                session.as_deref(),
                workspace_id.as_deref(),
                language.as_deref(),
            )
            .cloned()
        })
        .await
        .map_err(|e| format!("Workspace lookup failed: {e}"))?,
        DaemonResponse::Error { message } => Err(message),
        _ => Err("Unexpected daemon response.".into()),
    }
}

async fn send_repl(
    connection: Connection<'_>,
    key: WorkspaceKey,
    request: ReplRequest,
    attached: Option<&str>,
) -> Result<DaemonResponse, String> {
    let pinned = attached.is_some()
        || !matches!(connection, Connection::Auto(_, GuestId::Monty))
        || key.language != GuestId::Monty.as_str();
    let request = repl_request(key, request, attached);
    connection.request(&request, pinned).await
}

fn repl_request(key: WorkspaceKey, request: ReplRequest, attached: Option<&str>) -> DaemonRequest {
    match attached {
        Some(id) => DaemonRequest::ReplAttached {
            key,
            request,
            workspace_id: id.into(),
        },
        None => DaemonRequest::Repl { key, request },
    }
}

fn interactive_request(line: &str) -> Result<ReplRequest, &'static str> {
    let (word, arg) = line
        .split_once(' ')
        .map_or((line, None), |(word, arg)| (word, Some(arg.trim())));
    Ok(match (word, arg) {
        (":reset", None) => ReplRequest::Reset,
        (":vars" | ":inspect", name) => ReplRequest::Inspect {
            name: name.map(str::to_owned),
            origin: name.is_none().then_some(ReplOrigin::User),
            offset: None,
            limit: None,
        },
        (":history", id) => ReplRequest::History {
            id: id
                .map(|raw| {
                    raw.parse::<u64>()
                        .ok()
                        .filter(|id| *id > 0)
                        .ok_or("Expected a positive submission ID.")
                })
                .transpose()?,
            offset: None,
            limit: None,
        },
        _ => ReplRequest::Eval {
            code: line.into(),
            inputs: BTreeMap::new(),
            tool_summary: None,
        },
    })
}

async fn run_interactive_repl(
    connection: Connection<'_>,
    active: GuestId,
    jobs: bool,
    key: WorkspaceKey,
    attached: Option<&str>,
    input: impl BufRead,
) -> Result<(), String> {
    println!(
        "cant interactive REPL (session={}, lang={}, cwd={})",
        key.session_id, key.language, key.cwd
    );
    let jobs_hint = if jobs { ":jobs, " } else { "" };
    println!("Enter one line of source at a time; :vars [name], :history [id], {jobs_hint}:reset, :help, :quit");
    let mut lines = input.lines();
    loop {
        print!("cant> ");
        let _ = io::stdout().flush();
        let Some(Ok(line)) = lines.next() else {
            break;
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed == ":quit" || trimmed == ":q" {
            break;
        }
        if trimmed == ":help" {
            println!(":vars [name]    Inspect user bindings or one binding");
            println!(":history [id]   List recent submissions or show source");
            if jobs {
                println!(":jobs           List background/delegate jobs for this session");
            }
            println!(
                ":reset          Discard bindings, results, captured output, history and pins"
            );
            println!(":quit           Exit REPL (workspace stays alive)\n");
            continue;
        }
        if trimmed == ":jobs" {
            if !jobs {
                eprintln!(":jobs is unavailable under {}.", active.name());
                continue;
            }
            match interactive_jobs(connection.path(), active, &key.session_id).await {
                Ok(DaemonResponse::Jobs { jobs }) if jobs.is_empty() => println!("No jobs.\n"),
                Ok(DaemonResponse::Jobs { jobs }) => {
                    for j in jobs {
                        println!(
                            "{:<18} {:<9} {:<10} {:>6}ms  {} — {}",
                            j.id, j.kind, j.status, j.elapsed_ms, j.name, j.summary
                        );
                    }
                    println!();
                }
                Ok(DaemonResponse::Error { message }) => eprintln!("Error: {message}\n"),
                Ok(_) => eprintln!("Unexpected response\n"),
                Err(e) => eprintln!("Daemon error: {e}\n"),
            }
            continue;
        }

        let req = match interactive_request(trimmed) {
            Ok(request) => request,
            Err(message) => {
                eprintln!("{message}\n");
                continue;
            }
        };

        match send_repl(connection, key.clone(), req, attached).await {
            Ok(DaemonResponse::Repl(reply)) => println!("{}\n", reply.text),
            Ok(DaemonResponse::Error { message }) => eprintln!("Error: {message}\n"),
            Ok(_) => eprintln!("Unexpected response\n"),
            Err(e) => eprintln!("Daemon error: {e}\n"),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cant_protocol::daemon::WorkspaceSummary;

    #[test]
    fn interactive_inspection_aliases_and_history_keep_their_defaults() {
        for op in [":vars", ":inspect"] {
            assert!(matches!(
                interactive_request(op),
                Ok(ReplRequest::Inspect {
                    name: None,
                    origin: Some(ReplOrigin::User),
                    ..
                })
            ));
            assert!(matches!(
                interactive_request(&format!("{op}  demo")),
                Ok(ReplRequest::Inspect { name: Some(name), origin: None, .. }) if name == "demo"
            ));
        }
        assert!(matches!(
            interactive_request(":history 3"),
            Ok(ReplRequest::History { id: Some(3), .. })
        ));
        assert!(interactive_request(":history 0").is_err());
        assert!(matches!(
            interactive_request(":reset demo"),
            Ok(ReplRequest::Eval { .. })
        ));
    }

    fn ws(session_id: &str, cwd: &Path, active: bool) -> WorkspaceSummary {
        WorkspaceSummary {
            session_id: session_id.into(),
            cwd: cwd.to_str().unwrap().into(),
            language: "janet".into(),
            workspace_id: "ws-1".into(),
            generation: 1,
            active,
            usage: None,
            durability: None,
            approx_bytes: None,
        }
    }

    #[test]
    fn attach_resolves_dot_but_not_relative_daemon_roots() {
        let dot = Path::new(".");
        let rows = [
            ws("codex-relative", dot, true),
            ws("pi-current", &std::env::current_dir().unwrap(), true),
        ];
        assert_eq!(
            resolve_attached_session(&rows, dot, None, None, None)
                .unwrap()
                .session_id,
            "pi-current"
        );
        assert!(resolve_attached_session(&rows[..1], dot, None, None, None).is_err());
    }

    #[test]
    fn attach_requires_an_unambiguous_active_physical_ancestor() {
        use std::fs;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::symlink;

        let dir = std::env::temp_dir().join(format!("cant-attach-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let dir = dir.canonicalize().unwrap();
        let a = dir.join("a");
        let b = dir.join("b");
        let src = b.join("src");
        fs::create_dir(&a).unwrap();
        fs::create_dir_all(&src).unwrap();
        let alias = a.join("link");
        symlink(&b, &alias).unwrap();
        let mut rows = vec![
            ws("codex-parent", &dir, true),
            ws("codex-a", &a, true),
            ws("pi-b", &b, true),
            ws("codex-old", &b, false),
        ];
        let pick = |rows: &[WorkspaceSummary], path: &Path, sid| {
            resolve_attached_session(rows, path, sid, None, None).map(|ws| ws.session_id.clone())
        };
        for path in [a.join("../b"), alias.join("src"), src.clone()] {
            assert_eq!(pick(&rows, &path, None).unwrap(), "pi-b");
        }
        assert_eq!(
            pick(&rows, &alias.join(".."), None).unwrap(),
            "codex-parent"
        );
        assert!(pick(&rows[1..2], &src, None).is_err());
        rows.push(ws("codex-live", &alias, true));
        let selected = resolve_attached_session(&rows, &src, None, None, None).unwrap();
        assert_eq!(selected.session_id, "codex-live");
        assert_eq!(Path::new(&selected.cwd), alias);
        rows.push(ws("codex-other", &a.join("../b"), true));
        for _ in 0..2 {
            assert!(pick(&rows, &src, None).unwrap_err().contains("--session"));
            assert_eq!(pick(&rows, &src, Some("codex-live")).unwrap(), "codex-live");
            assert!(pick(&rows, &src, Some("codex-old")).is_err());
            rows.reverse();
        }
        let file = a.join("file");
        fs::write(&file, b"").unwrap();
        let bytes = a.join(std::ffi::OsStr::from_bytes(b"\xff"));
        for invalid in [a.join("missing"), file] {
            assert!(pick(&rows, &invalid, None).is_err());
        }
        assert!(pick(&rows, &bytes, None).unwrap_err().contains("UTF-8"));
        // Not all filesystems permit non-UTF-8 directory names.
        if fs::create_dir(&bytes).is_ok() {
            let lossy = a.join("lossy");
            symlink(&bytes, &lossy).unwrap();
            assert!(pick(&rows, &lossy, None).unwrap_err().contains("UTF-8"));
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn exact_attach_never_falls_back_to_a_nearer_or_replacement_session() {
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().canonicalize().unwrap();
        let child = parent.join("child");
        std::fs::create_dir(&child).unwrap();
        let mut rows = [
            ws("pi-active", &parent, true),
            ws("codex-near", &child, true),
        ];
        let pick = |rows: &[WorkspaceSummary], session, id| {
            resolve_attached_session(rows, &child, session, Some(id), None).cloned()
        };
        assert!(pick(&rows, Some("pi-active"), "ws-1").is_err());
        rows[1].workspace_id = "ws-2".into();
        assert_eq!(pick(&rows, None, "ws-1").unwrap().session_id, "pi-active");
        assert!(pick(&rows, Some("codex-near"), "ws-1").is_err());
        assert!(pick(&rows, None, " ws-1").is_err());
        rows[0].active = false;
        assert!(pick(&rows, None, "ws-1").is_err());
        rows[1].session_id = "pi-active".into();
        assert!(pick(&rows[1..], Some("pi-active"), "ws-1").is_err());
    }

    #[test]
    fn repl_connection_only_crosses_guests_on_a_running_socket() {
        let socket = Path::new("fixture.sock");
        for guest in GuestId::ALL {
            assert!(matches!(
                Connection::for_guests(socket, guest, guest, false),
                Connection::Auto(_, g) if g == guest
            ));
        }
        for (configured, selected) in [
            (GuestId::Monty, GuestId::Janet),
            (GuestId::Janet, GuestId::Monty),
            (GuestId::PsychoScript, GuestId::Janet),
            (GuestId::Monty, GuestId::PsychoScript),
        ] {
            assert!(matches!(
                Connection::for_guests(socket, configured, selected, false),
                Connection::RunningOnly(_)
            ));
        }
        // In mixed-guest mode, selecting a secondary guest auto-starts the configured primary daemon.
        for selected in [GuestId::Monty, GuestId::PsychoScript] {
            assert!(matches!(
                Connection::for_guests(socket, GuestId::Janet, selected, true),
                Connection::Auto(_, GuestId::Janet)
            ));
        }
    }

    async fn read_mock_http_rpc(stream: &mut tokio::net::UnixStream) -> DaemonRequest {
        use tokio::io::AsyncReadExt;
        let mut head = Vec::new();
        let mut b = [0u8; 1];
        loop {
            let n = stream.read(&mut b).await.unwrap();
            assert_ne!(n, 0, "unexpected EOF reading mock HTTP headers");
            head.push(b[0]);
            if head.ends_with(b"\r\n\r\n") {
                break;
            }
        }
        let len: usize = String::from_utf8_lossy(&head)
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.trim()
                    .eq_ignore_ascii_case("content-length")
                    .then(|| v.trim().parse().ok())
                    .flatten()
            })
            .expect("missing Content-Length");
        let mut body = vec![0u8; len];
        stream.read_exact(&mut body).await.unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    async fn write_mock_http_resp(stream: &mut tokio::net::UnixStream, resp: &DaemonResponse) {
        use tokio::io::AsyncWriteExt;
        let body = serde_json::to_vec(resp).unwrap();
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(&body).await.unwrap();
        stream.flush().await.unwrap();
    }

    #[tokio::test]
    async fn repl_connection_keeps_running_only_after_discovery() {
        use tokio::io::AsyncReadExt;
        let temp = tempfile::tempdir().unwrap();
        let socket = temp.path().join("fixture.sock");
        let connection = Connection::for_guests(&socket, GuestId::Janet, GuestId::Monty, false);
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let fixture = async {
            for guest in ["monty", "janet"] {
                let mut io = listener.accept().await.unwrap().0;
                assert!(matches!(
                    read_mock_http_rpc(&mut io).await,
                    DaemonRequest::Ping
                ));
                let pong = DaemonResponse::Pong {
                    version: "demo".into(),
                    pid: 1,
                    languages: vec![guest.into()],
                    drivers: vec![],
                    supervised: false,
                };
                write_mock_http_resp(&mut io, &pong).await;
                let mut trailing = [0u8; 16];
                assert_eq!(
                    io.read(&mut trailing).await.unwrap(),
                    0,
                    "unexpected second request"
                );
            }
        };
        let key = WorkspaceKey {
            session_id: "demo".into(),
            cwd: "/workspace/demo".into(),
            language: "monty".into(),
            disabled_namespaces: vec![],
            worker_driver: "agy".into(),
            env: BTreeMap::new(),
        };
        let piped = async {
            let (primary, active) = connection
                .resolve_repl(GuestPin::new(Some(GuestId::Monty)))
                .await
                .unwrap();
            assert_eq!((primary, active), (GuestId::Monty, GuestId::Monty));
            run_interactive_repl(
                connection,
                active,
                active == GuestId::Monty && primary == GuestId::Monty,
                key.clone(),
                None,
                &b":jobs\n:quit\n"[..],
            )
            .await
            .unwrap();
        };
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(fixture, piped)
        })
        .await
        .unwrap();
        drop(listener);
        let gone = "Cant daemon is no longer running";
        assert_eq!(
            connection
                .request(&DaemonRequest::ListWorkspaces, false)
                .await
                .unwrap_err(),
            gone
        );
        assert_eq!(
            send_repl(connection, key, ReplRequest::Reset, None)
                .await
                .unwrap_err(),
            gone
        );
    }

    #[tokio::test]
    async fn stale_attach_does_not_retry_or_relist() {
        let temp = tempfile::tempdir().unwrap();
        let socket = temp.path().join("fixture.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let key = WorkspaceKey {
            session_id: "pi-active".into(),
            cwd: "/workspace/demo".into(),
            language: "janet".into(),
            disabled_namespaces: vec![],
            worker_driver: "agy".into(),
            env: BTreeMap::new(),
        };
        let fixture = async {
            let (mut stream, _) = listener.accept().await.unwrap();
            assert!(matches!(read_mock_http_rpc(&mut stream).await,
                DaemonRequest::ReplAttached { key, workspace_id, request: ReplRequest::Reset }
                    if workspace_id == "ws-original" && key.session_id == "pi-active" && key.cwd == "/workspace/demo" && key.language == "janet"));
            let reply = DaemonResponse::Error {
                message: "stale".into(),
            };
            write_mock_http_resp(&mut stream, &reply).await;
        };
        let request = send_repl(
            Connection::Auto(&socket, GuestId::Janet),
            key,
            ReplRequest::Reset,
            Some("ws-original"),
        );
        let ((), reply) = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(fixture, request)
        })
        .await
        .unwrap();
        assert!(matches!(reply, Ok(DaemonResponse::Error { message }) if message == "stale"));
    }

    fn daemon_args(flags: &[&str]) -> Result<DaemonArgs, clap::Error> {
        let cli = Cli::try_parse_from(["cant", "daemon"].into_iter().chain(flags.iter().copied()))?;
        let Commands::Daemon(args) = cli.command else {
            unreachable!()
        };
        Ok(args)
    }

    #[test]
    fn legacy_adoption_is_explicit_and_session_scope_is_exact() {
        let guest = "--adopt-legacy-guest";
        let session = "--adopt-legacy-session";
        assert!(daemon_args(&[]).unwrap().adopt_legacy_guest.is_none());
        let bulk = daemon_args(&[guest, "janet"]).unwrap();
        assert_eq!(bulk.adopt_legacy_guest, Some(GuestId::Janet));
        assert!(bulk.adopt_legacy_session.is_none());
        let one = daemon_args(&[guest, "monty", session, "sess_demo"]).unwrap();
        assert_eq!(one.adopt_legacy_guest, Some(GuestId::Monty));
        assert_eq!(one.adopt_legacy_session.unwrap(), ["sess_demo"]);
        let two =
            daemon_args(&[guest, "janet", session, "sess_demo", session, "sess_next"]).unwrap();
        assert_eq!(
            two.adopt_legacy_session.unwrap(),
            ["sess_demo", "sess_next"]
        );
        assert!(daemon_args(&[guest, "janet", session]).is_err());

        assert!(daemon_args(&[session, "sess_demo"]).is_err());
        for id in ["", " ", " sess_demo", "sess_demo "] {
            assert!(daemon_args(&[guest, "janet", session, id]).is_err());
        }
        for unsupported in ["psychoscript", "python", "Janet"] {
            assert!(daemon_args(&[guest, unsupported]).is_err());
        }
    }

    #[test]
    fn legacy_adoption_requires_matching_config_and_persistent_storage() {
        let args = daemon_args(&["--adopt-legacy-guest", "monty"]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::File::create(dir.path().join("cant.db")).unwrap();
        let validate = |cfg: &CantConfig| args.validate(cfg, Some(dir.path().as_os_str()), None);
        let mut cfg = CantConfig::default();
        assert!(validate(&cfg).is_err());
        cfg.language = GuestId::PsychoScript;
        assert!(validate(&cfg).is_err());
        cfg.language = GuestId::Monty;
        validate(&cfg).unwrap();
        cfg.persistence.enabled = false;
        assert!(validate(&cfg).is_err());
        daemon_args(&[])
            .unwrap()
            .validate(&cfg, None, None)
            .unwrap();
        cfg.persistence.enabled = true;
        cfg.parse_errors
            .insert(cant_host::config::ConfigSection::Persistence);
        assert!(validate(&cfg).is_err());
    }

    #[test]
    fn legacy_adoption_never_falls_back_to_default_paths() {
        use std::os::unix::ffi::OsStrExt;
        let args = daemon_args(&["--adopt-legacy-guest", "janet"]).unwrap();
        let cfg = CantConfig::default();
        let dir = tempfile::tempdir().unwrap();
        let data = Some(dir.path().as_os_str());
        assert!(args.validate(&cfg, data, None).is_err());
        std::fs::File::create(dir.path().join("cant.db")).unwrap();
        assert!(args.validate(&cfg, None, None).is_err());
        for bad in [OsStr::new(""), OsStr::new(" "), OsStr::from_bytes(b"/\xff")] {
            assert!(args.validate(&cfg, Some(bad), None).is_err());
            assert!(args.validate(&cfg, data, Some(bad)).is_err());
        }
        assert!(args
            .validate(&cfg, Some(OsStr::new("relative")), None)
            .is_err());
        let path = dir.path().join("config.json");
        let config = Some(path.as_os_str());
        assert!(args.validate(&cfg, data, config).is_err());
        std::fs::write(&path, "{}").unwrap();
        args.validate(&cfg, data, config).unwrap();
    }

    #[tokio::test]
    async fn language_flags_assert_a_guest_except_for_offline_render() {
        for command in ["mcp", "repl"] {
            let parse = |language| Cli::try_parse_from(["cant", command, "--language", language]);
            for guest in GuestId::ALL {
                assert!(parse(guest.as_str()).is_ok());
            }
            assert!(parse("native").is_err());
            assert!(parse("steel").is_err());
            assert!(parse("python").is_err());
            assert!(matches!(
                Cli::try_parse_from(["cant", command]).unwrap().command,
                Commands::Mcp { language: None, .. } | Commands::Repl { language: None, .. }
            ));
        }
        assert!(Cli::try_parse_from(["cant", "mcp", "--session", "demo"]).is_ok());
        // The session/driver conflict now depends on the mode, not just the flags.
        for args in [
            ["--session", "demo", "--driver", "agy"],
            ["--mode", "native", "--language", "lua"],
        ] {
            let cli = Cli::try_parse_from(["cant", "mcp"].into_iter().chain(args)).unwrap();
            assert!(run(cli).await.unwrap_err().contains("cannot be combined"));
        }
        assert!(
            Cli::try_parse_from(["cant", "mcp", "--session", "demo", "--background-tool"]).is_err()
        );
        assert!(Cli::try_parse_from([
            "cant",
            "repl",
            "--language",
            "monty",
            "--stateless",
            "1 + 1"
        ])
        .is_ok());
        assert!(Cli::try_parse_from([
            "cant",
            "repl",
            "--language",
            "monty",
            "--stateless",
            "--session",
            "demo",
            "1 + 1"
        ])
        .is_err());
        assert!(Cli::try_parse_from(["cant", "repl", "--workspace-id", "demo"]).is_err());
        assert!(Cli::try_parse_from(["cant", "skills", "render", "--language", "mock"]).is_ok());
        assert!(matches!(
            Cli::try_parse_from(["cant", "sdk", "stubs"])
                .unwrap()
                .command,
            Commands::Sdk(SdkCommand::Stubs)
        ));
        assert!(matches!(
            Cli::try_parse_from(["cant", "protocol", "schema"])
                .unwrap()
                .command,
            Commands::Protocol(ProtocolCommand::Schema { compact: false })
        ));
        assert!(matches!(
            Cli::try_parse_from(["cant", "protocol", "schema", "--compact"])
                .unwrap()
                .command,
            Commands::Protocol(ProtocolCommand::Schema { compact: true })
        ));
    }

    #[tokio::test]
    async fn repl_connection_resolves_secondary_guest_on_mixed_daemon() {
        use cant_protocol::daemon::{Backend, BackendSettings};

        let temp = tempfile::tempdir().unwrap();
        let socket = temp.path().join("mixed.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let fixture = async {
            // 1. Mixed daemon accepts monty via GetBackendSettings.
            let mut io = listener.accept().await.unwrap().0;
            assert!(matches!(
                read_mock_http_rpc(&mut io).await,
                DaemonRequest::Ping
            ));
            write_mock_http_resp(
                &mut io,
                &DaemonResponse::Pong {
                    version: "demo".into(),
                    pid: 1,
                    languages: vec!["janet".into()],
                    drivers: vec![],
                    supervised: false,
                },
            )
            .await;
            let mut io = listener.accept().await.unwrap().0;
            assert!(matches!(
                read_mock_http_rpc(&mut io).await,
                DaemonRequest::BackendSettings { channel_id: None }
            ));
            write_mock_http_resp(
                &mut io,
                &DaemonResponse::BackendSettings {
                    settings: BackendSettings {
                        channel_id: None,
                        revision: "rev-1".into(),
                        available: vec![Backend::Janet, Backend::PsychoScript, Backend::Monty],
                        default: Backend::Janet,
                        channel_override: None,
                        route: None,
                        pins: vec![],
                    },
                },
            )
            .await;

            // 2. Single-guest daemon rejects monty cleanly.
            let mut io = listener.accept().await.unwrap().0;
            assert!(matches!(
                read_mock_http_rpc(&mut io).await,
                DaemonRequest::Ping
            ));
            write_mock_http_resp(
                &mut io,
                &DaemonResponse::Pong {
                    version: "demo".into(),
                    pid: 1,
                    languages: vec!["janet".into()],
                    drivers: vec![],
                    supervised: false,
                },
            )
            .await;
            let mut io = listener.accept().await.unwrap().0;
            assert!(matches!(
                read_mock_http_rpc(&mut io).await,
                DaemonRequest::BackendSettings { channel_id: None }
            ));
            write_mock_http_resp(
                &mut io,
                &DaemonResponse::Error {
                    message: "Backend settings require a mixed host.".into(),
                },
            )
            .await;
        };
        let client = async {
            let conn = Connection::for_guests(&socket, GuestId::Janet, GuestId::Monty, false);
            let (primary, active) = conn
                .resolve_repl(GuestPin::new(Some(GuestId::Monty)))
                .await
                .unwrap();
            assert_eq!((primary, active), (GuestId::Janet, GuestId::Monty));
            let err = conn
                .resolve_repl(GuestPin::new(Some(GuestId::Monty)))
                .await
                .unwrap_err();
            assert!(err.contains("janet") && err.contains("monty"), "{err}");
        };
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(fixture, client)
        })
        .await
        .unwrap();
    }

    #[test]
    fn sub_llm_marker_blocks_non_hook_entry_points() {
        let marker = Some(std::ffi::OsStr::new("1"));
        assert!(check_sub_llm_entry(&Commands::Ping, marker).is_err());
        assert!(check_sub_llm_entry(
            &Commands::Mcp {
                mode: None,
                session: None,
                disable: Vec::new(),
                driver: None,
                language: None,
                background_tool: false,
            },
            marker,
        )
        .is_err());
        assert!(check_sub_llm_entry(
            &Commands::Hook {
                kind: HookCommand::SessionStart {
                    host: hook::HookHost::Auto,
                },
            },
            marker,
        )
        .is_ok());
        assert!(check_sub_llm_entry(
            &Commands::Hook {
                kind: HookCommand::PreInvocation {
                    host: hook::HookHost::Auto,
                },
            },
            marker,
        )
        .is_ok());
        assert!(check_sub_llm_entry(&Commands::Ping, None).is_ok());
        assert!(check_sub_llm_entry(&Commands::Ping, Some(std::ffi::OsStr::new(""))).is_ok());
    }
}
