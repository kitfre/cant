mod hook;
mod pool_cli;

use cant_host::adapter::{AdapterHub, AdapterWorkerDriver};
use cant_host::capabilities::register_builtin_capabilities;
use cant_host::capability::CapabilityCatalog;
use cant_host::config::{CantConfig, GuestId};
use cant_host::daemon::{
    default_socket_path, restart_daemon, run_daemon_with, send_daemon_request, stop_daemon,
    StopMode,
};
use cant_host::jobs::driver::{
    agy_acp::AgyWorkerDriver, codex::CodexWorkerDriver, WorkerDriverRegistry,
};
use cant_host::jobs::JobManager;
use cant_host::language::GuestLanguage;
use cant_host::mcp::{run_mcp_stdio, GuestPin, McpOptions};
use cant_host::repl::ReplManager;
use cant_host::store::StateStore;
use cant_lang_monty::MontyLanguage;
use cant_lang_steel::SteelLanguage;
use cant_protocol::daemon::{
    forwarded_env, DaemonRequest, DaemonResponse, ReplRequest, WorkspaceKey, WorkspaceSummary,
    SUB_LLM_ENV,
};
use cant_protocol::runner::ReplOrigin;
use clap::{Args, Parser, Subcommand, ValueEnum};
use std::collections::BTreeMap;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Parser)]
#[command(
    name = "cant",
    version,
    about = "Local Steel or Monty REPL host, jobs daemon & MCP server"
)]
struct Cli {
    /// Override daemon Unix socket path (defaults to $CANT_SOCKET or OS runtime dir)
    #[arg(long, global = true)]
    socket: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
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
    /// Work with skill documents offline
    #[command(subcommand)]
    Skills(SkillCommand),
    /// Start Cant on a Unix socket using config.json language (steel by default, or monty)
    Daemon,
    /// Run the stdio MCP server bridge (auto-starts daemon if needed)
    Mcp {
        /// Disable capability namespaces or paths (repeatable, e.g. --disable web)
        #[arg(long = "disable")]
        disable: Vec<String>,
        /// Worker driver for agents/* (default: agy)
        #[arg(long)]
        driver: Option<String>,
        /// Require this daemon language; to switch, edit config.json and restart Cant
        #[arg(long, value_name = "steel|monty")]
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
        #[arg(long, default_value = "cli")]
        session: String,
        /// Attach to the active Codex/agent workspace for the current directory
        #[arg(long)]
        attach: bool,
        /// Working directory for file/process capabilities (default: current dir)
        #[arg(long)]
        cwd: Option<PathBuf>,
        /// Require this daemon language; to switch, edit config.json and restart Cant
        #[arg(long, value_name = "steel|monty")]
        language: Option<GuestId>,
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
    /// List or read agent communication channels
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
enum ChannelsCommand {
    /// List channels (default)
    List {
        /// Include closed channels
        #[arg(long)]
        all: bool,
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

fn build_manager(cfg: &CantConfig) -> Result<Arc<ReplManager>, String> {
    let language: Arc<dyn GuestLanguage> = match cfg.validated_language()? {
        GuestId::Steel => Arc::new(SteelLanguage),
        GuestId::Monty => Arc::new(MontyLanguage),
    };
    let adapters = Arc::new(AdapterHub::new());
    let mut drivers = WorkerDriverRegistry::new();
    drivers.register(Arc::new(AgyWorkerDriver::new(cfg.worker_model.clone())));
    drivers.register(Arc::new(CodexWorkerDriver::new(cfg.worker_model.clone())));
    drivers.register(Arc::new(AdapterWorkerDriver::new(
        "pi",
        Arc::clone(&adapters),
    )));
    let jobs = Arc::new(JobManager::new(Arc::new(drivers)));

    let catalog = Arc::new(CapabilityCatalog::new());
    register_builtin_capabilities(&catalog);

    let (st, notice) = StateStore::open(&cfg.persistence)
        .map_err(|e| format!("failed opening state store: {e}"))?;
    if let Some(msg) = notice {
        eprintln!("[cantd] {msg}");
    }
    let store = Arc::new(st);
    Ok(Arc::new(
        ReplManager::with_store(language, catalog, adapters, jobs, store)
            .with_pool_config(cfg.clone()),
    ))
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
async fn main() {
    let cli = Cli::parse();
    if let Err(e) = check_sub_llm_entry(&cli.command, std::env::var_os(SUB_LLM_ENV).as_deref()) {
        eprintln!("Error: {e}");
        std::process::exit(1);
    }
    if let Err(e) = run(cli).await {
        eprintln!("cant error: {e}");
        std::process::exit(1);
    }
}

async fn run(cli: Cli) -> Result<(), String> {
    let cfg = std::cell::LazyCell::new(CantConfig::load);
    let socket = cli.socket.unwrap_or_else(default_socket_path);

    match cli.command {
        Commands::Skills(SkillCommand::Render { language }) => render_skill(&language),
        Commands::Daemon => run_daemon_with(&socket, || build_manager(&cfg)).await,
        Commands::Mcp {
            disable,
            driver,
            language,
            background_tool,
        } => {
            cfg.validated_language()?;
            let options = McpOptions {
                guest: GuestPin::new(language),
                disabled_namespaces: merge_disabled(&cfg, disable),
                worker_driver: driver
                    .or_else(|| cfg.worker_driver.clone())
                    .unwrap_or_else(|| "agy".into()),
                enable_background_tool: background_tool,
            };
            run_mcp_stdio(&socket, options).await
        }
        Commands::Hook { kind } => match kind {
            HookCommand::PreTool { strict, host } => {
                let effective_strict = hook::resolve_strict(strict, cfg.strict);
                hook::run_pre_tool(effective_strict, host)
            }
            HookCommand::PreInvocation { host } => hook::run_pre_invocation(&socket, host).await,
            HookCommand::PostTool { host } => hook::run_post_tool(&socket, host).await,
            HookCommand::Stop { host } => hook::run_stop(&socket, host).await,
        },
        Commands::Ping => match send_daemon_request(&socket, &DaemonRequest::Ping).await {
            Ok(resp) => {
                println!("{}", serde_json::to_string_pretty(&resp).unwrap());
                Ok(())
            }
            Err(e) => Err(e),
        },
        Commands::Status { json } => {
            match send_daemon_request(&socket, &DaemonRequest::Status).await {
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
            match send_daemon_request(&socket, &DaemonRequest::ListPeers { include_stale: all })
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
        Commands::Channels { session, action } => {
            match action.unwrap_or(ChannelsCommand::List { all: false }) {
                ChannelsCommand::List { all } => {
                    match send_daemon_request(
                        &socket,
                        &DaemonRequest::ListChannels {
                            session_id: session,
                            include_closed: all,
                        },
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
                ChannelsCommand::Read { channel, limit } => {
                    match send_daemon_request(
                        &socket,
                        &DaemonRequest::ChannelRead {
                            channel,
                            session_id: session,
                            limit,
                        },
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
            match send_daemon_request(
                &socket,
                &DaemonRequest::ChannelSend {
                    reply_capabilities: vec![],
                    target,
                    body: message,
                    session_id: Some(session),
                    handle: Some(handle),
                    cwd,
                },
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
            let action = action.unwrap_or(pool_cli::PoolCommand::Status(status));
            pool_cli::run(&socket, cfg.clone(), action).await
        }
        Commands::Storage { action } => match action.unwrap_or(StorageCommand::Status) {
            StorageCommand::Status => {
                match send_daemon_request(&socket, &DaemonRequest::StorageStatus).await {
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
                            "disk usage:  {} / {} (db {}, blobs {}, driver sessions {})",
                            mb(status.total_bytes),
                            mb(status.max_total_bytes),
                            mb(status.db_bytes),
                            mb(status.blobs_bytes),
                            mb(status.driver_sessions_bytes),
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
                        Ok(())
                    }
                    Ok(DaemonResponse::Error { message }) => Err(message),
                    Ok(_) => Err("Unexpected daemon response.".into()),
                    Err(e) => Err(e),
                }
            }
            StorageCommand::Gc { dry_run } => {
                match send_daemon_request(&socket, &DaemonRequest::StorageGc { dry_run }).await {
                    Ok(DaemonResponse::StorageGc { report }) => {
                        let mode = if report.dry_run { "dry-run" } else { "applied" };
                        let freed_mb = report.freed_bytes as f64 / (1024.0 * 1024.0);
                        println!(
                                "gc ({mode}): expired_blobs={}, expired_closed_rooms={}, budget_evicted_blobs={}, budget_evicted_rooms={}, orphan_files={}, freed={freed_mb:.2} MiB",
                                report.expired_blobs,
                                report.expired_closed_rooms,
                                report.budget_evicted_blobs,
                                report.budget_evicted_rooms,
                                report.orphan_files_removed,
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
            match send_daemon_request(&socket, &DaemonRequest::ListWorkspaces).await {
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
                    let session_id = if attach && session.is_none() {
                        let cwd = std::env::current_dir()
                            .unwrap_or_else(|_| PathBuf::from("."))
                            .to_string_lossy()
                            .into_owned();
                        lookup_attached_session(&socket, &cwd)
                            .await?
                            .map(|ws| ws.session_id)
                    } else {
                        session
                    };
                    match send_daemon_request(&socket, &DaemonRequest::ListJobs { session_id })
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
                match send_daemon_request(
                    &socket,
                    &DaemonRequest::JobTail {
                        id,
                        max_bytes,
                        session_id: None,
                    },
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
                match send_daemon_request(
                    &socket,
                    &DaemonRequest::CancelJob {
                        id: id.clone(),
                        session_id: None,
                    },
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
        Commands::Shutdown(args) => stop_daemon(&socket, args.mode(StopMode::Immediate))
            .await
            .map(|()| println!("Cant daemon shut down.")),
        Commands::Restart(args) => {
            // Don't stop a working daemon if its replacement cannot select a guest.
            cfg.validated_language()?;
            restart_daemon(
                &socket,
                args.mode(StopMode::Drain(std::time::Duration::from_secs(30))),
            )
            .await
            .map(|()| println!("Cant daemon restarted."))
        }
        Commands::Repl {
            session,
            attach,
            cwd,
            language,
            disable,
            driver,
            op,
            name,
            query,
            origin,
            code,
        } => {
            let configured = cfg.validated_language()?;
            let active = GuestPin::new(language).resolve(&socket).await?;
            if configured != active {
                eprintln!(
                    "Using active daemon language {} (config: {}; restart Cant to apply).",
                    active.as_str(),
                    configured.as_str()
                );
            }
            let cwd = cwd
                .or_else(|| std::env::current_dir().ok())
                .unwrap_or_else(|| PathBuf::from("."))
                .to_string_lossy()
                .into_owned();
            let (session_id, cwd) = if attach {
                let ws = lookup_attached_session(&socket, &cwd).await?
                    .filter(|ws| Path::new(&cwd).starts_with(&ws.cwd))
                    .ok_or_else(|| format!("No workspace found for {cwd}. Run `cant workspaces` to inspect active sessions."))?;
                if ws.language != active.as_str() {
                    return Err("Workspace language differs from the active daemon; check `cant workspaces`.".into());
                }
                // Both fields form the workspace identity, even when attaching from a subdirectory.
                (ws.session_id, ws.cwd)
            } else {
                (session, cwd)
            };
            let key = WorkspaceKey {
                session_id,
                cwd,
                language: active.as_str().into(),
                disabled_namespaces: merge_disabled(&cfg, disable),
                worker_driver: driver
                    .or_else(|| cfg.worker_driver.clone())
                    .unwrap_or_else(|| "agy".into()),
                env: forwarded_env(),
            };
            if op.is_none() && code.is_none() {
                run_interactive_repl(&socket, key).await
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
                match send_daemon_request(&socket, &DaemonRequest::Repl { key, request }).await {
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
    cwd: &str,
) -> Option<&'a WorkspaceSummary> {
    let target = PathBuf::from(cwd);
    let matches_cwd =
        |ws: &WorkspaceSummary| ws.cwd == cwd || target.starts_with(PathBuf::from(&ws.cwd));

    // 1. Active Codex workspace for this cwd (or parent repo root)
    if let Some(ws) = workspaces
        .iter()
        .find(|w| w.active && w.session_id.starts_with("codex-") && matches_cwd(w))
    {
        return Some(ws);
    }
    // 2. Any active workspace matching this cwd
    if let Some(ws) = workspaces.iter().find(|w| w.active && matches_cwd(w)) {
        return Some(ws);
    }
    // 3. Any Codex workspace matching this cwd
    if let Some(ws) = workspaces
        .iter()
        .find(|w| w.session_id.starts_with("codex-") && matches_cwd(w))
    {
        return Some(ws);
    }
    // 4. Unique active Codex workspace anywhere
    let active_codex: Vec<&WorkspaceSummary> = workspaces
        .iter()
        .filter(|w| w.active && w.session_id.starts_with("codex-"))
        .collect();
    if active_codex.len() == 1 {
        return Some(active_codex[0]);
    }
    None
}

async fn lookup_attached_session(
    socket: &Path,
    cwd: &str,
) -> Result<Option<WorkspaceSummary>, String> {
    match send_daemon_request(socket, &DaemonRequest::ListWorkspaces).await? {
        DaemonResponse::Workspaces { workspaces } => {
            Ok(resolve_attached_session(&workspaces, cwd).cloned())
        }
        DaemonResponse::Error { message } => Err(message),
        _ => Err("Unexpected daemon response.".into()),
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
        },
    })
}

async fn run_interactive_repl(socket: &Path, key: WorkspaceKey) -> Result<(), String> {
    println!(
        "cant interactive REPL (session={}, lang={}, cwd={})",
        key.session_id, key.language, key.cwd
    );
    println!("Enter one line of source at a time; :vars [name], :history [id], :jobs, :reset, :help, :quit");
    let stdin = io::stdin();
    let mut lines = stdin.lock().lines();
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
            println!(":jobs           List background/delegate jobs for this session");
            println!(
                ":reset          Discard bindings, results, captured output, history and pins"
            );
            println!(":quit           Exit REPL (workspace stays alive)\n");
            continue;
        }
        if trimmed == ":jobs" {
            match send_daemon_request(
                socket,
                &DaemonRequest::ListJobs {
                    session_id: Some(key.session_id.clone()),
                },
            )
            .await
            {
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

        match send_daemon_request(
            socket,
            &DaemonRequest::Repl {
                key: key.clone(),
                request: req,
            },
        )
        .await
        {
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

    fn ws(session_id: &str, cwd: &str, active: bool) -> WorkspaceSummary {
        WorkspaceSummary {
            session_id: session_id.into(),
            cwd: cwd.into(),
            language: "steel".into(),
            workspace_id: "ws-1".into(),
            generation: 1,
            active,
            usage: None,
        }
    }

    #[test]
    fn resolve_attached_prefers_active_codex_workspace_for_cwd() {
        let workspaces = vec![
            ws("pi-abc", "/repo", true),
            ws("codex-old", "/repo", false),
            ws("codex-live", "/repo", true),
            ws("codex-other", "/other", true),
        ];
        assert_eq!(
            resolve_attached_session(&workspaces, "/repo").map(|ws| ws.session_id.as_str()),
            Some("codex-live")
        );
    }

    #[test]
    fn resolve_attached_falls_back_to_same_cwd_or_unique_active_codex() {
        let same_cwd = vec![
            ws("pi-abc", "/repo", true),
            ws("codex-other", "/other", true),
        ];
        assert_eq!(
            resolve_attached_session(&same_cwd, "/repo").map(|ws| ws.session_id.as_str()),
            Some("pi-abc")
        );

        let subdir = vec![ws("codex-live", "/repo", true)];
        let attached = resolve_attached_session(&subdir, "/repo/crates/cli").unwrap();
        assert_eq!(attached.session_id, "codex-live");
        assert_eq!(attached.cwd, "/repo");

        let ambiguous = vec![
            ws("codex-a", "/other-a", true),
            ws("codex-b", "/other-b", true),
        ];
        assert!(resolve_attached_session(&ambiguous, "/repo").is_none());
    }

    #[test]
    fn language_flags_assert_a_guest_except_for_offline_render() {
        for command in ["mcp", "repl"] {
            let parse = |language| Cli::try_parse_from(["cant", command, "--language", language]);
            assert!(parse("steel").is_ok());
            assert!(parse("monty").is_ok());
            assert!(parse("python").is_err());
            assert!(matches!(
                Cli::try_parse_from(["cant", command]).unwrap().command,
                Commands::Mcp { language: None, .. } | Commands::Repl { language: None, .. }
            ));
        }
        assert!(Cli::try_parse_from(["cant", "skills", "render", "--language", "mock"]).is_ok());
    }

    #[test]
    fn sub_llm_marker_blocks_non_hook_entry_points() {
        let marker = Some(std::ffi::OsStr::new("1"));
        assert!(check_sub_llm_entry(&Commands::Ping, marker).is_err());
        assert!(check_sub_llm_entry(
            &Commands::Mcp {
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
