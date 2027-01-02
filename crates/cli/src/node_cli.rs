//! CLI subcommands for `cant node` (Hub admin RPCs + outbound worker runtime).

use cant_host::daemon::send_daemon_request_if_running;
use cant_host::node::worker::{
    join_hub, rotate_node_key, run_worker_until_signal, WorkerRunOptions,
};
use cant_host::node::worker_config::{
    add_worker_repo_clone, default_node_state_dir, link_worker_repo,
};
use cant_protocol::daemon::{DaemonRequest, DaemonResponse, NodeId, RepoKey};
use clap::Subcommand;
use serde_json::json;
use std::path::{Path, PathBuf};

#[derive(Subcommand)]
pub(super) enum NodeCommand {
    /// Mint single-use enrollment tokens on the local Hub daemon
    Token {
        #[command(subcommand)]
        action: TokenCommand,
    },
    /// List enrolled worker nodes and their live health from the local Hub daemon
    List {
        /// Output JSON
        #[arg(long)]
        json: bool,
    },
    /// Allow (or revoke) private room scheduling for an enrolled worker node
    AllowPrivate {
        node_id: String,
        /// Revoke private-room permission instead of granting it
        #[arg(long)]
        revoke: bool,
    },
    /// Immediately revoke an enrolled worker node, dropping its WS and transfers
    Revoke { node_id: String },
    /// Enroll this machine with a Hub using a single-use `cant-join-v1:...` token
    Join {
        token: String,
        /// Human-friendly node name (defaults to hostname)
        #[arg(long)]
        name: Option<String>,
        /// Optional placement labels (repeatable, e.g. --label macos --label gpu)
        #[arg(long = "label")]
        labels: Vec<String>,
        /// Verify Hub TLS certificate against system root CAs instead of pinned SHA-256
        #[arg(long)]
        trust_system_ca: bool,
        /// Override worker node state directory (defaults to $CANT_NODE_STATE_DIR or XDG state dir)
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Manage explicitly opted-in repositories on this worker node
    Repo {
        #[command(subcommand)]
        action: RepoCommand,
    },
    /// Run the outbound PQ-TLS worker runtime until SIGINT/SIGTERM
    Run {
        /// Override worker node state directory
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Rotate this worker node's hybrid Ed25519 + ML-DSA-65 identity keys with the Hub
    RotateKey {
        /// Override worker node state directory
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
pub(super) enum TokenCommand {
    /// Create a single-use `cant-join-v1:...` enrollment token (default TTL: 900s / 15m)
    Create {
        /// Optional default node name hint
        #[arg(long)]
        name: Option<String>,
        /// Token lifetime in seconds (default: 900)
        #[arg(long, default_value_t = 900)]
        ttl: u64,
        /// Restrict node to specific RepoKeys (repeatable; omit to allow all pooled repos)
        #[arg(long = "allow-repo", value_parser = parse_repo_key)]
        allow_repos: Vec<RepoKey>,
        /// Authorize this node to run sessions in private rooms
        #[arg(long)]
        allow_private: bool,
    },
}

#[derive(Subcommand)]
pub(super) enum RepoCommand {
    /// Safely clone a repository into `<state_dir>/repos/<key>` and register it in `node.json`
    Add {
        #[arg(value_parser = parse_repo_key)]
        key: RepoKey,
        url: String,
        #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u32).range(1..=64))]
        slots: u32,
        #[arg(long)]
        base_ref: Option<String>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
    /// Register an existing local Git or `jj` clone in `node.json`
    Link {
        #[arg(value_parser = parse_repo_key)]
        key: RepoKey,
        path: PathBuf,
        #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u32).range(1..=64))]
        slots: u32,
        #[arg(long)]
        base_ref: Option<String>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
    },
}

fn parse_repo_key(raw: &str) -> Result<RepoKey, String> {
    RepoKey::parse(raw).map_err(str::to_owned)
}

impl NodeCommand {
    pub(super) fn requires_local_hub(&self) -> bool {
        matches!(
            self,
            Self::Token { .. }
                | Self::List { .. }
                | Self::AllowPrivate { .. }
                | Self::Revoke { .. }
        )
    }
}

fn resolve_state_dir(explicit: Option<PathBuf>) -> Result<PathBuf, String> {
    match explicit {
        Some(dir) => Ok(dir),
        None => default_node_state_dir(),
    }
}

fn default_node_name() -> String {
    if let Ok(raw) = std::fs::read_to_string("/etc/hostname") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && trimmed.len() <= 64 {
            return trimmed.to_owned();
        }
    }
    if let Ok(host) = std::env::var("HOSTNAME") {
        let trimmed = host.trim();
        if !trimmed.is_empty() && trimmed.len() <= 64 {
            return trimmed.to_owned();
        }
    }
    "cant-node".to_owned()
}

async fn send_hub_admin_rpc(socket: &Path, req: &DaemonRequest) -> Result<DaemonResponse, String> {
    match send_daemon_request_if_running(socket, req).await? {
        Some(resp) => Ok(resp),
        None => Err(format!(
            "Local Hub daemon is not running at '{}'. Start it with `cant daemon`.",
            socket.display()
        )),
    }
}

pub(super) async fn run(socket: &Path, action: NodeCommand) -> Result<(), String> {
    match action {
        NodeCommand::Token {
            action:
                TokenCommand::Create {
                    name,
                    ttl,
                    allow_repos,
                    allow_private,
                },
        } => {
            let resp = send_hub_admin_rpc(
                socket,
                &DaemonRequest::NodeCreateToken {
                    name,
                    ttl_secs: Some(ttl),
                    allowed_repos: allow_repos,
                    allow_private_rooms: allow_private,
                },
            )
            .await?;
            match resp {
                DaemonResponse::NodeToken { join_token, .. } => {
                    println!("{join_token}");
                    Ok(())
                }
                DaemonResponse::Error { message } => Err(message),
                other => Err(format!("Unexpected daemon response: {other:?}")),
            }
        }
        NodeCommand::List { json: as_json } => {
            let resp = send_hub_admin_rpc(socket, &DaemonRequest::ListNodes).await?;
            match resp {
                DaemonResponse::Nodes { nodes, node_listen } => {
                    if as_json {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&json!({
                                "nodeListen": node_listen,
                                "nodes": nodes,
                            }))
                            .map_err(|e| e.to_string())?
                        );
                    } else if nodes.is_empty() {
                        match node_listen {
                            Some(addr) => println!(
                                "No worker nodes enrolled (Hub nodeListen: {addr}). Mint a token with `cant node token create`."
                            ),
                            None => println!(
                                "No worker nodes enrolled. Enable `http.nodeListen` in config.json to accept remote nodes."
                            ),
                        }
                    } else {
                        for n in nodes {
                            let labels = if n.labels.is_empty() {
                                "-".to_owned()
                            } else {
                                n.labels.join(",")
                            };
                            let priv_flag = if n.allow_private_rooms {
                                "private:yes"
                            } else {
                                "private:no"
                            };
                            println!(
                                "{}\t{}\t{:?}\t{}/{}\tactive:{}\t{}\tlabels:{}",
                                n.id,
                                n.name,
                                n.status,
                                n.os,
                                n.arch,
                                n.active_sessions,
                                priv_flag,
                                labels
                            );
                        }
                    }
                    Ok(())
                }
                DaemonResponse::Error { message } => Err(message),
                other => Err(format!("Unexpected daemon response: {other:?}")),
            }
        }
        NodeCommand::AllowPrivate { node_id, revoke } => {
            let resp = send_hub_admin_rpc(
                socket,
                &DaemonRequest::NodePolicyUpdate {
                    node_id: NodeId(node_id),
                    allow_private_rooms: Some(!revoke),
                    allowed_repos: None,
                    revoke: false,
                },
            )
            .await?;
            match resp {
                DaemonResponse::Nodes { nodes, .. } => {
                    if let Some(n) = nodes.first() {
                        println!(
                            "{} ({}) allowPrivateRooms={}",
                            n.id, n.name, n.allow_private_rooms
                        );
                    }
                    Ok(())
                }
                DaemonResponse::Error { message } => Err(message),
                other => Err(format!("Unexpected daemon response: {other:?}")),
            }
        }
        NodeCommand::Revoke { node_id } => {
            let resp = send_hub_admin_rpc(
                socket,
                &DaemonRequest::NodePolicyUpdate {
                    node_id: NodeId(node_id),
                    allow_private_rooms: None,
                    allowed_repos: None,
                    revoke: true,
                },
            )
            .await?;
            match resp {
                DaemonResponse::Nodes { nodes, .. } => {
                    if let Some(n) = nodes.first() {
                        println!("Revoked {} ({})", n.id, n.name);
                    }
                    Ok(())
                }
                DaemonResponse::Error { message } => Err(message),
                other => Err(format!("Unexpected daemon response: {other:?}")),
            }
        }
        NodeCommand::Join {
            token,
            name,
            labels,
            trust_system_ca,
            state_dir,
        } => {
            let dir = resolve_state_dir(state_dir)?;
            let node_name = name.unwrap_or_else(default_node_name);
            let cfg = join_hub(&dir, &token, node_name, labels, trust_system_ca).await?;
            println!(
                "Enrolled {} ({}) with Hub {} (state: {})",
                cfg.node_id,
                cfg.node_name,
                cfg.hub_id,
                dir.display()
            );
            Ok(())
        }
        NodeCommand::Repo { action } => match action {
            RepoCommand::Add {
                key,
                url,
                slots,
                base_ref,
                state_dir,
            } => {
                let dir = resolve_state_dir(state_dir)?;
                let entry = add_worker_repo_clone(&dir, key, &url, slots, base_ref).await?;
                println!(
                    "Cloned and registered repo '{}' at {} (slots={})",
                    entry.key,
                    entry.repo.display(),
                    entry.slots
                );
                Ok(())
            }
            RepoCommand::Link {
                key,
                path,
                slots,
                base_ref,
                state_dir,
            } => {
                let dir = resolve_state_dir(state_dir)?;
                let entry = link_worker_repo(&dir, key, &path, slots, base_ref)?;
                println!(
                    "Linked repo '{}' at {} (slots={})",
                    entry.key,
                    entry.repo.display(),
                    entry.slots
                );
                Ok(())
            }
        },
        NodeCommand::Run { state_dir } => {
            let dir = resolve_state_dir(state_dir)?;
            run_worker_until_signal(WorkerRunOptions::new(dir)).await
        }
        NodeCommand::RotateKey { state_dir } => {
            let dir = resolve_state_dir(state_dir)?;
            let new_ver = rotate_node_key(&dir).await?;
            println!("Rotated worker node identity keys (keyVersion={new_ver})");
            Ok(())
        }
    }
}
