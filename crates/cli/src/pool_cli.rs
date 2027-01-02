//! Offline pool configuration and live, version-fenced workspace operations.
use cant_host::config::{CantConfig, OverlayEntry, OverlayMode, RepoPoolConfig, SccacheMode};
use cant_host::daemon::send_daemon_request_if_running;
use cant_host::pool::redact_credentials;
use cant_protocol::daemon::{DaemonRequest, DaemonResponse};
use cant_protocol::pool::{
    LeaseId, LeaseOwner, PoolError, PoolReply, PoolRequest, PoolSnapshot, SlotId, SlotState,
    SlotSummary, SlotVersion, Vcs,
};
use clap::{Args, Subcommand};
use serde_json::json;
use std::fmt::Write;
use std::path::{Path, PathBuf};

#[derive(Subcommand)]
pub(super) enum PoolCommand {
    /// Show repositories and slots in the running daemon (default)
    #[command(visible_alias = "list")]
    Status(Status),
    /// Validate and show the local pool configuration (offline)
    Config {
        #[arg(long)]
        json: bool,
    },
    /// Change pool defaults (offline)
    Set(Settings),
    /// Register a trusted repository (offline)
    Add(Add),
    /// Unregister a repository (live if daemon is running, offline otherwise)
    Remove {
        repo: PathBuf,
        /// Also remove idle slot checkouts from disk (live daemon only)
        #[arg(long)]
        prune_disk: bool,
    },
    /// Edit a non-idle slot's task label and/or baseRef at its reviewed version
    EditSlot {
        slot_id: String,
        #[arg(long)]
        version: u64,
        #[arg(long)]
        task: Option<String>,
        #[arg(long)]
        base_ref: Option<String>,
    },
    /// Permanently remove an idle slot checkout from disk and local pool state
    RemoveSlot {
        slot_id: String,
        #[arg(long)]
        version: u64,
        #[arg(long, required = true)]
        confirm: bool,
    },
    /// Show stat + unified diff for a workspace slot
    Diff {
        slot_id: String,
        #[arg(long)]
        max_bytes: Option<u64>,
    },
    /// Reclaim a released dirty or quarantined slot as idle at the current baseRef
    ///
    /// Discards local work but keeps ignored target/ build caches. Old jj commits
    /// remain recoverable in the operation log. Stop all writers first.
    Reset {
        slot_id: String,
        /// Exact version from the reviewed snapshot
        #[arg(long)]
        version: u64,
        /// Confirm destructive reset and attest all external writers have stopped
        #[arg(long, required = true)]
        confirm: bool,
    },
    /// Recheck a slot after manual cleanup
    Refresh { slot_id: String },
    /// Land the reviewed version of a released slot
    Land {
        #[command(flatten)]
        review: Review,
        /// Optional local branch or bookmark to create/fast-forward instead of baseRef
        #[arg(long)]
        target_ref: Option<String>,
    },
    /// Discard changes in the reviewed version of a released slot
    Discard {
        #[command(flatten)]
        review: Review,
        /// Confirm destructive cleanup
        #[arg(long, required = true)]
        confirm: bool,
    },
}

#[derive(Args)]
pub(super) struct Status {
    /// Only show this source repository
    #[arg(long)]
    repo: Option<PathBuf>,
    /// Print the public snapshot as JSON
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
#[group(required = true, multiple = true)]
pub(super) struct Settings {
    /// Absolute path outside sources, config and data directories
    #[arg(long, conflicts_with = "clear_pool_dir")]
    pool_dir: Option<PathBuf>,
    /// Remove the stored pool directory override
    #[arg(long)]
    clear_pool_dir: bool,
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=64))]
    slots: Option<u32>,
    #[arg(long, value_parser = ["auto", "off"])]
    sccache: Option<String>,
}

#[derive(Args)]
pub(super) struct Add {
    repo: PathBuf,
    /// Logical RepoKey slug used to match this repository across distributed worker nodes
    #[arg(long, value_parser = parse_repo_key)]
    key: Option<cant_protocol::daemon::RepoKey>,
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=64))]
    slots: Option<u32>,
    #[arg(long)]
    base_ref: Option<String>,
    /// Relative ignored file or directory (repeatable; defaults to copy)
    #[arg(long, value_name = "PATH[:copy|symlink|seed]", value_parser = parse_overlay)]
    overlay: Vec<OverlayEntry>,
    /// Link an adjacent directory (repeatable; writes through)
    #[arg(long, value_name = "NAME=PATH")]
    sibling: Vec<String>,
    /// Command and arguments; must come last (consumes all remaining arguments)
    #[arg(long, num_args = 1.., allow_hyphen_values = true, value_name = "ARG")]
    run_cmd: Option<Vec<String>>,
}

#[derive(Args)]
pub(super) struct Review {
    slot_id: String,
    /// Exact version from the reviewed snapshot
    #[arg(long)]
    version: u64,
    #[command(flatten)]
    owner: Owner,
}

#[derive(Args)]
#[group(required = true, multiple = false)]
struct Owner {
    /// Last bound session (not a standalone lease)
    #[arg(long)]
    session_id: Option<String>,
    /// External lease credential (prefer --lease-id-stdin to avoid shell history)
    #[arg(long)]
    lease_id: Option<String>,
    /// Read one line containing the external lease credential from stdin
    #[arg(long)]
    lease_id_stdin: bool,
}

impl Owner {
    fn credentials(self) -> Result<(Option<String>, Option<LeaseId>), String> {
        let lease = if self.lease_id_stdin {
            let mut line = String::new();
            std::io::stdin()
                .read_line(&mut line)
                .map_err(|e| format!("Reading lease ID: {e}"))?;
            Some(line.trim_end().to_owned())
        } else {
            self.lease_id
        };
        if self
            .session_id
            .as_ref()
            .or(lease.as_ref())
            .is_none_or(|s| s.trim().is_empty())
        {
            return Err("Expected a non-empty session or lease ID.".into());
        }
        Ok((self.session_id, lease.map(LeaseId)))
    }
}

fn parse_overlay(arg: &str) -> Result<OverlayEntry, String> {
    let (path, mode) = match arg.rsplit_once(':') {
        None => (arg, OverlayMode::Copy),
        Some((path, "copy")) => (path, OverlayMode::Copy),
        Some((path, "symlink")) => (path, OverlayMode::Symlink),
        Some((path, "seed")) => (path, OverlayMode::Seed),
        Some(_) => return Err("Expected overlay mode copy, symlink, or seed.".into()),
    };
    Ok(OverlayEntry {
        path: path.into(),
        mode,
    })
}

fn parse_repo_key(raw: &str) -> Result<cant_protocol::daemon::RepoKey, String> {
    cant_protocol::daemon::RepoKey::parse(raw).map_err(str::to_owned)
}

fn canonical(path: &Path) -> Result<PathBuf, String> {
    let resolved = path
        .canonicalize()
        .map_err(|e| format!("Resolving {}: {e}", path.display()))?;
    if !resolved.is_dir() {
        return Err(format!("Expected a directory: {}", path.display()));
    }
    Ok(resolved)
}

fn add(cfg: &mut CantConfig, args: Add) -> Result<(), String> {
    let repo = canonical(&args.repo)?;
    if cfg.pool.repos.contains_key(&repo) {
        return Err(format!("Repository already configured: {}", repo.display()));
    }
    let mut entry = RepoPoolConfig {
        key: args.key,
        slots: args.slots,
        base_ref: args.base_ref,
        overlay: args.overlay,
        run_cmd: args.run_cmd,
        ..Default::default()
    };
    for item in args.sibling {
        let (name, path) = item
            .split_once('=')
            .ok_or("Expected --sibling NAME=PATH.")?;
        if entry
            .siblings
            .insert(name.into(), canonical(Path::new(path))?)
            .is_some()
        {
            return Err(format!("Duplicate sibling name: {name}"));
        }
    }
    cfg.pool.repos.insert(repo, entry);
    Ok(())
}

fn remove(cfg: &mut CantConfig, repo: PathBuf) -> Result<(), String> {
    let repos = &mut cfg.pool.repos;
    let key = match repo.canonicalize() {
        Ok(path) => path,
        // Path equality ignores extra separators and `.`. Only accept the literal key here.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if !repos.keys().any(|p| p.as_os_str() == repo.as_os_str()) {
                return Err(format!(
                    "Use the exact configured path for a missing repo: {}",
                    repo.display()
                ));
            }
            repo
        }
        Err(e) => return Err(format!("Resolving {}: {e}", repo.display())),
    };
    if repos.remove(&key).is_none() {
        return Err(format!("Repository not configured: {}", key.display()));
    }
    Ok(())
}

fn validated_root(cfg: &CantConfig) -> Result<PathBuf, String> {
    cfg.validated_pool_root().map_err(|e| match e {
        PoolError::Unsafe => "Unsafe pool directory: use an absolute, non-symlink path outside config, data, repos and siblings.".into(),
        PoolError::InvalidConfig => match cfg.pool.validate_detailed() {
            Err(reason) => format!("{e}: {reason}"),
            Ok(()) => format!("{e}: check poolDir and CANT_POOL_DIR (maximum 1 KiB)"),
        },
        _ => e.to_string(),
    })
}

fn save(cfg: &CantConfig, warning: &str) -> Result<String, String> {
    validated_root(cfg)?;
    let path = cfg
        .loaded_from
        .as_ref()
        .ok_or("Cannot resolve Cant config path (set CANT_CONFIG).")?;
    let target = if path.is_symlink() {
        path.canonicalize()
            .map_err(|e| format!("Resolving {}: {e}", path.display()))?
    } else {
        path.clone()
    };
    cfg.save_to(&target)?;
    Ok(format!(
        "Saved {}. {warning}If the daemon is running, run `cant restart`.",
        path.display()
    ))
}

pub(super) async fn run(socket: &Path, cfg: CantConfig, action: PoolCommand) -> Result<(), String> {
    let output = execute(socket, cfg, action)
        .await
        .map_err(redact_credentials)?;
    println!("{}", redact_credentials(output).trim_end());
    Ok(())
}

async fn execute(
    socket: &Path,
    mut cfg: CantConfig,
    action: PoolCommand,
) -> Result<String, String> {
    let as_json = matches!(action, PoolCommand::Status(Status { json: true, .. }));
    let request = match action {
        PoolCommand::Status(status) => PoolRequest::List {
            repo: status.repo.as_deref().map(canonical).transpose()?,
        },
        PoolCommand::Refresh { slot_id } => PoolRequest::Refresh {
            slot_id: SlotId(slot_id),
        },
        PoolCommand::Reset {
            slot_id,
            version,
            confirm,
        } => PoolRequest::Reset {
            slot_id: SlotId(slot_id),
            expected_version: SlotVersion(version),
            confirmed: confirm,
        },
        PoolCommand::Land { review, target_ref } => {
            let (session_id, lease_id) = review.owner.credentials()?;
            PoolRequest::Land {
                slot_id: SlotId(review.slot_id),
                expected_version: SlotVersion(review.version),
                session_id,
                lease_id,
                target_ref,
            }
        }
        PoolCommand::Discard { review, confirm } => {
            let (session_id, lease_id) = review.owner.credentials()?;
            PoolRequest::Discard {
                slot_id: SlotId(review.slot_id),
                expected_version: SlotVersion(review.version),
                session_id,
                lease_id,
                confirm,
            }
        }
        PoolCommand::EditSlot {
            slot_id,
            version,
            task,
            base_ref,
        } => PoolRequest::EditSlot {
            slot_id: SlotId(slot_id),
            expected_version: SlotVersion(version),
            task,
            base_ref,
        },
        PoolCommand::RemoveSlot {
            slot_id,
            version,
            confirm,
        } => PoolRequest::RemoveSlot {
            slot_id: SlotId(slot_id),
            expected_version: SlotVersion(version),
            confirm,
        },
        PoolCommand::Diff { slot_id, max_bytes } => PoolRequest::Diff {
            slot_id: SlotId(slot_id),
            max_bytes,
        },
        _ if cfg.has_parse_error(cant_host::config::ConfigSection::Pool) => {
            let path = cfg.loaded_from.unwrap_or_default();
            return Err(format!(
                "Cannot read or parse {}. Check the JSON and pool fields; no changes written.",
                path.display()
            ));
        }
        PoolCommand::Config { json } => return show_config(&cfg, json),
        PoolCommand::Set(args) => {
            let changing_root = args.clear_pool_dir || args.pool_dir.is_some();
            if changing_root {
                cfg.pool_dir = args.pool_dir;
            }
            if let Some(slots) = args.slots {
                cfg.pool.slots = slots;
            }
            if let Some(mode) = args.sccache {
                cfg.pool.sccache = if mode == "auto" {
                    SccacheMode::Auto
                } else {
                    SccacheMode::Off
                };
            }
            return save(
                &cfg,
                if changing_root {
                    "Changing an initialized root may require recovery. "
                } else {
                    ""
                },
            );
        }
        PoolCommand::Add(args) => {
            if args.sibling.is_empty() {
                let live_req = DaemonRequest::WorkspacePool {
                    request: PoolRequest::UpsertRepo {
                        repo: canonical(&args.repo)?,
                        slots: args.slots,
                        base_ref: args.base_ref.clone(),
                        sccache: None,
                        overlay: (!args.overlay.is_empty()).then(|| args.overlay.clone()),
                        run_cmd: args.run_cmd.clone(),
                    },
                };
                if let Some(DaemonResponse::WorkspacePool { reply }) =
                    send_daemon_request_if_running(socket, &live_req).await?
                {
                    return match reply {
                        PoolReply::Snapshot { snapshot } => Ok(show_snapshot(&snapshot)),
                        PoolReply::Failed { code, message } => Err(if message.is_empty() {
                            code.to_string()
                        } else {
                            message
                        }),
                        _ => Err("Unexpected pool response.".into()),
                    };
                }
            }
            add(&mut cfg, args)?;
            return save(&cfg, "");
        }
        PoolCommand::Remove { repo, prune_disk } => {
            let target = std::fs::canonicalize(&repo).unwrap_or_else(|_| repo.clone());
            let live_req = DaemonRequest::WorkspacePool {
                request: PoolRequest::RemoveRepo {
                    repo: target,
                    prune_disk,
                },
            };
            if let Some(DaemonResponse::WorkspacePool { reply }) =
                send_daemon_request_if_running(socket, &live_req).await?
            {
                return match reply {
                    PoolReply::Snapshot { snapshot } => Ok(show_snapshot(&snapshot)),
                    PoolReply::Failed { code, message } => Err(if message.is_empty() {
                        code.to_string()
                    } else {
                        message
                    }),
                    _ => Err("Unexpected pool response.".into()),
                };
            }
            remove(&mut cfg, repo)?;
            return save(
                &cfg,
                "Checkouts and slot records retained; recovery may require re-adding the repository. ",
            );
        }
    };
    let listing = matches!(
        request,
        PoolRequest::List { .. } | PoolRequest::RemoveSlot { .. }
    );
    let request = DaemonRequest::WorkspacePool { request };
    let response = send_daemon_request_if_running(socket, &request)
        .await?
        .ok_or_else(|| {
            format!(
                "Cant daemon is not running or unreachable at {}. Run `cant restart`.",
                socket.display()
            )
        })?;
    let DaemonResponse::WorkspacePool { reply } = response else {
        return Err("Unexpected daemon response. Check the daemon version.".into());
    };
    // Never render a grant or a raw envelope, including on unexpected replies.
    match reply {
        PoolReply::Snapshot { snapshot } if listing && as_json => pretty(&snapshot),
        PoolReply::Snapshot { snapshot } if listing => Ok(show_snapshot(&snapshot)),
        PoolReply::Updated { slot } if !listing => Ok(slot_table(&[slot])),
        PoolReply::Diff {
            stat,
            diff,
            truncated,
            ..
        } => {
            let mut out = String::new();
            if !stat.is_empty() {
                writeln!(out, "{stat}").unwrap();
            }
            if !diff.is_empty() {
                if !out.is_empty() {
                    out.push('\n');
                }
                out.push_str(&diff);
            }
            if truncated {
                writeln!(out, "\n[diff truncated]").unwrap();
            }
            if out.is_empty() {
                Ok("(no changes)".into())
            } else {
                Ok(out)
            }
        }
        PoolReply::FileContent {
            content, truncated, ..
        } => {
            if truncated {
                Ok(format!(
                    "{content}
[file truncated]"
                ))
            } else {
                Ok(content)
            }
        }
        PoolReply::Failed {
            code: PoolError::NotFound,
            ..
        } if listing => Err(
            "No workspace pool configured in the running daemon. Check `cant pool config`.".into(),
        ),
        PoolReply::Failed { code, message } => {
            if message.is_empty() {
                Err(code.to_string())
            } else {
                Err(message)
            }
        }
        _ => Err("Unexpected pool response.".into()),
    }
}

fn pretty(value: &impl serde::Serialize) -> Result<String, String> {
    serde_json::to_string_pretty(value).map_err(|e| e.to_string())
}

fn mode(sccache: SccacheMode) -> &'static str {
    match sccache {
        SccacheMode::Auto => "auto",
        SccacheMode::Off => "off",
    }
}

fn show_config(cfg: &CantConfig, as_json: bool) -> Result<String, String> {
    let root = validated_root(cfg)?;
    let pool = &cfg.pool;
    if as_json {
        return pretty(&json!({"poolDir":root, "pool":pool}));
    }
    let mut out = format!(
        "poolDir:  {}\nslots:    {}\nsccache:  {}\n",
        root.display(),
        pool.slots,
        mode(pool.sccache)
    );
    for (repo, entry) in &pool.repos {
        writeln!(out, "\nrepo:     {}", repo.display()).unwrap();
        writeln!(out, "slots:    {}", entry.slots.unwrap_or(pool.slots)).unwrap();
        writeln!(
            out,
            "baseRef:  {}",
            entry.base_ref.as_deref().unwrap_or("auto")
        )
        .unwrap();
        writeln!(out, "overlay:  {}", json!(entry.overlay)).unwrap();
        writeln!(out, "siblings: {}", json!(entry.siblings)).unwrap();
        writeln!(out, "runCmd:   {}", json!(entry.run_cmd)).unwrap();
    }
    Ok(out)
}

fn show_snapshot(snapshot: &PoolSnapshot) -> String {
    if snapshot.repos.is_empty() && snapshot.unavailable_repos.is_empty() {
        return "No matching repository in the running pool.".into();
    }
    let mut out = String::new();
    for repo in &snapshot.repos {
        let vcs = match repo.vcs {
            Vcs::Jj => "jj",
            Vcs::Git => "git",
        };
        let cache = repo.sccache.map(mode).unwrap_or("unknown");
        let base = repo
            .base_ref
            .as_deref()
            .unwrap_or(if repo.sccache.is_some() {
                "auto"
            } else {
                "unknown"
            });
        writeln!(out, "repo:    {}  ({vcs})", repo.repo.display()).unwrap();
        writeln!(
            out,
            "slots:   {}/{}  sccache: {cache}  baseRef: {base}",
            repo.slots.len(),
            repo.limit
        )
        .unwrap();
        writeln!(out, "runCmd:  {}", json!(repo.run_cmd)).unwrap();
        writeln!(out, "{}", slot_table(&repo.slots)).unwrap();
    }
    if !snapshot.unavailable_repos.is_empty() {
        writeln!(out, "unavailable:").unwrap();
        for entry in &snapshot.unavailable_repos {
            writeln!(out, "  {}  ({})", entry.repo.display(), entry.reason).unwrap();
        }
    }
    out
}

fn slot_table(slots: &[SlotSummary]) -> String {
    if slots.is_empty() {
        return "No slots allocated yet.\n".into();
    }
    let mut out = String::new();
    let mut row =
        |id: &str, state: &str, version: &str, ahead: &str, owner: &str, task: &str, path: &str| {
            writeln!(
                out,
                "{id:<36}  {state:<14}  {version:>7}  {ahead:>5}  {owner:<16}  {task:<20}  {path}"
            )
            .unwrap();
        };
    row("id", "state", "version", "ahead", "owner", "task", "path");
    for slot in slots {
        let (state, owner, task) = match &slot.state {
            SlotState::Idle => ("idle", None, "-"),
            SlotState::Leased { owner, task, .. } => ("leased", Some(owner), task.as_str()),
            SlotState::ReadyToLand {
                last_owner, task, ..
            } => ("ready_to_land", Some(last_owner), task.as_str()),
            SlotState::Dirty {
                last_owner, task, ..
            } => ("dirty", Some(last_owner), task.as_str()),
        };
        let owner = match owner {
            None => "-".into(),
            Some(LeaseOwner::Session { session_id, .. }) => session_id.clone(),
            Some(LeaseOwner::External { client, run_id, .. }) => format!("{client}/{run_id}"),
        };
        let ahead = slot.ahead.map_or_else(|| "-".into(), |n| n.to_string());
        row(
            &slot.id.0,
            state,
            &slot.version.0.to_string(),
            &ahead,
            &owner,
            task,
            &slot.path.display().to_string(),
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct CliHarness {
        #[command(subcommand)]
        cmd: PoolCommand,
    }

    #[test]
    fn pool_land_parses_optional_target_ref() {
        let parsed = CliHarness::try_parse_from([
            "pool",
            "land",
            "slot-1",
            "--version",
            "7",
            "--session-id",
            "sess-1",
            "--target-ref",
            "feat/demo",
        ])
        .unwrap();
        match parsed.cmd {
            PoolCommand::Land { review, target_ref } => {
                assert_eq!(review.slot_id, "slot-1");
                assert_eq!(review.version, 7);
                assert_eq!(review.owner.session_id.as_deref(), Some("sess-1"));
                assert_eq!(target_ref.as_deref(), Some("feat/demo"));
            }
            _ => panic!("expected Land command"),
        }
    }

    #[test]
    fn pool_add_parses_copy_symlink_and_seed_overlays() {
        let parsed = CliHarness::try_parse_from([
            "pool",
            "add",
            "/workspace/demo",
            "--overlay",
            ".env",
            "--overlay",
            "config.local:copy",
            "--overlay",
            "shared:symlink",
            "--overlay",
            "extensions/plugin.wasm:seed",
        ])
        .unwrap();
        match parsed.cmd {
            PoolCommand::Add(add) => {
                assert_eq!(
                    add.overlay,
                    vec![
                        OverlayEntry {
                            path: ".env".into(),
                            mode: OverlayMode::Copy,
                        },
                        OverlayEntry {
                            path: "config.local".into(),
                            mode: OverlayMode::Copy,
                        },
                        OverlayEntry {
                            path: "shared".into(),
                            mode: OverlayMode::Symlink,
                        },
                        OverlayEntry {
                            path: "extensions/plugin.wasm".into(),
                            mode: OverlayMode::Seed,
                        },
                    ]
                );
            }
            _ => panic!("expected Add command"),
        }
        assert!(parse_overlay("bad:unknown").is_err());
    }
}
