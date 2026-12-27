//! Nominal refinements. Never infer a type from an object's shape, `title`,
//! or a key in user data. Paths here refer only to registered schema positions.
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Id {
    Session,
    Channel,
    Job,
    Artifact,
    Frame,
    Checkpoint,
    Watch,
    Slot,
    Lease,
}

impl Id {
    pub fn name(self) -> &'static str {
        match self {
            Self::Session => "SessionId",
            Self::Channel => "ChannelId",
            Self::Job => "JobId",
            Self::Artifact => "ArtifactId",
            Self::Frame => "FrameId",
            Self::Checkpoint => "CheckpointId",
            Self::Watch => "WatchId",
            Self::Slot => "SlotId",
            Self::Lease => "LeaseId",
        }
    }
}

pub(super) fn id(path: &str) -> Option<Id> {
    let (parent, field) = path.rsplit_once('.')?;
    Some(match field {
        "session_id" | "sessionId" | "parentSessionId" | "bySessionId" => Id::Session,
        "channelId" | "channel_id" => Id::Channel,
        "checkpointId" | "activeCheckpointId" | "parentCpId" => Id::Checkpoint,
        "watchId" => Id::Watch,
        "slotId" => Id::Slot,
        "leaseId" => Id::Lease,
        "ids[]" | "foldedIds[]" if parent == "ctx.fold" => Id::Frame,
        "id" => match parent {
            "agents.result"
            | "agents.start"
            | "jobs.list.jobs[]"
            | "jobs.cancel"
            | "jobs.tail"
            | "background.start"
            | "background.cancel"
            | "background.list.items[]"
            | "background.status"
            | "background.output" => Id::Job,
            "ctx.branch" | "ctx.checkpoint" | "ctx.checkpoints[]" | "ctx.inspect" => Id::Checkpoint,
            "ctx.frame"
            | "ctx.fold"
            | "ctx.log[]"
            | "ctx.pin"
            | "ctx.unpin"
            | "ctx.slice.frames[]"
            | "ctx.inspect.frames[]" => Id::Frame,
            "room.unwatch" => Id::Watch,
            p if session(p) => Id::Session,
            p if p.starts_with("output.") || p.ends_with("Artifact") => Id::Artifact,
            p if channel(p) => Id::Channel,
            p if slot(p) => Id::Slot,
            _ => return None,
        },
        _ => return None,
    })
}

fn session(path: &str) -> bool {
    matches!(
        path,
        "sessions.list.sessions[]"
            | "sessions.start"
            | "sessions.resume"
            | "sessions.rename|0"
            | "sessions.setModel.session"
            | "sessions.setCwd.session"
    )
}

fn channel(path: &str) -> bool {
    matches!(
        path,
        "channels.list[]"
            | "channels.open.channel"
            | "channels.read.channel"
            | "channels.join"
            | "channels.leave"
            | "channels.archive"
            | "channels.restore"
            | "channels.close"
            | "channels.update"
            | "channels.addWorkspace"
            | "channels.removeWorkspace"
            | "channels.setWorkspaces"
    )
}

pub(super) fn choice(path: &str) -> Option<&'static str> {
    let (parent, key) = path.rsplit_once('.')?;
    match key {
        "status" if session(parent) => Some("SessionStatus"),
        "status" if matches!(parent, "jobs.list.jobs[]" | "jobs.tail") => Some("JobStatus"),
        "status" if parent.starts_with("background.") => Some("BackgroundJobStatus"),
        _ => None,
    }
}

fn slot(path: &str) -> bool {
    matches!(
        path,
        "workspaces.list.repos[].slots[]"
            | "workspaces.refresh"
            | "workspaces.land"
            | "workspaces.discard"
            | "workspaces.reset"
            | "workspaces.renew"
            | "workspaces.release"
    )
}

pub(super) fn record(path: &str, schema: &serde_json::Value) -> String {
    let (parent, field) = path.rsplit_once('.').unwrap_or(("", path));
    match path {
        "files.read" => "FileRead",
        "files.readMany[]" => "FileReadEntry",
        "files.grep" => "GrepResult",
        "files.grep.matches[]" => "GrepMatch",
        "files.grep.counts[]" => "GrepCount",
        "files.stats" => "FilesStats",
        "files.stats.entries[]" => "FileStatsEntry",
        "files.stats.totals" => "FileStatsTotals",
        "sessions.list" => "SessionList",
        "jobs.list" => "JobList",
        "jobs.list.jobs[]" => "JobSummary",
        "capabilities.describe|0" | "capabilities.describe|2[]|0" => "CapabilityDetail",
        "scripts.run" | "system.exec" => "ProcessResult",
        "peers.list[]" | "peers.announce" | "peers.me" | "sessions.rename|1" => "Peer",
        _ if slot(path) => "SlotSummary",
        _ if path.starts_with("workspaces.") && field.contains('|') => {
            let kind = &schema["properties"]["kind"];
            let tag = kind["enum"][0].as_str().unwrap_or(field);
            let suffix = if field.starts_with("state|") {
                "Slot"
            } else {
                "LeaseOwner"
            };
            return format!("{}{suffix}", pascal(tag));
        }
        _ if session(path) => "SessionSummary",
        _ if channel(path) => "Channel",
        _ if session(parent) => return pascal(field),
        _ if channel(parent) => return format!("Channel{}", pascal(field)),
        _ if matches!(field, "artifact" | "stdoutArtifact" | "stderrArtifact") => "Artifact",
        _ => return pascal(path),
    }
    .into()
}

fn pascal(path: &str) -> String {
    let mut name = String::new();
    for word in path
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|s| !s.is_empty())
    {
        name.push(word.as_bytes()[0].to_ascii_uppercase() as char);
        name.push_str(&word[1..]);
    }
    name
}
