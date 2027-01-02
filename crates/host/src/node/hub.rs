//! Single-authority Hub coordinator for distributed worker nodes (`NodeHub`).
//!
//! Responsibilities:
//! - Mutual PQ-hybrid authentication (`Ed25519 + ML-DSA-65`) on `/v2/node` WebSocket connections,
//!   atomic single-use enrollment, live key rotation, heartbeats (`Online` -> `Degraded` ->
//!   `Offline`), instant revocation, and Hub boot-grace assignment reconciliation.
//! - Merging authorized, `root_commit`-verified remote slot inventories into the unified Hub
//!   `PoolSnapshot` without ever touching remote paths on Hub's local filesystem.
//! - Proxying remote `workspaces.{diff, read_file, reset, refresh, land}` (with quarantined
//!   `git bundle` verification and Hub canonical `target_ref` fast-forward/bookmark update).
//! - Routing remote `SessionStartPooled` (with automatic Hub -> Node reverse delta bundle retry
//!   on `missing_base`), session control (`prompt`/`cancel`/`stop`/`permission`/`skills`),
//!   monotonic `event_seq` deduplication, and strict blast-radius-checked `ControlCall` execution.

use crate::capability::CapabilityCatalog;
use crate::control::ControlTools;
use crate::node::bundle::{
    create_reverse_delta_bundle, verify_and_import_landing_bundle, DEFAULT_MAX_BUNDLE_BYTES,
};
use crate::node::crypto::{
    hash_enrollment_secret, random_bytes_32, transcript_enroll, transcript_hub_challenge,
    transcript_node_auth, transcript_rotate, verify_hybrid, verify_rotation, HybridKeypair,
    HybridPublicKey, HybridSignature, JoinToken, KeyRotationProof, AUTH_ALGORITHM, NONCE_LEN,
};
use crate::node::transfers::{TransferStore, DEFAULT_TRANSFER_TTL};
use crate::now_ms;
use crate::pool::{resolve_repo_git_dir, PoolFailure};
use crate::sessions::SessionManager;
use crate::store::nodes::{EnrollNodeInput, EnrollmentTokenRow, NodeAssignmentRow, NodeRecord};
use crate::store::StateStore;
use aws_lc_rs::constant_time;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use cant_protocol::daemon::{
    AgentRole, Backend, HubId, NodeActiveAssignment, NodeCapabilities, NodeHealth, NodeId,
    NodePolicySummary, NodeRepoInventory, NodeSummary, ReconcileAction, RepoKey, SessionSummary,
    WsNodeClientFrame, WsNodeHubFrame, PROTOCOL_V2,
};
use cant_protocol::pool::{
    DirtyReason, PoolError, PoolReply, PoolSnapshot, RepoSummary, Revision, SlotId, SlotState,
    SlotSummary, SlotVersion, UnavailableRepo, Vcs,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, Semaphore};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use tokio_util::sync::CancellationToken;

/// Bounded per-node outbound control-plane queue capacity.
pub const NODE_OUTBOUND_CHANNEL_CAP: usize = 256;

/// Bounded per-node concurrent `ControlToolsRequest` / `ControlCallRequest` tasks.
const MAX_CONCURRENT_CONTROL_CALLS: usize = 16;

/// Bounded per-frame WebSocket write timeout so a stalled TCP peer cannot freeze revocation.
const WS_WRITE_TIMEOUT: Duration = Duration::from_secs(15);

/// Bounded outbound enqueue timeout for Hub -> Node frames.
const OUTBOUND_SEND_TIMEOUT: Duration = Duration::from_secs(5);

/// Configurable timing parameters (production defaults + fast test overrides).
#[derive(Debug, Clone, Copy)]
pub struct NodeHubTimings {
    pub handshake_timeout: Duration,
    pub ping_interval: Duration,
    pub degraded_after: Duration,
    pub offline_after: Duration,
    pub boot_grace: Duration,
    pub rpc_timeout: Duration,
    pub land_timeout: Duration,
}

impl Default for NodeHubTimings {
    fn default() -> Self {
        Self {
            handshake_timeout: Duration::from_secs(15),
            ping_interval: Duration::from_secs(10),
            degraded_after: Duration::from_secs(30),
            offline_after: Duration::from_secs(60),
            boot_grace: Duration::from_secs(60),
            rpc_timeout: Duration::from_secs(10),
            land_timeout: Duration::from_secs(60),
        }
    }
}

/// Snapshot of remote nodes & inventories merged into `PoolRuntime`'s unified `PoolSnapshot`.
#[derive(Debug, Clone, Default)]
pub struct RemotePoolOverlay {
    pub nodes: Vec<NodeSummary>,
    pub node_repos: Vec<RemoteNodeInventoryView>,
}

#[derive(Debug, Clone)]
pub struct RemoteNodeInventoryView {
    pub node_id: NodeId,
    pub node_name: String,
    pub status: NodeHealth,
    pub labels: Vec<String>,
    pub allowed_repos: Vec<RepoKey>,
    pub repos: Vec<NodeRepoInventory>,
}

/// Merge local Hub `PoolSnapshot` with remote `RemotePoolOverlay` according to strict `RepoKey`,
/// `root_commit`, and Hub `allowed_repos` authorization rules.
pub fn merge_pool_snapshot(mut local: PoolSnapshot, overlay: &RemotePoolOverlay) -> PoolSnapshot {
    local.nodes = overlay.nodes.clone();
    // Prevent remote nodes from spoofing or shadowing local Hub SlotIds or another node's SlotIds.
    let mut seen_slot_ids: HashSet<SlotId> = local
        .repos
        .iter()
        .flat_map(|r| r.slots.iter().map(|s| s.id.clone()))
        .collect();

    for node in &overlay.node_repos {
        if node.status == NodeHealth::Revoked {
            continue;
        }
        for inv in &node.repos {
            let authorized =
                node.allowed_repos.is_empty() || node.allowed_repos.contains(&inv.repo_key);
            if !authorized {
                continue;
            }
            let Some(hub_repo) = local
                .repos
                .iter_mut()
                .find(|r| r.repo_key.as_ref() == Some(&inv.repo_key))
            else {
                continue;
            };
            let root_matches = match &hub_repo.root_commit {
                Some(hub_root) => inv.root_commits.contains(hub_root),
                None => false,
            };
            if !root_matches {
                local.unavailable_repos.push(UnavailableRepo {
                    repo: PathBuf::from(format!("node:{}/{}", node.node_name, inv.repo_key)),
                    reason: format!("root commit mismatch on node {}", node.node_name),
                });
                continue;
            }
            for raw_slot in &inv.slots {
                if !seen_slot_ids.insert(raw_slot.id.clone()) {
                    tracing::warn!(
                        node_id = %node.node_id,
                        slot_id = %raw_slot.id.0,
                        "dropping colliding remote SlotId"
                    );
                    continue;
                }
                let mut slot = raw_slot.clone();
                slot.node_id = Some(node.node_id.clone());
                slot.node_name = Some(node.node_name.clone());
                slot.node_labels = node.labels.clone();
                slot.node_status = Some(node.status);
                if node.status == NodeHealth::Offline {
                    // Never surface an offline node's slot as falsely Idle/available.
                    if matches!(slot.state, SlotState::Idle) {
                        slot.busy = true;
                    }
                }
                hub_repo.slots.push(slot);
            }
        }
    }

    local
}

struct LiveNode {
    conn_id: String,
    name: String,
    status: NodeHealth,
    key_version: u64,
    rotation_nonce: [u8; NONCE_LEN],
    capabilities: NodeCapabilities,
    labels: Vec<String>,
    allow_private_rooms: bool,
    allowed_repos: Vec<RepoKey>,
    repos: Vec<NodeRepoInventory>,
    tx: mpsc::Sender<WsNodeHubFrame>,
    cancel: CancellationToken,
    control_sem: Arc<Semaphore>,
    last_seen_ms: u64,
}

#[derive(Debug, Clone)]
struct ActiveAssignment {
    assignment_id: String,
    node_id: NodeId,
    session_id: String,
    slot_id: Option<SlotId>,
    lease_epoch: u64,
    channel_id: Option<String>,
    pending_boot_grace: bool,
}

#[derive(Debug, Clone)]
struct AssignmentAckOutcome {
    slot_id: Option<SlotId>,
    ok: bool,
    error: Option<String>,
    missing_base: Option<Vec<Revision>>,
}

type PendingRpcEntry = (NodeId, oneshot::Sender<Result<Option<Value>, String>>);
type PendingAckEntry = (NodeId, oneshot::Sender<AssignmentAckOutcome>);

#[derive(Default)]
struct HubState {
    live: HashMap<NodeId, LiveNode>,
    offline_inventory: HashMap<NodeId, Vec<NodeRepoInventory>>,
    assignments: HashMap<String, ActiveAssignment>,
    pending_acks: HashMap<(String, u64), PendingAckEntry>,
    pending_rpcs: HashMap<String, PendingRpcEntry>,
    revoked_nodes: HashSet<NodeId>,
    key_versions: HashMap<NodeId, u64>,
}

/// Request parameters for starting a remote pooled session on a worker node.
pub(crate) struct StartRemoteSessionRequest {
    pub repo_summary: RepoSummary,
    pub base_ref: String,
    pub driver: String,
    pub model: Option<String>,
    pub guest: Option<Backend>,
    pub role: AgentRole,
    pub admission: crate::comms::SessionAdmission,
    pub channel_id: Option<String>,
    pub handle: Option<String>,
    pub parent_session_id: Option<String>,
    pub system_prompt: Option<String>,
    pub skills_snapshot: Vec<String>,
    pub target_node: Option<String>,
    pub required_labels: Vec<String>,
}

pub struct NodeHub {
    hub_keypair: Arc<HybridKeypair>,
    hub_tls_sha256: [u8; 32],
    store: Arc<StateStore>,
    sessions: Arc<SessionManager>,
    catalog: Arc<CapabilityCatalog>,
    hub_disabled_namespaces: Vec<String>,
    transfers: Arc<TransferStore>,
    timings: NodeHubTimings,
    bound_addr: Mutex<Option<SocketAddr>>,
    public_url: Mutex<Option<String>>,
    state: Mutex<HubState>,
}

impl NodeHub {
    pub fn new(
        hub_keypair: Arc<HybridKeypair>,
        hub_tls_sha256: [u8; 32],
        store: Arc<StateStore>,
        sessions: Arc<SessionManager>,
        catalog: Arc<CapabilityCatalog>,
        hub_disabled_namespaces: Vec<String>,
        timings: NodeHubTimings,
    ) -> Arc<Self> {
        Arc::new(Self {
            hub_keypair,
            hub_tls_sha256,
            store,
            sessions,
            catalog,
            hub_disabled_namespaces,
            transfers: Arc::new(TransferStore::new()),
            timings,
            bound_addr: Mutex::new(None),
            public_url: Mutex::new(None),
            state: Mutex::new(HubState::default()),
        })
    }

    pub fn hub_id(&self) -> HubId {
        self.hub_keypair.hub_id()
    }

    pub fn hub_public_key(&self) -> &HybridPublicKey {
        self.hub_keypair.public_key()
    }

    pub fn hub_tls_sha256(&self) -> [u8; 32] {
        self.hub_tls_sha256
    }

    pub fn transfers(&self) -> Arc<TransferStore> {
        Arc::clone(&self.transfers)
    }

    pub fn set_bound_addr(&self, addr: SocketAddr) {
        *self.bound_addr.lock().unwrap() = Some(addr);
    }

    pub fn set_public_url(&self, url: String) {
        *self.public_url.lock().unwrap() = Some(url);
    }

    fn effective_join_url(&self) -> Result<String, String> {
        if let Some(url) = self.public_url.lock().unwrap().clone() {
            return Ok(url);
        }
        let addr = self
            .bound_addr
            .lock()
            .unwrap()
            .ok_or_else(|| "Hub nodeListen is not running".to_owned())?;
        let host = if addr.ip().is_unspecified() {
            "127.0.0.1".to_owned()
        } else if addr.is_ipv6() {
            format!("[{}]", addr.ip())
        } else {
            addr.ip().to_string()
        };
        Ok(format!("wss://{host}:{}/v2/node", addr.port()))
    }

    /// Create a single-use `cant-join-v1:...` enrollment token persisted in SQLite.
    pub async fn create_enrollment_token(
        &self,
        name: Option<String>,
        ttl_secs: Option<u64>,
        allowed_repos: Vec<RepoKey>,
        allow_private_rooms: bool,
    ) -> Result<(String, u64), String> {
        let url = self.effective_join_url()?;
        let secret = random_bytes_32().map_err(|e| e.to_string())?;
        let token_hash = hash_enrollment_secret(&secret);
        let now = now_ms();
        let ttl = ttl_secs.unwrap_or(15 * 60).clamp(10, 24 * 60 * 60);
        let expires_at_ms = now.saturating_add(ttl.saturating_mul(1000));

        self.store
            .node_create_enrollment_token(EnrollmentTokenRow {
                token_hash,
                name,
                allowed_repos,
                allow_private_rooms,
                created_at_ms: now,
                expires_at_ms,
            })
            .await
            .map_err(|e| e.to_string())?;

        let join = JoinToken::from_parts(
            url,
            self.hub_keypair.public_key(),
            &self.hub_tls_sha256,
            &secret,
        )
        .map_err(|e| e.to_string())?;
        let encoded = join.encode().map_err(|e| e.to_string())?;
        Ok((encoded, expires_at_ms))
    }

    /// Load persisted active `node_assignments` on Hub startup, rehydrate `RemoteSessionBinding`
    /// onto persisted `SessionEntry` rows, and enforce the boot grace window.
    pub async fn start_boot_grace(self: &Arc<Self>, shutdown: CancellationToken) {
        let Ok(rows) = self.store.node_list_assignments(None).await else {
            return;
        };
        let node_names: HashMap<NodeId, String> = self
            .store
            .node_list()
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|r| (r.node_id, r.name))
            .collect();
        let mut pending_ids = Vec::new();
        let mut stale_rows = Vec::new();
        for row in rows {
            if row.state != "active" {
                continue;
            }
            let node_name = node_names
                .get(&row.node_id)
                .cloned()
                .unwrap_or_else(|| row.node_id.0.clone());
            let slot_opt = (!row.slot_id.0.is_empty()).then(|| row.slot_id.clone());
            let Some(channel_id) = self.sessions.rehydrate_remote_session(
                &row.session_id,
                row.node_id.clone(),
                node_name,
                row.assignment_id.clone(),
                row.lease_epoch,
                slot_opt.clone(),
                row.last_event_seq,
            ) else {
                stale_rows.push(row);
                continue;
            };
            pending_ids.push(row.assignment_id.clone());
            let mut st = self.state.lock().unwrap();
            st.assignments.insert(
                row.assignment_id.clone(),
                ActiveAssignment {
                    assignment_id: row.assignment_id,
                    node_id: row.node_id,
                    session_id: row.session_id,
                    slot_id: slot_opt,
                    lease_epoch: row.lease_epoch,
                    channel_id,
                    pending_boot_grace: true,
                },
            );
        }
        let now = now_ms();
        for row in stale_rows {
            let _ = self
                .store
                .node_update_assignment_state(
                    row.assignment_id,
                    row.lease_epoch,
                    "interrupted".into(),
                    now,
                )
                .await;
        }
        if pending_ids.is_empty() {
            return;
        }
        let hub = Arc::clone(self);
        let grace = self.timings.boot_grace;
        tokio::spawn(async move {
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(grace) => {}
            }
            let expired: Vec<ActiveAssignment> = {
                let mut st = hub.state.lock().unwrap();
                let mut out = Vec::new();
                for id in pending_ids {
                    if let Some(a) = st.assignments.get(&id) {
                        if a.pending_boot_grace {
                            if let Some(removed) = st.assignments.remove(&id) {
                                out.push(removed);
                            }
                        }
                    }
                }
                out
            };
            let now = now_ms();
            for a in expired {
                let _ = hub
                    .store
                    .node_update_assignment_state(
                        a.assignment_id.clone(),
                        a.lease_epoch,
                        "interrupted".into(),
                        now,
                    )
                    .await;
                hub.sessions
                    .interrupt_remote_session(&a.session_id, "node offline after hub restart");
            }
            hub.publish_pool_overlay().await;
        });
    }

    /// Return all enrolled nodes merged with live health, capabilities, and active session counts.
    pub async fn list_nodes(&self) -> Result<Vec<NodeSummary>, String> {
        let records = self.store.node_list().await.map_err(|e| e.to_string())?;
        let st = self.state.lock().unwrap();
        Ok(build_node_summaries(&records, &st))
    }

    /// Update Hub-side node policy (`allow_private_rooms`, `allowed_repos`, `revoke`) and
    /// immediately enforce revocation on live connections, transfers, and remote sessions.
    pub async fn update_node_policy(
        &self,
        node_id: NodeId,
        allow_private_rooms: Option<bool>,
        allowed_repos: Option<Vec<RepoKey>>,
        revoke: bool,
    ) -> Result<NodeSummary, String> {
        let revoke_at = revoke.then(now_ms);
        let updated = self
            .store
            .node_update_policy(
                node_id.clone(),
                allow_private_rooms,
                allowed_repos,
                revoke_at,
            )
            .await
            .map_err(|e| e.to_string())?;

        if revoke {
            self.enforce_revocation(&node_id).await;
        } else {
            let mut private_fenced = Vec::new();
            {
                let mut st = self.state.lock().unwrap();
                if let Some(live) = st.live.get_mut(&node_id) {
                    live.allow_private_rooms = updated.allow_private_rooms;
                    live.allowed_repos = updated.allowed_repos.clone();
                }
                if !updated.allow_private_rooms {
                    st.assignments.retain(|_, a| {
                        if a.node_id != node_id {
                            return true;
                        }
                        let is_private = a
                            .channel_id
                            .as_deref()
                            .is_some_and(|ch| self.sessions.comms().channel_is_member_only(ch))
                            || self
                                .sessions
                                .comms()
                                .with_private_membership(&a.session_id, |p| p);
                        if is_private {
                            private_fenced.push(a.clone());
                            false
                        } else {
                            true
                        }
                    });
                }
            }
            let now = now_ms();
            for a in private_fenced {
                let _ = self
                    .store
                    .node_update_assignment_state(
                        a.assignment_id.clone(),
                        a.lease_epoch,
                        "revoked".into(),
                        now,
                    )
                    .await;
                self.sessions
                    .interrupt_remote_session(&a.session_id, "private room access revoked");
                let _ = self
                    .send_to_node(
                        &node_id,
                        WsNodeHubFrame::RevokeAssignment {
                            assignment_id: a.assignment_id,
                            lease_epoch: a.lease_epoch,
                            reason: "private room access revoked".into(),
                        },
                    )
                    .await;
            }
        }
        self.publish_pool_overlay().await;

        let st = self.state.lock().unwrap();
        let active = count_active_assignments(&st, &node_id);
        let live_status = st.live.get(&node_id).map(|l| l.status);
        Ok(updated.to_summary(live_status, active))
    }

    async fn enforce_revocation(&self, node_id: &NodeId) {
        self.transfers.invalidate_for_node(node_id);
        let (cancel, revoked_assignments) = {
            let mut st = self.state.lock().unwrap();
            st.revoked_nodes.insert(node_id.clone());
            let cancel = st.live.remove(node_id).map(|l| l.cancel);
            st.offline_inventory.remove(node_id);

            let mut revoked = Vec::new();
            st.assignments.retain(|_, a| {
                if &a.node_id == node_id {
                    revoked.push(a.clone());
                    false
                } else {
                    true
                }
            });
            st.pending_rpcs.retain(|_, (nid, _)| nid != node_id);
            let mut ack_waiters = Vec::new();
            let ack_keys: Vec<(String, u64)> = st
                .pending_acks
                .iter()
                .filter(|(_, (nid, _))| nid == node_id)
                .map(|(k, _)| k.clone())
                .collect();
            for k in ack_keys {
                if let Some((_, tx)) = st.pending_acks.remove(&k) {
                    ack_waiters.push(tx);
                }
            }
            for tx in ack_waiters {
                let _ = tx.send(AssignmentAckOutcome {
                    slot_id: None,
                    ok: false,
                    error: Some("node revoked".into()),
                    missing_base: None,
                });
            }
            (cancel, revoked)
        };
        if let Some(c) = cancel {
            c.cancel();
        }
        let now = now_ms();
        for a in revoked_assignments {
            let _ = self
                .store
                .node_update_assignment_state(a.assignment_id, a.lease_epoch, "revoked".into(), now)
                .await;
        }
        self.sessions
            .interrupt_remote_sessions_for_node(node_id, "node revoked");
    }

    /// Recompute and push the merged remote overlay into `PoolRuntime`.
    pub async fn publish_pool_overlay(&self) {
        let Ok(records) = self.store.node_list().await else {
            return;
        };
        let overlay = {
            let st = self.state.lock().unwrap();
            let nodes = build_node_summaries(&records, &st);
            let mut node_repos = Vec::new();
            for rec in &records {
                if rec.is_revoked() {
                    continue;
                }
                if let Some(live) = st.live.get(&rec.node_id) {
                    node_repos.push(RemoteNodeInventoryView {
                        node_id: rec.node_id.clone(),
                        node_name: live.name.clone(),
                        status: live.status,
                        labels: live.labels.clone(),
                        allowed_repos: rec.allowed_repos.clone(),
                        repos: live.repos.clone(),
                    });
                } else if let Some(cached) = st.offline_inventory.get(&rec.node_id) {
                    node_repos.push(RemoteNodeInventoryView {
                        node_id: rec.node_id.clone(),
                        node_name: rec.name.clone(),
                        status: NodeHealth::Offline,
                        labels: rec.labels.clone(),
                        allowed_repos: rec.allowed_repos.clone(),
                        repos: cached.clone(),
                    });
                }
            }
            RemotePoolOverlay { nodes, node_repos }
        };
        self.sessions.pool().update_remote_overlay(overlay);
    }

    /// Handle one upgraded `/v2/node` WebSocket stream from initial handshake through teardown.
    pub async fn handle_ws_connection<S>(
        self: Arc<Self>,
        mut ws: WebSocketStream<S>,
        shutdown: CancellationToken,
    ) where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let auth_res = tokio::time::timeout(
            self.timings.handshake_timeout,
            self.perform_handshake(&mut ws),
        )
        .await;
        let Ok(Ok(authed)) = auth_res else {
            let _ = ws.close(None).await;
            return;
        };

        let node_id = authed.record.node_id.clone();
        let conn_id = authed.conn_id.clone();
        let conn_cancel = shutdown.child_token();
        let (out_tx, mut out_rx) = mpsc::channel::<WsNodeHubFrame>(NODE_OUTBOUND_CHANNEL_CAP);

        // Re-verify revocation and key_version immediately before registering live connection
        // to close TOCTOU races with concurrent revocation or key rotation during handshake.
        let Ok(Some(fresh_rec)) = self.store.node_get(node_id.clone()).await else {
            let _ = ws.close(None).await;
            return;
        };
        if fresh_rec.is_revoked() || fresh_rec.key_version != authed.record.key_version {
            let _ = ws.close(None).await;
            return;
        }

        // Compute assignment reconciliation and register live connection (replacing any prior live conn).
        let Some((reconcile, replaced_cancel, missing_assignments)) = ({
            let mut st = self.state.lock().unwrap();
            if st.revoked_nodes.contains(&node_id)
                || st
                    .key_versions
                    .get(&node_id)
                    .is_some_and(|&v| v != authed.record.key_version)
            {
                None
            } else {
                st.key_versions
                    .insert(node_id.clone(), authed.record.key_version);
                let replaced = st.live.remove(&node_id).map(|old| old.cancel);
                st.offline_inventory.remove(&node_id);

                let mut actions = Vec::new();
                let mut seen_reported = HashSet::new();
                for rep in &authed.active_assignments {
                    seen_reported.insert(rep.assignment_id.clone());
                    let matched = st.assignments.get(&rep.assignment_id).and_then(|a| {
                        (a.node_id == node_id && a.lease_epoch == rep.lease_epoch)
                            .then(|| (a.session_id.clone(), a.pending_boot_grace))
                    });
                    if let Some((session_id, was_boot_grace)) = matched {
                        if let Some(last_acked_event_seq) =
                            self.sessions.resume_reconciled_remote_session(
                                &session_id,
                                &node_id,
                                &rep.assignment_id,
                                rep.lease_epoch,
                                was_boot_grace,
                            )
                        {
                            if let Some(a) = st.assignments.get_mut(&rep.assignment_id) {
                                a.pending_boot_grace = false;
                            }
                            actions.push(ReconcileAction::Keep {
                                assignment_id: rep.assignment_id.clone(),
                                lease_epoch: rep.lease_epoch,
                                last_acked_event_seq,
                            });
                            continue;
                        }
                        // Session is already Interrupted (not from boot grace) or terminal: remove & revoke.
                        st.assignments.remove(&rep.assignment_id);
                    }
                    actions.push(ReconcileAction::Revoke {
                        assignment_id: rep.assignment_id.clone(),
                        lease_epoch: rep.lease_epoch,
                        reason: "assignment unknown or lease_epoch fenced".into(),
                    });
                }

                // Interrupt & fence any Hub assignments for this node that the reconnected node did
                // NOT report as still running (e.g. after a worker reboot).
                let mut missing = Vec::new();
                st.assignments.retain(|id, a| {
                    if a.node_id == node_id && !seen_reported.contains(id) {
                        missing.push(a.clone());
                        false
                    } else {
                        true
                    }
                });

                let labels = if authed.capabilities.labels.is_empty() {
                    fresh_rec.labels.clone()
                } else {
                    authed.capabilities.labels.clone()
                };
                st.live.insert(
                    node_id.clone(),
                    LiveNode {
                        conn_id: conn_id.clone(),
                        name: fresh_rec.name.clone(),
                        status: NodeHealth::Online,
                        key_version: fresh_rec.key_version,
                        rotation_nonce: authed.hub_nonce,
                        capabilities: authed.capabilities.clone(),
                        labels,
                        allow_private_rooms: fresh_rec.allow_private_rooms,
                        allowed_repos: fresh_rec.allowed_repos.clone(),
                        repos: authed.repos.clone(),
                        tx: out_tx.clone(),
                        cancel: conn_cancel.clone(),
                        control_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_CONTROL_CALLS)),
                        last_seen_ms: now_ms(),
                    },
                );
                Some((actions, replaced, missing))
            }
        }) else {
            let _ = ws.close(None).await;
            return;
        };

        if let Some(old_cancel) = replaced_cancel {
            old_cancel.cancel();
        }
        if !missing_assignments.is_empty() {
            let now = now_ms();
            for a in missing_assignments {
                let _ = self
                    .store
                    .node_update_assignment_state(
                        a.assignment_id,
                        a.lease_epoch,
                        "interrupted".into(),
                        now,
                    )
                    .await;
                self.sessions.interrupt_remote_session(
                    &a.session_id,
                    "assignment missing after node reconnect",
                );
            }
        }

        let ready_frame = WsNodeHubFrame::Ready {
            epoch: self.store.daemon_epoch_id().to_owned(),
            hub_time_ms: now_ms(),
            policy: NodePolicySummary {
                allow_private_rooms: fresh_rec.allow_private_rooms,
                allowed_repos: fresh_rec.allowed_repos.clone(),
                max_concurrent_sessions: None,
            },
            reconcile,
        };
        if out_tx.try_send(ready_frame).is_err() {
            self.handle_disconnect(&node_id, &conn_id, shutdown.is_cancelled())
                .await;
            return;
        }
        self.publish_pool_overlay().await;

        // Split WS into dedicated writer + reader tasks so a stalled TCP reader can never
        // freeze revocation, heartbeats, or cause single-task self-deadlock on outbound frames.
        let (mut ws_sink, mut ws_stream) = ws.split();
        let (pong_tx, mut pong_rx) = mpsc::channel::<bytes::Bytes>(16);
        let writer_cancel = conn_cancel.clone();
        let writer_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = writer_cancel.cancelled() => {
                        let _ = tokio::time::timeout(Duration::from_millis(500), ws_sink.close()).await;
                        break;
                    }
                    maybe_pong = pong_rx.recv() => {
                        let Some(payload) = maybe_pong else { break };
                        let send_fut = ws_sink.send(Message::Pong(payload));
                        let ok = tokio::select! {
                            biased;
                            _ = writer_cancel.cancelled() => false,
                            res = tokio::time::timeout(WS_WRITE_TIMEOUT, send_fut) => matches!(res, Ok(Ok(()))),
                        };
                        if !ok {
                            writer_cancel.cancel();
                            break;
                        }
                    }
                    maybe_out = out_rx.recv() => {
                        let Some(frame) = maybe_out else { break };
                        let Ok(text) = serde_json::to_string(&frame) else {
                            writer_cancel.cancel();
                            break;
                        };
                        let send_fut = ws_sink.send(Message::Text(text.into()));
                        let ok = tokio::select! {
                            biased;
                            _ = writer_cancel.cancelled() => false,
                            res = tokio::time::timeout(WS_WRITE_TIMEOUT, send_fut) => matches!(res, Ok(Ok(()))),
                        };
                        if !ok {
                            writer_cancel.cancel();
                            break;
                        }
                    }
                }
            }
        });

        let mut ping_tick = tokio::time::interval(self.timings.ping_interval);
        ping_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ping_tick.tick().await;
        let mut last_pong = Instant::now();

        loop {
            tokio::select! {
                biased;
                _ = conn_cancel.cancelled() => break,
                _ = ping_tick.tick() => {
                    let elapsed = last_pong.elapsed();
                    if elapsed >= self.timings.offline_after {
                        conn_cancel.cancel();
                        break;
                    }
                    if elapsed >= self.timings.degraded_after {
                        let changed = {
                            let mut st = self.state.lock().unwrap();
                            if let Some(live) = st.live.get_mut(&node_id) {
                                if live.conn_id == conn_id && live.status == NodeHealth::Online {
                                    live.status = NodeHealth::Degraded;
                                    true
                                } else {
                                    false
                                }
                            } else {
                                false
                            }
                        };
                        if changed {
                            self.publish_pool_overlay().await;
                        }
                    }
                    if out_tx.try_send(WsNodeHubFrame::Ping { ts_ms: now_ms() }).is_err() {
                        conn_cancel.cancel();
                        break;
                    }
                }
                maybe_in = ws_stream.next() => {
                    let Some(msg_res) = maybe_in else { break };
                    let Ok(msg) = msg_res else { break };
                    match msg {
                        Message::Text(text) => {
                            let Ok(frame) = serde_json::from_str::<WsNodeClientFrame>(&text) else {
                                break;
                            };
                            if matches!(frame, WsNodeClientFrame::Pong { .. }) {
                                last_pong = Instant::now();
                                let restored = {
                                    let mut st = self.state.lock().unwrap();
                                    if let Some(live) = st.live.get_mut(&node_id) {
                                        if live.conn_id == conn_id {
                                            live.last_seen_ms = now_ms();
                                            if live.status == NodeHealth::Degraded {
                                                live.status = NodeHealth::Online;
                                                true
                                            } else {
                                                false
                                            }
                                        } else {
                                            false
                                        }
                                    } else {
                                        false
                                    }
                                };
                                if restored {
                                    self.publish_pool_overlay().await;
                                }
                                continue;
                            }
                            if !self.handle_client_frame(&node_id, &conn_id, &out_tx, frame).await {
                                break;
                            }
                        }
                        Message::Ping(payload) => {
                            if pong_tx.try_send(payload).is_err() {
                                break;
                            }
                        }
                        Message::Pong(_) => {
                            last_pong = Instant::now();
                        }
                        Message::Close(_) => break,
                        Message::Binary(_) | Message::Frame(_) => break,
                    }
                }
            }
        }

        conn_cancel.cancel();
        let _ = writer_task.await;
        self.handle_disconnect(&node_id, &conn_id, shutdown.is_cancelled())
            .await;
    }

    async fn perform_handshake<S>(
        &self,
        ws: &mut WebSocketStream<S>,
    ) -> Result<AuthenticatedHandshake, String>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let first = recv_client_frame(ws).await?;
        let hub_id = self.hub_keypair.hub_id();

        let (record, client_nonce, expected_pk) = match first {
            WsNodeClientFrame::Enroll {
                protocol,
                auth_alg,
                token_secret,
                node_name,
                ed25519_pk,
                mldsa65_pk,
                client_nonce,
                ed25519_sig,
                mldsa65_sig,
            } => {
                if protocol != PROTOCOL_V2 || auth_alg != AUTH_ALGORITHM {
                    return Err("unsupported protocol or auth algorithm".into());
                }
                let secret = decode_b64_32(&token_secret)?;
                let c_nonce = decode_b64_32(&client_nonce)?;
                let node_pk = HybridPublicKey {
                    ed25519_pk: decode_b64_vec(&ed25519_pk)?,
                    mldsa65_pk: decode_b64_vec(&mldsa65_pk)?,
                };
                node_pk.validate().map_err(|e| e.to_string())?;
                let enroll_sig = HybridSignature {
                    ed25519_sig: decode_b64_vec(&ed25519_sig)?,
                    mldsa65_sig: decode_b64_vec(&mldsa65_sig)?,
                };
                let token_hash = hash_enrollment_secret(&secret);
                let t_enroll = transcript_enroll(
                    &hub_id,
                    &self.hub_tls_sha256,
                    &token_hash,
                    &node_name,
                    &node_pk,
                    &c_nonce,
                );
                // Verify Node's hybrid signature BEFORE consuming the single-use token.
                verify_hybrid(&node_pk, &t_enroll, &enroll_sig).map_err(|e| e.to_string())?;

                let record = self
                    .store
                    .node_consume_enrollment_token(
                        token_hash,
                        now_ms(),
                        EnrollNodeInput {
                            node_id: node_pk.node_id(),
                            requested_name: node_name,
                            ed25519_pk: node_pk.ed25519_pk.clone(),
                            mldsa65_pk: node_pk.mldsa65_pk.clone(),
                            labels: Vec::new(),
                            capabilities: NodeCapabilities::default(),
                        },
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                (record, c_nonce, node_pk)
            }
            WsNodeClientFrame::Hello {
                protocol,
                auth_alg,
                node_id,
                client_nonce,
            } => {
                if protocol != PROTOCOL_V2 || auth_alg != AUTH_ALGORITHM {
                    return Err("unsupported protocol or auth algorithm".into());
                }
                let c_nonce = decode_b64_32(&client_nonce)?;
                let record = self
                    .store
                    .node_get(node_id)
                    .await
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| "unknown node".to_owned())?;
                if record.is_revoked() {
                    return Err("node is revoked".into());
                }
                // Always verify against the stored PKs (post-rotation node_id stays fixed!).
                let stored_pk = HybridPublicKey {
                    ed25519_pk: record.ed25519_pk.clone(),
                    mldsa65_pk: record.mldsa65_pk.clone(),
                };
                stored_pk.validate().map_err(|e| e.to_string())?;
                (record, c_nonce, stored_pk)
            }
            _ => return Err("expected Hello or Enroll as first frame".into()),
        };

        let hub_nonce = random_bytes_32().map_err(|e| e.to_string())?;
        let conn_id = uuid::Uuid::new_v4().to_string();
        let t_hub = transcript_hub_challenge(
            &hub_id,
            &record.node_id,
            &self.hub_tls_sha256,
            &client_nonce,
            &hub_nonce,
            &conn_id,
        );
        let hub_sig = self.hub_keypair.sign(&t_hub).map_err(|e| e.to_string())?;
        send_ws_frame(
            ws,
            &WsNodeHubFrame::Challenge {
                hub_id: hub_id.clone(),
                hub_nonce: URL_SAFE_NO_PAD.encode(hub_nonce),
                conn_id: conn_id.clone(),
                hub_ed25519_sig: URL_SAFE_NO_PAD.encode(&hub_sig.ed25519_sig),
                hub_mldsa65_sig: URL_SAFE_NO_PAD.encode(&hub_sig.mldsa65_sig),
            },
        )
        .await?;

        let auth_frame = recv_client_frame(ws).await?;
        let WsNodeClientFrame::Authenticate {
            ed25519_sig,
            mldsa65_sig,
            capabilities,
            repos,
            active_assignments,
        } = auth_frame
        else {
            return Err("expected Authenticate after Challenge".into());
        };

        let node_sig = HybridSignature {
            ed25519_sig: decode_b64_vec(&ed25519_sig)?,
            mldsa65_sig: decode_b64_vec(&mldsa65_sig)?,
        };
        let t_node = transcript_node_auth(
            &hub_id,
            &record.node_id,
            &self.hub_tls_sha256,
            &client_nonce,
            &hub_nonce,
            &conn_id,
        );
        verify_hybrid(&expected_pk, &t_node, &node_sig).map_err(|e| e.to_string())?;

        // Re-check revocation and persist updated capabilities/last_seen.
        let updated_record = self
            .store
            .node_update_capabilities(record.node_id.clone(), now_ms(), capabilities.clone())
            .await
            .map_err(|e| e.to_string())?;

        Ok(AuthenticatedHandshake {
            record: updated_record,
            conn_id,
            hub_nonce,
            capabilities,
            repos,
            active_assignments,
        })
    }

    /// Returns `false` if the connection should be closed.
    async fn handle_client_frame(
        self: &Arc<Self>,
        node_id: &NodeId,
        conn_id: &str,
        out_tx: &mpsc::Sender<WsNodeHubFrame>,
        frame: WsNodeClientFrame,
    ) -> bool {
        match frame {
            WsNodeClientFrame::Hello { .. }
            | WsNodeClientFrame::Enroll { .. }
            | WsNodeClientFrame::Authenticate { .. } => false,
            WsNodeClientFrame::Pong { .. } => true,
            WsNodeClientFrame::RotateKey {
                new_ed25519_pk,
                new_mldsa65_pk,
                challenge_nonce,
                old_ed25519_sig,
                old_mldsa65_sig,
                new_ed25519_sig,
                new_mldsa65_sig,
            } => {
                let res = self
                    .handle_rotate_key(
                        node_id,
                        conn_id,
                        &new_ed25519_pk,
                        &new_mldsa65_pk,
                        &challenge_nonce,
                        &old_ed25519_sig,
                        &old_mldsa65_sig,
                        &new_ed25519_sig,
                        &new_mldsa65_sig,
                    )
                    .await;
                let (ok, error) = match res {
                    Ok(()) => (true, None),
                    Err(e) => (false, Some(e)),
                };
                out_tx
                    .try_send(WsNodeHubFrame::ControlResponse {
                        call_id: "rotate_key".into(),
                        ok,
                        value: None,
                        error,
                    })
                    .is_ok()
            }
            WsNodeClientFrame::InventoryUpdated { repos } => {
                {
                    let mut st = self.state.lock().unwrap();
                    if let Some(live) = st.live.get_mut(node_id) {
                        if live.conn_id == conn_id {
                            live.repos = repos;
                            live.last_seen_ms = now_ms();
                        }
                    }
                }
                self.publish_pool_overlay().await;
                true
            }
            WsNodeClientFrame::AssignmentAck {
                assignment_id,
                lease_epoch,
                slot_id,
                ok,
                error,
                missing_base,
            } => {
                let tx = {
                    let mut st = self.state.lock().unwrap();
                    let belongs = st
                        .assignments
                        .get(&assignment_id)
                        .is_some_and(|a| &a.node_id == node_id && a.lease_epoch == lease_epoch);
                    if !belongs {
                        return true;
                    }
                    if ok {
                        if let Some(a) = st.assignments.get_mut(&assignment_id) {
                            a.slot_id = slot_id.clone();
                        }
                    }
                    st.pending_acks
                        .remove(&(assignment_id, lease_epoch))
                        .map(|(_, tx)| tx)
                };
                if let Some(tx) = tx {
                    let _ = tx.send(AssignmentAckOutcome {
                        slot_id,
                        ok,
                        error,
                        missing_base,
                    });
                }
                true
            }
            WsNodeClientFrame::RpcResult {
                req_id,
                ok,
                value,
                error,
            } => {
                let tx = {
                    let mut st = self.state.lock().unwrap();
                    if st
                        .pending_rpcs
                        .get(&req_id)
                        .is_some_and(|(owner, _)| owner == node_id)
                    {
                        st.pending_rpcs.remove(&req_id).map(|(_, tx)| tx)
                    } else {
                        None
                    }
                };
                if let Some(tx) = tx {
                    let res = if ok {
                        Ok(value)
                    } else {
                        Err(error.unwrap_or_else(|| "remote slot RPC failed".into()))
                    };
                    let _ = tx.send(res);
                }
                true
            }
            WsNodeClientFrame::SessionEvent {
                assignment_id,
                lease_epoch,
                event_seq,
                turn_seq,
                event,
            } => {
                let allow_private = {
                    let st = self.state.lock().unwrap();
                    let allowed = st
                        .assignments
                        .get(&assignment_id)
                        .is_some_and(|a| &a.node_id == node_id && a.lease_epoch == lease_epoch);
                    if !allowed {
                        return true;
                    }
                    st.live
                        .get(node_id)
                        .map(|l| l.allow_private_rooms)
                        .unwrap_or(false)
                };
                if let Ok(true) = self.sessions.apply_remote_session_event(
                    &assignment_id,
                    lease_epoch,
                    node_id,
                    allow_private,
                    event_seq,
                    turn_seq,
                    event,
                ) {
                    let _ = self
                        .store
                        .node_update_assignment_last_event_seq(
                            assignment_id,
                            lease_epoch,
                            event_seq,
                            now_ms(),
                        )
                        .await;
                }
                true
            }
            WsNodeClientFrame::ControlToolsRequest {
                call_id,
                assignment_id,
                lease_epoch,
                disabled_namespaces,
            } => {
                let permit = {
                    let st = self.state.lock().unwrap();
                    st.live
                        .get(node_id)
                        .filter(|l| l.conn_id == conn_id)
                        .and_then(|l| Arc::clone(&l.control_sem).try_acquire_owned().ok())
                };
                let Some(permit) = permit else {
                    return out_tx
                        .try_send(WsNodeHubFrame::ControlResponse {
                            call_id,
                            ok: false,
                            value: None,
                            error: Some("too many concurrent control requests".into()),
                        })
                        .is_ok();
                };
                let hub = Arc::clone(self);
                let nid = node_id.clone();
                let tx = out_tx.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let resp = hub
                        .handle_control_tools(
                            &nid,
                            &assignment_id,
                            lease_epoch,
                            disabled_namespaces,
                        )
                        .await;
                    let frame = match resp {
                        Ok(val) => WsNodeHubFrame::ControlResponse {
                            call_id,
                            ok: true,
                            value: Some(val),
                            error: None,
                        },
                        Err(err) => WsNodeHubFrame::ControlResponse {
                            call_id,
                            ok: false,
                            value: None,
                            error: Some(err),
                        },
                    };
                    let _ = tokio::time::timeout(OUTBOUND_SEND_TIMEOUT, tx.send(frame)).await;
                });
                true
            }
            WsNodeClientFrame::ControlCallRequest {
                call_id,
                assignment_id,
                lease_epoch,
                disabled_namespaces,
                tool,
                arguments,
            } => {
                let permit = {
                    let st = self.state.lock().unwrap();
                    st.live
                        .get(node_id)
                        .filter(|l| l.conn_id == conn_id)
                        .and_then(|l| Arc::clone(&l.control_sem).try_acquire_owned().ok())
                };
                let Some(permit) = permit else {
                    return out_tx
                        .try_send(WsNodeHubFrame::ControlResponse {
                            call_id,
                            ok: false,
                            value: None,
                            error: Some("too many concurrent control requests".into()),
                        })
                        .is_ok();
                };
                let hub = Arc::clone(self);
                let nid = node_id.clone();
                let tx = out_tx.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let resp = hub
                        .handle_control_call(
                            &nid,
                            &assignment_id,
                            lease_epoch,
                            disabled_namespaces,
                            &tool,
                            arguments,
                        )
                        .await;
                    let frame = match resp {
                        Ok(val) => WsNodeHubFrame::ControlResponse {
                            call_id,
                            ok: true,
                            value: Some(val),
                            error: None,
                        },
                        Err(err) => WsNodeHubFrame::ControlResponse {
                            call_id,
                            ok: false,
                            value: None,
                            error: Some(err),
                        },
                    };
                    let _ = tokio::time::timeout(OUTBOUND_SEND_TIMEOUT, tx.send(frame)).await;
                });
                true
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_rotate_key(
        &self,
        node_id: &NodeId,
        conn_id: &str,
        new_ed25519_pk: &str,
        new_mldsa65_pk: &str,
        challenge_nonce: &str,
        old_ed25519_sig: &str,
        old_mldsa65_sig: &str,
        new_ed25519_sig: &str,
        new_mldsa65_sig: &str,
    ) -> Result<(), String> {
        let nonce = decode_b64_32(challenge_nonce)?;
        let expected_nonce = {
            let st = self.state.lock().unwrap();
            st.live
                .get(node_id)
                .filter(|l| l.conn_id == conn_id)
                .map(|l| l.rotation_nonce)
                .ok_or_else(|| "node connection is not active".to_owned())?
        };
        if constant_time::verify_slices_are_equal(&nonce, &expected_nonce).is_err() {
            return Err("key rotation challenge_nonce does not match live connection".into());
        }

        let current = self
            .store
            .node_get(node_id.clone())
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "unknown node".to_owned())?;
        if current.is_revoked() {
            return Err("node is revoked".into());
        }
        let old_pk = HybridPublicKey {
            ed25519_pk: current.ed25519_pk.clone(),
            mldsa65_pk: current.mldsa65_pk.clone(),
        };
        let new_pk = HybridPublicKey {
            ed25519_pk: decode_b64_vec(new_ed25519_pk)?,
            mldsa65_pk: decode_b64_vec(new_mldsa65_pk)?,
        };
        new_pk.validate().map_err(|e| e.to_string())?;
        let proof = KeyRotationProof {
            old_sig: HybridSignature {
                ed25519_sig: decode_b64_vec(old_ed25519_sig)?,
                mldsa65_sig: decode_b64_vec(old_mldsa65_sig)?,
            },
            new_sig: HybridSignature {
                ed25519_sig: decode_b64_vec(new_ed25519_sig)?,
                mldsa65_sig: decode_b64_vec(new_mldsa65_sig)?,
            },
        };
        let t = transcript_rotate(
            &self.hub_keypair.hub_id(),
            node_id,
            &self.hub_tls_sha256,
            current.key_version + 1,
            &old_pk,
            &new_pk,
            &nonce,
        );
        verify_rotation(&old_pk, &new_pk, &t, &proof).map_err(|e| e.to_string())?;
        let updated = self
            .store
            .node_rotate_keys(
                node_id.clone(),
                current.key_version,
                new_pk.ed25519_pk,
                new_pk.mldsa65_pk,
                now_ms(),
            )
            .await
            .map_err(|e| e.to_string())?;

        // Rotate/invalidate the live connection's challenge nonce and track updated key_version
        // so the proof can never be replayed on this connection or across concurrent handshakes.
        let next_nonce = random_bytes_32().map_err(|e| e.to_string())?;
        let mut st = self.state.lock().unwrap();
        st.key_versions.insert(node_id.clone(), updated.key_version);
        if let Some(live) = st.live.get_mut(node_id) {
            if live.conn_id == conn_id {
                live.rotation_nonce = next_nonce;
                live.key_version = updated.key_version;
            }
        }
        Ok(())
    }

    async fn resolve_remote_control(
        &self,
        node_id: &NodeId,
        assignment_id: &str,
        lease_epoch: u64,
        disabled_namespaces: Vec<String>,
    ) -> Result<(ControlTools, bool), String> {
        let session_id = {
            let st = self.state.lock().unwrap();
            let a = st
                .assignments
                .get(assignment_id)
                .ok_or_else(|| "Unknown or inactive remote assignment".to_owned())?;
            if &a.node_id != node_id || a.lease_epoch != lease_epoch {
                return Err(
                    "Assignment does not belong to this node or lease_epoch is stale".into(),
                );
            }
            a.session_id.clone()
        };

        // Re-check node revocation and live private-room policy on EVERY call!
        let rec = self
            .store
            .node_get(node_id.clone())
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "Unknown node".to_owned())?;
        if rec.is_revoked() {
            return Err("Node is revoked".into());
        }

        // Enforce Hub-authoritative disabled_namespaces (add-only union with client request).
        let mut effective_disabled = self.hub_disabled_namespaces.clone();
        for ns in disabled_namespaces {
            if !effective_disabled.contains(&ns) {
                effective_disabled.push(ns);
            }
        }

        let (ctx, role, channel_id) = self.sessions.control_context_for_remote_session(
            &self.catalog,
            &session_id,
            effective_disabled,
        )?;

        if !rec.allow_private_rooms {
            let comms = self.sessions.comms();
            if channel_id
                .as_deref()
                .is_some_and(|ch| comms.channel_is_member_only(ch))
                || comms.with_private_membership(&session_id, |has_priv| has_priv)
            {
                return Err("Node is not authorized for private rooms".into());
            }
        }

        Ok((
            ControlTools::resolve_for_context(&self.sessions, &self.catalog, ctx, role, None),
            rec.allow_private_rooms,
        ))
    }

    async fn handle_control_tools(
        &self,
        node_id: &NodeId,
        assignment_id: &str,
        lease_epoch: u64,
        disabled_namespaces: Vec<String>,
    ) -> Result<Value, String> {
        let (tools, _) = self
            .resolve_remote_control(node_id, assignment_id, lease_epoch, disabled_namespaces)
            .await?;
        serde_json::to_value(tools.specs()).map_err(|e| e.to_string())
    }

    async fn handle_control_call(
        &self,
        node_id: &NodeId,
        assignment_id: &str,
        lease_epoch: u64,
        disabled_namespaces: Vec<String>,
        tool: &str,
        arguments: Value,
    ) -> Result<Value, String> {
        let (tools, allow_private_rooms) = self
            .resolve_remote_control(node_id, assignment_id, lease_epoch, disabled_namespaces)
            .await?;
        if !allow_private_rooms {
            let comms = self.sessions.comms();
            for key in ["channel", "channel_id", "channelId"] {
                if let Some(arg_ch) = arguments.get(key).and_then(|v| v.as_str()) {
                    if comms.channel_is_member_only(arg_ch) {
                        return Err("Node is not authorized for private rooms".into());
                    }
                }
            }
            let action = arguments.get("action").and_then(|v| v.as_str());
            let requests_private_vis = arguments
                .get("visibility")
                .and_then(|v| v.as_str())
                .is_some_and(|v| v.eq_ignore_ascii_case("private"));
            let requests_dm = arguments
                .get("to")
                .and_then(|v| v.as_str())
                .is_some_and(|s| !s.trim().is_empty());
            let is_open =
                tool == "channels/open" || (tool == "cant_channels" && action == Some("open"));
            let is_update =
                tool == "channels/update" || (tool == "cant_channels" && action == Some("update"));
            if (is_open && (requests_private_vis || requests_dm))
                || (is_update && requests_private_vis)
            {
                return Err("Node is not authorized for private rooms".into());
            }
        }
        let (val, _rollback) = tools.call(tool, arguments).await?;
        Ok(val)
    }

    async fn handle_disconnect(&self, node_id: &NodeId, conn_id: &str, hub_shutting_down: bool) {
        let (was_current, interrupted_assignments) = {
            let mut st = self.state.lock().unwrap();
            let is_current = st
                .live
                .get(node_id)
                .is_some_and(|live| live.conn_id == conn_id);
            if !is_current {
                return;
            }
            if let Some(old) = st.live.remove(node_id) {
                st.offline_inventory.insert(node_id.clone(), old.repos);
            }
            st.pending_rpcs.retain(|_, (nid, _)| nid != node_id);
            let ack_keys: Vec<(String, u64)> = st
                .pending_acks
                .iter()
                .filter(|(_, (nid, _))| nid == node_id)
                .map(|(k, _)| k.clone())
                .collect();
            for k in ack_keys {
                if let Some((_, tx)) = st.pending_acks.remove(&k) {
                    let _ = tx.send(AssignmentAckOutcome {
                        slot_id: None,
                        ok: false,
                        error: Some("node disconnected".into()),
                        missing_base: None,
                    });
                }
            }
            let mut interrupted = Vec::new();
            if !hub_shutting_down {
                st.assignments.retain(|_, a| {
                    if &a.node_id == node_id {
                        interrupted.push(a.clone());
                        false
                    } else {
                        true
                    }
                });
            }
            (true, interrupted)
        };
        if was_current && !hub_shutting_down {
            let now = now_ms();
            for a in interrupted_assignments {
                let _ = self
                    .store
                    .node_update_assignment_state(
                        a.assignment_id,
                        a.lease_epoch,
                        "interrupted".into(),
                        now,
                    )
                    .await;
            }
            self.sessions
                .interrupt_remote_sessions_for_node(node_id, "node offline");
            self.publish_pool_overlay().await;
        }
    }

    /// Send a control-plane frame to a currently connected node with a bounded enqueue timeout.
    pub async fn send_to_node(
        &self,
        node_id: &NodeId,
        frame: WsNodeHubFrame,
    ) -> Result<(), String> {
        let tx = {
            let st = self.state.lock().unwrap();
            st.live
                .get(node_id)
                .map(|l| l.tx.clone())
                .ok_or_else(|| format!("Node '{node_id}' is offline"))?
        };
        match tokio::time::timeout(OUTBOUND_SEND_TIMEOUT, tx.send(frame)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => Err(format!("Node '{node_id}' disconnected")),
            Err(_) => Err(format!("Node '{node_id}' outbound queue full")),
        }
    }

    /// Execute a request/response RPC (`SlotDiff`, `SlotReadFile`, `SlotReset`, `SlotRefresh`, etc.).
    async fn node_rpc(
        &self,
        node_id: &NodeId,
        req_id: String,
        frame: WsNodeHubFrame,
        timeout: Duration,
    ) -> Result<Option<Value>, String> {
        let (tx, rx) = oneshot::channel();
        let out_tx = {
            let mut st = self.state.lock().unwrap();
            let out = st
                .live
                .get(node_id)
                .map(|l| l.tx.clone())
                .ok_or_else(|| format!("Node '{node_id}' is offline"))?;
            st.pending_rpcs
                .insert(req_id.clone(), (node_id.clone(), tx));
            out
        };
        match tokio::time::timeout(OUTBOUND_SEND_TIMEOUT, out_tx.send(frame)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                self.state.lock().unwrap().pending_rpcs.remove(&req_id);
                return Err(format!("Node '{node_id}' disconnected"));
            }
            Err(_) => {
                self.state.lock().unwrap().pending_rpcs.remove(&req_id);
                return Err(format!("Node '{node_id}' outbound queue full"));
            }
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(format!("Node '{node_id}' disconnected during RPC")),
            Err(_) => {
                self.state.lock().unwrap().pending_rpcs.remove(&req_id);
                Err(format!("Node '{node_id}' RPC timed out"))
            }
        }
    }

    // -------------------------------------------------------------------------
    // Remote Slot Operations (workspaces.{diff, read_file, reset, refresh, land})
    // -------------------------------------------------------------------------

    pub async fn remote_slot_diff(
        &self,
        node_id: &NodeId,
        slot: &SlotSummary,
        max_bytes: Option<u64>,
    ) -> Result<PoolReply, PoolFailure> {
        let cap = max_bytes.unwrap_or(128 * 1024).clamp(1024, 4 * 1024 * 1024) as u32;
        let base_rev = slot
            .base_rev
            .clone()
            .unwrap_or_else(|| Revision(String::new()));
        let req_id = format!("rpc_{}", uuid::Uuid::new_v4().simple());
        let val = self
            .node_rpc(
                node_id,
                req_id.clone(),
                WsNodeHubFrame::SlotDiff {
                    req_id,
                    slot_id: slot.id.clone(),
                    base_rev,
                    max_bytes: cap,
                },
                self.timings.rpc_timeout,
            )
            .await
            .map_err(|msg| PoolFailure::with_detail(PoolError::RecoveryRequired, msg))?;
        let Some(v) = val else {
            return Err(PoolFailure::with_detail(
                PoolError::RecoveryRequired,
                "remote node returned empty diff payload",
            ));
        };
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct WireDiff {
            slot_id: Option<SlotId>,
            base_ref: String,
            base_rev: Option<Revision>,
            head_rev: Option<Revision>,
            stat: String,
            diff: String,
            truncated: bool,
        }
        let parsed: WireDiff = serde_json::from_value(v)
            .map_err(|e| PoolFailure::with_detail(PoolError::RecoveryRequired, e.to_string()))?;
        Ok(PoolReply::Diff {
            slot_id: parsed.slot_id.unwrap_or_else(|| slot.id.clone()),
            base_ref: parsed.base_ref,
            base_rev: parsed.base_rev,
            head_rev: parsed.head_rev,
            stat: parsed.stat,
            diff: parsed.diff,
            truncated: parsed.truncated,
        })
    }

    pub async fn remote_slot_read_file(
        &self,
        node_id: &NodeId,
        slot_id: SlotId,
        rel_path: String,
        offset: Option<u32>,
        limit: Option<u32>,
    ) -> Result<PoolReply, PoolFailure> {
        let req_id = format!("rpc_{}", uuid::Uuid::new_v4().simple());
        let val = self
            .node_rpc(
                node_id,
                req_id.clone(),
                WsNodeHubFrame::SlotReadFile {
                    req_id,
                    slot_id,
                    rel_path,
                    offset,
                    limit,
                },
                self.timings.rpc_timeout,
            )
            .await
            .map_err(|msg| PoolFailure::with_detail(PoolError::Unsafe, msg))?;
        let Some(v) = val else {
            return Err(PoolFailure::with_detail(
                PoolError::RecoveryRequired,
                "remote node returned empty file payload",
            ));
        };
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct WireFile {
            content: String,
            truncated: bool,
            total_lines: u32,
        }
        let parsed: WireFile = serde_json::from_value(v)
            .map_err(|e| PoolFailure::with_detail(PoolError::RecoveryRequired, e.to_string()))?;
        Ok(PoolReply::FileContent {
            content: parsed.content,
            truncated: parsed.truncated,
            total_lines: parsed.total_lines,
        })
    }

    pub async fn remote_slot_reset(
        &self,
        node_id: &NodeId,
        slot_id: SlotId,
        expected_version: SlotVersion,
        confirm: bool,
    ) -> Result<PoolReply, PoolFailure> {
        let req_id = format!("rpc_{}", uuid::Uuid::new_v4().simple());
        let val = self
            .node_rpc(
                node_id,
                req_id.clone(),
                WsNodeHubFrame::SlotReset {
                    req_id,
                    slot_id,
                    expected_version,
                    confirm,
                },
                Duration::from_secs(30),
            )
            .await
            .map_err(|msg| PoolFailure::with_detail(PoolError::RecoveryRequired, msg))?;
        let Some(v) = val else {
            return Err(PoolFailure::with_detail(
                PoolError::RecoveryRequired,
                "remote node returned empty slot reset payload",
            ));
        };
        let mut slot: SlotSummary = serde_json::from_value(v)
            .map_err(|e| PoolFailure::with_detail(PoolError::RecoveryRequired, e.to_string()))?;
        self.stamp_authoritative_slot_node(node_id, &mut slot);
        Ok(PoolReply::Updated { slot })
    }

    pub async fn remote_slot_refresh(
        &self,
        node_id: &NodeId,
        slot_id: SlotId,
    ) -> Result<PoolReply, PoolFailure> {
        let req_id = format!("rpc_{}", uuid::Uuid::new_v4().simple());
        let val = self
            .node_rpc(
                node_id,
                req_id.clone(),
                WsNodeHubFrame::SlotRefresh { req_id, slot_id },
                Duration::from_secs(15),
            )
            .await
            .map_err(|msg| PoolFailure::with_detail(PoolError::RecoveryRequired, msg))?;
        let Some(v) = val else {
            return Err(PoolFailure::with_detail(
                PoolError::RecoveryRequired,
                "remote node returned empty slot refresh payload",
            ));
        };
        let mut slot: SlotSummary = serde_json::from_value(v)
            .map_err(|e| PoolFailure::with_detail(PoolError::RecoveryRequired, e.to_string()))?;
        self.stamp_authoritative_slot_node(node_id, &mut slot);
        Ok(PoolReply::Updated { slot })
    }

    /// Unconditionally overwrite node-attribution fields on a remote `SlotSummary` with
    /// Hub-authoritative metadata so a worker can never spoof another node's identity or status.
    fn stamp_authoritative_slot_node(&self, node_id: &NodeId, slot: &mut SlotSummary) {
        let st = self.state.lock().unwrap();
        slot.node_id = Some(node_id.clone());
        if let Some(live) = st.live.get(node_id) {
            slot.node_name = Some(live.name.clone());
            slot.node_labels = live.labels.clone();
            slot.node_status = Some(live.status);
        } else {
            slot.node_name = None;
            slot.node_labels.clear();
            slot.node_status = Some(NodeHealth::Offline);
        }
    }

    /// Pull a bounded landing bundle from `node_id` over `/v2/node/transfers/<id>`, verify it
    /// strictly inside quarantine via M1's `verify_and_import_landing_bundle`, and advance Hub's
    /// canonical `target_ref`.
    pub async fn remote_slot_land(
        &self,
        hub_repo: &RepoSummary,
        slot: &SlotSummary,
        expected_version: SlotVersion,
        target_ref_override: Option<String>,
    ) -> Result<PoolReply, PoolFailure> {
        let node_id = slot
            .node_id
            .as_ref()
            .ok_or_else(|| PoolFailure::new(PoolError::InvalidRequest))?;
        if slot.version != expected_version {
            return Err(PoolFailure::new(PoolError::Changed));
        }
        let SlotState::ReadyToLand {
            base_ref, head_rev, ..
        } = &slot.state
        else {
            return Err(PoolFailure::with_detail(
                PoolError::Changed,
                "remote slot is not ReadyToLand",
            ));
        };
        let base_rev = slot.base_rev.clone().ok_or_else(|| {
            PoolFailure::with_detail(PoolError::Changed, "remote slot missing base_rev")
        })?;
        let target_ref = target_ref_override.unwrap_or_else(|| base_ref.clone());
        if !crate::config::valid_base_ref(&target_ref) {
            return Err(PoolFailure::with_detail(
                PoolError::InvalidRequest,
                format!("invalid target_ref '{target_ref}'"),
            ));
        }

        let (grant, upload_rx) = self
            .transfers
            .mint_upload(
                node_id.clone(),
                DEFAULT_MAX_BUNDLE_BYTES,
                DEFAULT_TRANSFER_TTL,
            )
            .map_err(|msg| PoolFailure::with_detail(PoolError::RecoveryRequired, msg))?;
        let transfer_id = grant.transfer_id.clone();

        let req_id = format!("rpc_{}", uuid::Uuid::new_v4().simple());
        let rpc_fut = self.node_rpc(
            node_id,
            req_id.clone(),
            WsNodeHubFrame::SlotCreateBundle {
                req_id,
                slot_id: slot.id.clone(),
                base_rev: base_rev.clone(),
                expected_head: head_rev.clone(),
                transfer: grant,
            },
            self.timings.land_timeout,
        );
        let upload_fut = tokio::time::timeout(self.timings.land_timeout, upload_rx);
        tokio::pin!(rpc_fut);
        tokio::pin!(upload_fut);

        // Fast-fail if SlotCreateBundle RPC errors before upload completes so we cancel the
        // transfer grant immediately instead of waiting for land_timeout.
        let (rpc_res, upload_res) = tokio::select! {
            r = &mut rpc_fut => {
                if let Err(msg) = r {
                    self.transfers.cancel(&transfer_id);
                    return Err(PoolFailure::with_detail(PoolError::RecoveryRequired, msg));
                }
                let u = upload_fut.await;
                (r, u)
            }
            u = &mut upload_fut => {
                let r = rpc_fut.await;
                (r, u)
            }
        };
        self.transfers.cancel(&transfer_id);

        if let Err(msg) = rpc_res {
            return Err(PoolFailure::with_detail(PoolError::RecoveryRequired, msg));
        }
        let uploaded = match upload_res {
            Ok(Ok(u)) => u,
            Ok(Err(_)) => {
                return Err(PoolFailure::with_detail(
                    PoolError::RecoveryRequired,
                    "remote bundle upload channel closed",
                ))
            }
            Err(_) => {
                return Err(PoolFailure::with_detail(
                    PoolError::RecoveryRequired,
                    "timed out waiting for remote landing bundle upload",
                ))
            }
        };

        // Strictly verify in quarantine and import into Hub's object store (Git / colocated & non-colocated jj).
        let report = verify_and_import_landing_bundle(
            &hub_repo.repo,
            hub_repo.vcs,
            &uploaded.path,
            &uploaded.sha256,
            &base_rev,
            head_rev,
            DEFAULT_MAX_BUNDLE_BYTES,
        )
        .await
        .map_err(|e| PoolFailure::with_detail(PoolError::Unsafe, e.to_string()))?;

        // Advance Hub's canonical target_ref cleanly.
        advance_hub_target_ref(
            &hub_repo.repo,
            hub_repo.vcs,
            &target_ref,
            &base_rev,
            &report.head_rev,
            &report.imported_ref,
        )
        .await?;

        // Return updated slot (best-effort reset on node if confirmed; otherwise mark idle view).
        let mut landed_slot = slot.clone();
        landed_slot.version = SlotVersion(slot.version.0.saturating_add(1));
        landed_slot.state = SlotState::Idle;
        landed_slot.ahead = Some(0);
        Ok(PoolReply::Updated { slot: landed_slot })
    }

    // -------------------------------------------------------------------------
    // Remote Session Placement, Reverse Delta Sync & Live Controls
    // -------------------------------------------------------------------------

    pub(crate) async fn start_remote_session(
        self: &Arc<Self>,
        req: StartRemoteSessionRequest,
    ) -> Result<SessionSummary, String> {
        let repo_key = req
            .repo_summary
            .repo_key
            .clone()
            .ok_or_else(|| "Hub repository has no RepoKey configured".to_owned())?;
        let hub_root = req
            .repo_summary
            .root_commit
            .clone()
            .ok_or_else(|| "Hub repository root_commit could not be resolved".to_owned())?;

        if !crate::config::valid_base_ref(&req.base_ref) {
            return Err(format!("Invalid baseRef '{}'", req.base_ref));
        }
        let channel_is_private = req
            .channel_id
            .as_deref()
            .is_some_and(|ch| self.sessions.comms().channel_is_member_only(ch));

        // Resolve current base_rev on Hub for `req.base_ref`.
        let base_rev =
            resolve_hub_ref_rev(&req.repo_summary.repo, req.repo_summary.vcs, &req.base_ref)
                .await?;

        // Select best matching online, non-revoked node with strict private-room & repo auth.
        let selected = self
            .select_node_for_session(
                &repo_key,
                &hub_root,
                channel_is_private,
                req.target_node.as_deref(),
                &req.required_labels,
            )
            .await?;

        let session_id = format!("sess_{}", uuid::Uuid::new_v4().simple());
        let assignment_id = format!("asgn_{}", uuid::Uuid::new_v4().simple());
        let lease_epoch = 1u64;

        let summary = self.sessions.register_remote_session(
            session_id.clone(),
            req.driver.clone(),
            req.repo_summary.repo.display().to_string(),
            req.model.clone(),
            req.channel_id.clone(),
            req.handle.clone(),
            req.parent_session_id.clone(),
            req.role,
            req.guest,
            req.admission,
            selected.node_id.clone(),
            selected.node_name.clone(),
            assignment_id.clone(),
            lease_epoch,
        )?;

        let now = now_ms();
        self.store
            .node_upsert_assignment(NodeAssignmentRow {
                assignment_id: assignment_id.clone(),
                node_id: selected.node_id.clone(),
                session_id: session_id.clone(),
                slot_id: SlotId(String::new()),
                repo_key: repo_key.clone(),
                lease_epoch,
                base_rev: base_rev.clone(),
                state: "active".into(),
                last_event_seq: 0,
                created_at_ms: now,
                updated_at_ms: now,
            })
            .await
            .map_err(|e| {
                self.sessions.fail_remote_session_start(&session_id);
                e.to_string()
            })?;

        {
            let mut st = self.state.lock().unwrap();
            st.assignments.insert(
                assignment_id.clone(),
                ActiveAssignment {
                    assignment_id: assignment_id.clone(),
                    node_id: selected.node_id.clone(),
                    session_id: session_id.clone(),
                    slot_id: None,
                    lease_epoch,
                    channel_id: req.channel_id.clone(),
                    pending_boot_grace: false,
                },
            );
        }

        // First attempt: send StartSession without reverse bundle.
        let mut ack = self
            .send_start_and_wait_ack(
                &selected.node_id,
                WsNodeHubFrame::StartSession {
                    assignment_id: assignment_id.clone(),
                    lease_epoch,
                    session_id: session_id.clone(),
                    repo_key: repo_key.clone(),
                    base_ref: req.base_ref.clone(),
                    base_rev: base_rev.clone(),
                    reverse_bundle_transfer: None,
                    driver: req.driver.clone(),
                    model: req.model.clone(),
                    guest: req.guest,
                    role: req.role,
                    channel_id: req.channel_id.clone(),
                    system_prompt: req.system_prompt.clone(),
                    skills_snapshot: req.skills_snapshot.clone(),
                    initial_prompt: None,
                },
                &assignment_id,
                lease_epoch,
            )
            .await;

        // If node lacks `base_rev` (unpushed local Hub commit!), generate a reverse delta bundle
        // and retry StartSession with a single-use GET TransferGrant.
        if let Ok(AssignmentAckOutcome {
            ok: false,
            missing_base: Some(node_tips),
            ..
        }) = &ack
        {
            let bundle_res = match tempfile::Builder::new()
                .prefix("cant-rev-bundle-")
                .tempdir()
            {
                Ok(tmp_dir) => {
                    let bundle_path = tmp_dir.path().join("reverse.bundle");
                    create_reverse_delta_bundle(
                        &req.repo_summary.repo,
                        req.repo_summary.vcs,
                        &base_rev,
                        node_tips,
                        &bundle_path,
                        DEFAULT_MAX_BUNDLE_BYTES,
                    )
                    .await
                    .map(|art| (tmp_dir, art))
                    .map_err(|e| format!("reverse delta bundle creation failed: {e}"))
                }
                Err(e) => Err(format!("temp dir failed: {e}")),
            };

            match bundle_res {
                Ok((tmp_dir, art)) => {
                    match self.transfers.mint_download(
                        selected.node_id.clone(),
                        art.path,
                        art.sha256,
                        art.byte_len,
                        tmp_dir,
                        DEFAULT_TRANSFER_TTL,
                    ) {
                        Ok(grant) => {
                            let dl_id = grant.transfer_id.clone();
                            ack = self
                                .send_start_and_wait_ack(
                                    &selected.node_id,
                                    WsNodeHubFrame::StartSession {
                                        assignment_id: assignment_id.clone(),
                                        lease_epoch,
                                        session_id: session_id.clone(),
                                        repo_key: repo_key.clone(),
                                        base_ref: req.base_ref.clone(),
                                        base_rev: base_rev.clone(),
                                        reverse_bundle_transfer: Some(grant),
                                        driver: req.driver.clone(),
                                        model: req.model.clone(),
                                        guest: req.guest,
                                        role: req.role,
                                        channel_id: req.channel_id.clone(),
                                        system_prompt: req.system_prompt.clone(),
                                        skills_snapshot: req.skills_snapshot.clone(),
                                        initial_prompt: None,
                                    },
                                    &assignment_id,
                                    lease_epoch,
                                )
                                .await;
                            self.transfers.cancel(&dl_id);
                        }
                        Err(msg) => {
                            ack = Err(msg);
                        }
                    }
                }
                Err(msg) => {
                    ack = Err(msg);
                }
            }
        }

        match ack {
            Ok(outcome) if outcome.ok => {
                if let Some(ref sid) = outcome.slot_id {
                    let _ = self
                        .store
                        .node_upsert_assignment(NodeAssignmentRow {
                            assignment_id: assignment_id.clone(),
                            node_id: selected.node_id.clone(),
                            session_id: session_id.clone(),
                            slot_id: sid.clone(),
                            repo_key,
                            lease_epoch,
                            base_rev,
                            state: "active".into(),
                            last_event_seq: 0,
                            created_at_ms: now,
                            updated_at_ms: now_ms(),
                        })
                        .await;
                }
                let final_summary = self
                    .sessions
                    .activate_remote_session(&session_id, outcome.slot_id)
                    .unwrap_or(summary);
                self.publish_pool_overlay().await;
                Ok(final_summary)
            }
            Ok(outcome) => {
                self.cleanup_failed_assignment(&assignment_id, lease_epoch, &session_id)
                    .await;
                Err(outcome
                    .error
                    .unwrap_or_else(|| "Remote node rejected session assignment".into()))
            }
            Err(err) => {
                self.cleanup_failed_assignment(&assignment_id, lease_epoch, &session_id)
                    .await;
                Err(err)
            }
        }
    }

    async fn cleanup_failed_assignment(
        &self,
        assignment_id: &str,
        lease_epoch: u64,
        session_id: &str,
    ) {
        {
            let mut st = self.state.lock().unwrap();
            st.assignments.remove(assignment_id);
            st.pending_acks
                .remove(&(assignment_id.to_owned(), lease_epoch));
        }
        let _ = self
            .store
            .node_update_assignment_state(
                assignment_id.to_owned(),
                lease_epoch,
                "failed".into(),
                now_ms(),
            )
            .await;
        self.sessions.fail_remote_session_start(session_id);
        self.publish_pool_overlay().await;
    }

    async fn send_start_and_wait_ack(
        &self,
        node_id: &NodeId,
        frame: WsNodeHubFrame,
        assignment_id: &str,
        lease_epoch: u64,
    ) -> Result<AssignmentAckOutcome, String> {
        let (tx, rx) = oneshot::channel();
        let out_tx = {
            let mut st = self.state.lock().unwrap();
            let out = st
                .live
                .get(node_id)
                .map(|l| l.tx.clone())
                .ok_or_else(|| format!("Node '{node_id}' is offline"))?;
            st.pending_acks.insert(
                (assignment_id.to_owned(), lease_epoch),
                (node_id.clone(), tx),
            );
            out
        };
        if !matches!(
            tokio::time::timeout(OUTBOUND_SEND_TIMEOUT, out_tx.send(frame)).await,
            Ok(Ok(()))
        ) {
            self.state
                .lock()
                .unwrap()
                .pending_acks
                .remove(&(assignment_id.to_owned(), lease_epoch));
            return Err(format!("Node '{node_id}' disconnected"));
        }
        match tokio::time::timeout(Duration::from_secs(30), rx).await {
            Ok(Ok(outcome)) => Ok(outcome),
            Ok(Err(_)) => Err(format!(
                "Node '{node_id}' disconnected before AssignmentAck"
            )),
            Err(_) => {
                self.state
                    .lock()
                    .unwrap()
                    .pending_acks
                    .remove(&(assignment_id.to_owned(), lease_epoch));
                Err(format!(
                    "Timed out waiting for AssignmentAck from '{node_id}'"
                ))
            }
        }
    }

    async fn select_node_for_session(
        &self,
        repo_key: &RepoKey,
        hub_root: &Revision,
        channel_is_private: bool,
        target_node: Option<&str>,
        required_labels: &[String],
    ) -> Result<SelectedNode, String> {
        let records = self.store.node_list().await.map_err(|e| e.to_string())?;
        let st = self.state.lock().unwrap();

        let mut candidates: Vec<(u32, SelectedNode)> = Vec::new();
        let mut rejected_private = false;

        for rec in &records {
            if rec.is_revoked() {
                continue;
            }
            let Some(live) = st.live.get(&rec.node_id) else {
                continue;
            };
            if live.status != NodeHealth::Online {
                continue;
            }
            if let Some(target) = target_node {
                if rec.node_id.as_str() != target && live.name != target {
                    continue;
                }
            }
            if !required_labels.iter().all(|req| live.labels.contains(req)) {
                continue;
            }
            if !rec.allowed_repos.is_empty() && !rec.allowed_repos.contains(repo_key) {
                continue;
            }
            let has_matching_idle = live.repos.iter().any(|inv| {
                &inv.repo_key == repo_key
                    && inv.root_commits.contains(hub_root)
                    && (inv
                        .slots
                        .iter()
                        .any(|s| matches!(s.state, SlotState::Idle) && !s.busy)
                        || (inv.slots.len() as u32) < inv.slot_limit)
            });
            if !has_matching_idle {
                continue;
            }
            if channel_is_private && !rec.allow_private_rooms {
                rejected_private = true;
                continue;
            }
            let active = count_active_assignments(&st, &rec.node_id);
            candidates.push((
                active,
                SelectedNode {
                    node_id: rec.node_id.clone(),
                    node_name: live.name.clone(),
                },
            ));
        }

        candidates.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.node_id.cmp(&b.1.node_id)));
        if let Some((_, chosen)) = candidates.into_iter().next() {
            return Ok(chosen);
        }
        if rejected_private {
            return Err(
                "No eligible node is authorized for private rooms (allow_private_rooms is false)"
                    .into(),
            );
        }
        Err(
            "No online eligible worker node matches the requested selector, labels, and repository"
                .into(),
        )
    }

    pub async fn prompt_remote_session(
        &self,
        node_id: &NodeId,
        assignment_id: String,
        lease_epoch: u64,
        turn_seq: u64,
        prompt: String,
    ) -> Result<(), String> {
        let idempotency_key = format!("turn_{}_{}", assignment_id, turn_seq);
        self.send_to_node(
            node_id,
            WsNodeHubFrame::PromptSession {
                assignment_id,
                lease_epoch,
                turn_seq,
                prompt,
                idempotency_key,
            },
        )
        .await
    }

    pub async fn cancel_remote_session(
        &self,
        node_id: &NodeId,
        assignment_id: String,
        lease_epoch: u64,
    ) -> Result<(), String> {
        self.send_to_node(
            node_id,
            WsNodeHubFrame::CancelSession {
                assignment_id,
                lease_epoch,
            },
        )
        .await
    }

    /// Fence and stop/revoke a remote assignment so any late frames from a partitioned node
    /// carrying the old `lease_epoch` are immediately dropped.
    pub async fn fence_and_stop_remote_session(
        &self,
        node_id: &NodeId,
        assignment_id: &str,
        lease_epoch: u64,
        reason: &str,
        revoke: bool,
    ) {
        {
            let mut st = self.state.lock().unwrap();
            st.assignments.remove(assignment_id);
        }
        let _ = self
            .store
            .node_update_assignment_state(
                assignment_id.to_owned(),
                lease_epoch,
                if revoke { "revoked" } else { "stopped" }.into(),
                now_ms(),
            )
            .await;
        let frame = if revoke {
            WsNodeHubFrame::RevokeAssignment {
                assignment_id: assignment_id.to_owned(),
                lease_epoch,
                reason: reason.to_owned(),
            }
        } else {
            WsNodeHubFrame::StopSession {
                assignment_id: assignment_id.to_owned(),
                lease_epoch,
            }
        };
        let _ = self.send_to_node(node_id, frame).await;
        self.publish_pool_overlay().await;
    }

    pub async fn send_permission_decision(
        &self,
        node_id: &NodeId,
        assignment_id: String,
        lease_epoch: u64,
        request_id: String,
        allow: bool,
    ) -> Result<(), String> {
        self.send_to_node(
            node_id,
            WsNodeHubFrame::PermissionDecision {
                assignment_id,
                lease_epoch,
                request_id,
                allow,
            },
        )
        .await
    }

    /// Push updated skills snapshot to active remote assignments in `channel_id` (or all if `None`).
    pub async fn broadcast_skills_updated(
        &self,
        channel_id: Option<&str>,
        skills_snapshot: Vec<String>,
    ) {
        let targets: Vec<(NodeId, String, u64)> = {
            let st = self.state.lock().unwrap();
            st.assignments
                .values()
                .filter(|a| channel_id.is_none() || a.channel_id.as_deref() == channel_id)
                .map(|a| (a.node_id.clone(), a.assignment_id.clone(), a.lease_epoch))
                .collect()
        };
        for (nid, aid, epoch) in targets {
            let _ = self
                .send_to_node(
                    &nid,
                    WsNodeHubFrame::SkillsUpdated {
                        assignment_id: aid,
                        lease_epoch: epoch,
                        skills_snapshot: skills_snapshot.clone(),
                    },
                )
                .await;
        }
    }
}

struct SelectedNode {
    node_id: NodeId,
    node_name: String,
}

struct AuthenticatedHandshake {
    record: NodeRecord,
    conn_id: String,
    hub_nonce: [u8; NONCE_LEN],
    capabilities: NodeCapabilities,
    repos: Vec<NodeRepoInventory>,
    active_assignments: Vec<NodeActiveAssignment>,
}

fn count_active_assignments(st: &HubState, node_id: &NodeId) -> u32 {
    st.assignments
        .values()
        .filter(|a| &a.node_id == node_id)
        .count() as u32
}

fn build_node_summaries(records: &[NodeRecord], st: &HubState) -> Vec<NodeSummary> {
    records
        .iter()
        .map(|rec| {
            let active = count_active_assignments(st, &rec.node_id);
            let live = st.live.get(&rec.node_id);
            let mut summary = rec.to_summary(live.map(|l| l.status), active);
            if let Some(live) = live {
                summary.os = live.capabilities.os.clone();
                summary.arch = live.capabilities.arch.clone();
                summary.cpu_cores = live.capabilities.cpu_cores;
                summary.memory_gib = live.capabilities.memory_gib;
                summary.gpu = live.capabilities.gpu.clone();
                summary.drivers = live.capabilities.drivers.clone();
                summary.backends = live.capabilities.backends.clone();
                summary.toolchains = live.capabilities.toolchains.clone();
                if !live.labels.is_empty() {
                    summary.labels = live.labels.clone();
                }
            }
            summary
        })
        .collect()
}

fn decode_b64_vec(raw: &str) -> Result<Vec<u8>, String> {
    URL_SAFE_NO_PAD
        .decode(raw.as_bytes())
        .map_err(|e| format!("invalid base64url field: {e}"))
}

fn decode_b64_32(raw: &str) -> Result<[u8; NONCE_LEN], String> {
    decode_b64_vec(raw)?
        .try_into()
        .map_err(|_| format!("expected {NONCE_LEN}-byte base64url field"))
}

async fn send_ws_frame<S>(ws: &mut WebSocketStream<S>, frame: &WsNodeHubFrame) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let text = serde_json::to_string(frame).map_err(|e| e.to_string())?;
    ws.send(Message::Text(text.into()))
        .await
        .map_err(|e| e.to_string())
}

async fn recv_client_frame<S>(ws: &mut WebSocketStream<S>) -> Result<WsNodeClientFrame, String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    loop {
        let Some(msg) = ws.next().await else {
            return Err("websocket closed during handshake".into());
        };
        let msg = msg.map_err(|e| e.to_string())?;
        match msg {
            Message::Text(text) => {
                return serde_json::from_str(&text).map_err(|e| e.to_string());
            }
            Message::Ping(payload) => {
                ws.send(Message::Pong(payload))
                    .await
                    .map_err(|e| e.to_string())?;
            }
            Message::Pong(_) => continue,
            _ => return Err("unexpected non-text WS frame during handshake".into()),
        }
    }
}

/// Resolve the commit OID of `base_ref` in Hub's canonical repo (plain Git or colocated/non-colocated `jj`).
pub(crate) async fn resolve_hub_ref_rev(
    repo_path: &Path,
    vcs: Vcs,
    base_ref: &str,
) -> Result<Revision, String> {
    if !crate::config::valid_base_ref(base_ref) {
        return Err(format!("Invalid base_ref '{base_ref}'"));
    }
    if vcs == Vcs::Jj {
        let jj_home = tempfile::Builder::new()
            .prefix("cant-jj-rev-")
            .tempdir()
            .map_err(|e| e.to_string())?;
        let revset = format!("bookmarks(exact:\"{base_ref}\")");
        let out = tokio::process::Command::new("jj")
            .current_dir(repo_path)
            .env("JJ_CONFIG", "/dev/null")
            .env("HOME", jj_home.path())
            .env("XDG_CONFIG_HOME", jj_home.path().join("config"))
            .args([
                "--no-pager",
                "--color=never",
                "--ignore-working-copy",
                "log",
                "--no-graph",
                "-r",
                &revset,
                "-T",
                "commit_id",
            ])
            .output()
            .await
            .map_err(|e| e.to_string())?;
        if out.status.success() {
            let oid = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            if matches!(oid.len(), 40 | 64) && oid.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Ok(Revision(oid));
            }
        }
        return Err(format!(
            "Cannot resolve jj bookmark '{base_ref}' in Hub repository"
        ));
    }

    let git_dir = resolve_repo_git_dir(repo_path, vcs).map_err(|e| e.to_string())?;
    let candidates = [format!("refs/heads/{base_ref}"), base_ref.to_owned()];
    for rev in candidates {
        let out = tokio::process::Command::new("git")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_NO_LAZY_FETCH", "1")
            .env("GIT_NO_REPLACE_OBJECTS", "1")
            .arg("--git-dir")
            .arg(&git_dir)
            .arg("-c")
            .arg("core.hooksPath=/dev/null")
            .args([
                "rev-parse",
                "--verify",
                "--end-of-options",
                &format!("{rev}^{{commit}}"),
            ])
            .output()
            .await
            .map_err(|e| e.to_string())?;
        if out.status.success() {
            let oid = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            if matches!(oid.len(), 40 | 64) && oid.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Ok(Revision(oid));
            }
        }
    }
    Err(format!(
        "Cannot resolve base_ref '{base_ref}' in Hub repository"
    ))
}

/// Delete a temporary Git ref best-effort without invoking hooks.
async fn delete_git_ref(git_dir: &Path, full_ref: &str) {
    let _ = tokio::process::Command::new("git")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .arg("--git-dir")
        .arg(git_dir)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "update-ref",
            "-d",
            full_ref,
        ])
        .output()
        .await;
}

/// Advance Hub's canonical `target_ref` from `base_rev` to `head_rev` after quarantined import,
/// guaranteeing cleanup of `imported_ref` on both success and error paths.
async fn advance_hub_target_ref(
    repo_path: &Path,
    vcs: Vcs,
    target_ref: &str,
    base_rev: &Revision,
    head_rev: &Revision,
    imported_ref: &str,
) -> Result<(), PoolFailure> {
    let git_dir = resolve_repo_git_dir(repo_path, vcs)?;
    let res = advance_hub_target_ref_inner(
        repo_path,
        &git_dir,
        vcs,
        target_ref,
        base_rev,
        head_rev,
        imported_ref,
    )
    .await;
    // Guaranteed cleanup on both success and error paths.
    delete_git_ref(&git_dir, imported_ref).await;
    res
}

async fn advance_hub_target_ref_inner(
    repo_path: &Path,
    git_dir: &Path,
    vcs: Vcs,
    target_ref: &str,
    base_rev: &Revision,
    head_rev: &Revision,
    imported_ref: &str,
) -> Result<(), PoolFailure> {
    let full_ref = format!("refs/heads/{target_ref}");

    match vcs {
        Vcs::Git => {
            // Check if Hub's working copy currently has `target_ref` checked out.
            let sym = tokio::process::Command::new("git")
                .env_remove("GIT_DIR")
                .env_remove("GIT_WORK_TREE")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .arg("--git-dir")
                .arg(git_dir)
                .args(["symbolic-ref", "-q", "HEAD"])
                .output()
                .await
                .map_err(|e| {
                    PoolFailure::with_detail(PoolError::RecoveryRequired, e.to_string())
                })?;
            let checked_out_target =
                sym.status.success() && String::from_utf8_lossy(&sym.stdout).trim() == full_ref;

            if checked_out_target {
                let status = tokio::process::Command::new("git")
                    .current_dir(repo_path)
                    .env_remove("GIT_DIR")
                    .env_remove("GIT_WORK_TREE")
                    .env("GIT_CONFIG_NOSYSTEM", "1")
                    .env("GIT_CONFIG_GLOBAL", "/dev/null")
                    .args(["-c", "core.hooksPath=/dev/null", "status", "--porcelain"])
                    .output()
                    .await
                    .map_err(|e| {
                        PoolFailure::with_detail(PoolError::RecoveryRequired, e.to_string())
                    })?;
                if !status.status.success()
                    || !String::from_utf8_lossy(&status.stdout).trim().is_empty()
                {
                    return Err(PoolFailure::with_detail(
                        PoolError::Conflict,
                        "Hub working tree has uncommitted changes on target_ref",
                    ));
                }
                let current_head = resolve_hub_ref_rev(repo_path, Vcs::Git, target_ref)
                    .await
                    .map_err(|m| PoolFailure::with_detail(PoolError::Changed, m))?;
                if current_head != *base_rev {
                    return Err(PoolFailure::with_detail(
                        PoolError::Conflict,
                        "Hub target_ref moved since remote base_rev",
                    ));
                }
                let ff = tokio::process::Command::new("git")
                    .current_dir(repo_path)
                    .env_remove("GIT_DIR")
                    .env_remove("GIT_WORK_TREE")
                    .env("GIT_CONFIG_NOSYSTEM", "1")
                    .env("GIT_CONFIG_GLOBAL", "/dev/null")
                    .env("GIT_NO_LAZY_FETCH", "1")
                    .env("GIT_NO_REPLACE_OBJECTS", "1")
                    .args([
                        "-c",
                        "core.hooksPath=/dev/null",
                        "-c",
                        "protocol.ext.allow=never",
                        "-c",
                        "core.fsmonitor=false",
                        "-c",
                        "submodule.recurse=false",
                        "merge",
                        "--ff-only",
                        &head_rev.0,
                    ])
                    .output()
                    .await
                    .map_err(|e| {
                        PoolFailure::with_detail(PoolError::RecoveryRequired, e.to_string())
                    })?;
                if !ff.status.success() {
                    return Err(PoolFailure::with_detail(
                        PoolError::Conflict,
                        String::from_utf8_lossy(&ff.stderr).trim().to_owned(),
                    ));
                }
            } else {
                let upd = tokio::process::Command::new("git")
                    .env_remove("GIT_DIR")
                    .env_remove("GIT_WORK_TREE")
                    .env("GIT_CONFIG_NOSYSTEM", "1")
                    .env("GIT_CONFIG_GLOBAL", "/dev/null")
                    .env("GIT_NO_LAZY_FETCH", "1")
                    .env("GIT_NO_REPLACE_OBJECTS", "1")
                    .arg("--git-dir")
                    .arg(git_dir)
                    .args([
                        "-c",
                        "core.hooksPath=/dev/null",
                        "-c",
                        "protocol.ext.allow=never",
                        "-c",
                        "core.fsmonitor=false",
                        "-c",
                        "submodule.recurse=false",
                        "update-ref",
                        &full_ref,
                        &head_rev.0,
                        &base_rev.0,
                    ])
                    .output()
                    .await
                    .map_err(|e| {
                        PoolFailure::with_detail(PoolError::RecoveryRequired, e.to_string())
                    })?;
                if !upd.status.success() {
                    return Err(PoolFailure::with_detail(
                        PoolError::Conflict,
                        String::from_utf8_lossy(&upd.stderr).trim().to_owned(),
                    ));
                }
            }
        }
        Vcs::Jj => {
            let jj_home = tempfile::Builder::new()
                .prefix("cant-jj-land-")
                .tempdir()
                .map_err(|e| {
                    PoolFailure::with_detail(PoolError::RecoveryRequired, e.to_string())
                })?;
            let current = resolve_hub_ref_rev(repo_path, Vcs::Jj, target_ref)
                .await
                .map_err(|m| PoolFailure::with_detail(PoolError::Changed, m))?;
            if current != *base_rev {
                return Err(PoolFailure::with_detail(
                    PoolError::Conflict,
                    "Hub jj bookmark moved since remote base_rev",
                ));
            }
            // Strict CAS move: move exact bookmark only when it still points to base_rev.
            let move_bm = tokio::process::Command::new("jj")
                .current_dir(repo_path)
                .env("JJ_CONFIG", "/dev/null")
                .env("HOME", jj_home.path())
                .env("XDG_CONFIG_HOME", jj_home.path().join("config"))
                .args([
                    "--no-pager",
                    "--color=never",
                    "--ignore-working-copy",
                    "bookmark",
                    "move",
                    &format!("exact:{target_ref}"),
                    "--from",
                    &format!("commit_id({})", base_rev.0),
                    "--to",
                    &format!("commit_id({})", head_rev.0),
                ])
                .output()
                .await
                .map_err(|e| {
                    PoolFailure::with_detail(PoolError::RecoveryRequired, e.to_string())
                })?;
            if !move_bm.status.success() {
                return Err(PoolFailure::with_detail(
                    PoolError::Conflict,
                    String::from_utf8_lossy(&move_bm.stderr).trim().to_owned(),
                ));
            }
            // Verify CAS move actually updated target_ref to head_rev (guards against silent 0-match).
            let after = resolve_hub_ref_rev(repo_path, Vcs::Jj, target_ref)
                .await
                .map_err(|m| PoolFailure::with_detail(PoolError::Conflict, m))?;
            if after != *head_rev {
                return Err(PoolFailure::with_detail(
                    PoolError::Conflict,
                    "Hub jj bookmark did not advance from base_rev to head_rev",
                ));
            }
            // Clean up the temporary quarantine-imported landing ref BEFORE `jj git export`.
            delete_git_ref(git_dir, imported_ref).await;
            let _ = tokio::process::Command::new("jj")
                .current_dir(repo_path)
                .env("JJ_CONFIG", "/dev/null")
                .env("HOME", jj_home.path())
                .env("XDG_CONFIG_HOME", jj_home.path().join("config"))
                .args([
                    "--no-pager",
                    "--color=never",
                    "--ignore-working-copy",
                    "git",
                    "export",
                ])
                .output()
                .await;
        }
    }

    Ok(())
}

/// Helper for marking an offline slot as `DirtyReason::Fenced` when a lease is fenced.
#[allow(dead_code)]
pub(crate) fn fenced_reason() -> DirtyReason {
    DirtyReason::Fenced
}
