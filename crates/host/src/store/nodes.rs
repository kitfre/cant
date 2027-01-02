//! Durable Hub node registry, single-use enrollment tokens, and remote assignment ledger
//! (SQLite schema v33). All mutations execute on the dedicated `cant-store` thread.

use super::{StateStore, StoreCmd};
use cant_protocol::daemon::{NodeCapabilities, NodeHealth, NodeId, NodeSummary, RepoKey};
use cant_protocol::pool::{Revision, SlotId};
use rusqlite::{params, Connection, OptionalExtension};
use tokio::sync::oneshot;

pub(super) struct Command(Box<dyn FnOnce(&mut Connection) + Send>);

impl Command {
    pub(super) fn execute(self, conn: &mut Connection) {
        (self.0)(conn);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NodeStoreError {
    #[error("enrollment token not found")]
    TokenNotFound,
    #[error("enrollment token already used")]
    TokenAlreadyUsed,
    #[error("enrollment token expired")]
    TokenExpired,
    #[error("node already enrolled: {0}")]
    NodeAlreadyExists(NodeId),
    #[error("unknown node: {0}")]
    NodeNotFound(NodeId),
    #[error("node is revoked: {0}")]
    NodeRevoked(NodeId),
    #[error("node key version conflict (expected {expected})")]
    KeyVersionConflict { expected: u64 },
    #[error("store unavailable")]
    Unavailable,
    #[error("database error: {0}")]
    Database(String),
}

/// Persisted enrolled worker node row (`nodes` table).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRecord {
    pub node_id: NodeId,
    pub name: String,
    pub ed25519_pk: Vec<u8>,
    pub mldsa65_pk: Vec<u8>,
    pub key_version: u64,
    pub allow_private_rooms: bool,
    pub allowed_repos: Vec<RepoKey>,
    pub labels: Vec<String>,
    pub capabilities: NodeCapabilities,
    pub created_at_ms: u64,
    pub last_seen_ms: u64,
    pub revoked_at_ms: Option<u64>,
}

impl NodeRecord {
    pub fn is_revoked(&self) -> bool {
        self.revoked_at_ms.is_some()
    }

    pub fn to_summary(&self, live_status: Option<NodeHealth>, active_sessions: u32) -> NodeSummary {
        let status = if self.revoked_at_ms.is_some() {
            NodeHealth::Revoked
        } else {
            live_status.unwrap_or(NodeHealth::Offline)
        };
        NodeSummary {
            id: self.node_id.clone(),
            name: self.name.clone(),
            status,
            os: self.capabilities.os.clone(),
            arch: self.capabilities.arch.clone(),
            cpu_cores: self.capabilities.cpu_cores,
            memory_gib: self.capabilities.memory_gib,
            gpu: self.capabilities.gpu.clone(),
            drivers: self.capabilities.drivers.clone(),
            backends: self.capabilities.backends.clone(),
            toolchains: self.capabilities.toolchains.clone(),
            labels: if self.labels.is_empty() {
                self.capabilities.labels.clone()
            } else {
                self.labels.clone()
            },
            allow_private_rooms: self.allow_private_rooms,
            allowed_repos: self.allowed_repos.clone(),
            active_sessions,
            last_seen_ms: self.last_seen_ms,
        }
    }
}

/// Input used when creating a new single-use enrollment token (`node_enrollment_tokens`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnrollmentTokenRow {
    pub token_hash: [u8; 32],
    pub name: Option<String>,
    pub allowed_repos: Vec<RepoKey>,
    pub allow_private_rooms: bool,
    pub created_at_ms: u64,
    pub expires_at_ms: u64,
}

/// Input supplied by a joining node when atomically consuming an enrollment token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnrollNodeInput {
    pub node_id: NodeId,
    pub requested_name: String,
    pub ed25519_pk: Vec<u8>,
    pub mldsa65_pk: Vec<u8>,
    pub labels: Vec<String>,
    pub capabilities: NodeCapabilities,
}

/// Persisted remote session/slot assignment (`node_assignments` table).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeAssignmentRow {
    pub assignment_id: String,
    pub node_id: NodeId,
    pub session_id: String,
    pub slot_id: SlotId,
    pub repo_key: RepoKey,
    pub lease_epoch: u64,
    pub base_rev: Revision,
    pub state: String,
    pub last_event_seq: u64,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

fn db_err(e: rusqlite::Error) -> NodeStoreError {
    NodeStoreError::Database(e.to_string())
}

fn decode_node_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<NodeRecord> {
    let node_id: String = row.get(0)?;
    let name: String = row.get(1)?;
    let ed25519_pk: Vec<u8> = row.get(2)?;
    let mldsa65_pk: Vec<u8> = row.get(3)?;
    let key_version: i64 = row.get(4)?;
    let allow_private_rooms: i64 = row.get(5)?;
    let allowed_repos_json: String = row.get(6)?;
    let labels_json: String = row.get(7)?;
    let capabilities_json: String = row.get(8)?;
    let created_at_ms: i64 = row.get(9)?;
    let last_seen_ms: i64 = row.get(10)?;
    let revoked_at_ms: Option<i64> = row.get(11)?;

    let allowed_repos: Vec<RepoKey> = serde_json::from_str(&allowed_repos_json).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(6, rusqlite::types::Type::Text, Box::new(e))
    })?;
    let labels: Vec<String> = serde_json::from_str(&labels_json).unwrap_or_default();
    let capabilities: NodeCapabilities =
        serde_json::from_str(&capabilities_json).unwrap_or_default();

    Ok(NodeRecord {
        node_id: NodeId(node_id),
        name,
        ed25519_pk,
        mldsa65_pk,
        key_version: u64::try_from(key_version).unwrap_or(1),
        allow_private_rooms: allow_private_rooms != 0,
        allowed_repos,
        labels,
        capabilities,
        created_at_ms: u64::try_from(created_at_ms).unwrap_or(0),
        last_seen_ms: u64::try_from(last_seen_ms).unwrap_or(0),
        revoked_at_ms: revoked_at_ms.and_then(|v| u64::try_from(v).ok()),
    })
}

fn select_node(conn: &Connection, node_id: &NodeId) -> Result<Option<NodeRecord>, NodeStoreError> {
    conn.query_row(
        "SELECT node_id, name, ed25519_pk, mldsa65_pk, key_version,
                allow_private_rooms, allowed_repos_json, labels_json, capabilities_json,
                created_at_ms, last_seen_ms, revoked_at_ms
         FROM nodes
         WHERE node_id = ?1",
        params![node_id.as_str()],
        decode_node_row,
    )
    .optional()
    .map_err(db_err)
}

impl StateStore {
    async fn nodes_op<T: Send + 'static>(
        &self,
        op: impl FnOnce(&mut Connection) -> Result<T, NodeStoreError> + Send + 'static,
    ) -> Result<T, NodeStoreError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(StoreCmd::Nodes(Command(Box::new(move |conn| {
                let _ = tx.send(op(conn));
            }))))
            .map_err(|_| NodeStoreError::Unavailable)?;
        rx.await.map_err(|_| NodeStoreError::Unavailable)?
    }

    pub async fn node_create_enrollment_token(
        &self,
        token: EnrollmentTokenRow,
    ) -> Result<(), NodeStoreError> {
        self.nodes_op(move |conn| {
            let allowed_repos_json = serde_json::to_string(&token.allowed_repos)
                .map_err(|e| NodeStoreError::Database(e.to_string()))?;
            conn.execute(
                "INSERT INTO node_enrollment_tokens (
                    token_hash, name, allowed_repos_json, allow_private_rooms,
                    created_at_ms, expires_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    token.token_hash.as_slice(),
                    token.name,
                    allowed_repos_json,
                    i64::from(token.allow_private_rooms),
                    token.created_at_ms as i64,
                    token.expires_at_ms as i64,
                ],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    /// Atomically validate and consume a single-use enrollment token and insert the enrolled node.
    pub async fn node_consume_enrollment_token(
        &self,
        token_hash: [u8; 32],
        now_ms: u64,
        input: EnrollNodeInput,
    ) -> Result<NodeRecord, NodeStoreError> {
        self.nodes_op(move |conn| {
            let tx = conn.transaction().map_err(db_err)?;

            struct StoredToken {
                preassigned_name: Option<String>,
                allowed_repos_json: String,
                allow_private_rooms: i64,
                expires_at_ms: i64,
                used_at_ms: Option<i64>,
            }
            let row: Option<StoredToken> = tx
                .query_row(
                    "SELECT name, allowed_repos_json, allow_private_rooms, expires_at_ms, used_at_ms
                     FROM node_enrollment_tokens
                     WHERE token_hash = ?1",
                    params![token_hash.as_slice()],
                    |r| {
                        Ok(StoredToken {
                            preassigned_name: r.get(0)?,
                            allowed_repos_json: r.get(1)?,
                            allow_private_rooms: r.get(2)?,
                            expires_at_ms: r.get(3)?,
                            used_at_ms: r.get(4)?,
                        })
                    },
                )
                .optional()
                .map_err(db_err)?;

            let Some(StoredToken {
                preassigned_name,
                allowed_repos_json,
                allow_private_rooms,
                expires_at_ms,
                used_at_ms,
            }) = row
            else {
                return Err(NodeStoreError::TokenNotFound);
            };
            if used_at_ms.is_some() {
                return Err(NodeStoreError::TokenAlreadyUsed);
            }
            if (expires_at_ms as u64) <= now_ms {
                return Err(NodeStoreError::TokenExpired);
            }

            let exists: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM nodes WHERE node_id = ?1)",
                    params![input.node_id.as_str()],
                    |r| r.get(0),
                )
                .map_err(db_err)?;
            if exists {
                return Err(NodeStoreError::NodeAlreadyExists(input.node_id));
            }

            let updated = tx
                .execute(
                    "UPDATE node_enrollment_tokens
                     SET used_at_ms = ?1, used_by_node_id = ?2
                     WHERE token_hash = ?3 AND used_at_ms IS NULL AND expires_at_ms > ?1",
                    params![now_ms as i64, input.node_id.as_str(), token_hash.as_slice()],
                )
                .map_err(db_err)?;
            if updated != 1 {
                return Err(NodeStoreError::TokenAlreadyUsed);
            }

            let final_name = preassigned_name
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(input.requested_name);
            let labels_json = serde_json::to_string(&input.labels)
                .map_err(|e| NodeStoreError::Database(e.to_string()))?;
            let capabilities_json = serde_json::to_string(&input.capabilities)
                .map_err(|e| NodeStoreError::Database(e.to_string()))?;

            tx.execute(
                "INSERT INTO nodes (
                    node_id, name, ed25519_pk, mldsa65_pk, key_version,
                    allow_private_rooms, allowed_repos_json, labels_json, capabilities_json,
                    created_at_ms, last_seen_ms, revoked_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, 1, ?5, ?6, ?7, ?8, ?9, ?9, NULL)",
                params![
                    input.node_id.as_str(),
                    final_name,
                    input.ed25519_pk,
                    input.mldsa65_pk,
                    allow_private_rooms,
                    allowed_repos_json,
                    labels_json,
                    capabilities_json,
                    now_ms as i64,
                ],
            )
            .map_err(db_err)?;

            let record = select_node(&tx, &input.node_id)?
                .ok_or_else(|| NodeStoreError::NodeNotFound(input.node_id.clone()))?;
            tx.commit().map_err(db_err)?;
            Ok(record)
        })
        .await
    }

    pub async fn node_get(&self, node_id: NodeId) -> Result<Option<NodeRecord>, NodeStoreError> {
        self.nodes_op(move |conn| select_node(conn, &node_id)).await
    }

    pub async fn node_list(&self) -> Result<Vec<NodeRecord>, NodeStoreError> {
        self.nodes_op(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT node_id, name, ed25519_pk, mldsa65_pk, key_version,
                            allow_private_rooms, allowed_repos_json, labels_json, capabilities_json,
                            created_at_ms, last_seen_ms, revoked_at_ms
                     FROM nodes
                     ORDER BY created_at_ms ASC, node_id ASC",
                )
                .map_err(db_err)?;
            let rows = stmt.query_map([], decode_node_row).map_err(db_err)?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r.map_err(db_err)?);
            }
            Ok(out)
        })
        .await
    }

    pub async fn node_update_capabilities(
        &self,
        node_id: NodeId,
        last_seen_ms: u64,
        capabilities: NodeCapabilities,
    ) -> Result<NodeRecord, NodeStoreError> {
        self.nodes_op(move |conn| {
            let tx = conn.transaction().map_err(db_err)?;
            let current = select_node(&tx, &node_id)?
                .ok_or_else(|| NodeStoreError::NodeNotFound(node_id.clone()))?;
            if current.is_revoked() {
                return Err(NodeStoreError::NodeRevoked(node_id));
            }
            let labels_json = serde_json::to_string(&capabilities.labels)
                .map_err(|e| NodeStoreError::Database(e.to_string()))?;
            let capabilities_json = serde_json::to_string(&capabilities)
                .map_err(|e| NodeStoreError::Database(e.to_string()))?;
            tx.execute(
                "UPDATE nodes
                 SET labels_json = ?1, capabilities_json = ?2, last_seen_ms = ?3
                 WHERE node_id = ?4 AND revoked_at_ms IS NULL",
                params![
                    labels_json,
                    capabilities_json,
                    last_seen_ms as i64,
                    node_id.as_str()
                ],
            )
            .map_err(db_err)?;
            let updated = select_node(&tx, &node_id)?
                .ok_or_else(|| NodeStoreError::NodeNotFound(node_id.clone()))?;
            tx.commit().map_err(db_err)?;
            Ok(updated)
        })
        .await
    }

    pub async fn node_update_policy(
        &self,
        node_id: NodeId,
        allow_private_rooms: Option<bool>,
        allowed_repos: Option<Vec<RepoKey>>,
        revoke_at_ms: Option<u64>,
    ) -> Result<NodeRecord, NodeStoreError> {
        self.nodes_op(move |conn| {
            let tx = conn.transaction().map_err(db_err)?;
            let current = select_node(&tx, &node_id)?
                .ok_or_else(|| NodeStoreError::NodeNotFound(node_id.clone()))?;

            let new_private = allow_private_rooms.unwrap_or(current.allow_private_rooms);
            let new_repos = allowed_repos.unwrap_or(current.allowed_repos);
            let new_revoked = current.revoked_at_ms.or(revoke_at_ms);
            let allowed_repos_json = serde_json::to_string(&new_repos)
                .map_err(|e| NodeStoreError::Database(e.to_string()))?;

            tx.execute(
                "UPDATE nodes
                 SET allow_private_rooms = ?1, allowed_repos_json = ?2, revoked_at_ms = ?3
                 WHERE node_id = ?4",
                params![
                    i64::from(new_private),
                    allowed_repos_json,
                    new_revoked.map(|v| v as i64),
                    node_id.as_str(),
                ],
            )
            .map_err(db_err)?;

            let updated = select_node(&tx, &node_id)?
                .ok_or_else(|| NodeStoreError::NodeNotFound(node_id.clone()))?;
            tx.commit().map_err(db_err)?;
            Ok(updated)
        })
        .await
    }

    pub async fn node_rotate_keys(
        &self,
        node_id: NodeId,
        expected_key_version: u64,
        new_ed25519_pk: Vec<u8>,
        new_mldsa65_pk: Vec<u8>,
        now_ms: u64,
    ) -> Result<NodeRecord, NodeStoreError> {
        self.nodes_op(move |conn| {
            let tx = conn.transaction().map_err(db_err)?;
            let current = select_node(&tx, &node_id)?
                .ok_or_else(|| NodeStoreError::NodeNotFound(node_id.clone()))?;
            if current.is_revoked() {
                return Err(NodeStoreError::NodeRevoked(node_id));
            }
            if current.key_version != expected_key_version {
                return Err(NodeStoreError::KeyVersionConflict {
                    expected: expected_key_version,
                });
            }
            let updated = tx
                .execute(
                    "UPDATE nodes
                     SET ed25519_pk = ?1, mldsa65_pk = ?2, key_version = key_version + 1, last_seen_ms = ?3
                     WHERE node_id = ?4 AND key_version = ?5 AND revoked_at_ms IS NULL",
                    params![
                        new_ed25519_pk,
                        new_mldsa65_pk,
                        now_ms as i64,
                        node_id.as_str(),
                        expected_key_version as i64,
                    ],
                )
                .map_err(db_err)?;
            if updated != 1 {
                return Err(NodeStoreError::KeyVersionConflict {
                    expected: expected_key_version,
                });
            }
            let rec = select_node(&tx, &node_id)?
                .ok_or_else(|| NodeStoreError::NodeNotFound(node_id.clone()))?;
            tx.commit().map_err(db_err)?;
            Ok(rec)
        })
        .await
    }

    pub async fn node_upsert_assignment(
        &self,
        row: NodeAssignmentRow,
    ) -> Result<(), NodeStoreError> {
        self.nodes_op(move |conn| {
            conn.execute(
                "INSERT INTO node_assignments (
                    assignment_id, node_id, session_id, slot_id, repo_key,
                    lease_epoch, base_rev, state, last_event_seq, created_at_ms, updated_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                 ON CONFLICT(assignment_id) DO UPDATE SET
                    slot_id = CASE WHEN excluded.slot_id != '' THEN excluded.slot_id ELSE node_assignments.slot_id END,
                    lease_epoch = excluded.lease_epoch,
                    base_rev = excluded.base_rev,
                    state = excluded.state,
                    last_event_seq = CASE
                        WHEN excluded.lease_epoch > node_assignments.lease_epoch THEN excluded.last_event_seq
                        ELSE MAX(node_assignments.last_event_seq, excluded.last_event_seq)
                    END,
                    updated_at_ms = excluded.updated_at_ms
                 WHERE excluded.lease_epoch >= node_assignments.lease_epoch",
                params![
                    row.assignment_id,
                    row.node_id.as_str(),
                    row.session_id,
                    row.slot_id.0,
                    row.repo_key.as_str(),
                    row.lease_epoch as i64,
                    row.base_rev.0,
                    row.state,
                    row.last_event_seq as i64,
                    row.created_at_ms as i64,
                    row.updated_at_ms as i64,
                ],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    pub async fn node_update_assignment_state(
        &self,
        assignment_id: String,
        lease_epoch: u64,
        state: String,
        updated_at_ms: u64,
    ) -> Result<bool, NodeStoreError> {
        self.nodes_op(move |conn| {
            let rows = conn
                .execute(
                    "UPDATE node_assignments
                     SET state = ?1, updated_at_ms = ?2
                     WHERE assignment_id = ?3 AND lease_epoch = ?4",
                    params![
                        state,
                        updated_at_ms as i64,
                        assignment_id,
                        lease_epoch as i64
                    ],
                )
                .map_err(db_err)?;
            Ok(rows == 1)
        })
        .await
    }

    pub async fn node_update_assignment_last_event_seq(
        &self,
        assignment_id: String,
        lease_epoch: u64,
        last_event_seq: u64,
        updated_at_ms: u64,
    ) -> Result<bool, NodeStoreError> {
        self.nodes_op(move |conn| {
            let rows = conn
                .execute(
                    "UPDATE node_assignments
                     SET last_event_seq = MAX(last_event_seq, ?1), updated_at_ms = ?2
                     WHERE assignment_id = ?3 AND lease_epoch = ?4 AND last_event_seq < ?1",
                    params![
                        last_event_seq as i64,
                        updated_at_ms as i64,
                        assignment_id,
                        lease_epoch as i64
                    ],
                )
                .map_err(db_err)?;
            Ok(rows == 1)
        })
        .await
    }

    pub async fn node_list_assignments(
        &self,
        node_id: Option<NodeId>,
    ) -> Result<Vec<NodeAssignmentRow>, NodeStoreError> {
        self.nodes_op(move |conn| {
            let mut out = Vec::new();
            let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<NodeAssignmentRow> {
                let repo_key_raw: String = r.get(4)?;
                let repo_key = RepoKey::parse(repo_key_raw).map_err(|msg| {
                    rusqlite::Error::FromSqlConversionFailure(
                        4,
                        rusqlite::types::Type::Text,
                        Box::new(std::io::Error::new(std::io::ErrorKind::InvalidData, msg)),
                    )
                })?;
                Ok(NodeAssignmentRow {
                    assignment_id: r.get(0)?,
                    node_id: NodeId(r.get(1)?),
                    session_id: r.get(2)?,
                    slot_id: SlotId(r.get(3)?),
                    repo_key,
                    lease_epoch: u64::try_from(r.get::<_, i64>(5)?).unwrap_or(0),
                    base_rev: Revision(r.get(6)?),
                    state: r.get(7)?,
                    last_event_seq: u64::try_from(r.get::<_, i64>(8)?).unwrap_or(0),
                    created_at_ms: u64::try_from(r.get::<_, i64>(9)?).unwrap_or(0),
                    updated_at_ms: u64::try_from(r.get::<_, i64>(10)?).unwrap_or(0),
                })
            };
            if let Some(nid) = node_id {
                let mut stmt = conn
                    .prepare(
                        "SELECT assignment_id, node_id, session_id, slot_id, repo_key,
                                lease_epoch, base_rev, state, last_event_seq, created_at_ms, updated_at_ms
                         FROM node_assignments
                         WHERE node_id = ?1
                         ORDER BY created_at_ms ASC",
                    )
                    .map_err(db_err)?;
                for row in stmt
                    .query_map(params![nid.as_str()], map_row)
                    .map_err(db_err)?
                {
                    out.push(row.map_err(db_err)?);
                }
            } else {
                let mut stmt = conn
                    .prepare(
                        "SELECT assignment_id, node_id, session_id, slot_id, repo_key,
                                lease_epoch, base_rev, state, last_event_seq, created_at_ms, updated_at_ms
                         FROM node_assignments
                         ORDER BY created_at_ms ASC",
                    )
                    .map_err(db_err)?;
                for row in stmt.query_map([], map_row).map_err(db_err)? {
                    out.push(row.map_err(db_err)?);
                }
            }
            Ok(out)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::crypto::{hash_enrollment_secret, random_bytes_32, HybridKeypair};
    use crate::store::schema::{open_or_recover_disk, DbLockGuard, CURRENT_SCHEMA_VERSION};

    #[tokio::test]
    async fn enrollment_token_single_use_expiry_revocation_rotation_and_assignments() {
        let store = StateStore::in_memory();
        let kp1 = HybridKeypair::generate().unwrap();
        let kp2 = HybridKeypair::generate().unwrap();
        let repo_key = RepoKey::parse("spindle").unwrap();

        // 1. Expired token is rejected without creating a node.
        let exp_secret = random_bytes_32().unwrap();
        let exp_hash = hash_enrollment_secret(&exp_secret);
        store
            .node_create_enrollment_token(EnrollmentTokenRow {
                token_hash: exp_hash,
                name: Some("expired-box".into()),
                allowed_repos: vec![repo_key.clone()],
                allow_private_rooms: false,
                created_at_ms: 1_000,
                expires_at_ms: 2_000,
            })
            .await
            .unwrap();
        let err = store
            .node_consume_enrollment_token(
                exp_hash,
                2_000,
                EnrollNodeInput {
                    node_id: kp1.node_id(),
                    requested_name: "mac-studio".into(),
                    ed25519_pk: kp1.public_key().ed25519_pk.clone(),
                    mldsa65_pk: kp1.public_key().mldsa65_pk.clone(),
                    labels: vec!["macos".into()],
                    capabilities: NodeCapabilities::default(),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err, NodeStoreError::TokenExpired);
        assert!(store.node_get(kp1.node_id()).await.unwrap().is_none());

        // 2. Valid token consumes atomically once; second attempt MUST fail.
        let secret = random_bytes_32().unwrap();
        let hash = hash_enrollment_secret(&secret);
        store
            .node_create_enrollment_token(EnrollmentTokenRow {
                token_hash: hash,
                name: Some("mac-studio".into()),
                allowed_repos: vec![repo_key.clone()],
                allow_private_rooms: false,
                created_at_ms: 1_000,
                expires_at_ms: 10_000,
            })
            .await
            .unwrap();

        let rec = store
            .node_consume_enrollment_token(
                hash,
                5_000,
                EnrollNodeInput {
                    node_id: kp1.node_id(),
                    requested_name: "ignored-when-preassigned".into(),
                    ed25519_pk: kp1.public_key().ed25519_pk.clone(),
                    mldsa65_pk: kp1.public_key().mldsa65_pk.clone(),
                    labels: vec!["macos".into(), "metal".into()],
                    capabilities: NodeCapabilities {
                        os: "macos".into(),
                        arch: "arm64".into(),
                        cpu_cores: 16,
                        memory_gib: 64,
                        gpu: Some("apple-metal".into()),
                        drivers: vec!["pi".into()],
                        backends: vec![],
                        toolchains: vec!["cargo".into()],
                        labels: vec!["macos".into(), "metal".into()],
                    },
                },
            )
            .await
            .unwrap();
        assert_eq!(rec.name, "mac-studio");
        assert_eq!(rec.key_version, 1);
        assert!(!rec.allow_private_rooms);
        assert_eq!(rec.allowed_repos, vec![repo_key.clone()]);

        // Second use of the same token fails with TokenAlreadyUsed.
        let err2 = store
            .node_consume_enrollment_token(
                hash,
                5_001,
                EnrollNodeInput {
                    node_id: kp2.node_id(),
                    requested_name: "attacker".into(),
                    ed25519_pk: kp2.public_key().ed25519_pk.clone(),
                    mldsa65_pk: kp2.public_key().mldsa65_pk.clone(),
                    labels: vec![],
                    capabilities: NodeCapabilities::default(),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err2, NodeStoreError::TokenAlreadyUsed);

        // 3. Key rotation bumps key_version atomically with CAS check.
        let rotated = store
            .node_rotate_keys(
                kp1.node_id(),
                1,
                kp2.public_key().ed25519_pk.clone(),
                kp2.public_key().mldsa65_pk.clone(),
                6_000,
            )
            .await
            .unwrap();
        assert_eq!(rotated.key_version, 2);
        assert_eq!(rotated.ed25519_pk, kp2.public_key().ed25519_pk);
        assert_eq!(
            store
                .node_rotate_keys(
                    kp1.node_id(),
                    1,
                    kp1.public_key().ed25519_pk.clone(),
                    kp1.public_key().mldsa65_pk.clone(),
                    6_001,
                )
                .await
                .unwrap_err(),
            NodeStoreError::KeyVersionConflict { expected: 1 }
        );

        // 4. Policy update & instant revocation.
        let updated = store
            .node_update_policy(kp1.node_id(), Some(true), None, None)
            .await
            .unwrap();
        assert!(updated.allow_private_rooms);
        assert!(!updated.is_revoked());

        let revoked = store
            .node_update_policy(kp1.node_id(), None, None, Some(7_000))
            .await
            .unwrap();
        assert!(revoked.is_revoked());
        assert_eq!(revoked.revoked_at_ms, Some(7_000));
        // Repeated revoke preserves original revocation timestamp.
        let revoked_again = store
            .node_update_policy(kp1.node_id(), None, None, Some(9_999))
            .await
            .unwrap();
        assert_eq!(revoked_again.revoked_at_ms, Some(7_000));
        assert_eq!(
            revoked.to_summary(Some(NodeHealth::Online), 0).status,
            NodeHealth::Revoked
        );

        // Revoked node cannot rotate keys or update capabilities.
        assert_eq!(
            store
                .node_rotate_keys(
                    kp1.node_id(),
                    2,
                    kp1.public_key().ed25519_pk.clone(),
                    kp1.public_key().mldsa65_pk.clone(),
                    7_100,
                )
                .await
                .unwrap_err(),
            NodeStoreError::NodeRevoked(kp1.node_id())
        );

        // 5. Assignments roundtrip and lease_epoch state guard.
        store
            .node_upsert_assignment(NodeAssignmentRow {
                assignment_id: "asgn-1".into(),
                node_id: kp1.node_id(),
                session_id: "sess-1".into(),
                slot_id: SlotId("slot-1".into()),
                repo_key: repo_key.clone(),
                lease_epoch: 1,
                base_rev: Revision("0123456789abcdef0123456789abcdef01234567".into()),
                state: "active".into(),
                last_event_seq: 0,
                created_at_ms: 5_500,
                updated_at_ms: 5_500,
            })
            .await
            .unwrap();
        assert!(!store
            .node_update_assignment_state("asgn-1".into(), 99, "revoked".into(), 6_000)
            .await
            .unwrap());
        assert!(store
            .node_update_assignment_state("asgn-1".into(), 1, "revoked".into(), 6_000)
            .await
            .unwrap());
        let rows = store
            .node_list_assignments(Some(kp1.node_id()))
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state, "revoked");

        // Advance lease_epoch to 3, then ensure stale upsert at lease_epoch 2 cannot regress it.
        store
            .node_upsert_assignment(NodeAssignmentRow {
                assignment_id: "asgn-1".into(),
                node_id: kp1.node_id(),
                session_id: "sess-1".into(),
                slot_id: SlotId("slot-1".into()),
                repo_key: repo_key.clone(),
                lease_epoch: 3,
                base_rev: Revision("0123456789abcdef0123456789abcdef01234567".into()),
                state: "active".into(),
                last_event_seq: 42,
                created_at_ms: 5_500,
                updated_at_ms: 6_500,
            })
            .await
            .unwrap();
        store
            .node_upsert_assignment(NodeAssignmentRow {
                assignment_id: "asgn-1".into(),
                node_id: kp1.node_id(),
                session_id: "sess-1".into(),
                slot_id: SlotId("slot-1".into()),
                repo_key: repo_key.clone(),
                lease_epoch: 2,
                base_rev: Revision("0123456789abcdef0123456789abcdef01234567".into()),
                state: "stale".into(),
                last_event_seq: 1,
                created_at_ms: 5_500,
                updated_at_ms: 7_000,
            })
            .await
            .unwrap();
        let rows2 = store
            .node_list_assignments(Some(kp1.node_id()))
            .await
            .unwrap();
        assert_eq!(rows2[0].lease_epoch, 3);
        assert_eq!(rows2[0].state, "active");

        // Corrupt allowed_repos_json MUST fail closed (never silently fall back to []).
        let bad_node_id = kp1.node_id();
        store
            .nodes_op(move |conn| {
                conn.execute(
                    "UPDATE nodes SET allowed_repos_json = '{not-valid-json' WHERE node_id = ?1",
                    params![bad_node_id.as_str()],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await
            .unwrap();
        assert!(matches!(
            store.node_get(kp1.node_id()).await,
            Err(NodeStoreError::Database(_))
        ));
        assert!(matches!(
            store.node_list().await,
            Err(NodeStoreError::Database(_))
        ));
    }

    #[test]
    fn v33_migration_is_idempotent_from_v32() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("cant.db");
        let lock = DbLockGuard::acquire(
            &dir.path().join("cant.db.lock"),
            std::time::Duration::from_secs(1),
        )
        .unwrap();
        let (conn, _) = open_or_recover_disk(&db_path, &lock).unwrap();
        let uv: u32 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        assert_eq!(uv, CURRENT_SCHEMA_VERSION);
        assert_eq!(uv, 33);

        // Simulate a v32 DB without v33 tables -> upgrades cleanly to v33.
        conn.execute_batch(
            "DROP TABLE nodes; DROP TABLE node_enrollment_tokens; DROP TABLE node_assignments; PRAGMA user_version = 32;",
        )
        .unwrap();
        drop(conn);

        let (conn2, _) = open_or_recover_disk(&db_path, &lock).unwrap();
        let uv2: u32 = conn2
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        assert_eq!(uv2, 33);
        for table in ["nodes", "node_enrollment_tokens", "node_assignments"] {
            let exists: i64 = conn2
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
                    params![table],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(exists, 1, "expected table {table} after v32->v33 migration");
        }

        // Rewind user_version to 32 while v33 tables already exist -> idempotent reopen.
        conn2.pragma_update(None, "user_version", 32u32).unwrap();
        drop(conn2);
        let (conn3, _) = open_or_recover_disk(&db_path, &lock).unwrap();
        let uv3: u32 = conn3
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        assert_eq!(uv3, 33);
    }
}
