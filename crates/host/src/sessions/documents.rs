//! Room documents are fetched on demand, never routed through Room Env events.

use super::SessionManager;
use cant_protocol::daemon::{DocumentReply, DocumentRequest};
use std::sync::Arc;

pub(crate) enum DocumentCaller {
    LocalKea(String),
    Member(String),
}

impl SessionManager {
    pub(crate) async fn room_document(
        self: &Arc<Self>,
        caller: DocumentCaller,
        channel_id: String,
        request: DocumentRequest,
    ) -> Result<DocumentReply, String> {
        let sessions = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            // Recheck at execution time, without holding a lock across SQLite.
            sessions.check_document_access(&caller, &channel_id, &request)?;
            let store = sessions
                .store
                .as_ref()
                .ok_or("Room document store unavailable.")?;
            store.room_document(&channel_id, request)
        })
        .await
        .map_err(|e| format!("Room document task failed: {e}"))?
    }

    fn check_document_access(
        &self,
        caller: &DocumentCaller,
        channel_id: &str,
        request: &DocumentRequest,
    ) -> Result<(), String> {
        match caller {
            DocumentCaller::LocalKea(viewer) => {
                let inner = self.inner.lock().unwrap();
                let room = self.local_kea_room(&inner, viewer, channel_id)?;
                // Restore preserves the original credit, even if that agent has left.
                let author = match request {
                    DocumentRequest::Create { author, .. }
                    | DocumentRequest::Update { author, .. } => author.as_ref(),
                    _ => None,
                };
                if let Some(id) = author {
                    inner
                        .sessions
                        .get(id)
                        .filter(|agent| agent.live_in(&room))
                        .ok_or("Document author must be a live session bound to this room.")?;
                }
            }
            DocumentCaller::Member(id) => {
                // Public visibility and inherited room hints aren't membership.
                if !matches!(request, DocumentRequest::List | DocumentRequest::Get { .. })
                    || !self
                        .open_room(id, channel_id)
                        .is_some_and(|room| room.member_ids.contains(id))
                {
                    return Err("Unknown or inaccessible room.".into());
                }
            }
        }
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::DocumentCaller::{LocalKea, Member};
    use super::*;
    use crate::comms::{CommsHub, OpenChannelOpts};
    use crate::config::PersistenceConfig;
    use crate::sessions::{
        driver::InteractiveLaunchConfig, pi_rpc::PiLaunchConfig, previews::local_kea_id,
        tests::wait_for_status, StartSessionOpts,
    };
    use crate::store::StateStore;
    use cant_protocol::daemon::SessionStatus;
    use serde_json::json;

    #[tokio::test]
    async fn only_local_kea_can_publish_and_only_explicit_members_can_read_in_steel() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().into()),
            ..Default::default()
        };
        assert_eq!(cfg.resolved_data_dir().as_deref(), Some(dir.path()));
        let store = Arc::new(StateStore::open(&cfg).unwrap().0);
        let hub = Arc::new(CommsHub::with_store(store.clone()));
        let mgr = Arc::new(SessionManager::with_store(
            hub.clone(),
            Default::default(),
            store,
        ));
        let id = hub
            .open_channel(
                "reader",
                dir.path(),
                OpenChannelOpts {
                    name: Some("#demo".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        let local = || LocalKea(local_kea_id());
        let reader = || Member("reader".into());
        let call = |caller, request| mgr.room_document(caller, id.clone(), request);
        let view = json!({"kind":"demo.card/v1","type":"text","text":"North"});
        let create = DocumentRequest::Create {
            id: "map".into(),
            title: "Map".into(),
            author: None,
            value: view.clone(),
        };
        assert!(mgr
            .room_document(local(), "#demo".into(), DocumentRequest::List)
            .await
            .is_err());
        for caller in [LocalKea("reader".into()), reader()] {
            assert!(call(caller, create.clone()).await.is_err());
        }
        let mut changes = hub.subscribe_env_updates();
        assert!(matches!(
            call(local(), create).await.unwrap(),
            DocumentReply::Saved { .. }
        ));
        assert!(changes.try_recv().is_err());
        let listed = call(reader(), DocumentRequest::List).await.unwrap();
        assert!(
            matches!(listed, DocumentReply::List { entries } if entries.len() == 1 && entries[0].id == "map")
        );
        let get = || DocumentRequest::Get {
            id: "map".into(),
            revision: Some(1),
        };
        assert!(matches!(call(reader(), get()).await.unwrap(),
            DocumentReply::Document { value, .. } if value == view));
        assert!(call(Member("outsider".into()), get()).await.is_err());
        hub.archive_channel(None, &id, true).unwrap();
        for caller in [local(), reader()] {
            assert!(call(caller, get()).await.is_err());
        }
        hub.archive_channel(None, &id, false).unwrap();
        hub.leave_channel("reader", &id).unwrap();
        assert!(call(reader(), DocumentRequest::List).await.is_err());
    }

    #[tokio::test]
    async fn author_must_still_be_live_and_bound_to_the_exact_room() {
        let dir = tempfile::tempdir().unwrap();
        let script = r#"read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{}}'
exec sleep 30"#;
        let launch = InteractiveLaunchConfig {
            pi: PiLaunchConfig {
                program: "/bin/sh".into(),
                prefix_args: vec!["-c".into(), script.into()],
            },
            ..Default::default()
        };
        let hub = Arc::new(CommsHub::new());
        let mgr = Arc::new(SessionManager::with_launch_config(hub.clone(), launch));
        let mut events = mgr.subscribe_events();
        let agent = mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: dir.path().display().to_string(),
                channel: Some("#demo".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &agent.id, SessionStatus::Idle).await;
        let room = agent.channel_id.unwrap();
        let other = hub
            .open_private_room(
                &local_kea_id(),
                "local",
                dir.path(),
                None,
                Default::default(),
            )
            .unwrap();
        let check = |channel: &str| {
            mgr.check_document_access(
                &LocalKea(local_kea_id()),
                channel,
                &DocumentRequest::Update {
                    id: "map".into(),
                    expected: 1,
                    author: Some(agent.id.clone()),
                    value: json!(null),
                },
            )
        };
        check(&room).unwrap();
        assert!(check(&other.id).is_err());
        mgr.stop_session(&agent.id).unwrap();
        assert!(check(&room).is_err());
    }
}
