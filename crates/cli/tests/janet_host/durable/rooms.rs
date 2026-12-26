//! One private listener per child. No CLI, default socket, autostart or real sessions.
use super::*;
use cant_host::{
    comms::{self, OpenChannelOpts},
    daemon::{self, DaemonSocketGuard},
};
use cant_protocol::daemon::{
    ChannelKind, ChannelSummary, ChannelVisibility, DaemonRequest as Request,
    DaemonResponse as Response, ReplRoomRoute as Route,
};
use std::{os::unix::fs::FileTypeExt, path::PathBuf};

// Matches the local workbench under the isolated child's USER=demo.
const VIEWER: &str = "kea-demo";
const EFFECT: &str = "(tools/demo/read {})";
const LIMIT: Duration = Duration::from_secs(45);

#[path = "rooms/mounts.rs"]
mod mounts;
#[path = "rooms/views.rs"]
mod views;

pub(super) enum Scenario {
    Rooms,
    Mounts,
    Views,
}

pub(super) async fn run(root: &Path, seed: bool, scenario: Scenario) {
    let socket = root.join("s");
    assert!(root.is_absolute() && !socket.try_exists().unwrap());
    assert_eq!(root.metadata().unwrap().permissions().mode() & 0o777, 0o700);
    for (key, suffix) in [
        ("CANT_SOCKET", "s"),
        ("CANT_CONFIG", "cfg/config.json"),
        ("CANT_POOL_DIR", "pool"),
        ("CANT_DATA_DIR", "state"),
    ] {
        assert_eq!(
            std::env::var_os(key).unwrap(),
            root.join(suffix).as_os_str()
        );
    }
    let language = match scenario {
        Scenario::Views => pinned::language(root, seed).await,
        Scenario::Rooms | Scenario::Mounts => JanetLanguage::new(WORKER.into()),
    };
    let Disk {
        mgr,
        key,
        session,
        mut rx,
        ..
    } = Disk::with_spec_for(root, spec(), VIEWER, language);
    capabilities::workspace::register(mgr.catalog());
    comms::env_capabilities::register(mgr.catalog());
    if seed && matches!(scenario, Scenario::Views) {
        pinned::concurrent_starts(&mgr, &key).await;
    }
    let mgr = Arc::new(mgr);
    let guard = DaemonSocketGuard::bind(&socket).await.unwrap();
    let meta = socket.symlink_metadata().unwrap();
    assert!(meta.file_type().is_socket());
    assert_eq!(meta.permissions().mode() & 0o777, 0o600);
    let server = tokio::spawn(daemon::run_daemon_with_guard(guard, mgr.clone()));
    let wire = Wire { socket, key };
    let client = async {
        let Response::Pong { pid, languages, .. } = wire.rpc(Request::Ping).await else {
            panic!("missing Pong")
        };
        assert_eq!(pid, std::process::id());
        assert_eq!(languages, ["janet"]);
        match scenario {
            Scenario::Rooms if seed => wire.seed(root, &mgr).await,
            Scenario::Rooms => wire.recover(root, &mgr).await,
            Scenario::Mounts if seed => wire.seed_mounts().await,
            Scenario::Mounts => wire.recover_mounts().await,
            Scenario::Views if seed => wire.seed_views().await,
            Scenario::Views => wire.recover_views(&mgr).await,
        }
        assert!(matches!(wire.rpc(Request::Shutdown).await, Response::Ok));
    };
    tokio::pin!(client);
    loop {
        tokio::select! {
            () = &mut client => break,
            Some(msg) = rx.recv() => {
                let cant_protocol::daemon::WsServerFrame::InvokeCapability { call_id, caller_session_id, tool_name, args } = msg else {
                    panic!("unexpected adapter message");
                };
                assert_eq!(caller_session_id.as_deref(), Some(VIEWER));
                assert_eq!(tool_name, "demo.read");
                restart::record(&args);
                session.resolve_result(&call_id, true, Some(args), None);
            }
        }
    }
    timeout(LIMIT, server).await.unwrap().unwrap().unwrap();
    assert!(rx.is_empty() && !wire.socket.try_exists().unwrap());
}

struct Wire {
    socket: PathBuf,
    key: WorkspaceKey,
}

fn request(key: WorkspaceKey, route: Option<&Route>, request: ReplRequest) -> Request {
    match route {
        Some(route) => Request::ReplRoomV1 {
            key,
            request,
            route: route.clone(),
        },
        None => Request::Repl { key, request },
    }
}

fn stamp(ch: ChannelSummary) -> Route {
    Route {
        channel_id: ch.id,
        epoch: ch.repl_route_epoch.expect("missing route epoch"),
    }
}

fn history(id: u64) -> ReplRequest {
    ReplRequest::History {
        id: Some(id),
        offset: None,
        limit: None,
    }
}

impl Wire {
    async fn rpc(&self, req: Request) -> Response {
        timeout(
            LIMIT,
            daemon::send_daemon_request_if_running(&self.socket, &req),
        )
        .await
        .unwrap()
        .unwrap()
        .expect("private socket unavailable")
    }

    async fn rejected(&self, req: Request) {
        let reply = self.rpc(req).await;
        assert!(
            matches!(reply, Response::Error { .. }),
            "unexpected admission: {reply:?}"
        );
    }

    async fn repl(&self, req: Request) -> ReplToolResponse {
        match self.rpc(req).await {
            Response::Repl(reply) => reply,
            other => panic!("{other:?}"),
        }
    }

    fn attached(&self, id: &str, request: ReplRequest) -> Request {
        Request::ReplAttached {
            key: self.key.clone(),
            workspace_id: id.into(),
            request,
        }
    }

    // Stable order independent of the server's channel list ordering.
    async fn routes(&self, joined: bool) -> [Option<Route>; 4] {
        let Response::Channels { channels } = self
            .rpc(Request::ListChannels {
                session_id: Some(VIEWER.into()),
                include_closed: false,
            })
            .await
        else {
            panic!("channel list")
        };
        let mut routes = [None, None, None, None];
        for ch in channels {
            let i = match (ch.kind, ch.visibility) {
                (ChannelKind::Room, ChannelVisibility::Public) => 0,
                (ChannelKind::Room, ChannelVisibility::Private) => 1,
                (ChannelKind::Direct, ChannelVisibility::Public) => 2,
                _ => panic!("unexpected room kind"),
            };
            assert_eq!(
                ch.member_ids.iter().any(|id| id == VIEWER),
                i != 0 || joined
            );
            assert!(routes[i].replace(stamp(ch)).is_none());
        }
        assert!(routes[..3].iter().all(Option::is_some));
        routes
    }

    async fn seed(&self, root: &Path, mgr: &ReplManager) {
        mgr.comms()
            .open_channel(
                "demo-peer",
                root,
                OpenChannelOpts {
                    name: Some("public".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        let private = Request::ChannelOpenPrivate {
            session_id: VIEWER.into(),
            handle: "demo".into(),
            cwd: self.key.cwd.clone(),
            name: Some("private".into()),
            prompts: Default::default(),
            group: None,
            workspaces: Some(vec![]),
            ephemeral: false,
        };
        assert!(matches!(
            self.rpc(private).await,
            Response::ChannelOpened { .. }
        ));
        mgr.comms()
            .open_channel(
                VIEWER,
                root,
                OpenChannelOpts {
                    to: Some("demo-peer".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        let routes = self.routes(false).await;
        let mut ids = vec![];
        for (i, route) in routes.iter().enumerate() {
            let effect = if i == 0 { r#"(old {"once" 1})"# } else { "" };
            let code = format!(
                r#"(defn marker [] {i}) (workspace/pin "key" {i}) (def old tools/demo/read) {effect} (marker)"#
            );
            let reply = self
                .repl(request(self.key.clone(), route.as_ref(), eval(&code)))
                .await;
            assert_eq!(envelope(&reply)["preview"], i.to_string());
            assert_eq!(reply.submission_id, Some(1));
            if route.is_some() {
                let names = &reply.completion_names;
                assert!(names.iter().any(|n| n == "tools/demo/read"));
                assert!(names.iter().any(|n| n == "room/put"));
                assert!(!names.iter().any(|n| n == "marker"));
            } else {
                assert!(reply.completion_names.is_empty());
            }
            assert!(!ids.contains(&reply.workspace_id));
            ids.push(reply.workspace_id);
        }
        for (i, id) in ids.iter().enumerate() {
            let hist = self.repl(self.attached(id, history(1))).await;
            assert!(hist.text.contains(&format!("(defn marker [] {i})")));
            let reply = self
                .repl(self.attached(
                    id,
                    eval(r#"[(marker) (get (workspace/pins) "key") (results/last)]"#),
                ))
                .await;
            assert_eq!(envelope(&reply)["preview"], format!("({i} {i} {i})"));
            assert_eq!(&reply.workspace_id, id);
            assert!(reply.completion_names.is_empty());
        }
        fs::write("observed", serde_json::to_vec(&(routes, ids)).unwrap()).unwrap();
    }

    async fn recover(&self, root: &Path, mgr: &ReplManager) {
        let (old, previous): ([Option<Route>; 4], [String; 4]) =
            serde_json::from_slice(&fs::read("observed").unwrap()).unwrap();
        let mut routes = self.routes(false).await;
        self.reject_stale(&routes, &old, &previous).await;
        assert!(mgr.list_workspaces().await.is_empty());
        let mut ids = self.restore(&routes, &previous).await;
        self.reset_and_close(root, mgr, &mut routes, &mut ids).await;

        let route = routes[0].as_ref();
        let hist = self
            .repl(request(self.key.clone(), route, history(5)))
            .await;
        assert!(!hist.is_error && hist.completion_names.is_empty());
        let failed = self
            .repl(request(self.key.clone(), route, eval(r#"(error "demo")"#)))
            .await;
        assert!(failed.is_error && failed.completion_names.is_empty());
    }

    async fn reject_stale(
        &self,
        routes: &[Option<Route>; 4],
        old: &[Option<Route>; 4],
        previous: &[String; 4],
    ) {
        for i in 0..4 {
            self.rejected(self.attached(&previous[i], eval(EFFECT)))
                .await;
            if let Some(route) = &old[i] {
                assert_eq!(routes[i].as_ref().unwrap().channel_id, route.channel_id);
                assert_ne!(routes[i], old[i]);
                self.rejected(request(self.key.clone(), Some(route), eval(EFFECT)))
                    .await;
            }
        }
        for (sid, i) in [
            ("stranger", 1),
            ("stranger", 2),
            ("codex-orphan", 3),
            ("mcp-42", 3),
        ] {
            let mut key = self.key.clone();
            key.session_id = sid.into();
            self.rejected(request(key, routes[i].as_ref(), eval(EFFECT)))
                .await;
        }
        let public = &routes[0].as_ref().unwrap().channel_id;
        let mut wrong = self.key.clone();
        wrong.env.insert("CANT_ROOM_CHANNEL".into(), public.clone());
        for i in [1, 3] {
            self.rejected(request(wrong.clone(), routes[i].as_ref(), eval(EFFECT)))
                .await;
        }
        let mut swapped = routes[1].clone().unwrap();
        swapped.channel_id = public.clone();
        self.rejected(request(self.key.clone(), Some(&swapped), eval(EFFECT)))
            .await;
    }

    async fn restore(&self, routes: &[Option<Route>; 4], previous: &[String; 4]) -> Vec<String> {
        let mut ids = vec![];
        for (i, route) in routes.iter().enumerate() {
            let check = self
                .repl(request(
                    self.key.clone(),
                    route.as_ref(),
                    eval("[(marker) (length (workspace/pins)) (length (results/list))]"),
                ))
                .await;
            assert_eq!(envelope(&check)["preview"], format!("({i} 0 0)"));
            assert_eq!(check.submission_id, Some(3));
            assert_ne!(check.workspace_id, previous[i]);
            let id = check.workspace_id;
            assert!(self.repl(self.attached(&id, history(1))).await.is_error);
            let stale = self.repl(self.attached(&id, eval("(old {})"))).await;
            assert!(stale.is_error && stale.text.contains("retired binding"));
            let pinned = self
                .repl(self.attached(&id, eval(&format!(r#"(workspace/pin "key" {i}) (marker)"#))))
                .await;
            assert_eq!(envelope(&pinned)["preview"], i.to_string());
            ids.push(id);
        }
        let fresh = self
            .repl(self.attached(&ids[0], eval(r#"(tools/demo/read {"fresh" 2}) 9"#)))
            .await;
        assert_eq!(envelope(&fresh)["preview"], "9");
        ids
    }

    async fn reset_and_close(
        &self,
        root: &Path,
        mgr: &ReplManager,
        routes: &mut [Option<Route>; 4],
        ids: &mut [String],
    ) {
        // With two room memberships an implicit room/get needs the validated route.
        let public = &routes[0].as_ref().unwrap().channel_id;
        mgr.comms().join_channel(VIEWER, root, public).unwrap();
        let b = routes[1].as_mut().unwrap();
        let notes = Request::RoomEnvSet {
            session_id: Some(VIEWER.into()),
            channel: b.channel_id.clone(),
            name: "notes".into(),
            shared: true,
            doc: None,
            value: json!(17),
        };
        assert!(matches!(self.rpc(notes).await, Response::RoomEnv { .. }));
        for keep in [true, false] {
            self.reset(b, &mut ids[1], keep).await;
        }
        assert_eq!(
            self.repl(self.attached(&ids[1], ReplRequest::Close))
                .await
                .status,
            "ok"
        );
        self.rejected(self.attached(&ids[1], eval(EFFECT))).await;
        assert_eq!(&self.routes(true).await, routes);
        assert_eq!(mgr.list_workspaces().await.len(), 3);
        for i in [0, 2, 3] {
            let hist = self.repl(self.attached(&ids[i], history(5))).await;
            assert!(hist
                .text
                .ends_with(&format!(r#"(workspace/pin "key" {i}) (marker)"#)));
            let sibling = self
                .repl(self.attached(&ids[i], eval(r#"[(marker) (get (workspace/pins) "key")]"#)))
                .await;
            assert_eq!(envelope(&sibling)["preview"], format!("({i} {i})"));
            assert_eq!(sibling.workspace_id, ids[i]);
        }
    }

    async fn reset(&self, b: &mut Route, id: &mut String, keep: bool) {
        let held = request(self.key.clone(), Some(b), eval(EFFECT));
        let session_id = VIEWER.into();
        let channel_id = b.channel_id.clone();
        let reset = if keep {
            Request::ChannelResetKeeping {
                session_id,
                channel_id,
                keep_key: "room/notes".into(),
            }
        } else {
            Request::ChannelReset {
                session_id,
                channel_id,
            }
        };
        let Response::ChannelReset { channel, .. } = self.rpc(reset).await else {
            panic!("reset failed")
        };
        let next = stamp(channel);
        assert_eq!(next.channel_id, b.channel_id);
        assert_ne!(next.epoch, b.epoch);
        self.rejected(held).await;
        self.rejected(self.attached(id, eval(EFFECT))).await;
        let code = r#"[(length (workspace/pins)) (length (results/list)) (room/get "room/notes" :default 0)]"#;
        let reply = self
            .repl(request(self.key.clone(), Some(&next), eval(code)))
            .await;
        assert_eq!(
            envelope(&reply)["preview"],
            if keep { "(0 0 17)" } else { "(0 0 0)" }
        );
        assert_eq!((reply.generation, reply.submission_id), (1, Some(1)));
        assert_ne!(reply.workspace_id, *id);
        self.rejected(self.attached(id, ReplRequest::Close)).await;
        let inspect = ReplRequest::Inspect {
            name: Some("marker".into()),
            origin: None,
            offset: None,
            limit: None,
        };
        let marker = self.repl(self.attached(&reply.workspace_id, inspect)).await;
        assert_eq!(marker.raw_value.unwrap()["kind"], "missing");
        if keep {
            // Prove full reset also discards nonempty replacement state.
            let seed = eval(r#"(defn marker [] 8) (workspace/pin "key" 8) (marker)"#);
            let seeded = self.repl(self.attached(&reply.workspace_id, seed)).await;
            assert_eq!(envelope(&seeded)["preview"], "8");
        }
        *id = reply.workspace_id;
        *b = next;
    }
}
