//! A mounted value is private data. Only an explicit RPC runs the published function.
use super::*;
use cant_host::comms::env::{CasExpectation, RoomSetOpts};
use cant_protocol::{
    daemon::{RoomBindingKind, RoomBindingRevision as Pin, RoomEnvSnapshot},
    runner::PreludeExport,
};

const SHOW: &str = r#"(fn [s] (view/text (get-in s ["data" "value" "buildID"])))"#;
const PRELUDE: &str = r#"
(defn view/text [text] {"kind" "demo.card/v1" "text" text})
(defn view/binding [key revision] {"key" key "revision" revision})
(defn view/heading [text] {"heading" text})
(defn view/button [label &named id compute data]
  {"button" label "id" id "compute" compute "data" data})
(defn view/column [children &named gap]
  {"kind" "demo.card/v1" "children" children "gap" gap})
(defn view/attempt []
  (cant/attempt (fn [] ((cant/resolve "tools/demo/read") {"unexpected" true})))
  (view/text "caught"))"#;
const CARD: &str = r#"(def card
  (view/column
    [(view/heading "Build")
     (view/button "Show ID" :id "show"
       :compute (view/binding (get saved :key) (get saved :rev)) :data "room/report")]
    :gap 1))
(tools/demo/read {"once" 1}) card"#;

fn view(reply: &ReplToolResponse) -> &Value {
    assert!(!reply.is_error, "{}", reply.text);
    let raw = reply.raw_value.as_ref().unwrap();
    assert_eq!(raw["kind"], "janet");
    raw.get("view").expect("missing private view")
}

fn card(pin: &Pin) -> Value {
    json!({"kind":"demo.card/v1", "gap":1, "children":[
        {"heading":"Build"},
        {"button":"Show ID", "id":"show", "compute":pin, "data":"room/report"}
    ]})
}

fn binding(snapshot: &RoomEnvSnapshot, key: &str) -> Pin {
    let item = snapshot.bindings.iter().find(|b| b.key == key).unwrap();
    Pin {
        key: item.key.clone(),
        revision: item.rev,
    }
}

impl Wire {
    async fn snapshot(&self, channel: &str) -> RoomEnvSnapshot {
        let Response::RoomEnv { snapshot } = self
            .rpc(Request::RoomEnvSnapshot {
                channel: channel.into(),
                session_id: Some(VIEWER.into()),
            })
            .await
        else {
            panic!("missing room snapshot")
        };
        snapshot
    }

    pub(super) async fn seed_views(&self) {
        let Response::ChannelOpened { channel, .. } = self
            .rpc(Request::ChannelOpenPrivate {
                session_id: VIEWER.into(),
                handle: "demo".into(),
                cwd: self.key.cwd.clone(),
                name: Some("cards".into()),
                prompts: Default::default(),
                group: None,
                workspaces: Some(vec![]),
                ephemeral: false,
            })
            .await
        else {
            panic!("private room")
        };
        let route = stamp(channel);
        let exports = ["text", "binding", "heading", "button", "column", "attempt"]
            .into_iter()
            .map(|name| PreludeExport {
                name: format!("view/{name}"),
                signature: format!("(view/{name} ...)"),
                doc: None,
            })
            .collect();
        let mounted = self
            .rpc(Request::MountPrelude {
                name: "cards".into(),
                language: "janet".into(),
                preview_kinds: vec!["demo.card/v1".into()],
                source: PRELUDE.into(),
                exports,
            })
            .await;
        assert!(
            matches!(mounted, Response::PreludeMounted { updated: true, .. }),
            "{mounted:?}"
        );
        let publish = format!(
            r#"(room/put "room/report" {{"buildID" "A7" "details" {{"basedOn" false "note" cant/null}}}} :based-on 0)
            (def saved (room/publish-fn "room/show-id" `{SHOW}` :based-on 0)) saved"#
        );
        let receipt = self
            .repl(request(self.key.clone(), Some(&route), eval(&publish)))
            .await;
        envelope(&receipt);
        let id = &receipt.workspace_id;
        let before = self.snapshot(&route.channel_id).await;
        assert_eq!((before.rev, before.bindings.len()), (2, 2));
        let function = before
            .bindings
            .iter()
            .find(|b| b.key == "room/show-id")
            .unwrap();
        assert_eq!(
            function.kind,
            RoomBindingKind::Fn {
                language: "janet".into(),
                source: SHOW.into(),
                params: vec![]
            }
        );
        assert!(function.rev > binding(&before, "room/report").revision);

        let shown = self.repl(self.attached(id, eval(CARD))).await;
        let pin: Pin =
            serde_json::from_value(view(&shown)["children"][1]["compute"].clone()).unwrap();
        assert_eq!(pin, binding(&before, "room/show-id"));
        assert_eq!(view(&shown), &card(&pin));
        let n = shown.submission_id.unwrap();
        let hist = self.repl(self.attached(id, history(n))).await;
        assert!(hist.text.ends_with(CARD) && hist.raw_value.unwrap().get("view").is_none());
        let recall = self
            .repl(self.attached(id, eval(&format!("(results/get {n})"))))
            .await;
        assert_eq!(view(&recall), view(&shown));
        for code in ["(print card) nil", "[card]", r#"{"kind" "unregistered"}"#] {
            envelope(&self.repl(self.attached(id, eval(code))).await);
        }
        for code in [
            r#"(view/text "cant_handle_demo")"#,
            r#"(view/text {"cant_lease_demo" true})"#,
        ] {
            let reply = self.repl(self.attached(id, eval(code))).await;
            envelope(&reply);
            assert!(reply.text.contains("[redacted]"));
            assert!(!serde_json::to_string(&reply).unwrap().contains("_demo"));
        }
        let long = "x".repeat(40 * 1024);
        let large = self
            .repl(self.attached(id, eval(&format!(r#"(view/text "{long}")"#))))
            .await;
        assert_eq!(view(&large)["text"], long);
        assert_eq!(large.raw_value.unwrap()["truncated"], true);
        assert_eq!(self.snapshot(&route.channel_id).await.rev, before.rev);
        fs::write("pin", serde_json::to_vec(&pin).unwrap()).unwrap();
    }

    async fn compute(&self, channel: &str, pin: &Pin, state: Value) -> Response {
        self.rpc(Request::RoomComputeData {
            channel_id: channel.into(),
            session_id: VIEWER.into(),
            key: pin.key.clone(),
            revision: pin.revision,
            state,
            data: "room/report".into(),
        })
        .await
    }

    async fn refused(&self, channel: &str, pin: &Pin, state: Value, reason: &str) {
        let reply = self.compute(channel, pin, state).await;
        let Response::Error { message } = reply else {
            panic!("unexpected computation: {reply:?}")
        };
        assert!(message.contains(reason), "{message}");
    }

    async fn check_result(&self, snapshot: &RoomEnvSnapshot, pin: &Pin, text: &str) {
        let reply = self.compute(&snapshot.channel_id, pin, json!({})).await;
        let Response::RoomComputeData {
            channel_id,
            key,
            revision,
            value,
            data,
        } = reply
        else {
            panic!("{reply:?}")
        };
        assert_eq!(channel_id, snapshot.channel_id);
        assert_eq!(&Pin { key, revision }, pin);
        assert_eq!(data, binding(snapshot, "room/report"));
        assert_eq!(value, json!({"kind":"demo.card/v1", "text":text}));
        assert_eq!(self.snapshot(&channel_id).await.rev, snapshot.rev);
    }

    pub(super) async fn recover_views(&self, mgr: &ReplManager) {
        let pin: Pin = serde_json::from_slice(&fs::read("pin").unwrap()).unwrap();
        let Response::Channels { channels } = self
            .rpc(Request::ListChannels {
                session_id: Some(VIEWER.into()),
                include_closed: false,
            })
            .await
        else {
            panic!("channel list")
        };
        let [room] = channels.try_into().unwrap();
        let route = stamp(room);
        let channel = &route.channel_id;
        let first = self.snapshot(channel).await;
        assert!(mgr.list_workspaces().await.is_empty());
        self.check_result(&first, &pin, "A7").await;
        let Response::RoomEnv { snapshot } = self
            .rpc(Request::RoomEnvSet {
                channel: channel.clone(),
                name: "room/report".into(),
                shared: true,
                doc: None,
                session_id: Some(VIEWER.into()),
                value: json!({"buildID":"B8"}),
            })
            .await
        else {
            panic!("replace shared input")
        };
        assert!(binding(&snapshot, "room/report").revision > first.rev);
        self.check_result(&snapshot, &pin, "B8").await;
        let forged = json!({"data":{"value":{"buildID":"forged"}}});
        self.refused(channel, &pin, forged, "must come from a shared binding")
            .await;
        assert!(mgr.list_workspaces().await.is_empty());

        // Metadata restores the workspace, but only an explicit return can show a view.
        let describe = ReplRequest::Describe {
            name: "view/text".into(),
        };
        let meta = self
            .repl(request(self.key.clone(), Some(&route), describe))
            .await;
        assert!(
            meta.text.contains("Restored Janet definitions"),
            "{}",
            meta.text
        );
        assert!(meta.raw_value.unwrap().get("view").is_none());
        let id = &meta.workspace_id;
        let recalled = self
            .repl(self.attached(id, eval(r#"(tools/demo/read {"fresh" 2}) card"#)))
            .await;
        assert_eq!(view(&recalled), &card(&pin));
        assert_eq!(self.snapshot(channel).await.rev, snapshot.rev);

        let change = r#"(room/publish-fn "room/show-id" `(fn [s] (view/attempt))` :based-on (get saved :rev))"#;
        envelope(&self.repl(self.attached(id, eval(change))).await);
        let current = binding(&self.snapshot(channel).await, &pin.key);
        assert!(current.revision > snapshot.rev);
        self.refused(channel, &pin, json!({}), "revision changed")
            .await;
        self.refused(channel, &current, json!({}), "computation failed")
            .await;

        // No function setter RPC: tag the same valid Janet bytes as another guest.
        let (_, other, _) = mgr
            .comms()
            .room_env_set(
                VIEWER,
                Some(channel),
                RoomSetOpts {
                    name: pin.key,
                    kind: RoomBindingKind::Fn {
                        language: "monty".into(),
                        source: SHOW.into(),
                        params: vec![],
                    },
                    shared: true,
                    doc: None,
                    expectation: CasExpectation::Rev(current.revision),
                },
            )
            .unwrap();
        let foreign = Pin {
            key: other.key,
            revision: other.rev,
        };
        self.refused(
            channel,
            &foreign,
            json!({}),
            "requires monty; the active REPL is janet",
        )
        .await;
        assert_eq!(self.snapshot(channel).await.rev, foreign.revision);
        self.room_guards(id, channel).await;
    }

    async fn room_guards(&self, id: &str, private: &str) {
        let docs = "(doc room/get) (doc room/put) (doc room/publish-fn)";
        let help = self.repl(self.attached(id, eval(docs))).await;
        assert!(!help.is_error, "{}", help.text);
        let text = clean(&help.text);
        assert_eq!(text.matches("RoomRevisionConflict").count(), 2);
        assert!(text.contains(r#":channel "ch-demo" :public-only true"#));

        // The saved function revision is now stale. Even a protected failure must
        // retain its exact binding and must not advance the room's revision.
        let before = self.snapshot(private).await;
        for (call, binding, name) in [
            (
                r#"(room/put "room/report" {} :based-on 0)"#,
                "room/put",
                "RoomRevisionConflict",
            ),
            (
                r#"(room/publish-fn "room/show-id" `(fn [x] x)` :based-on (get saved :rev))"#,
                "room/publish-fn",
                "RoomRevisionConflict",
            ),
            (
                r#"(room/put "room/bad/key" {} :based-on 0)"#,
                "room/put",
                "RoomEnvError",
            ),
        ] {
            let code = format!(
                "(let [[ok err] (protect {call})] [ok (get err :binding) (get err :name)])"
            );
            let reply = self.repl(self.attached(id, eval(&code))).await;
            assert_eq!(
                envelope(&reply)["preview"],
                format!(r#"(false "{binding}" "{name}")"#)
            );
        }
        let after = self.snapshot(private).await;
        assert_eq!((after.rev, after.bindings), (before.rev, before.bindings));

        let Response::ChannelOpened { channel, .. } = self
            .rpc(Request::ChannelOpen {
                session_id: Some(VIEWER.into()),
                handle: Some("demo".into()),
                cwd: Some(self.key.cwd.clone()),
                name: Some("reports".into()),
                topic: None,
                message: None,
                group: None,
                workspaces: vec![],
                prompts: None,
                ephemeral: false,
            })
            .await
        else {
            panic!("public room")
        };
        let code = format!(
            r#"(def published (room/put "room/report"
          {{"buildID" "A7" "details" {{"basedOn" false "note" cant/null}}}}
          :channel "{}" :based-on 0))
        (def public (room/get "room/report" :channel (get published :channel-id) :public-only true))
        [(get public "buildID") (get-in public ["details" "basedOn"])
         (= cant/null (get-in public ["details" "note"]))
         (get (room/get "room/report" :public-only false) "buildID")]"#,
            channel.id
        );
        let reply = self.repl(self.attached(id, eval(&code))).await;
        assert_eq!(envelope(&reply)["preview"], r#"("A7" false true "B8")"#);

        // Membership permits ordinary reads here, but not public-only reads.
        let denied = format!(
            r#"(room/get "room/report" :channel "{private}" :public-only true :default false)"#
        );
        let reply = self.repl(self.attached(id, eval(&denied))).await;
        assert!(
            reply.is_error && reply.text.contains("RoomEnvError"),
            "{}",
            reply.text
        );
        assert!(!serde_json::to_string(&reply).unwrap().contains("B8"));
    }
}
