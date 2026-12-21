//! A doc-only change must not silently replace either a warm VM or a cold image.
use super::*;
use cant_protocol::runner::PreludeExport;

const A: &str = "Original echo.";
const B: &str = "Revised echo.";
const NAME: &str = "fixture";
const EXPORT: &str = "demo/echo";
const SETUP: &str = r#"(def alias demo/echo) (get (alias {"once" 1}) "once")"#;

impl Wire {
    async fn mount(&self, doc: &str) {
        let reply = self
            .rpc(Request::MountPrelude {
                name: NAME.into(),
                language: "janet".into(),
                preview_kinds: vec![],
                source: r#"(defn demo/echo [x] ((cant/resolve "tools/demo/read") x))"#.into(),
                exports: vec![PreludeExport {
                    name: EXPORT.into(),
                    signature: "(demo/echo x)".into(),
                    doc: Some(doc.into()),
                }],
            })
            .await;
        assert!(
            matches!(reply, Response::PreludeMounted { updated: true, .. }),
            "{reply:?}"
        );
    }

    async fn mismatch(&self, req: Request) {
        let Response::Error { message } = self.rpc(req).await else {
            panic!("admitted a turn with different mounts")
        };
        let lower = message.to_ascii_lowercase();
        assert!(
            lower.contains("mount") || lower.contains("prelude"),
            "{message}"
        );
    }

    pub(super) async fn seed_mounts(&self) {
        self.mount(A).await;
        let first = self
            .repl(request(self.key.clone(), None, eval(SETUP)))
            .await;
        assert_eq!(envelope(&first)["preview"], "1");
        assert_eq!(first.submission_id, Some(1));
        let id = first.workspace_id;
        fs::write("old-id", &id).unwrap();

        self.mount(B).await;
        self.mismatch(self.attached(&id, eval(EFFECT))).await;
        let kept = self.repl(self.attached(&id, history(1))).await;
        assert!(
            !kept.is_error && kept.text.ends_with(SETUP),
            "{}",
            kept.text
        );
        assert_eq!(kept.workspace_id, id);

        self.mount(A).await;
        let retry = self
            .repl(self.attached(&id, eval("[(= alias demo/echo) (length (results/list))]")))
            .await;
        assert_eq!(envelope(&retry)["preview"], "(true 1)");
        assert_eq!(retry.workspace_id, id);
        assert_eq!(retry.submission_id, Some(2));
        assert!(!retry.text.contains("Warning:"));
        self.mount(B).await; // Persist B alongside the last successful A checkpoint.
    }

    async fn reject_cold(&self) {
        self.mismatch(request(self.key.clone(), None, eval(EFFECT)))
            .await;
        let Response::Workspaces { workspaces } = self.rpc(Request::ListWorkspaces).await else {
            panic!("workspace list")
        };
        assert!(workspaces.is_empty());
    }

    pub(super) async fn recover_mounts(&self) {
        let Response::Preludes { preludes } = self.rpc(Request::ListPreludes).await else {
            panic!("prelude list")
        };
        assert_eq!(preludes.len(), 1);
        assert_eq!(preludes[0].name, NAME);
        assert_eq!(preludes[0].exports[0].doc.as_deref(), Some(B));
        self.reject_cold().await;
        assert!(matches!(
            self.rpc(Request::UnmountPrelude { name: NAME.into() })
                .await,
            Response::Ok
        ));
        assert!(matches!(
            self.rpc(Request::ListPreludes).await,
            Response::Preludes { preludes } if preludes.is_empty()
        ));
        self.reject_cold().await;

        self.mount(A).await;
        let code = r#"[(= alias demo/echo) (get (alias {"fresh" 2}) "fresh")]"#;
        let restored = self.repl(request(self.key.clone(), None, eval(code))).await;
        assert_eq!(envelope(&restored)["preview"], "(true 2)");
        assert!(restored.text.contains("Restored Janet definitions"));
        assert_eq!(restored.submission_id, Some(3));
        assert_ne!(restored.workspace_id, fs::read_to_string("old-id").unwrap());

        // Only an explicit close permits a fresh workspace with B.
        self.mount(B).await;
        let closed = self
            .repl(self.attached(&restored.workspace_id, ReplRequest::Close))
            .await;
        assert_eq!(closed.status, "ok");
        let describe = ReplRequest::Describe {
            name: EXPORT.into(),
        };
        let fresh = self.repl(request(self.key.clone(), None, describe)).await;
        assert_eq!(fresh.raw_value.unwrap()["doc"], B);
        assert_ne!(fresh.workspace_id, restored.workspace_id);
        let next = self
            .repl(self.attached(&fresh.workspace_id, eval("42")))
            .await;
        assert_eq!(envelope(&next)["preview"], "42");
        assert_eq!(next.submission_id, Some(1));
    }
}
