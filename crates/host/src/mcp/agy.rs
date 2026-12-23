//! Antigravity may multiplex conversations through one MCP process. Without a
//! managed launch, each call must bring its own non-worker hook context.
use super::*;
use cant_protocol::daemon::ReplLaunchId;
use std::ffi::OsString;
use tokio::net::UnixStream;

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Target {
    Hook,
    Managed {
        session_id: String,
        cwd: String,
        launch: ReplLaunchId,
    },
}

fn valid_cwd(cwd: &str) -> bool {
    Path::new(cwd).is_absolute() && cwd.len() <= 4096 && !cwd.contains('\0')
}

impl Target {
    pub(super) fn from_env() -> Result<Self, String> {
        Self::select(|key| std::env::var_os(key))
    }

    fn select(get: impl Fn(&str) -> Option<OsString>) -> Result<Self, String> {
        let Some(launch) = get("CANT_REPL_LAUNCH") else {
            Direct::check_routes(get)?;
            return Ok(Self::Hook);
        };
        const INVALID: &str = "Invalid managed Antigravity MCP launch.";
        let required = |key| get(key).and_then(|s| s.into_string().ok()).ok_or(INVALID);
        let session_id = required("CANT_WORKER_SESSION_ID")?;
        let cwd = required("CANT_AGY_CWD")?;
        let launch = launch.into_string().map_err(|_| INVALID)?;
        let uuid = uuid::Uuid::parse_str(&launch).map_err(|_| INVALID)?;
        if required("CANT_WORKER")? != "1"
            || [
                "CANT_WORKER_TURNS",
                "CODEX_THREAD_ID",
                "CANT_SESSION_ID",
                "CANT_CHANNEL",
            ]
            .iter()
            .any(|key| get(key).is_some())
            || session_id.is_empty()
            || session_id.trim() != session_id
            || session_id.len() > 512
            || !valid_cwd(&cwd)
            || uuid.to_string() != launch
            || uuid.get_version_num() != 4
            || uuid.get_variant() != uuid::Variant::RFC4122
        {
            return Err(INVALID.into());
        }
        Ok(Self::Managed {
            session_id,
            cwd,
            launch: ReplLaunchId(launch),
        })
    }

    pub(super) fn scope(&self, expected: GuestId, args: &mut Value) -> Option<(String, String)> {
        strip_host_ui_fields(args);
        let fields = args.as_object_mut()?;
        if fields
            .remove("language")
            .is_some_and(|value| value != expected.as_str())
        {
            return None;
        }
        let sid = fields.remove("sessionId");
        let cwd = fields.remove("cwd");
        match self {
            Self::Managed {
                session_id,
                cwd: expected,
                ..
            } => {
                if sid.is_some_and(|v| v.as_str() != Some(session_id.as_str()))
                    || cwd.is_some_and(|v| v.as_str() != Some(expected.as_str()))
                {
                    return None;
                }
                Some((session_id.clone(), expected.clone()))
            }
            Self::Hook => {
                let sid = Direct::parse(sid?.as_str()?.to_owned()).ok()?;
                let cwd = cwd?.as_str()?.to_owned();
                valid_cwd(&cwd).then(|| (sid.into_session_id(), cwd))
            }
        }
    }

    // No launch IDs or untagged requests go to a wrong-language listener.
    pub(super) async fn check_aux(
        &self,
        stream: &mut UnixStream,
        expected: GuestId,
        guest: GuestId,
    ) -> Result<(), String> {
        if guest != expected {
            let name = match expected {
                GuestId::Janet => "Janet",
                GuestId::Monty => "Monty",
            };
            return Err(format!("Antigravity MCP requires a running {name} daemon."));
        }
        if let Self::Managed {
            session_id,
            cwd,
            launch,
        } = self
        {
            let check = DaemonRequest::CheckAgyLaunchV1 {
                session_id: session_id.clone(),
                cwd: cwd.clone(),
                launch: launch.clone(),
            };
            if !matches!(
                crate::daemon::exchange(stream, &check).await?,
                DaemonResponse::Ok
            ) {
                return Err("Invalid or stale Antigravity launch.".into());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn managed(key: &str) -> Option<OsString> {
        Some(
            match key {
                "CANT_WORKER" => "1",
                "CANT_WORKER_SESSION_ID" => "sess_demo",
                "CANT_AGY_CWD" => "/workspace/demo",
                "CANT_REPL_LAUNCH" => "12345678-90ab-4cde-8123-456789abcdef",
                _ => return None,
            }
            .into(),
        )
    }

    #[test]
    fn launch_is_all_or_nothing_and_hooks_cannot_retarget_it() {
        for marker in [
            "CANT_WORKER",
            "CANT_WORKER_SESSION_ID",
            "CANT_AGY_CWD",
            "CANT_REPL_LAUNCH",
        ] {
            assert!(Target::select(|key| if key == marker { None } else { managed(key) }).is_err());
        }
        for (marker, value) in [
            ("CANT_WORKER_TURNS", "managed"),
            ("CANT_WORKER", "0"),
            ("CANT_AGY_CWD", "relative"),
            ("CANT_REPL_LAUNCH", "bad"),
        ] {
            assert!(Target::select(|key| if key == marker {
                Some(value.into())
            } else {
                managed(key)
            })
            .is_err());
        }
        let target = Target::select(managed).unwrap();
        let mut args = json!({"op":"history", "sessionId":"sess_demo", "cwd":"/workspace/demo", "toolSummary":"Read history"});
        let expected = Some(("sess_demo".into(), "/workspace/demo".into()));
        assert_eq!(target.scope(GuestId::Janet, &mut args), expected);
        assert_eq!(target.scope(GuestId::Janet, &mut json!({})), expected);
        assert_eq!(args, json!({"op":"history"}));
        for mut bad in [
            json!({"cwd":"/workspace/other"}),
            json!({"sessionId":null}),
            json!({"sessionId":"other"}),
            json!({"language":"monty"}),
        ] {
            assert!(target.scope(GuestId::Janet, &mut bad).is_none());
        }
        // Monty managed agy accepts monty (or omitted) and rejects janet.
        let mut monty_args = json!({"language":"monty", "op":"history"});
        assert_eq!(target.scope(GuestId::Monty, &mut monty_args), expected);
        assert!(target
            .scope(GuestId::Monty, &mut json!({"language":"janet"}))
            .is_none());
    }

    #[tokio::test]
    async fn auxiliary_calls_need_a_fresh_same_stream_launch_ack() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rpc");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let target = Target::select(managed).unwrap();
        let endpoint = Endpoint::Agy {
            path: &path,
            target: &target,
            guest: GuestId::Janet,
        };
        for accepted in [true, false] {
            let server = async {
                let mut io = BufReader::new(listener.accept().await.unwrap().0);
                let mut line = String::new();
                io.read_line(&mut line).await.unwrap();
                assert!(matches!(
                    serde_json::from_str(&line),
                    Ok(DaemonRequest::Ping)
                ));
                let pong = json!({"type":"pong", "languages":["janet"], "version":"test", "pid":1, "drivers":[]});
                write_json_line(io.get_mut(), &pong).await.unwrap();
                line.clear();
                io.read_line(&mut line).await.unwrap();
                let DaemonRequest::CheckAgyLaunchV1 {
                    session_id,
                    cwd,
                    launch,
                } = serde_json::from_str(&line).unwrap()
                else {
                    panic!("expected launch preflight")
                };
                assert_eq!(session_id, "sess_demo");
                assert_eq!(cwd, "/workspace/demo");
                assert_eq!(Some(OsString::from(launch.0)), managed("CANT_REPL_LAUNCH"));
                let ack = if accepted {
                    json!({"type":"ok"})
                } else {
                    json!({"type":"error", "message":"stale"})
                };
                write_json_line(io.get_mut(), &ack).await.unwrap();
                line.clear();
                io.read_line(&mut line).await.unwrap();
                if accepted {
                    assert!(matches!(
                        serde_json::from_str(&line),
                        Ok(DaemonRequest::ListWorkspaces)
                    ));
                    write_json_line(io.get_mut(), &json!({"type":"workspaces","workspaces":[]}))
                        .await
                        .unwrap();
                } else {
                    assert!(line.is_empty());
                }
            };
            let (result, ()) = tokio::time::timeout(DISCOVERY_TIMEOUT, async {
                tokio::join!(endpoint.if_running(&DaemonRequest::ListWorkspaces), server)
            })
            .await
            .unwrap();
            if accepted {
                assert!(matches!(
                    result,
                    Ok(Some(DaemonResponse::Workspaces { .. }))
                ));
            } else {
                assert!(result.is_err());
            }
        }
    }

    #[test]
    fn standalone_requires_direct_hook_context_per_call() {
        let target = Target::select(|_| None).unwrap();
        for mut bad in [
            json!({}),
            json!({"sessionId":"demo"}),
            json!({"sessionId":"demo","cwd":"."}),
            json!({"sessionId":"sess_demo", "cwd":"/workspace/demo"}),
        ] {
            assert!(target.scope(GuestId::Janet, &mut bad).is_none());
        }
        let mut args = json!({"language":"janet", "sessionId":"demo", "cwd":"/workspace/demo"});
        assert_eq!(
            target.scope(GuestId::Janet, &mut args),
            Some(("demo".into(), "/workspace/demo".into()))
        );
        let mut m_args = json!({"language":"monty", "sessionId":"demo", "cwd":"/workspace/demo"});
        assert_eq!(
            target.scope(GuestId::Monty, &mut m_args),
            Some(("demo".into(), "/workspace/demo".into()))
        );
        assert_eq!(args, json!({}));
    }
}
