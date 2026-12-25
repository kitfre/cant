use super::*;
use std::{env, os::unix::fs::symlink};
use tokio::{net::UnixListener, process::Command, time::timeout};

#[tokio::test]
async fn reject_disabled_or_malformed_requests_before_io() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path();
    for denied in [
        "unix",
        "unix/request",
        "http",
        "http.request",
        "system",
        "system/exec",
    ] {
        let args = json!({"path":"demo.sock", "value":null});
        assert!(matches!(
            request(cwd, None, &[denied.into()], args).await,
            Err(Error::Disabled(_))
        ));
    }
    for args in [
        json!({"path":"demo.sock"}),
        json!(["demo.sock", null]),
        json!({"path":"demo.sock", "value":"private", "maxBytes":8}),
        json!({"path":"demo.sock", "value":false, "timeoutMs":null}),
        json!({"path":"demo.sock", "value":false, "timeoutMs":0}),
        json!({"path":"demo.sock", "value":false, "timeoutMs":30001}),
        json!({"path":"demo.sock", "value":false, "maxBytes":0}),
        json!({"path":"demo.sock", "value":false, "maxBytes":262145}),
        json!({"path":"demo.sock", "value":false, "private":true}),
        json!({"path":"demo.sock", "value":9007199254740992_u64}),
        json!({"path":"", "value":0}),
        json!({"path":"\0abstract", "value":0}),
        json!({"path":"http://example.com", "value":0}),
        json!({"path":"x".repeat(200), "value":0}),
    ] {
        let err = request(cwd, None, &[], args).await.unwrap_err();
        assert!(!err.message().contains("private"));
        assert!(matches!(err, Error::InvalidArgs { .. }));
    }
}

#[tokio::test]
async fn daemon_alias_and_same_pid_receive_no_payload() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("host.sock");
    let listener = UnixListener::bind(&path).unwrap();
    symlink(&path, dir.path().join("alias.sock")).unwrap();
    let args = json!({"path":"alias.sock", "value":"private"});
    let err = request(dir.path(), Some(&path), &[], args.clone())
        .await
        .unwrap_err();
    assert!(err.message().contains("daemon socket"));
    let err = request(dir.path(), None, &[], args).await.unwrap_err();
    assert!(err.message().contains("Cant process"));
    let (mut peer, _) = listener.accept().await.unwrap();
    assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
}

#[tokio::test]
async fn one_line_per_connection() {
    // The client must have a different PID. Re-enter only this test in the
    // temporary directory, with no inherited daemon configuration.
    const CLIENT: &str = "TEST_CANT_UNIX_CLIENT";
    if env::var_os(CLIENT).is_some() {
        let cwd = env::current_dir().unwrap();
        let call = |args| request(&cwd, None, &[], args);
        let value = call(json!({"path":"demo.sock", "value":null, "maxBytes":4}))
            .await
            .unwrap();
        assert_eq!(value, Value::Null);
        let value = call(json!({"path":cwd.join("demo.sock"), "value":false, "maxBytes":5}))
            .await
            .unwrap();
        assert_eq!(value, json!(false));
        let value = call(json!({"path":"demo.sock", "value":{"note":"雪\n"}}))
            .await
            .unwrap();
        assert_eq!(value, json!({"nextOffset":null, "next-offset":"雪"}));
        for reason in [
            "exceeds maxBytes",
            "EOF",
            "UTF-8",
            "JSON",
            "JSON",
            "timed out",
        ] {
            let err = call(json!({"path":"demo.sock", "value":1, "maxBytes":8, "timeoutMs":1000}))
                .await
                .unwrap_err();
            assert!(err.message().contains(reason), "{err}");
            assert!(!err.message().contains("private"));
        }
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let listener = UnixListener::bind(dir.path().join("demo.sock")).unwrap();
    let child = async {
        let output = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "capabilities::unix::tests::one_line_per_connection",
            ])
            .env_clear()
            .env(CLIENT, "1")
            .current_dir(dir.path())
            .kill_on_drop(true)
            .output()
            .await
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    };
    let serve = async {
        for (expected, reply) in [
            ("null\n", b"null\n".as_slice()),
            ("false\n", b"false\ntrue\n"),
            (
                "{\"note\":\"雪\\n\"}\n",
                "{\"nextOffset\":null,\"next-offset\":\"雪\"}\n".as_bytes(),
            ),
            ("1\n", b"123456789\n"),
            ("1\n", b"false"),
            ("1\n", b"\xff\n"),
            ("1\n", b"private\n"),
            ("1\n", b"0 1\n"),
            ("1\n", b"priv"),
        ] {
            let (stream, _) = listener.accept().await.unwrap();
            let mut peer = BufReader::new(stream);
            let mut line = String::new();
            peer.read_line(&mut line).await.unwrap();
            assert_eq!(line, expected);
            peer.get_mut().write_all(reply).await.unwrap();
            if reply == b"null\n" || reply == b"priv" {
                // No EOF: the client must close on LF or the original deadline.
                assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
            }
        }
    };
    timeout(Duration::from_secs(15), async {
        tokio::join!(serve, child);
    })
    .await
    .unwrap();
}
