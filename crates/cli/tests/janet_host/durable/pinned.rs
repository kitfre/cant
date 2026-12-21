//! Only the supervised Views pair uses a sealed worker. Both hosts pin afresh
//! before any prelude validation, durable admission or one-shot computation.
use super::*;
use cant_host::runner_process::RunnerExecutable;
use std::{io, os::unix::fs::OpenOptionsExt};

pub(super) async fn language(root: &Path, seed: bool) -> JanetLanguage {
    let path = root.join(if seed {
        "seed-worker"
    } else {
        "restore-worker"
    });
    let target = tokio::task::spawn_blocking(move || {
        let mut digest = Sha256::new();
        io::copy(&mut fs::File::open(WORKER).unwrap(), &mut digest).unwrap();
        let expected: [u8; 32] = digest.finalize().into();
        let mut copy = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o700)
            .open(&path)
            .unwrap();
        io::copy(&mut fs::File::open(WORKER).unwrap(), &mut copy).unwrap();
        drop(copy);
        let target = RunnerExecutable::pin_janet(&path, Some(expected)).unwrap();

        #[cfg(target_os = "linux")]
        {
            // Truncate the very inode we pinned: keeping the original fd is not sufficient.
            fs::write(&path, b"not a runner").unwrap();
            assert!(RunnerExecutable::pin_janet(&path, Some(expected)).is_err());
            if !seed {
                fs::remove_file(&path).unwrap();
                assert!(RunnerExecutable::pin_janet(&path, Some(expected)).is_err());
            }
        }
        let _ = seed;
        target
    })
    .await
    .unwrap();
    JanetLanguage::with_runner(target)
}

pub(super) async fn concurrent_starts(mgr: &ReplManager, key: &WorkspaceKey) {
    // Two independent durable identities must hash from offset zero, even
    // when the manager issues both commands from clones of the same pin.
    let cold = |sid: &str| WorkspaceKey {
        session_id: sid.into(),
        ..key.clone()
    };
    let left = cold("demo-left");
    let right = cold("demo-right");
    let (a, b) = tokio::join!(
        mgr.run(left.clone(), eval("21")),
        mgr.run(right.clone(), eval("42"))
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_ne!(a.workspace_id, b.workspace_id);
    for (key, reply, value) in [(left, a, "21"), (right, b, "42")] {
        assert_eq!(envelope(&reply)["preview"], value);
        assert_eq!(reply.submission_id, Some(1));
        assert!(!reply.text.contains("Warning:"), "{}", reply.text);
        assert_eq!(mgr.run(key, ReplRequest::Close).await.unwrap().status, "ok");
    }
    assert!(mgr.list_workspaces().await.is_empty());
}
