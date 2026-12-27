//! Inspect detached commands, never spawn a daemon. Run each environment in
//! a filtered copy of this test so parallel tests cannot inherit overrides.
use super::*;
use crate::config::{CantConfig, GuestId};
use std::{env, ffi::OsStr, fs, os::unix::ffi::OsStrExt, process::Command};

// The command builder intentionally reads the real process environment. Run
// these fixtures under an exact libtest filter instead of mutating it in place.
pub(crate) fn run_isolated(name: &str) -> bool {
    const CHILD: &str = "TEST_CANT_PRIVATE_PROFILE";
    if env::var(CHILD).as_deref() == Ok(name) {
        return false;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let data = root.join("cant");
    fs::create_dir(&data).unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&data, fs::Permissions::from_mode(0o700)).unwrap();
    let mut child = Command::new(env::current_exe().unwrap());
    child
        .env_clear()
        .current_dir(&root)
        .env(CHILD, name)
        .env("HOME", &root)
        .env("XDG_CONFIG_HOME", &root)
        .env("XDG_DATA_HOME", &root)
        .env("TMPDIR", env::temp_dir())
        .env("PATH", "/usr/bin:/bin")
        .args(["--exact", name]);
    for key in [
        "LD_LIBRARY_PATH",
        "DYLD_LIBRARY_PATH",
        "DYLD_FALLBACK_LIBRARY_PATH",
    ] {
        if let Some(value) = env::var_os(key) {
            child.env(key, value);
        }
    }
    let out = child.output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && stdout.contains("test result: ok. 1 passed;"),
        "{name}: {stdout}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    true
}

#[tokio::test]
async fn detached_paths() {
    let Ok(case) = env::var("TEST_CANT_DETACH_CASE") else {
        for case in [
            "legacy",
            "absent",
            "xdg",
            "slash",
            "nonutf",
            "deep",
            "drift",
            "janet",
            "relative",
            "blank",
            "bad-bytes",
        ] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().canonicalize().unwrap();
            let cwd = match case {
                "nonutf" => root.join(OsStr::from_bytes(b"odd-\xff")),
                "deep" => root.join("x".repeat(120)),
                _ => root.clone(),
            };
            fs::create_dir_all(&cwd).unwrap();
            let mut child = Command::new(env::current_exe().unwrap());
            child
                .env_clear()
                .current_dir(cwd)
                .env("TEST_CANT_DETACH_CASE", case)
                .env("TMPDIR", &root)
                .env("CANT_CONFIG", "./missing")
                .env("CANT_DATA_DIR", "./data")
                .args([
                    "--exact",
                    "daemon::launch_tests::detached_paths",
                    "--nocapture",
                ]);
            if case == "legacy" {
                fs::write(root.join("missing"), r#"{"language":"monty"}"#).unwrap();
            }
            if matches!(case, "absent" | "drift") {
                let data = root.join("data");
                fs::create_dir_all(&data).unwrap();
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&data, fs::Permissions::from_mode(0o700)).unwrap();
                child.env("CANT_DATA_DIR", &data);
                if case == "absent" {
                    child.env_remove("CANT_CONFIG");
                }
            }
            if case == "slash" {
                child.env("CANT_CONFIG", "./config/");
                fs::write(root.join("config"), "{}").unwrap();
            }
            if matches!(case, "xdg" | "janet" | "relative" | "blank" | "bad-bytes") {
                fs::create_dir_all(root.join("xdg/cant")).unwrap();
                let (selected, decoy) = if case == "xdg" {
                    ("monty", "janet")
                } else {
                    ("janet", "monty")
                };
                for (file, guest) in [("xdg/cant/config.json", selected), (" ", decoy)] {
                    fs::write(root.join(file), format!(r#"{{"language":"{guest}"}}"#)).unwrap();
                }
                child.env("CANT_CONFIG", " ").env("XDG_CONFIG_HOME", "xdg");
                let data = root.join("data");
                fs::create_dir_all(&data).unwrap();
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&data, fs::Permissions::from_mode(0o700)).unwrap();
                fs::write(data.join("cant.db"), "sentinel").unwrap();
                match case {
                    "janet" => child.env("CANT_DATA_DIR", data),
                    "blank" => child.env("CANT_DATA_DIR", " "),
                    "bad-bytes" => child.env("CANT_DATA_DIR", OsStr::from_bytes(b"\xff")),
                    _ => &mut child,
                };
            }
            let output = child.output().unwrap();
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("paths checked"),
                "{case}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return;
    };
    let cwd = env::current_dir().unwrap();
    let socket = PathBuf::from("rpc");
    let data = cwd.join("data");
    let private = tempfile::Builder::new()
        .permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700))
        .tempdir()
        .unwrap();
    let active = private.path().canonicalize().unwrap();
    let cfg = CantConfig::load();
    let expected = if case == "drift" {
        GuestId::Monty
    } else {
        cfg.language
    };
    let invalid = matches!(
        case.as_str(),
        "slash" | "nonutf" | "deep" | "relative" | "blank" | "bad-bytes"
    );
    for launch in [
        Launch::Auto,
        Launch::Relaunch(Some(&active)),
        Launch::Restart(expected),
    ] {
        let restarting = matches!(launch, Launch::Restart(_));
        let relaunch = matches!(launch, Launch::Relaunch(_));
        let command = daemon_command(&socket, launch);
        if invalid || (case == "drift" && restarting) {
            assert!(command.is_err());
            continue;
        }
        let cmd = command.unwrap();
        let get = |key: &str| {
            cmd.get_envs()
                .find(|(k, _)| *k == key)
                .unwrap()
                .1
                .map(Path::new)
        };
        assert_eq!(
            get("CANT_CONFIG"),
            cfg.loaded_from.as_ref().map(|p| cwd.join(p)).as_deref()
        );
        assert_eq!(
            get("CANT_DATA_DIR"),
            Some(if relaunch {
                active.as_path()
            } else {
                data.as_path()
            })
        );
    }
    if case == "deep" {
        // A relative pathname fits the kernel address; the child's absolute
        // pathname cannot. Neither lock creation nor shutdown may happen.
        assert!(DaemonSocketGuard::bind(Path::new("missing/rpc"))
            .await
            .is_err());
        assert!(!Path::new("missing").exists());
        assert!(DaemonSocketGuard::bind(&socket).await.is_err());
        assert!(!socket_lock_path(&socket).exists());
    }
    if invalid || case == "drift" {
        let listener = UnixListener::bind(&socket).unwrap();
        for mode in [StopMode::Immediate, StopMode::Drain(Duration::from_secs(1))] {
            tokio::select! {
                biased;
                _ = listener.accept() => panic!("preflight reached listener"),
                result = restart_daemon(&socket, mode, expected) => assert!(result.is_err()),
                _ = tokio::time::sleep(Duration::from_secs(2)) => panic!("preflight stalled"),
            }
        }
    }
    if matches!(
        case.as_str(),
        "xdg" | "janet" | "relative" | "blank" | "bad-bytes"
    ) {
        assert_eq!(fs::read(data.join("cant.db")).unwrap(), b"sentinel");
    }
    println!("paths checked");
}

#[test]
fn auto_start_rechecks_the_selected_guest() {
    if run_isolated("daemon::launch_tests::auto_start_rechecks_the_selected_guest") {
        return;
    }
    let socket = Path::new("rpc");
    let config = Path::new("cant/config.json");
    fs::create_dir_all("cant").unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions("cant", fs::Permissions::from_mode(0o700)).unwrap();
    let select = |id: GuestId| {
        fs::write(config, serde_json::json!({"language": id}).to_string()).unwrap();
        let selected = CantConfig::load().validated_language().unwrap();
        assert_eq!(selected, id);
        selected
    };
    let prepare = |guest| daemon_command(socket, Launch::Guest(guest));
    let monty = select(GuestId::Monty);
    assert!(prepare(monty).is_ok());
    assert!(prepare(GuestId::Janet).is_err());
    let janet = select(GuestId::Janet);
    assert!(daemon_command(socket, Launch::Auto).is_ok());
    assert!(prepare(janet).is_ok());
    assert!(prepare(monty).is_err());
    select(GuestId::Monty);
    assert!(prepare(janet).is_err());
    assert!(prepare(monty).is_ok());
}
