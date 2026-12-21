//! Cargo can unify the host feature without enabling this binary's Janet runner.
use cant_host::config::{CantConfig, GuestId};
use cant_host::language::GuestLanguage;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(super) const JANET: bool = cfg!(all(target_os = "linux", feature = "janet"));
pub(super) const LANGUAGES: &str = if JANET {
    "steel|monty|janet"
} else {
    "steel|monty"
};

pub(super) fn parse(raw: &str) -> Result<GuestId, String> {
    raw.parse()
        .map_err(|_| format!("expected {LANGUAGES}"))
        .and_then(supported)
}

fn supported(id: GuestId) -> Result<GuestId, String> {
    if !JANET && !matches!(id, GuestId::Steel | GuestId::Monty) {
        return Err(format!(
            "Unsupported guest in this build; expected {LANGUAGES}"
        ));
    }
    Ok(id)
}

pub(super) fn configured(cfg: &CantConfig) -> Result<GuestId, String> {
    if !JANET && cfg.language_parse_error {
        return Err(format!(
            "Cant config is unreadable or invalid; expected {LANGUAGES}"
        ));
    }
    supported(cfg.validated_language()?)
}

pub(super) fn check_janet(cfg: &CantConfig) -> Result<(), String> {
    if !JANET {
        return Err("This build does not support Janet sessions".into());
    }
    if cfg.has_parse_errors() {
        return Err("Janet requires a fully parsed Cant config".into());
    }
    Ok(())
}

// CLI assertions win over local defaults. Only the two legacy guests may
// follow a different active daemon without an explicit assertion.
pub(super) fn active(selected: GuestId, observed: GuestId) -> Result<GuestId, String> {
    let observed = supported(observed)?;
    if selected.class() != observed.class() {
        return Err("Janet selection differs from the active daemon; check --language and restart Cant if needed".into());
    }
    Ok(observed)
}

/// The socket guard can create directories and lock files. Reject unsafe
/// paths before binding; the factory checks again before opening the store.
pub(super) fn preflight(cfg: &CantConfig, _socket: &Path) -> Result<GuestId, String> {
    let id = configured(cfg)?;
    #[cfg(all(target_os = "linux", feature = "janet"))]
    if id == GuestId::Janet {
        cant_host::store::StateStore::preflight_janet(&cfg.persistence, _socket, None)?;
    }
    Ok(id)
}

/// Used both inside the bind-first factory and before sending a stop request.
pub(super) fn prepare(
    cfg: &CantConfig,
    socket: &Path,
) -> Result<(GuestId, Arc<dyn GuestLanguage>), String> {
    let id = preflight(cfg, socket)?;
    if id == GuestId::Steel {
        return Ok((id, Arc::new(cant_lang_steel::SteelLanguage)));
    }
    if id == GuestId::Monty {
        return Ok((id, Arc::new(cant_lang_monty::MontyLanguage)));
    }
    #[cfg(all(target_os = "linux", feature = "janet"))]
    if id == GuestId::Janet {
        let exe =
            std::env::current_exe().map_err(|e| format!("Cannot locate Cant executable: {e}"))?;
        let runner = pinned_runner(&exe, option_env!("CANT_BUILD_JANET_SHA256"))?;
        return Ok((
            id,
            Arc::new(cant_lang_janet::JanetLanguage::with_runner(runner)),
        ));
    }
    Err("Unsupported daemon language".into())
}

#[cfg(all(target_os = "linux", feature = "janet"))]
fn pinned_runner(
    exe: &std::path::Path,
    pin: Option<&str>,
) -> Result<cant_host::runner_process::RunnerExecutable, String> {
    use cant_host::runner_process::RunnerExecutable;
    const INVALID: &str = "Janet requires a packaged runner pin (CANT_BUILD_JANET_SHA256)";
    let pin = pin
        .filter(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
        .ok_or(INVALID)?;
    let mut digest = [0; 32];
    for (i, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&pin[2 * i..2 * i + 2], 16).map_err(|_| INVALID)?;
    }
    RunnerExecutable::pin_janet(&exe.with_file_name("cant-janet-runner"), digest)
        .map_err(|e| format!("Cannot pin packaged Janet runner: {e}"))
}

/// Reject inherited managed selectors before discovery can spawn a daemon.
pub(super) enum Destination {
    Direct {
        session: String,
        cwd: String,
    },
    Attach {
        session: Option<String>,
        cwd: Option<PathBuf>,
        id: Option<String>,
    },
}

impl Destination {
    pub(super) fn new(
        selected: GuestId,
        session: Option<String>,
        cwd: Option<PathBuf>,
        attach: bool,
        id: Option<String>,
    ) -> Result<Self, String> {
        supported(selected)?;
        if std::env::var_os("CANT_REPL_LAUNCH").is_some() {
            return Err("A managed REPL launch cannot use the CLI".into());
        }
        if attach {
            if id.as_ref().is_some_and(|id| id.trim().is_empty()) {
                return Err("Expected a nonblank --workspace-id".into());
            }
            #[cfg(all(target_os = "linux", feature = "janet"))]
            if selected == GuestId::Janet {
                cant_host::mcp::Direct::check_environment()?;
                if id.is_none() {
                    return Err(
                        "Janet --attach requires --workspace-id from `cant workspaces`".into(),
                    );
                }
            }
            return Ok(Self::Attach { session, cwd, id });
        }
        if id.is_some() {
            return Err("--workspace-id requires --attach".into());
        }
        let session = session.unwrap_or_else(|| "cli".into());
        let cwd = cwd.or_else(|| std::env::current_dir().ok());
        #[cfg(all(target_os = "linux", feature = "janet"))]
        if selected == GuestId::Janet {
            let session = cant_host::mcp::Direct::new(session)?.into_session_id();
            let cwd = cwd
                .filter(|dir| dir.is_absolute() && dir.is_dir())
                .and_then(|dir| dir.into_os_string().into_string().ok())
                .filter(|s| s.len() <= 4096)
                .ok_or("Janet requires an existing absolute UTF-8 directory (max 4096 bytes)")?;
            return Ok(Self::Direct { session, cwd });
        }
        Ok(Self::Direct {
            session,
            cwd: cwd
                .unwrap_or_else(|| ".".into())
                .to_string_lossy()
                .into_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_owns_guest_selection_even_when_cargo_unifies_host_features() {
        assert_eq!(
            active(GuestId::Steel, GuestId::Monty).unwrap(),
            GuestId::Monty
        );
        assert_eq!(parse("janet").is_ok(), JANET);
        let Ok(janet) = "janet".parse::<GuestId>() else {
            return;
        };
        let cfg = CantConfig {
            language: janet,
            ..Default::default()
        };
        assert_eq!(configured(&cfg).is_ok(), JANET);
        assert_eq!(active(janet, janet).is_ok(), JANET);
        for other in [GuestId::Steel, GuestId::Monty] {
            assert!(active(other, janet).is_err());
            assert!(active(janet, other).is_err());
        }
        let partial = CantConfig {
            context_parse_error: true,
            ..Default::default()
        };
        assert!(check_janet(&partial).is_err());
        assert!(configured(&CantConfig {
            language: janet,
            ..partial
        })
        .is_err());
    }

    #[cfg(all(target_os = "linux", feature = "janet"))]
    #[test]
    fn janet_destination_separates_literal_sessions_from_exact_attaches() {
        let root = tempfile::tempdir().unwrap();
        let direct = |sid: Option<&str>, path: &std::path::Path| {
            Destination::new(
                GuestId::Janet,
                sid.map(str::to_owned),
                Some(path.into()),
                false,
                None,
            )
        };
        for (sid, expected) in [(None, "cli"), (Some("demo"), "demo")] {
            assert!(
                matches!(direct(sid, root.path()), Ok(Destination::Direct { session, .. }) if session == expected)
            );
        }
        assert!(direct(None, std::path::Path::new(".")).is_err());
        assert!(direct(None, &root.path().join("absent")).is_err());
        assert!(direct(Some("codex-managed"), root.path()).is_err());
        let attach =
            |id| Destination::new(GuestId::Janet, Some("codex-managed".into()), None, true, id);
        assert!(attach(None).is_err());
        assert!(attach(Some(" ".into())).is_err());
        assert!(matches!(
            attach(Some("ws-1".into())),
            Ok(Destination::Attach { .. })
        ));
    }

    #[cfg(all(target_os = "linux", feature = "janet"))]
    #[test]
    fn janet_pin_is_exact_lowercase_hex_and_checks_sibling_bytes() {
        use sha2::{Digest, Sha256};
        use std::{fs, os::unix::fs::PermissionsExt};
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("cant");
        let runner = dir.path().join("cant-janet-runner");
        let digest = format!("{:x}", Sha256::digest(b"fixture"));
        let pin = |raw: Option<&str>| pinned_runner(&exe, raw);
        assert!(pin(Some(&digest)).is_err());
        fs::write(&runner, b"fixture").unwrap();
        fs::set_permissions(&runner, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(pin(Some(&digest)).is_ok());
        for bad in [
            None,
            Some(""),
            Some(&digest[..63]),
            Some(&digest.to_uppercase()),
            Some(&"0".repeat(64)),
            Some(&"é".repeat(32)),
        ] {
            assert!(pin(bad).is_err());
        }
    }
}
