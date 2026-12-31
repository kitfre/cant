//! Guest selection and CLI guardrails.
use cant_host::capability::CapabilityMeta;
use cant_host::config::{CantConfig, GuestId};
use cant_host::language::{BindingPlan, GuestLanguage};
use cant_host::runner_process::RunnerExecutable;
use cant_host::store::StateStore;
use cant_lang_janet::JanetLanguage;
use cant_lang_lua::LuaLanguage;
use cant_lang_monty::MontyLanguage;
use cant_lang_psychoscript::PsychoScriptLanguage;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

pub(super) static LANGUAGES: LazyLock<String> =
    LazyLock::new(|| GuestId::ALL.map(GuestId::as_str).join("|"));

pub(super) fn parse(raw: &str) -> Result<GuestId, String> {
    raw.parse::<GuestId>().map_err(str::to_owned)
}

pub(super) fn configured(cfg: &CantConfig) -> Result<GuestId, String> {
    cfg.validated_language()
}

// CLI assertions win over local defaults. Crossing guests requires
// an explicit selection and an already running matching daemon.
pub(super) fn active(selected: GuestId, observed: GuestId) -> Result<GuestId, String> {
    if selected != observed {
        return Err(format!(
            "Guest selection ({}) differs from the active daemon ({}); check --language and restart Cant if needed",
            selected.as_str(),
            observed.as_str()
        ));
    }
    Ok(observed)
}

/// The socket guard can create directories and lock files. Reject unsafe
/// paths before binding; the factory checks again before opening the store.
pub(super) fn preflight(cfg: &CantConfig, socket: &Path) -> Result<GuestId, String> {
    let id = configured(cfg)?;
    if id.requires_checkpoints() {
        StateStore::preflight_checkpoints(id, &cfg.persistence, socket, None)?;
    }
    Ok(id)
}

pub(super) fn monty_override() -> bool {
    std::env::var_os("CANT_MONTY_RUNNER").is_some_and(|s| !s.is_empty())
}

/// Only Monty can fall back to an ephemeral workspace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LaunchPlan {
    Janet,
    Lua,
    PsychoScript,
    DurableMonty,
    EphemeralMonty,
}

impl LaunchPlan {
    pub(super) fn resolve(id: GuestId, cfg: &CantConfig, socket: &Path) -> Self {
        match id {
            GuestId::Lua => Self::Lua,
            GuestId::Janet => Self::Janet,
            GuestId::PsychoScript => Self::PsychoScript,
            GuestId::Monty => {
                if cfg.mixed_guests {
                    Self::DurableMonty
                } else if monty_override()
                    || StateStore::preflight_checkpoints(id, &cfg.persistence, socket, None)
                        .is_err()
                {
                    Self::EphemeralMonty
                } else {
                    Self::DurableMonty
                }
            }
        }
    }

    pub(super) fn checkpoints(self) -> bool {
        matches!(
            self,
            Self::Janet | Self::Lua | Self::DurableMonty | Self::PsychoScript
        )
    }

    pub(super) fn supports_workers(self) -> bool {
        !matches!(self, Self::PsychoScript)
    }

    pub(super) fn supports_pi_worker(self) -> bool {
        matches!(self, Self::EphemeralMonty)
    }
}

fn provider(id: GuestId, runner: RunnerExecutable) -> Arc<dyn GuestLanguage> {
    match id {
        GuestId::Lua => Arc::new(LuaLanguage::with_runner(runner)),
        GuestId::Janet => Arc::new(JanetLanguage::with_runner(runner)),
        GuestId::Monty => Arc::new(MontyLanguage::with_runner(runner)),
        GuestId::PsychoScript => Arc::new(PsychoScriptLanguage::with_runner(runner)),
    }
}

/// Projection never resolves a runner. Only the binding plan leaves this function.
pub(super) fn project(id: GuestId, metas: Vec<CapabilityMeta>) -> Arc<dyn BindingPlan> {
    provider(id, PathBuf::new().into()).project(metas)
}

pub(super) enum Prepared {
    Single(Arc<dyn GuestLanguage>),
    Mixed {
        primary: Arc<dyn GuestLanguage>,
        additional: Vec<Arc<dyn GuestLanguage>>,
    },
}

/// Used both inside the bind-first factory and before sending a stop request.
pub(super) fn prepare(cfg: &CantConfig, socket: &Path) -> Result<Prepared, String> {
    let id = preflight(cfg, socket)?;
    if id == GuestId::Monty && monty_override() {
        return Ok(Prepared::Single(Arc::new(MontyLanguage::default())));
    }
    Package::current()?.prepare(id, cfg.mixed_guests)
}

/// Daemon admission and offline verification must resolve the same pinned commands.
pub(super) struct Package<'a> {
    exe: PathBuf,
    janet_pin: Option<&'a str>,
}

impl Package<'_> {
    pub(super) fn current() -> Result<Self, String> {
        Ok(Self {
            exe: std::env::current_exe()
                .map_err(|e| format!("Cannot locate Cant executable: {e}"))?,
            janet_pin: option_env!("CANT_BUILD_JANET_SHA256"),
        })
    }

    pub(super) fn pinned(&self, id: GuestId) -> Result<Arc<dyn GuestLanguage>, String> {
        let runner = match id {
            GuestId::Lua => {
                RunnerExecutable::pin_sibling_lua(&self.exe, option_env!("CANT_BUILD_LUA_SHA256"))?
            }
            GuestId::Janet => RunnerExecutable::pin_sibling_janet(&self.exe, self.janet_pin)?,
            GuestId::Monty => RunnerExecutable::pin_sibling_monty(
                &self.exe,
                option_env!("CANT_BUILD_MONTY_SHA256"),
            )?,
            GuestId::PsychoScript => RunnerExecutable::pin_sibling_psychoscript(&self.exe)?,
        };
        Ok(provider(id, runner))
    }

    fn prepare(&self, id: GuestId, mixed: bool) -> Result<Prepared, String> {
        let primary = self.pinned(id)?;
        if mixed {
            // Config preflight requires Janet as the primary in mixed mode.
            let mut additional = vec![self.pinned(GuestId::PsychoScript)?];
            let has_sibling_monty = self
                .exe
                .parent()
                .map(|dir| dir.join("cant-monty-runner"))
                .is_some_and(|p| p.exists());
            if has_sibling_monty || option_env!("CANT_BUILD_MONTY_SHA256").is_some() {
                additional.push(self.pinned(GuestId::Monty)?);
            }
            if self.exe.with_file_name("cant-lua-runner").exists()
                || option_env!("CANT_BUILD_LUA_SHA256").is_some()
            {
                additional.push(self.pinned(GuestId::Lua)?);
            }
            Ok(Prepared::Mixed {
                primary,
                additional,
            })
        } else {
            Ok(Prepared::Single(primary))
        }
    }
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
        plan: LaunchPlan,
        worker_driver: &str,
        session: Option<String>,
        cwd: Option<PathBuf>,
        attach: bool,
        id: Option<String>,
    ) -> Result<Self, String> {
        if !attach && !plan.supports_pi_worker() && worker_driver.trim().eq_ignore_ascii_case("pi")
        {
            let guest = match plan {
                LaunchPlan::Janet => "Janet",
                LaunchPlan::Lua => "Lua",
                LaunchPlan::PsychoScript => "PsychoScript",
                _ => "durable Monty",
            };
            return Err(format!("Pi workers are unavailable under {guest}"));
        }
        if std::env::var_os("CANT_REPL_LAUNCH").is_some() {
            return Err("A managed REPL launch cannot use the CLI".into());
        }
        if attach {
            if plan == LaunchPlan::PsychoScript {
                return Err(
                    "PsychoScript supports standalone CLI sessions only, not --attach".into(),
                );
            }
            if id.as_ref().is_some_and(|id| id.trim().is_empty()) {
                return Err("Expected a nonblank --workspace-id".into());
            }
            if matches!(
                plan,
                LaunchPlan::Janet | LaunchPlan::Lua | LaunchPlan::DurableMonty
            ) {
                cant_host::mcp::Direct::check_environment()?;
                if matches!(plan, LaunchPlan::Janet | LaunchPlan::Lua) && id.is_none() {
                    return Err(
                        "Durable --attach requires --workspace-id from `cant workspaces`".into(),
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
        if matches!(
            plan,
            LaunchPlan::Janet | LaunchPlan::Lua | LaunchPlan::PsychoScript
        ) {
            let session = cant_host::mcp::Direct::new(session)?.into_session_id();
            let cwd = cwd
                .filter(|dir| dir.is_absolute() && dir.is_dir())
                .and_then(|dir| dir.into_os_string().into_string().ok())
                .filter(|s| s.len() <= 4096)
                .ok_or_else(|| {
                    format!(
                        "{plan:?} requires an existing absolute UTF-8 directory (max 4096 bytes)"
                    )
                })?;
            return Ok(Self::Direct { session, cwd });
        }
        if plan == LaunchPlan::DurableMonty {
            let session = cant_host::mcp::Direct::new(session)?.into_session_id();
            let resolved = match cwd {
                Some(dir) if dir.is_absolute() => Some(dir),
                Some(rel) => std::env::current_dir().ok().map(|base| base.join(rel)),
                None => None,
            };
            let cwd = resolved
                .and_then(|dir| dir.canonicalize().ok())
                .filter(|dir| dir.is_absolute() && dir.is_dir())
                .and_then(|dir| dir.into_os_string().into_string().ok())
                .filter(|s| s.len() <= 4096)
                .ok_or("Monty requires an existing absolute UTF-8 directory (max 4096 bytes)")?;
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
    fn guest_selection_and_invalid_guest_error() {
        assert_eq!(
            GuestId::ALL.map(GuestId::as_str),
            cant_protocol::daemon::SUPPORTED_GUEST_LANGUAGES
        );
        for guest in GuestId::ALL {
            assert_eq!(parse(guest.as_str()).unwrap(), guest);
        }
        let err = parse("steel").unwrap_err();
        assert!(
            err.contains("janet") && err.contains("monty") && err.contains("psychoscript"),
            "{err}"
        );

        let cfg = CantConfig {
            language: GuestId::Janet,
            ..Default::default()
        };
        assert_eq!(configured(&cfg).unwrap(), GuestId::Janet);
        assert_eq!(
            active(GuestId::Janet, GuestId::Janet).unwrap(),
            GuestId::Janet
        );
        assert_eq!(
            active(GuestId::Monty, GuestId::Monty).unwrap(),
            GuestId::Monty
        );
        assert!(active(GuestId::Monty, GuestId::Janet).is_err());
        assert!(active(GuestId::Janet, GuestId::Monty).is_err());

        let mut partial = CantConfig::default();
        partial
            .parse_errors
            .insert(cant_host::config::ConfigSection::Context);
        assert!(partial.require_full_config(GuestId::Janet).is_err());
        assert!(configured(&CantConfig {
            language: GuestId::Janet,
            ..partial
        })
        .is_err());
    }

    #[test]
    fn only_monty_can_fall_back_and_run_pi_workers() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let dir = root.path().canonicalize().unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        let socket = dir.join("rpc");
        let mut cfg = CantConfig::default(); // Janet configured, Monty explicitly selected.
        cfg.persistence.data_dir = Some(dir);
        let pi = |plan| Destination::new(plan, " Pi ", None, None, false, None);
        let durable = LaunchPlan::resolve(GuestId::Monty, &cfg, &socket);
        assert_eq!(durable, LaunchPlan::DurableMonty);
        assert!(durable.checkpoints());
        assert!(pi(durable).is_err());

        cfg.persistence.enabled = false;
        let fallback = LaunchPlan::resolve(GuestId::Monty, &cfg, &socket);
        assert!(!fallback.checkpoints());
        assert!(pi(fallback).is_ok());
        let janet = LaunchPlan::resolve(GuestId::Janet, &cfg, &socket);
        assert!(janet.checkpoints());
        assert!(pi(janet).is_err());
        assert!(preflight(&cfg, &socket).is_err());
        cfg.mixed_guests = true;
        assert!(matches!(prepare(&cfg, &socket), Err(e) if e.contains("persistent storage")));
    }

    #[test]
    fn psychoscript_requires_durable_storage_and_unmanaged_direct_access() {
        let js = GuestId::PsychoScript;
        assert!(active(js, GuestId::Janet).is_err());
        assert!(active(GuestId::Monty, js).is_err());
        let root = tempfile::tempdir().unwrap();
        let socket = root.path().join("rpc");
        let mut cfg = CantConfig {
            language: js,
            ..Default::default()
        };
        cfg.persistence.enabled = false;
        assert!(preflight(&cfg, &socket)
            .unwrap_err()
            .contains("PsychoScript"));
        let plan = LaunchPlan::resolve(js, &cfg, &socket);
        assert!(plan.checkpoints());
        assert!(!plan.supports_workers());
        let destination = |sid: &str, attach| {
            Destination::new(
                plan,
                "agy",
                Some(sid.into()),
                Some(root.path().into()),
                attach,
                None,
            )
        };
        assert!(
            matches!(destination("demo", false), Ok(Destination::Direct { session, .. }) if session == "demo")
        );
        assert!(destination("sess_managed", false).is_err());
        assert!(destination("demo", true).is_err());
    }

    #[test]
    fn janet_destination_separates_literal_sessions_from_exact_attaches() {
        let root = tempfile::tempdir().unwrap();
        let direct = |sid: Option<&str>, path: &Path| {
            Destination::new(
                LaunchPlan::Janet,
                "agy",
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
        assert!(direct(None, Path::new(".")).is_err());
        assert!(direct(None, &root.path().join("absent")).is_err());
        assert!(direct(Some("codex-managed"), root.path()).is_err());
        let attach = |id| {
            Destination::new(
                LaunchPlan::Janet,
                "pi", // an inherited worker choice doesn't apply to attaches
                Some("codex-managed".into()),
                None,
                true,
                id,
            )
        };
        assert!(attach(None).is_err());
        assert!(attach(Some(" ".into())).is_err());
        assert!(matches!(
            attach(Some("ws-1".into())),
            Ok(Destination::Attach { .. })
        ));
    }

    fn janet(exe: &Path, pin: Option<&str>, mixed: bool) -> Result<Prepared, String> {
        Package {
            exe: exe.to_owned(),
            janet_pin: pin,
        }
        .prepare(GuestId::Janet, mixed)
    }

    #[test]
    fn mixed_startup_requires_both_siblings_only_on_opt_in() {
        use std::{fs, os::unix::fs::PermissionsExt};
        let root = tempfile::tempdir().unwrap();
        let exe = root.path().join("cant");
        let fixture = |name| {
            let path = root.path().join(name);
            fs::write(&path, b"fixture").unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
        };
        fixture("cant-janet-runner");
        assert!(matches!(janet(&exe, None, false), Ok(Prepared::Single(_))));
        assert!(
            matches!(janet(&exe, None, true), Err(e) if e.contains("cant-psychoscript-runner"))
        );
        fixture("cant-psychoscript-runner");
        let Prepared::Mixed {
            primary,
            additional,
        } = janet(&exe, None, true).unwrap()
        else {
            panic!("expected mixed guests");
        };
        assert_eq!(primary.identity().id, "janet");
        assert_eq!(
            additional
                .iter()
                .map(|g| g.identity().id)
                .collect::<Vec<_>>(),
            vec!["psychoscript"]
        );
        fixture("cant-monty-runner");
        let Prepared::Mixed {
            primary,
            additional,
        } = janet(&exe, None, true).unwrap()
        else {
            panic!("expected mixed guests");
        };
        assert_eq!(primary.identity().id, "janet");
        assert_eq!(
            additional
                .iter()
                .map(|g| g.identity().id)
                .collect::<Vec<_>>(),
            vec!["psychoscript", "monty"]
        );
    }

    #[test]
    fn janet_pin_supports_baked_digest_and_runtime_sibling_pin() {
        use sha2::{Digest, Sha256};
        use std::{fs, os::unix::fs::PermissionsExt};
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("cant");
        let runner = dir.path().join("cant-janet-runner");
        let digest = format!("{:x}", Sha256::digest(b"fixture"));
        let pin = |raw: Option<&str>| janet(&exe, raw, false);

        // Missing sibling runner fails for both baked-pin and runtime-pin paths.
        assert!(pin(Some(&digest)).is_err());
        assert!(pin(None).is_err());

        fs::write(&runner, b"fixture").unwrap();
        // Non-executable sibling fails cleanly.
        fs::set_permissions(&runner, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(pin(None).is_err());

        fs::set_permissions(&runner, fs::Permissions::from_mode(0o700)).unwrap();
        // Both baked SHA-256 and runtime sibling pin succeed.
        assert!(pin(Some(&digest)).is_ok());
        assert!(pin(None).is_ok());

        // Malformed or mismatched baked pins are still rejected.
        for bad in [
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
