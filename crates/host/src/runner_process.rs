//! Native language runner subprocess. The private cwd is not a filesystem sandbox.
use std::{
    ffi::OsString, fs::Permissions, io, os::unix::fs::PermissionsExt, path::PathBuf, process::Stdio,
};
use tempfile::{Builder, TempDir};
use tokio::process::{Child, Command};

mod pinned;
pub use pinned::PinnedRunner;

pub const RUNNER_LIVE_MEMORY_ENV: &str = "CANT_RUNNER_LIVE_MEMORY_MB";

#[derive(Clone)]
pub enum RunnerExecutable {
    Path(PathBuf),
    Pinned(PinnedRunner),
}

impl From<PathBuf> for RunnerExecutable {
    fn from(path: PathBuf) -> Self {
        Self::Path(path)
    }
}

impl From<&str> for RunnerExecutable {
    fn from(path: &str) -> Self {
        Self::Path(path.into())
    }
}

impl std::fmt::Display for RunnerExecutable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Path(path) => write!(f, "{}", path.display()),
            Self::Pinned(pin) => write!(f, "pinned {} runner", pin.label()),
        }
    }
}

impl std::fmt::Debug for RunnerExecutable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

#[derive(Debug)]
pub struct RunnerCommand {
    pub executable: RunnerExecutable,
    pub args: Vec<OsString>,
}

pub(crate) struct RunnerProcess {
    pub child: Child,
    _scratch: TempDir,
}

impl RunnerCommand {
    pub(crate) fn spawn(&self) -> io::Result<RunnerProcess> {
        self.spawn_with_memory_mb(None)
    }

    pub(crate) fn spawn_with_memory_mb(
        &self,
        live_memory_mb: Option<u64>,
    ) -> io::Result<RunnerProcess> {
        // Resolve relative overrides before changing the child's working directory.
        let mut command = match &self.executable {
            RunnerExecutable::Path(path) => Command::new(std::path::absolute(path)?),
            RunnerExecutable::Pinned(pin) => pin.command(),
        };
        command.args(&self.args);
        Self::launch(command, live_memory_mb)
    }

    fn launch(mut command: Command, live_memory_mb: Option<u64>) -> io::Result<RunnerProcess> {
        let scratch = Builder::new()
            .prefix("cant-runner-")
            .permissions(Permissions::from_mode(0o700))
            .tempdir()?;
        command
            .current_dir(scratch.path())
            .env_clear()
            .env("HOME", scratch.path())
            .env("TMPDIR", scratch.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(mb) = live_memory_mb {
            command.env(RUNNER_LIVE_MEMORY_ENV, mb.to_string());
        }
        let child = command.spawn()?;
        Ok(RunnerProcess {
            child,
            _scratch: scratch,
        })
    }
}

impl RunnerCommand {
    /// Only the startup-pinned Janet chain can produce an older candidate.
    pub(crate) fn previous_checkpoint(&self) -> Option<Self> {
        let RunnerExecutable::Pinned(pin) = &self.executable else {
            return None;
        };
        Some(Self {
            executable: RunnerExecutable::Pinned(pin.previous()?),
            args: self.args.clone(),
        })
    }

    pub(crate) fn spawn_checkpoint(
        &self,
        live_memory_mb: Option<u64>,
    ) -> io::Result<(RunnerProcess, std::fs::File, std::os::unix::net::UnixStream)> {
        use std::os::{fd::AsRawFd, unix::net::UnixStream};
        if !self.args.is_empty() || !self.executable.is_direct() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let exe = self.executable.checkpoint_reader()?;
        let (socket, passed) = UnixStream::pair()?;
        let fd = passed.as_raw_fd();
        if !exe.metadata()?.is_file() || exe.as_raw_fd() < 3 || fd < 3 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        #[cfg(target_os = "linux")]
        let mut command = Command::new(pinned::proc_fd(&exe));
        #[cfg(not(target_os = "linux"))]
        let mut command = Command::new(self.executable.checkpoint_exec_path()?);
        command.arg(format!("{}{fd}", cant_protocol::runner::checkpoint::FD_ARG));
        // SAFETY: only async-signal-safe fcntl in the child. Never clear
        // CLOEXEC in the parent, which may be launching unrelated processes.
        unsafe {
            command.pre_exec(move || {
                if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        Ok((Self::launch(command, live_memory_mb)?, exe, socket))
    }
}

impl RunnerProcess {
    pub async fn terminate(&mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn child_has_private_cwd_and_no_daemon_environment() {
        let command = RunnerCommand {
            executable: "/bin/sh".into(),
            args: ["-c", "test \"$HOME\" = \"$TMPDIR\" && test \"$HOME\" -ef . && test -z \"${USER+x}\" && printf '%s' \"$1\"", "sh", "one literal arg"].map(Into::into).into(),
        };
        let mut process = command.spawn().unwrap();
        let scratch = process._scratch.path().to_owned();
        assert_eq!(scratch.metadata().unwrap().permissions().mode() & 0o077, 0);
        let mut text = String::new();
        process
            .child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut text)
            .await
            .unwrap();
        assert!(process.child.wait().await.unwrap().success());
        assert_eq!(text, "one literal arg");
        drop(process);
        assert!(!scratch.exists());
    }
}
