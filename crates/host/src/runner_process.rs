//! Native language runner subprocess. The private cwd is not a filesystem sandbox.
use std::{
    ffi::OsString, fs::Permissions, io, os::unix::fs::PermissionsExt, path::PathBuf, process::Stdio,
};
use tempfile::{Builder, TempDir};
use tokio::process::{Child, Command};

#[cfg(all(feature = "janet-images", target_os = "linux"))]
mod janet;

#[derive(Clone)]
pub enum RunnerExecutable {
    Path(PathBuf),
    #[cfg(all(feature = "janet-images", target_os = "linux"))]
    PinnedJanet(janet::PinnedJanet),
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
            #[cfg(all(feature = "janet-images", target_os = "linux"))]
            Self::PinnedJanet(_) => f.write_str("pinned Janet runner"),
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
        // Resolve relative overrides before changing the child's working directory.
        let mut command = match &self.executable {
            RunnerExecutable::Path(path) => Command::new(std::path::absolute(path)?),
            #[cfg(all(feature = "janet-images", target_os = "linux"))]
            RunnerExecutable::PinnedJanet(pin) => pin.command(),
        };
        command.args(&self.args);
        Self::launch(command)
    }

    fn launch(mut command: Command) -> io::Result<RunnerProcess> {
        let scratch = Builder::new()
            .prefix("cant-runner-")
            .permissions(Permissions::from_mode(0o700))
            .tempdir()?;
        let child = command
            .current_dir(scratch.path())
            .env_clear()
            .env("HOME", scratch.path())
            .env("TMPDIR", scratch.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        Ok(RunnerProcess {
            child,
            _scratch: scratch,
        })
    }
}

#[cfg(all(feature = "janet-images", target_os = "linux"))]
impl RunnerCommand {
    pub(crate) fn spawn_janet(
        &self,
    ) -> io::Result<(RunnerProcess, std::fs::File, std::os::unix::net::UnixStream)> {
        use std::os::{fd::AsRawFd, unix::net::UnixStream};
        if !self.args.is_empty() || !self.executable.is_direct() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let exe = self.executable.janet_reader()?;
        let (socket, passed) = UnixStream::pair()?;
        let fd = passed.as_raw_fd();
        if !exe.metadata()?.is_file() || exe.as_raw_fd() < 3 || fd < 3 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut command = Command::new(janet::proc_fd(&exe));
        command.arg(format!("{}{fd}", cant_protocol::runner::janet::FD_ARG));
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
        Ok((Self::launch(command)?, exe, socket))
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
