use super::GroupChild;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use tokio::io::{unix::AsyncFd, Interest};
use tokio::process::Command;
use tokio::sync::Mutex;

// Open both ends CLOEXEC atomically: an unrelated concurrent spawn inheriting
// a slave would delay EOF indefinitely. Only the master is nonblocking.
#[cfg(target_os = "linux")]
fn slave(master: &File) -> io::Result<File> {
    use std::os::fd::FromRawFd;
    let flags = libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC;
    // SAFETY: TIOCGPTPEER returns a fresh descriptor on success.
    let fd = check(unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCGPTPEER, flags) })?;
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[cfg(target_os = "macos")]
fn slave(master: &File) -> io::Result<File> {
    use std::ffi::{CStr, OsStr};
    use std::os::unix::ffi::OsStrExt;
    let mut name = [0u8; 128];
    // SAFETY: TIOCPTYGNAME copies the slave path into a 128-byte buffer.
    check(unsafe {
        libc::ioctl(
            master.as_raw_fd(),
            libc::TIOCPTYGNAME as _,
            name.as_mut_ptr(),
        )
    })?;
    let path = CStr::from_bytes_until_nul(&name).map_err(io::Error::other)?;
    OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOCTTY)
        .open(OsStr::from_bytes(path.to_bytes()))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn slave(_: &File) -> io::Result<File> {
    Err(io::ErrorKind::Unsupported.into())
}

fn check(result: libc::c_int) -> io::Result<libc::c_int> {
    if result == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(result)
    }
}

pub(super) struct Stream {
    master: AsyncFd<File>,
    pending: Mutex<Vec<u8>>,
    writing: Mutex<()>,
}

impl Stream {
    pub(super) fn spawn(mut cmd: Command, size: libc::winsize) -> io::Result<(Self, GroupChild)> {
        let master = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOCTTY | libc::O_NONBLOCK)
            .open("/dev/ptmx")?;
        // SAFETY: master stays open across both calls.
        unsafe {
            check(libc::grantpt(master.as_raw_fd()))?;
            check(libc::unlockpt(master.as_raw_fd()))?;
        }
        let slave = slave(&master)?;
        let stream = Self {
            // SAFETY: AsyncFd owns the File; we never close or replace its descriptor.
            master: unsafe { AsyncFd::register(master)? },
            pending: Mutex::default(),
            writing: Mutex::default(),
        };
        stream.resize(size)?;
        cmd.stdin(slave.try_clone()?)
            .stdout(slave.try_clone()?)
            .stderr(slave);
        // SAFETY: only async-signal-safe operations after fork. setsid creates
        // the supervised group as well as the new session; fd 0 is the slave.
        unsafe {
            cmd.pre_exec(|| {
                check(libc::setsid())?;
                check(libc::ioctl(0, libc::TIOCSCTTY as _, 0))?;
                Ok(())
            });
        }
        Ok((stream, cmd.spawn()?.into()))
    }

    pub(super) fn resize(&self, size: libc::winsize) -> io::Result<()> {
        // SAFETY: size is initialized and lives through the synchronous ioctl.
        check(unsafe { libc::ioctl(self.master.as_raw_fd(), libc::TIOCSWINSZ, &size) })?;
        Ok(())
    }

    pub(super) async fn send(&self, mut input: &[u8]) -> io::Result<()> {
        let _guard = self.writing.lock().await;
        while !input.is_empty() {
            let n = self
                .master
                .async_io(Interest::WRITABLE, |mut f| f.write(input))
                .await?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            input = &input[n..];
        }
        Ok(())
    }

    pub(super) async fn read(&self, max: usize) -> io::Result<(String, bool)> {
        let mut pending = self.pending.lock().await;
        loop {
            // Commit bytes before the next await. A timeout between bytes of a
            // UTF-8 scalar must not corrupt the next read or exceed its budget.
            let chunk = &pending[..max.min(pending.len())];
            let n = match str::from_utf8(chunk) {
                Ok(_) => chunk.len(),
                Err(e) if e.valid_up_to() > 0 => e.valid_up_to(),
                Err(e) => e.error_len().unwrap_or(0),
            };
            if n > 0 {
                let output = String::from_utf8_lossy(&pending[..n]).into_owned();
                pending.drain(..n);
                return Ok((output, false));
            }
            let mut buf = vec![0; max - pending.len()];
            match self
                .master
                .async_io(Interest::READABLE, |mut f| f.read(&mut buf))
                .await
            {
                Ok(0) => (),
                Ok(n) => {
                    pending.extend_from_slice(&buf[..n]);
                    continue;
                }
                // Linux reports EIO rather than a zero read after slave close.
                Err(e) if e.raw_os_error() == Some(libc::EIO) => (),
                Err(e) => return Err(e),
            }
            let rest = String::from_utf8_lossy(&pending).into_owned();
            pending.clear();
            return Ok((rest, true));
        }
    }
}
