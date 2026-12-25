use super::GroupChild;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use tokio::io::{unix::AsyncFd, Interest};
use tokio::process::Command;
use tokio::sync::Mutex;
use tokio::time::{timeout_at, Duration, Instant};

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
            let n = chunk_len(chunk, false);
            if n > 0 {
                let output = String::from_utf8_lossy(&pending[..n]).into_owned();
                pending.drain(..n);
                return Ok((output, false));
            }
            let mut buf = vec![0; max - pending.len()];
            let n = self.read_bytes(&mut buf).await?;
            if n == 0 {
                let rest = String::from_utf8_lossy(&pending).into_owned();
                pending.clear();
                return Ok((rest, true));
            }
            pending.extend_from_slice(&buf[..n]);
        }
    }

    async fn read_bytes(&self, buf: &mut [u8]) -> io::Result<usize> {
        match self
            .master
            .async_io(Interest::READABLE, |mut f| f.read(buf))
            .await
        {
            // Linux reports EIO rather than a zero read after slave close.
            Err(e) if e.raw_os_error() == Some(libc::EIO) => Ok(0),
            result => result,
        }
    }

    pub(super) async fn read_until(
        &self,
        max: usize,
        marker: &str,
        wait: Duration,
    ) -> io::Result<(String, Reason)> {
        let deadline = Instant::now() + wait;
        let Ok(mut pending) = timeout_at(deadline, self.pending.lock()).await else {
            return Ok((String::new(), Reason::Timeout));
        };
        // Keep all raw bytes in the shared queue until we commit a result. If
        // cancelled at any await, either kind of reader can pick up from byte 0.
        let mut consumed = 0;
        let mut output = String::new();
        let mut find = matcher(marker, max);
        let mut buf = Vec::new();
        let mut eof = false;
        let reason = loop {
            let left = max - output.len();
            let tail = &pending[consumed..];
            let chunk = &tail[..left.min(tail.len())];
            let n = chunk_len(chunk, eof);
            if n > 0 {
                // Each chunk is either valid UTF-8 or one replacement scalar.
                let text = String::from_utf8_lossy(&chunk[..n]);
                if text.len() > left {
                    break Reason::Limit;
                }
                if let Some(end) = find(&text) {
                    output.push_str(&text[..end]);
                    consumed += end.min(n);
                    break Reason::Matched;
                }
                output.push_str(&text);
                consumed += n;
                continue;
            }
            // A scalar split by the byte limit belongs to the next reader.
            if chunk.len() == left {
                break Reason::Limit;
            }
            if eof {
                break Reason::Eof;
            }
            // Permit one immediate poll at zero timeout, but a continuously
            // readable master must not starve the deadline.
            if !buf.is_empty() && Instant::now() >= deadline {
                break Reason::Timeout;
            }
            buf.resize(left - chunk.len(), 0);
            let Ok(read) = timeout_at(deadline, self.read_bytes(&mut buf)).await else {
                break Reason::Timeout;
            };
            let read = read?;
            eof = read == 0;
            pending.extend_from_slice(&buf[..read]);
        };
        pending.drain(..consumed);
        Ok((output, reason))
    }
}

#[derive(serde::Serialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(super) enum Reason {
    Matched,
    Timeout,
    Eof,
    Limit,
}

fn chunk_len(bytes: &[u8], eof: bool) -> usize {
    match str::from_utf8(bytes) {
        Ok(_) => bytes.len(),
        Err(e) if e.valid_up_to() > 0 => e.valid_up_to(),
        Err(e) => e.error_len().unwrap_or(if eof { bytes.len() } else { 0 }),
    }
}

// KMP: carry the length of the matching prefix across reads. Even one-byte
// writes with a long repetitive marker never require rescanning prior output.
fn matcher(marker: &str, max: usize) -> impl FnMut(&str) -> Option<usize> + '_ {
    let needle = marker.as_bytes();
    let advance = move |mut matched: usize, byte: u8, prefix: &[usize]| {
        while matched > 0 && needle[matched] != byte {
            matched = prefix[matched - 1];
        }
        matched + usize::from(needle[matched] == byte)
    };
    let mut prefix = vec![0; needle.len().min(max)];
    for i in 1..prefix.len() {
        prefix[i] = advance(prefix[i - 1], needle[i], &prefix);
    }
    let mut matched = 0;
    move |text| {
        for (i, byte) in text.bytes().enumerate() {
            matched = advance(matched, byte, &prefix);
            if matched == needle.len() {
                return Some(i + 1);
            }
        }
        None
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
#[tokio::test]
async fn cancelled_reader_releases_the_entire_prefix_and_one_lock() {
    let mut cmd = Command::new("sh");
    cmd.args(["-c", r"stty raw -echo; printf '!'; read line; printf 'abX'"]);
    let (stream, mut child) = Stream::spawn(cmd, super::size(24, 80).unwrap()).unwrap();
    let wait = Duration::from_secs(3);
    assert_eq!(
        timeout_at(Instant::now() + wait, stream.read(4))
            .await
            .unwrap()
            .unwrap()
            .0,
        "!"
    );
    // Seed an exact chunk boundary independent of PTY scheduling.
    stream
        .pending
        .lock()
        .await
        .extend_from_slice(b"partial\xf0\x9f");
    assert_eq!(
        stream
            .read_until(64, "missing", Duration::ZERO)
            .await
            .unwrap(),
        ("partial".into(), Reason::Timeout)
    );
    stream
        .pending
        .lock()
        .await
        .extend_from_slice(b"\x98\x80prefix:abab");
    tokio::select! {
        biased;
        _ = stream.read_until(64, "missing", wait) => panic!("first reader should still be waiting"),
        blocked = stream.read_until(64, ":", Duration::ZERO) => {
            assert_eq!(blocked.unwrap(), (String::new(), Reason::Timeout));
        }
    }
    assert_eq!(
        stream.read_until(64, "x", Duration::ZERO).await.unwrap(),
        ("😀prefix".into(), Reason::Matched)
    );
    stream.send(b"go\n").await.unwrap();
    assert_eq!(
        stream.read_until(64, "ababX", wait).await.unwrap(),
        (":abababX".into(), Reason::Matched)
    );
    child.wait().await.unwrap();
}
