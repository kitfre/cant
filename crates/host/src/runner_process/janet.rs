//! Executable identity for Janet. On Linux the sibling binary is copied into a
//! sealed memfd (zero TOCTOU between hash and exec). On macOS/other Unix it is
//! validated in place (owner, mode, non-NOEXEC mount, executable access, and
//! optional SHA-256 digest).
use super::{Command, RunnerExecutable};
use rustix::fs::{accessat, Access, AtFlags, CWD};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    sync::Arc,
};

#[cfg(target_os = "linux")]
use rustix::fs::{
    fcntl_add_seals, fstatvfs, memfd_create, MemfdFlags, SealFlags, StatVfsMountFlags,
};
#[cfg(not(target_os = "linux"))]
use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::{
    fs::Permissions,
    os::{fd::AsRawFd, unix::fs::PermissionsExt},
};

const MAX_BYTES: u64 = 512 * 1024 * 1024;

#[cfg(target_os = "linux")]
#[derive(Clone)]
pub struct PinnedJanet(Arc<File>);

#[cfg(not(target_os = "linux"))]
#[derive(Clone)]
pub struct PinnedJanet(Arc<PathBuf>);

#[cfg(target_os = "linux")]
pub(super) fn proc_fd(file: &File) -> String {
    format!("/proc/self/fd/{}", file.as_raw_fd())
}

fn open_direct(path: &Path) -> io::Result<File> {
    if !path.is_absolute() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
}

fn trusted_owner_and_mode(uid: u32, mode: u32, noexec: bool) -> bool {
    // Neither set-id nor writable by group/others.
    (uid == 0 || uid == rustix::process::geteuid().as_raw()) && mode & 0o6022 == 0 && !noexec
}

#[cfg(target_os = "linux")]
fn is_noexec(file: &File) -> io::Result<bool> {
    Ok(fstatvfs(file)?.f_flag.contains(StatVfsMountFlags::NOEXEC))
}

#[cfg(target_os = "macos")]
fn is_noexec(file: &File) -> io::Result<bool> {
    use std::os::fd::AsRawFd;
    let mut st = std::mem::MaybeUninit::<libc::statfs>::zeroed();
    // SAFETY: fstatfs validates the open fd and initializes st on success.
    if unsafe { libc::fstatfs(file.as_raw_fd(), st.as_mut_ptr()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let st = unsafe { st.assume_init() };
    Ok((st.f_flags & libc::MNT_NOEXEC as u32) != 0)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn is_noexec(_file: &File) -> io::Result<bool> {
    Ok(false)
}

#[cfg(target_os = "linux")]
fn checked_len(file: &File) -> io::Result<u64> {
    let meta = file.metadata()?;
    if !meta.is_file() || !(1..=MAX_BYTES).contains(&meta.len()) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    if !trusted_owner_and_mode(meta.uid(), meta.mode(), is_noexec(file)?) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    // Check effective access (including ACLs) through the held descriptor,
    // never by resolving the install path a second time.
    accessat(CWD, proc_fd(file), Access::EXEC_OK, AtFlags::EACCESS)?;
    Ok(meta.len())
}

#[cfg(not(target_os = "linux"))]
fn checked_len(file: &File, path: &Path) -> io::Result<u64> {
    let meta = file.metadata()?;
    if !meta.is_file() || !(1..=MAX_BYTES).contains(&meta.len()) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    if !trusted_owner_and_mode(meta.uid(), meta.mode(), is_noexec(file)?) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    accessat(CWD, path, Access::EXEC_OK, AtFlags::EACCESS)?;
    Ok(meta.len())
}

impl RunnerExecutable {
    /// Synchronous startup only. When `expected` is `Some`, enforces the
    /// packaged SHA-256 digest; when `None`, pins the verified sibling runner
    /// at runtime (sealed into a Linux memfd before hashing so exec and hash
    /// share the exact same immutable descriptor).
    #[cfg(target_os = "linux")]
    pub fn pin_janet(path: &Path, expected: Option<[u8; 32]>) -> io::Result<Self> {
        let mut source = open_direct(path)?;
        let len = checked_len(&source)?;

        let flags = MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING;
        let mut seals = SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL;
        let fd = match memfd_create("cant-janet", flags | MemfdFlags::EXEC) {
            Ok(fd) => {
                seals |= SealFlags::EXEC;
                fd
            }
            // Pre-6.3 kernels have neither MFD_EXEC nor F_SEAL_EXEC.
            Err(rustix::io::Errno::INVAL) => memfd_create("cant-janet", flags)?,
            Err(e) => return Err(e.into()),
        };
        let mut writer = File::from(fd);
        writer.set_permissions(Permissions::from_mode(0o500))?;
        // Bound the copy itself even if the source grows after stat.
        if io::copy(&mut source.by_ref().take(len), &mut writer)? != len
            || source.read(&mut [0])? != 0
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        fcntl_add_seals(&writer, seals)?;
        let mut reader = File::open(proc_fd(&writer))?;
        drop(writer);
        if reader.as_raw_fd() < 3 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        checked_len(&reader)?;
        let mut hash = Sha256::new();
        io::copy(&mut reader, &mut hash)?;
        let digest: [u8; 32] = hash.finalize().into();
        if let Some(expected) = expected {
            if digest != expected {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Janet runner digest mismatch",
                ));
            }
        }
        Ok(Self::PinnedJanet(PinnedJanet(Arc::new(reader))))
    }

    /// Synchronous startup only. Verifies the sibling runner in place and
    /// checks its SHA-256 digest when `expected` is `Some`.
    #[cfg(not(target_os = "linux"))]
    pub fn pin_janet(path: &Path, expected: Option<[u8; 32]>) -> io::Result<Self> {
        let mut source = open_direct(path)?;
        let len = checked_len(&source, path)?;
        let mut hash = Sha256::new();
        if io::copy(&mut source.by_ref().take(len), &mut hash)? != len
            || source.read(&mut [0])? != 0
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let digest: [u8; 32] = hash.finalize().into();
        if let Some(expected) = expected {
            if digest != expected {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Janet runner digest mismatch",
                ));
            }
        }
        Ok(Self::PinnedJanet(PinnedJanet(Arc::new(path.to_path_buf()))))
    }

    /// Resolve and pin the sibling `cant-janet-runner` next to `exe`, enforcing
    /// an optional lowercase hex SHA-256 `CANT_BUILD_JANET_SHA256` digest pin.
    pub fn pin_sibling_janet(exe: &Path, pin: Option<&str>) -> Result<Self, String> {
        const INVALID: &str = "Invalid packaged Janet runner pin (CANT_BUILD_JANET_SHA256)";
        let expected = match pin {
            Some(raw) => {
                if raw.len() != 64
                    || !raw
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return Err(INVALID.into());
                }
                let mut digest = [0; 32];
                for (i, byte) in digest.iter_mut().enumerate() {
                    *byte = u8::from_str_radix(&raw[2 * i..2 * i + 2], 16).map_err(|_| INVALID)?;
                }
                Some(digest)
            }
            None => None,
        };
        let runner =
            exe.with_file_name(format!("cant-janet-runner{}", std::env::consts::EXE_SUFFIX));
        Self::pin_janet(&runner, expected)
            .map_err(|e| format!("Cannot pin Janet runner at {}: {e}", runner.display()))
    }

    pub(crate) fn is_direct(&self) -> bool {
        match self {
            Self::Path(path) => path.is_absolute(),
            Self::PinnedJanet(_) => true,
        }
    }

    pub(super) fn janet_reader(&self) -> io::Result<File> {
        match self {
            Self::Path(path) => open_direct(path),
            #[cfg(target_os = "linux")]
            // dup/try_clone would share the digest reader's file offset.
            Self::PinnedJanet(pin) => File::open(proc_fd(&pin.0)),
            #[cfg(not(target_os = "linux"))]
            Self::PinnedJanet(pin) => open_direct(&pin.0),
        }
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn janet_exec_path(&self) -> io::Result<PathBuf> {
        match self {
            Self::Path(path) => Ok(path.clone()),
            Self::PinnedJanet(pin) => Ok(pin.0.as_ref().clone()),
        }
    }
}

impl PinnedJanet {
    pub(super) fn command(&self) -> Command {
        #[cfg(target_os = "linux")]
        {
            Command::new(proc_fd(&self.0))
        }
        #[cfg(not(target_os = "linux"))]
        {
            Command::new(self.0.as_ref())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "linux")]
    use crate::runner_process::RunnerCommand;
    use std::{
        fs::{self, Permissions},
        os::unix::fs::{symlink, PermissionsExt},
    };

    #[test]
    fn owner_and_mount_policy() {
        let uid = rustix::process::geteuid().as_raw();
        assert!(trusted_owner_and_mode(0, 0o755, false));
        assert!(trusted_owner_and_mode(uid, 0o700, false));
        assert!(!trusted_owner_and_mode(
            if uid == 1 { 2 } else { 1 },
            0o755,
            false
        ));
        assert!(!trusted_owner_and_mode(uid, 0o755, true));
    }

    #[test]
    fn rejects_unsafe_or_unavailable_artifacts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runner");
        let expected = Sha256::digest(b"fixture").into();
        let pin = |path: &Path| RunnerExecutable::pin_janet(path, Some(expected));
        let pin_runtime = |path: &Path| RunnerExecutable::pin_janet(path, None);
        assert!(pin(Path::new("runner")).is_err());
        assert!(pin_runtime(Path::new("runner")).is_err());
        assert!(pin(dir.path()).is_err());
        assert!(pin(&path).is_err());
        assert!(pin_runtime(&path).is_err());
        let pipe = dir.path().join("fifo");
        let pipe_c = std::ffi::CString::new(pipe.as_os_str().as_encoded_bytes()).unwrap();
        // SAFETY: pipe_c is a valid NUL-terminated path for mkfifo.
        assert_eq!(unsafe { libc::mkfifo(pipe_c.as_ptr(), 0o600) }, 0);
        assert!(pin(&pipe).is_err());
        assert!(pin_runtime(&pipe).is_err());
        fs::write(&path, b"fixture").unwrap();
        for mode in [0o600, 0o777, 0o720, 0o702, 0o4700, 0o2700] {
            fs::set_permissions(&path, Permissions::from_mode(mode)).unwrap();
            assert_eq!(
                pin(&path).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
            assert_eq!(
                pin_runtime(&path).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }
        fs::set_permissions(&path, Permissions::from_mode(0o700)).unwrap();
        let link = dir.path().join("link");
        symlink(&path, &link).unwrap();
        assert!(pin(&link).is_err());
        assert!(pin_runtime(&link).is_err());
        let file = File::options().write(true).open(&path).unwrap();
        for len in [0, MAX_BYTES + 1] {
            file.set_len(len).unwrap();
            assert_eq!(pin(&path).unwrap_err().kind(), io::ErrorKind::InvalidInput);
            assert_eq!(
                pin_runtime(&path).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn sealed_target_survives_rewrite_and_replacement_for_both_launch_modes() {
        use rustix::{
            fs::{fcntl_get_seals, fcntl_getfl, OFlags},
            io::{fcntl_getfd, FdFlags},
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runner");
        // Small native executable: just report the argument supplied at launch.
        let bytes = fs::read("/bin/echo").unwrap();
        let expected = Sha256::digest(&bytes).into();
        for pin_expected in [Some(expected), None] {
            fs::write(&path, &bytes).unwrap();
            fs::set_permissions(&path, Permissions::from_mode(0o700)).unwrap();
            let target = RunnerExecutable::pin_janet(&path, pin_expected).unwrap();
            fs::write(&path, b"changed").unwrap();
            fs::rename(&path, dir.path().join("old")).unwrap();
            fs::write(&path, b"replacement").unwrap();
            fs::set_permissions(&path, Permissions::from_mode(0o700)).unwrap();
            assert_eq!(
                RunnerExecutable::pin_janet(&path, Some(expected))
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );

            let RunnerExecutable::PinnedJanet(pin) = &target else {
                panic!()
            };
            assert!(fcntl_getfd(&pin.0).unwrap().contains(FdFlags::CLOEXEC));
            assert_eq!(
                fcntl_getfl(&pin.0).unwrap() & OFlags::ACCMODE,
                OFlags::RDONLY
            );
            assert!(fcntl_get_seals(&pin.0).unwrap().contains(
                SealFlags::SEAL | SealFlags::GROW | SealFlags::SHRINK | SealFlags::WRITE
            ));
            let mut first = target.janet_reader().unwrap();
            let mut second = target.clone().janet_reader().unwrap();
            let (mut a, mut b) = (Vec::new(), Vec::new());
            first.read_to_end(&mut a).unwrap();
            second.read_to_end(&mut b).unwrap();
            assert_eq!(a, bytes);
            assert_eq!(b, bytes);

            let mut proc = RunnerCommand {
                executable: target.clone(),
                args: ["ok"].map(Into::into).into(),
            }
            .spawn()
            .unwrap();
            let mut out = String::new();
            tokio::io::AsyncReadExt::read_to_string(proc.child.stdout.as_mut().unwrap(), &mut out)
                .await
                .unwrap();
            assert!(proc.child.wait().await.unwrap().success());
            assert_eq!(out, "ok\n");
            let _ = fs::remove_file(dir.path().join("old"));
        }
    }
}
