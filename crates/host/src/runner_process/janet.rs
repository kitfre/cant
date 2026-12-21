//! Linux executable identity for Janet. Only the explicit path mode used by
//! fixtures opens the original artifact on subsequent launches.
use super::{Command, RunnerExecutable};
use rustix::fs::{
    accessat, fcntl_add_seals, fstatvfs, memfd_create, Access, AtFlags, MemfdFlags, SealFlags,
    StatVfsMountFlags, CWD,
};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, Permissions},
    io::{self, Read},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    },
    path::Path,
    sync::Arc,
};

const MAX_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Clone)]
pub struct PinnedJanet(Arc<File>);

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

fn trusted(uid: u32, mode: u32, mount: StatVfsMountFlags) -> bool {
    // Neither set-id nor writable by group/others.
    (uid == 0 || uid == rustix::process::geteuid().as_raw())
        && mode & 0o6022 == 0
        && !mount.contains(StatVfsMountFlags::NOEXEC)
}

fn checked_len(file: &File) -> io::Result<u64> {
    let meta = file.metadata()?;
    if !meta.is_file() || !(1..=MAX_BYTES).contains(&meta.len()) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    if !trusted(meta.uid(), meta.mode(), fstatvfs(file)?.f_flag) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    // Check effective access (including ACLs) through the held descriptor,
    // never by resolving the install path a second time.
    accessat(CWD, proc_fd(file), Access::EXEC_OK, AtFlags::EACCESS)?;
    Ok(meta.len())
}

impl RunnerExecutable {
    /// Synchronous startup only. `expected` must come from the trusted package,
    /// not a digest computed from the sibling being verified at runtime.
    pub fn pin_janet(path: &Path, expected: [u8; 32]) -> io::Result<Self> {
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
        if <[u8; 32]>::from(hash.finalize()) != expected {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Janet runner digest mismatch",
            ));
        }
        Ok(Self::PinnedJanet(PinnedJanet(Arc::new(reader))))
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
            // dup/try_clone would share the digest reader's file offset.
            Self::PinnedJanet(pin) => File::open(proc_fd(&pin.0)),
        }
    }
}

impl PinnedJanet {
    pub(super) fn command(&self) -> Command {
        Command::new(proc_fd(&self.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner_process::RunnerCommand;
    use rustix::{
        fs::{fcntl_get_seals, fcntl_getfl, mkfifoat, Mode, OFlags},
        io::{fcntl_getfd, FdFlags},
    };
    use std::{fs, os::unix::fs::symlink};

    #[test]
    fn owner_and_mount_policy() {
        let uid = rustix::process::geteuid().as_raw();
        let flags = StatVfsMountFlags::empty();
        assert!(trusted(0, 0o755, flags));
        assert!(trusted(uid, 0o700, flags));
        assert!(!trusted(if uid == 1 { 2 } else { 1 }, 0o755, flags));
        assert!(!trusted(uid, 0o755, StatVfsMountFlags::NOEXEC));
    }

    #[test]
    fn rejects_unsafe_or_unavailable_artifacts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runner");
        let expected = Sha256::digest(b"fixture").into();
        let pin = |path: &Path| RunnerExecutable::pin_janet(path, expected);
        assert!(pin(Path::new("runner")).is_err());
        assert!(pin(dir.path()).is_err());
        assert!(pin(&path).is_err());
        let pipe = dir.path().join("fifo");
        mkfifoat(CWD, &pipe, Mode::RUSR | Mode::WUSR).unwrap();
        assert!(pin(&pipe).is_err());
        fs::write(&path, b"fixture").unwrap();
        for mode in [0o600, 0o777, 0o720, 0o702, 0o4700, 0o2700] {
            fs::set_permissions(&path, Permissions::from_mode(mode)).unwrap();
            assert_eq!(
                pin(&path).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }
        fs::set_permissions(&path, Permissions::from_mode(0o700)).unwrap();
        let link = dir.path().join("link");
        symlink(&path, &link).unwrap();
        assert!(pin(&link).is_err());
        let file = File::options().write(true).open(&path).unwrap();
        for len in [0, MAX_BYTES + 1] {
            file.set_len(len).unwrap();
            assert_eq!(pin(&path).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        }
    }

    #[tokio::test]
    async fn sealed_target_survives_rewrite_and_replacement_for_both_launch_modes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runner");
        // Small native executable: just report the argument supplied at launch.
        let bytes = fs::read("/bin/echo").unwrap();
        let expected = Sha256::digest(&bytes).into();
        fs::write(&path, &bytes).unwrap();
        fs::set_permissions(&path, Permissions::from_mode(0o700)).unwrap();
        let target = RunnerExecutable::pin_janet(&path, expected).unwrap();
        fs::write(&path, b"changed").unwrap();
        fs::rename(&path, dir.path().join("old")).unwrap();
        fs::write(&path, b"replacement").unwrap();
        fs::set_permissions(&path, Permissions::from_mode(0o700)).unwrap();
        assert_eq!(
            RunnerExecutable::pin_janet(&path, expected)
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
        assert!(fcntl_get_seals(&pin.0)
            .unwrap()
            .contains(SealFlags::SEAL | SealFlags::GROW | SealFlags::SHRINK | SealFlags::WRITE));
        let mut first = target.janet_reader().unwrap();
        let mut second = target.clone().janet_reader().unwrap();
        for reader in [&mut first, &mut second] {
            let mut actual = Vec::new();
            reader.read_to_end(&mut actual).unwrap();
            assert_eq!(actual, bytes);
        }
        let mut command = RunnerCommand {
            executable: target,
            args: vec![],
        };
        let (durable, _, _socket) = command.spawn_janet().unwrap();
        let out = durable.child.wait_with_output().await.unwrap();
        assert!(out.status.success());
        assert!(out
            .stdout
            .starts_with(cant_protocol::runner::janet::FD_ARG.as_bytes()));
        command.args.push("--room-compute".into());
        let one_shot = command.spawn().unwrap();
        let out = one_shot.child.wait_with_output().await.unwrap();
        assert!(out.status.success());
        assert_eq!(out.stdout, b"--room-compute\n");
    }
}
