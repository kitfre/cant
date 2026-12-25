//! Reusable executable identity pinning for native language runners (Janet,
//! Monty, and future direct runners). On Linux the sibling binary is copied
//! into a sealed memfd (zero TOCTOU between hash and exec). On macOS/other Unix
//! it is validated in place (owner, mode, non-NOEXEC mount, executable access,
//! and optional SHA-256 digest).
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
const MAX_PREVIOUS: usize = 4;

#[derive(Clone)]
pub struct PinnedRunner {
    current: Arc<PinnedImage>,
    previous: [Option<Arc<PinnedImage>>; MAX_PREVIOUS],
}

struct PinnedImage {
    #[cfg(target_os = "linux")]
    file: File,
    #[cfg(not(target_os = "linux"))]
    path: PathBuf,
    label: String,
    digest: [u8; 32],
}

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
    fn pinned(image: PinnedImage) -> Self {
        Self::Pinned(PinnedRunner {
            current: Arc::new(image),
            previous: Default::default(),
        })
    }

    /// Synchronous startup only. When `expected` is `Some`, enforces the
    /// packaged SHA-256 digest; when `None`, pins the verified sibling runner
    /// at runtime (sealed into a Linux memfd before hashing so exec and hash
    /// share the exact same immutable descriptor).
    #[cfg(target_os = "linux")]
    pub fn pin(path: &Path, expected: Option<[u8; 32]>, label: &str) -> io::Result<Self> {
        let mut source = open_direct(path)?;
        let len = checked_len(&source)?;

        let memfd_name = if label.is_empty() || label.contains('\0') {
            "cant-runner"
        } else {
            label
        };
        let flags = MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING;
        let mut seals = SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL;
        let fd = match memfd_create(memfd_name, flags | MemfdFlags::EXEC) {
            Ok(fd) => {
                seals |= SealFlags::EXEC;
                fd
            }
            // Pre-6.3 kernels have neither MFD_EXEC nor F_SEAL_EXEC.
            Err(rustix::io::Errno::INVAL) => memfd_create(memfd_name, flags)?,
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
                    format!("{memfd_name} runner digest mismatch"),
                ));
            }
        }
        Ok(Self::pinned(PinnedImage {
            file: reader,
            label: memfd_name.into(),
            digest,
        }))
    }

    /// Synchronous startup only. Verifies the sibling runner in place and
    /// checks its SHA-256 digest when `expected` is `Some`.
    #[cfg(not(target_os = "linux"))]
    pub fn pin(path: &Path, expected: Option<[u8; 32]>, label: &str) -> io::Result<Self> {
        let mut source = open_direct(path)?;
        let len = checked_len(&source, path)?;
        let mut hash = Sha256::new();
        if io::copy(&mut source.by_ref().take(len), &mut hash)? != len
            || source.read(&mut [0])? != 0
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let digest: [u8; 32] = hash.finalize().into();
        let display_label = if label.is_empty() {
            "cant-runner"
        } else {
            label
        };
        if let Some(expected) = expected {
            if digest != expected {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{display_label} runner digest mismatch"),
                ));
            }
        }
        Ok(Self::pinned(PinnedImage {
            path: path.to_path_buf(),
            label: display_label.into(),
            digest,
        }))
    }

    /// Backwards-compatible helper for pinning `cant-janet-runner`.
    pub fn pin_janet(path: &Path, expected: Option<[u8; 32]>) -> io::Result<Self> {
        Self::pin(path, expected, "cant-janet")
    }

    /// Resolve and pin a sibling runner binary (e.g. `cant-janet-runner`,
    /// `cant-monty-runner`) next to `exe`, enforcing an optional lowercase hex
    /// SHA-256 digest pin.
    pub fn pin_sibling(
        exe: &Path,
        binary_stem: &str,
        label: &str,
        pin: Option<&str>,
        pin_env_name: &str,
    ) -> Result<Self, String> {
        let invalid = || format!("Invalid packaged runner pin ({pin_env_name})");
        let expected = match pin {
            Some(raw) => {
                if raw.len() != 64
                    || !raw
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return Err(invalid());
                }
                let mut digest = [0; 32];
                for (i, byte) in digest.iter_mut().enumerate() {
                    *byte =
                        u8::from_str_radix(&raw[2 * i..2 * i + 2], 16).map_err(|_| invalid())?;
                }
                Some(digest)
            }
            None => None,
        };
        let runner = exe.with_file_name(format!("{binary_stem}{}", std::env::consts::EXE_SUFFIX));
        Self::pin(&runner, expected, label)
            .map_err(|e| format!("Cannot pin {label} runner at {}: {e}", runner.display()))
    }

    /// Restoring older images requires explicit pins for the whole chain.
    pub fn pin_sibling_janet(exe: &Path, pin: Option<&str>) -> Result<Self, String> {
        Self::pin_janet_chain(
            exe,
            [
                pin,
                option_env!("CANT_BUILD_JANET_PREVIOUS_SHA256"),
                option_env!("CANT_BUILD_JANET_PREVIOUS_2_SHA256"),
                option_env!("CANT_BUILD_JANET_PREVIOUS_3_SHA256"),
                option_env!("CANT_BUILD_JANET_PREVIOUS_4_SHA256"),
            ],
        )
    }

    fn pin_janet_chain(exe: &Path, pins: [Option<&str>; MAX_PREVIOUS + 1]) -> Result<Self, String> {
        let [pin, previous, previous_2, previous_3, previous_4] = pins;
        let older = [
            (
                previous,
                "cant-janet-runner-previous",
                "cant-janet-previous",
                "CANT_BUILD_JANET_PREVIOUS_SHA256",
            ),
            (
                previous_2,
                "cant-janet-runner-previous-2",
                "cant-janet-previous-2",
                "CANT_BUILD_JANET_PREVIOUS_2_SHA256",
            ),
            (
                previous_3,
                "cant-janet-runner-previous-3",
                "cant-janet-previous-3",
                "CANT_BUILD_JANET_PREVIOUS_3_SHA256",
            ),
            (
                previous_4,
                "cant-janet-runner-previous-4",
                "cant-janet-previous-4",
                "CANT_BUILD_JANET_PREVIOUS_4_SHA256",
            ),
        ];
        for (index, (pin, _, _, env)) in older.iter().enumerate() {
            let newer = &pins[..=index];
            if pin.is_some() && (newer.contains(&None) || newer.contains(pin)) {
                return Err(format!("{env} requires contiguous, distinct Janet pins"));
            }
        }
        let mut runner = Self::pin_sibling(
            exe,
            "cant-janet-runner",
            "cant-janet",
            pin,
            "CANT_BUILD_JANET_SHA256",
        )?;
        for (index, (pin, stem, label, env)) in older.into_iter().enumerate() {
            let Some(pin) = pin else { break };
            let prior = Self::pin_sibling(exe, stem, label, Some(pin), env)?;
            let (Self::Pinned(main), Self::Pinned(prior)) = (&mut runner, prior) else {
                return Err("Expected pinned Janet runners".into());
            };
            main.previous[index] = Some(prior.current);
        }
        Ok(runner)
    }

    /// Resolve and pin the sibling `cant-monty-runner` next to `exe`, enforcing
    /// an optional lowercase hex SHA-256 `CANT_BUILD_MONTY_SHA256` digest pin.
    pub fn pin_sibling_monty(exe: &Path, pin: Option<&str>) -> Result<Self, String> {
        Self::pin_sibling(
            exe,
            "cant-monty-runner",
            "cant-monty",
            pin,
            "CANT_BUILD_MONTY_SHA256",
        )
    }

    /// Runtime-only pin: PsychoScript has no runner override or baked digest.
    pub fn pin_sibling_psychoscript(exe: &Path) -> Result<Self, String> {
        let runner = exe.with_file_name("cant-psychoscript-runner");
        Self::pin(&runner, None, "cant-psychoscript").map_err(|e| {
            format!(
                "Cannot pin cant-psychoscript runner at {}: {e}",
                runner.display()
            )
        })
    }

    pub(crate) fn is_direct(&self) -> bool {
        match self {
            Self::Path(path) => path.is_absolute(),
            Self::Pinned(_) => true,
        }
    }

    pub(super) fn checkpoint_reader(&self) -> io::Result<File> {
        match self {
            Self::Path(path) => open_direct(path),
            #[cfg(target_os = "linux")]
            // dup/try_clone would share the digest reader's file offset.
            Self::Pinned(pin) => File::open(proc_fd(&pin.current.file)),
            #[cfg(not(target_os = "linux"))]
            Self::Pinned(pin) => open_direct(&pin.current.path),
        }
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn checkpoint_exec_path(&self) -> io::Result<PathBuf> {
        match self {
            Self::Path(path) => Ok(path.clone()),
            Self::Pinned(pin) => Ok(pin.current.path.clone()),
        }
    }
}

impl PinnedRunner {
    pub(crate) fn digest(&self) -> [u8; 32] {
        self.current.digest
    }

    pub(super) fn previous(&self) -> Option<Self> {
        let mut previous = self.previous.clone();
        let current = previous[0].take()?;
        previous.rotate_left(1);
        Some(Self { current, previous })
    }

    pub(super) fn label(&self) -> &str {
        &self.current.label
    }

    pub(super) fn command(&self) -> Command {
        #[cfg(target_os = "linux")]
        {
            Command::new(proc_fd(&self.current.file))
        }
        #[cfg(not(target_os = "linux"))]
        {
            Command::new(&self.current.path)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner_process::RunnerCommand;
    use std::{
        fs::{self, Permissions},
        os::unix::fs::{symlink, PermissionsExt},
    };

    #[test]
    fn janet_fallback_requires_contiguous_distinct_exact_siblings() {
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("cant");
        let install = |name: &str, bytes: &[u8]| {
            let path = dir.path().join(name);
            fs::write(&path, bytes).unwrap();
            fs::set_permissions(path, Permissions::from_mode(0o700)).unwrap();
        };
        let names = [
            "cant-janet-runner",
            "cant-janet-runner-previous",
            "cant-janet-runner-previous-2",
            "cant-janet-runner-previous-3",
            "cant-janet-runner-previous-4",
        ];
        let images = ["current", "previous", "older", "even older", "oldest"];
        let hashes = images.map(|image| format!("{:x}", Sha256::digest(image.as_bytes())));
        let pins = hashes.each_ref().map(|hash| Some(hash.as_str()));
        let chain = |pins| RunnerExecutable::pin_janet_chain(&exe, pins);
        let mut prefix = [None; MAX_PREVIOUS + 1];
        for (index, name) in names.into_iter().enumerate() {
            prefix[index] = pins[index];
            assert!(chain(prefix).unwrap_err().contains(name));
            install(name, b"changed");
            assert!(chain(prefix).unwrap_err().contains("digest mismatch"));
            install(name, images[index].as_bytes());

            let mut malformed = prefix;
            malformed[index] = Some("bad");
            assert!(chain(malformed)
                .unwrap_err()
                .contains("Invalid packaged runner pin"));
            for (earlier, &pin) in pins[..index].iter().enumerate() {
                let mut gap = prefix;
                gap[earlier] = None;
                assert!(chain(gap).unwrap_err().contains("contiguous"));
                let mut duplicate = prefix;
                duplicate[index] = pin;
                assert!(chain(duplicate).unwrap_err().contains("distinct"));
            }
        }

        let check = |pins, expected: &[&str]| {
            let command = RunnerCommand {
                executable: chain(pins).unwrap(),
                args: vec![],
            };
            let mut candidates =
                std::iter::successors(Some(command), RunnerCommand::previous_checkpoint);
            for &image in expected {
                let mut bytes = String::new();
                candidates
                    .next()
                    .unwrap()
                    .executable
                    .checkpoint_reader()
                    .unwrap()
                    .read_to_string(&mut bytes)
                    .unwrap();
                assert_eq!(bytes, image);
            }
            assert!(candidates.next().is_none());
        };
        check([None; MAX_PREVIOUS + 1], &images[..1]);
        for len in 1..=pins.len() {
            let mut prefix = pins;
            prefix[len..].fill(None);
            check(prefix, &images[..len]);
        }
    }

    #[test]
    fn ownership_mode_and_mount_gate_is_explicit() {
        let uid = rustix::process::geteuid().as_raw();
        assert!(trusted_owner_and_mode(0, 0o755, false));
        assert!(trusted_owner_and_mode(uid, 0o700, false));
        assert!(!trusted_owner_and_mode(uid, 0o720, false));
        assert!(!trusted_owner_and_mode(uid, 0o702, false));
        assert!(!trusted_owner_and_mode(uid, 0o4755, false));
        assert!(!trusted_owner_and_mode(uid, 0o2755, false));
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
        for (label, pin_expected) in [("cant-janet", Some(expected)), ("cant-monty", None)] {
            fs::write(&path, &bytes).unwrap();
            fs::set_permissions(&path, Permissions::from_mode(0o700)).unwrap();
            let target = RunnerExecutable::pin(&path, pin_expected, label).unwrap();
            fs::write(&path, b"changed").unwrap();
            fs::rename(&path, dir.path().join("old")).unwrap();
            fs::write(&path, b"replacement").unwrap();
            fs::set_permissions(&path, Permissions::from_mode(0o700)).unwrap();
            assert_eq!(
                RunnerExecutable::pin(&path, Some(expected), label)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );

            let RunnerExecutable::Pinned(pin) = &target else {
                panic!()
            };
            assert_eq!(pin.label(), label);
            assert!(fcntl_getfd(&pin.current.file)
                .unwrap()
                .contains(FdFlags::CLOEXEC));
            assert_eq!(
                fcntl_getfl(&pin.current.file).unwrap() & OFlags::ACCMODE,
                OFlags::RDONLY
            );
            assert!(fcntl_get_seals(&pin.current.file).unwrap().contains(
                SealFlags::SEAL | SealFlags::GROW | SealFlags::SHRINK | SealFlags::WRITE
            ));
            let mut first = target.checkpoint_reader().unwrap();
            let mut second = target.clone().checkpoint_reader().unwrap();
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
