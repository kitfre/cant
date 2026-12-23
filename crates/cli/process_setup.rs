//! Unix startup for native runner child processes.
use std::{fs::File, io, os::fd::FromRawFd};

pub const DEFAULT_LIVE_MEMORY_MB: u64 = 512;
pub const MIN_LIVE_MEMORY_MB: u64 = 64;
pub const MAX_LIVE_MEMORY_MB: u64 = 1024;
pub const LIVE_MEMORY_ENV: &str = "CANT_RUNNER_LIVE_MEMORY_MB";

fn checked(value: libc::c_int) -> io::Result<libc::c_int> {
    if value < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(value)
    }
}

/// Optional host-configured live memory budget in MiB (`64..=1024`), if explicitly set.
#[allow(dead_code)]
pub fn configured_live_memory_mb() -> Option<u64> {
    std::env::var(LIVE_MEMORY_ENV)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .map(|mb| mb.clamp(MIN_LIVE_MEMORY_MB, MAX_LIVE_MEMORY_MB))
}

/// Effective live memory budget in MiB (`64..=1024`, default `512`).
pub fn live_memory_mb() -> u64 {
    configured_live_memory_mb().unwrap_or(DEFAULT_LIVE_MEMORY_MB)
}

/// Linux `RLIMIT_AS` scaled safely for the configured live memory budget:
/// `max(2 GiB, live_mem * 2 + 512 MiB)`.
pub fn rlimit_as_bytes(live_memory_mb: u64) -> u64 {
    let live = live_memory_mb
        .clamp(MIN_LIVE_MEMORY_MB, MAX_LIVE_MEMORY_MB)
        .saturating_mul(1024 * 1024);
    let floor = 2u64 * 1024 * 1024 * 1024;
    floor.max(live.saturating_mul(2).saturating_add(512 * 1024 * 1024))
}

pub fn private_protocol() -> io::Result<(File, File)> {
    // The runner's standard ports must never reference the JSONL transport. Close-on-exec also prevents
    // accidental inheritance should initialization acquire subprocess functionality in the future.
    unsafe {
        let input = File::from_raw_fd(checked(libc::fcntl(0, libc::F_DUPFD_CLOEXEC, 3))?);
        let output = File::from_raw_fd(checked(libc::fcntl(1, libc::F_DUPFD_CLOEXEC, 3))?);
        let null = File::open("/dev/null")?;
        use std::os::fd::AsRawFd;
        checked(libc::dup2(null.as_raw_fd(), 0))?;
        let sink = std::fs::OpenOptions::new().write(true).open("/dev/null")?;
        checked(libc::dup2(sink.as_raw_fd(), 1))?;
        checked(libc::dup2(sink.as_raw_fd(), 2))?;
        Ok((input, output))
    }
}

pub fn resource_limits() -> io::Result<()> {
    resource_limits_for(live_memory_mb())
}

pub fn resource_limits_for(live_memory_mb: u64) -> io::Result<()> {
    for (resource, limit) in [
        #[cfg(target_os = "linux")] // Darwin aliases RLIMIT_AS to RLIMIT_RSS.
        (libc::RLIMIT_AS, rlimit_as_bytes(live_memory_mb)),
        #[cfg(target_os = "linux")]
        (libc::RLIMIT_STACK, 16 * 1024 * 1024),
        (libc::RLIMIT_CORE, 0),
        (libc::RLIMIT_CPU, 3600),
    ] {
        let mut limits = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        unsafe {
            checked(libc::getrlimit(resource, &mut limits))?;
            limits.rlim_cur = limits.rlim_cur.min(limit);
            limits.rlim_max = limits.rlim_max.min(limit);
            checked(libc::setrlimit(resource, &limits))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod limit_tests {
    #[test]
    fn rlimit_as_scales_safely_with_live_memory_budget() {
        const MIB: u64 = 1024 * 1024;
        const GIB: u64 = 1024 * MIB;
        assert_eq!(super::rlimit_as_bytes(64), 2 * GIB);
        assert_eq!(super::rlimit_as_bytes(512), 2 * GIB);
        assert_eq!(super::rlimit_as_bytes(768), 2 * GIB);
        assert_eq!(super::rlimit_as_bytes(1024), 2560 * MIB);
        // Out-of-range values clamp safely.
        assert_eq!(super::rlimit_as_bytes(0), 2 * GIB);
        assert_eq!(super::rlimit_as_bytes(9999), 2560 * MIB);
    }

    #[test]
    fn accepts_stricter_inherited_limits() {
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "process_setup::limit_tests::cpu_probe",
                "--ignored",
            ])
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stdout)
        );
    }
    #[test]
    #[ignore]
    fn cpu_probe() {
        let mut cap = libc::rlimit {
            rlim_cur: 5,
            rlim_max: 5,
        };
        unsafe {
            assert_eq!(libc::setrlimit(libc::RLIMIT_CPU, &cap), 0);
        }
        super::resource_limits().unwrap();
        unsafe {
            assert_eq!(libc::getrlimit(libc::RLIMIT_CPU, &mut cap), 0);
        }
        assert_eq!(cap.rlim_cur, 5);
    }
}
