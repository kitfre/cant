//! Bounded, non-sensitive host capability probing for `cant node`.
//!
//! Never scans arbitrary user directories or exposes PCI serials/hardware UUIDs.
//! Every external tool probe is bounded by a 2-second timeout and an explicit allowlist.

use cant_protocol::daemon::{Backend, NodeCapabilities};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_PROBE_STDOUT_BYTES: u64 = 4096;

const ALLOWLIST_TOOLCHAINS: &[(&str, &[&str])] = &[
    ("cargo", &["--version"]),
    ("rustc", &["--version"]),
    ("blood", &["--version"]),
    ("xcodebuild", &["-version"]),
    ("swift", &["--version"]),
    ("just", &["--version"]),
    ("bun", &["--version"]),
    ("node", &["--version"]),
    ("git", &["--version"]),
    ("jj", &["--version"]),
];

/// Probe safe, coarse host facts (OS, arch, CPU/RAM, coarse GPU class, installed drivers,
/// available REPL backends, and allowlisted toolchain versions) merged with validated labels.
pub async fn probe_host_capabilities(labels: Vec<String>) -> NodeCapabilities {
    let os = normalize_os(std::env::consts::OS);
    let arch = normalize_arch(std::env::consts::ARCH);
    let cpu_cores = std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(1);
    let memory_gib = probe_memory_gib().await;
    let gpu = probe_gpu_class(&os, &arch);
    let drivers = probe_installed_drivers();
    let backends = probe_available_backends();
    let toolchains = probe_toolchains().await;

    NodeCapabilities {
        os,
        arch,
        cpu_cores,
        memory_gib,
        gpu,
        drivers,
        backends,
        toolchains,
        labels,
    }
}

pub(crate) fn normalize_os(raw: &str) -> String {
    match raw {
        "macos" | "darwin" => "macos".to_owned(),
        "linux" => "linux".to_owned(),
        other => other.to_owned(),
    }
}

pub(crate) fn normalize_arch(raw: &str) -> String {
    match raw {
        "aarch64" => "arm64".to_owned(),
        "x86_64" => "x86_64".to_owned(),
        other => other.to_owned(),
    }
}

async fn probe_memory_gib() -> u32 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(content) = tokio::fs::read_to_string("/proc/meminfo").await {
            if let Some(gib) = parse_linux_meminfo_gib(&content) {
                return gib;
            }
        }
        0
    }
    #[cfg(target_os = "macos")]
    {
        let res = tokio::time::timeout(
            PROBE_TIMEOUT,
            Command::new("sysctl")
                .args(["-n", "hw.memsize"])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .output(),
        )
        .await;
        if let Ok(Ok(out)) = res {
            if out.status.success() {
                if let Ok(bytes) = String::from_utf8_lossy(&out.stdout).trim().parse::<u64>() {
                    return ((bytes + (1 << 29)) >> 30).min(u32::MAX as u64) as u32;
                }
            }
        }
        0
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        0
    }
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn parse_linux_meminfo_gib(meminfo: &str) -> Option<u32> {
    for line in meminfo.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
            // Round to nearest GiB (1 GiB = 1024 * 1024 KiB).
            let gib = (kb + (512 * 1024)) / (1024 * 1024);
            return Some(gib.max(1).min(u32::MAX as u64) as u32);
        }
    }
    None
}

fn probe_gpu_class(os: &str, arch: &str) -> Option<String> {
    if os == "macos" && arch == "arm64" {
        return Some("apple-metal".to_owned());
    }
    if Path::new("/dev/nvidia0").exists() {
        return Some("nvidia".to_owned());
    }
    if Path::new("/dev/kfd").exists() {
        return Some("amd".to_owned());
    }
    None
}

fn probe_installed_drivers() -> Vec<String> {
    let mut out = Vec::new();
    for drv in ["pi", "agy", "codex"] {
        if find_executable_on_path(drv).is_some() {
            out.push(drv.to_owned());
        }
    }
    out
}

fn probe_available_backends() -> Vec<Backend> {
    let mut out = vec![Backend::Native];
    // Compiled-in / bundled runners on this host binary.
    out.push(Backend::Janet);
    out.push(Backend::Lua);
    out.push(Backend::Monty);
    out.push(Backend::PsychoScript);
    out
}

async fn probe_toolchains() -> Vec<String> {
    let mut found = Vec::new();
    for (name, args) in ALLOWLIST_TOOLCHAINS {
        let Some(exe) = find_executable_on_path(name) else {
            continue;
        };
        let label = probe_one_toolchain(name, &exe, args).await;
        found.push(label);
    }
    found
}

async fn probe_one_toolchain(name: &str, exe: &Path, args: &[&str]) -> String {
    use tokio::io::AsyncReadExt;

    let mut cmd = Command::new(exe);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let Ok(mut child) = cmd.spawn() else {
        return name.to_owned();
    };
    let Some(stdout) = child.stdout.take() else {
        return name.to_owned();
    };
    let fut = async {
        let mut buf = Vec::new();
        let mut reader = stdout.take(MAX_PROBE_STDOUT_BYTES);
        let _ = reader.read_to_end(&mut buf).await;
        drop(reader);
        let status = child.wait().await.ok()?;
        status.success().then_some(buf)
    };
    if let Ok(Some(buf)) = tokio::time::timeout(PROBE_TIMEOUT, fut).await {
        let text = String::from_utf8_lossy(&buf);
        if let Some(ver) = extract_major_minor(&text) {
            return format!("{name} {ver}");
        }
    }
    name.to_owned()
}

/// Extract the first `MAJOR.MINOR` numeric pair from a short `--version` line (e.g. `"rustc 1.85.0"` -> `"1.85"`).
pub(crate) fn extract_major_minor(raw: &str) -> Option<String> {
    let first_line = raw.lines().next()?.trim();
    for token in first_line.split_whitespace() {
        let cleaned = token
            .trim_start_matches('v')
            .trim_end_matches(|c: char| !c.is_ascii_digit());
        let mut parts = cleaned.split('.');
        let (Some(major), Some(minor)) = (parts.next(), parts.next()) else {
            continue;
        };
        if !major.is_empty()
            && !minor.is_empty()
            && major.len() <= 4
            && minor.len() <= 4
            && major.bytes().all(|b| b.is_ascii_digit())
            && minor.bytes().all(|b| b.is_ascii_digit())
        {
            return Some(format!("{major}.{minor}"));
        }
    }
    None
}

fn find_executable_on_path(bin: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(bin);
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_arch_and_parses_versions_and_meminfo() {
        assert_eq!(normalize_arch("aarch64"), "arm64");
        assert_eq!(normalize_arch("x86_64"), "x86_64");
        assert_eq!(
            extract_major_minor("rustc 1.85.1 (4eb161250 2025-03-15)\n"),
            Some("1.85".into())
        );
        assert_eq!(extract_major_minor("v22.14.0\n"), Some("22.14".into()));
        assert_eq!(
            extract_major_minor("git version 2.47.2\n"),
            Some("2.47".into())
        );
        assert_eq!(
            parse_linux_meminfo_gib("MemTotal:       33554432 kB\nMemFree: 1000 kB\n"),
            Some(32)
        );
    }
}
