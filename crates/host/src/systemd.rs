//! Zero-dependency Linux `sd_notify` support (`READY=1`, `WATCHDOG=1`, `STOPPING=1`).
//!
//! Captures `NOTIFY_SOCKET`, `WATCHDOG_USEC`, and `WATCHDOG_PID` once at daemon
//! startup so subsequent child processes or env changes cannot alter supervision
//! detection. On non-Linux platforms or when `NOTIFY_SOCKET` is absent/invalid,
//! all notifications are safe no-ops and `is_supervised()` returns `false`.

use std::time::Duration;

/// Exit status returned by a systemd-supervised `cant daemon` after draining for
/// a requested restart (`cant restart` or `(daemon/restart)`). Paired with
/// `RestartForceExitStatus=75` in `cant.service` (`EX_TEMPFAIL`).
pub const RESTART_EXIT_CODE: i32 = 75;

#[derive(Clone, Debug)]
pub struct Notifier {
    #[cfg(target_os = "linux")]
    socket: Option<String>,
    watchdog_interval: Option<Duration>,
}

impl Notifier {
    pub fn disabled() -> Self {
        Self {
            #[cfg(target_os = "linux")]
            socket: None,
            watchdog_interval: None,
        }
    }

    pub fn from_env() -> Self {
        Self::from_values(
            std::env::var("NOTIFY_SOCKET").ok(),
            std::env::var("WATCHDOG_USEC").ok(),
            std::env::var("WATCHDOG_PID").ok(),
            std::process::id(),
        )
    }

    fn from_values(
        notify_socket: Option<String>,
        watchdog_usec: Option<String>,
        watchdog_pid: Option<String>,
        current_pid: u32,
    ) -> Self {
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (notify_socket, watchdog_usec, watchdog_pid, current_pid);
            return Self::disabled();
        }
        #[cfg(target_os = "linux")]
        {
            // If WATCHDOG_PID is inherited from a parent supervisor for a different PID,
            // treat this process as unsupervised so isolated child daemons never inherit
            // a parent unit's NOTIFY_SOCKET.
            if let Some(pid_raw) = watchdog_pid.as_deref().filter(|s| !s.is_empty()) {
                if pid_raw.parse::<u32>().ok() != Some(current_pid) {
                    return Self::disabled();
                }
            }
            let socket = notify_socket
                .filter(|s| s.len() >= 2 && (s.starts_with('/') || s.starts_with('@')));
            let watchdog_interval = if socket.is_some() {
                parse_watchdog(watchdog_usec.as_deref())
            } else {
                None
            };
            Self {
                socket,
                watchdog_interval,
            }
        }
    }

    /// True when this daemon was launched under systemd `Type=notify` (`NOTIFY_SOCKET` set).
    pub fn is_supervised(&self) -> bool {
        #[cfg(target_os = "linux")]
        {
            self.socket.is_some()
        }
        #[cfg(not(target_os = "linux"))]
        {
            false
        }
    }

    /// Heartbeat interval (`WATCHDOG_USEC / 2`, clamped to at least 200ms) when
    /// systemd watchdog supervision is active for this PID.
    pub fn watchdog_interval(&self) -> Option<Duration> {
        self.watchdog_interval
    }

    pub fn notify_ready(&self) -> bool {
        self.send("READY=1\nSTATUS=Ready")
    }

    pub fn notify_watchdog(&self) -> bool {
        self.send("WATCHDOG=1")
    }

    pub fn notify_stopping(&self, status: &str) -> bool {
        let clean: String = status
            .chars()
            .filter(|c| !matches!(c, '\n' | '\r'))
            .take(160)
            .collect();
        if clean.is_empty() {
            self.send("STOPPING=1")
        } else {
            self.send(&format!("STOPPING=1\nSTATUS={clean}"))
        }
    }

    #[cfg(target_os = "linux")]
    fn send(&self, payload: &str) -> bool {
        use std::os::linux::net::SocketAddrExt;
        use std::os::unix::net::{SocketAddr, UnixDatagram};

        let Some(ref target) = self.socket else {
            return false;
        };
        let Ok(sock) = UnixDatagram::unbound() else {
            return false;
        };
        let addr = if let Some(abstract_name) = target.strip_prefix('@') {
            SocketAddr::from_abstract_name(abstract_name.as_bytes())
        } else {
            SocketAddr::from_pathname(target)
        };
        let Ok(addr) = addr else {
            return false;
        };
        let _ = sock.set_nonblocking(true);
        sock.send_to_addr(payload.as_bytes(), &addr).is_ok()
    }

    #[cfg(not(target_os = "linux"))]
    fn send(&self, _payload: &str) -> bool {
        false
    }
}

#[cfg(target_os = "linux")]
fn parse_watchdog(watchdog_usec: Option<&str>) -> Option<Duration> {
    let usec: u64 = watchdog_usec?.parse().ok()?;
    if usec == 0 {
        return None;
    }
    Some(Duration::from_micros(usec / 2).max(Duration::from_millis(200)))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::os::unix::net::UnixDatagram;

    #[test]
    fn sends_ready_watchdog_and_stopping_to_notify_socket() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("notify.sock");
        let server = UnixDatagram::bind(&sock_path).unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();

        let notifier = Notifier::from_values(
            Some(sock_path.to_string_lossy().into_owned()),
            Some("1000000".into()),
            Some("4242".into()),
            4242,
        );
        assert!(notifier.is_supervised());
        assert_eq!(
            notifier.watchdog_interval(),
            Some(Duration::from_millis(500))
        );

        assert!(notifier.notify_ready());
        let mut buf = [0u8; 256];
        let n = server.recv(&mut buf).unwrap();
        assert_eq!(
            std::str::from_utf8(&buf[..n]).unwrap(),
            "READY=1\nSTATUS=Ready"
        );

        assert!(notifier.notify_watchdog());
        let n = server.recv(&mut buf).unwrap();
        assert_eq!(std::str::from_utf8(&buf[..n]).unwrap(), "WATCHDOG=1");

        assert!(notifier.notify_stopping("Draining\nnow"));
        let n = server.recv(&mut buf).unwrap();
        assert_eq!(
            std::str::from_utf8(&buf[..n]).unwrap(),
            "STOPPING=1\nSTATUS=Drainingnow"
        );
    }

    #[test]
    fn ignores_mismatched_watchdog_pid_and_missing_socket() {
        let mismatched = Notifier::from_values(
            Some("/tmp/nonexistent-notify.sock".into()),
            Some("2000000".into()),
            Some("9999".into()),
            4242,
        );
        assert!(!mismatched.is_supervised());
        assert_eq!(mismatched.watchdog_interval(), None);

        for bad_socket in ["/", "@", "", "relative/path"] {
            let invalid = Notifier::from_values(Some(bad_socket.into()), None, None, 4242);
            assert!(
                !invalid.is_supervised(),
                "socket {bad_socket:?} should be rejected"
            );
        }

        let absent = Notifier::from_values(None, Some("2000000".into()), None, 4242);
        assert!(!absent.is_supervised());
        assert_eq!(absent.watchdog_interval(), None);
        assert!(!absent.notify_ready());
    }
}
