//! An auxiliary request has no wire language. Verify every new connection,
//! including post-subscription lookups and cancellation, before sending one.
use super::*;
use crate::daemon::{
    connect_for_guest, exchange, pong_guest, subscribe_on_stream, DaemonSubscription,
};
use tokio::net::UnixStream;

#[derive(Clone, Copy)]
pub(super) enum Endpoint<'a> {
    Legacy {
        path: &'a Path,
        pin: &'a GuestPin,
        autostart: bool,
    },
    #[cfg(all(target_os = "linux", feature = "janet-images"))]
    Agy {
        path: &'a Path,
        target: &'a agy::Target,
    },
}

impl Endpoint<'_> {
    async fn connect(self) -> Result<UnixStream, String> {
        match self {
            Self::Legacy {
                path,
                autostart: true,
                ..
            } => connect_for_guest(path, GuestClass::Legacy).await,
            Self::Legacy { path, .. } => UnixStream::connect(path)
                .await
                .map_err(|_| "Cant daemon is not running.".into()),
            #[cfg(all(target_os = "linux", feature = "janet-images"))]
            Self::Agy { path, .. } => janet::connect(path).await,
        }
    }

    // ToolInfo and Repl carry the pin on the wire. A replacement must check it.
    pub async fn tagged(self, request: &DaemonRequest) -> Result<DaemonResponse, String> {
        exchange(&mut self.connect().await?, request).await
    }

    pub async fn language(self) -> Result<&'static str, String> {
        let (path, pin) = match self {
            Self::Legacy { path, pin, .. } => (path, pin),
            #[cfg(all(target_os = "linux", feature = "janet-images"))]
            Self::Agy { .. } => return Err("Expected legacy MCP endpoint.".into()),
        };
        let guest = *pin
            .active
            .get_or_try_init(|| async { pong_guest(self.tagged(&DaemonRequest::Ping).await?) })
            .await?;
        Self::check(path, pin, guest)?;
        Ok(guest.as_str())
    }

    fn check(path: &Path, pin: &GuestPin, guest: GuestId) -> Result<(), String> {
        pin.check(path, guest)?;
        if !matches!(guest, GuestId::Steel | GuestId::Monty) {
            return Err("Janet MCP requires an explicit --session.".into());
        }
        if pin.active.get().is_some_and(|active| *active != guest) {
            return Err("Daemon language changed; reload the MCP client.".into());
        }
        Ok(())
    }

    async fn checked(self, mut stream: UnixStream) -> Result<UnixStream, String> {
        tokio::time::timeout(DISCOVERY_TIMEOUT, async {
            let guest = pong_guest(exchange(&mut stream, &DaemonRequest::Ping).await?)?;
            match self {
                Self::Legacy { path, pin, .. } => Self::check(path, pin, guest),
                #[cfg(all(target_os = "linux", feature = "janet-images"))]
                Self::Agy { target, .. } => target.check_aux(&mut stream, guest).await,
            }
        })
        .await
        .map_err(|_| "Timed out verifying Cant daemon.")??;
        Ok(stream)
    }

    // Cancel while waiting for preflight, not after dispatch: once a script
    // starts we need its receipt to cancel it on the verified daemon.
    pub async fn before_cancel(
        self,
        request: &DaemonRequest,
        cancel: &CancellationToken,
    ) -> Result<DaemonResponse, String> {
        let mut stream = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("Request cancelled.".into()),
            result = async { self.checked(self.connect().await?).await } => result?,
        };
        exchange(&mut stream, request).await
    }

    pub async fn send(self, request: &DaemonRequest) -> Result<DaemonResponse, String> {
        let mut stream = self.checked(self.connect().await?).await?;
        exchange(&mut stream, request).await
    }

    pub async fn if_running(
        self,
        request: &DaemonRequest,
    ) -> Result<Option<DaemonResponse>, String> {
        let stream = match self {
            Self::Legacy { path, .. } => match UnixStream::connect(path).await {
                Ok(stream) => stream,
                Err(_) => return Ok(None),
            },
            #[cfg(all(target_os = "linux", feature = "janet-images"))]
            Self::Agy { .. } => self.connect().await?,
        };
        let mut stream = self.checked(stream).await?;
        exchange(&mut stream, request).await.map(Some)
    }

    pub async fn subscribe(
        self,
        sid: &str,
        channels: bool,
        cancel: &CancellationToken,
    ) -> Result<DaemonSubscription, String> {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err("Subscription cancelled.".into()),
            result = async {
                let stream = self.checked(self.connect().await?).await?;
                subscribe_on_stream(stream, Some(sid.into()), channels, false).await
            } => result,
        }
    }
}
