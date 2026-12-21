//! An auxiliary request has no wire language. Verify every new connection,
//! including post-subscription lookups and cancellation, before sending one.
use super::*;
use crate::daemon::{
    connect_for_guest, exchange, pong_guest, subscribe_on_stream, DaemonSubscription,
};
use tokio::net::UnixStream;

#[derive(Clone, Copy)]
pub(super) struct Endpoint<'a> {
    pub path: &'a Path,
    pub pin: &'a GuestPin,
    pub autostart: bool,
}

impl Endpoint<'_> {
    async fn connect(self) -> Result<UnixStream, String> {
        if self.autostart {
            connect_for_guest(self.path, GuestClass::Legacy).await
        } else {
            UnixStream::connect(self.path)
                .await
                .map_err(|_| "Cant daemon is not running.".into())
        }
    }

    // ToolInfo and Repl carry the pin on the wire. A replacement must check it.
    pub async fn tagged(self, request: &DaemonRequest) -> Result<DaemonResponse, String> {
        exchange(&mut self.connect().await?, request).await
    }

    pub async fn language(self) -> Result<&'static str, String> {
        let guest = *self
            .pin
            .active
            .get_or_try_init(|| async { pong_guest(self.tagged(&DaemonRequest::Ping).await?) })
            .await?;
        self.check(guest)?;
        Ok(guest.as_str())
    }

    fn check(self, guest: GuestId) -> Result<(), String> {
        self.pin.check(self.path, guest)?;
        if !matches!(guest, GuestId::Steel | GuestId::Monty) {
            return Err("Janet MCP requires an explicit --session.".into());
        }
        if self.pin.active.get().is_some_and(|active| *active != guest) {
            return Err("Daemon language changed; reload the MCP client.".into());
        }
        Ok(())
    }

    async fn checked(self, mut stream: UnixStream) -> Result<UnixStream, String> {
        let reply = tokio::time::timeout(
            DISCOVERY_TIMEOUT,
            exchange(&mut stream, &DaemonRequest::Ping),
        )
        .await
        .map_err(|_| "Timed out verifying Cant daemon.")??;
        self.check(pong_guest(reply)?)?;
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
        let Ok(stream) = UnixStream::connect(self.path).await else {
            return Ok(None);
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
