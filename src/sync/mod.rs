use std::{
    sync::{
        atomic::{
            AtomicU64,
            Ordering,
        },
        Arc,
    },
    time::Duration,
};

use async_trait::async_trait;
use convex_sync_types::{
    ClientMessage,
    Timestamp,
};
use tokio::sync::{
    mpsc,
    Notify,
};
use url::Url;

use crate::value::Value;

pub mod web_socket_manager;

/// Upon a protocol failure, an explanation of the failure to pass in on
/// reconnect
#[derive(Debug)]
pub struct ReconnectRequest {
    pub reason: ReconnectProtocolReason,
    pub max_observed_timestamp: Option<Timestamp>,
}

pub type ReconnectProtocolReason = String;

pub type ServerMessage = convex_sync_types::ServerMessage<Value>;

#[derive(Debug)]
pub enum ProtocolResponse {
    ServerMessage(ServerMessage),
    Failure,
    /// The protocol handled a reconnect request. Responses after this come
    /// from the new connection.
    ReconnectStarted,
}

#[derive(Debug)]
/// The state of the Convex WebSocket connection
pub enum WebSocketState {
    /// The WebSocket is open and connected
    Connected,
    /// The WebSocket is closed and connecting/reconnecting
    Connecting,
}

/// Asks the client to stop waiting out a reconnect backoff, or, while
/// connected, to check the connection (see
/// [`crate::ConvexClient::reconnect_now`]). Shared by the client worker and the
/// protocol, which both back off after a failure.
#[derive(Debug)]
pub struct ReconnectSignal {
    /// Incremented by every request.
    requests: AtomicU64,
    notify: Notify,
    /// The mark of the connection attempt in progress, or `CONNECTED`.
    attempt: AtomicU64,
}

/// [`ReconnectSignal::attempt`] while the connection is up.
const CONNECTED: u64 = u64::MAX;

impl Default for ReconnectSignal {
    fn default() -> Self {
        Self {
            requests: AtomicU64::new(0),
            notify: Notify::new(),
            attempt: AtomicU64::new(CONNECTED),
        }
    }
}

impl ReconnectSignal {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// A connection attempt starts, with this mark: a request from now on
    /// skips the backoff after it, if it fails (the protocol calls this).
    pub fn attempt_started(&self, mark: u64) {
        self.attempt.store(mark, Ordering::SeqCst);
    }

    /// The connection is up: a request from now on is not remembered for a
    /// later failure (the protocol calls this).
    pub fn connected(&self) {
        self.attempt.store(CONNECTED, Ordering::SeqCst);
    }

    /// The mark for a backoff after a failure: the mark of the connection
    /// attempt that failed if it never connected (so a request made during
    /// it, which may have abandoned it, skips the backoff), otherwise now.
    pub fn backoff_mark(&self) -> u64 {
        match self.attempt.load(Ordering::SeqCst) {
            CONNECTED => self.mark(),
            attempt => attempt,
        }
    }

    /// Requests a reconnect now: a backoff in progress ends at once, and a
    /// connection attempt in progress is abandoned once it is old enough (then
    /// retried). An open connection is checked, and replaced if it does not
    /// answer.
    pub fn request(&self) {
        self.requests.fetch_add(1, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// A marker to pass to [`Self::sleep_since`] and [`Self::requested_since`].
    pub fn mark(&self) -> u64 {
        self.requests.load(Ordering::SeqCst)
    }

    /// Whether a reconnect was requested after `mark`.
    pub fn requested_since(&self, mark: u64) -> bool {
        self.mark() != mark
    }

    /// Resolves once a reconnect is requested after `mark`.
    pub async fn wait_since(&self, mark: u64) {
        loop {
            // Register before checking, so a request in between isn't missed.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.requested_since(mark) {
                return;
            }
            notified.await;
        }
    }

    /// Sleeps for `delay`, or until a reconnect is requested after `mark`.
    /// Returns true if a request cut the sleep short.
    pub async fn sleep_since(&self, mark: u64, delay: Duration) -> bool {
        tokio::select! {
            _ = tokio::time::sleep(delay) => self.requested_since(mark),
            _ = self.wait_since(mark) => true,
        }
    }
}

#[async_trait]
pub trait SyncProtocol: Send + Sized {
    async fn open(
        ws_url: Url,
        // Unbounded, so the protocol never waits for the client worker, which
        // can itself be waiting on the protocol.
        on_response: mpsc::UnboundedSender<ProtocolResponse>,
        on_state_change: Option<mpsc::Sender<WebSocketState>>,
        client_id: &str,
        reconnect_signal: Arc<ReconnectSignal>,
    ) -> anyhow::Result<Self>;
    /// Send `message` on the WebSocket. Returns once the message was written,
    /// or once a write was attempted and failed, since part of the message
    /// may still have reached the server. Returns an error only if the
    /// message was dropped without being written.
    async fn send(&mut self, message: ClientMessage) -> anyhow::Result<()>;
    async fn reconnect(&mut self, request: ReconnectRequest);
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::ReconnectSignal;

    #[tokio::test]
    async fn test_sleep_runs_its_course_without_a_request() {
        let signal = ReconnectSignal::new();
        let mark = signal.mark();
        assert!(!signal.sleep_since(mark, Duration::from_millis(50)).await);
    }

    #[tokio::test]
    async fn test_request_cuts_a_sleep_short() {
        let signal = ReconnectSignal::new();
        let mark = signal.mark();
        let sleeper = {
            let signal = signal.clone();
            tokio::spawn(async move {
                let start = tokio::time::Instant::now();
                let cut_short = signal.sleep_since(mark, Duration::from_secs(15)).await;
                (cut_short, start.elapsed())
            })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        signal.request();
        let (cut_short, elapsed) = sleeper.await.unwrap();
        assert!(cut_short);
        assert!(elapsed < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn test_request_before_the_sleep_starts_counts() {
        let signal = ReconnectSignal::new();
        let mark = signal.mark();
        signal.request();
        assert!(signal.sleep_since(mark, Duration::from_secs(15)).await);
    }

    #[tokio::test]
    async fn test_backoff_mark_after_an_attempt_or_a_connection() {
        let signal = ReconnectSignal::new();
        // A request during an attempt that then fails skips its backoff.
        let attempt = signal.mark();
        signal.attempt_started(attempt);
        signal.request();
        let mark = signal.backoff_mark();
        assert_eq!(mark, attempt);
        assert!(signal.sleep_since(mark, Duration::from_secs(15)).await);
        // One made while connected does not.
        signal.connected();
        signal.request();
        let mark = signal.backoff_mark();
        assert_eq!(mark, signal.mark());
        assert!(!signal.sleep_since(mark, Duration::from_millis(50)).await);
    }

    #[tokio::test]
    async fn test_request_before_the_mark_does_not_count() {
        let signal = ReconnectSignal::new();
        signal.request();
        let mark = signal.mark();
        assert!(!signal.sleep_since(mark, Duration::from_millis(50)).await);
    }
}
