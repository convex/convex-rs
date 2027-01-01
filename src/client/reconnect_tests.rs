//! Tests of [`ConvexClient::reconnect_now`] against a real WebSocket worker.
//!
//! The backoff is randomized (full jitter), so these tests don't guess how
//! long it is: they read the delay each worker announces ("Backing off for
//! …") from its log line, through a `tracing` layer installed for the test's
//! thread (`#[tokio::test]` runs every task on that thread).
use std::{
    sync::{
        Arc,
        Mutex,
    },
    time::Duration,
};

use tokio::{
    net::TcpListener,
    time::Instant,
};
use tokio_tungstenite::accept_async;
use tracing_subscriber::{
    layer::{
        Context,
        SubscriberExt,
    },
    Layer,
};

use crate::{
    ConvexClient,
    ConvexClientBuilder,
    WebSocketState,
};

/// Log messages of the convex crate, with the time they were logged.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<(Instant, String)>>>);

struct MessageVisitor(String);

impl tracing::field::Visit for MessageVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

impl<S: tracing::Subscriber> Layer<S> for Captured {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        if !event.metadata().target().starts_with("convex") {
            return;
        }
        let mut visitor = MessageVisitor(String::new());
        event.record(&mut visitor);
        self.0.lock().unwrap().push((Instant::now(), visitor.0));
    }
}

impl Captured {
    fn install(&self) -> tracing::subscriber::DefaultGuard {
        let subscriber = tracing_subscriber::registry().with(self.clone());
        tracing::subscriber::set_default(subscriber)
    }

    fn messages(&self) -> Vec<(Instant, String)> {
        self.0.lock().unwrap().clone()
    }

    /// The client worker's backoffs: when each started, and how long it is.
    fn client_backoffs(&self) -> Vec<(Instant, Duration)> {
        self.backoffs("Convex Client Worker failed")
    }

    /// The WebSocket worker's backoffs, as above.
    fn protocol_backoffs(&self) -> Vec<(Instant, Duration)> {
        self.backoffs("Convex WebSocketWorker failed")
    }

    fn backoffs(&self, prefix: &str) -> Vec<(Instant, Duration)> {
        self.messages()
            .into_iter()
            .filter(|(_, m)| m.starts_with(prefix))
            .filter_map(|(t, m)| Some((t, backoff_in(&m)?)))
            .collect()
    }
}

/// Reads the delay out of "... Backing off for 1.234s and retrying." (a
/// `Duration`'s `Debug` format).
fn backoff_in(message: &str) -> Option<Duration> {
    let rest = message.split("Backing off for ").nth(1)?;
    let text = rest.split(" and retrying").next()?;
    let (number, unit) = text.split_at(text.find(char::is_alphabetic)?);
    let value: f64 = number.parse().ok()?;
    let seconds = match unit {
        "s" => value,
        "ms" => value / 1e3,
        "µs" => value / 1e6,
        "ns" => value / 1e9,
        _ => return None,
    };
    Some(Duration::from_secs_f64(seconds))
}

/// A port nothing listens on yet.
async fn free_port() -> anyhow::Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    Ok(listener.local_addr()?.port())
}

/// Waits until the client worker announces a backoff of at least `at_least`
/// (connections to `port` are refused meanwhile, so the backoff grows).
async fn long_backoff(log: &Captured, at_least: Duration) -> anyhow::Result<(Instant, Duration)> {
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut seen = 0;
    loop {
        let backoffs = log.client_backoffs();
        for &(start, delay) in &backoffs[seen..] {
            if delay >= at_least {
                return Ok((start, delay));
            }
        }
        seen = backoffs.len();
        anyhow::ensure!(
            Instant::now() < deadline,
            "no backoff of {at_least:?} within 120 s"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn test_reconnect_now_skips_the_backoff() -> anyhow::Result<()> {
    let log = Captured::default();
    let _guard = log.install();
    let port = free_port().await?;
    let client = ConvexClient::new(&format!("http://127.0.0.1:{port}")).await?;
    let (start, delay) = long_backoff(&log, Duration::from_secs(3)).await?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await?;
    client.reconnect_now();
    let (stream, _) = tokio::time::timeout(Duration::from_secs(40), listener.accept()).await??;
    let connected = Instant::now();
    accept_async(stream).await?;
    assert!(
        connected < start + delay,
        "connected {:?} into a backoff of {delay:?}",
        connected - start
    );
    assert!(
        connected - start < Duration::from_secs(2),
        "connected {:?} after the backoff started",
        connected - start
    );
    drop(client);
    Ok(())
}

#[tokio::test]
async fn test_without_reconnect_now_the_backoff_is_waited_out() -> anyhow::Result<()> {
    // The control for the test above: the same situation without
    // `reconnect_now` connects only once the announced backoff is over.
    let log = Captured::default();
    let _guard = log.install();
    let port = free_port().await?;
    let client = ConvexClient::new(&format!("http://127.0.0.1:{port}")).await?;
    let (start, delay) = long_backoff(&log, Duration::from_secs(3)).await?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await?;
    let (stream, _) = tokio::time::timeout(Duration::from_secs(40), listener.accept()).await??;
    let connected = Instant::now();
    accept_async(stream).await?;
    assert!(
        connected >= start + delay,
        "connected {:?} into a backoff of {delay:?}",
        connected - start
    );
    drop(client);
    Ok(())
}

/// How long a connection has to answer the check (see
/// `WebSocketWorker::LIVENESS_DEADLINE`).
const LIVENESS_DEADLINE: Duration = Duration::from_secs(4);

type ServerSide = tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>;

/// Accepts the client's first connection. The server side is returned
/// unread, so until the caller reads it, it answers nothing (a silent,
/// half-open connection).
async fn first_connection() -> anyhow::Result<(ConvexClient, TcpListener, ServerSide)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let client = ConvexClient::new(&format!("http://127.0.0.1:{port}")).await?;
    let (stream, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept()).await??;
    let ws = accept_async(stream).await?;
    Ok((client, listener, ws))
}

#[tokio::test]
async fn test_reconnect_now_replaces_a_silent_connection() -> anyhow::Result<()> {
    // After a device sleeps, the socket can be dead while it looks open: here
    // the server never answers and never closes.
    let log = Captured::default();
    let _guard = log.install();
    let (client, listener, _silent) = first_connection().await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let asked = Instant::now();
    client.reconnect_now();
    let (stream, _) = tokio::time::timeout(Duration::from_secs(40), listener.accept()).await??;
    let reconnected = Instant::now() - asked;
    accept_async(stream).await?;
    assert!(
        reconnected >= LIVENESS_DEADLINE,
        "replaced after {reconnected:?}, before the deadline"
    );
    assert!(
        reconnected < LIVENESS_DEADLINE + Duration::from_secs(1),
        "replaced {reconnected:?} after the request"
    );
    let messages: Vec<String> = log.messages().into_iter().map(|(_, m)| m).collect();
    assert!(
        messages
            .iter()
            .any(|m| m.contains("NoAnswerToLivenessCheck")),
        "{messages:?}"
    );
    drop(client);
    Ok(())
}

#[tokio::test]
async fn test_without_reconnect_now_a_silent_connection_is_kept() -> anyhow::Result<()> {
    // The control for the test above: without the request, the client keeps
    // the silent connection well past the deadline (until its 30 s
    // inactivity limit).
    let log = Captured::default();
    let _guard = log.install();
    let (client, listener, _silent) = first_connection().await?;
    let next = tokio::time::timeout(
        LIVENESS_DEADLINE + Duration::from_secs(3),
        listener.accept(),
    )
    .await;
    assert!(next.is_err(), "reconnected without a request");
    drop(client);
    Ok(())
}

#[tokio::test]
async fn test_reconnect_now_keeps_a_live_connection() -> anyhow::Result<()> {
    // A connection that answers the ping is kept, and the request has no
    // effect on a later reconnect: that one backs off as usual.
    let log = Captured::default();
    let _guard = log.install();
    let (client, listener, mut ws) = first_connection().await?;
    // The server reads (and so answers pings) until told to go away.
    let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stopped => return,
                frame = futures::StreamExt::next(&mut ws) => {
                    if frame.is_none() {
                        return;
                    }
                },
            }
        }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    client.reconnect_now();
    let next = tokio::time::timeout(
        LIVENESS_DEADLINE + Duration::from_secs(2),
        listener.accept(),
    )
    .await;
    assert!(next.is_err(), "a live connection was replaced");
    let messages: Vec<String> = log.messages().into_iter().map(|(_, m)| m).collect();
    assert!(
        messages.iter().any(|m| m == "The connection is alive"),
        "{messages:?}"
    );
    // The server goes away.
    let _ = stop.send(());
    server.await?;
    let (stream, _) = tokio::time::timeout(Duration::from_secs(40), listener.accept()).await??;
    accept_async(stream).await?;
    let skipped: Vec<String> = log
        .messages()
        .into_iter()
        .map(|(_, m)| m)
        .filter(|m| m.contains("skipping the rest of the backoff"))
        .collect();
    assert!(skipped.is_empty(), "a backoff was skipped: {skipped:?}");
    assert!(
        !log.client_backoffs().is_empty(),
        "the connection was not lost: {:?}",
        log.messages()
    );
    drop(client);
    Ok(())
}

/// How long a connection attempt runs before a request abandons it (see
/// `WebSocketWorker::YOUNG_ATTEMPT`).
const YOUNG_ATTEMPT: Duration = Duration::from_secs(2);

/// Connection attempts: when each was accepted, relative to `since`.
fn accepted_since(accepted: &Mutex<Vec<Instant>>, since: Instant) -> Vec<Duration> {
    accepted
        .lock()
        .unwrap()
        .iter()
        .map(|t| t.saturating_duration_since(since))
        .collect()
}

/// A server on `listener` that accepts TCP and waits `handshake` before
/// answering the WebSocket upgrade (`None`: never answers). Records each
/// accept, and each completed upgrade.
fn slow_server(
    listener: TcpListener,
    handshake: Option<Duration>,
) -> (
    Arc<Mutex<Vec<Instant>>>,
    Arc<Mutex<Vec<Instant>>>,
    tokio::task::JoinHandle<()>,
) {
    let accepted = Arc::new(Mutex::new(Vec::new()));
    let upgraded = Arc::new(Mutex::new(Vec::new()));
    let (acc, upg) = (accepted.clone(), upgraded.clone());
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            acc.lock().unwrap().push(Instant::now());
            let upg = upg.clone();
            tokio::spawn(async move {
                let Some(handshake) = handshake else {
                    // Hold the connection, never answer.
                    tokio::time::sleep(Duration::from_secs(120)).await;
                    drop(stream);
                    return;
                };
                tokio::time::sleep(handshake).await;
                if let Ok(mut ws) = accept_async(stream).await {
                    upg.lock().unwrap().push(Instant::now());
                    while let Some(Ok(_)) = futures::StreamExt::next(&mut ws).await {}
                }
            });
        }
    });
    (accepted, upgraded, server)
}

async fn until(what: &str, timeout: Duration, f: impl Fn() -> bool) -> anyhow::Result<()> {
    let deadline = Instant::now() + timeout;
    while !f() {
        anyhow::ensure!(Instant::now() < deadline, "no {what} within {timeout:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

#[tokio::test]
async fn test_reconnect_now_replaces_a_hanging_attempt_without_a_backoff() -> anyhow::Result<()> {
    // Both workers' backoffs have grown. Then an attempt hangs (the server
    // accepts TCP and never answers the upgrade, as on a network that has
    // gone away). A request abandons it, and the next attempt follows at once:
    // neither worker backs off for the failure the request caused.
    let log = Captured::default();
    let _guard = log.install();
    let port = free_port().await?;
    let client = ConvexClient::new(&format!("http://127.0.0.1:{port}")).await?;
    long_backoff(&log, Duration::from_secs(3)).await?;
    let (accepted, _, server) = slow_server(TcpListener::bind(("127.0.0.1", port)).await?, None);
    // The attempt that starts once the backoffs run out.
    until("attempt", Duration::from_secs(40), || {
        accepted.lock().unwrap().len() == 1
    })
    .await?;
    tokio::time::sleep(YOUNG_ATTEMPT + Duration::from_millis(500)).await;
    let asked = Instant::now();
    client.reconnect_now();
    until("second attempt", Duration::from_secs(40), || {
        accepted.lock().unwrap().len() == 2
    })
    .await?;
    let next = accepted_since(&accepted, asked)[1];
    assert!(
        next < Duration::from_secs(1),
        "next attempt {next:?} after the request"
    );
    server.abort();
    drop(client);
    Ok(())
}

#[tokio::test]
async fn test_a_young_attempt_is_abandoned_once_it_is_old_enough() -> anyhow::Result<()> {
    // The same, with the request 500 ms into the hanging attempt: it is
    // abandoned when it is `YOUNG_ATTEMPT` old, and retried at once.
    let log = Captured::default();
    let _guard = log.install();
    let port = free_port().await?;
    let client = ConvexClient::new(&format!("http://127.0.0.1:{port}")).await?;
    long_backoff(&log, Duration::from_secs(3)).await?;
    let (accepted, _, server) = slow_server(TcpListener::bind(("127.0.0.1", port)).await?, None);
    until("attempt", Duration::from_secs(40), || {
        accepted.lock().unwrap().len() == 1
    })
    .await?;
    let first = accepted.lock().unwrap()[0];
    tokio::time::sleep_until(first + Duration::from_millis(500)).await;
    client.reconnect_now();
    until("second attempt", Duration::from_secs(40), || {
        accepted.lock().unwrap().len() == 2
    })
    .await?;
    let next = accepted_since(&accepted, first)[1];
    assert!(
        next >= YOUNG_ATTEMPT - Duration::from_millis(100),
        "abandoned {next:?} into the attempt"
    );
    assert!(
        next < YOUNG_ATTEMPT + Duration::from_secs(1),
        "next attempt {next:?} after the first started"
    );
    server.abort();
    drop(client);
    Ok(())
}

#[tokio::test]
async fn test_two_requests_during_a_slow_handshake_keep_the_attempt() -> anyhow::Result<()> {
    // The app resumes (first request) and its network-change callback fires
    // 300 ms later (second request), while the attempt the first started is
    // in a slow (1.0 s) handshake: the attempt is kept and connects in about
    // the handshake time.
    let log = Captured::default();
    let _guard = log.install();
    let port = free_port().await?;
    let client = ConvexClient::new(&format!("http://127.0.0.1:{port}")).await?;
    long_backoff(&log, Duration::from_secs(3)).await?;
    let handshake = Duration::from_millis(1000);
    let (accepted, upgraded, server) = slow_server(
        TcpListener::bind(("127.0.0.1", port)).await?,
        Some(handshake),
    );
    let asked = Instant::now();
    client.reconnect_now();
    tokio::time::sleep(Duration::from_millis(300)).await;
    client.reconnect_now();
    until("connection", Duration::from_secs(40), || {
        !upgraded.lock().unwrap().is_empty()
    })
    .await?;
    let connected = accepted_since(&upgraded, asked)[0];
    assert!(
        connected < handshake + Duration::from_millis(1500),
        "connected {connected:?} after the first request"
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    let attempts = accepted_since(&accepted, asked);
    assert_eq!(attempts.len(), 1, "attempts at {attempts:?}");
    let messages = log.messages();
    assert!(
        !messages
            .iter()
            .any(|(_, m)| m.contains("checking the connection")),
        "a request during the attempt started a check: {messages:?}"
    );
    server.abort();
    drop(client);
    Ok(())
}

#[tokio::test]
async fn test_requests_in_a_loop_let_a_slow_attempt_finish() -> anyhow::Result<()> {
    // A link where a connection takes 2.5 s, and a request every 2.2 s (a
    // caller in a loop, or a page of network events): an attempt abandoned
    // without a connection doubles the age the next one must reach before a
    // request abandons it, so one runs to completion.
    let log = Captured::default();
    let _guard = log.install();
    let port = free_port().await?;
    let (states, mut state_changes) = tokio::sync::mpsc::channel(64);
    let client = ConvexClientBuilder::new(&format!("http://127.0.0.1:{port}"))
        .with_on_state_change(states)
        .build()
        .await?;
    long_backoff(&log, Duration::from_secs(3)).await?;
    let handshake = Duration::from_millis(2500);
    let (accepted, _, server) = slow_server(
        TcpListener::bind(("127.0.0.1", port)).await?,
        Some(handshake),
    );
    let asked = Instant::now();
    let requests = {
        let client = client.clone();
        tokio::spawn(async move {
            loop {
                client.reconnect_now();
                tokio::time::sleep(Duration::from_millis(2200)).await;
            }
        })
    };
    // The client's own word that it connected (the server cannot tell an
    // upgrade the client has abandoned from one it uses).
    let connected = tokio::time::timeout(Duration::from_secs(20), async {
        while let Some(state) = state_changes.recv().await {
            if matches!(state, WebSocketState::Connected) {
                return Some(Instant::now());
            }
        }
        None
    })
    .await;
    requests.abort();
    let attempts = accepted_since(&accepted, asked);
    let Ok(Some(connected)) = connected else {
        anyhow::bail!("not connected within 20 s; attempts at {attempts:?}");
    };
    let at = connected - asked;
    assert!(
        at < Duration::from_secs(8),
        "connected {at:?} after the first request; attempts at {attempts:?}"
    );
    server.abort();
    drop(client);
    Ok(())
}

#[tokio::test]
async fn test_reconnect_now_resets_both_backoffs() -> anyhow::Result<()> {
    // After a request has cut a grown backoff short, both workers start
    // over: with the server still refusing, the k-th backoff after the
    // request is at most 100 ms * 2^k in each worker (full jitter, so this
    // holds every time). Had either kept its count of failures, its next
    // backoffs would be drawn from 3.2 s or more.
    let log = Captured::default();
    let _guard = log.install();
    let port = free_port().await?;
    let client = ConvexClient::new(&format!("http://127.0.0.1:{port}")).await?;
    long_backoff(&log, Duration::from_secs(3)).await?;
    let asked = Instant::now();
    client.reconnect_now();
    let after = |backoffs: Vec<(Instant, Duration)>| -> Vec<Duration> {
        backoffs
            .into_iter()
            .filter(|&(t, _)| t >= asked)
            .map(|(_, d)| d)
            .collect()
    };
    until(
        "three backoffs in each worker",
        Duration::from_secs(20),
        || after(log.client_backoffs()).len() >= 3 && after(log.protocol_backoffs()).len() >= 3,
    )
    .await?;
    for (worker, backoffs) in [
        ("client", after(log.client_backoffs())),
        ("protocol", after(log.protocol_backoffs())),
    ] {
        for (k, delay) in backoffs.iter().take(3).enumerate() {
            let cap = Duration::from_millis(100) * 2u32.pow(k as u32);
            assert!(
                *delay <= cap,
                "{worker} worker: backoff {k} after the request was {delay:?} (at most {cap:?} \
                 after a reset): {backoffs:?}"
            );
        }
    }
    drop(client);
    Ok(())
}

#[tokio::test]
async fn test_abandoned_count_resets_after_connecting() -> anyhow::Result<()> {
    // Abandoning attempts in a row doubles the age threshold (2 s -> 4 s ->
    // 8 s), and connecting resets `abandoned_in_a_row` back to 0 so a later
    // hanging attempt is abandoned at 2 s again rather than 8 s.
    let log = Captured::default();
    let _guard = log.install();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let accepted = Arc::new(Mutex::new(Vec::<Instant>::new()));
    // 0 = hang, 1 = accept then drop on signal
    let mode = Arc::new(Mutex::new(0u8));
    let (drop_tx, drop_rx) = tokio::sync::oneshot::channel::<()>();
    let drop_rx = Arc::new(tokio::sync::Mutex::new(Some(drop_rx)));
    let (acc, m, drx) = (accepted.clone(), mode.clone(), drop_rx.clone());
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let current_mode = *m.lock().unwrap();
            acc.lock().unwrap().push(Instant::now());
            if current_mode == 0 {
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(120)).await;
                    drop(stream);
                });
            } else {
                let drx = drx.clone();
                tokio::spawn(async move {
                    if let Ok(ws) = accept_async(stream).await {
                        if let Some(rx) = drx.lock().await.take() {
                            let _ = rx.await;
                        }
                        drop(ws);
                    }
                });
            }
        }
    });

    let (states, mut state_changes) = tokio::sync::mpsc::channel(64);
    let client = ConvexClientBuilder::new(&format!("http://127.0.0.1:{port}"))
        .with_on_state_change(states)
        .build()
        .await?;

    // Attempt 1 hangs -> abandon after 2 s (abandoned_in_a_row becomes 1).
    until("attempt 1", Duration::from_secs(10), || {
        !accepted.lock().unwrap().is_empty()
    })
    .await?;
    client.reconnect_now();
    until("attempt 2", Duration::from_secs(10), || {
        accepted.lock().unwrap().len() >= 2
    })
    .await?;

    // Attempt 2 hangs -> abandon after 4 s (abandoned_in_a_row becomes 2).
    // Switch mode to 1 BEFORE attempt 3 starts so attempt 3 connects.
    *mode.lock().unwrap() = 1;
    client.reconnect_now();
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(state) = state_changes.recv().await {
            if matches!(state, WebSocketState::Connected) {
                return;
            }
        }
    })
    .await?;

    // Now switch back to hanging and drop the live connection.
    *mode.lock().unwrap() = 0;
    let before = accepted.lock().unwrap().len();
    let _ = drop_tx.send(());
    until(
        "post-connect hanging attempt",
        Duration::from_secs(10),
        || accepted.lock().unwrap().len() > before,
    )
    .await?;
    let hung_start = *accepted.lock().unwrap().last().unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    client.reconnect_now();
    until("replacement after reset", Duration::from_secs(15), || {
        accepted.lock().unwrap().len() > before + 1
    })
    .await?;
    let elapsed = accepted.lock().unwrap()[before + 1].saturating_duration_since(hung_start);
    assert!(
        elapsed < YOUNG_ATTEMPT + Duration::from_secs(2),
        "expected abandon at YOUNG_ATTEMPT (~2 s) after reset, got {elapsed:?} (without reset it \
         would wait 8 s)"
    );
    server.abort();
    drop(client);
    Ok(())
}

#[test]
fn test_backoff_in() {
    let m = "Convex Client Worker failed: X. Backing off for 1.5s and retrying.";
    assert_eq!(backoff_in(m), Some(Duration::from_millis(1500)));
    let m = "Convex WebSocketWorker failed: X. Backing off for 74.60044ms and retrying.";
    assert_eq!(backoff_in(m), Some(Duration::from_secs_f64(0.07460044)));
    let m = "Convex WebSocketWorker failed: X. Backing off for 250µs and retrying.";
    assert_eq!(backoff_in(m), Some(Duration::from_micros(250)));
    assert_eq!(backoff_in("nothing"), None);
}
