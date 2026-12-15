//! Tests of [`ConvexClient`] against a WebSocket server in the same process,
//! so they exercise the real WebSocket worker along with the client worker.
use std::{
    sync::{
        atomic::{
            AtomicUsize,
            Ordering,
        },
        Arc,
    },
    time::Duration,
};

use anyhow::Context;
use convex_sync_types::{
    AuthenticationToken,
    ClientMessage,
    LogLinesMessage,
    QueryId,
    QuerySetModification,
    QuerySetVersion,
    StateModification,
    StateVersion,
    Timestamp,
};
use futures::{
    SinkExt,
    StreamExt,
};
use maplit::btreemap;
use serde_json::Value as JsonValue;
use tokio::{
    net::{
        TcpListener,
        TcpStream,
    },
    sync::Notify,
};
use tokio_tungstenite::{
    accept_async,
    tungstenite::Message,
    WebSocketStream,
};

use crate::{
    sync::ServerMessage,
    ConvexClient,
    FunctionResult,
    Value,
};

const TIMEOUT: Duration = Duration::from_secs(5);

struct FakeServer {
    listener: TcpListener,
}

impl FakeServer {
    async fn start() -> anyhow::Result<Self> {
        Ok(Self {
            listener: TcpListener::bind("127.0.0.1:0").await?,
        })
    }

    fn url(&self) -> anyhow::Result<String> {
        Ok(format!("http://{}", self.listener.local_addr()?))
    }

    /// Waits for the client's next connection.
    async fn accept(&self) -> anyhow::Result<FakeConnection> {
        let (stream, _) = tokio::time::timeout(TIMEOUT, self.listener.accept())
            .await
            .context("the client didn't connect")??;
        Ok(FakeConnection {
            ws: accept_async(stream).await?,
        })
    }

    /// Whether the client connects again within `duration`.
    async fn connects_within(&self, duration: Duration) -> bool {
        tokio::time::timeout(duration, self.listener.accept())
            .await
            .is_ok()
    }
}

struct FakeConnection {
    ws: WebSocketStream<TcpStream>,
}

impl FakeConnection {
    async fn receive(&mut self) -> anyhow::Result<ClientMessage> {
        loop {
            let message = tokio::time::timeout(TIMEOUT, self.ws.next())
                .await
                .context("the client didn't send a message")?
                .context("the client disconnected")??;
            if let Message::Text(text) = message {
                return serde_json::from_str::<JsonValue>(&text)?.try_into();
            }
        }
    }

    /// Waits for the client to modify its query set, and returns the new
    /// version and the queries it added.
    async fn receive_query_set(&mut self) -> anyhow::Result<(QuerySetVersion, Vec<QueryId>)> {
        loop {
            if let ClientMessage::ModifyQuerySet {
                new_version,
                modifications,
                ..
            } = self.receive().await?
            {
                let added = modifications
                    .into_iter()
                    .filter_map(|modification| match modification {
                        QuerySetModification::Add(query) => Some(query.query_id),
                        QuerySetModification::Remove { .. } => None,
                    })
                    .collect();
                return Ok((new_version, added));
            }
        }
    }

    async fn receive_authenticate(&mut self) -> anyhow::Result<AuthenticationToken> {
        loop {
            if let ClientMessage::Authenticate { token, .. } = self.receive().await? {
                return Ok(token);
            }
        }
    }

    async fn receive_mutation(&mut self) -> anyhow::Result<()> {
        while !matches!(self.receive().await?, ClientMessage::Mutation { .. }) {}
        Ok(())
    }

    async fn send(&mut self, message: ServerMessage) -> anyhow::Result<()> {
        self.ws
            .send(Message::Text(JsonValue::from(message).to_string().into()))
            .await?;
        Ok(())
    }
}

/// A transition from `start` that sets `query_id` to `value`.
fn transition(
    start: StateVersion,
    query_set: QuerySetVersion,
    ts: Timestamp,
    query_id: QueryId,
    value: Value,
) -> (ServerMessage, StateVersion) {
    let end = StateVersion {
        query_set,
        identity: start.identity,
        ts,
    };
    let message = ServerMessage::Transition {
        start_version: start,
        end_version: end,
        modifications: vec![StateModification::QueryUpdated {
            query_id,
            value,
            journal: None,
            log_lines: LogLinesMessage(vec![]),
        }],
        client_clock_skew: None,
        server_ts: None,
    };
    (message, end)
}

fn auth_error() -> ServerMessage {
    ServerMessage::AuthError {
        error_message: "token expired".into(),
        base_version: None,
        auth_update_attempted: None,
    }
}

fn ts(n: u64) -> anyhow::Result<Timestamp> {
    Timestamp::try_from(n)
}

#[tokio::test]
async fn test_auth_callback_waiting_on_the_connection_doesnt_deadlock() -> anyhow::Result<()> {
    let server = FakeServer::start().await?;
    let mut client = ConvexClient::new(&server.url()?).await?;
    // On reconnect, the callback waits until the client has connected again,
    // like a callback waiting for the network to come back.
    let reconnected = Arc::new(Notify::new());
    let callback_reconnected = reconnected.clone();
    client
        .set_auth_callback(Some(Box::new(move |force_refresh| {
            let reconnected = callback_reconnected.clone();
            Box::pin(async move {
                if force_refresh {
                    reconnected.notified().await;
                }
                Ok(AuthenticationToken::User("token".into()))
            })
        })))
        .await;
    let mut connection = server.accept().await?;
    connection.receive_authenticate().await?;

    // The token expires, and more server messages arrive while the client
    // worker backs off before reconnecting.
    connection.send(auth_error()).await?;
    for _ in 0..3 {
        connection.send(ServerMessage::Ping).await?;
    }

    // The WebSocket worker still handles the reconnect.
    let mut connection = server.accept().await?;
    reconnected.notify_one();
    assert_eq!(
        connection.receive_authenticate().await?,
        AuthenticationToken::User("token".into())
    );
    Ok(())
}

#[tokio::test]
async fn test_messages_from_the_previous_connection_are_ignored() -> anyhow::Result<()> {
    let server = FakeServer::start().await?;
    let mut client = ConvexClient::new(&server.url()?).await?;
    let mut connection = server.accept().await?;
    let mut subscription =
        tokio::time::timeout(TIMEOUT, client.subscribe("counter:get", btreemap! {})).await??;
    let (query_set, queries) = connection.receive_query_set().await?;
    let (message, version) = transition(
        StateVersion::initial(),
        query_set,
        ts(1)?,
        queries[0],
        1.into(),
    );
    connection.send(message).await?;
    assert_eq!(
        subscription.next().await,
        Some(FunctionResult::Value(1.into()))
    );

    // An auth error makes the client reconnect, but the server sends another
    // transition on the old connection first.
    connection.send(auth_error()).await?;
    let (stale, _) = transition(version, query_set, ts(2)?, queries[0], 2.into());
    connection.send(stale).await?;

    let mut connection = server.accept().await?;
    let (query_set, queries) = connection.receive_query_set().await?;
    let (message, _) = transition(
        StateVersion::initial(),
        query_set,
        ts(3)?,
        queries[0],
        3.into(),
    );
    connection.send(message).await?;
    assert_eq!(
        tokio::time::timeout(TIMEOUT, subscription.next()).await?,
        Some(FunctionResult::Value(3.into()))
    );
    // The stale transition didn't make the client reconnect again.
    assert!(!server.connects_within(Duration::from_secs(1)).await);
    Ok(())
}

#[tokio::test]
async fn test_requests_made_while_reconnecting_are_sent_once() -> anyhow::Result<()> {
    let server = FakeServer::start().await?;
    let mut client = ConvexClient::new(&server.url()?).await?;
    // The client worker is reconnecting until the callback's refresh is
    // released.
    let (refreshing, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    client
        .set_auth_callback(Some(blocking_auth_callback(
            "token",
            refreshing.clone(),
            release.clone(),
        )))
        .await;
    let mut connection = server.accept().await?;
    connection.receive_authenticate().await?;

    // The token expires, and requests arrive while the client refreshes it.
    connection.send(auth_error()).await?;
    tokio::time::timeout(TIMEOUT, refreshing.notified()).await?;
    let mut mutation_client = client.clone();
    // `BaseConvexClient::mutation_with_optimistic_update` runs the update when
    // the worker takes the mutation, so `accepted` proves the worker took it
    // during the refresh and not after the reconnect.
    let accepted = Arc::new(Notify::new());
    let mutation_accepted = accepted.clone();
    let mutation = tokio::spawn(async move {
        mutation_client
            .mutation_with_optimistic_update("messages:send", btreemap! {}, move |_| {
                mutation_accepted.notify_one();
                Ok(())
            })
            .await
    });
    let mut subscribe_client = client.clone();
    let _subscription = tokio::time::timeout(
        TIMEOUT,
        subscribe_client.subscribe("messages:list", btreemap! {}),
    )
    .await
    .context("subscribe waited for the token refresh")??;
    tokio::time::timeout(TIMEOUT, accepted.notified())
        .await
        .context("the mutation waited for the token refresh")?;
    release.notify_one();

    // After reconnecting, the client sends each request once.
    let mut connection = server.accept().await?;
    let mut mutations = 0;
    let mut adds = 0;
    while let Ok(message) =
        tokio::time::timeout(Duration::from_millis(500), connection.receive()).await
    {
        match message? {
            ClientMessage::Mutation { .. } => mutations += 1,
            ClientMessage::ModifyQuerySet { modifications, .. } => {
                adds += modifications
                    .iter()
                    .filter(|modification| matches!(modification, QuerySetModification::Add(_)))
                    .count();
            },
            _ => {},
        }
    }
    assert_eq!(mutations, 1);
    assert_eq!(adds, 1);
    mutation.abort();
    Ok(())
}

/// An auth callback whose forced refresh signals `refreshing` and waits for
/// `release`, like a token refresh on a slow network.
fn blocking_auth_callback(
    token: &str,
    refreshing: Arc<Notify>,
    release: Arc<Notify>,
) -> crate::client::AuthTokenFetcher {
    let token = AuthenticationToken::User(token.into());
    Box::new(move |force_refresh| {
        let (token, refreshing, release) = (token.clone(), refreshing.clone(), release.clone());
        Box::pin(async move {
            if force_refresh {
                refreshing.notify_one();
                release.notified().await;
            }
            Ok(token)
        })
    })
}

#[tokio::test]
async fn test_requests_are_answered_when_auth_changes_during_a_reconnect() -> anyhow::Result<()> {
    let server = FakeServer::start().await?;
    let mut client = ConvexClient::new(&server.url()?).await?;
    let (refreshing, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    client
        .set_auth_callback(Some(blocking_auth_callback(
            "alice",
            refreshing.clone(),
            release.clone(),
        )))
        .await;
    let mut connection = server.accept().await?;
    connection.receive_authenticate().await?;

    // The token expires, and the app signs in as someone else while the
    // client refreshes it. The new callback returns no token when it's first
    // called, so it's asked to refresh, and its refresh blocks too.
    connection.send(auth_error()).await?;
    tokio::time::timeout(TIMEOUT, refreshing.notified()).await?;
    let (bob_refreshing, bob_release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let refresh_bob = blocking_auth_callback("bob", bob_refreshing.clone(), bob_release.clone());
    client
        .set_auth_callback(Some(Box::new(move |force_refresh| {
            if force_refresh {
                refresh_bob(true)
            } else {
                Box::pin(async { anyhow::bail!("offline") })
            }
        })))
        .await;
    // The worker answers requests in order, so once this subscription is
    // answered, it has the new callback.
    let _messages =
        tokio::time::timeout(TIMEOUT, client.subscribe("messages:list", btreemap! {})).await??;
    release.notify_one();
    tokio::time::timeout(TIMEOUT, bob_refreshing.notified())
        .await
        .context("the client didn't refresh with the new callback")?;

    // Requests are still answered while the new callback refreshes.
    let _users = tokio::time::timeout(TIMEOUT, client.subscribe("users:list", btreemap! {}))
        .await
        .context("subscribe waited for the token fetch")??;
    bob_release.notify_one();
    let mut connection = server.accept().await?;
    assert_eq!(
        connection.receive_authenticate().await?,
        AuthenticationToken::User("bob".into())
    );
    Ok(())
}

#[tokio::test]
async fn test_reconnect_stops_waiting_for_a_replaced_callbacks_refresh() -> anyhow::Result<()> {
    let server = FakeServer::start().await?;
    let mut client = ConvexClient::new(&server.url()?).await?;
    // Alice's refresh is never released, like a token endpoint that hangs.
    let (refreshing, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    client
        .set_auth_callback(Some(blocking_auth_callback(
            "alice",
            refreshing.clone(),
            release,
        )))
        .await;
    let mut connection = server.accept().await?;
    connection.receive_authenticate().await?;

    // The token expires, and the app signs in as bob while the client is
    // refreshing alice's.
    connection.send(auth_error()).await?;
    tokio::time::timeout(TIMEOUT, refreshing.notified()).await?;
    client.set_auth(Some("bob".into())).await;

    let mut connection = server.accept().await?;
    assert_eq!(
        connection.receive_authenticate().await?,
        AuthenticationToken::User("bob".into())
    );
    Ok(())
}

/// An auth callback that sets itself again during each forced refresh, 50ms
/// before it returns the token. The mobile SDKs do this when an app's
/// `AuthProvider.loginFromCache` passes the fresh token to `onIdToken`: they
/// call `set_auth_callback` with the same provider for each `onIdToken`.
/// `refreshes` counts the forced refreshes.
fn auth_callback_that_sets_itself(
    client: ConvexClient,
    refreshes: Arc<AtomicUsize>,
) -> crate::client::AuthTokenFetcher {
    Box::new(move |force_refresh| {
        let (mut client, refreshes) = (client.clone(), refreshes.clone());
        Box::pin(async move {
            if force_refresh {
                refreshes.fetch_add(1, Ordering::SeqCst);
                let callback = auth_callback_that_sets_itself(client.clone(), refreshes.clone());
                tokio::spawn(async move { client.set_auth_callback(Some(callback)).await });
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let claims = serde_json::json!({
                "iss": "https://auth.example.com",
                "sub": "alice",
                "iat": refreshes.load(Ordering::SeqCst),
            });
            let payload = base64::encode_config(claims.to_string(), base64::URL_SAFE_NO_PAD);
            Ok(AuthenticationToken::User(format!(
                "header.{payload}.signature"
            )))
        })
    })
}

/// An auth callback that returns no token unless asked to refresh, and sets
/// itself again during each refresh, 50ms before it would return a token.
/// `refreshes` counts the refreshes.
fn auth_callback_with_no_token_that_sets_itself(
    client: ConvexClient,
    refreshes: Arc<AtomicUsize>,
) -> crate::client::AuthTokenFetcher {
    Box::new(move |force_refresh| {
        let (mut client, refreshes) = (client.clone(), refreshes.clone());
        Box::pin(async move {
            if !force_refresh {
                return Ok(AuthenticationToken::None);
            }
            refreshes.fetch_add(1, Ordering::SeqCst);
            let callback =
                auth_callback_with_no_token_that_sets_itself(client.clone(), refreshes.clone());
            tokio::spawn(async move { client.set_auth_callback(Some(callback)).await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok(AuthenticationToken::User("alice".into()))
        })
    })
}

#[tokio::test]
async fn test_reconnect_backs_off_when_each_refresh_sets_a_callback_with_no_token(
) -> anyhow::Result<()> {
    let server = FakeServer::start().await?;
    let mut client = ConvexClient::new(&server.url()?).await?;
    let refreshes = Arc::new(AtomicUsize::new(0));
    let callback = auth_callback_with_no_token_that_sets_itself(client.clone(), refreshes.clone());
    client.set_auth_callback(Some(callback)).await;
    let connection = server.accept().await?;

    drop(connection);
    tokio::time::sleep(Duration::from_secs(1)).await;
    // `Backoff` waits a random part of a limit that starts at 100ms and
    // doubles with each refresh, so there are about 5 refreshes in a second.
    // Without that wait there were thousands.
    let refreshes = refreshes.load(Ordering::SeqCst);
    assert!((1..30).contains(&refreshes), "{refreshes} refreshes");
    Ok(())
}

#[tokio::test]
async fn test_reconnect_finishes_when_the_callback_sets_itself_again() -> anyhow::Result<()> {
    let server = FakeServer::start().await?;
    let mut client = ConvexClient::new(&server.url()?).await?;
    let refreshes = Arc::new(AtomicUsize::new(0));
    let callback = auth_callback_that_sets_itself(client.clone(), refreshes.clone());
    client.set_auth_callback(Some(callback)).await;
    let mut connection = server.accept().await?;
    connection.receive_authenticate().await?;

    let mutation =
        tokio::spawn(async move { client.mutation("messages:send", btreemap! {}).await });
    connection.receive_mutation().await?;

    // The token expires before the server runs the mutation.
    connection.send(auth_error()).await?;
    let mut connection = server.accept().await?;
    let authenticated = connection.receive_authenticate().await;
    let refreshes = refreshes.load(Ordering::SeqCst);
    authenticated.with_context(|| format!("after {refreshes} refreshes"))?;
    assert_eq!(refreshes, 1);
    // The callback is for the same user, so the mutation is sent again.
    connection.receive_mutation().await?;
    mutation.abort();
    Ok(())
}
