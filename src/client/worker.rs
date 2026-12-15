use std::{
    collections::BTreeMap,
    convert::Infallible,
    future::Future,
    pin::{
        pin,
        Pin,
    },
    time::Duration,
};

use convex_sync_types::{
    backoff::Backoff,
    ClientMessage,
    UdfPath,
};
use tokio::sync::{
    broadcast,
    mpsc,
    oneshot,
};
use tokio_stream::wrappers::BroadcastStream;

use crate::{
    base_client::{
        is_someone_else,
        AuthTokenFetcher,
        BaseConvexClient,
        OptimisticUpdate,
        StartedMutation,
        SubscriberId,
        AUTH_CHANGED_ERROR,
    },
    client::{
        QueryResults,
        QuerySubscription,
    },
    sync::{
        ProtocolResponse,
        ReconnectProtocolReason,
        ReconnectRequest,
        SyncProtocol,
    },
    value::Value,
    FunctionResult,
};

const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(15);

pub enum ClientRequest {
    /// Replies with the optimistic update's error if it fails, in which case
    /// the mutation isn't sent.
    Mutation(
        MutationRequest,
        oneshot::Sender<anyhow::Result<oneshot::Receiver<FunctionResult>>>,
    ),
    Action(
        ActionRequest,
        oneshot::Sender<oneshot::Receiver<FunctionResult>>,
    ),
    Subscribe(
        SubscribeRequest,
        oneshot::Sender<QuerySubscription>,
        mpsc::UnboundedSender<ClientRequest>,
    ),
    Unsubscribe(UnsubscribeRequest),
    /// The sender, if any, is sent to once the auth change, or a later one
    /// that replaced it, has been applied to `BaseConvexClient`.
    Authenticate(Option<AuthTokenFetcher>, Option<oneshot::Sender<()>>),
    TakeQueryCacheSnapshot(oneshot::Sender<Option<Vec<u8>>>),
    /// The snapshot that `QueryCacheStorage::load` couldn't read when the
    /// client started.
    RestoreQueryCache(Option<Vec<u8>>),
    /// The last snapshot taken couldn't be saved.
    QueryCacheSaveFailed,
}

pub struct MutationRequest {
    pub udf_path: UdfPath,
    pub args: BTreeMap<String, Value>,
    pub optimistic_update: Option<OptimisticUpdate>,
}

pub struct ActionRequest {
    pub udf_path: UdfPath,
    pub args: BTreeMap<String, Value>,
}

pub struct SubscribeRequest {
    pub udf_path: UdfPath,
    pub args: BTreeMap<String, Value>,
}

#[derive(Debug)]
pub struct UnsubscribeRequest {
    pub subscriber_id: SubscriberId,
}

/// Receives the app's requests, in the order it made them.
struct ClientRequestReceiver {
    requests: mpsc::UnboundedReceiver<ClientRequest>,
    /// How many of `requests` the app made before a reconnect changed the user.
    from_previous_user: usize,
}

impl ClientRequestReceiver {
    fn new(requests: mpsc::UnboundedReceiver<ClientRequest>) -> Self {
        Self {
            requests,
            from_previous_user: 0,
        }
    }

    /// Makes [`recv`](Self::recv) fail the mutations and actions that are
    /// waiting now. Call it when a reconnect has changed the user, because
    /// the app made them while the previous user was signed in.
    fn fail_waiting_requests(&mut self) {
        self.from_previous_user = self.requests.len();
    }

    /// Waits for the next request, other than those that
    /// [`fail_waiting_requests`](Self::fail_waiting_requests) fails.
    async fn recv(&mut self) -> Option<ClientRequest> {
        loop {
            let request = self.requests.recv().await?;
            if self.from_previous_user == 0 {
                return Some(request);
            }
            self.from_previous_user -= 1;
            let auth_changed = || {
                let (sender, receiver) = oneshot::channel();
                let _ = sender.send(FunctionResult::ErrorMessage(AUTH_CHANGED_ERROR.into()));
                receiver
            };
            match request {
                ClientRequest::Mutation(_, tx) => {
                    let _ = tx.send(Ok(auth_changed()));
                },
                ClientRequest::Action(_, tx) => {
                    let _ = tx.send(auth_changed());
                },
                ClientRequest::Authenticate(..) => {
                    // The app made the requests after this one for the user it
                    // signs in.
                    self.from_previous_user = 0;
                    return Some(request);
                },
                ClientRequest::Subscribe(..)
                | ClientRequest::Unsubscribe(_)
                | ClientRequest::TakeQueryCacheSnapshot(_)
                | ClientRequest::RestoreQueryCache(_)
                | ClientRequest::QueryCacheSaveFailed => return Some(request),
            }
        }
    }
}

pub async fn worker<T: SyncProtocol>(
    mut protocol_response_receiver: mpsc::UnboundedReceiver<ProtocolResponse>,
    client_request_receiver: mpsc::UnboundedReceiver<ClientRequest>,
    mut watch_sender: broadcast::Sender<QueryResults>,
    mut base_client: BaseConvexClient,
    mut protocol_manager: T,
) -> Infallible {
    let mut client_request_receiver = ClientRequestReceiver::new(client_request_receiver);
    let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
    loop {
        let e = loop {
            match _worker_once(
                &mut protocol_response_receiver,
                &mut client_request_receiver,
                &mut watch_sender,
                &mut base_client,
                &mut protocol_manager,
            )
            .await
            {
                Ok(ServerResponded(true)) => backoff.reset(),
                // A client request says nothing about the server. The query
                // cache's `save_periodically` makes one every 500ms.
                Ok(ServerResponded(false)) => {},
                Err(e) => break e,
            }
        };

        // E.g. an `AuthError` hid cached results, or the user changed and the
        // server never answered.
        base_client.connection_lost();
        if let Some(results) = base_client.take_unpublished_results() {
            let _ = watch_sender.send(results);
        }
        let delay = backoff.fail(&mut rand::rng());
        tracing::error!(
            "Convex Client Worker failed: {e:?}. Backing off for {delay:?} and retrying."
        );
        // Keep answering requests until the new connection's messages are
        // queued, including while the auth fetcher refreshes the token, which
        // can take as long as the network does. Their messages are sent after
        // the reconnect.
        answer_requests_until(
            tokio::time::sleep(delay),
            &mut client_request_receiver,
            &mut base_client,
            &mut watch_sender,
        )
        .await;

        // Requests are answered between here and
        // `resend_ongoing_queries_mutations_with_token` below, and their
        // messages queue up in `base_client`. Mutations still reach the server
        // in the order they were made, because the resend clears that queue
        // and rebuilds it from `RequestManager::restart`, which returns the
        // ongoing requests in request-id order.
        protocol_manager
            .reconnect(ReconnectRequest {
                reason: e,
                max_observed_timestamp: base_client.max_observed_timestamp(),
            })
            .await;
        // Drop responses from the old connection, which would otherwise be
        // applied to the state reset for the new one.
        let reconnect_started = async {
            while let Some(protocol_response) = protocol_response_receiver.recv().await {
                if matches!(protocol_response, ProtocolResponse::ReconnectStarted) {
                    break;
                }
            }
        };
        answer_requests_until(
            reconnect_started,
            &mut client_request_receiver,
            &mut base_client,
            &mut watch_sender,
        )
        .await;
        // A request that changes auth during the refresh ends the wait: the
        // token being fetched is for the previous sign-in, and its fetcher
        // may never return. `set_auth_callback` has just fetched a token from
        // the new callback, so the connection uses that one rather than have
        // the callback refresh it. The callback can be the same one as before:
        // the mobile SDKs set it again whenever it passes a token to
        // `onIdToken`, which it may do during every refresh. The new callback
        // is asked to refresh only if it returned no token, e.g. because it
        // failed.
        let refreshed = loop {
            let Some(refresh) = base_client.refresh_auth_token() else {
                break None;
            };
            let refreshed = answer_requests_until_auth_changes(
                pin!(refresh.fetched()),
                &mut client_request_receiver,
                &mut base_client,
                &mut watch_sender,
            )
            .await;
            match refreshed {
                Ok(refreshed) => break Some(refreshed),
                Err(auth_change) => {
                    finish_auth_change(
                        auth_change,
                        &mut client_request_receiver,
                        &mut base_client,
                        &mut watch_sender,
                    )
                    .await
                },
            }
            if base_client.has_auth_token() {
                break None;
            }
            // A callback that returns no token unless asked to refresh, and
            // sets itself again during each refresh, would otherwise be asked
            // again at once, forever. The reconnect waits as after a failure.
            let delay = backoff.fail(&mut rand::rng());
            answer_requests_until(
                tokio::time::sleep(delay),
                &mut client_request_receiver,
                &mut base_client,
                &mut watch_sender,
            )
            .await;
        };
        let previous_token = base_client.auth_token().clone();
        // Notify watchers of rolled back optimistic updates, and of cached
        // results hidden by an auth error or a different user's fresh token.
        let results = base_client.resend_ongoing_queries_mutations_with_token(refreshed);
        let hidden_results = base_client.take_unpublished_results();
        publish(results.or(hidden_results), &mut watch_sender);
        // `resend_ongoing_queries_mutations_with_token` failed the previous
        // user's requests that `base_client` already had. The app can have made
        // more just before the auth callback returned.
        if is_someone_else(&previous_token, base_client.auth_token()) {
            client_request_receiver.fail_waiting_requests();
        }
        // We'll flush messages from base_client inside the next call to
        // `_worker_once`.
    }
}

/// Whether a call to [`_worker_once`] handled a response from the server.
struct ServerResponded(bool);

async fn _worker_once<T: SyncProtocol>(
    protocol_response_receiver: &mut mpsc::UnboundedReceiver<ProtocolResponse>,
    client_request_receiver: &mut ClientRequestReceiver,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    base_client: &mut BaseConvexClient,
    protocol_manager: &mut T,
) -> Result<ServerResponded, ReconnectProtocolReason> {
    // Flush outgoing messages, e.g. from an outer reconnect or the last
    // request.
    communicate(
        base_client,
        protocol_response_receiver,
        client_request_receiver,
        watch_sender,
        protocol_manager,
    )
    .await?;

    tokio::select! {
        Some(protocol_response) = protocol_response_receiver.recv() => {
            handle_protocol_response(base_client, watch_sender, protocol_response)?;
            Ok(ServerResponded(true))
        }
        Some(client_request) = client_request_receiver.recv() => {
            let auth_change =
                handle_client_request(base_client, watch_sender, client_request).await;
            if let Some(auth_change) = auth_change {
                finish_auth_change(
                    auth_change,
                    client_request_receiver,
                    base_client,
                    watch_sender,
                )
                .await;
            }
            Ok(ServerResponded(false))
        },
        // TODO: this else branch will lead to an infinite loop if both channels
        // are closed
        else => Ok(ServerResponded(false)),
    }
}

/// Applies a request to `base_client` and replies without waiting for its
/// messages to be sent, so requests are answered while the WebSocket is
/// disconnected. The messages are sent in order by the next [`communicate`].
///
/// Returns the auth change if the request made one. The caller must pass it to
/// [`finish_auth_change`], because `base_client` returns no messages to send
/// while a sign-in waits for its token.
#[must_use = "pass the auth change to `finish_auth_change`"]
async fn handle_client_request(
    base_client: &mut BaseConvexClient,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    client_request: ClientRequest,
) -> Option<AuthChange> {
    match client_request {
        ClientRequest::Subscribe(query, tx, request_sender) => {
            let SubscribeRequest { udf_path, args } = query;
            let subscriber_id = base_client.subscribe(udf_path, args);
            // A cached or optimistic result the new query starts with is new
            // to `watch_all` subscribers. It's sent before
            // `watch_sender.subscribe()`, since the new subscription gets it
            // as `current`.
            if let Some(results) = base_client.take_unpublished_results() {
                let _ = watch_sender.send(results);
            }
            let subscription = QuerySubscription::new(
                subscriber_id,
                request_sender,
                BroadcastStream::new(watch_sender.subscribe()),
                base_client.latest_results(),
            );
            let _ = tx.send(subscription);
            None
        },
        ClientRequest::Mutation(mutation, tx) => {
            let MutationRequest {
                udf_path,
                args,
                optimistic_update,
            } = mutation;
            let result = base_client.start_mutation(udf_path, args, optimistic_update);
            let result_receiver = match result {
                Ok(StartedMutation {
                    result_receiver,
                    optimistic_results,
                }) => {
                    if let Some(optimistic_results) = optimistic_results {
                        // Notify watchers of the optimistic query results
                        let _ = watch_sender.send(optimistic_results);
                    }
                    Ok(result_receiver)
                },
                Err(e) => Err(e),
            };
            let _ = tx.send(result_receiver);
            None
        },
        ClientRequest::Action(action, tx) => {
            let ActionRequest { udf_path, args } = action;
            let result_receiver = base_client.action(udf_path, args);
            let _ = tx.send(result_receiver);
            None
        },
        ClientRequest::Unsubscribe(unsubscribe) => {
            let UnsubscribeRequest { subscriber_id } = unsubscribe;
            let results = base_client.unsubscribe(subscriber_id);
            publish(results, watch_sender);
            None
        },
        ClientRequest::Authenticate(None, applied) => {
            // Signing out replaces a sign-in still waiting for its token, which
            // fails the requests made for it.
            let results = base_client.begin_auth_change();
            publish(results, watch_sender);
            base_client.set_auth_fetcher(None).await;
            // Signing out deletes cached results that subscribers were shown.
            let results = base_client.take_unpublished_results();
            publish(results, watch_sender);
            if let Some(applied) = applied {
                let _ = applied.send(());
            }
            Some(AuthChange::SignedOut)
        },
        ClientRequest::Authenticate(Some(fetcher), applied) => {
            let results = base_client.begin_auth_change();
            publish(results, watch_sender);
            Some(AuthChange::SigningIn { fetcher, applied })
        },
        ClientRequest::TakeQueryCacheSnapshot(tx) => {
            let _ = tx.send(base_client.take_query_cache_snapshot());
            None
        },
        ClientRequest::RestoreQueryCache(saved) => {
            base_client.restore_query_cache(saved.as_deref());
            publish(base_client.take_unpublished_results(), watch_sender);
            None
        },
        ClientRequest::QueryCacheSaveFailed => {
            base_client.query_cache_save_failed();
            None
        },
    }
}

/// An auth change that a client request made.
enum AuthChange {
    SignedOut,
    SigningIn {
        /// The client waits for this fetcher's first token.
        fetcher: AuthTokenFetcher,
        /// The sender from the [`ClientRequest::Authenticate`] request.
        applied: Option<oneshot::Sender<()>>,
    },
}

/// Waits for a sign-in's first token and applies it. A sign-out is already
/// complete.
///
/// The fetcher can take as long as the network does, or never return while the
/// app is offline, so requests are answered while it runs.
/// [`BaseConvexClient::begin_auth_change`] makes their messages go out after
/// the new token.
async fn finish_auth_change(
    mut auth_change: AuthChange,
    client_request_receiver: &mut ClientRequestReceiver,
    base_client: &mut BaseConvexClient,
    watch_sender: &mut broadcast::Sender<QueryResults>,
) {
    let mut applied_senders = vec![];
    // Each sign-in that replaces the one being fetched is another turn of this
    // loop. Handling it in a nested call would overflow the stack if the app
    // signs in again enough times before a token arrives.
    while let AuthChange::SigningIn { fetcher, applied } = auth_change {
        applied_senders.extend(applied);
        let token = answer_requests_until_auth_changes(
            pin!(fetcher(false)),
            client_request_receiver,
            base_client,
            watch_sender,
        )
        .await;
        match token {
            Ok(token) => {
                base_client.set_auth_fetcher_with_token(fetcher, token);
                // Signing in as someone else deletes cached results that
                // subscribers were shown.
                let results = base_client.take_unpublished_results();
                publish(results, watch_sender);
                break;
            },
            // The token being fetched is for a sign-in that no longer applies.
            Err(replacement) => auth_change = replacement,
        }
    }
    // `set_auth` waits for its sender, and promises its caller that the previous
    // user's cached results are gone from storage. They stay in the cache until
    // the last sign-in is applied, so a replaced `set_auth` waits for that too.
    for applied in applied_senders {
        let _ = applied.send(());
    }
}

/// Sends `results` to watchers, if the call that returned them changed any.
fn publish(results: Option<QueryResults>, watch_sender: &mut broadcast::Sender<QueryResults>) {
    if let Some(results) = results {
        let _ = watch_sender.send(results);
    }
}

/// Awaits `future` while answering client requests, and returns its output.
async fn answer_requests_until<F: Future>(
    future: F,
    client_request_receiver: &mut ClientRequestReceiver,
    base_client: &mut BaseConvexClient,
    watch_sender: &mut broadcast::Sender<QueryResults>,
) -> F::Output {
    let mut future = pin!(future);
    loop {
        let output = answer_requests_until_auth_changes(
            future.as_mut(),
            client_request_receiver,
            base_client,
            watch_sender,
        )
        .await;
        match output {
            Ok(output) => return output,
            Err(auth_change) => {
                finish_auth_change(
                    auth_change,
                    client_request_receiver,
                    base_client,
                    watch_sender,
                )
                .await
            },
        }
    }
}

/// Awaits `future` while answering client requests. As soon as a request
/// changes the client's auth, returns that change as an `Err`, with `future`
/// unfinished. The caller must pass it to [`finish_auth_change`].
async fn answer_requests_until_auth_changes<F: Future>(
    mut future: Pin<&mut F>,
    client_request_receiver: &mut ClientRequestReceiver,
    base_client: &mut BaseConvexClient,
    watch_sender: &mut broadcast::Sender<QueryResults>,
) -> Result<F::Output, AuthChange> {
    loop {
        tokio::select! {
            output = &mut future => return Ok(output),
            Some(client_request) = client_request_receiver.recv() => {
                let auth_change =
                    handle_client_request(base_client, watch_sender, client_request).await;
                if let Some(auth_change) = auth_change {
                    return Err(auth_change);
                }
            },
        }
    }
}

/// Flush all messages to the protocol while processing server messages and
/// client requests.
async fn communicate<P: SyncProtocol>(
    base_client: &mut BaseConvexClient,
    protocol_response_receiver: &mut mpsc::UnboundedReceiver<ProtocolResponse>,
    client_request_receiver: &mut ClientRequestReceiver,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    protocol: &mut P,
) -> Result<(), ReconnectProtocolReason> {
    loop {
        // Handle responses that arrived during the last send, so after an
        // error the remaining messages are resent after the reconnect rather
        // than written to a failed connection.
        while let Ok(protocol_response) = protocol_response_receiver.try_recv() {
            handle_protocol_response(base_client, watch_sender, protocol_response)?;
        }
        let Some(modification) = base_client.pop_next_message() else {
            return Ok(());
        };
        let request_id = match &modification {
            ClientMessage::Mutation { request_id, .. }
            | ClientMessage::Action { request_id, .. } => Some(*request_id),
            _ => None,
        };
        // The send never waits on this worker, since responses are forwarded
        // on an unbounded channel.
        // Sends wait while the WebSocket is disconnected; keep answering
        // requests so callers aren't blocked until it reconnects. Their
        // messages queue up behind this one.
        let result = answer_requests_until(
            protocol.send(modification),
            client_request_receiver,
            base_client,
            watch_sender,
        )
        .await;
        // A message whose send failed was dropped without being written.
        if let (Ok(()), Some(request_id)) = (result, request_id) {
            base_client.mark_request_sent(request_id);
        }
    }
}

fn handle_protocol_response(
    base_client: &mut BaseConvexClient,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    protocol_response: ProtocolResponse,
) -> Result<(), ReconnectProtocolReason> {
    match protocol_response {
        ProtocolResponse::ServerMessage(msg) => {
            if let Some(subscriber_id_to_latest_value) = base_client.receive_message(msg)? {
                // Notify watchers of the new consistent query results at new timestamp
                let _ = watch_sender.send(subscriber_id_to_latest_value);
            }
        },
        ProtocolResponse::Failure => {
            return Err("ProtocolFailure".into());
        },
        ProtocolResponse::ReconnectStarted => {},
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use convex_sync_types::{
        AuthenticationToken,
        ClientMessage,
        ServerMessage,
    };
    use futures::FutureExt;
    use tokio::sync::{
        broadcast,
        mpsc,
        oneshot,
        Notify,
    };
    use url::Url;

    use super::{
        communicate,
        finish_auth_change,
        handle_client_request,
        handle_protocol_response,
        ClientRequest,
        ClientRequestReceiver,
    };
    use crate::{
        base_client::{
            AuthTokenFetcher,
            BaseConvexClient,
        },
        sync::{
            ProtocolResponse,
            ReconnectRequest,
            SyncProtocol,
            WebSocketState,
        },
        FunctionResult,
    };

    /// A protocol whose sends forward `responses` and then finish with
    /// `result`, like the WebSocket worker forwarding the server messages it
    /// read before reaching the send.
    struct TestProtocol {
        response_sender: mpsc::UnboundedSender<ProtocolResponse>,
        responses: Vec<ProtocolResponse>,
        result: fn() -> anyhow::Result<()>,
        sends: usize,
    }

    #[async_trait]
    impl SyncProtocol for TestProtocol {
        async fn open(
            _ws_url: Url,
            _on_response: mpsc::UnboundedSender<ProtocolResponse>,
            _on_state_change: Option<mpsc::Sender<WebSocketState>>,
            _client_id: &str,
        ) -> anyhow::Result<Self> {
            unimplemented!()
        }

        async fn send(&mut self, _message: ClientMessage) -> anyhow::Result<()> {
            self.sends += 1;
            for response in self.responses.drain(..) {
                self.response_sender.send(response)?;
            }
            // Stay pending briefly, so code that handles responses during a
            // send sees them before the send finishes.
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            (self.result)()
        }

        async fn reconnect(&mut self, _request: ReconnectRequest) {}
    }

    fn auth_error() -> ProtocolResponse {
        ProtocolResponse::ServerMessage(ServerMessage::AuthError {
            error_message: "token expired".into(),
            base_version: None,
            auth_update_attempted: None,
        })
    }

    /// Sends an action with `waiting` already received and `protocol`
    /// forwarding `responses` during the send, handles every response, and
    /// reconnects. Returns the action's result, whether `protocol.send` was
    /// called, and how many actions the client queued after reconnecting.
    async fn send_action(
        waiting: Vec<ProtocolResponse>,
        responses: Vec<ProtocolResponse>,
        result: fn() -> anyhow::Result<()>,
    ) -> anyhow::Result<(oneshot::Receiver<FunctionResult>, bool, usize)> {
        let mut base_client = BaseConvexClient::new();
        let result_receiver = base_client.action("email:send".parse()?, Default::default());
        let (response_sender, mut response_receiver) = mpsc::unbounded_channel();
        for response in waiting {
            response_sender.send(response)?;
        }
        let mut protocol = TestProtocol {
            response_sender,
            responses,
            result,
            sends: 0,
        };
        let (mut watch_sender, _watch_receiver) = broadcast::channel(1);
        let (_request_sender, request_receiver) = mpsc::unbounded_channel();

        let mut failed = communicate(
            &mut base_client,
            &mut response_receiver,
            &mut ClientRequestReceiver::new(request_receiver),
            &mut watch_sender,
            &mut protocol,
        )
        .await
        .is_err();
        while let Ok(response) = response_receiver.try_recv() {
            failed |=
                handle_protocol_response(&mut base_client, &mut watch_sender, response).is_err();
        }
        anyhow::ensure!(failed, "a response should fail");

        let _ = base_client.resend_ongoing_queries_mutations().await;
        let mut resent_actions = 0;
        while let Some(message) = base_client.pop_next_message() {
            if matches!(message, ClientMessage::Action { .. }) {
                resent_actions += 1;
            }
        }
        Ok((result_receiver, protocol.sends > 0, resent_actions))
    }

    #[tokio::test]
    async fn test_action_queued_behind_an_error_is_resent() -> anyhow::Result<()> {
        // An auth error arrived before the action was sent, so it isn't
        // written to the failed connection.
        let (mut result, sent, resent_actions) =
            send_action(vec![auth_error()], vec![], || Ok(())).await?;
        assert!(!sent);
        assert!(result.try_recv().is_err());
        assert_eq!(resent_actions, 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_action_written_before_an_error_is_marked_sent() -> anyhow::Result<()> {
        // The server sends an auth error and more messages while the action
        // is being written.
        let (mut result, _, resent_actions) = send_action(
            vec![],
            vec![
                auth_error(),
                ProtocolResponse::ServerMessage(ServerMessage::Ping),
            ],
            || Ok(()),
        )
        .await?;
        // The action was written, so it fails rather than being resent.
        assert_eq!(
            result.try_recv()?,
            FunctionResult::ErrorMessage("Connection lost while action was in flight".into())
        );
        assert_eq!(resent_actions, 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_action_dropped_after_a_failure_is_resent() -> anyhow::Result<()> {
        // After a failure, the WebSocket worker drops the action without
        // writing it.
        let (mut result, _, resent_actions) =
            send_action(vec![], vec![ProtocolResponse::Failure], || {
                anyhow::bail!("dropped")
            })
            .await?;
        assert!(result.try_recv().is_err());
        assert_eq!(resent_actions, 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_replaced_set_auth_returns_once_its_replacement_is_applied() -> anyhow::Result<()>
    {
        let mut base_client = BaseConvexClient::new();
        let (mut watch_sender, _watch_receiver) = broadcast::channel(1);
        let (request_sender, requests) = mpsc::unbounded_channel();
        let mut requests = ClientRequestReceiver::new(requests);

        // `set_auth` returns once `alice_applied_sender` is sent to. Bob's
        // sign-in replaces alice's while alice's waits for its token.
        let (alice_applied_sender, mut alice_applied) = oneshot::channel();
        let alice: AuthTokenFetcher = Box::new(|_| Box::pin(std::future::pending()));
        let signing_in = handle_client_request(
            &mut base_client,
            &mut watch_sender,
            ClientRequest::Authenticate(Some(alice), Some(alice_applied_sender)),
        )
        .await
        .expect("signing in changes auth");
        let release = Arc::new(Notify::new());
        let bob_release = release.clone();
        let bob: AuthTokenFetcher = Box::new(move |_| {
            let release = bob_release.clone();
            Box::pin(async move {
                release.notified().await;
                Ok(AuthenticationToken::User("bob".into()))
            })
        });
        assert!(request_sender
            .send(ClientRequest::Authenticate(Some(bob), None))
            .is_ok());

        // The first poll takes bob's sign-in and waits for bob's token.
        // Until that's applied, the cache keeps the previous user's results.
        let mut finished = Box::pin(finish_auth_change(
            signing_in,
            &mut requests,
            &mut base_client,
            &mut watch_sender,
        ));
        assert!(finished.as_mut().now_or_never().is_none());
        assert_eq!(
            alice_applied.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        );

        release.notify_one();
        finished.await;
        assert_eq!(
            base_client.auth_token(),
            &AuthenticationToken::User("bob".into())
        );
        alice_applied.try_recv()?;
        Ok(())
    }
}
