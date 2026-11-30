use std::{
    collections::BTreeMap,
    convert::Infallible,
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
        AuthTokenFetcher,
        BaseConvexClient,
        SubscriberId,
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
    Mutation(
        MutationRequest,
        oneshot::Sender<oneshot::Receiver<FunctionResult>>,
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
    Authenticate(Option<AuthTokenFetcher>),
}

pub struct MutationRequest {
    pub udf_path: UdfPath,
    pub args: BTreeMap<String, Value>,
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

pub async fn worker<T: SyncProtocol>(
    mut protocol_response_receiver: mpsc::UnboundedReceiver<ProtocolResponse>,
    mut client_request_receiver: mpsc::UnboundedReceiver<ClientRequest>,
    mut watch_sender: broadcast::Sender<QueryResults>,
    mut base_client: BaseConvexClient,
    mut protocol_manager: T,
) -> Infallible {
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
                Ok(()) => backoff.reset(),
                Err(e) => break e,
            }
        };

        let delay = backoff.fail(&mut rand::rng());
        tracing::error!(
            "Convex Client Worker failed: {e:?}. Backing off for {delay:?} and retrying."
        );
        tokio::time::sleep(delay).await;

        // Tell the sync protocol to reconnect followed by an immediate resend of
        // ongoing queries/mutations. It's important these happen together to
        // ensure mutation ordering. If an auth token fetcher is stored,
        // resend_ongoing_queries_mutations will refresh the token first.
        protocol_manager
            .reconnect(ReconnectRequest {
                reason: e,
                max_observed_timestamp: base_client.max_observed_timestamp(),
            })
            .await;
        // Drop responses from the old connection, which would otherwise be
        // applied to the state reset for the new one.
        while let Some(protocol_response) = protocol_response_receiver.recv().await {
            if matches!(protocol_response, ProtocolResponse::ReconnectStarted) {
                break;
            }
        }
        base_client.resend_ongoing_queries_mutations().await;
        // We'll flush messages from base_client inside the next call to
        // `_worker_once`.
    }
}

async fn _worker_once<T: SyncProtocol>(
    protocol_response_receiver: &mut mpsc::UnboundedReceiver<ProtocolResponse>,
    client_request_receiver: &mut mpsc::UnboundedReceiver<ClientRequest>,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    base_client: &mut BaseConvexClient,
    protocol_manager: &mut T,
) -> Result<(), ReconnectProtocolReason> {
    // If there are any outgoing messages to flush (e.g. from an outer reconnect),
    // do so first.
    communicate(
        base_client,
        protocol_response_receiver,
        watch_sender,
        protocol_manager,
    )
    .await?;

    tokio::select! {
        Some(protocol_response) = protocol_response_receiver.recv() => {
            handle_protocol_response(base_client, watch_sender, protocol_response)?;
        }
        Some(client_request) = client_request_receiver.recv() => {
            match client_request {
                ClientRequest::Subscribe(query, tx, request_sender) => {
                    let watch = watch_sender.subscribe();
                    let SubscribeRequest {
                        udf_path,
                        args,
                    } =  query;
                    let subscriber_id = base_client.subscribe(udf_path, args);
                    communicate(
                        base_client,
                        protocol_response_receiver,
                        watch_sender,
                        protocol_manager,
                    )
                    .await?;

                    let watch = BroadcastStream::new(watch);
                    let subscription = QuerySubscription {
                        subscriber_id,
                        request_sender,
                        watch,
                        initial: base_client.latest_results().get(&subscriber_id).cloned(),
                    };
                    let _ = tx.send(subscription);
                },
                ClientRequest::Mutation(mutation, tx) => {
                    let MutationRequest {
                        udf_path,
                        args,
                    } = mutation;
                    let result_receiver = base_client
                        .mutation(udf_path, args);
                        communicate(
                            base_client,
                            protocol_response_receiver,
                            watch_sender,
                            protocol_manager,
                        )
                        .await?;
                    let _ = tx.send(result_receiver);
                },
                ClientRequest::Action(action, tx) => {
                    let ActionRequest {
                        udf_path,
                        args,
                    } = action;
                    let result_receiver = base_client
                        .action(udf_path, args);
                        communicate(
                            base_client,
                            protocol_response_receiver,
                            watch_sender,
                            protocol_manager,
                        )
                        .await?;
                    let _ = tx.send(result_receiver);
                },
                ClientRequest::Unsubscribe(unsubscribe) => {
                    let UnsubscribeRequest {subscriber_id} = unsubscribe;
                    base_client.unsubscribe(subscriber_id);
                    communicate(
                        base_client,
                        protocol_response_receiver,
                        watch_sender,
                        protocol_manager,
                    )
                    .await?;
                },
                ClientRequest::Authenticate(fetcher) => {
                    base_client.set_auth_fetcher(fetcher).await;
                    communicate(
                        base_client,
                        protocol_response_receiver,
                        watch_sender,
                        protocol_manager,
                    )
                    .await?;
                },
            }
        },
        // TODO: this else branch will lead to an infinite loop if both channels
        // are closed
        else => (),
    }
    Ok(())
}

/// Flush all messages to the protocol while processing server mesages.
async fn communicate<P: SyncProtocol>(
    base_client: &mut BaseConvexClient,
    protocol_response_receiver: &mut mpsc::UnboundedReceiver<ProtocolResponse>,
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
        // on an unbounded channel. A message whose send failed was dropped
        // without being written.
        if let (Ok(()), Some(request_id)) = (protocol.send(modification).await, request_id) {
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
    use async_trait::async_trait;
    use convex_sync_types::{
        ClientMessage,
        ServerMessage,
    };
    use tokio::sync::{
        broadcast,
        mpsc,
        oneshot,
    };
    use url::Url;

    use super::{
        communicate,
        handle_protocol_response,
    };
    use crate::{
        base_client::BaseConvexClient,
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

        let mut failed = communicate(
            &mut base_client,
            &mut response_receiver,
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

        base_client.resend_ongoing_queries_mutations().await;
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
}
