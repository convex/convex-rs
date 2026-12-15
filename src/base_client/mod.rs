//! The synchronous state machine for Convex. It's
//! recommended to use the higher level [`ConvexClient`] unless you are building
//! a framework.
//!
//! See docs for [`BaseConvexClient`].
use std::{
    cmp,
    collections::{
        BTreeMap,
        BTreeSet,
        VecDeque,
    },
    future::Future,
    pin::Pin,
};

use convex_sync_types::{
    types::SerializedArgs,
    AuthenticationToken,
    CanonicalizedUdfPath,
    ClientMessage,
    IdentityVersion,
    QueryId,
    QuerySetModification,
    QuerySetVersion,
    SessionRequestSeqNumber,
    StateModification,
    StateVersion,
    Timestamp,
    UdfPath,
};
use serde_json::json;
use tokio::sync::oneshot;

#[cfg(doc)]
use crate::ConvexClient;
use crate::{
    convex_logs,
    sync::{
        ReconnectProtocolReason,
        ServerMessage,
    },
    value::Value,
    ConvexError,
};

mod request_manager;
pub(crate) use request_manager::AUTH_CHANGED_ERROR;
use request_manager::{
    RequestId,
    RequestManager,
};
mod identity;
pub(crate) use identity::is_someone_else;
use identity::{
    is_same_identity,
    is_same_user,
};
mod query_result;
pub use query_result::{
    FunctionResult,
    QueryResults,
};
mod optimistic_updates;
mod query_cache;
pub use optimistic_updates::{
    OptimisticLocalStore,
    OptimisticQuery,
    OptimisticUpdate,
};
use optimistic_updates::{
    OptimisticQueryResults,
    Query,
    QueryResultsMap,
};
pub use query_cache::DEFAULT_QUERY_CACHE_MAX_BYTES;
use query_cache::{
    QueryCache,
    UnreadQueryCache,
};

use self::request_manager::RequestType;

/// A callback that fetches an auth token. The `bool` parameter indicates
/// whether a forced refresh is requested (e.g. on websocket reconnect).
pub type AuthTokenFetcher = Box<dyn Fn(bool) -> AuthTokenFuture + Send + Sync>;

/// The token an [`AuthTokenFetcher`] fetches.
pub type AuthTokenFuture =
    Pin<Box<dyn Future<Output = anyhow::Result<AuthenticationToken>> + Send>>;

/// A forced token refresh started by
/// [`BaseConvexClient::refresh_auth_token`].
pub struct AuthTokenRefresh {
    token: AuthTokenFuture,
    fetcher_generation: u64,
}

impl AuthTokenRefresh {
    /// Waits for the auth fetcher to return.
    pub async fn fetched(self) -> RefreshedAuthToken {
        RefreshedAuthToken {
            token: self.token.await,
            fetcher_generation: self.fetcher_generation,
        }
    }
}

/// The output of an [`AuthTokenRefresh`], for
/// [`BaseConvexClient::resend_ongoing_queries_mutations_with_token`]. It
/// remembers which auth fetcher it came from, so a token from a fetcher
/// that was replaced during the refresh isn't used.
pub struct RefreshedAuthToken {
    token: anyhow::Result<AuthenticationToken>,
    fetcher_generation: u64,
}

/// Where an auth change that is waiting for its token takes effect, recorded
/// by [`BaseConvexClient::begin_auth_change`].
struct PendingAuthChange {
    /// The length of the outgoing message queue when the change was requested.
    queue_len: usize,
    /// The id of the first request made after the change was requested.
    next_request_id: SessionRequestSeqNumber,
}

#[derive(Clone, Eq, PartialEq, PartialOrd, Ord, Debug)]
struct QueryToken(String);

#[derive(Clone, Debug)]
struct LocalQuery {
    id: QueryId,
    canonicalized_udf_path: CanonicalizedUdfPath,
    args: BTreeMap<String, Value>,
    num_subscribers: usize, // TODO: remove
    /// A unique index value for each subscription to this query.
    ///
    /// Must be incremented each time a new subscription is added, and never
    /// decremented.
    subscription_index: usize,
}

/// An identifier for a single subscriber to a query.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, PartialOrd, Ord, Hash)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct SubscriberId(QueryId, usize);

impl SubscriberId {
    #[cfg(test)]
    pub fn query_id(&self) -> QueryId {
        self.0
    }
}

fn serialize_path_and_args(
    udf_path: &CanonicalizedUdfPath,
    args: &BTreeMap<String, Value>,
) -> QueryToken {
    let json_args: serde_json::Map<String, serde_json::Value> = args
        .iter()
        .map(|(key, value)| (key.clone(), value.into()))
        .collect();
    let json = json!({
        "udfPath": udf_path.to_string(),
        "args": [json_args],
    });
    QueryToken(json.to_string())
}

#[derive(Default)]
struct LocalSyncState {
    next_query_id: QueryId,
    query_set_version: QuerySetVersion,
    query_set: BTreeMap<QueryToken, LocalQuery>,
    query_id_to_token: BTreeMap<QueryId, QueryToken>,
    latest_results: QueryResults,
    identity_version: IdentityVersion,
    auth_fetcher: Option<AuthTokenFetcher>,
    /// Incremented each time `auth_fetcher` is replaced.
    fetcher_generation: u64,
    /// The token the client last authenticated with.
    token: AuthenticationToken,
    /// The identity version since which every token the client sent on this
    /// connection belonged to the user of `token`. The server's results for
    /// any of those tokens are that user's.
    user_since: IdentityVersion,
    /// The last token fetched, or none once the app signed out. Unlike
    /// `token`, it stays the same when a fetch fails, because the user may
    /// still be signed in.
    signed_in_token: AuthenticationToken,
}

impl LocalSyncState {
    fn subscribe(
        &mut self,
        udf_path: UdfPath,
        args: BTreeMap<String, Value>,
    ) -> (Option<ClientMessage>, SubscriberId) {
        let canonicalized_udf_path = udf_path.clone().canonicalize();
        let query_token = serialize_path_and_args(&canonicalized_udf_path, &args);

        if let Some(existing_entry) = self.query_set.get_mut(&query_token) {
            // This is a new subscription to an existing query.
            existing_entry.num_subscribers += 1;
            existing_entry.subscription_index += 1;
            let query_id = existing_entry.id;
            let subscription = SubscriberId(query_id, existing_entry.subscription_index);
            let prev = self.latest_results.subscribers.insert(subscription);
            assert!(prev.is_none(), "INTERNAL BUG: Subscriber ID already taken.");
            return (None, subscription);
        }

        let query_id = self.next_query_id;
        self.next_query_id = QueryId::new(self.next_query_id.get_id() + 1);
        let base_version = self.query_set_version;
        let new_version = self.query_set_version.incr();

        let add = QuerySetModification::Add(convex_sync_types::Query {
            query_id,
            udf_path,
            args: SerializedArgs::from_args(vec![Value::Object(args.clone()).into()])
                .expect("Could not serialize query arguments"),
            journal: None,
            component_path: None,
        });
        let message = ClientMessage::ModifyQuerySet {
            base_version,
            new_version,
            modifications: vec![add],
        };

        let query = LocalQuery {
            id: query_id,
            canonicalized_udf_path,
            args,
            num_subscribers: 1,
            subscription_index: 0,
        };

        self.query_set.insert(query_token.clone(), query);
        self.query_id_to_token.insert(query_id, query_token.clone());
        let subscription = SubscriberId(query_id, 0);
        let prev = self.latest_results.subscribers.insert(subscription);
        assert!(prev.is_none(), "INTERNAL BUG: Subscriber ID already taken.");
        (Some(message), subscription)
    }

    /// Remove a subscriber. If it was its query's last one, remove the query
    /// and return its token and the message that tells the server.
    fn remove_subscriber(
        &mut self,
        subscriber_id: SubscriberId,
    ) -> Option<(QueryToken, ClientMessage)> {
        let query_id = self
            .latest_results
            .subscribers
            .remove(&subscriber_id)
            .expect("INTERNAL BUG: Dropped unknown Subscriber ID")
            .0;
        let query_token = match self.query_token(query_id) {
            None => panic!("INTERNAL BUG: Unknown query id {query_id}"),
            Some(t) => t,
        };
        let local_query = match self.query_set.get_mut(&query_token) {
            None => panic!("INTERNAL BUG: No query found for query token {query_token:?}",),
            Some(q) => q,
        };

        // Update local state
        if local_query.num_subscribers > 1 {
            local_query.num_subscribers -= 1;
            return None;
        }
        self.query_set.remove(&query_token);
        self.query_id_to_token.remove(&query_id);
        self.latest_results.results.remove(&query_id);
        self.latest_results.cached.remove(&query_id);

        let base_version = self.query_set_version;
        let new_version = self.query_set_version.incr();

        let remove = QuerySetModification::Remove { query_id };
        let message = ClientMessage::ModifyQuerySet {
            base_version,
            new_version,
            modifications: vec![remove],
        };
        Some((query_token, message))
    }

    fn query_token(&self, query_id: QueryId) -> Option<QueryToken> {
        self.query_id_to_token.get(&query_id).cloned()
    }

    fn authenticate(&mut self, token: AuthenticationToken) -> ClientMessage {
        let base_version = self.identity_version;
        self.identity_version.incr();
        if !is_same_user(&self.token, &token) {
            self.user_since = self.identity_version;
        }
        self.token = token.clone();
        ClientMessage::Authenticate {
            base_version,
            token,
        }
    }

    /// `refreshed` is the result of the fetcher's forced refresh for the new
    /// connection, from [`BaseConvexClient::refresh_auth_token`]. Returns the
    /// messages to send on the new connection, and whether a fresh token was
    /// fetched for it: `None` without a fetcher.
    fn restart(
        &mut self,
        refreshed: Option<RefreshedAuthToken>,
    ) -> (Vec<ClientMessage>, Option<bool>) {
        self.identity_version = IdentityVersion::default();
        let mut messages = Vec::new();
        let mut token_fetched = None;

        if self.auth_fetcher.is_some() {
            token_fetched = Some(true);
            // A caller that passes no refresh result reuses the previous
            // token, as when the fetch fails. So does a token from a fetcher
            // that was replaced during the refresh, which belongs to whoever
            // was signed in before: `self.token` is the one the current
            // fetcher returned to `set_auth_fetcher`.
            let refreshed = refreshed
                .filter(|refreshed| refreshed.fetcher_generation == self.fetcher_generation)
                .map(|refreshed| refreshed.token);
            let token = match refreshed {
                Some(Ok(token)) => token,
                Some(Err(e)) => {
                    token_fetched = Some(false);
                    // Reconnect as the same user rather than without auth.
                    tracing::error!(
                        "Auth fetcher failed during reconnect: {e:?}. Using the previous token."
                    );
                    self.token.clone()
                },
                None => {
                    token_fetched = Some(false);
                    tracing::debug!(
                        "Reconnecting with the current auth token: the caller passed no refreshed \
                         token, or one from an auth fetcher that was since replaced."
                    );
                    self.token.clone()
                },
            };
            if token != AuthenticationToken::None {
                messages.push(ClientMessage::Authenticate {
                    base_version: self.identity_version,
                    token: token.clone(),
                });
                self.identity_version.incr();
            }
            self.token = token;
        }
        self.user_since = self.identity_version;

        let mut modifications = Vec::new();
        for local_query in self.query_set.values() {
            let add = QuerySetModification::Add(convex_sync_types::Query {
                query_id: local_query.id,
                udf_path: local_query.canonicalized_udf_path.clone().into(),
                args: SerializedArgs::from_args(vec![
                    Value::Object(local_query.args.clone()).into()
                ])
                .expect("Could not serialize query arguments"),
                journal: None,
                component_path: None,
            });
            modifications.push(add)
        }
        self.query_set_version = QuerySetVersion::default();
        let base_version = self.query_set_version;
        let new_version = self.query_set_version.incr();

        messages.push(ClientMessage::ModifyQuerySet {
            base_version,
            new_version,
            modifications,
        });

        (messages, token_fetched)
    }
}

#[derive(Debug)]
struct RemoteQuerySet {
    version: StateVersion,
    remote_query_set: BTreeMap<QueryId, FunctionResult>,
    /// The queries whose latest result the server sent on this connection
    /// before any sign-in, so it's nobody's private data.
    answered_signed_out: BTreeSet<QueryId>,
    /// Whether the results are hidden because the user changed before the
    /// server's first transition on this connection. The server can still send
    /// the previous user's results, if the client had already queued their
    /// token.
    hidden: bool,
    /// The queries whose result is from an earlier connection, because the
    /// server hasn't sent one on this connection yet.
    from_earlier_connection: BTreeSet<QueryId>,
}

impl RemoteQuerySet {
    fn new() -> Self {
        Self {
            version: StateVersion::initial(),
            remote_query_set: Default::default(),
            answered_signed_out: BTreeSet::new(),
            hidden: false,
            from_earlier_connection: BTreeSet::new(),
        }
    }

    /// The results to show subscribers.
    fn shown_results(&self) -> impl Iterator<Item = (&QueryId, &FunctionResult)> {
        let hidden = self.hidden;
        self.remote_query_set.iter().filter(move |_| !hidden)
    }

    /// Start over at the initial version for a new connection, keeping the
    /// last results of queries matching `keep`. The server resends every
    /// query in its first transition on the new connection, so until then
    /// these stand in rather than the queries appearing to have no result.
    fn restart(&mut self, keep: impl Fn(QueryId) -> bool) {
        self.version = StateVersion::initial();
        self.answered_signed_out.clear();
        // The client sends only the current user's token on the new
        // connection.
        self.hidden = false;
        self.remote_query_set.retain(|query_id, _| keep(*query_id));
        self.from_earlier_connection = self.remote_query_set.keys().copied().collect();
    }

    fn transition(&mut self, transition: ServerMessage) -> Result<(), ReconnectProtocolReason> {
        let ServerMessage::Transition {
            start_version,
            end_version,
            modifications,
            client_clock_skew: _,
            server_ts: _,
        } = transition
        else {
            panic!("not transition");
        };
        if start_version != self.version {
            tracing::error!(
                "INTERNAL BUG: Protocol Error start_version {:?} is different from self.version \
                 {:?}",
                start_version,
                self.version
            );
            return Err("StartVersionMismatch".into());
        }
        for modification in modifications {
            let query_id = match &modification {
                StateModification::QueryUpdated { query_id, .. }
                | StateModification::QueryFailed { query_id, .. }
                | StateModification::QueryRemoved { query_id } => *query_id,
            };
            self.from_earlier_connection.remove(&query_id);
            let removed = matches!(modification, StateModification::QueryRemoved { .. });
            if !removed && end_version.identity == IdentityVersion::default() {
                self.answered_signed_out.insert(query_id);
            } else {
                self.answered_signed_out.remove(&query_id);
            }
            match modification {
                StateModification::QueryUpdated {
                    query_id,
                    value,
                    log_lines,
                    journal: _,
                } => {
                    for log_line in log_lines.0 {
                        convex_logs!("{}", log_line);
                    }
                    self.remote_query_set
                        .insert(query_id, FunctionResult::Value(value));
                },
                StateModification::QueryFailed {
                    query_id,
                    error_message,
                    log_lines,
                    journal: _,
                    error_data,
                } => {
                    for log_line in log_lines.0 {
                        convex_logs!("{}", log_line);
                    }
                    let function_result = match error_data {
                        Some(v) => FunctionResult::ConvexError(ConvexError {
                            message: error_message,
                            data: v,
                        }),
                        None => FunctionResult::ErrorMessage(error_message),
                    };
                    self.remote_query_set.insert(query_id, function_result);
                },
                StateModification::QueryRemoved { query_id } => {
                    self.remote_query_set.remove(&query_id);
                },
            }
        }
        self.version = end_version;
        Ok(())
    }
}

/// A mutation started by
/// [`BaseConvexClient::mutation_with_optimistic_update`].
pub struct StartedMutation {
    /// Receives the mutation's result once it's reflected in query results.
    pub result_receiver: oneshot::Receiver<FunctionResult>,
    /// The query results with the optimistic update applied, if it changed
    /// any subscribed query.
    pub optimistic_results: Option<QueryResults>,
}

/// The synchronous state machine for the `ConvexClient`. It's recommended to
/// use the higher level `ConvexClient` unless you are building a framework.
///
/// This struct should be used instead of the `ConvexClient` when you want the
/// ability to build consistent client views. For example, in order to use your
/// own websocket manager or make a client compatible with another language
/// (e.g. Swift or Python).
///
/// For the latter use case, we strongly recommend you to take a look at the
/// implementation of the `ConvexClient`. The recommended pattern to use an
/// [`BaseConvexClient`] is to create a background thread to manage actions on
/// queries/mutations and incoming websocket connections, and use that to
/// advance the BaseConvexClient's state.
///
/// ## Managing Convex State
/// The main methods, [`subscribe`](Self::subscribe()),
/// [`unsubscribe`](Self::unsubscribe()), and
/// [`mutation`](Self::mutation()) directly correspond to its
/// equivalent for the external [ConvexClient].
///
/// The only different method is [`get_query`](Self::get_query()), which
/// returns the current value for a query given its query id. This method can be
/// used to synchronously request the current value, as opposed to a stream of
/// values in [`subscribe`](crate::ConvexClient::subscribe()).
///
/// **Note: these methods have the side effect of
/// adding messages to be sent to the server, so you would need to flush all
/// outgoing messages by looping on
/// [`pop_next_message`](Self::pop_next_message()) after each call of the above
/// functions.**
///
/// ## Watching for consistent updates to queries
/// To watch for consistent changes in query values, you can add the following
/// code to the background thread:
/// ```no_run
/// use convex::base_client::BaseConvexClient;
/// use convex::Value;
/// use convex_sync_types::ServerMessage;
///
/// fn on_receive_server_message(mut base_client: BaseConvexClient, msg: ServerMessage<Value>) {
///     let res = base_client.receive_message(msg).expect("Base client error");
///     if let Some(latest_result_map) = res {
///         for (subscriber_id, function_result) in latest_result_map.iter() {
///             // Notify components of the updated_value
///         }
///     }
/// }
/// ```
///
/// ## Managing Web Socket States
/// To manage websocket messages, use
/// [`receive_message`](Self::receive_message()) (for incoming messages from the
/// server) and [`pop_next_message`](Self::pop_next_message()) (for outgoing
/// messages to send to the server). **The [`BaseConvexClient`] does not
/// send these messages, so you will have to regularly monitor if there are
/// messages to be sent by calling
/// [`pop_next_message`](Self::pop_next_message()).**
///
/// Additionally, when the websocket reconnects, you should call
/// [`resend_ongoing_queries_mutations`](Self::resend_ongoing_queries_mutations()) and loop on
/// [`pop_next_message`](Self::pop_next_message()) to resend requests to the
/// Server to resubscribe to queries and perform ongoing mutations.
///
/// After writing a popped mutation or action message to the WebSocket, or
/// attempting to, call [`mark_request_sent`](Self::mark_request_sent()) with
/// its request id before calling
/// [`resend_ongoing_queries_mutations`](Self::resend_ongoing_queries_mutations()).
/// Actions that weren't marked are resent after a reconnect, so an action
/// that was written but not marked could run twice. If you can't tell whether
/// a message reached the server, mark it.
///
/// #### [`pop_next_message`](Self::pop_next_message()) should be called after the following methods:
/// - [`resend_ongoing_queries_mutations`](Self::resend_ongoing_queries_mutations())
/// - [`subscribe`](Self::unsubscribe())
/// - [`unsubscribe`](Self::unsubscribe())
/// - [`mutation`](Self::unsubscribe())
pub struct BaseConvexClient {
    state: LocalSyncState,
    remote_query_set: RemoteQuerySet,
    optimistic_query_results: OptimisticQueryResults,
    /// Set by [`BaseConvexClient::with_query_cache`].
    query_cache: Option<QueryCache>,
    /// Set by [`BaseConvexClient::with_unread_query_cache`] until
    /// `query_cache` is.
    unread_query_cache: Option<UnreadQueryCache>,
    /// Set by [`BaseConvexClient::on_query_cache_owner_change`].
    on_query_cache_owner_change: Option<Box<dyn Fn() + Send + Sync>>,
    request_manager: RequestManager,
    next_request_id: SessionRequestSeqNumber,
    /// The first request id issued after auth last changed.
    auth_changed_at: SessionRequestSeqNumber,
    outgoing_message_queue: VecDeque<ClientMessage>,
    max_observed_timestamp: Option<Timestamp>,
    /// Whether query results changed in a call that can't return them, for
    /// [`take_unpublished_results`](Self::take_unpublished_results).
    unpublished_results: bool,
    pending_auth_change: Option<PendingAuthChange>,
}

impl BaseConvexClient {
    /// Construct a new [`BaseConvexClient`].
    pub fn new() -> Self {
        let request_manager = RequestManager::new();
        let state = LocalSyncState::default();
        let remote_query_set = RemoteQuerySet::new();
        let optimistic_query_results: OptimisticQueryResults = Default::default();
        let next_request_id: SessionRequestSeqNumber = 0;

        BaseConvexClient {
            request_manager,
            state,
            remote_query_set,
            optimistic_query_results,
            query_cache: None,
            unread_query_cache: None,
            on_query_cache_owner_change: None,
            next_request_id,
            auth_changed_at: 0,
            outgoing_message_queue: VecDeque::new(),
            max_observed_timestamp: None,
            unpublished_results: false,
            pending_auth_change: None,
        }
    }

    /// Construct a [`BaseConvexClient`] that caches query results from the
    /// deployment at `deployment_url`, restoring `saved`, a
    /// [snapshot](Self::take_query_cache_snapshot()) from a previous run.
    ///
    /// Until the server sends a query's result, subscriptions to it see the
    /// restored value, marked as cached in [`QueryResults`]. Only results
    /// from the server are cached, never optimistic ones, and only for one
    /// user at a time: the restored results are shown until the app signs out
    /// or in as someone else, which deletes them. If the server rejects the
    /// user's token, they're hidden until the client fetches a token on
    /// reconnecting, and deleted only if that token is someone else's.
    ///
    /// When the user changes, the results the server sent the previous user
    /// are shown only while the server is about to replace them, which it does
    /// unless the connection is lost. Without a query cache they're shown
    /// until the server replaces them, however long that takes.
    pub fn with_query_cache(deployment_url: &str, saved: Option<&[u8]>, max_bytes: usize) -> Self {
        let mut client = Self::new();
        let mut query_cache = QueryCache::new(deployment_url, max_bytes, saved);
        query_cache.set_token(&client.state.token, false);
        client.query_cache = Some(query_cache);
        client
    }

    /// Like [`with_query_cache`](Self::with_query_cache()) when the snapshot
    /// from a previous run exists but can't be read yet. The client works
    /// without a cache until
    /// [`restore_query_cache`](Self::restore_query_cache()) passes it the
    /// snapshot.
    ///
    /// Until then
    /// [`take_query_cache_snapshot`](Self::take_query_cache_snapshot())
    /// returns `None`, so the caller doesn't save over the snapshot, unless
    /// the app signs out or in as someone else, or signs in for the first
    /// time. For a first sign-in it returns an empty snapshot owned by that
    /// user: whose results the unread snapshot holds is unknown, so a later
    /// run mustn't show them. Before saving that, load the snapshot again and,
    /// if it can be read now, pass it to `restore_query_cache` instead, which
    /// keeps its results if they're that user's.
    pub(crate) fn with_unread_query_cache(deployment_url: &str, max_bytes: usize) -> Self {
        let mut client = Self::new();
        client.unread_query_cache = Some(UnreadQueryCache::new(deployment_url, max_bytes));
        client
    }

    /// Turns the query cache on for a client created by
    /// [`with_unread_query_cache`](Self::with_unread_query_cache()), now that
    /// `saved` could be read. Does nothing if the user changed meanwhile,
    /// which turned the cache on without the snapshot.
    ///
    /// Queries still loading get their cached results, so call
    /// [`take_unpublished_results`](Self::take_unpublished_results()) after
    /// this.
    pub(crate) fn restore_query_cache(&mut self, saved: Option<&[u8]>) {
        let Some(unread) = self.unread_query_cache.take() else {
            return;
        };
        let (mut query_cache, owner_changed) = unread.read(saved);
        query_cache.set_token(&self.state.token, false);
        // Results the server has sent in this run are shown rather than
        // restored ones, and those for the current user are saved.
        let answered: BTreeSet<_> = self
            .remote_query_set
            .remote_query_set
            .keys()
            .copied()
            .collect();
        for query_id in &answered {
            if let Some(query_token) = self.state.query_token(*query_id) {
                query_cache.forget_restored(&query_token);
            }
        }
        self.query_cache = Some(query_cache);
        let version = self.remote_query_set.version;
        if version != StateVersion::initial() && version.identity >= self.state.user_since {
            self.record_cached_queries(&answered, version.ts.into());
        }
        self.unpublished_results |= self.on_query_result_changes(BTreeSet::new());
        // `UnreadQueryCache::read` deleted the snapshot's results because
        // they aren't those of the user who signed in, so they should leave
        // storage now rather than at the next periodic save.
        if let (true, Some(callback)) = (owner_changed, &self.on_query_cache_owner_change) {
            callback();
        }
    }

    /// Update state to be subscribed to a query and add subscription request to
    /// the outgoing message queue.
    ///
    /// After calling this, it is highly recommended to loop on
    /// [`pop_next_message`](Self::pop_next_message()) to flush websocket
    /// messages to the server.
    pub fn subscribe(&mut self, udf_path: UdfPath, args: BTreeMap<String, Value>) -> SubscriberId {
        let (modification, subscription) = self.state.subscribe(udf_path, args);
        if let Some(modification) = modification {
            self.outgoing_message_queue.push_back(modification);
        }
        // A new query may already have a cached value or a value set by an
        // optimistic update.
        if let Some(query_token) = self.state.query_token(subscription.0) {
            self.unpublished_results |= self.update_latest_results(BTreeSet::from([query_token]));
        }
        subscription
    }

    /// Update state to be unsubscribed to a query and add unsubscription
    /// request to the outgoing message queue.
    ///
    /// Returns the new [`QueryResults`] if this changed the result of another
    /// subscribed query, which happens when a pending optimistic update read
    /// the unsubscribed query.
    ///
    /// After calling this, it is highly recommended to loop on
    /// [`pop_next_message`](Self::pop_next_message()) to flush websocket
    /// messages to the server.
    #[must_use = "publish the returned results to subscribers"]
    pub fn unsubscribe(&mut self, subscriber_id: SubscriberId) -> Option<QueryResults> {
        let (query_token, message) = self.state.remove_subscriber(subscriber_id)?;
        self.outgoing_message_queue.push_back(message);
        // The query's server result won't be kept up to date, so it mustn't be
        // given to a later subscription to the same query.
        if !self.optimistic_query_results.has_updates() {
            self.optimistic_query_results.remove_query(&query_token);
            return None;
        }
        // Pending optimistic updates run again without it, so a value they set
        // is still there, as for a query never subscribed to. An update that
        // read this query can then set other queries differently.
        self.on_query_result_changes(BTreeSet::new())
            .then(|| self.state.latest_results.clone())
    }

    /// Return the local value of a query.
    pub fn get_query(&self, query_id: QueryId) -> Option<FunctionResult> {
        self.state.latest_results.results.get(&query_id).cloned()
    }

    /// Track mutation and add mutation request to the outgoing message queue.
    ///
    /// After calling this, it is highly recommended to loop on
    /// [`pop_next_message`](Self::pop_next_message()) to flush websocket
    /// messages to the server.
    pub fn mutation(
        &mut self,
        udf_path: UdfPath,
        args: BTreeMap<String, Value>,
    ) -> oneshot::Receiver<FunctionResult> {
        self.start_mutation(udf_path, args, None)
            .expect("INTERNAL BUG: Mutation without an optimistic update failed")
            .result_receiver
    }

    /// Like [`mutation`](Self::mutation()), but also applies an
    /// [`OptimisticUpdate`] to local query results while the mutation is in
    /// flight.
    ///
    /// The update is rolled back once the mutation's result is reflected in
    /// query results from the server, or when the mutation fails.
    ///
    /// If the update changed any subscribed query's result, the new
    /// [`QueryResults`] are returned in
    /// [`StartedMutation::optimistic_results`] so they can be published to
    /// subscribers.
    ///
    /// If the update fails (see [`OptimisticUpdate`]), its error is returned
    /// and the client is left as if this was never called: the mutation isn't
    /// sent.
    ///
    /// With a query cache, `optimistic_update` sees a query as loading until
    /// the server has sent its result, even while subscribers are shown a
    /// cached one. It runs again on the server's result, and only then do its
    /// changes to that query show.
    ///
    /// After calling this, it is highly recommended to loop on
    /// [`pop_next_message`](Self::pop_next_message()) to flush websocket
    /// messages to the server.
    pub fn mutation_with_optimistic_update(
        &mut self,
        udf_path: UdfPath,
        args: BTreeMap<String, Value>,
        optimistic_update: OptimisticUpdate,
    ) -> anyhow::Result<StartedMutation> {
        self.start_mutation(udf_path, args, Some(optimistic_update))
    }

    /// The shared body of [`mutation`](Self::mutation()) and
    /// [`mutation_with_optimistic_update`](Self::mutation_with_optimistic_update()).
    /// Only fails if `optimistic_update` does.
    pub(crate) fn start_mutation(
        &mut self,
        udf_path: UdfPath,
        args: BTreeMap<String, Value>,
        optimistic_update: Option<OptimisticUpdate>,
    ) -> anyhow::Result<StartedMutation> {
        let request_id = self.next_request_id;
        let mut optimistic_results = None;
        if let Some(update) = optimistic_update {
            let changed_query_tokens = self
                .optimistic_query_results
                .apply_optimistic_update(update, RequestId::new(request_id))?;
            if self.update_latest_results(changed_query_tokens) {
                optimistic_results = Some(self.state.latest_results.clone());
            }
        }
        self.next_request_id = request_id + 1;
        tracing::info!("Starting mutation {udf_path} with id {request_id}");
        let message = ClientMessage::Mutation {
            request_id,
            udf_path,
            args: SerializedArgs::from_args(vec![Value::Object(args).into()])
                .expect("Failed to serialize arguments"),
            component_path: None,
        };

        let result_receiver = self.request_manager.track_request(
            &message,
            RequestId::new(request_id),
            RequestType::Mutation,
        );
        self.outgoing_message_queue.push_back(message);
        Ok(StartedMutation {
            result_receiver,
            optimistic_results,
        })
    }

    /// Track action and add action request to the outgoing message queue.
    ///
    /// After calling this, it is highly recommended to loop on
    /// [`pop_next_message`](Self::pop_next_message()) to flush websocket
    /// messages to the server.
    pub fn action(
        &mut self,
        udf_path: UdfPath,
        args: BTreeMap<String, Value>,
    ) -> oneshot::Receiver<FunctionResult> {
        let request_id = self.next_request_id;
        self.next_request_id = request_id + 1;
        tracing::info!("Starting action {udf_path:?} with id {request_id:?}");
        let message = ClientMessage::Action {
            request_id,
            udf_path,
            args: SerializedArgs::from_args(vec![Value::Object(args).into()]).unwrap(),
            component_path: None,
        };

        let result_receiver = self.request_manager.track_request(
            &message,
            RequestId::new(request_id),
            RequestType::Action,
        );
        self.outgoing_message_queue.push_back(message);
        result_receiver
    }

    /// Store (or clear) an auth token fetcher callback and update auth state.
    ///
    /// When a fetcher is provided it is invoked immediately (with
    /// `force_refresh=false`) and stored for future reconnects — on each
    /// websocket reconnect the fetcher is called again with
    /// `force_refresh=true`.
    ///
    /// When `None` is passed the stored fetcher is cleared and auth is unset.
    /// If the fetcher fails, auth is unset rather than left as the previous
    /// user.
    ///
    /// Mutations and actions made before auth changes fail if the connection
    /// is lost before they complete, rather than being resent as another user.
    /// A refreshed token doesn't change auth: one whose claims are the same,
    /// apart from those such as `exp` that each refresh changes.
    ///
    /// With a query cache, signing out or in as another user deletes the
    /// cached results. A fetcher that fails keeps them, e.g. when offline.
    pub async fn set_auth_fetcher(&mut self, fetcher: Option<AuthTokenFetcher>) {
        // Only `ConvexClient`'s worker leaves an auth change pending, and it
        // calls `begin_auth_change` first, which publishes any rollback. So
        // there are no results to return here.
        let _ = self.fail_requests_made_during_pending_auth_change();
        match fetcher {
            Some(fetcher) => {
                // Auth changes only after the fetch, so dropping this future
                // mid-fetch leaves auth unchanged.
                let token = fetcher(false).await;
                self.set_auth_fetcher_with_token(fetcher, token);
            },
            None => self.change_auth(None, AuthenticationToken::None, false),
        }
    }

    /// Records that an auth change was requested now and is waiting for its
    /// token, so the change takes effect here once
    /// [`set_auth_fetcher_with_token`](Self::set_auth_fetcher_with_token)
    /// completes it: requests made in between are sent after the new token,
    /// as the new user.
    ///
    /// The caller must not pop messages or call
    /// [`resend_ongoing_queries_mutations`](Self::resend_ongoing_queries_mutations)
    /// in between, since the change is recorded as a position in the outgoing
    /// message queue.
    ///
    /// If a change is already waiting, this one replaces it at the same
    /// position, as does [`set_auth_fetcher`](Self::set_auth_fetcher).
    /// Mutations and actions made while the replaced change waited
    /// fail, because they were made for its user. Returns the new
    /// [`QueryResults`] if rolling back their optimistic updates changed any
    /// subscribed query's result.
    #[must_use = "publish the returned results to subscribers"]
    pub(crate) fn begin_auth_change(&mut self) -> Option<QueryResults> {
        let rolled_back_results = self.fail_requests_made_during_pending_auth_change();
        self.pending_auth_change.get_or_insert(PendingAuthChange {
            queue_len: self.outgoing_message_queue.len(),
            next_request_id: self.next_request_id,
        });
        rolled_back_results
    }

    /// Fails the mutations and actions made since
    /// [`begin_auth_change`](Self::begin_auth_change), if its change is still
    /// waiting for a token, and removes their messages from the outgoing
    /// queue. They were made for the user of a sign-in that is being
    /// replaced, and would otherwise be sent after the replacement's token
    /// and run as that user. Queries stay subscribed.
    ///
    /// Returns the new query results if rolling back their optimistic updates
    /// changed any.
    fn fail_requests_made_during_pending_auth_change(&mut self) -> Option<QueryResults> {
        let first = self.pending_auth_change.as_ref()?.next_request_id;
        let failed_requests = self
            .request_manager
            .fail_requests_from(RequestId::new(first), AUTH_CHANGED_ERROR);
        if failed_requests.is_empty() {
            return None;
        }
        self.outgoing_message_queue.retain(|message| {
            !matches!(
                message,
                ClientMessage::Mutation { request_id, .. }
                | ClientMessage::Action { request_id, .. } if *request_id >= first
            )
        });
        // Roll back the failed mutations' optimistic updates.
        self.on_query_result_changes(failed_requests)
            .then(|| self.state.latest_results.clone())
    }

    /// [`set_auth_fetcher`](Self::set_auth_fetcher) with the output of
    /// `fetcher(false)` already awaited.
    pub(crate) fn set_auth_fetcher_with_token(
        &mut self,
        fetcher: AuthTokenFetcher,
        token: anyhow::Result<AuthenticationToken>,
    ) {
        let fetch_failed = token.is_err();
        // Sign out rather than keep the previous user's identity.
        let token = token.unwrap_or_else(|e| {
            tracing::error!("Auth token fetcher failed: {e:?}");
            AuthenticationToken::None
        });
        self.change_auth(Some(fetcher), token, fetch_failed);
    }

    /// `fetch_failed` is whether `token` is `None` because the fetcher
    /// failed, in which case the query cache keeps its results.
    fn change_auth(
        &mut self,
        fetcher: Option<AuthTokenFetcher>,
        token: AuthenticationToken,
        fetch_failed: bool,
    ) {
        let (position, changed_at) = match self.pending_auth_change.take() {
            Some(pending) => (
                cmp::min(pending.queue_len, self.outgoing_message_queue.len()),
                pending.next_request_id,
            ),
            None => (self.outgoing_message_queue.len(), self.next_request_id),
        };
        // Requests made before `changed_at` fail if the connection is lost
        // before they complete, so they can't run as someone else. A refreshed
        // token isn't a change: the mobile SDKs set one whenever the app's
        // auth provider passes it to `onIdToken`. A failed fetch sets no
        // token, which is always a change.
        if !is_same_identity(&self.state.token, &token) {
            self.auth_changed_at = changed_at;
        }
        let message = self.state.authenticate(token);
        self.outgoing_message_queue.insert(position, message);
        self.state.auth_fetcher = fetcher;
        self.state.fetcher_generation += 1;
        let user_changes = self.state.latest_results.user_changes;
        self.update_signed_in_user(!fetch_failed);
        if self.query_cache.is_some() {
            let hidden_updates = if self.remote_query_set.hidden {
                self.previous_users_optimistic_updates()
            } else {
                BTreeSet::new()
            };
            self.unpublished_results |= self.on_query_result_changes(hidden_updates);
        }
        // Publishes a new `user_changes` even if no result changed: a
        // subscriber may still show the previous user's value for a query that
        // was already loading, e.g. after `reject_token` hid it.
        self.unpublished_results |= self.state.latest_results.user_changes != user_changes;
    }

    /// The optimistic updates of mutations made before auth last changed.
    fn previous_users_optimistic_updates(&self) -> BTreeSet<RequestId> {
        self.optimistic_query_results
            .updates_before(RequestId::new(self.auth_changed_at))
    }

    /// Pop the next message from the outgoing message queue.
    ///
    /// Note that this does not *send* the message because the Internal client
    /// has no awareness of websockets. After popping the next message, it is
    /// the caller's responsibility to actually send it.
    pub fn pop_next_message(&mut self) -> Option<ClientMessage> {
        self.outgoing_message_queue.pop_front()
    }

    /// Record that the mutation or action with `request_id` was written to the
    /// WebSocket.
    ///
    /// Call it after writing each popped mutation and action, including a
    /// write that failed partway, since part of the message may have reached
    /// the server. Skip it for a message dropped without being written.
    ///
    /// If the connection is lost, actions marked as sent fail so they aren't
    /// retried, since a retry could run them twice. Mutations, and actions not
    /// marked as sent, are retried.
    pub fn mark_request_sent(&mut self, request_id: SessionRequestSeqNumber) {
        self.request_manager.mark_sent(&RequestId::new(request_id));
    }

    fn observe_timestamp(&mut self, ts: Timestamp) {
        if let Some(max_observed_timestamp) = self.max_observed_timestamp {
            self.max_observed_timestamp = Some(cmp::max(ts, max_observed_timestamp));
        } else {
            self.max_observed_timestamp = Some(ts);
        }
    }

    /// Returns the maximum timestamp observed by the client.
    pub fn max_observed_timestamp(&self) -> Option<Timestamp> {
        self.max_observed_timestamp
    }

    /// Given a message from a Server, update the base state accordingly.
    pub fn receive_message(
        &mut self,
        message: ServerMessage,
    ) -> Result<Option<QueryResults>, ReconnectProtocolReason> {
        match message {
            ServerMessage::Transition {
                start_version,
                end_version,
                ref modifications,
                ..
            } => {
                self.observe_timestamp(end_version.ts);
                let mut modified_query_ids: BTreeSet<_> = modifications
                    .iter()
                    .filter_map(|modification| match modification {
                        StateModification::QueryUpdated { query_id, .. }
                        | StateModification::QueryFailed { query_id, .. } => Some(*query_id),
                        StateModification::QueryRemoved { .. } => None,
                    })
                    .collect();
                self.remote_query_set.transition(message)?;
                // Results sent before the server switched to a token of the
                // current user may belong to someone else, so they aren't
                // cached. They still replace restored values. Those for an
                // earlier token of the same user are cached, because the
                // server doesn't send them again if they stay the same.
                let mut previous_users_updates = BTreeSet::new();
                if end_version.identity >= self.state.user_since {
                    self.remote_query_set.hidden = false;
                    // The server has replaced the previous user's results, so
                    // the optimistic updates of their mutations stop applying
                    // too, even if the mutations are still running.
                    let latest_results = &self.state.latest_results;
                    if latest_results.user_changes_of_results != latest_results.user_changes {
                        previous_users_updates = self.previous_users_optimistic_updates();
                        // The server leaves out only the results it has already
                        // sent on this connection, so results kept from an
                        // earlier connection are still the previous user's.
                        let remote_query_set = &mut self.remote_query_set;
                        for query_id in
                            std::mem::take(&mut remote_query_set.from_earlier_connection)
                        {
                            remote_query_set.remote_query_set.remove(&query_id);
                        }
                    }
                    let latest_results = &mut self.state.latest_results;
                    latest_results.user_changes_of_results = latest_results.user_changes;
                    // After a sign-in the server reruns every query but sends
                    // only the results that changed, so results it sent
                    // before the sign-in are recorded too. Not those it sent
                    // another user: it leaves out queries that are
                    // temporarily unavailable, whose result is still theirs.
                    if start_version.identity != end_version.identity {
                        modified_query_ids.extend(&self.remote_query_set.answered_signed_out);
                    }
                    if let Some(query_cache) = &mut self.query_cache {
                        query_cache.accept_token(&self.state.token);
                    }
                    self.record_cached_queries(&modified_query_ids, end_version.ts.into());
                } else if let Some(query_cache) = &mut self.query_cache {
                    for query_id in &modified_query_ids {
                        if let Some(query_token) = self.state.query_token(*query_id) {
                            query_cache.forget_restored(&query_token);
                        }
                    }
                }
                let mut completed_requests = self
                    .request_manager
                    .remove_and_notify_completed(end_version.ts);
                completed_requests.extend(previous_users_updates);
                self.on_query_result_changes(completed_requests);
                return Ok(Some(self.state.latest_results.clone()));
            },
            ServerMessage::MutationResponse {
                request_id,
                result,
                ts,
                log_lines,
            } => {
                for log_line in log_lines.0 {
                    convex_logs!("{}", log_line);
                }

                if let Some(ts) = ts {
                    self.observe_timestamp(ts);
                }
                let request_id = RequestId::new(request_id);
                let completed = self.request_manager.update_request(
                    &request_id,
                    RequestType::Mutation,
                    result.into(),
                    ts,
                )?;
                // Failed mutations complete immediately. A successful one
                // usually completes when the transition at its timestamp
                // arrives, but it may commit at a timestamp the client has
                // already seen a transition for, since the server doesn't
                // order responses before transitions. Roll back the optimistic
                // updates of any mutations that completed now rather than on
                // the next transition.
                let completed_requests = if completed {
                    BTreeSet::from([request_id])
                } else {
                    self.request_manager
                        .remove_and_notify_completed(self.remote_query_set.version.ts)
                };
                if !completed_requests.is_empty()
                    && self.on_query_result_changes(completed_requests)
                {
                    return Ok(Some(self.state.latest_results.clone()));
                }
            },
            ServerMessage::AuthError {
                error_message,
                base_version,
                ..
            } => {
                tracing::error!(
                    "AuthError: {error_message} for identity version {base_version:?}. Restarting \
                     protocol."
                );
                // An expired token is the usual cause, since this client
                // refreshes tokens only when it reconnects, so the user's
                // cached results are kept and only hidden until the reconnect
                // fetches a token. An error for a token the client has since
                // replaced says nothing about the current one. Like
                // `onAuthError` in the JS client's authentication_manager.ts,
                // this adds one because the server reports the version it
                // stayed at.
                let rejects_current_token = base_version
                    .is_none_or(|base_version| *base_version + 1 >= *self.state.identity_version);
                if let Some(query_cache) =
                    self.query_cache.as_mut().filter(|_| rejects_current_token)
                {
                    query_cache.reject_token(&self.state.token);
                    // The caller gets an error, not the results, so they're
                    // left for `take_unpublished_results`.
                    self.unpublished_results |= self.on_query_result_changes(BTreeSet::new());
                }
                return Err(format!(
                    "AuthError: {error_message} for identity version {base_version:?}"
                ));
            },
            ServerMessage::FatalError { error_message } => {
                tracing::error!("FatalError: {error_message}. Restarting protocol.");
                return Err(format!("FatalError: {error_message}"));
            },
            ServerMessage::ActionResponse {
                request_id,
                result,
                log_lines,
            } => {
                for log_line in log_lines.0 {
                    convex_logs!("{}", log_line);
                }
                let request_id = RequestId::new(request_id);
                self.request_manager.update_request(
                    &request_id,
                    RequestType::Action,
                    result.into(),
                    None,
                )?;
            },
            ServerMessage::Ping => {
                // Do nothing
            },
            ServerMessage::TransitionChunk { .. } => {
                // The Rust client should never receive TransitionChunk messages
                // as this feature is only enabled for npm clients
                return Err("Unexpected TransitionChunk message received".to_string());
            },
        }
        Ok(None)
    }

    /// Grab a snapshot of the latest query results to all subscribed queries.
    pub fn latest_results(&self) -> &QueryResults {
        &self.state.latest_results
    }

    /// The latest query results, if they changed in a call that can't return
    /// them: [`subscribe`](Self::subscribe()) showing a cached or optimistic
    /// result, [`set_auth_fetcher`](Self::set_auth_fetcher()) taking away
    /// another user's results, or
    /// [`receive_message`](Self::receive_message()) hiding them after an auth
    /// error. Call this after such calls to notify subscribers.
    pub fn take_unpublished_results(&mut self) -> Option<QueryResults> {
        std::mem::take(&mut self.unpublished_results).then(|| self.state.latest_results.clone())
    }

    /// The forced token refresh that
    /// [`resend_ongoing_queries_mutations`](Self::resend_ongoing_queries_mutations())
    /// makes for the new connection, or `None` without an auth fetcher. A
    /// caller that keeps handling requests while the fetcher runs can await
    /// [`AuthTokenRefresh::fetched`], then pass its output to
    /// [`resend_ongoing_queries_mutations_with_token`](Self::resend_ongoing_queries_mutations_with_token()).
    pub fn refresh_auth_token(&self) -> Option<AuthTokenRefresh> {
        let fetcher = self.state.auth_fetcher.as_ref()?;
        Some(AuthTokenRefresh {
            token: fetcher(true),
            fetcher_generation: self.state.fetcher_generation,
        })
    }

    /// The token the client last authenticated with.
    pub(crate) fn auth_token(&self) -> &AuthenticationToken {
        &self.state.token
    }

    /// Whether the client has a token to authenticate with, which the server
    /// may not have accepted.
    pub(crate) fn has_auth_token(&self) -> bool {
        self.state.token != AuthenticationToken::None
    }

    /// The cached query results to save, if they changed since the last
    /// call: the newest that fit in the cache's `max_bytes`.
    ///
    /// If saving the snapshot fails, call
    /// [`query_cache_save_failed`](Self::query_cache_save_failed()), or the
    /// results stay unsaved until they next change.
    pub fn take_query_cache_snapshot(&mut self) -> Option<Vec<u8>> {
        if let Some(unread) = &mut self.unread_query_cache {
            return unread.snapshot();
        }
        self.query_cache.as_mut()?.snapshot()
    }

    /// Report that the last snapshot from
    /// [`take_query_cache_snapshot`](Self::take_query_cache_snapshot())
    /// couldn't be saved, so the next call returns a snapshot to retry with.
    pub fn query_cache_save_failed(&mut self) {
        if let Some(query_cache) = &mut self.query_cache {
            query_cache.save_failed();
        }
        if let Some(unread) = &mut self.unread_query_cache {
            unread.save_failed();
        }
    }

    /// Have `callback` called each time the query cache's user changes: the
    /// app signed out, or signed in as someone else. That deletes the
    /// previous user's cached results, so the caller should save
    /// [`take_query_cache_snapshot`](Self::take_query_cache_snapshot()) right
    /// away rather than on its usual schedule, or a process that exits first
    /// leaves them in storage. It's also called when the app signs in while
    /// the saved snapshot can't be read, for the same reason. The callback
    /// runs inside the call that changed auth, so it should only signal the
    /// code that saves.
    pub fn on_query_cache_owner_change(&mut self, callback: Box<dyn Fn() + Send + Sync>) {
        self.on_query_cache_owner_change = Some(callback);
    }

    /// The client now uses `self.state.token`. Counts in `user_changes` if the
    /// signed-in user signed out or someone else signed in, and tells the query
    /// cache. `signed_in` and the returned value are as in
    /// [`QueryCache::set_token`]. Without a query cache, this returns `false`.
    fn update_signed_in_user(&mut self, signed_in: bool) -> bool {
        let token = &self.state.token;
        if let Some(unread) = &mut self.unread_query_cache {
            if let Some(query_cache) = unread.replace_for(token, signed_in) {
                self.query_cache = Some(query_cache);
                self.unread_query_cache = None;
            }
        }
        let mut user_changed = signed_in && is_someone_else(&self.state.signed_in_token, token);
        let mut owner_changed = false;
        if let Some(query_cache) = &mut self.query_cache {
            // The cached results can be those of a user who was signed in when
            // the app last ran.
            let previous_owner_signed_in = query_cache.is_owner_signed_in();
            owner_changed = query_cache.set_token(token, signed_in);
            user_changed |= owner_changed && previous_owner_signed_in;
        }
        if signed_in {
            self.state.signed_in_token = token.clone();
        }
        let unread_snapshot_to_replace = self
            .unread_query_cache
            .as_ref()
            .is_some_and(UnreadQueryCache::has_snapshot);
        if let (true, Some(callback)) = (
            owner_changed || unread_snapshot_to_replace,
            &self.on_query_cache_owner_change,
        ) {
            callback();
        }
        if user_changed {
            let latest_results = &mut self.state.latest_results;
            latest_results.user_changes += 1;
            // The results are from the previous connection, and the client may
            // stay disconnected for long, so they aren't shown until the server
            // replaces them.
            if self.query_cache.is_some()
                && self.remote_query_set.version == StateVersion::initial()
            {
                self.remote_query_set.remote_query_set.clear();
                self.remote_query_set.hidden = true;
            }
            // The caller drops the previous user's optimistic updates too, so
            // any result shown from here on is the current user's.
            if self.remote_query_set.hidden {
                latest_results.user_changes_of_results = latest_results.user_changes;
            }
        }
        owner_changed
    }

    /// Whether the query cache has restored results to show.
    fn has_restored_results(&self) -> bool {
        self.query_cache
            .as_ref()
            .is_some_and(QueryCache::has_restored)
    }

    fn record_cached_queries(&mut self, query_ids: &BTreeSet<QueryId>, ts: u64) {
        let Some(query_cache) = &mut self.query_cache else {
            return;
        };
        for query_id in query_ids {
            let Some(query_token) = self.state.query_token(*query_id) else {
                continue;
            };
            let Some(local_query) = self.state.query_set.get(&query_token) else {
                continue;
            };
            match self.remote_query_set.remote_query_set.get(query_id) {
                Some(FunctionResult::Value(value)) => query_cache.record(
                    &query_token,
                    &local_query.canonicalized_udf_path.to_string(),
                    &local_query.args,
                    value,
                    ts,
                ),
                _ => query_cache.remove(&query_token),
            }
        }
    }

    /// Called by the client's worker as soon as the WebSocket connection is
    /// lost, before it waits for the auth fetcher to refresh the token for the
    /// next connection, which can take as long as the network does.
    ///
    /// The server sends nothing more on the lost connection, so the client
    /// counts as disconnected, as before the server's first transition. With a
    /// query cache, results the server sent a previous user are taken away
    /// now, because the server won't replace them before the client has
    /// reconnected. The new results are left for
    /// [`take_unpublished_results`](Self::take_unpublished_results).
    pub(crate) fn connection_lost(&mut self) {
        self.remote_query_set.version = StateVersion::initial();
        let latest_results = &mut self.state.latest_results;
        if self.query_cache.is_none()
            || latest_results.user_changes_of_results == latest_results.user_changes
        {
            return;
        }
        latest_results.user_changes_of_results = latest_results.user_changes;
        self.remote_query_set.remote_query_set.clear();
        let previous_users_updates = self.previous_users_optimistic_updates();
        self.unpublished_results |= self.on_query_result_changes(previous_users_updates);
    }

    /// Resend all subscribed queries and ongoing mutations. Should be used once
    /// the websocket closes and reconnects. If an auth fetcher is set, it
    /// first fetches a fresh token for the new connection.
    ///
    /// Returns the new [`QueryResults`] to publish if rolling back the
    /// optimistic updates of mutations that failed instead of being resent
    /// changed any subscribed query's result, or if the fresh token is for a
    /// different user than the results were.
    #[must_use = "publish the returned results to subscribers"]
    pub async fn resend_ongoing_queries_mutations(&mut self) -> Option<QueryResults> {
        let refreshed = match self.refresh_auth_token() {
            Some(refresh) => Some(refresh.fetched().await),
            None => None,
        };
        self.resend_ongoing_queries_mutations_with_token(refreshed)
    }

    /// [`resend_ongoing_queries_mutations`](Self::resend_ongoing_queries_mutations())
    /// with the output of [`refresh_auth_token`](Self::refresh_auth_token())
    /// already awaited. If the refresh failed, or the auth fetcher was
    /// replaced after the refresh started, the new connection uses the
    /// current token.
    #[must_use = "publish the returned results to subscribers"]
    pub fn resend_ongoing_queries_mutations_with_token(
        &mut self,
        refreshed: Option<RefreshedAuthToken>,
    ) -> Option<QueryResults> {
        // Clear any stale messages from the queue. During reconnection
        // retries, messages can accumulate from previous failed attempts
        // or from subscription changes made while disconnected. Since
        // restart() rebuilds the full query set and resets version
        // numbers, any pre-existing messages would have stale versions
        // that conflict with the fresh restart messages.
        self.outgoing_message_queue.clear();

        let previous_token = self.state.token.clone();
        let (state_restart_messages, token_fetched) = self.state.restart(refreshed);
        // The fetcher can return someone else's token, e.g. after the user
        // signed out in another app sharing the auth session. The user's
        // pending requests then fail rather than run as someone else.
        if is_someone_else(&previous_token, &self.state.token) {
            self.auth_changed_at = self.next_request_id;
        }
        let (mut ongoing_mutation_messages, mut dropped_updates) = self
            .request_manager
            .restart(RequestId::new(self.auth_changed_at));

        // Only a fetch that succeeded counts as signing in, as in
        // `set_auth_fetcher`. Whether `set_token` changed which restored
        // values subscribers are shown: it deleted the previous owner's, or
        // brought back the ones `reject_token` hid.
        let mut restored_values_changed = false;
        let user_changes = self.state.latest_results.user_changes;
        if let Some(token_fetched) = token_fetched {
            let had_restored = self.has_restored_results();
            let owner_changed = self.update_signed_in_user(token_fetched);
            restored_values_changed = owner_changed || self.has_restored_results() != had_restored;
        }
        let mut user_changed = self.state.latest_results.user_changes != user_changes;
        if self.query_cache.is_some() {
            // The user changed on the connection that was lost, so the server
            // is no longer about to replace the previous user's results.
            let latest_results = &mut self.state.latest_results;
            if latest_results.user_changes_of_results != latest_results.user_changes {
                latest_results.user_changes_of_results = latest_results.user_changes;
                self.remote_query_set.remote_query_set.clear();
                user_changed = true;
            }
            if user_changed {
                dropped_updates.extend(self.previous_users_optimistic_updates());
            }
        }
        let hidden = self.remote_query_set.hidden;
        let state = &self.state;
        self.remote_query_set
            .restart(|query_id| !hidden && state.query_token(query_id).is_some());
        // Roll back the optimistic updates of mutations that failed rather
        // than being resent.
        let results_changed =
            (!dropped_updates.is_empty() || restored_values_changed || user_changed)
                && self.on_query_result_changes(dropped_updates);
        // As in `change_auth`, a new `user_changes` is published even if no
        // result changed.
        let new_results =
            (results_changed || user_changed).then(|| self.state.latest_results.clone());
        for state_restart_message in state_restart_messages {
            self.outgoing_message_queue.push_back(state_restart_message);
        }
        self.outgoing_message_queue
            .append(&mut ongoing_mutation_messages);
        new_results
    }

    /// Recompute local query results from the server's results and the
    /// optimistic updates that are still pending, dropping the updates of
    /// `completed_requests`.
    ///
    /// Returns whether any subscribed query's result changed.
    fn on_query_result_changes(&mut self, completed_requests: BTreeSet<RequestId>) -> bool {
        let mut query_token_to_value = QueryResultsMap::new();
        for (query_id, result) in self.remote_query_set.shown_results() {
            // It's possible that we've already unsubscribed to this query but
            // the server hasn't learned about that yet. If so, ignore this one.
            let Some(query_token) = self.state.query_token(*query_id) else {
                continue;
            };
            let local_query = self
                .state
                .query_set
                .get(&query_token)
                .expect("INTERNAL BUG: Query token exists, but not query.");
            query_token_to_value.insert(
                query_token,
                Query {
                    result: Some(result.clone()),
                    udf_path: local_query.canonicalized_udf_path.clone(),
                    args: local_query.args.clone(),
                },
            );
        }
        let mut changed_query_tokens = self
            .optimistic_query_results
            .ingest_query_results_from_server(query_token_to_value, &completed_requests);
        // Which restored values are shown can change without a new result,
        // e.g. when someone else signs in.
        if self.query_cache.is_some() {
            changed_query_tokens.extend(self.state.query_set.keys().cloned());
        }
        self.update_latest_results(changed_query_tokens)
    }

    /// Copy the local results of the given queries into `latest_results`,
    /// skipping queries without subscribers.
    ///
    /// Returns whether any subscribed query's result changed.
    fn update_latest_results(&mut self, changed_query_tokens: BTreeSet<QueryToken>) -> bool {
        let mut changed = false;
        for query_token in changed_query_tokens {
            let Some(local_query) = self.state.query_set.get(&query_token) else {
                continue;
            };
            let query_id = local_query.id;
            // A value restored from the query cache is shown until the server
            // sends the query's result. Optimistic updates don't see it, so
            // the value they set for this query may be missing its data, e.g.
            // a list with only the new item.
            let restored = self
                .query_cache
                .as_ref()
                .and_then(|query_cache| query_cache.restored_value(&query_token));
            let (result, cached_server_ts) = match restored {
                Some((value, server_ts)) => {
                    (Some(FunctionResult::Value(value.clone())), Some(server_ts))
                },
                // `reject_token` hid the restored value. An optimistic update
                // didn't see it either, so the query is loading.
                None if self
                    .query_cache
                    .as_ref()
                    .is_some_and(|cache| cache.is_restored_value_hidden(&query_token)) =>
                {
                    (None, None)
                },
                None => (
                    self.optimistic_query_results.query_result(&query_token),
                    None,
                ),
            };
            if self.state.latest_results.results.get(&query_id) == result.as_ref()
                && self.state.latest_results.cached.get(&query_id) == cached_server_ts.as_ref()
            {
                continue;
            }
            let latest_results = &mut self.state.latest_results;
            match result {
                Some(result) => latest_results.results.insert(query_id, result),
                None => latest_results.results.remove(&query_id),
            };
            match cached_server_ts {
                Some(server_ts) => latest_results.cached.insert(query_id, server_ts),
                None => latest_results.cached.remove(&query_id),
            };
            changed = true;
        }
        changed
    }
}

/// Macro used for piping UDF logs to a custom formatter that exposes
/// just the log content, without any additional Rust metadata.
#[macro_export]
macro_rules! convex_logs {
    (target: $target:expr, $($arg:tt)+) => {
        tracing::event!(target: "convex_logs", tracing::Level::DEBUG, $($arg)+);
        // Additional custom behavior can be added here
    };
    ($($arg:tt)+) => {
        tracing::event!(target: "convex_logs", tracing::Level::DEBUG, $($arg)+);
        // Additional custom behavior can be added here
    };
}

#[cfg(test)]
mod tests {
    use std::{
        str::FromStr,
        sync::{
            atomic::{
                AtomicUsize,
                Ordering,
            },
            Arc,
            Mutex,
        },
    };

    use convex_sync_types::{
        types::ErrorPayload,
        AuthenticationToken,
        ClientMessage,
        LogLinesMessage,
        QuerySetVersion,
        UdfPath,
    };
    use futures::FutureExt;
    use maplit::btreemap;

    use super::*;

    /// Simulates the server-side version tracking from
    /// `sync::state::SyncState::modify_query_set`. Returns Err with the
    /// same message the server produces when versions don't match.
    fn simulate_server_version_check(messages: &[ClientMessage]) -> Result<(), String> {
        let mut query_set_version = QuerySetVersion::default();
        for msg in messages {
            if let ClientMessage::ModifyQuerySet {
                base_version,
                new_version,
                ..
            } = msg
            {
                if *base_version != query_set_version {
                    return Err(format!(
                        "Base version {base_version} passed up doesn't match the current version \
                         {query_set_version}"
                    ));
                }
                query_set_version = *new_version;
            }
        }
        Ok(())
    }

    /// A reconnect fails an action that was marked sent, since the server may
    /// have run it, and resends an action that was popped but never marked.
    #[tokio::test]
    async fn test_reconnect_fails_sent_actions_and_resends_unsent_ones() {
        // `BaseConvexClient` has no WebSocket of its own. Its caller pops each
        // message, writes it to the WebSocket, and calls
        // `resend_ongoing_queries_mutations` after reconnecting. This test
        // plays the caller: popping a message stands in for handing it to the
        // WebSocket.
        let mut client = BaseConvexClient::new();
        let mut sent = client.action("email:send".parse().unwrap(), BTreeMap::new());
        let Some(ClientMessage::Action { request_id, .. }) = client.pop_next_message() else {
            panic!("expected an action message");
        };
        client.mark_request_sent(request_id);
        // This one is popped but its send fails, so it never reaches the
        // server.
        let mut unsent = client.action("email:send".parse().unwrap(), BTreeMap::new());
        let Some(unsent_message @ ClientMessage::Action { .. }) = client.pop_next_message() else {
            panic!("expected an action message");
        };

        // The connection drops and the caller reconnects.
        let _ = client.resend_ongoing_queries_mutations().await;
        assert_eq!(
            sent.try_recv().unwrap(),
            FunctionResult::ErrorMessage("Connection lost while action was in flight".into())
        );
        assert!(unsent.try_recv().is_err());
        let mut resent = vec![];
        while let Some(message) = client.pop_next_message() {
            if matches!(message, ClientMessage::Action { .. }) {
                resent.push(message);
            }
        }
        assert_eq!(resent, vec![unsent_message]);
    }

    /// Reproduces the bug where repeated reconnection attempts accumulate
    /// stale messages in the outgoing queue, causing the server to reject
    /// messages with "Base version 0 passed up doesn't match the current
    /// version 1".
    ///
    /// In the real client, this happens when `communicate()` is interrupted
    /// by a `ProtocolResponse::Failure` mid-drain (e.g. the WebSocket
    /// connection attempt fails). The first message is popped and sent to
    /// the WebSocket worker channel, but remaining messages stay in the
    /// queue. When `resend_ongoing_queries_mutations()` appends fresh
    /// restart messages, the stale leftovers cause version conflicts.
    #[tokio::test]
    async fn test_reconnect_does_not_send_duplicate_version_messages() {
        let mut client = BaseConvexClient::new();

        // Authenticated client with one active subscription.
        client
            .set_auth_fetcher(Some(Box::new(|_force_refetch| {
                Box::pin(async { Ok(AuthenticationToken::User("test-token".into())) })
            })))
            .await;
        let udf = UdfPath::from_str("some:query").unwrap();
        client.subscribe(udf, btreemap! {});

        // Drain initial messages (successfully sent while connected).
        while client.pop_next_message().is_some() {}

        // --- Connection drops, first reconnect attempt ---
        let _ = client.resend_ongoing_queries_mutations().await;

        // Simulate partial drain: the first message (Authenticate) was
        // popped and handed to the WebSocket layer, but the connection
        // failed before the second message (ModifyQuerySet) could be sent.
        let _ = client.pop_next_message();

        // --- Connection still down, second reconnect attempt ---
        let _ = client.resend_ongoing_queries_mutations().await;

        // Connection finally succeeds — all queued messages are flushed.
        let mut messages = vec![];
        while let Some(msg) = client.pop_next_message() {
            messages.push(msg);
        }

        // The server tracks query set versions sequentially and rejects
        // any message whose base_version doesn't match its current state
        // (sync::state::SyncState::modify_query_set). Without the fix,
        // the stale ModifyQuerySet{base_version:0} from the first attempt
        // is still in the queue, followed by the second attempt's
        // ModifyQuerySet{base_version:0}.
        simulate_server_version_check(&messages)
            .expect("Server would reject these messages with a FatalError");
    }

    fn auth_callback(token: &'static str, refresh_fails: bool) -> Option<AuthTokenFetcher> {
        Some(Box::new(move |force_refetch| {
            Box::pin(async move {
                anyhow::ensure!(!(force_refetch && refresh_fails), "offline");
                Ok(AuthenticationToken::User(token.into()))
            })
        }))
    }

    fn drain(client: &mut BaseConvexClient) -> Vec<ClientMessage> {
        std::iter::from_fn(|| client.pop_next_message()).collect()
    }

    #[tokio::test]
    async fn test_failed_auth_fetcher_signs_out() {
        let mut client = BaseConvexClient::new();
        client.set_auth_fetcher(auth_callback("alice", false)).await;
        drain(&mut client);
        client
            .set_auth_fetcher(Some(Box::new(|_| {
                Box::pin(async { anyhow::bail!("offline") })
            })))
            .await;
        // The client doesn't stay authenticated as alice.
        assert!(matches!(
            drain(&mut client).as_slice(),
            [ClientMessage::Authenticate {
                token: AuthenticationToken::None,
                ..
            }]
        ));
    }

    #[tokio::test]
    async fn test_reconnect_fails_requests_made_before_auth_changed() {
        let mut client = BaseConvexClient::new();
        client.set_auth_fetcher(auth_callback("alice", false)).await;
        let mut alices = client.mutation("messages:send".parse().unwrap(), btreemap! {});
        client.set_auth_fetcher(auth_callback("bob", false)).await;
        let mut bobs = client.mutation("messages:send".parse().unwrap(), btreemap! {});

        let _ = client.resend_ongoing_queries_mutations().await;
        assert_eq!(
            alices.try_recv().unwrap(),
            FunctionResult::ErrorMessage(
                "Authentication changed before the request completed".into()
            )
        );
        assert!(bobs.try_recv().is_err());
        // Only bob's mutation is resent, after authenticating as bob.
        assert!(matches!(
            drain(&mut client).as_slice(),
            [
                ClientMessage::Authenticate { token: AuthenticationToken::User(bob), .. },
                ClientMessage::ModifyQuerySet { .. },
                ClientMessage::Mutation { request_id: 1, .. },
            ] if bob == "bob"
        ));
    }

    /// A fetcher that always returns a JWT with `claims`.
    fn fetcher_with_claims(claims: serde_json::Value) -> Option<AuthTokenFetcher> {
        let token = jwt_with_claims(claims);
        Some(Box::new(move |_| {
            let token = token.clone();
            Box::pin(async move { Ok(token) })
        }))
    }

    #[tokio::test]
    async fn test_a_refreshed_token_keeps_pending_requests() {
        let alice = |exp: i64, organization: &str| {
            fetcher_with_claims(json!({
                "iss": "https://auth.example.com",
                "sub": "alice",
                "exp": exp,
                "org_id": organization,
            }))
        };
        let mut client = BaseConvexClient::new();
        client.set_auth_fetcher(alice(1, "acme")).await;
        let mut result = client.mutation("messages:send".parse().unwrap(), btreemap! {});
        // The app's auth provider refreshed her token, and the app set it.
        client.set_auth_fetcher(alice(2, "acme")).await;
        let _ = client.resend_ongoing_queries_mutations().await;
        assert!(result.try_recv().is_err());
        assert!(matches!(
            drain(&mut client).last(),
            Some(ClientMessage::Mutation { request_id: 0, .. })
        ));

        // She switches organization, so the mutation would change the data of
        // the wrong one.
        client.set_auth_fetcher(alice(3, "initech")).await;
        let _ = client.resend_ongoing_queries_mutations().await;
        assert_eq!(
            result.try_recv().unwrap(),
            FunctionResult::ErrorMessage(AUTH_CHANGED_ERROR.into())
        );
    }

    #[tokio::test]
    async fn test_a_failed_first_fetch_fails_requests_made_before_it() {
        let mut client = BaseConvexClient::new();
        let mut result = client.mutation("messages:send".parse().unwrap(), btreemap! {});
        // Nobody is signed in before or after this, but the reconnect then
        // fetches bob's token.
        client
            .set_auth_fetcher(fetcher_refreshing_to(None, "bob"))
            .await;
        let _ = client.resend_ongoing_queries_mutations().await;
        assert_eq!(
            result.try_recv().unwrap(),
            FunctionResult::ErrorMessage(AUTH_CHANGED_ERROR.into())
        );
    }

    /// A fetcher that returns no token until it's asked to refresh, and then
    /// `user`'s, like an auth provider that has none stored yet.
    fn token_only_when_refreshed(user: &str) -> Option<AuthTokenFetcher> {
        let token = jwt(user);
        Some(Box::new(move |force_refresh| {
            let token = if force_refresh {
                token.clone()
            } else {
                AuthenticationToken::None
            };
            Box::pin(async move { Ok(token) })
        }))
    }

    #[tokio::test]
    async fn test_requests_made_without_a_token_fail_when_auth_changes() {
        // Alice signs in, but the client gets no token for her yet, because the
        // device is offline or her auth provider has none stored.
        let alices_fetchers: [fn() -> Option<AuthTokenFetcher>; 2] = [
            || fetcher_refreshing_to(None, "alice"),
            || token_only_when_refreshed("alice"),
        ];
        // She signs out, or bob signs in the same way.
        let next_fetchers: [fn() -> Option<AuthTokenFetcher>; 2] =
            [|| None, || token_only_when_refreshed("bob")];
        for alices_fetcher in alices_fetchers {
            for next_fetcher in next_fetchers {
                let mut client = BaseConvexClient::new();
                client.set_auth_fetcher(alices_fetcher()).await;
                let mut result = client.mutation("messages:send".parse().unwrap(), btreemap! {});
                client.set_auth_fetcher(next_fetcher()).await;
                let _ = client.resend_ongoing_queries_mutations().await;
                assert_eq!(
                    result.try_recv().unwrap(),
                    FunctionResult::ErrorMessage(AUTH_CHANGED_ERROR.into())
                );
            }
        }
    }

    #[tokio::test]
    async fn test_reconnecting_as_someone_else_fails_pending_requests() {
        let mut client = BaseConvexClient::new();
        client
            .set_auth_fetcher(fetcher_refreshing_to(Some("alice"), "bob"))
            .await;
        let mut alices = client.mutation("messages:send".parse().unwrap(), btreemap! {});
        let _ = client.resend_ongoing_queries_mutations().await;
        assert_eq!(
            alices.try_recv().unwrap(),
            FunctionResult::ErrorMessage(AUTH_CHANGED_ERROR.into())
        );
        // A later reconnect as bob keeps his.
        let mut bobs = client.mutation("messages:send".parse().unwrap(), btreemap! {});
        let _ = client.resend_ongoing_queries_mutations().await;
        assert!(bobs.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_requests_made_after_a_failed_fetch_are_sent_once_it_succeeds() {
        let mut client = BaseConvexClient::new();
        // Bob signs in while offline, and his token is fetched on reconnect.
        client
            .set_auth_fetcher(fetcher_refreshing_to(None, "bob"))
            .await;
        let mut result = client.mutation("messages:send".parse().unwrap(), btreemap! {});
        let _ = client.resend_ongoing_queries_mutations().await;
        assert!(result.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_reconnect_ignores_a_token_refreshed_by_a_replaced_fetcher() {
        let mut client = BaseConvexClient::new();
        client.set_auth_fetcher(auth_callback("alice", false)).await;
        let refresh = client.refresh_auth_token().unwrap();
        // Bob signs in while alice's fetcher refreshes her token.
        client.set_auth_fetcher(auth_callback("bob", false)).await;
        let refreshed = refresh.fetched().await;

        let _ = client.resend_ongoing_queries_mutations_with_token(Some(refreshed));
        assert!(matches!(
            drain(&mut client).as_slice(),
            [
                ClientMessage::Authenticate { token: AuthenticationToken::User(bob), .. },
                ClientMessage::ModifyQuerySet { .. },
            ] if bob == "bob"
        ));
    }

    #[tokio::test]
    async fn test_auth_change_takes_effect_where_it_began() {
        let mut client = BaseConvexClient::new();
        let _before = client.mutation("messages:send".parse().unwrap(), btreemap! {});
        let _ = client.begin_auth_change();
        let mut during = client.mutation("messages:send".parse().unwrap(), btreemap! {});
        let Some(alice) = auth_callback("alice", false) else {
            unreachable!()
        };
        client.set_auth_fetcher_with_token(alice, Ok(AuthenticationToken::User("alice".into())));
        // The mutation made while the token was fetched is sent as alice.
        assert!(matches!(
            drain(&mut client).as_slice(),
            [
                ClientMessage::Mutation { request_id: 0, .. },
                ClientMessage::Authenticate { .. },
                ClientMessage::Mutation { request_id: 1, .. },
            ]
        ));

        // It was made as alice, so a reconnect resends it and fails only the
        // mutation made before she signed in.
        let _ = client.resend_ongoing_queries_mutations().await;
        assert!(during.try_recv().is_err());
        assert!(matches!(
            drain(&mut client).as_slice(),
            [
                ClientMessage::Authenticate { .. },
                ClientMessage::ModifyQuerySet { .. },
                ClientMessage::Mutation { request_id: 1, .. },
            ]
        ));
    }

    #[tokio::test]
    async fn test_dropping_set_auth_fetcher_mid_fetch_leaves_auth_unchanged() {
        let mut client = BaseConvexClient::new();
        client.set_auth_fetcher(auth_callback("alice", false)).await;
        let mut result = client.mutation("messages:send".parse().unwrap(), btreemap! {});
        let never: AuthTokenFetcher =
            Box::new(|_| Box::pin(std::future::pending::<anyhow::Result<AuthenticationToken>>()));
        assert!(client
            .set_auth_fetcher(Some(never))
            .now_or_never()
            .is_none());

        let _ = client.resend_ongoing_queries_mutations().await;
        assert!(result.try_recv().is_err());
        // Alice's mutation is resent as alice.
        assert!(matches!(
            drain(&mut client).as_slice(),
            [
                ClientMessage::Authenticate { token: AuthenticationToken::User(alice), .. },
                ClientMessage::ModifyQuerySet { .. },
                ClientMessage::Mutation { request_id: 0, .. },
            ] if alice == "alice"
        ));
    }

    #[tokio::test]
    async fn test_reconnect_uses_the_cached_token_if_refreshing_fails() {
        let mut client = BaseConvexClient::new();
        client.set_auth_fetcher(auth_callback("alice", true)).await;
        let mut result = client.mutation("messages:send".parse().unwrap(), btreemap! {});

        let _ = client.resend_ongoing_queries_mutations().await;
        assert!(result.try_recv().is_err());
        // The mutation is resent as alice, not without auth.
        assert!(matches!(
            drain(&mut client).as_slice(),
            [
                ClientMessage::Authenticate { token: AuthenticationToken::User(alice), .. },
                ClientMessage::ModifyQuerySet { .. },
                ClientMessage::Mutation { .. },
            ] if alice == "alice"
        ));
    }

    #[tokio::test]
    async fn test_reconnect_path_requests_refreshed_token() {
        let mut client = BaseConvexClient::new();

        // Authenticated client with one active subscription.
        client
            .set_auth_fetcher(Some(Box::new(|force_refetch| {
                Box::pin(async move {
                    if force_refetch {
                        // A fake refreshed token.
                        Ok(AuthenticationToken::User("refetched-token".into()))
                    } else {
                        Ok(AuthenticationToken::User("original-token".into()))
                    }
                })
            })))
            .await;
        let udf = UdfPath::from_str("some:query").unwrap();
        client.subscribe(udf, btreemap! {});

        // Drain initial messages (successfully sent while connected).
        while client.pop_next_message().is_some() {}

        // --- Connection drops, reconnect attempt ---
        let _ = client.resend_ongoing_queries_mutations().await;

        // A fresh authentication attempt should have been initiated, with a new token.
        assert_eq!(
            client
                .pop_next_message()
                .expect("Expected an authentication message."),
            ClientMessage::Authenticate {
                base_version: IdentityVersion::default(),
                token: AuthenticationToken::User("refetched-token".into()),
            }
        );
    }

    fn drain_add_message(client: &mut BaseConvexClient) -> QueryId {
        match client.pop_next_message() {
            Some(ClientMessage::ModifyQuerySet { modifications, .. }) => {
                let [QuerySetModification::Add(query)] = modifications.as_slice() else {
                    panic!("expected a single add modification, got {modifications:?}");
                };
                query.query_id
            },
            other => panic!("expected add query message, got {other:?}"),
        }
    }

    fn drain_remove_message(client: &mut BaseConvexClient) -> QueryId {
        match client.pop_next_message() {
            Some(ClientMessage::ModifyQuerySet { modifications, .. }) => {
                let [QuerySetModification::Remove { query_id }] = modifications.as_slice() else {
                    panic!("expected a single remove modification, got {modifications:?}");
                };
                *query_id
            },
            other => panic!("expected remove query message, got {other:?}"),
        }
    }

    fn apply_query_update(
        client: &mut BaseConvexClient,
        version: &mut StateVersion,
        query_id: QueryId,
        value: Value,
    ) {
        let end_version = StateVersion {
            ts: version.ts.succ().expect("timestamp overflow in test"),
            ..*version
        };
        let transition = ServerMessage::Transition {
            start_version: *version,
            end_version,
            modifications: vec![StateModification::QueryUpdated {
                query_id,
                value,
                log_lines: LogLinesMessage(vec![]),
                journal: None,
            }],
            client_clock_skew: None,
            server_ts: None,
        };

        let latest_results = client
            .receive_message(transition)
            .expect("transition should be accepted");
        assert!(
            latest_results.is_some(),
            "query update should publish results"
        );
        *version = end_version;
    }

    #[test]
    fn test_final_unsubscribe_removes_cached_query_result() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        // Add a subscriber.
        let subscriber_id = client.subscribe("getValue1".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        assert!(client.pop_next_message().is_none());

        apply_query_update(&mut client, &mut version, query_id, 10.into());
        assert!(client.state.latest_results.results.contains_key(&query_id));
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(10.into()))
        );

        let _ = client.unsubscribe(subscriber_id);

        assert_eq!(drain_remove_message(&mut client), query_id);
        assert!(client.pop_next_message().is_none());

        // The latest_results are gone since there are no more subscribers.
        assert!(client.state.latest_results.subscribers.is_empty());
        assert!(!client.state.latest_results.results.contains_key(&query_id));
    }

    #[test]
    fn test_cached_query_result_persists_while_subscribers_exist() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        // Add two subscribers.
        let subscriber_a = client.subscribe("getValue1".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        let subscriber_b = client.subscribe("getValue1".parse().unwrap(), BTreeMap::new());
        assert!(client.pop_next_message().is_none());

        apply_query_update(&mut client, &mut version, query_id, 10.into());

        // The first subscriber drops.
        let _ = client.unsubscribe(subscriber_a);

        assert!(client.pop_next_message().is_none());

        // The latest_results persist since a subscriber still exists.
        assert!(client.state.latest_results.results.contains_key(&query_id));
        assert_eq!(
            client.latest_results().get(&subscriber_b),
            Some(&FunctionResult::Value(10.into()))
        );
    }

    fn increment_counter(store: &mut OptimisticLocalStore) -> anyhow::Result<()> {
        let path: UdfPath = "counter:get".parse().unwrap();
        let args = BTreeMap::new();
        if let Some(&Value::Float64(count)) = store.get_query(&path, &args) {
            store.set_query(&path, &args, Some((count + 1.0).into()));
        }
        Ok(())
    }

    fn drain_mutation_message(client: &mut BaseConvexClient) -> SessionRequestSeqNumber {
        match client.pop_next_message() {
            Some(ClientMessage::Mutation { request_id, .. }) => request_id,
            other => panic!("expected mutation message, got {other:?}"),
        }
    }

    #[test]
    fn test_optimistic_update_rolls_back_when_mutation_is_reflected() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        let subscriber_id = client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());

        let StartedMutation {
            mut result_receiver,
            optimistic_results,
        } = client
            .mutation_with_optimistic_update(
                "counter:increment".parse().unwrap(),
                BTreeMap::new(),
                Box::new(increment_counter),
            )
            .unwrap();
        let request_id = drain_mutation_message(&mut client);
        assert_eq!(
            optimistic_results.unwrap().get(&subscriber_id),
            Some(&FunctionResult::Value(2.0.into()))
        );
        assert_eq!(
            client.get_query(query_id),
            Some(FunctionResult::Value(2.0.into()))
        );

        // Another client's change arrives while the mutation is in flight, so
        // the update is replayed on top of it.
        apply_query_update(&mut client, &mut version, query_id, 10.0.into());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(11.0.into()))
        );

        // The mutation commits, but its result isn't reflected in queries yet.
        let mutation_ts = version.ts.succ().unwrap();
        let response = client
            .receive_message(ServerMessage::MutationResponse {
                request_id,
                result: Ok(Value::Null),
                ts: Some(mutation_ts),
                log_lines: LogLinesMessage(vec![]),
            })
            .unwrap();
        assert!(response.is_none());
        assert!(result_receiver.try_recv().is_err());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(11.0.into()))
        );

        // The transition that includes the mutation drops the optimistic
        // update.
        apply_query_update(&mut client, &mut version, query_id, 11.0.into());
        assert_eq!(
            result_receiver.try_recv().unwrap(),
            FunctionResult::Value(Value::Null)
        );
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(11.0.into()))
        );
        apply_query_update(&mut client, &mut version, query_id, 20.0.into());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(20.0.into()))
        );
    }

    #[test]
    fn test_optimistic_update_rolls_back_when_mutation_fails() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        let subscriber_id = client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());

        let StartedMutation {
            mut result_receiver,
            ..
        } = client
            .mutation_with_optimistic_update(
                "counter:increment".parse().unwrap(),
                BTreeMap::new(),
                Box::new(increment_counter),
            )
            .unwrap();
        let request_id = drain_mutation_message(&mut client);

        let rolled_back = client
            .receive_message(ServerMessage::MutationResponse {
                request_id,
                result: Err(ErrorPayload::ErrorData {
                    message: "nope".into(),
                    data: Value::Null,
                }),
                ts: None,
                log_lines: LogLinesMessage(vec![]),
            })
            .unwrap()
            .expect("rolling back should publish results");
        assert_eq!(
            rolled_back.get(&subscriber_id),
            Some(&FunctionResult::Value(1.0.into()))
        );
        assert!(matches!(
            result_receiver.try_recv(),
            Ok(FunctionResult::ConvexError(_))
        ));
    }

    #[tokio::test]
    async fn test_optimistic_update_rolls_back_when_mutation_fails_on_reconnect() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        let subscriber_id = client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());

        let StartedMutation {
            mut result_receiver,
            ..
        } = client
            .mutation_with_optimistic_update(
                "counter:increment".parse().unwrap(),
                BTreeMap::new(),
                Box::new(increment_counter),
            )
            .unwrap();
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(2.0.into()))
        );

        // Bob signs in before the mutation completes, so it fails on reconnect.
        client.set_auth_fetcher(auth_callback("bob", false)).await;
        let results = client.resend_ongoing_queries_mutations().await;
        assert!(matches!(
            result_receiver.try_recv(),
            Ok(FunctionResult::ErrorMessage(_))
        ));
        // The rollback is reported for subscribers.
        let results = results.expect("results changed");
        assert_eq!(
            results.get(&subscriber_id),
            Some(&FunctionResult::Value(1.0.into()))
        );
    }

    #[test]
    fn test_new_subscription_sees_optimistic_value() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());
        let StartedMutation {
            optimistic_results, ..
        } = client
            .mutation_with_optimistic_update(
                "messages:send".parse().unwrap(),
                BTreeMap::new(),
                Box::new(|store| {
                    store.set_query(
                        &"messages:list".parse().unwrap(),
                        &BTreeMap::new(),
                        Some(Value::Array(vec!["hi".into()])),
                    );
                    Ok(())
                }),
            )
            .unwrap();
        // No subscribed query changed.
        assert!(optimistic_results.is_none());

        let subscriber_id = client.subscribe("messages:list".parse().unwrap(), BTreeMap::new());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(Value::Array(vec!["hi".into()])))
        );
    }

    #[test]
    fn test_resubscribing_does_not_see_the_unsubscribed_result() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        let subscriber_id = client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());
        let _ = client.unsubscribe(subscriber_id);

        let subscriber_id = client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        assert_eq!(client.latest_results().get(&subscriber_id), None);
    }

    #[test]
    fn test_resubscribing_sees_a_pending_optimistic_value() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        let subscriber_id = client.subscribe("messages:list".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, Value::Array(vec![]));
        client
            .mutation_with_optimistic_update(
                "messages:send".parse().unwrap(),
                BTreeMap::new(),
                Box::new(|store| {
                    store.set_query(
                        &"messages:list".parse().unwrap(),
                        &BTreeMap::new(),
                        Some(Value::Array(vec!["hi".into()])),
                    );
                    Ok(())
                }),
            )
            .unwrap();
        let _ = client.unsubscribe(subscriber_id);

        // The mutation is still in flight, so its update still shows.
        let subscriber_id = client.subscribe("messages:list".parse().unwrap(), BTreeMap::new());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(Value::Array(vec!["hi".into()])))
        );
    }

    #[test]
    fn test_unsubscribing_publishes_optimistic_values_that_depended_on_it() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        let count_subscriber = client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let count_query = drain_add_message(&mut client);
        let label_subscriber = client.subscribe("counter:label".parse().unwrap(), BTreeMap::new());
        let label_query = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, count_query, 1.0.into());
        apply_query_update(&mut client, &mut version, label_query, "one".into());
        // The update sets `counter:label` from `counter:get`, so it sets
        // nothing once `counter:get` has no result.
        client
            .mutation_with_optimistic_update(
                "counter:increment".parse().unwrap(),
                BTreeMap::new(),
                Box::new(|store| {
                    if store
                        .get_query(&"counter:get".parse().unwrap(), &BTreeMap::new())
                        .is_some()
                    {
                        store.set_query(
                            &"counter:label".parse().unwrap(),
                            &BTreeMap::new(),
                            Some("two".into()),
                        );
                    }
                    Ok(())
                }),
            )
            .unwrap();
        assert_eq!(
            client.latest_results().get(&label_subscriber),
            Some(&FunctionResult::Value("two".into()))
        );

        let results = client
            .unsubscribe(count_subscriber)
            .expect("the label changed");
        assert_eq!(
            results.get(&label_subscriber),
            Some(&FunctionResult::Value("one".into()))
        );
    }

    #[test]
    fn test_failed_optimistic_update_does_not_send_mutation() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        let subscriber_id = client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());

        let Err(error) = client.mutation_with_optimistic_update(
            "counter:increment".parse().unwrap(),
            BTreeMap::new(),
            Box::new(|store| {
                increment_counter(store)?;
                anyhow::bail!("bad update")
            }),
        ) else {
            panic!("expected the optimistic update to fail");
        };
        assert_eq!(error.to_string(), "bad update");
        assert!(client.pop_next_message().is_none());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(1.0.into()))
        );

        // The failed mutation didn't use up a request id.
        client.mutation("counter:increment".parse().unwrap(), BTreeMap::new());
        assert_eq!(drain_mutation_message(&mut client), 0);
    }

    #[test]
    fn test_optimistic_loading_state_clears_result() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        let subscriber_id = client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());

        let StartedMutation {
            optimistic_results, ..
        } = client
            .mutation_with_optimistic_update(
                "counter:reset".parse().unwrap(),
                BTreeMap::new(),
                Box::new(|store| {
                    store.set_query(&"counter:get".parse().unwrap(), &BTreeMap::new(), None);
                    Ok(())
                }),
            )
            .unwrap();
        assert_eq!(optimistic_results.unwrap().get(&subscriber_id), None);
    }

    fn start_increment(
        client: &mut BaseConvexClient,
    ) -> (oneshot::Receiver<FunctionResult>, SessionRequestSeqNumber) {
        let StartedMutation {
            result_receiver, ..
        } = client
            .mutation_with_optimistic_update(
                "counter:increment".parse().unwrap(),
                BTreeMap::new(),
                Box::new(increment_counter),
            )
            .unwrap();
        (result_receiver, drain_mutation_message(client))
    }

    fn mutation_succeeded(request_id: SessionRequestSeqNumber, ts: Timestamp) -> ServerMessage {
        ServerMessage::MutationResponse {
            request_id,
            result: Ok(Value::Null),
            ts: Some(ts),
            log_lines: LogLinesMessage(vec![]),
        }
    }

    #[test]
    fn test_optimistic_update_kept_until_a_transition_reaches_mutation_timestamp() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        let subscriber_id = client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());
        let (mut result_receiver, request_id) = start_increment(&mut client);

        let mutation_ts = version.ts.succ().unwrap().succ().unwrap();
        client
            .receive_message(mutation_succeeded(request_id, mutation_ts))
            .unwrap();
        // This transition is older than the mutation, so it doesn't reflect it.
        apply_query_update(&mut client, &mut version, query_id, 5.0.into());
        assert!(result_receiver.try_recv().is_err());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(6.0.into()))
        );

        apply_query_update(&mut client, &mut version, query_id, 6.0.into());
        assert!(result_receiver.try_recv().is_ok());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(6.0.into()))
        );
    }

    #[test]
    fn test_optimistic_update_dropped_when_its_transition_arrived_first() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        let subscriber_id = client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());
        let (mut result_receiver, request_id) = start_increment(&mut client);

        // The transition reflecting the mutation arrives before its response.
        apply_query_update(&mut client, &mut version, query_id, 2.0.into());
        let results = client
            .receive_message(mutation_succeeded(request_id, version.ts))
            .unwrap()
            .expect("completing the mutation should publish results");
        assert_eq!(
            results.get(&subscriber_id),
            Some(&FunctionResult::Value(2.0.into()))
        );
        assert!(result_receiver.try_recv().is_ok());
    }

    #[tokio::test]
    async fn test_results_are_kept_across_reconnect_until_resent() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        let subscriber_id = client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, 2.0.into());
        let _result_receiver = client.mutation("counter:reset".parse().unwrap(), BTreeMap::new());
        let request_id = drain_mutation_message(&mut client);

        let _ = client.resend_ongoing_queries_mutations().await;
        while client.pop_next_message().is_some() {}
        // The resent mutation fails before the server resends query results.
        client
            .receive_message(ServerMessage::MutationResponse {
                request_id,
                result: Err(ErrorPayload::Message("nope".into())),
                ts: None,
                log_lines: LogLinesMessage(vec![]),
            })
            .unwrap();
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(2.0.into()))
        );

        // The first transition on the new connection starts from the initial
        // version.
        let mut version = StateVersion::initial();
        apply_query_update(&mut client, &mut version, query_id, 3.0.into());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(3.0.into()))
        );
    }

    fn start_mutation(
        client: &mut BaseConvexClient,
    ) -> (oneshot::Receiver<FunctionResult>, SessionRequestSeqNumber) {
        let result_receiver =
            client.mutation("counter:increment".parse().unwrap(), BTreeMap::new());
        match client.pop_next_message() {
            Some(ClientMessage::Mutation { request_id, .. }) => (result_receiver, request_id),
            other => panic!("expected mutation message, got {other:?}"),
        }
    }

    fn mutation_response(
        request_id: SessionRequestSeqNumber,
        result: Result<Value, ErrorPayload<Value>>,
        ts: Option<Timestamp>,
    ) -> ServerMessage {
        ServerMessage::MutationResponse {
            request_id,
            result,
            ts,
            log_lines: LogLinesMessage(vec![]),
        }
    }

    #[test]
    fn test_mutation_waits_for_a_transition_reaching_its_timestamp() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());
        let (mut result_receiver, request_id) = start_mutation(&mut client);

        let mutation_ts = version.ts.succ().unwrap().succ().unwrap();
        client
            .receive_message(mutation_response(
                request_id,
                Ok(Value::Null),
                Some(mutation_ts),
            ))
            .unwrap();
        // This transition is older than the mutation, so it doesn't reflect it.
        apply_query_update(&mut client, &mut version, query_id, 5.0.into());
        assert!(result_receiver.try_recv().is_err());

        apply_query_update(&mut client, &mut version, query_id, 6.0.into());
        assert_eq!(
            result_receiver.try_recv().unwrap(),
            FunctionResult::Value(Value::Null)
        );
    }

    #[test]
    fn test_mutation_completes_when_its_transition_arrived_first() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());
        let (mut result_receiver, request_id) = start_mutation(&mut client);

        // The transition reflecting the mutation arrives before its response.
        apply_query_update(&mut client, &mut version, query_id, 2.0.into());
        client
            .receive_message(mutation_response(
                request_id,
                Ok(Value::Null),
                Some(version.ts),
            ))
            .unwrap();
        assert_eq!(
            result_receiver.try_recv().unwrap(),
            FunctionResult::Value(Value::Null)
        );
    }

    #[test]
    fn test_mutation_with_convex_error_completes_immediately() {
        let mut client = BaseConvexClient::new();
        let (mut result_receiver, request_id) = start_mutation(&mut client);

        client
            .receive_message(mutation_response(
                request_id,
                Err(ErrorPayload::ErrorData {
                    message: "nope".into(),
                    data: Value::Null,
                }),
                None,
            ))
            .unwrap();
        assert!(matches!(
            result_receiver.try_recv().unwrap(),
            FunctionResult::ConvexError(_)
        ));
    }

    #[tokio::test]
    async fn test_resent_mutation_response_after_completion_is_ignored() {
        let mut client = BaseConvexClient::new();
        let mut version = StateVersion::initial();
        client.subscribe("counter:get".parse().unwrap(), BTreeMap::new());
        let query_id = drain_add_message(&mut client);
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());
        let (mut result_receiver, request_id) = start_mutation(&mut client);
        let mutation_ts = version.ts.succ().unwrap();
        client
            .receive_message(mutation_response(
                request_id,
                Ok(Value::Null),
                Some(mutation_ts),
            ))
            .unwrap();

        // The connection drops before the transition reflecting the mutation,
        // so the mutation is resent.
        let _ = client.resend_ongoing_queries_mutations().await;
        while client.pop_next_message().is_some() {}
        let mut version = StateVersion::initial();
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());
        apply_query_update(&mut client, &mut version, query_id, 2.0.into());
        assert_eq!(version.ts, mutation_ts);
        assert!(result_receiver.try_recv().is_ok());

        // The response to the resent mutation arrives after it completed.
        let result = client.receive_message(mutation_response(
            request_id,
            Ok(Value::Null),
            Some(mutation_ts),
        ));
        assert!(
            matches!(result, Ok(None)),
            "a response to a completed mutation should be ignored, got {result:?}"
        );
    }

    const DEPLOYMENT_URL: &str = "https://cool-music-123.convex.cloud/";

    fn jwt(subject: &str) -> AuthenticationToken {
        jwt_with_claims(json!({ "iss": "https://auth.example.com", "sub": subject }))
    }

    fn jwt_with_claims(claims: serde_json::Value) -> AuthenticationToken {
        let payload = base64::encode_config(claims.to_string(), base64::URL_SAFE_NO_PAD);
        AuthenticationToken::User(format!("header.{payload}.signature"))
    }

    /// A fetcher that returns `subject`'s token, and a fresh one when the
    /// client reconnects.
    fn signed_in_as(subject: &str) -> Option<AuthTokenFetcher> {
        let AuthenticationToken::User(token) = jwt(subject) else {
            unreachable!("jwt returns a user token");
        };
        Some(Box::new(move |force_refresh| {
            let token = if force_refresh {
                format!("{token}-refreshed")
            } else {
                token.clone()
            };
            Box::pin(async move { Ok(AuthenticationToken::User(token)) })
        }))
    }

    fn failing_fetcher() -> Option<AuthTokenFetcher> {
        Some(Box::new(|_| Box::pin(async { anyhow::bail!("offline") })))
    }

    fn client_with_query_cache(saved: Option<&[u8]>) -> BaseConvexClient {
        BaseConvexClient::with_query_cache(DEPLOYMENT_URL, saved, DEFAULT_QUERY_CACHE_MAX_BYTES)
    }

    /// Has the server send `value` for `counter:get` to the client's current
    /// identity, and returns the client's snapshot.
    async fn cache_counter(fetcher: Option<AuthTokenFetcher>, value: f64) -> Vec<u8> {
        let mut client = client_with_query_cache(None);
        if fetcher.is_some() {
            client.set_auth_fetcher(fetcher).await;
        }
        subscribe_to_counter(&mut client);
        let query_id = client.state.query_set.values().next().unwrap().id;
        // The server switches to the client's identity and sends the value.
        let end_version = StateVersion {
            identity: client.state.identity_version,
            ts: Timestamp::MIN.succ().unwrap(),
            ..StateVersion::initial()
        };
        let transition = ServerMessage::Transition {
            start_version: StateVersion::initial(),
            end_version,
            modifications: vec![StateModification::QueryUpdated {
                query_id,
                value: value.into(),
                log_lines: LogLinesMessage(vec![]),
                journal: None,
            }],
            client_clock_skew: None,
            server_ts: None,
        };
        client.receive_message(transition).unwrap();
        client.take_query_cache_snapshot().unwrap()
    }

    /// A snapshot of alice's results: 1 for `counter:get`, 5 for `other:get`.
    async fn cache_two_queries_for_alice() -> Vec<u8> {
        let mut client = client_with_query_cache(None);
        client.set_auth_fetcher(signed_in_as("alice")).await;
        client.subscribe("other:get".parse().unwrap(), BTreeMap::new());
        let other_id = counter_query_id(&client);
        server_sends(&mut client, query_updated(other_id, 5.0));
        subscribe_to_counter(&mut client);
        let counter_id = other_query_id(&client, other_id);
        server_sends(&mut client, query_updated(counter_id, 1.0));
        client.take_query_cache_snapshot().unwrap()
    }

    fn subscribe_to_counter(client: &mut BaseConvexClient) -> SubscriberId {
        client.subscribe("counter:get".parse().unwrap(), BTreeMap::new())
    }

    #[tokio::test]
    async fn test_cached_result_shows_until_the_server_sends_one() {
        let saved = cache_counter(None, 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        let subscriber_id = subscribe_to_counter(&mut client);
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(1.0.into()))
        );
        assert!(client.latest_results().is_cached(&subscriber_id));

        let query_id = drain_add_message(&mut client);
        apply_query_update(
            &mut client,
            &mut StateVersion::initial(),
            query_id,
            2.0.into(),
        );
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(2.0.into()))
        );
        assert!(!client.latest_results().is_cached(&subscriber_id));
    }

    #[tokio::test]
    async fn test_optimistic_update_on_a_cached_value_waits_for_the_server() {
        let saved = cache_counter(None, 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        let subscriber_id = subscribe_to_counter(&mut client);
        let query_id = drain_add_message(&mut client);

        // Only the cached value is known, so the update isn't applied. The
        // mutation is still sent.
        let started = client
            .mutation_with_optimistic_update(
                "counter:increment".parse().unwrap(),
                BTreeMap::new(),
                Box::new(increment_counter),
            )
            .unwrap();
        assert!(started.optimistic_results.is_none());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(1.0.into()))
        );
        drain_mutation_message(&mut client);

        // Once the server has answered, the update applies, and only the
        // server's value is cached.
        apply_query_update(
            &mut client,
            &mut StateVersion::initial(),
            query_id,
            1.0.into(),
        );
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(2.0.into()))
        );
        let mut next_run = client_with_query_cache(client.take_query_cache_snapshot().as_deref());
        let subscriber_id = subscribe_to_counter(&mut next_run);
        assert_eq!(
            next_run.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(1.0.into()))
        );
    }

    #[tokio::test]
    async fn test_optimistic_update_applies_over_a_cached_value_nobody_is_shown() {
        // The counter's result is cached, but this run doesn't subscribe to it.
        let saved = cache_counter(None, 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        let other: UdfPath = "other:get".parse().unwrap();
        let subscriber_id = client.subscribe(other.clone(), BTreeMap::new());
        let other_id = counter_query_id(&client);
        server_sends(&mut client, query_updated(other_id, 5.0));

        let update_path = other.clone();
        let started = client
            .mutation_with_optimistic_update(
                "counter:increment".parse().unwrap(),
                BTreeMap::new(),
                Box::new(move |store| {
                    let counter = "counter:get".parse()?;
                    store.set_query(&counter, &BTreeMap::new(), Some(2.0.into()));
                    store.set_query(&update_path, &BTreeMap::new(), Some(6.0.into()));
                    Ok(())
                }),
            )
            .unwrap();
        assert!(started.optimistic_results.is_some());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(6.0.into()))
        );

        // The update is replayed on the server's next results.
        server_sends(&mut client, query_updated(other_id, 5.5));
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(6.0.into()))
        );
    }

    #[tokio::test]
    async fn test_last_users_results_show_until_someone_else_signs_in() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;

        // Shown offline at launch, and when fetching Alice's token fails.
        let mut client = client_with_query_cache(Some(&saved));
        let subscriber_id = subscribe_to_counter(&mut client);
        assert!(client.latest_results().is_cached(&subscriber_id));
        client.set_auth_fetcher(failing_fetcher()).await;
        assert!(client.latest_results().is_cached(&subscriber_id));
        client.set_auth_fetcher(signed_in_as("alice")).await;
        assert!(client.latest_results().is_cached(&subscriber_id));

        // Signing in as Bob deletes them.
        client.set_auth_fetcher(signed_in_as("bob")).await;
        assert_eq!(client.latest_results().get(&subscriber_id), None);
        let mut next_run = client_with_query_cache(client.take_query_cache_snapshot().as_deref());
        let subscriber_id = subscribe_to_counter(&mut next_run);
        assert_eq!(next_run.latest_results().get(&subscriber_id), None);

        // As does signing out.
        let mut client = client_with_query_cache(Some(&saved));
        let subscriber_id = subscribe_to_counter(&mut client);
        client.set_auth_fetcher(None).await;
        assert_eq!(client.latest_results().get(&subscriber_id), None);
    }

    fn auth_error(base_version: Option<u32>) -> ServerMessage {
        ServerMessage::AuthError {
            error_message: "token expired".into(),
            base_version: base_version.map(IdentityVersion::from),
            auth_update_attempted: Some(false),
        }
    }

    #[tokio::test]
    async fn test_rejected_token_hides_cached_results_until_the_token_is_refreshed() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        let subscriber_id = subscribe_to_counter(&mut client);
        client.set_auth_fetcher(signed_in_as("alice")).await;
        assert!(client.receive_message(auth_error(None)).is_err());
        assert_eq!(client.latest_results().get(&subscriber_id), None);

        // The reconnect fetches a token for Alice again.
        let _ = client.resend_ongoing_queries_mutations().await;
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(1.0.into()))
        );
        assert!(client.latest_results().is_cached(&subscriber_id));
    }

    #[tokio::test]
    async fn test_rejected_token_keeps_results_of_queries_not_subscribed() {
        // In an earlier run, Alice's results for two queries were saved.
        let saved = cache_two_queries_for_alice().await;

        // This run subscribes to the counter only. Alice's token expires,
        // and the reconnect refreshes it.
        let mut client = client_with_query_cache(Some(&saved));
        client.set_auth_fetcher(signed_in_as("alice")).await;
        subscribe_to_counter(&mut client);
        assert!(client.receive_message(auth_error(None)).is_err());
        let _ = client.resend_ongoing_queries_mutations().await;
        let counter_id = counter_query_id(&client);
        server_sends(&mut client, query_updated(counter_id, 2.0));
        let saved = client.take_query_cache_snapshot().unwrap();

        let mut next_run = client_with_query_cache(Some(&saved));
        let subscriber_id = next_run.subscribe("other:get".parse().unwrap(), BTreeMap::new());
        assert_eq!(
            next_run.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(5.0.into()))
        );
    }

    #[tokio::test]
    async fn test_auth_error_for_a_replaced_token_leaves_cached_results() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        let subscriber_id = subscribe_to_counter(&mut client);
        // The token sent at identity version 0 expires after the client has
        // sent another at version 1.
        client.set_auth_fetcher(signed_in_as("alice")).await;
        client.set_auth_fetcher(signed_in_as("alice")).await;
        assert!(client.receive_message(auth_error(Some(0))).is_err());
        assert!(client.latest_results().is_cached(&subscriber_id));

        assert!(client.receive_message(auth_error(Some(1))).is_err());
        assert_eq!(client.latest_results().get(&subscriber_id), None);
    }

    #[tokio::test]
    async fn test_results_for_the_previous_identity_are_not_cached() {
        let mut client = client_with_query_cache(None);
        client.set_auth_fetcher(signed_in_as("alice")).await;
        // Alice becomes the owner, with no results yet.
        assert!(client.take_query_cache_snapshot().is_some());
        let mut version = StateVersion::initial();
        subscribe_to_counter(&mut client);
        let query_id = loop {
            if let Some(ClientMessage::ModifyQuerySet { modifications, .. }) =
                client.pop_next_message()
            {
                let [QuerySetModification::Add(query)] = modifications.as_slice() else {
                    panic!("expected one query");
                };
                break query.query_id;
            }
        };
        // The server hasn't switched to Alice yet.
        apply_query_update(&mut client, &mut version, query_id, 1.0.into());
        assert_eq!(client.take_query_cache_snapshot(), None);
    }

    /// Has the server switch to the client's identity without sending any
    /// results.
    fn server_switches_identity(client: &mut BaseConvexClient) {
        let start_version = client.remote_query_set.version;
        client
            .receive_message(ServerMessage::Transition {
                start_version,
                end_version: StateVersion {
                    identity: client.state.identity_version,
                    ts: start_version.ts.succ().unwrap(),
                    ..start_version
                },
                modifications: vec![],
                client_clock_skew: None,
                server_ts: None,
            })
            .unwrap();
    }

    #[tokio::test]
    async fn test_another_users_result_is_not_cached_after_an_identity_switch() {
        let mut client = client_with_query_cache(None);
        client.set_auth_fetcher(signed_in_as("alice")).await;
        subscribe_to_counter(&mut client);
        let counter = counter_query_id(&client);
        server_sends(&mut client, query_updated(counter, 1.0));
        client.set_auth_fetcher(signed_in_as("bob")).await;
        // The query is temporarily unavailable, so the server switches to Bob
        // without sending its result.
        server_switches_identity(&mut client);
        let saved = client.take_query_cache_snapshot().unwrap();
        assert!(!String::from_utf8(saved).unwrap().contains("counter"));
    }

    #[tokio::test]
    async fn test_cached_results_stay_hidden_while_the_same_token_is_rejected() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        let fetcher: AuthTokenFetcher = Box::new(|_| Box::pin(async { Ok(jwt("alice")) }));
        client.set_auth_fetcher(Some(fetcher)).await;
        let subscriber_id = subscribe_to_counter(&mut client);
        assert!(client.latest_results().is_cached(&subscriber_id));
        for _ in 0..3 {
            let _ = client.receive_message(auth_error(None));
            assert_eq!(client.latest_results().get(&subscriber_id), None);
            // The fetcher returns the rejected token again.
            let _ = client.resend_ongoing_queries_mutations().await;
            assert_eq!(client.latest_results().get(&subscriber_id), None);
        }
        // The server accepts it after all, so results are cached again.
        server_switches_identity(&mut client);
        assert!(client.latest_results().is_cached(&subscriber_id));
        let counter = counter_query_id(&client);
        server_sends(&mut client, query_updated(counter, 2.0));
        assert!(client.take_query_cache_snapshot().is_some());
    }

    #[tokio::test]
    async fn test_rejecting_a_token_after_sign_out_keeps_the_cache_on() {
        let mut client = client_with_query_cache(None);
        client.set_auth_fetcher(signed_in_as("alice")).await;
        client.set_auth_fetcher(None).await;
        // An error for Alice's token arrives after she signed out.
        let _ = client.receive_message(auth_error(None));
        let _ = client.resend_ongoing_queries_mutations().await;
        subscribe_to_counter(&mut client);
        let counter = counter_query_id(&client);
        server_sends(&mut client, query_updated(counter, 1.0));
        let saved = client.take_query_cache_snapshot().unwrap();
        assert!(String::from_utf8(saved).unwrap().contains("counter"));
    }

    #[tokio::test]
    async fn test_results_unchanged_by_an_identity_switch_are_cached() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        subscribe_to_counter(&mut client);
        let counter = counter_query_id(&client);
        // The server answers before Alice's token arrives.
        server_sends(&mut client, query_updated(counter, 2.0));
        client.set_auth_fetcher(signed_in_as("alice")).await;
        // Alice gets the same result, so the server doesn't send it again.
        server_switches_identity(&mut client);
        let saved = client.take_query_cache_snapshot().unwrap();
        let mut next_run = client_with_query_cache(Some(&saved));
        let subscriber_id = subscribe_to_counter(&mut next_run);
        assert_eq!(
            next_run.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(2.0.into()))
        );
    }

    /// Has the server send `modification` to the client's current identity.
    fn server_sends(client: &mut BaseConvexClient, modification: StateModification<Value>) {
        server_sends_as(client, client.state.identity_version, vec![modification]);
    }

    /// Has the server send `modifications` after switching to `identity`.
    fn server_sends_as(
        client: &mut BaseConvexClient,
        identity: IdentityVersion,
        modifications: Vec<StateModification<Value>>,
    ) {
        let start_version = client.remote_query_set.version;
        let end_version = StateVersion {
            identity,
            ts: start_version.ts.succ().unwrap(),
            ..start_version
        };
        client
            .receive_message(ServerMessage::Transition {
                start_version,
                end_version,
                modifications,
                client_clock_skew: None,
                server_ts: None,
            })
            .unwrap();
    }

    fn query_updated(query_id: QueryId, value: f64) -> StateModification<Value> {
        StateModification::QueryUpdated {
            query_id,
            value: value.into(),
            log_lines: LogLinesMessage(vec![]),
            journal: None,
        }
    }

    fn counter_query_id(client: &BaseConvexClient) -> QueryId {
        client.state.query_set.values().next().unwrap().id
    }

    /// The id of the subscribed query that isn't `query_id`.
    fn other_query_id(client: &BaseConvexClient, query_id: QueryId) -> QueryId {
        let mut ids = client.state.query_set.values().map(|query| query.id);
        ids.find(|id| *id != query_id).unwrap()
    }

    /// A fetcher that returns `first`'s token, or fails if `None`, and then
    /// `refreshed`'s token when the client reconnects.
    fn fetcher_refreshing_to(first: Option<&str>, refreshed: &str) -> Option<AuthTokenFetcher> {
        let first = first.map(jwt);
        let refreshed = jwt(refreshed);
        Some(Box::new(move |force_refresh| {
            let token = if force_refresh {
                Some(refreshed.clone())
            } else {
                first.clone()
            };
            Box::pin(async move { token.ok_or_else(|| anyhow::anyhow!("offline")) })
        }))
    }

    #[tokio::test]
    async fn test_reconnecting_as_someone_else_switches_the_cache_owner() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        client
            .set_auth_fetcher(fetcher_refreshing_to(Some("alice"), "bob"))
            .await;
        let subscriber_id = subscribe_to_counter(&mut client);
        let _ = client.take_unpublished_results();

        // On reconnect the fetcher returns Bob's token, which hides Alice's
        // cached result.
        let results = client.resend_ongoing_queries_mutations().await;
        assert_eq!(client.latest_results().get(&subscriber_id), None);
        assert!(results.is_some());

        // Bob's result isn't saved as Alice's.
        let counter = counter_query_id(&client);
        server_sends(&mut client, query_updated(counter, 2.0));
        let mut next_run = client_with_query_cache(client.take_query_cache_snapshot().as_deref());
        next_run.set_auth_fetcher(signed_in_as("alice")).await;
        let subscriber_id = subscribe_to_counter(&mut next_run);
        assert_eq!(next_run.latest_results().get(&subscriber_id), None);
    }

    /// A client with a query cache that is signed in as alice, whose result
    /// the server sent for `counter:get` is 1.
    async fn client_with_alices_result() -> (BaseConvexClient, SubscriberId) {
        let mut client = client_with_query_cache(None);
        client.set_auth_fetcher(signed_in_as("alice")).await;
        let subscriber_id = subscribe_to_counter(&mut client);
        let query_id = counter_query_id(&client);
        server_sends(&mut client, query_updated(query_id, 1.0));
        (client, subscriber_id)
    }

    /// Sets the result of `counter:get`.
    fn set_counter(value: f64) -> OptimisticUpdate {
        Box::new(move |store| {
            let path = "counter:get".parse()?;
            store.set_query(&path, &BTreeMap::new(), Some(value.into()));
            Ok(())
        })
    }

    #[tokio::test]
    async fn test_changing_user_while_disconnected_takes_away_the_users_results() {
        for next_user in [None, Some("bob")] {
            let (mut client, subscriber_id) = client_with_alices_result().await;
            // The connection drops, and the client can't connect again.
            let _ = client.resend_ongoing_queries_mutations().await;
            assert_eq!(
                client.latest_results().get(&subscriber_id),
                Some(&FunctionResult::Value(1.0.into()))
            );

            let fetcher = next_user.and_then(signed_in_as);
            client.set_auth_fetcher(fetcher).await;
            let results = client.take_unpublished_results().unwrap();
            assert_eq!(results.get(&subscriber_id), None, "{next_user:?}");
            let new_subscriber_id = subscribe_to_counter(&mut client);
            assert_eq!(client.latest_results().get(&new_subscriber_id), None);

            // Once connected, the server sends the current user's result.
            let _ = client.resend_ongoing_queries_mutations().await;
            let query_id = counter_query_id(&client);
            server_sends(&mut client, query_updated(query_id, 2.0));
            assert_eq!(
                client.latest_results().get(&subscriber_id),
                Some(&FunctionResult::Value(2.0.into()))
            );
        }
    }

    #[tokio::test]
    async fn test_losing_the_connection_after_signing_out_takes_away_the_users_results() {
        let (mut client, subscriber_id) = client_with_alices_result().await;
        // The client doesn't know yet that the connection is gone, so the
        // server seems about to send the signed-out results.
        client.set_auth_fetcher(None).await;
        assert!(client.latest_results().get(&subscriber_id).is_some());

        let results = client.resend_ongoing_queries_mutations().await.unwrap();
        assert_eq!(results.get(&subscriber_id), None);
    }

    #[tokio::test]
    async fn test_reconnecting_as_someone_else_takes_away_the_users_results() {
        let mut client = client_with_query_cache(None);
        client
            .set_auth_fetcher(fetcher_refreshing_to(Some("alice"), "bob"))
            .await;
        let subscriber_id = subscribe_to_counter(&mut client);
        let query_id = counter_query_id(&client);
        server_sends(&mut client, query_updated(query_id, 1.0));

        let results = client.resend_ongoing_queries_mutations().await.unwrap();
        assert_eq!(results.get(&subscriber_id), None);
    }

    #[tokio::test]
    async fn test_signed_out_users_results_stay_hidden_when_the_server_sends_them_again() {
        let (mut client, subscriber_id) = client_with_alices_result().await;
        // The client is connecting again when she signs out, and has already
        // queued her token.
        let _ = client.resend_ongoing_queries_mutations().await;
        let alices_identity = client.state.identity_version;
        client.set_auth_fetcher(None).await;

        // The server first runs the query as her, and then signed out.
        let query_id = counter_query_id(&client);
        server_sends_as(
            &mut client,
            alices_identity,
            vec![query_updated(query_id, 1.0)],
        );
        assert_eq!(client.latest_results().get(&subscriber_id), None);
        server_sends(&mut client, query_updated(query_id, 2.0));
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(2.0.into()))
        );
    }

    #[tokio::test]
    async fn test_signed_out_users_optimistic_updates_are_not_shown() {
        let (mut client, subscriber_id) = client_with_alices_result().await;
        let _ = client.resend_ongoing_queries_mutations().await;
        let path: UdfPath = "counter:set".parse().unwrap();
        let alices = client
            .mutation_with_optimistic_update(path.clone(), BTreeMap::new(), set_counter(10.0))
            .unwrap();
        client.set_auth_fetcher(signed_in_as("bob")).await;
        assert_eq!(client.latest_results().get(&subscriber_id), None);
        drop(alices);

        // Bob's are.
        let bobs = client
            .mutation_with_optimistic_update(path, BTreeMap::new(), set_counter(20.0))
            .unwrap();
        assert_eq!(
            bobs.optimistic_results.unwrap().get(&subscriber_id),
            Some(&FunctionResult::Value(20.0.into()))
        );
    }

    #[tokio::test]
    async fn test_signing_out_drops_the_optimistic_updates_made_while_offline() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        let subscriber_id = subscribe_to_counter(&mut client);
        // The app starts offline, so alice's token can't be fetched. Her
        // optimistic update doesn't show over her cached result.
        client
            .set_auth_fetcher(fetcher_refreshing_to(None, "alice"))
            .await;
        let _mutation = client
            .mutation_with_optimistic_update(
                "counter:set".parse().unwrap(),
                BTreeMap::new(),
                set_counter(10.0),
            )
            .unwrap();
        client.set_auth_fetcher(None).await;
        assert_eq!(client.latest_results().get(&subscriber_id), None);
    }

    #[tokio::test]
    async fn test_reconnecting_as_someone_else_drops_a_completed_mutations_update() {
        // The fetcher's token is alice's on the first reconnect, and bob's on
        // the second, which happens before the server sent a transition.
        let tokens = Arc::new(Mutex::new(VecDeque::from(["alice", "alice", "bob"])));
        let fetcher: AuthTokenFetcher = Box::new(move |_| {
            let user = tokens.lock().unwrap().pop_front().unwrap();
            Box::pin(async move { Ok(jwt(user)) })
        });
        let mut client = client_with_query_cache(None);
        client.set_auth_fetcher(Some(fetcher)).await;
        let subscriber_id = subscribe_to_counter(&mut client);
        while client.pop_next_message().is_some() {}
        let _mutation = client
            .mutation_with_optimistic_update(
                "counter:set".parse().unwrap(),
                BTreeMap::new(),
                set_counter(10.0),
            )
            .unwrap();
        let request_id = drain_mutation_message(&mut client);
        // A completed mutation doesn't fail on a reconnect. Its update waits
        // for a transition at this timestamp.
        let ts = Timestamp::MIN.succ().unwrap();
        client
            .receive_message(mutation_succeeded(request_id, ts))
            .unwrap();
        let _ = client.resend_ongoing_queries_mutations().await;
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(10.0.into()))
        );

        let results = client.resend_ongoing_queries_mutations().await.unwrap();
        assert_eq!(results.get(&subscriber_id), None);
    }

    /// `user_changes` and `user_changes_of_results`.
    fn user_changes(client: &BaseConvexClient) -> (u64, u64) {
        let results = client.latest_results();
        (results.user_changes, results.user_changes_of_results)
    }

    #[tokio::test]
    async fn test_results_belong_to_the_previous_user_until_the_server_replaces_them() {
        for mut client in [BaseConvexClient::new(), client_with_query_cache(None)] {
            let has_query_cache = client.query_cache.is_some();
            client.set_auth_fetcher(signed_in_as("alice")).await;
            let subscriber_id = subscribe_to_counter(&mut client);
            let query_id = counter_query_id(&client);
            server_sends(&mut client, query_updated(query_id, 1.0));
            // The same user is signed in after a fetch that fails and after one
            // that succeeds.
            client.set_auth_fetcher(failing_fetcher()).await;
            client.set_auth_fetcher(signed_in_as("alice")).await;
            assert_eq!(user_changes(&client), (0, 0));

            client.set_auth_fetcher(signed_in_as("bob")).await;
            assert_eq!(user_changes(&client), (1, 0));
            client.set_auth_fetcher(signed_in_as("carol")).await;
            assert_eq!(user_changes(&client), (2, 0));
            assert!(client.latest_results().get(&subscriber_id).is_some());

            // With a query cache, alice's result is deleted if the connection is
            // lost first.
            let _ = client.resend_ongoing_queries_mutations().await;
            if has_query_cache {
                assert_eq!(user_changes(&client), (2, 2));
                assert_eq!(client.latest_results().get(&subscriber_id), None);
            } else {
                assert_eq!(user_changes(&client), (2, 0));
                assert!(client.latest_results().get(&subscriber_id).is_some());
            }
            server_sends(&mut client, query_updated(query_id, 2.0));
            assert_eq!(user_changes(&client), (2, 2));
        }
    }

    #[tokio::test]
    async fn test_an_optimistic_value_set_over_hidden_results_belongs_to_the_current_user() {
        let (mut client, subscriber_id) = client_with_alices_result().await;
        let query_id = counter_query_id(&client);
        // Bob signs in while the client is connecting, so alice's result is
        // hidden when the server sends it for the token the client had queued.
        let _ = client.resend_ongoing_queries_mutations().await;
        let alices_identity = client.state.identity_version;
        client.set_auth_fetcher(signed_in_as("bob")).await;
        server_sends_as(
            &mut client,
            alices_identity,
            vec![query_updated(query_id, 1.0)],
        );

        // Carol then signs in, before the server has switched to bob.
        client.set_auth_fetcher(signed_in_as("carol")).await;
        let _mutation = client
            .mutation_with_optimistic_update(
                "counter:set".parse().unwrap(),
                BTreeMap::new(),
                set_counter(20.0),
            )
            .unwrap();
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(20.0.into()))
        );
        assert_eq!(user_changes(&client), (2, 2));
    }

    #[tokio::test]
    async fn test_hidden_results_are_shown_once_the_server_confirms_them() {
        let (mut client, subscriber_id) = client_with_alices_result().await;
        let query_id = counter_query_id(&client);
        let _ = client.resend_ongoing_queries_mutations().await;
        let alices_identity = client.state.identity_version;
        client.set_auth_fetcher(signed_in_as("bob")).await;
        server_sends_as(
            &mut client,
            alices_identity,
            vec![query_updated(query_id, 1.0)],
        );
        client.set_auth_fetcher(signed_in_as("carol")).await;
        assert_eq!(client.latest_results().get(&subscriber_id), None);

        // Carol's result is the same as alice's. The server doesn't send a
        // result twice on a connection, so it only says that it switched.
        let carols_identity = client.state.identity_version;
        server_sends_as(&mut client, carols_identity, vec![]);
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(1.0.into()))
        );
    }

    #[tokio::test]
    async fn test_reconnecting_keeps_the_new_users_optimistic_value() {
        let (mut client, subscriber_id) = client_with_alices_result().await;
        // Losing the connection and refreshing the token take nothing away.
        let _ = client.resend_ongoing_queries_mutations().await;
        client.set_auth_fetcher(signed_in_as("alice")).await;
        assert_eq!(user_changes(&client), (0, 0));

        client.set_auth_fetcher(signed_in_as("bob")).await;
        assert_eq!(user_changes(&client), (1, 1));
        // This one is bob's, and reconnecting keeps it.
        let _mutation = client
            .mutation_with_optimistic_update(
                "counter:set".parse().unwrap(),
                BTreeMap::new(),
                set_counter(20.0),
            )
            .unwrap();
        let _ = client.resend_ongoing_queries_mutations().await;
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(20.0.into()))
        );
        assert_eq!(user_changes(&client), (1, 1));
    }

    #[tokio::test]
    async fn test_results_for_the_users_previous_token_are_cached() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        client.set_auth_fetcher(signed_in_as("alice")).await;
        let _ = subscribe_to_counter(&mut client);
        let query_id = counter_query_id(&client);
        let first_token = client.state.identity_version;
        // Her auth provider passes her token to `onIdToken` right after she
        // signs in, so the mobile SDKs set it again. The server answers the
        // first token, and then sends nothing for the second, because the
        // result is the same.
        client.set_auth_fetcher(signed_in_as("alice")).await;
        server_sends_as(&mut client, first_token, vec![query_updated(query_id, 2.0)]);
        let saved = client
            .take_query_cache_snapshot()
            .expect("the server's result wasn't cached");

        let mut next_run = client_with_query_cache(Some(&saved));
        let subscriber_id = subscribe_to_counter(&mut next_run);
        assert_eq!(
            next_run.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(2.0.into()))
        );
    }

    #[tokio::test]
    async fn test_the_previous_users_optimistic_updates_go_once_the_server_answers_the_new_user() {
        for mut client in [BaseConvexClient::new(), client_with_query_cache(None)] {
            client.set_auth_fetcher(signed_in_as("alice")).await;
            let subscriber_id = subscribe_to_counter(&mut client);
            let query_id = counter_query_id(&client);
            server_sends(&mut client, query_updated(query_id, 1.0));
            let _alices = client
                .mutation_with_optimistic_update(
                    "counter:set".parse().unwrap(),
                    BTreeMap::new(),
                    set_counter(10.0),
                )
                .unwrap();
            client.set_auth_fetcher(signed_in_as("bob")).await;
            // The server answers bob while alice's mutation is still running.
            server_sends(&mut client, query_updated(query_id, 2.0));
            assert_eq!(
                client.latest_results().get(&subscriber_id),
                Some(&FunctionResult::Value(2.0.into()))
            );
        }
    }

    #[tokio::test]
    async fn test_signing_out_after_the_connection_is_lost_takes_away_the_users_results() {
        let (mut client, subscriber_id) = client_with_alices_result().await;
        // Her results stay while the client reconnects.
        client.connection_lost();
        assert!(client.latest_results().get(&subscriber_id).is_some());
        client.set_auth_fetcher(None).await;
        assert_eq!(client.latest_results().get(&subscriber_id), None);
    }

    #[tokio::test]
    async fn test_results_kept_from_the_last_connection_go_when_the_server_answers_a_new_user() {
        for mut client in [BaseConvexClient::new(), client_with_query_cache(None)] {
            client.set_auth_fetcher(signed_in_as("alice")).await;
            let subscriber_id = subscribe_to_counter(&mut client);
            let query_id = counter_query_id(&client);
            server_sends(&mut client, query_updated(query_id, 1.0));
            // After a reconnect, her result stands in until the server sends
            // the query again. It first answers another one.
            let _ = client.resend_ongoing_queries_mutations().await;
            let _ = client.subscribe("other:get".parse().unwrap(), BTreeMap::new());
            let other_query_id = other_query_id(&client, query_id);
            server_sends(&mut client, query_updated(other_query_id, 5.0));

            // Bob signs in, and the server's first answer for him is again
            // for the other query.
            client.set_auth_fetcher(signed_in_as("bob")).await;
            server_sends(&mut client, query_updated(other_query_id, 6.0));
            assert_eq!(client.latest_results().get(&subscriber_id), None);
            assert_eq!(user_changes(&client), (1, 1));
        }
    }

    #[tokio::test]
    async fn test_signing_in_while_disconnected_keeps_signed_out_results() {
        let mut client = client_with_query_cache(None);
        let subscriber_id = subscribe_to_counter(&mut client);
        let query_id = counter_query_id(&client);
        server_sends(&mut client, query_updated(query_id, 1.0));
        let _ = client.resend_ongoing_queries_mutations().await;

        client.set_auth_fetcher(signed_in_as("alice")).await;
        assert!(client.latest_results().get(&subscriber_id).is_some());
        // So does a login that fails keep the user's own.
        let (mut client, subscriber_id) = client_with_alices_result().await;
        let _ = client.resend_ongoing_queries_mutations().await;
        client.set_auth_fetcher(failing_fetcher()).await;
        assert!(client.latest_results().get(&subscriber_id).is_some());
    }

    #[tokio::test]
    async fn test_reconnecting_after_a_failed_fetch_records_again() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        // The first fetch fails offline, and the reconnect's succeeds.
        client
            .set_auth_fetcher(fetcher_refreshing_to(None, "alice"))
            .await;
        subscribe_to_counter(&mut client);
        let _ = client.resend_ongoing_queries_mutations().await;

        let counter = counter_query_id(&client);
        server_sends(&mut client, query_updated(counter, 2.0));
        let mut next_run = client_with_query_cache(client.take_query_cache_snapshot().as_deref());
        let subscriber_id = subscribe_to_counter(&mut next_run);
        assert_eq!(
            next_run.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(2.0.into()))
        );
    }

    #[tokio::test]
    async fn test_a_failed_query_before_sign_in_keeps_the_owners_result() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        subscribe_to_counter(&mut client);
        // At launch the client has no token, and the query fails for the
        // anonymous user.
        let counter = counter_query_id(&client);
        server_sends(
            &mut client,
            StateModification::QueryFailed {
                query_id: counter,
                error_message: "not signed in".into(),
                log_lines: LogLinesMessage(vec![]),
                journal: None,
                error_data: None,
            },
        );

        let saved = client.take_query_cache_snapshot().unwrap_or(saved);
        let mut next_run = client_with_query_cache(Some(&saved));
        let subscriber_id = subscribe_to_counter(&mut next_run);
        assert_eq!(
            next_run.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(1.0.into()))
        );
    }

    #[tokio::test]
    async fn test_a_snapshot_read_late_gives_way_to_the_servers_answers() {
        let saved = cache_two_queries_for_alice().await;
        let mut client = BaseConvexClient::with_unread_query_cache(
            DEPLOYMENT_URL,
            DEFAULT_QUERY_CACHE_MAX_BYTES,
        );
        client.set_auth_fetcher(signed_in_as("alice")).await;
        let counter = subscribe_to_counter(&mut client);
        let counter_id = counter_query_id(&client);
        // The counter was deleted, so its query fails.
        let failed = StateModification::QueryFailed {
            query_id: counter_id,
            error_message: "no counter".into(),
            log_lines: LogLinesMessage(vec![]),
            journal: None,
            error_data: None,
        };
        server_sends(&mut client, failed);
        let other = client.subscribe("other:get".parse().unwrap(), BTreeMap::new());
        // `save_periodically` would save this only if loading the unread
        // snapshot failed again.
        let empty = String::from_utf8(client.take_query_cache_snapshot().unwrap()).unwrap();
        assert!(empty.contains("alice") && !empty.contains("get"), "{empty}");

        client.restore_query_cache(Some(&saved));
        let results = client.take_unpublished_results().unwrap();
        assert_eq!(
            results.get(&counter),
            Some(&FunctionResult::ErrorMessage("no counter".into()))
        );
        assert_eq!(
            results.get(&other),
            Some(&FunctionResult::Value(5.0.into()))
        );
        assert!(results.is_cached(&other));
        // The failed query's old result isn't saved again.
        let saved = client.take_query_cache_snapshot().unwrap();
        assert!(!String::from_utf8(saved).unwrap().contains("counter"));
    }

    #[tokio::test]
    async fn test_a_snapshot_read_late_shows_when_the_first_fetch_failed() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        let mut client = BaseConvexClient::with_unread_query_cache(
            DEPLOYMENT_URL,
            DEFAULT_QUERY_CACHE_MAX_BYTES,
        );
        // Offline, so nobody has signed in or out.
        client.set_auth_fetcher(failing_fetcher()).await;
        let subscriber_id = subscribe_to_counter(&mut client);
        client.restore_query_cache(Some(&saved));
        assert!(client.latest_results().is_cached(&subscriber_id));
    }

    #[tokio::test]
    async fn test_a_snapshot_read_after_signing_out_is_ignored() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        let mut client = BaseConvexClient::with_unread_query_cache(
            DEPLOYMENT_URL,
            DEFAULT_QUERY_CACHE_MAX_BYTES,
        );
        let subscriber_id = subscribe_to_counter(&mut client);
        client.set_auth_fetcher(None).await;
        // The snapshot saved now replaces alice's.
        let replacement = client.take_query_cache_snapshot().unwrap();
        assert!(!String::from_utf8(replacement).unwrap().contains("counter"));
        // It was being read while she signed out.
        client.restore_query_cache(Some(&saved));
        assert_eq!(client.latest_results().get(&subscriber_id), None);
        assert_eq!(client.take_query_cache_snapshot(), None);
    }

    #[tokio::test]
    async fn test_reconnecting_as_someone_else_replaces_an_unread_snapshot() {
        let mut client = BaseConvexClient::with_unread_query_cache(
            DEPLOYMENT_URL,
            DEFAULT_QUERY_CACHE_MAX_BYTES,
        );
        client
            .set_auth_fetcher(fetcher_refreshing_to(Some("alice"), "bob"))
            .await;
        // The snapshot may be alice's, so it's replaced only if it still can't
        // be read when `save_periodically` next loads it.
        let empty = String::from_utf8(client.take_query_cache_snapshot().unwrap()).unwrap();
        assert!(empty.contains("alice"), "{empty}");
        assert_eq!(client.take_query_cache_snapshot(), None);
        let _ = client.resend_ongoing_queries_mutations().await;
        let replacement = String::from_utf8(client.take_query_cache_snapshot().unwrap()).unwrap();
        assert!(replacement.contains("bob"), "{replacement}");
    }

    #[tokio::test]
    async fn test_an_unsaved_empty_snapshot_for_the_user_signed_in_is_returned_again() {
        let mut client = BaseConvexClient::with_unread_query_cache(
            DEPLOYMENT_URL,
            DEFAULT_QUERY_CACHE_MAX_BYTES,
        );
        let save_requests = Arc::new(AtomicUsize::new(0));
        let counter = save_requests.clone();
        client.on_query_cache_owner_change(Box::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));
        client.set_auth_fetcher(signed_in_as("alice")).await;
        assert_eq!(save_requests.load(Ordering::SeqCst), 1);
        let empty = client.take_query_cache_snapshot().unwrap();
        client.query_cache_save_failed();
        assert_eq!(client.take_query_cache_snapshot(), Some(empty));
        assert_eq!(client.take_query_cache_snapshot(), None);
        // A refreshed token is the same user's, so there's nothing new to save.
        let _ = client.resend_ongoing_queries_mutations().await;
        assert_eq!(client.take_query_cache_snapshot(), None);
        assert_eq!(save_requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_a_snapshot_read_late_asks_to_save_the_deletion_of_someone_elses_results() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        for (user, deleted) in [("alice", false), ("bob", true)] {
            let mut client = BaseConvexClient::with_unread_query_cache(
                DEPLOYMENT_URL,
                DEFAULT_QUERY_CACHE_MAX_BYTES,
            );
            client.set_auth_fetcher(signed_in_as(user)).await;
            let _ = client.take_query_cache_snapshot();
            let save_requests = Arc::new(AtomicUsize::new(0));
            let counter = save_requests.clone();
            client.on_query_cache_owner_change(Box::new(move || {
                counter.fetch_add(1, Ordering::SeqCst);
            }));
            client.restore_query_cache(Some(&saved));
            assert_eq!(save_requests.load(Ordering::SeqCst) == 1, deleted, "{user}");
            let snapshot = client.take_query_cache_snapshot();
            assert_eq!(snapshot.is_some(), deleted, "{user}");
        }
    }

    #[tokio::test]
    async fn test_subscribing_and_changing_user_leave_cached_results_to_publish() {
        let saved = cache_counter(None, 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        let subscriber_id = subscribe_to_counter(&mut client);
        let results = client.take_unpublished_results().unwrap();
        assert!(results.is_cached(&subscriber_id));

        client.set_auth_fetcher(signed_in_as("bob")).await;
        let results = client.take_unpublished_results().unwrap();
        assert_eq!(results.get(&subscriber_id), None);
    }

    #[tokio::test]
    async fn test_rejected_token_publishes_the_hidden_results() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        subscribe_to_counter(&mut client);
        client.set_auth_fetcher(signed_in_as("alice")).await;
        let _ = client.take_unpublished_results();
        assert!(client.receive_message(auth_error(None)).is_err());
        assert!(client.take_unpublished_results().is_some());
    }

    #[tokio::test]
    async fn test_optimistic_update_on_a_cached_value_waits_after_other_results_arrive() {
        let saved = cache_counter(None, 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        let subscriber_id = subscribe_to_counter(&mut client);
        let counter = counter_query_id(&client);
        client.subscribe("other:get".parse().unwrap(), BTreeMap::new());
        let other = client
            .state
            .query_set
            .values()
            .map(|query| query.id)
            .find(|id| *id != counter)
            .unwrap();
        // The server has answered, but not for the counter.
        server_sends(&mut client, query_updated(other, 5.0));

        let started = client
            .mutation_with_optimistic_update(
                "counter:increment".parse().unwrap(),
                BTreeMap::new(),
                Box::new(increment_counter),
            )
            .unwrap();
        assert!(started.optimistic_results.is_none());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(1.0.into()))
        );
    }

    #[tokio::test]
    async fn test_optimistic_update_applies_after_a_result_for_a_previous_identity() {
        let saved = cache_counter(signed_in_as("alice"), 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        client.set_auth_fetcher(signed_in_as("alice")).await;
        let subscriber_id = subscribe_to_counter(&mut client);
        let query_id = counter_query_id(&client);

        // The server answers before it switches to Alice's token.
        let start_version = client.remote_query_set.version;
        client
            .receive_message(ServerMessage::Transition {
                start_version,
                end_version: StateVersion {
                    ts: start_version.ts.succ().unwrap(),
                    ..start_version
                },
                modifications: vec![query_updated(query_id, 5.0)],
                client_clock_skew: None,
                server_ts: None,
            })
            .unwrap();
        assert!(!client.latest_results().is_cached(&subscriber_id));

        // The shown value is the server's, so an update applies to it.
        client
            .mutation_with_optimistic_update(
                "counter:increment".parse().unwrap(),
                BTreeMap::new(),
                Box::new(increment_counter),
            )
            .unwrap();
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(6.0.into()))
        );
    }

    #[tokio::test]
    async fn test_replayed_optimistic_update_waits_for_the_server_on_a_cached_value() {
        let saved = cache_counter(None, 1.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        // The counter isn't subscribed yet, so the update changes nothing.
        client
            .mutation_with_optimistic_update(
                "counter:increment".parse().unwrap(),
                BTreeMap::new(),
                Box::new(increment_counter),
            )
            .unwrap();

        // Subscribing shows the cached value, without the update on it.
        let subscriber_id = subscribe_to_counter(&mut client);
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(1.0.into()))
        );

        // Once the server answers, the update applies to its value.
        let query_id = counter_query_id(&client);
        server_sends(&mut client, query_updated(query_id, 3.0));
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(4.0.into()))
        );
    }

    #[tokio::test]
    async fn test_optimistic_update_with_a_default_keeps_the_cached_value_until_the_server_answers()
    {
        let saved = cache_counter(None, 10.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        let subscriber_id = subscribe_to_counter(&mut client);
        let query_id = counter_query_id(&client);
        // Like an app that appends to `getQuery("messages:list") ?? []`.
        let started = client
            .mutation_with_optimistic_update(
                "counter:increment".parse().unwrap(),
                BTreeMap::new(),
                Box::new(|store| {
                    let path = "counter:get".parse()?;
                    let count = match store.get_query(&path, &BTreeMap::new()) {
                        Some(&Value::Float64(count)) => count,
                        _ => 0.0,
                    };
                    store.set_query(&path, &BTreeMap::new(), Some((count + 1.0).into()));
                    Ok(())
                }),
            )
            .unwrap();
        assert!(started.optimistic_results.is_none());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(10.0.into()))
        );
        assert!(client.latest_results().is_cached(&subscriber_id));

        server_sends(&mut client, query_updated(query_id, 12.0));
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(13.0.into()))
        );
        assert!(!client.latest_results().is_cached(&subscriber_id));
    }

    #[test]
    fn test_optimistic_updates_apply_before_connecting_without_a_cache() {
        let mut client = BaseConvexClient::new();
        subscribe_to_counter(&mut client);
        assert!(client
            .mutation_with_optimistic_update(
                "counter:increment".parse().unwrap(),
                BTreeMap::new(),
                Box::new(increment_counter),
            )
            .is_ok());
    }

    #[tokio::test]
    async fn test_optimistic_update_with_a_default_stays_hidden_while_the_token_is_rejected() {
        let saved = cache_counter(signed_in_as("alice"), 10.0).await;
        let mut client = client_with_query_cache(Some(&saved));
        client.set_auth_fetcher(signed_in_as("alice")).await;
        let subscriber_id = subscribe_to_counter(&mut client);
        client
            .mutation_with_optimistic_update(
                "counter:increment".parse().unwrap(),
                BTreeMap::new(),
                Box::new(|store| {
                    let path = "counter:get".parse()?;
                    let count = match store.get_query(&path, &BTreeMap::new()) {
                        Some(&Value::Float64(count)) => count,
                        _ => 0.0,
                    };
                    store.set_query(&path, &BTreeMap::new(), Some((count + 1.0).into()));
                    Ok(())
                }),
            )
            .unwrap();
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            Some(&FunctionResult::Value(10.0.into()))
        );

        assert!(client.receive_message(auth_error(None)).is_err());
        assert_eq!(
            client.latest_results().get(&subscriber_id),
            None,
            "with the cached 10 hidden, the query should be loading, not show the update's 0 + 1"
        );
    }
}
