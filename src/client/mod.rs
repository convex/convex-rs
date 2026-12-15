use std::{
    collections::BTreeMap,
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::Arc,
};

use anyhow::Context;
use convex_sync_types::{
    AuthenticationToken,
    UdfPath,
    UserIdentityAttributes,
};
#[cfg(doc)]
use futures::Stream;
use futures::StreamExt;
use tokio::{
    sync::{
        broadcast,
        mpsc,
        oneshot,
    },
    task::JoinHandle,
};
use tokio_stream::wrappers::BroadcastStream;
use url::Url;

pub use crate::base_client::AuthTokenFetcher;
#[cfg(doc)]
use crate::SubscriberId;
use crate::{
    base_client::{
        BaseConvexClient,
        OptimisticLocalStore,
        QueryResults,
    },
    client::{
        query_cache::{
            QueryCacheSaver,
            QueryCacheStorage,
        },
        subscription::{
            QuerySetSubscription,
            QuerySubscription,
        },
        worker::{
            worker,
            ActionRequest,
            ClientRequest,
            MutationRequest,
            SubscribeRequest,
        },
    },
    sync::{
        web_socket_manager::WebSocketManager,
        SyncProtocol,
        WebSocketState,
    },
    value::Value,
    FunctionResult,
};

pub(crate) mod query_cache;
#[cfg(test)]
mod server_tests;
pub mod subscription;
mod worker;

const VERSION: Option<&str> = option_env!("CARGO_PKG_VERSION");

/// An asynchronous client to interact with a specific project to perform
/// mutations and manage query subscriptions using [`tokio`].
///
/// The Convex client requires a deployment url,
/// which can be found in the [dashboard](https://dashboard.convex.dev/) settings tab.
///
/// ```no_run
/// use convex::ConvexClient;
/// use futures::StreamExt;
///
/// #[tokio::main]
/// async fn main() -> anyhow::Result<()> {
///     let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
///     let mut sub = client.subscribe("listMessages", maplit::btreemap!{}).await?;
///     while let Some(result) = sub.next().await {
///         println!("{result:?}");
///     }
///     Ok(())
/// }
/// ```
///
/// The [`ConvexClient`] internally holds a connection and a [`tokio`]
/// background task to manage it. It is advised that you create one and
/// **reuse** it. You can safely clone with [`ConvexClient::clone()`] to share
/// the connection and outstanding subscriptions.
///
/// ## Examples
/// For example code, please refer to the examples directory.
pub struct ConvexClient {
    listen_handle: Option<Arc<JoinHandle<Infallible>>>,
    request_sender: mpsc::UnboundedSender<ClientRequest>,
    watch_receiver: broadcast::Receiver<QueryResults>,
    /// Set when [`ConvexClientBuilder::with_query_cache`] turned the query
    /// cache on.
    query_cache_saver: Option<QueryCacheSaver>,
}

/// Clone the [`ConvexClient`], sharing the connection and outstanding
/// subscriptions.
impl Clone for ConvexClient {
    fn clone(&self) -> Self {
        Self {
            listen_handle: self.listen_handle.clone(),
            request_sender: self.request_sender.clone(),
            watch_receiver: self.watch_receiver.resubscribe(),
            query_cache_saver: self.query_cache_saver.clone(),
        }
    }
}

/// Drop the [`ConvexClient`]. When the final reference to the [`ConvexClient`]
/// is dropped, the connection is cleaned up.
impl Drop for ConvexClient {
    fn drop(&mut self) {
        if let Ok(j_handle) = Arc::try_unwrap(
            self.listen_handle
                .take()
                .expect("INTERNAL BUG: listen handle should never be none"),
        ) {
            j_handle.abort()
        }
    }
}

impl ConvexClient {
    /// Constructs a new client for communicating with `deployment_url`.
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn new(deployment_url: &str) -> anyhow::Result<Self> {
        ConvexClient::new_from_builder(ConvexClientBuilder::new(deployment_url)).await
    }

    #[doc(hidden)]
    pub async fn new_from_builder(builder: ConvexClientBuilder) -> anyhow::Result<Self> {
        let client_id = builder
            .client_id
            .unwrap_or_else(|| format!("rust-{}", VERSION.unwrap_or("unknown")));
        let deployment_url: Url = builder.deployment_url.as_str().try_into()?;
        let ws_url = deployment_to_ws_url(deployment_url.clone())?;

        // Channels for the `listen` background thread
        let (response_sender, response_receiver) = mpsc::unbounded_channel();
        let (request_sender, request_receiver) = mpsc::unbounded_channel();

        // Listener for when each transaction completes
        let (watch_sender, watch_receiver) = broadcast::channel(1);

        let (base_client, query_cache_saver) = match builder.query_cache {
            Some((storage, max_bytes)) => {
                let (base_client, saver) = query_cache::client_with_cache(
                    deployment_url.as_str(),
                    max_bytes,
                    storage,
                    request_sender.clone(),
                )
                .await;
                (base_client, Some(saver))
            },
            None => (BaseConvexClient::new(), None),
        };

        let protocol = WebSocketManager::open(
            ws_url,
            response_sender,
            builder.on_state_change,
            client_id.as_str(),
        )
        .await?;

        let listen_handle = tokio::spawn(worker(
            response_receiver,
            request_receiver,
            watch_sender,
            base_client,
            protocol,
        ));
        let client = ConvexClient {
            listen_handle: Some(Arc::new(listen_handle)),
            request_sender,
            watch_receiver,
            query_cache_saver,
        };
        Ok(client)
    }

    /// Subscribe to the results of query `name` called with `args`.
    ///
    /// Returns a [`QuerySubscription`] which implements [`Stream`]<
    /// [`FunctionResult`]>. A new value appears on the stream each
    /// time the query function produces a new result.
    ///
    /// The subscription is automatically unsubscribed when it is dropped.
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let mut sub = client.subscribe("listMessages", maplit::btreemap!{}).await?;
    /// while let Some(result) = sub.next().await {
    ///     println!("{result:?}");
    /// }
    /// # Ok(())
    /// # }
    pub async fn subscribe(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
    ) -> anyhow::Result<QuerySubscription> {
        let (tx, rx) = oneshot::channel();

        let udf_path = name.parse()?;
        let request = SubscribeRequest { udf_path, args };

        self.send_request(ClientRequest::Subscribe(
            request,
            tx,
            self.request_sender.clone(),
        ))?;

        let res = rx.await?;
        Ok(res)
    }

    /// Make a oneshot request to a query `name` with `args`.
    ///
    /// Returns a [`FunctionResult`] representing the result of the query.
    ///
    /// This method is syntactic sugar for waiting for the server's first
    /// result on a subscription. It skips a result restored from the
    /// [query cache](ConvexClientBuilder::with_query_cache), which may be
    /// outdated.
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let result = client.query("listMessages", maplit::btreemap!{}).await?;
    /// println!("{result:?}");
    /// # Ok(())
    /// # }
    pub async fn query(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
    ) -> anyhow::Result<FunctionResult> {
        let mut subscription = self.subscribe(name, args).await?;
        loop {
            let result = subscription
                .next()
                .await
                .expect("INTERNAL BUG: Convex Client dropped prematurely.");
            if !subscription.is_cached() {
                return Ok(result);
            }
        }
    }

    /// Perform a mutation `name` with `args` and return a future
    /// containing the return value of the mutation once it completes.
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let result = client.mutation("sendMessage", maplit::btreemap!{
    ///     "body".into() => "Let it be.".into(),
    ///     "author".into() => "The Beatles".into(),
    /// }).await?;
    /// println!("{result:?}");
    /// # Ok(())
    /// # }
    pub async fn mutation(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
    ) -> anyhow::Result<FunctionResult> {
        let (tx, rx) = oneshot::channel();

        let udf_path: UdfPath = name.parse()?;
        let request = MutationRequest {
            udf_path,
            args,
            optimistic_update: None,
        };

        self.send_request(ClientRequest::Mutation(request, tx))?;

        let res = rx.await??;
        Ok(res.await?)
    }

    /// Perform a mutation `name` with `args`, applying `optimistic_update` to
    /// local query results while the mutation is in flight, and return a
    /// future containing the return value of the mutation once it completes.
    ///
    /// The update is rolled back once the mutation's result is reflected in
    /// query results from the server, or when the mutation fails. It may be
    /// called multiple times: if new query results arrive while the mutation
    /// is in flight, the update is replayed on top of them.
    ///
    /// If the update returns an error on its first run, its writes are undone,
    /// the mutation isn't sent, and its error is returned. If it fails when
    /// replayed, it's dropped. The client doesn't catch panics. A panicking
    /// update is a bug: it ends the client's worker task, so this client and
    /// its clones stop working. The update runs on the client's
    /// background task, so it must be fast, must not block, and must not call
    /// back into the client. See [`OptimisticUpdate`](crate::OptimisticUpdate).
    ///
    /// With a [query cache](ConvexClientBuilder::with_query_cache), an update
    /// sees a query as loading until the server has sent its result, even
    /// while subscriptions show a cached one. It runs again on the server's
    /// result, and only then do its changes to that query show.
    ///
    /// An update can set a query to loading with
    /// [`set_query(…, None)`](OptimisticLocalStore::set_query). A
    /// [`QuerySubscription`] polled as a stream of results yields nothing
    /// for that. To be told, consume the subscription through
    /// [`QuerySubscription::states`], which yields
    /// [`QueryState::Loading`](crate::QueryState::Loading).
    ///
    /// ```no_run
    /// # use convex::{ConvexClient, Value};
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let result = client
    ///     .mutation_with_optimistic_update(
    ///         "counter:increment",
    ///         maplit::btreemap! {},
    ///         |store| {
    ///             let path = "counter:get".parse()?;
    ///             let args = maplit::btreemap! {};
    ///             if let Some(&Value::Float64(count)) = store.get_query(&path, &args) {
    ///                 store.set_query(&path, &args, Some((count + 1.0).into()));
    ///             }
    ///             Ok(())
    ///         },
    ///     )
    ///     .await?;
    /// println!("{result:?}");
    /// # Ok(())
    /// # }
    pub async fn mutation_with_optimistic_update<F>(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
        optimistic_update: F,
    ) -> anyhow::Result<FunctionResult>
    where
        F: Fn(&mut OptimisticLocalStore) -> anyhow::Result<()> + Send + Sync + 'static,
    {
        let (tx, rx) = oneshot::channel();

        let udf_path: UdfPath = name.parse()?;
        let request = MutationRequest {
            udf_path,
            args,
            optimistic_update: Some(Box::new(optimistic_update)),
        };

        self.send_request(ClientRequest::Mutation(request, tx))?;

        let res = rx.await??;
        Ok(res.await?)
    }

    /// Perform an action `name` with `args` and return a future
    /// containing the return value of the action once it completes.
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let result = client.action("sendGif", maplit::btreemap!{
    ///     "body".into() => "Tatooine Sunrise.".into(),
    ///     "author".into() => "Luke Skywalker".into(),
    /// }).await?;
    /// println!("{result:?}");
    /// # Ok(())
    /// # }
    pub async fn action(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
    ) -> anyhow::Result<FunctionResult> {
        let (tx, rx) = oneshot::channel();

        let udf_path: UdfPath = name.parse()?;
        let request = ActionRequest { udf_path, args };

        self.send_request(ClientRequest::Action(request, tx))?;

        let res = rx.await?;
        Ok(res.await?)
    }

    /// Get a consistent view of the results of multiple queries (query set).
    ///
    /// Returns a [`QuerySetSubscription`] which
    /// implements [`Stream`]<[`QueryResults`]>.
    /// Each item in the stream contains a consistent view
    /// of the results of all the queries in the query set.
    ///
    /// Queries can be added to the query set via [`ConvexClient::subscribe`].
    /// Queries can be removed from the query set via dropping the
    /// [`QuerySubscription`] token returned by [`ConvexClient::subscribe`].
    ///
    ///
    /// [`QueryResults`] is a copy-on-write mapping from [`SubscriberId`] to
    /// its latest result [`Value`].
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let mut watch = client.watch_all();
    /// let sub1 = client.subscribe("listMessages", maplit::btreemap!{
    ///     "channel".into() => 1.into(),
    /// }).await?;
    /// let sub2 = client.subscribe("listMessages", maplit::btreemap!{
    ///     "channel".into() => 1.into(),
    /// }).await?;
    /// # Ok(())
    /// # }
    pub fn watch_all(&self) -> QuerySetSubscription {
        QuerySetSubscription::new(BroadcastStream::new(self.watch_receiver.resubscribe()))
    }

    /// Like `request_sender.send`, but the error doesn't hold the request,
    /// which isn't `Sync` and so can't be in an [`anyhow::Error`].
    fn send_request(&self, request: ClientRequest) -> anyhow::Result<()> {
        self.request_sender
            .send(request)
            .ok()
            .context("Convex client worker stopped")
    }

    /// Set auth for use when calling Convex functions.
    ///
    /// Set it with a token that you get from your auth provider via their login
    /// flow. If `None` is passed as the token, then auth is unset (logging
    /// out).
    ///
    /// Internally this wraps the static token in a trivial callback and the
    /// same token is re-sent on websocket reconnect.
    ///
    /// With a [query cache](ConvexClientBuilder::with_query_cache), this
    /// returns after the previous user's cached results have been deleted
    /// from storage, if this call changes the user.
    ///
    /// <div class="warning">
    ///
    /// Prefer [`ConvexClient::set_auth_callback``] - it will allow fetching a
    /// fresh token after a websocket reconnect. That's important because
    /// the original token might have expired while the socket was
    /// disconnected.
    ///
    /// </div>
    pub async fn set_auth(&mut self, token: Option<String>) {
        let fetcher: Option<AuthTokenFetcher> = token.map(|t| {
            Box::new(move |_force_refresh: bool| {
                let t = t.clone();
                Box::pin(async move { Ok(AuthenticationToken::User(t)) })
                    as Pin<Box<dyn Future<Output = anyhow::Result<AuthenticationToken>> + Send>>
            }) as AuthTokenFetcher
        });
        self.authenticate_and_save_query_cache(fetcher).await;
    }

    /// Set an auth token fetcher callback for use when calling Convex
    /// functions.
    ///
    /// The callback is invoked immediately (with `force_refresh=false`) and
    /// again on every websocket reconnect (with `force_refresh=true`),
    /// allowing dynamic token refresh.
    ///
    /// This returns without waiting for the callback. Requests made while it
    /// fetches the first token are answered right away and sent after the
    /// token, so they run as the new user. If another call changes auth
    /// before the token arrives, the mutations and actions made in between
    /// fail with "Authentication changed before the request completed".
    ///
    /// While the callback fetches the first token, the client sends nothing
    /// and reads no messages from the server: subscriptions don't update,
    /// results of mutations and actions already in flight wait, and a lost
    /// connection is only acted on once the fetch ends. A callback that can
    /// take long should apply its own timeout.
    ///
    /// Pass `None` to clear the callback and log out. With a
    /// [query cache](ConvexClientBuilder::with_query_cache), passing `None`
    /// returns after the user's cached results have been deleted from
    /// storage. A callback's sign-in deletes the previous user's cached
    /// results only when its first token arrives; to delete them before
    /// that, sign out first.
    pub async fn set_auth_callback(&mut self, fetcher: Option<AuthTokenFetcher>) {
        match fetcher {
            Some(fetcher) => self
                .request_sender
                .send(ClientRequest::Authenticate(Some(fetcher), None))
                .expect("INTERNAL BUG: Worker has gone away"),
            None => self.authenticate_and_save_query_cache(None).await,
        }
    }

    /// Set admin auth for use when calling Convex functions as a deployment
    /// admin. Not typically required.
    ///
    /// You can get a deploy_key from the Convex dashboard's deployment settings
    /// page. Deployment admins can act as users as part of their
    /// development flow to see how a function would act.
    #[doc(hidden)]
    pub async fn set_admin_auth(
        &mut self,
        deploy_key: String,
        acting_as: Option<UserIdentityAttributes>,
    ) {
        let fetcher: AuthTokenFetcher = Box::new(move |_force_refresh: bool| {
            let deploy_key = deploy_key.clone();
            let acting_as = acting_as.clone();
            Box::pin(async move { Ok(AuthenticationToken::Admin(deploy_key, acting_as)) })
        });
        self.authenticate_and_save_query_cache(Some(fetcher)).await;
    }

    /// Sends `fetcher` to the worker as the client's auth. With a query
    /// cache, waits until `worker.rs` has applied it (`finish_auth_change`
    /// signs in, `handle_client_request` signs out) and
    /// `QueryCacheSaver::save` has returned, so a deletion of the previous
    /// user's cached results has reached storage, or one save of it has
    /// failed. For fetchers that return a token without waiting, since the
    /// worker applies the change once the fetcher returns.
    async fn authenticate_and_save_query_cache(&mut self, fetcher: Option<AuthTokenFetcher>) {
        let (applied_sender, applied) = oneshot::channel();
        let applied_sender = self.query_cache_saver.is_some().then_some(applied_sender);
        self.request_sender
            .send(ClientRequest::Authenticate(fetcher, applied_sender))
            .expect("INTERNAL BUG: Worker has gone away");
        if let Some(query_cache_saver) = &self.query_cache_saver {
            if applied.await.is_ok() {
                query_cache_saver.save().await;
            }
        }
    }
}

fn deployment_to_ws_url(mut deployment_url: Url) -> anyhow::Result<Url> {
    let ws_scheme = match deployment_url.scheme() {
        "http" | "ws" => "ws",
        "https" | "wss" => "wss",
        scheme => anyhow::bail!("Unknown scheme {scheme}. Expected http or https."),
    };
    deployment_url
        .set_scheme(ws_scheme)
        .expect("Scheme not supported");
    deployment_url.set_path("api/sync");
    Ok(deployment_url)
}

/// A builder for creating a [`ConvexClient`] with custom configuration.
pub struct ConvexClientBuilder {
    deployment_url: String,
    client_id: Option<String>,
    on_state_change: Option<mpsc::Sender<WebSocketState>>,
    query_cache: Option<(Arc<dyn QueryCacheStorage>, usize)>,
}

impl ConvexClientBuilder {
    /// Create a new [`ConvexClientBuilder`] with the given deployment URL.
    pub fn new(deployment_url: &str) -> Self {
        Self {
            deployment_url: deployment_url.to_string(),
            client_id: None,
            on_state_change: None,
            query_cache: None,
        }
    }

    /// Keep the latest server result of each query in `storage`, so
    /// subscriptions in a later run show it until the server sends a fresh
    /// one, including while offline. The cache keeps the newest results that
    /// fit in `max_bytes`, e.g.
    /// [`DEFAULT_QUERY_CACHE_MAX_BYTES`](crate::DEFAULT_QUERY_CACHE_MAX_BYTES),
    /// and saves at most every 500ms. A save that fails is retried, less
    /// often while it keeps failing. So is a failed
    /// [`QueryCacheStorage::load`], and the client works without a cache until
    /// it succeeds.
    ///
    /// When the user changes, the client saves right away to delete the
    /// previous user's results from storage.
    /// [`set_auth`](ConvexClient::set_auth) and
    /// [`set_auth_callback(None)`](ConvexClient::set_auth_callback) return
    /// after one call to [`QueryCacheStorage::save`] with the deletion, so
    /// once they return the results are gone from storage unless that save
    /// failed. Await them before dropping the last [`ConvexClient`] or
    /// exiting: dropping it stops the client, and a deletion that hasn't
    /// been saved by then, including the retry of a failed save, is lost.
    /// A sign-in with
    /// [`set_auth_callback(Some(..))`](ConvexClient::set_auth_callback)
    /// changes the user when the callback returns its first token, after the
    /// call has returned.
    ///
    /// The cache holds one user's results. At launch, subscriptions show the
    /// results of the user signed in last, until the app signs out or in as
    /// someone else, which deletes them. If the server rejects the user's
    /// token, e.g. because it expired, the cached results are hidden until
    /// the auth callback returns a token for the reconnect, and deleted only
    /// if that token is someone else's. Users are identified by their JWT's
    /// issuer and subject. Results for a token without them aren't cached.
    /// A new token for the same user with other claims, such as another
    /// organization, keeps the results cached under the old claims.
    ///
    /// When the user changes, subscriptions also lose the results the server
    /// sent the previous user in this run. While the client is connected,
    /// existing subscriptions show those until the server has sent the new
    /// user's, as without a query cache. While it's disconnected, or once it
    /// notices that it lost the connection, which can take 30 seconds, they go
    /// back to loading. Subscriptions made after the change start out loading.
    ///
    /// Cached results can be outdated, and results cached for different
    /// queries can come from different times.
    /// [`QuerySubscription::is_cached`] and [`QueryResults::is_cached`] tell
    /// them apart from results the server sent in this run.
    ///
    /// `storage` is any [`QueryCacheStorage`]. With the `sqlite` cargo
    /// feature, `SqliteQueryCacheStorage` keeps the cache in a SQLite file:
    ///
    /// ```no_run
    /// # #[cfg(feature = "sqlite")]
    /// # async fn example() -> anyhow::Result<()> {
    /// # use std::sync::Arc;
    /// # use convex::{ConvexClientBuilder, SqliteQueryCacheStorage, DEFAULT_QUERY_CACHE_MAX_BYTES};
    /// let storage = SqliteQueryCacheStorage::new("query-cache.sqlite")?;
    /// let client = ConvexClientBuilder::new("https://cool-music-123.convex.cloud")
    ///     .with_query_cache(Arc::new(storage), DEFAULT_QUERY_CACHE_MAX_BYTES)
    ///     .build()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_query_cache(
        mut self,
        storage: Arc<dyn QueryCacheStorage>,
        max_bytes: usize,
    ) -> Self {
        self.query_cache = Some((storage, max_bytes));
        self
    }

    /// Set a custom client ID for this client.
    pub fn with_client_id(mut self, client_id: &str) -> Self {
        self.client_id = Some(client_id.to_string());
        self
    }

    /// Set a channel to be notified of changes to the WebSocket connection
    /// state.
    pub fn with_on_state_change(mut self, on_state_change: mpsc::Sender<WebSocketState>) -> Self {
        self.on_state_change = Some(on_state_change);
        self
    }

    /// Build the [`ConvexClient`] with the configured options.
    ///
    /// ```no_run
    /// # use convex::ConvexClientBuilder;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let client = ConvexClientBuilder::new("https://cool-music-123.convex.cloud").build().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn build(self) -> anyhow::Result<ConvexClient> {
        ConvexClient::new_from_builder(self).await
    }
}

#[cfg(test)]
pub mod tests {
    use std::{
        str::FromStr,
        sync::Arc,
        time::Duration,
    };

    use convex_sync_types::{
        types::SerializedArgs,
        AuthenticationToken,
        ClientMessage,
        LogLinesMessage,
        Query,
        QueryId,
        QuerySetModification,
        SessionId,
        StateModification,
        StateVersion,
        UdfPath,
        UserIdentityAttributes,
    };
    use futures::StreamExt;
    use maplit::btreemap;
    use pretty_assertions::assert_eq;
    use serde_json::json;
    use tokio::sync::{
        broadcast,
        mpsc,
    };

    use super::ConvexClient;
    use crate::{
        base_client::FunctionResult,
        client::{
            deployment_to_ws_url,
            query_cache::{
                self,
                QueryCacheStorage,
            },
            worker::worker,
            BaseConvexClient,
        },
        sync::{
            testing::TestProtocolManager,
            ServerMessage,
            SyncProtocol,
        },
        value::Value,
        QueryState,
        QueryStateStream,
        QuerySubscription,
    };

    impl ConvexClient {
        pub async fn with_test_protocol() -> anyhow::Result<(Self, TestProtocolManager)> {
            Self::with_test_protocol_and_query_cache(None).await
        }

        pub async fn with_test_protocol_and_query_cache(
            storage: Option<Arc<dyn QueryCacheStorage>>,
        ) -> anyhow::Result<(Self, TestProtocolManager)> {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
                .try_init();

            // Channels for the `listen` background thread
            let (response_sender, response_receiver) = mpsc::unbounded_channel();
            let (request_sender, request_receiver) = mpsc::unbounded_channel();

            // Listener for when each transaction completes
            let (watch_sender, watch_receiver) = broadcast::channel(1);

            let test_protocol = TestProtocolManager::open(
                "ws://test.com".parse()?,
                response_sender,
                None,
                "rust-0.0.1",
            )
            .await?;
            let (base_client, query_cache_saver) = match storage {
                Some(storage) => {
                    let (base_client, saver) = query_cache::client_with_cache(
                        "http://test.com/",
                        crate::DEFAULT_QUERY_CACHE_MAX_BYTES,
                        storage,
                        request_sender.clone(),
                    )
                    .await;
                    (base_client, Some(saver))
                },
                None => (BaseConvexClient::new(), None),
            };

            let listen_handle = tokio::spawn(worker(
                response_receiver,
                request_receiver,
                watch_sender,
                base_client,
                test_protocol.clone(),
            ));

            let client = ConvexClient {
                listen_handle: Some(Arc::new(listen_handle)),
                request_sender,
                watch_receiver,
                query_cache_saver,
            };
            Ok((client, test_protocol))
        }
    }

    fn fake_mutation_response(result: FunctionResult) -> (ServerMessage, ServerMessage) {
        let (transition_response, new_version) = fake_transition(StateVersion::initial(), vec![]);
        let mutation_response = ServerMessage::MutationResponse {
            request_id: 0,
            result: result.into(),
            ts: Some(new_version.ts),
            log_lines: LogLinesMessage(vec![]),
        };
        (mutation_response, transition_response)
    }

    fn fake_action_response(result: FunctionResult) -> ServerMessage {
        ServerMessage::ActionResponse {
            request_id: 0,
            result: result.into(),
            log_lines: LogLinesMessage(vec![]),
        }
    }

    fn fake_transition(
        start_version: StateVersion,
        modifications: Vec<(QueryId, Value)>,
    ) -> (ServerMessage, StateVersion) {
        let end_version = StateVersion {
            ts: start_version.ts.succ().expect("Succ failed"),
            ..start_version
        };
        (
            ServerMessage::Transition {
                start_version,
                end_version,
                modifications: modifications
                    .into_iter()
                    .map(|(query_id, value)| StateModification::QueryUpdated {
                        query_id,
                        value,
                        journal: None,
                        log_lines: LogLinesMessage(vec![]),
                    })
                    .collect(),
                client_clock_skew: None,
                server_ts: None,
            },
            end_version,
        )
    }

    #[tokio::test]
    async fn test_mutation() -> anyhow::Result<()> {
        let (mut client, mut test_protocol) = ConvexClient::with_test_protocol().await?;
        test_protocol.take_sent().await;

        let mut res =
            tokio::spawn(async move { client.mutation("incrementCounter", btreemap! {}).await });
        test_protocol.wait_until_n_messages_sent(1).await;

        assert_eq!(
            test_protocol.take_sent().await,
            vec![ClientMessage::Mutation {
                request_id: 0,
                udf_path: UdfPath::from_str("incrementCounter")?,
                args: SerializedArgs::from_args(vec![json!({})])?,
                component_path: None,
            }]
        );

        let mutation_result = FunctionResult::Value(Value::Null);
        let (mut_resp, transition) = fake_mutation_response(mutation_result.clone());
        test_protocol.fake_server_response(mut_resp).await?;
        // Should not be ready until transition completes.
        tokio::time::timeout(Duration::from_millis(50), &mut res)
            .await
            .unwrap_err();

        // Once transition is sent, it is ready.
        test_protocol.fake_server_response(transition).await?;
        assert_eq!(res.await??, mutation_result);
        Ok(())
    }

    #[tokio::test]
    async fn test_failed_optimistic_update_returns_error_without_sending() -> anyhow::Result<()> {
        let (mut client, test_protocol) = ConvexClient::with_test_protocol().await?;
        test_protocol.take_sent().await;

        let error = client
            .mutation_with_optimistic_update("incrementCounter", btreemap! {}, |_store| {
                anyhow::bail!("bad update")
            })
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "bad update");

        // The follow-up mutation calls a different function than the failed one, so
        // if `mutation_with_optimistic_update` had sent the failed mutation, the
        // first message sent would not match this one.
        let mut mutation_client = client.clone();
        let _mutation = tokio::spawn(async move {
            mutation_client
                .mutation("decrementCounter", btreemap! {})
                .await
        });
        test_protocol.wait_until_n_messages_sent(1).await;
        assert_eq!(
            test_protocol.take_sent().await,
            vec![ClientMessage::Mutation {
                request_id: 0,
                udf_path: UdfPath::from_str("decrementCounter")?,
                args: SerializedArgs::from_args(vec![json!({})])?,
                component_path: None,
            }]
        );
        Ok(())
    }

    #[test]
    fn test_clients_are_send_and_sync() {
        fn assert_send_and_sync<T: Send + Sync>() {}
        assert_send_and_sync::<BaseConvexClient>();
        assert_send_and_sync::<ConvexClient>();
    }

    #[tokio::test]
    async fn test_states_yield_loading_set_by_an_optimistic_update() -> anyhow::Result<()> {
        let (mut client, mut test_protocol) = ConvexClient::with_test_protocol().await?;
        let subscription = client.subscribe("getValue1", btreemap! {}).await?;
        let query_id = subscription.query_id();
        let mut states = subscription.states();
        assert_eq!(states.next().await, Some(QueryState::Loading));

        let (transition, version) =
            fake_transition(StateVersion::initial(), vec![(query_id, 10.into())]);
        test_protocol.fake_server_response(transition).await?;
        assert_eq!(
            states.next().await,
            Some(QueryState::Result(FunctionResult::Value(10.into())))
        );

        let mut mutation_client = client.clone();
        let mutation = tokio::spawn(async move {
            mutation_client
                .mutation_with_optimistic_update("setValue1", btreemap! {}, |store| {
                    store.set_query(&"getValue1".parse()?, &btreemap! {}, None);
                    Ok(())
                })
                .await
        });
        assert_eq!(states.next().await, Some(QueryState::Loading));
        assert!(!states.user_changed());

        let (transition, version) = fake_transition(version, vec![(query_id, 11.into())]);
        test_protocol
            .fake_server_response(ServerMessage::MutationResponse {
                request_id: 0,
                result: Ok(Value::Null),
                ts: Some(version.ts),
                log_lines: LogLinesMessage(vec![]),
            })
            .await?;
        test_protocol.fake_server_response(transition).await?;
        assert_eq!(
            states.next().await,
            Some(QueryState::Result(FunctionResult::Value(11.into())))
        );
        assert_eq!(mutation.await??, FunctionResult::Value(Value::Null));

        // A transition that leaves the query's result as it was yields nothing.
        let (transition, version) = fake_transition(version, vec![]);
        test_protocol.fake_server_response(transition).await?;
        let (transition, _) = fake_transition(version, vec![(query_id, 12.into())]);
        test_protocol.fake_server_response(transition).await?;
        assert_eq!(
            states.next().await,
            Some(QueryState::Result(FunctionResult::Value(12.into())))
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_mutation_error() -> anyhow::Result<()> {
        let (mut client, mut test_protocol) = ConvexClient::with_test_protocol().await?;
        test_protocol.take_sent().await;

        let res =
            tokio::spawn(async move { client.mutation("incrementCounter", btreemap! {}).await });
        test_protocol.wait_until_n_messages_sent(1).await;
        test_protocol.take_sent().await;

        let mutation_result = FunctionResult::ErrorMessage("JEEPERS".into());
        let (mut_resp, _transition) = fake_mutation_response(mutation_result.clone());
        test_protocol.fake_server_response(mut_resp).await?;
        // Errors should be ready immediately (no transition needed)
        assert_eq!(res.await??, mutation_result);

        Ok(())
    }

    #[tokio::test]
    async fn test_action() -> anyhow::Result<()> {
        let (mut client, mut test_protocol) = ConvexClient::with_test_protocol().await?;
        test_protocol.take_sent().await;

        let action_result = FunctionResult::Value(Value::Null);
        let server_message = fake_action_response(action_result.clone());

        let res = tokio::spawn(async move { client.action("runAction:hello", btreemap! {}).await });
        test_protocol.wait_until_n_messages_sent(1).await;

        assert_eq!(
            test_protocol.take_sent().await,
            vec![ClientMessage::Action {
                request_id: 0,
                udf_path: UdfPath::from_str("runAction:hello")?,
                args: SerializedArgs::from_args(vec![json!({})])?,
                component_path: None,
            }]
        );

        test_protocol.fake_server_response(server_message).await?;
        assert_eq!(res.await??, action_result);
        Ok(())
    }

    #[tokio::test]
    async fn test_auth() -> anyhow::Result<()> {
        let (mut client, test_protocol) = ConvexClient::with_test_protocol().await?;
        test_protocol.take_sent().await;

        // Set token
        client.set_auth(Some("myauthtoken".into())).await;
        test_protocol.wait_until_n_messages_sent(1).await;
        assert_eq!(
            test_protocol.take_sent().await,
            vec![ClientMessage::Authenticate {
                base_version: 0.into(),
                token: AuthenticationToken::User("myauthtoken".into()),
            }]
        );

        // Unset token
        client.set_auth(None).await;
        test_protocol.wait_until_n_messages_sent(1).await;
        assert_eq!(
            test_protocol.take_sent().await,
            vec![ClientMessage::Authenticate {
                base_version: 1.into(),
                token: AuthenticationToken::None,
            }]
        );

        // Set admin auth
        client.set_admin_auth("myadminauth".into(), None).await;
        test_protocol.wait_until_n_messages_sent(1).await;
        assert_eq!(
            test_protocol.take_sent().await,
            vec![ClientMessage::Authenticate {
                base_version: 2.into(),
                token: AuthenticationToken::Admin("myadminauth".into(), None),
            }]
        );

        // Set admin auth acting as user
        let acting_as = UserIdentityAttributes {
            name: Some("Barbara Liskov".into()),
            ..Default::default()
        };
        client
            .set_admin_auth("myadminauth".into(), Some(acting_as.clone()))
            .await;
        test_protocol.wait_until_n_messages_sent(1).await;
        assert_eq!(
            test_protocol.take_sent().await,
            vec![ClientMessage::Authenticate {
                base_version: 3.into(),
                token: AuthenticationToken::Admin("myadminauth".into(), Some(acting_as)),
            }]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_auth_callback() -> anyhow::Result<()> {
        let (mut client, test_protocol) = ConvexClient::with_test_protocol().await?;
        test_protocol.take_sent().await;

        // Set auth via callback
        let fetcher: crate::client::AuthTokenFetcher = Box::new(|_force_refresh| {
            Box::pin(async { Ok(AuthenticationToken::User("callback_token".into())) })
        });
        client.set_auth_callback(Some(fetcher)).await;
        test_protocol.wait_until_n_messages_sent(1).await;
        assert_eq!(
            test_protocol.take_sent().await,
            vec![ClientMessage::Authenticate {
                base_version: 0.into(),
                token: AuthenticationToken::User("callback_token".into()),
            }]
        );

        // Clear auth via callback
        client.set_auth_callback(None).await;
        test_protocol.wait_until_n_messages_sent(1).await;
        assert_eq!(
            test_protocol.take_sent().await,
            vec![ClientMessage::Authenticate {
                base_version: 1.into(),
                token: AuthenticationToken::None,
            }]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_auth_callback_returning_none() -> anyhow::Result<()> {
        let (mut client, test_protocol) = ConvexClient::with_test_protocol().await?;
        test_protocol.take_sent().await;

        // Callback that returns None (no token)
        let fetcher: crate::client::AuthTokenFetcher =
            Box::new(|_force_refresh| Box::pin(async { Ok(AuthenticationToken::None) }));
        client.set_auth_callback(Some(fetcher)).await;
        test_protocol.wait_until_n_messages_sent(1).await;
        assert_eq!(
            test_protocol.take_sent().await,
            vec![ClientMessage::Authenticate {
                base_version: 0.into(),
                token: AuthenticationToken::None,
            }]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_set_auth_uses_callback_path() -> anyhow::Result<()> {
        let (mut client, test_protocol) = ConvexClient::with_test_protocol().await?;
        test_protocol.take_sent().await;

        // set_auth with a token should send the same Authenticate message as before
        client.set_auth(Some("static_token".into())).await;
        test_protocol.wait_until_n_messages_sent(1).await;
        assert_eq!(
            test_protocol.take_sent().await,
            vec![ClientMessage::Authenticate {
                base_version: 0.into(),
                token: AuthenticationToken::User("static_token".into()),
            }]
        );

        // set_auth(None) clears auth
        client.set_auth(None).await;
        test_protocol.wait_until_n_messages_sent(1).await;
        assert_eq!(
            test_protocol.take_sent().await,
            vec![ClientMessage::Authenticate {
                base_version: 1.into(),
                token: AuthenticationToken::None,
            }]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_client_single_subscription() -> anyhow::Result<()> {
        let (mut client, mut test_protocol) = ConvexClient::with_test_protocol().await?;

        let mut subscription1 = client.subscribe("getValue1", btreemap! {}).await?;
        let query_id = subscription1.query_id();
        assert_eq!(
            test_protocol.take_sent().await,
            vec![
                ClientMessage::Connect {
                    session_id: SessionId::nil(),
                    connection_count: 0,
                    last_close_reason: "InitialConnect".to_string(),
                    max_observed_timestamp: None,
                    client_ts: None,
                },
                ClientMessage::ModifyQuerySet {
                    base_version: 0.into(),
                    new_version: 1.into(),
                    modifications: vec![QuerySetModification::Add(Query {
                        query_id,
                        udf_path: "getValue1".parse()?,
                        args: SerializedArgs::from_args(vec![json!({})])?,
                        journal: None,
                        component_path: None,
                    })]
                },
            ]
        );

        test_protocol
            .fake_server_response(
                fake_transition(
                    StateVersion::initial(),
                    vec![(subscription1.query_id(), 10.into())],
                )
                .0,
            )
            .await?;
        assert_eq!(
            subscription1.next().await,
            Some(FunctionResult::Value(10.into()))
        );
        assert_eq!(
            client.query("getValue1", btreemap! {}).await?,
            FunctionResult::Value(10.into())
        );

        drop(subscription1);
        test_protocol.wait_until_n_messages_sent(1).await;
        assert_eq!(
            test_protocol.take_sent().await,
            vec![ClientMessage::ModifyQuerySet {
                base_version: 1.into(),
                new_version: 2.into(),
                modifications: vec![QuerySetModification::Remove { query_id }],
            }]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_client_subscribe_unsubscribe_subscribe() -> anyhow::Result<()> {
        let (mut client, mut test_protocol) = ConvexClient::with_test_protocol().await?;
        let subscription1b: QuerySubscription;
        {
            // This subscription goes out of scope and unsubscribes at the end of this
            // block. The internal num_subscribers value gets decremented.
            let _ignored = client.subscribe("getValue1", btreemap! {}).await?;
            subscription1b = client.subscribe("getValue1", btreemap! {}).await?;
        }
        // In the buggy scenario, this subscription gets an ID via num_subscribers ID
        // that matches subscription1b. That triggers a panic.
        let subscription1c = client.subscribe("getValue1", btreemap! {}).await?;
        test_protocol.take_sent().await;
        let mut watch = client.watch_all();

        test_protocol
            .fake_server_response(
                fake_transition(StateVersion::initial(), vec![(QueryId::new(0), 10.into())]).0,
            )
            .await?;

        let results = watch.next().await.expect("Watch should have results");
        assert_eq!(
            results.get(&subscription1b),
            Some(&FunctionResult::Value(10.into()))
        );
        assert_eq!(
            results.get(&subscription1c),
            Some(&FunctionResult::Value(10.into()))
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_client_consistent_view_watch() -> anyhow::Result<()> {
        let (mut client, mut test_protocol) = ConvexClient::with_test_protocol().await?;
        let subscription1 = client.subscribe("getValue1", btreemap! {}).await?;
        let subscription2a = client.subscribe("getValue2", btreemap! {}).await?;
        let subscription2b = client.subscribe("getValue2", btreemap! {}).await?;
        let subscription3 = client.subscribe("getValue3", btreemap! {}).await?;
        test_protocol.take_sent().await;
        let mut watch = client.watch_all();

        test_protocol
            .fake_server_response(
                fake_transition(
                    StateVersion::initial(),
                    vec![(QueryId::new(0), 10.into()), (QueryId::new(1), 20.into())],
                )
                .0,
            )
            .await?;

        let results = watch.next().await.expect("Watch should have results");
        assert_eq!(
            results.get(&subscription1),
            Some(&FunctionResult::Value(10.into()))
        );
        assert_eq!(
            results.get(&subscription2a),
            Some(&FunctionResult::Value(20.into()))
        );
        assert_eq!(
            results.get(&subscription2b),
            Some(&FunctionResult::Value(20.into()))
        );
        assert_eq!(results.get(&subscription3), None);
        assert_eq!(
            results.iter().collect::<Vec<_>>(),
            vec![
                (subscription1.id(), Some(&FunctionResult::Value(10.into()))),
                (subscription2a.id(), Some(&FunctionResult::Value(20.into()))),
                (subscription2b.id(), Some(&FunctionResult::Value(20.into()))),
                (subscription3.id(), None,),
            ]
        );

        // Ideally a new watch should immediately give you results, but we don't have
        // that yet. Need to replace tokio::broadcast with something that buffers 1
        // item.
        //let mut watch2 = client.watch();
        //let results = watch.next().await.expect("Watch should have results");
        //assert_eq!(results.len(), 3);

        Ok(())
    }

    #[tokio::test]
    async fn test_drop_client() -> anyhow::Result<()> {
        let (mut client, _test_protocol) = ConvexClient::with_test_protocol().await?;
        let mut subscription1 = client.subscribe("getValue1", btreemap! {}).await?;
        drop(client);
        tokio::task::yield_now().await;
        assert!(subscription1.next().await.is_none());
        drop(subscription1);
        Ok(())
    }

    #[tokio::test]
    async fn test_client_separate_queries() -> anyhow::Result<()> {
        let (mut client, test_protocol) = ConvexClient::with_test_protocol().await?;

        // All three of these should be considered separate
        let subscription1 = client.subscribe("getValue1", btreemap! {}).await?;
        let subscription2 = client.subscribe("getValue2", btreemap! {}).await?;
        let subscription3 = client
            .subscribe("getValue2", btreemap! {"hello".into() => "world".into()})
            .await?;
        assert_ne!(subscription1.query_id(), subscription2.query_id());
        assert_ne!(subscription2.query_id(), subscription3.query_id());

        assert_eq!(
            test_protocol.take_sent().await,
            vec![
                ClientMessage::Connect {
                    session_id: SessionId::nil(),
                    connection_count: 0,
                    last_close_reason: "InitialConnect".to_string(),
                    max_observed_timestamp: None,
                    client_ts: None,
                },
                ClientMessage::ModifyQuerySet {
                    base_version: 0.into(),
                    new_version: 1.into(),
                    modifications: vec![QuerySetModification::Add(Query {
                        query_id: subscription1.query_id(),
                        udf_path: "getValue1".parse()?,
                        args: SerializedArgs::from_args(vec![json!({})])?,
                        journal: None,
                        component_path: None,
                    })]
                },
                ClientMessage::ModifyQuerySet {
                    base_version: 1.into(),
                    new_version: 2.into(),
                    modifications: vec![QuerySetModification::Add(Query {
                        query_id: subscription2.query_id(),
                        udf_path: "getValue2".parse()?,
                        args: SerializedArgs::from_args(vec![json!({})])?,
                        journal: None,
                        component_path: None,
                    })]
                },
                ClientMessage::ModifyQuerySet {
                    base_version: 2.into(),
                    new_version: 3.into(),
                    modifications: vec![QuerySetModification::Add(Query {
                        query_id: subscription3.query_id(),
                        udf_path: "getValue2".parse()?,
                        args: SerializedArgs::from_args(vec![json!({"hello": "world"})])?,
                        journal: None,
                        component_path: None,
                    })]
                },
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_client_two_identical_queries() -> anyhow::Result<()> {
        let (mut client, mut test_protocol) = ConvexClient::with_test_protocol().await?;

        // These two should be considered the same query.
        let mut subscription1 = client.subscribe("getValue", btreemap! {}).await?;
        let mut subscription2 = client.subscribe("getValue", btreemap! {}).await?;

        assert_ne!(subscription1.subscriber_id, subscription2.subscriber_id);
        assert_eq!(subscription1.query_id(), subscription2.query_id());
        let query_id = subscription1.query_id();

        assert_eq!(
            test_protocol.take_sent().await,
            vec![
                ClientMessage::Connect {
                    session_id: SessionId::nil(),
                    connection_count: 0,
                    last_close_reason: "InitialConnect".to_string(),
                    max_observed_timestamp: None,
                    client_ts: None,
                },
                ClientMessage::ModifyQuerySet {
                    base_version: 0.into(),
                    new_version: 1.into(),
                    modifications: vec![QuerySetModification::Add(Query {
                        query_id,
                        udf_path: "getValue".parse()?,
                        args: SerializedArgs::from_args(vec![json!({})])?,
                        journal: None,
                        component_path: None,
                    })]
                },
            ]
        );

        let mut version = StateVersion::initial();
        for i in 1..5 {
            let (transition, new_version) = fake_transition(version, vec![(query_id, i.into())]);
            test_protocol.fake_server_response(transition).await?;
            version = new_version;

            assert_eq!(
                subscription1.next().await,
                Some(FunctionResult::Value(i.into()))
            );
            assert_eq!(
                subscription2.next().await,
                Some(FunctionResult::Value(i.into()))
            );
        }

        // A new subscription should auto-initialize with the value if available
        let mut subscription3 = client.subscribe("getValue", btreemap! {}).await?;
        assert_eq!(
            subscription3.next().await,
            Some(FunctionResult::Value(4.into())),
        );

        // Dropping sub1 and sub2 should still maintain subscription
        drop(subscription1);
        drop(subscription2);
        let (transition, _new_version) = fake_transition(version, vec![(query_id, 5.into())]);
        test_protocol.fake_server_response(transition).await?;
        assert_eq!(
            subscription3.next().await,
            Some(FunctionResult::Value(5.into())),
        );

        Ok(())
    }

    #[test]
    fn test_deployment_url() -> anyhow::Result<()> {
        assert_eq!(
            deployment_to_ws_url("http://flying-shark-123.convex.cloud".parse()?)?.to_string(),
            "ws://flying-shark-123.convex.cloud/api/sync",
        );
        assert_eq!(
            deployment_to_ws_url("https://flying-shark-123.convex.cloud".parse()?)?.to_string(),
            "wss://flying-shark-123.convex.cloud/api/sync",
        );
        assert_eq!(
            deployment_to_ws_url("ws://flying-shark-123.convex.cloud".parse()?)?.to_string(),
            "ws://flying-shark-123.convex.cloud/api/sync",
        );
        assert_eq!(
            deployment_to_ws_url("wss://flying-shark-123.convex.cloud".parse()?)?.to_string(),
            "wss://flying-shark-123.convex.cloud/api/sync",
        );
        assert_eq!(
            deployment_to_ws_url("ftp://flying-shark-123.convex.cloud".parse()?)
                .unwrap_err()
                .to_string(),
            "Unknown scheme ftp. Expected http or https.",
        );
        Ok(())
    }

    /// The kinds of the messages sent, with the token of each `Authenticate`.
    async fn sent_auth_and_query_sets(
        test_protocol: &TestProtocolManager,
    ) -> Vec<Option<AuthenticationToken>> {
        test_protocol
            .take_sent()
            .await
            .into_iter()
            .map(|message| match message {
                ClientMessage::Authenticate { token, .. } => Some(token),
                ClientMessage::ModifyQuerySet { .. } => None,
                other => panic!("unexpected message {other:?}"),
            })
            .collect()
    }

    #[tokio::test]
    async fn test_requests_are_answered_while_the_auth_fetcher_runs() -> anyhow::Result<()> {
        let (mut client, test_protocol) = ConvexClient::with_test_protocol().await?;
        test_protocol.take_sent().await;

        // An app that launches offline may have a fetcher that waits on the
        // network.
        let release = Arc::new(tokio::sync::Notify::new());
        let fetcher_release = release.clone();
        let fetcher: crate::client::AuthTokenFetcher = Box::new(move |_force_refresh| {
            let release = fetcher_release.clone();
            Box::pin(async move {
                release.notified().await;
                Ok(AuthenticationToken::User("alice".into()))
            })
        });
        client.set_auth_callback(Some(fetcher)).await;
        let _subscription =
            tokio::time::timeout(Duration::from_secs(1), client.subscribe("q", btreemap! {}))
                .await
                .expect("subscribe waited for the auth fetcher")?;

        // The subscription was made after signing in, so its query is sent
        // after the token.
        release.notify_one();
        test_protocol.wait_until_n_messages_sent(2).await;
        assert_eq!(
            sent_auth_and_query_sets(&test_protocol).await,
            vec![Some(AuthenticationToken::User("alice".into())), None]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_auth_fetcher_that_never_returns_can_be_replaced() -> anyhow::Result<()> {
        let (mut client, test_protocol) = ConvexClient::with_test_protocol().await?;
        test_protocol.take_sent().await;

        let never: crate::client::AuthTokenFetcher =
            Box::new(|_force_refresh| Box::pin(std::future::pending()));
        client.set_auth_callback(Some(never)).await;
        let _subscription =
            tokio::time::timeout(Duration::from_secs(1), client.subscribe("q", btreemap! {}))
                .await
                .expect("subscribe waited for the auth fetcher")?;

        client.set_auth(Some("bob".into())).await;
        test_protocol.wait_until_n_messages_sent(2).await;
        assert_eq!(
            sent_auth_and_query_sets(&test_protocol).await,
            vec![Some(AuthenticationToken::User("bob".into())), None]
        );

        // The worker has stopped waiting for the first fetcher: it sends
        // later requests.
        let _subscription = client.subscribe("q2", btreemap! {}).await?;
        test_protocol.wait_until_n_messages_sent(1).await;
        assert_eq!(sent_auth_and_query_sets(&test_protocol).await, vec![None]);
        Ok(())
    }

    #[tokio::test]
    async fn test_auth_fetcher_that_never_returns_can_be_replaced_many_times() -> anyhow::Result<()>
    {
        let (mut client, test_protocol) = ConvexClient::with_test_protocol().await?;
        test_protocol.take_sent().await;

        // An offline app signs in again each time it retries, and no callback
        // returns a token. A worker that waited for each sign-in inside the
        // wait for the previous one would overflow its stack.
        for _ in 0..5_000 {
            let never: crate::client::AuthTokenFetcher =
                Box::new(|_force_refresh| Box::pin(std::future::pending()));
            client.set_auth_callback(Some(never)).await;
        }
        let _subscription =
            tokio::time::timeout(Duration::from_secs(5), client.subscribe("q", btreemap! {}))
                .await
                .expect("subscribe waited for the auth fetcher")?;

        client.set_auth(Some("bob".into())).await;
        test_protocol.wait_until_n_messages_sent(2).await;
        assert_eq!(
            sent_auth_and_query_sets(&test_protocol).await,
            vec![Some(AuthenticationToken::User("bob".into())), None]
        );
        Ok(())
    }

    /// Makes a mutation while a sign-in as alice is fetching its token, then
    /// replaces that sign-in with `replacement`. The mutation was made for
    /// alice, so it must fail rather than be sent after `replacement`'s
    /// token.
    async fn replace_sign_in_with_a_mutation_waiting(
        replacement: Option<&str>,
    ) -> anyhow::Result<()> {
        let (mut client, test_protocol) = ConvexClient::with_test_protocol().await?;
        test_protocol.take_sent().await;

        let alice: crate::client::AuthTokenFetcher =
            Box::new(|_force_refresh| Box::pin(std::future::pending()));
        client.set_auth_callback(Some(alice)).await;
        // `BaseConvexClient::mutation_with_optimistic_update` runs the update
        // when the worker takes the mutation, so `accepted` proves the worker
        // took it before the sign-in is replaced.
        let accepted = Arc::new(tokio::sync::Notify::new());
        let mutation_accepted = accepted.clone();
        let mut mutation_client = client.clone();
        let mutation = tokio::spawn(async move {
            mutation_client
                .mutation_with_optimistic_update("messages:send", btreemap! {}, move |_| {
                    mutation_accepted.notify_one();
                    Ok(())
                })
                .await
        });
        tokio::time::timeout(Duration::from_secs(1), accepted.notified()).await?;

        client.set_auth(replacement.map(String::from)).await;
        let result = tokio::time::timeout(Duration::from_secs(1), mutation)
            .await
            .expect("the mutation didn't fail when its sign-in was replaced")??;
        assert_eq!(
            result,
            FunctionResult::ErrorMessage(
                "Authentication changed before the request completed".into()
            )
        );

        // Only the replacement's token and the query are sent.
        let _subscription = client.subscribe("q", btreemap! {}).await?;
        test_protocol.wait_until_n_messages_sent(2).await;
        let token = match replacement {
            Some(token) => AuthenticationToken::User(token.into()),
            None => AuthenticationToken::None,
        };
        assert_eq!(
            sent_auth_and_query_sets(&test_protocol).await,
            vec![Some(token), None]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_mutation_fails_when_another_user_replaces_its_pending_sign_in(
    ) -> anyhow::Result<()> {
        replace_sign_in_with_a_mutation_waiting(Some("bob")).await
    }

    #[tokio::test]
    async fn test_mutation_fails_when_signing_out_replaces_its_pending_sign_in(
    ) -> anyhow::Result<()> {
        replace_sign_in_with_a_mutation_waiting(None).await
    }

    #[tokio::test]
    async fn test_requests_are_answered_while_offline() -> anyhow::Result<()> {
        let (mut client, test_protocol) = ConvexClient::with_test_protocol().await?;
        test_protocol.take_sent().await;
        test_protocol.set_offline(true);

        let answered = tokio::time::timeout(Duration::from_secs(1), async {
            let a = client.subscribe("getValue1", btreemap! {}).await?;
            let b = client.subscribe("getValue2", btreemap! {}).await?;
            anyhow::Ok((a, b))
        })
        .await;
        let (_a, _b) = answered.expect("subscribe blocked while offline")?;
        assert!(test_protocol.take_sent().await.is_empty());

        // Once connected, the queued messages go out in order.
        test_protocol.set_offline(false);
        test_protocol.wait_until_n_messages_sent(2).await;
        let versions: Vec<_> = test_protocol
            .take_sent()
            .await
            .into_iter()
            .map(|message| match message {
                ClientMessage::ModifyQuerySet {
                    base_version,
                    new_version,
                    ..
                } => (base_version, new_version),
                other => panic!("unexpected message {other:?}"),
            })
            .collect();
        assert_eq!(versions, vec![(0.into(), 1.into()), (1.into(), 2.into())]);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_query_cache_restores_results_in_the_next_run() -> anyhow::Result<()> {
        let storage = Arc::new(MemoryStorage::default());
        let (mut client, mut test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage.clone())).await?;
        let mut subscription = client.subscribe("getValue1", btreemap! {}).await?;
        test_protocol.wait_until_n_messages_sent(1).await;
        test_protocol
            .fake_server_response(
                fake_transition(
                    StateVersion::initial(),
                    vec![(subscription.query_id(), 10.into())],
                )
                .0,
            )
            .await?;
        assert_eq!(
            subscription.next().await,
            Some(FunctionResult::Value(10.into()))
        );
        assert!(!subscription.is_cached());
        tokio::time::timeout(Duration::from_secs(5), async {
            while storage.load().unwrap().is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        drop(subscription);
        drop(client);

        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage)).await?;
        let mut subscription = client.subscribe("getValue1", btreemap! {}).await?;
        assert_eq!(
            subscription.next().await,
            Some(FunctionResult::Value(10.into()))
        );
        assert!(subscription.is_cached());
        Ok(())
    }

    /// Each client opens the file again, as it does after the app restarts.
    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn test_sqlite_file_keeps_results_until_their_user_signs_out() -> anyhow::Result<()> {
        use crate::SqliteQueryCacheStorage;

        let path = std::env::temp_dir().join(format!(
            "convex-query-cache-test-restart-{}.sqlite",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let open = || anyhow::Ok(Arc::new(SqliteQueryCacheStorage::new(&path)?));
        let has_cached_value = || {
            let snapshot = open().unwrap().load().unwrap().unwrap_or_default();
            String::from_utf8_lossy(&snapshot).contains("getValue1")
        };
        cache_value(open()?, Some(user_jwt("alice")), has_cached_value).await?;

        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(open()?)).await?;
        let mut states = client.subscribe("getValue1", btreemap! {}).await?.states();
        let value = QueryState::Result(FunctionResult::Value(10.into()));
        assert_eq!(states.next().await, Some(value));
        assert!(states.is_cached());
        // `set_auth` returns once the deletion is in the file.
        client.set_auth(None).await;
        assert!(!has_cached_value());
        drop(states);
        drop(client);

        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(open()?)).await?;
        let mut states = client.subscribe("getValue1", btreemap! {}).await?.states();
        assert_eq!(states.next().await, Some(QueryState::Loading));
        std::fs::remove_file(&path)?;
        Ok(())
    }

    /// How long to wait for the save task to call `load` again, at most
    /// `MAX_RETRY_BACKOFF` and its jitter after the last time.
    const LOAD_RETRY: Duration = Duration::from_secs(60);

    #[tokio::test(start_paused = true)]
    async fn test_results_that_failed_to_load_show_once_they_can_be_read() -> anyhow::Result<()> {
        let storage = storage_with_cached_value_for(Some(user_jwt("alice"))).await?;
        storage.set_locked(true);
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage.clone())).await?;
        client.set_auth(Some(user_jwt("alice"))).await;
        let mut states = client.subscribe("getValue1", btreemap! {}).await?.states();
        assert_eq!(states.next().await, Some(QueryState::Loading));
        tokio::time::sleep(Duration::from_secs(300)).await;

        // The phone is unlocked, so the file can be read and written. The
        // client loads it before saving the empty snapshot it has for alice
        // over it, so her results are kept.
        storage.set_locked(false);
        assert_eq!(
            tokio::time::timeout(LOAD_RETRY, states.next()).await?,
            Some(QueryState::Result(FunctionResult::Value(10.into())))
        );
        assert!(states.is_cached());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_results_the_server_sends_before_the_cache_loads_are_cached() -> anyhow::Result<()>
    {
        let storage = storage_with_cached_value().await?;
        storage.set_unreadable(true);
        let (mut client, mut test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage.clone())).await?;
        let subscription = client.subscribe("getValue2", btreemap! {}).await?;
        test_protocol.wait_until_n_messages_sent(1).await;
        let transition = fake_transition(
            StateVersion::initial(),
            vec![(subscription.query_id(), 20.into())],
        );
        test_protocol.fake_server_response(transition.0).await?;
        let mut states = subscription.states();
        let server_result = QueryState::Result(FunctionResult::Value(20.into()));
        while states.next().await != Some(server_result.clone()) {}

        storage.set_unreadable(false);
        tokio::time::sleep(LOAD_RETRY).await;
        assert!(!states.is_cached());
        // The next run has both the result saved earlier and the server's.
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage)).await?;
        for (query, value) in [("getValue1", 10), ("getValue2", 20)] {
            let mut states = client.subscribe(query, btreemap! {}).await?.states();
            assert_eq!(
                states.next().await,
                Some(QueryState::Result(FunctionResult::Value(value.into()))),
                "{query}"
            );
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_results_that_failed_to_load_never_show_to_someone_else() -> anyhow::Result<()> {
        let storage = storage_with_cached_value_for(Some(user_jwt("alice"))).await?;
        storage.set_locked(true);
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage.clone())).await?;
        // Nobody knows yet that the snapshot isn't bob's.
        client.set_auth(Some(user_jwt("bob"))).await;
        let mut states = client.subscribe("getValue1", btreemap! {}).await?.states();
        assert_eq!(states.next().await, Some(QueryState::Loading));

        storage.set_locked(false);
        assert!(tokio::time::timeout(LOAD_RETRY, states.next())
            .await
            .is_err());
        assert!(!storage.has_cached_value());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_signing_in_replaces_a_snapshot_that_can_be_written_but_not_read(
    ) -> anyhow::Result<()> {
        let storage = storage_with_cached_value_for(Some(user_jwt("alice"))).await?;
        storage.set_unreadable(true);
        {
            let (mut client, _test_protocol) =
                ConvexClient::with_test_protocol_and_query_cache(Some(storage.clone())).await?;
            // The client can't tell whether the snapshot is bob's, so it
            // replaces it rather than leave it for a later run to show him.
            // That loses alice's results, and would lose bob's own too.
            // `set_auth` returns once the replacement is saved.
            client.set_auth(Some(user_jwt("bob"))).await;
            assert!(!storage.has_cached_value());
        }

        // In the next run the file can be read, and bob's token can't be
        // fetched yet, so nothing says whose results it holds.
        storage.set_unreadable(false);
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage.clone())).await?;
        let mut states = client.subscribe("getValue1", btreemap! {}).await?.states();
        assert_eq!(states.next().await, Some(QueryState::Loading));
        assert_eq!(state_within_200ms(&mut states).await, None);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_signing_out_deletes_results_that_failed_to_load() -> anyhow::Result<()> {
        let storage = storage_with_cached_value().await?;
        storage.set_unreadable(true);
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage.clone())).await?;
        client.set_auth(None).await;
        assert!(!storage.has_cached_value());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_changing_user_deletes_results_that_failed_to_load() -> anyhow::Result<()> {
        let storage = storage_with_cached_value_for(Some(user_jwt("alice"))).await?;
        storage.set_locked(true);
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage.clone())).await?;
        client.set_auth(Some(user_jwt("alice"))).await;
        client.set_auth(Some(user_jwt("bob"))).await;
        let mut states = client.subscribe("getValue1", btreemap! {}).await?.states();
        assert_eq!(states.next().await, Some(QueryState::Loading));

        // Alice's snapshot can be read now, but bob signed in after her.
        storage.set_locked(false);
        assert!(tokio::time::timeout(LOAD_RETRY, states.next())
            .await
            .is_err());
        assert!(!storage.has_cached_value());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_query_waits_for_the_server_rather_than_return_a_cached_result(
    ) -> anyhow::Result<()> {
        let storage = storage_with_cached_value().await?;
        let (mut client, mut test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage)).await?;
        let subscription = client.subscribe("getValue1", btreemap! {}).await?;
        test_protocol.wait_until_n_messages_sent(1).await;
        let mut query_client = client.clone();
        let query =
            tokio::spawn(async move { query_client.query("getValue1", btreemap! {}).await });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!query.is_finished(), "query returned the cached result");
        let transition = fake_transition(
            StateVersion::initial(),
            vec![(subscription.query_id(), 20.into())],
        );
        test_protocol.fake_server_response(transition.0).await?;
        assert_eq!(query.await??, FunctionResult::Value(20.into()));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_saving_the_query_cache_doesnt_reset_the_reconnect_backoff() -> anyhow::Result<()>
    {
        let storage = Arc::new(MemoryStorage::default());
        let (mut client, mut test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage)).await?;
        let _subscription = client.subscribe("getValue1", btreemap! {}).await?;
        test_protocol.wait_until_n_messages_sent(1).await;
        let mut longest_delay = Duration::ZERO;
        for _ in 0..8 {
            // Long enough for the save task to ask for a snapshot.
            tokio::time::sleep(Duration::from_secs(1)).await;
            test_protocol.take_sent().await;
            let failed_at = tokio::time::Instant::now();
            test_protocol
                .fake_server_response(ServerMessage::FatalError {
                    error_message: "overloaded".into(),
                })
                .await?;
            // The client resends its query once it has reconnected.
            while test_protocol.take_sent().await.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            longest_delay = longest_delay.max(failed_at.elapsed());
        }
        // `Backoff` waits a random part of a limit that starts at 100ms and
        // doubles with each failure, up to 12.8s here. If a save reset it, the
        // limit would stay at 100ms. Otherwise all eight delays are under
        // 200ms only about once in 2 million runs.
        assert!(
            longest_delay > Duration::from_millis(200),
            "{longest_delay:?}"
        );
        Ok(())
    }

    /// Storage in memory, whose first `failing_saves` saves fail.
    #[derive(Default)]
    struct MemoryStorage {
        snapshot: parking_lot::Mutex<Option<Vec<u8>>>,
        failing_saves: std::sync::atomic::AtomicUsize,
        unreadable: std::sync::atomic::AtomicBool,
        locked: std::sync::atomic::AtomicBool,
    }

    impl MemoryStorage {
        /// Sets whether `load` fails. Saves still work, as replacing a file
        /// does when its contents can't be read.
        fn set_unreadable(&self, unreadable: bool) {
            self.unreadable
                .store(unreadable, std::sync::atomic::Ordering::SeqCst);
        }

        /// Sets whether both `load` and `save` fail, as they do on iOS for a
        /// protected file before the phone is first unlocked.
        fn set_locked(&self, locked: bool) {
            self.locked
                .store(locked, std::sync::atomic::Ordering::SeqCst);
        }

        /// Whether the saved snapshot has a result for the query `getValue1`.
        fn has_cached_value(&self) -> bool {
            let snapshot = self.snapshot.lock().clone().unwrap_or_default();
            String::from_utf8_lossy(&snapshot).contains("getValue1")
        }
    }

    impl QueryCacheStorage for MemoryStorage {
        fn load(&self) -> anyhow::Result<Option<Vec<u8>>> {
            use std::sync::atomic::Ordering;
            anyhow::ensure!(!self.locked.load(Ordering::SeqCst), "file is locked");
            anyhow::ensure!(
                !self.unreadable.load(Ordering::SeqCst),
                "file can't be read"
            );
            Ok(self.snapshot.lock().clone())
        }

        fn save(&self, snapshot: &[u8]) -> anyhow::Result<()> {
            use std::sync::atomic::Ordering;
            anyhow::ensure!(!self.locked.load(Ordering::SeqCst), "file is locked");
            let failing =
                self.failing_saves
                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
            anyhow::ensure!(failing.is_err(), "disk full");
            *self.snapshot.lock() = Some(snapshot.to_vec());
            Ok(())
        }
    }

    /// Storage holding a result for `getValue1` that a client without auth
    /// saved in an earlier run.
    async fn storage_with_cached_value() -> anyhow::Result<Arc<MemoryStorage>> {
        storage_with_cached_value_for(None).await
    }

    /// Like `storage_with_cached_value`, for a client signed in with `token`.
    async fn storage_with_cached_value_for(
        token: Option<String>,
    ) -> anyhow::Result<Arc<MemoryStorage>> {
        let storage = Arc::new(MemoryStorage::default());
        cache_value(storage.clone(), token, || storage.has_cached_value()).await?;
        Ok(storage)
    }

    /// Runs a client that uses `token` and gets a result for `getValue1`, until
    /// `is_saved` returns true.
    async fn cache_value(
        storage: Arc<dyn QueryCacheStorage>,
        token: Option<String>,
        is_saved: impl Fn() -> bool,
    ) -> anyhow::Result<()> {
        let (mut client, mut test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage)).await?;
        let signed_in = token.is_some();
        if signed_in {
            client.set_auth(token).await;
        }
        let mut subscription = client.subscribe("getValue1", btreemap! {}).await?;
        test_protocol.wait_until_n_messages_sent(1).await;
        let (mut transition, _) = fake_transition(
            StateVersion::initial(),
            vec![(subscription.query_id(), 10.into())],
        );
        if let (true, ServerMessage::Transition { end_version, .. }) = (signed_in, &mut transition)
        {
            end_version.identity.incr();
        }
        test_protocol.fake_server_response(transition).await?;
        subscription.next().await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !is_saved() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_failed_save_is_retried() -> anyhow::Result<()> {
        let storage = storage_with_cached_value().await?;
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage.clone())).await?;

        // Bob signs in, which deletes the anonymous user's cached result.
        // The save of that deletion fails, and nothing changes the cache
        // again.
        storage
            .failing_saves
            .store(1, std::sync::atomic::Ordering::SeqCst);
        client.set_auth(Some(user_jwt("bob"))).await;
        tokio::time::timeout(Duration::from_secs(60), async {
            while storage.has_cached_value() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| anyhow::anyhow!("the deletion was never saved"))?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_changing_user_saves_the_deletion_right_away() -> anyhow::Result<()> {
        let storage = storage_with_cached_value().await?;
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage.clone())).await?;
        // Let the save task take its first tick, which finds nothing to save.
        tokio::time::sleep(Duration::from_millis(1)).await;

        // Time is paused and this test doesn't sleep again, so the save
        // task's next tick never comes.
        client.set_auth(Some(user_jwt("bob"))).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while storage.has_cached_value() {
            assert!(
                std::time::Instant::now() < deadline,
                "the deletion waited for the next tick"
            );
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_changing_user_then_dropping_the_client_saves_the_deletion() -> anyhow::Result<()>
    {
        let storage = storage_with_cached_value().await?;
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage.clone())).await?;

        // Dropping the last `ConvexClient` aborts the worker, so the deletion
        // has to be in storage by the time `set_auth` returns.
        client.set_auth(Some(user_jwt("bob"))).await;
        drop(client);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(
            !storage.has_cached_value(),
            "the previous user's result is still in storage"
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_changing_user_returns_after_one_failed_save() -> anyhow::Result<()> {
        let storage = storage_with_cached_value().await?;
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage.clone())).await?;
        storage
            .failing_saves
            .store(usize::MAX, std::sync::atomic::Ordering::SeqCst);

        let started = tokio::time::Instant::now();
        client.set_auth(Some(user_jwt("bob"))).await;
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(storage.has_cached_value());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_signing_out_while_saves_back_off_saves_the_deletion_right_away(
    ) -> anyhow::Result<()> {
        let storage = storage_with_cached_value().await?;
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage.clone())).await?;

        // Alice signs in, and saving the deletion of the anonymous user's
        // result keeps failing until the save task waits up to
        // `MAX_RETRY_BACKOFF` between attempts.
        storage
            .failing_saves
            .store(usize::MAX, std::sync::atomic::Ordering::SeqCst);
        client.set_auth(Some(user_jwt("alice"))).await;
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert!(storage.has_cached_value());

        // Storage recovers, and alice signs out during a wait.
        storage
            .failing_saves
            .store(0, std::sync::atomic::Ordering::SeqCst);
        let started = tokio::time::Instant::now();
        client.set_auth(None).await;
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "the save waited {:?} for the retry backoff",
            started.elapsed()
        );
        assert!(!storage.has_cached_value());
        Ok(())
    }

    fn user_jwt(subject: &str) -> String {
        let claims = json!({ "iss": "https://auth.example.com", "sub": subject });
        let payload = base64::encode_config(claims.to_string(), base64::URL_SAFE_NO_PAD);
        format!("header.{payload}.signature")
    }

    #[tokio::test]
    async fn test_rejected_token_tells_subscribers_the_cached_result_is_gone() -> anyhow::Result<()>
    {
        let storage = storage_with_cached_value_for(Some(user_jwt("alice"))).await?;
        let (mut client, mut test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage)).await?;
        client.set_auth(Some(user_jwt("alice"))).await;
        let mut watch = client.watch_all();
        let subscription = client.subscribe("getValue1", btreemap! {}).await?;
        assert!(subscription.is_cached());
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let results = watch
                    .next()
                    .await
                    .ok_or_else(|| anyhow::anyhow!("watch_all ended"))?;
                if results.get(subscription.id()).is_some() {
                    return anyhow::Ok(());
                }
            }
        })
        .await
        .map_err(|_| anyhow::anyhow!("watch_all never saw the cached result"))??;

        test_protocol
            .fake_server_response(ServerMessage::AuthError {
                error_message: "token expired".into(),
                base_version: None,
                auth_update_attempted: None,
            })
            .await?;
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let results = watch
                    .next()
                    .await
                    .ok_or_else(|| anyhow::anyhow!("watch_all ended"))?;
                if results.get(subscription.id()).is_none() {
                    return anyhow::Ok(());
                }
            }
        })
        .await
        .map_err(|_| anyhow::anyhow!("watch_all never saw the cached result deleted"))??;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_subscribing_to_a_cached_query_yields_it_once() -> anyhow::Result<()> {
        let storage = storage_with_cached_value().await?;
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage)).await?;
        let mut subscription = client.subscribe("getValue1", btreemap! {}).await?;
        assert_eq!(
            subscription.next().await,
            Some(FunctionResult::Value(10.into()))
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(200), subscription.next())
                .await
                .is_err(),
            "the cached value was yielded twice"
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_signing_in_as_someone_else_updates_a_cached_subscription() -> anyhow::Result<()> {
        let storage = storage_with_cached_value().await?;
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage)).await?;
        let mut results = client.subscribe("getValue1", btreemap! {}).await?;
        let mut states = client.subscribe("getValue1", btreemap! {}).await?.states();
        assert_eq!(results.next().await, Some(FunctionResult::Value(10.into())));
        assert_eq!(
            states.next().await,
            Some(QueryState::Result(FunctionResult::Value(10.into())))
        );
        assert!(states.is_cached());

        // Bob signs in, which deletes the anonymous user's cached results.
        client.set_auth(Some(user_jwt("bob"))).await;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), states.next()).await?,
            Some(QueryState::Loading)
        );
        assert!(!states.is_cached());
        assert!(!states.user_changed(), "nobody was signed in before bob");

        // A stream of results has nothing to yield for the deletion, so the
        // last result it yielded is still the cached one.
        assert!(
            tokio::time::timeout(Duration::from_millis(200), results.next())
                .await
                .is_err()
        );
        assert!(
            results.is_cached(),
            "a deleted cached result reads as confirmed by the server"
        );
        Ok(())
    }

    /// The next state `states` yields, or `None` if it yields none for a
    /// while.
    async fn state_within_200ms(states: &mut QueryStateStream) -> Option<QueryState> {
        tokio::time::timeout(Duration::from_millis(200), states.next())
            .await
            .ok()
            .flatten()
    }

    #[tokio::test(start_paused = true)]
    async fn test_states_yield_loading_again_if_the_user_changes_while_loading(
    ) -> anyhow::Result<()> {
        let storage = storage_with_cached_value_for(Some(user_jwt("alice"))).await?;
        let (mut client, mut test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage)).await?;
        client.set_auth(Some(user_jwt("alice"))).await;
        let mut states = client.subscribe("getValue1", btreemap! {}).await?.states();
        let mut empty_states = client.subscribe("getValue2", btreemap! {}).await?.states();
        let cached = QueryState::Result(FunctionResult::Value(10.into()));
        assert_eq!(state_within_200ms(&mut states).await, Some(cached));
        assert_eq!(
            state_within_200ms(&mut empty_states).await,
            Some(QueryState::Loading)
        );

        // The server rejects alice's token, and the client keeps her results
        // because she may sign in again. An app can go on showing them.
        test_protocol
            .fake_server_response(ServerMessage::AuthError {
                error_message: "token expired".into(),
                base_version: None,
                auth_update_attempted: None,
            })
            .await?;
        assert_eq!(
            state_within_200ms(&mut states).await,
            Some(QueryState::Loading)
        );
        assert!(!states.user_changed());

        // Then she signs out, so an app has to stop showing them.
        client.set_auth(None).await;
        assert_eq!(
            state_within_200ms(&mut states).await,
            Some(QueryState::Loading)
        );
        assert!(states.user_changed());

        // There's nothing more to say about her results if bob signs in, and
        // the other stream never had one of hers.
        client.set_auth(Some(user_jwt("bob"))).await;
        assert_eq!(state_within_200ms(&mut states).await, None);
        assert_eq!(state_within_200ms(&mut empty_states).await, None);
        assert!(!empty_states.user_changed());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_states_say_the_user_changed_once_their_results_are_taken_away(
    ) -> anyhow::Result<()> {
        let (mut client, mut test_protocol) = ConvexClient::with_test_protocol_and_query_cache(
            Some(Arc::new(MemoryStorage::default())),
        )
        .await?;
        client.set_auth(Some(user_jwt("alice"))).await;
        let subscription = client.subscribe("getValue1", btreemap! {}).await?;
        let query_id = subscription.query_id();
        let mut states = subscription.states();
        assert_eq!(
            state_within_200ms(&mut states).await,
            Some(QueryState::Loading)
        );
        let transition = fake_transition(StateVersion::initial(), vec![(query_id, 10.into())]).0;
        test_protocol.fake_server_response(transition).await?;
        assert_eq!(
            state_within_200ms(&mut states).await,
            Some(QueryState::Result(FunctionResult::Value(10.into())))
        );

        // Alice signs out, and her result is shown until the server replaces
        // it.
        client.set_auth(None).await;
        assert_eq!(state_within_200ms(&mut states).await, None);

        // The connection is lost first.
        test_protocol
            .fake_server_response(ServerMessage::FatalError {
                error_message: "connection lost".into(),
            })
            .await?;
        assert_eq!(
            state_within_200ms(&mut states).await,
            Some(QueryState::Loading)
        );
        assert!(states.user_changed());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_losing_the_connection_takes_away_the_previous_users_results_before_the_refresh(
    ) -> anyhow::Result<()> {
        let (mut client, mut test_protocol) = ConvexClient::with_test_protocol_and_query_cache(
            Some(Arc::new(MemoryStorage::default())),
        )
        .await?;
        client.set_auth(Some(user_jwt("alice"))).await;
        let mut states = client.subscribe("getValue1", btreemap! {}).await?.states();
        assert_eq!(states.next().await, Some(QueryState::Loading));
        let transition = fake_transition(
            StateVersion::initial(),
            vec![(states.id().query_id(), 10.into())],
        )
        .0;
        test_protocol.fake_server_response(transition).await?;
        assert_eq!(
            states.next().await,
            Some(QueryState::Result(FunctionResult::Value(10.into())))
        );

        // Bob signs in. His auth callback can't refresh his token while the
        // device is offline.
        let bob = AuthenticationToken::User(user_jwt("bob"));
        let bobs_callback: crate::client::AuthTokenFetcher = Box::new(move |force_refresh| {
            let token = bob.clone();
            Box::pin(async move {
                if force_refresh {
                    std::future::pending::<()>().await;
                }
                Ok(token)
            })
        });
        client.set_auth_callback(Some(bobs_callback)).await;
        assert_eq!(state_within_200ms(&mut states).await, None);

        // The connection is lost before the server answered for bob.
        test_protocol
            .fake_server_response(ServerMessage::FatalError {
                error_message: "connection lost".into(),
            })
            .await?;
        assert_eq!(
            state_within_200ms(&mut states).await,
            Some(QueryState::Loading)
        );
        assert!(states.user_changed());
        Ok(())
    }

    /// [`fake_transition`] to the identity of the client's `sign_ins`th
    /// `set_auth` call, which the server has now applied.
    fn fake_sign_in_transition(
        start_version: StateVersion,
        sign_ins: usize,
        modifications: Vec<(QueryId, Value)>,
    ) -> ServerMessage {
        let (mut transition, _) = fake_transition(start_version, modifications);
        let ServerMessage::Transition { end_version, .. } = &mut transition else {
            unreachable!();
        };
        for _ in 0..sign_ins {
            end_version.identity.incr();
        }
        transition
    }

    /// A client whose server sent alice 10 for `getValue1`, with a stream that
    /// yielded it. Then bob signed in, and the server hasn't answered yet.
    async fn client_bob_signed_in_to(
        storage: Option<Arc<dyn QueryCacheStorage>>,
    ) -> anyhow::Result<(
        ConvexClient,
        TestProtocolManager,
        QueryStateStream,
        StateVersion,
    )> {
        let (mut client, mut test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(storage).await?;
        client.set_auth(Some(user_jwt("alice"))).await;
        let mut states = client.subscribe("getValue1", btreemap! {}).await?.states();
        assert_eq!(states.next().await, Some(QueryState::Loading));
        let (transition, version) = fake_transition(
            StateVersion::initial(),
            vec![(states.id().query_id(), 10.into())],
        );
        test_protocol.fake_server_response(transition).await?;
        assert_eq!(
            states.next().await,
            Some(QueryState::Result(FunctionResult::Value(10.into())))
        );
        client.set_auth(Some(user_jwt("bob"))).await;
        assert_eq!(state_within_200ms(&mut states).await, None);
        Ok((client, test_protocol, states, version))
    }

    #[tokio::test(start_paused = true)]
    async fn test_states_say_the_user_changed_if_an_optimistic_update_takes_their_result_away(
    ) -> anyhow::Result<()> {
        for storage in [None, Some(Arc::new(MemoryStorage::default()) as _)] {
            let cached = storage.is_some();
            let (mut client, _test_protocol, mut states, _) =
                client_bob_signed_in_to(storage).await?;
            tokio::spawn(async move {
                client
                    .mutation_with_optimistic_update("setValue1", btreemap! {}, |store| {
                        store.set_query(&"getValue1".parse()?, &btreemap! {}, None);
                        Ok(())
                    })
                    .await
            });
            assert_eq!(
                state_within_200ms(&mut states).await,
                Some(QueryState::Loading)
            );
            assert!(
                states.user_changed(),
                "the app would go on showing alice's result to bob; with a cache: {cached}"
            );
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_a_subscription_made_after_sign_in_doesnt_get_the_previous_users_result(
    ) -> anyhow::Result<()> {
        for storage in [None, Some(Arc::new(MemoryStorage::default()) as _)] {
            let (mut client, mut test_protocol, mut alices_states, version) =
                client_bob_signed_in_to(storage).await?;
            let mut results = client.subscribe("getValue1", btreemap! {}).await?;
            let mut states = client.subscribe("getValue1", btreemap! {}).await?.states();
            assert_eq!(
                state_within_200ms(&mut states).await,
                Some(QueryState::Loading)
            );
            // An update to another query publishes alice's result again.
            let mut mutation_client = client.clone();
            let _other = client.subscribe("getValue2", btreemap! {}).await?;
            tokio::spawn(async move {
                mutation_client
                    .mutation_with_optimistic_update("setValue2", btreemap! {}, |store| {
                        store.set_query(&"getValue2".parse()?, &btreemap! {}, Some(5.into()));
                        Ok(())
                    })
                    .await
            });
            assert_eq!(state_within_200ms(&mut states).await, None);
            assert!(
                tokio::time::timeout(Duration::from_millis(200), results.next())
                    .await
                    .is_err(),
                "alice's result was yielded to bob"
            );

            let transition =
                fake_sign_in_transition(version, 2, vec![(states.id().query_id(), 20.into())]);
            test_protocol.fake_server_response(transition).await?;
            let bobs_result = FunctionResult::Value(20.into());
            let bobs_state = Some(QueryState::Result(bobs_result.clone()));
            assert_eq!(state_within_200ms(&mut states).await, bobs_state);
            assert_eq!(state_within_200ms(&mut alices_states).await, bobs_state);
            assert_eq!(results.next().await, Some(bobs_result));
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_a_query_made_after_sign_in_doesnt_return_the_previous_users_result(
    ) -> anyhow::Result<()> {
        let (mut client, mut test_protocol, alices_states, version) =
            client_bob_signed_in_to(None).await?;
        let query = tokio::spawn(async move { client.query("getValue1", btreemap! {}).await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        let transition =
            fake_sign_in_transition(version, 2, vec![(alices_states.id().query_id(), 20.into())]);
        test_protocol.fake_server_response(transition).await?;
        assert_eq!(query.await??, FunctionResult::Value(20.into()));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_first_poll_after_signing_out_doesnt_yield_the_users_result() -> anyhow::Result<()>
    {
        let storage = storage_with_cached_value_for(Some(user_jwt("alice"))).await?;
        let (mut client, _test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage)).await?;
        client.set_auth(Some(user_jwt("alice"))).await;
        let mut states = client.subscribe("getValue1", btreemap! {}).await?.states();
        let mut results = client.subscribe("getValue1", btreemap! {}).await?;

        client.set_auth(None).await;
        assert_eq!(
            state_within_200ms(&mut states).await,
            Some(QueryState::Loading)
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(200), results.next())
                .await
                .is_err(),
            "alice's result was yielded after she signed out"
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_first_poll_after_signing_out_offline_doesnt_yield_the_servers_result(
    ) -> anyhow::Result<()> {
        let (mut client, mut test_protocol) = ConvexClient::with_test_protocol_and_query_cache(
            Some(Arc::new(MemoryStorage::default())),
        )
        .await?;
        client.set_auth(Some(user_jwt("alice"))).await;
        let subscription = client.subscribe("getValue1", btreemap! {}).await?;
        let (mut transition, _) = fake_transition(
            StateVersion::initial(),
            vec![(subscription.query_id(), 10.into())],
        );
        // The server answers as alice, whose token the client sent.
        if let ServerMessage::Transition { end_version, .. } = &mut transition {
            end_version.identity.incr();
        }
        test_protocol.fake_server_response(transition).await?;
        let mut states = subscription.states();
        let alices_result = QueryState::Result(FunctionResult::Value(10.into()));
        while state_within_200ms(&mut states).await != Some(alices_result.clone()) {}
        // The connection is lost, and the server doesn't answer again.
        test_protocol
            .fake_server_response(ServerMessage::FatalError {
                error_message: "connection lost".into(),
            })
            .await?;
        tokio::time::sleep(Duration::from_secs(5)).await;

        // `subscribe` returns alice's result, which signing out deletes,
        // since the client is offline.
        let mut results = client.subscribe("getValue1", btreemap! {}).await?;
        client.set_auth(None).await;
        assert_eq!(
            state_within_200ms(&mut states).await,
            Some(QueryState::Loading)
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(200), results.next())
                .await
                .is_err(),
            "alice's result was yielded after she signed out"
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_states_yield_when_the_server_confirms_a_cached_result() -> anyhow::Result<()> {
        let storage = storage_with_cached_value().await?;
        let (mut client, mut test_protocol) =
            ConvexClient::with_test_protocol_and_query_cache(Some(storage)).await?;
        let subscription = client.subscribe("getValue1", btreemap! {}).await?;
        let query_id = subscription.query_id();
        let mut states = subscription.states();
        assert!(states.is_cached());
        let cached = Some(QueryState::Result(FunctionResult::Value(10.into())));
        assert_eq!(states.next().await, cached);
        assert!(states.is_cached());

        let transition = fake_transition(StateVersion::initial(), vec![(query_id, 10.into())]).0;
        test_protocol.fake_server_response(transition).await?;
        assert_eq!(states.next().await, cached);
        assert!(!states.is_cached());
        Ok(())
    }
}
