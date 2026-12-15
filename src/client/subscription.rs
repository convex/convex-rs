use std::{
    ops::Deref,
    pin::Pin,
};

use futures::{
    task,
    Stream,
    StreamExt,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::{
    errors::BroadcastStreamRecvError,
    BroadcastStream,
};

use crate::{
    base_client::{
        FunctionResult,
        QueryResults,
        SubscriberId,
    },
    client::worker::{
        ClientRequest,
        UnsubscribeRequest,
    },
};
#[cfg(doc)]
use crate::{
    ConvexClient,
    OptimisticLocalStore,
    Value,
};

/// This structure represents a single subscription to a query with args.
/// For convenience, [`QuerySubscription`] also implements
/// [`Stream`]<[`FunctionResult`]>, giving a stream of results to the query.
///
/// **That stream is deprecated and will be removed in a future release.** It
/// only yields results, so it can't say that the query went back to having
/// none, as when an optimistic update sets it to loading. Use
/// [`states`](Self::states()) instead.
///
/// It is returned by [`ConvexClient::subscribe`]. The subscription lives
/// in the active query set for as long as this token stays in scope.
///
/// For a consistent [`QueryResults`] of all your queries, use
/// [`ConvexClient::watch_all()`] instead.
pub struct QuerySubscription {
    pub(super) subscriber_id: SubscriberId,
    pub(super) request_sender: mpsc::UnboundedSender<ClientRequest>,
    pub(super) watch: BroadcastStream<QueryResults>,
    /// This subscriber's result in the newest [`QueryResults`] read from
    /// `watch`, or when [`ConvexClient::subscribe`] returned if none was read
    /// yet. `None` means the query is loading.
    pub(super) current: Option<FunctionResult>,
    /// Whether the [`Stream`]<[`FunctionResult`]> has yet to be polled. Its
    /// first poll yields the query's latest result without waiting for a
    /// change, if it has one.
    pub(super) yield_initial: bool,
    /// The server timestamp of `current`, if it was restored from the query
    /// cache.
    pub(super) current_cached_server_ts: Option<u64>,
    /// `QueryResults::user_changes` as of `current`.
    pub(super) current_user_changes: u64,
    /// `QueryResults::user_changes_of_results` as of `current`.
    pub(super) current_user_changes_of_results: u64,
    /// `QueryResults::user_changes` when [`ConvexClient::subscribe`] returned.
    pub(super) user_changes_when_subscribed: u64,
    /// `current_cached_server_ts` as of the result the
    /// [`Stream`]<[`FunctionResult`]> last yielded, or will yield first.
    pub(super) yielded_cached_server_ts: Option<u64>,
}
impl QuerySubscription {
    /// A subscription that starts with its result in `results`, the latest ones
    /// before any that `watch` receives.
    pub(super) fn new(
        subscriber_id: SubscriberId,
        request_sender: mpsc::UnboundedSender<ClientRequest>,
        watch: BroadcastStream<QueryResults>,
        results: &QueryResults,
    ) -> Self {
        let mut subscription = Self {
            subscriber_id,
            request_sender,
            watch,
            current: None,
            yield_initial: true,
            current_cached_server_ts: None,
            current_user_changes: results.user_changes,
            current_user_changes_of_results: results.user_changes_of_results,
            user_changes_when_subscribed: results.user_changes,
            yielded_cached_server_ts: None,
        };
        subscription.set_current(results);
        subscription.yielded_cached_server_ts = subscription.current_cached_server_ts;
        subscription
    }

    /// Returns an identifier for this subscription based on its query and args.
    /// This identifier can be used to find the result within a
    /// [`QuerySetSubscription`] as returned by [`ConvexClient::watch_all()`]
    pub fn id(&self) -> &SubscriberId {
        &self.subscriber_id
    }

    /// Turns this subscription into a [`Stream`]<[`QueryState`]>, which also
    /// says when the query has no result.
    ///
    /// The stream first yields the query's state now, and then yields each
    /// time the state changes: [`QueryState::Loading`] when the query loses
    /// its result, and [`QueryState::Result`] for each result that differs
    /// from the one before.
    ///
    /// With a query cache, a result restored from the cache is a different
    /// state than the same result sent by the server, so the stream yields
    /// again when the server confirms a cached result.
    /// [`QueryStateStream::is_cached`] tells the two apart. The stream yields
    /// [`QueryState::Loading`] when the client hides a cached result, as when
    /// the server rejects an expired token, and when someone else's results
    /// are taken away. [`QueryStateStream::user_changed`] tells those apart.
    ///
    /// ```no_run
    /// # use convex::{ConvexClient, QueryState};
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let mut states = client
    ///     .subscribe("listMessages", maplit::btreemap! {})
    ///     .await?
    ///     .states();
    /// while let Some(state) = states.next().await {
    ///     match state {
    ///         QueryState::Loading => println!("loading"),
    ///         QueryState::Result(result) => println!("{result:?}"),
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn states(self) -> QueryStateStream {
        QueryStateStream {
            subscription: self,
            last_yielded: None,
            user_changes_of_last_result: None,
        }
    }

    /// Reads the next [`QueryResults`] from `watch` into `current`. Returns
    /// `Ready(None)` once the client has shut down.
    fn poll_current(&mut self, cx: &mut task::Context<'_>) -> task::Poll<Option<()>> {
        loop {
            return match self.watch.poll_next_unpin(cx) {
                // Ok to be lagged (skip intermediate values) - since Convex
                // only guarantees a newer value than the previous value.
                task::Poll::Ready(Some(Err(BroadcastStreamRecvError::Lagged(_amt)))) => continue,
                task::Poll::Ready(Some(Ok(results))) => {
                    self.set_current(&results);
                    task::Poll::Ready(Some(()))
                },
                task::Poll::Ready(None) => task::Poll::Ready(None),
                task::Poll::Pending => task::Poll::Pending,
            };
        }
    }

    /// Sets `current` to this subscriber's result in `results`.
    fn set_current(&mut self, results: &QueryResults) {
        // If bob subscribes right after he signs in, the query can still have
        // the result the server sent alice. For him it's loading.
        let for_previous_user = results.user_changes_of_results < self.user_changes_when_subscribed;
        self.current = results
            .get(&self.subscriber_id)
            .filter(|_| !for_previous_user)
            .cloned();
        self.current_cached_server_ts = results.cached_server_ts(&self.subscriber_id);
        self.current_user_changes = results.user_changes;
        self.current_user_changes_of_results = results.user_changes_of_results;
    }

    /// Whether the result this subscription last yielded, or will yield
    /// first, was restored from the query cache, so the server hasn't
    /// confirmed it in this run yet and it may be outdated. The subscription
    /// yields the server's result, even if it's the same, once the server
    /// sends it.
    ///
    /// This stays `true` if the cached result is deleted, as when someone
    /// else signs in, since the subscription then yields nothing until the
    /// server sends a result. To be told that the result is gone, use
    /// [`states`](Self::states()).
    ///
    /// Always `false` without a query cache.
    pub fn is_cached(&self) -> bool {
        self.yielded_cached_server_ts.is_some()
    }

    /// If the result this subscription last yielded, or will yield first,
    /// was restored from the query cache, the server timestamp, in
    /// nanoseconds since the Unix epoch, at which the server last sent it.
    pub fn cached_server_ts(&self) -> Option<u64> {
        self.yielded_cached_server_ts
    }
}
impl std::fmt::Debug for QuerySubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuerySubscription")
            .field("subscriber_id", &self.subscriber_id)
            .finish()
    }
}
impl Deref for QuerySubscription {
    type Target = SubscriberId;

    fn deref(&self) -> &SubscriberId {
        &self.subscriber_id
    }
}
impl Drop for QuerySubscription {
    fn drop(&mut self) {
        let _ = self
            .request_sender
            .send(ClientRequest::Unsubscribe(UnsubscribeRequest {
                subscriber_id: self.subscriber_id,
            }));
    }
}
impl Stream for QuerySubscription {
    type Item = FunctionResult;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context<'_>,
    ) -> task::Poll<Option<Self::Item>> {
        if std::mem::take(&mut self.yield_initial) {
            // The client may have deleted the result since `subscribe`
            // returned it, because the user signed out, so the first poll
            // reads every `QueryResults` published since. With a query cache,
            // that deletes server results too while the client is offline.
            while let task::Poll::Ready(Some(())) = self.poll_current(cx) {}
            if let Some(initial) = self.current.clone() {
                self.yielded_cached_server_ts = self.current_cached_server_ts;
                return task::Poll::Ready(Some(initial));
            }
        }
        loop {
            match std::task::ready!(self.poll_current(cx)) {
                Some(()) => {
                    // While the query has no result, keep polling.
                    if let Some(value) = self.current.clone() {
                        self.yielded_cached_server_ts = self.current_cached_server_ts;
                        return task::Poll::Ready(Some(value));
                    }
                },
                None => return task::Poll::Ready(None),
            }
        }
    }
}

/// What a subscription to a query has to show: a result, or nothing yet.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryState {
    /// The query has no result. The server hasn't sent one yet, or an
    /// optimistic update set the query to loading with
    /// [`OptimisticLocalStore::set_query`].
    Loading,
    /// The query's latest result: a value or an error, from the server or
    /// from an optimistic update.
    Result(FunctionResult),
}

/// A [`Stream`]<[`QueryState`]> of one query subscription, returned by
/// [`QuerySubscription::states`].
///
/// It yields the query's state when first polled and then each change of it,
/// including from a result back to [`QueryState::Loading`]. It never yields
/// the same state twice in a row, except that with a query cache it yields
///
/// - a result again when the server sends the same one that was restored from
///   the cache, and
/// - [`QueryState::Loading`] again when the user changes while the query is
///   already loading, if the stream yielded a result before.
///
/// Like [`QuerySubscription`], it keeps the query subscribed until dropped.
#[derive(Debug)]
pub struct QueryStateStream {
    subscription: QuerySubscription,
    /// The state this stream last yielded, or `None` before the first.
    last_yielded: Option<YieldedState>,
    /// `QueryResults::user_changes_of_results` when the query last had a
    /// result, or `None` if it hasn't had one yet.
    user_changes_of_last_result: Option<u64>,
}

/// A state yielded by [`QueryStateStream`], with what the stream's methods say
/// about it.
#[derive(Clone, Debug, PartialEq)]
struct YieldedState {
    state: QueryState,
    cached_server_ts: Option<u64>,
    user_changed: bool,
}
impl QueryStateStream {
    /// Returns an identifier for this subscription based on its query and
    /// args, like [`QuerySubscription::id`].
    pub fn id(&self) -> &SubscriberId {
        self.subscription.id()
    }

    /// Yields the subscription's state if it differs from the last one
    /// yielded.
    fn changed_state(&mut self) -> Option<QueryState> {
        let (state, user_changed) = match &self.subscription.current {
            Some(result) => {
                self.user_changes_of_last_result =
                    Some(self.subscription.current_user_changes_of_results);
                (QueryState::Result(result.clone()), false)
            },
            None => (
                QueryState::Loading,
                self.user_changes_of_last_result
                    .is_some_and(|of_result| of_result != self.subscription.current_user_changes),
            ),
        };
        let yielded = YieldedState {
            state: state.clone(),
            cached_server_ts: self.subscription.current_cached_server_ts,
            user_changed,
        };
        if self.last_yielded.as_ref() == Some(&yielded) {
            return None;
        }
        self.last_yielded = Some(yielded);
        Some(state)
    }

    /// Whether the state this stream last yielded is a result restored from
    /// the query cache, which the server hasn't confirmed in this run yet and
    /// which may be outdated. Before the first state is yielded, this is
    /// about the state the stream will yield first.
    ///
    /// Always `false` without a query cache.
    pub fn is_cached(&self) -> bool {
        self.cached_server_ts().is_some()
    }

    /// If the state this stream last yielded, or will yield first, is a
    /// result restored from the query cache, the server timestamp, in
    /// nanoseconds since the Unix epoch, at which the server last sent it.
    pub fn cached_server_ts(&self) -> Option<u64> {
        match &self.last_yielded {
            Some(yielded) => yielded.cached_server_ts,
            None => self.subscription.current_cached_server_ts,
        }
    }

    /// Whether this stream last yielded [`QueryState::Loading`] because the
    /// signed-in user signed out or someone else signed in. The result it
    /// yielded before is then the previous user's, and the app has to stop
    /// showing it.
    ///
    /// If the query is loading for another reason, such as an optimistic
    /// update or an expired token, this is `false` and the app can keep
    /// showing the last result until the stream yields the next one.
    ///
    /// Without a query cache, a query keeps the previous user's result until
    /// the server sends the new user's, so this is only `true` if an
    /// optimistic update set the query to loading before that.
    pub fn user_changed(&self) -> bool {
        self.last_yielded
            .as_ref()
            .is_some_and(|yielded| yielded.user_changed)
    }
}
impl Stream for QueryStateStream {
    type Item = QueryState;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context<'_>,
    ) -> task::Poll<Option<Self::Item>> {
        loop {
            // The first poll yields the state `subscribe` returned with, unless
            // the client's worker has sent a newer one, e.g. because the user
            // signed out.
            let polled = self.subscription.poll_current(cx);
            if let Some(state) = self.changed_state() {
                return task::Poll::Ready(Some(state));
            }
            if std::task::ready!(polled).is_none() {
                return task::Poll::Ready(None);
            }
        }
    }
}

/// A subscription to a consistent view of multiple queries.
///
/// [`QuerySetSubscription`]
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
pub struct QuerySetSubscription {
    watch: BroadcastStream<QueryResults>,
}
impl QuerySetSubscription {
    pub(super) fn new(watch: BroadcastStream<QueryResults>) -> Self {
        Self { watch }
    }
}
impl Stream for QuerySetSubscription {
    type Item = QueryResults;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context<'_>,
    ) -> task::Poll<Option<Self::Item>> {
        loop {
            return match self.watch.poll_next_unpin(cx) {
                // Ok to be lagged (skip intermediate values) - since Convex
                // only guarantees a newer value than the previous value.
                task::Poll::Ready(Some(Err(BroadcastStreamRecvError::Lagged(_amt)))) => continue,
                task::Poll::Ready(Some(Ok(map))) => task::Poll::Ready(Some(map)),
                task::Poll::Ready(None) => task::Poll::Ready(None),
                task::Poll::Pending => task::Poll::Pending,
            };
        }
    }
}
