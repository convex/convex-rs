# Unreleased

- Optimistic updates: `ConvexClient::mutation_with_optimistic_update` applies
  local changes to query results while a mutation is in flight and rolls them
  back once the server's results reflect the mutation, or when it fails. The
  update reads and writes query results through `OptimisticLocalStore`
  (`get_query`, `get_all_queries` returning `OptimisticQuery`, and `set_query`).
  Updates are `OptimisticUpdate` closures and must be `Send + Sync`, so
  `BaseConvexClient` and `ConvexClient` stay `Send + Sync`.
- `QuerySubscription::states()` turns a subscription into a `QueryStateStream`,
  a stream of `QueryState` (`Loading` or `Result(FunctionResult)`) that also
  yields when a query loses its result, as when an optimistic update sets it to
  loading. `QuerySubscription` as a stream of `FunctionResult` behaves as
  before, but is deprecated and will be removed in a future release. Use
  `states()` instead.
- `BaseConvexClient::mutation_with_optimistic_update` returns a
  `StartedMutation` with the mutation's result receiver and the optimistic query
  results to publish.
- `BaseConvexClient::unsubscribe` and `resend_ongoing_queries_mutations` return
  `Option<QueryResults>`: the results to publish if the call changed them.
- `subscribe`, `mutation` and `action` are answered while the WebSocket is
  disconnected, instead of blocking until it reconnects or failing with "channel
  closed". Their messages are sent, in order, once it connects. They are also
  answered while an auth callback fetches a token, and sent after it. While
  `set_auth_callback`'s callback fetches its first token, the client sends
  nothing and reads no server messages, so subscriptions don't update, in-flight
  results wait, and a lost connection is only acted on once the fetch ends.
- Mutations and actions made while an auth callback fetches its first token fail
  with "Authentication changed before the request completed" if `set_auth` or
  `set_auth_callback` replaces that sign-in before the token arrives, instead of
  running as the replacement user.
- A reconnect stops waiting for an auth callback's token refresh when `set_auth`
  or `set_auth_callback` replaces the callback, and uses the new token. It asks
  a new callback to refresh only if that callback returned no token, after
  waiting as it does between reconnects.
- Setting a refreshed token for the same user keeps pending mutations and
  actions, instead of failing them at the next reconnect with "Authentication
  changed before the request completed". A token counts as refreshed if its
  claims are the same, apart from those such as `exp` that each refresh changes.
- If a reconnect's refreshed token belongs to someone else, or the auth callback
  returns no token because the user signed out, the previous user's pending
  mutations and actions fail with "Authentication changed before the request
  completed" instead of being sent as the new user.
- `ConvexClient::subscribe` and `query` no longer return a result that the server
  sent a user who has since signed out or been replaced by another. Until the
  server answers for the new user, the query is loading.
- When the server answers for a new user, the optimistic updates of the
  previous user's mutations stop applying, instead of showing over the new
  user's results until those mutations complete.
- Dropping a `ConvexClient` just as its connection fails no longer leaves a task
  that uses a whole thread and keeps the tokio runtime from shutting down.
- `BaseConvexClient::refresh_auth_token` and
  `resend_ongoing_queries_mutations_with_token` split
  `resend_ongoing_queries_mutations` in two, for callers that keep handling
  requests while the auth fetcher refreshes the token for a new connection.
- Query cache: `ConvexClientBuilder::with_query_cache(storage, max_bytes)` keeps
  the latest server result of each query in a `QueryCacheStorage`, so
  subscriptions in a later run start with the saved result until the server
  sends a fresh one, including while offline. `is_cached()` and
  `cached_server_ts()` on `QuerySubscription`, `QueryStateStream` and
  `QueryResults` tell cached results from the server's. The cache holds one
  user's results and deletes them when the app signs out or signs in as someone
  else. Results the server sent that user in this run then go back to loading if
  the client is disconnected, instead of being shown until it reconnects.
  `QueryStateStream::user_changed()` tells whether a query went back to loading
  because its last result is a previous user's. With a query cache, `set_auth`
  and `set_auth_callback(None)` return after the deletion has been saved to
  storage, or one save of it has failed, so await them before dropping the
  client. If the storage can't be read when the client starts, the client works
  without a cache and restores it once it can. If the app signs in meanwhile
  and the storage can be written but still not read, the client saves an empty
  cache for that user over it, since it can't tell whose results it holds.
  `DEFAULT_QUERY_CACHE_MAX_BYTES` is 2 MB.
- `SqliteQueryCacheStorage` keeps the query cache in a SQLite file. It needs the
  new `sqlite` cargo feature, which links the system's SQLite, or
  `sqlite-bundled`, which compiles SQLite in, as Android needs. Both are off by
  default. `new` takes a file path and rejects `:memory:` and `file:` URIs. The
  client opens the file when it starts, and works without a cache while it can't.
  It replaces a damaged database.
- With a query cache, optimistic updates see a query as loading until the server
  has sent its result, even while subscriptions show a cached one. Their changes
  to that query show once the server has sent it.
- `BaseConvexClient` gains `with_query_cache`, `take_query_cache_snapshot`,
  `query_cache_save_failed` and `on_query_cache_owner_change` for callers that
  save the query cache themselves. `subscribe` and `set_auth_fetcher` can now
  change query results without returning them, so call
  `take_unpublished_results` after them too.

# 0.11.1

- Fix for testing infra issue in 0.11.0

# 0.11.0 (not published)

- Breaking change: Added the error types `InvalidPathComponentError`,
  `InvalidModulePathError`, and `CanonicalModulePathError` replacing some uses
  of `anyhow::Error`
- Breaking change: Actions that were already sent when the connection drops now
  fail with "Connection lost while action was in flight" instead of being resent
  on reconnect, which could run them twice. If you use `BaseConvexClient`
  directly, call the new `mark_request_sent` after each request is sent.
- Mutations and actions made before an auth change now fail on reconnect instead
  of being resent as the new user. If the auth callback fails, the client signs
  out instead of staying authenticated as the previous user.
- `mutation(...).await` completes only once subscribed queries reflect the write
- Reuse the WebSocket session ID across reconnects, which makes mutation retries
  idempotent (matches TS/JS client)
- Fix a deadlock that could freeze the WebSocket connection, and ignore stale
  messages from the previous connection after a reconnect
- Dependency updates, including security fixes

# 0.10.4

- Optimizations to `check_valid_field_name` in `sync_types`
- Fix for memory leak in query subscriptions
  (<https://github.com/convex/convex-rs/issues/15>)
- Bump rust-version minimum from 1.80.1 to 1.85

# 0.10.3

- Fix for incorrect client state on WebSocket reconnect
- New `set_auth_callback` method on `ConvexClient` to allow token refresh on
  WebSocket reconnect

# 0.10.2

- Fix for deadlock between client and websocket worker tasks
- Update `tokio` dependency

# 0.10.1

- Bump sync_types version and depend on it

# 0.10.0

- Fix for panic in query subscriptions
- Bump rust-version minimum from 1.71.1 to 1.80.1

# 0.9.0

- Add `ConvexClientBuilder` pattern for constructing `ConvexClient`
- Add support for `on_state_change` for handling reconnects.
- Bump rust-version minimum from 1.65.0 to 1.71.1
- Update `url` dependency.

# 0.8.1

Remove native-tls-vendored dependency for tokio-tungstenite. Rely on requested
features instead.

# 0.8.0

- Support for passing through a client_id to ConvexClient
- Dependency upgrades

# 0.7.0

- Several dependency upgrades

# 0.6.0

- Remove support for Set and Map Convex types. These types are deprecated.
- Add comprehensive support for ConvexError with `data` payload as part of the
  `FunctionResult` enum.
- Better support for emitting loglines

# 0.5.0

- Prelim support for ConvexError, encoded into an anyhow::Error. Eventual plan
  is to expose a separate catchable type, but just getting something out
  quickly. PRs accepted!

# 0.4.0

- Expose an alternate cleaner JSON export format on Value. The clean format is
  lossy in some cases (eg both integers and strings are encoded as JSON
  strings).
- Expose native-tls-vendored feature

# 0.3.1

- Fix compilation with `--features=testing`
- Minor syntactic changes to quickstart

# 0.3.0

- Remove `Value::Id` since document IDs are `Value::String`s for Convex
  functions starting from NPM version 0.17
- Minor improvements to convex_chat_client example
- Minor improvements in convex_sync_types

# 0.2.0

- BUGFIX: Client occasionally used to get stuck in a hot loop after network
  disconnect.
- Tweak backoff params for better performance across network disconnect.
- Minor improvements to convex_chat_client example
- Minor fix to running tests
- Bump tokio-tungstenite to 0.18
- Minor improvements in convex_sync_types

# 0.1.2

Yanked and re-released as 0.2.0

# 0.1.1

- Fix race between mutation result and dropping a subscription.
- Minor logging/error message improvements.

# 0.1.0

- Initial release.
- Support for queries, subscriptions, mutations, actions
