//! Optimistic updates: temporary, local changes to query results that are
//! applied while a mutation is in flight.
//!
//! This is a port of `optimistic_updates_impl.ts` from the Convex JavaScript
//! client.
use std::collections::{
    BTreeMap,
    BTreeSet,
};

use convex_sync_types::{
    CanonicalizedUdfPath,
    UdfPath,
};

use super::{
    request_manager::RequestId,
    serialize_path_and_args,
    QueryToken,
};
use crate::{
    FunctionResult,
    Value,
};

/// A temporary, local update to query results within this client.
///
/// The update is run when its mutation is sent and rolled back once the
/// mutation's result is reflected in query results from the server (or the
/// mutation fails).
///
/// Note that optimistic updates can be called multiple times! If the client
/// loads new data while the mutation is in progress, the update will be
/// replayed on top of the new data. Updates should therefore be synchronous,
/// deterministic and side-effect free.
///
/// An update fails by returning an error, and its writes are undone. If it
/// fails on its first run, the error is returned and the mutation isn't sent.
/// If it fails when replayed, the error is logged and the update is dropped,
/// so query results fall back to the server's. The client doesn't catch
/// panics. A panicking update is a bug: it ends the client's worker task, so
/// this client and its clones stop working. Pending and later requests fail
/// and subscriptions end.
///
/// Updates run on the client's worker task, which also processes server
/// messages, so they must be fast, must not block, and must not call back into
/// the client.
pub type OptimisticUpdate =
    Box<dyn Fn(&mut OptimisticLocalStore<'_>) -> anyhow::Result<()> + Send + Sync>;

/// A query's result as optimistic updates see and change it, keyed by its
/// [`QueryToken`] in [`QueryResultsMap`]. `udf_path` lets
/// [`OptimisticLocalStore::get_all_queries`] find every query of one
/// function, and `args` is returned with each.
#[derive(Clone, Debug)]
pub(super) struct Query {
    /// `None` means the query was set to be loading in an optimistic update.
    pub(super) result: Option<FunctionResult>,
    pub(super) udf_path: CanonicalizedUdfPath,
    pub(super) args: BTreeMap<String, Value>,
}

pub(super) type QueryResultsMap = BTreeMap<QueryToken, Query>;

/// A query returned by [`OptimisticLocalStore::get_all_queries`], borrowed
/// from the store.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OptimisticQuery<'a> {
    /// The query's arguments.
    pub args: &'a BTreeMap<String, Value>,
    /// The query's result, or `None` if it's loading or is in an error state.
    pub value: Option<&'a Value>,
}

/// The entry of a query before `set_query` replaced it.
#[derive(Debug)]
struct UndoEntry {
    query_token: QueryToken,
    /// `None` if the query wasn't in the store.
    previous: Option<Query>,
}

/// The query results an optimistic update reads and writes.
///
/// It only lives while updates run. The client creates one that borrows its
/// query results, either to apply a new update or to replay the pending
/// updates on new results from the server, and drops it afterward. Writes go
/// straight into those borrowed results.
///
/// Queries are identified by their function path (e.g. `"messages:list"`)
/// and arguments.
#[derive(Debug)]
pub struct OptimisticLocalStore<'a> {
    query_results: &'a mut QueryResultsMap,
    modified_queries: Vec<QueryToken>,
    /// Oldest first, so a failed update's writes can be undone.
    undo_log: Vec<UndoEntry>,
}

impl<'a> OptimisticLocalStore<'a> {
    fn new(query_results: &'a mut QueryResultsMap) -> Self {
        Self {
            query_results,
            modified_queries: vec![],
            undo_log: vec![],
        }
    }

    /// Runs `update`, undoing its writes if it returns an error.
    fn run(&mut self, update: &OptimisticUpdate) -> anyhow::Result<()> {
        let undo_mark = self.undo_log.len();
        let modified_mark = self.modified_queries.len();
        let result = update(self);
        if result.is_err() {
            self.modified_queries.truncate(modified_mark);
            for UndoEntry {
                query_token,
                previous,
            } in self.undo_log.drain(undo_mark..).rev()
            {
                match previous {
                    Some(query) => self.query_results.insert(query_token, query),
                    None => self.query_results.remove(&query_token),
                };
            }
        } else {
            // The update's writes are kept, so they won't need undoing.
            self.undo_log.truncate(undo_mark);
        }
        result
    }

    /// Retrieve the result of a query from the client.
    ///
    /// Returns `None` if the query is not currently in the client, is
    /// loading, or is in an error state.
    pub fn get_query(&self, udf_path: &UdfPath, args: &BTreeMap<String, Value>) -> Option<&Value> {
        let query_token = serialize_path_and_args(&udf_path.clone().canonicalize(), args);
        let query = self.query_results.get(&query_token)?;
        Self::query_value(&query.result)
    }

    /// Retrieve the arguments and results of all queries with a given name.
    ///
    /// This is useful for complex optimistic updates that need to inspect and
    /// update many query results (for example updating a paginated list).
    /// The queries borrow the store, so collect the writes before making them:
    ///
    /// ```
    /// # use convex::{OptimisticLocalStore, Value};
    /// fn clear_lists(store: &mut OptimisticLocalStore) -> anyhow::Result<()> {
    ///     let path = "messages:list".parse()?;
    ///     let lists: Vec<_> = store
    ///         .get_all_queries(&path)
    ///         .map(|query| query.args.clone())
    ///         .collect();
    ///     for args in lists {
    ///         store.set_query(&path, &args, Some(Value::Array(vec![])));
    ///     }
    ///     Ok(())
    /// }
    /// ```
    pub fn get_all_queries(&self, udf_path: &UdfPath) -> impl Iterator<Item = OptimisticQuery<'_>> {
        let udf_path = udf_path.clone().canonicalize();
        self.query_results
            .values()
            .filter(move |query| query.udf_path == udf_path)
            .map(|query| OptimisticQuery {
                args: &query.args,
                value: Self::query_value(&query.result),
            })
    }

    /// Optimistically update the result of a query.
    ///
    /// This can either be a new value (perhaps derived from the old value from
    /// [`get_query`](Self::get_query())) or `None` to set the query to
    /// loading while Convex recomputes the query results.
    ///
    /// A query set to loading has no result: it's absent from
    /// [`QueryResults`](crate::QueryResults), and
    /// [`QuerySubscription::states`](crate::QuerySubscription::states) yields
    /// [`QueryState::Loading`](crate::QueryState::Loading). A
    /// [`QuerySubscription`](crate::QuerySubscription) polled as a stream of
    /// results yields nothing for it and resumes with the query's next
    /// result.
    pub fn set_query(
        &mut self,
        udf_path: &UdfPath,
        args: &BTreeMap<String, Value>,
        value: Option<Value>,
    ) {
        let udf_path = udf_path.clone().canonicalize();
        let query_token = serialize_path_and_args(&udf_path, args);
        let query = Query {
            result: value.map(FunctionResult::Value),
            udf_path,
            args: args.clone(),
        };
        let previous = self.query_results.insert(query_token.clone(), query);
        self.undo_log.push(UndoEntry {
            query_token: query_token.clone(),
            previous,
        });
        self.modified_queries.push(query_token);
    }

    fn query_value(result: &Option<FunctionResult>) -> Option<&Value> {
        match result {
            Some(FunctionResult::Value(value)) => Some(value),
            // If the query is an error state, just return `None` as though
            // it's loading. Optimistic updates should already handle `None`
            // well and there isn't a need to break the whole update because
            // it tried to load a single query that errored.
            Some(FunctionResult::ErrorMessage(_) | FunctionResult::ConvexError(_)) | None => None,
        }
    }
}

struct OptimisticUpdateAndId {
    update: OptimisticUpdate,
    mutation_id: RequestId,
}

/// A view of all of our query results with optimistic updates applied on top.
#[derive(Default)]
pub(super) struct OptimisticQueryResults {
    query_results: QueryResultsMap,
    optimistic_updates: Vec<OptimisticUpdateAndId>,
}

impl OptimisticQueryResults {
    /// Apply all optimistic updates on top of server query results.
    ///
    /// Returns the tokens of queries whose results changed.
    pub(super) fn ingest_query_results_from_server(
        &mut self,
        server_query_results: QueryResultsMap,
        optimistic_updates_to_drop: &BTreeSet<RequestId>,
    ) -> BTreeSet<QueryToken> {
        self.optimistic_updates
            .retain(|update| !optimistic_updates_to_drop.contains(&update.mutation_id));

        let old_query_results = std::mem::replace(&mut self.query_results, server_query_results);
        let mut local_store = OptimisticLocalStore::new(&mut self.query_results);
        self.optimistic_updates
            .retain(|update| match local_store.run(&update.update) {
                Ok(()) => true,
                Err(e) => {
                    tracing::error!(
                        "Optimistic update for mutation {:?} failed; dropping it: {e:?}",
                        update.mutation_id
                    );
                    false
                },
            });

        let mut changed_queries = BTreeSet::new();
        for (query_token, query) in &self.query_results {
            match old_query_results.get(query_token) {
                Some(old_query) if old_query.result == query.result => {},
                _ => {
                    changed_queries.insert(query_token.clone());
                },
            }
        }
        // Queries that disappeared changed too: an optimistic value may have
        // been set for a query the server never had.
        for query_token in old_query_results.keys() {
            if !self.query_results.contains_key(query_token) {
                changed_queries.insert(query_token.clone());
            }
        }
        changed_queries
    }

    /// Apply a new optimistic update on top of the current query results.
    ///
    /// Returns the tokens of queries the update modified, or the update's
    /// error, in which case the query results are unchanged and the update
    /// isn't kept.
    pub(super) fn apply_optimistic_update(
        &mut self,
        update: OptimisticUpdate,
        mutation_id: RequestId,
    ) -> anyhow::Result<BTreeSet<QueryToken>> {
        let mut local_store = OptimisticLocalStore::new(&mut self.query_results);
        local_store.run(&update)?;
        let modified_queries = local_store.modified_queries.into_iter().collect();
        self.optimistic_updates.push(OptimisticUpdateAndId {
            update,
            mutation_id,
        });
        Ok(modified_queries)
    }

    /// The mutations with an id below `mutation_id` whose optimistic updates
    /// are pending.
    pub(super) fn updates_before(&self, mutation_id: RequestId) -> BTreeSet<RequestId> {
        self.optimistic_updates
            .iter()
            .map(|update| update.mutation_id)
            .filter(|id| *id < mutation_id)
            .collect()
    }

    /// Whether any optimistic update is pending.
    pub(super) fn has_updates(&self) -> bool {
        !self.optimistic_updates.is_empty()
    }

    /// Forget the result of a query that's no longer subscribed. Optimistic
    /// updates that set it will set it again when they're next replayed.
    pub(super) fn remove_query(&mut self, query_token: &QueryToken) {
        self.query_results.remove(query_token);
    }

    /// Query result with optimistic updates applied. `None` means the query
    /// is loading.
    pub(super) fn query_result(&self, query_token: &QueryToken) -> Option<FunctionResult> {
        self.query_results.get(query_token)?.result.clone()
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use maplit::btreemap;

    use super::*;

    fn path(p: &str) -> UdfPath {
        UdfPath::from_str(p).unwrap()
    }

    fn server_results(value: Value) -> QueryResultsMap {
        btreemap! {
            serialize_path_and_args(&path("counter:get").canonicalize(), &btreemap! {}) => Query {
                result: Some(FunctionResult::Value(value)),
                udf_path: path("counter:get").canonicalize(),
                args: btreemap! {},
            },
        }
    }

    fn increment() -> OptimisticUpdate {
        Box::new(|store| {
            let path = path("counter:get");
            let args = btreemap! {};
            let Some(&Value::Float64(current)) = store.get_query(&path, &args) else {
                return Ok(());
            };
            store.set_query(&path, &args, Some(Value::Float64(current + 1.0)));
            Ok(())
        })
    }

    #[test]
    fn test_updates_are_replayed_on_new_server_results_until_dropped() {
        let token = serialize_path_and_args(&path("counter:get").canonicalize(), &btreemap! {});
        let mut results = OptimisticQueryResults::default();
        results.ingest_query_results_from_server(server_results(1.0.into()), &BTreeSet::new());

        let changed = results
            .apply_optimistic_update(increment(), RequestId::new(0))
            .unwrap();
        assert_eq!(changed, BTreeSet::from([token.clone()]));
        assert_eq!(
            results.query_result(&token),
            Some(FunctionResult::Value(2.0.into()))
        );

        // New server data arrives while the mutation is in flight.
        results.ingest_query_results_from_server(server_results(5.0.into()), &BTreeSet::new());
        assert_eq!(
            results.query_result(&token),
            Some(FunctionResult::Value(6.0.into()))
        );

        // The mutation's result is reflected by the server.
        let changed = results.ingest_query_results_from_server(
            server_results(6.0.into()),
            &BTreeSet::from([RequestId::new(0)]),
        );
        assert!(changed.is_empty());
        assert_eq!(
            results.query_result(&token),
            Some(FunctionResult::Value(6.0.into()))
        );
        assert!(results.optimistic_updates.is_empty());
    }

    #[test]
    fn test_updates_stack_and_roll_back_independently() {
        let token = serialize_path_and_args(&path("counter:get").canonicalize(), &btreemap! {});
        let mut results = OptimisticQueryResults::default();
        results.ingest_query_results_from_server(server_results(1.0.into()), &BTreeSet::new());
        results
            .apply_optimistic_update(increment(), RequestId::new(0))
            .unwrap();
        results
            .apply_optimistic_update(increment(), RequestId::new(1))
            .unwrap();
        assert_eq!(
            results.query_result(&token),
            Some(FunctionResult::Value(3.0.into()))
        );

        // The first mutation fails, so only the second update remains.
        results.ingest_query_results_from_server(
            server_results(1.0.into()),
            &BTreeSet::from([RequestId::new(0)]),
        );
        assert_eq!(
            results.query_result(&token),
            Some(FunctionResult::Value(2.0.into()))
        );
    }

    #[test]
    fn test_set_query_to_loading_and_errors_read_as_none() {
        let token = serialize_path_and_args(&path("counter:get").canonicalize(), &btreemap! {});
        let mut results = OptimisticQueryResults::default();
        results.ingest_query_results_from_server(
            btreemap! {
                token.clone() => Query {
                    result: Some(FunctionResult::ErrorMessage("boom".into())),
                    udf_path: path("counter:get").canonicalize(),
                    args: btreemap! {},
                },
            },
            &BTreeSet::new(),
        );
        let seen = std::sync::Arc::new(parking_lot::Mutex::new(vec![]));
        let seen_in_update = seen.clone();
        results
            .apply_optimistic_update(
                Box::new(move |store| {
                    seen_in_update.lock().push(
                        store
                            .get_query(&path("counter:get"), &btreemap! {})
                            .cloned(),
                    );
                    store.set_query(&path("counter:get"), &btreemap! {}, None);
                    Ok(())
                }),
                RequestId::new(0),
            )
            .unwrap();
        assert_eq!(*seen.lock(), vec![None]);
        assert_eq!(results.query_result(&token), None);
    }

    #[test]
    fn test_get_all_queries_filters_by_name() {
        let mut query_results = QueryResultsMap::new();
        let mut store = OptimisticLocalStore::new(&mut query_results);
        let channel_a = btreemap! { "channel".into() => "a".into() };
        let channel_b = btreemap! { "channel".into() => "b".into() };
        store.set_query(
            &path("messages:list"),
            &channel_a,
            Some(Value::Array(vec![])),
        );
        store.set_query(&path("messages.js:list"), &channel_b, None);
        store.set_query(&path("counter:get"), &btreemap! {}, Some(1.0.into()));

        let mut all: Vec<_> = store.get_all_queries(&path("messages:list")).collect();
        all.sort_by_key(|query| format!("{:?}", query.args));
        let empty = Value::Array(vec![]);
        assert_eq!(
            all,
            vec![
                OptimisticQuery {
                    args: &channel_a,
                    value: Some(&empty),
                },
                OptimisticQuery {
                    args: &channel_b,
                    value: None,
                },
            ]
        );
    }

    #[test]
    fn test_update_returning_error_is_undone_and_dropped() {
        let token = serialize_path_and_args(&path("counter:get").canonicalize(), &btreemap! {});
        let mut results = OptimisticQueryResults::default();
        results.ingest_query_results_from_server(server_results(1.0.into()), &BTreeSet::new());
        results
            .apply_optimistic_update(increment(), RequestId::new(0))
            .unwrap();

        // Fails only when replayed on new data, after a partial write.
        results
            .apply_optimistic_update(
                Box::new(|store| {
                    let path = path("counter:get");
                    let args = btreemap! {};
                    let Some(&Value::Float64(current)) = store.get_query(&path, &args) else {
                        return Ok(());
                    };
                    store.set_query(&path, &args, Some(Value::Null));
                    anyhow::ensure!(current < 5.0, "replay failed");
                    Ok(())
                }),
                RequestId::new(1),
            )
            .unwrap();
        assert_eq!(
            results.query_result(&token),
            Some(FunctionResult::Value(Value::Null))
        );

        results.ingest_query_results_from_server(server_results(10.0.into()), &BTreeSet::new());
        assert_eq!(
            results.query_result(&token),
            Some(FunctionResult::Value(11.0.into()))
        );
        assert_eq!(results.optimistic_updates.len(), 1);

        // An update that fails on its first run returns its error and is never
        // registered.
        let error = results
            .apply_optimistic_update(
                Box::new(|store| {
                    store.set_query(&path("counter:get"), &btreemap! {}, None);
                    anyhow::bail!("bad update");
                }),
                RequestId::new(2),
            )
            .unwrap_err();
        assert_eq!(error.to_string(), "bad update");
        assert_eq!(
            results.query_result(&token),
            Some(FunctionResult::Value(11.0.into()))
        );
        assert_eq!(results.optimistic_updates.len(), 1);
    }
}
