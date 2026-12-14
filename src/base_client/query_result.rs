use convex_sync_types::{
    types::ErrorPayload,
    QueryId,
};
use imbl::{
    OrdMap,
    OrdSet,
};

use super::SubscriberId;
use crate::{
    ConvexError,
    Value,
};

/// Result of a Convex function (query/mutation/action).
///
/// The function returns a Convex value or an error message string.
#[derive(Clone, Eq, PartialEq)]
pub enum FunctionResult {
    /// The Convex value returned on a successful run of a Convex function
    Value(Value),
    /// The error message of a Convex function run that does not complete
    /// successfully.
    ErrorMessage(String),
    /// The error payload of a Convex function run that doesn't complete
    /// successfully, with an application-level error.
    ConvexError(ConvexError),
}

impl From<Result<Value, ErrorPayload<Value>>> for FunctionResult {
    fn from(result: Result<Value, ErrorPayload<Value>>) -> Self {
        match result {
            Ok(value) => FunctionResult::Value(value),
            Err(ErrorPayload::ErrorData { message, data }) => {
                FunctionResult::ConvexError(ConvexError { message, data })
            },
            Err(ErrorPayload::Message(message)) => FunctionResult::ErrorMessage(message),
        }
    }
}

impl From<FunctionResult> for Result<Value, ErrorPayload<Value>> {
    fn from(result: FunctionResult) -> Self {
        match result {
            FunctionResult::Value(value) => Ok(value),
            FunctionResult::ErrorMessage(error) => Err(ErrorPayload::Message(error)),
            FunctionResult::ConvexError(error) => Err(ErrorPayload::ErrorData {
                message: error.message,
                data: error.data,
            }),
        }
    }
}

impl std::fmt::Debug for FunctionResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FunctionResult::Value(value) => f.debug_tuple("Value").field(value).finish(),
            FunctionResult::ErrorMessage(error) => write!(f, "{error}"),
            FunctionResult::ConvexError(error) => {
                f.debug_tuple("ConvexError").field(error).finish()
            },
        }
    }
}

/// A mapping from [`SubscriberId`] to its current result [`FunctionResult`]
/// for each actively subscribed query.
#[derive(Clone, Default, Debug)]
pub struct QueryResults {
    pub(super) results: OrdMap<QueryId, FunctionResult>,
    pub(super) subscribers: OrdSet<SubscriberId>,
    /// Queries showing a value restored from the query cache rather than one
    /// the server sent in this run, with the value's server timestamp.
    pub(super) cached: OrdMap<QueryId, u64>,
    /// How many times the signed-in user signed out or someone else signed in.
    pub(crate) user_changes: u64,
    /// What `user_changes` was when the user that `results` belong to was
    /// signed in. It's lower than `user_changes` while `results` are still a
    /// previous user's, until the server sends the current user's.
    pub(crate) user_changes_of_results: u64,
}

impl QueryResults {
    /// Get the [`FunctionResult`] for the given [`SubscriberId`]
    pub fn get(&self, subscriber_id: &SubscriberId) -> Option<&FunctionResult> {
        if !self.subscribers.contains(subscriber_id) {
            return None;
        };
        self.results.get(&subscriber_id.0)
    }

    /// Whether the result for the given [`SubscriberId`] was restored from
    /// the query cache and the server hasn't sent a result in this run yet.
    /// Cached results may be outdated, and results cached for different
    /// queries may be from different times.
    pub fn is_cached(&self, subscriber_id: &SubscriberId) -> bool {
        self.cached_server_ts(subscriber_id).is_some()
    }

    /// If the result for the given [`SubscriberId`] was restored from the
    /// query cache, the server timestamp, in nanoseconds since the Unix epoch,
    /// at which the server last sent it.
    pub fn cached_server_ts(&self, subscriber_id: &SubscriberId) -> Option<u64> {
        if !self.subscribers.contains(subscriber_id) {
            return None;
        }
        self.cached.get(&subscriber_id.0).copied()
    }

    /// Get the size of the map.
    pub fn len(&self) -> usize {
        self.subscribers.len()
    }

    /// Test whether the map is empty.
    pub fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
    }

    /// Get an iterator over the subscriber_id/query_result pairs of the map.
    pub fn iter(&self) -> impl Iterator<Item = (&SubscriberId, Option<&FunctionResult>)> {
        self.subscribers.iter().map(|s| (s, self.results.get(&s.0)))
    }
}

#[cfg(test)]
mod tests {
    use convex_sync_types::QueryId;
    use imbl::{
        ordmap,
        ordset,
    };

    use crate::{
        base_client::SubscriberId,
        FunctionResult,
        QueryResults,
        Value,
    };

    #[test]
    fn test_query_results() {
        let q = QueryId::new;
        let s = SubscriberId;

        let qr = QueryResults {
            results: ordmap! {
                q(0) => FunctionResult::Value(Value::Null),
                q(1) => FunctionResult::Value(Value::Int64(5))
            },
            subscribers: ordset! {
                s(q(0), 0),
                s(q(0), 1),
                s(q(1), 0),
                s(q(2), 0)
            },
            cached: ordmap! { q(1) => 7 },
            user_changes: 0,
            user_changes_of_results: 0,
        };
        assert_eq!(qr.cached_server_ts(&s(q(1), 0)), Some(7));
        assert!(!qr.is_cached(&s(q(0), 0)));
        assert!(qr.is_cached(&s(q(1), 0)));
        assert!(!qr.is_cached(&s(q(3), 0)));
        assert_eq!(
            qr.get(&s(q(0), 0)),
            Some(&FunctionResult::Value(Value::Null))
        );
        assert_eq!(
            qr.get(&s(q(0), 1)),
            Some(&FunctionResult::Value(Value::Null))
        );
        assert_eq!(
            qr.get(&s(q(1), 0)),
            Some(&FunctionResult::Value(Value::Int64(5)))
        );
        assert_eq!(qr.get(&s(q(2), 0)), None,);
        assert_eq!(qr.len(), 4);
        assert!(!qr.is_empty());
        let v: Vec<_> = qr.iter().collect();
        assert_eq!(
            v,
            vec![
                (&s(q(0), 0), Some(&FunctionResult::Value(Value::Null))),
                (&s(q(0), 1), Some(&FunctionResult::Value(Value::Null))),
                (&s(q(1), 0), Some(&FunctionResult::Value(Value::Int64(5)))),
                (&s(q(2), 0), None),
            ],
        );
    }
}
