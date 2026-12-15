//! Query results kept across client restarts, so subscriptions can show the
//! last known value before the client connects.
use std::collections::{
    BTreeMap,
    BTreeSet,
};

use anyhow::Context;
use convex_sync_types::{
    AuthenticationToken,
    CanonicalizedUdfPath,
};
use serde_json::{
    json,
    Value as JsonValue,
};

use super::{
    identity::owner,
    serialize_path_and_args,
    QueryToken,
};
use crate::Value;

/// The default for the most bytes of query results a query cache saves.
pub const DEFAULT_QUERY_CACHE_MAX_BYTES: usize = 2 * 1024 * 1024;

/// The version of the saved format. Saves in another format are ignored.
const FORMAT_VERSION: u64 = 1;

struct CachedQuery {
    udf_path: String,
    args: BTreeMap<String, Value>,
    value: Value,
    /// When the server sent `value`, in nanoseconds since the Unix epoch.
    server_ts: u64,
    /// Orders results the server sent at the same `server_ts`: higher was
    /// recorded later.
    seq: u64,
}

/// The latest server result of each query, for one user.
pub(super) struct QueryCache {
    deployment_url: String,
    max_bytes: usize,
    /// The user the results belong to, or `None` if they can't be identified.
    owner: Option<String>,
    /// Whether the client uses the owner's token, so new results are theirs.
    recording: bool,
    /// The owner's token, if the server rejected it and the client hasn't
    /// fetched a different one since. Meanwhile results aren't recorded and
    /// restored values aren't shown, but the owner's results stay saved.
    rejected_token: Option<AuthenticationToken>,
    queries: BTreeMap<QueryToken, CachedQuery>,
    /// Queries restored from storage that the server hasn't sent since.
    restored: BTreeSet<QueryToken>,
    changed: bool,
    next_seq: u64,
}

impl QueryCache {
    /// Restores the results in `saved`, as returned by
    /// [`snapshot`](Self::snapshot). Results saved for another deployment,
    /// or in another format, are dropped.
    pub(super) fn new(deployment_url: &str, max_bytes: usize, saved: Option<&[u8]>) -> Self {
        let mut cache = Self {
            deployment_url: deployment_url.to_owned(),
            max_bytes,
            owner: owner(&AuthenticationToken::None),
            recording: true,
            rejected_token: None,
            queries: BTreeMap::new(),
            restored: BTreeSet::new(),
            changed: false,
            next_seq: 0,
        };
        if let Some(saved) = saved {
            if let Err(e) = cache.restore(saved) {
                tracing::warn!("Ignoring the saved query cache: {e:?}");
                cache.queries.clear();
                cache.changed = true;
            }
            // A snapshot saved under a larger `max_bytes` is trimmed by the
            // next `snapshot` call, which only runs when `changed` is set.
            if saved.len() > max_bytes {
                cache.changed = true;
            }
        }
        cache.restored = cache.queries.keys().cloned().collect();
        // The client starts without a token.
        cache.set_token(&AuthenticationToken::None, false);
        cache
    }

    fn restore(&mut self, saved: &[u8]) -> anyhow::Result<()> {
        let saved: JsonValue = serde_json::from_slice(saved)?;
        anyhow::ensure!(
            saved["version"].as_u64() == Some(FORMAT_VERSION),
            "unknown format"
        );
        if saved["deploymentUrl"].as_str() != Some(&self.deployment_url) {
            self.changed = true;
            return Ok(());
        }
        let mut queries = vec![];
        for query in saved["queries"].as_array().context("missing queries")? {
            let udf_path = query["udfPath"].as_str().context("missing udfPath")?;
            let Value::Object(args) = Value::try_from(query["args"].clone())? else {
                anyhow::bail!("args aren't an object");
            };
            let token = serialize_path_and_args(&udf_path.parse::<CanonicalizedUdfPath>()?, &args);
            let value = Value::try_from(query["value"].clone())?;
            let server_ts = query["serverTs"].as_u64().context("missing serverTs")?;
            queries.push((token, udf_path.to_owned(), args, value, server_ts));
        }
        // Only once every query parses, so a corrupt snapshot leaves no owner.
        self.owner = saved["owner"].as_str().map(str::to_owned);
        // Snapshots list the newest first.
        for (token, udf_path, args, value, server_ts) in queries.into_iter().rev() {
            let seq = self.take_seq();
            self.queries.insert(
                token,
                CachedQuery {
                    udf_path,
                    args,
                    value,
                    server_ts,
                    seq,
                },
            );
        }
        Ok(())
    }

    /// The restored value standing in for `token` until the server sends one,
    /// with its server timestamp.
    pub(super) fn restored_value(&self, token: &QueryToken) -> Option<(&Value, u64)> {
        if self.rejected_token.is_some() || !self.restored.contains(token) {
            return None;
        }
        let query = self.queries.get(token)?;
        Some((&query.value, query.server_ts))
    }

    /// Whether `token` has a restored value that isn't shown because the
    /// server rejected the client's auth token.
    pub(super) fn is_restored_value_hidden(&self, token: &QueryToken) -> bool {
        self.rejected_token.is_some() && self.restored.contains(token)
    }

    pub(super) fn has_restored(&self) -> bool {
        self.rejected_token.is_none() && !self.restored.is_empty()
    }

    /// Whether the results belong to someone who was signed in, rather than to
    /// nobody.
    pub(super) fn is_owner_signed_in(&self) -> bool {
        self.owner != owner(&AuthenticationToken::None)
    }

    fn take_seq(&mut self) -> u64 {
        self.next_seq += 1;
        self.next_seq
    }

    /// The client now uses `token`. If the app signed out or in as someone
    /// other than the owner, the owner's results are deleted. A token fetch
    /// that failed, e.g. offline, keeps them. `signed_in` is whether `token`
    /// was fetched, or set to none by signing out.
    ///
    /// Returns whether the owner changed, so the caller can save the deletion
    /// right away.
    pub(super) fn set_token(&mut self, token: &AuthenticationToken, signed_in: bool) -> bool {
        let token_owner = owner(token);
        let owner_changed = signed_in && token_owner != self.owner;
        if owner_changed {
            self.clear();
            self.owner = token_owner;
            self.changed = true;
        }
        // A fetcher can return the rejected token again, and the server would
        // reject it again.
        if signed_in && self.rejected_token.as_ref() != Some(token) {
            self.rejected_token = None;
        }
        self.recording =
            self.rejected_token.is_none() && self.owner.is_some() && owner(token) == self.owner;
        owner_changed
    }

    /// The snapshot last returned by [`snapshot`](Self::snapshot) wasn't
    /// saved, so the next call returns one again.
    pub(super) fn save_failed(&mut self) {
        self.changed = true;
    }

    /// The server rejected the client's `token`, usually because it expired.
    /// Until [`set_token`](Self::set_token) is called with a different fetched
    /// token, results aren't recorded and restored values aren't shown. The
    /// owner's results are kept: if the fetched token is the owner's, they're
    /// shown and saved again, and if it's someone else's, `set_token` deletes
    /// them.
    pub(super) fn reject_token(&mut self, token: &AuthenticationToken) {
        // After a sign-out, the error is for the previous user's token.
        if matches!(token, AuthenticationToken::None) {
            return;
        }
        self.rejected_token = Some(token.clone());
        self.recording = false;
    }

    /// The server uses the client's `token`, so if it rejected the same token
    /// before, e.g. because the auth provider was down, it accepts it now.
    pub(super) fn accept_token(&mut self, token: &AuthenticationToken) {
        if self.rejected_token.take().is_some() {
            self.set_token(token, false);
        }
    }

    /// Records the result the server sent for `token`, if it's the owner's.
    pub(super) fn record(
        &mut self,
        token: &QueryToken,
        udf_path: &str,
        args: &BTreeMap<String, Value>,
        value: &Value,
        server_ts: u64,
    ) {
        self.restored.remove(token);
        if !self.recording {
            return;
        }
        let seq = self.take_seq();
        self.queries.insert(
            token.clone(),
            CachedQuery {
                udf_path: udf_path.to_owned(),
                args: args.clone(),
                value: value.clone(),
                server_ts,
                seq,
            },
        );
        self.changed = true;
    }

    /// Deletes the result for `token`, e.g. because the query failed, if
    /// the failure is the owner's.
    pub(super) fn remove(&mut self, token: &QueryToken) {
        self.restored.remove(token);
        if !self.recording {
            return;
        }
        if self.queries.remove(token).is_some() {
            self.changed = true;
        }
    }

    /// The server answered for `token`, but not for the owner, so the
    /// restored value stops standing in for its result.
    pub(super) fn forget_restored(&mut self, token: &QueryToken) {
        self.restored.remove(token);
    }

    /// Deletes every result.
    pub(super) fn clear(&mut self) {
        self.changed |= !self.queries.is_empty();
        self.queries.clear();
        self.restored.clear();
    }

    /// The results to save, if they changed since the last call. Only the
    /// newest results that fit in a snapshot of `max_bytes` are saved. The
    /// rest are forgotten, except restored values still standing in for a
    /// server result.
    pub(super) fn snapshot(&mut self) -> Option<Vec<u8>> {
        if !std::mem::take(&mut self.changed) {
            return None;
        }
        let mut queries: Vec<_> = self
            .queries
            .iter()
            .map(|(token, query)| {
                let json = json!({
                    "udfPath": query.udf_path,
                    "args": JsonValue::from(Value::Object(query.args.clone())),
                    "value": JsonValue::from(query.value.clone()),
                    "serverTs": query.server_ts,
                });
                (
                    (query.server_ts, query.seq),
                    token.clone(),
                    json.to_string(),
                )
            })
            .collect();
        queries.sort_by_key(|(recency, ..)| std::cmp::Reverse(*recency));
        let header = json!({
            "version": FORMAT_VERSION,
            "deploymentUrl": self.deployment_url,
            "owner": self.owner,
        })
        .to_string();
        // Splice in the queries, which are already serialized.
        let header = header.strip_suffix('}').expect("an object");
        let mut size = header.len() + ",\"queries\":[]}".len();
        let mut kept = vec![];
        for (_, token, json) in queries {
            // With the comma separating it from the previous query.
            let entry_size = json.len() + 1;
            if size + entry_size > self.max_bytes {
                if !self.restored.contains(&token) {
                    self.queries.remove(&token);
                }
            } else {
                size += entry_size;
                kept.push(json);
            }
        }
        Some(format!("{header},\"queries\":[{}]}}", kept.join(",")).into_bytes())
    }
}

/// Stands in for a [`QueryCache`] until the saved snapshot can be read. On iOS,
/// an app launched before the phone is first unlocked can't read its files.
///
/// Meanwhile the client works as it does without a query cache, and the
/// snapshot is kept because it may hold the current user's results. Once a
/// user signs in, [`snapshot`](Self::snapshot) returns an empty snapshot owned
/// by them, to save over the unread one if it still can't be read.
pub(super) struct UnreadQueryCache {
    deployment_url: String,
    max_bytes: usize,
    /// The token of the user who signed in since the client started, if any.
    signed_in: Option<AuthenticationToken>,
    /// Whether [`snapshot`](Self::snapshot) returns the empty snapshot owned
    /// by the user in `signed_in`, which hasn't been saved yet.
    empty_snapshot_due: bool,
}

impl UnreadQueryCache {
    pub(super) fn new(deployment_url: &str, max_bytes: usize) -> Self {
        Self {
            deployment_url: deployment_url.to_owned(),
            max_bytes,
            signed_in: None,
            empty_snapshot_due: false,
        }
    }

    /// The client is about to use `token`; `signed_in` is as in
    /// [`QueryCache::set_token`]. If the app signed out, or in as someone
    /// other than the user before, this returns an empty cache owned by that
    /// user. Passing `token` to its `set_token` then deletes their results
    /// from storage, as it would have if the snapshot had been read. Otherwise
    /// a later run could read the snapshot and show it to someone else.
    pub(super) fn replace_for(
        &mut self,
        token: &AuthenticationToken,
        signed_in: bool,
    ) -> Option<QueryCache> {
        if !signed_in {
            return None;
        }
        let previous_owner = self.signed_in.as_ref().map(owner);
        let signed_out = matches!(token, AuthenticationToken::None);
        if !signed_out
            && previous_owner
                .as_ref()
                .is_none_or(|previous| *previous == owner(token))
        {
            // Whose results the unread snapshot holds is unknown, so a later
            // run that reads it can't tell whether this user may see them.
            self.empty_snapshot_due |= previous_owner.is_none();
            self.signed_in = Some(token.clone());
            return None;
        }
        let mut cache = QueryCache::new(&self.deployment_url, self.max_bytes, None);
        cache.owner = previous_owner.flatten();
        Some(cache)
    }

    /// Whether [`snapshot`](Self::snapshot) has an empty snapshot to return.
    pub(super) fn has_snapshot(&self) -> bool {
        self.empty_snapshot_due
    }

    /// An empty snapshot owned by the user who signed in, the first time
    /// this is called after they did, and again after
    /// [`save_failed`](Self::save_failed). Load the unread snapshot again
    /// before saving this over it: if it can be read,
    /// [`read`](Self::read) keeps its results when they're this user's.
    pub(super) fn snapshot(&mut self) -> Option<Vec<u8>> {
        if !std::mem::take(&mut self.empty_snapshot_due) {
            return None;
        }
        let mut cache = QueryCache::new(&self.deployment_url, self.max_bytes, None);
        cache.set_token(self.signed_in.as_ref()?, true);
        cache.snapshot()
    }

    /// The empty snapshot last returned by [`snapshot`](Self::snapshot)
    /// wasn't saved, so the next call returns it again.
    pub(super) fn save_failed(&mut self) {
        self.empty_snapshot_due = self.signed_in.is_some();
    }

    /// The cache restored from `saved`, the snapshot that can be read after
    /// all, without its results if they aren't those of the user who signed in
    /// meanwhile. Also returns whether that deleted them, as
    /// [`QueryCache::set_token`] does, so the caller can save the deletion
    /// right away.
    pub(super) fn read(self, saved: Option<&[u8]>) -> (QueryCache, bool) {
        let mut cache = QueryCache::new(&self.deployment_url, self.max_bytes, saved);
        let owner_changed = match &self.signed_in {
            Some(token) => cache.set_token(token, true),
            None => false,
        };
        (cache, owner_changed)
    }
}

#[cfg(test)]
mod tests {
    use maplit::btreemap;
    use proptest::prelude::*;

    use super::*;

    const DEPLOYMENT_URL: &str = "https://cool-music-123.convex.cloud/";

    fn token(i: i64) -> QueryToken {
        serialize_path_and_args(&"counter:get".parse().unwrap(), &args(i))
    }

    fn args(i: i64) -> BTreeMap<String, Value> {
        btreemap! { "i".into() => Value::Int64(i) }
    }

    fn record(cache: &mut QueryCache, i: i64, value: f64, server_ts: u64) {
        cache.record(
            &token(i),
            "counter.js:get",
            &args(i),
            &value.into(),
            server_ts,
        );
    }

    fn user_token(subject: &str) -> AuthenticationToken {
        let claims = json!({ "iss": "https://auth.example.com", "sub": subject });
        let payload = base64::encode_config(claims.to_string(), base64::URL_SAFE_NO_PAD);
        AuthenticationToken::User(format!("header.{payload}.signature"))
    }

    /// A cache restored from `cache`'s snapshot, as in the next run.
    fn next_run(cache: &mut QueryCache) -> QueryCache {
        let saved = cache.snapshot().expect("the cache changed");
        QueryCache::new(DEPLOYMENT_URL, DEFAULT_QUERY_CACHE_MAX_BYTES, Some(&saved))
    }

    fn new_cache() -> QueryCache {
        QueryCache::new(DEPLOYMENT_URL, DEFAULT_QUERY_CACHE_MAX_BYTES, None)
    }

    #[test]
    fn test_snapshot_round_trip() {
        let mut cache = new_cache();
        record(&mut cache, 1, 1.0, 7);
        assert_eq!(cache.restored_value(&token(1)), None);
        let restored = next_run(&mut cache);
        assert_eq!(
            restored.restored_value(&token(1)),
            Some((&Value::from(1.0), 7))
        );
        // Nothing changed since.
        assert_eq!(cache.snapshot(), None);
    }

    #[test]
    fn test_server_results_replace_restored_ones() {
        let mut cache = new_cache();
        record(&mut cache, 1, 1.0, 1);
        let mut restored = next_run(&mut cache);
        restored.set_token(&AuthenticationToken::None, true);
        record(&mut restored, 1, 2.0, 2);
        assert_eq!(restored.restored_value(&token(1)), None);
        assert_eq!(
            next_run(&mut restored).restored_value(&token(1)),
            Some((&Value::from(2.0), 2))
        );
    }

    #[test]
    fn test_other_deployments_and_formats_are_dropped() {
        let mut cache = new_cache();
        record(&mut cache, 1, 1.0, 1);
        let saved = cache.snapshot().unwrap();
        let other = QueryCache::new("https://other-456.convex.cloud/", 100, Some(&saved));
        assert!(!other.has_restored());
        let corrupt = QueryCache::new(DEPLOYMENT_URL, 100, Some(b"not json"));
        assert!(!corrupt.has_restored());
    }

    #[test]
    fn test_snapshot_keeps_the_newest_results_that_fit() {
        let mut cache = new_cache();
        record(&mut cache, 1, 1.0, 1);
        record(&mut cache, 2, 2.0, 2);
        let one_query = {
            let mut single = new_cache();
            record(&mut single, 2, 2.0, 2);
            single.snapshot().unwrap().len()
        };
        // The limit counts a comma before the first query too.
        cache.max_bytes = one_query + 1;
        let restored = next_run(&mut cache);
        assert_eq!(restored.restored_value(&token(1)), None);
        assert_eq!(
            restored.restored_value(&token(2)),
            Some((&Value::from(2.0), 2))
        );
    }

    #[test]
    fn test_the_owners_results_are_shown_until_someone_else_signs_in() {
        let mut cache = new_cache();
        cache.set_token(&user_token("alice"), true);
        record(&mut cache, 1, 1.0, 1);
        let saved = cache.snapshot().unwrap();

        // Shown at launch, and after a failed fetch.
        let mut restored = QueryCache::new(DEPLOYMENT_URL, 100, Some(&saved));
        assert!(restored.restored_value(&token(1)).is_some());
        restored.set_token(&AuthenticationToken::None, false);
        assert!(restored.restored_value(&token(1)).is_some());
        // Kept when Alice's token arrives.
        restored.set_token(&user_token("alice"), true);
        assert!(restored.restored_value(&token(1)).is_some());

        for other in [AuthenticationToken::None, user_token("bob")] {
            let mut restored = QueryCache::new(DEPLOYMENT_URL, 100, Some(&saved));
            restored.set_token(&other, true);
            assert!(!restored.has_restored());
            // The deletion is saved.
            assert!(restored.snapshot().is_some());
        }
    }

    #[test]
    fn test_results_for_someone_other_than_the_owner_are_not_recorded() {
        let mut cache = new_cache();
        cache.set_token(&user_token("alice"), true);
        record(&mut cache, 1, 1.0, 1);
        let mut restored = next_run(&mut cache);
        // The fetch failed, so the server sends anonymous results.
        restored.set_token(&AuthenticationToken::None, false);
        record(&mut restored, 2, 2.0, 2);
        assert_eq!(restored.snapshot(), None);

        // Nor are results for a user who can't be identified.
        let mut cache = new_cache();
        cache.set_token(&AuthenticationToken::User("opaque".into()), true);
        // The new owner is saved, but none of their results.
        assert!(cache.snapshot().is_some());
        record(&mut cache, 1, 1.0, 1);
        assert_eq!(cache.snapshot(), None);
    }

    fn record_value(cache: &mut QueryCache, i: i64, value: Value, server_ts: u64) {
        cache.record(&token(i), "counter.js:get", &args(i), &value, server_ts);
    }

    /// The size a cache counts for a snapshot of `records`.
    fn counted_size(records: &[(i64, Value)]) -> usize {
        let mut cache = new_cache();
        for (i, value) in records {
            record_value(&mut cache, *i, value.clone(), 1);
        }
        // The limit counts a comma before the first query too.
        cache.snapshot().unwrap().len() + 1
    }

    #[test]
    fn test_snapshot_keeps_restored_values_it_doesnt_save() {
        let mut cache = new_cache();
        record(&mut cache, 1, 1.0, 1);
        record(&mut cache, 2, 2.0, 2);
        let mut restored = next_run(&mut cache);
        restored.max_bytes = counted_size(&[(2, 2.0.into())]);
        restored.changed = true;
        let saved = restored.snapshot().unwrap();

        // The older result isn't saved, but is still shown.
        let next = QueryCache::new(DEPLOYMENT_URL, DEFAULT_QUERY_CACHE_MAX_BYTES, Some(&saved));
        assert_eq!(next.restored_value(&token(1)), None);
        assert_eq!(
            restored.restored_value(&token(1)),
            Some((&Value::from(1.0), 1))
        );
    }

    #[test]
    fn test_restoring_with_a_lower_limit_saves_a_trimmed_snapshot() {
        let mut cache = new_cache();
        record(&mut cache, 1, 1.0, 1);
        record(&mut cache, 2, 2.0, 2);
        let saved = cache.snapshot().unwrap();
        let max_bytes = counted_size(&[(2, 2.0.into())]);

        let mut restored = QueryCache::new(DEPLOYMENT_URL, max_bytes, Some(&saved));
        let trimmed = restored.snapshot().expect("the snapshot is over the limit");
        assert!(trimmed.len() <= max_bytes);
        let next = QueryCache::new(DEPLOYMENT_URL, max_bytes, Some(&trimmed));
        assert_eq!(next.restored_value(&token(1)), None);
        assert!(next.restored_value(&token(2)).is_some());
    }

    #[test]
    fn test_an_oversized_result_doesnt_evict_older_ones() {
        let huge = Value::String("x".repeat(10_000));
        let mut cache = new_cache();
        record(&mut cache, 1, 1.0, 1);
        record_value(&mut cache, 2, huge, 2);
        record(&mut cache, 3, 3.0, 3);
        cache.max_bytes = counted_size(&[(1, 1.0.into()), (3, 3.0.into())]);

        let restored = next_run(&mut cache);
        assert!(restored.restored_value(&token(1)).is_some());
        assert_eq!(restored.restored_value(&token(2)), None);
        assert!(restored.restored_value(&token(3)).is_some());
    }

    #[test]
    fn test_equal_timestamps_keep_the_latest_recorded() {
        let mut cache = new_cache();
        record(&mut cache, 1, 1.0, 5);
        record(&mut cache, 2, 2.0, 5);
        cache.max_bytes = counted_size(&[(2, 2.0.into())]);

        let restored = next_run(&mut cache);
        assert_eq!(restored.restored_value(&token(1)), None);
        assert!(restored.restored_value(&token(2)).is_some());
    }

    #[test]
    fn test_a_corrupt_snapshot_doesnt_keep_its_owner() {
        let saved = json!({
            "version": FORMAT_VERSION,
            "deploymentUrl": DEPLOYMENT_URL,
            "owner": "user:https://auth.example.com|alice",
            "queries": [{ "udfPath": "counter:get" }],
        })
        .to_string();
        let mut cache = QueryCache::new(
            DEPLOYMENT_URL,
            DEFAULT_QUERY_CACHE_MAX_BYTES,
            Some(saved.as_bytes()),
        );
        // The app has no users, so its results are recorded.
        record(&mut cache, 1, 1.0, 1);
        assert!(next_run(&mut cache).restored_value(&token(1)).is_some());
    }

    #[test]
    fn test_a_new_owner_is_saved_even_without_results() {
        let mut cache = new_cache();
        cache.set_token(&user_token("alice"), true);
        let saved = cache.snapshot().expect("the owner changed");
        assert!(String::from_utf8(saved).unwrap().contains("alice"));
    }

    #[test]
    fn test_failed_refresh_preserves_the_rejected_owners_saved_results() {
        let alice = user_token("alice");
        let mut cache = new_cache();
        cache.set_token(&alice, true);
        record(&mut cache, 1, 1.0, 1);
        let saved = cache.snapshot().unwrap();

        let mut restored =
            QueryCache::new(DEPLOYMENT_URL, DEFAULT_QUERY_CACHE_MAX_BYTES, Some(&saved));
        restored.set_token(&alice, true);
        restored.reject_token(&alice);

        // An offline refresh has not signed Alice out, so it must neither
        // change the owner nor save a deletion. The rejected value stays hidden
        // until the server accepts a token.
        assert!(!restored.set_token(&AuthenticationToken::None, false));
        assert_eq!(restored.owner, owner(&alice));
        assert!(restored.queries.contains_key(&token(1)));
        assert!(restored.is_restored_value_hidden(&token(1)));
        assert_eq!(restored.snapshot(), None);

        // Fetching the same rejected token does not make new server results
        // safe to record.
        assert!(!restored.set_token(&alice, true));
        record(&mut restored, 2, 2.0, 2);
        assert!(!restored.queries.contains_key(&token(2)));
        restored.accept_token(&alice);
        assert_eq!(
            restored.restored_value(&token(1)),
            Some((&Value::from(1.0), 1))
        );
    }

    #[test]
    fn test_new_owner_after_rejection_replaces_the_cache_and_can_record() {
        let alice = user_token("alice");
        let bob = user_token("bob");
        let mut cache = new_cache();
        cache.set_token(&alice, true);
        record(&mut cache, 1, 1.0, 1);
        cache.reject_token(&alice);

        assert!(cache.set_token(&bob, true));
        assert_eq!(cache.owner, owner(&bob));
        assert_eq!(cache.rejected_token, None);
        assert!(cache.queries.is_empty());
        record(&mut cache, 2, 2.0, 2);

        let saved = cache.snapshot().expect("Bob's cache changed");
        let restored = QueryCache::new(DEPLOYMENT_URL, DEFAULT_QUERY_CACHE_MAX_BYTES, Some(&saved));
        assert_eq!(restored.owner, owner(&bob));
        assert_eq!(restored.restored_value(&token(1)), None);
        assert_eq!(
            restored.restored_value(&token(2)),
            Some((&Value::from(2.0), 2))
        );
    }

    fn trim_case() -> impl Strategy<Value = (usize, usize, usize)> {
        (1usize..8, 0usize..64)
            .prop_flat_map(|(count, value_len)| (Just(count), 1usize..count + 1, Just(value_len)))
    }

    /// Exercises serialization and restart plumbing under arbitrary state
    /// transitions. The auth policy itself is also asserted directly above,
    /// rather than relying only on this model's transition logic as its oracle.
    #[derive(Clone, Debug)]
    enum CacheOp {
        SignIn(u8),
        SignOut,
        InitialFetchFailed,
        RefreshFailed,
        Record {
            query: i64,
            value: i64,
            server_ts: u64,
        },
        Remove(i64),
        RejectToken,
        AcceptToken,
        Save,
        /// Storage fails to write the snapshot.
        SaveFailed,
        Restart,
        /// The app is killed before its last changes are saved.
        RestartWithoutSaving,
    }

    fn cache_op() -> impl Strategy<Value = CacheOp> {
        prop_oneof![
            2 => (0u8..4).prop_map(CacheOp::SignIn),
            1 => Just(CacheOp::SignOut),
            1 => Just(CacheOp::InitialFetchFailed),
            1 => Just(CacheOp::RefreshFailed),
            5 => (0i64..4, any::<i64>(), 0u64..20).prop_map(
                |(query, value, server_ts)| CacheOp::Record {
                    query,
                    value,
                    server_ts,
                }
            ),
            2 => (0i64..4).prop_map(CacheOp::Remove),
            1 => Just(CacheOp::RejectToken),
            1 => Just(CacheOp::AcceptToken),
            2 => Just(CacheOp::Save),
            1 => Just(CacheOp::SaveFailed),
            1 => Just(CacheOp::Restart),
            1 => Just(CacheOp::RestartWithoutSaving),
        ]
    }

    fn model_token(user: u8) -> AuthenticationToken {
        match user {
            0 => AuthenticationToken::None,
            1 => user_token("alice"),
            2 => user_token("bob"),
            3 => AuthenticationToken::User("opaque".into()),
            _ => unreachable!(),
        }
    }

    struct CacheModel {
        owner: Option<String>,
        token: AuthenticationToken,
        recording: bool,
        rejected_token: Option<AuthenticationToken>,
        queries: BTreeMap<i64, (Value, u64)>,
        restored: BTreeSet<i64>,
        changed: bool,
        saved: Option<Vec<u8>>,
        saved_owner: Option<Option<String>>,
        saved_queries: BTreeMap<i64, (Value, u64)>,
    }

    impl CacheModel {
        fn new() -> Self {
            Self {
                owner: owner(&AuthenticationToken::None),
                token: AuthenticationToken::None,
                recording: true,
                rejected_token: None,
                queries: BTreeMap::new(),
                restored: BTreeSet::new(),
                changed: false,
                saved: None,
                saved_owner: None,
                saved_queries: BTreeMap::new(),
            }
        }

        fn set_token(&mut self, token: AuthenticationToken, signed_in: bool) {
            let token_owner = owner(&token);
            if signed_in && token_owner != self.owner {
                self.owner = token_owner.clone();
                self.queries.clear();
                self.restored.clear();
                self.changed = true;
            }
            if signed_in && self.rejected_token.as_ref() != Some(&token) {
                self.rejected_token = None;
            }
            self.recording =
                self.rejected_token.is_none() && self.owner.is_some() && token_owner == self.owner;
            self.token = token;
        }

        fn record(&mut self, query: i64, value: i64, server_ts: u64) {
            self.restored.remove(&query);
            if self.recording {
                self.queries
                    .insert(query, (Value::Float64(value as f64), server_ts));
                self.changed = true;
            }
        }

        fn remove(&mut self, query: i64) {
            self.restored.remove(&query);
            if self.recording && self.queries.remove(&query).is_some() {
                self.changed = true;
            }
        }

        /// Takes the cache's snapshot, which must hold its latest changes.
        fn snapshot(&mut self, cache: &mut QueryCache) -> Option<Vec<u8>> {
            let snapshot = cache.snapshot();
            assert_eq!(snapshot.is_some(), self.changed);
            if let Some(snapshot) = &snapshot {
                let (snapshot_owner, snapshot_queries) = snapshot_state(snapshot);
                assert_eq!(snapshot_owner, self.owner);
                assert_eq!(snapshot_queries, self.queries);
            }
            snapshot
        }

        fn save(&mut self, cache: &mut QueryCache) {
            let Some(snapshot) = self.snapshot(cache) else {
                return;
            };
            self.saved = Some(snapshot);
            self.saved_owner = Some(self.owner.clone());
            self.saved_queries = self.queries.clone();
            self.changed = false;
        }

        fn restart(&mut self, cache: &mut QueryCache) {
            *cache = QueryCache::new(
                DEPLOYMENT_URL,
                DEFAULT_QUERY_CACHE_MAX_BYTES,
                self.saved.as_deref(),
            );
            self.owner = self
                .saved_owner
                .clone()
                .unwrap_or_else(|| owner(&AuthenticationToken::None));
            self.queries = self.saved_queries.clone();
            self.restored = self.queries.keys().copied().collect();
            self.rejected_token = None;
            self.token = AuthenticationToken::None;
            self.recording = self.owner == owner(&AuthenticationToken::None);
            self.changed = false;
        }

        fn apply(&mut self, cache: &mut QueryCache, op: CacheOp) {
            match op {
                CacheOp::SignIn(user) => {
                    let token = model_token(user);
                    cache.set_token(&token, true);
                    self.set_token(token, true);
                },
                CacheOp::SignOut => {
                    cache.set_token(&AuthenticationToken::None, true);
                    self.set_token(AuthenticationToken::None, true);
                },
                CacheOp::InitialFetchFailed => {
                    cache.set_token(&AuthenticationToken::None, false);
                    self.set_token(AuthenticationToken::None, false);
                },
                CacheOp::RefreshFailed => {
                    cache.set_token(&self.token, false);
                    self.set_token(self.token.clone(), false);
                },
                CacheOp::Record {
                    query,
                    value,
                    server_ts,
                } => {
                    record_value(cache, query, Value::Float64(value as f64), server_ts);
                    self.record(query, value, server_ts);
                },
                CacheOp::Remove(query) => {
                    cache.remove(&token(query));
                    self.remove(query);
                },
                CacheOp::RejectToken => {
                    cache.reject_token(&self.token);
                    if !matches!(self.token, AuthenticationToken::None) {
                        self.rejected_token = Some(self.token.clone());
                        self.recording = false;
                    }
                },
                CacheOp::AcceptToken => {
                    cache.accept_token(&self.token);
                    if self.rejected_token.take().is_some() {
                        self.set_token(self.token.clone(), false);
                    }
                },
                CacheOp::Save => self.save(cache),
                CacheOp::SaveFailed => {
                    if self.snapshot(cache).is_some() {
                        cache.save_failed();
                    }
                },
                CacheOp::Restart => {
                    self.save(cache);
                    self.restart(cache);
                },
                CacheOp::RestartWithoutSaving => self.restart(cache),
            }
            self.assert_matches(cache);
        }

        fn assert_matches(&self, cache: &QueryCache) {
            assert_eq!(cache.owner, self.owner);
            assert_eq!(cache.recording, self.recording);
            assert_eq!(cache.rejected_token, self.rejected_token);
            for query in 0..4 {
                let actual = cache
                    .queries
                    .get(&token(query))
                    .map(|cached| (cached.value.clone(), cached.server_ts));
                assert_eq!(actual, self.queries.get(&query).cloned());
                assert_eq!(
                    cache.restored.contains(&token(query)),
                    self.restored.contains(&query)
                );
                assert_eq!(
                    cache.is_restored_value_hidden(&token(query)),
                    self.rejected_token.is_some() && self.restored.contains(&query)
                );
            }
        }
    }

    fn snapshot_state(snapshot: &[u8]) -> (Option<String>, BTreeMap<i64, (Value, u64)>) {
        let snapshot: JsonValue = serde_json::from_slice(snapshot).unwrap();
        let owner = snapshot["owner"].as_str().map(str::to_owned);
        let queries = snapshot["queries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|query| {
                let Value::Object(args) = Value::try_from(query["args"].clone()).unwrap() else {
                    panic!("args aren't an object");
                };
                let Some(Value::Int64(i)) = args.get("i") else {
                    panic!("missing i");
                };
                (
                    *i,
                    (
                        Value::try_from(query["value"].clone()).unwrap(),
                        query["serverTs"].as_u64().unwrap(),
                    ),
                )
            })
            .collect();
        (owner, queries)
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 500, ..ProptestConfig::default() })]

        #[test]
        fn model_query_cache_snapshot_and_restart_plumbing(
            ops in proptest::collection::vec(cache_op(), 1..80),
        ) {
            let mut cache = new_cache();
            let mut model = CacheModel::new();
            for op in ops {
                model.apply(&mut cache, op);
            }
        }

        #[test]
        fn snapshot_trims_to_the_newest_values_across_limits(
            (count, keep, value_len) in trim_case(),
        ) {
            let value = Value::String("x".repeat(value_len));
            let first_kept = count - keep;

            // All generated entries have equal-sized one-digit arguments and timestamps, so a
            // snapshot containing the newest `keep` entries gives an independent byte limit.
            let mut expected_cache = new_cache();
            for i in first_kept..count {
                record_value(&mut expected_cache, i as i64, value.clone(), i as u64 + 1);
            }
            // The cache accounts for a comma before the first query.
            let max_bytes = expected_cache.snapshot().unwrap().len() + 1;

            let mut cache = new_cache();
            for i in 0..count {
                record_value(&mut cache, i as i64, value.clone(), i as u64 + 1);
            }
            cache.max_bytes = max_bytes;
            let saved = cache.snapshot().unwrap();
            prop_assert!(saved.len() <= max_bytes);

            let restored = QueryCache::new(DEPLOYMENT_URL, max_bytes, Some(&saved));
            for i in 0..count {
                let actual = restored
                    .restored_value(&token(i as i64))
                    .map(|(value, server_ts)| (value.clone(), server_ts));
                let expected = (i >= first_kept).then(|| (value.clone(), i as u64 + 1));
                prop_assert_eq!(actual, expected);
            }
        }
    }
}
