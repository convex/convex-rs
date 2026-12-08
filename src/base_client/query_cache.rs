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

/// Who `token` belongs to: its JWT's issuer and subject, which stay the same
/// when it's refreshed. The JWT isn't verified, since this only decides which
/// saved results to show. `None` if the user can't be identified.
fn owner(token: &AuthenticationToken) -> Option<String> {
    match token {
        AuthenticationToken::None => Some("anonymous".to_owned()),
        AuthenticationToken::User(jwt) => {
            let payload = jwt.split('.').nth(1)?;
            let payload = base64::decode_config(payload, base64::URL_SAFE_NO_PAD).ok()?;
            let claims: JsonValue = serde_json::from_slice(&payload).ok()?;
            let issuer = claims.get("iss")?.as_str()?;
            let subject = claims.get("sub")?.as_str()?;
            Some(format!("user:{issuer}|{subject}"))
        },
        AuthenticationToken::Admin(_, None) => Some("admin".to_owned()),
        AuthenticationToken::Admin(_, Some(acting_as)) => {
            Some(format!("admin:{}", acting_as.token_identifier.0))
        },
    }
}

#[cfg(test)]
mod tests {
    use maplit::btreemap;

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
}
