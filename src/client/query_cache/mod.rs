//! Saving the query cache to storage the app provides.
use std::{
    sync::Arc,
    time::Duration,
};

use convex_sync_types::backoff::Backoff;
use tokio::{
    sync::{
        mpsc,
        oneshot,
        Notify,
    },
    time::MissedTickBehavior,
};

use crate::{
    base_client::BaseConvexClient,
    client::worker::ClientRequest,
};

#[cfg(feature = "sqlite")]
mod sqlite;
#[cfg(feature = "sqlite")]
pub use sqlite::SqliteQueryCacheStorage;

/// How often the client saves the query cache, if it changed.
const SAVE_INTERVAL: Duration = Duration::from_millis(500);

/// The longest the client waits to retry after loads or saves keep failing.
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(30);

/// Where a [`ConvexClient`](crate::ConvexClient) keeps its query cache: one
/// snapshot of bytes, replaced each time the cache changes.
///
/// The snapshot holds the user's query results, along with function names and
/// arguments. To encrypt it with your own key, implement this trait to
/// encrypt in [`save`](Self::save) and decrypt in [`load`](Self::load).
/// Otherwise, keep the file somewhere the platform encrypts: on iOS, under
/// Data Protection with
/// `NSFileProtectionCompleteUntilFirstUserAuthentication`, since an app
/// launched in the background can't read a `NSFileProtectionComplete` file
/// while the phone is locked; on Android, in app-private storage, which is
/// encrypted on devices with file-based encryption (Android 10 and later).
///
/// The client calls these methods on a blocking thread.
pub trait QueryCacheStorage: Send + Sync + 'static {
    /// The last snapshot saved, if any.
    ///
    /// If this returns an error, the client works without a query cache and
    /// calls this again until it succeeds, waiting up to 30 seconds in
    /// between. Subscriptions then get the cached results of queries that are
    /// still loading. On iOS, a file can't be read before the phone is first
    /// unlocked, though an app can be launched in the background. If the app
    /// signs in meanwhile and this still fails, the client saves an empty
    /// snapshot for that user, since it can't tell whose results the saved one
    /// holds.
    fn load(&self) -> anyhow::Result<Option<Vec<u8>>>;

    /// Replace the saved snapshot with `snapshot`.
    ///
    /// The client calls this before [`load`](Self::load) has succeeded only if
    /// the app signed out or in as someone else, or signed in and `load` still
    /// failed. Replace the saved results even if they can't be read: they may
    /// be another user's, and a later run that can read them would show them
    /// to the user signed in now.
    fn save(&self, snapshot: &[u8]) -> anyhow::Result<()>;
}

/// Loads the snapshot from `storage`, and creates a [`BaseConvexClient`] with
/// a query cache and a task that saves it to `storage`. Also returns the
/// [`QueryCacheSaver`] that asks that task to save.
///
/// If `load` fails or panics, the client starts without a cache, and that task
/// calls it again until it succeeds.
pub(super) async fn client_with_cache(
    deployment_url: &str,
    max_bytes: usize,
    storage: Arc<dyn QueryCacheStorage>,
    request_sender: mpsc::UnboundedSender<ClientRequest>,
) -> (BaseConvexClient, QueryCacheSaver) {
    let loaded = load(storage.clone()).await;
    let unread = loaded.is_err();
    let mut base_client = match loaded {
        Ok(saved) => {
            BaseConvexClient::with_query_cache(deployment_url, saved.as_deref(), max_bytes)
        },
        Err(e) => {
            tracing::warn!(
                "Failed to load the query cache, so the client works without it for now: {e:?}"
            );
            BaseConvexClient::with_unread_query_cache(deployment_url, max_bytes)
        },
    };
    let save_now = Arc::new(Notify::new());
    let owner_changed = save_now.clone();
    base_client.on_query_cache_owner_change(Box::new(move || owner_changed.notify_one()));
    let (save_request_sender, save_requests) = mpsc::unbounded_channel();
    tokio::spawn(save_periodically(
        storage,
        request_sender,
        save_now,
        save_requests,
        unread,
    ));
    (base_client, QueryCacheSaver(save_request_sender))
}

/// Calls [`QueryCacheStorage::load`] on a blocking thread. A panic in it is
/// returned as an error.
async fn load(storage: Arc<dyn QueryCacheStorage>) -> anyhow::Result<Option<Vec<u8>>> {
    tokio::task::spawn_blocking(move || storage.load()).await?
}

/// Like [`load`], for [`QueryCacheStorage::save`].
async fn save(storage: Arc<dyn QueryCacheStorage>, snapshot: Vec<u8>) -> anyhow::Result<()> {
    tokio::task::spawn_blocking(move || storage.save(&snapshot)).await?
}

/// Asks the `save_periodically` task of a client's query cache to save.
#[derive(Clone)]
pub(super) struct QueryCacheSaver(mpsc::UnboundedSender<oneshot::Sender<()>>);

impl QueryCacheSaver {
    /// Returns once the cache as it is now has been saved, or one
    /// `QueryCacheStorage::save` of it has failed; `save_periodically`
    /// retries a failed save. Also returns if the client has stopped.
    pub(super) async fn save(&self) {
        let (tx, rx) = oneshot::channel();
        if self.0.send(tx).is_ok() {
            let _ = rx.await;
        }
    }
}

/// Saves the client's query cache to `storage` whenever it changed, until the
/// client stops: every [`SAVE_INTERVAL`], and right away when `save_now` is
/// notified or a [`QueryCacheSaver::save`] arrives on `save_requests`.
///
/// `unread` is whether [`load`] failed when the client was created. This then
/// calls it again before each save, and has the client restore the snapshot,
/// until it succeeds or a snapshot the client returned meanwhile has been
/// saved over the unread one.
async fn save_periodically(
    storage: Arc<dyn QueryCacheStorage>,
    request_sender: mpsc::UnboundedSender<ClientRequest>,
    save_now: Arc<Notify>,
    mut save_requests: mpsc::UnboundedReceiver<oneshot::Sender<()>>,
    mut unread: bool,
) {
    let mut interval = tokio::time::interval(SAVE_INTERVAL);
    // After a slow save, wait a full interval rather than save again at once
    // to catch up on the ticks it missed.
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut backoff = Backoff::new(SAVE_INTERVAL, MAX_RETRY_BACKOFF);
    // The `QueryCacheSaver::save` calls that the next save attempt answers.
    let mut waiting: Vec<oneshot::Sender<()>> = Vec::new();
    // Set after the wait that follows a failed load or save, so the retry
    // isn't held up by `interval`'s next tick as well.
    let mut retry = false;
    loop {
        if !std::mem::take(&mut retry) {
            tokio::select! {
                _ = interval.tick() => {},
                _ = save_now.notified() => {},
                Some(saved) = save_requests.recv() => waiting.push(saved),
            }
        }
        // Every request received before the snapshot is taken was sent
        // before it too, so the snapshot has the changes it asks to save.
        while let Ok(saved) = save_requests.try_recv() {
            waiting.push(saved);
        }
        let mut failed = false;
        // While the saved snapshot hasn't been read, the client returns a
        // snapshot only to save over it. Loading first means a snapshot that
        // can be read now is restored rather than replaced, so a user who
        // signed in keeps their own cached results.
        if unread {
            match load(storage.clone()).await {
                Ok(saved) => {
                    unread = false;
                    if request_sender
                        .send(ClientRequest::RestoreQueryCache(saved))
                        .is_err()
                    {
                        return;
                    }
                },
                Err(e) => {
                    tracing::debug!("Failed to load the query cache again: {e:?}");
                    failed = true;
                },
            }
        }
        let (tx, rx) = oneshot::channel();
        if request_sender
            .send(ClientRequest::TakeQueryCacheSnapshot(tx))
            .is_err()
        {
            return;
        }
        let Ok(snapshot) = rx.await else {
            return;
        };
        // A snapshot taken while `unread` is still set replaces the unread
        // one, so a copy is kept to restore once it's saved.
        let replacement = match &snapshot {
            Some(snapshot) if unread => Some(snapshot.clone()),
            _ => None,
        };
        let saved = match snapshot {
            Some(snapshot) => save(storage.clone(), snapshot).await,
            // The cache is unchanged since the last save that succeeded.
            None => Ok(()),
        };
        // Answered after a failed save too, so a caller of
        // `QueryCacheSaver::save` isn't held up while storage keeps failing.
        for saved in waiting.drain(..) {
            let _ = saved.send(());
        }
        match saved {
            Err(e) => {
                tracing::warn!("Failed to save the query cache: {e:?}");
                // `take_query_cache_snapshot` returns a snapshot only when
                // the cache changed, so tell the client this one is unsaved,
                // and the next attempt takes one again.
                if request_sender
                    .send(ClientRequest::QueryCacheSaveFailed)
                    .is_err()
                {
                    return;
                }
                failed = true;
            },
            Ok(()) => {
                if let Some(snapshot) = replacement {
                    // Storage holds `snapshot` now, so it's restored as if
                    // `load` had returned it. This does nothing if the
                    // client replaced its cache when the user changed.
                    unread = false;
                    failed = false;
                    if request_sender
                        .send(ClientRequest::RestoreQueryCache(Some(snapshot)))
                        .is_err()
                    {
                        return;
                    }
                }
            },
        }
        if !failed {
            backoff.reset();
            continue;
        }
        let delay = backoff.fail(&mut rand::rng());
        // A change of user or a `QueryCacheSaver::save` ends the wait, which
        // can be as long as `MAX_RETRY_BACKOFF`, since storage may have
        // recovered and a signed-out user's results shouldn't stay in it that
        // long.
        tokio::select! {
            _ = tokio::time::sleep(delay) => {},
            _ = save_now.notified() => {},
            Some(saved) = save_requests.recv() => waiting.push(saved),
        }
        retry = true;
    }
}
