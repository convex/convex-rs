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

/// The longest the client waits to retry after saves keep failing.
const MAX_SAVE_BACKOFF: Duration = Duration::from_secs(30);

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
    /// The last snapshot saved, if any. If this returns an error, the client
    /// starts with an empty cache and saves over the snapshot.
    fn load(&self) -> anyhow::Result<Option<Vec<u8>>>;

    /// Replace the saved snapshot with `snapshot`.
    fn save(&self, snapshot: &[u8]) -> anyhow::Result<()>;
}

/// Loads the snapshot from `storage`, and creates a [`BaseConvexClient`] with
/// a query cache and a task that saves it to `storage`. Also returns the
/// [`QueryCacheSaver`] that asks that task to save.
///
/// If `load` fails or panics, the cache starts empty and is saved over the
/// snapshot. A later run might be able to read that snapshot, and would show
/// its results even if their user signed out during this run.
pub(super) async fn client_with_cache(
    deployment_url: &str,
    max_bytes: usize,
    storage: Arc<dyn QueryCacheStorage>,
    request_sender: mpsc::UnboundedSender<ClientRequest>,
) -> (BaseConvexClient, QueryCacheSaver) {
    let loading = storage.clone();
    let loaded = match tokio::task::spawn_blocking(move || loading.load()).await {
        Ok(loaded) => loaded,
        Err(e) => Err(e.into()),
    };
    let saved = loaded.unwrap_or_else(|e| {
        tracing::warn!("Failed to load the query cache, so it starts empty: {e:?}");
        // `QueryCache::new` can't parse an empty snapshot, so it marks the
        // cache as changed and `save_periodically` saves over the old one.
        Some(vec![])
    });
    let mut base_client =
        BaseConvexClient::with_query_cache(deployment_url, saved.as_deref(), max_bytes);
    let save_now = Arc::new(Notify::new());
    let owner_changed = save_now.clone();
    base_client.on_query_cache_owner_change(Box::new(move || owner_changed.notify_one()));
    let (save_request_sender, save_requests) = mpsc::unbounded_channel();
    tokio::spawn(save_periodically(
        storage,
        request_sender,
        save_now,
        save_requests,
    ));
    (base_client, QueryCacheSaver(save_request_sender))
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
async fn save_periodically(
    storage: Arc<dyn QueryCacheStorage>,
    request_sender: mpsc::UnboundedSender<ClientRequest>,
    save_now: Arc<Notify>,
    mut save_requests: mpsc::UnboundedReceiver<oneshot::Sender<()>>,
) {
    let mut interval = tokio::time::interval(SAVE_INTERVAL);
    // After a slow save, wait a full interval rather than save again at once
    // to catch up on the ticks it missed.
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut backoff = Backoff::new(SAVE_INTERVAL, MAX_SAVE_BACKOFF);
    // The `QueryCacheSaver::save` calls that the next save attempt answers.
    let mut waiting: Vec<oneshot::Sender<()>> = Vec::new();
    // Set after the wait that follows a failed save, so the retry isn't held
    // up by `interval`'s next tick as well.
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
        let Some(snapshot) = snapshot else {
            // The cache is unchanged since the last save that succeeded.
            for saved in waiting.drain(..) {
                let _ = saved.send(());
            }
            continue;
        };
        let storage = storage.clone();
        let saved = match tokio::task::spawn_blocking(move || storage.save(&snapshot)).await {
            Ok(saved) => saved,
            Err(e) => Err(e.into()),
        };
        // Answered after a failed save too, so a caller of
        // `QueryCacheSaver::save` isn't held up while storage keeps failing.
        for saved in waiting.drain(..) {
            let _ = saved.send(());
        }
        match saved {
            Ok(()) => backoff.reset(),
            Err(e) => {
                tracing::warn!("Failed to save the query cache: {e:?}");
                // `take_query_cache_snapshot` returns a snapshot only when
                // the cache changed, so tell the client this one is unsaved,
                // and the next tick takes one again.
                if request_sender
                    .send(ClientRequest::QueryCacheSaveFailed)
                    .is_err()
                {
                    return;
                }
                let delay = backoff.fail(&mut rand::rng());
                // A change of user or a `QueryCacheSaver::save` ends the
                // wait, which can be as long as `MAX_SAVE_BACKOFF`, since
                // storage may have recovered and a signed-out user's results
                // shouldn't stay in it that long.
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {},
                    _ = save_now.notified() => {},
                    Some(saved) = save_requests.recv() => waiting.push(saved),
                }
                retry = true;
            },
        }
    }
}
