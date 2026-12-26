use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex, OnceLock, Weak,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;

use agentkit_acp::{self as v1, v2::wire as v2};
use futures_util::future::{Either, select};
use notify::event::{AccessKind, AccessMode};
use notify::{Config, Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::Notify;

const HEALTHY_RECONCILE_INTERVAL: Duration = Duration::from_secs(10);
const DEGRADED_RECONCILE_INTERVAL: Duration = Duration::from_secs(1);
const APPEND_COALESCE: Duration = Duration::from_millis(15);
const APPEND_MAX_DELAY: Duration = Duration::from_millis(50);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Metadata {
    title: Option<String>,
    updated_at: String,
}

impl From<crate::session::LiveSessionInfo> for Metadata {
    fn from(info: crate::session::LiveSessionInfo) -> Self {
        let updated_at = info.updated_at_rfc3339();
        Self {
            title: info.title,
            updated_at,
        }
    }
}

impl Metadata {
    pub(super) fn v1(&self) -> v1::SessionUpdate {
        v1::SessionUpdate::SessionInfoUpdate(
            v1::SessionInfoUpdate::new()
                .title(self.title.clone())
                .updated_at(self.updated_at.clone()),
        )
    }

    pub(super) fn v2(&self) -> v2::SessionUpdate {
        v2::SessionUpdate::SessionInfoUpdate(
            v2::SessionInfoUpdate::new()
                .title(self.title.clone())
                .updated_at(self.updated_at.clone()),
        )
    }
}

struct Subscriber {
    path: PathBuf,
    notify: Arc<Notify>,
}

#[derive(Default)]
struct WatcherState {
    subscribers: HashMap<u64, Subscriber>,
    degraded: bool,
    failed: bool,
    rebuild: bool,
}

struct RegisteredWatcher {
    _watcher: RecommendedWatcher,
    #[cfg(unix)]
    identity: (u64, u64),
}

/// Process-scoped watcher shared by all active sessions under one session
/// storage directory. Lock order: `WATCHERS` is independent (never nests
/// `backend` or `state`); `backend` (only in `spawn_blocking`) may lock the
/// leaf `state` briefly; `state` never acquires another lock or invokes
/// `Notify::notify_one` while held.
struct DirectoryWatcher {
    dir: PathBuf,
    state: Arc<Mutex<WatcherState>>,
    backend: Mutex<Option<RegisteredWatcher>>,
}

static WATCHERS: OnceLock<Mutex<HashMap<PathBuf, Weak<DirectoryWatcher>>>> = OnceLock::new();
static NEXT_SUBSCRIBER_ID: AtomicU64 = AtomicU64::new(1);

fn watchers_registry() -> &'static Mutex<HashMap<PathBuf, Weak<DirectoryWatcher>>> {
    WATCHERS.get_or_init(|| Mutex::new(HashMap::new()))
}

#[cfg(unix)]
fn dir_identity(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let metadata = path.metadata().ok()?;
    Some((metadata.dev(), metadata.ino()))
}

impl Drop for DirectoryWatcher {
    fn drop(&mut self) {
        let removed = watchers_registry().lock().ok().and_then(|mut map| {
            let expired = map
                .get(&self.dir)
                .is_some_and(|weak| weak.strong_count() == 0);
            expired.then(|| map.remove(&self.dir)).flatten()
        });
        drop(removed);
    }
}

impl DirectoryWatcher {
    fn get_or_create(dir: PathBuf) -> Arc<Self> {
        let Ok(mut registry) = watchers_registry().lock() else {
            return Arc::new(Self {
                dir,
                state: Arc::new(Mutex::new(WatcherState {
                    degraded: true,
                    ..Default::default()
                })),
                backend: Mutex::new(None),
            });
        };
        if let Some(existing) = registry.get(&dir).and_then(Weak::upgrade) {
            return existing;
        }
        let watcher = Arc::new(Self {
            dir: dir.clone(),
            state: Arc::new(Mutex::new(WatcherState::default())),
            backend: Mutex::new(None),
        });
        let previous = registry.insert(dir, Arc::downgrade(&watcher));
        drop(registry);
        drop(previous);
        watcher
    }

    fn build_registered(dir: &Path, state: Arc<Mutex<WatcherState>>) -> Option<RegisteredWatcher> {
        #[cfg(unix)]
        let identity = dir_identity(dir)?;
        let callback = move |result: notify::Result<Event>| {
            let targets = {
                let Ok(mut guard) = state.lock() else {
                    return;
                };
                match result {
                    Ok(event) if event.need_rescan() => {
                        guard.rebuild = true;
                        guard
                            .subscribers
                            .values()
                            .map(|sub| Arc::clone(&sub.notify))
                            .collect::<Vec<_>>()
                    }
                    Ok(event) => {
                        match event.kind {
                            EventKind::Access(AccessKind::Close(AccessMode::Write)) => {}
                            EventKind::Access(_) => return,
                            _ => {}
                        }
                        let matched: Vec<Arc<Notify>> = if event.paths.is_empty() {
                            guard
                                .subscribers
                                .values()
                                .map(|sub| Arc::clone(&sub.notify))
                                .collect()
                        } else {
                            guard
                                .subscribers
                                .values()
                                .filter(|sub| {
                                    event.paths.iter().any(|path| {
                                        sub.path.starts_with(path) || path.starts_with(&sub.path)
                                    })
                                })
                                .map(|sub| Arc::clone(&sub.notify))
                                .collect()
                        };
                        if !matched.is_empty()
                            && cfg!(any(target_os = "linux", target_os = "android"))
                            && matches!(
                                event.kind,
                                EventKind::Modify(notify::event::ModifyKind::Name(_))
                                    | EventKind::Remove(_)
                            )
                        {
                            guard.rebuild = true;
                        }
                        matched
                    }
                    Err(_) => {
                        guard.failed = true;
                        guard.degraded = true;
                        guard
                            .subscribers
                            .values()
                            .map(|sub| Arc::clone(&sub.notify))
                            .collect()
                    }
                }
            };
            for notify in targets {
                notify.notify_one();
            }
        };
        let mut watcher =
            RecommendedWatcher::new(callback, Config::default().with_follow_symlinks(false))
                .ok()?;
        watcher.watch(dir, RecursiveMode::NonRecursive).ok()?;
        Some(RegisteredWatcher {
            _watcher: watcher,
            #[cfg(unix)]
            identity,
        })
    }

    async fn ensure_armed(self: &Arc<Self>, revalidate_identity: bool) {
        let watcher = Arc::clone(self);
        let _ = tokio::task::spawn_blocking(move || {
            let Ok(mut backend) = watcher.backend.lock() else {
                return;
            };
            let (failed, rebuild) = match watcher.state.lock() {
                Ok(mut guard) => {
                    let failed = std::mem::replace(&mut guard.failed, false);
                    let rebuild = std::mem::replace(&mut guard.rebuild, false);
                    (failed, rebuild)
                }
                Err(_) => return,
            };
            #[cfg(unix)]
            let identity_changed = revalidate_identity
                && backend
                    .as_ref()
                    .is_some_and(|reg| dir_identity(&watcher.dir) != Some(reg.identity));
            #[cfg(not(unix))]
            let identity_changed = revalidate_identity && cfg!(windows);
            if backend.is_some() && !failed && !rebuild && !identity_changed {
                return;
            }
            let stale = backend.take();
            drop(stale);
            let created = Self::build_registered(&watcher.dir, Arc::clone(&watcher.state));
            let healthy = created.is_some();
            *backend = created;
            if let Ok(mut guard) = watcher.state.lock() {
                guard.degraded = !healthy;
            }
        })
        .await;
    }

    fn is_degraded(&self) -> bool {
        self.state.lock().map_or(true, |guard| guard.degraded)
    }

    fn needs_rearm(&self) -> bool {
        self.state.lock().map_or(true, |guard| {
            guard.degraded || guard.failed || guard.rebuild
        })
    }
}

struct WatchHandle {
    watcher: Arc<DirectoryWatcher>,
    id: u64,
    notify: Arc<Notify>,
}

impl WatchHandle {
    async fn subscribe(watch_path: PathBuf) -> Option<Self> {
        let (dir, target) = tokio::task::spawn_blocking(move || {
            let parent = watch_path.parent()?.to_path_buf();
            let file_name = watch_path.file_name()?.to_os_string();
            let canonical_dir = std::fs::canonicalize(&parent).unwrap_or(parent);
            let target = canonical_dir.join(file_name);
            Some((canonical_dir, target))
        })
        .await
        .ok()??;
        let watcher = DirectoryWatcher::get_or_create(dir);
        let id = NEXT_SUBSCRIBER_ID.fetch_add(1, Ordering::Relaxed);
        let notify = Arc::new(Notify::new());
        if let Ok(mut guard) = watcher.state.lock() {
            guard.subscribers.insert(
                id,
                Subscriber {
                    path: target,
                    notify: Arc::clone(&notify),
                },
            );
        }
        let handle = Self {
            watcher: Arc::clone(&watcher),
            id,
            notify,
        };
        handle.watcher.ensure_armed(false).await;
        Some(handle)
    }

    async fn wait_external(&self) {
        let delay = if self.watcher.is_degraded() {
            DEGRADED_RECONCILE_INTERVAL
        } else {
            HEALTHY_RECONCILE_INTERVAL
        };
        if tokio::time::timeout(delay, self.notify.notified())
            .await
            .is_err()
        {
            // Periodic reconciliation both re-reads the sidecar and revalidates
            // the directory registration in case a filesystem dropped events.
            self.watcher.ensure_armed(true).await;
            return;
        }
        if self.watcher.needs_rearm() {
            self.watcher.ensure_armed(true).await;
        }
        let coalesce = if self.watcher.is_degraded() {
            DEGRADED_RECONCILE_INTERVAL
        } else {
            Duration::from_millis(100)
        };
        tokio::time::sleep(coalesce).await;
        let _ = futures_util::FutureExt::now_or_never(self.notify.notified());
    }
}

impl Drop for WatchHandle {
    fn drop(&mut self) {
        let removed = self
            .watcher
            .state
            .lock()
            .ok()
            .and_then(|mut guard| guard.subscribers.remove(&self.id));
        drop(removed);
    }
}

/// The writer maintains the transcript summary incrementally. In-process
/// mutations wake this loop immediately via a watch channel, while external
/// display-name sidecar edits share one native watcher per storage directory
/// (falling back to 1-second checks when the watcher is degraded and
/// revalidating registrations on periodic passes).
/// The actor owns this future: activation starts it, and close/abort drops it.
pub(super) async fn poll<E>(
    observer: Option<crate::session::SessionObserver>,
    mut publish: impl FnMut(&Metadata) -> Result<(), E>,
) {
    let Some(observer) = observer else {
        std::future::pending::<()>().await;
        return;
    };
    let mut in_process = observer.subscribe_metadata_changes();
    let watch = match observer.metadata_watch_path() {
        Some(path) => WatchHandle::subscribe(path).await,
        None => None,
    };
    let mut previous = None;
    loop {
        let seen_urgent = in_process.borrow_and_update().urgent;
        let observer_clone = observer.clone();
        let result = tokio::task::spawn_blocking(move || observer_clone.metadata()).await;
        if let Ok(Ok(info)) = result {
            let current = Metadata::from(info);
            if previous.as_ref() != Some(&current) {
                if publish(&current).is_err() {
                    return;
                }
                previous = Some(current);
            }
        }
        // A transient incomplete append/read must not clear known metadata.
        let in_process_wake = match &watch {
            None => {
                if in_process.changed().await.is_err() {
                    return;
                }
                true
            }
            Some(handle) => {
                let in_proc = std::pin::pin!(in_process.changed());
                let ext = std::pin::pin!(handle.wait_external());
                match select(in_proc, ext).await {
                    Either::Left((Err(_), _)) => return,
                    Either::Left((Ok(()), _)) => true,
                    Either::Right(((), _)) => false,
                }
            }
        };
        if !in_process_wake {
            continue;
        }
        let version = *in_process.borrow_and_update();
        if version.urgent != seen_urgent {
            continue;
        }
        // Coalesce rapid transcript-append timestamp updates (such as user +
        // assistant writes within one turn) while keeping title/replacement
        // updates and bounded periodic refreshes immediate.
        let deadline = tokio::time::Instant::now() + APPEND_MAX_DELAY;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let wait = APPEND_COALESCE.min(remaining);
            match tokio::time::timeout(wait, in_process.changed()).await {
                Err(_) => break,
                Ok(Err(_)) => return,
                Ok(Ok(())) => {
                    let next = *in_process.borrow_and_update();
                    if next.urgent != seen_urgent {
                        break;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::*;
    use agentkit_core::{Item, ItemKind, Timestamp};
    use agentkit_loop::TranscriptObserver;

    /// Manual scaling benchmark: no timing assertions or production instrumentation.
    #[test]
    #[ignore = "manual metadata refresh scaling benchmark; run with --ignored --nocapture"]
    fn metadata_refresh_after_append_benchmark() {
        for count in [1_000, 10_000] {
            let root = tempfile::tempdir().unwrap();
            let mut items = vec![Item::text(ItemKind::User, "Benchmark title")];
            items.extend((0..count).map(|_| Item::text(ItemKind::Assistant, "x".repeat(1024))));
            let opened =
                crate::session::open(root.path(), "metadata-benchmark", false, false, items)
                    .unwrap();
            let id = agentkit_core::SessionId::new("metadata-benchmark");
            let mut elapsed = Duration::ZERO;
            for _ in 0..100 {
                let item = Item::text(ItemKind::Assistant, "next activity")
                    .with_created_at(Timestamp::now());
                opened
                    .observer
                    .on_transcript_event(agentkit_loop::TranscriptEvent {
                        session_id: &id,
                        item: &item.into(),
                    });
                let started = std::time::Instant::now();
                let metadata = opened.observer.metadata().unwrap();
                elapsed += started.elapsed();
                assert_eq!(metadata.title.as_deref(), Some("Benchmark title"));
            }
            eprintln!(
                "metadata refresh after append: initial_items={count}, samples=100, total={elapsed:?}"
            );
        }
    }

    #[test]
    fn both_protocols_send_explicit_title_clears_and_catalog_timestamps() {
        let metadata = Metadata {
            title: None,
            updated_at: "2026-07-12T09:30:00Z".into(),
        };
        for value in [
            serde_json::to_value(metadata.v1()).unwrap(),
            serde_json::to_value(metadata.v2()).unwrap(),
        ] {
            assert_eq!(value["sessionUpdate"], "session_info_update");
            assert!(value.get("title").unwrap().is_null());
            assert_eq!(value["updatedAt"], metadata.updated_at);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn session_info_tracks_activity_external_rename_and_stops_with_owner() {
        let root = tempfile::tempdir().unwrap();
        let opened = crate::session::open(
            root.path(),
            "metadata-live",
            false,
            false,
            vec![Item::text(ItemKind::System, "System")],
        )
        .unwrap();
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(poll(Some(opened.observer.clone()), move |info| {
            send.send(info.clone())
        }));
        let initial = receive.recv().await.unwrap();
        let catalog = crate::session::catalog(root.path()).unwrap().pop().unwrap();
        assert_eq!(
            initial,
            Metadata {
                title: catalog.title.clone(),
                updated_at: catalog.updated_at_rfc3339()
            }
        );
        assert_eq!(initial.title, None);

        let item = Item::text(ItemKind::User, "First user prompt")
            .with_created_at(Timestamp(catalog.updated_at + 10_000));
        opened
            .observer
            .on_transcript_replaced(&"metadata-live".into(), &[item.into()]);
        let changed = receive.recv().await.unwrap();
        assert_eq!(changed.title.as_deref(), Some("First user prompt"));
        assert_ne!(changed.updated_at, initial.updated_at);
        assert_eq!(changed, Metadata::from(opened.observer.metadata().unwrap()));

        opened.observer.save_generated_title("Generated").unwrap();
        let generated = receive.recv().await.unwrap();
        assert_eq!(generated.updated_at, changed.updated_at);
        for update in [
            serde_json::to_value(generated.v1()).unwrap(),
            serde_json::to_value(generated.v2()).unwrap(),
        ] {
            assert_eq!(update["sessionUpdate"], "session_info_update");
            assert_eq!(update["title"], "Generated");
        }

        crate::session::set_display_name(root.path(), "metadata-live", Some("Renamed")).unwrap();
        let renamed = receive.recv().await.unwrap();
        assert_eq!(renamed.title.as_deref(), Some("Renamed"));
        assert_eq!(renamed.updated_at, changed.updated_at);
        crate::session::set_display_name(root.path(), "metadata-live", None).unwrap();
        assert_eq!(receive.recv().await.unwrap(), generated);

        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(receive.recv().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn session_info_stops_after_failed_delivery() {
        let root = tempfile::tempdir().unwrap();
        let opened = crate::session::open(
            root.path(),
            "metadata-closed",
            false,
            false,
            vec![Item::text(ItemKind::User, "Title")],
        )
        .unwrap();
        poll(Some(opened.observer), |_| Err(())).await;
    }

    #[tokio::test(start_paused = true)]
    async fn session_info_wakes_immediately_on_in_process_updates_without_waiting_one_second() {
        let root = tempfile::tempdir().unwrap();
        let opened = crate::session::open(
            root.path(),
            "metadata-push",
            false,
            false,
            vec![Item::text(ItemKind::System, "System")],
        )
        .unwrap();
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(poll(Some(opened.observer.clone()), move |info| {
            send.send(info.clone())
        }));
        let initial = receive.recv().await.unwrap();
        assert_eq!(initial.title, None);

        let started = tokio::time::Instant::now();
        opened
            .observer
            .save_generated_title("Instant title")
            .unwrap();
        let updated = tokio::time::timeout(Duration::from_millis(50), receive.recv())
            .await
            .expect("in-process title change should wake immediately without 1s polling")
            .unwrap();
        assert_eq!(updated.title.as_deref(), Some("Instant title"));
        assert!(started.elapsed() < Duration::from_millis(50));

        // Ordinary transcript appends still publish fresh timestamps within
        // the bounded debounce window, and an urgent title change wakes
        // immediately even while an append debounce window is active.
        let id = agentkit_core::SessionId::new("metadata-push");
        let later = Timestamp(Timestamp::now().0 + 10_000);
        let item = Item::text(ItemKind::Assistant, "follow-up").with_created_at(later);
        let append_started = tokio::time::Instant::now();
        opened
            .observer
            .on_transcript_event(agentkit_loop::TranscriptEvent {
                session_id: &id,
                item: &item.into(),
            });
        let appended = tokio::time::timeout(Duration::from_millis(50), receive.recv())
            .await
            .expect("transcript append should publish within bounded coalesce window")
            .unwrap();
        assert_ne!(appended.updated_at, updated.updated_at);
        assert!(append_started.elapsed() <= APPEND_MAX_DELAY);

        let even_later = Timestamp(later.0 + 10_000);
        let item2 = Item::text(ItemKind::Assistant, "second").with_created_at(even_later);
        opened
            .observer
            .on_transcript_event(agentkit_loop::TranscriptEvent {
                session_id: &id,
                item: &item2.into(),
            });
        let urgent_started = tokio::time::Instant::now();
        opened
            .observer
            .save_generated_title("Urgent override")
            .unwrap();
        let urgent = tokio::time::timeout(Duration::from_millis(50), receive.recv())
            .await
            .expect("urgent title change should interrupt append debounce immediately")
            .unwrap();
        assert_eq!(urgent.title.as_deref(), Some("Urgent override"));
        assert!(urgent_started.elapsed() < APPEND_COALESCE);

        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn sessions_in_same_directory_share_one_watcher_and_release_on_drop() {
        let root = tempfile::tempdir().unwrap();
        let first = crate::session::open(
            root.path(),
            "shared-watch-1",
            false,
            false,
            vec![Item::text(ItemKind::System, "System")],
        )
        .unwrap();
        let second = crate::session::open(
            root.path(),
            "shared-watch-2",
            false,
            false,
            vec![Item::text(ItemKind::System, "System")],
        )
        .unwrap();
        let path1 = first.observer.metadata_watch_path().unwrap();
        let path2 = second.observer.metadata_watch_path().unwrap();
        let dir = std::fs::canonicalize(path1.parent().unwrap()).unwrap();
        let h1 = WatchHandle::subscribe(path1).await.unwrap();
        let h2 = WatchHandle::subscribe(path2).await.unwrap();
        assert!(Arc::ptr_eq(&h1.watcher, &h2.watcher));
        assert_eq!(h1.watcher.state.lock().unwrap().subscribers.len(), 2);

        drop(h1);
        assert_eq!(h2.watcher.state.lock().unwrap().subscribers.len(), 1);
        assert!(
            watchers_registry()
                .lock()
                .unwrap()
                .get(&dir)
                .and_then(Weak::upgrade)
                .is_some()
        );
        drop(h2);
        assert!(!watchers_registry().lock().unwrap().contains_key(&dir));
    }

    #[tokio::test]
    async fn canceling_watch_subscribe_during_registration_removes_subscriber() {
        let root = tempfile::tempdir().unwrap();
        let first = crate::session::open(
            root.path(),
            "cancel-watch-1",
            false,
            false,
            vec![Item::text(ItemKind::System, "System")],
        )
        .unwrap();
        let second = crate::session::open(
            root.path(),
            "cancel-watch-2",
            false,
            false,
            vec![Item::text(ItemKind::System, "System")],
        )
        .unwrap();
        let live = WatchHandle::subscribe(first.observer.metadata_watch_path().unwrap())
            .await
            .unwrap();
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let watcher_for_blocker = Arc::clone(&live.watcher);
        let blocker = std::thread::spawn(move || {
            let _guard = watcher_for_blocker.backend.lock().unwrap();
            let _ = locked_tx.send(());
            let _ = release_rx.recv();
        });
        locked_rx.recv().unwrap();
        let second_path = second.observer.metadata_watch_path().unwrap();
        let pending = tokio::spawn(WatchHandle::subscribe(second_path));
        tokio::time::timeout(Duration::from_secs(5), async {
            while live.watcher.state.lock().unwrap().subscribers.len() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        pending.abort();
        let _ = pending.await;
        assert_eq!(live.watcher.state.lock().unwrap().subscribers.len(), 1);
        let _ = release_tx.send(());
        blocker.join().unwrap();
        drop(live);
    }
}
