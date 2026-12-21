//! Native changes are hints only: never read or authorize an event path.
//! Each lane has one pending invalidation, even during a slow refresh.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use notify::{Config, Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::{Notify, watch};

#[derive(Clone, Default, PartialEq, Eq)]
pub(super) struct Sources {
    pub(super) trees: Vec<PathBuf>,
    pub(super) files: Vec<PathBuf>,
}

impl Sources {
    fn relevant(&self, path: &Path) -> bool {
        self.trees
            .iter()
            .any(|tree| path.starts_with(tree) || tree.starts_with(path))
            || self.files.iter().any(|file| file.starts_with(path))
    }

    // Watch the nearest existing parent as well as each tree. Editors rename
    // temporary files over manifests; an entire root can also disappear.
    fn plan(&mut self) -> BTreeMap<PathBuf, RecursiveMode> {
        let mut paths = BTreeMap::new();
        for target in self.trees.iter_mut().chain(&mut self.files) {
            if let Some(parent) = target.ancestors().skip(1).find(|p| p.is_dir()) {
                let base = parent.canonicalize().unwrap_or_else(|_| parent.to_owned());
                if let Ok(rest) = target.strip_prefix(parent) {
                    *target = base.join(rest);
                }
                paths.insert(base, RecursiveMode::NonRecursive);
            }
        }
        for tree in &self.trees {
            if tree.is_dir() {
                paths.insert(tree.clone(), RecursiveMode::Recursive);
            }
        }
        paths
    }
}

#[derive(Default)]
struct Signal {
    dirty: Notify,
    failed: AtomicBool,
}

struct Backend {
    watcher: RecommendedWatcher,
    sources: watch::Sender<Sources>,
    registered: BTreeMap<PathBuf, Registration>,
}

#[derive(PartialEq, Eq)]
struct Registration {
    mode: RecursiveMode,
    #[cfg(unix)]
    identity: (u64, u64),
}

impl Backend {
    fn new(signal: Arc<Signal>) -> notify::Result<Self> {
        let (sources, filter) = watch::channel(Sources::default());
        let callback = move |result: notify::Result<Event>| {
            let dirty = match result {
                Ok(event) => {
                    event.need_rescan()
                        || (!matches!(event.kind, EventKind::Access(_))
                            && (event.paths.is_empty()
                                || event.paths.iter().any(|p| filter.borrow().relevant(p))))
                }
                Err(_) => {
                    signal.failed.store(true, Ordering::Release);
                    true
                }
            };
            if dirty {
                signal.dirty.notify_one();
            }
        };
        let watcher =
            RecommendedWatcher::new(callback, Config::default().with_follow_symlinks(false))?;
        Ok(Self {
            watcher,
            sources,
            registered: BTreeMap::new(),
        })
    }

    fn update(&mut self, mut sources: Sources) -> notify::Result<bool> {
        let mut desired = BTreeMap::new();
        for (path, mode) in sources.plan() {
            #[cfg(unix)]
            let identity = {
                use std::os::unix::fs::MetadataExt;
                let metadata = path.metadata()?;
                (metadata.dev(), metadata.ino())
            };
            desired.insert(
                path,
                Registration {
                    mode,
                    #[cfg(unix)]
                    identity,
                },
            );
        }
        if desired.is_empty() {
            return Ok(false);
        }
        self.sources.send_replace(sources);
        if desired == self.registered {
            return Ok(true);
        }
        let mut paths = self.watcher.paths_mut();
        self.registered.retain(|path, old| {
            if desired.get(path) == Some(old) {
                return true;
            }
            let _ = paths.remove(path);
            false
        });
        let complete = desired.len();
        for (path, registration) in desired {
            if !self.registered.contains_key(&path) && paths.add(&path, registration.mode).is_ok() {
                self.registered.insert(path, registration);
            }
        }
        paths.commit()?;
        Ok(self.registered.len() == complete)
    }
}

#[derive(Default)]
pub(super) struct Changes {
    backend: Option<Backend>,
    signal: Arc<Signal>,
    degraded: bool,
}

impl Changes {
    // Update only changed registrations before scanning. A concurrent event
    // leaves one permit for another pass. Recursive registration may block.
    pub(super) async fn arm(&mut self, sources: Sources) {
        let signal = self.signal.clone();
        let previous = self.backend.take();
        let result = tokio::task::spawn_blocking(move || {
            let failed = signal.failed.swap(false, Ordering::AcqRel);
            let mut backend = match previous {
                Some(backend) if !failed => backend,
                stale => {
                    drop(stale);
                    Backend::new(signal)?
                }
            };
            let complete = backend.update(sources)?;
            Ok::<_, notify::Error>((backend, complete))
        })
        .await;
        let complete = match result {
            Ok(Ok((backend, complete))) => {
                self.backend = Some(backend);
                complete
            }
            _ => false,
        };
        if !complete && !self.degraded {
            tracing::warn!("native catalog watch incomplete; using periodic checks");
        }
        self.degraded = !complete;
    }

    pub(super) async fn wait(&mut self, interval: Duration) -> bool {
        let retry = interval.min(Duration::from_secs(5));
        let delay = if self.degraded { retry } else { interval };
        if tokio::time::timeout(delay, self.signal.dirty.notified())
            .await
            .is_err()
        {
            return self.degraded;
        }
        // A fixed window coalesces bursts without starving continuous writes.
        if self.signal.failed.load(Ordering::Acquire) {
            if !self.degraded {
                tracing::warn!("catalog watcher failed; retrying after backoff");
            }
            self.degraded = true;
            tokio::time::sleep(retry).await;
        } else {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let _ = futures_util::FutureExt::now_or_never(self.signal.dirty.notified());
        true
    }
}
