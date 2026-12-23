//! Native changes are hints only: never read or authorize an event path.
//! Each lane has one pending invalidation, even during a slow refresh.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use notify::event::{AccessKind, AccessMode};
use notify::{Config, Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::{Notify, watch};
mod plan;

#[derive(Clone, Default, PartialEq, Eq)]
pub(crate) struct Sources {
    pub(crate) trees: Vec<PathBuf>,
    pub(crate) files: Vec<PathBuf>,
}

impl Sources {
    fn relevant(&self, path: &Path) -> bool {
        self.trees
            .iter()
            .any(|tree| path.starts_with(tree) || tree.starts_with(path))
            || self.files.iter().any(|file| file.starts_with(path))
    }

    fn invalidates(&self, event: &Event) -> bool {
        match event.kind {
            EventKind::Access(AccessKind::Close(AccessMode::Write)) => {}
            EventKind::Access(_) => return false,
            _ => {}
        }
        event.paths.is_empty() || event.paths.iter().any(|p| self.relevant(p))
    }
}

#[derive(Default)]
struct Signal {
    dirty: Notify,
    failed: AtomicBool,
    rebuild: AtomicBool,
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
                Ok(event) if event.need_rescan() => {
                    signal.rebuild.store(true, Ordering::Release);
                    true
                }
                Ok(event) => {
                    let relevant = filter.borrow().invalidates(&event);
                    // inotify can retire a watch on MOVED_FROM even when the
                    // same directory returns before the debounce window ends.
                    if relevant
                        && cfg!(any(target_os = "linux", target_os = "android"))
                        && matches!(
                            event.kind,
                            EventKind::Modify(notify::event::ModifyKind::Name(_))
                                | EventKind::Remove(_)
                        )
                    {
                        signal.rebuild.store(true, Ordering::Release);
                    }
                    relevant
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

    fn update(&mut self, sources: &Sources) -> notify::Result<bool> {
        let mut plan = plan::plan(sources)?;
        // The nearest parent or tree identity can change before registration.
        // Bound retries under continuous churn, then use degraded reconciliation.
        for _ in 0..3 {
            let desired = registrations(&plan)?;
            self.sources.send_replace(plan.filter.clone());
            if desired.is_empty() {
                return Ok(false);
            }
            if desired == self.registered {
                return Ok(plan.complete);
            }
            let mut paths = self.watcher.paths_mut();
            self.registered.retain(|path, old| {
                if desired.get(path) == Some(old) {
                    return true;
                }
                let _ = paths.remove(path);
                false
            });
            let mut failure = None;
            for (path, registration) in &desired {
                if !self.registered.contains_key(path)
                    && let Err(error) = paths.add(path, registration.mode)
                {
                    failure = Some(error);
                    break;
                }
            }
            paths.commit()?;
            // Drop this backend on failure so partial native registrations
            // cannot accumulate between attempts.
            if let Some(error) = failure {
                return Err(error);
            }
            self.registered = desired;
            plan = plan::plan(sources)?;
        }
        Ok(false)
    }
}

fn registrations(plan: &plan::Plan) -> std::io::Result<BTreeMap<PathBuf, Registration>> {
    let mut desired = BTreeMap::new();
    for (path, mode) in &plan.paths {
        #[cfg(unix)]
        let identity = {
            use std::os::unix::fs::MetadataExt;
            let metadata = path.metadata()?;
            (metadata.dev(), metadata.ino())
        };
        desired.insert(
            path.clone(),
            Registration {
                mode: *mode,
                #[cfg(unix)]
                identity,
            },
        );
    }
    Ok(desired)
}

#[derive(Default)]
pub(crate) struct Changes {
    backend: Option<Backend>,
    signal: Arc<Signal>,
    degraded: bool,
}

impl Changes {
    pub(crate) fn needs_rearm(&self) -> bool {
        self.backend.is_none()
            || self.degraded
            || self.signal.failed.load(Ordering::Acquire)
            || self.signal.rebuild.load(Ordering::Acquire)
    }

    // Update only changed registrations before scanning. A concurrent event
    // leaves one permit for another pass. Recursive registration may block.
    pub(crate) async fn arm(&mut self, sources: Sources) {
        let signal = self.signal.clone();
        let previous = self.backend.take();
        let result = tokio::task::spawn_blocking(move || {
            let failed = signal.failed.swap(false, Ordering::AcqRel);
            // Windows directory handles follow renamed trees. Reopen them on
            // invalidation or reconciliation, including same-path replacements.
            let rebuild = signal.rebuild.swap(false, Ordering::AcqRel) || cfg!(windows);
            let mut backend = match previous {
                Some(backend) if !failed && !rebuild => backend,
                stale => {
                    drop(stale);
                    Backend::new(signal)?
                }
            };
            let complete = backend.update(&sources)?;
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

    pub(crate) async fn wait(&mut self, interval: Duration) -> bool {
        self.wait_bounded(interval, interval.min(Duration::from_secs(5)))
            .await
    }

    pub(crate) async fn wait_bounded(
        &mut self,
        interval: Duration,
        degraded_retry: Duration,
    ) -> bool {
        let delay = if self.degraded {
            degraded_retry
        } else {
            interval
        };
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
            tokio::time::sleep(degraded_retry).await;
        } else {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let _ = futures_util::FutureExt::now_or_never(self.signal.dirty.notified());
        true
    }
}

#[cfg(test)]
#[allow(
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::unwrap_used
)]
mod tests {
    use super::*;

    #[test]
    fn close_write_but_not_close_read_invalidates_config() {
        let file = PathBuf::from("config.toml");
        let sources = Sources {
            files: vec![file.clone()],
            trees: Vec::new(),
        };
        let close =
            |mode| Event::new(EventKind::Access(AccessKind::Close(mode))).add_path(file.clone());
        assert!(sources.invalidates(&close(AccessMode::Write)));
        assert!(!sources.invalidates(&close(AccessMode::Read)));
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[tokio::test]
    async fn native_config_callback_without_periodic_reconciliation() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("config.toml");
        std::fs::write(&file, "before").unwrap();
        let signal = Arc::new(Signal::default());
        let mut backend = Backend::new(signal.clone()).unwrap();
        assert!(
            backend
                .update(&Sources {
                    files: vec![file.clone()],
                    trees: vec![]
                })
                .unwrap()
        );
        std::fs::write(file, "after").unwrap();
        tokio::time::timeout(Duration::from_secs(10), signal.dirty.notified())
            .await
            .unwrap();
        assert!(!signal.failed.load(Ordering::Acquire));
    }
}
