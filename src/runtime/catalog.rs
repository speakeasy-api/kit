//! One refresh worker per effective ACP runtime. Readers never acquire the scan
//! gate: slow plugin resolution and directory traversal run off the actor path.
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use agentkit_tool_skills::Skill;
use futures_util::future::{Either, select};
use tokio::sync::{Notify, watch};

use super::{CurrentSkills, Runtime};

type Inventory = Option<Arc<Snapshot>>;

pub(super) struct Catalog {
    published: watch::Sender<Inventory>,
    worker: OnceLock<tokio::task::AbortHandle>,
    wake: Arc<Notify>,
}

#[derive(Default)]
pub(crate) struct Snapshot {
    pub(super) spec: OnceLock<Option<agentkit_tools_core::ToolSpec>>,
    pub(super) skills: Arc<[Skill]>,
    pub(super) resolved: Option<Arc<crate::plugins::ResolvedPlugins>>,
}

impl std::ops::Deref for Snapshot {
    type Target = [Skill];
    fn deref(&self) -> &Self::Target {
        &self.skills
    }
}

impl Default for Catalog {
    fn default() -> Self {
        Self {
            published: watch::Sender::new(None),
            worker: OnceLock::new(),
            wake: Arc::new(Notify::new()),
        }
    }
}

impl Drop for Catalog {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.get() {
            worker.abort();
        }
    }
}

impl Catalog {
    // Only completed scans publish, in scan-gate order. Never hold a watch
    // borrow across await or store a plugin writer barrier in this snapshot.
    pub(super) fn publish(&self, current: &CurrentSkills) {
        if self.published.borrow().as_ref().is_some_and(|old| {
            Arc::ptr_eq(&old.skills, &current.skills)
                && match (&old.resolved, &current.resolved) {
                    (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                    (None, None) => true,
                    _ => false,
                }
        }) {
            return;
        }
        self.published.send_replace(Some(Arc::new(Snapshot {
            spec: OnceLock::new(),
            skills: Arc::clone(&current.skills),
            resolved: current.resolved.clone(),
        })));
    }

    pub(super) fn reader(&self) -> watch::Receiver<Inventory> {
        self.published.subscribe()
    }
}

impl Runtime {
    pub(crate) async fn subscribe_catalog(self: &Arc<Self>) -> watch::Receiver<Inventory> {
        let receiver = self.catalog.reader();
        let interval = self.skill_poll_interval();
        if interval.is_zero() {
            if receiver.borrow().is_none()
                && let Err(error) = self.polled_skills().await
            {
                tracing::warn!(%error, "initial catalog unavailable");
                self.catalog.published.send_if_modified(|slot| {
                    if slot.is_some() {
                        return false;
                    }
                    *slot = Some(Arc::default());
                    true
                });
            }
            return receiver;
        }
        self.catalog.worker.get_or_init(|| {
            tokio::spawn(refresh_loop(
                Arc::downgrade(self),
                Arc::clone(&self.catalog.wake),
                interval,
            ))
            .abort_handle()
        });
        self.catalog.wake.notify_one();
        receiver
    }

    pub(crate) async fn prompt_skills(&self) -> Result<CurrentSkills, String> {
        if self.catalog.worker.get().is_some() {
            let lease = match &self.plugin_runtime {
                Some(plugins) => Some(plugins.generation_lease().await),
                None => None,
            };
            let published = self.catalog.published.borrow().clone();
            if let Some(snapshot) = published {
                // Tool calls can independently publish a new plugin generation.
                // Never submit an obsolete plugin body under the new lease.
                let same_generation = match (&self.plugin_runtime, &snapshot.resolved) {
                    (Some(runtime), Some(resolved)) => Arc::ptr_eq(&runtime.snapshot(), resolved),
                    (None, None) => true,
                    _ => false,
                };
                if same_generation {
                    return Ok(CurrentSkills {
                        skills: Arc::clone(&snapshot.skills),
                        resolved: snapshot.resolved.clone(),
                        _generation: lease,
                        _plugin_runtime: self.plugin_runtime.clone(),
                    });
                }
            }
            // Release the lease before acquiring the scan gate on a miss.
        }
        self.current_skills().await
    }
}

// A session subscription wakes an idle coordinator. No strong runtime reference
// is retained between scans, including when the final session closes.
async fn refresh_loop(runtime: Weak<Runtime>, wake: Arc<Notify>, interval: Duration) {
    let mut remote = tokio::time::Instant::now();
    let mut previous_error = None;
    loop {
        let Some(active) = runtime.upgrade() else {
            return;
        };
        if active.catalog.published.receiver_count() == 0 {
            drop(active);
            wake.notified().await;
            continue;
        }
        // Mutable Git references have no filesystem notification. Refresh them
        // less frequently than local paths; explicit discovery can still force it.
        let due = remote.elapsed() >= Duration::from_secs(60);
        if due {
            remote = tokio::time::Instant::now();
        }
        match select(
            std::pin::pin!(active.catalog.published.closed()),
            std::pin::pin!(active.background_skills(due)),
        )
        .await
        {
            Either::Left(_) => continue,
            Either::Right((Ok(_), _)) => previous_error = None,
            Either::Right((Err(error), _)) => {
                if previous_error.as_ref() != Some(&error) {
                    tracing::warn!(%error, "could not refresh capability catalog; retaining previous inventory");
                    previous_error = Some(error);
                }
            }
        }
        drop(active);
        let _ = select(
            std::pin::pin!(tokio::time::sleep(interval)),
            std::pin::pin!(wake.notified()),
        )
        .await;
    }
}

#[cfg(test)]
#[allow(
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::unwrap_used,
    clippy::expect_used
)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn sessions_share_publication_without_waiting_for_the_scan_gate() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "test-model").unwrap();
        let initial = runtime.current_skills().await.unwrap();
        let first = runtime.subscribe_catalog().await;
        let second = runtime.subscribe_catalog().await;
        assert!(first.same_channel(&second));
        let gate = runtime.skill_scan.lock().await;
        let prompt = futures_util::FutureExt::now_or_never(runtime.prompt_skills())
            .expect("prompt blocked on scan gate")
            .unwrap();
        assert!(Arc::ptr_eq(&initial.skills, &prompt.skills));
        drop(gate);
        drop(runtime);
        assert!(first.has_changed().is_err());
        assert!(second.has_changed().is_err());
    }

    #[tokio::test]
    async fn final_unsubscribe_cancels_a_pending_scan() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "test-model").unwrap();
        let gate = runtime.skill_scan.lock().await;
        let reader = runtime.subscribe_catalog().await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(&runtime) == 1 {
                tokio::task::yield_now().await;
            }
            drop(reader);
            while Arc::strong_count(&runtime) > 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(gate);
        let mut next = runtime.subscribe_catalog().await;
        drop(next.wait_for(Option::is_some).await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn invalid_mcp_candidate_does_not_freeze_local_changes() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let config = path.join("config.toml");
        std::fs::write(&config, "").unwrap();
        let plugins = crate::plugins::PluginRuntime::load(
            config,
            path.into(),
            path.join("cache"),
            path.join("data"),
        )
        .await
        .unwrap();
        let runtime =
            Runtime::with_plugin_runtime(Runtime::new(path, "test-model").unwrap(), Some(plugins))
                .unwrap();
        let mcp = path.join("mcp.json");
        std::fs::write(&mcp, r#"{"mcpServers":{}}"#).unwrap();
        let runtime = Runtime::with_mcp_config(
            runtime,
            Some(&mcp),
            Vec::new(),
            false,
            crate::tools::mcp::CredentialStorage::Memory,
        )
        .await
        .unwrap();
        let runtime = Runtime::with_skill_poll_interval(runtime, Duration::from_secs(60)).unwrap();
        runtime.current_skills().await.unwrap();
        let mut live = runtime.subscribe_catalog().await;
        std::fs::write(&mcp, "{").unwrap();
        let skill = path.join(".agents/skills/hello");
        std::fs::create_dir_all(&skill).unwrap();
        std::fs::write(
            skill.join("SKILL.md"),
            "---\nname: hello\ndescription: Greeting\n---\nhello\n",
        )
        .unwrap();
        tokio::time::advance(Duration::from_secs(61)).await;
        drop(
            tokio::time::timeout(
                Duration::from_secs(180),
                live.wait_for(|skills| {
                    skills
                        .as_ref()
                        .is_some_and(|list| list.iter().any(|s| s.name == "hello"))
                }),
            )
            .await
            .unwrap()
            .unwrap(),
        );
        assert!(runtime.current_skills().await.is_err());
        assert!(
            runtime
                .prompt_skills()
                .await
                .unwrap()
                .skills
                .iter()
                .any(|s| s.name == "hello")
        );
        std::fs::write(&mcp, r#"{"mcpServers":{}}"#).unwrap();
        runtime.current_skills().await.unwrap();
    }
}
