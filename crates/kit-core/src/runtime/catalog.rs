//! One refresh worker per effective ACP runtime. Readers never acquire the scan
//! gate: slow plugin resolution and directory traversal run off the actor path.
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use agentkit_tool_skills::Skill;
use futures_util::future::select;
use tokio::sync::{Notify, watch};

use super::{CurrentSkills, Runtime};
pub(crate) mod events;
#[cfg(test)]
mod events_tests;
use events::{Changes, Sources};

pub(crate) type Inventory = Option<Arc<Snapshot>>;

pub(super) struct Catalog {
    published: watch::Sender<Inventory>,
    worker: OnceLock<tokio::task::AbortHandle>,
    wake: Arc<Notify>,
}

pub(crate) type SkillFingerprints = std::collections::BTreeMap<String, blake3::Hash>;

#[derive(Default)]
pub(crate) struct Snapshot {
    pub(super) local_len: usize,
    pub(super) spec: OnceLock<Option<Arc<agentkit_tools_core::ToolSpec>>>,
    pub(crate) fingerprints: OnceLock<Arc<SkillFingerprints>>,
    pub(crate) commands: OnceLock<Arc<[(String, String)]>>,
    pub(super) skills: Arc<[Skill]>,
    pub(super) resolved: Option<Arc<crate::plugins::ResolvedPlugins>>,
}

impl std::ops::Deref for Snapshot {
    type Target = [Skill];
    fn deref(&self) -> &Self::Target {
        &self.skills
    }
}

impl Snapshot {
    // Plugin publication is also possible outside this coordinator (tool_search,
    // explicit reload). The prefix contains exactly the local, higher-priority skills.
    pub(super) fn reconcile(
        self: &Arc<Self>,
        plugins: Option<&crate::plugins::PluginRuntime>,
    ) -> Arc<Self> {
        let Some(plugins) = plugins else {
            return Arc::clone(self);
        };
        let accepted = plugins.snapshot();
        if self
            .resolved
            .as_ref()
            .is_some_and(|old| Arc::ptr_eq(old, &accepted))
        {
            return Arc::clone(self);
        }
        let mut skills = self.skills[..self.local_len].to_vec();
        let mut names = skills
            .iter()
            .map(|s| s.name.clone())
            .collect::<std::collections::BTreeSet<_>>();
        skills.extend(
            accepted
                .skills
                .iter()
                .filter(|s| names.insert(s.name.clone()))
                .cloned(),
        );
        Arc::new(Self {
            skills: skills.into(),
            local_len: self.local_len,
            resolved: Some(accepted),
            spec: OnceLock::new(),
            fingerprints: OnceLock::new(),
            commands: OnceLock::new(),
        })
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
    pub(super) fn publish(&self, current: &CurrentSkills) -> Arc<Snapshot> {
        if let Some(old) = self.published.borrow().as_ref()
            && Arc::ptr_eq(&old.skills, &current.skills)
            && match (&old.resolved, &current.resolved) {
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                (None, None) => true,
                _ => false,
            }
        {
            return Arc::clone(old);
        }
        let snapshot = Arc::new(Snapshot {
            local_len: current.local_len,
            spec: OnceLock::new(),
            fingerprints: OnceLock::new(),
            commands: OnceLock::new(),
            skills: Arc::clone(&current.skills),
            resolved: current.resolved.clone(),
        });
        self.published.send_replace(Some(Arc::clone(&snapshot)));
        snapshot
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

    pub(crate) async fn session_skills(
        self: &Arc<Self>,
    ) -> Result<(CurrentSkills, Option<watch::Receiver<Inventory>>), String> {
        if self.skill_poll_interval().is_zero() {
            let existing = self.catalog.published.borrow().clone();
            if let Some(published) = existing {
                let lease = match &self.plugin_runtime {
                    Some(plugins) => Some(plugins.generation_lease().await),
                    None => None,
                };
                let snapshot = published.reconcile(self.plugin_runtime.as_ref());
                return Ok((
                    CurrentSkills {
                        skills: Arc::clone(&snapshot.skills),
                        local_len: snapshot.local_len,
                        resolved: snapshot.resolved.clone(),
                        snapshot: Some(snapshot),
                        _generation: lease,
                        _plugin_runtime: self.plugin_runtime.clone(),
                    },
                    None,
                ));
            }
            return Ok((self.current_skills().await?, None));
        }
        let needs_initial_mcp =
            self.plugin_runtime.is_some() && self.catalog.published.borrow().is_none();
        if needs_initial_mcp {
            self.mcp.refresh().await?;
        }
        let mut receiver = self.subscribe_catalog().await;
        let existing = receiver.borrow().clone();
        let published = if let Some(existing) = existing {
            existing
        } else {
            let guard = receiver
                .wait_for(Option::is_some)
                .await
                .map_err(|_| "skill catalog worker stopped".to_string())?;
            guard
                .clone()
                .ok_or_else(|| "skill catalog unavailable".to_string())?
        };
        let lease = match &self.plugin_runtime {
            Some(plugins) => Some(plugins.generation_lease().await),
            None => None,
        };
        let snapshot = published.reconcile(self.plugin_runtime.as_ref());
        Ok((
            CurrentSkills {
                skills: Arc::clone(&snapshot.skills),
                local_len: snapshot.local_len,
                resolved: snapshot.resolved.clone(),
                snapshot: Some(snapshot),
                _generation: lease,
                _plugin_runtime: self.plugin_runtime.clone(),
            },
            Some(receiver),
        ))
    }

    pub(crate) async fn prompt_skills(&self) -> Result<CurrentSkills, String> {
        if self.catalog.worker.get().is_some() {
            let lease = match &self.plugin_runtime {
                Some(plugins) => Some(plugins.generation_lease().await),
                None => None,
            };
            let published = self.catalog.published.borrow().clone();
            if let Some(snapshot) = published {
                let snapshot = snapshot.reconcile(self.plugin_runtime.as_ref());
                return Ok(CurrentSkills {
                    skills: Arc::clone(&snapshot.skills),
                    local_len: snapshot.local_len,
                    resolved: snapshot.resolved.clone(),
                    snapshot: Some(snapshot),
                    _generation: lease,
                    _plugin_runtime: self.plugin_runtime.clone(),
                });
            }
            // Release the lease before acquiring the scan gate on a miss.
        }
        self.current_skills().await
    }
}

// A subscription wakes the coordinator. Only active subscribers retain the runtime.
async fn refresh_loop(runtime: Weak<Runtime>, wake: Arc<Notify>, interval: Duration) {
    loop {
        wake.notified().await;
        let Some(active) = runtime.upgrade() else {
            return;
        };
        // Cancellation drops both loops together. MCP owns completion of any
        // reload already admitted, but never owns the local scanner or runtime.
        let _ = select(
            std::pin::pin!(active.catalog.published.closed()),
            std::pin::pin!(futures_util::future::join(
                local_loop(&active, interval),
                plugin_loop(&active, interval)
            )),
        )
        .await;
    }
}

async fn local_loop(active: &Runtime, interval: Duration) {
    let mut previous = None;
    let mut changes = Changes::default();
    let mut dirty = true;
    loop {
        changes
            .arm(Sources {
                trees: super::default_skill_roots(&active.root),
                files: Vec::new(),
            })
            .await;
        let err = active.scan_local_catalog(dirty).await.err();
        if err.is_some() && active.catalog.published.borrow().is_none() {
            active.catalog.published.send_if_modified(|slot| {
                if slot.is_some() {
                    return false;
                }
                *slot = Some(Arc::default());
                true
            });
        }
        report(&mut previous, err);
        dirty = changes.wait(interval).await;
    }
}

async fn plugin_loop(active: &Runtime, interval: Duration) {
    let plugins = active.plugin_runtime.as_ref();
    let mut files = active.mcp.config_watch_paths().await;
    if let Some(plugins) = plugins {
        files.push(plugins.watch_paths().0);
    }
    if files.is_empty() {
        return;
    }
    let mut remote = tokio::time::Instant::now();
    let mut previous = None;
    let mut changes = Changes::default();
    loop {
        let trees = plugins
            .map(|plugins| plugins.watch_paths().1)
            .unwrap_or_default();
        changes
            .arm(Sources {
                trees: trees.clone(),
                files: files.clone(),
            })
            .await;
        let result = if remote.elapsed() >= Duration::from_secs(60) {
            remote = tokio::time::Instant::now();
            active.mcp.refresh().await
        } else {
            active.mcp.refresh_for_skill_poll().await
        };
        report(&mut previous, result.err());
        if let Some(plugins) = plugins {
            let _gate = active.skill_scan.lock().await;
            let _lease = plugins.generation_lease().await;
            let old = active.catalog.published.borrow().clone();
            if let Some(old) = old {
                let next = old.reconcile(Some(plugins));
                if !Arc::ptr_eq(&next, &old) {
                    active.catalog.published.send_replace(Some(next));
                }
            }
        }
        // A changed plugin list needs a new watch and another pass to close
        // the gap between reading the config and registering its source paths.
        if plugins.is_none_or(|plugins| plugins.watch_paths().1 == trees) {
            changes.wait(interval).await;
        }
    }
}

fn report(previous: &mut Option<String>, error: Option<String>) {
    if let Some(error) = &error
        && previous.as_ref() != Some(error)
    {
        tracing::warn!(%error, "capability refresh failed; retaining last accepted configuration");
    }
    *previous = error;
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
    async fn session_skills_reuses_published_snapshot_without_scan_gate_contention() {
        let root = tempfile::tempdir().unwrap();
        let skill_dir = root.path().join(".agents/skills/reused");
        std::fs::create_dir_all(&skill_dir).unwrap();
        std::fs::write(
            skill_dir.join("SKILL.md"),
            "---\nname: reused\ndescription: Reused skill\n---\nbody\n",
        )
        .unwrap();
        let runtime = Runtime::new(root.path(), "test-model").unwrap();
        let (first, first_sub) = runtime.session_skills().await.unwrap();
        assert!(first.skills.iter().any(|s| s.name == "reused"));
        assert!(first.snapshot.is_some());
        let first_rx = first_sub.expect("polling runtime should hold catalog subscription");

        // Second session reuses the published snapshot even while the scan gate is held.
        let gate = runtime.skill_scan.lock().await;
        let (second, second_sub) = futures_util::FutureExt::now_or_never(runtime.session_skills())
            .expect("second session_skills should not block on scan gate")
            .unwrap();
        assert!(Arc::ptr_eq(&first.skills, &second.skills));
        assert!(Arc::ptr_eq(
            first.snapshot.as_ref().unwrap(),
            second.snapshot.as_ref().unwrap()
        ));
        assert!(first_rx.same_channel(&second_sub.unwrap()));
        drop(gate);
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
