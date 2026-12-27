//! One refresh worker per effective ACP runtime. Readers never acquire the scan
//! gate: slow plugin resolution and directory traversal run off the actor path.
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use agentkit_tool_skills::Skill;
use futures_util::future::select;
use tokio::sync::{Notify, watch};

use super::{CurrentSkills, Runtime};
mod events;
#[cfg(test)]
mod events_tests;
use events::{Changes, Sources};

pub(crate) type Inventory = Option<Arc<Snapshot>>;
pub(crate) type SkillFingerprints = std::collections::BTreeMap<String, blake3::Hash>;

pub(super) struct Catalog {
    published: watch::Sender<Inventory>,
    worker: OnceLock<tokio::task::AbortHandle>,
    wake: Arc<Notify>,
    /// Leaf mutex coordinating idle->active watch generation bumps without
    /// racing `published.receiver_count()`. Never held across `.await` or I/O.
    generation: Mutex<u64>,
    required_generation: watch::Sender<u64>,
    completed_generation: watch::Sender<(u64, Result<(), String>)>,
    completed_plugin_generation: watch::Sender<(u64, Result<(), String>)>,
    /// Preserves the 60-second mutable Git plugin refresh deadline across idle
    /// watch restarts. Leaf mutex never held across `.await` or I/O.
    last_remote_refresh: Mutex<Option<tokio::time::Instant>>,
}

#[derive(Default)]
pub(crate) struct Snapshot {
    pub(super) local_len: usize,
    pub(super) spec: OnceLock<Option<Arc<agentkit_tools_core::ToolSpec>>>,
    pub(crate) fingerprints: OnceLock<Result<Arc<SkillFingerprints>, String>>,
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
            generation: Mutex::new(0),
            required_generation: watch::Sender::new(0),
            completed_generation: watch::Sender::new((0, Ok(()))),
            completed_plugin_generation: watch::Sender::new((0, Ok(()))),
            last_remote_refresh: Mutex::new(None),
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
        self.subscribe_with_generation().0
    }

    fn subscribe_with_generation(&self) -> (watch::Receiver<Inventory>, u64, bool) {
        let Ok(mut generation) = self.generation.lock() else {
            return (self.published.subscribe(), 0, true);
        };
        let was_idle = self.published.receiver_count() == 0;
        let receiver = self.published.subscribe();
        if was_idle || *generation == 0 {
            *generation = generation.saturating_add(1);
            self.required_generation.send_replace(*generation);
        }
        (receiver, *generation, was_idle)
    }

    fn remote_refresh_due(&self) -> bool {
        let Ok(guard) = self.last_remote_refresh.lock() else {
            return true;
        };
        guard.is_none_or(|last| last.elapsed() >= Duration::from_secs(60))
    }

    fn record_remote_refresh(&self) {
        if let Ok(mut guard) = self.last_remote_refresh.lock() {
            *guard = Some(tokio::time::Instant::now());
        }
    }
}

impl Runtime {
    fn ensure_catalog_worker(self: &Arc<Self>, interval: Duration) {
        self.catalog.worker.get_or_init(|| {
            tokio::spawn(refresh_loop(
                Arc::downgrade(self),
                Arc::clone(&self.catalog.wake),
                interval,
            ))
            .abort_handle()
        });
        self.catalog.wake.notify_one();
    }

    pub(crate) async fn subscribe_catalog(self: &Arc<Self>) -> watch::Receiver<Inventory> {
        let interval = self.skill_poll_interval();
        if interval.is_zero() {
            let receiver = self.catalog.published.subscribe();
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
        let receiver = self.catalog.reader();
        self.ensure_catalog_worker(interval);
        receiver
    }

    pub(crate) async fn session_skills(
        self: &Arc<Self>,
    ) -> Result<(CurrentSkills, Option<watch::Receiver<Inventory>>), String> {
        let interval = self.skill_poll_interval();
        if interval.is_zero() {
            // Polling disabled: start or resume refreshes the one-shot command menu.
            return Ok((self.current_skills().await?, None));
        }
        let (receiver, required_gen, _) = self.catalog.subscribe_with_generation();
        let mut completed = self.catalog.completed_generation.subscribe();
        let mut completed_plugin = self
            .plugin_runtime
            .is_some()
            .then(|| self.catalog.completed_plugin_generation.subscribe());
        self.ensure_catalog_worker(interval);

        let local_outcome = {
            let needs_wait = completed.borrow().0 < required_gen;
            if needs_wait {
                completed
                    .wait_for(|(done_gen, _)| *done_gen >= required_gen)
                    .await
                    .map_err(|_| "skill catalog worker stopped".to_string())?
                    .1
                    .clone()
            } else {
                completed.borrow().1.clone()
            }
        };
        local_outcome?;

        if let Some(plugin_rx) = completed_plugin.as_mut() {
            let plugin_outcome = {
                let needs_wait = plugin_rx.borrow().0 < required_gen;
                if needs_wait {
                    plugin_rx
                        .wait_for(|(done_gen, _)| *done_gen >= required_gen)
                        .await
                        .map_err(|_| "skill catalog worker stopped".to_string())?
                        .1
                        .clone()
                } else {
                    plugin_rx.borrow().1.clone()
                }
            };
            plugin_outcome?;
        }

        let published = receiver
            .borrow()
            .clone()
            .ok_or_else(|| "skill catalog unavailable".to_string())?;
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
    let mut required = active.catalog.required_generation.subscribe();
    let mut completed_gen = 0u64;
    let mut dirty = true;
    loop {
        let target_gen = *required.borrow_and_update();
        if target_gen > completed_gen {
            dirty = true;
        }
        changes
            .arm(Sources {
                trees: super::default_skill_roots(&active.root),
                files: Vec::new(),
            })
            .await;
        let result = active.scan_local_catalog(dirty).await;
        let err = result.as_ref().err().cloned();
        if target_gen > completed_gen {
            completed_gen = target_gen;
            let outcome = match &result {
                Ok(_) => Ok(()),
                Err(error) => Err(error.clone()),
            };
            let _ = active
                .catalog
                .completed_generation
                .send_replace((target_gen, outcome));
        }
        report(&mut previous, err);
        dirty = match select(
            std::pin::pin!(changes.wait(interval)),
            std::pin::pin!(required.changed()),
        )
        .await
        {
            futures_util::future::Either::Left((dirty, _)) => dirty,
            futures_util::future::Either::Right(_) => true,
        };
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
    let mut previous = None;
    let mut changes = Changes::default();
    let mut required = active.catalog.required_generation.subscribe();
    let mut completed_gen = 0u64;
    loop {
        let target_gen = *required.borrow_and_update();
        let trees = plugins
            .map(|plugins| plugins.watch_paths().1)
            .unwrap_or_default();
        changes
            .arm(Sources {
                trees: trees.clone(),
                files: files.clone(),
            })
            .await;
        let result = if active.catalog.remote_refresh_due() {
            let refreshed = active.mcp.refresh().await;
            active.catalog.record_remote_refresh();
            refreshed
        } else {
            active.mcp.refresh_for_skill_poll().await
        };
        let outcome = result.as_ref().map(|_| ()).map_err(Clone::clone);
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
        if target_gen > completed_gen {
            completed_gen = target_gen;
            let _ = active
                .catalog
                .completed_plugin_generation
                .send_replace((target_gen, outcome));
        }
        // A changed plugin list needs a new watch and another pass to close
        // the gap between reading the config and registering its source paths.
        if plugins.is_none_or(|plugins| plugins.watch_paths().1 == trees) {
            let _ = select(
                std::pin::pin!(changes.wait(interval)),
                std::pin::pin!(required.changed()),
            )
            .await;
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
    async fn zero_interval_session_skills_refreshes_on_each_session_start() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::with_skill_poll_interval(
            Runtime::new(root.path(), "test-model").unwrap(),
            Duration::ZERO,
        )
        .unwrap();
        let (initial, initial_sub) = runtime.session_skills().await.unwrap();
        assert!(initial_sub.is_none());
        assert!(!initial.skills.iter().any(|s| s.name == "added"));

        let skill_dir = root.path().join(".agents/skills/added");
        std::fs::create_dir_all(&skill_dir).unwrap();
        std::fs::write(
            skill_dir.join("SKILL.md"),
            "---\nname: added\ndescription: Added skill\n---\nbody\n",
        )
        .unwrap();

        let (refreshed, refreshed_sub) = runtime.session_skills().await.unwrap();
        assert!(refreshed_sub.is_none());
        assert!(refreshed.skills.iter().any(|s| s.name == "added"));
    }

    #[tokio::test]
    async fn session_skills_revalidates_retained_catalog_after_watcher_stops() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "test-model").unwrap();
        let (first, first_sub) = runtime.session_skills().await.unwrap();
        assert!(!first.skills.iter().any(|s| s.name == "added-while-idle"));
        drop(first);
        drop(first_sub);

        // Wait for refresh_loop to drop its strong Runtime reference and go idle.
        tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(&runtime) > 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let skill_dir = root.path().join(".agents/skills/added-while-idle");
        std::fs::create_dir_all(&skill_dir).unwrap();
        std::fs::write(
            skill_dir.join("SKILL.md"),
            "---\nname: added-while-idle\ndescription: Added while idle\n---\nbody\n",
        )
        .unwrap();

        let (second, _second_sub) = runtime.session_skills().await.unwrap();
        assert!(second.skills.iter().any(|s| s.name == "added-while-idle"));
    }

    #[tokio::test]
    async fn concurrent_session_skills_wait_for_shared_plugin_refresh_and_revalidate_after_idle() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let config = path.join("config.toml");
        std::fs::write(&config, "").unwrap();
        let plugins = crate::plugins::PluginRuntime::load(
            config.clone(),
            path.into(),
            path.join("cache"),
            path.join("data"),
        )
        .await
        .unwrap();
        let runtime =
            Runtime::with_plugin_runtime(Runtime::new(path, "test-model").unwrap(), Some(plugins))
                .unwrap();
        let runtime = Runtime::with_mcp_config(
            runtime,
            None,
            Vec::new(),
            false,
            crate::tools::mcp::CredentialStorage::Memory,
        )
        .await
        .unwrap();

        // Write a local plugin package and reference it in config before concurrent startup.
        let pkg = path.join("local-plugin");
        let skill_dir = pkg.join("skills/plugin-skill");
        std::fs::create_dir_all(&skill_dir).unwrap();
        std::fs::write(
            pkg.join("plugin.json"),
            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/plugin.schema.json","name":"local-plugin"}"#,
        )
        .unwrap();
        std::fs::write(
            skill_dir.join("SKILL.md"),
            "---\nname: plugin-skill\ndescription: Plugin skill\n---\nbody\n",
        )
        .unwrap();
        std::fs::write(
            &config,
            format!(
                "[plugins.local]\nsource = 'path'\npath = '{}'\n",
                pkg.display()
            ),
        )
        .unwrap();

        let (first, second) = tokio::join!(runtime.session_skills(), runtime.session_skills());
        let (first_skills, first_sub) = first.unwrap();
        let (second_skills, second_sub) = second.unwrap();
        assert!(first_skills.skills.iter().any(|s| s.name == "plugin-skill"));
        assert!(
            second_skills
                .skills
                .iter()
                .any(|s| s.name == "plugin-skill")
        );

        // Drop all subscribers so the watcher goes idle, add a second plugin skill while idle
        // (well inside the 60s remote clock), and verify the next session revalidates plugins.
        drop(first_skills);
        drop(second_skills);
        drop(first_sub);
        drop(second_sub);
        tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(&runtime) > 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let second_skill = pkg.join("skills/plugin-skill-2");
        std::fs::create_dir_all(&second_skill).unwrap();
        std::fs::write(
            second_skill.join("SKILL.md"),
            "---\nname: plugin-skill-2\ndescription: Second plugin skill\n---\nbody\n",
        )
        .unwrap();

        let (reopened, _sub) = runtime.session_skills().await.unwrap();
        assert!(reopened.skills.iter().any(|s| s.name == "plugin-skill-2"));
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
