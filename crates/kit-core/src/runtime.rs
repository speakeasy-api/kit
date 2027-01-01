use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    fmt::Write as _,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use agenthooksprotocol::SessionStartInputTrigger;
use agentkit_acp::{AcpIntegration, AcpRuntimeError};
use agentkit_core::{
    CancellationController, CancellationHandle, FinishReason, Item, ItemKind, MetadataMap, Part,
    ToolOutput, ToolResultPart,
};
use agentkit_loop::{
    ContextRecoveryPolicy, LoopDriver, LoopError, LoopInterrupt, LoopObserver, LoopStep,
    PromptCacheRequest, SessionConfig,
};
use agentkit_task_manager::{AsyncTaskManager, RoutingDecision, TaskManager, TaskManagerHandle};
use agentkit_tool_compose::{
    BackendRun, ComposeBackend, ComposeConfig, ComposeOutcome, ComposeTool, RunletBackend,
};
use agentkit_tool_skills::{Skill, SkillRegistry};
use agentkit_tools_core::{
    PermissionRequest, Tool, ToolContext, ToolError, ToolExecutionOutcome, ToolName, ToolRequest,
    ToolResult, ToolSource, ToolSpec, resolve_tool_spec,
};
use async_trait::async_trait;
use futures_util::future::{Either, select};
use serde_json::{Map, Value};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;

use crate::{
    acp_child::{AcpHarnesses, BUILTIN_HARNESS, ChildConfig},
    ahp::{HookedAdapter, HookedSession, PromptHookBuilder as _},
    provider::{
        ModelSelection, ProviderKind, ReasoningEffort, SelectableAdapter, SelectableSession,
    },
    tools::{
        A2aTool, ArtifactTool, AuthTool, CloseTool, DocsTool, EditTool, ForkTool,
        McpSubscriptionTool, McpTool, Observed, PromptTool, ReadFileTool, ShellTool, SubagentTool,
        Subagents, SubagentsTool, ToolSchema, ToolSearch, observe_shared,
    },
};

pub(crate) mod catalog;
pub(crate) mod mcp_skills;
mod published_skill;

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
pub(crate) mod test_support {
    use super::*;

    pub(crate) fn current_skills_from_skills(skills: Arc<[Skill]>) -> CurrentSkills {
        let local_len = skills.len();
        let snapshot = Arc::new(catalog::Snapshot {
            local_len,
            skills: Arc::clone(&skills),
            ..Default::default()
        });
        CurrentSkills {
            local_len,
            skills,
            snapshot: Some(snapshot),
            resolved: None,
            _generation: None,
            _plugin_runtime: None,
        }
    }

    #[tokio::test]
    async fn workspace_runtime_preserves_launch_relative_child_credentials() {
        let launch = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let runtime = Runtime::new_with_provider_and_credentials(
            launch.path(),
            "test-model",
            ProviderKind::OpenRouter,
            crate::credentials::CredentialStorage::Filesystem("credentials".into()),
        )
        .unwrap();
        let selected = runtime.for_workspace(workspace.path()).await.unwrap();
        let child = selected
            .subagents
            .child_config()
            .with_root(selected.root().to_path_buf());
        assert_eq!(child.root, selected.root());
        assert_eq!(
            child.credential_storage.directory(),
            Some(runtime.root().join("credentials").as_path())
        );
    }

    #[tokio::test]
    async fn workspace_runtime_preserves_settings_and_discovers_local_skills() {
        let launch = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let skill = workspace.path().join(".agents/skills/workspace-only");
        std::fs::create_dir_all(&skill).unwrap();
        std::fs::write(skill.join("SKILL.md"), "---\nname: workspace-only\ndescription: A workspace-only skill.\n---\nWorkspace instructions.\n").unwrap();
        let runtime = Runtime::new_with_provider_and_credentials(
            launch.path(),
            "test-model",
            ProviderKind::OpenRouter,
            crate::credentials::CredentialStorage::Memory,
        )
        .unwrap();
        std::fs::write(
            workspace.path().join(".agents/hooks.json"),
            r#"{"protocolVersion":"draft","hooks":[{"id":"dev.kit.workspace-test","transport":{"type":"stdio","command":"missing-workspace-hook","lifecycle":"per_event"},"subscriptions":[{"events":["session.start"],"mode":"observe","content":{"default":"body"}}]}]}"#,
        )
        .unwrap();
        let runtime = Runtime::with_hooks(runtime).unwrap();
        assert!(runtime.hooks.is_none());
        let runtime = Runtime::with_ask_user(runtime, false).unwrap();
        let runtime = Runtime::with_depth(runtime, 2).unwrap();
        let selected = runtime.for_workspace(workspace.path()).await.unwrap();
        let root = std::fs::canonicalize(workspace.path()).unwrap();
        assert_eq!(selected.root(), root);
        assert_eq!(selected.subagents.child_config().root, root);
        assert_eq!(selected.provider, runtime.provider);
        assert_eq!(selected.model, runtime.model);
        assert_eq!(selected.base_depth, 2);
        assert!(selected.structured_completion());
        assert!(!selected.ask_user_enabled);
        assert!(selected.hooks.is_some());
        assert_eq!(
            runtime.root(),
            std::fs::canonicalize(launch.path()).unwrap()
        );
        assert!(
            selected
                .current_skills()
                .await
                .unwrap()
                .skills
                .iter()
                .any(|skill| skill.name == "workspace-only")
        );
        assert!(
            !runtime
                .current_skills()
                .await
                .unwrap()
                .skills
                .iter()
                .any(|skill| skill.name == "workspace-only")
        );
    }

    #[test]
    fn skill_poll_interval_rejects_overflow_and_accepts_disabled_polling() {
        let root = tempfile::tempdir().unwrap();
        let result = Runtime::with_skill_poll_interval(
            Runtime::new(root.path(), "test-model").unwrap(),
            Duration::MAX,
        );
        assert!(matches!(result, Err(error) if error == "skill polling interval is too large"));
        let runtime = Runtime::with_skill_poll_interval(
            Runtime::new(root.path(), "test-model").unwrap(),
            Duration::ZERO,
        )
        .unwrap();
        assert_eq!(runtime.skill_poll_interval(), Duration::ZERO);
    }

    fn write_cached_test_skill(root: &Path, body: &str) {
        let directory = root.join(".agents/skills/cache-test");
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("SKILL.md"),
            format!("---\nname: cache-test\ndescription: Cache test.\n---\n{body}\n"),
        )
        .unwrap();
    }

    fn cached_test_skill_body(skills: &[Skill]) -> &str {
        &skills
            .iter()
            .find(|skill| skill.name == "cache-test")
            .unwrap()
            .body
    }

    #[tokio::test(start_paused = true)]
    async fn current_skills_refreshes_files_inside_poll_interval() {
        let root = tempfile::tempdir().unwrap();
        write_cached_test_skill(root.path(), "first body");
        let runtime = Runtime::with_skill_poll_interval(
            Runtime::new(root.path(), "test-model").unwrap(),
            Duration::from_secs(60),
        )
        .unwrap();
        let initial = runtime.polled_skills().await.unwrap();
        assert!(cached_test_skill_body(&initial).contains("first body"));
        write_cached_test_skill(root.path(), "second body");
        let current = runtime.current_skills().await.unwrap();
        assert!(cached_test_skill_body(&current.skills).contains("second body"));
        drop(current);
        let polled = runtime.polled_skills().await.unwrap();
        assert!(cached_test_skill_body(&polled).contains("second body"));
    }

    #[tokio::test(start_paused = true)]
    async fn disabled_skill_polling_reuses_initial_scan_but_allows_forced_refresh() {
        let root = tempfile::tempdir().unwrap();
        write_cached_test_skill(root.path(), "first body");
        let runtime = Runtime::with_skill_poll_interval(
            Runtime::new(root.path(), "test-model").unwrap(),
            Duration::ZERO,
        )
        .unwrap();
        let initial = runtime.current_skills().await.unwrap();
        assert!(cached_test_skill_body(&initial.skills).contains("first body"));
        drop(initial);
        write_cached_test_skill(root.path(), "second body");
        tokio::time::advance(Duration::from_secs(3600)).await;
        let cached = runtime.polled_skills().await.unwrap();
        assert!(cached_test_skill_body(&cached).contains("first body"));
        let refreshed = runtime.current_skills().await.unwrap();
        assert!(cached_test_skill_body(&refreshed.skills).contains("second body"));
        drop(refreshed);
        let cached = runtime.polled_skills().await.unwrap();
        assert!(cached_test_skill_body(&cached).contains("second body"));
    }

    #[tokio::test(start_paused = true)]
    async fn polled_skills_reuses_snapshot_until_interval_expires() {
        let root = tempfile::tempdir().unwrap();
        write_cached_test_skill(root.path(), "first body");
        let interval = Duration::from_secs(60);
        let runtime = Runtime::with_skill_poll_interval(
            Runtime::new(root.path(), "test-model").unwrap(),
            interval,
        )
        .unwrap();
        let initial = runtime.polled_skills().await.unwrap();
        assert!(cached_test_skill_body(&initial).contains("first body"));
        write_cached_test_skill(root.path(), "second body");
        let cached = runtime.polled_skills().await.unwrap();
        assert!(Arc::ptr_eq(&initial, &cached));
        assert!(cached_test_skill_body(&cached).contains("first body"));
        tokio::time::advance(interval).await;
        let refreshed = runtime.polled_skills().await.unwrap();
        assert!(!Arc::ptr_eq(&initial, &refreshed));
        assert!(cached_test_skill_body(&refreshed).contains("second body"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn polled_skills_reuses_arc_on_unchanged_stat_cache_hit() {
        let root = tempfile::tempdir().unwrap();
        write_cached_test_skill(root.path(), "stable body");
        // Wait past SKILL_RACY_CLEAN_WINDOW so both mtime and kernel ctime are
        // eligible for SkillTreeSnapshot caching, using a controlled root so
        // developer $HOME skills cannot invalidate the snapshot.
        tokio::time::sleep(SKILL_RACY_CLEAN_WINDOW + Duration::from_millis(100)).await;
        let controlled_roots = vec![root.path().join(".agents/skills")];
        let (first, cached) =
            Runtime::discover_local_skills_in_roots(controlled_roots.clone(), None, true)
                .await
                .unwrap();
        let LocalSkills::Cached(first) = first else {
            panic!("expected cached local skills after racy-clean window");
        };
        assert!(cached_test_skill_body(&first).contains("stable body"));
        let (second, _) = Runtime::discover_local_skills_in_roots(controlled_roots, cached, true)
            .await
            .unwrap();
        let LocalSkills::Cached(second) = second else {
            panic!("expected stat-cache hit on unchanged controlled root");
        };
        assert!(
            Arc::ptr_eq(&first, &second),
            "unchanged poll should reuse the cached Arc<[Skill]>"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_skill_scan_preserves_snapshot_and_releases_scan_gate() {
        let root = tempfile::tempdir().unwrap();
        write_cached_test_skill(root.path(), "first body");
        let config = root.path().join("config.toml");
        std::fs::write(&config, "").unwrap();
        let plugins = crate::plugins::PluginRuntime::load(
            config,
            root.path().to_path_buf(),
            root.path().join("cache"),
            root.path().join("data"),
        )
        .await
        .unwrap();
        let runtime = Runtime::with_plugin_runtime(
            Runtime::with_skill_poll_interval(
                Runtime::new(root.path(), "test-model").unwrap(),
                Duration::from_secs(60),
            )
            .unwrap(),
            Some(plugins.clone()),
        )
        .unwrap();
        let initial = runtime.polled_skills().await.unwrap();
        assert!(cached_test_skill_body(&initial).contains("first body"));
        write_cached_test_skill(root.path(), "second body");
        let writer = plugins.generation_writer().await;
        {
            let refresh = runtime.current_skills();
            tokio::pin!(refresh);
            assert!(futures_util::poll!(refresh.as_mut()).is_pending());
        }
        drop(writer);
        let cached = tokio::time::timeout(Duration::from_secs(5), runtime.polled_skills())
            .await
            .expect("cancelled refresh must release the scan gate")
            .unwrap();
        assert!(cached_test_skill_body(&cached).contains("first body"));
        let refreshed = tokio::time::timeout(Duration::from_secs(5), runtime.current_skills())
            .await
            .expect("refresh must recover after cancellation")
            .unwrap();
        assert!(cached_test_skill_body(&refreshed.skills).contains("second body"));
    }

    #[tokio::test]
    async fn storage_bridge_relays_external_cancellation_and_reasserts_for_new_generations() {
        let external = CancellationController::new();
        let controller = CancellationController::new();
        let cancellation = controller.handle().checkpoint();
        let bridge = StorageCancellationBridge::new(controller.clone(), Some(external.handle()));
        // Make the external branch ready before the spawned bridge first polls.
        external.interrupt();
        tokio::time::timeout(Duration::from_secs(2), cancellation.cancelled())
            .await
            .unwrap();
        let next_generation = controller.handle().checkpoint();
        tokio::time::timeout(Duration::from_secs(2), next_generation.cancelled())
            .await
            .unwrap();
        drop(bridge);
    }

    #[test]
    fn session_cost_resume_provenance_follows_claim_not_attachment_method() {
        let root = tempfile::tempdir().unwrap();
        for resume in [false, true] {
            let runtime = Runtime::with_session(
                root.path(),
                "gpt-5.4",
                SessionRequest {
                    id: "cost-session".into(),
                    resume,
                    force: false,
                },
            )
            .unwrap();
            let configured = runtime.claim_session().unwrap();
            assert_eq!(configured.is_resuming(), resume);
            let generated = runtime.claim_session().unwrap();
            assert!(!generated.is_resuming());
            let loaded = runtime.claim_session_load("another-session").unwrap();
            assert!(loaded.is_resuming());
        }
    }

    #[test]
    fn fork_deferral_retains_transcript_until_the_transferred_observer_is_dropped() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let mut claim = runtime.claim_session_fork().unwrap();
        let id = claim.id().to_owned();
        let opened = crate::session::open_uncommitted(
            root.path(),
            &id,
            false,
            vec![Item::text(agentkit_core::ItemKind::System, "system")],
        )
        .unwrap();
        claim.guard_uncommitted_transcript(&opened.observer);
        let creation = claim.defer_fork_commit().unwrap();
        drop(opened);
        assert!(crate::session::load(root.path(), &id).is_ok());
        drop(creation);
        assert!(crate::session::load(root.path(), &id).is_err());
    }

    #[test]
    fn rejected_fork_deferral_cleans_transcripts_before_releasing_identity_for_retry() {
        for kind in ["configured", "generated", "load"] {
            let root = tempfile::tempdir().unwrap();
            let runtime = if kind == "generated" {
                Runtime::new(root.path(), "gpt-5.4").unwrap()
            } else {
                Runtime::with_session(
                    root.path(),
                    "gpt-5.4",
                    SessionRequest {
                        id: "selected".into(),
                        resume: false,
                        force: false,
                    },
                )
                .unwrap()
            };
            let mut claim = if kind == "load" {
                runtime.claim_session_load("selected").unwrap()
            } else {
                runtime.claim_session().unwrap()
            };
            let id = claim.id().to_owned();
            let opened = crate::session::open_uncommitted(
                root.path(),
                &id,
                false,
                vec![Item::text(agentkit_core::ItemKind::System, "system")],
            )
            .unwrap();
            claim.guard_uncommitted_transcript(&opened.observer);
            drop(opened);
            assert!(crate::session::load(root.path(), &id).is_ok());
            assert!(claim.defer_fork_commit().is_err());
            assert!(crate::session::load(root.path(), &id).is_err());
            let mut retry = runtime.claim_session().unwrap();
            assert_eq!(retry.id(), id);
            assert!(!retry.request.resume);
            let recreated = crate::session::open_uncommitted(
                root.path(),
                &id,
                false,
                vec![Item::text(agentkit_core::ItemKind::System, "recreated")],
            )
            .unwrap();
            retry.guard_uncommitted_transcript(&recreated.observer);
            retry.commit().unwrap();
            drop(recreated);
            assert!(crate::session::load(root.path(), &id).is_ok());
        }
    }

    impl Runtime {
        pub(crate) fn mcp_for_test(&self) -> &crate::tools::mcp::McpRuntime {
            &self.mcp
        }

        pub(crate) fn set_ambient_openrouter_api_key_for_test(&mut self, present: bool) {
            self.ambient_openrouter_api_key = present;
        }
    }

    impl BackgroundJobs {
        /// Seeds a foreground job for lifecycle tests, without applying registration policy.
        /// Registration-policy tests must invoke `BackgroundableCompose` instead.
        pub(crate) fn register_foreground_for_test(&self, call_id: &str) {
            let mut jobs = self.lock_jobs();
            let previous = jobs.running.insert(
                agentkit_core::ToolCallId::new(call_id),
                BackgroundJob {
                    registration: Arc::new(()),
                    controller: CancellationController::new(),
                    cancellation_requested: false,
                    foreground_cancellation: None,
                    cancellation_relay: None,
                    detached: false,
                    manual_detach: false,
                    terminal_published: false,
                },
            );
            let generation = jobs.changed();
            drop(jobs);
            drop(previous);
            self.notify_changed(generation);
        }

        pub(crate) fn finish_for_test(&self, call_id: &str) {
            self.finish(&agentkit_core::ToolCallId::new(call_id));
        }

        pub(crate) fn is_cancelled_for_test(&self, call_id: &str) -> bool {
            self.lock_jobs()
                .running
                .get(&agentkit_core::ToolCallId::new(call_id))
                .is_some_and(|job| job.controller.handle().is_cancelled_since(0))
        }

        pub(crate) fn is_detached_for_test(&self, call_id: &str) -> bool {
            let call_id = agentkit_core::ToolCallId::new(call_id);
            let jobs = self.lock_jobs();
            jobs.running.get(&call_id).is_some_and(|job| job.detached)
                || jobs.pending_detaches.contains(&call_id)
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests;

static NEXT_SESSION: AtomicU64 = AtomicU64::new(1);
const MAX_BACKGROUND_AFTER_SECONDS: u64 = 86_400;
const MAX_COMPOSE_RESULT_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct SessionRequest {
    pub id: String,
    pub resume: bool,
    pub force: bool,
}

#[derive(Default)]
struct SessionSelection {
    configured: Option<SessionRequest>,
    configured_claimed: bool,
    generated_retries: VecDeque<SessionRequest>,
}

impl SessionSelection {
    fn claim(&mut self) -> (SessionRequest, bool) {
        if !self.configured_claimed
            && let Some(request) = self.configured.clone()
        {
            self.configured_claimed = true;
            return (request, true);
        }
        if let Some(request) = self.generated_retries.pop_front() {
            return (request, false);
        }
        (
            SessionRequest {
                id: crate::session::new_id(),
                resume: false,
                force: false,
            },
            false,
        )
    }

    fn claim_load(&mut self, id: &str) -> (SessionRequest, bool) {
        let matching_configured = self.configured.as_ref().filter(|request| request.id == id);
        let configured = !self.configured_claimed && matching_configured.is_some();
        let force = configured
            && matching_configured.is_some_and(|request| request.resume && request.force);
        if configured {
            self.configured_claimed = true;
        }
        (
            SessionRequest {
                id: id.into(),
                resume: true,
                force,
            },
            configured,
        )
    }

    fn finish_new(
        &mut self,
        request: &SessionRequest,
        configured: bool,
        succeeded: bool,
        opened_new: bool,
        opened_uncommitted: bool,
    ) {
        if configured {
            if succeeded {
                self.configured.take();
            } else if opened_new && let Some(request) = &mut self.configured {
                // Opening already persisted the bootstrap transcript. A retry
                // must resume it rather than trying to create the same file.
                request.resume = true;
            }
            self.configured_claimed = false;
        } else if !succeeded && (request.resume || opened_new || opened_uncommitted) {
            let mut request = request.clone();
            request.resume = request.resume || opened_new;
            self.generated_retries.push_back(request);
        }
    }

    fn finish_load(&mut self, request: &SessionRequest, reserved: bool, succeeded: bool) {
        if succeeded
            && self
                .configured
                .as_ref()
                .is_some_and(|configured| configured.id == request.id)
        {
            self.configured.take();
        }
        if reserved {
            self.configured_claimed = false;
        }
    }
}

pub(crate) struct AcpForkState {
    pub execution_modes: crate::ExecutionModes,
    pub source_session_id: String,
    pub source_incarnation: Option<String>,
    pub transcript: Vec<Item>,
    pub model: ForkModel,
    pub parent_context: Option<(String, String)>,
}

pub(crate) enum ForkModel {
    Live(ModelSelection, Option<ReasoningEffort>),
    Saved(Option<String>, Option<Option<ReasoningEffort>>),
}

pub(crate) struct AcpDriverContext<I = AcpIntegration> {
    pub activity: crate::protocols::acp::activity::SessionActivity,
    pub ask_user: Option<crate::tools::ask_user::AskUserTool>,
    pub cwd: PathBuf,
    pub additional_directories: Vec<PathBuf>,
    pub integration: Arc<I>,
    pub cancellation: CancellationHandle,
    pub response_attempt_replacement: bool,
}

#[derive(Clone, Copy)]
enum SessionClaimKind {
    New { configured: bool, opened_new: bool },
    Load { configured: bool },
    Fork,
}

pub(crate) struct SessionClaim {
    runtime: Arc<Runtime>,
    request: SessionRequest,
    kind: SessionClaimKind,
    uncommitted_observer: Option<crate::session::SessionObserver>,
    // Existing transcripts must not change when preparation or admission fails.
    // This private staged snapshot is written only in the publication commit;
    // no actor can run before activation and no guard is held during preparation.
    pending_workspace: Option<(crate::session::SessionObserver, Vec<Item>)>,
    pending_selection: Option<(
        crate::session::SessionObserver,
        Option<String>,
        Option<crate::ReasoningEffort>,
    )>,
    committed: bool,
}

impl SessionClaim {
    pub(crate) fn id(&self) -> &str {
        &self.request.id
    }

    pub(crate) fn is_resuming(&self) -> bool {
        self.request.resume
    }

    pub(crate) fn is_configured(&self) -> bool {
        match self.kind {
            SessionClaimKind::New { configured, .. } | SessionClaimKind::Load { configured } => {
                configured
            }
            SessionClaimKind::Fork => false,
        }
    }

    fn mark_opened(&mut self) {
        if let SessionClaimKind::New { opened_new, .. } = &mut self.kind {
            *opened_new = !self.request.resume;
        }
    }

    fn guard_uncommitted_transcript(&mut self, observer: &crate::session::SessionObserver) {
        self.uncommitted_observer = Some(observer.clone());
    }

    pub(crate) fn is_fork(&self) -> bool {
        matches!(self.kind, SessionClaimKind::Fork)
    }

    pub(crate) fn defer_fork_commit(
        mut self,
    ) -> Result<crate::session::SessionObserver, AcpRuntimeError> {
        if !self.is_fork() {
            return Err(AcpRuntimeError::Loop(
                "only a fork claim can defer transcript creation".into(),
            ));
        }
        let observer = self.uncommitted_observer.take().ok_or_else(|| {
            AcpRuntimeError::Loop("fork claim has no uncommitted transcript observer".into())
        })?;
        self.committed = true;
        Ok(observer)
    }

    pub(crate) fn commit(mut self) -> Result<(), AcpRuntimeError> {
        if matches!(self.kind, SessionClaimKind::Fork) {
            if let Some(observer) = &self.uncommitted_observer {
                observer.commit_creation().map_err(AcpRuntimeError::Loop)?;
            }
            self.committed = true;
            return Ok(());
        }
        // Already-committed transcripts survive rejection. A guarded creation
        // does not: its cleanup still owns the file until commit succeeds.
        if self.uncommitted_observer.is_none() {
            self.mark_opened();
        }
        let runtime = Arc::clone(&self.runtime);
        let mut selection = runtime
            .session
            .lock()
            .map_err(|_| AcpRuntimeError::Loop("runtime session selection is poisoned".into()))?;
        // Validate transcript publication before consuming the reserved identity.
        // Retain the observer until success so rejected commits still run the
        // claim's normal uncommitted-transcript cleanup and retry bookkeeping.
        if let Some(observer) = &self.uncommitted_observer {
            observer.commit_creation().map_err(AcpRuntimeError::Loop)?;
            self.mark_opened();
        }
        if let Some((observer, transcript)) = &self.pending_workspace {
            observer
                .replace(transcript)
                .map_err(AcpRuntimeError::Loop)?;
        }
        if let Some((observer, model_id, effort)) = &self.pending_selection {
            if let Some(model_id) = model_id {
                observer
                    .set_model_and_reasoning_effort(model_id, *effort)
                    .map_err(AcpRuntimeError::Loop)?;
            } else {
                observer
                    .set_reasoning_effort(*effort)
                    .map_err(AcpRuntimeError::Loop)?;
            }
        }
        // Fork claims returned above; the remaining claims either create or load.
        if let SessionClaimKind::New {
            configured,
            opened_new,
        } = self.kind
        {
            selection.finish_new(&self.request, configured, true, opened_new, false);
        } else {
            selection.finish_load(&self.request, self.is_configured(), true);
        }
        self.committed = true;
        drop(selection);
        Ok(())
    }
}

impl Drop for SessionClaim {
    fn drop(&mut self) {
        let opened_uncommitted = self.uncommitted_observer.is_some();
        drop(self.uncommitted_observer.take());
        drop(self.pending_workspace.take());
        drop(self.pending_selection.take());
        if !self.committed
            && let Ok(mut selection) = self.runtime.session.lock()
        {
            match self.kind {
                SessionClaimKind::New {
                    configured,
                    opened_new,
                } => selection.finish_new(
                    &self.request,
                    configured,
                    false,
                    opened_new,
                    opened_uncommitted,
                ),
                SessionClaimKind::Load { configured } => {
                    selection.finish_load(&self.request, configured, false)
                }
                SessionClaimKind::Fork => {}
            }
        }
    }
}

pub(crate) struct AcpDriver {
    pub subagents: Subagents,
    pub driver: LoopDriver<
        crate::protocols::acp::usage::Session<
            crate::protocols::acp::v2::identity::Session<HookedSession<SelectableSession>>,
        >,
    >,
    pub skills: Arc<[Skill]>,
    pub skill_snapshot: Option<Arc<catalog::Snapshot>>,
    pub catalog_subscription: Option<tokio::sync::watch::Receiver<catalog::Inventory>>,
    pub mcp: crate::tools::mcp::McpRuntime,
    pub tasks: TaskManagerHandle,
    pub background_jobs: BackgroundJobs,
    pub structured_completion: bool,
    pub adapter: SelectableAdapter,
    pub canonical_transcript: Vec<Item>,
    pub session_incarnation: Option<String>,
    /// Set when a resumed session's recorded model could not be restored.
    pub model_fallback: Option<String>,
    /// Usage without a producing model predates model records, so it can only be
    /// attributed to the default when the session has no record or override.
    pub unattributed_usage_applies: bool,
}

struct RestoredModel {
    selection: ModelSelection,
    fallback: Option<String>,
    unattributed_usage_applies: bool,
}

impl RestoredModel {
    fn effort(
        &self,
        saved: Option<Option<crate::ReasoningEffort>>,
        configured: Option<crate::ReasoningEffort>,
    ) -> Option<crate::ReasoningEffort> {
        // Automatic fallback uses the configured pair. The saved pair belongs
        // to the unavailable model and must remain intact for a later resume.
        if self.fallback.is_some() && self.selection.provider == ProviderKind::OpenAiSubscription {
            return configured;
        }
        self.selection
            .compatible_reasoning_effort(saved, configured)
    }
}

struct McpInstallSources {
    sources: Vec<crate::tools::mcp::ConfigSource>,
    configured_path: Option<PathBuf>,
    explicit_path: Option<PathBuf>,
    legacy: bool,
    configured_inherited: bool,
}

#[derive(Debug)]
pub(crate) enum LogoutAuthenticationError {
    CredentialStateUnchanged(String),
    CredentialStateMayHaveChanged(String),
}

impl std::fmt::Display for LogoutAuthenticationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CredentialStateUnchanged(message)
            | Self::CredentialStateMayHaveChanged(message) => formatter.write_str(message),
        }
    }
}

#[cfg(unix)]
type LocalSkillSnapshot = Option<(Arc<SkillTreeSnapshot>, std::time::Instant, Arc<[Skill]>)>;
#[cfg(not(unix))]
type LocalSkillSnapshot = ();

struct MergedSkillCache {
    local: std::sync::Weak<[Skill]>,
    plugin_resolved: std::sync::Weak<crate::plugins::ResolvedPlugins>,
    skills: Arc<[Skill]>,
}

enum LocalSkills {
    Cached(Arc<[Skill]>),
    Uncached(Vec<Skill>),
}

#[derive(Default)]
struct SkillScanCache {
    polled: Option<(tokio::time::Instant, Arc<[Skill]>)>,
    local_snapshot: LocalSkillSnapshot,
    merged: Option<MergedSkillCache>,
}

pub(crate) mod titles;
pub use titles::TitleConfig;

/// How to batch tool calls, delegate and check work.
const WORKING_GUIDANCE: &str = concat!(
    "Combine related tool calls in one program and return only the results needed for your next decision. ",
    "Finish each step in one program: make the edits, then run the checks after them, and return only failures. ",
    "Put independent reads and reference questions in one program instead of asking them one at a time. ",
    "A string inside a program decodes escapes such as `\\n` before the command sees them. ",
    "Pass scripts, patches and file contents that contain backslashes through `input` and reference them from the program. ",
    "Work through the task to completion. ",
    "Run independent operations in parallel when supported. ",
    "Use a skill only when its instructions apply, and reuse context you already have. ",
    "When a task has large parts that fit in separate modules, split the writing. ",
    "Once you understand the requirements, start two or three subagents together in one background program, each owning one module. ",
    "Brief each in a few sentences: its file, the interface it must provide, the requirements it covers and one quick check to run. ",
    "Write the shared core and the integration yourself at the same time, and do not wait for or redo their parts. ",
    "When they finish, integrate their modules and test the whole. ",
    "Do small or tightly coupled changes alone. ",
    "A subagent starts subagents of its own only when its assignment asks for them. ",
    "Explicit instructions about subagents override these defaults. ",
    "Match the checking to the change: for a small edit or lookup, do it and confirm the result once in the same program, then finish. ",
    "Do not work it out a second way. ",
    "For larger work, once the feature and its tests pass, do one broad audit in a single script covering the riskiest interactions and, for every part including those subagents wrote, its boundary and invalid inputs. ",
    "Fix what it finds, rerun the full suite, and finish. ",
    "Investigate further only if a requirement is broken. ",
    "Report the outcome and any remaining limitations concisely. ",
);

pub struct Runtime {
    ask_user_enabled: bool,
    fork_subagents: bool,
    eval: Option<crate::tools::EvalTool>,
    root: PathBuf,
    adapter: SelectableAdapter,
    provider: ProviderKind,
    model: String,
    model_override: bool,
    mode_overrides: crate::ExecutionModeOverrides,
    mode_defaults: crate::ExecutionModes,
    reasoning_effort: Option<crate::provider::ReasoningEffort>,
    credential_storage: crate::credentials::CredentialStorage,
    openrouter_api_key: Option<crate::provider::OpenRouterApiKey>,
    ambient_openrouter_api_key: bool,
    telemetry: agentkit_loop::TelemetryConfig,
    base_depth: usize,
    structured_completion: bool,
    subagents: Subagents,
    /// The explicitly selected session is consumed by the first ACP session.
    /// Later ACP sessions receive their own persisted ids.
    session: Mutex<SessionSelection>,
    /// The parent's `tool.before` event that started this subagent process,
    /// named by the `session.start` of the session it was started for.
    hook_parent_event: Mutex<Option<String>>,
    mcp: crate::tools::mcp::McpRuntime,
    eager_mcp_initialization: bool,
    plugin_runtime: Option<crate::plugins::PluginRuntime>,
    dynamic_skill_tool: Option<Arc<dyn Tool>>,
    skills: Arc<SkillRegistry>,
    skill_poll_interval: Duration,
    catalog: catalog::Catalog,
    skill_scan: tokio::sync::Mutex<SkillScanCache>,
    skill_package_roots: Vec<PathBuf>,
    skill_directories: Vec<PathBuf>,
    hooks: Option<Arc<crate::ahp::Hooks>>,
    hooks_enabled: bool,
    compaction: crate::compaction::policy::CompactionConfig,
    titles: TitleConfig,
}

pub(crate) const SYSTEM_PROMPT_PREFIX: &str = "You are a coding agent using Kit version ";

impl Runtime {
    pub fn new(root: impl AsRef<Path>, model: impl Into<String>) -> Result<Arc<Self>, String> {
        Self::new_with_provider(root, model, ProviderKind::default())
    }

    pub fn new_with_provider(
        root: impl AsRef<Path>,
        model: impl Into<String>,
        provider: ProviderKind,
    ) -> Result<Arc<Self>, String> {
        Self::new_with_provider_and_credentials(root, model, provider, Default::default())
    }

    pub fn new_with_provider_and_credentials(
        root: impl AsRef<Path>,
        model: impl Into<String>,
        provider: ProviderKind,
        credential_storage: crate::credentials::CredentialStorage,
    ) -> Result<Arc<Self>, String> {
        Self::new_with_provider_credentials_and_effort(
            root,
            model,
            provider,
            credential_storage,
            None,
        )
    }

    pub fn new_with_provider_credentials_and_effort(
        root: impl AsRef<Path>,
        model: impl Into<String>,
        provider: ProviderKind,
        credential_storage: crate::credentials::CredentialStorage,
        reasoning_effort: Option<crate::provider::ReasoningEffort>,
    ) -> Result<Arc<Self>, String> {
        Self::new_with_provider_credentials_effort_and_openrouter_key(
            root,
            model,
            provider,
            credential_storage,
            reasoning_effort,
            None,
        )
    }

    #[doc(hidden)]
    pub fn new_with_provider_credentials_effort_and_openrouter_key(
        root: impl AsRef<Path>,
        model: impl Into<String>,
        provider: ProviderKind,
        credential_storage: crate::credentials::CredentialStorage,
        reasoning_effort: Option<crate::provider::ReasoningEffort>,
        openrouter_api_key: Option<crate::provider::OpenRouterApiKey>,
    ) -> Result<Arc<Self>, String> {
        crate::resilient_fs::start_recovery_worker();
        let root = crate::resilient_fs::canonicalize(root.as_ref())
            .map_err(|error| format!("could not open working directory: {error}"))?;
        if !crate::resilient_fs::metadata(&root).is_ok_and(|metadata| metadata.is_dir()) {
            return Err(format!(
                "working directory is not a directory: {}",
                root.display()
            ));
        }
        let skills = build_skill_tools(&root, &[], &[]);
        let model = model.into();
        let adapter = SelectableAdapter::new_with_credentials_effort_and_openrouter_key(
            provider,
            model.clone(),
            credential_storage.clone(),
            reasoning_effort,
            openrouter_api_key.clone(),
        )?;
        let subagents = Subagents::new(ChildConfig {
            additional_directories: Vec::new(),
            root: root.clone(),
            model: model.clone(),
            provider,
            reasoning_effort,
            openrouter_api_key: openrouter_api_key.clone(),
            configured_mcp_config: None,
            configured_mcp_config_inherited: false,
            legacy_mcp_config: true,
            mcp_config: None,
            credential_storage: credential_storage.clone(),
            telemetry: Default::default(),
            harnesses: AcpHarnesses::default(),
            default_harness: BUILTIN_HARNESS.into(),
            parent_id: None,
            parent_name: None,
            tree_slots: None,
            inspection_only: false,
            prompt_cache_key: None,
            ahp_parent_event: None,
        });
        Ok(Arc::new(Self {
            ask_user_enabled: true,
            fork_subagents: false,
            eval: None,
            root,
            adapter,
            provider,
            model,
            model_override: false,
            mode_overrides: Default::default(),
            mode_defaults: Default::default(),
            reasoning_effort,
            credential_storage,
            openrouter_api_key,
            ambient_openrouter_api_key: std::env::var_os("OPENROUTER_API_KEY")
                .is_some_and(|value| !value.is_empty()),
            telemetry: Default::default(),
            base_depth: 0,
            structured_completion: false,
            subagents,
            session: Mutex::new(SessionSelection::default()),
            hook_parent_event: Mutex::new(None),
            mcp: crate::tools::mcp::empty(),
            eager_mcp_initialization: true,
            plugin_runtime: None,
            dynamic_skill_tool: None,
            skills,
            skill_poll_interval: Duration::from_secs(60),
            catalog: catalog::Catalog::default(),
            skill_scan: tokio::sync::Mutex::new(SkillScanCache::default()),
            skill_package_roots: Vec::new(),
            skill_directories: Vec::new(),
            hooks: None,
            hooks_enabled: false,
            compaction: Default::default(),
            titles: Default::default(),
        }))
    }

    /// Selects the persistent session used by the first ACP session. Later ACP
    /// sessions receive fresh persisted ids.
    pub fn with_session(
        root: impl AsRef<Path>,
        model: impl Into<String>,
        session: SessionRequest,
    ) -> Result<Arc<Self>, String> {
        Self::with_session_and_provider(root, model, ProviderKind::default(), session)
    }

    pub fn with_session_and_provider(
        root: impl AsRef<Path>,
        model: impl Into<String>,
        provider: ProviderKind,
        session: SessionRequest,
    ) -> Result<Arc<Self>, String> {
        Self::with_session_provider_and_credentials(
            root,
            model,
            provider,
            session,
            Default::default(),
        )
    }

    pub fn with_session_provider_and_credentials(
        root: impl AsRef<Path>,
        model: impl Into<String>,
        provider: ProviderKind,
        session: SessionRequest,
        credential_storage: crate::credentials::CredentialStorage,
    ) -> Result<Arc<Self>, String> {
        Self::with_session_provider_credentials_and_effort(
            root,
            model,
            provider,
            session,
            credential_storage,
            None,
        )
    }

    pub fn with_session_provider_credentials_and_effort(
        root: impl AsRef<Path>,
        model: impl Into<String>,
        provider: ProviderKind,
        session: SessionRequest,
        credential_storage: crate::credentials::CredentialStorage,
        reasoning_effort: Option<crate::provider::ReasoningEffort>,
    ) -> Result<Arc<Self>, String> {
        Self::with_session_provider_credentials_effort_and_openrouter_key(
            root,
            model,
            provider,
            session,
            credential_storage,
            reasoning_effort,
            None,
        )
    }

    #[doc(hidden)]
    pub fn with_session_provider_credentials_effort_and_openrouter_key(
        root: impl AsRef<Path>,
        model: impl Into<String>,
        provider: ProviderKind,
        session: SessionRequest,
        credential_storage: crate::credentials::CredentialStorage,
        reasoning_effort: Option<crate::provider::ReasoningEffort>,
        openrouter_api_key: Option<crate::provider::OpenRouterApiKey>,
    ) -> Result<Arc<Self>, String> {
        let mut runtime = Arc::try_unwrap(
            Self::new_with_provider_credentials_effort_and_openrouter_key(
                root,
                model,
                provider,
                credential_storage,
                reasoning_effort,
                openrouter_api_key,
            )?,
        )
        .map_err(|_| "could not configure runtime session".to_string())?;
        runtime
            .session
            .get_mut()
            .map_err(|_| "could not configure poisoned runtime session".to_string())?
            .configured = Some(session);
        Ok(Arc::new(runtime))
    }

    /// Sets the inherited nesting depth for an ACP subprocess.
    /// Names the parent's `tool.before` event that started this subagent
    /// process, for its first new session's `session.start`.
    pub fn with_hook_parent_event(
        runtime: Arc<Self>,
        event: Option<String>,
    ) -> Result<Arc<Self>, String> {
        let mut runtime = Arc::try_unwrap(runtime).map_err(|_| {
            "could not configure the hook parent event after the runtime was shared".to_string()
        })?;
        runtime.hook_parent_event = Mutex::new(event);
        Ok(Arc::new(runtime))
    }

    pub fn with_execution_modes(
        runtime: Arc<Self>,
        modes: crate::ExecutionModes,
        overrides: crate::ExecutionModeOverrides,
    ) -> Result<Arc<Self>, String> {
        let mut runtime = Arc::try_unwrap(runtime)
            .map_err(|_| "cannot configure execution modes after sharing the runtime")?;
        runtime.mode_overrides = overrides;
        runtime.mode_defaults = modes;
        runtime
            .adapter
            .select_execution_modes(overrides.apply(modes))?;
        Ok(Arc::new(runtime))
    }

    fn configure_session_modes(
        &self,
        adapter: &SelectableAdapter,
        saved: Option<crate::ExecutionModes>,
        resume: bool,
    ) -> Result<(), String> {
        if resume {
            adapter
                .restore_execution_modes(saved.unwrap_or(self.mode_defaults), self.mode_overrides)
        } else {
            adapter.select_execution_modes(self.adapter.execution_modes()?)
        }
    }

    pub fn with_depth(runtime: Arc<Self>, depth: usize) -> Result<Arc<Self>, String> {
        let mut runtime = Arc::try_unwrap(runtime)
            .map_err(|_| "could not configure runtime depth after it was shared".to_string())?;
        runtime.base_depth = depth;
        Ok(Arc::new(runtime))
    }

    /// Keep client-initiated ACP prompts active through background tools and follow-up turns.
    pub fn with_structured_completion(
        runtime: Arc<Self>,
        enabled: bool,
    ) -> Result<Arc<Self>, String> {
        let mut runtime = Arc::try_unwrap(runtime).map_err(|_| {
            "could not configure structured completion after runtime was shared".to_string()
        })?;
        runtime.structured_completion = enabled;
        Ok(Arc::new(runtime))
    }

    pub(crate) fn structured_completion(&self) -> bool {
        self.base_depth > 0 || self.structured_completion
    }

    /// Configures workload inference before publishing the runtime.
    pub fn with_inference_providers(
        mut runtime: Arc<Self>,
        configs: std::collections::BTreeMap<String, crate::provider::inference::Config>,
    ) -> Result<Arc<Self>, String> {
        let instances = crate::provider::inference::Instances::new(configs)?;
        let inner = Arc::get_mut(&mut runtime).ok_or("runtime already shared")?;
        inner.adapter = inner.adapter.clone().with_inference(instances);
        Ok(runtime)
    }

    pub fn with_skill_poll_interval(
        runtime: Arc<Self>,
        interval: Duration,
    ) -> Result<Arc<Self>, String> {
        if tokio::time::Instant::now().checked_add(interval).is_none() {
            return Err("skill polling interval is too large".to_string());
        }
        let mut runtime = Arc::try_unwrap(runtime).map_err(|_| {
            "could not configure skill polling after runtime was shared".to_string()
        })?;
        runtime.skill_poll_interval = interval;
        Ok(Arc::new(runtime))
    }

    pub(crate) fn skill_poll_interval(&self) -> Duration {
        self.skill_poll_interval
    }

    /// Configures compaction before publishing the runtime to any sessions.
    /// Makes the configured model replace a resumed session's recorded model.
    pub fn with_model_override(
        runtime: Arc<Self>,
        model_override: bool,
    ) -> Result<Arc<Self>, String> {
        let mut runtime = Arc::try_unwrap(runtime)
            .map_err(|_| "could not configure model after runtime was shared".to_string())?;
        runtime.model_override = model_override;
        Ok(Arc::new(runtime))
    }

    async fn restored_model(&self, recorded: Option<&str>) -> Result<RestoredModel, String> {
        let configured = ModelSelection::new(self.provider, self.model.clone());
        let (selection, fallback) = match recorded {
            Some(recorded) if !self.model_override && recorded != configured.id() => {
                match ModelSelection::from_id(recorded) {
                    Ok(selection) if self.adapter.can_restore(&selection).await => {
                        (selection, None)
                    }
                    _ => {
                        let notice = format!(
                            "session model {recorded} is unavailable; using {}",
                            configured.id()
                        );
                        tracing::warn!("{notice}");
                        (configured, Some(notice))
                    }
                }
            }
            _ => (configured, None),
        };
        Ok(RestoredModel {
            selection,
            fallback,
            unattributed_usage_applies: recorded.is_none() && !self.model_override,
        })
    }

    pub fn with_titles(runtime: Arc<Self>, titles: TitleConfig) -> Result<Arc<Self>, String> {
        let mut runtime = Arc::try_unwrap(runtime)
            .map_err(|_| "could not configure titles after runtime was shared".to_string())?;
        runtime.titles = titles;
        Ok(Arc::new(runtime))
    }

    pub fn with_compaction(
        runtime: Arc<Self>,
        policy: crate::compaction::policy::CompactionConfig,
    ) -> Result<Arc<Self>, String> {
        policy.validate()?;
        let mut runtime = Arc::try_unwrap(runtime)
            .map_err(|_| "could not configure compaction after runtime was shared".to_string())?;
        runtime.compaction = policy;
        Ok(Arc::new(runtime))
    }

    async fn compactor(
        self: &Arc<Self>,
        adapter: SelectableAdapter,
        persistence: Option<crate::session::SessionObserver>,
        owner_session: String,
        subagents: &Subagents,
        activity: Option<crate::protocols::acp::activity::SessionActivity>,
    ) -> Result<crate::compaction::AutomaticCompactor, String> {
        let prepare = self.base_depth == 0 && persistence.is_some();
        let compactor_session = if persistence.is_some() {
            format!("compaction-{}", crate::session::new_id())
        } else {
            format!("compaction-{owner_session}")
        };
        let compactor = crate::compaction::automatic_in(
            crate::protocols::acp::usage::Adapter {
                inner: adapter.compaction_adapter(),
                accounting: activity
                    .map(crate::protocols::acp::usage::Accounting::Compaction)
                    .unwrap_or(crate::protocols::acp::usage::Accounting::Disabled),
            },
            self.agentkit_telemetry(),
            persistence,
            compactor_session,
            owner_session.clone(),
            self.hooks.clone(),
            (
                self.compaction,
                crate::managed_files::FileStore::new(&self.root),
            ),
        )?
        .with_discovery(
            adapter.clone(),
            subagents.discovery_config(&owner_session),
            self.base_depth(),
        );
        if !prepare {
            return Ok(compactor);
        }
        let live = adapter.clone();
        let telemetry = self.agentkit_telemetry();
        let policy = self.compaction;
        Ok(compactor.with_preparation(
            owner_session.clone(),
            move || {
                let (frozen, revision) = adapter.compaction_snapshot()?;
                let strategy = crate::compaction::strategy(
                    frozen,
                    telemetry,
                    format!("precompaction-{}", crate::session::new_id()),
                    owner_session.clone(),
                    None,
                    policy,
                    None,
                );
                Ok((strategy, revision))
            },
            move || live.selection_revision(),
        ))
    }

    /// Loads agent hook registrations from the global and project `.agents` directories.
    pub fn with_hooks(runtime: Arc<Self>) -> Result<Arc<Self>, String> {
        let mut runtime = Arc::try_unwrap(runtime)
            .map_err(|_| "could not configure agent hooks after runtime was shared".to_string())?;
        runtime.hooks = crate::ahp::Hooks::load(&runtime.root, &runtime.credential_storage);
        runtime.hooks_enabled = true;
        Ok(Arc::new(runtime))
    }

    /// Controls native user questions before publishing the runtime to sessions.
    /// ACP client form capability is still required when enabled.
    pub fn with_ask_user(runtime: Arc<Self>, enabled: bool) -> Result<Arc<Self>, String> {
        let mut runtime = Arc::try_unwrap(runtime).map_err(|_| {
            "could not configure user questions after runtime was shared".to_string()
        })?;
        runtime.ask_user_enabled = enabled;
        Ok(Arc::new(runtime))
    }

    /// Offers the `fork` tool to the native agent. Off by default.
    pub fn with_fork_subagents(runtime: Arc<Self>, enabled: bool) -> Result<Arc<Self>, String> {
        let mut runtime = Arc::try_unwrap(runtime)
            .map_err(|_| "could not configure forks after runtime was shared".to_string())?;
        runtime.fork_subagents = enabled;
        Ok(Arc::new(runtime))
    }

    fn user_question_tools(
        &self,
        ask_user: Option<crate::tools::ask_user::AskUserTool>,
    ) -> agentkit_tools_core::ToolRegistry {
        let mut questions = agentkit_tools_core::ToolRegistry::new();
        if let Some(ask_user) = ask_user.filter(|_| self.ask_user_enabled) {
            questions = questions.with(Observed::new(ask_user));
        }
        if let Some(hooks) = &self.hooks {
            crate::ahp::hooked_tools(questions, hooks)
        } else {
            questions
        }
    }

    /// Enables evaluation only after explicit user opt-in and credential resolution.
    pub fn with_eval(runtime: Arc<Self>, enabled: bool) -> Result<Arc<Self>, String> {
        let mut runtime = Arc::try_unwrap(runtime)
            .map_err(|_| "could not configure evaluation after runtime was shared".to_string())?;
        runtime.eval = if crate::tools::EvalTool::available(enabled, &runtime.credential_storage) {
            Some(crate::tools::EvalTool::new(
                runtime.credential_storage.clone(),
            ))
        } else {
            None
        };
        Ok(Arc::new(runtime))
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn hooks(&self) -> Option<&crate::ahp::Hooks> {
        self.hooks.as_deref()
    }

    pub(crate) fn supports_terminal_authentication(&self, provider: ProviderKind) -> bool {
        self.adapter.inference().get(provider).is_none()
            && self.credential_storage.is_persistent()
            && (provider != ProviderKind::OpenRouter
                || (self.openrouter_api_key.is_none() && !self.ambient_openrouter_api_key))
    }

    pub(crate) fn supports_logout_authentication(&self) -> bool {
        self.supports_terminal_authentication(ProviderKind::OpenRouter)
    }

    /// Whether logging out of every provider would end Kit's access. A
    /// subscription proxy authenticates through its own command, so clearing
    /// Kit's credential store would not; signing in to other providers is
    /// unaffected.
    pub(crate) fn supports_global_logout(&self) -> bool {
        self.supports_logout_authentication()
            && self
                .adapter
                .inference()
                .get(ProviderKind::OpenAiSubscription)
                .is_none()
    }

    pub(crate) fn logout_authentication(&self) -> Result<(), LogoutAuthenticationError> {
        if !self.supports_global_logout() {
            return Err(LogoutAuthenticationError::CredentialStateUnchanged(
                "authentication cannot be logged out while credentials are ephemeral or explicitly configured"
                    .into(),
            ));
        }
        let failures = [
            ProviderKind::OpenAiSubscription,
            ProviderKind::OpenRouter,
            ProviderKind::Speakeasy,
            ProviderKind::Anthropic,
            ProviderKind::Gemini,
        ]
        .into_iter()
        .filter_map(|provider| {
            crate::provider::execute_provider_logout(provider, &self.credential_storage, true, None)
                .err()
        })
        .collect::<Vec<_>>();
        if failures.is_empty() {
            Ok(())
        } else {
            Err(LogoutAuthenticationError::CredentialStateMayHaveChanged(
                format!(
                    "could not remove all provider credentials: {}",
                    failures.join("; ")
                ),
            ))
        }
    }

    /// Sets private immediate-parent context inherited by this runtime's direct children.
    pub fn with_subagent_parent_context(
        runtime: Arc<Self>,
        parent: Option<(String, String)>,
    ) -> Result<Arc<Self>, String> {
        let mut runtime = Arc::try_unwrap(runtime).map_err(|_| {
            "could not configure subagent parent context after runtime was shared".to_string()
        })?;
        let mut config = runtime.subagents.child_config();
        (config.parent_id, config.parent_name) = match parent {
            Some((id, name)) => (Some(id), Some(name)),
            None => (None, None),
        };
        runtime.subagents = Subagents::new(config);
        Ok(Arc::new(runtime))
    }

    /// Configures the trusted named ACP harnesses used by nested agents.
    pub fn with_acp_harnesses(
        runtime: Arc<Self>,
        harnesses: AcpHarnesses,
        default_harness: String,
    ) -> Result<Arc<Self>, String> {
        if !harnesses.contains(&default_harness) {
            return Err(format!("unknown subagent ACP harness {default_harness:?}"));
        }
        let mut runtime = Arc::try_unwrap(runtime).map_err(|_| {
            "could not configure ACP harnesses after runtime was shared".to_string()
        })?;
        let previous = runtime.subagents.child_config();
        runtime.subagents = Subagents::new(ChildConfig {
            harnesses,
            default_harness,
            ..previous
        });
        Ok(Arc::new(runtime))
    }

    /// Propagates the host-resolved telemetry settings to nested Kit children.
    pub fn with_telemetry(
        runtime: Arc<Self>,
        telemetry: crate::telemetry::Settings,
    ) -> Result<Arc<Self>, String> {
        let config = telemetry.agentkit_config()?;
        let mut runtime = Arc::try_unwrap(runtime)
            .map_err(|_| "could not configure telemetry after runtime was shared".to_string())?;
        runtime.telemetry = config;
        let previous = runtime.subagents.child_config();
        runtime.subagents = Subagents::new(ChildConfig {
            telemetry,
            ..previous
        });
        Ok(Arc::new(runtime))
    }

    /// Adds validated Agent Plugin skills to the existing project and user catalog.
    pub fn with_plugin_skills(
        runtime: Arc<Self>,
        package_roots: Vec<PathBuf>,
        skill_directories: Vec<PathBuf>,
    ) -> Result<Arc<Self>, String> {
        if package_roots.is_empty() {
            return Ok(runtime);
        }
        let mut runtime = Arc::try_unwrap(runtime)
            .map_err(|_| "could not configure plugins after runtime was shared".to_string())?;
        runtime.skills = build_skill_tools(&runtime.root, &package_roots, &skill_directories);
        runtime.skill_package_roots = package_roots;
        runtime.skill_directories = skill_directories;
        Ok(Arc::new(runtime))
    }

    /// Installs a live Agent Plugin generation shared by MCP and skill tools.
    pub fn with_plugin_runtime(
        runtime: Arc<Self>,
        plugins: Option<crate::plugins::PluginRuntime>,
    ) -> Result<Arc<Self>, String> {
        let Some(plugins) = plugins else {
            return Ok(runtime);
        };
        let snapshot = plugins.snapshot();
        let initial_tool =
            if runtime.skill_package_roots.is_empty() && runtime.skill_directories.is_empty() {
                runtime.skills.tool_registry().get(&ToolName::new("skill"))
            } else {
                None
            };
        let dynamic_skill_tool: Arc<dyn Tool> = Arc::new(DynamicSkillTool::new_with_base(
            runtime.root.clone(),
            plugins.clone(),
            initial_tool,
        )?);
        let mut runtime = Arc::try_unwrap(runtime)
            .map_err(|_| "could not configure plugins after runtime was shared".to_string())?;
        if !snapshot.package_roots.is_empty()
            || !snapshot.skill_directories.is_empty()
            || !runtime.skill_package_roots.is_empty()
            || !runtime.skill_directories.is_empty()
        {
            runtime.skills = build_skill_tools(
                &runtime.root,
                &snapshot.package_roots,
                &snapshot.skill_directories,
            );
        }
        runtime.skill_package_roots = snapshot.package_roots.clone();
        runtime.skill_directories = snapshot.skill_directories.clone();
        runtime.plugin_runtime = Some(plugins);
        runtime.dynamic_skill_tool = Some(dynamic_skill_tool);
        Ok(Arc::new(runtime))
    }

    /// Defer base MCP connections until discovery or invocation. Call before
    /// installing MCP sources. CLI entrypoints use this mode; library callers
    /// retain background initialization by default.
    pub fn with_lazy_mcp_initialization(runtime: Arc<Self>) -> Result<Arc<Self>, String> {
        let mut runtime = Arc::try_unwrap(runtime)
            .map_err(|_| "could not configure MCP after runtime was shared".to_string())?;
        runtime.eager_mcp_initialization = false;
        Ok(Arc::new(runtime))
    }

    /// Preserves the original single-file behavior. `path` is the explicit MCP
    /// source and project-local configuration is not discovered.
    pub async fn with_mcp_config(
        runtime: Arc<Self>,
        path: Option<&Path>,
        plugin_mcps: Vec<crate::plugins::ResolvedPluginMcp>,
        interactive_oauth_enabled: bool,
        credential_storage: crate::tools::mcp::CredentialStorage,
    ) -> Result<Arc<Self>, String> {
        if path.is_none() && plugin_mcps.is_empty() && runtime.plugin_runtime.is_none() {
            return Ok(runtime);
        }
        let sources = path
            .map(|path| crate::tools::mcp::ConfigSource::required(path.to_path_buf()))
            .into_iter()
            .collect();
        Self::install_mcp(
            runtime,
            McpInstallSources {
                sources,
                configured_path: None,
                explicit_path: path.map(Path::to_path_buf),
                legacy: true,
                configured_inherited: false,
            },
            plugin_mcps,
            interactive_oauth_enabled,
            credential_storage,
        )
        .await
    }

    /// Registers plugin MCP servers and ordered configured, project-local, and
    /// explicit MCP files, then starts connecting all servers in the background.
    pub async fn with_mcp_sources(
        runtime: Arc<Self>,
        configured_path: Option<&Path>,
        explicit_path: Option<&Path>,
        plugin_mcps: Vec<crate::plugins::ResolvedPluginMcp>,
        interactive_oauth_enabled: bool,
        credential_storage: crate::tools::mcp::CredentialStorage,
    ) -> Result<Arc<Self>, String> {
        let launch_cwd = std::env::current_dir().map_err(|error| {
            format!("could not resolve MCP paths from launch directory: {error}")
        })?;
        Self::with_mcp_sources_from_cwd(
            runtime,
            configured_path,
            explicit_path,
            &launch_cwd,
            plugin_mcps,
            interactive_oauth_enabled,
            credential_storage,
        )
        .await
    }

    async fn with_mcp_sources_from_cwd(
        runtime: Arc<Self>,
        configured_path: Option<&Path>,
        explicit_path: Option<&Path>,
        launch_cwd: &Path,
        plugin_mcps: Vec<crate::plugins::ResolvedPluginMcp>,
        interactive_oauth_enabled: bool,
        credential_storage: crate::tools::mcp::CredentialStorage,
    ) -> Result<Arc<Self>, String> {
        let resolve = |path: &Path| {
            if path.is_absolute() {
                path.to_path_buf()
            } else {
                launch_cwd.join(path)
            }
        };
        let configured_path = configured_path.map(resolve);
        let explicit_path = explicit_path.map(resolve);
        let mut sources = Vec::new();
        if let Some(path) = &configured_path {
            sources.push(crate::tools::mcp::ConfigSource::required(path.clone()));
        }
        sources.push(crate::tools::mcp::ConfigSource::optional_project(
            runtime.root.join(".mcp.json"),
            runtime.root.clone(),
        ));
        if let Some(path) = &explicit_path {
            sources.push(crate::tools::mcp::ConfigSource::required(path.clone()));
        }
        Self::install_mcp(
            runtime,
            McpInstallSources {
                sources,
                configured_path,
                explicit_path,
                legacy: false,
                configured_inherited: true,
            },
            plugin_mcps,
            interactive_oauth_enabled,
            credential_storage,
        )
        .await
    }

    async fn install_mcp(
        runtime: Arc<Self>,
        install: McpInstallSources,
        plugin_mcps: Vec<crate::plugins::ResolvedPluginMcp>,
        interactive_oauth_enabled: bool,
        credential_storage: crate::tools::mcp::CredentialStorage,
    ) -> Result<Arc<Self>, String> {
        let mcp = match (
            runtime.plugin_runtime.clone(),
            runtime.eager_mcp_initialization,
        ) {
            (Some(plugins), true) => {
                crate::tools::mcp::connect_dynamic(
                    install.sources,
                    plugins,
                    interactive_oauth_enabled,
                    credential_storage.clone(),
                )
                .await?
            }
            (None, true) => {
                crate::tools::mcp::connect(
                    install.sources,
                    &plugin_mcps,
                    interactive_oauth_enabled,
                    credential_storage.clone(),
                )
                .await?
            }
            (Some(plugins), false) => {
                crate::tools::mcp::connect_dynamic_with_initialization(
                    install.sources,
                    plugins,
                    interactive_oauth_enabled,
                    credential_storage.clone(),
                    false,
                )
                .await?
            }
            (None, false) => {
                crate::tools::mcp::connect_with_initialization(
                    install.sources,
                    &plugin_mcps,
                    interactive_oauth_enabled,
                    credential_storage.clone(),
                    false,
                )
                .await?
            }
        };
        let mut runtime = Arc::try_unwrap(runtime)
            .map_err(|_| "could not configure MCP after runtime was shared".to_string())?;
        runtime.mcp = mcp;
        runtime.credential_storage = credential_storage.clone();
        let previous = runtime.subagents.child_config();
        runtime.subagents = Subagents::new(ChildConfig {
            additional_directories: Vec::new(),
            root: runtime.root.clone(),
            model: runtime.model.clone(),
            provider: runtime.provider,
            reasoning_effort: runtime.reasoning_effort,
            openrouter_api_key: runtime.openrouter_api_key.clone(),
            configured_mcp_config: install.configured_path,
            configured_mcp_config_inherited: install.configured_inherited,
            legacy_mcp_config: install.legacy,
            mcp_config: install.explicit_path,
            credential_storage,
            telemetry: previous.telemetry,
            harnesses: previous.harnesses,
            default_harness: previous.default_harness,
            parent_id: previous.parent_id,
            parent_name: previous.parent_name,
            tree_slots: None,
            inspection_only: false,
            prompt_cache_key: None,
            ahp_parent_event: None,
        });
        Ok(Arc::new(runtime))
    }

    /// Additional roots are project context, not a filesystem allowlist. The
    /// primary root continues to own cwd, configuration, and durable identity.
    pub(crate) fn additional_directories(
        &self,
        requested: &[PathBuf],
    ) -> Result<Vec<PathBuf>, AcpRuntimeError> {
        let mut directories = Vec::new();
        for path in requested {
            if !path.is_absolute() {
                return Err(AcpRuntimeError::Loop(
                    "additional directories must be absolute".into(),
                ));
            }
            let path = crate::resilient_fs::canonicalize(path).map_err(|error| {
                AcpRuntimeError::Loop(format!("invalid additional directories: {error}"))
            })?;
            if !crate::resilient_fs::best_effort_global()
                .metadata(&path)
                .map_err(|error| AcpRuntimeError::Loop(error.to_string()))?
                .is_dir()
            {
                return Err(AcpRuntimeError::Loop(
                    "additional directories must be directories".into(),
                ));
            }
            if path != self.root && !directories.contains(&path) {
                directories.push(path);
            }
        }
        Ok(directories)
    }

    /// ACP requests select a workspace, not a new process working directory.
    /// The server retains selection/rollback ownership; this private runtime
    /// owns all workspace-sensitive services used by the attached actor.
    pub(crate) async fn for_workspace(
        self: &Arc<Self>,
        cwd: &Path,
    ) -> Result<Arc<Self>, AcpRuntimeError> {
        let root = Self::workspace_root_async(cwd).await?;
        if root == self.root {
            return Ok(Arc::clone(self));
        }
        let plugins = match &self.plugin_runtime {
            Some(plugins) => Some(
                plugins
                    .for_workspace(&root)
                    .await
                    .map_err(AcpRuntimeError::Loop)?,
            ),
            None => None,
        };
        let mcp = self
            .mcp
            .for_workspace(&root, plugins.clone())
            .await
            .map_err(AcpRuntimeError::Loop)?;
        let setup_root = root.clone();
        let setup_plugins = plugins.clone();
        let fallback_package_roots = self.skill_package_roots.clone();
        let fallback_skill_directories = self.skill_directories.clone();
        let hooks_enabled = self.hooks_enabled;
        let credential_storage = self.credential_storage.clone();
        let (skills, skill_package_roots, skill_directories, dynamic_skill_tool, hooks) =
            tokio::task::spawn_blocking(move || -> Result<_, String> {
                let (package_roots, skill_directories, dynamic_skill_tool, skills) =
                    if let Some(plugins) = setup_plugins {
                        let snapshot = plugins.snapshot();
                        let package_roots = snapshot.package_roots.clone();
                        let skill_directories = snapshot.skill_directories.clone();
                        let skills =
                            build_skill_tools(&setup_root, &package_roots, &skill_directories);
                        let initial_tool =
                            if package_roots.is_empty() && skill_directories.is_empty() {
                                skills.tool_registry().get(&ToolName::new("skill"))
                            } else {
                                None
                            };
                        let dynamic_skill_tool: Arc<dyn Tool> =
                            Arc::new(DynamicSkillTool::new_with_base(
                                setup_root.clone(),
                                plugins,
                                initial_tool,
                            )?);
                        (
                            package_roots,
                            skill_directories,
                            Some(dynamic_skill_tool),
                            skills,
                        )
                    } else {
                        let skills = build_skill_tools(
                            &setup_root,
                            &fallback_package_roots,
                            &fallback_skill_directories,
                        );
                        (
                            fallback_package_roots,
                            fallback_skill_directories,
                            None,
                            skills,
                        )
                    };
                let hooks = if hooks_enabled {
                    crate::ahp::Hooks::load(&setup_root, &credential_storage)
                } else {
                    None
                };
                Ok((
                    skills,
                    package_roots,
                    skill_directories,
                    dynamic_skill_tool,
                    hooks,
                ))
            })
            .await
            .map_err(|error| {
                AcpRuntimeError::Loop(format!("workspace runtime setup failed: {error}"))
            })?
            .map_err(AcpRuntimeError::Loop)?;
        let runtime = Self {
            ask_user_enabled: self.ask_user_enabled,
            fork_subagents: self.fork_subagents,
            eval: self.eval.clone(),
            root: root.clone(),
            adapter: self.adapter.clone(),
            provider: self.provider,
            model: self.model.clone(),
            model_override: self.model_override,
            mode_overrides: self.mode_overrides,
            mode_defaults: self.mode_defaults,
            reasoning_effort: self.reasoning_effort,
            credential_storage: self.credential_storage.clone(),
            openrouter_api_key: self.openrouter_api_key.clone(),
            ambient_openrouter_api_key: self.ambient_openrouter_api_key,
            telemetry: self.telemetry,
            base_depth: self.base_depth,
            structured_completion: self.structured_completion,
            subagents: Subagents::new(self.subagents.child_config().with_root(root.clone())),
            session: Mutex::new(SessionSelection::default()),
            hook_parent_event: Mutex::new(None),
            mcp,
            eager_mcp_initialization: self.eager_mcp_initialization,
            plugin_runtime: plugins,
            dynamic_skill_tool,
            skills,
            skill_poll_interval: self.skill_poll_interval,
            catalog: catalog::Catalog::default(),
            skill_scan: tokio::sync::Mutex::new(SkillScanCache::default()),
            skill_package_roots,
            skill_directories,
            hooks,
            hooks_enabled: self.hooks_enabled,
            compaction: self.compaction,
            titles: self.titles,
        };
        Ok(Arc::new(runtime))
    }

    pub(crate) async fn workspace_root_async(cwd: &Path) -> Result<PathBuf, AcpRuntimeError> {
        if cwd.to_str().is_none() {
            return Err(AcpRuntimeError::Sdk(
                "session cwd is not valid UTF-8".into(),
            ));
        }
        if !cwd.is_absolute() {
            return Err(AcpRuntimeError::Loop("session cwd must be absolute".into()));
        }
        let cwd = cwd.to_path_buf();
        tokio::task::spawn_blocking(move || Self::workspace_root(&cwd))
            .await
            .map_err(|error| {
                AcpRuntimeError::Loop(format!("workspace path validation failed: {error}"))
            })?
    }

    pub(crate) fn workspace_root(cwd: &Path) -> Result<PathBuf, AcpRuntimeError> {
        if cwd.to_str().is_none() {
            return Err(AcpRuntimeError::Sdk(
                "session cwd is not valid UTF-8".into(),
            ));
        }
        if !cwd.is_absolute() {
            return Err(AcpRuntimeError::Loop("session cwd must be absolute".into()));
        }
        let root = crate::resilient_fs::canonicalize(cwd)
            .map_err(|error| AcpRuntimeError::Loop(format!("invalid session cwd: {error}")))?;
        if !crate::resilient_fs::best_effort_global()
            .metadata(&root)
            .map_err(|error| AcpRuntimeError::Loop(format!("invalid session cwd: {error}")))?
            .is_dir()
        {
            return Err(AcpRuntimeError::Loop(
                "session cwd must be a directory".into(),
            ));
        }
        Ok(root)
    }

    pub(crate) async fn session_mcp(
        &self,
        servers: Vec<agentkit_acp::McpServer>,
        cwd: &Path,
    ) -> Result<crate::tools::mcp::McpRuntime, AcpRuntimeError> {
        let cwd_owned = cwd.to_path_buf();
        let cwd =
            tokio::task::spawn_blocking(move || crate::resilient_fs::canonicalize(&cwd_owned))
                .await
                .map_err(|error| {
                    AcpRuntimeError::Loop(format!("workspace canonicalize failed: {error}"))
                })?
                .map_err(|error| AcpRuntimeError::Loop(error.to_string()))?;
        if cwd != self.root {
            return Err(AcpRuntimeError::Loop(format!(
                "this Kit runtime is fixed to {}",
                self.root.display()
            )));
        }
        if servers.is_empty() {
            return Ok(self.mcp.clone());
        }
        self.mcp
            .with_session_servers(servers, &cwd)
            .await
            .map_err(AcpRuntimeError::Loop)
    }

    pub(crate) async fn isolated_session_mcp(
        &self,
        servers: Vec<agentkit_acp::McpServer>,
        cwd: &Path,
    ) -> Result<crate::tools::mcp::McpRuntime, AcpRuntimeError> {
        let cwd_owned = cwd.to_path_buf();
        let cwd =
            tokio::task::spawn_blocking(move || crate::resilient_fs::canonicalize(&cwd_owned))
                .await
                .map_err(|error| {
                    AcpRuntimeError::Loop(format!("workspace canonicalize failed: {error}"))
                })?
                .map_err(|error| AcpRuntimeError::Loop(error.to_string()))?;
        if cwd != self.root {
            return Err(AcpRuntimeError::Loop(format!(
                "this Kit runtime is fixed to {}",
                self.root.display()
            )));
        }
        self.mcp
            .with_session_servers(servers, &cwd)
            .await
            .map_err(AcpRuntimeError::Loop)
    }

    /// Returns the depth inherited by this runtime process.
    pub const fn base_depth(&self) -> usize {
        self.base_depth
    }

    fn agentkit_telemetry(&self) -> agentkit_loop::TelemetryConfig {
        self.telemetry
    }

    pub fn compose(self: &Arc<Self>, depth: usize) -> ComposeOnly {
        self.compose_with(depth, self.subagents.fresh())
    }

    fn current_skill_paths(&self) -> (Vec<PathBuf>, Vec<PathBuf>) {
        self.plugin_runtime.as_ref().map_or_else(
            || {
                (
                    self.skill_package_roots.clone(),
                    self.skill_directories.clone(),
                )
            },
            |plugins| {
                let snapshot = plugins.snapshot();
                (
                    snapshot.package_roots.clone(),
                    snapshot.skill_directories.clone(),
                )
            },
        )
    }

    fn fresh_skills(&self) -> Arc<SkillRegistry> {
        let (package_roots, skill_directories) = self.current_skill_paths();
        build_skill_tools(&self.root, &package_roots, &skill_directories)
    }

    // The scan gate serializes prompt and polling refreshes. The complete cache is
    // committed only after a successful scan; cancellation leaves the previous
    // snapshot intact. No caller acquires this gate while holding a plugin lease.
    pub(crate) async fn polled_skills(&self) -> Result<Arc<[Skill]>, String> {
        self.scan_local_catalog(false).await
    }

    async fn scan_local_catalog(&self, dirty: bool) -> Result<Arc<[Skill]>, String> {
        let mut cache = self.skill_scan.lock().await;
        if !dirty
            && let Some((scanned, skills)) = &cache.polled
            && (self.skill_poll_interval.is_zero() || scanned.elapsed() < self.skill_poll_interval)
        {
            return Ok(Arc::clone(skills));
        }
        let cached_local = cache.local_snapshot.clone();
        let (current, next_local, next_merged) = self
            .scan_skills(dirty, cached_local, cache.merged.as_ref())
            .await?;
        cache.polled = Some((tokio::time::Instant::now(), Arc::clone(&current.skills)));
        cache.local_snapshot = next_local;
        cache.merged = next_merged;
        let _ = self.catalog.publish(&current);
        Ok(current.skills)
    }

    pub(crate) async fn current_skills(&self) -> Result<CurrentSkills, String> {
        // Git and MCP admission must not own the local scan gate.
        if self.plugin_runtime.is_some() {
            self.mcp.refresh().await?;
        }
        let mut cache = self.skill_scan.lock().await;
        let cached_local = cache.local_snapshot.clone();
        let (mut current, next_local, next_merged) = self
            .scan_skills(true, cached_local, cache.merged.as_ref())
            .await?;
        cache.polled = Some((tokio::time::Instant::now(), Arc::clone(&current.skills)));
        cache.local_snapshot = next_local;
        cache.merged = next_merged;
        current.snapshot = Some(self.catalog.publish(&current));
        Ok(current)
    }

    #[cfg(unix)]
    async fn discover_local_skills(
        &self,
        cached: LocalSkillSnapshot,
        use_cache: bool,
    ) -> Result<(LocalSkills, LocalSkillSnapshot), String> {
        Self::discover_local_skills_in_roots(default_skill_roots(&self.root), cached, use_cache)
            .await
    }

    #[cfg(unix)]
    async fn discover_local_skills_in_roots(
        default_roots: Vec<PathBuf>,
        cached: LocalSkillSnapshot,
        use_cache: bool,
    ) -> Result<(LocalSkills, LocalSkillSnapshot), String> {
        enum Probe {
            Hit((Arc<SkillTreeSnapshot>, std::time::Instant, Arc<[Skill]>)),
            Miss {
                default_roots: Vec<PathBuf>,
                canonical_roots: Vec<PathBuf>,
                disk_ready: Vec<bool>,
                before: Option<SkillTreeSnapshot>,
            },
        }

        let probe = tokio::task::spawn_blocking(move || {
            let disk_ready = disk_ready_for_roots(&default_roots);
            let stable_before = std::time::SystemTime::now().checked_sub(SKILL_RACY_CLEAN_WINDOW);
            if use_cache
                && let Some(cutoff) = stable_before
                && let Some((snapshot, cached_at, skills)) = cached
                && cached_at.elapsed() < SKILL_STAT_CACHE_TTL
                && snapshot.validate(&default_roots, &disk_ready, cutoff)
            {
                return Probe::Hit((snapshot, cached_at, skills));
            }
            let before = stable_before
                .and_then(|cutoff| SkillTreeSnapshot::capture(&default_roots, &disk_ready, cutoff));
            let canonical_roots = match before.as_ref() {
                Some(snapshot) => snapshot.canonical_roots(),
                None => default_roots
                    .iter()
                    .map(|path| {
                        crate::resilient_fs::canonicalize(path).unwrap_or_else(|_| path.clone())
                    })
                    .collect(),
            };
            Probe::Miss {
                default_roots,
                canonical_roots,
                disk_ready,
                before,
            }
        })
        .await
        .map_err(|error| format!("skill discovery probe task failed: {error}"))?;

        match probe {
            Probe::Hit((snapshot, cached_at, skills)) => Ok((
                LocalSkills::Cached(Arc::clone(&skills)),
                Some((snapshot, cached_at, skills)),
            )),
            Probe::Miss {
                default_roots,
                canonical_roots,
                disk_ready,
                before,
            } => {
                let registry = build_skill_registry_with_canonical_defaults(
                    &default_roots,
                    &canonical_roots,
                    &[],
                    &[],
                    &disk_ready,
                )
                .discover_skills()
                .await;
                let skills: Vec<Skill> = registry.skills().into_iter().cloned().collect();
                let valid = if let Some(snapshot) = before {
                    let parsed_count = skills.len();
                    let parsed_locations: std::collections::HashSet<PathBuf> =
                        if parsed_count < snapshot.manifests.len() {
                            skills.iter().map(|skill| skill.location.clone()).collect()
                        } else {
                            std::collections::HashSet::new()
                        };
                    tokio::task::spawn_blocking(move || {
                        let manifests_readable = parsed_count >= snapshot.manifests.len()
                            || snapshot.manifests.iter().all(|manifest| {
                                parsed_locations.contains(&manifest.path)
                                    || std::fs::read_to_string(&manifest.path).is_ok()
                            });
                        let ok = manifests_readable
                            && std::time::SystemTime::now()
                                .checked_sub(SKILL_RACY_CLEAN_WINDOW)
                                .is_some_and(|after_cutoff| {
                                    let after_disk = disk_ready_for_roots(&default_roots);
                                    snapshot.validate(&default_roots, &after_disk, after_cutoff)
                                });
                        ok.then_some(snapshot)
                    })
                    .await
                    .map_err(|error| format!("skill discovery verify task failed: {error}"))?
                } else {
                    None
                };
                if let Some(snapshot) = valid {
                    let skills: Arc<[Skill]> = Arc::from(skills);
                    Ok((
                        LocalSkills::Cached(Arc::clone(&skills)),
                        Some((Arc::new(snapshot), std::time::Instant::now(), skills)),
                    ))
                } else {
                    Ok((LocalSkills::Uncached(skills), None))
                }
            }
        }
    }

    #[cfg(not(unix))]
    async fn discover_local_skills(
        &self,
        _cached: LocalSkillSnapshot,
        _use_cache: bool,
    ) -> Result<(LocalSkills, LocalSkillSnapshot), String> {
        let registry = build_skill_registry(&self.root, &[], &[])
            .discover_skills()
            .await;
        Ok((
            LocalSkills::Uncached(registry.skills().into_iter().cloned().collect()),
            (),
        ))
    }

    async fn scan_skills(
        &self,
        explicit: bool,
        cached_local: LocalSkillSnapshot,
        cached_merged: Option<&MergedSkillCache>,
    ) -> Result<(CurrentSkills, LocalSkillSnapshot, Option<MergedSkillCache>), String> {
        let (local_skills, next_local) =
            self.discover_local_skills(cached_local, !explicit).await?;
        let local_len = match &local_skills {
            LocalSkills::Cached(s) => s.len(),
            LocalSkills::Uncached(s) => s.len(),
        };
        // Hold the lease through publication. A prompt keeps it until insertion.
        let (generation, snapshot) = match &self.plugin_runtime {
            Some(plugins) => {
                let lease = plugins.generation_lease().await;
                let snapshot = plugins.snapshot();
                (Some(lease), Some(snapshot))
            }
            None => (None, None),
        };
        let (skills, next_merged) = match (local_skills, snapshot.clone()) {
            (LocalSkills::Cached(local), Some(snapshot)) if !snapshot.skills.is_empty() => {
                if let Some(cached) = cached_merged
                    && cached
                        .local
                        .upgrade()
                        .is_some_and(|prev| Arc::ptr_eq(&prev, &local))
                    && cached
                        .plugin_resolved
                        .upgrade()
                        .is_some_and(|prev| Arc::ptr_eq(&prev, &snapshot))
                {
                    let merged = Arc::clone(&cached.skills);
                    (
                        Arc::clone(&merged),
                        Some(MergedSkillCache {
                            local: Arc::downgrade(&local),
                            plugin_resolved: Arc::downgrade(&snapshot),
                            skills: merged,
                        }),
                    )
                } else {
                    let mut merged = local.to_vec();
                    let mut names = merged
                        .iter()
                        .map(|skill| skill.name.clone())
                        .collect::<BTreeSet<_>>();
                    for skill in &snapshot.skills {
                        if names.insert(skill.name.clone()) {
                            merged.push(skill.clone());
                        }
                    }
                    let merged: Arc<[Skill]> = Arc::from(merged);
                    (
                        Arc::clone(&merged),
                        Some(MergedSkillCache {
                            local: Arc::downgrade(&local),
                            plugin_resolved: Arc::downgrade(&snapshot),
                            skills: merged,
                        }),
                    )
                }
            }
            (LocalSkills::Uncached(mut local), Some(snapshot)) if !snapshot.skills.is_empty() => {
                let mut names = local
                    .iter()
                    .map(|skill| skill.name.clone())
                    .collect::<BTreeSet<_>>();
                for skill in &snapshot.skills {
                    if names.insert(skill.name.clone()) {
                        local.push(skill.clone());
                    }
                }
                (Arc::from(local), None)
            }
            (LocalSkills::Cached(local), _) => (local, None),
            (LocalSkills::Uncached(local), _) => (Arc::from(local), None),
        };
        Ok((
            CurrentSkills {
                skills,
                resolved: snapshot,
                snapshot: None,
                _generation: generation,
                local_len,
                _plugin_runtime: self.plugin_runtime.clone(),
            },
            next_local,
            next_merged,
        ))
    }

    fn compose_with(&self, depth: usize, subagents: Subagents) -> ComposeOnly {
        self.compose_with_jobs(
            depth,
            subagents,
            BackgroundJobs::default(),
            Arc::clone(&self.skills),
        )
    }

    fn compose_with_jobs(
        &self,
        depth: usize,
        subagents: Subagents,
        background_jobs: BackgroundJobs,
        skills: Arc<SkillRegistry>,
    ) -> ComposeOnly {
        self.compose_with_jobs_and_mcp(
            depth,
            subagents,
            background_jobs,
            skills,
            self.mcp.clone(),
            false,
        )
    }

    fn compose_with_jobs_and_mcp(
        &self,
        depth: usize,
        subagents: Subagents,
        background_jobs: BackgroundJobs,
        skills: Arc<SkillRegistry>,
        mcp: crate::tools::mcp::McpRuntime,
        live_catalog: bool,
    ) -> ComposeOnly {
        let mut children = agentkit_tools_core::ToolRegistry::new()
            .with(Observed::new(ArtifactTool::new(crate::artifacts::base(
                &self.root,
            ))))
            .with(Observed::new(ReadFileTool::new(self.root.clone())).with_root(self.root.clone()))
            .with(Observed::new(crate::tools::ImageGenTool::new(
                self.root.clone(),
                self.credential_storage.clone(),
            )))
            .with(Observed::new(DocsTool::new()))
            .with(Observed::new(ShellTool::new(self.root.clone())))
            .with(Observed::new(EditTool::new(self.root.clone())).with_root(self.root.clone()));
        if let Some(eval) = &self.eval {
            children.register(Observed::new(eval.clone()));
        }
        children.register(Observed::new(SubagentTool::new(
            subagents.clone(),
            depth,
            self.fork_subagents,
        )));
        if self.fork_subagents {
            children.register(Observed::new(ForkTool::new(subagents.clone(), depth)));
        }
        children
            .register(Observed::new(PromptTool::new(subagents.clone())))
            .register(Observed::new(SubagentsTool::new(subagents.clone())))
            .register(Observed::new(CloseTool::new(subagents, {
                let background_jobs = background_jobs.clone();
                move |call_id, allow_pending| {
                    if allow_pending {
                        background_jobs.cancel(call_id)
                    } else {
                        background_jobs.cancel_running(call_id)
                    }
                }
            })))
            .register(Observed::new(A2aTool::new()))
            .register(Observed::new(ToolSearch::new(
                mcp.clone(),
                crate::artifacts::base(&self.root),
            )))
            .register(Observed::new(ToolSchema::new(
                mcp.clone(),
                crate::artifacts::base(&self.root),
            )))
            .register(Observed::new(AuthTool::new(mcp.clone())))
            .register(Observed::new(McpSubscriptionTool::new(mcp.clone())))
            .register(Observed::new(
                McpTool::new(mcp.clone()).with_root(self.root.clone()),
            ));
        let local = self.dynamic_skill_tool.clone().or_else(|| {
            skills
                .tool_registry()
                .get(&ToolName::new("skill"))
                .map(|tool| {
                    Arc::new(CachedLocalSkillTool::new(
                        tool.spec().clone(),
                        self.root.clone(),
                        self.skill_package_roots.clone(),
                        self.skill_directories.clone(),
                    )) as Arc<dyn Tool>
                })
        });
        let local = local.map(|inner| {
            if live_catalog
                && (self.plugin_runtime.is_some() || self.skill_package_roots.is_empty())
            {
                Arc::new(published_skill::PublishedSkillTool::new(
                    inner,
                    self.catalog.reader(),
                    self.plugin_runtime.clone(),
                )) as Arc<dyn Tool>
            } else {
                inner
            }
        });
        children.register(observe_shared(Arc::new(
            mcp_skills::InventorySkillTool::new(local, mcp.clone())
                .with_sound(mcp.supports_sound()),
        )));
        if let Some(hooks) = &self.hooks {
            children = crate::ahp::hooked_tools(children, hooks);
        }
        self.compose_from_registry(children, background_jobs)
    }

    fn compose_from_registry(
        &self,
        children: agentkit_tools_core::ToolRegistry,
        background_jobs: BackgroundJobs,
    ) -> ComposeOnly {
        let hidden_tools = children.clone();
        // Compose rebuilds its schema on each builder call. Attach the live
        // source last so only the final configuration enumerates child tools.
        let compose = ComposeTool::new(
            ComposeConfig::new()
                .with_max_nested_tool_calls(128)
                .with_max_result_bytes(MAX_COMPOSE_RESULT_BYTES),
        )
        .with_backend(HiddenRunletBackend(hidden_tools.clone()))
        .with_source(children);
        ComposeOnly {
            backgroundable: Arc::new(BackgroundableCompose::new(
                compose,
                background_jobs,
                self.root.clone(),
                hidden_tools,
            )),
        }
    }

    pub async fn run(self: &Arc<Self>, prompt: String, depth: usize) -> Result<String, LoopError> {
        self.run_interruptible(prompt, depth, None)
            .instrument(crate::telemetry::error_spans::operation("prompt"))
            .await
    }

    /// Runs one prompt in the configured durable session.
    pub async fn run_persistent(self: &Arc<Self>, prompt: String) -> Result<String, String> {
        self.run_persistent_interruptible(prompt, None).await
    }

    /// Runs a durable prompt with cancellation owned by its caller.
    pub async fn run_persistent_interruptible(
        self: &Arc<Self>,
        prompt: String,
        cancellation: Option<CancellationHandle>,
    ) -> Result<String, String> {
        // Keep the operation current through startup and the existing fatal writes.
        self.run_persistent_inner(prompt, cancellation)
            .instrument(crate::telemetry::error_spans::operation("prompt"))
            .await
    }

    async fn run_persistent_inner(
        self: &Arc<Self>,
        prompt: String,
        cancellation: Option<CancellationHandle>,
    ) -> Result<String, String> {
        let controller = CancellationController::new();
        let cancelled = controller.handle().checkpoint();
        let _shutdown_bridge = StorageCancellationBridge::new(controller.clone(), cancellation);
        let request = self
            .session
            .lock()
            .map_err(|_| "runtime session selection is poisoned".to_string())?
            .configured
            .clone()
            .ok_or_else(|| "persistent run requires a configured session".to_string())?;
        let session_id = request.id.clone();
        let task_manager = background_task_manager();
        let tasks = task_manager.handle();
        let background_jobs = BackgroundJobs::default();
        let startup = async {
            if self.plugin_runtime.is_some() {
                self.mcp.refresh().await.map_err(|error| {
                    record_runtime_failure(
                        &session_id,
                        crate::fatal::Surface::Prompt,
                        "plugin_refresh",
                        error,
                    )
                })?;
            }
            let initial = if request.resume {
                vec![Item::text(ItemKind::System, self.system_prompt())]
            } else {
                self.initial_transcript(0).await.map_err(|error| {
                    record_runtime_failure(
                        &session_id,
                        crate::fatal::Surface::Prompt,
                        "initial_transcript",
                        error,
                    )
                })?
            };
            let opened = if request.resume {
                crate::session::open(&self.root, &request.id, true, request.force, initial)
            } else {
                crate::session::open_uncommitted(&self.root, &request.id, request.force, initial)
            }
            .map_err(|error| {
                record_runtime_failure(
                    &session_id,
                    crate::fatal::Surface::Prompt,
                    "session_open",
                    error,
                )
            })?;
            let restored = self.restored_model(opened.model.as_deref()).await?;
            let reasoning_effort =
                restored.effort(opened.reasoning_effort, self.adapter.reasoning_effort()?);
            let selection = restored.selection;
            let adapter = SelectableAdapter::new_with_credentials_effort_and_openrouter_key(
                selection.provider,
                selection.model.clone(),
                self.credential_storage.clone(),
                reasoning_effort,
                self.openrouter_api_key.clone(),
            )?
            .with_inference(self.adapter.inference())
            .with_gemini_non_thinking(self.adapter.gemini_non_thinking())
            .with_repair_inherited_effort(
                opened
                    .reasoning_effort
                    .flatten()
                    .as_ref()
                    .is_some_and(ReasoningEffort::is_level)
                    && (selection.provider != ProviderKind::OpenAiSubscription
                        || (!self.model_override && restored.fallback.is_none())),
            );
            if self.base_depth == 0 {
                self.configure_session_modes(&adapter, opened.execution_modes, request.resume)?;
            }
            let adapter =
                adapter.with_session_observer(opened.observer.clone(), !request.resume)?;
            let defer_override = selection.provider == ProviderKind::Gemini
                || (selection.provider == ProviderKind::OpenAiSubscription
                    && reasoning_effort
                        .as_ref()
                        .is_some_and(ReasoningEffort::is_level));
            if request.resume && self.model_override && !defer_override {
                opened
                    .observer
                    .set_model_and_reasoning_effort(&selection.id(), reasoning_effort)?;
            }
            let pending_selection_persist =
                if request.resume && self.model_override && defer_override {
                    Some((
                        opened.observer.clone(),
                        Some(selection.id()),
                        adapter.clone(),
                    ))
                } else if request.resume
                    && !self.model_override
                    && restored.fallback.is_none()
                    // A subscription fallback is local to this attachment: discovery
                    // might be unavailable only temporarily.
                    && selection.provider != ProviderKind::OpenAiSubscription
                    && opened.reasoning_effort.is_some()
                {
                    Some((opened.observer.clone(), None, adapter.clone()))
                } else {
                    None
                };
            let saved_reasoning_effort = opened.reasoning_effort;
            let pending_creation = (!request.resume).then(|| opened.observer.clone());
            let skills = self.fresh_skills();
            let foreground = adapter.clone().with_titles(titles::Generator::for_session(
                self,
                &opened,
                crate::protocols::acp::usage::Accounting::Disabled,
            ));
            let subagents = self
                .subagents
                .fresh()
                .with_prompt_cache_key(crate::tools::subagent::prompt_cache_key(&session_id))
                .with_observer(opened.observer.clone(), opened.children)
                .map_err(|error| {
                    record_runtime_failure(
                        &session_id,
                        crate::fatal::Surface::Prompt,
                        "subagent_restore",
                        error,
                    )
                })?;
            let compactor = self
                .compactor(
                    adapter.clone().with_repair_inherited_effort(false),
                    Some(opened.observer.clone()),
                    session_id.clone(),
                    &subagents,
                    None,
                )
                .await
                .map_err(|error| {
                    record_runtime_failure(
                        &session_id,
                        crate::fatal::Surface::Prompt,
                        "compactor_build",
                        error,
                    )
                })?;
            let trigger = if request.resume {
                SessionStartInputTrigger::Resume
            } else {
                SessionStartInputTrigger::Startup
            };
            let mut builder = crate::request_budget::RequestBudget::current()
                .agent()
                .context_recovery(ContextRecoveryPolicy {
                    max_attempts: 3,
                    budget: Duration::from_secs(
                        crate::request_budget::RequestBudget::current().compaction_seconds(),
                    ),
                })
                .cancellation(controller.handle())
                .observer(crate::fatal::RetryLog)
                .model(
                    HookedAdapter::new(foreground, self.hooks.clone(), trigger)
                        .with_child(self.base_depth > 0),
                )
                .telemetry(self.agentkit_telemetry())
                .add_tool_source(self.compose_with_jobs(
                    0,
                    subagents,
                    background_jobs.clone(),
                    skills,
                ))
                .task_manager(task_manager);
            if let Some(hooks) = &self.hooks {
                builder = builder.observer(crate::ahp::TurnHook(Arc::clone(hooks)));
                builder = builder.prompt_hook(crate::ahp::PromptHook::new(
                    Arc::clone(hooks),
                    "cli",
                    crate::ahp::PromptRecord::Session(opened.observer.clone()),
                ));
            }
            let input = Item::text(ItemKind::User, prompt);
            let agent = builder
                .mutator(compactor)
                .transcript_observer(opened.observer)
                .transcript(opened.transcript)
                .input(vec![input])
                .build()
                .map_err(|error| {
                    record_runtime_failure(
                        &session_id,
                        crate::fatal::Surface::Prompt,
                        "agent_build",
                        error.to_string(),
                    )
                })?;
            let driver = match agent.start(final_output_session(&session_id)).await {
                Ok(driver) => driver,
                Err(error) => {
                    return Err(record_loop_failure(
                        &session_id,
                        crate::fatal::Surface::Prompt,
                        &error,
                    ));
                }
            };
            Ok::<_, String>((
                driver,
                pending_creation,
                pending_selection_persist,
                saved_reasoning_effort,
            ))
        };
        // No model tool work is launched until drive_with_tasks below. Dropping
        // async startup here must never replace the execution cleanup path.
        // Provider-owned blocking credential workers still retain their existing
        // deadline and runtime-shutdown ownership; this is not their quiescence.
        let (mut driver, pending_creation, pending_selection_persist, saved_reasoning_effort) = {
            let startup = std::pin::pin!(startup);
            let cancellation = std::pin::pin!(cancelled.cancelled());
            match select(cancellation, startup).await {
                Either::Left(((), _)) => return Err("prompt cancelled during startup".into()),
                Either::Right((result, _)) => result?,
            }
        };
        if let Some(observer) = pending_creation {
            observer.commit_creation()?;
        }
        if let Some((observer, model_id, adapter)) = pending_selection_persist {
            let effective_effort = adapter.reasoning_effort()?;
            if let Some(model_id) = model_id {
                observer.set_model_and_reasoning_effort(&model_id, effective_effort)?;
            } else if Some(effective_effort) != saved_reasoning_effort {
                observer.set_reasoning_effort(effective_effort)?;
            }
        }
        let result = {
            let cancellation = std::pin::pin!(cancelled.cancelled());
            let run = std::pin::pin!(drive_with_tasks(
                &mut driver,
                Some(&tasks),
                self.hooks().map(|hooks| (hooks, session_id.as_str())),
            ));
            // Idle prompts must observe cancellation too, not just model turns.
            match select(cancellation, run).await {
                Either::Left(((), _)) => Err(LoopError::Cancelled),
                Either::Right((result, _)) => result,
            }
        };
        // The outer cancellation select can drop the drive future before the
        // loop emits its terminal event. Retire after that borrow is released;
        // this is a no-op if the driver already finished the cancelled turn.
        if matches!(&result, Err(LoopError::Cancelled))
            && let Err(error) = driver.retire_interrupted_turn().await
        {
            tracing::warn!(%error, "failed to retire cancelled prompt turn");
        }
        // Cancel owned compose work cooperatively before aborting task handles.
        background_jobs.cancel_all();
        let _ = tokio::time::timeout(
            Duration::from_secs(1),
            background_jobs.wait_for_quiescence(),
        )
        .await;
        for task in tasks.list_running().await {
            let _ = tasks.cancel(task.id).await;
        }
        if let Some(hooks) = &self.hooks {
            hooks
                .session_end(&session_id, crate::ahp::session_outcome(&result))
                .await;
        }
        match result {
            Ok(output) => Ok(output),
            Err(error) => Err(record_loop_failure(
                &session_id,
                crate::fatal::Surface::Prompt,
                &error,
            )),
        }
    }

    pub async fn run_cancelled(
        self: &Arc<Self>,
        prompt: String,
        depth: usize,
        cancellation: Option<CancellationToken>,
    ) -> Result<String, LoopError> {
        let controller = CancellationController::new();
        let bridge = cancellation.map(|token| {
            let controller = controller.clone();
            tokio::spawn(async move {
                token.cancelled().await;
                controller.interrupt();
            })
        });
        let result = self
            .run_interruptible(prompt, depth, Some(controller.handle()))
            .await;
        if let Some(bridge) = bridge {
            bridge.abort();
        }
        result
    }

    /// Runs a nested prompt under a cancellation handle owned by the caller, so
    /// interrupting the outer turn also ends everything it started.
    pub(crate) async fn run_interruptible(
        self: &Arc<Self>,
        prompt: String,
        depth: usize,
        cancellation: Option<CancellationHandle>,
    ) -> Result<String, LoopError> {
        let adapter = if depth > 0 || self.base_depth > 0 {
            self.adapter
                .compaction_snapshot()
                .map_err(LoopError::InvalidState)?
                .0
        } else {
            self.adapter.clone()
        };
        let cancellation = cancellation.map(|handle| handle.checkpoint());
        if cancellation.as_ref().is_some_and(|c| c.is_cancelled()) {
            return Err(LoopError::Cancelled);
        }
        if crate::resilient_fs::shutdown_token().is_cancelled() {
            return Err(LoopError::InvalidState(
                "storage shutdown in progress".into(),
            ));
        }
        let controller = CancellationController::new();
        let cancelled = controller.handle().checkpoint();
        let _shutdown_bridge =
            StorageCancellationBridge::from_checkpoint(controller.clone(), cancellation);
        if self.plugin_runtime.is_some() {
            self.mcp.refresh().await.map_err(LoopError::InvalidState)?;
        }
        let session = format!("run-{}", NEXT_SESSION.fetch_add(1, Ordering::Relaxed));
        let transcript = self
            .initial_transcript(depth)
            .await
            .map_err(LoopError::InvalidState)?;
        let skills = self.fresh_skills();
        let recorded = crate::session::TransientTranscript::new(transcript.clone());
        let subagents = self
            .subagents
            .fresh()
            .with_transient_parent(recorded.clone())
            .with_prompt_cache_key(crate::tools::subagent::prompt_cache_key(&session));
        let compactor = self
            .compactor(adapter.clone(), None, session.clone(), &subagents, None)
            .await
            .map_err(LoopError::InvalidState)?
            .mirroring(recorded.clone());
        let task_manager = background_task_manager();
        let tasks = task_manager.handle();
        let background_jobs = BackgroundJobs::default();
        let builder = crate::request_budget::RequestBudget::current()
            .agent()
            .context_recovery(ContextRecoveryPolicy {
                max_attempts: 3,
                budget: Duration::from_secs(
                    crate::request_budget::RequestBudget::current().compaction_seconds(),
                ),
            })
            .model(
                HookedAdapter::new(
                    adapter,
                    self.hooks.clone(),
                    SessionStartInputTrigger::Startup,
                )
                .with_child(depth > 0 || self.base_depth > 0),
            )
            .telemetry(self.agentkit_telemetry())
            .add_tool_source(self.compose_with_jobs(
                depth,
                subagents,
                background_jobs.clone(),
                skills,
            ))
            .task_manager(task_manager);
        let builder = match &self.hooks {
            Some(hooks) => builder
                .observer(crate::ahp::TurnHook(Arc::clone(hooks)))
                .prompt_hook(crate::ahp::PromptHook::new(
                    Arc::clone(hooks),
                    "a2a",
                    crate::ahp::PromptRecord::Transient(recorded.clone()),
                )),
            None => builder,
        };
        let builder = builder
            .mutator(compactor)
            .transcript_observer(recorded)
            .transcript(transcript)
            .input(vec![Item::text(ItemKind::User, prompt)])
            .cancellation(controller.handle());
        let mut driver = builder
            .build()?
            .start(final_output_session(&session))
            .await?;
        let result = drive(&mut driver, &tasks, &cancelled).await;
        background_jobs.cancel_all();
        let _ = tokio::time::timeout(
            Duration::from_secs(1),
            background_jobs.wait_for_quiescence(),
        )
        .await;
        for task in tasks.list_running().await {
            let _ = tasks.cancel(task.id).await;
        }
        if let Some(hooks) = &self.hooks {
            hooks
                .session_end(&session, crate::ahp::session_outcome(&result))
                .await;
        }
        result
    }

    pub(crate) async fn run_discovery(
        mut config: crate::tools::subagent::DiscoveryConfig,
        depth: usize,
        prompt: String,
        cancellation: Option<agentkit_core::TurnCancellation>,
        adapter: &SelectableAdapter,
    ) -> Result<crate::tools::subagent::DiscoveryPass, LoopError> {
        if cancellation.as_ref().is_some_and(|c| c.is_cancelled()) {
            return Err(LoopError::Cancelled);
        }
        if crate::resilient_fs::shutdown_token().is_cancelled() {
            return Err(LoopError::InvalidState(
                "storage shutdown in progress".into(),
            ));
        }
        let controller = CancellationController::new();
        let cancelled = controller.handle().checkpoint();
        let _shutdown_bridge =
            StorageCancellationBridge::from_checkpoint(controller.clone(), cancellation);
        let selection = adapter.selection().map_err(LoopError::InvalidState)?;
        config.child = ChildConfig {
            provider: selection.provider,
            model: selection.model,
            reasoning_effort: adapter
                .reasoning_effort()
                .map_err(LoopError::InvalidState)?,
            ..config.child
        };
        // An outer cancellation race can drop this future before the bridge runs.
        // Signal the child synchronously but leave creation and teardown owned.
        struct InterruptOnDrop(CancellationController);
        impl Drop for InterruptOnDrop {
            fn drop(&mut self) {
                self.0.interrupt();
            }
        }
        let _interrupt = InterruptOnDrop(controller);
        tokio::spawn(Subagents::run_discovery(config, prompt, depth, cancelled))
            .await
            .map_err(|error| LoopError::InvalidState(format!("discovery task failed: {error}")))?
            .map_err(|error| match error {
                crate::acp_child::ChildError::Cancelled
                | crate::acp_child::ChildError::TerminalCancelled => LoopError::Cancelled,
                other => LoopError::InvalidState(other.to_string()),
            })
    }

    pub(crate) fn claim_session(self: &Arc<Self>) -> Result<SessionClaim, AcpRuntimeError> {
        let (request, configured) = self
            .session
            .lock()
            .map_err(|_| AcpRuntimeError::Loop("runtime session selection is poisoned".into()))?
            .claim();
        Ok(SessionClaim {
            runtime: Arc::clone(self),
            request,
            kind: SessionClaimKind::New {
                configured,
                opened_new: false,
            },
            uncommitted_observer: None,
            pending_workspace: None,
            pending_selection: None,
            committed: false,
        })
    }

    pub(crate) async fn persisted_fork(
        &self,
        source_session_id: String,
        parent_context: Option<(String, String)>,
    ) -> Result<AcpForkState, AcpRuntimeError> {
        let root = self.root.clone();
        let id = source_session_id.clone();
        let source = tokio::task::spawn_blocking(move || crate::session::fork_snapshot(&root, &id))
            .await
            .map_err(|error| AcpRuntimeError::Loop(error.to_string()))?
            .map_err(AcpRuntimeError::Loop)?
            .ok_or_else(|| AcpRuntimeError::SessionNotFound(source_session_id.clone()))?;
        Ok(AcpForkState {
            source_session_id,
            source_incarnation: source.session_incarnation,
            transcript: source.items,
            model: ForkModel::Saved(source.model, source.reasoning_effort),
            execution_modes: source.execution_modes.unwrap_or(self.mode_defaults),
            parent_context,
        })
    }

    pub(crate) fn claim_session_fork(self: &Arc<Self>) -> Result<SessionClaim, AcpRuntimeError> {
        Ok(SessionClaim {
            runtime: Arc::clone(self),
            request: SessionRequest {
                id: crate::session::new_id(),
                resume: false,
                force: false,
            },
            kind: SessionClaimKind::Fork,
            uncommitted_observer: None,
            pending_workspace: None,
            pending_selection: None,
            committed: false,
        })
    }

    pub(crate) fn claim_session_load(
        self: &Arc<Self>,
        id: &str,
    ) -> Result<SessionClaim, AcpRuntimeError> {
        let (request, configured) = self
            .session
            .lock()
            .map_err(|_| AcpRuntimeError::Loop("runtime session selection is poisoned".into()))?
            .claim_load(id);
        Ok(SessionClaim {
            runtime: Arc::clone(self),
            request,
            kind: SessionClaimKind::Load { configured },
            uncommitted_observer: None,
            pending_workspace: None,
            pending_selection: None,
            committed: false,
        })
    }

    pub(crate) async fn start_acp_driver_with_mcp<I>(
        self: &Arc<Self>,
        context: AcpDriverContext<I>,
        claim: &mut SessionClaim,
        forked: Option<AcpForkState>,
        mcp: crate::tools::mcp::McpRuntime,
    ) -> Result<AcpDriver, AcpRuntimeError>
    where
        I: LoopObserver + Clone + 'static,
    {
        let cwd = crate::resilient_fs::canonicalize(&context.cwd)
            .map_err(|error| AcpRuntimeError::Loop(error.to_string()))?;
        if cwd != self.root {
            return Err(AcpRuntimeError::Loop(format!(
                "this Kit runtime is fixed to {}",
                self.root.display()
            )));
        }
        let additional_directories =
            self.additional_directories(&context.additional_directories)?;
        let request = claim.request.clone();
        let session_id = request.id.clone();
        let fork_modes = forked.as_ref().map(|state| state.execution_modes);
        let fork_source = forked.as_ref().map(|state| state.source_session_id.clone());
        let fork_source_incarnation = forked
            .as_ref()
            .and_then(|state| state.source_incarnation.clone());
        let (forked_transcript, fork_model, parent_context) = match forked {
            Some(forked) => (
                Some(forked.transcript),
                Some(forked.model),
                forked.parent_context,
            ),
            None => (None, None, None),
        };
        // Resident-process child forks share Hooks with their parent. Only the
        // internal subagent parent context marks them as children; a user fork
        // remains a top-level session.
        let hook_child = self.base_depth > 0 || parent_context.is_some();
        let is_fork = forked_transcript.is_some();
        // The session this subagent process was started for is the parent
        // call's child, whether it starts fresh or from an inherited
        // transcript; it is the process's first session, so the event is
        // taken once. A fork made later in the same process is not.
        let hook_parent_event = self
            .hook_parent_event
            .lock()
            .ok()
            .and_then(|mut event| event.take())
            .filter(|_| !is_fork);
        let _catalog_prefetch = (!request.resume && !is_fork).then(|| {
            let modes = if hook_child {
                Default::default()
            } else {
                self.adapter.execution_modes().unwrap_or_default()
            };
            self.adapter
                .prefetch_subscription_catalog(self.reasoning_effort, modes)
        });
        let setup_session = async {
            let initial = if let Some(mut transcript) = forked_transcript {
                if request.resume {
                    return Err(AcpRuntimeError::Loop(
                        "a forked transcript requires a new session identity".into(),
                    ));
                }
                crate::transcript::rebind_forked_transcript(&mut transcript, &request.id);
                transcript
                    .retain(|item| !crate::protocols::acp::model_switch::is_compact_marker(item));
                transcript
            } else if request.resume {
                vec![Item::text(ItemKind::System, self.system_prompt())]
            } else {
                self.initial_transcript(self.base_depth)
                    .await
                    .map_err(AcpRuntimeError::Loop)?
            };
            let (mut opened, selection, model_fallback, unattributed_usage_applies, adapter) =
                if !request.resume {
                    let saved_fork = matches!(fork_model, Some(ForkModel::Saved(..)));
                    let (
                        selection,
                        reasoning_effort,
                        model_fallback,
                        unattributed_usage_applies,
                        repair_effort,
                    ) = match fork_model {
                        Some(ForkModel::Live(selection, effort)) => {
                            (selection, effort, None, false, false)
                        }
                        Some(ForkModel::Saved(recorded, saved_effort)) => {
                            let restored = self
                                .restored_model(recorded.as_deref())
                                .await
                                .map_err(AcpRuntimeError::Loop)?;
                            let effort = restored.effort(saved_effort, self.reasoning_effort);
                            let repair = saved_effort
                                .flatten()
                                .as_ref()
                                .is_some_and(ReasoningEffort::is_level)
                                && (restored.selection.provider
                                    != ProviderKind::OpenAiSubscription
                                    || (!self.model_override && restored.fallback.is_none()));
                            (
                                restored.selection,
                                effort,
                                restored.fallback,
                                restored.unattributed_usage_applies,
                                repair,
                            )
                        }
                        None => (
                            ModelSelection::new(self.provider, self.model.clone()),
                            self.reasoning_effort,
                            None,
                            false,
                            false,
                        ),
                    };
                    let adapter =
                        SelectableAdapter::new_with_credentials_effort_and_openrouter_key(
                            selection.provider,
                            selection.model.clone(),
                            self.credential_storage.clone(),
                            reasoning_effort,
                            self.openrouter_api_key.clone(),
                        )
                        .and_then(|adapter| {
                            if !hook_child {
                                if let Some(modes) = fork_modes {
                                    if saved_fork {
                                        adapter
                                            .restore_execution_modes(modes, self.mode_overrides)?;
                                    } else {
                                        adapter.select_execution_modes(modes)?;
                                    }
                                } else {
                                    self.configure_session_modes(&adapter, None, false)?;
                                }
                            }
                            Ok(adapter
                                .with_inference(self.adapter.inference())
                                .with_shared_catalogs(&self.adapter)
                                .with_gemini_non_thinking(self.adapter.gemini_non_thinking())
                                .with_repair_inherited_effort(repair_effort))
                        })
                        .map_err(AcpRuntimeError::Loop)?;
                    let initial_settings = crate::session::InitialSettings {
                        execution_modes: adapter
                            .saved_execution_modes()
                            .map_err(AcpRuntimeError::Loop)?,
                        reasoning_effort: adapter
                            .reasoning_effort()
                            .map_err(AcpRuntimeError::Loop)?,
                        model: selection.id(),
                        forked_from: fork_source.clone(),
                        forked_from_incarnation: fork_source_incarnation.clone(),
                    };
                    let opened = crate::session::open_uncommitted_with_settings(
                        &self.root,
                        &request.id,
                        if is_fork { false } else { request.force },
                        initial,
                        Some(initial_settings),
                    )
                    .map_err(AcpRuntimeError::Loop)?;
                    claim.guard_uncommitted_transcript(&opened.observer);
                    let adapter = adapter
                        .with_session_observer(opened.observer.clone(), false)
                        .map_err(AcpRuntimeError::Loop)?;
                    (
                        opened,
                        selection,
                        model_fallback,
                        unattributed_usage_applies,
                        adapter,
                    )
                } else {
                    let opened =
                        crate::session::open(&self.root, &request.id, true, request.force, initial)
                            .map_err(AcpRuntimeError::Loop)?;
                    // Every ACP route owns its model selection. Changing one session
                    // cannot redirect another session served by the same runtime.
                    let restored = self
                        .restored_model(opened.model.as_deref())
                        .await
                        .map_err(AcpRuntimeError::Loop)?;
                    let reasoning_effort =
                        restored.effort(opened.reasoning_effort, self.reasoning_effort);
                    let selection = restored.selection;
                    let model_fallback = restored.fallback;
                    let unattributed_usage_applies = restored.unattributed_usage_applies;
                    let adapter =
                        SelectableAdapter::new_with_credentials_effort_and_openrouter_key(
                            selection.provider,
                            selection.model.clone(),
                            self.credential_storage.clone(),
                            reasoning_effort,
                            self.openrouter_api_key.clone(),
                        )
                        .and_then(|adapter| {
                            if !hook_child {
                                self.configure_session_modes(
                                    &adapter,
                                    opened.execution_modes,
                                    true,
                                )?;
                            }
                            adapter
                                .with_inference(self.adapter.inference())
                                .with_shared_catalogs(&self.adapter)
                                .with_gemini_non_thinking(self.adapter.gemini_non_thinking())
                                .with_repair_inherited_effort(
                                    opened
                                        .reasoning_effort
                                        .flatten()
                                        .as_ref()
                                        .is_some_and(ReasoningEffort::is_level)
                                        && (selection.provider != ProviderKind::OpenAiSubscription
                                            || (!self.model_override && model_fallback.is_none())),
                                )
                                .with_session_observer(opened.observer.clone(), false)
                        })
                        .map_err(AcpRuntimeError::Loop)?;
                    (
                        opened,
                        selection,
                        model_fallback,
                        unattributed_usage_applies,
                        adapter,
                    )
                };
            // The workspace context is session-owned, not runtime-global. Refresh it
            // for load/resume/fork too; an empty request removes previous extra roots.
            if refresh_workspace_context(&mut opened.transcript, &additional_directories)
                .await
                .map_err(AcpRuntimeError::Loop)?
            {
                if claim.uncommitted_observer.is_some() {
                    opened
                        .observer
                        .replace(&opened.transcript)
                        .map_err(AcpRuntimeError::Loop)?;
                } else {
                    claim.pending_workspace =
                        Some((opened.observer.clone(), opened.transcript.clone()));
                }
            }
            let override_observer = opened.observer.clone();
            Ok((
                opened,
                selection,
                model_fallback,
                unattributed_usage_applies,
                adapter,
                override_observer,
            ))
        };
        let (
            (
                opened,
                selection,
                model_fallback,
                unattributed_usage_applies,
                adapter,
                override_observer,
            ),
            (current_skills, catalog_subscription),
        ) = futures_util::future::try_join(setup_session, async {
            self.session_skills().await.map_err(AcpRuntimeError::Loop)
        })
        .await?;
        let skills = self.fresh_skills();
        let skill_catalog = current_skills.skills;
        let skill_snapshot = current_skills.snapshot;
        let prompt_cache_key = crate::tools::subagent::prompt_cache_key(&session_id);
        let foreground = adapter.clone().with_titles(if hook_child || is_fork {
            None
        } else {
            titles::Generator::for_session(
                self,
                &opened,
                crate::protocols::acp::usage::Accounting::Title(context.activity.clone()),
            )
        });
        let subagents = self
            .subagents
            .fresh_for_workspace(additional_directories, parent_context)
            .with_prompt_cache_key(prompt_cache_key.clone())
            .with_observer(opened.observer.clone(), opened.children)
            .map_err(AcpRuntimeError::Loop)?;
        let compactor = self
            .compactor(
                adapter.clone().with_repair_inherited_effort(false),
                Some(opened.observer.clone()),
                session_id.clone(),
                &subagents,
                Some(context.activity.clone()),
            )
            .await
            .map_err(AcpRuntimeError::Loop)?;
        let task_manager = background_task_manager();
        let tasks = task_manager.handle();
        let background_jobs = BackgroundJobs::default();
        let canonical_transcript = opened.transcript.clone();
        let mut session_config = SessionConfig::new(session_id.clone())
            .with_cache(PromptCacheRequest::automatic().with_key(prompt_cache_key));
        if context.response_attempt_replacement {
            session_config = session_config.with_response_attempt_supersession();
        }
        let trigger = if is_fork {
            SessionStartInputTrigger::Fork
        } else if request.resume {
            SessionStartInputTrigger::Resume
        } else {
            SessionStartInputTrigger::Startup
        };
        let mut builder = crate::request_budget::RequestBudget::current()
            .agent()
            .context_recovery(ContextRecoveryPolicy {
                max_attempts: 3,
                budget: Duration::from_secs(
                    crate::request_budget::RequestBudget::current().compaction_seconds(),
                ),
            })
            .model(crate::protocols::acp::usage::Adapter {
                accounting: crate::protocols::acp::usage::Accounting::Main(
                    context.activity.clone(),
                ),
                inner: crate::protocols::acp::v2::identity::Adapter {
                    enabled: context.response_attempt_replacement,
                    inner: HookedAdapter::new(foreground, self.hooks.clone(), trigger)
                        .with_child(hook_child)
                        .with_resumed_from(fork_source)
                        .with_parent_event(hook_parent_event)
                        .with_background_session_start(!is_fork),
                },
            })
            .telemetry(self.agentkit_telemetry())
            .task_manager(task_manager);
        if std::env::var_os(crate::acp_child::INSPECTION_ONLY_ENV).is_some() {
            // One allowlist backs the advertised catalog and actual Runlet dispatch.
            builder = builder.add_tool_source(self.compose_from_registry(
                crate::tools::inspection::registry(&self.root),
                background_jobs.clone(),
            ));
        } else {
            builder = builder.add_tool_source(self.compose_with_jobs_and_mcp(
                self.base_depth,
                subagents.clone(),
                background_jobs.clone(),
                skills,
                mcp.clone(),
                !self.skill_poll_interval().is_zero(),
            ));
            // User interaction remains foreground-only, outside backgroundable compose.
            builder = builder.add_tool_source(self.user_question_tools(context.ask_user));
        }
        if let Some(hooks) = &self.hooks {
            builder = builder.observer(crate::ahp::TurnHook(Arc::clone(hooks)));
            builder = builder.prompt_hook(crate::ahp::PromptHook::new(
                Arc::clone(hooks),
                "acp",
                crate::ahp::PromptRecord::Session(opened.observer.clone()),
            ));
        }
        builder = builder.transcript_observer(opened.observer);
        let session_incarnation = opened.session_incarnation.clone();
        let driver = builder
            .mutator(compactor)
            .observer(context.integration.as_ref().clone())
            .observer(crate::fatal::RetryLog)
            .transcript(opened.transcript)
            .cancellation(context.cancellation)
            .build()
            .map_err(|error| AcpRuntimeError::Loop(error.to_string()))?
            .start(session_config)
            .await
            .map_err(|error| AcpRuntimeError::Loop(error.to_string()))?;
        let effective_effort = adapter.reasoning_effort().map_err(AcpRuntimeError::Loop)?;
        if request.resume && self.model_override {
            claim.pending_selection =
                Some((override_observer, Some(selection.id()), effective_effort));
        } else if request.resume
            && model_fallback.is_none()
            && selection.provider != ProviderKind::OpenAiSubscription
            && opened.reasoning_effort.is_some()
            && Some(effective_effort) != opened.reasoning_effort
        {
            claim.pending_selection = Some((override_observer, None, effective_effort));
        }
        let driver = AcpDriver {
            subagents,
            driver,
            skills: skill_catalog,
            skill_snapshot,
            catalog_subscription,
            mcp,
            tasks,
            background_jobs,
            structured_completion: self.structured_completion(),
            adapter,
            canonical_transcript,
            session_incarnation,
            model_fallback,
            unattributed_usage_applies,
        };
        Ok(driver)
    }

    async fn initial_transcript(&self, depth: usize) -> Result<Vec<Item>, String> {
        let mut transcript = load_initial_transcript(&self.root, self.system_prompt()).await?;
        let origin = if depth > 0 {
            crate::session::SUBAGENT_SESSION_ORIGIN
        } else {
            crate::session::TOP_LEVEL_SESSION_ORIGIN
        };
        transcript[0].metadata.insert(
            crate::session::SESSION_ORIGIN_METADATA_KEY.into(),
            Value::String(origin.into()),
        );
        Ok(transcript)
    }

    fn system_prompt(&self) -> String {
        format!(
            concat!(
                "You are a coding agent using Kit version {} as your harness, working in {}. This is your cwd and project context, not a filesystem boundary. ",
                "Inspect before editing. Keep changes focused and verify them appropriately. ",
                "Treat unfamiliar files or edits as user work, and never run destructive commands (such as `git reset --hard` or `git checkout --`) unless explicitly requested. ",
                "{}",
                "Keep tool output lean: use targeted paths, ranges, filters, and bounded `head`/`tail` output. Do not dump whole trees, generated files, long successful build logs, credential files, or environment contents.\n\n"
            ),
            env!("CARGO_PKG_VERSION"),
            self.root.display(),
            WORKING_GUIDANCE,
        )
    }
}

pub(crate) struct CurrentSkills {
    pub(crate) skills: Arc<[Skill]>,
    pub(crate) snapshot: Option<Arc<catalog::Snapshot>>,
    local_len: usize,
    resolved: Option<Arc<crate::plugins::ResolvedPlugins>>,
    _generation: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
    _plugin_runtime: Option<crate::plugins::PluginRuntime>,
}

const SKILL_STAT_CACHE_TTL: Duration = Duration::from_secs(60);
#[cfg(unix)]
const SKILL_RACY_CLEAN_WINDOW: Duration = Duration::from_secs(2);

#[cfg(unix)]
#[derive(Clone, Debug, PartialEq, Eq)]
struct SkillDirStat {
    path: PathBuf,
    dev: u64,
    ino: u64,
    mtime_secs: u64,
    mtime_nanos: u32,
    ctime_secs: i64,
    ctime_nanos: i64,
}

#[cfg(unix)]
#[derive(Clone, Debug, PartialEq, Eq)]
struct SkillFileStat {
    path: PathBuf,
    dev: u64,
    ino: u64,
    len: u64,
    mtime_secs: u64,
    mtime_nanos: u32,
    ctime_secs: i64,
    ctime_nanos: i64,
    mode: u32,
}

#[cfg(unix)]
#[derive(Clone, Debug, PartialEq, Eq)]
struct SkillRootStat {
    path: PathBuf,
    disk_ok: bool,
    resolved: Option<(PathBuf, SkillDirStat)>,
}

/// Snapshot of discovered skill roots, directories, and `SKILL.md` manifests.
///
/// Warm cache hits validate only the retained paths via `stat`/`canonicalize`
/// without re-enumerating or sorting directory entries: any added, removed, or
/// renamed manifest or subdirectory mutates its parent directory's mtime/ctime,
/// in-place manifest edits mutate file metadata, and ancestor symlink retargets
/// change the root's canonical path.
#[cfg(unix)]
#[derive(Clone, Debug, PartialEq, Eq)]
struct SkillTreeSnapshot {
    roots: Vec<SkillRootStat>,
    dirs: Vec<SkillDirStat>,
    manifests: Vec<SkillFileStat>,
}

#[cfg(unix)]
fn check_not_racy_clean(
    meta: &std::fs::Metadata,
    stable_before: std::time::SystemTime,
    cutoff_since_epoch: Duration,
) -> Option<(u64, u32, i64, i64)> {
    use std::os::unix::fs::MetadataExt as _;

    let modified = meta.modified().ok()?;
    if modified >= stable_before {
        return None;
    }
    let ctime_secs = meta.ctime();
    let ctime_nanos = meta.ctime_nsec();
    if ctime_secs < 0
        || ctime_nanos < 0
        || (ctime_secs as u64, ctime_nanos as u32)
            >= (
                cutoff_since_epoch.as_secs(),
                cutoff_since_epoch.subsec_nanos(),
            )
    {
        return None;
    }
    let modified_since_epoch = modified.duration_since(std::time::UNIX_EPOCH).ok()?;
    Some((
        modified_since_epoch.as_secs(),
        modified_since_epoch.subsec_nanos(),
        ctime_secs,
        ctime_nanos,
    ))
}

#[cfg(unix)]
fn stat_skill_dir(
    path: PathBuf,
    meta: &std::fs::Metadata,
    stable_before: std::time::SystemTime,
    cutoff_since_epoch: Duration,
) -> Option<SkillDirStat> {
    use std::os::unix::fs::MetadataExt as _;

    if !meta.file_type().is_dir() {
        return None;
    }
    let (mtime_secs, mtime_nanos, ctime_secs, ctime_nanos) =
        check_not_racy_clean(meta, stable_before, cutoff_since_epoch)?;
    Some(SkillDirStat {
        path,
        dev: meta.dev(),
        ino: meta.ino(),
        mtime_secs,
        mtime_nanos,
        ctime_secs,
        ctime_nanos,
    })
}

#[cfg(unix)]
fn stat_skill_file(
    path: PathBuf,
    meta: &std::fs::Metadata,
    stable_before: std::time::SystemTime,
    cutoff_since_epoch: Duration,
) -> Option<SkillFileStat> {
    use std::os::unix::fs::MetadataExt as _;

    if !meta.file_type().is_file() {
        return None;
    }
    let (mtime_secs, mtime_nanos, ctime_secs, ctime_nanos) =
        check_not_racy_clean(meta, stable_before, cutoff_since_epoch)?;
    Some(SkillFileStat {
        path,
        dev: meta.dev(),
        ino: meta.ino(),
        len: meta.len(),
        mtime_secs,
        mtime_nanos,
        ctime_secs,
        ctime_nanos,
        mode: meta.mode(),
    })
}

#[cfg(unix)]
impl SkillTreeSnapshot {
    fn capture(
        roots: &[PathBuf],
        disk_ready: &[bool],
        stable_before: std::time::SystemTime,
    ) -> Option<Self> {
        let cutoff_since_epoch = stable_before.duration_since(std::time::UNIX_EPOCH).ok()?;
        let mut root_stats = Vec::with_capacity(roots.len());
        let mut dirs = Vec::new();
        let mut manifests = Vec::new();

        for (root, &disk_ok) in roots.iter().zip(disk_ready.iter()) {
            if !disk_ok {
                root_stats.push(SkillRootStat {
                    path: root.clone(),
                    disk_ok: false,
                    resolved: None,
                });
                continue;
            }
            let root_meta = match std::fs::metadata(root) {
                Ok(meta) => meta,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    root_stats.push(SkillRootStat {
                        path: root.clone(),
                        disk_ok: true,
                        resolved: None,
                    });
                    continue;
                }
                Err(_) => return None,
            };
            let canonical = crate::resilient_fs::canonicalize(root).ok()?;
            let root_dir =
                stat_skill_dir(root.clone(), &root_meta, stable_before, cutoff_since_epoch)?;
            root_stats.push(SkillRootStat {
                path: root.clone(),
                disk_ok: true,
                resolved: Some((canonical, root_dir)),
            });

            let mut pending = vec![root.clone()];
            while let Some(dir) = pending.pop() {
                for entry in std::fs::read_dir(&dir).ok()? {
                    let entry = entry.ok()?;
                    let ft = entry.file_type().ok()?;
                    if ft.is_dir() {
                        let name = entry.file_name();
                        if name == ".git" || name == "node_modules" {
                            continue;
                        }
                        let path = entry.path();
                        let meta = std::fs::symlink_metadata(&path).ok()?;
                        dirs.push(stat_skill_dir(
                            path.clone(),
                            &meta,
                            stable_before,
                            cutoff_since_epoch,
                        )?);
                        pending.push(path);
                    } else if ft.is_file() && entry.file_name() == "SKILL.md" {
                        let path = entry.path();
                        let meta = std::fs::symlink_metadata(&path).ok()?;
                        manifests.push(stat_skill_file(
                            path,
                            &meta,
                            stable_before,
                            cutoff_since_epoch,
                        )?);
                    }
                }
            }
        }

        Some(Self {
            roots: root_stats,
            dirs,
            manifests,
        })
    }

    fn canonical_roots(&self) -> Vec<PathBuf> {
        self.roots
            .iter()
            .map(|root| {
                root.resolved
                    .as_ref()
                    .map(|(canonical, _)| canonical.clone())
                    .unwrap_or_else(|| root.path.clone())
            })
            .collect()
    }

    fn validate(
        &self,
        roots: &[PathBuf],
        disk_ready: &[bool],
        stable_before: std::time::SystemTime,
    ) -> bool {
        let Ok(cutoff_since_epoch) = stable_before.duration_since(std::time::UNIX_EPOCH) else {
            return false;
        };
        if self.roots.len() != roots.len() || roots.len() != disk_ready.len() {
            return false;
        }
        for ((recorded, root), &disk_ok) in
            self.roots.iter().zip(roots.iter()).zip(disk_ready.iter())
        {
            if recorded.path != *root || recorded.disk_ok != disk_ok {
                return false;
            }
            if !disk_ok {
                continue;
            }
            match &recorded.resolved {
                None => match std::fs::metadata(root) {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    _ => return false,
                },
                Some((canonical, expected_dir)) => {
                    let Ok(current_canonical) = crate::resilient_fs::canonicalize(root) else {
                        return false;
                    };
                    if current_canonical != *canonical {
                        return false;
                    }
                    let Ok(meta) = std::fs::metadata(root) else {
                        return false;
                    };
                    let Some(current_dir) =
                        stat_skill_dir(root.clone(), &meta, stable_before, cutoff_since_epoch)
                    else {
                        return false;
                    };
                    if current_dir != *expected_dir {
                        return false;
                    }
                }
            }
        }
        for expected_dir in &self.dirs {
            let Ok(meta) = std::fs::symlink_metadata(&expected_dir.path) else {
                return false;
            };
            let Some(current_dir) = stat_skill_dir(
                expected_dir.path.clone(),
                &meta,
                stable_before,
                cutoff_since_epoch,
            ) else {
                return false;
            };
            if current_dir != *expected_dir {
                return false;
            }
        }
        for expected_file in &self.manifests {
            let Ok(meta) = std::fs::symlink_metadata(&expected_file.path) else {
                return false;
            };
            let Some(current_file) = stat_skill_file(
                expected_file.path.clone(),
                &meta,
                stable_before,
                cutoff_since_epoch,
            ) else {
                return false;
            };
            if current_file != *expected_file {
                return false;
            }
        }
        true
    }
}

#[cfg(unix)]
struct CachedSkillSpec {
    snapshot: Arc<SkillTreeSnapshot>,
    cached_at: std::time::Instant,
    spec: Option<Arc<ToolSpec>>,
    names: BTreeSet<String>,
}

fn disk_ready_for_roots(roots: &[PathBuf]) -> Vec<bool> {
    roots
        .iter()
        .map(|path| crate::resilient_fs::global().require_disk(path).is_ok())
        .collect()
}

/// Stat-validated cache for local skill `ToolSpec` discovery so steady-state
/// turns do not re-enumerate directories, re-read every `SKILL.md`, re-parse
/// YAML frontmatter, or walk skill resource trees when nothing on disk changed.
#[derive(Default)]
struct SkillSpecCache {
    // Leaf lock guarding purely derived filesystem snapshots; never held across
    // filesystem I/O, `Tool::current_spec`, plugin reads, or `.await`.
    #[cfg(unix)]
    entry: std::sync::Mutex<Option<CachedSkillSpec>>,
}

impl SkillSpecCache {
    fn get_or_refresh(
        &self,
        roots: &[PathBuf],
        disk_ready: &[bool],
        compute: impl FnOnce(&[PathBuf]) -> Option<Arc<ToolSpec>>,
    ) -> (Option<Arc<ToolSpec>>, BTreeSet<String>) {
        #[cfg(not(unix))]
        {
            let _ = disk_ready;
            let canonical: Vec<PathBuf> = roots
                .iter()
                .map(|path| {
                    crate::resilient_fs::canonicalize(path).unwrap_or_else(|_| path.clone())
                })
                .collect();
            let spec = compute(&canonical);
            let names = DynamicSkillTool::base_names(spec.as_deref());
            (spec, names)
        }
        #[cfg(unix)]
        {
            let stable_before = std::time::SystemTime::now().checked_sub(SKILL_RACY_CLEAN_WINDOW);
            if let Some(cutoff) = stable_before {
                let candidate = {
                    let guard = match self.entry.lock() {
                        Ok(guard) => guard,
                        Err(poisoned) => poisoned.into_inner(),
                    };
                    guard.as_ref().and_then(|cached| {
                        (cached.cached_at.elapsed() < SKILL_STAT_CACHE_TTL).then(|| {
                            (
                                Arc::clone(&cached.snapshot),
                                cached.spec.clone(),
                                cached.names.clone(),
                            )
                        })
                    })
                };
                if let Some((snapshot, spec, names)) = candidate
                    && snapshot.validate(roots, disk_ready, cutoff)
                {
                    return (spec, names);
                }
            }

            let before = stable_before
                .and_then(|cutoff| SkillTreeSnapshot::capture(roots, disk_ready, cutoff));
            let canonical_roots: Vec<PathBuf> = match before.as_ref() {
                Some(snapshot) => snapshot.canonical_roots(),
                None => roots
                    .iter()
                    .map(|path| {
                        crate::resilient_fs::canonicalize(path).unwrap_or_else(|_| path.clone())
                    })
                    .collect(),
            };
            let spec = compute(&canonical_roots);
            let names = DynamicSkillTool::base_names(spec.as_deref());

            // Verify nothing changed on disk or finished storage recovery during
            // discovery before publishing the snapshot.
            let publish = before.filter(|snapshot| {
                std::time::SystemTime::now()
                    .checked_sub(SKILL_RACY_CLEAN_WINDOW)
                    .is_some_and(|after_cutoff| {
                        let after_disk = disk_ready_for_roots(roots);
                        snapshot.validate(roots, &after_disk, after_cutoff)
                    })
            });

            let mut guard = match self.entry.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            *guard = publish.map(|snapshot| CachedSkillSpec {
                snapshot: Arc::new(snapshot),
                cached_at: std::time::Instant::now(),
                spec: spec.clone(),
                names: names.clone(),
            });
            (spec, names)
        }
    }
}

struct CachedLocalSkillTool {
    static_spec: ToolSpec,
    root: PathBuf,
    package_roots: Vec<PathBuf>,
    skill_directories: Vec<PathBuf>,
    cache: SkillSpecCache,
}

impl CachedLocalSkillTool {
    fn new(
        static_spec: ToolSpec,
        root: PathBuf,
        package_roots: Vec<PathBuf>,
        skill_directories: Vec<PathBuf>,
    ) -> Self {
        Self {
            static_spec,
            root,
            package_roots,
            skill_directories,
            cache: SkillSpecCache::default(),
        }
    }

    fn roots_and_tool(&self) -> (Vec<PathBuf>, Vec<bool>, Option<Arc<dyn Tool>>) {
        let default_roots = default_skill_roots(&self.root);
        let mut roots = default_roots.clone();
        roots.extend(self.skill_directories.iter().cloned());
        let disk_ready = disk_ready_for_roots(&roots);
        let tool = build_skill_registry_with_disk_ready(
            &default_roots,
            &self.package_roots,
            &self.skill_directories,
            &disk_ready,
        )
        .tool_registry()
        .get(&ToolName::new("skill"));
        (roots, disk_ready, tool)
    }
}

#[async_trait]
impl Tool for CachedLocalSkillTool {
    fn spec(&self) -> &ToolSpec {
        &self.static_spec
    }

    fn dynamic_spec(&self) -> Option<Option<Arc<ToolSpec>>> {
        let default_roots = default_skill_roots(&self.root);
        let default_count = default_roots.len();
        let mut roots = default_roots.clone();
        roots.extend(self.skill_directories.iter().cloned());
        let disk_ready = disk_ready_for_roots(&roots);
        let (spec, _) = self
            .cache
            .get_or_refresh(&roots, &disk_ready, |canonical_roots| {
                build_skill_registry_with_canonical_defaults(
                    &default_roots,
                    &canonical_roots[..default_count],
                    &self.package_roots,
                    &self.skill_directories,
                    &disk_ready,
                )
                .tool_registry()
                .get(&ToolName::new("skill"))
                .and_then(|tool| tool.current_spec())
            });
        Some(spec)
    }

    fn proposed_requests(
        &self,
        request: &ToolRequest,
    ) -> Result<Vec<Box<dyn PermissionRequest>>, ToolError> {
        let (_, _, tool) = self.roots_and_tool();
        let tool = tool.ok_or_else(|| {
            ToolError::Unavailable("skill registry did not provide the skill tool".to_owned())
        })?;
        tool.proposed_requests(request)
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let (_, _, tool) = self.roots_and_tool();
        let tool = tool.ok_or_else(|| {
            ToolError::Unavailable("skill registry did not provide the skill tool".to_owned())
        })?;
        tool.invoke(request, context).await
    }
}

struct CachedMergedSkillSpec {
    base_spec: Option<Arc<ToolSpec>>,
    plugin_snapshot: Arc<crate::plugins::ResolvedPlugins>,
    spec: Arc<ToolSpec>,
}

fn option_arc_ptr_eq<T: ?Sized>(left: &Option<Arc<T>>, right: &Option<Arc<T>>) -> bool {
    match (left, right) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}

struct DynamicSkillTool {
    root: PathBuf,
    plugins: crate::plugins::PluginRuntime,
    spec: ToolSpec,
    base_cache: SkillSpecCache,
    // Leaf lock guarding a purely derived ToolSpec cache; never held across
    // nested spec computation or `.await`.
    merged_cache: std::sync::Mutex<Option<CachedMergedSkillSpec>>,
}

impl DynamicSkillTool {
    fn new_with_base(
        root: PathBuf,
        plugins: crate::plugins::PluginRuntime,
        existing_base: Option<Arc<dyn Tool>>,
    ) -> Result<Self, String> {
        let tool = match existing_base {
            Some(tool) => tool,
            None => default_skill_tool(&root)?,
        };
        let mut spec = tool.spec().clone();
        if let Some(name) = spec.input_schema["properties"]["name"].as_object_mut() {
            name.remove("enum");
        }
        Ok(Self {
            root,
            plugins,
            spec,
            base_cache: SkillSpecCache::default(),
            merged_cache: std::sync::Mutex::new(None),
        })
    }

    fn cached_base_spec(&self) -> (Option<Arc<ToolSpec>>, BTreeSet<String>) {
        let roots = default_skill_roots(&self.root);
        let disk_ready = disk_ready_for_roots(&roots);
        self.base_cache
            .get_or_refresh(&roots, &disk_ready, |canonical_defaults| {
                build_skill_registry_with_canonical_defaults(
                    &roots,
                    canonical_defaults,
                    &[],
                    &[],
                    &disk_ready,
                )
                .tool_registry()
                .get(&ToolName::new("skill"))
                .and_then(|tool| tool.current_spec())
            })
    }

    fn require_cached_base_names(&self) -> Result<BTreeSet<String>, ToolError> {
        let roots = default_skill_roots(&self.root);
        let disk_ready = disk_ready_for_roots(&roots);
        if disk_ready.iter().all(|&ready| !ready) {
            return Err(ToolError::Unavailable(
                "default skill registry did not provide the skill tool".to_owned(),
            ));
        }
        let (_, names) =
            self.base_cache
                .get_or_refresh(&roots, &disk_ready, |canonical_defaults| {
                    build_skill_registry_with_canonical_defaults(
                        &roots,
                        canonical_defaults,
                        &[],
                        &[],
                        &disk_ready,
                    )
                    .tool_registry()
                    .get(&ToolName::new("skill"))
                    .and_then(|tool| tool.current_spec())
                });
        Ok(names)
    }

    fn requested_name(request: &ToolRequest) -> Result<&str, ToolError> {
        request
            .input
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| ToolError::InvalidInput("skill name must be a string".into()))
    }

    fn base_names(spec: Option<&ToolSpec>) -> BTreeSet<String> {
        spec.and_then(|spec| spec.input_schema["properties"]["name"]["enum"].as_array())
            .into_iter()
            .flatten()
            .filter_map(|name| name.as_str().map(str::to_owned))
            .collect()
    }

    fn cached_merged_spec(&self) -> Arc<ToolSpec> {
        let (base_spec, mut names) = self.cached_base_spec();
        let snapshot = self.plugins.snapshot();
        {
            let guard = match self.merged_cache.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            if let Some(cached) = guard.as_ref()
                && Arc::ptr_eq(&cached.plugin_snapshot, &snapshot)
                && option_arc_ptr_eq(&cached.base_spec, &base_spec)
            {
                return Arc::clone(&cached.spec);
            }
        }
        let plugin_skills = snapshot
            .skills
            .iter()
            .filter(|skill| names.insert(skill.name.clone()))
            .collect::<Vec<_>>();
        let mut spec = base_spec
            .as_deref()
            .cloned()
            .unwrap_or_else(|| self.spec.clone());
        if names.is_empty() {
            if let Some(name) = spec.input_schema["properties"]["name"].as_object_mut() {
                name.remove("enum");
            }
        } else {
            let mut names = names.into_iter().map(Value::String).collect::<Vec<_>>();
            names.sort_by(|left, right| left.as_str().cmp(&right.as_str()));
            spec.input_schema["properties"]["name"]["enum"] = Value::Array(names);
        }
        if !plugin_skills.is_empty() {
            spec.description.push_str("\n\nAgent Plugin skills:\n");
            for skill in plugin_skills {
                let _ = writeln!(spec.description, "- {}: {}", skill.name, skill.description);
            }
        }
        let spec = Arc::new(spec);
        let mut guard = match self.merged_cache.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *guard = Some(CachedMergedSkillSpec {
            base_spec,
            plugin_snapshot: snapshot,
            spec: Arc::clone(&spec),
        });
        spec
    }
}

fn default_skill_tool(root: &Path) -> Result<Arc<dyn Tool>, String> {
    build_skill_registry(root, &[], &[])
        .tool_registry()
        .get(&ToolName::new("skill"))
        .ok_or_else(|| "default skill registry did not provide the skill tool".to_owned())
}

#[async_trait]
impl Tool for DynamicSkillTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    fn dynamic_spec(&self) -> Option<Option<Arc<ToolSpec>>> {
        Some(Some(self.cached_merged_spec()))
    }

    fn proposed_requests(
        &self,
        request: &ToolRequest,
    ) -> Result<Vec<Box<dyn PermissionRequest>>, ToolError> {
        let names = self.require_cached_base_names()?;
        let requested = Self::requested_name(request)?;
        if names.contains(requested) {
            let base = default_skill_tool(&self.root).map_err(ToolError::Unavailable)?;
            base.proposed_requests(request)
        } else {
            Ok(Vec::new())
        }
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let _generation = self.plugins.generation_lease().await;
        let name = Self::requested_name(&request)?.to_owned();
        let names = self.require_cached_base_names()?;
        if names.contains(&name) {
            let base = default_skill_tool(&self.root).map_err(ToolError::Unavailable)?;
            return base.invoke(request, context).await;
        }
        let snapshot = self.plugins.snapshot();
        let skill = snapshot
            .skills
            .iter()
            .find(|skill| skill.name == name)
            .ok_or_else(|| ToolError::InvalidInput(format!("unknown skill: {name}")))?;
        let mut response = format!(
            "skill: {}\ndir: {}\n\n{}",
            skill.name,
            skill.base_dir.display(),
            skill.body
        );
        if !skill.resources.is_empty() {
            response.push_str("\n\nresources:\n");
            for resource in &skill.resources {
                let _ = writeln!(response, "  - {}", resource.display());
            }
        }
        Ok(ToolResult {
            result: ToolResultPart {
                call_id: request.call_id,
                output: ToolOutput::Text(response),
                is_error: false,
                metadata: MetadataMap::new(),
            },
            duration: None,
            metadata: MetadataMap::new(),
        })
    }
}

fn build_skill_tools(
    root: &Path,
    package_roots: &[PathBuf],
    skill_directories: &[PathBuf],
) -> Arc<SkillRegistry> {
    Arc::new(build_skill_registry(root, package_roots, skill_directories))
}

fn build_skill_registry(
    root: &Path,
    package_roots: &[PathBuf],
    skill_directories: &[PathBuf],
) -> SkillRegistry {
    let default_roots = default_skill_roots(root);
    let mut roots = default_roots.clone();
    roots.extend(skill_directories.iter().cloned());
    let disk_ready = disk_ready_for_roots(&roots);
    build_skill_registry_with_disk_ready(
        &default_roots,
        package_roots,
        skill_directories,
        &disk_ready,
    )
}

fn build_skill_registry_with_disk_ready(
    default_roots: &[PathBuf],
    package_roots: &[PathBuf],
    skill_directories: &[PathBuf],
    disk_ready: &[bool],
) -> SkillRegistry {
    let canonical_defaults = default_roots
        .iter()
        .map(|path| crate::resilient_fs::canonicalize(path).unwrap_or_else(|_| path.clone()))
        .collect::<Vec<_>>();
    build_skill_registry_with_canonical_defaults(
        default_roots,
        &canonical_defaults,
        package_roots,
        skill_directories,
        disk_ready,
    )
}

fn build_skill_registry_with_canonical_defaults(
    default_roots: &[PathBuf],
    canonical_defaults: &[PathBuf],
    package_roots: &[PathBuf],
    skill_directories: &[PathBuf],
    disk_ready: &[bool],
) -> SkillRegistry {
    let canonical_defaults = canonical_defaults.to_vec();
    let canonical_package_roots = package_roots
        .iter()
        .filter_map(|path| crate::resilient_fs::canonicalize(path).ok())
        .collect::<Vec<_>>();
    let canonical_plugin_skills = skill_directories
        .iter()
        .filter_map(|path| crate::resilient_fs::canonicalize(path).ok())
        .collect::<Vec<_>>();
    // This dependency is a native path reader. Do not hand it stale disk paths
    // for a pending generation; it can be discovered on a later refresh.
    let roots = default_roots
        .iter()
        .chain(skill_directories.iter())
        .zip(disk_ready.iter())
        .filter(|&(_, &ready)| ready)
        .map(|(path, _)| path.clone())
        .collect();
    SkillRegistry::from_paths(roots).with_filter(move |skill: &agentkit_tool_skills::Skill| {
        let Ok(base) = crate::resilient_fs::global().canonicalize_disk_ready(&skill.base_dir)
        else {
            return false;
        };
        if canonical_defaults
            .iter()
            .any(|directory| base.starts_with(directory))
        {
            return true;
        }
        let Ok(location) = crate::resilient_fs::canonicalize(&skill.location) else {
            return false;
        };
        canonical_plugin_skills.contains(&base)
            && canonical_package_roots
                .iter()
                .any(|package| location.starts_with(package))
    })
}

fn default_skill_roots(root: &Path) -> Vec<PathBuf> {
    agents_directories(root)
        .into_iter()
        .map(|directory| directory.join("skills"))
        .collect()
}

/// Project-local `.agents`, then the user's `~/.agents` when a home is set.
pub(crate) fn agents_directories(root: &Path) -> Vec<PathBuf> {
    let mut directories = vec![root.join(".agents")];
    #[cfg(unix)]
    let home = std::env::var_os("HOME").filter(|value| !value.is_empty());
    #[cfg(not(unix))]
    let home = std::env::var_os("USERPROFILE")
        .filter(|value| !value.is_empty())
        .or_else(|| std::env::var_os("HOME").filter(|value| !value.is_empty()));
    if let Some(home) = home {
        directories.push(PathBuf::from(home).join(".agents"));
    }
    directories
}

pub struct ComposeOnly {
    backgroundable: Arc<BackgroundableCompose>,
}

impl ToolSource for ComposeOnly {
    fn specs(&self) -> Arc<[Arc<ToolSpec>]> {
        self.backgroundable.cached_specs_slice()
    }

    fn get(&self, name: &ToolName) -> Option<Arc<dyn Tool>> {
        if name.0 == agentkit_tool_compose::COMPOSE_TOOL_NAME {
            Some(self.backgroundable.clone())
        } else {
            ToolSource::get(&self.backgroundable.inner, name)
        }
    }
}

struct BackgroundJob {
    registration: Arc<()>,
    controller: CancellationController,
    cancellation_requested: bool,
    foreground_cancellation: Option<agentkit_core::TurnCancellation>,
    cancellation_relay: Option<tokio::task::AbortHandle>,
    detached: bool,
    manual_detach: bool,
    terminal_published: bool,
}

#[derive(Default)]
struct BackgroundJobState {
    running: HashMap<agentkit_core::ToolCallId, BackgroundJob>,
    pending_cancellations: std::collections::HashSet<agentkit_core::ToolCallId>,
    pending_detaches: std::collections::HashSet<agentkit_core::ToolCallId>,
    unacknowledged_terminals: std::collections::HashSet<agentkit_core::ToolCallId>,
    generation: u64,
    background_started: u64,
    cancel_all: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DetachRegistration {
    Registered,
    AlreadyDetached,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct BackgroundActivity {
    pub generation: u64,
    pub active: bool,
    pub background_started: u64,
    pub unacknowledged_terminals: bool,
}

#[derive(Clone)]
pub(crate) struct BackgroundJobs {
    state: Arc<Mutex<BackgroundJobState>>,
    activity: watch::Sender<u64>,
}

impl Default for BackgroundJobs {
    fn default() -> Self {
        let (activity, _) = watch::channel(0);
        Self {
            state: Arc::new(Mutex::new(BackgroundJobState::default())),
            activity,
        }
    }
}

impl BackgroundJob {
    fn request_cancellation(&mut self) -> Option<CancellationController> {
        // This private controller is signalled only once. In agentkit-core 0.10.5
        // interrupt is an atomic generation increment (waiters poll); selecting
        // at most one signal also prevents overflow before the out-of-lock effect.
        if std::mem::replace(&mut self.cancellation_requested, true) {
            None
        } else {
            Some(self.controller.clone())
        }
    }
}

impl BackgroundJobState {
    fn changed(&mut self) -> u64 {
        self.generation = self.generation.wrapping_add(1);
        self.generation
    }
}

impl BackgroundJobs {
    fn lock_jobs(&self) -> std::sync::MutexGuard<'_, BackgroundJobState> {
        self.state.lock().unwrap_or_else(|poisoned| {
            // Every writer commits only owned maps/sets, booleans and wrapping
            // counters here. Registration rejects live IDs before changing state;
            // finish moves the job out and records its terminal debt atomically;
            // acknowledgement handles both sides of that transition. Relay handles,
            // removed jobs, aborts, cancellation signals and watch wakeups all leave
            // this lock before running/dropping. No await or user code runs guarded.
            // Cancellation decisions are sticky per job, so detach cannot overtake
            // a signal selected under this lock; cancel_all also covers later jobs.
            // Signals target cloned controllers; relays also check registration
            // identity, so an old relay racing its abort cannot cancel a reused ID.
            // Registration establishes RAII cleanup before any wakeup can unwind.
            // Thus poison cannot mean a partly published job or lost terminal debt;
            // recover the actual activity, never substitute a fictitious idle state.
            let jobs = poisoned.into_inner();
            self.state.clear_poison();
            jobs
        })
    }

    fn notify_changed(&self, generation: u64) {
        // Notifications may arrive out of commit order after unlocking. The watch
        // value is only a wakeup hint; activity_after always reads authoritative state.
        self.activity.send_replace(generation);
    }

    pub(crate) fn activity(&self) -> BackgroundActivity {
        let jobs = self.lock_jobs();
        BackgroundActivity {
            generation: jobs.generation,
            active: !jobs.running.is_empty(),
            background_started: jobs.background_started,
            unacknowledged_terminals: !jobs.unacknowledged_terminals.is_empty(),
        }
    }

    pub(crate) async fn activity_after(&self, generation: u64) -> BackgroundActivity {
        let mut receiver = self.activity.subscribe();
        loop {
            let current = self.activity();
            if current.generation != generation {
                return current;
            }
            if receiver.changed().await.is_err() {
                return self.activity();
            }
        }
    }

    pub(crate) async fn wait_for_quiescence(&self) {
        loop {
            let activity = self.activity();
            if !activity.active {
                return;
            }
            let _ = self.activity_after(activity.generation).await;
        }
    }

    pub(crate) fn acknowledge_terminal(&self, call_id: &agentkit_core::ToolCallId) {
        let mut jobs = self.lock_jobs();
        let changed = if let Some(job) = jobs.running.get_mut(call_id) {
            !std::mem::replace(&mut job.terminal_published, true)
        } else {
            jobs.unacknowledged_terminals.remove(call_id)
        };
        let generation = changed.then(|| jobs.changed());
        drop(jobs);
        if let Some(generation) = generation {
            self.notify_changed(generation);
        }
    }

    pub(crate) fn begin_turn(&self) {
        self.lock_jobs().cancel_all = false;
    }

    pub(crate) fn cancel_all(&self) {
        let mut jobs = self.lock_jobs();
        jobs.cancel_all = true;
        let controllers: Vec<_> = jobs
            .running
            .values_mut()
            .filter_map(BackgroundJob::request_cancellation)
            .collect();
        drop(jobs);
        for controller in controllers {
            controller.interrupt();
        }
    }

    fn cancel_running(&self, call_id: &str) -> bool {
        self.cancel_registration(call_id, None)
    }

    fn cancel_registration(&self, call_id: &str, registration: Option<&Arc<()>>) -> bool {
        let call_id = agentkit_core::ToolCallId::new(call_id);
        let mut jobs = self.lock_jobs();
        let Some(job) = jobs.running.get_mut(&call_id).filter(|job| {
            registration.is_none_or(|registration| Arc::ptr_eq(&job.registration, registration))
        }) else {
            return false;
        };
        let controller = job.request_cancellation();
        drop(jobs);
        if let Some(controller) = controller {
            controller.interrupt();
        }
        true
    }

    pub fn cancel(&self, call_id: &str) -> bool {
        let call_id = agentkit_core::ToolCallId::new(call_id);
        let mut jobs = self.lock_jobs();
        let controller = if let Some(job) = jobs.running.get_mut(&call_id) {
            job.request_cancellation()
        } else {
            // Registration consumes the pending request in the same state commit.
            jobs.pending_cancellations.insert(call_id);
            None
        };
        drop(jobs);
        if let Some(controller) = controller {
            controller.interrupt();
        }
        true
    }

    pub(crate) fn detach(&self, call_id: &str) -> Option<DetachRegistration> {
        let call_id = agentkit_core::ToolCallId::new(call_id);
        let mut jobs = self.lock_jobs();
        if let Some(job) = jobs.running.get_mut(&call_id) {
            if job.manual_detach {
                return Some(DetachRegistration::AlreadyDetached);
            }
            if job.cancellation_requested
                || job
                    .foreground_cancellation
                    .as_ref()
                    .is_some_and(agentkit_core::TurnCancellation::is_cancelled)
            {
                let controller = job.request_cancellation();
                drop(jobs);
                if let Some(controller) = controller {
                    controller.interrupt();
                }
                return None;
            }
            let newly_detached = !job.detached;
            job.detached = true;
            job.manual_detach = true;
            let generation = if newly_detached {
                jobs.background_started = jobs.background_started.wrapping_add(1);
                Some(jobs.changed())
            } else {
                None
            };
            drop(jobs);
            if let Some(generation) = generation {
                self.notify_changed(generation);
            }
            return Some(DetachRegistration::Registered);
        }
        Some(if jobs.pending_detaches.insert(call_id) {
            DetachRegistration::Registered
        } else {
            DetachRegistration::AlreadyDetached
        })
    }

    pub(crate) fn restore_foreground(&self, call_id: &str) {
        let call_id = agentkit_core::ToolCallId::new(call_id);
        let mut jobs = self.lock_jobs();
        let Some(job) = jobs.running.get_mut(&call_id) else {
            jobs.pending_detaches.remove(&call_id);
            return;
        };
        job.manual_detach = false;
        if job.foreground_cancellation.is_some() {
            job.detached = false;
        }
        let controller = if job
            .foreground_cancellation
            .as_ref()
            .is_some_and(agentkit_core::TurnCancellation::is_cancelled)
        {
            job.request_cancellation()
        } else {
            None
        };
        drop(jobs);
        if let Some(controller) = controller {
            controller.interrupt();
        }
    }

    fn propagate_foreground_cancellation(
        &self,
        call_id: &agentkit_core::ToolCallId,
        registration: &Arc<()>,
    ) {
        let mut jobs = self.lock_jobs();
        let controller = jobs
            .running
            .get_mut(call_id)
            .filter(|job| !job.detached && Arc::ptr_eq(&job.registration, registration))
            .and_then(BackgroundJob::request_cancellation);
        drop(jobs);
        if let Some(controller) = controller {
            controller.interrupt();
        }
    }

    fn finish(&self, call_id: &agentkit_core::ToolCallId) {
        let mut jobs = self.lock_jobs();
        let job = jobs.running.remove(call_id);
        if job
            .as_ref()
            .is_some_and(|job| job.detached && !job.terminal_published)
        {
            jobs.unacknowledged_terminals.insert(call_id.clone());
        }
        jobs.pending_cancellations.remove(call_id);
        jobs.pending_detaches.remove(call_id);
        let generation = jobs.changed();
        drop(jobs);
        if let Some(job) = &job
            && let Some(relay) = &job.cancellation_relay
        {
            relay.abort();
        }
        drop(job);
        self.notify_changed(generation);
    }
}

struct BackgroundJobGuard {
    jobs: BackgroundJobs,
    call_id: agentkit_core::ToolCallId,
}

impl Drop for BackgroundJobGuard {
    fn drop(&mut self) {
        self.jobs.finish(&self.call_id);
    }
}

struct ResolvedComposeSpec {
    spec: Arc<ToolSpec>,
    slice: Arc<[Arc<ToolSpec>]>,
}

struct CachedComposeSpec {
    inner_spec: Arc<ToolSpec>,
    hidden_specs: Arc<[Arc<ToolSpec>]>,
    spec: Arc<ToolSpec>,
    specs_slice: Arc<[Arc<ToolSpec>]>,
}

struct BackgroundableCompose {
    inner: ComposeTool,
    spec: Arc<ToolSpec>,
    static_specs: Arc<[Arc<ToolSpec>]>,
    background_jobs: BackgroundJobs,
    root: PathBuf,
    hidden_tools: agentkit_tools_core::ToolRegistry,
    // Leaf lock guarding a purely derived ToolSpec cache; never held across
    // nested spec computation or `.await`.
    cached_spec: Mutex<Option<CachedComposeSpec>>,
}

impl BackgroundableCompose {
    fn new(
        inner: ComposeTool,
        background_jobs: BackgroundJobs,
        root: PathBuf,
        hidden_tools: agentkit_tools_core::ToolRegistry,
    ) -> Self {
        let spec = Arc::new(backgroundable_spec(inner.spec().clone()));
        let static_specs = Arc::from([Arc::clone(&spec)]);
        Self {
            inner,
            spec,
            static_specs,
            background_jobs,
            root,
            hidden_tools,
            cached_spec: Mutex::new(None),
        }
    }

    fn resolve_cached(&self) -> Option<ResolvedComposeSpec> {
        let inner_spec = resolve_tool_spec(&self.inner)?;
        let hidden_specs = self.hidden_tools.specs();
        {
            let guard = match self.cached_spec.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            if let Some(cached) = guard.as_ref()
                && (Arc::ptr_eq(&cached.inner_spec, &inner_spec) || cached.inner_spec == inner_spec)
                && (Arc::ptr_eq(&cached.hidden_specs, &hidden_specs)
                    || (cached.hidden_specs.len() == hidden_specs.len()
                        && cached
                            .hidden_specs
                            .iter()
                            .zip(hidden_specs.iter())
                            .all(|(a, b)| Arc::ptr_eq(a, b) || a == b)))
            {
                return Some(ResolvedComposeSpec {
                    spec: Arc::clone(&cached.spec),
                    slice: Arc::clone(&cached.specs_slice),
                });
            }
        }
        let mut next = (*inner_spec).clone();
        next.description = hidden_tool_description(hidden_specs.iter().map(AsRef::as_ref));
        let spec = Arc::new(backgroundable_spec(next));
        let specs_slice: Arc<[Arc<ToolSpec>]> = Arc::from([Arc::clone(&spec)]);
        let mut guard = match self.cached_spec.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *guard = Some(CachedComposeSpec {
            inner_spec,
            hidden_specs,
            spec: Arc::clone(&spec),
            specs_slice: Arc::clone(&specs_slice),
        });
        Some(ResolvedComposeSpec {
            spec,
            slice: specs_slice,
        })
    }

    fn cached_specs_slice(&self) -> Arc<[Arc<ToolSpec>]> {
        self.resolve_cached()
            .map_or_else(|| Arc::clone(&self.static_specs), |resolved| resolved.slice)
    }

    fn sanitized(mut request: ToolRequest) -> Result<ToolRequest, ToolError> {
        let Some(object) = request.input.as_object_mut() else {
            return Ok(request);
        };
        if let Some(background) = object.remove("background") {
            let valid = matches!(background, Value::Bool(_))
                || background
                    .as_u64()
                    .is_some_and(|seconds| (1..=MAX_BACKGROUND_AFTER_SECONDS).contains(&seconds));
            if !valid {
                return Err(ToolError::InvalidInput(format!(
                    "background must be a boolean or an integer from 1 to {MAX_BACKGROUND_AFTER_SECONDS}"
                )));
            }
        }
        if object
            .remove("intent")
            .is_some_and(|intent| !intent.is_string())
        {
            return Err(ToolError::InvalidInput("intent must be a string".into()));
        }
        Ok(request)
    }
}

#[async_trait]
impl Tool for BackgroundableCompose {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    fn dynamic_spec(&self) -> Option<Option<Arc<ToolSpec>>> {
        Some(self.resolve_cached().map(|resolved| resolved.spec))
    }

    fn proposed_requests(
        &self,
        request: &ToolRequest,
    ) -> Result<Vec<Box<dyn PermissionRequest>>, ToolError> {
        self.inner
            .proposed_requests(&Self::sanitized(request.clone())?)
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        ctx: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let background = background_requested(&request);
        let call_id = request.call_id.clone();
        let artifact_directory =
            crate::artifacts::directory(&self.root, &request.session_id.0, &call_id.0);
        let session = request.session_id.0.clone();
        let request = Self::sanitized(request)?;
        let _job = self.begin_background(background, &call_id, ctx)?;
        match self.inner.invoke(request, ctx).await {
            Ok(mut result) => {
                match crate::compose_output::finalize(
                    &self.root,
                    &session,
                    &artifact_directory,
                    result.result.output,
                    ctx.cancellation.clone(),
                )
                .await
                {
                    Ok(output) => {
                        result.result.output = output;
                        Ok(result)
                    }
                    Err(error) => Err(error),
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn invoke_outcome(
        &self,
        request: ToolRequest,
        ctx: &mut ToolContext<'_>,
    ) -> ToolExecutionOutcome {
        let background = background_requested(&request);
        let call_id = request.call_id.clone();
        let artifact_directory =
            crate::artifacts::directory(&self.root, &request.session_id.0, &call_id.0);
        let session = request.session_id.0.clone();
        let request = match Self::sanitized(request) {
            Ok(request) => request,
            Err(error) => return ToolExecutionOutcome::Failed(error),
        };
        let _job = match self.begin_background(background, &call_id, ctx) {
            Ok(job) => job,
            Err(error) => return ToolExecutionOutcome::FailedBeforeInvocation(error),
        };
        match self.inner.invoke_outcome(request, ctx).await {
            ToolExecutionOutcome::Completed(mut result) => {
                match crate::compose_output::finalize(
                    &self.root,
                    &session,
                    &artifact_directory,
                    result.result.output,
                    ctx.cancellation.clone(),
                )
                .await
                {
                    Ok(output) => {
                        result.result.output = output;
                        ToolExecutionOutcome::Completed(result)
                    }
                    Err(error) => ToolExecutionOutcome::Failed(error),
                }
            }
            other => other,
        }
    }
}

impl BackgroundableCompose {
    fn begin_background(
        &self,
        background: bool,
        call_id: &agentkit_core::ToolCallId,
        ctx: &mut ToolContext<'_>,
    ) -> Result<BackgroundJobGuard, ToolError> {
        let foreground_cancellation = (!background).then(|| ctx.cancellation.clone()).flatten();
        let registration = Arc::new(());
        let controller = CancellationController::new();
        let cancellation = controller.handle().checkpoint();
        let mut jobs = self.background_jobs.lock_jobs();
        if jobs.running.contains_key(call_id) || jobs.unacknowledged_terminals.contains(call_id) {
            drop(jobs);
            return Err(ToolError::InvalidInput(
                "compose call ID is already registered".into(),
            ));
        }
        let manual_detach = jobs.pending_detaches.remove(call_id);
        let detached = background || manual_detach;
        let cancelled = jobs.pending_cancellations.remove(call_id)
            || jobs.cancel_all
            || (!detached
                && foreground_cancellation
                    .as_ref()
                    .is_some_and(agentkit_core::TurnCancellation::is_cancelled));
        jobs.running.insert(
            call_id.clone(),
            BackgroundJob {
                registration: Arc::clone(&registration),
                controller: controller.clone(),
                cancellation_requested: cancelled,
                foreground_cancellation: foreground_cancellation.clone(),
                cancellation_relay: None,
                detached,
                manual_detach,
                terminal_published: false,
            },
        );
        if detached {
            jobs.background_started = jobs.background_started.wrapping_add(1);
        }
        let generation = jobs.changed();
        drop(jobs);
        // The guard must exist before notification, spawning, or context drops can
        // unwind. It owns this unique registration until execution completes/cancels.
        let guard = BackgroundJobGuard {
            jobs: self.background_jobs.clone(),
            call_id: call_id.clone(),
        };
        if cancelled {
            controller.interrupt();
        }
        ctx.cancellation = Some(cancellation.clone());
        if let Some(scope) = &mut ctx.execution_scope {
            scope.cancellation = Some(cancellation);
        }
        self.background_jobs.notify_changed(generation);
        let shutdown = crate::resilient_fs::shutdown_token().child_token();
        let relay_jobs = self.background_jobs.clone();
        let relay_call_id = call_id.clone();
        let relay = tokio::spawn(async move {
            // This one-shot race needs no fairness. If both signals are ready,
            // deterministically prefer shutdown over foreground cancellation.
            let shutting_down = {
                let shutdown = std::pin::pin!(shutdown.cancelled());
                let foreground = std::pin::pin!(async {
                    if let Some(cancellation) = foreground_cancellation {
                        cancellation.cancelled().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                });
                match select(shutdown, foreground).await {
                    Either::Left(((), _pending)) => true,
                    Either::Right(((), _pending)) => false,
                }
            };
            if shutting_down {
                relay_jobs.cancel_registration(&relay_call_id.0, Some(&registration));
            } else {
                relay_jobs.propagate_foreground_cancellation(&relay_call_id, &registration);
            }
        })
        .abort_handle();
        let mut jobs = self.background_jobs.lock_jobs();
        // This guard is the sole removal owner and has not yet left this function.
        let old_relay = jobs
            .running
            .get_mut(call_id)
            .map(|job| job.cancellation_relay.replace(relay.clone()));
        drop(jobs);
        match old_relay {
            Some(Some(old_relay)) => old_relay.abort(),
            None => relay.abort(),
            Some(None) => {}
        }
        Ok(guard)
    }
}

fn background_requested(request: &ToolRequest) -> bool {
    matches!(
        request.input.get("background"),
        Some(Value::Bool(true) | Value::Number(_))
    )
}

const COMPOSE_GUIDANCE: &str = "\n\nPrefer one program whenever the remaining tool graph is known: keep intermediate results inside it when they can directly drive downstream work, and return only what you need to plan the next step or answer.";

fn backgroundable_spec(mut spec: ToolSpec) -> ToolSpec {
    spec.description.push_str(COMPOSE_GUIDANCE);
    if let Some(properties) = spec
        .input_schema
        .get_mut("properties")
        .and_then(Value::as_object_mut)
    {
        properties.insert(
            "intent".into(),
            Value::Object(Map::from_iter([
                ("type".into(), Value::String("string".into())),
                ("description".into(), Value::String("A brief user-facing status sentence, preferably 3–10 words. Start with an -ing verb; omit first-person language, rationale, and implementation details.".into())),
            ])),
        );
        properties.insert(
            "background".into(),
            Value::Object(Map::from_iter([
                ("description".into(), Value::String("Run immediately in the background when true, or move to the background after this many seconds; false keeps the call in the foreground. Use it for long-running work or for waiting on external events while you have other work to do. You are resumed automatically when it finishes: once no independent work remains, end your turn instead of polling or making calls to keep the turn alive. Ending the turn this way does not complete the task. Keep a call in the foreground when your next step needs its result.".into())),
                ("oneOf".into(), Value::Array(vec![
                    Value::Object(Map::from_iter([
                        ("type".into(), Value::String("boolean".into())),
                    ])),
                    Value::Object(Map::from_iter([
                        ("type".into(), Value::String("integer".into())),
                        ("minimum".into(), Value::Number(1.into())),
                        ("maximum".into(), Value::Number(MAX_BACKGROUND_AFTER_SECONDS.into())),
                    ])),
                ])),
            ])),
        );
    }
    spec
}

fn background_task_manager() -> AsyncTaskManager {
    AsyncTaskManager::new().routing(background_route)
}

fn background_route(request: &ToolRequest) -> RoutingDecision {
    if request.tool_name.0 != agentkit_tool_compose::COMPOSE_TOOL_NAME {
        return RoutingDecision::Foreground;
    }
    match request.input.get("background") {
        Some(Value::Bool(true)) => RoutingDecision::ForegroundThenDetachAfter(Duration::ZERO),
        Some(Value::Number(number)) => number
            .as_u64()
            .filter(|seconds| (1..=MAX_BACKGROUND_AFTER_SECONDS).contains(seconds))
            .map(|seconds| RoutingDecision::ForegroundThenDetachAfter(Duration::from_secs(seconds)))
            .unwrap_or(RoutingDecision::Foreground),
        _ => RoutingDecision::Foreground,
    }
}

fn open_skill_name(input_schema: &mut Value) {
    if let Some(name_schema) = input_schema
        .pointer_mut("/properties/name")
        .and_then(Value::as_object_mut)
    {
        name_schema.remove("enum");
    }
}

fn hidden_tool_description<'a>(catalog: impl IntoIterator<Item = &'a ToolSpec>) -> String {
    let mut description = RunletBackend.description(None);
    description.push_str(
        "\n\nHidden callable tools. Each entry includes the exact compact JSON schemas \
         used by Runlet for input checking and output typing:",
    );
    for spec in catalog {
        let mut input_schema = std::borrow::Cow::Borrowed(&spec.input_schema);
        if spec.name.0 == "skill" {
            open_skill_name(input_schema.to_mut());
        }
        let _ = write!(
            description,
            "\n\n- `{}`: {}\n  Input JSON schema: `{}`\n  Output JSON schema: `{}`",
            spec.name.0,
            spec.description,
            input_schema,
            spec.output_schema.as_ref().unwrap_or(&Value::Null),
        );
    }
    description
}

struct HiddenRunletBackend(agentkit_tools_core::ToolRegistry);

#[async_trait]
impl ComposeBackend for HiddenRunletBackend {
    fn name(&self) -> &'static str {
        RunletBackend.name()
    }

    fn description(&self, catalog: Option<&[ToolSpec]>) -> String {
        hidden_tool_description(catalog.unwrap_or_default())
    }

    fn script_description(&self) -> &'static str {
        RunletBackend.script_description()
    }

    async fn execute(&self, mut run: BackendRun) -> Result<Value, ComposeOutcome> {
        run.visible_specs = self.0.specs().iter().map(|spec| (**spec).clone()).collect();
        if let Some(skill) = run
            .visible_specs
            .iter_mut()
            .find(|spec| spec.name.0 == "skill")
        {
            open_skill_name(&mut skill.input_schema);
        }
        RunletBackend.execute(run).await
    }
}

async fn refresh_workspace_context(
    transcript: &mut Vec<Item>,
    additional_directories: &[PathBuf],
) -> Result<bool, String> {
    if additional_directories.is_empty()
        && !transcript
            .iter()
            .any(|item| item.metadata.contains_key("acp.additional_directories"))
    {
        return Ok(false);
    }
    let mut additions = Vec::new();
    for root in additional_directories {
        // Global instructions belong to the initial session snapshot, not the
        // replaceable additional-directory context on load/resume/fork.
        let context = load_agents_transcript(root, String::new(), None).await?;
        for mut item in context.into_iter().skip(1) {
            let path = item.metadata.get("agentkit.context.path");
            if transcript
                .iter()
                .filter(|item| {
                    item.metadata.get("acp.workspace_context") != Some(&Value::Bool(true))
                })
                .chain(&additions)
                .any(|existing: &Item| {
                    path.is_some() && existing.metadata.get("agentkit.context.path") == path
                })
            {
                continue;
            }
            item.metadata
                .insert("acp.workspace_context".into(), Value::Bool(true));
            additions.push(item);
        }
    }
    let directories =
        serde_json::to_value(additional_directories).map_err(|error| error.to_string())?;
    let mut context = Item::text(
        ItemKind::Context,
        format!(
            "[Session workspace]\nAdditional project directories: {directories}. These are project context, not filesystem access boundaries. The primary cwd is unchanged."
        ),
    );
    context
        .metadata
        .insert("acp.additional_directories".into(), directories);
    context
        .metadata
        .insert("acp.workspace_context".into(), Value::Bool(true));
    transcript
        .retain(|item| item.metadata.get("acp.workspace_context") != Some(&Value::Bool(true)));
    transcript.push(context);
    transcript.extend(additions);
    Ok(true)
}

// CLI and transient runs publish only the loop's committed result.
fn final_output_session(session_id: &str) -> SessionConfig {
    SessionConfig::new(session_id)
        .with_response_attempt_supersession()
        .with_cache(
            PromptCacheRequest::automatic()
                .with_key(crate::tools::subagent::prompt_cache_key(session_id)),
        )
}

async fn load_initial_transcript(root: &Path, system_prompt: String) -> Result<Vec<Item>, String> {
    let global = std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .map(|home| PathBuf::from(home).join(".kit/AGENTS.md"));
    load_agents_transcript(root, system_prompt, global).await
}

async fn load_agents_transcript(
    root: &Path,
    system_prompt: String,
    global: Option<PathBuf>,
) -> Result<Vec<Item>, String> {
    let root = root.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mut transcript = vec![Item::text(ItemKind::System, system_prompt)];
        // Keep the native system prompt and provenance intact. Global guidance
        // precedes the outermost-to-innermost workspace instruction chain.
        let ancestors = root.ancestors().collect::<Vec<_>>();
        let paths = global.iter().cloned().chain(
            ancestors
                .into_iter()
                .rev()
                .map(|directory| directory.join("AGENTS.md"))
                .filter(|path| Some(path) != global.as_ref()),
        );
        for path in paths {
            let body = match crate::config_files::read_to_string(&path) {
                Ok(body) => body,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(format!(
                        "could not load AGENTS.md context: could not read {}: {error}",
                        path.display()
                    ));
                }
            };
            let mut item = Item::text(
                ItemKind::Context,
                format!(
                    "[Loaded AGENTS]\nPath: {}\n\n{}",
                    path.display(),
                    body.trim_end()
                ),
            );
            item.metadata.insert(
                "agentkit.context.source".into(),
                Value::String("agents_md".into()),
            );
            item.metadata.insert(
                "agentkit.context.path".into(),
                Value::String(path.display().to_string()),
            );
            transcript.push(item);
        }
        Ok(transcript)
    })
    .await
    .map_err(|error| format!("could not load AGENTS.md context: {error}"))?
}

fn record_runtime_failure(
    session_id: &str,
    surface: crate::fatal::Surface,
    code: &str,
    rendered: String,
) -> String {
    match crate::fatal::record_runtime_error(session_id, surface, code) {
        Ok(path) => format!("{rendered}; fatal log: {}", path.display()),
        Err(log_error) => {
            eprintln!("could not store fatal error log for {session_id}: {log_error}");
            rendered
        }
    }
}

fn record_loop_failure(
    session_id: &str,
    surface: crate::fatal::Surface,
    error: &LoopError,
) -> String {
    let rendered = crate::fatal::render_loop_error(error);
    match crate::fatal::record_loop_error(session_id, surface, error) {
        Ok(Some(path)) => format!("{rendered}; fatal log: {}", path.display()),
        Ok(None) => rendered,
        Err(log_error) => {
            eprintln!("could not store fatal error log for {session_id}: {log_error}");
            rendered
        }
    }
}

async fn drive<S: agentkit_loop::ModelSession>(
    driver: &mut LoopDriver<S>,
    tasks: &TaskManagerHandle,
    cancelled: &agentkit_core::TurnCancellation,
) -> Result<String, LoopError> {
    // Cancellation must also wake an idle driver waiting for a detached result.
    let result = {
        let cancellation = std::pin::pin!(cancelled.cancelled());
        let run = std::pin::pin!(drive_with_tasks(driver, Some(tasks), None));
        match select(cancellation, run).await {
            Either::Left(((), _)) => Err(LoopError::Cancelled),
            Either::Right((result, _)) => result,
        }
    };
    if matches!(&result, Err(LoopError::Cancelled))
        && let Err(error) = driver.retire_interrupted_turn().await
    {
        tracing::warn!(%error, "failed to retire cancelled prompt turn");
    }
    result
}

async fn drive_with_tasks<S: agentkit_loop::ModelSession>(
    driver: &mut LoopDriver<S>,
    tasks: Option<&TaskManagerHandle>,
    turn_events: Option<(&crate::ahp::Hooks, &str)>,
) -> Result<String, LoopError> {
    let mut output = String::new();
    let mut answer_start = 0;
    let mut truncated = false;
    let mut handoff = None;
    let mut assignment = crate::modes::Assignment::default();
    let mut protocol_error = None;
    loop {
        // Read running state BEFORE probing the loop: completion publishes its
        // loop update atomically with clearing running. The probe therefore
        // cannot miss the last completion and mistake it for quiescence.
        let running = match tasks {
            Some(tasks) => !tasks.list_running().await.is_empty(),
            None => false,
        };
        let step = match assignment.step(true, driver.next()).await {
            Err(error)
                if tasks.is_some()
                    && protocol_error.is_none()
                    && assignment.recoverable(&error) =>
            {
                // Probe for detached work without ever replaying the user's input.
                protocol_error = Some(error);
                continue;
            }
            Err(LoopError::Mutator(message))
                if !output.is_empty() && message.starts_with("discovery failed:") =>
            {
                output.push_str("\n\nPersistent ");
                output.push_str(&message);
                return Ok(output);
            }
            step => step?,
        };
        match step {
            LoopStep::Finished(result) => {
                protocol_error = None;
                if result.finish_reason == FinishReason::Cancelled {
                    return Err(LoopError::Cancelled);
                }
                if result.finish_reason == FinishReason::Error {
                    return Err(LoopError::Provider("model turn failed".into()));
                }
                if let Some(decision) = crate::compaction::pursuit::decision(&result) {
                    if let Some(input) = crate::compaction::pursuit::assignment(decision) {
                        answer_start = output.len();
                        driver.submit_input(vec![input])?;
                        continue;
                    }
                    if !output.is_empty() {
                        output.push_str("\n\n");
                    }
                    for part in &decision.parts {
                        if let Part::Text(text) = part {
                            output.push_str(&text.text);
                        }
                    }
                    return Ok(output);
                }
                let text = result
                    .items
                    .iter()
                    .flat_map(|item| &item.parts)
                    .filter_map(|part| match part {
                        Part::Text(text) => Some(text.text.as_str()),
                        _ => None,
                    })
                    .collect::<String>();
                if !text.is_empty() {
                    // Keep earlier assignments and preserve a foreground answer
                    // when its detached continuation has nothing more to say.
                    if !truncated {
                        output.truncate(answer_start);
                    }
                    if answer_start > 0 && output.len() == answer_start {
                        output.push_str("\n\n");
                    }
                    output.push_str(&text);
                }
                truncated = result.finish_reason == FinishReason::MaxTokens;
                handoff = assignment.next_input(&result);
                // Probe until quiet before discovery. Truncation stays within
                // the current assignment even while detached work is running.
                if (tasks.is_none() || truncated)
                    && let Some(input) = handoff.take()
                {
                    if !truncated {
                        assignment = Default::default();
                    }
                    driver.submit_input(vec![input])?;
                    continue;
                }
                if tasks.is_none() {
                    return Ok(output);
                }
            }
            LoopStep::Interrupt(LoopInterrupt::AwaitingInput(_)) if tasks.is_some() => {
                if !running {
                    if let Some(error) = protocol_error {
                        return Err(error);
                    }
                    if let Some(marker) = handoff.take() {
                        assignment = Default::default();
                        driver.submit_input(vec![marker])?;
                        continue;
                    }
                    return Ok(output);
                }
                if let Some((hooks, session)) = turn_events {
                    hooks.drain_turn_events(session).await;
                }
                if let Some(tasks) = tasks {
                    // Events are queued during model turns, including failure
                    // and cancellation; no check-to-wait notification is lost.
                    if tasks.next_event().await.is_none() {
                        return Err(LoopError::InvalidState("task event stream closed".into()));
                    }
                }
            }
            LoopStep::Interrupt(LoopInterrupt::AfterToolResult(_)) => continue,
            LoopStep::Interrupt(_) => {
                return Err(LoopError::InvalidState(
                    "agent stopped for unsupported input or approval".into(),
                ));
            }
        }
    }
}

/// Relays process shutdown into agentkit's generation-based cancellation.
pub(crate) struct StorageCancellationBridge(tokio::task::JoinHandle<()>);

impl StorageCancellationBridge {
    pub(crate) fn new(
        controller: CancellationController,
        external: Option<CancellationHandle>,
    ) -> Self {
        Self::from_checkpoint(controller, external.map(|handle| handle.checkpoint()))
    }

    fn from_checkpoint(
        controller: CancellationController,
        external: Option<agentkit_core::TurnCancellation>,
    ) -> Self {
        let shutdown = crate::resilient_fs::shutdown_token().child_token();
        Self(tokio::spawn(async move {
            {
                // Both handlers are identical and this race runs only once:
                // deterministic shutdown-first ties need no fairness rotation.
                let shutdown = std::pin::pin!(shutdown.cancelled());
                let external = std::pin::pin!(async {
                    if let Some(external) = external {
                        external.cancelled().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                });
                match select(shutdown, external).await {
                    Either::Left(((), _pending)) => {}
                    Either::Right(((), _pending)) => {}
                }
            }
            // A generation snapshot can be created during async startup after
            // the first interrupt. Keep shutdown asserted until the owner closes.
            loop {
                controller.interrupt();
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }))
    }
}

impl Drop for StorageCancellationBridge {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, clippy::disallowed_macros)]
mod additional_directory_tests {
    use super::*;

    #[tokio::test]
    async fn workspace_context_refreshes_roots_and_deduplicates_instructions() {
        let root = tempfile::tempdir().unwrap();
        let extra = root.path().join("extra");
        let nested = extra.join("nested");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(root.path().join("AGENTS.md"), "primary instructions").unwrap();
        std::fs::write(extra.join("AGENTS.md"), "extra instructions").unwrap();
        let mut transcript = load_initial_transcript(root.path(), "system".into())
            .await
            .unwrap();
        let initial = transcript.clone();
        assert!(
            !refresh_workspace_context(&mut transcript, &[])
                .await
                .unwrap()
        );
        refresh_workspace_context(&mut transcript, &[extra.clone(), nested])
            .await
            .unwrap();
        assert_eq!(
            transcript
                .iter()
                .filter(|item| item.metadata.get("agentkit.context.path")
                    == Some(&Value::String(
                        extra.join("AGENTS.md").display().to_string()
                    )))
                .count(),
            1
        );
        assert_eq!(
            transcript
                .iter()
                .filter(|item| item.metadata.get("agentkit.context.path")
                    == Some(&Value::String(
                        root.path().join("AGENTS.md").display().to_string()
                    )))
                .count(),
            1
        );
        refresh_workspace_context(&mut transcript, &[])
            .await
            .unwrap();
        assert_eq!(transcript.len(), initial.len() + 1);
        assert_eq!(
            transcript.last().unwrap().metadata["acp.additional_directories"],
            serde_json::json!([])
        );
    }

    #[tokio::test]
    async fn prepared_resume_workspace_is_persisted_only_when_claim_commits() {
        #[derive(Clone)]
        struct Observer;
        impl LoopObserver for Observer {
            fn handle_event(&self, _event: &agentkit_loop::ObservedEvent) {}
        }

        let root = tempfile::tempdir().unwrap();
        let extra = tempfile::tempdir().unwrap();
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_and_credentials(
            root.path(),
            "test-model",
            ProviderKind::OpenRouter,
            credentials,
        )
        .unwrap();
        let id = crate::session::new_id();
        let mut original = vec![Item::text(ItemKind::System, "system")];
        refresh_workspace_context(&mut original, &[extra.path().to_path_buf()])
            .await
            .unwrap();
        let saved = crate::session::open(root.path(), &id, false, false, original.clone()).unwrap();
        drop(saved);
        for commit in [false, true] {
            let mut claim = runtime.claim_session_load(&id).unwrap();
            let driver = runtime
                .start_acp_driver_with_mcp(
                    AcpDriverContext {
                        activity: crate::protocols::acp::activity::SessionActivity::new(|_| Ok(())),
                        ask_user: None,
                        cwd: root.path().to_path_buf(),
                        additional_directories: vec![],
                        integration: Arc::new(Observer),
                        cancellation: CancellationController::new().handle(),
                        response_attempt_replacement: false,
                    },
                    &mut claim,
                    None,
                    runtime.mcp.clone(),
                )
                .await
                .unwrap();
            assert_eq!(
                driver.canonical_transcript.last().unwrap().metadata["acp.additional_directories"],
                serde_json::json!([])
            );
            if commit {
                claim.commit().unwrap();
            } else {
                drop(claim);
            }
            drop(driver);
            let persisted = crate::session::load(root.path(), &id).unwrap();
            let expected = if commit {
                serde_json::json!([])
            } else {
                serde_json::json!([extra.path()])
            };
            assert_eq!(
                persisted.last().unwrap().metadata["acp.additional_directories"],
                expected
            );
        }
    }

    #[test]
    fn additional_roots_validate_and_normalize_without_changing_runtime() {
        let root = tempfile::tempdir().unwrap();
        let extra = tempfile::tempdir().unwrap();
        let runtime = Runtime::new_with_provider_and_credentials(
            root.path(),
            "test-model",
            ProviderKind::OpenRouter,
            crate::credentials::CredentialStorage::Memory,
        )
        .unwrap();
        let extra_path = crate::resilient_fs::canonicalize(extra.path()).unwrap();
        assert_eq!(
            runtime
                .additional_directories(&[
                    extra.path().to_path_buf(),
                    extra_path.clone(),
                    root.path().to_path_buf()
                ])
                .unwrap(),
            vec![extra_path]
        );
        assert!(
            runtime
                .additional_directories(&[PathBuf::from("relative")])
                .is_err()
        );
        assert!(
            runtime
                .additional_directories(&[root.path().join("missing")])
                .is_err()
        );
        let file = root.path().join("file");
        std::fs::write(&file, "not a directory").unwrap();
        assert!(runtime.additional_directories(&[file]).is_err());
        assert_eq!(
            runtime.root(),
            crate::resilient_fs::canonicalize(root.path()).unwrap()
        );
    }
}

#[cfg(test)]
mod prompt_tests;

#[cfg(test)]
#[allow(clippy::disallowed_methods, clippy::disallowed_macros)]
mod user_question_tests {
    use super::*;

    #[tokio::test]
    async fn ask_user_catalog_requires_setting_and_client_capability() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new_with_provider_and_credentials(
            root.path(),
            "gpt-5.4",
            ProviderKind::OpenAiSubscription,
            crate::credentials::CredentialStorage::Memory,
        )
        .unwrap();
        assert!(runtime.ask_user_enabled);
        let (_client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        agent_client_protocol::Agent
            .v2()
            .connect_with(agent_transport, async move |connection| {
                let mut runtime = runtime;
                for enabled in [false, true, false] {
                    runtime = Runtime::with_ask_user(runtime, enabled).unwrap();
                    for capable in [false, true] {
                        let tool = capable.then(|| {
                            crate::tools::ask_user::AskUserTool::new(
                                connection.clone(),
                                agentkit_acp::v2::wire::SessionId::new("catalog-test"),
                            )
                        });
                        let catalog = runtime.user_question_tools(tool);
                        assert_eq!(
                            catalog.get(&ToolName::new("ask_user")).is_some(),
                            enabled && capable,
                        );
                        assert_eq!(catalog.specs().len(), usize::from(enabled && capable));
                    }
                }
                Ok::<(), agent_client_protocol::Error>(())
            })
            .await
            .unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn skill_tree_snapshot_validates_edits_racy_cutoffs_and_ancestor_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let skills_root = dir.path().join(".agents").join("skills");
        let roots = vec![skills_root.clone()];
        let disk_ready = vec![true];

        // Missing root caches cleanly and reuses the result without re-invoking compute.
        let cache = SkillSpecCache::default();
        let mut calls = 0usize;
        let (first, _) = cache.get_or_refresh(&roots, &disk_ready, |_| {
            calls += 1;
            None
        });
        let (second, _) = cache.get_or_refresh(&roots, &disk_ready, |_| {
            calls += 1;
            None
        });
        assert!(first.is_none() && second.is_none());
        assert_eq!(calls, 1);

        // Deterministic racy-clean cutoff derived from the manifest's own mtime.
        let alpha_dir = skills_root.join("alpha");
        std::fs::create_dir_all(&alpha_dir).unwrap();
        let skill_file = alpha_dir.join("SKILL.md");
        std::fs::write(
            &skill_file,
            "---\nname: alpha\ndescription: alpha skill\n---\nbody\n",
        )
        .unwrap();
        let modified = std::fs::metadata(&skill_file).unwrap().modified().unwrap();
        assert!(SkillTreeSnapshot::capture(&roots, &disk_ready, modified).is_none());

        // With a future cutoff, the snapshot validates on hits and invalidates on edits.
        let future_cutoff = modified + Duration::from_secs(60);
        let snap = SkillTreeSnapshot::capture(&roots, &disk_ready, future_cutoff).unwrap();
        assert!(snap.validate(&roots, &disk_ready, future_cutoff));

        std::fs::write(
            &skill_file,
            "---\nname: alpha\ndescription: updated alpha skill\n---\nbody\n",
        )
        .unwrap();
        let future_cutoff2 =
            std::fs::metadata(&skill_file).unwrap().modified().unwrap() + Duration::from_secs(60);
        assert!(!snap.validate(&roots, &disk_ready, future_cutoff2));

        // Ancestor symlink retarget (preserving target inodes) invalidates the snapshot
        // and CachedLocalSkillTool still invokes the skill under the new canonical path.
        let workspace = tempfile::tempdir().unwrap();
        let target_a = tempfile::tempdir().unwrap();
        let target_b_parent = tempfile::tempdir().unwrap();
        let skill_a = target_a.path().join("skills/alpha");
        std::fs::create_dir_all(&skill_a).unwrap();
        std::fs::write(
            skill_a.join("SKILL.md"),
            "---\nname: alpha\ndescription: symlinked skill\n---\nalpha body\n",
        )
        .unwrap();
        let agents_link = workspace.path().join(".agents");
        std::os::unix::fs::symlink(target_a.path(), &agents_link).unwrap();
        let link_roots = vec![agents_link.join("skills")];
        let link_cutoff = std::fs::metadata(skill_a.join("SKILL.md"))
            .unwrap()
            .modified()
            .unwrap()
            + Duration::from_secs(60);
        let link_snap = SkillTreeSnapshot::capture(&link_roots, &[true], link_cutoff).unwrap();

        let base_tool = default_skill_tool(workspace.path()).unwrap();
        let cached_tool = CachedLocalSkillTool::new(
            base_tool.spec().clone(),
            workspace.path().to_path_buf(),
            Vec::new(),
            Vec::new(),
        );
        assert!(
            DynamicSkillTool::base_names(resolve_tool_spec(&cached_tool).as_deref())
                .contains("alpha")
        );

        let target_b = target_b_parent.path().join("moved-agents");
        std::fs::rename(target_a.path(), &target_b).unwrap();
        std::fs::remove_file(&agents_link).unwrap();
        std::os::unix::fs::symlink(&target_b, &agents_link).unwrap();
        assert!(!link_snap.validate(&link_roots, &[true], link_cutoff));

        assert!(
            DynamicSkillTool::base_names(resolve_tool_spec(&cached_tool).as_deref())
                .contains("alpha")
        );
        let request = ToolRequest::new(
            agentkit_core::ToolCallId::new("call-alpha"),
            ToolName::new("skill"),
            serde_json::json!({"name": "alpha"}),
            agentkit_core::SessionId::new("session-alpha"),
            agentkit_core::TurnId::new("turn-alpha"),
        );
        let owned = agentkit_tools_core::OwnedToolContext {
            session_id: agentkit_core::SessionId::new("session-alpha"),
            turn_id: agentkit_core::TurnId::new("turn-alpha"),
            metadata: MetadataMap::new(),
            permissions: Arc::new(agentkit_tools_core::AllowAllPermissions),
            resources: Arc::new(()),
            cancellation: None,
            execution_scope: None,
            approved_request: None,
        };
        let mut ctx = owned.borrowed();
        let result = cached_tool.invoke(request, &mut ctx).await.unwrap();
        assert!(!result.result.is_error);
    }
}
