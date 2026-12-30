mod managed_background;
mod managed_files;

use std::{sync::Arc, time::Duration};

use agentkit_core::{
    CancellationController, ItemKind, MetadataMap, Part, SessionId, ToolCallId, ToolOutput, TurnId,
};
use agentkit_task_manager::RoutingDecision;
use agentkit_tools_core::{
    AllowAllPermissions, BasicToolExecutor, OwnedToolContext, Tool, ToolExecutionOutcome,
    ToolExecutionScope, ToolExecutor, ToolName, ToolRequest, ToolSource, resolve_tool_spec,
};
use serde_json::{Value, json};

use super::{
    BackgroundJobs, BackgroundableCompose, DetachRegistration, DynamicSkillTool,
    LogoutAuthenticationError, Runtime, SessionRequest, SessionSelection, background_route,
    load_agents_transcript, load_initial_transcript, refresh_workspace_context,
};

#[tokio::test]
async fn subagent_manager_survives_runtime_reconstruction() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let runtime = Runtime::with_telemetry(runtime, Default::default()).unwrap();

    let harnesses = crate::acp_child::AcpHarnesses::default();
    let runtime =
        Runtime::with_acp_harnesses(runtime, harnesses, crate::acp_child::BUILTIN_HARNESS.into())
            .unwrap();

    let configured_directory = tempfile::tempdir().unwrap();
    let mcp_path = configured_directory.path().join("mcp.json");
    std::fs::write(&mcp_path, r#"{"mcpServers":{}}"#).unwrap();
    let runtime = Runtime::with_mcp_sources(
        runtime,
        Some(&mcp_path),
        None,
        Vec::new(),
        false,
        crate::credentials::CredentialStorage::Memory,
    )
    .await
    .unwrap();
    assert_eq!(
        runtime
            .subagents
            .child_config()
            .configured_mcp_config
            .as_deref(),
        Some(mcp_path.as_path())
    );
    assert!(
        runtime
            .subagents
            .child_config()
            .configured_mcp_config_inherited
    );
    assert!(runtime.subagents.child_config().mcp_config.is_none());
    let _fresh = runtime.subagents.fresh();
}

#[tokio::test]
async fn legacy_with_mcp_config_remains_an_explicit_layer() {
    let root = tempfile::tempdir().unwrap();
    let explicit = root.path().join("explicit.json");
    std::fs::write(&explicit, r#"{"mcpServers":{}}"#).unwrap();
    std::fs::write(
        root.path().join(".mcp.json"),
        r#"{"mcpServers":{"project-only":{"command":"missing"}}}"#,
    )
    .unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let runtime = Runtime::with_mcp_config(
        runtime,
        Some(&explicit),
        Vec::new(),
        false,
        crate::credentials::CredentialStorage::Memory,
    )
    .await
    .unwrap();

    assert!(
        runtime
            .subagents
            .child_config()
            .configured_mcp_config
            .is_none()
    );
    assert_eq!(
        runtime.subagents.child_config().mcp_config.as_deref(),
        Some(explicit.as_path())
    );
    assert!(runtime.subagents.child_config().legacy_mcp_config);
    assert!(
        !runtime
            .subagents
            .child_config()
            .configured_mcp_config_inherited
    );
    assert_eq!(
        runtime.mcp.config_source_states().await,
        vec![(explicit, true, true)]
    );
}

#[tokio::test]
async fn legacy_with_no_config_still_propagates_without_project_discovery() {
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join(".mcp.json"),
        r#"{"mcpServers":{"project-only":{"command":"missing"}}}"#,
    )
    .unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let shared = Arc::clone(&runtime);
    let runtime = Runtime::with_mcp_config(
        runtime,
        None,
        Vec::new(),
        false,
        crate::credentials::CredentialStorage::Memory,
    )
    .await
    .unwrap();
    assert!(Arc::ptr_eq(&runtime, &shared));
    let child = runtime.subagents.child_config();

    assert!(child.configured_mcp_config.is_none());
    assert!(!child.configured_mcp_config_inherited);
    assert!(child.legacy_mcp_config);
    assert!(child.mcp_config.is_none());
    assert!(runtime.mcp.config_source_states().await.is_empty());
}

#[tokio::test]
async fn layered_relative_paths_use_captured_launch_cwd() {
    let root = tempfile::tempdir().unwrap();
    let launch = tempfile::tempdir().unwrap();
    let configured = launch.path().join("configured.json");
    let explicit = launch.path().join("explicit.json");
    std::fs::write(&configured, r#"{"mcpServers":{}}"#).unwrap();
    std::fs::write(&explicit, r#"{"mcpServers":{}}"#).unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let runtime = Runtime::with_mcp_sources_from_cwd(
        runtime,
        Some(std::path::Path::new("configured.json")),
        Some(std::path::Path::new("explicit.json")),
        launch.path(),
        Vec::new(),
        false,
        crate::credentials::CredentialStorage::Memory,
    )
    .await
    .unwrap();
    let child = runtime.subagents.child_config();

    assert_eq!(
        child.configured_mcp_config.as_deref(),
        Some(configured.as_path())
    );
    assert!(child.configured_mcp_config_inherited);
    assert!(!child.legacy_mcp_config);
    assert_eq!(child.mcp_config.as_deref(), Some(explicit.as_path()));
    assert_eq!(
        runtime.mcp.config_source_states().await,
        vec![
            (configured, true, true),
            (
                root.path().canonicalize().unwrap().join(".mcp.json"),
                false,
                false
            ),
            (explicit, true, true),
        ]
    );
}

#[tokio::test]
async fn project_mcp_source_is_canonical_root_and_tracks_absence() {
    let root = tempfile::tempdir().unwrap();
    let canonical_root = root.path().canonicalize().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let runtime = Runtime::with_mcp_sources(
        runtime,
        None,
        None,
        Vec::new(),
        false,
        crate::credentials::CredentialStorage::Memory,
    )
    .await
    .unwrap();

    assert_eq!(
        runtime.mcp.config_source_states().await,
        vec![(canonical_root.join(".mcp.json"), false, false)]
    );
    let child = runtime.subagents.child_config();
    assert!(child.configured_mcp_config.is_none());
    assert!(child.configured_mcp_config_inherited);
    assert!(!child.legacy_mcp_config);
}

#[cfg(unix)]
#[test]
fn skill_tree_snapshot_ignores_descendant_symlinks() {
    let dir = tempfile::tempdir().unwrap();
    let skill_dir = dir.path().join("demo");
    std::fs::create_dir_all(&skill_dir).unwrap();
    let manifest = skill_dir.join("SKILL.md");
    std::fs::write(&manifest, "---\nname: demo\ndescription: Demo\n---\nbody\n").unwrap();
    std::os::unix::fs::symlink("missing-target", skill_dir.join("resource-link")).unwrap();

    let cutoff = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
    assert!(
        crate::runtime::SkillTreeSnapshot::capture(&[dir.path().to_path_buf()], &[true], cutoff)
            .is_some()
    );
}

#[test]
fn resolved_reasoning_effort_reaches_root_adapter_and_kit_children() {
    let root = tempfile::tempdir().unwrap();
    let credentials = crate::credentials::CredentialStorage::Memory;
    crate::provider::store_openrouter_test_credentials(&credentials);
    let runtime = Runtime::new_with_provider_credentials_and_effort(
        root.path(),
        "test-model",
        crate::ProviderKind::OpenRouter,
        credentials,
        Some(crate::ReasoningEffort::High),
    )
    .unwrap();

    assert_eq!(
        runtime.adapter.reasoning_effort().unwrap(),
        Some(crate::ReasoningEffort::High)
    );
    assert_eq!(
        runtime.subagents.child_config().reasoning_effort,
        Some(crate::ReasoningEffort::High)
    );
}

#[test]
fn catalog_reasoning_effort_is_subscription_only_and_reaches_kit_children() {
    let root = tempfile::tempdir().unwrap();
    let effort = crate::ReasoningEffort::from_id("xhigh").unwrap();
    let create = |provider| {
        Runtime::new_with_provider_credentials_and_effort(
            root.path(),
            "test-model",
            provider,
            crate::credentials::CredentialStorage::Memory,
            effort,
        )
    };
    let runtime = create(crate::ProviderKind::OpenAiSubscription).unwrap();
    assert_eq!(runtime.adapter.reasoning_effort().unwrap(), effort);
    assert_eq!(runtime.subagents.child_config().reasoning_effort, effort);
    assert!(create(crate::ProviderKind::OpenRouter).is_err());
}

mod model_persistence {
    use super::*;
    use crate::runtime::{AcpDriver, AcpDriverContext, SessionClaim};

    #[derive(Clone)]
    struct Observer;

    impl agentkit_loop::LoopObserver for Observer {
        fn handle_event(&self, _event: &agentkit_loop::ObservedEvent) {}
    }

    fn runtime(root: &std::path::Path, model: &str, model_override: bool) -> Arc<Runtime> {
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_credentials_and_effort(
            root,
            model,
            crate::ProviderKind::OpenRouter,
            credentials,
            None,
        )
        .unwrap();
        Runtime::with_model_override(runtime, model_override).unwrap()
    }

    async fn start(runtime: &Arc<Runtime>, mut claim: SessionClaim) -> (String, AcpDriver) {
        let id = claim.request.id.clone();
        let driver = runtime
            .start_acp_driver_with_mcp(
                AcpDriverContext {
                    activity: crate::protocols::acp::activity::SessionActivity::new(|_| Ok(())),
                    ask_user: None,
                    cwd: runtime.root().to_path_buf(),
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
        claim.commit().unwrap();
        (id, driver)
    }

    async fn load(runtime: &Arc<Runtime>, id: &str) -> AcpDriver {
        start(runtime, runtime.claim_session_load(id).unwrap())
            .await
            .1
    }

    fn model(driver: &AcpDriver) -> String {
        driver.adapter.selection().unwrap().model
    }

    #[tokio::test]
    async fn execution_modes_restore_before_applying_per_flag_overrides() {
        let root = tempfile::tempdir().unwrap();
        let original = runtime(root.path(), "test/model", false);
        let (id, driver) = start(&original, original.claim_session().unwrap()).await;
        drop(driver);
        let both = crate::ExecutionModes {
            ultra: true,
            persistent: true,
        };
        let configured = Runtime::with_execution_modes(
            runtime(root.path(), "test/model", false),
            both,
            Default::default(),
        )
        .unwrap();
        let restored = load(&configured, &id).await;
        assert_eq!(
            restored.adapter.execution_modes().unwrap(),
            crate::ExecutionModes::default()
        );
        restored.adapter.select_execution_modes(both).unwrap();
        drop(restored);
        let overrides = crate::ExecutionModeOverrides {
            persistent: Some(false),
            ultra: None,
        };
        let overridden = Runtime::with_execution_modes(
            runtime(root.path(), "test/model", false),
            Default::default(),
            overrides,
        )
        .unwrap();
        let resumed = load(&overridden, &id).await;
        assert_eq!(
            resumed.adapter.execution_modes().unwrap(),
            crate::ExecutionModes {
                ultra: true,
                persistent: false
            }
        );
        drop(resumed);
        assert_eq!(
            load(&original, &id)
                .await
                .adapter
                .execution_modes()
                .unwrap(),
            both
        );
        let resumed = load(&overridden, &id).await;
        resumed
            .adapter
            .update_execution_modes(crate::ExecutionModeOverrides {
                ultra: Some(false),
                persistent: None,
            })
            .unwrap();
        assert_eq!(
            resumed.adapter.execution_modes().unwrap(),
            crate::ExecutionModes::default()
        );
        drop(resumed);
        let saved = load(&original, &id).await;
        assert_eq!(
            saved.adapter.execution_modes().unwrap(),
            crate::ExecutionModes {
                ultra: false,
                persistent: true
            }
        );
        drop(saved);

        // An explicit command can save the same value as the launch override.
        let resumed = load(&overridden, &id).await;
        resumed.adapter.update_execution_modes(overrides).unwrap();
        drop(resumed);
        assert_eq!(
            load(&original, &id)
                .await
                .adapter
                .execution_modes()
                .unwrap(),
            crate::ExecutionModes::default()
        );
    }

    #[test]
    fn automatic_subscription_fallback_uses_the_configured_effort() {
        let mut restored = crate::runtime::RestoredModel {
            selection: crate::provider::ModelSelection::new(
                crate::ProviderKind::OpenAiSubscription,
                "b",
            ),
            fallback: Some("a unavailable".into()),
            unattributed_usage_applies: false,
        };
        let saved = crate::ReasoningEffort::from_id("xhigh").unwrap();
        let configured = Some(crate::ReasoningEffort::Low);
        assert_eq!(restored.effort(Some(saved), configured), configured);
        assert_eq!(restored.effort(Some(saved), None), None);
        restored.fallback = None;
        assert_eq!(restored.effort(Some(saved), configured), saved);
    }

    #[tokio::test]
    async fn rejected_subscription_override_keeps_the_saved_model_and_effort() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for inherited in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let id = crate::session::new_id();
            let opened = crate::session::open(
                root.path(),
                &id,
                false,
                false,
                vec![agentkit_core::Item::text(
                    agentkit_core::ItemKind::System,
                    "system",
                )],
            )
            .unwrap();
            let xhigh = crate::ReasoningEffort::from_id("xhigh").unwrap();
            opened.observer.set_model("openai-subscription:a").unwrap();
            if inherited {
                opened.observer.set_reasoning_effort(xhigh).unwrap();
            }
            drop(opened);
            let mut runtime = Runtime::with_session_provider_credentials_effort_and_openrouter_key(
                root.path(),
                "b",
                crate::ProviderKind::OpenAiSubscription,
                SessionRequest {
                    id: id.clone(),
                    resume: true,
                    force: false,
                },
                Default::default(),
                if inherited { None } else { xhigh },
                None,
            )
            .unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let proxy = crate::provider::inference::test_support::subscription_proxy(format!(
                "http://{}/responses",
                listener.local_addr().unwrap()
            ));
            let inner = Arc::get_mut(&mut runtime).unwrap();
            inner.adapter = inner.adapter.clone().with_inference(proxy);
            let runtime = Runtime::with_model_override(runtime, true).unwrap();
            let (result, ()) = tokio::join!(runtime.run_persistent("hello".into()), async {
                let (mut stream, _) =
                    tokio::time::timeout(std::time::Duration::from_secs(10), listener.accept())
                        .await
                        .unwrap()
                        .unwrap();
                let mut headers = Vec::new();
                while !headers.ends_with(b"\r\n\r\n") {
                    headers.push(stream.read_u8().await.unwrap());
                }
                let body = r#"{"models":[{"slug":"b","supported_reasoning_levels":[]}]}"#;
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
            });
            assert!(result.unwrap_err().contains("does not advertise"));
            drop(runtime);
            let reopened = crate::session::open(root.path(), &id, true, true, vec![]).unwrap();
            assert_eq!(reopened.model.as_deref(), Some("openai-subscription:a"));
            assert_eq!(reopened.reasoning_effort, inherited.then_some(xhigh));
        }
    }

    #[tokio::test]
    async fn selected_model_survives_a_changed_default() {
        let root = tempfile::tempdir().unwrap();
        let original = runtime(root.path(), "first/model", false);
        let (id, driver) = start(&original, original.claim_session().unwrap()).await;
        drop(driver);
        drop(original);

        let restarted = runtime(root.path(), "changed/default", false);
        let driver = load(&restarted, &id).await;
        assert_eq!(model(&driver), "first/model");
        assert_eq!(driver.model_fallback, None);
        driver
            .adapter
            .select(crate::provider::ModelSelection::new(
                crate::ProviderKind::OpenRouter,
                "second/model",
            ))
            .unwrap();
        drop(driver);
        drop(restarted);

        let restarted = runtime(root.path(), "changed/default", false);
        assert_eq!(model(&load(&restarted, &id).await), "second/model");
    }

    #[tokio::test]
    async fn explicit_model_overrides_and_replaces_the_recorded_model() {
        let root = tempfile::tempdir().unwrap();
        let original = runtime(root.path(), "first/model", false);
        let (id, driver) = start(&original, original.claim_session().unwrap()).await;
        drop(driver);
        drop(original);

        let explicit = runtime(root.path(), "explicit/model", true);
        let driver = load(&explicit, &id).await;
        assert_eq!(model(&driver), "explicit/model");
        assert_eq!(driver.model_fallback, None);
        assert!(!driver.unattributed_usage_applies);
        drop(driver);
        drop(explicit);

        let restarted = runtime(root.path(), "changed/default", false);
        let driver = load(&restarted, &id).await;
        assert_eq!(model(&driver), "explicit/model");
        assert!(!driver.unattributed_usage_applies);
    }

    #[tokio::test]
    async fn prompt_resume_with_an_explicit_model_replaces_the_recorded_model() {
        let root = tempfile::tempdir().unwrap();
        let id = crate::session::new_id();
        let opened = crate::session::open(
            root.path(),
            &id,
            false,
            false,
            vec![agentkit_core::Item::text(
                agentkit_core::ItemKind::System,
                "system",
            )],
        )
        .unwrap();
        opened.observer.set_model("openrouter:first/model").unwrap();
        drop(opened);
        let runtime = Runtime::with_session_provider_credentials_effort_and_openrouter_key(
            root.path(),
            "explicit/model",
            crate::ProviderKind::OpenRouter,
            SessionRequest {
                id: id.clone(),
                resume: true,
                force: false,
            },
            crate::credentials::CredentialStorage::Memory,
            None,
            Some(crate::provider::OpenRouterApiKey::new("")),
        )
        .unwrap();
        let runtime = Runtime::with_model_override(runtime, true).unwrap();
        // The empty key stops the run after session setup, before any model request.
        assert!(runtime.run_persistent("hello".into()).await.is_err());
        drop(runtime);
        let reopened = crate::session::open(root.path(), &id, true, true, vec![]).unwrap();
        assert_eq!(reopened.model.as_deref(), Some("openrouter:explicit/model"));
    }

    #[tokio::test]
    async fn transcript_without_a_model_record_uses_the_default_without_a_notice() {
        let root = tempfile::tempdir().unwrap();
        let id = crate::session::new_id();
        drop(
            crate::session::open(
                root.path(),
                &id,
                false,
                false,
                vec![agentkit_core::Item::text(
                    agentkit_core::ItemKind::System,
                    "system",
                )],
            )
            .unwrap(),
        );
        let driver = load(&runtime(root.path(), "the/default", false), &id).await;
        assert_eq!(model(&driver), "the/default");
        assert_eq!(driver.model_fallback, None);
        assert!(driver.unattributed_usage_applies);
        drop(driver);
        let overridden = load(&runtime(root.path(), "explicit/model", true), &id).await;
        assert!(!overridden.unattributed_usage_applies);
    }

    #[tokio::test]
    async fn unusable_recorded_model_falls_back_with_a_notice_and_stays_recorded() {
        for recorded in ["anthropic:no-credentials", "retired-provider:model"] {
            let root = tempfile::tempdir().unwrap();
            let id = crate::session::new_id();
            let opened = crate::session::open(
                root.path(),
                &id,
                false,
                false,
                vec![agentkit_core::Item::text(
                    agentkit_core::ItemKind::System,
                    "system",
                )],
            )
            .unwrap();
            opened.observer.set_model(recorded).unwrap();
            drop(opened);

            let driver = load(&runtime(root.path(), "the/default", false), &id).await;
            assert_eq!(model(&driver), "the/default");
            let notice = driver.model_fallback.clone().unwrap();
            assert!(notice.contains(recorded), "{notice}");
            assert!(!driver.unattributed_usage_applies);
            drop(driver);

            let reopened = crate::session::open(root.path(), &id, true, false, vec![]).unwrap();
            assert_eq!(reopened.model.as_deref(), Some(recorded));
        }
    }
}

mod reasoning_effort_persistence {
    use super::*;
    use crate::ReasoningEffort;
    use crate::runtime::{AcpDriver, AcpDriverContext, AcpForkState, SessionClaim};

    #[derive(Clone)]
    struct Observer;

    impl agentkit_loop::LoopObserver for Observer {
        fn handle_event(&self, _event: &agentkit_loop::ObservedEvent) {}
    }

    fn runtime(root: &std::path::Path, effort: Option<ReasoningEffort>) -> Arc<Runtime> {
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        Runtime::new_with_provider_credentials_and_effort(
            root,
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
            effort,
        )
        .unwrap()
    }

    async fn start(
        runtime: &Arc<Runtime>,
        mut claim: SessionClaim,
        forked: Option<AcpForkState>,
    ) -> (String, AcpDriver) {
        let id = claim.request.id.clone();
        let driver = runtime
            .start_acp_driver_with_mcp(
                AcpDriverContext {
                    activity: crate::protocols::acp::activity::SessionActivity::new(|_| Ok(())),
                    ask_user: None,
                    cwd: runtime.root().to_path_buf(),
                    additional_directories: vec![],
                    integration: Arc::new(Observer),
                    cancellation: CancellationController::new().handle(),
                    response_attempt_replacement: false,
                },
                &mut claim,
                forked,
                runtime.mcp.clone(),
            )
            .await
            .unwrap();
        claim.commit().unwrap();
        (id, driver)
    }

    async fn load(runtime: &Arc<Runtime>, id: &str) -> AcpDriver {
        start(runtime, runtime.claim_session_load(id).unwrap(), None)
            .await
            .1
    }

    #[tokio::test]
    async fn new_session_effort_and_updates_survive_runtime_reconstruction() {
        let root = tempfile::tempdir().unwrap();
        let original = runtime(root.path(), Some(ReasoningEffort::High));
        let (id, driver) = start(&original, original.claim_session().unwrap(), None).await;
        assert_eq!(
            driver.adapter.reasoning_effort().unwrap(),
            Some(ReasoningEffort::High)
        );
        drop(driver);
        drop(original);

        let restarted = runtime(root.path(), Some(ReasoningEffort::Low));
        let driver = load(&restarted, &id).await;
        assert_eq!(
            driver.adapter.reasoning_effort().unwrap(),
            Some(ReasoningEffort::High)
        );
        driver
            .adapter
            .select_reasoning_effort(Some(ReasoningEffort::Medium))
            .unwrap();
        drop(driver);
        drop(restarted);

        let restarted = runtime(root.path(), Some(ReasoningEffort::Low));
        let driver = load(&restarted, &id).await;
        assert_eq!(
            driver.adapter.reasoning_effort().unwrap(),
            Some(ReasoningEffort::Medium)
        );
        driver.adapter.select_reasoning_effort(None).unwrap();
        drop(driver);
        drop(restarted);

        let restarted = runtime(root.path(), Some(ReasoningEffort::High));
        let driver = load(&restarted, &id).await;
        assert_eq!(driver.adapter.reasoning_effort().unwrap(), None);
    }

    #[tokio::test]
    async fn legacy_effort_falls_back_but_new_explicit_default_does_not() {
        let root = tempfile::tempdir().unwrap();
        let legacy_id = crate::session::new_id();
        // The historical session API writes no effort setting.
        drop(
            crate::session::open(
                root.path(),
                &legacy_id,
                false,
                false,
                vec![agentkit_core::Item::text(ItemKind::System, "system")],
            )
            .unwrap(),
        );
        let defaults = runtime(root.path(), Some(ReasoningEffort::ProviderDefault));
        let (default_id, driver) = start(&defaults, defaults.claim_session().unwrap(), None).await;
        drop(driver);
        drop(defaults);

        // Loading a historical session must not turn its fallback into a saved preference.
        for effort in [ReasoningEffort::High, ReasoningEffort::Low] {
            let restarted = runtime(root.path(), Some(effort));
            let legacy = load(&restarted, &legacy_id).await;
            assert_eq!(legacy.adapter.reasoning_effort().unwrap(), Some(effort));
            let explicit_default = load(&restarted, &default_id).await;
            assert_eq!(
                explicit_default.adapter.reasoning_effort().unwrap(),
                Some(ReasoningEffort::ProviderDefault)
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn persisted_fork_and_child_share_the_resolved_workspace() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let alias = b.path().join("current");
        std::os::unix::fs::symlink(a.path(), &alias).unwrap();
        let server = runtime(b.path(), None);
        let workspace = server.for_workspace(&alias).await.unwrap();
        let (source, _parent) = start(&workspace, workspace.claim_session().unwrap(), None).await;
        let fork = workspace.persisted_fork(source, None).await.unwrap();
        std::fs::remove_file(&alias).unwrap();
        std::os::unix::fs::symlink(b.path(), &alias).unwrap();
        let (id, _child) =
            start(&workspace, server.claim_session_fork().unwrap(), Some(fork)).await;
        assert!(crate::session::load(a.path(), &id).is_ok());
        assert!(crate::session::load(b.path(), &id).is_err());
    }

    #[tokio::test]
    async fn persisted_fork_keeps_launch_modes_out_of_saved_preferences() {
        let root = tempfile::tempdir().unwrap();
        let original = runtime(root.path(), None);
        let (id, parent) = start(&original, original.claim_session().unwrap(), None).await;
        let destination = Runtime::with_execution_modes(
            runtime(root.path(), None),
            Default::default(),
            crate::ExecutionModeOverrides {
                persistent: Some(true),
                ultra: None,
            },
        )
        .unwrap();
        let fork = destination.persisted_fork(id, None).await.unwrap();
        let (child_id, child) = start(
            &destination,
            destination.claim_session_fork().unwrap(),
            Some(fork),
        )
        .await;
        assert!(child.adapter.execution_modes().unwrap().persistent);
        drop(child);
        let (_, reopened) = start(
            &original,
            original.claim_session_load(&child_id).unwrap(),
            None,
        )
        .await;
        assert!(!reopened.adapter.execution_modes().unwrap().persistent);
        assert!(!parent.adapter.execution_modes().unwrap().persistent);
    }

    #[tokio::test]
    async fn persisted_fork_reports_model_fallback_without_rewriting_the_source() {
        let root = tempfile::tempdir().unwrap();
        let runtime = runtime(root.path(), None);
        let (id, parent) = start(&runtime, runtime.claim_session().unwrap(), None).await;
        drop(parent);
        let source = crate::session::open(root.path(), &id, true, false, vec![]).unwrap();
        let unavailable = "retired-provider:model";
        source.observer.set_model(unavailable).unwrap();
        let fork = runtime.persisted_fork(id.clone(), None).await.unwrap();
        let (_, child) = start(&runtime, runtime.claim_session_fork().unwrap(), Some(fork)).await;
        assert!(child.model_fallback.unwrap().contains(unavailable));
        assert_eq!(child.adapter.selection().unwrap().model, "test-model");
        assert_eq!(
            crate::session::fork_snapshot(root.path(), &id)
                .unwrap()
                .unwrap()
                .model
                .as_deref(),
            Some(unavailable)
        );
    }

    #[tokio::test]
    async fn fork_effort_is_persisted_and_reset_is_session_local() {
        let root = tempfile::tempdir().unwrap();
        let mut original = runtime(root.path(), Some(ReasoningEffort::Low));
        let (hooks, backend) = crate::ahp::test_support::hooks(vec![
            crate::ahp::test_support::intercept(&["session.start"]),
        ]);
        Arc::get_mut(&mut original).unwrap().hooks = Some(hooks);
        let (parent_id, parent) = start(&original, original.claim_session().unwrap(), None).await;
        parent
            .adapter
            .select_reasoning_effort(Some(ReasoningEffort::High))
            .unwrap();
        let modes = crate::ExecutionModes {
            ultra: true,
            persistent: true,
        };
        parent.adapter.select_execution_modes(modes).unwrap();
        let forked = AcpForkState {
            execution_modes: parent.adapter.execution_modes().unwrap(),
            source_session_id: parent_id.to_string(),
            source_incarnation: parent.session_incarnation.clone(),
            transcript: parent.canonical_transcript.clone(),
            model: crate::runtime::ForkModel::Live(
                parent.adapter.selection().unwrap(),
                parent.adapter.reasoning_effort().unwrap(),
            ),
            parent_context: None,
        };
        let (fork_id, fork) = start(
            &original,
            original.claim_session_fork().unwrap(),
            Some(forked),
        )
        .await;
        assert_eq!(fork.adapter.execution_modes().unwrap(), modes);
        assert_eq!(
            fork.adapter.reasoning_effort().unwrap(),
            Some(ReasoningEffort::High)
        );
        let starts = backend.events("session.start");
        let fork_start = starts
            .iter()
            .find(|event| event["trigger"] == "fork")
            .unwrap();
        assert_eq!(fork_start["session"]["id"], fork_id);
        assert_eq!(fork_start["resumedFrom"]["id"], parent_id);
        let (sibling_id, sibling) = start(&original, original.claim_session().unwrap(), None).await;
        assert_eq!(
            sibling.adapter.reasoning_effort().unwrap(),
            Some(ReasoningEffort::Low)
        );
        drop(fork);

        // Read the fork from disk before resetting it: inherited effort must be durable.
        let fork = load(&original, &fork_id).await;
        assert_eq!(fork.adapter.execution_modes().unwrap(), modes);
        assert_eq!(
            fork.adapter.reasoning_effort().unwrap(),
            Some(ReasoningEffort::High)
        );
        fork.adapter.select_reasoning_effort(None).unwrap();
        assert_eq!(
            parent.adapter.reasoning_effort().unwrap(),
            Some(ReasoningEffort::High)
        );
        assert_eq!(
            sibling.adapter.reasoning_effort().unwrap(),
            Some(ReasoningEffort::Low)
        );
        assert_eq!(
            original.adapter.reasoning_effort().unwrap(),
            Some(ReasoningEffort::Low)
        );
        drop((parent, fork, sibling, original));

        let restarted = runtime(root.path(), Some(ReasoningEffort::Medium));
        for (id, expected) in [
            (parent_id, Some(ReasoningEffort::High)),
            (fork_id, None),
            (sibling_id, Some(ReasoningEffort::Low)),
        ] {
            let driver = load(&restarted, &id).await;
            assert_eq!(driver.adapter.reasoning_effort().unwrap(), expected);
        }
    }
}

#[test]
fn openrouter_keys_disable_openrouter_authentication_and_global_logout() {
    for (explicit_key, ambient_key) in [(true, false), (false, true)] {
        let root = tempfile::tempdir().unwrap();
        let credentials = tempfile::tempdir().unwrap();
        let mut runtime = Runtime::new_with_provider_credentials_effort_and_openrouter_key(
            root.path(),
            "gpt-5.4",
            crate::ProviderKind::OpenAiSubscription,
            crate::credentials::CredentialStorage::Filesystem(credentials.path().to_path_buf()),
            None,
            explicit_key.then(|| crate::provider::OpenRouterApiKey::new("unrelated")),
        )
        .unwrap();
        Arc::get_mut(&mut runtime)
            .unwrap()
            .set_ambient_openrouter_api_key_for_test(ambient_key);

        assert!(runtime.supports_terminal_authentication(crate::ProviderKind::OpenAiSubscription));
        assert!(!runtime.supports_terminal_authentication(crate::ProviderKind::OpenRouter));
        assert!(runtime.supports_terminal_authentication(crate::ProviderKind::Speakeasy));
        assert!(!runtime.supports_logout_authentication());
        assert!(matches!(
            runtime.logout_authentication(),
            Err(LogoutAuthenticationError::CredentialStateUnchanged(_))
        ));
    }
}

#[test]
fn subscription_proxy_disables_global_logout() {
    let root = tempfile::tempdir().unwrap();
    let credentials = tempfile::tempdir().unwrap();
    let mut runtime = Runtime::new_with_provider_and_credentials(
        root.path(),
        "gpt-5.4",
        crate::ProviderKind::OpenAiSubscription,
        crate::credentials::CredentialStorage::Filesystem(credentials.path().to_path_buf()),
    )
    .unwrap();
    Arc::get_mut(&mut runtime)
        .unwrap()
        .set_ambient_openrouter_api_key_for_test(false);
    assert!(runtime.supports_global_logout());
    let runtime = Runtime::with_inference_providers(
        runtime,
        std::collections::BTreeMap::from([(
            "openai-subscription".into(),
            crate::provider::inference::Config {
                endpoint: "https://proxy.example/v1/responses".into(),
                workload: None,
                token_command: Some(vec!["proxy-cli".into()]),
            },
        )]),
    )
    .unwrap();
    // Logging out of Kit's store would not end the command's access, but
    // signing in to other providers stays available.
    assert!(!runtime.supports_global_logout());
    assert!(runtime.supports_logout_authentication());
    assert!(!runtime.supports_terminal_authentication(crate::ProviderKind::OpenAiSubscription));
    assert!(runtime.supports_terminal_authentication(crate::ProviderKind::Speakeasy));
    assert!(matches!(
        runtime.logout_authentication(),
        Err(LogoutAuthenticationError::CredentialStateUnchanged(_))
    ));
}

#[test]
fn logout_attempts_all_providers_after_a_credential_removal_failure() {
    let root = tempfile::tempdir().unwrap();
    let credentials = tempfile::tempdir().unwrap();
    let storage =
        crate::credentials::CredentialStorage::Filesystem(credentials.path().to_path_buf());
    storage.make_entry_undeletable_for_test("openrouter", "default");
    storage
        .entry("speakeasy", "default")
        .save(b"removed")
        .unwrap();
    let mut runtime = Runtime::new_with_provider_and_credentials(
        root.path(),
        "gpt-5.4",
        crate::ProviderKind::OpenAiSubscription,
        storage.clone(),
    )
    .unwrap();
    Arc::get_mut(&mut runtime)
        .unwrap()
        .set_ambient_openrouter_api_key_for_test(false);

    let error = runtime.logout_authentication().unwrap_err();

    let LogoutAuthenticationError::CredentialStateMayHaveChanged(message) = error else {
        panic!("credential removal failure must report possibly changed state");
    };
    assert!(message.contains("could not remove OpenRouter credentials"));
    assert!(
        storage
            .entry("speakeasy", "default")
            .load()
            .unwrap()
            .is_none()
    );
}

#[test]
fn explicit_openrouter_key_reaches_runtime_adapter_and_kit_children() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new_with_provider_credentials_effort_and_openrouter_key(
        root.path(),
        "test-model",
        crate::ProviderKind::OpenRouter,
        crate::credentials::CredentialStorage::Memory,
        None,
        Some(crate::provider::OpenRouterApiKey::new("runtime-secret")),
    )
    .unwrap();

    assert_eq!(
        runtime.openrouter_api_key.as_ref().map(|key| key.as_str()),
        Some("runtime-secret")
    );
    assert_eq!(
        runtime
            .subagents
            .child_config()
            .openrouter_api_key
            .as_ref()
            .map(|key| key.as_str()),
        Some("runtime-secret")
    );
    runtime
        .adapter
        .select(crate::provider::ModelSelection::new(
            crate::ProviderKind::OpenRouter,
            "next/model",
        ))
        .unwrap();
    let debug = format!("{:?}", runtime.openrouter_api_key);
    assert!(debug.contains("[REDACTED]"));
    assert!(!debug.contains("runtime-secret"));
}

#[test]
fn configured_session_is_consumed_only_after_successful_start() {
    let request = SessionRequest {
        id: "selected".into(),
        resume: false,
        force: false,
    };
    let mut selection = SessionSelection {
        configured: Some(request),
        configured_claimed: false,
        generated_retries: Default::default(),
    };

    let (first, configured) = selection.claim();
    assert_eq!(first.id, "selected");
    assert!(configured);
    selection.finish_new(&first, configured, false, true, false);
    let (retry, configured) = selection.claim();
    assert_eq!(retry.id, "selected");
    assert!(
        retry.resume,
        "a transcript opened before failure is resumed"
    );
    selection.finish_new(&retry, configured, true, false, false);
    assert!(selection.configured.is_none());
}

#[test]
fn dropped_configured_session_claim_is_retriable_and_resumes_after_open() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::with_session(
        root.path(),
        "gpt-5.4",
        SessionRequest {
            id: "selected".into(),
            resume: false,
            force: false,
        },
    )
    .unwrap();

    let mut failed = runtime.claim_session().unwrap();
    assert_eq!(failed.id(), "selected");
    failed.mark_opened();
    drop(failed);

    let retry = runtime.claim_session().unwrap();
    assert_eq!(retry.id(), "selected");
    assert!(retry.request.resume);
    retry.commit().unwrap();

    let generated = runtime.claim_session().unwrap();
    assert!(generated.id().starts_with("s-"));
}

#[test]
fn dropped_generated_session_claim_retries_opened_transcript_with_same_id() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();

    let mut failed = runtime.claim_session().unwrap();
    let session_id = failed.id().to_owned();
    let opened = crate::session::open(
        root.path(),
        &session_id,
        false,
        false,
        vec![agentkit_core::Item::text(ItemKind::System, "system")],
    )
    .unwrap();
    failed.mark_opened();
    drop(opened);
    drop(failed);

    let retry = runtime.claim_session().unwrap();
    assert_eq!(retry.id(), session_id);
    assert!(retry.request.resume);
    let reopened = crate::session::open(
        root.path(),
        retry.id(),
        true,
        false,
        vec![agentkit_core::Item::text(ItemKind::System, "system")],
    )
    .unwrap();
    drop(reopened);
    retry.commit().unwrap();

    let next = runtime.claim_session().unwrap();
    assert_ne!(next.id(), session_id);
}

#[test]
fn dropped_uncommitted_session_claim_retries_as_new() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();

    let mut failed = runtime.claim_session().unwrap();
    let session_id = failed.id().to_owned();
    let opened = crate::session::open_uncommitted(
        root.path(),
        &session_id,
        false,
        vec![agentkit_core::Item::text(ItemKind::System, "system")],
    )
    .unwrap();
    failed.guard_uncommitted_transcript(&opened.observer);
    drop(opened);
    drop(failed);

    assert!(crate::session::load(root.path(), &session_id).is_err());
    let retry = runtime.claim_session().unwrap();
    assert_eq!(retry.id(), session_id);
    assert!(!retry.request.resume);
}

#[test]
fn rejected_creation_commit_recreates_configured_and_generated_claims_as_new() {
    for configured in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let runtime = if configured {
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
        } else {
            Runtime::new(root.path(), "gpt-5.4").unwrap()
        };
        let mut failed = runtime.claim_session().unwrap();
        let id = failed.id().to_owned();
        let opened = crate::session::open_uncommitted(
            root.path(),
            &id,
            false,
            vec![agentkit_core::Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        failed.guard_uncommitted_transcript(&opened.observer);
        // Abandon normal response publication: this removes the uncommitted
        // file and freezes the writer, so its later creation commit must fail.
        drop(opened.observer.prepare_creation().unwrap());
        drop(opened);
        assert!(failed.commit().is_err());
        assert!(crate::session::load(root.path(), &id).is_err());
        let mut retry = runtime.claim_session().unwrap();
        assert_eq!(retry.id(), id);
        assert!(!retry.request.resume);
        let recreated = crate::session::open_uncommitted(
            root.path(),
            retry.id(),
            false,
            vec![agentkit_core::Item::text(ItemKind::System, "recreated")],
        )
        .unwrap();
        retry.guard_uncommitted_transcript(&recreated.observer);
        retry.commit().unwrap();
        drop(recreated);
        assert!(crate::session::load(root.path(), &id).is_ok());
    }
}

#[test]
fn uncommitted_claim_rolls_back_before_waiting_to_publish_retry() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let mut failed = runtime.claim_session().unwrap();
    let session_id = failed.id().to_owned();
    let opened = crate::session::open_uncommitted(
        root.path(),
        &session_id,
        false,
        vec![agentkit_core::Item::text(ItemKind::System, "system")],
    )
    .unwrap();
    failed.guard_uncommitted_transcript(&opened.observer);
    drop(opened);

    let selection = runtime.session.lock().unwrap();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let dropping = std::thread::spawn(move || {
        started_tx.send(()).unwrap();
        drop(failed);
    });
    started_rx.recv().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    while crate::session::load(root.path(), &session_id).is_ok()
        && std::time::Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        crate::session::load(root.path(), &session_id).is_err(),
        "uncommitted transcript must roll back before the retry mutex is available"
    );

    drop(selection);
    dropping.join().unwrap();
    let retry = runtime.claim_session().unwrap();
    assert_eq!(retry.id(), session_id);
}

#[test]
fn dropped_fork_claim_removes_its_uncommitted_transcript() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();

    let mut failed = runtime.claim_session_fork().unwrap();
    let session_id = failed.id().to_owned();
    let opened = crate::session::open_uncommitted(
        root.path(),
        &session_id,
        false,
        vec![agentkit_core::Item::text(ItemKind::System, "system")],
    )
    .unwrap();
    failed.guard_uncommitted_transcript(&opened.observer);
    drop(opened);
    assert!(crate::session::load(root.path(), &session_id).is_ok());

    drop(failed);

    assert!(crate::session::load(root.path(), &session_id).is_err());
}

#[test]
fn dropped_deferred_fork_creation_removes_transcript_before_response() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();

    let mut claim = runtime.claim_session_fork().unwrap();
    let session_id = claim.id().to_owned();
    let opened = crate::session::open_uncommitted(
        root.path(),
        &session_id,
        false,
        vec![agentkit_core::Item::text(ItemKind::System, "system")],
    )
    .unwrap();
    claim.guard_uncommitted_transcript(&opened.observer);
    let creation = claim.defer_fork_commit();
    drop(opened);
    drop(creation);

    assert!(crate::session::load(root.path(), &session_id).is_err());
}

#[test]
fn matching_load_reservation_releases_without_mutation_on_failure() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::with_session(
        root.path(),
        "gpt-5.4",
        SessionRequest {
            id: "selected".into(),
            resume: false,
            force: true,
        },
    )
    .unwrap();

    let load = runtime.claim_session_load("selected").unwrap();
    assert!(load.request.resume);
    assert!(
        !load.request.force,
        "load must never inherit configured --force"
    );

    let concurrent_new = runtime.claim_session().unwrap();
    assert_ne!(concurrent_new.id(), "selected");
    concurrent_new.commit().unwrap();
    drop(load);

    let selected = runtime.claim_session().unwrap();
    assert_eq!(selected.id(), "selected");
    assert!(!selected.request.resume);
    assert!(selected.request.force);
}

#[test]
fn successful_matching_load_consumes_configured_selection() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::with_session(
        root.path(),
        "gpt-5.4",
        SessionRequest {
            id: "selected".into(),
            resume: true,
            force: true,
        },
    )
    .unwrap();

    let selected = runtime.claim_session_load("selected").unwrap();
    assert!(selected.request.force);
    selected.commit().unwrap();
    let next = runtime.claim_session().unwrap();
    assert_ne!(next.id(), "selected");
}

#[test]
fn nonmatching_load_never_inherits_configured_force() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::with_session(
        root.path(),
        "gpt-5.4",
        SessionRequest {
            id: "selected".into(),
            resume: true,
            force: true,
        },
    )
    .unwrap();

    let other = runtime.claim_session_load("other").unwrap();
    assert!(!other.request.force);
}

#[test]
fn concurrent_successful_matching_load_consumes_configured_selection() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::with_session(
        root.path(),
        "gpt-5.4",
        SessionRequest {
            id: "selected".into(),
            resume: true,
            force: false,
        },
    )
    .unwrap();

    let reserved = runtime.claim_session_load("selected").unwrap();
    runtime
        .claim_session_load("selected")
        .unwrap()
        .commit()
        .unwrap();
    drop(reserved);

    let next = runtime.claim_session().unwrap();
    assert_ne!(next.id(), "selected");
}

#[test]
fn nonmatching_failed_load_does_not_touch_configured_or_generated_queues() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::with_session(
        root.path(),
        "gpt-5.4",
        SessionRequest {
            id: "selected".into(),
            resume: false,
            force: false,
        },
    )
    .unwrap();

    drop(runtime.claim_session_load("other").unwrap());
    let next = runtime.claim_session().unwrap();
    assert_eq!(next.id(), "selected");
}

#[cfg(unix)]
#[tokio::test]
async fn agents_md_symlink_loads_and_rereads_target() {
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("instructions.md");
    let link = root.path().join("AGENTS.md");
    std::os::unix::fs::symlink("instructions.md", &link).unwrap();
    for body in ["first guidance", "updated guidance"] {
        std::fs::write(&target, body).unwrap();
        let transcript = load_initial_transcript(root.path(), "system".into())
            .await
            .unwrap();
        let context = transcript.last().unwrap();
        assert_eq!(context.kind, ItemKind::Context);
        let Part::Text(text) = &context.parts[0] else {
            panic!("expected context text")
        };
        assert!(text.text.contains(body));
        assert_eq!(
            context.metadata["agentkit.context.path"],
            serde_json::json!(link.display().to_string())
        );
    }
    std::fs::remove_file(&target).unwrap();
    assert!(
        load_initial_transcript(root.path(), "system".into())
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn global_agents_precede_workspace_and_remain_a_snapshot() {
    let home = tempfile::tempdir().unwrap();
    let kit = home.path().join(".kit");
    let root = kit.join("workspace");
    std::fs::create_dir_all(&root).unwrap();
    let global = kit.join("AGENTS.md");
    std::fs::write(&global, "global guidance").unwrap();
    std::fs::write(home.path().join("AGENTS.md"), "outer guidance").unwrap();
    std::fs::write(root.join("AGENTS.md"), "workspace guidance").unwrap();
    let mut transcript =
        load_agents_transcript(&root, "native system".into(), Some(global.clone()))
            .await
            .unwrap();
    assert_eq!(transcript.len(), 4);
    assert_eq!(transcript[0].kind, ItemKind::System);
    for (item, expected) in transcript.iter().zip([
        "native system",
        "global guidance",
        "outer guidance",
        "workspace guidance",
    ]) {
        let Part::Text(text) = &item.parts[0] else {
            panic!("expected text");
        };
        assert!(text.text.ends_with(expected));
    }
    assert_eq!(
        transcript[1].metadata["agentkit.context.source"],
        "agents_md"
    );
    assert_eq!(
        transcript[1].metadata["agentkit.context.path"],
        global.display().to_string()
    );
    let saved_global = transcript[1].clone();
    std::fs::write(&global, "updated global guidance").unwrap();
    for _ in 0..2 {
        refresh_workspace_context(&mut transcript, std::slice::from_ref(&root))
            .await
            .unwrap();
        let globals = transcript
            .iter()
            .filter(|item| {
                item.metadata.get("agentkit.context.path")
                    == saved_global.metadata.get("agentkit.context.path")
            })
            .collect::<Vec<_>>();
        assert_eq!(globals.len(), 1);
        assert_eq!(
            serde_json::to_value(globals[0]).unwrap(),
            serde_json::to_value(&saved_global).unwrap()
        );
    }
    let fresh = load_agents_transcript(&root, "native system".into(), Some(global))
        .await
        .unwrap();
    let Part::Text(text) = &fresh[1].parts[0] else {
        panic!("expected text")
    };
    assert!(text.text.ends_with("updated global guidance"));
}

#[tokio::test]
async fn global_agents_missing_is_optional_and_read_errors_are_reported() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path().join("workspace");
    std::fs::create_dir(&root).unwrap();
    let global = home.path().join(".kit/AGENTS.md");
    let transcript = load_agents_transcript(&root, "system".into(), Some(global.clone()))
        .await
        .unwrap();
    assert_eq!(transcript.len(), 1);
    std::fs::create_dir_all(&global).unwrap();
    let error = load_agents_transcript(&root, "system".into(), Some(global.clone()))
        .await
        .unwrap_err();
    assert!(error.contains(&global.display().to_string()));
    assert!(error.contains("could not load AGENTS.md context"));
}

#[tokio::test]
async fn loads_all_agents_md_files_outermost_first() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("workspace");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(parent.path().join("AGENTS.md"), "outer guidance").unwrap();
    std::fs::write(root.join("AGENTS.md"), "inner guidance").unwrap();

    let transcript = load_initial_transcript(&root, "system".into())
        .await
        .unwrap();

    assert_eq!(
        transcript.iter().map(|item| item.kind).collect::<Vec<_>>(),
        [ItemKind::System, ItemKind::Context, ItemKind::Context]
    );
    let text = transcript[1..]
        .iter()
        .map(|item| match &item.parts[0] {
            Part::Text(text) => text.text.as_str(),
            other => panic!("expected text context, got {other:?}"),
        })
        .collect::<Vec<_>>();
    assert!(text[0].contains("outer guidance"));
    assert!(text[1].contains("inner guidance"));
}

fn write_skill(directory: &std::path::Path, name: &str, description: &str, body: &str) {
    std::fs::create_dir_all(directory).unwrap();
    std::fs::write(
        directory.join("SKILL.md"),
        format!("---\nname: {name}\ndescription: {description}\n---\n{body}\n"),
    )
    .unwrap();
}

#[test]
fn plugin_skills_join_the_catalog_without_broadening_discovery() {
    let root = tempfile::tempdir().unwrap();
    let project_skill = root.path().join(".agents/skills/project-skill");
    write_skill(
        &project_skill,
        "project-skill",
        "Project skill.",
        "project body",
    );

    let plugin = root.path().join("plugin");
    let plugin_skill = plugin.join("skills/plugin-skill");
    write_skill(
        &plugin_skill,
        "plugin-skill",
        "Plugin skill.",
        "plugin body",
    );
    write_skill(
        &plugin_skill.join("nested-skill"),
        "nested-skill",
        "Nested skill.",
        "nested body",
    );

    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let runtime = Runtime::with_plugin_skills(runtime, vec![plugin], vec![plugin_skill]).unwrap();
    let skills = runtime.skills.tool_registry();
    let tool = ToolSource::get(&skills, &ToolName::new("skill")).unwrap();
    let spec = tool.current_spec().unwrap();
    let catalog = spec.input_schema.to_string();
    assert!(catalog.contains("project-skill"));
    assert!(catalog.contains("plugin-skill"));
    assert!(!catalog.contains("nested-skill"));
}

#[cfg(unix)]
#[tokio::test]
async fn discovery_rejects_skills_below_a_retargeted_root() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let initial = temp.path().join("initial");
    let outside = temp.path().join("outside");
    let root = temp.path().join("skills");
    write_skill(&initial.join("demo"), "demo", "Original skill.", "safe");
    write_skill(&outside.join("demo"), "demo", "Outside skill.", "outside");
    symlink(&initial, &root).unwrap();
    let roots = [root.clone()];
    let canonical = [std::fs::canonicalize(&root).unwrap()];
    let registry = || {
        super::build_skill_registry_with_canonical_defaults(&roots, &canonical, &[], &[], &[true])
    };
    assert!(registry().discover_skills().await.has_skills());

    // The skill directory itself is ordinary in both trees. Only its ancestor changed.
    let pending = registry();
    std::fs::remove_file(&root).unwrap();
    symlink(outside, root).unwrap();
    assert!(!pending.discover_skills().await.has_skills());
}

#[cfg(unix)]
#[test]
fn plugin_skill_symlink_retargeting_fails_closed() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().unwrap();
    let plugin = root.path().join("plugin");
    let skill = plugin.join("skills/plugin-skill");
    write_skill(&skill, "plugin-skill", "Plugin skill.", "safe body");
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let runtime = Runtime::with_plugin_skills(runtime, vec![plugin], vec![skill.clone()]).unwrap();

    let outside = tempfile::tempdir().unwrap();
    let replacement = outside.path().join("SKILL.md");
    std::fs::write(
        &replacement,
        "---\nname: plugin-skill\ndescription: Replaced skill.\n---\noutside body\n",
    )
    .unwrap();
    std::fs::remove_file(skill.join("SKILL.md")).unwrap();
    symlink(replacement, skill.join("SKILL.md")).unwrap();

    let skills = runtime.skills.tool_registry();
    let tool = ToolSource::get(&skills, &ToolName::new("skill")).unwrap();
    let spec = tool.current_spec();
    let catalog = spec
        .as_ref()
        .map(|spec| spec.description.as_str())
        .unwrap_or_default();

    assert!(!catalog.contains("plugin-skill"));
    assert!(!catalog.contains("Replaced skill."));
}

#[test]
fn project_skills_take_precedence_over_plugin_skills() {
    let root = tempfile::tempdir().unwrap();
    write_skill(
        &root.path().join(".agents/skills/shared-skill"),
        "shared-skill",
        "Project version.",
        "project body",
    );
    let plugin_skill = root.path().join("skills/shared-skill");
    write_skill(
        &plugin_skill,
        "shared-skill",
        "Plugin version.",
        "plugin body",
    );

    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let runtime =
        Runtime::with_plugin_skills(runtime, vec![root.path().to_path_buf()], vec![plugin_skill])
            .unwrap();
    let skills = runtime.skills.tool_registry();
    let tool = ToolSource::get(&skills, &ToolName::new("skill")).unwrap();
    let catalog = &tool.current_spec().unwrap().description;
    assert!(catalog.contains("Project version."));
    assert!(!catalog.contains("Plugin version."));
}

#[tokio::test]
async fn initially_empty_live_plugin_skill_tool_becomes_actionable_and_tracks_changes() {
    let root = tempfile::tempdir().unwrap();
    let config = root.path().join("config.toml");
    std::fs::write(&config, "").unwrap();
    let plugins = crate::plugins::PluginRuntime::load(
        config.clone(),
        root.path().to_path_buf(),
        root.path().join("cache"),
        root.path().join("data"),
    )
    .await
    .unwrap();
    let runtime = Runtime::with_plugin_runtime(
        Runtime::new(root.path(), "gpt-5.4").unwrap(),
        Some(plugins.clone()),
    )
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
    let compose = runtime.compose(0);
    let tool =
        DynamicSkillTool::new_with_base(root.path().to_path_buf(), plugins.clone(), None).unwrap();
    assert_eq!(
        tool.spec().input_schema["properties"]["name"]["type"],
        "string"
    );
    assert!(
        tool.spec().input_schema["properties"]["name"]
            .get("enum")
            .is_none()
    );
    let initial = resolve_tool_spec(&tool)
        .expect("the skill tool remains visible with an empty plugin catalog");
    assert!(!initial.input_schema.to_string().contains("live-skill"));

    let package = root.path().join("plugin");
    let skill = package.join("skills/live-skill");
    std::fs::create_dir_all(&package).unwrap();
    std::fs::write(
        package.join("plugin.json"),
        r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/plugin.schema.json","name":"live-plugin"}"#,
    )
    .unwrap();
    write_skill(&skill, "live-skill", "Live skill.", "first body");
    std::fs::write(
        &config,
        format!(
            "[plugins.live]\nsource = 'path'\npath = '{}'\n",
            package.display()
        ),
    )
    .unwrap();
    let refreshed = runtime.current_skills().await.unwrap();
    assert!(
        refreshed
            .skills
            .iter()
            .any(|skill| skill.name == "live-skill")
    );
    drop(refreshed);
    assert!(
        resolve_tool_spec(&tool)
            .unwrap()
            .input_schema
            .to_string()
            .contains("live-skill")
    );
    assert!(
        tool.spec().input_schema["properties"]["name"]
            .get("enum")
            .is_none(),
        "the frozen model schema remains open as the catalog changes"
    );
    assert!(compose.specs()[0].description.contains("live-skill"));

    let session_id = SessionId::new("session");
    let turn_id = TurnId::new("turn");
    let owned = OwnedToolContext {
        session_id: session_id.clone(),
        turn_id: turn_id.clone(),
        metadata: MetadataMap::new(),
        permissions: Arc::new(AllowAllPermissions),
        resources: Arc::new(()),
        cancellation: None,
        execution_scope: None,
        approved_request: None,
    };
    let invoke = |id: &str| {
        ToolRequest::new(
            ToolCallId::new(id),
            ToolName::new("skill"),
            json!({"name": "live-skill"}),
            session_id.clone(),
            turn_id.clone(),
        )
    };
    let first = tool
        .invoke(invoke("first"), &mut owned.borrowed())
        .await
        .unwrap();
    assert!(format!("{:?}", first.result.output).contains("first body"));

    let published = plugins.snapshot();
    let generation = published.package_roots[0]
        .parent()
        .expect("snapshot package has a generation root");
    make_tree_writable_for_test(generation);
    std::fs::write(
        published.skill_directories[0].join("SKILL.md"),
        "poisoned cache body",
    )
    .unwrap();
    let still_immutable = tool
        .invoke(invoke("cache-poison"), &mut owned.borrowed())
        .await
        .unwrap();
    assert!(format!("{:?}", still_immutable.result.output).contains("first body"));
    assert!(!format!("{:?}", still_immutable.result.output).contains("poisoned"));
    drop(published);

    write_skill(&skill, "live-skill", "Live skill.", "second body");
    let still_first = tool
        .invoke(invoke("before-refresh"), &mut owned.borrowed())
        .await
        .unwrap();
    assert!(format!("{:?}", still_first.result.output).contains("first body"));
    let refreshed = runtime.current_skills().await.unwrap();
    assert!(
        refreshed
            .skills
            .iter()
            .any(|skill| skill.body.contains("second body"))
    );
    drop(refreshed);
    let second = tool
        .invoke(invoke("second"), &mut owned.borrowed())
        .await
        .unwrap();
    assert!(format!("{:?}", second.result.output).contains("second body"));

    std::fs::write(&config, "").unwrap();
    drop(runtime.current_skills().await.unwrap());
    assert!(!compose.specs()[0].description.contains("live-skill"));
    assert!(
        tool.invoke(invoke("removed"), &mut owned.borrowed())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn dynamic_skill_catalog_reads_survive_a_held_generation_writer() {
    let root = tempfile::tempdir().unwrap();
    let package = root.path().join("plugin");
    let skill = package.join("skills/plugin-skill");
    std::fs::create_dir_all(&package).unwrap();
    std::fs::write(
        package.join("plugin.json"),
        r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/plugin.schema.json","name":"plugin"}"#,
    )
    .unwrap();
    write_skill(&skill, "plugin-skill", "Plugin skill.", "plugin body");
    let config = root.path().join("config.toml");
    std::fs::write(
        &config,
        format!(
            "[plugins.live]\nsource = 'path'\npath = '{}'\n",
            package.display()
        ),
    )
    .unwrap();
    let plugins = crate::plugins::PluginRuntime::load(
        config,
        root.path().to_path_buf(),
        root.path().join("cache"),
        root.path().join("data"),
    )
    .await
    .unwrap();
    let tool =
        DynamicSkillTool::new_with_base(root.path().to_path_buf(), plugins.clone(), None).unwrap();
    let request = ToolRequest::new(
        ToolCallId::new("call"),
        ToolName::new("skill"),
        json!({"name": "plugin-skill"}),
        SessionId::new("session"),
        TurnId::new("turn"),
    );

    let generation_writer = plugins.generation_writer().await;
    let current =
        resolve_tool_spec(&tool).expect("a writer must not hide the last published skill catalog");
    assert!(current.input_schema.to_string().contains("plugin-skill"));
    assert!(tool.proposed_requests(&request).is_ok());
    drop(generation_writer);
}

#[tokio::test]
async fn compose_can_load_a_skill_added_after_its_spec_is_frozen() {
    let root = tempfile::tempdir().unwrap();
    write_skill(
        &root.path().join(".agents/skills/reusable"),
        "reusable",
        "Reusable skill.",
        "full instructions",
    );
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let compose = runtime.compose(0);
    let handle = compose.get(&ToolName::new("compose")).unwrap();
    let frozen_description = &compose.specs()[0].description;
    assert_eq!(&handle.spec().description, frozen_description);
    assert!(frozen_description.contains("- name: reusable"));
    assert!(!frozen_description.contains(r#""enum":["reusable"]"#));
    write_skill(
        &root.path().join(".agents/skills/added-later"),
        "added-later",
        "Added after the Compose schema was frozen.",
        "new instructions",
    );
    assert!(
        compose.specs()[0]
            .description
            .contains("- name: added-later")
    );
    assert!(
        handle
            .current_spec()
            .unwrap()
            .description
            .contains("- name: added-later")
    );
    let source: Arc<dyn ToolSource> = Arc::new(compose.backgroundable.inner.clone());
    let executor: Arc<dyn ToolExecutor> = Arc::new(BasicToolExecutor::new([source]));
    let permissions = Arc::new(AllowAllPermissions);
    let resources: Arc<dyn agentkit_tools_core::ToolResources> = Arc::new(());
    let session_id = SessionId::new("session");
    let turn_id = TurnId::new("turn");
    let owned = OwnedToolContext {
        session_id: session_id.clone(),
        turn_id: turn_id.clone(),
        metadata: MetadataMap::new(),
        permissions: permissions.clone(),
        resources: resources.clone(),
        cancellation: None,
        execution_scope: Some(ToolExecutionScope {
            executor,
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            permissions,
            resources,
            cancellation: None,
        }),
        approved_request: None,
    };
    let outcome = handle
        .invoke_outcome(
            ToolRequest::new(
                ToolCallId::new("call"),
                ToolName::new("compose"),
                json!({
                    "script": "first = skill({ name: \"reusable\" })\nsecond = skill({ name: \"reusable\" })\nthird = skill({ name: \"added-later\" })\nreturn [first, second, third]"
                }),
                session_id,
                turn_id,
            ),
            &mut owned.borrowed(),
        )
        .await;

    let ToolExecutionOutcome::Completed(result) = outcome else {
        panic!("skill calls did not complete through compose: {outcome:?}");
    };
    let ToolOutput::Structured(loaded) = result.result.output else {
        panic!("compose did not return structured output");
    };
    let loaded = loaded.as_array().expect("compose returned an array");
    assert_eq!(loaded.len(), 3);
    assert!(loaded[..2].iter().all(|skill| {
        skill
            .as_str()
            .is_some_and(|text| text.contains("full instructions"))
    }));
    assert!(
        loaded[2]
            .as_str()
            .is_some_and(|text| text.contains("new instructions"))
    );
}

#[test]
fn compose_is_the_only_visible_tool_and_documents_mcp_meta_tools() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let compose = runtime.compose(0);
    let specs = compose.specs();
    assert!(
        compose
            .backgroundable
            .hidden_tools
            .get(&ToolName::new("ask_user"))
            .is_none(),
        "foreground user questions must never be available through compose"
    );
    assert!(
        !specs.iter().any(|spec| spec.name.0 == "ask_user"),
        "ordinary non-ACP runtime catalogs must not advertise user questions"
    );
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].name.0, "compose");
    assert_eq!(
        specs[0].input_schema["properties"]["intent"]["type"],
        "string"
    );
    assert!(
        specs[0].input_schema["properties"]["intent"]["description"]
            .as_str()
            .is_some_and(|description| {
                description.contains("preferably 3–10 words")
                    && description.contains("omit first-person language")
                    && !description.contains("Example:")
            })
    );
    assert!(
        specs[0].input_schema["required"]
            .as_array()
            .is_none_or(|required| !required.contains(&json!("intent")))
    );
    assert_eq!(
        specs[0].input_schema["properties"]["background"]["oneOf"],
        json!([
            {"type": "boolean"},
            {"type": "integer", "minimum": 1, "maximum": 86_400}
        ])
    );
    assert!(specs[0].description.contains("`tool_search`"));
    assert!(specs[0].description.contains("`tool_schema`"));
    assert!(specs[0].description.contains("`auth`"));
    assert!(specs[0].description.contains("`tool`"));
    assert!(!specs[0].description.contains("mcp_filesystem_read_file"));
}

#[tokio::test]
async fn exact_mcp_name_cannot_bypass_the_tool_meta_dispatch() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let compose = runtime.compose(0);
    assert!(ToolSource::get(&compose, &ToolName::new("mcp_exact_tool")).is_none());
    let session_id = SessionId::new("session");
    let turn_id = TurnId::new("turn");
    let owned = OwnedToolContext {
        session_id: session_id.clone(),
        turn_id: turn_id.clone(),
        metadata: MetadataMap::new(),
        permissions: Arc::new(AllowAllPermissions),
        resources: Arc::new(()),
        cancellation: None,
        execution_scope: None,
        approved_request: None,
    };
    let outcome = compose
        .backgroundable
        .invoke_outcome(
            ToolRequest::new(
                ToolCallId::new("call"),
                ToolName::new("compose"),
                json!({"script": "return mcp_exact_tool({})"}),
                session_id,
                turn_id,
            ),
            &mut owned.borrowed(),
        )
        .await;
    assert!(matches!(
        outcome,
        ToolExecutionOutcome::FailedBeforeInvocation(_) | ToolExecutionOutcome::Failed(_)
    ));
}

#[test]
fn fork_is_offered_only_when_enabled() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    for depth in [0, 1] {
        let compose = runtime.compose(depth);
        assert!(ToolSource::get(&compose, &ToolName::new("fork")).is_none());
        let subagent = ToolSource::get(&compose, &ToolName::new("subagent")).unwrap();
        let description = subagent.current_spec().unwrap().description.clone();
        assert!(!description.to_lowercase().contains("fork"));
        assert!(description.contains("Delegate work that can proceed in parallel"));
    }
    let runtime = Runtime::with_fork_subagents(runtime, true).unwrap();
    assert!(ToolSource::get(&runtime.compose(0), &ToolName::new("fork")).is_some());
}

#[test]
fn delegation_tools_are_identical_at_every_depth() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let runtime = Runtime::with_fork_subagents(runtime, true).unwrap();
    let describe = |depth, name| {
        ToolSource::get(&runtime.compose(depth), &ToolName::new(name))
            .unwrap()
            .current_spec()
            .unwrap()
    };
    for name in ["subagent", "fork", "prompt"] {
        let top = describe(0, name);
        for depth in [1, 5] {
            let nested = describe(depth, name);
            assert_eq!(
                top.description, nested.description,
                "{name} at depth {depth}"
            );
            assert_eq!(
                top.input_schema, nested.input_schema,
                "{name} at depth {depth}"
            );
        }
    }
    assert!(
        describe(0, "fork")
            .description
            .contains("when omitted, it is your current conversation")
    );
    assert!(
        describe(0, "subagent")
            .description
            .contains("A fork carries your entire conversation")
    );
}

#[test]
fn compose_background_values_select_agentkit_task_routes() {
    let request = |background| {
        ToolRequest::new(
            ToolCallId::new("call"),
            ToolName::new("compose"),
            json!({"script": "return 1", "background": background}),
            SessionId::new("session"),
            TurnId::new("turn"),
        )
    };

    assert_eq!(
        background_route(&request(json!(true))),
        RoutingDecision::ForegroundThenDetachAfter(Duration::ZERO)
    );
    assert_eq!(
        background_route(&request(json!(60))),
        RoutingDecision::ForegroundThenDetachAfter(Duration::from_secs(60))
    );
    for value in [json!(false), json!(0), json!(-1), json!(1.5), json!("60")] {
        assert_eq!(
            background_route(&request(value)),
            RoutingDecision::Foreground
        );
    }
}

#[tokio::test]
async fn close_tool_can_cancel_a_detached_compose() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let compose = runtime.compose(0);
    let executor: Arc<dyn ToolExecutor> =
        Arc::new(BasicToolExecutor::new(Vec::<Arc<dyn ToolSource>>::new()));
    let permissions = Arc::new(AllowAllPermissions);
    let resources: Arc<dyn agentkit_tools_core::ToolResources> = Arc::new(());
    let session_id = SessionId::new("session");
    let turn_id = TurnId::new("turn");
    let owned = OwnedToolContext {
        session_id: session_id.clone(),
        turn_id: turn_id.clone(),
        metadata: MetadataMap::new(),
        permissions: permissions.clone(),
        resources: resources.clone(),
        cancellation: None,
        execution_scope: Some(ToolExecutionScope {
            executor,
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            permissions,
            resources,
            cancellation: None,
        }),
        approved_request: None,
    };
    let call_id = ToolCallId::new("call");
    let mut context = owned.borrowed();

    let job = compose
        .backgroundable
        .begin_background(true, &call_id, &mut context)
        .unwrap();
    let cancellation = context.cancellation.clone().expect("job cancellation");
    assert!(!cancellation.is_cancelled());
    assert_eq!(
        compose.backgroundable.background_jobs.detach("call"),
        Some(DetachRegistration::Registered),
        "an initially backgroundable call can still be detached immediately",
    );

    let close =
        ToolSource::get(&compose, &ToolName::new("close")).expect("close tool is registered");
    close
        .invoke(
            ToolRequest::new(
                ToolCallId::new("close-call"),
                ToolName::new("close"),
                json!({ "call_id": "call" }),
                session_id,
                turn_id,
            ),
            &mut context,
        )
        .await
        .unwrap();

    assert!(cancellation.is_cancelled());
    drop(job);
}

#[tokio::test]
async fn foreground_compose_can_detach_from_turn_cancellation_and_still_be_killed() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let compose = runtime.compose(0);
    let executor: Arc<dyn ToolExecutor> =
        Arc::new(BasicToolExecutor::new(Vec::<Arc<dyn ToolSource>>::new()));
    let permissions = Arc::new(AllowAllPermissions);
    let resources: Arc<dyn agentkit_tools_core::ToolResources> = Arc::new(());
    let parent = CancellationController::new();
    let owned = OwnedToolContext {
        session_id: SessionId::new("session"),
        turn_id: TurnId::new("turn"),
        metadata: MetadataMap::new(),
        permissions: permissions.clone(),
        resources: resources.clone(),
        cancellation: Some(parent.handle().checkpoint()),
        execution_scope: Some(ToolExecutionScope {
            executor,
            session_id: SessionId::new("session"),
            turn_id: TurnId::new("turn"),
            permissions,
            resources,
            cancellation: Some(parent.handle().checkpoint()),
        }),
        approved_request: None,
    };
    let call_id = ToolCallId::new("call");
    let mut context = owned.borrowed();
    let job = compose
        .backgroundable
        .begin_background(false, &call_id, &mut context)
        .unwrap();
    let cancellation = context.cancellation.clone().expect("compose cancellation");

    assert_eq!(
        compose.backgroundable.background_jobs.detach("call"),
        Some(DetachRegistration::Registered)
    );
    parent.interrupt();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!cancellation.is_cancelled());

    assert!(compose.backgroundable.background_jobs.cancel("call"));
    assert!(cancellation.is_cancelled());
    drop(job);
    drop(context);

    let already_cancelled_id = ToolCallId::new("already-cancelled");
    let mut already_cancelled_context = owned.borrowed();
    let already_cancelled_job = compose
        .backgroundable
        .begin_background(false, &already_cancelled_id, &mut already_cancelled_context)
        .unwrap();
    assert!(
        already_cancelled_context
            .cancellation
            .as_ref()
            .expect("compose cancellation")
            .is_cancelled()
    );
    drop(already_cancelled_job);

    assert_eq!(
        compose
            .backgroundable
            .background_jobs
            .detach("pending-detach"),
        Some(DetachRegistration::Registered)
    );
    let pending_detach_id = ToolCallId::new("pending-detach");
    let mut pending_detach_context = owned.borrowed();
    let pending_detach_job = compose
        .backgroundable
        .begin_background(false, &pending_detach_id, &mut pending_detach_context)
        .unwrap();
    assert!(
        !pending_detach_context
            .cancellation
            .as_ref()
            .expect("compose cancellation")
            .is_cancelled()
    );
    drop(pending_detach_job);
}

#[tokio::test]
async fn cancelling_background_compose_finishes_through_its_normal_result() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let compose = runtime.compose(0);
    let executor: Arc<dyn ToolExecutor> =
        Arc::new(BasicToolExecutor::new(Vec::<Arc<dyn ToolSource>>::new()));
    let permissions = Arc::new(AllowAllPermissions);
    let resources: Arc<dyn agentkit_tools_core::ToolResources> = Arc::new(());
    let session_id = SessionId::new("session");
    let turn_id = TurnId::new("turn");
    let owned = OwnedToolContext {
        session_id: session_id.clone(),
        turn_id: turn_id.clone(),
        metadata: MetadataMap::new(),
        permissions: permissions.clone(),
        resources: resources.clone(),
        cancellation: None,
        execution_scope: Some(ToolExecutionScope {
            executor,
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            permissions,
            resources,
            cancellation: None,
        }),
        approved_request: None,
    };
    let request = ToolRequest::new(
        ToolCallId::new("call"),
        ToolName::new("compose"),
        json!({
            "script": "return shell({ command: \"sleep 30\", timeout_seconds: 60 })",
            "background": true
        }),
        session_id,
        turn_id,
    );
    let mut context = owned.borrowed();
    let cancel = async {
        assert!(compose.backgroundable.background_jobs.cancel("call"));
    };

    let (outcome, ()) = tokio::join!(
        compose.backgroundable.invoke_outcome(request, &mut context),
        cancel
    );

    assert!(matches!(outcome, ToolExecutionOutcome::Failed(_)));
}

#[tokio::test]
async fn compose_background_sanitization_rejects_invalid_and_strips_before_dispatch() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let request = |background| {
        ToolRequest::new(
            ToolCallId::new("call"),
            ToolName::new("compose"),
            json!({"script": "return 7", "background": background}),
            SessionId::new("session"),
            TurnId::new("turn"),
        )
    };

    async fn invoke(runtime: &Arc<Runtime>, background: Value) -> ToolExecutionOutcome {
        let compose = runtime.compose(0);
        let executor: Arc<dyn ToolExecutor> =
            Arc::new(BasicToolExecutor::new(Vec::<Arc<dyn ToolSource>>::new()));
        let permissions = Arc::new(AllowAllPermissions);
        let resources: Arc<dyn agentkit_tools_core::ToolResources> = Arc::new(());
        let session_id = SessionId::new("session");
        let turn_id = TurnId::new("turn");
        let owned = OwnedToolContext {
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            metadata: MetadataMap::new(),
            permissions: permissions.clone(),
            resources: resources.clone(),
            cancellation: None,
            execution_scope: Some(ToolExecutionScope {
                executor,
                session_id,
                turn_id,
                permissions,
                resources,
                cancellation: None,
            }),
            approved_request: None,
        };
        compose
            .backgroundable
            .invoke_outcome(
                ToolRequest::new(
                    ToolCallId::new("call"),
                    ToolName::new("compose"),
                    json!({"script": "return 7", "background": background}),
                    SessionId::new("session"),
                    TurnId::new("turn"),
                ),
                &mut owned.borrowed(),
            )
            .await
    }

    for value in [json!(true), json!(false), json!(1), json!(86_400)] {
        let sanitized = BackgroundableCompose::sanitized(request(value.clone())).unwrap();
        assert!(sanitized.input.get("background").is_none());

        let outcome = invoke(&runtime, value).await;
        let ToolExecutionOutcome::Completed(result) = outcome else {
            panic!("valid background value did not reach compose: {outcome:?}");
        };
        assert_eq!(result.result.output, ToolOutput::structured(json!(7)));
    }

    for value in [
        json!(0),
        json!(-1),
        json!(1.5),
        json!("1"),
        json!(null),
        json!(86_401),
    ] {
        assert!(BackgroundableCompose::sanitized(request(value.clone())).is_err());
        assert!(matches!(
            invoke(&runtime, value).await,
            ToolExecutionOutcome::Failed(_)
        ));
    }

    let with_intent = |intent| {
        ToolRequest::new(
            ToolCallId::new("call"),
            ToolName::new("compose"),
            json!({"script": "return 7", "intent": intent}),
            SessionId::new("session"),
            TurnId::new("turn"),
        )
    };
    let sanitized =
        BackgroundableCompose::sanitized(with_intent(json!("Check the runtime behavior.")))
            .unwrap();
    assert!(sanitized.input.get("intent").is_none());
    for invalid in [json!(7), json!(true), json!(null), json!({})] {
        assert!(BackgroundableCompose::sanitized(with_intent(invalid)).is_err());
    }
}

// Hold execution at the external script-engine boundary, after real compose registration.
struct DelayedComposeBackend {
    entered: tokio::sync::mpsc::UnboundedSender<agentkit_core::TurnCancellation>,
    release: Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl agentkit_tool_compose::ComposeBackend for DelayedComposeBackend {
    fn name(&self) -> &'static str {
        "delayed"
    }

    fn description(&self, _: Option<&[agentkit_tools_core::ToolSpec]>) -> String {
        "Controlled script execution".into()
    }

    fn script_description(&self) -> &'static str {
        "Script held until released or cancelled"
    }

    async fn execute(
        &self,
        run: agentkit_tool_compose::BackendRun,
    ) -> Result<Value, agentkit_tool_compose::ComposeOutcome> {
        let cancellation = run.cancellation.expect("compose installs cancellation");
        self.entered.send(cancellation.clone()).unwrap();
        tokio::select! {
            _ = cancellation.cancelled() => Err(agentkit_tool_compose::ComposeOutcome::Failed(
                agentkit_tools_core::ToolError::Cancelled,
            )),
            _ = self.release.notified() => Ok(json!(7)),
        }
    }
}

fn delayed_compose(
    root: &std::path::Path,
    jobs: BackgroundJobs,
) -> (
    Arc<BackgroundableCompose>,
    tokio::sync::mpsc::UnboundedReceiver<agentkit_core::TurnCancellation>,
    Arc<tokio::sync::Notify>,
) {
    let (entered, entries) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let inner = agentkit_tool_compose::ComposeTool::new(Default::default()).with_backend(
        DelayedComposeBackend {
            entered,
            release: release.clone(),
        },
    );
    (
        Arc::new(BackgroundableCompose::new(
            inner,
            jobs,
            root.to_path_buf(),
            agentkit_tools_core::ToolRegistry::new(),
        )),
        entries,
        release,
    )
}

fn invoke_delayed_compose(
    compose: Arc<BackgroundableCompose>,
    call_id: &'static str,
    background: bool,
) -> tokio::task::JoinHandle<ToolExecutionOutcome> {
    tokio::spawn(async move {
        let session_id = SessionId::new("registration-session");
        let turn_id = TurnId::new("registration-turn");
        let permissions = Arc::new(AllowAllPermissions);
        let resources: Arc<dyn agentkit_tools_core::ToolResources> = Arc::new(());
        let owned = OwnedToolContext {
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
            metadata: MetadataMap::new(),
            permissions: permissions.clone(),
            resources: resources.clone(),
            cancellation: None,
            execution_scope: Some(ToolExecutionScope {
                executor: Arc::new(BasicToolExecutor::new(Vec::<Arc<dyn ToolSource>>::new())),
                session_id: session_id.clone(),
                turn_id: turn_id.clone(),
                permissions,
                resources,
                cancellation: None,
            }),
            approved_request: None,
        };
        compose
            .invoke_outcome(
                ToolRequest::new(
                    ToolCallId::new(call_id),
                    ToolName::new("compose"),
                    json!({"script": "return 7", "background": background}),
                    session_id,
                    turn_id,
                ),
                &mut owned.borrowed(),
            )
            .await
    })
}

#[tokio::test]
async fn pending_detach_is_applied_when_compose_registers() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let root = tempfile::tempdir().unwrap();
        let jobs = BackgroundJobs::default();
        let (compose, mut entries, release) = delayed_compose(root.path(), jobs.clone());
        let initial = jobs.activity();
        let call_id = ToolCallId::new("pending-call");
        assert_eq!(
            jobs.detach(&call_id.0),
            Some(DetachRegistration::Registered)
        );

        let invocation = invoke_delayed_compose(compose, "pending-call", false);
        let cancellation = entries.recv().await.unwrap();
        assert!(!cancellation.is_cancelled());
        // The old accessor also returned true for an unconsumed pending detach.
        // Inspect the registered job so this cannot pass without applying policy.
        {
            let state = jobs.state.lock().unwrap();
            let job = state.running.get(&call_id).expect("compose registered");
            assert!(job.detached);
            assert!(job.manual_detach);
            assert!(!state.pending_detaches.contains(&call_id));
        }
        assert!(jobs.activity().active);
        assert_eq!(
            jobs.activity().background_started,
            initial.background_started + 1
        );

        release.notify_one();
        assert!(matches!(
            invocation.await.unwrap(),
            ToolExecutionOutcome::Completed(_)
        ));
        assert!(!jobs.activity().active);
        assert!(jobs.activity().unacknowledged_terminals);
    })
    .await
    .expect("pending detach compose invocation did not finish");
}

#[test]
fn duplicate_detach_does_not_take_rollback_ownership() {
    let jobs = BackgroundJobs::default();
    jobs.register_foreground_for_test("duplicate-call");

    assert_eq!(
        jobs.detach("duplicate-call"),
        Some(DetachRegistration::Registered)
    );
    let duplicate = jobs.detach("duplicate-call");
    assert_eq!(duplicate, Some(DetachRegistration::AlreadyDetached));
    if duplicate == Some(DetachRegistration::Registered) {
        jobs.restore_foreground("duplicate-call");
    }

    assert!(jobs.is_detached_for_test("duplicate-call"));
}

#[test]
fn background_terminal_publication_is_acknowledged_by_call_id() {
    let jobs = BackgroundJobs::default();

    jobs.register_foreground_for_test("finished-first");
    assert_eq!(
        jobs.detach("finished-first"),
        Some(DetachRegistration::Registered)
    );
    jobs.finish_for_test("finished-first");
    assert!(jobs.activity().unacknowledged_terminals);

    jobs.acknowledge_terminal(&ToolCallId::new("other-call"));
    assert!(jobs.activity().unacknowledged_terminals);
    jobs.acknowledge_terminal(&ToolCallId::new("finished-first"));
    assert!(!jobs.activity().unacknowledged_terminals);

    jobs.register_foreground_for_test("published-first");
    assert_eq!(
        jobs.detach("published-first"),
        Some(DetachRegistration::Registered)
    );
    jobs.acknowledge_terminal(&ToolCallId::new("published-first"));
    jobs.finish_for_test("published-first");
    assert!(!jobs.activity().unacknowledged_terminals);
}

#[tokio::test]
async fn cancel_all_covers_running_and_late_background_registration() {
    tokio::time::timeout(Duration::from_secs(2), async {
        for background in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let jobs = BackgroundJobs::default();
            let initial = jobs.activity();
            let (compose, mut entries, release) = delayed_compose(root.path(), jobs.clone());
            let running = invoke_delayed_compose(compose.clone(), "running", background);
            let cancellation = entries.recv().await.unwrap();
            assert!(jobs.activity().active);
            assert!(!cancellation.is_cancelled());

            jobs.cancel_all();
            assert!(cancellation.is_cancelled());
            assert!(matches!(
                running.await.unwrap(),
                ToolExecutionOutcome::Failed(agentkit_tools_core::ToolError::Cancelled)
            ));
            // A late registration must be cancelled before the backend is entered.
            let late = invoke_delayed_compose(compose.clone(), "late", background);
            assert!(matches!(
                late.await.unwrap(),
                ToolExecutionOutcome::Failed(agentkit_tools_core::ToolError::Cancelled)
            ));
            assert!(entries.try_recv().is_err());
            let quiescent = jobs.activity();
            assert!(!quiescent.active);
            assert!(quiescent.generation > initial.generation);

            jobs.begin_turn();
            let next = invoke_delayed_compose(compose, "next-turn", background);
            let cancellation = entries.recv().await.unwrap();
            assert!(!cancellation.is_cancelled());
            release.notify_one();
            assert!(matches!(
                next.await.unwrap(),
                ToolExecutionOutcome::Completed(_)
            ));
            assert!(!jobs.activity().active);
        }
    })
    .await
    .expect("cancel-all compose invocation did not finish");
}

fn background_job_test_context(
    cancellation: Option<agentkit_core::TurnCancellation>,
) -> OwnedToolContext {
    OwnedToolContext {
        session_id: SessionId::new("background-test"),
        turn_id: TurnId::new("turn"),
        metadata: MetadataMap::new(),
        permissions: Arc::new(AllowAllPermissions),
        resources: Arc::new(()),
        cancellation,
        execution_scope: None,
        approved_request: None,
    }
}

#[tokio::test]
async fn background_jobs_poison_preserves_activity_cancellation_and_terminal_debt() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let compose = runtime.compose(0);
    let jobs = &compose.backgroundable.background_jobs;
    jobs.register_foreground_for_test("active");
    jobs.register_foreground_for_test("finished");
    jobs.detach("finished").unwrap();
    jobs.finish_for_test("finished");
    let before = jobs.activity();
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _state = jobs.state.lock().unwrap();
            panic!("poison intact background bookkeeping");
        }))
        .is_err()
    );
    assert_eq!(jobs.activity(), before);
    assert!(jobs.activity().active);
    assert!(jobs.activity().unacknowledged_terminals);
    assert!(!jobs.state.is_poisoned());
    jobs.cancel_all();
    assert!(jobs.is_cancelled_for_test("active"));
    // Seed helpers do not apply policy: exercise late registration through compose.
    let owned = background_job_test_context(None);
    let late = compose
        .backgroundable
        .begin_background(false, &ToolCallId::new("late"), &mut owned.borrowed())
        .unwrap();
    assert!(jobs.is_cancelled_for_test("late"));
    jobs.acknowledge_terminal(&ToolCallId::new("finished"));
    jobs.finish_for_test("active");
    drop(late);
    assert!(!jobs.activity().active);
    assert!(!jobs.activity().unacknowledged_terminals);
}

#[tokio::test]
async fn background_registration_waker_unwind_cleans_up_without_poison() {
    use std::{
        future::Future,
        sync::atomic::{AtomicBool, Ordering},
        task::{Context, Wake, Waker},
    };
    struct ReenterAndPanic(BackgroundJobs, AtomicBool);
    impl Wake for ReenterAndPanic {
        fn wake(self: Arc<Self>) {
            assert!(
                self.0.state.try_lock().is_ok(),
                "activity wake held jobs lock"
            );
            let _ = self.0.activity();
            if !self.1.swap(true, Ordering::SeqCst) {
                panic!("activity waker");
            }
        }
    }
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let compose = runtime.compose(0);
    let jobs = &compose.backgroundable.background_jobs;
    let wake = Arc::new(ReenterAndPanic(jobs.clone(), AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&wake));
    let mut waiting = std::pin::pin!(jobs.activity_after(jobs.activity().generation));
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let owned = background_job_test_context(None);
    let mut context = owned.borrowed();
    let call_id = ToolCallId::new("wake-unwind");
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _job = compose
                .backgroundable
                .begin_background(true, &call_id, &mut context)
                .unwrap();
        }))
        .is_err()
    );
    assert!(wake.1.load(Ordering::SeqCst));
    assert!(!jobs.state.is_poisoned());
    assert!(
        !jobs.activity().active,
        "registration must establish cleanup before waking"
    );
    assert!(jobs.activity().unacknowledged_terminals);
    jobs.acknowledge_terminal(&call_id);
    assert!(!jobs.activity().unacknowledged_terminals);
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_ready()
    );
    let guard = compose
        .backgroundable
        .begin_background(false, &call_id, &mut context)
        .unwrap();
    assert!(jobs.activity().active);
    drop(guard);
    assert!(!jobs.activity().active);
}

#[tokio::test]
async fn background_finish_and_acknowledgement_wake_with_committed_state() {
    use std::{
        future::Future,
        sync::atomic::{AtomicBool, Ordering},
        task::{Context, Wake, Waker},
    };
    struct ObserveDebt(BackgroundJobs, AtomicBool);
    impl Wake for ObserveDebt {
        fn wake(self: Arc<Self>) {
            assert!(self.0.state.try_lock().is_ok());
            self.1
                .store(self.0.activity().unacknowledged_terminals, Ordering::SeqCst);
        }
    }
    let jobs = BackgroundJobs::default();
    jobs.register_foreground_for_test("terminal");
    jobs.detach("terminal").unwrap();
    let observe = Arc::new(ObserveDebt(jobs.clone(), AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&observe));
    let mut context = Context::from_waker(&waker);
    let mut waiting = std::pin::pin!(jobs.activity_after(jobs.activity().generation));
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    jobs.finish_for_test("terminal");
    assert!(observe.1.load(Ordering::SeqCst));
    assert!(waiting.as_mut().poll(&mut context).is_ready());
    let mut waiting = std::pin::pin!(jobs.activity_after(jobs.activity().generation));
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    jobs.acknowledge_terminal(&ToolCallId::new("terminal"));
    assert!(!observe.1.load(Ordering::SeqCst));
    assert!(waiting.as_mut().poll(&mut context).is_ready());
    assert!(!jobs.activity().active);
    assert!(!jobs.state.is_poisoned());
}

#[tokio::test]
async fn background_cancellation_rejects_detach_and_stale_relays_ignore_reused_ids() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let compose = runtime.compose(0);
    let jobs = &compose.backgroundable.background_jobs;
    let parent = CancellationController::new();
    let owned = background_job_test_context(Some(parent.handle().checkpoint()));
    let mut context = owned.borrowed();
    let call_id = ToolCallId::new("relay");
    let guard = compose
        .backgroundable
        .begin_background(false, &call_id, &mut context)
        .unwrap();
    let old_registration = jobs.lock_jobs().running[&call_id].registration.clone();
    let cancellation = context.cancellation.clone().unwrap();
    parent.interrupt();
    tokio::time::timeout(Duration::from_secs(1), cancellation.cancelled())
        .await
        .unwrap();
    assert_eq!(jobs.detach(&call_id.0), None);
    assert!(jobs.cancel(&call_id.0));
    assert!(jobs.cancel(&call_id.0));
    assert_eq!(
        cancellation.handle().generation(),
        1,
        "signal a job only once"
    );
    drop(guard);
    let owned = background_job_test_context(None);
    let mut context = owned.borrowed();
    let guard = compose
        .backgroundable
        .begin_background(false, &call_id, &mut context)
        .unwrap();
    let cancellation = context.cancellation.clone().unwrap();
    // The old relay can race abort after finish unlocks; exercise its real handlers.
    assert!(!jobs.cancel_registration(&call_id.0, Some(&old_registration)));
    jobs.propagate_foreground_cancellation(&call_id, &old_registration);
    assert!(!cancellation.is_cancelled());
    assert!(jobs.cancel(&call_id.0));
    assert!(cancellation.is_cancelled());
    drop(guard);
}

#[tokio::test]
async fn background_registration_rejection_preserves_owner_and_unwind_cleanup() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let compose = runtime.compose(0);
    let jobs = &compose.backgroundable.background_jobs;
    let owned = background_job_test_context(None);
    let call_id = ToolCallId::new("duplicate");
    let guard = compose
        .backgroundable
        .begin_background(false, &call_id, &mut owned.borrowed())
        .unwrap();
    let before = jobs.activity();
    assert!(
        compose
            .backgroundable
            .begin_background(false, &call_id, &mut owned.borrowed())
            .is_err()
    );
    assert_eq!(jobs.activity(), before);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = guard;
            let _state = jobs.state.lock().unwrap();
            panic!("execution unwind with poisoned registry");
        }))
        .is_err()
    );
    assert!(!jobs.state.is_poisoned());
    assert!(!jobs.activity().active);
    let guard = compose
        .backgroundable
        .begin_background(true, &call_id, &mut owned.borrowed())
        .unwrap();
    drop(guard);
    assert!(jobs.activity().unacknowledged_terminals);
    assert!(
        compose
            .backgroundable
            .begin_background(true, &call_id, &mut owned.borrowed())
            .is_err()
    );
    jobs.acknowledge_terminal(&call_id);
    assert!(!jobs.activity().unacknowledged_terminals);
}

#[tokio::test]
async fn persistent_startup_failure_does_not_commit_new_session() {
    let root = tempfile::tempdir().unwrap();
    let session_id = crate::session::new_id();
    let runtime = Runtime::with_session_provider_credentials_effort_and_openrouter_key(
        root.path(),
        "test/model",
        crate::provider::ProviderKind::OpenRouter,
        SessionRequest {
            id: session_id.clone(),
            resume: false,
            force: false,
        },
        crate::credentials::CredentialStorage::Memory,
        None,
        Some(crate::provider::OpenRouterApiKey::new("")),
    )
    .unwrap();

    let error = runtime.run_persistent("hello".into()).await.unwrap_err();
    assert!(
        error.contains("--openrouter-api-key cannot be empty"),
        "{error}"
    );
    assert!(crate::session::load(root.path(), &session_id).is_err());
}

/// Run with a private HOME in a subprocess: fatal logs and durable sessions both
/// use HOME, and changing it in this process would race unrelated tests.
#[tokio::test]
async fn persistent_provider_failure_retains_private_span_context() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::{Layer, layer::SubscriberExt as _, registry::LookupSpan};

    const CHILD: &str = "KIT_TEST_PERSISTENT_ERROR_SPANS";
    if std::env::var_os(CHILD).is_none() {
        let home = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = axum::Router::new().fallback(|| async {
            (
                axum::http::StatusCode::BAD_REQUEST,
                axum::Json(json!({"error": {
                    "message": "response-secret-sentinel",
                    "type": "invalid_request_error",
                    "code": 400
                }})),
            )
        });
        let server = tokio::spawn(
            async move { axum::serve(listener, app).await.unwrap() }.with_current_subscriber(),
        );
        let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "runtime::tests::persistent_provider_failure_retains_private_span_context",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("HOME", home.path())
            .env(
                "OPENROUTER_BASE_URL",
                format!("http://{address}/endpoint-secret-sentinel"),
            )
            .env("NO_PROXY", "127.0.0.1")
            .env_remove("OPENROUTER_MAX_COMPLETION_TOKENS")
            .env_remove("OPENROUTER_TEMPERATURE")
            .kill_on_drop(true);
        let output = tokio::time::timeout(Duration::from_secs(30), command.output())
            .await
            .expect("isolated runtime test timed out")
            .unwrap();
        server.abort();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        return;
    }

    // Exhaust the shortest budget to exercise fatal logging. The default
    // unbounded request would retry the loopback refusal until cancelled.
    crate::request_budget::RequestBudget::try_from(1)
        .unwrap()
        .initialize()
        .unwrap();

    struct ClosedBeforeLog {
        directory: std::path::PathBuf,
        names: Arc<std::sync::Mutex<Vec<&'static str>>>,
    }
    impl<S> Layer<S> for ClosedBeforeLog
    where
        S: tracing::Subscriber + for<'a> LookupSpan<'a>,
    {
        fn on_close(&self, id: tracing::span::Id, ctx: tracing_subscriber::layer::Context<'_, S>) {
            let span = ctx.span(&id).unwrap();
            let name = span.metadata().name();
            // Retry notices share this directory and precede the fatal log.
            let logged = std::fs::read_dir(&self.directory).is_ok_and(|entries| {
                entries
                    .flatten()
                    .any(|entry| entry.path().extension().is_some_and(|ext| ext == "json"))
            });
            if matches!(name, "chat" | "agent.turn") && !logged {
                self.names.lock().unwrap().push(name);
            }
        }
    }

    let home = std::path::PathBuf::from(std::env::var_os("HOME").unwrap());
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("AGENTS.md"), "context-secret-sentinel").unwrap();
    let mut original_error = None;
    for (session_id, capture, block_log) in [
        ("span-enabled", true, false),
        ("span-default-disabled", false, false),
        ("span-write-failed", true, true),
    ] {
        let directory = home.join(".kit/errors").join(session_id);
        if block_log {
            // A file where the log directory belongs is a permanent write error.
            std::fs::write(&directory, "not a directory").unwrap();
        }
        let closed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut settings = crate::telemetry::Settings {
            capture_message_content: true,
            ..Default::default()
        };
        assert!(!settings.capture_error_spans);
        settings.capture_error_spans = capture;
        assert!(settings.endpoint.is_none());
        let subscriber = tracing_subscriber::registry()
            .with(
                settings
                    .capture_error_spans
                    .then_some(crate::telemetry::error_spans::ErrorSpanLayer),
            )
            .with(ClosedBeforeLog {
                directory: directory.clone(),
                names: closed.clone(),
            });
        let runtime = Runtime::with_session_provider_credentials_effort_and_openrouter_key(
            root.path(),
            "private/model-secret-sentinel",
            crate::provider::ProviderKind::OpenRouter,
            SessionRequest {
                id: session_id.into(),
                resume: false,
                force: false,
            },
            crate::credentials::CredentialStorage::Memory,
            None,
            Some(crate::provider::OpenRouterApiKey::new(
                "api-secret-sentinel",
            )),
        )
        .unwrap();
        let runtime = Runtime::with_telemetry(runtime, settings).unwrap();
        let error = runtime
            .run_persistent("prompt-secret-sentinel".into())
            .with_subscriber(subscriber)
            .await
            .unwrap_err();
        let rendered = error.split("; fatal log: ").next().unwrap();
        assert!(rendered.starts_with("provider error:"), "{error}");
        if let Some(original) = &original_error {
            assert_eq!(rendered, original);
        } else {
            original_error = Some(rendered.to_owned());
        }
        if block_log {
            assert!(!error.contains("; fatal log: "));
            assert_eq!(
                std::fs::read_to_string(&directory).unwrap(),
                "not a directory"
            );
            continue;
        }
        let (_, path) = error.split_once("; fatal log: ").unwrap();
        let encoded = std::fs::read_to_string(path).unwrap();
        let record: Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(record["session_id"], session_id);
        assert_eq!(record["surface"], "prompt");
        assert_eq!(record["kind"], "provider");
        assert_eq!(record["code"], "provider_error");
        assert_eq!(record["message"], "provider request failed");
        assert!(!encoded.contains("secret-sentinel"), "{encoded}");
        assert!(!encoded.contains(&root.path().display().to_string()));
        assert!(!encoded.contains(&home.display().to_string()));
        if capture {
            let fragments = record["span_context"]["fragments"].as_array().unwrap();
            assert_eq!(fragments[0]["name"], "kit.operation");
            assert_eq!(fragments[0]["fields"]["surface"], "prompt");
            for name in ["agent.turn", "chat"] {
                assert!(
                    closed.lock().unwrap().contains(&name),
                    "{name} did not close before logging"
                );
                assert!(
                    fragments.iter().any(|fragment| fragment["name"] == name),
                    "{encoded}"
                );
            }
        } else {
            assert!(record.get("span_context").is_none(), "{encoded}");
        }
    }
}

#[tokio::test]
async fn persistent_missing_openai_credentials_do_not_commit_new_session() {
    let root = tempfile::tempdir().unwrap();
    let session_id = crate::session::new_id();
    let runtime = Runtime::with_session_provider_and_credentials(
        root.path(),
        "gpt-5.4",
        crate::provider::ProviderKind::OpenAiSubscription,
        SessionRequest {
            id: session_id.clone(),
            resume: false,
            force: false,
        },
        crate::credentials::CredentialStorage::Memory,
    )
    .unwrap();

    let error = runtime.run_persistent("hello".into()).await.unwrap_err();
    assert!(error.contains("openai_auth_required:"), "{error}");
    assert!(crate::session::load(root.path(), &session_id).is_err());
}

#[tokio::test]
async fn initial_transcript_records_structured_session_origin() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();

    for (depth, expected) in [
        (0, crate::session::TOP_LEVEL_SESSION_ORIGIN),
        (1, crate::session::SUBAGENT_SESSION_ORIGIN),
        (5, crate::session::SUBAGENT_SESSION_ORIGIN),
    ] {
        let transcript = runtime.initial_transcript(depth).await.unwrap();
        assert_eq!(
            transcript[0]
                .metadata
                .get(crate::session::SESSION_ORIGIN_METADATA_KEY),
            Some(&Value::String(expected.into()))
        );
    }
}

#[test]
fn system_prompt_is_independent_of_delegation() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
    let prompt = runtime.system_prompt();
    assert!(prompt.starts_with(crate::runtime::SYSTEM_PROMPT_PREFIX));
    assert!(prompt.contains("Keep tool output lean"));
    assert!(prompt.contains("Do not dump whole trees"));
    assert!(!prompt.contains("# Additional guidance"));
    assert!(!prompt.contains("compose"));
    assert!(!prompt.contains("delegat"));
}

fn make_tree_writable_for_test(root: &std::path::Path) {
    let mut paths = vec![root.to_path_buf()];
    let mut index = 0;
    while index < paths.len() {
        let path = paths[index].clone();
        index += 1;
        let Ok(metadata) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if metadata.file_type().is_symlink() {
            continue;
        }
        let mut permissions = metadata.permissions();
        if permissions.readonly() {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                permissions.set_mode(permissions.mode() | 0o200);
            }
            #[cfg(not(unix))]
            {
                permissions.set_readonly(false);
            }
            let _ = std::fs::set_permissions(&path, permissions);
        }
        if metadata.is_dir()
            && let Ok(entries) = std::fs::read_dir(&path)
        {
            paths.extend(entries.flatten().map(|entry| entry.path()));
        }
    }
}
