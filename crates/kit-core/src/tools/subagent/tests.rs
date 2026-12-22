use std::path::{Path, PathBuf};

use super::*;

#[test]
fn tree_slot_directory_failure_is_retryable() {
    let root = tempfile::tempdir().unwrap();
    let blocker = root.path().join("blocked");
    std::fs::write(&blocker, b"not a directory").unwrap();
    let directory = blocker.join("slots");
    let manager = manager_with_generic_harness(root.path(), Vec::new());
    manager.tree_slots.path.set(directory.clone()).unwrap();

    for _ in 0..2 {
        let error = manager.acquire_permit().unwrap_err();
        assert!(error.to_string().contains("could not create"));
        assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS);
    }

    std::fs::remove_file(&blocker).unwrap();
    let permit = manager.acquire_permit().unwrap();
    assert!(directory.is_dir());
    assert_eq!(
        tree_slot_directory(&manager.tree_slots).unwrap(),
        &directory
    );
    drop(permit);
    assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS);
}

#[test]
fn tree_slot_directory_is_shared_across_concurrent_callers() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("slots");
    let slots = TreeSlots::default();
    slots.path.set(directory.clone()).unwrap();

    std::thread::scope(|scope| {
        for _ in 0..8 {
            let slots = Arc::clone(&slots);
            let expected = &directory;
            scope.spawn(move || {
                assert_eq!(tree_slot_directory(&slots).unwrap(), expected);
                let _permit = tree_slot(expected).unwrap().unwrap();
            });
        }
    });
    assert!(directory.is_dir());
}

#[test]
fn tree_slot_directory_success_does_not_recheck_filesystem() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("slots");
    let slots = TreeSlots::default();
    slots.path.set(directory.clone()).unwrap();
    assert_eq!(tree_slot_directory(&slots).unwrap(), &directory);

    std::fs::remove_dir(&directory).unwrap();
    std::fs::write(&directory, b"not a directory").unwrap();
    assert_eq!(tree_slot_directory(&slots).unwrap(), &directory);
}

fn listing_id(value: &SubagentListing) -> &str {
    &value.id
}

type Updates = tokio::sync::broadcast::Receiver<(String, Value)>;
type EventLog = Arc<Mutex<(Updates, Vec<events::RuntimeEvent>)>>;

fn observe_events(manager: Subagents) -> (Subagents, EventLog) {
    let updates = manager.subscribe_updates("parent".into(), false);
    (manager, Arc::new(Mutex::new((updates, Vec::new()))))
}

/// Lifecycle transitions announced to ACP subscribers so far, in order.
fn emitted(events: &EventLog) -> Vec<events::RuntimeEvent> {
    use tokio::sync::broadcast::error::TryRecvError;
    let mut log = events.lock().unwrap();
    let (updates, seen) = &mut *log;
    loop {
        let update = match updates.try_recv() {
            Ok((owner, update)) if owner == "parent" => update,
            Ok(_) | Err(TryRecvError::Lagged(_)) => continue,
            Err(_) => break,
        };
        let Ok(runtime) = serde_json::from_value::<events::SubagentRuntime>(
            update["_meta"][events::SUBAGENT_RUNTIME_META].clone(),
        ) else {
            continue;
        };
        let Some(lifecycle) = runtime.lifecycle else {
            continue;
        };
        seen.push(events::RuntimeEvent::SubagentStateChanged {
            id: update["sessionId"].as_str().unwrap().into(),
            name: update["title"].as_str().unwrap().into(),
            status: lifecycle.status,
            outcome: lifecycle.outcome,
            generation: lifecycle.generation,
            task: update["description"].as_str().unwrap().into(),
            parent_id: None,
            parent_name: None,
            harness: runtime.harness,
            vendor: runtime.vendor,
            model: runtime.model,
            created_at_unix_ms: runtime.created_at_unix_ms,
            generation_started_at_unix_ms: runtime.generation_started_at_unix_ms,
            generation_finished_at_unix_ms: runtime.generation_finished_at_unix_ms,
        });
    }
    seen.clone()
}

impl Subagents {
    async fn insert_starting_for_test(&self) -> String {
        let now = events::now_millis();
        let state = self
            .insert_starting(
                session::new_id(),
                State {
                    name: String::new(),
                    status: SubagentStatus::Starting,
                    task: "test".into(),
                    generation: 1,
                    handle_generation: 1,
                    outcome: None,
                    created_at_unix_ms: now,
                    generation_started_at_unix_ms: now,
                    generation_finished_at_unix_ms: None,
                    output: Value::Null,
                    updates: None,
                    harness: crate::acp_child::BUILTIN_HARNESS.into(),
                    vendor: events::HarnessVendor::Kit,
                    model: None,
                    kit: true,
                    root: self.config.root.clone(),
                    child: None,
                    recovery: None,
                    forking: None,
                    startup_reservation: Weak::new(),
                    permit: Some(self.reserve().unwrap()),
                    cache_key: None,
                },
            )
            .unwrap();
        state.lock().await.name.clone()
    }
}

#[test]
fn preferred_name_is_trimmed_and_reserved() {
    let mut used = HashSet::new();

    assert_eq!(
        allocate_display_name(&mut used, Some("  Round 2 Implementer  ")).unwrap(),
        "Round 2 Implementer"
    );
    assert!(used.contains("round 2 implementer"));
}

#[test]
fn preferred_name_collisions_receive_case_insensitive_numeric_suffixes() {
    let mut used = HashSet::from(["round 2 reviewer".into(), "round 2 reviewer 2".into()]);

    assert_eq!(
        allocate_display_name(&mut used, Some("Round 2 Reviewer")).unwrap(),
        "Round 2 Reviewer 3"
    );
}

#[test]
fn collision_suffix_keeps_name_within_32_bytes() {
    let base = "A1234567890123456789012345678901";
    let mut used = HashSet::from([base.to_lowercase()]);

    let allocated = allocate_display_name(&mut used, Some(base)).unwrap();

    assert_eq!(allocated, "A12345678901234567890123456789 2");
    assert_eq!(allocated.len(), 32);
}

#[test]
fn bounded_name_allocation_reports_an_exhausted_fallback_space() {
    let mut used = (1..=MAX_LIVE_SUBAGENTS + 1)
        .map(|number| format!("agent {number}"))
        .collect();

    assert!(allocate_display_name(&mut used, None).is_err());
}

#[test]
fn missing_or_invalid_preferred_name_uses_lowest_available_agent_fallback() {
    for candidate in [None, Some(""), Some("bad\nname"), Some("évaluator")] {
        let mut used = HashSet::from(["agent 1".into()]);
        assert_eq!(
            allocate_display_name(&mut used, candidate).unwrap(),
            "Agent 2"
        );
    }
}

#[test]
fn name_reservations_are_case_insensitive_and_reusable_after_release() {
    let mut used = HashSet::new();
    assert_eq!(
        allocate_display_name(&mut used, Some("Reviewer")).unwrap(),
        "Reviewer"
    );
    assert_eq!(
        allocate_display_name(&mut used, Some("reviewer")).unwrap(),
        "reviewer 2"
    );

    assert!(used.remove("reviewer"));
    assert_eq!(
        allocate_display_name(&mut used, Some("Reviewer")).unwrap(),
        "Reviewer"
    );
}

#[tokio::test]
async fn manager_name_allocation_is_atomic_across_concurrent_insertions() {
    let root = tempfile::tempdir().unwrap();
    let manager = manager_with_generic_harness(root.path(), vec!["--no-fork".into()]);
    let starts = (0..8)
        .map(|_| {
            let manager = manager.clone();
            tokio::spawn(async move { manager.insert_starting_for_test().await })
        })
        .collect::<Vec<_>>();
    let mut allocated = HashSet::new();
    for start in starts {
        allocated.insert(start.await.unwrap().to_lowercase());
    }

    assert_eq!(allocated.len(), 8);
    assert_eq!(manager.sessions.lock().unwrap().len(), 8);
}

#[test]
fn name_allocation_summarizes_tasks_as_single_bounded_lines() {
    assert_eq!(task_summary("  trace\n\t the   flow  "), "trace the flow");
    assert_eq!(task_summary(" \n\t "), "Untitled task");
    let summary = task_summary(&"é".repeat(97));
    assert_eq!(summary.chars().count(), 96);
    assert!(summary.ends_with('…'));
}

#[test]
fn subagent_value_reads_legacy_and_current_handles_and_rejects_malformed_shapes() {
    let legacy = serde_json::from_value::<SubagentValue>(json!({
        "id": "s-old", "output": null, "generation": 1
    }))
    .expect("legacy handle remains readable");
    assert_eq!(legacy.name, None);

    let current = serde_json::from_value::<SubagentValue>(json!({
        "id": "s-current", "name": "Scout", "output": "done", "generation": 2
    }))
    .expect("current handle remains readable");
    assert_eq!(current.name.as_deref(), Some("Scout"));
    assert!(
        serde_json::from_value::<SubagentValue>(json!({
            "id": "s-bad", "name": 42, "output": null, "generation": 1
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<SubagentValue>(json!({
            "id": "s-bad", "output": null, "generation": 1, "extra": true
        }))
        .is_err()
    );
}

#[test]
fn subagent_value_schema_accepts_legacy_and_current_handles() {
    let validator = jsonschema::validator_for(&value_schema()).unwrap();
    assert!(validator.is_valid(&json!({
        "id": "s-old", "output": null, "generation": 1
    })));
    assert!(validator.is_valid(&json!({
        "id": "s-new", "name": "Scout", "output": null, "generation": 1
    })));
    assert!(!validator.is_valid(&json!({
        "id": "s-bad", "name": 7, "output": null, "generation": 1
    })));
}

#[test]
fn model_inputs_prefer_optional_subagent_names() {
    let input = serde_json::from_value::<Input>(json!({
        "prompt": "work",
        "name": "Implementer",
        "cwd": "../other-worktree"
    }))
    .unwrap();
    assert_eq!(input.name.as_deref(), Some("Implementer"));
    assert_eq!(input.cwd, Some(PathBuf::from("../other-worktree")));
    assert!(
        serde_json::from_value::<ForkInput>(json!({
            "subagent": {"id": "s", "output": null, "generation": 1},
            "prompt": "fork work",
            "name": "Round 2 Reviewer"
        }))
        .is_ok()
    );
    let directory = tempfile::tempdir().unwrap();
    let manager = manager_with_generic_harness(directory.path(), Vec::new());
    let subagent = SubagentTool::new(manager.clone(), 1);
    let fork = ForkTool::new(manager, 1);
    let cwd = &subagent.spec.input_schema["properties"]["cwd"];
    assert_eq!(cwd["type"], "string");
    assert_eq!(cwd["minLength"], 1);
    assert!(
        cwd["description"]
            .as_str()
            .unwrap()
            .contains("Relative paths resolve from Kit's working directory")
    );
    assert!(fork.spec.input_schema["properties"].get("cwd").is_none());

    for schema in [&subagent.spec.input_schema, &fork.spec.input_schema] {
        let name = &schema["properties"]["name"];
        assert!(name.get("maxLength").is_none());
        let guidance = name["description"].as_str().unwrap();
        assert!(guidance.contains("unique among live sibling subagents"));
        assert!(guidance.contains("1-32 bytes of printable ASCII"));
        assert!(!guidance.contains('`'));
    }
}

#[test]
fn structured_output_is_parsed_and_validated() {
    let contract = OutputContract::new(json!({
        "type": "object",
        "properties": {"approved": {"type": "boolean"}},
        "required": ["approved"],
        "additionalProperties": false
    }))
    .unwrap();

    assert_eq!(
        contract.parse(r#"{"approved":true}"#).unwrap(),
        json!({"approved": true})
    );
    assert!(contract.parse(r#"{"approved":"yes"}"#).is_none());
    assert!(contract.parse("```json\n{}\n```").is_none());
}

#[test]
fn invalid_output_schema_is_rejected() {
    assert!(OutputContract::new(json!({"type": 42})).is_err());
}

#[test]
fn explicit_null_output_schema_is_rejected() {
    assert!(
        serde_json::from_value::<Input>(json!({"prompt": "test", "output_schema": null})).is_err()
    );
}

#[test]
fn boolean_output_schema_is_supported() {
    let contract = OutputContract::new(Value::Bool(true)).unwrap();
    assert_eq!(contract.parse("[1, 2]").unwrap(), json!([1, 2]));
    assert!(contract.prompt("respond".into()).ends_with("\ntrue"));
}

#[test]
fn unstructured_output_remains_text() {
    assert_eq!(
        structured_output("plain text".into(), None),
        Value::String("plain text".into())
    );
}

#[test]
fn text_only_values_keep_the_existing_json_shape() {
    let value = SubagentValue {
        id: "child".into(),
        name: None,
        output: Value::String("done".into()),
        generation: 1,
        updates: None,
    };

    assert_eq!(
        serde_json::to_value(value).unwrap(),
        json!({"id": "child", "output": "done", "generation": 1})
    );
}

fn manager_with_disconnected_session(
    root: &Path,
) -> (Subagents, Arc<AsyncMutex<State>>, SubagentValue) {
    let manager = Subagents::new(ChildConfig {
        additional_directories: Vec::new(),
        root: root.to_path_buf(),
        model: "test".into(),
        provider: Default::default(),
        reasoning_effort: None,
        openrouter_api_key: None,
        configured_mcp_config: None,
        configured_mcp_config_inherited: false,
        legacy_mcp_config: false,
        mcp_config: None,
        credential_storage: Default::default(),
        telemetry: Default::default(),
        harnesses: Default::default(),
        default_harness: crate::acp_child::BUILTIN_HARNESS.into(),
        parent_id: None,
        parent_name: None,
        tree_slots: None,
        inspection_only: false,
        prompt_cache_key: None,
        ahp_parent_event: None,
    });
    let state = Arc::new(AsyncMutex::new(State {
        name: "Scout".into(),
        status: SubagentStatus::Idle,
        task: "done".into(),
        generation: 1,
        handle_generation: 1,
        outcome: Some(GenerationOutcome::Success),
        created_at_unix_ms: 1,
        generation_started_at_unix_ms: 1,
        generation_finished_at_unix_ms: Some(2),
        output: Value::String("done".into()),
        updates: None,
        harness: crate::acp_child::BUILTIN_HARNESS.into(),
        vendor: events::HarnessVendor::Kit,
        model: None,
        kit: true,
        root: root.to_path_buf(),
        child: Some(ChildSession::disconnected_for_test()),
        recovery: None,
        forking: None,
        startup_reservation: Weak::new(),
        permit: Some(manager.acquire_permit().unwrap()),
        cache_key: None,
    }));
    manager.sessions.lock().unwrap().insert(
        "source".into(),
        SessionEntry {
            name: "Scout".into(),
            state: Arc::clone(&state),
        },
    );
    let prior = SubagentValue {
        id: "source".into(),
        name: Some("Scout".into()),
        output: Value::String("done".into()),
        generation: 1,
        updates: None,
    };
    (manager, state, prior)
}

#[tokio::test]
async fn close_does_not_block_listings_or_allow_stale_reuse() {
    let root = tempfile::tempdir().unwrap();
    let fixture = format!("{}/fixtures/mock-acp.py", crate::REPO_ROOT);
    let harnesses = crate::acp_child::AcpHarnesses::new(std::collections::BTreeMap::from([(
        "generic".into(),
        crate::acp_child::AcpHarnessProfile {
            command: "python3".into(),
            args: vec![fixture, "--slow-close".into()],
            permissions: Default::default(),
        },
    )]))
    .unwrap();
    let manager = Subagents::new(ChildConfig {
        additional_directories: Vec::new(),
        root: root.path().to_path_buf(),
        model: "unused".into(),
        provider: Default::default(),
        reasoning_effort: None,
        openrouter_api_key: None,
        configured_mcp_config: None,
        configured_mcp_config_inherited: false,
        legacy_mcp_config: false,
        mcp_config: None,
        credential_storage: Default::default(),
        telemetry: Default::default(),
        harnesses,
        default_harness: "acp.generic".into(),
        parent_id: None,
        parent_name: None,
        tree_slots: None,
        inspection_only: false,
        prompt_cache_key: None,
        ahp_parent_event: None,
    });
    let handle = manager
        .create(
            "base".into(),
            CreateOptions::default(),
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    let close_manager = manager.clone();
    let close_id = handle.id.clone();
    let close = tokio::spawn(async move {
        close_manager
            .close(&close_id, &TurnCancellation::default())
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let listing = tokio::time::timeout(
        std::time::Duration::from_millis(150),
        manager.list(&TurnCancellation::default()),
    )
    .await
    .expect("listing blocked behind child close")
    .unwrap();
    assert!(listing.is_empty());
    let reuse = tokio::time::timeout(
        std::time::Duration::from_millis(150),
        manager.prompt(
            handle,
            "stale reuse".into(),
            TurnCancellation::default(),
            None,
        ),
    )
    .await
    .expect("reuse blocked behind child close");
    assert!(reuse.is_err());
    close.await.unwrap().unwrap();
}

#[tokio::test]
async fn listing_omits_closed_subagents() {
    let directory = tempfile::tempdir().unwrap();
    let (manager, state, prior) = manager_with_disconnected_session(directory.path());
    let (child, closed) = ChildSession::closure_probe_for_test();
    state.lock().await.child = Some(child);
    drop(state);

    let cancellation = TurnCancellation::default();
    assert_eq!(manager.list(&cancellation).await.unwrap().len(), 1);
    assert_eq!(
        listing_id(&manager.list(&cancellation).await.unwrap()[0]),
        prior.id
    );
    manager.close(&prior.id, &cancellation).await.unwrap();
    assert!(manager.list(&cancellation).await.unwrap().is_empty());
    assert!(manager.lookup(&prior).is_err());
    tokio::time::timeout(std::time::Duration::from_secs(1), closed)
        .await
        .expect("closing did not terminate the child actor")
        .unwrap();
}

#[tokio::test]
async fn dropping_a_session_manager_terminates_its_children() {
    let directory = tempfile::tempdir().unwrap();
    let (manager, state, _) = manager_with_disconnected_session(directory.path());
    let (child, closed) = ChildSession::closure_probe_for_test();
    state.lock().await.child = Some(child.clone());
    manager.monitor_child_exit("source".into(), &state, &child);
    drop(child);
    drop(state);

    drop(manager);

    tokio::time::timeout(std::time::Duration::from_secs(1), closed)
        .await
        .expect("manager drop did not terminate the child actor")
        .unwrap();
}

#[test]
fn close_input_accepts_a_handle_subagent_id_or_background_call_id() {
    let handle = json!({"id": "child", "output": "done", "generation": 1});
    let id = json!({"id": "child"});
    let call_id = json!({"call_id": "call_123"});
    assert_eq!(
        serde_json::from_value::<CloseInput>(handle)
            .unwrap()
            .target()
            .0,
        "child"
    );
    assert_eq!(
        serde_json::from_value::<CloseInput>(id).unwrap().target().0,
        "child"
    );
    assert_eq!(
        serde_json::from_value::<CloseInput>(call_id)
            .unwrap()
            .target(),
        ("call_123".into(), true)
    );
    assert!(serde_json::from_value::<CloseInput>(json!({"id": "child", "extra": true})).is_err());
}

#[test]
fn live_session_limit_is_120_per_manager() {
    let directory = tempfile::tempdir().unwrap();
    let manager = manager_with_generic_harness(directory.path(), Vec::new());
    // This tests a manager's local limit, not the invoking Kit process's shared
    // delegation tree. Use a private real slot directory without changing env.
    manager
        .tree_slots
        .path
        .set(directory.path().join("slots"))
        .unwrap();
    let permits = (0..MAX_LIVE_SUBAGENTS)
        .map(|_| manager.reserve().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(permits.len(), 120);
    assert_eq!(
        manager.reserve().unwrap_err().to_string(),
        "live subagent session limit (120) reached"
    );
}

#[test]
fn invalid_structured_output_remains_recoverable_as_text() {
    let contract = OutputContract::new(json!({"type": "object"})).unwrap();

    assert_eq!(
        structured_output("not JSON".into(), Some(&contract)),
        Value::String("not JSON".into())
    );
}

#[tokio::test]
async fn pending_stop_cancels_before_provider_dispatch() {
    let controller = agentkit_core::CancellationController::new();
    let checkpoint = controller.handle().checkpoint();
    controller.interrupt();
    let adapter =
        crate::provider::SelectableAdapter::new(crate::ProviderKind::OpenRouter, "unused").unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let manager = manager_with_generic_harness(workspace.path(), vec![]);
    let result = crate::discovery::discover(
        adapter,
        &manager.discovery_config("parent"),
        0,
        crate::discovery::Brief {
            user_direction: vec![],
            prior_reply: None,
            attachments: vec![],
            work_history: String::new(),
        },
        Some(checkpoint),
    )
    .await;
    assert!(matches!(result, Err(agentkit_loop::LoopError::Cancelled)));
}

#[tokio::test(start_paused = true)]
async fn discovery_recovers_after_local_and_tree_capacity_return() {
    use futures_util::FutureExt;

    let root = tempfile::tempdir().unwrap();
    let manager = manager_with_generic_harness(root.path(), vec![]);
    manager.tree_slots.path.set(root.path().to_owned()).unwrap();
    let local = manager
        .capacity
        .try_acquire_many(MAX_LIVE_SUBAGENTS as u32)
        .unwrap();
    let mut slots = (0..MAX_TREE_SUBAGENTS)
        .map(|_| tree_slot(root.path()).unwrap().unwrap())
        .collect::<Vec<_>>();
    let cancellation = TurnCancellation::default();
    let (release, mut released) = oneshot::channel();
    let pending = manager.discovery_permit(release, &cancellation);
    tokio::pin!(pending);
    assert!(pending.as_mut().now_or_never().is_none());
    drop(local);
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    assert!(pending.as_mut().now_or_never().is_none());
    assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS);
    assert!(
        manager
            .reserve()
            .unwrap_err()
            .to_string()
            .contains("delegation tree")
    );
    tokio::time::resume();
    // Let the full-tree scan finish before returning the slot.
    drop(manager.tree_slots.discovery_scan.lock().await);
    drop(slots.pop().unwrap());
    let permit = pending.await.unwrap();
    assert!(tree_slot(root.path()).unwrap().is_none());
    assert!(matches!(
        released.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    drop(permit);
    assert!(released.await.is_err());
    assert!(manager.reserve().is_ok());
}

#[tokio::test(start_paused = true)]
async fn discovery_rejects_capacity_returned_after_deadline() {
    use futures_util::FutureExt;

    let root = tempfile::tempdir().unwrap();
    let manager = manager_with_generic_harness(root.path(), vec![]);
    let directory = root.path().join("slots");
    manager.tree_slots.path.set(directory.clone()).unwrap();
    let local = manager
        .capacity
        .try_acquire_many(MAX_LIVE_SUBAGENTS as u32)
        .unwrap();
    let cancellation = TurnCancellation::default();
    let pending = manager.discovery_permit(oneshot::channel().0, &cancellation);
    tokio::pin!(pending);
    assert!(pending.as_mut().now_or_never().is_none());
    tokio::time::advance(std::time::Duration::from_secs(11)).await;
    drop(local);
    let error = pending.await.unwrap_err();
    assert!(error.to_string().contains("live subagent session limit"));
    assert!(!directory.exists());
    assert!(manager.reserve().is_ok());
}

#[tokio::test(start_paused = true)]
async fn discovery_scan_queue_respects_cancellation_and_deadline() {
    use futures_util::FutureExt;

    let root = tempfile::tempdir().unwrap();
    let manager = manager_with_generic_harness(root.path(), vec![]);
    let directory = root.path().join("slots");
    manager.tree_slots.path.set(directory.clone()).unwrap();
    let busy = manager.tree_slots.discovery_scan.lock().await;
    for interrupt in [true, false] {
        let controller = agentkit_core::CancellationController::new();
        let cancellation = controller.handle().checkpoint();
        let pending = manager.discovery_permit(oneshot::channel().0, &cancellation);
        tokio::pin!(pending);
        assert!(pending.as_mut().now_or_never().is_none());
        assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS);
        if interrupt {
            controller.interrupt();
            assert!(matches!(pending.await, Err(ChildError::Cancelled)));
        } else {
            tokio::time::advance(std::time::Duration::from_secs(11)).await;
            assert!(
                pending
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("delegation tree")
            );
        }
    }
    drop(busy);
    assert!(!directory.exists());
    assert!(manager.reserve().is_ok());
}

#[test]
fn discovery_discards_late_blocking_scan_result() {
    use futures_util::FutureExt;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let manager = manager_with_generic_harness(root.path(), vec![]);
        manager.tree_slots.path.set(root.path().to_owned()).unwrap();
        // Keep the scan queued until the caller has given up.
        let (unblock, blocked) = oneshot::channel::<()>();
        let worker = tokio::task::spawn_blocking(move || blocked.blocking_recv());
        let cancellation = TurnCancellation::default();
        let pending = manager.discovery_permit(oneshot::channel().0, &cancellation);
        tokio::pin!(pending);
        assert!(pending.as_mut().now_or_never().is_none());
        assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS);
        tokio::time::advance(std::time::Duration::from_secs(11)).await;
        assert!(pending.await.is_err());
        unblock.send(()).unwrap();
        worker.await.unwrap().unwrap();
        // A barrier on the same blocking pool also waits for result cleanup.
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert!(manager.tree_slots.discovery_scan.try_lock().is_ok());
        assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS);
        let slot = std::fs::File::open(root.path().join("slot-0")).unwrap();
        slot.try_lock().unwrap();
    });
}

#[tokio::test]
async fn discovery_capacity_wait_is_interruptible_and_io_errors_are_immediate() {
    use futures_util::FutureExt;

    let root = tempfile::tempdir().unwrap();
    let manager = manager_with_generic_harness(root.path(), vec![]);
    manager.tree_slots.path.set(root.path().to_owned()).unwrap();
    let local = manager
        .capacity
        .try_acquire_many(MAX_LIVE_SUBAGENTS as u32)
        .unwrap();
    let controller = agentkit_core::CancellationController::new();
    let cancellation = controller.handle().checkpoint();
    let pending = manager.discovery_permit(oneshot::channel().0, &cancellation);
    tokio::pin!(pending);
    assert!(pending.as_mut().now_or_never().is_none());
    controller.interrupt();
    assert!(matches!(pending.await, Err(ChildError::Cancelled)));
    drop(local);

    std::fs::create_dir(root.path().join("slot-0")).unwrap();
    let error = manager
        .discovery_permit(oneshot::channel().0, &TurnCancellation::default())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("could not open subagent slot"));
    assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS);
}

#[tokio::test(start_paused = true)]
async fn discovery_respects_exhausted_owner_capacity() {
    let root = tempfile::tempdir().unwrap();
    let manager = manager_with_generic_harness(root.path(), vec![]);
    manager
        .tree_slots
        .path
        .set(root.path().join("slots"))
        .unwrap();
    let _permits = (0..MAX_LIVE_SUBAGENTS)
        .map(|_| manager.reserve().unwrap())
        .collect::<Vec<_>>();
    let error = tokio::time::timeout(std::time::Duration::from_secs(11), discover_once(&manager))
        .await
        .expect("admission must not be retried")
        .unwrap_err();
    assert!(error.to_string().contains("live subagent session limit"));
}

async fn discover_once(
    manager: &Subagents,
) -> Result<crate::discovery::Outcome, agentkit_loop::LoopError> {
    crate::discovery::discover(
        crate::provider::SelectableAdapter::new(crate::ProviderKind::OpenRouter, "selected")
            .unwrap(),
        &manager.discovery_config("parent"),
        0,
        crate::discovery::Brief {
            user_direction: vec![],
            prior_reply: None,
            attachments: vec![],
            work_history: String::new(),
        },
        None,
    )
    .await
}

#[tokio::test]
async fn discovery_rejects_missing_executable_before_retrying() {
    use crate::acp_child::{AcpHarnessProfile, AcpHarnesses};
    let root = tempfile::tempdir().unwrap();
    let mut manager = manager_with_generic_harness(root.path(), vec![]);
    let kit = AcpHarnessProfile {
        command: root.path().join("missing").display().to_string(),
        args: vec![],
        permissions: Default::default(),
    };
    manager.config.harnesses =
        AcpHarnesses::new(std::collections::BTreeMap::from([("kit".into(), kit)])).unwrap();
    let result = tokio::time::timeout(std::time::Duration::from_secs(5), discover_once(&manager))
        .await
        .expect("startup must not be retried");
    assert!(matches!(
        result,
        Err(agentkit_loop::LoopError::InvalidState(_))
    ));
    wait_for_available_permits(&manager, MAX_LIVE_SUBAGENTS).await;
}

#[tokio::test]
async fn discovery_discards_only_abandoned_local_transcripts() {
    use crate::acp_child::{AcpHarnessProfile, AcpHarnesses};
    let root = tempfile::tempdir().unwrap();
    let mut manager = manager_with_generic_harness(root.path(), vec![]);
    let release = root.path().join("release-close");
    // Have the fixture acknowledge the exact ID passed to Kit. The host writes
    // the transcript with the real session API before settling its disposition.
    let kit = AcpHarnessProfile {
        command: "python3".into(),
        args: vec![
            "-c".into(),
            r#"import json, pathlib, runpy, sys
session = sys.argv[sys.argv.index('--session-id') + 1]
pathlib.Path('launched').write_text(session)
encode = json.dumps
def dumps(message, **kwargs):
    if message.get('result') == {'sessionId':'base'}:
        message['result']['sessionId'] = session
    return encode(message, **kwargs)
json.dumps = dumps
runpy.run_path(sys.argv[1])"#
                .into(),
            format!("{}/fixtures/mock-acp.py", crate::REPO_ROOT),
            "--prompt-delay=0".into(),
            fixture_path_arg("--close-release", &release),
        ],
        permissions: Default::default(),
    };
    manager.config.harnesses =
        AcpHarnesses::new(std::collections::BTreeMap::from([("kit".into(), kit)])).unwrap();
    for accept in [false, true] {
        let pass = Subagents::run_discovery(
            manager.discovery_config("parent"),
            "brief".into(),
            0,
            TurnCancellation::default(),
        )
        .await
        .unwrap();
        assert_eq!(pass.output.as_ref().unwrap(), "brief");
        let id = std::fs::read_to_string(root.path().join("launched")).unwrap();
        drop(
            session::open(
                root.path(),
                &id,
                false,
                false,
                vec![agentkit_core::Item::text(
                    agentkit_core::ItemKind::User,
                    "brief",
                )],
            )
            .unwrap(),
        );
        if accept {
            pass.accept();
            wait_for_available_permits(&manager, MAX_LIVE_SUBAGENTS).await;
            assert!(session::belongs_to_workspace(root.path(), &id).unwrap());
            session::delete_workspace(root.path(), &id).unwrap();
        } else {
            let discard = pass.discard();
            tokio::pin!(discard);
            assert!(futures_util::poll!(&mut discard).is_pending());
            assert!(session::belongs_to_workspace(root.path(), &id).unwrap());
            std::fs::write(&release, "").unwrap();
            discard.await.unwrap();
            assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS);
            assert!(!session::belongs_to_workspace(root.path(), &id).unwrap());
        }
    }
}

#[tokio::test]
async fn discovery_retries_failed_session_and_repeated_malformed_decisions() {
    use crate::acp_child::{AcpHarnessProfile, AcpHarnesses};
    let root = tempfile::tempdir().unwrap();
    let requests = root.path().join("requests.jsonl");
    let release = root.path().join("release-close");
    // A fresh ACP process handles each attempt. Fail the first prompt like a
    // nested provider error, then exercise the former two-decision cutoff.
    let kit = AcpHarnessProfile {
        command: "python3".into(),
        args: vec![
            "-c".into(),
            r#"import json, pathlib, runpy, sys
state = pathlib.Path('attempt')
attempt = int(state.read_text()) if state.exists() else 0
def requests(stream):
    for line in stream:
        request = json.loads(line)
        if request.get('method') == 'session/prompt':
            state.write_text(str(attempt + 1))
            if attempt == 0:
                print(json.dumps({'jsonrpc':'2.0', 'id':request['id'],
                    'error':{'code':-32603, 'message':'nested agent turn failed'}}), flush=True)
                continue
            text = 'invalid' if attempt < 3 else '{"kind":"yield","reason":"done"}'
            request['params']['prompt'] = [{'type':'text','text':text}]
        yield json.dumps(request)
sys.stdin = requests(sys.stdin)
runpy.run_path(sys.argv[1])"#
                .into(),
            format!("{}/fixtures/mock-acp.py", crate::REPO_ROOT),
            "--prompt-delay=0".into(),
            fixture_path_arg("--request-log", &requests),
            fixture_path_arg("--close-release", &release),
        ],
        permissions: Default::default(),
    };
    let mut manager = manager_with_generic_harness(root.path(), vec![]);
    manager.config.harnesses =
        AcpHarnesses::new(std::collections::BTreeMap::from([("kit".into(), kit)])).unwrap();
    manager
        .tree_slots
        .path
        .set(root.path().join("slots"))
        .unwrap();
    let discovery = discover_once(&manager);
    tokio::pin!(discovery);
    tokio::select! {
        result = &mut discovery => panic!("failed prompt did not wait for close: {result:?}"),
        _ = wait_for_logged(&requests, |req| matches!(req, LoggedRequest::Close { .. })) => {}
    }
    // There is spare capacity. Even after the maximum initial backoff, no
    // replacement can start before this failed session releases its slot.
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    assert!(futures_util::poll!(&mut discovery).is_pending());
    tokio::time::resume();
    assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS - 1);
    std::fs::write(release, "").unwrap();
    let result = tokio::time::timeout(std::time::Duration::from_secs(10), discovery)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, crate::discovery::Outcome::Yield { reason } if reason == "done"));
    wait_for_available_permits(&manager, MAX_LIVE_SUBAGENTS).await;
}

#[tokio::test]
async fn discovery_retry_waits_cancellably_for_the_last_slot() {
    use crate::acp_child::{AcpHarnessProfile, AcpHarnesses};
    for interrupt in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let requests = root.path().join("requests.jsonl");
        let release = root.path().join("release-close");
        // The fixture echoes its prompt. Only the second process echoes a
        // valid decision; the first must be allowed to close before it starts.
        let kit = AcpHarnessProfile {
            command: "python3".into(),
            args: vec![
                "-c".into(),
                r#"import json, pathlib, runpy, sys
if pathlib.Path('release-close').exists():
    sys.argv.insert(2, '--close-release=release-second')
    def reply(line):
        request = json.loads(line)
        if request.get('method') == 'session/prompt':
            request['params']['prompt'] = [{'type':'text', 'text':'{"kind":"yield","reason":"done"}'}]
        return json.dumps(request)
    sys.stdin = map(reply, sys.stdin)
runpy.run_path(sys.argv[1])"#.into(),
                format!("{}/fixtures/mock-acp.py", crate::REPO_ROOT),
                fixture_path_arg("--request-log", &requests),
                fixture_path_arg("--close-release", &release),
            ],
            permissions: Default::default(),
        };
        let mut manager = manager_with_generic_harness(root.path(), vec![]);
        manager.config.harnesses =
            AcpHarnesses::new(std::collections::BTreeMap::from([("kit".into(), kit)])).unwrap();
        manager
            .tree_slots
            .path
            .set(root.path().join("slots"))
            .unwrap();
        let _permits = (1..MAX_LIVE_SUBAGENTS)
            .map(|_| manager.reserve().unwrap())
            .collect::<Vec<_>>();
        let controller = agentkit_core::CancellationController::new();
        let config = manager.discovery_config("parent");
        let discovery = crate::discovery::discover(
            crate::provider::SelectableAdapter::new(crate::ProviderKind::OpenRouter, "selected")
                .unwrap(),
            &config,
            0,
            crate::discovery::Brief {
                user_direction: vec![],
                prior_reply: None,
                attachments: vec![],
                work_history: String::new(),
            },
            Some(controller.handle().checkpoint()),
        );
        tokio::pin!(discovery);
        tokio::select! {
            result = &mut discovery => panic!("discovery settled before slot release: {result:?}"),
            _ = wait_for_logged(&requests, |req| matches!(req, LoggedRequest::Close { .. })) => {}
        }
        assert_eq!(manager.capacity.available_permits(), 0);
        if interrupt {
            controller.interrupt();
            assert!(matches!(
                discovery.await,
                Err(agentkit_loop::LoopError::Cancelled)
            ));
            assert_eq!(manager.capacity.available_permits(), 0);
            std::fs::write(release, "").unwrap();
        } else {
            std::fs::write(release, "").unwrap();
            assert!(matches!(
                discovery.await.unwrap(),
                crate::discovery::Outcome::Yield { .. }
            ));
            // A valid result must not wait for its own close.
            assert_eq!(manager.capacity.available_permits(), 0);
            std::fs::write(root.path().join("release-second"), "").unwrap();
        }
        wait_for_available_permits(&manager, 1).await;
    }
}

#[tokio::test]
async fn dropping_discovery_cancels_prompt_and_holds_permit_through_close() {
    use crate::acp_child::{AcpHarnessProfile, AcpHarnesses};
    let root = tempfile::tempdir().unwrap();
    let requests = root.path().join("requests.jsonl");
    let prompt_release = root.path().join("release-prompt");
    let close_release = root.path().join("release-close");
    let kit = AcpHarnessProfile {
        command: "python3".into(),
        args: vec![
            format!("{}/fixtures/mock-acp.py", crate::REPO_ROOT),
            fixture_path_arg("--request-log", &requests),
            fixture_path_arg("--prompt-release", &prompt_release),
            fixture_path_arg("--close-release", &close_release),
        ],
        permissions: Default::default(),
    };
    let mut manager = manager_with_generic_harness(root.path(), vec![]);
    manager.config.harnesses =
        AcpHarnesses::new(std::collections::BTreeMap::from([("kit".into(), kit)])).unwrap();
    let adapter =
        crate::provider::SelectableAdapter::new(crate::ProviderKind::OpenRouter, "selected")
            .unwrap();
    let discovery = Box::pin(crate::Runtime::run_discovery(
        manager.discovery_config("parent"),
        0,
        "brief".into(),
        None,
        &adapter,
    ));
    tokio::select! {
        result = discovery => panic!("discovery settled before cancellation: {result:?}"),
        _ = wait_for_logged(&requests, |req| matches!(req, LoggedRequest::Prompt { .. })) => {}
    }
    wait_for_logged(&requests, |req| matches!(req, LoggedRequest::Cancel)).await;
    std::fs::write(prompt_release, "").unwrap();
    wait_for_logged(&requests, |req| matches!(req, LoggedRequest::Close { .. })).await;
    assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS - 1);
    std::fs::write(close_release, "").unwrap();
    wait_for_available_permits(&manager, MAX_LIVE_SUBAGENTS).await;
}

#[tokio::test]
async fn discovery_returns_before_closing_its_fresh_child_without_deleting() {
    use crate::acp_child::{AcpHarnessProfile, AcpHarnesses};
    let root = tempfile::tempdir().unwrap();
    let requests = root.path().join("requests.jsonl");
    let release = root.path().join("release-close");
    let kit = AcpHarnessProfile {
        command: "python3".into(),
        args: vec![
            "-c".into(),
            r#"import json, os, pathlib, runpy, sys
pathlib.Path('slots.txt').write_text(os.environ['KIT_SUBAGENT_TREE_SLOTS'])
pathlib.Path('launch.json').write_text(json.dumps(sys.argv))
runpy.run_path(sys.argv[1])"#
                .into(),
            format!("{}/fixtures/mock-acp.py", crate::REPO_ROOT),
            fixture_path_arg("--request-log", &requests),
            fixture_path_arg("--close-release", &release),
            "--delete".into(),
        ],
        permissions: Default::default(),
    };
    let harnesses = AcpHarnesses::new(std::collections::BTreeMap::from([
        ("kit".into(), kit.clone()),
        ("generic".into(), kit),
    ]))
    .unwrap();
    let mut manager = manager_with_generic_harness(root.path(), vec![]);
    manager.config.harnesses = harnesses;
    let adapter = crate::provider::SelectableAdapter::new_with_credentials_and_effort(
        crate::ProviderKind::OpenRouter,
        "selected",
        Default::default(),
        Some(crate::ReasoningEffort::High),
    )
    .unwrap();
    let discovery = Box::pin(crate::Runtime::run_discovery(
        manager.discovery_config("parent"),
        0,
        "brief".into(),
        None,
        &adapter,
    ));
    let close = wait_for_logged(&requests, |req| matches!(req, LoggedRequest::Close { .. }));
    tokio::pin!(close);
    let pass = tokio::select! {
        result = discovery => result.unwrap(),
        _ = &mut close => panic!("discovery waited for session/close"),
    };
    assert_eq!(pass.output.as_ref().unwrap(), "brief");
    pass.accept();
    assert_eq!(
        PathBuf::from(std::fs::read_to_string(root.path().join("slots.txt")).unwrap()),
        *tree_slot_directory(&manager.tree_slots).unwrap()
    );
    let log = close.await;
    assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS - 1);
    assert!(
        manager
            .list(&TurnCancellation::default())
            .await
            .unwrap()
            .is_empty()
    );
    std::fs::write(release, "").unwrap();
    wait_for_available_permits(&manager, MAX_LIVE_SUBAGENTS).await;
    let args: Vec<String> =
        serde_json::from_slice(&std::fs::read(root.path().join("launch.json")).unwrap()).unwrap();
    for pair in [
        ["--model", "selected"],
        ["--provider", "openrouter"],
        ["--reasoning-effort", "high"],
        ["--subagent-depth", "1"],
    ] {
        assert!(args.windows(2).any(|window| window == pair));
    }
    assert!(args.iter().any(|arg| arg == "--session-id"));
    assert!(
        !args
            .iter()
            .any(|arg| arg == "--resume" || arg == "--persistent")
    );
    assert!(
        log.iter()
            .any(|request| matches!(request, LoggedRequest::New { .. }))
    );
    assert!(
        !std::fs::read_to_string(&requests)
            .unwrap()
            .contains("session/delete")
    );
}

fn manager_with_generic_harness(root: &Path, args: Vec<String>) -> Subagents {
    let fixture = format!("{}/fixtures/mock-acp.py", crate::REPO_ROOT);
    let harnesses = crate::acp_child::AcpHarnesses::new(std::collections::BTreeMap::from([(
        "generic".into(),
        crate::acp_child::AcpHarnessProfile {
            command: "python3".into(),
            args: std::iter::once(fixture)
                .chain(args)
                .chain(std::iter::once("--prompt-delay=0".into()))
                .collect(),
            permissions: Default::default(),
        },
    )]))
    .unwrap();
    Subagents::new(ChildConfig {
        additional_directories: Vec::new(),
        root: root.to_path_buf(),
        model: "unused".into(),
        provider: Default::default(),
        reasoning_effort: None,
        openrouter_api_key: None,
        configured_mcp_config: None,
        configured_mcp_config_inherited: false,
        legacy_mcp_config: false,
        mcp_config: None,
        credential_storage: Default::default(),
        telemetry: Default::default(),
        harnesses,
        default_harness: "acp.generic".into(),
        parent_id: None,
        parent_name: None,
        tree_slots: None,
        inspection_only: false,
        prompt_cache_key: None,
        ahp_parent_event: None,
    })
}

#[test]
fn selected_root_keeps_inherited_relative_paths_based_on_parent_root() {
    let parent = tempfile::tempdir().unwrap();
    let child = tempfile::tempdir().unwrap();
    let mut config = manager_with_generic_harness(parent.path(), Vec::new()).child_config();
    config.mcp_config = Some(PathBuf::from("config/mcp.json"));
    config.credential_storage =
        crate::credentials::CredentialStorage::Filesystem(PathBuf::from("credentials"));

    let config = config.with_root(child.path().to_path_buf());

    assert_eq!(
        config.mcp_config,
        Some(parent.path().join("config/mcp.json"))
    );
    assert_eq!(
        config.credential_storage.directory(),
        Some(parent.path().join("credentials").as_path())
    );
    assert_eq!(config.root, child.path());
}

#[tokio::test]
async fn create_uses_requested_working_directory_without_changing_parent() {
    let root = tempfile::tempdir().unwrap();
    let child_root = root.path().join("other-worktree");
    std::fs::create_dir(&child_root).unwrap();
    let child_root = child_root.canonicalize().unwrap();
    let requests = root.path().join("requests.jsonl");
    let manager = manager_with_generic_harness(
        root.path(),
        vec![fixture_path_arg("--request-log", &requests)],
    );

    let source = manager
        .create(
            "MOCK_CWD".into(),
            CreateOptions {
                cwd: Some(PathBuf::from("other-worktree")),
                ..Default::default()
            },
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        source.output,
        Value::String(child_root.display().to_string())
    );
    assert_eq!(manager.config.root, root.path());
    assert_eq!(
        manager.lookup(&source).unwrap().lock().await.root,
        child_root
    );
    wait_for_logged(
        &requests,
        |request| matches!(request, LoggedRequest::New { cwd, additional_directories } if cwd == &child_root && additional_directories.is_empty()),
    )
    .await;

    let branch = manager
        .fork(
            source.clone(),
            "MOCK_CWD".into(),
            None,
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        branch.output,
        Value::String(child_root.display().to_string())
    );
    assert_eq!(
        manager.lookup(&branch).unwrap().lock().await.root,
        child_root
    );
    wait_for_logged(
        &requests,
        |request| matches!(request, LoggedRequest::Fork { cwd, additional_directories, .. } if cwd == &child_root && additional_directories.is_empty()),
    )
    .await;

    manager
        .close(&branch.id, &TurnCancellation::default())
        .await
        .unwrap();
    manager
        .close(&source.id, &TurnCancellation::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn additional_directories_reach_new_and_fork_without_changing_parent() {
    let root = tempfile::tempdir().unwrap();
    let child_root = root.path().join("other-worktree");
    std::fs::create_dir(&child_root).unwrap();
    let child_root = child_root.canonicalize().unwrap();
    let requests = root.path().join("requests.jsonl");
    let manager = manager_with_generic_harness(
        root.path(),
        vec![fixture_path_arg("--request-log", &requests)],
    );

    let directories = vec![root.path().join("extra"), root.path().join("second")];
    for path in &directories {
        std::fs::create_dir(path).unwrap();
    }
    let parent = manager;
    let manager = parent.fresh_for_workspace(directories.clone(), None);
    assert!(parent.child_config().additional_directories.is_empty());
    let sibling = parent.fresh_for_workspace(Vec::new(), None);
    assert!(sibling.child_config().additional_directories.is_empty());

    let source = manager
        .create(
            "MOCK_CWD".into(),
            CreateOptions {
                cwd: Some(PathBuf::from("other-worktree")),
                ..Default::default()
            },
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        source.output,
        Value::String(child_root.display().to_string())
    );
    assert_eq!(manager.config.root, root.path());
    assert_eq!(
        manager.lookup(&source).unwrap().lock().await.root,
        child_root
    );
    wait_for_logged(
        &requests,
        |request| matches!(request, LoggedRequest::New { cwd, additional_directories } if cwd == &child_root && additional_directories == &directories),
    )
    .await;

    let branch = manager
        .fork(
            source.clone(),
            "MOCK_CWD".into(),
            None,
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        branch.output,
        Value::String(child_root.display().to_string())
    );
    assert_eq!(
        manager.lookup(&branch).unwrap().lock().await.root,
        child_root
    );
    wait_for_logged(
        &requests,
        |request| matches!(request, LoggedRequest::Fork { cwd, additional_directories, .. } if cwd == &child_root && additional_directories == &directories),
    )
    .await;

    manager
        .close(&branch.id, &TurnCancellation::default())
        .await
        .unwrap();
    manager
        .close(&source.id, &TurnCancellation::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn create_rejects_invalid_requested_working_directory() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    std::fs::write(&file, "not a directory").unwrap();
    let manager = manager_with_generic_harness(root.path(), Vec::new());

    let missing = manager
        .create(
            "work".into(),
            CreateOptions {
                cwd: Some(PathBuf::from("missing")),
                ..Default::default()
            },
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap_err();
    assert!(
        missing
            .to_string()
            .contains("could not open subagent working directory")
    );

    let not_directory = manager
        .create(
            "work".into(),
            CreateOptions {
                cwd: Some(file),
                ..Default::default()
            },
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap_err();
    assert!(
        not_directory
            .to_string()
            .contains("subagent working directory is not a directory")
    );
    assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS);
}

fn fixture_path_arg(name: &str, path: &Path) -> String {
    format!("{name}={}", path.display())
}

#[derive(Debug, serde::Deserialize, PartialEq, Eq)]
#[serde(tag = "method")]
enum LoggedRequest {
    #[serde(rename = "session/new")]
    New {
        cwd: PathBuf,
        #[serde(rename = "additionalDirectories")]
        additional_directories: Vec<PathBuf>,
    },
    #[serde(rename = "session/fork")]
    Fork {
        #[serde(rename = "sessionId")]
        session_id: String,
        cwd: PathBuf,
        #[serde(rename = "additionalDirectories")]
        additional_directories: Vec<PathBuf>,
    },
    #[serde(rename = "session/prompt")]
    Prompt {
        #[serde(rename = "sessionId")]
        session_id: String,
        text: String,
    },
    #[serde(rename = "session/cancel")]
    Cancel,
    #[serde(rename = "session/close")]
    Close {
        #[serde(rename = "sessionId")]
        session_id: String,
    },
    #[serde(other)]
    Other,
}

fn logged_requests(path: &Path) -> Vec<LoggedRequest> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

async fn wait_for_logged(
    path: &Path,
    matches: impl Fn(&LoggedRequest) -> bool,
) -> Vec<LoggedRequest> {
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let requests = logged_requests(path);
            if requests.iter().any(&matches) {
                return requests;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("mock ACP request was not observed")
}

async fn wait_for_available_permits(manager: &Subagents, expected: usize) {
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if manager.capacity.available_permits() == expected {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("subagent capacity was not released");
}

#[derive(Default)]
struct ScenarioOptions {
    fail_delete: bool,
    gate_new: bool,
    gate_fork: bool,
    gate_close: bool,
    gate_prompt: Option<&'static str>,
    fail_close_session: Option<&'static str>,
}

struct MockAcpScenario {
    _root: tempfile::TempDir,
    manager: Subagents,
    requests: std::path::PathBuf,
    new_release: std::path::PathBuf,
    fork_release: std::path::PathBuf,
    prompt_release: std::path::PathBuf,
    close_release: std::path::PathBuf,
}

impl MockAcpScenario {
    fn new(options: ScenarioOptions) -> Self {
        let root = tempfile::tempdir().unwrap();
        let requests = root.path().join("requests.jsonl");
        let new_release = root.path().join("release-new");
        let fork_release = root.path().join("release-fork");
        let prompt_release = root.path().join("release-prompt");
        let close_release = root.path().join("release-close");
        let mut args = vec![fixture_path_arg("--request-log", &requests)];
        if options.fail_delete {
            args.extend(["--delete".into(), "--fail-delete".into()]);
        }
        if options.gate_new {
            args.push(fixture_path_arg("--new-release", &new_release));
        }
        if options.gate_fork {
            args.push(fixture_path_arg("--fork-release", &fork_release));
        }
        if options.gate_close {
            args.push(fixture_path_arg("--close-release", &close_release));
        }
        if let Some(text) = options.gate_prompt {
            args.push(fixture_path_arg("--prompt-release", &prompt_release));
            args.push(format!("--prompt-release-text={text}"));
        }
        if let Some(session_id) = options.fail_close_session {
            args.push(format!("--fail-close-session={session_id}"));
        }
        let manager = manager_with_generic_harness(root.path(), args);
        Self {
            _root: root,
            manager,
            requests,
            new_release,
            fork_release,
            prompt_release,
            close_release,
        }
    }

    async fn create(&self, prompt: &str) -> SubagentValue {
        self.manager
            .create(
                prompt.into(),
                CreateOptions::default(),
                0,
                TurnCancellation::default(),
                None,
            )
            .await
            .unwrap()
    }

    fn spawn_fork(
        &self,
        source: SubagentValue,
        prompt: &'static str,
    ) -> tokio::task::JoinHandle<Result<SubagentValue, ChildError>> {
        let manager = self.manager.clone();
        tokio::spawn(async move {
            manager
                .fork(
                    source,
                    prompt.into(),
                    None,
                    0,
                    TurnCancellation::default(),
                    None,
                )
                .await
        })
    }

    async fn wait_for(&self, matches: impl Fn(&LoggedRequest) -> bool) -> Vec<LoggedRequest> {
        wait_for_logged(&self.requests, matches).await
    }

    fn release(path: &Path) {
        std::fs::write(path, b"release").unwrap();
    }
}

#[tokio::test]
async fn output_contract_sends_serialized_schema_to_child() {
    let scenario = MockAcpScenario::new(ScenarioOptions::default());
    let schema = json!({
        "type": "object",
        "description": "A quoted \"decision\"\nwith Unicode: ✓",
        "properties": {"approved": {"type": "boolean"}},
        "required": ["approved"]
    });
    let contract = OutputContract::new(schema.clone()).unwrap();
    let handle = scenario
        .manager
        .create(
            "MOCK_STRUCTURED_OUTPUT".into(),
            CreateOptions::default(),
            0,
            TurnCancellation::default(),
            Some(&contract),
        )
        .await
        .unwrap();

    assert_eq!(
        handle.output,
        json!({"approved": true, "reason": "mock approved"})
    );
    let expected = format!(
        "MOCK_STRUCTURED_OUTPUT\n\nReturn only a JSON value matching this JSON Schema. Do not wrap it in Markdown or add commentary:\n{}",
        serde_json::to_string(&schema).unwrap()
    );
    assert!(logged_requests(&scenario.requests).iter().any(|request| {
        matches!(request, LoggedRequest::Prompt { text, .. } if text == &expected)
    }));
    scenario
        .manager
        .close(&handle.id, &TurnCancellation::default())
        .await
        .unwrap();
}

mod lifecycle_events {
    use super::*;

    fn transitions(events: &EventLog) -> Vec<(SubagentStatus, Option<GenerationOutcome>)> {
        emitted(events)
            .into_iter()
            .filter_map(|event| match event {
                events::RuntimeEvent::SubagentStateChanged {
                    status, outcome, ..
                } => Some((status, outcome)),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn emits_committed_create_prompt_failure_and_close_transitions() {
        let root = tempfile::tempdir().unwrap();
        let (manager, events) = observe_events(manager_with_generic_harness(
            root.path(),
            vec!["--no-fork".into()],
        ));
        let handle = manager
            .create(
                "base task".into(),
                CreateOptions::default(),
                0,
                TurnCancellation::default(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            transitions(&events),
            vec![
                (SubagentStatus::Starting, None),
                (SubagentStatus::Working, None),
                (SubagentStatus::Idle, Some(GenerationOutcome::Success)),
            ]
        );

        let handle = manager
            .prompt(
                handle,
                "successful continuation".into(),
                TurnCancellation::default(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            &transitions(&events)[3..],
            &[
                (SubagentStatus::Working, None),
                (SubagentStatus::Idle, Some(GenerationOutcome::Success)),
            ]
        );

        let error = manager
            .prompt(
                handle.clone(),
                "MOCK_REFUSAL".into(),
                TurnCancellation::default(),
                None,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("nested agent refused the prompt"), "{error}");
        assert!(error.contains(&format!("{:?}", handle.id)), "{error}");
        manager
            .close(&handle.id, &TurnCancellation::default())
            .await
            .unwrap();

        let emitted = emitted(&events);
        assert_eq!(
            &transitions(&events)[5..],
            &[
                (SubagentStatus::Working, None),
                (SubagentStatus::Idle, Some(GenerationOutcome::Failed)),
                (SubagentStatus::Removed, Some(GenerationOutcome::Failed)),
            ]
        );
        let generations = emitted
            .iter()
            .filter_map(|event| match event {
                events::RuntimeEvent::SubagentStateChanged { generation, .. } => Some(*generation),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(generations, vec![1, 1, 1, 2, 2, 3, 3, 3]);
        assert!(
            matches!(emitted.last(), Some(events::RuntimeEvent::SubagentStateChanged { id, name, status: SubagentStatus::Removed, generation_finished_at_unix_ms: Some(_), .. }) if id.as_str() == handle.id.as_str() && Some(name.as_str()) == handle.name.as_deref())
        );
    }

    #[tokio::test]
    async fn closed_sessions_emit_one_removed_transition_before_name_reuse() {
        for (working, expected_outcome) in [
            (false, Some(GenerationOutcome::Success)),
            (true, Some(GenerationOutcome::Failed)),
        ] {
            let root = tempfile::tempdir().unwrap();
            let (manager, state, prior) = manager_with_disconnected_session(root.path());
            let (manager, events) = observe_events(manager);
            if working {
                let mut state = state.lock().await;
                state.status = SubagentStatus::Working;
                state.outcome = None;
                state.generation_finished_at_unix_ms = None;
            }

            manager.insert_starting_for_test().await;
            let removed = emitted(&events)
                    .into_iter()
                    .filter(|event| {
                        matches!(event, events::RuntimeEvent::SubagentStateChanged { id, status: SubagentStatus::Removed, .. } if id == &prior.id)
                    })
                    .collect::<Vec<_>>();
            assert_eq!(removed.len(), 1);
            assert!(matches!(
                &removed[0],
                events::RuntimeEvent::SubagentStateChanged { outcome, generation_finished_at_unix_ms: Some(_), .. } if *outcome == expected_outcome
            ));
            assert!(manager.lookup(&prior).is_err());
        }
    }

    #[tokio::test]
    async fn idle_child_exit_promptly_retires_the_direct_handle_once() {
        let root = tempfile::tempdir().unwrap();
        let (manager, events) = observe_events(manager_with_generic_harness(
            root.path(),
            vec!["--exit-after-prompt".into()],
        ));
        let handle = manager
            .create(
                "finish before exiting".into(),
                CreateOptions::default(),
                0,
                TurnCancellation::default(),
                None,
            )
            .await
            .unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if transitions(&events).last()
                    == Some(&(SubagentStatus::Removed, Some(GenerationOutcome::Success)))
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("idle child exit did not emit direct removal promptly");

        assert_eq!(
            transitions(&events),
            vec![
                (SubagentStatus::Starting, None),
                (SubagentStatus::Working, None),
                (SubagentStatus::Idle, Some(GenerationOutcome::Success)),
                (SubagentStatus::Removed, Some(GenerationOutcome::Success)),
            ]
        );
        assert!(manager.lookup(&handle).is_err());
        assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(
            transitions(&events)
                .into_iter()
                .filter(|(status, _)| *status == SubagentStatus::Removed)
                .count(),
            1
        );
        manager.insert_starting_for_test().await;
    }

    #[tokio::test]
    async fn emits_removed_after_failed_creation_and_terminal_retirement() {
        let root = tempfile::tempdir().unwrap();
        let (failed, failed_events) = observe_events(manager_with_generic_harness(
            root.path(),
            vec!["--fail-start".into()],
        ));
        assert!(
            failed
                .create(
                    "create".into(),
                    CreateOptions::default(),
                    0,
                    TurnCancellation::default(),
                    None
                )
                .await
                .is_err()
        );
        assert_eq!(
            transitions(&failed_events),
            vec![
                (SubagentStatus::Starting, None),
                (SubagentStatus::Removed, Some(GenerationOutcome::Failed)),
            ]
        );

        let (terminal, _, prior) = manager_with_disconnected_session(root.path());
        let (terminal, terminal_events) = observe_events(terminal);
        assert!(
            terminal
                .prompt(prior, "continue".into(), TurnCancellation::default(), None)
                .await
                .is_err()
        );
        assert_eq!(
            transitions(&terminal_events),
            vec![
                (SubagentStatus::Working, None),
                (SubagentStatus::Removed, Some(GenerationOutcome::Failed)),
            ]
        );
    }
}

#[tokio::test]
async fn failed_create_and_fork_startup_record_failed_removed_transitions() {
    let root = tempfile::tempdir().unwrap();
    let (failed_create, create_events) = observe_events(manager_with_generic_harness(
        root.path(),
        vec!["--fail-start".into()],
    ));
    assert!(
        failed_create
            .create(
                "create".into(),
                CreateOptions::default(),
                0,
                TurnCancellation::default(),
                None,
            )
            .await
            .is_err()
    );
    let create_events = emitted(&create_events);
    assert!(matches!(
        create_events.last(),
        Some(events::RuntimeEvent::SubagentStateChanged {
            status: SubagentStatus::Removed,
            outcome: Some(GenerationOutcome::Failed),
            generation_finished_at_unix_ms: Some(_),
            ..
        })
    ));

    let (failed_fork, fork_events) = observe_events(manager_with_generic_harness(
        root.path(),
        vec!["--fail-fork".into()],
    ));
    let source = failed_fork
        .create(
            "source".into(),
            CreateOptions::default(),
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    assert!(
        failed_fork
            .fork(
                source,
                "fork".into(),
                None,
                0,
                TurnCancellation::default(),
                None,
            )
            .await
            .is_err()
    );
    let fork_events = emitted(&fork_events);
    assert!(matches!(
        fork_events.last(),
        Some(events::RuntimeEvent::SubagentStateChanged {
            status: SubagentStatus::Removed,
            outcome: Some(GenerationOutcome::Failed),
            generation_finished_at_unix_ms: Some(_),
            ..
        })
    ));
}

#[tokio::test]
async fn close_during_create_or_fork_prompt_cannot_publish_idle() {
    let create_scenario = MockAcpScenario::new(ScenarioOptions {
        gate_new: true,
        ..Default::default()
    });
    let create_manager = create_scenario.manager.clone();
    let create = tokio::spawn(async move {
        create_manager
            .create(
                "create".into(),
                CreateOptions::default(),
                0,
                TurnCancellation::default(),
                None,
            )
            .await
    });
    create_scenario
        .wait_for(|request| matches!(request, LoggedRequest::New { .. }))
        .await;
    let starting = create_scenario
        .manager
        .list(&TurnCancellation::default())
        .await
        .unwrap();
    assert_eq!(starting.len(), 1);
    assert_eq!(starting[0].status, SubagentStatus::Starting);
    create_scenario
        .manager
        .close(&starting[0].id, &TurnCancellation::default())
        .await
        .unwrap();
    assert_eq!(
        create_scenario.manager.capacity.available_permits(),
        MAX_LIVE_SUBAGENTS - 1
    );
    MockAcpScenario::release(&create_scenario.new_release);
    assert!(create.await.unwrap().is_err());
    assert!(
        create_scenario
            .manager
            .list(&TurnCancellation::default())
            .await
            .unwrap()
            .is_empty()
    );
    wait_for_available_permits(&create_scenario.manager, MAX_LIVE_SUBAGENTS).await;

    let fork_scenario = MockAcpScenario::new(ScenarioOptions {
        gate_prompt: Some("branch"),
        ..Default::default()
    });
    let source = fork_scenario.create("source").await;
    let fork = fork_scenario.spawn_fork(source.clone(), "branch");
    fork_scenario
        .wait_for(
            |request| matches!(request, LoggedRequest::Prompt { text, .. } if text == "branch"),
        )
        .await;
    let branch = fork_scenario
        .manager
        .list(&TurnCancellation::default())
        .await
        .unwrap()
        .into_iter()
        .find(|listing| listing.id != source.id)
        .unwrap();
    assert_eq!(branch.status, SubagentStatus::Working);
    fork_scenario
        .manager
        .close(&branch.id, &TurnCancellation::default())
        .await
        .unwrap();
    MockAcpScenario::release(&fork_scenario.prompt_release);
    assert!(fork.await.unwrap().is_err());
    assert_eq!(
        fork_scenario
            .manager
            .list(&TurnCancellation::default())
            .await
            .unwrap()
            .iter()
            .map(listing_id)
            .collect::<Vec<_>>(),
        [source.id.as_str()]
    );
    fork_scenario
        .manager
        .close(&source.id, &TurnCancellation::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn native_fork_releases_the_source_before_the_branch_prompt() {
    let scenario = MockAcpScenario::new(ScenarioOptions {
        gate_fork: true,
        gate_prompt: Some("branch"),
        ..Default::default()
    });
    let source = scenario.create("source").await;
    let fork = scenario.spawn_fork(source.clone(), "branch");
    scenario
        .wait_for(|request| matches!(request, LoggedRequest::Fork { .. }))
        .await;

    let listed = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        scenario.manager.list(&TurnCancellation::default()),
    )
    .await
    .expect("list blocked behind native fork I/O")
    .unwrap();
    assert!(listed.iter().any(|listing| listing.id == source.id));
    assert!(
        listed.iter().any(|listing| {
            listing.id != source.id && listing.status == SubagentStatus::Starting
        })
    );

    // Source is fork-reserved and branch is starting: two active children,
    // not three. An unrelated reservation must remain separately visible.
    assert_eq!(scenario.manager.active_count().unwrap(), 2);
    let unrelated = scenario.manager.acquire_permit().unwrap();
    assert_eq!(scenario.manager.active_count().unwrap(), 3);
    drop(unrelated);
    assert_eq!(scenario.manager.active_count().unwrap(), 2);

    let prompt_error = scenario
        .manager
        .prompt(
            source.clone(),
            "advance source".into(),
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(prompt_error.to_string(), "subagent session is being forked");
    let fork_error = scenario
        .manager
        .fork(
            source.clone(),
            "second branch".into(),
            None,
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(fork_error.to_string(), "subagent session is being forked");

    MockAcpScenario::release(&scenario.fork_release);
    scenario
        .wait_for(
            |request| matches!(request, LoggedRequest::Prompt { text, .. } if text == "branch"),
        )
        .await;
    let advanced = scenario
        .manager
        .prompt(
            source.clone(),
            "advance source".into(),
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(advanced.generation, source.generation + 1);
    MockAcpScenario::release(&scenario.prompt_release);
    let branch = fork.await.unwrap().unwrap();
    let requests = logged_requests(&scenario.requests);
    assert_eq!(
        requests
            .iter()
            .filter(|request| matches!(request, LoggedRequest::Fork { .. }))
            .count(),
        1
    );
    assert!(requests.iter().any(|request| {
        matches!(request, LoggedRequest::Prompt { text, .. } if text == "advance source")
    }));
    scenario
        .manager
        .close(&branch.id, &TurnCancellation::default())
        .await
        .unwrap();
    scenario
        .manager
        .close(&source.id, &TurnCancellation::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn dropped_fork_with_failed_close_holds_only_its_permit_until_process_exit() {
    let scenario = MockAcpScenario::new(ScenarioOptions {
        gate_prompt: Some("branch"),
        fail_close_session: Some("branch-1"),
        ..Default::default()
    });
    let source = scenario.create("source").await;
    let fork = scenario.spawn_fork(source.clone(), "branch");
    scenario
        .wait_for(|request| {
            matches!(
                request,
                LoggedRequest::Prompt { session_id, text }
                    if session_id == "branch-1" && text == "branch"
            )
        })
        .await;
    fork.abort();
    assert!(fork.await.unwrap_err().is_cancelled());
    MockAcpScenario::release(&scenario.prompt_release);
    scenario
        .wait_for(|request| {
            matches!(request, LoggedRequest::Close { session_id } if session_id == "branch-1")
        })
        .await;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let state = scenario.manager.lookup(&source).unwrap();
            if state.lock().await.forking.is_none() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("fork reservation was not cleared");
    assert_eq!(
        scenario.manager.capacity.available_permits(),
        MAX_LIVE_SUBAGENTS - 2
    );
    assert_eq!(
        scenario
            .manager
            .list(&TurnCancellation::default())
            .await
            .unwrap()
            .iter()
            .map(listing_id)
            .collect::<Vec<_>>(),
        [source.id.as_str()]
    );

    scenario
        .manager
        .close(&source.id, &TurnCancellation::default())
        .await
        .unwrap();
    wait_for_available_permits(&scenario.manager, MAX_LIVE_SUBAGENTS).await;
}

#[tokio::test]
async fn successful_fork_handoff_cleans_up_if_receipt_is_not_acknowledged() {
    let scenario = MockAcpScenario::new(ScenarioOptions::default());
    let branch = scenario.create("branch").await;
    let (reply, response) = oneshot::channel();
    let manager = scenario.manager.clone();
    let cleanup_branch = branch.clone();
    let handoff = tokio::spawn(async move {
        manager.handoff_fork_success(reply, cleanup_branch).await;
    });

    let success = response.await.unwrap().unwrap();
    assert_eq!(success.value.id, branch.id);
    drop(success);
    handoff.await.unwrap();

    assert!(
        scenario
            .manager
            .list(&TurnCancellation::default())
            .await
            .unwrap()
            .is_empty()
    );
    wait_for_available_permits(&scenario.manager, MAX_LIVE_SUBAGENTS).await;
}

#[tokio::test]
async fn close_streaming_child_retires_in_flight_prompt() {
    let scenario = MockAcpScenario::new(ScenarioOptions {
        gate_prompt: Some("late reply"),
        gate_close: true,
        ..Default::default()
    });
    let source = scenario.create("source").await;
    let manager = scenario.manager.clone();
    let prior = source.clone();
    let prompt = tokio::spawn(async move {
        manager
            .prompt(
                prior,
                "late reply".into(),
                TurnCancellation::default(),
                None,
            )
            .await
    });
    scenario
        .wait_for(
            |request| matches!(request, LoggedRequest::Prompt { text, .. } if text == "late reply"),
        )
        .await;
    let manager = scenario.manager.clone();
    let id = source.id.clone();
    let close = tokio::spawn(async move { manager.close(&id, &TurnCancellation::default()).await });
    // The manager has emitted Removed before sending close.
    scenario
        .wait_for(|request| matches!(request, LoggedRequest::Close { .. }))
        .await;

    // Keep the child route live while its final streamed update arrives after removal.
    MockAcpScenario::release(&scenario.prompt_release);
    // Retirement is checked after the child consumes its successful response.
    assert!(matches!(
        prompt.await.unwrap(),
        Err(ChildError::Failed(message)) if message == "subagent session is retired"
    ));
    MockAcpScenario::release(&scenario.close_release);
    close.await.unwrap().unwrap();
}

#[tokio::test]
async fn prompt_error_after_close_emits_no_ghost_idle_row() {
    let scenario = MockAcpScenario::new(ScenarioOptions {
        gate_prompt: Some("MOCK_REFUSAL"),
        ..Default::default()
    });
    let source = scenario.create("source").await;
    let prompt_manager = scenario.manager.clone();
    let prompt_source = source.clone();
    let prompt = tokio::spawn(async move {
        prompt_manager
            .prompt(
                prompt_source,
                "MOCK_REFUSAL".into(),
                TurnCancellation::default(),
                None,
            )
            .await
    });
    scenario
        .wait_for(|request| {
            matches!(request, LoggedRequest::Prompt { text, .. } if text == "MOCK_REFUSAL")
        })
        .await;
    scenario
        .manager
        .close(&source.id, &TurnCancellation::default())
        .await
        .unwrap();
    MockAcpScenario::release(&scenario.prompt_release);
    assert!(prompt.await.unwrap().is_err());
    assert!(
        scenario
            .manager
            .list(&TurnCancellation::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn terminal_child_errors_do_not_depend_on_channel_close_timing() {
    let (child, _) = ChildSession::closure_probe_for_test();
    assert!(child_error_is_terminal(
        &ChildError::TerminalCancelled,
        &child
    ));
    assert!(child_error_is_terminal(
        &ChildError::TerminalFailed("transport ended".into()),
        &child
    ));
}

#[tokio::test]
async fn reusable_prompt_failure_remains_failed_idle_and_can_be_retried() {
    let root = tempfile::tempdir().unwrap();
    let fixture = format!("{}/fixtures/mock-acp.py", crate::REPO_ROOT);
    let harnesses = crate::acp_child::AcpHarnesses::new(std::collections::BTreeMap::from([(
        "generic".into(),
        crate::acp_child::AcpHarnessProfile {
            command: "python3".into(),
            args: vec![fixture, "--no-fork".into(), "--prompt-delay=0".into()],
            permissions: Default::default(),
        },
    )]))
    .unwrap();
    let manager = Subagents::new(ChildConfig {
        additional_directories: Vec::new(),
        root: root.path().to_path_buf(),
        model: "unused".into(),
        provider: Default::default(),
        reasoning_effort: None,
        openrouter_api_key: None,
        configured_mcp_config: None,
        configured_mcp_config_inherited: false,
        legacy_mcp_config: false,
        mcp_config: None,
        credential_storage: Default::default(),
        telemetry: Default::default(),
        harnesses,
        default_harness: "acp.generic".into(),
        parent_id: None,
        parent_name: None,
        tree_slots: None,
        inspection_only: false,
        prompt_cache_key: None,
        ahp_parent_event: None,
    });
    let handle = manager
        .create(
            "base".into(),
            CreateOptions::default(),
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();

    let error = manager
        .prompt(
            handle.clone(),
            "MOCK_REFUSAL".into(),
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("nested agent refused the prompt"), "{error}");
    assert!(error.contains(&format!("{:?}", handle.id)), "{error}");
    let state = manager
        .lookup(&handle)
        .expect("live child remains reusable");
    let state = state.lock().await;
    assert_eq!(state.status, SubagentStatus::Idle);
    assert_eq!(state.outcome, Some(GenerationOutcome::Failed));
    assert!(state.generation_finished_at_unix_ms.is_some());
    drop(state);

    let original_name = handle.name.clone();
    let retried = manager
        .prompt(handle, "retry".into(), TurnCancellation::default(), None)
        .await
        .expect("failed reusable generation does not stale the last handle");
    assert_eq!(retried.generation, 3);
    assert_eq!(retried.name, original_name);
}

#[tokio::test]
async fn listing_omits_terminally_retired_subagents() {
    let directory = tempfile::tempdir().unwrap();
    let (manager, _, prior) = manager_with_disconnected_session(directory.path());

    assert!(
        manager
            .prompt(
                prior.clone(),
                "continue".into(),
                TurnCancellation::default(),
                None,
            )
            .await
            .is_err()
    );
    assert!(manager.lookup(&prior).is_err());
    assert!(
        manager
            .list(&TurnCancellation::default())
            .await
            .unwrap()
            .is_empty()
    );
}
#[tokio::test]
async fn listing_includes_named_starting_and_idle_subagents() {
    let root = tempfile::tempdir().unwrap();
    let fixture = format!("{}/fixtures/mock-acp.py", crate::REPO_ROOT);
    let second_prompt_release = root.path().join("second-prompt-release");
    let harnesses = crate::acp_child::AcpHarnesses::new(std::collections::BTreeMap::from([(
        "generic".into(),
        crate::acp_child::AcpHarnessProfile {
            command: "python3".into(),
            args: vec![
                fixture,
                "--no-fork".into(),
                "--prompt-delay=0".into(),
                fixture_path_arg("--prompt-release", &second_prompt_release),
                "--prompt-release-text=second prompt".into(),
            ],
            permissions: Default::default(),
        },
    )]))
    .unwrap();
    let manager = Subagents::new(ChildConfig {
        additional_directories: Vec::new(),
        root: root.path().to_path_buf(),
        model: "unused".into(),
        provider: Default::default(),
        reasoning_effort: None,
        openrouter_api_key: None,
        configured_mcp_config: None,
        configured_mcp_config_inherited: false,
        legacy_mcp_config: false,
        mcp_config: None,
        credential_storage: Default::default(),
        telemetry: Default::default(),
        harnesses,
        default_harness: "acp.generic".into(),
        parent_id: None,
        parent_name: None,
        tree_slots: None,
        inspection_only: false,
        prompt_cache_key: None,
        ahp_parent_event: None,
    });
    let create_manager = manager.clone();
    let create = tokio::spawn(async move {
        create_manager
            .create(
                "first prompt".into(),
                CreateOptions::default(),
                0,
                TurnCancellation::default(),
                None,
            )
            .await
    });

    let listing = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Some(listing) = manager
                .list(&TurnCancellation::default())
                .await
                .unwrap()
                .into_iter()
                .next()
            {
                break listing;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("starting subagent was not registered");
    let allocated_name = listing.name.clone();
    assert_eq!(listing.status, SubagentStatus::Starting);
    assert_eq!(listing.generation, 1);
    assert_eq!(listing.task, "first prompt");

    let completed = create.await.unwrap().unwrap();
    assert_eq!(completed.name.as_deref(), Some(allocated_name.as_str()));
    let listings = manager.list(&TurnCancellation::default()).await.unwrap();
    assert_eq!(listings[0].id, completed.id);
    assert_eq!(listings[0].name, allocated_name);
    assert_eq!(listings[0].status, SubagentStatus::Idle);
    assert_eq!(listings[0].generation, 1);
    assert_eq!(listings[0].task, "first prompt");
    assert_eq!(
        serde_json::to_value(&listings[0]).unwrap(),
        json!({
            "id": completed.id,
            "name": allocated_name.clone(),
            "status": "idle",
            "generation": 1,
            "task": "first prompt"
        })
    );

    let mut informational_name = completed.clone();
    informational_name.name = Some("Imposter".into());
    let prompt_manager = manager.clone();
    let continued = tokio::spawn(async move {
        prompt_manager
            .prompt(
                informational_name,
                "second prompt".into(),
                TurnCancellation::default(),
                None,
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            let listing = manager.list(&TurnCancellation::default()).await.unwrap();
            if listing[0].status == SubagentStatus::Working {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("working continuation was not listable");
    std::fs::write(&second_prompt_release, b"release").unwrap();
    let continued = continued.await.unwrap().unwrap();
    assert_eq!(continued.name.as_deref(), Some(allocated_name.as_str()));
    let listing = manager.list(&TurnCancellation::default()).await.unwrap();
    assert_eq!(listing[0].generation, 2);
    assert_eq!(listing[0].task, "second prompt");
}

#[tokio::test]
async fn fork_uses_its_fresh_preferred_name() {
    let root = tempfile::tempdir().unwrap();
    let manager = manager_with_generic_harness(root.path(), Vec::new());
    let source = manager
        .create(
            "source".into(),
            CreateOptions {
                name: Some("Implementer".into()),
                ..Default::default()
            },
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    let source_name = source.name.clone();

    let fork = manager
        .fork(
            source,
            "branch".into(),
            Some("Reviewer".into()),
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();

    assert_eq!(source_name.as_deref(), Some("Implementer"));
    assert_eq!(fork.name.as_deref(), Some("Reviewer"));
}

#[tokio::test]
async fn generic_harness_without_native_fork_returns_unsupported() {
    let root = tempfile::tempdir().unwrap();
    let fixture = format!("{}/fixtures/mock-acp.py", crate::REPO_ROOT);
    let harnesses = crate::acp_child::AcpHarnesses::new(std::collections::BTreeMap::from([(
        "generic".into(),
        crate::acp_child::AcpHarnessProfile {
            command: "python3".into(),
            args: vec![fixture, "--no-fork".into(), "--prompt-delay=0".into()],
            permissions: Default::default(),
        },
    )]))
    .unwrap();
    let manager = Subagents::new(ChildConfig {
        additional_directories: Vec::new(),
        root: root.path().to_path_buf(),
        model: "unused".into(),
        provider: Default::default(),
        reasoning_effort: None,
        openrouter_api_key: None,
        configured_mcp_config: None,
        configured_mcp_config_inherited: false,
        legacy_mcp_config: false,
        mcp_config: None,
        credential_storage: Default::default(),
        telemetry: Default::default(),
        harnesses,
        default_harness: "acp.generic".into(),
        parent_id: None,
        parent_name: None,
        tree_slots: None,
        inspection_only: false,
        prompt_cache_key: None,
        ahp_parent_event: None,
    });
    let prior = manager
        .create(
            "base".into(),
            CreateOptions::default(),
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();

    let error = manager
        .fork(
            prior,
            "branch".into(),
            None,
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap_err();

    assert_eq!(
        error.to_string(),
        "ACP harness \"acp.generic\" does not advertise session/fork; transcript fallback is only available for Kit"
    );
}

#[tokio::test]
async fn non_text_prompts_survive_create_continue_and_fork() {
    let root = tempfile::tempdir().unwrap();
    let manager = manager_with_generic_harness(
        root.path(),
        vec!["--prompt-content".into(), "--echo-prompt-content".into()],
    );
    let blocks = json!([
        {"type": "resource_link", "uri": "file:///context.txt", "name": "context", "_meta": {"contextId": "sample"}},
        {"type": "text", "text": "Inspect the attached context"},
        {"type": "resource", "resource": {"uri": "file:///context.txt", "text": "embedded context", "mimeType": "text/plain"}},
        {"type": "resource", "resource": {"uri": "file:///binary", "blob": "YQ=="}},
        {"type": "image", "data": "aGVsbG8=", "mimeType": "image/png"}
    ]);
    let make_prompt = || serde_json::from_value::<ChildPrompt>(blocks.clone()).unwrap();
    let created = manager
        .create(
            make_prompt(),
            CreateOptions::default(),
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(created.output.as_str().unwrap()).unwrap(),
        blocks
    );
    let continued = manager
        .prompt(created, make_prompt(), TurnCancellation::default(), None)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(continued.output.as_str().unwrap()).unwrap(),
        blocks
    );
    let contract = Arc::new(OutputContract::new(json!(true)).unwrap());
    let forked = manager
        .fork(
            continued.clone(),
            make_prompt(),
            None,
            0,
            TurnCancellation::default(),
            Some(Arc::clone(&contract)),
        )
        .await
        .unwrap();
    let mut expected = blocks.as_array().unwrap().clone();
    expected.push(json!({"type": "text", "text": contract.prompt(String::new())}));
    assert_eq!(forked.output, json!(expected));
    manager
        .close(&forked.id, &TurnCancellation::default())
        .await
        .unwrap();
    manager
        .close(&continued.id, &TurnCancellation::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn unsupported_prompt_content_preserves_continuation_handle() {
    let root = tempfile::tempdir().unwrap();
    let manager = manager_with_generic_harness(root.path(), Vec::new());
    let created = manager
        .create(
            "initial".into(),
            CreateOptions::default(),
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    let image =
        serde_json::from_value(json!([{"type": "image", "data": "YQ==", "mimeType": "image/png"}]))
            .unwrap();
    let error = manager
        .prompt(created.clone(), image, TurnCancellation::default(), None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("promptCapabilities.image"));
    let continued = manager
        .prompt(
            created,
            "still usable".into(),
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(continued.output, json!("still usable"));
    manager
        .close(&continued.id, &TurnCancellation::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn dropped_close_keeps_branch_capacity_until_failed_close_is_cleaned_up() {
    let scenario = MockAcpScenario::new(ScenarioOptions {
        gate_close: true,
        fail_close_session: Some("branch-1"),
        ..Default::default()
    });
    let source = scenario.create("source").await;
    let branch = scenario
        .spawn_fork(source.clone(), "branch")
        .await
        .unwrap()
        .unwrap();
    let manager = scenario.manager.clone();
    let close = tokio::spawn(async move {
        manager
            .close(&branch.id, &TurnCancellation::default())
            .await
    });
    scenario
        .wait_for(|request| {
            matches!(request, LoggedRequest::Close { session_id } if session_id == "branch-1")
        })
        .await;
    close.abort();
    assert!(close.await.unwrap_err().is_cancelled());
    assert_eq!(
        scenario.manager.capacity.available_permits(),
        MAX_LIVE_SUBAGENTS - 2
    );
    MockAcpScenario::release(&scenario.close_release);
    scenario
        .manager
        .close(&source.id, &TurnCancellation::default())
        .await
        .unwrap();
    wait_for_available_permits(&scenario.manager, MAX_LIVE_SUBAGENTS).await;
}

#[tokio::test]
async fn close_preserves_history_and_releases_branch_capacity() {
    let scenario = MockAcpScenario::new(ScenarioOptions {
        fail_delete: true,
        ..Default::default()
    });
    let source = scenario.create("source").await;
    let branch = scenario
        .spawn_fork(source.clone(), "branch")
        .await
        .unwrap()
        .unwrap();
    scenario
        .manager
        .close(&branch.id, &TurnCancellation::default())
        .await
        .unwrap();
    wait_for_available_permits(&scenario.manager, MAX_LIVE_SUBAGENTS - 1).await;
    let replacement = scenario
        .spawn_fork(source, "replacement")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(replacement.id, branch.id);
    assert!(scenario.manager.lookup(&branch).is_err());
    assert!(
        !std::fs::read_to_string(&scenario.requests)
            .unwrap()
            .contains("session/delete")
    );
}

#[tokio::test]
async fn additional_directories_reject_unsupported_harness_before_session_creation() {
    let root = tempfile::tempdir().unwrap();
    let requests = root.path().join("requests.jsonl");
    let manager = manager_with_generic_harness(
        root.path(),
        vec![
            fixture_path_arg("--request-log", &requests),
            "--no-additional-directories".into(),
        ],
    );
    let workspace = manager.fresh_for_workspace(vec![root.path().to_path_buf()], None);
    let error = workspace
        .create(
            "unused".into(),
            CreateOptions::default(),
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("does not advertise additional project directory support"),
        "{error}"
    );
    assert!(
        !logged_requests(&requests)
            .iter()
            .any(|request| matches!(request, LoggedRequest::New { .. }))
    );
    // A single-root parent still works with this same unsupported harness.
    let child = manager
        .create(
            "standard".into(),
            CreateOptions::default(),
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    manager
        .close(&child.id, &TurnCancellation::default())
        .await
        .unwrap();
}

#[path = "recovery_tests.rs"]
mod recovery_tests;

#[tokio::test]
async fn shutdown_closes_live_children_without_deleting_history() {
    let scenario = MockAcpScenario::new(ScenarioOptions {
        fail_delete: true,
        ..Default::default()
    });
    let child = scenario.create("shutdown child").await;
    scenario.manager.shutdown().await.unwrap();
    assert!(scenario.manager.lookup(&child).is_err());
    assert!(
        logged_requests(&scenario.requests)
            .iter()
            .any(|request| { matches!(request, LoggedRequest::Close { .. }) })
    );
    assert!(
        !std::fs::read_to_string(&scenario.requests)
            .unwrap()
            .contains("session/delete")
    );
    wait_for_available_permits(&scenario.manager, MAX_LIVE_SUBAGENTS).await;
}

#[tokio::test]
async fn shutdown_closes_children_concurrently_and_keeps_cleanup_owned() {
    for cancel in [false, true] {
        let scenario = MockAcpScenario::new(ScenarioOptions {
            gate_close: true,
            ..Default::default()
        });
        let first = scenario.create("first").await;
        let second = scenario.create("second").await;
        let manager = scenario.manager.clone();
        let shutdown = tokio::spawn(async move { manager.shutdown().await });
        // Neither close can finish until both requests have reached the backend.
        // The timeout is only a deadlock watchdog, not an elapsed-time assertion.
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                let closes = logged_requests(&scenario.requests)
                    .iter()
                    .filter(|request| matches!(request, LoggedRequest::Close { .. }))
                    .count();
                if closes == 2 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("both children must receive close before either responds");
        assert!(scenario.manager.lookup(&first).is_err());
        assert!(scenario.manager.lookup(&second).is_err());
        assert_eq!(
            scenario.manager.capacity.available_permits(),
            MAX_LIVE_SUBAGENTS - 2
        );
        if cancel {
            shutdown.abort();
            assert!(shutdown.await.unwrap_err().is_cancelled());
            MockAcpScenario::release(&scenario.close_release);
        } else {
            MockAcpScenario::release(&scenario.close_release);
            shutdown.await.unwrap().unwrap();
        }
        wait_for_available_permits(&scenario.manager, MAX_LIVE_SUBAGENTS).await;
    }
}

#[tokio::test]
async fn shutdown_rejects_unsettled_startup_and_prevents_late_installation() {
    let scenario = MockAcpScenario::new(ScenarioOptions {
        gate_new: true,
        ..Default::default()
    });
    let manager = scenario.manager.clone();
    let creation = tokio::spawn(async move {
        manager
            .create(
                "starting".into(),
                CreateOptions::default(),
                0,
                TurnCancellation::default(),
                None,
            )
            .await
    });
    scenario
        .wait_for(|request| matches!(request, LoggedRequest::New { .. }))
        .await;
    assert!(scenario.manager.shutdown().await.is_err());
    MockAcpScenario::release(&scenario.new_release);
    assert!(creation.await.unwrap().is_err());
    assert!(
        scenario
            .manager
            .list(&TurnCancellation::default())
            .await
            .unwrap()
            .is_empty()
    );
    wait_for_available_permits(&scenario.manager, MAX_LIVE_SUBAGENTS).await;
}

#[tokio::test]
async fn shutdown_propagates_child_close_failure() {
    let scenario = MockAcpScenario::new(ScenarioOptions {
        fail_close_session: Some("branch-1"),
        ..Default::default()
    });
    let source = scenario.create("source").await;
    let branch = scenario
        .spawn_fork(source, "branch")
        .await
        .unwrap()
        .unwrap();
    assert!(scenario.manager.shutdown().await.is_err());
    assert!(scenario.manager.lookup(&branch).is_err());
    assert!(logged_requests(&scenario.requests).iter().any(|request| {
        matches!(request, LoggedRequest::Close { session_id } if session_id == "branch-1")
    }));
}

#[tokio::test]
async fn shutdown_without_optional_close_releases_the_sole_owner() {
    check_sole_owner_exit(true).await;
}

#[tokio::test]
async fn close_without_optional_close_releases_the_sole_owner() {
    check_sole_owner_exit(false).await;
}

async fn check_sole_owner_exit(shutdown: bool) {
    let root = tempfile::tempdir().unwrap();
    let mut config = manager_with_generic_harness(root.path(), Vec::new()).child_config();
    // A real ACP subprocess that advertises no optional session capabilities.
    let script = r#"
import json, sys
for line in sys.stdin:
    request = json.loads(line)
    method = request['method']
    if 'id' not in request:
        continue
    if method == 'initialize':
        result = {'protocolVersion': 1, 'agentCapabilities': {}}
    elif method == 'session/new':
        result = {'sessionId': 'sole-owner'}
    elif method == 'session/prompt':
        result = {'stopReason': 'end_turn'}
    else:
        raise RuntimeError('unexpected method: ' + method)
    print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'result': result}), flush=True)
"#;
    config.harnesses = crate::acp_child::AcpHarnesses::new(std::collections::BTreeMap::from([(
        "generic".into(),
        crate::acp_child::AcpHarnessProfile {
            command: "python3".into(),
            args: vec!["-u".into(), "-c".into(), script.into()],
            permissions: Default::default(),
        },
    )]))
    .unwrap();
    let manager = Subagents::new(config);
    let handle = manager
        .create(
            "finish".into(),
            CreateOptions::default(),
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    let state = manager.lookup(&handle).unwrap();
    let mut closed = state.lock().await.child.as_ref().unwrap().closed_signal();
    if shutdown {
        manager.shutdown().await.unwrap();
    } else {
        manager
            .close(&handle.id, &TurnCancellation::default())
            .await
            .unwrap();
        assert!(*closed.borrow());
        assert_eq!(manager.capacity.available_permits(), MAX_LIVE_SUBAGENTS);
    }
    assert!(state.lock().await.child.is_none());
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !*closed.borrow() {
            closed.changed().await.unwrap();
        }
    })
    .await
    .expect("sole-owner subprocess did not exit");
    wait_for_available_permits(&manager, MAX_LIVE_SUBAGENTS).await;
}

#[tokio::test]
async fn shutdown_preserves_completed_generation_results() {
    for failed in [false, true] {
        let scenario = MockAcpScenario::new(ScenarioOptions::default());
        let handle = scenario.create("completed").await;
        if failed {
            assert!(
                scenario
                    .manager
                    .prompt(
                        handle.clone(),
                        "MOCK_REFUSAL".into(),
                        TurnCancellation::default(),
                        None
                    )
                    .await
                    .is_err()
            );
        }
        let state = scenario.manager.lookup(&handle).unwrap();
        let before = {
            let locked = state.lock().await;
            (locked.outcome, locked.generation_finished_at_unix_ms)
        };
        scenario.manager.shutdown().await.unwrap();
        let locked = state.lock().await;
        assert_eq!(locked.status, SubagentStatus::Removed);
        assert_eq!(
            (locked.outcome, locked.generation_finished_at_unix_ms,),
            before
        );
    }
}

#[tokio::test]
async fn cancelled_shutdown_keeps_cleanup_owned_and_settles_running_generation() {
    let scenario = MockAcpScenario::new(ScenarioOptions {
        gate_close: true,
        gate_prompt: Some("running"),
        ..Default::default()
    });
    let handle = scenario.create("completed").await;
    let state = scenario.manager.lookup(&handle).unwrap();
    let manager = scenario.manager.clone();
    let prompt = tokio::spawn(async move {
        manager
            .prompt(handle, "running".into(), TurnCancellation::default(), None)
            .await
    });
    scenario
        .wait_for(
            |request| matches!(request, LoggedRequest::Prompt { text, .. } if text == "running"),
        )
        .await;
    let manager = scenario.manager.clone();
    let shutdown = tokio::spawn(async move { manager.shutdown().await });
    scenario
        .wait_for(|request| matches!(request, LoggedRequest::Close { .. }))
        .await;
    shutdown.abort();
    assert!(shutdown.await.unwrap_err().is_cancelled());
    {
        let locked = state.lock().await;
        assert_eq!(locked.status, SubagentStatus::Removed);
        assert_eq!(locked.outcome, Some(GenerationOutcome::Failed));
        assert!(locked.generation_finished_at_unix_ms.is_some());
        assert!(locked.child.is_none());
    }
    assert_eq!(
        scenario.manager.capacity.available_permits(),
        MAX_LIVE_SUBAGENTS - 1
    );
    MockAcpScenario::release(&scenario.prompt_release);
    MockAcpScenario::release(&scenario.close_release);
    assert!(prompt.await.unwrap().is_err());
    wait_for_available_permits(&scenario.manager, MAX_LIVE_SUBAGENTS).await;
}

#[tokio::test]
async fn status_counts_startup_and_retained_reservations_without_waiting_on_child_locks() {
    let root = tempfile::tempdir().unwrap();
    let manager = manager_with_generic_harness(root.path(), Vec::new());
    assert_eq!(manager.active_count().unwrap(), 0);
    let reservation = manager.acquire_permit().unwrap();
    assert_eq!(manager.active_count().unwrap(), 1);
    drop(reservation);
    manager.insert_starting_for_test().await;
    assert_eq!(manager.active_count().unwrap(), 1);
    let id = manager.list(&TurnCancellation::default()).await.unwrap()[0]
        .id
        .clone();
    let state = manager.lookup_id(&id).unwrap();
    let guard = state.lock().await;
    assert!(manager.active_count().is_err());
    drop(guard);
    assert_eq!(manager.active_count().unwrap(), 1);
    // Retirement commits before registry removal and before process cleanup.
    state.lock().await.status = SubagentStatus::Removed;
    assert_eq!(manager.active_count().unwrap(), 1);
    state.lock().await.status = SubagentStatus::Idle;
    assert_eq!(manager.active_count().unwrap(), 0);
}

#[tokio::test]
async fn status_matches_external_reconnect_capacity_and_preserves_retired_work() {
    let root = tempfile::tempdir().unwrap();
    let storage = tempfile::tempdir().unwrap();
    let open = |resume| {
        session::open_in(
            root.path(),
            storage.path(),
            "status-parent",
            resume,
            false,
            if resume {
                Vec::new()
            } else {
                vec![agentkit_core::Item::text(
                    agentkit_core::ItemKind::System,
                    "parent",
                )]
            },
        )
        .unwrap()
    };
    let opened = open(false);
    let manager = manager_with_generic_harness(root.path(), vec!["--v2".into()])
        .with_observer(opened.observer, opened.children)
        .unwrap();
    let prior = manager
        .create(
            "first".into(),
            CreateOptions::default(),
            0,
            TurnCancellation::default(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(manager.active_count().unwrap(), 0);
    drop(manager);
    let opened = open(true);
    let mut record = opened.children[0].clone();
    record.acp_session_id = "replay-stall".into();
    opened.observer.persist_child(&record).unwrap();
    drop(opened);
    let opened = open(true);
    let manager = manager_with_generic_harness(root.path(), vec!["--v2".into()])
        .with_observer(opened.observer, opened.children)
        .unwrap();
    let controller = agentkit_core::CancellationController::new();
    let cancellation = controller.handle().checkpoint();
    let task_manager = manager.clone();
    let prompt = tokio::spawn(async move {
        task_manager
            .prompt(prior, "waiting".into(), cancellation, None)
            .await
    });
    let marker = root.path().join("replay-stalled");
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !marker.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("fixture must enter reconnect replay");
    assert_eq!(manager.active_count().unwrap(), 1);
    let unrelated = manager.acquire_permit().unwrap();
    assert_eq!(manager.active_count().unwrap(), 2);
    drop(unrelated);
    // Retirement removes the visible entry but must not hide its startup owner.
    assert!(manager.shutdown().await.is_err());
    assert_eq!(manager.active_count().unwrap(), 1);
    controller.interrupt();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(5), prompt)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    wait_for_available_permits(&manager, MAX_LIVE_SUBAGENTS).await;
    assert_eq!(manager.active_count().unwrap(), 0);
}

/// Real ACP subprocess transport. The synthetic notices deliberately do not
/// stand in for tests of provider retries or their accounting.
#[tokio::test]
async fn retry_notices_arrive_live_from_v1_and_v2_children_without_extra_outcomes() {
    use std::time::Duration;
    for version in [1, 2] {
        for terminal in ["succeeded", "stopped"] {
            let root = tempfile::tempdir().unwrap();
            let release = root.path().join("release");
            let mut config = manager_with_generic_harness(root.path(), Vec::new()).child_config();
            config.harnesses =
                crate::acp_child::AcpHarnesses::new(std::collections::BTreeMap::from([(
                    "generic".into(),
                    crate::acp_child::AcpHarnessProfile {
                        command: "python3".into(),
                        args: vec![
                            format!("{}/fixtures/mock-acp-retry.py", crate::REPO_ROOT),
                            version.to_string(),
                            release.display().to_string(),
                            terminal.into(),
                        ],
                        permissions: Default::default(),
                    },
                )]))
                .unwrap();
            let (manager, events) = observe_events(Subagents::new(config));
            let mut updates = manager.subscribe_updates("parent".into(), false);
            let create = manager.create(
                "retry transport".into(),
                CreateOptions::default(),
                0,
                TurnCancellation::default(),
                None,
            );
            tokio::pin!(create);
            let mut notices = Vec::new();
            // Releasing only after the stream receives progress proves that
            // delivery does not wait for the child's terminal response.
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    tokio::select! {
                        result = &mut create => panic!("child settled before release: {result:?}"),
                        value = updates.recv() => {
                            let (_, value) = value.unwrap();
                            if value["sessionUpdate"] == "notice" {
                                let scheduled = value["_meta"]["kit/providerRetry"]["status"] == "scheduled";
                                notices.push(value);
                                if scheduled { break; }
                            }
                        }
                    }
                }
            }).await.unwrap();
            assert_eq!(notices.len(), 2);
            std::fs::write(&release, b"go").unwrap();
            let handle = tokio::time::timeout(Duration::from_secs(10), &mut create)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(handle.output, Value::String("CHILD_DONE".into()));
            while let Ok((_, value)) = updates.try_recv() {
                if value["sessionUpdate"] == "notice" {
                    notices.push(value);
                }
            }
            assert_eq!(notices.len(), 3);
            assert_eq!(notices[0]["title"], "Ordinary notice");
            assert_eq!(notices[2]["_meta"]["kit/providerRetry"]["status"], terminal);
            // Child activity uses the process runtime-event transport, not the
            // manager's lifecycle sink. Assert the live ACP payload here;
            // acp_child's focused parsing test covers its activity projection.
            let scheduled = &notices[1]["_meta"]["kit/providerRetry"];
            assert_eq!(scheduled["status"], "scheduled");
            assert_eq!(scheduled["attempts"], 2);
            assert_eq!(scheduled["next_delay_ms"], 25);
            let cleared = &notices[2]["_meta"]["kit/providerRetry"];
            assert_eq!(cleared["attempts"], 2);
            assert_eq!(cleared["next_delay_ms"], 0);
            assert_eq!(cleared["completed_backoff_ms"], 25);
            let settled = emitted(&events)
                .into_iter()
                .filter(|event| {
                    matches!(event,
                        events::RuntimeEvent::SubagentStateChanged {
                            id, status: SubagentStatus::Idle, outcome: Some(_), ..
                        } if id == &handle.id
                    )
                })
                .count();
            assert_eq!(
                settled, 1,
                "retry clearing is not a second generation outcome"
            );
            let state = manager.lookup(&handle).unwrap();
            let state = state.lock().await;
            assert_eq!(state.generation, 1);
            assert_eq!(state.status, SubagentStatus::Idle);
            assert_eq!(state.outcome, Some(GenerationOutcome::Success));
            drop(state);
            manager.shutdown().await.unwrap();
        }
    }
}
