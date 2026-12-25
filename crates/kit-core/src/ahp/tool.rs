use std::sync::{Arc, Mutex};

use agenthooksprotocol::client::Permission;
use agenthooksprotocol::contracts::Contract;
use agenthooksprotocol::generated::{DeliveryDiagnosticCode, Presence};
use agenthooksprotocol::inputs::{MessageInput, ToolAfterInput, ToolBeforeInput};
use agenthooksprotocol::{
    Attachment, CanonicalMessageRole, EventType, ExecutionEventError, ExecutionEventExecution,
    ExecutionEventExecutionExecuted, ExecutionEventExecutionSkippedCancelled,
    ExecutionEventExecutionSkippedOther, ExecutionEventExecutionSkippedPolicy,
    ExecutionEventExecutionSkippedSuppliedResult, ToolAfterInputOrigin, ToolAfterInputOutcome,
    ToolBeforeInputOrigin, state,
};
use agentkit_core::{ToolOutput, ToolResultPart};
use agentkit_tools_core::{
    PermissionCode, PermissionDecision, PermissionDenial, PermissionRequest, Tool, ToolContext,
    ToolError, ToolExecutionOutcome, ToolInterruption, ToolRegistry, ToolRequest, ToolResult,
    ToolSpec,
};
use async_trait::async_trait;
use serde_json::Value;

use super::Hooks;
use super::messages::Severity;

fn after_failure_reason(code: DeliveryDiagnosticCode) -> &'static str {
    match code {
        DeliveryDiagnosticCode::Preparation => "Kit couldn't prepare the tool result for the hook.",
        DeliveryDiagnosticCode::ProtocolRejection => {
            "The hook request or response didn't match the expected format."
        }
        DeliveryDiagnosticCode::RemoteRpc => {
            "The hook returned an error while processing the tool result."
        }
        DeliveryDiagnosticCode::Transport => "Kit couldn't communicate with the hook.",
        DeliveryDiagnosticCode::Cancelled => "The hook was cancelled.",
        DeliveryDiagnosticCode::DeadlineExceeded => "The hook timed out.",
        DeliveryDiagnosticCode::Capacity => "The hook couldn't accept more work.",
    }
}

/// Wraps every tool so `tool.before` and `tool.after` surround its invocation.
pub(crate) fn hooked_tools(registry: ToolRegistry, hooks: &Arc<Hooks>) -> ToolRegistry {
    registry
        .tools()
        .into_iter()
        .fold(ToolRegistry::new(), |mut hooked, tool| {
            hooked.register(HookedTool {
                tool,
                hooks: Arc::clone(hooks),
                validator: Mutex::default(),
            });
            hooked
        })
}

struct HookedTool {
    tool: Arc<dyn Tool>,
    hooks: Arc<Hooks>,
    validator: Mutex<Option<(Value, Arc<jsonschema::Validator>)>>,
}

enum Before {
    Run(ToolRequest),
    Supplied(ToolRequest, ToolExecutionOutcome),
    Return(ToolExecutionOutcome),
}

impl HookedTool {
    async fn before(
        &self,
        mut request: ToolRequest,
        context: &ToolContext<'_>,
        producer: Option<&super::injection::Producer>,
    ) -> Before {
        let validator = match self.validator() {
            Ok(validator) => validator,
            Err(error) => {
                return Before::Return(ToolExecutionOutcome::FailedBeforeInvocation(
                    ToolError::Internal(format!("tool {}: {error}", request.tool_name)),
                ));
            }
        };
        if let Err(error) = validator.validate(&request.input) {
            return Before::Return(ToolExecutionOutcome::FailedBeforeInvocation(
                ToolError::InvalidInput(format!(
                    "tool {}: invalid input at JSON instance path '{}': {error}",
                    request.tool_name,
                    error.instance_path(),
                )),
            ));
        }
        let mut input = ToolBeforeInput::new(
            request.call_id.to_string(),
            request.tool_name.to_string(),
            request.input.clone(),
            request.tool_name.to_string(),
            ToolBeforeInputOrigin::Native,
        );
        input.session = Some(self.hooks.session(request.session_id.as_str()));
        let event = super::event_id();
        input.id = Some(event.clone());
        input.turn = Some(agenthooksprotocol::ToolBeforeInputTurn::new(
            request.turn_id.to_string(),
        ));
        let boundary = match self
            .hooks
            .sdk
            .tool_before(input)
            .arguments_contract(Contract::<Value>::validated(move |input| {
                validator.validate(input).map_err(|error| error.to_string())
            }))
            .initial_snapshot(state::initial(Permission::Allow))
        {
            Ok(boundary) => boundary,
            Err(error) => return Before::Return(denied(error.to_string())),
        };
        let result = super::dispatch(boundary, context.cancellation.as_ref()).await;
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(agentkit_loop::LoopError::Cancelled) => {
                return Before::Return(ToolExecutionOutcome::FailedBeforeInvocation(
                    ToolError::Cancelled,
                ));
            }
            Err(error) => {
                tracing::warn!(event = "tool.before", %error, "agent hook dispatch failed");
                return Before::Return(denied(error.to_string()));
            }
        };
        super::report(EventType::ToolBefore, &outcome.diagnostics);
        self.hooks
            .deliver_messages(request.session_id.as_str(), &outcome.outcome.messages);
        if outcome.outcome.is_denied() {
            return Before::Return(denied(super::denial(&outcome.outcome)));
        }
        if let Err(error) = super::enqueue_injections(producer, &outcome.outcome) {
            return Before::Return(denied(error));
        }
        if let Some(value) = outcome.outcome.supplied_result() {
            let output = match value {
                Value::String(text) => ToolOutput::text(text.clone()),
                value => ToolOutput::structured(value.clone()),
            };
            let result = ToolResultPart::success(request.call_id.clone(), output);
            return Before::Supplied(
                request,
                ToolExecutionOutcome::Completed(ToolResult::new(result)),
            );
        }
        let reauthorize = !outcome.outcome.can_execute();
        if reauthorize
            && !(outcome.outcome.approval_invalidated && outcome.outcome.requires_approval())
        {
            return Before::Return(denied("agent hook did not authorize the call".into()));
        }
        request.input = outcome.input;
        if reauthorize && let Some(outcome) = self.authorize(&request, context) {
            return Before::Return(outcome);
        }
        request
            .metadata
            .insert(super::TOOL_EVENT_METADATA.into(), Value::String(event));
        Before::Run(request)
    }

    fn validator(&self) -> Result<Arc<jsonschema::Validator>, String> {
        let dynamic = self.tool.dynamic_spec().flatten();
        let schema = &dynamic
            .as_deref()
            .unwrap_or_else(|| self.tool.spec())
            .input_schema;
        {
            let cached = self
                .validator
                .lock()
                .map_err(|_| "tool schema cache is poisoned".to_owned())?;
            if let Some((cached_schema, validator)) = cached.as_ref()
                && cached_schema == schema
            {
                return Ok(Arc::clone(validator));
            }
        }
        let compiled = Arc::new(
            jsonschema::validator_for(schema)
                .map_err(|error| format!("invalid tool schema: {error}"))?,
        );
        let schema = schema.clone();
        let (validator, replaced) = {
            let mut cached = self
                .validator
                .lock()
                .map_err(|_| "tool schema cache is poisoned".to_owned())?;
            if let Some((cached_schema, existing)) = cached.as_ref()
                && *cached_schema == schema
            {
                (Arc::clone(existing), None)
            } else {
                let replaced = cached.replace((schema, Arc::clone(&compiled)));
                (compiled, replaced)
            }
        };
        drop(replaced);
        Ok(validator)
    }

    /// Applies the host permission policy to input a hook edited; `None`
    /// authorizes the call.
    fn authorize(
        &self,
        request: &ToolRequest,
        context: &ToolContext<'_>,
    ) -> Option<ToolExecutionOutcome> {
        let requests = match self.tool.proposed_requests(request) {
            Ok(requests) => requests,
            Err(error) => return Some(ToolExecutionOutcome::FailedBeforeInvocation(error)),
        };
        for permission in requests {
            match context.permissions.evaluate(permission.as_ref()) {
                PermissionDecision::Allow => {}
                PermissionDecision::Deny(denial) => {
                    return Some(ToolExecutionOutcome::FailedBeforeInvocation(
                        ToolError::PermissionDenied(denial),
                    ));
                }
                PermissionDecision::RequireApproval(mut approval) => {
                    let approved = context
                        .approved_request
                        .as_ref()
                        .is_some_and(|approved| approved.id == approval.id);
                    if !approved {
                        approval.call_id = Some(request.call_id.clone());
                        return Some(ToolExecutionOutcome::Interrupted(
                            ToolInterruption::ApprovalRequired(approval),
                        ));
                    }
                }
            }
        }
        None
    }

    fn after_dispatch_failed(
        &self,
        request: &ToolRequest,
        outcome: ToolExecutionOutcome,
        context: &ToolContext<'_>,
        message: String,
    ) -> ToolExecutionOutcome {
        if context
            .cancellation
            .as_ref()
            .is_some_and(agentkit_core::TurnCancellation::is_cancelled)
        {
            return ToolExecutionOutcome::Failed(ToolError::Cancelled);
        }
        tracing::warn!(event = "tool.after", error = %message, "agent hook dispatch failed");
        // Interceptors fail closed, but never replace a native failure or cancellation.
        let withhold = self.hooks.sdk.intercepts(EventType::ToolAfter)
            && matches!(outcome, ToolExecutionOutcome::Completed(_));
        let message = self.report_after_failure(request, message, withhold);
        if withhold { blocked(message) } else { outcome }
    }

    fn report_after_failure(
        &self,
        request: &ToolRequest,
        message: String,
        withhold: bool,
    ) -> String {
        let (severity, message) = if withhold {
            (
                Severity::Error,
                format!("{message} Kit withheld the tool output."),
            )
        } else {
            (Severity::Warning, message)
        };
        self.hooks
            .report_failure(request.session_id.as_str(), severity, &message);
        message
    }

    async fn after(
        &self,
        request: &ToolRequest,
        mut outcome: ToolExecutionOutcome,
        supplied: bool,
        context: &ToolContext<'_>,
        producer: Option<&super::injection::Producer>,
    ) -> ToolExecutionOutcome {
        let execution = match &outcome {
            _ if supplied => ExecutionEventExecution::SkippedSuppliedResult(
                ExecutionEventExecutionSkippedSuppliedResult::new(),
            ),
            ToolExecutionOutcome::FailedBeforeInvocation(ToolError::Cancelled) => {
                ExecutionEventExecution::SkippedCancelled(
                    ExecutionEventExecutionSkippedCancelled::new(),
                )
            }
            ToolExecutionOutcome::FailedBeforeInvocation(ToolError::PermissionDenied(_)) => {
                ExecutionEventExecution::SkippedPolicy(ExecutionEventExecutionSkippedPolicy::new())
            }
            ToolExecutionOutcome::FailedBeforeInvocation(error) => {
                let mut skipped = ExecutionEventExecutionSkippedOther::new();
                skipped.detail = Presence::Present(error.to_string());
                ExecutionEventExecution::SkippedOther(skipped)
            }
            _ => ExecutionEventExecution::Executed(ExecutionEventExecutionExecuted::new()),
        };
        let (status, output, error) = match &outcome {
            ToolExecutionOutcome::Completed(result) if result.result.is_error => {
                (ToolAfterInputOutcome::Error, Some(&result.result), None)
            }
            ToolExecutionOutcome::Completed(result) => {
                (ToolAfterInputOutcome::Ok, Some(&result.result), None)
            }
            ToolExecutionOutcome::Failed(ToolError::Cancelled)
            | ToolExecutionOutcome::FailedBeforeInvocation(ToolError::Cancelled) => {
                (ToolAfterInputOutcome::Cancelled, None, None)
            }
            ToolExecutionOutcome::Failed(error)
            | ToolExecutionOutcome::FailedBeforeInvocation(error) => {
                (ToolAfterInputOutcome::Error, None, Some(error.to_string()))
            }
            ToolExecutionOutcome::Interrupted(_) => return outcome,
        };
        let mut input = ToolAfterInput::new(
            request.call_id.to_string(),
            Box::new(execution),
            Vec::new(),
            status,
            request.tool_name.to_string(),
            request.input.clone(),
            request.tool_name.to_string(),
            ToolAfterInputOrigin::Native,
        );
        input.session = Some(self.hooks.session(request.session_id.as_str()));
        input.turn = Some(agenthooksprotocol::ToolAfterInputTurn::new(
            request.turn_id.to_string(),
        ));
        if let ToolExecutionOutcome::Completed(result) = &outcome {
            input.duration_ms = result
                .duration
                .and_then(|duration| serde_json::Number::from_f64(duration.as_secs_f64() * 1000.0));
        }
        input.error = error.map(|message| Box::new(ExecutionEventError::new("tool", message)));
        let items = output
            .map(|result| {
                vec![MessageInput::synthesized(
                    format!("{}/output", request.call_id),
                    CanonicalMessageRole::Tool,
                    super::content_parts(
                        &format!("{}/output/0", request.call_id),
                        &agentkit_core::Part::ToolResult(result.clone()),
                    ),
                )]
            })
            .unwrap_or_default();
        // Preserve owned attachment sources through SDK preparation.
        let boundary = self
            .hooks
            .sdk
            .tool_after(input.with_sources::<Attachment>().with_items(items));
        // Keep the SDK's typed cause before dispatch erases it into LoopError.
        // Arbitrary error text can contain native output or backend secrets.
        let operation = async {
            boundary.await.map_err(|error| {
                agenthooksprotocol::client::HookError::new(after_failure_reason(error.code()))
            })
        };
        let result = super::dispatch(operation, context.cancellation.as_ref()).await;
        if matches!(&result, Err(agentkit_loop::LoopError::Cancelled)) {
            return ToolExecutionOutcome::Failed(ToolError::Cancelled);
        }
        let result = match result {
            Ok(result) => result,
            Err(agentkit_loop::LoopError::InvalidState(message)) => {
                return self.after_dispatch_failed(request, outcome, context, message);
            }
            Err(_) => {
                return self.after_dispatch_failed(
                    request,
                    outcome,
                    context,
                    "Kit could not run the hook after the tool finished.".into(),
                );
            }
        };
        // A successful dispatch can still contain individual delivery failures.
        // Only a synthetic denial can attribute blocked output to that failure.
        let mut failure = None;
        for diagnostic in &result.diagnostics {
            let withhold = diagnostic.synthetic_denial
                && result.outcome.is_denied()
                && matches!(outcome, ToolExecutionOutcome::Completed(_));
            let message = self.report_after_failure(
                request,
                after_failure_reason(diagnostic.code).into(),
                withhold,
            );
            if withhold {
                failure.get_or_insert(message);
            }
        }
        let edited = self.hooks.settle(
            EventType::ToolAfter,
            Ok(result),
            request.session_id.as_str(),
        );
        if let Some(edited) = &edited
            && !edited.outcome.stopped
            && !edited.outcome.is_denied()
            && let Err(error) = super::enqueue_injections(producer, &edited.outcome)
        {
            return blocked(error);
        }
        // There is no completed output to replace or withhold. Retain native
        // failures (including cancellation and pre-invocation policy failures).
        if !matches!(outcome, ToolExecutionOutcome::Completed(_)) {
            return outcome;
        }
        let Some(edited) = edited else {
            return blocked("Kit could not run the hook after the tool finished.".into());
        };
        if edited.outcome.stopped || edited.outcome.is_denied() {
            return blocked(
                failure.unwrap_or_else(|| "tool output blocked by tool.after hook".into()),
            );
        }
        if !super::has_modification(&edited) {
            return outcome;
        }
        if let agenthooksprotocol::generated::Event::ToolAfter(event) = edited.event
            && let ToolExecutionOutcome::Completed(result) = &mut outcome
        {
            // AHP output edits are messages, not an arbitrary native
            // ToolResult. Accept text bodies without granting authority over
            // call IDs, error status, duration, or other execution metadata.
            let mut texts = Vec::new();
            for item in &event.items {
                for part in &item.0.parts {
                    match part.as_ref() {
                        agenthooksprotocol::ContentItem::TextBodyPart(body) => {
                            texts.push(body.text.clone());
                        }
                        _ => return blocked("tool.after replacement requires text bodies".into()),
                    }
                }
            }
            result.result.output = ToolOutput::text(texts.join("\n"));
        }
        outcome
    }
}

// The tool may already have executed: do not label this a pre-invocation denial.
fn blocked(message: String) -> ToolExecutionOutcome {
    ToolExecutionOutcome::Failed(ToolError::PermissionDenied(PermissionDenial {
        code: PermissionCode::CustomPolicyDenied,
        message,
        metadata: Default::default(),
    }))
}

fn denied(message: String) -> ToolExecutionOutcome {
    ToolExecutionOutcome::FailedBeforeInvocation(ToolError::PermissionDenied(PermissionDenial {
        code: PermissionCode::CustomPolicyDenied,
        message,
        metadata: Default::default(),
    }))
}

#[async_trait]
impl Tool for HookedTool {
    fn spec(&self) -> &ToolSpec {
        self.tool.spec()
    }

    fn dynamic_spec(&self) -> Option<Option<Arc<ToolSpec>>> {
        self.tool.dynamic_spec()
    }

    fn proposed_requests(
        &self,
        request: &ToolRequest,
    ) -> Result<Vec<Box<dyn PermissionRequest>>, ToolError> {
        self.tool.proposed_requests(request)
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        match self.invoke_outcome(request, context).await {
            ToolExecutionOutcome::Completed(result) => Ok(result),
            ToolExecutionOutcome::Failed(error)
            | ToolExecutionOutcome::FailedBeforeInvocation(error) => Err(error),
            ToolExecutionOutcome::Interrupted(_) => Err(ToolError::Internal(
                "tool interruption requires invoke_outcome".into(),
            )),
        }
    }

    async fn invoke_outcome(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> ToolExecutionOutcome {
        let producer = self.hooks.injections.producer(request.session_id.as_str());
        let request = match self.before(request, context, producer.as_ref()).await {
            Before::Run(request) => request,
            Before::Supplied(request, outcome) => {
                return self
                    .after(&request, outcome, true, context, producer.as_ref())
                    .await;
            }
            Before::Return(outcome) => return outcome,
        };
        let outcome = self.tool.invoke_outcome(request.clone(), context).await;
        self.after(&request, outcome, false, context, producer.as_ref())
            .await
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use agentkit_tools_core::ToolName;
    use serde_json::json;

    struct DynamicSchemaTool {
        spec: ToolSpec,
        current: Mutex<Option<ToolSpec>>,
        panic_on_dynamic_spec: AtomicBool,
    }

    #[async_trait]
    impl Tool for DynamicSchemaTool {
        fn spec(&self) -> &ToolSpec {
            &self.spec
        }

        fn dynamic_spec(&self) -> Option<Option<Arc<ToolSpec>>> {
            if self.panic_on_dynamic_spec.load(Ordering::SeqCst) {
                panic!("simulated dynamic_spec panic");
            }
            Some(self.current.lock().unwrap().clone().map(Arc::new))
        }

        async fn invoke(
            &self,
            _request: ToolRequest,
            _context: &mut ToolContext<'_>,
        ) -> Result<ToolResult, ToolError> {
            Err(ToolError::Internal("unexpected invoke".into()))
        }
    }

    fn make_hooked_tool(schema: Value) -> (HookedTool, Arc<DynamicSchemaTool>) {
        let spec = ToolSpec::new(ToolName::new("test_tool"), "test tool", schema);
        let inner = Arc::new(DynamicSchemaTool {
            spec,
            current: Mutex::new(None),
            panic_on_dynamic_spec: AtomicBool::new(false),
        });
        let (hooks, _backend) = super::super::test_support::hooks(vec![
            super::super::test_support::observe(&["tool.before"]),
        ]);
        let hooked = HookedTool {
            tool: Arc::clone(&inner) as Arc<dyn Tool>,
            hooks,
            validator: Mutex::default(),
        };
        (hooked, inner)
    }

    #[test]
    fn validator_reuses_cache_refreshes_on_change_and_preserves_state_on_error() {
        let initial_schema = json!({
            "type": "object",
            "properties": { "a": { "type": "string" } },
            "required": ["a"],
            "additionalProperties": false,
        });
        let (hooked, inner) = make_hooked_tool(initial_schema);

        // `dynamic_spec() == Some(None)` borrows `spec().input_schema` and caches the validator.
        let v1 = hooked.validator().unwrap();
        let v2 = hooked.validator().unwrap();
        assert!(Arc::ptr_eq(&v1, &v2));
        assert!(v1.validate(&json!({ "a": "ok" })).is_ok());

        // Switching to an invalid schema returns an error without evicting the cached validator.
        *inner.current.lock().unwrap() = Some(ToolSpec::new(
            ToolName::new("test_tool"),
            "test tool",
            json!({ "type": 123 }),
        ));
        assert!(hooked.validator().is_err());

        // Restoring the previous schema reuses the intact cached validator.
        *inner.current.lock().unwrap() = None;
        let v3 = hooked.validator().unwrap();
        assert!(Arc::ptr_eq(&v1, &v3));

        // Updating to a valid new schema replaces the cached validator.
        *inner.current.lock().unwrap() = Some(ToolSpec::new(
            ToolName::new("test_tool"),
            "test tool",
            json!({
                "type": "object",
                "properties": { "b": { "type": "integer" } },
                "required": ["b"],
                "additionalProperties": false,
            }),
        ));
        let v4 = hooked.validator().unwrap();
        let v5 = hooked.validator().unwrap();
        assert!(!Arc::ptr_eq(&v1, &v4));
        assert!(Arc::ptr_eq(&v4, &v5));
        assert!(v4.validate(&json!({ "b": 42 })).is_ok());
        assert!(v4.validate(&json!({ "a": "ok" })).is_err());
    }

    #[test]
    fn validator_panic_in_dynamic_spec_does_not_poison_cache() {
        let (hooked, inner) = make_hooked_tool(json!({ "type": "object" }));
        let cached = hooked.validator().unwrap();

        inner.panic_on_dynamic_spec.store(true, Ordering::SeqCst);
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hooked.validator()));
        assert!(unwind.is_err());

        inner.panic_on_dynamic_spec.store(false, Ordering::SeqCst);
        let recovered = hooked.validator().unwrap();
        assert!(Arc::ptr_eq(&cached, &recovered));
    }

    #[test]
    fn validator_poisoned_cache_returns_error() {
        let (hooked, _inner) = make_hooked_tool(json!({ "type": "object" }));
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = hooked.validator.lock().unwrap();
            panic!("poison validator cache");
        }));
        let error = hooked.validator().unwrap_err();
        assert!(error.contains("poisoned"), "{error}");
    }
}
