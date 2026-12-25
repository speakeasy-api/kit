//! Redact SDK failure details before presenting them to users or the model.
use agenthooksprotocol::auth::{AuthErrorCode, AuthRecovery};
use agenthooksprotocol::client::{DeliveryDiagnostic, HookError};
use agenthooksprotocol::generated::DeliveryDiagnosticCode;
use agenthooksprotocol::hooks::EventOutcome;
use agentkit_loop::LoopError;

use super::EventType;
use super::messages::{Level, Routes};

pub(super) enum DispatchError {
    Cancelled,
    Hook(HookError),
    TaskFailed,
    MissingForkSource,
}

impl Routes {
    /// Resolve a dispatch result, reporting both top-level errors and failures
    /// the SDK settled according to individual subscription policies.
    pub(super) fn settle_event(
        &self,
        session: &str,
        event: EventType,
        result: Result<EventOutcome, DispatchError>,
        can_block: bool,
    ) -> Result<EventOutcome, LoopError> {
        let outcome = self.resolve(session, event, result, can_block)?;
        // Startup propagates a failed dispatch but accepts settled outcomes
        // regardless of the SDK's synthetic permission decision.
        let honors_denial = can_block && event != EventType::SessionStart;
        self.report(session, event, &outcome.diagnostics, honors_denial);
        Ok(outcome)
    }

    pub(super) fn resolve<T>(
        &self,
        session: &str,
        event: EventType,
        result: Result<T, DispatchError>,
        can_block: bool,
    ) -> Result<T, LoopError> {
        let explanation = match result {
            Ok(outcome) => return Ok(outcome),
            Err(DispatchError::Cancelled) => return Err(LoopError::Cancelled),
            Err(DispatchError::Hook(error)) => explanation(error.code(), error.auth_code()),
            Err(DispatchError::MissingForkSource) => {
                "Kit could not identify the source session. Select an existing session to fork from."
            }
            Err(DispatchError::TaskFailed) => {
                "Kit could not finish running the hook. Check the Kit logs for details."
            }
        };
        let text = self.failure(session, event, None, explanation, can_block);
        Err(LoopError::InvalidState(text))
    }

    pub(super) fn report(
        &self,
        session: &str,
        event: EventType,
        diagnostics: &[DeliveryDiagnostic],
        can_block: bool,
    ) {
        for diagnostic in diagnostics {
            self.failure(
                session,
                event,
                Some(
                    diagnostic
                        .backend_id
                        .as_deref()
                        .unwrap_or(&diagnostic.subscription_id),
                ),
                explanation(diagnostic.code, diagnostic.auth_code),
                can_block && diagnostic.synthetic_denial,
            );
        }
    }

    /// Only pass Kit's own validation errors, never raw backend responses.
    pub(super) fn invalid_effect(&self, session: &str, event: EventType, reason: &str) {
        let explanation = format!(
            "Kit could not apply the hook response: {reason}. Check the hook's response format and content limits."
        );
        self.failure(session, event, None, &explanation, true);
    }

    fn failure(
        &self,
        session: &str,
        event: EventType,
        backend: Option<&str>,
        explanation: &str,
        blocked: bool,
    ) -> String {
        let scope = match backend {
            Some(id) => format!("{} hook ({id})", event.as_str()),
            None => format!("{} hook", event.as_str()),
        };
        let (impact, level) = match (blocked, event) {
            (true, EventType::ToolAfter) => ("withheld the tool result", Level::Error),
            (true, _) => ("blocked the operation", Level::Error),
            (false, _) => ("failed without blocking the operation", Level::Warning),
        };
        let text = format!("The {scope} {impact}. {explanation}");
        tracing::warn!(event = event.as_str(), backend, blocked, "{explanation}");
        self.deliver(session, level, &text);
        text
    }
}

fn explanation(code: DeliveryDiagnosticCode, auth: Option<AuthErrorCode>) -> &'static str {
    if let Some(auth) = auth {
        return match auth.recovery() {
            AuthRecovery::Login => {
                "The hook backend needs you to sign in again or grant access. Sign in to the backend and try again."
            }
            AuthRecovery::Configure => {
                "The hook backend could not authenticate. Check its credential and authentication configuration."
            }
            AuthRecovery::None => {
                "The hook backend denied access. Ask the backend administrator to check your permissions."
            }
            AuthRecovery::Retry => {
                "The hook backend could not reach its sign-in provider. Check the provider status and connectivity."
            }
            _ => {
                "The hook backend could not authenticate. Check its sign-in status and configuration."
            }
        };
    }
    match code {
        DeliveryDiagnosticCode::ProtocolRejection => {
            "The hook request or response did not match the hooks protocol. Check that the hook backend and Kit use compatible protocol versions."
        }
        DeliveryDiagnosticCode::RemoteRpc => {
            "The hook backend returned an error. Check the backend logs for details."
        }
        DeliveryDiagnosticCode::Transport => {
            "Kit could not communicate with the hook backend. Check the configured command or endpoint and make sure the backend is running."
        }
        DeliveryDiagnosticCode::Cancelled => {
            "Hook delivery was cancelled before it finished. Check whether the backend was stopped or restarted."
        }
        DeliveryDiagnosticCode::DeadlineExceeded => {
            "The hook backend did not finish in time. Check whether it is responsive or increase the hook timeout."
        }
        DeliveryDiagnosticCode::Preparation => {
            "Kit could not prepare the hook payload. Check the hook's content selection and any attachments or large results."
        }
        DeliveryDiagnosticCode::Capacity => {
            "The hook backend has too many pending requests. Reduce concurrent work or wait for the backlog to clear."
        }
    }
}
