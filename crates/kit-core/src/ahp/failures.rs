//! Redact SDK failure details before presenting them to users or the model.
use agenthooksprotocol::auth::{AuthErrorCode, AuthRecovery};
use agenthooksprotocol::client::{DeliveryDiagnostic, HookError};
use agenthooksprotocol::generated::DeliveryDiagnosticCode;
use agenthooksprotocol::hooks::EventOutcome;
use agentkit_loop::LoopError;

use super::EventType;
use super::messages::{Level, Routes};

/// The host's response to a failed delivery. Cancellation cleanup still runs
/// hooks and records diagnostics, but must not emit failure notices.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Disposition {
    Blocking,
    NonBlocking,
    Cancelled,
}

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
        disposition: Disposition,
    ) -> Result<(EventOutcome, Option<String>), LoopError> {
        let outcome = self.resolve(session, event, result, disposition)?;
        let denial = self.report(session, event, &outcome.diagnostics, disposition);
        Ok((outcome, denial))
    }

    pub(super) fn resolve<T>(
        &self,
        session: &str,
        event: EventType,
        result: Result<T, DispatchError>,
        disposition: Disposition,
    ) -> Result<T, LoopError> {
        let scoped;
        let explanation = match result {
            Ok(outcome) => return Ok(outcome),
            Err(DispatchError::Cancelled) => return Err(LoopError::Cancelled),
            Err(DispatchError::Hook(error)) => {
                scoped = guidance(error.code(), error.auth_code(), error.required_scopes());
                &scoped
            }
            Err(DispatchError::MissingForkSource) => {
                "Select an existing session to fork from. Kit could not identify the source session."
            }
            Err(DispatchError::TaskFailed) => {
                "Check the Kit logs. The hook task stopped unexpectedly."
            }
        };
        let text = self.failure(session, event, None, explanation, disposition);
        Err(LoopError::InvalidState(text))
    }

    pub(super) fn report(
        &self,
        session: &str,
        event: EventType,
        diagnostics: &[DeliveryDiagnostic],
        disposition: Disposition,
    ) -> Option<String> {
        let mut denial = None;
        for diagnostic in diagnostics {
            // Startup propagates a failed dispatch, but accepts settled outcomes.
            let impact = match disposition {
                Disposition::Blocking
                    if !diagnostic.synthetic_denial || event == EventType::SessionStart =>
                {
                    Disposition::NonBlocking
                }
                other => other,
            };
            let message = self.failure(
                session,
                event,
                Some(
                    diagnostic
                        .backend_id
                        .as_deref()
                        .unwrap_or(&diagnostic.subscription_id),
                ),
                &guidance(
                    diagnostic.code,
                    diagnostic.auth_code,
                    &diagnostic.required_scopes,
                ),
                impact,
            );
            if impact == Disposition::Blocking && denial.is_none() {
                denial = Some(message);
            }
        }
        denial
    }

    /// Only pass Kit's own validation errors, never raw backend responses.
    pub(super) fn invalid_effect(
        &self,
        session: &str,
        event: EventType,
        reason: &str,
        disposition: Disposition,
    ) {
        let explanation = format!(
            "Check the hook response format and content limits. Kit rejected the response: {reason}."
        );
        self.failure(session, event, None, &explanation, disposition);
    }

    fn failure(
        &self,
        session: &str,
        event: EventType,
        backend: Option<&str>,
        explanation: &str,
        disposition: Disposition,
    ) -> String {
        let event_name = event.as_str();
        let (title, level) = match (disposition, event) {
            (Disposition::Blocking, EventType::ToolAfter) => (
                format!("{event_name} hook withheld the tool result"),
                Level::Error,
            ),
            (Disposition::Blocking, _) => (
                format!("{event_name} hook blocked the operation"),
                Level::Error,
            ),
            _ => (format!("{event_name} hook failed"), Level::Warning),
        };
        let mut text = format!("{title}\n{explanation}");
        if let Some(id) = backend {
            text.push_str(" Hook: ");
            text.push_str(id);
        }
        tracing::warn!(
            event = event_name,
            backend,
            blocked = level == Level::Error,
            "{explanation}"
        );
        if disposition != Disposition::Cancelled {
            self.deliver(session, level, &text);
        }
        text
    }
}

fn guidance(
    code: DeliveryDiagnosticCode,
    auth: Option<AuthErrorCode>,
    required_scopes: &[String],
) -> String {
    if auth == Some(AuthErrorCode::InteractionRequired) && !required_scopes.is_empty() {
        // A configured preset cannot be overridden by CLI flags. Keep the
        // backend-supplied scope names separate from the command template.
        return format!(
            "Update the scope preset in hooks.json, or use --scope for each required scope if there is no preset. Sign in with `kit hooks login <backend-id>`. Required scopes: {}.",
            required_scopes.join(", ")
        );
    }
    explanation(code, auth).to_owned()
}

fn explanation(code: DeliveryDiagnosticCode, auth: Option<AuthErrorCode>) -> &'static str {
    if let Some(auth) = auth {
        return match auth.recovery() {
            AuthRecovery::Login => "Run `kit hooks login <backend-id>` to sign in or renew access.",
            AuthRecovery::Configure => {
                "Check the hook's credentials and authentication settings. Kit could not authenticate."
            }
            AuthRecovery::None => {
                "Ask the backend administrator to check your permissions. Access was denied."
            }
            AuthRecovery::Retry => {
                "Check the hook's credential provider and try again. Kit could not obtain credentials."
            }
            _ => "Check the hook's sign-in status and configuration. Authentication failed.",
        };
    }
    match code {
        DeliveryDiagnosticCode::ProtocolRejection => {
            "Check the hook's protocol version and response format. The request or response did not match the hooks protocol."
        }
        DeliveryDiagnosticCode::RemoteRpc => {
            "Check the hook backend logs. The backend returned an error."
        }
        DeliveryDiagnosticCode::Transport => {
            "Check the configured command or endpoint and make sure the backend is running. Kit could not communicate with it."
        }
        DeliveryDiagnosticCode::Cancelled => {
            "Check whether the backend stopped or restarted. Hook delivery was cancelled."
        }
        DeliveryDiagnosticCode::DeadlineExceeded => {
            "Check backend responsiveness or increase the hook timeout. The hook took too long."
        }
        DeliveryDiagnosticCode::Preparation => {
            "Check the hook's content selection and any attachments or large results. Kit could not prepare the hook payload."
        }
        DeliveryDiagnosticCode::Capacity => {
            "Reduce concurrent work or wait for the backlog to clear. Too many hook requests are pending."
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_macros)]
mod tests {
    use super::*;

    #[test]
    fn auth_recovery_does_not_infer_a_network_failure() {
        let advice = |code| explanation(DeliveryDiagnosticCode::Transport, Some(code));
        let provider = advice(AuthErrorCode::ProviderFailed);
        assert!(provider.contains("try again"));
        assert!(!provider.contains("connect"));
        assert!(
            advice(AuthErrorCode::InteractionRequired).contains("kit hooks login <backend-id>")
        );
    }

    #[test]
    fn missing_scopes_require_more_than_renewing_the_grant() {
        let login = |scopes: &[String]| {
            guidance(
                DeliveryDiagnosticCode::Transport,
                Some(AuthErrorCode::InteractionRequired),
                scopes,
            )
        };
        let scoped = login(&["hooks:read".into(), "hooks:write".into()]);
        for detail in [
            "hooks.json",
            "--scope",
            "kit hooks login",
            "hooks:read",
            "hooks:write",
        ] {
            assert!(scoped.contains(detail));
        }
        assert!(!login(&[]).contains("--scope"));
    }

    #[test]
    fn recovery_precedes_even_a_long_backend_id() {
        let routes = Routes::default();
        let text = routes.failure(
            "s",
            EventType::TurnEnd,
            Some(&"a".repeat(120)),
            explanation(DeliveryDiagnosticCode::Transport, None),
            Disposition::NonBlocking,
        );
        let (title, description) = super::super::messages::notice_parts(&text);
        assert_eq!(title, "turn.end hook failed");
        assert!(description.starts_with("Check the configured command or endpoint"));
    }
}
