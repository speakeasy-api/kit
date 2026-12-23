//! Bounded, payload-free provider retry activity shared by both ACP versions.
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use agentkit_acp::{Notice, NoticeSeverity, SessionUpdate};
use agentkit_loop::{AgentEvent, ProviderFailureReason, ProviderRetryEvent, ProviderRoute};

// Per logical provider request; terminal observations reset the budget.
const MAX_SCHEDULED: u8 = 16;

#[derive(Default)]
struct State {
    emitted: u8,
    last_elapsed: Duration,
}

/// The loop serializes observations. Only `observe` writes this private state.
/// No callback, await, formatting, or serialization runs under its guard; a
/// poisoned projection is isolated without touching the model's outcome.
#[derive(Clone, Default)]
pub(crate) struct Projection(Arc<Mutex<State>>);

impl Projection {
    pub(crate) fn observe(&self, event: &AgentEvent) -> Option<SessionUpdate> {
        let AgentEvent::ProviderRetry(retry) = event else {
            if matches!(event, AgentEvent::TurnStarted { .. }) {
                *self.0.lock().ok()? = State::default();
            }
            return None;
        };
        {
            let mut state = self.0.lock().ok()?;
            match retry {
                ProviderRetryEvent::Scheduled(retry) => {
                    if state.emitted >= MAX_SCHEDULED
                        || (state.emitted > 0
                            && retry.accounting.elapsed.saturating_sub(state.last_elapsed)
                                < Duration::from_secs(1))
                    {
                        return None;
                    }
                    state.emitted += 1;
                    state.last_elapsed = retry.accounting.elapsed;
                }
                ProviderRetryEvent::Succeeded { .. } | ProviderRetryEvent::Stopped(_) => {
                    if std::mem::take(&mut *state).emitted == 0 {
                        return None;
                    }
                }
                _ => return None,
            }
        }
        notice(retry).map(SessionUpdate::Notice)
    }
}

fn notice(event: &ProviderRetryEvent) -> Option<Notice> {
    let (severity, title, description) = match event {
        ProviderRetryEvent::Scheduled(retry) => (
            NoticeSeverity::Info,
            format!(
                "Retrying {} in {} ms",
                provider(retry.route),
                retry.next_delay.as_millis()
            ),
            format!(
                "Attempt {}: {}. Total retry delay: {} ms.",
                retry.accounting.attempts,
                reason(retry.reason),
                retry.accounting.completed_backoff.as_millis()
            ),
        ),
        ProviderRetryEvent::Succeeded { route, accounting } => (
            NoticeSeverity::Info,
            format!(
                "{} responded after {} attempts",
                provider(*route),
                accounting.attempts
            ),
            format!(
                "Total retry delay: {} ms.",
                accounting.completed_backoff.as_millis()
            ),
        ),
        ProviderRetryEvent::Stopped(failure) => (
            NoticeSeverity::Warning,
            format!(
                "Stopped retrying {} after {} attempts",
                provider(failure.route),
                failure.accounting.attempts
            ),
            format!(
                "{}. Total retry delay: {} ms.",
                reason(failure.reason),
                failure.accounting.completed_backoff.as_millis()
            ),
        ),
        _ => return None,
    };
    Some(Notice::new(severity, title).description(description))
}

fn provider(route: ProviderRoute) -> &'static str {
    match route {
        ProviderRoute::OpenAiResponses => "OpenAI",
        ProviderRoute::OpenAiChatGptResponses => "ChatGPT",
        ProviderRoute::Gemini => "Gemini",
        _ => "the model provider",
    }
}

fn reason(reason: ProviderFailureReason) -> &'static str {
    use ProviderFailureReason as Reason;
    match reason {
        Reason::Transport => "Connection failed",
        Reason::HttpStatus => "Provider rejected the request",
        Reason::AttemptTimeout => "Request timed out",
        Reason::IdleTimeout => "Stream timed out",
        Reason::Authentication => "Authentication failed",
        Reason::InvalidRequest => "Invalid request",
        Reason::Protocol => "Invalid provider response",
        Reason::RetryExhausted => "Retry limit reached",
        Reason::RetryBudget => "Request budget exhausted",
        Reason::RetryDisabled => "Retries disabled",
        Reason::ReplayUnsafe => "Request cannot be replayed safely",
        Reason::Cancelled => "Request cancelled",
        _ => "Request failed",
    }
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_macros,
    clippy::disallowed_methods
)]
mod tests;
