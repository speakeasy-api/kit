//! Bounded, payload-free provider retry activity shared by both ACP versions.
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use crate::events::{ProviderRetryProgress, RetryStatus};
use agentkit_acp::{Notice, NoticeSeverity, SessionUpdate};
use agentkit_loop::{AgentEvent, ProviderFailureReason, ProviderRetryEvent, ProviderRoute};

pub(crate) const META_KEY: &str = "kit/providerRetry";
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
        let progress = {
            let mut state = self.0.lock().ok()?;
            match event {
                AgentEvent::TurnStarted { .. } => {
                    *state = State::default();
                    return None;
                }
                AgentEvent::ProviderRetry(ProviderRetryEvent::Scheduled(retry)) => {
                    if state.emitted >= MAX_SCHEDULED
                        || (state.emitted > 0
                            && retry.accounting.elapsed.saturating_sub(state.last_elapsed)
                                < Duration::from_secs(1))
                    {
                        return None;
                    }
                    state.emitted += 1;
                    state.last_elapsed = retry.accounting.elapsed;
                    ProviderRetryProgress {
                        status: RetryStatus::Scheduled,
                        route: retry.route,
                        attempts: retry.accounting.attempts,
                        category: Some(retry.reason),
                        next_delay_ms: millis(retry.next_delay),
                        completed_backoff_ms: millis(retry.accounting.completed_backoff),
                    }
                }
                AgentEvent::ProviderRetry(ProviderRetryEvent::Succeeded { route, accounting }) => {
                    let active = state.emitted > 0;
                    *state = State::default();
                    if !active {
                        return None;
                    }
                    ProviderRetryProgress {
                        status: RetryStatus::Succeeded,
                        route: *route,
                        attempts: accounting.attempts,
                        category: None,
                        next_delay_ms: 0,
                        completed_backoff_ms: millis(accounting.completed_backoff),
                    }
                }
                AgentEvent::ProviderRetry(ProviderRetryEvent::Stopped(failure)) => {
                    let active = state.emitted > 0;
                    *state = State::default();
                    if !active {
                        return None;
                    }
                    ProviderRetryProgress {
                        status: RetryStatus::Stopped,
                        route: failure.route,
                        attempts: failure.accounting.attempts,
                        category: Some(failure.reason),
                        next_delay_ms: 0,
                        completed_backoff_ms: millis(failure.accounting.completed_backoff),
                    }
                }
                _ => return None,
            }
        };
        let status = match event {
            AgentEvent::ProviderRetry(ProviderRetryEvent::Scheduled(retry)) => {
                retry.upstream.http_status
            }
            _ => None,
        };
        let route = provider(progress.route);
        let delay = progress.completed_backoff_ms;
        let attempts = progress.attempts;
        let (severity, title, description) = match progress.status {
            RetryStatus::Scheduled => (
                NoticeSeverity::Info,
                format!("Retrying {route} in {} ms", progress.next_delay_ms),
                format!(
                    "Attempt {attempts}: {}{}. Total retry delay: {delay} ms.",
                    reason(progress.category?),
                    status.map_or_else(String::new, |code| format!(" (HTTP {code})"))
                ),
            ),
            RetryStatus::Succeeded => (
                NoticeSeverity::Info,
                format!("{route} responded after {attempts} attempts"),
                format!("Total retry delay: {delay} ms."),
            ),
            RetryStatus::Stopped => (
                NoticeSeverity::Warning,
                format!("Stopped retrying {route} after {attempts} attempts"),
                format!(
                    "{}. Total retry delay: {delay} ms.",
                    reason(progress.category?)
                ),
            ),
        };
        // The native fields stand alone. Retain 0.3.10's optional accounting
        // for machine consumers without requiring them to parse display text.
        let meta: serde_json::Map<String, serde_json::Value> =
            [(META_KEY.to_owned(), serde_json::to_value(progress).ok()?)]
                .into_iter()
                .collect();
        Some(SessionUpdate::Notice(
            Notice::new(severity, title)
                .description(description)
                .meta(meta),
        ))
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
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
