//! Keep slash candidates visible until AgentKit claims a cancellable batch.
use std::sync::{Arc, Mutex, Weak};

use agent_client_protocol::{Error, RequestCancellation};
use agentkit_acp::{
    AcpRuntimeError,
    v2::{
        AcpSessionHandle,
        delivery::{PendingPrompt, PendingPromptResponse, PendingPrompts},
        wire,
    },
};

use futures_util::future::{Either, select};
use tokio::sync::Notify;

use super::{identity, skill_catalog};
use crate::runtime::{CurrentSkills, Runtime};

#[derive(Default)]
pub(super) struct PromptAdmission {
    pub(super) committed: identity::PromptKeys,
    pending: Mutex<Vec<Candidate>>,
    admission: tokio::sync::Mutex<()>,
    withdrawal: Arc<Notify>,
    steer: Notify,
}

#[derive(Clone, Copy)]
pub(super) enum Delivery {
    NextTurn,
    Steers,
}

// AgentKit exposes no non-claiming iterator. Track only command eligibility,
// not payloads or queue ownership. A retry can keep the original request alive
// even if its own text differs and the original waiter disconnects.
struct Candidate {
    key: Option<wire::IdempotencyKey>,
    live: Weak<Waiters>,
    slash: bool,
    slash_steer: bool,
}

impl Candidate {
    fn eligible(&self, delivery: Delivery) -> bool {
        self.live.strong_count() != 0
            && match delivery {
                Delivery::NextTurn => self.slash,
                Delivery::Steers => self.slash_steer,
            }
    }
}

// Retries share one lifetime. The SDK withdraws or detaches the request
// before the final waiter wakes the single admission actor.
struct Waiters(Arc<Notify>);

impl Drop for Waiters {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

// Detach from the SDK queue before releasing the candidate on drop.
pub(super) struct PromptWait {
    response: PendingPromptResponse,
    candidate: Arc<Waiters>,
}

impl PromptWait {
    pub(super) async fn wait(self) -> Result<wire::PromptResponse, Error> {
        let _candidate = self.candidate;
        self.response.wait().await
    }
}

impl PromptAdmission {
    pub(super) fn new(committed: identity::PromptKeys) -> Self {
        Self {
            committed,
            ..Self::default()
        }
    }

    fn is_slash(request: &wire::PromptRequest) -> bool {
        // Resource blocks become context items; only the first user part
        // can activate a command, just as in skill_catalog::expand_items.
        let first = request.prompt.iter().find(|block| {
            !matches!(
                block,
                wire::ContentBlock::Resource(_) | wire::ContentBlock::ResourceLink(_)
            )
        });
        matches!(first, Some(wire::ContentBlock::Text(text)) if skill_catalog::slash_command(&text.text).is_some())
    }

    fn register(&self, request: &wire::PromptRequest) -> Result<Arc<Waiters>, AcpRuntimeError> {
        let slash = Self::is_slash(request);
        let slash_steer = slash && request.delivery == Some(wire::PromptDelivery::Steer);
        let mut pending = self
            .pending
            .lock()
            .map_err(|_| AcpRuntimeError::ClientClosed)?;
        pending.retain(|candidate| candidate.live.strong_count() != 0);
        if let Some(key) = &request.idempotency_key
            && let Some(existing) = pending
                .iter_mut()
                .find(|entry| entry.key.as_ref() == Some(key))
            && let Some(live) = existing.live.upgrade()
        {
            existing.slash |= slash;
            existing.slash_steer |= slash_steer;
            return Ok(live);
        }
        let live = Arc::new(Waiters(self.withdrawal.clone()));
        pending.push(Candidate {
            key: request.idempotency_key.clone(),
            live: Arc::downgrade(&live),
            slash,
            slash_steer,
        });
        Ok(live)
    }

    pub(super) async fn enqueue(
        &self,
        queue: &PendingPrompts,
        request: wire::PromptRequest,
        cancellation: RequestCancellation,
    ) -> Result<PromptWait, Error> {
        let candidate = {
            let _permit = self.admission.lock().await;
            self.register(&request).map_err(super::sdk_error)?
        };
        let steer = request.delivery == Some(wire::PromptDelivery::Steer);
        let response = queue.enqueue(request, cancellation)?;
        if steer {
            self.steer.notify_one();
        }
        Ok(PromptWait {
            response,
            candidate,
        })
    }

    // PendingPrompts::ready also stays ready for ordinary queued prompts.
    // Only a steer can interrupt settlement. Recheck for withdrawn requests.
    pub(super) async fn wait_for_steer(&self, handle: &AcpSessionHandle) {
        let pending = handle.pending_prompts();
        while !pending.has_steers() {
            self.steer.notified().await;
        }
    }

    fn needs_refresh(&self, delivery: Delivery) -> Result<bool, AcpRuntimeError> {
        let pending = self
            .pending
            .lock()
            .map_err(|_| AcpRuntimeError::ClientClosed)?;
        Ok(pending.iter().any(|entry| entry.eligible(delivery)))
    }

    async fn withdrawn(&self, delivery: Delivery) -> Result<(), AcpRuntimeError> {
        // notify_one retains a permit across the check-to-wait gap. Recheck
        // eligibility after unrelated requests finish without restarting I/O.
        while self.needs_refresh(delivery)? {
            self.withdrawal.notified().await;
        }
        Ok(())
    }

    pub(super) async fn claim(
        &self,
        runtime: &Runtime,
        handle: &AcpSessionHandle,
        generation: u64,
        delivery: Delivery,
    ) -> Result<(Vec<PendingPrompt>, Result<CurrentSkills, String>), AcpRuntimeError> {
        let mut force = self.needs_refresh(delivery)?;
        loop {
            let current = if force {
                match select(
                    std::pin::pin!(self.withdrawn(delivery)),
                    std::pin::pin!(runtime.current_skills()),
                )
                .await
                {
                    Either::Left((result, _)) => {
                        result?;
                        force = false;
                        continue;
                    }
                    Either::Right((current, _)) => current,
                }
            } else {
                runtime.prompt_skills().await
            };
            // A cancelled slash or a later queued command must not make an
            // unrelated ordinary prompt depend on a rejected config candidate.
            let fallback = if force && current.is_err() {
                runtime.prompt_skills().await.ok()
            } else {
                None
            };
            if let Some(mut batch) = self.try_claim(handle, generation, delivery, force).await? {
                if let (Err(error), Some(fallback)) = (&current, fallback) {
                    let mut ordinary = Vec::new();
                    for prompt in batch.drain(..) {
                        if Self::is_slash(prompt.request()) {
                            prompt.complete(Err(Error::internal_error().data(error.clone())));
                        } else {
                            ordinary.push(prompt);
                        }
                    }
                    return Ok((ordinary, Ok(fallback)));
                }
                return Ok((batch, current));
            }
            // Drop the snapshot's plugin read lease before forcing a scan.
            force = true;
        }
    }

    pub(super) async fn try_claim(
        &self,
        handle: &AcpSessionHandle,
        generation: u64,
        delivery: Delivery,
        refreshed: bool,
    ) -> Result<Option<Vec<PendingPrompt>>, AcpRuntimeError> {
        // Registration precedes enqueue. Exclude new registrations until
        // claim returns, without holding the candidate mutex across SDK
        // wakeups. Reentrant async admissions suspend rather than blocking.
        let _permit = self.admission.lock().await;
        if !refreshed && self.needs_refresh(delivery)? {
            return Ok(None);
        }
        Ok(Some(match delivery {
            Delivery::NextTurn => handle.claim_pending_prompt_turn(generation),
            Delivery::Steers => handle.claim_pending_steers(generation),
        }))
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::disallowed_macros,
    clippy::disallowed_methods
)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelling_last_slash_steer_wakes_discovery() {
        let admission = PromptAdmission::default();
        let mut request = wire::PromptRequest::new(
            wire::SessionId::new("test"),
            vec![wire::ContentBlock::Text(wire::TextContent::new(
                "/review".to_string(),
            ))],
        );
        request.delivery = Some(wire::PromptDelivery::Steer);
        let first = admission.register(&request).unwrap();
        let second = admission.register(&request).unwrap();
        let mut withdrawal = std::pin::pin!(admission.withdrawn(Delivery::Steers));
        assert!(futures_util::poll!(&mut withdrawal).is_pending());
        drop(first);
        assert!(futures_util::poll!(&mut withdrawal).is_pending());
        drop(second);
        assert!(matches!(
            futures_util::poll!(&mut withdrawal),
            std::task::Poll::Ready(Ok(()))
        ));
    }

    #[test]
    fn queued_slash_survives_retry_but_not_last_waiter_drop() {
        let admission = PromptAdmission::default();
        let key = wire::IdempotencyKey::new("same").unwrap();
        let request = |text: &str| {
            wire::PromptRequest::new(
                wire::SessionId::new("test"),
                vec![wire::ContentBlock::Text(wire::TextContent::new(
                    text.to_owned(),
                ))],
            )
            .idempotency_key(key.clone())
        };
        let first = admission.register(&request("/review")).unwrap();
        let retry = admission.register(&request("retry")).unwrap();
        drop(first);
        assert!(admission.needs_refresh(Delivery::NextTurn).unwrap());
        assert!(!admission.needs_refresh(Delivery::Steers).unwrap());
        drop(retry);
        assert!(!admission.needs_refresh(Delivery::NextTurn).unwrap());
        let _ordinary = admission.register(&request("explain /review")).unwrap();
        assert!(!admission.needs_refresh(Delivery::NextTurn).unwrap());
    }
}
