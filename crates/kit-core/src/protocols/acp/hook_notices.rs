//! Defer hook failure notices until the session ID has been published.

use std::sync::{Arc, Mutex, MutexGuard};

use agentkit_acp::AcpRuntimeError;

use crate::ahp::messages::{Level, fallback};

#[derive(Clone)]
pub(super) struct HookNotices(Arc<Mutex<State>>);

enum State {
    Pending(Vec<(Level, String)>),
    Active,
    Failed,
}

// A failed replay or response enqueue can drop the activation sender. The
// final owner then has exclusive access, with no lock held across stderr I/O.
impl Drop for State {
    fn drop(&mut self) {
        if let Self::Pending(pending) = self {
            for (level, text) in pending {
                fallback(*level, text);
            }
        }
    }
}

impl Default for HookNotices {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(State::Pending(Vec::new()))))
    }
}

impl HookNotices {
    fn lock(&self) -> MutexGuard<'_, State> {
        // Only owned notice data and the delivery state live under this lock.
        // Every state is valid if allocation unwinds; no sends, callbacks or
        // awaits occur under the lock, and there is no external state to repair.
        self.0.lock().unwrap_or_else(|poison| poison.into_inner())
    }

    pub(super) fn deliver(
        &self,
        level: Level,
        text: &str,
        send: impl FnOnce(Level, &str) -> bool,
    ) -> bool {
        if level != Level::Info {
            let mut state = self.lock();
            match &mut *state {
                State::Pending(pending) => pending.push((level, text.to_owned())),
                State::Active => {
                    drop(state);
                    return send(level, text);
                }
                State::Failed => return false,
            }
            return true;
        }
        send(level, text)
    }

    /// The actor calls this only after its response has entered the SDK queue.
    pub(super) fn activate(&self, send: impl Fn(Level, &str) -> bool) {
        loop {
            let pending = {
                let mut state = self.lock();
                match &mut *state {
                    State::Pending(pending) if pending.is_empty() => {
                        *state = State::Active;
                        return;
                    }
                    State::Pending(pending) => std::mem::take(pending),
                    State::Active | State::Failed => return,
                }
            };
            for (level, text) in pending {
                if !send(level, &text) {
                    fallback(level, &text);
                }
            }
        }
    }

    /// A rejected attachment has no session for notices. Add any settled
    /// guidance to the request error, leaving unrelated errors unchanged.
    pub(super) fn attachment_failed(&self, error: AcpRuntimeError) -> AcpRuntimeError {
        let mut state = std::mem::replace(&mut *self.lock(), State::Failed);
        let State::Pending(pending) = &mut state else {
            return error;
        };
        if pending.is_empty() {
            return error;
        }
        let (mut detail, wrap): (_, fn(String) -> AcpRuntimeError) = match error {
            AcpRuntimeError::Loop(detail) => (detail, AcpRuntimeError::Loop),
            AcpRuntimeError::Sdk(detail) => (detail, AcpRuntimeError::Sdk),
            // Keep cancellation, channel closure and typed session errors intact.
            other => return other,
        };
        for (_, text) in pending.drain(..) {
            if !detail.contains(&text) {
                detail.push('\n');
                detail.push_str(&text);
            }
        }
        wrap(detail)
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_macros, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn activation_flushes_pending_notices_before_finishing() {
        let notices = HookNotices::default();
        let recorded = std::cell::RefCell::new(Vec::new());
        let record = |_: Level, text: &str| {
            recorded.borrow_mut().push(text.to_owned());
            true
        };
        assert!(notices.deliver(Level::Warning, "first", record));
        assert!(notices.deliver(Level::Error, "second", record));
        assert!(recorded.borrow().is_empty());

        notices.activate(|level, text| {
            if text == "first" {
                assert!(notices.deliver(Level::Warning, "during activation", record));
            }
            record(level, text)
        });
        assert!(notices.deliver(Level::Warning, "after activation", record));
        assert_eq!(
            recorded.into_inner(),
            ["first", "second", "during activation", "after activation"]
        );
    }

    #[test]
    fn rejected_attachment_adds_buffered_guidance_to_the_error() {
        let notices = HookNotices::default();
        let send = |_, _: &str| panic!("a failed attachment must not publish a notice");
        assert!(notices.deliver(Level::Warning, "Check the hook endpoint", send));
        let error = notices.attachment_failed(AcpRuntimeError::Loop("commit failed".into()));
        assert!(matches!(error, AcpRuntimeError::Loop(detail)
            if detail == "commit failed\nCheck the hook endpoint"));
        notices.activate(send);
        assert!(!notices.deliver(Level::Error, "late failure", send));
    }
}
