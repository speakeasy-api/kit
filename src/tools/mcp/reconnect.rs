//! Repair a dead stdio peer at the next discovery boundary. Never replay an
//! operation: a lost connection does not tell us whether a tool already ran.
use super::{McpRuntime, McpServerId, PreparedServers, ServerStatus};
use std::time::Duration;
use tokio::time::Instant;

#[derive(Clone, Copy)]
pub(super) struct Attempt {
    at: Instant,
    delay: Duration,
}

impl Attempt {
    pub(super) fn next_delay(previous: Option<Self>) -> Duration {
        match previous {
            Some(last) if last.at.elapsed() < Duration::from_secs(60) => {
                (last.delay * 2).min(Duration::from_secs(30))
            }
            _ => Duration::from_millis(250),
        }
    }

    pub(super) fn completed(delay: Duration) -> Self {
        Self {
            at: Instant::now(),
            delay,
        }
    }
}

impl McpRuntime {
    // Called under the reload permit. In a mixed catalog, require explicit
    // demand by server name: the SDK holds the shared manager throughout a
    // handshake. Never put an unrelated handshake in a healthy search's path.
    pub(super) async fn retry_stdio(
        &self,
        prepared: &PreparedServers,
        query: &str,
    ) -> Option<(String, Attempt)> {
        let name = if prepared.len() == 1 {
            prepared.keys().next()?
        } else {
            prepared
                .get_key_value(query)
                .or_else(|| prepared.get_key_value(query.strip_prefix("mcp:")?))?
                .0
        };
        let (attempt, failed) = {
            let servers = self.inner.servers.read().await;
            if servers
                .values()
                .any(|s| matches!(s.status, ServerStatus::Uninitialized))
            {
                return None;
            }
            let record = servers.get(name)?;
            let attempt = record.stdio_attempt?;
            if record.url.is_some() || attempt.at.elapsed() < attempt.delay {
                return None;
            }
            let failed = match record.status {
                ServerStatus::Connected => false,
                ServerStatus::Error(_) => true,
                _ => return None,
            };
            (attempt, failed)
        };
        if !failed
            && self
                .inner
                .manager
                .try_lock()
                .ok()?
                .connected_server(&McpServerId::new(name))
                .is_some_and(|handle| !handle.connection().is_transport_closed())
        {
            return None;
        }
        Some((name.clone(), attempt))
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, clippy::disallowed_macros)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn slow_batch_does_not_reset_an_admitted_retry() {
        let previous = Attempt::completed(Duration::from_secs(16));
        tokio::time::advance(previous.delay).await;
        let delay = Attempt::next_delay(Some(previous));
        tokio::time::advance(Duration::from_secs(50)).await;
        let completed = Attempt::completed(delay);
        assert_eq!(completed.delay, Duration::from_secs(30));
        assert_eq!(completed.at.elapsed(), Duration::ZERO);
        assert_eq!(
            Attempt::next_delay(Some(previous)),
            Duration::from_millis(250)
        );
    }
}
