//! Repair a dead stdio peer at the next discovery boundary. Never replay an
//! operation: a lost connection does not tell us whether a tool already ran.
use super::{McpRuntime, McpServerId, PreparedServers, ServerStatus};
use std::{collections::BTreeSet, time::Duration};
use tokio::time::Instant;

#[derive(Clone, Copy)]
pub(super) struct Attempt {
    at: Instant,
    delay: Duration,
}

impl Attempt {
    pub(super) fn next(previous: Option<Self>) -> Self {
        let delay = match previous {
            Some(last) if last.at.elapsed() < Duration::from_secs(60) => {
                (last.delay * 2).min(Duration::from_secs(30))
            }
            _ => Duration::from_millis(250),
        };
        Self {
            at: Instant::now(),
            delay,
        }
    }
}

impl McpRuntime {
    // Only called by the serialized reload owner. A changed configuration
    // starts clean; an unchanged retry uses the normal operation gates,
    // unregister/retire path and initialization serialization. No probes or
    // child processes are scheduled while there is no demand.
    pub(super) async fn retry_stdio(
        &self,
        prepared: &mut PreparedServers,
        changed: &mut BTreeSet<String>,
    ) {
        let candidates = {
            let servers = self.inner.servers.read().await;
            servers
                .iter()
                .filter_map(|(name, record)| {
                    let attempt = record.stdio_attempt?;
                    if record.url.is_some()
                        || changed.contains(name)
                        || attempt.at.elapsed() < attempt.delay
                    {
                        return None;
                    }
                    let failed = match record.status {
                        ServerStatus::Connected => false,
                        ServerStatus::Error(_) => true,
                        _ => return None,
                    };
                    Some((name.clone(), attempt, failed))
                })
                .collect::<Vec<_>>()
        };
        if candidates.is_empty() {
            return;
        }
        let manager = self.inner.manager.lock().await;
        for (name, attempt, failed) in candidates {
            if !failed
                && manager
                    .connected_server(&McpServerId::new(&name))
                    .is_some_and(|handle| !handle.connection().is_transport_closed())
            {
                continue;
            }
            if let Some(server) = prepared.get_mut(&name) {
                server.record.stdio_attempt = Some(attempt);
                changed.insert(name);
            }
        }
    }
}
