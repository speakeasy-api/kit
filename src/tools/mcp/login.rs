//! Bind the shared OAuth identity to runtime-local server registrations.
use super::*;
use credentials::{Authority, Claim};

impl ServerRecord {
    pub(super) fn authority(&self, storage: &CredentialStorage) -> Option<Authority> {
        let (url, config) = self.interactive_oauth("").ok()?;
        auth::authority(url, &config, storage).ok()
    }
}

impl PreparedServer {
    pub(super) fn guard_transport(&mut self, storage: &CredentialStorage) -> Result<(), String> {
        if let McpTransportBinding::StreamableHttp(config) = &mut self.config.transport
            && let Some(authority) = self.record.authority(storage)
        {
            admission::install(config, authority)?;
        }
        Ok(())
    }
}

pub(super) enum Reload {
    ConfigOnly,
    Discover,
    Reset(String, AuthAction),
}

#[derive(Default)]
pub(super) struct Reset {
    pub affected: Vec<String>,
    pub claim: Option<credentials::BrowserClaim>,
    pub fingerprint: Vec<u8>,
}

impl McpRuntime {
    // Discovery retires old connections. Admission separately checks the login
    // at the HTTP boundary, including retries between discovery calls.
    pub(super) async fn stale_logins(&self, prepared: &PreparedServers) -> BTreeSet<String> {
        let pending = self.inner.pending.lock().await.clone();
        let sessions = self.inner.oauth_sessions.lock().await.clone();
        let servers = self.inner.servers.read().await.clone();
        let mut stale = BTreeSet::new();
        for (name, server) in prepared {
            let Some(authority) = server.record.authority(&self.inner.credential_storage) else {
                continue;
            };
            let invalid = if let Some(flow) = pending.get(name) {
                // A successful exchange publishes the active generation before
                // the callback worker installs its connection.
                match authority.pending().await {
                    Ok(Some((id, _))) => id != flow.login.generation(),
                    Ok(None) => authority.active().await.is_ok_and(|active| {
                        active.is_none_or(|lease| lease.generation() != flow.login.generation())
                    }),
                    Err(_) => false,
                }
            } else if let Some(lease) = sessions
                .get(name)
                .and_then(|session| session.login.as_ref())
            {
                matches!(lease.valid().await, Ok(false))
            } else if servers
                .get(name)
                .is_some_and(|r| matches!(r.status, ServerStatus::AuthenticationRequired))
            {
                matches!(authority.active().await, Ok(Some(_)))
            } else {
                false
            };
            if invalid {
                stale.insert(name.clone());
            }
        }
        stale
    }
}

pub(super) fn aliases(
    prepared: &PreparedServers,
    storage: &CredentialStorage,
    name: &str,
) -> Result<(Authority, Vec<String>), String> {
    let server = prepared
        .get(name)
        .ok_or_else(|| format!("unknown MCP server: {name}"))?;
    let (url, config) = server.record.interactive_oauth(name)?;
    let authority = auth::authority(url, &config, storage)?;
    let affected = prepared
        .iter()
        .filter(|(_, server)| {
            server
                .record
                .authority(storage)
                .is_some_and(|candidate| candidate.identity() == authority.identity())
        })
        .map(|(name, _)| name.clone())
        .collect();
    Ok((authority, affected))
}

pub(super) fn external_pending(name: &str, seconds: u64) -> Value {
    Value::Object(Map::from_iter([
        ("server".into(), Value::from(name)),
        ("status".into(), Value::from("pending")),
        ("owned_by_current_runtime".into(), Value::from(false)),
        ("expires_in_seconds".into(), Value::from(seconds)),
    ]))
}

pub(super) async fn reset(
    authority: Authority,
    action: AuthAction,
) -> Result<Option<credentials::BrowserClaim>, String> {
    if action == AuthAction::Clear {
        authority.clear().await?;
        return Ok(None);
    }
    match authority.claim(credentials::Intent::Replace).await? {
        Claim::Owned(lease) => Ok(Some(lease)),
        Claim::Pending(_) => Err("could not replace pending MCP login".into()),
    }
}
