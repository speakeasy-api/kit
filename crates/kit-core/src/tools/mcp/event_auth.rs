//! Auth recovery for stateless HTTP Events requests. Core MCP calls use the SDK's
//! auth responder; Events have to renew through the same OAuth owner explicitly.
use super::*;
use event_wire::Failure;
use zeroize::Zeroizing;

impl OAuthSessionTokens {
    pub(super) fn event_bearer(&self) -> &str {
        self.event_token
            .as_ref()
            .map_or(self.applied.as_str(), |token| token.as_str())
    }
}

impl McpRuntime {
    // Stateless Events do not need to reconnect the SDK transport. Serialize
    // exchanges on the OAuth manager, never on the server operation gate.
    // The caller revalidates the connection and OAuth session before retrying.
    pub(super) async fn renew_event_auth(
        &self,
        server: &str,
        expected: &Arc<OAuthSession>,
        rejected: &str,
    ) -> Result<(), Failure> {
        if !same_oauth_owner(
            self.inner.oauth_sessions.lock().await.get(server),
            Some(expected),
        ) {
            return Err(Failure::Auth);
        }
        let owner = expected.clone();
        let rejected = Zeroizing::new(rejected.to_owned());
        let storage = self.inner.credential_storage.clone();
        // Once the exchange starts, cancellation must not abandon a rotating
        // refresh grant. This task owns no runtime or server gate.
        tokio::spawn(async move {
            tokio::time::timeout(CONNECT_TIMEOUT / 2, renew(&owner, &rejected, &storage))
                .await
                .map_err(|_| Failure::Auth)?
        })
        .await
        .map_err(|_| Failure::Auth)?
    }
}

async fn renew(
    owner: &OAuthSession,
    rejected: &str,
    storage: &CredentialStorage,
) -> Result<(), Failure> {
    // Another refresh already owns this session. Let the poller back off
    // rather than spending its renewal deadline waiting for the manager.
    let manager = owner.manager.try_lock().map_err(|_| Failure::Retry)?;
    {
        let tokens = owner.lock_tokens().map_err(|_| Failure::Auth)?;
        if tokens.pending.is_some() {
            // A tool is publishing refreshed credentials for this same session.
            return Err(Failure::Retry);
        }
        if tokens.event_bearer() != rejected {
            return Ok(());
        }
    }
    // Keep the manager until the Events token is published. A concurrent
    // tool replay can then pick up the same rotation via normal SDK refresh.
    let mut lease = BackendLease {
        manager,
        session: owner,
        armed: true,
    };
    let result = if let Some((url, config)) = &owner.machine {
        // Leave the SDK transport and its expiry paired.
        machine::authenticate(url, config)
            .await
            .map(|(token, _)| token)
            .map_err(|_| Failure::Auth)
    } else {
        auth::refresh(&mut lease.manager, storage, rejected)
            .await
            .map_err(|_| Failure::Auth)
    };
    lease.armed = false;
    let token = result?;
    let mut tokens = owner.lock_tokens().map_err(|_| Failure::Auth)?;
    if tokens.event_bearer() == rejected {
        tokens.event_token = Some(Zeroizing::new(token));
    }
    Ok(())
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stale_event_owner_cannot_renew_credentials() {
        let runtime = empty();
        let manager = AuthorizationManager::new("http://127.0.0.1:1/mcp")
            .await
            .unwrap();
        let owner = Arc::new(OAuthSession::new(manager, "stale".into()));
        let error = runtime
            .renew_event_auth("gone", &owner, "stale")
            .await
            .unwrap_err();
        assert!(matches!(error, Failure::Auth));
        owner.check_usable().unwrap();
    }
}
