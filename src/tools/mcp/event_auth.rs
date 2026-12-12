//! Auth recovery for stateless HTTP Events requests. Core MCP calls use the SDK's
//! auth responder; Events have to renew through the same OAuth owner explicitly.
use super::*;
use rmcp::transport::auth::OAuthTokenResponse;
use zeroize::Zeroizing;

impl OAuthSessionTokens {
    pub(super) fn apply(&mut self, refreshed: auth::Refreshed) {
        let token = match refreshed {
            auth::Refreshed::Exchanged(token) => token,
            auth::Refreshed::FromStore(token) => {
                // A different process can sign into another account in the same
                // store. The only stored successor we can prove is ours is one
                // exchanged by this owner's stateless Events client.
                if !self
                    .event_token
                    .as_ref()
                    .is_some_and(|known| known.as_str() == token)
                {
                    let next = Arc::new(AtomicBool::new(true));
                    self.event_grant.store(false, Ordering::Release);
                    self.event_grant = next;
                }
                token
            }
        };
        self.applied = token;
        self.event_token = None;
    }

    pub(super) fn event_bearer(&self) -> &str {
        self.event_token
            .as_ref()
            .map_or(self.applied.as_str(), |token| token.as_str())
    }
}

impl McpRuntime {
    // Stateless Events do not need to reconnect the SDK transport. Serialize
    // exchanges on the OAuth manager, never on the server operation gate.
    // The caller revalidates the connection, owner and grant before retrying.
    pub(super) async fn renew_event_auth(
        &self,
        server: &str,
        expected: &Arc<OAuthSession>,
        grant: &Arc<AtomicBool>,
        rejected: &str,
    ) -> Result<(), String> {
        if !same_oauth_owner(
            self.inner.oauth_sessions.lock().await.get(server),
            Some(expected),
        ) {
            return Err("MCP Events authorization changed; subscribe again".into());
        }
        let owner = expected.clone();
        let grant = grant.clone();
        let rejected = Zeroizing::new(rejected.to_owned());
        let storage = self.inner.credential_storage.clone();
        // Once the exchange starts, cancellation must not abandon a rotating
        // refresh grant. This task owns no runtime or server gate.
        tokio::spawn(async move {
            tokio::time::timeout(
                CONNECT_TIMEOUT / 2,
                renew(&owner, &grant, &rejected, &storage),
            )
            .await
            .map_err(|_| "MCP Events credential renewal timed out".to_string())?
        })
        .await
        .map_err(|_| "MCP Events credential renewal task failed".to_string())?
    }
}

async fn renew(
    owner: &OAuthSession,
    grant: &Arc<AtomicBool>,
    rejected: &str,
    storage: &CredentialStorage,
) -> Result<(), String> {
    let manager = owner.manager.lock().await;
    {
        let tokens = owner.lock_tokens().map_err(|e| e.to_string())?;
        if !Arc::ptr_eq(&tokens.event_grant, grant) || tokens.pending.is_some() {
            return Err("MCP authorization changed".into());
        }
        if tokens.event_bearer() != rejected {
            return Ok(());
        }
    }
    // A tool can reserve a replay during the exchange. Publish its known
    // successor before releasing the manager to that replay's store lookup.
    let mut lease = BackendLease {
        manager,
        session: owner,
        armed: false,
    };
    let token = if let Some((url, config)) = &owner.machine {
        // Leave the ordinary SDK transport and its expiry paired.
        machine::authenticate(url, config).await?.0
    } else {
        let refresh = storage
            .lock_refresh()
            .await
            .map_err(|_| "could not lock MCP credential storage".to_string())?;
        owner.check_usable().map_err(|e| e.to_string())?;
        lease.armed = true;
        let result =
            credentials::with_lease(refresh, renew_bound_token(&mut lease.manager, rejected)).await;
        lease.armed = false;
        result?
    };
    let mut tokens = owner.lock_tokens().map_err(|e| e.to_string())?;
    if !Arc::ptr_eq(&tokens.event_grant, grant) || tokens.event_bearer() != rejected {
        return Err("MCP authorization changed".into());
    }
    tokens.event_token = Some(Arc::new(Zeroizing::new(token)));
    Ok(())
}

async fn renew_bound_token(
    manager: &mut AuthorizationManager,
    rejected: &str,
) -> Result<String, String> {
    let (_, current) = manager
        .get_credentials()
        .await
        .map_err(|_| "could not read MCP Events credentials".to_string())?;
    let current =
        current.ok_or_else(|| "MCP Events OAuth credentials are unavailable".to_string())?;
    if access_token(&current)?.as_str() != rejected {
        return Err("Stored MCP authorization changed; authorize and subscribe again".into());
    }
    let renewed = manager
        .refresh_token()
        .await
        .map_err(|_| "could not renew MCP Events OAuth credentials".to_string())?;
    Ok(access_token(&renewed)?.to_string())
}

fn access_token(response: &OAuthTokenResponse) -> Result<Zeroizing<String>, String> {
    // The pinned SDK exposes its token response but not oauth2::TokenResponse.
    // Inspect only the access token, with zeroized temporary serialized bytes.
    #[derive(Deserialize)]
    struct Access {
        access_token: String,
    }
    let invalid = || "invalid MCP Events OAuth credentials".to_string();
    let bytes = Zeroizing::new(serde_json::to_vec(response).map_err(|_| invalid())?);
    let access: Access = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
    Ok(Zeroizing::new(access.access_token))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::*;
    use rmcp::transport::auth::{CredentialStore, InMemoryCredentialStore, StoredCredentials};

    #[tokio::test]
    async fn stale_event_owner_cannot_renew_credentials() {
        let runtime = empty();
        let manager = AuthorizationManager::new("http://127.0.0.1:1/mcp")
            .await
            .unwrap();
        let owner = Arc::new(OAuthSession::new(manager, "stale".into()));
        let grant = owner.lock_tokens().unwrap().event_grant.clone();
        let error = runtime
            .renew_event_auth("gone", &owner, &grant, "stale")
            .await
            .unwrap_err();
        assert_eq!(error, "MCP Events authorization changed; subscribe again");
        owner.check_usable().unwrap();
    }

    #[tokio::test]
    async fn different_stored_access_token_is_not_refreshed_or_reused() {
        let issuer = "http://127.0.0.1:1";
        let mut manager = AuthorizationManager::new(&format!("{issuer}/mcp"))
            .await
            .unwrap();
        let metadata = serde_json::from_value(serde_json::json!({
            "authorization_endpoint": format!("{issuer}/authorize"),
            "token_endpoint": format!("{issuer}/token")
        }))
        .unwrap();
        manager.set_metadata(metadata);
        manager.configure_client_id("client").unwrap();
        let store = InMemoryCredentialStore::new();
        let response = serde_json::from_str(r#"{"access_token":"another-account","token_type":"Bearer","refresh_token":"different-grant"}"#).unwrap();
        store
            .save(StoredCredentials::new(
                "client".into(),
                Some(response),
                Vec::new(),
                None,
            ))
            .await
            .unwrap();
        manager.set_credential_store(store);
        let error = renew_bound_token(&mut manager, "old-account")
            .await
            .unwrap_err();
        assert_eq!(
            error,
            "Stored MCP authorization changed; authorize and subscribe again"
        );
        // Ordinary tools may adopt the different stored account. Both the
        // queued delivery and permission to resume the old cursor must expire.
        let owner = Arc::new(OAuthSession::new(manager, "old-account".into()));
        let grant = owner.lock_tokens().unwrap().event_grant.clone();
        let delivery = subscriptions::Delivery::for_grant(Some(grant.clone()));
        let refreshed = owner
            .opportunistic_refresh(&CredentialStorage::Memory)
            .await
            .unwrap();
        let OpportunisticRefresh::Apply { generation, .. } = refreshed else {
            panic!("missing replay")
        };
        owner.finish_replay(generation, true).unwrap();
        assert!(!delivery.is_live());
        let tokens = owner.lock_tokens().unwrap();
        assert!(!Arc::ptr_eq(&grant, &tokens.event_grant));
        assert_eq!(tokens.event_bearer(), "another-account");
    }
}
