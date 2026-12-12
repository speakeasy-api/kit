//! Auth recovery for stateless HTTP Events requests. Core MCP calls use the SDK's
//! auth responder; Events have to renew through the same OAuth owner explicitly.
use super::*;
use rmcp::transport::auth::OAuthTokenResponse;
use zeroize::Zeroizing;

impl McpRuntime {
    pub(super) async fn renew_event_auth(
        &self,
        server: &str,
        expected: &Arc<OAuthSession>,
        epoch: u64,
    ) -> Result<(), String> {
        let runtime = self.clone();
        let server = server.to_owned();
        let expected = Arc::clone(expected);
        // Unsubscribing cancels the poll, not a credential transition it already
        // started. Complete or isolate the owner even if the caller goes away.
        tokio::spawn(async move {
            runtime
                .renew_event_auth_owned(&server, &expected, epoch)
                .await
        })
        .await
        .map_err(|_| "MCP Events credential renewal task failed".to_string())?
    }

    async fn renew_event_auth_owned(
        &self,
        server: &str,
        expected: &Arc<OAuthSession>,
        epoch: u64,
    ) -> Result<(), String> {
        // Serializes renewal with tool auth replay, explicit authorization,
        // server replacement, and other Events requests trying to renew.
        let gate = self.operation_gate(server).await;
        let _operation = tokio::time::timeout(CONNECT_TIMEOUT, gate.write())
            .await
            .map_err(|_| "timed out waiting to renew MCP Events credentials".to_string())?;
        self.ensure_healthy()?;
        if !same_oauth_owner(
            self.inner.oauth_sessions.lock().await.get(server),
            Some(expected),
        ) {
            return Err("MCP Events authorization changed; subscribe again".into());
        }
        let record = self
            .inner
            .servers
            .read()
            .await
            .get(server)
            .filter(|record| {
                matches!(record.status, ServerStatus::Connected) && !record.static_authorization
            })
            .cloned()
            .ok_or_else(|| {
                "MCP Events server is not connected with renewable credentials".to_string()
            })?;
        let connection = self
            .inner
            .manager
            .lock()
            .await
            .connected_server(&McpServerId::new(server))
            .map(|handle| handle.connection())
            .ok_or_else(|| "MCP Events connection changed; subscribe again".to_string())?;
        let rejected = {
            let tokens = expected.lock_tokens().map_err(|error| error.to_string())?;
            if tokens.pending.is_some() {
                return Err("MCP authentication replay has not settled".into());
            }
            if connection.connection_epoch() != epoch {
                // Another operation already refreshed this owner while we waited.
                // The caller must still confirm the connection and owner before reuse.
                return Ok(());
            }
            Zeroizing::new(tokens.applied.clone())
        };

        let token = {
            let manager = expected.manager.lock().await;
            expected.check_usable().map_err(|error| error.to_string())?;
            let mut backend = BackendLease {
                manager,
                session: expected,
                armed: true,
            };
            let result = if expected.machine.is_some() {
                expected
                    .refresh_backend(
                        &mut backend.manager,
                        &self.inner.credential_storage,
                        &rejected,
                    )
                    .await
                    .map_err(|_| "could not renew MCP Events machine credentials".to_string())
            } else {
                // Do not silently adopt an unrelated token from a shared store.
                // As in auth::refresh, hold the process/store refresh lock around
                // inspecting credentials and exchanging the refresh grant.
                renew_bound_token(
                    &mut backend.manager,
                    &self.inner.credential_storage,
                    &rejected,
                )
                .await
            };
            backend.complete();
            result?
        };
        let publication = match self
            .apply_credentials(server, connect_auth_request(server), token.clone())
            .await
        {
            Ok(publication) => publication,
            Err(_) => {
                // The SDK can change its credential slot before reconnect fails.
                // A mismatched transport and local token must not be reused.
                expected.isolate();
                return Err("could not apply renewed MCP Events credentials".into());
            }
        };
        self.commit_auth_state(
            server,
            &record.fingerprint,
            Some(expected),
            Some(None),
            ServerStatus::Connected,
            None,
        )
        .await?;
        expected
            .lock_tokens()
            .map_err(|error| error.to_string())?
            .applied = token;
        publication.complete();
        Ok(())
    }
}

async fn renew_bound_token(
    manager: &mut AuthorizationManager,
    storage: &CredentialStorage,
    rejected: &str,
) -> Result<String, String> {
    let _refresh = storage
        .lock_refresh()
        .await
        .map_err(|_| "could not lock MCP Events credential storage".to_string())?;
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
        let error = runtime
            .renew_event_auth("gone", &owner, 0)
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
        let error = renew_bound_token(&mut manager, &CredentialStorage::Memory, "old-account")
            .await
            .unwrap_err();
        assert_eq!(
            error,
            "Stored MCP authorization changed; authorize and subscribe again"
        );
    }
}
