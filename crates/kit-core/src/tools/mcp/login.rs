//! Bind the shared OAuth identity to runtime-local server registrations.
use super::*;
use credentials::{Authority, Claim, Lease};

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
            self.record.discovery_challenges = Some(admission::install(config, authority)?);
        }
        Ok(())
    }
}

pub(super) enum Reload {
    ConfigOnly,
    Discover,
    Search(String),
    Reset(String, AuthAction),
}

#[derive(Default)]
pub(super) struct Reset {
    pub retry: Option<tokio::task::JoinHandle<Result<(), String>>>,
    pub affected: Vec<String>,
    pub claim: Option<credentials::BrowserClaim>,
    pub fingerprint: Option<Vec<u8>>,
    pub hints: MetadataMap,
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
                    Ok(None) => authority.snapshot().await.is_ok_and(|active| {
                        active.is_none_or(|lease| lease.generation() != flow.login.generation())
                    }),
                    Err(_) => false,
                }
            } else if let Some(lease) = sessions
                .get(name)
                .and_then(|session| session.login.as_ref())
            {
                matches!(lease.valid().await, Ok(false))
            } else if let Some(record) = servers.get(name).filter(|record| {
                record.fingerprint == server.record.fingerprint
                    && !matches!(record.status, ServerStatus::Uninitialized)
            }) {
                authority.snapshot().await.is_ok_and(|active| {
                    active.as_ref().map(Lease::generation)
                        != record.attempted_login.as_ref().map(Lease::generation)
                })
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

#[cfg(test)]
#[allow(clippy::disallowed_macros, clippy::disallowed_methods)]
mod tests {
    use super::*;
    use rmcp::transport::auth::{CredentialStore, StoredCredentials};
    use serde_json::json;

    async fn fixture(private: bool) -> (tempfile::TempDir, refresh_tests::Peer, McpRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mcp.json");
        // The public resource probe needs a finite GET response, not the
        // legacy peer's open-ended SSE stream.
        let peer = refresh_tests::Peer::with_protocol(vec![], !private).await;
        let url = if private {
            peer.url.replace("/mcp", "/private")
        } else {
            peer.url.clone()
        };
        std::fs::write(
            &path,
            json!({"mcpServers":{"remote":{"url":url,"auth":{"type":"oauth","clientId":"kit-client"}}}})
                .to_string(),
        )
        .unwrap();
        let storage = CredentialStorage::Filesystem(dir.path().join("oauth"));
        let runtime = connect_with_initialization(Some(&path), &[], true, storage, false)
            .await
            .unwrap();
        (dir, peer, runtime)
    }

    async fn authority(runtime: &McpRuntime) -> Authority {
        runtime.inner.servers.read().await["remote"]
            .authority(&runtime.inner.credential_storage)
            .unwrap()
    }

    async fn claim(authority: &Authority) -> credentials::BrowserClaim {
        let Claim::Owned(claim) = authority.claim(credentials::Intent::Replace).await.unwrap()
        else {
            panic!("expected a new login claim");
        };
        claim
    }

    fn credentials(received_at: Option<u64>) -> StoredCredentials {
        StoredCredentials::new(
            "kit-client".into(),
            Some(
                serde_json::from_value(json!({
                    "access_token":"test-login", "token_type":"Bearer", "expires_in":3600
                }))
                .unwrap(),
            ),
            vec![],
            received_at,
        )
    }

    #[tokio::test]
    async fn discovery_attaches_shared_login_to_anonymous_connection() {
        let (_dir, _peer, runtime) = fixture(false).await;
        let claim = claim(&authority(&runtime).await).await;
        runtime.search("remote").await.unwrap();
        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::Connected
        ));
        assert!(
            !runtime
                .inner
                .oauth_sessions
                .lock()
                .await
                .contains_key("remote")
        );

        claim.commit(credentials(None)).await.unwrap();
        runtime.search("remote").await.unwrap();
        if let ServerStatus::Error(error) = &runtime.inner.servers.read().await["remote"].status {
            panic!("shared login failed: {error}");
        }
        let sessions = runtime.inner.oauth_sessions.lock().await;
        assert_eq!(
            sessions["remote"].login.as_ref().unwrap().generation(),
            claim.generation()
        );
    }

    #[tokio::test]
    async fn healthy_login_remains_authenticated_during_external_scope_upgrade() {
        let (_dir, _peer, runtime) = fixture(true).await;
        let authority = authority(&runtime).await;
        let active = claim(&authority).await;
        active.commit(credentials(None)).await.unwrap();
        runtime.search("remote").await.unwrap();
        let Claim::Owned(upgrade) = authority
            .claim(credentials::Intent::Challenge(Some(&active)))
            .await
            .unwrap()
        else {
            panic!("expected an upgrade claim");
        };
        let result = runtime
            .authorize("remote", "test".into(), AuthAction::Authenticate)
            .await
            .unwrap();
        assert_eq!(result["status"], "authenticated");
        assert!(upgrade.remaining().await.is_ok());
    }

    #[tokio::test]
    async fn discovery_does_not_reattempt_an_unchanged_unusable_grant() {
        let (_dir, _peer, runtime) = fixture(true).await;
        let authority = authority(&runtime).await;
        let rejected = claim(&authority).await;
        // An expired grant with no refresh token requires sign-in but is still active.
        rejected.commit(credentials(Some(0))).await.unwrap();
        runtime.search("remote").await.unwrap();
        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::AuthenticationRequired
        ));

        // If discovery retried the same generation, this write would now let
        // it connect. An actual new generation is what triggers restoration.
        rejected.save(credentials(None)).await.unwrap();
        runtime.search("remote").await.unwrap();
        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::AuthenticationRequired
        ));
        let replacement = claim(&authority).await;
        replacement.commit(credentials(None)).await.unwrap();
        runtime.search("remote").await.unwrap();
        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::Connected
        ));
    }

    #[tokio::test]
    async fn authenticate_rechecks_shared_login_after_in_flight_initialization() {
        let (_dir, peer, runtime) = fixture(true).await;
        let authority = authority(&runtime).await;
        let (release, started) = peer.block_next().await;
        runtime.spawn_eager_initialization();
        // Startup has read the empty store but hasn't published the 401.
        tokio::time::timeout(CONNECT_TIMEOUT, started)
            .await
            .expect("startup did not reach the private endpoint")
            .unwrap();
        let login = claim(&authority).await;
        login.commit(credentials(None)).await.unwrap();

        let mut auth =
            std::pin::pin!(runtime.authorize("remote", "test".into(), AuthAction::Authenticate));
        assert!(futures_util::poll!(auth.as_mut()).is_pending());
        // Drain any reload admitted by authorize before startup finishes.
        runtime.reload_config().await.unwrap();
        release.send(()).unwrap();
        assert_eq!(auth.await.unwrap()["status"], "authenticated");
    }

    #[tokio::test]
    async fn first_authenticate_recovers_after_restore_retires_old_issuer() {
        let (_dir, _peer, runtime) = fixture(true).await;
        let claim = claim(&authority(&runtime).await).await;
        claim
            .commit(credentials(None).with_issuer(Some("https://previous.example".into())))
            .await
            .unwrap();

        let result = runtime
            .authorize("remote", "test".into(), AuthAction::Authenticate)
            .await
            .unwrap();
        assert_eq!(result["status"], "pending");
        assert!(result["url"].is_string());
    }
}
