use std::time::Duration;

use rmcp::transport::auth::{
    AuthError, AuthorizationManager, AuthorizationRequest, AuthorizationSession, OAuthClientConfig,
};
use serde::Deserialize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

use super::CredentialStorage;

/// Discovery inputs, not an authorization grant or a replayable operation.
/// Owned by a configuration-scoped ServerRecord; every use still goes through
/// rmcp discovery, including resource/issuer validation. Never persist credentials,
/// transient OAuth errors, request IDs, or replay leases here.
#[derive(Clone, Default)]
pub(super) struct DiscoveryHints {
    metadata: Option<url::Url>,
    scopes: std::collections::BTreeSet<String>,
}

impl DiscoveryHints {
    pub(super) fn is_empty(&self) -> bool {
        self.metadata.is_none() && self.scopes.is_empty()
    }

    pub(super) fn merge(&self, resource: &str, challenge: &super::MetadataMap) -> Self {
        let Ok(base) = url::Url::parse(resource) else {
            return Self::default();
        };
        let parsed = rmcp::transport::auth::WWWAuthenticateParams::parse(
            challenge
                .get("www_authenticate")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(""),
            &base,
        );
        // A new explicit discovery location supersedes the old security context.
        // Even two documents on one origin can name unrelated issuers/resources.
        let compatible = parsed
            .resource_metadata_url
            .as_ref()
            .is_none_or(|fresh| self.metadata.as_ref().is_some_and(|prior| fresh == prior));
        let mut scopes = if compatible {
            self.scopes.clone()
        } else {
            Default::default()
        };
        for scope in [
            parsed.scope.as_deref(),
            challenge
                .get("required_scope")
                .and_then(serde_json::Value::as_str),
        ]
        .into_iter()
        .flatten()
        {
            scopes.extend(scope.split_whitespace().map(str::to_owned));
        }
        Self {
            metadata: parsed
                .resource_metadata_url
                .or_else(|| self.metadata.clone()),
            scopes,
        }
    }

    pub(super) fn apply(&self, challenge: &mut super::MetadataMap) {
        if let Some(metadata) = &self.metadata {
            // Serialize only the parsed metadata parameter; scope is passed
            // separately to rmcp, never splice unparsed header fragments.
            challenge.insert(
                "www_authenticate".into(),
                serde_json::Value::String(format!(r#"Bearer resource_metadata="{metadata}""#)),
            );
        }
        if !self.scopes.is_empty() {
            challenge.insert(
                "required_scope".into(),
                serde_json::Value::String(
                    self.scopes.iter().cloned().collect::<Vec<_>>().join(" "),
                ),
            );
        }
    }
}

pub const FLOW_TIMEOUT: Duration = Duration::from_secs(10 * 60);
/// Kit's published client ID metadata document. Servers that accept URL
/// client IDs read Kit's name, site and logo from it; the others fall back
/// to dynamic registration.
const CLIENT_METADATA_URL: &str = "https://kitagent.dev/oauth/client.json";
const MAX_CALLBACK_BYTES: usize = 16 * 1024;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InteractiveConfig {
    #[serde(rename = "clientId")]
    client_id: Option<String>,
    #[serde(rename = "clientMetadataUrl")]
    client_metadata_url: Option<String>,
    /// Registers dynamically instead of offering a client metadata
    /// document, for issuers that advertise both but cannot fetch one.
    #[serde(rename = "dynamicRegistration", default)]
    dynamic_registration: bool,
    #[serde(default)]
    scopes: Vec<String>,
}

impl InteractiveConfig {
    /// Rejects options that contradict each other.
    fn validate(&self) -> Result<(), String> {
        if self.dynamic_registration && self.client_metadata_url.is_some() {
            return Err("`dynamicRegistration` and `clientMetadataUrl` cannot be combined".into());
        }
        // A pre-registered client is never registered, so the flag would
        // do nothing.
        if self.dynamic_registration && self.client_id.is_some() {
            return Err("`dynamicRegistration` and `clientId` cannot be combined".into());
        }
        Ok(())
    }

    /// The client metadata document offered during registration, if any.
    fn metadata_url(&self) -> Option<&str> {
        if self.dynamic_registration {
            return None;
        }
        Some(
            self.client_metadata_url
                .as_deref()
                .unwrap_or(CLIENT_METADATA_URL),
        )
    }
}

#[derive(Clone, Deserialize)]
#[serde(tag = "type")]
pub enum Config {
    #[serde(rename = "oauth")]
    Oauth(InteractiveConfig),
    #[serde(rename = "client_credentials")]
    Machine(super::machine::Config),
    #[serde(rename = "workload_identity")]
    Workload(crate::workload_auth::Config),
}

impl Default for Config {
    fn default() -> Self {
        Self::Oauth(InteractiveConfig {
            client_id: None,
            client_metadata_url: None,
            dynamic_registration: false,
            scopes: Vec::new(),
        })
    }
}

impl Config {
    pub fn machine(&self) -> Option<&super::machine::Config> {
        match self {
            Self::Machine(config) => Some(config),
            Self::Oauth(_) | Self::Workload(_) => None,
        }
    }
    pub fn workload(&self) -> Option<&crate::workload_auth::Config> {
        match self {
            Self::Workload(config) => Some(config),
            _ => None,
        }
    }

    fn interactive(&self) -> Result<&InteractiveConfig, String> {
        match self {
            Self::Oauth(config) => config.validate().map(|()| config),
            Self::Machine(_) | Self::Workload(_) => {
                Err("machine MCP authentication does not support interactive authorization".into())
            }
        }
    }
}

pub struct PendingAuthorization {
    pub url: String,
    listener: TcpListener,
    session: AuthorizationSession,
}

pub async fn begin(
    resource_url: &str,
    config: &Config,
    credential_storage: &CredentialStorage,
    required_scope: Option<&str>,
    www_authenticate: Option<&str>,
) -> Result<PendingAuthorization, String> {
    config.interactive()?;
    let mut manager = super::credentials::with_refresh_lock(credential_storage, async {
        migrate_credentials(resource_url, config.interactive()?, credential_storage).await?;
        manager(resource_url, config.interactive()?, credential_storage).await
    })
    .await
    .map_err(|error| error.to_string())??;
    let config = config.interactive()?;
    let metadata = manager
        .resolve_metadata_from_challenge(www_authenticate)
        .await
        .map_err(|error| format!("OAuth discovery failed: {error}"))?;
    manager.set_metadata(metadata.metadata);
    if config.client_id.is_some() {
        manager
            .initialize_from_store()
            .await
            .map_err(|error| format!("could not restore OAuth client: {error}"))?;
    }

    let defaults = config.scopes.iter().map(String::as_str).collect::<Vec<_>>();
    let scopes = manager.select_scopes(required_scope, &defaults);
    let scope_refs = scopes.iter().map(String::as_str).collect::<Vec<_>>();
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|error| format!("could not bind OAuth callback: {error}"))?;
    let redirect_uri = format!(
        "http://{}/callback",
        listener
            .local_addr()
            .map_err(|error| format!("could not inspect OAuth callback: {error}"))?
    );

    let session = if let Some(client_id) = config.client_id.as_deref() {
        manager
            .configure_client(
                OAuthClientConfig::new(client_id, &redirect_uri).with_scopes(scopes.clone()),
            )
            .map_err(|error| format!("OAuth client configuration failed: {error}"))?;
        let url = manager
            .get_authorization_url(&scope_refs)
            .await
            .map_err(|error| format!("could not create OAuth URL: {error}"))?;
        AuthorizationSession::for_scope_upgrade(manager, url, &redirect_uri)
    } else {
        let mut request = AuthorizationRequest::new(&redirect_uri)
            .with_scopes(scopes)
            .with_client_name("Kit");
        if let Some(url) = config.metadata_url() {
            request = request.with_client_metadata_url(url);
        }
        AuthorizationSession::new(manager, request)
            .await
            .map_err(|(_, error)| format!("OAuth client registration failed: {error}"))?
    };
    Ok(PendingAuthorization {
        url: session.get_authorization_url().to_string(),
        listener,
        session,
    })
}

/// Forget interactive OAuth credentials, fencing managers and pending callbacks.
/// Identical URL/config identities intentionally share credentials, even across server names.
/// Machine and workload authentication do not persist interactive credentials.
/// Returns observed removal and durability separately, preserving removal on barrier failure.
pub async fn clear(
    resource_url: &str,
    config: &Config,
    credential_storage: &CredentialStorage,
) -> Result<(bool, Result<(), String>), String> {
    let Config::Oauth(config) = config else {
        return Ok((false, Ok(())));
    };
    config.validate()?;
    // The legacy key omits scopes and can belong to another configured server.
    // Preserve it; the epoch tombstone prevents this identity from reimporting it.
    super::credentials::invalidate(
        credential_storage,
        &credential_identity(resource_url, config)?,
    )
    .await
    .map(|(removed, durability)| {
        (
            removed,
            durability.map_err(|error| format!("could not clear OAuth credentials: {error}")),
        )
    })
    .map_err(|error| format!("could not clear OAuth credentials: {error}"))
}

/// Check the callback token against the persisted generation and current token.
/// This is a point-in-time check, not a lease: callers must still serialize local
/// publication against reset. It must not be used for machine/workload managers.
pub async fn validate(
    manager: &mut AuthorizationManager,
    expected_token: &str,
) -> Result<(), String> {
    match manager.initialize_from_store().await {
        Ok(true) => {}
        Ok(false) | Err(AuthError::AuthorizationRequired) => {
            return Err("OAuth authorization was cleared; sign in again".into());
        }
        Err(error) => return Err(format!("could not validate OAuth authorization: {error}")),
    }
    // Loading the epoch alone does not detect another writer rotating tokens
    // without clearing the login. Read the current credentials without allowing
    // get_access_token to refresh over the network while backend admission is held.
    let (_, token) = manager
        .get_credentials()
        .await
        .map_err(|error| format!("could not validate OAuth credentials: {error}"))?;
    let token = serde_json::to_value(token)
        .map_err(|error| format!("could not inspect OAuth credentials: {error}"))?;
    if token["access_token"].as_str() != Some(expected_token) {
        return Err("OAuth authorization changed before admission; sign in again".into());
    }
    Ok(())
}

/// Server names are not part of the persisted interactive credential identity.
/// Use this before resetting one alias while other configured aliases still exist.
pub(super) fn interactive_identity(resource_url: &str, config: &Config) -> Result<String, String> {
    let Config::Oauth(config) = config else {
        return Err("credential identity requires interactive OAuth".into());
    };
    config.validate()?;
    credential_identity(resource_url, config)
}

#[cfg(test)]
fn same_identity(
    resource_url: &str,
    config: &Config,
    other_resource_url: &str,
    other_config: &Config,
) -> Result<bool, String> {
    Ok(interactive_identity(resource_url, config)?
        == interactive_identity(other_resource_url, other_config)?)
}

pub(super) async fn credential_snapshot(
    resource_url: &str,
    config: &Config,
    storage: &CredentialStorage,
) -> Result<super::credentials::Snapshot, String> {
    super::credentials::snapshot(
        storage,
        &credential_identity(resource_url, config.interactive()?)?,
    )
    .await
    .map_err(|error| error.to_string())
}

/// Advisory presence check for staging interactive aliases. Restore remains the
/// authoritative check because a login or logout may intervene after this read.
pub(super) async fn has_restorable_credentials(
    resource_url: &str,
    config: &Config,
    storage: &CredentialStorage,
) -> Result<bool, String> {
    let config = config.interactive()?;
    if !storage.is_persistent() {
        return Ok(false);
    }
    let legacy =
        (!config.dynamic_registration).then(|| legacy_credential_identity(resource_url, config));
    super::credentials::has_restorable_credentials(
        storage,
        &credential_identity(resource_url, config)?,
        legacy.as_deref(),
    )
    .await
    .map_err(|error| format!("could not inspect OAuth credentials: {error}"))
}

pub(super) enum RestoreAdmission<T> {
    PreparationNeeded,
    Restored(Option<T>),
}

/// Admit a group restore only after its independent alias owners are prepared.
/// Recheck a stale presence hint in the same transaction as restore, without
/// migrating or refreshing credentials while discovery is still outstanding.
pub(super) async fn restore_prepared(
    resource_url: &str,
    config: &Config,
    storage: &CredentialStorage,
    prepared: bool,
) -> Result<RestoreAdmission<(String, AuthorizationManager)>, String> {
    super::credentials::with_refresh_lock(storage, async {
        if !prepared {
            return Ok(
                if has_restorable_credentials(resource_url, config, storage).await? {
                    RestoreAdmission::PreparationNeeded
                } else {
                    RestoreAdmission::Restored(None)
                },
            );
        }
        restore(resource_url, config, storage)
            .await
            .map(RestoreAdmission::Restored)
    })
    .await
    .map_err(|error| error.to_string())?
}

pub async fn restore(
    resource_url: &str,
    config: &Config,
    credential_storage: &CredentialStorage,
) -> Result<Option<(String, AuthorizationManager)>, String> {
    if config.workload().is_some() {
        // Workload acquisition belongs to the HTTP client, never the credential store.
        return Ok(None);
    }
    if let Some(machine) = config.machine() {
        return super::machine::authenticate(resource_url, machine)
            .await
            .map(|acquired| Some((acquired.token, acquired.manager)));
    }
    config.interactive()?;
    if !credential_storage.is_persistent() {
        return Ok(None);
    }
    super::credentials::with_refresh_lock(credential_storage, async {
        migrate_credentials(resource_url, config.interactive()?, credential_storage).await?;
        let mut manager = manager(resource_url, config.interactive()?, credential_storage).await?;
        if !manager
            .initialize_from_store()
            .await
            .map_err(|error| format!("could not restore OAuth credentials: {error}"))?
        {
            return Ok(None);
        }
        match manager.get_access_token().await {
            Ok(token) => Ok(Some((token, manager))),
            Err(AuthError::AuthorizationRequired | AuthError::TokenRefreshRejected(_)) => Ok(None),
            Err(error) => Err(format!("could not restore OAuth access token: {error}")),
        }
    })
    .await
    .map_err(|error| error.to_string())?
}

pub(super) struct PreparedRestoredManager(AuthorizationManager);

/// Discover an alias manager without attaching persisted credentials or owning
/// their transaction. Peer-controlled discovery must not block unrelated identities.
pub(super) async fn prepare_restored_manager(
    resource_url: &str,
) -> Result<PreparedRestoredManager, String> {
    let mut manager = AuthorizationManager::new(resource_url)
        .await
        .map_err(|error| format!("OAuth setup failed: {error}"))?;
    let resolution = manager
        .resolve_metadata()
        .await
        .map_err(|error| format!("could not discover OAuth metadata: {error}"))?;
    manager.set_metadata(resolution.metadata);
    Ok(PreparedRestoredManager(manager))
}

/// Attach an independently prepared alias to the group's restored credentials.
/// The caller rechecks the representative snapshot under the same transaction
/// before this captures the store epoch. Cached metadata keeps validation free
/// of discovery; never call get_access_token here and proactively refresh again.
pub(super) async fn load_restored_manager(
    prepared: PreparedRestoredManager,
    resource_url: &str,
    config: &Config,
    credential_storage: &CredentialStorage,
    expected_token: &str,
) -> Result<AuthorizationManager, String> {
    let PreparedRestoredManager(mut manager) = prepared;
    super::credentials::with_refresh_lock(credential_storage, async {
        super::credentials::configure(
            credential_storage,
            &mut manager,
            &credential_identity(resource_url, config.interactive()?)?,
        )
        .await
        .map_err(|error| format!("could not configure OAuth credentials: {error}"))?;
        validate(&mut manager, expected_token).await?;
        Ok(manager)
    })
    .await
    .map_err(|error| error.to_string())?
}

pub async fn refresh(
    manager: &mut AuthorizationManager,
    credential_storage: &CredentialStorage,
    rejected_access_token: &str,
) -> Result<String, AuthError> {
    super::credentials::with_refresh_lock(credential_storage, async {
        if !manager.initialize_from_store().await? {
            return Err(AuthError::AuthorizationRequired);
        }
        let current_access_token = manager.get_access_token().await?;
        if current_access_token != rejected_access_token {
            return Ok(current_access_token);
        }
        manager.refresh_token().await?;
        manager.get_access_token().await
    })
    .await?
}

async fn manager(
    resource_url: &str,
    config: &InteractiveConfig,
    credential_storage: &CredentialStorage,
) -> Result<AuthorizationManager, String> {
    let mut manager = AuthorizationManager::new(resource_url)
        .await
        .map_err(|error| format!("OAuth setup failed: {error}"))?;
    super::credentials::configure(
        credential_storage,
        &mut manager,
        &credential_identity(resource_url, config)?,
    )
    .await
    .map_err(|error| format!("could not configure OAuth credentials: {error}"))?;
    Ok(manager)
}

async fn migrate_credentials(
    resource_url: &str,
    config: &InteractiveConfig,
    credential_storage: &CredentialStorage,
) -> Result<(), String> {
    // Credentials saved before scopes were part of the key are shared by
    // both modes' older key; they belong to the default mode. Opting out
    // only uses credentials saved under its own key.
    if config.dynamic_registration {
        return Ok(());
    }
    super::credentials::migrate_legacy(
        credential_storage,
        &legacy_credential_identity(resource_url, config),
        &credential_identity(resource_url, config)?,
    )
    .await
    .map_err(|error| format!("could not migrate OAuth credentials: {error}"))
}

fn legacy_credential_identity(resource_url: &str, config: &InteractiveConfig) -> String {
    format!(
        "{resource_url}\0{}\0{}",
        config.client_id.as_deref().unwrap_or_default(),
        config.client_metadata_url.as_deref().unwrap_or_default()
    )
}

fn credential_identity(resource_url: &str, config: &InteractiveConfig) -> Result<String, String> {
    let identity = format!(
        "{resource_url}\0{}\0{}\0{}",
        config.client_id.as_deref().unwrap_or_default(),
        config.client_metadata_url.as_deref().unwrap_or_default(),
        serde_json::to_string(&config.scopes)
            .map_err(|error| format!("could not encode OAuth scopes: {error}"))?
    );
    // Opting out keeps its own credentials, so a sign-in made with Kit's
    // metadata document is not restored for it and a new one is asked for.
    // Other identities are unchanged.
    Ok(if config.dynamic_registration {
        format!("{identity}\0dynamic")
    } else {
        identity
    })
}

pub async fn finish(
    pending: PendingAuthorization,
) -> Result<(String, AuthorizationManager), String> {
    timeout(
        FLOW_TIMEOUT,
        wait_for_callback(&pending.listener, &pending.session),
    )
    .await
    .map_err(|_| "OAuth callback timed out".to_string())??;
    let token = pending
        .session
        .auth_manager
        .get_access_token()
        .await
        .map_err(|error| format!("OAuth token was unavailable: {error}"))?;
    Ok((token, pending.session.auth_manager))
}

async fn wait_for_callback(
    listener: &TcpListener,
    session: &AuthorizationSession,
) -> Result<(), String> {
    let address = listener
        .local_addr()
        .map_err(|error| format!("could not inspect OAuth callback: {error}"))?;
    loop {
        let (mut stream, _) = listener
            .accept()
            .await
            .map_err(|error| format!("OAuth callback failed: {error}"))?;
        let target = match timeout(Duration::from_secs(5), request_target(&mut stream)).await {
            Ok(Ok(target))
                if target.starts_with("/callback?")
                    && ((has_query_param(&target, "code")
                        && has_query_param(&target, "state"))
                        || has_query_param(&target, "error")) =>
            {
                target
            }
            _ => {
                respond(&mut stream, false, None).await;
                continue;
            }
        };
        let explicit_error = has_query_param(&target, "error");
        let callback_url = format!("http://{address}{target}");
        let result = session.handle_callback_url(&callback_url).await;
        let description = if explicit_error && result.is_err() {
            url::Url::parse(&callback_url).ok().and_then(|url| {
                url.query_pairs()
                    .find(|(key, _)| key == "error_description")
                    .map(|(_, value)| value.into_owned())
            })
        } else {
            None
        };
        respond(&mut stream, result.is_ok(), description.as_deref()).await;
        if result.is_err() && !explicit_error {
            continue;
        }
        return result
            .map(|_| ())
            .map_err(|error| format!("OAuth callback was rejected: {error}"));
    }
}

async fn request_target(stream: &mut TcpStream) -> Result<String, String> {
    let mut bytes = Vec::new();
    loop {
        if bytes.len() >= MAX_CALLBACK_BYTES {
            return Err("OAuth callback request was too large".into());
        }
        let mut chunk = [0; 1024];
        let read = stream
            .read(&mut chunk)
            .await
            .map_err(|error| format!("could not read OAuth callback: {error}"))?;
        if read == 0 {
            return Err("OAuth callback closed before sending a request".into());
        }
        bytes.extend_from_slice(&chunk[..read]);
        if bytes.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    parse_request_target(&bytes)
}

fn has_query_param(target: &str, name: &str) -> bool {
    target
        .split_once('?')
        .map(|(_, query)| {
            query
                .split('&')
                .filter_map(|field| field.split_once('='))
                .any(|(key, value)| key == name && !value.is_empty())
        })
        .unwrap_or(false)
}

fn parse_request_target(bytes: &[u8]) -> Result<String, String> {
    let request =
        std::str::from_utf8(bytes).map_err(|_| "OAuth callback was not valid HTTP".to_string())?;
    let mut parts = request
        .lines()
        .next()
        .ok_or_else(|| "OAuth callback was empty".to_string())?
        .split_whitespace();
    if parts.next() != Some("GET") {
        return Err("OAuth callback must use GET".into());
    }
    parts
        .next()
        .map(str::to_string)
        .ok_or_else(|| "OAuth callback omitted its target".into())
}

fn callback_page(success: bool, description: Option<&str>) -> String {
    let (state, badge, title, heading, message) = if success {
        (
            "",
            "Success",
            "Authentication successful",
            "Authentication successful.",
            "You can close this tab and return to Kit.",
        )
    } else {
        (
            "failed",
            "Failed",
            "Authentication failed",
            "Let’s try that again.",
            "Return to Kit to restart authentication. You can close this tab.",
        )
    };
    let detail = description
        .filter(|text| !success && !text.trim().is_empty())
        .map(|text| {
            // Provider text is untrusted. Bound it before escaping, and insert it last.
            let text: String = text.trim().chars().take(512).collect();
            let escaped = text
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;")
                .replace('"', "&quot;")
                .replace('\'', "&#39;");
            format!("<p class=\"error-detail\">{escaped}</p>")
        })
        .unwrap_or_default();
    include_str!("auth-page.html")
        .replace("{title}", title)
        .replace("{state}", state)
        .replace("{badge}", badge)
        .replace("{heading}", heading)
        .replace("{message}", message)
        .replace("{detail}", &detail)
}

async fn respond(stream: &mut TcpStream, success: bool, description: Option<&str>) {
    let status = if success { "200 OK" } else { "400 Bad Request" };
    let body = callback_page(success, description);
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nCache-Control: no-store\r\nContent-Security-Policy: default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use rmcp::transport::auth::{
        AuthError, AuthorizationManager, AuthorizationMetadata, CredentialStore,
        InMemoryCredentialStore, OAuthTokenResponse, StoredCredentials,
    };
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::{
        Config, begin, credential_identity, has_query_param, parse_request_target, refresh, restore,
    };
    use crate::tools::mcp::CredentialStorage;

    #[test]
    fn discovery_hints_merge_parsed_scopes_only_for_compatible_metadata() {
        let resource = "https://resource.example/mcp";
        let challenge = |header: &str, scope: &str| {
            super::super::MetadataMap::from_iter([
                ("www_authenticate".into(), json!(header)),
                ("required_scope".into(), json!(scope)),
            ])
        };
        let retained = super::DiscoveryHints::default().merge(
            resource,
            &challenge(
                r#"Bearer resource_metadata="/private-metadata", scope="tool.write""#,
                "tool.extra",
            ),
        );
        for fresh in [
            r#"Bearer scope="connect.read""#,
            r#"Bearer resource_metadata="https://resource.example/private-metadata", scope="connect.read""#,
        ] {
            let merged = retained.merge(resource, &challenge(fresh, "connect.extra"));
            let mut output = super::super::MetadataMap::new();
            merged.apply(&mut output);
            assert_eq!(
                output["www_authenticate"],
                json!(r#"Bearer resource_metadata="https://resource.example/private-metadata""#)
            );
            assert_eq!(
                output["required_scope"],
                json!("connect.extra connect.read tool.extra tool.write")
            );
        }
        let replaced = retained.merge(
            resource,
            &challenge(
                r#"Bearer resource_metadata="/different-issuer", scope="new.read""#,
                "new.extra",
            ),
        );
        let mut output = super::super::MetadataMap::new();
        replaced.apply(&mut output);
        assert_eq!(
            output["www_authenticate"],
            json!(r#"Bearer resource_metadata="https://resource.example/different-issuer""#)
        );
        assert_eq!(output["required_scope"], json!("new.extra new.read"));
    }

    #[test]
    fn discovery_hints_do_not_retain_transient_errors_or_replay_metadata() {
        let challenge = super::super::MetadataMap::from_iter([
            (
                "www_authenticate".into(),
                json!(
                    r#"Bearer error="insufficient_scope", resource_metadata="/metadata", scope="read""#
                ),
            ),
            ("insufficient_scope".into(), json!(true)),
            ("flow_kind".into(), json!("http_bearer")),
            ("request_id".into(), json!("old-tool")),
        ]);
        let hints =
            super::DiscoveryHints::default().merge("https://resource.example/mcp", &challenge);
        let mut output = super::super::MetadataMap::new();
        hints.apply(&mut output);
        assert_eq!(output.len(), 2);
        assert_eq!(output["required_scope"], json!("read"));
        assert_eq!(
            output["www_authenticate"],
            json!(r#"Bearer resource_metadata="https://resource.example/metadata""#)
        );
    }

    #[tokio::test]
    async fn callback_serves_html_for_success_and_failure() {
        for (success, status, heading) in [
            (true, "200 OK", "Authentication successful."),
            (false, "400 Bad Request", "Let’s try that again."),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (mut server, _) = listener.accept().await.unwrap();
            super::respond(&mut server, success, Some("Denied <script> & {heading}")).await;
            let mut response = String::new();
            client.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with(&format!("HTTP/1.1 {status}")));
            assert!(response.contains("Content-Type: text/html; charset=utf-8"));
            assert!(response.contains(heading));
            assert_eq!(
                response.contains("Denied &lt;script&gt; &amp; {heading}"),
                !success
            );
            let (headers, body) = response.split_once("\r\n\r\n").unwrap();
            assert!(headers.contains(&format!("Content-Length: {}", body.len())));
        }
    }

    #[test]
    fn callback_accepts_only_get_requests_with_targets() {
        assert_eq!(
            parse_request_target(b"GET /callback?code=x&state=y HTTP/1.1\r\n\r\n").unwrap(),
            "/callback?code=x&state=y"
        );
        assert!(parse_request_target(b"POST /callback HTTP/1.1\r\n\r\n").is_err());
        assert!(parse_request_target(b"GET\r\n\r\n").is_err());
        assert!(has_query_param("/callback?code=x&state=y", "state"));
        assert!(!has_query_param("/callback?junk", "state"));
    }

    #[test]
    fn inferred_oauth_uses_the_default_persistent_identity() {
        let explicit: Config = serde_json::from_str(r#"{"type":"oauth"}"#).unwrap();
        assert_eq!(
            credential_identity(
                "https://mcp.example/mcp",
                Config::default().interactive().unwrap()
            ),
            credential_identity("https://mcp.example/mcp", explicit.interactive().unwrap())
        );
    }

    #[test]
    fn credential_identity_preserves_json_scope_encoding() {
        let config: Config = serde_json::from_value(json!({
            "type": "oauth", "scopes": ["read", "quoted\"scope", "line\nbreak"]
        }))
        .unwrap();
        let expected = format!(
            "https://mcp.example/mcp\0\0\0{}",
            serde_json::to_string(&config.interactive().unwrap().scopes).unwrap()
        );
        assert_eq!(
            credential_identity("https://mcp.example/mcp", config.interactive().unwrap()).unwrap(),
            expected
        );
    }

    #[tokio::test]
    async fn refresh_reuses_a_token_advanced_by_another_waiter() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            let body = r#"{"access_token":"new-access","token_type":"Bearer","refresh_token":"new-refresh","expires_in":3600}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });

        let store = InMemoryCredentialStore::new();
        let token: OAuthTokenResponse = serde_json::from_value(json!({
            "access_token": "old-access",
            "token_type": "Bearer",
            "refresh_token": "old-refresh",
            "expires_in": 3600
        }))
        .unwrap();
        store
            .save(StoredCredentials::new(
                "client".into(),
                Some(token),
                Vec::new(),
                None,
            ))
            .await
            .unwrap();
        let mut manager = AuthorizationManager::new(&format!("http://{address}/mcp"))
            .await
            .unwrap();
        let metadata: AuthorizationMetadata = serde_json::from_value(json!({
            "authorization_endpoint": format!("http://{address}/authorize"),
            "token_endpoint": format!("http://{address}/token")
        }))
        .unwrap();
        manager.set_metadata(metadata.clone());
        manager.set_credential_store(store.clone());
        let mut waiting_manager = AuthorizationManager::new(&format!("http://{address}/mcp"))
            .await
            .unwrap();
        waiting_manager.set_metadata(metadata);
        waiting_manager.set_credential_store(store);

        let storage = CredentialStorage::Memory;
        assert_eq!(
            refresh(&mut manager, &storage, "old-access").await.unwrap(),
            "new-access"
        );
        server.await.unwrap();
        assert_eq!(
            refresh(&mut waiting_manager, &storage, "old-access")
                .await
                .unwrap(),
            "new-access"
        );
    }

    fn refresh_credentials(access: &str, refresh: &str, received_at: u64) -> StoredCredentials {
        let token = serde_json::from_value(json!({
            "access_token": access,
            "token_type": "Bearer",
            "refresh_token": refresh,
            "expires_in": 3600
        }))
        .unwrap();
        StoredCredentials::new("client".into(), Some(token), vec![], Some(received_at))
    }

    async fn refresh_error_server(
        status: &'static str,
        body: &'static str,
        replacement: Option<(InMemoryCredentialStore, StoredCredentials)>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server_base = base.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0; 4096];
                while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                    let read = stream.read(&mut buffer).await.unwrap();
                    assert!(read > 0);
                    request.extend_from_slice(&buffer[..read]);
                }
                let request = std::str::from_utf8(&request).unwrap();
                let path = request.split_whitespace().nth(1).unwrap();
                let is_refresh = request.starts_with("POST /token ");
                let (status, response_body) = if is_refresh {
                    if let Some((store, credentials)) = &replacement {
                        store.save(credentials.clone()).await.unwrap();
                    }
                    (status, body.to_string())
                } else if path.contains("oauth-protected-resource") {
                    (
                        "200 OK",
                        json!({
                            "resource": format!("{server_base}/mcp"),
                            "authorization_servers": [server_base]
                        })
                        .to_string(),
                    )
                } else if path.contains(".well-known") {
                    (
                        "200 OK",
                        json!({
                            "issuer": server_base,
                            "authorization_endpoint": format!("{server_base}/authorize"),
                            "token_endpoint": format!("{server_base}/token"),
                            "response_types_supported": ["code"],
                            "code_challenge_methods_supported": ["S256"]
                        })
                        .to_string(),
                    )
                } else {
                    ("404 Not Found", "{}".into())
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                    response_body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                if is_refresh {
                    break;
                }
            }
        });
        (base, server)
    }

    #[tokio::test]
    async fn restore_only_reauthorizes_for_definitive_refresh_rejection() {
        for (status, body, reauthorize) in [
            ("400 Bad Request", r#"{"error":"invalid_grant"}"#, true),
            (
                "400 Bad Request",
                r#"{"error":"temporarily_unavailable"}"#,
                false,
            ),
            (
                "503 Service Unavailable",
                r#"{"error":"server_error"}"#,
                false,
            ),
            ("200 OK", r#"{"unexpected":"token response"}"#, false),
        ] {
            let (base, server) = refresh_error_server(status, body, None).await;
            let resource = format!("{base}/mcp");
            let directory = tempfile::tempdir().unwrap();
            let storage = CredentialStorage::Filesystem(directory.path().to_path_buf());
            let config = Config::default();
            let entry = storage.entry(
                "mcp-oauth",
                &credential_identity(&resource, config.interactive().unwrap()).unwrap(),
            );
            let original =
                serde_json::to_vec(&refresh_credentials("old-access", "old-refresh", 0)).unwrap();
            entry.save(&original).unwrap();

            let result = restore(&resource, &config, &storage).await;
            server.await.unwrap();
            if reauthorize {
                assert!(matches!(result, Ok(None)), "{status}: {body}");
            } else {
                assert!(result.is_err(), "{status}: {body}");
                assert!(
                    result
                        .err()
                        .unwrap()
                        .contains("could not restore OAuth access token")
                );
            }
            assert_eq!(
                entry.load().unwrap().unwrap().as_slice(),
                original.as_slice(),
                "{status}: {body}"
            );
        }
    }

    #[tokio::test]
    async fn rejected_refresh_preserves_credentials_saved_while_request_was_in_flight() {
        let store = InMemoryCredentialStore::new();
        store
            .save(refresh_credentials("old-access", "old-refresh", 0))
            .await
            .unwrap();
        // Use the real store API at the HTTP boundary to model another writer
        // advancing credentials before the rejected request completes.
        let newer = refresh_credentials("new-access", "new-refresh", u64::MAX);
        let (base, server) = refresh_error_server(
            "400 Bad Request",
            r#"{"error":"invalid_grant"}"#,
            Some((store.clone(), newer.clone())),
        )
        .await;
        let mut manager = AuthorizationManager::new(format!("{base}/mcp"))
            .await
            .unwrap();
        let metadata: AuthorizationMetadata = serde_json::from_value(json!({
            "authorization_endpoint": format!("{base}/authorize"),
            "token_endpoint": format!("{base}/token")
        }))
        .unwrap();
        manager.set_metadata(metadata);
        manager.set_credential_store(store.clone());
        assert!(manager.initialize_from_store().await.unwrap());

        assert!(matches!(
            manager.refresh_token().await,
            Err(AuthError::TokenRefreshRejected(_))
        ));
        server.await.unwrap();
        assert_eq!(
            serde_json::to_value(store.load().await.unwrap().unwrap()).unwrap(),
            serde_json::to_value(newer).unwrap()
        );
        assert_eq!(manager.get_access_token().await.unwrap(), "new-access");
    }

    #[tokio::test]
    async fn auth_setup_discovers_metadata_from_the_recorded_challenge() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let base = format!("http://{address}");
        let server_base = base.clone();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0; 4096];
                let read = stream.read(&mut request).await.unwrap();
                let request = std::str::from_utf8(&request[..read]).unwrap();
                let path = request.split_whitespace().nth(1).unwrap();
                let body = if path == "/resource-metadata" {
                    format!(
                        r#"{{"resource":"{server_base}/mcp","authorization_servers":["{server_base}"]}}"#
                    )
                } else {
                    format!(
                        r#"{{"issuer":"{server_base}","authorization_endpoint":"{server_base}/authorize","token_endpoint":"{server_base}/token","response_types_supported":["code"],"code_challenge_methods_supported":["S256"]}}"#
                    )
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let config: Config =
            serde_json::from_value(serde_json::json!({"type":"oauth", "clientId":"kit-client"}))
                .unwrap();
        let challenge = format!(
            r#"Bearer resource_metadata="{base}/resource-metadata", scope="challenge.scope""#
        );

        let pending = begin(
            &format!("{base}/mcp"),
            &config,
            &CredentialStorage::Memory,
            None,
            Some(&challenge),
        )
        .await
        .unwrap();
        server.await.unwrap();
        let url = url::Url::parse(&pending.url).unwrap();
        assert_eq!(url.path(), "/authorize");
        assert!(
            url.query_pairs()
                .any(|(name, value)| name == "scope" && value.contains("challenge.scope"))
        );
    }

    /// An issuer that accepts both URL client IDs and dynamic registration,
    /// registering every client as `dcr-client`.
    async fn dual_registration_issuer() -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server_base = base.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request = read_request(&mut stream).await;
                let mut line = request.split_whitespace();
                let target = (
                    line.next().unwrap_or_default().to_owned(),
                    line.next().unwrap_or_default().to_owned(),
                );
                let (status, body) = if target == ("GET".into(), "/resource-metadata".into()) {
                    (
                        "200 OK",
                        format!(
                            r#"{{"resource":"{server_base}/mcp","authorization_servers":["{server_base}"]}}"#
                        ),
                    )
                } else if target == ("POST".into(), "/register".into()) {
                    ("201 Created", r#"{"client_id":"dcr-client","redirect_uris":["http://127.0.0.1/callback"]}"#.to_owned())
                } else {
                    (
                        "200 OK",
                        format!(
                            r#"{{"issuer":"{server_base}","authorization_endpoint":"{server_base}/authorize","token_endpoint":"{server_base}/token","registration_endpoint":"{server_base}/register","response_types_supported":["code"],"code_challenge_methods_supported":["S256"],"client_id_metadata_document_supported":true}}"#
                        ),
                    )
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        (base, server)
    }

    /// Reads one whole HTTP request: its headers and any body they declare.
    async fn read_request(stream: &mut tokio::net::TcpStream) -> String {
        let mut bytes = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            let read = stream.read(&mut chunk).await.unwrap();
            if read == 0 {
                break;
            }
            bytes.extend_from_slice(&chunk[..read]);
            let text = String::from_utf8_lossy(&bytes);
            let Some(end) = text.find("\r\n\r\n") else {
                continue;
            };
            let length = text[..end]
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            if bytes.len() >= end + 4 + length {
                break;
            }
        }
        String::from_utf8_lossy(&bytes).into_owned()
    }

    async fn authorization_client_id(config: serde_json::Value) -> String {
        let (base, server) = dual_registration_issuer().await;
        let config: Config = serde_json::from_value(config).unwrap();
        let challenge = format!(r#"Bearer resource_metadata="{base}/resource-metadata""#);
        let pending = begin(
            &format!("{base}/mcp"),
            &config,
            &CredentialStorage::Memory,
            None,
            Some(&challenge),
        )
        .await
        .unwrap();
        server.abort();
        let url = url::Url::parse(&pending.url).unwrap();
        url.query_pairs()
            .find(|(name, _)| name == "client_id")
            .unwrap()
            .1
            .into_owned()
    }

    #[tokio::test]
    async fn sign_in_offers_kits_metadata_document_by_default() {
        assert_eq!(
            authorization_client_id(serde_json::json!({"type":"oauth"})).await,
            super::CLIENT_METADATA_URL
        );
    }

    #[tokio::test]
    async fn dynamic_registration_opts_out_of_the_metadata_document() {
        assert_eq!(
            authorization_client_id(
                serde_json::json!({"type":"oauth", "dynamicRegistration": true})
            )
            .await,
            "dcr-client"
        );
    }

    #[test]
    fn dynamic_registration_cannot_name_a_metadata_document() {
        let config: Config = serde_json::from_value(serde_json::json!({
            "type": "oauth",
            "dynamicRegistration": true,
            "clientMetadataUrl": "https://client.example/metadata.json"
        }))
        .unwrap();
        assert!(config.interactive().is_err());
    }

    #[tokio::test]
    async fn conflicting_registration_options_fail_before_discovery() {
        let config: Config = serde_json::from_value(serde_json::json!({
            "type": "oauth",
            "clientId": "registered",
            "dynamicRegistration": true,
            "clientMetadataUrl": "https://client.example/metadata.json"
        }))
        .unwrap();
        // Nothing listens here: discovery would fail with another error.
        let error = begin(
            "http://127.0.0.1:9/mcp",
            &config,
            &CredentialStorage::Memory,
            None,
            None,
        )
        .await
        .err()
        .unwrap();
        assert!(error.contains("cannot be combined"), "{error}");
    }

    #[test]
    fn dynamic_registration_cannot_name_a_client() {
        let config =
            |value: serde_json::Value| -> Config { serde_json::from_value(value).unwrap() };
        assert!(
            config(serde_json::json!({"type":"oauth", "clientId": "registered"}))
                .interactive()
                .is_ok()
        );
        assert!(
            config(serde_json::json!({
                "type": "oauth",
                "clientId": "registered",
                "dynamicRegistration": true
            }))
            .interactive()
            .is_err()
        );
    }

    #[tokio::test]
    async fn legacy_credentials_migrate_only_to_the_default_mode() {
        let resource = format!("https://legacy-{}.example/mcp", std::process::id());
        let config =
            |value: serde_json::Value| -> Config { serde_json::from_value(value).unwrap() };
        let default = config(serde_json::json!({"type":"oauth"}));
        let opt_out = config(serde_json::json!({"type":"oauth", "dynamicRegistration": true}));
        let (default, opt_out) = (
            default.interactive().unwrap(),
            opt_out.interactive().unwrap(),
        );
        let storage = CredentialStorage::Memory;
        let at = |config: &super::InteractiveConfig| {
            storage.entry(
                "mcp-oauth",
                &credential_identity(&resource, config).unwrap(),
            )
        };
        storage
            .entry(
                "mcp-oauth",
                &super::legacy_credential_identity(&resource, default),
            )
            .save(b"legacy")
            .unwrap();
        super::migrate_credentials(&resource, opt_out, &storage)
            .await
            .unwrap();
        assert!(at(opt_out).load().unwrap().is_none());
        super::migrate_credentials(&resource, default, &storage)
            .await
            .unwrap();
        assert_eq!(at(default).load().unwrap().unwrap().as_slice(), b"legacy");
    }

    #[test]
    fn opting_out_keeps_separate_credentials() {
        let identity = |config: serde_json::Value| {
            let config: Config = serde_json::from_value(config).unwrap();
            credential_identity("https://mcp.example/mcp", config.interactive().unwrap()).unwrap()
        };
        let default = identity(serde_json::json!({"type":"oauth"}));
        assert_eq!(default, "https://mcp.example/mcp\0\0\0[]");
        assert_ne!(
            identity(serde_json::json!({"type":"oauth", "dynamicRegistration": true})),
            default
        );
    }
    #[tokio::test]
    async fn clear_removes_current_but_preserves_legacy_and_other_modes() {
        let storage = CredentialStorage::Memory;
        let resource = "https://logout-identities.example/mcp";
        let default = Config::default();
        let dynamic: Config = serde_json::from_value(serde_json::json!({
            "type": "oauth", "dynamicRegistration": true
        }))
        .unwrap();
        let current = storage.entry(
            "mcp-oauth",
            &credential_identity(resource, default.interactive().unwrap()).unwrap(),
        );
        let other = storage.entry(
            "mcp-oauth",
            &credential_identity(resource, dynamic.interactive().unwrap()).unwrap(),
        );
        let legacy = storage.entry(
            "mcp-oauth",
            &super::legacy_credential_identity(resource, default.interactive().unwrap()),
        );
        current.save(b"current").unwrap();
        other.save(b"dynamic").unwrap();
        legacy.save(b"legacy").unwrap();
        super::clear(resource, &dynamic, &storage)
            .await
            .unwrap()
            .1
            .unwrap();
        assert!(other.load().unwrap().is_none());
        assert!(current.load().unwrap().is_some());
        assert!(legacy.load().unwrap().is_some());
        other.save(b"new dynamic").unwrap();
        super::clear(resource, &default, &storage)
            .await
            .unwrap()
            .1
            .unwrap();
        super::clear(resource, &default, &storage)
            .await
            .unwrap()
            .1
            .unwrap();
        assert!(current.load().unwrap().is_none());
        assert!(legacy.load().unwrap().is_some());
        assert_eq!(other.load().unwrap().unwrap().as_slice(), b"new dynamic");
    }
    #[tokio::test]
    async fn clearing_one_scope_preserves_another_scopes_legacy_migration() {
        let directory = tempfile::tempdir().unwrap();
        for storage in [
            CredentialStorage::Memory,
            CredentialStorage::Filesystem(directory.path().to_path_buf()),
        ] {
            let resource = "https://legacy-shared-scopes.example/mcp";
            let first: Config =
                serde_json::from_value(serde_json::json!({"type":"oauth", "scopes":["first"]}))
                    .unwrap();
            let second: Config =
                serde_json::from_value(serde_json::json!({"type":"oauth", "scopes":["second"]}))
                    .unwrap();
            let legacy = storage.entry(
                "mcp-oauth",
                &super::legacy_credential_identity(resource, first.interactive().unwrap()),
            );
            legacy.save(b"shared legacy token").unwrap();
            super::clear(resource, &first, &storage)
                .await
                .unwrap()
                .1
                .unwrap();
            super::migrate_credentials(resource, first.interactive().unwrap(), &storage)
                .await
                .unwrap();
            let first_entry = storage.entry(
                "mcp-oauth",
                &credential_identity(resource, first.interactive().unwrap()).unwrap(),
            );
            assert!(first_entry.load().unwrap().is_none());
            assert_eq!(
                legacy.load().unwrap().unwrap().as_slice(),
                b"shared legacy token"
            );
            super::migrate_credentials(resource, second.interactive().unwrap(), &storage)
                .await
                .unwrap();
            let second_entry = storage.entry(
                "mcp-oauth",
                &credential_identity(resource, second.interactive().unwrap()).unwrap(),
            );
            assert_eq!(
                second_entry.load().unwrap().unwrap().as_slice(),
                b"shared legacy token"
            );
            assert!(first_entry.load().unwrap().is_none());
        }
    }

    #[test]
    fn shared_identity_detection_matches_persisted_keys() {
        let default = Config::default();
        let dynamic = serde_json::from_value(serde_json::json!({
            "type": "oauth", "dynamicRegistration": true
        }))
        .unwrap();
        let scoped = serde_json::from_value(serde_json::json!({
            "type": "oauth", "scopes": ["read"]
        }))
        .unwrap();
        let resource = "https://alias.example/mcp";
        assert!(super::same_identity(resource, &default, resource, &default).unwrap());
        assert!(!super::same_identity(resource, &default, resource, &dynamic).unwrap());
        assert!(!super::same_identity(resource, &default, resource, &scoped).unwrap());
        assert!(
            !super::same_identity(resource, &default, "https://other.example/mcp", &default)
                .unwrap()
        );
    }

    #[tokio::test]
    async fn publication_validation_rejects_a_cleared_manager() {
        let resource = "https://validate-cleared.example/mcp";
        let config = Config::default();
        let storage = CredentialStorage::Memory;
        let mut manager = super::manager(resource, config.interactive().unwrap(), &storage)
            .await
            .unwrap();
        super::clear(resource, &config, &storage)
            .await
            .unwrap()
            .1
            .unwrap();
        let error = super::validate(&mut manager, "obsolete-access")
            .await
            .unwrap_err();
        assert!(error.contains("cleared"));
    }

    #[tokio::test]
    async fn publication_validation_rejects_same_epoch_token_rotation_without_refresh() {
        let store = InMemoryCredentialStore::new();
        store
            .save(refresh_credentials(
                "callback-access",
                "callback-refresh",
                0,
            ))
            .await
            .unwrap();
        let mut manager = AuthorizationManager::new("https://validate-rotation.invalid/mcp")
            .await
            .unwrap();
        manager.set_metadata(
            serde_json::from_value(json!({
                "authorization_endpoint": "https://validate-rotation.invalid/authorize",
                "token_endpoint": "https://validate-rotation.invalid/token"
            }))
            .unwrap(),
        );
        manager.set_credential_store(store.clone());
        super::validate(&mut manager, "callback-access")
            .await
            .unwrap();
        // A normal token-store save advances credentials without clearing or
        // changing the store epoch. Expiry is deliberately in the past: this
        // admission check must never try to refresh at the invalid endpoint.
        let rotated = refresh_credentials("rotated-access", "rotated-refresh", 0);
        store.save(rotated.clone()).await.unwrap();
        let error = super::validate(&mut manager, "callback-access")
            .await
            .unwrap_err();
        assert!(error.contains("changed before admission"));
        super::validate(&mut manager, "rotated-access")
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(store.load().await.unwrap().unwrap()).unwrap(),
            serde_json::to_value(rotated).unwrap()
        );
    }
}
