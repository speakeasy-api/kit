//! OAuth 2.1 and bearer authentication for Agent Hooks Protocol backends.
//!
//! Reuses Kit's shared `CredentialStorage`, cross-process refresh locking,
//! loopback callback HTML/parser, CIMD metadata URL, and file-secret reader
//! from the MCP OAuth stack while delegating protocol mechanics to
//! `agenthooksprotocol::auth::AuthorizationManager`.

use std::{
    collections::HashMap,
    future::Future,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use agenthooksprotocol::{
    Authentication, AuthenticationOauth, AuthenticationOauthFlow, Backend, BackendTransport,
    Presence,
    adapters::registered::{
        AuthChallenge, AuthContext, AuthProvider, AuthPurpose, BearerCredential, HeaderContext,
        HeaderResolver, HeaderSource,
    },
    auth::{
        AuthError, AuthErrorCode, AuthProviders, AuthorizationManager, BearerAuth, ClientMetadata,
        CredentialStore, OAuthFlow, StoredCredentials,
    },
    client::{HookError, LocalFuture},
};
use tokio::{net::TcpListener, sync::RwLock, time::timeout};
use zeroize::Zeroizing;

use crate::{
    credentials::{CredentialEntry, CredentialStorage},
    tools::mcp::auth::{
        CLIENT_METADATA_URL, FLOW_TIMEOUT, has_query_param, request_target, respond,
    },
};

const NAMESPACE: &str = "ahp-oauth";

/// Persistent [`CredentialStore`] backed by Kit's [`CredentialStorage`].
#[derive(Clone)]
pub(crate) struct KitCredentialStore {
    storage: CredentialStorage,
    entry: CredentialEntry,
}

impl KitCredentialStore {
    pub(crate) fn new(storage: &CredentialStorage, identity: &str) -> Self {
        Self {
            storage: storage.clone(),
            entry: storage.entry(NAMESPACE, identity),
        }
    }

    async fn load_credentials(&self) -> Result<Option<StoredCredentials>, AuthError> {
        let entry = self.entry.clone();
        let raw = tokio::task::spawn_blocking(move || entry.load())
            .await
            .map_err(|error| AuthError::CredentialStore(format!("storage task failed: {error}")))?
            .map_err(|error| AuthError::CredentialStore(error.to_string()))?;
        let Some(bytes) = raw else {
            return Ok(None);
        };
        serde_json::from_slice(&bytes).map(Some).map_err(|error| {
            AuthError::CredentialStore(format!("invalid OAuth credentials: {error}"))
        })
    }

    async fn save_credentials(&self, credentials: StoredCredentials) -> Result<(), AuthError> {
        let _lock = self
            .storage
            .lock_refresh()
            .await
            .map_err(|error| AuthError::CredentialStore(error.to_string()))?;
        self.save_credentials_unlocked(credentials).await
    }

    async fn save_credentials_unlocked(
        &self,
        credentials: StoredCredentials,
    ) -> Result<(), AuthError> {
        let bytes = Zeroizing::new(
            serde_json::to_vec(&credentials)
                .map_err(|error| AuthError::CredentialStore(format!("encode failed: {error}")))?,
        );
        let entry = self.entry.clone();
        let persistent = self.storage.is_persistent();
        tokio::task::spawn_blocking(move || {
            entry.save(&bytes)?;
            if persistent {
                entry.require_disk()?;
            }
            Ok::<_, crate::credentials::CredentialStoreError>(())
        })
        .await
        .map_err(|error| AuthError::CredentialStore(format!("storage task failed: {error}")))?
        .map_err(|error| AuthError::CredentialStore(error.to_string()))
    }

    async fn clear_credentials(&self) -> Result<bool, AuthError> {
        let _lock = self
            .storage
            .lock_refresh()
            .await
            .map_err(|error| AuthError::CredentialStore(error.to_string()))?;
        let entry = self.entry.clone();
        let persistent = self.storage.is_persistent();
        tokio::task::spawn_blocking(move || {
            let existed = entry.delete()?;
            if persistent {
                entry.require_disk()?;
            }
            Ok::<_, crate::credentials::CredentialStoreError>(existed)
        })
        .await
        .map_err(|error| AuthError::CredentialStore(format!("storage task failed: {error}")))?
        .map_err(|error| AuthError::CredentialStore(error.to_string()))
    }
}

impl CredentialStore for KitCredentialStore {
    fn load(&self) -> LocalFuture<'_, Result<Option<StoredCredentials>, AuthError>> {
        Box::pin(self.load_credentials())
    }

    fn save(&self, credentials: StoredCredentials) -> LocalFuture<'_, Result<(), AuthError>> {
        Box::pin(self.save_credentials(credentials))
    }

    fn clear(&self) -> LocalFuture<'_, Result<(), AuthError>> {
        Box::pin(async move {
            self.clear_credentials().await?;
            Ok(())
        })
    }
}

/// Credential store wrapper used while the caller already holds `storage.lock_refresh()`.
/// Prevents deadlocking when `AuthorizationManager::refresh_token()` calls `save()` inside
/// a refresh-locked critical section.
#[derive(Clone)]
struct UnlockedCredentialStore(KitCredentialStore);

impl CredentialStore for UnlockedCredentialStore {
    fn load(&self) -> LocalFuture<'_, Result<Option<StoredCredentials>, AuthError>> {
        Box::pin(self.0.load_credentials())
    }

    fn save(&self, credentials: StoredCredentials) -> LocalFuture<'_, Result<(), AuthError>> {
        Box::pin(self.0.save_credentials_unlocked(credentials))
    }

    fn clear(&self) -> LocalFuture<'_, Result<(), AuthError>> {
        Box::pin(async move {
            let entry = self.0.entry.clone();
            let persistent = self.0.storage.is_persistent();
            tokio::task::spawn_blocking(move || {
                entry.delete()?;
                if persistent {
                    entry.require_disk()?;
                }
                Ok::<_, crate::credentials::CredentialStoreError>(())
            })
            .await
            .map_err(|error| AuthError::CredentialStore(format!("storage task failed: {error}")))?
            .map_err(|error| AuthError::CredentialStore(error.to_string()))
        })
    }
}

fn purpose_key(purpose: AuthPurpose) -> &'static str {
    match purpose {
        AuthPurpose::Event => "event",
        AuthPurpose::Upload => "upload",
    }
}

pub(crate) fn credential_identity(
    backend_id: &str,
    purpose: AuthPurpose,
    resource: &str,
    issuer: Option<&str>,
    client_id: Option<&str>,
    scopes: &[String],
) -> Result<String, String> {
    let encoded_scopes = serde_json::to_string(scopes)
        .map_err(|error| format!("could not encode OAuth scopes: {error}"))?;
    Ok(format!(
        "{backend_id}\0{}\0{resource}\0{}\0{}\0{encoded_scopes}",
        purpose_key(purpose),
        issuer.unwrap_or_default(),
        client_id.unwrap_or_default(),
    ))
}

fn is_env_var_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .enumerate()
            .all(|(i, b)| b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit()))
}

/// Resolves a secret reference (`env:VAR`, `file:/abs/path`, or a bare env var name).
pub(crate) async fn resolve_secret_ref(reference: &str) -> Result<Zeroizing<String>, String> {
    if let Some(env_name) = reference.strip_prefix("env:") {
        if !is_env_var_name(env_name) {
            return Err(format!(
                "invalid environment variable name in secret ref: {env_name}"
            ));
        }
        let value = std::env::var(env_name)
            .map_err(|_| format!("environment variable `{env_name}` is not set"))?;
        let trimmed = value.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            return Err(format!("environment variable `{env_name}` is empty"));
        }
        return Ok(Zeroizing::new(trimmed.to_owned()));
    }
    if let Some(path_str) = reference.strip_prefix("file:") {
        let path = Path::new(path_str);
        if !path.is_absolute() {
            return Err("file: secret reference must use an absolute path".into());
        }
        let bytes = crate::tools::mcp::machine::read_secret(path).await?;
        let secret = std::str::from_utf8(&bytes)
            .map_err(|_| "secret file must contain valid UTF-8".to_owned())?;
        let trimmed = secret.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            return Err("secret file must not be empty".into());
        }
        return Ok(Zeroizing::new(trimmed.to_owned()));
    }
    if is_env_var_name(reference) {
        let value = std::env::var(reference)
            .map_err(|_| format!("environment variable `{reference}` is not set"))?;
        let trimmed = value.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            return Err(format!("environment variable `{reference}` is empty"));
        }
        return Ok(Zeroizing::new(trimmed.to_owned()));
    }
    Err(
        "unsupported secret reference format; use `env:VAR_NAME`, `file:/absolute/path`, or an environment variable name"
            .into(),
    )
}

struct KitBearerResolver;

impl HeaderResolver for KitBearerResolver {
    fn resolve(&self, context: HeaderContext) -> LocalFuture<'_, Result<String, HookError>> {
        Box::pin(async move {
            let value = match context.source {
                HeaderSource::Environment(key) => std::env::var(key)
                    .ok()
                    .map(|v| Zeroizing::new(v.trim_end_matches(['\r', '\n']).to_owned())),
                HeaderSource::Reference(reference) => resolve_secret_ref(&reference).await.ok(),
            };
            value
                .filter(|token| !token.is_empty())
                .map(|token| token.to_string())
                .ok_or_else(|| HookError::authentication(AuthErrorCode::CredentialUnavailable))
        })
    }
}

/// Top-level `AuthProvider` installed on `agenthooksprotocol::HooksOptions::backend`.
///
/// Routes:
/// - `bearer` -> [`BearerAuth`] using [`KitBearerResolver`]
/// - `oauth` -> [`OAuthBackendProvider`] (`authorization_code_pkce` + `client_credentials`)
/// - unbound HTTP hooks -> [`UnboundOAuthProvider`] (injects stored interactive OAuth
///   credentials when present; leaves unauthenticated hooks untouched when absent)
pub(crate) struct HooksAuthProvider {
    providers: AuthProviders,
}

impl HooksAuthProvider {
    pub(crate) fn new(storage: CredentialStorage) -> Self {
        Self::with_http_client(storage, None)
    }

    pub(crate) fn with_http_client(
        storage: CredentialStorage,
        http_client: Option<reqwest::Client>,
    ) -> Self {
        let oauth = Arc::new(OAuthBackendProvider::new(
            storage.clone(),
            http_client.clone(),
        ));
        let unbound = Arc::new(UnboundOAuthProvider::new(storage, http_client));
        let providers = AuthProviders::builder()
            .bearer(BearerAuth::new(Arc::new(KitBearerResolver)))
            .oauth(oauth)
            .unbound(unbound)
            .build();
        Self { providers }
    }
}

impl AuthProvider for HooksAuthProvider {
    fn credential(
        &self,
        context: AuthContext,
    ) -> LocalFuture<'_, Result<Option<BearerCredential>, HookError>> {
        self.providers.credential(context)
    }

    fn challenge(
        &self,
        context: AuthContext,
        challenge: AuthChallenge,
    ) -> LocalFuture<'_, Result<(), HookError>> {
        self.providers.challenge(context, challenge)
    }

    fn preparations(&self, context: &AuthContext) -> u64 {
        self.providers.preparations(context)
    }
}

fn build_manager(
    resource_url: &str,
    http_client: Option<&reqwest::Client>,
) -> Result<AuthorizationManager, AuthError> {
    let manager = AuthorizationManager::new(resource_url)?;
    Ok(match http_client {
        Some(client) => manager.with_http_client(client.clone()),
        None => manager,
    })
}

fn www_authenticate(challenge: &AuthChallenge) -> Option<&str> {
    challenge
        .headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("www-authenticate"))
        .map(|(_, v)| v.as_str())
}

/// Refreshes an interactive OAuth token under `storage.lock_refresh()`, reloading first
/// so concurrent waiters reuse a token already rotated by another task or process.
async fn refresh_interactive_token(
    storage: &CredentialStorage,
    store: &KitCredentialStore,
    resource: &str,
    issuer_hint: Option<&str>,
    www_auth: Option<&str>,
    rejected_attempt_token: Option<&str>,
    http_client: Option<&reqwest::Client>,
) -> Result<StoredCredentials, HookError> {
    let _lock = storage
        .lock_refresh()
        .await
        .map_err(|_| HookError::authentication(AuthErrorCode::ProviderFailed))?;

    let stored = store
        .load_credentials()
        .await
        .map_err(HookError::from)?
        .ok_or_else(|| HookError::authentication(AuthErrorCode::InteractionRequired))?;

    if stored.has_valid_token()
        && let Some(token) = stored.access_token.as_deref()
        && rejected_attempt_token != Some(token)
    {
        return Ok(stored);
    }

    if stored.refresh_token.is_none() {
        return Err(HookError::authentication(
            AuthErrorCode::InteractionRequired,
        ));
    }

    let manager = build_manager(resource, http_client)
        .map_err(HookError::from)?
        .with_credential_store(Arc::new(UnlockedCredentialStore(store.clone())));

    let effective_issuer = stored.issuer.as_deref().or(issuer_hint);
    if let Some(issuer) = effective_issuer {
        manager
            .discover_metadata(Some(issuer))
            .await
            .map_err(HookError::from)?;
    } else {
        manager
            .handle_unauthorized(www_auth)
            .await
            .map_err(HookError::from)?;
    }

    manager.refresh_token().await.map_err(HookError::from)
}

struct OAuthBackendProvider {
    storage: CredentialStorage,
    http_client: Option<reqwest::Client>,
    /// In-memory managers for unattended `client_credentials` flows only.
    /// Non-interactive credentials never enter persistent interactive storage.
    machine_managers: RwLock<HashMap<String, Arc<AuthorizationManager>>>,
    preparations: AtomicU64,
}

impl OAuthBackendProvider {
    fn new(storage: CredentialStorage, http_client: Option<reqwest::Client>) -> Self {
        Self {
            storage,
            http_client,
            machine_managers: RwLock::new(HashMap::new()),
            preparations: AtomicU64::new(0),
        }
    }

    async fn machine_manager(
        &self,
        cache_key: &str,
        resource: &str,
        client_id: &str,
        client_secret_ref: Option<&str>,
    ) -> Result<Arc<AuthorizationManager>, HookError> {
        if let Some(existing) = self.machine_managers.read().await.get(cache_key) {
            return Ok(Arc::clone(existing));
        }
        let client_secret = match client_secret_ref {
            Some(reference) => Some(
                resolve_secret_ref(reference)
                    .await
                    .map_err(|_| HookError::authentication(AuthErrorCode::CredentialUnavailable))?
                    .to_string(),
            ),
            None => None,
        };
        let manager = Arc::new(
            build_manager(resource, self.http_client.as_ref())
                .map_err(HookError::from)?
                .with_client_credentials(client_id, client_secret),
        );
        self.machine_managers
            .write()
            .await
            .insert(cache_key.to_owned(), Arc::clone(&manager));
        Ok(manager)
    }

    async fn acquire_machine_token(
        &self,
        manager: &AuthorizationManager,
        issuer: Option<&str>,
        scopes: &[String],
        force_refresh: bool,
    ) -> Result<String, HookError> {
        if !force_refresh && let Ok(token) = manager.get_access_token().await {
            return Ok(token);
        }
        if manager.authorization_metadata().await.is_none() {
            manager
                .discover_metadata(issuer)
                .await
                .map_err(HookError::from)?;
        }
        let scope_refs = scopes.iter().map(String::as_str).collect::<Vec<_>>();
        let creds = manager
            .request_client_credentials_token(&scope_refs)
            .await
            .map_err(HookError::from)?;
        self.preparations.fetch_add(1, Ordering::Relaxed);
        creds
            .access_token
            .ok_or_else(|| HookError::authentication(AuthErrorCode::ProviderFailed))
    }
}

impl AuthProvider for OAuthBackendProvider {
    fn credential(
        &self,
        context: AuthContext,
    ) -> LocalFuture<'_, Result<Option<BearerCredential>, HookError>> {
        Box::pin(async move {
            let target = context.target()?;
            let agenthooksprotocol::auth::AuthBinding::OAuth { flow, resource } = target.binding()
            else {
                return Err(HookError::authentication(AuthErrorCode::UnsupportedBinding));
            };
            let identity = credential_identity(
                target.backend_id(),
                target.purpose(),
                resource,
                target.issuer(),
                target.client_id(),
                target.scopes(),
            )
            .map_err(|_| HookError::authentication(AuthErrorCode::InvalidConfiguration))?;

            match flow {
                OAuthFlow::ClientCredentials => {
                    let client_id = target.client_id().ok_or_else(|| {
                        HookError::authentication(AuthErrorCode::InvalidConfiguration)
                    })?;
                    let manager = self
                        .machine_manager(&identity, resource, client_id, target.client_secret_ref())
                        .await?;
                    let token = self
                        .acquire_machine_token(&manager, target.issuer(), target.scopes(), false)
                        .await?;
                    Ok(Some(BearerCredential {
                        token,
                        attempt_id: format!("ahp-cc-{}", self.preparations.load(Ordering::Relaxed)),
                    }))
                }
                OAuthFlow::AuthorizationCodePkce => {
                    let store = KitCredentialStore::new(&self.storage, &identity);
                    let stored = store
                        .load_credentials()
                        .await
                        .map_err(HookError::from)?
                        .ok_or_else(|| {
                            HookError::authentication(AuthErrorCode::InteractionRequired)
                        })?;
                    if stored.has_valid_token()
                        && let Some(token) = stored.access_token
                    {
                        return Ok(Some(BearerCredential {
                            token,
                            attempt_id: format!(
                                "ahp-pkce-{}",
                                stored.expires_at.unwrap_or_default()
                            ),
                        }));
                    }
                    let refreshed = refresh_interactive_token(
                        &self.storage,
                        &store,
                        resource,
                        target.issuer(),
                        None,
                        None,
                        self.http_client.as_ref(),
                    )
                    .await?;
                    let token = refreshed.access_token.ok_or_else(|| {
                        HookError::authentication(AuthErrorCode::InteractionRequired)
                    })?;
                    self.preparations.fetch_add(1, Ordering::Relaxed);
                    Ok(Some(BearerCredential {
                        token,
                        attempt_id: format!(
                            "ahp-pkce-{}",
                            refreshed.expires_at.unwrap_or_default()
                        ),
                    }))
                }
                _ => Err(HookError::authentication(AuthErrorCode::UnsupportedBinding)),
            }
        })
    }

    fn challenge(
        &self,
        context: AuthContext,
        challenge: AuthChallenge,
    ) -> LocalFuture<'_, Result<(), HookError>> {
        Box::pin(async move {
            let target = context.target()?;
            let agenthooksprotocol::auth::AuthBinding::OAuth { flow, resource } = target.binding()
            else {
                return Err(HookError::authentication(AuthErrorCode::UnsupportedBinding));
            };
            let www_auth = www_authenticate(&challenge);
            if challenge.status == 403 {
                if let Some(header) = www_auth
                    && let Some(scopes) = AuthorizationManager::parse_insufficient_scope(header)
                {
                    return Err(
                        HookError::authentication(AuthErrorCode::InteractionRequired)
                            .with_required_scopes(&scopes),
                    );
                }
                return Err(HookError::authentication(AuthErrorCode::AccessDenied));
            }
            if challenge.status != 401 {
                return Err(HookError::authentication(AuthErrorCode::AccessDenied));
            }

            let identity = credential_identity(
                target.backend_id(),
                target.purpose(),
                resource,
                target.issuer(),
                target.client_id(),
                target.scopes(),
            )
            .map_err(|_| HookError::authentication(AuthErrorCode::InvalidConfiguration))?;

            match flow {
                OAuthFlow::ClientCredentials => {
                    let client_id = target.client_id().ok_or_else(|| {
                        HookError::authentication(AuthErrorCode::InvalidConfiguration)
                    })?;
                    let manager = self
                        .machine_manager(&identity, resource, client_id, target.client_secret_ref())
                        .await?;
                    self.acquire_machine_token(&manager, target.issuer(), target.scopes(), true)
                        .await?;
                    Ok(())
                }
                OAuthFlow::AuthorizationCodePkce => {
                    let store = KitCredentialStore::new(&self.storage, &identity);
                    let current_token = store
                        .load_credentials()
                        .await
                        .ok()
                        .flatten()
                        .and_then(|c| c.access_token);
                    refresh_interactive_token(
                        &self.storage,
                        &store,
                        resource,
                        target.issuer(),
                        www_auth,
                        current_token.as_deref(),
                        self.http_client.as_ref(),
                    )
                    .await?;
                    self.preparations.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }
                _ => Err(HookError::authentication(AuthErrorCode::UnsupportedBinding)),
            }
        })
    }

    fn preparations(&self, _context: &AuthContext) -> u64 {
        self.preparations.load(Ordering::Relaxed)
    }
}

/// Handles HTTP hooks without an explicit `authentication` block in `hooks.json`.
/// If the user has logged in via `kit hooks login <id>`, injects and refreshes
/// the stored OAuth token; otherwise leaves requests unauthenticated.
struct UnboundOAuthProvider {
    storage: CredentialStorage,
    http_client: Option<reqwest::Client>,
    preparations: AtomicU64,
}

impl UnboundOAuthProvider {
    fn new(storage: CredentialStorage, http_client: Option<reqwest::Client>) -> Self {
        Self {
            storage,
            http_client,
            preparations: AtomicU64::new(0),
        }
    }
}

impl AuthProvider for UnboundOAuthProvider {
    fn credential(
        &self,
        context: AuthContext,
    ) -> LocalFuture<'_, Result<Option<BearerCredential>, HookError>> {
        Box::pin(async move {
            let target = context.target()?;
            let resource = target.destination().as_str();
            let identity = credential_identity(
                target.backend_id(),
                target.purpose(),
                resource,
                None,
                None,
                &[],
            )
            .map_err(|_| HookError::authentication(AuthErrorCode::InvalidConfiguration))?;
            let store = KitCredentialStore::new(&self.storage, &identity);
            let Some(stored) = store.load_credentials().await.map_err(HookError::from)? else {
                return Ok(None);
            };
            if stored.has_valid_token()
                && let Some(token) = stored.access_token
            {
                return Ok(Some(BearerCredential {
                    token,
                    attempt_id: format!("ahp-unbound-{}", stored.expires_at.unwrap_or_default()),
                }));
            }
            if stored.refresh_token.is_some() {
                let refreshed = refresh_interactive_token(
                    &self.storage,
                    &store,
                    resource,
                    stored.issuer.as_deref(),
                    None,
                    None,
                    self.http_client.as_ref(),
                )
                .await?;
                if let Some(token) = refreshed.access_token {
                    self.preparations.fetch_add(1, Ordering::Relaxed);
                    return Ok(Some(BearerCredential {
                        token,
                        attempt_id: format!(
                            "ahp-unbound-{}",
                            refreshed.expires_at.unwrap_or_default()
                        ),
                    }));
                }
            }
            Ok(None)
        })
    }

    fn challenge(
        &self,
        context: AuthContext,
        challenge: AuthChallenge,
    ) -> LocalFuture<'_, Result<(), HookError>> {
        Box::pin(async move {
            let target = context.target()?;
            let www_auth = www_authenticate(&challenge);
            if challenge.status == 403 {
                if let Some(header) = www_auth
                    && let Some(scopes) = AuthorizationManager::parse_insufficient_scope(header)
                {
                    return Err(
                        HookError::authentication(AuthErrorCode::InteractionRequired)
                            .with_required_scopes(&scopes),
                    );
                }
                return Err(HookError::authentication(AuthErrorCode::AccessDenied));
            }
            if challenge.status != 401 {
                return Err(HookError::authentication(AuthErrorCode::AccessDenied));
            }
            let resource = target.destination().as_str();
            let identity = credential_identity(
                target.backend_id(),
                target.purpose(),
                resource,
                None,
                None,
                &[],
            )
            .map_err(|_| HookError::authentication(AuthErrorCode::InvalidConfiguration))?;
            let store = KitCredentialStore::new(&self.storage, &identity);
            let stored = store.load_credentials().await.map_err(HookError::from)?;
            if let Some(stored) = stored
                && stored.refresh_token.is_some()
            {
                refresh_interactive_token(
                    &self.storage,
                    &store,
                    resource,
                    stored.issuer.as_deref(),
                    www_auth,
                    stored.access_token.as_deref(),
                    self.http_client.as_ref(),
                )
                .await?;
                self.preparations.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            Err(HookError::authentication(
                AuthErrorCode::InteractionRequired,
            ))
        })
    }

    fn preparations(&self, _context: &AuthContext) -> u64 {
        self.preparations.load(Ordering::Relaxed)
    }
}

/// Options for interactive `kit hooks login <hook-id>`.
#[derive(Clone, Debug, Default)]
pub struct HookLoginOptions {
    pub client_id: Option<String>,
    pub client_metadata_url: Option<String>,
    pub dynamic_registration: bool,
    pub scopes: Vec<String>,
    pub no_browser: bool,
}

impl HookLoginOptions {
    fn validate(&self) -> Result<(), String> {
        if self.dynamic_registration && self.client_metadata_url.is_some() {
            return Err(
                "`--dynamic-registration` and `--client-metadata-url` cannot be combined".into(),
            );
        }
        if self.dynamic_registration && self.client_id.is_some() {
            return Err("`--dynamic-registration` and `--client-id` cannot be combined".into());
        }
        Ok(())
    }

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

enum HookAuthDescriptor<'a> {
    Stdio,
    ExplicitHeader,
    Bearer,
    OAuthClientCredentials {
        url: &'a str,
        oauth: &'a AuthenticationOauth,
    },
    OAuthInteractive {
        url: &'a str,
        resource: &'a str,
        issuer: Option<&'a str>,
        client_id: Option<&'a str>,
        scopes: Vec<String>,
    },
    Unknown,
}

fn describe_backend(backend: &Backend) -> HookAuthDescriptor<'_> {
    let BackendTransport::Http(http) = &backend.transport else {
        return match &backend.transport {
            BackendTransport::Stdio(_) => HookAuthDescriptor::Stdio,
            _ => HookAuthDescriptor::Unknown,
        };
    };
    let has_explicit_auth_header = match &http.headers {
        Presence::Present(headers) => headers
            .0
            .keys()
            .any(|name| name.eq_ignore_ascii_case("authorization")),
        Presence::Missing => false,
    };
    if has_explicit_auth_header {
        return HookAuthDescriptor::ExplicitHeader;
    }
    match &backend.authentication {
        Presence::Missing => HookAuthDescriptor::OAuthInteractive {
            url: &http.url,
            resource: &http.url,
            issuer: None,
            client_id: None,
            scopes: Vec::new(),
        },
        Presence::Present(auth) => match auth.as_ref() {
            Authentication::Bearer(_) => HookAuthDescriptor::Bearer,
            Authentication::Oauth(oauth) => match &oauth.flow {
                AuthenticationOauthFlow::ClientCredentials => {
                    HookAuthDescriptor::OAuthClientCredentials {
                        url: &http.url,
                        oauth,
                    }
                }
                AuthenticationOauthFlow::AuthorizationCodePkce => {
                    let scopes = match &oauth.scopes {
                        Presence::Present(scopes) => scopes.clone(),
                        Presence::Missing => Vec::new(),
                    };
                    HookAuthDescriptor::OAuthInteractive {
                        url: &http.url,
                        resource: &oauth.resource,
                        issuer: Some(&oauth.issuer),
                        client_id: Some(&oauth.client_id),
                        scopes,
                    }
                }
                AuthenticationOauthFlow::Unknown(_) => HookAuthDescriptor::Unknown,
            },
        },
    }
}

fn find_backend<'a>(
    registration: &'a agenthooksprotocol::Registration,
    hook_id: &str,
) -> Result<&'a Backend, String> {
    registration
        .hooks
        .iter()
        .find(|backend| backend.id.as_str() == hook_id)
        .map(Box::as_ref)
        .ok_or_else(|| format!("unknown hook backend `{hook_id}`"))
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn format_expiry(expires_at: Option<u64>) -> String {
    let Some(exp) = expires_at else {
        return "unknown expiry".into();
    };
    let now = now_unix_secs();
    if exp <= now {
        "expired".into()
    } else {
        let remaining = exp.saturating_sub(now);
        if remaining >= 3600 {
            format!(
                "valid ({}h {}m remaining)",
                remaining / 3600,
                (remaining % 3600) / 60
            )
        } else if remaining >= 60 {
            format!("valid ({}m remaining)", remaining / 60)
        } else {
            format!("valid ({remaining}s remaining)")
        }
    }
}

/// Lists all configured hook backends and their authentication status.
pub async fn list_hooks(root: &Path, storage: &CredentialStorage) -> Result<String, String> {
    hook_status(root, None, storage).await
}

/// Shows authentication status for one or all configured hook backends.
pub async fn hook_status(
    root: &Path,
    hook_id: Option<&str>,
    storage: &CredentialStorage,
) -> Result<String, String> {
    let Some(registration) = super::load_registration(root) else {
        return match hook_id {
            Some(id) => Err(format!("no hooks configured; unknown hook backend `{id}`")),
            None => Ok("No agent hooks configured.\n".into()),
        };
    };

    let backends: Vec<&Backend> = match hook_id {
        Some(id) => vec![find_backend(&registration, id)?],
        None => registration.hooks.iter().map(Box::as_ref).collect(),
    };
    if backends.is_empty() {
        return Ok("No agent hooks configured.\n".into());
    }

    let mut lines = Vec::new();
    for backend in backends {
        let id = backend.id.as_str();
        match describe_backend(backend) {
            HookAuthDescriptor::Stdio => {
                lines.push(format!("{id}: stdio (no HTTP authentication)"));
            }
            HookAuthDescriptor::ExplicitHeader => {
                lines.push(format!("{id}: http (explicit Authorization header)"));
            }
            HookAuthDescriptor::Bearer => {
                lines.push(format!("{id}: http (static bearer)"));
            }
            HookAuthDescriptor::OAuthClientCredentials { url, oauth } => {
                lines.push(format!(
                    "{id}: http (oauth client_credentials, issuer={}, client_id={}, url={url})",
                    oauth.issuer, oauth.client_id
                ));
            }
            HookAuthDescriptor::OAuthInteractive {
                url,
                resource,
                issuer,
                client_id,
                scopes,
            } => {
                let identity = credential_identity(
                    id,
                    AuthPurpose::Event,
                    resource,
                    issuer,
                    client_id,
                    &scopes,
                )?;
                let store = KitCredentialStore::new(storage, &identity);
                let stored = store
                    .load_credentials()
                    .await
                    .map_err(|error| error.to_string())?;
                let mode = if issuer.is_some() {
                    "oauth authorization_code_pkce"
                } else {
                    "http (unbound / discoverable oauth)"
                };
                match stored {
                    Some(creds) => {
                        let status = if creds.has_valid_token() {
                            format_expiry(creds.expires_at)
                        } else if creds.refresh_token.is_some() {
                            "expired (refresh token stored)".into()
                        } else {
                            "expired (re-login required)".into()
                        };
                        let issuer_display =
                            creds.issuer.as_deref().or(issuer).unwrap_or("unknown");
                        let scope_display = creds
                            .scope
                            .as_deref()
                            .filter(|s| !s.is_empty())
                            .map(|s| format!(", scopes={s}"))
                            .unwrap_or_default();
                        lines.push(format!(
                            "{id}: {mode} — signed in ({status}, issuer={issuer_display}, url={url}{scope_display})"
                        ));
                    }
                    None => {
                        lines.push(format!("{id}: {mode} — not signed in (url={url})"));
                    }
                }
            }
            HookAuthDescriptor::Unknown => {
                lines.push(format!("{id}: unsupported transport or authentication"));
            }
        }
    }
    Ok(format!("{}\n", lines.join("\n")))
}

/// Clears stored interactive OAuth credentials for `hook_id`.
pub async fn hook_logout(
    root: &Path,
    hook_id: &str,
    storage: &CredentialStorage,
) -> Result<String, String> {
    let registration = super::load_registration(root)
        .ok_or_else(|| format!("no hooks configured; unknown hook backend `{hook_id}`"))?;
    let backend = find_backend(&registration, hook_id)?;
    let HookAuthDescriptor::OAuthInteractive {
        resource,
        issuer,
        client_id,
        scopes,
        ..
    } = describe_backend(backend)
    else {
        return Err(format!(
            "hook `{hook_id}` does not use interactive OAuth credentials"
        ));
    };
    let identity = credential_identity(
        hook_id,
        AuthPurpose::Event,
        resource,
        issuer,
        client_id,
        &scopes,
    )?;
    let store = KitCredentialStore::new(storage, &identity);
    let existed = store
        .clear_credentials()
        .await
        .map_err(|error| error.to_string())?;
    if existed {
        Ok(format!("Cleared OAuth credentials for hook `{hook_id}`.\n"))
    } else {
        Ok(format!(
            "No stored OAuth credentials found for hook `{hook_id}`.\n"
        ))
    }
}

/// Performs interactive Authorization Code + PKCE S256 login for `hook_id`.
pub async fn hook_login(
    root: &Path,
    hook_id: &str,
    storage: &CredentialStorage,
    options: HookLoginOptions,
) -> Result<String, String> {
    let no_browser = options.no_browser;
    hook_login_with_handler(
        root,
        hook_id,
        storage,
        options,
        None,
        move |auth_url| async move {
            println!("Authorize hook `{hook_id}` by visiting:\n  {auth_url}");
            if !no_browser {
                let url_owned = auth_url.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    crate::provider::openai_auth::open_browser_bounded(&url_owned);
                })
                .await;
            }
            Ok(())
        },
    )
    .await
}

pub(crate) async fn hook_login_with_handler<F, Fut>(
    root: &Path,
    hook_id: &str,
    storage: &CredentialStorage,
    options: HookLoginOptions,
    http_client: Option<reqwest::Client>,
    on_authorize_url: F,
) -> Result<String, String>
where
    F: FnOnce(String) -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    options.validate()?;
    let registration = super::load_registration(root)
        .ok_or_else(|| format!("no hooks configured; unknown hook backend `{hook_id}`"))?;
    let backend = find_backend(&registration, hook_id)?;

    let (url, resource, configured_issuer, configured_client_id, configured_scopes) =
        match describe_backend(backend) {
            HookAuthDescriptor::OAuthInteractive {
                url,
                resource,
                issuer,
                client_id,
                scopes,
            } => (url, resource, issuer, client_id, scopes),
            HookAuthDescriptor::OAuthClientCredentials { .. } => {
                return Err(format!(
                    "hook `{hook_id}` uses client_credentials flow and authenticates automatically without interactive login"
                ));
            }
            HookAuthDescriptor::Bearer => {
                return Err(format!(
                    "hook `{hook_id}` uses static bearer authentication and does not support interactive OAuth login"
                ));
            }
            HookAuthDescriptor::ExplicitHeader => {
                return Err(format!(
                    "hook `{hook_id}` uses an explicit Authorization header and does not support interactive OAuth login"
                ));
            }
            HookAuthDescriptor::Stdio => {
                return Err(format!(
                    "hook `{hook_id}` uses stdio transport and does not support OAuth"
                ));
            }
            HookAuthDescriptor::Unknown => {
                return Err(format!(
                    "hook `{hook_id}` uses an unsupported transport or authentication flow"
                ));
            }
        };

    let identity = credential_identity(
        hook_id,
        AuthPurpose::Event,
        resource,
        configured_issuer,
        configured_client_id,
        &configured_scopes,
    )?;
    let store = KitCredentialStore::new(storage, &identity);

    let manager = build_manager(resource, http_client.as_ref())
        .map_err(|error| format!("OAuth setup failed: {error}"))?
        .with_credential_store(Arc::new(store));

    // 1. Discover metadata (AS directly if issuer configured, else PRM -> AS).
    let as_metadata = if let Some(issuer) = configured_issuer {
        manager
            .discover_metadata(Some(issuer))
            .await
            .map_err(|error| format!("OAuth metadata discovery failed: {error}"))?
    } else {
        // Probe the hook endpoint for a 401 WWW-Authenticate resource_metadata hint first.
        let www_auth = probe_www_authenticate(url, http_client.as_ref()).await;
        if let Some(header) = www_auth.as_deref() {
            manager
                .handle_unauthorized(Some(header))
                .await
                .map_err(|error| format!("OAuth discovery failed: {error}"))?;
        } else {
            let _ = manager.discover_protected_resource_metadata(None).await;
            manager
                .discover_metadata(None)
                .await
                .map_err(|error| format!("OAuth metadata discovery failed: {error}"))?;
        }
        manager
            .authorization_metadata()
            .await
            .ok_or_else(|| "OAuth authorization metadata unavailable after discovery".to_owned())?
    };

    // 2. Bind loopback callback listener.
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|error| format!("could not bind OAuth callback listener: {error}"))?;
    let callback_addr = listener
        .local_addr()
        .map_err(|error| format!("could not inspect OAuth callback listener: {error}"))?;
    let redirect_uri = format!("http://{callback_addr}/callback");

    // 3. Determine scopes: explicit CLI override -> configured -> PRM scopes_supported -> empty.
    let effective_scopes: Vec<String> = if !options.scopes.is_empty() {
        options.scopes.clone()
    } else if !configured_scopes.is_empty() {
        configured_scopes.clone()
    } else if let Some(prm) = manager.protected_resource_metadata().await
        && let Some(prm_scopes) = prm.scopes_supported
    {
        prm_scopes
    } else {
        Vec::new()
    };

    // 4. Register or configure client following MCP 2025-11-25 precedence:
    //    pre-registered -> CIMD (when AS advertises support) -> RFC 7591 DCR.
    let explicit_client_id = configured_client_id
        .map(str::to_owned)
        .or_else(|| options.client_id.clone());
    let cimd_supported = as_metadata
        .client_id_metadata_document_supported
        .unwrap_or(false);
    let registration_client_id = if let Some(client_id) = explicit_client_id {
        Some(client_id)
    } else if cimd_supported {
        options.metadata_url().map(str::to_owned)
    } else {
        None
    };

    let client_metadata = ClientMetadata {
        client_id: registration_client_id,
        client_name: Some("Kit".into()),
        redirect_uris: vec![redirect_uri.clone()],
        grant_types: Some(vec!["authorization_code".into(), "refresh_token".into()]),
        response_types: Some(vec!["code".into()]),
        token_endpoint_auth_method: Some("none".into()),
        scope: (!effective_scopes.is_empty()).then(|| effective_scopes.join(" ")),
        ..ClientMetadata::default()
    };

    manager
        .register_client(client_metadata)
        .await
        .map_err(|error| format!("OAuth client registration failed: {error}"))?;

    // 5. Generate PKCE S256 authorization URL.
    let scope_refs = effective_scopes
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let auth_url = manager
        .get_authorization_url(&scope_refs, &redirect_uri)
        .await
        .map_err(|error| format!("could not create OAuth authorization URL: {error}"))?;

    on_authorize_url(auth_url.url).await?;

    // 6. Wait for loopback callback and exchange code for tokens.
    let creds = timeout(FLOW_TIMEOUT, wait_and_exchange(&listener, &manager))
        .await
        .map_err(|_| "OAuth callback timed out".to_owned())??;

    let expiry = format_expiry(creds.expires_at);
    Ok(format!(
        "Authenticated hook `{hook_id}` (issuer={}, {expiry}).\n",
        creds.issuer.as_deref().unwrap_or(&as_metadata.issuer)
    ))
}

async fn probe_www_authenticate(
    url: &str,
    http_client: Option<&reqwest::Client>,
) -> Option<String> {
    let client = match http_client {
        Some(client) => client.clone(),
        None => reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()
            .ok()?,
    };
    let response = client.get(url).send().await.ok()?;
    if response.status().as_u16() != 401 {
        return None;
    }
    response
        .headers()
        .get("www-authenticate")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

async fn wait_and_exchange(
    listener: &TcpListener,
    manager: &AuthorizationManager,
) -> Result<StoredCredentials, String> {
    let address = listener
        .local_addr()
        .map_err(|error| format!("could not inspect OAuth callback: {error}"))?;
    loop {
        let (mut stream, _) = listener
            .accept()
            .await
            .map_err(|error| format!("OAuth callback accept failed: {error}"))?;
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

        let callback_url = format!("http://{address}{target}");
        let parsed = url::Url::parse(&callback_url)
            .map_err(|error| format!("invalid OAuth callback URL: {error}"))?;

        if let Some((_, error_code)) = parsed.query_pairs().find(|(k, _)| k == "error") {
            let description = parsed
                .query_pairs()
                .find(|(k, _)| k == "error_description")
                .map(|(_, v)| v.into_owned());
            respond(&mut stream, false, description.as_deref()).await;
            return Err(match description {
                Some(desc) => format!("OAuth authorization failed ({error_code}): {desc}"),
                None => format!("OAuth authorization failed: {error_code}"),
            });
        }

        let code = parsed
            .query_pairs()
            .find(|(k, _)| k == "code")
            .map(|(_, v)| v.into_owned())
            .unwrap_or_default();
        let state = parsed
            .query_pairs()
            .find(|(k, _)| k == "state")
            .map(|(_, v)| v.into_owned())
            .unwrap_or_default();

        match manager.exchange_code_for_token(&code, &state).await {
            Ok(creds) => {
                respond(&mut stream, true, None).await;
                return Ok(creds);
            }
            Err(error) => {
                respond(
                    &mut stream,
                    false,
                    Some("Sign-in expired, was rejected, or could not be saved."),
                )
                .await;
                return Err(format!("OAuth token exchange failed: {error}"));
            }
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
#[path = "auth_tests.rs"]
mod tests;
