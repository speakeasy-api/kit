//! OAuth 2.1 and bearer authentication for Agent Hooks Protocol backends.
//!
//! Kit owns grant lifetimes; agenthooksprotocol handles discovery and exchange.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex},
};

use crate::oauth::machine::{ACQUISITION_TIMEOUT, Sessions, exchange, resolve_secret_ref};
use agenthooksprotocol::{
    adapters::registered::{
        AuthChallenge, AuthContext, AuthProvider, AuthPurpose, BearerCredential, HeaderContext,
        HeaderResolver, HeaderSource,
    },
    auth::{
        AuthBinding, AuthError, AuthErrorCode, AuthProviders, AuthTarget, AuthorizationManager,
        AuthorizationMetadata, BearerAuth, ClientMetadata, InMemoryCredentialStore, OAuthFlow,
        StoredCredentials,
    },
    client::{HookError, LocalFuture},
};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::{
    credentials::{CredentialEntry, CredentialStorage},
    oauth::{self, Authority, BrowserClaim, Claim, Intent, new_generation},
};

mod commands;
mod discovery;

pub use commands::{HookLoginOptions, hook_login, hook_logout, hook_status, list_hooks};
pub(super) use commands::{
    interactive_login_backend_ids, warn_unsupported_interactive_upload_bindings,
};
use discovery::{build_manager, discover_for_manager};

const NAMESPACE: &str = "ahp-oauth";
const INDEX_NAMESPACE: &str = "ahp-oauth-index";

/// Token attempts rotate independently of the enclosing login lease. A delayed
/// 401 must not retire a newer token or cancel a pending browser upgrade.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredHookGrant {
    generation: String,
    credentials: StoredCredentials,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    token_endpoint_auth_method: Option<String>,
}

impl oauth::Grant for StoredHookGrant {
    const NAMESPACE: &'static str = NAMESPACE;
    const LEGACY_HAS_GENERATION: bool = true;

    fn decode_legacy(bytes: &[u8]) -> serde_json::Result<Self> {
        let shape: serde_json::Value = serde_json::from_slice(bytes)?;
        if shape.get("generation").is_some() || shape.get("credentials").is_some() {
            return serde_json::from_slice(bytes);
        }
        let credentials: StoredCredentials = serde_json::from_value(shape)?;
        Ok(Self {
            generation: format!("legacy-{}", credentials.expires_at.unwrap_or_default()),
            credentials,
            token_endpoint_auth_method: None,
        })
    }
}

impl StoredHookGrant {
    fn new(
        credentials: StoredCredentials,
        token_endpoint_auth_method: Option<String>,
    ) -> Result<Self, String> {
        Ok(Self {
            generation: new_generation()?,
            credentials,
            token_endpoint_auth_method,
        })
    }

    fn bearer(self) -> Result<Option<BearerCredential>, HookError> {
        let token = self
            .credentials
            .access_token
            .ok_or_else(interaction_required)?;
        Ok(Some(BearerCredential {
            token,
            attempt_id: self.generation,
        }))
    }
}

struct KitCredentialStore {
    storage: CredentialStorage,
    owner: String,
    authority: Authority<StoredHookGrant>,
}

impl KitCredentialStore {
    fn for_hook(storage: &CredentialStorage, owner: &str, identity: &str) -> Self {
        let identity = format!("{owner}\0{identity}");
        Self {
            storage: storage.clone(),
            owner: owner.to_owned(),
            authority: Authority::new(storage, identity, None),
        }
    }

    async fn load_grant(&self) -> Result<Option<StoredHookGrant>, AuthError> {
        self.authority
            .grant_snapshot()
            .await
            .map_err(AuthError::CredentialStore)
    }

    async fn required_grant(&self) -> Result<StoredHookGrant, HookError> {
        self.load_grant()
            .await
            .map_err(map_auth_error)?
            .ok_or_else(interaction_required)
    }

    // Exchange ownership always precedes storage operations, never the reverse.
    async fn lock_current(
        &self,
    ) -> Result<
        (
            crate::credentials::CredentialRefreshLock,
            oauth::Lease<StoredHookGrant>,
            StoredHookGrant,
        ),
        HookError,
    > {
        let gate = self
            .storage
            .lock_exchange(NAMESPACE, self.authority.identity())
            .await
            .map_err(|_| provider_failed())?;
        let (lease, grant) = self
            .authority
            .active_grant()
            .await
            .map_err(|_| provider_failed())?
            .ok_or_else(interaction_required)?;
        Ok((gate, lease, grant))
    }

    // The SDK also calls challenge on notifications and terminal rejections.
    // Retire the rejected attempt now; only acquire if a replay actually occurs.
    async fn reject(&self, challenge: &AuthChallenge) -> Result<(), HookError> {
        let (_gate, lease, mut current) = self.lock_current().await?;
        if challenge.attempt_id.as_deref() != Some(current.generation.as_str()) {
            return Ok(());
        }
        let renewable = current.credentials.refresh_token.is_some();
        current.credentials.access_token = None;
        current.credentials.expires_at = None;
        current.generation = new_generation().map_err(|_| provider_failed())?;
        if !lease.rotate(current).await.map_err(|_| provider_failed())? || !renewable {
            return Err(interaction_required());
        }
        Ok(())
    }

    // Keep logout excluded between the grant write and the revision notification.
    // A failed notification does not undo an already committed grant.
    async fn commit(
        &self,
        claim: &BrowserClaim<StoredHookGrant>,
        grant: StoredHookGrant,
    ) -> Result<Option<String>, String> {
        if !self.storage.is_persistent() {
            claim.commit(grant).await?;
            return Ok(None);
        }
        let marker = revision_marker(&self.storage, &self.owner)?;
        let scope = oauth::refresh_scope(&self.storage).await?;
        scope.clone().scope(claim.commit(grant)).await?;
        Ok(scope.run(move || publish_revision(&marker)).await.err())
    }

    // Index before admitting a claim so logout can fence even a first login
    // after the configuration changes. No backend lock spans browser consent.
    async fn claim(&self) -> Result<BrowserClaim<StoredHookGrant>, String> {
        let scope = oauth::refresh_scope(&self.storage).await?;
        let index = self.storage.entry(INDEX_NAMESPACE, &self.owner);
        let identity = self.authority.identity().to_owned();
        let owner = self.owner.clone();
        let persistent = self.storage.is_persistent();
        let keychain = matches!(self.storage, CredentialStorage::Keychain);
        scope
            .clone()
            .run(move || {
                record_hook_identity_blocking(&index, &identity)?;
                if persistent {
                    index.require_disk().map_err(|e| e.to_string())?;
                }
                if keychain {
                    ensure_opt_in(&keychain_marker(&owner)?)?;
                }
                Ok(())
            })
            .await?;
        scope
            .scope(async {
                let active = self.authority.active().await?;
                match self
                    .authority
                    .claim(Intent::Challenge(active.as_ref()))
                    .await?
                {
                    Claim::Owned(claim) => Ok(claim),
                    Claim::Pending(seconds) => Err(format!(
                        "OAuth login already in progress; retry in {seconds}s"
                    )),
                }
            })
            .await
    }

    // After a failed store read, only an independently verifiable absence of
    // Keychain opt-in permits guest delivery. Filesystem errors are not absence.
    fn has_recorded_grant(&self) -> bool {
        !matches!(self.storage, CredentialStorage::Keychain)
            || !matches!(
                keychain_marker(&self.owner)
                    .and_then(|entry| entry.load().map_err(|e| e.to_string())),
                Ok(None)
            )
    }
}

// One non-secret revision per registration. Logout can remove even a malformed
// revision without touching unrelated registrations or decoding a shared file.
fn keychain_marker(owner: &str) -> Result<CredentialEntry, String> {
    let home =
        crate::credentials::os_user_data_dir().ok_or("cannot locate Keychain hook markers")?;
    Ok(CredentialStorage::Filesystem(home.join(".kit-auth")).entry("ahp-oauth-optin", owner))
}

// An empty marker records opt-in without advertising a successful login.
fn ensure_opt_in(marker: &CredentialEntry) -> Result<(), String> {
    if marker.load().map_err(|e| e.to_string())?.is_none() {
        marker.save(&[]).map_err(|e| e.to_string())?;
    }
    marker.require_disk().map_err(|e| e.to_string())
}

fn read_revision(marker: &CredentialEntry) -> Option<u64> {
    match marker.load().ok()? {
        None => Some(0),
        Some(bytes) if bytes.is_empty() => Some(0),
        Some(bytes) => bytes
            .as_slice()
            .first_chunk()
            .copied()
            .map(u64::from_le_bytes),
    }
}

fn publish_revision(marker: &CredentialEntry) -> Result<(), String> {
    marker
        .save(new_generation()?.as_bytes())
        .and_then(|()| marker.require_disk())
        .map_err(|error| format!("could not publish hook revision: {error}"))
}

/// Observe explicit login and logout at host lifecycle boundaries. The SDK
/// queries the cached count without performing I/O inside preparations().
#[derive(Default)]
pub(super) struct Preparations(HashMap<String, Revision>);
struct Revision {
    marker: CredentialEntry,
    last: Mutex<u64>,
    count: std::sync::atomic::AtomicU64,
}

impl Preparations {
    pub(super) fn new(
        storage: &CredentialStorage,
        owners: &super::RegistrationOwners,
        interactive: &HashSet<String>,
    ) -> Self {
        Self(
            interactive
                .iter()
                .filter_map(|id| {
                    let marker = revision_marker(storage, owners.key(id)).ok()?;
                    let last = Mutex::new(read_revision(&marker).unwrap_or_default());
                    Some((
                        id.clone(),
                        Revision {
                            marker,
                            last,
                            count: Default::default(),
                        },
                    ))
                })
                .collect(),
        )
    }
    pub(super) fn observe(&self) {
        for revision in self.0.values() {
            // Overlapping lifecycle events can share one observation. A failed
            // read must not look like logout followed by another login.
            if let Ok(mut last) = revision.last.try_lock()
                && let Some(current) = read_revision(&revision.marker)
                && *last != current
            {
                *last = current;
                revision
                    .count
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }
    fn count(&self, id: &str) -> u64 {
        self.0.get(id).map_or(0, |revision| {
            revision.count.load(std::sync::atomic::Ordering::Relaxed)
        })
    }
}

fn revision_marker(storage: &CredentialStorage, owner: &str) -> Result<CredentialEntry, String> {
    if matches!(storage, CredentialStorage::Keychain) {
        keychain_marker(owner)
    } else {
        Ok(storage.entry("ahp-oauth-optin", owner))
    }
}

fn indexed_identities(index: &CredentialEntry) -> Result<BTreeSet<String>, String> {
    match index.load().map_err(|error| error.to_string())? {
        Some(raw) => serde_json::from_slice(&raw)
            .map_err(|error| format!("invalid hook OAuth index: {error}")),
        None => Ok(BTreeSet::new()),
    }
}

fn record_hook_identity_blocking(index: &CredentialEntry, identity: &str) -> Result<(), String> {
    let mut identities = indexed_identities(index)?;
    if identities.insert(identity.to_owned()) {
        let bytes = serde_json::to_vec(&identities).map_err(|error| error.to_string())?;
        index.save(&bytes).map_err(|error| error.to_string())?;
    }
    Ok(())
}

async fn clear_indexed_hook_identities(
    storage: &CredentialStorage,
    owner: &str,
    additional_identity: Option<&str>,
) -> Result<bool, AuthError> {
    let scope = oauth::refresh_scope(storage)
        .await
        .map_err(AuthError::CredentialStore)?;
    let storage = storage.clone();
    let owner = owner.to_owned();
    let additional = additional_identity.map(|identity| format!("{owner}\0{identity}"));
    scope
        .run(move || {
            let index = storage.entry(INDEX_NAMESPACE, &owner);
            let mut errors = Vec::new();
            let mut identities = indexed_identities(&index).unwrap_or_else(|error| {
                errors.push(error);
                BTreeSet::new()
            });
            identities.extend(additional);
            let delete = |entry: &CredentialEntry| {
                let deleted = entry.delete().map_err(|error| error.to_string())?;
                if storage.is_persistent() {
                    entry.require_disk().map_err(|error| error.to_string())?;
                }
                Ok::<_, String>(deleted)
            };
            let mut any_deleted = false;
            let prefix = format!("{owner}\0");
            for id in identities {
                if !id.starts_with(&prefix) {
                    errors.push("invalid registration in hook OAuth index".to_owned());
                    continue;
                }
                match delete(&storage.entry(NAMESPACE, &id)) {
                    Ok(deleted) => any_deleted |= deleted,
                    Err(error) => errors.push(error),
                }
            }
            // Keep the index (including failed entries) for a safe, idempotent retry.
            if !errors.is_empty() {
                return Err(format!("incomplete hook logout: {}", errors.join("; ")));
            }
            delete(&index)?;
            if storage.is_persistent() {
                delete(&revision_marker(&storage, &owner)?).map_err(|error| {
                    format!(
                        "could not remove hook marker; repair storage and retry logout: {error}"
                    )
                })?;
            }
            Ok(any_deleted)
        })
        .await
        .map_err(AuthError::CredentialStore)
}

fn purpose_key(purpose: AuthPurpose) -> &'static str {
    match purpose {
        AuthPurpose::Event => "event",
        AuthPurpose::Upload => "upload",
    }
}

/// Canonicalizes an HTTP hook destination URL using the same `url::Url` parser
/// that AHP uses at runtime so CLI and delivery keys always match.
fn canonical_destination(raw: &str) -> Result<String, String> {
    let parsed =
        url::Url::parse(raw).map_err(|error| format!("invalid hook destination URL: {error}"))?;
    Ok(parsed.to_string())
}

/// Computes the canonical credential identity for an AHP OAuth binding.
///
/// Binds the credential to the canonical delivery destination as well as the
/// OAuth resource, issuer, client ID, and normalized scope set so grants cannot
/// follow a hook to a different destination or be split by scope reordering.
fn credential_identity(
    backend_id: &str,
    purpose: AuthPurpose,
    destination: &str,
    resource: &str,
    issuer: Option<&str>,
    client_id: Option<&str>,
    preset_scopes: Option<&[String]>,
) -> Result<String, String> {
    let canonical_dest = canonical_destination(destination)?;
    let scopes = preset_scopes.map(|values| values.iter().collect::<BTreeSet<_>>());
    let encoded_scopes = serde_json::to_string(&scopes)
        .map_err(|error| format!("could not encode OAuth scopes: {error}"))?;
    Ok(format!(
        "{backend_id}\0{}\0{canonical_dest}\0{resource}\0{}\0{}\0{encoded_scopes}",
        purpose_key(purpose),
        issuer.unwrap_or_default(),
        client_id.unwrap_or_default(),
    ))
}

const CONFIDENTIAL_METHODS: [&str; 2] = ["client_secret_basic", "client_secret_post"];

fn supports_method(meta: &AuthorizationMetadata, method: &str) -> bool {
    meta.token_endpoint_auth_methods_supported
        .as_ref()
        .is_none_or(|methods| methods.iter().any(|candidate| candidate == method))
}

fn confidential_method(
    meta: &AuthorizationMetadata,
    preferred: Option<&str>,
) -> Result<&'static str, String> {
    CONFIDENTIAL_METHODS.into_iter()
        .find(|method| preferred.is_none_or(|pref| pref == *method) && supports_method(meta, method))
        .ok_or_else(|| match preferred {
            Some(method) => format!("authorization server does not support requested token auth method `{method}`"),
            None => "authorization server does not support `client_secret_basic` or `client_secret_post`".into(),
        })
}

// agenthooksprotocol 0.16 erases HTTP status and headers. Only a known OAuth
// rejection is definitive; let transport failures and unknown provider codes
// follow discovery backoff. Never search the error description for codes.
fn map_auth_error(error: AuthError) -> HookError {
    if matches!(
        &error,
        AuthError::TokenExchangeFailed(_) | AuthError::TokenRefreshFailed(_)
    ) && !matches!(
        token_error_code(&error),
        Some(
            "invalid_request"
                | "invalid_client"
                | "invalid_grant"
                | "unauthorized_client"
                | "unsupported_grant_type"
                | "invalid_scope"
                | "invalid_target"
                | "access_denied"
        )
    ) {
        return HookError::authentication(AuthErrorCode::ProviderFailed);
    }
    HookError::from(error)
}

fn token_error_code(error: &AuthError) -> Option<&str> {
    let (AuthError::TokenExchangeFailed(message) | AuthError::TokenRefreshFailed(message)) = error
    else {
        return None;
    };
    // oauth2 5.0 renders StandardErrorResponse as `code[: description][ (see uri)]`.
    let response = message.strip_prefix("Server returned error response: ")?;
    let code = response.split_once(": ").map_or(response, |(code, _)| code);
    Some(code.split_once(" (see ").map_or(code, |(code, _)| code))
}

fn is_invalid_client_error(error: &AuthError) -> bool {
    token_error_code(error) == Some("invalid_client")
}

// A secret manager may mount an absolute file after initial configuration.
// Retry unavailable files via SDK backoff, not by signaling a fresh preparation.
async fn resolve_runtime_secret(reference: &str) -> Result<Zeroizing<String>, HookError> {
    resolve_secret_ref(reference).await.map_err(|_| {
        let file = reference
            .strip_prefix("file:")
            .is_some_and(|path| std::path::Path::new(path).is_absolute());
        HookError::authentication(if file {
            AuthErrorCode::ProviderFailed
        } else {
            AuthErrorCode::CredentialUnavailable
        })
    })
}

struct KitBearerResolver;

impl HeaderResolver for KitBearerResolver {
    fn resolve(&self, context: HeaderContext) -> LocalFuture<'_, Result<String, HookError>> {
        Box::pin(async move {
            let reference = match context.source {
                HeaderSource::Environment(name) => format!("env:{name}"),
                HeaderSource::Reference(reference) => reference,
            };
            Ok(resolve_runtime_secret(&reference).await?.to_string())
        })
    }
}

pub(super) fn providers(
    storage: CredentialStorage,
    owners: super::RegistrationOwners,
    preparations: Arc<Preparations>,
    http_client: Option<reqwest::Client>,
) -> AuthProviders {
    let oauth = Arc::new(HookOAuth {
        storage,
        owners,
        preparations,
        http_client,
        machine_slots: Sessions::default(),
        known_oauth_bindings: Mutex::default(),
    });
    AuthProviders::builder()
        .bearer(BearerAuth::new(Arc::new(KitBearerResolver)))
        .oauth(oauth.clone())
        .unbound(oauth)
        .build()
}

fn www_authenticate(challenge: &AuthChallenge) -> Option<&str> {
    challenge
        .headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("www-authenticate"))
        .map(|(_, v)| v.as_str())
}

/// Acquire the binding gate before any storage lock. The SDK owns delivery
/// cancellation: network I/O stays in its future, never a detached task.
async fn interactive_token(
    store: &KitCredentialStore,
    initial: StoredHookGrant,
    resource: &str,
    issuer_hint: Option<&str>,
    client_secret_ref: Option<&str>,
    http_client: Option<&reqwest::Client>,
) -> Result<StoredHookGrant, HookError> {
    if initial.credentials.has_valid_token() {
        return Ok(initial);
    }
    let (_gate, lease, current) = store.lock_current().await?;
    if current.credentials.has_valid_token() {
        return Ok(current);
    }
    if current.credentials.refresh_token.is_none() {
        return Err(interaction_required());
    }
    let grant = tokio::time::timeout(
        ACQUISITION_TIMEOUT,
        exchange_grant(
            current,
            resource,
            issuer_hint,
            client_secret_ref,
            http_client,
        ),
    )
    .await
    .map_err(|_| provider_failed())??;
    if !lease
        .rotate(grant.clone())
        .await
        .map_err(|_| provider_failed())?
    {
        return Err(interaction_required());
    }
    Ok(grant)
}

fn provider_failed() -> HookError {
    HookError::authentication(AuthErrorCode::ProviderFailed)
}
fn interaction_required() -> HookError {
    HookError::authentication(AuthErrorCode::InteractionRequired)
}

async fn exchange_grant(
    current: StoredHookGrant,
    resource: &str,
    issuer_hint: Option<&str>,
    client_secret_ref: Option<&str>,
    http_client: Option<&reqwest::Client>,
) -> Result<StoredHookGrant, HookError> {
    // A challenge cannot establish the issuer of an existing refresh token.
    let issuer = current
        .credentials
        .issuer
        .as_deref()
        .or(issuer_hint)
        .ok_or_else(interaction_required)?;
    if issuer_hint.is_some_and(|pin| pin.trim_end_matches('/') != issuer.trim_end_matches('/')) {
        return Err(interaction_required());
    }
    let manager = build_manager(resource, http_client).map_err(map_auth_error)?;
    let discovered_meta = discover_for_manager(&manager, issuer).await?;
    let mut credentials = current.credentials;
    if let Some(reference) = client_secret_ref {
        credentials.client_secret = Some(resolve_runtime_secret(reference).await?.to_string());
    }
    let client_id = credentials.client_id.clone();
    let secret = credentials.client_secret.clone();
    let manager = manager.with_credential_store(Arc::new(
        InMemoryCredentialStore::with_credentials(credentials),
    ));
    let mut active_method = if secret.is_some() {
        Some(
            confidential_method(
                &discovered_meta,
                current.token_endpoint_auth_method.as_deref(),
            )
            .map_err(|_| invalid_configuration())?,
        )
    } else {
        None
    };
    let mut refreshed = loop {
        if let (Some(method), Some(secret)) = (active_method, &secret) {
            register_confidential(&manager, &client_id, secret, method).await?;
        }
        match manager.refresh_token().await {
            Err(error)
                if active_method == Some("client_secret_basic")
                    && is_invalid_client_error(&error)
                    && supports_method(&discovered_meta, "client_secret_post") =>
            {
                active_method = Some("client_secret_post");
            }
            result => break result.map_err(map_auth_error)?,
        }
    };
    let succeeded_auth_method = active_method
        .map(str::to_owned)
        .or(current.token_endpoint_auth_method);
    if client_secret_ref.is_some() {
        refreshed.client_secret = None;
    }
    StoredHookGrant::new(refreshed, succeeded_auth_method).map_err(|_| provider_failed())
}

// Supplying an explicit client ID updates the SDK's in-memory registration.
async fn register_confidential(
    manager: &AuthorizationManager,
    client_id: &str,
    secret: &str,
    method: &str,
) -> Result<(), HookError> {
    manager
        .register_client(ClientMetadata {
            client_id: Some(client_id.to_owned()),
            client_secret: Some(secret.to_owned()),
            token_endpoint_auth_method: Some(method.to_owned()),
            ..ClientMetadata::default()
        })
        .await
        .map_err(map_auth_error)?;
    Ok(())
}

struct HookOAuth {
    storage: CredentialStorage,
    owners: super::RegistrationOwners,
    preparations: Arc<Preparations>,
    http_client: Option<reqwest::Client>,
    machine_slots: Sessions,
    // Once a grant or challenge was observed, a failed read cannot opt a hook
    // back into anonymous delivery. Never hold this lock over storage or I/O.
    known_oauth_bindings: Mutex<HashSet<String>>,
}

impl HookOAuth {
    async fn acquire_machine_token(
        &self,
        cache_key: &str,
        resource: &str,
        issuer: &str,
        client_id: &str,
        client_secret_ref: &str,
        scopes: &[String],
    ) -> Result<BearerCredential, HookError> {
        tokio::time::timeout(ACQUISITION_TIMEOUT, async {
            let mut state = self.machine_slots.lock(cache_key).await;
            if let Some(current) = state.reusable(None) {
                return Ok(BearerCredential {
                    token: current.token.to_string(),
                    attempt_id: current.generation.clone(),
                });
            }
            let secret = resolve_runtime_secret(client_secret_ref).await?;
            let mut active_method = state.preferred_method.unwrap_or("client_secret_basic");
            let mut switched = false;
            let scope_refs = scopes.iter().map(String::as_str).collect::<Vec<_>>();
            let creds = loop {
                // Install the explicit confidential registration before discovery.
                // Once a CIMD-capable issuer has been discovered, the SDK treats
                // URL-shaped client IDs as public clients and drops their secret.
                let manager =
                    build_manager(resource, self.http_client.as_ref()).map_err(map_auth_error)?;
                register_confidential(&manager, client_id, &secret, active_method).await?;
                let meta = discover_for_manager(&manager, issuer).await?;
                if !supports_method(&meta, active_method) {
                    if switched {
                        return Err(invalid_configuration());
                    }
                    active_method =
                        confidential_method(&meta, None).map_err(|_| invalid_configuration())?;
                    switched = true;
                    continue;
                }
                match exchange(manager.request_client_credentials_token(&scope_refs)).await {
                    Err(error)
                        if !switched
                            && active_method == "client_secret_basic"
                            && is_invalid_client_error(&error)
                            && supports_method(&meta, "client_secret_post") =>
                    {
                        active_method = "client_secret_post";
                        switched = true;
                    }
                    result => break result.map_err(map_auth_error)?,
                }
            };
            let token = creds.access_token.ok_or_else(provider_failed)?;
            let acquired = state
                .publish(token, creds.expires_at, active_method)
                .map_err(|_| provider_failed())?;
            Ok(BearerCredential {
                token: acquired.token.to_string(),
                attempt_id: acquired.generation.clone(),
            })
        })
        .await
        .map_err(|_| provider_failed())?
    }

    fn mark_known_oauth(&self, key: &str) {
        if let Ok(mut set) = self.known_oauth_bindings.lock() {
            set.insert(key.to_owned());
        }
    }

    fn is_known_oauth(&self, key: &str) -> bool {
        self.known_oauth_bindings
            .lock()
            .map(|set| set.contains(key))
            .unwrap_or(false)
    }
}

fn invalid_configuration() -> HookError {
    HookError::authentication(AuthErrorCode::InvalidConfiguration)
}

impl HookOAuth {
    // Use the same target and key for acquisition and rejection. A rejection
    // retires the matching attempt; the SDK decides whether to request a replay.
    async fn resolve(
        &self,
        target: &AuthTarget,
        rejection: Option<&AuthChallenge>,
    ) -> Result<Option<BearerCredential>, HookError> {
        let destination = target.destination().as_str();
        let identity = |resource| {
            credential_identity(
                target.backend_id(),
                target.purpose(),
                destination,
                resource,
                target.issuer(),
                target.client_id(),
                target.preset_scopes(),
            )
            .map_err(|_| invalid_configuration())
        };
        let upload = target.purpose() == AuthPurpose::Upload;
        let resource = match target.binding() {
            AuthBinding::Unbound if upload => return Ok(None),
            AuthBinding::Unbound => destination,
            AuthBinding::OAuth {
                flow: OAuthFlow::AuthorizationCodePkce,
                resource,
            } if !upload => resource,
            AuthBinding::OAuth {
                flow: OAuthFlow::ClientCredentials,
                resource,
            } => {
                let secret = target
                    .client_secret_ref()
                    .ok_or_else(invalid_configuration)?;
                let key = format!("{}\0{secret}", identity(resource)?);
                if let Some(challenge) = rejection {
                    self.machine_slots
                        .lock(&key)
                        .await
                        .reusable(challenge.attempt_id.as_deref());
                    return Ok(None);
                }
                return self
                    .acquire_machine_token(
                        &key,
                        resource,
                        target.issuer().ok_or_else(invalid_configuration)?,
                        target.client_id().ok_or_else(invalid_configuration)?,
                        secret,
                        target.scopes(),
                    )
                    .await
                    .map(Some);
            }
            _ => return Err(HookError::authentication(AuthErrorCode::UnsupportedBinding)),
        };
        let store = KitCredentialStore::for_hook(
            &self.storage,
            self.owners.key(target.backend_id()),
            &identity(resource)?,
        );
        let optional = matches!(target.binding(), AuthBinding::Unbound);
        let key = store.authority.identity();
        if let Some(challenge) = rejection {
            if optional {
                self.mark_known_oauth(key);
            }
            store.reject(challenge).await?;
            return Ok(None);
        }
        let grant = if optional {
            match store.load_grant().await {
                Ok(Some(grant)) => {
                    self.mark_known_oauth(key);
                    grant
                }
                Ok(None) => return Ok(None),
                Err(AuthError::CredentialStore(ref message))
                    if !message.contains("invalid OAuth credential")
                        && !self.is_known_oauth(key)
                        && !store.has_recorded_grant() =>
                {
                    tracing::warn!(
                        backend_id = target.backend_id(),
                        "credential store unavailable for anonymous hook"
                    );
                    return Ok(None);
                }
                Err(error) => return Err(map_auth_error(error)),
            }
        } else {
            store.required_grant().await?
        };
        interactive_token(
            &store,
            grant,
            resource,
            target.issuer(),
            target.client_secret_ref(),
            self.http_client.as_ref(),
        )
        .await?
        .bearer()
    }
}

impl AuthProvider for HookOAuth {
    fn preparations(&self, context: &AuthContext) -> u64 {
        self.preparations.count(&context.backend_id)
    }

    fn credential(
        &self,
        context: AuthContext,
    ) -> LocalFuture<'_, Result<Option<BearerCredential>, HookError>> {
        Box::pin(async move { self.resolve(&context.target()?, None).await })
    }

    fn challenge(
        &self,
        context: AuthContext,
        challenge: AuthChallenge,
    ) -> LocalFuture<'_, Result<(), HookError>> {
        Box::pin(async move {
            let target = context.target()?;
            if challenge.status == 401 {
                self.resolve(&target, Some(&challenge)).await?;
                return Ok(());
            }
            if challenge.status == 403
                && matches!(
                    target.binding(),
                    AuthBinding::Unbound
                        | AuthBinding::OAuth {
                            flow: OAuthFlow::AuthorizationCodePkce,
                            ..
                        }
                )
                && let Some(scopes) = www_authenticate(&challenge)
                    .and_then(AuthorizationManager::parse_insufficient_scope)
            {
                return Err(interaction_required().with_required_scopes(&scopes));
            }
            Err(HookError::authentication(AuthErrorCode::AccessDenied))
        })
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
