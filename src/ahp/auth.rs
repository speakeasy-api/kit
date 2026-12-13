//! OAuth 2.1 and bearer authentication for Agent Hooks Protocol backends.
//!
//! Kit owns grant lifetimes; agenthooksprotocol handles discovery and exchange.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    future::Future,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::oauth::machine::{ACQUISITION_TIMEOUT, Sessions, exchange, resolve_secret_ref};
use agenthooksprotocol::{
    Authentication, AuthenticationOauth, AuthenticationOauthFlow, Backend, BackendTransport,
    Presence, Registration,
    adapters::registered::{
        AuthChallenge, AuthContext, AuthProvider, AuthPurpose, BearerCredential, HeaderContext,
        HeaderResolver, HeaderSource,
    },
    auth::{
        AuthError, AuthErrorCode, AuthProviders, AuthorizationManager, AuthorizationMetadata,
        BearerAuth, ClientMetadata, InMemoryCredentialStore, OAuthFlow, ProtectedResourceMetadata,
        StoredCredentials,
    },
    client::{HookError, LocalFuture},
};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, timeout_at};
use zeroize::Zeroizing;

use crate::{
    credentials::{CredentialEntry, CredentialStorage},
    oauth::{
        self, Authority, BrowserClaim, Claim, FLOW_TIMEOUT, Intent,
        browser::{self, Loopback, respond},
        new_generation,
    },
};

const NAMESPACE: &str = "ahp-oauth";
const INDEX_NAMESPACE: &str = "ahp-oauth-index";

const OAUTH_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const OAUTH_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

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
            .ok_or_else(|| HookError::authentication(AuthErrorCode::InteractionRequired))?;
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
            .ok_or_else(|| HookError::authentication(AuthErrorCode::InteractionRequired))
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
pub(crate) fn canonical_destination(raw: &str) -> Result<String, String> {
    let parsed =
        url::Url::parse(raw).map_err(|error| format!("invalid hook destination URL: {error}"))?;
    Ok(parsed.to_string())
}

/// Formats a URL as a safe origin-only label (omitting path, query, userinfo,
/// and fragment) for CLI status/list/login output.
pub(crate) fn safe_endpoint_label(raw: &str) -> String {
    match url::Url::parse(raw) {
        Ok(parsed) => parsed.origin().ascii_serialization(),
        Err(_) => "<invalid-url>".into(),
    }
}

fn is_disallowed_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => {
            v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_unspecified()
                || v4.is_multicast()
                || v4.is_documentation()
        }
        std::net::IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_disallowed_ip(std::net::IpAddr::V4(v4));
            }
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || v6.is_unique_local()
                || v6.is_unicast_link_local()
        }
    }
}

/// Validates an OAuth endpoint URL (authorization, token, registration, or issuer).
///
/// Enforces:
/// - HTTPS scheme (loopback HTTP permitted only in `#[cfg(test)]`)
/// - No userinfo and no fragment (RFC 6749 §§3.1–3.2)
/// - Destination policy rejecting private, link-local, loopback, unspecified,
///   and multicast IP literals (and `localhost`/`.local` hostnames) in non-test builds
pub(crate) fn validate_oauth_endpoint(raw: &str, label: &str) -> Result<url::Url, String> {
    let parsed = oauth::endpoints::parse(raw, label)?;
    let is_https = parsed.scheme() == "https";
    let is_test_loopback = cfg!(test)
        && matches!(
            parsed.host_str(),
            Some("127.0.0.1" | "localhost" | "[::1]" | "::1")
        );
    if !is_https && !(is_test_loopback && parsed.scheme() == "http") {
        return Err(format!("{label} URL must use HTTPS"));
    }
    if !is_test_loopback {
        match parsed.host() {
            Some(url::Host::Ipv4(v4)) if is_disallowed_ip(std::net::IpAddr::V4(v4)) => {
                return Err(format!("{label} URL targets a disallowed IP address"));
            }
            Some(url::Host::Ipv6(v6)) if is_disallowed_ip(std::net::IpAddr::V6(v6)) => {
                return Err(format!("{label} URL targets a disallowed IP address"));
            }
            Some(url::Host::Domain(domain)) => {
                let lower = domain.to_ascii_lowercase();
                if lower == "localhost"
                    || lower.ends_with(".localhost")
                    || lower.ends_with(".local")
                    || lower.ends_with(".internal")
                {
                    return Err(format!("{label} URL targets a disallowed local host"));
                }
            }
            None => return Err(format!("{label} URL is missing a host")),
            _ => {}
        }
    }
    Ok(parsed)
}

/// Validates resolved IP addresses against the OAuth destination policy,
/// rejecting private, loopback, link-local, unspecified, broadcast, documentation,
/// and multicast addresses.
pub(crate) fn validate_resolved_ips(
    addrs: &[std::net::SocketAddr],
    label: &str,
) -> Result<(), String> {
    if addrs.is_empty() {
        return Err(format!("{label} host resolved to no IP addresses"));
    }
    for addr in addrs {
        if is_disallowed_ip(addr.ip()) {
            return Err(format!("{label} URL resolves to a disallowed IP address"));
        }
    }
    Ok(())
}

#[derive(Debug)]
enum EndpointError {
    Policy(String),
    Lookup(String),
}

impl EndpointError {
    fn hook_error(self) -> HookError {
        HookError::authentication(match self {
            Self::Policy(_) => AuthErrorCode::UntrustedDestination,
            Self::Lookup(_) => AuthErrorCode::DiscoveryFailed,
        })
    }
}

impl From<String> for EndpointError {
    fn from(message: String) -> Self {
        Self::Policy(message)
    }
}

impl From<EndpointError> for String {
    fn from(error: EndpointError) -> Self {
        match error {
            EndpointError::Policy(message) | EndpointError::Lookup(message) => message,
        }
    }
}

/// Validates an OAuth endpoint URL syntactically and verifies that its DNS-resolved
/// addresses satisfy Kit's destination policy before connecting (in non-test builds).
async fn validate_oauth_endpoint_resolved(
    raw: &str,
    label: &str,
) -> Result<url::Url, EndpointError> {
    let parsed = validate_oauth_endpoint(raw, label)?;
    let is_test_loopback = cfg!(test)
        && matches!(
            parsed.host_str(),
            Some("127.0.0.1" | "localhost" | "[::1]" | "::1")
        );
    if !is_test_loopback && let Some(url::Host::Domain(domain)) = parsed.host() {
        let port = parsed.port_or_known_default().unwrap_or(443);
        let addrs: Vec<std::net::SocketAddr> = tokio::net::lookup_host((domain, port))
            .await
            .map_err(|error| {
                EndpointError::Lookup(format!("could not resolve {label} host: {error}"))
            })?
            .collect();
        if addrs.is_empty() {
            return Err(EndpointError::Lookup(format!(
                "{label} host resolved to no IP addresses"
            )));
        }
        validate_resolved_ips(&addrs, label)?;
    }
    Ok(parsed)
}

fn validate_issuer(raw: &str) -> Result<url::Url, String> {
    let url = validate_oauth_endpoint(raw, "OAuth issuer")?;
    if url.query().is_some() {
        return Err("OAuth issuer must not contain a query".into());
    }
    Ok(url)
}

/// Validate only endpoints used by the selected flow. Registration is checked
/// separately when the browser flow actually requires dynamic registration.
async fn validate_as_metadata_resolved(
    expected_issuer: &str,
    meta: &AuthorizationMetadata,
    require_authorization_endpoint: bool,
) -> Result<(), EndpointError> {
    validate_as_metadata(expected_issuer, meta, require_authorization_endpoint)?;
    validate_oauth_endpoint_resolved(&meta.issuer, "OAuth issuer").await?;
    validate_oauth_endpoint_resolved(&meta.token_endpoint, "OAuth token endpoint").await?;
    if require_authorization_endpoint && let Some(auth_ep) = meta.authorization_endpoint.as_deref()
    {
        validate_oauth_endpoint_resolved(auth_ep, "OAuth authorization endpoint").await?;
    }
    Ok(())
}
/// Validates RFC 8414 / OIDC Authorization Server Metadata:
/// - Exact issuer match (no trailing-slash stripping per RFC 8414 §3.3)
/// - HTTPS and destination policy on the issuer and selected endpoints
/// - Same-origin enforcement on the token endpoint
pub(crate) fn validate_as_metadata(
    expected_issuer: &str,
    meta: &AuthorizationMetadata,
    require_authorization_endpoint: bool,
) -> Result<(), String> {
    if meta.issuer != expected_issuer {
        return Err(format!(
            "OAuth metadata issuer mismatch: expected `{expected_issuer}`, got `{}`",
            meta.issuer
        ));
    }
    let issuer_url = validate_issuer(&meta.issuer)?;
    let token_url = validate_oauth_endpoint(&meta.token_endpoint, "OAuth token endpoint")?;
    if token_url.origin() != issuer_url.origin() {
        return Err(
            "OAuth token_endpoint must share the same origin as the authorization server issuer"
                .into(),
        );
    }
    if require_authorization_endpoint {
        let auth_ep = meta
            .authorization_endpoint
            .as_deref()
            .ok_or("OAuth metadata is missing authorization_endpoint")?;
        validate_oauth_endpoint(auth_ep, "OAuth authorization endpoint")?;
    }
    Ok(())
}

/// Validates RFC 9728 §3.3 protected resource metadata against the expected resource.
pub(crate) fn validate_prm_resource(
    expected_resource: &str,
    prm: &ProtectedResourceMetadata,
) -> Result<(), String> {
    if prm.resource != expected_resource {
        return Err(format!(
            "protected resource metadata mismatch: expected `{expected_resource}`, got `{}`",
            prm.resource
        ));
    }
    Ok(())
}

/// Validates an OAuth 2.0 scope token per RFC 6749 §3.3 (`%x21 / %x23-5B / %x5D-7E`).
pub(crate) fn validate_scope_token(token: &str) -> Result<(), String> {
    if token.is_empty() {
        return Err("OAuth scope token must not be empty".into());
    }
    if !token
        .bytes()
        .all(|b| b == 0x21 || (0x23..=0x5B).contains(&b) || (0x5D..=0x7E).contains(&b))
    {
        return Err(format!("invalid OAuth scope token `{token}`"));
    }
    Ok(())
}

/// Resolves effective scopes for interactive login, preserving the distinction
/// between an omitted preset (`None`) and an explicit empty preset (`Some(&[])`).
pub(crate) fn resolve_effective_scopes(
    configured_preset: Option<&[String]>,
    cli_scopes: &[String],
) -> Result<Vec<String>, String> {
    for scope in cli_scopes {
        validate_scope_token(scope)?;
    }
    if let Some(preset) = configured_preset {
        let mut preset_set = BTreeSet::new();
        for scope in preset {
            validate_scope_token(scope)?;
            if !preset_set.insert(scope.as_str()) {
                return Err("duplicate scope in configured OAuth scope preset".into());
            }
        }
        if !cli_scopes.is_empty() {
            let cli_set: BTreeSet<&str> = cli_scopes.iter().map(String::as_str).collect();
            if preset_set != cli_set {
                return Err(
                    "CLI `--scope` values do not match the configured OAuth scope preset in `hooks.json`"
                        .into(),
                );
            }
        }
        return Ok(preset.to_vec());
    }
    Ok(cli_scopes.to_vec())
}

/// Computes the canonical credential identity for an AHP OAuth binding.
///
/// Binds the credential to the canonical delivery destination as well as the
/// OAuth resource, issuer, client ID, and normalized scope set so grants cannot
/// follow a hook to a different destination or be split by scope reordering.
pub(crate) fn credential_identity(
    backend_id: &str,
    purpose: AuthPurpose,
    destination: &str,
    resource: &str,
    issuer: Option<&str>,
    client_id: Option<&str>,
    preset_scopes: Option<&[String]>,
) -> Result<String, String> {
    let canonical_dest = canonical_destination(destination)?;
    let encoded_scopes = match preset_scopes {
        Some(scopes) => {
            let normalized: BTreeSet<&str> = scopes.iter().map(String::as_str).collect();
            serde_json::to_string(&normalized)
                .map_err(|error| format!("could not encode OAuth scopes: {error}"))?
        }
        None => "null".to_owned(),
    };
    Ok(format!(
        "{backend_id}\0{}\0{canonical_dest}\0{resource}\0{}\0{}\0{encoded_scopes}",
        purpose_key(purpose),
        issuer.unwrap_or_default(),
        client_id.unwrap_or_default(),
    ))
}

/// Custom DNS resolver installed on Kit's OAuth HTTP client so the exact
/// IP addresses used by `reqwest` connections are validated against Kit's
/// destination policy at connection time (preventing DNS-rebinding TOCTOU).
struct PolicyDnsResolver;

impl reqwest::dns::Resolve for PolicyDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let is_test_loopback =
                cfg!(test) && matches!(host.as_str(), "127.0.0.1" | "localhost" | "::1");
            let addrs: Vec<std::net::SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await
                .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)?
                .collect();
            if !is_test_loopback {
                validate_resolved_ips(&addrs, "OAuth endpoint").map_err(|msg| {
                    Box::new(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        msg,
                    )) as Box<dyn std::error::Error + Send + Sync>
                })?;
            }
            let iter: reqwest::dns::Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

fn default_oauth_http_client() -> Result<reqwest::Client, AuthError> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .connect_timeout(OAUTH_CONNECT_TIMEOUT)
        .timeout(OAUTH_REQUEST_TIMEOUT)
        .dns_resolver(Arc::new(PolicyDnsResolver))
        .build()
        .map_err(|error| AuthError::Http(format!("failed to build OAuth HTTP client: {error}")))
}

fn select_confidential_auth_method(meta: &AuthorizationMetadata) -> Result<&'static str, String> {
    select_confidential_auth_method_with_preference(meta, None)
}

fn select_confidential_auth_method_with_preference(
    meta: &AuthorizationMetadata,
    preferred: Option<&str>,
) -> Result<&'static str, String> {
    let supported = meta.token_endpoint_auth_methods_supported.as_deref();
    if let Some(pref) = preferred {
        let canonical = match pref {
            "client_secret_basic" => "client_secret_basic",
            "client_secret_post" => "client_secret_post",
            other => {
                return Err(format!(
                    "unsupported `--token-auth-method` `{other}`; use `client_secret_basic` or `client_secret_post`"
                ));
            }
        };
        if let Some(list) = supported
            && !list.iter().any(|m| m == canonical)
        {
            return Err(format!(
                "authorization server does not support requested token auth method `{canonical}` (supported: {})",
                list.join(", ")
            ));
        }
        return Ok(canonical);
    }
    let Some(supported) = supported else {
        return Ok("client_secret_basic");
    };
    if supported.iter().any(|m| m == "client_secret_basic") {
        Ok("client_secret_basic")
    } else if supported.iter().any(|m| m == "client_secret_post") {
        Ok("client_secret_post")
    } else {
        Err(format!(
            "authorization server does not support `client_secret_basic` or `client_secret_post` (supported: {})",
            supported.join(", ")
        ))
    }
}

// agenthooksprotocol 0.16 erases HTTP status and headers. Only a known OAuth
// rejection is definitive; let transport failures and unknown provider codes
// follow discovery backoff. Never search the error description for codes.
pub(crate) fn map_auth_error(error: AuthError) -> HookError {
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

fn supports_client_secret_post(meta: &AuthorizationMetadata) -> bool {
    match meta.token_endpoint_auth_methods_supported.as_deref() {
        None => true,
        Some(supported) => supported.iter().any(|m| m == "client_secret_post"),
    }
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
            .is_some_and(|path| Path::new(path).is_absolute());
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
            let value = match context.source {
                HeaderSource::Environment(key) => std::env::var(key)
                    .ok()
                    .map(|v| Zeroizing::new(v.trim_end_matches(['\r', '\n']).to_owned())),
                HeaderSource::Reference(reference) => {
                    Some(resolve_runtime_secret(&reference).await?)
                }
            };
            value
                .filter(|token| !token.is_empty())
                .map(|token| token.to_string())
                .ok_or_else(|| HookError::authentication(AuthErrorCode::CredentialUnavailable))
        })
    }
}

/// Top-level `AuthProvider` installed on `agenthooksprotocol::HooksOptions::backend`.
pub(crate) struct HooksAuthProvider {
    providers: AuthProviders,
    pub(super) preparations: Arc<Preparations>,
}

impl HooksAuthProvider {
    pub(super) fn registered(
        storage: CredentialStorage,
        owners: super::RegistrationOwners,
        http_client: Option<reqwest::Client>,
    ) -> Self {
        let owners = Arc::new(owners);
        let oauth = Arc::new(OAuthBackendProvider::new(
            storage.clone(),
            owners.clone(),
            http_client.clone(),
        ));
        let unbound = Arc::new(UnboundOAuthProvider::new(storage, owners, http_client));
        let providers = AuthProviders::builder()
            .bearer(BearerAuth::new(Arc::new(KitBearerResolver)))
            .oauth(oauth)
            .unbound(unbound)
            .build();
        Self {
            providers,
            preparations: Arc::default(),
        }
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
        self.preparations.count(&context.backend_id)
    }
}

fn build_manager(
    resource_url: &str,
    http_client: Option<&reqwest::Client>,
) -> Result<AuthorizationManager, AuthError> {
    let client = match http_client {
        Some(client) => client.clone(),
        None => default_oauth_http_client()?,
    };
    Ok(AuthorizationManager::new(resource_url)?.with_http_client(client))
}

fn www_authenticate(challenge: &AuthChallenge) -> Option<&str> {
    challenge
        .headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("www-authenticate"))
        .map(|(_, v)| v.as_str())
}

/// Discovers and validates AS metadata outside the shared refresh lock.
async fn discover_and_validate_as_metadata(
    resource: &str,
    issuer: &str,
    require_auth_endpoint: bool,
    http_client: Option<&reqwest::Client>,
) -> Result<(AuthorizationManager, AuthorizationMetadata), HookError> {
    let manager = build_manager(resource, http_client).map_err(map_auth_error)?;
    let meta = discover_for_manager(&manager, issuer, require_auth_endpoint).await?;
    Ok((manager, meta))
}

async fn discover_for_manager(
    manager: &AuthorizationManager,
    issuer: &str,
    require_auth_endpoint: bool,
) -> Result<AuthorizationMetadata, HookError> {
    validate_issuer(issuer)
        .map_err(|_| HookError::authentication(AuthErrorCode::UntrustedDestination))?;
    validate_oauth_endpoint_resolved(issuer, "OAuth issuer")
        .await
        .map_err(EndpointError::hook_error)?;
    let meta = manager
        .discover_metadata(Some(issuer))
        .await
        .map_err(map_auth_error)?;
    validate_as_metadata_resolved(issuer, &meta, require_auth_endpoint)
        .await
        .map_err(EndpointError::hook_error)?;
    Ok(meta)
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
    let (manager, discovered_meta) =
        discover_and_validate_as_metadata(resource, issuer, false, http_client).await?;
    let resolved_secret = match client_secret_ref {
        Some(reference) => Some(
            resolve_secret_ref(reference)
                .await
                .map_err(|_| HookError::authentication(AuthErrorCode::CredentialUnavailable))?,
        ),
        None => None,
    };
    let auth_method = if resolved_secret.is_some() || current.credentials.client_secret.is_some() {
        Some(
            select_confidential_auth_method_with_preference(
                &discovered_meta,
                current.token_endpoint_auth_method.as_deref(),
            )
            .map_err(|_| HookError::authentication(AuthErrorCode::InvalidConfiguration))?,
        )
    } else {
        None
    };
    let mut staged_creds = current.credentials.clone();
    if let Some(secret) = &resolved_secret {
        staged_creds.client_secret = Some(secret.to_string());
    }
    let secret = staged_creds.client_secret.clone();
    let manager = manager.with_credential_store(Arc::new(
        InMemoryCredentialStore::with_credentials(staged_creds),
    ));
    let mut active_method = auth_method;
    if let Some(method) = active_method {
        let client_meta = ClientMetadata {
            client_id: Some(current.credentials.client_id.clone()),
            client_secret: secret.clone(),
            token_endpoint_auth_method: Some(method.to_owned()),
            ..ClientMetadata::default()
        };
        // Pre-registered client_id: updates in-memory state only (no network I/O).
        manager
            .register_client(client_meta)
            .await
            .map_err(map_auth_error)?;
    }

    let mut refresh_result = manager.refresh_token().await;
    if let Err(ref error) = refresh_result
        && active_method == Some("client_secret_basic")
        && is_invalid_client_error(error)
        && supports_client_secret_post(&discovered_meta)
    {
        let post_meta = ClientMetadata {
            client_id: Some(current.credentials.client_id.clone()),
            client_secret: secret.clone(),
            token_endpoint_auth_method: Some("client_secret_post".to_owned()),
            ..ClientMetadata::default()
        };
        manager
            .register_client(post_meta)
            .await
            .map_err(map_auth_error)?;
        let post_result = manager.refresh_token().await;
        if post_result.is_ok() {
            active_method = Some("client_secret_post");
        }
        refresh_result = post_result;
    }

    let succeeded_auth_method = active_method
        .map(str::to_owned)
        .or_else(|| current.token_endpoint_auth_method.clone());

    let mut refreshed = refresh_result.map_err(map_auth_error)?;
    if client_secret_ref.is_some() {
        refreshed.client_secret = None;
    }
    StoredHookGrant::new(refreshed, succeeded_auth_method).map_err(|_| provider_failed())
}

struct OAuthBackendProvider {
    storage: CredentialStorage,
    owners: Arc<super::RegistrationOwners>,
    http_client: Option<reqwest::Client>,
    /// Per-binding single-flight locks & in-memory token caches for
    /// `client_credentials` flows. Never persisted to interactive storage.
    machine_slots: Sessions,
}

impl OAuthBackendProvider {
    fn new(
        storage: CredentialStorage,
        owners: Arc<super::RegistrationOwners>,
        http_client: Option<reqwest::Client>,
    ) -> Self {
        Self {
            storage,
            owners,
            http_client,
            machine_slots: Sessions::default(),
        }
    }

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
                manager
                    .register_client(ClientMetadata {
                        client_id: Some(client_id.to_owned()),
                        client_secret: Some(secret.to_string()),
                        token_endpoint_auth_method: Some(active_method.to_owned()),
                        ..ClientMetadata::default()
                    })
                    .await
                    .map_err(map_auth_error)?;
                let meta = discover_for_manager(&manager, issuer, false).await?;
                if select_confidential_auth_method_with_preference(&meta, Some(active_method))
                    .is_err()
                {
                    if switched {
                        return Err(HookError::authentication(
                            AuthErrorCode::InvalidConfiguration,
                        ));
                    }
                    active_method = select_confidential_auth_method(&meta).map_err(|_| {
                        HookError::authentication(AuthErrorCode::InvalidConfiguration)
                    })?;
                    switched = true;
                    continue;
                }
                match exchange(manager.request_client_credentials_token(&scope_refs)).await {
                    Err(error)
                        if !switched
                            && active_method == "client_secret_basic"
                            && is_invalid_client_error(&error)
                            && supports_client_secret_post(&meta) =>
                    {
                        active_method = "client_secret_post";
                        switched = true;
                    }
                    result => break result.map_err(map_auth_error)?,
                }
            };
            let token = creds
                .access_token
                .ok_or_else(|| HookError::authentication(AuthErrorCode::ProviderFailed))?;
            let acquired = state
                .publish(token, creds.expires_at, active_method)
                .map_err(|_| HookError::authentication(AuthErrorCode::ProviderFailed))?;
            Ok(BearerCredential {
                token: acquired.token.to_string(),
                attempt_id: acquired.generation.clone(),
            })
        })
        .await
        .map_err(|_| HookError::authentication(AuthErrorCode::ProviderFailed))?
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
                target.destination().as_str(),
                resource,
                target.issuer(),
                target.client_id(),
                target.preset_scopes(),
            )
            .map_err(|_| HookError::authentication(AuthErrorCode::InvalidConfiguration))?;

            match flow {
                OAuthFlow::ClientCredentials => {
                    let issuer = target.issuer().ok_or_else(|| {
                        HookError::authentication(AuthErrorCode::InvalidConfiguration)
                    })?;
                    let client_id = target.client_id().ok_or_else(|| {
                        HookError::authentication(AuthErrorCode::InvalidConfiguration)
                    })?;
                    let client_secret_ref = target.client_secret_ref().ok_or_else(|| {
                        HookError::authentication(AuthErrorCode::InvalidConfiguration)
                    })?;
                    let cache_key = format!("{identity}\0{client_secret_ref}");
                    let cred = self
                        .acquire_machine_token(
                            &cache_key,
                            resource,
                            issuer,
                            client_id,
                            client_secret_ref,
                            target.scopes(),
                        )
                        .await?;
                    Ok(Some(cred))
                }
                OAuthFlow::AuthorizationCodePkce => {
                    if target.purpose() == AuthPurpose::Upload {
                        return Err(HookError::authentication(AuthErrorCode::UnsupportedBinding));
                    }
                    let store = KitCredentialStore::for_hook(
                        &self.storage,
                        self.owners.key(target.backend_id()),
                        &identity,
                    );
                    let grant = store.required_grant().await?;
                    let current = interactive_token(
                        &store,
                        grant,
                        resource,
                        target.issuer(),
                        target.client_secret_ref(),
                        self.http_client.as_ref(),
                    )
                    .await?;
                    current.bearer()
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
                if matches!(flow, OAuthFlow::AuthorizationCodePkce)
                    && let Some(header) = www_auth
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
                target.destination().as_str(),
                resource,
                target.issuer(),
                target.client_id(),
                target.preset_scopes(),
            )
            .map_err(|_| HookError::authentication(AuthErrorCode::InvalidConfiguration))?;

            match flow {
                OAuthFlow::ClientCredentials => {
                    let client_secret_ref = target.client_secret_ref().ok_or_else(|| {
                        HookError::authentication(AuthErrorCode::InvalidConfiguration)
                    })?;
                    let cache_key = format!("{identity}\0{client_secret_ref}");
                    let mut state = self.machine_slots.lock(&cache_key).await;
                    state.reusable(challenge.attempt_id.as_deref());
                    Ok(())
                }
                OAuthFlow::AuthorizationCodePkce => {
                    if target.purpose() == AuthPurpose::Upload {
                        return Err(HookError::authentication(AuthErrorCode::UnsupportedBinding));
                    }
                    let store = KitCredentialStore::for_hook(
                        &self.storage,
                        self.owners.key(target.backend_id()),
                        &identity,
                    );
                    store.reject(&challenge).await
                }
                _ => Err(HookError::authentication(AuthErrorCode::UnsupportedBinding)),
            }
        })
    }
}

/// Handles HTTP hooks without an explicit `authentication` block in `hooks.json`.
/// If the user has logged in via `kit hooks login <id>`, injects and refreshes
/// the stored OAuth token; otherwise leaves requests unauthenticated.
struct UnboundOAuthProvider {
    storage: CredentialStorage,
    owners: Arc<super::RegistrationOwners>,
    http_client: Option<reqwest::Client>,

    /// Tracks unbound bindings known to require OAuth (either a stored grant
    /// was previously loaded or a 401/403 challenge was observed) so storage
    /// errors fail closed for known-authenticated hooks without breaking
    /// anonymous hooks.
    known_oauth_bindings: Mutex<HashSet<String>>,
}

impl UnboundOAuthProvider {
    fn new(
        storage: CredentialStorage,
        owners: Arc<super::RegistrationOwners>,
        http_client: Option<reqwest::Client>,
    ) -> Self {
        Self {
            storage,
            owners,
            http_client,

            known_oauth_bindings: Mutex::new(HashSet::new()),
        }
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

impl AuthProvider for UnboundOAuthProvider {
    fn credential(
        &self,
        context: AuthContext,
    ) -> LocalFuture<'_, Result<Option<BearerCredential>, HookError>> {
        Box::pin(async move {
            let target = context.target()?;
            if target.purpose() == AuthPurpose::Upload {
                return Ok(None);
            }
            let destination = target.destination().as_str();
            let identity = credential_identity(
                target.backend_id(),
                target.purpose(),
                destination,
                destination,
                None,
                None,
                None,
            )
            .map_err(|_| HookError::authentication(AuthErrorCode::InvalidConfiguration))?;
            let store = KitCredentialStore::for_hook(
                &self.storage,
                self.owners.key(target.backend_id()),
                &identity,
            );
            let stored = match store.load_grant().await {
                Ok(grant) => grant,
                Err(error) => {
                    let is_corrupt_grant = matches!(
                        &error,
                        AuthError::CredentialStore(msg) if msg.contains("invalid OAuth credential")
                    );
                    if is_corrupt_grant
                        || self.is_known_oauth(&identity)
                        || store.has_recorded_grant()
                    {
                        return Err(map_auth_error(error));
                    }
                    // Unbound hooks that have never opted into OAuth may be
                    // anonymous; do not break anonymous delivery when the
                    // credential store is unavailable.
                    tracing::warn!(
                        backend_id = target.backend_id(),
                        error = %error,
                        "unable to read credential store for anonymous unbound HTTP hook; proceeding without credentials"
                    );
                    return Ok(None);
                }
            };
            let Some(grant) = stored else {
                return Ok(None);
            };
            self.mark_known_oauth(&identity);
            let current = interactive_token(
                &store,
                grant,
                destination,
                None,
                None,
                self.http_client.as_ref(),
            )
            .await?;
            current.bearer()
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
            let destination = target.destination().as_str();
            let identity = credential_identity(
                target.backend_id(),
                target.purpose(),
                destination,
                destination,
                None,
                None,
                None,
            )
            .map_err(|_| HookError::authentication(AuthErrorCode::InvalidConfiguration))?;
            let store = KitCredentialStore::for_hook(
                &self.storage,
                self.owners.key(target.backend_id()),
                &identity,
            );
            self.mark_known_oauth(&identity);
            store.reject(&challenge).await
        })
    }
}

/// Returns the set of backend IDs in `registration` that support interactive
/// `kit hooks login` (PKCE or unbound HTTP hooks without explicit Authorization headers).
pub(crate) fn interactive_login_backend_ids(registration: &Registration) -> HashSet<String> {
    registration
        .hooks
        .iter()
        .filter(|backend| {
            matches!(
                describe_backend(backend),
                HookAuthDescriptor::OAuthInteractive { .. }
            )
        })
        .map(|backend| backend.id.to_string())
        .collect()
}

/// Checks whether `backend` declares an interactive `authorization_code_pkce`
/// upload authentication binding in any subscription.
pub(crate) fn has_unsupported_interactive_upload_binding(backend: &Backend) -> bool {
    let Ok(val) = serde_json::to_value(backend) else {
        return false;
    };
    val.get("subscriptions")
        .and_then(|s| s.as_array())
        .is_some_and(|subs| {
            subs.iter().any(|sub| {
                let auth = sub.get("upload").and_then(|u| u.get("auth"));
                auth.and_then(|a| a.get("type")).and_then(|t| t.as_str()) == Some("oauth")
                    && auth.and_then(|a| a.get("flow")).and_then(|f| f.as_str())
                        == Some("authorization_code_pkce")
            })
        })
}

/// Emits an actionable admission diagnostic for any backend configuring an
/// unsupported interactive PKCE upload binding.
pub(crate) fn warn_unsupported_interactive_upload_bindings(registration: &Registration) {
    for backend in &registration.hooks {
        if has_unsupported_interactive_upload_binding(backend) {
            let msg = format!(
                "agent hook `{}` configures an interactive `authorization_code_pkce` upload binding, which is unsupported by `kit hooks login`; configure `client_credentials` or `bearer` for upload bindings instead",
                backend.id.as_str()
            );
            tracing::warn!(backend_id = %backend.id.as_str(), "{msg}");
            eprintln!("kit: {msg}");
        }
    }
}

/// Options for interactive `kit hooks login <hook-id>`.
#[derive(Clone, Debug, Default)]
pub struct HookLoginOptions {
    pub client_id: Option<String>,
    pub client_metadata_url: Option<String>,
    pub dynamic_registration: bool,
    pub scopes: Vec<String>,
    pub token_auth_method: Option<String>,
    pub no_browser: bool,
}

impl HookLoginOptions {
    fn validate(&self) -> Result<(), String> {
        browser::validate_registration(
            self.dynamic_registration,
            self.client_id.as_deref(),
            self.client_metadata_url.as_deref(),
        )?;
        if let Some(url) = self.client_metadata_url.as_deref() {
            browser::validate_cimd_url(url)?;
        }
        if let Some(method) = self.token_auth_method.as_deref()
            && !matches!(method, "client_secret_basic" | "client_secret_post")
        {
            return Err(format!(
                "unsupported `--token-auth-method` `{method}`; use `client_secret_basic` or `client_secret_post`"
            ));
        }
        for scope in &self.scopes {
            validate_scope_token(scope)?;
        }
        Ok(())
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
        resource: Option<&'a str>,
        issuer: Option<&'a str>,
        client_id: Option<&'a str>,
        client_secret_ref: Option<&'a str>,
        scopes: Option<&'a [String]>,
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
            resource: None,
            issuer: None,
            client_id: None,
            client_secret_ref: None,
            scopes: None,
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
                        Presence::Present(scopes) => Some(scopes.as_slice()),
                        Presence::Missing => None,
                    };
                    let client_secret_ref = match &oauth.client_secret_ref {
                        Presence::Present(r) => Some(r.as_str()),
                        Presence::Missing => None,
                    };
                    HookAuthDescriptor::OAuthInteractive {
                        url: &http.url,
                        resource: Some(&oauth.resource),
                        issuer: Some(&oauth.issuer),
                        client_id: Some(&oauth.client_id),
                        client_secret_ref,
                        scopes,
                    }
                }
                AuthenticationOauthFlow::Unknown(_) => HookAuthDescriptor::Unknown,
            },
        },
    }
}

fn find_backend<'a>(registration: &'a Registration, hook_id: &str) -> Result<&'a Backend, String> {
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
    let Some((registration, owners)) = super::load_registration(root) else {
        return match hook_id {
            Some(id) => Err(format!("no hooks configured; unknown hook backend `{id}`")),
            None => Ok("No agent hooks configured.\n".into()),
        };
    };

    let targeted = hook_id.is_some();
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
                let endpoint = safe_endpoint_label(url);
                let issuer = safe_endpoint_label(&oauth.issuer);
                lines.push(format!(
                    "{id}: http (oauth client_credentials, issuer={issuer}, client_id={}, endpoint={endpoint})",
                    oauth.client_id
                ));
            }
            HookAuthDescriptor::OAuthInteractive {
                url,
                resource,
                issuer,
                client_id,
                scopes,
                ..
            } => {
                let canonical_dest = match canonical_destination(url) {
                    Ok(dest) => dest,
                    Err(error) => {
                        if targeted {
                            return Err(error);
                        }
                        lines.push(format!("{id}: http (invalid destination URL: {error})"));
                        continue;
                    }
                };
                let effective_resource = resource.unwrap_or(&canonical_dest);
                let identity = credential_identity(
                    id,
                    AuthPurpose::Event,
                    &canonical_dest,
                    effective_resource,
                    issuer,
                    client_id,
                    scopes,
                )?;
                let store = KitCredentialStore::for_hook(storage, owners.key(id), &identity);
                let mode = if issuer.is_some() {
                    "oauth authorization_code_pkce"
                } else {
                    "http (unbound / discoverable oauth)"
                };
                let endpoint = safe_endpoint_label(url);
                match store.load_grant().await {
                    Ok(Some(grant)) => {
                        let creds = grant.credentials;
                        let status = if creds.has_valid_token() {
                            format_expiry(creds.expires_at)
                        } else if creds.refresh_token.is_some() {
                            "expired (refresh token stored)".into()
                        } else {
                            "expired (re-login required)".into()
                        };
                        let issuer_display = creds
                            .issuer
                            .as_deref()
                            .or(issuer)
                            .map(safe_endpoint_label)
                            .unwrap_or_else(|| "unknown".into());
                        let scope_display = creds
                            .scope
                            .as_deref()
                            .filter(|s| !s.is_empty())
                            .map(|s| format!(", scopes={s}"))
                            .unwrap_or_default();
                        let upload_note = if has_unsupported_interactive_upload_binding(backend) {
                            " [warning: interactive PKCE upload binding unsupported; use client_credentials or bearer]"
                        } else {
                            ""
                        };
                        lines.push(format!(
                            "{id}: {mode} — signed in ({status}, issuer={issuer_display}, endpoint={endpoint}{scope_display}){upload_note}"
                        ));
                    }
                    Ok(None) => {
                        let upload_note = if has_unsupported_interactive_upload_binding(backend) {
                            " [warning: interactive PKCE upload binding unsupported; use client_credentials or bearer]"
                        } else {
                            ""
                        };
                        lines.push(format!(
                            "{id}: {mode} — not signed in (endpoint={endpoint}){upload_note}"
                        ));
                    }
                    Err(error) => {
                        if targeted {
                            return Err(error.to_string());
                        }
                        lines.push(format!(
                            "{id}: {mode} — credential store error ({error}, endpoint={endpoint})"
                        ));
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

/// Clears stored interactive OAuth credentials for `hook_id`, including any
/// retired grants recorded for `hook_id` after binding or registration changes.
pub async fn hook_logout(
    root: &Path,
    hook_id: &str,
    storage: &CredentialStorage,
) -> Result<String, String> {
    let mut non_interactive = false;
    let mut owner = super::owner_key(root, hook_id);
    let current_identity = if let Some((registration, owners)) = super::load_registration(root)
        && let Ok(backend) = find_backend(&registration, hook_id)
    {
        owner = owners.key(hook_id).to_owned();
        match describe_backend(backend) {
            HookAuthDescriptor::OAuthInteractive {
                url,
                resource,
                issuer,
                client_id,
                scopes,
                ..
            } => canonical_destination(url).ok().and_then(|canonical_dest| {
                let effective_resource = resource.unwrap_or(&canonical_dest);
                credential_identity(
                    hook_id,
                    AuthPurpose::Event,
                    &canonical_dest,
                    effective_resource,
                    issuer,
                    client_id,
                    scopes,
                )
                .ok()
            }),
            _ => {
                non_interactive = true;
                None
            }
        }
    } else {
        None
    };

    let existed = clear_indexed_hook_identities(storage, &owner, current_identity.as_deref())
        .await
        .map_err(|error| error.to_string())?;
    if existed {
        Ok(format!("Cleared OAuth credentials for hook `{hook_id}`.\n"))
    } else if non_interactive {
        Err(format!(
            "hook `{hook_id}` does not use interactive OAuth credentials"
        ))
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
    let deadline = Instant::now() + FLOW_TIMEOUT;

    let (registration, owners) = super::load_registration(root)
        .ok_or_else(|| format!("no hooks configured; unknown hook backend `{hook_id}`"))?;
    let backend = find_backend(&registration, hook_id)?;

    let (
        url,
        configured_resource,
        configured_issuer,
        configured_client_id,
        configured_client_secret_ref,
        configured_scopes,
    ) = match describe_backend(backend) {
        HookAuthDescriptor::OAuthInteractive {
            url,
            resource,
            issuer,
            client_id,
            client_secret_ref,
            scopes,
        } => (url, resource, issuer, client_id, client_secret_ref, scopes),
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

    let canonical_dest = canonical_destination(url)?;
    let resource = configured_resource.unwrap_or(&canonical_dest);
    validate_oauth_endpoint_resolved(&canonical_dest, "hook destination").await?;

    // Resolve and validate scopes before discovery/consent.
    let effective_scopes = resolve_effective_scopes(configured_scopes, &options.scopes)?;

    // Resolve confidential PKCE client secret before browser consent so local
    // credential errors fail fast.
    let resolved_secret = match configured_client_secret_ref {
        Some(reference) => Some(resolve_secret_ref(reference).await?),
        None => None,
    };

    let identity = credential_identity(
        hook_id,
        AuthPurpose::Event,
        &canonical_dest,
        resource,
        configured_issuer,
        configured_client_id,
        configured_scopes,
    )?;
    let store = KitCredentialStore::for_hook(storage, owners.key(hook_id), &identity);

    let claim = store.claim().await?;
    let login = async {
        let effective_http = match http_client {
            Some(client) => client,
            None => default_oauth_http_client().map_err(|error| error.to_string())?,
        };

        // Stage registration and code exchange in memory so an aborted/failed login
        // never overwrites an existing working grant in persistent storage.
        let staged_store = Arc::new(InMemoryCredentialStore::new());
        let manager = build_manager(resource, Some(&effective_http))
            .map_err(|error| format!("OAuth setup failed: {error}"))?
            .with_credential_store(staged_store);

        // 1. Discover and validate AS metadata within the login deadline.
        let explicit_client_id = configured_client_id.or(options.client_id.as_deref());
        let registration = LoginRegistration {
            explicit_client_id,
            options: &options,
            pinned: configured_issuer.is_some(),
        };
        let (as_metadata, iss_param_supported, registration_client_id) = timeout_at(
            deadline,
            discover_login_as_metadata(
                &manager,
                &canonical_dest,
                resource,
                configured_issuer,
                backend,
                &effective_http,
                &registration,
            ),
        )
        .await
        .map_err(|_| "OAuth discovery timed out".to_owned())??;

        // 2. Use the selected registration mode to choose the callback path:
        //    - CIMD (`https://kitagent.dev/oauth/client.json`) and pre-registered clients
        //      register the fixed path `/callback` (RFC 8252 §§7.3, 8.4: only port varies).
        //    - DCR registers a per-attempt issuer-bound path `/callback/<nonce>` (RFC 9700 §4.4.2.2).
        let callback_path = if registration_client_id.is_none() {
            format!("/callback/{}", new_generation()?)
        } else {
            "/callback".to_owned()
        };
        let listener = Loopback::bind(&callback_path).await?;
        let redirect_uri = listener.redirect_uri();

        let token_auth_method = if resolved_secret.is_some() {
            select_confidential_auth_method_with_preference(
                &as_metadata,
                options.token_auth_method.as_deref(),
            )?
        } else {
            "none"
        };

        let client_metadata = ClientMetadata {
            client_id: registration_client_id,
            client_secret: resolved_secret.as_ref().map(|s| s.to_string()),
            client_name: Some("Kit".into()),
            redirect_uris: vec![redirect_uri.to_owned()],
            grant_types: Some(vec!["authorization_code".into(), "refresh_token".into()]),
            response_types: Some(vec!["code".into()]),
            token_endpoint_auth_method: Some(token_auth_method.to_owned()),
            scope: (!effective_scopes.is_empty()).then(|| effective_scopes.join(" ")),
            ..ClientMetadata::default()
        };

        let registration = timeout_at(deadline, manager.register_client(client_metadata))
            .await
            .map_err(|_| "OAuth client registration timed out".to_owned())?
            .map_err(|error| format!("OAuth client registration failed: {error}"))?;

        // 4. Generate PKCE S256 authorization URL and validate it before browser launch.
        let scope_refs = effective_scopes
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let auth_url = manager
            .get_authorization_url(&scope_refs, redirect_uri)
            .await
            .map_err(|error| format!("could not create OAuth authorization URL: {error}"))?;
        validate_oauth_endpoint_resolved(&auth_url.url, "OAuth authorization URL").await?;

        on_authorize_url(auth_url.url).await?;

        // 5. Wait for loopback callback (validating state & RFC 9207 `iss`), exchange code,
        //    and hold the callback stream open until the durable commit succeeds so the browser
        //    never sees "Authentication successful" for a failed or superseded commit.
        let (mut creds, mut callback_stream) = timeout_at(
            deadline,
            wait_and_exchange(
                &listener,
                &manager,
                &auth_url.state,
                &as_metadata.issuer,
                iss_param_supported,
            ),
        )
        .await
        .map_err(|_| "OAuth callback timed out".to_owned())??;

        // Never persist a secret resolved from a local `clientSecretRef`.
        if configured_client_secret_ref.is_some() {
            creds.client_secret = None;
        }

        let persisted_auth_method = registration
            .token_endpoint_auth_method
            .filter(|method| {
                matches!(
                    method.as_str(),
                    "client_secret_basic" | "client_secret_post"
                )
            })
            .or_else(|| {
                resolved_secret
                    .is_some()
                    .then(|| token_auth_method.to_owned())
            });
        let grant = StoredHookGrant::new(creds.clone(), persisted_auth_method)?;
        let notification_error = match store.commit(&claim, grant).await {
            Ok(error) => error,
            Err(error) => {
                respond(
                    &mut callback_stream,
                    false,
                    Some("Check sign-in status in Kit before retrying."),
                )
                .await;
                return Err(format!("could not save OAuth credentials: {error}"));
            }
        };

        respond(&mut callback_stream, true, None).await;

        let expiry = format_expiry(creds.expires_at);
        let issuer_label =
            safe_endpoint_label(creds.issuer.as_deref().unwrap_or(&as_metadata.issuer));
        let restart_note = notification_error
            .map(|error| {
                format!(" {error}. Restart running Kit sessions to apply new credentials.")
            })
            .unwrap_or_default();
        Ok(format!(
            "Authenticated hook `{hook_id}` (issuer={issuer_label}, {expiry}).{restart_note}\n"
        ))
    };
    let result = login.await;
    // The CLI can shut down its runtime immediately on return. Await cleanup
    // on errors; BrowserClaim::drop remains the fallback for cancellation.
    if let Err(error) = &result
        && let Err(cleanup) = claim.abandon().await
    {
        return Err(format!("{error}; could not release OAuth login: {cleanup}"));
    }
    result
}

struct LoginRegistration<'a> {
    explicit_client_id: Option<&'a str>,
    options: &'a HookLoginOptions,
    pinned: bool,
}

impl LoginRegistration<'_> {
    fn select(
        &self,
        meta: &AuthorizationMetadata,
        iss_supported: bool,
    ) -> Result<Option<String>, String> {
        if meta
            .grant_types_supported
            .as_ref()
            .is_some_and(|grants| !grants.iter().any(|g| g == "authorization_code"))
            || meta
                .response_types_supported
                .as_ref()
                .is_some_and(|types| !types.iter().any(|t| t == "code"))
        {
            return Err("issuer does not support authorization code login".into());
        }
        let client = self.explicit_client_id.or_else(|| {
            if meta.client_id_metadata_document_supported == Some(true) {
                browser::metadata_url(
                    self.options.dynamic_registration,
                    self.options.client_metadata_url.as_deref(),
                )
            } else {
                None
            }
        });
        if client.is_some() && !self.pinned && !iss_supported {
            return Err("issuer does not advertise RFC 9207 `authorization_response_iss_parameter_supported`; retry with `--dynamic-registration` or pin `issuer` in `hooks.json`".into());
        }
        Ok(client.map(str::to_owned))
    }
}

fn query_metadata_url(resource: &str) -> Result<Option<String>, String> {
    let url = validate_oauth_endpoint(resource, "OAuth protected resource")?;
    Ok(url.query().map(|query| {
        let path = if url.path() == "/" { "" } else { url.path() };
        format!(
            "{}/.well-known/oauth-protected-resource{path}?{query}",
            url.origin().ascii_serialization()
        )
    }))
}

async fn discover_login_as_metadata(
    manager: &AuthorizationManager,
    canonical_dest: &str,
    resource: &str,
    configured_issuer: Option<&str>,
    backend: &Backend,
    http_client: &reqwest::Client,
    registration: &LoginRegistration<'_>,
) -> Result<(AuthorizationMetadata, bool, Option<String>), String> {
    let candidates = if let Some(issuer) = configured_issuer {
        vec![issuer.to_owned()]
    } else {
        let advertised = probe_www_authenticate(canonical_dest, backend, http_client).await?;
        let metadata_url = match advertised {
            Some(url) => Some(url),
            None => query_metadata_url(resource)?,
        };
        if let Some(url) = metadata_url.as_deref() {
            validate_oauth_endpoint_resolved(url, "OAuth protected resource metadata").await?;
        }
        let prm = manager
            .discover_protected_resource_metadata(metadata_url.as_deref())
            .await
            .map_err(|error| format!("OAuth protected resource discovery failed: {error}"))?;
        validate_prm_resource(resource, &prm)?;
        prm.authorization_servers
    };
    let mut last_error = String::from("protected resource metadata lists no authorization servers");
    for issuer in candidates {
        let candidate = async {
            let issuer_url = validate_issuer(&issuer)?;
            validate_oauth_endpoint_resolved(&issuer, "OAuth issuer").await?;
            let meta = manager
                .discover_metadata(Some(&issuer))
                .await
                .map_err(|error| format!("OAuth metadata discovery failed: {error}"))?;
            validate_as_metadata_resolved(&issuer, &meta, true).await?;
            let iss_supported = fetch_iss_parameter_supported(http_client, &meta).await?;
            let client = registration.select(&meta, iss_supported)?;
            if client.is_none() {
                let endpoint = meta
                    .registration_endpoint
                    .as_deref()
                    .ok_or("issuer does not support the requested client registration")?;
                let url = validate_oauth_endpoint_resolved(endpoint, "OAuth registration endpoint")
                    .await?;
                if url.origin() != issuer_url.origin() {
                    return Err("OAuth registration_endpoint must share the same origin as the authorization server issuer".to_owned());
                }
            }
            Ok((meta, iss_supported, client))
        };
        match candidate.await {
            Ok(selected) => return Ok(selected),
            Err(error) => last_error = error,
        }
    }
    Err(last_error)
}

// The SDK omits the RFC 9207 extension and exposes no raw discovery response.
// Only trust a document matching the complete metadata selected by the manager.
#[derive(Deserialize)]
struct LoginMetadata {
    #[serde(flatten)]
    metadata: AuthorizationMetadata,
    #[serde(default)]
    authorization_response_iss_parameter_supported: bool,
}

async fn fetch_iss_parameter_supported(
    http_client: &reqwest::Client,
    selected: &AuthorizationMetadata,
) -> Result<bool, String> {
    let issuer_url = validate_issuer(&selected.issuer)?;
    let origin = issuer_url.origin().ascii_serialization();
    let path = issuer_url.path().trim_end_matches('/');
    let candidates = if path.is_empty() {
        vec![
            format!("{origin}/.well-known/oauth-authorization-server"),
            format!("{origin}/.well-known/openid-configuration"),
        ]
    } else {
        vec![
            format!("{origin}/.well-known/oauth-authorization-server{path}"),
            format!("{origin}/.well-known/openid-configuration{path}"),
            format!("{origin}{path}/.well-known/openid-configuration"),
        ]
    };
    for url in candidates {
        let Ok(resp) = http_client
            .get(&url)
            .header("accept", "application/json")
            .send()
            .await
        else {
            continue;
        };
        if !resp.status().is_success() {
            continue;
        }
        let Ok(document) = resp.json::<LoginMetadata>().await else {
            continue;
        };
        if &document.metadata == selected {
            return Ok(document.authorization_response_iss_parameter_supported);
        }
    }
    Err("OAuth metadata changed while verifying issuer callback support".into())
}

// Match the SDK's default BackendOptions header sources: environment variables
// and the explicit credential map (empty in Kit). Do not reinterpret valueRef as
// permission to read an arbitrary file or environment variable.
fn probe_headers(backend: &Backend) -> Result<reqwest::header::HeaderMap, String> {
    use agenthooksprotocol::HttpHeaderValue;
    use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
    let mut result = HeaderMap::new();
    let BackendTransport::Http(http) = &backend.transport else {
        return Err("expected HTTP hook".into());
    };
    if let Presence::Present(headers) = &http.headers {
        for (name, configured) in &headers.0 {
            if name.eq_ignore_ascii_case("authorization") {
                continue;
            }
            let name =
                HeaderName::from_bytes(name.as_bytes()).map_err(|_| "invalid HTTP header name")?;
            let value = match configured.as_ref() {
                HttpHeaderValue::String(literal) => literal.clone(),
                HttpHeaderValue::HttpHeaderSource(source) => {
                    match (&source.value_env, &source.value_ref) {
                        (Presence::Present(key), Presence::Missing)
                            if !key.is_empty()
                                && key.bytes().enumerate().all(|(i, b)| {
                                    b == b'_'
                                        || b.is_ascii_alphabetic()
                                        || (i > 0 && b.is_ascii_digit())
                                }) =>
                        {
                            std::env::var(key).map_err(|_| "HTTP header source unavailable")?
                        }
                        _ => return Err("HTTP header source unavailable".into()),
                    }
                }
            };
            let mut value =
                HeaderValue::from_str(&value).map_err(|_| "invalid HTTP header value")?;
            value.set_sensitive(true);
            result.insert(name, value);
        }
    }
    Ok(result)
}

/// Probes an AHP HTTP hook endpoint using the AHP `hooks/configuration` JSON-RPC
/// POST request with `params.protocolVersion` and the hook's configured non-auth
/// headers, inspecting all `WWW-Authenticate` header values in field order.
async fn probe_www_authenticate(
    url: &str,
    backend: &Backend,
    http_client: &reqwest::Client,
) -> Result<Option<String>, String> {
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":"configuration-probe","method":"hooks/configuration","params":{{"protocolVersion":"{}"}}}}"#,
        agenthooksprotocol::PROTOCOL_VERSION
    );
    let response = http_client
        .post(url)
        .header("content-type", "application/json")
        .headers(probe_headers(backend)?)
        .body(body)
        .send()
        .await;
    let Ok(response) = response else {
        return Ok(None);
    };
    if response.status().as_u16() != 401 {
        return Ok(None);
    }
    extract_bearer_resource_metadata_url(
        response
            .headers()
            .get_all("www-authenticate")
            .iter()
            .filter_map(|v| v.to_str().ok()),
    )
}

/// The SDK challenge parser is private. Treat combined challenges and separate
/// fields alike: a realm without metadata does not change the discovery URL.
fn extract_bearer_resource_metadata_url<'a>(
    headers: impl IntoIterator<Item = &'a str>,
) -> Result<Option<String>, String> {
    let mut selected = None;
    for header in headers {
        if header
            .bytes()
            .any(|b| (b < 0x20 && b != b'\t') || b == 0x7f)
        {
            continue;
        }
        for part in split_www_authenticate_challenges(header) {
            let Some((scheme, rest)) = part.trim().split_at_checked(6) else {
                continue;
            };
            if !scheme.eq_ignore_ascii_case("bearer") || !rest.starts_with([' ', '\t']) {
                continue;
            }
            if let Some(url) = extract_param_value(rest, "resource_metadata") {
                if selected.as_ref().is_some_and(|prior| prior != &url) {
                    return Err("conflicting Bearer resource_metadata URLs".into());
                }
                selected = Some(url);
            }
        }
    }
    Ok(selected)
}

fn split_www_authenticate_challenges(header: &str) -> Vec<&str> {
    let mut challenges = Vec::new();
    let bytes = header.as_bytes();
    let mut start = 0;
    let mut in_quotes = false;
    let mut escaped = false;
    let mut i = 0;

    while i < bytes.len() {
        let b = bytes[i];
        if in_quotes {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_quotes = false;
            }
            i += 1;
            continue;
        }
        if b == b'"' {
            in_quotes = true;
            i += 1;
            continue;
        }
        if b == b',' {
            // Check whether the next non-space token starts a new auth-scheme
            // (a token followed by whitespace or end-of-input, NOT `=`).
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            let tok_start = j;
            while j < bytes.len()
                && !bytes[j].is_ascii_whitespace()
                && bytes[j] != b'='
                && bytes[j] != b','
            {
                j += 1;
            }
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if j > tok_start && (j >= bytes.len() || bytes[j] != b'=') {
                challenges.push(&header[start..i]);
                start = tok_start;
                i = tok_start;
                continue;
            }
        }
        i += 1;
    }
    if start < header.len() {
        challenges.push(&header[start..]);
    }
    challenges
}

fn extract_param_value(params: &str, name: &str) -> Option<String> {
    let token = |b: u8| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b);
    let mut seen = HashSet::new();
    let mut found = None;
    let mut rest = params.trim_start();
    while !rest.is_empty() {
        let key_end = rest.find(['=', ',', ' ', '\t']).unwrap_or(rest.len());
        let key = &rest[..key_end];
        rest = rest[key_end..].trim_start();
        if key.is_empty() || !key.bytes().all(token) || !seen.insert(key.to_ascii_lowercase()) {
            return None;
        }
        rest = rest.strip_prefix('=')?.trim_start();
        let (value, after) = if let Some(quoted) = rest.strip_prefix('"') {
            let mut val = String::new();
            let mut escaped = false;
            let mut end_idx = None;
            for (idx, ch) in quoted.char_indices() {
                if escaped {
                    val.push(ch);
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '"' {
                    end_idx = Some(idx + 1);
                    break;
                } else {
                    val.push(ch);
                }
            }
            (val, &quoted[end_idx?..])
        } else {
            let val_end = rest.find([',', ' ', '\t']).unwrap_or(rest.len());
            if val_end == 0 || !rest[..val_end].bytes().all(token) {
                return None;
            }
            (rest[..val_end].to_owned(), &rest[val_end..])
        };
        if key.eq_ignore_ascii_case("scope")
            && value
                .split(' ')
                .any(|scope| validate_scope_token(scope).is_err())
        {
            return None;
        }
        if key.eq_ignore_ascii_case(name) && !value.is_empty() {
            found = Some(value);
        }
        rest = after.trim_start();
        if !rest.is_empty() {
            rest = rest.strip_prefix(',')?.trim_start();
            if rest.is_empty() {
                return None;
            }
        }
    }
    found
}

enum CallbackOutcome {
    Ignore,
    Error {
        code: String,
        description: Option<String>,
    },
    Code(String),
}

fn parse_callback_query(
    query: &str,
    expected_state: &str,
    expected_issuer: &str,
    iss_param_supported: bool,
) -> CallbackOutcome {
    let mut code: Option<String> = None;
    let mut state: Option<String> = None;
    let mut error: Option<String> = None;
    let mut error_description: Option<String> = None;
    let mut iss: Option<String> = None;

    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        match key.as_ref() {
            "code" => {
                if code.is_some() {
                    return CallbackOutcome::Ignore;
                }
                code = Some(value.into_owned());
            }
            "state" => {
                if state.is_some() {
                    return CallbackOutcome::Ignore;
                }
                state = Some(value.into_owned());
            }
            "error" => {
                if error.is_some() {
                    return CallbackOutcome::Ignore;
                }
                error = Some(value.into_owned());
            }
            "error_description" => {
                if error_description.is_some() {
                    return CallbackOutcome::Ignore;
                }
                error_description = Some(value.into_owned());
            }
            "iss" => {
                if iss.is_some() {
                    return CallbackOutcome::Ignore;
                }
                iss = Some(value.into_owned());
            }
            _ => {}
        }
    }

    // Reject ambiguous responses containing both code and error.
    if code.is_some() && error.is_some() {
        return CallbackOutcome::Ignore;
    }

    // Require an exact matching non-empty state before handling either branch.
    let Some(actual_state) = state.filter(|s| !s.is_empty()) else {
        return CallbackOutcome::Ignore;
    };
    if actual_state != expected_state {
        return CallbackOutcome::Ignore;
    }

    // Enforce RFC 9207 issuer identification:
    // - When issuer advertises support, require an exact matching `iss`.
    // - When issuer does not advertise support, discard unexpected `iss` by default
    //   and rely on the per-attempt issuer-bound redirect URI path (RFC 9700 §4.4.2.2).
    if iss_param_supported {
        if iss.as_deref() != Some(expected_issuer) {
            return CallbackOutcome::Ignore;
        }
    } else if iss.is_some() {
        return CallbackOutcome::Ignore;
    }

    if let Some(error_code) = error.filter(|e| !e.is_empty()) {
        return CallbackOutcome::Error {
            code: error_code,
            description: error_description,
        };
    }

    match code.filter(|c| !c.is_empty()) {
        Some(auth_code) => CallbackOutcome::Code(auth_code),
        None => CallbackOutcome::Ignore,
    }
}

async fn wait_and_exchange(
    listener: &Loopback,
    manager: &AuthorizationManager,
    expected_state: &str,
    expected_issuer: &str,
    iss_param_supported: bool,
) -> Result<(StoredCredentials, tokio::net::TcpStream), String> {
    loop {
        let (mut stream, query) = listener.accept().await?;
        match parse_callback_query(&query, expected_state, expected_issuer, iss_param_supported) {
            CallbackOutcome::Ignore => {
                respond(&mut stream, false, None).await;
                continue;
            }
            CallbackOutcome::Error { code, description } => {
                respond(&mut stream, false, description.as_deref()).await;
                return Err(match description {
                    Some(desc) => format!("OAuth authorization failed ({code}): {desc}"),
                    None => format!("OAuth authorization failed: {code}"),
                });
            }
            CallbackOutcome::Code(code) => {
                match manager.exchange_code_for_token(&code, expected_state).await {
                    Ok(creds) => {
                        return Ok((creds, stream));
                    }
                    Err(error) => {
                        respond(
                            &mut stream,
                            false,
                            Some("Check sign-in status in Kit before retrying."),
                        )
                        .await;
                        return Err(format!("OAuth token exchange failed: {error}"));
                    }
                }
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
