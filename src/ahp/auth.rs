//! OAuth 2.1 and bearer authentication for Agent Hooks Protocol backends.
//!
//! Reuses Kit's shared `CredentialStorage`, cross-process refresh locking,
//! loopback callback HTML/parser, CIMD metadata URL, and file-secret reader
//! from the MCP OAuth stack while delegating protocol mechanics to
//! `agenthooksprotocol::auth::AuthorizationManager`.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    future::Future,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use agenthooksprotocol::{
    Authentication, AuthenticationOauth, AuthenticationOauthFlow, Backend, BackendTransport,
    Presence, Registration,
    adapters::registered::{
        AuthChallenge, AuthContext, AuthProvider, AuthPurpose, BearerCredential, HeaderContext,
        HeaderResolver, HeaderSource,
    },
    auth::{
        AuthError, AuthErrorCode, AuthProviders, AuthorizationManager, AuthorizationMetadata,
        BearerAuth, ClientMetadata, CredentialStore, InMemoryCredentialStore, OAuthFlow,
        ProtectedResourceMetadata, StoredCredentials,
    },
    client::{HookError, LocalFuture},
};
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpListener,
    sync::{Mutex as AsyncMutex, RwLock},
    time::{Instant, timeout, timeout_at},
};
use zeroize::Zeroizing;

use crate::{
    credentials::{CredentialEntry, CredentialStorage},
    tools::mcp::auth::{CLIENT_METADATA_URL, FLOW_TIMEOUT, request_target, respond},
};

const NAMESPACE: &str = "ahp-oauth";
const INDEX_NAMESPACE: &str = "ahp-oauth-index";
const LOGOUT_REV_NAMESPACE: &str = "ahp-oauth-logout-rev";
const KEYCHAIN_OPTIN_FILE: &str = "ahp-oauth-keychain-optin.json";
const OAUTH_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const OAUTH_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

static GENERATION_COUNTER: AtomicU64 = AtomicU64::new(1);

fn next_generation() -> String {
    let seq = GENERATION_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id();
    format!("gen-{pid}-{nanos}-{seq}")
}

/// Persisted OAuth grant wrapper that binds an opaque generation ID to the
/// stored credentials so concurrent refreshes, delayed 401s, and staged logins
/// can compare generations under `storage.lock_refresh()`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct StoredHookGrant {
    pub(crate) generation: String,
    pub(crate) credentials: StoredCredentials,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) token_endpoint_auth_method: Option<String>,
}

impl StoredHookGrant {
    fn new(credentials: StoredCredentials) -> Self {
        Self {
            generation: next_generation(),
            credentials,
            token_endpoint_auth_method: None,
        }
    }

    fn with_auth_method(credentials: StoredCredentials, auth_method: Option<String>) -> Self {
        Self {
            generation: next_generation(),
            credentials,
            token_endpoint_auth_method: auth_method,
        }
    }

    fn decode(bytes: &[u8]) -> Result<Self, AuthError> {
        if let Ok(grant) = serde_json::from_slice::<Self>(bytes) {
            return Ok(grant);
        }
        let credentials = serde_json::from_slice::<StoredCredentials>(bytes).map_err(|error| {
            AuthError::CredentialStore(format!("invalid OAuth credentials: {error}"))
        })?;
        let generation = format!("legacy-{}", credentials.expires_at.unwrap_or_default());
        Ok(Self {
            generation,
            credentials,
            token_endpoint_auth_method: None,
        })
    }
}

/// Persistent credential store backed by Kit's [`CredentialStorage`].
#[derive(Clone)]
pub(crate) struct KitCredentialStore {
    storage: CredentialStorage,
    entry: CredentialEntry,
    hook_id: Option<String>,
    identity: String,
}

impl KitCredentialStore {
    #[cfg(test)]
    pub(crate) fn new(storage: &CredentialStorage, identity: &str) -> Self {
        Self {
            storage: storage.clone(),
            entry: storage.entry(NAMESPACE, identity),
            hook_id: None,
            identity: identity.to_owned(),
        }
    }

    pub(crate) fn for_hook(storage: &CredentialStorage, hook_id: &str, identity: &str) -> Self {
        Self {
            storage: storage.clone(),
            entry: storage.entry(NAMESPACE, identity),
            hook_id: Some(hook_id.to_owned()),
            identity: identity.to_owned(),
        }
    }

    pub(crate) async fn load_grant(&self) -> Result<Option<StoredHookGrant>, AuthError> {
        let entry = self.entry.clone();
        let raw = tokio::task::spawn_blocking(move || entry.load())
            .await
            .map_err(|error| AuthError::CredentialStore(format!("storage task failed: {error}")))?
            .map_err(|error| AuthError::CredentialStore(error.to_string()))?;
        let Some(bytes) = raw else {
            return Ok(None);
        };
        StoredHookGrant::decode(&bytes).map(Some)
    }

    pub(crate) async fn load_credentials(&self) -> Result<Option<StoredCredentials>, AuthError> {
        Ok(self.load_grant().await?.map(|grant| grant.credentials))
    }

    pub(crate) async fn load_logout_revision(&self) -> Result<Option<String>, AuthError> {
        let Some(hook_id) = self.hook_id.as_deref() else {
            return Ok(None);
        };
        let rev_entry = self.storage.entry(LOGOUT_REV_NAMESPACE, hook_id);
        let raw = tokio::task::spawn_blocking(move || rev_entry.load())
            .await
            .map_err(|error| AuthError::CredentialStore(format!("storage task failed: {error}")))?
            .map_err(|error| AuthError::CredentialStore(error.to_string()))?;
        Ok(raw.and_then(|b| String::from_utf8(b.to_vec()).ok()))
    }

    /// Commits a grant under `storage.lock_refresh()`, keeping lock ownership
    /// inside a non-cancellable spawned task through completion of the blocking
    /// write. When `expected_state` is `Some((expected_generation, expected_logout_rev))`,
    /// verifies neither a concurrent login nor a concurrent logout occurred before
    /// committing.
    pub(crate) async fn save_grant_checked(
        &self,
        grant: StoredHookGrant,
        expected_state: Option<(Option<String>, Option<String>)>,
        require_disk: bool,
    ) -> Result<(), AuthError> {
        let storage = self.storage.clone();
        let entry = self.entry.clone();
        let hook_id = self.hook_id.clone();
        let identity = self.identity.clone();
        let persistent = self.storage.is_persistent();

        tokio::spawn(async move {
            let _lock = storage
                .lock_refresh()
                .await
                .map_err(|error| AuthError::CredentialStore(error.to_string()))?;
            let bytes =
                Zeroizing::new(serde_json::to_vec(&grant).map_err(|error| {
                    AuthError::CredentialStore(format!("encode failed: {error}"))
                })?);
            let index_entry = hook_id
                .as_deref()
                .map(|id| storage.entry(INDEX_NAMESPACE, id));
            let rev_entry = hook_id
                .as_deref()
                .map(|id| storage.entry(LOGOUT_REV_NAMESPACE, id));

            tokio::task::spawn_blocking(move || {
                if let Some((expected_gen, expected_rev)) = expected_state {
                    let current_gen = match entry
                        .load()
                        .map_err(|error| AuthError::CredentialStore(error.to_string()))?
                    {
                        Some(raw) => StoredHookGrant::decode(&raw).ok().map(|g| g.generation),
                        None => None,
                    };
                    if current_gen != expected_gen {
                        return Err(AuthError::CredentialStore(
                            "OAuth credentials changed concurrently during login; retry sign-in"
                                .into(),
                        ));
                    }
                    let current_rev = match rev_entry.as_ref() {
                        Some(rev) => rev
                            .load()
                            .map_err(|error| AuthError::CredentialStore(error.to_string()))?
                            .and_then(|b| String::from_utf8(b.to_vec()).ok()),
                        None => None,
                    };
                    if current_rev != expected_rev {
                        return Err(AuthError::CredentialStore(
                            "logout occurred while sign-in was in progress; retry sign-in".into(),
                        ));
                    }
                }
                if require_disk
                    && persistent
                    && storage.directory().is_none()
                    && let Some(ref id) = hook_id
                {
                    keychain_optin_record_blocking(id, &identity)?;
                }
                entry
                    .save(&bytes)
                    .map_err(|error| AuthError::CredentialStore(error.to_string()))?;
                if require_disk && persistent {
                    entry
                        .require_disk()
                        .map_err(|error| AuthError::CredentialStore(error.to_string()))?;
                }
                if let Some(index_entry) = index_entry {
                    let _ = record_hook_identity_blocking(&index_entry, &identity);
                }
                Ok::<(), AuthError>(())
            })
            .await
            .map_err(|error| AuthError::CredentialStore(format!("storage task failed: {error}")))?
        })
        .await
        .map_err(|error| AuthError::CredentialStore(format!("storage task panicked: {error}")))?
    }

    pub(crate) async fn clear_credentials(&self) -> Result<bool, AuthError> {
        let storage = self.storage.clone();
        let entry = self.entry.clone();
        let persistent = self.storage.is_persistent();
        tokio::spawn(async move {
            let _lock = storage
                .lock_refresh()
                .await
                .map_err(|error| AuthError::CredentialStore(error.to_string()))?;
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
        })
        .await
        .map_err(|error| AuthError::CredentialStore(format!("storage task panicked: {error}")))?
    }

    fn filesystem_fingerprint(&self) -> u64 {
        let Some(path) = self.entry.filesystem_path() else {
            return 0;
        };
        let Ok(meta) = std::fs::metadata(path) else {
            return 0;
        };
        let mtime_nanos = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        mtime_nanos ^ meta.len().rotate_left(17)
    }

    /// Returns `true` when this binding has an existing grant file on disk
    /// (even if corrupt or unreadable), is recorded in the hook's OAuth index,
    /// or (for Keychain storage) is recorded in the non-secret Keychain opt-in
    /// marker, allowing a fresh process to fail closed on unreadable credentials
    /// without breaking anonymous HTTP hooks that have never opted into OAuth.
    fn has_recorded_grant(&self) -> bool {
        if let Some(path) = self.entry.filesystem_path()
            && path.exists()
        {
            return true;
        }
        if let Some(hook_id) = self.hook_id.as_deref()
            && let Ok(Some(raw)) = self.storage.entry(INDEX_NAMESPACE, hook_id).load()
            && let Ok(identities) = serde_json::from_slice::<BTreeSet<String>>(&raw)
            && identities.contains(&self.identity)
        {
            return true;
        }
        if self.storage.is_persistent()
            && self.storage.directory().is_none()
            && keychain_optin_contains(&self.identity)
        {
            return true;
        }
        false
    }
}

fn keychain_optin_path() -> Option<std::path::PathBuf> {
    crate::credentials::os_user_data_dir().map(|dir| dir.join("kit").join(KEYCHAIN_OPTIN_FILE))
}

fn identity_digest(identity: &str) -> String {
    use sha2::{Digest, Sha256};
    let hash = Sha256::digest(identity.as_bytes());
    let mut out = String::with_capacity(64);
    for byte in hash {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn keychain_optin_contains(identity: &str) -> bool {
    let Some(path) = keychain_optin_path() else {
        return false;
    };
    let Ok(bytes) = std::fs::read(&path) else {
        return false;
    };
    let Ok(map) = serde_json::from_slice::<HashMap<String, BTreeSet<String>>>(&bytes) else {
        return false;
    };
    let digest = identity_digest(identity);
    map.values().any(|digests| digests.contains(&digest))
}

fn write_file_atomically(path: &Path, bytes: &[u8]) -> Result<(), AuthError> {
    use std::io::Write;
    atomicwrites::AtomicFile::new(path, atomicwrites::AllowOverwrite)
        .write(|file| file.write_all(bytes))
        .map_err(|error| {
            AuthError::CredentialStore(format!(
                "could not atomically write keychain OAuth opt-in marker: {error}"
            ))
        })
}

fn keychain_optin_record_blocking(hook_id: &str, identity: &str) -> Result<(), AuthError> {
    let path = keychain_optin_path().ok_or_else(|| {
        AuthError::CredentialStore(
            "could not determine user data directory for keychain OAuth opt-in marker".into(),
        )
    })?;
    let mut map: HashMap<String, BTreeSet<String>> = match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|error| {
            AuthError::CredentialStore(format!(
                "could not decode keychain OAuth opt-in marker: {error}"
            ))
        })?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
        Err(error) => {
            return Err(AuthError::CredentialStore(format!(
                "could not read keychain OAuth opt-in marker: {error}"
            )));
        }
    };
    if map
        .entry(hook_id.to_owned())
        .or_default()
        .insert(identity_digest(identity))
    {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|error| {
                AuthError::CredentialStore(format!(
                    "could not create keychain OAuth opt-in directory: {error}"
                ))
            })?;
        }
        let bytes = serde_json::to_vec(&map).map_err(|error| {
            AuthError::CredentialStore(format!(
                "could not encode keychain OAuth opt-in marker: {error}"
            ))
        })?;
        write_file_atomically(&path, &bytes)?;
    }
    Ok(())
}

fn keychain_optin_clear_blocking(hook_id: &str) {
    let Some(path) = keychain_optin_path() else {
        return;
    };
    let Ok(bytes) = std::fs::read(&path) else {
        return;
    };
    let Ok(mut map) = serde_json::from_slice::<HashMap<String, BTreeSet<String>>>(&bytes) else {
        return;
    };
    if map.remove(hook_id).is_some()
        && let Ok(updated) = serde_json::to_vec(&map)
    {
        let _ = write_file_atomically(&path, &updated);
    }
}

/// Monotonic per-binding preparation counter that advances whenever either a
/// local preparation occurs or a filesystem credential file's fingerprint changes,
/// guaranteeing `preparations()` never moves backward.
#[derive(Default)]
struct MonotonicPreparations {
    inner: Mutex<HashMap<String, (u64, u64)>>,
}

impl MonotonicPreparations {
    fn new() -> Self {
        Self::default()
    }

    fn bump(&self, key: &str) {
        if let Ok(mut map) = self.inner.lock() {
            let entry = map.entry(key.to_owned()).or_insert((0, 0));
            entry.1 = entry.1.saturating_add(1);
        }
    }

    fn observe(&self, key: &str, store: Option<&KitCredentialStore>) -> u64 {
        let disk = store
            .map(KitCredentialStore::filesystem_fingerprint)
            .unwrap_or(0);
        if let Ok(mut map) = self.inner.lock() {
            let entry = map.entry(key.to_owned()).or_insert((disk, 0));
            if entry.0 != disk {
                entry.0 = disk;
                entry.1 = entry.1.saturating_add(1);
            }
            entry.1
        } else {
            0
        }
    }
}

/// In-memory credential store backed by a shared `RwLock` so a pre-discovered
/// `AuthorizationManager` can be seeded with reloaded credentials inside
/// `storage.lock_refresh()` without repeating network discovery under the lock.
#[derive(Clone, Default)]
struct SharedMemoryCredentialStore {
    inner: Arc<RwLock<Option<StoredCredentials>>>,
}

impl SharedMemoryCredentialStore {
    fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(None)),
        }
    }

    async fn set(&self, credentials: StoredCredentials) {
        *self.inner.write().await = Some(credentials);
    }
}

impl CredentialStore for SharedMemoryCredentialStore {
    fn load(&self) -> LocalFuture<'_, Result<Option<StoredCredentials>, AuthError>> {
        Box::pin(async move { Ok(self.inner.read().await.clone()) })
    }

    fn save(&self, credentials: StoredCredentials) -> LocalFuture<'_, Result<(), AuthError>> {
        Box::pin(async move {
            *self.inner.write().await = Some(credentials);
            Ok(())
        })
    }

    fn clear(&self) -> LocalFuture<'_, Result<(), AuthError>> {
        Box::pin(async move {
            *self.inner.write().await = None;
            Ok(())
        })
    }
}

/// Saves a grant while holding an `Arc<CredentialRefreshLock>` inside the
/// blocking worker so even if the caller's future is canceled/dropped, the lock
/// cannot be released before the blocking write finishes.
async fn save_grant_holding_lock(
    store: &KitCredentialStore,
    lock: Arc<crate::credentials::CredentialRefreshLock>,
    grant: StoredHookGrant,
    require_disk: bool,
) -> Result<(), AuthError> {
    let bytes = Zeroizing::new(
        serde_json::to_vec(&grant)
            .map_err(|error| AuthError::CredentialStore(format!("encode failed: {error}")))?,
    );
    let entry = store.entry.clone();
    let persistent = store.storage.is_persistent();
    let index_entry = store
        .hook_id
        .as_deref()
        .map(|id| store.storage.entry(INDEX_NAMESPACE, id));
    let identity = store.identity.clone();
    tokio::task::spawn_blocking(move || {
        let _hold_lock = lock;
        entry.save(&bytes)?;
        if require_disk && persistent {
            entry.require_disk()?;
        }
        if let Some(index_entry) = index_entry {
            let _ = record_hook_identity_blocking(&index_entry, &identity);
        }
        Ok::<_, crate::credentials::CredentialStoreError>(())
    })
    .await
    .map_err(|error| AuthError::CredentialStore(format!("storage task failed: {error}")))?
    .map_err(|error| AuthError::CredentialStore(error.to_string()))
}

fn record_hook_identity_blocking(
    index_entry: &CredentialEntry,
    identity: &str,
) -> Result<(), crate::credentials::CredentialStoreError> {
    let mut identities: BTreeSet<String> = match index_entry.load()? {
        Some(raw) => serde_json::from_slice(&raw).unwrap_or_default(),
        None => BTreeSet::new(),
    };
    if identities.insert(identity.to_owned())
        && let Ok(bytes) = serde_json::to_vec(&identities)
    {
        index_entry.save(&bytes)?;
    }
    Ok(())
}

async fn clear_indexed_hook_identities(
    storage: &CredentialStorage,
    hook_id: &str,
    additional_identity: Option<&str>,
) -> Result<bool, AuthError> {
    let storage = storage.clone();
    let hook_id = hook_id.to_owned();
    let additional = additional_identity.map(str::to_owned);
    let persistent = storage.is_persistent();

    tokio::spawn(async move {
        let _lock = storage
            .lock_refresh()
            .await
            .map_err(|error| AuthError::CredentialStore(error.to_string()))?;
        let index_entry = storage.entry(INDEX_NAMESPACE, &hook_id);
        let rev_entry = storage.entry(LOGOUT_REV_NAMESPACE, &hook_id);
        let new_rev = next_generation();
        tokio::task::spawn_blocking(move || {
            let mut identities: BTreeSet<String> = match index_entry.load()? {
                Some(raw) => serde_json::from_slice(&raw).unwrap_or_default(),
                None => BTreeSet::new(),
            };
            if let Some(extra) = additional {
                identities.insert(extra);
            }
            let mut any_deleted = false;
            for id in &identities {
                let entry = storage.entry(NAMESPACE, id);
                if entry.delete()? {
                    any_deleted = true;
                }
                if persistent {
                    entry.require_disk()?;
                }
            }
            let _ = index_entry.delete();
            if persistent {
                index_entry.require_disk()?;
            }
            // Always advance the logout revision even when no grant existed so
            // any in-flight first login cannot commit after logout.
            rev_entry.save(new_rev.as_bytes())?;
            if persistent {
                rev_entry.require_disk()?;
                if storage.directory().is_none() {
                    keychain_optin_clear_blocking(&hook_id);
                }
            }
            Ok::<_, crate::credentials::CredentialStoreError>(any_deleted)
        })
        .await
        .map_err(|error| AuthError::CredentialStore(format!("storage task failed: {error}")))?
        .map_err(|error| AuthError::CredentialStore(error.to_string()))
    })
    .await
    .map_err(|error| AuthError::CredentialStore(format!("storage task panicked: {error}")))?
}

impl CredentialStore for KitCredentialStore {
    fn load(&self) -> LocalFuture<'_, Result<Option<StoredCredentials>, AuthError>> {
        Box::pin(self.load_credentials())
    }

    fn save(&self, credentials: StoredCredentials) -> LocalFuture<'_, Result<(), AuthError>> {
        Box::pin(async move {
            self.save_grant_checked(StoredHookGrant::new(credentials), None, true)
                .await
        })
    }

    fn clear(&self) -> LocalFuture<'_, Result<(), AuthError>> {
        Box::pin(async move {
            self.clear_credentials().await?;
            Ok(())
        })
    }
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
    let parsed = url::Url::parse(raw).map_err(|error| format!("invalid {label} URL: {error}"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(format!("{label} URL must not contain userinfo"));
    }
    if parsed.fragment().is_some() {
        return Err(format!("{label} URL must not contain a fragment"));
    }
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

/// Validates an OAuth endpoint URL syntactically and verifies that its DNS-resolved
/// addresses satisfy Kit's destination policy before connecting (in non-test builds).
pub(crate) async fn validate_oauth_endpoint_resolved(
    raw: &str,
    label: &str,
) -> Result<url::Url, String> {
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
            .map_err(|error| format!("could not resolve {label} host: {error}"))?
            .collect();
        validate_resolved_ips(&addrs, label)?;
    }
    Ok(parsed)
}

/// Validates RFC 8414 / OIDC Authorization Server Metadata (including DNS-resolved
/// destination policy on all advertised endpoints).
async fn validate_as_metadata_resolved(
    expected_issuer: &str,
    meta: &AuthorizationMetadata,
    require_authorization_endpoint: bool,
) -> Result<(), String> {
    validate_as_metadata(expected_issuer, meta, require_authorization_endpoint)?;
    validate_oauth_endpoint_resolved(&meta.issuer, "OAuth issuer").await?;
    validate_oauth_endpoint_resolved(&meta.token_endpoint, "OAuth token endpoint").await?;
    if let Some(auth_ep) = meta.authorization_endpoint.as_deref() {
        validate_oauth_endpoint_resolved(auth_ep, "OAuth authorization endpoint").await?;
    }
    if let Some(reg_ep) = meta.registration_endpoint.as_deref() {
        validate_oauth_endpoint_resolved(reg_ep, "OAuth registration endpoint").await?;
    }
    Ok(())
}
/// Validates RFC 8414 / OIDC Authorization Server Metadata:
/// - Exact issuer match (no trailing-slash stripping per RFC 8414 §3.3)
/// - HTTPS + destination policy + no fragment/userinfo on all advertised endpoints
/// - Same-origin enforcement on credential-bearing endpoints (`token_endpoint`,
///   `registration_endpoint`) relative to the validated issuer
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
    let issuer_url = validate_oauth_endpoint(&meta.issuer, "OAuth issuer")?;
    let token_url = validate_oauth_endpoint(&meta.token_endpoint, "OAuth token endpoint")?;
    if token_url.origin() != issuer_url.origin() {
        return Err(
            "OAuth token_endpoint must share the same origin as the authorization server issuer"
                .into(),
        );
    }
    if let Some(auth_ep) = meta.authorization_endpoint.as_deref() {
        validate_oauth_endpoint(auth_ep, "OAuth authorization endpoint")?;
    } else if require_authorization_endpoint {
        return Err("OAuth metadata is missing authorization_endpoint".into());
    }
    if let Some(reg_ep) = meta.registration_endpoint.as_deref() {
        let reg_url = validate_oauth_endpoint(reg_ep, "OAuth registration endpoint")?;
        if reg_url.origin() != issuer_url.origin() {
            return Err(
                "OAuth registration_endpoint must share the same origin as the authorization server issuer"
                    .into(),
            );
        }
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

/// Validates an explicit `--client-metadata-url` as a Client ID Metadata Document
/// URL (draft-ietf-oauth-client-id-metadata-document-00 §3):
/// - HTTPS scheme
/// - Non-root path (no `.` or `..` path segments before normalization)
/// - No userinfo, no fragment
pub(crate) fn validate_cimd_url(raw: &str) -> Result<(), String> {
    if let Some(after_scheme) = raw.strip_prefix("https://") {
        let authority_and_rest = after_scheme
            .split_once(['?', '#'])
            .map(|(head, _)| head)
            .unwrap_or(after_scheme);
        if let Some((_, raw_path)) = authority_and_rest.split_once('/')
            && raw_path.split('/').any(|seg| seg == "." || seg == "..")
        {
            return Err(
                "`--client-metadata-url` must not contain `.` or `..` path segments".into(),
            );
        }
    }
    let parsed = url::Url::parse(raw)
        .map_err(|error| format!("invalid `--client-metadata-url`: {error}"))?;
    if parsed.scheme() != "https" {
        return Err("`--client-metadata-url` must use HTTPS".into());
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("`--client-metadata-url` must not contain userinfo".into());
    }
    if parsed.fragment().is_some() {
        return Err("`--client-metadata-url` must not contain a fragment".into());
    }
    if parsed.path().is_empty() || parsed.path() == "/" {
        return Err("`--client-metadata-url` must have a non-root path".into());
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
        for scope in preset {
            validate_scope_token(scope)?;
        }
        if !cli_scopes.is_empty() {
            let preset_set: BTreeSet<&str> = preset.iter().map(String::as_str).collect();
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

/// Classifies `AuthError` into `HookError`, preserving retryable recovery for
/// transient transport/5xx/429 failures instead of treating them as permanent
/// credential rejections.
pub(crate) fn map_auth_error(error: AuthError) -> HookError {
    match &error {
        AuthError::TokenExchangeFailed(msg) | AuthError::TokenRefreshFailed(msg)
            if is_transient_token_error(msg) =>
        {
            return HookError::authentication(AuthErrorCode::ProviderFailed);
        }
        _ => {}
    }
    HookError::from(error)
}

fn is_transient_token_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    // An OAuth 2.0 server error response (e.g. `invalid_grant`, `invalid_client`)
    // is a confirmed rejection unless the error code itself is transient.
    if lower.contains("server returned error response") {
        return lower.contains("temporarily_unavailable") || lower.contains("server_error");
    }
    // `oauth2::RequestTokenError::Request(...)` formats as "Request failed",
    // non-JSON 5xx/proxy bodies as "Failed to parse server response", and
    // HTTP 5xx/429 errors as "HTTP status server error" / status codes.
    lower.contains("request failed")
        || lower.contains("requesterror")
        || lower.contains("failed to parse server response")
        || lower.contains("http status server error")
        || lower.contains("timed out")
        || lower.contains("timeout")
        || lower.contains("connection")
        || lower.contains("500")
        || lower.contains("502")
        || lower.contains("503")
        || lower.contains("504")
        || lower.contains("429")
        || lower.contains("temporarily_unavailable")
        || lower.contains("server_error")
}

fn supports_client_secret_post(meta: &AuthorizationMetadata) -> bool {
    match meta.token_endpoint_auth_methods_supported.as_deref() {
        None => true,
        Some(supported) => supported.iter().any(|m| m == "client_secret_post"),
    }
}

fn is_invalid_client_error(error: &AuthError) -> bool {
    matches!(error, AuthError::TokenExchangeFailed(msg) if msg.to_ascii_lowercase().contains("invalid_client"))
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
    validate_oauth_endpoint_resolved(issuer, "OAuth issuer")
        .await
        .map_err(|_| HookError::authentication(AuthErrorCode::UntrustedDestination))?;
    let manager = build_manager(resource, http_client).map_err(map_auth_error)?;
    let meta = manager
        .discover_metadata(Some(issuer))
        .await
        .map_err(map_auth_error)?;
    validate_as_metadata_resolved(issuer, &meta, require_auth_endpoint)
        .await
        .map_err(|_| HookError::authentication(AuthErrorCode::UntrustedDestination))?;
    Ok((manager, meta))
}

/// Retires the stored `access_token` (preserving `refresh_token`) when a 401
/// challenge fails before or during refresh, ensuring a rejected unexpired
/// token is never left active.
async fn retire_matching_access_token(
    storage: &CredentialStorage,
    store: &KitCredentialStore,
    rejected_attempt_id: Option<&str>,
) {
    let Some(rejected) = rejected_attempt_id else {
        return;
    };
    let Ok(lock) = storage.lock_refresh().await else {
        return;
    };
    let lock = Arc::new(lock);
    if let Ok(Some(current)) = store.load_grant().await
        && current.generation == rejected
        && current.credentials.access_token.is_some()
    {
        let mut retired = current.credentials.clone();
        retired.access_token = None;
        retired.expires_at = None;
        let _ = save_grant_holding_lock(
            store,
            Arc::clone(&lock),
            StoredHookGrant::with_auth_method(retired, current.token_endpoint_auth_method.clone()),
            false,
        )
        .await;
    }
}

/// Refreshes an interactive OAuth token:
/// 1. Discovers and validates AS metadata OUTSIDE `storage.lock_refresh()`.
/// 2. Acquires `storage.lock_refresh()` and rechecks the stored grant + generation.
/// 3. If a newer valid generation is already present, returns it without refreshing.
/// 4. Otherwise exchanges the refresh token using an in-memory staged manager,
///    retiring the rejected access token on failure while keeping refresh material,
///    and commits the rotated grant without the CLI `require_disk` barrier.
#[allow(clippy::too_many_arguments)]
async fn refresh_interactive_token(
    storage: &CredentialStorage,
    store: &KitCredentialStore,
    resource: &str,
    issuer_hint: Option<&str>,
    client_secret_ref: Option<&str>,
    www_auth: Option<&str>,
    rejected_attempt_id: Option<&str>,
    from_challenge: bool,
    http_client: Option<&reqwest::Client>,
) -> Result<StoredHookGrant, HookError> {
    for _attempt in 0..2 {
        // Peek at stored grant outside the lock to determine the issuer for discovery.
        let initial = store
            .load_grant()
            .await
            .map_err(map_auth_error)?
            .ok_or_else(|| HookError::authentication(AuthErrorCode::InteractionRequired))?;

        if !from_challenge && initial.credentials.has_valid_token() {
            return Ok(initial);
        }
        if from_challenge
            && initial.credentials.has_valid_token()
            && let Some(rejected) = rejected_attempt_id
            && initial.generation != rejected
        {
            return Ok(initial);
        }

        let effective_issuer = initial
            .credentials
            .issuer
            .as_deref()
            .or(issuer_hint)
            .map(str::to_owned);

        // Discover and validate AS metadata OUTSIDE the shared refresh lock,
        // binding the pre-discovered manager to a `SharedMemoryCredentialStore`
        // so we NEVER perform network discovery while holding `storage.lock_refresh()`.
        let staged_store = SharedMemoryCredentialStore::new();
        let discovery_result: Result<
            (AuthorizationManager, AuthorizationMetadata, String),
            HookError,
        > = if let Some(issuer) = effective_issuer {
            async {
                validate_oauth_endpoint_resolved(&issuer, "OAuth issuer")
                    .await
                    .map_err(|_| HookError::authentication(AuthErrorCode::UntrustedDestination))?;
                let manager = build_manager(resource, http_client)
                    .map_err(map_auth_error)?
                    .with_credential_store(Arc::new(staged_store.clone()));
                let meta = manager
                    .discover_metadata(Some(&issuer))
                    .await
                    .map_err(map_auth_error)?;
                validate_as_metadata_resolved(&issuer, &meta, false)
                    .await
                    .map_err(|_| HookError::authentication(AuthErrorCode::UntrustedDestination))?;
                Ok((manager, meta, issuer))
            }
            .await
        } else {
            async {
                let manager = build_manager(resource, http_client)
                    .map_err(map_auth_error)?
                    .with_credential_store(Arc::new(staged_store.clone()));
                manager
                    .handle_unauthorized(www_auth)
                    .await
                    .map_err(map_auth_error)?;
                if let Some(prm) = manager.protected_resource_metadata().await {
                    validate_prm_resource(resource, &prm)
                        .map_err(|_| HookError::authentication(AuthErrorCode::DiscoveryFailed))?;
                }
                let meta = manager
                    .authorization_metadata()
                    .await
                    .ok_or_else(|| HookError::authentication(AuthErrorCode::DiscoveryFailed))?;
                let issuer = meta.issuer.clone();
                validate_as_metadata_resolved(&issuer, &meta, false)
                    .await
                    .map_err(|_| HookError::authentication(AuthErrorCode::UntrustedDestination))?;
                Ok((manager, meta, issuer))
            }
            .await
        };
        let (manager, discovered_meta, discovered_issuer) = match discovery_result {
            Ok(ok) => ok,
            Err(error) => {
                if from_challenge {
                    retire_matching_access_token(storage, store, rejected_attempt_id).await;
                }
                return Err(error);
            }
        };

        // Resolve confidential PKCE client secret fresh if configured.
        let resolved_secret = match client_secret_ref {
            Some(reference) => match resolve_secret_ref(reference).await {
                Ok(secret) => Some(secret),
                Err(_) => {
                    if from_challenge {
                        retire_matching_access_token(storage, store, rejected_attempt_id).await;
                    }
                    return Err(HookError::authentication(
                        AuthErrorCode::CredentialUnavailable,
                    ));
                }
            },
            None => None,
        };
        let auth_method = if resolved_secret.is_some() {
            let preferred = initial.token_endpoint_auth_method.as_deref();
            match select_confidential_auth_method_with_preference(&discovered_meta, preferred) {
                Ok(method) => Some(method),
                Err(_) => {
                    if from_challenge {
                        retire_matching_access_token(storage, store, rejected_attempt_id).await;
                    }
                    return Err(HookError::authentication(
                        AuthErrorCode::InvalidConfiguration,
                    ));
                }
            }
        } else {
            None
        };

        // Acquire the shared refresh lock for recheck + exchange + commit.
        // Wrap in `Arc` so blocking mutations hold the lock through completion
        // even if this future is canceled.
        let lock = Arc::new(
            storage
                .lock_refresh()
                .await
                .map_err(|_| HookError::authentication(AuthErrorCode::ProviderFailed))?,
        );

        let current = store
            .load_grant()
            .await
            .map_err(map_auth_error)?
            .ok_or_else(|| HookError::authentication(AuthErrorCode::InteractionRequired))?;

        // If a valid token is already stored and wasn't the rejected generation, reuse it.
        if current.credentials.has_valid_token() {
            if !from_challenge {
                return Ok(current);
            }
            match rejected_attempt_id {
                None => return Ok(current),
                Some(rejected) if current.generation != rejected => return Ok(current),
                Some(_) => {}
            }
        }

        // If a concurrent re-login replaced the grant with a different issuer
        // while we were discovering metadata outside the lock, drop the lock
        // and restart discovery for the replacement grant's issuer so we never
        // send the replacement refresh token or client secret to the old issuer.
        if current.generation != initial.generation
            && current.credentials.issuer.as_deref() != Some(discovered_issuer.as_str())
        {
            drop(lock);
            continue;
        }

        if current.credentials.refresh_token.is_none() {
            // Retire the rejected access token if this was a matching 401.
            if from_challenge
                && rejected_attempt_id == Some(current.generation.as_str())
                && current.credentials.access_token.is_some()
            {
                let mut retired = current.credentials.clone();
                retired.access_token = None;
                retired.expires_at = None;
                let _ = save_grant_holding_lock(
                    store,
                    Arc::clone(&lock),
                    StoredHookGrant::with_auth_method(
                        retired,
                        current.token_endpoint_auth_method.clone(),
                    ),
                    false,
                )
                .await;
            }
            return Err(HookError::authentication(
                AuthErrorCode::InteractionRequired,
            ));
        }

        // Seed the pre-discovered manager's in-memory store with the reloaded grant
        // (zero network discovery inside `storage.lock_refresh()`).
        let mut staged_creds = current.credentials.clone();
        if let Some(secret) = &resolved_secret {
            staged_creds.client_secret = Some(secret.to_string());
        }
        staged_store.set(staged_creds).await;
        let mut active_method = auth_method;
        if let Some(method) = active_method {
            let client_meta = ClientMetadata {
                client_id: Some(current.credentials.client_id.clone()),
                client_secret: resolved_secret.as_ref().map(|s| s.to_string()),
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
            && matches!(error, AuthError::TokenRefreshFailed(msg) if msg.to_ascii_lowercase().contains("invalid_client"))
            && supports_client_secret_post(&discovered_meta)
        {
            let post_meta = ClientMetadata {
                client_id: Some(current.credentials.client_id.clone()),
                client_secret: resolved_secret.as_ref().map(|s| s.to_string()),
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

        return match refresh_result {
            Ok(mut refreshed) => {
                // Never persist a secret that came from a local `clientSecretRef`.
                if client_secret_ref.is_some() {
                    refreshed.client_secret = None;
                }
                let grant = StoredHookGrant::with_auth_method(refreshed, succeeded_auth_method);
                save_grant_holding_lock(store, Arc::clone(&lock), grant.clone(), false)
                    .await
                    .map_err(map_auth_error)?;
                Ok(grant)
            }
            Err(error) => {
                // Retire the rejected access token while preserving refresh material
                // and the original stored auth method preference (never overwriting a
                // working preference with a failed fallback).
                if from_challenge
                    && rejected_attempt_id == Some(current.generation.as_str())
                    && current.credentials.access_token.is_some()
                {
                    let mut retired = current.credentials.clone();
                    retired.access_token = None;
                    retired.expires_at = None;
                    let _ = save_grant_holding_lock(
                        store,
                        Arc::clone(&lock),
                        StoredHookGrant::with_auth_method(
                            retired,
                            current.token_endpoint_auth_method.clone(),
                        ),
                        false,
                    )
                    .await;
                }
                Err(map_auth_error(error))
            }
        };
    }

    Err(HookError::authentication(AuthErrorCode::ProviderFailed))
}

#[derive(Default)]
struct MachineTokenState {
    access_token: Option<String>,
    expires_at: Option<u64>,
    generation: Option<String>,
    metadata: Option<AuthorizationMetadata>,
    preferred_auth_method: Option<&'static str>,
}

impl MachineTokenState {
    fn has_valid_token(&self) -> bool {
        if self.access_token.is_none() {
            return false;
        }
        let Some(exp) = self.expires_at else {
            return true;
        };
        now_unix_secs().saturating_add(60) < exp
    }
}

struct OAuthBackendProvider {
    storage: CredentialStorage,
    http_client: Option<reqwest::Client>,
    /// Per-binding single-flight locks & in-memory token caches for
    /// `client_credentials` flows. Never persisted to interactive storage.
    machine_slots: RwLock<HashMap<String, Arc<AsyncMutex<MachineTokenState>>>>,
    preparations: MonotonicPreparations,
}

impl OAuthBackendProvider {
    fn new(storage: CredentialStorage, http_client: Option<reqwest::Client>) -> Self {
        Self {
            storage,
            http_client,
            machine_slots: RwLock::new(HashMap::new()),
            preparations: MonotonicPreparations::new(),
        }
    }

    fn bump_preparation(&self, key: &str) {
        self.preparations.bump(key);
    }

    fn preparation_count(&self, key: &str, store: Option<&KitCredentialStore>) -> u64 {
        self.preparations.observe(key, store)
    }

    async fn machine_slot(&self, cache_key: &str) -> Arc<AsyncMutex<MachineTokenState>> {
        if let Some(existing) = self.machine_slots.read().await.get(cache_key) {
            return Arc::clone(existing);
        }
        let mut map = self.machine_slots.write().await;
        Arc::clone(
            map.entry(cache_key.to_owned())
                .or_insert_with(|| Arc::new(AsyncMutex::new(MachineTokenState::default()))),
        )
    }

    #[allow(clippy::too_many_arguments)]
    async fn acquire_machine_token(
        &self,
        cache_key: &str,
        resource: &str,
        issuer: &str,
        client_id: &str,
        client_secret_ref: &str,
        scopes: &[String],
        force_refresh: bool,
        rejected_attempt_id: Option<&str>,
    ) -> Result<BearerCredential, HookError> {
        let slot = self.machine_slot(cache_key).await;
        let mut state = slot.lock().await;

        if state.has_valid_token()
            && let Some(token) = state.access_token.clone()
            && let Some(generation) = state.generation.clone()
        {
            if !force_refresh {
                return Ok(BearerCredential {
                    token,
                    attempt_id: generation,
                });
            }
            if let Some(rejected) = rejected_attempt_id
                && generation != rejected
            {
                return Ok(BearerCredential {
                    token,
                    attempt_id: generation,
                });
            }
            if rejected_attempt_id.is_none() {
                return Ok(BearerCredential {
                    token,
                    attempt_id: generation,
                });
            }
        }

        // Resolve the secret reference fresh on every acquisition so file rotations take effect.
        let secret = resolve_secret_ref(client_secret_ref)
            .await
            .map_err(|_| HookError::authentication(AuthErrorCode::CredentialUnavailable))?;

        let (manager, meta) = if let Some(cached_meta) = state.metadata.clone() {
            validate_as_metadata(issuer, &cached_meta, false)
                .map_err(|_| HookError::authentication(AuthErrorCode::UntrustedDestination))?;
            let manager = build_manager(resource, self.http_client.as_ref())
                .map_err(map_auth_error)?
                .with_credential_store(Arc::new(InMemoryCredentialStore::new()));
            let discovered = manager
                .discover_metadata(Some(issuer))
                .await
                .map_err(map_auth_error)?;
            validate_as_metadata(issuer, &discovered, false)
                .map_err(|_| HookError::authentication(AuthErrorCode::UntrustedDestination))?;
            (manager, discovered)
        } else {
            let (manager, meta) = discover_and_validate_as_metadata(
                resource,
                issuer,
                false,
                self.http_client.as_ref(),
            )
            .await?;
            (
                manager.with_credential_store(Arc::new(InMemoryCredentialStore::new())),
                meta,
            )
        };

        let initial_method = match state.preferred_auth_method {
            Some(method) => method,
            None => select_confidential_auth_method(&meta)
                .map_err(|_| HookError::authentication(AuthErrorCode::InvalidConfiguration))?,
        };
        let mut active_method = initial_method;
        let client_meta = ClientMetadata {
            client_id: Some(client_id.to_owned()),
            client_secret: Some(secret.to_string()),
            token_endpoint_auth_method: Some(active_method.to_owned()),
            ..ClientMetadata::default()
        };
        manager
            .register_client(client_meta)
            .await
            .map_err(map_auth_error)?;

        let scope_refs = scopes.iter().map(String::as_str).collect::<Vec<_>>();
        let mut exchange_result = manager.request_client_credentials_token(&scope_refs).await;

        // If `client_secret_basic` failed with `invalid_client` and the issuer
        // also supports `client_secret_post`, retry once with `client_secret_post`.
        if let Err(ref error) = exchange_result
            && active_method == "client_secret_basic"
            && is_invalid_client_error(error)
            && supports_client_secret_post(&meta)
        {
            active_method = "client_secret_post";
            let post_meta = ClientMetadata {
                client_id: Some(client_id.to_owned()),
                client_secret: Some(secret.to_string()),
                token_endpoint_auth_method: Some(active_method.to_owned()),
                ..ClientMetadata::default()
            };
            manager
                .register_client(post_meta)
                .await
                .map_err(map_auth_error)?;
            exchange_result = manager.request_client_credentials_token(&scope_refs).await;
        }

        match exchange_result {
            Ok(creds) => {
                let token = creds
                    .access_token
                    .ok_or_else(|| HookError::authentication(AuthErrorCode::ProviderFailed))?;
                let generation = next_generation();
                state.access_token = Some(token.clone());
                state.expires_at = creds.expires_at;
                state.generation = Some(generation.clone());
                state.metadata = Some(meta);
                state.preferred_auth_method = Some(active_method);
                self.bump_preparation(cache_key);
                Ok(BearerCredential {
                    token,
                    attempt_id: generation,
                })
            }
            Err(error) => {
                // Retire the rejected token if this was a matching 401.
                if force_refresh && state.generation.as_deref() == rejected_attempt_id {
                    state.access_token = None;
                    state.expires_at = None;
                }
                Err(map_auth_error(error))
            }
        }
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
                            false,
                            None,
                        )
                        .await?;
                    Ok(Some(cred))
                }
                OAuthFlow::AuthorizationCodePkce => {
                    if target.purpose() == AuthPurpose::Upload {
                        return Err(HookError::authentication(AuthErrorCode::UnsupportedBinding));
                    }
                    let store =
                        KitCredentialStore::for_hook(&self.storage, target.backend_id(), &identity);
                    let grant = store
                        .load_grant()
                        .await
                        .map_err(map_auth_error)?
                        .ok_or_else(|| {
                            HookError::authentication(AuthErrorCode::InteractionRequired)
                        })?;
                    if grant.credentials.has_valid_token()
                        && let Some(token) = grant.credentials.access_token
                    {
                        return Ok(Some(BearerCredential {
                            token,
                            attempt_id: grant.generation,
                        }));
                    }
                    let refreshed = refresh_interactive_token(
                        &self.storage,
                        &store,
                        resource,
                        target.issuer(),
                        target.client_secret_ref(),
                        None,
                        None,
                        false,
                        self.http_client.as_ref(),
                    )
                    .await?;
                    let token = refreshed.credentials.access_token.ok_or_else(|| {
                        HookError::authentication(AuthErrorCode::InteractionRequired)
                    })?;
                    self.bump_preparation(&identity);
                    Ok(Some(BearerCredential {
                        token,
                        attempt_id: refreshed.generation,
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
                    self.acquire_machine_token(
                        &cache_key,
                        resource,
                        issuer,
                        client_id,
                        client_secret_ref,
                        target.scopes(),
                        true,
                        challenge.attempt_id.as_deref(),
                    )
                    .await?;
                    Ok(())
                }
                OAuthFlow::AuthorizationCodePkce => {
                    if target.purpose() == AuthPurpose::Upload {
                        return Err(HookError::authentication(AuthErrorCode::UnsupportedBinding));
                    }
                    let store =
                        KitCredentialStore::for_hook(&self.storage, target.backend_id(), &identity);
                    refresh_interactive_token(
                        &self.storage,
                        &store,
                        resource,
                        target.issuer(),
                        target.client_secret_ref(),
                        www_auth,
                        challenge.attempt_id.as_deref(),
                        true,
                        self.http_client.as_ref(),
                    )
                    .await?;
                    self.bump_preparation(&identity);
                    Ok(())
                }
                _ => Err(HookError::authentication(AuthErrorCode::UnsupportedBinding)),
            }
        })
    }

    fn preparations(&self, context: &AuthContext) -> u64 {
        let Ok(target) = context.target() else {
            return 0;
        };
        let agenthooksprotocol::auth::AuthBinding::OAuth { flow, resource } = target.binding()
        else {
            return 0;
        };
        let Ok(identity) = credential_identity(
            target.backend_id(),
            target.purpose(),
            target.destination().as_str(),
            resource,
            target.issuer(),
            target.client_id(),
            target.preset_scopes(),
        ) else {
            return 0;
        };
        match flow {
            OAuthFlow::ClientCredentials => {
                let key = match target.client_secret_ref() {
                    Some(secret_ref) => format!("{identity}\0{secret_ref}"),
                    None => identity,
                };
                self.preparation_count(&key, None)
            }
            OAuthFlow::AuthorizationCodePkce => {
                let store =
                    KitCredentialStore::for_hook(&self.storage, target.backend_id(), &identity);
                self.preparation_count(&identity, Some(&store))
            }
            _ => 0,
        }
    }
}

/// Handles HTTP hooks without an explicit `authentication` block in `hooks.json`.
/// If the user has logged in via `kit hooks login <id>`, injects and refreshes
/// the stored OAuth token; otherwise leaves requests unauthenticated.
struct UnboundOAuthProvider {
    storage: CredentialStorage,
    http_client: Option<reqwest::Client>,
    preparations: MonotonicPreparations,
    /// Tracks unbound bindings known to require OAuth (either a stored grant
    /// was previously loaded or a 401/403 challenge was observed) so storage
    /// errors fail closed for known-authenticated hooks without breaking
    /// anonymous hooks.
    known_oauth_bindings: Mutex<HashSet<String>>,
}

impl UnboundOAuthProvider {
    fn new(storage: CredentialStorage, http_client: Option<reqwest::Client>) -> Self {
        Self {
            storage,
            http_client,
            preparations: MonotonicPreparations::new(),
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

    fn bump_preparation(&self, key: &str) {
        self.preparations.bump(key);
    }

    fn preparation_count(&self, key: &str, store: &KitCredentialStore) -> u64 {
        self.preparations.observe(key, Some(store))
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
            let store = KitCredentialStore::for_hook(&self.storage, target.backend_id(), &identity);
            let stored = match store.load_grant().await {
                Ok(grant) => grant,
                Err(error) => {
                    let is_corrupt_grant = matches!(
                        &error,
                        AuthError::CredentialStore(msg) if msg.contains("invalid OAuth credentials")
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
            if grant.credentials.has_valid_token()
                && let Some(token) = grant.credentials.access_token
            {
                return Ok(Some(BearerCredential {
                    token,
                    attempt_id: grant.generation,
                }));
            }
            if grant.credentials.refresh_token.is_some() {
                let refreshed = refresh_interactive_token(
                    &self.storage,
                    &store,
                    destination,
                    grant.credentials.issuer.as_deref(),
                    None,
                    None,
                    None,
                    false,
                    self.http_client.as_ref(),
                )
                .await?;
                if let Some(token) = refreshed.credentials.access_token {
                    self.bump_preparation(&identity);
                    return Ok(Some(BearerCredential {
                        token,
                        attempt_id: refreshed.generation,
                    }));
                }
            }
            // A known grant exists but has neither a usable access token nor a
            // refresh token — require re-login instead of falling back to guest.
            Err(HookError::authentication(
                AuthErrorCode::InteractionRequired,
            ))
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
            let store = KitCredentialStore::for_hook(&self.storage, target.backend_id(), &identity);
            self.mark_known_oauth(&identity);
            let stored = store.load_grant().await.map_err(map_auth_error)?;
            if let Some(grant) = stored {
                if grant.credentials.refresh_token.is_some() {
                    refresh_interactive_token(
                        &self.storage,
                        &store,
                        destination,
                        grant.credentials.issuer.as_deref(),
                        None,
                        www_auth,
                        challenge.attempt_id.as_deref(),
                        true,
                        self.http_client.as_ref(),
                    )
                    .await?;
                    self.bump_preparation(&identity);
                    return Ok(());
                }
                // Retire a rejected unexpired access token that has no refresh token
                // so subsequent requests don't keep replaying the rejected token.
                if challenge.attempt_id.as_deref() == Some(grant.generation.as_str())
                    && grant.credentials.access_token.is_some()
                {
                    let lock =
                        Arc::new(self.storage.lock_refresh().await.map_err(|_| {
                            HookError::authentication(AuthErrorCode::ProviderFailed)
                        })?);
                    if let Ok(Some(current)) = store.load_grant().await
                        && current.generation == grant.generation
                        && current.credentials.access_token.is_some()
                    {
                        let mut retired = current.credentials.clone();
                        retired.access_token = None;
                        retired.expires_at = None;
                        let _ = save_grant_holding_lock(
                            &store,
                            Arc::clone(&lock),
                            StoredHookGrant::new(retired),
                            false,
                        )
                        .await;
                    }
                }
            }
            Err(HookError::authentication(
                AuthErrorCode::InteractionRequired,
            ))
        })
    }

    fn preparations(&self, context: &AuthContext) -> u64 {
        let Ok(target) = context.target() else {
            return 0;
        };
        let destination = target.destination().as_str();
        let Ok(identity) = credential_identity(
            target.backend_id(),
            target.purpose(),
            destination,
            destination,
            None,
            None,
            None,
        ) else {
            return 0;
        };
        let store = KitCredentialStore::for_hook(&self.storage, target.backend_id(), &identity);
        self.preparation_count(&identity, &store)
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
        if self.dynamic_registration && self.client_metadata_url.is_some() {
            return Err(
                "`--dynamic-registration` and `--client-metadata-url` cannot be combined".into(),
            );
        }
        if self.dynamic_registration && self.client_id.is_some() {
            return Err("`--dynamic-registration` and `--client-id` cannot be combined".into());
        }
        if let Some(url) = self.client_metadata_url.as_deref() {
            validate_cimd_url(url)?;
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
        resource: Option<&'a str>,
        issuer: Option<&'a str>,
        client_id: Option<&'a str>,
        client_secret_ref: Option<&'a str>,
        scopes: Option<&'a [String]>,
        non_auth_headers: Vec<(String, String)>,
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
    let non_auth_headers = match &http.headers {
        Presence::Present(headers) => headers
            .0
            .iter()
            .filter(|(k, _)| !k.eq_ignore_ascii_case("authorization"))
            .filter_map(|(k, v)| match v.as_ref() {
                agenthooksprotocol::HttpHeaderValue::String(literal) => {
                    Some((k.clone(), literal.clone()))
                }
                _ => None,
            })
            .collect(),
        Presence::Missing => Vec::new(),
    };
    match &backend.authentication {
        Presence::Missing => HookAuthDescriptor::OAuthInteractive {
            url: &http.url,
            resource: None,
            issuer: None,
            client_id: None,
            client_secret_ref: None,
            scopes: None,
            non_auth_headers,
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
                        non_auth_headers,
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
    let Some(registration) = super::load_registration(root) else {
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
                let store = KitCredentialStore::for_hook(storage, id, &identity);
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
    let current_identity = if let Some(registration) = super::load_registration(root)
        && let Ok(backend) = find_backend(&registration, hook_id)
    {
        match describe_backend(backend) {
            HookAuthDescriptor::OAuthInteractive {
                url,
                resource,
                issuer,
                client_id,
                scopes,
                ..
            } => {
                let canonical_dest = canonical_destination(url)?;
                let effective_resource = resource.unwrap_or(&canonical_dest);
                Some(credential_identity(
                    hook_id,
                    AuthPurpose::Event,
                    &canonical_dest,
                    effective_resource,
                    issuer,
                    client_id,
                    scopes,
                )?)
            }
            _ => {
                non_interactive = true;
                None
            }
        }
    } else {
        None
    };

    let existed = clear_indexed_hook_identities(storage, hook_id, current_identity.as_deref())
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

    let registration = super::load_registration(root)
        .ok_or_else(|| format!("no hooks configured; unknown hook backend `{hook_id}`"))?;
    let backend = find_backend(&registration, hook_id)?;

    let (
        url,
        configured_resource,
        configured_issuer,
        configured_client_id,
        configured_client_secret_ref,
        configured_scopes,
        non_auth_headers,
    ) = match describe_backend(backend) {
        HookAuthDescriptor::OAuthInteractive {
            url,
            resource,
            issuer,
            client_id,
            client_secret_ref,
            scopes,
            non_auth_headers,
        } => (
            url,
            resource,
            issuer,
            client_id,
            client_secret_ref,
            scopes,
            non_auth_headers,
        ),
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
    let store = KitCredentialStore::for_hook(storage, hook_id, &identity);

    // Record the existing grant's generation and logout revision so committing
    // at the end cannot silently undo a concurrent logout (even on first login)
    // or overwrite a newer sign-in.
    let initial_generation = store
        .load_grant()
        .await
        .map_err(|error| error.to_string())?
        .map(|grant| grant.generation);
    let initial_logout_rev = store
        .load_logout_revision()
        .await
        .map_err(|error| error.to_string())?;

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
    let (as_metadata, iss_param_supported) = timeout_at(
        deadline,
        discover_login_as_metadata(
            &manager,
            &canonical_dest,
            resource,
            configured_issuer,
            &non_auth_headers,
            &effective_http,
        ),
    )
    .await
    .map_err(|_| "OAuth discovery timed out".to_owned())??;

    // 2. Determine client registration mode (pre-registered -> CIMD -> RFC 7591 DCR)
    //    BEFORE choosing the callback path:
    //    - CIMD (`https://kitagent.dev/oauth/client.json`) and pre-registered clients
    //      register the fixed path `/callback` (RFC 8252 §§7.3, 8.4: only port varies).
    //    - DCR registers a per-attempt issuer-bound path `/callback/<nonce>` (RFC 9700 §4.4.2.2).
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

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|error| format!("could not bind OAuth callback listener: {error}"))?;
    let callback_addr = listener
        .local_addr()
        .map_err(|error| format!("could not inspect OAuth callback listener: {error}"))?;
    let callback_path = if registration_client_id.is_none() {
        format!("/callback/{}", next_generation())
    } else {
        // Fixed `/callback` path (CIMD / pre-registered): when the hook is
        // unbound (issuer discovered dynamically) and the issuer does not
        // advertise RFC 9207 `authorization_response_iss_parameter_supported`,
        // refuse login so a mixed-up authorization response cannot be accepted
        // without an RFC 9700 §4.4.2 defense.
        if configured_issuer.is_none() && !iss_param_supported {
            return Err(
                "issuer does not advertise RFC 9207 `authorization_response_iss_parameter_supported`; retry with `--dynamic-registration` to bind a per-attempt callback path or pin `issuer` in `hooks.json`"
                    .into(),
            );
        }
        "/callback".to_owned()
    };
    let redirect_uri = format!("http://{callback_addr}{callback_path}");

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
        redirect_uris: vec![redirect_uri.clone()],
        grant_types: Some(vec!["authorization_code".into(), "refresh_token".into()]),
        response_types: Some(vec!["code".into()]),
        token_endpoint_auth_method: Some(token_auth_method.to_owned()),
        scope: (!effective_scopes.is_empty()).then(|| effective_scopes.join(" ")),
        ..ClientMetadata::default()
    };

    timeout_at(deadline, manager.register_client(client_metadata))
        .await
        .map_err(|_| "OAuth client registration timed out".to_owned())?
        .map_err(|error| format!("OAuth client registration failed: {error}"))?;

    // 4. Generate PKCE S256 authorization URL and validate it before browser launch.
    let scope_refs = effective_scopes
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let auth_url = manager
        .get_authorization_url(&scope_refs, &redirect_uri)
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
            &callback_path,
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

    // 6. Commit the completed grant atomically under `storage.lock_refresh()` with
    //    generation & logout-revision checking and the CLI durability barrier.
    let persisted_auth_method = resolved_secret
        .is_some()
        .then(|| token_auth_method.to_owned());
    if let Err(error) = store
        .save_grant_checked(
            StoredHookGrant::with_auth_method(creds.clone(), persisted_auth_method),
            Some((initial_generation, initial_logout_rev)),
            true,
        )
        .await
    {
        respond(
            &mut callback_stream,
            false,
            Some("Sign-in expired, was rejected, or could not be saved."),
        )
        .await;
        return Err(format!("could not save OAuth credentials: {error}"));
    }

    respond(&mut callback_stream, true, None).await;

    let expiry = format_expiry(creds.expires_at);
    let issuer_label = safe_endpoint_label(creds.issuer.as_deref().unwrap_or(&as_metadata.issuer));
    let restart_note = if storage.directory().is_none() {
        " Restart any running Kit sessions to apply new credentials."
    } else {
        ""
    };
    Ok(format!(
        "Authenticated hook `{hook_id}` (issuer={issuer_label}, {expiry}).{restart_note}\n"
    ))
}

async fn discover_login_as_metadata(
    manager: &AuthorizationManager,
    canonical_dest: &str,
    resource: &str,
    configured_issuer: Option<&str>,
    non_auth_headers: &[(String, String)],
    http_client: &reqwest::Client,
) -> Result<(AuthorizationMetadata, bool), String> {
    if let Some(issuer) = configured_issuer {
        validate_oauth_endpoint_resolved(issuer, "OAuth issuer").await?;
        let meta = manager
            .discover_metadata(Some(issuer))
            .await
            .map_err(|error| format!("OAuth metadata discovery failed: {error}"))?;
        validate_as_metadata_resolved(issuer, &meta, true).await?;
        let iss_supported = fetch_iss_parameter_supported(http_client, issuer).await;
        return Ok((meta, iss_supported));
    }

    // Unbound discovery: probe the hook endpoint with an AHP JSON-RPC POST first,
    // inspecting all WWW-Authenticate headers in order before well-known fallback.
    let www_auth = probe_www_authenticate(canonical_dest, non_auth_headers, http_client).await;
    let prm = if let Some(header) = www_auth.as_deref() {
        if let Some(rm_url) = extract_bearer_resource_metadata_url(header) {
            validate_oauth_endpoint_resolved(&rm_url, "OAuth protected resource metadata").await?;
            manager
                .discover_protected_resource_metadata(Some(&rm_url))
                .await
                .map_err(|error| format!("OAuth protected resource discovery failed: {error}"))?
        } else {
            manager
                .discover_protected_resource_metadata(None)
                .await
                .map_err(|error| format!("OAuth protected resource discovery failed: {error}"))?
        }
    } else {
        manager
            .discover_protected_resource_metadata(None)
            .await
            .map_err(|error| format!("OAuth protected resource discovery failed: {error}"))?
    };

    validate_prm_resource(resource, &prm)?;

    if prm.authorization_servers.is_empty() {
        return Err("protected resource metadata lists no authorization servers".into());
    }

    // Try policy-valid authorization servers in order until one yields valid metadata.
    let mut last_error = String::from("no usable authorization server found");
    for candidate in &prm.authorization_servers {
        if let Err(error) = validate_oauth_endpoint_resolved(candidate, "OAuth issuer").await {
            last_error = error;
            continue;
        }
        match manager.discover_metadata(Some(candidate)).await {
            Ok(meta) => match validate_as_metadata_resolved(candidate, &meta, true).await {
                Ok(()) => {
                    let iss_supported = fetch_iss_parameter_supported(http_client, candidate).await;
                    return Ok((meta, iss_supported));
                }
                Err(error) => {
                    last_error = error;
                }
            },
            Err(error) => {
                last_error = format!("OAuth metadata discovery failed for `{candidate}`: {error}");
            }
        }
    }

    Err(last_error)
}

async fn fetch_iss_parameter_supported(http_client: &reqwest::Client, issuer: &str) -> bool {
    let Ok(issuer_url) = url::Url::parse(issuer) else {
        return false;
    };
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
        let Ok(resp) = http_client.get(&url).send().await else {
            continue;
        };
        if !resp.status().is_success() {
            continue;
        }
        let Ok(json) = resp.json::<serde_json::Value>().await else {
            continue;
        };
        if json.get("issuer").and_then(|v| v.as_str()) == Some(issuer) {
            return json
                .get("authorization_response_iss_parameter_supported")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
        }
    }
    false
}

/// Probes an AHP HTTP hook endpoint using the AHP `hooks/configuration` JSON-RPC
/// POST request with `params.protocolVersion` and the hook's configured non-auth
/// headers, inspecting all `WWW-Authenticate` header values in field order.
async fn probe_www_authenticate(
    url: &str,
    non_auth_headers: &[(String, String)],
    http_client: &reqwest::Client,
) -> Option<String> {
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":"configuration-probe","method":"hooks/configuration","params":{{"protocolVersion":"{}"}}}}"#,
        agenthooksprotocol::PROTOCOL_VERSION
    );
    let mut request = http_client
        .post(url)
        .header("content-type", "application/json")
        .body(body);
    for (name, value) in non_auth_headers {
        if !name.eq_ignore_ascii_case("authorization") {
            request = request.header(name, value);
        }
    }
    let response = request.send().await.ok()?;
    if response.status().as_u16() != 401 {
        return None;
    }
    let mut first_bearer: Option<String> = None;
    for value in response.headers().get_all("www-authenticate") {
        let Ok(raw) = value.to_str() else {
            continue;
        };
        if extract_bearer_resource_metadata_url(raw).is_some() {
            return Some(raw.to_owned());
        }
        if first_bearer.is_none() && has_bearer_challenge(raw) {
            first_bearer = Some(raw.to_owned());
        }
    }
    first_bearer
}

/// Splits a `WWW-Authenticate` header value into challenge segments per RFC 9110 §11.6.1,
/// respecting quoted strings, and extracts `resource_metadata` ONLY from a `Bearer` challenge.
pub(crate) fn extract_bearer_resource_metadata_url(www_authenticate: &str) -> Option<String> {
    for challenge in split_www_authenticate_challenges(www_authenticate) {
        let trimmed = challenge.trim();
        let Some(rest) = strip_bearer_scheme(trimmed) else {
            continue;
        };
        if let Some(url) = extract_param_value(rest, "resource_metadata") {
            return Some(url);
        }
    }
    None
}

fn has_bearer_challenge(www_authenticate: &str) -> bool {
    split_www_authenticate_challenges(www_authenticate)
        .into_iter()
        .any(|challenge| strip_bearer_scheme(challenge.trim()).is_some())
}

fn strip_bearer_scheme(challenge: &str) -> Option<&str> {
    if challenge.len() < 6 || !challenge[..6].eq_ignore_ascii_case("bearer") {
        return None;
    }
    let rest = &challenge[6..];
    if rest.is_empty() {
        Some("")
    } else if rest.starts_with(|c: char| c.is_ascii_whitespace()) {
        Some(rest.trim_start())
    } else {
        None
    }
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
    let mut rest = params.trim_start();
    while !rest.is_empty() {
        let key_end = rest.find(['=', ',', ' ', '\t']).unwrap_or(rest.len());
        let key = &rest[..key_end];
        rest = rest[key_end..].trim_start();
        if !rest.starts_with('=') {
            // Skip past next comma
            if let Some(comma) = rest.find(',') {
                rest = rest[comma + 1..].trim_start();
                continue;
            }
            break;
        }
        rest = rest[1..].trim_start();
        let (value, after) = if let Some(quoted) = rest.strip_prefix('"') {
            let mut val = String::new();
            let mut escaped = false;
            let mut end_idx = quoted.len();
            for (idx, ch) in quoted.char_indices() {
                if escaped {
                    val.push(ch);
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '"' {
                    end_idx = idx + 1;
                    break;
                } else {
                    val.push(ch);
                }
            }
            (val, &quoted[end_idx..])
        } else {
            let val_end = rest.find([',', ' ', '\t']).unwrap_or(rest.len());
            (rest[..val_end].to_owned(), &rest[val_end..])
        };
        if key.eq_ignore_ascii_case(name) && !value.is_empty() {
            return Some(value);
        }
        rest = after.trim_start();
        if let Some(stripped) = rest.strip_prefix(',') {
            rest = stripped.trim_start();
        }
    }
    None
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
    listener: &TcpListener,
    expected_callback_path: &str,
    manager: &AuthorizationManager,
    expected_state: &str,
    expected_issuer: &str,
    iss_param_supported: bool,
) -> Result<(StoredCredentials, tokio::net::TcpStream), String> {
    loop {
        let (mut stream, _) = listener
            .accept()
            .await
            .map_err(|error| format!("OAuth callback accept failed: {error}"))?;
        let target = match timeout(Duration::from_secs(5), request_target(&mut stream)).await {
            Ok(Ok(target)) => target,
            _ => {
                respond(&mut stream, false, None).await;
                continue;
            }
        };

        let Some((path, query)) = target.split_once('?') else {
            respond(&mut stream, false, None).await;
            continue;
        };
        if path != expected_callback_path {
            respond(&mut stream, false, None).await;
            continue;
        }

        match parse_callback_query(query, expected_state, expected_issuer, iss_param_supported) {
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
                            Some("Sign-in expired, was rejected, or could not be saved."),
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
