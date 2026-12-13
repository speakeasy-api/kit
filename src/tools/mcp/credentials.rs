use std::{
    future::Future,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rmcp::transport::auth::{AuthError, CredentialStore, StoredCredentials};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::credentials::{CredentialEntry, CredentialRefreshLock, CredentialStorage};

const NAMESPACE: &str = "mcp-oauth";

#[derive(Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum Record {
    SignedOut,
    Pending {
        generation: String,
        expires_at_ms: u64,
    },
    Active {
        generation: String,
        credentials: Box<StoredCredentials>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        upgrade: Option<PendingUpgrade>,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PendingUpgrade {
    generation: String,
    expires_at_ms: u64,
}

impl Record {
    fn pending(&self) -> Option<(&str, u64)> {
        match self {
            Self::Pending {
                generation,
                expires_at_ms,
            }
            | Self::Active {
                upgrade:
                    Some(PendingUpgrade {
                        generation,
                        expires_at_ms,
                    }),
                ..
            } => Some((generation, *expires_at_ms)),
            Self::SignedOut | Self::Active { upgrade: None, .. } => None,
        }
    }

    fn into_active(self, expected: &str) -> Option<StoredCredentials> {
        match self {
            Self::Active {
                generation,
                credentials,
                ..
            } if generation == expected => Some(*credentials),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Authority {
    storage: CredentialStorage,
    identity: String,
    current: CredentialEntry,
    legacy: Option<CredentialEntry>,
}

pub(super) enum Intent<'a> {
    Replace,
    Challenge(Option<&'a Lease>),
}

// The worker owns this claim from admission through callback publication.
// Cancellation can release only its own pending generation. Expiry covers
// process exit or runtime shutdown when cleanup cannot run.
pub(super) struct BrowserClaim {
    pub lease: Lease,
    pub granted_scopes: Vec<String>,
}

impl Drop for BrowserClaim {
    fn drop(&mut self) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let lease = self.lease.clone();
            runtime.spawn(async move {
                let _ = lease.abandon().await;
            });
        }
    }
}

impl std::ops::Deref for BrowserClaim {
    type Target = Lease;

    fn deref(&self) -> &Lease {
        &self.lease
    }
}

pub(super) enum Claim {
    Owned(BrowserClaim),
    Pending(u64),
}

impl Authority {
    pub(crate) fn new(
        storage: &CredentialStorage,
        identity: String,
        legacy: Option<String>,
    ) -> Self {
        Self {
            storage: storage.clone(),
            current: storage.entry(NAMESPACE, &identity),
            legacy: legacy
                .filter(|legacy| legacy != &identity)
                .map(|legacy| storage.entry(NAMESPACE, &legacy)),
            identity,
        }
    }

    pub(crate) fn identity(&self) -> &str {
        &self.identity
    }

    pub(crate) async fn clear(&self) -> Result<(), String> {
        self.run(|authority| {
            authority.write(&Record::SignedOut)?;
            authority.cleanup_legacy();
            Ok(())
        })
        .await
    }

    pub(super) async fn claim(&self, intent: Intent<'_>) -> Result<Claim, String> {
        let (force, expected) = match intent {
            Intent::Replace => (true, None),
            Intent::Challenge(owner) => (false, owner.map(|lease| lease.generation.clone())),
        };
        self.run(move |authority| {
            let now = epoch_millis()?;
            let mut current = if force {
                Record::SignedOut
            } else {
                let current = authority.read()?;
                if let Some((_, expires_at_ms)) = current.pending()
                    && let Some(seconds) = remaining_seconds(expires_at_ms, now)
                {
                    return Ok(Claim::Pending(seconds));
                }
                let active_generation = match &current {
                    Record::Active { generation, .. } => Some(generation.as_str()),
                    Record::SignedOut | Record::Pending { .. } => None,
                };
                if active_generation != expected.as_deref() {
                    return Err(
                        "MCP login changed during authentication; rediscover the server".into(),
                    );
                }
                current
            };
            let generation = new_generation()?;
            let expires_at_ms = now.saturating_add(super::auth::FLOW_TIMEOUT.as_secs() * 1_000);
            // Return the guard from the blocking task itself: if the waiter
            // goes away during the write, dropping its result releases the claim.
            let mut claim = BrowserClaim {
                lease: Lease {
                    authority: Arc::new(authority.clone()),
                    generation,
                },
                granted_scopes: Vec::new(),
            };
            if let Record::Active {
                credentials,
                upgrade,
                ..
            } = &mut current
            {
                // Snapshot the grant under the same generation check as the upgrade.
                // A restored rmcp manager may not have loaded its in-memory scopes.
                claim.granted_scopes.clone_from(&credentials.granted_scopes);
                *upgrade = Some(PendingUpgrade {
                    generation: claim.generation.clone(),
                    expires_at_ms,
                });
            } else {
                current = Record::Pending {
                    generation: claim.generation.clone(),
                    expires_at_ms,
                };
            }
            authority.write(&current)?;
            if force {
                authority.cleanup_legacy();
            }
            Ok(Claim::Owned(claim))
        })
        .await
    }

    pub(crate) async fn pending(&self) -> Result<Option<(String, u64)>, String> {
        self.run(|authority| {
            let record = authority.read()?;
            let Some((generation, expires_at_ms)) = record.pending() else {
                return Ok(None);
            };
            Ok(remaining_seconds(expires_at_ms, epoch_millis()?)
                .map(|seconds| (generation.to_owned(), seconds)))
        })
        .await
    }

    pub(crate) async fn active(&self) -> Result<Option<Lease>, String> {
        self.run(|authority| Ok(authority.lease(authority.read()?)))
            .await
    }

    // Admission checks one complete record without waiting for issuer I/O or
    // migrating a legacy entry. Only the locked path may mutate credentials.
    pub(crate) async fn snapshot(&self) -> Result<Option<Lease>, String> {
        let authority = self.clone();
        tokio::task::spawn_blocking(move || Ok(authority.lease(authority.read_for_lease()?)))
            .await
            .map_err(|error| format!("credential storage task failed: {error}"))?
    }

    fn lease(&self, record: Record) -> Option<Lease> {
        match record {
            Record::Active { generation, .. } => Some(Lease {
                authority: Arc::new(self.clone()),
                generation,
            }),
            Record::SignedOut | Record::Pending { .. } => None,
        }
    }

    // Every read/modify/write (including migration and SDK callbacks) uses the
    // same backend lock. A canceled caller cannot release it ahead of a blocking
    // mutation. Each writer replaces one complete record; the only second write
    // is legacy cleanup, after the current record takes precedence durably.
    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Self) -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        let scope = refresh_scope(&self.storage).await?;
        let serial = scope.serial.clone().lock_owned().await;
        let authority = self.clone();
        tokio::task::spawn_blocking(move || {
            let _scope = scope;
            let _serial = serial;
            operation(&authority)
        })
        .await
        .map_err(|error| format!("credential storage task failed: {error}"))?
    }

    fn read(&self) -> Result<Record, String> {
        let bytes = if let Some(bytes) = self.current.load().map_err(|error| error.to_string())? {
            if let Some(record) = self.parse_record(&bytes)? {
                return Ok(record);
            }
            bytes
        } else if let Some(legacy) = &self.legacy
            && let Some(bytes) = legacy.load().map_err(|error| error.to_string())?
        {
            bytes
        } else {
            return Ok(Record::SignedOut);
        };
        let credentials = serde_json::from_slice(&bytes).map_err(|error| self.invalid(error))?;
        let record = Record::Active {
            generation: new_generation()?,
            credentials,
            upgrade: None,
        };
        self.write(&record)?;
        self.cleanup_legacy();
        Ok(record)
    }

    fn read_for_lease(&self) -> Result<Record, String> {
        // A lease only has authority over a record already carrying its
        // generation. A stale SDK callback cannot migrate data.
        if let Some(bytes) = self.current.load().map_err(|error| error.to_string())?
            && let Some(record) = self.parse_record(&bytes)?
        {
            return Ok(record);
        }
        Ok(Record::SignedOut)
    }

    fn parse_record(&self, bytes: &[u8]) -> Result<Option<Record>, String> {
        let shape: RecordShape =
            serde_json::from_slice(bytes).map_err(|error| self.invalid(error))?;
        if shape.state || shape.generation {
            return serde_json::from_slice(bytes)
                .map(Some)
                .map_err(|error| self.invalid(error));
        }
        Ok(None)
    }

    fn invalid(&self, error: serde_json::Error) -> String {
        let source = match self.storage {
            CredentialStorage::Keychain => "invalid OAuth credentials in keychain",
            CredentialStorage::Memory | CredentialStorage::Filesystem(_) => {
                "invalid OAuth credential file"
            }
        };
        format!("{source}: {error}")
    }

    fn write(&self, record: &Record) -> Result<(), String> {
        self.save(record)?;
        if self.storage.is_persistent() {
            self.current
                .require_disk()
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    // State transitions need disk durability. Same-generation SDK saves
    // can accept a token rotation kept in the guarded recovery buffer.
    fn save(&self, record: &Record) -> Result<(), String> {
        let bytes = Zeroizing::new(
            serde_json::to_vec(record)
                .map_err(|error| format!("could not encode OAuth credentials: {error}"))?,
        );
        self.current.save(&bytes).map_err(|error| error.to_string())
    }

    fn cleanup_legacy(&self) {
        if let Err(error) = self.remove_legacy() {
            tracing::warn!(%error, "could not remove obsolete MCP OAuth credentials");
        }
    }

    fn remove_legacy(&self) -> Result<(), String> {
        if let Some(legacy) = &self.legacy {
            legacy.delete().map_err(|error| error.to_string())?;
            if self.storage.is_persistent() {
                legacy.require_disk().map_err(|error| error.to_string())?;
            }
        }
        Ok(())
    }
}

// rmcp's legacy deserializer ignores unknown fields; take the strict path if
// a current marker is present, even if its value is malformed or null.
#[derive(Deserialize)]
struct RecordShape {
    #[serde(default, deserialize_with = "present")]
    state: bool,
    #[serde(default, deserialize_with = "present")]
    generation: bool,
}

fn present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    serde::de::IgnoredAny::deserialize(deserializer).map(|_| true)
}

#[derive(Clone)]
pub(crate) struct Lease {
    authority: Arc<Authority>,
    generation: String,
}

impl Lease {
    pub(crate) fn generation(&self) -> &str {
        &self.generation
    }

    pub(super) async fn remaining(&self) -> Result<u64, String> {
        self.authority
            .pending()
            .await?
            .filter(|(id, _)| id == &self.generation)
            .map(|(_, seconds)| seconds)
            .ok_or_else(|| "MCP sign-in expired or was superseded; retry auth".into())
    }

    pub(crate) async fn valid(&self) -> Result<bool, String> {
        Ok(self
            .authority
            .snapshot()
            .await?
            .is_some_and(|lease| lease.generation == self.generation))
    }

    pub(crate) async fn abandon(&self) -> Result<(), String> {
        let expected = self.generation.clone();
        self.authority
            .run(move |authority| {
                let mut record = authority.read_for_lease()?;
                if record.pending().is_some_and(|(id, _)| id == expected) {
                    if let Record::Active { upgrade, .. } = &mut record {
                        *upgrade = None;
                    } else {
                        record = Record::SignedOut;
                    }
                    authority.write(&record)?;
                }
                Ok(())
            })
            .await
    }

    pub(crate) async fn commit(&self, credentials: StoredCredentials) -> Result<(), String> {
        let expected = self.generation.clone();
        self.authority
            .run(move |authority| {
                if let Some((generation, expires_at_ms)) = authority.read_for_lease()?.pending()
                    && generation == expected
                    && expires_at_ms > epoch_millis()?
                {
                    return authority.write(&Record::Active {
                        generation: expected,
                        credentials: Box::new(credentials),
                        upgrade: None,
                    });
                }
                Err("MCP authorization claim expired or was replaced".into())
            })
            .await
    }
}

#[async_trait]
impl CredentialStore for Lease {
    async fn load(&self) -> Result<Option<StoredCredentials>, AuthError> {
        let expected = self.generation.clone();
        self.authority
            .run(move |authority| Ok(authority.read_for_lease()?.into_active(&expected)))
            .await
            .map_err(AuthError::InternalError)
    }

    async fn save(&self, credentials: StoredCredentials) -> Result<(), AuthError> {
        let expected = self.generation.clone();
        let saved = self
            .authority
            .run(move |authority| {
                let mut record = authority.read_for_lease()?;
                if let Record::Active {
                    generation,
                    credentials: active,
                    ..
                } = &mut record
                    && *generation == expected
                {
                    **active = credentials;
                    authority.save(&record)?;
                    return Ok(true);
                }
                Ok(false)
            })
            .await
            .map_err(AuthError::InternalError)?;
        if saved {
            Ok(())
        } else {
            Err(AuthError::AuthorizationRequired)
        }
    }

    async fn clear(&self) -> Result<(), AuthError> {
        let expected = self.generation.clone();
        self.authority
            .run(move |authority| {
                if let Record::Active {
                    generation,
                    upgrade,
                    ..
                } = authority.read_for_lease()?
                    && generation == expected
                {
                    // SDK clear retires its grant (e.g. on issuer mismatch),
                    // but does not cancel a browser claim owned separately.
                    let record = match upgrade {
                        Some(PendingUpgrade {
                            generation,
                            expires_at_ms,
                        }) => Record::Pending {
                            generation,
                            expires_at_ms,
                        },
                        None => Record::SignedOut,
                    };
                    authority.write(&record)?;
                }
                Ok(())
            })
            .await
            .map_err(AuthError::InternalError)
    }
}

fn epoch_millis() -> Result<u64, String> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| format!("invalid system clock: {error}"))?;
    u64::try_from(elapsed.as_millis()).map_err(|error| format!("invalid system clock: {error}"))
}

fn remaining_seconds(expires_at_ms: u64, now: u64) -> Option<u64> {
    (expires_at_ms > now).then(|| (expires_at_ms - now).div_ceil(1_000))
}

fn new_generation() -> Result<String, String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes)
        .map_err(|error| format!("could not create OAuth generation: {error}"))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

struct RefreshScope {
    storage: CredentialStorage,
    _lock: CredentialRefreshLock,
    // `join!` can poll concurrent adapter operations in one task. Even there,
    // each blocking read/modify/write must be exclusive within the scope.
    serial: Arc<tokio::sync::Mutex<()>>,
}

tokio::task_local! {
    static REFRESH_SCOPE: Arc<RefreshScope>;
}

fn same_storage(a: &CredentialStorage, b: &CredentialStorage) -> bool {
    match (a, b) {
        (CredentialStorage::Memory, CredentialStorage::Memory)
        | (CredentialStorage::Keychain, CredentialStorage::Keychain) => true,
        (CredentialStorage::Filesystem(a), CredentialStorage::Filesystem(b)) => a == b,
        _ => false,
    }
}

async fn refresh_scope(storage: &CredentialStorage) -> Result<Arc<RefreshScope>, String> {
    if let Ok(Some(scope)) =
        REFRESH_SCOPE.try_with(|scope| same_storage(&scope.storage, storage).then(|| scope.clone()))
    {
        return Ok(scope);
    }
    let lock = storage
        .lock_refresh()
        .await
        .map_err(|error| format!("could not lock MCP credential refresh: {error}"))?;
    Ok(Arc::new(RefreshScope {
        storage: storage.clone(),
        _lock: lock,
        serial: Arc::new(tokio::sync::Mutex::new(())),
    }))
}

pub(crate) async fn with_refresh_lock<T>(
    storage: &CredentialStorage,
    future: impl Future<Output = Result<T, AuthError>>,
) -> Result<T, AuthError> {
    let scope = refresh_scope(storage)
        .await
        .map_err(AuthError::InternalError)?;
    REFRESH_SCOPE.scope(scope, future).await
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
mod tests;
