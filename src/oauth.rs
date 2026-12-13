use std::{
    future::Future,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::credentials::{CredentialEntry, CredentialRefreshLock, CredentialStorage};

pub(crate) mod browser;
pub(crate) mod endpoints;
pub(crate) mod machine;
pub(crate) const FLOW_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);

/// Protocols own their payload and legacy encoding; the envelope owns login lifetime.
pub(crate) trait Grant:
    Clone + Send + Sync + Serialize + serde::de::DeserializeOwned + 'static
{
    const NAMESPACE: &'static str;
    const LEGACY_HAS_GENERATION: bool = false;

    fn granted_scopes(&self) -> &[String] {
        &[]
    }

    fn decode_legacy(bytes: &[u8]) -> serde_json::Result<Self> {
        serde_json::from_slice(bytes)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum Record<G> {
    SignedOut,
    Pending {
        generation: String,
        expires_at_ms: u64,
    },
    Active {
        generation: String,
        credentials: Box<G>,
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

impl<G> Record<G> {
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

    fn into_active(self, expected: &str) -> Option<G> {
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
pub(crate) struct Authority<G> {
    grant: std::marker::PhantomData<G>,
    storage: CredentialStorage,
    identity: String,
    current: CredentialEntry,
    legacy: Option<CredentialEntry>,
}

pub(crate) enum Intent<'a, G> {
    Replace,
    Challenge(Option<&'a Lease<G>>),
}

// The worker owns this claim from admission through callback publication.
// Cancellation can release only its own pending generation. Expiry covers
// process exit or runtime shutdown when cleanup cannot run.
pub(crate) struct BrowserClaim<G: Grant> {
    pub(crate) lease: Lease<G>,
    pub(crate) granted_scopes: Vec<String>,
}

impl<G: Grant> Drop for BrowserClaim<G> {
    fn drop(&mut self) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let lease = self.lease.clone();
            runtime.spawn(async move {
                let _ = lease.abandon().await;
            });
        }
    }
}

impl<G: Grant> std::ops::Deref for BrowserClaim<G> {
    type Target = Lease<G>;

    fn deref(&self) -> &Lease<G> {
        &self.lease
    }
}

pub(crate) enum Claim<G: Grant> {
    Owned(BrowserClaim<G>),
    Pending(u64),
}

impl<G: Grant> Authority<G> {
    pub(crate) fn new(
        storage: &CredentialStorage,
        identity: String,
        legacy: Option<String>,
    ) -> Self {
        Self {
            grant: std::marker::PhantomData,
            storage: storage.clone(),
            current: storage.entry(G::NAMESPACE, &identity),
            legacy: legacy
                .filter(|legacy| legacy != &identity)
                .map(|legacy| storage.entry(G::NAMESPACE, &legacy)),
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

    pub(crate) async fn claim(&self, intent: Intent<'_, G>) -> Result<Claim<G>, String> {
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
                    return Err("OAuth login changed during authentication; retry sign-in".into());
                }
                current
            };
            let generation = new_generation()?;
            let expires_at_ms = now.saturating_add(FLOW_TIMEOUT.as_secs() * 1_000);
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
                // Snapshot the prior consent under the generation check, even
                // when the protocol manager has just been restored from disk.
                claim.granted_scopes = credentials.granted_scopes().to_vec();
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

    pub(crate) async fn active(&self) -> Result<Option<Lease<G>>, String> {
        Ok(self.active_grant().await?.map(|(lease, _)| lease))
    }

    pub(crate) async fn active_grant(&self) -> Result<Option<(Lease<G>, G)>, String> {
        self.run(|authority| Ok(authority.lease(authority.read()?)))
            .await
    }

    // Admission checks one complete record without waiting for issuer I/O or
    // migrating a legacy entry. Only the locked path may mutate credentials.
    pub(crate) async fn snapshot(&self) -> Result<Option<Lease<G>>, String> {
        let authority = self.clone();
        tokio::task::spawn_blocking(move || {
            Ok(authority
                .lease(authority.read_for_lease()?)
                .map(|(lease, _)| lease))
        })
        .await
        .map_err(|error| format!("credential storage task failed: {error}"))?
    }

    fn lease(&self, record: Record<G>) -> Option<(Lease<G>, G)> {
        match record {
            Record::Active {
                generation,
                credentials,
                ..
            } => Some((
                Lease {
                    authority: Arc::new(self.clone()),
                    generation,
                },
                *credentials,
            )),
            Record::SignedOut | Record::Pending { .. } => None,
        }
    }

    /// Read without waiting for an unrelated refresh or migrating a legacy grant.
    pub(crate) async fn grant_snapshot(&self) -> Result<Option<G>, String> {
        let authority = self.clone();
        tokio::task::spawn_blocking(move || {
            let Some(bytes) = authority
                .current
                .load()
                .map_err(|error| error.to_string())?
            else {
                return Ok(None);
            };
            match authority.parse_record(&bytes)? {
                Some(Record::Active { credentials, .. }) => Ok(Some(*credentials)),
                Some(_) => Ok(None),
                None => G::decode_legacy(&bytes)
                    .map(Some)
                    .map_err(|error| authority.invalid(error)),
            }
        })
        .await
        .map_err(|error| format!("credential storage task failed: {error}"))?
    }

    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Self) -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        let authority = self.clone();
        refresh_scope(&self.storage)
            .await?
            .run(move || operation(&authority))
            .await
    }

    fn read(&self) -> Result<Record<G>, String> {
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
        let credentials = Box::new(G::decode_legacy(&bytes).map_err(|error| self.invalid(error))?);
        let record = Record::Active {
            generation: new_generation()?,
            credentials,
            upgrade: None,
        };
        self.write(&record)?;
        self.cleanup_legacy();
        Ok(record)
    }

    fn read_for_lease(&self) -> Result<Record<G>, String> {
        // A lease only has authority over a record already carrying its
        // generation. A stale SDK callback cannot migrate data.
        if let Some(bytes) = self.current.load().map_err(|error| error.to_string())?
            && let Some(record) = self.parse_record(&bytes)?
        {
            return Ok(record);
        }
        Ok(Record::SignedOut)
    }

    fn parse_record(&self, bytes: &[u8]) -> Result<Option<Record<G>>, String> {
        let shape: RecordShape =
            serde_json::from_slice(bytes).map_err(|error| self.invalid(error))?;
        if shape.state || (shape.generation && !G::LEGACY_HAS_GENERATION) {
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

    fn write(&self, record: &Record<G>) -> Result<(), String> {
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
    fn save(&self, record: &Record<G>) -> Result<(), String> {
        let bytes = Zeroizing::new(
            serde_json::to_vec(record)
                .map_err(|error| format!("could not encode OAuth credentials: {error}"))?,
        );
        self.current.save(&bytes).map_err(|error| error.to_string())
    }

    fn cleanup_legacy(&self) {
        if let Err(error) = self.remove_legacy() {
            tracing::warn!(%error, "could not remove obsolete OAuth credentials");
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
pub(crate) struct Lease<G> {
    authority: Arc<Authority<G>>,
    generation: String,
}

impl<G: Grant> Lease<G> {
    pub(crate) fn generation(&self) -> &str {
        &self.generation
    }

    pub(crate) async fn remaining(&self) -> Result<u64, String> {
        self.authority
            .pending()
            .await?
            .filter(|(id, _)| id == &self.generation)
            .map(|(_, seconds)| seconds)
            .ok_or_else(|| "sign-in expired or was superseded; retry auth".into())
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

    pub(crate) async fn commit(&self, credentials: G) -> Result<(), String> {
        let expected = self.generation.clone();
        self.authority
            .run(move |authority| {
                let previous = authority.read_for_lease()?;
                if let Some((generation, expires_at_ms)) = previous.pending()
                    && generation == expected
                    && expires_at_ms > epoch_millis()?
                {
                    authority.save(&Record::Active {
                        generation: expected,
                        credentials: Box::new(credentials),
                        upgrade: None,
                    })?;
                    if authority.storage.is_persistent() && let Err(error) = authority.current.require_disk() {
                        // Recovery is FIFO. Confirm the rollback too: the new
                        // record might already have been renamed before sync failed.
                        if let Err(restore) = authority.write(&previous) {
                            return Err(format!("OAuth persistence uncertain; check sign-in status before retrying: {error}; rollback: {restore}"));
                        }
                        return Err(error.to_string());
                    }
                    return Ok(());
                }
                Err("authorization claim expired or was replaced".into())
            })
            .await
    }

    pub(crate) async fn load_grant(&self) -> Result<Option<G>, String> {
        let expected = self.generation.clone();
        self.authority
            .run(move |authority| Ok(authority.read_for_lease()?.into_active(&expected)))
            .await
    }

    pub(crate) async fn rotate(
        &self,
        credentials: G,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<bool, String> {
        let expected = self.generation.clone();
        self.authority
            .run(move |authority| {
                let mut record = authority.read_for_lease()?;
                if let Record::Active {
                    generation,
                    credentials: active,
                    ..
                } = &mut record
                    && *generation == expected
                {
                    // The blocking store may outlive a timed-out waiter. Check
                    // after acquiring the storage lock, before committing.
                    if deadline.is_some_and(|at| tokio::time::Instant::now() >= at) {
                        return Ok(false);
                    }
                    **active = credentials;
                    authority.save(&record)?;
                    return Ok(true);
                }
                Ok(false)
            })
            .await
    }

    pub(crate) async fn retire(&self) -> Result<(), String> {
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

pub(crate) fn new_generation() -> Result<String, String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes)
        .map_err(|error| format!("could not create OAuth generation: {error}"))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

pub(crate) struct RefreshScope {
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

pub(crate) async fn refresh_scope(
    storage: &CredentialStorage,
) -> Result<Arc<RefreshScope>, String> {
    if let Ok(Some(scope)) =
        REFRESH_SCOPE.try_with(|scope| same_storage(&scope.storage, storage).then(|| scope.clone()))
    {
        return Ok(scope);
    }
    let lock = storage
        .lock_refresh()
        .await
        .map_err(|error| format!("could not lock credential refresh: {error}"))?;
    Ok(Arc::new(RefreshScope {
        storage: storage.clone(),
        _lock: lock,
        serial: Arc::new(tokio::sync::Mutex::new(())),
    }))
}

impl RefreshScope {
    pub(crate) async fn scope<T>(self: Arc<Self>, future: impl Future<Output = T>) -> T {
        REFRESH_SCOPE.scope(self, future).await
    }

    // Cancellation cannot release the backend lock before a blocking mutation finishes.
    pub(crate) async fn run<T: Send + 'static>(
        self: Arc<Self>,
        operation: impl FnOnce() -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        let serial = self.serial.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let _scope = self;
            let _serial = serial;
            operation()
        })
        .await
        .map_err(|error| format!("credential storage task failed: {error}"))?
    }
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
