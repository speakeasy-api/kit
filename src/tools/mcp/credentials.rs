use async_trait::async_trait;
use rmcp::transport::auth::{AuthError, AuthorizationManager, CredentialStore, StoredCredentials};
use std::sync::Arc;
use zeroize::Zeroizing;

use crate::credentials::{CredentialEntry, CredentialStorage, CredentialStoreError};

// The SDK calls the credential adapter in the exchange future. A blocking
// store operation can outlive that future on timeout or cancellation. Pass
// the actual lease across the thread boundary before dispatching the work.
tokio::task_local! {
    static REFRESH: Arc<crate::credentials::CredentialRefreshLock>;
}

pub(super) async fn with_lease<T>(
    lease: crate::credentials::CredentialRefreshLock,
    operation: impl Future<Output = T>,
) -> T {
    REFRESH.scope(Arc::new(lease), operation).await
}

const NAMESPACE: &str = "mcp-oauth";

pub(super) async fn migrate_legacy(
    storage: &CredentialStorage,
    legacy_identity: &str,
    identity: &str,
) -> Result<(), AuthError> {
    if legacy_identity == identity {
        return Ok(());
    }
    let legacy = storage.entry(NAMESPACE, legacy_identity);
    let current = storage.entry(NAMESPACE, identity);
    blocking(move || {
        if let Some(bytes) = legacy.load()? {
            if current.load()?.is_none() {
                current.save(&bytes)?;
            }
            legacy.delete()?;
        }
        Ok(())
    })
    .await
}

pub(super) fn configure(
    storage: &CredentialStorage,
    manager: &mut AuthorizationManager,
    identity: &str,
) {
    manager.set_credential_store(McpCredentialStore {
        entry: storage.entry(NAMESPACE, identity),
        source: match storage {
            CredentialStorage::Keychain => Source::Keychain,
            CredentialStorage::Memory | CredentialStorage::Filesystem(_) => Source::File,
        },
    });
}

#[derive(Clone, Copy)]
enum Source {
    Keychain,
    File,
}

struct McpCredentialStore {
    entry: CredentialEntry,
    source: Source,
}

#[async_trait]
impl CredentialStore for McpCredentialStore {
    async fn load(&self) -> Result<Option<StoredCredentials>, AuthError> {
        let entry = self.entry.clone();
        let bytes = blocking(move || entry.load()).await?;
        bytes
            .map(|bytes| {
                serde_json::from_slice(&bytes).map_err(|value| {
                    AuthError::InternalError(format!(
                        "{}: {value}",
                        match self.source {
                            Source::Keychain => "invalid OAuth credentials in keychain",
                            Source::File => "invalid OAuth credential file",
                        }
                    ))
                })
            })
            .transpose()
    }

    async fn save(&self, credentials: StoredCredentials) -> Result<(), AuthError> {
        let bytes = Zeroizing::new(serde_json::to_vec(&credentials).map_err(|value| {
            AuthError::InternalError(format!("could not encode OAuth credentials: {value}"))
        })?);
        let entry = self.entry.clone();
        blocking(move || entry.save(&bytes)).await
    }

    async fn clear(&self) -> Result<(), AuthError> {
        let entry = self.entry.clone();
        blocking(move || entry.delete().map(|_| ())).await
    }
}

async fn blocking<T: Send + 'static>(
    operation: impl FnOnce() -> Result<T, CredentialStoreError> + Send + 'static,
) -> Result<T, AuthError> {
    let lease = REFRESH.try_with(Arc::clone).ok();
    tokio::task::spawn_blocking(move || {
        let _lease = lease;
        operation()
    })
    .await
    .map_err(|value| AuthError::InternalError(format!("credential storage task failed: {value}")))?
    .map_err(|value| AuthError::InternalError(value.to_string()))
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
    use rmcp::transport::auth::{CredentialStore, StoredCredentials};

    use super::{McpCredentialStore, Source};
    use crate::credentials::CredentialStorage;

    #[tokio::test]
    async fn cancelled_exchange_keeps_the_lock_until_its_store_write_finishes() {
        let storage = CredentialStorage::Memory;
        let lease = storage.lock_refresh().await.unwrap();
        let entry = storage.entry("mcp-oauth", "cancelled-exchange");
        let target = entry.clone();
        let (started, writing) = tokio::sync::oneshot::channel();
        let (resume, paused) = std::sync::mpsc::channel();
        let task = tokio::spawn(super::with_lease(
            lease,
            super::blocking(move || {
                started.send(()).unwrap();
                paused.recv().unwrap();
                target.save(b"replacement")
            }),
        ));
        writing.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let next = storage.lock_refresh();
        tokio::pin!(next);
        tokio::select! {
            biased;
            _ = &mut next => panic!("refresh entered during detached write"),
            () = std::future::ready(()) => {},
        }
        resume.send(()).unwrap();
        let _held = next.await.unwrap();
        assert_eq!(entry.load().unwrap().unwrap().as_slice(), b"replacement");
    }

    #[tokio::test]
    async fn legacy_identity_migration_is_idempotent_and_preserves_current_credentials() {
        let storage = CredentialStorage::Memory;
        let legacy = storage.entry("mcp-oauth", "legacy-identity");
        let current = storage.entry("mcp-oauth", "scoped-identity");
        legacy.save(b"legacy").unwrap();
        super::migrate_legacy(&storage, "legacy-identity", "scoped-identity")
            .await
            .unwrap();
        assert_eq!(current.load().unwrap().unwrap().as_slice(), b"legacy");
        assert!(legacy.load().unwrap().is_none());

        current.save(b"current").unwrap();
        super::migrate_legacy(&storage, "legacy-identity", "scoped-identity")
            .await
            .unwrap();
        assert_eq!(current.load().unwrap().unwrap().as_slice(), b"current");
    }

    #[tokio::test]
    async fn adapter_round_trips_through_shared_memory() {
        let storage = CredentialStorage::Memory;
        let identity = format!("adapter-{}", std::process::id());
        let store = McpCredentialStore {
            entry: storage.entry("mcp-oauth", &identity),
            source: Source::File,
        };
        store
            .save(StoredCredentials::new(
                "client".into(),
                None,
                vec!["read".into()],
                None,
            ))
            .await
            .unwrap();
        let loaded = store.load().await.unwrap().unwrap();
        assert_eq!(loaded.client_id, "client");
        assert_eq!(loaded.granted_scopes, ["read"]);
        store.clear().await.unwrap();
        assert!(store.load().await.unwrap().is_none());
    }
}
