use std::{future::Future, sync::Arc};

use async_trait::async_trait;
use rmcp::transport::auth::{AuthError, AuthorizationManager, CredentialStore, StoredCredentials};
use zeroize::Zeroizing;

use crate::credentials::{
    CredentialEntry, CredentialRefreshLock, CredentialStorage, CredentialStoreError,
};

const NAMESPACE: &str = "mcp-oauth";

// The epoch is a separate opaque record: absent means the pre-logout generation.
// Never remove it when deleting credentials, or stale managers become valid again.
const EPOCH_NAMESPACE: &str = "mcp-oauth-epoch";

tokio::task_local! {
    static REFRESH_LOCK: (CredentialStorage, Arc<CredentialRefreshLock>);
}

fn same_storage(left: &CredentialStorage, right: &CredentialStorage) -> bool {
    match (left, right) {
        (CredentialStorage::Memory, CredentialStorage::Memory)
        | (CredentialStorage::Keychain, CredentialStorage::Keychain) => true,
        (CredentialStorage::Filesystem(left), CredentialStorage::Filesystem(right)) => {
            left == right
        }
        _ => false,
    }
}

async fn refresh_lock(
    storage: &CredentialStorage,
) -> Result<Arc<CredentialRefreshLock>, AuthError> {
    if let Ok(Some(lock)) = REFRESH_LOCK
        .try_with(|(owner, lock)| same_storage(owner, storage).then(|| Arc::clone(lock)))
    {
        return Ok(lock);
    }
    storage.lock_refresh().await.map(Arc::new).map_err(|error| {
        AuthError::InternalError(format!("could not lock MCP credential refresh: {error}"))
    })
}

/// Reuse the refresh transaction's lock in the adapter without recursive locking.
/// Blocking operations clone the owner so cancellation cannot release it mid-write.
pub(super) async fn with_refresh_lock<T>(
    storage: &CredentialStorage,
    operation: impl Future<Output = T>,
) -> Result<T, AuthError> {
    let lock = refresh_lock(storage).await?;
    Ok(REFRESH_LOCK.scope((storage.clone(), lock), operation).await)
}

/// Capture token and logout epoch for the point-in-time backend admission check.
/// Keep secrets zeroized and never expose them in diagnostics.
#[derive(PartialEq, Eq)]
pub(super) struct Snapshot {
    generation: Option<Zeroizing<Vec<u8>>>,
    credentials: Option<Zeroizing<Vec<u8>>>,
    expiry: Option<(u64, u64)>,
}

impl Snapshot {
    fn remaining(&self) -> Option<u64> {
        let (received_at, expires_in) = self.expiry?;
        // Match rmcp 3.9: wall-clock seconds and saturating elapsed time.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        Some(expires_in.saturating_sub(now.saturating_sub(received_at)))
    }

    pub(super) fn needs_refresh(&self) -> bool {
        // rmcp 3.9 uses a strict 30-second proactive refresh buffer.
        self.remaining().is_some_and(|remaining| remaining < 30)
    }

    pub(super) fn expired(&self) -> bool {
        self.remaining() == Some(0)
    }
}

#[derive(serde::Deserialize)]
struct StoredExpiry {
    token_received_at: Option<u64>,
    token_response: Option<TokenExpiry>,
}

#[derive(serde::Deserialize)]
struct TokenExpiry {
    expires_in: Option<u64>,
}

pub(super) async fn snapshot(
    storage: &CredentialStorage,
    identity: &str,
) -> Result<Snapshot, AuthError> {
    let lock = refresh_lock(storage).await?;
    let epoch = storage.entry(EPOCH_NAMESPACE, identity);
    let entry = storage.entry(NAMESPACE, identity);
    let (generation, credentials) = blocking(move || {
        let _lock = lock;
        Ok((epoch.load()?, entry.load()?))
    })
    .await?;
    let expiry = credentials
        .as_ref()
        .map(|bytes| {
            serde_json::from_slice::<StoredExpiry>(bytes)
                .map(|stored| {
                    stored
                        .token_received_at
                        .zip(stored.token_response.and_then(|token| token.expires_in))
                })
                .map_err(|_| AuthError::InternalError("could not read OAuth token expiry".into()))
        })
        .transpose()?
        .flatten();
    Ok(Snapshot {
        generation,
        credentials,
        expiry,
    })
}

/// Report observed removal separately from restart durability.
/// Errors before deletion completes remain outer errors.
pub(super) async fn invalidate(
    storage: &CredentialStorage,
    identity: &str,
) -> Result<(bool, Result<(), AuthError>), AuthError> {
    let mut generation = [0; 32];
    getrandom::fill(&mut generation).map_err(|error| {
        AuthError::InternalError(format!("could not create OAuth epoch: {error}"))
    })?;
    let lock = refresh_lock(storage).await?;
    let epoch = storage.entry(EPOCH_NAMESPACE, identity);
    let current = storage.entry(NAMESPACE, identity);
    let require_disk = matches!(storage, CredentialStorage::Filesystem(_));
    blocking(move || {
        let _lock = lock;
        // Fence first. A deletion failure reports an error but never re-enables old writers.
        epoch.save(&generation)?;
        let removed = current.delete()?;
        // The filesystem facade can retain mutations in memory while disk is
        // unavailable. Logout may only claim restart durability after every
        // fence and tombstone has crossed the persistence barrier.
        let durability = if require_disk {
            epoch.require_disk().and_then(|()| current.require_disk())
        } else {
            Ok(())
        }
        .map_err(|error| AuthError::InternalError(error.to_string()));
        Ok((removed, durability))
    })
    .await
}

/// Read presence without migrating, refreshing, or contacting the OAuth peer.
pub(super) async fn has_restorable_credentials(
    storage: &CredentialStorage,
    identity: &str,
    legacy_identity: Option<&str>,
) -> Result<bool, AuthError> {
    let current = storage.entry(NAMESPACE, identity);
    let epoch = storage.entry(EPOCH_NAMESPACE, identity);
    let legacy = legacy_identity.map(|identity| storage.entry(NAMESPACE, identity));
    let lock = refresh_lock(storage).await?;
    blocking(move || {
        let _lock = lock;
        if current.load()?.is_some() {
            return Ok(true);
        }
        if epoch.load()?.is_some() {
            return Ok(false);
        }
        match legacy {
            Some(entry) => Ok(entry.load()?.is_some()),
            None => Ok(false),
        }
    })
    .await
}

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
    let epoch = storage.entry(EPOCH_NAMESPACE, identity);
    let lock = refresh_lock(storage).await?;
    blocking(move || {
        let _lock = lock;
        // Logout is also a permanent migration tombstone. Shared legacy
        // credentials must not refill the cleared modern identity. Leave the
        // legacy record alone: another scoped identity may still own it.
        if epoch.load()?.is_some() {
            return Ok(());
        }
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

pub(super) async fn configure(
    storage: &CredentialStorage,
    manager: &mut AuthorizationManager,
    identity: &str,
) -> Result<(), AuthError> {
    manager.set_credential_store(McpCredentialStore::new(storage, identity).await?);
    Ok(())
}

#[derive(Clone, Copy)]
enum Source {
    Keychain,
    File,
}

struct McpCredentialStore {
    storage: CredentialStorage,
    epoch: CredentialEntry,
    generation: Option<Zeroizing<Vec<u8>>>,
    entry: CredentialEntry,
    source: Source,
}

impl McpCredentialStore {
    async fn new(storage: &CredentialStorage, identity: &str) -> Result<Self, AuthError> {
        let lock = refresh_lock(storage).await?;
        let epoch = storage.entry(EPOCH_NAMESPACE, identity);
        let snapshot = epoch.clone();
        let generation = blocking(move || {
            let _lock = lock;
            snapshot.load()
        })
        .await?;
        Ok(Self {
            storage: storage.clone(),
            entry: storage.entry(NAMESPACE, identity),
            epoch,
            generation,
            source: match storage {
                CredentialStorage::Keychain => Source::Keychain,
                CredentialStorage::Memory | CredentialStorage::Filesystem(_) => Source::File,
            },
        })
    }

    async fn access<T: Send + 'static>(
        &self,
        operation: impl FnOnce(CredentialEntry) -> Result<T, CredentialStoreError> + Send + 'static,
    ) -> Result<T, AuthError> {
        let lock = refresh_lock(&self.storage).await?;
        let epoch = self.epoch.clone();
        let generation = self.generation.clone();
        let entry = self.entry.clone();
        blocking(move || {
            let _lock = lock;
            if epoch.load()? != generation {
                return Ok(None);
            }
            operation(entry).map(Some)
        })
        .await?
        .ok_or(AuthError::AuthorizationRequired)
    }
}

#[async_trait]
impl CredentialStore for McpCredentialStore {
    async fn load(&self) -> Result<Option<StoredCredentials>, AuthError> {
        let bytes = self.access(|entry| entry.load()).await?;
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
        self.access(move |entry| entry.save(&bytes)).await
    }

    async fn clear(&self) -> Result<(), AuthError> {
        self.access(|entry| entry.delete().map(|_| ())).await
    }
}

async fn blocking<T: Send + 'static>(
    operation: impl FnOnce() -> Result<T, CredentialStoreError> + Send + 'static,
) -> Result<T, AuthError> {
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(|value| {
            AuthError::InternalError(format!("credential storage task failed: {value}"))
        })?
        .map_err(|value| AuthError::InternalError(value.to_string()))
}

#[cfg(test)]
pub(super) mod test_support {
    use crate::resilient_fs as fs;
    use std::{
        io,
        path::{Path, PathBuf},
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    };

    pub(crate) struct Backend {
        pub(crate) blocked: Arc<AtomicBool>,
    }

    // Forward normal disk operations unchanged; only directory persistence
    // fails, leaving accepted mutations queued by the production facade.
    macro_rules! forward {
        ($($name:ident($($arg:ident: $ty:ty),*) -> $out:ty;)+) => {
            $(fn $name(&self, $($arg: $ty),*) -> io::Result<$out> {
                fs::DiskBackend.$name($($arg),*)
            })+
        };
    }
    impl fs::Backend for Backend {
        forward! {
            open(path: &Path, options: &fs::DiskOpenOptions) -> Box<dyn fs::BackendFile>;
            metadata(path: &Path, follow: bool) -> std::fs::Metadata;
            read_dir(path: &Path) -> Vec<fs::DiskEntry>;
            read_link(path: &Path) -> PathBuf;
            canonicalize(path: &Path) -> PathBuf;
            create_dir(path: &Path, private: bool) -> ();
            remove_file(path: &Path) -> ();
            remove_dir(path: &Path) -> ();
            rename(from: &Path, to: &Path) -> ();
            set_permissions(path: &Path, permissions: std::fs::Permissions) -> ();
            acquire_lease(request: &fs::LeaseRequest) -> Box<dyn fs::BackendLease>;
            open_beneath(root: &Path, relative: &Path) -> Box<dyn fs::BackendFile>;
        }
        fn sync_directory(&self, path: &Path) -> io::Result<()> {
            if self.blocked.load(Ordering::SeqCst) {
                return Err(io::ErrorKind::StorageFull.into());
            }
            fs::DiskBackend.sync_directory(path)
        }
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
mod tests {
    use rmcp::transport::auth::{CredentialStore, StoredCredentials};

    use super::McpCredentialStore;
    use crate::credentials::CredentialStorage;

    #[tokio::test]
    async fn invalidation_reports_only_credentials_removed_by_successful_transaction() {
        let directory = tempfile::tempdir().unwrap();
        for storage in [
            CredentialStorage::Memory,
            CredentialStorage::Filesystem(directory.path().to_path_buf()),
        ] {
            let identity = "removed-login";
            let (removed, durability) = super::invalidate(&storage, identity).await.unwrap();
            assert!(!removed);
            durability.unwrap();
            storage
                .entry(super::NAMESPACE, identity)
                .save(b"saved login")
                .unwrap();
            let (removed, durability) = super::invalidate(&storage, identity).await.unwrap();
            assert!(removed);
            durability.unwrap();
            let (removed, durability) = super::invalidate(&storage, identity).await.unwrap();
            assert!(!removed);
            durability.unwrap();
        }
    }

    #[tokio::test]
    async fn invalidation_preserves_removal_when_durability_fails() {
        const CHILD: &str = "KIT_TEST_INVALIDATION_DURABILITY_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tools::mcp::credentials::tests::invalidation_preserves_removal_when_durability_fails",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        // Isolate the process-global facade; inject only at its real disk boundary.
        let blocked = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let filesystem =
            crate::resilient_fs::Fs::new(std::sync::Arc::new(super::test_support::Backend {
                blocked: blocked.clone(),
            }));
        assert!(crate::resilient_fs::initialize_global(filesystem).is_ok());
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().to_path_buf());
        let identity = "barrier-failure";
        let stale = McpCredentialStore::new(&storage, identity).await.unwrap();
        stale.save(credentials("saved login")).await.unwrap();
        blocked.store(true, std::sync::atomic::Ordering::SeqCst);
        let (removed, durability) = super::invalidate(&storage, identity).await.unwrap();
        assert!(removed);
        assert!(
            durability
                .unwrap_err()
                .to_string()
                .contains("retained only in this process")
        );
        assert!(matches!(
            stale.load().await,
            Err(rmcp::transport::auth::AuthError::AuthorizationRequired)
        ));
        let fresh = McpCredentialStore::new(&storage, identity).await.unwrap();
        assert!(fresh.load().await.unwrap().is_none());
        let (removed, durability) = super::invalidate(&storage, identity).await.unwrap();
        assert!(!removed);
        assert!(durability.is_err());
        blocked.store(false, std::sync::atomic::Ordering::SeqCst);
        let (removed, durability) = super::invalidate(&storage, identity).await.unwrap();
        assert!(!removed);
        durability.unwrap();
        assert!(
            !storage
                .entry(super::NAMESPACE, identity)
                .filesystem_path()
                .unwrap()
                .exists()
        );
        fresh
            .save(credentials("stale after retry"))
            .await
            .unwrap_err();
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
    async fn logout_tombstone_prevents_legacy_reimport() {
        let directory = tempfile::tempdir().unwrap();
        for storage in [
            CredentialStorage::Memory,
            CredentialStorage::Filesystem(directory.path().to_path_buf()),
        ] {
            let identity = "migration-logout-current";
            let legacy_identity = "migration-logout-legacy";
            super::invalidate(&storage, identity)
                .await
                .unwrap()
                .1
                .unwrap();
            // Models a legacy writer that does not understand the epoch, or a
            // legacy credential left behind by a partially failed deletion.
            let legacy = storage.entry(super::NAMESPACE, legacy_identity);
            legacy.save(b"late legacy credentials").unwrap();
            super::migrate_legacy(&storage, legacy_identity, identity)
                .await
                .unwrap();
            assert!(
                storage
                    .entry(super::NAMESPACE, identity)
                    .load()
                    .unwrap()
                    .is_none()
            );
            let fresh = McpCredentialStore::new(&storage, identity).await.unwrap();
            fresh.save(credentials("new login")).await.unwrap();
            super::migrate_legacy(&storage, legacy_identity, identity)
                .await
                .unwrap();
            assert_eq!(fresh.load().await.unwrap().unwrap().client_id, "new login");
        }
    }

    #[tokio::test]
    async fn queued_save_and_clear_cannot_cross_logout_epoch() {
        let storage = CredentialStorage::Memory;
        let identity = "queued-logout";
        let writer = McpCredentialStore::new(&storage, identity).await.unwrap();
        let clearer = McpCredentialStore::new(&storage, identity).await.unwrap();
        writer.save(credentials("old login")).await.unwrap();
        let (save, clear) = super::with_refresh_lock(&storage, async {
            let (saving, save_started) = tokio::sync::oneshot::channel();
            let save = tokio::spawn(async move {
                saving.send(()).unwrap();
                writer.save(credentials("late callback")).await
            });
            let (clearing, clear_started) = tokio::sync::oneshot::channel();
            let clear = tokio::spawn(async move {
                clearing.send(()).unwrap();
                clearer.clear().await
            });
            save_started.await.unwrap();
            clear_started.await.unwrap();
            super::invalidate(&storage, identity)
                .await
                .unwrap()
                .1
                .unwrap();
            let fresh = McpCredentialStore::new(&storage, identity).await.unwrap();
            fresh.save(credentials("new login")).await.unwrap();
            (save, clear)
        })
        .await
        .unwrap();
        assert!(save.await.unwrap().is_err());
        assert!(clear.await.unwrap().is_err());
        let fresh = McpCredentialStore::new(&storage, identity).await.unwrap();
        assert_eq!(fresh.load().await.unwrap().unwrap().client_id, "new login");
    }

    #[tokio::test]
    async fn adapter_round_trips_through_shared_memory() {
        let storage = CredentialStorage::Memory;
        let identity = format!("adapter-{}", std::process::id());
        let store = McpCredentialStore::new(&storage, &identity).await.unwrap();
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
    fn credentials(client: &str) -> StoredCredentials {
        StoredCredentials::new(client.into(), None, vec![], None)
    }

    async fn check_invalidation(storage: CredentialStorage, identity: &str) {
        let stale = McpCredentialStore::new(&storage, identity).await.unwrap();
        stale.save(credentials("old")).await.unwrap();
        let legacy_identity = format!("{identity}-legacy");
        let legacy = storage.entry(super::NAMESPACE, &legacy_identity);
        legacy.save(b"legacy").unwrap();
        let other = McpCredentialStore::new(&storage, &format!("{identity}-other"))
            .await
            .unwrap();
        other.save(credentials("unrelated")).await.unwrap();

        super::invalidate(&storage, identity)
            .await
            .unwrap()
            .1
            .unwrap();
        assert!(legacy.load().unwrap().is_some());
        assert!(
            storage
                .entry(super::NAMESPACE, identity)
                .load()
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            stale.load().await,
            Err(rmcp::transport::auth::AuthError::AuthorizationRequired)
        ));
        assert!(matches!(
            stale.save(credentials("late callback")).await,
            Err(rmcp::transport::auth::AuthError::AuthorizationRequired)
        ));

        let fresh = McpCredentialStore::new(&storage, identity).await.unwrap();
        fresh.save(credentials("new login")).await.unwrap();
        assert!(stale.clear().await.is_err());
        assert_eq!(fresh.load().await.unwrap().unwrap().client_id, "new login");
        assert_eq!(other.load().await.unwrap().unwrap().client_id, "unrelated");

        // Repeated logout must also fence managers born after the previous logout.
        super::invalidate(&storage, identity)
            .await
            .unwrap()
            .1
            .unwrap();
        assert!(fresh.save(credentials("late refresh")).await.is_err());
        let newest = McpCredentialStore::new(&storage, identity).await.unwrap();
        assert!(newest.load().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn logout_fences_stale_memory_managers_and_preserves_other_identities() {
        check_invalidation(CredentialStorage::Memory, "logout-memory").await;
    }

    #[tokio::test]
    async fn logout_fences_stale_filesystem_managers_and_preserves_other_identities() {
        let directory = tempfile::tempdir().unwrap();
        check_invalidation(
            CredentialStorage::Filesystem(directory.path().to_path_buf()),
            "logout-file",
        )
        .await;
    }

    #[tokio::test]
    async fn refresh_transaction_reuses_lock_for_adapter_operations() {
        let storage = CredentialStorage::Memory;
        let store = McpCredentialStore::new(&storage, "nested-refresh")
            .await
            .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            super::with_refresh_lock(&storage, async {
                super::with_refresh_lock(&storage, async {
                    store.save(credentials("refresh")).await.unwrap();
                    assert_eq!(store.load().await.unwrap().unwrap().client_id, "refresh");
                    store.clear().await.unwrap();
                })
                .await
                .unwrap();
            }),
        )
        .await
        .unwrap()
        .unwrap();
    }
    #[tokio::test]
    async fn filesystem_logout_persists_epoch_and_current_deletion() {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().to_path_buf());
        let current = storage.entry(super::NAMESPACE, "durable-logout");
        let legacy = storage.entry(super::NAMESPACE, "durable-legacy");
        current.save(b"current").unwrap();
        legacy.save(b"legacy").unwrap();
        super::with_refresh_lock(&storage, async {
            super::invalidate(&storage, "durable-logout")
                .await
                .unwrap()
                .1
                .unwrap();
        })
        .await
        .unwrap();
        assert!(!current.filesystem_path().unwrap().exists());
        assert!(legacy.filesystem_path().unwrap().exists());
        let epoch = storage.entry(super::EPOCH_NAMESPACE, "durable-logout");
        assert_eq!(
            std::fs::read(epoch.filesystem_path().unwrap())
                .unwrap()
                .len(),
            32
        );
    }
    #[tokio::test]
    async fn failed_logout_deletion_keeps_persisted_epoch_and_recovers_after_repair() {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().to_path_buf());
        let identity = "partial-logout";
        let stale = McpCredentialStore::new(&storage, identity).await.unwrap();
        stale.save(credentials("old login")).await.unwrap();
        let other = McpCredentialStore::new(&storage, "unrelated")
            .await
            .unwrap();
        other.save(credentials("unrelated login")).await.unwrap();
        storage.make_entry_undeletable_for_test(super::NAMESPACE, identity);
        let current = storage.entry(super::NAMESPACE, identity);
        let path = current.filesystem_path().unwrap();

        let error = super::invalidate(&storage, identity).await.unwrap_err();
        assert!(error.to_string().contains("must be a regular file"));
        let fresh = McpCredentialStore::new(&storage, identity).await.unwrap();
        assert!(fresh.load().await.is_err());
        let epoch = storage.entry(super::EPOCH_NAMESPACE, identity);
        assert_eq!(
            std::fs::read(epoch.filesystem_path().unwrap())
                .unwrap()
                .len(),
            32
        );
        assert!(path.is_dir(), "failure fixture must remain on disk");
        assert!(matches!(
            stale.load().await,
            Err(rmcp::transport::auth::AuthError::AuthorizationRequired)
        ));
        assert!(matches!(
            stale.save(credentials("late refresh")).await,
            Err(rmcp::transport::auth::AuthError::AuthorizationRequired)
        ));
        assert!(matches!(
            stale.clear().await,
            Err(rmcp::transport::auth::AuthError::AuthorizationRequired)
        ));
        assert_eq!(
            other.load().await.unwrap().unwrap().client_id,
            "unrelated login"
        );

        std::fs::remove_dir(path).unwrap();
        super::invalidate(&storage, identity)
            .await
            .unwrap()
            .1
            .unwrap();
        assert!(!path.exists());
        let fresh = McpCredentialStore::new(&storage, identity).await.unwrap();
        assert!(fresh.load().await.unwrap().is_none());
        fresh.save(credentials("new login")).await.unwrap();
        assert_eq!(fresh.load().await.unwrap().unwrap().client_id, "new login");
        assert!(stale.clear().await.is_err());
        assert_eq!(fresh.load().await.unwrap().unwrap().client_id, "new login");
    }
    #[tokio::test]
    async fn failed_logout_epoch_save_preserves_credentials_until_repaired_retry() {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().to_path_buf());
        let identity = "failed-epoch";
        let stale = McpCredentialStore::new(&storage, identity).await.unwrap();
        stale.save(credentials("old login")).await.unwrap();
        storage.make_entry_undeletable_for_test(super::EPOCH_NAMESPACE, identity);
        let current = storage.entry(super::NAMESPACE, identity);
        let before = std::fs::read(current.filesystem_path().unwrap()).unwrap();
        let error = super::invalidate(&storage, identity).await.unwrap_err();
        assert!(error.to_string().contains("must be a regular file"));
        assert_eq!(
            std::fs::read(current.filesystem_path().unwrap()).unwrap(),
            before
        );
        assert!(stale.save(credentials("late refresh")).await.is_err());
        let epoch = storage.entry(super::EPOCH_NAMESPACE, identity);
        std::fs::remove_dir(epoch.filesystem_path().unwrap()).unwrap();
        super::invalidate(&storage, identity)
            .await
            .unwrap()
            .1
            .unwrap();
        assert!(matches!(
            stale.load().await,
            Err(rmcp::transport::auth::AuthError::AuthorizationRequired)
        ));
        let fresh = McpCredentialStore::new(&storage, identity).await.unwrap();
        assert!(fresh.load().await.unwrap().is_none());
        fresh.save(credentials("recovered")).await.unwrap();
        assert_eq!(fresh.load().await.unwrap().unwrap().client_id, "recovered");
    }
}
