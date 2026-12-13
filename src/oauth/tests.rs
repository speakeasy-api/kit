use super::*;
use rmcp::transport::auth::{AuthError, CredentialStore, StoredCredentials};

type Authority = super::Authority<StoredCredentials>;
type Lease = super::Lease<StoredCredentials>;
type BrowserClaim = super::BrowserClaim<StoredCredentials>;
type Record = super::Record<StoredCredentials>;

fn credentials(client: &str) -> StoredCredentials {
    StoredCredentials::new(client.into(), None, vec!["read".into()], None)
}

fn memory() -> Authority {
    Authority::new(&CredentialStorage::Memory, new_generation().unwrap(), None)
}

async fn owned(authority: &Authority, force: bool) -> BrowserClaim {
    match authority
        .claim(if force {
            Intent::Replace
        } else {
            Intent::Challenge(None)
        })
        .await
        .unwrap()
    {
        Claim::Owned(lease) => lease,
        Claim::Pending(_) => panic!("expected to own the authorization claim"),
    }
}

async fn upgrade(authority: &Authority, active: &Lease) -> BrowserClaim {
    let Claim::Owned(claim) = authority
        .claim(Intent::Challenge(Some(active)))
        .await
        .unwrap()
    else {
        panic!("expected to own the scope upgrade");
    };
    claim
}

#[tokio::test]
async fn migrates_plain_current_or_legacy_once_and_masks_old_credentials_after_sign_out() {
    for plain_current in [false, true] {
        let storage = CredentialStorage::Memory;
        let legacy_identity = new_generation().unwrap();
        let authority = Authority::new(
            &storage,
            new_generation().unwrap(),
            Some(legacy_identity.clone()),
        );
        let legacy = storage.entry(StoredCredentials::NAMESPACE, &legacy_identity);
        let old = serde_json::to_vec(&credentials("old")).unwrap();
        legacy.save(&old).unwrap();
        if plain_current {
            authority
                .current
                .save(&serde_json::to_vec(&credentials("current")).unwrap())
                .unwrap();
        }
        assert!(authority.snapshot().await.unwrap().is_none());
        assert_eq!(legacy.load().unwrap().unwrap().as_slice(), old);
        let active = authority.active().await.unwrap().unwrap();
        let expected = if plain_current { "current" } else { "old" };
        assert_eq!(active.load().await.unwrap().unwrap().client_id, expected);
        assert_eq!(
            active.generation(),
            authority.active().await.unwrap().unwrap().generation()
        );
        let bytes = authority.current.load().unwrap().unwrap();
        assert!(matches!(
            serde_json::from_slice::<Record>(&bytes).unwrap(),
            Record::Active { .. }
        ));
        assert!(legacy.load().unwrap().is_none());
        authority.clear().await.unwrap();
        assert!(!active.valid().await.unwrap());
        assert!(!legacy.delete().unwrap());
        // Simulate a legacy-only writer after logout. Its token cannot be
        // rediscovered once a current record exists.
        legacy.save(&old).unwrap();
        assert!(authority.active().await.unwrap().is_none());
        let bytes = authority.current.load().unwrap().unwrap();
        assert!(matches!(
            serde_json::from_slice::<Record>(&bytes).unwrap(),
            Record::SignedOut
        ));
    }
}

#[tokio::test]
async fn current_discriminator_cannot_fall_back_to_a_legacy_decode() {
    let authority = memory();
    let mut mixed = serde_json::to_value(credentials("plain")).unwrap();
    mixed["state"] = serde_json::Value::Null;
    authority
        .current
        .save(&serde_json::to_vec(&mixed).unwrap())
        .unwrap();
    assert!(authority.snapshot().await.is_err());
    assert!(authority.active().await.is_err());
    authority.clear().await.unwrap();
    assert!(authority.active().await.unwrap().is_none());
}

#[tokio::test]
async fn forced_claim_fences_pending_and_active_writers() {
    let authority = memory();
    let original = owned(&authority, false).await;
    assert!(matches!(
        authority.claim(Intent::Challenge(None)).await.unwrap(),
        Claim::Pending(1..=600)
    ));
    assert_eq!(
        authority.pending().await.unwrap().unwrap().0,
        original.generation()
    );
    assert!(matches!(
        original.save(credentials("pending")).await,
        Err(AuthError::AuthorizationRequired)
    ));
    original.clear().await.unwrap();

    let replacement = owned(&authority, true).await;
    original.abandon().await.unwrap();
    assert!(original.commit(credentials("stale")).await.is_err());
    assert_eq!(
        authority.pending().await.unwrap().unwrap().0,
        replacement.generation()
    );
    replacement
        .commit(credentials("first active"))
        .await
        .unwrap();
    replacement.abandon().await.unwrap(); // Committed leases cannot abandon active state.
    assert!(replacement.valid().await.unwrap());

    assert!(authority.claim(Intent::Challenge(None)).await.is_err());
    assert!(
        authority
            .claim(Intent::Challenge(Some(&original)))
            .await
            .is_err()
    );
    assert!(replacement.valid().await.unwrap());
    let next = upgrade(&authority, &replacement).await;
    assert!(replacement.valid().await.unwrap());
    replacement.clear().await.unwrap();
    assert!(!replacement.valid().await.unwrap());
    assert_eq!(
        authority.pending().await.unwrap().unwrap().0,
        next.generation()
    );
    next.commit(credentials("second active")).await.unwrap();
    replacement.clear().await.unwrap();
    assert!(matches!(
        replacement.save(credentials("stale")).await,
        Err(AuthError::AuthorizationRequired)
    ));
    assert_eq!(
        next.load().await.unwrap().unwrap().client_id,
        "second active"
    );
    next.clear().await.unwrap();
    assert!(!next.valid().await.unwrap());
    assert!(
        authority
            .claim(Intent::Challenge(Some(&next)))
            .await
            .is_err()
    );
    // The caller that observed the SDK retirement may retry without its old lease.
    assert!(owned(&authority, false).await.remaining().await.is_ok());
}

#[tokio::test]
async fn expired_claim_cannot_commit_and_can_be_replaced() {
    let authority = memory();
    let expired = owned(&authority, false).await;
    let generation = expired.generation().to_owned();
    authority
        .run(move |authority| {
            authority.write(&Record::Pending {
                generation,
                expires_at_ms: 0,
            })
        })
        .await
        .unwrap();
    assert!(authority.pending().await.unwrap().is_none());
    assert!(expired.commit(credentials("expired")).await.is_err());
    let next = owned(&authority, false).await;
    assert_ne!(next.generation(), expired.generation());
    expired.abandon().await.unwrap();
    next.commit(credentials("active")).await.unwrap();
}

#[tokio::test]
async fn expired_rotation_leaves_the_active_grant_unchanged() {
    let authority = memory();
    let active = owned(&authority, false).await;
    active.commit(credentials("original")).await.unwrap();
    assert!(
        !active
            .rotate(credentials("late"), Some(tokio::time::Instant::now()))
            .await
            .unwrap()
    );
    assert_eq!(
        active.load_grant().await.unwrap().unwrap().client_id,
        "original"
    );
}

#[tokio::test]
async fn ordinary_upgrade_keeps_latest_grant_until_commit() {
    let authority = memory();
    let active = owned(&authority, false).await;
    active.commit(credentials("original")).await.unwrap();

    let canceled = upgrade(&authority, &active).await;
    assert!(matches!(
        authority
            .claim(Intent::Challenge(Some(&active)))
            .await
            .unwrap(),
        Claim::Pending(_)
    ));
    assert_eq!(
        authority.active().await.unwrap().unwrap().generation(),
        active.generation()
    );
    assert!(active.valid().await.unwrap());
    active.save(credentials("rotated")).await.unwrap();
    assert!(canceled.remaining().await.is_ok());
    canceled.abandon().await.unwrap();
    assert!(authority.pending().await.unwrap().is_none());
    assert_eq!(active.load().await.unwrap().unwrap().client_id, "rotated");

    let expired = upgrade(&authority, &active).await;
    authority
        .run(|authority| {
            let mut record = authority.read_for_lease()?;
            let Record::Active {
                upgrade: Some(upgrade),
                ..
            } = &mut record
            else {
                panic!("expected active credentials with a pending scope upgrade");
            };
            upgrade.expires_at_ms = 0;
            authority.write(&record)
        })
        .await
        .unwrap();
    assert!(authority.pending().await.unwrap().is_none());
    assert!(expired.commit(credentials("expired")).await.is_err());
    assert_eq!(active.load().await.unwrap().unwrap().client_id, "rotated");

    let next = upgrade(&authority, &active).await;
    expired.abandon().await.unwrap();
    assert!(next.remaining().await.is_ok());
    next.commit(credentials("upgraded")).await.unwrap();
    assert!(authority.pending().await.unwrap().is_none());
    assert!(!active.valid().await.unwrap());
    assert_eq!(next.load().await.unwrap().unwrap().client_id, "upgraded");
}

#[tokio::test]
async fn legacy_cleanup_failure_does_not_fail_committed_reset() {
    let directory = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
    let authority = Authority::new(&storage, "current".into(), Some("legacy".into()));
    let active = owned(&authority, false).await;
    active.commit(credentials("original")).await.unwrap();
    let legacy = authority.legacy.as_ref().unwrap();
    let path = legacy.filesystem_path().unwrap();
    std::fs::create_dir(path).unwrap();

    let forced = owned(&authority, true).await;
    assert!(!active.valid().await.unwrap());
    assert!(forced.remaining().await.is_ok());
    forced.commit(credentials("replacement")).await.unwrap();
    authority.clear().await.unwrap();
    assert!(!forced.valid().await.unwrap());
    assert!(path.is_dir());

    std::fs::remove_dir(path).unwrap();
    legacy
        .save(&serde_json::to_vec(&credentials("legacy")).unwrap())
        .unwrap();
    assert!(authority.active().await.unwrap().is_none());
}

#[tokio::test]
async fn snapshots_and_lease_validation_ignore_store_wide_refresh_lock() {
    let directory = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
    let healthy = Authority::new(&storage, "healthy".into(), None);
    let active = owned(&healthy, false).await;
    active.commit(credentials("healthy")).await.unwrap();

    // Hold the raw lock without a task-local scope that could allow reentry.
    let _lock = storage.lock_refresh().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        assert_eq!(
            healthy.snapshot().await.unwrap().unwrap().generation(),
            active.generation()
        );
        assert!(active.valid().await.unwrap());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn refresh_scope_reuses_lock_for_adapter_load_save_and_clear() {
    let authority = memory();
    let active = owned(&authority, false).await;
    active.commit(credentials("original")).await.unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        refresh_scope(&authority.storage)
            .await
            .unwrap()
            .scope(async {
                assert_eq!(active.load().await?.unwrap().client_id, "original");
                active.save(credentials("updated")).await?;
                assert_eq!(active.load().await?.unwrap().client_id, "updated");
                active.clear().await?;
                Ok::<_, AuthError>(())
            }),
    )
    .await;
    result.unwrap().unwrap();
    assert!(authority.active().await.unwrap().is_none());
}

#[tokio::test]
async fn canceled_refresh_scope_retains_lock_until_blocking_mutation_finishes() {
    let authority = memory();
    let task_authority = authority.clone();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let writer = tokio::spawn(async move {
        refresh_scope(&task_authority.storage)
            .await
            .unwrap()
            .scope(async {
                task_authority
                    .run(move |authority| {
                        started_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                        authority.write(&Record::Active {
                            generation: new_generation()?,
                            credentials: Box::new(credentials("completed")),
                            upgrade: None,
                        })
                    })
                    .await
                    .map_err(AuthError::InternalError)
            })
            .await
    });
    started_rx.await.unwrap();
    writer.abort();
    assert!(writer.await.unwrap_err().is_cancelled());
    let pending = {
        let mut lock = std::pin::pin!(authority.storage.lock_refresh());
        std::future::poll_fn(|cx| std::task::Poll::Ready(lock.as_mut().poll(cx).is_pending())).await
    };
    release_tx.send(()).unwrap();
    assert!(pending);
    let active = authority.active().await.unwrap().unwrap();
    assert_eq!(active.load().await.unwrap().unwrap().client_id, "completed");
}

#[tokio::test]
async fn filesystem_claim_and_stale_writers_across_processes() {
    const DIRECTORY: &str = "KIT_TEST_MCP_AUTHORITY_CHILD_DIRECTORY";
    if let Some(directory) = std::env::var_os(DIRECTORY) {
        let authority = Authority::new(
            &CredentialStorage::Filesystem(directory.into()),
            "cross-process".into(),
            None,
        );
        let active = authority.snapshot().await.unwrap().unwrap();
        assert_eq!(active.load().await.unwrap().unwrap().client_id, "parent");
        assert!(matches!(
            authority
                .claim(Intent::Challenge(Some(&active)))
                .await
                .unwrap(),
            Claim::Pending(_)
        ));
        owned(&authority, true)
            .await
            .commit(credentials("child"))
            .await
            .unwrap();
        return;
    }

    let directory = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
    let authority = Authority::new(&storage, "cross-process".into(), None);
    let active = owned(&authority, false).await;
    active.commit(credentials("parent")).await.unwrap();
    let pending = upgrade(&authority, &active).await;
    let module = module_path!().split_once("::").unwrap().1;
    let name = format!("{module}::filesystem_claim_and_stale_writers_across_processes");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &name, "--nocapture"])
        .env(DIRECTORY, storage.directory().unwrap())
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(pending.commit(credentials("stale callback")).await.is_err());
    pending.abandon().await.unwrap();
    active.clear().await.unwrap();
    assert!(matches!(
        active.save(credentials("stale refresh")).await,
        Err(AuthError::AuthorizationRequired)
    ));
    let child = authority.active().await.unwrap().unwrap();
    assert_eq!(child.load().await.unwrap().unwrap().client_id, "child");
    authority.clear().await.unwrap();
    assert!(!child.valid().await.unwrap());
}

#[tokio::test]
async fn dropped_claim_releases_only_the_unfinished_flow() {
    let authority = memory();
    let first = owned(&authority, false).await;
    let second = owned(&authority, true).await;
    drop(first);
    assert!(second.remaining().await.is_ok());
    drop(second);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while authority.pending().await.unwrap().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
