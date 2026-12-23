use std::time::Duration;

use agentkit_acp::{self as v1, v2::wire as v2};
use futures_util::future::{Either, select};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Metadata {
    title: Option<String>,
    updated_at: String,
}

impl From<crate::session::LiveSessionInfo> for Metadata {
    fn from(info: crate::session::LiveSessionInfo) -> Self {
        let updated_at = info.updated_at_rfc3339();
        Self {
            title: info.title,
            updated_at,
        }
    }
}

impl Metadata {
    pub(super) fn v1(&self) -> v1::SessionUpdate {
        v1::SessionUpdate::SessionInfoUpdate(
            v1::SessionInfoUpdate::new()
                .title(self.title.clone())
                .updated_at(self.updated_at.clone()),
        )
    }

    pub(super) fn v2(&self) -> v2::SessionUpdate {
        v2::SessionUpdate::SessionInfoUpdate(
            v2::SessionInfoUpdate::new()
                .title(self.title.clone())
                .updated_at(self.updated_at.clone()),
        )
    }
}

/// The writer maintains the transcript summary incrementally. In-process
/// mutations wake this loop immediately via a watch channel, while external
/// display-name sidecar edits wake via the native filesystem watcher (falling
/// back to 1-second checks only when the watcher is degraded).
/// The actor owns this future: activation starts it, and close/abort drops it.
pub(super) async fn poll<E>(
    observer: Option<crate::session::SessionObserver>,
    mut publish: impl FnMut(&Metadata) -> Result<(), E>,
) {
    let Some(observer) = observer else {
        std::future::pending::<()>().await;
        return;
    };
    let mut in_process = observer.subscribe_metadata_changes();
    let watch_files: Vec<_> = observer.metadata_watch_path().into_iter().collect();
    let mut external = crate::runtime::catalog::events::Changes::default();
    if !watch_files.is_empty() {
        external
            .arm(crate::runtime::catalog::events::Sources {
                trees: Vec::new(),
                files: watch_files.clone(),
            })
            .await;
    }
    let mut previous = None;
    loop {
        if !watch_files.is_empty() && external.needs_rearm() {
            external
                .arm(crate::runtime::catalog::events::Sources {
                    trees: Vec::new(),
                    files: watch_files.clone(),
                })
                .await;
        }
        let observer_clone = observer.clone();
        let result = tokio::task::spawn_blocking(move || observer_clone.metadata()).await;
        if let Ok(Ok(info)) = result {
            let current = Metadata::from(info);
            if previous.as_ref() != Some(&current) {
                if publish(&current).is_err() {
                    return;
                }
                previous = Some(current);
            }
        }
        // A transient incomplete append/read must not clear known metadata.
        if watch_files.is_empty() {
            if in_process.changed().await.is_err() {
                return;
            }
        } else {
            let in_proc = std::pin::pin!(in_process.changed());
            let ext = std::pin::pin!(
                external.wait_bounded(Duration::from_secs(60), Duration::from_secs(1))
            );
            if let Either::Left((Err(_), _)) = select(in_proc, ext).await {
                return;
            }
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::*;
    use agentkit_core::{Item, ItemKind, Timestamp};
    use agentkit_loop::TranscriptObserver;

    /// Manual scaling benchmark: no timing assertions or production instrumentation.
    #[test]
    #[ignore = "manual metadata refresh scaling benchmark; run with --ignored --nocapture"]
    fn metadata_refresh_after_append_benchmark() {
        for count in [1_000, 10_000] {
            let root = tempfile::tempdir().unwrap();
            let mut items = vec![Item::text(ItemKind::User, "Benchmark title")];
            items.extend((0..count).map(|_| Item::text(ItemKind::Assistant, "x".repeat(1024))));
            let opened =
                crate::session::open(root.path(), "metadata-benchmark", false, false, items)
                    .unwrap();
            let id = agentkit_core::SessionId::new("metadata-benchmark");
            let mut elapsed = Duration::ZERO;
            for _ in 0..100 {
                let item = Item::text(ItemKind::Assistant, "next activity")
                    .with_created_at(Timestamp::now());
                opened
                    .observer
                    .on_transcript_event(agentkit_loop::TranscriptEvent {
                        session_id: &id,
                        item: &item.into(),
                    });
                let started = std::time::Instant::now();
                let metadata = opened.observer.metadata().unwrap();
                elapsed += started.elapsed();
                assert_eq!(metadata.title.as_deref(), Some("Benchmark title"));
            }
            eprintln!(
                "metadata refresh after append: initial_items={count}, samples=100, total={elapsed:?}"
            );
        }
    }

    #[test]
    fn both_protocols_send_explicit_title_clears_and_catalog_timestamps() {
        let metadata = Metadata {
            title: None,
            updated_at: "2026-07-12T09:30:00Z".into(),
        };
        for value in [
            serde_json::to_value(metadata.v1()).unwrap(),
            serde_json::to_value(metadata.v2()).unwrap(),
        ] {
            assert_eq!(value["sessionUpdate"], "session_info_update");
            assert!(value.get("title").unwrap().is_null());
            assert_eq!(value["updatedAt"], metadata.updated_at);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn session_info_tracks_activity_external_rename_and_stops_with_owner() {
        let root = tempfile::tempdir().unwrap();
        let opened = crate::session::open(
            root.path(),
            "metadata-live",
            false,
            false,
            vec![Item::text(ItemKind::System, "System")],
        )
        .unwrap();
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(poll(Some(opened.observer.clone()), move |info| {
            send.send(info.clone())
        }));
        let initial = receive.recv().await.unwrap();
        let catalog = crate::session::catalog(root.path()).unwrap().pop().unwrap();
        assert_eq!(
            initial,
            Metadata {
                title: catalog.title.clone(),
                updated_at: catalog.updated_at_rfc3339()
            }
        );
        assert_eq!(initial.title, None);

        let item = Item::text(ItemKind::User, "First user prompt")
            .with_created_at(Timestamp(catalog.updated_at + 10_000));
        opened
            .observer
            .on_transcript_replaced(&"metadata-live".into(), &[item.into()]);
        let changed = receive.recv().await.unwrap();
        assert_eq!(changed.title.as_deref(), Some("First user prompt"));
        assert_ne!(changed.updated_at, initial.updated_at);
        assert_eq!(changed, Metadata::from(opened.observer.metadata().unwrap()));

        opened.observer.save_generated_title("Generated").unwrap();
        let generated = receive.recv().await.unwrap();
        assert_eq!(generated.updated_at, changed.updated_at);
        for update in [
            serde_json::to_value(generated.v1()).unwrap(),
            serde_json::to_value(generated.v2()).unwrap(),
        ] {
            assert_eq!(update["sessionUpdate"], "session_info_update");
            assert_eq!(update["title"], "Generated");
        }

        crate::session::set_display_name(root.path(), "metadata-live", Some("Renamed")).unwrap();
        let renamed = receive.recv().await.unwrap();
        assert_eq!(renamed.title.as_deref(), Some("Renamed"));
        assert_eq!(renamed.updated_at, changed.updated_at);
        crate::session::set_display_name(root.path(), "metadata-live", None).unwrap();
        assert_eq!(receive.recv().await.unwrap(), generated);

        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(receive.recv().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn session_info_stops_after_failed_delivery() {
        let root = tempfile::tempdir().unwrap();
        let opened = crate::session::open(
            root.path(),
            "metadata-closed",
            false,
            false,
            vec![Item::text(ItemKind::User, "Title")],
        )
        .unwrap();
        poll(Some(opened.observer), |_| Err(())).await;
    }

    #[tokio::test(start_paused = true)]
    async fn session_info_wakes_immediately_on_in_process_updates_without_waiting_one_second() {
        let root = tempfile::tempdir().unwrap();
        let opened = crate::session::open(
            root.path(),
            "metadata-push",
            false,
            false,
            vec![Item::text(ItemKind::System, "System")],
        )
        .unwrap();
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(poll(Some(opened.observer.clone()), move |info| {
            send.send(info.clone())
        }));
        let initial = receive.recv().await.unwrap();
        assert_eq!(initial.title, None);

        let started = tokio::time::Instant::now();
        opened
            .observer
            .save_generated_title("Instant title")
            .unwrap();
        let updated = tokio::time::timeout(Duration::from_millis(50), receive.recv())
            .await
            .expect("in-process title change should wake immediately without 1s polling")
            .unwrap();
        assert_eq!(updated.title.as_deref(), Some("Instant title"));
        assert!(started.elapsed() < Duration::from_millis(50));

        task.abort();
        let _ = task.await;
    }
}
