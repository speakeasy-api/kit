//! One title request per new, durable top-level session.
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use agentkit_core::{Item, ItemKind, Part};
use agentkit_loop::{TranscriptEvent, TranscriptObserver};
use tokio::task::JoinHandle;

use crate::{protocols::acp::usage::Accounting, provider::SelectableAdapter};

#[derive(Debug, Clone, Copy, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TitleConfig {
    pub enabled: bool,
    pub cross_provider_fallback: bool,
}

impl Default for TitleConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            cross_provider_fallback: false,
        }
    }
}

pub(super) struct Generator {
    adapter: Arc<SelectableAdapter>,
    accounting: Accounting,
    cross_provider_fallback: bool,
    task: OnceLock<Option<JoinHandle<()>>>,
}

impl Generator {
    pub(super) fn for_session(
        runtime: &super::Runtime,
        adapter: &SelectableAdapter,
        transcript: &[Item],
        forked: bool,
        accounting: Accounting,
    ) -> Option<Self> {
        if !runtime.titles.enabled
            || runtime.base_depth != 0
            || forked
            || transcript.iter().any(|item| item.kind == ItemKind::User)
        {
            return None;
        }
        Some(Self {
            adapter: Arc::new(adapter.clone()),
            accounting,
            cross_provider_fallback: runtime.titles.cross_provider_fallback,
            task: OnceLock::new(),
        })
    }

    pub(super) fn submit(&self, prompt: Option<String>) {
        self.task.get_or_init(|| self.start(prompt?));
    }

    pub(super) async fn settle(&mut self) {
        if self.adapter.has_title_route()
            && let Some(Some(task)) = self.task.get_mut()
        {
            let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
        }
    }

    fn start(&self, prompt: String) -> Option<JoinHandle<()>> {
        // Freeze the provider now. Do not keep the writer lease alive during inference.
        let adapter = self.adapter.title_snapshot()?;
        let owner = Arc::downgrade(&self.adapter);
        let cross_provider = self.cross_provider_fallback;
        let accounting = self.accounting.clone();
        Some(tokio::spawn(async move {
            let check = owner.clone();
            let eligible = tokio::task::spawn_blocking(move || {
                check
                    .upgrade()
                    .and_then(|adapter| adapter.session_observer())
                    .is_some_and(|observer| observer.can_save_generated_title())
            })
            .await;
            if !matches!(eligible, Ok(true)) {
                return;
            }
            let Some(title) = adapter
                .generate_title(&prompt, cross_provider, accounting)
                .await
            else {
                return;
            };
            let Some(title) = clean_title(&title).map(str::to_owned) else {
                return;
            };
            tokio::task::spawn_blocking(move || {
                if let Some(observer) = owner.upgrade().and_then(|a| a.session_observer())
                    && let Err(error) = observer.save_generated_title(&title)
                {
                    tracing::debug!(%error, "could not save generated session title");
                }
            })
            .await
            .ok();
        }))
    }
}

impl TranscriptObserver for Generator {
    fn on_transcript_event(&self, event: TranscriptEvent<'_>) {
        if event.item.kind == ItemKind::User
            && !crate::protocols::acp::model_switch::is_compact_marker(event.item)
            && !crate::compaction::is_compaction_summary(event.item)
        {
            self.task
                .get_or_init(|| self.start(prompt_text(event.item)?));
        }
    }
}

impl Drop for Generator {
    fn drop(&mut self) {
        if let Some(Some(task)) = self.task.take() {
            task.abort();
        }
    }
}

pub(crate) fn prompt_text(item: &Item) -> Option<String> {
    item.parts.iter().find_map(|part| {
        let Part::Text(text) = part else {
            return None;
        };
        let original = text
            .metadata
            .get(crate::protocols::acp::ORIGINAL_COMMAND)
            .and_then(serde_json::Value::as_str)
            .unwrap_or(&text.text);
        let prompt: String = original.chars().take(1000).collect();
        (!prompt.trim().is_empty()).then_some(prompt)
    })
}

fn clean_title(text: &str) -> Option<&str> {
    let title = text.trim().trim_matches('"').trim();
    (!title.is_empty()
        && title.chars().count() <= 60
        && title
            .chars()
            .all(crate::session::is_safe_display_name_character))
    .then_some(title)
}

#[cfg(test)]
#[allow(clippy::disallowed_macros)]
mod tests {
    use super::*;

    #[tokio::test]
    #[allow(clippy::unwrap_used, clippy::disallowed_methods)]
    async fn titles_accept_only_unprompted_top_level_sessions() {
        let root = tempfile::tempdir().unwrap();
        let runtime = crate::Runtime::new(root.path(), "gpt-5.4").unwrap();
        let mut transcript = vec![Item::text(ItemKind::System, "setup")];
        let generator = |items: &[Item], fork| {
            Generator::for_session(
                &runtime,
                &runtime.adapter,
                items,
                fork,
                Accounting::Disabled,
            )
        };
        assert!(generator(&transcript, false).is_some());
        assert!(generator(&transcript, true).is_none());
        transcript.push(Item::text(ItemKind::User, "already submitted"));
        assert!(generator(&transcript, false).is_none());
    }

    #[tokio::test]
    #[allow(clippy::unwrap_used, clippy::disallowed_methods)]
    async fn title_setting_is_independent_of_hook_subscriptions() {
        use crate::ahp::test_support::{hooks, intercept, observe};
        use std::sync::Arc;

        let root = tempfile::tempdir().unwrap();
        let agents = root.path().join(".agents");
        std::fs::create_dir(&agents).unwrap();
        std::fs::write(agents.join("hooks.json"), r#"{"protocolVersion":"draft","hooks":[{"id":"dev.kit.discovery","transport":{"type":"stdio","command":"unused","lifecycle":"persistent"}}]}"#).unwrap();
        let runtime = crate::Runtime::new(root.path(), "gpt-5.4").unwrap();
        let mut runtime = crate::Runtime::with_hooks(runtime).unwrap();
        let runtime = Arc::get_mut(&mut runtime).unwrap();
        let discovery = runtime.hooks.take().unwrap();
        let (explicit, _backend) = hooks(vec![
            observe(&["session.start"]),
            intercept(&["user.message.inbound", "turn.start", "model.request.before"]),
        ]);
        for hooks in [discovery, explicit] {
            runtime.hooks = Some(hooks);
            for enabled in [true, false] {
                runtime.titles.enabled = enabled;
                let generator = Generator::for_session(
                    runtime,
                    &runtime.adapter,
                    &[],
                    false,
                    Accounting::Disabled,
                );
                assert_eq!(generator.is_some(), enabled);
            }
        }
    }

    #[test]
    fn titles_bound_unicode_input_and_preserve_pasted_text() {
        let item = Item::text(ItemKind::User, "文".repeat(2000));
        assert_eq!(prompt_text(&item), Some("文".repeat(1000)));
        let skill = Item::text(
            ItemKind::User,
            "skill: review\ndir: /local\n\nprivate instructions",
        );
        assert_eq!(
            prompt_text(&skill).as_deref(),
            Some("skill: review\ndir: /local\n\nprivate instructions")
        );
        assert!(prompt_text(&Item::text(ItemKind::User, "  ")).is_none());
    }

    #[test]
    fn titles_reject_invalid_responses() {
        assert_eq!(
            clean_title(" \"Fix Unicode search\"\n"),
            Some("Fix Unicode search")
        );
        for invalid in [
            "",
            "   ",
            "abc\ndef",
            "\x1b[32m",
            "abc\u{202e}",
            &"文".repeat(61),
        ] {
            assert_eq!(clean_title(invalid), None);
        }
    }
}
