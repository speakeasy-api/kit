//! One title request per new, durable top-level session.
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use agentkit_core::{Item, ItemKind, Part};
use agentkit_loop::{TranscriptEvent, TranscriptObserver};
use tokio::task::JoinHandle;

use crate::provider::SelectableAdapter;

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
    cross_provider_fallback: bool,
    task: OnceLock<Option<JoinHandle<()>>>,
}

impl Generator {
    pub(super) fn new(adapter: &SelectableAdapter, config: TitleConfig) -> Self {
        Self {
            adapter: Arc::new(adapter.clone()),
            cross_provider_fallback: config.cross_provider_fallback,
            task: OnceLock::new(),
        }
    }

    fn start(&self, item: &Item) -> Option<JoinHandle<()>> {
        let prompt = prompt_text(item)?;
        // Freeze the provider now. Do not keep the writer lease alive during inference.
        let (adapter, _) = self.adapter.compaction_snapshot().ok()?;
        let owner = Arc::downgrade(&self.adapter);
        let cross_provider = self.cross_provider_fallback;
        Some(tokio::spawn(async move {
            let request = adapter.generate_title(&prompt, cross_provider);
            let Ok(Some(title)) = tokio::time::timeout(Duration::from_secs(10), request).await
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
            self.task.get_or_init(|| self.start(event.item));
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

fn prompt_text(item: &Item) -> Option<String> {
    item.parts.iter().find_map(|part| {
        let Part::Text(text) = part else {
            return None;
        };
        // Slash commands are expanded before transcript commit. Keep the skill
        // name, never its local path, resources or instruction body.
        let text = if text.text.starts_with("skill: ") && text.text.contains("\ndir: ") {
            text.text.lines().next()?
        } else {
            &text.text
        };
        let prompt: String = text.chars().take(1000).collect();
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

    #[test]
    fn titles_bound_unicode_input_and_exclude_skill_contents() {
        let item = Item::text(ItemKind::User, "文".repeat(2000));
        assert_eq!(prompt_text(&item), Some("文".repeat(1000)));
        let skill = Item::text(
            ItemKind::User,
            "skill: review\ndir: /local\n\nprivate instructions",
        );
        assert_eq!(prompt_text(&skill).as_deref(), Some("skill: review"));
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
