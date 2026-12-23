//! One title request per new, durable top-level session.
use std::sync::{Arc, OnceLock};

use agentkit_core::{Item, ItemKind, Part};
use tokio::task::JoinHandle;

use crate::{protocols::acp::usage::Accounting, session::SessionObserver};

#[derive(Debug, Clone, Copy, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TitleConfig {
    pub enabled: bool,
    /// Accepted for config compatibility. Titles stay on the foreground route.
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

pub(crate) struct Generator {
    observer: SessionObserver,
    pub(crate) accounting: Accounting,
    task: OnceLock<JoinHandle<()>>,
}

fn eligible(runtime: &super::Runtime, transcript: &[Item], forked: bool) -> bool {
    runtime.titles.enabled
        && runtime.base_depth == 0
        && !forked
        && !transcript.iter().any(|item| item.kind == ItemKind::User)
}

impl Generator {
    pub(super) fn for_session(
        runtime: &super::Runtime,
        opened: &crate::session::OpenSession,
        accounting: Accounting,
    ) -> Option<Arc<Self>> {
        eligible(runtime, &opened.transcript, opened.forked_from.is_some()).then(|| {
            Arc::new(Self {
                observer: opened.observer.clone(),
                accounting,
                task: OnceLock::new(),
            })
        })
    }

    pub(crate) fn started(&self) -> bool {
        self.task.get().is_some()
    }

    // A slow provider must not keep the transcript writer alive after close.
    pub(crate) fn start(
        self: &Arc<Self>,
        request: impl Future<Output = Option<String>> + Send + 'static,
    ) {
        self.task.get_or_init(|| {
            let owner = Arc::downgrade(self);
            tokio::spawn(async move {
                let title =
                    match tokio::time::timeout(std::time::Duration::from_secs(10), request).await {
                        Ok(Some(text)) => clean_title(&text),
                        Ok(None) => None,
                        Err(_) => {
                            tracing::debug!("session title request timed out");
                            return;
                        }
                    };
                let Some(title) = title else {
                    tracing::debug!("session title request produced no usable title");
                    return;
                };
                tokio::task::spawn_blocking(move || {
                    if let Some(generator) = owner.upgrade()
                        && let Err(error) = generator.observer.save_generated_title(&title)
                    {
                        tracing::debug!(%error, "could not save generated session title");
                    }
                })
                .await
                .ok();
            })
        });
    }
}

impl Drop for Generator {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

fn is_title_input(item: &Item) -> bool {
    item.kind == ItemKind::User
        && !crate::protocols::acp::model_switch::is_compact_marker(item)
        && !crate::compaction::is_compaction_summary(item)
}

pub(crate) fn prompt_text(item: &Item) -> Option<String> {
    if !is_title_input(item) {
        return None;
    }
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

fn clean_title(text: &str) -> Option<String> {
    let text = text.trim().trim_matches('"');
    let normalized = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let title: String = normalized.chars().take(60).collect();
    (!title.is_empty()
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
        assert!(eligible(&runtime, &transcript, false));
        assert!(!eligible(&runtime, &transcript, true));
        transcript.push(Item::text(ItemKind::User, "already submitted"));
        assert!(!eligible(&runtime, &transcript, false));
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
                assert_eq!(eligible(runtime, &[], false), enabled);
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
            Some("Fix Unicode search".into())
        );
        assert_eq!(clean_title("abc\ndef"), Some("abc def".into()));
        assert_eq!(clean_title(&"文".repeat(61)), Some("文".repeat(60)));
        for invalid in ["", "   ", "\x1b[32m", "abc\u{202e}"] {
            assert_eq!(clean_title(invalid), None);
        }
    }
}
