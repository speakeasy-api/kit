//! Each checkpoint replaces the prior snapshot, including after replay.
use crate::compaction::truncate_head_tail_bytes;
use agentkit_core::Item;
use serde::Deserialize;
use std::sync::Arc;

const HISTORY: &str = "kit.persistent.history";
const LINE_BYTES: usize = 512;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::compaction) struct History {
    total: usize,
    lines: Vec<String>,
}

// Invert compaction's four-byte token estimate, including separators.
fn budget_bytes(context_window: usize) -> usize {
    (context_window / 20).min(16_000) * 4
}

pub(in crate::compaction) fn load(items: &[Arc<Item>], context_window: usize) -> History {
    // Discovery is append-only. Count every settled round since the last
    // compaction, but only normalize the suffix that could fit the brief.
    let budget = budget_bytes(context_window);
    let mut pending = Vec::new();
    let mut pending_bytes = 0;
    let mut total = 0usize;
    let mut history = History::default();
    for item in items.iter().rev() {
        if let Some(outcome) = crate::modes::pending_handoff(item) {
            total += 1;
            if pending_bytes < budget {
                let line = outcome.split_whitespace().collect::<Vec<_>>().join(" ");
                let line = if line.is_empty() {
                    "(no outcome reported)".into()
                } else {
                    truncate_head_tail_bytes(&line, LINE_BYTES, "…", 3, 4)
                };
                pending_bytes += line.len() + 1;
                pending.push(line);
            }
        }
        if let Some(snapshot) = item.metadata.get(HISTORY)
            && let Ok(saved) = History::deserialize(snapshot)
            && saved.total >= saved.lines.len()
            && saved.lines.iter().all(|line| {
                !line.is_empty() && line.len() <= LINE_BYTES && !line.contains(['\r', '\n'])
            })
        {
            history = saved;
            break;
        }
    }
    history.total = history.total.saturating_add(total);
    history.lines.extend(pending.into_iter().rev());
    let size = history.lines.iter().map(String::len).sum::<usize>()
        + history.lines.len().saturating_sub(1);
    if history.total == history.lines.len() && size <= budget {
        return history;
    }
    let remaining = if history.total > 1 {
        budget.saturating_sub(history.notice().len() + 1)
    } else {
        budget
    };
    if let Some(last) = history.lines.last_mut()
        && last.len() > remaining
    {
        *last = truncate_head_tail_bytes(last, remaining, "…", 3, 4);
    }
    let mut used = 0;
    let mut start = history.lines.len();
    for line in history.lines.iter().rev() {
        if line.is_empty() || used + line.len() > remaining {
            break;
        }
        used += line.len() + 1;
        start -= 1;
    }
    history.lines.drain(..start);
    history
}

impl History {
    fn notice(&self) -> String {
        format!("[{} rounds total; earlier outcomes omitted]", self.total)
    }

    pub(super) fn render(&self) -> String {
        let lines = self.lines.join("\n");
        if self.total > self.lines.len() {
            format!("{}\n{lines}", self.notice())
        } else {
            lines
        }
    }

    pub(in crate::compaction) fn save(self, target: &mut Item) {
        if self.total > 0 {
            target.metadata.insert(
                HISTORY.into(),
                serde_json::Value::Object(serde_json::Map::from_iter([
                    ("total".into(), self.total.into()),
                    ("lines".into(), self.lines.into()),
                ])),
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_macros, clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::compaction::tests::shared;
    use agentkit_core::ItemKind;

    fn outcome(text: &str) -> Item {
        let mut item = Item::notification(text);
        item.metadata.insert(
            "kit.persistent.reminder".into(),
            serde_json::json!({"review":true}),
        );
        item
    }

    #[test]
    fn resumes_latest_snapshot_and_recovers_unsaved_outcome_once() {
        let mut first = Item::text(ItemKind::Assistant, "decision");
        load(&shared([outcome("fixed\n  build")]), 4096).save(&mut first);
        let mut summary = Item::text(ItemKind::User, "summary");
        load(&shared([first]), 4096).save(&mut summary);
        let mut next = Item::text(ItemKind::Assistant, "decision");
        load(
            &shared([
                summary.clone(),
                outcome("Failed:\t tests"),
                Item::text(ItemKind::User, "continue"),
            ]),
            4096,
        )
        .save(&mut next);
        let replay: Item = serde_json::from_value(serde_json::to_value(next).unwrap()).unwrap();
        assert_eq!(
            load(&shared([summary, replay, outcome("")]), 4096).render(),
            "fixed build\nFailed: tests\n(no outcome reported)"
        );
    }

    #[test]
    fn ignores_missing_and_malformed_snapshots() {
        let mut legacy = Item::text(ItemKind::Assistant, "legacy");
        load(&[], 4096).save(&mut legacy);
        assert!(!legacy.metadata.contains_key(HISTORY));
        let mut first = legacy.clone();
        load(&shared([outcome("saved")]), 4096).save(&mut first);
        let mut broken = legacy.clone();
        broken.metadata.insert(
            HISTORY.into(),
            serde_json::json!({"total":0,"lines":["bad"]}),
        );
        assert_eq!(
            load(&shared([first, broken, legacy]), 4096).render(),
            "saved"
        );
    }

    #[test]
    fn counts_omitted_rounds_across_checkpoints() {
        let mut items = Vec::new();
        for n in 1..=20 {
            let mut decision = Item::text(ItemKind::Assistant, "decision");
            items.push(outcome(&format!("worker {n}")).into());
            load(&items, 400).save(&mut decision);
            items = vec![decision.into()];
        }
        let text = load(&items, 400).render();
        assert!(text.len() <= 80);
        assert!(text.starts_with("[20 rounds total; earlier outcomes omitted]"));
        assert!(text.ends_with("worker 19\nworker 20"));
    }

    #[test]
    fn append_only_run_counts_all_rounds_and_pins_only_the_suffix() {
        let items = (1..=10_000)
            .map(|i| outcome(&format!("completed {i}")))
            .collect::<Vec<_>>();
        let history = load(&shared(items), 4096);
        let text = history.render();
        assert!(text.starts_with("[10000 rounds total; earlier outcomes omitted]"));
        assert!(text.ends_with("completed 9999\ncompleted 10000"));
        assert!(text.len() <= budget_bytes(4096));
        let mut summary = Item::text(ItemKind::User, "checkpoint");
        history.save(&mut summary);
        assert_eq!(load(&shared([summary]), 4096).render(), text);
    }

    #[test]
    fn bounds_unicode_lines_and_large_windows() {
        let line = load(&shared([outcome(&"🚀".repeat(500))]), 4096).render();
        assert!(line.len() <= LINE_BYTES && line.contains('…'));
        let mut item = Item::text(ItemKind::Assistant, "decision");
        item.metadata.insert(
            HISTORY.into(),
            serde_json::json!({"total":10000,"lines":vec![line;200]}),
        );
        let text = load(&shared([item, outcome("latest")]), usize::MAX).render();
        assert!(text.len() <= 64_000);
        assert!(text.starts_with("[10001 rounds total") && text.ends_with("latest"));
    }
}
