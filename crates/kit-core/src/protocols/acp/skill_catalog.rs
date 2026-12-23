use std::collections::BTreeMap;

use agentkit_core::Item;
use agentkit_tool_skills::Skill;
use serde::Serialize;

// Local TUI commands and the built-in compactor always take precedence.
fn command_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_')
        && !matches!(
            name,
            "compact"
                | "new"
                | "clear"
                | "resume"
                | "sessions"
                | "close"
                | "model"
                | "effort"
                | "ultra"
                | "persistent"
                | "pursue"
                | "agents"
                | "login"
                | "usage"
        )
}

pub(super) fn commands(skills: &[Skill]) -> Vec<(String, String)> {
    let mut commands = skills
        .iter()
        .filter(|skill| command_name(&skill.name))
        .map(|skill| (skill.name.clone(), skill.description.clone()))
        .collect::<BTreeMap<_, _>>()
        .into_iter()
        .collect::<Vec<_>>();
    commands.insert(0, ("compact".into(), "Compact the session context".into()));
    commands
}

#[cfg(test)]
pub(super) async fn poll_commands(
    runtime: std::sync::Arc<crate::runtime::Runtime>,
    publish: impl FnMut(Vec<(String, String)>),
) {
    poll_commands_with_subscription(runtime, None, publish).await;
}

pub(super) async fn poll_commands_with_subscription(
    runtime: std::sync::Arc<crate::runtime::Runtime>,
    subscription: Option<tokio::sync::watch::Receiver<crate::runtime::catalog::Inventory>>,
    mut publish: impl FnMut(Vec<(String, String)>),
) {
    let mut catalog = match subscription {
        Some(receiver) => receiver,
        None => runtime.subscribe_catalog().await,
    };
    let mut previous: Option<std::sync::Arc<[(String, String)]>> = None;
    loop {
        // Release the watch read guard before calling into the session sink.
        let snapshot = catalog.borrow_and_update().clone();
        if let Some(snapshot) = snapshot {
            let current =
                std::sync::Arc::clone(snapshot.commands.get_or_init(|| commands(&snapshot).into()));
            let unchanged = previous
                .as_ref()
                .is_some_and(|prev| std::sync::Arc::ptr_eq(prev, &current) || prev == &current);
            if !unchanged {
                publish(current.to_vec());
                previous = Some(current);
            }
        }
        // Explicit refreshes can still publish when polling is disabled.
        if runtime.skill_poll_interval().is_zero() || catalog.changed().await.is_err() {
            break;
        }
    }
    // This future races the session actor. A stopped worker (including
    // one-shot initialization) must not terminate the session.
    std::future::pending::<()>().await;
}

pub(super) fn slash_command(text: &str) -> Option<(&str, &str)> {
    let command = text.trim_start().strip_prefix('/')?;
    let end = command.find(char::is_whitespace).unwrap_or(command.len());
    let name = &command[..end];
    command_name(name).then(|| (name, command[end..].trim()))
}

pub(super) async fn input_skills(
    runtime: &crate::runtime::Runtime,
    slash: bool,
) -> Result<crate::runtime::CurrentSkills, String> {
    if slash {
        runtime.current_skills().await
    } else {
        runtime.prompt_skills().await
    }
}

/// Resolve only the leading user text, never embedded or quoted slash commands.
fn leading_text(items: &mut [Item]) -> Option<&mut agentkit_core::TextPart> {
    let item = items
        .iter_mut()
        .find(|item| item.kind == agentkit_core::ItemKind::User)?;
    let agentkit_core::Part::Text(text) = item.parts.first_mut()? else {
        return None;
    };
    Some(text)
}

pub(super) async fn prepare_items(
    runtime: &crate::runtime::Runtime,
    items: &mut [Item],
) -> Result<crate::runtime::CurrentSkills, String> {
    let slash = leading_text(items).is_some_and(|text| slash_command(&text.text).is_some());
    let current = input_skills(runtime, slash).await?;
    expand_items(&current.skills, items);
    Ok(current)
}

/// Unknown/removed skills stay ordinary prompts, matching other unknown commands.
pub(super) fn expand_items(skills: &[Skill], items: &mut [Item]) {
    let Some(text) = leading_text(items) else {
        return;
    };
    let Some((name, args)) = slash_command(&text.text) else {
        return;
    };
    let Some(skill) = skills.iter().find(|skill| skill.name == name) else {
        return;
    };
    let mut expanded = format!(
        "skill: {}\ndir: {}\n\n{}",
        skill.name,
        skill.base_dir.display(),
        skill.body
    );
    if !skill.resources.is_empty() {
        expanded.push_str("\n\nresources:\n");
        for resource in &skill.resources {
            expanded.push_str(&format!("  - {}\n", resource.display()));
        }
    }
    if !args.is_empty() {
        expanded.push_str("\n\nUser arguments:\n");
        expanded.push_str(args);
    }
    // Keep the bounded command for auxiliary summaries without forwarding
    // the expanded skill body, local paths, or resource list.
    text.metadata.insert(
        super::ORIGINAL_COMMAND.into(),
        text.text.chars().take(1000).collect::<String>().into(),
    );
    text.text = expanded;
}

const MAX_NOTIFICATION_BYTES: usize = 2_048;
const MAX_REPORTED_CHANGES: usize = 64;

pub(crate) type LocalCatalog = BTreeMap<String, blake3::Hash>;
type Catalog = LocalCatalog;

#[derive(Debug)]
pub(super) enum SubmitError<E> {
    Catalog(String),
    Submit(E),
}

#[derive(Serialize)]
struct Fingerprint<'a> {
    description: &'a str,
    body: &'a str,
    frontmatter: FingerprintFrontmatter<'a>,
}

#[derive(Serialize)]
struct FingerprintFrontmatter<'a> {
    license: Option<&'a str>,
    compatibility: Option<&'a str>,
    metadata: &'a BTreeMap<String, String>,
    allowed_tools: Option<&'a str>,
}

pub(super) struct SkillCatalogMonitor {
    bootstrap: std::sync::Arc<Catalog>,
    baseline: std::sync::Arc<Catalog>,
    last_local_skills: Option<std::sync::Arc<[Skill]>>,
    last_remote_empty: bool,
    mcp: Option<crate::tools::mcp::McpRuntime>,
}

fn cached_local_catalog(
    skills: &[Skill],
    snapshot: Option<&crate::runtime::catalog::Snapshot>,
) -> Result<std::sync::Arc<Catalog>, String> {
    if let Some(snapshot) = snapshot {
        return snapshot
            .fingerprints
            .get_or_init(|| {
                catalog(skills)
                    .map(std::sync::Arc::new)
                    .map_err(|error| error.to_string())
            })
            .clone();
    }
    catalog(skills)
        .map(std::sync::Arc::new)
        .map_err(|error| error.to_string())
}

impl SkillCatalogMonitor {
    #[cfg(test)]
    pub(super) fn new(skills: &[Skill]) -> Result<Self, String> {
        let baseline = std::sync::Arc::new(catalog(skills).map_err(|error| error.to_string())?);
        Ok(Self {
            bootstrap: std::sync::Arc::clone(&baseline),
            baseline,
            last_local_skills: None,
            last_remote_empty: true,
            mcp: None,
        })
    }

    pub(super) fn new_from_snapshot(
        skills: &std::sync::Arc<[Skill]>,
        snapshot: Option<&crate::runtime::catalog::Snapshot>,
    ) -> Result<Self, String> {
        let baseline = cached_local_catalog(skills, snapshot)?;
        Ok(Self {
            bootstrap: std::sync::Arc::clone(&baseline),
            baseline,
            last_local_skills: Some(std::sync::Arc::clone(skills)),
            last_remote_empty: true,
            mcp: None,
        })
    }

    pub(super) fn with_mcp(mut self, mcp: crate::tools::mcp::McpRuntime) -> Self {
        if !mcp.skill_inventory_is_empty() {
            let inventory = mcp.skill_inventory();
            if !inventory.is_empty() {
                let mut merged = (*self.baseline).clone();
                merged.extend(
                    inventory
                        .into_iter()
                        .map(|remote| (remote.selector(), remote.skill.fingerprint)),
                );
                let merged = std::sync::Arc::new(merged);
                self.bootstrap = std::sync::Arc::clone(&merged);
                self.baseline = merged;
                self.last_remote_empty = false;
            }
        }
        self.mcp = Some(mcp);
        self
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn submit<E>(
        &mut self,
        skills: &[Skill],
        user_items: Vec<Item>,
        submit: impl FnOnce(Vec<Item>) -> Result<(), E>,
    ) -> Result<(), SubmitError<E>> {
        self.submit_impl(skills, None, None, user_items, submit)
    }

    pub(super) fn submit_current<E>(
        &mut self,
        current: &crate::runtime::CurrentSkills,
        user_items: Vec<Item>,
        submit: impl FnOnce(Vec<Item>) -> Result<(), E>,
    ) -> Result<(), SubmitError<E>> {
        if self
            .last_local_skills
            .as_ref()
            .is_some_and(|prev| std::sync::Arc::ptr_eq(prev, &current.skills))
            && self.last_remote_empty
            && self
                .mcp
                .as_ref()
                .is_none_or(crate::tools::mcp::McpRuntime::skill_inventory_is_empty)
        {
            return submit(user_items).map_err(SubmitError::Submit);
        }
        self.submit_impl(
            &current.skills,
            Some(&current.skills),
            current.snapshot.as_deref(),
            user_items,
            submit,
        )
    }

    fn submit_impl<E>(
        &mut self,
        skills: &[Skill],
        skills_arc: Option<&std::sync::Arc<[Skill]>>,
        snapshot: Option<&crate::runtime::catalog::Snapshot>,
        mut user_items: Vec<Item>,
        submit: impl FnOnce(Vec<Item>) -> Result<(), E>,
    ) -> Result<(), SubmitError<E>> {
        let local = cached_local_catalog(skills, snapshot).map_err(SubmitError::Catalog)?;
        let remote_inventory = self
            .mcp
            .as_ref()
            .filter(|mcp| !mcp.skill_inventory_is_empty())
            .map(crate::tools::mcp::McpRuntime::skill_inventory)
            .filter(|inventory| !inventory.is_empty());
        let remote_empty = remote_inventory.is_none();
        let current = match &remote_inventory {
            Some(inventory) => {
                let mut merged = (*local).clone();
                for remote in inventory {
                    merged.insert(remote.selector(), remote.skill.fingerprint);
                }
                std::sync::Arc::new(merged)
            }
            None => local,
        };
        let changed = self.baseline != current;
        if changed {
            let mut descriptions = skills
                .iter()
                .map(|skill| (skill.name.clone(), skill.description.clone()))
                .collect::<BTreeMap<_, _>>();
            if let Some(inventory) = remote_inventory {
                for remote in inventory {
                    descriptions.insert(remote.selector(), mcp_description(&remote));
                }
            }
            if let Some(delta) = notification(&self.baseline, &current, &descriptions) {
                // A fresh worker sees the bootstrap catalog, not the sequence
                // of prior deltas. Store one bounded update relative to it.
                let snapshot =
                    notification(&self.bootstrap, &current, &descriptions).unwrap_or_default();
                let mut item = Item::notification(delta);
                item.metadata.insert(
                    crate::compaction::pursuit::SKILL_SNAPSHOT.into(),
                    snapshot.into(),
                );
                user_items.insert(0, item);
            }
        }
        submit(user_items).map_err(SubmitError::Submit)?;
        if changed {
            self.baseline = current;
        }
        self.last_local_skills = skills_arc.cloned();
        self.last_remote_empty = remote_empty;
        Ok(())
    }
}

fn catalog(skills: &[Skill]) -> serde_json::Result<Catalog> {
    let mut scratch = Vec::new();
    let mut resources = Vec::new();
    skills
        .iter()
        .map(|skill| {
            Ok((
                skill.name.clone(),
                fingerprint_with(skill, &mut scratch, &mut resources)?,
            ))
        })
        .collect()
}

#[cfg(test)]
fn fingerprint(skill: &Skill) -> serde_json::Result<blake3::Hash> {
    fingerprint_with(skill, &mut Vec::new(), &mut Vec::new())
}

fn fingerprint_with<'a>(
    skill: &'a Skill,
    scratch: &mut Vec<u8>,
    resources: &mut Vec<&'a std::path::Path>,
) -> serde_json::Result<blake3::Hash> {
    resources.clear();
    resources.extend(
        skill
            .resources
            .iter()
            .map(|path| path.strip_prefix(&skill.base_dir).unwrap_or(path)),
    );
    resources.sort();
    let semantic = Fingerprint {
        description: &skill.description,
        body: &skill.body,
        frontmatter: FingerprintFrontmatter {
            license: skill.frontmatter.license.as_deref(),
            compatibility: skill.frontmatter.compatibility.as_deref(),
            metadata: &skill.frontmatter.metadata,
            allowed_tools: skill.frontmatter.allowed_tools.as_deref(),
        },
    };
    scratch.clear();
    serde_json::to_writer(&mut *scratch, &semantic)?;
    let mut fingerprint = blake3::Hasher::new();
    fingerprint.update(scratch);
    for resource in resources.iter() {
        let path = resource.as_os_str().as_encoded_bytes();
        fingerprint.update(&(path.len() as u64).to_le_bytes());
        fingerprint.update(path);
    }
    Ok(fingerprint.finalize())
}

fn mcp_description(remote: &crate::tools::mcp::RemoteSkill) -> String {
    format!(
        "MCP skill from {} (untrusted metadata only): {} — {}",
        remote.server, remote.skill.name, remote.skill.description
    )
}

#[cfg(test)]
fn merge_mcp_inventory(
    catalog: &mut Catalog,
    descriptions: &mut BTreeMap<String, String>,
    inventory: impl IntoIterator<Item = crate::tools::mcp::RemoteSkill>,
) {
    for remote in inventory {
        let selector = remote.selector();
        catalog.insert(selector.clone(), remote.skill.fingerprint);
        descriptions.insert(selector, mcp_description(&remote));
    }
}

fn notification(
    previous: &Catalog,
    current: &Catalog,
    descriptions: &BTreeMap<String, String>,
) -> Option<String> {
    if previous == current {
        return None;
    }

    let added = current
        .keys()
        .filter(|name| !previous.contains_key(*name))
        .filter_map(|name| {
            descriptions
                .get(name.as_str())
                .map(|description| (name.as_str(), description.as_str()))
        })
        .collect::<Vec<_>>();
    let changed = current
        .iter()
        .filter(|(name, fingerprint)| previous.get(*name).is_some_and(|old| old != *fingerprint))
        .filter_map(|(name, _)| {
            descriptions
                .get(name.as_str())
                .map(|description| (name.as_str(), description.as_str()))
        })
        .collect::<Vec<_>>();
    let removed = previous
        .keys()
        .filter(|name| !current.contains_key(*name))
        .map(String::as_str)
        .collect::<Vec<_>>();
    let total = added.len() + changed.len() + removed.len();
    let omission_reserve = format!("\n{total} more change(s) omitted").len();
    let content_limit = MAX_NOTIFICATION_BYTES.saturating_sub(omission_reserve);
    let mut message = String::from("Skill catalog update (informational).");
    let mut reported = 0;
    // Render filesystem skill changes before MCP changes across all groups,
    // so untrusted metadata cannot take their notification budget.
    for remote in [false, true] {
        let filter = |name: &str| name.starts_with("mcp:") == remote;
        let added = added
            .iter()
            .copied()
            .filter(|(name, _)| filter(name))
            .collect::<Vec<_>>();
        let changed = changed
            .iter()
            .copied()
            .filter(|(name, _)| filter(name))
            .collect::<Vec<_>>();
        let removed = removed
            .iter()
            .copied()
            .filter(|name| filter(name))
            .collect::<Vec<_>>();
        let (added_label, changed_label) = if remote {
            ("Added MCP skills", "Changed MCP skills")
        } else {
            ("Added skills", "Changed skills")
        };
        append_skill_group(
            &mut message,
            added_label,
            &added,
            &mut reported,
            content_limit,
        );
        append_skill_group(
            &mut message,
            changed_label,
            &changed,
            &mut reported,
            content_limit,
        );
        append_removed_group(
            &mut message,
            if remote {
                "\nRemoved MCP skills:"
            } else {
                "\nRemoved skills:"
            },
            &removed,
            &mut reported,
            content_limit,
        );
    }
    if reported < total {
        message.push_str(&format!("\n{} more change(s) omitted", total - reported));
    }
    Some(message)
}

fn append_skill_group(
    message: &mut String,
    label: &str,
    skills: &[(&str, &str)],
    reported: &mut usize,
    content_limit: usize,
) {
    if skills.is_empty() || *reported >= MAX_REPORTED_CHANGES {
        return;
    }
    let heading = format!("\n{label}:");
    if message.len() + heading.len() > content_limit {
        return;
    }
    let heading_start = message.len();
    message.push_str(&heading);
    let mut group_count = 0;
    for (name, description) in skills {
        if *reported >= MAX_REPORTED_CHANGES {
            break;
        }
        const ROW_OVERHEAD: usize = "\n- name: \"\"\n  description: \"\"".len();
        if message.len() + ROW_OVERHEAD + name.len() + description.len() > content_limit {
            continue;
        }
        let row = format!(
            "\n- name: {}\n  description: {}",
            serde_json::Value::String((*name).to_owned()),
            serde_json::Value::String((*description).to_owned())
        );
        if message.len() + row.len() > content_limit {
            continue;
        }
        message.push_str(&row);
        group_count += 1;
        *reported += 1;
    }
    if group_count == 0 {
        message.truncate(heading_start);
    }
}

fn append_removed_group(
    message: &mut String,
    heading: &str,
    names: &[&str],
    reported: &mut usize,
    content_limit: usize,
) {
    if names.is_empty() || *reported >= MAX_REPORTED_CHANGES {
        return;
    }
    if message.len() + heading.len() > content_limit {
        return;
    }
    let heading_start = message.len();
    message.push_str(heading);
    let mut group_count = 0;
    for name in names {
        if *reported >= MAX_REPORTED_CHANGES {
            break;
        }
        if message.len() + "\n- name: \"\"".len() + name.len() > content_limit {
            continue;
        }
        let row = format!(
            "\n- name: {}",
            serde_json::Value::String((*name).to_owned())
        );
        if message.len() + row.len() > content_limit {
            continue;
        }
        message.push_str(&row);
        group_count += 1;
        *reported += 1;
    }
    if group_count == 0 {
        message.truncate(heading_start);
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
    use std::path::PathBuf;

    use agentkit_core::{ItemKind, Part, TextPart};
    use agentkit_tool_skills::SkillFrontmatter;

    use super::*;

    fn skill(name: &str, body: &str) -> Skill {
        let base_dir = PathBuf::from("/skills").join(name);
        Skill {
            name: name.into(),
            description: format!("Description for {name}"),
            location: base_dir.join("SKILL.md"),
            base_dir,
            body: body.into(),
            resources: Vec::new(),
            frontmatter: SkillFrontmatter::default(),
        }
    }

    fn notification_text(items: &[impl std::borrow::Borrow<Item>]) -> Option<&str> {
        let item = items
            .first()
            .map(std::borrow::Borrow::borrow)
            .filter(|item| item.kind == ItemKind::Notification)?;
        match item.parts.first() {
            Some(Part::Text(TextPart { text, .. })) => Some(text),
            _ => None,
        }
    }

    #[test]
    fn command_lists_ignore_body_edits_but_include_description_edits() {
        let original = skill("review", "old body");
        let mut edited = original.clone();
        edited.body = "new instructions".into();
        assert_eq!(
            commands(std::slice::from_ref(&original)),
            commands(std::slice::from_ref(&edited))
        );
        edited.description = "Updated description".into();
        assert_ne!(commands(&[original]), commands(&[edited]));
    }

    #[tokio::test]
    async fn empty_settled_mcp_skill_server_keeps_empty_inventory_fast_path() {
        use crate::tools::mcp::refresh_tests::{Peer, runtime};

        let peer = Peer::with_protocol(Vec::new(), true).await;
        let directory = tempfile::tempdir().unwrap();
        let mcp = runtime(&directory.path().join("mcp.json"), &[("server", &peer)]).await;
        let _ = mcp.discover_skills(None).await.unwrap();
        assert!(mcp.skill_inventory().is_empty());
        assert!(mcp.skill_inventory_is_empty());
    }

    #[tokio::test]
    async fn attaching_with_existing_remote_skills_does_not_reannounce_them() {
        use crate::tools::mcp::refresh_tests::{Peer, runtime};

        let peer = Peer::with_protocol(Vec::new(), true).await;
        peer.advertise_skills("existing").await;
        let directory = tempfile::tempdir().unwrap();
        let runtime = runtime(&directory.path().join("mcp.json"), &[("server", &peer)]).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while runtime.skill_inventory().is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let mut monitor = SkillCatalogMonitor::new(&[]).unwrap().with_mcp(runtime);
        monitor
            .submit(&[], vec![Item::text(ItemKind::User, "hello")], |items| {
                assert_eq!(items.len(), 1);
                assert_eq!(items[0].kind, ItemKind::User);
                Ok::<_, ()>(())
            })
            .unwrap();
    }

    #[test]
    fn remote_skill_changes_are_origin_scoped_and_informational() {
        use crate::tools::mcp::{RemoteSkill, SkillMetadata};

        let inventory = |description: &str| {
            ["left", "right"].map(|server| RemoteSkill {
                server: server.to_owned(),
                skill: std::sync::Arc::new(SkillMetadata {
                    uri: "skill://review/SKILL.md".into(),
                    name: "review".into(),
                    description: description.into(),
                    fingerprint: blake3::hash(description.as_bytes()),
                }),
            })
        };
        let locals = [skill("review", "local instructions")];
        let baseline = catalog(&locals).unwrap();
        let mut first = baseline.clone();
        let mut descriptions = BTreeMap::new();
        merge_mcp_inventory(&mut first, &mut descriptions, inventory("review work"));
        assert_eq!(first.len(), 3);
        assert_eq!(baseline["review"], first["review"]);
        let added = notification(&baseline, &first, &descriptions).unwrap();
        assert!(added.contains("Added MCP skills"));
        assert!(added.contains("MCP skill from left (untrusted metadata only)"));
        assert!(added.contains("MCP skill from right (untrusted metadata only)"));
        let mut next = baseline.clone();
        let mut descriptions = BTreeMap::new();
        merge_mcp_inventory(
            &mut next,
            &mut descriptions,
            inventory("updated").into_iter().take(1),
        );
        let changes = notification(&first, &next, &descriptions).unwrap();
        assert!(changes.contains("Changed MCP skills"));
        assert!(changes.contains("Removed MCP skills"));
        assert!(notification(&next, &next, &descriptions).is_none());
    }

    #[test]
    fn oversized_mcp_rows_do_not_hide_short_additions_or_changes() {
        let mut current = Catalog::new();
        let mut descriptions = BTreeMap::new();
        for i in 0..MAX_REPORTED_CHANGES {
            let key = format!("mcp:a{i:02}:{}", "x".repeat(MAX_NOTIFICATION_BYTES));
            current.insert(key.clone(), blake3::hash(b"new"));
            descriptions.insert(key, "remote".into());
        }
        let short = "mcp:z";
        current.insert(short.into(), blake3::hash(b"new"));
        descriptions.insert(short.into(), "visible".into());
        let old = current
            .keys()
            .map(|key| (key.clone(), blake3::hash(b"old")))
            .collect();
        for (before, heading) in [
            (Catalog::new(), "Added MCP skills"),
            (old, "Changed MCP skills"),
        ] {
            let message = notification(&before, &current, &descriptions).unwrap();
            assert!(message.contains(heading));
            assert!(message.contains(short));
            assert!(message.len() <= MAX_NOTIFICATION_BYTES);
        }
    }

    #[test]
    fn oversized_mcp_removals_do_not_hide_short_removals() {
        let mut before = Catalog::new();
        for i in 0..MAX_REPORTED_CHANGES {
            let selector = format!("mcp:a{i:02}:{}", "x".repeat(MAX_NOTIFICATION_BYTES));
            before.insert(selector.clone(), blake3::hash(selector.as_bytes()));
        }
        let short = "mcp:z";
        before.insert(short.into(), blake3::hash(short.as_bytes()));
        let message = notification(&before, &Catalog::new(), &BTreeMap::new()).unwrap();
        assert!(message.contains(short));
        assert!(message.len() <= MAX_NOTIFICATION_BYTES);
    }

    #[test]
    fn mixed_removals_have_origin_specific_headings() {
        let before = BTreeMap::from([
            ("local".into(), blake3::hash(b"local")),
            ("mcp:remote".into(), blake3::hash(b"remote")),
        ]);
        let message = notification(&before, &Catalog::new(), &BTreeMap::new()).unwrap();
        assert_eq!(message.matches("\nRemoved skills:").count(), 1);
        assert_eq!(message.matches("\nRemoved MCP skills:").count(), 1);
    }

    #[test]
    fn oversized_mcp_rows_do_not_hide_local_skill_changes() {
        let local = skill("review", "Review changes");
        let mut current = catalog(std::slice::from_ref(&local)).unwrap();
        let mut descriptions = BTreeMap::from([(local.name, local.description)]);
        for i in 0..MAX_REPORTED_CHANGES {
            let key = format!("mcp:{i}:{}", "x".repeat(MAX_NOTIFICATION_BYTES));
            current.insert(key.clone(), blake3::hash(key.as_bytes()));
            descriptions.insert(key, "remote".into());
        }
        let message = notification(&Catalog::new(), &current, &descriptions).unwrap();
        assert!(message.contains("name: \"review\""));
        assert!(message.len() <= MAX_NOTIFICATION_BYTES);
    }

    #[test]
    fn slash_commands_filter_collisions_and_expand_current_instructions() {
        let mut current = skill("review", "Current instructions");
        current.resources.push(current.base_dir.join("guide.md"));
        let skills = vec![
            skill("compact", "wrong"),
            skill("new", "wrong"),
            skill("clear", "wrong"),
            current,
        ];
        assert_eq!(
            commands(&skills)
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            ["compact", "review"]
        );
        let mut items = vec![Item::text(ItemKind::User, "/review focus on tests")];
        expand_items(&skills, &mut items);
        assert_eq!(
            crate::runtime::titles::prompt_text(&items[0]).as_deref(),
            Some("/review focus on tests")
        );
        let Part::Text(text) = &items[0].parts[0] else {
            panic!("text")
        };
        assert_eq!(
            text.text,
            "skill: review\ndir: /skills/review\n\nCurrent instructions\n\nresources:\n  - /skills/review/guide.md\n\n\nUser arguments:\nfocus on tests"
        );
        for input in [
            "/removed args",
            "/compact",
            "/new",
            "/clear",
            "Explain /review",
            "/review-other",
        ] {
            let mut items = vec![Item::text(ItemKind::User, input)];
            expand_items(&skills, &mut items);
            let Part::Text(text) = &items[0].parts[0] else {
                panic!("text")
            };
            assert_eq!(text.text, input);
        }
        let mut items = vec![Item::text(ItemKind::User, "/review")];
        expand_items(&skills, &mut items);
        let Part::Text(text) = &items[0].parts[0] else {
            panic!("text")
        };
        assert!(!text.text.contains("User arguments:"));
    }

    fn write_skill(root: &std::path::Path, description: &str, body: &str) {
        let directory = root.join(".agents/skills/live");
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("SKILL.md"),
            format!("---\nname: live\ndescription: {description}\n---\n{body}\n"),
        )
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn slash_activation_rechecks_the_matched_skill_between_publications() {
        let root = tempfile::tempdir().unwrap();
        write_skill(root.path(), "Original", "old body");
        let runtime = crate::runtime::Runtime::new(root.path(), "gpt-5.4").unwrap();
        let mut catalog = runtime.subscribe_catalog().await;
        drop(catalog.wait_for(Option::is_some).await.unwrap());
        assert!(activate(&runtime, "/live args").await.contains("old body"));
        write_skill(root.path(), "Original", "new body");
        assert!(activate(&runtime, "/live args").await.contains("new body"));
        std::fs::remove_dir_all(root.path().join(".agents/skills/live")).unwrap();
        assert_eq!(activate(&runtime, "/live args").await, "/live args");
    }

    async fn activate(runtime: &crate::runtime::Runtime, input: &str) -> String {
        let mut items = [Item::text(ItemKind::User, input)];
        prepare_items(runtime, &mut items).await.unwrap();
        leading_text(&mut items).unwrap().text.clone()
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn slash_activation_rejects_replaced_skill_directory() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        write_skill(root.path(), "Original", "old body");
        write_skill(outside.path(), "Replacement", "outside body");
        let runtime = crate::runtime::Runtime::new(root.path(), "gpt-5.4").unwrap();
        let mut catalog = runtime.subscribe_catalog().await;
        drop(catalog.wait_for(Option::is_some).await.unwrap());
        let path = root.path().join(".agents/skills/live");
        std::fs::remove_dir_all(&path).unwrap();
        std::os::unix::fs::symlink(outside.path().join(".agents/skills/live"), path).unwrap();
        assert_eq!(activate(&runtime, "/live").await, "/live");
    }

    #[tokio::test(start_paused = true)]
    async fn polling_replaces_catalog_after_add_edit_remove_and_stops_on_drop() {
        let root = tempfile::tempdir().unwrap();
        let runtime = crate::runtime::Runtime::new(root.path(), "gpt-5.4").unwrap();
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(poll_commands(runtime.clone(), move |commands| {
            send.send(commands).unwrap();
        }));
        assert_eq!(receive.recv().await.unwrap(), commands(&[]));
        write_skill(root.path(), "First description", "first body");
        let before_tick = runtime.prompt_skills().await.unwrap();
        assert_eq!(commands(&before_tick.skills), commands(&[]));
        drop(before_tick);
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
        let added = receive.recv().await.unwrap();
        assert!(added.contains(&("live".into(), "First description".into())));
        write_skill(root.path(), "Second description", "new body");
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
        let edited = receive.recv().await.unwrap();
        assert!(edited.contains(&("live".into(), "Second description".into())));
        let current = runtime.prompt_skills().await.unwrap();
        let mut items = vec![Item::text(ItemKind::User, "/live")];
        expand_items(&current.skills, &mut items);
        let Part::Text(text) = &items[0].parts[0] else {
            panic!("text")
        };
        assert!(text.text.contains("new body"));
        drop(current);
        std::fs::remove_dir_all(root.path().join(".agents/skills/live")).unwrap();
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
        assert_eq!(receive.recv().await.unwrap(), commands(&[]));
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(receive.recv().await.is_none());
        assert!(runtime.current_skills().await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn disabled_polling_still_advertises_initial_catalog() {
        let root = tempfile::tempdir().unwrap();
        write_skill(root.path(), "Initial description", "body");
        let runtime = crate::runtime::Runtime::with_skill_poll_interval(
            crate::runtime::Runtime::new(root.path(), "gpt-5.4").unwrap(),
            std::time::Duration::ZERO,
        )
        .unwrap();
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(poll_commands(runtime.clone(), move |commands| {
            send.send(commands).unwrap();
        }));
        assert!(
            receive
                .recv()
                .await
                .unwrap()
                .iter()
                .any(|(name, _)| name == "live")
        );
        write_skill(root.path(), "Changed description", "body");
        tokio::time::advance(std::time::Duration::from_secs(60)).await;
        assert!(matches!(
            receive.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        let forced = runtime.current_skills().await.unwrap();
        assert!(commands(&forced.skills).contains(&("live".into(), "Changed description".into())));
        tokio::task::yield_now().await;
        assert!(matches!(
            receive.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn disabled_polling_advertises_compact_when_initial_refresh_fails() {
        let root = tempfile::tempdir().unwrap();
        let plugin_config = root.path().join("config.toml");
        std::fs::write(&plugin_config, "").unwrap();
        let plugins = crate::plugins::PluginRuntime::load(
            plugin_config,
            root.path().to_path_buf(),
            root.path().join("cache"),
            root.path().join("data"),
        )
        .await
        .unwrap();
        let runtime = crate::runtime::Runtime::with_plugin_runtime(
            crate::runtime::Runtime::with_skill_poll_interval(
                crate::runtime::Runtime::new(root.path(), "gpt-5.4").unwrap(),
                std::time::Duration::ZERO,
            )
            .unwrap(),
            Some(plugins),
        )
        .unwrap();
        let mcp_config = root.path().join("mcp.json");
        std::fs::write(&mcp_config, "{\"mcpServers\":{}}").unwrap();
        let runtime = crate::runtime::Runtime::with_mcp_config(
            runtime,
            Some(&mcp_config),
            Vec::new(),
            false,
            crate::tools::mcp::CredentialStorage::Memory,
        )
        .await
        .unwrap();
        std::fs::write(&mcp_config, "invalid JSON").unwrap();
        assert!(matches!(
            runtime.prompt_skills().await,
            Err(error) if error.contains("invalid MCP config")
        ));
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(poll_commands(runtime, move |commands| {
            send.send(commands).unwrap();
        }));
        let advertised = tokio::time::timeout(std::time::Duration::from_secs(10), receive.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(advertised, commands(&[]));
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[test]
    fn fingerprint_covers_semantic_fields_and_sorted_resource_paths() {
        let mut original = skill("semantic", "body");
        original.resources = vec![
            original.base_dir.join("z.txt"),
            original.base_dir.join("a.txt"),
        ];

        let mut reordered = original.clone();
        reordered.resources.reverse();
        assert_eq!(
            fingerprint(&original).unwrap(),
            fingerprint(&reordered).unwrap()
        );

        let mut changed = original.clone();
        changed.description.push_str(" changed");
        assert_ne!(
            fingerprint(&original).unwrap(),
            fingerprint(&changed).unwrap()
        );
        changed = original.clone();
        changed.body.push_str(" changed");
        assert_ne!(
            fingerprint(&original).unwrap(),
            fingerprint(&changed).unwrap()
        );
        changed = original.clone();
        changed
            .frontmatter
            .metadata
            .insert("key".into(), "value".into());
        assert_ne!(
            fingerprint(&original).unwrap(),
            fingerprint(&changed).unwrap()
        );
        changed = original.clone();
        changed.resources.push(changed.base_dir.join("new.txt"));
        assert_ne!(
            fingerprint(&original).unwrap(),
            fingerprint(&changed).unwrap()
        );
    }

    #[test]
    fn baseline_and_unchanged_catalog_do_not_notify() {
        let skills = vec![skill("existing", "body")];
        let mut monitor = SkillCatalogMonitor::new(&skills).unwrap();
        monitor
            .submit(
                &skills,
                vec![Item::text(ItemKind::User, "hello")],
                |items| {
                    assert_eq!(items.len(), 1);
                    assert_eq!(items[0].kind, ItemKind::User);
                    Ok::<_, ()>(())
                },
            )
            .unwrap();
    }

    #[test]
    fn monitor_reuses_snapshot_fingerprints_and_preserves_baseline_on_failed_submit() {
        let unchanged =
            crate::runtime::test_support::current_skills_from_skills(std::sync::Arc::from(vec![
                skill("existing", "body"),
            ]));
        let first = SkillCatalogMonitor::new_from_snapshot(
            &unchanged.skills,
            unchanged.snapshot.as_deref(),
        )
        .unwrap();
        let mut second = SkillCatalogMonitor::new_from_snapshot(
            &unchanged.skills,
            unchanged.snapshot.as_deref(),
        )
        .unwrap();
        assert!(
            unchanged
                .snapshot
                .as_ref()
                .unwrap()
                .fingerprints
                .get()
                .is_some()
        );
        assert!(std::sync::Arc::ptr_eq(&first.baseline, &second.baseline));

        // Fast path with pointer-identical Arc<[Skill]> emits no notification.
        second
            .submit_current(
                &unchanged,
                vec![Item::text(ItemKind::User, "hello")],
                |items| {
                    assert_eq!(items.len(), 1);
                    assert_eq!(items[0].kind, ItemKind::User);
                    Ok::<_, ()>(())
                },
            )
            .unwrap();

        // Failed submission after a catalog change must not advance baseline or fast-path pointer.
        let updated =
            crate::runtime::test_support::current_skills_from_skills(std::sync::Arc::from(vec![
                skill("existing", "body"),
                skill("added", "new"),
            ]));
        let err =
            second.submit_current(&updated, vec![Item::text(ItemKind::User, "try")], |items| {
                assert_eq!(items.len(), 2);
                Err::<(), _>("submit failed")
            });
        assert!(matches!(err, Err(SubmitError::Submit("submit failed"))));
        // Retry with the same updated Arc must still emit the catalog update notification.
        second
            .submit_current(
                &updated,
                vec![Item::text(ItemKind::User, "retry")],
                |items| {
                    assert_eq!(items.len(), 2);
                    assert_eq!(items[0].kind, agentkit_core::ItemKind::Notification);
                    Ok::<_, ()>(())
                },
            )
            .unwrap();
        // Subsequent prompt with the same Arc now hits the fast path (no duplicate notification).
        second
            .submit_current(
                &updated,
                vec![Item::text(ItemKind::User, "steady")],
                |items| {
                    assert_eq!(items.len(), 1);
                    assert_eq!(items[0].kind, ItemKind::User);
                    Ok::<_, ()>(())
                },
            )
            .unwrap();
    }

    #[test]
    fn fresh_worker_sees_one_cumulative_catalog_update_until_bootstrap_is_restored() {
        let mut monitor = SkillCatalogMonitor::new(&[]).unwrap();
        let mut items = Vec::new();
        let skills = [skill("first", "a"), skill("second", "b")];
        for current in [&skills[..1], &skills[..]] {
            monitor
                .submit(current, vec![], |batch| {
                    items.extend(batch.into_iter().map(std::sync::Arc::new));
                    Ok::<_, ()>(())
                })
                .unwrap();
        }
        let state = crate::compaction::pursuit::runtime_state(&items);
        assert_eq!(state.len(), 1);
        let message = notification_text(&state).unwrap();
        assert!(message.contains("first") && message.contains("second"));
        monitor
            .submit(&[], vec![], |batch| {
                items.extend(batch.into_iter().map(std::sync::Arc::new));
                Ok::<_, ()>(())
            })
            .unwrap();
        assert!(crate::compaction::pursuit::runtime_state(&items).is_empty());
    }

    #[test]
    fn reports_added_changed_and_removed_names_in_the_user_batch() {
        let before = vec![skill("removed", "old"), skill("changed", "old")];
        let after = vec![skill("added", "new"), skill("changed", "new")];
        let mut monitor = SkillCatalogMonitor::new(&before).unwrap();
        monitor
            .submit(&after, vec![Item::text(ItemKind::User, "hello")], |items| {
                assert_eq!(items.len(), 2);
                assert_eq!(items[0].kind, ItemKind::Notification);
                assert_eq!(items[1].kind, ItemKind::User);
                let text = notification_text(&items).unwrap();
                assert!(text.starts_with("Skill catalog update (informational)."));
                assert!(text.contains(
                    "Added skills:\n- name: \"added\"\n  description: \"Description for added\""
                ));
                assert!(text.contains(
                    "Changed skills:\n- name: \"changed\"\n  description: \"Description for changed\""
                ));
                assert!(text.contains("Removed skills:\n- name: \"removed\""));
                Ok::<_, ()>(())
            })
            .unwrap();
    }

    #[test]
    fn notification_is_sorted_and_bounded() {
        let after = (0..100)
            .rev()
            .map(|index| skill(&format!("skill-{index:03}"), "body"))
            .collect::<Vec<_>>();
        let mut monitor = SkillCatalogMonitor::new(&[]).unwrap();
        monitor
            .submit(&after, vec![Item::text(ItemKind::User, "hello")], |items| {
                let text = notification_text(&items).unwrap();
                assert!(text.len() <= MAX_NOTIFICATION_BYTES);
                assert!(text.find("skill-000").unwrap() < text.find("skill-001").unwrap());
                assert!(text.contains("more change(s) omitted"));
                Ok::<_, ()>(())
            })
            .unwrap();
    }

    #[test]
    fn failed_submission_does_not_advance_baseline() {
        let after = vec![skill("added", "body")];
        let mut monitor = SkillCatalogMonitor::new(&[]).unwrap();
        assert!(
            monitor
                .submit(&after, vec![Item::text(ItemKind::User, "first")], |_| Err(
                    ()
                ))
                .is_err()
        );
        monitor
            .submit(&after, vec![Item::text(ItemKind::User, "retry")], |items| {
                assert!(
                    notification_text(&items)
                        .unwrap()
                        .contains("Added skills:\n- name: \"added\"")
                );
                Ok::<_, ()>(())
            })
            .unwrap();
    }
}
