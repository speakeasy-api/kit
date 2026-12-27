use std::{collections::BTreeSet, fmt::Write as _, sync::Arc};

use agentkit_tool_skills::Skill;
use agentkit_tools_core::{
    PermissionRequest, Tool, ToolContext, ToolError, ToolRequest, ToolResult, ToolSpec,
};
use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::watch;

use super::catalog::Snapshot;

/// Only discovery is served from the background snapshot. Activation still
/// validates the requested skill against the live registry.
pub(super) struct PublishedSkillTool {
    inner: Arc<dyn Tool>,
    plugins: Option<crate::plugins::PluginRuntime>,
    published: watch::Receiver<Option<Arc<Snapshot>>>,
}

impl PublishedSkillTool {
    pub(super) fn new(
        inner: Arc<dyn Tool>,
        published: watch::Receiver<Option<Arc<Snapshot>>>,
        plugins: Option<crate::plugins::PluginRuntime>,
    ) -> Self {
        Self {
            inner,
            published,
            plugins,
        }
    }
    fn build_spec(&self, published: &Snapshot) -> Option<ToolSpec> {
        let skills = &published.skills;
        if skills.is_empty() {
            // DynamicSkillTool stays visible even before the first plugin appears.
            return published.resolved.as_ref().map(|_| self.spec().clone());
        }

        // Only use the in-memory plugin index for attribution. Never advertise
        // entries from a newer plugin generation ahead of the published list.
        let snapshot = &published.resolved;
        let plugin_paths: BTreeSet<_> = snapshot
            .iter()
            .flat_map(|s| &s.skills)
            .map(|skill| &skill.location)
            .collect();
        let (plugins, local): (Vec<&Skill>, Vec<&Skill>) = skills
            .iter()
            .partition(|skill| plugin_paths.contains(&skill.location));
        let mut spec = self.spec().clone();
        let names: BTreeSet<_> = skills.iter().map(|skill| skill.name.as_str()).collect();
        spec.input_schema["properties"]["name"]["enum"] =
            Value::Array(names.into_iter().map(Value::from).collect());

        // Match AgentKit's private build_skill_spec without rediscovering roots.
        if !local.is_empty() {
            spec.description.push_str(
                " Call this when a task matches a skill's description.\n\nAvailable skills:",
            );
            for skill in local {
                let desc = skill.description.replace('"', "\\\"");
                let _ = write!(
                    spec.description,
                    "\n- name: {}\n  description: \"{desc}\"",
                    skill.name
                );
            }
        }
        if !plugins.is_empty() {
            spec.description.push_str("\n\nAgent Plugin skills:\n");
            for skill in plugins {
                let _ = writeln!(spec.description, "- {}: {}", skill.name, skill.description);
            }
        }
        Some(spec)
    }
}

#[async_trait]
impl Tool for PublishedSkillTool {
    fn spec(&self) -> &ToolSpec {
        self.inner.spec()
    }

    fn dynamic_spec(&self) -> Option<Option<Arc<ToolSpec>>> {
        let Some(published) = self.published.borrow().clone() else {
            return Some(None);
        };
        let published = published.reconcile(self.plugins.as_ref());
        Some(
            published
                .spec
                .get_or_init(|| self.build_spec(&published).map(Arc::new))
                .clone(),
        )
    }

    fn proposed_requests(
        &self,
        request: &ToolRequest,
    ) -> Result<Vec<Box<dyn PermissionRequest>>, ToolError> {
        self.inner.proposed_requests(request)
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        self.inner.invoke(request, context).await
    }
}

#[cfg(test)]
#[allow(
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::unwrap_used,
    clippy::expect_used
)]
mod tests {
    use agentkit_tool_skills::SkillRegistry;
    use agentkit_tools_core::{ToolName, resolve_tool_spec};

    use super::*;
    use crate::plugins::ResolvedPlugins;

    #[tokio::test]
    async fn local_catalog_matches_agentkit_and_changes_only_on_publication() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("example");
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(
            dir.join("SKILL.md"),
            "---\nname: example\ndescription: 'A \"quoted\" skill.'\n---\nBody\n",
        )
        .unwrap();
        let registry = SkillRegistry::from_paths(vec![root.path().to_owned()]);
        let inner = registry
            .tool_registry()
            .get(&ToolName::new("skill"))
            .unwrap();
        let expected = inner.current_spec().unwrap();
        let (tx, rx) = watch::channel(None);
        let tool = PublishedSkillTool::new(inner.clone(), rx, None);
        assert!(resolve_tool_spec(&tool).is_none());
        let registry = registry.discover_skills().await;
        tx.send_replace(Some(Arc::new(Snapshot {
            local_len: 0,
            spec: Default::default(),
            skills: registry.skills().into_iter().cloned().collect(),
            resolved: None,
            ..Default::default()
        })));
        root.close().unwrap();
        assert!(inner.current_spec().is_none());
        assert_eq!(resolve_tool_spec(&tool), Some(expected));
        tx.send_replace(Some(Arc::default()));
        assert!(resolve_tool_spec(&tool).is_none());
    }

    #[test]
    fn dynamic_catalog_stays_visible_without_disclosing_unpublished_plugins() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let inner = SkillRegistry::from_paths(vec![path.to_owned()])
            .tool_registry()
            .get(&ToolName::new("skill"))
            .unwrap();
        let skill = Skill {
            name: "plugin".into(),
            description: "From plugin.".into(),
            location: path.join("plugin/SKILL.md"),
            base_dir: path.join("plugin"),
            body: String::new(),
            resources: vec![],
            frontmatter: Default::default(),
        };
        let (tx, rx) = watch::channel(Some(Arc::new(Snapshot {
            local_len: 0,
            spec: Default::default(),
            skills: Arc::from([]),
            resolved: Some(Arc::new(ResolvedPlugins::default())),
            ..Default::default()
        })));
        let tool = PublishedSkillTool::new(inner.clone(), rx, None);
        assert_eq!(resolve_tool_spec(&tool).as_deref(), Some(inner.spec()));
        let mut resolved = ResolvedPlugins::default();
        resolved.skills = vec![skill.clone()];
        tx.send_replace(Some(Arc::new(Snapshot {
            local_len: 0,
            spec: Default::default(),
            skills: Arc::from([skill]),
            resolved: Some(Arc::new(resolved)),
            ..Default::default()
        })));
        // A tool-driven reload retires this generation before the next poll.
        let accepted = crate::plugins::PluginRuntime::new(
            path.join("config"),
            path.to_path_buf(),
            path.join("cache"),
            path.join("data"),
            ResolvedPlugins::default(),
        );
        let retired = PublishedSkillTool::new(inner.clone(), tx.subscribe(), Some(accepted));
        assert_eq!(resolve_tool_spec(&retired).as_deref(), Some(inner.spec()));
        drop(tx);
        let spec = resolve_tool_spec(&tool).unwrap();
        assert_eq!(
            spec.input_schema["properties"]["name"]["enum"],
            serde_json::json!(["plugin"])
        );
        assert_eq!(
            spec.description,
            format!(
                "{}\n\nAgent Plugin skills:\n- plugin: From plugin.\n",
                inner.spec().description
            )
        );
    }
}
