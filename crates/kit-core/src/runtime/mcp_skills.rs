//! Bundled and local skills, plus read-only presentation of remote MCP metadata.
//! Remote activation requires content verification and a per-skill execution gate.
use std::{
    fmt::Write as _,
    sync::{Arc, Mutex},
};

use agentkit_core::{MetadataMap, ToolOutput, ToolResultPart};
use agentkit_tools_core::{
    PermissionRequest, Tool, ToolAnnotations, ToolContext, ToolError, ToolName, ToolRequest,
    ToolResult, ToolSpec,
};
use async_trait::async_trait;
use serde_json::Value;

use crate::{
    compose_output::{MAX_MODEL_OUTPUT_BYTES, model_json_string_bytes},
    tools::mcp::{McpRuntime, RemoteSkill},
};

const SOUND: &str = "audiogen:generate-audio";
const SOUND_GUIDE: &str = include_str!("generate-audio.md");

struct CachedInventorySkillSpec {
    local: Option<Arc<ToolSpec>>,
    remote_enabled: bool,
    sound_enabled: bool,
    truncated: bool,
    skills: Vec<RemoteSkill>,
    spec: Arc<ToolSpec>,
}

fn option_arc_ptr_eq(left: &Option<Arc<ToolSpec>>, right: &Option<Arc<ToolSpec>>) -> bool {
    match (left, right) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}

pub(super) struct InventorySkillTool {
    local: Option<Arc<dyn Tool>>,
    mcp: McpRuntime,
    sound_enabled: bool,
    spec: ToolSpec,
    // Leaf lock. dynamic_spec is the sole writer and swaps only complete
    // snapshots. No external state depends on this cache. After a panic the
    // prior or next snapshot is valid and readers still check the full key.
    cached_spec: Mutex<Option<CachedInventorySkillSpec>>,
}

impl InventorySkillTool {
    pub(super) fn new(local: Option<Arc<dyn Tool>>, mcp: McpRuntime) -> Self {
        let spec = local.as_ref().map_or_else(
            || ToolSpec {
                name: ToolName::new("skill"),
                description: "Inspect skill inventory metadata.".into(),
                input_schema: Value::Object(
                    [
                        ("type".into(), Value::from("object")),
                        (
                            "properties".into(),
                            Value::Object([("name".into(), string_schema())].into_iter().collect()),
                        ),
                        ("required".into(), Value::Array(vec![Value::from("name")])),
                        ("additionalProperties".into(), Value::Bool(false)),
                    ]
                    .into_iter()
                    .collect(),
                ),
                output_schema: Some(string_schema()),
                annotations: ToolAnnotations {
                    read_only_hint: true,
                    ..Default::default()
                },
                metadata: MetadataMap::new(),
            },
            |tool| tool.spec().clone(),
        );
        Self {
            local,
            mcp,
            sound_enabled: false,
            spec,
            cached_spec: Mutex::new(None),
        }
    }

    pub(super) fn with_sound(mut self, enabled: bool) -> Self {
        self.sound_enabled = enabled;
        self
    }

    fn requests_sound(&self, request: &ToolRequest) -> bool {
        self.sound_enabled && request.input.get("name").and_then(Value::as_str) == Some(SOUND)
    }
}

fn string_schema() -> Value {
    Value::Object(
        [("type".into(), Value::from("string"))]
            .into_iter()
            .collect(),
    )
}

const PAGE_ENTRIES: usize = 16;

fn inventory_page(
    mut inventory: Vec<RemoteSkill>,
    truncated: bool,
    cursor: Option<&str>,
) -> Result<Value, ToolError> {
    inventory.sort_unstable_by(|a, b| (&a.server, &a.skill.uri).cmp(&(&b.server, &b.skill.uri)));
    let mut hash = blake3::Hasher::new();
    hash.update(&[u8::from(truncated)]);
    for remote in &inventory {
        for component in [&remote.server, &remote.skill.uri, &remote.skill.name] {
            hash.update(&component.len().to_le_bytes());
            hash.update(component.as_bytes());
        }
    }
    let fingerprint = hash.finalize().to_hex();
    let offset = if let Some(cursor) = cursor {
        let (offset, expected) = cursor
            .split_once(':')
            .ok_or_else(|| ToolError::InvalidInput("invalid MCP skill inventory cursor".into()))?;
        if expected != fingerprint.as_str() {
            return Err(ToolError::InvalidInput(
                "MCP skill inventory changed; restart with mcp:list".into(),
            ));
        }
        offset
            .parse::<usize>()
            .map_err(|_| ToolError::InvalidInput("invalid MCP skill inventory cursor".into()))?
    } else {
        0
    };
    let total = inventory.len();
    let mut entries = Vec::new();
    let mut row_bytes = 0;
    for remote in inventory.iter().skip(offset).take(PAGE_ENTRIES) {
        let entry = Value::Object(
            [
                ("selector".into(), Value::from(remote.selector())),
                ("name".into(), Value::from(remote.skill.name.as_str())),
            ]
            .into_iter()
            .collect(),
        );
        let next = offset.saturating_add(entries.len() + 1);
        let cursor = page_cursor(next, total, fingerprint.as_str());
        let candidate_bytes =
            row_bytes + model_json_string_bytes(&entry) - 2 + usize::from(!entries.is_empty());
        let envelope_bytes = model_json_string_bytes(&page_result(Vec::new(), truncated, cursor));
        if candidate_bytes + envelope_bytes > MAX_MODEL_OUTPUT_BYTES {
            if entries.is_empty() {
                return Err(ToolError::Unavailable(
                    "MCP skill selector exceeds the page budget".into(),
                ));
            }
            break;
        }
        row_bytes = candidate_bytes;
        entries.push(entry);
    }
    let next = offset.saturating_add(entries.len());
    Ok(page_result(
        entries,
        truncated,
        page_cursor(next, total, fingerprint.as_str()),
    ))
}

fn page_cursor(next: usize, total: usize, fingerprint: &str) -> Value {
    if next < total {
        Value::from(format!("mcp:list:{next}:{fingerprint}"))
    } else {
        Value::Null
    }
}

pub(crate) fn max_selector_row_bytes() -> usize {
    // `usize::MAX - 1` and `usize::MAX` have the same decimal width.
    let cursor = page_cursor(usize::MAX - 1, usize::MAX, &"0".repeat(64));
    let envelope = model_json_string_bytes(&page_result(Vec::new(), false, cursor));
    MAX_MODEL_OUTPUT_BYTES - envelope + 2
}

fn page_result(entries: Vec<Value>, truncated: bool, cursor: Value) -> Value {
    Value::Object(
        [
            ("skills".into(), Value::Array(entries)),
            ("truncated".into(), Value::Bool(truncated)),
            ("next".into(), cursor),
        ]
        .into_iter()
        .collect(),
    )
}

fn requested_remote(request: &ToolRequest) -> Option<&str> {
    request.input.get("name")?.as_str()?.strip_prefix("mcp:")
}

#[async_trait]
impl Tool for InventorySkillTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    fn dynamic_spec(&self) -> Option<Option<Arc<ToolSpec>>> {
        let local = self.local.as_ref().and_then(|tool| tool.current_spec());
        let snapshot = self.mcp.skill_inventory_snapshot();
        let inventory = snapshot.skills;
        let remote_enabled =
            !inventory.is_empty() || snapshot.truncated || self.mcp.has_skill_sources();
        if !remote_enabled && !self.sound_enabled {
            return Some(local);
        }
        {
            let guard = match self.cached_spec.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            if let Some(cached) = guard.as_ref()
                && cached.remote_enabled == remote_enabled
                && cached.sound_enabled == self.sound_enabled
                && cached.truncated == snapshot.truncated
                && option_arc_ptr_eq(&cached.local, &local)
                && cached.skills.len() == inventory.len()
                && cached
                    .skills
                    .iter()
                    .zip(inventory.iter())
                    .all(|(a, b)| a.server == b.server && Arc::ptr_eq(&a.skill, &b.skill))
            {
                return Some(Some(Arc::clone(&cached.spec)));
            }
        }
        let mut spec = local
            .as_deref()
            .cloned()
            .unwrap_or_else(|| self.spec.clone());
        if let Some(name) = spec.input_schema["properties"]["name"].as_object_mut() {
            name.remove("enum");
        }
        if let Some(output) = &mut spec.output_schema {
            output["description"] = Value::from(
                "Local skill instructions, or JSON-encoded MCP skill inventory or entry metadata.",
            );
        }
        if self.sound_enabled {
            let _ = write!(
                spec.description,
                "\n\n- {SOUND}: Load before you generate or retrieve speech, dialogue, music, ambience or sound effects with ChatGPT Sound."
            );
        }
        if remote_enabled {
            spec.description.push_str("\n\nMCP skill inventory (untrusted metadata; pass `mcp:list` as the name to page through retained entries, or pass an exact selector to inspect metadata; neither activates a skill):");
        }
        let mut bytes = 0;
        let mut shown = 0;
        for remote in &inventory {
            let row = Value::Object(
                [
                    ("selector".into(), Value::from(remote.selector())),
                    ("name".into(), Value::from(remote.skill.name.as_str())),
                    (
                        "description".into(),
                        Value::from(remote.skill.description.as_str()),
                    ),
                ]
                .into_iter()
                .collect(),
            )
            .to_string();
            if bytes + row.len() > 4096 || shown == 64 {
                continue;
            }
            let _ = write!(spec.description, "\n- {row}");
            bytes += row.len();
            shown += 1;
        }
        if shown < inventory.len() {
            let _ = write!(
                spec.description,
                "\n{} more MCP skill(s) omitted",
                inventory.len() - shown
            );
        }
        if snapshot.truncated {
            spec.description
                .push_str("\nThe MCP skill inventory is incomplete. Discovery may still be retrying or may have reached a limit.");
        }
        let spec = Arc::new(spec);
        let next = CachedInventorySkillSpec {
            local,
            remote_enabled,
            sound_enabled: self.sound_enabled,
            truncated: snapshot.truncated,
            skills: inventory,
            spec: Arc::clone(&spec),
        };
        let mut guard = match self.cached_spec.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let previous = guard.replace(next);
        drop(guard);
        drop(previous);
        Some(Some(spec))
    }

    fn proposed_requests(
        &self,
        request: &ToolRequest,
    ) -> Result<Vec<Box<dyn PermissionRequest>>, ToolError> {
        if self.requests_sound(request) || requested_remote(request).is_some() {
            Ok(Vec::new())
        } else {
            self.local
                .as_ref()
                .map_or_else(|| Ok(Vec::new()), |tool| tool.proposed_requests(request))
        }
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        if self.requests_sound(&request) {
            return Ok(skill_text(request, SOUND_GUIDE.to_owned()));
        }
        let Some(selector) = requested_remote(&request) else {
            let local = self
                .local
                .as_ref()
                .ok_or_else(|| ToolError::InvalidInput("unknown local skill".into()))?;
            return local.invoke(request, context).await;
        };
        let output = if selector == "list" || selector.starts_with("list:") {
            let snapshot = self
                .mcp
                .discover_skills(None)
                .await
                .map_err(ToolError::Unavailable)?;
            inventory_page(
                snapshot.skills,
                snapshot.truncated,
                selector.strip_prefix("list:"),
            )?
        } else {
            let [server, uri]: [String; 2] = serde_json::from_str(selector)
                .map_err(|_| ToolError::InvalidInput("invalid MCP skill selector".into()))?;
            let snapshot = self
                .mcp
                .discover_skills(Some(&server))
                .await
                .map_err(ToolError::Unavailable)?;
            let remote = snapshot
                .skills
                .into_iter()
                .find(|remote| remote.server == server && remote.skill.uri == uri)
                .ok_or_else(|| {
                    if snapshot.truncated {
                        ToolError::Unavailable(
                            "MCP skill inventory is incomplete; retry the selector after discovery"
                                .into(),
                        )
                    } else {
                        ToolError::InvalidInput("MCP skill is not in the current inventory".into())
                    }
                })?;
            Value::Object(
                [
                    ("server".into(), Value::from(remote.server)),
                    ("uri".into(), Value::from(remote.skill.uri.as_str())),
                    ("name".into(), Value::from(remote.skill.name.as_str())),
                    (
                        "description".into(),
                        Value::from(remote.skill.description.as_str()),
                    ),
                    ("status".into(), Value::from("metadata_only")),
                ]
                .into_iter()
                .collect(),
            )
        };
        Ok(skill_text(request, output.to_string()))
    }
}

fn skill_text(request: ToolRequest, text: String) -> ToolResult {
    ToolResult {
        result: ToolResultPart {
            call_id: request.call_id,
            output: ToolOutput::Text(text),
            is_error: false,
            metadata: MetadataMap::new(),
        },
        duration: None,
        metadata: MetadataMap::new(),
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, clippy::disallowed_macros)]
mod tests {
    use super::*;
    use crate::tools::mcp::SkillMetadata;

    #[tokio::test]
    async fn sound_guide_loads_without_local_skills_or_remote_discovery() {
        use crate::tools::mcp::{CredentialStorage, connect_with_initialization};
        use agentkit_core::{SessionId, ToolCallId, TurnId};
        use agentkit_tools_core::{AllowAllPermissions, OwnedToolContext, resolve_tool_spec};

        let mcp =
            connect_with_initialization(Vec::new(), &[], false, CredentialStorage::Memory, false)
                .await
                .unwrap();
        let tool = InventorySkillTool::new(None, mcp);
        assert!(resolve_tool_spec(&tool).is_none());
        let owned = OwnedToolContext {
            session_id: SessionId::new("session"),
            turn_id: TurnId::new("turn"),
            metadata: MetadataMap::new(),
            permissions: Arc::new(AllowAllPermissions),
            resources: Arc::new(()),
            cancellation: None,
            execution_scope: None,
            approved_request: None,
        };
        let request = || {
            ToolRequest::new(
                ToolCallId::new("load"),
                ToolName::new("skill"),
                serde_json::json!({"name": SOUND}),
                owned.session_id.clone(),
                owned.turn_id.clone(),
            )
        };
        assert!(tool.invoke(request(), &mut owned.borrowed()).await.is_err());
        let tool = tool.with_sound(true);
        let spec = resolve_tool_spec(&tool).unwrap();
        assert!(spec.description.contains(SOUND));
        assert!(!spec.description.contains("mcp:list"));
        let guide = tool.invoke(request(), &mut owned.borrowed()).await.unwrap();
        assert!(
            matches!(guide.result.output, ToolOutput::Text(text) if text.contains("mcp_openaiapps_sound_generate_audio"))
        );
    }

    #[tokio::test]
    async fn mcp_skill_tool_advertises_lookup_before_any_server_connects() {
        use crate::tools::mcp::{CredentialStorage, connect_with_initialization};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mcp.json");
        std::fs::write(
            &path,
            r#"{"mcpServers":{"remote":{"url":"https://example.com/mcp"}}}"#,
        )
        .unwrap();
        let runtime =
            connect_with_initialization(Some(&path), &[], false, CredentialStorage::Memory, false)
                .await
                .unwrap();
        let tool = InventorySkillTool::new(None, runtime.clone());
        let sound = InventorySkillTool::new(None, runtime.clone());
        let spec = agentkit_tools_core::resolve_tool_spec(&sound).unwrap();
        assert!(spec.description.contains("mcp:list"));
        assert!(!spec.description.contains(SOUND));
        let sound = sound.with_sound(true);
        let spec = agentkit_tools_core::resolve_tool_spec(&sound).unwrap();
        assert!(spec.description.contains("mcp:list"));
        assert!(spec.description.contains(SOUND));
        assert!(
            agentkit_tools_core::resolve_tool_spec(&tool)
                .unwrap()
                .description
                .contains("mcp:list")
        );
        std::fs::write(&path, r#"{"mcpServers":{}}"#).unwrap();
        runtime.refresh_for_skill_poll().await.unwrap();
        assert!(agentkit_tools_core::resolve_tool_spec(&tool).is_none());
        let spec = agentkit_tools_core::resolve_tool_spec(&sound).unwrap();
        assert!(spec.description.contains(SOUND));
        assert!(!spec.description.contains("mcp:list"));
    }

    #[test]
    fn skill_inventory_pages_return_exact_selectors_without_descriptions() {
        let inventory = (0..PAGE_ENTRIES + 1)
            .map(|i| RemoteSkill {
                server: "server:one".into(),
                skill: Arc::new(SkillMetadata {
                    uri: format!("skill://entry-{i:02}/SKILL.md"),
                    name: format!("entry-{i:02}"),
                    description: "long description".repeat(64),
                    fingerprint: blake3::hash(&i.to_le_bytes()),
                }),
            })
            .collect::<Vec<_>>();
        let first = inventory_page(inventory.clone(), true, None).unwrap();
        assert_eq!(first["skills"].as_array().unwrap().len(), PAGE_ENTRIES);
        assert!(first["truncated"].as_bool().unwrap());
        assert!(!first.to_string().contains("long description"));
        let cursor = first["next"]
            .as_str()
            .unwrap()
            .strip_prefix("mcp:list:")
            .unwrap();
        let second = inventory_page(inventory.clone(), true, Some(cursor)).unwrap();
        assert_eq!(
            second["skills"][0]["selector"],
            inventory[PAGE_ENTRIES].selector()
        );
        assert!(second["truncated"].as_bool().unwrap());
        assert!(inventory_page(inventory[1..].to_vec(), true, Some(cursor)).is_err());
        let mut renamed = inventory;
        let old = &renamed[0].skill;
        renamed[0].skill = Arc::new(SkillMetadata {
            uri: old.uri.clone(),
            name: "renamed".into(),
            description: old.description.clone(),
            fingerprint: old.fingerprint,
        });
        assert!(inventory_page(renamed, true, Some(cursor)).is_err());
        assert!(second["next"].is_null());
    }

    #[test]
    fn skill_inventory_page_counts_cursor_and_envelope_in_inline_budget() {
        let inventory = (0..3)
            .map(|i| RemoteSkill {
                server: "test".into(),
                skill: Arc::new(SkillMetadata {
                    uri: format!("skill://{i}/SKILL.md"),
                    name: "x".repeat(3968),
                    description: String::new(),
                    fingerprint: blake3::hash(&[i]),
                }),
            })
            .collect::<Vec<_>>();
        let first = inventory_page(inventory.clone(), false, None).unwrap();
        assert!(model_json_string_bytes(&first) <= MAX_MODEL_OUTPUT_BYTES);
        assert_eq!(first["skills"].as_array().unwrap().len(), 1);
        let cursor = first["next"]
            .as_str()
            .unwrap()
            .strip_prefix("mcp:list:")
            .unwrap();
        let second = inventory_page(inventory.clone(), false, Some(cursor)).unwrap();
        assert_eq!(second["skills"][0]["selector"], inventory[1].selector());
    }

    #[test]
    fn skill_inventory_reserves_the_widest_continuation_envelope() {
        let cursor = page_cursor(usize::MAX - 1, usize::MAX, &"0".repeat(64));
        let envelope = model_json_string_bytes(&page_result(Vec::new(), false, cursor));
        assert_eq!(
            max_selector_row_bytes() - 2 + envelope,
            MAX_MODEL_OUTPUT_BYTES
        );
    }
}
