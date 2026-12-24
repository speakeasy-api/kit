//! Only Sound is a Kit capability. Do not publish the rest of the Apps catalog,
//! accept endpoint overrides, or run a submission through MCP OAuth replay.
mod results;
mod transport;

use super::{CredentialStorage, PreparedQuery, SearchCatalog, ServerRecord, ServerStatus};
use agentkit_core::{ToolOutput, ToolResultPart};
use agentkit_tools_core::{
    BasicToolExecutor, Tool, ToolContext, ToolError, ToolExecutor, ToolName, ToolRegistry,
    ToolRequest, ToolResult, ToolSpec,
};
use async_trait::async_trait;
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

// Configured servers always route through mcp_*. Keep built-ins distinct
// even across a config reload between discovery and invocation.
pub(super) const SERVER: &str = "kit-sound";
const NAMES: &[&str] = &[
    "sound.generate_audio",
    "sound.extend_audio",
    "sound.get_audio_result",
    "sound.list_generations",
    "sound.list_voices",
    "sound.get_voice",
    "sound.create_voice",
];

fn local_name(remote: &str) -> String {
    format!("kit_{}", remote.replace('.', "_"))
}

pub(super) fn remote_name(local: &str) -> Option<&'static str> {
    let suffix = local.strip_prefix("kit_sound_")?;
    NAMES
        .iter()
        .copied()
        .find(|name| name.strip_prefix("sound.") == Some(suffix))
}

type Specs = Arc<[Arc<ToolSpec>]>;

// The slot holds only the most recently selected binding. Each operation takes
// its own Arc, so replacing the slot cannot switch an in-flight job's account.
// No lock spans I/O. Failed or cancelled discovery leaves the cell retryable.
#[derive(Default)]
pub(super) struct Catalog(tokio::sync::Mutex<Option<Arc<Snapshot>>>);

struct Snapshot {
    login: transport::Login,
    tools: tokio::sync::OnceCell<Specs>,
}

impl Snapshot {
    async fn tools(&self) -> Result<&Specs, ToolError> {
        self.tools
            .get_or_try_init(|| async { specs(transport::discover(&self.login).await?) })
            .await
    }
}

fn specs(tools: Vec<Value>) -> Result<Specs, ToolError> {
    let mut out = Vec::new();
    for mut tool in tools {
        let Some(name) = tool["name"]
            .as_str()
            .and_then(|n| NAMES.iter().copied().find(|allowed| *allowed == n))
        else {
            continue;
        };
        let mut schema = tool["inputSchema"].take();
        if !schema.is_object() {
            return Err(ToolError::Unavailable("Invalid Sound input schema".into()));
        }
        results::adapt_schema(name, &mut schema);
        let description = tool["description"].as_str().unwrap_or(name);
        out.push(Arc::new(ToolSpec::new(
            ToolName::new(local_name(name)),
            description,
            schema,
        )));
    }
    if out.is_empty() {
        return Err(ToolError::Unavailable(
            "ChatGPT did not offer Sound for this account".into(),
        ));
    }
    Ok(out.into())
}

fn relevant(query: &PreparedQuery) -> bool {
    query.tokens.iter().any(|(word, _)| {
        matches!(
            word.as_str(),
            "sound"
                | "sounds"
                | "audio"
                | "audiogen"
                | "speech"
                | "music"
                | "voice"
                | "voices"
                | "ambience"
                | "sfx"
                | "openaiapps"
                | "dialogue"
                | "narration"
        )
    })
}

impl Catalog {
    async fn current(
        &self,
        storage: &CredentialStorage,
    ) -> Result<Option<Arc<Snapshot>>, ToolError> {
        if !storage.is_persistent() {
            return Ok(None);
        }
        let store = storage.clone();
        let binding = tokio::task::spawn_blocking(move || {
            crate::provider::openai_auth::stored_binding(&store)
        })
        .await
        .map_err(|_| ToolError::Unavailable("Sound login check failed".into()))?
        .map_err(|err| ToolError::Unavailable(err.to_string()))?;
        let mut slot = self.0.lock().await;
        if slot.as_ref().map(|entry| entry.login.binding()) != binding.as_ref() {
            *slot = binding.map(|binding| {
                Arc::new(Snapshot {
                    login: transport::Login::from_binding(storage.clone(), binding),
                    tools: tokio::sync::OnceCell::new(),
                })
            });
        }
        Ok(slot.clone())
    }

    pub(super) async fn include(
        &self,
        storage: &CredentialStorage,
        query: &PreparedQuery,
        catalog: &mut SearchCatalog,
    ) {
        let status = query.normalized == "mcp";
        if !status && !relevant(query) {
            return;
        }
        let snapshot = match self.current(storage).await {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => return,
            Err(error) => return insert(catalog, ServerStatus::Error(error.to_string()), None),
        };
        if status && !snapshot.tools.initialized() {
            insert(catalog, ServerStatus::Uninitialized, None);
            return;
        }
        match snapshot.tools().await {
            Ok(tools) => publish(catalog, tools),
            Err(error) => insert(catalog, ServerStatus::Error(error.to_string()), None),
        }
    }

    pub(super) async fn include_cached(
        &self,
        storage: &CredentialStorage,
        catalog: &mut SearchCatalog,
    ) {
        if self.0.lock().await.is_none() {
            return;
        }
        if let Ok(Some(snapshot)) = self.current(storage).await
            && let Some(tools) = snapshot.tools.get()
        {
            publish(catalog, tools);
        }
    }

    pub(super) async fn executor(
        &self,
        storage: &CredentialStorage,
        root: &Path,
        remote: &'static str,
        args: &Value,
    ) -> Result<Arc<dyn ToolExecutor>, ToolError> {
        let name = local_name(remote);
        let snapshot = self.current(storage).await?.ok_or_else(|| {
            ToolError::Unavailable("Run kit auth login openai to use Sound".into())
        })?;
        let spec = if remote == "sound.list_generations" && args["local_only"] == true {
            // Even an expired token suffices for local, account-scoped recovery.
            let schema = super::object([
                ("type", "object".into()),
                (
                    "properties",
                    super::object([("local_only", super::object([("const", true.into())]))]),
                ),
                ("required", Value::Array(vec!["local_only".into()])),
                ("additionalProperties", false.into()),
            ]);
            Arc::new(ToolSpec::new(
                ToolName::new(name),
                "List local Sound receipts",
                schema,
            ))
        } else {
            snapshot
                .tools()
                .await?
                .iter()
                .find(|spec| spec.name.0 == name)
                .cloned()
                .ok_or_else(|| ToolError::Unavailable(format!("ChatGPT did not offer {remote}")))?
        };
        let registry = ToolRegistry::new().with(SoundTool {
            spec,
            remote,
            login: snapshot.login.clone(),
            root: root.to_owned(),
        });
        Ok(Arc::new(BasicToolExecutor::from_registry(registry)))
    }
}

fn publish(catalog: &mut SearchCatalog, tools: &Specs) {
    insert(catalog, ServerStatus::Connected, Some(tools));
}

fn insert(catalog: &mut SearchCatalog, status: ServerStatus, tools: Option<&Specs>) {
    // Only the search group needs a unique label. Tool names and routing
    // remain stable even if a configured server owns the preferred label.
    let mut name = SERVER.to_owned();
    let mut suffix = 2;
    while catalog.records.contains_key(&name) {
        name = format!("{SERVER}-{suffix}");
        suffix += 1;
    }
    if let Some(tools) = tools {
        catalog.tools.insert(name.clone(), Arc::clone(tools));
    }
    catalog.records.insert(
        name,
        ServerRecord {
            description: "ChatGPT Sound: audio, speech, voices, effects and music".into(),
            url: None,
            oauth: None,
            static_authorization: true,
            fingerprint: SERVER.as_bytes().to_vec(),
            plugin_owned: false,
            catalog_stale: false,
            catalog_error: None,
            subscription: None,
            discovery_challenges: None,
            attempted_login: None,
            stdio_attempt: None,
            status,
        },
    );
}

struct SoundTool {
    spec: Arc<ToolSpec>,
    remote: &'static str,
    login: transport::Login,
    root: PathBuf,
}

#[async_trait]
impl Tool for SoundTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }
    async fn invoke(
        &self,
        request: ToolRequest,
        _: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let value = results::invoke(
            &self.login,
            &self.root,
            &request.session_id.0,
            self.remote,
            request.input,
        )
        .await?;
        Ok(ToolResult::new(ToolResultPart::success(
            request.call_id,
            ToolOutput::structured(value),
        )))
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::super::{McpTool, connect};
    use super::*;
    use agentkit_core::{MetadataMap, SessionId, TurnId};
    use agentkit_tools_core::{AllowAllPermissions, ToolExecutionScope};
    use serde_json::json;

    #[test]
    fn only_allowlisted_tools_can_round_trip() {
        let tools = NAMES
            .iter()
            .copied()
            .chain(["other.generate_audio", "sound.delete_voice"])
            .map(|name| json!({"name":name,"inputSchema":{"type":"object","properties":{}}}))
            .collect();
        let catalog = specs(tools).unwrap();
        assert_eq!(catalog.len(), 7);
        for (spec, remote) in catalog.iter().zip(NAMES) {
            assert_eq!(remote_name(&spec.name.0), Some(*remote));
            assert!(relevant(&PreparedQuery::new(&spec.name.0).unwrap()));
        }
        assert_eq!(remote_name("kit_sound_delete_voice"), None);
        assert!(!relevant(&PreparedQuery::new("search Slack").unwrap()));
        assert_eq!(remote_name("mcp_openai_apps_sound_generate_audio"), None);
        assert!(!relevant(&PreparedQuery::new("OpenAI docs").unwrap()));
        assert_eq!(remote_name("mcp_openaiapps_sound_generate_audio"), None);
    }

    fn sign_in(storage: &CredentialStorage, account: &str, generation: &str) {
        let token =
            crate::provider::openai_auth::test_support::token_record("access", account, generation);
        let mut record = serde_json::to_value(token).unwrap();
        record["expires_at"] = 0.into();
        storage
            .entry("openai-subscription", "subscription")
            .save(&serde_json::to_vec(&record).unwrap())
            .unwrap();
    }

    #[tokio::test]
    async fn sound_status_follows_login_and_replaces_only_the_cache_slot() {
        let dir = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(dir.path().into());
        let runtime = connect(None::<&Path>, &[], false, storage.clone())
            .await
            .unwrap();
        assert_eq!(runtime.search("mcp").await.unwrap()["total_servers"], 0);
        sign_in(&storage, "a", "first");
        let status = runtime.search("mcp").await.unwrap();
        assert_eq!(status["servers"][0]["name"], SERVER);
        assert_eq!(status["servers"][0]["status"], "available");
        let slot = &runtime.inner.sound;
        let initial = slot.current(&storage).await.unwrap().unwrap();
        assert!(Arc::ptr_eq(
            &initial,
            &slot.current(&storage).await.unwrap().unwrap()
        ));
        sign_in(&storage, "a", "second");
        assert!(!Arc::ptr_eq(
            &initial,
            &slot.current(&storage).await.unwrap().unwrap()
        ));
        sign_in(&storage, "b", "third");
        assert_eq!(
            slot.current(&storage)
                .await
                .unwrap()
                .unwrap()
                .login
                .account(),
            "b"
        );
        assert_eq!(initial.login.account(), "a");
        storage
            .entry("openai-subscription", "subscription")
            .delete()
            .unwrap();
        assert_eq!(runtime.search("mcp").await.unwrap()["total_servers"], 0);
        assert!(slot.current(&storage).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn configured_names_remain_available_to_their_owners() {
        for server in [
            SERVER,
            "openaiapps",
            "openaiapps_staging",
            "openaiapps_sound",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let config = dir.path().join("mcp.json");
            std::fs::write(
                &config,
                json!({"mcpServers":{(server):{"command":"unused"}}}).to_string(),
            )
            .unwrap();
            let storage = CredentialStorage::Filesystem(dir.path().into());
            sign_in(&storage, "account", "generation");
            let runtime = super::super::connect_with_initialization(
                Some(config.as_path()),
                &[],
                false,
                storage,
                false,
            )
            .await
            .unwrap();
            assert!(runtime.inner.servers.read().await.contains_key(server));
            let status = runtime.search("mcp").await.unwrap();
            assert_eq!(status["total_servers"], 2);
            let servers = status["servers"].as_array().unwrap();
            assert!(servers.iter().any(|s| s["name"] == server));
            assert!(
                servers
                    .iter()
                    .any(|s| s["name"] != server && s["status"] == "available")
            );
        }
    }

    #[tokio::test]
    async fn local_history_works_with_cold_catalog_and_expired_access_token() {
        let dir = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(dir.path().into());
        let runtime = connect(None::<&Path>, &[], false, storage.clone())
            .await
            .unwrap();
        let tool = McpTool::new(runtime.clone()).with_root(dir.path().into());
        for account in ["first", "other"] {
            sign_in(&storage, account, account);
            let data = dispatch(
                &tool,
                "kit_sound_list_generations",
                json!({"local_only":true}),
            )
            .await;
            assert!(data["data"]["generations"].is_array());
            let current = runtime
                .inner
                .sound
                .current(&storage)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(current.login.account(), account);
            assert!(!current.tools.initialized());
        }
    }

    async fn dispatch(tool: &McpTool, name: &str, args: Value) -> Value {
        let scope = ToolExecutionScope {
            executor: Arc::clone(&tool.executor),
            session_id: SessionId::new("sound"),
            turn_id: TurnId::new("turn"),
            permissions: Arc::new(AllowAllPermissions),
            resources: Arc::new(()),
            cancellation: None,
        };
        let context = scope.nested_context(MetadataMap::new());
        let request = ToolRequest::new(
            "call",
            "tool",
            json!({"name":name,"args":args}),
            "sound",
            "turn",
        );
        let answer = tool.invoke(request, &mut context.borrowed()).await.unwrap();
        let ToolOutput::Structured(data) = answer.result.output else {
            panic!("missing structured response")
        };
        data
    }

    #[tokio::test]
    #[ignore = "requires KIT_SOUND_CREDENTIAL_DIR; reads the public VoiceCaster catalog without generating audio"]
    async fn live_sound_voicecaster() {
        let dir = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(
            std::env::var_os("KIT_SOUND_CREDENTIAL_DIR").unwrap().into(),
        );
        let runtime = connect(None::<&Path>, &[], false, storage).await.unwrap();
        let name = "kit_sound_list_voices";
        let search = runtime.search(name).await.unwrap();
        let server = &search["servers"][0];
        assert_eq!(server["available_tool_count"], 7);
        assert_eq!(server["tools"][0]["name"], name);
        let tool = McpTool::new(runtime).with_root(dir.path().into());
        let data = dispatch(&tool, name, json!({"source":"voicecaster"})).await;
        assert!(
            data["data"]["voices"]
                .as_array()
                .is_some_and(|v| !v.is_empty())
        );
    }
}
