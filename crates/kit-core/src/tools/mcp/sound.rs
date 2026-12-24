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

// A single segment avoids overlap with a configured `openai` server.
pub(super) const SERVER: &str = "openaiapps";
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
    format!("mcp_{SERVER}_{}", remote.replace('.', "_"))
}

pub(super) fn remote_name(local: &str) -> Option<&'static str> {
    let suffix = local.strip_prefix("mcp_openaiapps_sound_")?;
    NAMES
        .iter()
        .copied()
        .find(|name| name.strip_prefix("sound.") == Some(suffix))
}

type Specs = Arc<[Arc<ToolSpec>]>;

// One immutable schema snapshot per MCP runtime. Cancellation or failure during
// discovery leaves the cell empty. No token, job, or user content is cached.
#[derive(Default)]
pub(super) struct Catalog(tokio::sync::OnceCell<Snapshot>);

struct Snapshot {
    login: transport::Login,
    tools: Specs,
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
                | "openai"
                | "openaiapps"
                | "dialogue"
                | "generations"
                | "narration"
        )
    })
}

impl Catalog {
    async fn load(&self, storage: &CredentialStorage) -> Result<&Snapshot, ToolError> {
        self.0
            .get_or_try_init(|| async {
                let login = transport::Login::bind(storage).await?;
                let tools = specs(transport::discover(&login).await?)?;
                Ok(Snapshot { login, tools })
            })
            .await
    }

    pub(super) async fn include(
        &self,
        storage: &CredentialStorage,
        query: &PreparedQuery,
        catalog: &mut SearchCatalog,
    ) {
        if self.0.initialized() {
            self.include_cached(catalog);
            return;
        }
        if query.normalized == "mcp" {
            insert(catalog, ServerStatus::Uninitialized);
        } else if relevant(query) {
            match self.load(storage).await {
                Ok(_) => self.include_cached(catalog),
                Err(error) => insert(catalog, ServerStatus::Error(error.to_string())),
            }
        }
    }

    pub(super) fn include_cached(&self, catalog: &mut SearchCatalog) {
        if let Some(snapshot) = self.0.get() {
            insert(catalog, ServerStatus::Connected);
            catalog
                .tools
                .insert(SERVER.into(), Arc::clone(&snapshot.tools));
        }
    }

    pub(super) async fn executor(
        &self,
        storage: &CredentialStorage,
        root: &Path,
        remote: &'static str,
    ) -> Result<Arc<dyn ToolExecutor>, ToolError> {
        let name = local_name(remote);
        let snapshot = self.load(storage).await?;
        let spec = snapshot
            .tools
            .iter()
            .find(|spec| spec.name.0 == name)
            .ok_or_else(|| ToolError::Unavailable(format!("ChatGPT did not offer {remote}")))?;
        let registry = ToolRegistry::new().with(SoundTool {
            spec: Arc::clone(spec),
            remote,
            login: snapshot.login.clone(),
            root: root.to_owned(),
        });
        Ok(Arc::new(BasicToolExecutor::from_registry(registry)))
    }
}

fn insert(catalog: &mut SearchCatalog, status: ServerStatus) {
    catalog.records.insert(
        SERVER.into(),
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
        assert_eq!(remote_name("mcp_openaiapps_sound_delete_voice"), None);
        assert!(!relevant(&PreparedQuery::new("search Slack").unwrap()));
        assert_eq!(remote_name("mcp_openai_apps_sound_generate_audio"), None);
        for reserved in [SERVER, "openaiapps_sound"] {
            assert!(super::super::validate_server_names([reserved.to_string()].iter()).is_err());
        }
        assert!(super::super::validate_server_names(["openai".to_string()].iter()).is_ok());
    }

    #[tokio::test]
    async fn sound_status_is_local_and_follows_workspace_login() {
        let dir = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(dir.path().into());
        let base = connect(None::<&Path>, &[], false, storage.clone())
            .await
            .unwrap();
        assert!(!base.sound_enabled());
        assert_eq!(base.search("mcp").await.unwrap()["total_servers"], 0);
        let token = crate::provider::openai_auth::test_support::token_record(
            "access",
            "account",
            "generation",
        );
        storage
            .entry("openai-subscription", "subscription")
            .save(&serde_json::to_vec(&token).unwrap())
            .unwrap();
        let runtime = base.with_session_servers(vec![], dir.path()).await.unwrap();
        assert!(runtime.sound_enabled());
        let status = runtime.search("mcp").await.unwrap();
        assert_eq!(status["servers"][0]["name"], SERVER);
        assert_eq!(status["servers"][0]["status"], "available");
        storage
            .entry("openai-subscription", "subscription")
            .delete()
            .unwrap();
        let failure = runtime.search("sound").await.unwrap();
        assert_eq!(failure["servers"][0]["status"], "error");
        assert_eq!(
            runtime.search("mcp").await.unwrap()["servers"][0]["status"],
            "available"
        );
        assert!(!base.sound_enabled());
    }

    #[tokio::test]
    #[ignore = "requires KIT_SOUND_CREDENTIAL_DIR; reads the public VoiceCaster catalog without generating audio"]
    async fn live_sound_voicecaster() {
        let dir = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(
            std::env::var_os("KIT_SOUND_CREDENTIAL_DIR").unwrap().into(),
        );
        let runtime = connect(None::<&Path>, &[], false, storage).await.unwrap();
        let name = "mcp_openaiapps_sound_list_voices";
        let search = runtime.search(name).await.unwrap();
        let server = &search["servers"][0];
        assert_eq!(server["available_tool_count"], 7);
        assert_eq!(server["tools"][0]["name"], name);
        let tool = McpTool::new(runtime).with_root(dir.path().into());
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
            json!({"name":name,"args":{"source":"voicecaster"}}),
            "sound",
            "turn",
        );
        let answer = tool.invoke(request, &mut context.borrowed()).await.unwrap();
        let ToolOutput::Structured(data) = answer.result.output else {
            panic!("missing structured response")
        };
        assert!(
            data["data"]["voices"]
                .as_array()
                .is_some_and(|v| !v.is_empty())
        );
    }
}
