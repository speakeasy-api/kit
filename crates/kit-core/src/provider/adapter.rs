use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use agentkit_adapter_completions::{
    CompletionsAdapter, CompletionsPromptCachePlan, CompletionsProvider, CompletionsSession,
    CompletionsStreamOptions,
};
use agentkit_core::{
    DataRef, Delta, Modality, Part, PartId, PartKind, ToolOutput, TurnCancellation, Usage,
};
use agentkit_loop::{
    LoopError, ModelAdapter, ModelSession, ModelTurn, ModelTurnEvent, SessionConfig, TurnRequest,
};
use agentkit_provider_anthropic::{
    AnthropicAdapter, AnthropicConfig, AnthropicSession, AnthropicTurn, OutputEffort,
    ThinkingConfig,
};
use agentkit_provider_gemini::{
    GeminiAdapter, GeminiConfig, GeminiSession, GeminiTurn, ThinkingConfig as GeminiThinkingConfig,
    ThinkingLevel as GeminiThinkingLevel,
};
use agentkit_provider_openrouter::{
    OpenRouterAdapter, OpenRouterConfig, OpenRouterProvider, OpenRouterRequestConfig,
    OpenRouterSession, OpenRouterTurn, ReasoningEffort as OpenRouterReasoningEffort,
};
use clap::ValueEnum;
use futures_util::StreamExt as _;
use serde::Deserialize;
use serde_json::Value;

use super::{
    OpenAiSubscriptionAdapter, OpenAiSubscriptionSession, OpenAiSubscriptionTurn, OpenRouterApiKey,
    SubscriptionConfig, chatgpt::SubscriptionModelCatalogCache, speakeasy_auth,
};
use crate::request_budget::RequestBudget;

mod titles;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SessionPurpose {
    Foreground,
    Title,
}

// Provider adapters can refresh a 401 outside the normal retry budget.
struct InitialAuthentication(agentkit_http::Authentication);

#[async_trait::async_trait]
impl agentkit_http::AuthenticationProvider for InitialAuthentication {
    async fn authenticate(
        &self,
        previous: Option<&agentkit_http::AuthenticationAttempt>,
    ) -> Result<agentkit_http::AuthenticationAttempt, agentkit_http::HttpError> {
        if previous.is_some() {
            return Err(agentkit_http::HttpError::Other(
                "title authentication rejected".into(),
            ));
        }
        self.0.authenticate(None).await
    }
}

impl SessionPurpose {
    pub(super) fn diagnostic_name(self, session: &SessionConfig) -> &'static str {
        match self {
            Self::Title => "title",
            Self::Foreground
                if session
                    .metadata
                    .get(crate::compaction::SUMMARY_SESSION)
                    .and_then(serde_json::Value::as_bool)
                    == Some(true) =>
            {
                "compaction"
            }
            Self::Foreground => "foreground",
        }
    }

    pub(super) fn authentication(
        self,
        auth: agentkit_http::Authentication,
    ) -> agentkit_http::Authentication {
        match self {
            Self::Foreground => auth,
            Self::Title => agentkit_http::Authentication::new(InitialAuthentication(auth)),
        }
    }

    pub(super) fn resilience(
        self,
        mut policy: agentkit_http::ResilienceConfig,
    ) -> agentkit_http::ResilienceConfig {
        if self == Self::Title {
            policy.max_retries = 0;
        }
        policy
    }
}

const MAX_MODELS_BYTES: usize = 2 * 1024 * 1024;
const MAX_MODELS: usize = 10_000;
const OPENROUTER_AUTH_REQUIRED: &str = "openrouter_auth_required: set OPENROUTER_API_KEY or run `kit auth login openrouter` before using the OpenRouter provider";
const SPEAKEASY_AUTH_REQUIRED: &str =
    "speakeasy_auth_required: run `kit auth login speakeasy` before using the Speakeasy provider";

pub(crate) fn authentication_method_id(detail: &str) -> Option<&'static str> {
    [
        ("openai_auth_required:", "openai"),
        ("anthropic_auth_required:", "anthropic"),
        ("gemini_auth_required:", "gemini"),
        ("openrouter_auth_required:", "openrouter"),
        ("speakeasy_auth_required:", "speakeasy"),
    ]
    .into_iter()
    .find_map(|(code, method_id)| detail.contains(code).then_some(method_id))
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
pub enum ProviderKind {
    #[default]
    #[serde(rename = "openai-subscription")]
    OpenAiSubscription,
    #[serde(rename = "openrouter")]
    OpenRouter,
    #[serde(rename = "speakeasy")]
    Speakeasy,
    #[serde(rename = "anthropic")]
    Anthropic,
    #[serde(rename = "gemini")]
    Gemini,
}

impl ValueEnum for ProviderKind {
    fn value_variants<'a>() -> &'a [Self] {
        &[
            Self::OpenAiSubscription,
            Self::OpenRouter,
            Self::Speakeasy,
            Self::Anthropic,
            Self::Gemini,
        ]
    }

    fn to_possible_value(&self) -> Option<clap::builder::PossibleValue> {
        Some(clap::builder::PossibleValue::new(match self {
            Self::OpenAiSubscription => "openai-subscription",
            Self::OpenRouter => "openrouter",
            Self::Speakeasy => "speakeasy",
            Self::Anthropic => "anthropic",
            Self::Gemini => "gemini",
        }))
    }
}

impl std::str::FromStr for ProviderKind {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "openai-subscription" => Ok(Self::OpenAiSubscription),
            "openrouter" => Ok(Self::OpenRouter),
            "speakeasy" => Ok(Self::Speakeasy),
            "anthropic" => Ok(Self::Anthropic),
            "gemini" => Ok(Self::Gemini),
            _ => Err(format!("unknown model provider {value:?}")),
        }
    }
}

impl ProviderKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OpenAiSubscription => "openai-subscription",
            Self::OpenRouter => "openrouter",
            Self::Speakeasy => "speakeasy",
            Self::Anthropic => "anthropic",
            Self::Gemini => "gemini",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelSelection {
    pub provider: ProviderKind,
    pub model: String,
}

impl ModelSelection {
    pub fn new(provider: ProviderKind, model: impl Into<String>) -> Self {
        Self {
            provider,
            model: model.into(),
        }
    }

    pub fn id(&self) -> String {
        format!("{}:{}", self.provider.as_str(), self.model)
    }

    pub fn from_id(value: &str) -> Result<Self, String> {
        let (provider, model) = value
            .split_once(':')
            .ok_or_else(|| "model selection must include a provider".to_string())?;
        if !valid_model_id(model) {
            return Err("model name is outside canonical bounds".into());
        }
        Ok(Self::new(provider.parse()?, model))
    }

    #[doc(hidden)]
    pub fn supports_reasoning_effort(&self, effort: ReasoningEffort) -> bool {
        if !effort.is_level() {
            return true;
        }
        if matches!(effort, ReasoningEffort::Custom(_)) {
            return self.provider == ProviderKind::OpenAiSubscription;
        }
        match self.provider {
            ProviderKind::Gemini => gemini_thinking_for_model(&self.model, effort).is_ok(),
            _ => true,
        }
    }

    pub(crate) fn compatible_reasoning_effort(
        &self,
        saved: Option<Option<ReasoningEffort>>,
        configured: Option<ReasoningEffort>,
    ) -> Option<ReasoningEffort> {
        let Some(saved_effort) = saved else {
            return configured;
        };
        match saved_effort {
            Some(effort) if self.supports_reasoning_effort(effort) => Some(effort),
            Some(_) => configured.filter(|effort| self.supports_reasoning_effort(*effort)),
            None => None,
        }
    }
}

pub(super) fn valid_model_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value.is_ascii()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._:/".contains(&byte))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelGroup {
    pub provider: ProviderKind,
    pub models: Vec<String>,
    /// Provider-reported windows only; missing entries are unknown.
    pub context_windows: std::collections::HashMap<String, u64>,
}

pub(crate) const USAGE_MODEL_METADATA_KEY: &str = "kit.model";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(try_from = "String")]
pub enum ReasoningEffort {
    /// Suppress mode hints and let the provider choose. None allows automatic hints.
    ProviderDefault,
    Low,
    Medium,
    High,
    Custom(EffortId),
}

// Keep selections Copy without interning untrusted catalog strings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EffortId([u8; 64]);

impl TryFrom<String> for ReasoningEffort {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::from_id(&value)?.ok_or_else(|| "omit reasoning_effort for automatic selection".into())
    }
}

impl ReasoningEffort {
    #[doc(hidden)]
    pub fn is_level(&self) -> bool {
        !matches!(self, Self::ProviderDefault)
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::ProviderDefault => "default",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Custom(id) => std::str::from_utf8(&id.0)
                .unwrap_or_default()
                .trim_end_matches('\0'),
        }
    }

    /// `auto` and `default` are Kit selectors. Escape a literal catalog value
    /// (and the escape prefix itself) so configuration stays round-trippable.
    pub(super) fn from_wire(value: &str) -> Result<Self, String> {
        match value {
            "low" => Ok(Self::Low),
            "medium" => Ok(Self::Medium),
            "high" => Ok(Self::High),
            "persistent" | "ultra" => Err("unsupported reasoning mode".into()),
            _ => {
                let mut id = EffortId([0; 64]);
                let prefix = if matches!(value, "auto" | "default") || value.starts_with("wire:") {
                    "wire:"
                } else {
                    ""
                };
                if value.is_empty()
                    || value.len() + prefix.len() > id.0.len()
                    || value.starts_with('-')
                    || !value.bytes().all(|c| c.is_ascii_graphic())
                {
                    return Err("invalid reasoning effort identifier".into());
                }
                id.0[..prefix.len()].copy_from_slice(prefix.as_bytes());
                id.0[prefix.len()..prefix.len() + value.len()].copy_from_slice(value.as_bytes());
                Ok(Self::Custom(id))
            }
        }
    }

    pub(super) fn wire_id(&self) -> &str {
        self.as_str().strip_prefix("wire:").unwrap_or(self.as_str())
    }

    pub fn from_id(value: &str) -> Result<Option<Self>, String> {
        match value {
            "auto" => return Ok(None),
            "default" => return Ok(Some(Self::ProviderDefault)),
            _ => {}
        }
        let effort = Self::from_wire(value.strip_prefix("wire:").unwrap_or(value))?;
        if effort.as_str() != value {
            return Err("invalid reasoning effort selector".into());
        }
        Ok(Some(effort))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SessionSelection {
    execution_modes: crate::ExecutionModes,
    saved_modes: crate::ExecutionModes,
    model: ModelSelection,
    reasoning_effort: Option<ReasoningEffort>,
    revision: u64,
}

#[derive(Default)]
pub(crate) struct GeminiThinkingCache {
    detail: std::collections::HashMap<String, bool>,
    list: std::collections::HashMap<String, bool>,
}

const MAX_OPENROUTER_MEMORY_CATALOGS: usize = 8;
const MAX_SHARED_INFERENCE_IDLE_PER_HOST: usize = 8;

struct CachedOpenRouterCatalog {
    models: Arc<DiscoveredModels>,
    fetched_at: std::time::Instant,
    generation: u64,
}

/// Runtime-scoped in-memory cache for non-empty live OpenRouter/Speakeasy
/// model catalogs. Guarded by a leaf mutex never held across `.await` or I/O;
/// poison degrades safely to uncached lookups.
#[derive(Clone, Default)]
pub(crate) struct OpenRouterCatalogCache {
    entries: Arc<Mutex<HashMap<String, CachedOpenRouterCatalog>>>,
    next_generation: Arc<std::sync::atomic::AtomicU64>,
}

impl OpenRouterCatalogCache {
    fn begin_live_fetch(&self) -> u64 {
        self.next_generation
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
            .wrapping_add(1)
    }

    fn get(&self, url: &str) -> Option<Arc<DiscoveredModels>> {
        let guard = self.entries.lock().ok()?;
        let entry = guard.get(url)?;
        if entry.fetched_at.elapsed() > super::catalog_cache::FRESH_TTL {
            return None;
        }
        Some(Arc::clone(&entry.models))
    }

    fn store_live(&self, url: &str, models: DiscoveredModels, generation: u64) {
        if models.models.is_empty() {
            return;
        }
        let models = Arc::new(models);
        let now = std::time::Instant::now();
        let evicted = {
            let Ok(mut guard) = self.entries.lock() else {
                return;
            };
            if guard
                .get(url)
                .is_some_and(|existing| existing.generation >= generation)
            {
                (None, None, Some(models))
            } else {
                let mut removed = None;
                if !guard.contains_key(url)
                    && guard.len() >= MAX_OPENROUTER_MEMORY_CATALOGS
                    && let Some(oldest_key) = guard
                        .iter()
                        .min_by_key(|(_, entry)| entry.fetched_at)
                        .map(|(key, _)| key.clone())
                {
                    removed = guard.remove(&oldest_key);
                }
                let previous = guard.insert(
                    url.to_owned(),
                    CachedOpenRouterCatalog {
                        models,
                        fetched_at: now,
                        generation,
                    },
                );
                (removed, previous, None)
            }
        };
        drop(evicted);
    }
}

/// Aborts an overlapping cold-start catalog prefetch if session setup fails
/// or is cancelled before provider startup joins the in-flight `OnceCell`.
pub(crate) struct CatalogPrefetchGuard(Option<tokio::task::AbortHandle>);

impl Drop for CatalogPrefetchGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

/// A per-session adapter. Read model settings at dispatch, and persistence again at completion.
#[derive(Clone)]
pub struct SelectableAdapter {
    titles: Option<Arc<crate::runtime::titles::Generator>>,
    session_observer: Option<crate::session::SessionObserver>,
    selection: Arc<Mutex<SessionSelection>>,
    credential_storage: crate::credentials::CredentialStorage,
    openrouter_api_key: Option<OpenRouterApiKey>,
    openai_model_catalog: SubscriptionModelCatalogCache,
    subscription_binding: Arc<Mutex<Option<String>>>,
    openrouter_catalog: OpenRouterCatalogCache,
    gemini_non_thinking: Arc<Mutex<GeminiThinkingCache>>,
    repair_inherited_effort: Arc<std::sync::atomic::AtomicBool>,
    inference: super::inference::Instances,
}

impl SelectableAdapter {
    pub fn new(provider: ProviderKind, model: impl Into<String>) -> Result<Self, String> {
        Self::new_with_credentials(provider, model, Default::default())
    }

    pub(crate) fn new_with_credentials(
        provider: ProviderKind,
        model: impl Into<String>,
        credential_storage: crate::credentials::CredentialStorage,
    ) -> Result<Self, String> {
        Self::new_with_credentials_and_effort(provider, model, credential_storage, None)
    }

    pub(crate) fn new_with_credentials_and_effort(
        provider: ProviderKind,
        model: impl Into<String>,
        credential_storage: crate::credentials::CredentialStorage,
        reasoning_effort: Option<ReasoningEffort>,
    ) -> Result<Self, String> {
        Self::new_with_credentials_effort_and_openrouter_key(
            provider,
            model,
            credential_storage,
            reasoning_effort,
            None,
        )
    }

    pub(crate) fn new_with_credentials_effort_and_openrouter_key(
        provider: ProviderKind,
        model: impl Into<String>,
        credential_storage: crate::credentials::CredentialStorage,
        reasoning_effort: Option<ReasoningEffort>,
        openrouter_api_key: Option<OpenRouterApiKey>,
    ) -> Result<Self, String> {
        let selection = ModelSelection::new(provider, model);
        if !valid_model_id(&selection.model) {
            return Err("model name is outside canonical bounds".into());
        }
        if matches!(reasoning_effort, Some(ReasoningEffort::Custom(_)))
            && provider != ProviderKind::OpenAiSubscription
        {
            return Err("catalog reasoning efforts require an OpenAI subscription model".into());
        }
        Ok(Self {
            titles: None,
            session_observer: None,
            selection: Arc::new(Mutex::new(SessionSelection {
                execution_modes: Default::default(),
                saved_modes: Default::default(),
                model: selection,
                reasoning_effort,
                revision: 0,
            })),
            credential_storage,
            openrouter_api_key,
            openai_model_catalog: SubscriptionModelCatalogCache::default(),
            subscription_binding: Arc::new(Mutex::new(None)),
            openrouter_catalog: OpenRouterCatalogCache::default(),
            gemini_non_thinking: Arc::new(Mutex::new(GeminiThinkingCache::default())),
            repair_inherited_effort: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            inference: Default::default(),
        })
    }

    pub(crate) fn with_inference(mut self, inference: super::inference::Instances) -> Self {
        self.inference = inference;
        self
    }
    pub(crate) fn inference(&self) -> super::inference::Instances {
        self.inference.clone()
    }

    /// Shares runtime-scoped model catalogs with a session adapter. Proxy
    /// OpenAI subscription routes keep session-local caches because their
    /// token command can change project scope without changing the endpoint.
    pub(crate) fn with_shared_catalogs(mut self, source: &Self) -> Self {
        if source
            .inference
            .get(ProviderKind::OpenAiSubscription)
            .is_none()
        {
            self.openai_model_catalog = source.openai_model_catalog.clone();
        }
        self.openrouter_catalog = source.openrouter_catalog.clone();
        self
    }

    /// Overlaps cold native OpenAI subscription catalog discovery with local
    /// session/skill setup when `resolve_effort` will require the catalog.
    /// Shares `self.openai_model_catalog`'s `OnceCell` so provider startup
    /// joins the same in-flight request with zero duplicate HTTP calls.
    pub(crate) fn prefetch_subscription_catalog(
        &self,
        effort: Option<ReasoningEffort>,
        modes: crate::ExecutionModes,
    ) -> Option<CatalogPrefetchGuard> {
        let selection = self.selection().ok()?;
        if selection.provider != ProviderKind::OpenAiSubscription {
            return None;
        }
        if self
            .inference
            .get(ProviderKind::OpenAiSubscription)
            .is_some()
        {
            return None;
        }
        let needs_catalog = effort.as_ref().is_some_and(ReasoningEffort::is_level)
            || (effort.is_none() && (modes.ultra || modes.persistent));
        if !needs_catalog {
            return None;
        }
        if self.openai_model_catalog.cached().ok().flatten().is_some() {
            return None;
        }
        let config = SubscriptionConfig::new(selection.model)
            .ok()?
            .with_credential_storage(self.credential_storage.clone());
        let adapter = OpenAiSubscriptionAdapter::new_with_reasoning_effort_and_catalog(
            config,
            effort,
            self.openai_model_catalog.clone(),
        )
        .ok()?;
        let handle = tokio::spawn(async move {
            let _ = adapter.prefetch_native_catalog().await;
        })
        .abort_handle();
        Some(CatalogPrefetchGuard(Some(handle)))
    }

    pub(crate) fn with_gemini_non_thinking(
        mut self,
        gemini_non_thinking: Arc<Mutex<GeminiThinkingCache>>,
    ) -> Self {
        self.gemini_non_thinking = gemini_non_thinking;
        self
    }

    pub(crate) fn with_titles(
        mut self,
        titles: Option<Arc<crate::runtime::titles::Generator>>,
    ) -> Self {
        self.titles = titles;
        self
    }

    pub(crate) fn with_repair_inherited_effort(mut self, repair: bool) -> Self {
        self.repair_inherited_effort = Arc::new(std::sync::atomic::AtomicBool::new(repair));
        self
    }

    pub(crate) fn gemini_non_thinking(&self) -> Arc<Mutex<GeminiThinkingCache>> {
        Arc::clone(&self.gemini_non_thinking)
    }

    /// Attach persistence before publishing any clones of this session adapter.
    pub(crate) fn with_session_observer(
        mut self,
        observer: crate::session::SessionObserver,
        persist_initial: bool,
    ) -> Result<Self, String> {
        if persist_initial {
            observer.set_initial_settings(
                self.saved_execution_modes()?,
                self.reasoning_effort()?,
                &self.selection()?.id(),
            )?;
        }
        self.session_observer = Some(observer);
        Ok(self)
    }

    pub(crate) fn session_observer(&self) -> Option<crate::session::SessionObserver> {
        self.session_observer.clone()
    }

    /// Strict close barrier; adapters without durable sessions have nothing to flush.
    pub(crate) fn checkpoint_transcript(&self) -> Result<(), String> {
        self.session_observer
            .as_ref()
            .map_or(Ok(()), |observer| observer.checkpoint())
    }

    pub fn execution_modes(&self) -> Result<crate::ExecutionModes, String> {
        Ok(self.selection_snapshot()?.execution_modes)
    }

    pub(crate) fn saved_execution_modes(&self) -> Result<crate::ExecutionModes, String> {
        Ok(self.selection_snapshot()?.saved_modes)
    }

    pub fn select_execution_modes(&self, modes: crate::ExecutionModes) -> Result<(), String> {
        self.update_execution_modes(crate::ExecutionModeOverrides {
            ultra: Some(modes.ultra),
            persistent: Some(modes.persistent),
        })
    }

    /// Configure an unpublished adapter before attaching the transcript writer.
    pub(crate) fn restore_execution_modes(
        &self,
        saved: crate::ExecutionModes,
        overrides: crate::ExecutionModeOverrides,
    ) -> Result<(), String> {
        let mut current = self
            .selection
            .lock()
            .map_err(|_| "session selection lock is poisoned")?;
        current.saved_modes = saved;
        current.execution_modes = overrides.apply(saved);
        Ok(())
    }

    pub(crate) fn update_execution_modes(
        &self,
        patch: crate::ExecutionModeOverrides,
    ) -> Result<(), String> {
        let mut current = self
            .selection
            .lock()
            .map_err(|_| "session selection lock is poisoned")?;
        let saved = patch.apply(current.saved_modes);
        let effective = patch.apply(current.execution_modes);
        if current.execution_modes == effective && current.saved_modes == saved {
            return Ok(());
        }
        // Selection -> transcript, as in commit_selection. Apply only the named
        // flag to each view, even if a launch override already matches it.
        if let Some(observer) = &self.session_observer {
            observer.set_execution_modes(saved)?;
        }
        current.saved_modes = saved;
        current.execution_modes = effective;
        current.revision = current.revision.wrapping_add(1);
        Ok(())
    }

    pub fn selection(&self) -> Result<ModelSelection, String> {
        self.selection
            .lock()
            .map(|value| value.model.clone())
            .map_err(|_| "session selection lock is poisoned".into())
    }

    /// Foreground summaries pick up the current selection when inference starts.
    pub(crate) fn compaction_adapter(&self) -> CompactionAdapter {
        CompactionAdapter(self.clone())
    }

    /// Captures a fixed model and effort for a summary. The selection
    /// and its revision are read under one lock; the detached adapter cannot
    /// follow a later foreground switch or retain the transcript writer.
    pub(crate) fn compaction_snapshot(&self) -> Result<(Self, u64), String> {
        let selected = self
            .selection
            .lock()
            .map_err(|_| "session selection lock is poisoned".to_string())?
            .clone();
        let revision = selected.revision;
        let selected = SessionSelection {
            execution_modes: Default::default(),
            saved_modes: Default::default(),
            ..selected
        };
        Ok((
            Self {
                titles: None,
                session_observer: None,
                selection: Arc::new(Mutex::new(selected)),
                credential_storage: self.credential_storage.clone(),
                openrouter_api_key: self.openrouter_api_key.clone(),
                openai_model_catalog: self.openai_model_catalog.clone(),
                subscription_binding: Arc::new(Mutex::new(None)),
                openrouter_catalog: self.openrouter_catalog.clone(),
                gemini_non_thinking: self.gemini_non_thinking.clone(),
                repair_inherited_effort: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                inference: self.inference.clone(),
            },
            revision,
        ))
    }

    pub(crate) fn selection_revision(&self) -> Result<u64, String> {
        self.selection
            .lock()
            .map(|selection| selection.revision)
            .map_err(|_| "session selection lock is poisoned".to_string())
    }

    pub fn reasoning_effort(&self) -> Result<Option<ReasoningEffort>, String> {
        self.selection
            .lock()
            .map(|value| value.reasoning_effort)
            .map_err(|_| "session selection lock is poisoned".into())
    }

    fn openai_catalog_adapter(&self) -> Option<OpenAiSubscriptionAdapter> {
        let config = SubscriptionConfig::new(OPENAI_FALLBACK[0].to_string())
            .ok()?
            .with_credential_storage(self.credential_storage.clone());
        OpenAiSubscriptionAdapter::new_with_reasoning_effort_and_catalog(
            config,
            None,
            self.openai_model_catalog.clone(),
        )
        .and_then(
            |adapter| match self.inference.get(ProviderKind::OpenAiSubscription) {
                Some(proxy) => adapter.with_proxy(&proxy.endpoint, proxy.authentication.clone()),
                None => Ok(adapter),
            },
        )
        .ok()
    }

    async fn discovered_openai_models(&self) -> DiscoveredModels {
        let Some(adapter) = self.openai_catalog_adapter() else {
            return DiscoveredModels::default();
        };
        adapter
            .model_catalog()
            .await
            .map(|catalog| DiscoveredModels {
                models: catalog.visible_models().to_vec(),
                context_windows: catalog.context_windows().clone(),
                hidden_models: catalog.known_models().clone(),
            })
            .unwrap_or_default()
    }

    pub async fn model_catalog(&self, current: &ModelSelection) -> Vec<ModelGroup> {
        let mut groups = model_catalog_with_openai(
            current,
            self.discovered_openai_models(),
            &self.credential_storage,
            self.openrouter_api_key.as_ref(),
            &self.inference,
            Some(&self.gemini_non_thinking),
            Some(&self.openrouter_catalog),
        )
        .await;
        // A workload grant does not imply permission to query a model catalog.
        // Keep explicit model selection available without resolving legacy keys.
        for provider in [ProviderKind::OpenRouter, ProviderKind::Speakeasy] {
            if self.inference.get(provider).is_some() {
                groups.retain(|group| group.provider != provider);
                groups.push(ModelGroup {
                    provider,
                    models: if current.provider == provider {
                        vec![current.model.clone()]
                    } else {
                        Vec::new()
                    },
                    context_windows: Default::default(),
                });
            }
        }
        groups
    }

    /// Providers whose credentials resolve now, in catalog order.
    pub fn catalog_providers(&self) -> Vec<ProviderKind> {
        let mut providers = available_catalog_providers(
            &self.credential_storage,
            self.openrouter_api_key.as_ref(),
            self.inference
                .get(ProviderKind::OpenAiSubscription)
                .is_none(),
            |name| std::env::var(name),
        );
        providers.retain(|provider| self.inference.get(*provider).is_none());
        if self
            .inference
            .get(ProviderKind::OpenAiSubscription)
            .is_some()
        {
            providers.insert(0, ProviderKind::OpenAiSubscription);
        }
        for provider in [ProviderKind::OpenRouter, ProviderKind::Speakeasy] {
            if self.inference.get(provider).is_some() {
                providers.push(provider);
            }
        }
        providers
    }

    /// False only on evidence: no credentials, or a successful listing that omits
    /// the model. A failed lookup proves nothing, so the selection is kept.
    pub(crate) async fn can_restore(&self, selection: &ModelSelection) -> bool {
        // Workload providers have no catalog to consult; a subscription proxy
        // lists its models like chatgpt.com does, so it is checked below.
        if selection.provider != ProviderKind::OpenAiSubscription
            && self.inference.get(selection.provider).is_some()
        {
            return true;
        }
        if !self.catalog_providers().contains(&selection.provider) {
            return false;
        }
        match selection.provider {
            ProviderKind::OpenAiSubscription => {
                let Some(adapter) = self.openai_catalog_adapter() else {
                    return true;
                };
                match adapter.model_catalog().await {
                    Ok(catalog) => {
                        if catalog_lists_model(&catalog, &selection.model) {
                            return true;
                        }
                        if catalog.is_from_disk() {
                            return adapter
                                .model_catalog_live()
                                .await
                                .map_or(true, |live| catalog_lists_model(&live, &selection.model));
                        }
                        false
                    }
                    Err(_) => true,
                }
            }
            ProviderKind::OpenRouter => {
                let url = match std::env::var_os("OPENROUTER_BASE_URL") {
                    None => catalog_models_url(None),
                    Some(url) => url.to_str().and_then(|url| catalog_models_url(Some(url))),
                };
                match url {
                    Some(url) => {
                        match fetch_model_ids_with_provenance_cached(
                            &url,
                            Some(&self.openrouter_catalog),
                        )
                        .await
                        {
                            Ok((models, from_cache)) => {
                                if listed(&models, &selection.model) {
                                    true
                                } else if from_cache {
                                    let generation = self.openrouter_catalog.begin_live_fetch();
                                    fetch_model_ids_live(&url).await.map_or(true, |live| {
                                        let key = super::catalog_cache::cache_key(&[
                                            b"openrouter",
                                            url.as_bytes(),
                                        ]);
                                        super::catalog_cache::store(&url, &key, &live);
                                        self.openrouter_catalog.store_live(
                                            &url,
                                            live.clone(),
                                            generation,
                                        );
                                        listed(&live, &selection.model)
                                    })
                                } else {
                                    false
                                }
                            }
                            Err(_) => true,
                        }
                    }
                    None => true,
                }
            }
            ProviderKind::Speakeasy => {
                match fetch_model_ids_with_provenance_cached(
                    OPENROUTER_MODELS_URL,
                    Some(&self.openrouter_catalog),
                )
                .await
                {
                    Ok((models, from_cache)) => {
                        if listed(&models, &selection.model) {
                            true
                        } else if from_cache {
                            let generation = self.openrouter_catalog.begin_live_fetch();
                            fetch_model_ids_live(OPENROUTER_MODELS_URL)
                                .await
                                .map_or(true, |live| {
                                    let key = super::catalog_cache::cache_key(&[
                                        b"openrouter",
                                        OPENROUTER_MODELS_URL.as_bytes(),
                                    ]);
                                    super::catalog_cache::store(OPENROUTER_MODELS_URL, &key, &live);
                                    self.openrouter_catalog.store_live(
                                        OPENROUTER_MODELS_URL,
                                        live.clone(),
                                        generation,
                                    );
                                    listed(&live, &selection.model)
                                })
                        } else {
                            false
                        }
                    }
                    Err(_) => true,
                }
            }
            ProviderKind::Anthropic => {
                let models = discover_anthropic(&self.credential_storage).await;
                if models.is_empty() || models.iter().any(|model| model.id == selection.model) {
                    return true;
                }
                // Listings carry canonical ids, but aliases are callable too.
                let Ok(Some(credentials)) =
                    super::anthropic_auth::credentials(&self.credential_storage)
                else {
                    return true;
                };
                !super::anthropic_catalog::confirmed_missing(
                    super::anthropic_catalog::MODELS_URL,
                    credentials.api_key(),
                    &selection.model,
                )
                .await
            }
            ProviderKind::Gemini => {
                let models = discover_gemini(&self.credential_storage).await;
                record_gemini_thinking_list(&self.gemini_non_thinking, &models);
                let normalized = selection
                    .model
                    .strip_prefix("models/")
                    .unwrap_or(&selection.model);
                if let Some(found) = models.iter().find(|model| model.id() == normalized) {
                    if !found.supports_generate_content() {
                        return false;
                    }
                    if !found.supported_generation_methods.is_empty() {
                        return true;
                    }
                }
                let Ok(Some(credentials)) =
                    super::gemini_auth::credentials(&self.credential_storage)
                else {
                    return true;
                };
                match super::gemini_catalog::retrieve(
                    super::gemini_catalog::MODELS_URL,
                    credentials.api_key(),
                    &selection.model,
                )
                .await
                {
                    Ok(model) => {
                        record_gemini_thinking_detail(&self.gemini_non_thinking, &model);
                        model.supports_generate_content()
                    }
                    Err(error) => !error.contains("HTTP 404"),
                }
            }
        }
    }

    async fn probe_gemini_model_detail(&self, selection: &ModelSelection) -> Result<(), String> {
        if selection.provider != ProviderKind::Gemini {
            return Ok(());
        }
        let Ok(Some(credentials)) = super::gemini_auth::credentials(&self.credential_storage)
        else {
            return Ok(());
        };
        match super::gemini_catalog::retrieve(
            super::gemini_catalog::MODELS_URL,
            credentials.api_key(),
            &selection.model,
        )
        .await
        {
            Ok(model) => {
                record_gemini_thinking_detail(&self.gemini_non_thinking, &model);
                if !model.supports_generate_content() {
                    return Err(format!(
                        "Gemini model {:?} does not support generateContent",
                        selection.model
                    ));
                }
            }
            Err(error) if error.contains("HTTP 404") => {
                return Err(format!("Gemini model {:?} was not found", selection.model));
            }
            Err(_) => {}
        }
        Ok(())
    }

    fn record_subscription_binding(&self, binding: &str) {
        if let Ok(mut guard) = self.subscription_binding.lock() {
            *guard = Some(binding.to_owned());
        }
    }

    fn cached_subscription_catalog(
        &self,
    ) -> Result<Option<Arc<super::chatgpt::SubscriptionModelCatalog>>, String> {
        if self
            .inference
            .get(ProviderKind::OpenAiSubscription)
            .is_some()
        {
            return self.openai_model_catalog.cached();
        }
        let binding = self
            .subscription_binding
            .lock()
            .map_err(|_| "subscription binding lock is poisoned".to_string())?
            .clone();
        Ok(binding.and_then(|binding| self.openai_model_catalog.cached_for_binding(&binding)))
    }

    pub(crate) fn reasoning_efforts(&self) -> Vec<ReasoningEffort> {
        let Ok(model) = self.selection() else {
            return Vec::new();
        };
        if model.provider == ProviderKind::OpenAiSubscription {
            let efforts = if self
                .inference
                .get(ProviderKind::OpenAiSubscription)
                .is_some()
            {
                self.openai_model_catalog.efforts(&model.model)
            } else {
                self.subscription_binding
                    .lock()
                    .ok()
                    .and_then(|binding| binding.clone())
                    .and_then(|binding| {
                        self.openai_model_catalog
                            .efforts_for_binding(&binding, &model.model)
                    })
            };
            if let Some(efforts) = efforts {
                return efforts;
            }
        }
        if model.provider == ProviderKind::Gemini
            && is_gemini_thinking_vetoed(&self.gemini_non_thinking, &model.model)
        {
            return Vec::new();
        }
        [
            ReasoningEffort::Low,
            ReasoningEffort::Medium,
            ReasoningEffort::High,
        ]
        .into_iter()
        .filter(|effort| model.supports_reasoning_effort(*effort))
        .collect()
    }

    async fn inherited_effort_rejected(&self, active: &SessionSelection) -> bool {
        let Some(effort) = active.reasoning_effort.filter(ReasoningEffort::is_level) else {
            return false;
        };
        let model = &active.model.model;
        match active.model.provider {
            ProviderKind::Gemini => is_gemini_thinking_vetoed(&self.gemini_non_thinking, model),
            // A failed fetch is not evidence that a saved selection is obsolete.
            ProviderKind::OpenAiSubscription => {
                if self
                    .inference
                    .get(ProviderKind::OpenAiSubscription)
                    .is_some()
                {
                    return self
                        .openai_model_catalog
                        .cached()
                        .ok()
                        .flatten()
                        .is_some_and(|catalog| !catalog.supports_effort(model, effort));
                }
                let binding =
                    super::chatgpt::current_native_binding(&self.credential_storage).await;
                binding
                    .and_then(|binding| self.openai_model_catalog.cached_for_binding(&binding))
                    .is_some_and(|catalog| !catalog.supports_effort(model, effort))
            }
            _ => false,
        }
    }

    fn validate_catalog_effort(
        &self,
        model: &ModelSelection,
        effort: Option<ReasoningEffort>,
    ) -> Result<(), String> {
        let Some(effort) = effort.filter(ReasoningEffort::is_level) else {
            return Ok(());
        };
        let custom = matches!(effort, ReasoningEffort::Custom(_));
        let supported = if model.provider == ProviderKind::OpenAiSubscription {
            self.cached_subscription_catalog()?
                .map_or(!custom, |catalog| {
                    catalog.supports_effort(&model.model, effort)
                })
        } else {
            !custom
        };
        if !supported {
            return Err(format!(
                "Reasoning effort {:?} is not advertised for {}; select default reasoning effort",
                effort.as_str(),
                model.id()
            ));
        }
        Ok(())
    }

    /// ACP changes one option at a time. A model change inherits the current
    /// effort; otherwise the requested effort replaces it (None means automatic).
    pub(crate) async fn preflight_selection(
        &self,
        target: Option<ModelSelection>,
        requested_effort: Option<ReasoningEffort>,
    ) -> Result<impl FnOnce() -> Result<(), String> + '_, String> {
        let before = self.selection_snapshot()?;
        let model = target.as_ref().unwrap_or(&before.model);
        let effort = if target.is_some() {
            before.reasoning_effort
        } else {
            requested_effort
        };
        let level = effort.filter(ReasoningEffort::is_level);
        if model.provider == ProviderKind::Gemini && (target.is_some() || level.is_some()) {
            self.probe_gemini_model_detail(model).await?;
        }
        let provider = self.validate_pair(model, effort)?;
        if let (KitAdapter::OpenAiSubscription(adapter), Some(effort)) = (provider, level) {
            // Resolve the current credentials even on a warm cache. A setter
            // must not persist an unverified effort when discovery fails.
            let (catalog, binding) = adapter
                .model_catalog_with_binding()
                .await
                .map_err(|error| error.to_string())?;
            self.record_subscription_binding(&binding);
            if !catalog.supports_effort(&model.model, effort) {
                return Err(format!(
                    "OpenAI model {} does not advertise reasoning effort {}",
                    model.model,
                    effort.as_str()
                ));
            }
        }
        Ok(move || self.commit_selection(before, target, effort))
    }

    fn selection_snapshot(&self) -> Result<SessionSelection, String> {
        self.selection
            .lock()
            .map(|value| value.clone())
            .map_err(|_| "session selection lock is poisoned".into())
    }

    fn commit_selection(
        &self,
        before: SessionSelection,
        target: Option<ModelSelection>,
        effort: Option<ReasoningEffort>,
    ) -> Result<(), String> {
        let mut current = self
            .selection
            .lock()
            .map_err(|_| "session selection lock is poisoned")?;
        if *current != before {
            return Err("selection changed during preflight; retry".into());
        }
        // Selection -> transcript writer is the only nested lock order. Persist
        // before publishing the new revision; rejection leaves selection unchanged.
        // An effort-only change must not make a fallback model permanent.
        if let Some(observer) = &self.session_observer {
            if let Some(model) = &target {
                observer.set_model_and_reasoning_effort(&model.id(), effort)?;
            } else {
                observer.set_reasoning_effort(effort)?;
            }
        }
        *current = SessionSelection {
            execution_modes: before.execution_modes,
            saved_modes: before.saved_modes,
            model: target.unwrap_or(before.model),
            reasoning_effort: effort,
            revision: before.revision.wrapping_add(1),
        };
        Ok(())
    }

    fn validate_pair(
        &self,
        selection: &ModelSelection,
        reasoning_effort: Option<ReasoningEffort>,
    ) -> Result<KitAdapter, String> {
        if !valid_model_id(&selection.model) {
            return Err("model name is outside canonical bounds".into());
        }
        if selection.provider != ProviderKind::OpenAiSubscription {
            self.validate_catalog_effort(selection, reasoning_effort)?;
        }
        if selection.provider == ProviderKind::Gemini
            && reasoning_effort
                .as_ref()
                .is_some_and(ReasoningEffort::is_level)
            && is_gemini_thinking_vetoed(&self.gemini_non_thinking, &selection.model)
        {
            return Err(format!(
                "Cannot configure explicit reasoning effort for Gemini model {:?} because discovered metadata indicates thinking is not supported; select default reasoning effort",
                selection.model
            ));
        }
        KitAdapter::new_with_inference(
            selection.provider,
            selection.model.clone(),
            self.credential_storage.clone(),
            reasoning_effort,
            self.openrouter_api_key.as_ref(),
            self.openai_model_catalog.clone(),
            self.openrouter_catalog.clone(),
            self.gemini_non_thinking.clone(),
            &self.inference,
            None,
        )
    }

    pub fn select(&self, selection: ModelSelection) -> Result<(), String> {
        let before = self.selection_snapshot()?;
        let effort = before.reasoning_effort;
        if selection.provider == ProviderKind::OpenAiSubscription {
            self.validate_catalog_effort(&selection, effort)?;
        }
        self.validate_pair(&selection, effort)?;
        self.commit_selection(before, Some(selection), effort)
    }

    pub fn select_reasoning_effort(&self, effort: Option<ReasoningEffort>) -> Result<(), String> {
        let before = self.selection_snapshot()?;
        if before.model.provider == ProviderKind::OpenAiSubscription {
            self.validate_catalog_effort(&before.model, effort)?;
        }
        self.validate_pair(&before.model, effort)?;
        self.commit_selection(before, None, effort)
    }
}

pub struct SelectableSession {
    titles: Option<Arc<crate::runtime::titles::Generator>>,
    pending_route: Option<TitleRoute>,
    selection: Arc<Mutex<SessionSelection>>,
    credential_storage: crate::credentials::CredentialStorage,
    openrouter_api_key: Option<OpenRouterApiKey>,
    openai_model_catalog: SubscriptionModelCatalogCache,
    subscription_binding: Arc<Mutex<Option<String>>>,
    openrouter_catalog: OpenRouterCatalogCache,
    gemini_non_thinking: Arc<Mutex<GeminiThinkingCache>>,
    inference: super::inference::Instances,
    config: SessionConfig,
    active: SessionSelection,
    inner: KitSession,
    retry_observer: Option<Arc<dyn agentkit_loop::RetryObserver>>,
    projection: RequestProjection,
}

#[derive(Clone)]
pub(crate) struct CompactionAdapter(SelectableAdapter);

impl ModelAdapter for CompactionAdapter {
    type Session = SelectableSession;

    async fn start_session(&self, config: SessionConfig) -> Result<Self::Session, LoopError> {
        let (snapshot, _) = self
            .0
            .compaction_snapshot()
            .map_err(LoopError::InvalidState)?;
        snapshot.start_session(config).await
    }

    fn provider_name(&self) -> Option<&str> {
        self.0.provider_name()
    }
}

impl ModelAdapter for SelectableAdapter {
    type Session = SelectableSession;

    async fn start_session(&self, config: SessionConfig) -> Result<Self::Session, LoopError> {
        let repair_inherited = self
            .repair_inherited_effort
            .swap(false, std::sync::atomic::Ordering::AcqRel);
        let mut active = self
            .selection
            .lock()
            .map(|value| value.clone())
            .map_err(|_| LoopError::InvalidState("session selection lock is poisoned".into()))?;
        let mut route = None;
        let inner = match KitAdapter::new_with_inference(
            active.model.provider,
            active.model.model.clone(),
            self.credential_storage.clone(),
            active.reasoning_effort,
            self.openrouter_api_key.as_ref(),
            self.openai_model_catalog.clone(),
            self.openrouter_catalog.clone(),
            self.gemini_non_thinking.clone(),
            &self.inference,
            self.titles.as_ref().map(|_| &mut route),
        )
        .map_err(LoopError::InvalidState)?
        .start_session_with_modes(config.clone(), active.execution_modes)
        .await
        {
            Ok(inner) => inner,
            Err(error)
                if repair_inherited
                    && (matches!(active.reasoning_effort, Some(ReasoningEffort::Custom(_)))
                        || self.inherited_effort_rejected(&active).await) =>
            {
                // A saved catalog-only effort cannot be sent without positive
                // discovery. Attach at default without rewriting its transcript.
                active.reasoning_effort = None;
                let repaired = KitAdapter::new_with_inference(
                    active.model.provider,
                    active.model.model.clone(),
                    self.credential_storage.clone(),
                    None,
                    self.openrouter_api_key.as_ref(),
                    self.openai_model_catalog.clone(),
                    self.openrouter_catalog.clone(),
                    self.gemini_non_thinking.clone(),
                    &self.inference,
                    self.titles.as_ref().map(|_| &mut route),
                )
                .map_err(LoopError::InvalidState)?
                .start_session_with_modes(config.clone(), active.execution_modes)
                .await
                .map_err(|_| error)?;
                if let Ok(mut guard) = self.selection.lock()
                    && guard.revision == active.revision
                {
                    guard.reasoning_effort = None;
                }
                repaired
            }
            Err(error) => return Err(error),
        };
        if let KitSession::OpenAiSubscription(native) = &inner {
            self.record_subscription_binding(native.authentication_binding());
        }
        Ok(SelectableSession {
            titles: self.titles.clone(),
            pending_route: route,
            selection: Arc::clone(&self.selection),
            credential_storage: self.credential_storage.clone(),
            openrouter_api_key: self.openrouter_api_key.clone(),
            openai_model_catalog: self.openai_model_catalog.clone(),
            subscription_binding: Arc::clone(&self.subscription_binding),
            openrouter_catalog: self.openrouter_catalog.clone(),
            gemini_non_thinking: self.gemini_non_thinking.clone(),
            inference: self.inference.clone(),
            config,
            active,
            inner,
            retry_observer: None,
            projection: Default::default(),
        })
    }

    fn provider_name(&self) -> Option<&str> {
        self.selection
            .lock()
            .ok()
            .map(|selection| selection.model.provider.as_str())
    }
}

const OPENAI_MODEL_SYSTEM_PROMPT_ADDENDUM: &str = concat!(
    "# Additional guidance\n",
    "- Match your action to the request: answer, explain, review, or diagnose without making edits unless asked; when asked to change or build something, persist end-to-end through implementation and verification rather than stopping at a plan or partial fix, yielding only when waiting for background work to resume or when blocked on a user decision or authorization.\n",
    "- Treat action requests (\"can you...\", \"help me...\", \"I want to...\") as instructions to execute, not invitations to propose a plan or confirm capability.\n",
    "- When the user points out a mistake or unmet requirement in an implementation task, fix it directly rather than only acknowledging or explaining it, unless they ask only for an explanation, review, or diagnosis.\n",
    "- Work through errors and blockers within scope before coming back to the user. Keep code readable; avoid unnecessary abstractions or dense one-liners.\n",
    "- Do not invent unsolicited warnings, disclaimers, approval checklists, or self-imposed rules for hypothetical risks. Do not narrate what you won't do or use contrastive filler (\"X, not Y\"). Do not claim changes succeeded or tests passed without actually running them.\n"
);

fn needs_openai_system_prompt_addendum(model: &str) -> bool {
    let (vendor, after_vendor) = match model.rsplit_once('/') {
        Some((vendor, slug)) => (Some(vendor), slug),
        None => (None, model),
    };
    if vendor.is_some_and(|vendor| vendor.eq_ignore_ascii_case("openai")) {
        return true;
    }
    let slug = after_vendor
        .split_once(':')
        .map_or(after_vendor, |(base, _)| base)
        .to_ascii_lowercase();
    slug == "gpt"
        || slug.starts_with("gpt-")
        || slug.starts_with("chatgpt-")
        || slug.starts_with("codex")
        || slug == "o1"
        || slug.starts_with("o1-")
        || slug == "o3"
        || slug.starts_with("o3-")
        || slug == "o4"
        || slug.starts_with("o4-")
}

/// Session-scoped memoization for the model-specific system prompt addendum so
/// repeated turns reuse the same `Arc<Item>` pointer and keep AgentKit's
/// append-only wire-fragment prefix cache hot.
#[derive(Default)]
pub(super) struct SystemPromptProjectionCache {
    source: Option<std::sync::Weak<agentkit_core::Item>>,
    projected: Option<Arc<agentkit_core::Item>>,
}

fn apply_model_system_prompt(
    request: &mut TurnRequest,
    is_native_openai: bool,
    model: Option<&str>,
    cache: Option<&mut SystemPromptProjectionCache>,
) {
    if !is_native_openai && !model.is_some_and(needs_openai_system_prompt_addendum) {
        return;
    }
    let Some(system_item) = request
        .transcript
        .iter_mut()
        .find(|item| item.kind == agentkit_core::ItemKind::System)
    else {
        return;
    };
    if let Some(cache) = cache.as_ref()
        && let Some(source) = &cache.source
        && source.strong_count() > 0
        && std::ptr::eq(source.as_ptr(), Arc::as_ptr(system_item))
        && let Some(projected) = &cache.projected
    {
        *system_item = Arc::clone(projected);
        return;
    }
    // Check whether an edit is actually needed before calling `Arc::make_mut`
    // so unchanged system prompts keep their canonical `Arc<Item>` identity.
    let Some(Part::Text(text)) = system_item
        .parts
        .iter()
        .find(|part| matches!(part, Part::Text(_)))
    else {
        return;
    };
    if !text.text.starts_with(crate::runtime::SYSTEM_PROMPT_PREFIX)
        || text.text.contains(OPENAI_MODEL_SYSTEM_PROMPT_ADDENDUM)
    {
        return;
    }
    let source_weak = Arc::downgrade(system_item);
    let Some(Part::Text(text)) = Arc::make_mut(system_item)
        .parts
        .iter_mut()
        .find(|part| matches!(part, Part::Text(_)))
    else {
        return;
    };
    if !text.text.ends_with("\n\n") {
        if text.text.ends_with('\n') {
            text.text.push('\n');
        } else {
            text.text.push_str("\n\n");
        }
    }
    text.text.push_str(OPENAI_MODEL_SYSTEM_PROMPT_ADDENDUM);
    text.text.push('\n');
    if let Some(cache) = cache {
        cache.source = Some(source_weak);
        cache.projected = Some(Arc::clone(system_item));
    }
}

#[derive(Default)]
struct RequestProjection {
    system_mode: crate::modes::SystemModeCache,
    // Weak references prevent address reuse without keeping message contents
    // alive. A rewrite via Arc::make_mut also changes the allocation.
    plain: Vec<std::sync::Weak<agentkit_core::Item>>,
    requires_projection: Option<(usize, std::sync::Weak<agentkit_core::Item>)>,
}

impl RequestProjection {
    fn is_plain(&mut self, items: &[Arc<agentkit_core::Item>]) -> bool {
        // One retained tool result is enough to select the full path. Check it
        // first so a late tool call does not add a prefix scan on every turn.
        if let Some((at, source)) = &self.requires_projection
            && items
                .get(*at)
                .is_some_and(|item| std::ptr::eq(source.as_ptr(), Arc::as_ptr(item)))
        {
            return false;
        }
        self.requires_projection = None;
        let unchanged = self
            .plain
            .iter()
            .zip(items)
            .take_while(|(old, item)| std::ptr::eq(old.as_ptr(), Arc::as_ptr(item)))
            .count();
        self.plain.truncate(unchanged);
        if self.plain.capacity() > items.len().saturating_mul(2).max(32) {
            self.plain.shrink_to_fit();
        }
        for item in &items[unchanged..] {
            if item.kind == agentkit_core::ItemKind::Tool
                || crate::protocols::acp::model_switch::is_compact_marker(item)
                || crate::compaction::pursuit::may_project(item)
            {
                self.requires_projection = Some((self.plain.len(), Arc::downgrade(item)));
                self.plain = Vec::new();
                return false;
            }
            self.plain.push(Arc::downgrade(item));
        }
        true
    }

    fn apply(
        &mut self,
        request: &mut TurnRequest,
        modes: crate::ExecutionModes,
    ) -> crate::modes::FollowUp {
        let plain = self.is_plain(&request.transcript);
        if !plain {
            request
                .transcript
                .retain(|item| !crate::protocols::acp::model_switch::is_compact_marker(item));
            crate::compaction::pursuit::project(&mut request.transcript);
        }
        // Modes can change between identical requests and only add system or
        // notification items, never the tool results that need call IDs.
        let follow_up = modes.apply_with_cache(request, Some(&mut self.system_mode));
        if !plain {
            expose_background_call_ids(request);
        }
        follow_up
    }
}

fn expose_background_call_ids(request: &mut TurnRequest) {
    for result in crate::modes::detached_results(&mut request.transcript) {
        result.output = ToolOutput::Text(format!(
            "Tool call ID: {} is running in the background.\nNo independent work left? STOP.",
            result.call_id
        ));
    }
}

impl ModelSession for SelectableSession {
    type Turn = SelectableTurn;

    fn set_retry_observer(&mut self, observer: Option<Arc<dyn agentkit_loop::RetryObserver>>) {
        self.inner.set_retry_observer(observer.clone());
        self.retry_observer = observer;
    }

    async fn begin_turn(
        &mut self,
        mut request: TurnRequest,
        cancellation: Option<&TurnCancellation>,
    ) -> Result<Self::Turn, LoopError> {
        let selected = self
            .selection
            .lock()
            .map(|value| value.clone())
            .map_err(|_| LoopError::InvalidState("session selection lock is poisoned".into()))?;
        // A legacy level admitted during an outage can become invalid once
        // background discovery finishes. Do not send it on the cached session.
        if selected == self.active
            && selected.model.provider == ProviderKind::OpenAiSubscription
            && let Some(effort) = selected.reasoning_effort.filter(ReasoningEffort::is_level)
            && let KitSession::OpenAiSubscription(native) = &self.inner
            && let Some(catalog) = self
                .openai_model_catalog
                .cached_for_binding(native.authentication_binding())
            && !catalog.supports_effort(&selected.model.model, effort)
        {
            return Err(LoopError::Provider(format!(
                "{} no longer advertises reasoning effort {}; select /effort default",
                selected.model.model,
                effort.as_str()
            )));
        }
        if selected != self.active {
            let mut route = None;
            let replacement = KitAdapter::new_with_inference(
                selected.model.provider,
                selected.model.model.clone(),
                self.credential_storage.clone(),
                selected.reasoning_effort,
                self.openrouter_api_key.as_ref(),
                self.openai_model_catalog.clone(),
                self.openrouter_catalog.clone(),
                self.gemini_non_thinking.clone(),
                &self.inference,
                self.titles
                    .as_ref()
                    .filter(|g| !g.started())
                    .map(|_| &mut route),
            )
            .map_err(LoopError::InvalidState)?
            .start_session_with_modes(self.config.clone(), selected.execution_modes)
            .await;
            self.replace_active(selected, replacement)?;
            if let KitSession::OpenAiSubscription(native) = &self.inner
                && let Ok(mut guard) = self.subscription_binding.lock()
            {
                *guard = Some(native.authentication_binding().to_owned());
            }
            self.pending_route = route;
        }
        if let Some(prompt) = crate::ahp::take_admitted_prompt(&mut request) {
            self.start_title(prompt);
        }
        let mut modes = self.active.execution_modes;
        modes.persistent &= crate::compaction::pursuit::eligible();
        let follow_up = self.projection.apply(&mut request, modes);
        let inner = self.inner.begin_turn(request, cancellation).await?;
        Ok(SelectableTurn {
            follow_up,
            inner,
            model: self.active.model.id(),
        })
    }

    fn model_name(&self) -> Option<&str> {
        self.inner.model_name()
    }

    fn provider_name(&self) -> Option<&str> {
        Some(self.active.model.provider.as_str())
    }
}

/// Records which model produced each usage, since the selection can later change.
pub struct SelectableTurn {
    follow_up: crate::modes::FollowUp,
    inner: KitTurn,
    model: String,
}

impl ModelTurn for SelectableTurn {
    fn on_cancelled(&mut self) {
        self.inner.on_cancelled();
    }

    async fn next_event(
        &mut self,
        cancellation: Option<&TurnCancellation>,
    ) -> Result<Option<ModelTurnEvent>, LoopError> {
        if cancellation.is_some_and(TurnCancellation::is_cancelled) {
            return Err(LoopError::Cancelled);
        }
        // Stream the answer. The assignment owns its completion stamp even
        // if scheduling is disabled during inference.
        let mut event = self.inner.next_event(cancellation).await?;
        self.follow_up.stamp(&mut event);
        stamp_usage_model(&mut event, &self.model);
        Ok(event)
    }

    fn drain_ready(&mut self, out: &mut std::collections::VecDeque<ModelTurnEvent>) {
        let start = out.len();
        self.inner.drain_ready(out);
        for event in out.range_mut(start..) {
            self.follow_up.stamp_event(event);
            stamp_usage_model_event(event, &self.model);
        }
    }
}

fn stamp_usage_model(event: &mut Option<ModelTurnEvent>, model: &str) {
    if let Some(event) = event {
        stamp_usage_model_event(event, model);
    }
}

fn stamp_usage_model_event(event: &mut ModelTurnEvent, model: &str) {
    stamp_model_event_usage(event, |usage| {
        usage
            .metadata
            .insert(USAGE_MODEL_METADATA_KEY.into(), model.into());
    });
}

impl SelectableSession {
    fn replace_active(
        &mut self,
        selected: SessionSelection,
        replacement: Result<KitSession, LoopError>,
    ) -> Result<(), LoopError> {
        let mut replacement = replacement?;
        replacement.set_retry_observer(self.retry_observer.clone());
        self.inner = replacement;
        self.active = selected;
        Ok(())
    }
}

#[derive(Clone)]
pub enum KitAdapter {
    OpenAiSubscription(OpenAiSubscriptionAdapter),
    OpenRouter(OpenRouterKitAdapter),
    Speakeasy(Box<SpeakeasyKitAdapter>),
    Anthropic(AnthropicKitAdapter),
    Gemini(GeminiKitAdapter),
}

#[derive(Clone)]
pub struct AnthropicKitAdapter {
    use_model_output_limit: bool,
    config: Box<AnthropicConfig>,
    key: zeroize::Zeroizing<String>,
    effort: Option<ReasoningEffort>,
    models_url: String,
}

#[derive(Clone)]
pub struct GeminiKitAdapter {
    config: Box<GeminiConfig>,
    key: zeroize::Zeroizing<String>,
    effort: Option<ReasoningEffort>,
    models_url: String,
    non_thinking: Arc<Mutex<GeminiThinkingCache>>,
}

#[derive(Clone)]
pub struct OpenRouterKitAdapter {
    inner: OpenRouterAdapter,
    client: reqwest::Client,
    models_url: Option<String>,
    model: String,
    context_window: Arc<tokio::sync::OnceCell<u64>>,
    catalog_cache: OpenRouterCatalogCache,
}

const SPEAKEASY_COMPLETIONS_URL: &str = "https://ai.speakeasy.com/chat/completions";

#[derive(Clone)]
pub struct SpeakeasyKitAdapter {
    provider: SpeakeasyProvider,
    client: agentkit_http::Http,
}

#[derive(Clone)]
struct SpeakeasyProvider {
    openrouter: OpenRouterProvider,
    api_key: String,
    project: String,
    chat_id: Option<String>,
    federation: bool,
    name: ProviderKind,
}

// Matches Gram's chat.SessionIDToChatID mapping for captured agent sessions.
fn gram_chat_id(session_id: &str) -> String {
    uuid::Uuid::parse_str(session_id)
        .unwrap_or_else(|_| uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_DNS, session_id.as_bytes()))
        .to_string()
}

impl CompletionsProvider for SpeakeasyProvider {
    type Config = OpenRouterRequestConfig;

    fn provider_name(&self) -> &str {
        if self.federation {
            self.name.as_str()
        } else {
            "Speakeasy"
        }
    }

    fn authentication(&self) -> Option<agentkit_http::Authentication> {
        if self.federation {
            self.openrouter.authentication()
        } else {
            None
        }
    }

    fn endpoint_url(&self) -> &str {
        self.openrouter.endpoint_url()
    }

    fn config(&self) -> &Self::Config {
        self.openrouter.config()
    }

    fn preprocess_request(
        &self,
        builder: agentkit_http::HttpRequestBuilder,
    ) -> agentkit_http::HttpRequestBuilder {
        if self.federation {
            let builder = self.openrouter.preprocess_request(builder);
            return if self.name == ProviderKind::Speakeasy {
                builder.header("X-Gram-Source", "kit")
            } else {
                builder
            };
        }
        let builder = builder
            .header("Gram-Key", &self.api_key)
            .header("Gram-Project", &self.project)
            .header("X-Gram-Source", "kit")
            .header("User-Agent", concat!("kit/", env!("CARGO_PKG_VERSION")));
        match &self.chat_id {
            Some(chat_id) => builder.header("Gram-Chat-ID", chat_id),
            None => builder,
        }
    }

    fn preprocess_response(
        &self,
        status: agentkit_http::StatusCode,
        body: &str,
    ) -> Result<(), LoopError> {
        // Forward typed context errors, never gateway diagnostics containing user data.
        if status == agentkit_http::StatusCode::BAD_REQUEST
            && let Err(error) = self.openrouter.preprocess_response(status, body)
            && error.is_context_length_exceeded()
        {
            return Err(error);
        }
        Ok(())
    }

    fn streaming(&self) -> bool {
        self.openrouter.streaming()
    }

    fn stream_options(&self) -> Option<CompletionsStreamOptions> {
        self.openrouter.stream_options()
    }

    fn prompt_cache_plan(
        &self,
        request: &TurnRequest,
    ) -> Result<CompletionsPromptCachePlan, LoopError> {
        self.openrouter
            .prompt_cache_plan(request)
            .map_err(|error| match error {
                LoopError::Provider(message) => {
                    LoopError::Provider(message.replacen("OpenRouter", "Speakeasy", 1))
                }
                error => error,
            })
    }
}

impl KitAdapter {
    #[allow(clippy::too_many_arguments)]
    fn new_with_inference(
        provider: ProviderKind,
        model: String,
        credential_storage: crate::credentials::CredentialStorage,
        effort: Option<ReasoningEffort>,
        key: Option<&OpenRouterApiKey>,
        catalog: SubscriptionModelCatalogCache,
        openrouter_catalog: OpenRouterCatalogCache,
        gemini_non_thinking: Arc<Mutex<GeminiThinkingCache>>,
        instances: &super::inference::Instances,
        capture: Option<&mut Option<TitleRoute>>,
    ) -> Result<Self, String> {
        let Some(instance) = instances.get(provider) else {
            return Self::new_with_credentials_effort_and_catalog(
                provider,
                model,
                credential_storage,
                effort,
                key,
                catalog,
                openrouter_catalog,
                gemini_non_thinking,
                capture,
            );
        };
        if provider == ProviderKind::OpenAiSubscription {
            let config =
                SubscriptionConfig::new(model)?.with_credential_storage(credential_storage);
            let adapter = Self::OpenAiSubscription(
                OpenAiSubscriptionAdapter::new_with_reasoning_effort_and_catalog(
                    config, effort, catalog,
                )?
                .with_proxy(&instance.endpoint, instance.authentication.clone())?,
            );
            if let Some(capture) = capture {
                *capture = Some(TitleRoute::Configured(Box::new(adapter.clone())));
            }
            return Ok(adapter);
        }
        let mut config = OpenRouterConfig::new(instance.authentication.clone(), model)
            .with_base_url(&instance.endpoint);
        let client = super::inference::workload_client(
            shared_speakeasy_federation_client()?,
            crate::request_budget::RequestBudget::current(),
        );
        let workload = |config| {
            Self::Speakeasy(Box::new(SpeakeasyKitAdapter {
                provider: SpeakeasyProvider {
                    openrouter: OpenRouterProvider::from(config),
                    api_key: String::new(),
                    project: String::new(),
                    chat_id: None,
                    federation: true,
                    name: provider,
                },
                client: client.clone(),
            }))
        };
        if let Some(capture) = capture {
            let mut title = config.clone();
            title.max_completion_tokens = Some(64);
            title.authentication = SessionPurpose::Title.authentication(title.authentication);
            *capture = Some(TitleRoute::Configured(Box::new(workload(title))));
        }
        apply_openrouter_reasoning_effort(&mut config, effort)?;
        Ok(workload(config))
    }

    pub fn new(provider: ProviderKind, model: String) -> Result<Self, String> {
        Self::new_with_credentials(provider, model, Default::default())
    }

    pub(crate) fn new_with_credentials(
        provider: ProviderKind,
        model: String,
        credential_storage: crate::credentials::CredentialStorage,
    ) -> Result<Self, String> {
        Self::new_with_credentials_and_effort(provider, model, credential_storage, None, None)
    }

    fn new_with_credentials_and_effort(
        provider: ProviderKind,
        model: String,
        credential_storage: crate::credentials::CredentialStorage,
        reasoning_effort: Option<ReasoningEffort>,
        openrouter_api_key: Option<&OpenRouterApiKey>,
    ) -> Result<Self, String> {
        Self::new_with_credentials_effort_and_catalog(
            provider,
            model,
            credential_storage,
            reasoning_effort,
            openrouter_api_key,
            SubscriptionModelCatalogCache::default(),
            OpenRouterCatalogCache::default(),
            Arc::new(Mutex::new(GeminiThinkingCache::default())),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_with_credentials_effort_and_catalog(
        provider: ProviderKind,
        model: String,
        credential_storage: crate::credentials::CredentialStorage,
        reasoning_effort: Option<ReasoningEffort>,
        openrouter_api_key: Option<&OpenRouterApiKey>,
        openai_model_catalog: SubscriptionModelCatalogCache,
        openrouter_catalog: OpenRouterCatalogCache,
        gemini_non_thinking: Arc<Mutex<GeminiThinkingCache>>,
        capture: Option<&mut Option<TitleRoute>>,
    ) -> Result<Self, String> {
        match provider {
            ProviderKind::OpenAiSubscription => {
                let config =
                    SubscriptionConfig::new(model)?.with_credential_storage(credential_storage);
                let adapter = OpenAiSubscriptionAdapter::new_with_reasoning_effort_and_catalog(
                    config,
                    reasoning_effort,
                    openai_model_catalog,
                )
                .map(Self::OpenAiSubscription)?;
                if let Some(capture) = capture {
                    *capture = Some(TitleRoute::Configured(Box::new(adapter.clone())));
                }
                Ok(adapter)
            }
            ProviderKind::OpenRouter
            | ProviderKind::Anthropic
            | ProviderKind::Gemini
            | ProviderKind::Speakeasy => {
                let route = ApiRoute::resolve(provider, &credential_storage, openrouter_api_key)?;
                let adapter = route.adapter(
                    model,
                    reasoning_effort,
                    gemini_non_thinking,
                    openrouter_catalog,
                    SessionPurpose::Foreground,
                )?;
                if let Some(capture) = capture {
                    *capture = Some(TitleRoute::Api(route));
                }
                Ok(adapter)
            }
        }
    }
}

// Keep the foreground credentials and endpoint, including custom workload routes.
enum TitleRoute {
    Configured(Box<KitAdapter>),
    Api(ApiRoute),
}

enum ApiRoute {
    Speakeasy(speakeasy_auth::Credentials),
    OpenRouter(Box<OpenRouterConfig>),
    Anthropic(super::anthropic_auth::Credentials),
    Gemini(super::gemini_auth::Credentials),
}

impl ApiRoute {
    fn resolve(
        provider: ProviderKind,
        credential_storage: &crate::credentials::CredentialStorage,
        openrouter_api_key: Option<&OpenRouterApiKey>,
    ) -> Result<Self, String> {
        match provider {
            ProviderKind::OpenRouter => {
                let config = openrouter_config_from_env(
                    "openrouter/auto".into(),
                    credential_storage,
                    openrouter_api_key,
                    |name| std::env::var(name),
                )?;
                Ok(Self::OpenRouter(Box::new(config)))
            }
            ProviderKind::Anthropic => {
                let credentials = super::anthropic_auth::credentials(credential_storage)?
                    .ok_or_else(|| "anthropic_auth_required: set ANTHROPIC_API_KEY or run `kit auth login anthropic` before using Anthropic".to_string())?;
                Ok(Self::Anthropic(credentials))
            }
            ProviderKind::Gemini => {
                let credentials = super::gemini_auth::credentials(credential_storage)?
                    .ok_or_else(|| "gemini_auth_required: set GEMINI_API_KEY or run `kit auth login gemini` before using Gemini".to_string())?;
                Ok(Self::Gemini(credentials))
            }
            ProviderKind::Speakeasy => {
                let credentials = speakeasy_auth::load(credential_storage)?
                    .ok_or_else(|| SPEAKEASY_AUTH_REQUIRED.to_string())?;
                Ok(Self::Speakeasy(credentials))
            }
            ProviderKind::OpenAiSubscription => Err("not an API key route".into()),
        }
    }

    fn adapter(
        &self,
        model: String,
        reasoning_effort: Option<ReasoningEffort>,
        gemini_non_thinking: Arc<Mutex<GeminiThinkingCache>>,
        openrouter_catalog: OpenRouterCatalogCache,
        purpose: SessionPurpose,
    ) -> Result<KitAdapter, String> {
        let max_completion_tokens = (purpose == SessionPurpose::Title).then_some(64);
        match self {
            Self::Speakeasy(credentials) => {
                let mut config =
                    OpenRouterConfig::new("unused", model).with_base_url(SPEAKEASY_COMPLETIONS_URL);
                config.max_completion_tokens = max_completion_tokens;
                apply_openrouter_reasoning_effort(&mut config, reasoning_effort)?;
                let provider = SpeakeasyProvider {
                    openrouter: OpenRouterProvider::from(config),
                    api_key: credentials.api_key.clone(),
                    project: credentials.project.clone(),
                    chat_id: None,
                    federation: false,
                    name: ProviderKind::Speakeasy,
                };
                let client = shared_speakeasy_completions_client()?;
                Ok(KitAdapter::Speakeasy(Box::new(SpeakeasyKitAdapter {
                    provider,
                    client: RequestBudget::current().inference_client(client),
                })))
            }
            Self::OpenRouter(base) => {
                let mut config = (**base).clone();
                config.authentication = purpose.authentication(config.authentication);
                config.model = model.clone();
                if let Some(limit) = max_completion_tokens {
                    config.max_completion_tokens =
                        Some(config.max_completion_tokens.unwrap_or(limit).min(limit));
                    config.reasoning_effort = None;
                }
                apply_openrouter_reasoning_effort(&mut config, reasoning_effort)?;
                let models_url = models_url(&config.base_url);
                let http = RequestBudget::current()
                    .inference_client(shared_openrouter_inference_client()?);
                let inner = OpenRouterAdapter::with_client(config, http)
                    .with_resilience(purpose.resilience(RequestBudget::current().resilience()));
                let client = shared_openrouter_catalog_client()?;
                Ok(KitAdapter::OpenRouter(OpenRouterKitAdapter {
                    inner,
                    client,
                    models_url,
                    model,
                    context_window: Arc::new(tokio::sync::OnceCell::new()),
                    catalog_cache: openrouter_catalog,
                }))
            }
            Self::Anthropic(credentials) => {
                let mut config = AnthropicConfig::new(
                    credentials.api_key(),
                    model,
                    // The constructor requires a limit before model discovery.
                    max_completion_tokens.unwrap_or(16_384),
                )
                .map_err(|error| error.to_string())?;
                config.authentication = purpose.authentication(config.authentication);
                Ok(KitAdapter::Anthropic(AnthropicKitAdapter {
                    use_model_output_limit: max_completion_tokens.is_none(),
                    config: Box::new(config),
                    key: zeroize::Zeroizing::new(credentials.api_key().to_owned()),
                    effort: reasoning_effort,
                    models_url: super::anthropic_catalog::MODELS_URL.into(),
                }))
            }
            Self::Gemini(credentials) => {
                if let Some(effort) = reasoning_effort.filter(ReasoningEffort::is_level) {
                    let _ = gemini_thinking_for_model(&model, effort)?;
                }
                let mut config = GeminiConfig::new(credentials.api_key(), model)
                    .map_err(|error| error.to_string())?;
                if let Some(limit) = max_completion_tokens {
                    config.max_output_tokens = Some(limit);
                }
                config.authentication = purpose.authentication(config.authentication);
                Ok(KitAdapter::Gemini(GeminiKitAdapter {
                    config: Box::new(config),
                    key: zeroize::Zeroizing::new(credentials.api_key().to_owned()),
                    effort: reasoning_effort,
                    models_url: super::gemini_catalog::MODELS_URL.into(),
                    non_thinking: gemini_non_thinking,
                }))
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ResolvedOpenRouterApiKeySource {
    Explicit,
    Environment,
    Stored,
}

pub(super) fn resolve_openrouter_key(
    credential_storage: &crate::credentials::CredentialStorage,
    explicit_api_key: Option<&OpenRouterApiKey>,
    env: impl Fn(&str) -> Result<String, std::env::VarError>,
) -> Result<Option<(String, ResolvedOpenRouterApiKeySource)>, String> {
    let resolved = match explicit_api_key {
        Some(api_key) if api_key.as_str().is_empty() => {
            return Err("--openrouter-api-key cannot be empty".into());
        }
        Some(api_key) => (
            api_key.as_str().to_owned(),
            ResolvedOpenRouterApiKeySource::Explicit,
        ),
        None => match env("OPENROUTER_API_KEY") {
            Ok(api_key) if !api_key.is_empty() => {
                (api_key, ResolvedOpenRouterApiKeySource::Environment)
            }
            _ => (
                match super::openrouter_auth::load(credential_storage)? {
                    Some(record) => record.api_key.clone(),
                    None => return Ok(None),
                },
                ResolvedOpenRouterApiKeySource::Stored,
            ),
        },
    };
    Ok(Some(resolved))
}

fn openrouter_config_from_env(
    model: String,
    credential_storage: &crate::credentials::CredentialStorage,
    explicit_api_key: Option<&OpenRouterApiKey>,
    env: impl Fn(&str) -> Result<String, std::env::VarError>,
) -> Result<OpenRouterConfig, String> {
    let (api_key, key_source) = resolve_openrouter_key(credential_storage, explicit_api_key, &env)?
        .ok_or_else(|| OPENROUTER_AUTH_REQUIRED.to_string())?;
    let env_model = env("OPENROUTER_MODEL").unwrap_or_else(|_| "openrouter/auto".into());
    let mut config = OpenRouterConfig::new(api_key, env_model);
    if let Ok(app_name) = env("OPENROUTER_APP_NAME") {
        config = config.with_app_name(app_name);
    }
    if let Ok(site_url) = env("OPENROUTER_SITE_URL") {
        config = config.with_site_url(site_url);
    }
    if let Ok(base_url) = env("OPENROUTER_BASE_URL") {
        if key_source == ResolvedOpenRouterApiKeySource::Stored
            && !equivalent_openrouter_base_urls(&base_url, &config.base_url)
        {
            return Err(
                "stored OpenRouter credentials cannot be used with a noncanonical OPENROUTER_BASE_URL; set OPENROUTER_API_KEY explicitly for custom endpoints"
                    .into(),
            );
        }
        config = config.with_base_url(base_url);
    }
    if let Ok(value) = env("OPENROUTER_MAX_COMPLETION_TOKENS") {
        let parsed = value
            .parse::<u32>()
            .map_err(|_| format!("invalid max tokens: {value}"))?;
        config = config.with_max_completion_tokens(parsed);
    }
    if let Ok(value) = env("OPENROUTER_TEMPERATURE") {
        let parsed = value
            .parse::<f32>()
            .map_err(|_| format!("invalid temperature: {value}"))?;
        config = config.with_temperature(parsed);
    }
    if let Ok(value) = env("OPENROUTER_REASONING_EFFORT") {
        let effort = match value.as_str() {
            "minimal" => OpenRouterReasoningEffort::Minimal,
            "low" => OpenRouterReasoningEffort::Low,
            "medium" => OpenRouterReasoningEffort::Medium,
            "high" => OpenRouterReasoningEffort::High,
            other => OpenRouterReasoningEffort::Custom(other.to_string()),
        };
        config = config.with_reasoning_effort(effort);
    }
    config.model = model;
    Ok(config)
}

fn equivalent_openrouter_base_urls(candidate: &str, canonical: &str) -> bool {
    normalized_openrouter_base_url(candidate)
        .zip(normalized_openrouter_base_url(canonical))
        .is_some_and(|(candidate, canonical)| candidate == canonical)
}

fn normalized_openrouter_base_url(value: &str) -> Option<url::Url> {
    let mut url = url::Url::parse(value).ok()?;
    let path = url.path().trim_end_matches('/').to_owned();
    url.set_path(if path.is_empty() { "/" } else { &path });
    Some(url)
}

fn apply_openrouter_reasoning_effort(
    config: &mut OpenRouterConfig,
    reasoning_effort: Option<ReasoningEffort>,
) -> Result<(), String> {
    if let Some(reasoning_effort) = reasoning_effort {
        config.reasoning_effort = Some(match reasoning_effort {
            ReasoningEffort::ProviderDefault => return Ok(()),
            ReasoningEffort::Low => OpenRouterReasoningEffort::Low,
            ReasoningEffort::Medium => OpenRouterReasoningEffort::Medium,
            ReasoningEffort::High => OpenRouterReasoningEffort::High,
            ReasoningEffort::Custom(_) => return Err("unsupported OpenRouter effort".into()),
        });
    }
    Ok(())
}

impl ModelAdapter for KitAdapter {
    type Session = KitSession;

    async fn start_session(&self, config: SessionConfig) -> Result<Self::Session, LoopError> {
        self.start_session_with_modes(config, Default::default())
            .await
    }

    fn provider_name(&self) -> Option<&str> {
        Some(match self {
            Self::OpenAiSubscription(_) => "openai-subscription",
            Self::OpenRouter(_) => "openrouter",
            Self::Speakeasy(adapter) => adapter.provider.name.as_str(),
            Self::Anthropic(_) => "anthropic",
            Self::Gemini(_) => "gemini",
        })
    }
}

impl KitAdapter {
    async fn start_session_with_modes(
        &self,
        config: SessionConfig,
        modes: crate::ExecutionModes,
    ) -> Result<KitSession, LoopError> {
        self.start_session_inner(config, modes, SessionPurpose::Foreground)
            .await
    }

    async fn start_session_inner(
        &self,
        config: SessionConfig,
        modes: crate::ExecutionModes,
        purpose: SessionPurpose,
    ) -> Result<KitSession, LoopError> {
        let discover = purpose == SessionPurpose::Foreground;
        match self {
            Self::OpenAiSubscription(adapter) => adapter
                .clone()
                .with_execution_modes(modes)
                .start_subscription(config, purpose)
                .await
                .map(KitSession::OpenAiSubscription),
            Self::OpenRouter(adapter) => {
                let session = adapter.inner.start_session(config).await?;
                let context_window = match adapter.models_url.as_ref().filter(|_| discover) {
                    Some(url) => adapter
                        .context_window
                        .get_or_try_init(|| {
                            fetch_context_window(
                                &adapter.client,
                                url,
                                &adapter.model,
                                &adapter.catalog_cache,
                            )
                        })
                        .await
                        .ok()
                        .copied(),
                    None => None,
                };
                Ok(KitSession::OpenRouter(OpenRouterKitSession {
                    inner: session,
                    context_window,
                    system_prompt_cache: SystemPromptProjectionCache::default(),
                }))
            }
            Self::Anthropic(adapter) => {
                let resolved = if discover {
                    resolve_anthropic_model_metadata(
                        &adapter.models_url,
                        &adapter.key,
                        &adapter.config.model,
                    )
                    .await
                } else {
                    None
                };
                let metadata = resolved.as_ref();
                let context_window =
                    metadata.and_then(super::anthropic_catalog::Model::context_window);
                let provider_config = mode_config(modes, adapter.effort, |effort| {
                    anthropic_config(
                        (*adapter.config).clone(),
                        effort,
                        metadata,
                        adapter.use_model_output_limit,
                    )
                })
                .map_err(LoopError::InvalidState)?;
                let client =
                    shared_anthropic_inference_client().map_err(LoopError::InvalidState)?;
                let (http, policy) = super::anthropic_transport::transport(
                    client,
                    RequestBudget::current(),
                    purpose.diagnostic_name(&config),
                );
                let inner = AnthropicAdapter::with_client(provider_config, http)
                    .with_terminal_failure_observer(super::anthropic_transport::terminal_failure)
                    .with_resilience(purpose.resilience(policy));
                inner
                    .start_session(config)
                    .await
                    .map(|session| KitSession::Anthropic(session, context_window, None))
            }
            Self::Gemini(adapter) => {
                let (resolved, from_detail) = if discover {
                    resolve_gemini_model_metadata(
                        &adapter.models_url,
                        &adapter.key,
                        &adapter.config.model,
                    )
                    .await
                } else {
                    (None, false)
                };
                if let Some(model) = resolved.as_ref() {
                    if from_detail {
                        record_gemini_thinking_detail(&adapter.non_thinking, model);
                    } else {
                        record_gemini_thinking_list(
                            &adapter.non_thinking,
                            std::slice::from_ref(model),
                        );
                    }
                    if !model.supports_generate_content() {
                        return Err(LoopError::InvalidState(format!(
                            "Gemini model {:?} does not support generateContent",
                            adapter.config.model
                        )));
                    }
                }
                let metadata = resolved.as_ref();
                let context_window =
                    metadata.and_then(super::gemini_catalog::Model::context_window);
                let cached_non_thinking =
                    is_gemini_thinking_vetoed(&adapter.non_thinking, &adapter.config.model);
                let detail_metadata = from_detail.then_some(metadata).flatten();
                let provider_config = mode_config(modes, adapter.effort, |effort| {
                    gemini_config(
                        (*adapter.config).clone(),
                        effort,
                        detail_metadata,
                        cached_non_thinking,
                    )
                })
                .map_err(LoopError::InvalidState)?;
                // Gemini counts transport bytes as well as decoded events.
                let client = shared_gemini_transport_client().map_err(LoopError::InvalidState)?;
                let inner = GeminiAdapter::with_client(
                    provider_config,
                    super::retry::with_terminal_log(
                        RequestBudget::current().inference_client(client),
                        config.session_id.to_string(),
                        "gemini",
                        purpose.diagnostic_name(&config),
                    ),
                )
                .with_resilience(purpose.resilience(RequestBudget::current().resilience()));
                inner
                    .start_session(config)
                    .await
                    .map(|session| KitSession::Gemini(session, context_window))
            }
            Self::Speakeasy(adapter) => {
                let mut provider = adapter.provider.clone();
                if !provider.federation {
                    provider.chat_id = Some(gram_chat_id(config.session_id.as_str()));
                }
                let inner = CompletionsAdapter::with_client(provider, adapter.client.clone())
                    .with_resilience(purpose.resilience(RequestBudget::current().resilience()));
                inner.start_session(config).await.map(|inner| {
                    let mut session = KitSession::Speakeasy(SpeakeasyKitSession {
                        inner,
                        context_window: None,
                        federation: adapter.provider.federation,
                        system_prompt_cache: SystemPromptProjectionCache::default(),
                    });
                    session.set_retry_observer(None);
                    session
                })
            }
        }
    }
}

// Only providers with capability-aware configuration opt in. A mode hint
// may fall back, whereas an explicit effort must still report rejection.
fn mode_config<T>(
    modes: crate::ExecutionModes,
    explicit: Option<ReasoningEffort>,
    configure: impl Fn(Option<ReasoningEffort>) -> Result<T, String>,
) -> Result<T, String> {
    if modes.ultra
        && explicit.is_none()
        && let Ok(config) = configure(Some(ReasoningEffort::High))
    {
        return Ok(config);
    }
    configure(explicit.filter(ReasoningEffort::is_level))
}

pub enum KitSession {
    OpenAiSubscription(OpenAiSubscriptionSession),
    OpenRouter(OpenRouterKitSession),
    Speakeasy(SpeakeasyKitSession),
    Anthropic(
        AnthropicSession,
        Option<u64>,
        Option<Arc<dyn agentkit_loop::RetryObserver>>,
    ),
    Gemini(GeminiSession, Option<u64>),
}

pub struct OpenRouterKitSession {
    inner: OpenRouterSession,
    context_window: Option<u64>,
    system_prompt_cache: SystemPromptProjectionCache,
}

pub struct SpeakeasyKitSession {
    inner: CompletionsSession<SpeakeasyProvider>,
    context_window: Option<u64>,
    federation: bool,
    system_prompt_cache: SystemPromptProjectionCache,
}

/// Project only the outbound request; the caller's canonical transcript stays typed.
/// Completions (including OpenRouter) stringify tool Parts, but encode ordinary
/// user Media as image_url content. Native transports retain typed tool images,
/// but detached notification images always need ordinary user attachments.
pub(super) fn project_tool_output_images(
    mut request: TurnRequest,
    native: bool,
) -> Result<TurnRequest, LoopError> {
    // Validate before moving or recursively visiting parts. The iterator stack
    // bounds both depth and work without allocating a sibling-sized frontier.
    const MAX_NODES: usize = 100_000;
    const MAX_DEPTH: usize = 64;
    let mut visited = 0;
    let needs_projection_for_part = |part: &Part| match part {
        Part::ToolResult(_) => true,
        Part::Media(media) => !native && media.modality == Modality::Image,
        _ => false,
    };
    let mut needs_projection = false;
    let mut pending = Vec::new();
    for item in &request.transcript {
        visited += 1;
        if visited > MAX_NODES {
            return Err(tool_image_traversal_error());
        }
        if !needs_projection && is_detached_notification(item) {
            needs_projection = true;
        }
        // Store only one iterator per nesting level, never a transcript-wide
        // frontier or one entry per sibling. Bound both traversal and stack size.
        pending.push(item.parts.iter());
        while let Some(parts) = pending.last_mut() {
            let Some(part) = parts.next() else {
                pending.pop();
                continue;
            };
            visited += 1;
            if visited > MAX_NODES {
                return Err(tool_image_traversal_error());
            }
            if !needs_projection && pending.len() >= 2 && needs_projection_for_part(part) {
                needs_projection = true;
            }
            if let Part::ToolResult(result) = part
                && let ToolOutput::Parts(parts) = &result.output
            {
                if pending.len() >= MAX_DEPTH {
                    return Err(tool_image_traversal_error());
                }
                pending.push(parts.iter());
            }
        }
    }

    if !needs_projection {
        return Ok(request);
    }

    let mut transcript = Vec::with_capacity(request.transcript.len());
    let mut outstanding = std::collections::HashSet::new();
    let mut images = Vec::new();
    for mut item in request.transcript {
        // The loop has already answered detached calls with placeholders. Its
        // completion notification contains serialized ToolResultPart values,
        // not another tool answer. Even native transports must lift these images.
        if is_detached_notification(&item) {
            for part in &mut Arc::make_mut(&mut item).parts {
                if let Part::Structured(value) = part
                    && is_detached_result(&value.value)
                {
                    project_detached_images(&mut value.value, &mut images, &mut visited, 1)?;
                }
            }
        }
        // Register the whole item before processing any answers. Calls may also
        // span multiple assistant items, and results multiple tool items.
        for part in &item.parts {
            if let Part::ToolCall(call) = part {
                outstanding.insert(call.id.clone());
            }
        }
        let mut project_results = false;
        for part in &item.parts {
            if let Part::ToolResult(result) = part {
                outstanding.remove(&result.call_id);
                if let ToolOutput::Parts(parts) = &result.output {
                    project_results |= parts.iter().any(needs_projection_for_part);
                }
            }
        }
        if project_results {
            for part in &mut Arc::make_mut(&mut item).parts {
                if let Part::ToolResult(result) = part {
                    project_result_images(result, &mut images, native)?;
                }
            }
        }
        transcript.push(item);
        if outstanding.is_empty() && !images.is_empty() {
            let mut attachment = agentkit_core::Item::new(
                agentkit_core::ItemKind::User,
                std::mem::take(&mut images),
            );
            attachment
                .metadata
                .insert("kit.projected_tool_images".into(), Value::Bool(true));
            transcript.push(Arc::new(attachment));
        }
    }
    if !images.is_empty() {
        return Err(LoopError::InvalidState(
            "selected-images-not-delivered: cannot attach tool images before all outstanding tool calls are answered. The program may already have completed; do not retry or rerun the program.".into(),
        ));
    }
    request.transcript = transcript;
    Ok(request)
}

pub(crate) fn is_detached_notification(item: &agentkit_core::Item) -> bool {
    item.kind == agentkit_core::ItemKind::Notification
        && matches!(item.parts.first(), Some(Part::Text(text)) if text.text.starts_with("Background tool results: "))
        && item
            .parts
            .iter()
            .any(|part| matches!(part, Part::Structured(value) if is_detached_result(&value.value)))
}

// maybe_convert_detached adds no dedicated metadata marker. Match its exact
// result envelope only inside its Background tool results notification, never
// reinterpret arbitrary Structured tool/user output as typed media.
fn is_detached_result(value: &Value) -> bool {
    value.as_object().is_some_and(|object| {
        object.len() == 4
            && value["call_id"].is_string()
            && value["is_error"].is_boolean()
            && value["metadata"].is_object()
            && value["output"].is_object()
    })
}

// Walk only the serialized Parts/ToolResult domain, not arbitrary JSON values
// or byte arrays. This keeps large images out of the node budget and never
// deserializes an unbounded recursive ToolResult tree.
fn project_detached_images(
    result: &mut Value,
    images: &mut Vec<Part>,
    visited: &mut usize,
    depth: usize,
) -> Result<(), LoopError> {
    if depth >= 64 {
        return Err(tool_image_traversal_error());
    }
    let call_id = result["call_id"].as_str().unwrap_or_default().to_owned();
    let Some(parts) = result["output"]
        .get_mut("Parts")
        .and_then(Value::as_array_mut)
    else {
        return Ok(());
    };
    let mut previous_text = None;
    for part in parts {
        *visited += 1;
        if *visited > 100_000 {
            return Err(tool_image_traversal_error());
        }
        if part
            .get("Media")
            .is_some_and(|media| media["modality"] == "Image")
        {
            let label = format!(
                "Image from background tool call {call_id}: see the user image message immediately after this complete result batch."
            );
            let placeholder =
                serde_json::to_value(Part::text(&label)).map_err(tool_image_projection_error)?;
            let image = std::mem::replace(part, placeholder);
            let image: Part = serde_json::from_value(image).map_err(|error| LoopError::InvalidState(format!(
                "selected-images-not-delivered: invalid detached image: {error}. Do not retry or rerun the program."
            )))?;
            images.push(Part::text(label));
            if let Some(text) = previous_text.take() {
                images.push(Part::Text(text));
            }
            images.push(image);
        } else if let Some(nested) = part.get_mut("ToolResult") {
            project_detached_images(nested, images, visited, depth + 1)?;
            previous_text = None;
        } else {
            previous_text = part
                .get("Text")
                .and_then(|text| serde_json::from_value(text.clone()).ok());
        }
    }
    Ok(())
}

// Recursion is safe after the complete request passes the depth/node preflight.
fn project_result_images(
    result: &mut agentkit_core::ToolResultPart,
    images: &mut Vec<Part>,
    native: bool,
) -> Result<(), LoopError> {
    let ToolOutput::Parts(parts) = &mut result.output else {
        return Ok(());
    };
    let mut previous_text: Option<&agentkit_core::TextPart> = None;
    for part in parts.iter_mut() {
        match part {
            Part::Media(media) if !native && media.modality == Modality::Image => {
                let label = format!(
                    "Image from tool call {}: see the user image message immediately after this complete tool-result batch.",
                    result.call_id.0
                );
                images.push(Part::text(&label));
                if let Some(text) = previous_text.take() {
                    images.push(Part::Text(text.clone()));
                }
                images.push(std::mem::replace(part, Part::text(label)));
            }
            Part::ToolResult(nested) => {
                project_result_images(nested, images, native)?;
                previous_text = None;
            }
            Part::Text(text) => previous_text = Some(text),
            _ => previous_text = None,
        }
    }
    if !parts.iter().any(|part| matches!(part, Part::ToolResult(_))) {
        return Ok(());
    }
    let mut flat = Vec::new();
    for part in std::mem::take(parts) {
        if let Part::ToolResult(nested) = part {
            // Nested calls are content, not new protocol calls. Preserve their
            // provenance and diagnostics while exposing supported content parts.
            let provenance = Value::Object(serde_json::Map::from_iter([
                ("call_id".into(), Value::String(nested.call_id.to_string())),
                ("is_error".into(), Value::Bool(nested.is_error)),
                (
                    "metadata".into(),
                    serde_json::to_value(nested.metadata).map_err(tool_image_projection_error)?,
                ),
            ]));
            flat.push(Part::structured(Value::Object(serde_json::Map::from_iter(
                [("nested_tool_result".into(), provenance)],
            ))));
            match nested.output {
                ToolOutput::Parts(parts) => flat.extend(parts),
                ToolOutput::Text(text) => flat.push(Part::text(text)),
                ToolOutput::Structured(value) => flat.push(Part::structured(value)),
                ToolOutput::Files(files) => flat.push(Part::structured(Value::Object(
                    serde_json::Map::from_iter([(
                        "files".into(),
                        serde_json::to_value(files).map_err(tool_image_projection_error)?,
                    )]),
                ))),
            }
        } else {
            flat.push(part);
        }
    }
    *parts = flat;
    Ok(())
}

fn tool_image_projection_error(error: serde_json::Error) -> LoopError {
    LoopError::InvalidState(format!(
        "selected-images-not-delivered: image request projection failed: {error}. The program may already have completed; do not retry or rerun the program."
    ))
}

fn tool_image_traversal_error() -> LoopError {
    LoopError::InvalidState(
        "selected-images-not-delivered: tool-output image validation exceeds its traversal budget. The program may already have completed; do not retry or rerun the program.".into(),
    )
}

impl ModelSession for KitSession {
    type Turn = KitTurn;

    fn set_retry_observer(&mut self, observer: Option<Arc<dyn agentkit_loop::RetryObserver>>) {
        match self {
            Self::OpenAiSubscription(session) => session.set_retry_observer(observer),
            Self::OpenRouter(session) => session.inner.set_retry_observer(observer),
            Self::Speakeasy(session) => {
                let observer = if session.federation {
                    Some(super::inference::keep_exhausted_budget(observer))
                } else {
                    observer
                };
                session.inner.set_retry_observer(observer);
            }
            Self::Anthropic(_, _, slot) => *slot = observer,
            Self::Gemini(session, _) => session.set_retry_observer(observer),
        }
    }

    async fn begin_turn(
        &mut self,
        request: TurnRequest,
        cancellation: Option<&TurnCancellation>,
    ) -> Result<Self::Turn, LoopError> {
        let is_native_openai = matches!(self, Self::OpenAiSubscription(_));
        let mut request = if is_native_openai {
            request
        } else {
            let native_tool_images = match self {
                Self::Anthropic(..) => true,
                Self::Gemini(session, _) => session
                    .model_name()
                    .is_some_and(gemini_supports_native_tool_images),
                _ => false,
            };
            project_tool_output_images(request, native_tool_images)?
        };
        let model_name = self.model_name().map(str::to_owned);
        let prompt_cache = match self {
            Self::OpenAiSubscription(session) => Some(session.system_prompt_cache_mut()),
            Self::OpenRouter(session) => Some(&mut session.system_prompt_cache),
            Self::Speakeasy(session) => Some(&mut session.system_prompt_cache),
            Self::Anthropic(..) | Self::Gemini(_, _) => None,
        };
        apply_model_system_prompt(
            &mut request,
            is_native_openai,
            model_name.as_deref(),
            prompt_cache,
        );
        match self {
            Self::OpenAiSubscription(session) => session
                .begin_turn(request, cancellation)
                .await
                .map(Box::new)
                .map(KitTurn::OpenAiSubscription),
            Self::OpenRouter(session) => session
                .inner
                .begin_turn(request, cancellation)
                .await
                .map(|inner| OpenRouterKitTurn {
                    inner,
                    context_window: session.context_window,
                    media_part: None,
                    next_media: 0,
                    federation: None,
                })
                .map(KitTurn::OpenRouter),
            Self::Anthropic(session, context_window, observer) => {
                let request = project_anthropic_reasoning(request);
                let context_window = *context_window;
                let mut trace = super::anthropic_transport::Trace::new(
                    request.session_id.to_string(),
                    request.turn_id.to_string(),
                    session.model_name(),
                );
                trace.observer = observer.clone();
                let (turn, trace) = trace
                    .begin(session.begin_turn(request, cancellation))
                    .await?;
                Ok(KitTurn::Anthropic(
                    Box::new(AnthropicKitTurn {
                        turn: Some(turn),
                        trace,
                    }),
                    context_window,
                ))
            }
            Self::Gemini(session, context_window) => {
                let context_window = *context_window;
                session
                    .begin_turn(request, cancellation)
                    .await
                    .map(|turn| KitTurn::Gemini(Box::new(turn), context_window))
            }
            Self::Speakeasy(session) => {
                let future = session.inner.begin_turn(request, cancellation);
                let mut federation = session
                    .federation
                    .then(super::inference::RequestState::default);
                let result = if let Some(state) = &mut federation {
                    state.run(future).await
                } else {
                    future.await
                };
                result.map(|inner| {
                    KitTurn::Speakeasy(OpenRouterKitTurn {
                        inner,
                        context_window: session.context_window,
                        media_part: None,
                        next_media: 0,
                        federation,
                    })
                })
            }
        }
    }

    fn model_name(&self) -> Option<&str> {
        match self {
            Self::OpenAiSubscription(session) => session.model_name(),
            Self::OpenRouter(session) => session.inner.model_name(),
            Self::Speakeasy(session) => session.inner.model_name(),
            Self::Anthropic(session, ..) => session.model_name(),
            Self::Gemini(session, _) => session.model_name(),
        }
    }

    fn provider_name(&self) -> Option<&str> {
        match self {
            Self::OpenAiSubscription(session) => session.provider_name(),
            Self::OpenRouter(session) => session.inner.provider_name(),
            Self::Speakeasy(_) => Some("speakeasy"),
            Self::Anthropic(..) => Some("anthropic"),
            Self::Gemini(_, _) => Some("gemini"),
        }
    }
}

pub enum KitTurn {
    OpenAiSubscription(Box<OpenAiSubscriptionTurn>),
    OpenRouter(OpenRouterKitTurn),
    Speakeasy(OpenRouterKitTurn),
    Anthropic(Box<AnthropicKitTurn>, Option<u64>),
    Gemini(Box<GeminiTurn>, Option<u64>),
}

pub struct AnthropicKitTurn {
    turn: Option<AnthropicTurn>,
    trace: super::anthropic_transport::Trace,
}

impl Drop for AnthropicKitTurn {
    fn drop(&mut self) {
        // Dropping a turn can abandon a replacement retained between event polls.
        self.trace.scope(|| drop(self.turn.take()));
    }
}

pub struct OpenRouterKitTurn {
    inner: OpenRouterTurn,
    context_window: Option<u64>,
    media_part: Option<PartId>,
    next_media: usize,
    federation: Option<super::inference::RequestState>,
}

impl ModelTurn for KitTurn {
    fn on_cancelled(&mut self) {
        match self {
            Self::OpenAiSubscription(turn) => turn.on_cancelled(),
            Self::Anthropic(turn, _) => {
                turn.trace
                    .finish(Some(agentkit_loop::ProviderFailureReason::Cancelled));
                if let Some(inner) = &mut turn.turn {
                    inner.on_cancelled();
                }
            }
            Self::Gemini(turn, _) => turn.on_cancelled(),
            Self::OpenRouter(turn) | Self::Speakeasy(turn) => turn.inner.on_cancelled(),
        }
    }

    async fn next_event(
        &mut self,
        cancellation: Option<&TurnCancellation>,
    ) -> Result<Option<ModelTurnEvent>, LoopError> {
        match self {
            Self::OpenAiSubscription(turn) => turn.next_event(cancellation).await,
            Self::Anthropic(turn, context_window) => {
                let Some(inner) = &mut turn.turn else {
                    return Ok(None);
                };
                let mut event = turn.trace.run(inner.next_event(cancellation)).await?;
                if let Some(event) = &mut event {
                    turn.trace.observe(event);
                    normalize_anthropic_event(event, *context_window);
                } else {
                    turn.trace.finish(None);
                }
                Ok(event)
            }
            Self::Gemini(turn, context_window) => {
                let mut event = turn.next_event(cancellation).await?;
                if let Some(window) = context_window {
                    stamp_context_window(&mut event, *window, "gemini.context_length");
                }
                Ok(event)
            }
            Self::OpenRouter(turn) | Self::Speakeasy(turn) => {
                let future = turn.inner.next_event(cancellation);
                let mut event = if let Some(state) = &mut turn.federation {
                    state.run(future).await?
                } else {
                    future.await?
                };
                rewrite_openrouter_event(&mut event, &mut turn.media_part, &mut turn.next_media);
                if let Some(context_window) = turn.context_window {
                    stamp_context_window(&mut event, context_window, "openrouter.context_length");
                }
                Ok(event)
            }
        }
    }

    fn drain_ready(&mut self, out: &mut std::collections::VecDeque<ModelTurnEvent>) {
        let start = out.len();
        match self {
            Self::OpenAiSubscription(turn) => turn.drain_ready(out),
            Self::Anthropic(turn, context_window) => {
                if let Some(inner) = &mut turn.turn {
                    inner.drain_ready(out);
                }
                for event in out.range_mut(start..) {
                    turn.trace.observe(event);
                    normalize_anthropic_event(event, *context_window);
                }
            }
            Self::Gemini(turn, context_window) => {
                turn.drain_ready(out);
                if let Some(window) = context_window {
                    for event in out.range_mut(start..) {
                        stamp_context_window_event(event, *window, "gemini.context_length");
                    }
                }
            }
            Self::OpenRouter(turn) | Self::Speakeasy(turn) => {
                turn.inner.drain_ready(out);
                for event in out.range_mut(start..) {
                    rewrite_openrouter_model_event(
                        event,
                        &mut turn.media_part,
                        &mut turn.next_media,
                    );
                    if let Some(context_window) = turn.context_window {
                        stamp_context_window_event(
                            event,
                            context_window,
                            "openrouter.context_length",
                        );
                    }
                }
            }
        }
    }
}

fn rewrite_openrouter_event(
    event: &mut Option<ModelTurnEvent>,
    media_part: &mut Option<PartId>,
    next_media: &mut usize,
) {
    if let Some(event) = event {
        rewrite_openrouter_model_event(event, media_part, next_media);
    }
}

fn rewrite_openrouter_model_event(
    event: &mut ModelTurnEvent,
    media_part: &mut Option<PartId>,
    next_media: &mut usize,
) {
    match event {
        ModelTurnEvent::ResponseAttemptSuperseded => {
            *media_part = None;
            *next_media = 0;
        }
        ModelTurnEvent::Delta(delta) => rewrite_openrouter_media(delta, media_part, next_media),
        _ => {}
    }
}

fn rewrite_openrouter_media(
    delta: &mut Delta,
    media_part: &mut Option<PartId>,
    next_media: &mut usize,
) {
    match delta {
        Delta::BeginPart { part_id, kind } if *kind == PartKind::Media => {
            *media_part = Some(part_id.clone());
            *kind = PartKind::Text;
        }
        Delta::CommitPart { part } => {
            let Part::Media(media) = part.as_ref() else {
                return;
            };
            *next_media += 1;
            let label = media_label(media, *next_media);
            let part_id = media_part
                .take()
                .unwrap_or_else(|| PartId::new(format!("media-{next_media}")));
            *delta = Delta::AppendText {
                part_id,
                chunk: label,
            };
        }
        _ => {}
    }
}

fn media_label(media: &agentkit_core::MediaPart, index: usize) -> String {
    let kind = match media.modality {
        Modality::Image => "Image",
        Modality::Audio => "Audio",
        Modality::Video => "Video",
        Modality::Binary => "Media",
    };
    match &media.data {
        DataRef::Uri(uri) if safe_media_uri(uri) => format!("[{kind} #{index}]({uri})"),
        _ => format!("[{kind} #{index}]"),
    }
}

fn safe_media_uri(uri: &str) -> bool {
    uri.len() <= 2_048
        && url::Url::parse(uri).is_ok_and(|uri| matches!(uri.scheme(), "file" | "http" | "https"))
}

fn normalize_anthropic_event(event: &mut ModelTurnEvent, context_window: Option<u64>) {
    use agentkit_core::FinishReason;

    if let ModelTurnEvent::Finished(result) = event
        && matches!(&result.finish_reason, FinishReason::Other(reason) if reason == "model_context_window_exceeded")
    {
        // Preserve the partial answer and native stop metadata. Persistent mode
        // continues MaxTokens turns after the automatic compaction check.
        result.finish_reason = FinishReason::MaxTokens;
        // A provider stop is authoritative even without discovery or token
        // counters. Keep the signal separate from measured usage.
        result.usage.get_or_insert_default();
        stamp_model_event_usage(event, |usage| {
            usage
                .metadata
                .insert(crate::compaction::CONTEXT_FULL.into(), true.into());
            if let Some(window) = context_window {
                usage.metadata.insert("context_used".into(), window.into());
            }
        });
    }
    if let Some(window) = context_window {
        stamp_context_window_event(event, window, "anthropic.context_length");
    }
}

pub(super) fn stamp_context_window(
    event: &mut Option<ModelTurnEvent>,
    context_window: u64,
    provider_key: &'static str,
) {
    if let Some(event) = event {
        stamp_context_window_event(event, context_window, provider_key);
    }
}

pub(super) fn stamp_context_window_event(
    event: &mut ModelTurnEvent,
    context_window: u64,
    provider_key: &'static str,
) {
    stamp_model_event_usage(event, |usage| {
        usage
            .metadata
            .insert("context_window".into(), context_window.into());
        usage
            .metadata
            .insert(provider_key.into(), context_window.into());
    });
}

fn stamp_model_event_usage(event: &mut ModelTurnEvent, stamp: impl Fn(&mut Usage)) {
    match event {
        ModelTurnEvent::Usage(usage) => stamp(usage),
        ModelTurnEvent::Finished(result) => {
            if let Some(usage) = &mut result.usage {
                stamp(usage);
            }
            for item in &mut result.output_items {
                if item.usage.is_some()
                    && let Some(usage) = &mut Arc::make_mut(item).usage
                {
                    stamp(usage);
                }
            }
        }
        _ => {}
    }
}

fn models_url(completions_url: &str) -> Option<String> {
    completions_url
        .trim_end_matches('/')
        .strip_suffix("/chat/completions")
        .map(|prefix| format!("{prefix}/models"))
}

fn shared_speakeasy_federation_client() -> Result<reqwest::Client, String> {
    static CLIENT: crate::http_client::SharedHttpClient =
        crate::http_client::SharedHttpClient::new();
    CLIENT.get_or_try_init(|| {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| "could not build inference client".to_string())
    })
}

fn shared_openrouter_inference_client() -> Result<reqwest::Client, String> {
    static CLIENT: crate::http_client::SharedHttpClient =
        crate::http_client::SharedHttpClient::new();
    CLIENT.get_or_try_init(|| {
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(MAX_SHARED_INFERENCE_IDLE_PER_HOST)
            .build()
            .map_err(|error| error.to_string())
    })
}

fn shared_anthropic_inference_client() -> Result<reqwest::Client, String> {
    static CLIENT: crate::http_client::SharedHttpClient =
        crate::http_client::SharedHttpClient::new();
    CLIENT.get_or_try_init(|| {
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(MAX_SHARED_INFERENCE_IDLE_PER_HOST)
            .build()
            .map_err(|error| error.to_string())
    })
}

fn shared_openrouter_catalog_client() -> Result<reqwest::Client, String> {
    static CLIENT: crate::http_client::SharedHttpClient =
        crate::http_client::SharedHttpClient::new();
    CLIENT.get_or_try_init(|| {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(15))
            .user_agent(concat!("kit/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|_| "could not build OpenRouter model catalog client".to_owned())
    })
}

fn shared_speakeasy_completions_client() -> Result<reqwest::Client, String> {
    static CLIENT: crate::http_client::SharedHttpClient =
        crate::http_client::SharedHttpClient::new();
    CLIENT.get_or_try_init(|| {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| "could not build Speakeasy completions client".to_string())
    })
}

fn shared_gemini_transport_client() -> Result<reqwest::Client, String> {
    static CLIENT: crate::http_client::SharedHttpClient =
        crate::http_client::SharedHttpClient::new();
    CLIENT.get_or_try_init(|| {
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .no_gzip()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| error.to_string())
    })
}

fn shared_openrouter_discovery_client() -> Result<reqwest::Client, String> {
    static CLIENT: crate::http_client::SharedHttpClient =
        crate::http_client::SharedHttpClient::new();
    CLIENT.get_or_try_init(|| {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10))
            .user_agent(concat!("kit/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|_| "could not build model catalog client".to_string())
    })
}

struct CoalescedRefreshGuard {
    key: String,
}

impl Drop for CoalescedRefreshGuard {
    fn drop(&mut self) {
        let mut guard = match in_flight_catalog_refreshes().lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.remove(&self.key);
    }
}

fn in_flight_catalog_refreshes() -> &'static Mutex<std::collections::HashSet<String>> {
    static IN_FLIGHT: std::sync::OnceLock<Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    IN_FLIGHT.get_or_init(|| Mutex::new(std::collections::HashSet::new()))
}

fn spawn_coalesced_catalog_refresh<F>(key: String, task: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    {
        let mut guard = match in_flight_catalog_refreshes().lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if !guard.insert(key.clone()) {
            return;
        }
    }
    let refresh_guard = CoalescedRefreshGuard { key };
    tokio::spawn(async move {
        let _guard = refresh_guard;
        task.await;
    });
}

struct OpenRouterModelEntry {
    id: Option<Value>,
    context_length: Option<Value>,
}

impl OpenRouterModelEntry {
    fn empty() -> Self {
        Self {
            id: None,
            context_length: None,
        }
    }

    fn id_str(&self) -> Option<&str> {
        self.id.as_ref().and_then(Value::as_str)
    }

    fn context_window(&self) -> Option<u64> {
        self.context_length
            .as_ref()
            .and_then(Value::as_u64)
            .filter(|window| *window > 0)
    }
}

impl<'de> serde::Deserialize<'de> for OpenRouterModelEntry {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct EntryVisitor;

        impl<'de> serde::de::Visitor<'de> for EntryVisitor {
            type Value = OpenRouterModelEntry;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an OpenRouter model entry")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut id = None;
                let mut context_length = None;
                while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                    match key.as_ref() {
                        "id" => id = Some(map.next_value::<Value>()?),
                        "context_length" => context_length = Some(map.next_value::<Value>()?),
                        _ => {
                            let _: serde::de::IgnoredAny = map.next_value()?;
                        }
                    }
                }
                Ok(OpenRouterModelEntry { id, context_length })
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(OpenRouterModelEntry::empty())
            }

            fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
                Ok(OpenRouterModelEntry::empty())
            }

            fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                Ok(OpenRouterModelEntry::empty())
            }

            fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
                Ok(OpenRouterModelEntry::empty())
            }

            fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                Ok(OpenRouterModelEntry::empty())
            }

            fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
                Ok(OpenRouterModelEntry::empty())
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(OpenRouterModelEntry::empty())
            }
        }

        deserializer.deserialize_any(EntryVisitor)
    }
}

enum OpenRouterDataField {
    Entries(Vec<OpenRouterModelEntry>),
    TooMany,
    Invalid,
}

impl<'de> serde::Deserialize<'de> for OpenRouterDataField {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct DataVisitor;

        impl<'de> serde::de::Visitor<'de> for DataVisitor {
            type Value = OpenRouterDataField;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an array of OpenRouter models")
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let mut entries = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(MAX_MODELS));
                while let Some(entry) = seq.next_element::<OpenRouterModelEntry>()? {
                    if entries.len() == MAX_MODELS {
                        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                        return Ok(OpenRouterDataField::TooMany);
                    }
                    entries.push(entry);
                }
                Ok(OpenRouterDataField::Entries(entries))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(OpenRouterDataField::Invalid)
            }

            fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
                Ok(OpenRouterDataField::Invalid)
            }

            fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                Ok(OpenRouterDataField::Invalid)
            }

            fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
                Ok(OpenRouterDataField::Invalid)
            }

            fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                Ok(OpenRouterDataField::Invalid)
            }

            fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
                Ok(OpenRouterDataField::Invalid)
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                while map
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(OpenRouterDataField::Invalid)
            }
        }

        deserializer.deserialize_any(DataVisitor)
    }
}

struct OpenRouterCatalogPayload {
    data: Option<OpenRouterDataField>,
}

impl<'de> serde::Deserialize<'de> for OpenRouterCatalogPayload {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct PayloadVisitor;

        impl<'de> serde::de::Visitor<'de> for PayloadVisitor {
            type Value = OpenRouterCatalogPayload;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an OpenRouter catalog object")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut data = None;
                while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                    if key.as_ref() == "data" {
                        data = Some(map.next_value::<OpenRouterDataField>()?);
                    } else {
                        let _: serde::de::IgnoredAny = map.next_value()?;
                    }
                }
                Ok(OpenRouterCatalogPayload { data })
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(OpenRouterCatalogPayload { data: None })
            }

            fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
                Ok(OpenRouterCatalogPayload { data: None })
            }

            fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                Ok(OpenRouterCatalogPayload { data: None })
            }

            fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
                Ok(OpenRouterCatalogPayload { data: None })
            }

            fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                Ok(OpenRouterCatalogPayload { data: None })
            }

            fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
                Ok(OpenRouterCatalogPayload { data: None })
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(OpenRouterCatalogPayload { data: None })
            }
        }

        deserializer.deserialize_any(PayloadVisitor)
    }
}

fn parse_discovered_models_entries(entries: Vec<OpenRouterModelEntry>) -> DiscoveredModels {
    let mut models = Vec::with_capacity(entries.len());
    let mut context_windows = std::collections::HashMap::new();
    for entry in entries {
        let Some(id) = entry.id_str() else {
            continue;
        };
        if !valid_model_id(id) {
            continue;
        }
        let id = id.to_owned();
        if let Some(window) = entry.context_window() {
            context_windows.entry(id.clone()).or_insert(window);
        }
        models.push(id);
    }
    DiscoveredModels {
        models,
        context_windows,
        ..Default::default()
    }
}

fn parse_discovered_models_bytes(bytes: &[u8]) -> Result<DiscoveredModels, String> {
    let payload: OpenRouterCatalogPayload =
        serde_json::from_slice(bytes).map_err(|_| "model catalog is not valid JSON".to_string())?;
    match payload.data {
        Some(OpenRouterDataField::Entries(entries)) => Ok(parse_discovered_models_entries(entries)),
        Some(OpenRouterDataField::TooMany) => Err("model catalog has too many entries".into()),
        Some(OpenRouterDataField::Invalid) | None => Err("model catalog omitted data".into()),
    }
}

async fn fetch_context_window(
    client: &reqwest::Client,
    url: &str,
    model: &str,
    memory_cache: &OpenRouterCatalogCache,
) -> Result<u64, String> {
    if let Some(cached) = memory_cache.get(url) {
        if let Some(&window) = cached.context_windows.get(model).filter(|&&w| w > 0) {
            return Ok(window);
        }
        // A fresh live catalog in memory lacks context metadata for this model:
        // confirm live instead of falling back to an older disk snapshot.
    } else {
        let cache_key = super::catalog_cache::cache_key(&[b"openrouter", url.as_bytes()]);
        if let Some((cached, super::catalog_cache::CacheFreshness::Fresh)) =
            super::catalog_cache::load::<DiscoveredModels>(url, &cache_key)
            && let Some(&window) = cached.context_windows.get(model).filter(|&&w| w > 0)
        {
            return Ok(window);
        }
    }
    let cache_key = super::catalog_cache::cache_key(&[b"openrouter", url.as_bytes()]);
    let generation = memory_cache.begin_live_fetch();
    let response = client
        .get(url)
        .send()
        .await
        .map_err(|_| "OpenRouter model catalog transport failed".to_owned())?;
    if !response.status().is_success() {
        return Err(format!(
            "OpenRouter model catalog returned {}",
            response.status()
        ));
    }
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| "OpenRouter model catalog body failed".to_owned())?;
        if body.len().saturating_add(chunk.len()) > MAX_MODELS_BYTES {
            return Err("OpenRouter model catalog exceeds 2 MiB".into());
        }
        body.extend_from_slice(&chunk);
    }
    let payload: OpenRouterCatalogPayload = serde_json::from_slice(&body)
        .map_err(|_| "OpenRouter model catalog is not valid JSON".to_owned())?;
    let Some(OpenRouterDataField::Entries(entries)) = payload.data else {
        return Err(format!(
            "OpenRouter model catalog omitted context length for {model:?}"
        ));
    };
    let window = entries.iter().find_map(|entry| {
        (entry.id_str() == Some(model))
            .then(|| entry.context_window())
            .flatten()
    });
    let discovered = parse_discovered_models_entries(entries);
    if !discovered.models.is_empty() {
        super::catalog_cache::store(url, &cache_key, &discovered);
        memory_cache.store_live(url, discovered, generation);
    }
    window.ok_or_else(|| format!("OpenRouter model catalog omitted context length for {model:?}"))
}

async fn resolve_anthropic_model_metadata(
    url: &str,
    api_key: &str,
    model: &str,
) -> Option<super::anthropic_catalog::Model> {
    let key = super::catalog_cache::cache_key(&[b"anthropic", url.as_bytes(), api_key.as_bytes()]);
    if let Some((models, super::catalog_cache::CacheFreshness::Fresh)) =
        super::catalog_cache::load::<Vec<super::anthropic_catalog::Model>>(url, &key)
        && let Some(found) = models.into_iter().find(|entry| entry.id == model)
    {
        return Some(found);
    }
    super::anthropic_catalog::retrieve(url, api_key, model)
        .await
        .ok()
}

async fn resolve_gemini_model_metadata(
    url: &str,
    api_key: &str,
    model: &str,
) -> (Option<super::gemini_catalog::Model>, bool) {
    let normalized = model.strip_prefix("models/").unwrap_or(model);
    let key = super::catalog_cache::cache_key(&[b"gemini", url.as_bytes(), api_key.as_bytes()]);
    if let Some((models, super::catalog_cache::CacheFreshness::Fresh)) =
        super::catalog_cache::load::<Vec<super::gemini_catalog::Model>>(url, &key)
        && let Some(found) = models.into_iter().find(|entry| entry.id() == normalized)
    {
        return (Some(found), false);
    }
    (
        super::gemini_catalog::retrieve(url, api_key, model)
            .await
            .ok(),
        true,
    )
}

const OPENROUTER_MODELS_URL: &str = "https://openrouter.ai/api/v1/models";
fn catalog_models_url(configured_base: Option<&str>) -> Option<String> {
    match configured_base {
        Some(url) => models_url(url),
        None => Some(OPENROUTER_MODELS_URL.to_string()),
    }
}

fn openrouter_catalog_url() -> Option<String> {
    match std::env::var_os("OPENROUTER_BASE_URL") {
        None => catalog_models_url(None),
        Some(url) => url.to_str().and_then(|url| catalog_models_url(Some(url))),
    }
}

const OPENROUTER_FALLBACK: &[&str] = &[
    "anthropic/claude-sonnet-4",
    "openai/gpt-5.4",
    "google/gemini-2.5-pro",
];

const OPENAI_FALLBACK: &[&str] = &[
    "gpt-5.6-sol",
    "gpt-5.5",
    "gpt-5.4",
    "gpt-5.4-mini",
    "gpt-5.3-codex-spark",
];

fn openai_models(discovered: Vec<String>, current: &ModelSelection) -> Vec<String> {
    let mut models = if discovered.is_empty() {
        OPENAI_FALLBACK
            .iter()
            .map(|model| (*model).to_string())
            .collect::<Vec<_>>()
    } else {
        discovered
    };
    let mut seen = std::collections::HashSet::new();
    models.retain(|model| seen.insert(model.clone()));
    if current.provider == ProviderKind::OpenAiSubscription
        && valid_model_id(&current.model)
        && !models.contains(&current.model)
    {
        models.push(current.model.clone());
    }
    models
}

/// Returns a bounded, provider-grouped catalog. Remote discovery is best effort.
pub async fn model_catalog(current: &ModelSelection) -> Vec<ModelGroup> {
    match SelectableAdapter::new(current.provider, current.model.clone()) {
        Ok(adapter) => adapter.model_catalog(current).await,
        Err(_) => {
            model_catalog_with_openai(
                current,
                std::future::ready(DiscoveredModels::default()),
                &Default::default(),
                None,
                &Default::default(),
                None,
                None,
            )
            .await
        }
    }
}

// Resolve credentials through the same stores and endpoint restrictions as inference.
// Stored OAuth credentials count even when no API-key environment variable exists.
/// `native_openai` is false when a subscription proxy replaces the native
/// login, which then need not be read from the credential store.
struct AvailableCatalogCredentials {
    providers: Vec<ProviderKind>,
    anthropic_key: Option<zeroize::Zeroizing<String>>,
    gemini_key: Option<zeroize::Zeroizing<String>>,
}

fn available_catalog_credentials(
    storage: &crate::credentials::CredentialStorage,
    openrouter_api_key: Option<&OpenRouterApiKey>,
    native_openai: bool,
    env: impl Fn(&str) -> Result<String, std::env::VarError>,
) -> AvailableCatalogCredentials {
    let mut providers = Vec::new();
    if native_openai && super::openai_auth::has_credentials(storage).unwrap_or(false) {
        providers.push(ProviderKind::OpenAiSubscription);
    }
    if openrouter_config_from_env("openrouter/auto".into(), storage, openrouter_api_key, env)
        .is_ok()
    {
        providers.push(ProviderKind::OpenRouter);
    }
    if speakeasy_auth::load(storage).ok().flatten().is_some() {
        providers.push(ProviderKind::Speakeasy);
    }
    let anthropic_key = super::anthropic_auth::credentials(storage)
        .ok()
        .flatten()
        .map(|credentials| zeroize::Zeroizing::new(credentials.api_key().to_owned()));
    if anthropic_key.is_some() {
        providers.push(ProviderKind::Anthropic);
    }
    let gemini_key = super::gemini_auth::credentials(storage)
        .ok()
        .flatten()
        .map(|credentials| zeroize::Zeroizing::new(credentials.api_key().to_owned()));
    if gemini_key.is_some() {
        providers.push(ProviderKind::Gemini);
    }
    AvailableCatalogCredentials {
        providers,
        anthropic_key,
        gemini_key,
    }
}

fn available_catalog_providers(
    storage: &crate::credentials::CredentialStorage,
    openrouter_api_key: Option<&OpenRouterApiKey>,
    native_openai: bool,
    env: impl Fn(&str) -> Result<String, std::env::VarError>,
) -> Vec<ProviderKind> {
    available_catalog_credentials(storage, openrouter_api_key, native_openai, env).providers
}

async fn model_catalog_with_openai(
    current: &ModelSelection,
    openai_catalog: impl std::future::Future<Output = DiscoveredModels>,
    storage: &crate::credentials::CredentialStorage,
    openrouter_api_key: Option<&OpenRouterApiKey>,
    inference: &super::inference::Instances,
    gemini_non_thinking: Option<&Arc<Mutex<GeminiThinkingCache>>>,
    openrouter_cache: Option<&OpenRouterCatalogCache>,
) -> Vec<ModelGroup> {
    let resolved = available_catalog_credentials(
        storage,
        openrouter_api_key,
        inference.get(ProviderKind::OpenAiSubscription).is_none(),
        |name| std::env::var(name),
    );
    let mut available: Vec<_> = resolved
        .providers
        .into_iter()
        .filter(|provider| inference.get(*provider).is_none())
        .collect();
    let anthropic_key = available
        .contains(&ProviderKind::Anthropic)
        .then_some(resolved.anthropic_key)
        .flatten();
    let gemini_key = available
        .contains(&ProviderKind::Gemini)
        .then_some(resolved.gemini_key)
        .flatten();
    // A subscription proxy lists its models like chatgpt.com does.
    if inference.get(ProviderKind::OpenAiSubscription).is_some() {
        available.insert(0, ProviderKind::OpenAiSubscription);
    }
    let openrouter_available = available.contains(&ProviderKind::OpenRouter);
    let speakeasy_available = available.contains(&ProviderKind::Speakeasy);
    let openai_catalog = async {
        if available.contains(&ProviderKind::OpenAiSubscription) {
            openai_catalog.await
        } else {
            DiscoveredModels::default()
        }
    };
    let openrouter_url = openrouter_catalog_url();
    let public_url = OPENROUTER_MODELS_URL.to_string();
    let same_catalog = openrouter_url.as_deref() == Some(public_url.as_str());
    let openrouter_cache = openrouter_cache.cloned();
    let other_catalogs = async move {
        if !openrouter_available && !speakeasy_available {
            (DiscoveredModels::default(), DiscoveredModels::default())
        } else if same_catalog {
            let models = fetch_model_ids_cached(&public_url, openrouter_cache.as_ref())
                .await
                .unwrap_or_else(|_| fallback_catalog());
            (models.clone(), models)
        } else {
            let openrouter_cache_a = openrouter_cache.clone();
            let openrouter_catalog = async {
                if !openrouter_available {
                    return DiscoveredModels::default();
                }
                match openrouter_url {
                    Some(url) => fetch_model_ids_cached(&url, openrouter_cache_a.as_ref())
                        .await
                        .unwrap_or_else(|_| fallback_catalog()),
                    None => fallback_catalog(),
                }
            };
            let speakeasy_catalog = async {
                if !speakeasy_available {
                    return DiscoveredModels::default();
                }
                fetch_model_ids_cached(&public_url, openrouter_cache.as_ref())
                    .await
                    .unwrap_or_else(|_| fallback_catalog())
            };
            futures_util::future::join(openrouter_catalog, speakeasy_catalog).await
        }
    };
    let ((discovered_openai, (openrouter, speakeasy)), (anthropic, gemini)) =
        futures_util::future::join(
            futures_util::future::join(openai_catalog, other_catalogs),
            futures_util::future::join(
                async {
                    match anthropic_key.as_deref() {
                        Some(key) => discover_anthropic_with_key(key).await,
                        None => Vec::new(),
                    }
                },
                async {
                    match gemini_key.as_deref() {
                        Some(key) => discover_gemini_with_key(key).await,
                        None => Vec::new(),
                    }
                },
            ),
        )
        .await;
    if let Some(vetoed) = gemini_non_thinking {
        record_gemini_thinking_list(vetoed, &gemini);
    }
    let openai_windows = discovered_openai.context_windows;
    let openrouter_windows = openrouter.context_windows;
    let speakeasy_windows = speakeasy.context_windows;
    let mut openrouter = openrouter.models;
    let mut speakeasy = speakeasy.models;
    let openai = openai_models(discovered_openai.models, current);
    let current_is_valid = valid_model_id(&current.model);
    if current_is_valid
        && current.provider == ProviderKind::OpenRouter
        && !openrouter.contains(&current.model)
    {
        openrouter.push(current.model.clone());
    }
    if current_is_valid
        && current.provider == ProviderKind::Speakeasy
        && !speakeasy.contains(&current.model)
    {
        speakeasy.push(current.model.clone());
    }
    openrouter.sort();
    openrouter.dedup();
    speakeasy.sort();
    speakeasy.dedup();
    vec![
        ModelGroup {
            provider: ProviderKind::OpenAiSubscription,
            models: openai,
            context_windows: openai_windows,
        },
        ModelGroup {
            provider: ProviderKind::OpenRouter,
            models: openrouter,
            context_windows: openrouter_windows,
        },
        ModelGroup {
            provider: ProviderKind::Speakeasy,
            models: speakeasy,
            context_windows: speakeasy_windows,
        },
        anthropic_model_group(current, anthropic),
        gemini_model_group(current, gemini),
    ]
    .into_iter()
    .filter(|group| available.contains(&group.provider))
    .collect()
}

fn project_anthropic_reasoning(mut request: TurnRequest) -> TurnRequest {
    // Project the outbound copy only. Foreign summaries lack the opaque proof
    // required to replay Anthropic thinking and must never be sent unsigned.
    let replayable = |part: &Part| match part {
        Part::Reasoning(reasoning) => {
            let key = if reasoning.redacted {
                "anthropic.redacted_data"
            } else {
                "anthropic.thinking_signature"
            };
            reasoning
                .metadata
                .get(key)
                .and_then(Value::as_str)
                .is_some_and(|value| !value.is_empty())
        }
        _ => true,
    };
    for item in &mut request.transcript {
        if !item.parts.iter().all(replayable) {
            Arc::make_mut(item).parts.retain(replayable);
        }
    }
    // The native encoder skips empty assistant items and merges adjacent users.
    request
}

fn anthropic_config(
    mut config: AnthropicConfig,
    effort: Option<ReasoningEffort>,
    metadata: Option<&super::anthropic_catalog::Model>,
    use_model_output_limit: bool,
) -> Result<AnthropicConfig, String> {
    if let Some(limit) = metadata
        .and_then(|model| model.max_tokens)
        .filter(|limit| *limit > 0)
    {
        // Thinking and tool inputs share the output budget. Use the catalog
        // ceiling unless the caller explicitly capped this request (e.g. titles).
        config.max_tokens = if use_model_output_limit {
            limit
        } else {
            config.max_tokens.min(limit)
        };
    }
    let Some(effort) = effort else {
        return Ok(config);
    };
    let unavailable = || {
        format!(
            "Cannot configure explicit reasoning effort for Anthropic model {:?} from discovered capabilities; select default reasoning effort or check model discovery credentials and connectivity",
            config.model
        )
    };
    let metadata = metadata.ok_or_else(unavailable)?;
    if !metadata.supports("/thinking/supported") {
        return Err(unavailable());
    }
    if metadata.supports("/thinking/types/adaptive/supported") {
        let (path, output) = match effort {
            ReasoningEffort::Low => ("/effort/low/supported", OutputEffort::Low),
            ReasoningEffort::Medium => ("/effort/medium/supported", OutputEffort::Medium),
            ReasoningEffort::High => ("/effort/high/supported", OutputEffort::High),
            ReasoningEffort::ProviderDefault | ReasoningEffort::Custom(_) => {
                return Err(unavailable());
            }
        };
        if !metadata.supports("/effort/supported") || !metadata.supports(path) {
            return Err(unavailable());
        }
        Ok(config
            .with_thinking(ThinkingConfig::Adaptive)
            .with_output_effort(output))
    } else if metadata.supports("/thinking/types/enabled/supported") {
        // Manual thinking requires a known output ceiling and at least 1024 tokens.
        let limit = metadata
            .max_tokens
            .filter(|limit| *limit > 1024)
            .ok_or_else(unavailable)?;
        let desired = match effort {
            ReasoningEffort::Low => 1024,
            ReasoningEffort::Medium => 4096,
            ReasoningEffort::High => 8192,
            ReasoningEffort::ProviderDefault | ReasoningEffort::Custom(_) => {
                return Err(unavailable());
            }
        };
        let budget_tokens = desired.min(limit - 1).min(config.max_tokens - 1);
        Ok(config.with_thinking(ThinkingConfig::Enabled { budget_tokens }))
    } else {
        Err(unavailable())
    }
}

fn anthropic_model_group(
    current: &ModelSelection,
    discovered: Vec<super::anthropic_catalog::Model>,
) -> ModelGroup {
    let context_windows = discovered
        .iter()
        .filter_map(|model| {
            model
                .context_window()
                .map(|limit| (model.id.clone(), limit))
        })
        .collect();
    let mut models: Vec<_> = discovered.into_iter().map(|model| model.id).collect();
    models.sort();
    models.dedup();
    if current.provider == ProviderKind::Anthropic
        && valid_model_id(&current.model)
        && !models.contains(&current.model)
    {
        models.push(current.model.clone());
    }
    ModelGroup {
        provider: ProviderKind::Anthropic,
        models,
        context_windows,
    }
}

async fn discover_anthropic(
    storage: &crate::credentials::CredentialStorage,
) -> Vec<super::anthropic_catalog::Model> {
    let Ok(Some(credentials)) = super::anthropic_auth::credentials(storage) else {
        return Vec::new();
    };
    discover_anthropic_with_key(credentials.api_key()).await
}

async fn discover_anthropic_with_key(api_key: &str) -> Vec<super::anthropic_catalog::Model> {
    let url = super::anthropic_catalog::MODELS_URL;
    let key = super::catalog_cache::cache_key(&[b"anthropic", url.as_bytes(), api_key.as_bytes()]);
    if let Some((cached, freshness)) =
        super::catalog_cache::load::<Vec<super::anthropic_catalog::Model>>(url, &key)
    {
        if freshness == super::catalog_cache::CacheFreshness::Stale {
            let api_key = api_key.to_owned();
            let key_owned = key.clone();
            spawn_coalesced_catalog_refresh(key, async move {
                if let Ok(models) = super::anthropic_catalog::discover(url, &api_key).await {
                    super::catalog_cache::store(url, &key_owned, &models);
                }
            });
        }
        return cached;
    }
    match super::anthropic_catalog::discover(url, api_key).await {
        Ok(models) => {
            super::catalog_cache::store(url, &key, &models);
            models
        }
        Err(_) => Vec::new(),
    }
}

fn record_gemini_thinking_list(
    cache: &Arc<Mutex<GeminiThinkingCache>>,
    models: &[super::gemini_catalog::Model],
) {
    if let Ok(mut guard) = cache.lock() {
        for model in models {
            if let Some(thinking) = model.thinking {
                guard.list.insert(model.id().to_ascii_lowercase(), thinking);
            }
        }
    }
}

fn record_gemini_thinking_detail(
    cache: &Arc<Mutex<GeminiThinkingCache>>,
    model: &super::gemini_catalog::Model,
) {
    if let Some(thinking) = model.thinking
        && let Ok(mut guard) = cache.lock()
    {
        guard
            .detail
            .insert(model.id().to_ascii_lowercase(), thinking);
    }
}

fn is_gemini_thinking_vetoed(cache: &Arc<Mutex<GeminiThinkingCache>>, model: &str) -> bool {
    let normalized = model
        .trim()
        .strip_prefix("models/")
        .unwrap_or(model.trim())
        .to_ascii_lowercase();
    cache.lock().is_ok_and(|guard| {
        if let Some(&thinking) = guard.detail.get(&normalized) {
            !thinking
        } else {
            guard.list.get(&normalized) == Some(&false)
        }
    })
}

fn gemini_major_version(model: &str) -> Option<u32> {
    let normalized = model
        .trim()
        .strip_prefix("models/")
        .unwrap_or(model.trim())
        .to_ascii_lowercase();
    let rest = normalized.strip_prefix("gemini-")?;
    let major = rest.split(['.', '-']).next()?;
    major.parse::<u32>().ok()
}

fn gemini_is_non_thinking_modality(normalized: &str) -> bool {
    normalized.contains("-image")
        || normalized.contains("-tts")
        || normalized.contains("-audio")
        || normalized.contains("embedding")
        || normalized.contains("imagen")
        || normalized.contains("veo")
        || normalized.contains("lyria")
}

fn gemini_supports_native_tool_images(model: &str) -> bool {
    let normalized = model
        .trim()
        .strip_prefix("models/")
        .unwrap_or(model.trim())
        .to_ascii_lowercase();
    !gemini_is_non_thinking_modality(&normalized)
        && gemini_major_version(&normalized).is_some_and(|major| major >= 3)
}

fn gemini_thinking_for_model(
    model: &str,
    effort: ReasoningEffort,
) -> Result<GeminiThinkingConfig, String> {
    let normalized = model
        .trim()
        .strip_prefix("models/")
        .unwrap_or(model.trim())
        .to_ascii_lowercase();
    if normalized == "gemini-3.1-flash-image" || normalized.starts_with("gemini-3.1-flash-image-") {
        return match effort {
            ReasoningEffort::High => Ok(GeminiThinkingConfig::level(GeminiThinkingLevel::High)),
            _ => Err(format!(
                "Cannot configure {} reasoning effort for Gemini model {model:?}; select high or default reasoning effort",
                effort.as_str()
            )),
        };
    }
    if gemini_is_non_thinking_modality(&normalized) {
        return Err(format!(
            "Cannot configure explicit reasoning effort for Gemini model {model:?}; select default reasoning effort"
        ));
    }
    if normalized.starts_with("gemini-2.5-") {
        let budget = match effort {
            ReasoningEffort::Low => 1024,
            ReasoningEffort::Medium => 4096,
            ReasoningEffort::High => 8192,
            ReasoningEffort::ProviderDefault | ReasoningEffort::Custom(_) => {
                return Err("unsupported Gemini effort".into());
            }
        };
        return Ok(GeminiThinkingConfig::budget(budget));
    }
    if gemini_major_version(&normalized).is_some_and(|major| major >= 3) {
        let is_gemini_3_pro = normalized == "gemini-3-pro"
            || normalized.starts_with("gemini-3-pro-")
            || normalized.starts_with("gemini-3.0-pro");
        if is_gemini_3_pro && effort == ReasoningEffort::Medium {
            return Err(format!(
                "Cannot configure medium reasoning effort for Gemini model {model:?}; select low, high, or default reasoning effort"
            ));
        }
        let level = match effort {
            ReasoningEffort::Low => GeminiThinkingLevel::Low,
            ReasoningEffort::Medium => GeminiThinkingLevel::Medium,
            ReasoningEffort::High => GeminiThinkingLevel::High,
            ReasoningEffort::ProviderDefault | ReasoningEffort::Custom(_) => {
                return Err("unsupported Gemini effort".into());
            }
        };
        return Ok(GeminiThinkingConfig::level(level));
    }
    Err(format!(
        "Cannot configure explicit reasoning effort for Gemini model {model:?}; select default reasoning effort"
    ))
}

fn gemini_config(
    config: GeminiConfig,
    effort: Option<ReasoningEffort>,
    metadata: Option<&super::gemini_catalog::Model>,
    cached_non_thinking: bool,
) -> Result<GeminiConfig, String> {
    let Some(effort) = effort else {
        return Ok(config);
    };
    let thinking_vetoed = match metadata.and_then(|model| model.thinking) {
        Some(false) => true,
        Some(true) => false,
        None => cached_non_thinking,
    };
    if thinking_vetoed {
        return Err(format!(
            "Cannot configure explicit reasoning effort for Gemini model {:?} because discovered metadata indicates thinking is not supported; select default reasoning effort",
            config.model
        ));
    }
    let thinking = gemini_thinking_for_model(&config.model, effort)?;
    Ok(config.with_thinking(thinking))
}

fn gemini_model_group(
    current: &ModelSelection,
    discovered: Vec<super::gemini_catalog::Model>,
) -> ModelGroup {
    let generative: Vec<_> = discovered
        .into_iter()
        .filter(super::gemini_catalog::Model::supports_generate_content)
        .collect();
    let mut context_windows: std::collections::HashMap<String, u64> = generative
        .iter()
        .filter_map(|model| {
            model
                .context_window()
                .map(|limit| (model.id().to_owned(), limit))
        })
        .collect();
    let mut models: Vec<_> = generative
        .into_iter()
        .map(|model| model.id().to_owned())
        .collect();
    models.sort();
    models.dedup();
    if current.provider == ProviderKind::Gemini
        && valid_model_id(&current.model)
        && !models.contains(&current.model)
    {
        let normalized = current
            .model
            .strip_prefix("models/")
            .unwrap_or(&current.model);
        if let Some(&limit) = context_windows.get(normalized) {
            context_windows.insert(current.model.clone(), limit);
        }
        models.push(current.model.clone());
    }
    ModelGroup {
        provider: ProviderKind::Gemini,
        models,
        context_windows,
    }
}

async fn discover_gemini(
    storage: &crate::credentials::CredentialStorage,
) -> Vec<super::gemini_catalog::Model> {
    let Ok(Some(credentials)) = super::gemini_auth::credentials(storage) else {
        return Vec::new();
    };
    discover_gemini_with_key(credentials.api_key()).await
}

async fn discover_gemini_with_key(api_key: &str) -> Vec<super::gemini_catalog::Model> {
    let url = super::gemini_catalog::MODELS_URL;
    let key = super::catalog_cache::cache_key(&[b"gemini", url.as_bytes(), api_key.as_bytes()]);
    if let Some((cached, freshness)) =
        super::catalog_cache::load::<Vec<super::gemini_catalog::Model>>(url, &key)
    {
        if freshness == super::catalog_cache::CacheFreshness::Stale {
            let api_key = api_key.to_owned();
            let key_owned = key.clone();
            spawn_coalesced_catalog_refresh(key, async move {
                if let Ok(models) = super::gemini_catalog::discover(url, &api_key).await {
                    super::catalog_cache::store(url, &key_owned, &models);
                }
            });
        }
        return cached;
    }
    match super::gemini_catalog::discover(url, api_key).await {
        Ok(models) => {
            super::catalog_cache::store(url, &key, &models);
            models
        }
        Err(_) => Vec::new(),
    }
}

fn openrouter_fallback() -> Vec<String> {
    OPENROUTER_FALLBACK
        .iter()
        .map(|model| (*model).to_string())
        .collect()
}

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct DiscoveredModels {
    models: Vec<String>,
    context_windows: std::collections::HashMap<String, u64>,
    hidden_models: std::collections::HashSet<String>,
}

fn listed(discovered: &DiscoveredModels, model: &str) -> bool {
    discovered.models.is_empty()
        || discovered.models.iter().any(|listed| listed == model)
        || discovered.hidden_models.contains(model)
}

fn catalog_lists_model(catalog: &super::chatgpt::SubscriptionModelCatalog, model: &str) -> bool {
    catalog.visible_models().is_empty()
        || catalog
            .visible_models()
            .iter()
            .any(|listed| listed == model)
        || catalog.known_models().contains(model)
}

fn fallback_catalog() -> DiscoveredModels {
    DiscoveredModels {
        models: openrouter_fallback(),
        ..Default::default()
    }
}

async fn fetch_model_ids_cached(
    url: &str,
    memory_cache: Option<&OpenRouterCatalogCache>,
) -> Result<DiscoveredModels, String> {
    fetch_model_ids_with_provenance_cached(url, memory_cache)
        .await
        .map(|(models, _)| models)
}

async fn fetch_model_ids_with_provenance_cached(
    url: &str,
    memory_cache: Option<&OpenRouterCatalogCache>,
) -> Result<(DiscoveredModels, bool), String> {
    // Unit tests must see one deterministic catalog, never the live public listing.
    if cfg!(test) {
        return Err("model catalog discovery is disabled in unit tests".into());
    }
    if let Some(cache) = memory_cache
        && let Some(cached) = cache.get(url)
    {
        // Keep `from_cache = true` so callers like `can_restore` confirm omissions live.
        return Ok(((*cached).clone(), true));
    }
    let key = super::catalog_cache::cache_key(&[b"openrouter", url.as_bytes()]);
    if let Some((cached, freshness)) = super::catalog_cache::load::<DiscoveredModels>(url, &key) {
        if freshness == super::catalog_cache::CacheFreshness::Stale {
            let url_owned = url.to_owned();
            let key_owned = key.clone();
            let cache_owned = memory_cache.cloned();
            spawn_coalesced_catalog_refresh(key, async move {
                let generation = cache_owned
                    .as_ref()
                    .map(OpenRouterCatalogCache::begin_live_fetch);
                if let Ok(models) = fetch_model_ids_live(&url_owned).await {
                    super::catalog_cache::store(&url_owned, &key_owned, &models);
                    if let (Some(cache), Some(generation)) = (cache_owned, generation) {
                        cache.store_live(&url_owned, models, generation);
                    }
                }
            });
        }
        return Ok((cached, true));
    }
    let generation = memory_cache.map(OpenRouterCatalogCache::begin_live_fetch);
    let models = fetch_model_ids_live(url).await?;
    super::catalog_cache::store(url, &key, &models);
    if let (Some(cache), Some(generation)) = (memory_cache, generation) {
        cache.store_live(url, models.clone(), generation);
    }
    Ok((models, false))
}

async fn fetch_model_ids_live(url: &str) -> Result<DiscoveredModels, String> {
    let client = shared_openrouter_discovery_client()?;
    let response = client
        .get(url)
        .send()
        .await
        .map_err(|_| "model catalog transport failed".to_string())?;
    read_model_catalog(response).await
}

async fn read_model_catalog(response: reqwest::Response) -> Result<DiscoveredModels, String> {
    if !response.status().is_success() {
        return Err(format!("model catalog returned {}", response.status()));
    }
    // Reqwest decodes the response as it streams; cap what we pass to JSON.
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| "model catalog body failed".to_string())?;
        if body.len().saturating_add(chunk.len()) > MAX_MODELS_BYTES {
            return Err("model catalog exceeds 2 MiB".into());
        }
        body.extend_from_slice(&chunk);
    }
    parse_discovered_models_bytes(&body)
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
    #[test]
    fn anthropic_output_limit_respects_explicit_caps_and_discovery_fallback() {
        use super::{AnthropicConfig, anthropic_config};
        for (advertised, cap, expected) in [
            (Some(128_000), None, 128_000),
            (Some(128_000), Some(16_384), 16_384),
            (Some(128_000), Some(64), 64),
            (Some(8192), Some(16_384), 8192),
            (Some(0), None, 16_384),
            (None, None, 16_384),
        ] {
            let model = super::super::anthropic_catalog::Model {
                id: "custom".into(),
                max_input_tokens: Some(1_000_000),
                max_tokens: advertised,
                capabilities: Default::default(),
            };
            let config = AnthropicConfig::new("test", "custom", cap.unwrap_or(16_384)).unwrap();
            let resolved = anthropic_config(config, None, Some(&model), cap.is_none()).unwrap();
            assert_eq!(resolved.max_tokens, expected);
        }
    }

    #[test]
    fn anthropic_reasoning_uses_capabilities_not_names() {
        use super::{AnthropicConfig, ReasoningEffort, ThinkingConfig, anthropic_config};
        let config = || AnthropicConfig::new("test", "completely-custom", 16384).unwrap();
        assert!(
            anthropic_config(config(), None, None, true)
                .unwrap()
                .thinking
                .is_none()
        );
        assert!(
            anthropic_config(config(), Some(ReasoningEffort::High), None, true)
                .unwrap_err()
                .contains("default reasoning")
        );
        let mut model: super::super::anthropic_catalog::Model = serde_json::from_value(serde_json::json!({
            "id":"completely-custom", "max_input_tokens":77777,"max_tokens":2048,
            "capabilities":{"thinking":{"supported":true,"types":{"enabled":{"supported":true}}}}
        })).unwrap();
        let modes = crate::ExecutionModes {
            ultra: true,
            persistent: true,
        };
        let fallback = super::mode_config(modes, None, |effort| {
            anthropic_config(config(), effort, None, true)
        })
        .unwrap();
        assert!(fallback.thinking.is_none());
        let manual = super::mode_config(modes, None, |effort| {
            anthropic_config(config(), effort, Some(&model), true)
        })
        .unwrap();
        let provider_default =
            super::mode_config(modes, Some(ReasoningEffort::ProviderDefault), |effort| {
                anthropic_config(config(), effort, Some(&model), true)
            })
            .unwrap();
        assert!(provider_default.thinking.is_none());
        assert!(provider_default.output_effort.is_none());
        assert_eq!(manual.max_tokens, 2048);
        assert!(matches!(
            manual.thinking,
            Some(ThinkingConfig::Enabled {
                budget_tokens: 2047
            })
        ));
        model.max_tokens = Some(1024);
        assert!(
            anthropic_config(config(), Some(ReasoningEffort::Low), Some(&model), true).is_err()
        );
        model.max_tokens = None;
        assert!(
            anthropic_config(config(), Some(ReasoningEffort::Low), Some(&model), true).is_err()
        );
        model.capabilities = serde_json::json!({"thinking":{"supported":true,"types":{"adaptive":{"supported":true}}},
            "effort":{"supported":true,"low":{"supported":true},"medium":{"supported":true},"high":{"supported":false}}});
        for effort in [ReasoningEffort::Low, ReasoningEffort::Medium] {
            let adaptive = anthropic_config(config(), Some(effort), Some(&model), true).unwrap();
            assert!(matches!(adaptive.thinking, Some(ThinkingConfig::Adaptive)));
            assert!(adaptive.output_effort.is_some());
            assert_eq!(adaptive.max_tokens, 16384);
        }
        assert!(
            anthropic_config(config(), Some(ReasoningEffort::High), Some(&model), true).is_err()
        );
        let selection =
            super::ModelSelection::new(super::ProviderKind::Anthropic, "another-custom");
        let group = super::anthropic_model_group(&selection, vec![model]);
        assert_eq!(group.context_windows["completely-custom"], 77777);
        assert!(group.models.contains(&selection.model));
        assert!(!group.context_windows.contains_key(&selection.model));
    }

    #[test]
    fn anthropic_selection_catalog_and_authentication() {
        let selection = super::ModelSelection::from_id("anthropic:claude-sonnet-4-6").unwrap();
        assert_eq!(selection.provider, super::ProviderKind::Anthropic);
        assert_eq!(selection.id(), "anthropic:claude-sonnet-4-6");
        assert_eq!(
            super::authentication_method_id("anthropic_auth_required: missing key"),
            Some("anthropic")
        );
        let group = super::anthropic_model_group(&selection, Vec::new());
        assert!(group.models.contains(&selection.model));
        assert_eq!(group.models, vec![selection.model.clone()]);
        assert!(group.context_windows.is_empty());
        let custom = super::ModelSelection::new(super::ProviderKind::Anthropic, "claude-future");
        let group = super::anthropic_model_group(&custom, Vec::new());
        assert!(group.models.contains(&custom.model));
        assert!(!group.context_windows.contains_key(&custom.model));
        assert_eq!(
            serde_json::from_str::<super::ProviderKind>("\"anthropic\"").unwrap(),
            super::ProviderKind::Anthropic
        );
        assert_eq!(
            super::ProviderKind::default(),
            super::ProviderKind::OpenAiSubscription
        );
    }

    #[test]
    fn gemini_selection_catalog_reasoning_and_authentication() {
        use super::{
            GeminiConfig, GeminiThinkingConfig, GeminiThinkingLevel, ReasoningEffort, gemini_config,
        };

        let selection = super::ModelSelection::from_id("gemini:gemini-2.5-pro").unwrap();
        assert_eq!(selection.provider, super::ProviderKind::Gemini);
        assert_eq!(selection.id(), "gemini:gemini-2.5-pro");
        assert_eq!(
            super::authentication_method_id("gemini_auth_required: missing key"),
            Some("gemini")
        );
        assert_eq!(
            serde_json::from_str::<super::ProviderKind>("\"gemini\"").unwrap(),
            super::ProviderKind::Gemini
        );

        let model: super::super::gemini_catalog::Model =
            serde_json::from_value(serde_json::json!({
                "name": "models/gemini-2.5-pro",
                "inputTokenLimit": 1048576,
                "outputTokenLimit": 65536,
                "supportedGenerationMethods": ["generateContent"],
                "thinking": true
            }))
            .unwrap();
        let group = super::gemini_model_group(&selection, vec![model.clone()]);
        assert_eq!(group.context_windows["gemini-2.5-pro"], 1048576);
        assert_eq!(group.models, vec!["gemini-2.5-pro"]);

        let custom = super::ModelSelection::new(super::ProviderKind::Gemini, "gemini-future");
        let group = super::gemini_model_group(&custom, vec![model.clone()]);
        assert!(group.models.contains(&custom.model));
        assert!(!group.context_windows.contains_key(&custom.model));

        // Prefixed Gemini selections retain the normalized model's discovered context window.
        let prefixed =
            super::ModelSelection::new(super::ProviderKind::Gemini, "models/gemini-2.5-pro");
        let group = super::gemini_model_group(&prefixed, vec![model.clone()]);
        assert_eq!(group.context_windows.get(&prefixed.model), Some(&1048576));

        // Non-generative models are excluded from the picker group.
        let embedding: super::super::gemini_catalog::Model =
            serde_json::from_value(serde_json::json!({
                "name": "models/text-embedding-004",
                "inputTokenLimit": 2048,
                "supportedGenerationMethods": ["embedContent"]
            }))
            .unwrap();
        let group = super::gemini_model_group(&selection, vec![model.clone(), embedding]);
        assert_eq!(group.models, vec!["gemini-2.5-pro"]);

        // Gemini 3.1 Flash Image accepts High reasoning while rejecting Low/Medium.
        let flash_image = "gemini-3.1-flash-image";
        assert_eq!(
            super::gemini_thinking_for_model(flash_image, ReasoningEffort::High).unwrap(),
            GeminiThinkingConfig::level(GeminiThinkingLevel::High)
        );
        assert!(super::gemini_thinking_for_model(flash_image, ReasoningEffort::Medium).is_err());
        assert!(super::gemini_thinking_for_model(flash_image, ReasoningEffort::Low).is_err());

        // Default effort leaves thinking unset.
        let base_25 = GeminiConfig::new("test", "gemini-2.5-pro").unwrap();
        assert!(
            gemini_config(base_25.clone(), None, Some(&model), false)
                .unwrap()
                .thinking
                .is_none()
        );

        // Gemini 2.5 maps explicit effort to token budgets.
        let high_25 = gemini_config(
            base_25.clone(),
            Some(ReasoningEffort::High),
            Some(&model),
            false,
        )
        .unwrap();
        assert_eq!(high_25.thinking, Some(GeminiThinkingConfig::budget(8192)));
        let modes = crate::ExecutionModes {
            ultra: true,
            persistent: false,
        };
        let configure = |effort| gemini_config(base_25.clone(), effort, Some(&model), false);
        assert_eq!(
            super::mode_config(modes, None, configure).unwrap().thinking,
            high_25.thinking
        );
        assert_eq!(
            super::mode_config(
                modes,
                ReasoningEffort::from_id("default").unwrap(),
                configure
            )
            .unwrap()
            .thinking,
            None
        );
        assert_eq!(
            super::mode_config(modes, Some(ReasoningEffort::Low), configure)
                .unwrap()
                .thinking,
            Some(GeminiThinkingConfig::budget(1024))
        );

        // Gemini 3+ maps explicit effort to thinking levels, rejecting medium on gemini-3-pro.
        let base_3_pro = GeminiConfig::new("test", "gemini-3-pro-preview").unwrap();
        assert!(
            gemini_config(
                base_3_pro.clone(),
                Some(ReasoningEffort::Medium),
                None,
                false
            )
            .unwrap_err()
            .contains("low, high, or default")
        );
        assert_eq!(
            gemini_config(base_3_pro, Some(ReasoningEffort::High), None, false)
                .unwrap()
                .thinking,
            Some(GeminiThinkingConfig::level(GeminiThinkingLevel::High))
        );
        let base_3_flash = GeminiConfig::new("test", "gemini-3-flash").unwrap();
        assert_eq!(
            gemini_config(base_3_flash, Some(ReasoningEffort::Medium), None, false)
                .unwrap()
                .thinking,
            Some(GeminiThinkingConfig::level(GeminiThinkingLevel::Medium))
        );

        // Legacy, image/tts/audio, or unrecognized Gemini models reject explicit effort.
        for unsupported in [
            "gemini-2.0-flash",
            "gemini-2.5-flash-image",
            "gemini-2.5-flash-preview-tts",
            "gemini-3-pro-image-preview",
        ] {
            let cfg = GeminiConfig::new("test", unsupported).unwrap();
            assert!(
                gemini_config(cfg, Some(ReasoningEffort::High), None, false)
                    .unwrap_err()
                    .contains("default reasoning"),
                "expected {unsupported} to reject explicit reasoning effort"
            );
        }

        // Constructor rejects incompatible model/effort before SelectableAdapter persists it.
        let dir = tempfile::tempdir().unwrap();
        let storage = crate::credentials::CredentialStorage::Filesystem(dir.path().into());
        storage
            .entry("gemini", "default")
            .save(br#"{"api_key":"test-gemini-key"}"#)
            .unwrap();
        let selectable = super::SelectableAdapter::new_with_credentials(
            super::ProviderKind::Gemini,
            "gemini-3-pro-preview",
            storage,
        )
        .unwrap();
        let initial_rev = selectable.selection_revision().unwrap();
        assert!(
            selectable
                .select_reasoning_effort(Some(ReasoningEffort::Medium))
                .is_err()
        );
        assert_eq!(selectable.reasoning_effort().unwrap(), None);
        assert_eq!(selectable.selection_revision().unwrap(), initial_rev);

        // Native multimodal tool-result images require Gemini 3 or later.
        assert!(!super::gemini_supports_native_tool_images("gemini-2.5-pro"));
        assert!(!super::gemini_supports_native_tool_images(
            "gemini-2.0-flash"
        ));
        assert!(super::gemini_supports_native_tool_images(
            "gemini-3-pro-preview"
        ));
        assert!(super::gemini_supports_native_tool_images(
            "models/gemini-3.5-flash"
        ));

        // Explicit effort is rejected when metadata or a cached veto reports thinking is unsupported,
        // but fresh positive detail supersedes a stale cached veto.
        let mut non_thinking = model.clone();
        non_thinking.thinking = Some(false);
        assert!(
            gemini_config(
                base_25.clone(),
                Some(ReasoningEffort::Low),
                Some(&non_thinking),
                false
            )
            .unwrap_err()
            .contains("default reasoning")
        );
        assert!(
            gemini_config(base_25.clone(), Some(ReasoningEffort::Low), None, true)
                .unwrap_err()
                .contains("default reasoning")
        );
        let mut positive_thinking = model;
        positive_thinking.thinking = Some(true);
        assert!(
            gemini_config(
                base_25,
                Some(ReasoningEffort::High),
                Some(&positive_thinking),
                true
            )
            .is_ok()
        );

        // Direct detail thinking evidence takes precedence over bulk list discovery.
        let cache =
            std::sync::Arc::new(std::sync::Mutex::new(super::GeminiThinkingCache::default()));
        super::record_gemini_thinking_detail(&cache, &positive_thinking);
        super::record_gemini_thinking_list(&cache, std::slice::from_ref(&non_thinking));
        assert!(!super::is_gemini_thinking_vetoed(&cache, "gemini-2.5-pro"));
        super::record_gemini_thinking_detail(&cache, &non_thinking);
        super::record_gemini_thinking_list(&cache, std::slice::from_ref(&positive_thinking));
        assert!(super::is_gemini_thinking_vetoed(&cache, "gemini-2.5-pro"));

        // Explicit select after a passive fallback persists both the new model and retained effort.
        let root = tempfile::tempdir().unwrap();
        let open = |resume| {
            let initial = if resume {
                vec![]
            } else {
                vec![Item::text(ItemKind::System, "system")]
            };
            crate::session::open(root.path(), "fallback-switch", resume, false, initial).unwrap()
        };
        let opened = open(false);
        opened
            .observer
            .set_model_and_reasoning_effort("gemini:gemini-2.5-pro", Some(ReasoningEffort::Medium))
            .unwrap();
        let fallback_adapter =
            super::SelectableAdapter::new_with_credentials_effort_and_openrouter_key(
                super::ProviderKind::Gemini,
                "gemini-3-pro-preview",
                crate::credentials::CredentialStorage::Memory,
                None,
                Some(super::OpenRouterApiKey::new("test-key")),
            )
            .unwrap()
            .with_session_observer(opened.observer, false)
            .unwrap();
        fallback_adapter
            .select(super::ModelSelection::new(
                super::ProviderKind::OpenRouter,
                "test/model",
            ))
            .unwrap();
        drop(fallback_adapter);
        let reopened = open(true);
        assert_eq!(reopened.model.as_deref(), Some("openrouter:test/model"));
        assert_eq!(reopened.reasoning_effort, Some(None));
    }

    fn parse_discovered_models(
        value: &serde_json::Value,
    ) -> Result<super::DiscoveredModels, String> {
        let bytes = serde_json::to_vec(value).unwrap();
        super::parse_discovered_models_bytes(&bytes)
    }

    fn parse_context_window(value: &serde_json::Value, model: &str) -> Option<u64> {
        let bytes = serde_json::to_vec(value).unwrap();
        let payload: super::OpenRouterCatalogPayload = serde_json::from_slice(&bytes).ok()?;
        let Some(super::OpenRouterDataField::Entries(entries)) = payload.data else {
            return None;
        };
        entries.iter().find_map(|entry| {
            (entry.id_str() == Some(model))
                .then(|| entry.context_window())
                .flatten()
        })
    }

    #[test]
    fn model_switch_catalog_retains_only_reported_positive_windows() {
        let catalog = parse_discovered_models(&serde_json::json!({"data": [
            {"id": "known", "context_length": 200000},
            {"id": "unknown"}, {"id": "zero", "context_length": 0},
            {"id": "bad model", "context_length": 100}
        ]}))
        .unwrap();
        assert_eq!(catalog.models, ["known", "unknown", "zero"]);
        assert_eq!(catalog.context_windows.len(), 1);
        assert_eq!(catalog.context_windows["known"], 200000);
        assert!(super::fallback_catalog().context_windows.is_empty());
    }

    use std::{
        collections::BTreeMap,
        io::{Read, Write},
        net::TcpListener,
        sync::{Arc, Mutex},
    };

    use agentkit_core::{
        DataRef, Delta, FinishReason, Item, ItemKind, MediaPart, MetadataMap, Modality, Part,
        PartId, PartKind, SessionId, TokenUsage, ToolCallId, ToolOutput, ToolResultPart, TurnId,
        Usage,
    };
    use agentkit_loop::{
        LoopError, ModelAdapter, ModelSession, ModelTurnEvent, ModelTurnResult, SessionConfig,
        TurnRequest,
    };
    use agentkit_provider_openrouter::{
        OpenRouterAdapter, OpenRouterConfig, ReasoningEffort as OpenRouterReasoningEffort,
    };
    use serde_json::json;

    use crate::credentials::CredentialStorage;

    use super::{
        KitAdapter, KitSession, ModelSelection, OPENAI_FALLBACK,
        OPENAI_MODEL_SYSTEM_PROMPT_ADDENDUM, OPENROUTER_MODELS_URL, OpenRouterApiKey,
        OpenRouterKitSession, OpenRouterProvider, ProviderKind, ReasoningEffort, SelectableAdapter,
        SelectableSession, SessionSelection, SpeakeasyKitAdapter, SpeakeasyProvider,
        apply_model_system_prompt, apply_openrouter_reasoning_effort, catalog_models_url,
        expose_background_call_ids, gram_chat_id, models_url, needs_openai_system_prompt_addendum,
        openai_models, openrouter_config_from_env, rewrite_openrouter_event,
        rewrite_openrouter_media, stamp_context_window,
    };

    #[test]
    fn catalog_efforts_are_bounded_and_require_advertisement() {
        for invalid in [
            "",
            "wire:high",
            "a b",
            "a\0",
            "persistent",
            "ultra",
            &"a".repeat(65),
        ] {
            assert!(ReasoningEffort::from_id(invalid).is_err());
        }
        for selector in ["auto", "default"] {
            let literal = ReasoningEffort::from_wire(selector).unwrap();
            assert_eq!(literal.wire_id(), selector);
            assert_eq!(
                ReasoningEffort::from_id(literal.as_str()).unwrap(),
                Some(literal)
            );
            assert_ne!(ReasoningEffort::from_id(selector).unwrap(), Some(literal));
        }
        let custom = ReasoningEffort::from_id("xhigh").unwrap().unwrap();
        assert_eq!(custom.as_str(), "xhigh");
        for provider in [ProviderKind::OpenAiSubscription, ProviderKind::OpenRouter] {
            let adapter = SelectableAdapter::new(provider, "test").unwrap();
            assert!(!adapter.reasoning_efforts().contains(&custom));
            assert!(adapter.select_reasoning_effort(Some(custom)).is_err());
            assert_eq!(adapter.reasoning_effort().unwrap(), None);
        }
    }

    #[test]
    fn openrouter_reasoning_effort_preserves_default_and_maps_explicit_value() {
        let mut config = OpenRouterConfig::new("test-key", "test/model");
        config.reasoning_effort = Some(OpenRouterReasoningEffort::Custom("env-default".into()));

        apply_openrouter_reasoning_effort(&mut config, None).unwrap();
        assert_eq!(
            config.reasoning_effort,
            Some(OpenRouterReasoningEffort::Custom("env-default".into()))
        );

        apply_openrouter_reasoning_effort(&mut config, Some(ReasoningEffort::High)).unwrap();
        assert_eq!(
            config.reasoning_effort,
            Some(OpenRouterReasoningEffort::High)
        );
    }

    async fn assert_openrouter_bearer(config: &OpenRouterConfig, expected: &str) {
        let attempt = config.authentication.authenticate(None).await.unwrap();
        assert_eq!(
            attempt.headers()["authorization"].to_str().unwrap(),
            format!("Bearer {expected}"),
        );
    }

    #[tokio::test]
    async fn openrouter_key_source_controls_custom_base_url_access() {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        crate::provider::store_openrouter_test_credentials(&storage);

        let config = openrouter_config_from_env("selected/model".into(), &storage, None, |_| {
            Err(std::env::VarError::NotPresent)
        })
        .unwrap();
        assert_openrouter_bearer(&config, "test-openrouter-key").await;
        assert_eq!(config.model, "selected/model");

        let canonical_base_url = OpenRouterConfig::new("", "").base_url;
        let optional = BTreeMap::from([
            ("OPENROUTER_API_KEY", ""),
            ("OPENROUTER_MODEL", "ignored/env-model"),
            ("OPENROUTER_APP_NAME", "env-app"),
            ("OPENROUTER_SITE_URL", "https://example.com"),
            ("OPENROUTER_MAX_COMPLETION_TOKENS", "1234"),
            ("OPENROUTER_TEMPERATURE", "0.25"),
            ("OPENROUTER_REASONING_EFFORT", "provider-tier"),
        ]);
        let config = openrouter_config_from_env("selected/model".into(), &storage, None, |name| {
            if name == "OPENROUTER_BASE_URL" {
                return Ok(format!("{canonical_base_url}/"));
            }
            optional
                .get(name)
                .map(|value| (*value).to_string())
                .ok_or(std::env::VarError::NotPresent)
        })
        .unwrap();

        assert_openrouter_bearer(&config, "test-openrouter-key").await;
        assert_eq!(config.model, "selected/model");
        assert_eq!(config.base_url, format!("{canonical_base_url}/"));
        assert_eq!(config.app_name.as_deref(), Some("env-app"));
        assert_eq!(config.site_url.as_deref(), Some("https://example.com"));
        assert_eq!(config.max_completion_tokens, Some(1234));
        assert_eq!(config.temperature, Some(0.25));
        assert_eq!(
            config.reasoning_effort,
            Some(OpenRouterReasoningEffort::Custom("provider-tier".into()))
        );

        let error =
            openrouter_config_from_env(
                "selected/model".into(),
                &storage,
                None,
                |name| match name {
                    "OPENROUTER_BASE_URL" => Ok("https://example.com/v1".into()),
                    _ => Err(std::env::VarError::NotPresent),
                },
            )
            .unwrap_err();
        assert!(error.contains("stored OpenRouter credentials"), "{error}");
        assert!(error.contains("OPENROUTER_API_KEY"), "{error}");

        let config =
            openrouter_config_from_env(
                "selected/model".into(),
                &storage,
                None,
                |name| match name {
                    "OPENROUTER_API_KEY" => Ok("environment-key".into()),
                    "OPENROUTER_BASE_URL" => Ok("https://example.com/v1".into()),
                    _ => Err(std::env::VarError::NotPresent),
                },
            )
            .unwrap();
        assert_openrouter_bearer(&config, "environment-key").await;
        assert_eq!(config.model, "selected/model");
        assert_eq!(config.base_url, "https://example.com/v1");

        let explicit = OpenRouterApiKey::new("explicit-key");
        let config = openrouter_config_from_env(
            "selected/model".into(),
            &storage,
            Some(&explicit),
            |name| match name {
                "OPENROUTER_API_KEY" => Ok("environment-key".into()),
                "OPENROUTER_BASE_URL" => Ok("https://proxy.example/v1".into()),
                _ => Err(std::env::VarError::NotPresent),
            },
        )
        .unwrap();
        assert_openrouter_bearer(&config, "explicit-key").await;
        assert_eq!(config.base_url, "https://proxy.example/v1");

        let empty = OpenRouterApiKey::new("");
        let error =
            openrouter_config_from_env("selected/model".into(), &storage, Some(&empty), |_| {
                Err(std::env::VarError::NotPresent)
            })
            .unwrap_err();
        assert!(error.contains("cannot be empty"), "{error}");
    }

    #[test]
    fn usage_records_the_model_that_produced_it() {
        use agentkit_core::{FinishReason, MetadataMap, TokenUsage, Usage};
        use agentkit_loop::{ModelTurnEvent, ModelTurnResult};
        let stamped = |usage: &Usage| usage.metadata.get(super::USAGE_MODEL_METADATA_KEY).cloned();
        let usage = Usage::new(TokenUsage::new(1, 1));
        let mut event = Some(ModelTurnEvent::Usage(usage.clone()));
        super::stamp_usage_model(&mut event, "openrouter:a");
        let Some(ModelTurnEvent::Usage(result)) = &event else {
            panic!("usage event");
        };
        assert_eq!(stamped(result), Some("openrouter:a".into()));
        let mut event = Some(ModelTurnEvent::finished(ModelTurnResult {
            finish_reason: FinishReason::Completed,
            output_items: vec![Arc::new(
                Item::text(ItemKind::Assistant, "done").with_usage(usage.clone()),
            )],
            usage: Some(usage),
            metadata: MetadataMap::new(),
            model: None,
            response_id: None,
        }));
        super::stamp_usage_model(&mut event, "openrouter:b");
        let Some(ModelTurnEvent::Finished(result)) = &event else {
            panic!("finished event");
        };
        assert_eq!(
            stamped(result.usage.as_ref().unwrap()),
            Some("openrouter:b".into())
        );
        assert_eq!(
            stamped(result.output_items[0].usage.as_ref().unwrap()),
            Some("openrouter:b".into())
        );
    }

    #[test]
    fn only_a_successful_listing_can_prove_a_model_unavailable() {
        use super::{DiscoveredModels, listed};
        assert!(listed(&DiscoveredModels::default(), "any"));
        let discovered = DiscoveredModels {
            models: vec!["visible".into()],
            hidden_models: ["hidden".to_string()].into_iter().collect(),
            ..Default::default()
        };
        assert!(listed(&discovered, "visible"));
        assert!(listed(&discovered, "hidden"));
        assert!(!listed(&discovered, "retired"));
    }

    #[test]
    fn selectable_adapter_defers_openrouter_credentials_until_session_start() {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));

        SelectableAdapter::new_with_credentials_effort_and_openrouter_key(
            ProviderKind::OpenRouter,
            "test/model",
            storage,
            None,
            None,
        )
        .unwrap();
    }

    #[tokio::test]
    async fn foreground_compaction_uses_latest_model_and_effort_without_modes() {
        let adapter = SelectableAdapter::new_with_credentials_effort_and_openrouter_key(
            ProviderKind::OpenRouter,
            "first/model",
            CredentialStorage::Memory,
            None,
            Some(OpenRouterApiKey::new("test-key")),
        )
        .unwrap();
        let compactor = adapter.compaction_adapter();
        let modes = crate::ExecutionModes {
            ultra: true,
            persistent: true,
        };
        adapter.select_execution_modes(modes).unwrap();
        adapter
            .select(ModelSelection::new(
                ProviderKind::OpenRouter,
                "second/model",
            ))
            .unwrap();
        adapter
            .select_reasoning_effort(Some(ReasoningEffort::High))
            .unwrap();
        let summary = compactor
            .start_session(SessionConfig::new("summary"))
            .await
            .unwrap();
        assert_eq!(summary.active.model.model, "second/model");
        assert_eq!(summary.active.reasoning_effort, Some(ReasoningEffort::High));
        assert_eq!(
            summary.active.execution_modes,
            crate::ExecutionModes::default()
        );
        assert_eq!(adapter.execution_modes().unwrap(), modes);
    }

    #[test]
    fn compaction_snapshot_keeps_model_and_effort_across_switches() {
        let root = tempfile::tempdir().unwrap();
        let opened = crate::session::open(
            root.path(),
            "snapshot-isolation",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        let adapter = SelectableAdapter::new_with_credentials_effort_and_openrouter_key(
            ProviderKind::OpenRouter,
            "first/model",
            CredentialStorage::Memory,
            Some(ReasoningEffort::High),
            Some(OpenRouterApiKey::new("test-key")),
        )
        .unwrap();
        let adapter = adapter
            .with_session_observer(opened.observer, false)
            .unwrap();
        let modes = crate::ExecutionModes {
            persistent: true,
            ultra: true,
        };
        adapter.select_execution_modes(modes).unwrap();
        let (snapshot, revision) = adapter.compaction_snapshot().unwrap();
        assert_eq!(
            snapshot.execution_modes().unwrap(),
            crate::ExecutionModes::default()
        );
        assert_eq!(revision, adapter.selection_revision().unwrap());
        adapter
            .select(ModelSelection::new(
                ProviderKind::OpenRouter,
                "second/model",
            ))
            .unwrap();
        adapter.select_reasoning_effort(None).unwrap();
        assert_ne!(revision, adapter.selection_revision().unwrap());
        assert_eq!(adapter.execution_modes().unwrap(), modes);
        assert_eq!(snapshot.selection().unwrap().model, "first/model");
        assert_eq!(
            snapshot.reasoning_effort().unwrap(),
            Some(ReasoningEffort::High)
        );
        assert_eq!(snapshot.selection_revision().unwrap(), revision);
        assert!(snapshot.session_observer.is_none());
    }

    #[test]
    fn compaction_snapshot_rejects_poisoned_selection() {
        let adapter = SelectableAdapter::new_with_credentials_effort_and_openrouter_key(
            ProviderKind::OpenRouter,
            "first/model",
            CredentialStorage::Memory,
            None,
            Some(OpenRouterApiKey::new("test-key")),
        )
        .unwrap();
        let selection = adapter.selection.clone();
        let _ = std::thread::spawn(move || {
            let _guard = selection.lock().unwrap();
            panic!("poison selection");
        })
        .join();
        assert!(adapter.execution_modes().is_err());
        assert!(adapter.select_execution_modes(Default::default()).is_err());
        assert!(adapter.compaction_snapshot().is_err());
        assert!(adapter.selection_revision().is_err());
    }

    #[test]
    fn rejected_effort_persistence_keeps_selection_and_revision() {
        let root = tempfile::tempdir().unwrap();
        let opened = crate::session::open_uncommitted(
            root.path(),
            "effort-rejection",
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        let adapter = SelectableAdapter::new_with_credentials_effort_and_openrouter_key(
            ProviderKind::OpenRouter,
            "test/model",
            CredentialStorage::Memory,
            Some(ReasoningEffort::High),
            Some(OpenRouterApiKey::new("test-key")),
        )
        .unwrap()
        .with_session_observer(opened.observer.clone(), true)
        .unwrap();
        let before = adapter.selection.lock().unwrap().clone();
        let pending = opened.observer.prepare_creation().unwrap();
        assert!(
            adapter
                .select_execution_modes(crate::ExecutionModes {
                    persistent: true,
                    ultra: true
                })
                .is_err()
        );
        assert!(adapter.select_reasoning_effort(None).is_err());
        assert_eq!(*adapter.selection.lock().unwrap(), before);
        pending.commit();
        adapter.select_reasoning_effort(None).unwrap();
        assert_eq!(adapter.reasoning_effort().unwrap(), None);
        drop(adapter);
        drop(opened);
        let restored =
            crate::session::open(root.path(), "effort-rejection", true, false, vec![]).unwrap();
        assert_eq!(restored.reasoning_effort, Some(None));
    }

    #[test]
    fn selectable_adapter_keeps_explicit_key_across_selection_rebuilds() {
        let adapter = SelectableAdapter::new_with_credentials_effort_and_openrouter_key(
            ProviderKind::OpenRouter,
            "first/model",
            CredentialStorage::Memory,
            None,
            Some(OpenRouterApiKey::new("lifecycle-secret")),
        )
        .unwrap();
        adapter
            .select(ModelSelection::new(
                ProviderKind::OpenRouter,
                "second/model",
            ))
            .unwrap();
        adapter
            .select_reasoning_effort(Some(ReasoningEffort::High))
            .unwrap();
        let debug = format!("{:?}", adapter.openrouter_api_key);
        assert!(debug.contains("[REDACTED]"));
        assert!(!debug.contains("lifecycle-secret"));
    }

    #[test]
    fn openrouter_errors_only_when_environment_and_storage_are_missing() {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let error = openrouter_config_from_env("selected/model".into(), &storage, None, |_| {
            Err(std::env::VarError::NotPresent)
        })
        .unwrap_err();
        assert!(error.contains("OPENROUTER_API_KEY"));
        assert!(error.contains("kit auth login openrouter"));
    }

    #[test]
    fn openrouter_media_delta_becomes_a_portable_placeholder() {
        let part_id = PartId::new("generated-image");
        let mut active = None;
        let mut next = 0;
        let mut begin = Delta::BeginPart {
            part_id: part_id.clone(),
            kind: PartKind::Media,
        };
        rewrite_openrouter_media(&mut begin, &mut active, &mut next);
        assert!(matches!(
            begin,
            Delta::BeginPart {
                kind: PartKind::Text,
                ..
            }
        ));

        let mut commit = Delta::commit_part(Part::Media(MediaPart::new(
            Modality::Image,
            "image/png",
            DataRef::Uri("https://example.com/image.png".into()),
        )));
        rewrite_openrouter_media(&mut commit, &mut active, &mut next);

        assert!(matches!(
            commit,
            Delta::AppendText { part_id: id, chunk }
                if id == part_id && chunk == "[Image #1](https://example.com/image.png)"
        ));
    }

    #[test]
    fn superseded_attempt_discards_pending_media_id_and_restarts_numbering() {
        let mut active = None;
        let mut next = 0;
        let mut rewrite = |event| {
            let mut event = Some(event);
            rewrite_openrouter_event(&mut event, &mut active, &mut next);
            event.unwrap()
        };
        let image = || {
            ModelTurnEvent::Delta(Delta::commit_part(Part::Media(MediaPart::new(
                Modality::Image,
                "image/png",
                DataRef::Uri("data:image/png;base64,c2VjcmV0".into()),
            ))))
        };
        rewrite(image());
        rewrite(ModelTurnEvent::Delta(Delta::BeginPart {
            part_id: PartId::new("abandoned-image"),
            kind: PartKind::Media,
        }));
        assert!(matches!(
            rewrite(ModelTurnEvent::ResponseAttemptSuperseded),
            ModelTurnEvent::ResponseAttemptSuperseded
        ));
        assert!(matches!(
            rewrite(image()),
            ModelTurnEvent::Delta(Delta::AppendText { part_id, chunk })
                if part_id == PartId::new("media-1") && chunk == "[Image #1]"
        ));
    }

    #[test]
    fn openrouter_media_placeholder_does_not_expose_data_urls() {
        let mut active = None;
        let mut next = 0;
        let mut commit = Delta::commit_part(Part::Media(MediaPart::new(
            Modality::Image,
            "image/png",
            DataRef::Uri("data:image/png;base64,c2VjcmV0".into()),
        )));

        rewrite_openrouter_media(&mut commit, &mut active, &mut next);

        assert!(matches!(
            commit,
            Delta::AppendText { chunk, .. } if chunk == "[Image #1]"
        ));
    }

    #[test]
    fn request_projection_rechecks_rewritten_history_and_current_modes() {
        let mut projection = super::RequestProjection::default();
        let mut request = TurnRequest {
            session_id: SessionId::new("session"),
            turn_id: TurnId::new("turn"),
            transcript: vec![
                Item::text(ItemKind::System, "base instructions").into(),
                Item::text(ItemKind::User, "question").into(),
                Item::text(ItemKind::Assistant, "answer").into(),
            ],
            available_tools: Arc::default(),
            cache: None,
            metadata: MetadataMap::new(),
        };
        projection.apply(&mut request, Default::default());
        let mut ultra = request.clone();
        projection.apply(
            &mut ultra,
            crate::ExecutionModes {
                ultra: true,
                persistent: false,
            },
        );
        assert_ne!(ultra.transcript[0], request.transcript[0]);
        drop(ultra);

        // Change only metadata, preserving the message identity and length.
        Arc::make_mut(&mut request.transcript[2])
            .metadata
            .insert("kit.persistent.decision".into(), true.into());
        projection.apply(&mut request, Default::default());
        assert_eq!(request.transcript.len(), 2);
        request.transcript[1] = Item::text(ItemKind::User, "/compact")
            .with_id(agentkit_core::MessageId::new("kit-model-switch-1"))
            .into();
        projection.apply(&mut request, Default::default());
        assert_eq!(request.transcript.len(), 1);
    }

    #[test]
    fn detached_results_tell_the_model_their_call_id_and_remind_it_to_stop() {
        let call = agentkit_core::ToolCallPart::new(
            "call_background",
            "compose",
            serde_json::json!({"background": true}),
        );
        let result = ToolResultPart::success(
            ToolCallId::new("call_background"),
            ToolOutput::Text(
                "Tool compose is now running in the background. \
                The result will be delivered when it completes."
                    .into(),
            ),
        );
        let mut request = TurnRequest {
            session_id: SessionId::new("session"),
            turn_id: TurnId::new("turn"),
            transcript: vec![
                Arc::new(Item::new(ItemKind::Assistant, vec![Part::ToolCall(call)])),
                Arc::new(Item::new(ItemKind::Tool, vec![Part::ToolResult(result)])),
            ],
            available_tools: Arc::default(),
            cache: None,
            metadata: MetadataMap::new(),
        };

        let modes = crate::ExecutionModes {
            persistent: true,
            ultra: false,
        };
        assert!(matches!(
            modes.apply(&mut request.clone()),
            crate::modes::FollowUp::Persistent
        ));
        let mut completed = request.clone();
        let Part::ToolResult(result) = &mut Arc::make_mut(&mut completed.transcript[1]).parts[0]
        else {
            panic!()
        };
        result.output = ToolOutput::Text("worker is now running in the background".into());
        let mut unrelated = request.clone();
        let Part::ToolCall(call) = &mut Arc::make_mut(&mut unrelated.transcript[0]).parts[0] else {
            panic!()
        };
        call.name = "shell".into();
        for mut finished in [completed, unrelated] {
            assert!(matches!(
                modes.apply(&mut finished.clone()),
                crate::modes::FollowUp::Persistent
            ));
            let original = finished.clone();
            expose_background_call_ids(&mut finished);
            assert_eq!(finished, original);
        }
        let mut projection = super::RequestProjection::default();
        let mut before_result = request.clone();
        before_result.transcript.pop();
        projection.apply(&mut before_result, Default::default());
        let mut first = request.clone();
        projection.apply(&mut first, Default::default());
        projection.apply(&mut request, Default::default());
        assert_eq!(first, request);

        let Part::ToolResult(result) = &request.transcript[1].parts[0] else {
            panic!("expected tool result");
        };
        let ToolOutput::Text(text) = &result.output else {
            panic!("expected text output");
        };
        assert_eq!(
            text,
            "Tool call ID: call_background is running in the background.\nNo independent work left? STOP."
        );
    }

    #[tokio::test]
    async fn anthropic_discovery_failure_preserves_custom_session() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                    .unwrap();
                let mut byte = [0];
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    stream.read_exact(&mut byte).unwrap();
                    request.push(byte[0]);
                }
                write!(
                    stream,
                    "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
            }
        });
        let config = super::AnthropicConfig::new("test", "custom-id", 16384).unwrap();
        let mut provider = super::AnthropicKitAdapter {
            use_model_output_limit: true,
            config: Box::new(config),
            key: zeroize::Zeroizing::new("test".into()),
            effort: None,
            models_url: format!("http://{address}/v1/models"),
        };
        let session = KitAdapter::Anthropic(provider.clone())
            .start_session(SessionConfig::new("custom"))
            .await
            .unwrap();
        assert_eq!(session.model_name(), Some("custom-id"));
        assert!(matches!(session, super::KitSession::Anthropic(_, None, _)));
        provider.effort = Some(super::ReasoningEffort::High);
        let result = KitAdapter::Anthropic(provider)
            .start_session(SessionConfig::new("explicit"))
            .await;
        assert!(
            matches!(result, Err(agentkit_loop::LoopError::InvalidState(message)) if message.contains("default reasoning effort"))
        );
        server.join().unwrap();
    }

    #[tokio::test]
    async fn anthropic_uses_native_messages_api_and_context_metadata() {
        for stop in ["end_turn", "model_context_window_exceeded", "pause_turn"] {
            anthropic_messages_response(stop, Some(1_000_000)).await;
        }
        anthropic_messages_response("model_context_window_exceeded", None).await;
    }

    async fn anthropic_messages_response(stop: &'static str, window: Option<u64>) {
        use agentkit_loop::ModelTurn;
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut discovery, _) = listener.accept().unwrap();
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                discovery.read_exact(&mut byte).unwrap();
                headers.push(byte[0]);
            }
            let discovery_request = String::from_utf8(headers).unwrap().to_ascii_lowercase();
            assert!(discovery_request.starts_with("get /v1/models/custom-alias "));
            assert!(discovery_request.contains("x-api-key: test-api-key"));
            assert!(discovery_request.contains("anthropic-version: 2023-06-01"));
            let catalog = json!({"id":"canonical-snapshot", "max_input_tokens":window, "max_tokens":128000,
                "capabilities":{"thinking":{"supported":true,"types":{"adaptive":{"supported":true}}},
                "effort":{"supported":true,"high":{"supported":true}}}}).to_string();
            write!(
                discovery,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{catalog}",
                catalog.len()
            )
            .unwrap();
            drop(discovery);
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                .unwrap();
            let mut request = Vec::new();
            let mut chunk = [0_u8; 4096];
            loop {
                let count = stream.read(&mut chunk).unwrap();
                assert!(count > 0);
                request.extend_from_slice(&chunk[..count]);
                let Some(headers_end) = request.windows(4).position(|part| part == b"\r\n\r\n")
                else {
                    continue;
                };
                let headers_end = headers_end + 4;
                let headers = std::str::from_utf8(&request[..headers_end]).unwrap();
                let content_length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap();
                if request.len() >= headers_end + content_length {
                    break;
                }
            }
            let response = json!({
                "id": "msg_test", "type": "message", "role": "assistant",
                "model": "claude-sonnet-4-6",
                "content": [{"type": "text", "text": "ok"}],
                "stop_reason": stop, "stop_sequence": null,
                "usage": {
                    "input_tokens": 4, "output_tokens": 1,
                    "cache_read_input_tokens": 900, "cache_creation_input_tokens": 96
                }
            })
            .to_string();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
            String::from_utf8(request).unwrap()
        });
        let config = super::AnthropicConfig::new("test-api-key", "custom-alias", 16384)
            .unwrap()
            .with_base_url(format!("http://{address}/v1/messages"))
            .with_streaming(false);
        let adapter = KitAdapter::Anthropic(super::AnthropicKitAdapter {
            use_model_output_limit: true,
            config: Box::new(config),
            key: zeroize::Zeroizing::new("test-api-key".into()),
            effort: Some(super::ReasoningEffort::High),
            models_url: format!("http://{address}/v1/models"),
        });
        assert_eq!(adapter.provider_name(), Some("anthropic"));
        let mut session = adapter
            .start_session(SessionConfig::new("anthropic-contract"))
            .await
            .unwrap();
        assert_eq!(session.provider_name(), Some("anthropic"));
        let signed = agentkit_core::ReasoningPart::summary("genuine thinking").with_metadata(
            MetadataMap::from_iter([(
                "anthropic.thinking_signature".into(),
                json!("signed-proof"),
            )]),
        );
        let mut redacted = agentkit_core::ReasoningPart::summary("unused").with_metadata(
            MetadataMap::from_iter([("anthropic.redacted_data".into(), json!("opaque-data"))]),
        );
        redacted.redacted = true;
        let foreign = Part::Reasoning(agentkit_core::ReasoningPart::summary("foreign summary"));
        let mut turn = session
            .begin_turn(
                TurnRequest {
                    session_id: SessionId::new("anthropic-contract"),
                    turn_id: TurnId::new("turn"),
                    transcript: vec![
                        Arc::new(Item::text(ItemKind::User, "hello")),
                        Arc::new(Item::new(ItemKind::Assistant, vec![foreign.clone()])),
                        Arc::new(Item::text(ItemKind::User, "continue")),
                        Arc::new(Item::new(
                            ItemKind::Assistant,
                            vec![
                                foreign,
                                Part::Reasoning(signed),
                                Part::Reasoning(redacted),
                                Part::text("answer"),
                            ],
                        )),
                        Arc::new(Item::text(ItemKind::User, "next")),
                    ],
                    available_tools: Arc::default(),
                    cache: None,
                    metadata: MetadataMap::new(),
                },
                None,
            )
            .await
            .unwrap();
        let mut events = std::collections::VecDeque::new();
        while let Some(event) = turn.next_event(None).await.unwrap() {
            events.push_back(event);
            turn.drain_ready(&mut events);
        }
        let result = events
            .iter()
            .find_map(|event| match event {
                ModelTurnEvent::Finished(result) => Some(result),
                _ => None,
            })
            .expect("Anthropic turn finishes");
        let tokens = result.usage.as_ref().unwrap().tokens.as_ref().unwrap();
        assert_eq!(tokens.input_tokens, 1000);
        assert_eq!(tokens.output_tokens, 1);
        assert_eq!(tokens.cached_input_tokens, Some(900));
        assert_eq!(tokens.cache_write_input_tokens, Some(96));
        for event in &events {
            if let ModelTurnEvent::Usage(usage) = event {
                assert_eq!(usage.tokens.as_ref().unwrap(), tokens);
                assert_eq!(
                    usage
                        .metadata
                        .get("context_window")
                        .and_then(serde_json::Value::as_u64),
                    window
                );
            }
        }
        assert_eq!(
            result
                .usage
                .as_ref()
                .unwrap()
                .metadata
                .get("context_window")
                .and_then(serde_json::Value::as_u64),
            window
        );
        assert_eq!(result.metadata["anthropic.stop_reason"], stop);
        let metadata = &result.usage.as_ref().unwrap().metadata;
        if stop == "model_context_window_exceeded" {
            assert_eq!(result.finish_reason, FinishReason::MaxTokens);
            assert_eq!(
                metadata
                    .get("context_used")
                    .and_then(serde_json::Value::as_u64),
                window
            );
            assert_eq!(metadata[crate::compaction::CONTEXT_FULL], true);
            // Even a partial usage report below the normal threshold must
            // compact before the persistent worker continues the answer.
            use agentkit_compaction::Compactor;
            use agentkit_loop::{MutationPoint, TurnResult};
            let mut terminal = ModelTurnEvent::Finished(result.clone());
            crate::modes::FollowUp::Persistent.stamp_event(&mut terminal);
            let ModelTurnEvent::Finished(finished) = terminal else {
                unreachable!()
            };
            let mut turn = TurnResult {
                turn_id: TurnId::new("turn"),
                finish_reason: finished.finish_reason,
                items: finished.output_items,
                usage: finished.usage,
                metadata: finished.metadata,
            };
            let reminder = crate::modes::continuation(&turn).unwrap();
            assert!(!crate::modes::is_handoff(&turn));
            Arc::make_mut(&mut turn.items[0]).usage = turn.usage;
            turn.items.push(Arc::new(reminder));
            let compactor = crate::compaction::strategy(
                adapter,
                Default::default(),
                "summary",
                "owner",
                None,
                Default::default(),
                None,
            );
            assert!(
                compactor
                    .should_compact(&turn.items, MutationPoint::AfterTurnEnded)
                    .is_some()
            );
        } else {
            assert!(!metadata.contains_key("context_used"));
            assert_eq!(
                result.finish_reason,
                if stop == "end_turn" {
                    FinishReason::Completed
                } else {
                    FinishReason::Other(stop.into())
                }
            );
        }
        let request = server.join().unwrap();
        let (headers, body) = request.split_once("\r\n\r\n").unwrap();
        let headers = headers.to_ascii_lowercase();
        assert!(headers.starts_with("post /v1/messages "));
        assert!(headers.contains("x-api-key: test-api-key"));
        assert!(headers.contains("anthropic-version: 2023-06-01"));
        assert!(!headers.contains("authorization:"));
        let body: serde_json::Value = serde_json::from_str(body).unwrap();
        assert_eq!(body["model"], "custom-alias");
        assert_eq!(body["thinking"]["type"], "adaptive");
        assert_eq!(body["output_config"]["effort"], "high");
        assert_eq!(body["max_tokens"], 128000);
        assert_eq!(body["messages"][0]["role"], "user");
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(
            messages.len(),
            3,
            "empty assistant is omitted and adjacent users merge"
        );
        assert_eq!(messages[0]["content"].as_array().unwrap().len(), 2);
        assert_eq!(
            messages[1]["content"],
            json!([
                {"type": "thinking", "thinking": "genuine thinking", "signature": "signed-proof"},
                {"type": "redacted_thinking", "data": "opaque-data"},
                {"type": "text", "text": "answer"}
            ])
        );
        assert!(!body.to_string().contains("foreign summary"));
    }

    #[tokio::test]
    async fn speakeasy_composes_openrouter_wire_format_with_gram_auth() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                .unwrap();
            let mut request = Vec::new();
            let mut chunk = [0_u8; 4096];
            loop {
                let count = stream.read(&mut chunk).unwrap();
                assert!(count > 0);
                request.extend_from_slice(&chunk[..count]);
                let Some(headers_end) = request.windows(4).position(|part| part == b"\r\n\r\n")
                else {
                    continue;
                };
                let headers_end = headers_end + 4;
                let headers = std::str::from_utf8(&request[..headers_end]).unwrap();
                let content_length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap();
                if request.len() >= headers_end + content_length {
                    break;
                }
            }
            let response = json!({
                "id": "chatcmpl-test",
                "object": "chat.completion",
                "created": 1,
                "model": "anthropic/claude-sonnet-4",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "ok"},
                    "finish_reason": "stop"
                }],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
            })
            .to_string();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                response.len()
            )
            .unwrap();
            String::from_utf8(request).unwrap()
        });

        let config = OpenRouterConfig::new(
            format!("gram_live_{}", "ab".repeat(32)),
            "anthropic/claude-sonnet-4",
        )
        .with_base_url(format!("http://{address}/chat/completions"))
        .with_streaming(false);
        let provider = SpeakeasyProvider {
            openrouter: OpenRouterProvider::from(config),
            api_key: format!("gram_live_{}", "ab".repeat(32)),
            project: "kit-test".into(),
            chat_id: None,
            federation: false,
            name: ProviderKind::Speakeasy,
        };
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let adapter = KitAdapter::Speakeasy(Box::new(SpeakeasyKitAdapter {
            provider,
            client: agentkit_http::Http::new(client),
        }));
        let mut session = adapter
            .start_session(SessionConfig::new("speakeasy-contract"))
            .await
            .unwrap();
        session
            .begin_turn(
                TurnRequest {
                    session_id: SessionId::new("speakeasy-contract"),
                    turn_id: TurnId::new("turn"),
                    transcript: vec![Arc::new(Item::text(ItemKind::User, "hello"))],
                    available_tools: Arc::default(),
                    cache: None,
                    metadata: MetadataMap::new(),
                },
                None,
            )
            .await
            .unwrap();

        let request = server.join().unwrap();
        let (headers, body) = request.split_once("\r\n\r\n").unwrap();
        let headers = headers.to_ascii_lowercase();
        assert!(headers.contains("gram-key: gram_live_"));
        assert!(headers.contains("gram-project: kit-test"));
        assert!(headers.contains("x-gram-source: kit"));
        assert!(headers.contains("gram-chat-id: 15f428a5-735e-5088-9e50-5210f6365e50"));
        assert!(!headers.contains("authorization:"));
        let body: serde_json::Value = serde_json::from_str(body).unwrap();
        assert_eq!(body["model"], "anthropic/claude-sonnet-4");
        assert_eq!(body["messages"][0]["role"], "user");
    }

    #[test]
    fn gram_chat_id_matches_grams_agent_session_mapping() {
        assert_eq!(
            gram_chat_id("claude-session-1"),
            "0b3a60e2-f08b-5ddd-9bcb-f3732f6a3322"
        );
        assert_eq!(
            gram_chat_id("550e8400-e29b-41d4-a716-446655440000"),
            "550e8400-e29b-41d4-a716-446655440000"
        );
    }

    #[test]
    fn selectable_adapter_reports_its_concrete_initial_provider() {
        let adapter = SelectableAdapter::new(ProviderKind::OpenAiSubscription, "gpt-5.4").unwrap();

        assert_eq!(adapter.provider_name(), Some("openai-subscription"));
    }

    async fn openrouter_session(model: &str) -> KitSession {
        let adapter = OpenRouterAdapter::new(OpenRouterConfig::new("test-key", model)).unwrap();
        let inner = adapter
            .start_session(SessionConfig::new("provider-identity-test"))
            .await
            .unwrap();
        KitSession::OpenRouter(OpenRouterKitSession {
            inner,
            context_window: None,
            system_prompt_cache: super::SystemPromptProjectionCache::default(),
        })
    }

    fn selectable_session(active: ModelSelection, inner: KitSession) -> SelectableSession {
        let active = SessionSelection {
            execution_modes: Default::default(),
            saved_modes: Default::default(),
            model: active,
            reasoning_effort: None,
            revision: 0,
        };
        SelectableSession {
            titles: None,
            pending_route: None,
            selection: Arc::new(Mutex::new(active.clone())),
            credential_storage: Default::default(),
            openrouter_api_key: None,
            openai_model_catalog: Default::default(),
            subscription_binding: Arc::new(Mutex::new(None)),
            openrouter_catalog: Default::default(),
            gemini_non_thinking: Default::default(),
            inference: Default::default(),
            config: SessionConfig::new("provider-identity-test"),
            active,
            inner,
            retry_observer: None,
            projection: Default::default(),
        }
    }

    fn selected_image_request(nested: bool) -> TurnRequest {
        let image = Part::media(
            Modality::Image,
            "image/png",
            DataRef::InlineBytes(vec![1, 2, 3]),
        );
        let output = if nested {
            vec![Part::ToolResult(ToolResultPart::success(
                "nested",
                ToolOutput::Parts(vec![image]),
            ))]
        } else {
            vec![Part::text("Selected image"), image]
        };
        TurnRequest {
            session_id: SessionId::new("provider-identity-test"),
            turn_id: TurnId::new("replay"),
            transcript: vec![
                Arc::new(Item::new(
                    ItemKind::Tool,
                    vec![Part::ToolResult(ToolResultPart::success(
                        "completed-call",
                        ToolOutput::Parts(output),
                    ))],
                )),
                Arc::new(Item::text(
                    ItemKind::User,
                    "Continue after switching providers",
                )),
            ],
            available_tools: Arc::default(),
            cache: None,
            metadata: MetadataMap::new(),
        }
    }

    #[test]
    fn selected_image_projection_bounds_nested_and_wide_outputs() {
        let mut request = selected_image_request(false);
        let mut part = Part::text("deep");
        for _ in 0..65 {
            part = Part::ToolResult(ToolResultPart::success(
                "nested",
                ToolOutput::Parts(vec![part]),
            ));
        }
        Arc::make_mut(&mut request.transcript[0]).parts = vec![part];
        let error = super::project_tool_output_images(request.clone(), false).unwrap_err();
        assert!(error.to_string().contains("traversal budget"));
        Arc::make_mut(&mut request.transcript[0]).parts = vec![Part::ToolResult(
            ToolResultPart::success("wide", ToolOutput::Parts(vec![Part::text("text"); 100_001])),
        )];
        let error = super::project_tool_output_images(request.clone(), false).unwrap_err();
        assert!(error.to_string().contains("do not retry or rerun"));
    }

    #[test]
    fn selected_image_projection_preserves_user_images_and_text_tool_outputs() {
        let mut request = selected_image_request(false);
        request.transcript[0] = Arc::new(Item::new(
            ItemKind::User,
            vec![Part::media(
                Modality::Image,
                "image/png",
                DataRef::InlineBytes(vec![1, 2, 3]),
            )],
        ));
        for output in [
            ToolOutput::Text("done".into()),
            ToolOutput::Structured(json!({"ok": true})),
            ToolOutput::Parts(vec![Part::text("done")]),
        ] {
            request.transcript.push(Arc::new(Item::new(
                ItemKind::Tool,
                vec![Part::ToolResult(ToolResultPart::success(
                    "text-call",
                    output,
                ))],
            )));
        }
        let original = serde_json::to_value(&request.transcript).unwrap();
        for native in [false, true] {
            let projected = super::project_tool_output_images(request.clone(), native).unwrap();
            assert_eq!(
                serde_json::to_value(&projected.transcript).unwrap(),
                original
            );
        }
        assert_eq!(serde_json::to_value(&request.transcript).unwrap(), original);
    }

    #[tokio::test]
    async fn kit_session_delegates_initial_provider_identity() {
        let session = openrouter_session("test/initial").await;

        assert_eq!(session.provider_name(), Some("openrouter"));
    }

    #[tokio::test]
    async fn successful_session_replacement_updates_canonical_provider_identity() {
        let initial = ModelSelection::new(ProviderKind::OpenAiSubscription, "gpt-5.4");
        let mut session = selectable_session(initial, openrouter_session("test/initial").await);
        assert_eq!(session.provider_name(), Some("openai-subscription"));

        let selected = ModelSelection::new(ProviderKind::OpenRouter, "test/replacement");
        session
            .replace_active(
                SessionSelection {
                    execution_modes: Default::default(),
                    saved_modes: Default::default(),
                    model: selected.clone(),
                    reasoning_effort: Some(ReasoningEffort::High),
                    revision: 1,
                },
                Ok(openrouter_session(&selected.model).await),
            )
            .unwrap();

        assert_eq!(session.provider_name(), Some("openrouter"));
        assert_eq!(session.model_name(), Some("test/replacement"));
    }

    #[tokio::test]
    async fn failed_session_replacement_preserves_canonical_provider_identity() {
        let initial = ModelSelection::new(ProviderKind::OpenRouter, "test/initial");
        let mut session =
            selectable_session(initial.clone(), openrouter_session(&initial.model).await);
        let selected = ModelSelection::new(ProviderKind::OpenAiSubscription, "gpt-5.4");

        assert!(
            session
                .replace_active(
                    SessionSelection {
                        execution_modes: Default::default(),
                        saved_modes: Default::default(),
                        model: selected,
                        reasoning_effort: None,
                        revision: 1,
                    },
                    Err(LoopError::Provider("replacement failed".into())),
                )
                .is_err()
        );

        assert_eq!(session.provider_name(), Some("openrouter"));
        assert_eq!(session.model_name(), Some("test/initial"));
    }

    #[test]
    fn openai_catalog_keeps_the_active_custom_model() {
        let current = ModelSelection::new(ProviderKind::OpenAiSubscription, "custom-model");

        assert!(openai_models(Vec::new(), &current).contains(&current.model));
    }

    #[test]
    fn openai_catalog_prefers_discovery_and_preserves_order() {
        let current = ModelSelection::new(ProviderKind::OpenAiSubscription, "custom-model");
        let models = openai_models(
            vec!["second".into(), "first".into(), "second".into()],
            &current,
        );

        assert_eq!(models, ["second", "first", "custom-model"]);
    }

    #[test]
    fn openai_catalog_uses_fallback_only_when_discovery_is_empty() {
        let current = ModelSelection::new(ProviderKind::OpenRouter, "other/model");

        assert_eq!(openai_models(Vec::new(), &current), OPENAI_FALLBACK);
    }

    #[test]
    fn reselecting_the_active_model_refreshes_the_next_turn() {
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let adapter = SelectableAdapter::new_with_credentials(
            ProviderKind::OpenRouter,
            "test-model",
            credentials,
        )
        .unwrap();
        let before = adapter.selection.lock().unwrap().clone();

        adapter.select(before.model.clone()).unwrap();

        let after = adapter.selection.lock().unwrap().clone();
        assert_eq!(after.model, before.model);
        assert_eq!(after.reasoning_effort, before.reasoning_effort);
        assert_ne!(after.revision, before.revision);
    }

    #[test]
    fn model_selection_ids_round_trip_and_switch_atomically() {
        let adapter = SelectableAdapter::new(ProviderKind::OpenAiSubscription, "gpt-5.4").unwrap();
        let selected = ModelSelection::from_id("openai-subscription:gpt-5.4-mini").unwrap();

        adapter.select(selected.clone()).unwrap();

        assert_eq!(adapter.selection().unwrap(), selected);
        assert_eq!(
            adapter.selection().unwrap().id(),
            "openai-subscription:gpt-5.4-mini"
        );
        assert_eq!(
            ModelSelection::from_id("speakeasy:anthropic/claude-sonnet-4")
                .unwrap()
                .provider,
            ProviderKind::Speakeasy
        );
        assert!(ModelSelection::from_id("unknown:model").is_err());
        assert!(ModelSelection::from_id("openrouter:").is_err());
    }

    #[test]
    fn invalid_switch_keeps_the_previous_selection() {
        let adapter = SelectableAdapter::new(ProviderKind::OpenAiSubscription, "gpt-5.4").unwrap();

        assert!(
            adapter
                .select(ModelSelection::new(
                    ProviderKind::OpenAiSubscription,
                    "not supported",
                ))
                .is_err()
        );
        assert_eq!(adapter.selection().unwrap().model, "gpt-5.4");
    }

    #[test]
    fn catalog_preserves_models_beyond_the_old_selector_limit() {
        let entries: Vec<_> = (0..2_501)
            .map(|i| json!({"id": format!("provider/model-{i}"), "context_length": 128_000}))
            .collect();
        let catalog = parse_discovered_models(&json!({"data": entries})).unwrap();
        assert_eq!(catalog.models.len(), 2_501);
        assert_eq!(catalog.models.last().unwrap(), "provider/model-2500");
        assert_eq!(catalog.context_windows["provider/model-2500"], 128_000);
    }

    #[test]
    fn catalog_availability_uses_stored_and_explicit_openrouter_credentials() {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let unavailable = super::available_catalog_providers(&storage, None, true, |_| {
            Err(std::env::VarError::NotPresent)
        });
        assert!(!unavailable.contains(&ProviderKind::OpenRouter));
        assert!(!unavailable.contains(&ProviderKind::Speakeasy));
        assert!(!unavailable.contains(&ProviderKind::OpenAiSubscription));
        crate::provider::store_openrouter_test_credentials(&storage);
        let stored = super::available_catalog_providers(&storage, None, true, |_| {
            Err(std::env::VarError::NotPresent)
        });
        assert!(stored.contains(&ProviderKind::OpenRouter));
        let custom_endpoint = |name: &str| {
            if name == "OPENROUTER_BASE_URL" {
                Ok("http://localhost:8080/chat/completions".to_string())
            } else {
                Err(std::env::VarError::NotPresent)
            }
        };
        assert!(
            !super::available_catalog_providers(&storage, None, true, custom_endpoint)
                .contains(&ProviderKind::OpenRouter)
        );
        let key = OpenRouterApiKey::new("explicit-key".to_string());
        assert!(
            super::available_catalog_providers(&storage, Some(&key), true, custom_endpoint)
                .contains(&ProviderKind::OpenRouter)
        );
    }

    #[tokio::test]
    async fn catalog_advertises_stored_oauth_and_speakeasy_credentials() {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let record = crate::provider::openai_auth::test_support::token_record(
            "test-access",
            "test-account",
            "test-generation",
        );
        storage
            .entry("openai-subscription", "subscription")
            .save(&serde_json::to_vec(&record).unwrap())
            .unwrap();
        storage.entry("speakeasy", "default").save(&serde_json::to_vec(&json!({"api_key": format!("gram_live_{}", "ab".repeat(32)), "project": "test-project", "email": null, "organization_id": null})).unwrap()).unwrap();
        let current = ModelSelection::new(ProviderKind::Speakeasy, "private/custom-model");
        let catalog = super::model_catalog_with_openai(
            &current,
            async {
                super::DiscoveredModels {
                    models: vec!["oauth-model".into()],
                    ..Default::default()
                }
            },
            &storage,
            None,
            &Default::default(),
            None,
            None,
        )
        .await;
        let openai = catalog
            .iter()
            .find(|group| group.provider == ProviderKind::OpenAiSubscription)
            .unwrap();
        assert_eq!(openai.models, ["oauth-model"]);
        let speakeasy = catalog
            .iter()
            .find(|group| group.provider == ProviderKind::Speakeasy)
            .unwrap();
        assert!(
            speakeasy
                .models
                .contains(&"private/custom-model".to_string())
        );
    }

    #[tokio::test]
    async fn catalog_does_not_poll_uncredentialed_openai_discovery() {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let current = ModelSelection {
            provider: ProviderKind::OpenAiSubscription,
            model: "gpt-5.4".into(),
        };
        let catalog = super::model_catalog_with_openai(
            &current,
            async { panic!("uncredentialed discovery polled") },
            &storage,
            None,
            &Default::default(),
            None,
            None,
        )
        .await;
        assert!(
            !catalog
                .iter()
                .any(|group| group.provider == ProviderKind::OpenAiSubscription)
        );
        assert!(
            !catalog
                .iter()
                .any(|group| group.provider == ProviderKind::Speakeasy)
        );
    }

    #[test]
    fn explicit_unusable_openrouter_base_does_not_select_the_public_catalog() {
        assert_eq!(
            catalog_models_url(None).as_deref(),
            Some(OPENROUTER_MODELS_URL)
        );
        assert_eq!(catalog_models_url(Some("https://example.com/custom")), None);
    }

    #[tokio::test]
    async fn model_catalog_limits_decoded_json_to_two_mib() {
        const MIB: usize = 1024 * 1024;
        for extra in [0, 1] {
            let mut first = br#"{"data":[{"id":"org/model"}]}"#.to_vec();
            first.resize(MIB, b' ');
            let chunks = [first, vec![b' '; MIB + extra]].map(Ok::<_, std::io::Error>);
            let body = reqwest::Body::wrap_stream(futures_util::stream::iter(chunks));
            let result = super::read_model_catalog(axum::http::Response::new(body).into()).await;
            if extra == 0 {
                assert_eq!(result.unwrap().models, ["org/model"]);
            } else {
                assert!(matches!(result, Err(error) if error == "model catalog exceeds 2 MiB"));
            }
        }
    }

    #[test]
    fn derives_and_parses_openrouter_model_catalog_context() {
        assert_eq!(
            models_url("https://openrouter.ai/api/v1/chat/completions").as_deref(),
            Some("https://openrouter.ai/api/v1/models")
        );
        let catalog = json!({
            "data": [
                {"id": "other/model", "context_length": 1},
                {"id": "anthropic/claude-sonnet-4", "context_length": 200_000}
            ]
        });
        assert_eq!(
            parse_context_window(&catalog, "anthropic/claude-sonnet-4"),
            Some(200_000)
        );
        assert_eq!(parse_context_window(&catalog, "missing/model"), None);
    }

    #[test]
    fn context_window_stamping_traverses_finished_usage() {
        let mut item = Item::text(ItemKind::Assistant, "done");
        item.usage = Some(Usage::new(TokenUsage::default()));
        let mut event = Some(ModelTurnEvent::finished(ModelTurnResult {
            finish_reason: FinishReason::Completed,
            output_items: vec![Arc::new(item)],
            usage: Some(Usage::new(TokenUsage::default())),
            metadata: MetadataMap::new(),
            model: None,
            response_id: None,
        }));

        stamp_context_window(&mut event, 200_000, "openrouter.context_length");

        let Some(ModelTurnEvent::Finished(result)) = event else {
            panic!("expected finished event");
        };
        for usage in [
            result.usage.as_ref().unwrap(),
            result.output_items[0].usage.as_ref().unwrap(),
        ] {
            assert_eq!(usage.metadata["context_window"], json!(200_000));
            assert_eq!(usage.metadata["openrouter.context_length"], json!(200_000));
        }
    }

    #[test]
    fn openai_system_prompt_addendum_matches_expected_models() {
        for matching in [
            "gpt-5.4",
            "gpt-5.2-codex",
            "gpt-6.2-sol",
            "openai/gpt-5.4",
            "openai/gpt-5.4:nitro",
            "openai/chatgpt-4o-latest",
            "chatgpt-4o-latest",
            "openai/o3",
            "openai/o4-mini",
            "o3-pro",
            "o1",
            "codex-mini-latest",
            "OPENAI/GPT-5.4",
        ] {
            assert!(
                needs_openai_system_prompt_addendum(matching),
                "expected {matching} to receive OpenAI addendum"
            );
        }
        for non_matching in [
            "claude-opus-4-6",
            "anthropic/claude-sonnet-4-6",
            "google/gemini-2.5-pro",
            "google/gemini-3-pro",
            "moonshotai/kimi-k2",
            "deepseek/deepseek-r1",
            "custom/not-gpt",
        ] {
            assert!(
                !needs_openai_system_prompt_addendum(non_matching),
                "expected {non_matching} not to receive OpenAI addendum"
            );
        }
    }

    #[test]
    fn model_system_prompt_appends_only_to_kit_prompt_and_is_reversible() {
        let base_prompt = format!(
            "{}0.1.0 as your harness, working in /tmp.\n\n",
            crate::runtime::SYSTEM_PROMPT_PREFIX
        );
        let canonical = TurnRequest {
            session_id: SessionId::new("prompt-test"),
            turn_id: TurnId::new("turn"),
            transcript: vec![
                Arc::new(Item::text(ItemKind::System, base_prompt.clone())),
                Arc::new(Item::text(ItemKind::System, "Project AGENTS.md guidance")),
                Arc::new(Item::text(ItemKind::User, "fix the bug")),
            ],
            available_tools: Arc::default(),
            cache: None,
            metadata: MetadataMap::new(),
        };

        // OpenAI model gets the addendum appended to the native system prompt, before AGENTS.md.
        let mut cache = super::SystemPromptProjectionCache::default();
        let mut gpt_request = canonical.clone();
        apply_model_system_prompt(
            &mut gpt_request,
            false,
            Some("openai/gpt-5.4"),
            Some(&mut cache),
        );
        let Part::Text(gpt_system) = &gpt_request.transcript[0].parts[0] else {
            panic!("expected system text");
        };
        assert!(gpt_system.text.starts_with(&base_prompt));
        assert!(
            gpt_system
                .text
                .contains(OPENAI_MODEL_SYSTEM_PROMPT_ADDENDUM)
        );
        let Part::Text(agents_md) = &gpt_request.transcript[1].parts[0] else {
            panic!("expected AGENTS.md text");
        };
        assert_eq!(agents_md.text, "Project AGENTS.md guidance");

        // Repeated turns reuse the exact same projected Arc<Item> pointer.
        let mut gpt_request_turn2 = canonical.clone();
        apply_model_system_prompt(
            &mut gpt_request_turn2,
            false,
            Some("openai/gpt-5.4"),
            Some(&mut cache),
        );
        assert!(Arc::ptr_eq(
            &gpt_request.transcript[0],
            &gpt_request_turn2.transcript[0]
        ));

        // Native OpenAI subscription sessions get the addendum even for custom/unrecognized model IDs.
        let mut native_custom = canonical.clone();
        apply_model_system_prompt(&mut native_custom, true, Some("custom-model"), None);
        let Part::Text(native_system) = &native_custom.transcript[0].parts[0] else {
            panic!("expected system text");
        };
        assert!(
            native_system
                .text
                .contains(OPENAI_MODEL_SYSTEM_PROMPT_ADDENDUM)
        );

        // Idempotent if applied twice, without cloning the existing Arc<Item>.
        let before_idempotent = Arc::clone(&gpt_request.transcript[0]);
        let once = gpt_system.text.clone();
        apply_model_system_prompt(&mut gpt_request, true, Some("gpt-5.4"), None);
        assert!(Arc::ptr_eq(&before_idempotent, &gpt_request.transcript[0]));
        let Part::Text(gpt_system_again) = &gpt_request.transcript[0].parts[0] else {
            panic!("expected system text");
        };
        assert_eq!(gpt_system_again.text, once);

        // Switching to a non-OpenAI model uses the clean canonical transcript without the addendum.
        let mut claude_request = canonical.clone();
        apply_model_system_prompt(&mut claude_request, false, Some("claude-opus-4-6"), None);
        assert!(Arc::ptr_eq(
            &canonical.transcript[0],
            &claude_request.transcript[0]
        ));
        let Part::Text(claude_system) = &claude_request.transcript[0].parts[0] else {
            panic!("expected system text");
        };
        assert_eq!(claude_system.text, base_prompt);

        // Non-Kit system prompts (such as compaction summarization) are left untouched without cloning.
        let compaction_item =
            Arc::new(Item::text(ItemKind::System, "Summarize this conversation."));
        let mut compaction_request = TurnRequest {
            session_id: SessionId::new("compaction-test"),
            turn_id: TurnId::new("turn"),
            transcript: vec![Arc::clone(&compaction_item)],
            available_tools: Arc::default(),
            cache: None,
            metadata: MetadataMap::new(),
        };
        apply_model_system_prompt(&mut compaction_request, true, Some("gpt-5.4"), None);
        assert!(Arc::ptr_eq(
            &compaction_item,
            &compaction_request.transcript[0]
        ));
        let Part::Text(compaction_system) = &compaction_request.transcript[0].parts[0] else {
            panic!("expected system text");
        };
        assert_eq!(compaction_system.text, "Summarize this conversation.");
    }

    #[test]
    fn gemini_configured_effort_reaches_validation_without_a_saved_value() {
        let model = ModelSelection::new(ProviderKind::Gemini, "gemini-3-pro-preview");
        let medium = Some(ReasoningEffort::Medium);
        assert_eq!(model.compatible_reasoning_effort(None, medium), medium);
        assert_eq!(
            model.compatible_reasoning_effort(Some(medium), Some(ReasoningEffort::High)),
            Some(ReasoningEffort::High),
        );
        assert_eq!(model.compatible_reasoning_effort(Some(medium), None), None);
    }

    #[test]
    fn openrouter_decoder_preserves_fault_tolerance_and_first_positive_window() {
        // Non-object envelopes are rejected.
        assert!(
            super::parse_discovered_models_bytes(br#"[[{"id":"p/m","context_length":4096}]]"#)
                .is_err()
        );
        assert!(super::parse_discovered_models_bytes(br#"{"data":"not-an-array"}"#).is_err());

        // Malformed rows (null, tuple arrays, scalars) are skipped without dropping valid siblings.
        let raw = br#"{"data":[null,["p/tuple",4096],123,{"id":"p/m","context_length":4096},{"id":"p/m","context_length":8192}]}"#;
        let catalog = super::parse_discovered_models_bytes(raw).unwrap();
        assert_eq!(catalog.models, ["p/m", "p/m"]);
        assert_eq!(catalog.context_windows["p/m"], 4096);

        // Malformed rows still count toward MAX_MODELS.
        let mut oversized = String::from(r#"{"data":["#);
        for index in 0..=super::MAX_MODELS {
            if index > 0 {
                oversized.push(',');
            }
            oversized.push_str("null");
        }
        oversized.push_str("]}");
        assert!(super::parse_discovered_models_bytes(oversized.as_bytes()).is_err());
    }

    #[test]
    fn gemini_list_row_remains_advisory_after_live_detail_probe() {
        let cache = Arc::new(Mutex::new(super::GeminiThinkingCache::default()));
        let list_row = super::super::gemini_catalog::Model {
            name: "models/gemini-2.5-pro".into(),
            input_token_limit: Some(1_048_576),
            supported_generation_methods: vec!["generateContent".into()],
            thinking: Some(false),
        };
        let detail_row = super::super::gemini_catalog::Model {
            thinking: Some(true),
            ..list_row.clone()
        };
        super::record_gemini_thinking_detail(&cache, &detail_row);
        super::record_gemini_thinking_list(&cache, std::slice::from_ref(&list_row));
        let vetoed = super::is_gemini_thinking_vetoed(&cache, "gemini-2.5-pro");
        assert!(!vetoed);
        let cfg = super::GeminiConfig::new("test", "gemini-2.5-pro").unwrap();
        assert!(super::gemini_config(cfg, Some(ReasoningEffort::High), None, vetoed).is_ok());

        // Reverse conflict: detail veto beats list thinking=true.
        let cache2 = Arc::new(Mutex::new(super::GeminiThinkingCache::default()));
        super::record_gemini_thinking_detail(&cache2, &list_row);
        super::record_gemini_thinking_list(&cache2, std::slice::from_ref(&detail_row));
        let vetoed2 = super::is_gemini_thinking_vetoed(&cache2, "gemini-2.5-pro");
        assert!(vetoed2);
        let cfg2 = super::GeminiConfig::new("test", "gemini-2.5-pro").unwrap();
        assert!(super::gemini_config(cfg2, Some(ReasoningEffort::High), None, vetoed2).is_err());
    }

    #[tokio::test]
    async fn coalesced_catalog_refresh_deduplicates_concurrent_tasks() {
        let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let notify = Arc::new(tokio::sync::Notify::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let key = format!("test-coalesce-{}", std::process::id());

        for _ in 0..3 {
            let runs = Arc::clone(&runs);
            let notify = Arc::clone(&notify);
            let started = Arc::clone(&started);
            super::spawn_coalesced_catalog_refresh(key.clone(), async move {
                runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                started.notify_one();
                notify.notified().await;
            });
        }
        started.notified().await;
        tokio::task::yield_now().await;
        assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 1);
        notify.notify_waiters();
        // Wait for drop guard to clear the key so a subsequent refresh can run.
        for _ in 0..50 {
            if !super::in_flight_catalog_refreshes()
                .lock()
                .unwrap()
                .contains(&key)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            !super::in_flight_catalog_refreshes()
                .lock()
                .unwrap()
                .contains(&key)
        );
    }

    #[test]
    fn openrouter_catalog_cache_rejects_empty_superseded_generations_bounds_entries_and_survives_poison()
     {
        let cache = super::OpenRouterCatalogCache::default();
        let entry = |id: &str| super::DiscoveredModels {
            models: vec![id.into()],
            ..Default::default()
        };

        // Empty catalogs are ignored and never overwrite usable entries.
        let g0 = cache.begin_live_fetch();
        cache.store_live(
            "https://example.test/v1/models",
            super::DiscoveredModels::default(),
            g0,
        );
        assert!(cache.get("https://example.test/v1/models").is_none());

        // Newer live generations win over slower superseded responses.
        let older = cache.begin_live_fetch();
        let newer = cache.begin_live_fetch();
        cache.store_live("https://example.test/v1/models", entry("new/model"), newer);
        cache.store_live("https://example.test/v1/models", entry("old/model"), older);
        let empty_gen = cache.begin_live_fetch();
        cache.store_live(
            "https://example.test/v1/models",
            super::DiscoveredModels::default(),
            empty_gen,
        );
        let cached = cache.get("https://example.test/v1/models").unwrap();
        assert_eq!(cached.models, vec!["new/model"]);

        // Evicts oldest entries once capacity is exceeded.
        for index in 0..(super::MAX_OPENROUTER_MEMORY_CATALOGS + 2) {
            let generation = cache.begin_live_fetch();
            cache.store_live(
                &format!("https://example.test/cap-{index}/models"),
                entry(&format!("m/{index}")),
                generation,
            );
        }
        assert_eq!(
            cache.entries.lock().unwrap().len(),
            super::MAX_OPENROUTER_MEMORY_CATALOGS
        );

        // Poisoning degrades safely to cache misses and no-op stores.
        let poisoned = cache.clone();
        let _ = std::thread::spawn(move || {
            let _guard = poisoned.entries.lock().unwrap();
            panic!("poison openrouter catalog cache");
        })
        .join();
        assert!(cache.get("https://example.test/cap-9/models").is_none());
        let after = cache.begin_live_fetch();
        cache.store_live("https://example.test/after-poison", entry("m/after"), after);
    }

    #[tokio::test]
    async fn shared_catalogs_keep_proxy_subscription_sessions_isolated() {
        use axum::{Router, routing::get};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let requests = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&requests);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = Router::new().route(
            "/models",
            get(move || {
                let counter = Arc::clone(&counter);
                async move {
                    let n = counter.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        r#"{"models":[{"slug":"model-a","visibility":"list","supported_reasoning_levels":[{"effort":"low"}]}]}"#
                    } else {
                        r#"{"models":[{"slug":"model-b","visibility":"list","supported_reasoning_levels":[{"effort":"high"}]}]}"#
                    }
                }
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let instances = super::super::inference::test_support::subscription_proxy(format!(
            "http://{address}/responses"
        ));
        let runtime =
            super::SelectableAdapter::new(super::ProviderKind::OpenAiSubscription, "model-a")
                .unwrap()
                .with_inference(instances.clone());

        let first = super::SelectableAdapter::new_with_credentials_and_effort(
            super::ProviderKind::OpenAiSubscription,
            "model-a",
            Default::default(),
            Some(super::ReasoningEffort::Low),
        )
        .unwrap()
        .with_inference(instances.clone())
        .with_shared_catalogs(&runtime);
        let _s1 = super::ModelAdapter::start_session(&first, super::SessionConfig::new("s1"))
            .await
            .unwrap();

        let second = super::SelectableAdapter::new_with_credentials_and_effort(
            super::ProviderKind::OpenAiSubscription,
            "model-b",
            Default::default(),
            Some(super::ReasoningEffort::High),
        )
        .unwrap()
        .with_inference(instances)
        .with_shared_catalogs(&runtime);
        let _s2 = super::ModelAdapter::start_session(&second, super::SessionConfig::new("s2"))
            .await
            .unwrap();

        assert_eq!(requests.load(Ordering::SeqCst), 2);
        assert_eq!(first.reasoning_efforts(), vec![super::ReasoningEffort::Low]);
        assert_eq!(
            second.reasoning_efforts(),
            vec![super::ReasoningEffort::High]
        );
        server.abort();
    }
}

#[cfg(test)]
#[path = "adapter_image_tests.rs"]
mod image_tests;

#[cfg(test)]
#[path = "adapter_background_image_tests.rs"]
mod background_image_tests;

#[cfg(test)]
#[path = "inference_tests.rs"]
mod inference_tests;
