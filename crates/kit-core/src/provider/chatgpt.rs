use std::{
    collections::{HashMap, HashSet},
    future::Future,
    io::Cursor,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use agentkit_core::{DataRef, ItemKind, MetadataMap, Modality, Part, ToolOutput};
use agentkit_http::{
    Authentication, AuthenticationAttempt, AuthenticationProvider, HeaderMap, HeaderValue,
    HttpError, ResilienceConfig,
};
use agentkit_loop::{
    LoopError, ModelAdapter, ModelSession, ModelTurn, ModelTurnEvent, SessionConfig, TurnRequest,
};
use agentkit_provider_openai::{
    OpenAIResponsesAdapter, OpenAIResponsesConfig, OpenAIResponsesLimits, OpenAIResponsesSession,
    OpenAIResponsesTransport, OpenAIResponsesTurn,
};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use futures_util::StreamExt as _;
use image::{
    DynamicImage, ImageDecoder, ImageFormat, ImageReader, Limits, Rgb, RgbImage,
    codecs::jpeg::JpegEncoder, imageops::FilterType,
};
use serde_json::Value;
use zeroize::Zeroizing;

use super::{
    adapter::{ReasoningEffort, SessionPurpose, stamp_context_window, valid_model_id},
    openai_auth as auth,
};

const ENDPOINT: &str = "https://chatgpt.com/backend-api/codex/responses";
const MODELS_ENDPOINT: &str = "https://chatgpt.com/backend-api/codex/models";
const MODEL_CATALOG_CLIENT_VERSION: &str = "0.177.1";
const MAX_MODELS_BYTES: usize = 2 * 1024 * 1024;
const MAX_MODELS: usize = 1_000;
const MAX_EFFORT_PRESETS: usize = 64;
const MAX_CATALOG_MODEL_ID_BYTES: usize = 128;
const MAX_REQUEST_BYTES: usize = 32 * 1024 * 1024;
const MAX_ATTEMPT_BYTES: usize = 16 * 1024 * 1024;
const MAX_WIRE_BYTES: usize = 4 * MAX_ATTEMPT_BYTES;
const MAX_ITEMS: usize = 10_000;
const MAX_FIELD_BYTES: usize = 1024 * 1024;
const MAX_SOURCE_IMAGE_BYTES: usize = 10 * 1024 * 1024;
const MAX_DECODED_IMAGE_BYTES: u64 = 64 * 1024 * 1024;
// Match managed-file import limits; retain the independent decoded-byte bound.
const MAX_IMAGE_PIXELS: u64 = 16 * 1024 * 1024;
const MAX_IMAGE_DIMENSION: u32 = 8_192;
pub(crate) const IMAGE_DIMENSIONS_ERROR: &str = "Responses image exceeds the safe decode budget (16,777,216 pixels or 64 MiB decoded); start a new conversation with a resized image.";
pub(crate) const IMAGE_SOURCE_BYTES_ERROR: &str = "Responses image exceeds the 10 MiB source limit; start a new conversation with a smaller image.";
pub(crate) const IMAGE_DECODE_ERROR: &str = "Responses image could not be decoded within the safety limits; start a new conversation with a smaller valid PNG or JPEG image.";
const MAX_TOOL_RESULT_DEPTH: usize = 8;
const JPEG_DATA_URL_PREFIX: &str = "data:image/jpeg;base64,";
const MAX_NORMALIZED_IMAGE_BYTES: usize = ((MAX_FIELD_BYTES - JPEG_DATA_URL_PREFIX.len()) / 4) * 3;
const MAX_SUBSCRIPTION_AUTH_TIMEOUT: Duration = Duration::from_secs(30);
const MODEL_CATALOG_AUTH_TIMEOUT: Duration = Duration::from_secs(5);
const MODEL_CATALOG_BACKGROUND_TIMEOUT: Duration = Duration::from_secs(30);
const MODEL_CATALOG_RETRY_DELAY: Duration = Duration::from_secs(1);
const MODEL_CATALOG_MAX_RETRY_DELAY: Duration = Duration::from_secs(60);
const LEGACY_CONTINUATION_METADATA: &str = "openai.subscription.v1";
const CONTINUATION_METADATA: &str = "openai.responses.continuation.v1";

struct PublishedSubscriptionCatalog {
    binding: auth::CredentialBinding,
    catalog: Arc<SubscriptionModelCatalog>,
}

#[derive(Clone, Default)]
pub(crate) struct SubscriptionModelCatalogCache {
    entry: Arc<tokio::sync::Mutex<Option<SubscriptionModelCatalogCacheEntry>>>,
    /// Leaf sync snapshot mirror for nonblocking sync readers and
    /// binding-scoped checks; never held across `.await` or I/O.
    published: Arc<Mutex<Option<PublishedSubscriptionCatalog>>>,
}

struct SubscriptionModelCatalogCacheEntry {
    binding: auth::CredentialBinding,
    catalog: Arc<tokio::sync::OnceCell<(Arc<SubscriptionModelCatalog>, u64)>>,
    refreshing: bool,
}

impl SubscriptionModelCatalogCache {
    /// Replaces the leaf sync snapshot mirror and returns the previous value so
    /// callers can drop it outside both locks. Always call under `self.entry`
    /// to serialize mirror updates with entry mutations.
    fn swap_published(
        &self,
        snapshot: Option<PublishedSubscriptionCatalog>,
    ) -> Option<PublishedSubscriptionCatalog> {
        let Ok(mut guard) = self.published.lock() else {
            return snapshot;
        };
        std::mem::replace(&mut *guard, snapshot)
    }

    pub(super) fn cached(&self) -> Result<Option<Arc<SubscriptionModelCatalog>>, String> {
        let guard = self
            .published
            .lock()
            .map_err(|_| "model catalog cache is poisoned".to_string())?;
        Ok(guard.as_ref().map(|entry| Arc::clone(&entry.catalog)))
    }

    pub(super) fn cached_for_binding(
        &self,
        binding: &str,
    ) -> Option<Arc<SubscriptionModelCatalog>> {
        let guard = self.published.lock().ok()?;
        let entry = guard.as_ref()?;
        (binding_string(&entry.binding) == binding).then(|| Arc::clone(&entry.catalog))
    }

    /// Nonblocking picker snapshot. Requests recheck the authenticated binding.
    pub(crate) fn efforts(&self, model: &str) -> Option<Vec<ReasoningEffort>> {
        Some(self.cached().ok()??.efforts.get(model)?.presets.clone())
    }

    pub(crate) fn efforts_for_binding(
        &self,
        binding: &str,
        model: &str,
    ) -> Option<Vec<ReasoningEffort>> {
        Some(
            self.cached_for_binding(binding)?
                .efforts
                .get(model)?
                .presets
                .clone(),
        )
    }

    /// Replace the cached snapshot only when the live binding still matches.
    async fn publish_if_same_binding(
        &self,
        binding: &auth::CredentialBinding,
        catalog: Arc<SubscriptionModelCatalog>,
        cached_at_secs: u64,
    ) {
        let (retired, prev_published) = {
            let mut entry = self.entry.lock().await;
            if let Some(current) = entry.as_mut()
                && current.binding == *binding
            {
                let replacing_usable_with_empty = catalog.visible_models.is_empty()
                    && current
                        .catalog
                        .get()
                        .is_some_and(|(existing, _)| !existing.visible_models.is_empty());
                if replacing_usable_with_empty {
                    current.refreshing = false;
                    (None, None)
                } else {
                    let prev_published = self.swap_published(Some(PublishedSubscriptionCatalog {
                        binding: binding.clone(),
                        catalog: Arc::clone(&catalog),
                    }));
                    let cell = Arc::new(tokio::sync::OnceCell::from((catalog, cached_at_secs)));
                    let retired = entry.replace(SubscriptionModelCatalogCacheEntry {
                        binding: binding.clone(),
                        catalog: cell,
                        refreshing: false,
                    });
                    (retired, prev_published)
                }
            } else {
                (None, None)
            }
        };
        drop(prev_published);
        drop(retired);
    }

    async fn clear_refreshing(&self, binding: &auth::CredentialBinding) {
        let mut entry = self.entry.lock().await;
        if let Some(current) = entry.as_mut()
            && current.binding == *binding
        {
            current.refreshing = false;
        }
    }

    #[cfg(test)]
    async fn get_or_try_init<F, Fut>(
        &self,
        binding: &auth::CredentialBinding,
        init: F,
    ) -> Result<Arc<SubscriptionModelCatalog>, LoopError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<SubscriptionModelCatalog, LoopError>>,
    {
        self.get_or_try_init_timed(binding, || async {
            let catalog = init().await?;
            Ok((catalog, super::catalog_cache::now_secs()))
        })
        .await
        .map(|(catalog, _)| catalog)
    }

    async fn get_or_try_init_timed<F, Fut>(
        &self,
        binding: &auth::CredentialBinding,
        init: F,
    ) -> Result<(Arc<SubscriptionModelCatalog>, bool), LoopError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(SubscriptionModelCatalog, u64), LoopError>>,
    {
        // Construct any replacement before publishing it; initialization and
        // retired-value drops run outside the guard. Cancellation leaves either
        // binding's complete cell, and OnceCell retries failed or cancelled init.
        let now = super::catalog_cache::now_secs();
        let (catalog, retired, trigger_refresh, prev_published) = {
            let mut entry = self.entry.lock().await;
            let binding_changed = entry
                .as_ref()
                .is_some_and(|current| current.binding != *binding);
            let state = entry.as_ref().and_then(|current| {
                if current.binding != *binding {
                    return None;
                }
                let freshness = current
                    .catalog
                    .get()
                    .map(|(_, ts)| super::catalog_cache::classify_timestamp(*ts, now));
                Some((freshness, current.refreshing))
            });
            match state {
                // Expired (both live and disk snapshots expire past STALE_TTL).
                Some((Some(None), _)) | None => {
                    let prev_published =
                        binding_changed.then(|| self.swap_published(None)).flatten();
                    let catalog = Arc::new(tokio::sync::OnceCell::new());
                    let replacement = SubscriptionModelCatalogCacheEntry {
                        binding: binding.clone(),
                        catalog: Arc::clone(&catalog),
                        refreshing: false,
                    };
                    (catalog, entry.replace(replacement), false, prev_published)
                }
                Some((Some(Some(super::catalog_cache::CacheFreshness::Stale)), false)) => {
                    if let Some(current) = entry.as_mut() {
                        current.refreshing = true;
                        (Arc::clone(&current.catalog), None, true, None)
                    } else {
                        let catalog = Arc::new(tokio::sync::OnceCell::new());
                        let replacement = SubscriptionModelCatalogCacheEntry {
                            binding: binding.clone(),
                            catalog: Arc::clone(&catalog),
                            refreshing: false,
                        };
                        (catalog, entry.replace(replacement), false, None)
                    }
                }
                Some(_) => {
                    if let Some(current) = entry.as_ref() {
                        (Arc::clone(&current.catalog), None, false, None)
                    } else {
                        let catalog = Arc::new(tokio::sync::OnceCell::new());
                        let replacement = SubscriptionModelCatalogCacheEntry {
                            binding: binding.clone(),
                            catalog: Arc::clone(&catalog),
                            refreshing: false,
                        };
                        (catalog, entry.replace(replacement), false, None)
                    }
                }
            }
        };
        drop(prev_published);
        drop(retired);
        let (cat, ts) = catalog
            .get_or_try_init(|| async {
                let (cat, ts) = init().await?;
                Ok::<_, LoopError>((Arc::new(cat), ts))
            })
            .await?;
        let (should_refresh, prev_published) = {
            let mut entry = self.entry.lock().await;
            let same_cell = entry.as_ref().is_some_and(|current| {
                current.binding == *binding && Arc::ptr_eq(&current.catalog, &catalog)
            });
            let prev_published = if same_cell {
                self.swap_published(Some(PublishedSubscriptionCatalog {
                    binding: binding.clone(),
                    catalog: Arc::clone(cat),
                }))
            } else {
                None
            };
            let should_refresh = if trigger_refresh {
                true
            } else if super::catalog_cache::classify_timestamp(
                *ts,
                super::catalog_cache::now_secs(),
            ) == Some(super::catalog_cache::CacheFreshness::Stale)
            {
                if let Some(current) = entry.as_mut()
                    && current.binding == *binding
                    && !current.refreshing
                {
                    current.refreshing = true;
                    true
                } else {
                    false
                }
            } else {
                false
            };
            (should_refresh, prev_published)
        };
        drop(prev_published);
        Ok((Arc::clone(cat), should_refresh))
    }
}

#[derive(Debug, Default)]
pub(crate) struct SubscriptionModelCatalog {
    context_windows: HashMap<String, u64>,
    visible_models: Vec<String>,
    known_models: HashSet<String>,
    efforts: HashMap<String, ModelEfforts>,
    from_disk: bool,
}

#[derive(Debug)]
struct ModelEfforts {
    presets: Vec<ReasoningEffort>,
    persistent: bool,
    multi_agent: Option<ReasoningEffort>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct CachedSubscriptionCatalog {
    context_windows: HashMap<String, u64>,
    visible_models: Vec<String>,
    known_models: HashSet<String>,
    efforts: HashMap<String, CachedModelEfforts>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct CachedModelEfforts {
    presets: Vec<String>,
    persistent: bool,
    multi_agent: Option<String>,
}

impl From<&SubscriptionModelCatalog> for CachedSubscriptionCatalog {
    fn from(catalog: &SubscriptionModelCatalog) -> Self {
        Self {
            context_windows: catalog.context_windows.clone(),
            visible_models: catalog.visible_models.clone(),
            known_models: catalog.known_models.clone(),
            efforts: catalog
                .efforts
                .iter()
                .map(|(model, efforts)| {
                    (
                        model.clone(),
                        CachedModelEfforts {
                            presets: efforts
                                .presets
                                .iter()
                                .map(|effort| effort.wire_id().to_owned())
                                .collect(),
                            persistent: efforts.persistent,
                            multi_agent: efforts
                                .multi_agent
                                .map(|effort| effort.wire_id().to_owned()),
                        },
                    )
                })
                .collect(),
        }
    }
}

impl CachedSubscriptionCatalog {
    fn into_catalog(self) -> SubscriptionModelCatalog {
        SubscriptionModelCatalog {
            context_windows: self.context_windows,
            visible_models: self.visible_models,
            known_models: self.known_models,
            efforts: self
                .efforts
                .into_iter()
                .map(|(model, efforts)| {
                    let presets = efforts
                        .presets
                        .into_iter()
                        .filter_map(|id| ReasoningEffort::from_wire(&id).ok())
                        .collect();
                    let multi_agent = efforts
                        .multi_agent
                        .and_then(|id| ReasoningEffort::from_wire(&id).ok());
                    (
                        model,
                        ModelEfforts {
                            presets,
                            persistent: efforts.persistent,
                            multi_agent,
                        },
                    )
                })
                .collect(),
            from_disk: true,
        }
    }
}

impl ModelEfforts {
    fn for_modes(&self, modes: crate::ExecutionModes) -> Option<ReasoningEffort> {
        // Codex resolves the catalog preset `persistent` to the Responses API
        // wire value `disabled`; it need not be a separate picker preset.
        if modes.persistent && self.persistent {
            return ReasoningEffort::from_wire("disabled").ok();
        }
        if !modes.ultra {
            return None;
        }
        self.multi_agent
            .filter(|effort| self.presets.contains(effort) && effort.wire_id() != "disabled")
            .or_else(|| {
                ["max", "xhigh", "high"].into_iter().find_map(|id| {
                    self.presets
                        .iter()
                        .copied()
                        .find(|effort| effort.wire_id() == id)
                })
            })
    }
}

impl SubscriptionModelCatalog {
    pub(super) fn is_from_disk(&self) -> bool {
        self.from_disk
    }

    pub(super) fn supports_effort(&self, model: &str, effort: ReasoningEffort) -> bool {
        self.efforts
            .get(model)
            .map_or(!matches!(effort, ReasoningEffort::Custom(_)), |levels| {
                levels.presets.contains(&effort)
            })
    }

    pub(crate) fn context_windows(&self) -> &HashMap<String, u64> {
        &self.context_windows
    }

    pub(crate) fn visible_models(&self) -> &[String] {
        &self.visible_models
    }

    pub(crate) fn known_models(&self) -> &HashSet<String> {
        &self.known_models
    }
}

fn subscription_resilience() -> ResilienceConfig {
    crate::request_budget::RequestBudget::current().subscription_resilience()
}

#[derive(Clone, Debug)]
pub struct SubscriptionConfig {
    pub model: String,
    pub credential_storage: crate::credentials::CredentialStorage,
}

impl SubscriptionConfig {
    pub fn new(model: String) -> Result<Self, String> {
        if !valid_model_id(&model) {
            return Err("model name is outside canonical bounds".into());
        }
        Ok(Self {
            model,
            credential_storage: Default::default(),
        })
    }

    pub(crate) fn with_credential_storage(
        mut self,
        storage: crate::credentials::CredentialStorage,
    ) -> Self {
        self.credential_storage = storage;
        self
    }
}

/// Where subscription requests go.
#[derive(Clone)]
enum Route {
    /// chatgpt.com, with Kit's own OpenAI login.
    Native,
    /// A proxy that holds the ChatGPT accounts, such as agent machinery,
    /// and chooses one for each request. Kit holds only the proxy's token,
    /// so no ChatGPT account ID is sent and sessions bind to the proxy.
    Proxy(Arc<Proxy>),
}

struct Proxy {
    endpoint: String,
    authentication: Authentication,
    binding: auth::CredentialBinding,
}

fn proxy_headers_fingerprint(headers: &reqwest::header::HeaderMap) -> Option<String> {
    if headers.is_empty() {
        return None;
    }
    let mut pairs: Vec<(&str, &[u8])> = headers
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_bytes()))
        .collect();
    pairs.sort_unstable();
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"proxy-headers-v1");
    for (name, value) in pairs {
        hasher.update(&(name.len() as u64).to_le_bytes());
        hasher.update(name.as_bytes());
        hasher.update(&(value.len() as u64).to_le_bytes());
        hasher.update(value);
    }
    Some(hasher.finalize().to_hex().to_string())
}

#[derive(Clone)]
pub struct OpenAiSubscriptionAdapter {
    route: Route,
    config: SubscriptionConfig,
    reasoning_effort: Option<ReasoningEffort>,
    execution_modes: crate::ExecutionModes,
    catalog_client: ModelCatalogClient,
    responses_client: agentkit_http::Http,
    model_catalog: SubscriptionModelCatalogCache,
}

impl OpenAiSubscriptionAdapter {
    pub fn new(config: SubscriptionConfig) -> Result<Self, String> {
        Self::new_with_reasoning_effort(config, None)
    }

    pub(crate) fn new_with_reasoning_effort(
        config: SubscriptionConfig,
        reasoning_effort: Option<ReasoningEffort>,
    ) -> Result<Self, String> {
        Self::new_with_reasoning_effort_and_catalog(
            config,
            reasoning_effort,
            SubscriptionModelCatalogCache::default(),
        )
    }

    pub(crate) fn new_with_reasoning_effort_and_catalog(
        config: SubscriptionConfig,
        reasoning_effort: Option<ReasoningEffort>,
        model_catalog: SubscriptionModelCatalogCache,
    ) -> Result<Self, String> {
        static SUBSCRIPTION_HTTP_CLIENT: crate::http_client::SharedHttpClient =
            crate::http_client::SharedHttpClient::new();
        let client = SUBSCRIPTION_HTTP_CLIENT.get_or_try_init(|| {
            reqwest::Client::builder()
                // The Responses transport accounts for wire bytes before parsing SSE.
                .no_gzip()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10))
                .user_agent(concat!("kit/", env!("CARGO_PKG_VERSION")))
                .build()
                .map_err(|_| "could not build OpenAI subscription client".to_owned())
        })?;
        let catalog_client = ModelCatalogClient {
            client: client.clone(),
            endpoint: MODELS_ENDPOINT.to_owned(),
        };
        let responses_client =
            crate::request_budget::RequestBudget::current().inference_client(client);
        Ok(Self {
            route: Route::Native,
            config,
            reasoning_effort,
            execution_modes: Default::default(),
            catalog_client,
            responses_client,
            model_catalog,
        })
    }

    pub fn with_execution_modes(mut self, modes: crate::ExecutionModes) -> Self {
        self.execution_modes = modes;
        self
    }

    fn mode_hint(&self, catalog: &SubscriptionModelCatalog) -> Option<ReasoningEffort> {
        catalog
            .efforts
            .get(&self.config.model)?
            .for_modes(self.execution_modes)
    }

    async fn start_responses(
        &self,
        config: OpenAIResponsesConfig,
        session: SessionConfig,
        purpose: SessionPurpose,
    ) -> Result<(OpenAIResponsesSession, Option<Box<PendingModeHint>>), LoopError> {
        let modes = self.execution_modes;
        let client = super::retry::with_terminal_log(
            self.responses_client.clone(),
            session.session_id.to_string(),
            "openai-subscription",
            purpose.diagnostic_name(&session),
        );
        let pending = (purpose == SessionPurpose::Foreground
            && self.reasoning_effort.is_none()
            && config.reasoning_effort.is_none()
            && (modes.persistent || modes.ultra))
            .then(|| {
                Box::new(PendingModeHint {
                    config: config.clone(),
                    session: session.clone(),
                    client: client.clone(),
                    retry_observer: None,
                })
            });
        let adapter = OpenAIResponsesAdapter::with_client(config, client);
        let inner = adapter.start_session(session).await?;
        Ok((inner, pending))
    }

    async fn resolve_effort(
        &self,
        lookup: impl Future<Output = Result<Arc<SubscriptionModelCatalog>, LoopError>>,
    ) -> Result<Option<ReasoningEffort>, LoopError> {
        let modes = self.execution_modes;
        if self.reasoning_effort == Some(ReasoningEffort::ProviderDefault)
            || (self.reasoning_effort.is_none() && !modes.persistent && !modes.ultra)
        {
            return Ok(None);
        }
        // Check cold starts too. Only the three legacy levels can be sent
        // without a catalog when discovery fails.
        let result = tokio::time::timeout(MODEL_CATALOG_AUTH_TIMEOUT, lookup)
            .await
            .map_err(|_| protocol("OpenAI model catalog lookup timed out"))
            .and_then(|catalog| catalog);
        let catalog = match result {
            Ok(catalog) => catalog,
            Err(error) if matches!(self.reasoning_effort, Some(ReasoningEffort::Custom(_))) => {
                return Err(error);
            }
            Err(_) => return Ok(self.reasoning_effort),
        };
        let Some(effort) = self.reasoning_effort else {
            return Ok(self.mode_hint(&catalog));
        };
        if catalog.supports_effort(&self.config.model, effort) {
            return Ok(Some(effort));
        }
        if catalog.is_from_disk() {
            match self.model_catalog_live().await {
                Ok(live) if live.supports_effort(&self.config.model, effort) => {
                    return Ok(Some(effort));
                }
                Ok(_) => {}
                Err(error) if matches!(effort, ReasoningEffort::Custom(_)) => return Err(error),
                Err(_) => return Ok(Some(effort)),
            }
        }
        Err(LoopError::Provider(format!(
            "OpenAI model {} does not advertise reasoning effort {}",
            self.config.model,
            effort.as_str()
        )))
    }

    async fn fetch_live_with_credentials(
        catalog_client: &ModelCatalogClient,
        storage: &crate::credentials::CredentialStorage,
        credentials: &auth::TokenRecord,
        binding: &auth::CredentialBinding,
        timeout: Duration,
        deadline: std::time::Instant,
    ) -> Result<SubscriptionModelCatalog, LoopError> {
        match catalog_client.fetch(credentials, timeout).await {
            Err(CatalogFetchError { refused: true, .. }) => {
                let storage = storage.clone();
                let rejected = credentials.clone();
                let fresh = tokio::task::spawn_blocking(move || {
                    auth::refresh_after_unauthorized(&storage, rejected.access_token(), deadline)
                })
                .await
                .map_err(|_| LoopError::Provider("OpenAI authentication worker failed".into()))?
                .map_err(|error| LoopError::Provider(error.to_string()))?;
                // A concurrent login can replace even the same account's cache binding.
                let actual = fresh
                    .binding()
                    .map_err(|error| LoopError::Provider(error.to_string()))?;
                if &actual != binding {
                    return Err(protocol("OpenAI credentials changed during catalog lookup"));
                }
                catalog_client
                    .fetch(&fresh, timeout)
                    .await
                    .map_err(|error| error.error)
            }
            result => result.map_err(|error| error.error),
        }
    }

    async fn fetch_live_through_proxy(
        catalog_client: &ModelCatalogClient,
        proxy: &Proxy,
        timeout: Duration,
    ) -> Result<(SubscriptionModelCatalog, reqwest::header::HeaderMap), LoopError> {
        let attempt = authenticate_proxy(proxy, None, timeout).await?;
        let mut headers = attempt.headers().clone();
        let catalog = match catalog_client.fetch_with(headers.clone(), timeout).await {
            // Like a refused response, a refused catalog request asks
            // for a fresh token once.
            Err(CatalogFetchError { refused: true, .. }) => {
                let retry = authenticate_proxy(proxy, Some(&attempt), timeout).await?;
                headers = retry.headers().clone();
                catalog_client
                    .fetch_with(headers.clone(), timeout)
                    .await
                    .map_err(|error| error.error)?
            }
            result => result.map_err(|error| error.error)?,
        };
        Ok((catalog, headers))
    }

    async fn catalog_with_credentials(
        &self,
        credentials: &auth::TokenRecord,
        binding: &auth::CredentialBinding,
        timeout: Duration,
    ) -> Result<Arc<SubscriptionModelCatalog>, LoopError> {
        let deadline = auth::checked_deadline(timeout)
            .map_err(|error| LoopError::Provider(error.to_string()))?;
        let cache_key = super::catalog_cache::cache_key(&[
            b"openai-subscription",
            self.catalog_client.endpoint.as_bytes(),
            binding.account_id.as_bytes(),
            binding.generation.as_bytes(),
        ]);
        let lookup = self.model_catalog.get_or_try_init_timed(binding, || async {
            if let Some((cached, _freshness, ts)) = super::catalog_cache::load_with_timestamp::<
                CachedSubscriptionCatalog,
            >(
                &self.catalog_client.endpoint, &cache_key
            ) {
                return Ok((cached.into_catalog(), ts));
            }
            let catalog = Self::fetch_live_with_credentials(
                &self.catalog_client,
                &self.config.credential_storage,
                credentials,
                binding,
                timeout,
                deadline,
            )
            .await?;
            let now = super::catalog_cache::now_secs();
            if !catalog.visible_models.is_empty() {
                super::catalog_cache::store(
                    &self.catalog_client.endpoint,
                    &cache_key,
                    &CachedSubscriptionCatalog::from(&catalog),
                );
            }
            Ok((catalog, now))
        });
        let (catalog, should_refresh) =
            tokio::time::timeout_at(deadline.into(), lookup)
                .await
                .map_err(|_| protocol("OpenAI model catalog lookup timed out"))??;
        if should_refresh {
            let client = self.catalog_client.clone();
            let storage = self.config.credential_storage.clone();
            let creds = credentials.clone();
            let binding_owned = binding.clone();
            let mem_cache = self.model_catalog.clone();
            let key = cache_key.clone();
            tokio::spawn(async move {
                let refreshed = match auth::checked_deadline(MODEL_CATALOG_AUTH_TIMEOUT) {
                    Ok(bg_deadline) => {
                        Self::fetch_live_with_credentials(
                            &client,
                            &storage,
                            &creds,
                            &binding_owned,
                            MODEL_CATALOG_AUTH_TIMEOUT,
                            bg_deadline,
                        )
                        .await
                    }
                    Err(_) => Err(protocol("OpenAI model catalog refresh deadline failed")),
                };
                match refreshed {
                    Ok(fresh) if !fresh.visible_models.is_empty() => {
                        let now = super::catalog_cache::now_secs();
                        super::catalog_cache::store(
                            &client.endpoint,
                            &key,
                            &CachedSubscriptionCatalog::from(&fresh),
                        );
                        mem_cache
                            .publish_if_same_binding(&binding_owned, Arc::new(fresh), now)
                            .await;
                    }
                    Ok(_) | Err(_) => mem_cache.clear_refreshing(&binding_owned).await,
                }
            });
        }
        Ok(catalog)
    }

    /// Sends requests through a proxy at `endpoint` (its Responses URL)
    /// instead of chatgpt.com. The model catalog is the sibling `models` URL.
    pub(crate) fn with_proxy(
        mut self,
        endpoint: &str,
        authentication: Authentication,
    ) -> Result<Self, String> {
        let models = endpoint
            .strip_suffix("/responses")
            .map(|base| format!("{base}/models"))
            .ok_or("subscription proxy endpoint must end in /responses")?;
        self.catalog_client.endpoint = models;
        self.route = Route::Proxy(Arc::new(Proxy {
            endpoint: endpoint.to_owned(),
            authentication,
            binding: auth::CredentialBinding {
                account_id: format!("proxy:{endpoint}"),
                generation: "proxy".into(),
            },
        }));
        Ok(self)
    }

    async fn catalog_through_proxy(
        &self,
        proxy: &Proxy,
        timeout: Duration,
    ) -> Result<Arc<SubscriptionModelCatalog>, LoopError> {
        let (catalog, should_refresh) = self
            .model_catalog
            .get_or_try_init_timed(&proxy.binding, || async {
                let attempt = authenticate_proxy(proxy, None, timeout).await?;
                let cache_key = proxy_headers_fingerprint(attempt.headers()).map(|fp| {
                    super::catalog_cache::cache_key(&[
                        b"openai-subscription-proxy",
                        self.catalog_client.endpoint.as_bytes(),
                        fp.as_bytes(),
                    ])
                });
                if let Some(key) = cache_key.as_deref()
                    && let Some((cached, _freshness, ts)) =
                        super::catalog_cache::load_with_timestamp::<CachedSubscriptionCatalog>(
                            &self.catalog_client.endpoint,
                            key,
                        )
                {
                    return Ok((cached.into_catalog(), ts));
                }
                let catalog = match self
                    .catalog_client
                    .fetch_with(attempt.headers().clone(), timeout)
                    .await
                {
                    Err(CatalogFetchError { refused: true, .. }) => {
                        let retry = authenticate_proxy(proxy, Some(&attempt), timeout).await?;
                        let retry_key = proxy_headers_fingerprint(retry.headers()).map(|fp| {
                            super::catalog_cache::cache_key(&[
                                b"openai-subscription-proxy",
                                self.catalog_client.endpoint.as_bytes(),
                                fp.as_bytes(),
                            ])
                        });
                        let fresh = self
                            .catalog_client
                            .fetch_with(retry.headers().clone(), timeout)
                            .await
                            .map_err(|error| error.error)?;
                        if let Some(key) = retry_key.as_deref() {
                            super::catalog_cache::store(
                                &self.catalog_client.endpoint,
                                key,
                                &CachedSubscriptionCatalog::from(&fresh),
                            );
                        }
                        return Ok((fresh, super::catalog_cache::now_secs()));
                    }
                    result => result.map_err(|error| error.error)?,
                };
                let now = super::catalog_cache::now_secs();
                if let Some(key) = cache_key.as_deref() {
                    super::catalog_cache::store(
                        &self.catalog_client.endpoint,
                        key,
                        &CachedSubscriptionCatalog::from(&catalog),
                    );
                }
                Ok((catalog, now))
            })
            .await?;
        if should_refresh {
            let client = self.catalog_client.clone();
            let bg_proxy = Proxy {
                endpoint: proxy.endpoint.clone(),
                authentication: proxy.authentication.clone(),
                binding: proxy.binding.clone(),
            };
            let mem_cache = self.model_catalog.clone();
            tokio::spawn(async move {
                match Self::fetch_live_through_proxy(&client, &bg_proxy, MODEL_CATALOG_AUTH_TIMEOUT)
                    .await
                {
                    Ok((fresh, headers)) if !fresh.visible_models.is_empty() => {
                        let now = super::catalog_cache::now_secs();
                        if let Some(fp) = proxy_headers_fingerprint(&headers) {
                            let key = super::catalog_cache::cache_key(&[
                                b"openai-subscription-proxy",
                                client.endpoint.as_bytes(),
                                fp.as_bytes(),
                            ]);
                            super::catalog_cache::store(
                                &client.endpoint,
                                &key,
                                &CachedSubscriptionCatalog::from(&fresh),
                            );
                        }
                        mem_cache
                            .publish_if_same_binding(&bg_proxy.binding, Arc::new(fresh), now)
                            .await;
                    }
                    Ok(_) | Err(_) => mem_cache.clear_refreshing(&bg_proxy.binding).await,
                }
            });
        }
        Ok(catalog)
    }

    /// Live catalog lookup bypassing disk cache; updates both memory and disk on success.
    pub(crate) async fn model_catalog_live(
        &self,
    ) -> Result<Arc<SubscriptionModelCatalog>, LoopError> {
        if let Route::Proxy(proxy) = &self.route {
            let (catalog, headers) = tokio::time::timeout(
                MODEL_CATALOG_AUTH_TIMEOUT,
                Self::fetch_live_through_proxy(
                    &self.catalog_client,
                    proxy,
                    MODEL_CATALOG_AUTH_TIMEOUT,
                ),
            )
            .await
            .map_err(|_| protocol("OpenAI model catalog lookup timed out"))??;
            let now = super::catalog_cache::now_secs();
            if !catalog.visible_models.is_empty()
                && let Some(fp) = proxy_headers_fingerprint(&headers)
            {
                let key = super::catalog_cache::cache_key(&[
                    b"openai-subscription-proxy",
                    self.catalog_client.endpoint.as_bytes(),
                    fp.as_bytes(),
                ]);
                super::catalog_cache::store(
                    &self.catalog_client.endpoint,
                    &key,
                    &CachedSubscriptionCatalog::from(&catalog),
                );
            }
            let arc = Arc::new(catalog);
            self.model_catalog
                .publish_if_same_binding(&proxy.binding, Arc::clone(&arc), now)
                .await;
            return Ok(arc);
        }

        let deadline = auth::checked_deadline(MODEL_CATALOG_AUTH_TIMEOUT)
            .map_err(|error| LoopError::Provider(error.to_string()))?;
        let credentials = load_credentials(
            self.config.credential_storage.clone(),
            MODEL_CATALOG_AUTH_TIMEOUT,
        )
        .await?;
        let binding = credentials
            .binding()
            .map_err(|error| LoopError::Provider(error.to_string()))?;
        let catalog = tokio::time::timeout_at(
            deadline.into(),
            Self::fetch_live_with_credentials(
                &self.catalog_client,
                &self.config.credential_storage,
                &credentials,
                &binding,
                MODEL_CATALOG_AUTH_TIMEOUT,
                deadline,
            ),
        )
        .await
        .map_err(|_| protocol("OpenAI model catalog lookup timed out"))??;
        let now = super::catalog_cache::now_secs();
        let key = super::catalog_cache::cache_key(&[
            b"openai-subscription",
            self.catalog_client.endpoint.as_bytes(),
            binding.account_id.as_bytes(),
            binding.generation.as_bytes(),
        ]);
        if !catalog.visible_models.is_empty() {
            super::catalog_cache::store(
                &self.catalog_client.endpoint,
                &key,
                &CachedSubscriptionCatalog::from(&catalog),
            );
        }
        let arc = Arc::new(catalog);
        self.model_catalog
            .publish_if_same_binding(&binding, Arc::clone(&arc), now)
            .await;
        Ok(arc)
    }

    /// Best-effort cold-start warmup matching native `start_session`'s
    /// post-credential catalog timeout so joining the shared `OnceCell` never
    /// shortens a foreground session's catalog budget.
    pub(super) async fn prefetch_native_catalog(&self) -> Result<(), LoopError> {
        if !matches!(self.route, Route::Native) {
            return Ok(());
        }
        let credentials = load_credentials(
            self.config.credential_storage.clone(),
            MODEL_CATALOG_AUTH_TIMEOUT,
        )
        .await?;
        let binding = credentials
            .binding()
            .map_err(|error| LoopError::Provider(error.to_string()))?;
        let _ = self
            .catalog_with_credentials(&credentials, &binding, MODEL_CATALOG_AUTH_TIMEOUT)
            .await?;
        Ok(())
    }

    /// Foreground lookup: bounded as a whole, including waiting on a background
    /// discovery that is already initializing the shared cache.
    pub(crate) async fn model_catalog(&self) -> Result<Arc<SubscriptionModelCatalog>, LoopError> {
        self.model_catalog_with_binding()
            .await
            .map(|(catalog, _)| catalog)
    }

    pub(super) async fn model_catalog_with_binding(
        &self,
    ) -> Result<(Arc<SubscriptionModelCatalog>, String), LoopError> {
        if let Route::Proxy(proxy) = &self.route {
            // Bounded like the native lookup, so session setup never waits
            // on a slow token command. The command outlives this wait and
            // caches its token, so a later lookup picks it up.
            let catalog = tokio::time::timeout(
                MODEL_CATALOG_AUTH_TIMEOUT,
                self.catalog_through_proxy(proxy, MODEL_CATALOG_AUTH_TIMEOUT),
            )
            .await
            .map_err(|_| LoopError::Provider("OpenAI model catalog lookup timed out".into()))??;
            return Ok((catalog, binding_string(&proxy.binding)));
        }
        tokio::time::timeout(MODEL_CATALOG_AUTH_TIMEOUT, async {
            let credentials = load_credentials(
                self.config.credential_storage.clone(),
                MODEL_CATALOG_AUTH_TIMEOUT,
            )
            .await?;
            let binding = credentials
                .binding()
                .map_err(|error| LoopError::Provider(error.to_string()))?;
            let catalog = self
                .catalog_with_credentials(&credentials, &binding, MODEL_CATALOG_AUTH_TIMEOUT)
                .await?;
            Ok((catalog, binding_string(&binding)))
        })
        .await
        .map_err(|_| LoopError::Provider("OpenAI model catalog lookup timed out".into()))?
    }
}

impl ModelAdapter for OpenAiSubscriptionAdapter {
    type Session = OpenAiSubscriptionSession;

    async fn start_session(&self, session: SessionConfig) -> Result<Self::Session, LoopError> {
        self.start_subscription(session, SessionPurpose::Foreground)
            .await
    }

    fn provider_name(&self) -> Option<&str> {
        Some("openai-subscription")
    }
}

impl OpenAiSubscriptionAdapter {
    pub(super) async fn start_subscription(
        &self,
        session: SessionConfig,
        purpose: SessionPurpose,
    ) -> Result<OpenAiSubscriptionSession, LoopError> {
        let session_id = session.session_id.to_string();
        if session_id.is_empty() || session_id.len() > 256 || !session_id.is_ascii() {
            return Err(protocol("session ID is outside canonical bounds"));
        }
        let resilience = purpose.resilience(subscription_resilience());
        if let Route::Proxy(proxy) = &self.route {
            let effort = match purpose {
                SessionPurpose::Title => None,
                SessionPurpose::Foreground => {
                    self.resolve_effort(
                        self.catalog_through_proxy(proxy, MODEL_CATALOG_AUTH_TIMEOUT),
                    )
                    .await?
                }
            };
            let authentication_binding = binding_string(&proxy.binding);
            let authentication =
                purpose.authentication(Authentication::new(ProxyAuthenticationProvider {
                    inner: proxy.authentication.clone(),
                    binding: authentication_binding.clone(),
                }));
            let config = subscription_responses_config(
                &proxy.endpoint,
                self.config.model.clone(),
                authentication,
                resilience,
                PROGRESS_TIMEOUT,
                effort,
            );
            let (inner, pending_hint) = self.start_responses(config, session, purpose).await?;
            return Ok(OpenAiSubscriptionSession {
                inner,
                pending_hint,
                context_window: match purpose {
                    SessionPurpose::Title => Default::default(),
                    SessionPurpose::Foreground => {
                        ContextWindowDiscovery::start_proxy(self.clone(), proxy.clone())
                    }
                },
                authentication_binding,
                image_cache: ImageNormalizationCache::default(),
                system_prompt_cache: super::adapter::SystemPromptProjectionCache::default(),
            });
        }
        let credentials = load_credentials(
            self.config.credential_storage.clone(),
            auth_timeout(&resilience),
        )
        .await?;
        let binding = credentials
            .binding()
            .map_err(|error| LoopError::Provider(error.to_string()))?;
        let authentication_binding = binding_string(&binding);
        let (model, effort) = match purpose {
            SessionPurpose::Title => {
                let cached = self
                    .model_catalog
                    .cached_for_binding(&authentication_binding);
                let model = "gpt-6-luna";
                if cached.as_ref().is_some_and(|c| {
                    !c.visible_models.is_empty() && !c.visible_models.iter().any(|id| id == model)
                }) {
                    (self.config.model.clone(), None)
                } else {
                    let low = ReasoningEffort::Low;
                    let supported = cached
                        .as_ref()
                        .is_none_or(|c| c.supports_effort(model, low));
                    (model.to_owned(), supported.then_some(low))
                }
            }
            SessionPurpose::Foreground => (
                self.config.model.clone(),
                self.resolve_effort(self.catalog_with_credentials(
                    &credentials,
                    &binding,
                    MODEL_CATALOG_AUTH_TIMEOUT,
                ))
                .await?,
            ),
        };
        let authentication =
            purpose.authentication(Authentication::new(OpenAiAuthenticationProvider {
                credential_storage: self.config.credential_storage.clone(),
                binding: binding.clone(),
                timeout: auth_timeout(&resilience),
            }));
        let config = subscription_responses_config(
            ENDPOINT,
            model,
            authentication,
            resilience,
            PROGRESS_TIMEOUT,
            effort,
        );
        let (inner, pending_hint) = self.start_responses(config, session, purpose).await?;
        Ok(OpenAiSubscriptionSession {
            inner,
            pending_hint,
            context_window: match purpose {
                SessionPurpose::Title => Default::default(),
                SessionPurpose::Foreground => {
                    ContextWindowDiscovery::start(self.clone(), credentials, binding)
                }
            },
            authentication_binding,
            image_cache: ImageNormalizationCache::default(),
            system_prompt_cache: super::adapter::SystemPromptProjectionCache::default(),
        })
    }
}

// Pings keep a stalled request's socket alive, so the idle timeout never fires. This limit
// ignores the request budget: a healthy model may reason quietly for longer than the
// shortened idle timeout of a small budget, and the budget still ends the request.
const PROGRESS_TIMEOUT: Duration = Duration::from_secs(300);

// A stuck response looks like quiet reasoning, so a second copy races it instead of
// replacing it. Healthy requests stayed quiet for up to 109 s at medium effort, 162 s
// at high and 236 s above it, where a copy would come too late to be worth sending.
fn hedge_delay(effort: Option<ReasoningEffort>) -> Option<Duration> {
    match effort {
        Some(ReasoningEffort::Low | ReasoningEffort::Medium) => Some(Duration::from_secs(120)),
        Some(ReasoningEffort::High | ReasoningEffort::ProviderDefault) | None => {
            Some(Duration::from_secs(180))
        }
        Some(ReasoningEffort::Custom(_)) => None,
    }
}

// Keep subscription transport policy private; other providers retain their defaults.
fn subscription_responses_config(
    endpoint: &str,
    model: String,
    authentication: Authentication,
    resilience: ResilienceConfig,
    progress_timeout: Duration,
    reasoning_effort: Option<ReasoningEffort>,
) -> OpenAIResponsesConfig {
    let mut config = OpenAIResponsesConfig::chatgpt_private(model, authentication)
        .with_endpoint(endpoint)
        .with_transport(OpenAIResponsesTransport::Auto)
        .with_progress_timeouts(Some(progress_timeout), Some(progress_timeout))
        .with_hedge_delay(hedge_delay(None))
        .with_websocket_no_proxy(true)
        .with_originator("kit")
        .with_user_agent(concat!("kit/", env!("CARGO_PKG_VERSION")))
        .with_limits(OpenAIResponsesLimits {
            max_request_bytes: MAX_REQUEST_BYTES,
            max_attempt_bytes: MAX_ATTEMPT_BYTES,
            max_wire_bytes: MAX_WIRE_BYTES,
            max_items: MAX_ITEMS,
            max_text_bytes: MAX_FIELD_BYTES,
        })
        .with_resilience(resilience);
    if let Some(effort) = reasoning_effort {
        config = with_effort(config, effort);
    }
    config
}

// Discovery can supply the effort after startup, and the hedge delay depends on it.
fn with_effort(config: OpenAIResponsesConfig, effort: ReasoningEffort) -> OpenAIResponsesConfig {
    config
        .with_reasoning_effort(effort.wire_id())
        .with_hedge_delay(hedge_delay(Some(effort)))
}

// Only the session's authenticated discovery worker publishes these values.
// A later login can replace the shared picker cache without changing them.
#[derive(Debug)]
struct DiscoveredModel {
    window: Option<u64>,
    hint: Option<ReasoningEffort>,
}

// One worker publishes once; readers never wait for discovery. The
// worker owns only the value, not this owner, so dropping the last session/turn
// aborts pending HTTP, credential loading, or retry sleep without a cycle.
#[derive(Default)]
struct ContextWindowDiscovery {
    value: Arc<OnceLock<DiscoveredModel>>,
    worker: Option<tokio::task::JoinHandle<()>>,
}

impl ContextWindowDiscovery {
    fn start(
        adapter: OpenAiSubscriptionAdapter,
        mut credentials: auth::TokenRecord,
        binding: auth::CredentialBinding,
    ) -> Arc<Self> {
        let value = Arc::new(OnceLock::new());
        let published = Arc::clone(&value);
        let worker = tokio::spawn(async move {
            let mut delay = MODEL_CATALOG_RETRY_DELAY;
            loop {
                match adapter
                    .catalog_with_credentials(
                        &credentials,
                        &binding,
                        MODEL_CATALOG_BACKGROUND_TIMEOUT,
                    )
                    .await
                {
                    Ok(catalog) => {
                        let _ = published.set(DiscoveredModel {
                            window: catalog.context_windows.get(&adapter.config.model).copied(),
                            hint: adapter.mode_hint(&catalog),
                        });
                        // A valid catalog may not advertise this model's capacity.
                        return;
                    }
                    Err(error) => {
                        tracing::debug!(%error, "context capacity discovery failed; retrying");
                    }
                }
                loop {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(MODEL_CATALOG_MAX_RETRY_DELAY);
                    match load_credentials(
                        adapter.config.credential_storage.clone(),
                        MODEL_CATALOG_AUTH_TIMEOUT,
                    )
                    .await
                    {
                        Ok(fresh) => {
                            if ensure_credential_binding(&binding, &fresh).is_err() {
                                return;
                            }
                            credentials = fresh;
                            break;
                        }
                        Err(error) => {
                            tracing::debug!(%error, "context capacity credentials unavailable; retrying");
                        }
                    }
                }
            }
        });
        Arc::new(Self {
            value,
            worker: Some(worker),
        })
    }
}

impl ContextWindowDiscovery {
    /// The proxy holds the credentials, so retries only back off.
    fn start_proxy(adapter: OpenAiSubscriptionAdapter, proxy: Arc<Proxy>) -> Arc<Self> {
        let value = Arc::new(OnceLock::new());
        let published = Arc::clone(&value);
        let worker = tokio::spawn(async move {
            let mut delay = MODEL_CATALOG_RETRY_DELAY;
            loop {
                match adapter
                    .catalog_through_proxy(&proxy, MODEL_CATALOG_BACKGROUND_TIMEOUT)
                    .await
                {
                    Ok(catalog) => {
                        let _ = published.set(DiscoveredModel {
                            window: catalog.context_windows.get(&adapter.config.model).copied(),
                            hint: adapter.mode_hint(&catalog),
                        });
                        return;
                    }
                    Err(error) => {
                        tracing::debug!(%error, "context capacity discovery failed; retrying");
                    }
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(MODEL_CATALOG_MAX_RETRY_DELAY);
            }
        });
        Arc::new(Self {
            value,
            worker: Some(worker),
        })
    }
}

impl Drop for ContextWindowDiscovery {
    fn drop(&mut self) {
        if let Some(worker) = &self.worker {
            worker.abort();
        }
    }
}

// Responses fixes effort at session creation. Keep the original authentication
// provider and session identity for a one-time rebuild after discovery.
struct PendingModeHint {
    config: OpenAIResponsesConfig,
    session: SessionConfig,
    client: agentkit_http::Http,
    retry_observer: Option<Arc<dyn agentkit_loop::RetryObserver>>,
}

const MAX_IMAGE_CACHE_ENTRIES: usize = 16;
const MAX_IMAGE_CACHE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, PartialEq, Eq)]
struct ImageCacheKey {
    digest: blake3::Hash,
    raw_text: bool,
    mime_type: String,
    exceeds_wire_budget: bool,
}

#[derive(Clone)]
enum CachedNormalizedImage {
    Unchanged,
    Jpeg(Arc<[u8]>),
}

enum CachedNormalizedItem {
    /// Validation/normalization left the item untouched; reuse the caller's
    /// canonical `Arc<Item>` directly without retaining a strong copy.
    Unchanged,
    /// Normalized projection retained within `MAX_IMAGE_CACHE_BYTES`.
    Projected {
        item: Arc<agentkit_core::Item>,
        bytes: usize,
    },
}

impl CachedNormalizedItem {
    fn retained_bytes(&self) -> usize {
        match self {
            Self::Unchanged => 0,
            Self::Projected { bytes, .. } => *bytes,
        }
    }
}

#[derive(Default)]
struct ImageNormalizationCache {
    entries: Vec<(ImageCacheKey, CachedNormalizedImage)>,
    total_bytes: usize,
    items: Vec<(std::sync::Weak<agentkit_core::Item>, CachedNormalizedItem)>,
    items_bytes: usize,
}

impl ImageNormalizationCache {
    fn prune_dead_items(&mut self) {
        let mut retained_bytes = 0usize;
        self.items.retain(|(weak, entry)| {
            if weak.strong_count() > 0 {
                retained_bytes = retained_bytes.saturating_add(entry.retained_bytes());
                true
            } else {
                false
            }
        });
        self.items_bytes = retained_bytes;
    }

    fn has_item(&mut self, item: &Arc<agentkit_core::Item>) -> bool {
        self.prune_dead_items();
        self.items
            .iter()
            .any(|(weak, _)| std::ptr::eq(weak.as_ptr(), Arc::as_ptr(item)))
    }

    fn get_item(&mut self, item: &Arc<agentkit_core::Item>) -> Option<Arc<agentkit_core::Item>> {
        self.prune_dead_items();
        let index = self
            .items
            .iter()
            .position(|(weak, _)| std::ptr::eq(weak.as_ptr(), Arc::as_ptr(item)))?;
        let entry = self.items.remove(index);
        let value = match &entry.1 {
            CachedNormalizedItem::Unchanged => Arc::clone(item),
            CachedNormalizedItem::Projected {
                item: projected, ..
            } => Arc::clone(projected),
        };
        self.items.push(entry);
        Some(value)
    }

    fn evict_oldest_item(&mut self) -> bool {
        if self.items.is_empty() {
            return false;
        }
        let (_, evicted) = self.items.remove(0);
        self.items_bytes = self.items_bytes.saturating_sub(evicted.retained_bytes());
        true
    }

    fn evict_oldest_entry(&mut self) -> bool {
        if self.entries.is_empty() {
            return false;
        }
        let (_, evicted) = self.entries.remove(0);
        if let CachedNormalizedImage::Jpeg(bytes) = evicted {
            self.total_bytes = self.total_bytes.saturating_sub(bytes.len());
        }
        true
    }

    fn insert_item(
        &mut self,
        source: std::sync::Weak<agentkit_core::Item>,
        value: CachedNormalizedItem,
    ) {
        self.prune_dead_items();
        let entry_bytes = value.retained_bytes();
        if entry_bytes > MAX_IMAGE_CACHE_BYTES {
            return;
        }
        if let Some(existing) = self
            .items
            .iter()
            .position(|(weak, _)| std::ptr::eq(weak.as_ptr(), source.as_ptr()))
        {
            let (_, removed) = self.items.remove(existing);
            self.items_bytes = self.items_bytes.saturating_sub(removed.retained_bytes());
        }
        while self.items.len() >= MAX_IMAGE_CACHE_ENTRIES {
            if !self.evict_oldest_item() {
                break;
            }
        }
        while self
            .total_bytes
            .saturating_add(self.items_bytes)
            .saturating_add(entry_bytes)
            > MAX_IMAGE_CACHE_BYTES
        {
            if !self.evict_oldest_item() && !self.evict_oldest_entry() {
                break;
            }
        }
        self.items_bytes = self.items_bytes.saturating_add(entry_bytes);
        self.items.push((source, value));
    }

    fn get(&mut self, key: &ImageCacheKey) -> Option<CachedNormalizedImage> {
        let index = self.entries.iter().position(|(k, _)| k == key)?;
        let entry = self.entries.remove(index);
        let value = entry.1.clone();
        self.entries.push(entry);
        Some(value)
    }

    fn insert(&mut self, key: ImageCacheKey, value: CachedNormalizedImage) {
        self.prune_dead_items();
        let entry_bytes = match &value {
            CachedNormalizedImage::Unchanged => 0,
            CachedNormalizedImage::Jpeg(bytes) => bytes.len(),
        };
        if entry_bytes > MAX_IMAGE_CACHE_BYTES {
            return;
        }
        if let Some(existing) = self.entries.iter().position(|(k, _)| k == &key) {
            let (_, removed) = self.entries.remove(existing);
            if let CachedNormalizedImage::Jpeg(bytes) = removed {
                self.total_bytes = self.total_bytes.saturating_sub(bytes.len());
            }
        }
        while self.entries.len() >= MAX_IMAGE_CACHE_ENTRIES {
            if !self.evict_oldest_entry() {
                break;
            }
        }
        while self
            .total_bytes
            .saturating_add(self.items_bytes)
            .saturating_add(entry_bytes)
            > MAX_IMAGE_CACHE_BYTES
        {
            if !self.evict_oldest_entry() && !self.evict_oldest_item() {
                break;
            }
        }
        self.total_bytes = self.total_bytes.saturating_add(entry_bytes);
        self.entries.push((key, value));
    }
}

fn estimated_json_bytes(value: &Value) -> usize {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => 16,
        Value::String(text) => text.len().saturating_add(24),
        Value::Array(items) => items.iter().fold(24usize, |acc, item| {
            acc.saturating_add(estimated_json_bytes(item))
        }),
        Value::Object(map) => map.iter().fold(32usize, |acc, (k, v)| {
            acc.saturating_add(k.len())
                .saturating_add(estimated_json_bytes(v))
                .saturating_add(24)
        }),
    }
}

fn estimated_metadata_bytes(metadata: &agentkit_core::MetadataMap) -> usize {
    metadata.iter().fold(0usize, |acc, (k, v)| {
        acc.saturating_add(k.len())
            .saturating_add(estimated_json_bytes(v))
            .saturating_add(24)
    })
}

fn estimated_data_ref_bytes(data: &DataRef) -> usize {
    match data {
        DataRef::InlineBytes(bytes) => bytes.len().saturating_add(24),
        DataRef::InlineText(text) | DataRef::Uri(text) => text.len().saturating_add(24),
        DataRef::Handle(handle) => handle.0.len().saturating_add(32),
    }
}

fn estimated_part_bytes(part: &Part, depth: usize) -> usize {
    if depth > MAX_TOOL_RESULT_DEPTH {
        return 64;
    }
    match part {
        Part::Text(text) => text
            .text
            .len()
            .saturating_add(estimated_metadata_bytes(&text.metadata))
            .saturating_add(48),
        Part::Media(media) => media
            .mime_type
            .len()
            .saturating_add(estimated_data_ref_bytes(&media.data))
            .saturating_add(estimated_metadata_bytes(&media.metadata))
            .saturating_add(64),
        Part::File(file) => file
            .name
            .as_ref()
            .map_or(0, String::len)
            .saturating_add(file.mime_type.as_ref().map_or(0, String::len))
            .saturating_add(estimated_data_ref_bytes(&file.data))
            .saturating_add(estimated_metadata_bytes(&file.metadata))
            .saturating_add(64),
        Part::Structured(structured) => estimated_json_bytes(&structured.value)
            .saturating_add(estimated_metadata_bytes(&structured.metadata))
            .saturating_add(48),
        Part::Reasoning(reasoning) => reasoning
            .summary
            .as_ref()
            .map_or(0, String::len)
            .saturating_add(reasoning.data.as_ref().map_or(0, estimated_data_ref_bytes))
            .saturating_add(estimated_metadata_bytes(&reasoning.metadata))
            .saturating_add(64),
        Part::ToolCall(call) => call
            .id
            .len()
            .saturating_add(call.name.len())
            .saturating_add(estimated_json_bytes(&call.input))
            .saturating_add(estimated_metadata_bytes(&call.metadata))
            .saturating_add(64),
        Part::ToolResult(result) => {
            let output_bytes = match &result.output {
                ToolOutput::Text(text) => text.len().saturating_add(24),
                ToolOutput::Structured(value) => estimated_json_bytes(value),
                ToolOutput::Parts(parts) => parts.iter().fold(24usize, |acc, nested| {
                    acc.saturating_add(estimated_part_bytes(nested, depth + 1))
                }),
                ToolOutput::Files(files) => files.iter().fold(24usize, |acc, file| {
                    acc.saturating_add(file.name.as_ref().map_or(0, String::len))
                        .saturating_add(file.mime_type.as_ref().map_or(0, String::len))
                        .saturating_add(estimated_data_ref_bytes(&file.data))
                        .saturating_add(estimated_metadata_bytes(&file.metadata))
                        .saturating_add(64)
                }),
            };
            result
                .call_id
                .len()
                .saturating_add(output_bytes)
                .saturating_add(estimated_metadata_bytes(&result.metadata))
                .saturating_add(64)
        }
        Part::Custom(custom) => custom
            .kind
            .len()
            .saturating_add(custom.value.as_ref().map_or(0, estimated_json_bytes))
            .saturating_add(estimated_metadata_bytes(&custom.metadata))
            .saturating_add(64),
    }
}

fn estimated_item_bytes(item: &agentkit_core::Item) -> usize {
    let parts_bytes = item.parts.iter().fold(0usize, |acc, part| {
        acc.saturating_add(estimated_part_bytes(part, 0))
    });
    256usize
        .saturating_add(parts_bytes)
        .saturating_add(estimated_metadata_bytes(&item.metadata))
}

pub struct OpenAiSubscriptionSession {
    pending_hint: Option<Box<PendingModeHint>>,
    inner: OpenAIResponsesSession,
    context_window: Arc<ContextWindowDiscovery>,
    authentication_binding: String,
    image_cache: ImageNormalizationCache,
    system_prompt_cache: super::adapter::SystemPromptProjectionCache,
}

impl OpenAiSubscriptionSession {
    pub(super) fn authentication_binding(&self) -> &str {
        &self.authentication_binding
    }

    pub(super) fn system_prompt_cache_mut(
        &mut self,
    ) -> &mut super::adapter::SystemPromptProjectionCache {
        &mut self.system_prompt_cache
    }
}

impl ModelSession for OpenAiSubscriptionSession {
    type Turn = OpenAiSubscriptionTurn;

    fn set_retry_observer(&mut self, observer: Option<Arc<dyn agentkit_loop::RetryObserver>>) {
        if let Some(pending) = &mut self.pending_hint {
            pending.retry_observer = observer.clone();
        }
        self.inner.set_retry_observer(observer);
    }
    async fn begin_turn(
        &mut self,
        mut request: TurnRequest,
        cancellation: Option<&agentkit_core::TurnCancellation>,
    ) -> Result<Self::Turn, LoopError> {
        if let Some(pending) = &self.pending_hint
            && let Some(discovered) = self.context_window.value.get()
        {
            if let Some(effort) = discovered.hint {
                let config = with_effort(pending.config.clone(), effort);
                let adapter = OpenAIResponsesAdapter::with_client(config, pending.client.clone());
                let mut inner = adapter.start_session(pending.session.clone()).await?;
                inner.set_retry_observer(pending.retry_observer.clone());
                self.inner = inner;
            }
            self.pending_hint = None;
        }
        let model = self.inner.model_name().unwrap_or("unknown");
        request = super::adapter::project_tool_output_images(
            request,
            supports_tool_output_images(model),
        )?;
        migrate_legacy_continuations(&mut request, &self.authentication_binding)?;
        check_image_cancellation(cancellation)?;
        let has_images = request
            .transcript
            .iter()
            .any(|item| item_needs_image_normalization(item));
        let all_images_cached = has_images
            && request
                .transcript
                .iter()
                .filter(|item| item_needs_image_normalization(item))
                .all(|item| self.image_cache.has_item(item));
        let request = if !has_images {
            request
        } else if all_images_cached {
            for item in &mut request.transcript {
                if item_needs_image_normalization(item)
                    && let Some(cached) = self.image_cache.get_item(item)
                {
                    *item = cached;
                }
            }
            request
        } else {
            // Leave canonical `Arc<Item>` pointers in place for mixed hit/miss
            // requests so the worker hits previously cached items by canonical
            // pointer and only normalizes new uncached items.
            let normalization_cancellation = cancellation.cloned();
            let mut image_cache = std::mem::take(&mut self.image_cache);
            let (returned_cache, normalized) = tokio::task::spawn_blocking(move || {
                let result = normalize_openai_images_cached(
                    request,
                    normalization_cancellation.as_ref(),
                    &mut image_cache,
                );
                (image_cache, result)
            })
            .await
            .map_err(|_| {
                tool_image_normalization_error(protocol(
                    "Responses image normalization task failed",
                ))
            })?;
            self.image_cache = returned_cache;
            normalized?
        };
        self.inner
            .begin_turn(request, cancellation)
            .await
            .map(|inner| OpenAiSubscriptionTurn {
                inner,
                context_window: Arc::clone(&self.context_window),
            })
    }
    fn model_name(&self) -> Option<&str> {
        self.inner.model_name()
    }
    fn provider_name(&self) -> Option<&str> {
        Some("openai-subscription")
    }
}

// Keep the verified native tool-output route. Other models use the ordinary
// user-image request path; this is a transport choice, not a vision allowlist.
// The pinned private Responses encoder supplies native image tool-output blocks.
fn supports_tool_output_images(model: &str) -> bool {
    model == "gpt-5.4"
}

fn item_needs_image_normalization(item: &agentkit_core::Item) -> bool {
    fn parts_need_normalization(parts: &[Part], depth: usize) -> bool {
        if depth > MAX_TOOL_RESULT_DEPTH {
            return true;
        }
        parts.iter().any(|part| match part {
            Part::Media(media) => media.modality == Modality::Image,
            Part::ToolResult(result) => match &result.output {
                ToolOutput::Parts(nested) => parts_need_normalization(nested, depth + 1),
                _ => false,
            },
            _ => false,
        })
    }
    matches!(
        item.kind,
        ItemKind::User | ItemKind::Context | ItemKind::Tool
    ) && parts_need_normalization(&item.parts, 0)
}

#[cfg(test)]
fn normalize_openai_images(
    request: TurnRequest,
    cancellation: Option<&agentkit_core::TurnCancellation>,
) -> Result<TurnRequest, LoopError> {
    normalize_openai_images_cached(
        request,
        cancellation,
        &mut ImageNormalizationCache::default(),
    )
}

fn normalize_openai_images_cached(
    mut request: TurnRequest,
    cancellation: Option<&agentkit_core::TurnCancellation>,
    cache: &mut ImageNormalizationCache,
) -> Result<TurnRequest, LoopError> {
    for item in &mut request.transcript {
        check_image_cancellation(cancellation)?;
        if item_needs_image_normalization(item) {
            if let Some(cached) = cache.get_item(item) {
                *item = cached;
                continue;
            }
            let source_weak = Arc::downgrade(item);
            let mut replacements = std::collections::VecDeque::new();
            let result = collect_openai_part_replacements(
                &item.parts,
                cancellation,
                cache,
                0,
                &mut replacements,
            );
            let changed =
                if item.metadata.get("kit.projected_tool_images") == Some(&Value::Bool(true)) {
                    result.map_err(tool_image_normalization_error)?
                } else {
                    result?
                };
            if changed {
                apply_openai_part_replacements(&mut Arc::make_mut(item).parts, &mut replacements);
                let bytes = estimated_item_bytes(item);
                cache.insert_item(
                    source_weak,
                    CachedNormalizedItem::Projected {
                        item: Arc::clone(item),
                        bytes,
                    },
                );
            } else {
                cache.insert_item(source_weak, CachedNormalizedItem::Unchanged);
            }
        }
    }
    Ok(request)
}

fn collect_openai_part_replacements(
    parts: &[Part],
    cancellation: Option<&agentkit_core::TurnCancellation>,
    cache: &mut ImageNormalizationCache,
    depth: usize,
    replacements: &mut std::collections::VecDeque<Option<Arc<[u8]>>>,
) -> Result<bool, LoopError> {
    if depth > MAX_TOOL_RESULT_DEPTH {
        return Err(protocol("Responses tool-result media nesting is too deep"));
    }
    let mut changed = false;
    for part in parts {
        check_image_cancellation(cancellation)?;
        match part {
            Part::Media(media) if media.modality == Modality::Image => {
                let exceeds_wire_budget = serialized_image_bytes(&media.data, &media.mime_type)
                    .is_some_and(|bytes| bytes > MAX_FIELD_BYTES);
                let Some(source) = prepare_inline_image(&media.data, &media.mime_type)? else {
                    replacements.push_back(None);
                    continue;
                };
                let key = ImageCacheKey {
                    digest: source.digest(),
                    raw_text: source.is_base64_text(),
                    mime_type: media.mime_type.clone(),
                    exceeds_wire_budget,
                };
                if let Some(cached) = cache.get(&key) {
                    match cached {
                        CachedNormalizedImage::Jpeg(bytes) => {
                            changed = true;
                            replacements.push_back(Some(bytes));
                        }
                        CachedNormalizedImage::Unchanged => {
                            replacements.push_back(None);
                        }
                    }
                    continue;
                }
                let decoded = source.decode()?;
                if let Some(normalized) = normalize_image_bytes(
                    decoded.as_ref(),
                    &media.mime_type,
                    exceeds_wire_budget,
                    cancellation,
                )? {
                    let shared: Arc<[u8]> = Arc::from(normalized);
                    cache.insert(key, CachedNormalizedImage::Jpeg(Arc::clone(&shared)));
                    changed = true;
                    replacements.push_back(Some(shared));
                } else {
                    cache.insert(key, CachedNormalizedImage::Unchanged);
                    replacements.push_back(None);
                }
            }
            Part::ToolResult(result) => {
                if let ToolOutput::Parts(parts) = &result.output
                    && collect_openai_part_replacements(
                        parts,
                        cancellation,
                        cache,
                        depth + 1,
                        replacements,
                    )
                    .map_err(tool_image_normalization_error)?
                {
                    changed = true;
                }
            }
            _ => {}
        }
    }
    Ok(changed)
}

#[cfg(test)]
fn normalize_openai_parts(
    parts: &mut [Part],
    cancellation: Option<&agentkit_core::TurnCancellation>,
    cache: &mut ImageNormalizationCache,
    depth: usize,
) -> Result<(), LoopError> {
    let mut replacements = std::collections::VecDeque::new();
    if collect_openai_part_replacements(parts, cancellation, cache, depth, &mut replacements)? {
        apply_openai_part_replacements(parts, &mut replacements);
    }
    Ok(())
}

fn apply_openai_part_replacements(
    parts: &mut [Part],
    replacements: &mut std::collections::VecDeque<Option<Arc<[u8]>>>,
) {
    for part in parts {
        match part {
            Part::Media(media) if media.modality == Modality::Image => {
                if let Some(Some(bytes)) = replacements.pop_front() {
                    media.mime_type = "image/jpeg".into();
                    media.data = DataRef::InlineBytes(bytes.to_vec());
                }
            }
            Part::ToolResult(result) => {
                if let ToolOutput::Parts(parts) = &mut result.output {
                    apply_openai_part_replacements(parts, replacements);
                }
            }
            _ => {}
        }
    }
}

fn tool_image_normalization_error(error: LoopError) -> LoopError {
    match error {
        // Preserve cancellation and avoid wrapping an already contextualized error.
        LoopError::Cancelled | LoopError::InvalidState(_) => error,
        _ => LoopError::InvalidState(format!(
            "selected-images-not-delivered: {error}. The program may already have completed; do not retry or rerun the program. The retained images could not be prepared for delivery."
        )),
    }
}

fn check_image_cancellation(
    cancellation: Option<&agentkit_core::TurnCancellation>,
) -> Result<(), LoopError> {
    if cancellation.is_some_and(agentkit_core::TurnCancellation::is_cancelled) {
        Err(LoopError::Cancelled)
    } else {
        Ok(())
    }
}

fn serialized_image_bytes(data: &DataRef, mime_type: &str) -> Option<usize> {
    let prefix = "data:".len() + mime_type.len() + ";base64,".len();
    match data {
        DataRef::InlineBytes(bytes) => Some(prefix + bytes.len().div_ceil(3) * 4),
        DataRef::InlineText(text) if text.starts_with("data:") => Some(text.len()),
        DataRef::InlineText(text) => Some(prefix + text.len()),
        DataRef::Uri(uri) if uri.starts_with("data:") => Some(uri.len()),
        DataRef::Uri(_) | DataRef::Handle(_) => None,
    }
}

enum InlineImageSource<'a> {
    Bytes(&'a [u8]),
    Base64(&'a str),
}

impl<'a> InlineImageSource<'a> {
    fn digest(&self) -> blake3::Hash {
        match self {
            Self::Bytes(bytes) => blake3::hash(bytes),
            Self::Base64(text) => blake3::hash(text.as_bytes()),
        }
    }

    fn is_base64_text(&self) -> bool {
        matches!(self, Self::Base64(_))
    }

    fn decode(self) -> Result<std::borrow::Cow<'a, [u8]>, LoopError> {
        match self {
            Self::Bytes(bytes) => Ok(std::borrow::Cow::Borrowed(bytes)),
            Self::Base64(text) => {
                let bytes = BASE64
                    .decode(text)
                    .map_err(|_| protocol("Responses image is not valid base64"))?;
                if bytes.len() > MAX_SOURCE_IMAGE_BYTES {
                    return Err(protocol(IMAGE_SOURCE_BYTES_ERROR));
                }
                Ok(std::borrow::Cow::Owned(bytes))
            }
        }
    }
}

fn prepare_inline_image<'a>(
    data: &'a DataRef,
    mime_type: &str,
) -> Result<Option<InlineImageSource<'a>>, LoopError> {
    let text = match data {
        DataRef::InlineText(text) | DataRef::Uri(text) if text.starts_with("data:") => text
            .strip_prefix("data:")
            .and_then(|rest| rest.strip_prefix(mime_type))
            .and_then(|rest| rest.strip_prefix(";base64,"))
            .ok_or_else(|| protocol("Responses image data URL is not canonical base64"))?,
        DataRef::InlineText(text) => text.as_str(),
        DataRef::Uri(_) | DataRef::Handle(_) => return Ok(None),
        DataRef::InlineBytes(bytes) => {
            if bytes.len() > MAX_SOURCE_IMAGE_BYTES {
                return Err(protocol(IMAGE_SOURCE_BYTES_ERROR));
            }
            return Ok(Some(InlineImageSource::Bytes(bytes.as_slice())));
        }
    };
    let max_base64_bytes = MAX_SOURCE_IMAGE_BYTES.div_ceil(3) * 4;
    if text.len() > max_base64_bytes {
        return Err(protocol(IMAGE_SOURCE_BYTES_ERROR));
    }
    Ok(Some(InlineImageSource::Base64(text)))
}

// The WebP codec allocates EXIF from declared chunk ranges. Check those ranges
// against the bounded source before orientation can read top-level or frame metadata.
fn validate_webp_ranges(bytes: &[u8]) -> Result<(), LoopError> {
    fn chunks(mut bytes: &[u8], frames: bool) -> Option<()> {
        while !bytes.is_empty() {
            let header = bytes.get(..8)?;
            let size = u32::from_le_bytes(header[4..8].try_into().ok()?) as usize;
            let end = 8usize.checked_add(size)?;
            let payload = bytes.get(8..end)?;
            if frames && &header[..4] == b"ANMF" {
                chunks(payload.get(16..)?, false)?;
            }
            bytes = bytes.get(end.checked_add(size % 2)?..)?;
        }
        Some(())
    }
    let valid = (|| {
        if bytes.get(..4)? != b"RIFF" || bytes.get(8..12)? != b"WEBP" {
            return None;
        }
        let size = u32::from_le_bytes(bytes.get(4..8)?.try_into().ok()?) as usize;
        if size.checked_add(8)? != bytes.len() {
            return None;
        }
        chunks(bytes.get(12..)?, true)
    })();
    valid.ok_or_else(|| protocol(IMAGE_DECODE_ERROR))
}

fn normalize_image_bytes(
    bytes: &[u8],
    mime_type: &str,
    exceeds_wire_budget: bool,
    cancellation: Option<&agentkit_core::TurnCancellation>,
) -> Result<Option<Vec<u8>>, LoopError> {
    check_image_cancellation(cancellation)?;
    let mut reader = ImageReader::new(Cursor::new(bytes));
    if let Some(format) = ImageFormat::from_mime_type(mime_type) {
        reader.set_format(format);
    } else {
        reader = reader
            .with_guessed_format()
            .map_err(|_| protocol("Responses image format could not be detected"))?;
    }
    if reader.format() == Some(ImageFormat::WebP) {
        validate_webp_ranges(bytes)?;
    }
    let mut limits = Limits::default();
    // Source axes are bounded by the pixel budget, not the output-axis limit.
    // This admits long screenshots without increasing decoded pixels or bytes.
    limits.max_image_width = Some(MAX_IMAGE_PIXELS as u32);
    limits.max_image_height = Some(MAX_IMAGE_PIXELS as u32);
    limits.max_alloc = Some(MAX_DECODED_IMAGE_BYTES);
    reader.limits(limits);

    let mut decoder = reader
        .into_decoder()
        .map_err(|_| protocol(IMAGE_DECODE_ERROR))?;
    let (width, height) = decoder.dimensions();
    if width == 0
        || height == 0
        || u64::from(width) * u64::from(height) > MAX_IMAGE_PIXELS
        || decoder.total_bytes() > MAX_DECODED_IMAGE_BYTES
    {
        return Err(protocol(IMAGE_DIMENSIONS_ERROR));
    }
    if !exceeds_wire_budget && width <= MAX_IMAGE_DIMENSION && height <= MAX_IMAGE_DIMENSION {
        return Ok(None);
    }
    let orientation = decoder
        .orientation()
        .map_err(|_| protocol("Responses image orientation could not be read"))?;
    let mut image =
        DynamicImage::from_decoder(decoder).map_err(|_| protocol(IMAGE_DECODE_ERROR))?;
    image.apply_orientation(orientation);
    check_image_cancellation(cancellation)?;
    let rgb = if image.color().has_alpha() {
        let rgba = image.into_rgba8();
        RgbImage::from_fn(rgba.width(), rgba.height(), |x, y| {
            let pixel = rgba.get_pixel(x, y).0;
            let alpha = u16::from(pixel[3]);
            let flatten = |channel: u8| {
                ((u16::from(channel) * alpha + 255 * (255 - alpha) + 127) / 255) as u8
            };
            Rgb([flatten(pixel[0]), flatten(pixel[1]), flatten(pixel[2])])
        })
    } else {
        image.into_rgb8()
    };
    encode_image_to_budget(DynamicImage::ImageRgb8(rgb), cancellation).map(Some)
}

fn encode_image_to_budget(
    mut image: DynamicImage,
    cancellation: Option<&agentkit_core::TurnCancellation>,
) -> Result<Vec<u8>, LoopError> {
    const QUALITIES: [u8; 5] = [85, 75, 65, 55, 45];
    if image.width() > MAX_IMAGE_DIMENSION || image.height() > MAX_IMAGE_DIMENSION {
        check_image_cancellation(cancellation)?;
        // Thumbnail avoids a full-source-width floating-point resize intermediate
        // for very wide, thin images. Preserve aspect ratio and a nonzero thin axis.
        image = image.thumbnail(MAX_IMAGE_DIMENSION, MAX_IMAGE_DIMENSION);
    }
    loop {
        let mut smallest = Vec::new();
        for quality in QUALITIES {
            check_image_cancellation(cancellation)?;
            let mut encoded = Vec::new();
            JpegEncoder::new_with_quality(&mut encoded, quality)
                .encode_image(&image)
                .map_err(|_| protocol("Responses image could not be encoded"))?;
            if encoded.len() <= MAX_NORMALIZED_IMAGE_BYTES {
                return Ok(encoded);
            }
            smallest = encoded;
        }

        let (width, height) = (image.width(), image.height());
        if width == 1 && height == 1 {
            return Err(protocol(
                "Responses image could not be reduced to the media limit",
            ));
        }
        let ratio = ((MAX_NORMALIZED_IMAGE_BYTES as f64 / smallest.len() as f64).sqrt() * 0.9)
            .clamp(0.5, 0.85);
        let next_width =
            ((width as f64 * ratio).floor() as u32).clamp(1, width.saturating_sub(1).max(1));
        let next_height =
            ((height as f64 * ratio).floor() as u32).clamp(1, height.saturating_sub(1).max(1));
        check_image_cancellation(cancellation)?;
        image = image.resize(next_width, next_height, FilterType::Lanczos3);
    }
}

pub struct OpenAiSubscriptionTurn {
    inner: OpenAIResponsesTurn,
    context_window: Arc<ContextWindowDiscovery>,
}

impl ModelTurn for OpenAiSubscriptionTurn {
    fn on_cancelled(&mut self) {
        self.inner.on_cancelled();
    }

    async fn next_event(
        &mut self,
        cancellation: Option<&agentkit_core::TurnCancellation>,
    ) -> Result<Option<ModelTurnEvent>, LoopError> {
        let mut event = self.inner.next_event(cancellation).await?;
        if let Some(context_window) = self
            .context_window
            .value
            .get()
            .and_then(|model| model.window)
        {
            stamp_context_window(
                &mut event,
                context_window,
                "openai.subscription.context_window",
            );
        }
        Ok(event)
    }

    fn drain_ready(&mut self, out: &mut std::collections::VecDeque<ModelTurnEvent>) {
        let start = out.len();
        self.inner.drain_ready(out);
        if let Some(context_window) = self
            .context_window
            .value
            .get()
            .and_then(|model| model.window)
        {
            for event in out.range_mut(start..) {
                super::adapter::stamp_context_window_event(
                    event,
                    context_window,
                    "openai.subscription.context_window",
                );
            }
        }
    }
}

#[derive(Clone)]
struct OpenAiAuthenticationProvider {
    credential_storage: crate::credentials::CredentialStorage,
    binding: auth::CredentialBinding,
    timeout: Duration,
}

#[async_trait]
impl AuthenticationProvider for OpenAiAuthenticationProvider {
    async fn authenticate(
        &self,
        previous: Option<&AuthenticationAttempt>,
    ) -> Result<AuthenticationAttempt, HttpError> {
        let rejected = previous
            .map(|attempt| {
                attempt
                    .state::<auth::TokenRecord>()
                    .cloned()
                    .ok_or_else(|| {
                        HttpError::Other("OpenAI authentication attempt state is invalid".into())
                    })
            })
            .transpose()?;
        let storage = self.credential_storage.clone();
        let timeout = self.timeout;
        let record = tokio::task::spawn_blocking(move || {
            let deadline = auth::checked_deadline(timeout)?;
            match rejected {
                Some(record) => {
                    auth::refresh_after_unauthorized(&storage, record.access_token(), deadline)
                }
                None => auth::access_token(&storage, deadline),
            }
        })
        .await
        .map_err(|_| HttpError::Other("OpenAI authentication worker failed".into()))?
        .map_err(|error| HttpError::Other(error.to_string()))?;
        ensure_credential_binding(&self.binding, &record).map_err(HttpError::Other)?;
        authentication_attempt(record)
    }
}

async fn authenticate_proxy(
    proxy: &Proxy,
    previous: Option<&AuthenticationAttempt>,
    timeout: Duration,
) -> Result<AuthenticationAttempt, LoopError> {
    tokio::time::timeout(timeout, proxy.authentication.authenticate(previous))
        .await
        .map_err(|_| LoopError::Provider("model catalog authentication timed out".into()))?
        .map_err(|error| LoopError::Provider(error.to_string()))
}

/// The proxy's own authentication, bound to the proxy so continuations made
/// through it are not sent to chatgpt.com directly and vice versa.
struct ProxyAuthenticationProvider {
    inner: Authentication,
    binding: String,
}

#[async_trait]
impl AuthenticationProvider for ProxyAuthenticationProvider {
    async fn authenticate(
        &self,
        previous: Option<&AuthenticationAttempt>,
    ) -> Result<AuthenticationAttempt, HttpError> {
        self.inner
            .authenticate(previous)
            .await
            .map(|attempt| attempt.with_binding(self.binding.clone()))
    }
}

fn auth_timeout(config: &ResilienceConfig) -> Duration {
    config
        .attempt_timeout
        .unwrap_or(config.retry_budget)
        .min(config.retry_budget)
        .min(MAX_SUBSCRIPTION_AUTH_TIMEOUT)
}

fn legacy_continuation_matches_authentication(
    account_binding: &Value,
    authentication_binding: &str,
) -> bool {
    let Some(account_binding) = account_binding.as_object() else {
        return false;
    };
    let Some(account_digest) = account_binding
        .get("account_id_digest")
        .and_then(Value::as_str)
    else {
        return false;
    };
    let Some(generation) = account_binding
        .get("login_generation")
        .and_then(Value::as_str)
    else {
        return false;
    };
    authentication_binding == format!("openai-chatgpt-v1:{account_digest}:{generation}")
}

fn migrate_legacy_continuations(
    request: &mut TurnRequest,
    authentication_binding: &str,
) -> Result<(), LoopError> {
    let session_id = request.session_id.to_string();
    for item in &mut request.transcript {
        if !item.parts.iter().any(|part| match part {
            Part::ToolCall(call) => call.metadata.contains_key(LEGACY_CONTINUATION_METADATA),
            Part::Reasoning(reasoning) => reasoning
                .metadata
                .contains_key(LEGACY_CONTINUATION_METADATA),
            Part::Media(media) => media.metadata.contains_key(LEGACY_CONTINUATION_METADATA),
            _ => false,
        }) {
            continue;
        }
        for part in &mut Arc::make_mut(item).parts {
            let Some((metadata, expected_kind, encrypted_required)) =
                continuation_metadata_mut(part)
            else {
                continue;
            };
            migrate_legacy_continuation(
                metadata,
                &session_id,
                authentication_binding,
                expected_kind,
                encrypted_required,
            )?;
        }
    }
    Ok(())
}

fn continuation_metadata_mut(part: &mut Part) -> Option<(&mut MetadataMap, &'static str, bool)> {
    match part {
        Part::ToolCall(call) => Some((&mut call.metadata, "function_call", false)),
        Part::Reasoning(reasoning) => Some((&mut reasoning.metadata, "reasoning", true)),
        Part::Media(media) => Some((&mut media.metadata, "image_generation_call", false)),
        _ => None,
    }
}

fn migrate_legacy_continuation(
    metadata: &mut MetadataMap,
    session_id: &str,
    authentication_binding: &str,
    expected_kind: &str,
    encrypted_required: bool,
) -> Result<(), LoopError> {
    if metadata.contains_key(CONTINUATION_METADATA) {
        metadata.remove(LEGACY_CONTINUATION_METADATA);
        return Ok(());
    }
    let Some(raw) = metadata.get(LEGACY_CONTINUATION_METADATA).cloned() else {
        return Ok(());
    };
    let object = raw
        .as_object()
        .ok_or_else(|| protocol("legacy Responses continuation metadata is not an object"))?;
    let expected_len = if encrypted_required { 9 } else { 8 };
    if object.len() != expected_len
        || object.get("schema_version").and_then(Value::as_u64) != Some(1)
        || object.get("kind").and_then(Value::as_str) != Some(expected_kind)
        || object.get("session_id").and_then(Value::as_str) != Some(session_id)
        || object.get("output_index").and_then(Value::as_u64).is_none()
    {
        return Err(protocol(
            "legacy Responses continuation metadata binding is invalid",
        ));
    }
    let model = bounded_legacy_string(object.get("model"), "legacy model")?;
    let account_binding = object
        .get("account_binding")
        .and_then(Value::as_object)
        .filter(|binding| binding.len() == 2)
        .ok_or_else(|| protocol("legacy Responses account binding is invalid"))?;
    let digest = bounded_legacy_string(
        account_binding.get("account_id_digest"),
        "legacy account digest",
    )?;
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(protocol("legacy Responses account digest is invalid"));
    }
    bounded_legacy_string(
        account_binding.get("login_generation"),
        "legacy login generation",
    )?;
    bounded_legacy_string(object.get("response_id"), "legacy response_id")?;
    let item_id = bounded_legacy_string(object.get("item_id"), "legacy item_id")?;
    let encrypted_content = object.get("encrypted_content").and_then(Value::as_str);
    if encrypted_required
        && encrypted_content.is_none_or(|value| value.is_empty() || value.len() > MAX_FIELD_BYTES)
    {
        return Err(protocol(
            "legacy Responses encrypted continuation is invalid",
        ));
    }

    metadata.remove(LEGACY_CONTINUATION_METADATA);
    let account_binding = Value::Object(account_binding.clone());
    if !legacy_continuation_matches_authentication(&account_binding, authentication_binding) {
        return Ok(());
    }
    let mut migrated = serde_json::Map::from_iter([
        ("schema_version".into(), Value::from(3)),
        (
            "authentication_binding".into(),
            Value::from(authentication_binding),
        ),
        ("model".into(), Value::from(model)),
        ("session_id".into(), Value::from(session_id)),
        ("item_id".into(), Value::from(item_id)),
        ("kind".into(), Value::from(expected_kind)),
    ]);
    if let Some(encrypted_content) = encrypted_content {
        migrated.insert("encrypted_content".into(), Value::from(encrypted_content));
    }
    metadata.insert(CONTINUATION_METADATA.into(), Value::Object(migrated));
    Ok(())
}

fn bounded_legacy_string<'a>(value: Option<&'a Value>, name: &str) -> Result<&'a str, LoopError> {
    value
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty() && value.len() <= 512)
        .ok_or_else(|| protocol(&format!("Responses continuation {name} is invalid")))
}

pub(super) async fn current_native_binding(
    storage: &crate::credentials::CredentialStorage,
) -> Option<String> {
    let credentials = load_credentials(storage.clone(), MODEL_CATALOG_AUTH_TIMEOUT)
        .await
        .ok()?;
    let binding = credentials.binding().ok()?;
    Some(binding_string(&binding))
}

async fn load_credentials(
    storage: crate::credentials::CredentialStorage,
    timeout: Duration,
) -> Result<auth::TokenRecord, LoopError> {
    let cancellation = tokio_util::sync::CancellationToken::new();
    let _cancel_on_drop = cancellation.clone().drop_guard();
    tokio::task::spawn_blocking(move || {
        let deadline = auth::checked_deadline(timeout)?;
        auth::access_token_cancellable(&storage, deadline, &cancellation)
    })
    .await
    .map_err(|_| LoopError::Provider("OpenAI authentication worker failed".into()))?
    .map_err(|error| {
        if error.is_cancelled() {
            LoopError::Cancelled
        } else {
            LoopError::Provider(error.to_string())
        }
    })
}

fn ensure_credential_binding(
    expected: &auth::CredentialBinding,
    credentials: &auth::TokenRecord,
) -> Result<(), String> {
    let actual = credentials.binding().map_err(|error| error.to_string())?;
    // A fresh login changes generation, not necessarily account identity.
    // Keep generation in authentication_attempt so continuation checks still
    // invalidate provider state created before reauthentication.
    if actual.account_id == expected.account_id {
        Ok(())
    } else {
        Err("OpenAI credential account changed; restore the original account or restart Kit and resume this session".into())
    }
}

fn authentication_attempt(record: auth::TokenRecord) -> Result<AuthenticationAttempt, HttpError> {
    let binding = record
        .binding()
        .map_err(|error| HttpError::Other(error.to_string()))?;
    let account_id = record
        .account_id()
        .ok_or_else(|| HttpError::Other("OpenAI credential account is missing".into()))?;
    let bearer = Zeroizing::new(format!("Bearer {}", record.access_token()));
    let authorization = HeaderValue::from_str(&bearer)
        .map_err(|_| HttpError::InvalidHeader("authorization".into()))?;
    let account = HeaderValue::from_str(account_id)
        .map_err(|_| HttpError::InvalidHeader("ChatGPT-Account-ID".into()))?;
    let mut headers = HeaderMap::new();
    headers.insert("authorization", authorization);
    headers.insert("ChatGPT-Account-ID", account);
    Ok(AuthenticationAttempt::new(headers, record).with_binding(binding_string(&binding)))
}

fn binding_string(binding: &auth::CredentialBinding) -> String {
    let account_digest = blake3::hash(binding.account_id.as_bytes());
    format!("openai-chatgpt-v1:{account_digest}:{}", binding.generation)
}

#[derive(Clone)]
struct ModelCatalogClient {
    client: reqwest::Client,
    endpoint: String,
}

impl ModelCatalogClient {
    async fn fetch(
        &self,
        credentials: &auth::TokenRecord,
        timeout: Duration,
    ) -> Result<SubscriptionModelCatalog, CatalogFetchError> {
        let mut headers = HeaderMap::new();
        let bearer = Zeroizing::new(format!("Bearer {}", credentials.access_token()));
        let mut authorization = HeaderValue::from_str(&bearer)
            .map_err(|_| LoopError::Provider("OpenAI credential is not a valid header".into()))?;
        authorization.set_sensitive(true);
        headers.insert("authorization", authorization);
        if let Some(account_id) = credentials.account_id() {
            let account = HeaderValue::from_str(account_id).map_err(|_| {
                LoopError::Provider("OpenAI credential account is not a valid header".into())
            })?;
            headers.insert("ChatGPT-Account-ID", account);
        }
        self.fetch_with(headers, timeout).await
    }

    async fn fetch_with(
        &self,
        authentication: HeaderMap,
        timeout: Duration,
    ) -> Result<SubscriptionModelCatalog, CatalogFetchError> {
        let endpoint = format!(
            "{}?client_version={MODEL_CATALOG_CLIENT_VERSION}",
            self.endpoint
        );
        let request = self
            .client
            .get(endpoint)
            .headers(authentication)
            .header("originator", "kit")
            .header("Accept", "application/json")
            .timeout(timeout);
        let response = request
            .send()
            .await
            .map_err(|_| LoopError::Provider("model catalog transport failed".into()))?;
        if !response.status().is_success() {
            return Err(CatalogFetchError {
                refused: matches!(response.status().as_u16(), 401 | 403),
                error: LoopError::Provider(format!("model catalog returned {}", response.status())),
            });
        }
        if response
            .content_length()
            .is_some_and(|length| length > MAX_MODELS_BYTES as u64)
        {
            return Err(protocol("model catalog exceeds 2 MiB").into());
        }
        let mut body = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk =
                chunk.map_err(|_| LoopError::Provider("model catalog body failed".into()))?;
            if body.len().saturating_add(chunk.len()) > MAX_MODELS_BYTES {
                return Err(protocol("model catalog exceeds 2 MiB").into());
            }
            body.extend_from_slice(&chunk);
        }
        let value: Value = serde_json::from_slice(&body)
            .map_err(|_| protocol("model catalog is not valid JSON"))?;
        Ok(parse_model_catalog(&value)?)
    }
}

/// A failed catalog request, and whether the server refused its credentials.
struct CatalogFetchError {
    refused: bool,
    error: LoopError,
}

impl From<LoopError> for CatalogFetchError {
    fn from(error: LoopError) -> Self {
        Self {
            refused: false,
            error,
        }
    }
}

fn parse_model_catalog(value: &Value) -> Result<SubscriptionModelCatalog, LoopError> {
    let models = value
        .get("models")
        .and_then(Value::as_array)
        .filter(|models| models.len() <= MAX_MODELS)
        .ok_or_else(|| protocol("model catalog omitted a bounded models list"))?;
    let mut context_windows = HashMap::new();
    let mut visible_models = Vec::new();
    let mut known_models = HashSet::new();
    let mut efforts = HashMap::new();
    for model in models {
        let Some(slug) = model
            .get("slug")
            .and_then(Value::as_str)
            .filter(|slug| slug.len() <= MAX_CATALOG_MODEL_ID_BYTES && valid_model_id(slug))
        else {
            continue;
        };
        known_models.insert(slug.to_owned());
        if let Some(levels) = model
            .get("supported_reasoning_levels")
            .and_then(Value::as_array)
        {
            // Missing means unknown; an empty list explicitly offers no overrides.
            efforts.entry(slug.to_owned()).or_insert_with(|| {
                let mut presets = Vec::new();
                for level in levels {
                    let Some(id) = level.get("effort").and_then(Value::as_str) else {
                        continue;
                    };
                    if let Ok(effort) = ReasoningEffort::from_wire(id)
                        && !presets.contains(&effort)
                    {
                        presets.push(effort);
                        if presets.len() == MAX_EFFORT_PRESETS {
                            break;
                        }
                    }
                }
                ModelEfforts {
                    presets,
                    persistent: levels.iter().any(|level| {
                        level.get("effort").and_then(Value::as_str) == Some("persistent")
                    }),
                    multi_agent: model
                        .get("multi_agent_reasoning_effort")
                        .and_then(Value::as_str)
                        .and_then(|id| ReasoningEffort::from_wire(id).ok()),
                }
            });
        }
        if let Some(window) = model
            .get("context_window")
            .and_then(Value::as_u64)
            .filter(|window| *window > 0)
        {
            context_windows.entry(slug.to_owned()).or_insert(window);
        }
        if model.get("visibility").and_then(Value::as_str) == Some("list") {
            let priority = model
                .get("priority")
                .and_then(Value::as_i64)
                .unwrap_or(i64::MAX);
            visible_models.push((priority, slug.to_owned()));
        }
    }
    visible_models.sort_by_key(|(priority, _)| *priority);
    let mut seen = HashSet::new();
    let visible_models = visible_models
        .into_iter()
        .map(|(_, slug)| slug)
        .filter(|slug| seen.insert(slug.clone()))
        .collect();
    Ok(SubscriptionModelCatalog {
        context_windows,
        visible_models,
        known_models,
        efforts,
        from_disk: false,
    })
}

fn protocol(message: &str) -> LoopError {
    LoopError::Provider(message.into())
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
    use super::*;
    use serde_json::json;

    pub(super) fn context_window(window: Option<u64>) -> Arc<ContextWindowDiscovery> {
        let value = Arc::new(OnceLock::new());
        if let Some(window) = window {
            value
                .set(DiscoveredModel {
                    window: Some(window),
                    hint: None,
                })
                .unwrap();
        }
        Arc::new(ContextWindowDiscovery {
            value,
            worker: None,
        })
    }

    #[test]
    fn credential_binding_accepts_reauthentication_but_rejects_account_changes() {
        let original = auth::test_support::token_record("old", "account-one", "generation-one");
        let expected = original.binding().unwrap();
        let fresh = auth::test_support::token_record("new", "account-one", "generation-two");
        assert!(ensure_credential_binding(&expected, &fresh).is_ok());
        assert_ne!(
            binding_string(&expected),
            binding_string(&fresh.binding().unwrap())
        );

        for generation in ["generation-one", "generation-two"] {
            let other = auth::test_support::token_record("other", "account-two", generation);
            assert!(ensure_credential_binding(&expected, &other).is_err());
        }
    }

    fn image_tool_request() -> TurnRequest {
        use agentkit_core::{Item, SessionId, ToolResultPart, TurnId};
        TurnRequest {
            session_id: SessionId::new("image-session"),
            turn_id: TurnId::new("image-turn"),
            transcript: vec![Arc::new(Item::new(
                ItemKind::Tool,
                vec![Part::ToolResult(ToolResultPart::success(
                    "image-call",
                    ToolOutput::Parts(vec![
                        Part::text("Selected screenshot"),
                        Part::media(
                            Modality::Image,
                            "image/png",
                            DataRef::InlineBytes(vec![1, 2, 3]),
                        ),
                    ]),
                ))],
            ))],
            available_tools: Arc::default(),
            cache: None,
            metadata: MetadataMap::new(),
        }
    }

    #[test]
    fn selected_images_use_native_private_responses_wire_content() {
        let request = image_tool_request();
        let original = serde_json::to_value(&request.transcript).unwrap();
        assert!(supports_tool_output_images("gpt-5.4"));
        let request = super::super::adapter::project_tool_output_images(
            request,
            supports_tool_output_images("gpt-5.4"),
        )
        .unwrap();
        let config =
            OpenAIResponsesConfig::chatgpt_private("gpt-5.4", Authentication::bearer("test-key"));
        let wire = config.encode_request(&request).unwrap();
        assert_eq!(
            wire["input"][0],
            json!({
                "type": "function_call_output",
                "call_id": "image-call",
                "output": [
                    {"type": "input_text", "text": "Selected screenshot"},
                    {"type": "input_image", "image_url": "data:image/png;base64,AQID", "detail": "high"}
                ]
            })
        );
        assert_eq!(serde_json::to_value(&request.transcript).unwrap(), original);
    }

    #[test]
    fn selected_image_guard_leaves_user_images_and_text_wire_unchanged() {
        use agentkit_core::{Item, ToolResultPart};
        let mut request = image_tool_request();
        request.transcript = vec![
            Arc::new(Item::new(
                ItemKind::User,
                vec![
                    Part::text("Look at this"),
                    Part::media(
                        Modality::Image,
                        "image/png",
                        DataRef::InlineBytes(vec![1, 2, 3]),
                    ),
                ],
            )),
            Arc::new(Item::new(
                ItemKind::Tool,
                vec![Part::ToolResult(ToolResultPart::success(
                    "text-call",
                    ToolOutput::Text("done".into()),
                ))],
            )),
        ];
        // An unverified model is not blocked for ordinary user images or text.
        let request = super::super::adapter::project_tool_output_images(request, false).unwrap();
        let config = OpenAIResponsesConfig::chatgpt_private(
            "gpt-future",
            Authentication::bearer("test-key"),
        );
        let wire = config.encode_request(&request).unwrap();
        assert_eq!(
            wire["input"][0]["content"][0],
            json!({"type": "input_text", "text": "Look at this"})
        );
        assert_eq!(wire["input"][0]["content"][1]["type"], "input_image");
        assert_eq!(wire["input"][1]["output"], "done");
    }

    #[test]
    fn unlisted_subscription_model_projects_images_on_each_request_only() {
        let mut request = image_tool_request();
        let png = noisy_png(10, 10);
        let expected_url = format!("data:image/png;base64,{}", BASE64.encode(&png));
        let Part::ToolResult(result) = &mut Arc::make_mut(&mut request.transcript[0]).parts[0]
        else {
            panic!("expected tool result");
        };
        result.output = ToolOutput::Parts(vec![
            Part::text("Selected screenshot"),
            Part::media(Modality::Image, "image/png", DataRef::InlineBytes(png)),
        ]);
        let original = serde_json::to_value(&request.transcript).unwrap();
        let config = OpenAIResponsesConfig::chatgpt_private(
            "gpt-6-astra",
            Authentication::bearer("test-key"),
        );
        assert!(!supports_tool_output_images("gpt-6-astra"));
        let mut previous_wire = None;
        // A resumed or continued turn starts from the same canonical typed data.
        for _ in 0..2 {
            let projected = super::super::adapter::project_tool_output_images(
                request.clone(),
                supports_tool_output_images("gpt-6-astra"),
            )
            .unwrap();
            let projected = normalize_openai_images(projected, None).unwrap();
            let wire = config.encode_request(&projected).unwrap();
            assert_eq!(wire["input"].as_array().unwrap().len(), 2);
            assert_eq!(wire["input"][0]["type"], "function_call_output");
            assert_eq!(wire["input"][0]["call_id"], "image-call");
            let output = wire["input"][0]["output"].to_string();
            assert!(output.contains("Selected screenshot"));
            assert!(!output.contains(&expected_url));
            assert_eq!(wire["input"][1]["role"], "user");
            let images: Vec<_> = wire["input"][1]["content"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|part| part["type"] == "input_image")
                .collect();
            assert_eq!(images.len(), 1);
            assert_eq!(images[0]["image_url"], expected_url);
            if let Some(previous) = previous_wire {
                assert_eq!(wire, previous);
            }
            previous_wire = Some(wire);
            assert_eq!(serde_json::to_value(&request.transcript).unwrap(), original);
        }
    }

    #[test]
    fn second_copy_starts_before_the_first_times_out() {
        for effort in [
            None,
            Some(ReasoningEffort::ProviderDefault),
            Some(ReasoningEffort::Low),
            Some(ReasoningEffort::Medium),
            Some(ReasoningEffort::High),
        ] {
            assert!(hedge_delay(effort).is_some_and(|delay| delay < PROGRESS_TIMEOUT));
        }
    }

    #[test]
    fn effort_found_after_startup_updates_the_hedge_delay() {
        let config = OpenAIResponsesConfig::chatgpt_private(
            "gpt-5.4",
            Authentication::bearer("loopback-only"),
        )
        .with_hedge_delay(hedge_delay(None));
        assert!(format!("{config:?}").contains("hedge_delay: Some(180s)"));
        let xhigh = ReasoningEffort::try_from("xhigh".to_owned()).unwrap();
        let config = with_effort(config, xhigh);
        assert!(format!("{config:?}").contains("hedge_delay: None"));
    }

    #[test]
    fn subscription_config_accepts_models_without_a_client_release() {
        assert!(SubscriptionConfig::new("gpt-future".into()).is_ok());
        assert!(SubscriptionConfig::new("not a model".into()).is_err());
    }

    #[test]
    fn normalized_jpeg_budget_accounts_for_base64_expansion() {
        let at_limit = DataRef::InlineBytes(vec![0; MAX_NORMALIZED_IMAGE_BYTES]);
        let over_limit = DataRef::InlineBytes(vec![0; MAX_NORMALIZED_IMAGE_BYTES + 1]);

        assert!(serialized_image_bytes(&at_limit, "image/jpeg").unwrap() <= MAX_FIELD_BYTES);
        assert!(serialized_image_bytes(&over_limit, "image/jpeg").unwrap() > MAX_FIELD_BYTES);
    }

    #[test]
    fn tall_acp_images_normalize_on_initial_and_retained_text_turns() {
        use agentkit_core::Item;
        for noisy in [true, false] {
            let png = if noisy {
                noisy_png(100, MAX_IMAGE_DIMENSION + 1)
            } else {
                let mut bytes = Cursor::new(Vec::new());
                DynamicImage::new_rgb8(100, MAX_IMAGE_DIMENSION + 1)
                    .write_to(&mut bytes, ImageFormat::Png)
                    .unwrap();
                bytes.into_inner()
            };
            let url = format!("data:image/png;base64,{}", BASE64.encode(&png));
            assert_eq!(url.len() > MAX_FIELD_BYTES, noisy);
            let mut request = image_tool_request();
            request.transcript = vec![Arc::new(Item::new(
                ItemKind::User,
                vec![Part::media(Modality::Image, "image/png", DataRef::Uri(url))],
            ))];
            let original = serde_json::to_value(&request.transcript).unwrap();
            for retained in [false, true] {
                if retained {
                    request.transcript.push(Arc::new(Item::new(
                        ItemKind::User,
                        vec![Part::text("Continue")],
                    )));
                }
                let normalized = normalize_openai_images(request.clone(), None).unwrap();
                let config = OpenAIResponsesConfig::chatgpt_private(
                    "gpt-5.4",
                    Authentication::bearer("test-key"),
                )
                .with_limits(OpenAIResponsesLimits {
                    max_request_bytes: MAX_REQUEST_BYTES,
                    max_attempt_bytes: MAX_ATTEMPT_BYTES,
                    max_wire_bytes: MAX_WIRE_BYTES,
                    max_items: MAX_ITEMS,
                    max_text_bytes: MAX_FIELD_BYTES,
                });
                let wire = config.encode_request(&normalized).unwrap();
                let url = wire["input"][0]["content"][0]["image_url"]
                    .as_str()
                    .unwrap();
                assert!(url.len() <= MAX_FIELD_BYTES);
                let bytes = BASE64
                    .decode(url.strip_prefix(JPEG_DATA_URL_PREFIX).unwrap())
                    .unwrap();
                let image = image::load_from_memory(&bytes).unwrap();
                assert!(image.width() <= MAX_IMAGE_DIMENSION);
                assert!(image.height() <= MAX_IMAGE_DIMENSION);
                assert_eq!(
                    serde_json::to_value(&request.transcript[0]).unwrap(),
                    original[0]
                );
                if retained {
                    assert!(wire.to_string().contains("Continue"));
                }
            }
        }
    }

    #[test]
    fn webp_metadata_ranges_are_bounded_before_decoder_construction() {
        let mut valid = Cursor::new(Vec::new());
        DynamicImage::new_rgb8(10, 10)
            .write_to(&mut valid, ImageFormat::WebP)
            .unwrap();
        validate_webp_ranges(valid.get_ref()).unwrap();
        for nested in [false, true] {
            let mut chunks = Vec::new();
            if nested {
                chunks.extend_from_slice(b"ANMF");
                chunks.extend_from_slice(&24u32.to_le_bytes());
                chunks.extend_from_slice(&[0; 16]);
            }
            chunks.extend_from_slice(b"EXIF");
            chunks.extend_from_slice(&u32::MAX.to_le_bytes());
            let mut bytes = b"RIFF".to_vec();
            bytes.extend_from_slice(&(4 + chunks.len() as u32).to_le_bytes());
            bytes.extend_from_slice(b"WEBP");
            bytes.extend(chunks);
            assert!(validate_webp_ranges(&bytes).is_err());
            let mut request = image_tool_request();
            request.transcript = vec![Arc::new(agentkit_core::Item::new(
                ItemKind::User,
                vec![Part::media(
                    Modality::Image,
                    "image/webp",
                    DataRef::InlineBytes(bytes),
                )],
            ))];
            assert!(
                matches!(normalize_openai_images(request, None), Err(LoopError::Provider(message))
                if message == IMAGE_DECODE_ERROR)
            );
        }
    }

    #[test]
    fn webp_range_validation_checks_padding_container_and_frame_boundaries() {
        fn riff(chunks: &[u8]) -> Vec<u8> {
            let mut bytes = b"RIFF".to_vec();
            bytes.extend_from_slice(&(4 + chunks.len() as u32).to_le_bytes());
            bytes.extend_from_slice(b"WEBP");
            bytes.extend_from_slice(chunks);
            bytes
        }
        let mut chunks = b"EXIF".to_vec();
        chunks.extend_from_slice(&1u32.to_le_bytes());
        chunks.push(0);
        assert!(validate_webp_ranges(&riff(&chunks)).is_err());
        chunks.push(0);
        let mut valid = riff(&chunks);
        validate_webp_ranges(&valid).unwrap();
        valid.push(0);
        assert!(validate_webp_ranges(&valid).is_err());

        let mut frame = b"ANMF".to_vec();
        frame.extend_from_slice(&24u32.to_le_bytes());
        frame.extend_from_slice(&[0; 16]);
        frame.extend_from_slice(b"EXIF");
        frame.extend_from_slice(&8u32.to_le_bytes());
        // Child payload would fit the file but crosses its parent frame boundary.
        frame.extend_from_slice(b"JUNK");
        frame.extend_from_slice(&0u32.to_le_bytes());
        assert!(validate_webp_ranges(&riff(&frame)).is_err());
    }

    #[test]
    fn compressed_images_still_obey_source_pixel_budget() {
        let mut bytes = Cursor::new(Vec::new());
        DynamicImage::new_rgb8(4097, 4097)
            .write_to(&mut bytes, ImageFormat::Png)
            .unwrap();
        assert!(bytes.get_ref().len() < MAX_NORMALIZED_IMAGE_BYTES);
        let mut request = image_tool_request();
        request.transcript = vec![Arc::new(agentkit_core::Item::new(
            ItemKind::User,
            vec![Part::media(
                Modality::Image,
                "image/png",
                DataRef::InlineBytes(bytes.into_inner()),
            )],
        ))];
        assert!(
            matches!(normalize_openai_images(request, None), Err(LoopError::Provider(message))
            if message == IMAGE_DIMENSIONS_ERROR)
        );
    }

    #[test]
    fn fitting_inline_images_keep_original_encoding_and_metadata() {
        let png = noisy_png(10, 10);
        let mut request = image_tool_request();
        request.transcript = vec![Arc::new(agentkit_core::Item::new(
            ItemKind::User,
            vec![Part::media(
                Modality::Image,
                "image/png",
                DataRef::InlineBytes(png),
            )],
        ))];
        let original = serde_json::to_value(&request.transcript).unwrap();
        let normalized = normalize_openai_images(request, None).unwrap();
        assert_eq!(
            serde_json::to_value(&normalized.transcript).unwrap(),
            original
        );
    }

    #[test]
    fn oversized_acp_png_is_normalized_before_responses_encoding() {
        let png = noisy_png(600, 600);
        let data_url = format!("data:image/png;base64,{}", BASE64.encode(&png));
        assert!(data_url.len() > MAX_FIELD_BYTES);
        let metadata = MetadataMap::from([("source".into(), json!("acp"))]);
        let mut parts = vec![Part::Media(
            agentkit_core::MediaPart::new(Modality::Image, "image/png", DataRef::Uri(data_url))
                .with_metadata(metadata.clone()),
        )];

        normalize_openai_parts(&mut parts, None, &mut ImageNormalizationCache::default(), 0)
            .unwrap();

        let Part::Media(media) = &parts[0] else {
            panic!("expected normalized media");
        };
        assert_eq!(media.mime_type, "image/jpeg");
        assert_eq!(media.metadata, metadata);
        let DataRef::InlineBytes(bytes) = &media.data else {
            panic!("expected normalized inline bytes");
        };
        assert!(bytes.len() <= MAX_NORMALIZED_IMAGE_BYTES);
        assert!(serialized_image_bytes(&media.data, &media.mime_type).unwrap() <= MAX_FIELD_BYTES);
        let decoded = ImageReader::new(Cursor::new(bytes))
            .with_guessed_format()
            .unwrap()
            .decode()
            .unwrap();
        assert_eq!((decoded.width(), decoded.height()), (600, 600));
    }

    #[test]
    fn projected_image_failure_retains_no_rerun_guidance() {
        let mut request = image_tool_request();
        let Part::ToolResult(result) = &mut Arc::make_mut(&mut request.transcript[0]).parts[0]
        else {
            panic!("expected tool result");
        };
        result.output = ToolOutput::Parts(vec![Part::media(
            Modality::Image,
            "image/png",
            DataRef::InlineBytes(vec![0; MAX_FIELD_BYTES]),
        )]);
        let projected = super::super::adapter::project_tool_output_images(request, false).unwrap();
        let error = normalize_openai_images(projected, None).unwrap_err();
        assert!(error.to_string().contains("selected-images-not-delivered"));
        assert!(error.to_string().contains("do not retry or rerun"));
    }

    #[test]
    fn projected_tool_images_use_user_image_normalization_limits() {
        let png = noisy_png(600, 600);
        assert!(png.len() > MAX_NORMALIZED_IMAGE_BYTES);
        let mut request = image_tool_request();
        let Part::ToolResult(result) = &mut Arc::make_mut(&mut request.transcript[0]).parts[0]
        else {
            panic!("expected tool result");
        };
        result.output = ToolOutput::Parts(vec![
            Part::text("Retained diagnostic and label"),
            Part::media(Modality::Image, "image/png", DataRef::InlineBytes(png)),
        ]);
        let projected = super::super::adapter::project_tool_output_images(request, false).unwrap();
        let normalized = normalize_openai_images(projected, None).unwrap();
        let config = OpenAIResponsesConfig::chatgpt_private(
            "gpt-6-astra",
            Authentication::bearer("test-key"),
        )
        .with_limits(OpenAIResponsesLimits {
            max_request_bytes: MAX_REQUEST_BYTES,
            max_attempt_bytes: MAX_ATTEMPT_BYTES,
            max_wire_bytes: MAX_WIRE_BYTES,
            max_items: MAX_ITEMS,
            max_text_bytes: MAX_FIELD_BYTES,
        });
        let wire = config.encode_request(&normalized).unwrap();
        let image = wire["input"][1]["content"]
            .as_array()
            .unwrap()
            .iter()
            .find(|part| part["type"] == "input_image")
            .unwrap();
        let url = image["image_url"].as_str().unwrap();
        assert!(url.starts_with("data:image/jpeg;base64,"));
        assert!(url.len() <= MAX_FIELD_BYTES);
        assert!(
            wire["input"][0]["output"]
                .to_string()
                .contains("Retained diagnostic and label")
        );
    }

    #[test]
    fn selected_twelve_megapixel_jpeg_normalizes_to_native_wire_budget() {
        // Keep a high-detail region in an otherwise flat 12MP image: the valid
        // source exceeds the wire field limit but fits the managed-file limits.
        let mut image = RgbImage::from_raw(4000, 3000, vec![255u8; 4000 * 3000 * 3]).unwrap();
        for y in 0..800u32 {
            for x in 0..800u32 {
                let mut value = x
                    .wrapping_mul(747_796_405)
                    .wrapping_add(y.wrapping_mul(2_891_336_453));
                value = (value ^ (value >> 16)).wrapping_mul(2_246_822_519);
                value ^= value >> 13;
                image.put_pixel(
                    x,
                    y,
                    Rgb([value as u8, (value >> 8) as u8, (value >> 16) as u8]),
                );
            }
        }
        let mut jpeg = Vec::new();
        image::codecs::jpeg::JpegEncoder::new_with_quality(&mut jpeg, 100)
            .encode_image(&DynamicImage::ImageRgb8(image))
            .unwrap();
        assert!(jpeg.len() > MAX_NORMALIZED_IMAGE_BYTES);
        assert!(jpeg.len() <= 8 * 1024 * 1024);
        let mut request = image_tool_request();
        let Part::ToolResult(result) = &mut Arc::make_mut(&mut request.transcript[0]).parts[0]
        else {
            panic!("expected tool result");
        };
        result.output = ToolOutput::Parts(vec![
            Part::text("Selected 12MP JPEG"),
            Part::media(Modality::Image, "image/jpeg", DataRef::InlineBytes(jpeg)),
        ]);
        // Exercise the full normalizer used by begin_turn, not just byte decoding.
        let normalized = normalize_openai_images(request, None).unwrap();
        let config =
            OpenAIResponsesConfig::chatgpt_private("gpt-5.4", Authentication::bearer("test-key"))
                .with_limits(OpenAIResponsesLimits {
                    max_request_bytes: MAX_REQUEST_BYTES,
                    max_attempt_bytes: MAX_ATTEMPT_BYTES,
                    max_wire_bytes: MAX_WIRE_BYTES,
                    max_items: MAX_ITEMS,
                    max_text_bytes: MAX_FIELD_BYTES,
                });
        let wire = config.encode_request(&normalized).unwrap();
        let output = &wire["input"][0]["output"];
        assert_eq!(wire["input"][0]["call_id"], "image-call");
        assert_eq!(output[0]["type"], "input_text");
        assert_eq!(output[1]["type"], "input_image");
        let url = output[1]["image_url"].as_str().unwrap();
        assert!(url.len() <= MAX_FIELD_BYTES);
        let bytes = BASE64
            .decode(url.strip_prefix(JPEG_DATA_URL_PREFIX).unwrap())
            .unwrap();
        assert!(
            ImageReader::new(Cursor::new(bytes))
                .with_guessed_format()
                .unwrap()
                .decode()
                .is_ok()
        );
    }

    #[tokio::test]
    async fn selected_image_normalization_failure_does_not_invite_program_retry() {
        let config =
            OpenAIResponsesConfig::chatgpt_private("gpt-5.4", Authentication::bearer("test-key"));
        let inner = OpenAIResponsesAdapter::new(config)
            .unwrap()
            .start_session(SessionConfig::new("image-session"))
            .await
            .unwrap();
        let mut session = OpenAiSubscriptionSession {
            inner,
            pending_hint: None,
            context_window: tests::context_window(None),
            authentication_binding: "unused".into(),
            image_cache: ImageNormalizationCache::default(),
            system_prompt_cache: crate::provider::adapter::SystemPromptProjectionCache::default(),
        };
        let mut request = image_tool_request();
        let Part::ToolResult(result) = &mut Arc::make_mut(&mut request.transcript[0]).parts[0]
        else {
            panic!("expected tool result");
        };
        result.output = ToolOutput::Parts(vec![Part::media(
            Modality::Image,
            "image/jpeg",
            DataRef::InlineBytes(vec![0; MAX_FIELD_BYTES]),
        )]);
        let error = match session.begin_turn(request, None).await {
            Err(error) => error,
            Ok(_) => panic!("invalid image reached provider"),
        };
        assert!(matches!(error, LoopError::InvalidState(_)));
        let message = error.to_string();
        assert!(message.contains("selected-images-not-delivered"));
        assert!(message.contains("program may already have completed"));
        assert!(message.contains("do not retry or rerun the program"));
        assert!(matches!(
            tool_image_normalization_error(LoopError::Cancelled),
            LoopError::Cancelled
        ));
    }

    #[test]
    fn image_normalization_observes_turn_cancellation() {
        let controller = agentkit_core::CancellationController::new();
        let cancellation = controller.handle().checkpoint();
        controller.interrupt();
        let mut parts = vec![Part::media(
            Modality::Image,
            "image/png",
            DataRef::InlineBytes(vec![0; MAX_NORMALIZED_IMAGE_BYTES + 1]),
        )];

        assert!(matches!(
            normalize_openai_parts(
                &mut parts,
                Some(&cancellation),
                &mut ImageNormalizationCache::default(),
                0,
            ),
            Err(LoopError::Cancelled)
        ));
    }

    fn noisy_png(width: u32, height: u32) -> Vec<u8> {
        let image = RgbImage::from_fn(width, height, |x, y| {
            let mut value = x
                .wrapping_mul(747_796_405)
                .wrapping_add(y.wrapping_mul(2_891_336_453))
                .wrapping_add(2_891_336_453);
            value = (value ^ (value >> 16)).wrapping_mul(2_246_822_519);
            value ^= value >> 13;
            Rgb([value as u8, (value >> 8) as u8, (value >> 16) as u8])
        });
        let mut bytes = Cursor::new(Vec::new());
        DynamicImage::ImageRgb8(image)
            .write_to(&mut bytes, ImageFormat::Png)
            .unwrap();
        bytes.into_inner()
    }

    #[test]
    fn subscription_uses_unbounded_inference_policy() {
        let config = subscription_resilience();
        assert_eq!(config.max_retries, usize::MAX);
        assert!(config.is_unbounded());
        assert_eq!(config.attempt_timeout, None);
        assert_eq!(
            config.stream_idle_timeout,
            Some(Duration::from_secs(5 * 60))
        );
        assert_eq!(config.initial_backoff, Duration::from_secs(1));
        assert_eq!(config.max_backoff, Duration::from_secs(60));
        assert_eq!(MODEL_CATALOG_AUTH_TIMEOUT, Duration::from_secs(5));
    }

    #[test]
    fn subscription_auth_timeout_uses_effective_attempt_and_caps_at_thirty_seconds() {
        let mut config = subscription_resilience();
        assert_eq!(auth_timeout(&config), Duration::from_secs(30));

        config.attempt_timeout = Some(Duration::from_secs(5));
        assert_eq!(auth_timeout(&config), Duration::from_secs(5));

        config.attempt_timeout = None;
        config.retry_budget = Duration::from_secs(10);
        assert_eq!(auth_timeout(&config), Duration::from_secs(10));
    }

    #[test]
    fn authentication_deadline_rejects_unrepresentable_duration() {
        let error = auth::checked_deadline(Duration::MAX).unwrap_err();
        assert!(error.to_string().contains("monotonic clock range"));
    }

    #[test]
    fn legacy_continuation_binding_matches_current_authentication() {
        let digest = "a".repeat(64);
        let legacy = json!({
            "account_id_digest": digest,
            "login_generation": "generation-1",
        });
        let current = format!("openai-chatgpt-v1:{digest}:generation-1");
        assert!(legacy_continuation_matches_authentication(
            &legacy, &current
        ));
        assert!(!legacy_continuation_matches_authentication(
            &legacy,
            &format!("openai-chatgpt-v1:{digest}:generation-2"),
        ));
    }

    #[test]
    fn migrates_legacy_continuation_before_agentkit_encoding() {
        let digest = "a".repeat(64);
        let binding = format!("openai-chatgpt-v1:{digest}:generation-1");
        let legacy = json!({
            "schema_version": 1,
            "account_binding": {
                "account_id_digest": digest,
                "login_generation": "generation-1",
            },
            "model": "gpt-5.4",
            "session_id": "session-1",
            "response_id": "response-1",
            "item_id": "item-1",
            "output_index": 0,
            "kind": "function_call",
        });
        for (field, value) in [
            ("model", json!(null)),
            ("model", json!("")),
            ("session_id", json!("other-session")),
        ] {
            let mut malformed = legacy.clone();
            malformed[field] = value;
            let mut metadata =
                MetadataMap::from([(LEGACY_CONTINUATION_METADATA.into(), malformed)]);
            assert!(
                migrate_legacy_continuation(
                    &mut metadata,
                    "session-1",
                    &binding,
                    "function_call",
                    false,
                )
                .is_err()
            );
        }
        let mut metadata = MetadataMap::from([(LEGACY_CONTINUATION_METADATA.into(), legacy)]);

        migrate_legacy_continuation(&mut metadata, "session-1", &binding, "function_call", false)
            .unwrap();

        assert!(!metadata.contains_key(LEGACY_CONTINUATION_METADATA));
        assert_eq!(metadata[CONTINUATION_METADATA]["schema_version"], 3);
        assert_eq!(
            metadata[CONTINUATION_METADATA]["authentication_binding"],
            binding
        );
        assert_eq!(metadata[CONTINUATION_METADATA]["item_id"], "item-1");
        assert_eq!(metadata[CONTINUATION_METADATA]["model"], "gpt-5.4");
    }

    #[test]
    fn authentication_attempt_is_bound_and_redacted() {
        let record = auth::test_support::token_record("secret-token", "account-1", "generation-1");
        let attempt = authentication_attempt(record).unwrap();
        assert_eq!(
            attempt.headers()["ChatGPT-Account-ID"],
            HeaderValue::from_static("account-1")
        );
        assert!(attempt.headers()["authorization"].is_sensitive());
        assert!(attempt.headers()["ChatGPT-Account-ID"].is_sensitive());
        let binding = attempt.binding().unwrap();
        assert!(binding.starts_with("openai-chatgpt-v1:"));
        assert!(!binding.contains("account-1"));
        assert!(binding.ends_with(":generation-1"));
        assert!(!format!("{attempt:?}").contains("secret-token"));
    }

    #[tokio::test]
    async fn model_catalog_cache_retries_after_failure() {
        let cache = SubscriptionModelCatalogCache::default();
        let binding = auth::test_support::token_record("token", "account", "generation")
            .binding()
            .unwrap();

        let first = cache
            .get_or_try_init(&binding, || async { Err(protocol("temporary failure")) })
            .await;
        assert!(first.is_err());

        let retry = cache
            .get_or_try_init(&binding, || async {
                Ok(SubscriptionModelCatalog {
                    visible_models: vec!["recovered".into()],
                    ..Default::default()
                })
            })
            .await
            .unwrap();
        assert_eq!(retry.visible_models, ["recovered"]);
    }

    #[tokio::test]
    async fn model_catalog_cache_retries_after_cancelled_initializer() {
        let cache = SubscriptionModelCatalogCache::default();
        let binding = auth::test_support::token_record("token", "account", "generation")
            .binding()
            .unwrap();
        let (started, waiting) = tokio::sync::oneshot::channel();
        let pending_cache = cache.clone();
        let pending_binding = binding.clone();
        let pending = tokio::spawn(async move {
            pending_cache
                .get_or_try_init(&pending_binding, || async {
                    started.send(()).unwrap();
                    std::future::pending::<Result<SubscriptionModelCatalog, LoopError>>().await
                })
                .await
        });
        waiting.await.unwrap();
        pending.abort();
        assert!(pending.await.unwrap_err().is_cancelled());
        let retry = cache
            .get_or_try_init(&binding, || async {
                Ok(SubscriptionModelCatalog {
                    visible_models: vec!["retry".into()],
                    ..Default::default()
                })
            })
            .await
            .unwrap();
        let reused = cache
            .get_or_try_init(&binding, || async {
                Err(protocol("cached initialization must not run"))
            })
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&retry, &reused));
        assert_eq!(reused.visible_models, ["retry"]);
    }

    #[tokio::test]
    async fn model_catalog_cache_retries_after_initializer_unwind() {
        let cache = SubscriptionModelCatalogCache::default();
        let binding = auth::test_support::token_record("token", "account", "generation")
            .binding()
            .unwrap();
        let failed_cache = cache.clone();
        let failed_binding = binding.clone();
        let failed = tokio::spawn(async move {
            failed_cache
                .get_or_try_init(&failed_binding, || async {
                    panic!("catalog initializer interrupted");
                })
                .await
        });
        assert!(failed.await.unwrap_err().is_panic());
        let retry = cache
            .get_or_try_init(&binding, || async {
                Ok(SubscriptionModelCatalog {
                    visible_models: vec!["retry".into()],
                    ..Default::default()
                })
            })
            .await
            .unwrap();
        assert_eq!(retry.visible_models, ["retry"]);
    }

    #[tokio::test]
    async fn late_catalog_initialization_cannot_replace_a_new_binding() {
        let cache = SubscriptionModelCatalogCache::default();
        let old_binding = auth::test_support::token_record("old", "account", "old")
            .binding()
            .unwrap();
        let new_binding = auth::test_support::token_record("new", "account", "new")
            .binding()
            .unwrap();
        let (started, waiting) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let old_cache = cache.clone();
        let old = tokio::spawn(async move {
            old_cache
                .get_or_try_init(&old_binding, || async {
                    started.send(()).unwrap();
                    released.await.unwrap();
                    Ok(SubscriptionModelCatalog {
                        visible_models: vec!["old".into()],
                        ..Default::default()
                    })
                })
                .await
                .unwrap()
        });
        waiting.await.unwrap();
        let new = cache
            .get_or_try_init(&new_binding, || async {
                Ok(SubscriptionModelCatalog {
                    visible_models: vec!["new".into()],
                    ..Default::default()
                })
            })
            .await
            .unwrap();
        release.send(()).unwrap();
        assert_eq!(old.await.unwrap().visible_models, ["old"]);
        let reused = cache
            .get_or_try_init(&new_binding, || async {
                Err(protocol("new binding must retain its initialized catalog"))
            })
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&new, &reused));
        assert_eq!(reused.visible_models, ["new"]);
    }

    #[test]
    fn catalog_parser_filters_orders_and_deduplicates_visible_models() {
        let too_long = format!("g{}", "x".repeat(MAX_CATALOG_MODEL_ID_BYTES));
        let catalog = parse_model_catalog(&json!({"models": [
            {"slug": "hidden", "visibility": "hide", "priority": 0, "context_window": 300000},
            {"slug": "later", "visibility": "list", "priority": 20, "context_window": 200000},
            {"slug": "first", "visibility": "list", "priority": 10, "supported_in_api": false},
            {"slug": "same-priority", "visibility": "list", "priority": 10},
            {"slug": "later", "visibility": "list", "priority": 30},
            {"slug": "bad slug", "visibility": "list", "priority": 1, "context_window": 1},
            {"slug": too_long, "visibility": "list", "priority": 1, "context_window": 1}
        ]}))
        .unwrap();

        assert_eq!(catalog.visible_models, ["first", "same-priority", "later"]);
        assert_eq!(catalog.context_windows.get("hidden"), Some(&300000));
        assert_eq!(catalog.context_windows.get("later"), Some(&200000));
        assert_eq!(catalog.context_windows.len(), 2);
        assert!(catalog.known_models.contains("hidden"));
        assert!(catalog.known_models.contains("same-priority"));
        assert!(!catalog.known_models.contains("bad slug"));
    }

    #[test]
    fn image_normalization_cache_reuses_and_bounds_entries() {
        use agentkit_core::{Item, MetadataMap, SessionId, TurnId};

        let mut image = RgbImage::new(MAX_IMAGE_DIMENSION + 16, 64);
        for (x, y, pixel) in image.enumerate_pixels_mut() {
            *pixel = Rgb([(x % 251) as u8, (y % 251) as u8, 42]);
        }
        let mut png = Vec::new();
        DynamicImage::ImageRgb8(image)
            .write_to(&mut Cursor::new(&mut png), ImageFormat::Png)
            .unwrap();
        let make_request = || TurnRequest {
            session_id: SessionId::new("img-cache"),
            turn_id: TurnId::new("turn-1"),
            transcript: vec![Arc::new(Item::new(
                ItemKind::User,
                vec![Part::media(
                    Modality::Image,
                    "image/png",
                    DataRef::InlineBytes(png.clone()),
                )],
            ))],
            available_tools: Arc::default(),
            cache: None,
            metadata: MetadataMap::new(),
        };
        let mut cache = ImageNormalizationCache::default();
        let first = normalize_openai_images_cached(make_request(), None, &mut cache).unwrap();
        assert_eq!(cache.entries.len(), 1);
        assert!(cache.total_bytes > 0);
        let second = normalize_openai_images_cached(make_request(), None, &mut cache).unwrap();
        assert_eq!(first.transcript, second.transcript);
        assert_eq!(cache.entries.len(), 1);

        // Text-only transcripts bypass image normalization entirely.
        let text_only = TurnRequest {
            session_id: SessionId::new("text-only"),
            turn_id: TurnId::new("turn-1"),
            transcript: vec![Arc::new(Item::text(ItemKind::User, "hello"))],
            available_tools: Arc::default(),
            cache: None,
            metadata: MetadataMap::new(),
        };
        assert!(
            !text_only
                .transcript
                .iter()
                .any(|item| item_needs_image_normalization(item))
        );
        assert!(
            make_request()
                .transcript
                .iter()
                .any(|item| item_needs_image_normalization(item))
        );

        // Eviction respects MAX_IMAGE_CACHE_ENTRIES.
        for idx in 0..(MAX_IMAGE_CACHE_ENTRIES + 4) {
            cache.insert(
                ImageCacheKey {
                    digest: blake3::hash(&idx.to_le_bytes()),
                    raw_text: false,
                    mime_type: "image/png".into(),
                    exceeds_wire_budget: false,
                },
                CachedNormalizedImage::Unchanged,
            );
        }
        assert_eq!(cache.entries.len(), MAX_IMAGE_CACHE_ENTRIES);

        // Mixed hit/miss requests preserve the cached projected Arc<Item> pointer
        // for previously normalized items instead of reprocessing them.
        let mut mixed_cache = ImageNormalizationCache::default();
        let old_item = Arc::new(Item::new(
            ItemKind::User,
            vec![Part::media(
                Modality::Image,
                "image/png",
                DataRef::InlineBytes(png.clone()),
            )],
        ));
        let new_item = Arc::new(Item::new(
            ItemKind::User,
            vec![Part::media(
                Modality::Image,
                "image/png",
                DataRef::InlineBytes(png.clone()),
            )],
        ));
        let turn1 = normalize_openai_images_cached(
            TurnRequest {
                session_id: SessionId::new("mixed"),
                turn_id: TurnId::new("t1"),
                transcript: vec![Arc::clone(&old_item)],
                available_tools: Arc::default(),
                cache: None,
                metadata: MetadataMap::new(),
            },
            None,
            &mut mixed_cache,
        )
        .unwrap();
        assert!(mixed_cache.has_item(&old_item));
        assert!(!mixed_cache.has_item(&new_item));
        let turn2 = normalize_openai_images_cached(
            TurnRequest {
                session_id: SessionId::new("mixed"),
                turn_id: TurnId::new("t2"),
                transcript: vec![Arc::clone(&old_item), Arc::clone(&new_item)],
                available_tools: Arc::default(),
                cache: None,
                metadata: MetadataMap::new(),
            },
            None,
            &mut mixed_cache,
        )
        .unwrap();
        assert!(Arc::ptr_eq(&turn1.transcript[0], &turn2.transcript[0]));

        // Unchanged fitting images reuse the canonical Arc<Item> with zero retained bytes.
        let small_png = noisy_png(10, 10);
        let unchanged_item = Arc::new(Item::new(
            ItemKind::User,
            vec![Part::media(
                Modality::Image,
                "image/png",
                DataRef::InlineBytes(small_png),
            )],
        ));
        let mut unchanged_cache = ImageNormalizationCache::default();
        let unchanged_out = normalize_openai_images_cached(
            TurnRequest {
                session_id: SessionId::new("unchanged"),
                turn_id: TurnId::new("t1"),
                transcript: vec![Arc::clone(&unchanged_item)],
                available_tools: Arc::default(),
                cache: None,
                metadata: MetadataMap::new(),
            },
            None,
            &mut unchanged_cache,
        )
        .unwrap();
        assert!(Arc::ptr_eq(&unchanged_item, &unchanged_out.transcript[0]));
        assert_eq!(unchanged_cache.items_bytes, 0);

        // A projected item whose retained payload exceeds MAX_IMAGE_CACHE_BYTES is skipped.
        let mut oversized_cache = ImageNormalizationCache::default();
        let oversized_item = Arc::new(Item::new(
            ItemKind::User,
            vec![
                Part::media(Modality::Image, "image/png", DataRef::InlineBytes(png)),
                Part::text("x".repeat(MAX_IMAGE_CACHE_BYTES + 1)),
            ],
        ));
        normalize_openai_images_cached(
            TurnRequest {
                session_id: SessionId::new("oversized"),
                turn_id: TurnId::new("t1"),
                transcript: vec![Arc::clone(&oversized_item)],
                available_tools: Arc::default(),
                cache: None,
                metadata: MetadataMap::new(),
            },
            None,
            &mut oversized_cache,
        )
        .unwrap();
        assert!(oversized_cache.get_item(&oversized_item).is_none());
        assert_eq!(oversized_cache.items_bytes, 0);
    }
}

#[cfg(test)]
#[path = "chatgpt_image_tests.rs"]
mod image_tests;

#[cfg(test)]
mod websocket_tests;

#[cfg(test)]
pub(super) mod catalog_tests;

#[cfg(test)]
mod native_catalog_tests;
