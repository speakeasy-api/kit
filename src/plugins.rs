use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    ffi::{OsStr, OsString},
    io::{self, Cursor, Read, Seek, Write},
    path::{Component, Path, PathBuf},
    process::{Command, Stdio},
    sync::{Arc, RwLock, mpsc},
    thread,
    time::{Duration, Instant, SystemTime},
};

use agentkit_plugins::{AgentPlugin, PluginDiagnosticKind, PluginMcpServer};
use agentkit_tool_skills::{Skill, SkillRegistry};
use flate2::read::GzDecoder;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use url::{Host, Url};

use crate::process_tree::{isolate_process_tree, terminate_process_tree_with_pid};
use crate::resilient_fs::{self as fs, File, OpenOptions};

const MAX_DOWNLOAD_BYTES: u64 = 64 * 1024 * 1024;
const MAX_ARCHIVE_ENTRIES: usize = 10_000;
const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_EXPANDED_BYTES: u64 = 256 * 1024 * 1024;
const MAX_TAR_STREAM_BYTES: u64 = MAX_EXPANDED_BYTES + 16 * 1024 * 1024;
const MAX_GIT_TREE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_GIT_METADATA_BYTES: u64 = 16 * 1024 * 1024;
const MAX_GIT_DIAGNOSTIC_BYTES: u64 = 64 * 1024;
const MAX_GIT_OBJECT_ENTRIES: usize = MAX_ARCHIVE_ENTRIES * 10;
const GIT_COMMAND_TIMEOUT: Duration = Duration::from_secs(120);
const GIT_OBJECT_SCAN_INITIAL_DELAY: Duration = Duration::from_millis(100);
const GIT_OBJECT_SCAN_MAX_DELAY: Duration = Duration::from_secs(1);
const STALE_STAGING_AGE: Duration = Duration::from_secs(24 * 60 * 60);
const GIT_CACHE_VERSION: &str = "git-v1";
const GIT_PRIVATE_FETCH_REF: &str = "refs/kit/plugin-source";

struct LimitedReader<R> {
    inner: R,
    remaining: u64,
}

impl<R: Read> Read for LimitedReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.remaining == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "plugin tar stream exceeds expanded size limit",
            ));
        }
        let limit = usize::try_from(self.remaining.min(buffer.len() as u64)).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "plugin read limit is too large")
        })?;
        let read = self.inner.read(&mut buffer[..limit])?;
        self.remaining -= read as u64;
        Ok(read)
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "source", rename_all = "lowercase")]
pub enum PluginConfig {
    Path {
        path: PathBuf,
    },
    Archive {
        url: String,
        sha256: String,
        subdir: Option<PathBuf>,
    },
    Git {
        url: String,
        rev: Option<String>,
        subdir: Option<String>,
    },
}

#[derive(Clone, Debug)]
pub struct ResolvedPluginMcp {
    pub(crate) alias: String,
    pub(crate) manifest_name: String,
    pub(crate) root: PathBuf,
    pub(crate) data_dir: PathBuf,
    pub(crate) servers: Vec<PluginMcpServer>,
}

#[derive(Clone, Debug, Default)]
pub struct ResolvedPlugins {
    pub package_roots: Vec<PathBuf>,
    pub skill_directories: Vec<PathBuf>,
    pub skills: Vec<Skill>,
    pub mcp_plugins: Vec<ResolvedPluginMcp>,
    pub(crate) package_aliases: Vec<String>,
    pub(crate) generation_lock: Option<Arc<std::fs::File>>,
}

#[derive(Deserialize)]
struct PluginConfigFile {
    #[serde(default)]
    plugins: BTreeMap<String, PluginConfig>,
}

#[derive(Clone)]
pub struct PluginRuntime {
    inner: Arc<PluginRuntimeInner>,
}

struct PluginRuntimeInner {
    config_path: PathBuf,
    runtime_root: PathBuf,
    cache_root: PathBuf,
    skill_cache_root: PathBuf,
    data_root: PathBuf,
    published: RwLock<PublishedPlugins>,
    generation_barrier: Arc<tokio::sync::RwLock<()>>,
}

const SKILL_GENERATION_CLEANUP_INTERVAL: Duration = Duration::from_secs(3600);

#[derive(Clone)]
struct PublishedPlugins {
    resolved: Arc<ResolvedPlugins>,
    source_fingerprint: Option<SourceFingerprint>,
    last_cleanup: Option<std::time::Instant>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PlannedGitRevision {
    fetch_revision: GitRevision,
    raw_oid: String,
    commit_oid: String,
}

enum GitSourceRevision<'a> {
    Unplanned(&'a GitRevision),
    Planned(&'a PlannedGitRevision),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CachedPathStat {
    stat_signature: blake3::Hash,
    tree_fingerprint: blake3::Hash,
    computed_at: std::time::SystemTime,
}

#[derive(Clone, Debug)]
struct SourceFingerprint {
    candidate: blake3::Hash,
    resolved: blake3::Hash,
    remote_revisions: BTreeMap<(String, Option<String>), PlannedGitRevision>,
    path_stats: BTreeMap<PathBuf, CachedPathStat>,
    loaded: BTreeSet<String>,
    complete: bool,
    config_cache: Option<(blake3::Hash, Arc<BTreeMap<String, PluginConfig>>)>,
}

#[derive(Clone)]
struct PlannedPathSource {
    canonical_root: PathBuf,
    tree_fingerprint: blake3::Hash,
}

#[derive(Clone)]
struct SourcePlan {
    remote_revisions: BTreeMap<(String, Option<String>), PlannedGitRevision>,
    path_stats: BTreeMap<PathBuf, CachedPathStat>,
    candidate_fingerprint: blake3::Hash,
    path_sources: BTreeMap<String, PlannedPathSource>,
    git_revisions: BTreeMap<String, PlannedGitRevision>,
    skipped: BTreeSet<String>,
    loaded: BTreeSet<String>,
}

#[derive(Clone, Debug)]
struct ResolvedGitRevision {
    raw_oid: String,
    commit_oid: String,
}

#[derive(Debug)]
struct ResolvedGitSource {
    root: PathBuf,
    revision: ResolvedGitRevision,
}

struct BlockingResolution {
    resolved: ResolvedPlugins,
    git_revisions: BTreeMap<String, ResolvedGitRevision>,
    skipped: BTreeSet<String>,
    cached: BTreeSet<String>,
}

#[derive(Debug)]
pub(crate) struct StagedPlugins {
    pub(crate) resolved: Arc<ResolvedPlugins>,
    source_fingerprint: SourceFingerprint,
    cleaned_at: Option<std::time::Instant>,
    fingerprint_changed: bool,
}

impl SourcePlan {
    fn verify_path_fingerprints(
        &self,
        configs: &BTreeMap<String, PluginConfig>,
        runtime_root: &Path,
    ) -> Result<(), String> {
        let configured_paths = configs
            .iter()
            .filter(|(alias, config)| {
                matches!(config, PluginConfig::Path { .. }) && !self.skipped.contains(*alias)
            })
            .count();
        if configured_paths != self.path_sources.len() {
            return Err("not all staged plugin paths have fingerprints".into());
        }
        for (alias, config) in configs {
            let PluginConfig::Path { path } = config else {
                continue;
            };
            if self.skipped.contains(alias) {
                continue;
            }
            let expected = self
                .path_sources
                .get(alias)
                .ok_or_else(|| format!("path fingerprint for plugin {alias:?} was not retained"))?;
            let verification_error =
                || format!("plugin path for {alias:?} could not be verified after staging");
            let root = resolve_path(path, runtime_root).map_err(|_| verification_error())?;
            let actual = local_plugin_tree_fingerprint(&root).map_err(|_| verification_error())?;
            if root != expected.canonical_root || actual != expected.tree_fingerprint {
                return Err(format!("plugin path for {alias:?} changed during staging"));
            }
        }
        Ok(())
    }

    fn verified_fingerprint(
        &self,
        configs: &BTreeMap<String, PluginConfig>,
        resolved: &BTreeMap<String, ResolvedGitRevision>,
        complete: bool,
    ) -> Result<SourceFingerprint, String> {
        let staged = self
            .git_revisions
            .iter()
            .filter(|(alias, _)| !self.skipped.contains(*alias));
        if resolved.len() != staged.clone().count() {
            return Err("not all staged Git revisions were verified".into());
        }
        let mut fingerprint = blake3::Hasher::new();
        fingerprint.update(b"kit-plugin-resolved-sources-v1");
        fingerprint.update(self.candidate_fingerprint.as_bytes());
        for (alias, planned) in staged {
            let verified = resolved
                .get(alias)
                .ok_or_else(|| format!("Git revision for plugin {alias:?} was not verified"))?;
            if verified.raw_oid != planned.raw_oid || verified.commit_oid != planned.commit_oid {
                return Err(format!(
                    "Git revision for plugin {alias:?} moved during staging"
                ));
            }
            hash_fingerprint_field(&mut fingerprint, alias.as_bytes());
            hash_fingerprint_field(&mut fingerprint, verified.raw_oid.as_bytes());
            hash_fingerprint_field(&mut fingerprint, verified.commit_oid.as_bytes());
        }
        Ok(SourceFingerprint {
            candidate: self.candidate_fingerprint,
            resolved: fingerprint.finalize(),
            remote_revisions: self.remote_revisions.clone(),
            path_stats: self.path_stats.clone(),
            loaded: configs
                .keys()
                .filter(|alias| !self.skipped.contains(*alias))
                .cloned()
                .collect(),
            complete,
            config_cache: None,
        })
    }
}

impl PluginRuntime {
    /// Resolve a private plugin generation for another workspace without
    /// changing this runtime's published generation or reload coordination.
    pub(crate) async fn for_workspace(&self, root: &Path) -> Result<Self, String> {
        Self::load(
            self.inner.config_path.clone(),
            root.to_path_buf(),
            self.inner.cache_root.clone(),
            self.inner.data_root.clone(),
        )
        .await
    }

    pub async fn load(
        config_path: PathBuf,
        runtime_root: PathBuf,
        cache_root: PathBuf,
        data_root: PathBuf,
    ) -> Result<Self, String> {
        let runtime = Self::new(
            config_path,
            runtime_root,
            cache_root,
            data_root,
            ResolvedPlugins::default(),
        );
        let staged = runtime.stage().await?;
        runtime.publish(staged);
        Ok(runtime)
    }

    pub fn new(
        config_path: PathBuf,
        runtime_root: PathBuf,
        cache_root: PathBuf,
        data_root: PathBuf,
        initial: ResolvedPlugins,
    ) -> Self {
        let skill_cache_root = cache_root.clone();
        Self {
            inner: Arc::new(PluginRuntimeInner {
                config_path,
                runtime_root,
                cache_root,
                skill_cache_root,
                data_root,
                published: RwLock::new(PublishedPlugins {
                    resolved: Arc::new(initial),
                    source_fingerprint: None,
                    last_cleanup: None,
                }),
                generation_barrier: Arc::new(tokio::sync::RwLock::new(())),
            }),
        }
    }

    pub(crate) fn watch_paths(&self) -> (PathBuf, Vec<PathBuf>) {
        let fingerprint = self.published().source_fingerprint;
        let trees = fingerprint
            .and_then(|fp| fp.config_cache)
            .into_iter()
            .flat_map(|(_, configs)| {
                configs
                    .values()
                    .filter_map(|config| match config {
                        PluginConfig::Path { path } => Some(self.inner.runtime_root.join(path)),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        (self.inner.config_path.clone(), trees)
    }

    pub fn snapshot(&self) -> Arc<ResolvedPlugins> {
        match self.inner.published.read() {
            Ok(published) => published.resolved.clone(),
            Err(poisoned) => poisoned.into_inner().resolved.clone(),
        }
    }

    fn published(&self) -> PublishedPlugins {
        match self.inner.published.read() {
            Ok(published) => published.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    pub(crate) async fn stage(&self) -> Result<StagedPlugins, String> {
        self.stage_with_git_runner(Arc::new(SystemGitRunner::default()))
            .await
    }

    pub(crate) async fn stage_for_poll(&self) -> Result<StagedPlugins, String> {
        self.stage_with_policy(Arc::new(SystemGitRunner::default()), false)
            .await
    }

    async fn stage_with_git_runner(
        &self,
        runner: Arc<dyn GitRunner + Send>,
    ) -> Result<StagedPlugins, String> {
        self.stage_with_policy(runner, true).await
    }

    async fn stage_with_policy(
        &self,
        runner: Arc<dyn GitRunner + Send>,
        refresh_remote: bool,
    ) -> Result<StagedPlugins, String> {
        stage_with_skill_cache(&self.inner, self.published(), runner, refresh_remote)
            .await
            .map_err(bounded_diagnostic)
    }

    pub(crate) async fn generation_lease(&self) -> tokio::sync::OwnedRwLockReadGuard<()> {
        self.inner.generation_barrier.clone().read_owned().await
    }

    pub(crate) async fn generation_writer(&self) -> tokio::sync::OwnedRwLockWriteGuard<()> {
        self.inner.generation_barrier.clone().write_owned().await
    }

    pub(crate) fn publish(&self, staged: StagedPlugins) {
        let mut published = match self.inner.published.write() {
            Ok(published) => published,
            Err(poisoned) => poisoned.into_inner(),
        };
        let unchanged = published
            .source_fingerprint
            .as_ref()
            .is_some_and(|current| current.resolved == staged.source_fingerprint.resolved)
            && Arc::ptr_eq(&published.resolved, &staged.resolved);
        if !unchanged {
            published.resolved = staged.resolved;
        }
        published.source_fingerprint = Some(staged.source_fingerprint);
        if let Some(cleaned_at) = staged.cleaned_at {
            published.last_cleanup = Some(cleaned_at);
        }
        let current = published.resolved.clone();
        drop(published);
        if !unchanged {
            cleanup_runtime_skill_generations(&self.inner.skill_cache_root, &current);
            let mut published = match self.inner.published.write() {
                Ok(published) => published,
                Err(poisoned) => poisoned.into_inner(),
            };
            published.last_cleanup = Some(std::time::Instant::now());
        }
    }

    /// Updates only the cached source fingerprint when the published `ResolvedPlugins`
    /// generation is still identical by pointer, avoiding any generation replacement
    /// or skill-directory cleanup without holding `generation_writer`. Returns `false`
    /// if another runtime already published a newer generation.
    pub(crate) fn publish_fingerprint_only(&self, staged: StagedPlugins) -> bool {
        if staged.cleaned_at.is_none() && !staged.fingerprint_changed {
            let published = match self.inner.published.read() {
                Ok(published) => published,
                Err(poisoned) => poisoned.into_inner(),
            };
            return Arc::ptr_eq(&published.resolved, &staged.resolved);
        }
        let mut published = match self.inner.published.write() {
            Ok(published) => published,
            Err(poisoned) => poisoned.into_inner(),
        };
        if Arc::ptr_eq(&published.resolved, &staged.resolved) {
            published.source_fingerprint = Some(staged.source_fingerprint);
            if let Some(cleaned_at) = staged.cleaned_at {
                published.last_cleanup = Some(cleaned_at);
            }
            true
        } else {
            false
        }
    }
}

impl Drop for PluginRuntimeInner {
    fn drop(&mut self) {}
}

pub(crate) fn bounded_diagnostic(mut message: String) -> String {
    const LIMIT: usize = 2_048;
    const ELLIPSIS: &str = "...";
    if message.len() > LIMIT {
        let mut end = LIMIT - ELLIPSIS.len();
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
        message.push_str(ELLIPSIS);
    }
    message
}

pub async fn resolve(
    configs: &BTreeMap<String, PluginConfig>,
    runtime_root: &Path,
    cache_root: &Path,
    data_root: &Path,
) -> Result<ResolvedPlugins, String> {
    resolve_with_skill_cache(configs, runtime_root, cache_root, cache_root, data_root).await
}

async fn resolve_with_skill_cache(
    configs: &BTreeMap<String, PluginConfig>,
    runtime_root: &Path,
    cache_root: &Path,
    skill_cache_root: &Path,
    data_root: &Path,
) -> Result<ResolvedPlugins, String> {
    let configs = configs.clone();
    let runtime_root = runtime_root.to_path_buf();
    let cache_root = cache_root.to_path_buf();
    let skill_cache_root = skill_cache_root.to_path_buf();
    let data_root = data_root.to_path_buf();
    let resolution = tokio::task::spawn_blocking(move || {
        resolve_blocking(
            &configs,
            &runtime_root,
            &cache_root,
            &skill_cache_root,
            &data_root,
            None,
            &SystemGitRunner::default(),
        )
    })
    .await
    .map_err(|error| format!("plugin resolver task failed: {error}"))??;
    let mut resolved = resolution.resolved;
    if !resolved.skill_directories.is_empty() {
        require_skill_directories(&resolved.skill_directories)?;
        let registry = SkillRegistry::from_skill_dirs(resolved.skill_directories.clone())
            .discover_skills()
            .await;
        resolved.skills = registry.skills().into_iter().cloned().collect();
    }
    Ok(resolved)
}

enum BlockingStage {
    Reused {
        resolved: Arc<ResolvedPlugins>,
        source_fingerprint: SourceFingerprint,
        cleaned_at: Option<std::time::Instant>,
        fingerprint_changed: bool,
    },
    Fresh {
        resolved: ResolvedPlugins,
        source_fingerprint: SourceFingerprint,
        cleaned_at: Option<std::time::Instant>,
    },
}

async fn stage_with_skill_cache(
    inner: &PluginRuntimeInner,
    published: PublishedPlugins,
    runner: Arc<dyn GitRunner + Send>,
    refresh_remote: bool,
) -> Result<StagedPlugins, String> {
    let config_path = inner.config_path.clone();
    let runtime_root = inner.runtime_root.clone();
    let cache_root = inner.cache_root.clone();
    let skill_cache_root = inner.skill_cache_root.clone();
    let data_root = inner.data_root.clone();
    let staged = tokio::task::spawn_blocking(move || -> Result<BlockingStage, String> {
        let contents = match crate::config_files::read_to_string(&config_path) {
            Ok(contents) => contents,
            Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
            Err(error) => {
                return Err(format!(
                    "could not read plugin config {}: {error}",
                    config_path.display()
                ));
            }
        };
        let config_hash = blake3::hash(contents.as_bytes());
        let config_hash_unchanged = published
            .source_fingerprint
            .as_ref()
            .and_then(|fingerprint| fingerprint.config_cache.as_ref())
            .is_some_and(|(hash, _)| *hash == config_hash);
        let configs = if let Some(cached_configs) = published
            .source_fingerprint
            .as_ref()
            .and_then(|fingerprint| fingerprint.config_cache.as_ref())
            .filter(|(hash, _)| *hash == config_hash)
            .map(|(_, configs)| Arc::clone(configs))
        {
            cached_configs
        } else if contents.is_empty() {
            Arc::new(BTreeMap::new())
        } else {
            Arc::new(
                toml::from_str::<PluginConfigFile>(&contents)
                    .map_err(|error| {
                        format!("invalid plugin config {}: {error}", config_path.display())
                    })?
                    .plugins,
            )
        };
        let mut cleaned_at = None;
        if published.source_fingerprint.is_none()
            || published
                .last_cleanup
                .is_none_or(|at| at.elapsed() >= SKILL_GENERATION_CLEANUP_INTERVAL)
        {
            cleanup_runtime_skill_generations(&skill_cache_root, &published.resolved);
            cleaned_at = Some(std::time::Instant::now());
        }
        if configs.is_empty()
            && let Some(mut source_fingerprint) =
                published.source_fingerprint.clone().filter(|fp| {
                    fp.complete
                        && fp.loaded.is_empty()
                        && fp.remote_revisions.is_empty()
                        && fp.path_stats.is_empty()
                        && fp
                            .config_cache
                            .as_ref()
                            .is_some_and(|(_, cached)| cached.is_empty())
                })
        {
            source_fingerprint.config_cache = Some((config_hash, configs));
            return Ok(BlockingStage::Reused {
                resolved: published.resolved,
                source_fingerprint,
                cleaned_at,
                fingerprint_changed: !config_hash_unchanged,
            });
        }
        // Polls still inspect every local source and config entry, but reuse
        // verified remote revisions. Invocation probes mutable refs and falls
        // back to the verified revision when the remote is unreachable.
        // A missing path unloads its plugin. Any other failure serves the cached
        // generation, and unloads the plugin when that cache is unusable.
        let cached = published.source_fingerprint.as_ref();
        let mut source_plan = source_plan_with_cached_revisions(
            &configs,
            &runtime_root,
            &cache_root,
            runner.as_ref(),
            cached.map(|fingerprint| &fingerprint.remote_revisions),
            cached.map(|fingerprint| &fingerprint.path_stats),
            refresh_remote,
            cached
                .map(|fingerprint| fingerprint.loaded.clone())
                .unwrap_or_default(),
        )?;
        if let Some(mut source_fingerprint) = published.source_fingerprint.filter(|fingerprint| {
            fingerprint.complete && fingerprint.candidate == source_plan.candidate_fingerprint
        }) {
            let fingerprint_changed = !config_hash_unchanged
                || source_fingerprint.remote_revisions != source_plan.remote_revisions
                || source_fingerprint.path_stats != source_plan.path_stats;
            source_fingerprint.remote_revisions = source_plan.remote_revisions;
            source_fingerprint.path_stats = source_plan.path_stats;
            source_fingerprint.config_cache = Some((config_hash, configs));
            return Ok(BlockingStage::Reused {
                resolved: published.resolved,
                source_fingerprint,
                cleaned_at,
                fingerprint_changed,
            });
        }
        if cleaned_at.is_none() {
            cleanup_runtime_skill_generations(&skill_cache_root, &published.resolved);
            cleaned_at = Some(std::time::Instant::now());
        }
        let resolution = resolve_blocking(
            &configs,
            &runtime_root,
            &cache_root,
            &skill_cache_root,
            &data_root,
            Some((&source_plan, &published.resolved)),
            runner.as_ref(),
        )?;
        let complete = resolution.skipped.is_empty();
        for alias in resolution.skipped {
            source_plan.path_sources.remove(&alias);
            source_plan.skipped.insert(alias);
        }
        source_plan.verify_path_fingerprints(&configs, &runtime_root)?;
        let mut source_fingerprint =
            source_plan.verified_fingerprint(&configs, &resolution.git_revisions, complete)?;
        source_fingerprint.loaded.extend(resolution.cached);
        source_fingerprint.config_cache = Some((config_hash, configs));
        Ok(BlockingStage::Fresh {
            resolved: resolution.resolved,
            source_fingerprint,
            cleaned_at,
        })
    })
    .await
    .map_err(|error| format!("plugin resolver task failed: {error}"))??;
    match staged {
        BlockingStage::Reused {
            resolved,
            source_fingerprint,
            cleaned_at,
            fingerprint_changed,
        } => Ok(StagedPlugins {
            resolved,
            source_fingerprint,
            cleaned_at,
            fingerprint_changed,
        }),
        BlockingStage::Fresh {
            mut resolved,
            source_fingerprint,
            cleaned_at,
        } => {
            if !resolved.skill_directories.is_empty() {
                require_skill_directories(&resolved.skill_directories)?;
                let registry = SkillRegistry::from_skill_dirs(resolved.skill_directories.clone())
                    .discover_skills()
                    .await;
                resolved.skills = registry.skills().into_iter().cloned().collect();
            }
            Ok(StagedPlugins {
                resolved: Arc::new(resolved),
                source_fingerprint,
                cleaned_at,
                fingerprint_changed: true,
            })
        }
    }
}

fn resolve_blocking(
    configs: &BTreeMap<String, PluginConfig>,
    runtime_root: &Path,
    cache_root: &Path,
    skill_cache_root: &Path,
    data_root: &Path,
    staged: Option<(&SourcePlan, &ResolvedPlugins)>,
    runner: &dyn GitRunner,
) -> Result<BlockingResolution, String> {
    let source_plan = staged.map(|(plan, _)| plan);
    let previous = staged.map(|(_, previous)| previous);
    let mut resolved = ResolvedPlugins::default();
    let mut verified_git_revisions = BTreeMap::new();
    let mut loaded_generations = Vec::new();
    let mut skipped = BTreeSet::new();
    let mut cached = BTreeSet::new();
    let strict = source_plan.is_none();
    let incumbent = |alias: &str| source_plan.is_none_or(|plan| plan.loaded.contains(alias));
    let mut candidates = Vec::new();
    for (alias, config) in configs {
        let loaded = (|| -> Result<_, String> {
            if source_plan.is_some_and(|plan| plan.skipped.contains(alias)) {
                return Err(format!("plugin {alias:?} could not be planned"));
            }
            validate_alias(alias)?;
            let mut verified_revision = None;
            let root = match config {
                PluginConfig::Path { path } => resolve_path(path, runtime_root)?,
                PluginConfig::Archive {
                    url,
                    sha256,
                    subdir,
                } => resolve_archive(url, sha256, subdir.as_deref(), cache_root)?,
                PluginConfig::Git { url, rev, subdir } => match source_plan {
                    Some(source_plan) => {
                        let planned = source_plan.git_revisions.get(alias).ok_or_else(|| {
                            format!("missing staged Git revision for plugin {alias:?}")
                        })?;
                        let verified = resolve_git_planned(
                            url,
                            subdir.as_deref(),
                            cache_root,
                            planned,
                            runner,
                        )?;
                        verified_revision = Some(verified.revision);
                        verified.root
                    }
                    None => {
                        resolve_git(url, rev.as_deref(), subdir.as_deref(), cache_root, runner)?
                    }
                },
            };
            let plugin = load_plugin(&root).map_err(|error| {
                format!(
                    "could not load plugin {alias:?} from {}: {error}",
                    root.display()
                )
            })?;
            let mut mcp = None;
            if !plugin.mcp_servers().is_empty() {
                let data_dir = data_root.join(&plugin.manifest().name);
                fs::create_dir_all(&data_dir).map_err(|error| {
                    format!(
                        "could not create data directory for plugin {alias:?} at {}: {error}",
                        data_dir.display()
                    )
                })?;
                let data_dir = fs::canonicalize(&data_dir).map_err(|error| {
                    format!("could not resolve data directory for plugin {alias:?}: {error}")
                })?;
                if !fs::metadata(&data_dir).is_ok_and(|metadata| metadata.is_dir()) {
                    return Err(format!(
                        "plugin data path is not a directory: {}",
                        data_dir.display()
                    ));
                }
                require_plugin_disk(&data_dir)?;
                mcp = Some(ResolvedPluginMcp {
                    alias: alias.clone(),
                    manifest_name: plugin.manifest().name.clone(),
                    root: plugin.root().to_path_buf(),
                    data_dir,
                    servers: plugin.mcp_servers().to_vec(),
                });
            }
            check_snapshot_capture(&plugin)?;
            Ok((Some(plugin), verified_revision, mcp))
        })();
        match loaded {
            Ok(loaded) => candidates.push((alias, loaded)),
            Err(error) => {
                skip_failed_plugin(alias, error, strict)?;
                skipped.insert(alias.clone());
                if source_missing(config, runtime_root) {
                    continue;
                }
                match cached_plugin(alias, previous) {
                    Ok((plugin, mcp)) => {
                        cached.insert(alias.clone());
                        candidates.push((alias, (plugin, None, mcp)));
                    }
                    Err(error) => tracing::warn!(plugin = alias.as_str(), "{error}"),
                }
            }
        }
    }
    let manifest_name = |plugin: &Option<AgentPlugin>, mcp: &Option<ResolvedPluginMcp>| {
        plugin
            .as_ref()
            .map(|plugin| plugin.manifest().name.clone())
            .or_else(|| mcp.as_ref().map(|mcp| mcp.manifest_name.clone()))
            .unwrap_or_default()
    };
    let mut owners = BTreeMap::new();
    for prefer_incumbent in [true, false] {
        for (alias, (plugin, _, mcp)) in &candidates {
            if incumbent(alias) != prefer_incumbent {
                continue;
            }
            match owners.entry(manifest_name(plugin, mcp)) {
                std::collections::btree_map::Entry::Occupied(owner) => {
                    let name = owner.key();
                    skip_failed_plugin(
                        alias,
                        format!("plugin {alias:?} duplicates manifest name {name:?}"),
                        strict,
                    )?;
                    skipped.insert((*alias).clone());
                }
                std::collections::btree_map::Entry::Vacant(owner) => {
                    owner.insert(*alias);
                }
            }
        }
    }
    for (alias, (plugin, verified_revision, mcp)) in candidates {
        if owners.get(&manifest_name(&plugin, &mcp)) != Some(&alias) {
            continue;
        }
        if let Some(revision) = verified_revision {
            verified_git_revisions.insert(alias.clone(), revision);
        }
        resolved.mcp_plugins.extend(mcp);
        let Some(plugin) = plugin else {
            continue;
        };
        log_plugin_diagnostics(alias, &plugin);
        if !plugin.skill_directories().is_empty() {
            resolved.package_aliases.push(alias.clone());
            resolved.package_roots.push(plugin.root().to_path_buf());
            resolved
                .skill_directories
                .extend(plugin.skill_directories());
        }
        loaded_generations.push((
            alias.clone(),
            plugin.root().to_path_buf(),
            plugin_semantic_key(&plugin),
        ));
    }
    let (package_roots, skill_directories, generation_lock) = snapshot_skills(
        &resolved.package_roots,
        &resolved.package_aliases,
        &resolved.skill_directories,
        skill_cache_root,
    )?;
    for (alias, root, expected) in loaded_generations {
        let plugin = load_plugin(&root).map_err(|error| {
            format!(
                "could not revalidate plugin {alias:?} from {}: {error}",
                root.display()
            )
        })?;
        if plugin_semantic_key(&plugin) != expected {
            return Err(format!(
                "plugin {alias:?} changed while its generation was being staged"
            ));
        }
    }
    resolved.package_roots = package_roots;
    resolved.skill_directories = skill_directories;
    resolved.generation_lock = generation_lock;
    Ok(BlockingResolution {
        resolved,
        git_revisions: verified_git_revisions,
        skipped,
        cached,
    })
}

fn source_missing(config: &PluginConfig, runtime_root: &Path) -> bool {
    let PluginConfig::Path { path } = config else {
        return false;
    };
    fs::symlink_metadata(runtime_root.join(path))
        .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
}

fn cached_plugin(
    alias: &str,
    previous: Option<&ResolvedPlugins>,
) -> Result<(Option<AgentPlugin>, Option<ResolvedPluginMcp>), String> {
    let missing = || format!("plugin {alias:?} has no cached generation");
    let previous = previous.ok_or_else(missing)?;
    let mcp = previous
        .mcp_plugins
        .iter()
        .find(|mcp| mcp.alias == alias)
        .cloned();
    let plugin = match previous
        .package_aliases
        .iter()
        .position(|cached| cached == alias)
    {
        Some(index) => {
            let root = previous.package_roots.get(index).ok_or_else(missing)?;
            Some(load_plugin(root).map_err(|error| {
                format!(
                    "could not load cached plugin {alias:?} from {}: {error}",
                    root.display()
                )
            })?)
        }
        None if mcp.is_some() => None,
        None => return Err(missing()),
    };
    tracing::warn!(plugin = alias, "using cached plugin generation");
    Ok((plugin, mcp))
}

fn check_snapshot_capture(plugin: &AgentPlugin) -> Result<(), String> {
    let skills = plugin.skill_directories();
    if skills.is_empty() {
        return Ok(());
    }
    let root = plugin.root();
    let target = PathBuf::from("0");
    let mut inventory = BTreeMap::new();
    let mut captured_bytes = 0;
    capture_snapshot_file(
        root,
        &root.join("plugin.json"),
        &target.join("plugin.json"),
        &mut inventory,
        &mut captured_bytes,
    )?;
    for directory in skills {
        collect_skill_inventory(
            root,
            &directory,
            &target,
            &mut inventory,
            &mut captured_bytes,
        )?;
    }
    Ok(())
}

fn plugin_semantic_key(plugin: &AgentPlugin) -> blake3::Hash {
    let mut key = blake3::Hasher::new();
    key.update(plugin.manifest().name.as_bytes());
    key.update(format!("{:?}", plugin.mcp_servers()).as_bytes());
    for skill in plugin.skill_directories() {
        key.update(skill.as_os_str().as_encoded_bytes());
        key.update(&[0]);
    }
    key.finalize()
}

#[derive(Debug, PartialEq, Eq)]
enum CachedEntry {
    Directory,
    File(Vec<u8>),
}

type SkillSnapshotResult = (Vec<PathBuf>, Vec<PathBuf>, Option<Arc<std::fs::File>>);

fn snapshot_skills(
    package_roots: &[PathBuf],
    package_aliases: &[String],
    skill_directories: &[PathBuf],
    cache_root: &Path,
) -> Result<SkillSnapshotResult, String> {
    if skill_directories.is_empty() {
        return Ok((Vec::new(), Vec::new(), None));
    }
    let mut inventory = BTreeMap::<PathBuf, CachedEntry>::new();
    let mut captured_bytes = 0_u64;
    for (index, package) in package_roots.iter().enumerate() {
        let target = PathBuf::from(index.to_string());
        inventory.insert(target.clone(), CachedEntry::Directory);
        capture_snapshot_file(
            package,
            &package.join("plugin.json"),
            &target.join("plugin.json"),
            &mut inventory,
            &mut captured_bytes,
        )?;
    }
    let expected_skills = skill_directories
        .iter()
        .map(|directory| {
            let (index, package) = owning_package(package_roots, directory).ok_or_else(|| {
                format!(
                    "plugin skill {} is outside its package",
                    directory.display()
                )
            })?;
            let relative = directory.strip_prefix(package).map_err(|error| {
                format!(
                    "could not resolve plugin skill {} relative to package {}: {error}",
                    directory.display(),
                    package.display()
                )
            })?;
            let target = PathBuf::from(index.to_string()).join(relative);
            collect_skill_inventory(
                package,
                directory,
                &PathBuf::from(index.to_string()),
                &mut inventory,
                &mut captured_bytes,
            )?;
            Ok(target)
        })
        .collect::<Result<BTreeSet<_>, String>>()?;

    // A second complete capture rejects in-place edits and inventory changes
    // that race the first directory traversal.
    let mut verification = BTreeMap::<PathBuf, CachedEntry>::new();
    let mut verification_bytes = 0_u64;
    for (index, package) in package_roots.iter().enumerate() {
        let target = PathBuf::from(index.to_string());
        verification.insert(target.clone(), CachedEntry::Directory);
        capture_snapshot_file(
            package,
            &package.join("plugin.json"),
            &target.join("plugin.json"),
            &mut verification,
            &mut verification_bytes,
        )?;
    }
    for directory in skill_directories {
        let (index, package) = owning_package(package_roots, directory).ok_or_else(|| {
            format!(
                "plugin skill {} is outside its package",
                directory.display()
            )
        })?;
        collect_skill_inventory(
            package,
            directory,
            &PathBuf::from(index.to_string()),
            &mut verification,
            &mut verification_bytes,
        )?;
    }
    if verification != inventory {
        return Err("plugin skills changed while their generation was being captured".into());
    }

    let paths = inventory.keys().cloned().collect::<Vec<_>>();
    for path in paths {
        let mut parent = path.parent();
        while let Some(relative) = parent.filter(|parent| !parent.as_os_str().is_empty()) {
            match inventory.get(relative) {
                Some(CachedEntry::File(_)) => {
                    return Err(format!(
                        "plugin skill inventory uses a file as a directory: {}",
                        relative.display()
                    ));
                }
                Some(CachedEntry::Directory) => {}
                None => {
                    inventory.insert(relative.to_path_buf(), CachedEntry::Directory);
                }
            }
            parent = relative.parent();
        }
    }

    let mut fingerprint = blake3::Hasher::new();
    for alias in package_aliases {
        fingerprint.update(alias.as_bytes());
        fingerprint.update(&[0]);
    }
    for (relative, entry) in &inventory {
        fingerprint.update(&(relative.as_os_str().as_encoded_bytes().len() as u64).to_le_bytes());
        fingerprint.update(relative.as_os_str().as_encoded_bytes());
        match entry {
            CachedEntry::Directory => {
                fingerprint.update(&[0]);
            }
            CachedEntry::File(bytes) => {
                fingerprint.update(&[1]);
                fingerprint.update(&(bytes.len() as u64).to_le_bytes());
                fingerprint.update(bytes);
            }
        }
    }
    let parent = cache_root.join("skill-generations");
    let digest = fingerprint.finalize().to_hex().to_string();
    let destination = parent.join(&digest);
    std::fs::create_dir_all(&parent).map_err(|error| {
        format!(
            "could not create plugin skill generation cache {}: {error}",
            parent.display()
        )
    })?;
    if !is_real_directory(cache_root) || !is_real_directory(&parent) {
        return Err(format!(
            "plugin skill generation cache is not a real directory: {}",
            parent.display()
        ));
    }
    let lock_path = parent.join(format!("{digest}.lock"));
    if let Ok(meta) = std::fs::symlink_metadata(&destination) {
        if meta.file_type().is_dir()
            && !meta.file_type().is_symlink()
            && let Ok(shared_lock) = acquire_generation_shared_lock(&lock_path)
            && validate_cached_inventory(&destination, &inventory).is_ok()
            && validate_tree_immutable(&destination).is_ok()
            && let Ok((roots, dirs)) =
                validate_skill_snapshot(&destination, package_roots.len(), &expected_skills)
        {
            return Ok((roots, dirs, Some(Arc::new(shared_lock))));
        }
        // Coordinate poison repair with live readers via an exclusive lock so we
        // never delete a generation out from under another live runtime. If a
        // live reader still holds the shared lock, publish into a fresh sibling
        // directory rather than failing or clobbering the active reader.
        let exclusive = try_acquire_generation_exclusive_lock(&lock_path);
        if exclusive.is_some() {
            if meta.file_type().is_dir() && !meta.file_type().is_symlink() {
                make_tree_writable(&destination);
                let _ = std::fs::remove_dir_all(&destination);
            } else {
                let _ = std::fs::remove_file(&destination);
            }
        } else {
            let mut random = [0u8; 8];
            let suffix = if getrandom::fill(&mut random).is_ok() {
                random
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
            } else {
                format!("{}", std::process::id())
            };
            let fallback_digest = format!("{digest}-{suffix}");
            let fallback_dest = parent.join(&fallback_digest);
            let fallback_lock = parent.join(format!("{fallback_digest}.lock"));
            publish_native_cached_directory(
                &fallback_dest,
                "plugin skill generation",
                |staging| {
                    write_cached_inventory(staging, &inventory)?;
                    validate_skill_snapshot(staging, package_roots.len(), &expected_skills)
                        .map(|_| ())?;
                    make_tree_read_only(staging)
                },
            )?;
            let shared_lock = acquire_generation_shared_lock(&fallback_lock)?;
            validate_cached_inventory(&fallback_dest, &inventory)?;
            let (roots, dirs) =
                validate_skill_snapshot(&fallback_dest, package_roots.len(), &expected_skills)?;
            make_tree_read_only(&fallback_dest)?;
            return Ok((roots, dirs, Some(Arc::new(shared_lock))));
        }
    }
    publish_native_cached_directory(&destination, "plugin skill generation", |staging| {
        write_cached_inventory(staging, &inventory)?;
        validate_skill_snapshot(staging, package_roots.len(), &expected_skills).map(|_| ())?;
        make_tree_read_only(staging)
    })?;
    let shared_lock = acquire_generation_shared_lock(&lock_path)?;
    validate_cached_inventory(&destination, &inventory)?;
    let (roots, dirs) =
        validate_skill_snapshot(&destination, package_roots.len(), &expected_skills)?;
    make_tree_read_only(&destination)?;
    Ok((roots, dirs, Some(Arc::new(shared_lock))))
}

fn is_real_directory(path: &Path) -> bool {
    std::fs::symlink_metadata(path)
        .is_ok_and(|metadata| metadata.file_type().is_dir() && !metadata.file_type().is_symlink())
}

fn is_generation_digest_name(name: &OsStr) -> bool {
    let is_hex = |s: &str, len: usize| {
        s.len() == len
            && s.bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
    };
    name.to_str().is_some_and(|text| {
        is_hex(text, 64)
            || text
                .split_once('-')
                .is_some_and(|(digest, suffix)| is_hex(digest, 64) && is_hex(suffix, 16))
    })
}

fn open_generation_lock_file(lock_path: &Path) -> io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    options.open(lock_path)
}

fn acquire_generation_shared_lock(lock_path: &Path) -> Result<std::fs::File, String> {
    for _ in 0..8 {
        let file = open_generation_lock_file(lock_path).map_err(|error| {
            format!(
                "could not open plugin generation lock {}: {error}",
                lock_path.display()
            )
        })?;
        file.lock_shared().map_err(|error| {
            format!(
                "could not acquire shared plugin generation lock {}: {error}",
                lock_path.display()
            )
        })?;
        if let (Ok(opened), Ok(current)) = (file.metadata(), std::fs::symlink_metadata(lock_path))
            && same_std_file(&opened, &current)
        {
            return Ok(file);
        }
    }
    Err(format!(
        "plugin generation lock {} changed during acquisition",
        lock_path.display()
    ))
}

fn try_acquire_generation_exclusive_lock(lock_path: &Path) -> Option<std::fs::File> {
    let file = open_generation_lock_file(lock_path).ok()?;
    file.try_lock().ok()?;
    Some(file)
}

fn validate_tree_immutable(root: &Path) -> Result<(), String> {
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        let metadata = std::fs::symlink_metadata(&path).map_err(|error| {
            format!(
                "could not inspect immutable plugin snapshot {}: {error}",
                path.display()
            )
        })?;
        if metadata.file_type().is_symlink() {
            return Err(format!(
                "symlink in immutable plugin snapshot: {}",
                path.display()
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
            if (metadata.permissions().mode() & 0o222) != 0 {
                return Err(format!(
                    "writable entry in immutable plugin snapshot: {}",
                    path.display()
                ));
            }
            if metadata.is_file() && metadata.nlink() != 1 {
                return Err(format!(
                    "hard-linked file in immutable plugin snapshot: {}",
                    path.display()
                ));
            }
        }
        #[cfg(not(unix))]
        if !metadata.permissions().readonly() {
            return Err(format!(
                "writable entry in immutable plugin snapshot: {}",
                path.display()
            ));
        }
        if metadata.is_dir() {
            let entries = std::fs::read_dir(&path).map_err(|error| {
                format!(
                    "could not read immutable plugin snapshot {}: {error}",
                    path.display()
                )
            })?;
            for entry in entries {
                let entry = entry.map_err(|error| {
                    format!("could not read immutable plugin snapshot entry: {error}")
                })?;
                pending.push(entry.path());
            }
        }
    }
    Ok(())
}

fn cleanup_runtime_skill_generations(root: &Path, current: &ResolvedPlugins) {
    const STALE_GENERATION_AGE: Duration = Duration::from_secs(24 * 60 * 60);
    if !is_real_directory(root) {
        return;
    }
    let generations = root.join("skill-generations");
    if !is_real_directory(&generations) {
        return;
    }
    let current = current
        .package_roots
        .iter()
        .filter_map(|package| package.parent().map(Path::to_path_buf))
        .collect::<BTreeSet<_>>();
    let Ok(entries) = std::fs::read_dir(&generations) else {
        return;
    };
    let now = SystemTime::now();
    for entry in entries.flatten() {
        let name = entry.file_name();
        if !is_generation_digest_name(&name) {
            continue;
        }
        let path = entry.path();
        if current.contains(&path) {
            continue;
        }
        let Ok(metadata) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if metadata.file_type().is_symlink() || !metadata.file_type().is_dir() {
            continue;
        }
        let stale = metadata
            .modified()
            .ok()
            .and_then(|modified| now.duration_since(modified).ok())
            .is_some_and(|age| age >= STALE_GENERATION_AGE);
        if stale {
            let lock_path = generations.join(format!("{}.lock", name.to_string_lossy()));
            let Some(_exclusive) = try_acquire_generation_exclusive_lock(&lock_path) else {
                continue;
            };
            make_tree_writable(&path);
            let _ = std::fs::remove_dir_all(&path);
        }
    }
}

#[cfg(unix)]
fn set_snapshot_permissions(
    path: &Path,
    permissions_for: impl FnOnce(&std::fs::Metadata) -> std::fs::Permissions,
) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
    let mut options = std::fs::OpenOptions::new();
    options.read(true).custom_flags(libc::O_NOFOLLOW);
    let file = options.open(path)?;
    let metadata = file.metadata()?;
    if metadata.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "symlink in plugin snapshot",
        ));
    }
    if metadata.is_file() && metadata.nlink() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "hard-linked file in plugin snapshot",
        ));
    }
    file.set_permissions(permissions_for(&metadata))
}

#[cfg(not(unix))]
fn set_snapshot_permissions(
    path: &Path,
    permissions_for: impl FnOnce(&std::fs::Metadata) -> std::fs::Permissions,
) -> io::Result<()> {
    let metadata = std::fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "symlink in plugin snapshot",
        ));
    }
    std::fs::set_permissions(path, permissions_for(&metadata))
}

fn make_tree_read_only(root: &Path) -> Result<(), String> {
    let mut paths = vec![root.to_path_buf()];
    let mut index = 0;
    while index < paths.len() {
        let path = paths[index].clone();
        index += 1;
        let metadata = std::fs::symlink_metadata(&path).map_err(|error| {
            format!(
                "could not inspect plugin snapshot {}: {error}",
                path.display()
            )
        })?;
        if metadata.file_type().is_symlink() {
            return Err(format!(
                "plugin snapshot contains a symlink: {}",
                path.display()
            ));
        }
        if metadata.is_dir() {
            for entry in std::fs::read_dir(&path).map_err(|error| {
                format!(
                    "could not inspect plugin snapshot {}: {error}",
                    path.display()
                )
            })? {
                paths.push(
                    entry
                        .map_err(|error| format!("could not inspect plugin snapshot: {error}"))?
                        .path(),
                );
            }
        }
    }
    for path in paths.into_iter().rev() {
        set_snapshot_permissions(&path, read_only_permissions).map_err(|error| {
            format!(
                "could not make plugin snapshot read-only {}: {error}",
                path.display()
            )
        })?;
    }
    Ok(())
}

fn make_tree_writable(root: &Path) {
    let mut paths = vec![root.to_path_buf()];
    let mut index = 0;
    while index < paths.len() {
        let path = paths[index].clone();
        index += 1;
        let Ok(metadata) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if metadata.file_type().is_symlink() {
            continue;
        }
        if metadata.permissions().readonly() {
            let _ = set_snapshot_permissions(&path, writable_permissions);
        }
        if metadata.is_dir()
            && let Ok(entries) = std::fs::read_dir(&path)
        {
            paths.extend(entries.flatten().map(|entry| entry.path()));
        }
    }
}

#[cfg(unix)]
fn read_only_permissions(metadata: &std::fs::Metadata) -> std::fs::Permissions {
    use std::os::unix::fs::PermissionsExt;
    std::fs::Permissions::from_mode(metadata.permissions().mode() & !0o222)
}

#[cfg(not(unix))]
fn read_only_permissions(metadata: &std::fs::Metadata) -> std::fs::Permissions {
    let mut permissions = metadata.permissions();
    permissions.set_readonly(true);
    permissions
}

#[cfg(unix)]
fn writable_permissions(metadata: &std::fs::Metadata) -> std::fs::Permissions {
    use std::os::unix::fs::PermissionsExt;
    std::fs::Permissions::from_mode(metadata.permissions().mode() | 0o200)
}

#[cfg(not(unix))]
#[cfg_attr(
    windows,
    expect(
        clippy::permissions_set_readonly_false,
        reason = "On Windows this clears the readonly file attribute; the Unix helper only adds owner-write permission, avoiding the world-writable hazard."
    )
)]
fn writable_permissions(metadata: &std::fs::Metadata) -> std::fs::Permissions {
    let mut permissions = metadata.permissions();
    permissions.set_readonly(false);
    permissions
}

fn owning_package<'a>(package_roots: &'a [PathBuf], path: &Path) -> Option<(usize, &'a Path)> {
    package_roots
        .iter()
        .enumerate()
        .filter(|(_, package)| path.starts_with(package))
        .max_by_key(|(_, package)| package.as_os_str().as_encoded_bytes().len())
        .map(|(index, package)| (index, package.as_path()))
}

fn collect_skill_inventory(
    package_root: &Path,
    directory: &Path,
    target_root: &Path,
    inventory: &mut BTreeMap<PathBuf, CachedEntry>,
    captured_bytes: &mut u64,
) -> Result<(), String> {
    let canonical = std::fs::canonicalize(directory).map_err(|error| {
        format!(
            "could not resolve plugin skill {}: {error}",
            directory.display()
        )
    })?;
    if !canonical.starts_with(package_root) {
        return Err(format!(
            "plugin skill path resolves outside its package: {}",
            directory.display()
        ));
    }
    let metadata = std::fs::symlink_metadata(directory).map_err(|error| {
        format!(
            "could not inspect plugin skill {}: {error}",
            directory.display()
        )
    })?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(format!(
            "plugin skill path is not a real directory: {}",
            directory.display()
        ));
    }
    let relative = directory.strip_prefix(package_root).map_err(|error| {
        format!(
            "could not resolve plugin skill {} relative to package {}: {error}",
            directory.display(),
            package_root.display()
        )
    })?;
    inventory.insert(target_root.join(relative), CachedEntry::Directory);
    let entries = std::fs::read_dir(directory).map_err(|error| {
        format!(
            "could not read plugin skill {}: {error}",
            directory.display()
        )
    })?;
    for entry in entries {
        let entry = entry.map_err(|error| format!("could not read plugin skill entry: {error}"))?;
        let path = entry.path();
        let metadata = std::fs::symlink_metadata(&path).map_err(|error| {
            format!("could not inspect plugin skill {}: {error}", path.display())
        })?;
        if metadata.file_type().is_symlink() {
            return Err(format!(
                "plugin skill path is a symlink: {}",
                path.display()
            ));
        }
        if metadata.is_dir() {
            collect_skill_inventory(package_root, &path, target_root, inventory, captured_bytes)?;
        } else if metadata.is_file() {
            let relative = path.strip_prefix(package_root).map_err(|error| {
                format!(
                    "could not resolve plugin skill entry {} relative to package {}: {error}",
                    path.display(),
                    package_root.display()
                )
            })?;
            capture_snapshot_file(
                package_root,
                &path,
                &target_root.join(relative),
                inventory,
                captured_bytes,
            )?;
        } else {
            return Err(format!(
                "plugin skill path is not a regular file: {}",
                path.display()
            ));
        }
    }
    let after = std::fs::symlink_metadata(directory).map_err(|error| {
        format!(
            "could not recheck plugin skill {}: {error}",
            directory.display()
        )
    })?;
    let canonical_after = std::fs::canonicalize(directory).map_err(|error| {
        format!(
            "could not re-resolve plugin skill {}: {error}",
            directory.display()
        )
    })?;
    if !after.is_dir()
        || after.file_type().is_symlink()
        || !same_std_file_state(&metadata, &after)
        || canonical_after != canonical
    {
        return Err(format!(
            "plugin skill directory changed while it was being captured: {}",
            directory.display()
        ));
    }
    Ok(())
}

fn capture_snapshot_file(
    package_root: &Path,
    source: &Path,
    target: &Path,
    inventory: &mut BTreeMap<PathBuf, CachedEntry>,
    captured_bytes: &mut u64,
) -> Result<(), String> {
    let canonical = std::fs::canonicalize(source).map_err(|error| {
        format!(
            "could not resolve plugin skill {}: {error}",
            source.display()
        )
    })?;
    if !canonical.starts_with(package_root) {
        return Err(format!(
            "plugin skill path resolves outside its package: {}",
            source.display()
        ));
    }
    let before = std::fs::symlink_metadata(source).map_err(|error| {
        format!(
            "could not inspect plugin skill {}: {error}",
            source.display()
        )
    })?;
    if before.file_type().is_symlink() || !before.is_file() {
        return Err(format!(
            "plugin skill path is not a real file: {}",
            source.display()
        ));
    }
    let mut file = open_native_snapshot_file(package_root, source)?;
    let opened = file.metadata().map_err(|error| {
        format!(
            "could not inspect open plugin skill {}: {error}",
            source.display()
        )
    })?;
    let after = std::fs::symlink_metadata(source).map_err(|error| {
        format!(
            "could not recheck plugin skill {}: {error}",
            source.display()
        )
    })?;
    if after.file_type().is_symlink()
        || !opened.is_file()
        || !after.is_file()
        || !same_std_file(&before, &opened)
        || !same_std_file(&opened, &after)
    {
        return Err(format!(
            "plugin skill changed while it was being captured: {}",
            source.display()
        ));
    }
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(MAX_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("could not read plugin skill {}: {error}", source.display()))?;
    if bytes.len() as u64 > MAX_FILE_BYTES {
        return Err(format!(
            "plugin skill file exceeds size limit: {}",
            source.display()
        ));
    }
    file.rewind().map_err(|error| {
        format!(
            "could not recheck plugin skill {}: {error}",
            source.display()
        )
    })?;
    let mut second = Vec::new();
    Read::by_ref(&mut file)
        .take(MAX_FILE_BYTES + 1)
        .read_to_end(&mut second)
        .map_err(|error| {
            format!(
                "could not recheck plugin skill {}: {error}",
                source.display()
            )
        })?;
    let opened_after = file.metadata().map_err(|error| {
        format!(
            "could not recheck open plugin skill {}: {error}",
            source.display()
        )
    })?;
    let path_after = std::fs::symlink_metadata(source).map_err(|error| {
        format!(
            "could not recheck plugin skill {}: {error}",
            source.display()
        )
    })?;
    if bytes != second
        || !same_std_file_state(&before, &opened_after)
        || !same_std_file_state(&opened_after, &path_after)
    {
        return Err(format!(
            "plugin skill changed while it was being captured: {}",
            source.display()
        ));
    }
    *captured_bytes = captured_bytes
        .checked_add(bytes.len() as u64)
        .filter(|bytes| *bytes <= MAX_EXPANDED_BYTES)
        .ok_or_else(|| "plugin skills exceed expanded size limit".to_string())?;
    inventory.insert(target.to_path_buf(), CachedEntry::File(bytes));
    Ok(())
}

fn open_native_snapshot_file(package_root: &Path, source: &Path) -> Result<std::fs::File, String> {
    let relative = source
        .strip_prefix(package_root)
        .map_err(|_| format!("plugin skill is outside its package: {}", source.display()))?;
    fs::open_checked_beneath(package_root, relative).map_err(|error| {
        format!(
            "could not open plugin skill {} without following links: {error}",
            source.display()
        )
    })
}

#[cfg(unix)]
fn same_std_file(left: &std::fs::Metadata, right: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt as _;
    left.dev() == right.dev() && left.ino() == right.ino()
}

#[cfg(not(unix))]
fn same_std_file(left: &std::fs::Metadata, right: &std::fs::Metadata) -> bool {
    left.len() == right.len() && left.modified().ok() == right.modified().ok()
}

fn same_std_file_state(left: &std::fs::Metadata, right: &std::fs::Metadata) -> bool {
    same_std_file(left, right)
        && left.len() == right.len()
        && left.modified().ok() == right.modified().ok()
}

#[cfg(any(test, not(unix)))]
fn open_snapshot_file(package_root: &Path, source: &Path) -> Result<fs::File, String> {
    let relative = source
        .strip_prefix(package_root)
        .map_err(|_| format!("plugin skill is outside its package: {}", source.display()))?;
    fs::open_beneath(package_root, relative).map_err(|error| {
        format!(
            "could not open plugin skill {} without following links: {error}",
            source.display()
        )
    })
}

#[cfg(test)]
fn same_file(left: &fs::Metadata, right: &fs::Metadata) -> bool {
    // Overlay objects have service identities, not invented physical inode numbers.
    left.same_identity(right)
}

#[cfg(windows)]
fn std_symlink_kind(metadata: &std::fs::Metadata) -> u8 {
    use std::os::windows::fs::FileTypeExt;

    let file_type = metadata.file_type();
    if file_type.is_symlink_file() {
        0
    } else if file_type.is_symlink_dir() {
        1
    } else {
        2
    }
}

#[cfg(not(windows))]
fn std_symlink_kind(_metadata: &std::fs::Metadata) -> u8 {
    0
}

fn write_cached_inventory(
    root: &Path,
    inventory: &BTreeMap<PathBuf, CachedEntry>,
) -> Result<(), String> {
    for (relative, entry) in inventory {
        let path = root.join(relative);
        match entry {
            CachedEntry::Directory => std::fs::create_dir_all(&path).map_err(|error| {
                format!(
                    "could not create cached plugin directory {}: {error}",
                    path.display()
                )
            })?,
            CachedEntry::File(bytes) => {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent).map_err(|error| {
                        format!(
                            "could not create cached plugin directory {}: {error}",
                            parent.display()
                        )
                    })?;
                }
                std::fs::write(&path, bytes).map_err(|error| {
                    format!(
                        "could not write cached plugin file {}: {error}",
                        path.display()
                    )
                })?;
            }
        }
    }
    Ok(())
}

fn validate_cached_inventory(
    root: &Path,
    expected: &BTreeMap<PathBuf, CachedEntry>,
) -> Result<(), String> {
    let mut pending = vec![root.to_path_buf()];
    let mut actual = BTreeSet::new();
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory).map_err(|error| {
            format!(
                "could not read immutable plugin skill snapshot {}: {error}",
                directory.display()
            )
        })? {
            let entry = entry.map_err(|error| {
                format!("could not read immutable plugin skill snapshot entry: {error}")
            })?;
            let path = entry.path();
            let relative = path.strip_prefix(root).map_err(|_| {
                format!(
                    "immutable plugin skill snapshot entry escaped its root: {}",
                    path.display()
                )
            })?;
            let metadata = std::fs::symlink_metadata(&path).map_err(|error| {
                format!(
                    "could not inspect immutable plugin skill snapshot {}: {error}",
                    path.display()
                )
            })?;
            if metadata.file_type().is_symlink() {
                return Err(format!(
                    "immutable plugin skill snapshot contains a symlink: {}",
                    path.display()
                ));
            }
            if actual.len() >= MAX_ARCHIVE_ENTRIES {
                return Err("immutable plugin skill snapshot exceeds entry limit".into());
            }
            actual.insert(relative.to_path_buf());
            if metadata.is_dir() {
                pending.push(path);
            } else if !metadata.is_file() {
                return Err(format!(
                    "immutable plugin skill snapshot entry is not a regular file: {}",
                    path.display()
                ));
            }
        }
    }
    if actual != expected.keys().cloned().collect() {
        return Err(
            "immutable plugin skill snapshot inventory does not match its fingerprint".into(),
        );
    }
    for (relative, expected_entry) in expected {
        let path = root.join(relative);
        let metadata = std::fs::symlink_metadata(&path).map_err(|error| {
            format!(
                "could not inspect immutable plugin skill snapshot {}: {error}",
                path.display()
            )
        })?;
        match expected_entry {
            CachedEntry::Directory if metadata.is_dir() => {}
            CachedEntry::File(expected_bytes) if metadata.is_file() => {
                if metadata.len() > MAX_FILE_BYTES {
                    return Err(format!(
                        "immutable plugin skill snapshot file exceeds size limit: {}",
                        path.display()
                    ));
                }
                let bytes = std::fs::read(&path).map_err(|error| {
                    format!(
                        "could not read immutable plugin skill snapshot {}: {error}",
                        path.display()
                    )
                })?;
                if &bytes != expected_bytes {
                    return Err(format!(
                        "immutable plugin skill snapshot does not match its fingerprint: {}",
                        path.display()
                    ));
                }
            }
            _ => {
                return Err(format!(
                    "immutable plugin skill snapshot has the wrong entry type: {}",
                    path.display()
                ));
            }
        }
    }
    Ok(())
}

fn validate_skill_snapshot(
    root: &Path,
    package_count: usize,
    expected_skills: &BTreeSet<PathBuf>,
) -> Result<(Vec<PathBuf>, Vec<PathBuf>), String> {
    let canonical_root = fs::canonicalize(root).map_err(|error| {
        format!(
            "could not resolve immutable plugin skill snapshot {}: {error}",
            root.display()
        )
    })?;
    let mut package_roots = Vec::new();
    let mut skill_directories = Vec::new();
    let mut actual_skills = BTreeSet::new();
    for index in 0..package_count {
        let package = root.join(index.to_string());
        let plugin = load_plugin(&package).map_err(|error| {
            format!(
                "could not validate immutable plugin skill snapshot {}: {error}",
                package.display()
            )
        })?;
        if !plugin.skill_directories().is_empty() {
            package_roots.push(package.clone());
        }
        for skill in plugin.skill_directories() {
            let relative = skill.strip_prefix(&canonical_root).map_err(|_| {
                format!(
                    "immutable plugin skill escaped its snapshot root: {}",
                    skill.display()
                )
            })?;
            actual_skills.insert(relative.to_path_buf());
            skill_directories.push(root.join(relative));
        }
    }
    if &actual_skills != expected_skills {
        return Err("plugin skills changed while the immutable generation was being built".into());
    }
    Ok((package_roots, skill_directories))
}

fn publish_cached_directory(
    destination: &Path,
    context: &str,
    build: impl FnOnce(&Path) -> Result<(), String>,
) -> Result<(), String> {
    match fs::symlink_metadata(destination) {
        Ok(metadata) if metadata.file_type().is_dir() => return Ok(()),
        Ok(_) => {
            return Err(format!(
                "{context} cache entry is not a real directory: {}",
                destination.display()
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("could not inspect {context} cache entry: {error}")),
    }
    let parent = destination
        .parent()
        .ok_or_else(|| format!("{context} cache path has no parent"))?;
    fs::create_dir_all(parent).map_err(|error| {
        format!(
            "could not create {context} cache {}: {error}",
            parent.display()
        )
    })?;
    let staging_guard = StagingDirectory::create(parent, ".cache-", context)?;
    let staging = staging_guard.path();
    build(staging)?;
    match fs::rename(staging, destination) {
        Ok(()) => Ok(()),
        Err(_)
            if fs::symlink_metadata(destination)
                .is_ok_and(|metadata| metadata.file_type().is_dir()) =>
        {
            Ok(())
        }
        Err(error) => Err(format!("could not publish {context}: {error}")),
    }
}

/// Publishes a disposable per-process cache directory using native filesystem
/// operations so temporary skill snapshots never enter the strict recovery queue
/// or incur per-file `fsync`s.
fn publish_native_cached_directory(
    destination: &Path,
    context: &str,
    build: impl FnOnce(&Path) -> Result<(), String>,
) -> Result<(), String> {
    match std::fs::symlink_metadata(destination) {
        Ok(metadata) if metadata.file_type().is_dir() => return Ok(()),
        Ok(_) => {
            return Err(format!(
                "{context} cache entry is not a real directory: {}",
                destination.display()
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("could not inspect {context} cache entry: {error}")),
    }
    let parent = destination
        .parent()
        .ok_or_else(|| format!("{context} cache path has no parent"))?;
    std::fs::create_dir_all(parent).map_err(|error| {
        format!(
            "could not create {context} cache {}: {error}",
            parent.display()
        )
    })?;
    let staging_guard = NativeStagingDirectory::create(parent, ".cache-", context)?;
    let staging = staging_guard.path();
    build(staging)?;
    match std::fs::rename(staging, destination) {
        Ok(()) => Ok(()),
        Err(_)
            if std::fs::symlink_metadata(destination)
                .is_ok_and(|metadata| metadata.file_type().is_dir()) =>
        {
            Ok(())
        }
        Err(error) => Err(format!("could not publish {context}: {error}")),
    }
}

// These dependencies read disk directly. Do not hand them overlay-only paths.
fn require_plugin_disk(path: &Path) -> Result<(), String> {
    fs::require_disk(path).map_err(|error| {
        format!(
            "plugin path {} is not available on disk: {error}",
            path.display()
        )
    })
}

fn load_plugin(root: &Path) -> Result<AgentPlugin, String> {
    require_plugin_disk(root)?;
    AgentPlugin::load(root).map_err(|error| error.to_string())
}

fn require_skill_directories(directories: &[PathBuf]) -> Result<(), String> {
    for directory in directories {
        require_plugin_disk(directory)?;
    }
    Ok(())
}

fn log_plugin_diagnostics(alias: &str, plugin: &AgentPlugin) {
    for diagnostic in plugin.diagnostics() {
        if matches!(diagnostic.kind, PluginDiagnosticKind::UnknownManifestField) {
            continue;
        }
        tracing::warn!(
            plugin = alias,
            kind = ?diagnostic.kind,
            path = ?diagnostic.path,
            "{}",
            diagnostic.message
        );
    }
}

fn validate_alias(alias: &str) -> Result<(), String> {
    let bytes = alias.as_bytes();
    if alias.is_empty()
        || alias.len() > 64
        || alias.contains("--")
        || !bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        || !bytes.last().is_some_and(u8::is_ascii_alphanumeric)
        || !bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-')
    {
        return Err(format!(
            "invalid plugin alias {alias:?}; use 1-64 lowercase alphanumeric or hyphen characters"
        ));
    }
    Ok(())
}

fn resolve_path(path: &Path, runtime_root: &Path) -> Result<PathBuf, String> {
    let path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        runtime_root.join(path)
    };
    fs::canonicalize(&path)
        .map_err(|error| format!("could not resolve plugin path {}: {error}", path.display()))
}

fn hash_fingerprint_field(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

#[cfg(test)]
fn source_plan(
    configs: &BTreeMap<String, PluginConfig>,
    runtime_root: &Path,
    cache_root: &Path,
    runner: &dyn GitRunner,
) -> Result<SourcePlan, String> {
    source_plan_with_cached_revisions(
        configs,
        runtime_root,
        cache_root,
        runner,
        None,
        None,
        false,
        BTreeSet::new(),
    )
}

const MAX_LOCAL_PLUGIN_STAT_CACHE_AGE: Duration = Duration::from_secs(60);

#[allow(clippy::too_many_arguments)]
fn source_plan_with_cached_revisions(
    configs: &BTreeMap<String, PluginConfig>,
    runtime_root: &Path,
    cache_root: &Path,
    runner: &dyn GitRunner,
    cached: Option<&BTreeMap<(String, Option<String>), PlannedGitRevision>>,
    cached_path_stats: Option<&BTreeMap<PathBuf, CachedPathStat>>,
    refresh_remote: bool,
    loaded: BTreeSet<String>,
) -> Result<SourcePlan, String> {
    source_plan_with_cached_revisions_at(
        configs,
        runtime_root,
        cache_root,
        runner,
        cached,
        cached_path_stats,
        refresh_remote,
        loaded,
        std::time::SystemTime::now(),
    )
}

#[allow(clippy::too_many_arguments)]
fn source_plan_with_cached_revisions_at(
    configs: &BTreeMap<String, PluginConfig>,
    runtime_root: &Path,
    cache_root: &Path,
    runner: &dyn GitRunner,
    cached: Option<&BTreeMap<(String, Option<String>), PlannedGitRevision>>,
    cached_path_stats: Option<&BTreeMap<PathBuf, CachedPathStat>>,
    refresh_remote: bool,
    loaded: BTreeSet<String>,
    now: std::time::SystemTime,
) -> Result<SourcePlan, String> {
    let mut remote_revisions = BTreeMap::new();
    let mut path_stats = BTreeMap::new();
    let mut fingerprint = blake3::Hasher::new();
    let mut path_sources = BTreeMap::new();
    let mut git_revisions = BTreeMap::new();
    let mut skipped = BTreeSet::new();
    fingerprint.update(b"kit-plugin-sources-v2");
    for (alias, config) in configs {
        hash_fingerprint_field(&mut fingerprint, alias.as_bytes());
        let mut entry = blake3::Hasher::new();
        let planned = (|| -> Result<(), String> {
            validate_alias(alias)?;
            match config {
                PluginConfig::Path { path } => {
                    entry.update(&[0]);
                    let root = resolve_path(path, runtime_root)?;
                    hash_fingerprint_field(&mut entry, root.as_os_str().as_encoded_bytes());
                    let usable_cached = if !refresh_remote
                        && let Some(cached_stat) =
                            cached_path_stats.and_then(|stats| stats.get(&root))
                        && now
                            .duration_since(cached_stat.computed_at)
                            .is_ok_and(|age| age <= MAX_LOCAL_PLUGIN_STAT_CACHE_AGE)
                        && let Some(cutoff) =
                            cached_stat.computed_at.checked_sub(Duration::from_secs(2))
                    {
                        Some((cached_stat, cutoff))
                    } else {
                        None
                    };
                    let tree_fingerprint = if let Some((cached_stat, cutoff)) = usable_cached {
                        match walk_local_plugin_tree_stat(&root, Some(cutoff))? {
                            Some(walked) if walked.signature == cached_stat.stat_signature => {
                                path_stats.insert(root.clone(), cached_stat.clone());
                                cached_stat.tree_fingerprint
                            }
                            Some(walked) => {
                                let (tree_fingerprint, stat_signature) = hash_local_plugin_entries(
                                    &walked.canonical_root,
                                    &walked.canonical_meta,
                                    walked.entries,
                                    true,
                                )?;
                                if let Some(stat_signature) = stat_signature {
                                    path_stats.insert(
                                        root.clone(),
                                        CachedPathStat {
                                            stat_signature,
                                            tree_fingerprint,
                                            computed_at: now,
                                        },
                                    );
                                }
                                tree_fingerprint
                            }
                            None => {
                                let (tree_fingerprint, stat_signature) =
                                    local_plugin_tree_fingerprint_with_stat(&root)?;
                                if let Some(stat_signature) = stat_signature {
                                    path_stats.insert(
                                        root.clone(),
                                        CachedPathStat {
                                            stat_signature,
                                            tree_fingerprint,
                                            computed_at: now,
                                        },
                                    );
                                }
                                tree_fingerprint
                            }
                        }
                    } else {
                        let (tree_fingerprint, stat_signature) =
                            local_plugin_tree_fingerprint_with_stat(&root)?;
                        if let Some(stat_signature) = stat_signature {
                            path_stats.insert(
                                root.clone(),
                                CachedPathStat {
                                    stat_signature,
                                    tree_fingerprint,
                                    computed_at: now,
                                },
                            );
                        }
                        tree_fingerprint
                    };
                    hash_fingerprint_field(&mut entry, tree_fingerprint.as_bytes());
                    path_sources.insert(
                        alias.clone(),
                        PlannedPathSource {
                            canonical_root: root,
                            tree_fingerprint,
                        },
                    );
                }
                PluginConfig::Archive {
                    url,
                    sha256,
                    subdir,
                } => {
                    entry.update(&[1]);
                    let url = Url::parse(url)
                        .map_err(|error| format!("invalid plugin archive URL: {error}"))?;
                    validate_download_url(&url)?;
                    let digest = parse_sha256(sha256)?;
                    let subdir = subdir.as_deref().map(validate_relative_path).transpose()?;
                    hash_fingerprint_field(&mut entry, url.as_str().as_bytes());
                    hash_fingerprint_field(&mut entry, &digest);
                    if let Some(subdir) = subdir {
                        hash_fingerprint_field(&mut entry, subdir.as_os_str().as_encoded_bytes());
                    } else {
                        hash_fingerprint_field(&mut entry, &[]);
                    }
                }
                PluginConfig::Git { url, rev, subdir } => {
                    entry.update(&[2]);
                    let url = validate_git_url(url)?;
                    let revision = rev
                        .as_deref()
                        .map(validate_git_revision)
                        .transpose()?
                        .unwrap_or(GitRevision::DefaultBranch);
                    let subdir = subdir.as_deref().map(validate_git_subdir).transpose()?;
                    hash_fingerprint_field(&mut entry, url.as_str().as_bytes());
                    if let Some(subdir) = subdir {
                        hash_fingerprint_field(&mut entry, subdir.as_os_str().as_encoded_bytes());
                    } else {
                        hash_fingerprint_field(&mut entry, &[]);
                    }
                    let key = (url.as_str().to_owned(), rev.clone());
                    let verified = cached.and_then(|cached| cached.get(&key));
                    let planned = match (&revision, verified) {
                        (_, Some(verified)) if !refresh_remote => verified.clone(),
                        (GitRevision::Commit(oid), _) => PlannedGitRevision {
                            fetch_revision: revision.clone(),
                            raw_oid: oid.clone(),
                            commit_oid: oid.clone(),
                        },
                        (GitRevision::Ref(_) | GitRevision::DefaultBranch, verified) => {
                            match probe_git_revision(
                                OsStr::new(url.as_str()),
                                &sha256_text(url.as_str()),
                                &revision,
                                cache_root,
                                runner,
                            ) {
                                Ok(planned) => planned,
                                Err(error) => {
                                    let Some(verified) = verified else {
                                        return Err(error);
                                    };
                                    tracing::warn!(
                                        plugin = alias.as_str(),
                                        "keeping verified plugin revision: {error}"
                                    );
                                    verified.clone()
                                }
                            }
                        }
                    };
                    remote_revisions.insert(key, planned.clone());
                    entry.update(&[1]);
                    hash_fingerprint_field(&mut entry, planned.raw_oid.as_bytes());
                    hash_fingerprint_field(&mut entry, planned.commit_oid.as_bytes());
                    git_revisions.insert(alias.clone(), planned);
                }
            }
            Ok(())
        })();
        match planned {
            Ok(()) => {
                fingerprint.update(&[0]);
                fingerprint.update(entry.finalize().as_bytes());
            }
            Err(error) => {
                skip_failed_plugin(alias, error, false)?;
                fingerprint.update(&[1]);
                skipped.insert(alias.clone());
            }
        }
    }
    Ok(SourcePlan {
        remote_revisions,
        path_stats,
        candidate_fingerprint: fingerprint.finalize(),
        path_sources,
        git_revisions,
        skipped,
        loaded,
    })
}

fn skip_failed_plugin(alias: &str, error: String, strict: bool) -> Result<(), String> {
    if strict {
        return Err(error);
    }
    tracing::warn!(plugin = alias, "skipping plugin: {error}");
    Ok(())
}

fn init_plugin_stat_hasher(canonical_root: &Path, root_meta: &std::fs::Metadata) -> blake3::Hasher {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"kit-plugin-path-stat-v1");
    hash_fingerprint_field(&mut hasher, canonical_root.as_os_str().as_encoded_bytes());
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        hasher.update(&root_meta.dev().to_le_bytes());
        hasher.update(&root_meta.ino().to_le_bytes());
    }
    #[cfg(not(unix))]
    let _ = root_meta;
    hasher
}

/// Feeds one tree entry's stat metadata into `hasher`. Returns `false` if the
/// entry cannot be safely stat-cached (platform lacks inode/ctime metadata,
/// missing/pre-epoch timestamp, or racily clean relative to `stable_before`).
fn hash_plugin_entry_stat(
    hasher: &mut blake3::Hasher,
    relative: &Path,
    meta: &std::fs::Metadata,
    symlink_target: Option<&[u8]>,
    stable_before: Option<std::time::SystemTime>,
) -> bool {
    #[cfg(not(unix))]
    {
        let _ = (hasher, relative, meta, symlink_target, stable_before);
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        hash_fingerprint_field(hasher, relative.as_os_str().as_encoded_bytes());
        if meta.file_type().is_dir() {
            hasher.update(&[0]);
            hasher.update(&meta.dev().to_le_bytes());
            hasher.update(&meta.ino().to_le_bytes());
            true
        } else if meta.file_type().is_file() {
            hasher.update(&[1]);
            let Ok(modified) = meta.modified() else {
                return false;
            };
            if let Some(cutoff) = stable_before {
                if modified >= cutoff {
                    return false;
                }
                let Ok(cutoff_since_epoch) = cutoff.duration_since(std::time::UNIX_EPOCH) else {
                    return false;
                };
                let ctime_secs = meta.ctime();
                let ctime_nanos = meta.ctime_nsec();
                if ctime_secs < 0
                    || ctime_nanos < 0
                    || (ctime_secs as u64, ctime_nanos as u32)
                        >= (
                            cutoff_since_epoch.as_secs(),
                            cutoff_since_epoch.subsec_nanos(),
                        )
                {
                    return false;
                }
            }
            hasher.update(&meta.len().to_le_bytes());
            let Ok(since_epoch) = modified.duration_since(std::time::UNIX_EPOCH) else {
                return false;
            };
            hasher.update(&since_epoch.as_secs().to_le_bytes());
            hasher.update(&since_epoch.subsec_nanos().to_le_bytes());
            hasher.update(&meta.dev().to_le_bytes());
            hasher.update(&meta.ino().to_le_bytes());
            hasher.update(&meta.ctime().to_le_bytes());
            hasher.update(&meta.ctime_nsec().to_le_bytes());
            hasher.update(&meta.mode().to_le_bytes());
            true
        } else if meta.file_type().is_symlink() {
            let Some(target_bytes) = symlink_target else {
                return false;
            };
            let kind = std_symlink_kind(meta);
            hasher.update(&[2, kind]);
            hash_fingerprint_field(hasher, target_bytes);
            hasher.update(&meta.dev().to_le_bytes());
            hasher.update(&meta.ino().to_le_bytes());
            hasher.update(&meta.ctime().to_le_bytes());
            hasher.update(&meta.ctime_nsec().to_le_bytes());
            true
        } else {
            false
        }
    }
}

struct WalkedPluginEntry {
    relative: PathBuf,
    path: PathBuf,
    before: std::fs::Metadata,
}

struct CompletedStatWalk {
    signature: blake3::Hash,
    canonical_root: PathBuf,
    canonical_meta: std::fs::Metadata,
    entries: Vec<WalkedPluginEntry>,
}

/// Computes a stat-only tree signature for poll fast-pathing while retaining the
/// sorted tree inventory so a late signature mismatch can hash file contents
/// without traversing directories a second time.
fn walk_local_plugin_tree_stat(
    root: &Path,
    stable_before: Option<std::time::SystemTime>,
) -> Result<Option<Box<CompletedStatWalk>>, String> {
    if cfg!(not(unix)) {
        return Ok(None);
    }
    require_plugin_disk(root)?;
    let metadata = std::fs::symlink_metadata(root)
        .map_err(|error| format!("could not inspect plugin path {}: {error}", root.display()))?;
    if !metadata.file_type().is_dir() {
        return Err(format!(
            "plugin path is not a real directory: {}",
            root.display()
        ));
    }
    let canonical_root = std::fs::canonicalize(root)
        .map_err(|error| format!("could not resolve plugin path {}: {error}", root.display()))?;
    let canonical_meta = std::fs::symlink_metadata(&canonical_root).map_err(|error| {
        format!(
            "could not inspect plugin path {}: {error}",
            canonical_root.display()
        )
    })?;
    let mut hasher = init_plugin_stat_hasher(&canonical_root, &canonical_meta);
    let mut pending = vec![PathBuf::new()];
    let mut entries_seen = 0usize;
    let mut bytes_seen = 0u64;
    let mut walked = Vec::new();
    while let Some(relative_directory) = pending.pop() {
        let directory = canonical_root.join(&relative_directory);
        let mut entries = std::fs::read_dir(&directory)
            .map_err(|error| {
                format!(
                    "could not read plugin path {}: {error}",
                    directory.display()
                )
            })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| format!("could not read plugin path entry: {error}"))?;
        entries.sort_by_key(|entry| entry.file_name());
        let mut child_directories = Vec::new();
        for entry in entries {
            entries_seen = entries_seen
                .checked_add(1)
                .filter(|count| *count <= MAX_ARCHIVE_ENTRIES)
                .ok_or_else(|| "plugin path exceeds entry limit".to_string())?;
            let relative = relative_directory.join(entry.file_name());
            let path = entry.path();
            let meta = std::fs::symlink_metadata(&path).map_err(|error| {
                format!("could not inspect plugin path {}: {error}", path.display())
            })?;
            if meta.file_type().is_dir() {
                if !hash_plugin_entry_stat(&mut hasher, &relative, &meta, None, stable_before) {
                    return Ok(None);
                }
                child_directories.push(relative.clone());
            } else if meta.file_type().is_file() {
                if meta.len() > MAX_FILE_BYTES {
                    return Err(format!(
                        "plugin path file exceeds size limit: {}",
                        path.display()
                    ));
                }
                bytes_seen = bytes_seen
                    .checked_add(meta.len())
                    .filter(|total| *total <= MAX_EXPANDED_BYTES)
                    .ok_or_else(|| "plugin path exceeds expanded size limit".to_string())?;
                if !hash_plugin_entry_stat(&mut hasher, &relative, &meta, None, stable_before) {
                    return Ok(None);
                }
            } else if meta.file_type().is_symlink() {
                let target = std::fs::read_link(&path).map_err(|error| {
                    format!(
                        "could not read plugin path symlink {}: {error}",
                        path.display()
                    )
                })?;
                let target_bytes = target.as_os_str().as_encoded_bytes();
                bytes_seen = bytes_seen
                    .checked_add(target_bytes.len() as u64)
                    .filter(|total| *total <= MAX_EXPANDED_BYTES)
                    .ok_or_else(|| "plugin path exceeds expanded size limit".to_string())?;
                if !hash_plugin_entry_stat(
                    &mut hasher,
                    &relative,
                    &meta,
                    Some(target_bytes),
                    stable_before,
                ) {
                    return Ok(None);
                }
            } else {
                return Err(format!(
                    "plugin path contains an unsupported entry: {}",
                    path.display()
                ));
            }
            walked.push(WalkedPluginEntry {
                relative,
                path,
                before: meta,
            });
        }
        child_directories.reverse();
        pending.extend(child_directories);
    }
    Ok(Some(Box::new(CompletedStatWalk {
        signature: hasher.finalize(),
        canonical_root,
        canonical_meta,
        entries: walked,
    })))
}

#[cfg(test)]
fn local_plugin_tree_stat_signature(
    root: &Path,
    stable_before: Option<std::time::SystemTime>,
) -> Result<Option<blake3::Hash>, String> {
    Ok(walk_local_plugin_tree_stat(root, stable_before)?.map(|walked| walked.signature))
}

fn hash_local_plugin_entries(
    canonical_root: &Path,
    canonical_meta: &std::fs::Metadata,
    entries: Vec<WalkedPluginEntry>,
    collect_stat: bool,
) -> Result<(blake3::Hash, Option<blake3::Hash>), String> {
    let mut fingerprint = blake3::Hasher::new();
    fingerprint.update(b"kit-plugin-path-tree-v1");
    let mut stat_hasher =
        collect_stat.then(|| init_plugin_stat_hasher(canonical_root, canonical_meta));
    let mut bytes_seen = 0u64;
    for WalkedPluginEntry {
        relative,
        path,
        before,
    } in entries
    {
        hash_local_plugin_entry(
            &relative,
            &path,
            &before,
            &mut fingerprint,
            &mut stat_hasher,
            &mut bytes_seen,
        )?;
    }
    Ok((
        fingerprint.finalize(),
        stat_hasher.map(|hasher| hasher.finalize()),
    ))
}

fn hash_local_plugin_entry(
    relative: &Path,
    path: &Path,
    before: &std::fs::Metadata,
    fingerprint: &mut blake3::Hasher,
    stat_hasher: &mut Option<blake3::Hasher>,
    bytes_seen: &mut u64,
) -> Result<(), String> {
    hash_fingerprint_field(fingerprint, relative.as_os_str().as_encoded_bytes());
    if before.file_type().is_dir() {
        fingerprint.update(&[0]);
        if let Some(hasher) = stat_hasher.as_mut()
            && !hash_plugin_entry_stat(hasher, relative, before, None, None)
        {
            *stat_hasher = None;
        }
    } else if before.file_type().is_file() {
        fingerprint.update(&[1]);
        if before.len() > MAX_FILE_BYTES {
            return Err(format!(
                "plugin path file exceeds size limit: {}",
                path.display()
            ));
        }
        *bytes_seen = bytes_seen
            .checked_add(before.len())
            .filter(|total| *total <= MAX_EXPANDED_BYTES)
            .ok_or_else(|| "plugin path exceeds expanded size limit".to_string())?;
        fingerprint.update(&before.len().to_le_bytes());
        let mut file = fs::open_checked_regular(path).map_err(|error| {
            format!(
                "could not open plugin path file {}: {error}",
                path.display()
            )
        })?;
        let opened = file.metadata().map_err(|error| {
            format!(
                "could not inspect plugin path file {}: {error}",
                path.display()
            )
        })?;
        if !opened.is_file()
            || !same_std_file(before, &opened)
            || !same_std_file_state(before, &opened)
        {
            return Err(format!(
                "plugin path changed while being fingerprinted: {}",
                path.display()
            ));
        }
        let mut remaining = before.len();
        let mut buffer = [0u8; 32 * 1024];
        while remaining != 0 {
            let limit = usize::try_from(remaining.min(buffer.len() as u64))
                .map_err(|_| "plugin path read limit is too large".to_string())?;
            let read = file.read(&mut buffer[..limit]).map_err(|error| {
                format!(
                    "could not read plugin path file {}: {error}",
                    path.display()
                )
            })?;
            if read == 0 {
                return Err(format!(
                    "plugin path file changed while being fingerprinted: {}",
                    path.display()
                ));
            }
            fingerprint.update(&buffer[..read]);
            remaining -= read as u64;
        }
        let mut extra = [0u8; 1];
        if file.read(&mut extra).map_err(|error| {
            format!(
                "could not recheck plugin path file {}: {error}",
                path.display()
            )
        })? != 0
        {
            return Err(format!(
                "plugin path file changed while being fingerprinted: {}",
                path.display()
            ));
        }
        let after = std::fs::symlink_metadata(path).map_err(|error| {
            format!(
                "could not recheck plugin path file {}: {error}",
                path.display()
            )
        })?;
        if !after.is_file()
            || !same_std_file(before, &after)
            || !same_std_file_state(before, &after)
        {
            return Err(format!(
                "plugin path changed while being fingerprinted: {}",
                path.display()
            ));
        }
        if let Some(hasher) = stat_hasher.as_mut()
            && !hash_plugin_entry_stat(hasher, relative, &after, None, None)
        {
            *stat_hasher = None;
        }
    } else if before.file_type().is_symlink() {
        // Hash the link itself rather than following it outside the package or into a cycle.
        let before_kind = std_symlink_kind(before);
        fingerprint.update(&[2, before_kind]);
        let target = std::fs::read_link(path).map_err(|error| {
            format!(
                "could not read plugin path symlink {}: {error}",
                path.display()
            )
        })?;
        let target_bytes = target.as_os_str().as_encoded_bytes();
        *bytes_seen = bytes_seen
            .checked_add(target_bytes.len() as u64)
            .filter(|total| *total <= MAX_EXPANDED_BYTES)
            .ok_or_else(|| "plugin path exceeds expanded size limit".to_string())?;
        hash_fingerprint_field(fingerprint, target_bytes);
        let after = std::fs::symlink_metadata(path).map_err(|error| {
            format!(
                "could not recheck plugin path symlink {}: {error}",
                path.display()
            )
        })?;
        let target_after = std::fs::read_link(path).map_err(|error| {
            format!(
                "could not recheck plugin path symlink {}: {error}",
                path.display()
            )
        })?;
        if !after.file_type().is_symlink()
            || std_symlink_kind(&after) != before_kind
            || !same_std_file_state(before, &after)
            || target != target_after
        {
            return Err(format!(
                "plugin path changed while being fingerprinted: {}",
                path.display()
            ));
        }
        if let Some(hasher) = stat_hasher.as_mut()
            && !hash_plugin_entry_stat(hasher, relative, &after, Some(target_bytes), None)
        {
            *stat_hasher = None;
        }
    } else {
        return Err(format!(
            "plugin path contains an unsupported entry: {}",
            path.display()
        ));
    }
    Ok(())
}

fn local_plugin_tree_fingerprint(root: &Path) -> Result<blake3::Hash, String> {
    let mut fingerprint = blake3::Hasher::new();
    fingerprint.update(b"kit-plugin-path-tree-v1");
    hash_local_plugin_tree(root, &mut fingerprint, false)?;
    Ok(fingerprint.finalize())
}

fn local_plugin_tree_fingerprint_with_stat(
    root: &Path,
) -> Result<(blake3::Hash, Option<blake3::Hash>), String> {
    let mut fingerprint = blake3::Hasher::new();
    fingerprint.update(b"kit-plugin-path-tree-v1");
    let stat_signature = hash_local_plugin_tree(root, &mut fingerprint, true)?;
    Ok((fingerprint.finalize(), stat_signature))
}

fn hash_local_plugin_tree(
    root: &Path,
    fingerprint: &mut blake3::Hasher,
    collect_stat: bool,
) -> Result<Option<blake3::Hash>, String> {
    require_plugin_disk(root)?;
    let metadata = std::fs::symlink_metadata(root)
        .map_err(|error| format!("could not inspect plugin path {}: {error}", root.display()))?;
    if !metadata.file_type().is_dir() {
        return Err(format!(
            "plugin path is not a real directory: {}",
            root.display()
        ));
    }
    let canonical_root = std::fs::canonicalize(root)
        .map_err(|error| format!("could not resolve plugin path {}: {error}", root.display()))?;
    let mut stat_hasher = if collect_stat && cfg!(unix) {
        let canonical_meta = std::fs::symlink_metadata(&canonical_root).map_err(|error| {
            format!(
                "could not inspect plugin path {}: {error}",
                canonical_root.display()
            )
        })?;
        Some(init_plugin_stat_hasher(&canonical_root, &canonical_meta))
    } else {
        None
    };
    let mut pending = vec![PathBuf::new()];
    let mut entries_seen = 0usize;
    let mut bytes_seen = 0u64;
    while let Some(relative_directory) = pending.pop() {
        let directory = canonical_root.join(&relative_directory);
        let mut entries = std::fs::read_dir(&directory)
            .map_err(|error| {
                format!(
                    "could not read plugin path {}: {error}",
                    directory.display()
                )
            })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| format!("could not read plugin path entry: {error}"))?;
        entries.sort_by_key(|entry| entry.file_name());
        let mut child_directories = Vec::new();
        for entry in entries {
            entries_seen = entries_seen
                .checked_add(1)
                .filter(|count| *count <= MAX_ARCHIVE_ENTRIES)
                .ok_or_else(|| "plugin path exceeds entry limit".to_string())?;
            let relative = relative_directory.join(entry.file_name());
            let path = entry.path();
            let before = std::fs::symlink_metadata(&path).map_err(|error| {
                format!("could not inspect plugin path {}: {error}", path.display())
            })?;
            if before.file_type().is_dir() {
                child_directories.push(relative.clone());
            }
            hash_local_plugin_entry(
                &relative,
                &path,
                &before,
                fingerprint,
                &mut stat_hasher,
                &mut bytes_seen,
            )?;
        }
        child_directories.reverse();
        pending.extend(child_directories);
    }
    Ok(stat_hasher.map(|hasher| hasher.finalize()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum GitRevision {
    Commit(String),
    Ref(String),
    DefaultBranch,
}

#[derive(Debug, PartialEq, Eq)]
enum GitFailure {
    Unavailable(io::ErrorKind),
    Timeout,
    OutputLimit,
    ObjectStoreLimit,
    ObjectStoreInspection(io::ErrorKind),
    Archive(String),
    Exit(Option<i32>),
}

struct GitRunRequest<'a> {
    cwd: &'a Path,
    args: &'a [OsString],
    config: &'a [(OsString, OsString)],
    stdout_limit: u64,
    stderr_limit: u64,
    object_store_limit: Option<&'a Path>,
}

trait GitRunner: Sync {
    fn run(&self, request: GitRunRequest<'_>) -> Result<Vec<u8>, GitFailure>;

    fn archive(&self, request: GitRunRequest<'_>, destination: &Path) -> Result<(), GitFailure>;
}

struct SystemGitRunner {
    timeout: Duration,
}

impl Default for SystemGitRunner {
    fn default() -> Self {
        Self {
            timeout: GIT_COMMAND_TIMEOUT,
        }
    }
}

enum GitStdout {
    Capture(u64),
    Archive { destination: PathBuf, limit: u64 },
}

enum GitPipeEvent {
    Stdout(Result<Vec<u8>, GitFailure>),
    Stderr(Result<(), GitFailure>),
}

impl SystemGitRunner {
    fn execute(
        &self,
        request: GitRunRequest<'_>,
        stdout_mode: GitStdout,
    ) -> Result<Vec<u8>, GitFailure> {
        fs::require_disk(request.cwd).map_err(|error| GitFailure::Unavailable(error.kind()))?;
        let mut command = Command::new("git");
        command
            .args(request.args)
            .current_dir(request.cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (name, _) in env::vars_os() {
            if name
                .to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("GIT_")
            {
                command.env_remove(name);
            }
        }
        command.env("GIT_CONFIG_COUNT", request.config.len().to_string());
        for (index, (key, value)) in request.config.iter().enumerate() {
            command
                .env(format!("GIT_CONFIG_KEY_{index}"), key)
                .env(format!("GIT_CONFIG_VALUE_{index}"), value);
        }
        command
            .env_remove("SSH_ASKPASS")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GCM_INTERACTIVE", "Never")
            .env("GIT_LITERAL_PATHSPECS", "1")
            .env("GIT_ATTR_NOSYSTEM", "1")
            .env("LC_ALL", "C");
        isolate_process_tree(&mut command);

        let mut child = command
            .spawn()
            .map_err(|error| GitFailure::Unavailable(error.kind()))?;
        let child_pid = child.id();
        let stdout = child.stdout.take().ok_or_else(|| {
            terminate_process_tree_with_pid(&mut child, child_pid);
            GitFailure::Unavailable(io::ErrorKind::BrokenPipe)
        })?;
        let stderr = child.stderr.take().ok_or_else(|| {
            terminate_process_tree_with_pid(&mut child, child_pid);
            GitFailure::Unavailable(io::ErrorKind::BrokenPipe)
        })?;
        let (sender, receiver) = mpsc::channel();
        let stdout_sender = sender.clone();
        let stdout_thread = thread::spawn(move || {
            let result = match stdout_mode {
                GitStdout::Capture(limit) => read_bounded(stdout, limit),
                GitStdout::Archive { destination, limit } => {
                    let result = extract_tar(
                        LimitedReader {
                            inner: stdout,
                            remaining: limit,
                        },
                        &destination,
                    );
                    match result {
                        Ok(()) => Ok(Vec::new()),
                        Err(error)
                            if error.contains("plugin tar stream exceeds expanded size limit") =>
                        {
                            Err(GitFailure::OutputLimit)
                        }
                        Err(error) => Err(GitFailure::Archive(error)),
                    }
                }
            };
            let _ = stdout_sender.send(GitPipeEvent::Stdout(result));
        });
        let stderr_limit = request.stderr_limit;
        let stderr_thread = thread::spawn(move || {
            let result = drain_bounded(stderr, stderr_limit);
            let _ = sender.send(GitPipeEvent::Stderr(result));
        });

        let started = Instant::now();
        let mut next_object_scan = started + GIT_OBJECT_SCAN_INITIAL_DELAY;
        let mut object_scan_delay = GIT_OBJECT_SCAN_INITIAL_DELAY;
        let mut process_done = false;
        let mut status = None;
        let mut stdout_result = None;
        let mut stdout_done = false;
        let mut stderr_done = false;
        let mut failure = None;
        let mut tree_terminated = false;

        while !process_done || !stdout_done || !stderr_done {
            if !stdout_done || !stderr_done {
                match receiver.recv_timeout(Duration::from_millis(10)) {
                    Ok(GitPipeEvent::Stdout(result)) => {
                        stdout_done = true;
                        match result {
                            Ok(bytes) => stdout_result = Some(bytes),
                            Err(error) => {
                                failure.get_or_insert(error);
                                terminate_process_tree_with_pid(&mut child, child_pid);
                                tree_terminated = true;
                                process_done = true;
                            }
                        }
                    }
                    Ok(GitPipeEvent::Stderr(result)) => {
                        stderr_done = true;
                        if let Err(error) = result {
                            failure.get_or_insert(error);
                            terminate_process_tree_with_pid(&mut child, child_pid);
                            tree_terminated = true;
                            process_done = true;
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        failure.get_or_insert(GitFailure::Unavailable(io::ErrorKind::BrokenPipe));
                        break;
                    }
                }
            }

            let now = Instant::now();
            if now.duration_since(started) >= self.timeout {
                failure.get_or_insert(GitFailure::Timeout);
                terminate_process_tree_with_pid(&mut child, child_pid);
                tree_terminated = true;
                break;
            }

            if failure.is_some() {
                if !tree_terminated {
                    terminate_process_tree_with_pid(&mut child, child_pid);
                    tree_terminated = true;
                }
                process_done = true;
                continue;
            }
            if process_done {
                continue;
            }

            if let Some(path) = request.object_store_limit
                && now >= next_object_scan
            {
                match inspect_git_object_store(path) {
                    Ok(()) => {}
                    Err(error) => {
                        failure = Some(error);
                        terminate_process_tree_with_pid(&mut child, child_pid);
                        tree_terminated = true;
                        process_done = true;
                        continue;
                    }
                }
                object_scan_delay = (object_scan_delay * 2).min(GIT_OBJECT_SCAN_MAX_DELAY);
                next_object_scan = now + object_scan_delay;
            }

            match child.try_wait() {
                Ok(Some(value)) => {
                    status = Some(value);
                    // A successful Git parent may leave helpers holding the pipes.
                    terminate_process_tree_with_pid(&mut child, child_pid);
                    tree_terminated = true;
                    process_done = true;
                }
                Ok(None) => {}
                Err(error) => {
                    failure = Some(GitFailure::Unavailable(error.kind()));
                    terminate_process_tree_with_pid(&mut child, child_pid);
                    tree_terminated = true;
                    process_done = true;
                }
            }
        }

        if failure.is_some() && !tree_terminated {
            terminate_process_tree_with_pid(&mut child, child_pid);
        }
        let stdout_joined = stdout_thread.join().is_ok();
        let stderr_joined = stderr_thread.join().is_ok();
        if !stdout_joined || !stderr_joined {
            failure.get_or_insert(GitFailure::Timeout);
        }
        if let Some(path) = request.object_store_limit
            && failure.is_none()
            && let Err(error) = inspect_git_object_store(path)
        {
            failure = Some(error);
        }
        if let Some(error) = failure {
            return Err(error);
        }
        let status = status.ok_or(GitFailure::Unavailable(io::ErrorKind::BrokenPipe))?;
        if !status.success() {
            return Err(GitFailure::Exit(status.code()));
        }
        stdout_result.ok_or(GitFailure::Unavailable(io::ErrorKind::BrokenPipe))
    }
}

impl GitRunner for SystemGitRunner {
    fn run(&self, request: GitRunRequest<'_>) -> Result<Vec<u8>, GitFailure> {
        let limit = request.stdout_limit;
        self.execute(request, GitStdout::Capture(limit))
    }

    fn archive(&self, request: GitRunRequest<'_>, destination: &Path) -> Result<(), GitFailure> {
        let limit = request.stdout_limit;
        self.execute(
            request,
            GitStdout::Archive {
                destination: destination.to_path_buf(),
                limit,
            },
        )
        .map(|_| ())
    }
}

fn read_bounded(mut reader: impl Read, limit: u64) -> Result<Vec<u8>, GitFailure> {
    let mut bytes = Vec::new();
    reader
        .by_ref()
        .take(limit.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|error| GitFailure::Unavailable(error.kind()))?;
    if bytes.len() as u64 > limit {
        return Err(GitFailure::OutputLimit);
    }
    Ok(bytes)
}

fn drain_bounded(mut reader: impl Read, limit: u64) -> Result<(), GitFailure> {
    let mut buffer = [0u8; 8192];
    let mut total = 0u64;
    loop {
        let read = reader
            .read(&mut buffer)
            .map_err(|error| GitFailure::Unavailable(error.kind()))?;
        if read == 0 {
            return Ok(());
        }
        total = total.saturating_add(read as u64);
        if total > limit {
            return Err(GitFailure::OutputLimit);
        }
    }
}

fn inspect_git_object_store(path: &Path) -> Result<(), GitFailure> {
    let bytes = git_object_store_size(path)
        .map_err(|error| GitFailure::ObjectStoreInspection(error.kind()))?;
    if bytes > MAX_EXPANDED_BYTES {
        return Err(GitFailure::ObjectStoreLimit);
    }
    Ok(())
}

fn enforce_git_staging_metadata(git_dir: &Path, remote: &OsStr) -> Result<(), String> {
    let remote = remote
        .to_str()
        .ok_or("plugin Git URL must be valid Unicode")?
        .as_bytes();
    if remote.is_empty() {
        return Err("plugin Git remote must not be empty".into());
    }

    let mut pending = vec![git_dir.to_path_buf()];
    let mut entries = 0usize;
    let mut bytes = 0u64;
    while let Some(directory) = pending.pop() {
        let contents = fs::read_dir(&directory)
            .map_err(|_| "could not inspect Git plugin staging metadata")?;
        for entry in contents {
            let entry = entry.map_err(|_| "could not inspect Git plugin staging metadata")?;
            let name = entry.file_name();
            if name == OsStr::new("FETCH_HEAD") {
                return Err("Git plugin fetch wrote forbidden FETCH_HEAD metadata".into());
            }
            if directory == git_dir && name == OsStr::new("objects") {
                continue;
            }
            entries += 1;
            if entries > MAX_GIT_OBJECT_ENTRIES {
                return Err("Git plugin staging metadata contains too many entries".into());
            }
            let path = entry.path();
            let metadata = fs::symlink_metadata(&path)
                .map_err(|_| "could not inspect Git plugin staging metadata")?;
            if metadata.file_type().is_dir() {
                pending.push(path);
                continue;
            }
            if !metadata.file_type().is_file() {
                return Err("Git plugin staging metadata contains an unsupported entry".into());
            }
            let remaining = MAX_GIT_METADATA_BYTES.saturating_sub(bytes);
            let mut contents = Vec::new();
            File::open(path)
                .and_then(|file| file.take(remaining + 1).read_to_end(&mut contents))
                .map_err(|_| "could not read Git plugin staging metadata")?;
            bytes = bytes
                .checked_add(contents.len() as u64)
                .ok_or("Git plugin staging metadata size overflow")?;
            if bytes > MAX_GIT_METADATA_BYTES {
                return Err("Git plugin staging metadata exceeds its size limit".into());
            }
            if contents
                .windows(remote.len())
                .any(|candidate| candidate == remote)
            {
                return Err("Git plugin staging metadata contains the configured remote".into());
            }
        }
    }
    Ok(())
}

fn create_private_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    let mut builder = fs::DirBuilder::new();
    #[cfg(not(unix))]
    let builder = fs::DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);
    builder.create(path)
}

fn create_native_private_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    use std::os::unix::fs::DirBuilderExt;
    #[cfg(unix)]
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(not(unix))]
    let builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);
    builder.create(path)
}

fn random_suffix() -> Result<String, String> {
    let mut random = [0u8; 8];
    getrandom::fill(&mut random).map_err(|error| error.to_string())?;
    Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
}

struct StagingDirectory {
    path: PathBuf,
}

impl StagingDirectory {
    fn create(parent: &Path, prefix: &str, context: &str) -> Result<Self, String> {
        cleanup_stale_staging(parent, prefix, STALE_STAGING_AGE)?;
        for _ in 0..4 {
            let path = parent.join(format!("{prefix}{}", random_suffix()?));
            match create_private_directory(&path) {
                Ok(()) => return Ok(Self { path }),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => {
                    return Err(format!(
                        "could not create {context} staging directory: {error}"
                    ));
                }
            }
        }
        Err(format!("could not allocate {context} staging directory"))
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for StagingDirectory {
    fn drop(&mut self) {
        if fs::symlink_metadata(&self.path).is_ok_and(|metadata| metadata.file_type().is_dir()) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

struct NativeStagingDirectory {
    path: PathBuf,
}

impl NativeStagingDirectory {
    fn create(parent: &Path, prefix: &str, context: &str) -> Result<Self, String> {
        for _ in 0..4 {
            let path = parent.join(format!("{prefix}{}", random_suffix()?));
            match create_native_private_directory(&path) {
                Ok(()) => return Ok(Self { path }),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => {
                    return Err(format!(
                        "could not create {context} staging directory: {error}"
                    ));
                }
            }
        }
        Err(format!("could not allocate {context} staging directory"))
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for NativeStagingDirectory {
    fn drop(&mut self) {
        if std::fs::symlink_metadata(&self.path).is_ok_and(|metadata| metadata.file_type().is_dir())
        {
            make_tree_writable(&self.path);
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

fn cleanup_stale_staging(parent: &Path, prefix: &str, age: Duration) -> Result<(), String> {
    let entries = fs::read_dir(parent)
        .map_err(|error| format!("could not inspect plugin staging directories: {error}"))?;
    let now = SystemTime::now();
    for entry in entries {
        let entry = entry
            .map_err(|error| format!("could not inspect plugin staging directory: {error}"))?;
        let name = entry.file_name();
        let Some(suffix) = name.to_str().and_then(|name| name.strip_prefix(prefix)) else {
            continue;
        };
        if suffix.len() != 16
            || !suffix
                .bytes()
                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        {
            continue;
        }
        let path = entry.path();
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(format!(
                    "could not inspect stale plugin staging directory: {error}"
                ));
            }
        };
        if !metadata.file_type().is_dir()
            || metadata
                .modified()
                .ok()
                .and_then(|modified| now.duration_since(modified).ok())
                .is_none_or(|elapsed| elapsed < age)
        {
            continue;
        }
        fs::remove_dir_all(path)
            .map_err(|error| format!("could not remove stale plugin staging directory: {error}"))?;
    }
    Ok(())
}

fn resolve_git(
    value: &str,
    rev: Option<&str>,
    subdir: Option<&str>,
    cache_root: &Path,
    runner: &dyn GitRunner,
) -> Result<PathBuf, String> {
    let url = validate_git_url(value)?;
    let revision = rev
        .map(validate_git_revision)
        .transpose()?
        .unwrap_or(GitRevision::DefaultBranch);
    let subdir = subdir.map(validate_git_subdir).transpose()?;
    let source = url.as_str();
    let source_key = sha256_text(source);
    resolve_git_source(
        OsStr::new(source),
        &source_key,
        GitSourceRevision::Unplanned(&revision),
        subdir.as_deref(),
        cache_root,
        runner,
    )
    .map(|resolved| resolved.root)
}

fn resolve_git_planned(
    value: &str,
    subdir: Option<&str>,
    cache_root: &Path,
    planned: &PlannedGitRevision,
    runner: &dyn GitRunner,
) -> Result<ResolvedGitSource, String> {
    let url = validate_git_url(value)?;
    let subdir = subdir.map(validate_git_subdir).transpose()?;
    resolve_git_source(
        OsStr::new(url.as_str()),
        &sha256_text(url.as_str()),
        GitSourceRevision::Planned(planned),
        subdir.as_deref(),
        cache_root,
        runner,
    )
}

fn validate_git_url(value: &str) -> Result<Url, String> {
    let url = Url::parse(value).map_err(|_| "invalid plugin Git URL".to_string())?;
    if url.scheme() != "https"
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(
            "plugin Git URL must be an absolute HTTPS URL without credentials, query, or fragment"
                .into(),
        );
    }
    Ok(url)
}

fn validate_git_revision(value: &str) -> Result<GitRevision, String> {
    if value.len() == 40 && value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Ok(GitRevision::Commit(value.to_ascii_lowercase()));
    }
    if value == "HEAD" {
        return Ok(GitRevision::DefaultBranch);
    }
    if !valid_git_ref_name(value) {
        return Err("invalid plugin Git revision name".into());
    }
    Ok(GitRevision::Ref(value.to_owned()))
}

fn valid_git_ref_name(value: &str) -> bool {
    if value.is_empty()
        || value.len() > 1024
        || value == "@"
        || value.starts_with(['/', '-', '+'])
        || value.ends_with('/')
        || value.ends_with('.')
        || value.contains("//")
        || value.contains("..")
        || value.contains("@{")
        || value.bytes().any(|byte| {
            byte <= b' '
                || byte == 0x7f
                || matches!(byte, b'~' | b'^' | b':' | b'?' | b'*' | b'[' | b'\\')
        })
    {
        return false;
    }
    value.split('/').all(|component| {
        !component.is_empty() && !component.starts_with('.') && !component.ends_with(".lock")
    })
}

fn validate_git_subdir(raw: &str) -> Result<PathBuf, String> {
    if raw.is_empty()
        || raw.starts_with('/')
        || raw.ends_with('/')
        || raw.contains('\\')
        || raw
            .split('/')
            .any(|component| component.is_empty() || component == "." || component == "..")
    {
        return Err("plugin Git subdir must be a canonical contained relative path".into());
    }

    let mut normalized = PathBuf::new();
    for value in raw.split('/') {
        let upper = value
            .split('.')
            .next()
            .unwrap_or(value)
            .to_ascii_uppercase();
        let reserved = matches!(
            upper.as_str(),
            "CON" | "PRN" | "AUX" | "NUL" | "COM¹" | "COM²" | "COM³" | "LPT¹" | "LPT²" | "LPT³"
        ) || (upper.len() == 4
            && (upper.starts_with("COM") || upper.starts_with("LPT"))
            && matches!(upper.as_bytes()[3], b'1'..=b'9'));
        if value.is_empty()
            || value.ends_with(['.', ' '])
            || value.chars().any(|character| {
                character.is_control()
                    || matches!(character, '<' | '>' | ':' | '"' | '|' | '?' | '*' | '\\')
            })
            || reserved
        {
            return Err("plugin Git subdir is not portable".into());
        }
        normalized.push(value);
    }
    Ok(normalized)
}

fn sha256_text(value: &str) -> String {
    Sha256::digest(value.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn hardened_git_args(hooks: &Path, attributes: &Path, args: &[&OsStr]) -> Vec<OsString> {
    let mut output = vec![
        OsString::from("-c"),
        OsString::from("protocol.allow=never"),
        OsString::from("-c"),
        OsString::from("protocol.https.allow=always"),
        OsString::from("-c"),
        OsString::from("protocol.file.allow=never"),
        OsString::from("-c"),
        OsString::from("protocol.ext.allow=never"),
        OsString::from("-c"),
        OsString::from("http.followRedirects=false"),
        OsString::from("-c"),
        OsString::from("http.sslVerify=true"),
        OsString::from("-c"),
        OsString::from("fetch.recurseSubmodules=false"),
        OsString::from("-c"),
        OsString::from("submodule.recurse=false"),
        OsString::from("-c"),
        OsString::from("maintenance.auto=false"),
        OsString::from("-c"),
        OsString::from("gc.auto=0"),
        OsString::from("-c"),
        OsString::from("core.logAllRefUpdates=false"),
        OsString::from("-c"),
        OsString::from("fetch.writeCommitGraph=false"),
        OsString::from("-c"),
        OsString::from("fetch.fsckObjects=true"),
        OsString::from("-c"),
        OsString::from("transfer.fsckObjects=true"),
        OsString::from("-c"),
        OsString::from(format!("core.hooksPath={}", hooks.display())),
        OsString::from("-c"),
        OsString::from(format!("init.templateDir={}", hooks.display())),
        OsString::from("-c"),
        OsString::from(format!("core.attributesFile={}", attributes.display())),
    ];
    output.extend(args.iter().map(|value| (*value).to_os_string()));
    output
}

fn hardened_git_config(remote: Option<&str>) -> Vec<(OsString, OsString)> {
    let mut config = vec![
        (OsString::from("core.askPass"), OsString::new()),
        (
            OsString::from("credential.interactive"),
            OsString::from("false"),
        ),
    ];
    if let Some(remote) = remote {
        config.extend([
            (
                OsString::from(format!("http.{remote}.followRedirects")),
                OsString::from("false"),
            ),
            (
                OsString::from(format!("http.{remote}.sslVerify")),
                OsString::from("true"),
            ),
        ]);
    }
    config
}

struct GitCommandContext<'a> {
    runner: &'a dyn GitRunner,
    hooks: &'a Path,
    attributes: &'a Path,
    remote: Option<&'a str>,
}

impl GitCommandContext<'_> {
    fn run(
        &self,
        operation: &'static str,
        cwd: &Path,
        args: &[&OsStr],
        stdout_limit: u64,
        object_store_limit: Option<&Path>,
    ) -> Result<Vec<u8>, String> {
        require_plugin_disk(cwd)?;
        require_plugin_disk(self.hooks)?;
        require_plugin_disk(self.attributes)?;
        let args = hardened_git_args(self.hooks, self.attributes, args);
        let config = hardened_git_config(self.remote);
        self.runner
            .run(GitRunRequest {
                cwd,
                args: &args,
                config: &config,
                stdout_limit,
                stderr_limit: MAX_GIT_DIAGNOSTIC_BYTES,
                object_store_limit,
            })
            .map_err(|failure| describe_git_failure(operation, failure))
    }

    fn archive(
        &self,
        operation: &'static str,
        cwd: &Path,
        args: &[&OsStr],
        destination: &Path,
    ) -> Result<(), String> {
        require_plugin_disk(cwd)?;
        require_plugin_disk(self.hooks)?;
        require_plugin_disk(self.attributes)?;
        let args = hardened_git_args(self.hooks, self.attributes, args);
        let config = hardened_git_config(self.remote);
        self.runner
            .archive(
                GitRunRequest {
                    cwd,
                    args: &args,
                    config: &config,
                    stdout_limit: MAX_TAR_STREAM_BYTES,
                    stderr_limit: MAX_GIT_DIAGNOSTIC_BYTES,
                    object_store_limit: None,
                },
                destination,
            )
            .map_err(|failure| describe_git_failure(operation, failure))
    }
}

fn describe_git_failure(operation: &str, failure: GitFailure) -> String {
    match failure {
        GitFailure::Unavailable(kind) => {
            format!("could not run Git for plugin {operation}: {kind:?}")
        }
        GitFailure::Timeout => format!("Git plugin {operation} timed out"),
        GitFailure::OutputLimit => {
            format!("Git plugin {operation} exceeded its output limit")
        }
        GitFailure::ObjectStoreLimit => {
            "Git plugin fetch exceeded its object-store size limit".into()
        }
        GitFailure::ObjectStoreInspection(kind) => {
            format!("could not inspect Git plugin object store: {kind:?}")
        }
        GitFailure::Archive(error) => format!("invalid Git plugin archive: {error}"),
        GitFailure::Exit(code) => match code {
            Some(code) => format!("Git plugin {operation} failed with status {code}"),
            None => format!("Git plugin {operation} was terminated"),
        },
    }
}

fn probe_git_revision(
    remote: &OsStr,
    source_key: &str,
    revision: &GitRevision,
    cache_root: &Path,
    runner: &dyn GitRunner,
) -> Result<PlannedGitRevision, String> {
    let source_root = cache_root.join(GIT_CACHE_VERSION).join(source_key);
    fs::create_dir_all(&source_root)
        .map_err(|error| format!("could not create Git plugin cache: {error}"))?;
    let staging_guard =
        StagingDirectory::create(&source_root, ".probe-", "Git plugin revision probe")?;
    let staging = staging_guard.path();
    let hooks = staging.join("hooks");
    let attributes = staging.join("attributes");
    fs::create_dir(&hooks)
        .map_err(|error| format!("could not create Git plugin revision probe hooks: {error}"))?;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&attributes)
        .map_err(|error| {
            format!("could not create Git plugin revision probe attributes: {error}")
        })?;
    let remote_config = Some(
        remote
            .to_str()
            .ok_or("plugin Git URL must be valid Unicode")?,
    );
    let git = GitCommandContext {
        runner,
        hooks: &hooks,
        attributes: &attributes,
        remote: remote_config,
    };
    verify_git_effective_url(&git, staging, remote)?;
    let references = match revision {
        GitRevision::Ref(reference) if reference.starts_with("refs/") => {
            vec![reference.clone()]
        }
        GitRevision::Ref(reference) => vec![
            format!("refs/heads/{reference}"),
            format!("refs/tags/{reference}"),
        ],
        GitRevision::DefaultBranch => vec!["HEAD".to_string()],
        GitRevision::Commit(_) => {
            return Err("immutable Git commits do not require a revision probe".into());
        }
    };
    let queries = references
        .iter()
        .flat_map(|reference| [reference.clone(), format!("{reference}^{{}}")])
        .collect::<Vec<_>>();
    let mut arguments = vec![
        OsString::from("ls-remote"),
        OsString::from("--exit-code"),
        OsString::from("--"),
        remote.to_os_string(),
    ];
    arguments.extend(queries.iter().map(OsString::from));
    let argument_refs = arguments
        .iter()
        .map(OsString::as_os_str)
        .collect::<Vec<_>>();
    let output = git.run(
        "revision probe",
        staging,
        &argument_refs,
        MAX_GIT_DIAGNOSTIC_BYTES,
        None,
    )?;
    parse_git_probe(&output, revision, &references)
}

fn parse_git_probe(
    output: &[u8],
    revision: &GitRevision,
    references: &[String],
) -> Result<PlannedGitRevision, String> {
    let mut records = BTreeMap::new();
    for raw in output.split(|byte| *byte == b'\n') {
        let record = match raw.strip_suffix(b"\r") {
            Some(record) => record,
            None => raw,
        };
        if record.is_empty() {
            continue;
        }
        let Some(separator) = record.iter().position(|byte| *byte == b'\t') else {
            return Err("Git plugin revision probe returned malformed output".into());
        };
        let (oid, reference_with_separator) = record.split_at(separator);
        let reference = std::str::from_utf8(&reference_with_separator[1..])
            .map_err(|_| "Git plugin revision probe returned malformed output")?;
        let advertised_reference = reference.strip_suffix("^{}").unwrap_or(reference);
        if oid.len() != 40
            || !oid.iter().all(u8::is_ascii_hexdigit)
            || !references
                .iter()
                .any(|expected| expected == advertised_reference)
        {
            return Err("Git plugin revision probe returned an unexpected reference".into());
        }
        let oid = std::str::from_utf8(oid)
            .map_err(|_| "Git plugin revision probe returned malformed output")?
            .to_ascii_lowercase();
        if records.insert(reference.to_string(), oid).is_some() {
            return Err("Git plugin revision probe returned a duplicate reference".into());
        }
    }
    let selected = references
        .iter()
        .filter(|reference| records.contains_key(*reference))
        .collect::<Vec<_>>();
    if selected.len() != 1 {
        return Err(match revision {
            GitRevision::Ref(reference) if !reference.starts_with("refs/") => {
                "Git plugin short revision is missing or ambiguous".into()
            }
            _ => "Git plugin revision probe did not return exactly one reference".into(),
        });
    }
    let reference = selected[0];
    let raw_oid = records
        .remove(reference)
        .ok_or("Git plugin revision probe returned no object ID")?;
    let peeled_reference = format!("{reference}^{{}}");
    let commit_oid = records
        .remove(&peeled_reference)
        .unwrap_or_else(|| raw_oid.clone());
    if !records.is_empty() {
        return Err("Git plugin revision probe returned an unexpected reference".into());
    }
    let fetch_revision = match revision {
        GitRevision::DefaultBranch => {
            if reference != "HEAD" {
                return Err("Git plugin default revision probe did not return HEAD".into());
            }
            GitRevision::DefaultBranch
        }
        GitRevision::Ref(_) => GitRevision::Ref(reference.clone()),
        GitRevision::Commit(_) => {
            return Err("immutable Git commits do not require a revision probe".into());
        }
    };
    Ok(PlannedGitRevision {
        fetch_revision,
        raw_oid,
        commit_oid,
    })
}

fn resolve_git_source(
    remote: &OsStr,
    source_key: &str,
    source_revision: GitSourceRevision<'_>,
    subdir: Option<&Path>,
    cache_root: &Path,
    runner: &dyn GitRunner,
) -> Result<ResolvedGitSource, String> {
    let (revision, expected_revision) = match source_revision {
        GitSourceRevision::Unplanned(revision) => (revision, None),
        GitSourceRevision::Planned(planned) => (&planned.fetch_revision, Some(planned)),
    };
    let subdir_text = subdir.map(path_to_git_string).transpose()?;
    let subdir_key = sha256_text(subdir_text.as_deref().unwrap_or("."));
    let source_root = cache_root.join(GIT_CACHE_VERSION).join(source_key);
    fs::create_dir_all(&source_root)
        .map_err(|error| format!("could not create Git plugin cache: {error}"))?;

    if let GitRevision::Commit(oid) = revision {
        let destination = git_cache_destination(&source_root, oid, &subdir_key);
        if let Ok(root) =
            validate_git_cache_entry(&destination, source_key, oid, &subdir_key, subdir)
        {
            return Ok(ResolvedGitSource {
                root,
                revision: ResolvedGitRevision {
                    raw_oid: oid.clone(),
                    commit_oid: oid.clone(),
                },
            });
        }
    }

    if let Some(planned) = expected_revision
        && matches!(
            &planned.fetch_revision,
            GitRevision::Ref(_) | GitRevision::DefaultBranch
        )
    {
        let oid = &planned.commit_oid;
        let destination = git_cache_destination(&source_root, oid, &subdir_key);
        if let Ok(root) =
            validate_git_cache_entry(&destination, source_key, oid, &subdir_key, subdir)
        {
            return Ok(ResolvedGitSource {
                root,
                revision: ResolvedGitRevision {
                    raw_oid: planned.raw_oid.clone(),
                    commit_oid: oid.clone(),
                },
            });
        }
    }

    let remote_config = Some(
        remote
            .to_str()
            .ok_or("plugin Git URL must be valid Unicode")?,
    );
    let staging_guard = StagingDirectory::create(&source_root, ".staging-", "Git plugin")?;
    let staging = staging_guard.path();
    let hooks = staging.join("hooks");
    let attributes = staging.join("attributes");
    let git_dir = staging.join("git");
    let repository = staging.join("repo");
    fs::create_dir(&hooks).map_err(|error| error.to_string())?;
    fs::create_dir(&git_dir).map_err(|error| error.to_string())?;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&attributes)
        .map_err(|error| format!("could not create controlled Git attributes file: {error}"))?;
    let git = GitCommandContext {
        runner,
        hooks: &hooks,
        attributes: &attributes,
        remote: remote_config,
    };

    verify_git_effective_url(&git, staging, remote)?;

    git.run(
        "repository initialization",
        &git_dir,
        &[
            OsStr::new("init"),
            OsStr::new("--bare"),
            OsStr::new("--object-format=sha1"),
            OsStr::new("--"),
            OsStr::new("."),
        ],
        MAX_GIT_DIAGNOSTIC_BYTES,
        None,
    )?;
    fs::create_dir_all(git_dir.join("info"))
        .map_err(|error| format!("could not create Git info directory: {error}"))?;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(git_dir.join("info/attributes"))
        .map_err(|error| format!("could not create empty Git info attributes: {error}"))?;
    verify_git_effective_url(&git, &git_dir, remote)?;
    let fetch_revision = match revision {
        GitRevision::Commit(oid) | GitRevision::Ref(oid) => oid.as_str(),
        GitRevision::DefaultBranch => "HEAD",
    };
    let fetch_refspec = format!("{fetch_revision}:{GIT_PRIVATE_FETCH_REF}");
    git.run(
        "fetch",
        &git_dir,
        &[
            OsStr::new("fetch"),
            OsStr::new("--force"),
            OsStr::new("--depth=1"),
            OsStr::new("--no-tags"),
            OsStr::new("--no-recurse-submodules"),
            OsStr::new("--no-write-fetch-head"),
            OsStr::new("--"),
            remote,
            OsStr::new(&fetch_refspec),
        ],
        MAX_GIT_DIAGNOSTIC_BYTES,
        Some(&git_dir.join("objects")),
    )?;
    enforce_git_staging_metadata(&git_dir, remote)?;
    let fetched_raw = git.run(
        "raw object verification",
        &git_dir,
        &[
            OsStr::new("rev-parse"),
            OsStr::new("--verify"),
            OsStr::new("--end-of-options"),
            OsStr::new(GIT_PRIVATE_FETCH_REF),
        ],
        128,
        None,
    )?;
    let fetched_raw =
        parse_git_oid(&fetched_raw).ok_or("Git plugin revision is not an object ID")?;
    if expected_revision.is_some_and(|expected| fetched_raw != expected.raw_oid) {
        return Err("Git plugin revision moved while its generation was being staged".into());
    }
    let private_commit = format!("{GIT_PRIVATE_FETCH_REF}^{{commit}}");
    let fetched = git.run(
        "commit verification",
        &git_dir,
        &[
            OsStr::new("rev-parse"),
            OsStr::new("--verify"),
            OsStr::new("--end-of-options"),
            OsStr::new(&private_commit),
        ],
        128,
        None,
    )?;
    let fetched = parse_git_oid(&fetched).ok_or("Git plugin revision is not a commit")?;
    if expected_revision.is_some_and(|expected| fetched != expected.commit_oid) {
        return Err("Git plugin revision moved while its generation was being staged".into());
    }
    if let GitRevision::Commit(expected) = revision
        && fetched != *expected
    {
        return Err("Git plugin fetch returned a different commit".into());
    }
    enforce_git_object_store_limit(&git_dir.join("objects"))?;

    let destination = git_cache_destination(&source_root, &fetched, &subdir_key);
    if let Ok(root) =
        validate_git_cache_entry(&destination, source_key, &fetched, &subdir_key, subdir)
    {
        return Ok(ResolvedGitSource {
            root,
            revision: ResolvedGitRevision {
                raw_oid: fetched_raw,
                commit_oid: fetched,
            },
        });
    }

    let oid = OsStr::new(&fetched);
    let mut tree_args = vec![
        OsStr::new("ls-tree"),
        OsStr::new("-r"),
        OsStr::new("-l"),
        OsStr::new("-z"),
        oid,
    ];
    if let Some(path) = subdir_text.as_deref() {
        tree_args.extend([OsStr::new("--"), OsStr::new(path)]);
    }
    let tree = git.run(
        "tree inspection",
        &git_dir,
        &tree_args,
        MAX_GIT_TREE_BYTES,
        None,
    )?;
    validate_git_tree(&tree)?;

    let mut archive_args = vec![OsStr::new("archive"), OsStr::new("--format=tar"), oid];
    if let Some(path) = subdir_text.as_deref() {
        archive_args.extend([OsStr::new("--"), OsStr::new(path)]);
    }
    fs::create_dir(&repository).map_err(|error| error.to_string())?;
    git.archive("archive", &git_dir, &archive_args, &repository)?;
    let candidate = select_git_package_root(&repository, subdir)?;
    load_plugin(&candidate).map_err(|error| {
        format!(
            "invalid Git plugin package at {}: {error}",
            candidate.display()
        )
    })?;
    enforce_git_staging_metadata(&git_dir, remote)?;

    fs::remove_dir_all(&git_dir).map_err(|error| error.to_string())?;
    fs::remove_dir_all(&hooks).map_err(|error| error.to_string())?;
    fs::remove_file(&attributes).map_err(|error| error.to_string())?;
    write_git_cache_marker(staging, source_key, &fetched, &subdir_key)?;
    match fs::rename(staging, &destination) {
        Ok(()) => {}
        Err(_)
            if validate_git_cache_entry(
                &destination,
                source_key,
                &fetched,
                &subdir_key,
                subdir,
            )
            .is_ok() => {}
        Err(error) => return Err(format!("could not publish Git plugin cache: {error}")),
    }
    let root = validate_git_cache_entry(&destination, source_key, &fetched, &subdir_key, subdir)?;
    Ok(ResolvedGitSource {
        root,
        revision: ResolvedGitRevision {
            raw_oid: fetched_raw,
            commit_oid: fetched,
        },
    })
}

fn verify_git_effective_url(
    git: &GitCommandContext<'_>,
    cwd: &Path,
    remote: &OsStr,
) -> Result<(), String> {
    let expected = remote
        .to_str()
        .ok_or("plugin Git URL must be valid Unicode")?;
    let output = git.run(
        "URL verification",
        cwd,
        &[
            OsStr::new("ls-remote"),
            OsStr::new("--get-url"),
            OsStr::new("--"),
            remote,
        ],
        MAX_GIT_DIAGNOSTIC_BYTES,
        None,
    )?;
    let effective = output.strip_suffix(b"\n").unwrap_or(&output);
    let effective = effective.strip_suffix(b"\r").unwrap_or(effective);
    if effective != expected.as_bytes() {
        return Err("plugin Git URL is rewritten by Git configuration".into());
    }
    Ok(())
}

fn parse_git_oid(output: &[u8]) -> Option<String> {
    let value = std::str::from_utf8(output).ok()?.trim();
    (value.len() == 40 && value.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| value.to_ascii_lowercase())
}

fn path_to_git_string(path: &Path) -> Result<String, String> {
    path.components()
        .map(|component| match component {
            Component::Normal(value) => value
                .to_str()
                .map(str::to_owned)
                .ok_or_else(|| "plugin Git subdir must be valid Unicode".to_string()),
            _ => Err("plugin Git subdir must be a contained relative path".into()),
        })
        .collect::<Result<Vec<_>, _>>()
        .map(|components| components.join("/"))
}

fn validate_git_tree(output: &[u8]) -> Result<(), String> {
    let mut count = 0usize;
    let mut total = 0u64;
    for record in output
        .split(|byte| *byte == 0)
        .filter(|record| !record.is_empty())
    {
        count += 1;
        if count > MAX_ARCHIVE_ENTRIES {
            return Err("Git plugin contains too many entries".into());
        }
        let tab = record
            .iter()
            .position(|byte| *byte == b'\t')
            .ok_or("invalid Git tree response")?;
        let metadata =
            std::str::from_utf8(&record[..tab]).map_err(|_| "invalid Git tree response")?;
        let fields = metadata.split_whitespace().collect::<Vec<_>>();
        if fields.len() != 4 {
            return Err("invalid Git tree response".into());
        }
        if fields[0] == "120000" {
            return Err("Git plugin must not contain symbolic links".into());
        }
        if fields[0] == "160000" || fields[1] == "commit" {
            return Err("Git plugin must not contain submodules".into());
        }
        if fields[1] != "blob" {
            return Err("Git plugin contains an unsupported object".into());
        }
        let size = fields[3]
            .parse::<u64>()
            .map_err(|_| "invalid Git object size")?;
        total = total
            .checked_add(size)
            .ok_or("Git plugin object size overflow")?;
        if size > MAX_FILE_BYTES || total > MAX_EXPANDED_BYTES {
            return Err("Git plugin exceeds object size limits".into());
        }
    }
    Ok(())
}

fn git_object_store_size(objects: &Path) -> io::Result<u64> {
    git_object_store_size_with_limit(objects, MAX_GIT_OBJECT_ENTRIES)
}

fn git_object_store_size_with_limit(objects: &Path, entry_limit: usize) -> io::Result<u64> {
    if !fs::symlink_metadata(objects)?.file_type().is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Git object store is not a directory",
        ));
    }
    let mut pending = vec![objects.to_path_buf()];
    let mut entries = 0usize;
    let mut bytes = 0u64;
    while let Some(directory) = pending.pop() {
        let contents = fs::read_dir(&directory)?;
        for entry in contents {
            let entry = entry?;
            entries += 1;
            if entries > entry_limit {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Git object store contains too many entries",
                ));
            }
            let metadata = fs::symlink_metadata(entry.path())?;
            if metadata.file_type().is_dir() {
                pending.push(entry.path());
            } else if metadata.file_type().is_file() {
                bytes = bytes.checked_add(metadata.len()).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "Git object store size overflow")
                })?;
                if bytes > MAX_EXPANDED_BYTES {
                    return Ok(bytes);
                }
            } else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Git object store contains an unsupported entry",
                ));
            }
        }
    }
    Ok(bytes)
}

fn enforce_git_object_store_limit(objects: &Path) -> Result<(), String> {
    let bytes =
        git_object_store_size(objects).map_err(|_| "could not inspect Git plugin object store")?;
    if bytes > MAX_EXPANDED_BYTES {
        return Err("Git plugin object store exceeds its size limit".into());
    }
    Ok(())
}

fn git_cache_destination(source_root: &Path, oid: &str, subdir_key: &str) -> PathBuf {
    source_root.join(format!("{oid}-{subdir_key}"))
}

fn git_cache_marker(source_key: &str, oid: &str, subdir_key: &str) -> String {
    format!("{GIT_CACHE_VERSION}\n{source_key}\n{oid}\n{subdir_key}\n")
}

fn write_git_cache_marker(
    directory: &Path,
    source_key: &str,
    oid: &str,
    subdir_key: &str,
) -> Result<(), String> {
    let mut marker = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(directory.join("complete"))
        .map_err(|error| format!("could not create Git plugin cache marker: {error}"))?;
    marker
        .write_all(git_cache_marker(source_key, oid, subdir_key).as_bytes())
        .and_then(|()| marker.sync_all())
        .map_err(|error| format!("could not write Git plugin cache marker: {error}"))
}

fn validate_git_cache_entry(
    directory: &Path,
    source_key: &str,
    oid: &str,
    subdir_key: &str,
    subdir: Option<&Path>,
) -> Result<PathBuf, String> {
    let metadata = fs::symlink_metadata(directory)
        .map_err(|_| "Git plugin cache entry is missing".to_string())?;
    if !metadata.file_type().is_dir() {
        return Err("Git plugin cache entry is not a directory".into());
    }
    let entries = fs::read_dir(directory)
        .map_err(|_| "could not inspect Git plugin cache entry")?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "could not inspect Git plugin cache entry")?;
    if entries.len() != 2
        || !entries.iter().any(|entry| entry.file_name() == "repo")
        || !entries.iter().any(|entry| entry.file_name() == "complete")
    {
        return Err("Git plugin cache entry contains unexpected files".into());
    }
    let repository_path = directory.join("repo");
    let repository = fs::symlink_metadata(&repository_path)
        .map_err(|_| "Git plugin cache repository is missing".to_string())?;
    if !repository.file_type().is_dir() {
        return Err("Git plugin cache repository is not a directory".into());
    }
    let marker_path = directory.join("complete");
    if !fs::symlink_metadata(&marker_path).is_ok_and(|metadata| metadata.file_type().is_file()) {
        return Err("Git plugin cache entry is incomplete".into());
    }
    let expected = git_cache_marker(source_key, oid, subdir_key);
    let mut marker = Vec::new();
    File::open(marker_path)
        .and_then(|file| {
            file.take(expected.len() as u64 + 1)
                .read_to_end(&mut marker)
        })
        .map_err(|_| "could not read Git plugin cache marker")?;
    if marker != expected.as_bytes() {
        return Err("Git plugin cache entry is incomplete".into());
    }
    let root = select_git_package_root(&repository_path, subdir)?;
    load_plugin(&root).map_err(|error| format!("invalid cached Git plugin package: {error}"))?;
    Ok(root)
}

fn select_git_package_root(repository: &Path, subdir: Option<&Path>) -> Result<PathBuf, String> {
    let canonical_repository = fs::canonicalize(repository)
        .map_err(|error| format!("could not resolve Git plugin cache: {error}"))?;
    let selected = subdir.map_or_else(|| repository.to_path_buf(), |path| repository.join(path));
    let selected = fs::canonicalize(&selected)
        .map_err(|error| format!("could not resolve Git plugin subdir: {error}"))?;
    if !fs::metadata(&selected).is_ok_and(|metadata| metadata.is_dir())
        || !selected.starts_with(&canonical_repository)
    {
        return Err("plugin Git subdir escapes the repository".into());
    }
    Ok(selected)
}

fn resolve_archive(
    value: &str,
    expected_digest: &str,
    subdir: Option<&Path>,
    cache_root: &Path,
) -> Result<PathBuf, String> {
    let url = Url::parse(value).map_err(|error| format!("invalid plugin archive URL: {error}"))?;
    validate_download_url(&url)?;
    let expected = parse_sha256(expected_digest)?;
    let subdir = subdir.map(validate_relative_path).transpose()?;
    let digest = expected_digest.to_ascii_lowercase();
    fs::create_dir_all(cache_root).map_err(|error| {
        format!(
            "could not create plugin cache {}: {error}",
            cache_root.display()
        )
    })?;
    let bytes = cached_archive_bytes(
        &url,
        &expected,
        &cache_root.join("archive-blobs").join(&digest),
    )?;
    let destination = cache_root.join(&digest);
    match fs::symlink_metadata(&destination) {
        Ok(metadata) if metadata.file_type().is_dir() => {
            verify_cached_archive(&destination, &bytes)?;
            return select_package_root(&destination, subdir.as_deref());
        }
        Ok(_) => {
            return Err(format!(
                "plugin archive cache entry is not a real directory: {}",
                destination.display()
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(format!("could not inspect plugin archive cache: {error}"));
        }
    }
    publish_cached_directory(&destination, "plugin archive", |staging| {
        extract_archive(&bytes, staging)?;
        let candidate = select_package_root(staging, subdir.as_deref())?;
        load_plugin(&candidate).map_err(|error| {
            format!(
                "invalid plugin archive package at {}: {error}",
                candidate.display()
            )
        })?;
        Ok(())
    })?;
    verify_cached_archive(&destination, &bytes)?;
    select_package_root(&destination, subdir.as_deref())
}

fn cached_archive_bytes(url: &Url, expected: &[u8; 32], blob: &Path) -> Result<Vec<u8>, String> {
    let bytes = match fs::symlink_metadata(blob) {
        Ok(metadata) if metadata.file_type().is_file() && metadata.len() <= MAX_DOWNLOAD_BYTES => {
            fs::read(blob).map_err(|error| {
                format!(
                    "could not read cached plugin archive {}: {error}",
                    blob.display()
                )
            })?
        }
        Ok(_) => {
            return Err(format!(
                "cached plugin archive is not a bounded regular file: {}",
                blob.display()
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let bytes = download(url)?;
            verify_archive_digest(url, expected, &bytes)?;
            publish_cached_file(blob, &bytes, "plugin archive blob")?;
            return cached_archive_bytes(url, expected, blob);
        }
        Err(error) => {
            return Err(format!(
                "could not inspect cached plugin archive {}: {error}",
                blob.display()
            ));
        }
    };
    verify_archive_digest(url, expected, &bytes)?;
    Ok(bytes)
}

fn verify_archive_digest(url: &Url, expected: &[u8; 32], bytes: &[u8]) -> Result<(), String> {
    let actual = Sha256::digest(bytes);
    if actual.as_slice() != expected {
        return Err(format!("SHA-256 mismatch for plugin archive {url}"));
    }
    Ok(())
}

fn publish_cached_file(destination: &Path, bytes: &[u8], context: &str) -> Result<(), String> {
    let parent = destination
        .parent()
        .ok_or_else(|| format!("{context} cache path has no parent"))?;
    fs::create_dir_all(parent).map_err(|error| {
        format!(
            "could not create {context} cache {}: {error}",
            parent.display()
        )
    })?;
    let mut random = [0u8; 8];
    getrandom::fill(&mut random).map_err(|error| error.to_string())?;
    let staging = parent.join(format!(
        ".{}-{:x}.tmp",
        std::process::id(),
        u64::from_le_bytes(random)
    ));
    fs::write(&staging, bytes)
        .map_err(|error| format!("could not write {context} staging file: {error}"))?;
    let result = match fs::rename(&staging, destination) {
        Ok(()) => Ok(()),
        Err(_) if fs::metadata(destination).is_ok_and(|metadata| metadata.is_file()) => Ok(()),
        Err(error) => Err(format!("could not publish {context}: {error}")),
    };
    let _ = fs::remove_file(staging);
    result
}

fn verify_cached_archive(destination: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = destination
        .parent()
        .ok_or_else(|| "plugin archive cache path has no parent".to_string())?;
    let staging_guard =
        StagingDirectory::create(parent, ".verify-", "plugin archive verification")?;
    let staging = staging_guard.path();
    extract_archive(bytes, staging).and_then(|()| {
        let expected = read_directory_inventory(staging)?;
        let actual = read_directory_inventory(destination)?;
        if actual == expected {
            Ok(())
        } else {
            Err(format!(
                "cached plugin archive does not match its SHA-256 source: {}",
                destination.display()
            ))
        }
    })
}

fn read_directory_inventory(root: &Path) -> Result<BTreeMap<PathBuf, CachedEntry>, String> {
    let mut inventory = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    let mut bytes_read = 0_u64;
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory)
            .map_err(|error| format!("could not read plugin archive cache: {error}"))?
        {
            let entry =
                entry.map_err(|error| format!("could not read plugin archive entry: {error}"))?;
            if inventory.len() >= MAX_ARCHIVE_ENTRIES {
                return Err("plugin archive cache exceeds entry limit".into());
            }
            let path = entry.path();
            let relative = path
                .strip_prefix(root)
                .map_err(|_| "plugin archive entry escaped its root".to_string())?
                .to_path_buf();
            let metadata = fs::symlink_metadata(&path)
                .map_err(|error| format!("could not inspect plugin archive entry: {error}"))?;
            if metadata.file_type().is_symlink() {
                return Err(format!(
                    "plugin archive cache contains a symlink: {}",
                    path.display()
                ));
            }
            if metadata.is_dir() {
                inventory.insert(relative, CachedEntry::Directory);
                pending.push(path);
            } else if metadata.is_file() && metadata.len() <= MAX_FILE_BYTES {
                bytes_read = bytes_read
                    .checked_add(metadata.len())
                    .filter(|total| *total <= MAX_EXPANDED_BYTES)
                    .ok_or_else(|| {
                        "plugin archive cache exceeds expanded size limit".to_string()
                    })?;
                let bytes = fs::read(&path)
                    .map_err(|error| format!("could not read plugin archive entry: {error}"))?;
                inventory.insert(relative, CachedEntry::File(bytes));
            } else {
                return Err(format!(
                    "plugin archive cache contains an invalid entry: {}",
                    path.display()
                ));
            }
        }
    }
    Ok(inventory)
}

fn validate_download_url(url: &Url) -> Result<(), String> {
    if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
        return Err("plugin archive URL must not contain credentials or a fragment".into());
    }
    let loopback = match url.host() {
        Some(Host::Domain(host)) => host == "localhost",
        Some(Host::Ipv4(address)) => address.is_loopback(),
        Some(Host::Ipv6(address)) => address.is_loopback(),
        None => false,
    };
    if url.scheme() != "https" && !(url.scheme() == "http" && loopback) {
        return Err("plugin archive URL must use HTTPS (or loopback HTTP)".into());
    }
    Ok(())
}

fn parse_sha256(value: &str) -> Result<[u8; 32], String> {
    if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("plugin archive sha256 must contain exactly 64 hexadecimal characters".into());
    }
    let mut digest = [0u8; 32];
    for (index, pair) in value.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        let text = std::str::from_utf8(pair)
            .map_err(|error| format!("could not parse plugin archive sha256: {error}"))?;
        digest[index] = u8::from_str_radix(text, 16)
            .map_err(|error| format!("could not parse plugin archive sha256: {error}"))?;
    }
    Ok(digest)
}

fn download(url: &Url) -> Result<Vec<u8>, String> {
    let allow_loopback_http = url.scheme() == "http";
    let client = reqwest::blocking::Client::builder()
        // Verify the SHA-256 of the original archive bytes.
        .no_gzip()
        .connect_timeout(Duration::from_secs(20))
        .timeout(Duration::from_secs(120))
        .redirect(reqwest::redirect::Policy::custom(move |attempt| {
            if attempt.previous().len() >= 10 {
                return attempt.error("too many plugin archive redirects");
            }
            let target = attempt.url();
            if validate_download_url(target).is_ok()
                && (target.scheme() == "https" || allow_loopback_http)
            {
                attempt.follow()
            } else {
                attempt.error("plugin archive redirect is not secure")
            }
        }))
        .build()
        .map_err(|error| format!("could not create plugin HTTP client: {error}"))?;
    let response = client
        .get(url.clone())
        .send()
        .and_then(reqwest::blocking::Response::error_for_status)
        .map_err(|error| format!("could not download plugin archive {url}: {error}"))?;
    if response
        .content_length()
        .is_some_and(|length| length > MAX_DOWNLOAD_BYTES)
    {
        return Err("plugin archive exceeds the 64 MiB download limit".into());
    }
    let mut bytes = Vec::new();
    response
        .take(MAX_DOWNLOAD_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("could not read plugin archive: {error}"))?;
    if bytes.len() as u64 > MAX_DOWNLOAD_BYTES {
        return Err("plugin archive exceeds the 64 MiB download limit".into());
    }
    Ok(bytes)
}

fn extract_archive(bytes: &[u8], destination: &Path) -> Result<(), String> {
    if bytes.starts_with(b"PK\x03\x04") {
        extract_zip(bytes, destination)
    } else if bytes.starts_with(&[0x1f, 0x8b]) {
        extract_tar(
            LimitedReader {
                inner: GzDecoder::new(Cursor::new(bytes)),
                remaining: MAX_TAR_STREAM_BYTES,
            },
            destination,
        )
    } else {
        extract_tar(
            LimitedReader {
                inner: Cursor::new(bytes),
                remaining: MAX_TAR_STREAM_BYTES,
            },
            destination,
        )
    }
}

fn extract_zip(bytes: &[u8], destination: &Path) -> Result<(), String> {
    let mut archive = zip::ZipArchive::new(Cursor::new(bytes))
        .map_err(|error| format!("invalid ZIP plugin archive: {error}"))?;
    if archive.len() > MAX_ARCHIVE_ENTRIES {
        return Err("plugin archive contains too many entries".into());
    }
    let mut paths = BTreeSet::new();
    let mut expanded = 0u64;
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index).map_err(|error| error.to_string())?;
        let name = entry
            .name()
            .map_err(|error| format!("invalid ZIP entry name: {error}"))?;
        let path = validate_archive_path(Path::new(name.as_ref()))?;
        if !paths.insert(path.clone()) {
            return Err(format!("duplicate plugin archive path {}", path.display()));
        }
        let output = destination.join(&path);
        let mode = entry.unix_mode().unwrap_or(0);
        let file_type = mode & 0o170000;
        if entry.is_dir() {
            fs::create_dir_all(&output).map_err(|error| error.to_string())?;
        } else if file_type == 0 || file_type == 0o100000 {
            expanded = expanded
                .checked_add(entry.size())
                .ok_or("plugin archive expanded size overflow")?;
            if entry.size() > MAX_FILE_BYTES || expanded > MAX_EXPANDED_BYTES {
                return Err("plugin archive exceeds expanded size limits".into());
            }
            let size = entry.size();
            write_entry(&mut entry, &output, size)?;
        } else {
            return Err(format!("unsupported ZIP entry type at {}", path.display()));
        }
    }
    Ok(())
}

fn extract_tar(reader: impl Read, destination: &Path) -> Result<(), String> {
    let mut archive = tar::Archive::new(reader);
    let mut paths = BTreeSet::new();
    let mut count = 0usize;
    let mut expanded = 0u64;
    for entry in archive
        .entries()
        .map_err(|error| format!("invalid tar archive: {error}"))?
    {
        let mut entry = entry.map_err(|error| format!("invalid tar entry: {error}"))?;
        count += 1;
        if count > MAX_ARCHIVE_ENTRIES {
            return Err("plugin archive contains too many entries".into());
        }
        let kind = entry.header().entry_type();
        if kind == tar::EntryType::XGlobalHeader {
            if entry.size() > MAX_FILE_BYTES {
                return Err("plugin archive metadata exceeds size limits".into());
            }
            continue;
        }
        let path = validate_archive_path(&entry.path().map_err(|error| error.to_string())?)?;
        if !paths.insert(path.clone()) {
            return Err(format!("duplicate plugin archive path {}", path.display()));
        }
        let output = destination.join(&path);
        if kind.is_dir() {
            fs::create_dir_all(&output).map_err(|error| error.to_string())?;
        } else if kind.is_file() {
            let size = entry.size();
            expanded = expanded
                .checked_add(size)
                .ok_or("plugin archive expanded size overflow")?;
            if size > MAX_FILE_BYTES || expanded > MAX_EXPANDED_BYTES {
                return Err("plugin archive exceeds expanded size limits".into());
            }
            write_entry(&mut entry, &output, size)?;
        } else {
            return Err(format!("unsupported tar entry type at {}", path.display()));
        }
    }
    Ok(())
}

fn validate_archive_path(path: &Path) -> Result<PathBuf, String> {
    if path.as_os_str().is_empty() || path.to_string_lossy().contains('\\') {
        return Err("plugin archive contains an invalid path".into());
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(value) => normalized.push(value),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(format!(
                    "plugin archive path escapes extraction root: {}",
                    path.display()
                ));
            }
        }
    }
    if normalized.as_os_str().is_empty() {
        return Err("plugin archive contains an empty path".into());
    }
    Ok(normalized)
}

fn validate_relative_path(path: &Path) -> Result<PathBuf, String> {
    validate_archive_path(path)
}

fn write_entry(reader: &mut impl Read, output: &Path, declared_size: u64) -> Result<(), String> {
    if declared_size > MAX_FILE_BYTES {
        return Err(format!("invalid extracted size for {}", output.display()));
    }
    if let Some(parent) = output.parent() {
        fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    }
    let mut bytes = Vec::with_capacity(declared_size as usize);
    reader
        .take(MAX_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("could not extract {}: {error}", output.display()))?;
    if bytes.len() as u64 != declared_size || bytes.len() as u64 > MAX_FILE_BYTES {
        return Err(format!("invalid extracted size for {}", output.display()));
    }
    fs::create_new(output, &bytes).map_err(|error| {
        format!(
            "could not create extracted file {}: {error}",
            output.display()
        )
    })
}

fn select_package_root(extraction: &Path, subdir: Option<&Path>) -> Result<PathBuf, String> {
    let base =
        if fs::metadata(extraction.join("plugin.json")).is_ok_and(|metadata| metadata.is_file()) {
            extraction.to_path_buf()
        } else {
            let entries = fs::read_dir(extraction)
                .map_err(|error| format!("could not inspect extracted plugin: {error}"))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| error.to_string())?;
            if entries.len() != 1
                || !fs::metadata(entries[0].path()).is_ok_and(|metadata| metadata.is_dir())
            {
                return Err(
                    "plugin archive must contain plugin.json or one top-level directory".into(),
                );
            }
            entries[0].path()
        };
    let selected = subdir.map_or(base.clone(), |subdir| base.join(subdir));
    let canonical_base = fs::canonicalize(extraction).map_err(|error| error.to_string())?;
    let selected = fs::canonicalize(&selected).map_err(|error| {
        format!(
            "could not resolve plugin archive package {}: {error}",
            selected.display()
        )
    })?;
    if !fs::metadata(&selected).is_ok_and(|metadata| metadata.is_dir())
        || !selected.starts_with(&canonical_base)
    {
        return Err("plugin archive subdir escapes the extracted package".into());
    }
    Ok(selected)
}

#[cfg(test)]
pub(crate) use test_support::make_tree_writable_for_test;

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod test_support {
    use super::*;

    pub(crate) fn make_tree_writable_for_test(root: &Path) {
        make_tree_writable(root);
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
    use std::net::TcpListener;
    use std::thread;

    use super::*;
    use std::fs::{self, File};

    fn resolve_git_local(
        repository: &Path,
        rev: &str,
        subdir: Option<&Path>,
        cache_root: &Path,
        runner: &dyn GitRunner,
    ) -> Result<PathBuf, String> {
        resolve_git_local_revision(
            repository,
            validate_git_revision(rev)?,
            subdir,
            cache_root,
            runner,
        )
    }

    fn resolve_git_local_revision(
        repository: &Path,
        revision: GitRevision,
        subdir: Option<&Path>,
        cache_root: &Path,
        runner: &dyn GitRunner,
    ) -> Result<PathBuf, String> {
        let repository = fs::canonicalize(repository)
            .map_err(|error| format!("could not resolve test Git repository: {error}"))?;
        let subdir = subdir
            .map(|path| {
                path.to_str()
                    .ok_or_else(|| "plugin Git subdir must be valid Unicode".to_string())
                    .and_then(validate_git_subdir)
            })
            .transpose()?;
        let source_key = sha256_text(&repository.to_string_lossy());
        resolve_git_source(
            repository.as_os_str(),
            &source_key,
            GitSourceRevision::Unplanned(&revision),
            subdir.as_deref(),
            cache_root,
            &LocalGitRunner { inner: runner },
        )
        .map(|resolved| resolved.root)
    }

    // Adapt only the external Git transport for local repository fixtures. The
    // resolver and its HTTPS-only command construction remain production code.
    struct LocalGitRunner<'a> {
        inner: &'a dyn GitRunner,
    }

    impl LocalGitRunner<'_> {
        fn args(args: &[OsString]) -> Vec<OsString> {
            args.iter()
                .map(|arg| {
                    if arg == "protocol.file.allow=never" {
                        OsString::from("protocol.file.allow=always")
                    } else {
                        arg.clone()
                    }
                })
                .collect()
        }
    }

    impl GitRunner for LocalGitRunner<'_> {
        fn run(&self, request: GitRunRequest<'_>) -> Result<Vec<u8>, GitFailure> {
            let args = Self::args(request.args);
            self.inner.run(GitRunRequest {
                args: &args,
                ..request
            })
        }

        fn archive(
            &self,
            request: GitRunRequest<'_>,
            destination: &Path,
        ) -> Result<(), GitFailure> {
            let args = Self::args(request.args);
            self.inner.archive(
                GitRunRequest {
                    args: &args,
                    ..request
                },
                destination,
            )
        }
    }

    // Route the fixture HTTPS remote to a real local Git subprocess only at
    // the transport boundary. URL validation and --get-url still run normally.
    struct RepositoryGitRunner {
        repository: PathBuf,
    }

    impl GitRunner for RepositoryGitRunner {
        fn run(&self, request: GitRunRequest<'_>) -> Result<Vec<u8>, GitFailure> {
            let mut args = LocalGitRunner::args(request.args);
            if !args.iter().any(|arg| arg == "--get-url") {
                for arg in &mut args {
                    if arg == "https://plugins.example/repository.git" {
                        *arg = self.repository.as_os_str().to_owned();
                    }
                }
            }
            SystemGitRunner::default().run(GitRunRequest {
                args: &args,
                ..request
            })
        }

        fn archive(
            &self,
            request: GitRunRequest<'_>,
            destination: &Path,
        ) -> Result<(), GitFailure> {
            SystemGitRunner::default().archive(request, destination)
        }
    }

    const MANIFEST: &str = r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/plugin.schema.json","name":"test-plugin"}"#;

    fn sha256_hex(bytes: &[u8]) -> String {
        Sha256::digest(bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    fn serve_once(body: Vec<u8>) -> (String, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let handle = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 1024];
            let _ = stream.read(&mut request).unwrap();
            let encoding = if body.starts_with(&[0x1f, 0x8b]) {
                "Content-Encoding: gzip\r\n"
            } else {
                ""
            };
            write!(
                stream,
                "HTTP/1.1 200 OK\r\n{encoding}Content-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .unwrap();
            stream.write_all(&body).unwrap();
        });
        (format!("http://{address}/plugin.tar"), handle)
    }

    struct TestRepository {
        directory: tempfile::TempDir,
    }

    impl TestRepository {
        fn new() -> Self {
            let directory = tempfile::tempdir().unwrap();
            let repository = Self { directory };
            repository.git(&["init", "--quiet"]);
            repository.git(&["config", "user.name", "Kit Test"]);
            repository.git(&["config", "user.email", "kit@example.invalid"]);
            repository
        }

        fn path(&self) -> &Path {
            self.directory.path()
        }

        fn command(&self, args: &[&str]) -> Command {
            let hooks = self.path().join(".test-hooks");
            fs::create_dir_all(&hooks).unwrap();
            let mut command = Command::new("git");
            command
                .arg("-c")
                .arg(format!("core.hooksPath={}", hooks.display()))
                .args(args)
                .current_dir(self.path())
                .env("GIT_TERMINAL_PROMPT", "0");
            command
        }

        fn git(&self, args: &[&str]) -> String {
            let output = self.command(args).output().unwrap();
            assert!(
                output.status.success(),
                "git {args:?} failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap().trim().to_owned()
        }

        fn git_input(&self, args: &[&str], input: &[u8]) -> String {
            let mut command = self.command(args);
            command
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            let mut child = command.spawn().unwrap();
            child.stdin.take().unwrap().write_all(input).unwrap();
            let output = child.wait_with_output().unwrap();
            assert!(
                output.status.success(),
                "git {args:?} failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap().trim().to_owned()
        }

        fn commit_file(&self, path: &str, body: &[u8], message: &str) -> String {
            let path = self.path().join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, body).unwrap();
            self.git(&["add", "--all"]);
            self.git(&["commit", "--quiet", "-m", message]);
            self.git(&["rev-parse", "HEAD"])
        }
    }

    #[derive(Default)]
    struct TimeoutRunner;

    struct OutputLimitRunner;

    struct RewrittenUrlRunner;

    impl GitRunner for TimeoutRunner {
        fn run(&self, _request: GitRunRequest<'_>) -> Result<Vec<u8>, GitFailure> {
            Err(GitFailure::Timeout)
        }

        fn archive(
            &self,
            _request: GitRunRequest<'_>,
            _destination: &Path,
        ) -> Result<(), GitFailure> {
            Err(GitFailure::Timeout)
        }
    }

    impl GitRunner for OutputLimitRunner {
        fn run(&self, _request: GitRunRequest<'_>) -> Result<Vec<u8>, GitFailure> {
            Err(GitFailure::OutputLimit)
        }

        fn archive(
            &self,
            _request: GitRunRequest<'_>,
            _destination: &Path,
        ) -> Result<(), GitFailure> {
            Err(GitFailure::OutputLimit)
        }
    }

    impl GitRunner for RewrittenUrlRunner {
        fn run(&self, _request: GitRunRequest<'_>) -> Result<Vec<u8>, GitFailure> {
            Ok(b"https://rewritten.example/repository.git\n".to_vec())
        }

        fn archive(
            &self,
            _request: GitRunRequest<'_>,
            _destination: &Path,
        ) -> Result<(), GitFailure> {
            Err(GitFailure::Unavailable(io::ErrorKind::Unsupported))
        }
    }

    #[test]
    fn parses_plugin_sources_with_unknown_fields() {
        let path: PluginConfig = toml::from_str("source = 'path'\npath = './plugin'").unwrap();
        assert!(matches!(path, PluginConfig::Path { .. }));
        let archive: PluginConfig = toml::from_str(&format!(
            "source = 'archive'\nurl = 'https://example.com/plugin.zip'\nsha256 = '{}'",
            "ab".repeat(32)
        ))
        .unwrap();
        assert!(matches!(archive, PluginConfig::Archive { .. }));
        let git: PluginConfig = toml::from_str(
            "source = 'git'\nurl = 'https://plugins.example/repository.git'\nrev = 'v1'\nsubdir = 'plugins/example'",
        )
        .unwrap();
        assert!(matches!(git, PluginConfig::Git { rev: Some(_), .. }));
        let git_default: PluginConfig =
            toml::from_str("source = 'git'\nurl = 'https://plugins.example/repository.git'")
                .unwrap();
        assert!(matches!(git_default, PluginConfig::Git { rev: None, .. }));
        assert!(matches!(
            toml::from_str::<PluginConfig>("source = 'path'\npath = '.'\nfuture_option = true"),
            Ok(PluginConfig::Path { .. })
        ));
    }

    #[test]
    fn snapshot_reader_preserves_file_identity_and_rejects_directories() {
        let package = tempfile::tempdir().unwrap();
        let source = package.path().join("SKILL.md");
        fs::write(&source, "safe").unwrap();
        let before = super::fs::symlink_metadata(&source).unwrap();
        let mut file = open_snapshot_file(package.path(), &source).unwrap();
        assert!(same_file(&before, &file.metadata().unwrap()));
        let mut contents = String::new();
        file.read_to_string(&mut contents).unwrap();
        assert_eq!(contents, "safe");

        let replacement = package.path().join("replacement");
        fs::write(&replacement, "safe").unwrap();
        fs::remove_file(&source).unwrap();
        fs::rename(&replacement, &source).unwrap();
        assert!(!same_file(
            &before,
            &super::fs::symlink_metadata(&source).unwrap()
        ));
        let directory = package.path().join("directory");
        fs::create_dir(&directory).unwrap();
        assert!(open_snapshot_file(package.path(), &directory).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn snapshot_reader_rejects_root_and_leaf_symlinks() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let package = directory.path().join("package");
        fs::create_dir(&package).unwrap();
        fs::write(package.join("SKILL.md"), "safe").unwrap();
        let root_link = directory.path().join("root-link");
        symlink(&package, &root_link).unwrap();
        assert!(open_snapshot_file(&root_link, &root_link.join("SKILL.md")).is_err());
        let leaf_link = package.join("leaf-link");
        symlink(package.join("SKILL.md"), &leaf_link).unwrap();
        assert!(open_snapshot_file(&package, &leaf_link).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn intermediate_directory_symlink_mutation_is_rejected() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let package = directory.path().join("plugin");
        let original = package.join("skills/live-skill");
        fs::create_dir_all(&original).unwrap();
        fs::write(original.join("SKILL.md"), "safe").unwrap();
        let canonical_package = package.canonicalize().unwrap();
        let source = canonical_package.join("skills/live-skill/SKILL.md");
        assert!(
            source
                .canonicalize()
                .unwrap()
                .starts_with(&canonical_package)
        );

        let moved = package.join("skills-original");
        fs::rename(package.join("skills"), &moved).unwrap();
        let outside = directory.path().join("outside/live-skill");
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("SKILL.md"), "outside").unwrap();
        symlink(outside.parent().unwrap(), package.join("skills")).unwrap();

        let error = open_snapshot_file(&canonical_package, &source).unwrap_err();
        assert!(error.contains("without following links"));
    }

    #[cfg(unix)]
    #[test]
    fn local_tree_fingerprint_hashes_symlink_without_following_it() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("plugin.json"), MANIFEST).unwrap();
        symlink("missing", directory.path().join("link")).unwrap();

        let first = local_plugin_tree_fingerprint(directory.path()).unwrap();
        assert_eq!(
            first,
            local_plugin_tree_fingerprint(directory.path()).unwrap()
        );

        fs::remove_file(directory.path().join("link")).unwrap();
        symlink(".", directory.path().join("link")).unwrap();
        assert_ne!(
            first,
            local_plugin_tree_fingerprint(directory.path()).unwrap()
        );
    }

    #[cfg(unix)]
    #[test]
    fn local_path_stat_signature_reuses_stable_snapshot_and_invalidates_racy_or_changed_trees() {
        use std::os::unix::fs::MetadataExt;

        let directory = tempfile::tempdir().unwrap();
        let package = directory.path().join("plugin");
        fs::create_dir(&package).unwrap();
        let manifest = package.join("plugin.json");
        fs::write(&manifest, MANIFEST).unwrap();

        let (fingerprint, stat_signature) =
            local_plugin_tree_fingerprint_with_stat(&package).unwrap();
        let stat_signature =
            stat_signature.expect("fresh local tree should produce stat signature");

        // Derive cutoffs directly from the fixture's observed timestamps so the
        // test never races wall-clock pauses.
        let meta = std::fs::symlink_metadata(&manifest).unwrap();
        let modified = meta.modified().unwrap();
        let ctime = std::time::UNIX_EPOCH
            + Duration::new(
                u64::try_from(meta.ctime()).unwrap(),
                u32::try_from(meta.ctime_nsec()).unwrap(),
            );
        let latest_timestamp = modified.max(ctime);

        // Cutoff equal to the fixture's modification time is racily clean and falls back.
        assert_eq!(
            local_plugin_tree_stat_signature(&package, Some(modified)).unwrap(),
            None
        );

        // Cutoff strictly after both mtime and ctime reproduces the exact same signature.
        let stable_cutoff = latest_timestamp + Duration::from_secs(1);
        assert_eq!(
            local_plugin_tree_stat_signature(&package, Some(stable_cutoff)).unwrap(),
            Some(stat_signature)
        );

        // Verify source_plan_with_cached_revisions_at reuses the cached fingerprint
        // within the cache TTL, expires after MAX_LOCAL_PLUGIN_STAT_CACHE_AGE, and
        // invalidates on tree changes.
        let mut configs = BTreeMap::new();
        configs.insert(
            "local".to_string(),
            PluginConfig::Path {
                path: package.clone(),
            },
        );
        let canonical_root = resolve_path(&package, directory.path()).unwrap();
        let snapshot_time = stable_cutoff + Duration::from_secs(2);
        let mut cached_stats = BTreeMap::new();
        cached_stats.insert(
            canonical_root.clone(),
            CachedPathStat {
                stat_signature,
                tree_fingerprint: fingerprint,
                computed_at: snapshot_time,
            },
        );
        let reused = source_plan_with_cached_revisions_at(
            &configs,
            directory.path(),
            directory.path(),
            &SystemGitRunner::default(),
            None,
            Some(&cached_stats),
            false,
            BTreeSet::new(),
            snapshot_time + Duration::from_secs(5),
        )
        .unwrap();
        assert_eq!(reused.path_sources["local"].tree_fingerprint, fingerprint);
        assert_eq!(
            reused.path_stats[&canonical_root].computed_at,
            snapshot_time
        );

        // Once the cached stat entry exceeds MAX_LOCAL_PLUGIN_STAT_CACHE_AGE,
        // polling forces a full content verification and refreshes computed_at.
        let expired_now = snapshot_time + MAX_LOCAL_PLUGIN_STAT_CACHE_AGE + Duration::from_secs(1);
        let refreshed = source_plan_with_cached_revisions_at(
            &configs,
            directory.path(),
            directory.path(),
            &SystemGitRunner::default(),
            None,
            Some(&cached_stats),
            false,
            BTreeSet::new(),
            expired_now,
        )
        .unwrap();
        assert_eq!(
            refreshed.path_sources["local"].tree_fingerprint,
            fingerprint
        );
        assert_eq!(
            refreshed.path_stats[&canonical_root].computed_at,
            expired_now
        );

        // Adding a file changes the stat signature and triggers fresh content hashing.
        let extra = package.join("extra.txt");
        fs::write(&extra, "hello").unwrap();
        let added_sig = local_plugin_tree_stat_signature(&package, None).unwrap();
        assert_ne!(added_sig, Some(stat_signature));
        let updated = source_plan_with_cached_revisions_at(
            &configs,
            directory.path(),
            directory.path(),
            &SystemGitRunner::default(),
            None,
            Some(&cached_stats),
            false,
            BTreeSet::new(),
            snapshot_time + Duration::from_secs(5),
        )
        .unwrap();
        assert_ne!(updated.path_sources["local"].tree_fingerprint, fingerprint);

        // Removing the added file changes the stat signature again (late miss path).
        fs::remove_file(&extra).unwrap();
        assert_ne!(
            local_plugin_tree_stat_signature(&package, None).unwrap(),
            added_sig
        );
    }

    #[test]
    fn path_source_plan_verification_rejects_tree_changes() {
        let directory = tempfile::tempdir().unwrap();
        let package = directory.path().join("plugin");
        fs::create_dir(&package).unwrap();
        fs::write(package.join("plugin.json"), MANIFEST).unwrap();
        let mut configs = BTreeMap::new();
        configs.insert(
            "local".to_string(),
            PluginConfig::Path {
                path: package.clone(),
            },
        );
        let plan = source_plan(
            &configs,
            directory.path(),
            directory.path(),
            &SystemGitRunner::default(),
        )
        .unwrap();

        fs::write(package.join("plugin.json"), "changed").unwrap();

        let error = plan
            .verify_path_fingerprints(&configs, directory.path())
            .unwrap_err();
        assert_eq!(error, "plugin path for \"local\" changed during staging");
    }

    #[cfg(unix)]
    #[test]
    fn path_source_plan_verification_rejects_nested_symlink_retargeting() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let package = directory.path().join("plugin");
        fs::create_dir(&package).unwrap();
        fs::write(package.join("plugin.json"), MANIFEST).unwrap();
        symlink("first", package.join("link")).unwrap();
        let mut configs = BTreeMap::new();
        configs.insert(
            "local".to_string(),
            PluginConfig::Path {
                path: package.clone(),
            },
        );
        let plan = source_plan(
            &configs,
            directory.path(),
            directory.path(),
            &SystemGitRunner::default(),
        )
        .unwrap();

        fs::remove_file(package.join("link")).unwrap();
        symlink("second", package.join("link")).unwrap();

        let error = plan
            .verify_path_fingerprints(&configs, directory.path())
            .unwrap_err();
        assert_eq!(error, "plugin path for \"local\" changed during staging");
    }

    #[cfg(unix)]
    #[test]
    fn path_source_plan_verification_rejects_root_symlink_retargeting() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let first = directory.path().join("first");
        let second = directory.path().join("second");
        fs::create_dir(&first).unwrap();
        fs::create_dir(&second).unwrap();
        fs::write(first.join("plugin.json"), MANIFEST).unwrap();
        fs::write(second.join("plugin.json"), MANIFEST).unwrap();
        let configured = directory.path().join("current");
        symlink(&first, &configured).unwrap();
        let mut configs = BTreeMap::new();
        configs.insert(
            "local".to_string(),
            PluginConfig::Path {
                path: configured.clone(),
            },
        );
        let plan = source_plan(
            &configs,
            directory.path(),
            directory.path(),
            &SystemGitRunner::default(),
        )
        .unwrap();

        fs::remove_file(&configured).unwrap();
        symlink(&second, &configured).unwrap();

        let error = plan
            .verify_path_fingerprints(&configs, directory.path())
            .unwrap_err();
        assert_eq!(error, "plugin path for \"local\" changed during staging");
    }

    #[tokio::test]
    async fn poisoned_unpublished_skill_generation_is_rebuilt() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let package = directory.path().join("plugin");
        let skill = package.join("skills/live-skill");
        fs::create_dir_all(&skill).unwrap();
        fs::write(package.join("plugin.json"), MANIFEST).unwrap();
        fs::write(
            skill.join("SKILL.md"),
            "---\nname: live-skill\ndescription: Live skill.\n---\nbody\n",
        )
        .unwrap();
        fs::write(
            &config,
            format!(
                "[plugins.live]\nsource = 'path'\npath = '{}'\n",
                package.display()
            ),
        )
        .unwrap();
        let runtime = PluginRuntime::new(
            config,
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            directory.path().join("data"),
            ResolvedPlugins::default(),
        );
        let staged = runtime.stage().await.unwrap();
        let generation = staged.resolved.package_roots[0]
            .parent()
            .expect("snapshot package has a generation root");
        let cached_skill = staged.resolved.skill_directories[0].join("SKILL.md");
        assert!(fs::write(&cached_skill, "blocked mutation").is_err());
        make_tree_writable(generation);
        fs::write(&cached_skill, "poisoned").unwrap();

        let rebuilt = runtime.stage().await.unwrap();
        assert_eq!(rebuilt.resolved.skills[0].body, "body");
        assert!(!rebuilt.resolved.skills[0].body.contains("poisoned"));
        assert!(runtime.snapshot().skill_directories.is_empty());
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn uncapturable_plugins_fall_back_per_plugin() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let skilled = directory.path().join("skilled");
        let served = directory.path().join("served");
        let skill = skilled.join("skills/skilled");
        fs::create_dir_all(&skill).unwrap();
        fs::write(
            skill.join("SKILL.md"),
            "---\nname: skilled\ndescription: Skill.\n---\nbody\n",
        )
        .unwrap();
        fs::write(
            skilled.join("plugin.json"),
            MANIFEST.replace("test-plugin", "skilled"),
        )
        .unwrap();
        fs::create_dir_all(&served).unwrap();
        fs::write(
            served.join("manifest.json"),
            MANIFEST.replace("test-plugin", "served"),
        )
        .unwrap();
        std::os::unix::fs::symlink("manifest.json", served.join("plugin.json")).unwrap();
        fs::write(
            served.join("mcp.json"),
            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/mcp.schema.json","mcpServers":{"served":{"type":"streamable-http","url":"https://example.com/mcp"}}}"#,
        )
        .unwrap();
        fs::write(
            &config,
            format!(
                "[plugins.served]\nsource = 'path'\npath = '{}'\n\
                 [plugins.skilled]\nsource = 'path'\npath = '{}'\n",
                served.display(),
                skilled.display()
            ),
        )
        .unwrap();
        let runtime = PluginRuntime::load(
            config,
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            directory.path().join("data"),
        )
        .await
        .unwrap();
        assert_eq!(runtime.snapshot().mcp_plugins.len(), 1);
        assert_eq!(runtime.snapshot().skills.len(), 1);

        fs::rename(skilled.join("plugin.json"), skilled.join("manifest.json")).unwrap();
        std::os::unix::fs::symlink("manifest.json", skilled.join("plugin.json")).unwrap();
        let staged = runtime.stage().await.unwrap();
        assert_eq!(staged.resolved.mcp_plugins.len(), 1);
        assert_eq!(staged.resolved.skills.len(), 1);
        assert_eq!(staged.resolved.skills[0].name, "skilled");
    }

    #[tokio::test]
    async fn load_and_refresh_unload_unavailable_plugins() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let write_plugin = |root: &Path, name: &str| {
            let skill = root.join("skills").join(name);
            fs::create_dir_all(&skill).unwrap();
            fs::write(
                root.join("plugin.json"),
                MANIFEST.replace("test-plugin", name),
            )
            .unwrap();
            fs::write(
                root.join("mcp.json"),
                format!(
                    r#"{{"$schema":"https://agent-plugins.org/schemas/1.0.0/mcp.schema.json","mcpServers":{{"{name}":{{"type":"streamable-http","url":"https://example.com/mcp"}}}}}}"#
                ),
            )
            .unwrap();
            fs::write(
                skill.join("SKILL.md"),
                format!("---\nname: {name}\ndescription: Skill.\n---\nbody\n"),
            )
            .unwrap();
        };
        let live = directory.path().join("live");
        let missing = directory.path().join("missing");
        let broken = directory.path().join("broken");
        write_plugin(&live, "live");
        write_plugin(&broken, "broken");
        fs::write(broken.join("plugin.json"), "{").unwrap();
        fs::write(
            &config,
            format!(
                "[plugins.broken]\nsource = 'path'\npath = '{}'\n\
                 [plugins.live]\nsource = 'path'\npath = '{}'\n\
                 [plugins.missing]\nsource = 'path'\npath = '{}'\n",
                broken.display(),
                live.display(),
                missing.display()
            ),
        )
        .unwrap();

        let runtime = PluginRuntime::load(
            config,
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            directory.path().join("data"),
        )
        .await
        .unwrap();
        assert_eq!(runtime.snapshot().package_roots.len(), 1);
        let refreshed = runtime.stage().await.unwrap();
        assert_eq!(refreshed.resolved.package_roots.len(), 1);

        write_plugin(&missing, "missing");
        write_plugin(&broken, "broken");
        let staged = runtime.stage_for_poll().await.unwrap();
        assert_eq!(staged.resolved.package_roots.len(), 3);
        runtime.publish(staged);

        let contents = |runtime: &PluginRuntime| {
            let snapshot = runtime.snapshot();
            let skills = snapshot
                .skills
                .iter()
                .map(|skill| skill.name.clone())
                .collect::<BTreeSet<_>>();
            let servers = snapshot
                .mcp_plugins
                .iter()
                .map(|plugin| plugin.alias.clone())
                .collect::<BTreeSet<_>>();
            assert_eq!(skills, servers);
            skills.into_iter().collect::<Vec<_>>()
        };
        assert_eq!(contents(&runtime), ["broken", "live", "missing"]);

        let moved = directory.path().join("moved");
        fs::rename(&missing, &moved).unwrap();
        runtime.publish(runtime.stage().await.unwrap());
        assert_eq!(contents(&runtime), ["broken", "live"]);

        fs::create_dir(&missing).unwrap();
        runtime.publish(runtime.stage().await.unwrap());
        assert_eq!(contents(&runtime), ["broken", "live"]);

        fs::remove_dir(&missing).unwrap();
        fs::rename(&moved, &missing).unwrap();
        runtime.publish(runtime.stage_for_poll().await.unwrap());
        assert_eq!(contents(&runtime), ["broken", "live", "missing"]);

        fs::write(broken.join("plugin.json"), "{").unwrap();
        runtime.publish(runtime.stage_for_poll().await.unwrap());
        assert_eq!(contents(&runtime), ["broken", "live", "missing"]);
        let generation = runtime.snapshot().package_roots.clone();
        runtime.publish(runtime.stage().await.unwrap());
        assert_eq!(contents(&runtime), ["broken", "live", "missing"]);
        assert_eq!(runtime.snapshot().package_roots, generation);

        let snapshot = runtime.snapshot();
        let index = snapshot
            .package_aliases
            .iter()
            .position(|alias| alias == "broken")
            .unwrap();
        let cached = snapshot.package_roots[index].clone();
        make_tree_writable(&cached);
        fs::remove_file(cached.join("plugin.json")).unwrap();
        runtime.publish(runtime.stage().await.unwrap());
        assert_eq!(contents(&runtime), ["live", "missing"]);

        write_plugin(&broken, "broken");
        runtime.publish(runtime.stage().await.unwrap());
        assert_eq!(contents(&runtime), ["broken", "live", "missing"]);
    }

    #[tokio::test]
    async fn published_plugin_keeps_manifest_name_over_new_duplicate() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let write_plugin = |root: &Path| {
            let skill = root.join("skills/shared");
            fs::create_dir_all(&skill).unwrap();
            fs::write(
                root.join("plugin.json"),
                MANIFEST.replace("test-plugin", "shared"),
            )
            .unwrap();
            fs::write(
                skill.join("SKILL.md"),
                "---\nname: shared\ndescription: Skill.\n---\nbody\n",
            )
            .unwrap();
        };
        let existing = directory.path().join("existing");
        let added = directory.path().join("added");
        write_plugin(&existing);
        fs::write(
            &config,
            format!(
                "[plugins.a-new]\nsource = 'path'\npath = '{}'\n\
                 [plugins.z-existing]\nsource = 'path'\npath = '{}'\n",
                added.display(),
                existing.display()
            ),
        )
        .unwrap();
        let runtime = PluginRuntime::load(
            config,
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            directory.path().join("data"),
        )
        .await
        .unwrap();
        let published = runtime.snapshot().package_roots.clone();
        assert_eq!(published.len(), 1);

        write_plugin(&added);
        let staged = runtime.stage_for_poll().await.unwrap();
        assert_eq!(staged.resolved.package_roots, published);
    }

    #[tokio::test]
    async fn resolve_time_skip_is_retried_without_source_changes() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let package = directory.path().join("plugin");
        let skill = package.join("skills/served");
        fs::create_dir_all(&skill).unwrap();
        fs::write(package.join("plugin.json"), MANIFEST).unwrap();
        fs::write(
            package.join("mcp.json"),
            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/mcp.schema.json","mcpServers":{"live":{"type":"streamable-http","url":"https://example.com/mcp"}}}"#,
        )
        .unwrap();
        fs::write(
            skill.join("SKILL.md"),
            "---\nname: served\ndescription: Skill.\n---\nbody\n",
        )
        .unwrap();
        fs::write(
            &config,
            format!(
                "[plugins.served]\nsource = 'path'\npath = '{}'\n",
                package.display()
            ),
        )
        .unwrap();
        let data = directory.path().join("data");
        fs::write(&data, "blocks the plugin data directory").unwrap();

        let runtime = PluginRuntime::load(
            config,
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            data.clone(),
        )
        .await
        .unwrap();
        assert!(runtime.snapshot().mcp_plugins.is_empty());

        fs::remove_file(&data).unwrap();
        let staged = runtime.stage_for_poll().await.unwrap();
        assert_eq!(staged.resolved.mcp_plugins.len(), 1);
    }

    #[tokio::test]
    async fn nonconforming_skill_is_skipped_without_failing_plugin() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let package = directory.path().join("plugin");
        let valid = package.join("skills/live-skill");
        let invalid = package.join("skills/broken-skill");
        fs::create_dir_all(&valid).unwrap();
        fs::create_dir_all(&invalid).unwrap();
        fs::write(package.join("plugin.json"), MANIFEST).unwrap();
        fs::write(
            valid.join("SKILL.md"),
            "---\nname: live-skill\ndescription: Live skill.\n---\nbody\n",
        )
        .unwrap();
        fs::write(
            invalid.join("SKILL.md"),
            "---\nname: other-name\ndescription: Mismatched.\n---\nbody\n",
        )
        .unwrap();
        fs::write(
            &config,
            format!(
                "[plugins.live]\nsource = 'path'\npath = '{}'\n",
                package.display()
            ),
        )
        .unwrap();
        let runtime = PluginRuntime::new(
            config,
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            directory.path().join("data"),
            ResolvedPlugins::default(),
        );

        let staged = runtime.stage().await.unwrap();

        assert_eq!(staged.resolved.skills.len(), 1);
        assert_eq!(staged.resolved.skills[0].body, "body");
        assert_eq!(staged.resolved.skill_directories.len(), 1);
        assert!(staged.resolved.skill_directories[0].ends_with("skills/live-skill"));
    }

    #[tokio::test]
    async fn workspace_runtime_resolves_relative_plugins_independently() {
        let launch = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        for (root, body) in [
            (launch.path(), "launch skill"),
            (workspace.path(), "workspace skill"),
        ] {
            let package = root.join("plugin");
            let skill = package.join("skills/local");
            fs::create_dir_all(&skill).unwrap();
            fs::write(package.join("plugin.json"), MANIFEST).unwrap();
            fs::write(
                skill.join("SKILL.md"),
                format!("---\nname: local\ndescription: Local skill.\n---\n{body}\n"),
            )
            .unwrap();
        }
        let config = launch.path().join("config.toml");
        fs::write(
            &config,
            "[plugins.local]\nsource = 'path'\npath = 'plugin'\n",
        )
        .unwrap();
        let base = PluginRuntime::load(
            config,
            launch.path().to_path_buf(),
            launch.path().join("cache"),
            launch.path().join("data"),
        )
        .await
        .unwrap();
        let selected = base.for_workspace(workspace.path()).await.unwrap();
        assert_eq!(base.snapshot().skills[0].body.trim(), "launch skill");
        assert_eq!(selected.snapshot().skills[0].body.trim(), "workspace skill");
        assert_ne!(
            base.snapshot().package_roots,
            selected.snapshot().package_roots
        );
        fs::write(
            workspace.path().join("plugin/skills/local/SKILL.md"),
            "---\nname: local\ndescription: Local skill.\n---\nupdated workspace skill\n",
        )
        .unwrap();
        let staged = selected.stage().await.unwrap();
        selected.publish(staged);
        assert_eq!(
            selected.snapshot().skills[0].body.trim(),
            "updated workspace skill"
        );
        assert_eq!(base.snapshot().skills[0].body.trim(), "launch skill");
    }

    #[tokio::test]
    async fn live_runtime_stages_add_remove_and_retains_last_valid_generation() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let package = directory.path().join("plugin");
        let skill = package.join("skills/live-skill");
        fs::create_dir_all(&skill).unwrap();
        fs::write(package.join("plugin.json"), MANIFEST).unwrap();
        fs::write(
            skill.join("SKILL.md"),
            "---\nname: live-skill\ndescription: Live skill.\n---\nbody\n",
        )
        .unwrap();
        fs::write(&config, "").unwrap();
        let runtime = PluginRuntime::load(
            config.clone(),
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            directory.path().join("data"),
        )
        .await
        .unwrap();
        let mcp = crate::tools::mcp::connect_dynamic(
            None::<&Path>,
            runtime.clone(),
            false,
            crate::tools::mcp::CredentialStorage::Memory,
        )
        .await
        .unwrap();
        assert!(runtime.snapshot().package_roots.is_empty());

        fs::write(
            &config,
            format!(
                "[plugins.live]\nsource = 'path'\npath = '{}'\n",
                package.display()
            ),
        )
        .unwrap();
        mcp.refresh().await.unwrap();
        assert_eq!(runtime.snapshot().package_roots.len(), 1);
        assert_eq!(runtime.snapshot().skill_directories.len(), 1);
        let first_skill = runtime.snapshot().skill_directories[0].join("SKILL.md");
        assert!(fs::read_to_string(&first_skill).unwrap().contains("body"));

        fs::write(package.join("plugin.json"), "{").unwrap();
        fs::write(
            skill.join("SKILL.md"),
            "---\nname: live-skill\ndescription: Changed skill.\n---\nchanged body\n",
        )
        .unwrap();
        mcp.refresh().await.unwrap();
        let cached_skill =
            fs::read_to_string(runtime.snapshot().skill_directories[0].join("SKILL.md")).unwrap();
        assert!(cached_skill.contains("body"));
        assert!(!cached_skill.contains("changed body"));

        fs::write(package.join("plugin.json"), MANIFEST).unwrap();
        mcp.refresh().await.unwrap();
        assert_ne!(
            runtime.snapshot().skill_directories[0].join("SKILL.md"),
            first_skill
        );
        assert!(
            fs::read_to_string(runtime.snapshot().skill_directories[0].join("SKILL.md"))
                .unwrap()
                .contains("changed body")
        );

        fs::write(&config, "[plugins.live\n").unwrap();
        let error = mcp.refresh().await.unwrap_err();
        assert!(error.contains("invalid plugin config"));
        assert_eq!(runtime.snapshot().package_roots.len(), 1);

        fs::write(&config, "").unwrap();
        mcp.refresh().await.unwrap();
        assert!(runtime.snapshot().package_roots.is_empty());
        assert!(runtime.snapshot().skill_directories.is_empty());
    }

    #[tokio::test]
    async fn unchanged_path_reuses_published_generation_and_edits_refresh_it() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let package = directory.path().join("plugin");
        let skill = package.join("skills/live-skill");
        fs::create_dir_all(&skill).unwrap();
        fs::write(package.join("plugin.json"), MANIFEST).unwrap();
        fs::write(
            skill.join("SKILL.md"),
            "---\nname: live-skill\ndescription: Live skill.\n---\nfirst\n",
        )
        .unwrap();
        fs::write(
            &config,
            format!(
                "[plugins.live]\nsource = 'path'\npath = '{}'\n",
                package.display()
            ),
        )
        .unwrap();
        let runtime = PluginRuntime::load(
            config,
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            directory.path().join("data"),
        )
        .await
        .unwrap();
        let published = runtime.snapshot();
        let unchanged = runtime.stage().await.unwrap();
        assert!(Arc::ptr_eq(&published, &unchanged.resolved));

        fs::write(
            skill.join("SKILL.md"),
            "---\nname: live-skill\ndescription: Live skill.\n---\nsecond\n",
        )
        .unwrap();
        let changed = runtime.stage().await.unwrap();
        assert!(!Arc::ptr_eq(&published, &changed.resolved));
        assert_eq!(changed.resolved.skills[0].body, "second");
        runtime.publish(changed);
        let republished = runtime.snapshot();
        let unchanged_again = runtime.stage().await.unwrap();
        assert!(Arc::ptr_eq(&republished, &unchanged_again.resolved));
    }

    #[tokio::test]
    async fn unchanged_archive_reuses_published_generation() {
        let bytes = tar_with_file("plugin/plugin.json", MANIFEST.as_bytes());
        let digest = sha256_hex(&bytes);
        let (url, server) = serve_once(bytes);
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        fs::write(
            &config,
            format!("[plugins.archive]\nsource = 'archive'\nurl = '{url}'\nsha256 = '{digest}'\n"),
        )
        .unwrap();
        let runtime = PluginRuntime::load(
            config,
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            directory.path().join("data"),
        )
        .await
        .unwrap();
        server.join().unwrap();
        let published = runtime.snapshot();
        let unchanged = runtime.stage().await.unwrap();
        assert!(Arc::ptr_eq(&published, &unchanged.resolved));
    }

    #[tokio::test]
    async fn full_commit_runtime_reuses_cached_and_published_content() {
        let repository = TestRepository::new();
        repository.commit_file("plugin.json", MANIFEST.as_bytes(), "manifest");
        let commit = repository.commit_file(
            "skills/live/SKILL.md",
            b"---\nname: live\ndescription: Live.\n---\nfirst\n",
            "skill",
        );
        let directory = tempfile::tempdir().unwrap();
        let cache = directory.path().join("cache");
        let remote = "https://plugins.example/repository.git";
        // Populate the normal cache from a local repository, then use the real
        // HTTPS-only runtime without injecting a resolver or subprocess runner.
        resolve_git_source(
            repository.path().as_os_str(),
            &sha256_text(remote),
            GitSourceRevision::Unplanned(&GitRevision::Commit(commit.clone())),
            None,
            &cache,
            &LocalGitRunner {
                inner: &SystemGitRunner::default(),
            },
        )
        .unwrap();
        let config = directory.path().join("config.toml");
        fs::write(
            &config,
            format!("[plugins.commit]\nsource = 'git'\nurl = '{remote}'\nrev = '{commit}'\n"),
        )
        .unwrap();
        // No repository remains available to fetch from.
        drop(repository);
        let runtime = PluginRuntime::new(
            config.clone(),
            directory.path().to_path_buf(),
            cache.clone(),
            directory.path().join("data"),
            ResolvedPlugins::default(),
        );
        let staged = runtime.stage().await.unwrap();
        assert_eq!(staged.resolved.skills[0].body, "first");
        runtime.publish(staged);
        let published = runtime.snapshot();
        let unchanged = runtime.stage().await.unwrap();
        assert!(Arc::ptr_eq(&published, &unchanged.resolved));
        assert_eq!(unchanged.resolved.skills[0].body, "first");

        let fresh_runtime = PluginRuntime::new(
            config,
            directory.path().to_path_buf(),
            cache,
            directory.path().join("data"),
            ResolvedPlugins::default(),
        );
        assert_eq!(
            fresh_runtime.stage().await.unwrap().resolved.skills[0].body,
            "first"
        );
    }

    #[tokio::test]
    async fn mutable_default_head_runtime_reuses_and_invalidates_published_skills() {
        assert_mutable_runtime_generations(None).await;
    }

    #[tokio::test]
    async fn mutable_annotated_tag_runtime_reuses_and_invalidates_published_skills() {
        assert_mutable_runtime_generations(Some("refs/tags/stable")).await;
    }

    async fn assert_mutable_runtime_generations(rev: Option<&str>) {
        let repository = TestRepository::new();
        repository.commit_file("plugin.json", MANIFEST.as_bytes(), "manifest");
        repository.commit_file(
            "skills/live/SKILL.md",
            b"---\nname: live\ndescription: Live.\n---\nfirst\n",
            "first skill",
        );
        repository.git(&["branch", "-M", "main"]);
        if rev.is_some() {
            repository.git(&["tag", "-a", "stable", "-m", "first tag"]);
        }
        let runner: Arc<dyn GitRunner + Send> = Arc::new(RepositoryGitRunner {
            repository: repository.path().to_path_buf(),
        });
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let revision = rev
            .map(|rev| format!("rev = '{rev}'\n"))
            .unwrap_or_default();
        fs::write(
            &config,
            format!(
                "[plugins.live]\nsource = 'git'\nurl = 'https://plugins.example/repository.git'\n{revision}"
            ),
        )
        .unwrap();
        let runtime = PluginRuntime::new(
            config.clone(),
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            directory.path().join("data"),
            ResolvedPlugins::default(),
        );

        let first = runtime.stage_with_git_runner(runner.clone()).await.unwrap();
        assert_eq!(first.resolved.skills[0].body, "first");
        let first_fingerprint = first.source_fingerprint.clone();
        runtime.publish(first);
        let published = runtime.snapshot();
        let unchanged = runtime.stage_with_git_runner(runner.clone()).await.unwrap();
        assert!(Arc::ptr_eq(&published, &unchanged.resolved));
        assert_eq!(
            unchanged.source_fingerprint.candidate,
            first_fingerprint.candidate
        );
        assert_eq!(
            unchanged.source_fingerprint.resolved,
            first_fingerprint.resolved
        );
        assert_eq!(unchanged.resolved.skills[0].body, "first");

        repository.commit_file(
            "skills/live/SKILL.md",
            b"---\nname: live\ndescription: Live.\n---\nsecond\n",
            "second skill",
        );
        if rev.is_some() {
            repository.git(&["tag", "-f", "-a", "stable", "-m", "second tag"]);
        }
        // An idle poll works even with an unavailable Git backend. It must
        // retain the last verified revision instead of probing the moved ref.
        let polled = runtime
            .stage_with_policy(Arc::new(TimeoutRunner), false)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&published, &polled.resolved));
        runtime.publish(polled);

        // Local plugin additions/removals remain live alongside remote sources.
        let local = directory.path().join("local");
        fs::create_dir_all(local.join("skills/local")).unwrap();
        fs::write(
            local.join("plugin.json"),
            MANIFEST.replace("test-plugin", "local-plugin"),
        )
        .unwrap();
        fs::write(
            local.join("skills/local/SKILL.md"),
            "---\nname: local\ndescription: Local.\n---\nlocal body\n",
        )
        .unwrap();
        let original_config = fs::read_to_string(&config).unwrap();
        fs::write(
            &config,
            format!(
                "{original_config}\n[plugins.local]\nsource = 'path'\npath = '{}'\n",
                local.display()
            ),
        )
        .unwrap();
        let added = runtime
            .stage_with_policy(runner.clone(), false)
            .await
            .unwrap();
        assert!(
            added
                .resolved
                .skills
                .iter()
                .any(|skill| skill.name == "local")
        );
        assert!(
            added
                .resolved
                .skills
                .iter()
                .any(|skill| skill.body == "first")
        );
        runtime.publish(added);
        fs::write(&config, &original_config).unwrap();
        let removed = runtime
            .stage_with_policy(runner.clone(), false)
            .await
            .unwrap();
        assert_eq!(removed.resolved.skills.len(), 1);
        assert_eq!(removed.resolved.skills[0].body, "first");
        runtime.publish(removed);
        let published = runtime.snapshot();

        // An unreachable remote keeps the last verified generation.
        let offline = runtime
            .stage_with_git_runner(Arc::new(TimeoutRunner))
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&published, &offline.resolved));
        // The config is unchanged: only the remote mutable revision moved.
        let changed = runtime.stage_with_git_runner(runner.clone()).await.unwrap();
        assert_ne!(
            changed.source_fingerprint.candidate,
            first_fingerprint.candidate
        );
        assert_ne!(
            changed.source_fingerprint.resolved,
            first_fingerprint.resolved
        );
        assert!(!Arc::ptr_eq(&published, &changed.resolved));
        assert_eq!(changed.resolved.skills[0].body, "second");
        assert!(Arc::ptr_eq(&published, &runtime.snapshot()));
        assert_eq!(published.skills[0].body, "first");

        let second_fingerprint = changed.source_fingerprint.clone();
        runtime.publish(changed);
        let republished = runtime.snapshot();
        assert!(!Arc::ptr_eq(&published, &republished));
        let unchanged_again = runtime.stage_with_git_runner(runner).await.unwrap();
        assert!(Arc::ptr_eq(&republished, &unchanged_again.resolved));
        assert_eq!(
            unchanged_again.source_fingerprint.candidate,
            second_fingerprint.candidate
        );
        assert_eq!(
            unchanged_again.source_fingerprint.resolved,
            second_fingerprint.resolved
        );
        assert_eq!(unchanged_again.resolved.skills[0].body, "second");
    }

    fn resolve_local_plan(
        repository: &Path,
        plan: &PlannedGitRevision,
        cache: &Path,
        runner: &dyn GitRunner,
    ) -> ResolvedGitSource {
        resolve_git_source(
            repository.as_os_str(),
            &sha256_text(&repository.to_string_lossy()),
            GitSourceRevision::Planned(plan),
            None,
            cache,
            &LocalGitRunner { inner: runner },
        )
        .unwrap()
    }

    fn probe_local_revision(
        repository: &Path,
        revision: &GitRevision,
        cache: &Path,
    ) -> PlannedGitRevision {
        probe_git_revision(
            repository.as_os_str(),
            &sha256_text(&repository.to_string_lossy()),
            revision,
            cache,
            &LocalGitRunner {
                inner: &SystemGitRunner::default(),
            },
        )
        .unwrap()
    }

    #[test]
    fn planned_default_head_reuses_cache_and_refreshes_content_on_movement() {
        let repository = TestRepository::new();
        repository.commit_file("plugin.json", MANIFEST.as_bytes(), "manifest");
        repository.commit_file("version.txt", b"first", "first");
        repository.git(&["branch", "-M", "main"]);
        let cache = tempfile::tempdir().unwrap();
        let plan =
            probe_local_revision(repository.path(), &GitRevision::DefaultBranch, cache.path());
        let first = resolve_local_plan(
            repository.path(),
            &plan,
            cache.path(),
            &SystemGitRunner::default(),
        );
        assert_eq!(fs::read(first.root.join("version.txt")).unwrap(), b"first");
        let unchanged =
            probe_local_revision(repository.path(), &GitRevision::DefaultBranch, cache.path());
        // A valid planned cache entry remains usable if the Git process fails.
        let reused =
            resolve_local_plan(repository.path(), &unchanged, cache.path(), &TimeoutRunner);
        assert_eq!(reused.root, first.root);
        assert_eq!(fs::read(reused.root.join("version.txt")).unwrap(), b"first");

        let second_commit = repository.commit_file("version.txt", b"second", "move head");
        let moved =
            probe_local_revision(repository.path(), &GitRevision::DefaultBranch, cache.path());
        let second = resolve_local_plan(
            repository.path(),
            &moved,
            cache.path(),
            &SystemGitRunner::default(),
        );
        assert_eq!(second.revision.commit_oid, second_commit);
        assert_ne!(second.root, first.root);
        assert_eq!(
            fs::read(second.root.join("version.txt")).unwrap(),
            b"second"
        );
        assert_eq!(fs::read(first.root.join("version.txt")).unwrap(), b"first");
        let reused = resolve_local_plan(repository.path(), &moved, cache.path(), &TimeoutRunner);
        assert_eq!(reused.root, second.root);
    }

    #[test]
    fn planned_annotated_tag_reuses_cached_commit_content() {
        let repository = TestRepository::new();
        let commit = repository.commit_file("plugin.json", MANIFEST.as_bytes(), "manifest");
        repository.git(&["tag", "-a", "stable", "-m", "stable"]);
        let cache = tempfile::tempdir().unwrap();
        let revision = GitRevision::Ref("refs/tags/stable".into());
        let plan = probe_local_revision(repository.path(), &revision, cache.path());
        assert_ne!(plan.raw_oid, commit);
        assert_eq!(plan.commit_oid, commit);
        let first = resolve_local_plan(
            repository.path(),
            &plan,
            cache.path(),
            &SystemGitRunner::default(),
        );
        let unchanged = probe_local_revision(repository.path(), &revision, cache.path());
        let reused =
            resolve_local_plan(repository.path(), &unchanged, cache.path(), &TimeoutRunner);
        assert_eq!(reused.root, first.root);
        assert_eq!(reused.revision.commit_oid, commit);
        assert_eq!(
            fs::read_to_string(reused.root.join("plugin.json")).unwrap(),
            MANIFEST
        );
    }

    #[test]
    fn full_commit_fingerprint_is_stable_without_network() {
        let mut configs = BTreeMap::new();
        configs.insert(
            "commit".to_string(),
            PluginConfig::Git {
                url: "https://plugins.example/repository.git".to_string(),
                rev: Some("ab".repeat(20)),
                subdir: Some("plugin".to_string()),
            },
        );
        let directory = tempfile::tempdir().unwrap();
        let fingerprint = |configs: &BTreeMap<String, PluginConfig>| {
            source_plan(
                configs,
                directory.path(),
                directory.path(),
                &SystemGitRunner::default(),
            )
            .unwrap()
            .candidate_fingerprint
        };
        let first = fingerprint(&configs);
        let second = fingerprint(&configs);
        assert_eq!(first, second);
        if let Some(PluginConfig::Git { rev, .. }) = configs.get_mut("commit") {
            *rev = Some("cd".repeat(20));
        }
        assert_ne!(first, fingerprint(&configs));
    }

    #[test]
    fn mutable_default_head_probe_changes_only_when_remote_oid_changes() {
        let repository = TestRepository::new();
        repository.commit_file("plugin.json", MANIFEST.as_bytes(), "first");
        repository.git(&["branch", "-M", "main"]);
        let cache = tempfile::tempdir().unwrap();
        let source_key = sha256_text(&repository.path().to_string_lossy());
        let first = probe_git_revision(
            repository.path().as_os_str(),
            &source_key,
            &GitRevision::DefaultBranch,
            cache.path(),
            &LocalGitRunner {
                inner: &SystemGitRunner::default(),
            },
        )
        .unwrap();
        let unchanged = probe_git_revision(
            repository.path().as_os_str(),
            &source_key,
            &GitRevision::DefaultBranch,
            cache.path(),
            &LocalGitRunner {
                inner: &SystemGitRunner::default(),
            },
        )
        .unwrap();
        assert_eq!(first, unchanged);
        repository.commit_file("version.txt", b"second", "second");
        let changed = probe_git_revision(
            repository.path().as_os_str(),
            &source_key,
            &GitRevision::DefaultBranch,
            cache.path(),
            &LocalGitRunner {
                inner: &SystemGitRunner::default(),
            },
        )
        .unwrap();
        assert_ne!(first, changed);
    }

    #[test]
    fn short_git_probe_rejects_branch_tag_ambiguity() {
        let branch = "11".repeat(20);
        let tag = "22".repeat(20);
        let output = format!("{branch}\trefs/heads/stable\n{tag}\trefs/tags/stable\n");
        let error = parse_git_probe(
            output.as_bytes(),
            &GitRevision::Ref("stable".into()),
            &["refs/heads/stable".into(), "refs/tags/stable".into()],
        )
        .unwrap_err();
        assert!(error.contains("ambiguous"));
    }

    #[test]
    fn planned_annotated_tag_rejects_movement_before_fetch() {
        let repository = TestRepository::new();
        let first = repository.commit_file("plugin.json", MANIFEST.as_bytes(), "first");
        repository.git(&["tag", "-a", "stable", "-m", "stable", &first]);
        let cache = tempfile::tempdir().unwrap();
        let source_key = sha256_text(&repository.path().to_string_lossy());
        let planned = probe_git_revision(
            repository.path().as_os_str(),
            &source_key,
            &GitRevision::Ref("refs/tags/stable".into()),
            cache.path(),
            &LocalGitRunner {
                inner: &SystemGitRunner::default(),
            },
        )
        .unwrap();
        let second = repository.commit_file("version.txt", b"second", "second");
        repository.git(&["tag", "--force", "stable", &second]);
        let error = resolve_git_source(
            repository.path().as_os_str(),
            &source_key,
            GitSourceRevision::Planned(&planned),
            None,
            cache.path(),
            &LocalGitRunner {
                inner: &SystemGitRunner::default(),
            },
        )
        .unwrap_err();
        assert!(error.contains("moved while"));
    }

    #[test]
    fn validates_aliases_digests_and_paths() {
        assert!(validate_alias("review-tools").is_ok());
        assert!(validate_alias("Bad_Name").is_err());
        assert!(parse_sha256(&"01".repeat(32)).is_ok());
        assert!(parse_sha256("01").is_err());
        assert!(validate_archive_path(Path::new("skills/review/SKILL.md")).is_ok());
        assert!(validate_archive_path(Path::new("../escape")).is_err());
        assert!(validate_archive_path(Path::new("windows\\escape")).is_err());
    }

    #[test]
    fn validates_git_urls_revisions_and_portable_subdirs() {
        assert!(validate_git_url("https://plugins.example/repository.git").is_ok());
        assert!(validate_git_url("https://plugins.example/repository=x.git").is_ok());
        for invalid in [
            "http://plugins.example/repository.git",
            "/repository.git",
            "https://user:secret@plugins.example/repository.git",
            "https://plugins.example/repository.git?token=secret",
            "https://plugins.example/repository.git#main",
        ] {
            let error = validate_git_url(invalid).unwrap_err();
            assert!(!error.contains("secret"));
        }
        assert_eq!(
            validate_git_revision(&"A1".repeat(20)).unwrap(),
            GitRevision::Commit("a1".repeat(20))
        );
        assert_eq!(
            validate_git_revision("v1.2.3").unwrap(),
            GitRevision::Ref("v1.2.3".into())
        );
        assert_eq!(
            validate_git_revision("abc123").unwrap(),
            GitRevision::Ref("abc123".into())
        );
        assert_eq!(
            validate_git_revision("refs/tags/abc123").unwrap(),
            GitRevision::Ref("refs/tags/abc123".into())
        );
        assert_eq!(
            validate_git_revision("HEAD").unwrap(),
            GitRevision::DefaultBranch
        );
        assert_eq!(
            validate_git_revision("main").unwrap(),
            GitRevision::Ref("main".into())
        );
        assert_eq!(
            validate_git_revision("refs/heads/main").unwrap(),
            GitRevision::Ref("refs/heads/main".into())
        );
        assert_eq!(
            validate_git_revision("refs/tags/releases/v1").unwrap(),
            GitRevision::Ref("refs/tags/releases/v1".into())
        );
        for invalid in [
            "+refs/tags/v1:refs/tags/pwned",
            "-v1",
            "v1^{}",
            "v1..v2",
            "refs/tags/.hidden",
            "refs/tags/a.lock",
        ] {
            assert!(
                validate_git_revision(invalid).is_err(),
                "accepted {invalid}"
            );
        }
        let args = hardened_git_args(Path::new("hooks"), Path::new("attributes"), &[]);
        let config = hardened_git_config(Some("https://plugins.example/repository=x.git"));
        assert!(config.contains(&(
            OsString::from("http.https://plugins.example/repository=x.git.sslVerify"),
            OsString::from("true")
        )));
        assert!(config.contains(&(
            OsString::from("http.https://plugins.example/repository=x.git.followRedirects"),
            OsString::from("false")
        )));
        assert!(config.contains(&(OsString::from("core.askPass"), OsString::new())));
        assert!(config.contains(&(
            OsString::from("credential.interactive"),
            OsString::from("false")
        )));
        assert!(args.contains(&OsString::from("core.attributesFile=attributes")));
        assert!(
            !args
                .iter()
                .any(|arg| arg.to_string_lossy().starts_with("credential.helper="))
        );

        assert!(validate_git_subdir("plugins/reviewer").is_ok());
        for invalid in [
            "../escape",
            "./plugin",
            "plugin/./nested",
            "plugin//nested",
            "plugin/nested/",
            "CON/file",
            "COM¹/file",
            "COM²/file",
            "COM³/file",
            "LPT¹/file",
            "LPT²/file",
            "LPT³.txt/file",
            "trailing.",
            "a\\b",
            " :(glob)",
        ] {
            assert!(validate_git_subdir(invalid).is_err(), "accepted {invalid}");
        }
    }

    #[test]
    fn system_git_runner_applies_url_config_with_equals_in_path() {
        let directory = tempfile::tempdir().unwrap();
        let remote = "https://plugins.example/repository=x.git";
        let query = format!("http.{remote}.sslVerify");
        let command_args = [
            OsStr::new("config"),
            OsStr::new("--get"),
            OsStr::new(&query),
        ];
        let args = hardened_git_args(directory.path(), directory.path(), &command_args);
        let config = hardened_git_config(Some(remote));
        let output = SystemGitRunner {
            timeout: Duration::from_secs(5),
        }
        .run(GitRunRequest {
            cwd: directory.path(),
            args: &args,
            config: &config,
            stdout_limit: MAX_GIT_DIAGNOSTIC_BYTES,
            stderr_limit: MAX_GIT_DIAGNOSTIC_BYTES,
            object_store_limit: None,
        })
        .unwrap();

        assert_eq!(String::from_utf8(output).unwrap().trim(), "true");
    }

    #[cfg(unix)]
    #[test]
    fn system_git_runner_disables_configured_askpass_probe() {
        use std::os::unix::fs::PermissionsExt as _;

        let repository = TestRepository::new();
        let marker = repository.path().join("askpass-called");
        let probe = repository.path().join("askpass-probe.sh");
        fs::write(
            &probe,
            format!(
                "#!/bin/sh\nprintf called > '{}'\nprintf 'secret\n'\n",
                marker.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&probe, fs::Permissions::from_mode(0o700)).unwrap();
        repository.git(&["config", "core.askPass", probe.to_str().unwrap()]);

        repository.git_input(
            &["credential", "fill"],
            b"protocol=https\nhost=example.invalid\nusername=kit\n\n",
        );
        assert!(marker.is_file(), "askpass test probe was not executable");
        fs::remove_file(&marker).unwrap();

        let alias = OsString::from(
            "alias.askpass-probe=!printf 'protocol=https\nhost=example.invalid\nusername=kit\n\n' | git credential fill",
        );
        let args = vec![OsString::from("-c"), alias, OsString::from("askpass-probe")];
        let config = hardened_git_config(None);
        let result = SystemGitRunner {
            timeout: Duration::from_secs(5),
        }
        .run(GitRunRequest {
            cwd: repository.path(),
            args: &args,
            config: &config,
            stdout_limit: MAX_GIT_DIAGNOSTIC_BYTES,
            stderr_limit: MAX_GIT_DIAGNOSTIC_BYTES,
            object_store_limit: None,
        });

        assert!(matches!(result, Err(GitFailure::Exit(_))));
        assert!(
            !marker.exists(),
            "configured core.askPass escaped SystemGitRunner controls"
        );
    }

    #[test]
    fn system_git_runner_hard_bounds_pipes_and_fails_closed_on_object_scan() {
        let directory = tempfile::tempdir().unwrap();
        let runner = SystemGitRunner {
            timeout: Duration::from_secs(5),
        };

        let version_args = vec![OsString::from("--version")];
        assert_eq!(
            runner.run(GitRunRequest {
                cwd: directory.path(),
                args: &version_args,
                config: &[],
                stdout_limit: 1,
                stderr_limit: MAX_GIT_DIAGNOSTIC_BYTES,
                object_store_limit: None,
            }),
            Err(GitFailure::OutputLimit)
        );

        let invalid_args = vec![OsString::from("definitely-not-a-git-command")];
        assert_eq!(
            runner.run(GitRunRequest {
                cwd: directory.path(),
                args: &invalid_args,
                config: &[],
                stdout_limit: MAX_GIT_DIAGNOSTIC_BYTES,
                stderr_limit: 1,
                object_store_limit: None,
            }),
            Err(GitFailure::OutputLimit)
        );

        let repository = TestRepository::new();
        repository.commit_file("plugin.json", MANIFEST.as_bytes(), "plugin");
        let archive_destination = tempfile::tempdir().unwrap();
        let archive_args = vec![
            OsString::from("archive"),
            OsString::from("--format=tar"),
            OsString::from("HEAD"),
        ];
        assert_eq!(
            runner.archive(
                GitRunRequest {
                    cwd: repository.path(),
                    args: &archive_args,
                    config: &[],
                    stdout_limit: 64,
                    stderr_limit: MAX_GIT_DIAGNOSTIC_BYTES,
                    object_store_limit: None,
                },
                archive_destination.path(),
            ),
            Err(GitFailure::OutputLimit)
        );

        let counted_objects = directory.path().join("counted-objects");
        fs::create_dir(&counted_objects).unwrap();
        fs::write(counted_objects.join("one"), b"one").unwrap();
        fs::write(counted_objects.join("two"), b"two").unwrap();
        assert_eq!(
            git_object_store_size_with_limit(&counted_objects, 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );

        let missing_objects = directory.path().join("missing-objects");
        assert!(matches!(
            runner.run(GitRunRequest {
                cwd: directory.path(),
                args: &version_args,
                config: &[],
                stdout_limit: MAX_GIT_DIAGNOSTIC_BYTES,
                stderr_limit: MAX_GIT_DIAGNOSTIC_BYTES,
                object_store_limit: Some(&missing_objects),
            }),
            Err(GitFailure::ObjectStoreInspection(io::ErrorKind::NotFound))
        ));
        assert!(fs::read_dir(directory.path()).unwrap().all(|entry| {
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".git-stderr")
        }));
    }

    #[cfg(unix)]
    #[test]
    fn system_git_runner_timeout_terminates_descendants_and_joins_pipes() {
        let directory = tempfile::tempdir().unwrap();
        let pid_file = directory.path().join("descendant.pid");
        let alias = OsString::from(format!(
            "alias.spawn=!sleep 30 & echo $! > {}; wait",
            pid_file.display()
        ));
        let args = vec![OsString::from("-c"), alias, OsString::from("spawn")];
        let runner = SystemGitRunner {
            timeout: Duration::from_millis(300),
        };
        assert_eq!(
            runner.run(GitRunRequest {
                cwd: directory.path(),
                args: &args,
                config: &[],
                stdout_limit: MAX_GIT_DIAGNOSTIC_BYTES,
                stderr_limit: MAX_GIT_DIAGNOSTIC_BYTES,
                object_store_limit: None,
            }),
            Err(GitFailure::Timeout)
        );

        let pid = fs::read_to_string(pid_file)
            .unwrap()
            .trim()
            .parse::<i32>()
            .unwrap();
        let mut exists = true;
        for _ in 0..100 {
            let result = unsafe { libc::kill(pid, 0) };
            exists = result == 0 || io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH);
            if !exists {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert!(!exists, "Git descendant {pid} survived runner cleanup");
    }

    #[cfg(unix)]
    #[test]
    fn system_git_runner_times_out_during_archive_extraction_and_joins_threads() {
        let directory = tempfile::tempdir().unwrap();
        let mut partial_tar = tar_with_file("plugin.json", b"{}");
        partial_tar.truncate(1024);
        let partial_tar_path = directory.path().join("partial.tar");
        fs::write(&partial_tar_path, partial_tar).unwrap();
        let alias = OsString::from(format!(
            "alias.slow=!cat {}; sleep 30",
            partial_tar_path.display()
        ));
        let args = vec![OsString::from("-c"), alias, OsString::from("slow")];
        let destination = tempfile::tempdir().unwrap();
        let runner = SystemGitRunner {
            timeout: Duration::from_millis(300),
        };
        let started = Instant::now();
        assert_eq!(
            runner.archive(
                GitRunRequest {
                    cwd: directory.path(),
                    args: &args,
                    config: &[],
                    stdout_limit: MAX_TAR_STREAM_BYTES,
                    stderr_limit: MAX_GIT_DIAGNOSTIC_BYTES,
                    object_store_limit: None,
                },
                destination.path(),
            ),
            Err(GitFailure::Timeout)
        );
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(
            fs::read(destination.path().join("plugin.json")).unwrap(),
            b"{}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn system_git_runner_fails_closed_when_live_object_store_becomes_invalid() {
        let directory = tempfile::tempdir().unwrap();
        let objects = directory.path().join("objects");
        fs::create_dir(&objects).unwrap();
        let objects_for_thread = objects.clone();
        let invalidator = thread::spawn(move || {
            thread::sleep(Duration::from_millis(150));
            fs::remove_dir_all(&objects_for_thread).unwrap();
            fs::write(objects_for_thread, b"not a directory").unwrap();
        });
        let args = vec![
            OsString::from("-c"),
            OsString::from("alias.wait=!sleep 30"),
            OsString::from("wait"),
        ];
        let runner = SystemGitRunner {
            timeout: Duration::from_secs(5),
        };
        let started = Instant::now();
        let result = runner.run(GitRunRequest {
            cwd: directory.path(),
            args: &args,
            config: &[],
            stdout_limit: MAX_GIT_DIAGNOSTIC_BYTES,
            stderr_limit: MAX_GIT_DIAGNOSTIC_BYTES,
            object_store_limit: Some(&objects),
        });
        invalidator.join().unwrap();
        // Inspection can observe either the replacement file or the race
        // between metadata and read_dir (including the remove/create gap).
        // Every case must stop the live Git process rather than bypass limits.
        assert!(
            matches!(
                result,
                Err(GitFailure::ObjectStoreInspection(
                    io::ErrorKind::InvalidData
                        | io::ErrorKind::NotADirectory
                        | io::ErrorKind::NotFound
                ))
            ),
            "{result:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(4));
    }

    #[test]
    fn rejects_remote_bytes_and_fetch_head_in_non_object_git_metadata() {
        let directory = tempfile::tempdir().unwrap();
        let git_dir = directory.path();
        fs::create_dir(git_dir.join("objects")).unwrap();
        let remote = OsStr::new("https://plugins.example/private.git");
        fs::write(
            git_dir.join("objects/ignored"),
            b"https://plugins.example/private.git",
        )
        .unwrap();
        enforce_git_staging_metadata(git_dir, remote).unwrap();

        fs::write(
            git_dir.join("config-leak"),
            b"https://plugins.example/private.git",
        )
        .unwrap();
        assert!(
            enforce_git_staging_metadata(git_dir, remote)
                .unwrap_err()
                .contains("configured remote")
        );
        fs::remove_file(git_dir.join("config-leak")).unwrap();

        fs::write(git_dir.join("FETCH_HEAD"), b"forbidden").unwrap();
        assert!(
            enforce_git_staging_metadata(git_dir, remote)
                .unwrap_err()
                .contains("FETCH_HEAD")
        );
    }

    #[test]
    fn rejects_rewritten_effective_url_before_network_and_cleans_staging() {
        let cache = tempfile::tempdir().unwrap();
        let remote = "https://plugins.example/repository.git";
        let source_key = sha256_text(remote);
        let error = resolve_git_source(
            OsStr::new(remote),
            &source_key,
            GitSourceRevision::Unplanned(&GitRevision::Commit("01".repeat(20))),
            None,
            cache.path(),
            &RewrittenUrlRunner,
        )
        .unwrap_err();
        assert!(error.contains("rewritten"));
        assert!(
            fs::read_dir(cache.path().join(GIT_CACHE_VERSION).join(source_key))
                .unwrap()
                .all(|entry| !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".staging-"))
        );
    }

    #[test]
    fn staging_guard_removes_current_and_safely_named_stale_directories() {
        let parent = tempfile::tempdir().unwrap();
        let stale = parent.path().join(".staging-0000000000000000");
        let unrelated = parent.path().join(".staging-not-owned");
        fs::create_dir(&stale).unwrap();
        fs::create_dir(&unrelated).unwrap();
        cleanup_stale_staging(parent.path(), ".staging-", Duration::ZERO).unwrap();
        assert!(!stale.exists());
        assert!(unrelated.exists());

        let active_path;
        {
            let staging = StagingDirectory::create(parent.path(), ".staging-", "test").unwrap();
            active_path = staging.path().to_path_buf();
            assert!(active_path.is_dir());
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = fs::metadata(&active_path).unwrap().permissions().mode();
                assert_eq!(mode & 0o777, 0o700);
            }
        }
        assert!(!active_path.exists());
    }

    #[test]
    fn resolves_default_branch_and_main_to_commits() {
        let repository = TestRepository::new();
        let first = repository.commit_file("plugin.json", MANIFEST.as_bytes(), "plugin");
        repository.git(&["branch", "-M", "main"]);
        let cache = tempfile::tempdir().unwrap();

        let default_root = resolve_git_local_revision(
            repository.path(),
            GitRevision::DefaultBranch,
            None,
            cache.path(),
            &SystemGitRunner::default(),
        )
        .unwrap();
        assert!(
            default_root
                .parent()
                .unwrap()
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(&first)
        );

        let second = repository.commit_file("version.txt", b"second", "second");
        let main_root = resolve_git_local(
            repository.path(),
            "main",
            None,
            cache.path(),
            &SystemGitRunner::default(),
        )
        .unwrap();
        assert!(
            main_root
                .parent()
                .unwrap()
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(&second)
        );
        assert_eq!(fs::read(main_root.join("version.txt")).unwrap(), b"second");
    }

    #[test]
    fn resolves_git_commit_and_reuses_it_offline() {
        let repository = TestRepository::new();
        let commit = repository.commit_file("plugin.json", MANIFEST.as_bytes(), "plugin");
        let cache = tempfile::tempdir().unwrap();
        let root = resolve_git_local(
            repository.path(),
            &commit,
            None,
            cache.path(),
            &SystemGitRunner::default(),
        )
        .unwrap();
        assert_eq!(
            fs::read_to_string(root.join("plugin.json")).unwrap(),
            MANIFEST
        );

        // A full commit cache hit does not invoke the now-unavailable runner.
        let root_again = resolve_git_local(
            repository.path(),
            &commit,
            None,
            cache.path(),
            &TimeoutRunner,
        )
        .unwrap();
        assert_eq!(root_again, root);

        fs::write(root.parent().unwrap().join("unexpected"), b"corrupt").unwrap();
        let error = resolve_git_local(
            repository.path(),
            &commit,
            None,
            cache.path(),
            &TimeoutRunner,
        )
        .unwrap_err();
        assert!(error.contains("timed out"));
        assert!(
            fs::read_dir(root.parent().unwrap().parent().unwrap())
                .unwrap()
                .all(|entry| !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".staging-"))
        );
    }

    #[test]
    fn preserves_only_committed_git_attributes() {
        let repository = TestRepository::new();
        repository.commit_file(
            ".gitattributes",
            b"secret.txt export-ignore\n",
            "attributes",
        );
        repository.commit_file("plugin.json", MANIFEST.as_bytes(), "plugin");
        let commit = repository.commit_file("secret.txt", b"secret", "secret");
        let cache = tempfile::tempdir().unwrap();
        let runner = SystemGitRunner::default();
        let root =
            resolve_git_local(repository.path(), &commit, None, cache.path(), &runner).unwrap();
        assert!(root.join(".gitattributes").is_file());
        assert!(!root.join("secret.txt").exists());
    }

    #[test]
    fn resolves_fresh_lightweight_and_annotated_tags() {
        let repository = TestRepository::new();
        let first = repository.commit_file("plugin.json", MANIFEST.as_bytes(), "first");
        repository.git(&["tag", "stable", &first]);
        repository.git(&["tag", "-a", "annotated", "-m", "release", &first]);
        let cache = tempfile::tempdir().unwrap();
        let first_root = resolve_git_local(
            repository.path(),
            "stable",
            None,
            cache.path(),
            &SystemGitRunner::default(),
        )
        .unwrap();
        resolve_git_local(
            repository.path(),
            "refs/tags/annotated",
            None,
            cache.path(),
            &SystemGitRunner::default(),
        )
        .unwrap();

        let second = repository.commit_file("version.txt", b"second", "second");
        repository.git(&["tag", "--force", "stable", &second]);
        let second_root = resolve_git_local(
            repository.path(),
            "refs/tags/stable",
            None,
            cache.path(),
            &SystemGitRunner::default(),
        )
        .unwrap();
        assert_ne!(first_root, second_root);
        assert_eq!(
            fs::read(second_root.join("version.txt")).unwrap(),
            b"second"
        );
    }

    #[test]
    fn resolves_git_subdir_with_literal_pathspecs() {
        let repository = TestRepository::new();
        repository.commit_file("plugin.json", MANIFEST.as_bytes(), "root plugin");
        let commit = repository.commit_file(
            "packages/reviewer/plugin.json",
            MANIFEST.as_bytes(),
            "nested plugin",
        );
        let cache = tempfile::tempdir().unwrap();
        let root_package = resolve_git_local(
            repository.path(),
            &commit,
            None,
            cache.path(),
            &SystemGitRunner::default(),
        )
        .unwrap();
        let nested_package = resolve_git_local(
            repository.path(),
            &commit,
            Some(Path::new("packages/reviewer")),
            cache.path(),
            &SystemGitRunner::default(),
        )
        .unwrap();
        assert!(root_package.join("plugin.json").is_file());
        assert!(nested_package.join("plugin.json").is_file());
        assert_ne!(root_package, nested_package);
    }

    #[test]
    fn rejects_noncommit_tags_symlinks_and_submodules() {
        let noncommit = TestRepository::new();
        noncommit.commit_file("plugin.json", MANIFEST.as_bytes(), "plugin");
        let blob = noncommit.git(&["hash-object", "plugin.json"]);
        noncommit.git(&["tag", "blob", &blob]);
        let cache = tempfile::tempdir().unwrap();
        let error = resolve_git_local(
            noncommit.path(),
            "blob",
            None,
            cache.path(),
            &SystemGitRunner::default(),
        )
        .unwrap_err();
        assert!(error.contains("not a commit") || error.contains("commit verification"));

        let symlink = TestRepository::new();
        symlink.commit_file("plugin.json", MANIFEST.as_bytes(), "plugin");
        let link_blob = symlink.git_input(&["hash-object", "-w", "--stdin"], b"target");
        symlink.git(&[
            "update-index",
            "--add",
            "--cacheinfo",
            "120000",
            &link_blob,
            "link",
        ]);
        symlink.git(&["commit", "--quiet", "-m", "symlink"]);
        let symlink_commit = symlink.git(&["rev-parse", "HEAD"]);
        let error = resolve_git_local(
            symlink.path(),
            &symlink_commit,
            None,
            tempfile::tempdir().unwrap().path(),
            &SystemGitRunner::default(),
        )
        .unwrap_err();
        assert!(error.contains("symbolic links"));

        let submodule = TestRepository::new();
        let parent = submodule.commit_file("plugin.json", MANIFEST.as_bytes(), "plugin");
        submodule.git(&[
            "update-index",
            "--add",
            "--cacheinfo",
            "160000",
            &parent,
            "nested",
        ]);
        submodule.git(&["commit", "--quiet", "-m", "submodule"]);
        let submodule_commit = submodule.git(&["rev-parse", "HEAD"]);
        let error = resolve_git_local(
            submodule.path(),
            &submodule_commit,
            None,
            tempfile::tempdir().unwrap().path(),
            &SystemGitRunner::default(),
        )
        .unwrap_err();
        assert!(error.contains("submodules"));
    }

    #[test]
    fn enforces_git_object_size_limits() {
        let too_large = format!(
            "100644 blob {} {}\tlarge.bin\0",
            "01".repeat(20),
            MAX_FILE_BYTES + 1
        );
        assert!(
            validate_git_tree(too_large.as_bytes())
                .unwrap_err()
                .contains("size limits")
        );

        let store = tempfile::tempdir().unwrap();
        fs::create_dir(store.path().join("pack")).unwrap();
        File::create(store.path().join("pack/oversized.pack"))
            .unwrap()
            .set_len(MAX_EXPANDED_BYTES + 1)
            .unwrap();
        assert!(
            enforce_git_object_store_limit(store.path())
                .unwrap_err()
                .contains("size limit")
        );
    }

    #[test]
    fn concurrent_git_publishers_validate_the_winner() {
        let repository = TestRepository::new();
        let commit = repository.commit_file("plugin.json", MANIFEST.as_bytes(), "plugin");
        let repository = repository.path().to_path_buf();
        let cache = tempfile::tempdir().unwrap();
        let cache_path = cache.path().to_path_buf();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let handles = (0..2)
            .map(|_| {
                let repository = repository.clone();
                let commit = commit.clone();
                let cache_path = cache_path.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    barrier.wait();
                    resolve_git_local(
                        &repository,
                        &commit,
                        None,
                        &cache_path,
                        &SystemGitRunner::default(),
                    )
                    .unwrap()
                })
            })
            .collect::<Vec<_>>();
        let roots = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(roots[0], roots[1]);
        assert!(roots[0].join("plugin.json").is_file());
    }

    #[test]
    fn git_timeout_and_output_errors_redact_the_remote() {
        let url = validate_git_url("https://plugins.example/private/opaque-secret.git").unwrap();
        let source_key = sha256_text(url.as_str());
        for (runner, expected) in [
            (&TimeoutRunner as &dyn GitRunner, "timed out"),
            (&OutputLimitRunner as &dyn GitRunner, "output limit"),
        ] {
            let cache = tempfile::tempdir().unwrap();
            let error = resolve_git_source(
                OsStr::new(url.as_str()),
                &source_key,
                GitSourceRevision::Unplanned(&GitRevision::Ref("refs/tags/stable".into())),
                None,
                cache.path(),
                runner,
            )
            .unwrap_err();
            assert!(error.contains(expected));
            assert!(!error.contains("opaque-secret"));
            assert!(!error.contains(url.as_str()));
        }
    }

    fn tar_with_file(path: &str, body: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut bytes);
            let mut header = tar::Header::new_gnu();
            header.set_size(body.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append_data(&mut header, path, body).unwrap();
            builder.finish().unwrap();
        }
        bytes
    }

    #[test]
    fn extracts_tar_with_global_pax_header() {
        let mut bytes = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut bytes);
            let mut pax = tar::Header::new_gnu();
            pax.set_entry_type(tar::EntryType::XGlobalHeader);
            pax.set_size(0);
            pax.set_mode(0o644);
            pax.set_cksum();
            builder
                .append_data(&mut pax, "pax_global_header", io::empty())
                .unwrap();

            let body = b"{}";
            let mut file = tar::Header::new_gnu();
            file.set_size(body.len() as u64);
            file.set_mode(0o644);
            file.set_cksum();
            builder
                .append_data(&mut file, "plugin/plugin.json", body.as_slice())
                .unwrap();
            builder.finish().unwrap();
        }

        let destination = tempfile::tempdir().unwrap();
        extract_archive(&bytes, destination.path()).unwrap();
        assert!(destination.path().join("plugin/plugin.json").is_file());
    }

    #[test]
    fn extracts_tar_and_tar_gz() {
        let bytes = tar_with_file("plugin/plugin.json", b"{}");
        let tar_destination = tempfile::tempdir().unwrap();
        extract_archive(&bytes, tar_destination.path()).unwrap();
        assert!(tar_destination.path().join("plugin/plugin.json").is_file());

        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), Default::default());
        encoder.write_all(&bytes).unwrap();
        let compressed = encoder.finish().unwrap();
        let gzip_destination = tempfile::tempdir().unwrap();
        extract_archive(&compressed, gzip_destination.path()).unwrap();
        assert!(gzip_destination.path().join("plugin/plugin.json").is_file());
    }

    #[test]
    fn extracts_zip_and_rejects_duplicate_paths() {
        let mut bytes = Cursor::new(Vec::new());
        {
            let mut archive = zip::ZipWriter::new(&mut bytes);
            let options = zip::write::SimpleFileOptions::default();
            archive.start_file("plugin/plugin.json", options).unwrap();
            archive.write_all(b"{}").unwrap();
            archive.finish().unwrap();
        }
        let destination = tempfile::tempdir().unwrap();
        extract_archive(bytes.get_ref(), destination.path()).unwrap();
        assert!(destination.path().join("plugin/plugin.json").is_file());

        let mut duplicate = Cursor::new(Vec::new());
        {
            let mut archive = zip::ZipWriter::new(&mut duplicate);
            let options = zip::write::SimpleFileOptions::default();
            archive.start_file("a/./file", options).unwrap();
            archive.write_all(b"one").unwrap();
            archive.start_file("a/file", options).unwrap();
            archive.write_all(b"two").unwrap();
            archive.finish().unwrap();
        }
        let destination = tempfile::tempdir().unwrap();
        assert!(extract_archive(duplicate.get_ref(), destination.path()).is_err());
    }

    fn deflated_zip_with_file(name: &str, contents: &[u8]) -> Vec<u8> {
        let mut archive = zip::ZipWriter::new(Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);
        archive.start_file(name, options).unwrap();
        archive.write_all(contents).unwrap();
        archive.finish().unwrap().into_inner()
    }

    #[test]
    fn zip_extracts_deflated_contents() {
        let contents = b"compressed plugin contents\n".repeat(100);
        let bytes = deflated_zip_with_file("plugin/nested/file.txt", &contents);
        let destination = tempfile::tempdir().unwrap();
        extract_zip(&bytes, destination.path()).unwrap();
        assert_eq!(
            fs::read(destination.path().join("plugin/nested/file.txt")).unwrap(),
            contents
        );
    }

    #[test]
    fn zip_rejects_traversal_and_symlinks() {
        let root = tempfile::tempdir().unwrap();
        let destination = root.path().join("extracted");
        fs::create_dir(&destination).unwrap();
        let bytes = deflated_zip_with_file("../escape", b"outside");
        let error = extract_zip(&bytes, &destination).unwrap_err();
        assert!(error.contains("escapes extraction root"), "{error}");
        assert!(!root.path().join("escape").exists());

        let mut archive = zip::ZipWriter::new(Cursor::new(Vec::new()));
        archive
            .add_symlink(
                "link",
                "../escape",
                zip::write::SimpleFileOptions::default(),
            )
            .unwrap();
        let bytes = archive.finish().unwrap().into_inner();
        let error = extract_zip(&bytes, &destination).unwrap_err();
        assert!(error.contains("unsupported ZIP entry type"), "{error}");
        assert!(fs::symlink_metadata(destination.join("link")).is_err());
    }

    #[test]
    fn zip_rejects_oversized_declared_entry() {
        let mut bytes = deflated_zip_with_file("large", b"small");
        let central = bytes
            .windows(4)
            .position(|window| window == b"PK\x01\x02")
            .unwrap();
        // Set the uncompressed size in both headers without allocating a large payload.
        let size = u32::try_from(MAX_FILE_BYTES + 1).unwrap().to_le_bytes();
        bytes[22..26].copy_from_slice(&size);
        bytes[central + 24..central + 28].copy_from_slice(&size);
        let destination = tempfile::tempdir().unwrap();
        let error = extract_zip(&bytes, destination.path()).unwrap_err();
        assert!(error.contains("exceeds expanded size limits"), "{error}");
        assert!(!destination.path().join("large").exists());
    }

    #[test]
    fn zip_rejects_truncation_and_invalid_crc() {
        let mut bytes = deflated_zip_with_file("file", b"contents");
        let destination = tempfile::tempdir().unwrap();
        assert!(extract_zip(&bytes[..10], destination.path()).is_err());
        let central = bytes
            .windows(4)
            .position(|window| window == b"PK\x01\x02")
            .unwrap();
        // Corrupt the CRC in both headers, leaving the compressed stream intact.
        bytes[14] ^= 1;
        bytes[central + 16] ^= 1;
        let error = extract_zip(&bytes, destination.path()).unwrap_err();
        assert!(error.contains("could not extract"), "{error}");
    }

    #[test]
    fn zip_rejects_payload_exceeding_declared_size() {
        let mut bytes = deflated_zip_with_file("file", b"contents");
        let central = bytes
            .windows(4)
            .position(|window| window == b"PK\x01\x02")
            .unwrap();
        let size = 3_u32.to_le_bytes();
        bytes[22..26].copy_from_slice(&size);
        bytes[central + 24..central + 28].copy_from_slice(&size);
        let destination = tempfile::tempdir().unwrap();
        assert!(extract_zip(&bytes, destination.path()).is_err());
    }

    #[test]
    fn write_entry_rejects_declared_size_mismatch() {
        for declared_size in [2, 4] {
            let destination = tempfile::tempdir().unwrap();
            let error = write_entry(
                &mut Cursor::new(b"abc"),
                &destination.path().join("file"),
                declared_size,
            )
            .unwrap_err();
            assert!(error.contains("invalid extracted size"), "{error}");
        }
    }

    #[test]
    fn rejects_tar_links() {
        for kind in [tar::EntryType::Symlink, tar::EntryType::Link] {
            let mut bytes = Vec::new();
            {
                let mut builder = tar::Builder::new(&mut bytes);
                let mut header = tar::Header::new_gnu();
                header.set_entry_type(kind);
                header.set_size(0);
                header.set_mode(0o777);
                header.set_link_name("target").unwrap();
                header.set_cksum();
                builder
                    .append_data(&mut header, "plugin/link", io::empty())
                    .unwrap();
                builder.finish().unwrap();
            }
            let destination = tempfile::tempdir().unwrap();
            assert!(extract_archive(&bytes, destination.path()).is_err());
        }
    }

    #[test]
    fn archive_resolution_checks_sha_and_reuses_cache() {
        let mut archive = flate2::write::GzEncoder::new(Vec::new(), Default::default());
        archive
            .write_all(&tar_with_file("plugin/plugin.json", MANIFEST.as_bytes()))
            .unwrap();
        let bytes = archive.finish().unwrap();
        let digest = sha256_hex(&bytes);
        let cache = tempfile::tempdir().unwrap();
        let (url, server) = serve_once(bytes.clone());
        let root = resolve_archive(&url, &digest, None, cache.path()).unwrap();
        server.join().unwrap();
        assert!(root.join("plugin.json").is_file());

        // A cache hit does not contact the now-closed one-shot server.
        assert_eq!(
            resolve_archive(&url, &digest, None, cache.path()).unwrap(),
            root
        );
        fs::write(root.join("plugin.json"), "poisoned").unwrap();
        assert!(
            resolve_archive(&url, &digest, None, cache.path())
                .unwrap_err()
                .contains("does not match its SHA-256 source")
        );

        let other_cache = tempfile::tempdir().unwrap();
        let (url, server) = serve_once(bytes);
        let error = resolve_archive(&url, &"00".repeat(32), None, other_cache.path()).unwrap_err();
        server.join().unwrap();
        assert!(error.contains("SHA-256 mismatch"));
    }

    #[test]
    fn rejects_invalid_archive_manifest() {
        let bytes = tar_with_file("plugin/plugin.json", b"{}");
        let digest = sha256_hex(&bytes);
        let cache = tempfile::tempdir().unwrap();
        let (url, server) = serve_once(bytes);
        let error = resolve_archive(&url, &digest, None, cache.path()).unwrap_err();
        server.join().unwrap();
        assert!(error.contains("invalid plugin archive package"));
    }

    #[test]
    fn selects_single_top_level_directory_and_subdir() {
        let temp = tempfile::tempdir().unwrap();
        fs::create_dir_all(temp.path().join("repository/plugins/reviewer")).unwrap();
        fs::write(
            temp.path().join("repository/plugins/reviewer/plugin.json"),
            "{}",
        )
        .unwrap();
        assert_eq!(
            select_package_root(temp.path(), Some(Path::new("plugins/reviewer"))).unwrap(),
            temp.path()
                .join("repository/plugins/reviewer")
                .canonicalize()
                .unwrap()
        );
    }
}
