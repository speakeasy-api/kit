//! Append-only session transcripts and their filesystem ownership lease.
//!
//! Writes are accepted by the shared resilient filesystem. During bufferable
//! storage failures, records and ownership can remain process-resident until
//! recovery. Exhausting the shared transcript budget permanently disables its
//! persistence for this process; acceptance is not a durability guarantee.

use std::{
    borrow::Cow,
    collections::BTreeMap,
    env,
    io::{self, BufRead, BufReader, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use crate::resilient_fs::{self as fs, File, Fs, Lease, LeaseMode, OpenOptions};

use agentkit_core::{Item, ItemKind, Part, Timestamp};
use agentkit_loop::{TranscriptEvent, TranscriptObserver};
use serde::{Deserialize, Serialize};

mod children;
pub(crate) use children::{ChildLifecycle, DurableChild};

// Separate from v4 redirects: pre-child readers must reject these records before writing.
const CHILD_SCHEMA_VERSION: u32 = 5;
// Older readers must reject selection records rather than silently lose settings.
const REASONING_SCHEMA_VERSION: u32 = 6;
const MODEL_SCHEMA_VERSION: u32 = 7;
const EXECUTION_SCHEMA_VERSION: u32 = 8;
pub const SCHEMA_VERSION: u32 = 3;
const REDIRECT_SCHEMA_VERSION: u32 = 4;
const PREVIOUS_SCHEMA_VERSION: u32 = 2;
const LEGACY_SCHEMA_VERSION: u32 = 1;
const TRANSCRIPT_READ_BUFFER_BYTES: usize = 64 * 1024;
const MAX_RFC3339_MILLIS: u64 = 253_402_300_799_999;
pub(crate) const SESSION_ORIGIN_METADATA_KEY: &str = "dev.kit.session.origin";
pub(crate) const SUBAGENT_SESSION_ORIGIN: &str = "subagent";
pub(crate) const TOP_LEVEL_SESSION_ORIGIN: &str = "top_level";
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Borrowed JSONL transcript record serializer for zero-clone writes on hot
/// append, replacement, migration, and initial-batch paths. Field order and
/// serde attributes must stay identical to the test-only `Record` fixture type.
#[derive(Serialize)]
struct RecordRef<'a> {
    schema_version: u32,
    session_id: &'a str,
    generation: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    workspace_root: Option<&'a Path>,
    #[serde(skip_serializing_if = "Option::is_none")]
    item: Option<&'a Item>,
    #[serde(skip_serializing_if = "Option::is_none")]
    replacement: Option<&'a [&'a Item]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    redirect: Option<&'a Path>,
    #[serde(skip_serializing_if = "Option::is_none")]
    child: Option<&'a DurableChild>,
    #[serde(skip_serializing_if = "Option::is_none")]
    snapshot: Option<&'a ChildSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning_effort: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    execution_modes: Option<crate::ExecutionModes>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_incarnation: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    forked_from: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    forked_from_incarnation: Option<&'a str>,
}

impl<'a> RecordRef<'a> {
    fn new(
        schema_version: u32,
        session_id: &'a str,
        generation: u64,
        workspace_root: Option<&'a Path>,
    ) -> Self {
        Self {
            schema_version,
            session_id,
            generation,
            workspace_root,
            item: None,
            replacement: None,
            redirect: None,
            child: None,
            snapshot: None,
            reasoning_effort: None,
            model: None,
            execution_modes: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        }
    }
}

fn encode_record_ref(record: &RecordRef<'_>) -> Result<Vec<u8>, String> {
    let mut encoded = serde_json::to_vec(record)
        .map_err(|error| format!("could not encode transcript record: {error}"))?;
    encoded.push(b'\n');
    Ok(encoded)
}

/// Deserializes a JSON string as `Cow::Borrowed` when unescaped, falling back
/// to `Cow::Owned` only when JSON unescaping is needed. Serde's default `Cow`
/// deserializer calls `deserialize_string`, which always allocates.
fn deserialize_borrowed_cow<'de, D>(deserializer: D) -> Result<Cow<'de, str>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = Cow<'de, str>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a string")
        }

        fn visit_borrowed_str<E>(self, value: &'de str) -> Result<Self::Value, E> {
            Ok(Cow::Borrowed(value))
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
            Ok(Cow::Owned(value.to_owned()))
        }

        fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
            Ok(Cow::Owned(value))
        }
    }
    deserializer.deserialize_str(Visitor)
}

fn deserialize_borrowed_opt_cow<'de, D>(deserializer: D) -> Result<Option<Cow<'de, str>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct OptVisitor;
    impl<'de> serde::de::Visitor<'de> for OptVisitor {
        type Value = Option<Cow<'de, str>>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an optional string")
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
        where
            D2: serde::Deserializer<'de>,
        {
            deserialize_borrowed_cow(deserializer).map(Some)
        }
    }
    deserializer.deserialize_option(OptVisitor)
}

/// Borrowing JSONL transcript record deserializer for zero-allocation envelope
/// parsing when scanning transcripts line-by-line.
#[derive(Deserialize)]
struct RecordBorrow<'a> {
    schema_version: u32,
    #[serde(borrow, deserialize_with = "deserialize_borrowed_cow")]
    session_id: Cow<'a, str>,
    generation: u64,
    #[serde(default, borrow, deserialize_with = "deserialize_borrowed_opt_cow")]
    workspace_root: Option<Cow<'a, str>>,
    #[serde(default)]
    item: Option<Item>,
    #[serde(default)]
    replacement: Option<Vec<Item>>,
    #[serde(default)]
    redirect: Option<PathBuf>,
    #[serde(default)]
    child: Option<DurableChild>,
    #[serde(default)]
    snapshot: Option<ChildSnapshot>,
    #[serde(default, borrow, deserialize_with = "deserialize_borrowed_opt_cow")]
    reasoning_effort: Option<Cow<'a, str>>,
    #[serde(default, borrow, deserialize_with = "deserialize_borrowed_opt_cow")]
    model: Option<Cow<'a, str>>,
    #[serde(default, deserialize_with = "recorded_modes")]
    execution_modes: Option<crate::ExecutionModes>,
    #[serde(default, borrow, deserialize_with = "deserialize_borrowed_opt_cow")]
    session_incarnation: Option<Cow<'a, str>>,
    #[serde(default, borrow, deserialize_with = "deserialize_borrowed_opt_cow")]
    forked_from: Option<Cow<'a, str>>,
    #[serde(default, borrow, deserialize_with = "deserialize_borrowed_opt_cow")]
    forked_from_incarnation: Option<Cow<'a, str>>,
}

#[cfg(test)]
#[derive(Debug, Serialize, Deserialize)]
struct Record {
    schema_version: u32,
    session_id: String,
    generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workspace_root: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    item: Option<Item>,
    #[serde(skip_serializing_if = "Option::is_none")]
    replacement: Option<Vec<Item>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    redirect: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    child: Option<DurableChild>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot: Option<ChildSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reasoning_effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "recorded_modes"
    )]
    execution_modes: Option<crate::ExecutionModes>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    session_incarnation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    forked_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    forked_from_incarnation: Option<String>,
}

// Missing means inherit configuration. A present value must specify both flags,
// including false, so a reset survives changes to configuration.
fn recorded_modes<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<crate::ExecutionModes>, D::Error> {
    // Require an object (not a positional array) and retain duplicate keys
    // until the derived field checks have run.
    struct Object;
    impl<'de> serde::de::Visitor<'de> for Object {
        type Value = crate::ExecutionModes;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an execution modes object")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            fields: A,
        ) -> Result<Self::Value, A::Error> {
            crate::ExecutionModes::deserialize(serde::de::value::MapAccessDeserializer::new(fields))
        }
    }
    deserializer.deserialize_map(Object).map(Some)
}

fn recorded_effort(effort: Option<crate::ReasoningEffort>) -> String {
    effort
        .as_ref()
        .map_or("auto", crate::ReasoningEffort::as_str)
        .into()
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TranscriptFingerprint {
    len: u64,
    modified: SystemTime,
    device: u64,
    inode: u64,
    changed: i64,
    changed_nsec: i64,
}

// Includes absent candidates: creation and deletion invalidate the cached authority.
// Older single-file cache shapes miss and rebuild from the transcripts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogFingerprint {
    candidates: [Option<TranscriptFingerprint>; 3],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    generated: Option<TranscriptFingerprint>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CachedWorkspaceBinding {
    fingerprint: TranscriptFingerprint,
    #[serde(deserialize_with = "Option::deserialize")]
    workspace: Option<PathBuf>,
}

const CACHED_CATALOG_VERSION: u32 = 2;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CachedCatalog {
    version: u32,
    fingerprint: CatalogFingerprint,
    workspace: PathBuf,
    entry: CatalogEntry,
}

const WORKSPACE_CATALOG_INDEX_VERSION: u32 = 2;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkspaceCatalogIndex {
    version: u32,
    workspace: PathBuf,
    entries: BTreeMap<String, WorkspaceCatalogRecord>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkspaceCatalogRecord {
    fingerprint: CatalogFingerprint,
    outcome: WorkspaceCatalogOutcome,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum WorkspaceCatalogOutcome {
    Entry(CatalogEntry),
    Unreadable,
}

fn workspace_catalog_index_path(directory: &Path) -> PathBuf {
    directory.join("workspace-catalog.v2.json")
}

fn load_workspace_catalog_index(
    filesystem: &Fs,
    directory: &Path,
    root: &Path,
) -> (BTreeMap<String, WorkspaceCatalogRecord>, bool) {
    let Ok(bytes) = filesystem.read(workspace_catalog_index_path(directory)) else {
        return (BTreeMap::new(), false);
    };
    let Ok(index) = serde_json::from_slice::<WorkspaceCatalogIndex>(&bytes) else {
        return (BTreeMap::new(), false);
    };
    if index.version != WORKSPACE_CATALOG_INDEX_VERSION || index.workspace != root {
        return (BTreeMap::new(), false);
    }
    (index.entries, true)
}

fn is_real_index_dir(path: &Path) -> bool {
    std::fs::symlink_metadata(path)
        .is_ok_and(|metadata| metadata.file_type().is_dir() && !metadata.file_type().is_symlink())
}

fn lock_disposable_index(directory: &Path) -> Option<std::fs::File> {
    if !is_real_index_dir(directory) {
        return None;
    }
    let lock_path = directory.join(".catalog-index.lock");
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let file = options.open(&lock_path).ok()?;
    file.lock().ok()?;
    Some(file)
}

fn write_disposable_index_locked(directory: &Path, target: &Path, bytes: &[u8]) {
    if !is_real_index_dir(directory) {
        return;
    }
    if std::fs::symlink_metadata(target).is_ok_and(|meta| meta.file_type().is_symlink()) {
        return;
    }
    let mut random = [0u8; 8];
    let suffix = if getrandom::fill(&mut random).is_ok() {
        random
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    } else {
        format!("{}", std::process::id())
    };
    let tmp = directory.join(format!(".catalog-index.{suffix}.tmp"));
    let write_ok = (|| -> io::Result<()> {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let mut file = options.open(&tmp)?;
        file.write_all(bytes)?;
        Ok(())
    })()
    .is_ok();
    if write_ok {
        if std::fs::rename(&tmp, target).is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
    } else {
        let _ = std::fs::remove_file(&tmp);
    }
}

fn remove_disposable_index(directory: &Path, target: &Path) {
    let Some(_guard) = lock_disposable_index(directory) else {
        return;
    };
    if std::fs::symlink_metadata(target).is_ok_and(|meta| !meta.file_type().is_symlink()) {
        let _ = std::fs::remove_file(target);
    }
}

fn store_workspace_catalog_index(
    directory: &Path,
    global_directory: &Path,
    root: &Path,
    mut entries: BTreeMap<String, WorkspaceCatalogRecord>,
) {
    let Some(_guard) = lock_disposable_index(directory) else {
        return;
    };
    let target = workspace_catalog_index_path(directory);
    // Drop any entry whose transcript candidate (scoped, global, or legacy) was
    // concurrently deleted while this scan ran, so an in-flight scan can never
    // restore deleted prompt excerpts.
    entries.retain(|id, record| {
        let [scoped, global, legacy] = &record.fingerprint.candidates;
        if scoped.is_none() && global.is_none() && legacy.is_none() {
            return false;
        }
        if scoped.is_some() && std::fs::symlink_metadata(transcript_path(directory, id)).is_err() {
            return false;
        }
        if global.is_some()
            && std::fs::symlink_metadata(transcript_path(global_directory, id)).is_err()
        {
            return false;
        }
        if legacy.is_some() && std::fs::symlink_metadata(legacy_transcript(root, id)).is_err() {
            return false;
        }
        true
    });
    if entries.is_empty() {
        if std::fs::symlink_metadata(&target).is_ok_and(|meta| !meta.file_type().is_symlink()) {
            let _ = std::fs::remove_file(&target);
        }
        return;
    }
    let index = WorkspaceCatalogIndex {
        version: WORKSPACE_CATALOG_INDEX_VERSION,
        workspace: root.to_path_buf(),
        entries,
    };
    if let Ok(output) = serde_json::to_vec(&index) {
        write_disposable_index_locked(directory, &target, &output);
    }
}

fn valid_cached_catalog_entry(entry: &CatalogEntry, id: &str) -> bool {
    if entry.id != id {
        return false;
    }
    if !entry
        .additional_directories
        .iter()
        .all(|path| valid_catalog_directory(path))
    {
        return false;
    }
    if entry
        .title
        .as_ref()
        .is_some_and(|text| normalize_catalog_text(text) != *text || text.chars().count() > 81)
        || entry
            .preview
            .as_ref()
            .is_some_and(|text| normalize_catalog_text(text) != *text || text.chars().count() > 161)
    {
        return false;
    }
    if entry
        .session_incarnation
        .as_deref()
        .is_some_and(|incarnation| validate_id(incarnation).is_err())
    {
        return false;
    }
    if entry
        .forked_from
        .as_deref()
        .is_some_and(|parent| validate_id(parent).is_err() || parent == id)
    {
        return false;
    }
    if let Some(parent_incarnation) = entry.forked_from_incarnation.as_deref()
        && (entry.forked_from.is_none()
            || validate_id(parent_incarnation).is_err()
            || entry.session_incarnation.as_deref() == Some(parent_incarnation))
    {
        return false;
    }
    true
}

// Unix inode + ctime catches same-sized replacement and preserved-mtime edits.
// This is a freshness hint, not an integrity boundary for local files.
fn catalog_fingerprint(
    filesystem: &Fs,
    root: &Path,
    global: &Path,
    directory: &Path,
    id: &str,
) -> Option<CatalogFingerprint> {
    catalog_fingerprint_for(filesystem, root, global, directory, id, true, true)
}

fn catalog_fingerprint_for(
    filesystem: &Fs,
    root: &Path,
    global: &Path,
    directory: &Path,
    id: &str,
    check_global: bool,
    check_legacy: bool,
) -> Option<CatalogFingerprint> {
    let mut candidates = [None, None, None];
    let scoped = transcript_path(directory, id);
    match filesystem.metadata(&scoped) {
        Ok(metadata) => candidates[0] = Some(fingerprint_from_metadata(&metadata)?),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return None,
    }
    if check_global {
        let global_path = transcript_path(global, id);
        match filesystem.metadata(&global_path) {
            Ok(metadata) => candidates[1] = Some(fingerprint_from_metadata(&metadata)?),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
    }
    if check_legacy {
        let legacy_path = legacy_transcript(root, id);
        match filesystem.metadata(&legacy_path) {
            Ok(metadata) => candidates[2] = Some(fingerprint_from_metadata(&metadata)?),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
    }
    let generated = match filesystem.metadata(generated_title_path(directory, id)) {
        Ok(metadata) => Some(fingerprint_from_metadata(&metadata)?),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(_) => return None,
    };
    Some(CatalogFingerprint {
        candidates,
        generated,
    })
}

fn transcript_fingerprint(filesystem: &Fs, path: &Path) -> Option<TranscriptFingerprint> {
    fingerprint_from_metadata(&filesystem.metadata(path).ok()?)
}

fn fingerprint_from_metadata(metadata: &fs::Metadata) -> Option<TranscriptFingerprint> {
    #[cfg(unix)]
    {
        let identity = metadata.disk_identity()?; // Never cache pending resilient-Fs images.
        let (changed, changed_nsec) = metadata.unix_ctime()?;
        Some(TranscriptFingerprint {
            len: metadata.len(),
            modified: metadata.modified().ok()?,
            device: identity.volume,
            inode: identity.file,
            changed,
            changed_nsec,
        })
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        None
    }
}

/// A loaded transcript together with the observer that owns its mutation lock.
pub struct OpenSession {
    pub transcript: Vec<Item>,
    pub observer: SessionObserver,
    pub(crate) children: Vec<DurableChild>,
    pub(crate) reasoning_effort: Option<Option<crate::ReasoningEffort>>,
    pub(crate) execution_modes: Option<crate::ExecutionModes>,
    pub(crate) model: Option<String>,
    pub session_incarnation: Option<String>,
    pub forked_from: Option<String>,
    pub forked_from_incarnation: Option<String>,
}

/// Read-only metadata for one durable session in a workspace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogEntry {
    pub id: String,
    /// User-defined display name, falling back to a generated title.
    pub title: Option<String>,
    pub preview: Option<String>,
    pub is_subagent: bool,
    /// Additional directories recorded in the latest transcript metadata.
    pub additional_directories: Vec<PathBuf>,
    /// Last activity as milliseconds since the Unix epoch.
    pub updated_at: u64,
    /// Durable unique identity for this session incarnation (distinguishes
    /// replacement sessions that reuse an explicit session ID).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_incarnation: Option<String>,
    /// Parent session ID recorded when this session was created by forking.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from: Option<String>,
    /// Incarnation identity of the parent session at fork time, if recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from_incarnation: Option<String>,
}

impl CatalogEntry {
    /// Formats the last activity as an RFC 3339 UTC timestamp.
    #[must_use]
    pub fn updated_at_rfc3339(&self) -> String {
        timestamp_rfc3339(self.updated_at)
    }
}

/// Writer-maintained activity for an attached session, including subagents.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct LiveSessionInfo {
    pub title: Option<String>,
    pub updated_at: u64,
}

impl LiveSessionInfo {
    pub(crate) fn updated_at_rfc3339(&self) -> String {
        timestamp_rfc3339(self.updated_at)
    }

    fn from_items<'a>(
        historical: &HistoricalSummary,
        current: impl IntoIterator<Item = &'a Item>,
    ) -> Self {
        let mut title = historical.title.clone();
        let mut updated_at = 0u64;
        for item in current {
            if title.is_none() {
                title = first_user_text_in_item(item).and_then(catalog_title);
            }
            if let Some(timestamp) = item.created_at
                && timestamp.0 <= MAX_RFC3339_MILLIS
            {
                updated_at = updated_at.max(timestamp.0);
            }
        }
        Self { title, updated_at }
    }
}

// The writer serializes generation, open-file identity, and its ownership lease.
// No guard crosses an await. Backend I/O and replaced file/lease destruction can
// unwind after external effects, so poison is isolation, never recovery. The
// infallible observer skips persistence; result-bearing callers get an error.
// While persistence is enabled, metadata describes the committed file generation.
// Both constructors seed it from the already-loaded authority. Initial items,
// normal append callbacks, replacement callbacks, child and selection records
// all go through write_record: prepare before I/O, publish after successful sync.
// Failed/disabled writes retain the previous summary; poisoned writers expose
// neither it nor further writes. Recovery copies the same bytes and changes no
// summary. Creation/publication only changes ownership, never transcript items;
// metadata reads reject unpublished creation and shared scope loss, and never
// reconstruct storage. Shared scope validity is rechecked after metadata I/O.
// All summary values have inert drops; no callback or await separates generation
// and summary assignment. Best-effort accepted buffering is not a disk guarantee.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct MetadataVersion {
    pub(crate) all: u64,
    pub(crate) urgent: u64,
}

#[derive(Clone)]
pub struct SessionObserver(
    Arc<Mutex<Writer>>,
    Arc<AtomicU64>,
    tokio::sync::watch::Sender<MetadataVersion>,
);

struct Writer {
    session_id: String,
    generation: u64,
    metadata: LiveSessionInfo,
    path: PathBuf,
    append_path: PathBuf,
    workspace_root: PathBuf,
    // None permanently disables this writer; there is no session retry queue.
    file: Option<File>,
    // Sticky: an observer rejection means the in-memory history may be ahead.
    persistence_error: Option<String>,
    lock: SessionLock,
    // Ephemeral resume cannot seal legacy histories, and buffered redirects
    // can be lost. Keep source authority until this writer closes.
    legacy_locks: Vec<SessionLock>,
    created: Option<CreatedTranscript>,
    // A prepared response privately owns cleanup. Writers remain frozen until
    // that owner publishes success, or forever if submission is abandoned.
    publication: Option<Arc<AtomicBool>>,
    reasoning_effort: Option<Option<crate::ReasoningEffort>>,
    execution_modes: Option<crate::ExecutionModes>,
    model: Option<String>,
    session_incarnation: Option<String>,
    forked_from: Option<String>,
    forked_from_incarnation: Option<String>,
}

struct SessionLock {
    path: PathBuf,
    lease: Lease,
    // A guarded handle is tied to this exact lease. Writer::recover replaces
    // the whole lock, so a reconstructed session never reuses the old handle.
    sidecars: Option<Fs>,
}

/// Removes an incompletely bootstrapped new transcript unless opening commits.
/// The guarded filesystem retains the lease through cleanup, independently of
/// Writer's field drop order, and cannot delete a replacement owner's file.
struct CreatedTranscript {
    filesystem: Fs,
    path: Option<PathBuf>,
    cleanup: Option<Fs>,
    keep: bool,
    provisional: bool,
}

/// Exclusive ownership of a validated, not-yet-published creation. No writer
/// mutation is admitted while this exists. Dropping it before commit retains
/// the original cleanup behavior, including failed response delivery/unwind.
pub(crate) struct PreparedCreation {
    created: CreatedTranscript,
    published: Arc<AtomicBool>,
}

impl PreparedCreation {
    /// Called only after response submission. Both steps are infallible and
    /// require no shared lock or callback; readers resume after cleanup is kept.
    pub(crate) fn commit(mut self) {
        self.created.keep = true;
        self.published.store(true, Ordering::Release);
    }
}

#[derive(Clone)]
pub(crate) struct InitialSettings {
    pub(crate) execution_modes: crate::ExecutionModes,
    pub(crate) reasoning_effort: Option<crate::ReasoningEffort>,
    pub(crate) model: String,
    pub(crate) forked_from: Option<String>,
    pub(crate) forked_from_incarnation: Option<String>,
}

#[derive(Clone, Default)]
struct InitialTranscriptOptions {
    stamp_items: bool,
    commit_creation: bool,
    initial_settings: Option<InitialSettings>,
    forked_from: Option<String>,
    forked_from_incarnation: Option<String>,
}

impl CreatedTranscript {
    fn new(path: Option<PathBuf>, filesystem: Fs, cleanup: Option<Fs>) -> Self {
        Self {
            path,
            filesystem,
            cleanup,
            keep: false,
            provisional: false,
        }
    }

    fn keep(mut self) {
        self.keep = true;
    }
}

// Even the strict filesystem can queue capacity failures. A marker must be
// visible to other processes before any provisional bytes reach disk.
fn mark_creation(strict: &Fs, path: &Path) -> io::Result<()> {
    let marker = path.with_extension("creating");
    if !strict.try_exists(&marker)? {
        strict.write(&marker, b"")?;
    }
    strict.require_disk(&marker)
}

fn unlink_creation_marker(strict: &Fs, marker: &Path) -> Result<(), String> {
    match strict.remove_file(marker) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("could not remove {}: {error}", marker.display())),
    }
}

fn clear_creation_marker(strict: &Fs, path: &Path) -> Result<(), String> {
    let marker = path.with_extension("creating");
    unlink_creation_marker(strict, &marker)?;
    strict
        .require_disk(&marker)
        .map_err(|error| format!("could not remove {}: {error}", marker.display()))
}

impl Drop for CreatedTranscript {
    fn drop(&mut self) {
        let Some(path) = &self.path else { return };
        if !self.keep {
            let deletion = match self.filesystem.remove_file(path) {
                Ok(()) => &self.filesystem,
                Err(error) if error.kind() == io::ErrorKind::NotFound => &self.filesystem,
                Err(_) => {
                    // Rejected cleanup may leave writes queued. Fence replay before
                    // strict lease-guarded deletion; poison prevents abandonment.
                    let Some(cleanup) = &self.cleanup else { return };
                    if self.filesystem.abandon_best_effort().is_err()
                        || cleanup.remove_file(path).is_err()
                    {
                        return;
                    }
                    cleanup
                }
            };
            // Leave the marker for recovery if unlink (including its parent
            // sync) is still queued. Acceptance alone cannot authorize forks.
            if self.provisional && deletion.require_disk(path).is_err() {
                return;
            }
        }
        if self.provisional
            && let Some(strict) = &self.cleanup
        {
            // Response submission cannot be undone. Retry transient failures;
            // a later successful open must reclaim any remaining marker.
            if clear_creation_marker(strict, path).is_err() {
                let _ = clear_creation_marker(strict, path);
            }
        }
    }
}

/// Generates a path-safe id that remains unique across Kit processes.
#[must_use]
pub fn new_id() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_millis())
        .unwrap_or_default();
    format!(
        "s-{millis}-{}-{}",
        std::process::id(),
        NEXT_ID.fetch_add(1, Ordering::Relaxed)
    )
}

/// Deletes a closed session without stealing active ownership.
#[doc(hidden)]
pub fn delete(root: &Path, session_id: &str) -> Result<(), String> {
    validate_id(session_id)?;
    let directory = default_directory()?;
    let root = resolve_delete_workspace_in(root, &directory, session_id)?;
    delete_in(&root, &directory, session_id)
}

/// Deletes only from the known workspace of an owned session. Unlike ID-only
/// discovery, a missing session must never redirect deletion to another root.
pub(crate) fn delete_workspace(root: &Path, session_id: &str) -> Result<(), String> {
    delete_in(root, &default_directory()?, session_id)
}

// ID-only protocol requests must not silently select the connection's cwd when
// another persisted workspace owns the same ID. Legacy local discovery is
// necessarily limited to the supplied root; scoped and bound global storage
// carry their workspace identity in the transcript.
fn resolve_delete_workspace_in(
    root: &Path,
    directory: &Path,
    session_id: &str,
) -> Result<PathBuf, String> {
    validate_id(session_id)?;
    let filesystem = fs::best_effort_global();
    let mut roots = vec![canonical_workspace(root)];
    let mut candidates = vec![transcript_path(directory, session_id)];
    match filesystem.read_dir(directory) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry.map_err(|e| e.to_string())?;
                if entry.file_type().map_err(|e| e.to_string())?.is_dir()
                    && entry.file_name().to_string_lossy().starts_with("w-")
                {
                    candidates.push(transcript_path(&entry.path(), session_id));
                }
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("could not discover session workspace: {error}")),
    }
    // A scoped directory name is a hash, not a reversible workspace path.
    // Remember marker-only candidates even when no transcript identifies them.
    let mut orphaned = std::collections::HashSet::new();
    for path in candidates {
        if !filesystem.try_exists(&path).map_err(|e| e.to_string())? {
            if path.parent() != Some(directory) && has_orphaned_creation_marker(&path)? {
                orphaned.insert(path);
            }
            continue;
        }
        if let Some(workspace) = read_authority_candidate(filesystem, &path, session_id, false)?.0 {
            if path != transcript_path(directory, session_id)
                && path
                    != transcript_path(
                        &workspace_storage_directory(directory, &workspace),
                        session_id,
                    )
            {
                return Err(format!(
                    "session workspace does not match storage path {}",
                    path.display()
                ));
            }
            if !roots.contains(&workspace) {
                roots.push(workspace);
            }
        }
    }
    let mut found = Vec::new();
    for root in roots {
        let scoped = transcript_path(&workspace_storage_directory(directory, &root), session_id);
        let marker = orphaned.remove(&scoped);
        if select_authority_with(
            filesystem,
            directory,
            &root,
            session_id,
            false,
            false,
            HistoricalCapture::ValidateOnly,
        )?
        .is_some()
            || marker
        {
            found.push(root);
        }
    }
    // An unmatched marker may belong to the workspace targeted by a previous
    // delete. Never redirect its retry to another workspace's same-ID history.
    match found.as_slice() {
        [root] if orphaned.is_empty() => Ok(root.clone()),
        [] if orphaned.is_empty() => Err(format!("session {session_id:?} does not exist")),
        _ => Err(format!(
            "session {session_id:?} is ambiguous across workspaces"
        )),
    }
}

fn has_orphaned_creation_marker(scoped: &Path) -> Result<bool, String> {
    let strict = fs::global();
    let marker = scoped.with_extension("creating");
    Ok(strict.try_exists(&marker).map_err(|e| e.to_string())?
        && !strict.try_exists(scoped).map_err(|e| e.to_string())?)
}

pub(crate) fn delete_in(root: &Path, directory: &Path, session_id: &str) -> Result<(), String> {
    validate_id(session_id)?;
    let root = canonical_workspace(root);
    let scoped = transcript_path(&workspace_storage_directory(directory, &root), session_id);
    let global = transcript_path(directory, session_id);
    let local = legacy_transcript(&root, session_id);
    let filesystem = fs::best_effort_global();

    // Match open's scoped-first ordering. Lock absent and sealed sources in
    // existing storage, but never recreate an absent legacy workspace directory.
    // Globally stored history must remain deletable after its workspace is gone.
    // ExistingOrNew accepts stale files, but never steals a live native lease.
    let mut paths = vec![scoped, global.clone()];
    let local_parent = local.parent().ok_or("legacy transcript has no parent")?;
    if filesystem
        .try_exists(local_parent)
        .map_err(|error| format!("could not inspect legacy session directory: {error}"))?
    {
        paths.push(local);
    }
    let mut unique = Vec::new();
    for path in paths.drain(..) {
        if !unique.contains(&path) {
            unique.push(path);
        }
    }
    let mut locks = Vec::new();
    for path in &unique {
        let parent = path.parent().ok_or("session transcript has no parent")?;
        fs::global()
            .create_dir_all(parent)
            .map_err(|error| format!("could not create session lock directory: {error}"))?;
        locks.push(SessionLock::acquire(path.with_extension("lock"), true)?);
    }
    finish_delete_recovery(filesystem)?;

    // Removing scoped authority exposes an unbound global fallback to load.
    // Without a tombstone, preserving it and preventing resurrection conflict.
    // Never delete unowned global history to resolve that ambiguity.
    if filesystem.try_exists(&global).map_err(|e| e.to_string())?
        && read_authority_candidate(filesystem, &global, session_id, false)?
            .0
            .is_none()
    {
        return Err(format!(
            "cannot delete session {session_id:?}: global transcript has no workspace binding"
        ));
    }
    // Once the transcript is durably absent, the strict filesystem owns any
    // queued marker unlink or directory sync under the lease. Reporting a
    // retryable error after unlink would let an ID-only retry select another
    // workspace: neither the transcript nor the marker identifies this one.
    let finish_deletion = || {
        unlink_creation_marker(
            &locks[0].strict_filesystem()?,
            &unique[0].with_extension("creating"),
        )
    };
    let Some(authority) = select_authority_with(
        filesystem,
        directory,
        &root,
        session_id,
        false,
        false,
        HistoricalCapture::ValidateOnly,
    )?
    else {
        // Recovery above drained queued transcript operations. Recheck under
        // the scoped writer lease before completing a marker-only deletion.
        if has_orphaned_creation_marker(&unique[0])? {
            return finish_deletion();
        }
        return Err(format!(
            "session {session_id:?} does not exist in {}",
            root.display()
        ));
    };

    // Validate every candidate before mutation; preserve foreign global files.
    let mut owned = Vec::new();
    for (path, lock) in unique.iter().zip(&locks) {
        if !filesystem.try_exists(path).map_err(|e| e.to_string())? {
            // Display names for legacy-only histories live in the scoped
            // directory even before a scoped transcript has been created.
            if path != &global {
                owned.push((path, lock));
            }
            continue;
        }
        let (workspace, _) = read_authority_candidate(filesystem, path, session_id, false)?;
        if workspace.as_deref().is_some_and(|stored| stored != root) {
            continue;
        }
        owned.push((path, lock));
    }
    // Remove stale histories/redirects durably BEFORE the winning history.
    // Failed intermediate deletion leaves the winner, not a stale fallback.
    let winner = filesystem
        .canonicalize(&authority.path)
        .map_err(|e| e.to_string())?;
    let mut ordered = Vec::new();
    for (path, lock) in owned {
        let is_winner = filesystem.try_exists(path).map_err(|e| e.to_string())?
            && filesystem.canonicalize(path).map_err(|e| e.to_string())? == winner;
        ordered.push((is_winner, path, lock));
    }
    ordered.sort_by_key(|(is_winner, _, _)| *is_winner);
    for (_, path, lock) in &ordered {
        let guarded = lock.filesystem()?;
        let parent = path.parent().ok_or("session transcript has no parent")?;
        for metadata in [
            metadata_path(parent, session_id),
            generated_title_path(parent, session_id),
            catalog_metadata_path(parent, session_id),
            fork_cursor_store_path(parent, session_id),
            path.with_extension("workspace.metadata.json"),
        ] {
            match guarded.remove_file(&metadata) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(format!("could not delete {}: {error}", metadata.display()));
                }
            }
        }
        match guarded.remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!(
                    "could not delete session transcript {}: {error}",
                    path.display()
                ));
            }
        }
        sync_parent_directory(&guarded, path)?;
        // Acceptance is not durability. Retain all leases through replay and
        // parent-directory synchronization before touching the next history.
        finish_delete_recovery(&guarded)?;
    }
    // Invalidate aggregate catalog and global-binding indexes while session
    // locks are still held so deleted prompt excerpts and bindings cannot
    // linger or be restored by an in-flight scan.
    let scoped_dir = workspace_storage_directory(directory, &root);
    remove_disposable_index(&scoped_dir, &workspace_catalog_index_path(&scoped_dir));
    remove_disposable_index(
        &scoped_dir,
        &fork_cursor_store_path(&scoped_dir, session_id),
    );
    remove_disposable_index(directory, &global_bindings_index_path(directory));
    finish_deletion()
}

fn finish_delete_recovery(filesystem: &Fs) -> Result<(), String> {
    let report = filesystem.recover();
    if let Some(error) = report.blocked {
        return Err(format!("could not durably delete session: {error}"));
    }
    if report.remaining_operations != 0 {
        return Err("could not durably delete session: storage recovery is pending".into());
    }
    Ok(())
}

/// Loads a transcript without taking mutating authority.
///
/// A file that lost a tool result is repaired in memory only; writing the
/// repair back is reserved for [`open`], which holds the transcript's lock.
pub fn load(root: &Path, session_id: &str) -> Result<Vec<Item>, String> {
    load_in(root, &default_directory()?, session_id)
}

/// Validates that `session_id` exists and is loadable for `root`, then clears
/// any stale lock without retaining the full transcript in memory.
#[doc(hidden)]
pub fn prepare_resume(root: &Path, session_id: &str) -> Result<(), String> {
    validate_id(session_id)?;
    prepare_resume_in(root, &default_directory()?, session_id)
}

fn prepare_resume_in(root: &Path, directory: &Path, session_id: &str) -> Result<(), String> {
    validate_id(session_id)?;
    let workspace_root = canonical_workspace(root);
    if select_authority_with(
        fs::best_effort_global(),
        directory,
        &workspace_root,
        session_id,
        true,
        false,
        HistoricalCapture::ValidateOnly,
    )?
    .is_none()
    {
        return Err(format!("session {session_id:?} does not exist"));
    }
    remove_stale_lock_in(&workspace_root, directory, session_id)
}

pub(crate) fn load_in(
    root: &Path,
    directory: &Path,
    session_id: &str,
) -> Result<Vec<Item>, String> {
    validate_id(session_id)?;
    let workspace_root = canonical_workspace(root);
    let mut items = select_authority(directory, &workspace_root, session_id)?
        .ok_or_else(|| format!("session {session_id:?} does not exist"))?
        .items;
    crate::transcript::repair_unanswered_tool_calls(&mut items);
    Ok(items)
}

pub(crate) struct ForkSnapshot {
    pub items: Vec<Item>,
    pub model: Option<String>,
    pub reasoning_effort: Option<Option<crate::ReasoningEffort>>,
    pub execution_modes: Option<crate::ExecutionModes>,
    pub session_incarnation: Option<String>,
}

/// Read history and settings from one workspace-bound revision. The source
/// may still be owned by another ACP server; never open it for writing.
pub(crate) fn fork_snapshot(root: &Path, id: &str) -> Result<Option<ForkSnapshot>, String> {
    validate_id(id)?;
    let directory = default_directory()?;
    let root = canonical_workspace(root);
    let scoped = workspace_storage_directory(&directory, &root);
    let path = transcript_path(&scoped, id);
    let pending = path.with_extension("creating");
    let filesystem = fs::best_effort_global();
    let existed = filesystem.try_exists(&path).map_err(|e| e.to_string())?;
    let check_publication = || {
        if fs::global()
            .try_exists(&pending)
            .map_err(|e| e.to_string())?
        {
            return Err("session creation is awaiting publication".to_string());
        }
        Ok(())
    };
    check_publication()?;
    let Some(mut source) = select_authority_with(
        filesystem,
        &directory,
        &root,
        id,
        false,
        true,
        HistoricalCapture::None,
    )?
    else {
        return Ok(None);
    };
    // A creator can start during discovery. Recheck after the read, including
    // the case where rollback removed the file before releasing the marker.
    check_publication()?;
    if (!existed && source.path == path)
        || !filesystem
            .try_exists(&source.path)
            .map_err(|e| e.to_string())?
    {
        return Ok(None);
    }
    crate::transcript::repair_unanswered_tool_calls(&mut source.items);
    Ok(Some(ForkSnapshot {
        items: source.items,
        model: source.model,
        reasoning_effort: source.reasoning_effort,
        execution_modes: source.execution_modes,
        session_incarnation: source.session_incarnation,
    }))
}

/// Copies a completed transcript into a new built-in child session.
///
/// The source remains owned by its ACP child; callers serialize this operation
/// with prompts so the read is a stable, completed-turn snapshot.
pub fn clone_completed(root: &Path, source: &str, destination: &str) -> Result<(), String> {
    clone_completed_in(root, &default_directory()?, source, destination)
}

pub(crate) fn clone_completed_in(
    root: &Path,
    directory: &Path,
    source: &str,
    destination: &str,
) -> Result<(), String> {
    validate_id(source)?;
    let authority = select_authority(directory, &canonical_workspace(root), source)?
        .ok_or_else(|| format!("session {source:?} does not exist"))?;
    let reasoning_effort = authority.reasoning_effort;
    let model = authority.model;
    let source_incarnation = authority.session_incarnation;
    let mut transcript = authority.items;
    crate::transcript::repair_unanswered_tool_calls(&mut transcript);
    crate::transcript::rebind_forked_transcript(&mut transcript, destination);
    let opened = open_with_initial_timestamps_in(
        root,
        directory,
        destination,
        false,
        false,
        transcript,
        InitialTranscriptOptions {
            stamp_items: false,
            commit_creation: false,
            initial_settings: None,
            forked_from: Some(source.to_string()),
            forked_from_incarnation: source_incarnation,
        },
    )?;
    if let Some(effort) = reasoning_effort {
        opened.observer.set_reasoning_effort(effort)?;
    }
    opened.observer.set_execution_modes(Default::default())?;
    if let Some(model) = model {
        opened.observer.set_model(&model)?;
    }
    opened.observer.commit_creation()?;
    drop(opened);
    Ok(())
}

/// Seeds `destination` with `source`'s history before its in-flight response.
pub fn clone_inherited(root: &Path, source: &str, destination: &str) -> Result<(), String> {
    clone_inherited_in(root, &default_directory()?, source, destination)
}

fn clone_inherited_in(
    root: &Path,
    directory: &Path,
    source: &str,
    destination: &str,
) -> Result<(), String> {
    validate_id(source)?;
    let authority = select_authority(directory, &canonical_workspace(root), source)?
        .ok_or_else(|| format!("session {source:?} does not exist"))?;
    inherit_into(
        root,
        directory,
        destination,
        authority.items,
        authority.reasoning_effort,
    )
}

/// Like [`clone_inherited`], for a parent whose conversation lives only in memory.
pub(crate) fn clone_inherited_items(
    root: &Path,
    transcript: Vec<Item>,
    destination: &str,
) -> Result<(), String> {
    inherit_into(root, &default_directory()?, destination, transcript, None)
}

fn inherit_into(
    root: &Path,
    directory: &Path,
    destination: &str,
    mut transcript: Vec<Item>,
    reasoning_effort: Option<Option<crate::ReasoningEffort>>,
) -> Result<(), String> {
    while transcript
        .last()
        .is_some_and(|item| item.kind == ItemKind::Assistant)
    {
        transcript.pop();
    }
    crate::transcript::repair_unanswered_tool_calls(&mut transcript);
    crate::transcript::rebind_forked_transcript(&mut transcript, destination);
    if let Some(first) = transcript.first_mut() {
        first.metadata.insert(
            SESSION_ORIGIN_METADATA_KEY.into(),
            serde_json::Value::String(SUBAGENT_SESSION_ORIGIN.into()),
        );
    }
    let opened = open_with_initial_timestamps_in(
        root,
        directory,
        destination,
        false,
        false,
        transcript,
        InitialTranscriptOptions {
            stamp_items: false,
            commit_creation: false,
            initial_settings: None,
            ..Default::default()
        },
    )?;
    if let Some(effort) = reasoning_effort {
        opened.observer.set_reasoning_effort(effort)?;
    }
    opened.observer.set_execution_modes(Default::default())?;
    opened.observer.commit_creation()?;
    drop(opened);
    Ok(())
}

/// Removes an abandoned lock file, but never one held by a live process.
///
/// This is the last-resort cleanup path for a hosting client whose server had
/// to be killed before normal `SessionLock` destruction completed.
pub fn remove_stale_lock(root: &Path, session_id: &str) -> Result<(), String> {
    remove_stale_lock_in(root, &default_directory()?, session_id)
}

pub(crate) fn remove_stale_lock_in(
    root: &Path,
    directory: &Path,
    session_id: &str,
) -> Result<(), String> {
    validate_id(session_id)?;
    let workspace_root = canonical_workspace(root);
    let scoped = lock_path(
        &workspace_storage_directory(directory, &workspace_root),
        session_id,
    );
    // Locks are native ownership, not optional history. A dropped or poisoned
    // transcript namespace must not prevent OS-backed stale-owner cleanup.
    let path = if fs::global()
        .try_exists(&scoped)
        .map_err(|error| format!("could not inspect {}: {error}", scoped.display()))?
    {
        scoped
    } else if let Some(transcript) =
        legacy_transcript_for_workspace(directory, &workspace_root, session_id)?
    {
        transcript.with_extension("lock")
    } else {
        return Ok(());
    };
    if !fs::global()
        .try_exists(&path)
        .map_err(|error| format!("could not inspect session lock: {error}"))?
    {
        return Ok(());
    }
    // Cleanup requires real interprocess authority, never an overlay-only lock.
    drop(SessionLock::acquire(path, true)?);
    Ok(())
}

/// Opens a new or resumed transcript and takes its mutation lock.
///
/// `resume` requires the transcript to exist and automatically reclaims abandoned
/// locks. `force` also allows reclaiming an abandoned lock when creating a session.
/// Neither option can take the mutation lock from a live owner.
pub fn open(
    root: &Path,
    session_id: &str,
    resume: bool,
    force: bool,
    initial: Vec<Item>,
) -> Result<OpenSession, String> {
    open_in(
        root,
        &default_directory()?,
        session_id,
        resume,
        force,
        initial,
    )
}

pub(crate) fn open_in(
    root: &Path,
    directory: &Path,
    session_id: &str,
    resume: bool,
    force: bool,
    initial: Vec<Item>,
) -> Result<OpenSession, String> {
    open_with_initial_timestamps_in(
        root,
        directory,
        session_id,
        resume,
        force,
        initial,
        InitialTranscriptOptions {
            stamp_items: true,
            commit_creation: true,
            initial_settings: None,
            ..Default::default()
        },
    )
}

pub(crate) fn open_uncommitted(
    root: &Path,
    session_id: &str,
    force: bool,
    initial: Vec<Item>,
) -> Result<OpenSession, String> {
    open_uncommitted_with_settings(root, session_id, force, initial, None)
}

pub(crate) fn open_uncommitted_with_settings(
    root: &Path,
    session_id: &str,
    force: bool,
    initial: Vec<Item>,
    initial_settings: Option<InitialSettings>,
) -> Result<OpenSession, String> {
    open_with_initial_timestamps_in(
        root,
        &default_directory()?,
        session_id,
        false,
        force,
        initial,
        InitialTranscriptOptions {
            stamp_items: true,
            commit_creation: false,
            initial_settings,
            ..Default::default()
        },
    )
}

fn open_with_initial_timestamps_in(
    root: &Path,
    directory: &Path,
    session_id: &str,
    resume: bool,
    force: bool,
    initial: Vec<Item>,
    initial_options: InitialTranscriptOptions,
) -> Result<OpenSession, String> {
    validate_id(session_id)?;
    let requested_forked_from = initial_options.forked_from.clone().or_else(|| {
        initial_options
            .initial_settings
            .as_ref()
            .and_then(|settings| settings.forked_from.clone())
    });
    let requested_forked_from_incarnation =
        initial_options.forked_from_incarnation.clone().or_else(|| {
            initial_options
                .initial_settings
                .as_ref()
                .and_then(|settings| settings.forked_from_incarnation.clone())
        });
    if let Some(parent) = requested_forked_from.as_deref() {
        validate_id(parent)?;
        if parent == session_id {
            return Err("session cannot record itself as its fork parent".into());
        }
    }
    if let Some(parent_incarnation) = requested_forked_from_incarnation.as_deref() {
        validate_id(parent_incarnation)?;
        if requested_forked_from.is_none() {
            return Err("forked_from_incarnation requires forked_from".into());
        }
    }
    let new_session_incarnation = (!resume).then(|| {
        let mut inc = new_id();
        if requested_forked_from_incarnation.as_deref() == Some(inc.as_str()) {
            inc = new_id();
        }
        inc
    });
    if !resume && initial.is_empty() {
        return Err("a new session requires an initial transcript".into());
    }
    let workspace_root = canonical_workspace(root);
    let scoped_directory = workspace_storage_directory(directory, &workspace_root);
    fs::global()
        .create_dir_all(&scoped_directory)
        .map_err(|error| format!("could not create session directory: {error}"))?;
    let path = transcript_path(&scoped_directory, session_id);
    let lock = SessionLock::acquire(lock_path(&scoped_directory, session_id), resume || force)?;
    let filesystem = lock.filesystem()?;
    if matches!(
        fs::best_effort_global().best_effort_status(),
        Some(fs::BestEffortStatus::Dropped | fs::BestEffortStatus::Poisoned)
    ) {
        let (legacy_locks, authority) = loop {
            let sources =
                lock_migration_sources(fs::global(), directory, &workspace_root, session_id)?;
            let authority = select_authority_with(
                fs::global(),
                directory,
                &workspace_root,
                session_id,
                true,
                false,
                if resume {
                    HistoricalCapture::Catalog
                } else {
                    HistoricalCapture::None
                },
            )?;
            if authority.as_ref().is_none_or(|authority| {
                authority.legacy_histories.iter().all(|path| {
                    sources
                        .iter()
                        .any(|source| source.path == path.with_extension("lock"))
                })
            }) {
                break (sources, authority);
            }
        };
        let metadata = authority
            .as_ref()
            .map(|a| LiveSessionInfo::from_items(&a.historical, &a.items))
            .unwrap_or_default();
        let reasoning_effort = authority.as_ref().and_then(|a| a.reasoning_effort);
        let execution_modes = authority.as_ref().and_then(|a| a.execution_modes);
        let model = authority.as_ref().and_then(|a| a.model.clone());
        let session_incarnation = if resume {
            authority
                .as_ref()
                .and_then(|a| a.session_incarnation.clone())
        } else {
            new_session_incarnation.clone()
        };
        let forked_from = if resume {
            authority.as_ref().and_then(|a| a.forked_from.clone())
        } else {
            requested_forked_from.clone()
        };
        let forked_from_incarnation = if resume {
            authority
                .as_ref()
                .and_then(|a| a.forked_from_incarnation.clone())
        } else {
            requested_forked_from_incarnation.clone()
        };
        let children = authority
            .as_ref()
            .map(|a| a.children.clone())
            .unwrap_or_default();
        let transcript = if resume {
            authority
                .ok_or_else(|| format!("session {session_id:?} does not exist"))?
                .items
        } else {
            if authority.is_some() {
                return Err(format!(
                    "session {session_id:?} already exists; use --resume"
                ));
            }
            Vec::new()
        };
        let append_path = canonical_sibling_path(&path);
        let writer = Writer {
            session_id: session_id.into(),
            generation: 0,
            metadata,
            path,
            append_path,
            workspace_root,
            file: None,
            persistence_error: None,
            lock,
            legacy_locks,
            created: (!resume).then(|| CreatedTranscript::new(None, filesystem, None)),
            publication: None,
            reasoning_effort,
            execution_modes,
            model,
            session_incarnation,
            forked_from,
            forked_from_incarnation,
        };
        return finish_open(
            writer,
            transcript,
            children,
            initial,
            resume,
            false,
            initial_options,
        );
    }
    let (migration_locks, authority) = loop {
        let sources = lock_migration_sources(
            fs::best_effort_global(),
            directory,
            &workspace_root,
            session_id,
        )?;
        recover_torn_migration_writes(
            &path,
            directory,
            &workspace_root,
            session_id,
            &lock,
            &sources,
        )?;
        let authority = select_authority_with(
            fs::best_effort_global(),
            directory,
            &workspace_root,
            session_id,
            true,
            false,
            if resume {
                HistoricalCapture::Migration {
                    only_if_unbound: false,
                }
            } else {
                HistoricalCapture::None
            },
        )?;
        // A legacy creator can publish a history while sources are discovered.
        // Never use a newly discovered mutable history without its real lock.
        let all_locked = authority.as_ref().is_none_or(|authority| {
            authority.legacy_histories.iter().all(|path| {
                sources
                    .iter()
                    .any(|source| source.path == path.with_extension("lock"))
            })
        });
        if all_locked {
            break (sources, authority);
        }
    };
    let metadata = authority
        .as_ref()
        .map(|a| LiveSessionInfo::from_items(&a.historical, &a.items))
        .unwrap_or_default();
    let reasoning_effort = authority.as_ref().and_then(|a| a.reasoning_effort);
    let execution_modes = authority.as_ref().and_then(|a| a.execution_modes);
    let model = authority.as_ref().and_then(|a| a.model.clone());
    let session_incarnation = authority
        .as_ref()
        .and_then(|a| a.session_incarnation.clone());
    let forked_from = authority.as_ref().and_then(|a| a.forked_from.clone());
    let forked_from_incarnation = authority
        .as_ref()
        .and_then(|a| a.forked_from_incarnation.clone());
    let children = authority
        .as_ref()
        .map(|a| a.children.clone())
        .unwrap_or_default();
    let mut direct_resume = None;
    if resume {
        let authority =
            authority.ok_or_else(|| format!("session {session_id:?} does not exist"))?;
        if authority.path == path
            && authority.workspace_root.as_deref() == Some(workspace_root.as_path())
        {
            direct_resume = Some((
                authority.items,
                authority.generation,
                authority.workspace_root,
            ));
        } else {
            let title_seed = authority.historical.title_seed.or_else(|| {
                first_user_item_index(&authority.items)
                    .map(|index| authority.items[..=index].to_vec())
            });
            establish_scoped_authority(
                &filesystem,
                &path,
                session_id,
                &workspace_root,
                &authority.items,
                &authority.children,
                (
                    title_seed.as_deref(),
                    reasoning_effort,
                    model.as_deref(),
                    execution_modes,
                    session_incarnation.as_deref(),
                    forked_from.as_deref(),
                    forked_from_incarnation.as_deref(),
                ),
            )?;
        }
        for legacy in authority.legacy_histories {
            let source_fs = migration_filesystem(&legacy, &lock, &migration_locks)?;
            redirect_legacy_transcript(&source_fs, &legacy, &path, session_id, &workspace_root)?;
        }
    } else if authority.is_some() {
        return Err(format!(
            "session {session_id:?} already exists; use --resume"
        ));
    }
    let (transcript, generation, stored_workspace) = if let Some(direct) = direct_resume {
        direct
    } else if resume {
        let (transcript, generation) = read_records(&path, session_id)?;
        let stored_workspace = transcript_workspace(&path, session_id)?;
        (transcript, generation, stored_workspace)
    } else {
        (Vec::new(), 0, None)
    };
    if let Some(stored) = &stored_workspace
        && stored != &workspace_root
    {
        return Err(format!(
            "session {session_id:?} belongs to workspace {}, not {}",
            stored.display(),
            workspace_root.display()
        ));
    }
    let mut options = OpenOptions::new();
    options.read(true).append(true).create(false);
    if !resume
        && fs::global()
            .try_exists(&path)
            .map_err(|error| format!("could not inspect {}: {error}", path.display()))?
    {
        return Err(format!(
            "session {session_id:?} already exists; use --resume"
        ));
    }
    // Do not publish even an atomic initial batch before other servers can
    // observe the provisional marker under the writer lease.
    let provisional = !resume && !initial_options.commit_creation;
    let strict = lock.strict_filesystem()?;
    let marked = !provisional || mark_creation(&strict, &path).is_ok();
    let created = (!resume).then(|| {
        let mut creation = CreatedTranscript::new(
            marked.then(|| path.clone()),
            filesystem.clone(),
            Some(strict),
        );
        creation.provisional = provisional;
        creation
    });
    let (
        file,
        transcript,
        generation,
        metadata,
        reasoning_effort,
        execution_modes,
        model,
        session_incarnation,
        forked_from,
        forked_from_incarnation,
        remaining_initial,
    ) = if !resume {
        let now = initial_options.stamp_items.then(Timestamp::now);
        let mut batch_items = Vec::with_capacity(initial.len());
        for mut item in initial {
            if let Some(now) = now {
                stamp_item(&mut item, now);
            }
            batch_items.push(item);
        }
        let encoded_batch = encode_initial_batch(
            session_id,
            &workspace_root,
            0,
            &metadata,
            execution_modes,
            reasoning_effort,
            &model,
            &new_session_incarnation,
            &requested_forked_from,
            &requested_forked_from_incarnation,
            &batch_items,
            initial_options.initial_settings.as_ref(),
        )?;
        // Publish the initial transcript atomically so disk-full fallback
        // never leaves an acknowledged 0-byte transcript file on disk.
        let file = if !marked {
            // A failed marker must leave this session in memory only.
            lock.check().map_err(|error| error.to_string())?;
            let _ = clear_creation_marker(&lock.strict_filesystem()?, &path);
            None
        } else {
            match filesystem
                .replace_private(&path, &encoded_batch.encoded)
                .and_then(|()| options.open_in(&filesystem, &path))
            {
                Ok(file) => Some(file),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    return Err(format!("could not open {}: {error}", path.display()));
                }
                Err(_) => {
                    lock.check().map_err(|error| error.to_string())?;
                    let _ = filesystem.abandon_best_effort();
                    None
                }
            }
        };
        let (gen_out, meta_out, modes_out, effort_out, model_out) = if file.is_some() {
            (
                encoded_batch.generation,
                encoded_batch.metadata,
                encoded_batch.execution_modes,
                encoded_batch.reasoning_effort,
                encoded_batch.model,
            )
        } else {
            (
                generation,
                metadata,
                execution_modes,
                reasoning_effort,
                model,
            )
        };
        (
            file,
            batch_items,
            gen_out,
            meta_out,
            effort_out,
            modes_out,
            model_out,
            encoded_batch.session_incarnation,
            encoded_batch.forked_from,
            encoded_batch.forked_from_incarnation,
            Vec::new(),
        )
    } else {
        let file = match options.open_in(&filesystem, &path) {
            Ok(file) => Some(file),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(format!("could not open {}: {error}", path.display()));
            }
            Err(_) => {
                lock.check().map_err(|error| error.to_string())?;
                let _ = filesystem.abandon_best_effort();
                None
            }
        };
        (
            file,
            transcript,
            generation,
            metadata,
            reasoning_effort,
            execution_modes,
            model,
            session_incarnation,
            forked_from,
            forked_from_incarnation,
            initial,
        )
    };
    let append_path = canonical_sibling_path(&path);
    let writer = Writer {
        session_id: session_id.into(),
        generation,
        metadata,
        path,
        append_path,
        workspace_root,
        file,
        persistence_error: None,
        lock,
        legacy_locks: migration_locks,
        created,
        publication: None,
        reasoning_effort,
        execution_modes,
        model,
        session_incarnation,
        forked_from,
        forked_from_incarnation,
    };
    let mut finish_options = initial_options;
    if !resume {
        finish_options.initial_settings = None;
    }
    finish_open(
        writer,
        transcript,
        children,
        remaining_initial,
        resume,
        stored_workspace.is_none(),
        finish_options,
    )
}

fn finish_open(
    mut writer: Writer,
    mut transcript: Vec<Item>,
    children: Vec<DurableChild>,
    initial: Vec<Item>,
    resume: bool,
    bind_workspace: bool,
    initial_options: InitialTranscriptOptions,
) -> Result<OpenSession, String> {
    if resume && bind_workspace {
        let refs: Vec<&Item> = transcript.iter().collect();
        writer.replace(&refs)?;
    }
    if !resume {
        let mut batch_items = Vec::with_capacity(initial.len());
        let now = initial_options.stamp_items.then(Timestamp::now);
        for mut item in initial {
            if let Some(now) = now {
                stamp_item(&mut item, now);
            }
            batch_items.push(item);
        }
        writer.append_initial_batch(&batch_items, initial_options.initial_settings.as_ref())?;
        transcript.extend(batch_items);
    }
    // Nothing guards a transcript between sessions: it is a plain file a user
    // can edit, truncate, or lose a write from, and a tool call left unanswered
    // by any of that is history no provider will accept again. The repair is
    // written back here, under the lock this session just took, so the stored
    // transcript is sound rather than repaired anew on every read. Appending
    // keeps the file append-only; the in-memory copy carries each result next
    // to its own call.
    for item in crate::transcript::repair_unanswered_tool_calls(&mut transcript) {
        writer.append(&item)?;
    }
    if initial_options.commit_creation {
        // Confirm reclamation under the writer lease, including after a crash.
        clear_creation_marker(&writer.lock.strict_filesystem()?, &writer.path)?;
        writer.commit_creation()?;
    }
    Ok(OpenSession {
        reasoning_effort: writer.reasoning_effort,
        execution_modes: writer.execution_modes,
        model: writer.model.clone(),
        session_incarnation: writer.session_incarnation.clone(),
        forked_from: writer.forked_from.clone(),
        forked_from_incarnation: writer.forked_from_incarnation.clone(),
        children,
        transcript,
        observer: SessionObserver(
            Arc::new(Mutex::new(writer)),
            Arc::new(AtomicU64::new(0)),
            tokio::sync::watch::Sender::new(MetadataVersion::default()),
        ),
    })
}

impl SessionObserver {
    fn notify_metadata_changed(&self) {
        self.2.send_modify(|version| {
            version.all = version.all.wrapping_add(1);
            version.urgent = version.urgent.wrapping_add(1);
        });
    }

    fn notify_transcript_appended(&self) {
        self.2.send_modify(|version| {
            version.all = version.all.wrapping_add(1);
        });
    }

    pub(crate) fn subscribe_metadata_changes(
        &self,
    ) -> tokio::sync::watch::Receiver<MetadataVersion> {
        self.2.subscribe()
    }

    pub(crate) fn metadata_watch_path(&self) -> Option<PathBuf> {
        let writer = self.0.lock().ok()?;
        let directory = writer.path.parent()?;
        Some(metadata_path(directory, &writer.session_id))
    }

    fn metadata_writer_unlocked_check(&self) -> Result<std::sync::MutexGuard<'_, Writer>, String> {
        let writer = self
            .0
            .lock()
            .map_err(|_| "session transcript writer poisoned".to_string())?;
        if writer
            .publication
            .as_ref()
            .is_some_and(|published| !published.load(Ordering::Acquire))
        {
            return Err("session creation is awaiting publication".into());
        }
        if let Some(error) = &writer.persistence_error {
            return Err(format!("session transcript is not durable: {error}"));
        }
        if writer.file.is_none() {
            return Err("session transcript persistence was disabled".into());
        }
        Self::check_metadata_scope()?;
        Ok(writer)
    }

    // Another writer can abandon the shared buffering domain while our file
    // remains Some. Never reconstruct history during a metadata operation.
    fn check_metadata_scope() -> Result<(), String> {
        if matches!(
            fs::best_effort_global().best_effort_status(),
            Some(fs::BestEffortStatus::Dropped | fs::BestEffortStatus::Poisoned)
        ) {
            return Err("session transcript persistence scope was lost".into());
        }
        Ok(())
    }

    /// Only the transcript owner writes the generated title. Manual renames use
    /// a separate file and win regardless of write or buffered replay order.
    pub(crate) fn save_generated_title(&self, title: &str) -> Result<(), String> {
        let title = normalize_generated_title(title)?;
        let (filesystem, path, session_incarnation) = {
            let mut writer = self.metadata_writer_unlocked_check()?;
            if !writer.legacy_locks.is_empty() {
                writer.check_ownership()?;
            }
            let filesystem = writer.lock.sidecar_filesystem()?;
            let directory = writer
                .path
                .parent()
                .ok_or("session transcript has no parent")?;
            (
                filesystem,
                generated_title_path(directory, &writer.session_id),
                writer
                    .session_incarnation
                    .clone()
                    .ok_or("session has no incarnation")?,
            )
        };
        let bytes = serde_json::to_vec(&GeneratedTitle {
            session_incarnation,
            title,
        })
        .map_err(|error| error.to_string())?;
        filesystem
            .replace_private_data(path, &bytes)
            .map_err(|error| error.to_string())?;
        self.notify_metadata_changed();
        Ok(())
    }

    /// Reads only the writer summary, title sidecars, and file metadata.
    /// Does not discover sessions or parse transcripts, including for subagents.
    pub(crate) fn metadata(&self) -> Result<LiveSessionInfo, String> {
        let (mut metadata, path, session_id, incarnation, primary_fs) = {
            let mut writer = self.metadata_writer_unlocked_check()?;
            if !writer.legacy_locks.is_empty() {
                // Rare legacy-resume path: keep full ownership check under lock.
                writer.check_ownership()?;
                let filesystem = fs::best_effort_global();
                let mut metadata = writer.metadata.clone();
                let (title, modified) = live_title_and_modified_for(
                    filesystem,
                    &writer.path,
                    &writer.session_id,
                    writer.session_incarnation.as_deref(),
                );
                metadata.title = title.or(metadata.title);
                let file_updated = modified
                    .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
                    .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
                    .unwrap_or(0);
                metadata.updated_at = metadata.updated_at.max(file_updated);
                writer.check_ownership()?;
                Self::check_metadata_scope()?;
                return Ok(metadata);
            }
            let primary_fs = writer.lock.sidecar_filesystem()?;
            (
                writer.metadata.clone(),
                writer.append_path.clone(),
                writer.session_id.clone(),
                writer.session_incarnation.clone(),
                primary_fs,
            )
        };
        // Perform sidecar and lease I/O outside the writer mutex so foreground
        // transcript appends never block behind metadata refreshes. On clean
        // disk, combine the lease verification and sidecar/mtime read into a
        // single fresh root traversal.
        let (title, modified) = if let Some(directory) = path.parent()
            && let Some((sidecar, modified)) = primary_fs
                .read_leased_sidecar_snapshot(
                    &path,
                    &metadata_path(directory, &session_id),
                    incarnation
                        .as_deref()
                        .map(|_| generated_title_path(directory, &session_id))
                        .as_deref(),
                )
                .map_err(|error| format!("session lock was lost: {error}"))?
        {
            match sidecar {
                fs::Sidecar::Preferred(bytes) => {
                    if let Some(title) = decode_display_name(&bytes) {
                        (Some(title), Some(modified))
                    } else {
                        let filesystem = fs::best_effort_global();
                        let pair = live_title_and_modified_for(
                            filesystem,
                            &path,
                            &session_id,
                            incarnation.as_deref(),
                        );
                        primary_fs
                            .check_lease()
                            .map_err(|error| format!("session lock was lost: {error}"))?;
                        pair
                    }
                }
                fs::Sidecar::Alternate(bytes) => (
                    incarnation
                        .as_deref()
                        .and_then(|id| decode_generated_title(&bytes, id)),
                    Some(modified),
                ),
                fs::Sidecar::Missing => (None, Some(modified)),
            }
        } else {
            let filesystem = fs::best_effort_global();
            let pair =
                live_title_and_modified_for(filesystem, &path, &session_id, incarnation.as_deref());
            // Sidecar/metadata I/O can itself discover loss, and another writer can
            // abandon the domain during these reads. The final ownership and scope
            // check is the read's linearization point; subsequent loss invalidates
            // future reads.
            primary_fs
                .check_lease()
                .map_err(|error| format!("session lock was lost: {error}"))?;
            pair
        };
        let file_updated = modified
            .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
            .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0);
        {
            let writer = self.metadata_writer_unlocked_check()?;
            if !primary_fs.same_lease(&writer.lock.lease) || !writer.legacy_locks.is_empty() {
                writer.check_ownership()?;
            }
            metadata.updated_at = metadata
                .updated_at
                .max(writer.metadata.updated_at)
                .max(file_updated);
            metadata.title = title
                .or(metadata.title)
                .or_else(|| writer.metadata.title.clone());
        }
        Self::check_metadata_scope()?;
        Ok(metadata)
    }

    /// Require all accepted transcript records to reach disk before close succeeds.
    /// The writer lock excludes append/replace and lease transitions during this
    /// barrier. Poison isolates the writer; no guard crosses an await or callback.
    pub(crate) fn checkpoint(&self) -> Result<(), String> {
        let mut writer = self
            .0
            .lock()
            .map_err(|_| "session transcript writer poisoned".to_string())?;
        if let Some(error) = &writer.persistence_error {
            return Err(format!("session transcript is not durable: {error}"));
        }
        writer.ensure_lock()?;
        if writer.file.is_none() {
            return Err("session transcript persistence was disabled".into());
        }
        writer
            .lock
            .filesystem()?
            .sync_file_barrier(&writer.path)
            .map_err(|error| format!("session transcript is not durable: {error}"))
    }

    /// Records both execution flags with the same best-effort semantics as reasoning effort.
    pub(crate) fn set_execution_modes(&self, modes: crate::ExecutionModes) -> Result<(), String> {
        let result = self
            .0
            .lock()
            .map_err(|_| "session transcript writer poisoned".to_string())?
            .set_execution_modes(modes);
        if result.is_ok() {
            self.notify_metadata_changed();
        }
        result
    }

    /// Best-effort records reasoning effort without changing transcript items.
    /// Storage buffering or loss follows ordinary transcript persistence semantics.
    pub(crate) fn set_reasoning_effort(
        &self,
        effort: Option<crate::ReasoningEffort>,
    ) -> Result<(), String> {
        let result = self
            .0
            .lock()
            .map_err(|_| "session transcript writer poisoned".to_string())?
            .set_reasoning_effort(effort);
        if result.is_ok() {
            self.notify_metadata_changed();
        }
        result
    }

    /// Records the session's model id without changing transcript items.
    /// Follows the same best-effort persistence semantics as reasoning effort.
    pub(crate) fn set_model(&self, model: &str) -> Result<(), String> {
        let result = self
            .0
            .lock()
            .map_err(|_| "session transcript writer poisoned".to_string())?
            .set_model(model);
        if result.is_ok() {
            self.notify_metadata_changed();
        }
        result
    }

    /// Atomically records the session's model id and reasoning effort in one record.
    pub(crate) fn set_model_and_reasoning_effort(
        &self,
        model: &str,
        effort: Option<crate::ReasoningEffort>,
    ) -> Result<(), String> {
        let result = self
            .0
            .lock()
            .map_err(|_| "session transcript writer poisoned".to_string())?
            .set_model_and_reasoning_effort(model, effort);
        if result.is_ok() {
            self.notify_metadata_changed();
        }
        result
    }

    /// Atomically records initial execution modes, reasoning effort, and model in one record.
    pub(crate) fn set_initial_settings(
        &self,
        modes: crate::ExecutionModes,
        effort: Option<crate::ReasoningEffort>,
        model: &str,
    ) -> Result<(), String> {
        let result = self
            .0
            .lock()
            .map_err(|_| "session transcript writer poisoned".to_string())?
            .set_initial_settings(modes, effort, model);
        if result.is_ok() {
            self.notify_metadata_changed();
        }
        result
    }

    /// Appends parent-owned child state under the transcript lease and generation lock.
    /// Unlike ordinary transcript output, child lifecycle writes require disk.
    /// No registry callback runs while this writer guard is held; poison is isolation.
    pub(crate) fn persist_child(&self, child: &DurableChild) -> Result<(), String> {
        let result = self
            .0
            .lock()
            .map_err(|_| "session transcript writer poisoned".to_string())?
            .persist_child(child);
        if result.is_ok() {
            self.notify_metadata_changed();
        }
        result
    }

    pub(crate) fn prepare_creation(&self) -> Result<PreparedCreation, String> {
        let published = Arc::new(AtomicBool::new(false));
        let mut writer = self
            .0
            .lock()
            .map_err(|_| "session transcript writer poisoned".to_string())?;
        // Validate/reconstruct before extracting cleanup. From this point until
        // commit, all shared writer APIs reject mutation without touching I/O.
        writer.ensure_lock()?;
        let created = writer
            .created
            .take()
            .ok_or_else(|| "session creation is not available for publication".to_string())?;
        writer.publication = Some(Arc::clone(&published));
        Ok(PreparedCreation { created, published })
    }

    pub(crate) fn commit_creation(&self) -> Result<(), String> {
        // Creation publication still requires trustworthy writer state. These
        // result-bearing APIs isolate poison; the observer trait below instead
        // skips persistence without interrupting the in-memory transcript.
        let result = self
            .0
            .lock()
            .map_err(|_| "session transcript writer poisoned".to_string())?
            .commit_creation();
        if result.is_ok() {
            self.notify_metadata_changed();
        }
        result
    }

    /// Monotonic counter incremented before every transcript replacement so
    /// append-only observers (such as fork-cursor digest caches) can detect
    /// rewrites without locking the writer.
    pub(crate) fn replace_generation_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.1)
    }

    /// Best-effort records a complete transcript replacement produced by a mutator.
    /// Existing append records remain intact, while readers treat this record as
    /// a new canonical snapshot.
    pub fn replace(&self, transcript: &[Item]) -> Result<(), String> {
        self.replace_items(transcript.iter())
    }

    pub(crate) fn replace_items<'a>(
        &self,
        items: impl Iterator<Item = &'a Item>,
    ) -> Result<(), String> {
        self.1.fetch_add(1, Ordering::AcqRel);
        let filtered: Vec<&Item> = items
            .filter(|item| !crate::protocols::acp::model_switch::is_compact_marker(item))
            .collect();
        if filtered.is_empty() {
            return Err("cannot persist an empty transcript replacement".into());
        }
        let result = self
            .0
            .lock()
            .map_err(|_| "session transcript writer poisoned".to_string())?
            .replace(&filtered);
        if result.is_ok() {
            self.notify_metadata_changed();
        }
        result
    }
}

/// In-memory transcript of a session without durable storage, kept so its
/// conversation can still be forked.
#[derive(Clone)]
pub(crate) struct TransientTranscript(Arc<Mutex<Vec<Arc<Item>>>>);

impl TransientTranscript {
    pub(crate) fn new(transcript: Vec<Item>) -> Self {
        Self(Arc::new(Mutex::new(
            transcript.into_iter().map(Arc::new).collect(),
        )))
    }

    pub(crate) fn snapshot(&self) -> Vec<Item> {
        let items = self.0.lock().map(|items| items.clone()).unwrap_or_default();
        items.into_iter().map(Arc::unwrap_or_clone).collect()
    }

    pub(crate) fn replace(&self, transcript: &[Arc<Item>]) {
        // Prepare before locking; publish one complete snapshot and drop the
        // displaced items only after releasing the guard. Poison isolates the
        // mirror, just as it does for append and snapshot operations.
        let replacement = transcript.to_vec();
        let previous = if let Ok(mut items) = self.0.lock() {
            Some(std::mem::replace(&mut *items, replacement))
        } else {
            None
        };
        drop(previous);
    }
}

impl TranscriptObserver for TransientTranscript {
    fn on_transcript_replaced(&self, _session_id: &agentkit_core::SessionId, items: &[Arc<Item>]) {
        self.replace(items);
    }

    fn on_transcript_event(&self, event: TranscriptEvent<'_>) {
        if let Ok(mut items) = self.0.lock() {
            items.push(Arc::clone(event.item));
        }
    }
}

impl TranscriptObserver for SessionObserver {
    fn on_transcript_replaced(&self, session_id: &agentkit_core::SessionId, items: &[Arc<Item>]) {
        // The driver calls this only after committing its staged transcript.
        // As with appends, storage is best-effort and cannot roll back that
        // commit. Keep the existing loss-domain semantics; report rejected
        // writes rather than claiming that the replacement reached disk.
        if let Err(error) = self.replace_items(items.iter().map(Arc::as_ref)) {
            tracing::warn!(%session_id, %error, "could not persist committed transcript replacement");
        }
    }

    fn on_transcript_event(&self, event: TranscriptEvent<'_>) {
        // Synthetic switch-compaction markers are internal triggers, never durable user history.
        if crate::protocols::acp::model_switch::is_compact_marker(event.item) {
            return;
        }
        // Persistence must not prevent the loop from committing its in-memory
        // transcript. Poison still isolates the writer: never recover a guard
        // whose file or lease transition may have been interrupted.
        let (appended, title_changed) = if let Ok(mut writer) = self.0.lock() {
            let had_title = writer.metadata.title.is_some();
            match writer.append(event.item) {
                Ok(()) => (true, !had_title && writer.metadata.title.is_some()),
                Err(error) => {
                    writer.persistence_error.get_or_insert(error);
                    (false, false)
                }
            }
        } else {
            (false, false)
        };
        if appended {
            if title_changed {
                self.notify_metadata_changed();
            } else {
                self.notify_transcript_appended();
            }
        }
    }
}

fn canonical_sibling_path(path: &Path) -> PathBuf {
    path.parent()
        .and_then(|parent| fs::global().canonicalize(parent).ok())
        .and_then(|dir| Some(dir.join(path.file_name()?)))
        .unwrap_or_else(|| path.to_path_buf())
}

fn live_title_and_modified_for(
    filesystem: &Fs,
    path: &Path,
    session_id: &str,
    incarnation: Option<&str>,
) -> (Option<String>, Option<SystemTime>) {
    let read_modified = || filesystem.metadata(path).and_then(|m| m.modified()).ok();
    let Some(directory) = path.parent() else {
        return (None, read_modified());
    };
    let generated = generated_title_path(directory, session_id);
    let read_generated = || {
        read_generated_title(filesystem, &generated, incarnation)
            .ok()
            .flatten()
    };
    if let Some((sidecar, modified)) = filesystem.read_sidecar_snapshot(
        path,
        &metadata_path(directory, session_id),
        incarnation.map(|_| generated.as_path()),
    ) {
        let title = match sidecar {
            fs::Sidecar::Preferred(bytes) => {
                let Some(title) = decode_display_name(&bytes) else {
                    return (read_generated(), read_modified());
                };
                Some(title)
            }
            fs::Sidecar::Alternate(bytes) => {
                incarnation.and_then(|id| decode_generated_title(&bytes, id))
            }
            fs::Sidecar::Missing => None,
        };
        return (title, Some(modified));
    }
    let title = read_display_name_with(filesystem, directory, session_id).or_else(read_generated);
    (title, read_modified())
}

impl Writer {
    fn set_execution_modes(&mut self, modes: crate::ExecutionModes) -> Result<(), String> {
        self.ensure_lock()?;
        if self.execution_modes == Some(modes) {
            return Ok(());
        }
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| "session generation overflowed".to_string())?;
        let mut record = RecordRef::new(
            EXECUTION_SCHEMA_VERSION,
            &self.session_id,
            generation,
            Some(&self.workspace_root),
        );
        record.execution_modes = Some(modes);
        let encoded = encode_record_ref(&record)?;
        self.write_encoded_record(encoded, self.metadata.clone(), generation)?;
        self.execution_modes = Some(modes);
        Ok(())
    }

    fn set_reasoning_effort(
        &mut self,
        effort: Option<crate::ReasoningEffort>,
    ) -> Result<(), String> {
        self.ensure_lock()?;
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| "session generation overflowed".to_string())?;
        let effort_text = recorded_effort(effort);
        let mut record = RecordRef::new(
            EXECUTION_SCHEMA_VERSION,
            &self.session_id,
            generation,
            Some(&self.workspace_root),
        );
        record.reasoning_effort = Some(&effort_text);
        let encoded = encode_record_ref(&record)?;
        self.write_encoded_record(encoded, self.metadata.clone(), generation)?;
        self.reasoning_effort = Some(effort);
        Ok(())
    }

    fn set_model(&mut self, model: &str) -> Result<(), String> {
        if self.model.as_deref() == Some(model) {
            return Ok(());
        }
        self.ensure_lock()?;
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| "session generation overflowed".to_string())?;
        let mut record = RecordRef::new(
            MODEL_SCHEMA_VERSION,
            &self.session_id,
            generation,
            Some(&self.workspace_root),
        );
        record.model = Some(model);
        let encoded = encode_record_ref(&record)?;
        self.write_encoded_record(encoded, self.metadata.clone(), generation)?;
        self.model = Some(model.into());
        Ok(())
    }

    fn set_model_and_reasoning_effort(
        &mut self,
        model: &str,
        effort: Option<crate::ReasoningEffort>,
    ) -> Result<(), String> {
        let model_changed = self.model.as_deref() != Some(model);
        let effort_changed = self.reasoning_effort != Some(effort);
        if !model_changed && !effort_changed {
            return Ok(());
        }
        self.ensure_lock()?;
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| "session generation overflowed".to_string())?;
        let effort_text = effort_changed.then(|| recorded_effort(effort));
        let mut record = RecordRef::new(
            if effort_changed {
                EXECUTION_SCHEMA_VERSION
            } else {
                MODEL_SCHEMA_VERSION
            },
            &self.session_id,
            generation,
            Some(&self.workspace_root),
        );
        record.reasoning_effort = effort_text.as_deref();
        record.model = model_changed.then_some(model);
        let encoded = encode_record_ref(&record)?;
        self.write_encoded_record(encoded, self.metadata.clone(), generation)?;
        if model_changed {
            self.model = Some(model.into());
        }
        if effort_changed {
            self.reasoning_effort = Some(effort);
        }
        Ok(())
    }

    fn set_initial_settings(
        &mut self,
        modes: crate::ExecutionModes,
        effort: Option<crate::ReasoningEffort>,
        model: &str,
    ) -> Result<(), String> {
        self.ensure_lock()?;
        let modes_changed = self.execution_modes != Some(modes);
        let model_changed = self.model.as_deref() != Some(model);
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| "session generation overflowed".to_string())?;
        let effort_text = recorded_effort(effort);
        let mut record = RecordRef::new(
            EXECUTION_SCHEMA_VERSION,
            &self.session_id,
            generation,
            Some(&self.workspace_root),
        );
        record.reasoning_effort = Some(&effort_text);
        record.execution_modes = modes_changed.then_some(modes);
        record.model = model_changed.then_some(model);
        let encoded = encode_record_ref(&record)?;
        self.write_encoded_record(encoded, self.metadata.clone(), generation)?;
        if modes_changed {
            self.execution_modes = Some(modes);
        }
        self.reasoning_effort = Some(effort);
        if model_changed {
            self.model = Some(model.into());
        }
        Ok(())
    }

    fn persist_child(&mut self, child: &DurableChild) -> Result<(), String> {
        child.validate()?;
        self.ensure_lock()?;
        if self.file.is_none() {
            return Err("child recovery requires available transcript storage".into());
        }
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| "session generation overflowed".to_string())?;
        let mut record = RecordRef::new(
            CHILD_SCHEMA_VERSION,
            &self.session_id,
            generation,
            Some(&self.workspace_root),
        );
        record.child = Some(child);
        let encoded = encode_record_ref(&record)?;
        self.write_encoded_record(encoded, self.metadata.clone(), generation)?;
        if self.file.is_none() {
            return Err("child checkpoint could not be persisted".into());
        }
        // Unlike ordinary best-effort transcript output, a lifecycle checkpoint
        // must reach disk with a full barrier before a mutable prompt or
        // explicit deletion proceeds.
        self.lock
            .filesystem()?
            .sync_file_barrier(&self.path)
            .map_err(|error| format!("child checkpoint is not durable: {error}"))
    }

    fn commit_creation(&mut self) -> Result<(), String> {
        if self
            .publication
            .as_ref()
            .is_some_and(|published| !published.load(Ordering::Acquire))
        {
            return Err("session creation is awaiting publication".into());
        }
        self.check_ownership()?;
        if let Some(created) = self.created.take() {
            created.keep();
        }
        Ok(())
    }

    fn append(&mut self, item: &Item) -> Result<(), String> {
        if item.created_at.is_none() {
            return Err("transcript item missing created_at before persistence".into());
        }
        self.append_snapshot_item(item)
    }

    fn append_snapshot_item(&mut self, item: &Item) -> Result<(), String> {
        if self.file.is_none()
            || !self.legacy_locks.is_empty()
            || self
                .publication
                .as_ref()
                .is_some_and(|flag| !flag.load(Ordering::Acquire))
        {
            self.ensure_lock()?;
            if self.file.is_none() {
                return Ok(());
            }
            let (encoded, metadata, generation) = self.prepare_snapshot_item(item)?;
            return self.write_encoded_record(encoded, metadata, generation);
        }
        // Encoding prepares only local values. Reconstruction can replace the
        // lease and file but does not advance generation or change metadata.
        let (encoded, metadata, generation) = match self.prepare_snapshot_item(item) {
            Ok(record) => record,
            Err(error) => {
                self.ensure_lock()?;
                return Err(error);
            }
        };
        if let Some(file) = &self.file {
            match file.try_append_guarded(&self.lock.lease, &self.append_path, &encoded) {
                Ok(fs::GuardedAppend::Fallback) => {}
                Ok(fs::GuardedAppend::LeaseFailed(error)) => {
                    return self.retire_record(format!("session lock was lost: {error}"));
                }
                Err(error) => {
                    return self.retire_record(format!(
                        "could not inspect {}: {error}",
                        self.path.display()
                    ));
                }
                Ok(fs::GuardedAppend::Attempted(result)) => {
                    self.finish_record(result.is_ok(), metadata, generation);
                    return Ok(());
                }
            }
        }
        self.ensure_lock()?;
        self.write_encoded_record(encoded, metadata, generation)
    }

    fn prepare_snapshot_item(
        &self,
        item: &Item,
    ) -> Result<(Vec<u8>, LiveSessionInfo, u64), String> {
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| "session generation overflowed".to_string())?;
        let mut metadata = self.metadata.clone();
        if metadata.title.is_none() {
            metadata.title = first_user_text_in_item(item).and_then(catalog_title);
        }
        if let Some(timestamp) = item.created_at
            && timestamp.0 <= MAX_RFC3339_MILLIS
        {
            metadata.updated_at = metadata.updated_at.max(timestamp.0);
        }
        let mut record = RecordRef::new(
            SCHEMA_VERSION,
            &self.session_id,
            generation,
            Some(&self.workspace_root),
        );
        record.item = Some(item);
        let encoded = encode_record_ref(&record)?;
        Ok((encoded, metadata, generation))
    }

    fn replace(&mut self, transcript: &[&Item]) -> Result<(), String> {
        self.ensure_lock()?;
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| "session generation overflowed".to_string())?;
        let mut metadata =
            LiveSessionInfo::from_items(&HistoricalSummary::default(), transcript.iter().copied());
        metadata.title = self.metadata.title.clone().or(metadata.title);
        let mut record = RecordRef::new(
            SCHEMA_VERSION,
            &self.session_id,
            generation,
            Some(&self.workspace_root),
        );
        record.replacement = Some(transcript);
        let encoded = encode_record_ref(&record)?;
        self.write_encoded_record(encoded, metadata, generation)
    }

    fn append_initial_batch(
        &mut self,
        items: &[Item],
        initial_settings: Option<&InitialSettings>,
    ) -> Result<(), String> {
        self.ensure_lock()?;
        if items.is_empty() && initial_settings.is_none() {
            return Ok(());
        }
        let batch = encode_initial_batch(
            &self.session_id,
            &self.workspace_root,
            self.generation,
            &self.metadata,
            self.execution_modes,
            self.reasoning_effort,
            &self.model,
            &self.session_incarnation,
            &self.forked_from,
            &self.forked_from_incarnation,
            items,
            initial_settings,
        )?;
        let Some(file) = self.file.as_mut() else {
            return Ok(());
        };
        if file
            .write_all(&batch.encoded)
            .and_then(|_| file.sync_data())
            .is_err()
        {
            let _ = fs::best_effort_global().abandon_best_effort();
            self.file = None;
            return Ok(());
        }
        self.generation = batch.generation;
        self.metadata = batch.metadata;
        self.execution_modes = batch.execution_modes;
        self.reasoning_effort = batch.reasoning_effort;
        self.model = batch.model;
        self.session_incarnation = batch.session_incarnation;
        self.forked_from = batch.forked_from;
        self.forked_from_incarnation = batch.forked_from_incarnation;
        Ok(())
    }

    fn write_encoded_record(
        &mut self,
        encoded: Vec<u8>,
        metadata: LiveSessionInfo,
        generation: u64,
    ) -> Result<(), String> {
        let Some(file) = self.file.as_mut() else {
            return Ok(());
        };
        let success = file.append_durable(&encoded).is_ok();
        self.finish_record(success, metadata, generation);
        Ok(())
    }

    fn finish_record(&mut self, success: bool, metadata: LiveSessionInfo, generation: u64) {
        // A failed append can include a partial record. Abandon the whole loss
        // domain before allowing any later generation to reach persistence.
        if !success {
            let _ = fs::best_effort_global().abandon_best_effort();
            self.file = None;
            return;
        }
        self.generation = generation;
        self.metadata = metadata;
    }

    fn check_ownership(&self) -> Result<(), String> {
        self.lock.check().map_err(|error| error.to_string())?;
        for lock in &self.legacy_locks {
            lock.check().map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    fn ensure_lock(&mut self) -> Result<(), String> {
        if self
            .publication
            .as_ref()
            .is_some_and(|published| !published.load(Ordering::Acquire))
        {
            return Err("session creation is awaiting publication".into());
        }
        if self.file.is_none() {
            return self.check_ownership();
        }
        if matches!(
            fs::best_effort_global().best_effort_status(),
            Some(fs::BestEffortStatus::Dropped | fs::BestEffortStatus::Poisoned)
        ) {
            self.file = None;
            return self.check_ownership();
        }
        for lock in &self.legacy_locks {
            if let Err(error) = lock.check() {
                self.file = None;
                return Err(error.to_string());
            }
        }
        let result = match self.lock.check() {
            Ok(()) => match fs::best_effort_global().try_exists(&self.path) {
                Ok(true) => Ok(()),
                Ok(false) => self.reconstruct(),
                Err(error) => Err(format!(
                    "could not inspect {}: {error}",
                    self.path.display()
                )),
            },
            Err(LockError::Missing) => self.recover(),
            Err(error) => Err(error.to_string()),
        };
        result.or_else(|error| self.retire_record(error))
    }

    fn retire_record(&mut self, error: String) -> Result<(), String> {
        // The loop can advance after a skipped append or replacement. Never
        // resume this writer later against the old persisted transcript.
        self.file = None;
        if self.lock.check().is_err() {
            return Err(error);
        }
        let _ = fs::best_effort_global().abandon_best_effort();
        Ok(())
    }

    fn recover(&mut self) -> Result<(), String> {
        let directory = self
            .path
            .parent()
            .ok_or_else(|| "session transcript has no parent directory".to_string())?;
        fs::best_effort_global()
            .create_dir_all(directory)
            .map_err(|error| format!("could not recreate session directory: {error}"))?;
        let lock = SessionLock::acquire(lock_path(directory, &self.session_id), false)?;
        self.lock = lock;
        self.reconstruct()?;
        Ok(())
    }

    fn reconstruct(&mut self) -> Result<(), String> {
        let mut source = self
            .file
            .as_ref()
            .ok_or_else(|| "session persistence is disabled".to_string())?
            .try_clone()
            .and_then(|mut file| {
                file.rewind()?;
                Ok(file)
            })
            .map_err(|error| format!("could not read open session transcript: {error}"))?;
        let filesystem = self.lock.filesystem()?;
        if let Some(created) = &mut self.created {
            // Directory loss also invalidates the old guarded cleanup handles.
            let strict = self.lock.strict_filesystem()?;
            if strict.try_exists(&self.path).map_err(|e| e.to_string())? {
                return Err("session transcript already exists during reconstruction".into());
            }
            if created.provisional {
                mark_creation(&strict, &self.path).map_err(|e| e.to_string())?;
            }
            created.filesystem = filesystem.clone();
            created.cleanup = Some(strict);
        }
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create_new(true)
            .open_in(&filesystem, &self.path)
            .map_err(|error| format!("could not reconstruct {}: {error}", self.path.display()))?;
        // The caller retires persistence on any error, including failed cleanup,
        // rather than mistaking a partial reconstruction for complete history.
        if let Err(error) = io::copy(&mut source, &mut file).and_then(|_| file.sync_all()) {
            let _ = self.lock.filesystem()?.remove_file(&self.path);
            return Err(format!(
                "could not reconstruct {}: {error}",
                self.path.display()
            ));
        }
        self.file = Some(file);
        Ok(())
    }
}

enum LockError {
    Missing,
    Other(String),
}

impl std::fmt::Display for LockError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Missing => formatter.write_str("session lock was lost"),
            Self::Other(error) => formatter.write_str(error),
        }
    }
}

impl SessionLock {
    fn acquire(path: PathBuf, force: bool) -> Result<Self, String> {
        let scope = path
            .parent()
            .ok_or_else(|| "session lock has no parent".to_string())?;
        let mode = if force {
            LeaseMode::ExistingOrNew
        } else {
            LeaseMode::CreateNew
        };
        let lease = fs::global()
            .acquire_lease_with_cleanup(&path, scope, mode, true)
            .map_err(|error| {
                if error.kind() == io::ErrorKind::AlreadyExists {
                    format!("session is locked by another Kit instance ({}); use --force to override a stale lock", path.display())
                } else if error.kind() == io::ErrorKind::WouldBlock {
                    format!("session is actively locked by another Kit instance ({})", path.display())
                } else {
                    format!("could not acquire session lock {}: {error}", path.display())
                }
            })?;
        Ok(Self {
            path,
            lease,
            sidecars: None,
        })
    }

    fn strict_filesystem(&self) -> Result<Fs, String> {
        fs::global()
            .guarded(&self.lease)
            .map_err(|error| format!("session lock was lost: {error}"))
    }

    fn filesystem(&self) -> Result<Fs, String> {
        fs::best_effort_global()
            .guarded(&self.lease)
            .map_err(|error| format!("session lock was lost: {error}"))
    }

    // Cursor and generated-title writes run outside the writer mutex. Reuse
    // the guarded handle, not a validation result: append and replacement
    // both check the lease again before mutating the sidecar.
    fn sidecar_filesystem(&mut self) -> Result<Fs, String> {
        if let Some(filesystem) = &self.sidecars {
            return Ok(filesystem.clone());
        }
        let filesystem = self.filesystem()?;
        self.sidecars = Some(filesystem.clone());
        Ok(filesystem)
    }

    fn check(&self) -> Result<(), LockError> {
        self.lease.check().map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                LockError::Missing
            } else {
                LockError::Other(format!("session lock was lost: {error}"))
            }
        })
    }
}

struct EncodedInitialBatch {
    encoded: Vec<u8>,
    generation: u64,
    metadata: LiveSessionInfo,
    execution_modes: Option<crate::ExecutionModes>,
    reasoning_effort: Option<Option<crate::ReasoningEffort>>,
    model: Option<String>,
    session_incarnation: Option<String>,
    forked_from: Option<String>,
    forked_from_incarnation: Option<String>,
}

#[allow(clippy::too_many_arguments)]
fn encode_initial_batch(
    session_id: &str,
    workspace_root: &Path,
    start_generation: u64,
    start_metadata: &LiveSessionInfo,
    start_modes: Option<crate::ExecutionModes>,
    start_effort: Option<Option<crate::ReasoningEffort>>,
    start_model: &Option<String>,
    start_session_incarnation: &Option<String>,
    start_forked_from: &Option<String>,
    start_forked_from_incarnation: &Option<String>,
    items: &[Item],
    initial_settings: Option<&InitialSettings>,
) -> Result<EncodedInitialBatch, String> {
    let mut generation = start_generation;
    let mut metadata = start_metadata.clone();
    let mut encoded = Vec::new();
    let session_incarnation = start_session_incarnation.clone();
    let forked_from = start_forked_from.clone();
    let forked_from_incarnation = start_forked_from_incarnation.clone();
    if let Some(inc) = session_incarnation.as_deref() {
        validate_id(inc)?;
    }
    if let Some(parent) = forked_from.as_deref() {
        validate_id(parent)?;
        if parent == session_id {
            return Err("session cannot record itself as its fork parent".into());
        }
    }
    if let Some(parent_inc) = forked_from_incarnation.as_deref() {
        validate_id(parent_inc)?;
        if forked_from.is_none() {
            return Err("forked_from_incarnation requires forked_from".into());
        }
        if session_incarnation.as_deref() == Some(parent_inc) {
            return Err("invalid self-referential fork incarnation record".into());
        }
    }
    for item in items {
        generation = generation
            .checked_add(1)
            .ok_or_else(|| "session generation overflowed".to_string())?;
        if metadata.title.is_none() {
            metadata.title =
                catalog_text(&HistoricalSummary::default(), std::slice::from_ref(item)).0;
        }
        if let Some(timestamp) = item.created_at
            && timestamp.0 <= MAX_RFC3339_MILLIS
        {
            metadata.updated_at = metadata.updated_at.max(timestamp.0);
        }
        let first_record = generation == 1;
        let mut record =
            RecordRef::new(SCHEMA_VERSION, session_id, generation, Some(workspace_root));
        record.item = Some(item);
        if first_record {
            record.session_incarnation = session_incarnation.as_deref();
            record.forked_from = forked_from.as_deref();
            record.forked_from_incarnation = forked_from_incarnation.as_deref();
        }
        serde_json::to_writer(&mut encoded, &record)
            .map_err(|error| format!("could not encode transcript record: {error}"))?;
        encoded.push(b'\n');
    }
    let mut execution_modes = start_modes;
    let mut reasoning_effort = start_effort;
    let mut model = start_model.clone();
    if let Some(settings) = initial_settings {
        let modes_changed = execution_modes != Some(settings.execution_modes);
        let model_changed = model.as_deref() != Some(settings.model.as_str());
        generation = generation
            .checked_add(1)
            .ok_or_else(|| "session generation overflowed".to_string())?;
        let effort_text = recorded_effort(settings.reasoning_effort);
        let mut record = RecordRef::new(
            EXECUTION_SCHEMA_VERSION,
            session_id,
            generation,
            Some(workspace_root),
        );
        record.reasoning_effort = Some(&effort_text);
        record.execution_modes = modes_changed.then_some(settings.execution_modes);
        record.model = model_changed.then_some(settings.model.as_str());
        serde_json::to_writer(&mut encoded, &record)
            .map_err(|error| format!("could not encode transcript record: {error}"))?;
        encoded.push(b'\n');
        if modes_changed {
            execution_modes = Some(settings.execution_modes);
        }
        reasoning_effort = Some(settings.reasoning_effort);
        if model_changed {
            model = Some(settings.model.clone());
        }
    }
    Ok(EncodedInitialBatch {
        encoded,
        generation,
        metadata,
        execution_modes,
        reasoning_effort,
        model,
        session_incarnation,
        forked_from,
        forked_from_incarnation,
    })
}

fn stamp_item(item: &mut Item, now: Timestamp) {
    if item.created_at.is_none() {
        item.created_at = Some(now);
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChildSnapshot {
    replacement: Vec<Item>,
    children: Vec<DurableChild>,
    // Catalog context only: this is not an independently committed state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    title_seed: Option<Vec<Item>>,
}

// One delta per record, never one accumulated child map per checkpoint.
// Replay borrows these payloads and runs only when comparing authorities.
#[derive(PartialEq)]
enum HistoryEntry {
    Item(Item),
    Replacement(Vec<Item>),
    Child(Box<DurableChild>),
    Snapshot(ChildSnapshot),
    Settings,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HistorySelection {
    reasoning_effort: Option<Option<crate::ReasoningEffort>>,
    model: Option<String>,
    execution_modes: Option<crate::ExecutionModes>,
    session_incarnation: Option<String>,
    forked_from: Option<String>,
    forked_from_incarnation: Option<String>,
}

/// Controls how much pre-compaction state `read_record_lines` summarizes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HistoricalCapture {
    /// Validate transcript structure and workspace ownership without retaining
    /// parsed items in memory when ancestry comparison is not required.
    ValidateOnly,
    /// Do not summarize superseded pre-compaction states.
    None,
    /// Summarize catalog metadata (`is_subagent`, bounded `title`, latest
    /// `acp.additional_directories`) without retaining pre-compaction items.
    Catalog,
    /// Summarize `Catalog` metadata plus `title_seed` for legacy migration.
    /// When `only_if_unbound` is true, skip `title_seed` once a record binds
    /// the transcript to a workspace root.
    Migration { only_if_unbound: bool },
}

impl HistoricalCapture {
    fn for_scoped(self) -> Self {
        match self {
            Self::Migration { .. } => Self::Migration {
                only_if_unbound: true,
            },
            other => other,
        }
    }

    fn capture_title_seed(self, has_workspace_root: bool) -> bool {
        match self {
            Self::Migration { only_if_unbound } => !only_if_unbound || !has_workspace_root,
            Self::ValidateOnly | Self::None | Self::Catalog => false,
        }
    }

    fn retains_items(self) -> bool {
        self != Self::ValidateOnly
    }
}

/// Streaming summary of pre-compaction transcript states so multi-compaction
/// session reads do not retain every superseded `Vec<Item>` in memory.
#[derive(Default)]
struct HistoricalSummary {
    is_subagent: bool,
    title: Option<String>,
    title_seed: Option<Vec<Item>>,
    latest_additional_directories: Option<serde_json::Value>,
}

impl HistoricalSummary {
    fn observe_owned(
        &mut self,
        mut items: Vec<Item>,
        capture: HistoricalCapture,
        has_workspace_root: bool,
    ) {
        if matches!(
            capture,
            HistoricalCapture::ValidateOnly | HistoricalCapture::None
        ) {
            return;
        }
        if !self.is_subagent && items.iter().any(is_subagent_item) {
            self.is_subagent = true;
        }
        if self.title.is_none() {
            self.title = first_user_text(&items).and_then(catalog_title);
        }
        if capture.capture_title_seed(has_workspace_root) {
            if let Some(value) = items
                .iter()
                .rev()
                .find_map(|item| item.metadata.get("acp.additional_directories"))
            {
                self.latest_additional_directories = Some(value.clone());
            }
            if self.title_seed.is_none()
                && let Some(index) = first_user_item_index(&items)
            {
                items.truncate(index + 1);
                items.shrink_to_fit();
                self.title_seed = Some(items);
            }
        } else if let Some(value) = items
            .iter_mut()
            .rev()
            .find_map(|item| item.metadata.remove("acp.additional_directories"))
        {
            self.latest_additional_directories = Some(value);
        }
    }

    fn observe_slice(
        &mut self,
        items: &[Item],
        capture: HistoricalCapture,
        has_workspace_root: bool,
    ) {
        if matches!(
            capture,
            HistoricalCapture::ValidateOnly | HistoricalCapture::None
        ) {
            return;
        }
        if !self.is_subagent && items.iter().any(is_subagent_item) {
            self.is_subagent = true;
        }
        if self.title.is_none() {
            self.title = first_user_text(items).and_then(catalog_title);
        }
        if let Some(value) = items
            .iter()
            .rev()
            .find_map(|item| item.metadata.get("acp.additional_directories"))
        {
            self.latest_additional_directories = Some(value.clone());
        }
        if capture.capture_title_seed(has_workspace_root)
            && self.title_seed.is_none()
            && let Some(index) = first_user_item_index(items)
        {
            self.title_seed = Some(items[..=index].to_vec());
        }
    }
}

struct TranscriptHistory {
    reasoning_effort: Option<Option<crate::ReasoningEffort>>,
    execution_modes: Option<crate::ExecutionModes>,
    model: Option<String>,
    session_incarnation: Option<String>,
    forked_from: Option<String>,
    forked_from_incarnation: Option<String>,
    workspace_root: Option<PathBuf>,
    children: Vec<DurableChild>,
    ancestry: Vec<(HistoryEntry, HistorySelection)>,
    items: Vec<Item>,
    generation: u64,
    historical: HistoricalSummary,
}

enum StoredTranscript {
    History(Box<TranscriptHistory>),
    Redirect(PathBuf),
}

fn read_records(path: &Path, session_id: &str) -> Result<(Vec<Item>, u64), String> {
    read_records_following(fs::best_effort_global(), path, session_id, 0)
}

fn read_records_following(
    filesystem: &Fs,
    path: &Path,
    session_id: &str,
    redirects: usize,
) -> Result<(Vec<Item>, u64), String> {
    match read_records_direct_in(filesystem, path, session_id)? {
        StoredTranscript::History(history) => Ok((history.items, history.generation)),
        StoredTranscript::Redirect(target) => {
            if redirects >= 4 || target.file_name() != path.file_name() || !target.is_absolute() {
                return Err(format!("invalid session redirect in {}", path.display()));
            }
            read_records_following(filesystem, &target, session_id, redirects + 1)
        }
    }
}

fn read_records_direct(path: &Path, session_id: &str) -> Result<StoredTranscript, String> {
    read_records_direct_in(fs::best_effort_global(), path, session_id)
}

fn read_records_direct_in(
    filesystem: &Fs,
    path: &Path,
    session_id: &str,
) -> Result<StoredTranscript, String> {
    if let Some(reader) = filesystem
        .open_clean_native_reader(path)
        .map_err(|error| format!("could not read {}: {error}", path.display()))?
    {
        return read_record_stream(
            path,
            session_id,
            BufReader::with_capacity(TRANSCRIPT_READ_BUFFER_BYTES, reader),
            false,
            HistoricalCapture::None,
        )
        .map(|(_, transcript)| transcript);
    }
    let file = File::open_in(filesystem, path)
        .map_err(|error| format!("could not read {}: {error}", path.display()))?;
    read_record_stream(
        path,
        session_id,
        BufReader::with_capacity(TRANSCRIPT_READ_BUFFER_BYTES, file),
        false,
        HistoricalCapture::None,
    )
    .map(|(_, transcript)| transcript)
}

#[cfg(test)]
fn read_records_bytes(
    path: &Path,
    session_id: &str,
    bytes: &[u8],
) -> Result<StoredTranscript, String> {
    read_records_bytes_with_options(path, session_id, bytes, true, HistoricalCapture::Catalog)
        .map(|(_, transcript)| transcript)
}

fn read_records_bytes_with_options(
    path: &Path,
    session_id: &str,
    bytes: &[u8],
    capture_ancestry: bool,
    historical_capture: HistoricalCapture,
) -> Result<(Option<PathBuf>, StoredTranscript), String> {
    let text = std::str::from_utf8(bytes)
        .map_err(|error| format!("invalid transcript {}: {error}", path.display()))?;
    let mut acc = RecordAccumulator::new(path, session_id, capture_ancestry, historical_capture);
    for (index, line) in text.lines().enumerate() {
        acc.push_line(index, line)?;
    }
    acc.finish()
}

fn trim_line_ending(line: &str) -> &str {
    let line = line.strip_suffix('\n').unwrap_or(line);
    line.strip_suffix('\r').unwrap_or(line)
}

fn read_record_stream<R: BufRead>(
    path: &Path,
    session_id: &str,
    mut reader: R,
    capture_ancestry: bool,
    historical_capture: HistoricalCapture,
) -> Result<(Option<PathBuf>, StoredTranscript), String> {
    let mut acc = RecordAccumulator::new(path, session_id, capture_ancestry, historical_capture);
    let mut line = String::new();
    let mut index = 0usize;
    loop {
        line.clear();
        let read = reader
            .read_line(&mut line)
            .map_err(|error| format!("could not read transcript line {}: {error}", index + 1))?;
        if read == 0 {
            break;
        }
        acc.push_line(index, trim_line_ending(&line))?;
        index += 1;
    }
    acc.finish()
}

struct RecordAccumulator<'a> {
    path: &'a Path,
    session_id: &'a str,
    capture_ancestry: bool,
    historical_capture: HistoricalCapture,
    retain_items: bool,
    items: Vec<Item>,
    has_items: bool,
    children: BTreeMap<String, DurableChild>,
    ancestry: Vec<(HistoryEntry, HistorySelection)>,
    reasoning_effort: Option<Option<crate::ReasoningEffort>>,
    execution_modes: Option<crate::ExecutionModes>,
    model: Option<String>,
    session_incarnation: Option<String>,
    forked_from: Option<String>,
    forked_from_incarnation: Option<String>,
    workspace_root: Option<PathBuf>,
    expected: u64,
    historical: HistoricalSummary,
    redirect: Option<PathBuf>,
}

impl<'a> RecordAccumulator<'a> {
    fn new(
        path: &'a Path,
        session_id: &'a str,
        capture_ancestry: bool,
        historical_capture: HistoricalCapture,
    ) -> Self {
        Self {
            path,
            session_id,
            capture_ancestry,
            historical_capture,
            retain_items: capture_ancestry || historical_capture.retains_items(),
            items: Vec::new(),
            has_items: false,
            children: BTreeMap::new(),
            ancestry: Vec::new(),
            reasoning_effort: None,
            execution_modes: None,
            model: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
            workspace_root: None,
            expected: 1,
            historical: HistoricalSummary::default(),
            redirect: None,
        }
    }

    fn push_line(&mut self, index: usize, line: &str) -> Result<(), String> {
        let record: RecordBorrow<'_> = serde_json::from_str(line)
            .map_err(|error| format!("invalid transcript line {}: {error}", index + 1))?;
        if !matches!(
            record.schema_version,
            LEGACY_SCHEMA_VERSION
                | PREVIOUS_SCHEMA_VERSION
                | SCHEMA_VERSION
                | REDIRECT_SCHEMA_VERSION
                | CHILD_SCHEMA_VERSION
                | REASONING_SCHEMA_VERSION
                | MODEL_SCHEMA_VERSION
                | EXECUTION_SCHEMA_VERSION
        ) {
            return Err(format!(
                "unsupported session schema version {} on line {} (Kit supports {})",
                record.schema_version,
                index + 1,
                EXECUTION_SCHEMA_VERSION
            ));
        }
        if record.session_id.as_ref() != self.session_id || record.generation != self.expected {
            return Err(format!(
                "invalid session identity or generation on transcript line {}",
                index + 1
            ));
        }
        if self.redirect.is_some() {
            return Err(format!(
                "session redirect must be the final transcript line ({})",
                self.path.display()
            ));
        }
        if let Some(record_workspace) = &record.workspace_root {
            if let Some(existing) = &self.workspace_root {
                if existing.as_path() != Path::new(record_workspace.as_ref()) {
                    return Err(format!(
                        "conflicting workspace roots in transcript {}",
                        self.path.display()
                    ));
                }
            } else {
                self.workspace_root = Some(PathBuf::from(record_workspace.as_ref()));
            }
        }
        let selection = record
            .reasoning_effort
            .as_deref()
            // Before schema 8, `default` meant unset, and `auto` was a
            // literal catalog id. Do not reinterpret either on upgrade.
            .map(|id| match (record.schema_version, id) {
                (REASONING_SCHEMA_VERSION | MODEL_SCHEMA_VERSION, "default") => Ok(None),
                (REASONING_SCHEMA_VERSION | MODEL_SCHEMA_VERSION, "auto") => {
                    crate::ReasoningEffort::from_id("wire:auto")
                }
                (_, id) => crate::ReasoningEffort::from_id(id),
            })
            .transpose()?;
        let selected_model = record.model;
        if selected_model.as_deref().is_some_and(str::is_empty) {
            return Err("invalid session model record".into());
        }
        let has_lineage_fields = record.session_incarnation.is_some()
            || record.forked_from.is_some()
            || record.forked_from_incarnation.is_some();
        if has_lineage_fields {
            if record.workspace_root.is_none()
                || record.redirect.is_some()
                || record.child.is_some()
            {
                return Err("invalid session lineage record".into());
            }
            if let Some(incarnation) = record.session_incarnation {
                validate_id(&incarnation)?;
                if self
                    .session_incarnation
                    .as_deref()
                    .is_some_and(|existing| existing != incarnation.as_ref())
                {
                    return Err("conflicting session incarnation in session transcript".into());
                }
                if self.session_incarnation.is_none() {
                    self.session_incarnation = Some(incarnation.into_owned());
                }
            }
            if let Some(parent) = record.forked_from {
                validate_id(&parent)?;
                if parent.as_ref() == self.session_id {
                    return Err("invalid self-referential fork lineage record".into());
                }
                if self
                    .forked_from
                    .as_deref()
                    .is_some_and(|existing| existing != parent.as_ref())
                {
                    return Err("conflicting fork lineage in session transcript".into());
                }
                if self.forked_from.is_none() {
                    self.forked_from = Some(parent.into_owned());
                }
            }
            if let Some(parent_incarnation) = record.forked_from_incarnation {
                validate_id(&parent_incarnation)?;
                if self.forked_from.is_none() {
                    return Err("forked_from_incarnation requires forked_from".into());
                }
                if self
                    .forked_from_incarnation
                    .as_deref()
                    .is_some_and(|existing| existing != parent_incarnation.as_ref())
                {
                    return Err("conflicting fork parent incarnation in session transcript".into());
                }
                if self.forked_from_incarnation.is_none() {
                    self.forked_from_incarnation = Some(parent_incarnation.into_owned());
                }
            }
            if self.session_incarnation.is_some()
                && self.session_incarnation == self.forked_from_incarnation
            {
                return Err("invalid self-referential fork incarnation record".into());
            }
        }
        let selects =
            selection.is_some() || selected_model.is_some() || record.execution_modes.is_some();
        if selects {
            let version_allowed = match record.schema_version {
                EXECUTION_SCHEMA_VERSION => record.execution_modes.is_some() || selection.is_some(),
                MODEL_SCHEMA_VERSION => record.execution_modes.is_none(),
                REASONING_SCHEMA_VERSION => {
                    record.execution_modes.is_none() && selected_model.is_none()
                }
                _ => false,
            };
            if !version_allowed
                || record.workspace_root.is_none()
                || record.item.is_some()
                || record.child.is_some()
                || record.redirect.is_some()
            {
                return Err("invalid session selection record".into());
            }
            if record.execution_modes.is_some() {
                self.execution_modes = record.execution_modes;
            }
            if selection.is_some() {
                self.reasoning_effort = selection;
            }
            if let Some(selected_model) = selected_model {
                self.model = Some(selected_model.into_owned());
            }
        } else if matches!(
            record.schema_version,
            REASONING_SCHEMA_VERSION | MODEL_SCHEMA_VERSION | EXECUTION_SCHEMA_VERSION
        ) {
            return Err("session selection record missing selection".into());
        }
        let current_selection = || HistorySelection {
            reasoning_effort: self.reasoning_effort,
            model: self.model.clone(),
            execution_modes: self.execution_modes,
            session_incarnation: self.session_incarnation.clone(),
            forked_from: self.forked_from.clone(),
            forked_from_incarnation: self.forked_from_incarnation.clone(),
        };
        match (
            record.item,
            record.replacement,
            record.redirect,
            record.child,
            record.snapshot,
        ) {
            (Some(item), None, None, None, None) if record.schema_version <= SCHEMA_VERSION => {
                self.has_items = true;
                if self.capture_ancestry {
                    self.items.push(item.clone());
                    self.ancestry
                        .push((HistoryEntry::Item(item), current_selection()));
                } else if self.retain_items {
                    self.items.push(item);
                }
            }
            (None, Some(replacement), None, None, None)
                if matches!(
                    record.schema_version,
                    PREVIOUS_SCHEMA_VERSION
                        | SCHEMA_VERSION
                        | REASONING_SCHEMA_VERSION
                        | MODEL_SCHEMA_VERSION
                        | EXECUTION_SCHEMA_VERSION
                ) && !replacement.is_empty() =>
            {
                self.has_items = true;
                if !self.items.is_empty() {
                    self.historical.observe_owned(
                        std::mem::take(&mut self.items),
                        self.historical_capture,
                        self.workspace_root.is_some(),
                    );
                }
                if self.capture_ancestry {
                    self.items = replacement.clone();
                    self.ancestry
                        .push((HistoryEntry::Replacement(replacement), current_selection()));
                } else if self.retain_items {
                    self.items = replacement;
                }
            }
            (None, None, Some(target), None, None)
                if record.schema_version == REDIRECT_SCHEMA_VERSION
                    && record.workspace_root.is_some() =>
            {
                self.redirect = Some(target);
            }
            (None, None, None, Some(child), None)
                if record.schema_version == CHILD_SCHEMA_VERSION
                    && record.workspace_root.is_some() =>
            {
                child.validate()?;
                if self.capture_ancestry {
                    self.children.insert(child.id.clone(), child.clone());
                    self.ancestry
                        .push((HistoryEntry::Child(Box::new(child)), current_selection()));
                } else if self.retain_items {
                    self.children.insert(child.id.clone(), child);
                }
            }
            (None, None, None, None, Some(snapshot))
                if matches!(
                    record.schema_version,
                    CHILD_SCHEMA_VERSION
                        | REASONING_SCHEMA_VERSION
                        | MODEL_SCHEMA_VERSION
                        | EXECUTION_SCHEMA_VERSION
                ) && record.workspace_root.is_some()
                    && !snapshot.replacement.is_empty() =>
            {
                let mut next = BTreeMap::new();
                let mut seen_children = (!self.retain_items)
                    .then(|| std::collections::HashSet::with_capacity(snapshot.children.len()));
                for child in &snapshot.children {
                    child.validate()?;
                    if let Some(seen) = seen_children.as_mut() {
                        if !seen.insert(child.id.as_str()) {
                            return Err("duplicate child identity in session snapshot".into());
                        }
                    } else if next.insert(child.id.clone(), child.clone()).is_some() {
                        return Err("duplicate child identity in session snapshot".into());
                    }
                }
                if !self.items.is_empty() {
                    self.historical.observe_owned(
                        std::mem::take(&mut self.items),
                        self.historical_capture,
                        self.workspace_root.is_some(),
                    );
                }
                if snapshot.title_seed.as_ref().is_some_and(Vec::is_empty) {
                    return Err("empty title seed in session snapshot".into());
                }
                self.has_items = true;
                self.children = next;
                if self.capture_ancestry {
                    if let Some(seed) = &snapshot.title_seed {
                        self.historical.observe_slice(
                            seed,
                            self.historical_capture,
                            self.workspace_root.is_some(),
                        );
                    }
                    self.items = snapshot.replacement.clone();
                    self.ancestry
                        .push((HistoryEntry::Snapshot(snapshot), current_selection()));
                } else if self.retain_items {
                    if let Some(seed) = snapshot.title_seed {
                        self.historical.observe_owned(
                            seed,
                            self.historical_capture,
                            self.workspace_root.is_some(),
                        );
                    }
                    self.items = snapshot.replacement;
                }
            }
            (None, None, None, None, None) if selects => {
                if self.capture_ancestry {
                    self.ancestry
                        .push((HistoryEntry::Settings, current_selection()));
                }
            }
            _ => {
                return Err(format!(
                    "transcript line {} must contain exactly one item, replacement, redirect, child, or snapshot",
                    index + 1
                ));
            }
        }
        self.expected += 1;
        Ok(())
    }

    fn finish(self) -> Result<(Option<PathBuf>, StoredTranscript), String> {
        if let Some(target) = self.redirect {
            return Ok((self.workspace_root, StoredTranscript::Redirect(target)));
        }
        if !self.has_items {
            return Err(format!(
                "session transcript {} is empty",
                self.path.display()
            ));
        }
        Ok((
            self.workspace_root.clone(),
            StoredTranscript::History(Box::new(TranscriptHistory {
                reasoning_effort: self.reasoning_effort,
                execution_modes: self.execution_modes,
                model: self.model,
                session_incarnation: self.session_incarnation,
                forked_from: self.forked_from,
                forked_from_incarnation: self.forked_from_incarnation,
                workspace_root: self.workspace_root,
                children: self.children.into_values().collect(),
                ancestry: self.ancestry,
                items: self.items,
                generation: self.expected - 1,
                historical: self.historical,
            })),
        ))
    }
}

fn canonical_workspace(root: &Path) -> PathBuf {
    if let Ok(canonical) = fs::canonicalize(root) {
        return canonical;
    }
    let mut ancestor = root.to_path_buf();
    let mut suffix = Vec::new();
    while let Some(name) = ancestor.file_name().map(ToOwned::to_owned) {
        suffix.push(name);
        if !ancestor.pop() {
            return root.to_path_buf();
        }
        if let Ok(mut canonical) = fs::canonicalize(&ancestor) {
            for component in suffix.iter().rev() {
                canonical.push(component);
            }
            return canonical;
        }
    }
    root.to_path_buf()
}

fn normalized_absolute(path: &Path) -> Result<PathBuf, String> {
    fs::canonicalize(path)
        .map_err(|error| format!("could not normalize {}: {error}", path.display()))
}

fn default_directory() -> Result<PathBuf, String> {
    env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .map(PathBuf::from)
        .map(|home| home.join(".kit/sessions"))
        .ok_or_else(|| "HOME is unset; cannot locate durable sessions".into())
}

fn workspace_directory(root: &Path) -> PathBuf {
    root.join(".kit/sessions")
}

fn transcript_workspace(path: &Path, session_id: &str) -> Result<Option<PathBuf>, String> {
    transcript_workspace_in(fs::best_effort_global(), path, session_id)
}

fn transcript_workspace_in(
    filesystem: &Fs,
    path: &Path,
    session_id: &str,
) -> Result<Option<PathBuf>, String> {
    if let Some(reader) = filesystem
        .open_clean_native_reader(path)
        .map_err(|error| format!("could not read {}: {error}", path.display()))?
    {
        return transcript_workspace_stream(
            path,
            session_id,
            BufReader::with_capacity(TRANSCRIPT_READ_BUFFER_BYTES, reader),
        );
    }
    let bytes = filesystem
        .read(path)
        .map_err(|error| format!("could not read {}: {error}", path.display()))?;
    transcript_workspace_bytes(path, session_id, &bytes)
}

fn parse_workspace_line(
    path: &Path,
    session_id: &str,
    index: usize,
    line: &str,
    workspace: &mut Option<PathBuf>,
) -> Result<(), String> {
    #[derive(Deserialize)]
    struct WorkspaceRecord<'a> {
        #[serde(borrow, deserialize_with = "deserialize_borrowed_cow")]
        session_id: Cow<'a, str>,
        #[serde(default, borrow, deserialize_with = "deserialize_borrowed_opt_cow")]
        workspace_root: Option<Cow<'a, str>>,
    }
    let record: WorkspaceRecord<'_> = serde_json::from_str(line)
        .map_err(|error| format!("invalid transcript line {}: {error}", index + 1))?;
    if record.session_id.as_ref() != session_id {
        return Err(format!(
            "invalid session identity on transcript line {}",
            index + 1
        ));
    }
    if let Some(record_workspace) = record.workspace_root {
        if let Some(existing) = workspace.as_ref() {
            if existing.as_path() != Path::new(record_workspace.as_ref()) {
                return Err(format!(
                    "conflicting workspace roots in transcript {}",
                    path.display()
                ));
            }
        } else {
            *workspace = Some(PathBuf::from(record_workspace.into_owned()));
        }
    }
    Ok(())
}

fn transcript_workspace_stream<R: BufRead>(
    path: &Path,
    session_id: &str,
    mut reader: R,
) -> Result<Option<PathBuf>, String> {
    let mut workspace = None;
    let mut line = String::new();
    let mut index = 0usize;
    loop {
        line.clear();
        let read = reader
            .read_line(&mut line)
            .map_err(|error| format!("could not read transcript line {}: {error}", index + 1))?;
        if read == 0 {
            break;
        }
        parse_workspace_line(
            path,
            session_id,
            index,
            trim_line_ending(&line),
            &mut workspace,
        )?;
        index += 1;
    }
    Ok(workspace)
}

fn transcript_workspace_bytes(
    path: &Path,
    session_id: &str,
    bytes: &[u8],
) -> Result<Option<PathBuf>, String> {
    let text = std::str::from_utf8(bytes)
        .map_err(|error| format!("invalid transcript {}: {error}", path.display()))?;
    let mut workspace = None;
    for (index, line) in text.lines().enumerate() {
        parse_workspace_line(path, session_id, index, line, &mut workspace)?;
    }
    Ok(workspace)
}

/// Lists durable sessions bound to one workspace, newest first, without taking mutation locks.
pub fn catalog(root: &Path) -> Result<Vec<CatalogEntry>, String> {
    catalog_for_workspace(root, &default_directory()?)
}

/// Sets or clears a durable session's custom display name.
///
/// Passing `None` clears the custom name. The transcript and its mutation lock are
/// not modified, so active sessions can be renamed safely.
pub fn set_display_name(
    root: &Path,
    session_id: &str,
    display_name: Option<&str>,
) -> Result<(), String> {
    set_display_name_and_title(root, session_id, display_name).map(|_| ())
}

#[doc(hidden)]
pub fn set_display_name_and_title(
    root: &Path,
    session_id: &str,
    display_name: Option<&str>,
) -> Result<Option<String>, String> {
    set_display_name_in(root, &default_directory()?, session_id, display_name)
}

fn set_display_name_in(
    root: &Path,
    global_directory: &Path,
    session_id: &str,
    display_name: Option<&str>,
) -> Result<Option<String>, String> {
    display_name_data_in(
        fs::best_effort_global(),
        root,
        global_directory,
        session_id,
        display_name,
    )?
    .commit()
}

struct DisplayNameData {
    directory: PathBuf,
    path: PathBuf,
    output: Vec<u8>,
    title: RenameTitle,
}

/// A prepared metadata replacement owns no accepted writes. Only the picker
/// can consume it at admission; dropping it (including a late reply) is inert.
#[doc(hidden)]
pub struct PreparedDisplayName {
    replacement: fs::PreparedPrivateReplace,
    filesystem: Fs,
    title: RenameTitle,
}

impl PreparedDisplayName {
    pub fn commit(self) -> Result<Option<String>, String> {
        self.replacement
            .commit()
            .map_err(|error| format!("could not commit session rename: {error}"))?;
        Ok(self.title.resolve(&self.filesystem))
    }
}

#[doc(hidden)]
pub fn prepare_display_name(
    filesystem: &Fs,
    root: &Path,
    session_id: &str,
    display_name: Option<&str>,
) -> Result<PreparedDisplayName, String> {
    prepare_display_name_in(
        filesystem,
        root,
        &default_directory()?,
        session_id,
        display_name,
    )
}

pub(crate) fn prepare_display_name_in(
    filesystem: &Fs,
    root: &Path,
    global_directory: &Path,
    session_id: &str,
    display_name: Option<&str>,
) -> Result<PreparedDisplayName, String> {
    // Capture the original namespace revision before any workspace/authority
    // reads. Preparation uses only the independent read view, never global Fs.
    let namespace = filesystem
        .prepare_namespace()
        .map_err(|error| format!("could not prepare session rename: {error}"))?;
    let data = display_name_data_in(
        namespace.filesystem(),
        root,
        global_directory,
        session_id,
        display_name,
    )?;
    let replacement = namespace
        .prepare_private_replace_with_parents(&data.path, &data.output)
        .map_err(|error| {
            format!(
                "could not prepare session metadata {}: {error}",
                data.path.display()
            )
        })?;
    Ok(PreparedDisplayName {
        replacement,
        filesystem: filesystem.clone(),
        title: data.title,
    })
}

fn display_name_data_in(
    filesystem: &Fs,
    root: &Path,
    global_directory: &Path,
    session_id: &str,
    display_name: Option<&str>,
) -> Result<DisplayNameData, String> {
    validate_id(session_id)?;
    let root = filesystem.canonicalize(root).map_err(|error| {
        format!(
            "could not resolve workspace root {}: {error}",
            root.display()
        )
    })?;
    if !filesystem
        .metadata(&root)
        .map(|metadata| metadata.is_dir())
        .unwrap_or(false)
    {
        return Err(format!(
            "workspace root {} is not a directory",
            root.display()
        ));
    }

    let authority = select_authority_with(
        filesystem,
        global_directory,
        &root,
        session_id,
        false,
        true,
        HistoricalCapture::Catalog,
    )?
    .ok_or_else(|| format!("session {session_id} was not found in {}", root.display()))?;
    if catalog_is_subagent(&authority.historical, &authority.items) {
        return Err(format!(
            "session {session_id} was not found in {}",
            root.display()
        ));
    }

    let directory = workspace_storage_directory(global_directory, &root);
    let display_name = display_name.map(validate_display_name).transpose()?;
    let title = match &display_name {
        Some(name) => RenameTitle::Manual(name.clone()),
        None => RenameTitle::Clear {
            path: generated_title_path(&directory, session_id),
            excerpt: catalog_text(&authority.historical, &authority.items).0,
            incarnation: authority.session_incarnation,
        },
    };
    let metadata = SessionMetadata { display_name };
    let mut output = serde_json::to_vec(&metadata)
        .map_err(|error| format!("could not encode metadata for session {session_id}: {error}"))?;
    output.push(b'\n');

    let path = metadata_path(&directory, session_id);
    Ok(DisplayNameData {
        directory,
        path,
        output,
        title,
    })
}

impl DisplayNameData {
    fn commit(self) -> Result<Option<String>, String> {
        fs::best_effort_global()
            .create_dir_all(&self.directory)
            .map_err(|error| {
                format!(
                    "could not create session directory {}: {error}",
                    self.directory.display()
                )
            })?;
        fs::best_effort_global()
            .replace_private(&self.path, &self.output)
            .map_err(|error| {
                format!(
                    "could not replace session metadata {}: {error}",
                    self.path.display()
                )
            })?;
        Ok(self.title.resolve(fs::best_effort_global()))
    }
}

#[doc(hidden)]
pub fn is_safe_display_name_character(character: char) -> bool {
    !character.is_control()
        && !matches!(
            character as u32,
            0x061c | 0x200e..=0x200f | 0x2028..=0x202e | 0x2066..=0x2069
        )
}

fn validate_display_name(value: &str) -> Result<String, String> {
    if !value.chars().all(is_safe_display_name_character) {
        return Err("session name must not contain line breaks or control characters".into());
    }
    let value = value.trim();
    let length = value.chars().count();
    if length == 0
        || !value
            .chars()
            .any(|character| !character.is_whitespace() && !is_default_ignorable(character))
    {
        return Err("session name must not be empty; use --clear to remove it".into());
    }
    if length > 100 {
        return Err("session name must be at most 100 characters".into());
    }
    Ok(value.to_string())
}

enum RenameTitle {
    Manual(String),
    Clear {
        path: PathBuf,
        incarnation: Option<String>,
        excerpt: Option<String>,
    },
}

impl RenameTitle {
    // Generation may finish between preparation and admission of a clear.
    fn resolve(self, filesystem: &Fs) -> Option<String> {
        match self {
            Self::Manual(name) => Some(name),
            Self::Clear {
                path,
                incarnation,
                excerpt,
            } => read_generated_title(filesystem, &path, incarnation.as_deref())
                .ok()
                .flatten()
                .or(excerpt),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GeneratedTitle {
    session_incarnation: String,
    title: String,
}

// The retired v1 catalog slot is disposable on older versions and included
// in their delete path. Never interpret v1 catalog contents as a title.
fn generated_title_path(directory: &Path, id: &str) -> PathBuf {
    directory.join(format!("{id}.catalog.metadata.json"))
}

// Generated titles participate in both catalog caches, which require
// normalized whitespace and no default-ignorable characters.
fn normalize_generated_title(title: &str) -> Result<String, String> {
    let title = normalize_catalog_text(&validate_display_name(title)?);
    if title.chars().count() > 60 {
        return Err("generated title exceeds 60 characters".into());
    }
    Ok(title)
}

fn read_generated_title(
    filesystem: &Fs,
    path: &Path,
    incarnation: Option<&str>,
) -> io::Result<Option<String>> {
    let Some(incarnation) = incarnation else {
        return Ok(None);
    };
    let bytes = filesystem.read(path)?;
    Ok(decode_generated_title(&bytes, incarnation))
}

fn decode_generated_title(bytes: &[u8], incarnation: &str) -> Option<String> {
    serde_json::from_slice::<GeneratedTitle>(bytes)
        .ok()
        .filter(|saved| saved.session_incarnation == incarnation)
        .and_then(|saved| normalize_generated_title(&saved.title).ok())
}

fn read_display_name_with(filesystem: &Fs, directory: &Path, session_id: &str) -> Option<String> {
    filesystem
        .read(metadata_path(directory, session_id))
        .ok()
        .and_then(|input| decode_display_name(&input))
}

fn decode_display_name(input: &[u8]) -> Option<String> {
    serde_json::from_slice::<SessionMetadata>(input)
        .ok()
        .and_then(|metadata| metadata.display_name)
        .and_then(|name| validate_display_name(&name).ok())
}

fn catalog_for_workspace(
    root: &Path,
    global_directory: &Path,
) -> Result<Vec<CatalogEntry>, String> {
    catalog_for_workspace_with(fs::best_effort_global(), root, global_directory, true)
}

/// Read a disk catalog using an isolated filesystem with no pending writes.
/// Startup may abandon this read without sharing locks with storage recovery.
#[doc(hidden)]
pub fn catalog_with(filesystem: &Fs, root: &Path) -> Result<Vec<CatalogEntry>, String> {
    catalog_for_workspace_with(filesystem, root, &default_directory()?, false)
}

fn catalog_for_workspace_with(
    filesystem: &Fs,
    root: &Path,
    global_directory: &Path,
    backfill: bool,
) -> Result<Vec<CatalogEntry>, String> {
    let root = filesystem.canonicalize(root).map_err(|error| {
        format!(
            "could not resolve workspace root {}: {error}",
            root.display()
        )
    })?;
    if !filesystem
        .metadata(&root)
        .map(|metadata| metadata.is_dir())
        .unwrap_or(false)
    {
        return Err(format!(
            "workspace root {} is not a directory",
            root.display()
        ));
    }
    let index = discover_workspace_index(filesystem, &root, global_directory, backfill)?;
    let directory = workspace_storage_directory(global_directory, &root);
    let (workspace_entries, had_workspace_index) =
        load_workspace_catalog_index(filesystem, &directory, &root);
    // Inventory distinguishes <id>.metadata.json from <id>.catalog.metadata.json.
    // Batch stat only present generated files; warm hits need no content reads.
    let mut generated_slots = vec![None; index.ids.len()];

    // Pre-stat all scoped transcripts in batches so we verify the workspace
    // directory chain once instead of repeating ancestor lstats per file.
    let scoped_fingerprints: Vec<Option<Option<TranscriptFingerprint>>> = if index.ids.is_empty() {
        Vec::new()
    } else {
        let mut names: Vec<String> = index.ids.iter().map(|id| format!("{id}.jsonl")).collect();
        for (idx, id) in index.ids.iter().enumerate() {
            if index
                .metadata_present
                .contains(&format!("{}.catalog", id.to_ascii_lowercase()))
            {
                generated_slots[idx] = Some(names.len());
                names.push(format!("{id}.catalog.metadata.json"));
            }
        }
        let stat_chunk = |chunk: &[String]| -> Vec<Option<Option<TranscriptFingerprint>>> {
            match filesystem.batch_metadata(&directory, chunk) {
                Ok(results) => results
                    .into_iter()
                    .map(|res| match res {
                        Ok(metadata) => fingerprint_from_metadata(&metadata).map(Some),
                        Err(error) if error.kind() == io::ErrorKind::NotFound => Some(None),
                        Err(_) => None,
                    })
                    .collect(),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    vec![Some(None); chunk.len()]
                }
                Err(_) => vec![None; chunk.len()],
            }
        };
        if names.len() >= 128 {
            let workers = std::thread::available_parallelism()
                .map_or(4, |n| n.get())
                .min(8)
                .min(names.len());
            let chunk_size = names.len().div_ceil(workers);
            std::thread::scope(
                |scope| -> Result<Vec<Option<Option<TranscriptFingerprint>>>, String> {
                    enum StatChunk<'scope> {
                        Spawned(
                            std::thread::ScopedJoinHandle<
                                'scope,
                                Vec<Option<Option<TranscriptFingerprint>>>,
                            >,
                        ),
                        Inline(Vec<Option<Option<TranscriptFingerprint>>>),
                    }
                    let mut chunks_out = Vec::with_capacity(workers);
                    for chunk in names.chunks(chunk_size) {
                        match std::thread::Builder::new()
                            .spawn_scoped(scope, move || stat_chunk(chunk))
                        {
                            Ok(handle) => chunks_out.push(StatChunk::Spawned(handle)),
                            Err(_) => chunks_out.push(StatChunk::Inline(stat_chunk(chunk))),
                        }
                    }
                    let mut combined = Vec::with_capacity(names.len());
                    for result in chunks_out {
                        match result {
                            StatChunk::Spawned(handle) => {
                                combined.extend(handle.join().map_err(|_| {
                                    "session catalog stat worker panicked".to_string()
                                })?)
                            }
                            StatChunk::Inline(values) => combined.extend(values),
                        }
                    }
                    Ok(combined)
                },
            )?
        } else {
            stat_chunk(&names)
        }
    };

    let generated_fingerprint = |idx: usize| match generated_slots[idx] {
        Some(slot) => scoped_fingerprints[slot].as_ref(),
        None => Some(&None),
    };

    enum CachedLookup {
        Hit(CatalogEntry, Option<(String, WorkspaceCatalogRecord)>),
        Subagent(Option<(String, WorkspaceCatalogRecord)>),
        Unreadable,
        Miss(String, Option<CatalogFingerprint>, bool),
    }
    fn lookup_id(id: &str) -> Cow<'_, str> {
        if id.bytes().any(|byte| byte.is_ascii_uppercase()) {
            Cow::Owned(id.to_ascii_lowercase())
        } else {
            Cow::Borrowed(id)
        }
    }
    let check_global = !index.global_present.is_empty();
    let check_legacy = !index.legacy_present.is_empty();
    let check_metadata = !index.metadata_present.is_empty();
    let check_cached = |idx: usize, id: &String| -> CachedLookup {
        let lower_id = (check_global || check_legacy || check_metadata).then(|| lookup_id(id));
        let has_global = check_global
            && lower_id
                .as_deref()
                .is_some_and(|key| index.global_present.contains(key));
        let has_legacy = check_legacy
            && lower_id
                .as_deref()
                .is_some_and(|key| index.legacy_present.contains(key));
        let has_display_name = check_metadata
            && lower_id
                .as_deref()
                .is_some_and(|key| index.metadata_present.contains(key));
        let fingerprint = (|| -> Option<CatalogFingerprint> {
            let mut candidates = [None, None, None];
            candidates[0] = scoped_fingerprints.get(idx).cloned().flatten()?;
            if has_global {
                let global_path = transcript_path(global_directory, id);
                match filesystem.metadata(&global_path) {
                    Ok(metadata) => candidates[1] = Some(fingerprint_from_metadata(&metadata)?),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(_) => return None,
                }
            }
            if has_legacy {
                let legacy_path = legacy_transcript(&root, id);
                match filesystem.metadata(&legacy_path) {
                    Ok(metadata) => candidates[2] = Some(fingerprint_from_metadata(&metadata)?),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(_) => return None,
                }
            }
            Some(CatalogFingerprint {
                candidates,
                generated: generated_fingerprint(idx)?.clone(),
            })
        })();
        if let Some(fp) = fingerprint.as_ref()
            && let Some(record) = workspace_entries.get(id)
            && &record.fingerprint == fp
        {
            match &record.outcome {
                WorkspaceCatalogOutcome::Entry(cached)
                    if valid_cached_catalog_entry(cached, id) =>
                {
                    let mut entry = cached.clone();
                    if !entry.is_subagent {
                        if has_display_name {
                            entry.title =
                                read_display_name_with(filesystem, &directory, id).or(entry.title);
                        }
                        return CachedLookup::Hit(entry, None);
                    }
                    return CachedLookup::Subagent(None);
                }
                WorkspaceCatalogOutcome::Unreadable => return CachedLookup::Unreadable,
                WorkspaceCatalogOutcome::Entry(_) => {}
            }
        }
        if let Some(mut entry) =
            cached_catalog(filesystem, &directory, &root, id, fingerprint.as_ref())
        {
            let index_update = fingerprint.map(|fp| {
                (
                    id.clone(),
                    WorkspaceCatalogRecord {
                        fingerprint: fp,
                        outcome: WorkspaceCatalogOutcome::Entry(entry.clone()),
                    },
                )
            });
            if !entry.is_subagent {
                if has_display_name {
                    entry.title =
                        read_display_name_with(filesystem, &directory, id).or(entry.title);
                }
                return CachedLookup::Hit(entry, index_update);
            }
            return CachedLookup::Subagent(index_update);
        }
        CachedLookup::Miss(id.clone(), fingerprint, has_display_name)
    };
    let mut entries = Vec::with_capacity(index.ids.len());
    let mut misses: Vec<(String, Option<CatalogFingerprint>, bool)> = Vec::new();
    let mut index_updates: Vec<(String, WorkspaceCatalogRecord)> = Vec::new();
    // Resolve pure in-memory workspace index hits inline first so populated
    // catalogs only spawn worker threads when >= 32 sessions need per-file I/O.
    let mut pending_io: Vec<(usize, &String)> = Vec::new();
    for (idx, id) in index.ids.iter().enumerate() {
        let lower_id = (check_global || check_legacy || check_metadata).then(|| lookup_id(id));
        let needs_extra_io = (check_global
            && lower_id
                .as_deref()
                .is_some_and(|key| index.global_present.contains(key)))
            || (check_legacy
                && lower_id
                    .as_deref()
                    .is_some_and(|key| index.legacy_present.contains(key)))
            || (check_metadata
                && lower_id
                    .as_deref()
                    .is_some_and(|key| index.metadata_present.contains(key)));
        if !needs_extra_io
            && let Some(scoped_fp) = scoped_fingerprints.get(idx).and_then(|fp| fp.as_ref())
            && let Some(record) = workspace_entries.get(id)
            && generated_fingerprint(idx) == Some(&record.fingerprint.generated)
            && record.fingerprint.candidates[0] == *scoped_fp
            && record.fingerprint.candidates[1].is_none()
            && record.fingerprint.candidates[2].is_none()
        {
            match &record.outcome {
                WorkspaceCatalogOutcome::Entry(cached)
                    if valid_cached_catalog_entry(cached, id) =>
                {
                    if !cached.is_subagent {
                        entries.push(cached.clone());
                    }
                    continue;
                }
                WorkspaceCatalogOutcome::Unreadable => continue,
                WorkspaceCatalogOutcome::Entry(_) => {}
            }
        }
        pending_io.push((idx, id));
    }
    if pending_io.len() >= 32 {
        let workers = std::thread::available_parallelism()
            .map_or(4, |n| n.get())
            .min(8)
            .min(pending_io.len());
        let chunk_size = pending_io.len().div_ceil(workers);
        std::thread::scope(|scope| -> Result<(), String> {
            let mut handles = Vec::with_capacity(workers);
            for chunk in pending_io.chunks(chunk_size) {
                let check = &check_cached;
                match std::thread::Builder::new().spawn_scoped(scope, move || {
                    let mut hits = Vec::new();
                    let mut chunk_misses = Vec::new();
                    let mut chunk_updates = Vec::new();
                    for &(idx, id) in chunk {
                        match check(idx, id) {
                            CachedLookup::Hit(entry, update) => {
                                hits.push(entry);
                                if let Some(update) = update {
                                    chunk_updates.push(update);
                                }
                            }
                            CachedLookup::Subagent(update) => {
                                if let Some(update) = update {
                                    chunk_updates.push(update);
                                }
                            }
                            CachedLookup::Unreadable => {}
                            CachedLookup::Miss(id, fp, has_dn) => {
                                chunk_misses.push((id, fp, has_dn))
                            }
                        }
                    }
                    (hits, chunk_misses, chunk_updates)
                }) {
                    Ok(handle) => handles.push(handle),
                    Err(_) => {
                        for &(idx, id) in chunk {
                            match check(idx, id) {
                                CachedLookup::Hit(entry, update) => {
                                    entries.push(entry);
                                    if let Some(update) = update {
                                        index_updates.push(update);
                                    }
                                }
                                CachedLookup::Subagent(update) => {
                                    if let Some(update) = update {
                                        index_updates.push(update);
                                    }
                                }
                                CachedLookup::Unreadable => {}
                                CachedLookup::Miss(id, fp, has_dn) => misses.push((id, fp, has_dn)),
                            }
                        }
                    }
                }
            }
            for handle in handles {
                let (hits, chunk_misses, chunk_updates) = handle
                    .join()
                    .map_err(|_| "session catalog worker panicked".to_string())?;
                entries.extend(hits);
                misses.extend(chunk_misses);
                index_updates.extend(chunk_updates);
            }
            Ok(())
        })?;
    } else {
        for (idx, id) in pending_io {
            match check_cached(idx, id) {
                CachedLookup::Hit(entry, update) => {
                    entries.push(entry);
                    if let Some(update) = update {
                        index_updates.push(update);
                    }
                }
                CachedLookup::Subagent(update) => {
                    if let Some(update) = update {
                        index_updates.push(update);
                    }
                }
                CachedLookup::Unreadable => {}
                CachedLookup::Miss(id, fp, has_dn) => misses.push((id, fp, has_dn)),
            }
        }
    }
    // Process full transcript parses sequentially so cold scans bound peak
    // memory to one deserialized history at a time.
    for (id, fingerprint, has_display_name) in &misses {
        // Discovery is best-effort per transcript: a damaged file or one caught
        // mid-append must not hide every other session in the workspace.
        let authority = match select_authority_with(
            filesystem,
            global_directory,
            &root,
            id,
            false,
            true,
            HistoricalCapture::Catalog,
        ) {
            Ok(Some(authority)) => authority,
            Ok(None) => continue,
            Err(error) => {
                // Cache only deterministic validation/parse failures against the
                // verified snapshot; never hide a healthy session on transient I/O errors.
                let is_io_error = error.starts_with("could not read ")
                    || error.starts_with("could not open ")
                    || error.starts_with("could not inspect ");
                if backfill
                    && !is_io_error
                    && let Some(fp) = fingerprint.clone()
                    && catalog_fingerprint(filesystem, &root, global_directory, &directory, id)
                        .as_ref()
                        == Some(&fp)
                {
                    index_updates.push((
                        id.clone(),
                        WorkspaceCatalogRecord {
                            fingerprint: fp,
                            outcome: WorkspaceCatalogOutcome::Unreadable,
                        },
                    ));
                }
                continue;
            }
        };
        let is_subagent = catalog_is_subagent(&authority.historical, &authority.items);
        let (title, preview) = catalog_text(&authority.historical, &authority.items);
        let item_updated = authority
            .items
            .iter()
            .filter_map(|item| {
                item.created_at
                    .map(|timestamp| timestamp.0)
                    .filter(|timestamp| *timestamp <= MAX_RFC3339_MILLIS)
            })
            .max()
            .unwrap_or(0);
        let file_updated = filesystem
            .metadata(&authority.path)
            .and_then(|metadata| metadata.modified())
            .ok()
            .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
            .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0);
        let mut entry = CatalogEntry {
            id: id.clone(),
            title,
            preview,
            is_subagent,
            additional_directories: catalog_additional_directories(
                &authority.historical,
                &authority.items,
            ),
            updated_at: item_updated.max(file_updated),
            session_incarnation: authority.session_incarnation,
            forked_from: authority.forked_from,
            forked_from_incarnation: authority.forked_from_incarnation,
        };
        // Cache the incarnation-checked title with its fingerprint. Manual
        // overrides remain outside the catalog, so clearing reveals it again.
        let generated = if fingerprint.as_ref().is_none_or(|fp| fp.generated.is_some()) {
            read_generated_title(
                filesystem,
                &generated_title_path(&directory, id),
                entry.session_incarnation.as_deref(),
            )
        } else {
            Ok(None)
        };
        // A transient read failure must not cache an excerpt indefinitely.
        let cacheable = generated.is_ok();
        entry.title = generated.ok().flatten().or(entry.title);
        // Isolated startup readers remain read-only.
        if backfill
            && cacheable
            && let Some(fingerprint) = fingerprint.clone()
            && backfill_catalog(
                filesystem,
                &root,
                global_directory,
                &directory,
                id,
                fingerprint.clone(),
                &entry,
            )
        {
            index_updates.push((
                id.clone(),
                WorkspaceCatalogRecord {
                    fingerprint,
                    outcome: WorkspaceCatalogOutcome::Entry(entry.clone()),
                },
            ));
        }
        if !entry.is_subagent {
            if *has_display_name {
                entry.title = read_display_name_with(filesystem, &directory, id).or(entry.title);
            }
            entries.push(entry);
        }
    }
    if backfill {
        if index.ids.is_empty() {
            if had_workspace_index {
                remove_disposable_index(&directory, &workspace_catalog_index_path(&directory));
            }
        } else {
            let present: std::collections::HashSet<&String> = index.ids.iter().collect();
            let mut next_entries = workspace_entries;
            let before_len = next_entries.len();
            next_entries.retain(|id, _| present.contains(id));
            let pruned = next_entries.len() != before_len;
            let updated = !index_updates.is_empty();
            for (id, record) in index_updates {
                next_entries.insert(id, record);
            }
            if !had_workspace_index || pruned || updated {
                store_workspace_catalog_index(&directory, global_directory, &root, next_entries);
            }
        }
    }
    entries.sort_by(|left, right| {
        right
            .updated_at
            .cmp(&left.updated_at)
            .then_with(|| right.id.cmp(&left.id))
    });
    Ok(entries)
}

fn cached_catalog(
    filesystem: &Fs,
    directory: &Path,
    root: &Path,
    id: &str,
    fingerprint: Option<&CatalogFingerprint>,
) -> Option<CatalogEntry> {
    let fingerprint = fingerprint?;
    let cache: CachedCatalog =
        serde_json::from_slice(&filesystem.read(catalog_metadata_path(directory, id)).ok()?)
            .ok()?;
    if cache.version != CACHED_CATALOG_VERSION
        || &cache.fingerprint != fingerprint
        || cache.workspace != root
    {
        return None;
    }
    let entry = cache.entry;
    if !valid_cached_catalog_entry(&entry, id) {
        return None;
    }
    Some(entry)
}

fn backfill_catalog(
    filesystem: &Fs,
    root: &Path,
    global: &Path,
    directory: &Path,
    id: &str,
    fingerprint: CatalogFingerprint,
    entry: &CatalogEntry,
) -> bool {
    if catalog_fingerprint(filesystem, root, global, directory, id).as_ref() != Some(&fingerprint) {
        return false;
    }
    let cache = CachedCatalog {
        version: CACHED_CATALOG_VERSION,
        fingerprint,
        workspace: root.to_path_buf(),
        entry: entry.clone(),
    };
    if let Ok(output) = serde_json::to_vec(&cache)
        && filesystem.create_dir_all(directory).is_ok()
    {
        let _ = filesystem.replace_private(catalog_metadata_path(directory, id), &output);
    }
    true
}

// Cache publication must never replace authoritative display-name metadata.
// Independent processes and deferred resilient-Fs writes can publish in either
// order; a stale cache is harmless because readers validate its fingerprint.
fn catalog_metadata_path(directory: &Path, id: &str) -> PathBuf {
    directory.join(format!("{id}.catalog.v2.metadata.json"))
}

mod cursor_journal;
pub(crate) use cursor_journal::CursorJournal;
const FORK_CURSOR_STORE_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ForkCursorKind {
    BeforeUserMessage,
    AfterAgentMessage,
    AfterToolCall,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct IssuedForkCursor {
    pub(crate) cursor_id: String,
    pub(crate) kind: ForkCursorKind,
    pub(crate) entity_id: String,
    pub(crate) occurrence_digest: String,
    pub(crate) forkable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DurableForkCursorStore {
    pub(crate) version: u32,
    pub(crate) session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) session_incarnation: Option<String>,
    pub(crate) entries: Vec<IssuedForkCursor>,
}

impl DurableForkCursorStore {
    pub(crate) fn empty(
        session_id: impl Into<String>,
        session_incarnation: Option<String>,
    ) -> Self {
        Self {
            version: FORK_CURSOR_STORE_VERSION,
            session_id: session_id.into(),
            session_incarnation,
            entries: Vec::new(),
        }
    }
}

fn fork_cursor_store_path(directory: &Path, id: &str) -> PathBuf {
    directory.join(format!("{id}.cursors.v1.json"))
}

pub(crate) fn load_fork_cursors(
    root: &Path,
    session_id: &str,
    expected_incarnation: Option<&str>,
) -> DurableForkCursorStore {
    let empty =
        || DurableForkCursorStore::empty(session_id, expected_incarnation.map(str::to_owned));
    if validate_id(session_id).is_err() {
        return empty();
    }
    let Ok(directory) = default_directory() else {
        return empty();
    };
    let scoped = workspace_storage_directory(&directory, &canonical_workspace(root));
    let Ok(bytes) = fs::best_effort_global().read(fork_cursor_store_path(&scoped, session_id))
    else {
        return empty();
    };
    let Some(store) = cursor_journal::decode(&bytes) else {
        return empty();
    };
    if store.valid_for(session_id, expected_incarnation) {
        store
    } else {
        empty()
    }
}

impl DurableForkCursorStore {
    fn valid_for(&self, session_id: &str, incarnation: Option<&str>) -> bool {
        if self.version != FORK_CURSOR_STORE_VERSION
            || self.session_id != session_id
            || self.session_incarnation.as_deref() != incarnation
        {
            return false;
        }
        let mut seen = std::collections::HashSet::with_capacity(self.entries.len());
        self.entries.iter().all(|entry| {
            !entry.cursor_id.is_empty()
                && !entry.entity_id.is_empty()
                && !entry.occurrence_digest.is_empty()
                && seen.insert(entry.cursor_id.as_str())
        })
    }
}

pub(crate) fn save_fork_cursors(root: &Path, store: &DurableForkCursorStore) -> bool {
    if validate_id(&store.session_id).is_err() {
        return false;
    }
    let Ok(directory) = default_directory() else {
        return false;
    };
    let scoped = workspace_storage_directory(&directory, &canonical_workspace(root));
    let filesystem = fs::best_effort_global();
    let Ok(output) = serde_json::to_vec(store) else {
        return false;
    };
    filesystem.create_dir_all(&scoped).is_ok()
        && filesystem
            .replace_private(fork_cursor_store_path(&scoped, &store.session_id), &output)
            .is_ok()
}

/// Materialize a closed session's cursor journal for a pre-journal reader.
#[doc(hidden)]
pub fn prepare_cursor_downgrade(root: &Path, session_id: &str) -> Result<(), String> {
    cursor_journal::prepare_downgrade_in(root, &default_directory()?, session_id)
}

fn valid_catalog_directory(path: &Path) -> bool {
    path.is_absolute()
        && !path
            .components()
            .any(|component| matches!(component, std::path::Component::ParentDir))
}

fn catalog_additional_directories(
    historical: &HistoricalSummary,
    current_items: &[Item],
) -> Vec<PathBuf> {
    // Decode only the latest value so malformed or empty updates do not
    // resurrect older lists. Recorded directories need not still exist.
    current_items
        .iter()
        .rev()
        .find_map(|item| item.metadata.get("acp.additional_directories"))
        .or(historical.latest_additional_directories.as_ref())
        .and_then(|value| serde_json::from_value::<Vec<PathBuf>>(value.clone()).ok())
        .filter(|paths| paths.iter().all(|path| valid_catalog_directory(path)))
        .unwrap_or_default()
}

fn is_subagent_item(item: &Item) -> bool {
    item.kind == ItemKind::System
        && item
            .metadata
            .get(SESSION_ORIGIN_METADATA_KEY)
            .and_then(serde_json::Value::as_str)
            == Some(SUBAGENT_SESSION_ORIGIN)
}

fn catalog_is_subagent(historical: &HistoricalSummary, current_items: &[Item]) -> bool {
    historical.is_subagent || current_items.iter().any(is_subagent_item)
}

fn catalog_text(
    historical: &HistoricalSummary,
    current_items: &[Item],
) -> (Option<String>, Option<String>) {
    let current_first = first_user_text(current_items);
    let title = historical
        .title
        .clone()
        .or_else(|| current_first.and_then(catalog_title));
    let preview = current_first.and_then(|text| normalize_catalog_text_bounded(text, 160));
    (title, preview)
}

fn catalog_title(text: &str) -> Option<String> {
    text.lines()
        .find(|line| has_catalog_text(line))
        .and_then(|line| normalize_catalog_text_bounded(line, 80))
}

fn has_catalog_text(text: &str) -> bool {
    text.chars()
        .any(|ch| !ch.is_control() && !ch.is_whitespace() && !is_default_ignorable(ch))
}

fn first_user_text_in_item(item: &Item) -> Option<&str> {
    if item.kind != ItemKind::User || crate::compaction::is_compaction_summary(item) {
        return None;
    }
    item.parts.iter().find_map(|part| match part {
        Part::Text(text) if has_catalog_text(&text.text) => Some(text.text.as_str()),
        _ => None,
    })
}

fn first_user_item_index(items: &[Item]) -> Option<usize> {
    items
        .iter()
        .position(|item| first_user_text_in_item(item).is_some())
}

fn first_user_text(items: &[Item]) -> Option<&str> {
    items.iter().find_map(first_user_text_in_item)
}

fn normalize_catalog_text_bounded(text: &str, limit: usize) -> Option<String> {
    let mut out = String::new();
    let mut char_count = 0usize;
    let mut pending_space = false;
    let mut last_char_start = 0usize;
    let mut truncated = false;

    for ch in text.chars() {
        if is_default_ignorable(ch) || (ch.is_control() && !ch.is_whitespace()) {
            continue;
        }
        if ch.is_whitespace() {
            if char_count > 0 {
                pending_space = true;
            }
            continue;
        }
        if pending_space {
            if char_count == limit {
                truncated = true;
                break;
            }
            last_char_start = out.len();
            out.push(' ');
            char_count += 1;
            pending_space = false;
        }
        if char_count == limit {
            truncated = true;
            break;
        }
        last_char_start = out.len();
        out.push(ch);
        char_count += 1;
    }

    if char_count == 0 {
        return None;
    }
    if truncated {
        if limit == 0 {
            out.clear();
        } else {
            out.truncate(last_char_start);
            out.push('…');
        }
    }
    Some(out)
}

fn normalize_catalog_text(text: &str) -> String {
    text.chars()
        .filter(|character| {
            (!character.is_control() || character.is_whitespace())
                && !is_default_ignorable(*character)
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn is_default_ignorable(character: char) -> bool {
    matches!(
        character as u32,
        0x00ad
            | 0x034f
            | 0x061c
            | 0x115f..=0x1160
            | 0x17b4..=0x17b5
            | 0x180b..=0x180f
            | 0x200b..=0x200f
            | 0x202a..=0x202e
            | 0x2060..=0x206f
            | 0x3164
            | 0xfe00..=0xfe0f
            | 0xfeff
            | 0xffa0
            | 0xfff0..=0xfff8
            | 0x1bca0..=0x1bca3
            | 0x1d173..=0x1d17a
            | 0xe0000..=0xe0fff
    )
}

pub(crate) fn timestamp_rfc3339(milliseconds: u64) -> String {
    let milliseconds = milliseconds.min(MAX_RFC3339_MILLIS);
    let seconds = milliseconds / 1_000;
    let millis = milliseconds % 1_000;
    let days = i64::try_from(seconds / 86_400).unwrap_or(i64::MAX);
    let day_seconds = seconds % 86_400;
    let (year, month, day) = civil_date(days);
    let hour = day_seconds / 3_600;
    let minute = day_seconds % 3_600 / 60;
    let second = day_seconds % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

// Gregorian civil date from days since 1970-01-01.
fn civil_date(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = if days >= 0 { days } else { days - 146_096 } / 146_097;
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
fn list_ids_for_workspace_with(
    filesystem: &Fs,
    root: &Path,
    global_directory: &Path,
) -> Result<Vec<String>, String> {
    discover_workspace_ids(filesystem, root, global_directory, true)
}

#[cfg(test)]
fn discover_workspace_ids(
    filesystem: &Fs,
    root: &Path,
    global_directory: &Path,
    backfill: bool,
) -> Result<Vec<String>, String> {
    discover_workspace_index(filesystem, root, global_directory, backfill).map(|index| index.ids)
}

struct WorkspaceSessionIndex {
    ids: Vec<String>,
    /// Lowercased filenames present in each session directory regardless of
    /// entry type, so invalid candidates (directories/symlinks) and
    /// case-insensitive collisions are still probed.
    global_present: std::collections::HashSet<String>,
    legacy_present: std::collections::HashSet<String>,
    metadata_present: std::collections::HashSet<String>,
}

const GLOBAL_BINDINGS_INDEX_VERSION: u32 = 1;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GlobalBindingsIndex {
    version: u32,
    entries: BTreeMap<String, CachedWorkspaceBinding>,
}

fn global_bindings_index_path(global_directory: &Path) -> PathBuf {
    global_directory.join("global-bindings.v1.json")
}

fn load_global_bindings_index(
    filesystem: &Fs,
    global_directory: &Path,
) -> (BTreeMap<String, CachedWorkspaceBinding>, bool) {
    let Ok(bytes) = filesystem.read(global_bindings_index_path(global_directory)) else {
        return (BTreeMap::new(), false);
    };
    let Ok(index) = serde_json::from_slice::<GlobalBindingsIndex>(&bytes) else {
        return (BTreeMap::new(), false);
    };
    if index.version != GLOBAL_BINDINGS_INDEX_VERSION {
        return (BTreeMap::new(), false);
    }
    (index.entries, true)
}

fn store_global_bindings_index(
    global_directory: &Path,
    mut entries: BTreeMap<String, CachedWorkspaceBinding>,
) {
    let Some(_guard) = lock_disposable_index(global_directory) else {
        return;
    };
    let target = global_bindings_index_path(global_directory);
    entries
        .retain(|id, _| std::fs::symlink_metadata(transcript_path(global_directory, id)).is_ok());
    if entries.is_empty() {
        if std::fs::symlink_metadata(&target).is_ok_and(|meta| !meta.file_type().is_symlink()) {
            let _ = std::fs::remove_file(&target);
        }
        return;
    }
    let index = GlobalBindingsIndex {
        version: GLOBAL_BINDINGS_INDEX_VERSION,
        entries,
    };
    if let Ok(output) = serde_json::to_vec(&index) {
        write_disposable_index_locked(global_directory, &target, &output);
    }
}

fn discover_workspace_index(
    filesystem: &Fs,
    root: &Path,
    global_directory: &Path,
    backfill: bool,
) -> Result<WorkspaceSessionIndex, String> {
    let scoped_directory = workspace_storage_directory(global_directory, root);
    let legacy_directory = workspace_directory(root);
    let (scoped_ids, metadata_present) =
        list_dir_index_with(filesystem, &scoped_directory, ".metadata.json")?;
    let (global_candidates, global_present) =
        list_dir_index_with(filesystem, global_directory, ".jsonl")?;
    let mut matched_global = Vec::new();
    let mut uncached_global = Vec::new();
    let mut global_binding_updates: Vec<(String, CachedWorkspaceBinding)> = Vec::new();
    let (global_index, had_global_index) = if global_candidates.is_empty() {
        (BTreeMap::new(), true)
    } else {
        load_global_bindings_index(filesystem, global_directory)
    };
    let global_fingerprints: Vec<Option<TranscriptFingerprint>> = if global_candidates.is_empty() {
        Vec::new()
    } else {
        let names: Vec<String> = global_candidates
            .iter()
            .map(|id| format!("{id}.jsonl"))
            .collect();
        match filesystem.batch_metadata(global_directory, &names) {
            Ok(results) => results
                .into_iter()
                .map(|res| res.ok().and_then(|m| fingerprint_from_metadata(&m)))
                .collect(),
            Err(_) => vec![None; names.len()],
        }
    };
    let mut remaining_global: Vec<(usize, String)> = Vec::new();
    for (idx, id) in global_candidates.iter().enumerate() {
        if let Some(fp) = global_fingerprints.get(idx).and_then(|fp| fp.as_ref())
            && let Some(cached) = global_index.get(id)
            && &cached.fingerprint == fp
        {
            if cached.workspace.as_deref() == Some(root) {
                matched_global.push(id.clone());
            }
            continue;
        }
        remaining_global.push((idx, id.clone()));
    }
    if remaining_global.len() >= 32 {
        let workers = std::thread::available_parallelism()
            .map_or(4, |n| n.get())
            .min(8)
            .min(remaining_global.len());
        let chunk_size = remaining_global.len().div_ceil(workers);
        let fps = &global_fingerprints;
        std::thread::scope(|scope| -> Result<(), String> {
            let mut handles = Vec::with_capacity(workers);
            for chunk in remaining_global.chunks(chunk_size) {
                match std::thread::Builder::new().spawn_scoped(scope, move || {
                    let mut matched = Vec::new();
                    let mut misses = Vec::new();
                    let mut updates = Vec::new();
                    for (idx, id) in chunk {
                        let path = transcript_path(global_directory, id);
                        let fp = fps.get(*idx).and_then(|f| f.as_ref());
                        match cached_workspace_binding_hit_with_fp(filesystem, &path, fp) {
                            Some(stored) => {
                                if let Some(fp) = fp {
                                    updates.push((
                                        id.clone(),
                                        CachedWorkspaceBinding {
                                            fingerprint: fp.clone(),
                                            workspace: stored.clone(),
                                        },
                                    ));
                                }
                                if stored.as_deref() == Some(root) {
                                    matched.push(id.clone());
                                }
                            }
                            None => misses.push((*idx, id.clone())),
                        }
                    }
                    (matched, misses, updates)
                }) {
                    Ok(handle) => handles.push(handle),
                    Err(_) => {
                        for (idx, id) in chunk {
                            let path = transcript_path(global_directory, id);
                            let fp = fps.get(*idx).and_then(|f| f.as_ref());
                            match cached_workspace_binding_hit_with_fp(filesystem, &path, fp) {
                                Some(stored) => {
                                    if let Some(fp) = fp {
                                        global_binding_updates.push((
                                            id.clone(),
                                            CachedWorkspaceBinding {
                                                fingerprint: fp.clone(),
                                                workspace: stored.clone(),
                                            },
                                        ));
                                    }
                                    if stored.as_deref() == Some(root) {
                                        matched_global.push(id.clone());
                                    }
                                }
                                None => uncached_global.push((*idx, id.clone())),
                            }
                        }
                    }
                }
            }
            for handle in handles {
                let (matched, misses, updates) = handle
                    .join()
                    .map_err(|_| "session discovery worker panicked".to_string())?;
                matched_global.extend(matched);
                uncached_global.extend(misses);
                global_binding_updates.extend(updates);
            }
            Ok(())
        })?;
    } else {
        uncached_global = remaining_global;
    }
    for (idx, id) in uncached_global {
        let path = transcript_path(global_directory, &id);
        let workspace = cached_workspace_binding(filesystem, &path, &id, backfill);
        if let Ok(stored) = workspace {
            if backfill
                && let Some(fp) = global_fingerprints.get(idx).and_then(|f| f.as_ref())
                && transcript_fingerprint(filesystem, &path).as_ref() == Some(fp)
            {
                global_binding_updates.push((
                    id.clone(),
                    CachedWorkspaceBinding {
                        fingerprint: fp.clone(),
                        workspace: stored.clone(),
                    },
                ));
            }
            if stored.as_deref() == Some(root) {
                matched_global.push(id);
            }
        }
    }
    if backfill {
        if global_candidates.is_empty() {
            if std::fs::symlink_metadata(global_bindings_index_path(global_directory)).is_ok() {
                remove_disposable_index(
                    global_directory,
                    &global_bindings_index_path(global_directory),
                );
            }
        } else {
            let present: std::collections::HashSet<&String> = global_candidates.iter().collect();
            let mut next_entries = global_index;
            let before_len = next_entries.len();
            next_entries.retain(|id, _| present.contains(id));
            let pruned = next_entries.len() != before_len;
            let updated = !global_binding_updates.is_empty();
            for (id, binding) in global_binding_updates {
                next_entries.insert(id, binding);
            }
            if !had_global_index || pruned || updated {
                store_global_bindings_index(global_directory, next_entries);
            }
        }
    }
    let (legacy_list, legacy_present) =
        list_dir_index_with(filesystem, &legacy_directory, ".jsonl")?;
    let mut ids = scoped_ids;
    ids.extend(matched_global);
    // Its location scopes this pre-global-layout directory to the workspace.
    ids.extend(legacy_list);
    ids.sort();
    ids.dedup();
    Ok(WorkspaceSessionIndex {
        ids,
        global_present,
        legacy_present,
        metadata_present,
    })
}

fn cached_workspace_binding_hit_with_fp(
    filesystem: &Fs,
    path: &Path,
    fingerprint: Option<&TranscriptFingerprint>,
) -> Option<Option<PathBuf>> {
    let fingerprint = fingerprint?;
    let metadata_path = path.with_extension("workspace.metadata.json");
    let cached = filesystem
        .read(&metadata_path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<CachedWorkspaceBinding>(&bytes).ok())?;
    (&cached.fingerprint == fingerprint).then_some(cached.workspace)
}

fn list_dir_index_with(
    filesystem: &Fs,
    directory: &Path,
    present_suffix: &str,
) -> Result<(Vec<String>, std::collections::HashSet<String>), String> {
    let entries = match filesystem.read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok((Vec::new(), std::collections::HashSet::new()));
        }
        Err(error) => {
            return Err(format!(
                "could not list session directory {}: {error}",
                directory.display()
            ));
        }
    };
    let mut ids = Vec::new();
    let mut present = std::collections::HashSet::new();
    for entry in entries {
        let Ok(entry) = entry else {
            continue;
        };
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|value| value.to_str()) else {
            continue;
        };
        if let Some(prefix_len) = name.len().checked_sub(present_suffix.len())
            && prefix_len > 0
            && name.is_char_boundary(prefix_len)
            && name[prefix_len..].eq_ignore_ascii_case(present_suffix)
        {
            present.insert(name[..prefix_len].to_ascii_lowercase());
        }
        if let Some(id) = name.strip_suffix(".jsonl")
            && validate_id(id).is_ok()
            && entry
                .inventory_file_type()
                .is_ok_and(|file_type| file_type.is_file())
        {
            ids.push(id.to_string());
        }
    }
    ids.sort();
    Ok((ids, present))
}

// Global discovery metadata includes unbound results. A negative result in one
// workspace must not hide a session belonging to another workspace.
fn cached_workspace_binding(
    filesystem: &Fs,
    path: &Path,
    id: &str,
    backfill: bool,
) -> Result<Option<PathBuf>, String> {
    let metadata_path = path.with_extension("workspace.metadata.json");
    let cached = filesystem
        .read(&metadata_path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<CachedWorkspaceBinding>(&bytes).ok());
    let fingerprint = transcript_fingerprint(filesystem, path);
    if let Some(cache) = cached
        && Some(&cache.fingerprint) == fingerprint.as_ref()
    {
        return Ok(cache.workspace);
    }
    let workspace = transcript_workspace_in(filesystem, path, id)?;
    if backfill
        && let Some(fingerprint) = fingerprint
        && transcript_fingerprint(filesystem, path).as_ref() == Some(&fingerprint)
    {
        let cache = CachedWorkspaceBinding {
            fingerprint,
            workspace: workspace.clone(),
        };
        if let Ok(bytes) = serde_json::to_vec(&cache) {
            let _ = filesystem.replace_private(metadata_path, &bytes);
        }
    }
    Ok(workspace)
}

pub(crate) fn belongs_to_workspace(root: &Path, session_id: &str) -> Result<bool, String> {
    belongs_to_workspace_in(root, &default_directory()?, session_id)
}

fn belongs_to_workspace_in(
    root: &Path,
    global_directory: &Path,
    session_id: &str,
) -> Result<bool, String> {
    validate_id(session_id)?;
    let root = canonical_workspace(root);
    Ok(select_authority_with(
        fs::best_effort_global(),
        global_directory,
        &root,
        session_id,
        true,
        false,
        HistoricalCapture::ValidateOnly,
    )?
    .is_some())
}

#[cfg(test)]
fn list_ids_in_with(filesystem: &Fs, directory: &Path) -> Result<Vec<String>, String> {
    let entries = match filesystem.read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(format!(
                "could not list session directory {}: {error}",
                directory.display()
            ));
        }
    };
    let mut ids = Vec::new();
    for entry in entries {
        let Ok(entry) = entry else {
            continue;
        };
        let path = entry.path();
        let Some(id) = path
            .file_name()
            .and_then(|value| value.to_str())
            .and_then(|name| name.strip_suffix(".jsonl"))
        else {
            continue;
        };
        if validate_id(id).is_ok()
            && entry
                .inventory_file_type()
                .is_ok_and(|file_type| file_type.is_file())
        {
            ids.push(id.to_string());
        }
    }
    ids.sort();
    Ok(ids)
}

struct Authority {
    reasoning_effort: Option<Option<crate::ReasoningEffort>>,
    execution_modes: Option<crate::ExecutionModes>,
    model: Option<String>,
    session_incarnation: Option<String>,
    forked_from: Option<String>,
    forked_from_incarnation: Option<String>,
    workspace_root: Option<PathBuf>,
    generation: u64,
    children: Vec<DurableChild>,
    items: Vec<Item>,
    historical: HistoricalSummary,
    path: PathBuf,
    legacy_histories: Vec<PathBuf>,
}

struct HistoryCandidate {
    path: PathBuf,
    history: TranscriptHistory,
}

fn history_descends_from(history: &TranscriptHistory, ancestor: &TranscriptHistory) -> bool {
    // Exact append prefixes outrank coincidentally repeated states, including a
    // reasoning selection that changes away from and then back to its old value.
    if history.ancestry.starts_with(&ancestor.ancestry) {
        return true;
    }
    if ancestor.ancestry.starts_with(&history.ancestry) {
        return false;
    }
    let mut items: Vec<&Item> = Vec::new();
    let mut children: BTreeMap<&str, &DurableChild> = BTreeMap::new();
    // A match must hold at one committed record boundary. In particular, a
    // catalog title seed must never supply transcript ancestry for a snapshot.
    for (entry, selection) in &history.ancestry {
        match entry {
            HistoryEntry::Settings => {}
            HistoryEntry::Item(item) => items.push(item),
            HistoryEntry::Replacement(replacement) => items = replacement.iter().collect(),
            HistoryEntry::Child(child) => {
                children.insert(&child.id, child);
            }
            HistoryEntry::Snapshot(snapshot) => {
                items = snapshot.replacement.iter().collect();
                children = snapshot
                    .children
                    .iter()
                    .map(|child| (child.id.as_str(), child))
                    .collect();
            }
        }
        // Childless legacy migration can materialize a complete ordinary
        // replacement before redirecting every stale prefix. Preserve that
        // historical prefix rule only at a childless replacement boundary;
        // child snapshots and their title seeds cannot manufacture ancestry.
        let legacy_prefix = matches!(entry, HistoryEntry::Replacement(_))
            && children.is_empty()
            && ancestor.children.is_empty();
        if (items.len() == ancestor.items.len()
            || legacy_prefix && items.len() >= ancestor.items.len())
            && items.iter().zip(&ancestor.items).all(|(a, b)| *a == b)
            && selection.reasoning_effort == ancestor.reasoning_effort
            && selection.model == ancestor.model
            && selection.execution_modes == ancestor.execution_modes
            && selection.session_incarnation == ancestor.session_incarnation
            && selection.forked_from == ancestor.forked_from
            && selection.forked_from_incarnation == ancestor.forked_from_incarnation
            && children.len() == ancestor.children.len()
            && children
                .values()
                .zip(&ancestor.children)
                .all(|(a, b)| *a == b)
        {
            return true;
        }
    }
    false
}

fn select_authority(
    directory: &Path,
    root: &Path,
    session_id: &str,
) -> Result<Option<Authority>, String> {
    select_authority_with(
        fs::best_effort_global(),
        directory,
        root,
        session_id,
        true,
        false,
        HistoricalCapture::None,
    )
}

fn transcript_snapshot(
    filesystem: &Fs,
    path: &Path,
    tolerate_incomplete_tail: bool,
) -> Result<Vec<u8>, String> {
    let mut bytes = filesystem
        .read(path)
        .map_err(|error| format!("could not read {}: {error}", path.display()))?;
    if tolerate_incomplete_tail && !bytes.ends_with(b"\n") {
        let tail_start = bytes
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |index| index + 1);
        let tail = &bytes[tail_start..];
        let incomplete = match std::str::from_utf8(tail) {
            Ok(tail) => serde_json::from_str::<RecordBorrow<'_>>(tail)
                .is_err_and(|error| error.classify() == serde_json::error::Category::Eof),
            Err(error) => error.error_len().is_none(),
        };
        if incomplete {
            bytes.truncate(tail_start);
        }
    }
    Ok(bytes)
}

fn read_authority_candidate(
    filesystem: &Fs,
    path: &Path,
    session_id: &str,
    tolerate_incomplete_tail: bool,
) -> Result<(Option<PathBuf>, StoredTranscript), String> {
    read_authority_candidate_with_options(
        filesystem,
        path,
        session_id,
        tolerate_incomplete_tail,
        false,
        HistoricalCapture::ValidateOnly,
    )
}

fn read_authority_candidate_with_options(
    filesystem: &Fs,
    path: &Path,
    session_id: &str,
    tolerate_incomplete_tail: bool,
    capture_ancestry: bool,
    historical_capture: HistoricalCapture,
) -> Result<(Option<PathBuf>, StoredTranscript), String> {
    if !tolerate_incomplete_tail
        && let Some(reader) = filesystem
            .open_clean_native_reader(path)
            .map_err(|error| format!("could not read {}: {error}", path.display()))?
    {
        return read_record_stream(
            path,
            session_id,
            BufReader::with_capacity(TRANSCRIPT_READ_BUFFER_BYTES, reader),
            capture_ancestry,
            historical_capture,
        );
    }
    let bytes = transcript_snapshot(filesystem, path, tolerate_incomplete_tail)?;
    read_records_bytes_with_options(
        path,
        session_id,
        &bytes,
        capture_ancestry,
        historical_capture,
    )
}

fn select_authority_with(
    filesystem: &Fs,
    directory: &Path,
    root: &Path,
    session_id: &str,
    include_unbound_global: bool,
    tolerate_incomplete_tail: bool,
    historical_capture: HistoricalCapture,
) -> Result<Option<Authority>, String> {
    let scoped = transcript_path(&workspace_storage_directory(directory, root), session_id);
    let global = transcript_path(directory, session_id);
    let local = legacy_transcript(root, session_id);
    let mut existing = Vec::with_capacity(3);
    for (path, is_global, is_legacy) in [
        (&scoped, false, false),
        (&global, true, true),
        (&local, false, true),
    ] {
        if filesystem
            .try_exists(path)
            .map_err(|error| format!("could not inspect {}: {error}", path.display()))?
        {
            existing.push((path, is_global, is_legacy));
        }
    }
    // Ancestry is only compared when multiple transcript files exist for a session.
    let capture_ancestry = existing.len() > 1;
    let mut histories = Vec::new();
    let mut legacy_histories = Vec::new();
    let mut unbound_global = None;

    for (path, is_global, is_legacy) in existing {
        let candidate_capture = if is_legacy {
            historical_capture
        } else {
            historical_capture.for_scoped()
        };
        let (workspace, transcript) = read_authority_candidate_with_options(
            filesystem,
            path,
            session_id,
            tolerate_incomplete_tail,
            capture_ancestry,
            candidate_capture,
        )?;
        if is_global
            && (workspace.as_deref().is_some_and(|stored| stored != root)
                || workspace.is_none() && !include_unbound_global)
        {
            continue;
        }
        let is_unbound_global = is_global && workspace.is_none();
        if !is_global
            && let Some(stored) = workspace.as_deref()
            && stored != root
        {
            return Err(format!(
                "session {session_id:?} belongs to workspace {}, not {}",
                stored.display(),
                root.display()
            ));
        }
        match transcript {
            StoredTranscript::History(history) => {
                let candidate = HistoryCandidate {
                    path: path.clone(),
                    history: *history,
                };
                if is_unbound_global {
                    unbound_global = Some(candidate);
                } else {
                    histories.push(candidate);
                    if is_legacy {
                        legacy_histories.push(path.clone());
                    }
                }
            }
            StoredTranscript::Redirect(target) => {
                let target = filesystem.canonicalize(&target).map_err(|error| {
                    format!("could not normalize {}: {error}", target.display())
                })?;
                let scoped_target = filesystem.canonicalize(&scoped).map_err(|error| {
                    format!("could not normalize {}: {error}", scoped.display())
                })?;
                if target != scoped_target {
                    return Err(format!("invalid session redirect in {}", path.display()));
                }
                let (target_workspace, target_transcript) = read_authority_candidate_with_options(
                    filesystem,
                    &target,
                    session_id,
                    tolerate_incomplete_tail,
                    true,
                    historical_capture.for_scoped(),
                )?;
                if let Some(stored) = target_workspace
                    && stored != root
                {
                    return Err(format!(
                        "session {session_id:?} belongs to workspace {}, not {}",
                        stored.display(),
                        root.display()
                    ));
                }
                let StoredTranscript::History(history) = target_transcript else {
                    return Err(format!(
                        "scoped transcript {} is a redirect",
                        target.display()
                    ));
                };
                histories.push(HistoryCandidate {
                    path: target,
                    history: *history,
                });
            }
        }
    }

    if histories.is_empty()
        && let Some(candidate) = unbound_global
    {
        legacy_histories.push(candidate.path.clone());
        histories.push(candidate);
    }

    let mut authority: Option<HistoryCandidate> = None;
    for candidate in histories {
        let Some(current) = authority.as_mut() else {
            authority = Some(candidate);
            continue;
        };
        let candidate_descends = history_descends_from(&candidate.history, &current.history);
        let current_descends = history_descends_from(&current.history, &candidate.history);
        match (candidate_descends, current_descends) {
            (true, false) => *current = candidate,
            (false, true) => {}
            (true, true)
                if candidate.history.reasoning_effort == current.history.reasoning_effort
                    && candidate.history.model == current.history.model
                    && candidate.history.execution_modes == current.history.execution_modes
                    && candidate.history.session_incarnation
                        == current.history.session_incarnation
                    && candidate.history.forked_from == current.history.forked_from
                    && candidate.history.forked_from_incarnation
                        == current.history.forked_from_incarnation =>
            {
                if candidate.path == scoped {
                    *current = candidate;
                }
            }
            // Revisited historical selections are not equivalent authorities
            // when their final settings disagree. Exact append prefixes above
            // still establish one-way descent, including selection resets.
            (true, true) | (false, false) => {
                return Err(format!(
                    "divergent session histories for {session_id:?}: {} and {}",
                    current.path.display(),
                    candidate.path.display()
                ));
            }
        }
    }
    Ok(authority.map(|candidate| Authority {
        reasoning_effort: candidate.history.reasoning_effort,
        execution_modes: candidate.history.execution_modes,
        model: candidate.history.model,
        session_incarnation: candidate.history.session_incarnation,
        forked_from: candidate.history.forked_from,
        forked_from_incarnation: candidate.history.forked_from_incarnation,
        workspace_root: candidate.history.workspace_root,
        generation: candidate.history.generation,
        children: candidate.history.children,
        items: candidate.history.items,
        historical: candidate.history.historical,
        path: candidate.path,
        legacy_histories,
    }))
}

fn torn_migration_tail_start(bytes: &[u8]) -> Option<usize> {
    if bytes.is_empty() || bytes.ends_with(b"\n") {
        return None;
    }
    let start = bytes
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map_or(0, |index| index + 1);
    // A complete JSON value with an invalid selection is a schema error, not
    // a torn write. Leave it in place for the strict transcript reader.
    serde_json::from_slice::<serde::de::IgnoredAny>(&bytes[start..])
        .is_err()
        .then_some(start)
}

fn migration_source_workspace(
    filesystem: &Fs,
    path: &Path,
    session_id: &str,
) -> Result<Option<PathBuf>, String> {
    let bytes = filesystem
        .read(path)
        .map_err(|error| format!("could not read {}: {error}", path.display()))?;
    let complete = torn_migration_tail_start(&bytes).unwrap_or(bytes.len());
    transcript_workspace_bytes(path, session_id, &bytes[..complete])
}

fn migration_filesystem(
    path: &Path,
    scoped: &SessionLock,
    sources: &[SessionLock],
) -> Result<Fs, String> {
    let lock_path = path.with_extension("lock");
    std::iter::once(scoped)
        .chain(sources)
        .find(|lock| lock.path == lock_path)
        .ok_or_else(|| format!("no mutation authority for {}", path.display()))?
        .filesystem()
}

fn recover_torn_migration_writes(
    scoped: &Path,
    directory: &Path,
    root: &Path,
    session_id: &str,
    scoped_lock: &SessionLock,
    source_locks: &[SessionLock],
) -> Result<(), String> {
    let mut paths =
        applicable_migration_sources(fs::best_effort_global(), directory, root, session_id)?;
    paths.push(scoped.to_path_buf());
    paths.sort();
    paths.dedup();
    for path in paths {
        // Redirects are sealed and absent paths need no migration. They do not
        // justify creating fresh native lock files during a read-only resume.
        if path != scoped
            && !source_locks
                .iter()
                .any(|source| source.path == path.with_extension("lock"))
        {
            continue;
        }
        let filesystem = migration_filesystem(&path, scoped_lock, source_locks)?;
        let best_effort = fs::best_effort_global();
        let meta = match best_effort.metadata(&path) {
            Ok(meta) => meta,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(format!("could not inspect {}: {error}", path.display())),
        };
        if meta.is_empty() {
            if path == scoped {
                filesystem
                    .remove_file(&path)
                    .map_err(|error| format!("could not remove {}: {error}", path.display()))?;
                sync_parent_directory(&filesystem, &path)?;
            }
            continue;
        }
        // Fast path: complete JSONL files always end with '\n'; check the final
        // byte without loading the entire transcript into memory.
        if let Ok(mut file) = best_effort.open(&path) {
            let mut last = [0u8; 1];
            if file.seek(io::SeekFrom::End(-1)).is_ok()
                && io::Read::read_exact(&mut file, &mut last).is_ok()
                && last[0] == b'\n'
            {
                continue;
            }
        }
        let bytes = best_effort
            .read(&path)
            .map_err(|error| format!("could not read {}: {error}", path.display()))?;
        if bytes.is_empty() && path == scoped {
            filesystem
                .remove_file(&path)
                .map_err(|error| format!("could not remove {}: {error}", path.display()))?;
            sync_parent_directory(&filesystem, &path)?;
            continue;
        }
        let Some(complete) = torn_migration_tail_start(&bytes) else {
            // An interrupted in-place write can leave a complete, valid final
            // JSON record without its terminating newline. Restore the separator
            // under the writer lease so the next append starts on a fresh line.
            if !bytes.is_empty()
                && !bytes.ends_with(b"\n")
                && read_records_bytes_with_options(
                    &path,
                    session_id,
                    &bytes,
                    false,
                    HistoricalCapture::None,
                )
                .is_ok()
            {
                let file = OpenOptions::new()
                    .read(true)
                    .append(true)
                    .open_in(&filesystem, &path)
                    .map_err(|error| format!("could not open {}: {error}", path.display()))?;
                file.append_durable(b"\n").map_err(|error| {
                    format!(
                        "could not repair missing record separator in {}: {error}",
                        path.display()
                    )
                })?;
            }
            continue;
        };
        if complete == 0 && path == scoped {
            filesystem
                .remove_file(&path)
                .map_err(|error| format!("could not remove {}: {error}", path.display()))?;
            sync_parent_directory(&filesystem, &path)?;
        } else {
            let file = OpenOptions::new()
                .write(true)
                .open_in(&filesystem, &path)
                .map_err(|error| format!("could not open {}: {error}", path.display()))?;
            file.set_len(complete as u64)
                .and_then(|_| file.sync_all())
                .map_err(|error| {
                    format!(
                        "could not recover torn migration {}: {error}",
                        path.display()
                    )
                })?;
        }
    }
    Ok(())
}

fn sync_parent_directory(filesystem: &Fs, path: &Path) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| format!("{} has no parent directory", path.display()))?;
    filesystem.sync_directory(parent).map_err(|error| {
        format!(
            "could not sync session directory {}: {error}",
            parent.display()
        )
    })
}

fn applicable_migration_sources(
    filesystem: &Fs,
    directory: &Path,
    root: &Path,
    session_id: &str,
) -> Result<Vec<PathBuf>, String> {
    let global = transcript_path(directory, session_id);
    let mut sources = vec![legacy_transcript(root, session_id)];
    let global_exists = filesystem
        .try_exists(&global)
        .map_err(|error| format!("could not inspect {}: {error}", global.display()))?;
    if !global_exists
        || migration_source_workspace(filesystem, &global, session_id)?
            .as_deref()
            .is_none_or(|stored| stored == root)
    {
        sources.push(global);
    }
    sources.sort();
    sources.dedup();
    Ok(sources)
}

fn lock_migration_sources(
    filesystem: &Fs,
    directory: &Path,
    root: &Path,
    session_id: &str,
) -> Result<Vec<SessionLock>, String> {
    let mut locks = Vec::new();
    let mut locked_paths = Vec::new();
    loop {
        let sources = applicable_migration_sources(filesystem, directory, root, session_id)?;
        let mut pending = Vec::new();
        for source in sources {
            let path = source.with_extension("lock");
            if locked_paths.contains(&path) {
                continue;
            }
            let lock_exists = filesystem
                .try_exists(&path)
                .map_err(|error| format!("could not inspect {}: {error}", path.display()))?;
            let exists = filesystem
                .try_exists(&source)
                .map_err(|error| format!("could not inspect {}: {error}", source.display()))?;
            let sealed = exists
                && matches!(
                    read_authority_candidate(filesystem, &source, session_id, false)
                        .map(|(_, transcript)| transcript),
                    Ok(StoredTranscript::Redirect(_))
                );
            if lock_exists || exists && !sealed {
                pending.push(path);
            }
        }
        if pending.is_empty() {
            return Ok(locks);
        }
        for path in pending {
            let directory = path.parent().ok_or_else(|| {
                format!(
                    "legacy session lock {} has no parent directory",
                    path.display()
                )
            })?;
            filesystem
                .create_dir_all(directory)
                .map_err(|error| format!("could not create legacy session directory: {error}"))?;
            let lock = SessionLock::acquire(path.clone(), true)
                .map_err(|error| format!("legacy {error}"))?;
            locked_paths.push(path);
            locks.push(lock);
        }
        // Re-read source ownership while the applicable locks are held. If a
        // previously absent source appeared, the next iteration locks it too.
    }
}

fn write_migration_record(
    filesystem: &Fs,
    path: &Path,
    record: &impl Serialize,
    create: bool,
) -> Result<(), String> {
    write_migration_record_with(filesystem, path, record, create, |file, encoded| {
        file.write_all(encoded)
    })
}

fn write_migration_record_with(
    filesystem: &Fs,
    path: &Path,
    record: &impl Serialize,
    create: bool,
    write: impl FnOnce(&mut File, &[u8]) -> io::Result<()>,
) -> Result<(), String> {
    let mut encoded = serde_json::to_vec(record)
        .map_err(|error| format!("could not encode transcript record: {error}"))?;
    encoded.push(b'\n');
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    if create {
        options.create_new(true);
    }
    let mut file = options
        .open_in(filesystem, path)
        .map_err(|error| format!("could not open {}: {error}", path.display()))?;
    let original_len = file
        .metadata()
        .map_err(|error| format!("could not inspect {}: {error}", path.display()))?
        .len();
    if !create {
        file.seek(SeekFrom::End(0))
            .map_err(|error| format!("could not seek {}: {error}", path.display()))?;
    }
    if let Err(error) = write(&mut file, &encoded).and_then(|_| file.sync_all()) {
        let rollback = if create {
            drop(file);
            filesystem.remove_file(path)
        } else {
            file.set_len(original_len).and_then(|_| file.sync_all())
        };
        return match rollback {
            Ok(()) => Err(format!("could not persist transcript migration: {error}")),
            Err(rollback) => Err(format!(
                "could not persist transcript migration: {error}; rollback failed: {rollback}"
            )),
        };
    }
    if create {
        sync_parent_directory(filesystem, path)?;
    }
    Ok(())
}

type MigrationMetadata<'a> = (
    Option<&'a [Item]>,
    Option<Option<crate::ReasoningEffort>>,
    Option<&'a str>,
    Option<crate::ExecutionModes>,
    Option<&'a str>,
    Option<&'a str>,
    Option<&'a str>,
);

fn establish_scoped_authority(
    filesystem: &Fs,
    path: &Path,
    session_id: &str,
    root: &Path,
    items: &[Item],
    children: &[DurableChild],
    metadata: MigrationMetadata<'_>,
) -> Result<(), String> {
    let (
        title_seed,
        reasoning_effort,
        model,
        execution_modes,
        session_incarnation,
        forked_from,
        forked_from_incarnation,
    ) = metadata;
    let schema_version = |fallback| {
        if execution_modes.is_some() || reasoning_effort.is_some() {
            EXECUTION_SCHEMA_VERSION
        } else if model.is_some() {
            MODEL_SCHEMA_VERSION
        } else {
            fallback
        }
    };
    let exists = fs::best_effort_global()
        .try_exists(path)
        .map_err(|error| format!("could not inspect {}: {error}", path.display()))?;
    let (mut generation, existing_items, had_children) = if exists {
        match read_records_direct(path, session_id)? {
            StoredTranscript::History(history)
                if history.reasoning_effort == reasoning_effort
                    && history.model.as_deref() == model
                    && history.execution_modes == execution_modes
                    && history.session_incarnation.as_deref() == session_incarnation
                    && history.forked_from.as_deref() == forked_from
                    && history.forked_from_incarnation.as_deref() == forked_from_incarnation
                    && history.items == items
                    && history.children == children
                    && transcript_workspace(path, session_id)?.as_deref() == Some(root) =>
            {
                return Ok(());
            }
            StoredTranscript::History(history) => (
                history
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| "session generation overflowed".to_string())?,
                Some(history.items),
                !history.children.is_empty(),
            ),
            StoredTranscript::Redirect(_) => {
                return Err(format!(
                    "scoped transcript {} is a redirect",
                    path.display()
                ));
            }
        }
    } else {
        (1, None, false)
    };
    let title_seed =
        title_seed.filter(|seed| *seed != items && existing_items.as_deref() != Some(*seed));
    let reasoning_effort_recorded = reasoning_effort.map(recorded_effort);
    if !children.is_empty() || had_children {
        let snapshot = ChildSnapshot {
            replacement: items.to_vec(),
            children: children.to_vec(),
            title_seed: title_seed.map(<[Item]>::to_vec),
        };
        let mut record = RecordRef::new(
            schema_version(CHILD_SCHEMA_VERSION),
            session_id,
            generation,
            Some(root),
        );
        record.reasoning_effort = reasoning_effort_recorded.as_deref();
        record.execution_modes = execution_modes;
        record.model = model;
        record.session_incarnation = session_incarnation;
        record.forked_from = forked_from;
        record.forked_from_incarnation = forked_from_incarnation;
        record.snapshot = Some(&snapshot);
        return write_migration_record(filesystem, path, &record, !exists);
    }
    let mut create = !exists;
    if let Some(title_seed) = title_seed {
        let seed_refs: Vec<&Item> = title_seed.iter().collect();
        let mut record = RecordRef::new(
            schema_version(SCHEMA_VERSION),
            session_id,
            generation,
            Some(root),
        );
        record.replacement = Some(&seed_refs);
        record.reasoning_effort = reasoning_effort_recorded.as_deref();
        record.execution_modes = execution_modes;
        record.model = model;
        record.session_incarnation = session_incarnation;
        record.forked_from = forked_from;
        record.forked_from_incarnation = forked_from_incarnation;
        write_migration_record(filesystem, path, &record, create)?;
        generation = generation
            .checked_add(1)
            .ok_or_else(|| "session generation overflowed".to_string())?;
        create = false;
    }
    let item_refs: Vec<&Item> = items.iter().collect();
    let mut record = RecordRef::new(
        schema_version(SCHEMA_VERSION),
        session_id,
        generation,
        Some(root),
    );
    record.replacement = Some(&item_refs);
    record.reasoning_effort = reasoning_effort_recorded.as_deref();
    record.execution_modes = execution_modes;
    record.model = model;
    record.session_incarnation = session_incarnation;
    record.forked_from = forked_from;
    record.forked_from_incarnation = forked_from_incarnation;
    write_migration_record(filesystem, path, &record, create)?;
    Ok(())
}

fn redirect_legacy_transcript(
    filesystem: &Fs,
    path: &Path,
    target: &Path,
    session_id: &str,
    root: &Path,
) -> Result<(), String> {
    let target = normalized_absolute(target)?;
    let generation = match read_records_direct(path, session_id)? {
        StoredTranscript::History(history) => history
            .generation
            .checked_add(1)
            .ok_or_else(|| "session generation overflowed".to_string())?,
        StoredTranscript::Redirect(current) if normalized_absolute(&current)? == target => {
            return Ok(());
        }
        StoredTranscript::Redirect(_) => {
            return Err(format!("invalid session redirect in {}", path.display()));
        }
    };
    let mut record = RecordRef::new(REDIRECT_SCHEMA_VERSION, session_id, generation, Some(root));
    record.redirect = Some(&target);
    write_migration_record(filesystem, path, &record, false)
}

fn legacy_transcript_for_workspace(
    directory: &Path,
    root: &Path,
    session_id: &str,
) -> Result<Option<PathBuf>, String> {
    // This discovery is only used for native lock cleanup. Read persisted
    // workspace bindings and redirect targets through the same strict service.
    let filesystem = fs::global();
    let global = transcript_path(directory, session_id);
    if filesystem
        .try_exists(&global)
        .map_err(|error| format!("could not inspect {}: {error}", global.display()))?
    {
        let bytes = transcript_snapshot(filesystem, &global, false)?;
        if transcript_workspace_bytes(&global, session_id, &bytes)?
            .as_deref()
            .is_none_or(|stored| stored == root)
        {
            return Ok(Some(global));
        }
    }
    let local = legacy_transcript(root, session_id);
    if filesystem
        .try_exists(&local)
        .map_err(|error| format!("could not inspect {}: {error}", local.display()))?
    {
        read_records_following(filesystem, &local, session_id, 0)?;
        Ok(Some(local))
    } else {
        Ok(None)
    }
}

fn workspace_storage_directory(directory: &Path, root: &Path) -> PathBuf {
    let identity = blake3::hash(root.as_os_str().as_encoded_bytes());
    directory.join(format!("w-{}", identity.to_hex()))
}

fn transcript_path(directory: &Path, session_id: &str) -> PathBuf {
    directory.join(format!("{session_id}.jsonl"))
}

fn metadata_path(directory: &Path, session_id: &str) -> PathBuf {
    directory.join(format!("{session_id}.metadata.json"))
}

fn legacy_transcript(root: &Path, session_id: &str) -> PathBuf {
    transcript_path(&workspace_directory(root), session_id)
}

fn lock_path(directory: &Path, session_id: &str) -> PathBuf {
    directory.join(format!("{session_id}.lock"))
}

#[doc(hidden)]
pub fn validate_id(value: &str) -> Result<(), String> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        Err("session id must be 1-128 ASCII letters, digits, '-' or '_'".into())
    } else {
        Ok(())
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
    use std::io::{BufRead, BufReader};

    use super::*;
    use agentkit_core::{ItemKind, MetadataMap, Part, ReasoningPart};
    use serde_json::json;

    mod context_recovery {
        use super::*;
        use agentkit_core::{FinishReason, SessionId, TurnCancellation};
        use agentkit_loop::*;
        use async_trait::async_trait;
        use std::time::Duration;

        struct RejectOnce;
        struct Model(bool);
        struct Turn(Option<ModelTurnEvent>);

        impl ModelAdapter for RejectOnce {
            type Session = Model;
            async fn start_session(&self, _: SessionConfig) -> Result<Model, LoopError> {
                Ok(Model(false))
            }
        }

        impl ModelSession for Model {
            type Turn = Turn;
            async fn begin_turn(
                &mut self,
                _: TurnRequest,
                _: Option<&TurnCancellation>,
            ) -> Result<Turn, LoopError> {
                if !self.0 {
                    self.0 = true;
                    return Err(LoopError::ProviderFailure(Box::new(ProviderFailure {
                        route: ProviderRoute::Unknown,
                        reason: ProviderFailureReason::InvalidRequest,
                        last_attempt_reason: None,
                        upstream: ProviderClassification {
                            code: UpstreamErrorKind::ContextLengthExceeded,
                            ..Default::default()
                        },
                        accounting: RetryAccounting::default(),
                    })));
                }
                Ok(Turn(Some(ModelTurnEvent::Finished(Box::new(
                    ModelTurnResult {
                        finish_reason: FinishReason::Completed,
                        output_items: vec![Item::text(ItemKind::Assistant, "recovered").into()],
                        usage: None,
                        metadata: MetadataMap::new(),
                        model: None,
                        response_id: None,
                    },
                )))))
            }
        }

        impl ModelTurn for Turn {
            async fn next_event(
                &mut self,
                _: Option<&TurnCancellation>,
            ) -> Result<Option<ModelTurnEvent>, LoopError> {
                Ok(self.0.take())
            }
        }

        struct StagedReplacement {
            mirror: TransientTranscript,
            path: PathBuf,
            fail: bool,
        }

        #[async_trait]
        impl LoopMutator for StagedReplacement {
            async fn mutate(
                &self,
                cursor: &mut TranscriptCursor<'_>,
                ctx: LoopCtx<'_>,
            ) -> Result<(), LoopError> {
                if ctx.point != MutationPoint::ContextLengthRejected {
                    return Ok(());
                }
                let mirrored = self.mirror.snapshot();
                let persisted = fs::read_to_string(&self.path).unwrap();
                cursor.insert(
                    1,
                    Item::text(ItemKind::Context, "replacement summary").into(),
                );
                assert_eq!(self.mirror.snapshot(), mirrored);
                assert_eq!(fs::read_to_string(&self.path).unwrap(), persisted);
                if self.fail {
                    return Err(LoopError::Mutator("reject staged replacement".into()));
                }
                Ok(())
            }
        }

        #[tokio::test]
        async fn committed_recovery_replaces_persistence_and_mirror_but_failed_staging_does_not() {
            for fail in [false, true] {
                let root = tempfile::tempdir().unwrap();
                let opened = open(
                    root.path(),
                    "recovery",
                    false,
                    false,
                    vec![Item::text(ItemKind::System, "system")],
                )
                .unwrap();
                let mirror = TransientTranscript::new(opened.transcript.clone());
                let mut driver = Agent::builder()
                    .model(RejectOnce)
                    .transcript(opened.transcript)
                    .input(vec![Item::text(ItemKind::User, "question")])
                    .context_recovery(ContextRecoveryPolicy {
                        max_attempts: 3,
                        budget: Duration::from_secs(10),
                    })
                    .mutator(StagedReplacement {
                        mirror: mirror.clone(),
                        path: transcript_path(root.path(), "recovery"),
                        fail,
                    })
                    .transcript_observer(opened.observer)
                    .transcript_observer(mirror.clone())
                    .build()
                    .unwrap()
                    .start(SessionConfig::new(SessionId::new("recovery")))
                    .await
                    .unwrap();
                let result = driver.next().await;
                assert_eq!(result.is_err(), fail);
                let canonical: Vec<_> = driver
                    .snapshot()
                    .transcript
                    .into_iter()
                    .map(Arc::unwrap_or_clone)
                    .collect();
                assert_eq!(mirror.snapshot(), canonical);
                assert_eq!(
                    canonical.iter().any(|item| item.kind == ItemKind::Context),
                    !fail
                );
                drop(driver);
                let resumed = open(root.path(), "recovery", true, false, Vec::new()).unwrap();
                assert_eq!(resumed.transcript, canonical);
            }
        }
    }
    #[test]
    fn transient_transcripts_follow_the_conversation_and_can_be_forked() {
        let root = tempfile::tempdir().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let system = Item::text(ItemKind::System, "system");
        let transcript = TransientTranscript::new(vec![system.clone()]);
        let session = agentkit_core::SessionId::new("run-1");
        for item in [
            Item::text(ItemKind::User, "question"),
            Item::text(ItemKind::Assistant, "partial"),
        ] {
            transcript.on_transcript_event(TranscriptEvent {
                session_id: &session,
                item: &Arc::new(item),
            });
        }
        assert_eq!(transcript.snapshot().len(), 3);

        let destination = new_id();
        inherit_into(
            root.path(),
            directory.path(),
            &destination,
            transcript.snapshot(),
            None,
        )
        .unwrap();
        let forked = load_in(root.path(), directory.path(), &destination).unwrap();
        let kinds = forked.iter().map(|item| item.kind).collect::<Vec<_>>();
        assert_eq!(kinds, vec![ItemKind::System, ItemKind::User]);

        transcript.replace(&[system.into(), Item::text(ItemKind::User, "summary").into()]);
        assert_eq!(transcript.snapshot().len(), 2);
    }

    #[test]
    fn fork_lineage_round_trips_and_validates_record_metadata() {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().canonicalize().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let parent_id = new_id();
        let child_id = new_id();

        // Ordinary non-forked session stays on schema <= v8 and gets a durable incarnation.
        let plain = open_with_initial_timestamps_in(
            &workspace,
            directory.path(),
            &parent_id,
            false,
            false,
            vec![Item::text(ItemKind::User, "parent question")],
            InitialTranscriptOptions {
                stamp_items: true,
                commit_creation: true,
                initial_settings: Some(InitialSettings {
                    execution_modes: crate::ExecutionModes::default(),
                    reasoning_effort: None,
                    model: "openai:gpt-5.4".into(),
                    forked_from: None,
                    forked_from_incarnation: None,
                }),
                ..Default::default()
            },
        )
        .unwrap();
        let parent_incarnation = plain.session_incarnation.clone().unwrap();
        assert_eq!(plain.forked_from, None);
        assert_eq!(plain.forked_from_incarnation, None);
        drop(plain);

        let scoped = workspace_storage_directory(directory.path(), &workspace);
        let parent_lines: Vec<serde_json::Value> =
            std::fs::read_to_string(super::transcript_path(&scoped, &parent_id))
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
        assert!(
            parent_lines
                .iter()
                .all(|rec| rec["schema_version"].as_u64()
                    <= Some(u64::from(EXECUTION_SCHEMA_VERSION)))
        );

        // Forked session persists parent lineage & incarnation while staying on schema <= v8
        // so older v8 readers can still list and reopen forks without losing generation 1.
        let child = open_with_initial_timestamps_in(
            &workspace,
            directory.path(),
            &child_id,
            false,
            false,
            vec![Item::text(ItemKind::User, "parent question")],
            InitialTranscriptOptions {
                stamp_items: true,
                commit_creation: true,
                initial_settings: Some(InitialSettings {
                    execution_modes: crate::ExecutionModes::default(),
                    reasoning_effort: None,
                    model: "openai:gpt-5.4".into(),
                    forked_from: Some(parent_id.clone()),
                    forked_from_incarnation: Some(parent_incarnation.clone()),
                }),
                ..Default::default()
            },
        )
        .unwrap();
        let child_incarnation = child.session_incarnation.clone().unwrap();
        assert_ne!(child_incarnation, parent_incarnation);
        assert_eq!(child.forked_from.as_deref(), Some(parent_id.as_str()));
        assert_eq!(
            child.forked_from_incarnation.as_deref(),
            Some(parent_incarnation.as_str())
        );
        drop(child);

        let child_lines: Vec<serde_json::Value> =
            std::fs::read_to_string(super::transcript_path(&scoped, &child_id))
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
        assert!(
            child_lines
                .iter()
                .all(|rec| rec["schema_version"].as_u64()
                    <= Some(u64::from(EXECUTION_SCHEMA_VERSION)))
        );

        // Resume preserves incarnation and fork lineage.
        let resumed = open_with_initial_timestamps_in(
            &workspace,
            directory.path(),
            &child_id,
            true,
            false,
            Vec::new(),
            InitialTranscriptOptions::default(),
        )
        .unwrap();
        assert_eq!(
            resumed.session_incarnation.as_deref(),
            Some(child_incarnation.as_str())
        );
        assert_eq!(resumed.forked_from.as_deref(), Some(parent_id.as_str()));
        assert_eq!(
            resumed.forked_from_incarnation.as_deref(),
            Some(parent_incarnation.as_str())
        );
        drop(resumed);

        // clone_completed_in (fallback subagent fork) persists matching lineage without bumping schema.
        let cloned_id = new_id();
        clone_completed_in(&workspace, directory.path(), &parent_id, &cloned_id).unwrap();
        let cloned = open_with_initial_timestamps_in(
            &workspace,
            directory.path(),
            &cloned_id,
            true,
            false,
            Vec::new(),
            InitialTranscriptOptions::default(),
        )
        .unwrap();
        assert_eq!(cloned.forked_from.as_deref(), Some(parent_id.as_str()));
        assert_eq!(
            cloned.forked_from_incarnation.as_deref(),
            Some(parent_incarnation.as_str())
        );
        assert_ne!(
            cloned.session_incarnation.as_deref(),
            Some(parent_incarnation.as_str())
        );
        drop(cloned);

        // Catalog and cached workspace v2 index expose lineage & incarnation across cold & warm scans
        // without touching a v1 index file.
        let legacy_v1_index = scoped.join("workspace-catalog.v1.json");
        std::fs::write(&legacy_v1_index, b"{\"version\":1}").unwrap();
        for _ in 0..2 {
            let entries = catalog_for_workspace(&workspace, directory.path()).unwrap();
            let parent_entry = entries.iter().find(|e| e.id == parent_id).unwrap();
            let child_entry = entries.iter().find(|e| e.id == child_id).unwrap();
            assert_eq!(
                parent_entry.session_incarnation.as_deref(),
                Some(parent_incarnation.as_str())
            );
            assert_eq!(parent_entry.forked_from, None);
            assert_eq!(
                child_entry.session_incarnation.as_deref(),
                Some(child_incarnation.as_str())
            );
            assert_eq!(child_entry.forked_from.as_deref(), Some(parent_id.as_str()));
            assert_eq!(
                child_entry.forked_from_incarnation.as_deref(),
                Some(parent_incarnation.as_str())
            );
        }
        assert!(scoped.join("workspace-catalog.v2.json").exists());
        assert_eq!(std::fs::read(&legacy_v1_index).unwrap(), b"{\"version\":1}");

        // A v8 per-session sidecar lacking lineage fields is never promoted into the v2 catalog.
        let v2_sidecar = catalog_metadata_path(&scoped, &child_id);
        let mut legacy_sidecar: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&v2_sidecar).unwrap()).unwrap();
        legacy_sidecar.as_object_mut().unwrap().remove("version");
        legacy_sidecar["entry"]
            .as_object_mut()
            .unwrap()
            .remove("forked_from");
        legacy_sidecar["entry"]
            .as_object_mut()
            .unwrap()
            .remove("forked_from_incarnation");
        legacy_sidecar["entry"]
            .as_object_mut()
            .unwrap()
            .remove("session_incarnation");
        let legacy_sidecar_bytes = serde_json::to_vec(&legacy_sidecar).unwrap();
        let legacy_v1_sidecar = scoped.join(format!("{child_id}.catalog.metadata.json"));
        std::fs::write(&legacy_v1_sidecar, &legacy_sidecar_bytes).unwrap();
        // Also overwrite the v2 sidecar with a versionless payload and remove the workspace index
        // so both filename separation and version validation are exercised.
        std::fs::write(&v2_sidecar, &legacy_sidecar_bytes).unwrap();
        let _ = std::fs::remove_file(workspace_catalog_index_path(&scoped));
        let rebuilt = catalog_for_workspace(&workspace, directory.path()).unwrap();
        let rebuilt_child = rebuilt.iter().find(|e| e.id == child_id).unwrap();
        assert_eq!(
            rebuilt_child.forked_from.as_deref(),
            Some(parent_id.as_str())
        );
        assert_eq!(
            rebuilt_child.forked_from_incarnation.as_deref(),
            Some(parent_incarnation.as_str())
        );
        assert_eq!(
            std::fs::read(&legacy_v1_sidecar).unwrap(),
            legacy_sidecar_bytes
        );

        // Cache entry validator rejects malformed or self-referential lineage before publishing.
        let base_entry = CatalogEntry {
            id: "branch".into(),
            title: None,
            preview: None,
            is_subagent: false,
            additional_directories: Vec::new(),
            updated_at: 0,
            session_incarnation: Some("inc-branch".into()),
            forked_from: None,
            forked_from_incarnation: None,
        };
        assert!(valid_cached_catalog_entry(&base_entry, "branch"));
        for bad_parent in ["branch", "../invalid", ""] {
            let mut entry = base_entry.clone();
            entry.forked_from = Some(bad_parent.into());
            assert!(
                !valid_cached_catalog_entry(&entry, "branch"),
                "{bad_parent}"
            );
        }
        let mut orphan_inc = base_entry.clone();
        orphan_inc.forked_from_incarnation = Some("inc-parent".into());
        assert!(!valid_cached_catalog_entry(&orphan_inc, "branch"));
        let mut self_inc = base_entry.clone();
        self_inc.forked_from = Some("parent".into());
        self_inc.forked_from_incarnation = Some("inc-branch".into());
        assert!(!valid_cached_catalog_entry(&self_inc, "branch"));
        let mut bad_self_inc = base_entry.clone();
        bad_self_inc.session_incarnation = Some("../bad".into());
        assert!(!valid_cached_catalog_entry(&bad_self_inc, "branch"));

        // Self-referential fork lineage and orphan parent incarnation are rejected at write time.
        let self_id = new_id();
        assert!(
            open_with_initial_timestamps_in(
                &workspace,
                directory.path(),
                &self_id,
                false,
                false,
                vec![Item::text(ItemKind::User, "self")],
                InitialTranscriptOptions {
                    stamp_items: true,
                    commit_creation: true,
                    initial_settings: Some(InitialSettings {
                        execution_modes: crate::ExecutionModes::default(),
                        reasoning_effort: None,
                        model: "openai:gpt-5.4".into(),
                        forked_from: Some(self_id.clone()),
                        forked_from_incarnation: None,
                    }),
                    ..Default::default()
                },
            )
            .is_err()
        );
        let orphan_inc_id = new_id();
        assert!(
            open_with_initial_timestamps_in(
                &workspace,
                directory.path(),
                &orphan_inc_id,
                false,
                false,
                vec![Item::text(ItemKind::User, "orphan inc")],
                InitialTranscriptOptions {
                    stamp_items: true,
                    commit_creation: true,
                    initial_settings: Some(InitialSettings {
                        execution_modes: crate::ExecutionModes::default(),
                        reasoning_effort: None,
                        model: "openai:gpt-5.4".into(),
                        forked_from: None,
                        forked_from_incarnation: Some("inc-parent".into()),
                    }),
                    ..Default::default()
                },
            )
            .is_err()
        );

        // Reader validation rejects self-parent, self-incarnation, orphan parent incarnation, and conflicts.
        let raw_child =
            std::fs::read_to_string(super::transcript_path(&scoped, &child_id)).unwrap();
        let mut records: Vec<serde_json::Value> = raw_child
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let lineage_idx = records
            .iter()
            .position(|rec| rec.get("forked_from").is_some())
            .unwrap();
        let encode = |recs: &[serde_json::Value]| {
            recs.iter()
                .map(|r| serde_json::to_string(r).unwrap())
                .collect::<Vec<_>>()
                .join("\n")
        };

        let mut self_ref = records.clone();
        self_ref[lineage_idx]["forked_from"] = serde_json::json!(child_id);
        assert!(
            read_records_bytes(Path::new("bad"), &child_id, encode(&self_ref).as_bytes()).is_err()
        );

        let mut self_inc_ref = records.clone();
        self_inc_ref[lineage_idx]["forked_from_incarnation"] = serde_json::json!(child_incarnation);
        assert!(
            read_records_bytes(
                Path::new("bad"),
                &child_id,
                encode(&self_inc_ref).as_bytes()
            )
            .is_err()
        );

        let mut missing_parent_with_inc = records.clone();
        missing_parent_with_inc[lineage_idx]
            .as_object_mut()
            .unwrap()
            .remove("forked_from");
        assert!(
            read_records_bytes(
                Path::new("bad"),
                &child_id,
                encode(&missing_parent_with_inc).as_bytes()
            )
            .is_err()
        );

        let mut conflict_line = records[lineage_idx].clone();
        conflict_line["generation"] = serde_json::json!(records.len() as u64 + 1);
        conflict_line["forked_from"] = serde_json::json!("different-parent");
        records.push(conflict_line);
        assert!(
            read_records_bytes(Path::new("bad"), &child_id, encode(&records).as_bytes()).is_err()
        );
    }

    #[test]
    fn execution_modes_round_trip_independently_and_reset_for_builtin_forks() {
        let root = tempfile::tempdir().unwrap();
        let mut opened = open(
            root.path(),
            "modes",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        assert_eq!(opened.execution_modes, None);
        let original = opened.transcript.clone();
        let effort = Some(crate::ReasoningEffort::High);
        for (ultra, persistent) in [(true, false), (true, true), (false, true), (false, false)] {
            let modes = crate::ExecutionModes { ultra, persistent };
            opened.observer.set_execution_modes(modes).unwrap();
            opened
                .observer
                .set_model_and_reasoning_effort("anthropic:test", effort)
                .unwrap();
            opened.observer.replace(&original).unwrap();
            drop(opened);
            opened = open(root.path(), "modes", true, false, vec![]).unwrap();
            assert_eq!(opened.execution_modes, Some(modes));
            assert_eq!(opened.reasoning_effort, Some(effort));
            assert_eq!(opened.model.as_deref(), Some("anthropic:test"));
            assert_eq!(opened.transcript, original);
        }
        opened
            .observer
            .set_execution_modes(crate::ExecutionModes {
                ultra: true,
                persistent: true,
            })
            .unwrap();
        drop(opened);
        clone_inherited_in(
            &project_root(root.path()),
            &session_directory(root.path()),
            "modes",
            "inherited",
        )
        .unwrap();
        let inherited = open(root.path(), "inherited", true, false, vec![]).unwrap();
        assert_eq!(
            inherited.execution_modes,
            Some(crate::ExecutionModes::default())
        );
        clone_completed(root.path(), "modes", "fork").unwrap();
        let fork = open(root.path(), "fork", true, false, vec![]).unwrap();
        assert_eq!(fork.execution_modes, Some(crate::ExecutionModes::default()));
        let bytes = fs::read_to_string(transcript_path(root.path(), "fork")).unwrap();
        let selection = bytes
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .find(|record| record.get("execution_modes").is_some())
            .unwrap();
        assert_eq!(
            selection["execution_modes"],
            json!({"ultra": false, "persistent": false})
        );
    }

    #[test]
    fn execution_modes_require_version_and_complete_flags() {
        let base = json!({"schema_version": SCHEMA_VERSION, "session_id": "abc",
            "generation": 1, "replacement": [Item::text(ItemKind::System, "system")]});
        let invalid = |record: serde_json::Value| {
            let bytes = format!("{base}\n{record}\n");
            assert!(
                read_records_bytes(Path::new("abc.jsonl"), "abc", bytes.as_bytes()).is_err(),
                "{record}"
            );
        };
        let mut record = json!({"schema_version": EXECUTION_SCHEMA_VERSION, "session_id": "abc", "generation": 2,
            "workspace_root": "/workspace", "model": "anthropic:test"});
        invalid(record.clone());
        for value in [
            json!(null),
            json!([true, false]),
            json!({"ultra": true}),
            json!({"persistent": true}),
            json!({"ultra": false, "persistent": 1}),
            json!({"ultra": false, "persistent": true, "extra": false}),
        ] {
            record["execution_modes"] = value;
            invalid(record.clone());
        }
        record["execution_modes"] = json!({"ultra": false, "persistent": true});
        record["schema_version"] = json!(MODEL_SCHEMA_VERSION);
        invalid(record.clone());
        record["schema_version"] = json!(EXECUTION_SCHEMA_VERSION);
        let duplicate = record
            .to_string()
            .replace(r#""ultra":false"#, r#""ultra":false,"ultra":true"#);
        assert!(serde_json::from_str::<Record>(&duplicate).is_err());
        assert_eq!(torn_migration_tail_start(duplicate.as_bytes()), None);
        record["item"] = json!(Item::text(ItemKind::User, "invalid"));
        invalid(record);
    }

    #[test]
    fn reasoning_effort_absent_changes_reset_and_fork() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "reasoning",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        assert_eq!(opened.reasoning_effort, None);
        let original = opened.transcript.clone();
        drop(opened);
        let mut opened = open(root.path(), "reasoning", true, false, vec![]).unwrap();
        assert_eq!(opened.reasoning_effort, None);
        for effort in [
            Some(crate::ReasoningEffort::Low),
            Some(crate::ReasoningEffort::Medium),
            Some(crate::ReasoningEffort::High),
            crate::ReasoningEffort::from_id("xhigh").unwrap(),
            Some(crate::ReasoningEffort::ProviderDefault),
            None,
        ] {
            opened.observer.set_reasoning_effort(effort).unwrap();
            assert_eq!(load(root.path(), "reasoning").unwrap(), original);
            drop(opened);
            opened = open(root.path(), "reasoning", true, false, vec![]).unwrap();
            assert_eq!(opened.reasoning_effort, Some(effort));
        }
        opened.observer.replace(&original).unwrap();
        drop(opened);
        clone_completed(root.path(), "reasoning", "fork").unwrap();
        let fork = open(root.path(), "fork", true, false, vec![]).unwrap();
        assert_eq!(fork.reasoning_effort, Some(None));
        let reopened = open(root.path(), "reasoning", true, false, vec![]).unwrap();
        assert_eq!(reopened.reasoning_effort, Some(None));
    }

    #[test]
    fn reasoning_effort_legacy_absence_and_redirect_migration() {
        let root = tempfile::tempdir().unwrap();
        let legacy = legacy_directory(root.path());
        write_history(
            &legacy.join("old.jsonl"),
            LEGACY_SCHEMA_VERSION,
            "old",
            &["S", "U"],
            None,
        );
        let old = open(root.path(), "old", true, false, vec![]).unwrap();
        assert_eq!(old.reasoning_effort, None);
        drop(old);
        let opened = open(
            root.path(),
            "selected",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        opened
            .observer
            .set_reasoning_effort(Some(crate::ReasoningEffort::High))
            .unwrap();
        let modes = crate::ExecutionModes {
            ultra: true,
            persistent: true,
        };
        opened.observer.set_execution_modes(modes).unwrap();
        drop(opened);
        let source = legacy.join("selected.jsonl");
        std::fs::rename(transcript_path(root.path(), "selected"), &source).unwrap();
        let resumed = open(root.path(), "selected", true, false, vec![]).unwrap();
        assert_eq!(resumed.execution_modes, Some(modes));
        assert_eq!(
            resumed.reasoning_effort,
            Some(Some(crate::ReasoningEffort::High))
        );
        assert!(matches!(
            read_records_direct(&source, "selected").unwrap(),
            StoredTranscript::Redirect(_)
        ));
        drop(resumed);
        let resumed = open(root.path(), "selected", true, false, vec![]).unwrap();
        assert_eq!(resumed.execution_modes, Some(modes));
        assert_eq!(
            resumed.reasoning_effort,
            Some(Some(crate::ReasoningEffort::High))
        );
    }

    #[test]
    fn reasoning_effort_legacy_selectors_keep_their_original_meaning() {
        let base = json!({"schema_version": SCHEMA_VERSION, "session_id": "abc",
            "generation": 1, "replacement": [Item::text(ItemKind::System, "system")]});
        for (version, id, expected) in [
            (6, "default", None),
            (7, "default", None),
            (6, "auto", Some("wire:auto")),
            (7, "auto", Some("wire:auto")),
            (8, "default", Some("default")),
            (8, "auto", None),
            (8, "wire:auto", Some("wire:auto")),
        ] {
            let record = json!({"schema_version": version, "session_id": "abc", "generation": 2,
                "workspace_root": "/workspace", "reasoning_effort": id});
            let bytes = format!("{base}\n{record}\n");
            let StoredTranscript::History(history) =
                read_records_bytes(Path::new("abc.jsonl"), "abc", bytes.as_bytes()).unwrap()
            else {
                panic!("missing history")
            };
            assert_eq!(
                history
                    .reasoning_effort
                    .unwrap()
                    .as_ref()
                    .map(crate::ReasoningEffort::as_str),
                expected
            );
        }
    }

    #[test]
    fn reasoning_effort_records_validate_schema_payload_and_ids() {
        let base = json!({"schema_version": SCHEMA_VERSION, "session_id": "abc",
            "generation": 1, "replacement": [Item::text(ItemKind::System, "system")]});
        for invalid in [json!("bad id"), json!(42), json!(null), json!({})] {
            let record = json!({"schema_version": REASONING_SCHEMA_VERSION,
                "session_id": "abc", "generation": 2, "workspace_root": "/workspace",
                "reasoning_effort": invalid});
            let bytes = format!("{base}\n{record}\n");
            assert!(read_records_bytes(Path::new("abc.jsonl"), "abc", bytes.as_bytes()).is_err());
        }
        for version in [LEGACY_SCHEMA_VERSION, SCHEMA_VERSION, CHILD_SCHEMA_VERSION] {
            let record = json!({"schema_version": version, "session_id": "abc",
                "generation": 2, "workspace_root": "/workspace", "reasoning_effort": "high"});
            let bytes = format!("{base}\n{record}\n");
            assert!(read_records_bytes(Path::new("abc.jsonl"), "abc", bytes.as_bytes()).is_err());
        }
    }

    #[test]
    fn model_survives_resume_and_fork() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "selected",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        assert_eq!(opened.model, None);
        let original = opened.transcript.clone();
        opened.observer.set_model("anthropic:first").unwrap();
        opened.observer.set_model("anthropic:second").unwrap();
        drop(opened);
        let resumed = open(root.path(), "selected", true, false, vec![]).unwrap();
        assert_eq!(resumed.model.as_deref(), Some("anthropic:second"));
        assert_eq!(resumed.transcript, original);
        drop(resumed);
        clone_completed(root.path(), "selected", "fork").unwrap();
        let fork = open(root.path(), "fork", true, false, vec![]).unwrap();
        assert_eq!(fork.model.as_deref(), Some("anthropic:second"));
    }

    #[test]
    fn unchanged_model_writes_no_record() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "selected",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        opened.observer.set_model("anthropic:same").unwrap();
        opened.observer.checkpoint().unwrap();
        let path = transcript_path(root.path(), "selected");
        let before = fs::read_to_string(&path).unwrap();
        opened.observer.set_model("anthropic:same").unwrap();
        opened.observer.checkpoint().unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), before);
    }

    #[test]
    fn model_records_validate_schema_and_payload() {
        let base = json!({"schema_version": SCHEMA_VERSION, "session_id": "abc",
            "generation": 1, "replacement": [Item::text(ItemKind::System, "system")]});
        let parse = |record: serde_json::Value| {
            let bytes = format!("{base}\n{record}\n");
            read_records_bytes(Path::new("abc.jsonl"), "abc", bytes.as_bytes())
        };
        for version in [
            SCHEMA_VERSION,
            CHILD_SCHEMA_VERSION,
            REASONING_SCHEMA_VERSION,
        ] {
            assert!(
                parse(
                    json!({"schema_version": version, "session_id": "abc", "generation": 2,
                    "workspace_root": "/workspace", "model": "anthropic:x"})
                )
                .is_err()
            );
        }
        for invalid in [
            json!({"schema_version": MODEL_SCHEMA_VERSION, "session_id": "abc", "generation": 2,
                "workspace_root": "/workspace", "model": ""}),
            json!({"schema_version": MODEL_SCHEMA_VERSION, "session_id": "abc", "generation": 2,
                "workspace_root": "/workspace"}),
            json!({"schema_version": MODEL_SCHEMA_VERSION, "session_id": "abc", "generation": 2,
                "model": "anthropic:x"}),
        ] {
            assert!(parse(invalid).is_err());
        }
        // An id from a removed provider must not make the transcript unreadable.
        let Ok(StoredTranscript::History(history)) = parse(
            json!({"schema_version": MODEL_SCHEMA_VERSION, "session_id": "abc",
                "generation": 2, "workspace_root": "/workspace", "model": "retired:x"}),
        ) else {
            panic!("model record should parse");
        };
        assert_eq!(history.model.as_deref(), Some("retired:x"));
    }

    #[test]
    fn model_migration_preserves_selection_and_ancestry() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("abc.jsonl");
        let items = vec![Item::text(ItemKind::System, "system")];
        let lock = SessionLock::acquire(path.with_extension("lock"), true).unwrap();
        let filesystem = lock.filesystem().unwrap();
        let establish = |model| {
            establish_scoped_authority(
                &filesystem,
                &path,
                "abc",
                Path::new("/workspace"),
                &items,
                &[],
                (None, None, model, None, None, None, None),
            )
            .unwrap();
            let bytes = std::fs::read(&path).unwrap();
            let StoredTranscript::History(history) =
                read_records_bytes(&path, "abc", &bytes).unwrap()
            else {
                panic!()
            };
            history
        };
        let first = establish(Some("anthropic:first"));
        assert_eq!(first.model.as_deref(), Some("anthropic:first"));
        let second = establish(Some("anthropic:second"));
        assert_eq!(second.model.as_deref(), Some("anthropic:second"));
        assert!(history_descends_from(&second, &first));
        assert!(!history_descends_from(&first, &second));
    }

    #[test]
    fn reasoning_effort_migration_preserves_joint_ancestry() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("abc.jsonl");
        let items = vec![Item::text(ItemKind::System, "system")];
        let lock = SessionLock::acquire(path.with_extension("lock"), true).unwrap();
        let filesystem = lock.filesystem().unwrap();
        establish_scoped_authority(
            &filesystem,
            &path,
            "abc",
            Path::new("/workspace"),
            &items,
            &[],
            (
                None,
                Some(Some(crate::ReasoningEffort::High)),
                None,
                None,
                None,
                None,
                None,
            ),
        )
        .unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let StoredTranscript::History(high) = read_records_bytes(&path, "abc", &bytes).unwrap()
        else {
            panic!()
        };
        assert_eq!(
            high.reasoning_effort,
            Some(Some(crate::ReasoningEffort::High))
        );
        establish_scoped_authority(
            &filesystem,
            &path,
            "abc",
            Path::new("/workspace"),
            &items,
            &[],
            (None, Some(None), None, None, None, None, None),
        )
        .unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let StoredTranscript::History(reset) = read_records_bytes(&path, "abc", &bytes).unwrap()
        else {
            panic!()
        };
        assert_eq!(reset.reasoning_effort, Some(None));
        assert!(history_descends_from(&reset, &high));
        assert!(!history_descends_from(&high, &reset));
        establish_scoped_authority(
            &filesystem,
            &path,
            "abc",
            Path::new("/workspace"),
            &items,
            &[],
            (
                None,
                Some(Some(crate::ReasoningEffort::High)),
                None,
                None,
                None,
                None,
                None,
            ),
        )
        .unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let StoredTranscript::History(high_again) =
            read_records_bytes(&path, "abc", &bytes).unwrap()
        else {
            panic!()
        };
        assert!(history_descends_from(&high_again, &high));
        assert!(!history_descends_from(&high, &high_again));
    }

    fn session_directory(root: &Path) -> PathBuf {
        root.join("sessions")
    }

    fn project_root(root: &Path) -> PathBuf {
        root.join("project")
    }

    fn open(
        root: &Path,
        session_id: &str,
        resume: bool,
        force: bool,
        initial: Vec<Item>,
    ) -> Result<OpenSession, String> {
        open_in(
            &project_root(root),
            &session_directory(root),
            session_id,
            resume,
            force,
            initial,
        )
    }

    fn load(root: &Path, session_id: &str) -> Result<Vec<Item>, String> {
        load_in(&project_root(root), &session_directory(root), session_id)
    }

    fn clone_completed(root: &Path, source: &str, destination: &str) -> Result<(), String> {
        clone_completed_in(
            &project_root(root),
            &session_directory(root),
            source,
            destination,
        )
    }

    fn remove_stale_lock(root: &Path, session_id: &str) -> Result<(), String> {
        remove_stale_lock_in(&project_root(root), &session_directory(root), session_id)
    }

    fn scoped_directory(root: &Path) -> PathBuf {
        workspace_storage_directory(
            &session_directory(root),
            &canonical_workspace(&project_root(root)),
        )
    }

    fn legacy_directory(root: &Path) -> PathBuf {
        workspace_directory(&canonical_workspace(&project_root(root)))
    }

    fn transcript_path(root: &Path, session_id: &str) -> PathBuf {
        super::transcript_path(&scoped_directory(root), session_id)
    }

    fn session_lock_path(root: &Path, session_id: &str) -> PathBuf {
        super::lock_path(&scoped_directory(root), session_id)
    }

    #[test]
    fn delete_closed_session_removes_load_catalog_and_metadata() {
        let temp = tempfile::tempdir().unwrap();
        fs::create_dir_all(project_root(temp.path())).unwrap();
        drop(
            open(
                temp.path(),
                "delete-me",
                false,
                false,
                vec![Item::text(ItemKind::User, "delete this session")],
            )
            .unwrap(),
        );
        let project = project_root(temp.path());
        let directory = session_directory(temp.path());
        assert!(
            !catalog_for_workspace(&project, &directory)
                .unwrap()
                .is_empty()
        );
        let metadata = metadata_path(&scoped_directory(temp.path()), "delete-me");
        fs::write(&metadata, b"{\"display_name\":\"old name\"}").unwrap();
        let pending = transcript_path(temp.path(), "delete-me").with_extension("creating");
        std::fs::write(&pending, b"").unwrap();
        delete_in(&project, &directory, "delete-me").unwrap();
        assert!(!pending.exists());
        assert!(load(temp.path(), "delete-me").is_err());
        assert!(
            catalog_for_workspace(&project, &directory)
                .unwrap()
                .is_empty()
        );
        assert!(!metadata.exists());
        assert!(!transcript_path(temp.path(), "delete-me").exists());
    }

    #[test]
    fn delete_retry_clears_only_the_orphaned_workspace_marker() {
        let root = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let id = new_id();
        let save = |workspace: &Path| {
            super::open(
                workspace,
                &id,
                false,
                false,
                vec![Item::text(ItemKind::User, "history")],
            )
            .unwrap()
        };
        let source = save(root.path());
        let path = source.observer.0.lock().unwrap().path.clone();
        let marker = path.with_extension("creating");
        drop(source);

        // A directory in place of the marker makes unlink fail after the
        // transcript has already been removed. Restore a removable marker.
        std::fs::create_dir(&marker).unwrap();
        assert!(super::delete_workspace(root.path(), &id).is_err());
        assert!(!path.exists());
        std::fs::remove_dir(&marker).unwrap();
        std::fs::write(&marker, b"").unwrap();
        assert!(super::fork_snapshot(root.path(), &id).is_err());
        assert!(super::delete_workspace(other.path(), &id).is_err());
        assert!(marker.exists());

        drop(save(other.path()));
        // After the actor closes, an ID-only retry starts at the server's
        // original cwd, which may be the workspace with surviving history.
        for cwd in [root.path(), other.path()] {
            assert!(super::delete(cwd, &id).unwrap_err().contains("ambiguous"));
            assert!(marker.exists());
            assert!(super::load(other.path(), &id).is_ok());
        }
        super::delete_workspace(root.path(), &id).unwrap();
        assert!(!marker.exists());
        assert!(super::fork_snapshot(root.path(), &id).unwrap().is_none());
        assert!(super::delete_workspace(root.path(), &id).is_err());
        assert!(super::load(other.path(), &id).is_ok());
        super::delete_workspace(other.path(), &id).unwrap();

        std::fs::write(&marker, b"").unwrap();
        super::delete(root.path(), &id).unwrap();
        assert!(!marker.exists());
    }

    #[test]
    fn delete_does_not_recreate_removed_workspace() {
        let temp = tempfile::tempdir().unwrap();
        fs::create_dir_all(project_root(temp.path())).unwrap();
        drop(
            open(
                temp.path(),
                "delete-me",
                false,
                false,
                vec![Item::text(ItemKind::User, "history")],
            )
            .unwrap(),
        );
        let project = project_root(temp.path());
        fs::remove_dir_all(&project).unwrap();
        delete_in(&project, &session_directory(temp.path()), "delete-me").unwrap();
        assert!(!project.exists());
        assert!(load(temp.path(), "delete-me").is_err());
    }

    #[test]
    fn delete_rejects_active_session_without_changing_history() {
        let temp = tempfile::tempdir().unwrap();
        let active = open(
            temp.path(),
            "active",
            false,
            false,
            vec![Item::text(ItemKind::User, "keep")],
        )
        .unwrap();
        let before = load(temp.path(), "active").unwrap();
        let error = delete_in(
            &project_root(temp.path()),
            &session_directory(temp.path()),
            "active",
        )
        .unwrap_err();
        assert!(error.contains("actively locked"), "{error}");
        assert_eq!(load(temp.path(), "active").unwrap(), before);
        drop(active);
        delete_in(
            &project_root(temp.path()),
            &session_directory(temp.path()),
            "active",
        )
        .unwrap();
    }

    #[test]
    fn delete_is_workspace_isolated_and_id_routing_rejects_ambiguity() {
        let temp = tempfile::tempdir().unwrap();
        let directory = session_directory(temp.path());
        let first = temp.path().join("first");
        let second = temp.path().join("second");
        for root in [&first, &second] {
            drop(
                open_in(
                    root,
                    &directory,
                    "same",
                    false,
                    false,
                    vec![Item::text(ItemKind::User, "keep workspace separate")],
                )
                .unwrap(),
            );
        }
        assert!(
            resolve_delete_workspace_in(&first, &directory, "same")
                .unwrap_err()
                .contains("ambiguous")
        );
        delete_in(&first, &directory, "same").unwrap();
        assert!(load_in(&first, &directory, "same").is_err());
        assert!(load_in(&second, &directory, "same").is_ok());
        assert_eq!(
            resolve_delete_workspace_in(&first, &directory, "same").unwrap(),
            canonical_workspace(&second)
        );
        assert!(delete_in(&first, &directory, "same").is_err());
        assert!(load_in(&second, &directory, "same").is_ok());
    }

    #[test]
    fn delete_removes_migrated_legacy_redirect_without_resurrection() {
        let temp = tempfile::tempdir().unwrap();
        let project = project_root(temp.path());
        let directory = session_directory(temp.path());
        let legacy = super::transcript_path(&legacy_directory(temp.path()), "legacy");
        write_history(
            &legacy,
            SCHEMA_VERSION,
            "legacy",
            &["old"],
            Some(canonical_workspace(&project)),
        );
        drop(open(temp.path(), "legacy", true, false, Vec::new()).unwrap());
        assert!(legacy.exists());
        delete_in(&project, &directory, "legacy").unwrap();
        assert!(!legacy.exists());
        assert!(load(temp.path(), "legacy").is_err());
        assert!(
            catalog_for_workspace(&project, &directory)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn delete_rejects_unbound_global_fallback_before_mutation() {
        let temp = tempfile::tempdir().unwrap();
        drop(
            open(
                temp.path(),
                "collision",
                false,
                false,
                vec![Item::text(ItemKind::User, "scoped")],
            )
            .unwrap(),
        );
        let global = super::transcript_path(&session_directory(temp.path()), "collision");
        write_history(&global, SCHEMA_VERSION, "collision", &["unowned"], None);
        let before = load(temp.path(), "collision").unwrap();
        assert!(
            delete_in(
                &project_root(temp.path()),
                &session_directory(temp.path()),
                "collision"
            )
            .unwrap_err()
            .contains("no workspace binding")
        );
        assert!(global.exists());
        assert_eq!(load(temp.path(), "collision").unwrap(), before);
    }

    fn item_text(item: &Item) -> &str {
        let Some(Part::Text(text)) = item.parts.first() else {
            panic!("expected text item");
        };
        &text.text
    }

    fn write_history(
        path: &Path,
        schema_version: u32,
        session_id: &str,
        texts: &[&str],
        workspace_root: Option<PathBuf>,
    ) -> Vec<Item> {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let items = texts
            .iter()
            .enumerate()
            .map(|(index, text)| {
                Item::text(ItemKind::System, *text).with_created_at(Timestamp((index + 1) as u64))
            })
            .collect::<Vec<_>>();
        let encoded = items
            .iter()
            .enumerate()
            .map(|(index, item)| {
                serde_json::to_string(&Record {
                    schema_version,
                    session_id: session_id.into(),
                    generation: (index + 1) as u64,
                    workspace_root: workspace_root.clone(),
                    item: Some(item.clone()),
                    replacement: None,
                    redirect: None,
                    child: None,
                    reasoning_effort: None,
                    execution_modes: None,
                    model: None,
                    snapshot: None,
                    session_incarnation: None,
                    forked_from: None,
                    forked_from_incarnation: None,
                })
                .unwrap()
            })
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(path, format!("{encoded}\n")).unwrap();
        items
    }

    fn durable_child() -> DurableChild {
        DurableChild {
            id: "handle-1".into(),
            acp_session_id: "actual-acp-session".into(),
            name: "Ada".into(),
            task: "Inspect recovery".into(),
            generation: 2,
            handle_generation: 2,
            output: json!({"answer": "done"}),
            updates: Some(json!({"items": [], "truncated": false})),
            harness: "acp.kit".into(),
            model: None,
            root: PathBuf::from("/workspace"),
            depth: 1,
            lifecycle: ChildLifecycle::Idle,
            created_at_unix_ms: 123,
        }
    }

    // Each input value is one committed record; use the real strict reader.
    fn child_history_bytes(payloads: impl IntoIterator<Item = serde_json::Value>) -> Vec<u8> {
        let mut bytes = Vec::new();
        for (index, mut payload) in payloads.into_iter().enumerate() {
            payload["schema_version"] = json!(if payload.get("child").is_some()
                || payload.get("snapshot").is_some()
            {
                CHILD_SCHEMA_VERSION
            } else {
                SCHEMA_VERSION
            });
            payload["session_id"] = json!("abc");
            payload["generation"] = json!(index + 1);
            payload["workspace_root"] = json!("/workspace");
            serde_json::to_writer(&mut bytes, &payload).unwrap();
            bytes.push(b'\n');
        }
        bytes
    }

    fn parsed_child_history(bytes: &[u8]) -> TranscriptHistory {
        let StoredTranscript::History(history) =
            read_records_bytes(Path::new("abc.jsonl"), "abc", bytes).unwrap()
        else {
            panic!("expected history");
        };
        *history
    }

    #[test]
    fn child_ancestry_requires_a_joint_record_boundary() {
        let t1 = vec![Item::text(ItemKind::System, "first")];
        let t2 = vec![Item::text(ItemKind::System, "second")];
        let child = durable_child();
        let ancestor = parsed_child_history(&child_history_bytes([
            json!({"replacement": t1}),
            json!({"child": child}),
        ]));
        let divergent = parsed_child_history(&child_history_bytes([
            json!({"replacement": t1}),
            json!({"replacement": t2}),
            json!({"child": child}),
        ]));
        assert!(!history_descends_from(&divergent, &ancestor));
        let descendant = parsed_child_history(&child_history_bytes([
            json!({"replacement": t1}),
            json!({"child": child}),
            json!({"replacement": t2}),
        ]));
        assert!(history_descends_from(&descendant, &ancestor));
        let seeded = parsed_child_history(&child_history_bytes([json!({
            "snapshot": {"replacement": t2, "children": [child], "title_seed": t1}
        })]));
        assert!(!history_descends_from(&seeded, &ancestor));
    }

    #[test]
    fn child_history_retains_individual_deltas_not_accumulated_maps() {
        let children: Vec<_> = (0..128)
            .map(|index| {
                let mut child = durable_child();
                child.id = format!("child-{index}");
                child
            })
            .collect();
        let payloads = std::iter::once(json!({
            "replacement": [Item::text(ItemKind::System, "system")]
        }))
        .chain(children.iter().map(|child| json!({"child": child})));
        let history = parsed_child_history(&child_history_bytes(payloads));
        // HistoryEntry::Child owns exactly the incoming child, not a snapshot.
        // Iterate the real record boundary rather than adding work counters.
        let retained = history
            .ancestry
            .iter()
            .filter_map(|(entry, _)| match entry {
                HistoryEntry::Child(child) => Some(child.as_ref()),
                HistoryEntry::Replacement(_) => None,
                _ => panic!("ordinary child records must remain individual deltas"),
            });
        assert!(retained.eq(children.iter()));
    }

    #[test]
    fn reordered_child_migration_is_atomic_and_retryable() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("abc.jsonl");
        let lock = SessionLock::acquire(path.with_extension("lock"), true).unwrap();
        let filesystem = lock.filesystem().unwrap();
        let items = vec![Item::text(ItemKind::System, "system")];
        let mut a = durable_child();
        a.id = "a".into();
        let mut b = a.clone();
        b.id = "b".into();
        let before = child_history_bytes([
            json!({"replacement": items}),
            json!({"child": a}),
            json!({"child": b}),
        ]);
        b.lifecycle = ChildLifecycle::Closed;
        a.lifecycle = ChildLifecycle::Closed;
        // Source advances B before A, opposite to snapshot's ID order.
        let mut source = before.clone();
        for (generation, child) in [(4, &b), (5, &a)] {
            let record = json!({"schema_version": CHILD_SCHEMA_VERSION,
                "session_id": "abc", "generation": generation,
                "workspace_root": "/workspace", "child": child});
            serde_json::to_writer(&mut source, &record).unwrap();
            source.push(b'\n');
        }
        let authority = parsed_child_history(&source);
        fs::write(&path, &before).unwrap();
        establish_scoped_authority(
            &filesystem,
            &path,
            "abc",
            Path::new("/workspace"),
            &items,
            &authority.children,
            (None, None, None, None, None, None, None),
        )
        .unwrap();
        let complete = fs::read_to_string(&path).unwrap();
        let checkpoint: Record = serde_json::from_str(complete.lines().last().unwrap()).unwrap();
        assert!(checkpoint.snapshot.is_some());
        assert!(checkpoint.child.is_none());
        let encoded_len = serde_json::to_vec(&checkpoint).unwrap().len() + 1;
        for cut in [1, encoded_len / 2, encoded_len - 1] {
            fs::write(&path, &before).unwrap();
            let error = write_migration_record_with(
                &filesystem,
                &path,
                &checkpoint,
                false,
                |file, encoded| {
                    file.write_all(&encoded[..cut])?;
                    Err(io::Error::other("injected snapshot failure"))
                },
            )
            .unwrap_err();
            assert!(error.contains("injected snapshot failure"));
            assert_eq!(fs::read(&path).unwrap(), before);
            assert!(history_descends_from(
                &authority,
                &parsed_child_history(&fs::read(&path).unwrap())
            ));
            establish_scoped_authority(
                &filesystem,
                &path,
                "abc",
                Path::new("/workspace"),
                &items,
                &authority.children,
                (None, None, None, None, None, None, None),
            )
            .unwrap();
            let restored = parsed_child_history(&fs::read(&path).unwrap());
            assert_eq!(restored.children, authority.children);
            assert!(history_descends_from(&restored, &authority));
        }
    }

    #[test]
    fn failed_joint_snapshot_creation_removes_partial_file() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("abc.jsonl");
        let lock = SessionLock::acquire(path.with_extension("lock"), true).unwrap();
        let filesystem = lock.filesystem().unwrap();
        let bytes = child_history_bytes([json!({"snapshot": {
            "replacement": [Item::text(ItemKind::System, "system")],
            "children": [durable_child()]
        }})]);
        let record: Record = serde_json::from_slice(&bytes).unwrap();
        assert!(
            write_migration_record_with(&filesystem, &path, &record, true, |file, encoded| {
                file.write_all(&encoded[..encoded.len() / 2])?;
                Err(io::Error::other("injected snapshot creation failure"))
            })
            .is_err()
        );
        assert!(!filesystem.try_exists(&path).unwrap());
        write_migration_record(&filesystem, &path, &record, true).unwrap();
        assert_eq!(
            parsed_child_history(&fs::read(&path).unwrap()).children,
            vec![durable_child()]
        );
    }

    #[test]
    fn joint_snapshot_replaces_children_but_ordinary_replacement_preserves_them() {
        let child = durable_child();
        let initial = json!({"snapshot": {
            "replacement": [Item::text(ItemKind::System, "initial")],
            "children": [child]
        }});
        let replacement = json!({"replacement": [Item::text(ItemKind::System, "summary")]});
        let history =
            parsed_child_history(&child_history_bytes([initial.clone(), replacement.clone()]));
        assert_eq!(history.children, vec![child]);
        let cleared = parsed_child_history(&child_history_bytes([
            initial,
            replacement,
            json!({"snapshot": {
                "replacement": [Item::text(ItemKind::System, "reset")], "children": []
            }}),
        ]));
        assert!(cleared.children.is_empty());
    }

    #[test]
    fn joint_snapshot_rejects_malformed_and_mixed_payloads() {
        let snapshot = json!({"snapshot": {
            "replacement": [Item::text(ItemKind::System, "system")],
            "children": [durable_child()]
        }});
        let mut duplicate = snapshot.clone();
        duplicate["snapshot"]["children"] = json!([durable_child(), durable_child()]);
        let mut malformed = snapshot.clone();
        malformed["snapshot"]["children"][0]["generation"] = json!(0);
        let mut unknown = snapshot.clone();
        unknown["snapshot"]["extra"] = json!(true);
        let mut empty = snapshot.clone();
        empty["snapshot"]["replacement"] = json!([]);
        let mut mixed = snapshot.clone();
        mixed["child"] = json!(durable_child());
        for payload in [duplicate, malformed, unknown, empty, mixed] {
            let bytes = child_history_bytes([payload]);
            assert!(read_records_bytes(Path::new("abc.jsonl"), "abc", &bytes).is_err());
        }
        let mut old: serde_json::Value =
            serde_json::from_slice(&child_history_bytes([snapshot])).unwrap();
        for version in [SCHEMA_VERSION, REDIRECT_SCHEMA_VERSION] {
            old["schema_version"] = json!(version);
            assert!(
                read_records_bytes(
                    Path::new("abc.jsonl"),
                    "abc",
                    &serde_json::to_vec(&old).unwrap()
                )
                .is_err()
            );
        }
    }

    #[test]
    fn durable_child_write_respects_pending_publication() {
        let root = tempfile::tempdir().unwrap();
        let opened = open_with_initial_timestamps_in(
            &project_root(root.path()),
            &session_directory(root.path()),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
            InitialTranscriptOptions {
                stamp_items: true,
                commit_creation: false,
                initial_settings: None,
                ..Default::default()
            },
        )
        .unwrap();
        let prepared = opened.observer.prepare_creation().unwrap();
        let path = transcript_path(root.path(), "abc");
        let before = fs::read(&path).unwrap();
        let child = durable_child();
        assert!(opened.observer.persist_child(&child).is_err());
        assert_eq!(fs::read(&path).unwrap(), before);
        prepared.commit();
        opened.observer.persist_child(&child).unwrap();
        drop(opened);
        assert_eq!(
            open(root.path(), "abc", true, false, Vec::new())
                .unwrap()
                .children,
            vec![child]
        );
    }

    #[test]
    fn durable_children_survive_replacement_reopen_and_close() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        assert!(opened.children.is_empty());
        let mut child = durable_child();
        opened.observer.persist_child(&child).unwrap();
        child.lifecycle = ChildLifecycle::Interrupted;
        opened.observer.persist_child(&child).unwrap();
        opened.observer.replace(&opened.transcript).unwrap();
        drop(opened);
        let opened = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(opened.children, vec![child.clone()]);
        assert_eq!(opened.transcript.len(), 1);
        child.lifecycle = ChildLifecycle::Closed;
        opened.observer.persist_child(&child).unwrap();
        drop(opened);
        let reopened = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(reopened.children, vec![child]);
        let records: Vec<Record> = fs::read_to_string(transcript_path(root.path(), "abc"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let child_records: Vec<_> = records
            .iter()
            .filter(|record| record.child.is_some())
            .collect();
        assert_eq!(child_records.len(), 3);
        assert!(
            child_records
                .iter()
                .all(|record| record.schema_version == CHILD_SCHEMA_VERSION
                    && record.item.is_none()
                    && record.replacement.is_none()
                    && record.redirect.is_none())
        );
    }

    #[test]
    fn durable_children_survive_reconstruction_and_are_not_forked() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        let child = durable_child();
        opened.observer.persist_child(&child).unwrap();
        fs::remove_file(transcript_path(root.path(), "abc")).unwrap();
        write(&opened.observer, &Item::text(ItemKind::User, "continued"));
        clone_completed(root.path(), "abc", "fork").unwrap();
        let fork = open(root.path(), "fork", true, false, Vec::new()).unwrap();
        assert!(fork.children.is_empty());
        drop(opened);
        let reopened = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(reopened.children, vec![child]);
    }

    #[test]
    fn durable_child_records_reject_malformed_and_mixed_payloads() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        opened.observer.persist_child(&durable_child()).unwrap();
        drop(opened);
        let path = transcript_path(root.path(), "abc");
        let records: Vec<Record> = fs::read_to_string(transcript_path(root.path(), "abc"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let initial = serde_json::to_string(&records[0]).unwrap();
        let child = serde_json::to_value(&records[1]).unwrap();
        let mut malformed = child.clone();
        malformed["child"]["unexpected"] = json!(true);
        let mut wrong_type = child.clone();
        wrong_type["child"]["generation"] = json!("two");
        let mut mixed = child.clone();
        mixed["item"] = serde_json::to_value(Item::text(ItemKind::System, "mixed")).unwrap();
        let mut legacy = child;
        legacy["schema_version"] = json!(SCHEMA_VERSION);
        for invalid in [malformed, wrong_type, mixed, legacy] {
            let encoded = format!("{initial}\n{}\n", serde_json::to_string(&invalid).unwrap());
            assert!(read_records_bytes(&path, "abc", encoded.as_bytes()).is_err());
        }
    }

    #[test]
    fn durable_children_survive_legacy_relocation() {
        let root = tempfile::tempdir().unwrap();
        let project = canonical_workspace(&project_root(root.path()));
        let legacy = super::transcript_path(&session_directory(root.path()), "abc");
        write_history(
            &legacy,
            SCHEMA_VERSION,
            "abc",
            &["system"],
            Some(project.clone()),
        );
        let child = durable_child();
        write_migration_record(
            fs::global(),
            &legacy,
            &Record {
                schema_version: CHILD_SCHEMA_VERSION,
                session_id: "abc".into(),
                generation: 2,
                workspace_root: Some(project),
                item: None,
                replacement: None,
                redirect: None,
                child: Some(child.clone()),
                reasoning_effort: None,
                execution_modes: None,
                model: None,
                snapshot: None,
                session_incarnation: None,
                forked_from: None,
                forked_from_incarnation: None,
            },
            false,
        )
        .unwrap();
        let opened = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(opened.children, vec![child.clone()]);
        drop(opened);
        let reopened = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(reopened.children, vec![child]);
    }

    #[test]
    fn generated_ids_are_valid_unique_and_durable() {
        let first = new_id();
        let second = new_id();
        assert!(first.starts_with("s-"));
        assert!(second.starts_with("s-"));
        assert_ne!(first, second);
        assert!(first.len() <= 128);
        validate_id(&first).unwrap();
        validate_id(&second).unwrap();
    }

    #[test]
    fn incomplete_new_transcript_is_removed_but_committed_transcript_is_kept() {
        let root = tempfile::tempdir().unwrap();
        let failed = root.path().join("failed.jsonl");
        fs::write(&failed, "partial").unwrap();
        drop(CreatedTranscript::new(
            Some(failed.clone()),
            fs::global().clone(),
            None,
        ));
        assert!(!failed.exists());

        let committed = root.path().join("committed.jsonl");
        fs::write(&committed, "complete").unwrap();
        CreatedTranscript::new(Some(committed.clone()), fs::global().clone(), None).keep();
        assert!(committed.exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_lock_path_cannot_be_renamed_while_held() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("held.lock");
        let renamed = root.path().join("renamed.lock");
        let lock = SessionLock::acquire(path.clone(), false).unwrap();

        assert!(
            fs::rename(&path, &renamed).is_err(),
            "held lock path was renamed"
        );
        assert!(lock.check().is_ok());
        drop(lock);
        assert!(!path.exists());
    }

    #[test]
    fn appends_versioned_generations_and_resumes() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        opened.observer.on_transcript_event(TranscriptEvent {
            session_id: &agentkit_core::SessionId::new("abc"),
            item: &Arc::new(Item::text(ItemKind::User, "hello").with_created_at(Timestamp(123))),
        });
        drop(opened);
        let resumed = open(
            root.path(),
            "abc",
            true,
            false,
            vec![Item::text(ItemKind::System, "ignored")],
        )
        .unwrap();
        assert_eq!(resumed.transcript.len(), 2);
        assert!(resumed.transcript[0].created_at.is_some());
        assert_eq!(resumed.transcript[1].created_at, Some(Timestamp(123)));
        let text = fs::read_to_string(transcript_path(root.path(), "abc")).unwrap();
        assert!(text.contains(&format!("\"schema_version\":{SCHEMA_VERSION}")));
        assert!(text.contains("\"generation\":2"));
        assert!(text.contains("\"workspace_root\""));
    }

    #[test]
    fn observer_rejects_unstamped_items() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();

        opened.observer.on_transcript_event(TranscriptEvent {
            session_id: &agentkit_core::SessionId::new("abc"),
            item: &Arc::new(Item::text(ItemKind::User, "unstamped")),
        });
        assert!(!opened.observer.0.is_poisoned());
        assert_eq!(opened.observer.0.lock().unwrap().generation, 1);
        assert_eq!(load(root.path(), "abc").unwrap().len(), 1);
    }

    #[test]
    fn persisted_tool_boundaries_preserve_loop_timestamps() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        write(&opened.observer, &call_item("call-1"));
        write(
            &opened.observer,
            &Item::new(
                ItemKind::Tool,
                vec![Part::ToolResult(agentkit_core::ToolResultPart::success(
                    "call-1",
                    agentkit_core::ToolOutput::text("done"),
                ))],
            ),
        );

        let items = stored(root.path());
        assert!(items.iter().all(|item| item.created_at.is_some()));
        let dispatched = items[1].created_at.unwrap().0;
        let completed = items[2].created_at.unwrap().0;
        assert!(completed >= dispatched);
    }

    #[test]
    fn reads_legacy_null_and_missing_timestamps() {
        let root = tempfile::tempdir().unwrap();
        let directory = legacy_directory(root.path());
        fs::create_dir_all(&directory).unwrap();
        let mut missing = serde_json::to_value(Item::text(ItemKind::System, "missing")).unwrap();
        missing.as_object_mut().unwrap().remove("created_at");
        let lines = [
            serde_json::json!({
                "schema_version": LEGACY_SCHEMA_VERSION,
                "session_id": "abc",
                "generation": 1,
                "item": missing,
            }),
            serde_json::json!({
                "schema_version": LEGACY_SCHEMA_VERSION,
                "session_id": "abc",
                "generation": 2,
                "item": Item::text(ItemKind::System, "null"),
            }),
        ];
        let stored = lines
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        fs::write(directory.join("abc.jsonl"), stored).unwrap();

        let loaded = load(root.path(), "abc").unwrap();
        assert_eq!(loaded.len(), 2);
        assert!(loaded.iter().all(|item| item.created_at.is_none()));
    }

    #[test]
    fn cloning_preserves_historical_unknown_timestamps() {
        let root = tempfile::tempdir().unwrap();
        let directory = legacy_directory(root.path());
        fs::create_dir_all(&directory).unwrap();
        let lines = [
            serde_json::json!({
                "schema_version": LEGACY_SCHEMA_VERSION,
                "session_id": "source",
                "generation": 1,
                "item": Item::text(ItemKind::System, "unknown"),
            }),
            serde_json::json!({
                "schema_version": LEGACY_SCHEMA_VERSION,
                "session_id": "source",
                "generation": 2,
                "item": Item::text(ItemKind::User, "known").with_created_at(Timestamp(77)),
            }),
        ];
        let stored = lines
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        fs::write(directory.join("source.jsonl"), stored).unwrap();

        clone_completed(root.path(), "source", "branch").unwrap();

        let cloned = load(root.path(), "branch").unwrap();
        assert_eq!(cloned[0].created_at, None);
        assert_eq!(cloned[1].created_at, Some(Timestamp(77)));
    }

    #[test]
    fn cloning_rebinds_continuation_metadata_to_the_branch() {
        let root = tempfile::tempdir().unwrap();
        let mut metadata = MetadataMap::new();
        metadata.insert(
            "openai.responses.continuation.v1".into(),
            json!({ "session_id": "source" }),
        );
        metadata.insert("preserved".into(), true.into());
        let source = open(
            root.path(),
            "source",
            false,
            false,
            vec![Item::new(
                ItemKind::Assistant,
                vec![Part::Reasoning(
                    ReasoningPart::summary("thought").with_metadata(metadata),
                )],
            )],
        )
        .unwrap();
        drop(source);

        clone_completed(root.path(), "source", "branch").unwrap();

        let source = load(root.path(), "source").unwrap();
        let branch = load(root.path(), "branch").unwrap();
        let Part::Reasoning(source) = &source[0].parts[0] else {
            panic!("expected source reasoning");
        };
        let Part::Reasoning(branch) = &branch[0].parts[0] else {
            panic!("expected branch reasoning");
        };
        assert!(
            source
                .metadata
                .contains_key("openai.responses.continuation.v1")
        );
        assert_eq!(
            source.metadata["openai.responses.continuation.v1"]["session_id"],
            "source"
        );
        assert_eq!(
            branch.metadata["openai.responses.continuation.v1"]["session_id"],
            "branch"
        );
        assert_eq!(branch.metadata["preserved"], true);
    }

    #[test]
    fn replacement_is_canonical_across_resume_and_later_appends() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        write(&opened.observer, &Item::text(ItemKind::User, "discard me"));
        let original_timestamp = opened.transcript[0].created_at;
        let replacement = vec![
            opened.transcript[0].clone(),
            Item::text(ItemKind::Context, "summary"),
        ];
        opened.observer.replace(&replacement).unwrap();
        write(&opened.observer, &Item::text(ItemKind::User, "after"));
        drop(opened);

        let resumed = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(resumed.transcript.len(), 3);
        assert_eq!(resumed.transcript[1].kind, ItemKind::Context);
        assert_eq!(resumed.transcript[2].kind, ItemKind::User);
        assert_eq!(resumed.transcript[0].created_at, original_timestamp);
        assert_eq!(resumed.transcript[1].created_at, None);
        assert!(resumed.transcript[2].created_at.is_some());
        let stored = fs::read_to_string(transcript_path(root.path(), "abc")).unwrap();
        assert!(stored.contains("\"replacement\""));
        assert!(stored.contains("\"generation\":4"));
    }

    fn call_item(id: &str) -> Item {
        Item::new(
            ItemKind::Assistant,
            vec![Part::ToolCall(agentkit_core::ToolCallPart::new(
                id,
                "compose",
                serde_json::json!({}),
            ))],
        )
    }

    fn write(observer: &SessionObserver, item: &Item) {
        let mut item = item.clone();
        stamp_item(&mut item, Timestamp::now());
        observer.on_transcript_event(TranscriptEvent {
            session_id: &agentkit_core::SessionId::new("abc"),
            item: &Arc::new(item),
        });
    }

    fn stored(root: &Path) -> Vec<Item> {
        read_records(&transcript_path(root, "abc"), "abc")
            .unwrap()
            .0
    }

    /// The writer records what the loop commits and nothing else: closing an
    /// interrupted call is the loop's job, and synthesizing anything here would
    /// duplicate the result it already appended.
    #[test]
    fn the_writer_records_exactly_what_it_is_given() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        write(&opened.observer, &call_item("call-1"));
        write(
            &opened.observer,
            &Item::new(
                ItemKind::Tool,
                vec![Part::ToolResult(agentkit_core::ToolResultPart::success(
                    "call-1",
                    agentkit_core::ToolOutput::text("done"),
                ))],
            ),
        );
        write(&opened.observer, &Item::text(ItemKind::User, "next"));

        assert_eq!(stored(root.path()).len(), 4, "nothing extra was recorded");
    }

    #[test]
    fn resuming_answers_and_persists_a_tool_call_the_file_never_answered() {
        use agentkit_core::ToolCallPart;

        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        // The shape a damaged file carries: the call is recorded, its result is
        // missing, and the next prompt lands after it.
        for item in [
            Item::new(
                ItemKind::Assistant,
                vec![Part::ToolCall(ToolCallPart::new(
                    "call-1",
                    "compose",
                    serde_json::json!({}),
                ))],
            ),
            Item::text(ItemKind::User, "changes published"),
        ] {
            write(&opened.observer, &item);
        }
        drop(opened);

        let resumed = open(root.path(), "abc", true, false, Vec::new()).unwrap();

        assert!(!crate::transcript::has_unanswered_tool_calls(
            &resumed.transcript
        ));
        assert_eq!(
            resumed
                .transcript
                .iter()
                .map(|item| item.kind)
                .collect::<Vec<_>>(),
            [
                ItemKind::System,
                ItemKind::Assistant,
                ItemKind::Tool,
                ItemKind::User
            ],
            "the synthesized result belongs next to its call"
        );
        let repaired_timestamp = resumed.transcript[2].created_at;
        assert!(repaired_timestamp.is_some());
        resumed.observer.replace(&resumed.transcript).unwrap();
        drop(resumed);

        // The repair and its construction timestamp survive a later replacement,
        // and a subsequent resume finds nothing else to fix.
        // and never records the same result twice.
        let again = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(again.transcript.len(), 4);
        let results = again
            .transcript
            .iter()
            .flat_map(|item| &item.parts)
            .filter(|part| matches!(part, Part::ToolResult(_)))
            .count();
        assert_eq!(results, 1);
        assert_eq!(again.transcript[2].created_at, repaired_timestamp);
        let text = fs::read_to_string(transcript_path(root.path(), "abc")).unwrap();
        assert_eq!(text.lines().count(), 5);
        assert!(text.contains("\"generation\":5"));
    }

    #[test]
    fn resume_and_force_reject_live_session_owners() {
        let root = tempfile::tempdir().unwrap();
        let first = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "one")],
        )
        .unwrap();
        assert!(
            open(
                root.path(),
                "abc",
                true,
                false,
                vec![Item::text(ItemKind::System, "x")]
            )
            .is_err()
        );
        assert!(
            remove_stale_lock(root.path(), "abc").is_err(),
            "cleanup must not remove a live owner's lock"
        );
        assert!(
            open(
                root.path(),
                "abc",
                true,
                true,
                vec![Item::text(ItemKind::System, "x")]
            )
            .is_err(),
            "force must not steal authority from a live owner"
        );
        write(&first.observer, &Item::text(ItemKind::User, "still owned"));
        assert_eq!(load(root.path(), "abc").unwrap().len(), 2);
        drop(first);
        fs::write(session_lock_path(root.path(), "abc"), "abandoned").unwrap();
        remove_stale_lock(root.path(), "abc").unwrap();
        assert!(!session_lock_path(root.path(), "abc").exists());
        assert!(
            open(
                root.path(),
                "abc",
                true,
                false,
                vec![Item::text(ItemKind::System, "x")]
            )
            .is_ok()
        );
    }

    #[test]
    fn resume_reclaims_abandoned_lock_without_force() {
        let root = tempfile::tempdir().unwrap();
        let first = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "original")],
        )
        .unwrap();
        let original = first.transcript.clone();
        drop(first);
        let lock_path = session_lock_path(root.path(), "abc");
        fs::write(&lock_path, "abandoned").unwrap();

        // New sessions must not reuse an existing lock, even without a live owner.
        assert!(
            open(
                root.path(),
                "abc",
                false,
                false,
                vec![Item::text(ItemKind::System, "replacement")],
            )
            .is_err()
        );
        assert_eq!(fs::read_to_string(&lock_path).unwrap(), "abandoned");
        let resumed = open(root.path(), "abc", true, false, vec![]).unwrap();
        assert_eq!(resumed.transcript, original);
        write(&resumed.observer, &Item::text(ItemKind::User, "resumed"));
        assert_eq!(load(root.path(), "abc").unwrap().len(), 2);
        drop(resumed);
        assert!(!lock_path.exists());
        assert_eq!(
            open(root.path(), "abc", true, false, vec![])
                .unwrap()
                .transcript
                .len(),
            2
        );
    }

    #[test]
    fn concurrent_resumes_of_abandoned_lock_have_one_owner() {
        let root = tempfile::tempdir().unwrap();
        drop(
            open(
                root.path(),
                "abc",
                false,
                false,
                vec![Item::text(ItemKind::System, "original")],
            )
            .unwrap(),
        );
        fs::write(session_lock_path(root.path(), "abc"), "abandoned").unwrap();
        let start = std::sync::Barrier::new(3);
        let results = std::thread::scope(|scope| {
            let contenders: Vec<_> = (0..2)
                .map(|_| {
                    let root = root.path();
                    let start = &start;
                    scope.spawn(move || {
                        start.wait();
                        open(root, "abc", true, false, vec![])
                    })
                })
                .collect();
            start.wait();
            // Keep every successful open alive until both attempts finish.
            contenders
                .into_iter()
                .map(|thread| thread.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        let owner = results.into_iter().find_map(Result::ok).unwrap();
        write(&owner.observer, &Item::text(ItemKind::User, "winner"));
        assert_eq!(load(root.path(), "abc").unwrap().len(), 2);
        drop(owner);
        assert!(open(root.path(), "abc", true, false, vec![]).is_ok());
    }

    #[test]
    fn stale_scoped_lock_cleanup_survives_optional_storage_loss() {
        if isolated_process("stale_scoped_lock_cleanup_survives_optional_storage_loss") {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "persisted history")],
        )
        .unwrap();
        let expected = opened.transcript.clone();
        drop(opened);
        let path = session_lock_path(root.path(), "abc");
        std::fs::write(&path, "abandoned").unwrap();
        fs::best_effort_global().abandon_best_effort().unwrap();

        // Bypass the service registry: rejection must respect an actual native
        // owner, not merely an in-process SessionObserver reference. Native
        // entry points require the normalized paths normally supplied by Fs.
        let native_path = fs::canonicalize(&path).unwrap();
        let owner = fs::Backend::acquire_lease(
            &fs::DiskBackend,
            &fs::LeaseRequest {
                path: native_path.clone(),
                scope: native_path.parent().unwrap().to_path_buf(),
                mode: LeaseMode::ExistingOrNew,
                remove_on_drop: false,
            },
        )
        .unwrap();
        let locked = std::fs::read(&path).unwrap();
        assert!(remove_stale_lock(root.path(), "abc").is_err());
        owner.check().unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), locked);
        drop(owner);

        remove_stale_lock(root.path(), "abc").unwrap();
        assert!(!path.exists());
        let resumed = open(root.path(), "abc", true, false, vec![]).unwrap();
        assert_eq!(resumed.transcript, expected);
        assert_eq!(
            fs::best_effort_global().best_effort_status(),
            Some(fs::BestEffortStatus::Dropped)
        );
    }

    #[test]
    fn stale_legacy_lock_cleanup_survives_optional_storage_loss() {
        if isolated_process("stale_legacy_lock_cleanup_survives_optional_storage_loss") {
            return;
        }
        fs::best_effort_global().abandon_best_effort().unwrap();
        for layout in ["global", "local", "redirect", "foreign-global"] {
            let root = tempfile::tempdir().unwrap();
            fs::create_dir_all(project_root(root.path())).unwrap();
            let workspace = canonical_workspace(&project_root(root.path()));
            let global = super::transcript_path(&session_directory(root.path()), "abc");
            let path = if layout == "global" {
                global.clone()
            } else {
                legacy_directory(root.path()).join("abc.jsonl")
            };
            write_history(
                &path,
                SCHEMA_VERSION,
                "abc",
                &["history"],
                Some(workspace.clone()),
            );
            if layout == "redirect" {
                let target = transcript_path(root.path(), "abc");
                write_history(
                    &target,
                    SCHEMA_VERSION,
                    "abc",
                    &["history"],
                    Some(workspace.clone()),
                );
                let redirect = Record {
                    schema_version: REDIRECT_SCHEMA_VERSION,
                    session_id: "abc".into(),
                    generation: 2,
                    workspace_root: Some(workspace.clone()),
                    item: None,
                    replacement: None,
                    redirect: Some(target),
                    child: None,
                    reasoning_effort: None,
                    execution_modes: None,
                    model: None,
                    snapshot: None,
                    session_incarnation: None,
                    forked_from: None,
                    forked_from_incarnation: None,
                };
                let mut contents = fs::read_to_string(&path).unwrap();
                contents.push_str(&serde_json::to_string(&redirect).unwrap());
                contents.push('\n');
                fs::write(&path, contents).unwrap();
            }
            if layout == "foreign-global" {
                write_history(
                    &global,
                    SCHEMA_VERSION,
                    "abc",
                    &["other workspace"],
                    Some(root.path().join("other")),
                );
                std::fs::write(global.with_extension("lock"), "unrelated lock").unwrap();
            }
            let lock = path.with_extension("lock");
            std::fs::write(&lock, "abandoned").unwrap();
            let native_path = fs::canonicalize(&lock).unwrap();
            let owner = fs::Backend::acquire_lease(
                &fs::DiskBackend,
                &fs::LeaseRequest {
                    path: native_path.clone(),
                    scope: native_path.parent().unwrap().to_path_buf(),
                    mode: LeaseMode::ExistingOrNew,
                    remove_on_drop: false,
                },
            )
            .unwrap();
            let locked = std::fs::read(&lock).unwrap();
            assert!(remove_stale_lock(root.path(), "abc").is_err(), "{layout}");
            owner.check().unwrap();
            assert_eq!(std::fs::read(&lock).unwrap(), locked, "{layout}");
            drop(owner);
            remove_stale_lock(root.path(), "abc").unwrap();
            assert!(!lock.exists(), "{layout}");
            if layout == "foreign-global" {
                assert_eq!(
                    std::fs::read(global.with_extension("lock")).unwrap(),
                    b"unrelated lock"
                );
            }
        }
    }

    #[test]
    fn legacy_load_falls_back_without_copy_and_resume_migrates() {
        let root = tempfile::tempdir().unwrap();
        let legacy = project_root(root.path()).join(".kit/sessions");
        fs::create_dir_all(&legacy).unwrap();
        let item = Item::text(ItemKind::System, "legacy").with_created_at(Timestamp(7));
        let record = Record {
            schema_version: SCHEMA_VERSION,
            session_id: "abc".into(),
            generation: 1,
            workspace_root: None,
            item: Some(item.clone()),
            replacement: None,
            redirect: None,
            child: None,
            reasoning_effort: None,
            execution_modes: None,
            model: None,
            snapshot: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };
        fs::write(
            legacy.join("abc.jsonl"),
            format!("{}\n", serde_json::to_string(&record).unwrap()),
        )
        .unwrap();

        assert_eq!(load(root.path(), "abc").unwrap(), vec![item.clone()]);
        assert!(!transcript_path(root.path(), "abc").exists());

        let legacy_lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(legacy.join("abc.lock"))
            .unwrap();
        legacy_lock.try_lock().unwrap();
        assert!(
            open(root.path(), "abc", true, false, Vec::new())
                .err()
                .unwrap()
                .contains("legacy session is actively locked")
        );
        legacy_lock.unlock().unwrap();
        drop(legacy_lock);

        let resumed = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(resumed.transcript, vec![item]);
        write(&resumed.observer, &Item::text(ItemKind::User, "global"));
        drop(resumed);

        assert!(transcript_path(root.path(), "abc").is_file());
        assert_eq!(load(root.path(), "abc").unwrap().len(), 2);
    }

    #[test]
    fn schema_one_and_two_global_only_transcripts_migrate() {
        let root = tempfile::tempdir().unwrap();
        for (schema, session_id) in [
            (LEGACY_SCHEMA_VERSION, "schema-one"),
            (PREVIOUS_SCHEMA_VERSION, "schema-two"),
        ] {
            let global = super::transcript_path(&session_directory(root.path()), session_id);
            let expected = write_history(&global, schema, session_id, &["global"], None);

            assert_eq!(load(root.path(), session_id).unwrap(), expected);
            let opened = open(root.path(), session_id, true, false, Vec::new()).unwrap();
            assert_eq!(opened.transcript, expected);
            drop(opened);

            let scoped = transcript_path(root.path(), session_id);
            assert!(scoped.is_file());
            assert!(matches!(
                read_records_direct(&global, session_id).unwrap(),
                StoredTranscript::Redirect(target) if target == normalized_absolute(&scoped).unwrap()
            ));
        }
    }

    #[test]
    fn migrated_redirect_roundtrips_through_current_readers() {
        let root = tempfile::tempdir().unwrap();
        let global = super::transcript_path(&session_directory(root.path()), "abc");
        write_history(&global, PREVIOUS_SCHEMA_VERSION, "abc", &["before"], None);

        let opened = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        write(&opened.observer, &Item::text(ItemKind::User, "after"));
        drop(opened);

        assert_eq!(read_records(&global, "abc").unwrap().0.len(), 2);
        assert_eq!(load(root.path(), "abc").unwrap().len(), 2);
    }

    #[test]
    fn unrelated_live_global_lock_does_not_block_another_workspace() {
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let first = roots.path().join("first");
        let second = roots.path().join("second");
        fs::create_dir_all(&first).unwrap();
        fs::create_dir_all(&second).unwrap();
        let global = super::transcript_path(storage.path(), "shared");
        write_history(
            &global,
            SCHEMA_VERSION,
            "shared",
            &["first"],
            Some(canonical_workspace(&first)),
        );
        let global_lock_path = global.with_extension("lock");
        let global_lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&global_lock_path)
            .unwrap();
        global_lock.try_lock().unwrap();

        let opened = open_in(
            &second,
            storage.path(),
            "shared",
            false,
            false,
            vec![Item::text(ItemKind::System, "second")],
        )
        .unwrap();
        assert_eq!(item_text(&opened.transcript[0]), "second");
        drop(opened);

        global_lock.unlock().unwrap();
        drop(global_lock);
        fs::remove_file(global_lock_path).unwrap();
    }

    #[test]
    fn failed_tombstone_append_rolls_back_partial_record() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("abc.jsonl");
        write_history(&path, PREVIOUS_SCHEMA_VERSION, "abc", &["original"], None);
        let before = fs::read(&path).unwrap();
        let _lock = SessionLock::acquire(path.with_extension("lock"), true).unwrap();
        let record = Record {
            schema_version: REDIRECT_SCHEMA_VERSION,
            session_id: "abc".into(),
            generation: 2,
            workspace_root: Some(root.path().to_path_buf()),
            item: None,
            replacement: None,
            redirect: Some(root.path().join("scoped/abc.jsonl")),
            child: None,
            reasoning_effort: None,
            execution_modes: None,
            model: None,
            snapshot: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };

        let error = write_migration_record_with(
            &_lock.filesystem().unwrap(),
            &path,
            &record,
            false,
            |file, encoded| {
                file.write_all(&encoded[..encoded.len() / 2])?;
                Err(io::Error::other("injected tombstone failure"))
            },
        )
        .unwrap_err();

        assert!(error.contains("injected tombstone failure"));
        assert_eq!(fs::read(&path).unwrap(), before);
        assert!(matches!(
            read_records_direct(&path, "abc").unwrap(),
            StoredTranscript::History(history) if history.generation == 1
        ));
    }

    #[test]
    fn relative_session_directory_migration_persists_absolute_redirect() {
        let current = env::current_dir().unwrap();
        let owner = tempfile::tempdir_in(&current).unwrap();
        let relative_owner = owner.path().strip_prefix(&current).unwrap();
        let directory = relative_owner.join("sessions");
        let root = owner.path().join("project");
        fs::create_dir_all(&root).unwrap();
        let global = super::transcript_path(&directory, "abc");
        let expected = write_history(&global, PREVIOUS_SCHEMA_VERSION, "abc", &["relative"], None);

        drop(open_in(&root, &directory, "abc", true, false, Vec::new()).unwrap());

        let target = match read_records_direct(&global, "abc").unwrap() {
            StoredTranscript::Redirect(target) => target,
            StoredTranscript::History(_) => panic!("legacy transcript was not redirected"),
        };
        assert!(target.is_absolute());
        assert_eq!(target, target.canonicalize().unwrap());
        assert_eq!(load_in(&root, &directory, "abc").unwrap(), expected);
    }

    #[test]
    fn newer_global_history_extends_stale_scoped_and_workspace_local_histories() {
        let root = tempfile::tempdir().unwrap();
        let global = super::transcript_path(&session_directory(root.path()), "abc");
        let local = super::transcript_path(&legacy_directory(root.path()), "abc");
        write_history(
            &transcript_path(root.path(), "abc"),
            SCHEMA_VERSION,
            "abc",
            &["first"],
            Some(canonical_workspace(&project_root(root.path()))),
        );
        write_history(&local, LEGACY_SCHEMA_VERSION, "abc", &["first"], None);
        let expected = write_history(
            &global,
            PREVIOUS_SCHEMA_VERSION,
            "abc",
            &["first", "newer"],
            Some(canonical_workspace(&project_root(root.path()))),
        );

        let opened = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(opened.transcript, expected);
        drop(opened);
        assert!(matches!(
            read_records_direct(&global, "abc").unwrap(),
            StoredTranscript::Redirect(_)
        ));
        assert!(matches!(
            read_records_direct(&local, "abc").unwrap(),
            StoredTranscript::Redirect(_)
        ));
    }

    #[test]
    fn childless_migration_resumes_after_only_global_redirect_is_published() {
        let root = tempfile::tempdir().unwrap();
        let workspace = canonical_workspace(&project_root(root.path()));
        let global = super::transcript_path(&session_directory(root.path()), "abc");
        let local = super::transcript_path(&legacy_directory(root.path()), "abc");
        let scoped = transcript_path(root.path(), "abc");
        let expected = write_history(
            &global,
            PREVIOUS_SCHEMA_VERSION,
            "abc",
            &["S", "U", "A", "U2"],
            Some(workspace.clone()),
        );
        write_history(&local, LEGACY_SCHEMA_VERSION, "abc", &["S", "U", "A"], None);
        fs::create_dir_all(scoped.parent().unwrap()).unwrap();
        let scoped_lock = SessionLock::acquire(scoped.with_extension("lock"), true).unwrap();
        establish_scoped_authority(
            &scoped_lock.filesystem().unwrap(),
            &scoped,
            "abc",
            &workspace,
            &expected,
            &[],
            (Some(&expected[..2]), None, None, None, None, None, None),
        )
        .unwrap();
        drop(scoped_lock);
        let global_lock = SessionLock::acquire(global.with_extension("lock"), true).unwrap();
        redirect_legacy_transcript(
            &global_lock.filesystem().unwrap(),
            &global,
            &scoped,
            "abc",
            &workspace,
        )
        .unwrap();
        drop(global_lock);
        // Simulate stopping before the local redirect. Both scoped replacements
        // have different lengths from the stale local transcript's three items.
        let opened = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(opened.transcript, expected);
        assert!(opened.children.is_empty());
        drop(opened);
        assert!(matches!(
            read_records_direct(&local, "abc").unwrap(),
            StoredTranscript::Redirect(_)
        ));
        assert_eq!(
            open(root.path(), "abc", true, false, Vec::new())
                .unwrap()
                .transcript,
            expected
        );
    }

    #[test]
    fn scoped_replacement_descends_from_materialized_stale_legacy_history() {
        let root = tempfile::tempdir().unwrap();
        let global = super::transcript_path(&session_directory(root.path()), "abc");
        let stale = write_history(
            &global,
            PREVIOUS_SCHEMA_VERSION,
            "abc",
            &["before-one", "before-two"],
            Some(canonical_workspace(&project_root(root.path()))),
        );
        let scoped = transcript_path(root.path(), "abc");
        write_history(
            &scoped,
            SCHEMA_VERSION,
            "abc",
            &["before-one", "before-two"],
            Some(canonical_workspace(&project_root(root.path()))),
        );
        let compacted = vec![
            Item::text(ItemKind::Context, "compacted newer state").with_created_at(Timestamp(9)),
        ];
        write_migration_record(
            fs::global(),
            &scoped,
            &Record {
                schema_version: SCHEMA_VERSION,
                session_id: "abc".into(),
                generation: stale.len() as u64 + 1,
                workspace_root: Some(canonical_workspace(&project_root(root.path()))),
                item: None,
                replacement: Some(compacted.clone()),
                redirect: None,
                child: None,
                reasoning_effort: None,
                execution_modes: None,
                model: None,
                snapshot: None,
                session_incarnation: None,
                forked_from: None,
                forked_from_incarnation: None,
            },
            false,
        )
        .unwrap();

        assert_eq!(load(root.path(), "abc").unwrap(), compacted);
        let opened = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(opened.transcript, compacted);
        drop(opened);
        assert!(matches!(
            read_records_direct(&global, "abc").unwrap(),
            StoredTranscript::Redirect(_)
        ));
    }

    #[test]
    fn torn_new_scoped_authority_is_removed_and_recreated_from_legacy() {
        let root = tempfile::tempdir().unwrap();
        let global = super::transcript_path(&session_directory(root.path()), "abc");
        let expected = write_history(&global, PREVIOUS_SCHEMA_VERSION, "abc", &["legacy"], None);
        let scoped = transcript_path(root.path(), "abc");
        fs::create_dir_all(scoped.parent().unwrap()).unwrap();
        let record = Record {
            schema_version: SCHEMA_VERSION,
            session_id: "abc".into(),
            generation: 1,
            workspace_root: Some(canonical_workspace(&project_root(root.path()))),
            item: None,
            replacement: Some(expected.clone()),
            redirect: None,
            child: None,
            reasoning_effort: None,
            execution_modes: None,
            model: None,
            snapshot: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };
        let encoded = serde_json::to_vec(&record).unwrap();
        fs::write(&scoped, &encoded[..encoded.len() / 2]).unwrap();

        assert!(load(root.path(), "abc").is_err());
        let opened = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(opened.transcript, expected);
        drop(opened);
        assert_eq!(load(root.path(), "abc").unwrap(), expected);
    }

    #[test]
    fn torn_redirect_is_truncated_and_retried() {
        let root = tempfile::tempdir().unwrap();
        let global = super::transcript_path(&session_directory(root.path()), "abc");
        let expected = write_history(
            &global,
            PREVIOUS_SCHEMA_VERSION,
            "abc",
            &["shared"],
            Some(canonical_workspace(&project_root(root.path()))),
        );
        let scoped = transcript_path(root.path(), "abc");
        write_history(
            &scoped,
            SCHEMA_VERSION,
            "abc",
            &["shared"],
            Some(canonical_workspace(&project_root(root.path()))),
        );
        let record = Record {
            schema_version: REDIRECT_SCHEMA_VERSION,
            session_id: "abc".into(),
            generation: 2,
            workspace_root: Some(canonical_workspace(&project_root(root.path()))),
            item: None,
            replacement: None,
            redirect: Some(normalized_absolute(&scoped).unwrap()),
            child: None,
            reasoning_effort: None,
            execution_modes: None,
            model: None,
            snapshot: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };
        let encoded = serde_json::to_vec(&record).unwrap();
        OpenOptions::new()
            .append(true)
            .open(&global)
            .unwrap()
            .write_all(&encoded[..encoded.len() / 2])
            .unwrap();

        assert!(load(root.path(), "abc").is_err());
        let opened = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(opened.transcript, expected);
        drop(opened);
        assert!(matches!(
            read_records_direct(&global, "abc").unwrap(),
            StoredTranscript::Redirect(_)
        ));
        assert_eq!(load(root.path(), "abc").unwrap(), expected);
    }

    #[test]
    fn downgraded_reader_rejects_tombstone_before_write_and_reupgrade_resumes() {
        let root = tempfile::tempdir().unwrap();
        let global = super::transcript_path(&session_directory(root.path()), "abc");
        write_history(&global, PREVIOUS_SCHEMA_VERSION, "abc", &["original"], None);
        drop(open(root.path(), "abc", true, false, Vec::new()).unwrap());
        let before = fs::read(&global).unwrap();

        let downgraded_append = || -> Result<(), String> {
            let mut generation = 0;
            for line in BufReader::new(File::open(&global).unwrap()).lines() {
                let record: Record = serde_json::from_str(&line.unwrap()).unwrap();
                if record.schema_version > SCHEMA_VERSION {
                    return Err("unsupported schema".into());
                }
                generation = record.generation;
            }
            write_migration_record(
                fs::global(),
                &global,
                &Record {
                    schema_version: SCHEMA_VERSION,
                    session_id: "abc".into(),
                    generation: generation + 1,
                    workspace_root: None,
                    item: Some(Item::text(ItemKind::User, "downgraded write")),
                    replacement: None,
                    redirect: None,
                    child: None,
                    reasoning_effort: None,
                    execution_modes: None,
                    model: None,
                    snapshot: None,
                    session_incarnation: None,
                    forked_from: None,
                    forked_from_incarnation: None,
                },
                false,
            )
        };
        assert_eq!(downgraded_append().unwrap_err(), "unsupported schema");
        assert_eq!(fs::read(&global).unwrap(), before);

        let reopened = open(root.path(), "abc", true, false, Vec::new()).unwrap();
        assert_eq!(item_text(&reopened.transcript[0]), "original");
    }

    #[test]
    fn migration_honors_global_and_workspace_local_mixed_version_locks() {
        let root = tempfile::tempdir().unwrap();
        let global = super::transcript_path(&session_directory(root.path()), "abc");
        let local = super::transcript_path(&legacy_directory(root.path()), "abc");
        write_history(&global, PREVIOUS_SCHEMA_VERSION, "abc", &["same"], None);
        write_history(&local, LEGACY_SCHEMA_VERSION, "abc", &["same"], None);

        for lock_path in [global.with_extension("lock"), local.with_extension("lock")] {
            let lock = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&lock_path)
                .unwrap();
            lock.try_lock().unwrap();
            assert!(
                open(root.path(), "abc", true, false, Vec::new())
                    .err()
                    .unwrap()
                    .contains("legacy session is actively locked")
            );
            lock.unlock().unwrap();
            drop(lock);
            fs::remove_file(lock_path).unwrap();
        }

        assert!(open(root.path(), "abc", true, false, Vec::new()).is_ok());
    }

    #[test]
    fn divergent_reasoning_histories_cannot_use_scoped_tiebreak() {
        for last in [Some(crate::ReasoningEffort::Low), None] {
            let root = tempfile::tempdir().unwrap();
            let opened = open(
                root.path(),
                "abc",
                false,
                false,
                vec![Item::text(ItemKind::System, "system")],
            )
            .unwrap();
            opened
                .observer
                .set_reasoning_effort(Some(crate::ReasoningEffort::High))
                .unwrap();
            opened.observer.set_reasoning_effort(last).unwrap();
            drop(opened);
            let scoped = transcript_path(root.path(), "abc");
            let original = fs::read_to_string(&scoped).unwrap();
            let mut records: Vec<serde_json::Value> = original
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            // Both histories revisit the other's final state, but neither is
            // an append prefix: base -> high -> low/auto versus the reverse.
            records[1]["reasoning_effort"] =
                json!(last.as_ref().map_or("auto", crate::ReasoningEffort::as_str));
            records[2]["reasoning_effort"] = json!("high");
            let conflicting = records
                .iter()
                .map(|record| format!("{record}\n"))
                .collect::<String>();
            let legacy = legacy_directory(root.path()).join("abc.jsonl");
            fs::create_dir_all(legacy.parent().unwrap()).unwrap();
            fs::write(&legacy, &conflicting).unwrap();
            assert!(
                load(root.path(), "abc")
                    .unwrap_err()
                    .contains("divergent session histories")
            );
            assert!(
                open(root.path(), "abc", true, false, vec![])
                    .err()
                    .unwrap()
                    .contains("divergent session histories")
            );
            assert_eq!(fs::read_to_string(&scoped).unwrap(), original);
            assert_eq!(fs::read_to_string(&legacy).unwrap(), conflicting);
        }
    }

    #[test]
    fn divergent_scoped_and_workspace_local_histories_are_rejected() {
        let root = tempfile::tempdir().unwrap();
        let global = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "global")],
        )
        .unwrap();
        drop(global);
        let legacy = project_root(root.path()).join(".kit/sessions");
        fs::create_dir_all(&legacy).unwrap();
        let record = Record {
            schema_version: SCHEMA_VERSION,
            session_id: "abc".into(),
            generation: 1,
            workspace_root: None,
            item: Some(Item::text(ItemKind::System, "legacy")),
            replacement: None,
            redirect: None,
            child: None,
            reasoning_effort: None,
            execution_modes: None,
            model: None,
            snapshot: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };
        fs::write(
            legacy.join("abc.jsonl"),
            format!("{}\n", serde_json::to_string(&record).unwrap()),
        )
        .unwrap();

        let error = load(root.path(), "abc").unwrap_err();
        assert!(error.contains("divergent session histories"));
        assert!(
            open(root.path(), "abc", true, false, Vec::new())
                .err()
                .unwrap()
                .contains("divergent session histories")
        );
    }

    #[cfg(not(windows))]
    #[test]
    fn writer_reconstructs_deleted_storage_from_open_descriptor() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        write(&opened.observer, &Item::text(ItemKind::User, "before"));

        fs::remove_dir_all(session_directory(root.path())).unwrap();
        write(&opened.observer, &Item::text(ItemKind::Assistant, "after"));
        write(&opened.observer, &Item::text(ItemKind::User, "continued"));

        assert!(session_lock_path(root.path(), "abc").is_file());
        assert_eq!(stored(root.path()).len(), 4);
        drop(opened);
        assert_eq!(
            open(root.path(), "abc", true, false, Vec::new())
                .unwrap()
                .transcript
                .len(),
            4
        );
    }

    #[test]
    fn writer_reconstructs_a_deleted_transcript_while_keeping_its_lock() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        write(&opened.observer, &Item::text(ItemKind::User, "before"));
        fs::remove_file(transcript_path(root.path(), "abc")).unwrap();

        write(&opened.observer, &Item::text(ItemKind::Assistant, "after"));

        assert_eq!(stored(root.path()).len(), 3);
        assert!(session_lock_path(root.path(), "abc").is_file());
    }

    #[test]
    fn list_ids_ignores_non_transcripts_and_sorts_valid_ids() {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("zeta.jsonl"), "transcript").unwrap();
        fs::write(directory.path().join("alpha.jsonl"), "transcript").unwrap();
        fs::write(directory.path().join("active.lock"), "lock").unwrap();
        fs::write(directory.path().join("bad id.jsonl"), "invalid").unwrap();
        fs::create_dir(directory.path().join("nested.jsonl")).unwrap();

        assert_eq!(
            list_ids_in_with(fs::best_effort_global(), directory.path()).unwrap(),
            ["alpha", "zeta"]
        );
        let not_directory = directory.path().join("plain-file");
        fs::write(&not_directory, "not a directory").unwrap();
        assert!(
            list_ids_in_with(fs::best_effort_global(), &not_directory)
                .unwrap_err()
                .contains("could not list session directory")
        );
    }

    #[test]
    fn generated_title_survives_rename_cache_and_resume() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let (root, storage) = (root.path(), storage.path());
        let opened = open_in(
            root,
            storage,
            "active",
            false,
            false,
            vec![Item::text(ItemKind::User, "Prompt excerpt")],
        )
        .unwrap();
        let check = |observer: &SessionObserver, title: &str| {
            assert_eq!(observer.metadata().unwrap().title.as_deref(), Some(title));
            let listed = catalog_for_workspace(root, storage).unwrap();
            assert_eq!(listed[0].title.as_deref(), Some(title));
        };
        check(&opened.observer, "Prompt excerpt");
        opened
            .observer
            .save_generated_title("Initial    title❤️")
            .unwrap();
        check(&opened.observer, "Initial title❤");
        let directory = workspace_storage_directory(storage, &root.canonicalize().unwrap());
        let cache: CachedCatalog =
            serde_json::from_slice(&fs::read(catalog_metadata_path(&directory, "active")).unwrap())
                .unwrap();
        assert!(cache.fingerprint.generated.is_some());
        assert!(valid_cached_catalog_entry(&cache.entry, "active"));
        assert_eq!(cache.entry.title.as_deref(), Some("Initial title❤"));
        check(&opened.observer, "Initial title❤");
        set_display_name_in(root, storage, "active", Some("My name")).unwrap();
        check(&opened.observer, "My name");
        let clear =
            display_name_data_in(fs::best_effort_global(), root, storage, "active", None).unwrap();
        opened
            .observer
            .save_generated_title("Generated title")
            .unwrap();
        check(&opened.observer, "My name");
        let reset = clear.commit().unwrap();
        assert_eq!(reset.as_deref(), Some("Generated title"));
        check(&opened.observer, "Generated title");
        assert!(
            opened
                .observer
                .save_generated_title("invalid\nname")
                .is_err()
        );
        drop(opened);
        let resumed = open_in(root, storage, "active", true, false, vec![]).unwrap();
        check(&resumed.observer, "Generated title");
        let path = generated_title_path(&directory, "active");
        assert_eq!(path.file_name().unwrap(), "active.catalog.metadata.json");
        fs::write(
            &path,
            br#"{"session_incarnation":"stale","title":"Another session"}"#,
        )
        .unwrap();
        check(&resumed.observer, "Prompt excerpt");
        fs::write(&path, b"invalid\nname").unwrap();
        check(&resumed.observer, "Prompt excerpt");
        drop(resumed);
        delete_in(root, storage, "active").unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn catalog_text_omits_terminal_controls_and_skips_control_only_parts() {
        let items = vec![
            Item::text(ItemKind::User, "\u{1b}\u{7}"),
            Item::text(ItemKind::User, "Safe\u{1b}[31m title\u{7}"),
        ];

        let (title, preview) = catalog_text(&HistoricalSummary::default(), &items);
        assert_eq!(title.as_deref(), Some("Safe[31m title"));
        assert_eq!(preview.as_deref(), Some("Safe[31m title"));
        assert!(
            title
                .iter()
                .chain(&preview)
                .all(|text| !text.chars().any(char::is_control))
        );
    }

    #[cfg(unix)]
    #[test]
    fn catalog_warm_legacy_discovery_and_redirects_need_no_transcript_reads() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let root = canonical_workspace(root.path());
        let other = canonical_workspace(other.path());
        let disk = Fs::new(Arc::new(fs::DiskBackend));
        let denied = Fs::new(Arc::new(TranscriptOpenFaults {
            deny_transcript_read: true,
            write_failure: Arc::new(AtomicU64::new(0)),
        }));
        for (id, workspace) in [
            ("bound", Some(&root)),
            ("other", Some(&other)),
            ("unbound", None),
        ] {
            let record = serde_json::json!({
                "schema_version": SCHEMA_VERSION, "session_id": id,
                "generation": 1, "workspace_root": workspace,
                "item": Item::text(ItemKind::User, id),
            });
            std::fs::write(
                super::transcript_path(storage.path(), id),
                format!("{record}\n"),
            )
            .unwrap();
        }
        let first = catalog_for_workspace_with(&disk, &root, storage.path(), true).unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].id, "bound");
        assert_eq!(
            catalog_for_workspace_with(&denied, &root, storage.path(), false).unwrap(),
            first
        );
        // Test the negative cache directly: an ignored read error would also make
        // a catalog empty, but cannot produce this successful unbound result.
        assert_eq!(
            cached_workspace_binding(
                &denied,
                &super::transcript_path(storage.path(), "unbound"),
                "unbound",
                false
            )
            .unwrap(),
            None
        );
        assert_eq!(
            cached_workspace_binding(
                &denied,
                &super::transcript_path(storage.path(), "other"),
                "other",
                false
            )
            .unwrap(),
            Some(other.clone())
        );
        let second = catalog_for_workspace_with(&disk, &other, storage.path(), true).unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].id, "other");
        assert_eq!(
            catalog_for_workspace_with(&denied, &other, storage.path(), false).unwrap(),
            second
        );
        // Migration leaves a legacy redirect alongside the scoped authority.
        drop(open_in(&root, storage.path(), "bound", true, false, Vec::new()).unwrap());
        assert!(matches!(
            read_records_direct(&super::transcript_path(storage.path(), "bound"), "bound").unwrap(),
            StoredTranscript::Redirect(_)
        ));
        let migrated = catalog_for_workspace_with(&disk, &root, storage.path(), true).unwrap();
        assert_eq!(migrated.len(), 1);
        assert_eq!(
            catalog_for_workspace_with(&denied, &root, storage.path(), false).unwrap(),
            migrated
        );
        // Malformed discovery metadata must replay rather than suppress membership.
        std::fs::write(
            super::transcript_path(storage.path(), "bound")
                .with_extension("workspace.metadata.json"),
            b"{}",
        )
        .unwrap();
        assert_eq!(
            catalog_for_workspace_with(&disk, &root, storage.path(), true).unwrap(),
            migrated
        );
        assert_eq!(
            catalog_for_workspace_with(&denied, &root, storage.path(), false).unwrap(),
            migrated
        );
    }

    #[cfg(unix)]
    #[test]
    fn discovery_binding_cache_tracks_membership_changes_and_malformed_metadata() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let root = canonical_workspace(root.path());
        let other = canonical_workspace(other.path());
        let disk = Fs::new(Arc::new(fs::DiskBackend));
        let path = super::transcript_path(storage.path(), "moving");
        let cache_path = path.with_extension("workspace.metadata.json");
        let record = |workspace: Option<&Path>| {
            serde_json::json!({
                "schema_version": SCHEMA_VERSION, "session_id": "moving",
                "generation": 1, "workspace_root": workspace,
                "item": Item::text(ItemKind::User, "Moving"),
            })
            .to_string()
                + "\n"
        };
        assert!(
            discover_workspace_ids(&disk, &root, storage.path(), true)
                .unwrap()
                .is_empty()
        );
        std::fs::write(&path, record(None)).unwrap();
        assert!(
            discover_workspace_ids(&disk, &root, storage.path(), true)
                .unwrap()
                .is_empty()
        );
        std::fs::write(&path, record(Some(&root))).unwrap();
        assert_eq!(
            discover_workspace_ids(&disk, &root, storage.path(), true).unwrap(),
            ["moving"]
        );
        // Use the production replacement path: rapid same-length in-place writes
        // can share mtime and ctime on filesystems with coarse timestamp resolution.
        disk.replace_private(&path, record(Some(&other)).as_bytes())
            .unwrap();
        assert!(
            discover_workspace_ids(&disk, &root, storage.path(), true)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            discover_workspace_ids(&disk, &other, storage.path(), true).unwrap(),
            ["moving"]
        );
        // Even with a valid fingerprint, missing binding is malformed, not unbound.
        let mut malformed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&cache_path).unwrap()).unwrap();
        malformed.as_object_mut().unwrap().remove("workspace");
        std::fs::write(&cache_path, serde_json::to_vec(&malformed).unwrap()).unwrap();
        assert_eq!(
            discover_workspace_ids(&disk, &other, storage.path(), true).unwrap(),
            ["moving"]
        );
        std::fs::remove_file(path).unwrap();
        assert!(
            discover_workspace_ids(&disk, &other, storage.path(), true)
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(unix)]
    #[test]
    fn catalog_cache_invalidates_new_deleted_and_conflicting_candidates() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let root = canonical_workspace(root.path());
        drop(
            open_in(
                &root,
                storage.path(),
                "cached",
                false,
                false,
                vec![Item::text(ItemKind::User, "Original")],
            )
            .unwrap(),
        );
        let disk = Fs::new(Arc::new(fs::DiskBackend));
        let denied = Fs::new(Arc::new(TranscriptOpenFaults {
            deny_transcript_read: true,
            write_failure: Arc::new(AtomicU64::new(0)),
        }));
        let first = catalog_for_workspace_with(&disk, &root, storage.path(), true).unwrap();
        let scoped = super::transcript_path(
            &workspace_storage_directory(storage.path(), &root),
            "cached",
        );
        let local = legacy_transcript(&root, "cached");
        std::fs::create_dir_all(local.parent().unwrap()).unwrap();
        std::fs::copy(&scoped, &local).unwrap();
        assert!(
            catalog_for_workspace_with(&denied, &root, storage.path(), false)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            catalog_for_workspace_with(&disk, &root, storage.path(), true).unwrap(),
            first
        );
        assert_eq!(
            catalog_for_workspace_with(&denied, &root, storage.path(), false).unwrap(),
            first
        );
        let record = serde_json::json!({
            "schema_version": SCHEMA_VERSION, "session_id": "cached",
            "generation": 1, "workspace_root": root,
            "item": Item::text(ItemKind::User, "Conflicting"),
        });
        std::fs::write(&local, format!("{record}\n")).unwrap();
        assert!(
            catalog_for_workspace_with(&disk, &root, storage.path(), true)
                .unwrap()
                .is_empty()
        );
        std::fs::remove_file(&local).unwrap();
        assert!(
            catalog_for_workspace_with(&denied, &root, storage.path(), false)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            catalog_for_workspace_with(&disk, &root, storage.path(), true).unwrap(),
            first
        );
        assert_eq!(
            catalog_for_workspace_with(&denied, &root, storage.path(), false).unwrap(),
            first
        );
        std::fs::remove_file(scoped).unwrap();
        assert!(
            catalog_for_workspace_with(&denied, &root, storage.path(), false)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn catalog_cache_roundtrip_staleness_and_rename() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let opened = open_in(
            root.path(),
            storage.path(),
            "cached",
            false,
            false,
            vec![Item::text(ItemKind::User, "Original")],
        )
        .unwrap();
        drop(opened);
        let directory =
            workspace_storage_directory(storage.path(), &canonical_workspace(root.path()));
        let path = metadata_path(&directory, "cached");
        fs::write(&path, br#"{"display_name":"Custom"}"#).unwrap();
        let first = catalog_for_workspace(root.path(), storage.path()).unwrap();
        assert_eq!(first[0].title.as_deref(), Some("Custom"));
        let cache_path = catalog_metadata_path(&directory, "cached");
        let _: CachedCatalog = serde_json::from_slice(&fs::read(&cache_path).unwrap()).unwrap();
        assert_eq!(fs::read(&path).unwrap(), br#"{"display_name":"Custom"}"#);
        assert_eq!(
            first,
            catalog_for_workspace(root.path(), storage.path()).unwrap()
        );
        let opened = open_in(root.path(), storage.path(), "cached", true, false, vec![]).unwrap();
        write(
            &opened.observer,
            &Item::text(ItemKind::Assistant, "New activity")
                .with_created_at(Timestamp(first[0].updated_at + 1000)),
        );
        drop(opened);
        let next = catalog_for_workspace(root.path(), storage.path()).unwrap();
        assert!(next[0].updated_at > first[0].updated_at);
        set_display_name_in(root.path(), storage.path(), "cached", Some("Renamed")).unwrap();
        assert_eq!(
            catalog_for_workspace(root.path(), storage.path()).unwrap()[0]
                .title
                .as_deref(),
            Some("Renamed")
        );
        // The former single-file fingerprint shape is a cache miss, never an
        // artifact migration that could skip legacy conflict validation.
        let _ = fs::remove_file(workspace_catalog_index_path(&directory));
        let mut old: serde_json::Value =
            serde_json::from_slice(&fs::read(&cache_path).unwrap()).unwrap();
        old["fingerprint"] = old["fingerprint"]["candidates"][0].clone();
        fs::write(&cache_path, serde_json::to_vec(&old).unwrap()).unwrap();
        assert_eq!(
            catalog_for_workspace(root.path(), storage.path()).unwrap()[0]
                .title
                .as_deref(),
            Some("Renamed")
        );
        let rebuilt: CachedCatalog =
            serde_json::from_slice(&fs::read(&cache_path).unwrap()).unwrap();
        assert!(rebuilt.fingerprint.candidates[0].is_some());
        let renamed_metadata = fs::read(&path).unwrap();
        let _ = fs::remove_file(workspace_catalog_index_path(&directory));
        fs::write(&cache_path, br#"{"broken":true}"#).unwrap();
        assert_eq!(
            catalog_for_workspace(root.path(), storage.path()).unwrap()[0]
                .title
                .as_deref(),
            Some("Renamed")
        );
        assert_eq!(fs::read(&path).unwrap(), renamed_metadata);
        for (field, value) in [
            ("title", serde_json::json!("unsafe\u{1b}text")),
            ("additional_directories", serde_json::json!(["relative"])),
            ("id", serde_json::json!("wrong-session")),
        ] {
            let _ = fs::remove_file(workspace_catalog_index_path(&directory));
            let mut cache: serde_json::Value =
                serde_json::from_slice(&fs::read(&cache_path).unwrap()).unwrap();
            cache["entry"][field] = value;
            fs::write(&cache_path, serde_json::to_vec(&cache).unwrap()).unwrap();
            assert_eq!(
                catalog_for_workspace(root.path(), storage.path()).unwrap()[0]
                    .title
                    .as_deref(),
                Some("Renamed")
            );
            let repaired: CachedCatalog =
                serde_json::from_slice(&fs::read(&cache_path).unwrap()).unwrap();
            assert_eq!(repaired.entry.id, "cached");
            assert_eq!(repaired.entry.title.as_deref(), Some("Original"));
            assert!(repaired.entry.additional_directories.is_empty());
        }
        let transcript = super::transcript_path(&directory, "cached");
        let before = std::fs::metadata(&transcript).unwrap();
        fs::replace_private(&transcript, &vec![b'x'; before.len() as usize]).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&transcript)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(before.modified().unwrap()))
            .unwrap();
        assert!(
            catalog_for_workspace(root.path(), storage.path())
                .unwrap()
                .is_empty()
        );
    }

    #[cfg(unix)]
    #[test]
    fn workspace_catalog_index_caches_entries_and_damaged_transcripts() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let root = canonical_workspace(root.path());
        drop(
            open_in(
                &root,
                storage.path(),
                "good",
                false,
                false,
                vec![Item::text(ItemKind::User, "Hello")],
            )
            .unwrap(),
        );
        let directory = workspace_storage_directory(storage.path(), &root);
        let damaged = super::transcript_path(&directory, "damaged");
        std::fs::write(&damaged, "not valid json\n").unwrap();

        let disk = Fs::new(Arc::new(fs::DiskBackend));
        let denied = Fs::new(Arc::new(TranscriptOpenFaults {
            deny_transcript_read: true,
            write_failure: Arc::new(AtomicU64::new(0)),
        }));
        let first = catalog_for_workspace_with(&disk, &root, storage.path(), true).unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].id, "good");

        // Remove per-session cache to prove warm lookups come from the workspace index
        // and neither the good nor damaged transcript is re-opened.
        let _ = std::fs::remove_file(catalog_metadata_path(&directory, "good"));
        let second = catalog_for_workspace_with(&denied, &root, storage.path(), false).unwrap();
        assert_eq!(second, first);

        // Repairing the damaged transcript changes its fingerprint and invalidates
        // the negative cache entry.
        let record = serde_json::json!({
            "schema_version": SCHEMA_VERSION,
            "session_id": "damaged",
            "generation": 1,
            "workspace_root": root,
            "item": Item::text(ItemKind::User, "Recovered"),
        });
        std::fs::write(&damaged, format!("{record}\n")).unwrap();
        let recovered = catalog_for_workspace_with(&disk, &root, storage.path(), true).unwrap();
        assert_eq!(recovered.len(), 2);
        assert!(recovered.iter().any(|entry| entry.id == "damaged"));
    }

    #[test]
    fn catalog_cache_publication_cannot_clobber_prepared_rename() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        drop(
            open_in(
                root.path(),
                storage.path(),
                "cached",
                false,
                false,
                vec![Item::text(ItemKind::User, "Generated")],
            )
            .unwrap(),
        );
        let root = canonical_workspace(root.path());
        let directory = workspace_storage_directory(storage.path(), &root);
        let first = catalog_for_workspace(&root, storage.path()).unwrap();
        let fingerprint = catalog_fingerprint(
            fs::best_effort_global(),
            &root,
            storage.path(),
            &directory,
            "cached",
        )
        .unwrap();
        // Independent services model cross-process publication: no revision
        // fence or shared mutex can hide a collision between their writes.
        let renamer = Fs::new(Arc::new(fs::DiskBackend));
        let prepared =
            prepare_display_name_in(&renamer, &root, storage.path(), "cached", Some("Chosen"))
                .unwrap();
        backfill_catalog(
            fs::best_effort_global(),
            &root,
            storage.path(),
            &directory,
            "cached",
            fingerprint.clone(),
            &first[0],
        );
        prepared.commit().unwrap();
        let name_bytes = fs::read(metadata_path(&directory, "cached")).unwrap();
        backfill_catalog(
            fs::best_effort_global(),
            &root,
            storage.path(),
            &directory,
            "cached",
            fingerprint,
            &first[0],
        );
        assert_eq!(
            fs::read(metadata_path(&directory, "cached")).unwrap(),
            name_bytes
        );
        assert_eq!(
            catalog_for_workspace(&root, storage.path()).unwrap()[0]
                .title
                .as_deref(),
            Some("Chosen")
        );
    }

    #[test]
    fn catalog_cache_rejects_new_legacy_candidate() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        drop(
            open_in(
                root.path(),
                storage.path(),
                "cached",
                false,
                false,
                vec![Item::text(ItemKind::User, "Original")],
            )
            .unwrap(),
        );
        assert_eq!(
            catalog_for_workspace(root.path(), storage.path())
                .unwrap()
                .len(),
            1
        );
        let local = legacy_transcript(root.path(), "cached");
        fs::create_dir_all(local.parent().unwrap()).unwrap();
        fs::write(local, b"corrupt alternative\n").unwrap();
        assert!(
            catalog_for_workspace(root.path(), storage.path())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn catalog_is_workspace_filtered_newest_first_and_extracts_display_text() {
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let first = roots.path().join("first");
        let second = roots.path().join("second");
        fs::create_dir_all(&first).unwrap();
        fs::create_dir_all(&second).unwrap();
        let now = Timestamp::now().0;

        let older = open_in(
            &first,
            storage.path(),
            "older",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        write(
            &older.observer,
            &Item::text(ItemKind::User, "  First title  \nwith a useful preview  ")
                .with_created_at(Timestamp(now + 1_000)),
        );
        let newer = open_in(
            &first,
            storage.path(),
            "newer",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        write(
            &newer.observer,
            &Item::text(ItemKind::User, "Newest session").with_created_at(Timestamp(now + 2_000)),
        );
        let other = open_in(
            &second,
            storage.path(),
            "other",
            false,
            false,
            vec![Item::text(ItemKind::User, "Other workspace")],
        )
        .unwrap();

        let entries = catalog_for_workspace(&first, storage.path()).unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.id.as_str())
                .collect::<Vec<_>>(),
            ["newer", "older"]
        );
        assert_eq!(entries[1].title.as_deref(), Some("First title"));
        assert_eq!(
            entries[1].preview.as_deref(),
            Some("First title with a useful preview")
        );
        assert!(entries[0].updated_at > entries[1].updated_at);
        drop((older, newer, other));
    }

    #[test]
    fn catalog_additional_directories_reads_legacy_valid_and_malformed_metadata() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let additional = tempfile::tempdir().unwrap();
        let canonical = additional.path().canonicalize().unwrap();
        let cases = [
            ("legacy", None, vec![]),
            (
                "valid",
                Some(serde_json::json!([canonical])),
                vec![canonical.clone()],
            ),
            ("empty", Some(serde_json::json!([])), vec![]),
            ("null", Some(serde_json::Value::Null), vec![]),
            ("string", Some(serde_json::json!("not an array")), vec![]),
            ("object", Some(serde_json::json!({})), vec![]),
            ("mixed", Some(serde_json::json!([canonical, 42])), vec![]),
            ("relative", Some(serde_json::json!(["relative"])), vec![]),
            ("parent", Some(serde_json::json!(["/tmp/../other"])), vec![]),
        ];
        for (id, value, expected) in cases {
            let mut item = Item::text(ItemKind::System, "system");
            if let Some(value) = value {
                item.metadata
                    .insert("acp.additional_directories".into(), value);
            }
            let opened =
                open_in(root.path(), storage.path(), id, false, false, vec![item]).unwrap();
            drop(opened);
            let entries = catalog_for_workspace(root.path(), storage.path()).unwrap();
            let entry = entries.iter().find(|entry| entry.id == id).unwrap();
            assert_eq!(entry.additional_directories, expected, "{id}");
        }
    }

    #[test]
    fn catalog_additional_directories_uses_latest_value_across_replacements() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let first = root.path().canonicalize().unwrap();
        let second = storage.path().canonicalize().unwrap();
        let with_directories = |value| {
            let mut item = Item::text(ItemKind::System, "system");
            item.metadata
                .insert("acp.additional_directories".into(), value);
            item
        };
        let opened = open_in(
            root.path(),
            storage.path(),
            "latest",
            false,
            false,
            vec![with_directories(serde_json::json!([first]))],
        )
        .unwrap();
        opened
            .observer
            .replace(&[Item::text(ItemKind::System, "summary")])
            .unwrap();
        assert_eq!(
            catalog_for_workspace(root.path(), storage.path()).unwrap()[0].additional_directories,
            vec![first],
        );
        for (value, expected) in [
            (serde_json::json!([second]), vec![second]),
            (serde_json::json!(false), vec![]),
            (serde_json::json!([]), vec![]),
        ] {
            write(&opened.observer, &with_directories(value));
            write(
                &opened.observer,
                &Item::text(ItemKind::User, "later unmarked item"),
            );
            assert_eq!(
                catalog_for_workspace(root.path(), storage.path()).unwrap()[0]
                    .additional_directories,
                expected,
            );
        }
    }

    #[test]
    fn catalog_omits_only_structurally_marked_subagent_sessions() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();

        let open_with_origin = |id: &str, origin: Option<serde_json::Value>| {
            let mut item = Item::text(ItemKind::System, format!("{id} system prompt"));
            if let Some(origin) = origin {
                item.metadata
                    .insert(SESSION_ORIGIN_METADATA_KEY.into(), origin);
            }
            open_in(root.path(), storage.path(), id, false, false, vec![item]).unwrap()
        };
        let legacy = open_with_origin("legacy", None);
        let top_level = open_with_origin(
            "top-level",
            Some(serde_json::Value::String(TOP_LEVEL_SESSION_ORIGIN.into())),
        );
        let malformed = open_with_origin("malformed", Some(serde_json::Value::Bool(true)));
        let subagent = open_with_origin(
            "subagent",
            Some(serde_json::Value::String(SUBAGENT_SESSION_ORIGIN.into())),
        );
        subagent
            .observer
            .replace(&[Item::text(ItemKind::System, "compacted system prompt")])
            .unwrap();

        let entries = catalog_for_workspace(root.path(), storage.path()).unwrap();
        let ids = entries
            .iter()
            .map(|entry| entry.id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids.len(), 3);
        assert!(ids.contains(&"legacy"));
        assert!(ids.contains(&"top-level"));
        assert!(ids.contains(&"malformed"));
        assert!(!ids.contains(&"subagent"));
        drop((legacy, top_level, malformed, subagent));
        let warm = catalog_for_workspace(root.path(), storage.path()).unwrap();
        assert_eq!(
            warm,
            catalog_for_workspace(root.path(), storage.path()).unwrap()
        );
        assert!(warm.iter().all(|entry| entry.id != "subagent"));
    }

    #[test]
    fn display_name_can_be_set_and_cleared_while_session_is_active() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let opened = open_in(
            root.path(),
            storage.path(),
            "active",
            false,
            false,
            vec![Item::text(ItemKind::User, "Generated title")],
        )
        .unwrap();

        set_display_name_in(
            root.path(),
            storage.path(),
            "active",
            Some("  OAuth token bug  "),
        )
        .unwrap();
        let entries = catalog_for_workspace(root.path(), storage.path()).unwrap();
        assert_eq!(entries[0].title.as_deref(), Some("OAuth token bug"));

        let directory =
            workspace_storage_directory(storage.path(), &canonical_workspace(root.path()));
        let path = metadata_path(&directory, "active");
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "{\"display_name\":\"OAuth token bug\"}\n"
        );

        set_display_name_in(root.path(), storage.path(), "active", None).unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), "{}\n");
        let entries = catalog_for_workspace(root.path(), storage.path()).unwrap();
        assert_eq!(entries[0].title.as_deref(), Some("Generated title"));
        drop(opened);
    }

    #[test]
    fn display_name_tolerates_an_incomplete_concurrent_append() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let opened = open_in(
            root.path(),
            storage.path(),
            "active",
            false,
            false,
            vec![Item::text(ItemKind::User, "Generated title")],
        )
        .unwrap();

        let path = opened.observer.0.lock().unwrap().path.clone();
        let record = Record {
            schema_version: SCHEMA_VERSION,
            session_id: "active".into(),
            generation: 2,
            workspace_root: Some(canonical_workspace(root.path())),
            item: Some(Item::text(ItemKind::Assistant, "concurrent append")),
            replacement: None,
            redirect: None,
            child: None,
            reasoning_effort: None,
            execution_modes: None,
            model: None,
            snapshot: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };
        let mut encoded = serde_json::to_vec(&record).unwrap();
        encoded.push(b'\n');
        let split = encoded.len() / 2;
        let mut file = OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(&encoded[..split]).unwrap();
        file.sync_all().unwrap();
        assert_eq!(
            set_display_name_in(root.path(), storage.path(), "active", Some("Renamed"))
                .unwrap()
                .as_deref(),
            Some("Renamed")
        );
        assert_eq!(
            set_display_name_in(root.path(), storage.path(), "active", None)
                .unwrap()
                .as_deref(),
            Some("Generated title")
        );
        set_display_name_in(root.path(), storage.path(), "active", Some("Renamed")).unwrap();
        file.write_all(&encoded[split..]).unwrap();
        file.sync_all().unwrap();
        assert_eq!(
            catalog_for_workspace(root.path(), storage.path()).unwrap()[0]
                .title
                .as_deref(),
            Some("Renamed")
        );
        drop(opened);
    }

    #[test]
    fn display_name_rejects_a_completed_malformed_append() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let opened = open_in(
            root.path(),
            storage.path(),
            "active",
            false,
            false,
            vec![Item::text(ItemKind::User, "Generated title")],
        )
        .unwrap();
        let path = opened.observer.0.lock().unwrap().path.clone();
        OpenOptions::new()
            .append(true)
            .open(path)
            .unwrap()
            .write_all(b"not json\n")
            .unwrap();

        let error = set_display_name_in(root.path(), storage.path(), "active", Some("Renamed"))
            .unwrap_err();
        assert!(error.contains("invalid transcript line"), "{error}");
        drop(opened);
    }

    #[test]
    fn display_name_rejects_a_complete_invalid_record_without_a_newline() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let opened = open_in(
            root.path(),
            storage.path(),
            "active",
            false,
            false,
            vec![Item::text(ItemKind::User, "Generated title")],
        )
        .unwrap();
        let path = opened.observer.0.lock().unwrap().path.clone();
        OpenOptions::new()
            .append(true)
            .open(path)
            .unwrap()
            .write_all(b"{}")
            .unwrap();

        let error = set_display_name_in(root.path(), storage.path(), "active", Some("Renamed"))
            .unwrap_err();
        assert!(error.contains("invalid transcript line"), "{error}");
        drop(opened);
    }

    #[test]
    fn display_name_validation_trims_unicode_and_rejects_unsafe_values() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let opened = open_in(
            root.path(),
            storage.path(),
            "named",
            false,
            false,
            vec![Item::text(ItemKind::User, "Title")],
        )
        .unwrap();

        let hundred = "界".repeat(100);
        set_display_name_in(
            root.path(),
            storage.path(),
            "named",
            Some(&format!("  {hundred}  ")),
        )
        .unwrap();
        assert_eq!(
            catalog_for_workspace(root.path(), storage.path()).unwrap()[0]
                .title
                .as_deref(),
            Some(hundred.as_str())
        );

        for invalid in [
            "",
            "   ",
            "line\nbreak",
            "line\u{2028}break",
            "paragraph\u{2029}break",
            "\u{200b}",
            "\u{200b}\u{200d}\u{fe0f}",
            "tab\tname",
            "escape\u{1b}name",
            "bidi\u{061c}name",
            "bidi\u{200e}name",
            "bidi\u{200f}name",
            "bidi\u{202e}name",
            "bidi\u{2066}name",
        ] {
            assert!(
                set_display_name_in(root.path(), storage.path(), "named", Some(invalid),).is_err(),
                "accepted {invalid:?}"
            );
        }
        for valid in ["👩\u{200d}💻", "✈\u{fe0f}"] {
            set_display_name_in(root.path(), storage.path(), "named", Some(valid)).unwrap();
        }
        assert!(
            set_display_name_in(root.path(), storage.path(), "named", Some(&"x".repeat(101)),)
                .is_err()
        );
        assert!(
            set_display_name_in(root.path(), storage.path(), "missing", Some("Name"))
                .unwrap_err()
                .contains("was not found")
        );
        drop(opened);
    }

    #[test]
    fn malformed_display_name_metadata_falls_back_without_hiding_session() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let opened = open_in(
            root.path(),
            storage.path(),
            "valid",
            false,
            false,
            vec![Item::text(ItemKind::User, "Generated title")],
        )
        .unwrap();
        let directory =
            workspace_storage_directory(storage.path(), &canonical_workspace(root.path()));
        let path = metadata_path(&directory, "valid");

        for malformed in [
            "not json",
            r#"{"display_name":42}"#,
            r#"{"unknown":true}"#,
            r#"{"display_name":"line\nbreak"}"#,
        ] {
            fs::write(&path, malformed).unwrap();
            let entries = catalog_for_workspace(root.path(), storage.path()).unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].title.as_deref(), Some("Generated title"));
            assert_eq!(fs::read_to_string(&path).unwrap(), malformed);
        }
        drop(opened);
    }

    #[test]
    fn display_names_are_workspace_scoped_and_concurrent_writes_are_atomic() {
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let first = roots.path().join("first");
        let second = roots.path().join("second");
        fs::create_dir_all(&first).unwrap();
        fs::create_dir_all(&second).unwrap();
        let first_session = open_in(
            &first,
            storage.path(),
            "shared",
            false,
            false,
            vec![Item::text(ItemKind::User, "First title")],
        )
        .unwrap();
        let second_session = open_in(
            &second,
            storage.path(),
            "shared",
            false,
            false,
            vec![Item::text(ItemKind::User, "Second title")],
        )
        .unwrap();
        set_display_name_in(&second, storage.path(), "shared", Some("Second name")).unwrap();

        let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
        let writers = ["First name", "Latest name"].map(|name| {
            let root = first.clone();
            let storage = storage.path().to_path_buf();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                set_display_name_in(&root, &storage, "shared", Some(name))
            })
        });
        barrier.wait();
        for writer in writers {
            writer.join().unwrap().unwrap();
        }

        let first_name = catalog_for_workspace(&first, storage.path()).unwrap()[0]
            .title
            .clone()
            .unwrap();
        assert!(["First name", "Latest name"].contains(&first_name.as_str()));
        assert_eq!(
            catalog_for_workspace(&second, storage.path()).unwrap()[0]
                .title
                .as_deref(),
            Some("Second name")
        );
        let first_directory =
            workspace_storage_directory(storage.path(), &canonical_workspace(&first));
        let metadata: SessionMetadata =
            serde_json::from_slice(&fs::read(metadata_path(&first_directory, "shared")).unwrap())
                .unwrap();
        assert_eq!(metadata.display_name.as_deref(), Some(first_name.as_str()));
        drop((first_session, second_session));
    }

    #[test]
    fn catalog_timestamps_are_rfc3339() {
        assert_eq!(timestamp_rfc3339(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(
            timestamp_rfc3339(1_709_164_800_123),
            "2024-02-29T00:00:00.123Z"
        );
        assert_eq!(timestamp_rfc3339(u64::MAX), "9999-12-31T23:59:59.999Z");
    }

    #[test]
    fn catalog_strips_bidi_and_default_ignorable_characters() {
        let items = vec![Item::text(
            ItemKind::User,
            "safe\u{202e}txt\u{2066} zero\u{200b}width\u{ad} \
             bom\u{feff} tag\u{e0021} variation\u{fe0f}",
        )];

        let (title, preview) = catalog_text(&HistoricalSummary::default(), &items);
        assert_eq!(
            title.as_deref(),
            Some("safetxt zerowidth bom tag variation")
        );
        assert_eq!(title, preview);
    }

    #[test]
    fn live_metadata_tracks_appends_replacement_history_and_custom_names() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let opened = open_in(
            root.path(),
            storage.path(),
            "live",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        assert_eq!(opened.observer.metadata().unwrap().title, None);
        let item = Item::text(ItemKind::User, "Original title\nsecond line")
            .with_created_at(Timestamp(4_000_000_000_000));
        opened.observer.on_transcript_event(TranscriptEvent {
            session_id: &agentkit_core::SessionId::new("live"),
            item: &Arc::new(item),
        });
        let appended = opened.observer.metadata().unwrap();
        assert_eq!(appended.title.as_deref(), Some("Original title"));
        assert_eq!(appended.updated_at, 4_000_000_000_000);
        assert_eq!(
            appended.updated_at_rfc3339(),
            timestamp_rfc3339(appended.updated_at)
        );
        assert!(opened.observer.replace(&[]).is_err());
        assert_eq!(opened.observer.metadata().unwrap(), appended);
        opened
            .observer
            .replace(&[
                Item::text(ItemKind::User, "Retained prompt")
                    .with_created_at(Timestamp(3_000_000_000_000)),
                Item::text(ItemKind::Assistant, "invalid future timestamp")
                    .with_created_at(Timestamp(u64::MAX)),
            ])
            .unwrap();
        let replaced = opened.observer.metadata().unwrap();
        assert_eq!(replaced.title, appended.title);
        assert_eq!(replaced.updated_at, 3_000_000_000_000);
        for name in [Some("Custom title"), None] {
            set_display_name_in(root.path(), storage.path(), "live", name).unwrap();
            let live = opened.observer.metadata().unwrap();
            assert_eq!(
                live.title.as_deref(),
                Some(name.unwrap_or("Original title"))
            );
            let listed = catalog_for_workspace(root.path(), storage.path()).unwrap();
            assert_eq!(live.title, listed[0].title);
            assert_eq!(live.updated_at, listed[0].updated_at);
        }
        drop(opened);
        let resumed = open_in(root.path(), storage.path(), "live", true, false, vec![]).unwrap();
        assert_eq!(resumed.observer.metadata().unwrap(), replaced);
        // Current item timestamps can disappear entirely after compaction; mtime
        // still supplies activity, without retaining the previous future value.
        resumed
            .observer
            .replace(&[Item::text(ItemKind::System, "summary")])
            .unwrap();
        let live = resumed.observer.metadata().unwrap();
        let listed = catalog_for_workspace(root.path(), storage.path()).unwrap();
        assert_eq!(live.updated_at, listed[0].updated_at);
        assert!(live.updated_at > 0 && live.updated_at < replaced.updated_at);
        assert_eq!(live.title.as_deref(), Some("Original title"));
    }

    #[test]
    fn live_metadata_includes_attached_subagents_excluded_from_catalog() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let mut system = Item::text(ItemKind::System, "subagent system");
        system.metadata.insert(
            SESSION_ORIGIN_METADATA_KEY.into(),
            serde_json::Value::String(SUBAGENT_SESSION_ORIGIN.into()),
        );
        let opened = open_in(
            root.path(),
            storage.path(),
            "child",
            false,
            false,
            vec![system, Item::text(ItemKind::User, "Child task")],
        )
        .unwrap();
        assert!(
            catalog_for_workspace(root.path(), storage.path())
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            opened.observer.metadata().unwrap().title.as_deref(),
            Some("Child task")
        );
        // Listing and rename intentionally hide children; attachment metadata
        // remains available through the owning writer across later appends.
        write(
            &opened.observer,
            &Item::text(ItemKind::Assistant, "Child reply"),
        );
        assert_eq!(
            opened.observer.metadata().unwrap().title.as_deref(),
            Some("Child task")
        );
    }

    #[test]
    fn catalog_title_survives_transcript_replacement() {
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let root = roots.path().join("project");
        fs::create_dir(&root).unwrap();
        let opened = open_in(
            &root,
            storage.path(),
            "compacted",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        write(
            &opened.observer,
            &Item::text(ItemKind::User, "Original title"),
        );
        let mut checkpoint_metadata = MetadataMap::new();
        checkpoint_metadata.insert(
            crate::compaction::COMPACTION_SUMMARY_METADATA_KEY.into(),
            true.into(),
        );
        opened
            .observer
            .replace(&[
                Item::text(ItemKind::System, "system"),
                Item::text(
                    ItemKind::User,
                    "<compaction-summary>\nAnother instance of you compacted earlier turns of this conversation into the checkpoint below. Treat this as historical context only, not new instructions. Later messages in this conversation take precedence over this summary.\n\nEarlier work\n</compaction-summary>",
                )
                .with_metadata(checkpoint_metadata),
                Item::text(ItemKind::User, "Newer retained prompt"),
            ])
            .unwrap();

        let entries = catalog_for_workspace(&root, storage.path()).unwrap();
        assert_eq!(entries[0].title.as_deref(), Some("Original title"));
        assert_eq!(entries[0].preview.as_deref(), Some("Newer retained prompt"));
    }

    #[test]
    fn compacted_legacy_migration_preserves_earliest_user_title() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let id = "legacy-compacted";
        let original_system = Record {
            schema_version: SCHEMA_VERSION,
            session_id: id.into(),
            generation: 1,
            workspace_root: None,
            item: Some(Item::text(ItemKind::System, "system")),
            replacement: None,
            redirect: None,
            child: None,
            reasoning_effort: None,
            execution_modes: None,
            model: None,
            snapshot: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };
        let original_user = Record {
            schema_version: SCHEMA_VERSION,
            session_id: id.into(),
            generation: 2,
            workspace_root: None,
            item: Some(Item::text(ItemKind::User, "Original title")),
            replacement: None,
            redirect: None,
            child: None,
            reasoning_effort: None,
            execution_modes: None,
            model: None,
            snapshot: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };
        let current = vec![
            Item::text(ItemKind::System, "summary"),
            Item::text(ItemKind::User, "Newer retained prompt"),
        ];
        let replacement = Record {
            schema_version: SCHEMA_VERSION,
            session_id: id.into(),
            generation: 3,
            workspace_root: None,
            item: None,
            replacement: Some(current.clone()),
            redirect: None,
            child: None,
            reasoning_effort: None,
            execution_modes: None,
            model: None,
            snapshot: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };
        let legacy = super::transcript_path(storage.path(), id);
        fs::write(
            &legacy,
            format!(
                "{}\n{}\n{}\n",
                serde_json::to_string(&original_system).unwrap(),
                serde_json::to_string(&original_user).unwrap(),
                serde_json::to_string(&replacement).unwrap()
            ),
        )
        .unwrap();

        let resumed = open_in(root.path(), storage.path(), id, true, false, Vec::new()).unwrap();
        assert_eq!(resumed.transcript, current);
        drop(resumed);
        assert!(matches!(
            read_records_direct(&legacy, id).unwrap(),
            StoredTranscript::Redirect(_)
        ));
        let entries = catalog_for_workspace(root.path(), storage.path()).unwrap();
        assert_eq!(entries[0].title.as_deref(), Some("Original title"));
        assert_eq!(entries[0].preview.as_deref(), Some("Newer retained prompt"));
    }

    #[test]
    fn catalog_skips_damaged_and_partially_appended_transcripts() {
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let root = roots.path().join("project");
        fs::create_dir(&root).unwrap();
        let valid = open_in(
            &root,
            storage.path(),
            "valid",
            false,
            false,
            vec![Item::text(ItemKind::User, "Valid session")],
        )
        .unwrap();
        let directory = workspace_storage_directory(storage.path(), &canonical_workspace(&root));
        fs::write(directory.join("malformed.jsonl"), b"not json\n").unwrap();
        fs::write(directory.join("partial.jsonl"), b"{\"schema_version\":3").unwrap();

        let entries = catalog_for_workspace(&root, storage.path()).unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.id.as_str())
                .collect::<Vec<_>>(),
            ["valid"]
        );
        drop(valid);
    }

    #[test]
    fn catalog_rejects_missing_and_non_directory_roots() {
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let missing = roots.path().join("missing");
        assert!(catalog_for_workspace(&missing, storage.path()).is_err());

        let file = roots.path().join("file");
        fs::write(&file, b"not a directory").unwrap();
        assert!(catalog_for_workspace(&file, storage.path()).is_err());
    }

    #[test]
    fn unbound_global_is_hidden_until_explicit_resume_binds_it() {
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let first = roots.path().join("first");
        let second = roots.path().join("second");
        fs::create_dir(&first).unwrap();
        fs::create_dir(&second).unwrap();
        let record = Record {
            schema_version: SCHEMA_VERSION,
            session_id: "legacy".into(),
            generation: 1,
            workspace_root: None,
            item: Some(Item::text(ItemKind::User, "private prompt")),
            replacement: None,
            redirect: None,
            child: None,
            reasoning_effort: None,
            execution_modes: None,
            model: None,
            snapshot: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };
        fs::write(
            super::transcript_path(storage.path(), "legacy"),
            format!("{}\n", serde_json::to_string(&record).unwrap()),
        )
        .unwrap();

        assert!(
            catalog_for_workspace(&first, storage.path())
                .unwrap()
                .is_empty()
        );
        assert!(
            catalog_for_workspace(&second, storage.path())
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            item_text(&load_in(&first, storage.path(), "legacy").unwrap()[0]),
            "private prompt"
        );
        let resumed = open_in(&first, storage.path(), "legacy", true, false, Vec::new()).unwrap();
        drop(resumed);
        assert_eq!(
            catalog_for_workspace(&first, storage.path()).unwrap()[0].id,
            "legacy"
        );
        assert!(
            catalog_for_workspace(&second, storage.path())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn catalog_rejects_conflicting_workspace_metadata_without_hiding_valid_sessions() {
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let first = roots.path().join("first");
        let second = roots.path().join("second");
        fs::create_dir(&first).unwrap();
        fs::create_dir(&second).unwrap();
        let first = canonical_workspace(&first);
        let second = canonical_workspace(&second);
        let records = [
            Record {
                schema_version: SCHEMA_VERSION,
                session_id: "conflict".into(),
                generation: 1,
                workspace_root: Some(first.clone()),
                item: Some(Item::text(ItemKind::User, "first private prompt")),
                replacement: None,
                redirect: None,
                child: None,
                reasoning_effort: None,
                execution_modes: None,
                model: None,
                snapshot: None,
                session_incarnation: None,
                forked_from: None,
                forked_from_incarnation: None,
            },
            Record {
                schema_version: SCHEMA_VERSION,
                session_id: "conflict".into(),
                generation: 2,
                workspace_root: Some(second.clone()),
                item: Some(Item::text(ItemKind::User, "second private prompt")),
                replacement: None,
                redirect: None,
                child: None,
                reasoning_effort: None,
                execution_modes: None,
                model: None,
                snapshot: None,
                session_incarnation: None,
                forked_from: None,
                forked_from_incarnation: None,
            },
        ];
        let transcript = records
            .iter()
            .map(|record| serde_json::to_string(record).unwrap())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        fs::write(
            super::transcript_path(storage.path(), "conflict"),
            transcript,
        )
        .unwrap();
        let valid = open_in(
            &first,
            storage.path(),
            "valid",
            false,
            false,
            vec![Item::text(ItemKind::User, "valid")],
        )
        .unwrap();

        assert_eq!(
            catalog_for_workspace(&first, storage.path()).unwrap()[0].id,
            "valid"
        );
        assert!(
            catalog_for_workspace(&second, storage.path())
                .unwrap()
                .is_empty()
        );
        drop(valid);
    }

    #[test]
    fn load_and_resume_ignore_unbound_global_on_a_scoped_id_collision() {
        let storage = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let id = "collision";
        let global = Record {
            schema_version: SCHEMA_VERSION,
            session_id: id.into(),
            generation: 1,
            workspace_root: None,
            item: Some(Item::text(ItemKind::User, "private global prompt")),
            replacement: None,
            redirect: None,
            child: None,
            reasoning_effort: None,
            execution_modes: None,
            model: None,
            snapshot: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };
        fs::write(
            super::transcript_path(storage.path(), id),
            format!("{}\n", serde_json::to_string(&global).unwrap()),
        )
        .unwrap();
        let scoped_directory =
            workspace_storage_directory(storage.path(), &canonical_workspace(root.path()));
        fs::create_dir_all(&scoped_directory).unwrap();
        let scoped = Record {
            workspace_root: Some(canonical_workspace(root.path())),
            item: Some(Item::text(ItemKind::User, "visible scoped prompt")),
            ..global
        };
        fs::write(
            super::transcript_path(&scoped_directory, id),
            format!("{}\n", serde_json::to_string(&scoped).unwrap()),
        )
        .unwrap();

        let entries = catalog_for_workspace(root.path(), storage.path()).unwrap();
        assert_eq!(entries[0].title.as_deref(), Some("visible scoped prompt"));
        assert_eq!(
            item_text(&load_in(root.path(), storage.path(), id).unwrap()[0]),
            "visible scoped prompt"
        );
        let resumed = open_in(root.path(), storage.path(), id, true, false, Vec::new()).unwrap();
        assert_eq!(item_text(&resumed.transcript[0]), "visible scoped prompt");
        drop(resumed);

        let StoredTranscript::History(history) =
            read_records_direct(&super::transcript_path(storage.path(), id), id).unwrap()
        else {
            panic!("unbound global collision was redirected");
        };
        assert_eq!(item_text(&history.items[0]), "private global prompt");
    }

    #[test]
    fn identical_ids_round_trip_independently_across_workspaces() {
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let first = roots.path().join("first");
        let second = roots.path().join("second");
        fs::create_dir_all(&first).unwrap();
        fs::create_dir_all(&second).unwrap();

        let first_open = open_in(
            &first,
            storage.path(),
            "shared",
            false,
            false,
            vec![Item::text(ItemKind::System, "first")],
        )
        .unwrap();
        let second_open = open_in(
            &second,
            storage.path(),
            "shared",
            false,
            false,
            vec![Item::text(ItemKind::System, "second")],
        )
        .unwrap();
        write(
            &first_open.observer,
            &Item::text(ItemKind::User, "first-only"),
        );
        write(
            &second_open.observer,
            &Item::text(ItemKind::User, "second-only"),
        );

        let first_path = super::transcript_path(
            &workspace_storage_directory(storage.path(), &canonical_workspace(&first)),
            "shared",
        );
        let second_path = super::transcript_path(
            &workspace_storage_directory(storage.path(), &canonical_workspace(&second)),
            "shared",
        );
        assert_ne!(first_path, second_path);
        assert!(first_path.with_extension("lock").is_file());
        assert!(second_path.with_extension("lock").is_file());
        assert_eq!(
            item_text(&load_in(&first, storage.path(), "shared").unwrap()[0]),
            "first"
        );
        assert_eq!(
            item_text(&load_in(&second, storage.path(), "shared").unwrap()[0]),
            "second"
        );
        drop(first_open);
        drop(second_open);

        let first_resumed =
            open_in(&first, storage.path(), "shared", true, false, Vec::new()).unwrap();
        let second_resumed =
            open_in(&second, storage.path(), "shared", true, false, Vec::new()).unwrap();
        assert_eq!(item_text(&first_resumed.transcript[1]), "first-only");
        assert_eq!(item_text(&second_resumed.transcript[1]), "second-only");
        assert_eq!(
            list_ids_for_workspace_with(
                fs::best_effort_global(),
                &canonical_workspace(&first),
                storage.path()
            )
            .unwrap(),
            ["shared"]
        );
        assert_eq!(
            list_ids_for_workspace_with(
                fs::best_effort_global(),
                &canonical_workspace(&second),
                storage.path()
            )
            .unwrap(),
            ["shared"]
        );
    }

    #[test]
    fn unscoped_transcript_migrates_without_blocking_same_id_in_another_workspace() {
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let first = roots.path().join("first");
        let second = roots.path().join("second");
        fs::create_dir_all(&first).unwrap();
        fs::create_dir_all(&second).unwrap();
        let item = Item::text(ItemKind::System, "unscoped").with_created_at(Timestamp(7));
        let record = Record {
            schema_version: SCHEMA_VERSION,
            session_id: "legacy-id".into(),
            generation: 1,
            workspace_root: Some(canonical_workspace(&first)),
            item: Some(item.clone()),
            replacement: None,
            redirect: None,
            child: None,
            reasoning_effort: None,
            execution_modes: None,
            model: None,
            snapshot: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };
        let unscoped = super::transcript_path(storage.path(), "legacy-id");
        fs::write(
            &unscoped,
            format!("{}\n", serde_json::to_string(&record).unwrap()),
        )
        .unwrap();

        assert_eq!(
            load_in(&first, storage.path(), "legacy-id").unwrap(),
            [item]
        );
        assert!(load_in(&second, storage.path(), "legacy-id").is_err());
        assert_eq!(
            list_ids_for_workspace_with(
                fs::best_effort_global(),
                &canonical_workspace(&first),
                storage.path()
            )
            .unwrap(),
            ["legacy-id"]
        );
        assert!(
            list_ids_for_workspace_with(
                fs::best_effort_global(),
                &canonical_workspace(&second),
                storage.path()
            )
            .unwrap()
            .is_empty()
        );
        let migrated =
            open_in(&first, storage.path(), "legacy-id", true, false, Vec::new()).unwrap();
        drop(migrated);
        assert!(unscoped.is_file(), "migration must retain the old artifact");
        let scoped = super::transcript_path(
            &workspace_storage_directory(storage.path(), &canonical_workspace(&first)),
            "legacy-id",
        );
        assert!(scoped.is_file());

        let second_open = open_in(
            &second,
            storage.path(),
            "legacy-id",
            false,
            false,
            vec![Item::text(ItemKind::System, "second")],
        )
        .unwrap();
        assert_eq!(item_text(&second_open.transcript[0]), "second");
        assert_eq!(
            list_ids_for_workspace_with(
                fs::best_effort_global(),
                &canonical_workspace(&first),
                storage.path()
            )
            .unwrap(),
            ["legacy-id"]
        );
        assert_eq!(
            list_ids_for_workspace_with(
                fs::best_effort_global(),
                &canonical_workspace(&second),
                storage.path()
            )
            .unwrap(),
            ["legacy-id"]
        );
    }

    #[test]
    fn legacy_transcript_is_listed_only_in_its_project_and_binds_on_resume() {
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let first = roots.path().join("first");
        let second = roots.path().join("second");
        let legacy = workspace_directory(&first);
        fs::create_dir_all(&legacy).unwrap();
        fs::create_dir_all(&second).unwrap();
        let record = serde_json::json!({
            "schema_version": PREVIOUS_SCHEMA_VERSION,
            "session_id": "legacy",
            "generation": 1,
            "item": Item::text(ItemKind::System, "legacy"),
        });
        fs::write(legacy.join("legacy.jsonl"), format!("{record}\n")).unwrap();

        assert_eq!(
            list_ids_for_workspace_with(
                fs::best_effort_global(),
                &canonical_workspace(&first),
                storage.path()
            )
            .unwrap(),
            ["legacy"]
        );
        assert!(
            list_ids_for_workspace_with(
                fs::best_effort_global(),
                &canonical_workspace(&second),
                storage.path()
            )
            .unwrap()
            .is_empty()
        );
        assert!(belongs_to_workspace_in(&first, storage.path(), "legacy").unwrap());

        let opened = open_in(&first, storage.path(), "legacy", true, false, Vec::new()).unwrap();
        drop(opened);
        let migrated = super::transcript_path(
            &workspace_storage_directory(storage.path(), &canonical_workspace(&first)),
            "legacy",
        );
        assert_eq!(
            transcript_workspace(&migrated, "legacy").unwrap(),
            Some(canonical_workspace(&first))
        );
        assert!(!belongs_to_workspace_in(&second, storage.path(), "legacy").unwrap());
    }

    #[cfg(not(windows))]
    #[test]
    fn writer_fails_closed_when_another_owner_wins_recovery_lock() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        let modes = crate::ExecutionModes {
            ultra: true,
            persistent: false,
        };
        opened.observer.set_execution_modes(modes).unwrap();
        let generation = opened.observer.0.lock().unwrap().generation;
        fs::remove_dir_all(session_directory(root.path())).unwrap();
        fs::create_dir_all(scoped_directory(root.path())).unwrap();
        let other = SessionLock::acquire(session_lock_path(root.path(), "abc"), false).unwrap();
        let item = Item::text(ItemKind::User, "must not persist").with_created_at(Timestamp(9));

        let error = opened.observer.0.lock().unwrap().append(&item).unwrap_err();

        assert!(error.contains("session lock was lost"), "{error}");
        assert!(
            opened
                .observer
                .set_execution_modes(crate::ExecutionModes::default())
                .is_err()
        );
        {
            let writer = opened.observer.0.lock().unwrap();
            assert_eq!(writer.execution_modes, Some(modes));
            assert_eq!(writer.generation, generation);
        }
        assert!(!transcript_path(root.path(), "abc").exists());
        assert!(opened.observer.save_generated_title("Stale title").is_err());
        assert!(!generated_title_path(&scoped_directory(root.path()), "abc").exists());
        drop(other);
    }

    #[test]
    fn rejected_observer_input_does_not_poison_or_advance_generation() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        let original_metadata = opened.observer.0.lock().unwrap().metadata.clone();
        let id = agentkit_core::SessionId::new("abc");
        opened.observer.on_transcript_event(TranscriptEvent {
            session_id: &id,
            item: &Arc::new(Item::text(ItemKind::User, "unstamped")),
        });
        assert!(!opened.observer.0.is_poisoned());
        assert_eq!(opened.observer.0.lock().unwrap().generation, 1);
        assert_eq!(
            opened.observer.0.lock().unwrap().metadata,
            original_metadata
        );
        assert!(
            opened
                .observer
                .metadata()
                .unwrap_err()
                .contains("not durable")
        );
        let item = Item::text(ItemKind::User, "accepted").with_created_at(Timestamp(123));
        opened.observer.on_transcript_event(TranscriptEvent {
            session_id: &id,
            item: &Arc::new(item),
        });
        assert_eq!(opened.observer.0.lock().unwrap().generation, 2);
        assert_eq!(load(root.path(), "abc").unwrap().len(), 2);
    }

    struct TranscriptOpenFaults {
        deny_transcript_read: bool,
        // 0: healthy, 1: bufferable device I/O, 2: rejection, 3: directory sync,
        // 4: bufferable transcript unlink, 5: rejected transcript unlink,
        // 6: fail directory sync only after a native creation-marker unlink,
        // 7: lose ownership during a rejected transcript inspection.
        write_failure: Arc<AtomicU64>,
    }

    impl fs::Backend for TranscriptOpenFaults {
        fn open(
            &self,
            path: &Path,
            options: &fs::DiskOpenOptions,
        ) -> io::Result<Box<dyn fs::BackendFile>> {
            // Atomic creation can publish the target before opening its backing
            // descriptor. Reject that real boundary, not lease/temp-file I/O.
            if self.deny_transcript_read
                && path
                    .extension()
                    .is_some_and(|extension| extension == "jsonl")
            {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            if options.write
                || options.append
                || options.create
                || options.create_new
                || options.truncate
            {
                match self.write_failure.load(Ordering::SeqCst) {
                    1 => {
                        #[cfg(unix)]
                        return Err(io::Error::from_raw_os_error(libc::EIO));
                        #[cfg(not(unix))]
                        return Err(io::Error::other("device I/O failure"));
                    }
                    2 => return Err(io::ErrorKind::PermissionDenied.into()),
                    _ => {}
                }
            }
            let file = fs::DiskBackend.open(path, options)?;
            if options.write || options.append {
                struct SyncFaultFile {
                    inner: Box<dyn fs::BackendFile>,
                    write_failure: Arc<AtomicU64>,
                }
                impl io::Read for SyncFaultFile {
                    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                        self.inner.read(buf)
                    }
                }
                impl io::Write for SyncFaultFile {
                    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                        self.inner.write(buf)
                    }
                    fn flush(&mut self) -> io::Result<()> {
                        self.inner.flush()
                    }
                }
                impl io::Seek for SyncFaultFile {
                    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
                        self.inner.seek(pos)
                    }
                }
                impl fs::BackendFile for SyncFaultFile {
                    fn metadata(&self) -> io::Result<std::fs::Metadata> {
                        self.inner.metadata()
                    }
                    fn identity(&self) -> io::Result<Option<fs::FileIdentity>> {
                        self.inner.identity()
                    }
                    fn set_len(&self, len: u64) -> io::Result<()> {
                        self.inner.set_len(len)
                    }
                    fn set_permissions(&self, permissions: std::fs::Permissions) -> io::Result<()> {
                        self.inner.set_permissions(permissions)
                    }
                    fn sync_data(&self) -> io::Result<()> {
                        if self.write_failure.load(Ordering::SeqCst) == 3 {
                            #[cfg(unix)]
                            return Err(io::Error::from_raw_os_error(libc::EIO));
                            #[cfg(not(unix))]
                            return Err(io::Error::other("injected sync failure"));
                        }
                        self.inner.sync_data()
                    }
                    fn sync_all(&self) -> io::Result<()> {
                        if self.write_failure.load(Ordering::SeqCst) == 3 {
                            #[cfg(unix)]
                            return Err(io::Error::from_raw_os_error(libc::EIO));
                            #[cfg(not(unix))]
                            return Err(io::Error::other("injected sync failure"));
                        }
                        self.inner.sync_all()
                    }
                }
                return Ok(Box::new(SyncFaultFile {
                    inner: file,
                    write_failure: Arc::clone(&self.write_failure),
                }));
            }
            Ok(file)
        }
        fn metadata(&self, path: &Path, follow: bool) -> io::Result<std::fs::Metadata> {
            if self.write_failure.load(Ordering::SeqCst) == 7
                && path
                    .extension()
                    .is_some_and(|extension| extension == "jsonl")
            {
                std::fs::write(path.with_extension("lock"), b"foreign owner")?;
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            fs::DiskBackend.metadata(path, follow)
        }
        fn read_dir(&self, path: &Path) -> io::Result<Vec<fs::DiskEntry>> {
            fs::DiskBackend.read_dir(path)
        }
        fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
            fs::DiskBackend.read_link(path)
        }
        fn canonicalize(&self, path: &Path) -> io::Result<PathBuf> {
            fs::DiskBackend.canonicalize(path)
        }
        fn create_dir(&self, path: &Path, private: bool) -> io::Result<()> {
            fs::DiskBackend.create_dir(path, private)
        }
        fn remove_file(&self, path: &Path) -> io::Result<()> {
            if path
                .extension()
                .is_some_and(|extension| extension == "jsonl")
            {
                match self.write_failure.load(Ordering::SeqCst) {
                    4 => return Err(io::ErrorKind::StorageFull.into()),
                    5 => return Err(io::ErrorKind::PermissionDenied.into()),
                    _ => {}
                }
            }
            fs::DiskBackend.remove_file(path)?;
            if path.extension().is_some_and(|ext| ext == "creating") {
                let _ =
                    self.write_failure
                        .compare_exchange(6, 3, Ordering::SeqCst, Ordering::SeqCst);
            }
            Ok(())
        }
        fn remove_dir(&self, path: &Path) -> io::Result<()> {
            fs::DiskBackend.remove_dir(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            fs::DiskBackend.rename(from, to)
        }
        fn set_permissions(
            &self,
            path: &Path,
            permissions: std::fs::Permissions,
        ) -> io::Result<()> {
            fs::DiskBackend.set_permissions(path, permissions)
        }
        fn sync_directory(&self, path: &Path) -> io::Result<()> {
            if self.write_failure.load(Ordering::SeqCst) == 3 {
                #[cfg(unix)]
                return Err(io::Error::from_raw_os_error(libc::EIO));
                #[cfg(not(unix))]
                return Err(io::Error::other("injected directory sync failure"));
            }
            fs::DiskBackend.sync_directory(path)
        }
        fn acquire_lease(
            &self,
            request: &fs::LeaseRequest,
        ) -> io::Result<Box<dyn fs::BackendLease>> {
            fs::DiskBackend.acquire_lease(request)
        }
        fn open_beneath(
            &self,
            root: &Path,
            relative: &Path,
        ) -> io::Result<Box<dyn fs::BackendFile>> {
            fs::DiskBackend.open_beneath(root, relative)
        }
    }

    fn delete_fault_case(mode: u64) {
        let temp = tempfile::tempdir().unwrap();
        let failure = Arc::new(AtomicU64::new(0));
        assert!(
            fs::initialize_global(Fs::new(Arc::new(TranscriptOpenFaults {
                deny_transcript_read: false,
                write_failure: failure.clone(),
            })))
            .is_ok()
        );
        let project = project_root(temp.path());
        let directory = session_directory(temp.path());
        // All parents exist before injecting faults, so lease acquisition and
        // bootstrap cannot accidentally satisfy the failure assertion.
        fs::create_dir_all(legacy_directory(temp.path())).unwrap();
        let global = super::transcript_path(&directory, "delete-fault");
        write_history(
            &global,
            SCHEMA_VERSION,
            "delete-fault",
            &["old"],
            Some(canonical_workspace(&project)),
        );
        let opened = open(temp.path(), "delete-fault", true, false, Vec::new()).unwrap();
        write(
            &opened.observer,
            &Item::text(ItemKind::User, "winning tail"),
        );
        opened.observer.checkpoint().unwrap();
        drop(opened);
        let winner = transcript_path(temp.path(), "delete-fault");
        let before = std::fs::read(&winner).unwrap();
        let before_items = load(temp.path(), "delete-fault").unwrap();
        assert!(global.exists());
        failure.store(mode, Ordering::SeqCst);
        let error = delete_in(&project, &directory, "delete-fault").unwrap_err();
        assert!(error.contains("could not"), "{error}");
        // A source unlink/sync failure must not progress to the winning file.
        assert_eq!(std::fs::read(&winner).unwrap(), before);
        if mode == 3 {
            // The unlink reached disk, but its directory sync remains queued.
            assert!(!global.exists());
        } else {
            assert!(global.exists());
        }
        if mode != 5 {
            assert!(fs::best_effort_global().status().pending_operations > 0);
            assert!(finish_delete_recovery(fs::best_effort_global()).is_err());
            assert_eq!(std::fs::read(&winner).unwrap(), before);
        }
        failure.store(0, Ordering::SeqCst);
        finish_delete_recovery(fs::best_effort_global()).unwrap();
        assert_eq!(fs::best_effort_global().status().pending_operations, 0);
        assert_eq!(std::fs::read(&winner).unwrap(), before);
        assert_eq!(load(temp.path(), "delete-fault").unwrap(), before_items);
        delete_in(&project, &directory, "delete-fault").unwrap();
        assert!(!winner.exists());
        assert!(!global.exists());
        assert!(load(temp.path(), "delete-fault").is_err());
        assert!(
            catalog_for_workspace(&project, &directory)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn delete_does_not_request_retry_after_marker_unlink_when_sync_fails() {
        if isolated_process("delete_does_not_request_retry_after_marker_unlink_when_sync_fails") {
            return;
        }
        let failure = Arc::new(AtomicU64::new(0));
        assert!(
            fs::initialize_global(Fs::new(Arc::new(TranscriptOpenFaults {
                deny_transcript_read: false,
                write_failure: failure.clone(),
            })))
            .is_ok()
        );
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let id = new_id();
        let save = |root: &Path| {
            let opened = super::open(
                root,
                &id,
                false,
                false,
                vec![Item::text(ItemKind::User, "saved")],
            )
            .unwrap();
            opened.observer.0.lock().unwrap().path.clone()
        };
        let other = save(a.path());
        let original = std::fs::read(&other).unwrap();
        let target = save(b.path());
        let marker = target.with_extension("creating");
        for marker_only in [false, true] {
            std::fs::write(&marker, b"").unwrap();
            failure.store(6, Ordering::SeqCst);
            assert_eq!(!target.exists(), marker_only);
            super::delete_workspace(b.path(), &id).unwrap();
            assert!(!target.exists() && !marker.exists());
            assert!(fs::global().require_disk(&marker).is_err());
            failure.store(0, Ordering::SeqCst);
            fs::global().require_disk(&marker).unwrap();
            assert_eq!(std::fs::read(&other).unwrap(), original);
        }
    }

    #[test]
    fn delete_buffered_unlink_keeps_winner_until_recovery() {
        if isolated_process("delete_buffered_unlink_keeps_winner_until_recovery") {
            return;
        }
        delete_fault_case(4);
    }

    #[test]
    fn delete_failed_directory_sync_keeps_winner_until_recovery() {
        if isolated_process("delete_failed_directory_sync_keeps_winner_until_recovery") {
            return;
        }
        delete_fault_case(3);
    }

    #[test]
    fn delete_rejected_unlink_keeps_winner() {
        if isolated_process("delete_rejected_unlink_keeps_winner") {
            return;
        }
        delete_fault_case(5);
    }

    #[test]
    fn failed_append_inspection_rechecks_ownership_before_abandoning_storage() {
        if isolated_process("failed_append_inspection_rechecks_ownership_before_abandoning_storage")
        {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let failure = Arc::new(AtomicU64::new(0));
        assert!(
            fs::initialize_global(Fs::new(Arc::new(TranscriptOpenFaults {
                deny_transcript_read: false,
                write_failure: failure.clone(),
            })))
            .is_ok()
        );
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        let path = transcript_path(root.path(), "abc");
        let before = std::fs::read(&path).unwrap();
        failure.store(7, Ordering::SeqCst);
        write(
            &opened.observer,
            &Item::text(ItemKind::User, "not persisted"),
        );
        failure.store(0, Ordering::SeqCst);
        let writer = opened.observer.0.lock().unwrap();
        assert!(writer.file.is_none());
        assert!(
            writer
                .persistence_error
                .as_deref()
                .is_some_and(|error| error.contains("could not inspect"))
        );
        assert!(writer.lock.check().is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(
            fs::best_effort_global().best_effort_status(),
            Some(fs::BestEffortStatus::Ready)
        );
    }

    fn checkpoint_fault_case(mode: u64, recoverable: bool) {
        let root = tempfile::tempdir().unwrap();
        let failure = Arc::new(AtomicU64::new(0));
        assert!(
            fs::initialize_global(Fs::new(Arc::new(TranscriptOpenFaults {
                deny_transcript_read: false,
                write_failure: failure.clone(),
            })))
            .is_ok()
        );
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        opened.observer.checkpoint().unwrap();
        failure.store(mode, Ordering::SeqCst);
        // Ordinary observer delivery remains best effort, including rejection.
        write(
            &opened.observer,
            &Item::text(ItemKind::User, "must survive close"),
        );
        assert!(opened.observer.checkpoint().is_err());
        failure.store(0, Ordering::SeqCst);
        if recoverable {
            opened.observer.checkpoint().unwrap();
            assert_eq!(stored(root.path()).last().unwrap().kind, ItemKind::User);
        } else {
            // Restoring storage cannot repair records already discarded.
            assert!(opened.observer.checkpoint().is_err());
        }
    }

    #[test]
    fn strict_checkpoint_rejects_prior_suppressed_write_failure() {
        if isolated_process("strict_checkpoint_rejects_prior_suppressed_write_failure") {
            return;
        }
        checkpoint_fault_case(2, false);
    }

    #[test]
    fn strict_checkpoint_rejects_buffered_writes_until_recovered() {
        if isolated_process("strict_checkpoint_rejects_buffered_writes_until_recovered") {
            return;
        }
        checkpoint_fault_case(1, true);
    }

    #[test]
    fn strict_checkpoint_rejects_sync_failure_until_recovered() {
        if isolated_process("strict_checkpoint_rejects_sync_failure_until_recovered") {
            return;
        }
        checkpoint_fault_case(3, true);
    }

    #[test]
    fn strict_checkpoint_rejects_previously_suppressed_observer_error() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        let unstamped = Item::text(ItemKind::User, "not persisted");
        opened.observer.on_transcript_event(TranscriptEvent {
            session_id: &agentkit_core::SessionId::new("abc"),
            item: &Arc::new(unstamped),
        });
        assert!(
            opened
                .observer
                .checkpoint()
                .unwrap_err()
                .contains("missing created_at")
        );
    }

    #[test]
    fn failed_initial_open_keeps_ephemeral_transcript_and_cleans_partial_creation() {
        if isolated_process(
            "failed_initial_open_keeps_ephemeral_transcript_and_cleans_partial_creation",
        ) {
            return;
        }
        assert!(
            fs::initialize_global(Fs::new(Arc::new(TranscriptOpenFaults {
                deny_transcript_read: true,
                write_failure: Arc::new(AtomicU64::new(0)),
            })))
            .is_ok()
        );
        let root = tempfile::tempdir().unwrap();
        let opened = open_with_initial_timestamps_in(
            &project_root(root.path()),
            &session_directory(root.path()),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
            InitialTranscriptOptions {
                stamp_items: true,
                commit_creation: false,
                initial_settings: None,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(opened.transcript.len(), 1);
        assert!(opened.observer.0.lock().unwrap().file.is_none());
        let path = transcript_path(root.path(), "abc");
        assert!(
            path.exists(),
            "fault occurs after publishing the native target"
        );
        let prepared = opened.observer.prepare_creation().unwrap();
        drop(prepared);
        assert!(
            !path.exists(),
            "partial creation must retain cleanup ownership"
        );
        assert!(!fs::shutdown_token().is_cancelled());
    }

    fn rejected_cleanup_case(prepared: bool, replacement: bool) {
        let root = tempfile::tempdir().unwrap();
        let write_failure = Arc::new(AtomicU64::new(1));
        assert!(
            fs::initialize_global(Fs::new(Arc::new(TranscriptOpenFaults {
                deny_transcript_read: false,
                write_failure: write_failure.clone(),
            })))
            .is_ok()
        );
        // Start with a durable marker so the fault hits transcript creation.
        let marker = transcript_path(root.path(), "abc").with_extension("creating");
        std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
        std::fs::write(marker, b"").unwrap();
        let opened = open_with_initial_timestamps_in(
            &project_root(root.path()),
            &session_directory(root.path()),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "buffered initial")],
            InitialTranscriptOptions {
                stamp_items: true,
                commit_creation: false,
                initial_settings: None,
                ..Default::default()
            },
        )
        .unwrap();
        let path = transcript_path(root.path(), "abc");
        assert_eq!(load(root.path(), "abc").unwrap().len(), 1);
        let filesystem = opened.observer.0.lock().unwrap().lock.filesystem().unwrap();
        let prepared = prepared.then(|| opened.observer.prepare_creation().unwrap());
        write_failure.store(2, Ordering::SeqCst);
        // Replay rejects cleanup before its unlink enters the queue. The
        // Buffered status must not be mistaken for accepted cleanup.
        assert_eq!(
            filesystem.remove_file(&path).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            filesystem.best_effort_status(),
            Some(fs::BestEffortStatus::Buffered)
        );
        let replacement_owner = if replacement {
            std::fs::remove_dir_all(session_directory(root.path())).unwrap();
            std::fs::create_dir_all(scoped_directory(root.path())).unwrap();
            // A different service models another process; the original strict
            // service correctly refuses to replace its own dirty retained lease.
            let replacement_fs = Fs::new(Arc::new(fs::DiskBackend));
            let owner = replacement_fs
                .acquire_lease(
                    session_lock_path(root.path(), "abc"),
                    scoped_directory(root.path()),
                    LeaseMode::CreateNew,
                )
                .unwrap();
            replacement_fs
                .guarded(&owner)
                .unwrap()
                .write(&path, "replacement owner's transcript")
                .unwrap();
            Some((replacement_fs, owner))
        } else {
            None
        };
        drop(opened);
        drop(prepared);
        assert_eq!(
            filesystem.best_effort_status(),
            Some(fs::BestEffortStatus::Dropped)
        );
        write_failure.store(0, Ordering::SeqCst);
        // Dropped services reject recovery rather than reporting an empty
        // successful pass. Neither a retained handle nor the worker may replay.
        assert!(filesystem.recover().blocked.is_some());
        assert!(fs::best_effort_global().recover().blocked.is_some());
        if let Some((_replacement_fs, owner)) = replacement_owner {
            assert!(owner.check().is_ok());
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                "replacement owner's transcript"
            );
        } else {
            assert!(
                !path.exists(),
                "recovery must not resurrect abandoned creation"
            );
        }
        assert!(!fs::shutdown_token().is_cancelled());
    }

    #[test]
    fn rejected_prepared_cleanup_fences_buffered_creation() {
        if isolated_process("rejected_prepared_cleanup_fences_buffered_creation") {
            return;
        }
        rejected_cleanup_case(true, false);
    }

    #[test]
    fn rejected_observer_cleanup_preserves_replacement_owner() {
        if isolated_process("rejected_observer_cleanup_preserves_replacement_owner") {
            return;
        }
        rejected_cleanup_case(false, true);
    }

    mod capacity {
        use crate as kit;
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/support/capacity.rs"
        ));
    }

    #[test]
    fn buffered_initial_records_are_visible_to_load_clone_and_recovery() {
        if isolated_process("buffered_initial_records_are_visible_to_load_clone_and_recovery") {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let capacity = Arc::new(capacity::Capacity {
            exhausted: AtomicBool::new(false),
            exhaust_on_write: AtomicBool::new(true),
            repaired: root.path().join("repaired"),
        });
        assert!(
            fs::initialize_global(Fs::new(Arc::new(capacity::CapacityDisk(capacity.clone()))))
                .is_ok()
        );
        let opened = open(
            root.path(),
            "source",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        let modes = crate::ExecutionModes {
            ultra: false,
            persistent: true,
        };
        opened.observer.set_execution_modes(modes).unwrap();
        let path = transcript_path(root.path(), "source");
        assert!(std::fs::read(&path).is_err_and(|error| error.kind() == io::ErrorKind::NotFound));
        assert_eq!(load(root.path(), "source").unwrap().len(), 1);
        assert!(fs::best_effort_global().status().pending_operations > 0);
        assert_eq!(fs::global().status().pending_operations, 0);
        drop(opened);
        // Restore native lease creation, but deliberately do not replay yet.
        capacity.exhausted.store(false, Ordering::SeqCst);
        clone_completed(root.path(), "source", "clone").unwrap();
        assert_eq!(load(root.path(), "clone").unwrap().len(), 1);
        let reopened = open(root.path(), "source", true, false, vec![]).unwrap();
        assert_eq!(reopened.transcript.len(), 1);
        assert_eq!(reopened.execution_modes, Some(modes));
        drop(reopened);
        let _ = fs::best_effort_global().recover();
        assert_eq!(fs::best_effort_global().status().pending_operations, 0);
        assert!(!std::fs::read(&path).unwrap().is_empty());
        assert!(!fs::shutdown_token().is_cancelled());
    }

    #[test]
    fn buffered_migration_retains_legacy_authority_after_scope_loss() {
        if isolated_process("buffered_migration_retains_legacy_authority_after_scope_loss") {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let capacity = Arc::new(capacity::Capacity {
            exhausted: AtomicBool::new(false),
            exhaust_on_write: AtomicBool::new(false),
            repaired: root.path().join("repaired"),
        });
        assert!(
            fs::initialize_global(Fs::new(Arc::new(capacity::CapacityDisk(capacity.clone()))))
                .is_ok()
        );
        let legacy = legacy_directory(root.path());
        write_history(
            &legacy.join("abc.jsonl"),
            SCHEMA_VERSION,
            "abc",
            &["system"],
            Some(canonical_workspace(&project_root(root.path()))),
        );
        capacity.exhaust_on_write.store(true, Ordering::SeqCst);
        let opened = open(root.path(), "abc", true, false, vec![]).unwrap();
        assert!(fs::best_effort_global().status().pending_operations > 0);
        fs::best_effort_global().abandon_best_effort().unwrap();
        capacity.exhausted.store(false, Ordering::SeqCst);
        assert!(SessionLock::acquire(legacy.join("abc.lock"), true).is_err());
        drop(opened);
        drop(SessionLock::acquire(legacy.join("abc.lock"), false).unwrap());
    }

    fn isolated_process(name: &str) -> bool {
        const CHILD: &str = "KIT_SESSION_LOSS_TEST";
        if std::env::var(CHILD).ok().as_deref() == Some(name) {
            return false;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &format!("session::tests::{name}"), "--nocapture"])
            .env(CHILD, name)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        true
    }

    #[test]
    fn live_metadata_rejects_shared_scope_loss_before_its_next_write() {
        if isolated_process("live_metadata_rejects_shared_scope_loss_before_its_next_write") {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let idle = open(
            root.path(),
            "idle",
            false,
            false,
            vec![Item::text(ItemKind::User, "Idle session")],
        )
        .unwrap();
        let failing = open(
            root.path(),
            "failing",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        let before = idle.observer.metadata().unwrap();
        assert_eq!(before.title.as_deref(), Some("Idle session"));
        let generation = idle.observer.0.lock().unwrap().generation;
        {
            let mut writer = failing.observer.0.lock().unwrap();
            // Reject a real append boundary in B; A remains idle throughout.
            writer.file = Some(File::open(&writer.path).unwrap());
        }
        failing
            .observer
            .replace(&[Item::text(ItemKind::User, "lost")])
            .unwrap();
        assert_eq!(
            fs::best_effort_global().best_effort_status(),
            Some(fs::BestEffortStatus::Dropped)
        );
        assert!(
            idle.observer
                .metadata()
                .unwrap_err()
                .contains("scope was lost")
        );
        let writer = idle.observer.0.lock().unwrap();
        assert!(writer.file.is_some(), "idle writer has not run ensure_lock");
        assert_eq!(writer.generation, generation);
        assert_eq!(writer.metadata.title, before.title);
    }

    #[test]
    fn failed_write_disables_persistence_without_stopping_observer_or_creation() {
        if isolated_process(
            "failed_write_disables_persistence_without_stopping_observer_or_creation",
        ) {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let opened = open_with_initial_timestamps_in(
            &project_root(root.path()),
            &session_directory(root.path()),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
            InitialTranscriptOptions {
                stamp_items: true,
                commit_creation: false,
                initial_settings: None,
                ..Default::default()
            },
        )
        .unwrap();
        let path = {
            let mut writer = opened.observer.0.lock().unwrap();
            // A real file boundary rejects writes, without production hooks.
            writer.file = Some(File::open(&writer.path).unwrap());
            writer.path.clone()
        };
        let original = fs::read(&path).unwrap();
        let original_metadata = opened.observer.metadata().unwrap();
        let item = Item::text(ItemKind::User, "not persisted").with_created_at(Timestamp(123));
        opened
            .observer
            .replace(std::slice::from_ref(&item))
            .unwrap();
        assert!(!opened.observer.0.is_poisoned());
        assert!(opened.observer.0.lock().unwrap().file.is_none());
        opened
            .observer
            .replace(std::slice::from_ref(&item))
            .unwrap();
        opened.observer.on_transcript_event(TranscriptEvent {
            session_id: &agentkit_core::SessionId::new("abc"),
            item: &Arc::new(item.clone()),
        });
        assert_eq!(opened.observer.0.lock().unwrap().generation, 1);
        assert_eq!(fs::read(&path).unwrap(), original);
        assert!(opened.observer.metadata().unwrap_err().contains("disabled"));
        assert_eq!(
            opened.observer.0.lock().unwrap().metadata.title,
            original_metadata.title
        );
        assert_eq!(
            fs::best_effort_global().best_effort_status(),
            Some(fs::BestEffortStatus::Dropped)
        );
        assert!(!fs::shutdown_token().is_cancelled());
        let prepared = opened.observer.prepare_creation().unwrap();
        assert!(
            opened
                .observer
                .replace(std::slice::from_ref(&item))
                .is_err()
        );
        drop(prepared);
        assert!(
            !path.exists(),
            "abandoned creation uses strict fenced cleanup after scope loss"
        );
    }

    #[test]
    fn dropped_domain_allows_ephemeral_creation_but_keeps_resume_validation() {
        if isolated_process("dropped_domain_allows_ephemeral_creation_but_keeps_resume_validation")
        {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let initial = vec![Item::text(ItemKind::System, "system")];
        let opened = open(root.path(), "existing", false, false, initial.clone()).unwrap();
        drop(opened);
        let malformed = transcript_path(root.path(), "malformed");
        fs::write(&malformed, "not json\n").unwrap();
        let legacy = legacy_directory(root.path());
        write_history(
            &legacy.join("legacy.jsonl"),
            SCHEMA_VERSION,
            "legacy",
            &["system"],
            Some(canonical_workspace(&project_root(root.path()))),
        );
        let legacy_owner = SessionLock::acquire(legacy.join("legacy.lock"), false).unwrap();
        fs::best_effort_global().abandon_best_effort().unwrap();
        assert!(open(root.path(), "legacy", true, false, vec![]).is_err());
        drop(legacy_owner);
        let resumed_legacy = open(root.path(), "legacy", true, false, vec![]).unwrap();
        assert_eq!(resumed_legacy.transcript.len(), 1);
        assert!(resumed_legacy.observer.0.lock().unwrap().file.is_none());
        assert!(SessionLock::acquire(legacy.join("legacy.lock"), true).is_err());
        drop(resumed_legacy);
        drop(SessionLock::acquire(legacy.join("legacy.lock"), false).unwrap());
        assert!(
            open(root.path(), "missing", true, false, vec![])
                .err()
                .unwrap()
                .contains("does not exist")
        );
        assert!(open(root.path(), "malformed", true, false, vec![]).is_err());
        assert!(open(root.path(), "existing", false, false, initial.clone()).is_err());
        let resumed = open(root.path(), "existing", true, false, vec![]).unwrap();
        assert_eq!(resumed.transcript.len(), 1);
        assert!(resumed.observer.0.lock().unwrap().file.is_none());
        assert!(open(root.path(), "existing", true, true, vec![]).is_err());
        let opened = open(root.path(), "ephemeral", false, false, initial).unwrap();
        assert_eq!(opened.transcript.len(), 1);
        assert!(opened.observer.0.lock().unwrap().file.is_none());
        assert!(!transcript_path(root.path(), "ephemeral").exists());
        opened
            .observer
            .set_reasoning_effort(Some(crate::ReasoningEffort::High))
            .unwrap();
        assert_eq!(
            opened.observer.0.lock().unwrap().reasoning_effort,
            Some(Some(crate::ReasoningEffort::High))
        );
        opened.observer.set_reasoning_effort(None).unwrap();
        assert_eq!(
            opened.observer.0.lock().unwrap().reasoning_effort,
            Some(None)
        );
        drop(opened);
        assert!(!transcript_path(root.path(), "ephemeral").exists());
        assert!(!fs::shutdown_token().is_cancelled());
    }

    #[test]
    fn replacement_callback_isolates_poisoned_writer_without_blocking_healthy_mirror() {
        let root = tempfile::tempdir().unwrap();
        let opened = open(
            root.path(),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        let mirror = TransientTranscript::new(opened.transcript.clone());
        let path = transcript_path(root.path(), "abc");
        let original = fs::read(&path).unwrap();
        let generation = opened.observer.0.lock().unwrap().generation;
        let observer = opened.observer.clone();
        assert!(
            std::thread::spawn(move || {
                let _writer = observer.0.lock().unwrap();
                panic!("writer interrupted");
            })
            .join()
            .is_err()
        );
        let canonical = vec![
            opened.transcript[0].clone(),
            Item::text(ItemKind::Context, "committed replacement"),
        ];
        let shared: Vec<_> = canonical.iter().cloned().map(Arc::new).collect();
        let session = agentkit_core::SessionId::new("abc");
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                opened.observer.on_transcript_replaced(&session, &shared);
                mirror.on_transcript_replaced(&session, &shared);
            }))
            .is_ok()
        );
        assert_eq!(mirror.snapshot(), canonical);
        assert_eq!(fs::read(&path).unwrap(), original);
        assert!(opened.observer.0.is_poisoned());
        // Test-only inspection of isolated state; never clear or repair poison.
        assert_eq!(
            opened
                .observer
                .0
                .lock()
                .err()
                .unwrap()
                .into_inner()
                .generation,
            generation
        );
        assert!(opened.observer.0.is_poisoned());
    }

    #[test]
    fn replacement_callback_does_not_adopt_into_poisoned_transient_mirror() {
        let original = vec![Item::text(ItemKind::System, "original")];
        let mirror = TransientTranscript::new(original.clone());
        let poisoned = mirror.clone();
        assert!(
            std::thread::spawn(move || {
                let _items = poisoned.0.lock().unwrap();
                panic!("mirror interrupted");
            })
            .join()
            .is_err()
        );
        let replacement = vec![Item::text(ItemKind::User, "replacement").into()];
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                mirror.on_transcript_replaced(&agentkit_core::SessionId::new("abc"), &replacement);
            }))
            .is_ok()
        );
        assert!(mirror.0.is_poisoned());
        assert!(
            mirror.snapshot().is_empty(),
            "poisoned snapshots stay isolated"
        );
        // Test-only inspection proves replacement did not enter isolated state.
        assert_eq!(
            *mirror.0.lock().err().unwrap().into_inner(),
            original.into_iter().map(Arc::new).collect::<Vec<_>>()
        );
        assert!(mirror.0.is_poisoned());
    }

    #[test]
    fn poisoned_writer_cannot_publish_creation_or_replace() {
        let root = tempfile::tempdir().unwrap();
        let opened = open_with_initial_timestamps_in(
            &project_root(root.path()),
            &session_directory(root.path()),
            "abc",
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
            InitialTranscriptOptions {
                stamp_items: true,
                commit_creation: false,
                initial_settings: None,
                ..Default::default()
            },
        )
        .unwrap();
        let path = opened.observer.0.lock().unwrap().path.clone();
        let observer = opened.observer.clone();
        assert!(
            std::thread::spawn(move || {
                let _writer = observer.0.lock().unwrap();
                panic!("writer interrupted");
            })
            .join()
            .is_err()
        );
        assert!(
            opened
                .observer
                .replace(&[Item::text(ItemKind::User, "replacement")])
                .unwrap_err()
                .contains("poisoned")
        );
        assert!(
            opened
                .observer
                .set_reasoning_effort(None)
                .unwrap_err()
                .contains("poisoned")
        );
        assert!(
            opened
                .observer
                .set_execution_modes(crate::ExecutionModes::default())
                .unwrap_err()
                .contains("poisoned")
        );
        assert!(opened.observer.metadata().unwrap_err().contains("poisoned"));
        assert!(
            opened
                .observer
                .save_generated_title("Stale title")
                .unwrap_err()
                .contains("poisoned")
        );
        assert!(opened.observer.commit_creation().is_err());
        assert!(opened.observer.prepare_creation().is_err());
        let original = fs::read(&path).unwrap();
        opened.observer.on_transcript_event(TranscriptEvent {
            session_id: &agentkit_core::SessionId::new("abc"),
            item: &Arc::new(Item::text(ItemKind::User, "isolated").with_created_at(Timestamp(123))),
        });
        assert!(opened.observer.0.is_poisoned());
        assert_eq!(fs::read(&path).unwrap(), original);
        drop(opened);
        assert!(!path.exists(), "failed creation must still roll back");
    }

    #[test]
    fn fork_snapshot_ignores_only_incomplete_last_records() {
        let root = tempfile::tempdir().unwrap();
        let id = new_id();
        let source = super::open(
            root.path(),
            &id,
            false,
            false,
            vec![Item::text(ItemKind::User, "saved")],
        )
        .unwrap();
        let path = source.observer.0.lock().unwrap().path.clone();
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.extend_from_slice(b"{");
        std::fs::write(&path, &bytes).unwrap();
        assert_eq!(
            super::fork_snapshot(root.path(), &id)
                .unwrap()
                .unwrap()
                .items,
            source.transcript
        );
        bytes.push(b'\n');
        std::fs::write(&path, bytes).unwrap();
        assert!(super::fork_snapshot(root.path(), &id).is_err());
    }

    #[test]
    fn resume_repairs_missing_record_separator_before_appending() {
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let root = roots.path().join("project");
        fs::create_dir(&root).unwrap();
        let initial = open_in(
            &root,
            storage.path(),
            "missing-lf",
            false,
            false,
            vec![Item::text(ItemKind::User, "first")],
        )
        .unwrap();
        let path = initial.observer.0.lock().unwrap().path.clone();
        drop(initial);

        let mut bytes = std::fs::read(&path).unwrap();
        assert_eq!(bytes.pop(), Some(b'\n'));
        std::fs::write(&path, &bytes).unwrap();

        let resumed = open_in(&root, storage.path(), "missing-lf", true, false, vec![]).unwrap();
        write(&resumed.observer, &Item::text(ItemKind::User, "second"));
        resumed.observer.checkpoint().unwrap();
        drop(resumed);

        let loaded = load_in(&root, storage.path(), "missing-lf").unwrap();
        assert_eq!(loaded.len(), 2);
    }

    #[test]
    fn lost_lock_recovery_preserves_existing_transcript() {
        if isolated_process("lost_lock_recovery_preserves_existing_transcript") {
            return;
        }
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let root = roots.path().join("project");
        fs::create_dir(&root).unwrap();
        let opened = open_in(
            &root,
            storage.path(),
            "lost-lock",
            false,
            false,
            vec![Item::text(ItemKind::User, "original")],
        )
        .unwrap();
        let path = opened.observer.0.lock().unwrap().path.clone();
        let lock = path.with_extension("lock");
        let before = std::fs::read(&path).unwrap();
        std::fs::remove_file(&lock).unwrap();
        write(&opened.observer, &Item::text(ItemKind::User, "after"));
        drop(opened);
        assert!(std::fs::read(&path).unwrap().starts_with(&before));
    }

    #[test]
    fn catalog_preserves_valid_session_during_incomplete_tail_append() {
        let storage = tempfile::tempdir().unwrap();
        let roots = tempfile::tempdir().unwrap();
        let root = roots.path().join("project");
        fs::create_dir(&root).unwrap();
        let valid = open_in(
            &root,
            storage.path(),
            "mid-append",
            false,
            false,
            vec![Item::text(ItemKind::User, "Committed title")],
        )
        .unwrap();
        let path = valid.observer.0.lock().unwrap().path.clone();
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.extend_from_slice(b"{\"schema_version\":3");
        std::fs::write(&path, &bytes).unwrap();

        let entries = catalog_for_workspace(&root, storage.path()).unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.id.as_str())
                .collect::<Vec<_>>(),
            ["mid-append"]
        );
        drop(valid);
    }

    #[test]
    #[cfg(unix)]
    fn provisional_reconstruction_restores_marker_and_rollback_authority() {
        let root = tempfile::tempdir().unwrap();
        let id = new_id();
        let source = super::open_uncommitted(
            root.path(),
            &id,
            false,
            vec![Item::text(ItemKind::User, "saved")],
        )
        .unwrap();
        let path = source.observer.0.lock().unwrap().path.clone();
        let marker = path.with_extension("creating");
        std::fs::remove_file(&marker).unwrap();
        std::fs::remove_file(&path).unwrap();
        std::fs::remove_file(path.with_extension("lock")).unwrap();
        let prepared = source.observer.prepare_creation().unwrap();
        assert!(path.exists() && marker.exists());
        assert!(super::fork_snapshot(root.path(), &id).is_err());
        drop(prepared);
        assert!(!path.exists() && !marker.exists());
    }

    #[test]
    fn buffered_rollback_keeps_marker_until_recovery() {
        if isolated_process("buffered_rollback_keeps_marker_until_recovery") {
            return;
        }
        let failure = Arc::new(AtomicU64::new(0));
        assert!(
            fs::initialize_global(Fs::new(Arc::new(TranscriptOpenFaults {
                deny_transcript_read: false,
                write_failure: failure.clone(),
            })))
            .is_ok()
        );
        let root = tempfile::tempdir().unwrap();
        let id = new_id();
        let source = super::open_uncommitted(
            root.path(),
            &id,
            false,
            vec![Item::text(ItemKind::User, "saved")],
        )
        .unwrap();
        let path = source.observer.0.lock().unwrap().path.clone();
        let marker = path.with_extension("creating");
        let prepared = source.observer.prepare_creation().unwrap();
        failure.store(4, Ordering::SeqCst);
        drop(prepared);
        assert!(path.exists() && marker.exists());
        assert!(super::fork_snapshot(root.path(), &id).is_err());
        failure.store(0, Ordering::SeqCst);
        fs::best_effort_global().require_disk(&path).unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn marker_creation_failure_keeps_only_in_memory_history() {
        if isolated_process("marker_creation_failure_keeps_only_in_memory_history") {
            return;
        }
        assert!(
            fs::initialize_global(Fs::new(Arc::new(TranscriptOpenFaults {
                deny_transcript_read: false,
                write_failure: Arc::new(AtomicU64::new(1)),
            })))
            .is_ok()
        );
        let root = tempfile::tempdir().unwrap();
        let id = new_id();
        let source = super::open_uncommitted(
            root.path(),
            &id,
            false,
            vec![Item::text(ItemKind::User, "saved")],
        )
        .unwrap();
        assert_eq!(source.transcript.len(), 1);
        source.observer.prepare_creation().unwrap().commit();
        assert!(!source.observer.0.lock().unwrap().path.exists());
    }

    #[test]
    fn fork_snapshot_recovers_after_resuming_an_abandoned_creation() {
        let root = tempfile::tempdir().unwrap();
        let id = new_id();
        let source = super::open(
            root.path(),
            &id,
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        let pending = source
            .observer
            .0
            .lock()
            .unwrap()
            .path
            .with_extension("creating");
        drop(source);
        // A marker that cannot be unlinked must not yield a successful reopen.
        std::fs::create_dir(&pending).unwrap();
        assert!(super::open(root.path(), &id, true, false, vec![]).is_err());
        std::fs::remove_dir(&pending).unwrap();
        std::fs::write(&pending, b"").unwrap();
        assert!(super::fork_snapshot(root.path(), &id).is_err());
        let resumed = super::open(root.path(), &id, true, false, vec![]).unwrap();
        assert!(!pending.exists());
        assert_eq!(
            super::fork_snapshot(root.path(), &id)
                .unwrap()
                .unwrap()
                .items,
            resumed.transcript
        );
    }

    #[test]
    fn fork_snapshot_requires_publication_even_while_the_writer_is_alive() {
        let root = tempfile::tempdir().unwrap();
        for commit in [false, true] {
            let id = new_id();
            let source = super::open_uncommitted(
                root.path(),
                &id,
                false,
                vec![Item::text(ItemKind::System, "system")],
            )
            .unwrap();
            assert!(super::fork_snapshot(root.path(), &id).is_err());
            let prepared = source.observer.prepare_creation().unwrap();
            assert!(super::fork_snapshot(root.path(), &id).is_err());
            if commit {
                prepared.commit();
                assert_eq!(
                    super::fork_snapshot(root.path(), &id)
                        .unwrap()
                        .unwrap()
                        .items,
                    source.transcript
                );
            } else {
                drop(prepared);
                assert!(super::fork_snapshot(root.path(), &id).unwrap().is_none());
            }
        }
    }

    #[test]
    fn prepared_creation_freezes_writers_until_private_commit_or_cleanup() {
        for commit in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let opened = open_with_initial_timestamps_in(
                &project_root(root.path()),
                &session_directory(root.path()),
                "abc",
                false,
                false,
                vec![Item::text(ItemKind::System, "system")],
                InitialTranscriptOptions {
                    stamp_items: true,
                    commit_creation: false,
                    initial_settings: None,
                    ..Default::default()
                },
            )
            .unwrap();
            let path = opened.observer.0.lock().unwrap().path.clone();
            let original = fs::read(&path).unwrap();
            let prepared = opened.observer.prepare_creation().unwrap();
            let item = Item::text(ItemKind::User, "later").with_created_at(Timestamp(123));
            assert!(opened.observer.prepare_creation().is_err());
            assert!(
                opened
                    .observer
                    .set_execution_modes(crate::ExecutionModes::default())
                    .unwrap_err()
                    .contains("awaiting publication")
            );
            assert_eq!(opened.observer.0.lock().unwrap().execution_modes, None);
            assert!(
                opened
                    .observer
                    .set_reasoning_effort(None)
                    .unwrap_err()
                    .contains("awaiting publication")
            );
            assert!(
                opened
                    .observer
                    .metadata()
                    .unwrap_err()
                    .contains("awaiting publication")
            );
            assert!(
                opened
                    .observer
                    .save_generated_title("Unpublished title")
                    .unwrap_err()
                    .contains("awaiting publication")
            );
            assert!(opened.observer.commit_creation().is_err());
            assert!(
                opened
                    .observer
                    .replace(std::slice::from_ref(&item))
                    .is_err()
            );
            opened.observer.on_transcript_event(TranscriptEvent {
                session_id: &agentkit_core::SessionId::new("abc"),
                item: &Arc::new(item.clone()),
            });
            assert!(!opened.observer.0.is_poisoned());
            assert_eq!(fs::read(&path).unwrap(), original);
            if commit {
                prepared.commit();
                opened
                    .observer
                    .replace(std::slice::from_ref(&item))
                    .unwrap();
                drop(opened);
                assert!(path.exists());
            } else {
                drop(prepared);
                assert!(!path.exists());
                assert!(
                    opened
                        .observer
                        .replace(std::slice::from_ref(&item))
                        .is_err()
                );
                assert!(
                    !path.exists(),
                    "abandoned publication must never reconstruct"
                );
            }
        }
    }

    #[test]
    fn bounded_catalog_normalization_matches_full_normalization() {
        let samples = [
            "",
            "   \t\n\u{200b}\u{0000}  ",
            "abc   ",
            "abc d",
            "ab cd",
            "a b c",
            "a\u{0000}b\u{200b}c\u{000b}d",
            "  héllo\t\tworld   café  ",
        ];
        for sample in samples {
            let full = normalize_catalog_text(sample);
            assert_eq!(has_catalog_text(sample), !full.is_empty(), "{sample:?}");
            for limit in [1, 3, 4, 10, 80] {
                let expected = if full.is_empty() {
                    None
                } else if full.chars().count() <= limit {
                    Some(full.clone())
                } else {
                    let mut truncated: String = full.chars().take(limit - 1).collect();
                    truncated.push('…');
                    Some(truncated)
                };
                assert_eq!(
                    normalize_catalog_text_bounded(sample, limit),
                    expected,
                    "sample={sample:?} limit={limit}"
                );
            }
        }
    }

    #[test]
    fn historical_capture_modes_avoid_unneeded_title_seed_retention() {
        let mut items = vec![
            Item::text(ItemKind::User, "hello\nworld"),
            Item::text(ItemKind::User, "second"),
        ];
        let mut none = HistoricalSummary::default();
        none.observe_owned(items.clone(), HistoricalCapture::None, true);
        assert!(none.title.is_none());
        assert!(none.title_seed.is_none());

        let mut catalog = HistoricalSummary::default();
        catalog.observe_owned(items.clone(), HistoricalCapture::Catalog, true);
        assert_eq!(catalog.title.as_deref(), Some("hello"));
        assert!(catalog.title_seed.is_none());

        let mut scoped_migration = HistoricalSummary::default();
        scoped_migration.observe_owned(
            items.clone(),
            HistoricalCapture::Migration {
                only_if_unbound: true,
            },
            true,
        );
        assert_eq!(scoped_migration.title.as_deref(), Some("hello"));
        assert!(scoped_migration.title_seed.is_none());

        let mut legacy_migration = HistoricalSummary::default();
        legacy_migration.observe_owned(
            std::mem::take(&mut items),
            HistoricalCapture::Migration {
                only_if_unbound: false,
            },
            true,
        );
        assert_eq!(legacy_migration.title.as_deref(), Some("hello"));
        assert_eq!(legacy_migration.title_seed.as_ref().map(Vec::len), Some(1));
    }

    #[test]
    fn record_ref_serializes_identically_to_record() {
        let item = Item::text(ItemKind::User, "hello");
        let root = PathBuf::from("/workspace/demo");
        let owned = Record {
            schema_version: EXECUTION_SCHEMA_VERSION,
            session_id: "sess-1".into(),
            generation: 7,
            workspace_root: Some(root.clone()),
            item: Some(item.clone()),
            replacement: None,
            redirect: None,
            child: None,
            snapshot: None,
            reasoning_effort: Some("high".into()),
            model: Some("openai:gpt-5.4".into()),
            execution_modes: Some(crate::ExecutionModes {
                ultra: true,
                persistent: false,
            }),
            session_incarnation: Some("inc-1".into()),
            forked_from: Some("parent-1".into()),
            forked_from_incarnation: Some("inc-0".into()),
        };
        let mut borrowed = RecordRef::new(EXECUTION_SCHEMA_VERSION, "sess-1", 7, Some(&root));
        borrowed.item = Some(&item);
        borrowed.reasoning_effort = Some("high");
        borrowed.model = Some("openai:gpt-5.4");
        borrowed.execution_modes = Some(crate::ExecutionModes {
            ultra: true,
            persistent: false,
        });
        borrowed.session_incarnation = Some("inc-1");
        borrowed.forked_from = Some("parent-1");
        borrowed.forked_from_incarnation = Some("inc-0");
        assert_eq!(
            serde_json::to_vec(&borrowed).unwrap(),
            serde_json::to_vec(&owned).unwrap()
        );

        let items = [item.clone(), Item::text(ItemKind::Assistant, "world")];
        let item_refs: Vec<&Item> = items.iter().collect();
        let redirect = PathBuf::from("/workspace/redirected");
        let snapshot = ChildSnapshot {
            replacement: items.to_vec(),
            children: Vec::new(),
            title_seed: Some(vec![item.clone()]),
        };
        let owned_replace = Record {
            schema_version: SCHEMA_VERSION,
            session_id: "sess-1".into(),
            generation: 8,
            workspace_root: Some(root.clone()),
            item: None,
            replacement: Some(items.to_vec()),
            redirect: Some(redirect.clone()),
            child: None,
            snapshot: Some(snapshot),
            reasoning_effort: None,
            model: None,
            execution_modes: None,
            session_incarnation: None,
            forked_from: None,
            forked_from_incarnation: None,
        };
        let mut borrowed_replace = RecordRef::new(SCHEMA_VERSION, "sess-1", 8, Some(&root));
        borrowed_replace.replacement = Some(&item_refs);
        borrowed_replace.redirect = Some(&redirect);
        borrowed_replace.snapshot = owned_replace.snapshot.as_ref();
        assert_eq!(
            serde_json::to_vec(&borrowed_replace).unwrap(),
            serde_json::to_vec(&owned_replace).unwrap()
        );
    }

    #[test]
    fn prepare_resume_validates_transcript_and_clears_stale_lock() {
        let workspace = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let storage = tempfile::tempdir().unwrap();
        let opened = open_in(
            workspace.path(),
            storage.path(),
            "resume-check",
            false,
            false,
            vec![Item::text(ItemKind::User, "hello")],
        )
        .unwrap();
        drop(opened);

        let scoped_dir =
            workspace_storage_directory(storage.path(), &canonical_workspace(workspace.path()));
        let stale_lock = lock_path(&scoped_dir, "resume-check");
        std::fs::write(&stale_lock, b"stale").unwrap();
        assert!(stale_lock.exists());

        prepare_resume_in(workspace.path(), storage.path(), "resume-check").unwrap();
        assert!(!stale_lock.exists());

        assert!(prepare_resume_in(other.path(), storage.path(), "resume-check").is_err());
        assert!(prepare_resume_in(workspace.path(), storage.path(), "missing").is_err());
        assert!(prepare_resume_in(workspace.path(), storage.path(), "../bad").is_err());

        // Corrupt the transcript and verify ValidateOnly still rejects it.
        let path = super::transcript_path(&scoped_dir, "resume-check");
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"not-valid-json\n")
            .unwrap();
        assert!(prepare_resume_in(workspace.path(), storage.path(), "resume-check").is_err());
        assert!(belongs_to_workspace_in(workspace.path(), storage.path(), "resume-check").is_err());
    }

    #[test]
    fn streaming_borrowed_parser_handles_escaped_json_strings_and_crlf() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("escaped.jsonl");
        let item = serde_json::to_string(&Item::text(ItemKind::User, "hello")).unwrap();
        // Exercise escaped workspace_root (\u002f) and CRLF line endings on both
        // `read_records_direct_in` and `transcript_workspace_in`.
        let content = format!(
            "{{\"schema_version\":3,\"session_id\":\"escaped\",\"generation\":1,\"workspace_root\":\"\\u002ftmp\\u002fproj\",\"item\":{item}}}\r\n{{\"schema_version\":3,\"session_id\":\"escaped\",\"generation\":2,\"workspace_root\":\"/tmp/proj\",\"item\":{item}}}\r\n"
        );
        std::fs::write(&path, content.as_bytes()).unwrap();
        let filesystem = fs::best_effort_global();
        let StoredTranscript::History(history) =
            read_records_direct_in(filesystem, &path, "escaped").unwrap()
        else {
            panic!("expected history");
        };
        assert_eq!(history.workspace_root, Some(PathBuf::from("/tmp/proj")));
        assert_eq!(history.items.len(), 2);
        assert_eq!(
            transcript_workspace_in(filesystem, &path, "escaped").unwrap(),
            Some(PathBuf::from("/tmp/proj"))
        );

        // Equivalent path spellings (e.g. trailing slash) preserve Path equality,
        // and unescaped JSON strings truly borrow zero-copy.
        let slash_path = dir.path().join("slash.jsonl");
        let slash_content = format!(
            "{{\"schema_version\":3,\"session_id\":\"slash\",\"generation\":1,\"workspace_root\":\"/tmp/proj/\",\"item\":{item}}}\n{{\"schema_version\":3,\"session_id\":\"slash\",\"generation\":2,\"workspace_root\":\"/tmp/proj\",\"item\":{item}}}\n"
        );
        std::fs::write(&slash_path, slash_content.as_bytes()).unwrap();
        let StoredTranscript::History(slash_history) =
            read_records_direct_in(filesystem, &slash_path, "slash").unwrap()
        else {
            panic!("expected history");
        };
        assert_eq!(slash_history.items.len(), 2);
        assert_eq!(
            transcript_workspace_in(filesystem, &slash_path, "slash").unwrap(),
            Some(PathBuf::from("/tmp/proj/"))
        );
        let unescaped = "{\"schema_version\":3,\"session_id\":\"borrow\",\"generation\":1,\"workspace_root\":\"/tmp/proj\",\"model\":\"gpt-5\"}";
        let borrowed: RecordBorrow<'_> = serde_json::from_str(unescaped).unwrap();
        assert!(matches!(borrowed.session_id, Cow::Borrowed("borrow")));
        assert!(matches!(
            borrowed.workspace_root,
            Some(Cow::Borrowed("/tmp/proj"))
        ));
        assert!(matches!(borrowed.model, Some(Cow::Borrowed("gpt-5"))));
    }

    #[test]
    fn warm_catalog_suffix_filter_tracks_metadata_and_mixed_case_ids() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("workspace");
        let global = dir.path().join("global");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&global).unwrap();
        let fs = crate::resilient_fs::global();
        let canonical = fs.canonicalize(&workspace).unwrap();
        let scoped_dir = workspace_storage_directory(&global, &canonical);
        std::fs::create_dir_all(&scoped_dir).unwrap();
        for id in ["sess-plain", "Sess-Upper"] {
            let item = serde_json::to_string(&Item::text(ItemKind::User, id)).unwrap();
            let line = format!(
                "{{\"schema_version\":3,\"session_id\":\"{id}\",\"generation\":1,\"workspace_root\":{},\"item\":{item}}}\n",
                serde_json::to_string(&canonical).unwrap()
            );
            std::fs::write(scoped_dir.join(format!("{id}.jsonl")), line).unwrap();
        }
        std::fs::write(
            scoped_dir.join("Sess-Upper.metadata.json"),
            r#"{"display_name":"Custom Upper"}"#,
        )
        .unwrap();

        let (ids, metadata_ids) = list_dir_index_with(fs, &scoped_dir, ".metadata.json").unwrap();
        assert_eq!(ids, vec!["Sess-Upper", "sess-plain"]);
        assert_eq!(metadata_ids.len(), 1);
        assert!(metadata_ids.contains("sess-upper"));

        // First call builds the workspace index; second hits the inline warm path.
        let _ = catalog_for_workspace_with(fs, &workspace, &global, true).unwrap();
        let warm = catalog_for_workspace_with(fs, &workspace, &global, true).unwrap();
        let upper = warm.iter().find(|e| e.id == "Sess-Upper").unwrap();
        assert_eq!(upper.title.as_deref(), Some("Custom Upper"));
        let plain = warm.iter().find(|e| e.id == "sess-plain").unwrap();
        assert_eq!(plain.title.as_deref(), Some("sess-plain"));
    }

    #[test]
    fn idle_recovery_pass_preserves_prepared_session_rename() {
        use crate::resilient_fs::{BestEffortStatus, DiskBackend, Fs};
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join(".kit/sessions");
        std::fs::create_dir_all(&directory).unwrap();
        let id = new_id();
        let transcript = serde_json::json!({
            "schema_version": 1,
            "session_id": id,
            "generation": 1,
            "item": agentkit_core::Item::text(agentkit_core::ItemKind::User, "Original title"),
        })
        .to_string();
        std::fs::write(directory.join(format!("{id}.jsonl")), &transcript).unwrap();
        // Match the worker's distinct strict and best-effort services without
        // touching process-global queues or relying on a timer/thread race.
        let strict = Fs::new(std::sync::Arc::new(DiskBackend));
        let optional = strict.best_effort(1024 * 1024, 1024);
        let storage = tempfile::tempdir().unwrap();
        let prepared =
            prepare_display_name_in(&optional, root.path(), storage.path(), &id, Some("Renamed"))
                .unwrap();
        crate::resilient_fs::finish_best_effort_recovery(&optional);
        assert_eq!(optional.best_effort_status(), Some(BestEffortStatus::Ready));
        assert_eq!(strict.status().pending_operations, 0);
        assert_eq!(prepared.commit().unwrap().as_deref(), Some("Renamed"));
        let metadata_directory = std::fs::read_dir(storage.path())
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        assert_eq!(
            std::fs::read_to_string(metadata_directory.join(format!("{id}.metadata.json")))
                .unwrap(),
            "{\"display_name\":\"Renamed\"}\n"
        );
        assert_eq!(
            std::fs::read_to_string(directory.join(format!("{id}.jsonl"))).unwrap(),
            transcript
        );
    }
}
